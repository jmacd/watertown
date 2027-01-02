// SPDX-FileCopyrightText: 2027 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Completed subtrees are immutable. The replaceable summary contains only
//! their roots, distinct schemas and the unfinished page.

use super::{Footers, Member, external_error};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use query_foundation::snapshot::{ChunkDescriptor, EventTimeContract};
use query_foundation::statistics::{LatestRows, QueryBounds, RangeNode, TimeInterval};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tinyfs::{FileID, ProviderContext};

pub(super) const PAGE_SIZE: usize = 64;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Page {
    start: usize,
    digest: String,
}

#[derive(Serialize, Deserialize)]
enum Contents {
    Leaves(Vec<Member>),
    Children([RangeNode<Page>; 2]),
}

fn page_path(dir: &Path, hash: blake3::Hash) -> PathBuf {
    dir.join("event-time").join(hash.to_hex().as_str())
}

impl Page {
    fn stage(
        writes: &mut Vec<(blake3::Hash, Vec<u8>)>,
        start: usize,
        contents: Contents,
    ) -> Result<Self, String> {
        let bytes = serde_json::to_vec(&contents)
            .map_err(|error| format!("encode range page at {start}: {error}"))?;
        let hash = blake3::hash(&bytes);
        writes.push((hash, bytes));
        Ok(Self {
            start,
            digest: hash.to_hex().to_string(),
        })
    }

    async fn read(&self, context: &ProviderContext) -> Result<Option<Contents>> {
        let hash = blake3::Hash::from_hex(&self.digest).map_err(external_error)?;
        let path = page_path(context.cache_dir().expect("persisted index"), hash);
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(DataFusionError::Execution(format!(
                    "read range page {}: {error}",
                    path.display()
                )));
            }
        };
        if blake3::hash(&bytes) != hash {
            return Err(DataFusionError::Execution(format!(
                "range page checksum mismatch at {}",
                path.display()
            )));
        }
        Ok(Some(
            serde_json::from_slice(&bytes).map_err(external_error)?,
        ))
    }
}

impl Footers {
    fn completed(&self) -> usize {
        self.tree.count() as usize * PAGE_SIZE
    }

    pub(super) fn len(&self) -> usize {
        self.completed() + self.members.len()
    }

    pub(super) async fn seal_page(&mut self, dir: &Path) -> Result<()> {
        if self.members.len() < PAGE_SIZE {
            return Ok(());
        }
        let entries = std::mem::take(&mut self.members);
        let range = entries
            .iter()
            .map(|m| m.leaf.range)
            .reduce(TimeInterval::cover)
            .flatten();
        let mut writes = Vec::new();
        let address = Page::stage(&mut writes, self.completed(), Contents::Leaves(entries))
            .map_err(DataFusionError::Execution)?;
        self.tree
            .append(RangeNode { range, address }, |children| {
                Page::stage(
                    &mut writes,
                    children[0].address.start,
                    Contents::Children(children),
                )
            })
            .map_err(DataFusionError::Execution)?;
        for (hash, bytes) in writes {
            crate::version_cache::write_cache_bytes(&page_path(dir, hash), &bytes)
                .await
                .map_err(external_error)?;
        }
        Ok(())
    }

    pub(super) async fn chunks(
        self,
        context: &ProviderContext,
        id: FileID,
        contract: Option<&EventTimeContract>,
        bounds: QueryBounds,
    ) -> Result<Option<Vec<ChunkDescriptor>>> {
        let resolver = self.resolver(context, id, contract)?;
        let saved = self.len() - self.fresh;
        let tail = self.completed();
        let mut chunks = Vec::new();
        let mut stack: Vec<_> = self.tree.into_roots().into_iter().rev().collect();
        let mut append = |start: usize, members: Vec<Member>| -> Result<()> {
            for (offset, member) in members.into_iter().enumerate() {
                if !bounds.may_match(member.leaf.range) {
                    continue;
                }
                // A pruned page still occupies its positions in the manifest.
                let position = start + offset;
                let lookup = resolver.as_ref().filter(|_| position < saved);
                chunks.push(member.chunk(id, &self.schemas, position, lookup)?);
            }
            Ok(())
        };
        while let Some(page) = stack.pop() {
            if !bounds.may_match(page.range) {
                continue;
            }
            match page.address.read(context).await? {
                None => return Ok(None),
                Some(Contents::Children(children)) => stack.extend(children.into_iter().rev()),
                Some(Contents::Leaves(members)) => append(page.address.start, members)?,
            }
        }
        append(tail, self.members)?;
        Ok(Some(chunks))
    }

    pub(super) async fn latest(
        self,
        context: &ProviderContext,
        id: FileID,
        schema: SchemaRef,
        contract: &EventTimeContract,
        window: Option<TimeInterval>,
    ) -> Result<Option<RecordBatch>> {
        let mut search = LatestRows::new(
            &context.datafusion_session,
            schema,
            contract.clone(),
            &self.schemas,
            window,
        )?;
        let resolver = self.resolver(context, id, Some(contract))?;
        let saved = self.len() - self.fresh;
        let mut pages = 0u64;
        let mut selected = 0u64;
        let start = self.completed();
        for page in self.tree.into_roots() {
            search.consider(Candidate::Page(page.address), page.range);
        }
        enqueue_members(&mut search, start, self.members);
        while let Some(candidate) = search.next_candidate() {
            match candidate {
                Candidate::Page(page) => {
                    pages += 1;
                    match page.read(context).await? {
                        None => return Ok(None),
                        Some(Contents::Children(children)) => {
                            for child in children {
                                search.consider(Candidate::Page(child.address), child.range);
                            }
                        }
                        Some(Contents::Leaves(members)) => {
                            enqueue_members(&mut search, page.start, members);
                        }
                    }
                }
                Candidate::Leaf(position, member) => {
                    selected += 1;
                    let lookup = resolver.as_ref().filter(|_| position < saved);
                    let chunk = member.chunk(id, &self.schemas, position, lookup)?;
                    search.read(&chunk).await?;
                }
            }
        }
        let rows = search.finish()?;
        utilities::sprintr::attributes! {
            /// Completed range pages read to locate candidate leaves
            range_pages: u64 = "watertown.snapshot.range_pages";
            /// Logical leaf occurrences read after range pruning
            candidates: u64 = "watertown.snapshot.candidates";
        }
        utilities::pond_trace_event!(
            "latest observation in {} read {} range pages and {} leaves",
            utilities::recording::file = id.to_string(),
            range_pages = pages,
            candidates = selected
        );
        Ok(Some(rows))
    }
}

enum Candidate {
    Page(Page),
    Leaf(usize, Member),
}

fn enqueue_members(search: &mut LatestRows<'_, Candidate>, start: usize, members: Vec<Member>) {
    for (i, member) in members.into_iter().enumerate() {
        if member.leaf.count > 0 {
            let range = member.leaf.range;
            search.consider(Candidate::Leaf(start + i, member), range);
        }
    }
}
