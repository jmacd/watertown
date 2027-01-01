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
use query_foundation::statistics::{LatestRows, TimeInterval};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tinyfs::{FileID, ProviderContext};

const PAGE_SIZE: usize = 64;
type Range = Option<(i64, i64)>;

#[derive(Serialize, Deserialize)]
pub(super) struct Page {
    start: usize,
    count: usize,
    range: Range,
    digest: String,
}

#[derive(Serialize, Deserialize)]
enum Contents {
    Leaves(Vec<Member>),
    Children([Page; 2]),
}

fn union(a: Range, b: Range) -> Range {
    a.zip(b)
        .map(|((lo, hi), (min, max))| (lo.min(min), hi.max(max)))
}

fn page_path(dir: &Path, hash: blake3::Hash) -> PathBuf {
    dir.join("event-time").join(hash.to_hex().as_str())
}

impl Page {
    async fn write(
        dir: &Path,
        start: usize,
        count: usize,
        range: Range,
        contents: Contents,
    ) -> Result<Self> {
        let bytes = serde_json::to_vec(&contents).map_err(external_error)?;
        let hash = blake3::hash(&bytes);
        crate::version_cache::write_cache_bytes(&page_path(dir, hash), &bytes)
            .await
            .map_err(external_error)?;
        Ok(Self {
            start,
            count,
            range,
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
        self.roots.last().map_or(0, |page| page.start + page.count)
    }

    pub(super) fn len(&self) -> usize {
        self.completed() + self.members.len()
    }

    pub(super) async fn seal_page(&mut self, dir: &Path) -> Result<()> {
        if self.members.len() < PAGE_SIZE {
            return Ok(());
        }
        let entries = std::mem::take(&mut self.members);
        let range = entries.iter().map(|m| m.range).reduce(union).flatten();
        let mut next = Page::write(
            dir,
            self.completed(),
            entries.len(),
            range,
            Contents::Leaves(entries),
        )
        .await?;
        while self
            .roots
            .last()
            .is_some_and(|page| page.count == next.count)
        {
            let left = self.roots.pop().expect("equal-size tree");
            next = Page::write(
                dir,
                left.start,
                left.count + next.count,
                union(left.range, next.range),
                Contents::Children([left, next]),
            )
            .await?;
        }
        self.roots.push(next);
        Ok(())
    }

    pub(super) async fn all_chunks(
        self,
        context: &ProviderContext,
        id: FileID,
        contract: Option<&EventTimeContract>,
    ) -> Result<Option<Vec<ChunkDescriptor>>> {
        let resolver = self.resolver(context, id, contract)?;
        let saved = self.len() - self.fresh;
        let mut chunks = Vec::with_capacity(self.len());
        let mut stack: Vec<_> = self.roots.into_iter().rev().collect();
        let mut append = |members: Vec<Member>| -> Result<()> {
            for member in members {
                let position = chunks.len();
                let lookup = resolver.as_ref().filter(|_| position < saved);
                chunks.push(member.chunk(id, &self.schemas, position, lookup)?);
            }
            Ok(())
        };
        while let Some(page) = stack.pop() {
            match page.read(context).await? {
                None => return Ok(None),
                Some(Contents::Children(children)) => stack.extend(children.into_iter().rev()),
                Some(Contents::Leaves(members)) => append(members)?,
            }
        }
        append(self.members)?;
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
        for page in self.roots {
            Candidate::Page(page).enqueue(&mut search)?;
        }
        enqueue_members(&mut search, start, self.members)?;
        while let Some(candidate) = search.next_candidate() {
            match candidate {
                Candidate::Page(page) => {
                    pages += 1;
                    match page.read(context).await? {
                        None => return Ok(None),
                        Some(Contents::Children(children)) => {
                            for child in children {
                                Candidate::Page(child).enqueue(&mut search)?;
                            }
                        }
                        Some(Contents::Leaves(members)) => {
                            enqueue_members(&mut search, page.start, members)?;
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

fn enqueue_members(
    search: &mut LatestRows<'_, Candidate>,
    start: usize,
    members: Vec<Member>,
) -> Result<()> {
    for (i, member) in members.into_iter().enumerate() {
        if member.rows > 0 {
            Candidate::Leaf(start + i, member).enqueue(search)?;
        }
    }
    Ok(())
}

impl Candidate {
    fn enqueue(self, search: &mut LatestRows<'_, Self>) -> Result<()> {
        let range = match &self {
            Candidate::Page(page) => page.range,
            Candidate::Leaf(_, member) => member.range,
        };
        search.consider(
            self,
            range
                .map(|(lo, hi)| TimeInterval::try_new(lo, hi))
                .transpose()?,
        );
        Ok(())
    }
}
