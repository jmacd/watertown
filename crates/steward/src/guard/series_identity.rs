// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Point reads of the committed manifest shared by queries and commit preparation.

use crate::{StewardError, content_tree, local_content::LocalContentStore};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use sync_store::content::{Commit, ManifestMapEditor, ObjectHash, PayloadKind, SeriesManifest};
use tinyfs::{EntryType, FileID, ResultExt};
use tlogfs::persistence::State;

#[derive(Default)]
pub(super) struct ParentSnapshot {
    // Only the parent is immutable. Pending membership must be checked on every lookup.
    roots: tokio::sync::OnceCell<Option<(ObjectHash, ObjectHash)>>,
}

impl ParentSnapshot {
    pub(super) async fn roots(
        &self,
        state: &State,
        path: &Path,
        pond: &str,
    ) -> Result<Option<(ObjectHash, ObjectHash)>, StewardError> {
        self.roots
            .get_or_try_init(|| async {
                let Some(tip) = content_tree::log_tip_commit_hash(
                    state.table().await,
                    &state.store_path().await,
                    pond,
                )
                .await?
                else {
                    return Ok(None);
                };
                let bytes = LocalContentStore::new(path).read(tip)?;
                let commit = Commit::decode(&bytes).map_err(|error| {
                    StewardError::Content(format!("decode local parent commit {tip}: {error}"))
                })?;
                Ok(Some((tip, commit.manifest_root)))
            })
            .await
            .copied()
    }
}

pub(super) struct Lookup {
    pub state: State,
    pub pond_id: uuid7::Uuid,
    pub pond_path: PathBuf,
    pub parent: Arc<ParentSnapshot>,
}

#[async_trait::async_trait]
impl tinyfs::context::TableSeriesIdentity for Lookup {
    async fn lookup(&self, id: FileID) -> tinyfs::Result<Option<String>> {
        let coherence = self.state.coherence_state();
        let generation = coherence.generation();
        coherence.ensure_open()?;
        if id.entry_type() != EntryType::TablePhysicalSeries
            || id.pond_id() != self.pond_id
            || self.state.has_pending_content(id).await?
        {
            return Ok(None);
        }
        let Some((_, root)) = self
            .parent
            .roots(&self.state, &self.pond_path, &self.pond_id.to_string())
            .await
            .map_other_context(format!("resolve committed snapshot for {id}"))?
        else {
            return Ok(None);
        };
        let store = LocalContentStore::new(&self.pond_path);
        let mut map = ManifestMapEditor::new(Some(root), |hash| store.read_string_error(hash));
        let record = map
            .lookup(&id.node_id().to_string())
            .map_other_context(format!("read manifest {root} for {id}"))?
            .ok_or_else(|| {
                tinyfs::Error::Other(format!("manifest {root} missing live series {id}"))
            })?;
        if record.entry.entry_type != id.entry_type()
            || record.entry.parent_node_id != id.part_id().to_string()
        {
            return Err(tinyfs::Error::Other(format!(
                "manifest {root} has wrong type or parent for {id}"
            )));
        }
        coherence.ensure_generation(generation)?;
        Ok(Some(record.entry.child_hash.to_hex()))
    }

    async fn verified_suffix(
        &self,
        id: FileID,
        prior: &str,
        after: u64,
        current: &str,
    ) -> tinyfs::Result<Option<Vec<tinyfs::FileVersionInfo>>> {
        let coherence = self.state.coherence_state();
        let generation = coherence.generation();
        coherence.ensure_open()?;
        if id.pond_id() != self.pond_id || id.entry_type() != EntryType::TablePhysicalSeries {
            return Ok(None);
        }
        let store = LocalContentStore::new(&self.pond_path);
        let read_manifest = |key: &str, bytes: &[u8]| {
            SeriesManifest::decode(bytes).map_other_context(format!("decode series {key} for {id}"))
        };
        // A cache copied from another physical layout can refer to a
        // historical manifest that was never installed here.
        let Some(bytes) = store
            .read_optional(ObjectHash::from_hex(prior).map_other()?)
            .map_other()?
        else {
            return Ok(None);
        };
        let base = read_manifest(prior, &bytes)?;
        let bytes = store
            .read(ObjectHash::from_hex(current).map_other()?)
            .map_other()?;
        let target = read_manifest(current, &bytes)?;
        if base.payload_kind() != PayloadKind::Table || target.payload_kind() != PayloadKind::Table
        {
            return Err(tinyfs::Error::Other(format!(
                "expected table manifests for {id}"
            )));
        }
        if target.leaf_count() <= base.leaf_count() {
            return Ok(None);
        }
        let Some(versions) = self.state.committed_table_suffix(id, after).await? else {
            return Ok(None);
        };
        let mut frontier = base.merkle_frontier().clone();
        for version in &versions {
            let hash = version
                .extended_metadata
                .as_ref()
                .and_then(|m| m.logical_leaf_hash.as_deref());
            match (version.size, hash) {
                (0, None) => continue,
                (0, Some(_)) | (_, None) => {
                    return Err(tinyfs::Error::Other(format!(
                        "table {id} version {} has inconsistent size and logical leaf identity",
                        version.version
                    )));
                }
                (_, Some(hash)) => frontier
                    .append(ObjectHash::from_hex(hash).map_other_context(format!(
                        "decode leaf for {id} version {}",
                        version.version
                    ))?)
                    .map_other_context(format!("extend table prefix for {id}"))?,
            }
        }
        coherence.ensure_generation(generation)?;
        Ok((frontier == *target.merkle_frontier()).then_some(versions))
    }
}
