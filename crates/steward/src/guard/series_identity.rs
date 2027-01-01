// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Point reads of the committed manifest shared by queries and commit preparation.

use crate::{StewardError, content_tree, local_content::LocalContentStore};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use sync_store::content::{
    Commit, ManifestMapEditor, MerkleFrontier, ObjectHash, PayloadKind, SeriesManifest,
};
use tinyfs::{EntryType, FileID, ResultExt};
use tlogfs::persistence::State;

#[cfg(test)]
mod tests;

type NodeLoader = Box<dyn FnMut(ObjectHash) -> Result<Vec<u8>, String> + Send>;

#[derive(Default)]
pub(super) struct ParentSnapshot {
    // Only the parent is immutable. Pending membership must be checked on every lookup.
    roots: tokio::sync::OnceCell<Option<(ObjectHash, ObjectHash)>>,
    map: OnceLock<Mutex<ManifestMapEditor<NodeLoader>>>,
    #[cfg(test)]
    map_reads: Arc<std::sync::atomic::AtomicUsize>,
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
        // The editor caches decoded paths. Share them across point reads of
        // the same immutable root, but never mutate the map or hold it over I/O awaits.
        let map = self.parent.map.get_or_init(|| {
            let store = LocalContentStore::new(&self.pond_path);
            #[cfg(test)]
            let reads = self.parent.map_reads.clone();
            let loader: NodeLoader = Box::new(move |hash| {
                #[cfg(test)]
                let _ = reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                store.read_string_error(hash)
            });
            Mutex::new(ManifestMapEditor::new(Some(root), loader))
        });
        let record = map
            .lock()
            .map_other_context(format!("lock manifest {root}"))?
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

    fn verify_members(
        &self,
        id: FileID,
        current: &str,
        versions: &[tinyfs::FileVersionInfo],
    ) -> tinyfs::Result<()> {
        let target = self.table_manifest(id, current)?;
        let frontier = extend_frontier(id, MerkleFrontier::empty(), versions)?;
        if frontier != *target.merkle_frontier() {
            return Err(tinyfs::Error::Other(format!(
                "live members for {id} disagree with series manifest {current}"
            )));
        }
        Ok(())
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
        if self.lookup(id).await?.as_deref() != Some(current) {
            return Ok(None);
        }
        let store = LocalContentStore::new(&self.pond_path);
        // A cache copied from another physical layout can refer to a
        // historical manifest that was never installed here.
        let Some(bytes) = store
            .read_optional(ObjectHash::from_hex(prior).map_other()?)
            .map_other()?
        else {
            return Ok(None);
        };
        let base = SeriesManifest::decode(&bytes)
            .map_other_context(format!("decode series {prior} for {id}"))?;
        let target = self.table_manifest(id, current)?;
        if base.payload_kind() != PayloadKind::Table {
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
        let frontier = extend_frontier(id, base.merkle_frontier().clone(), &versions)?;
        coherence.ensure_generation(generation)?;
        Ok((frontier == *target.merkle_frontier()).then_some(versions))
    }
}

impl Lookup {
    fn table_manifest(&self, id: FileID, key: &str) -> tinyfs::Result<SeriesManifest> {
        let bytes = LocalContentStore::new(&self.pond_path)
            .read(ObjectHash::from_hex(key).map_other()?)
            .map_other()?;
        let manifest = SeriesManifest::decode(&bytes)
            .map_other_context(format!("decode series {key} for {id}"))?;
        if manifest.payload_kind() != PayloadKind::Table {
            return Err(tinyfs::Error::Other(format!(
                "expected table manifest for {id}"
            )));
        }
        Ok(manifest)
    }
}

fn extend_frontier(
    id: FileID,
    mut frontier: MerkleFrontier,
    versions: &[tinyfs::FileVersionInfo],
) -> tinyfs::Result<MerkleFrontier> {
    for version in versions {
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
    Ok(frontier)
}
