// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Identify complete file objects and whole source leaves in a verified manifest prefix.

use super::{DiscoveredSeries, Discovery, FILE_PACK_MAX_BYTES_PER_OBJECT, FilePrefixWork};
use crate::{
    Ship, StewardError, content_pull, content_tree, local_content::LocalContentStore, pack_store,
};
use std::{collections::HashMap, path::Path};
use sync_store::content::{
    Commit, ObjectHash, PackIndex, PackLeafDescriptor, PackObjectSpan, SeriesManifest,
    verify_complete_pack_against_manifest,
};
use tinyfs::EntryType;

// Several normal Selfmon ticks (~17 commits each), shared by all file candidates.
const LOOKBACK: usize = 64;

#[derive(Default)]
pub(super) struct FilePrefix {
    pub spans: Vec<PackObjectSpan>,
    pub whole_leaves: usize,
    /// Part of the next leaf already covered by the last retained object.
    pub boundary_bytes: u64,
}

impl FilePrefix {
    pub fn bytes(&self) -> u64 {
        self.spans.last().map_or(0, PackObjectSpan::physical_end)
    }
}

/// Ordinary segments are keyed by pack hash, not series hash. Build just the
/// needed suffix of the commit-to-pack map; opening a LocalPondSource would
/// materialize the entire pond and replay every commit.
struct RecentPacks {
    store: LocalContentStore,
    next: Option<ObjectHash>,
    heads: HashMap<ObjectHash, ObjectHash>,
}

impl RecentPacks {
    async fn open(ship: &Ship) -> Result<Self, StewardError> {
        let next = if tokio::fs::try_exists(pack_store::pack_index_root(ship.pond_path())).await? {
            content_tree::log_tip_commit_hash(
                ship.data_persistence().table().clone(),
                ship.data_persistence().store_path(),
                &ship.control_table().pond_id_uuid().to_string(),
            )
            .await?
        } else {
            None
        };
        Ok(Self {
            store: LocalContentStore::new(ship.pond_path()),
            next,
            heads: HashMap::new(),
        })
    }

    fn read(&self, hash: ObjectHash, work: &mut FilePrefixWork) -> Result<Vec<u8>, StewardError> {
        let bytes = self.store.read(hash)?;
        work.history_bytes += bytes.len() as u64;
        Ok(bytes)
    }

    fn segment(
        &mut self,
        series: ObjectHash,
        work: &mut FilePrefixWork,
    ) -> Result<Option<PackIndex>, StewardError> {
        while !self.heads.contains_key(&series) && work.commits < LOOKBACK {
            let Some(hash) = self.next else { break };
            let commit = Commit::decode(&self.read(hash, work)?).map_err(|error| {
                StewardError::Content(format!("decode local commit {hash}: {error}"))
            })?;
            work.commits += 1;
            self.next = commit.parent_commit_hash;
            for descriptor in commit.introduced_packs.into_iter().rev() {
                // Newest first: keep the same head a forward replay would select.
                let _ = self
                    .heads
                    .entry(descriptor.series_hash)
                    .or_insert(descriptor.pack_hash);
            }
        }
        let Some(&hash) = self.heads.get(&series) else {
            if self.next.is_some() {
                work.limit_reached += 1;
            } else {
                work.no_predecessor += 1;
            }
            return Ok(None);
        };
        let pack = PackIndex::decode(&self.read(hash, work)?).map_err(|error| {
            StewardError::Content(format!("decode local append segment {hash}: {error}"))
        })?;
        pack.validate_series_segment()
            .map_err(StewardError::Content)?;
        work.segments += 1;
        Ok(Some(pack))
    }
}

pub(super) async fn plan(
    ship: &Ship,
    discovered: &mut [Discovery],
    work: &mut FilePrefixWork,
) -> Result<(), StewardError> {
    let mut history = None;
    for entry in discovered {
        let Discovery::NeedsRepack(series) = entry else {
            continue;
        };
        if series.entry_type != EntryType::FilePhysicalSeries {
            continue;
        }
        if series.manifest.logical_count() <= FILE_PACK_MAX_BYTES_PER_OBJECT {
            work.too_short += 1;
            continue;
        }
        let recent = match &mut history {
            Some(recent) => recent,
            None => history.insert(RecentPacks::open(ship).await?),
        };
        series.prefix = find_prefix(ship.pond_path(), series, recent, work).await?;
    }
    Ok(())
}

async fn find_prefix(
    root: &Path,
    series: &DiscoveredSeries,
    recent: &mut RecentPacks,
    work: &mut FilePrefixWork,
) -> Result<FilePrefix, StewardError> {
    let mut manifest = series.manifest.clone();
    for _ in 0..LOOKBACK {
        let hash = manifest.hash();
        let Some(segment) = recent.segment(hash, work)? else {
            return Ok(FilePrefix::default());
        };
        let leaves: Vec<_> = segment
            .leaf_descriptors()
            .iter()
            .map(PackLeafDescriptor::logical_leaf_hash)
            .collect();
        content_pull::verify_series_segment(hash, &manifest, &segment, &leaves)?;
        let Some(parent_hash) = segment.parent_series_hash() else {
            work.no_predecessor += 1;
            return Ok(FilePrefix::default());
        };
        let parent = SeriesManifest::decode(&recent.read(parent_hash, work)?).map_err(|error| {
            StewardError::Content(format!("decode predecessor series {parent_hash}: {error}"))
        })?;
        content_pull::verify_series_extension(
            parent_hash,
            &parent,
            hash,
            &manifest,
            &segment,
            &leaves,
        )?;
        if parent.logical_count() < FILE_PACK_MAX_BYTES_PER_OBJECT {
            work.too_short += 1;
            return Ok(FilePrefix::default());
        }
        let mut packs = pack_store::list_local_pack_hashes(root, parent_hash).await?;
        packs.sort_unstable();
        let mut found_cover = false;
        for pack_hash in packs {
            let (index, bytes) =
                pack_store::read_and_verify_pack_index(root, parent_hash, pack_hash)
                    .await?
                    .ok_or_else(|| {
                        StewardError::Content(format!("previous pack {pack_hash} disappeared"))
                    })?;
            work.index_bytes += bytes;
            if index.leaf_start() != 0 || index.leaf_end() != parent.leaf_count() {
                let hashes: Vec<_> = index
                    .leaf_descriptors()
                    .iter()
                    .map(PackLeafDescriptor::logical_leaf_hash)
                    .collect();
                sync_store::content::verify_pack_against_manifest(
                    parent_hash,
                    &parent,
                    &index,
                    &hashes,
                )
                .map_err(|error| {
                    StewardError::Content(format!("partial pack {pack_hash}: {error}"))
                })?;
                continue;
            }
            found_cover = true;
            verify_complete_pack_against_manifest(parent_hash, &parent, &index).map_err(
                |error| StewardError::Content(format!("previous pack {pack_hash}: {error}")),
            )?;
            if let Some(spans) = complete_objects(root, &index).await? {
                let prefix = check_prefix(series, &index, spans)?;
                work.matched += 1;
                work.objects += prefix.spans.len();
                work.object_bytes += prefix.bytes();
                work.whole_leaves += prefix.whole_leaves;
                work.whole_leaf_bytes += prefix.bytes() - prefix.boundary_bytes;
                return Ok(prefix);
            }
        }
        if found_cover {
            work.incompatible_layout += 1;
            return Ok(FilePrefix::default());
        }
        manifest = parent;
    }
    work.limit_reached += 1;
    Ok(FilePrefix::default())
}

/// Check presence and length. The independent full fsck checks object contents.
async fn complete_objects(
    root: &Path,
    index: &PackIndex,
) -> Result<Option<Vec<PackObjectSpan>>, StewardError> {
    let mut spans = Vec::new();
    for span in index.object_spans() {
        let hash = span.object_hash();
        let path = pack_store::pack_object_path(root, hash);
        let metadata = tokio::fs::metadata(&path).await.map_err(|error| {
            StewardError::Content(format!(
                "stat previous pack object {}: {error}",
                path.display()
            ))
        })?;
        if !metadata.is_file() || metadata.len() != span.physical_len() {
            return Err(StewardError::Content(format!(
                "previous pack object {hash} has wrong type or length"
            )));
        }
        if span.physical_len() == FILE_PACK_MAX_BYTES_PER_OBJECT {
            spans.push(*span);
        } else if span.physical_len() > FILE_PACK_MAX_BYTES_PER_OBJECT
            || span.physical_end() != index.physical_byte_count()
        {
            return Ok(None);
        }
    }
    Ok(Some(spans))
}

fn check_prefix(
    series: &DiscoveredSeries,
    index: &PackIndex,
    spans: Vec<PackObjectSpan>,
) -> Result<FilePrefix, StewardError> {
    let ordered = series.ordered_meta.as_ref().ok_or_else(|| {
        StewardError::Content(format!("missing file metadata for {}", series.series_hash))
    })?;
    let mut live = ordered.iter().filter(|v| v.logical_leaf_hash.is_some());
    let mut prefix = FilePrefix {
        spans,
        ..FilePrefix::default()
    };
    let cut = prefix.bytes();
    prefix.boundary_bytes = cut;
    let mut end = 0;
    for descriptor in index.leaf_descriptors() {
        let version = live.next().ok_or_else(|| {
            StewardError::Content("previous pack extends beyond current file series".into())
        })?;
        let count = i64::try_from(descriptor.logical_count()).map_err(|_| {
            StewardError::Content(format!(
                "previous pack leaf length overflows i64 for {}",
                series.file_id
            ))
        })?;
        if version.logical_leaf_hash != Some(descriptor.logical_leaf_hash())
            || version.logical_count != Some(count)
            || version.meta.min_event_time != descriptor.min_event_time()
            || version.meta.max_event_time != descriptor.max_event_time()
            || version.schema_fingerprint != descriptor.schema_fingerprint()
            || content_tree::canonical_leaf_attributes(version)?.as_deref()
                != descriptor.logical_attributes()
        {
            return Err(StewardError::Content(format!(
                "previous pack disagrees with file {} version {}",
                series.file_id, version.version
            )));
        }
        end += descriptor.logical_count();
        if end <= cut {
            prefix.whole_leaves += 1;
            prefix.boundary_bytes = cut - end;
        }
    }
    Ok(prefix)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sync_store::content::{ContentModelVersion, Provenance};

    #[test]
    fn lookback_is_shared_and_stops_before_an_unavailable_older_commit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = LocalContentStore::new(dir.path());
        let older = ObjectHash::of_bytes(b"outside the search window");
        let mut next = Some(older);
        for seq in 1..=LOOKBACK as i64 {
            let commit = Commit::new(
                ContentModelVersion::PublicationV2,
                ObjectHash::of_bytes(b"tree"),
                next,
                ObjectHash::of_bytes(b"manifest"),
                Provenance {
                    pond_id: "test".into(),
                    seq,
                    time_micros: seq,
                    author: "test".into(),
                    request: "test".into(),
                },
            );
            let _ = store
                .put(commit.hash(), &commit.encode())
                .expect("write commit");
            next = Some(commit.hash());
        }
        let mut history = RecentPacks {
            store,
            next,
            heads: HashMap::new(),
        };
        let mut work = FilePrefixWork::default();
        for key in [b"one", b"two"] {
            assert!(
                history
                    .segment(ObjectHash::of_bytes(key), &mut work)
                    .expect("bounded miss")
                    .is_none()
            );
        }
        assert_eq!(history.next, Some(older));
        assert_eq!(work.commits, LOOKBACK);
        assert_eq!(work.limit_reached, 2);
    }
}
