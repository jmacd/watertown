// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Verify linked series-pack metadata before the destination requests any physical payloads.

use super::fetch_verified;
use crate::content_pull::{FetchedGraph, FetchedObject, FetchedSeriesV2};
use crate::{ContentSource, StewardError};
use std::collections::HashSet;
use sync_store::content::{
    ObjectHash, PackDescriptor, PackIndex, PackLeafDescriptor, PayloadKind, SeriesManifest,
    verify_complete_pack_against_manifest, verify_pack_against_manifest,
};
use tinyfs::EntryType;

/// Fetch a `watertown.series.v3` object and everything it names.
///
/// `entry_type` is the owning tree entry's declared kind
/// (`FilePhysicalSeries` or `TablePhysicalSeries`); it must
/// agree with the manifest's own [`PayloadKind`] (`docs/logical-series-
/// identity-design.md` delivery gate 4), since nothing else ties a
/// `watertown.series.v3` object's payload kind to the directory position naming it.
pub(super) async fn fetch_series(
    remote: &dyn ContentSource,
    series_hash: ObjectHash,
    entry_type: EntryType,
    graph: &mut FetchedGraph,
    complete_chain: bool,
) -> Result<(), StewardError> {
    if let Some(series) = graph.series.get(&series_hash) {
        let expected_kind = expected_payload_kind(entry_type);
        return if series.manifest.payload_kind() != expected_kind {
            Err(StewardError::Content(format!(
                "series {series_hash} manifest declares payload kind {:?} but another tree entry \
                 is {entry_type:?} (expects {expected_kind:?})",
                series.manifest.payload_kind()
            )))
        } else {
            Ok(())
        };
    }
    let bytes = fetch_verified(remote, series_hash).await?;
    let manifest = SeriesManifest::decode(&bytes)
        .map_err(|e| StewardError::Content(format!("decode series: {e}")))?;
    fetch_series_v2(
        remote,
        series_hash,
        entry_type,
        manifest,
        bytes,
        graph,
        complete_chain,
    )
    .await
}

/// Map a series-carrying tree entry type to the [`PayloadKind`] its
/// `watertown.series.v3` manifest must declare.
///
/// The graph walker calls `fetch_series` only for file and table series.
fn expected_payload_kind(entry_type: EntryType) -> PayloadKind {
    match entry_type {
        EntryType::FilePhysicalSeries => PayloadKind::File,
        EntryType::TablePhysicalSeries => PayloadKind::Table,
        other => unreachable!("fetch_series is only called for series entry types, got {other:?}"),
    }
}

/// Fetch, discover, and authenticate a `watertown.series.v3` logical series
/// (`docs/planning/0097-logical-series/logical-series-identity-design.md` delivery gate 4).
///
/// This is the series-chain reader. It:
///
/// 1. checks `manifest.payload_kind()` against the owning tree entry's
///    declared type;
/// 2. point-reads the current series locator, never a pack-prefix listing;
/// 3. verifies each linked suffix pack against that segment state's
///    independently fetched manifest;
/// 4. stops an incremental walk at the first parent outside the bounded
///    publication window, or walks to a root/consolidated pack for a fresh
///    clone;
/// 5. proves every child state is an exact Merkle append of its parent; and
/// 6. for a complete clone, recomputes the current complete leaf Merkle root
///    from every collected descriptor.
///
/// Physical payload bytes are read only after planning verifies the destination's durable prefix.
async fn fetch_series_v2(
    remote: &dyn ContentSource,
    series_hash: ObjectHash,
    entry_type: EntryType,
    manifest: SeriesManifest,
    manifest_bytes: Vec<u8>,
    graph: &mut FetchedGraph,
    complete_chain: bool,
) -> Result<(), StewardError> {
    let expected_kind = expected_payload_kind(entry_type);
    if manifest.payload_kind() != expected_kind {
        return Err(StewardError::Content(format!(
            "series {series_hash} manifest declares payload kind {:?} but its tree entry is {entry_type:?} (expects {expected_kind:?})",
            manifest.payload_kind()
        )));
    }

    if manifest.leaf_count() == 0 {
        let series_v2 = FetchedSeriesV2 {
            manifest_hash: series_hash,
            manifest,
            packs: Vec::new(),
            leaf_start: 0,
            leaf_hashes: Vec::new(),
            base_series_hash: None,
            base_manifest: None,
            physical_object_hashes: Vec::new(),
        };
        let _ = graph
            .objects
            .entry(series_hash)
            .or_insert_with(|| FetchedObject::SeriesV2(Box::new(series_v2.clone())));
        let _ = graph.series.insert(series_hash, Box::new(series_v2));
        let _ = graph.bytes.insert(series_hash, manifest_bytes);
        return Ok(());
    }

    let mut current_hash = series_hash;
    let mut current_manifest = manifest.clone();
    let mut newest_first = Vec::<(ObjectHash, PackIndex)>::new();
    let mut base = None;
    let mut seen_series = HashSet::new();
    loop {
        if !seen_series.insert(current_hash) {
            return Err(StewardError::Content(format!(
                "cycle in linked series segments at {current_hash}"
            )));
        }
        let segment =
            VerifiedSegment::read(remote, current_hash, &current_manifest, complete_chain).await?;
        let parent = segment.read_parent(remote, &current_manifest).await?;
        newest_first.push((segment.pack_hash, segment.pack));
        let Some((parent_hash, parent_manifest)) = parent else {
            break;
        };
        let continue_chain = complete_chain || graph.publication_packs.contains_key(&parent_hash);
        if !continue_chain {
            base = Some((parent_hash, parent_manifest));
            break;
        }
        current_hash = parent_hash;
        current_manifest = parent_manifest;
    }

    newest_first.reverse();
    let leaf_start = newest_first
        .first()
        .map_or(manifest.leaf_count(), |(_, pack)| pack.leaf_start());
    let mut all_leaf_hashes = Vec::new();
    for (_, pack) in &newest_first {
        all_leaf_hashes.extend(
            pack.leaf_descriptors()
                .iter()
                .map(PackLeafDescriptor::logical_leaf_hash),
        );
    }
    if let Some((_, base_manifest)) = &base {
        let extended = base_manifest
            .merkle_frontier()
            .extended(&all_leaf_hashes)
            .map_err(StewardError::Content)?;
        if extended != *manifest.merkle_frontier() {
            return Err(StewardError::Content(format!(
                "linked series suffix for {series_hash} does not extend its base to the current \
                 Merkle frontier"
            )));
        }
    } else {
        if leaf_start != 0
            || u64::try_from(all_leaf_hashes.len()).ok() != Some(manifest.leaf_count())
            || sync_store::content::merkle_root(&all_leaf_hashes) != manifest.leaf_merkle_root()
        {
            return Err(StewardError::Content(format!(
                "complete linked segment chain for {series_hash} does not reconstruct the current \
                 complete leaf Merkle root"
            )));
        }
    }

    let series_v2 = FetchedSeriesV2 {
        manifest_hash: series_hash,
        manifest,
        physical_object_hashes: physical_object_hashes(&newest_first),
        packs: newest_first,
        leaf_start,
        leaf_hashes: all_leaf_hashes,
        base_series_hash: base.as_ref().map(|(hash, _)| *hash),
        base_manifest: base.map(|(_, manifest)| manifest),
    };
    let _ = graph
        .objects
        .entry(series_hash)
        .or_insert_with(|| FetchedObject::SeriesV2(Box::new(series_v2.clone())));
    let _ = graph.series.insert(series_hash, Box::new(series_v2));
    let _ = graph.bytes.insert(series_hash, manifest_bytes);
    Ok(())
}

impl FetchedSeriesV2 {
    pub(in crate::content_pull) async fn ensure_coverage(
        &mut self,
        remote: &dyn ContentSource,
        desired_leaf_start: u64,
        prefer_consolidated: bool,
    ) -> Result<(), StewardError> {
        if desired_leaf_start > self.manifest.leaf_count() {
            return Err(StewardError::Content(format!(
                "requested series frontier {desired_leaf_start} exceeds current leaf count {}",
                self.manifest.leaf_count()
            )));
        }
        while self.leaf_start > desired_leaf_start {
            let current_hash = self.base_series_hash.ok_or_else(|| {
                StewardError::Content(format!(
                    "series {} linked chain ends at leaf {}, before required frontier {}",
                    self.manifest_hash, self.leaf_start, desired_leaf_start
                ))
            })?;
            let current_manifest = self.base_manifest.clone().ok_or_else(|| {
                StewardError::Content(format!(
                    "series {} has a base hash without its authenticated manifest",
                    self.manifest_hash
                ))
            })?;
            let segment =
                VerifiedSegment::read(remote, current_hash, &current_manifest, prefer_consolidated)
                    .await?;
            if segment.pack.leaf_end() != self.leaf_start {
                return Err(StewardError::Content(format!(
                    "series {} predecessor pack ends at leaf {}, expected {}",
                    self.manifest_hash,
                    segment.pack.leaf_end(),
                    self.leaf_start
                )));
            }

            let parent = segment.read_parent(remote, &current_manifest).await?;
            self.leaf_start = segment.pack.leaf_start();
            self.packs.insert(0, (segment.pack_hash, segment.pack));
            _ = self.leaf_hashes.splice(0..0, segment.leaf_hashes);
            self.base_series_hash = parent.as_ref().map(|(hash, _)| *hash);
            self.base_manifest = parent.map(|(_, manifest)| manifest);
        }

        self.physical_object_hashes = physical_object_hashes(&self.packs);
        Ok(())
    }
}

fn physical_object_hashes(packs: &[(ObjectHash, PackIndex)]) -> Vec<ObjectHash> {
    let mut seen = HashSet::new();
    packs
        .iter()
        .flat_map(|(_, pack)| pack.physical_object_hashes().iter().copied())
        .filter(|hash| seen.insert(*hash))
        .collect()
}

struct VerifiedSegment {
    pack_hash: ObjectHash,
    pack: PackIndex,
    leaf_hashes: Vec<ObjectHash>,
}

impl VerifiedSegment {
    async fn read(
        remote: &dyn ContentSource,
        series_hash: ObjectHash,
        manifest: &SeriesManifest,
        prefer_consolidated: bool,
    ) -> Result<Self, StewardError> {
        let descriptor = if prefer_consolidated {
            match remote.get_consolidated_series_pack(series_hash).await? {
                Some(descriptor) => Some(descriptor),
                None => remote.get_series_pack(series_hash).await?,
            }
        } else {
            remote.get_series_pack(series_hash).await?
        }
        .ok_or_else(|| {
            StewardError::Content(format!(
                "series {series_hash} has no canonical pack-segment locator"
            ))
        })?;
        let pack = fetch_pack(remote, descriptor).await?;
        let leaf_hashes = pack
            .leaf_descriptors()
            .iter()
            .map(PackLeafDescriptor::logical_leaf_hash)
            .collect::<Vec<_>>();
        verify_series_segment(series_hash, manifest, &pack, &leaf_hashes)?;
        Ok(Self {
            pack_hash: descriptor.pack_hash,
            pack,
            leaf_hashes,
        })
    }

    async fn read_parent(
        &self,
        remote: &dyn ContentSource,
        manifest: &SeriesManifest,
    ) -> Result<Option<(ObjectHash, SeriesManifest)>, StewardError> {
        let Some(parent_hash) = self.pack.parent_series_hash() else {
            return Ok(None);
        };
        let bytes = fetch_verified(remote, parent_hash).await?;
        let parent = SeriesManifest::decode(&bytes).map_err(|error| {
            StewardError::Content(format!(
                "decode parent series manifest {parent_hash}: {error}"
            ))
        })?;
        verify_series_extension(
            parent_hash,
            &parent,
            self.pack.series_hash(),
            manifest,
            &self.pack,
            &self.leaf_hashes,
        )?;
        Ok(Some((parent_hash, parent)))
    }
}

async fn fetch_pack(
    remote: &dyn ContentSource,
    descriptor: PackDescriptor,
) -> Result<PackIndex, StewardError> {
    let pack_hash = descriptor.pack_hash;
    let series_hash = descriptor.series_hash;
    let bytes = remote
        .get_publication_pack(descriptor)
        .await
        .map_err(|error| {
            StewardError::Content(format!(
                "fetch pack {pack_hash} for series {series_hash}: {error}"
            ))
        })?
        .ok_or_else(|| {
            StewardError::Content(format!(
                "canonical pack segment {pack_hash} for series {series_hash} is absent"
            ))
        })?;
    let computed = ObjectHash::of_bytes(&bytes);
    if computed != pack_hash {
        return Err(StewardError::Content(format!(
            "pack segment for series {series_hash} hashes to {computed} but was fetched as \
             {pack_hash}"
        )));
    }
    let pack = PackIndex::decode(&bytes).map_err(|error| {
        StewardError::Content(format!(
            "decode pack {pack_hash} for series {series_hash}: {error}"
        ))
    })?;
    if pack.series_hash() != series_hash {
        return Err(StewardError::Content(format!(
            "pack {pack_hash} declares series {}, expected {series_hash}",
            pack.series_hash()
        )));
    }
    pack.validate_series_segment()
        .map_err(|error| StewardError::Content(format!("pack {pack_hash}: {error}")))?;
    Ok(pack)
}

pub(crate) fn verify_series_segment(
    series_hash: ObjectHash,
    manifest: &SeriesManifest,
    pack: &PackIndex,
    range_leaf_hashes: &[ObjectHash],
) -> Result<(), StewardError> {
    if pack.parent_series_hash().is_none() {
        verify_complete_pack_against_manifest(series_hash, manifest, pack).map_err(|error| {
            StewardError::Content(format!(
                "pack {} failed verification against series {series_hash}: {error}",
                pack.hash()
            ))
        })?;
    } else {
        verify_pack_against_manifest(series_hash, manifest, pack, range_leaf_hashes).map_err(
            |error| {
                StewardError::Content(format!(
                    "pack {} failed verification against series {series_hash}: {error}",
                    pack.hash()
                ))
            },
        )?;
    }
    Ok(())
}

pub(crate) fn verify_series_extension(
    parent_hash: ObjectHash,
    parent: &SeriesManifest,
    series_hash: ObjectHash,
    manifest: &SeriesManifest,
    pack: &PackIndex,
    range_leaf_hashes: &[ObjectHash],
) -> Result<(), StewardError> {
    if pack.parent_series_hash() != Some(parent_hash) {
        return Err(StewardError::Content(format!(
            "pack {} links to {:?}, expected parent series {parent_hash}",
            pack.hash(),
            pack.parent_series_hash()
        )));
    }
    if parent.payload_kind() != manifest.payload_kind() {
        return Err(StewardError::Content(format!(
            "series {series_hash} changes payload kind from parent {parent_hash}"
        )));
    }
    if pack.leaf_start() != parent.leaf_count() {
        return Err(StewardError::Content(format!(
            "pack {} starts at leaf {}, parent series {parent_hash} has {} leaves",
            pack.hash(),
            pack.leaf_start(),
            parent.leaf_count()
        )));
    }
    let expected_logical = parent
        .logical_count()
        .checked_add(pack.logical_count())
        .ok_or_else(|| StewardError::Content("linked series logical count overflow".to_string()))?;
    if expected_logical != manifest.logical_count() {
        return Err(StewardError::Content(format!(
            "series {series_hash} logical count {} is not parent {} plus suffix {}",
            manifest.logical_count(),
            parent.logical_count(),
            pack.logical_count()
        )));
    }
    let (suffix_min, suffix_max) = descriptor_bounds(pack.leaf_descriptors());
    let expected_min = match (parent.min_event_time(), suffix_min) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (left, right) => left.or(right),
    };
    let expected_max = match (parent.max_event_time(), suffix_max) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (left, right) => left.or(right),
    };
    if expected_min != manifest.min_event_time() || expected_max != manifest.max_event_time() {
        return Err(StewardError::Content(format!(
            "series {series_hash} aggregate bounds do not equal parent {parent_hash} plus suffix"
        )));
    }
    let suffix_attributes = pack
        .leaf_descriptors()
        .last()
        .and_then(PackLeafDescriptor::logical_attributes);
    if suffix_attributes != manifest.logical_attributes() {
        return Err(StewardError::Content(format!(
            "series {series_hash} latest logical attributes do not match its appended suffix"
        )));
    }
    let extended = parent
        .merkle_frontier()
        .extended(range_leaf_hashes)
        .map_err(StewardError::Content)?;
    if extended != *manifest.merkle_frontier() {
        return Err(StewardError::Content(format!(
            "series {series_hash} is not an exact Merkle append of parent {parent_hash}"
        )));
    }
    Ok(())
}

fn descriptor_bounds(descriptors: &[PackLeafDescriptor]) -> (Option<i64>, Option<i64>) {
    let mut min: Option<i64> = None;
    let mut max: Option<i64> = None;
    for descriptor in descriptors {
        if let Some(value) = descriptor.min_event_time() {
            min = Some(min.map_or(value, |current| current.min(value)));
        }
        if let Some(value) = descriptor.max_event_time() {
            max = Some(max.map_or(value, |current| current.max(value)));
        }
    }
    (min, max)
}
