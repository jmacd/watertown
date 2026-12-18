// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Fold ordered series versions into logical manifests and construct their physical pack indexes.

mod rows;
#[cfg(test)]
mod tests;

use super::{parse_optional_object_hash, row_blob_hash, version_meta};
use crate::StewardError;
pub(crate) use rows::{
    SeriesInlineContentSpool, read_series_live_metadata_ordered, spool_series_inline_content,
};
use sync_store::content::{
    MerkleFrontier, ObjectHash, PayloadKind, SeriesManifest, VersionMeta,
    encode_canonical_attributes, generate_append_range_proof,
};
use tinyfs::EntryType;
use tlogfs::schema::OplogEntry;

/// One v2 series node's manifest plus its ordered live versions, captured
/// during materialization so a later, separate step can mint an "initial"
/// pack (`docs/planning/0097-logical-series/logical-series-identity-design.md`) from the exact same
/// content the fold already read, without a second pass over the pond.
///
/// Initial publication uses this to make the current complete series
/// independently fetchable. Ordinary append commits do not construct this
/// full material; they emit a linked suffix segment from only the new rows.
#[derive(Debug, Clone)]
pub(crate) struct SeriesPackMaterial {
    /// The series' own content address -- the `watertown.series.v3` manifest hash,
    /// and the key packs are published under.
    pub(crate) series_hash: ObjectHash,
    /// `FilePhysicalSeries` or `TablePhysicalSeries`; nothing else is ever
    /// recorded here.
    pub(crate) entry_type: EntryType,
    /// The already-built, already-verified manifest this series folded to.
    pub(crate) manifest: SeriesManifest,
    /// This series' live versions, oldest first -- exactly the slice
    /// [`build_series_manifest`] itself folded, including metadata-only
    /// (no-leaf) versions, which a pack builder must skip identically.
    pub(crate) versions: Vec<SeriesVersionData>,
}

/// One version of a series, carrying both its physical blob identity
/// (materialization/replica-divergence bookkeeping, keyed on raw bytes) and,
/// when present, its persisted v2 logical-leaf identity
/// (`docs/planning/0097-logical-series/logical-series-identity-design.md`). Shared by the full fold
/// and incremental folds so both read the same inputs to the [`SeriesManifest`].
#[derive(Debug, Clone)]
pub(crate) struct SeriesVersionData {
    /// This row's Delta table `version` number. Needed (only by
    /// pack-maintenance's bounded repack) to fetch this version's inline
    /// content from [`spool_series_inline_content`], rather than the whole
    /// series' content column being read into memory in one batch.
    pub(crate) version: i64,
    /// The physical blob hash of this version's raw bytes. Unrelated to the
    /// v2 logical identity, but still needed to materialize/publish this
    /// version's blob (initial pack publication/fetch keeps physical blobs
    /// available even once the series' own identity is the manifest hash)
    /// and for the physical-byte replica-divergence bookkeeping in
    /// full-fold physical diagnostics.
    pub(crate) blob_hash: ObjectHash,
    /// Inline bytes when small; `None` when externalized (large file) --
    /// only read by the full fold's materialization sink.
    pub(crate) content: Option<Vec<u8>>,
    /// This version's own node metadata, canonicalized exactly as every
    /// other node kind is (used for the tree-entry-level `VersionMeta`, a
    /// concern distinct from the v2 manifest's own canonical-attributes
    /// requirement below).
    pub(crate) meta: VersionMeta,
    /// This version's raw (un-canonicalized) `extended_attributes` JSON as
    /// persisted on the row. Needed to compute `watertown.series.v3`'s
    /// `logical_attributes` via [`encode_canonical_attributes`].
    pub(crate) raw_extended_attributes: Option<String>,
    /// The persisted v2 logical leaf hash (`None` for an empty,
    /// metadata-only append -- the nonempty-leaf invariant means there is no
    /// leaf to identify, not an error).
    pub(crate) logical_leaf_hash: Option<ObjectHash>,
    /// The persisted logical count (rows for a table leaf, bytes for a file
    /// leaf); `Some` iff `logical_leaf_hash` is `Some`.
    pub(crate) logical_count: Option<i64>,
    /// The persisted table schema fingerprint (`TablePhysicalSeries` only;
    /// always `None` for a file series).
    pub(crate) schema_fingerprint: Option<ObjectHash>,
    /// This version's persisted physical byte size (the row's `size`
    /// column). Needed, without reading any payload bytes, to compute an
    /// initial pack's `physical_byte_count` directly from persisted rows
    /// (see [`build_initial_pack_index`]).
    pub(crate) blob_size: u64,
}

/// Steward manifests name a series record by its version number, so a series
/// with two live records sharing a number cannot be represented. Building
/// fails instead of keeping one record in place of the other.
pub(super) fn repeated_live_version(node: &str, version: i64) -> StewardError {
    StewardError::Content(format!(
        "series {node} has more than one live record with version {version}; steward \
         manifests name series records by version number and cannot hold both. \
         `pond fsck` lists every such file"
    ))
}

pub(super) fn series_row(row: &OplogEntry, node: &str) -> Result<SeriesVersionData, StewardError> {
    series_version_data(
        row.version,
        row.timestamp,
        &row.blake3,
        row.content.clone(),
        row.min_event_time,
        row.max_event_time,
        row.extended_attributes.as_ref(),
        &row.logical_leaf_hash,
        row.logical_count,
        &row.series_schema_fingerprint,
        row.size,
        node,
    )
}

/// Parse the same persisted fields for full rows and metadata-only maintenance reads.
#[allow(clippy::too_many_arguments)]
fn series_version_data(
    version: i64,
    timestamp: i64,
    blake3: &Option<String>,
    content: Option<Vec<u8>>,
    min_event_time: Option<i64>,
    max_event_time: Option<i64>,
    extended_attributes: Option<&String>,
    logical_leaf_hash: &Option<String>,
    logical_count: Option<i64>,
    series_schema_fingerprint: &Option<String>,
    size: Option<i64>,
    node_desc: &str,
) -> Result<SeriesVersionData, StewardError> {
    let blob_hash = row_blob_hash(blake3.as_deref(), content.as_deref(), node_desc)?;
    let logical_leaf_hash =
        parse_optional_object_hash(logical_leaf_hash.as_deref(), "logical_leaf_hash", node_desc)?;
    let schema_fingerprint = parse_optional_object_hash(
        series_schema_fingerprint.as_deref(),
        "series_schema_fingerprint",
        node_desc,
    )?;
    // The row's own persisted `size` is authoritative for physical byte
    // count (needed by initial pack construction without reading payload
    // bytes); fall back to the inline content length only when `size` was
    // never recorded (older rows), never silently to zero for content that
    // is actually present.
    let blob_size = match size {
        Some(s) if s >= 0 => s as u64,
        Some(negative) => {
            return Err(StewardError::DeltaLake(format!(
                "node {node_desc}: negative persisted size {negative}"
            )));
        }
        None => content.as_deref().map(<[u8]>::len).unwrap_or(0) as u64,
    };
    Ok(SeriesVersionData {
        version,
        blob_hash,
        meta: version_meta(
            node_desc,
            version,
            timestamp,
            min_event_time,
            max_event_time,
            extended_attributes,
        )?,
        raw_extended_attributes: extended_attributes.cloned(),
        logical_leaf_hash,
        logical_count,
        schema_fingerprint,
        blob_size,
        content,
    })
}

pub(super) fn append_series_manifest(
    entry_type: EntryType,
    prior: Option<&SeriesManifest>,
    prior_meta: Option<&VersionMeta>,
    appended: &[SeriesVersionData],
) -> Result<(SeriesManifest, VersionMeta), StewardError> {
    let payload_kind = match entry_type {
        EntryType::FilePhysicalSeries => PayloadKind::File,
        EntryType::TablePhysicalSeries => PayloadKind::Table,
        other => {
            return Err(StewardError::DeltaLake(format!(
                "append_series_manifest called for non-series entry type {other:?}"
            )));
        }
    };
    if let Some(prior) = prior
        && prior.payload_kind() != payload_kind
    {
        return Err(StewardError::DeltaLake(format!(
            "series changed payload kind from {:?} to {payload_kind:?}",
            prior.payload_kind()
        )));
    }

    let mut frontier = prior.map_or_else(MerkleFrontier::empty, |manifest| {
        manifest.merkle_frontier().clone()
    });
    let mut logical_count = prior.map_or(0, SeriesManifest::logical_count);
    let mut min_event_time = prior.and_then(SeriesManifest::min_event_time);
    let mut max_event_time = prior.and_then(SeriesManifest::max_event_time);
    let mut logical_attributes = prior
        .and_then(SeriesManifest::logical_attributes)
        .map(ToOwned::to_owned);
    let mut latest_meta = prior_meta.cloned();
    let mut appended_leaf = false;

    for version in appended {
        let Some(leaf_hash) = version.logical_leaf_hash else {
            if version.blob_size > 0 {
                return Err(StewardError::DeltaLake(format!(
                    "series version at timestamp {:?} is nonempty ({} bytes) but has no \
                     logical_leaf_hash -- corrupt row (persisted-leaf invariant violated)",
                    version.meta.timestamp, version.blob_size
                )));
            }
            continue;
        };
        match payload_kind {
            PayloadKind::Table if version.schema_fingerprint.is_none() => {
                return Err(StewardError::DeltaLake(
                    "leaf-bearing table series version has no series_schema_fingerprint"
                        .to_string(),
                ));
            }
            PayloadKind::File if version.schema_fingerprint.is_some() => {
                return Err(StewardError::DeltaLake(
                    "leaf-bearing file series version must not carry a series_schema_fingerprint"
                        .to_string(),
                ));
            }
            _ => {}
        }
        let count = version.logical_count.ok_or_else(|| {
            StewardError::DeltaLake(
                "series version has a logical_leaf_hash but no logical_count".to_string(),
            )
        })?;
        let count = u64::try_from(count).map_err(|_| {
            StewardError::DeltaLake("series version has a negative logical_count".to_string())
        })?;
        if count == 0 {
            return Err(StewardError::DeltaLake(
                "series version logical_count must be positive".to_string(),
            ));
        }
        frontier
            .append(leaf_hash)
            .map_err(StewardError::DeltaLake)?;
        logical_count = logical_count.checked_add(count).ok_or_else(|| {
            StewardError::DeltaLake("series logical_count aggregate overflow".to_string())
        })?;
        if let Some(min) = version.meta.min_event_time {
            min_event_time = Some(min_event_time.map_or(min, |current| current.min(min)));
        }
        if let Some(max) = version.meta.max_event_time {
            max_event_time = Some(max_event_time.map_or(max, |current| current.max(max)));
        }
        logical_attributes = canonical_leaf_attributes(version)?;
        latest_meta = Some(version.meta.clone());
        appended_leaf = true;
    }

    let manifest = SeriesManifest::new(
        payload_kind,
        logical_count,
        frontier.leaf_count(),
        min_event_time,
        max_event_time,
        logical_attributes,
        frontier,
    )
    .map_err(StewardError::DeltaLake)?;
    // Until the first logical leaf, the latest empty version supplies the mtime,
    // just as it does when folding the complete history.
    let timestamp = if manifest.leaf_count() == 0
        && let Some(last) = appended.last()
    {
        last.meta.timestamp
    } else {
        latest_meta
            .as_ref()
            .and_then(|metadata| metadata.timestamp)
            .or_else(|| appended.last().and_then(|version| version.meta.timestamp))
    };
    let meta = VersionMeta {
        timestamp,
        min_event_time,
        max_event_time,
        extended_attributes: if appended_leaf {
            latest_meta.and_then(|metadata| metadata.extended_attributes)
        } else {
            prior_meta.and_then(|metadata| metadata.extended_attributes.clone())
        },
    };
    Ok((manifest, meta))
}

/// Build a series node's `watertown.series.v3` [`SeriesManifest`] and its single
/// aggregate [`VersionMeta`] from its live versions in fold order (oldest
/// first).
///
/// A version with no persisted `logical_leaf_hash` contributes no leaf
/// (skipped when building the ordered leaf sequence and the
/// `logical_count`/event-bounds aggregates) ONLY when it is truly empty
/// (`blob_size == 0`) -- a genuine metadata-only touch. A NONEMPTY leafless
/// live version is corruption (BLOCKER 3, `docs/planning/0097-logical-series/logical-series-identity-design.md`:
/// every public write path stamps `stamp_logical_leaf` before a nonempty
/// series row can commit) and is rejected with an error rather than
/// silently dropped, since silently skipping it would erase a real logical
/// leaf from the series' identity without a trace.
/// A leaf-bearing table version must carry its own
/// `series_schema_fingerprint`; table versions are not required to agree.
/// A metadata-only touch contributes no leaf and therefore no schema to the
/// manifest.
///
/// The returned `VersionMeta` -- the *one* series-level metadata record a v2
/// series tree entry carries (`docs/planning/0097-logical-series/logical-series-identity-design.md`,
/// rather than one per physical version as v1 did) -- takes its timestamp
/// and attributes from the latest version that contributed a leaf (the
/// latest *logical* append), alongside the aggregate event bounds.
///
/// # Errors
///
/// Returns an error if `entry_type` is not a series type, if a nonempty
/// version has no `logical_leaf_hash` (corrupt row), if a leaf-bearing
/// version is missing its `logical_count`, if the aggregate `logical_count`
/// overflows `u64`, if a leaf-bearing table version has no schema
/// fingerprint, or if the assembled manifest fails
/// [`SeriesManifest::new`]'s invariants.
pub(crate) fn build_series_manifest(
    entry_type: EntryType,
    versions: &[SeriesVersionData],
) -> Result<(SeriesManifest, VersionMeta), StewardError> {
    let payload_kind = match entry_type {
        EntryType::FilePhysicalSeries => PayloadKind::File,
        EntryType::TablePhysicalSeries => PayloadKind::Table,
        other => {
            return Err(StewardError::DeltaLake(format!(
                "build_series_manifest called for non-series entry type {other:?}"
            )));
        }
    };

    let mut leaf_hashes: Vec<ObjectHash> = Vec::new();
    let mut logical_count: u64 = 0;
    let mut min_event_time: Option<i64> = None;
    let mut max_event_time: Option<i64> = None;
    let mut latest_meta: Option<VersionMeta> = None;
    let mut latest_raw_attrs: Option<String> = None;

    for v in versions {
        let Some(leaf_hash) = v.logical_leaf_hash else {
            // A leafless live version is only legitimate when it is truly
            // empty (zero physical bytes): a metadata-only touch that
            // carries no content of its own. A nonempty leafless row means
            // `stamp_logical_leaf` was bypassed or failed silently upstream
            // -- BLOCKER 3 requires this be treated as corruption here, not
            // silently skipped, since silently skipping it would drop a
            // real logical leaf from the series' identity without a trace.
            if v.blob_size > 0 {
                return Err(StewardError::DeltaLake(format!(
                    "series version at timestamp {:?} is nonempty ({} bytes) but has no \
                     logical_leaf_hash -- corrupt row (persisted-leaf invariant violated)",
                    v.meta.timestamp, v.blob_size
                )));
            }
            continue;
        };
        match payload_kind {
            PayloadKind::Table if v.schema_fingerprint.is_none() => {
                return Err(StewardError::DeltaLake(
                    "leaf-bearing table series version has no series_schema_fingerprint"
                        .to_string(),
                ));
            }
            PayloadKind::File if v.schema_fingerprint.is_some() => {
                return Err(StewardError::DeltaLake(
                    "leaf-bearing file series version must not carry a series_schema_fingerprint"
                        .to_string(),
                ));
            }
            _ => {}
        }
        leaf_hashes.push(leaf_hash);
        let count = v.logical_count.ok_or_else(|| {
            StewardError::DeltaLake(
                "series version has a logical_leaf_hash but no logical_count".to_string(),
            )
        })?;
        let count = u64::try_from(count).map_err(|_| {
            StewardError::DeltaLake("series version has a negative logical_count".to_string())
        })?;
        logical_count = logical_count.checked_add(count).ok_or_else(|| {
            StewardError::DeltaLake("series logical_count aggregate overflow".to_string())
        })?;
        if let Some(min) = v.meta.min_event_time {
            min_event_time = Some(min_event_time.map_or(min, |cur: i64| cur.min(min)));
        }
        if let Some(max) = v.meta.max_event_time {
            max_event_time = Some(max_event_time.map_or(max, |cur: i64| cur.max(max)));
        }
        latest_meta = Some(v.meta.clone());
        latest_raw_attrs = v.raw_extended_attributes.clone();
    }

    let merkle_frontier = MerkleFrontier::from_leaves(&leaf_hashes);
    let logical_attributes = match &latest_raw_attrs {
        Some(json) => Some(
            encode_canonical_attributes(json)
                .map_err(|e| StewardError::DeltaLake(format!("logical attributes: {e}")))?,
        ),
        None => None,
    };

    let manifest = SeriesManifest::new(
        payload_kind,
        logical_count,
        leaf_hashes.len() as u64,
        min_event_time,
        max_event_time,
        logical_attributes,
        merkle_frontier,
    )
    .map_err(StewardError::DeltaLake)?;

    let meta = VersionMeta {
        timestamp: latest_meta
            .as_ref()
            .and_then(|m| m.timestamp)
            .or_else(|| versions.last().and_then(|v| v.meta.timestamp)),
        min_event_time,
        max_event_time,
        extended_attributes: latest_meta.and_then(|m| m.extended_attributes),
    };

    Ok((manifest, meta))
}

/// Build a whole-range root pack index for one fully folded current
/// series, directly from its already-persisted rows -- no payload bytes are
/// read, decoded, concatenated, or re-encoded, and no new physical object is
/// minted.
///
/// This replaces the earlier production path that rebuilt/reuploaded an
/// entire series as one in-memory object under a `u64::MAX` layout cap
/// (quadratic remote storage for a series that grows by repeated small
/// appends, since every push re-encoded and republished everything again).
/// The native `Oplog` already stores, per append, the physical blob hash
/// ([`SeriesVersionData::blob_hash`]) the ordinary content push already
/// publishes (inline or external, [`super::hash_child`]'s
/// `record_blob` call) alongside the persisted logical leaf hash/count/
/// schema/bounds/attrs
/// (`docs/planning/0097-logical-series/logical-series-identity-design.md`'s persisted-leaf invariant).
/// The pack index is therefore built by pairing each leaf-bearing version's
/// already-published physical object with its own persisted per-leaf
/// metadata -- the exact "one-object-per-append" physical stream, never
/// merged or re-split.
///
/// A series with `leaf_count() == 0` needs no cover
/// ([`sync_store::content::select_exact_cover`] already special-cases an
/// empty series) and returns `Ok(None)`.
///
/// Deterministic and idempotent: called with the same persisted
/// [`SeriesPackMaterial`], this always produces byte-identical
/// [`sync_store::content::PackIndex`] encodings. Initial publication and explicit full
/// materialization may call it repeatedly without diverging; ordinary
/// appends use [`build_series_segment_pack`] over only their new suffix.
///
/// # Errors
///
/// Returns an error if a leaf-bearing version's canonical logical
/// attributes cannot be re-encoded, if constructing the full-range Merkle
/// proof or the pack index itself is rejected (which would mean this
/// pond's own persisted rows disagree with the manifest it just folded from
/// those same rows -- an internal bug, not user error), or if the freshly
/// built pack fails its own self-check against `material.manifest`.
pub(crate) fn build_initial_pack_index(
    material: &SeriesPackMaterial,
) -> Result<Option<sync_store::content::PackIndex>, StewardError> {
    if !matches!(
        material.entry_type,
        EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
    ) {
        return Err(StewardError::DeltaLake(format!(
            "series pack material carries an unexpected entry type {:?}",
            material.entry_type
        )));
    }
    if material.manifest.leaf_count() == 0 {
        return Ok(None);
    }
    build_series_segment_pack(
        material.series_hash,
        material.entry_type,
        &material.manifest,
        None,
        0,
        &MerkleFrontier::empty(),
        &material.versions,
    )
    .map(Some)
}

/// Build one canonical linked segment ending at `manifest`.
///
/// `versions` contains only the newly appended rows for ordinary commits.
/// The prior manifest's compact frontier supplies the complete historical
/// prefix proof, so descriptor construction, physical spans, and proof bytes
/// are proportional to this suffix plus at most 64 frontier hashes.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_series_segment_pack(
    series_hash: ObjectHash,
    entry_type: EntryType,
    manifest: &SeriesManifest,
    parent_series_hash: Option<ObjectHash>,
    leaf_start: u64,
    prefix_frontier: &MerkleFrontier,
    versions: &[SeriesVersionData],
) -> Result<sync_store::content::PackIndex, StewardError> {
    if !matches!(
        entry_type,
        EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
    ) {
        return Err(StewardError::DeltaLake(format!(
            "series pack material carries an unexpected entry type {entry_type:?}"
        )));
    }
    if prefix_frontier.leaf_count() != leaf_start {
        return Err(StewardError::Content(format!(
            "series segment starts at leaf {leaf_start} but its prefix frontier contains {} leaves",
            prefix_frontier.leaf_count()
        )));
    }
    let leaf_versions = versions
        .iter()
        .filter(|version| version.logical_leaf_hash.is_some())
        .collect::<Vec<_>>();
    if leaf_versions.is_empty() {
        return Err(StewardError::Content(
            "cannot build a series segment without a logical leaf".to_string(),
        ));
    }

    let mut range_leaf_hashes = Vec::with_capacity(leaf_versions.len());
    let mut object_spans = Vec::with_capacity(leaf_versions.len());
    let mut leaf_descriptors = Vec::with_capacity(leaf_versions.len());
    let mut logical_cursor: u64 = 0;
    let mut physical_byte_count: u64 = 0;
    for v in &leaf_versions {
        let leaf_hash = v.logical_leaf_hash.ok_or_else(|| {
            StewardError::Content(
                "internal: a version filtered for Some(logical_leaf_hash) above lost it -- \
                 corrupt SeriesPackMaterial"
                    .to_string(),
            )
        })?;
        let logical_count = v.logical_count.ok_or_else(|| {
            StewardError::Content(
                "leaf-bearing series version has a logical_leaf_hash but no logical_count"
                    .to_string(),
            )
        })?;
        let logical_count = u64::try_from(logical_count).map_err(|_| {
            StewardError::Content("series version logical_count is negative".to_string())
        })?;
        let attrs = canonical_leaf_attributes(v)?;
        let descriptor = sync_store::content::PackLeafDescriptor::new_with_leaf_hash_and_schema(
            leaf_hash,
            logical_count,
            v.schema_fingerprint,
            v.meta.min_event_time,
            v.meta.max_event_time,
            attrs,
        )
        .map_err(StewardError::Content)?;
        range_leaf_hashes.push(leaf_hash);
        let logical_end = logical_cursor.checked_add(logical_count).ok_or_else(|| {
            StewardError::Content("series logical object span overflow".to_string())
        })?;
        let physical_end = physical_byte_count
            .checked_add(v.blob_size)
            .ok_or_else(|| {
                StewardError::Content("series physical_byte_count aggregate overflow".to_string())
            })?;
        object_spans.push(
            sync_store::content::PackObjectSpan::new(
                v.blob_hash,
                logical_cursor,
                logical_end,
                physical_byte_count,
                physical_end,
            )
            .map_err(StewardError::Content)?,
        );
        logical_cursor = logical_end;
        physical_byte_count = physical_end;
        leaf_descriptors.push(descriptor);
    }

    let range_leaf_count = u64::try_from(range_leaf_hashes.len())
        .map_err(|_| StewardError::Content("series segment leaf count exceeds u64".to_string()))?;
    let leaf_end = leaf_start
        .checked_add(range_leaf_count)
        .ok_or_else(|| StewardError::Content("series segment leaf range overflow".to_string()))?;
    if leaf_end != manifest.leaf_count() {
        return Err(StewardError::Content(format!(
            "series segment [{leaf_start}, {leaf_end}) does not end at manifest leaf count {}",
            manifest.leaf_count()
        )));
    }
    let range_proof = generate_append_range_proof(prefix_frontier, range_leaf_hashes.len())
        .map_err(StewardError::Content)?;
    let range_root = manifest.leaf_merkle_root();

    let pack = sync_store::content::PackIndex::new_segment_with_spans(
        series_hash,
        parent_series_hash,
        leaf_start,
        leaf_end,
        manifest.leaf_count(),
        range_root,
        range_proof,
        object_spans,
        logical_cursor,
        physical_byte_count,
        leaf_descriptors,
    )
    .map_err(StewardError::Content)?;
    pack.validate_series_segment()
        .map_err(StewardError::Content)?;

    // Self-check before ever handing this pack to a publisher: a pack built
    // from this pond's own just-folded rows must verify against the
    // manifest those same rows just folded to, or the persisted state and
    // the fold disagree -- an internal bug that must not be published.
    sync_store::content::verify_pack_against_manifest(
        series_hash,
        manifest,
        &pack,
        &range_leaf_hashes,
    )
    .map_err(StewardError::Content)?;

    Ok(pack)
}

/// This version's `logical_attributes`, re-encoded canonically (see
/// [`encode_canonical_attributes`]), or `None` when the version carries no
/// extended attributes -- matching [`sync_store::content::FileLeafInput`]/
/// [`sync_store::content::TableLeafInput`]'s absent-vs-empty convention.
///
/// Also reused by `crate::pack_maintenance`'s repack paths (`pub(crate)`)
/// so a repack's own [`PackLeafDescriptor`](sync_store::content::PackLeafDescriptor)s
/// use the identical canonicalization the initial pack publication path
/// does.
pub(crate) fn canonical_leaf_attributes(
    version: &SeriesVersionData,
) -> Result<Option<Vec<u8>>, StewardError> {
    match &version.raw_extended_attributes {
        Some(json) => Ok(Some(encode_canonical_attributes(json).map_err(|e| {
            StewardError::Content(format!("logical attributes: {e}"))
        })?)),
        None => Ok(None),
    }
}
