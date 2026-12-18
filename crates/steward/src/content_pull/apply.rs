// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Prepare the physical suffix payloads, then write the ordered plan inside the caller's transaction.

mod file_series;
mod table_series;

use super::plan::{ApplyOp, PlannedVersion, PullPlan, VersionSource};
use super::{FetchedGraph, FetchedSeriesV2, series_v2, verify};
use crate::{ContentSource, StewardError};
use file_series::materialize_file_series_v2;
use std::collections::{BTreeSet, HashMap, HashSet};
use sync_store::content::{ObjectHash, PackIndex, PackLeafDescriptor, PackObjectSpan, VersionMeta};
pub(crate) use table_series::decode_table_object;
use table_series::materialize_table_series_v2;
use tinyfs::{EntryType, NodeID, WD};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

/// Bound the aggregate inline payload retained by the exact suffix query.
///
/// Physical objects at or above `LARGE_FILE_THRESHOLD` are external and
/// streamed, so they do not contribute. Refusing a pathological collection of
/// tiny inline objects before querying is safer than risking an allocator OOM,
/// and aligns the retained payload ceiling with the default remote burst gate.
const MAX_INLINE_PACK_PREFETCH_BYTES: u64 = 64 * 1024 * 1024;

impl PullPlan {
    /// Apply an ordered plan within an open transaction, adopting source node ids.
    /// Small versions write from buffered bytes; large external versions stream
    /// from the remote blob store straight into the writer, never buffered (D7).
    /// A v2 series consumes its exact, prevalidated suffix-payload plan and
    /// independently re-verifies each suffix leaf before writing it (see
    /// [`materialize_series_v2`]). Inline payloads were fetched in one exact batch
    /// before the transaction opened; cache misses stream only from external blob
    /// storage and never fall back to object point queries.
    pub(super) async fn apply(
        &self,
        root_wd: WD,
        remote: &dyn ContentSource,
        pack_objects: &mut PreparedPackObjects,
    ) -> Result<(), StewardError> {
        let mut dir_wd: HashMap<String, WD> = HashMap::new();
        let _ = dir_wd.insert(self.root_node_id.clone(), root_wd.clone());

        for op in &self.ops {
            match op {
                ApplyOp::Delete { parent_path, name } => {
                    let pwd = if parent_path.is_empty() {
                        root_wd.clone()
                    } else {
                        root_wd.open_dir_path(parent_path).await?
                    };
                    pwd.remove_entry(name).await?;
                }
                ApplyOp::Rename { parent, old, new } => {
                    parent_wd(&dir_wd, parent)?.rename_entry(old, new).await?;
                }
                ApplyOp::Dir {
                    parent,
                    name,
                    node_id,
                    create,
                } => {
                    let pwd = parent_wd(&dir_wd, parent)?.clone();
                    let child = if *create {
                        pwd.insert_directory_with_id(name, parse_node_id(node_id)?)
                            .await?
                    } else {
                        pwd.open_dir_path(name).await?
                    };
                    let _ = dir_wd.insert(node_id.clone(), child);
                }
                ApplyOp::File {
                    parent,
                    name,
                    node_id,
                    create,
                    entry_type,
                    versions,
                } => {
                    let pwd = parent_wd(&dir_wd, parent)?;
                    let mut remaining = versions.iter();
                    if *create {
                        // The first version is written through the writer returned
                        // at creation: a pending file has no row to re-resolve by
                        // path yet.  An adopted file always has at least one
                        // version, but tolerate an empty create defensively.
                        if let Some(first) = remaining.next() {
                            let writer = pwd
                                .create_file_with_id(name, parse_node_id(node_id)?)
                                .await?;
                            write_version(name, writer, first, *entry_type, remote).await?;
                        }
                    }
                    for version in remaining {
                        let writer = pwd.async_writer_path_with_type(name, *entry_type).await?;
                        write_version(name, writer, version, *entry_type, remote).await?;
                    }
                }
                ApplyOp::Symlink {
                    parent,
                    name,
                    node_id,
                    create,
                    target,
                    mtime,
                } => {
                    let pwd = parent_wd(&dir_wd, parent)?;
                    if !create {
                        pwd.remove_entry(name).await?;
                    }
                    pwd.insert_symlink_with_id(name, parse_node_id(node_id)?, target, *mtime)
                        .await?;
                }
                ApplyOp::Dynamic {
                    parent,
                    name,
                    node_id,
                    create,
                    factory,
                    config,
                    mtime,
                } => {
                    let pwd = parent_wd(&dir_wd, parent)?;
                    if !create {
                        pwd.remove_entry(name).await?;
                    }
                    pwd.insert_dynamic_with_id(
                        name,
                        parse_node_id(node_id)?,
                        factory,
                        config.clone(),
                        *mtime,
                    )
                    .await?;
                }
                ApplyOp::SeriesV2 {
                    parent,
                    name,
                    node_id,
                    create,
                    entry_type,
                    manifest_hash,
                    leaves_from,
                    replicated_mtime,
                } => {
                    let pwd = parent_wd(&dir_wd, parent)?.clone();
                    let series = series_v2(&self.graph, *manifest_hash)?;
                    materialize_series_v2(
                        &pwd,
                        name,
                        parse_node_id(node_id)?,
                        *create,
                        *entry_type,
                        series,
                        remote,
                        pack_objects,
                        *leaves_from,
                        *replicated_mtime,
                    )
                    .await?;
                }
            }
        }
        if !pack_objects.uses.is_empty() || !pack_objects.cache.is_empty() {
            return Err(StewardError::Content(
                "physical pack object cache retained unconsumed planned uses".to_string(),
            ));
        }
        Ok(())
    }
}

struct PackObjectPlan {
    uses: HashMap<ObjectHash, usize>,
    expected_lengths: HashMap<ObjectHash, u64>,
    inline_bytes: u64,
}

fn pack_object_plan(ops: &[ApplyOp], graph: &FetchedGraph) -> Result<PackObjectPlan, StewardError> {
    let mut uses = HashMap::new();
    let mut expected_lengths = HashMap::new();
    let mut inline_bytes = 0u64;
    for op in ops {
        let ApplyOp::SeriesV2 {
            manifest_hash,
            leaves_from,
            ..
        } = op
        else {
            continue;
        };
        let series = series_v2(graph, *manifest_hash)?;
        for (_, pack) in &series.packs {
            let Some(suffix) = PackSuffix::new(pack, *leaves_from)? else {
                continue;
            };
            for span in suffix.spans() {
                let hash = span.object_hash();
                let physical_len = span.physical_len();
                match expected_lengths.entry(hash) {
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let _ = entry.insert(physical_len);
                        if physical_len
                            < u64::try_from(tlogfs::large_files::LARGE_FILE_THRESHOLD)
                                .unwrap_or(u64::MAX)
                        {
                            inline_bytes =
                                inline_bytes.checked_add(physical_len).ok_or_else(|| {
                                    StewardError::Content(
                                        "inline physical pack object size sum overflows u64"
                                            .to_string(),
                                    )
                                })?;
                        }
                    }
                    std::collections::hash_map::Entry::Occupied(entry)
                        if *entry.get() != physical_len =>
                    {
                        return Err(StewardError::Content(format!(
                            "physical pack object {hash} has conflicting declared lengths {} and \
                             {physical_len}",
                            entry.get()
                        )));
                    }
                    std::collections::hash_map::Entry::Occupied(_) => {}
                }
                let count = uses.entry(hash).or_insert(0usize);
                *count = count.checked_add(1).ok_or_else(|| {
                    StewardError::Content(
                        "physical pack object use count overflows usize".to_string(),
                    )
                })?;
            }
        }
    }
    Ok(PackObjectPlan {
        uses,
        expected_lengths,
        inline_bytes,
    })
}

fn validate_inline_prefetch_size(inline_bytes: u64, limit: u64) -> Result<(), StewardError> {
    if inline_bytes > limit {
        return Err(StewardError::Content(format!(
            "exact suffix payload batch could retain {inline_bytes} inline bytes, exceeding the \
             {limit}-byte safety limit; refusing before reading remote payloads"
        )));
    }
    Ok(())
}

/// The exact physical pack-object work remaining after every destination
/// series prefix has been validated.
///
/// `uses` bounds transaction-wide deduplication and releases each object after
/// its last consumer. `cache` starts with every inline object returned by one
/// exact [`ContentSource::get_objects`] call. A planned hash absent from that
/// batch is treated only as a possible external blob; materialization streams
/// it through [`ContentSource::get_blob_reader`] and fails if it is absent
/// there too. It never probes [`ContentSource::get_object`].
pub(super) struct PreparedPackObjects {
    uses: HashMap<ObjectHash, usize>,
    inline_expected: HashSet<ObjectHash>,
    cache: HashMap<ObjectHash, VerifiedPackObject>,
}

impl PullPlan {
    /// Prepare suffix payloads after planning has authenticated destination
    /// prefixes, but before a destination write transaction is opened.
    pub(super) async fn prepare_pack_objects(
        &self,
        remote: &dyn ContentSource,
    ) -> Result<PreparedPackObjects, StewardError> {
        let plan = pack_object_plan(&self.ops, &self.graph)?;
        validate_inline_prefetch_size(plan.inline_bytes, MAX_INLINE_PACK_PREFETCH_BYTES)?;
        let mut hashes = Vec::new();
        let threshold =
            u64::try_from(tlogfs::large_files::LARGE_FILE_THRESHOLD).unwrap_or(u64::MAX);
        for hash in plan.uses.keys().copied().collect::<BTreeSet<_>>() {
            let expected = plan.expected_lengths[&hash];
            if let Some(actual) = remote.object_size(hash).await? {
                if actual != expected {
                    return Err(StewardError::Content(format!(
                        "physical object {hash} has receipt length {actual}, but its pack span \
                     declares {expected}"
                    )));
                }
                if actual < threshold {
                    hashes.push(hash);
                }
            }
        }
        let inline_expected = hashes.iter().copied().collect::<HashSet<_>>();
        let mut cache = HashMap::new();
        if !hashes.is_empty() {
            let inline = remote.get_objects(&hashes).await.map_err(|e| {
                StewardError::Content(format!("prefetch physical pack objects: {e}"))
            })?;
            let mut actual_inline_bytes = 0u64;
            for (hash, bytes) in inline {
                let Some(expected_len) = plan.expected_lengths.get(&hash).copied() else {
                    return Err(StewardError::Content(format!(
                        "physical pack object prefetch returned unexpected key {hash}"
                    )));
                };
                verify(hash, &bytes)?;
                let actual_len = u64::try_from(bytes.len()).map_err(|_| {
                    StewardError::Content(format!(
                        "physical pack object {hash} length does not fit in u64"
                    ))
                })?;
                if actual_len != expected_len {
                    return Err(StewardError::Content(format!(
                        "physical object {hash} has {actual_len} byte(s), but its v4 pack span declares \
                     {expected_len}"
                    )));
                }
                actual_inline_bytes =
                    actual_inline_bytes.checked_add(actual_len).ok_or_else(|| {
                        StewardError::Content(
                            "returned inline physical pack object size sum overflows u64"
                                .to_string(),
                        )
                    })?;
                let _ = cache.insert(hash, VerifiedPackObject::Memory(bytes::Bytes::from(bytes)));
            }
            validate_inline_prefetch_size(actual_inline_bytes, MAX_INLINE_PACK_PREFETCH_BYTES)?;
        }
        Ok(PreparedPackObjects {
            uses: plan.uses,
            inline_expected,
            cache,
        })
    }
}

/// Write one file/series version through `writer`, then finalize it.  An inline
/// version copies buffered bytes; an external version streams from the remote
/// blob store in bounded chunks, re-hashing to enforce content addressing so a
/// large blob never lands in a single buffer (D7).
async fn write_version(
    name: &str,
    mut writer: std::pin::Pin<Box<dyn tinyfs::FileMetadataWriter>>,
    version: &PlannedVersion,
    entry_type: EntryType,
    remote: &dyn ContentSource,
) -> Result<(), StewardError> {
    match &version.source {
        VersionSource::Inline(bytes) => {
            writer.write_all(bytes).await?;
        }
        VersionSource::External(hash) => {
            stream_external_blob(&mut writer, *hash, remote).await?;
        }
    }
    finalize_writer(name, writer, entry_type, &version.meta).await
}

/// Stream a large external blob from the remote blob store into `writer` in
/// bounded chunks, hashing as it passes; the streamed bytes must hash to `hash`
/// or content addressing is violated and the rebuild fails.
async fn stream_external_blob(
    writer: &mut std::pin::Pin<Box<dyn tinyfs::FileMetadataWriter>>,
    hash: ObjectHash,
    remote: &dyn ContentSource,
) -> Result<(), StewardError> {
    use tokio::io::AsyncReadExt;
    let mut reader = remote
        .get_blob_reader(hash)
        .await
        .map_err(|e| StewardError::Content(format!("open external blob: {e}")))?
        .ok_or_else(|| {
            StewardError::Content(format!(
                "external blob {} vanished from the remote before rebuild",
                hash.to_hex()
            ))
        })?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 8 * 1024 * 1024];
    loop {
        let n = reader
            .read(&mut buf)
            .await
            .map_err(|e| StewardError::Content(format!("read external blob: {e}")))?;
        if n == 0 {
            break;
        }
        let _ = hasher.update(&buf[..n]);
        writer.write_all(&buf[..n]).await?;
    }
    let computed = ObjectHash::from_bytes(*hasher.finalize().as_bytes());
    if computed != hash {
        return Err(StewardError::Content(format!(
            "external blob streamed as {} but hashes to {}",
            hash.to_hex(),
            computed.to_hex()
        )));
    }
    Ok(())
}

/// Finalize a version writer, reapplying the node metadata the source recorded.
///
/// The mtime, when carried, is adopted verbatim so the mirrored version keeps
/// the timestamp it was originally written with rather than claiming to have
/// been modified at pull time. When the source recorded an event-time range,
/// the replica sets it explicitly so the replicated node carries the same
/// bounds as the original. Otherwise a table series can still recover its range
/// from the parquet footer it just wrote (which also shuts the writer down);
/// every other kind just closes, leaving the bounds NULL as before.
pub(crate) async fn finalize_writer(
    name: &str,
    mut writer: std::pin::Pin<Box<dyn tinyfs::FileMetadataWriter>>,
    entry_type: EntryType,
    meta: &VersionMeta,
) -> Result<(), StewardError> {
    if let Some(mtime) = meta.timestamp {
        writer.set_mtime(mtime);
    }
    let apply = (|| -> Result<(), StewardError> {
        let attrs = meta
            .extended_attributes
            .as_deref()
            .map(|s| tinyfs::LogicalAttributes::parse(s.as_bytes()))
            .transpose()?;
        match (meta.min_event_time, meta.max_event_time) {
            (Some(min), Some(max)) if min <= max => {
                writer.set_temporal_metadata(min, max, timestamp_column(attrs.as_ref()))
            }
            (None, None) => {}
            (lo, hi) => {
                return Err(StewardError::Content(format!(
                    "invalid event-time range min_event_time={lo:?}, max_event_time={hi:?}"
                )));
            }
        }
        if let Some(attrs) = attrs {
            writer.set_logical_attributes(attrs)?;
        }
        Ok(())
    })();
    if let Err(e) = apply {
        let close = writer.shutdown().await;
        return Err(StewardError::Content(format!(
            "apply metadata for {name:?}: {e}{}",
            close
                .err()
                .map(|e| format!("; closing writer: {e}"))
                .unwrap_or_default()
        )));
    }
    if meta.bounds().is_none() && entry_type == EntryType::TablePhysicalSeries {
        let _ = writer.infer_temporal_bounds().await?;
    } else {
        writer.shutdown().await?;
    }
    Ok(())
}

enum VerifiedPackObject {
    Memory(bytes::Bytes),
    File { file: std::fs::File, len: u64 },
}

impl VerifiedPackObject {
    fn len(&self) -> u64 {
        match self {
            Self::Memory(bytes) => bytes.len() as u64,
            Self::File { len, .. } => *len,
        }
    }

    fn validate_len(&self, hash: ObjectHash, expected_len: u64) -> Result<(), StewardError> {
        if self.len() != expected_len {
            return Err(StewardError::Content(format!(
                "physical object {hash} has {} byte(s), but its v4 pack span declares {expected_len}",
                self.len()
            )));
        }
        Ok(())
    }
}

async fn ensure_pack_object<'a>(
    remote: &dyn ContentSource,
    span: &PackObjectSpan,
    prepared: &'a mut PreparedPackObjects,
) -> Result<&'a VerifiedPackObject, StewardError> {
    let hash = span.object_hash();
    let expected_len = span.physical_len();
    if let std::collections::hash_map::Entry::Vacant(entry) = prepared.cache.entry(hash) {
        if prepared.inline_expected.contains(&hash) {
            return Err(StewardError::Content(format!(
                "inline physical object {hash} was omitted from the exact payload fetch"
            )));
        }
        let (file, len) = spool_external_object(remote, hash).await?;
        let object = VerifiedPackObject::File { file, len };
        let _ = entry.insert(object);
    }
    let object = prepared
        .cache
        .get(&hash)
        .expect("pack object was found or inserted above");
    object.validate_len(hash, expected_len)?;
    Ok(object)
}

fn release_pack_object(
    hash: ObjectHash,
    prepared: &mut PreparedPackObjects,
) -> Result<(), StewardError> {
    let remaining = prepared.uses.get_mut(&hash).ok_or_else(|| {
        StewardError::Content(format!(
            "physical object {hash} was fetched without a planned use"
        ))
    })?;
    *remaining = remaining.checked_sub(1).ok_or_else(|| {
        StewardError::Content(format!("physical object {hash} use count underflow"))
    })?;
    if *remaining == 0 {
        let _ = prepared.uses.remove(&hash);
        let _ = prepared.cache.remove(&hash);
    }
    Ok(())
}

struct PackSuffix<'a> {
    first_descriptor: usize,
    logical_prefix: u64,
    object_spans: &'a [PackObjectSpan],
}

impl<'a> PackSuffix<'a> {
    fn new(pack: &'a PackIndex, leaves_from: u64) -> Result<Option<Self>, StewardError> {
        if leaves_from >= pack.leaf_end() {
            return Ok(None);
        }
        let skipped_leaves = leaves_from
            .saturating_sub(pack.leaf_start())
            .min(pack.leaf_end() - pack.leaf_start());
        let skipped = usize::try_from(skipped_leaves).map_err(|_| {
            StewardError::Content("pack suffix leaf offset does not fit in usize".to_string())
        })?;
        let logical_prefix =
            pack.leaf_descriptors()[..skipped]
                .iter()
                .try_fold(0u64, |sum, descriptor| {
                    sum.checked_add(descriptor.logical_count()).ok_or_else(|| {
                        StewardError::Content(
                            "pack descriptor logical prefix overflows u64 during materialization"
                                .to_string(),
                        )
                    })
                })?;
        Ok(Some(Self {
            first_descriptor: skipped,
            logical_prefix,
            object_spans: pack.object_spans(),
        }))
    }

    fn spans(&self) -> impl Iterator<Item = &PackObjectSpan> {
        self.object_spans
            .iter()
            .filter(|span| span.logical_end() > self.logical_prefix)
    }
}

/// Materialize a verified `watertown.series.v3` logical series into the destination
/// as native tlogfs rows (release blocker item 1,
/// `docs/planning/0097-logical-series/logical-series-identity-design.md`).
///
/// Writes exactly one Oplog append per logical leaf
/// (`crates/tlogfs/src/series_identity.rs`), in leaf order, skipping every
/// leaf before `leaves_from` (already held by the target) and independently
/// re-verifying every leaf about to be written against its authenticated v3
/// descriptor hash *before* handing it to a writer. Physical objects are
/// prepared in one exact inline-object batch after prefix validation, and only
/// when their logical span intersects the missing suffix. Missing inline
/// values stream from external blob storage without any object point lookup.
async fn materialize_series_v2(
    pwd: &WD,
    name: &str,
    node_id: NodeID,
    create: bool,
    entry_type: EntryType,
    series: &FetchedSeriesV2,
    remote: &dyn ContentSource,
    pack_objects: &mut PreparedPackObjects,
    leaves_from: u64,
    replicated_mtime: Option<i64>,
) -> Result<(), StewardError> {
    match entry_type {
        EntryType::FilePhysicalSeries => {
            materialize_file_series_v2(
                pwd,
                name,
                node_id,
                create,
                series,
                remote,
                pack_objects,
                leaves_from,
                replicated_mtime,
            )
            .await
        }
        EntryType::TablePhysicalSeries => {
            materialize_table_series_v2(
                pwd,
                name,
                node_id,
                create,
                series,
                remote,
                pack_objects,
                leaves_from,
                replicated_mtime,
            )
            .await
        }
        other => Err(StewardError::Content(format!(
            "materialize_series_v2 called for non-series entry type {other:?}"
        ))),
    }
}

/// Reapply one v2 logical leaf's own event-time bounds, timestamp-column
/// attribute, and any other canonical logical attributes on `writer`,
/// reproducing byte-identical logical-attributes JSON to what the source
/// wrote -- exact bytes via
/// [`tinyfs::FileMetadataWriter::set_logical_attributes`], not just
/// the single `timestamp_column` key `set_temporal_metadata` alone can
/// carry (release blocker item 2, `docs/planning/0097-logical-series/logical-series-identity-design.md`)
/// -- so the destination's own `stamp_logical_leaf` recomputes the
/// identical leaf hash from identical inputs (`min_event_time`,
/// `max_event_time`, `extended_attributes`).
///
/// # Errors
///
/// Returns an error if the descriptor carries only one of `min_event_time`/
/// `max_event_time` (a real writer always sets both together via
/// `set_temporal_metadata`, or neither) -- treated as unsupported/corrupt
/// rather than guessed at.
fn apply_descriptor_bounds(
    writer: &mut std::pin::Pin<Box<dyn tinyfs::FileMetadataWriter>>,
    descriptor: &PackLeafDescriptor,
) -> Result<(), StewardError> {
    let attrs = descriptor
        .logical_attributes()
        .map(tinyfs::LogicalAttributes::from_canonical)
        .transpose()?;
    match (descriptor.min_event_time(), descriptor.max_event_time()) {
        (Some(min), Some(max)) => {
            writer.set_temporal_metadata(min, max, timestamp_column(attrs.as_ref()));
        }
        (None, None) => {}
        _ => {
            return Err(StewardError::Content(
                "v2 leaf descriptor carries only one of min_event_time/max_event_time; a \
                 legitimate writer always sets both together or neither"
                    .to_string(),
            ));
        }
    }
    if let Some(attrs) = attrs {
        writer.set_logical_attributes(attrs)?;
    }
    Ok(())
}

fn timestamp_column(attrs: Option<&tinyfs::LogicalAttributes>) -> String {
    attrs
        .and_then(tinyfs::LogicalAttributes::timestamp_column)
        .unwrap_or("Timestamp")
        .to_owned()
}

/// Look up a parent directory's working directory by `node_id`, erroring if it
/// was not materialized earlier in the breadth-first plan.
fn parent_wd<'a>(dir_wd: &'a HashMap<String, WD>, node_id: &str) -> Result<&'a WD, StewardError> {
    dir_wd.get(node_id).ok_or_else(|| {
        StewardError::Content(format!(
            "parent directory {node_id} was not materialized before its child"
        ))
    })
}

/// Parse a manifest `node_id` string into a [`NodeID`].
fn parse_node_id(node_id: &str) -> Result<NodeID, StewardError> {
    NodeID::from_hex_string(node_id)
        .map_err(|e| StewardError::Content(format!("invalid node_id {node_id}: {e}")))
}

/// Stream an external physical object's bytes into a spooled, unlinked
/// temporary file (`docs/planning/0097-logical-series/logical-series-identity-design.md` delivery gate
/// 4), verifying its content hash as bytes pass through, so a table pack's
/// Parquet decoder -- which needs seekable [`parquet::file::reader::ChunkReader`] access, not a
/// one-pass [`tokio::io::AsyncRead`] -- can be pointed at a real file rather
/// than requiring the whole object to be buffered in memory.
///
/// [`tempfile::tempfile`] is used rather than a named path: on every
/// platform it supports, the file is unlinked from the filesystem namespace
/// immediately (or is otherwise not nameable), so its storage is reclaimed
/// automatically when the last handle closes -- including on a panic or an
/// early return via `?` -- with no separate cleanup step that could be
/// skipped.
///
/// Returns the rewound file (positioned at the start, ready to read) plus
/// the exact byte count streamed, so the caller can cross-check it against
/// the object's declared v3 physical span.
async fn spool_external_object(
    remote: &dyn ContentSource,
    hash: ObjectHash,
) -> Result<(std::fs::File, u64), StewardError> {
    let mut reader = remote
        .get_blob_reader(hash)
        .await
        .map_err(|e| StewardError::Content(format!("open external object {hash}: {e}")))?
        .ok_or_else(|| {
            StewardError::Content(format!(
                "external object {hash} vanished from the remote blob store while spooling"
            ))
        })?;

    let std_file = tempfile::tempfile()
        .map_err(|e| StewardError::Content(format!("create spool file for {hash}: {e}")))?;
    let mut file = tokio::fs::File::from_std(std_file);
    let mut hasher = blake3::Hasher::new();
    let mut total: u64 = 0;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = reader
            .read(&mut buf)
            .await
            .map_err(|e| StewardError::Content(format!("read external object {hash}: {e}")))?;
        if n == 0 {
            break;
        }
        let _ = hasher.update(&buf[..n]);
        file.write_all(&buf[..n])
            .await
            .map_err(|e| StewardError::Content(format!("spool external object {hash}: {e}")))?;
        total += n as u64;
    }
    file.flush()
        .await
        .map_err(|e| StewardError::Content(format!("flush spool file for {hash}: {e}")))?;

    let computed = ObjectHash::from_bytes(*hasher.finalize().as_bytes());
    if computed != hash {
        return Err(StewardError::Content(format!(
            "external object hashes to {computed} but was fetched as {hash}"
        )));
    }

    let _ = file
        .seek(std::io::SeekFrom::Start(0))
        .await
        .map_err(|e| StewardError::Content(format!("rewind spool file for {hash}: {e}")))?;
    let std_file = file.into_std().await;
    Ok((std_file, total))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    use sync_store::content::{
        MerkleFrontier, PayloadKind, SeriesManifest, generate_range_proof, schema_fingerprint,
    };

    #[test]
    fn pack_construction_rejects_object_crossing_schema_transition() {
        let schema_a = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let schema_b = Arc::new(Schema::new(vec![Field::new(
            "measurement",
            DataType::Int64,
            false,
        )]));
        let fingerprint_a = schema_fingerprint(&schema_a).expect("fingerprint a");
        let fingerprint_b = schema_fingerprint(&schema_b).expect("fingerprint b");
        let leaves = vec![
            ObjectHash::of_bytes(b"leaf-a"),
            ObjectHash::of_bytes(b"leaf-b"),
        ];
        let manifest = SeriesManifest::new(
            PayloadKind::Table,
            2,
            2,
            None,
            None,
            None,
            MerkleFrontier::from_leaves(&leaves),
        )
        .expect("manifest");
        let descriptors = vec![
            PackLeafDescriptor::new_with_leaf_hash_and_schema(
                leaves[0],
                1,
                Some(fingerprint_a),
                None,
                None,
                None,
            )
            .expect("descriptor a"),
            PackLeafDescriptor::new_with_leaf_hash_and_schema(
                leaves[1],
                1,
                Some(fingerprint_b),
                None,
                None,
                None,
            )
            .expect("descriptor b"),
        ];
        let err = PackIndex::new_with_spans(
            manifest.hash(),
            0,
            2,
            2,
            manifest.leaf_merkle_root(),
            generate_range_proof(&leaves, 0, 2).expect("proof"),
            vec![
                PackObjectSpan::new(ObjectHash::of_bytes(b"object"), 0, 2, 0, 100)
                    .expect("object span"),
            ],
            2,
            100,
            descriptors,
        )
        .expect_err("one physical object must not cross the transition");
        assert!(
            err.contains("crosses a schema-fingerprint transition"),
            "{err}"
        );
    }

    #[test]
    fn external_pack_object_size_mismatch_fails_closed() {
        let hash = ObjectHash::of_bytes(b"external payload");
        let object = VerifiedPackObject::File {
            file: tempfile::tempfile().expect("spool file"),
            len: 8,
        };
        let error = object
            .validate_len(hash, 9)
            .expect_err("declared span length mismatch must fail");
        assert!(error.to_string().contains("v4 pack span declares 9"));
    }

    #[test]
    fn inline_pack_prefetch_size_limit_is_explicit() {
        validate_inline_prefetch_size(
            MAX_INLINE_PACK_PREFETCH_BYTES,
            MAX_INLINE_PACK_PREFETCH_BYTES,
        )
        .expect("the exact limit is accepted");
        let error = validate_inline_prefetch_size(
            MAX_INLINE_PACK_PREFETCH_BYTES + 1,
            MAX_INLINE_PACK_PREFETCH_BYTES,
        )
        .expect_err("one byte over the limit must fail");
        assert!(
            error
                .to_string()
                .contains("refusing before reading remote payloads")
        );
    }
}
