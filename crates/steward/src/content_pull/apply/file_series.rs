// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Reassemble file leaves from verified pack bytes, preserving their recorded metadata.

use super::{
    PackSuffix, PreparedPackObjects, VerifiedPackObject, apply_descriptor_bounds,
    ensure_pack_object, release_pack_object,
};
use crate::{ContentSource, FetchedSeriesV2, StewardError};
use sync_store::content::{IncrementalFileLeafHasher, ObjectHash, PackLeafDescriptor};
use tinyfs::{EntryType, NodeID, WD};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

/// A zero-leaf file series needs only its adopted node ID and source mtime.
/// Closing the empty writer reproduces the source's default metadata.
async fn materialize_empty_series(
    pwd: &WD,
    name: &str,
    node_id: NodeID,
    create: bool,
    replicated_mtime: Option<i64>,
) -> Result<(), StewardError> {
    if !create {
        return Ok(());
    }
    let mut writer = pwd.create_file_with_id(name, node_id).await?;
    if let Some(mtime) = replicated_mtime {
        writer.set_mtime(mtime);
    }
    writer.shutdown().await?;
    Ok(())
}

/// Reconstruct and materialize a v2 `FilePhysicalSeries`' logical leaves.
///
/// Mirrors the producer's streaming partitioning (a leaf may span physical objects, several
/// leaves may share one object), but additionally buffers -- only for a leaf
/// at or after `leaves_from` -- the leaf's own bytes so they can be written,
/// after independent hash re-verification, through the same per-version
/// writer API a v1 rebuild already uses.
pub(super) async fn materialize_file_series_v2(
    pwd: &WD,
    name: &str,
    node_id: NodeID,
    create: bool,
    series: &FetchedSeriesV2,
    remote: &dyn ContentSource,
    pack_objects: &mut PreparedPackObjects,
    leaves_from: u64,
    replicated_mtime: Option<i64>,
) -> Result<(), StewardError> {
    let total_leaves = series.manifest.leaf_count();
    if total_leaves == 0 {
        return materialize_empty_series(pwd, name, node_id, create, replicated_mtime).await;
    }
    let mut leaf_index = leaves_from;
    let mut node_created = false;

    for (pack_hash, pack) in &series.packs {
        let Some(suffix) = PackSuffix::new(pack, leaves_from)? else {
            continue;
        };
        let mut descriptors = pack.leaf_descriptors()[suffix.first_descriptor..].iter();
        let mut hasher: Option<IncrementalFileLeafHasher> = None;
        let mut buffer: Option<Vec<u8>> = None;
        let mut descriptor: Option<&PackLeafDescriptor> = None;

        for span in suffix.spans() {
            let skip = suffix.logical_prefix.saturating_sub(span.logical_start());
            let object = ensure_pack_object(remote, span, pack_objects).await?;
            match object {
                VerifiedPackObject::Memory(bytes) => {
                    let start = usize::try_from(skip).map_err(|_| {
                        StewardError::Content(format!(
                            "file pack {pack_hash} prefix skip does not fit in usize"
                        ))
                    })?;
                    feed_file_chunk(
                        bytes.get(start..).ok_or_else(|| {
                            StewardError::Content(format!(
                                "file pack {pack_hash} prefix skip {skip} exceeds physical object {}",
                                span.object_hash()
                            ))
                        })?,
                        &mut descriptors,
                        pwd,
                        name,
                        node_id,
                        create,
                        &mut node_created,
                        &mut leaf_index,
                        leaves_from,
                        series.leaf_start,
                        &series.leaf_hashes,
                        &mut hasher,
                        &mut buffer,
                        &mut descriptor,
                        replicated_mtime,
                        total_leaves,
                    )
                    .await?;
                }
                VerifiedPackObject::File { file, .. } => {
                    let mut file = tokio::fs::File::from_std(file.try_clone().map_err(|e| {
                        StewardError::Content(format!(
                            "clone verified physical object {}: {e}",
                            span.object_hash()
                        ))
                    })?);
                    let _ = file
                        .seek(std::io::SeekFrom::Start(skip))
                        .await
                        .map_err(|e| {
                            StewardError::Content(format!(
                                "seek verified physical object {}: {e}",
                                span.object_hash()
                            ))
                        })?;
                    let mut buf = vec![0u8; 256 * 1024];
                    loop {
                        let n = file.read(&mut buf).await.map_err(|e| {
                            StewardError::Content(format!(
                                "read verified physical object {}: {e}",
                                span.object_hash()
                            ))
                        })?;
                        if n == 0 {
                            break;
                        }
                        feed_file_chunk(
                            &buf[..n],
                            &mut descriptors,
                            pwd,
                            name,
                            node_id,
                            create,
                            &mut node_created,
                            &mut leaf_index,
                            leaves_from,
                            series.leaf_start,
                            &series.leaf_hashes,
                            &mut hasher,
                            &mut buffer,
                            &mut descriptor,
                            replicated_mtime,
                            total_leaves,
                        )
                        .await?;
                    }
                }
            }
            release_pack_object(span.object_hash(), pack_objects)?;
        }
        if hasher.is_some() {
            return Err(StewardError::Content(format!(
                "file series pack {pack_hash} left a logical leaf incomplete at its own \
                 boundary (a leaf never spans packs)"
            )));
        }
        if descriptors.next().is_some() {
            return Err(StewardError::Content(format!(
                "file series pack {pack_hash} has fewer physical bytes than its declared leaf \
                 descriptors"
            )));
        }
    }
    if leaf_index != total_leaves {
        return Err(StewardError::Content(format!(
            "file series materialized {leaf_index} leaf/leaves but the manifest declares \
             {total_leaves}"
        )));
    }
    Ok(())
}

/// Feed one chunk of a v2 file series' concatenated physical byte stream
/// through the leaf partitioner, writing out any leaf it completes at or
/// after `leaves_from`.
#[allow(clippy::too_many_arguments)]
async fn feed_file_chunk<'d>(
    mut chunk: &[u8],
    descriptors: &mut std::slice::Iter<'d, PackLeafDescriptor>,
    pwd: &WD,
    name: &str,
    node_id: NodeID,
    create: bool,
    node_created: &mut bool,
    leaf_index: &mut u64,
    leaves_from: u64,
    leaf_hash_start: u64,
    leaf_hashes: &[ObjectHash],
    hasher: &mut Option<IncrementalFileLeafHasher>,
    buffer: &mut Option<Vec<u8>>,
    current_descriptor: &mut Option<&'d PackLeafDescriptor>,
    replicated_mtime: Option<i64>,
    total_leaves: u64,
) -> Result<(), StewardError> {
    while !chunk.is_empty() {
        if hasher.is_none() {
            let Some(d) = descriptors.next() else {
                return Err(StewardError::Content(
                    "file series' physical content extends beyond its declared leaf \
                     descriptors (trailing bytes)"
                        .to_string(),
                ));
            };
            *current_descriptor = Some(d);
            *hasher = Some(
                IncrementalFileLeafHasher::new(
                    d.logical_count(),
                    d.min_event_time(),
                    d.max_event_time(),
                    d.logical_attributes(),
                )
                .map_err(StewardError::Content)?,
            );
            *buffer = if *leaf_index >= leaves_from {
                // `d.logical_count()` is untrusted here -- this descriptor's
                // hash has not been verified against `leaf_hashes` yet, so a
                // malicious/corrupt remote could name an enormous count
                // purely to force a huge allocation before that check ever
                // runs (release blocker item 3,
                // `docs/planning/0097-logical-series/logical-series-identity-design.md`). Grow the
                // buffer from empty instead of preallocating from it.
                Some(Vec::new())
            } else {
                None
            };
        }
        let h = hasher.as_mut().expect("just set above");
        let remaining = h.remaining();
        let take = remaining.min(chunk.len() as u64) as usize;
        h.write(&chunk[..take]).map_err(StewardError::Content)?;
        if let Some(buf) = buffer.as_mut() {
            buf.extend_from_slice(&chunk[..take]);
        }
        chunk = &chunk[take..];
        if h.remaining() == 0 {
            let finished_hasher = hasher.take().expect("present, just written to");
            let d = current_descriptor.take().expect("present, just written to");
            let computed = finished_hasher.finish().map_err(StewardError::Content)?;
            let relative = leaf_index.checked_sub(leaf_hash_start).ok_or_else(|| {
                StewardError::Content(format!(
                    "file series leaf {} precedes fetched hash range starting at {leaf_hash_start}",
                    *leaf_index
                ))
            })?;
            let idx = usize::try_from(relative).map_err(|_| {
                StewardError::Content(
                    "file series relative leaf index does not fit in usize".to_string(),
                )
            })?;
            let expected = leaf_hashes.get(idx).copied().ok_or_else(|| {
                StewardError::Content(format!(
                    "file series leaf {} has no expected hash in fetched range \
                     [{leaf_hash_start}, {})",
                    *leaf_index,
                    leaf_hash_start.saturating_add(leaf_hashes.len() as u64)
                ))
            })?;
            if computed != expected {
                return Err(StewardError::Content(format!(
                    "file series leaf {idx} reconstructed to {computed} but the fetch-verified \
                     leaf hash is {expected}; aborting before write so a divergent \
                     reconstruction never lands"
                )));
            }
            if let Some(bytes) = buffer.take() {
                let is_last = *leaf_index + 1 == total_leaves;
                let mut writer = if create && !*node_created {
                    *node_created = true;
                    pwd.create_file_with_id(name, node_id).await?
                } else {
                    pwd.async_writer_path_with_type(name, EntryType::FilePhysicalSeries)
                        .await?
                };
                writer.write_all(&bytes).await?;
                if is_last && let Some(mtime) = replicated_mtime {
                    writer.set_mtime(mtime);
                }
                // Apply bounds before shutdown, but shut the writer down
                // regardless of the outcome: an already-open writer must
                // never be dropped without `shutdown()` (it panics on data
                // loss), and the whole transaction aborts on any error here
                // anyway, so persisting this leaf's bytes into the
                // in-progress (never-committed) transaction is harmless.
                let bounds_result = apply_descriptor_bounds(&mut writer, d);
                writer.shutdown().await?;
                bounds_result?;
            }
            *leaf_index += 1;
        }
    }
    Ok(())
}
