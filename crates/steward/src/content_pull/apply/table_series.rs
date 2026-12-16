// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Decode pack objects and verify each logical table leaf before writing its Parquet rows.

use super::{
    PackSuffix, PreparedPackObjects, VerifiedPackObject, apply_descriptor_bounds,
    ensure_pack_object, release_pack_object,
};
use crate::{ContentSource, FetchedSeriesV2, StewardError};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::ChunkReader;
use std::sync::Arc;
use sync_store::content::{
    ObjectHash, PackIndex, PackLeafDescriptor, SeriesManifest, effective_leaf_schema_fingerprint,
    encode_table_leaf_parquet, schema_fingerprint, table_leaf_hash_canonical,
};
use tinyfs::{EntryType, NodeID, WD};
use tokio::io::AsyncWriteExt;

/// Decode one Parquet physical object, checking its canonical schema
/// fingerprint against `expected_fingerprint` before returning any rows.
///
/// Runs on a blocking thread ([`tokio::task::spawn_blocking`]): both the
/// synchronous Parquet reader and, for a spooled external object, its
/// underlying file I/O would otherwise block the async runtime.
///
/// Also reused by `crate::pack_maintenance`'s table repack path to decode a
/// persisted table leaf's own Parquet bytes back into rows before
/// re-encoding them into a bounded physical pack object, so both directions
/// (fetch-and-verify here, and repack there) decode Parquet the same way.
pub(crate) async fn decode_table_object<T>(
    reader: T,
    expected_fingerprint: ObjectHash,
) -> Result<(Arc<Schema>, Vec<RecordBatch>), StewardError>
where
    T: ChunkReader + 'static,
{
    tokio::task::spawn_blocking(move || decode_table_object_blocking(reader, expected_fingerprint))
        .await
        .map_err(|e| StewardError::Content(format!("parquet decode task panicked: {e}")))?
        .map_err(StewardError::Content)
}

/// The synchronous half of [`decode_table_object`]: open the Parquet reader,
/// verify its schema fingerprint, and decode every row group into
/// `RecordBatch`es.
fn decode_table_object_blocking<T>(
    reader: T,
    expected_fingerprint: ObjectHash,
) -> Result<(Arc<Schema>, Vec<RecordBatch>), String>
where
    T: ChunkReader + 'static,
{
    let builder = ParquetRecordBatchReaderBuilder::try_new(reader)
        .map_err(|e| format!("open parquet: {e}"))?;
    let schema = builder.schema().clone();
    let fingerprint =
        schema_fingerprint(&schema).map_err(|e| format!("schema fingerprint: {e}"))?;
    if fingerprint != expected_fingerprint {
        return Err(format!(
            "physical object schema fingerprint {fingerprint} does not match manifest schema_fingerprint {expected_fingerprint}"
        ));
    }
    let batch_reader = builder
        .build()
        .map_err(|e| format!("build parquet reader: {e}"))?;
    let mut batches = Vec::new();
    for batch in batch_reader {
        batches.push(batch.map_err(|e| format!("decode parquet batch: {e}"))?);
    }
    Ok((schema, batches))
}

/// Reconstruct and materialize a v2 `TablePhysicalSeries`' logical leaves.
///
/// Mirrors the producer's decode-and-split-by-row-count partitioning
/// (a leaf may span batches or physical objects), but for a leaf at or after
/// `leaves_from` also keeps its buffered `RecordBatch`es to re-encode into
/// fresh, deterministic Parquet bytes
/// ([`sync_store::content::encode_table_leaf_parquet`], the same encoder the
/// pack builder uses) once the reconstructed rows' hash independently
/// re-verifies against `series.leaf_hashes[i]`.
pub(super) async fn materialize_table_series_v2(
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
        return Err(StewardError::Content(format!(
            "v2 table series {name:?} (node {node_id}) declares leaf_count() == 0; the current \
             TablePhysicalSeries writer cannot create a schema-less zero-byte table version, so \
             this empty table series cannot yet be materialized"
        )));
    }
    let mut leaf_index = leaves_from;
    let mut node_created = false;

    for (pack_hash, pack) in &series.packs {
        let Some(suffix) = PackSuffix::new(pack, leaves_from)? else {
            continue;
        };
        let descriptors = pack.leaf_descriptors();
        let mut next_descriptor = suffix.first_descriptor;
        let mut current_descriptor: Option<usize> = None;
        let mut current_batches: Vec<RecordBatch> = Vec::new();
        let mut current_rows: u64 = 0;
        let mut current_schema: Option<Arc<Schema>> = None;

        for span in suffix.spans() {
            let descriptor_index = current_descriptor.unwrap_or(next_descriptor);
            let descriptor = descriptors.get(descriptor_index).ok_or_else(|| {
                StewardError::Content(
                    "table series' physical content extends beyond its declared leaf descriptors"
                        .to_string(),
                )
            })?;
            let expected_fingerprint =
                effective_leaf_schema_fingerprint(&series.manifest, pack, descriptor)
                    .map_err(StewardError::Content)?
                    .ok_or_else(|| {
                        StewardError::Content(
                            "table series leaf resolved to no effective schema fingerprint"
                                .to_string(),
                        )
                    })?;
            let object = ensure_pack_object(remote, span, pack_objects).await?;
            let (schema, batches) = match object {
                VerifiedPackObject::Memory(bytes) => {
                    decode_table_object(bytes.clone(), expected_fingerprint)
                        .await
                        .map_err(|e| {
                            StewardError::Content(format!(
                                "decode physical object {}: {e}",
                                span.object_hash()
                            ))
                        })?
                }
                VerifiedPackObject::File { file, .. } => {
                    let mut file = file.try_clone().map_err(|e| {
                        StewardError::Content(format!(
                            "clone verified physical object {}: {e}",
                            span.object_hash()
                        ))
                    })?;
                    let _ = std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(0)).map_err(
                        |e| {
                            StewardError::Content(format!(
                                "rewind verified physical object {}: {e}",
                                span.object_hash()
                            ))
                        },
                    )?;
                    decode_table_object(file, expected_fingerprint)
                        .await
                        .map_err(|e| {
                            StewardError::Content(format!(
                                "decode physical object {}: {e}",
                                span.object_hash()
                            ))
                        })?
                }
            };
            let decoded_rows = batches.iter().try_fold(0u64, |sum, batch| {
                sum.checked_add(batch.num_rows() as u64).ok_or_else(|| {
                    StewardError::Content(format!(
                        "physical object {} row count overflows u64",
                        span.object_hash()
                    ))
                })
            })?;
            let expected_rows = span.logical_end() - span.logical_start();
            if decoded_rows != expected_rows {
                return Err(StewardError::Content(format!(
                    "physical object {} decoded {decoded_rows} row(s), but its v4 pack span declares {}",
                    span.object_hash(),
                    expected_rows
                )));
            }
            let canonical_schema =
                sync_store::content::canonicalize_schema(&schema).map_err(StewardError::Content)?;
            let mut rows_to_skip = suffix.logical_prefix.saturating_sub(span.logical_start());
            for mut batch in batches {
                if rows_to_skip >= batch.num_rows() as u64 {
                    rows_to_skip -= batch.num_rows() as u64;
                    continue;
                }
                if rows_to_skip > 0 {
                    let skip = usize::try_from(rows_to_skip).map_err(|_| {
                        StewardError::Content(format!(
                            "table pack {pack_hash} prefix row count does not fit in usize"
                        ))
                    })?;
                    batch = batch.slice(skip, batch.num_rows() - skip);
                    rows_to_skip = 0;
                }
                let mut columns = Vec::with_capacity(batch.num_columns());
                for (column, field) in batch.columns().iter().zip(canonical_schema.fields()) {
                    columns.push(arrow_cast::cast(column, field.data_type()).map_err(|e| {
                        StewardError::Content(format!(
                            "normalize physical object {} column {:?}: {e}",
                            span.object_hash(),
                            field.name()
                        ))
                    })?);
                }
                let normalized = RecordBatch::try_new(Arc::clone(&canonical_schema), columns)
                    .map_err(|e| {
                        StewardError::Content(format!(
                            "normalize physical object {} schema: {e}",
                            span.object_hash()
                        ))
                    })?;
                feed_table_batch(
                    normalized,
                    expected_fingerprint,
                    &series.manifest,
                    pack,
                    descriptors,
                    &mut next_descriptor,
                    pwd,
                    name,
                    node_id,
                    create,
                    &mut node_created,
                    &mut leaf_index,
                    leaves_from,
                    series.leaf_start,
                    &series.leaf_hashes,
                    &mut current_descriptor,
                    &mut current_batches,
                    &mut current_rows,
                    &mut current_schema,
                    replicated_mtime,
                    total_leaves,
                )
                .await?;
            }
            release_pack_object(span.object_hash(), pack_objects)?;
        }
        if current_descriptor.is_some() {
            return Err(StewardError::Content(format!(
                "table series pack {pack_hash} left a logical leaf incomplete at its own \
                 boundary (a leaf never spans packs)"
            )));
        }
        if next_descriptor != descriptors.len() {
            return Err(StewardError::Content(format!(
                "table series pack {pack_hash} has fewer rows than its declared leaf descriptors"
            )));
        }
    }
    if leaf_index != total_leaves {
        return Err(StewardError::Content(format!(
            "table series materialized {leaf_index} leaf/leaves but the manifest declares \
             {total_leaves}"
        )));
    }
    Ok(())
}

/// Feed one decoded `RecordBatch` of a v2 table series' physical content
/// through the leaf partitioner, writing out any leaf it completes at or
/// after `leaves_from`.
#[allow(clippy::too_many_arguments)]
async fn feed_table_batch(
    mut batch: RecordBatch,
    object_fingerprint: ObjectHash,
    manifest: &SeriesManifest,
    pack: &PackIndex,
    descriptors: &[PackLeafDescriptor],
    next_descriptor: &mut usize,
    pwd: &WD,
    name: &str,
    node_id: NodeID,
    create: bool,
    node_created: &mut bool,
    leaf_index: &mut u64,
    leaves_from: u64,
    leaf_hash_start: u64,
    leaf_hashes: &[ObjectHash],
    current_descriptor: &mut Option<usize>,
    current_batches: &mut Vec<RecordBatch>,
    current_rows: &mut u64,
    current_schema: &mut Option<Arc<Schema>>,
    replicated_mtime: Option<i64>,
    total_leaves: u64,
) -> Result<(), StewardError> {
    while batch.num_rows() > 0 {
        if current_descriptor.is_none() {
            let descriptor_index = *next_descriptor;
            let Some(d) = descriptors.get(descriptor_index) else {
                return Err(StewardError::Content(
                    "table series' physical content extends beyond its declared leaf \
                     descriptors (trailing rows)"
                        .to_string(),
                ));
            };
            let expected = effective_leaf_schema_fingerprint(manifest, pack, d)
                .map_err(StewardError::Content)?
                .ok_or_else(|| {
                    StewardError::Content(
                        "table series leaf resolved to no effective schema fingerprint".to_string(),
                    )
                })?;
            if expected != object_fingerprint {
                return Err(StewardError::Content(format!(
                    "table physical object with schema fingerprint {object_fingerprint} crosses \
                     a leaf schema transition; descriptor {descriptor_index} requires {expected}"
                )));
            }
            *next_descriptor += 1;
            *current_descriptor = Some(descriptor_index);
            *current_schema = Some(batch.schema());
        }
        let descriptor_index = current_descriptor.expect("just set above");
        let d = &descriptors[descriptor_index];
        let expected = effective_leaf_schema_fingerprint(manifest, pack, d)
            .map_err(StewardError::Content)?
            .ok_or_else(|| {
                StewardError::Content(
                    "table series leaf resolved to no effective schema fingerprint".to_string(),
                )
            })?;
        if expected != object_fingerprint {
            return Err(StewardError::Content(format!(
                "table logical leaf {descriptor_index} spans physical objects with different \
                 schema fingerprints ({expected} then {object_fingerprint})"
            )));
        }
        let needed = d.logical_count() - *current_rows;
        let take = needed.min(batch.num_rows() as u64) as usize;
        current_batches.push(batch.slice(0, take));
        *current_rows += take as u64;
        batch = batch.slice(take, batch.num_rows() - take);
        if *current_rows == d.logical_count() {
            let hash = table_leaf_hash_canonical(
                current_schema
                    .as_ref()
                    .expect("current table leaf always has a schema"),
                current_batches,
                d.min_event_time(),
                d.max_event_time(),
                d.logical_attributes(),
            )
            .map_err(StewardError::Content)?;
            let relative = leaf_index.checked_sub(leaf_hash_start).ok_or_else(|| {
                StewardError::Content(format!(
                    "table series leaf {} precedes fetched hash range starting at \
                     {leaf_hash_start}",
                    *leaf_index
                ))
            })?;
            let idx = usize::try_from(relative).map_err(|_| {
                StewardError::Content(
                    "table series relative leaf index does not fit in usize".to_string(),
                )
            })?;
            let expected = leaf_hashes.get(idx).copied().ok_or_else(|| {
                StewardError::Content(format!(
                    "table series leaf {} has no expected hash in fetched range \
                     [{leaf_hash_start}, {})",
                    *leaf_index,
                    leaf_hash_start.saturating_add(leaf_hashes.len() as u64)
                ))
            })?;
            if hash != expected {
                return Err(StewardError::Content(format!(
                    "table series leaf {idx} reconstructed to {hash} but the fetch-verified \
                     leaf hash is {expected}; aborting before write so a divergent \
                     reconstruction never lands"
                )));
            }
            if *leaf_index >= leaves_from {
                let parquet_bytes = encode_table_leaf_parquet(
                    current_schema
                        .as_ref()
                        .expect("current table leaf always has a schema"),
                    current_batches,
                )
                .map_err(StewardError::Content)?;
                let is_last = *leaf_index + 1 == total_leaves;
                let mut writer = if create && !*node_created {
                    *node_created = true;
                    pwd.create_file_with_id(name, node_id).await?
                } else {
                    pwd.async_writer_path_with_type(name, EntryType::TablePhysicalSeries)
                        .await?
                };
                writer.write_all(&parquet_bytes).await?;
                if is_last && let Some(mtime) = replicated_mtime {
                    writer.set_mtime(mtime);
                }
                // A table series' write choke point requires temporal
                // metadata before shutdown. When the descriptor carries an
                // explicit range, set it (shutting down unconditionally
                // afterward, since an open writer must never be dropped
                // without `shutdown()` -- it panics on data loss -- even
                // when this whole transaction is about to abort). When it
                // carries neither bound, every real `TablePhysicalSeries`
                // writer (`store_file_content_ref`'s choke point,
                // `crates/tlogfs/src/persistence.rs`) always requires both
                // bounds together for nonempty content, so a descriptor with
                // neither is not a state any legitimate source can produce;
                // reject explicitly rather than inventing identity inputs
                // via `infer_temporal_bounds` from the just-written parquet
                // footer, which would silently diverge from whatever
                // (nonexistent) bounds the source actually committed to
                // (release blocker item 2,
                // `docs/planning/0097-logical-series/logical-series-identity-design.md`).
                match (d.min_event_time(), d.max_event_time()) {
                    (Some(_), Some(_)) => {
                        let metadata = apply_descriptor_bounds(&mut writer, d);
                        let close = writer.shutdown().await;
                        metadata?;
                        close?;
                    }
                    (None, None) => {
                        writer.shutdown().await?;
                        return Err(StewardError::Content(format!(
                            "table series leaf {idx} carries no temporal bounds; a \
                             legitimate TablePhysicalSeries writer always establishes both \
                             min_event_time and max_event_time for nonempty content, so this \
                             descriptor cannot be materialized without inventing identity \
                             inputs"
                        )));
                    }
                    _ => {
                        writer.shutdown().await?;
                        return Err(StewardError::Content(
                            "v2 leaf descriptor carries only one of \
                             min_event_time/max_event_time; a legitimate writer always sets \
                             both together or neither"
                                .to_string(),
                        ));
                    }
                }
            }
            current_batches.clear();
            *current_rows = 0;
            *current_descriptor = None;
            *current_schema = None;
            *leaf_index += 1;
        }
    }
    Ok(())
}
