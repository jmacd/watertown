// SPDX-License-Identifier: Apache-2.0

//! Hash staged file bytes and logical Parquet rows using the capsule's leaf encoding.

use crate::StewardError;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::path::Path;
use sync_store::{
    CapsuleLeaf, IncrementalFileLeafHasher, IncrementalTableLeafHasher, ObjectHash, VersionMeta,
    encode_canonical_batch_rows, schema_fingerprint,
};

fn leaf(
    logical_hash: ObjectHash,
    logical_count: u64,
    metadata: &VersionMeta,
    attributes: Option<String>,
    schema_fingerprint: Option<ObjectHash>,
) -> CapsuleLeaf {
    CapsuleLeaf {
        logical_hash,
        logical_count,
        source_timestamp: metadata.timestamp.unwrap_or_default(),
        min_event_time: metadata.min_event_time,
        max_event_time: metadata.max_event_time,
        logical_attributes: attributes,
        schema_fingerprint,
    }
}

pub(super) fn file_leaf(
    staged_path: &Path,
    path: &str,
    size: u64,
    metadata: &VersionMeta,
    attributes: Option<String>,
) -> Result<CapsuleLeaf, StewardError> {
    let mut leaf_hasher = IncrementalFileLeafHasher::new(
        size,
        metadata.min_event_time,
        metadata.max_event_time,
        attributes.as_deref().map(str::as_bytes),
    )
    .map_err(|error| StewardError::Content(format!("hash file leaf for {path}: {error}")))?;
    let mut file = std::fs::File::open(staged_path).map_err(|error| {
        StewardError::Content(format!("open staged file leaf for {path}: {error}"))
    })?;
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let count = std::io::Read::read(&mut file, &mut buffer).map_err(|error| {
            StewardError::Content(format!("read staged file leaf for {path}: {error}"))
        })?;
        if count == 0 {
            break;
        }
        leaf_hasher.write(&buffer[..count]).map_err(|error| {
            StewardError::Content(format!("hash file leaf for {path}: {error}"))
        })?;
    }
    let logical_hash = leaf_hasher
        .finish()
        .map_err(|error| StewardError::Content(format!("finish file leaf for {path}: {error}")))?;
    Ok(leaf(logical_hash, size, metadata, attributes, None))
}

/// A zero-row Parquet file still supplies its schema, but has no logical leaf.
pub(super) fn table_leaf(
    staged_path: &Path,
    path: &str,
    metadata: &VersionMeta,
    attributes: Option<String>,
) -> Result<(ObjectHash, Option<CapsuleLeaf>), StewardError> {
    let file = std::fs::File::open(staged_path).map_err(|error| {
        StewardError::Content(format!("open staged table leaf for {path}: {error}"))
    })?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| StewardError::Content(format!("open Parquet leaf for {path}: {error}")))?;
    let schema = builder.schema().as_ref().clone();
    let fingerprint = schema_fingerprint(&schema).map_err(|error| {
        StewardError::Content(format!("fingerprint table schema for {path}: {error}"))
    })?;
    let mut logical_count = 0u64;
    let mut canonical_rows_len = 0u64;
    for batch in builder.build().map_err(|error| {
        StewardError::Content(format!("build Parquet reader for {path}: {error}"))
    })? {
        let batch = batch.map_err(|error| {
            StewardError::Content(format!("read Parquet rows for {path}: {error}"))
        })?;
        logical_count = logical_count
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| {
                StewardError::Content(format!("table leaf row count for {path} exceeds u64::MAX"))
            })?;
        let row_bytes = encode_canonical_batch_rows(&schema, &batch).map_err(|error| {
            StewardError::Content(format!("encode table rows for {path}: {error}"))
        })?;
        canonical_rows_len = canonical_rows_len
            .checked_add(u64::try_from(row_bytes.len()).map_err(|_| {
                StewardError::Content(format!("canonical table rows for {path} exceed u64::MAX"))
            })?)
            .ok_or_else(|| {
                StewardError::Content(format!("canonical table rows for {path} exceed u64::MAX"))
            })?;
    }
    if logical_count == 0 {
        return Ok((fingerprint, None));
    }
    let mut leaf_hasher = IncrementalTableLeafHasher::new(
        &schema,
        logical_count,
        canonical_rows_len,
        metadata.min_event_time,
        metadata.max_event_time,
        attributes.as_deref().map(str::as_bytes),
    )
    .map_err(|error| StewardError::Content(format!("prepare table leaf for {path}: {error}")))?;
    let file = std::fs::File::open(staged_path).map_err(|error| {
        StewardError::Content(format!("reopen staged table leaf for {path}: {error}"))
    })?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| StewardError::Content(format!("reopen Parquet leaf for {path}: {error}")))?
        .build()
        .map_err(|error| {
            StewardError::Content(format!("rebuild Parquet reader for {path}: {error}"))
        })?;
    for batch in reader {
        let batch = batch.map_err(|error| {
            StewardError::Content(format!("reread Parquet rows for {path}: {error}"))
        })?;
        leaf_hasher.write_batch(&batch).map_err(|error| {
            StewardError::Content(format!("hash table rows for {path}: {error}"))
        })?;
    }
    let logical_hash = leaf_hasher
        .finish()
        .map_err(|error| StewardError::Content(format!("finish table leaf for {path}: {error}")))?;
    Ok((
        fingerprint,
        Some(leaf(
            logical_hash,
            logical_count,
            metadata,
            attributes,
            Some(fingerprint),
        )),
    ))
}
