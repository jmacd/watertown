// SPDX-License-Identifier: Apache-2.0

//! Build a format-independent recovery capsule from the current live pond.

mod payloads;

pub use payloads::CapsulePayloads;
use std::collections::{HashMap, HashSet};

use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sync_store::content::SeriesManifest;
use sync_store::{
    CapsuleDynamicMetadata, CapsuleEntry, CapsuleLeaf, CapsuleManifest, CapsuleNode, CapsuleObject,
    CapsulePayloadKind, CapsuleSource, IncrementalFileLeafHasher, IncrementalTableLeafHasher,
    ManifestEntry, ObjectHash, capsule_series_root, decode_recipe, encode_canonical_attributes,
    encode_canonical_batch_rows, schema_fingerprint,
};
use tinyfs::EntryType;

use crate::{LimiterSet, Ship, StewardError};

/// A verified capsule manifest and the plain payload objects it references.
#[derive(Debug)]
pub struct CapsuleBuild {
    /// Canonical logical snapshot.
    pub manifest: CapsuleManifest,
    /// Distinct payloads staged on disk by BLAKE3 content address.
    pub payloads: CapsulePayloads,
    reused_payloads: HashSet<ObjectHash>,
}

impl CapsuleBuild {
    /// Number of payload objects inherited from the prior capsule generation.
    #[must_use]
    pub fn reused_payload_count(&self) -> usize {
        self.reused_payloads.len()
    }
}

/// Build a recovery capsule from the pond's current immutable content tip.
///
/// Payloads are staged on disk and released from memory one source object at a
/// time. A single native table leaf is still decoded as one unit while its
/// logical hash is computed.
///
/// # Errors
///
/// Returns an error when the source content graph is inconsistent, a payload
/// is missing or corrupt, a table uses an unsupported logical schema, or the
/// resulting capsule violates its format contract.
pub async fn build_recovery_capsule(ship: &Ship) -> Result<CapsuleBuild, StewardError> {
    build_recovery_capsule_with_prior(ship, None).await
}

/// Build a capsule while reusing unchanged logical leaves from `prior`.
///
/// Reused payloads are not restaged; publication must use the matching
/// incremental publisher so their presence in the current remote generation
/// is checked before advancing the reference.
pub async fn build_recovery_capsule_incremental(
    ship: &Ship,
    prior: &CapsuleManifest,
) -> Result<CapsuleBuild, StewardError> {
    build_recovery_capsule_with_prior(ship, Some(prior)).await
}

async fn build_recovery_capsule_with_prior(
    ship: &Ship,
    prior: Option<&CapsuleManifest>,
) -> Result<CapsuleBuild, StewardError> {
    let materialized = crate::content_tree::materialize_content_objects(ship).await?;
    build_recovery_capsule_from_materialized(ship, &materialized, prior).await
}

pub(crate) async fn build_recovery_capsule_from_materialized(
    ship: &Ship,
    materialized: &crate::content_tree::MaterializedObjects,
    prior: Option<&CapsuleManifest>,
) -> Result<CapsuleBuild, StewardError> {
    let manifest_root = materialized.manifest_root.ok_or_else(|| {
        StewardError::Content("materialized pond has no manifest root".to_string())
    })?;
    let native_entries = materialized
        .manifest_records
        .iter()
        .map(|record| record.entry.clone())
        .collect::<Vec<_>>();
    let paths = resolve_paths(&native_entries)?;

    let pond_id = ship.control_table().pond_id_uuid().to_string();
    let commits = crate::content_tree::read_log_leaves(
        ship.data_persistence().table().clone(),
        ship.data_persistence().store_path(),
        &pond_id,
    )
    .await?;
    let tip_bytes = commits
        .last()
        .ok_or_else(|| StewardError::Content("pond has no content tip".to_string()))?;
    let source_commit = sync_store::Commit::decode(tip_bytes)
        .map_err(|error| StewardError::Content(format!("decode content tip: {error}")))?;
    if source_commit.manifest_root != manifest_root {
        return Err(StewardError::Content(format!(
            "manifest map roots to {} but the content tip names {}",
            manifest_root.to_hex(),
            source_commit.manifest_root.to_hex()
        )));
    }
    let source_tip = source_commit.hash();

    let mut payloads = CapsulePayloads::new()?;
    let mut reused_payloads = HashSet::new();
    let mut entries = Vec::with_capacity(native_entries.len());
    for native in &native_entries {
        let path = paths
            .get(&native.node_id)
            .cloned()
            .ok_or_else(|| StewardError::Content(format!("no path for node {}", native.node_id)))?;
        let prior_node = prior
            .and_then(|manifest| manifest.entries.iter().find(|entry| entry.path == path))
            .map(|entry| &entry.node);
        let node = match native.entry_type {
            EntryType::DirectoryPhysical => CapsuleNode::Directory,
            EntryType::Symlink => {
                let target = match prior_node {
                    Some(CapsuleNode::Symlink { target }) if target.hash == native.child_hash => {
                        let _ = reused_payloads.insert(target.hash);
                        target.clone()
                    }
                    _ => {
                        payloads
                            .stage(ship, materialized, native.child_hash)
                            .await?
                    }
                };
                CapsuleNode::Symlink { target }
            }

            EntryType::DirectoryDynamic | EntryType::FileDynamic | EntryType::TableDynamic => {
                let metadata = dynamic_metadata(native, &path)?;
                let recipe = match prior_node {
                    Some(CapsuleNode::Dynamic { recipe, .. })
                        if recipe.hash == native.child_hash =>
                    {
                        let _ = reused_payloads.insert(recipe.hash);
                        recipe.clone()
                    }
                    _ => {
                        let recipe = payloads
                            .stage(ship, materialized, native.child_hash)
                            .await?;
                        let bytes = std::fs::read(payloads.path(recipe.hash)).map_err(|error| {
                            StewardError::Content(format!("read staged recipe for {path}: {error}"))
                        })?;
                        let _ = decode_recipe(&bytes).map_err(|error| {
                            StewardError::Content(format!("decode recipe for {path}: {error}"))
                        })?;
                        recipe
                    }
                };
                CapsuleNode::Dynamic { recipe, metadata }
            }
            EntryType::FilePhysicalVersion
            | EntryType::FilePhysicalSeries
            | EntryType::TablePhysicalVersion
            | EntryType::TablePhysicalSeries => {
                build_physical_node(
                    ship,
                    materialized,
                    native,
                    &path,
                    prior_node,
                    &mut payloads,
                    &mut reused_payloads,
                )
                .await?
            }
        };
        entries.push(CapsuleEntry {
            path,
            entry_type: native.entry_type,
            source_node_id: native.node_id.clone(),
            node,
        });
    }

    let metadata = ship.control_table().pond_metadata();
    let source = CapsuleSource {
        pond_id,
        birthplace: metadata.birthplace.clone(),
        source_tip,
        // Derive generation time from the immutable source tip so retrying an
        // unchanged push produces the same manifest root.
        exported_at_micros: source_commit.provenance.time_micros,
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
    };
    let manifest = CapsuleManifest::new(source, entries).map_err(StewardError::Content)?;
    let declared: HashSet<ObjectHash> = manifest
        .payload_objects()
        .map_err(StewardError::Content)?
        .into_iter()
        .map(|object| object.hash)
        .collect();
    let actual: HashSet<ObjectHash> = payloads
        .objects()
        .map(|object| object.hash)
        .chain(reused_payloads.iter().copied())
        .collect();
    if declared != actual {
        return Err(StewardError::Content(
            "capsule payload closure differs from materialized payloads".to_string(),
        ));
    }
    Ok(CapsuleBuild {
        manifest,
        payloads,
        reused_payloads,
    })
}

fn dynamic_metadata(
    native: &ManifestEntry,
    path: &str,
) -> Result<Option<CapsuleDynamicMetadata>, StewardError> {
    match native.versions.as_slice() {
        [] => Ok(None),
        [metadata]
            if metadata.min_event_time.is_none()
                && metadata.max_event_time.is_none()
                && metadata.extended_attributes.is_none() =>
        {
            let timestamp = metadata.timestamp.ok_or_else(|| {
                StewardError::Content(format!(
                    "dynamic node {path:?} has a metadata record without a timestamp"
                ))
            })?;
            Ok(Some(CapsuleDynamicMetadata { timestamp }))
        }
        [metadata] => Err(StewardError::Content(format!(
            "dynamic node {path:?} has unsupported metadata: timestamp={:?}, \
             min_event_time={:?}, max_event_time={:?}, extended_attributes={:?}",
            metadata.timestamp,
            metadata.min_event_time,
            metadata.max_event_time,
            metadata.extended_attributes
        ))),
        metadata => Err(StewardError::Content(format!(
            "dynamic node {path:?} has {} metadata records; expected at most one",
            metadata.len()
        ))),
    }
}

/// Install the current static recovery recipe under a remote's budget.
pub async fn open_and_publish_recovery_recipe_limited(
    url: &str,
    storage_options: HashMap<String, String>,
    limits: &mut LimiterSet,
) -> Result<sync_store::RecoveryRecipePublishOutcome, StewardError> {
    crate::storage_meter::metered_op(
        url,
        limits,
        Box::pin(async move {
            let remote = sync_store::ContentRemote::open_at_url(url, storage_options)
                .await
                .map_err(|error| StewardError::Aborted(format!("open remote {url}: {error}")))?;
            remote
                .publish_recovery_recipe_watertown_commit_v1()
                .await
                .map_err(|error| StewardError::Content(format!("publish recovery recipe: {error}")))
        }),
    )
    .await
}

/// Verify the current static recovery recipe under a remote's budget.
pub async fn open_and_inspect_recovery_recipe_limited(
    url: &str,
    storage_options: HashMap<String, String>,
    limits: &mut LimiterSet,
) -> Result<ObjectHash, StewardError> {
    crate::storage_meter::metered_op(
        url,
        limits,
        Box::pin(async move {
            let remote = sync_store::ContentRemote::open_at_url(url, storage_options)
                .await
                .map_err(|error| StewardError::Aborted(format!("open remote {url}: {error}")))?;
            remote
                .inspect_recovery_recipe_watertown_commit_v1()
                .await
                .map_err(|error| StewardError::Content(format!("inspect recovery recipe: {error}")))
        }),
    )
    .await
}

async fn build_physical_node(
    ship: &Ship,
    materialized: &crate::content_tree::MaterializedObjects,
    native: &ManifestEntry,
    path: &str,
    prior_node: Option<&CapsuleNode>,
    payloads: &mut CapsulePayloads,
    reused_payloads: &mut HashSet<ObjectHash>,
) -> Result<CapsuleNode, StewardError> {
    let payload_kind = match native.entry_type {
        EntryType::FilePhysicalVersion | EntryType::FilePhysicalSeries => CapsulePayloadKind::File,
        EntryType::TablePhysicalVersion | EntryType::TablePhysicalSeries => {
            CapsulePayloadKind::Table
        }
        _ => {
            return Err(StewardError::Content(format!(
                "non-physical node passed to physical capsule builder: {path}"
            )));
        }
    };
    let is_series = matches!(
        native.entry_type,
        EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
    );
    let (payload_versions, manifest_table_schema) = match native.entry_type {
        EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries => {
            let bytes = materialized.inline.get(&native.child_hash).ok_or_else(|| {
                StewardError::Content(format!("series object {} is missing", native.child_hash))
            })?;
            let manifest = SeriesManifest::decode(bytes).map_err(|error| {
                StewardError::Content(format!("decode series object for {path}: {error}"))
            })?;
            let series = materialized
                .series_material
                .iter()
                .find(|series| series.series_hash == native.child_hash)
                .ok_or_else(|| {
                    StewardError::Content(format!("physical material for series {path} is missing"))
                })?;
            if series.entry_type != native.entry_type {
                return Err(StewardError::Content(format!(
                    "series {path} material has type {:?}, expected {:?}",
                    series.entry_type, native.entry_type
                )));
            }
            if series.manifest != manifest {
                return Err(StewardError::Content(format!(
                    "series {path} material does not match its manifest"
                )));
            }
            let versions: Vec<_> = series
                .versions
                .iter()
                .filter(|version| version.logical_leaf_hash.is_some())
                .map(|version| (version.blob_hash, version.meta.clone()))
                .collect();
            if versions.len() as u64 != manifest.leaf_count() {
                return Err(StewardError::Content(format!(
                    "series {path} has {} physical leaf versions but its manifest declares {}",
                    versions.len(),
                    manifest.leaf_count()
                )));
            }
            (versions, None)
        }
        EntryType::FilePhysicalVersion | EntryType::TablePhysicalVersion => {
            if native.versions.len() != 1 {
                return Err(StewardError::Content(format!(
                    "{path} has one payload version but {} metadata versions",
                    native.versions.len()
                )));
            }
            (vec![(native.child_hash, native.versions[0].clone())], None)
        }
        _ => unreachable!("entry type checked above"),
    };

    let mut objects = Vec::new();
    let mut leaves = Vec::new();
    let mut table_schema = manifest_table_schema;
    let mut schema_evolved = false;
    for (hash, metadata) in payload_versions {
        let attributes = metadata
            .extended_attributes
            .as_deref()
            .map(encode_canonical_attributes)
            .transpose()
            .map_err(|error| {
                StewardError::Content(format!("logical attributes for {path}: {error}"))
            })?
            .map(|bytes| {
                String::from_utf8(bytes)
                    .expect("canonical logical attributes are always valid UTF-8")
            });
        if let Some((object, leaf, schema)) = reusable_prior_leaf(
            prior_node,
            payload_kind,
            hash,
            metadata.timestamp.unwrap_or_default(),
            metadata.min_event_time,
            metadata.max_event_time,
            attributes.as_deref(),
        ) {
            if let Some(schema) = schema
                && !schema_evolved
            {
                if let Some(expected) = table_schema
                    && expected != schema
                {
                    table_schema = None;
                    schema_evolved = true;
                } else {
                    table_schema = Some(schema);
                }
            }
            let _ = reused_payloads.insert(object.hash);
            objects.push(object);
            leaves.push(leaf);
            continue;
        }

        let object = payloads.stage(ship, materialized, hash).await?;
        let staged_path = payloads.path(hash);

        let (logical_hash, logical_count, schema) = match payload_kind {
            CapsulePayloadKind::File => {
                if object.size == 0 {
                    if is_series {
                        return Err(StewardError::Content(format!(
                            "series {path} contains an empty file version that pondcapsule.4 \
                             cannot represent"
                        )));
                    }
                    if !metadata.is_empty() {
                        return Err(StewardError::Content(format!(
                            "empty file version {path} carries metadata that pondcapsule.4 \
                              cannot represent"
                        )));
                    }
                    payloads.omit_empty_file(hash);
                    continue;
                }
                let mut leaf_hasher = IncrementalFileLeafHasher::new(
                    object.size,
                    metadata.min_event_time,
                    metadata.max_event_time,
                    attributes.as_deref().map(str::as_bytes),
                )
                .map_err(|error| {
                    StewardError::Content(format!("hash file leaf for {path}: {error}"))
                })?;
                let mut file = std::fs::File::open(&staged_path).map_err(|error| {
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
                let logical_hash = leaf_hasher.finish().map_err(|error| {
                    StewardError::Content(format!("finish file leaf for {path}: {error}"))
                })?;
                (logical_hash, object.size, None)
            }
            CapsulePayloadKind::Table => {
                let file = std::fs::File::open(&staged_path).map_err(|error| {
                    StewardError::Content(format!("open staged table leaf for {path}: {error}"))
                })?;
                let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|error| {
                    StewardError::Content(format!("open Parquet leaf for {path}: {error}"))
                })?;
                let schema = builder.schema().as_ref().clone();
                let fingerprint = schema_fingerprint(&schema).map_err(|error| {
                    StewardError::Content(format!("fingerprint table schema for {path}: {error}"))
                })?;
                if !schema_evolved {
                    if let Some(expected) = table_schema
                        && expected != fingerprint
                    {
                        table_schema = None;
                        schema_evolved = true;
                    } else {
                        table_schema = Some(fingerprint);
                    }
                }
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
                            StewardError::Content(format!(
                                "table leaf row count for {path} exceeds u64::MAX"
                            ))
                        })?;
                    let row_bytes =
                        encode_canonical_batch_rows(&schema, &batch).map_err(|error| {
                            StewardError::Content(format!("encode table rows for {path}: {error}"))
                        })?;
                    canonical_rows_len = canonical_rows_len
                        .checked_add(u64::try_from(row_bytes.len()).map_err(|_| {
                            StewardError::Content(format!(
                                "canonical table rows for {path} exceed u64::MAX"
                            ))
                        })?)
                        .ok_or_else(|| {
                            StewardError::Content(format!(
                                "canonical table rows for {path} exceed u64::MAX"
                            ))
                        })?;
                }
                if logical_count == 0 {
                    if is_series {
                        return Err(StewardError::Content(format!(
                            "series {path} contains an empty table version that pondcapsule.4 \
                             cannot represent"
                        )));
                    }
                    if !metadata.is_empty() {
                        return Err(StewardError::Content(format!(
                            "empty table version {path} carries metadata that pondcapsule.4 \
                              cannot represent"
                        )));
                    }
                    objects.push(object);
                    continue;
                }
                let mut leaf_hasher = IncrementalTableLeafHasher::new(
                    &schema,
                    logical_count,
                    canonical_rows_len,
                    metadata.min_event_time,
                    metadata.max_event_time,
                    attributes.as_deref().map(str::as_bytes),
                )
                .map_err(|error| {
                    StewardError::Content(format!("prepare table leaf for {path}: {error}"))
                })?;
                let file = std::fs::File::open(&staged_path).map_err(|error| {
                    StewardError::Content(format!("reopen staged table leaf for {path}: {error}"))
                })?;
                let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                    .map_err(|error| {
                        StewardError::Content(format!("reopen Parquet leaf for {path}: {error}"))
                    })?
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
                let logical_hash = leaf_hasher.finish().map_err(|error| {
                    StewardError::Content(format!("finish table leaf for {path}: {error}"))
                })?;
                (logical_hash, logical_count, Some(fingerprint))
            }
        };
        objects.push(object);
        leaves.push(CapsuleLeaf {
            logical_hash,
            logical_count,
            source_timestamp: metadata.timestamp.unwrap_or_default(),
            min_event_time: metadata.min_event_time,
            max_event_time: metadata.max_event_time,
            logical_attributes: attributes,
            schema_fingerprint: schema,
        });
    }
    if payload_kind == CapsulePayloadKind::Table && table_schema.is_none() && !schema_evolved {
        return Err(StewardError::Content(format!(
            "table node {path} has no readable schema"
        )));
    }
    let logical_root = capsule_series_root(payload_kind, table_schema, &leaves);
    Ok(CapsuleNode::Physical {
        payload_kind,
        schema_fingerprint: table_schema,
        logical_root,
        objects,
        leaves,
    })
}

#[allow(clippy::too_many_arguments)]
fn reusable_prior_leaf(
    prior_node: Option<&CapsuleNode>,
    payload_kind: CapsulePayloadKind,
    source_hash: ObjectHash,
    source_timestamp: i64,
    min_event_time: Option<i64>,
    max_event_time: Option<i64>,
    logical_attributes: Option<&str>,
) -> Option<(CapsuleObject, CapsuleLeaf, Option<ObjectHash>)> {
    let CapsuleNode::Physical {
        payload_kind: prior_kind,
        schema_fingerprint: _,
        objects,
        leaves,
        ..
    } = prior_node?
    else {
        return None;
    };
    if *prior_kind != payload_kind || objects.len() != leaves.len() {
        return None;
    }
    objects
        .iter()
        .zip(leaves)
        .find(|(object, leaf)| {
            object.hash == source_hash
                && leaf.source_timestamp == source_timestamp
                && leaf.min_event_time == min_event_time
                && leaf.max_event_time == max_event_time
                && leaf.logical_attributes.as_deref() == logical_attributes
        })
        .and_then(|(object, leaf)| match payload_kind {
            CapsulePayloadKind::File => Some((object.clone(), leaf.clone(), None)),
            CapsulePayloadKind::Table => leaf
                .schema_fingerprint
                .map(|schema| (object.clone(), leaf.clone(), Some(schema))),
        })
}

fn resolve_paths(entries: &[ManifestEntry]) -> Result<HashMap<String, String>, StewardError> {
    let by_id: HashMap<&str, &ManifestEntry> = entries
        .iter()
        .map(|entry| (entry.node_id.as_str(), entry))
        .collect();
    let root = entries
        .iter()
        .find(|entry| entry.parent_node_id.is_empty() && entry.name.is_empty())
        .ok_or_else(|| StewardError::Content("native manifest has no root".to_string()))?;
    let mut paths = HashMap::new();
    let _ = paths.insert(root.node_id.clone(), "/".to_string());
    let mut visiting = HashSet::new();
    for entry in entries {
        let _ = resolve_path(&entry.node_id, &by_id, &mut paths, &mut visiting)?;
    }
    Ok(paths)
}

fn resolve_path(
    node_id: &str,
    entries: &HashMap<&str, &ManifestEntry>,
    paths: &mut HashMap<String, String>,
    visiting: &mut HashSet<String>,
) -> Result<String, StewardError> {
    if let Some(path) = paths.get(node_id) {
        return Ok(path.clone());
    }
    if !visiting.insert(node_id.to_string()) {
        return Err(StewardError::Content(format!(
            "cycle in native manifest at node {node_id}"
        )));
    }
    let entry = entries.get(node_id).ok_or_else(|| {
        StewardError::Content(format!("native manifest references missing node {node_id}"))
    })?;
    let parent = resolve_path(&entry.parent_node_id, entries, paths, visiting)?;
    let path = if parent == "/" {
        format!("/{}", entry.name)
    } else {
        format!("{parent}/{}", entry.name)
    };
    let _ = visiting.remove(node_id);
    let _ = paths.insert(node_id.to_string(), path.clone());
    Ok(path)
}
