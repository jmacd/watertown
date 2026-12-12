// SPDX-License-Identifier: Apache-2.0

//! Build physical manifest entries from ordered native versions, reusing matching prior leaves.

mod leaves;

use super::CapsulePayloads;
use crate::content_tree::MaterializedObjects;
use crate::{Ship, StewardError};
use std::collections::HashSet;
use sync_store::content::SeriesManifest;
use sync_store::{
    CapsuleLeaf, CapsuleNode, CapsuleObject, CapsulePayloadKind, ManifestEntry, ObjectHash,
    VersionMeta, capsule_series_root, encode_canonical_attributes,
};
use tinyfs::EntryType;

pub(super) async fn build_physical_node(
    ship: &Ship,
    materialized: &MaterializedObjects,
    native: &ManifestEntry,
    path: &str,
    prior_node: Option<&CapsuleNode>,
    payloads: &mut CapsulePayloads,
    reused_payloads: &mut HashSet<ObjectHash>,
) -> Result<CapsuleNode, StewardError> {
    let (payload_kind, is_series) = match native.entry_type {
        EntryType::FilePhysicalVersion => (CapsulePayloadKind::File, false),
        EntryType::FilePhysicalSeries => (CapsulePayloadKind::File, true),
        EntryType::TablePhysicalVersion => (CapsulePayloadKind::Table, false),
        EntryType::TablePhysicalSeries => (CapsulePayloadKind::Table, true),
        _ => {
            return Err(StewardError::Content(format!(
                "non-physical node passed to physical capsule builder: {path}"
            )));
        }
    };
    let versions = payload_versions(materialized, native, path, is_series)?;
    let mut objects = Vec::new();
    let mut leaves = Vec::new();
    let mut schemas = TableSchema::Unseen;
    for (hash, metadata) in versions {
        let attributes = canonical_attributes(&metadata, path)?;
        if let Some((object, leaf, schema)) = reusable_prior_leaf(
            prior_node,
            payload_kind,
            hash,
            &metadata,
            attributes.as_deref(),
        ) {
            if let Some(schema) = schema {
                schemas.observe(schema);
            }
            let _ = reused_payloads.insert(object.hash);
            objects.push(object);
            leaves.push(leaf);
            continue;
        }

        let object = payloads.stage(ship, materialized, hash).await?;
        let staged_path = payloads.path(hash);
        let leaf = match payload_kind {
            CapsulePayloadKind::File if object.size == 0 => {
                validate_empty_version("file", path, is_series, &metadata)?;
                payloads.omit_empty_file(hash);
                continue;
            }
            CapsulePayloadKind::File => Some(leaves::file_leaf(
                &staged_path,
                path,
                object.size,
                &metadata,
                attributes,
            )?),
            CapsulePayloadKind::Table => {
                let (fingerprint, leaf) =
                    leaves::table_leaf(&staged_path, path, &metadata, attributes)?;
                schemas.observe(fingerprint);
                if leaf.is_none() {
                    validate_empty_version("table", path, is_series, &metadata)?;
                }
                leaf
            }
        };
        objects.push(object);
        leaves.extend(leaf);
    }

    let schema_fingerprint = match schemas {
        TableSchema::Common(schema) => Some(schema),
        TableSchema::Unseen if payload_kind == CapsulePayloadKind::Table => {
            return Err(StewardError::Content(format!(
                "table node {path} has no readable schema"
            )));
        }
        TableSchema::Unseen | TableSchema::Mixed => None,
    };
    Ok(CapsuleNode::Physical {
        payload_kind,
        schema_fingerprint,
        logical_root: capsule_series_root(payload_kind, schema_fingerprint, &leaves),
        objects,
        leaves,
    })
}

enum TableSchema {
    Unseen,
    Common(ObjectHash),
    Mixed,
}

impl TableSchema {
    fn observe(&mut self, fingerprint: ObjectHash) {
        match self {
            Self::Unseen => *self = Self::Common(fingerprint),
            Self::Common(previous) if *previous != fingerprint => *self = Self::Mixed,
            Self::Common(_) | Self::Mixed => {}
        }
    }
}

fn validate_empty_version(
    kind: &str,
    path: &str,
    is_series: bool,
    metadata: &VersionMeta,
) -> Result<(), StewardError> {
    if is_series {
        return Err(StewardError::Content(format!(
            "series {path} contains an empty {kind} version that pondcapsule.4 cannot represent"
        )));
    }
    if !metadata.is_empty() {
        return Err(StewardError::Content(format!(
            "empty {kind} version {path} carries metadata that pondcapsule.4 cannot represent"
        )));
    }
    Ok(())
}

fn canonical_attributes(
    metadata: &VersionMeta,
    path: &str,
) -> Result<Option<String>, StewardError> {
    let Some(raw) = metadata.extended_attributes.as_deref() else {
        return Ok(None);
    };
    let bytes = encode_canonical_attributes(raw).map_err(|error| {
        StewardError::Content(format!("logical attributes for {path}: {error}"))
    })?;
    Ok(Some(String::from_utf8(bytes).expect(
        "canonical logical attributes are always valid UTF-8",
    )))
}

fn payload_versions(
    materialized: &MaterializedObjects,
    native: &ManifestEntry,
    path: &str,
    is_series: bool,
) -> Result<Vec<(ObjectHash, VersionMeta)>, StewardError> {
    if !is_series {
        let [metadata] = native.versions.as_slice() else {
            return Err(StewardError::Content(format!(
                "{path} has one payload version but {} metadata versions",
                native.versions.len()
            )));
        };
        return Ok(vec![(native.child_hash, metadata.clone())]);
    }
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
    Ok(versions)
}

fn reusable_prior_leaf(
    prior_node: Option<&CapsuleNode>,
    payload_kind: CapsulePayloadKind,
    source_hash: ObjectHash,
    metadata: &VersionMeta,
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
                && leaf.source_timestamp == metadata.timestamp.unwrap_or_default()
                && leaf.min_event_time == metadata.min_event_time
                && leaf.max_event_time == metadata.max_event_time
                && leaf.logical_attributes.as_deref() == logical_attributes
        })
        .and_then(|(object, leaf)| match payload_kind {
            CapsulePayloadKind::File => Some((object.clone(), leaf.clone(), None)),
            CapsulePayloadKind::Table => leaf
                .schema_fingerprint
                .map(|schema| (object.clone(), leaf.clone(), Some(schema))),
        })
}
