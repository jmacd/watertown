// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Read a full destination snapshot or only the manifest records an incremental pull needs.

use crate::content_pull::{FetchedGraph, LocalPullCost};
use crate::{Ship, StewardError};
use std::collections::{HashMap, VecDeque};
use sync_store::content::{
    ManifestEntry, ManifestMapEditor, ManifestRecord, ManifestRecordChild, ObjectHash,
    SeriesManifest, decode_manifest_root,
};
use tinyfs::EntryType;

#[derive(Default)]
pub(super) struct TargetPlanningState {
    pub(super) nodes: HashMap<String, ManifestEntry>,
    pub(super) directory_children: HashMap<String, Vec<ManifestRecordChild>>,
    pub(super) series_leaves: HashMap<String, Vec<ObjectHash>>,
    pub(super) series_manifests: HashMap<String, SeriesManifest>,
    pub(super) index_bytes: Option<Vec<u8>>,
    pub(super) local_cost: LocalPullCost,
}

async fn read_target_index_bytes(
    target: &Ship,
    pond_id: &str,
    expected_root: Option<ObjectHash>,
) -> Result<(Option<Vec<u8>>, usize, usize), StewardError> {
    let store = crate::local_content::LocalContentStore::new(target.pond_path());
    let cursor = if expected_root.is_some() {
        store.read_manifest_root_cursor(pond_id)?
    } else {
        None
    };
    let cursor_reads = usize::from(cursor.is_some());
    if let (Some(expected_root), Some(bytes)) = (expected_root, cursor)
        && decode_manifest_root(&bytes).is_ok_and(|root| root == expected_root)
    {
        return Ok((Some(bytes), cursor_reads, 0));
    }

    let bytes = crate::content_tree::index_root_pointer_bytes(
        target.data_persistence().table().clone(),
        pond_id,
    )
    .await?;
    if let Some(bytes) = &bytes {
        store.write_manifest_root_cursor(pond_id, bytes)?;
        if let Some(expected_root) = expected_root {
            let actual = decode_manifest_root(bytes).map_err(StewardError::Content)?;
            if actual != expected_root {
                return Err(StewardError::Content(format!(
                    "destination manifest root {actual} does not match the authenticated pull \
                     boundary {expected_root}; refusing an O(history) fallback"
                )));
            }
        }
    }
    let row_reads = usize::from(bytes.is_some());
    Ok((bytes, cursor_reads, row_reads))
}

fn directory_children_from_entries(
    nodes: &HashMap<String, ManifestEntry>,
) -> HashMap<String, Vec<ManifestRecordChild>> {
    let mut children: HashMap<String, Vec<ManifestRecordChild>> = HashMap::new();
    for entry in nodes.values() {
        if entry.parent_node_id.is_empty() {
            continue;
        }
        children
            .entry(entry.parent_node_id.clone())
            .or_default()
            .push(ManifestRecordChild::new(
                entry.node_id.clone(),
                entry.name.clone(),
                entry.entry_type,
            ));
    }
    for entries in children.values_mut() {
        entries.sort_by(|left, right| left.node_id.as_bytes().cmp(right.node_id.as_bytes()));
    }
    children
}

pub(super) async fn full_target_planning_state(
    target: &mut Ship,
    foreign_id: Option<&str>,
) -> Result<TargetPlanningState, StewardError> {
    let (nodes, series_leaves) = if let Some(pond_id) = foreign_id {
        crate::content_tree::build_target_state_for_pond(target, pond_id).await?
    } else {
        crate::content_tree::build_target_state(target).await?
    };
    let (index_bytes, cursor_reads, row_reads) = if nodes.is_empty() {
        (None, 0, 0)
    } else {
        let pond_id = foreign_id.unwrap_or_else(|| target.data_persistence().pond_id());
        read_target_index_bytes(target, pond_id, None).await?
    };
    let retained_leaf_hashes_scanned = series_leaves.values().map(Vec::len).sum();
    Ok(TargetPlanningState {
        directory_children: directory_children_from_entries(&nodes),
        nodes,
        series_leaves,
        series_manifests: HashMap::new(),
        index_bytes,
        local_cost: LocalPullCost {
            full_target_scan: true,
            manifest_root_cursor_files_read: cursor_reads,
            manifest_root_rows_read: row_reads,
            retained_leaf_hashes_scanned,
            ..LocalPullCost::default()
        },
    })
}

fn incremental_boundary_manifest_root(graph: &FetchedGraph) -> Result<ObjectHash, StewardError> {
    if graph.manifest_complete {
        return Err(StewardError::Content(
            "complete graph has no incremental manifest boundary".to_string(),
        ));
    }
    let (boundary_hash, boundary) = graph.commits.last().ok_or_else(|| {
        StewardError::Content("incremental graph has no boundary commit".to_string())
    })?;
    if Some(*boundary_hash) == graph.tip {
        return Err(StewardError::Content(
            "incremental graph contains no prior boundary commit".to_string(),
        ));
    }
    Ok(boundary.manifest_root)
}

fn load_target_record<F>(
    editor: &mut ManifestMapEditor<F>,
    cache: &mut HashMap<String, Option<ManifestRecord>>,
    node_id: &str,
) -> Result<Option<ManifestRecord>, StewardError>
where
    F: FnMut(ObjectHash) -> Result<Vec<u8>, String>,
{
    if let Some(record) = cache.get(node_id) {
        return Ok(record.clone());
    }
    let record = editor.lookup(node_id).map_err(StewardError::Content)?;
    let _ = cache.insert(node_id.to_string(), record.clone());
    Ok(record)
}

fn decode_local_series_manifest(
    store: &crate::local_content::LocalContentStore,
    node_id: &str,
    hash: ObjectHash,
) -> Result<SeriesManifest, StewardError> {
    let bytes = store.read(hash).map_err(|error| {
        StewardError::Content(format!(
            "incremental pull cannot read prior series manifest {hash} for node {node_id}: \
             {error}; native-v2 does not fall back to rescanning retained series rows"
        ))
    })?;
    let manifest = SeriesManifest::decode(&bytes).map_err(|error| {
        StewardError::Content(format!(
            "decode prior series manifest {hash} for node {node_id}: {error}"
        ))
    })?;
    if manifest.hash() != hash {
        return Err(StewardError::Content(format!(
            "prior series manifest for node {node_id} hashes to {}, expected {hash}",
            manifest.hash()
        )));
    }
    Ok(manifest)
}

pub(super) async fn sparse_target_planning_state(
    target: &Ship,
    graph: &FetchedGraph,
    pond_id: &str,
) -> Result<TargetPlanningState, StewardError> {
    let expected_root = incremental_boundary_manifest_root(graph)?;
    let (index_bytes, cursor_reads, row_reads) =
        read_target_index_bytes(target, pond_id, Some(expected_root)).await?;
    let index_bytes = index_bytes.ok_or_else(|| {
        StewardError::Content(
            "incremental pull has no destination .pond-node-index baseline; run an explicit \
                 full rebuild (or rebuild the graft) instead of rescanning local history"
                .to_string(),
        )
    })?;
    let prior_root = decode_manifest_root(&index_bytes).map_err(StewardError::Content)?;
    debug_assert_eq!(prior_root, expected_root);

    let local_store = crate::local_content::LocalContentStore::new(target.pond_path());
    let mut manifest_nodes_read = 0usize;
    let mut editor = ManifestMapEditor::new(Some(prior_root), |hash| {
        manifest_nodes_read += 1;
        local_store.read_string_error(hash).map_err(|error| {
            format!(
                "incremental pull cannot read local manifest-map node {hash}: {error}; \
                 run an explicit full rebuild instead of rescanning the Delta table"
            )
        })
    });
    let mut cache = HashMap::<String, Option<ManifestRecord>>::new();
    let mut records = HashMap::<String, ManifestRecord>::new();
    let mut directory_children = HashMap::<String, Vec<ManifestRecordChild>>::new();
    let mut series_manifests = HashMap::<String, SeriesManifest>::new();
    let changes = graph
        .manifest_changes
        .iter()
        .map(|change| (change.node_id().to_string(), change))
        .collect::<HashMap<_, _>>();
    let mut parents = VecDeque::new();

    for change in &graph.manifest_changes {
        let node_id = change.node_id();
        let current = load_target_record(&mut editor, &mut cache, node_id)?;
        if current != change.before {
            return Err(StewardError::Content(format!(
                "incremental publication baseline for node {node_id} does not match the \
                 destination manifest map"
            )));
        }
        if let Some(record) = current {
            if record.entry.entry_type == EntryType::DirectoryPhysical {
                let _ = directory_children.insert(node_id.to_string(), record.children.clone());
            }
            if matches!(
                record.entry.entry_type,
                EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
            ) && change
                .after
                .as_ref()
                .is_some_and(|after| after.entry.child_hash != record.entry.child_hash)
            {
                let manifest =
                    decode_local_series_manifest(&local_store, node_id, record.entry.child_hash)?;
                let _ = series_manifests.insert(node_id.to_string(), manifest);
            }
            if !record.entry.parent_node_id.is_empty() {
                parents.push_back(record.entry.parent_node_id.clone());
            }
            let _ = records.insert(node_id.to_string(), record);
        }
        if let Some(after) = &change.after
            && !after.entry.parent_node_id.is_empty()
        {
            parents.push_back(after.entry.parent_node_id.clone());
        }
    }
    parents.push_back(tinyfs::ROOT_UUID.to_string());

    while let Some(node_id) = parents.pop_front() {
        if records.contains_key(&node_id) {
            continue;
        }
        let current = load_target_record(&mut editor, &mut cache, &node_id)?;
        if let Some(record) = current {
            if record.entry.entry_type == EntryType::DirectoryPhysical {
                let _ = directory_children.insert(node_id.clone(), record.children.clone());
            }
            if !record.entry.parent_node_id.is_empty() {
                parents.push_back(record.entry.parent_node_id.clone());
            }
            let _ = records.insert(node_id, record);
        } else if let Some(after) = changes
            .get(&node_id)
            .and_then(|change| change.after.as_ref())
            && !after.entry.parent_node_id.is_empty()
        {
            parents.push_back(after.entry.parent_node_id.clone());
        }
    }
    drop(editor);

    let nodes = records
        .into_iter()
        .map(|(node_id, record)| (node_id, record.entry))
        .collect::<HashMap<_, _>>();
    Ok(TargetPlanningState {
        local_cost: LocalPullCost {
            manifest_root_cursor_files_read: cursor_reads,
            manifest_root_rows_read: row_reads,
            manifest_nodes_read,
            manifest_records_loaded: nodes.len(),
            series_manifests_read: series_manifests.len(),
            ..LocalPullCost::default()
        },
        nodes,
        directory_children,
        series_leaves: HashMap::new(),
        series_manifests,
        index_bytes: Some(index_bytes),
    })
}
