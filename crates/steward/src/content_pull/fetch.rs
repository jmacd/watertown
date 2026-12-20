// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Read a complete snapshot or the changes since a known publication from a `ContentSource`.

mod series;

use super::{FetchedGraph, FetchedObject, squash_publication_changes, verify};
use crate::{ContentSource, StewardError};
use series::fetch_series;
pub(crate) use series::{verify_series_extension, verify_series_segment};
use std::collections::{BTreeSet, HashMap, HashSet};
use sync_store::PublicationState;
use sync_store::content::{
    Commit, ManifestMapNode, ManifestRecord, ObjectHash, PublicationRecord, decode_tree,
};
use tinyfs::EntryType;

/// Fetch the verified object closure reachable from `ref_name`'s tip on
/// `remote`.
///
/// Returns an empty graph if the ref does not exist. Otherwise reads the tip
/// commit's manifest and descends its root tree. Series pack payloads and
/// large external blobs are read later, when the destination needs them.
///
/// # Errors
///
/// Returns an error if a referenced object is absent from the remote, if any
/// fetched object's bytes do not hash to the key it was fetched under, or if a
/// structured object fails to decode.
pub async fn fetch_object_graph(
    remote: &dyn ContentSource,
    ref_name: &str,
) -> Result<FetchedGraph, StewardError> {
    fetch_object_graph_since(remote, ref_name, None).await
}

/// Fetch the verified object closure at `ref_name`, stopping the commit walk
/// after `known_ancestor` has been fetched.
///
/// The boundary commit is included so callers can prove that the fetched tip
/// descends from their durable prior tip. A missing publication boundary or
/// missing commit in that interval is an error.
pub async fn fetch_object_graph_since(
    remote: &dyn ContentSource,
    ref_name: &str,
    known_ancestor: Option<ObjectHash>,
) -> Result<FetchedGraph, StewardError> {
    let Some(state) = remote
        .get_publication_state(ref_name)
        .await
        .map_err(|e| StewardError::Content(e.to_string()))?
    else {
        return Ok(FetchedGraph::default());
    };
    fetch_object_graph_at_publication(remote, state, known_ancestor).await
}

/// Fetch one exact immutable publication state, optionally stopping at a
/// snapshot boundary.
///
/// Unlike [`fetch_object_graph_since`], this does not reread the mutable active
/// publication row. Callers that already selected a state therefore fetch and
/// apply exactly that state even if the remote advances concurrently.
pub async fn fetch_object_graph_at_publication(
    remote: &dyn ContentSource,
    state: PublicationState,
    known_ancestor: Option<ObjectHash>,
) -> Result<FetchedGraph, StewardError> {
    let boundary = known_ancestor
        .map(PublicationBoundary::Snapshot)
        .unwrap_or(PublicationBoundary::None);
    descend_from_publication(remote, state, boundary).await
}

/// Fetch one exact immutable publication state back to an exact structured
/// acknowledgement.
///
/// The acknowledgement generation bounds publication-record reads before any
/// history is traversed, and its immutable record hash is required at the
/// exact generation boundary.
pub async fn fetch_object_graph_from_acknowledgement(
    remote: &dyn ContentSource,
    state: PublicationState,
    acknowledged: &PublicationState,
) -> Result<FetchedGraph, StewardError> {
    descend_from_publication(
        remote,
        state,
        PublicationBoundary::Acknowledged(acknowledged.clone()),
    )
    .await
}

/// Authenticate one active publication row against its immutable record and
/// snapshot commit using only fixed-key point reads.
pub async fn authenticate_publication_head(
    remote: &dyn ContentSource,
    state: &PublicationState,
) -> Result<(), StewardError> {
    let _ = authenticated_publication_head_commit(remote, state).await?;
    Ok(())
}

/// Authenticate one active row and return its verified tip commit.
pub async fn authenticated_publication_head_commit(
    remote: &dyn ContentSource,
    state: &PublicationState,
) -> Result<Commit, StewardError> {
    if remote.pond_id() != state.pond_id {
        return Err(StewardError::Content(format!(
            "publication row pond {} does not match source pond {}",
            state.pond_id,
            remote.pond_id()
        )));
    }
    let record = remote
        .get_publication_record(state.publication_record)
        .await?
        .ok_or_else(|| {
            StewardError::Content(format!(
                "publication record {} is absent",
                state.publication_record
            ))
        })?;
    if record.hash() != state.publication_record
        || record.pond_id != state.pond_id
        || record.ref_name != state.ref_name
        || record.format != state.format
        || record.snapshot_tip != state.snapshot_tip
        || record.manifest_root != state.manifest_root
    {
        return Err(StewardError::Content(
            "publication head record disagrees with active row identity".to_string(),
        ));
    }
    let bytes = fetch_verified(remote, state.snapshot_tip).await?;
    let commit = Commit::decode(&bytes).map_err(|error| {
        StewardError::Content(format!(
            "decode publication tip commit {}: {error}",
            state.snapshot_tip
        ))
    })?;
    if commit.hash() != state.snapshot_tip || commit.manifest_root != state.manifest_root {
        return Err(StewardError::Content(format!(
            "publication tip {} does not match its commit and manifest root",
            state.snapshot_tip
        )));
    }
    Ok(commit)
}

async fn descend_from_publication(
    remote: &dyn ContentSource,
    state: PublicationState,
    boundary: PublicationBoundary,
) -> Result<FetchedGraph, StewardError> {
    let known_ancestor = boundary.snapshot_tip();
    let mut graph = FetchedGraph {
        tip: Some(state.snapshot_tip),
        publication_state: Some(state.clone()),
        ..FetchedGraph::default()
    };
    let window = fetch_publication_chain(remote, &state, &boundary).await?;
    let records = &window.records;
    graph.publication_records = window.records.clone();
    graph.publication_boundary = window.boundary;
    let mut descriptors = BTreeSet::new();
    let mut pack_descriptors = BTreeSet::new();
    for (_, record) in records {
        descriptors.extend(record.introduced_objects.iter().copied());
        pack_descriptors.extend(record.introduced_packs.iter().copied());
    }
    for descriptor in &pack_descriptors {
        graph
            .publication_packs
            .entry(descriptor.series_hash)
            .or_default()
            .push(*descriptor);
    }
    for packs in graph.publication_packs.values_mut() {
        packs.sort_unstable();
        packs.dedup();
    }

    let mut commit_bytes = HashMap::new();
    for descriptor in descriptors
        .iter()
        .filter(|descriptor| descriptor.kind == sync_store::content::ContentObjectKind::Commit)
    {
        let bytes = remote.get_object(descriptor.hash).await?.ok_or_else(|| {
            StewardError::Content(format!(
                "publication names missing commit {}",
                descriptor.hash
            ))
        })?;
        verify(descriptor.hash, &bytes)?;
        let _ = commit_bytes.insert(descriptor.hash, bytes);
    }
    if let std::collections::hash_map::Entry::Vacant(entry) = commit_bytes.entry(state.snapshot_tip)
    {
        let bytes = remote
            .get_object(state.snapshot_tip)
            .await?
            .ok_or_else(|| {
                StewardError::Content(format!(
                    "publication tip commit {} is absent",
                    state.snapshot_tip
                ))
            })?;
        verify(state.snapshot_tip, &bytes)?;
        let _ = entry.insert(bytes);
    }
    graph.commits =
        walk_bounded_commit_delta(remote, state.snapshot_tip, known_ancestor, commit_bytes).await?;
    let tip_commit = graph
        .commits
        .first()
        .map(|(_, commit)| commit)
        .ok_or_else(|| StewardError::Content("publication has no tip commit".to_string()))?;
    if tip_commit.manifest_root != state.manifest_root {
        return Err(StewardError::Content(format!(
            "publication row manifest {} disagrees with tip commit {}",
            state.manifest_root, tip_commit.manifest_root
        )));
    }

    let tip_root_tree = tip_commit.root_tree_hash;
    if known_ancestor.is_none() {
        graph.manifest_complete = true;
        let records = fetch_complete_manifest(remote, state.manifest_root, &mut graph).await?;
        graph.manifest = records.iter().map(|record| record.entry.clone()).collect();
        fetch_tree(remote, tip_root_tree, &mut graph, true).await?;
    } else {
        let changes = squash_publication_changes(records)?;
        graph.manifest = changes
            .iter()
            .filter_map(|change| change.after.as_ref().map(|record| record.entry.clone()))
            .collect();
        graph.manifest_changes = changes;
        let changed_entries = graph.manifest.clone();
        for entry in changed_entries {
            match entry.entry_type {
                EntryType::DirectoryPhysical => {
                    let bytes = fetch_verified(remote, entry.child_hash).await?;
                    let tree = decode_tree(&bytes)
                        .map_err(|error| StewardError::Content(format!("decode tree: {error}")))?;
                    let _ = graph
                        .objects
                        .entry(entry.child_hash)
                        .or_insert_with(|| FetchedObject::Tree(tree.clone()));
                    let _ = graph.trees.insert(entry.child_hash, tree);
                    let _ = graph.bytes.insert(entry.child_hash, bytes);
                }
                EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries => {
                    fetch_series(
                        remote,
                        entry.child_hash,
                        entry.entry_type,
                        &mut graph,
                        false,
                    )
                    .await?;
                }
                EntryType::FilePhysicalVersion | EntryType::TablePhysicalVersion => {
                    fetch_blob(remote, entry.child_hash, &mut graph, false).await?;
                }
                EntryType::Symlink
                | EntryType::DirectoryDynamic
                | EntryType::FileDynamic
                | EntryType::TableDynamic => {
                    fetch_blob(remote, entry.child_hash, &mut graph, true).await?;
                }
            }
        }
    }
    Ok(graph)
}

struct PublicationWindow {
    records: Vec<(ObjectHash, PublicationRecord)>,
    boundary: Option<(ObjectHash, PublicationRecord)>,
}

enum PublicationBoundary {
    None,
    Snapshot(ObjectHash),
    Acknowledged(PublicationState),
}

impl PublicationBoundary {
    fn snapshot_tip(&self) -> Option<ObjectHash> {
        match self {
            Self::None => None,
            Self::Snapshot(snapshot_tip) => Some(*snapshot_tip),
            Self::Acknowledged(state) => Some(state.snapshot_tip),
        }
    }
}

async fn fetch_publication_chain(
    remote: &dyn ContentSource,
    state: &PublicationState,
    boundary: &PublicationBoundary,
) -> Result<PublicationWindow, StewardError> {
    if state.generation <= 0 {
        return Err(StewardError::Content(format!(
            "publication generation must be positive, got {}",
            state.generation
        )));
    }
    if let PublicationBoundary::Acknowledged(acknowledged) = boundary {
        if state.pond_id != acknowledged.pond_id
            || state.ref_name != acknowledged.ref_name
            || state.format != acknowledged.format
        {
            return Err(StewardError::Content(
                "publication state does not match acknowledgement identity".to_string(),
            ));
        }
        if acknowledged.generation <= 0 || state.generation <= acknowledged.generation {
            return Err(StewardError::Content(format!(
                "publication generation {} does not advance acknowledged generation {}",
                state.generation, acknowledged.generation
            )));
        }
    }

    let max_reads = match boundary {
        PublicationBoundary::None => 1,
        PublicationBoundary::Snapshot(_) => usize::try_from(state.generation).map_err(|_| {
            StewardError::Content(format!(
                "publication generation {} does not fit this platform",
                state.generation
            ))
        })?,
        PublicationBoundary::Acknowledged(acknowledged) => {
            let newer = state
                .generation
                .checked_sub(acknowledged.generation)
                .ok_or_else(|| {
                    StewardError::Content("publication generation delta overflow".to_string())
                })?;
            usize::try_from(newer)
                .map_err(|_| {
                    StewardError::Content(format!(
                        "publication generation delta {newer} does not fit this platform"
                    ))
                })?
                .checked_add(1)
                .ok_or_else(|| {
                    StewardError::Content("publication record read bound overflow".to_string())
                })?
        }
    };

    let mut records = Vec::new();
    let mut next = Some(state.publication_record);
    let mut seen = HashSet::new();
    for read_index in 0..max_reads {
        let hash = next.ok_or_else(|| {
            StewardError::Content(match boundary {
                PublicationBoundary::Acknowledged(acknowledged) => format!(
                    "publication history ended before acknowledged record {} at generation {}",
                    acknowledged.publication_record, acknowledged.generation
                ),
                PublicationBoundary::Snapshot(known) => {
                    format!("publication history does not contain known snapshot {known}")
                }
                PublicationBoundary::None => {
                    "publication head record is unexpectedly absent".to_string()
                }
            })
        })?;
        if !seen.insert(hash) {
            return Err(StewardError::Content(format!(
                "cycle in publication records at {hash}"
            )));
        }
        let record = remote
            .get_publication_record(hash)
            .await?
            .ok_or_else(|| StewardError::Content(format!("publication record {hash} is absent")))?;
        if record.hash() != hash
            || record.pond_id != state.pond_id
            || record.ref_name != state.ref_name
            || record.format != state.format
        {
            return Err(StewardError::Content(format!(
                "publication record {hash} has mismatched identity"
            )));
        }
        if records.is_empty()
            && (record.snapshot_tip != state.snapshot_tip
                || record.manifest_root != state.manifest_root)
        {
            return Err(StewardError::Content(
                "publication head disagrees with active row".to_string(),
            ));
        }

        match boundary {
            PublicationBoundary::None => {
                records.push((hash, record));
                return Ok(PublicationWindow {
                    records,
                    boundary: None,
                });
            }
            PublicationBoundary::Snapshot(known) if record.snapshot_tip == *known => {
                return Ok(PublicationWindow {
                    records,
                    boundary: Some((hash, record)),
                });
            }
            PublicationBoundary::Acknowledged(acknowledged) if read_index + 1 == max_reads => {
                if hash != acknowledged.publication_record
                    || record.snapshot_tip != acknowledged.snapshot_tip
                    || record.manifest_root != acknowledged.manifest_root
                {
                    return Err(StewardError::Content(format!(
                        "publication record at acknowledged generation {} does not match the \
                         exact acknowledgement boundary",
                        acknowledged.generation
                    )));
                }
                return Ok(PublicationWindow {
                    records,
                    boundary: Some((hash, record)),
                });
            }
            PublicationBoundary::Acknowledged(acknowledged)
                if hash == acknowledged.publication_record
                    || record.snapshot_tip == acknowledged.snapshot_tip =>
            {
                return Err(StewardError::Content(format!(
                    "publication reached acknowledgement generation {} before the advertised \
                     generation boundary",
                    acknowledged.generation
                )));
            }
            PublicationBoundary::Snapshot(_) | PublicationBoundary::Acknowledged(_) => {}
        }
        next = record.parent_publication_record;
        records.push((hash, record));
    }
    Err(StewardError::Content(match boundary {
        PublicationBoundary::Snapshot(known) => format!(
            "publication history does not contain known snapshot {known} within advertised \
             generation {}",
            state.generation
        ),
        PublicationBoundary::Acknowledged(acknowledged) => format!(
            "publication history did not reach acknowledged record {} at generation {}",
            acknowledged.publication_record, acknowledged.generation
        ),
        PublicationBoundary::None => "publication head record was not returned".to_string(),
    }))
}

async fn walk_bounded_commit_delta(
    remote: &dyn ContentSource,
    tip: ObjectHash,
    known_ancestor: Option<ObjectHash>,
    mut objects: HashMap<ObjectHash, Vec<u8>>,
) -> Result<Vec<(ObjectHash, Commit)>, StewardError> {
    let mut commits = Vec::new();
    let mut next = Some(tip);
    let mut seen = HashSet::new();
    while let Some(hash) = next {
        if !seen.insert(hash) {
            return Err(StewardError::Content(format!(
                "cycle in published commit delta at {hash}"
            )));
        }
        let bytes = match objects.remove(&hash) {
            Some(bytes) => bytes,
            None if Some(hash) == known_ancestor => {
                remote.get_object(hash).await?.ok_or_else(|| {
                    StewardError::Content(format!("known boundary commit {hash} is absent"))
                })?
            }
            None if known_ancestor.is_none() && commits.is_empty() => remote
                .get_object(hash)
                .await?
                .ok_or_else(|| StewardError::Content(format!("tip commit {hash} is absent")))?,
            None => {
                return Err(StewardError::Content(match known_ancestor {
                    Some(known) => format!(
                        "remote tip {tip} does not descend from known snapshot {known}: \
                         publication delta is missing commit {hash}"
                    ),
                    None => format!("publication delta is missing commit {hash}"),
                }));
            }
        };
        verify(hash, &bytes)?;
        let commit = Commit::decode(&bytes)
            .map_err(|error| StewardError::Content(format!("decode commit {hash}: {error}")))?;
        next = commit.parent_commit_hash;
        commits.push((hash, commit));
        if Some(hash) == known_ancestor || known_ancestor.is_none() {
            break;
        }
    }
    Ok(commits)
}

async fn fetch_complete_manifest(
    remote: &dyn ContentSource,
    root: ObjectHash,
    graph: &mut FetchedGraph,
) -> Result<Vec<ManifestRecord>, StewardError> {
    let mut records = Vec::new();
    let mut stack = vec![root];
    let mut seen = HashSet::new();
    while let Some(hash) = stack.pop() {
        if !seen.insert(hash) {
            continue;
        }

        let bytes = fetch_verified(remote, hash).await?;
        let node = ManifestMapNode::decode(&bytes).map_err(|error| {
            StewardError::Content(format!("decode manifest node {hash}: {error}"))
        })?;
        let _ = graph.bytes.insert(hash, bytes);
        let _ = graph
            .objects
            .entry(hash)
            .or_insert_with(|| FetchedObject::ManifestNode(node.clone()));
        match node {
            ManifestMapNode::Leaf { record, .. } => records.push(record),
            ManifestMapNode::Branch { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
        }
    }
    records.sort_by(|left, right| left.node_id().as_bytes().cmp(right.node_id().as_bytes()));
    Ok(records)
}

/// Fetch and authenticate a complete persistent manifest map.
///
/// Initial clone, capsule tooling, and explicit diagnostics use this. Ordinary
/// incremental consumers apply publication-record changes instead.
pub async fn fetch_manifest_records(
    remote: &dyn ContentSource,
    root: ObjectHash,
) -> Result<Vec<ManifestRecord>, StewardError> {
    let mut graph = FetchedGraph::default();
    fetch_complete_manifest(remote, root, &mut graph).await
}

/// Recursively fetch a tree object and everything reachable from its entries.
async fn fetch_tree(
    remote: &dyn ContentSource,
    tree_hash: ObjectHash,
    graph: &mut FetchedGraph,
    complete_series_chain: bool,
) -> Result<(), StewardError> {
    // Iterative worklist to avoid async recursion on the directory tree.
    let mut stack = vec![tree_hash];
    while let Some(hash) = stack.pop() {
        if graph.trees.contains_key(&hash) {
            continue;
        }
        let bytes = fetch_verified(remote, hash).await?;
        let entries =
            decode_tree(&bytes).map_err(|e| StewardError::Content(format!("decode tree: {e}")))?;
        let _ = graph
            .objects
            .entry(hash)
            .or_insert_with(|| FetchedObject::Tree(entries.clone()));
        let _ = graph.trees.insert(hash, entries.clone());
        let _ = graph.bytes.insert(hash, bytes);

        for entry in entries {
            match entry.entry_type {
                EntryType::DirectoryPhysical => stack.push(entry.child_hash),
                EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries => {
                    fetch_series(
                        remote,
                        entry.child_hash,
                        entry.entry_type,
                        graph,
                        complete_series_chain,
                    )
                    .await?;
                }
                EntryType::FilePhysicalVersion | EntryType::TablePhysicalVersion => {
                    fetch_blob(remote, entry.child_hash, graph, false).await?;
                }
                EntryType::Symlink
                | EntryType::DirectoryDynamic
                | EntryType::FileDynamic
                | EntryType::TableDynamic => {
                    fetch_blob(remote, entry.child_hash, graph, true).await?;
                }
            }
        }
    }
    Ok(())
}

/// Record a leaf blob object.  A blob may be inline (small, an `objects` row) or
/// external (large, in the remote blob store by hash).  Inline blobs are fetched
/// and verified now; external blobs are recorded by hash only and streamed at
/// rebuild time so a multi-gigabyte value never lands in a single buffer
/// (Decision D7).  Either way the rebuild adopts the bytes by hash.
async fn fetch_blob(
    remote: &dyn ContentSource,
    hash: ObjectHash,
    graph: &mut FetchedGraph,
    require_buffered: bool,
) -> Result<(), StewardError> {
    if graph.blob_hashes.contains(&hash) && (!require_buffered || graph.bytes.contains_key(&hash)) {
        return Ok(());
    }
    if !require_buffered
        && remote
            .object_size(hash)
            .await?
            .is_some_and(|size| size >= tlogfs::large_files::LARGE_FILE_THRESHOLD as u64)
    {
        let _ = graph.objects.entry(hash).or_insert(FetchedObject::External);
        let _ = graph.blob_hashes.insert(hash);
        let _ = graph.external_blobs.insert(hash);
        return Ok(());
    }
    if let Some(bytes) = remote
        .get_object(hash)
        .await
        .map_err(|e| StewardError::Content(e.to_string()))?
    {
        verify(hash, &bytes)?;
        let _ = graph
            .objects
            .entry(hash)
            .or_insert_with(|| FetchedObject::Blob(bytes.clone()));
        let _ = graph.blob_hashes.insert(hash);
        let _ = graph.bytes.insert(hash, bytes);
        return Ok(());
    }
    // Not an inline row: check the exact external key. Never list the complete
    // blob partition merely to establish one referenced object's presence.
    if !remote
        .has_blob(hash)
        .await
        .map_err(|e| StewardError::Content(e.to_string()))?
    {
        return Err(StewardError::Content(format!(
            "object {} is absent from the remote (inline and blob store)",
            hash.to_hex()
        )));
    }
    if require_buffered {
        return Err(StewardError::Content(format!(
            "structured leaf object {hash} is unavailable as buffered immutable content"
        )));
    }
    let _ = graph.objects.entry(hash).or_insert(FetchedObject::External);
    let _ = graph.blob_hashes.insert(hash);
    let _ = graph.external_blobs.insert(hash);
    Ok(())
}

/// Fetch an object's bytes and verify they hash to the requested key.
async fn fetch_verified(
    remote: &dyn ContentSource,
    hash: ObjectHash,
) -> Result<Vec<u8>, StewardError> {
    let bytes = remote
        .get_object(hash)
        .await
        .map_err(|e| StewardError::Content(e.to_string()))?
        .ok_or_else(|| {
            StewardError::Content(format!(
                "object {} is absent from the remote",
                hash.to_hex()
            ))
        })?;
    verify(hash, &bytes)?;
    Ok(bytes)
}
