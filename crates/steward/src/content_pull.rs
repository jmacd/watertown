// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Native content pulls: authenticate the publication and coordinate a mirror rebuild or foreign import.
//!
//! This module implements native-v2 fetch. An initial clone traverses the
//! requested persistent manifest map and snapshot. A consumer with a known
//! publication head walks only newer immutable publication records and their
//! changed manifest/object set. Every fetched object's bytes are re-hashed
//! against its raw object-store key before a rebuild can consume it.
//!
//! Planning checks the destination's retained series prefix before requesting
//! physical pack payloads. The write transaction verifies the resulting content
//! roots before committing the mirror or foreign partition.

mod apply;
mod fetch;
mod plan;

pub(crate) use apply::{decode_table_object, finalize_writer};
pub use fetch::{
    authenticate_publication_head, authenticated_publication_head_commit, fetch_manifest_records,
    fetch_object_graph, fetch_object_graph_at_publication, fetch_object_graph_from_acknowledgement,
    fetch_object_graph_since,
};
pub(crate) use fetch::{verify_series_extension, verify_series_segment};
use plan::Destination;

use std::collections::{BTreeMap, BTreeSet};

use crate::content_source::ContentSource;
use sync_store::PublicationState;
use sync_store::content::{
    Commit, ManifestChange, ManifestEntry, ManifestMapEditor, ManifestMapNode, ObjectHash,
    PackDescriptor, PackIndex, PublicationRecord, SeriesManifest, TreeEntry, decode_manifest_root,
};
use tinyfs::{EntryType, NodeID, WD};
use tlogfs::PondUserMetadata;
use tokio::io::AsyncWriteExt;

use crate::{Ship, StewardError};

/// A fetched content object, in the structured form a rebuild needs, alongside
/// its exact bytes (kept so the rebuild can write file content and re-verify).
#[derive(Debug, Clone)]
pub enum FetchedObject {
    /// A directory: its decoded, canonical-order entries.
    Tree(Vec<TreeEntry>),
    /// A leaf blob: a file version's bytes, a symlink target, or recipe bytes.
    Blob(Vec<u8>),
    /// A large leaf blob that lives out-of-row in the remote blob store and is
    /// deliberately *not* buffered (Decision D7).  Its bytes are streamed from
    /// the remote straight into the local writer at rebuild time, keyed by this
    /// object's hash; only its presence is recorded here.
    External,
    /// A verified `watertown.series.v3` logical series
    /// (`docs/planning/0097-logical-series/logical-series-identity-design.md` delivery gate 4).
    ///
    /// By the time this variant exists in [`FetchedGraph::objects`], the
    /// series manifest and selected v4 pack metadata have been fetched and
    /// authenticated. Physical objects remain unfetched until materialization
    /// knows the destination's durable logical prefix.
    SeriesV2(Box<FetchedSeriesV2>),
    /// One decoded persistent manifest-map node.
    ManifestNode(ManifestMapNode),
}

/// The immutable, verified state of one fetched `watertown.series.v3` logical series.
///
/// `leaf_hashes` come from v3 descriptors whose range proofs were verified
/// against `manifest`. Physical pack objects are intentionally not fetched
/// until materialization, after the destination prefix has been validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedSeriesV2 {
    /// The `watertown.series.v3` object's own content address -- the hash the owning
    /// tree entry's `child_hash` named.
    pub manifest_hash: ObjectHash,
    /// The decoded series manifest.
    pub manifest: SeriesManifest,
    /// The fetched linked segment packs, `(pack_hash, decoded PackIndex)`, in
    /// increasing leaf-range order. A fresh clone receives a complete linked
    /// chain covering `[0, manifest.leaf_count())`; an incremental fetch may
    /// retain only the publication-window suffix.
    pub packs: Vec<(ObjectHash, PackIndex)>,
    /// First whole-series leaf index represented in [`Self::leaf_hashes`].
    pub leaf_start: u64,
    /// Logical leaf hashes represented by the fetched segment suffix, in
    /// whole-series order starting at [`Self::leaf_start`].
    pub leaf_hashes: Vec<ObjectHash>,
    /// Immutable prefix series state immediately before [`Self::leaf_start`],
    /// present only for a bounded incremental fetch.
    pub base_series_hash: Option<ObjectHash>,
    /// Decoded manifest for [`Self::base_series_hash`].
    pub base_manifest: Option<SeriesManifest>,
    /// Every physical object hash the fetched segment packs name, in first-seen
    /// order across `packs`, deduplicated. These are metadata references only;
    /// the corresponding payloads are fetched on demand during materialization.
    pub physical_object_hashes: Vec<ObjectHash>,
}

/// The verified object closure reachable from a remote tip commit.
#[derive(Debug, Clone, Default)]
pub struct FetchedGraph {
    /// The tip commit's hash.
    pub tip: Option<ObjectHash>,
    /// Fixed-size active publication row that named this graph.
    pub publication_state: Option<PublicationState>,
    /// Commits in tip-first order. A full snapshot needs only its tip commit;
    /// an incremental fetch includes the known ancestor at the end of the window.
    pub commits: Vec<(ObjectHash, Commit)>,
    /// Compatibility view containing one validated interpretation per payload.
    ///
    /// Because one hash may serve multiple semantic roles, production
    /// materialization uses `trees`, `series`, `blob_hashes`, and `bytes`
    /// instead of assuming this enum is exhaustive.
    pub objects: BTreeMap<ObjectHash, FetchedObject>,
    /// Independently validated tree interpretations keyed by payload hash.
    pub trees: BTreeMap<ObjectHash, Vec<TreeEntry>>,
    /// Independently validated series interpretations keyed by payload hash.
    pub series: BTreeMap<ObjectHash, Box<FetchedSeriesV2>>,
    /// Payload hashes authenticated for use as leaf blobs.
    pub blob_hashes: BTreeSet<ObjectHash>,
    /// Raw bytes of every fetched *inline* object, keyed by content hash.  Large
    /// external blobs are absent here by design -- they are never buffered.
    pub bytes: BTreeMap<ObjectHash, Vec<u8>>,
    /// Hashes of large leaf blobs that live in the remote blob store and are
    /// streamed rather than buffered (Decision D7).
    pub external_blobs: BTreeSet<ObjectHash>,
    /// The tip commit's node manifest: one entry per node, recording the
    /// source's `node_id` alongside its parent, name, type, and content
    /// address (Section 4.5).  Empty when the graph is empty.  Kept out of
    /// `objects`/`bytes` because the manifest is pond-specific identity, not
    /// part of the dedup-shareable pure-content closure.
    pub manifest: Vec<ManifestEntry>,
    /// Net changed records when `manifest_complete` is false.
    pub manifest_changes: Vec<ManifestChange>,
    /// Whether `manifest` is the complete current snapshot rather than only
    /// changed upserts.
    pub manifest_complete: bool,
    /// Immutable packs learned from publication records, grouped by series.
    pub publication_packs: BTreeMap<ObjectHash, Vec<PackDescriptor>>,
    /// Publication records newer than the requested durable boundary, newest
    /// first. This is the authenticated publication window used for
    /// apply-before-ack recovery.
    pub publication_records: Vec<(ObjectHash, PublicationRecord)>,
    /// Exact publication record at the requested durable boundary, excluded
    /// from [`Self::publication_records`] so its object inventory is not
    /// fetched again.
    pub publication_boundary: Option<(ObjectHash, PublicationRecord)>,
}

impl FetchedGraph {
    /// The tip commit's root tree hash, or `None` if the graph is empty.
    #[must_use]
    pub fn root_tree_hash(&self) -> Option<ObjectHash> {
        self.commits.first().map(|(_, c)| c.root_tree_hash)
    }

    /// Total number of distinct objects fetched.
    #[must_use]
    pub fn len(&self) -> usize {
        self.objects.len()
    }

    /// True if no objects were fetched.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }
}

fn squash_publication_changes(
    records_newest_first: &[(ObjectHash, PublicationRecord)],
) -> Result<Vec<ManifestChange>, StewardError> {
    let mut changes = BTreeMap::<String, ManifestChange>::new();
    for (_, record) in records_newest_first.iter().rev() {
        for change in &record.manifest_changes {
            let node_id = change.node_id().to_string();
            match changes.get_mut(&node_id) {
                Some(existing) => {
                    if existing.after != change.before {
                        return Err(StewardError::Content(format!(
                            "publication manifest deltas are discontinuous at node {node_id}"
                        )));
                    }
                    existing.after = change.after.clone();
                }
                None => {
                    let _ = changes.insert(node_id, change.clone());
                }
            }
        }
    }
    Ok(changes
        .into_values()
        .filter(|change| change.before != change.after)
        .collect())
}

/// Enforce the content-addressing invariant: the bytes must hash to the key.
fn verify(hash: ObjectHash, bytes: &[u8]) -> Result<(), StewardError> {
    let actual = ObjectHash::of_bytes(bytes);
    if actual != hash {
        return Err(StewardError::Content(format!(
            "fetched object hashes to {} but was fetched as {}",
            actual.to_hex(),
            hash.to_hex()
        )));
    }
    Ok(())
}

/// The result of rebuilding a pond from a fetched object graph.  Counts reflect
/// nodes *created* in this rebuild; an incremental pull that only versions or
/// renames existing nodes reports zeros here.
#[derive(Debug, Clone, Default)]
pub struct RebuildOutcome {
    /// The tip commit's root tree hash that was rebuilt.
    pub root_tree_hash: Option<ObjectHash>,
    /// Number of directories created.
    pub dirs: usize,
    /// Number of single-version files/tables created.
    pub files: usize,
    /// Number of symlinks created.
    pub symlinks: usize,
    /// Number of multi-version series created.
    pub series: usize,
    /// Number of dynamic nodes created.
    pub dynamic: usize,
    /// Local planning work used to decide this rebuild.
    pub local_cost: LocalPullCost,
}

/// Observable local work performed while planning one pull.
///
/// Ordinary incremental native-v2 pulls use the persistent manifest map and
/// prior series manifest, so `full_target_scan` is false and
/// `retained_leaf_hashes_scanned` is zero. Full clone/rebuild and explicit
/// diagnostics may still report a complete scan.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalPullCost {
    /// Whether planning folded the complete destination pond.
    pub full_target_scan: bool,
    /// Fixed local manifest-root cursor files read.
    pub manifest_root_cursor_files_read: usize,
    /// Latest reserved-index rows returned by bounded recovery queries.
    pub manifest_root_rows_read: usize,
    /// Immutable Patricia-map node files read by point lookup.
    pub manifest_nodes_read: usize,
    /// Distinct destination manifest records loaded, including parent paths.
    pub manifest_records_loaded: usize,
    /// Prior `watertown.series.v3` manifest files read.
    pub series_manifests_read: usize,
    /// Retained per-leaf hashes enumerated by planning.
    pub retained_leaf_hashes_scanned: usize,
}

/// Rebuild or incrementally update a tlogfs pond from a fetched object graph
/// (design Section 8.5).
///
/// The fetched node manifest carries the source's real `node_id`s; the consumer
/// adopts them so the rebuilt pond is row-identical to the source and every
/// later pull is a `node_id`-keyed diff (Decision D8).  The target need not be
/// empty: this computes the target's current node state, diffs it against the
/// source manifest by `node_id`, and applies the difference -- creating new
/// nodes (with adopted ids), appending file/series versions, renaming moved
/// nodes in place, and deleting nodes absent from the source -- in a single
/// transaction.
///
/// # Errors
///
/// Returns an error if the graph is empty or carries no manifest, if the graph
/// references an object it does not contain, if a node's `entry_type` changed
/// or it was reparented (both unsupported), if a symlink target is not valid
/// UTF-8, if a recipe fails to decode, if a series is not an exact append, or
/// if a write fails. After applying, the destination's incremental native-v2
/// fold must equal the tip's root tree hash and persistent manifest-map root.
pub async fn rebuild_pond(
    target: &mut Ship,
    remote: &dyn ContentSource,
    graph: &FetchedGraph,
) -> Result<RebuildOutcome, StewardError> {
    rebuild_pond_inner(target, remote, graph, false).await
}

/// Rebuild a pond without dispatching restored post-commit factories or
/// remotes for the rebuild transaction.
///
/// This is the bootstrap path for `pond restore`: automatic configuration is
/// part of the restored content, but it must not execute before the restore
/// has completed and the operator can supply the target environment.
pub async fn rebuild_pond_suppressed(
    target: &mut Ship,
    remote: &dyn ContentSource,
    graph: &FetchedGraph,
) -> Result<RebuildOutcome, StewardError> {
    rebuild_pond_inner(target, remote, graph, true).await
}

async fn rebuild_pond_inner(
    target: &mut Ship,
    remote: &dyn ContentSource,
    graph: &FetchedGraph,
    suppress_post_commit: bool,
) -> Result<RebuildOutcome, StewardError> {
    let root = graph
        .root_tree_hash()
        .ok_or_else(|| StewardError::Content("cannot rebuild from an empty graph".to_string()))?;
    if authenticated_zero_change_transition(graph)? {
        let pond_id = target.data_persistence().pond_id().to_string();
        if destination_matches_publication_for_pond(target, graph, &pond_id).await? {
            return Ok(RebuildOutcome::default());
        }
        return Err(StewardError::Content(
            "authenticated zero-change publication does not match the destination content roots"
                .to_string(),
        ));
    }
    if graph.manifest.is_empty() && graph.manifest_changes.is_empty() {
        return Err(StewardError::Content(
            "fetched graph has no node manifest".to_string(),
        ));
    }
    let tip_manifest_root = graph
        .commits
        .first()
        .map(|(_, c)| c.manifest_root)
        .ok_or_else(|| StewardError::Content("fetched graph has no tip commit".to_string()))?;

    let plan = plan::prepare(target, remote, graph, root, Destination::Mirror).await?;
    let mut pack_objects = plan.prepare_pack_objects(remote).await?;
    let metadata = PondUserMetadata::new(vec!["pull".to_string()]);
    let mut tx = if suppress_post_commit {
        target.begin_write_suppressed(&metadata).await?
    } else {
        target.begin_write(&metadata).await?
    };
    tx.expect_content_roots(root, tip_manifest_root);
    let apply_result = async {
        let root_wd = tx.root().await?;
        plan.apply(root_wd, remote, &mut pack_objects).await
    }
    .await;
    if let Err(error) = apply_result {
        return Err(tx.abort_preserving(error).await);
    }
    _ = tx.commit().await?;

    Ok(plan.outcome)
}

/// Cross-pond import: rebuild a *foreign* pond's tree under its own `pond_id`
/// partition (Section 8.5.2, mount scoping), so a mount entry at the import
/// path resolves into it.  Unlike [`rebuild_pond`] -- which mirrors the source
/// at the local root and adopts the local pond_id -- this writes the source's
/// nodes beneath the foreign pond's well-known root, diffing against whatever of
/// the foreign tree is already present, and advances only the foreign pond's
/// seq allocator so the local pond's contiguous numbering is untouched.
///
/// # Errors
///
/// Same conditions as [`rebuild_pond`], computed over `foreign_pond_id`: the
/// graph must carry a manifest, references must resolve, and the bounded
/// native-v2 update must produce the tip root tree hash and manifest root.
pub async fn import_pond(
    target: &mut Ship,
    remote: &dyn ContentSource,
    graph: &FetchedGraph,
    foreign_pond_id: uuid7::Uuid,
) -> Result<RebuildOutcome, StewardError> {
    import_pond_inner(target, remote, graph, foreign_pond_id, None, false).await
}

/// Atomically import a foreign pond, materialize its local mount, and pin the
/// imported tip. A failed import cannot leave either the foreign rows or the
/// local graft metadata partially committed.
pub async fn import_graft(
    target: &mut Ship,
    remote: &dyn ContentSource,
    graph: &FetchedGraph,
    foreign_pond_id: uuid7::Uuid,
    name: &str,
    mount_path: &str,
) -> Result<RebuildOutcome, StewardError> {
    let graft = prepare_graft(graph, foreign_pond_id, name, mount_path)?;
    import_pond_inner(target, remote, graph, foreign_pond_id, Some(graft), false).await
}

/// Atomically discard and recreate one foreign pond partition together with
/// its mount and pin. Local content and other foreign partitions are untouched.
pub async fn replace_graft(
    target: &mut Ship,
    remote: &dyn ContentSource,
    graph: &FetchedGraph,
    foreign_pond_id: uuid7::Uuid,
    name: &str,
    mount_path: &str,
) -> Result<RebuildOutcome, StewardError> {
    let graft = prepare_graft(graph, foreign_pond_id, name, mount_path)?;
    import_pond_inner(target, remote, graph, foreign_pond_id, Some(graft), true).await
}

fn prepare_graft(
    graph: &FetchedGraph,
    foreign_pond_id: uuid7::Uuid,
    name: &str,
    mount_path: &str,
) -> Result<PreparedGraft, StewardError> {
    let pinned_tip = graph
        .tip
        .ok_or_else(|| StewardError::Content("cannot graft a graph with no tip".to_string()))?;
    let pin = crate::GraftPin {
        foreign_pond_id: foreign_pond_id.to_string(),
        mount_path: mount_path.to_string(),
        pinned_tip: pinned_tip.to_hex(),
    };
    let pin_yaml = pin
        .to_yaml()
        .map_err(|error| StewardError::Content(format!("serialize graft pin: {error}")))?;
    let (parent, leaf) = crate::split_mount_path(mount_path).map_err(StewardError::Content)?;
    Ok(PreparedGraft {
        parent: parent.to_string(),
        leaf: leaf.to_string(),
        pin_path: crate::GraftPin::pin_path(name),
        pin_name: name.to_string(),
        pin_yaml,
    })
}

struct PreparedGraft {
    parent: String,
    leaf: String,
    pin_path: String,
    pin_name: String,
    pin_yaml: String,
}

async fn apply_graft_metadata(
    tx: &crate::guard::StewardTransactionGuard<'_>,
    graft: &PreparedGraft,
    foreign_id: &str,
    replace: bool,
) -> Result<(), StewardError> {
    use tinyfs::EntryType;

    let root = tx.root().await?;
    let _ = root.create_dir_all(&graft.parent).await?;
    let parent_wd = root.open_dir_path(&graft.parent).await?;
    let foreign_pond_id = uuid7::Uuid::from(
        *uuid::Uuid::parse_str(foreign_id)
            .map_err(|error| StewardError::Content(format!("parse foreign pond id: {error}")))?
            .as_bytes(),
    );
    let foreign_node = tx.foreign_root_node(foreign_pond_id).await?;
    if let Some(existing) = parent_wd.entry(&graft.leaf).await? {
        let existing_pond = existing.pond_id.as_deref().ok_or_else(|| {
            StewardError::Aborted(format!(
                "mount path `{}/{}` contains local content; refusing scoped graft replacement",
                graft.parent, graft.leaf
            ))
        })?;
        if existing_pond != foreign_id {
            return Err(StewardError::Aborted(format!(
                "mount path `{}/{}` belongs to pond {}; refusing to replace graft {}",
                graft.parent, graft.leaf, existing_pond, foreign_id
            )));
        }
        if replace {
            parent_wd.remove_entry(&graft.leaf).await?;
            let _ = parent_wd.insert_node(&graft.leaf, foreign_node).await?;
        } else if existing.child_node_id != foreign_node.id().node_id() {
            return Err(StewardError::Aborted(format!(
                "mount path `{}/{}` points to foreign node {} instead of root {}",
                graft.parent,
                graft.leaf,
                existing.child_node_id,
                foreign_node.id().node_id()
            )));
        }
    } else {
        let _ = parent_wd.insert_node(&graft.leaf, foreign_node).await?;
    }

    let _ = root.create_dir_all(crate::SYS_DIR).await?;
    let _ = root.create_dir_all(crate::SYS_GRAFTS_DIR).await?;
    let pin_is_current = if root.exists(&graft.pin_path).await {
        root.read_file_path_to_vec(&graft.pin_path).await? == graft.pin_yaml.as_bytes()
    } else {
        false
    };
    if !pin_is_current && root.exists(&graft.pin_path).await {
        let grafts_dir = root.open_dir_path(crate::SYS_GRAFTS_DIR).await?;
        grafts_dir.remove_entry(&graft.pin_name).await?;
    }
    if !pin_is_current {
        let mut writer = root
            .async_writer_path_with_type(&graft.pin_path, EntryType::FilePhysicalVersion)
            .await?;
        writer.write_all(graft.pin_yaml.as_bytes()).await?;
        writer.shutdown().await?;
    }
    Ok(())
}

fn authenticated_zero_change_transition(graph: &FetchedGraph) -> Result<bool, StewardError> {
    if graph.manifest_complete
        || !graph.manifest.is_empty()
        || !graph.manifest_changes.is_empty()
        || graph.commits.len() < 2
    {
        return Ok(false);
    }
    let (_, tip) = &graph.commits[0];
    let (_, boundary) = graph.commits.last().expect("checked at least two commits");
    if tip.root_tree_hash != boundary.root_tree_hash || tip.manifest_root != boundary.manifest_root
    {
        return Err(StewardError::Content(
            "publication has no manifest changes but its authenticated content roots changed"
                .to_string(),
        ));
    }
    Ok(true)
}

async fn destination_matches_publication_for_pond(
    target: &Ship,
    graph: &FetchedGraph,
    pond_id: &str,
) -> Result<bool, StewardError> {
    let tip = graph
        .commits
        .first()
        .map(|(_, commit)| commit)
        .ok_or_else(|| StewardError::Content("fetched graph has no tip commit".to_string()))?;
    destination_matches_commit_for_pond(target, tip, pond_id).await
}

async fn destination_matches_commit_for_pond(
    target: &Ship,
    commit: &Commit,
    pond_id: &str,
) -> Result<bool, StewardError> {
    let Some(index_bytes) = crate::content_tree::index_root_pointer_bytes(
        target.data_persistence().table().clone(),
        pond_id,
    )
    .await?
    else {
        return Ok(false);
    };
    let local_manifest_root = decode_manifest_root(&index_bytes).map_err(StewardError::Content)?;
    if local_manifest_root != commit.manifest_root {
        return Ok(false);
    }

    let store = crate::local_content::LocalContentStore::new(target.pond_path());
    let mut editor = ManifestMapEditor::new(Some(local_manifest_root), |hash| {
        store.read_string_error(hash)
    });
    let root = editor
        .lookup(tinyfs::ROOT_UUID)
        .map_err(StewardError::Content)?;
    let Some(root) = root else {
        return Err(StewardError::Content(
            "destination manifest map has no root record".to_string(),
        ));
    };
    Ok(root.entry.parent_node_id.is_empty()
        && root.entry.name.is_empty()
        && root.entry.entry_type == EntryType::DirectoryPhysical
        && root.entry.child_hash == commit.root_tree_hash)
}

/// Authenticate an exact-identity no-op against the destination's
/// authoritative reserved-index row and root manifest record.
pub async fn authenticate_destination_publication_head(
    target: &Ship,
    state: &PublicationState,
    commit: &Commit,
    pond_id: &str,
) -> Result<(), StewardError> {
    if state.snapshot_tip != commit.hash() || state.manifest_root != commit.manifest_root {
        return Err(StewardError::Content(
            "authenticated publication state disagrees with its tip commit".to_string(),
        ));
    }
    let index_bytes = crate::content_tree::index_root_pointer_bytes(
        target.data_persistence().table().clone(),
        pond_id,
    )
    .await?
    .ok_or_else(|| {
        StewardError::Content(format!(
            "destination pond {pond_id} has no authoritative manifest-root index"
        ))
    })?;
    let local_manifest_root = decode_manifest_root(&index_bytes).map_err(StewardError::Content)?;
    if local_manifest_root != commit.manifest_root {
        return Err(StewardError::Content(format!(
            "destination pond {pond_id} manifest root {local_manifest_root} does not match \
             authenticated publication root {}",
            commit.manifest_root
        )));
    }
    let store = crate::local_content::LocalContentStore::new(target.pond_path());
    let mut editor = ManifestMapEditor::new(Some(local_manifest_root), |hash| {
        store.read_string_error(hash)
    });
    let root = editor
        .lookup(tinyfs::ROOT_UUID)
        .map_err(StewardError::Content)?
        .ok_or_else(|| {
            StewardError::Content(format!(
                "destination pond {pond_id} manifest map has no root record"
            ))
        })?;
    if !root.entry.parent_node_id.is_empty()
        || !root.entry.name.is_empty()
        || root.entry.entry_type != EntryType::DirectoryPhysical
        || root.entry.child_hash != commit.root_tree_hash
    {
        return Err(StewardError::Content(format!(
            "destination pond {pond_id} roots do not match authenticated publication {}",
            state.snapshot_tip
        )));
    }
    Ok(())
}

/// Authenticate a graft no-op, including foreign roots, mount identity, and
/// the durable content pin.
pub async fn authenticate_graft_publication_head(
    target: &mut Ship,
    state: &PublicationState,
    commit: &Commit,
    name: &str,
    mount_path: &str,
) -> Result<(), StewardError> {
    let foreign_id = state.pond_id.to_string();
    authenticate_destination_publication_head(target, state, commit, &foreign_id).await?;
    let (parent, leaf) = crate::split_mount_path(mount_path).map_err(StewardError::Content)?;
    let expected_pin = crate::GraftPin {
        foreign_pond_id: foreign_id.clone(),
        mount_path: mount_path.to_string(),
        pinned_tip: state.snapshot_tip.to_hex(),
    };
    let pin_path = crate::GraftPin::pin_path(name);
    let tx = target
        .begin_read(&PondUserMetadata::new(vec![
            "pull".to_string(),
            "authenticate-graft-noop".to_string(),
            name.to_string(),
        ]))
        .await?;
    let validation = async {
        let root = tx.root().await?;
        let parent = root.open_dir_path(parent).await.map_err(|error| {
            StewardError::Content(format!(
                "graft mount parent for {mount_path:?} is absent: {error}"
            ))
        })?;
        let mount = parent.entry(leaf).await?.ok_or_else(|| {
            StewardError::Content(format!("graft mount {mount_path:?} is absent"))
        })?;
        if mount.pond_id.as_deref() != Some(foreign_id.as_str())
            || mount.child_node_id.to_string() != tinyfs::ROOT_UUID
            || mount.entry_type != EntryType::DirectoryPhysical
        {
            return Err(StewardError::Content(format!(
                "graft mount {mount_path:?} does not reference foreign pond {foreign_id}'s root"
            )));
        }
        let pin_bytes = root
            .read_file_path_to_vec(&pin_path)
            .await
            .map_err(|error| {
                StewardError::Content(format!("read graft pin {pin_path:?}: {error}"))
            })?;
        let pin = crate::GraftPin::from_yaml_bytes(&pin_bytes).map_err(|error| {
            StewardError::Content(format!("parse graft pin {pin_path:?}: {error}"))
        })?;
        if pin != expected_pin {
            return Err(StewardError::Content(format!(
                "graft pin {pin_path:?} does not match authenticated publication {}",
                state.snapshot_tip
            )));
        }
        Ok(())
    }
    .await;
    let close = tx.commit().await;
    validation?;
    let _ = close?;
    Ok(())
}

/// Authenticate that the destination's durable manifest-map transaction
/// already represents the fetched publication tip.
///
/// Used only to recover the mirror apply/ack crash window. The comparison is
/// against the verified remote commit's two content roots and the authoritative
/// reserved index row, not a mutable control-table acknowledgement or cache.
pub async fn destination_matches_publication(
    target: &Ship,
    graph: &FetchedGraph,
) -> Result<bool, StewardError> {
    let pond_id = target.data_persistence().pond_id().to_string();
    destination_matches_publication_for_pond(target, graph, &pond_id).await
}

/// Authenticate that a fetched incremental publication window continues the
/// exact durable consumer acknowledgement, including producer/ref identity,
/// publication-record lineage, generations, commit ancestry, and both content
/// roots at every published snapshot.
pub fn authenticate_publication_window(
    graph: &FetchedGraph,
    acknowledged: &PublicationState,
) -> Result<(), StewardError> {
    let current = graph.publication_state.as_ref().ok_or_else(|| {
        StewardError::Content("fetched graph has no publication state".to_string())
    })?;
    if current.pond_id != acknowledged.pond_id
        || current.ref_name != acknowledged.ref_name
        || current.format != acknowledged.format
        || current.generation <= acknowledged.generation
    {
        return Err(StewardError::Content(
            "fetched publication window does not continue the consumer acknowledgement".to_string(),
        ));
    }
    let (boundary_hash, boundary) = graph.publication_boundary.as_ref().ok_or_else(|| {
        StewardError::Content(
            "fetched publication window has no authenticated acknowledgement boundary".to_string(),
        )
    })?;
    if *boundary_hash != acknowledged.publication_record
        || boundary.snapshot_tip != acknowledged.snapshot_tip
        || boundary.manifest_root != acknowledged.manifest_root
        || boundary.pond_id != acknowledged.pond_id
        || boundary.ref_name != acknowledged.ref_name
    {
        return Err(StewardError::Content(
            "fetched publication boundary does not match the exact consumer acknowledgement"
                .to_string(),
        ));
    }
    let generation_delta =
        usize::try_from(current.generation - acknowledged.generation).map_err(|_| {
            StewardError::Content("publication generation delta is invalid".to_string())
        })?;
    if graph.publication_records.len() != generation_delta {
        return Err(StewardError::Content(format!(
            "publication lineage contains {} record(s), but generations {} to {} require \
             {generation_delta}",
            graph.publication_records.len(),
            acknowledged.generation,
            current.generation
        )));
    }

    let mut commit_indexes = Vec::new();
    let mut prior_commit_index = 0usize;
    for record in graph
        .publication_records
        .iter()
        .map(|(_, record)| record)
        .chain(std::iter::once(boundary))
    {
        let relative = graph.commits[prior_commit_index..]
            .iter()
            .position(|(hash, commit)| {
                *hash == record.snapshot_tip && commit.manifest_root == record.manifest_root
            })
            .ok_or_else(|| {
                StewardError::Content(format!(
                    "publication record for snapshot {} is not bound to the fetched commit \
                     ancestry and manifest root",
                    record.snapshot_tip
                ))
            })?;
        prior_commit_index += relative;
        commit_indexes.push(prior_commit_index);
        prior_commit_index = prior_commit_index.checked_add(1).ok_or_else(|| {
            StewardError::Content("publication commit index overflow".to_string())
        })?;
    }
    if commit_indexes.first().copied() != Some(0) {
        return Err(StewardError::Content(
            "publication head record is not bound to the fetched tip commit".to_string(),
        ));
    }
    for (record_index, (_, record)) in graph.publication_records.iter().enumerate() {
        let start = commit_indexes[record_index];
        let parent = commit_indexes[record_index + 1];
        if parent <= start {
            return Err(StewardError::Content(
                "publication records do not advance through distinct commit snapshots".to_string(),
            ));
        }
        let expected = publication_delta_from_commits(
            graph.commits[start..parent]
                .iter()
                .rev()
                .map(|(_, commit)| commit),
        )?;
        require_record_matches_commit_delta(record, &expected)?;
    }
    Ok(())
}

/// Reconstruct and authenticate the structured publication boundary named
/// only by a durable snapshot pin.
///
/// This is used for graft recovery after the structured acknowledgement was
/// explicitly cleared. The active row's generation bounds the preceding fetch;
/// this function then binds the located immutable publication record, commit,
/// and manifest root before the pin may be used as an incremental boundary.
pub fn authenticate_pinned_publication_boundary(
    graph: &FetchedGraph,
    pinned_tip: ObjectHash,
) -> Result<PublicationState, StewardError> {
    let current = graph.publication_state.as_ref().ok_or_else(|| {
        StewardError::Content("fetched graph has no publication state".to_string())
    })?;
    let (record_hash, record) = graph.publication_boundary.as_ref().ok_or_else(|| {
        StewardError::Content(format!(
            "fetched publication window has no immutable record for pinned snapshot {pinned_tip}"
        ))
    })?;
    if record.snapshot_tip != pinned_tip {
        return Err(StewardError::Content(format!(
            "fetched publication boundary {} does not match pinned snapshot {pinned_tip}",
            record.snapshot_tip
        )));
    }
    let newer = i64::try_from(graph.publication_records.len()).map_err(|_| {
        StewardError::Content("publication window length does not fit i64".to_string())
    })?;
    let generation = current.generation.checked_sub(newer).ok_or_else(|| {
        StewardError::Content("pinned publication generation underflow".to_string())
    })?;
    let boundary = PublicationState::new(
        current.pond_id,
        &current.ref_name,
        record.snapshot_tip,
        record.manifest_root,
        *record_hash,
        generation,
        0,
    )
    .map_err(|error| StewardError::Content(error.to_string()))?;
    authenticate_publication_window(graph, &boundary)?;
    Ok(boundary)
}

/// Narrow an already authenticated publication window to the suffix after an
/// applied snapshot pin.
///
/// The pin must name a newer immutable publication record inside the exact
/// acknowledged window. Older, unrelated, or head pins are rejected.
pub fn narrow_authenticated_publication_window(
    graph: &FetchedGraph,
    acknowledged: &PublicationState,
    applied_tip: ObjectHash,
) -> Result<(PublicationState, FetchedGraph), StewardError> {
    authenticate_publication_window(graph, acknowledged)?;
    if applied_tip == acknowledged.snapshot_tip {
        return Ok((acknowledged.clone(), graph.clone()));
    }
    let record_index = graph
        .publication_records
        .iter()
        .position(|(_, record)| record.snapshot_tip == applied_tip)
        .ok_or_else(|| {
            StewardError::Content(format!(
                "graft pin {applied_tip} is not inside the authenticated publication window"
            ))
        })?;
    if record_index == 0 {
        return Err(StewardError::Content(format!(
            "graft pin {applied_tip} already names the current publication"
        )));
    }
    narrow_publication_window_at(graph, record_index)
}

#[derive(Default)]
struct AuthenticatedPublicationDelta {
    objects: BTreeSet<sync_store::content::ObjectDescriptor>,
    packs: BTreeSet<PackDescriptor>,
    changes: BTreeMap<String, ManifestChange>,
}

fn publication_delta_from_commits<'a>(
    commits: impl IntoIterator<Item = &'a Commit>,
) -> Result<AuthenticatedPublicationDelta, StewardError> {
    let mut delta = AuthenticatedPublicationDelta::default();
    for commit in commits {
        let _ = delta
            .objects
            .insert(sync_store::content::ObjectDescriptor::new(
                commit.hash(),
                sync_store::content::ContentObjectKind::Commit,
            ));
        delta
            .objects
            .extend(commit.introduced_objects.iter().copied());
        delta.packs.extend(commit.introduced_packs.iter().copied());
        for change in &commit.manifest_changes {
            let node_id = change.node_id().to_string();
            match delta.changes.get_mut(&node_id) {
                Some(existing) => {
                    if existing.after != change.before {
                        return Err(StewardError::Content(format!(
                            "published commit deltas are discontinuous at node {node_id}"
                        )));
                    }
                    existing.after = change.after.clone();
                    if existing.before == existing.after {
                        let _ = delta.changes.remove(&node_id);
                    }
                }
                None => {
                    let _ = delta.changes.insert(node_id, change.clone());
                }
            }
        }
    }
    Ok(delta)
}

fn require_record_matches_commit_delta(
    record: &PublicationRecord,
    expected: &AuthenticatedPublicationDelta,
) -> Result<(), StewardError> {
    let objects = record
        .introduced_objects
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    if objects != expected.objects {
        return Err(StewardError::Content(format!(
            "publication record {} object inventory does not match its exact commit interval",
            record.hash()
        )));
    }
    let packs = record
        .introduced_packs
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    if packs != expected.packs {
        return Err(StewardError::Content(format!(
            "publication record {} pack inventory does not match its exact commit interval",
            record.hash()
        )));
    }
    let changes = record
        .manifest_changes
        .iter()
        .cloned()
        .map(|change| (change.node_id().to_string(), change))
        .collect::<BTreeMap<_, _>>();
    if changes != expected.changes {
        return Err(StewardError::Content(format!(
            "publication record {} manifest changes do not match its exact commit interval",
            record.hash()
        )));
    }
    Ok(())
}

/// When the destination already represents an intermediate publication in an
/// authenticated fetched window, return that repaired frontier plus a graph
/// narrowed to only the still-unapplied suffix.
pub async fn recover_applied_publication(
    target: &Ship,
    graph: &FetchedGraph,
    acknowledged: &PublicationState,
) -> Result<Option<(PublicationState, FetchedGraph)>, StewardError> {
    authenticate_publication_window(graph, acknowledged)?;
    let current = graph.publication_state.as_ref().ok_or_else(|| {
        StewardError::Content("fetched graph has no publication state".to_string())
    })?;
    if target.control_table().pond_id_uuid() != current.pond_id {
        return Err(StewardError::Content(format!(
            "destination pond {} does not match publication source pond {}",
            target.control_table().pond_id_uuid(),
            current.pond_id
        )));
    }

    let pond_id = target.data_persistence().pond_id().to_string();
    for (record_index, (_record_hash, record)) in
        graph.publication_records.iter().enumerate().skip(1)
    {
        let Some(commit_index) = graph.commits.iter().position(|(hash, commit)| {
            *hash == record.snapshot_tip && commit.manifest_root == record.manifest_root
        }) else {
            return Err(StewardError::Content(format!(
                "intermediate publication {} is absent from the fetched commit ancestry",
                record.snapshot_tip
            )));
        };
        if !destination_matches_commit_for_pond(target, &graph.commits[commit_index].1, &pond_id)
            .await?
        {
            continue;
        }
        return narrow_publication_window_at(graph, record_index).map(Some);
    }
    Ok(None)
}

fn narrow_publication_window_at(
    graph: &FetchedGraph,
    record_index: usize,
) -> Result<(PublicationState, FetchedGraph), StewardError> {
    let current = graph.publication_state.as_ref().ok_or_else(|| {
        StewardError::Content("fetched graph has no publication state".to_string())
    })?;
    let (record_hash, record) = graph.publication_records.get(record_index).ok_or_else(|| {
        StewardError::Content(format!(
            "publication window has no record at index {record_index}"
        ))
    })?;
    let commit_index = graph
        .commits
        .iter()
        .position(|(hash, commit)| {
            *hash == record.snapshot_tip && commit.manifest_root == record.manifest_root
        })
        .ok_or_else(|| {
            StewardError::Content(format!(
                "publication {} is absent from the fetched commit ancestry",
                record.snapshot_tip
            ))
        })?;
    let generation = current
        .generation
        .checked_sub(i64::try_from(record_index).map_err(|_| {
            StewardError::Content("publication window index does not fit i64".to_string())
        })?)
        .ok_or_else(|| StewardError::Content("publication generation underflow".to_string()))?;
    let boundary = PublicationState::new(
        current.pond_id,
        &current.ref_name,
        record.snapshot_tip,
        record.manifest_root,
        *record_hash,
        generation,
        0,
    )
    .map_err(|error| StewardError::Content(error.to_string()))?;

    let mut remaining = graph.clone();
    remaining.commits.truncate(commit_index + 1);
    remaining.publication_records.truncate(record_index);
    remaining.publication_boundary = Some((*record_hash, record.clone()));
    remaining.manifest_changes = squash_publication_changes(&remaining.publication_records)?;
    remaining.manifest = remaining
        .manifest_changes
        .iter()
        .filter_map(|change| change.after.as_ref().map(|after| after.entry.clone()))
        .collect();
    remaining.publication_packs.clear();
    for (_, newer) in &remaining.publication_records {
        for descriptor in &newer.introduced_packs {
            remaining
                .publication_packs
                .entry(descriptor.series_hash)
                .or_default()
                .push(*descriptor);
        }
    }
    for packs in remaining.publication_packs.values_mut() {
        packs.sort_unstable();
        packs.dedup();
    }
    Ok((boundary, remaining))
}

async fn import_pond_inner(
    target: &mut Ship,
    remote: &dyn ContentSource,
    graph: &FetchedGraph,
    foreign_pond_id: uuid7::Uuid,
    graft: Option<PreparedGraft>,
    replace: bool,
) -> Result<RebuildOutcome, StewardError> {
    let root = graph
        .root_tree_hash()
        .ok_or_else(|| StewardError::Content("cannot import an empty graph".to_string()))?;
    let tip_manifest_root = graph
        .commits
        .first()
        .map(|(_, c)| c.manifest_root)
        .ok_or_else(|| StewardError::Content("fetched graph has no tip commit".to_string()))?;
    let foreign_id = foreign_pond_id.to_string();
    if authenticated_zero_change_transition(graph)? {
        if !destination_matches_publication_for_pond(target, graph, &foreign_id).await? {
            return Err(StewardError::Content(
                "authenticated zero-change publication does not match the imported foreign roots"
                    .to_string(),
            ));
        }
        if let Some(graft) = &graft {
            let tx = target
                .begin_write(&PondUserMetadata::new(vec![
                    "pull".to_string(),
                    "advance-graft-pin".to_string(),
                ]))
                .await?;
            if let Err(error) = apply_graft_metadata(&tx, graft, &foreign_id, false).await {
                return Err(tx.abort_preserving(error).await);
            }
            _ = tx.commit().await?;
        }
        let foreign_seq = graph
            .commits
            .first()
            .map(|(_, commit)| commit.provenance.seq)
            .unwrap_or(0);
        target
            .data_persistence_mut()
            .sync_last_txn_seq(&foreign_id, foreign_seq);
        return Ok(RebuildOutcome::default());
    }
    if graph.manifest.is_empty() && graph.manifest_changes.is_empty() {
        return Err(StewardError::Content(
            "fetched graph has no node manifest".to_string(),
        ));
    }
    let destination = if replace {
        Destination::ReplaceGraft(&foreign_id)
    } else {
        Destination::Import(&foreign_id)
    };
    let plan = plan::prepare(target, remote, graph, root, destination).await?;
    let mut pack_objects = plan.prepare_pack_objects(remote).await?;

    let pond_path = target.pond_path().to_path_buf();
    let tx = target
        .begin_write(&PondUserMetadata::new(vec![
            "pull".to_string(),
            "import".to_string(),
        ]))
        .await?;
    let apply_result = async {
        if plan.first_import {
            tx.initialize_foreign_root(foreign_pond_id).await?;
        }
        let foreign_node = tx.foreign_root_node(foreign_pond_id).await?;
        let foreign_np = tinyfs::NodePath {
            node: foreign_node,
            path: "/".into(),
        };
        let root_wd = tx.wd(&foreign_np, foreign_np.clone()).await?;
        if let Some(graft) = &graft {
            apply_graft_metadata(&tx, graft, &foreign_id, replace).await?;
        }
        plan.apply(root_wd.clone(), remote, &mut pack_objects)
            .await?;
        validate_and_stage_foreign_manifest(
            &tx,
            &root_wd,
            &foreign_id,
            &pond_path,
            plan.prior_index_bytes.as_deref(),
            root,
            tip_manifest_root,
        )
        .await
    }
    .await;
    if let Err(error) = apply_result {
        return Err(tx.abort_preserving(error).await);
    }
    _ = tx.commit().await?;
    let foreign_index_bytes = sync_store::content::encode_manifest_root(tip_manifest_root);
    if let Err(error) = crate::local_content::LocalContentStore::new(&pond_path)
        .write_manifest_root_cursor(&foreign_id, &foreign_index_bytes)
    {
        log::warn!(
            "committed foreign manifest-root cursor could not be refreshed; the next pull will \
             recover it from the reserved index: {error}"
        );
    }

    // Advance only the foreign pond's seq frontier so the local allocator stays
    // contiguous. The source tip is the newest commit even when the ancestry
    // fetch stopped at the destination's prior tip.
    let foreign_seq = graph
        .commits
        .first()
        .map(|(_, c)| c.provenance.seq)
        .unwrap_or(0);
    target
        .data_persistence_mut()
        .sync_last_txn_seq(&foreign_id, foreign_seq);

    Ok(plan.outcome)
}

async fn validate_and_stage_foreign_manifest(
    tx: &crate::guard::StewardTransactionGuard<'_>,
    foreign_root: &WD,
    foreign_pond_id: &str,
    pond_path: &std::path::Path,
    prior_index_bytes: Option<&[u8]>,
    expected_root_tree: ObjectHash,
    expected_manifest_root: ObjectHash,
) -> Result<(), StewardError> {
    let uncommitted = tx.state()?.uncommitted_live_rows().await?;
    let committed_table = tx.data_persistence()?.table().clone();
    let inputs = crate::content_tree::incremental_spine_inputs_v2(
        committed_table,
        prior_index_bytes.map(<[u8]>::to_vec),
        uncommitted,
        foreign_pond_id,
        pond_path,
    )
    .await?;
    if inputs.root_tree_hash != expected_root_tree || inputs.manifest_root != expected_manifest_root
    {
        return Err(StewardError::Content(format!(
            "imported foreign tree would produce root {} manifest {}, expected root {} manifest {}",
            inputs.root_tree_hash, inputs.manifest_root, expected_root_tree, expected_manifest_root
        )));
    }

    let local_store = crate::local_content::LocalContentStore::new(pond_path);
    local_store.put_batch(&inputs.object_bytes)?;
    local_store.put_batch(&inputs.pack_bytes)?;

    if prior_index_bytes == Some(inputs.index_bytes.as_slice()) {
        return Ok(());
    }
    let mut writer = if foreign_root.exists(tinyfs::INDEX_NODE_NAME).await {
        foreign_root.async_writer_reserved_index().await?
    } else {
        let node_id = NodeID::from_hex_string(tinyfs::INDEX_NODE_UUID)
            .map_err(|error| StewardError::Content(format!("reserved index node id: {error}")))?;
        foreign_root
            .create_file_with_id(tinyfs::INDEX_NODE_NAME, node_id)
            .await?
    };
    writer.write_all(&inputs.index_bytes).await?;
    writer.shutdown().await?;
    Ok(())
}

/// Resolve a `watertown.series.v3` object to its verified [`FetchedSeriesV2`] state.
///
/// # Errors
///
/// Returns an error if the object at `series_hash` is not a verified series.
fn series_v2(
    graph: &FetchedGraph,
    series_hash: ObjectHash,
) -> Result<&FetchedSeriesV2, StewardError> {
    graph
        .series
        .get(&series_hash)
        .map(Box::as_ref)
        .ok_or_else(|| {
            StewardError::Content(format!(
                "series object {} missing from graph",
                series_hash.to_hex()
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use sync_store::ContentRemote;
    use sync_store::testing::in_memory_remote_url;
    use tempfile::tempdir;
    use tokio::io::AsyncWriteExt;
    use uuid::Uuid;

    #[test]
    fn publication_window_requires_strictly_advancing_snapshot_bindings() {
        let pond = Uuid::new_v4();
        let make_commit = |parent, seq| {
            Commit::new(
                sync_store::content::ContentModelVersion::PublicationV2,
                ObjectHash::of_bytes(format!("tree-{seq}").as_bytes()),
                parent,
                ObjectHash::of_bytes(format!("manifest-{seq}").as_bytes()),
                sync_store::content::Provenance {
                    pond_id: pond.to_string(),
                    seq,
                    time_micros: seq,
                    author: "test".to_string(),
                    request: "test".to_string(),
                },
            )
        };
        let a = make_commit(None, 1);
        let a_hash = a.hash();
        let b = make_commit(Some(a_hash), 2);
        let b_hash = b.hash();
        let c = make_commit(Some(b_hash), 3);
        let c_hash = c.hash();
        let boundary = PublicationRecord::new(
            pond,
            "main",
            a_hash,
            a.manifest_root,
            None,
            vec![sync_store::content::ObjectDescriptor::new(
                a_hash,
                sync_store::content::ContentObjectKind::Commit,
            )],
            vec![],
            vec![],
        )
        .unwrap();
        let duplicate = PublicationRecord::new(
            pond,
            "main",
            c_hash,
            c.manifest_root,
            Some(boundary.hash()),
            vec![],
            vec![],
            vec![],
        )
        .unwrap();
        let head = PublicationRecord::new(
            pond,
            "main",
            c_hash,
            c.manifest_root,
            Some(duplicate.hash()),
            vec![sync_store::content::ObjectDescriptor::new(
                c_hash,
                sync_store::content::ContentObjectKind::Commit,
            )],
            vec![],
            vec![],
        )
        .unwrap();
        let acknowledged =
            PublicationState::new(pond, "main", a_hash, a.manifest_root, boundary.hash(), 1, 1)
                .unwrap();
        let current =
            PublicationState::new(pond, "main", c_hash, c.manifest_root, head.hash(), 3, 3)
                .unwrap();
        let graph = FetchedGraph {
            tip: Some(c_hash),
            publication_state: Some(current),
            commits: vec![(c_hash, c), (b_hash, b), (a_hash, a)],
            publication_records: vec![(head.hash(), head), (duplicate.hash(), duplicate)],
            publication_boundary: Some((boundary.hash(), boundary)),
            ..FetchedGraph::default()
        };
        let error = authenticate_publication_window(&graph, &acknowledged)
            .expect_err("two generations must not bind the same commit");
        assert!(
            error
                .to_string()
                .contains("not bound to the fetched commit ancestry")
                || error.to_string().contains("distinct commit snapshots"),
            "{error}"
        );
    }

    #[test]
    fn publication_window_rejects_inventory_shifted_between_records() {
        let pond = Uuid::new_v4();
        let root = ObjectHash::of_bytes(b"tree");
        let manifest = ObjectHash::of_bytes(b"manifest");
        let make_commit = |parent, seq, object| {
            Commit::new_with_delta(
                sync_store::content::ContentModelVersion::PublicationV2,
                root,
                parent,
                manifest,
                vec![],
                vec![sync_store::content::ObjectDescriptor::new(
                    object,
                    sync_store::content::ContentObjectKind::RawBlob,
                )],
                vec![],
                sync_store::content::Provenance {
                    pond_id: pond.to_string(),
                    seq,
                    time_micros: seq,
                    author: "test".to_string(),
                    request: "test".to_string(),
                },
            )
            .unwrap()
        };
        let object_a = ObjectHash::of_bytes(b"a");
        let object_b = ObjectHash::of_bytes(b"b");
        let object_c = ObjectHash::of_bytes(b"c");
        let a = make_commit(None, 1, object_a);
        let a_hash = a.hash();
        let b = make_commit(Some(a_hash), 2, object_b);
        let b_hash = b.hash();
        let c = make_commit(Some(b_hash), 3, object_c);
        let c_hash = c.hash();
        let boundary = PublicationRecord::new(
            pond,
            "main",
            a_hash,
            manifest,
            None,
            vec![
                sync_store::content::ObjectDescriptor::new(
                    a_hash,
                    sync_store::content::ContentObjectKind::Commit,
                ),
                sync_store::content::ObjectDescriptor::new(
                    object_a,
                    sync_store::content::ContentObjectKind::RawBlob,
                ),
            ],
            vec![],
            vec![],
        )
        .unwrap();
        let b_record = PublicationRecord::new(
            pond,
            "main",
            b_hash,
            manifest,
            Some(boundary.hash()),
            vec![sync_store::content::ObjectDescriptor::new(
                b_hash,
                sync_store::content::ContentObjectKind::Commit,
            )],
            vec![],
            vec![],
        )
        .unwrap();
        let c_record = PublicationRecord::new(
            pond,
            "main",
            c_hash,
            manifest,
            Some(b_record.hash()),
            vec![
                sync_store::content::ObjectDescriptor::new(
                    c_hash,
                    sync_store::content::ContentObjectKind::Commit,
                ),
                sync_store::content::ObjectDescriptor::new(
                    object_b,
                    sync_store::content::ContentObjectKind::RawBlob,
                ),
                sync_store::content::ObjectDescriptor::new(
                    object_c,
                    sync_store::content::ContentObjectKind::RawBlob,
                ),
            ],
            vec![],
            vec![],
        )
        .unwrap();
        let acknowledged =
            PublicationState::new(pond, "main", a_hash, manifest, boundary.hash(), 1, 1).unwrap();
        let current =
            PublicationState::new(pond, "main", c_hash, manifest, c_record.hash(), 3, 3).unwrap();
        let graph = FetchedGraph {
            tip: Some(c_hash),
            publication_state: Some(current),
            commits: vec![(c_hash, c), (b_hash, b), (a_hash, a)],
            publication_records: vec![(c_record.hash(), c_record), (b_record.hash(), b_record)],
            publication_boundary: Some((boundary.hash(), boundary)),
            ..FetchedGraph::default()
        };
        let error = authenticate_publication_window(&graph, &acknowledged)
            .expect_err("aggregate-equivalent shifted inventory must fail");
        assert!(error.to_string().contains("object inventory"), "{error}");
    }

    fn cost_series_node_id() -> NodeID {
        NodeID::from_hex_string("00000000-0000-7700-8000-000000000777")
            .expect("cost series node id")
    }

    async fn seed_cost_series(ship: &mut Ship, leaf_count: usize) {
        assert!(leaf_count > 0);
        let tx = ship
            .begin_write(&PondUserMetadata::new(vec!["seed-cost-series".to_string()]))
            .await
            .expect("begin seed transaction");
        let root = tx.root().await.expect("seed root");
        let first = vec![b'a'];
        let mut writer = root
            .create_file_with_id("observations.series", cost_series_node_id())
            .await
            .expect("create seeded series");
        writer.set_mtime(0);
        writer.write_all(&first).await.expect("write first leaf");
        writer.shutdown().await.expect("close first leaf");

        let file_id = root
            .get_node_path("/observations.series")
            .await
            .expect("seeded series path")
            .id();
        let mut cumulative = first.clone();
        let mut hash_state = tlogfs::bao_outboard::IncrementalHashState::new();
        hash_state.ingest(&first);
        let mut outboard =
            tlogfs::bao_outboard::SeriesOutboard::from_first_version_state(&hash_state, 1);
        for index in 1..leaf_count {
            let byte = vec![b'a' + u8::try_from(index % 26).expect("modulo fits")];
            let pending_start = cumulative.len() / tlogfs::bao_outboard::BLOCK_SIZE
                * tlogfs::bao_outboard::BLOCK_SIZE;
            outboard = tlogfs::bao_outboard::SeriesOutboard::append_version(
                &outboard,
                &cumulative[pending_start..],
                &byte,
            );
            cumulative.extend_from_slice(&byte);
            tx.state()
                .expect("seed state")
                .store_file_content_ref(
                    file_id,
                    tlogfs::file_writer::ContentRef::Small(byte),
                    tlogfs::file_writer::FileMetadata::Data,
                    Some(i64::try_from(index + 1).expect("version fits")),
                    Some(outboard.to_bytes()),
                    None,
                    Some(i64::try_from(index).expect("mtime fits")),
                    None,
                )
                .await
                .expect("store seeded leaf");
        }
        _ = tx.commit().await.expect("commit seeded series");
    }

    async fn append_cost_series(ship: &mut Ship, byte: u8) {
        ship.write_transaction(
            &PondUserMetadata::new(vec!["append-cost-series".to_string()]),
            async move |transaction| {
                let root = transaction.root().await?;
                let mut writer = root
                    .async_writer_path_with_type(
                        "/observations.series",
                        EntryType::FilePhysicalSeries,
                    )
                    .await?;
                writer.write_all(&[byte]).await?;
                writer.shutdown().await?;
                Ok(())
            },
        )
        .await
        .expect("append cost series");
    }

    async fn write_cost_file(ship: &mut Ship) {
        ship.write_transaction(
            &PondUserMetadata::new(vec!["write-cost-file".to_string()]),
            async move |transaction| {
                let root = transaction.root().await?;
                let mut writer = root
                    .async_writer_path_with_type("/changed.txt", EntryType::FilePhysicalVersion)
                    .await?;
                writer.write_all(b"changed").await?;
                writer.shutdown().await?;
                Ok(())
            },
        )
        .await
        .expect("write cost file");
    }

    async fn cost_fixture(
        label: &str,
        leaf_count: usize,
    ) -> (
        tempfile::TempDir,
        tempfile::TempDir,
        Ship,
        Ship,
        ContentRemote,
    ) {
        let producer_dir = tempdir().expect("producer tempdir");
        let consumer_dir = tempdir().expect("consumer tempdir");
        let mut producer = Ship::create_pond(producer_dir.path().join("producer"), label)
            .await
            .expect("create producer");
        let mut consumer = Ship::create_pond(consumer_dir.path().join("consumer"), label)
            .await
            .expect("create consumer");
        seed_cost_series(&mut producer, leaf_count).await;
        seed_cost_series(&mut consumer, leaf_count).await;
        assert_eq!(
            crate::compute_content_tree(&producer)
                .await
                .expect("producer root")
                .root_tree_hash,
            crate::compute_content_tree(&consumer)
                .await
                .expect("consumer root")
                .root_tree_hash
        );
        let url = in_memory_remote_url(&format!("{label}-{}", Uuid::new_v4()));
        let mut remote = ContentRemote::create_at_url(
            &url,
            producer.control_table().pond_id_uuid(),
            HashMap::new(),
        )
        .await
        .expect("create remote");
        let _ = crate::push_content_to_remote(&producer, &mut remote, "main")
            .await
            .expect("publish baseline");
        (producer_dir, consumer_dir, producer, consumer, remote)
    }

    #[tokio::test]
    async fn unrelated_file_apply_does_not_scan_thousand_leaf_series() {
        let (_producer_dir, _consumer_dir, mut producer, mut consumer, mut remote) =
            cost_fixture("local-cost-unrelated", 1_000).await;
        let baseline = remote
            .current_publication("main")
            .await
            .expect("read baseline")
            .expect("baseline state");
        write_cost_file(&mut producer).await;
        let _ = crate::push_content_to_remote(&producer, &mut remote, "main")
            .await
            .expect("publish file change");
        let graph = fetch_object_graph_since(&remote, "main", Some(baseline.snapshot_tip))
            .await
            .expect("fetch file delta");
        assert!(
            graph
                .objects
                .values()
                .all(|object| !matches!(object, FetchedObject::SeriesV2(_)))
        );
        let outcome = rebuild_pond(&mut consumer, &remote, &graph)
            .await
            .expect("apply file delta");
        assert!(!outcome.local_cost.full_target_scan);
        assert_eq!(outcome.local_cost.manifest_root_cursor_files_read, 1);
        assert_eq!(outcome.local_cost.manifest_root_rows_read, 0);
        assert_eq!(outcome.local_cost.series_manifests_read, 0);
        assert_eq!(outcome.local_cost.retained_leaf_hashes_scanned, 0);
        assert!(outcome.local_cost.manifest_records_loaded <= 3);
        assert!(outcome.local_cost.manifest_nodes_read <= 8);
    }

    async fn one_leaf_append_cost(prior_leaves: usize) -> LocalPullCost {
        let label = format!("local-cost-series-{prior_leaves}");
        let (_producer_dir, _consumer_dir, mut producer, mut consumer, mut remote) =
            cost_fixture(&label, prior_leaves).await;
        let baseline = remote
            .current_publication("main")
            .await
            .expect("read baseline")
            .expect("baseline state");
        append_cost_series(&mut producer, b'z').await;
        let _ = crate::push_content_to_remote(&producer, &mut remote, "main")
            .await
            .expect("publish suffix");
        let graph = fetch_object_graph_since(&remote, "main", Some(baseline.snapshot_tip))
            .await
            .expect("fetch suffix");
        let series = graph
            .objects
            .values()
            .find_map(|object| match object {
                FetchedObject::SeriesV2(series) => Some(series),
                _ => None,
            })
            .expect("fetched series");
        assert_eq!(series.leaf_start, prior_leaves as u64);
        assert_eq!(series.leaf_hashes.len(), 1);
        rebuild_pond(&mut consumer, &remote, &graph)
            .await
            .expect("apply suffix")
            .local_cost
    }

    #[tokio::test]
    async fn missing_manifest_cursor_recovers_with_one_latest_index_row() {
        let (_producer_dir, _consumer_dir, mut producer, mut consumer, mut remote) =
            cost_fixture("local-cost-cursor-recovery", 100).await;
        let baseline = remote
            .current_publication("main")
            .await
            .expect("read baseline")
            .expect("baseline state");
        let cursor = crate::get_data_path(consumer.pond_path())
            .join("_content/v2/state/manifest-root")
            .join(format!("pond={}", consumer.control_table().pond_id_uuid()));
        std::fs::remove_file(cursor).expect("remove local manifest cursor");

        append_cost_series(&mut producer, b'z').await;
        let _ = crate::push_content_to_remote(&producer, &mut remote, "main")
            .await
            .expect("publish suffix");
        let graph = fetch_object_graph_since(&remote, "main", Some(baseline.snapshot_tip))
            .await
            .expect("fetch suffix");
        let cost = rebuild_pond(&mut consumer, &remote, &graph)
            .await
            .expect("apply suffix")
            .local_cost;
        assert!(!cost.full_target_scan);
        assert_eq!(cost.manifest_root_cursor_files_read, 0);
        assert_eq!(cost.manifest_root_rows_read, 1);
        assert_eq!(cost.retained_leaf_hashes_scanned, 0);
    }

    #[tokio::test]
    async fn one_leaf_append_local_cost_is_fixed_after_1_100_1000_leaves() {
        let one = one_leaf_append_cost(1).await;
        let hundred = one_leaf_append_cost(100).await;
        let thousand = one_leaf_append_cost(1_000).await;
        for cost in [one, hundred, thousand] {
            assert!(!cost.full_target_scan, "{cost:?}");
            assert_eq!(cost.manifest_root_cursor_files_read, 1, "{cost:?}");
            assert_eq!(cost.manifest_root_rows_read, 0, "{cost:?}");
            assert_eq!(cost.series_manifests_read, 1, "{cost:?}");
            assert_eq!(cost.retained_leaf_hashes_scanned, 0, "{cost:?}");
            assert!(cost.manifest_records_loaded <= 3, "{cost:?}");
            assert!(cost.manifest_nodes_read <= 8, "{cost:?}");
        }
        assert_eq!(one, hundred);
        assert_eq!(one, thousand);
    }
}
