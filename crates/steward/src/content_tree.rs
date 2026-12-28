// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Content-tree computation from live rows and incremental commits.
//!
//! This module reads a pond's live filesystem and folds it into a single
//! `root_tree_hash` using the content-addressed object model from
//! [`sync_store::content`].  It is the read-only counterpart to the
//! commit-time fold described in `docs/planning/0081-content-addressing/content-addressed-pond-design.md`
//! Section 5: it proves the object model against real ponds and answers the
//! comparison question (Goal 2) -- two ponds (or two subtrees) are identical
//! iff their tree hashes match -- without persisting anything.
//!
//! Commits with a prior manifest update only changed nodes and their ancestors.
//! The full fold remains an independent way to check both the tree and manifest roots.
//!
//! # How the full fold reads live state
//!
//! Like [`crate::fsck`], it scans the data table once.  A directory's *latest*
//! `OplogEntry` row stores its complete live entry set (Arrow IPC of
//! [`tlogfs::DirectoryEntry`]), so the current tree is reconstructed directly
//! from the latest row per node with no operation replay.  The fold then runs
//! bottom-up from the local pond's root.
//!
//! # `child_hash` by node kind (design Section 9)
//!
//! | Node kind                                   | `child_hash`                          |
//! |---------------------------------------------|---------------------------------------|
//! | physical directory                          | recursive tree hash                   |
//! | physical file / table (single version)      | the version blob hash (`blake3`)      |
//! | physical series (multi-version)             | logical series manifest hash          |
//! | symlink                                     | `blake3(target bytes)`                |
//! | dynamic dir / file / `table:dynamic`        | [`recipe_hash`] (factory + config)    |
//!
//! Dynamic nodes hash their stored definition (factory type plus config), not
//! their computed output, and their generated children are not folded in.

mod commit_log;
mod incremental;
mod series;

pub(crate) use commit_log::{
    LogUpdate, build_commit_spine, index_root_pointer_bytes, log_tip_commit_hash, materialize_tlog,
    read_log_leaves, read_log_spines,
};
use datafusion::execution::context::SessionContext;
pub(crate) use incremental::incremental_spine_inputs_v2;
pub(crate) use series::{
    SeriesInlineContentSpool, SeriesPackMaterial, SeriesVersionData, build_initial_pack_index,
    build_series_manifest, canonical_leaf_attributes, read_series_live_metadata_ordered,
    spool_series_inline_content,
};
use series::{repeated_live_version, series_row};
use std::collections::{BTreeMap, BTreeSet, HashMap};

use sync_store::content::{
    ContentObjectKind, ManifestChange, ManifestEntry, ManifestRecord, ManifestRecordChild,
    ObjectDescriptor, ObjectHash, PackDescriptor, TreeEntry, VersionMeta, build_manifest_map,
    encode_manifest_root, encode_recipe, encode_tree, recipe_hash,
};
use tinyfs::{EntryType, ROOT_UUID};
use tlogfs::schema::{CollapseRange, OplogEntry, decode_directory_entries, live_series_versions};

use crate::{Ship, StewardError};

/// Result of a [`compute_content_tree`] run.
#[derive(Debug, Clone)]
pub struct ContentTreeReport {
    /// The content hash of the local pond's root directory tree.  Equal roots
    /// mean identical content across the whole pond -- identical bytes *and*
    /// the node metadata the directory entries commit to, since a version's
    /// metadata is data about that version.  A replica has an equal root; two
    /// ponds written independently from the same bytes do not, because their
    /// versions were created at different times.
    pub root_tree_hash: ObjectHash,
    /// Number of distinct nodes folded into the root.
    pub nodes_hashed: usize,
}

/// The materialized content objects reachable from a pond's root tree.
///
/// Produced by [`materialize_content_objects`].  Per Decision D7 the objects
/// split by where their bytes live: small objects (trees, series manifests,
/// symlinks, recipes, and small blobs) carry their bytes inline and become
/// `objects` rows in a push; large blobs carry only their hash and transfer
/// via the external `_large_files` path.  Both are keyed by the same BLAKE3
/// hash, so reachability and dedup are uniform.
///
/// The node manifest (Section 4.5) is also included inline, since the commit
/// references it by hash and a consumer must fetch it to adopt the source's
/// node_ids.  Commit objects are NOT included here -- they are produced by the
/// commit path and added by the push layer on top of this closure.
#[derive(Debug, Clone, Default)]
pub struct MaterializedObjects {
    /// Objects whose bytes are carried inline, keyed by content hash.  These are
    /// pure content (trees, series, symlinks, recipes, small blobs) and so
    /// dedup across ponds; identity-bearing objects are kept out (see
    /// `manifest`).
    pub inline: BTreeMap<ObjectHash, MaterializedInlineObject>,
    /// Large-blob hashes whose bytes transfer via the external path.
    pub external_blobs: BTreeSet<ObjectHash>,
    /// The node manifest object: its hash and bytes (Section 4.5).  Kept
    /// separate from `inline` because it carries the source's node_ids, so it
    /// is pond-specific and must not be counted as shareable content -- two
    /// ponds with identical content still have different manifests.  `None`
    /// only on a default-constructed value; a real fold always produces one.
    pub manifest: Option<(ObjectHash, Vec<u8>)>,
    /// Persistent identity-map root for this snapshot.
    pub manifest_root: Option<ObjectHash>,
    /// Complete identity records, populated only by explicit full
    /// materialization (initial publication, capsule build, or diagnostics).
    pub manifest_records: Vec<ManifestRecord>,
    /// Everything an explicit full materialization needs to mint one
    /// whole-range root pack per `watertown.series.v3` series, without
    /// re-walking the pond. Not itself a
    /// pushed object (a `PackIndex` is derived storage metadata excluded
    /// from the content tree), so it is not counted by [`Self::len`]/
    /// [`Self::is_empty`].
    pub(crate) series_material: Vec<SeriesPackMaterial>,
}

/// One inline content object with its kind carried from the typed fold site.
///
/// Payload bytes are never inspected to infer this value: arbitrary raw files
/// may legitimately begin with any Watertown wire-format magic prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedInlineObject {
    pub kinds: BTreeSet<ContentObjectKind>,
    pub bytes: Vec<u8>,
}

impl std::ops::Deref for MaterializedInlineObject {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.bytes
    }
}

impl MaterializedObjects {
    /// Record an inline object (idempotent: re-recording a hash is a no-op).
    fn put_inline(
        &mut self,
        kind: ContentObjectKind,
        hash: ObjectHash,
        bytes: Vec<u8>,
    ) -> Result<(), StewardError> {
        match self.inline.entry(hash) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                let _ = entry.insert(MaterializedInlineObject {
                    kinds: BTreeSet::from([kind]),
                    bytes,
                });
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if entry.get().bytes != bytes {
                    return Err(StewardError::Content(format!(
                        "content hash {hash} was materialized with conflicting bytes"
                    )));
                }
                let _ = entry.get_mut().kinds.insert(kind);
            }
        }
        Ok(())
    }

    /// Record a large blob to transfer externally by hash.
    fn put_external(&mut self, hash: ObjectHash) {
        let _ = self.external_blobs.insert(hash);
    }

    /// Total number of distinct objects (inline, external, and the manifest).
    #[must_use]
    pub fn len(&self) -> usize {
        self.inline.len() + self.external_blobs.len() + usize::from(self.manifest_root.is_some())
    }

    /// True when no objects were materialized.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inline.is_empty() && self.external_blobs.is_empty() && self.manifest_root.is_none()
    }
}

/// One child entry of a directory, captured during the fold so that a later
/// comparison can descend by `child_hash` without re-reading the data table.
#[derive(Debug, Clone)]
pub(crate) struct ChildRef {
    /// The entry name within its parent directory.
    pub name: String,
    /// The entry kind (drives how the child contributes its `child_hash`).
    pub entry_type: EntryType,
    /// The content hash this child contributes to its parent's tree hash.
    pub child_hash: ObjectHash,
    /// The child node's own `node_id`, captured so the node manifest can record
    /// identity alongside the content tree (Section 4.5).
    pub child_node_id: String,
    /// The child directory's node key, present only when the child is a
    /// physical directory (the only kind a diff can descend into).
    pub child_dir_key: Option<NodeKey>,
    /// Node metadata for the child's live versions, oldest first: one entry for
    /// a single-version node, one per version for a series, none for a
    /// directory (whose state is its subtree).
    pub versions: Vec<VersionMeta>,
}

/// An in-memory index of a pond's content tree: the root hash plus, for every
/// physical directory node, its sorted child entries with their child hashes.
///
/// Built once per pond by [`build_content_tree_for_table`]; consumed by the
/// content-tree comparison in [`crate::content_diff`], which walks two indices
/// top-down and prunes any subtree whose `child_hash` already matches.
pub(crate) struct ContentTreeIndex {
    /// The local pond's root directory tree hash.
    pub root_tree_hash: ObjectHash,
    /// The node key of the local pond's root directory.
    pub root_key: NodeKey,
    /// Per physical-directory child lists, in name order.
    pub dirs: HashMap<NodeKey, Vec<ChildRef>>,
    /// Per series node, ordered physical blob hashes retained for full-fold
    /// diagnostics and synthetic collapse-ordering tests.
    #[cfg_attr(not(test), allow(dead_code))]
    pub series_versions: HashMap<NodeKey, Vec<ObjectHash>>,
    /// Per series node, its ordered *logical leaf* hashes (ascending
    /// version, skipping leafless metadata-only rows) --
    /// `docs/planning/0097-logical-series/logical-series-identity-design.md` v2 identity, distinct from
    /// `series_versions`' physical blob identity above. Full clone/rebuild and
    /// explicit diagnostics may compare this complete list. Ordinary
    /// incremental pulls instead compare the prior persisted
    /// [`sync_store::content::SeriesManifest`] frontier/count with the fetched
    /// suffix base and never build this retained-leaf list.
    pub series_leaf_hashes: HashMap<NodeKey, Vec<ObjectHash>>,
    /// Number of distinct nodes folded into the root.
    pub nodes_hashed: usize,
}

/// Composite identity of a node within the data table: `(pond_id, node_id)`.
///
/// Keying by both keeps cross-pond imports correct, because every pond's root
/// shares the same well-known `node_id` and would otherwise collide.
pub(crate) type NodeKey = (String, String);

/// The latest-version facts about one node needed to hash it.
struct NodeFacts {
    /// Directory entry bytes (for directories) or the node's content (for
    /// inline files, symlink targets, and dynamic config).  `None` when the
    /// content is externalized (large file) or empty.
    content: Option<Vec<u8>>,
    /// The recorded `blake3` of this version, if any.
    blake3: Option<String>,
    /// The factory type for a dynamic node (`None` for physical nodes).  Folded
    /// into the recipe hash so the content commits to the factory, not just its
    /// config (Decision D4).
    factory: Option<String>,
    /// The node metadata of this node's latest version, carried on the parent
    /// directory's entry so a replica can restore it.
    meta: VersionMeta,
}

/// Compute the local pond's `root_tree_hash` from its live filesystem state.
///
/// Reads the data table once, reconstructs the current tree, and folds it
/// bottom-up.  Pure and side-effect free.
///
/// # Errors
///
/// Returns an error if the data table cannot be read, if the local pond has no
/// root directory row, if a referenced child node is missing, or if directory
/// content cannot be decoded.
pub async fn compute_content_tree(ship: &Ship) -> Result<ContentTreeReport, StewardError> {
    let local_pond_id = ship.data_persistence().pond_id().to_string();
    let table = ship.data_persistence().table().clone();
    compute_content_tree_for_table(table, &local_pond_id).await
}

/// Compute a pond's `root_tree_hash` directly from a `DeltaTable` handle.
///
/// This is the table-level entry point used by the commit path, where no
/// active transaction is held: it opens a fresh `SessionContext`, reads the
/// data table once, reconstructs the current tree, and folds it bottom-up.
/// Pure and side-effect free.
///
/// # Errors
///
/// Returns an error if the data table cannot be read, if the named pond has no
/// root directory row, if a referenced child node is missing, or if directory
/// content cannot be decoded.
pub async fn compute_content_tree_for_table(
    table: deltalake::DeltaTable,
    local_pond_id: &str,
) -> Result<ContentTreeReport, StewardError> {
    let index = build_content_tree_for_table(table, local_pond_id).await?;
    Ok(ContentTreeReport {
        root_tree_hash: index.root_tree_hash,
        nodes_hashed: index.nodes_hashed,
    })
}

/// Build the full content-tree index for a pond from a `DeltaTable` handle.
///
/// Reads the data table once, reconstructs the current tree, and folds it
/// bottom-up while capturing every physical directory's child list (so a later
/// comparison can descend by `child_hash`).  Pure and side-effect free.
///
/// # Errors
///
/// Returns an error if the data table cannot be read, if the named pond has no
/// root directory row, if a referenced child node is missing, or if directory
/// content cannot be decoded.
pub(crate) async fn build_content_tree_for_table(
    table: deltalake::DeltaTable,
    local_pond_id: &str,
) -> Result<ContentTreeIndex, StewardError> {
    // Hash/index paths never need blob bytes: file rows fold in via `blake3`,
    // and the only content the fold decodes (directories, symlinks, dynamic
    // node configs) has no `blake3`, so the narrow scan fetches exactly it.
    let rows = scan_live_rows(table, false).await?;
    fold_rows(rows, local_pond_id, None)
}

/// Build the node manifest for a pond's content tree from an already-built
/// index: one [`ManifestEntry`] per node, recording the source's `node_id`
/// alongside its parent, name, type, and content address (Section 4.5).
///
/// Every non-root node appears exactly once as a child of its parent directory;
/// the root has no parent, so it is added explicitly with an empty parent and
/// name.  The manifest is the one place node identity is recorded, so a
/// consumer can adopt these ids and mirror the source row-for-row (Decision
/// D8).
pub(crate) fn node_manifest_entries(index: &ContentTreeIndex) -> Vec<ManifestEntry> {
    let local_pond = &index.root_key.0;
    let mut entries = Vec::with_capacity(index.nodes_hashed.max(1));
    entries.push(ManifestEntry::bare(
        index.root_key.1.clone(),
        String::new(),
        String::new(),
        EntryType::DirectoryPhysical,
        index.root_tree_hash,
    ));
    for (dir_key, children) in &index.dirs {
        if &dir_key.0 != local_pond {
            continue;
        }
        let parent_node_id = &dir_key.1;
        for child in children {
            entries.push(ManifestEntry::new(
                child.child_node_id.clone(),
                parent_node_id.clone(),
                child.name.clone(),
                child.entry_type,
                child.child_hash,
                child.versions.clone(),
            ));
        }
    }
    entries
}

/// Build the persistent manifest-map records for an already-folded snapshot.
pub(crate) fn node_manifest_records(
    index: &ContentTreeIndex,
) -> Result<Vec<ManifestRecord>, StewardError> {
    let mut entries = node_manifest_entries(index)
        .into_iter()
        .map(|entry| (entry.node_id.clone(), entry))
        .collect::<HashMap<_, _>>();
    let mut records = Vec::with_capacity(entries.len());
    let local_pond = &index.root_key.0;
    for (node_id, entry) in entries.drain() {
        let children = if entry.entry_type == EntryType::DirectoryPhysical {
            index
                .dirs
                .get(&(local_pond.clone(), node_id.clone()))
                .into_iter()
                .flatten()
                .map(|child| {
                    ManifestRecordChild::new(
                        child.child_node_id.clone(),
                        child.name.clone(),
                        child.entry_type,
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        records.push(ManifestRecord::new(entry, children).map_err(StewardError::Content)?);
    }
    records.sort_by(|left, right| left.node_id().as_bytes().cmp(right.node_id().as_bytes()));
    Ok(records)
}

/// Both roots, their manifest-index pointer, and the publication delta for the reserved-node write.
pub(crate) struct SpineInputs {
    pub index_bytes: Vec<u8>,
    pub root_tree_hash: ObjectHash,
    pub manifest_root: ObjectHash,
    pub manifest_changes: Vec<ManifestChange>,
    pub introduced_objects: Vec<ObjectDescriptor>,
    pub introduced_packs: Vec<PackDescriptor>,
    pub object_bytes: BTreeMap<ObjectHash, Vec<u8>>,
    pub pack_bytes: BTreeMap<ObjectHash, Vec<u8>>,
}

/// Canonical full-fold view of one pond partition for explicit diagnostics and
/// optional incremental-fold cross-checking.
pub(crate) struct FoldedContentState {
    pub manifest_records: Vec<ManifestRecord>,
    pub root_tree_hash: ObjectHash,
}

pub(crate) async fn in_txn_content_state(
    committed_table: deltalake::DeltaTable,
    uncommitted: Vec<OplogEntry>,
    pond_id: &str,
) -> Result<FoldedContentState, StewardError> {
    let mut rows = scan_live_rows(committed_table, false).await?;
    rows.extend(uncommitted);
    rows.sort_by(|a, b| {
        a.pond_id
            .cmp(&b.pond_id)
            .then_with(|| a.node_id.to_string().cmp(&b.node_id.to_string()))
            .then_with(|| a.version.cmp(&b.version))
    });
    let index = fold_rows(rows, pond_id, None)?;
    let manifest_records = node_manifest_records(&index)?;
    Ok(FoldedContentState {
        manifest_records,
        root_tree_hash: index.root_tree_hash,
    })
}

pub(crate) async fn in_txn_spine_inputs(
    committed_table: deltalake::DeltaTable,
    uncommitted: Vec<OplogEntry>,
    local_pond_id: &str,
) -> Result<SpineInputs, StewardError> {
    let mut rows = scan_live_rows(committed_table, true).await?;
    rows.extend(uncommitted);
    rows.sort_by(|a, b| {
        a.pond_id
            .cmp(&b.pond_id)
            .then_with(|| a.node_id.to_string().cmp(&b.node_id.to_string()))
            .then_with(|| a.version.cmp(&b.version))
    });
    let mut materialized = MaterializedObjects::default();
    let index = fold_rows(rows, local_pond_id, Some(&mut materialized))?;
    let records = node_manifest_records(&index)?;
    let (manifest_root, manifest_objects) =
        build_manifest_map(&records).map_err(StewardError::Content)?;
    let manifest_changes = records
        .into_iter()
        .map(|record| ManifestChange::new(None, Some(record)).map_err(StewardError::Content))
        .collect::<Result<Vec<_>, _>>()?;
    let mut introduced_objects = materialized
        .inline
        .iter()
        .flat_map(|(hash, object)| {
            object
                .kinds
                .iter()
                .copied()
                .map(|kind| ObjectDescriptor::new(*hash, kind))
        })
        .collect::<Vec<_>>();
    let mut object_bytes = materialized
        .inline
        .into_iter()
        .map(|(hash, object)| (hash, object.bytes))
        .collect::<BTreeMap<_, _>>();
    introduced_objects.extend(
        materialized
            .external_blobs
            .iter()
            .copied()
            .map(|hash| ObjectDescriptor::new(hash, ContentObjectKind::RawBlob)),
    );
    for (hash, bytes) in manifest_objects {
        let _ = object_bytes.insert(hash, bytes);
        introduced_objects.push(ObjectDescriptor::new(hash, ContentObjectKind::ManifestNode));
    }
    let mut pack_bytes = BTreeMap::new();
    let mut introduced_packs = Vec::new();
    for material in &materialized.series_material {
        if let Some(pack) = build_initial_pack_index(material)? {
            let bytes = pack.encode();
            let pack_hash = ObjectHash::of_bytes(&bytes);
            let _ = pack_bytes.insert(pack_hash, bytes);
            introduced_packs.push(PackDescriptor::new(material.series_hash, pack_hash));
        }
    }
    introduced_objects.sort_unstable();
    introduced_objects.dedup();
    introduced_packs.sort_unstable();
    introduced_packs.dedup();
    Ok(SpineInputs {
        index_bytes: encode_manifest_root(manifest_root),
        root_tree_hash: index.root_tree_hash,
        manifest_root,
        manifest_changes,
        introduced_objects,
        introduced_packs,
        object_bytes,
        pack_bytes,
    })
}

/// Whether the expensive full-fold verification oracle runs on every
/// content-changing commit.
///
/// The oracle recomputes both commit roots with a full `O(n)`
/// [`in_txn_content_state`] fold and asserts they match the `O(change)`
/// [`incremental_spine_inputs_v2`] result (step 4b). It is an explicit diagnostic,
/// enabled in any build only by `POND_VERIFY_FOLD` (any value other than empty,
/// `0`, or `false`). Ordinary debug/test execution must retain production's
/// bounded local-cost shape rather than hiding a full fold behind build mode.
/// The environment is read once and cached for the process lifetime.
pub(crate) fn fold_verification_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("POND_VERIFY_FOLD")
            .ok()
            .map(|v| {
                let v = v.trim();
                !v.is_empty() && v != "0" && !v.eq_ignore_ascii_case("false")
            })
            .unwrap_or(false);
        if enabled {
            log::warn!(
                "POND_VERIFY_FOLD is set: every write transaction recomputes both \
                 commit roots with a full O(n) fold to cross-check the incremental \
                 O(change) result. This adds per-commit overhead; unset it to disable."
            );
        }
        enabled
    })
}

/// Build a target pond's complete current node state for a full clone/rebuild
/// or explicit diagnostic: a map from `node_id` to its [`ManifestEntry`] and a
/// map from each series `node_id` to every ordered v2 logical leaf hash.
///
/// Ordinary incremental native-v2 pulls must not call this O(history) helper;
/// they point-load changed records and prior series manifests from the
/// persistent local manifest map.
///
/// The maps are keyed by `node_id` alone (not the full `NodeKey`) because an
/// incremental pull operates within a single mirror pond; the diff against the
/// fetched source manifest is `node_id`-keyed (Decision D8).
///
/// # Errors
///
/// Returns an error if the data table cannot be read or folded.
pub(crate) async fn build_target_state(
    ship: &Ship,
) -> Result<
    (
        HashMap<String, ManifestEntry>,
        HashMap<String, Vec<ObjectHash>>,
    ),
    StewardError,
> {
    let local_pond_id = ship.data_persistence().pond_id().to_string();
    build_target_state_for_pond(ship, &local_pond_id).await
}

/// Build the complete target state for a named foreign pond during a full
/// import/rebuild. Returns empty maps when the foreign pond has no root row yet.
/// Incremental graft pulls use the foreign pond's reserved manifest root and
/// do not call this helper.
///
/// # Errors
///
/// Returns an error if the data table cannot be read or folded for a non-empty
/// foreign pond.
pub(crate) async fn build_target_state_for_pond(
    ship: &Ship,
    pond_id: &str,
) -> Result<
    (
        HashMap<String, ManifestEntry>,
        HashMap<String, Vec<ObjectHash>>,
    ),
    StewardError,
> {
    let table = ship.data_persistence().table().clone();
    let index = match build_content_tree_for_table(table, pond_id).await {
        Ok(index) => index,
        // A foreign pond with no root row yet: first import, empty target.
        Err(StewardError::DeltaLake(msg)) if msg.contains("no root directory row") => {
            return Ok((HashMap::new(), HashMap::new()));
        }
        Err(e) => return Err(e),
    };
    let by_id = node_manifest_entries(&index)
        .into_iter()
        .map(|e| (e.node_id.clone(), e))
        .collect();
    let series_leaves = index
        .series_leaf_hashes
        .into_iter()
        .filter(|((pond, _node_id), _leaves)| pond == pond_id)
        .map(|((_pond, node_id), leaves)| (node_id, leaves))
        .collect();
    Ok((by_id, series_leaves))
}

/// Materialize the content objects reachable from a pond's root tree.
///
/// Reads the data table once and folds it exactly like the hash path, but also
/// captures each object's bytes: encoded tree objects, series manifests, and
/// small blob/symlink/recipe bytes inline, with large blobs recorded by hash
/// for external transfer (Decision D7).  Commit objects are added separately by
/// the push layer.  Pure and side-effect free.
///
/// # Errors
///
/// Returns an error if the data table cannot be read, if the named pond has no
/// root directory row, if a referenced child node is missing, or if directory
/// content cannot be decoded.
pub async fn materialize_content_objects(ship: &Ship) -> Result<MaterializedObjects, StewardError> {
    let local_pond_id = ship.data_persistence().pond_id().to_string();
    let table = ship.data_persistence().table().clone();
    let mut materialized = MaterializedObjects::default();
    // Materialization must read every blob so it can be transferred, so this
    // is the one caller that scans with content (`want_content = true`).
    let rows = scan_live_rows(table, true).await?;
    let index = fold_rows(rows, &local_pond_id, Some(&mut materialized))?;
    let records = node_manifest_records(&index)?;
    let (manifest_root, nodes) = build_manifest_map(&records).map_err(StewardError::Content)?;
    for (hash, bytes) in nodes {
        materialized.put_inline(ContentObjectKind::ManifestNode, hash, bytes)?;
    }
    materialized.manifest_root = Some(manifest_root);
    materialized.manifest_records = records;
    Ok(materialized)
}

/// Scan a pond's live rows once for the content fold (and, in the per-commit
/// path, the partition checksums computed from the same rows).
///
/// When `want_content` is false -- the per-commit hot path and every read-side
/// fold -- inline file `content` and `bao_outboard` bytes are NOT read from
/// parquet.  A file row already carries a `blake3` that stands in for its
/// content, and the only rows whose small `content` the fold decodes
/// (directories, symlinks, and dynamic-node configs) carry no `blake3`; those
/// are fetched by a second query filtered to `blake3 IS NULL`.  This keeps a
/// commit's read volume proportional to structural metadata, not to the inline
/// blob bytes of the whole pond (design "Incremental Content Tree", Tier 0).
///
/// When `want_content` is true -- materialization for push -- every row's
/// content is read so blobs can be transferred.
///
/// # Errors
///
/// Returns an error if the data table cannot be registered, queried, or
/// deserialized.
async fn scan_live_rows(
    table: deltalake::DeltaTable,
    want_content: bool,
) -> Result<Vec<OplogEntry>, StewardError> {
    let ctx = utilities::query_session::pond_session()?;
    let provider = table
        .table_provider()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let _previous = ctx
        .register_table("content_live", provider)
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    scan_live_rows_ctx(&ctx, want_content).await
}

/// Column list matching [`OplogEntry`]'s Arrow schema field order, but with the
/// two large byte columns replaced by typed NULL literals so the parquet reader
/// never materializes them while the batch still deserializes into a full
/// [`OplogEntry`] (with `content`/`bao_outboard` left `None`).
const NARROW_META_SQL: &str = "SELECT part_id, node_id, file_type, timestamp, version, \
     arrow_cast(NULL, 'Binary') AS content, blake3, size, min_event_time, max_event_time, \
     extended_attributes, factory, format, txn_seq, pond_id, \
     arrow_cast(NULL, 'Binary') AS bao_outboard, collapsed_through, collapsed_from, \
     logical_leaf_hash, logical_count, series_schema_fingerprint \
     FROM content_live ORDER BY pond_id, part_id, node_id, version";

/// Content of exactly the structural rows the fold decodes -- those without a
/// `blake3` (directories, symlinks, dynamic nodes).
const NARROW_CONTENT_SQL: &str =
    "SELECT pond_id, node_id, version, content FROM content_live WHERE blake3 IS NULL";

/// Just the structural `content` of a `blake3 IS NULL` row, keyed for splicing
/// back into its metadata row.
#[derive(serde::Deserialize)]
struct StructuralContent {
    pond_id: String,
    node_id: String,
    version: i64,
    content: Option<Vec<u8>>,
}

/// [`scan_live_rows`] against a session with `content_live` already registered
/// (split out so it can be exercised over an in-memory table in tests).
async fn scan_live_rows_ctx(
    ctx: &SessionContext,
    want_content: bool,
) -> Result<Vec<OplogEntry>, StewardError> {
    let sql = if want_content {
        "SELECT * FROM content_live ORDER BY pond_id, part_id, node_id, version"
    } else {
        NARROW_META_SQL
    };
    let batches = ctx
        .sql(sql)
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?
        .collect()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let mut rows: Vec<OplogEntry> = Vec::new();
    for batch in &batches {
        let parsed: Vec<OplogEntry> = serde_arrow::from_record_batch(batch)
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        rows.extend(parsed);
    }

    if want_content {
        return Ok(rows);
    }

    // Splice the small content of structural (blake3-free) rows back in.
    let content_batches = ctx
        .sql(NARROW_CONTENT_SQL)
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?
        .collect()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let mut by_key: HashMap<(String, String, i64), Vec<u8>> = HashMap::new();
    for batch in &content_batches {
        let parsed: Vec<StructuralContent> = serde_arrow::from_record_batch(batch)
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        for c in parsed {
            if let Some(bytes) = c.content {
                let _ = by_key.insert((c.pond_id, c.node_id, c.version), bytes);
            }
        }
    }
    for row in &mut rows {
        if row.blake3.is_none() {
            let key = (row.pond_id.clone(), row.node_id.to_string(), row.version);
            if let Some(bytes) = by_key.remove(&key) {
                row.content = Some(bytes);
            }
        }
    }
    Ok(rows)
}

/// Fold already-scanned live rows into a [`ContentTreeIndex`].
///
/// When `sink` is `Some`, every folded object's bytes are recorded into it
/// (split inline vs external per Decision D7); when `None`, only hashes are
/// computed.  Either way the returned [`ContentTreeIndex`] is identical, so the
/// child-hash rules live in exactly one implementation.  The rows must arrive
/// in ascending `version` order per node (the scan's `ORDER BY`), so later rows
/// overwrite earlier ones for the latest-version snapshot.
fn fold_rows(
    rows: Vec<OplogEntry>,
    local_pond_id: &str,
    sink: Option<&mut MaterializedObjects>,
) -> Result<ContentTreeIndex, StewardError> {
    // Latest-version facts per node, and per-version blobs for series.
    let mut latest: HashMap<NodeKey, NodeFacts> = HashMap::new();
    let mut series_versions: HashMap<NodeKey, BTreeMap<i64, SeriesVersionData>> = HashMap::new();
    let mut series_repeated: HashMap<NodeKey, BTreeSet<i64>> = HashMap::new();
    // Collapse range of every series row.  A compaction leaves the superseded
    // per-version rows in the table beside a merged row covering them; the
    // superseded versions are pruned after the scan.
    let mut series_ranges: HashMap<NodeKey, Vec<(i64, CollapseRange)>> = HashMap::new();

    for row in rows {
        let key = (row.pond_id.clone(), row.node_id.to_string());

        if matches!(
            row.file_type,
            EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
        ) {
            let node_desc = format!("{}/{}", key.0, key.1);
            let data = series_row(&row, &node_desc)?;
            if series_versions
                .entry(key.clone())
                .or_default()
                .insert(row.version, data)
                .is_some()
            {
                let _ = series_repeated
                    .entry(key.clone())
                    .or_default()
                    .insert(row.version);
            }
            series_ranges
                .entry(key.clone())
                .or_default()
                .push((row.version, CollapseRange::of(&row)));
        }

        let _ = latest.insert(
            key,
            NodeFacts {
                meta: row_version_meta(&row)?,
                content: row.content,
                blake3: row.blake3,
                factory: row.factory,
            },
        );
    }

    // Drop versions superseded by a compaction.  The live series read path keeps
    // exactly the rows no *other* row's collapse range contains (see
    // tlogfs::schema::live_series_entries, used by
    // OpLogPersistence::async_file_reader_series); the content fold must match it
    // exactly.  Folding in phantom superseded blobs makes a pulled mirror
    // reconstruct duplicated data whose fold still equals the source's; dropping
    // a live row is worse, because the mirror then never learns it needs that
    // blob yet both sides still agree the trees match.
    //
    // The result is a *sequence in byte order*, not a version-keyed map: a
    // merged run carries a fresh highest version while standing for content in
    // the middle of the stream, so iterating by version would order the runs
    // after the loose tail. That ordering is not cosmetic -- a destination
    // reconstructs a pulled series by writing these blobs in order, and
    // plan_series_versions compares them as a prefix to find the suffix it must
    // append.
    let mut series_live: HashMap<NodeKey, Vec<SeriesVersionData>> = HashMap::new();
    for (key, versions) in &mut series_versions {
        let ordered = match series_ranges.get(key) {
            Some(ranges) => live_series_versions(ranges),
            None => versions.keys().copied().collect(),
        };
        if let Some(version) = series_repeated
            .get(key)
            .and_then(|repeated| ordered.iter().find(|v| repeated.contains(v)))
        {
            return Err(repeated_live_version(
                &format!("{}/{}", key.0, key.1),
                *version,
            ));
        }
        let items: Vec<SeriesVersionData> = ordered
            .into_iter()
            .filter_map(|version| versions.remove(&version))
            .collect();
        let _ = series_live.insert(key.clone(), items);
    }
    let series_versions = series_live;

    let root_key = (local_pond_id.to_string(), ROOT_UUID.to_string());
    if !latest.contains_key(&root_key) {
        return Err(StewardError::DeltaLake(
            "local pond has no root directory row".to_string(),
        ));
    }

    let mut memo: HashMap<NodeKey, ObjectHash> = HashMap::new();
    let mut in_progress: Vec<NodeKey> = Vec::new();
    let mut dirs: HashMap<NodeKey, Vec<ChildRef>> = HashMap::new();
    let root_tree_hash = hash_directory(
        &root_key,
        &latest,
        &series_versions,
        &mut memo,
        &mut in_progress,
        &mut dirs,
        sink,
    )?;

    let series_leaf_hashes = series_versions
        .iter()
        .map(|(key, versions)| {
            (
                key.clone(),
                versions
                    .iter()
                    .filter_map(|v| v.logical_leaf_hash)
                    .collect(),
            )
        })
        .collect();
    let series_version_hashes = series_versions
        .into_iter()
        .map(|(key, versions)| (key, versions.iter().map(|v| v.blob_hash).collect()))
        .collect();

    Ok(ContentTreeIndex {
        root_tree_hash,
        root_key,
        dirs,
        series_versions: series_version_hashes,
        series_leaf_hashes,
        nodes_hashed: memo.len(),
    })
}

/// Older rows without a recorded hash use their inline content.
fn row_blob_hash(
    blake3: Option<&str>,
    content: Option<&[u8]>,
    node_desc: &str,
) -> Result<ObjectHash, StewardError> {
    Ok(parse_optional_object_hash(blake3, "blake3", node_desc)?
        .unwrap_or_else(|| ObjectHash::of_bytes(content.unwrap_or_default())))
}

fn row_version_meta(row: &OplogEntry) -> Result<VersionMeta, StewardError> {
    version_meta(
        row.node_id,
        row.version,
        row.timestamp,
        row.min_event_time,
        row.max_event_time,
        row.extended_attributes.as_ref(),
    )
}

/// Extract the node metadata a replica cannot recompute from content bytes.
fn version_meta(
    file: impl std::fmt::Display,
    version: i64,
    timestamp: i64,
    min_event_time: Option<i64>,
    max_event_time: Option<i64>,
    extended_attributes: Option<&String>,
) -> Result<VersionMeta, StewardError> {
    Ok(VersionMeta {
        timestamp: Some(timestamp),
        min_event_time,
        max_event_time,
        extended_attributes: extended_attributes
            .map(|raw| tinyfs::version_metadata::decode_attributes(file, version, raw))
            .transpose()?
            .map(|attrs| attrs.as_tree_json().to_owned()),
    })
}

/// Parse a persisted hex `ObjectHash` column, erroring loudly on malformed
/// hex rather than silently treating it as absent.
///
/// `logical_leaf_hash` and `series_schema_fingerprint` are written by exactly
/// one code path (`tlogfs::series_identity::stamp_logical_leaf`) that always
/// produces valid hex, so a decode failure here means the persisted row is
/// corrupt -- a `None` fallback would silently drop a leaf from the series
/// identity, which is exactly the class of bug
/// `docs/planning/0097-logical-series/logical-series-identity-design.md` requires being loud about.
fn parse_optional_object_hash(
    hex: Option<&str>,
    field: &str,
    node_desc: &str,
) -> Result<Option<ObjectHash>, StewardError> {
    hex.map(|s| {
        ObjectHash::from_hex(s).map_err(|e| {
            StewardError::DeltaLake(format!("node {node_desc}: invalid {field} hex {s:?}: {e}"))
        })
    })
    .transpose()
}

/// Both folds omit foreign mounts and reserved nodes: neither belongs to the pond's content tree.
fn local_children(bytes: &[u8], pond_id: &str) -> Result<Vec<ManifestRecordChild>, StewardError> {
    let entries = decode_directory_entries(bytes)
        .map_err(|error| StewardError::DeltaLake(error.to_string()))?;
    Ok(entries
        .into_iter()
        .filter_map(|entry| {
            if entry.pond_id.as_deref().is_some_and(|id| id != pond_id) {
                return None;
            }
            let id = entry.child_node_id.to_string();
            if id == tinyfs::INDEX_NODE_UUID || id == tinyfs::LOG_NODE_UUID {
                return None;
            }
            Some(ManifestRecordChild::new(id, entry.name, entry.entry_type))
        })
        .collect())
}

/// Fold one directory (by key) into its recursive content hash, recording its
/// child list into `dirs` for later comparison.  When `sink` is `Some`, the
/// encoded tree object bytes (and, via `hash_child`, descendant object bytes)
/// are recorded for materialization.
#[allow(clippy::too_many_arguments)]
fn hash_directory(
    key: &NodeKey,
    latest: &HashMap<NodeKey, NodeFacts>,
    series_versions: &HashMap<NodeKey, Vec<SeriesVersionData>>,
    memo: &mut HashMap<NodeKey, ObjectHash>,
    in_progress: &mut Vec<NodeKey>,
    dirs: &mut HashMap<NodeKey, Vec<ChildRef>>,
    mut sink: Option<&mut MaterializedObjects>,
) -> Result<ObjectHash, StewardError> {
    if let Some(h) = memo.get(key) {
        return Ok(*h);
    }
    if in_progress.contains(key) {
        return Err(StewardError::DeltaLake(format!(
            "directory cycle detected at node {}/{}",
            key.0, key.1
        )));
    }

    let facts = latest.get(key).ok_or_else(|| {
        StewardError::DeltaLake(format!("missing directory node {}/{}", key.0, key.1))
    })?;
    let entries = local_children(facts.content.as_deref().unwrap_or_default(), &key.0)?;

    in_progress.push(key.clone());

    let mut tree_entries: Vec<TreeEntry> = Vec::with_capacity(entries.len());
    let mut children: Vec<ChildRef> = Vec::with_capacity(entries.len());
    for entry in entries {
        let child_key = (key.0.clone(), entry.node_id);
        let (child_hash, versions) = hash_child(
            &child_key,
            entry.entry_type,
            latest,
            series_versions,
            memo,
            in_progress,
            dirs,
            sink.as_deref_mut(),
        )?;
        let child_node_id = child_key.1.clone();
        let child_dir_key = if entry.entry_type == EntryType::DirectoryPhysical {
            Some(child_key)
        } else {
            None
        };
        children.push(ChildRef {
            name: entry.name.clone(),
            entry_type: entry.entry_type,
            child_hash,
            child_node_id,
            child_dir_key,
            versions: versions.clone(),
        });
        tree_entries.push(TreeEntry::new(
            entry.name,
            entry.entry_type,
            child_hash,
            versions,
        ));
    }

    let _ = in_progress.pop();

    let encoded = encode_tree(&tree_entries).map_err(StewardError::DeltaLake)?;
    let hash = ObjectHash::of_bytes(&encoded);
    if let Some(sink) = sink {
        sink.put_inline(ContentObjectKind::Tree, hash, encoded)?;
    }
    let _ = memo.insert(key.clone(), hash);
    let _ = dirs.insert(key.clone(), children);
    Ok(hash)
}

/// Compute the `child_hash` an entry of the given kind contributes to its
/// parent, dispatching on the entry type per design Section 9.  When `sink` is
/// `Some`, the child's object bytes are recorded for materialization.
#[allow(clippy::too_many_arguments)]
fn hash_child(
    key: &NodeKey,
    entry_type: EntryType,
    latest: &HashMap<NodeKey, NodeFacts>,
    series_versions: &HashMap<NodeKey, Vec<SeriesVersionData>>,
    memo: &mut HashMap<NodeKey, ObjectHash>,
    in_progress: &mut Vec<NodeKey>,
    dirs: &mut HashMap<NodeKey, Vec<ChildRef>>,
    sink: Option<&mut MaterializedObjects>,
) -> Result<(ObjectHash, Vec<VersionMeta>), StewardError> {
    match entry_type {
        EntryType::DirectoryPhysical => {
            // A directory carries no metadata of its own: its state is the
            // subtree its tree_hash already commits to.
            let hash = hash_directory(key, latest, series_versions, memo, in_progress, dirs, sink)?;
            Ok((hash, Vec::new()))
        }
        EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries => {
            let versions = series_versions.get(key).ok_or_else(|| {
                StewardError::DeltaLake(format!("missing series node {}/{}", key.0, key.1))
            })?;
            let (manifest, meta) = build_series_manifest(entry_type, versions)?;
            let hash = manifest.hash();
            if let Some(sink) = sink {
                // The watertown.series.v3 manifest object, plus each version's
                // physical blob: small versions inline, large (externalized)
                // versions by hash (D7). Physical blobs stay available for
                // initial pack publication/fetch even though the series'
                // identity is now the manifest hash, not a hash over these
                // blobs (`docs/planning/0097-logical-series/logical-series-identity-design.md`).
                sink.put_inline(ContentObjectKind::SeriesManifest, hash, manifest.encode())?;
                for v in versions.iter() {
                    record_blob(sink, v.blob_hash, v.content.as_deref())?;
                }
                // Capture what initial publication needs to mint this
                // series' whole-range root pack.
                // `build_initial_pack_index` (the sole reader of
                // `SeriesPackMaterial::versions`) never reads a version's
                // inline `content` -- it was already recorded above via
                // `record_blob` for materialization -- so drop it here
                // rather than cloning every inline series payload a second
                // time into this side table (release blocker item 3): an
                // in-memory `push`/`pond://` fold would otherwise briefly
                // hold two copies of all inline series content at once.
                sink.series_material.push(SeriesPackMaterial {
                    series_hash: hash,
                    entry_type,
                    manifest: manifest.clone(),
                    versions: versions
                        .iter()
                        .cloned()
                        .map(|v| SeriesVersionData { content: None, ..v })
                        .collect(),
                });
            }
            Ok((hash, vec![meta]))
        }
        // Symlinks hash their target bytes; dynamic nodes hash their recipe
        // (factory type plus config), so the content commits to the factory and
        // a consumer can reconstruct which factory to instantiate (D4).
        EntryType::Symlink => {
            let facts = leaf_facts(key, latest)?;
            let bytes = facts.content.as_deref().unwrap_or(&[]);
            let hash = ObjectHash::of_bytes(bytes);
            if let Some(sink) = sink {
                // Symlink targets are small; always inline.
                sink.put_inline(ContentObjectKind::RawBlob, hash, bytes.to_vec())?;
            }
            Ok((hash, vec![facts.meta.clone()]))
        }
        EntryType::DirectoryDynamic | EntryType::FileDynamic | EntryType::TableDynamic => {
            let facts = leaf_facts(key, latest)?;
            let factory = facts.factory.as_deref().ok_or_else(|| {
                StewardError::DeltaLake(format!(
                    "dynamic node {}/{} is missing its factory type",
                    key.0, key.1
                ))
            })?;
            let config = facts.content.as_deref().unwrap_or(&[]);
            let hash = recipe_hash(factory, config);
            if let Some(sink) = sink {
                // Recipes (factory + config) are small; always inline.
                sink.put_inline(
                    ContentObjectKind::Recipe,
                    hash,
                    encode_recipe(factory, config),
                )?;
            }
            Ok((hash, vec![facts.meta.clone()]))
        }
        // Single-version physical file or table: the version blob hash.
        EntryType::FilePhysicalVersion | EntryType::TablePhysicalVersion => {
            let facts = leaf_facts(key, latest)?;
            let hash = row_blob_hash(facts.blake3.as_deref(), facts.content.as_deref(), &key.1)?;
            if let Some(sink) = sink {
                record_blob(sink, hash, facts.content.as_deref())?;
            }
            Ok((hash, vec![facts.meta.clone()]))
        }
    }
}

/// Record a file/version blob into the materialization sink: inline when the
/// bytes are in-row (small), external by hash when the content is `None`
/// (an externalized large file -- Decision D7).
fn record_blob(
    sink: &mut MaterializedObjects,
    hash: ObjectHash,
    content: Option<&[u8]>,
) -> Result<(), StewardError> {
    match content {
        Some(bytes) => sink.put_inline(ContentObjectKind::RawBlob, hash, bytes.to_vec())?,
        None => sink.put_external(hash),
    }
    Ok(())
}

/// Look up a non-directory node's latest facts, erroring if it is missing.
fn leaf_facts<'a>(
    key: &NodeKey,
    latest: &'a HashMap<NodeKey, NodeFacts>,
) -> Result<&'a NodeFacts, StewardError> {
    latest
        .get(key)
        .ok_or_else(|| StewardError::DeltaLake(format!("missing node {}/{}", key.0, key.1)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sync_store::content::{PayloadKind, SeriesManifest};

    // Build an in-memory `content_live` table from OplogEntry rows so the narrow
    // scan can be exercised without a Delta table.
    fn register_rows(entries: &[OplogEntry]) -> SessionContext {
        use tlogfs::schema::ForArrow;
        let batch = serde_arrow::to_record_batch(&OplogEntry::for_arrow(), &entries)
            .expect("encode OplogEntry rows");
        let schema = batch.schema();
        let mem =
            datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]]).expect("memtable");
        let ctx = SessionContext::new();
        let _ = ctx
            .register_table("content_live", std::sync::Arc::new(mem))
            .expect("register");
        ctx
    }

    /// The narrow scan projects an explicit column list, and serde_arrow fills a
    /// missing `Option` field with `None` instead of failing. Adding a field to
    /// `OplogEntry` without adding it here therefore fails *silently*, which is
    /// how `collapsed_from` was first missed: every merged run then folded as
    /// `[0, hi]` and superseded live rows it never covered.
    #[test]
    fn narrow_scan_projects_every_oplog_entry_field() {
        use tlogfs::schema::ForArrow;
        for field in OplogEntry::for_arrow() {
            let name = field.name();
            assert!(
                NARROW_META_SQL.contains(name.as_str()),
                "NARROW_META_SQL is missing OplogEntry field `{name}`; a field                  absent from the projection deserializes as None and corrupts                  the fold silently"
            );
        }
    }

    /// Corruption #4: the content fold must prune series versions by *range
    /// containment*, never by the highest `collapsed_through` sentinel.
    ///
    /// Once collapse is tiered, a run created early carries a low version and a
    /// low range, while a later merge of a *newer* window can have a
    /// `collapsed_through` above that run's version number. The old rule --
    /// "drop every version <= max(collapsed_through)" -- then discards a live
    /// run holding the only copy of the versions it absorbed.
    ///
    /// The failure is silent in the worst way: both ponds in a pull apply the
    /// same rule, so their tree hashes still agree and the guard reports
    /// convergence, while the destination never learns it needs that blob.
    #[test]
    fn fold_prunes_series_by_range_not_by_max_watermark() {
        use tinyfs::{DirectoryEntry, EntryType, FileID};
        use tlogfs::schema::encode_directory_entries;

        let pond = tinyfs::local_pond_uuid();
        let dir_id = FileID::root_for(pond);
        let series_id =
            FileID::new_in_partition(dir_id.part_id(), EntryType::FilePhysicalSeries, pond);

        // Run A absorbed versions 1..=10 and was allocated version 26.
        // A later window, versions 21..=31, merged as version 36 -- so the
        // highest sentinel (31) sits *above* run A's version number (26).
        let series_row = |version: i64, from: Option<i64>, through: Option<i64>| {
            let content = format!("blob-for-version-{version}").into_bytes();
            let mut row =
                OplogEntry::new_small_file(series_id, version, version, content.clone(), 1);
            row.collapsed_from = from;
            row.collapsed_through = through;
            // BLOCKER 3: every nonempty live row must carry a valid logical
            // leaf hash/count -- these synthetic rows emulate the (now
            // production-unreachable, see `schema::tests` for why) tiered
            // collapse row shape purely to test `fold_rows`'s range-pruning
            // logic, so they must still satisfy the invariant
            // `build_series_manifest` now enforces.
            let hash = sync_store::content::file_leaf_hash(&content, None, None, None)
                .expect("file leaf hash");
            row.logical_leaf_hash = Some(hash.to_hex());
            row.logical_count = Some(content.len() as i64);
            row
        };
        let run_a = series_row(26, Some(1), Some(10));
        let loose_11 = series_row(11, None, None);
        let run_b = series_row(36, Some(21), Some(31));
        let loose_40 = series_row(40, None, None);
        // A row run A genuinely covers: it must be pruned.
        let superseded_5 = series_row(5, None, None);

        let dir_content = encode_directory_entries(&[DirectoryEntry::new(
            "series".to_string(),
            series_id.node_id(),
            EntryType::FilePhysicalSeries,
            1,
        )])
        .expect("encode directory");
        let dir_row = OplogEntry::new_inline(dir_id, 1, 1, dir_content, 1);

        let rows = vec![
            dir_row,
            run_a.clone(),
            loose_11.clone(),
            run_b.clone(),
            loose_40.clone(),
            superseded_5.clone(),
        ];
        let index = fold_rows(rows, &pond.to_string(), None).expect("fold");

        let key = (pond.to_string(), series_id.node_id().to_string());
        let folded = index
            .series_versions
            .get(&key)
            .expect("the series is folded into the tree");

        let expect = |row: &OplogEntry| ObjectHash::of_bytes(row.content.as_deref().unwrap());
        assert_eq!(
            folded,
            &vec![
                expect(&run_a),
                expect(&loose_11),
                expect(&run_b),
                expect(&loose_40)
            ],
            "run A (version 26) is live -- no other row's range contains \
             [1,10] -- and must be folded, in range order, ahead of the loose \
             versions that follow it in the byte stream"
        );
        assert!(
            !folded.contains(&expect(&superseded_5)),
            "version 5 lies inside run A's range and must be pruned"
        );
    }

    #[test]
    fn malformed_blob_hash_is_not_replaced_by_a_hash_of_the_projection() {
        let bytes = b"legacy inline payload";
        assert_eq!(
            row_blob_hash(None, Some(bytes), "leaf").unwrap(),
            ObjectHash::of_bytes(bytes)
        );
        for projection in [Some(bytes.as_slice()), None] {
            let error = row_blob_hash(Some("invalid"), projection, "leaf").unwrap_err();
            assert!(
                error.to_string().contains("node leaf: invalid blake3"),
                "{error}"
            );
        }
    }

    #[test]
    fn fold_refuses_live_series_records_sharing_a_version_number() {
        use tinyfs::{DirectoryEntry, EntryType, FileID};
        use tlogfs::schema::encode_directory_entries;

        let pond = tinyfs::local_pond_uuid();
        let dir_id = FileID::root_for(pond);
        let series_id =
            FileID::new_in_partition(dir_id.part_id(), EntryType::FilePhysicalSeries, pond);
        let series_row = |version: i64, timestamp: i64, through: Option<i64>| {
            let content = format!("blob-{version}-{timestamp}").into_bytes();
            let mut row =
                OplogEntry::new_small_file(series_id, timestamp, version, content.clone(), 1);
            row.collapsed_through = through;
            let hash = sync_store::content::file_leaf_hash(&content, None, None, None)
                .expect("file leaf hash");
            row.logical_leaf_hash = Some(hash.to_hex());
            row.logical_count = Some(content.len() as i64);
            row
        };
        let dir_content = encode_directory_entries(&[DirectoryEntry::new(
            "series".to_string(),
            series_id.node_id(),
            EntryType::FilePhysicalSeries,
            1,
        )])
        .expect("encode directory");
        let dir_row = OplogEntry::new_inline(dir_id, 1, 1, dir_content, 1);

        // Two live records with version 2: a manifest cannot hold both.
        let rows = vec![
            dir_row.clone(),
            series_row(1, 1, None),
            series_row(2, 2, None),
            series_row(2, 3, None),
        ];
        let Err(error) = fold_rows(rows, &pond.to_string(), None) else {
            panic!("a repeated live version must not fold");
        };
        let error = error.to_string();
        assert!(
            error.contains("more than one live record with version 2"),
            "{error}"
        );

        // The same repeat inside a merged run's range is superseded and folds.
        let rows = vec![
            dir_row,
            series_row(2, 2, None),
            series_row(2, 3, None),
            series_row(5, 5, Some(4)),
        ];
        let _ = fold_rows(rows, &pond.to_string(), None).expect("superseded repeat folds");
    }

    #[tokio::test]
    async fn narrow_scan_drops_blob_content_but_keeps_structural() {
        use tinyfs::{EntryType, FileID};
        let pond = tinyfs::local_pond_uuid();

        // Directory: blake3 None, small structural content the fold decodes.
        let dir_id = FileID::new_physical_dir_id(pond);
        let dir_content = b"structural-directory-bytes".to_vec();
        let dir_row = OplogEntry::new_inline(dir_id, 1, 1, dir_content.clone(), 1);

        // Small file: blake3 Some, content redundant with the hash.
        let file_id =
            FileID::new_in_partition(dir_id.part_id(), EntryType::FilePhysicalVersion, pond);
        let file_content = b"redundant-blob-bytes".to_vec();
        let file_row = OplogEntry::new_small_file(file_id, 2, 1, file_content.clone(), 1);

        let ctx = register_rows(&[dir_row.clone(), file_row.clone()]);

        // Narrow scan: file blob content is dropped, structural content spliced.
        let narrow = scan_live_rows_ctx(&ctx, false).await.expect("narrow scan");
        let narrow_file = narrow
            .iter()
            .find(|r| r.blake3.is_some())
            .expect("file row present");
        assert!(
            narrow_file.content.is_none(),
            "blake3-bearing file content must not be read by the narrow scan"
        );
        assert!(narrow_file.bao_outboard.is_none());
        let narrow_dir = narrow
            .iter()
            .find(|r| r.blake3.is_none())
            .expect("dir row present");
        assert_eq!(
            narrow_dir.content.as_deref(),
            Some(dir_content.as_slice()),
            "structural (blake3-free) content must be spliced back for the fold"
        );

        // Full scan: every row keeps its content for materialization.
        let full = scan_live_rows_ctx(&ctx, true).await.expect("full scan");
        let full_file = full
            .iter()
            .find(|r| r.blake3.is_some())
            .expect("file row present");
        assert_eq!(full_file.content.as_deref(), Some(file_content.as_slice()));
    }

    #[tokio::test]
    async fn native_fold_emits_decodable_series_manifest_and_append_changes_root() {
        use tinyfs::{DirectoryEntry, EntryType, FileID};
        use tlogfs::schema::{ExtendedAttributes, encode_directory_entries};

        let pond = tinyfs::local_pond_uuid();
        let dir_id = FileID::root_for(pond);
        let series_id =
            FileID::new_in_partition(dir_id.part_id(), EntryType::FilePhysicalSeries, pond);

        let dir_content = encode_directory_entries(&[DirectoryEntry::new(
            "series".to_string(),
            series_id.node_id(),
            EntryType::FilePhysicalSeries,
            1,
        )])
        .expect("encode directory");
        let dir_row = OplogEntry::new_inline(dir_id, 1, 1, dir_content, 1);

        let attrs_v1 = ExtendedAttributes::for_timestamp("ts", None);
        let mut v1 =
            OplogEntry::new_file_series(series_id, 100, 1, b"aaaa".to_vec(), 10, 20, attrs_v1, 1);
        tlogfs::series_identity::stamp_logical_leaf(std::path::Path::new("/unused"), &mut v1)
            .await
            .expect("stamp v1");

        // Fold with only the first version: proves the manifest is
        // decodable and correct with a single leaf.
        let index_one = fold_rows(vec![dir_row.clone(), v1.clone()], &pond.to_string(), None)
            .expect("fold one version");
        let mut sink_one = MaterializedObjects::default();
        let index_one_sunk = fold_rows(
            vec![dir_row.clone(), v1.clone()],
            &pond.to_string(),
            Some(&mut sink_one),
        )
        .expect("fold one version with sink");
        assert_eq!(index_one.root_tree_hash, index_one_sunk.root_tree_hash);

        let root_key = (pond.to_string(), ROOT_UUID.to_string());
        let one_series_child = index_one_sunk
            .dirs
            .get(&root_key)
            .expect("root children")
            .iter()
            .find(|c| c.name == "series")
            .expect("series child ref");
        let manifest_bytes_one = sink_one
            .inline
            .get(&one_series_child.child_hash)
            .expect("manifest object materialized under its own hash");
        let manifest_one = SeriesManifest::decode(manifest_bytes_one)
            .expect("decode watertown.series.v3 manifest");
        assert_eq!(manifest_one.payload_kind(), PayloadKind::File);
        assert_eq!(manifest_one.logical_count(), 4, "4 bytes in v1");
        assert_eq!(manifest_one.leaf_count(), 1);
        assert_eq!(manifest_one.min_event_time(), Some(10));
        assert_eq!(manifest_one.max_event_time(), Some(20));
        assert_eq!(one_series_child.versions.len(), 1);
        assert_eq!(one_series_child.versions[0].timestamp, Some(100));

        // Now append a second version and fold again.
        let attrs_v2 = ExtendedAttributes::for_timestamp("ts", None);
        let mut v2 =
            OplogEntry::new_file_series(series_id, 200, 2, b"bbbbbb".to_vec(), 30, 40, attrs_v2, 2);
        tlogfs::series_identity::stamp_logical_leaf(std::path::Path::new("/unused"), &mut v2)
            .await
            .expect("stamp v2");

        let mut sink_two = MaterializedObjects::default();
        let index_two = fold_rows(
            vec![dir_row, v1, v2],
            &pond.to_string(),
            Some(&mut sink_two),
        )
        .expect("fold two versions with sink");

        assert_ne!(
            index_one_sunk.root_tree_hash, index_two.root_tree_hash,
            "appending a second logical leaf must change the root tree hash"
        );

        let two_series_child = index_two
            .dirs
            .get(&root_key)
            .expect("root children")
            .iter()
            .find(|c| c.name == "series")
            .expect("series child ref");
        assert_ne!(
            one_series_child.child_hash, two_series_child.child_hash,
            "the series manifest hash itself must change with the append"
        );
        let manifest_bytes_two = sink_two
            .inline
            .get(&two_series_child.child_hash)
            .expect("manifest object materialized under its own hash");
        let manifest_two = SeriesManifest::decode(manifest_bytes_two)
            .expect("decode watertown.series.v3 manifest");
        assert_eq!(manifest_two.logical_count(), 10, "4 + 6 bytes across both");
        assert_eq!(manifest_two.leaf_count(), 2);
        assert_eq!(
            manifest_two.min_event_time(),
            Some(10),
            "aggregate min must come from the earliest version"
        );
        assert_eq!(
            manifest_two.max_event_time(),
            Some(40),
            "aggregate max must come from the latest version"
        );

        // Design doc: one series-level VersionMeta per tree entry, not one
        // per physical row -- and it reflects the latest logical append.
        assert_eq!(two_series_child.versions.len(), 1);
        assert_eq!(
            two_series_child.versions[0].timestamp,
            Some(200),
            "aggregate VersionMeta.timestamp must be the latest append's timestamp"
        );
        assert_eq!(two_series_child.versions[0].min_event_time, Some(10));
        assert_eq!(two_series_child.versions[0].max_event_time, Some(40));
    }
}
