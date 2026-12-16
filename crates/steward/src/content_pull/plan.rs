// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Turn a fetched graph and the destination's durable state into ordered filesystem operations.

mod target;

use super::{FetchedGraph, FetchedObject, FetchedSeriesV2, RebuildOutcome, series_v2};
use crate::{ContentSource, Ship, StewardError};
use std::collections::{BTreeSet, HashMap, VecDeque};
use sync_store::content::{
    ManifestEntry, ManifestRecordChild, ObjectHash, SeriesManifest, VersionMeta, decode_recipe,
};
use target::TargetPlanningState;
use tinyfs::EntryType;

pub(super) enum Destination<'a> {
    Mirror,
    Import(&'a str),
    ReplaceGraft(&'a str),
}

pub(super) struct PullPlan {
    pub(super) graph: FetchedGraph,
    pub(super) root_node_id: String,
    pub(super) ops: Vec<ApplyOp>,
    pub(super) outcome: RebuildOutcome,
    pub(super) first_import: bool,
    pub(super) prior_index_bytes: Option<Vec<u8>>,
}

pub(super) async fn prepare(
    target: &mut Ship,
    remote: &dyn ContentSource,
    graph: &FetchedGraph,
    root: ObjectHash,
    destination: Destination<'_>,
) -> Result<PullPlan, StewardError> {
    let foreign_id = match destination {
        Destination::Mirror => None,
        Destination::Import(id) | Destination::ReplaceGraft(id) => Some(id),
    };
    let replace = matches!(destination, Destination::ReplaceGraft(_));
    if replace && !graph.manifest_complete {
        return Err(StewardError::Content(
            "scoped graft replacement requires a complete source graph".to_string(),
        ));
    }
    let state = if graph.manifest_complete {
        target::full_target_planning_state(target, foreign_id).await?
    } else {
        let pond_id = foreign_id.unwrap_or_else(|| target.data_persistence().pond_id());
        target::sparse_target_planning_state(target, graph, pond_id).await?
    };
    let mut effective = graph.clone();
    align_series_fetches_to_target(remote, &mut effective, &state).await?;
    if graph.manifest_complete {
        verify_manifest_matches_tree(&effective)?;
    } else {
        apply_manifest_changes(&mut effective, &state.nodes)?;
    }
    let (ops, mut outcome) = if replace {
        plan_full_replacement(&effective, root, &state.nodes)?
    } else {
        plan_node_diff(
            &effective,
            root,
            &state.nodes,
            &state.directory_children,
            &state.series_leaves,
            &state.series_manifests,
        )?
    };
    outcome.local_cost = state.local_cost;
    Ok(PullPlan {
        root_node_id: src_root_id(&effective)?.to_string(),
        graph: effective,
        ops,
        outcome,
        first_import: foreign_id.is_some() && state.nodes.is_empty(),
        prior_index_bytes: if replace { None } else { state.index_bytes },
    })
}

/// The source of one file/series version's bytes in an apply plan.  Small blobs
/// are buffered inline; large blobs are named by hash and streamed from the
/// remote blob store at apply time so they are never held in memory (D7).
#[derive(Debug, Clone)]
pub(super) enum VersionSource {
    /// A buffered small blob's bytes.
    Inline(Vec<u8>),
    /// A large external blob to stream from the remote by content hash.
    External(ObjectHash),
}

/// One version to write during a rebuild: where its bytes come from, plus the
/// node metadata the source recorded for it.
///
/// The metadata rides alongside the bytes because a replica cannot derive it:
/// a raw JSON-lines blob's event-time range depends on the *source pond's*
/// ingest configuration (which field, which unit), which the replica never
/// sees. Without carrying it, every replicated series version would land with
/// NULL bounds, and consumers that key off those bounds -- notably the
/// temporal-reduce rollup cache -- would treat each one as spanning all time
/// and rebuild all history on every run.
#[derive(Debug, Clone)]
pub(super) struct PlannedVersion {
    /// Where this version's bytes come from.
    pub(super) source: VersionSource,
    /// Node metadata to reapply on the replica.
    pub(super) meta: VersionMeta,
}

/// One filesystem operation in an incremental rebuild plan, in apply order.
///
/// The plan is a `node_id`-keyed diff of the fetched source manifest against
/// the target's current node state (Decision D8).  Deletions come first
/// (deepest-first), then creates/renames/versions in breadth-first order so a
/// parent directory is always materialized before its children.
#[derive(Debug, Clone)]
pub(super) enum ApplyOp {
    /// Rename a node within its parent (identity and history preserved).
    Rename {
        parent: String,
        old: String,
        new: String,
    },
    /// Ensure a directory exists under `parent` as `name` with the adopted
    /// `node_id`, then register its working directory for descent.  `create`
    /// distinguishes adopting a new node from opening an existing one.
    Dir {
        parent: String,
        name: String,
        node_id: String,
        create: bool,
    },
    /// Create (adopting `node_id`) or append to a physical file / table /
    /// series node.  `versions` are the version blobs to write in order: every
    /// version on create, only the appended suffix on update.  `entry_type`
    /// drives writer finalization (series infer temporal bounds).  Each version
    /// is either a buffered small blob or a large external blob streamed from
    /// the remote at apply time (D7).
    File {
        parent: String,
        name: String,
        node_id: String,
        create: bool,
        entry_type: EntryType,
        versions: Vec<PlannedVersion>,
    },
    /// Create (adopting `node_id`) or rewrite a symlink.  A rewrite re-adopts
    /// the same `node_id` after unlinking, so identity is preserved.
    Symlink {
        parent: String,
        name: String,
        node_id: String,
        create: bool,
        target: String,
        /// The source's mtime, adopted verbatim (see [`VersionMeta::timestamp`]).
        mtime: Option<i64>,
    },
    /// Create (adopting `node_id`) or rewrite a dynamic node from its recipe.
    Dynamic {
        parent: String,
        name: String,
        node_id: String,
        create: bool,
        factory: String,
        config: Vec<u8>,
        /// The source's mtime, adopted verbatim (see [`VersionMeta::timestamp`]).
        mtime: Option<i64>,
    },
    /// Unlink a target node that is absent from the source.
    Delete { parent_path: String, name: String },
    /// Create (adopting `node_id`) or append to a native `watertown.series.v3`
    /// logical series (`docs/planning/0097-logical-series/logical-series-identity-design.md`, release
    /// blocker item 1). Unlike [`ApplyOp::File`], a v2 series carries no
    /// buffered version list here: apply resolves `manifest_hash` back into
    /// the graph's authenticated [`FetchedSeriesV2`], then fetches only pack
    /// objects whose spans intersect the missing logical suffix.
    SeriesV2 {
        parent: String,
        name: String,
        node_id: String,
        create: bool,
        entry_type: EntryType,
        /// The `watertown.series.v3` manifest object's hash -- this node's
        /// `child_hash` -- naming the verified [`FetchedSeriesV2`] in
        /// the graph's validated series-role map to materialize from.
        manifest_hash: ObjectHash,
        /// The first (0-based, whole-series) logical leaf index this
        /// operation must write. Packs and object spans wholly before this
        /// boundary are not read.
        leaves_from: u64,
        /// The source's aggregate mtime for this series
        /// ([`replicated_mtime`]), adopted verbatim on the *last* leaf this
        /// operation writes so the destination's own subsequent fold
        /// recomputes the identical aggregate `VersionMeta` (mtime is not
        /// part of the `watertown.series.v3` manifest hash, but is part of the
        /// destination's own `build_series_manifest` aggregation, which
        /// takes it from the latest leaf-bearing version).
        replicated_mtime: Option<i64>,
    },
}

async fn align_series_fetches_to_target(
    remote: &dyn ContentSource,
    graph: &mut FetchedGraph,
    target: &TargetPlanningState,
) -> Result<(), StewardError> {
    if graph.manifest_complete {
        return Ok(());
    }
    let mut desired = HashMap::<ObjectHash, (u64, bool)>::new();
    for change in &graph.manifest_changes {
        let Some(after) = &change.after else {
            continue;
        };
        if !matches!(
            after.entry.entry_type,
            EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
        ) {
            continue;
        }
        let (leaf_start, fresh) = match target.nodes.get(after.entry.node_id.as_str()) {
            None => (0, true),
            Some(existing) if existing.child_hash == after.entry.child_hash => continue,
            Some(_) => {
                let prior = target
                    .series_manifests
                    .get(after.entry.node_id.as_str())
                    .ok_or_else(|| {
                        StewardError::Content(format!(
                            "changed series node {} has no authenticated prior manifest",
                            after.entry.node_id
                        ))
                    })?;
                (prior.leaf_count(), false)
            }
        };
        let _ = desired
            .entry(after.entry.child_hash)
            .and_modify(|(current, any_fresh)| {
                *current = (*current).min(leaf_start);
                *any_fresh |= fresh;
            })
            .or_insert((leaf_start, fresh));
    }
    for (series_hash, (leaf_start, fresh)) in desired {
        let series = graph.series.get_mut(&series_hash).ok_or_else(|| {
            StewardError::Content(format!(
                "series object {series_hash} is missing from the fetched graph"
            ))
        })?;
        series.ensure_coverage(remote, leaf_start, fresh).await?;
        if let Some(FetchedObject::SeriesV2(compatibility)) = graph.objects.get_mut(&series_hash) {
            *compatibility = series.clone();
        }
    }
    Ok(())
}

fn apply_manifest_changes(
    graph: &mut FetchedGraph,
    target_nodes: &HashMap<String, ManifestEntry>,
) -> Result<(), StewardError> {
    let mut nodes = target_nodes.clone();
    for change in &graph.manifest_changes {
        let node_id = change.node_id();
        if let Some(before) = &change.before {
            let current = nodes.get(node_id).ok_or_else(|| {
                StewardError::Content(format!(
                    "incremental publication expects existing node {node_id}"
                ))
            })?;
            if current != &before.entry {
                return Err(StewardError::Content(format!(
                    "incremental publication baseline for node {node_id} does not match the \
                     consumer"
                )));
            }
        } else if nodes.contains_key(node_id) {
            return Err(StewardError::Content(format!(
                "incremental publication creates already-present node {node_id}"
            )));
        }
        match &change.after {
            Some(after) => {
                let _ = nodes.insert(node_id.to_string(), after.entry.clone());
            }
            None => {
                let _ = nodes.remove(node_id);
            }
        }
    }
    graph.manifest = nodes.into_values().collect();
    graph
        .manifest
        .sort_by(|left, right| left.node_id.as_bytes().cmp(right.node_id.as_bytes()));
    graph.manifest_complete = true;
    Ok(())
}

fn src_root_id(graph: &FetchedGraph) -> Result<&str, StewardError> {
    graph
        .manifest
        .iter()
        .find(|e| e.parent_node_id.is_empty() && e.name.is_empty())
        .map(|e| e.node_id.as_str())
        .ok_or_else(|| StewardError::Content("manifest has no root entry".to_string()))
}

/// Verify the fetched node manifest is structurally consistent with the fetched
/// tree closure, *before* any mutation.
///
/// Every object is already hash-verified against its key, and `plan_node_diff`
/// rejects any manifest `child_hash` absent from the closure.  But the manifest
/// (node_id-keyed identity) and the tree objects (pure content) are independent
/// byte streams hashed under separate keys, so a hostile remote can publish a
/// manifest that reuses real, in-closure hashes in a *different shape* than the
/// tree that folds to the tip root -- e.g. an extra entry pointing a second
/// name at an existing blob, or a child moved under a different directory.  The
/// pull applies the manifest, so such an inconsistency would commit durably and
/// only be caught by the post-apply fold *after* the transaction is committed,
/// poisoning subsequent diffs on retry.  This check closes that window: for the
/// root and every physical directory it requires that the set of
/// `(name, entry_type, child_hash)` its manifest children declare exactly equals
/// the entries of the tree object stored at that directory's tree hash.  When
/// they all match, faithfully applying the manifest is guaranteed to fold back
/// to the tip's `root_tree_hash`.
fn verify_manifest_matches_tree(graph: &FetchedGraph) -> Result<(), StewardError> {
    let Some(root_tree) = graph.root_tree_hash() else {
        return Ok(());
    };
    let root_id = src_root_id(graph)?.to_string();

    // Group manifest children by parent node_id.
    let mut children: HashMap<&str, Vec<&ManifestEntry>> = HashMap::new();
    for e in &graph.manifest {
        if e.node_id != root_id {
            children
                .entry(e.parent_node_id.as_str())
                .or_default()
                .push(e);
        }
    }

    // The root manifest entry must name the tip's root tree hash as its content
    // address, or the manifest describes a tree other than the one we fetched.
    let root_entry = graph
        .manifest
        .iter()
        .find(|e| e.node_id == root_id)
        .ok_or_else(|| StewardError::Content("manifest has no root entry".to_string()))?;
    if root_entry.child_hash != root_tree {
        return Err(StewardError::Content(format!(
            "manifest root child_hash {} does not match the tip root tree {}",
            root_entry.child_hash.to_hex(),
            root_tree.to_hex()
        )));
    }

    // Every physical directory carries a tree object; its manifest children must
    // exactly match that tree object's entries.  Dynamic directories and leaves
    // carry a recipe/blob/series hash instead, so they are compared only as the
    // child of their own parent (above), not descended here.
    for dir in graph
        .manifest
        .iter()
        .filter(|e| e.entry_type == EntryType::DirectoryPhysical)
    {
        let tree_entries = graph.trees.get(&dir.child_hash).ok_or_else(|| {
            StewardError::Content(format!(
                "directory node {} references {} which is not a tree object in the closure",
                dir.node_id,
                dir.child_hash.to_hex()
            ))
        })?;
        let mut expected: Vec<(&str, EntryType, ObjectHash)> = tree_entries
            .iter()
            .map(|t| (t.name.as_str(), t.entry_type, t.child_hash))
            .collect();
        expected.sort_by(|a, b| a.0.cmp(b.0));

        let mut actual: Vec<(&str, EntryType, ObjectHash)> = children
            .get(dir.node_id.as_str())
            .map(|kids| {
                kids.iter()
                    .map(|k| (k.name.as_str(), k.entry_type, k.child_hash))
                    .collect()
            })
            .unwrap_or_default();
        actual.sort_by(|a, b| a.0.cmp(b.0));

        if expected != actual {
            return Err(StewardError::Content(format!(
                "manifest children of directory {} do not match its tree object {}: \
                 the remote's node manifest is inconsistent with its content tree",
                dir.node_id,
                dir.child_hash.to_hex()
            )));
        }
    }

    Ok(())
}

/// One node's desired name change within a single directory.
struct RenameIntent {
    /// The node's current name in the target.
    old: String,
    /// The node's name in the source (its final name after the pull).
    new: String,
    /// The node's adopted `node_id`, used to mint a unique temporary name when
    /// a rename cycle must be broken.
    node_id: String,
}

/// Emit a collision-safe sequence of rename ops for one directory's children.
///
/// Within a directory a rename's target name can only be occupied by another
/// node that is itself being renamed away: two nodes cannot share a name in the
/// source tree, so the target of `old -> new` never collides with a sibling that
/// keeps its name. Simple chains therefore resolve by repeatedly applying any
/// rename whose target is already free. A cycle (an `a<->b` swap or a longer
/// rotation) has no such rename; it is broken by first moving one node to a
/// unique temporary name (freeing its old name so the rest of the cycle can
/// proceed), then renaming that temporary to its final name once the name frees.
fn emit_collision_safe_renames(
    parent: &str,
    intents: Vec<RenameIntent>,
    mut reserved_names: BTreeSet<String>,
    ops: &mut Vec<ApplyOp>,
) {
    // Pending renames keyed by the name each currently occupies. A target `new`
    // is blocked exactly while it is still a key here (some node has not yet
    // vacated it).
    let mut pending: HashMap<String, RenameIntent> = HashMap::new();
    for intent in intents {
        if intent.old != intent.new {
            let _ = pending.insert(intent.old.clone(), intent);
        }
    }

    loop {
        // Apply every rename whose target is currently free, in a deterministic
        // order so the emitted plan is stable.
        let mut free: Vec<String> = pending
            .iter()
            .filter(|(_, intent)| !pending.contains_key(&intent.new))
            .map(|(old, _)| old.clone())
            .collect();
        free.sort();

        if !free.is_empty() {
            for old in free {
                if let Some(intent) = pending.remove(&old) {
                    ops.push(ApplyOp::Rename {
                        parent: parent.to_string(),
                        old: intent.old,
                        new: intent.new,
                    });
                }
            }
            continue;
        }

        if pending.is_empty() {
            break;
        }

        // Only cycles remain: break one by staging its lexicographically first
        // node through a unique temporary name. The node_id makes the temporary
        // name unique and collision-free against any real sibling.
        let victim = pending
            .keys()
            .min()
            .cloned()
            .expect("pending is non-empty in the cycle branch");
        let intent = pending.remove(&victim).expect("victim key is present");
        let base = format!(".pull-rename-tmp-{}", intent.node_id);
        let mut temp = base.clone();
        let mut suffix = 0_u64;
        while reserved_names.contains(&temp) || pending.contains_key(&temp) {
            suffix += 1;
            temp = format!("{base}-{suffix}");
        }
        let _ = reserved_names.insert(temp.clone());
        ops.push(ApplyOp::Rename {
            parent: parent.to_string(),
            old: intent.old,
            new: temp.clone(),
        });
        let _ = pending.insert(
            temp.clone(),
            RenameIntent {
                old: temp,
                new: intent.new,
                node_id: intent.node_id,
            },
        );
    }
}

/// Diff the fetched source manifest against the target's current node state,
/// keyed by `node_id`, producing the ordered apply plan and the create counts.
fn plan_full_replacement(
    graph: &FetchedGraph,
    root: ObjectHash,
    target_nodes: &HashMap<String, ManifestEntry>,
) -> Result<(Vec<ApplyOp>, RebuildOutcome), StewardError> {
    let root_id = src_root_id(graph)?;
    let mut existing: Vec<&ManifestEntry> = target_nodes
        .values()
        .filter(|entry| entry.node_id != root_id)
        .collect();
    existing.sort_by_key(|entry| std::cmp::Reverse(target_depth(&entry.node_id, target_nodes)));
    let mut deletes = existing
        .into_iter()
        .map(|entry| ApplyOp::Delete {
            parent_path: target_path(&entry.parent_node_id, target_nodes),
            name: entry.name.clone(),
        })
        .collect::<Vec<_>>();
    let (mut creates, outcome) = plan_node_diff(
        graph,
        root,
        &HashMap::new(),
        &HashMap::new(),
        &HashMap::new(),
        &HashMap::new(),
    )?;
    deletes.append(&mut creates);
    Ok((deletes, outcome))
}

fn plan_node_diff(
    graph: &FetchedGraph,
    root: ObjectHash,
    target_nodes: &HashMap<String, ManifestEntry>,
    target_directory_children: &HashMap<String, Vec<ManifestRecordChild>>,
    target_series_leaves: &HashMap<String, Vec<ObjectHash>>,
    target_series_manifests: &HashMap<String, SeriesManifest>,
) -> Result<(Vec<ApplyOp>, RebuildOutcome), StewardError> {
    let root_id = src_root_id(graph)?.to_string();

    // Index the source manifest by node_id and by parent for breadth-first
    // ordering (parents before children).
    let mut source_by_id: HashMap<&str, &ManifestEntry> = HashMap::new();
    let mut children: HashMap<&str, Vec<&ManifestEntry>> = HashMap::new();
    for entry in &graph.manifest {
        let _ = source_by_id.insert(entry.node_id.as_str(), entry);
        if entry.node_id != root_id {
            children
                .entry(entry.parent_node_id.as_str())
                .or_default()
                .push(entry);
        }
    }
    for kids in children.values_mut() {
        kids.sort_by(|a, b| a.name.cmp(&b.name));
    }

    let mut ops = Vec::new();
    let mut outcome = RebuildOutcome {
        root_tree_hash: Some(root),
        ..RebuildOutcome::default()
    };

    // Deletions first: target nodes absent from the source, deepest-first so a
    // directory is emptied before it is unlinked.
    let mut deletions: Vec<&ManifestEntry> = target_nodes
        .values()
        .filter(|t| t.node_id != root_id && !source_by_id.contains_key(t.node_id.as_str()))
        .collect();
    deletions.sort_by_key(|t| std::cmp::Reverse(target_depth(&t.node_id, target_nodes)));
    for t in deletions {
        ops.push(ApplyOp::Delete {
            parent_path: target_path(&t.parent_node_id, target_nodes),
            name: t.name.clone(),
        });
    }

    // Creates / renames / versions in breadth-first order from the root.
    let mut queue: VecDeque<&str> = VecDeque::new();
    queue.push_back(root_id.as_str());
    while let Some(parent_id) = queue.pop_front() {
        let Some(kids) = children.get(parent_id) else {
            continue;
        };

        // Renames for this directory are planned first, as a collision-safe
        // batch. A source-side rename preserves a node's identity, so a name
        // swap (a<->b) or longer rename cycle among siblings shows up as two or
        // more renames whose targets each land on a name another not-yet-moved
        // sibling still holds. Applying them naively one at a time aborts on the
        // first collision; emit_collision_safe_renames stages cycles through a
        // temporary name so the whole rotation lands. Emitting every rename in
        // this directory before any create also lets a newly adopted node take
        // a name an existing sibling is vacating in the same pull.
        let mut renames = Vec::new();
        for entry in kids {
            if let Some(t) = target_nodes.get(&entry.node_id)
                && t.parent_node_id == entry.parent_node_id
                && t.name != entry.name
            {
                renames.push(RenameIntent {
                    old: t.name.clone(),
                    new: entry.name.clone(),
                    node_id: entry.node_id.clone(),
                });
            }
        }
        let reserved_names = kids
            .iter()
            .map(|entry| entry.name.clone())
            .chain(
                target_directory_children
                    .get(parent_id)
                    .into_iter()
                    .flatten()
                    .map(|entry| entry.name.clone()),
            )
            .collect();
        emit_collision_safe_renames(parent_id, renames, reserved_names, &mut ops);

        for entry in kids {
            plan_one(
                entry,
                graph,
                target_nodes,
                target_series_leaves,
                target_series_manifests,
                &mut ops,
                &mut outcome,
            )?;
            if entry.entry_type == EntryType::DirectoryPhysical {
                queue.push_back(entry.node_id.as_str());
            }
        }
    }

    Ok((ops, outcome))
}

/// Plan the operations for a single source node against its target twin.
fn plan_one(
    entry: &ManifestEntry,
    graph: &FetchedGraph,
    target_nodes: &HashMap<String, ManifestEntry>,
    target_series_leaves: &HashMap<String, Vec<ObjectHash>>,
    target_series_manifests: &HashMap<String, SeriesManifest>,
    ops: &mut Vec<ApplyOp>,
    outcome: &mut RebuildOutcome,
) -> Result<(), StewardError> {
    let existing = target_nodes.get(&entry.node_id);
    let create = existing.is_none();

    if let Some(t) = existing {
        if t.parent_node_id != entry.parent_node_id {
            return Err(StewardError::Content(format!(
                "node {} was reparented from {} to {}; reparenting is not supported",
                entry.node_id, t.parent_node_id, entry.parent_node_id
            )));
        }
        if t.entry_type != entry.entry_type {
            return Err(StewardError::Content(format!(
                "node {} changed entry type from {:?} to {:?}; this is not supported",
                entry.node_id, t.entry_type, entry.entry_type
            )));
        }
        // A name change (t.name != entry.name) is not emitted here: renames are
        // planned as a collision-safe per-directory batch in plan_node_diff,
        // before this node's create/version op, so swaps and cycles land.
    }

    let content_changed = existing.is_none_or(|t| t.child_hash != entry.child_hash);

    // The fold commits to each version's metadata -- mtime, event-time bounds,
    // extended attributes -- alongside its bytes, so a source-side change to
    // metadata alone still moves this entry's contribution to its parent's tree
    // hash and every ancestor's.  Pruning on `child_hash` alone would plan no
    // op at all, leave the replica holding stale metadata, and then fail the
    // post-apply fold -- durably, because the commit lands before the fold runs,
    // so every retry re-diffs against the same stale state and fails again.
    // (`content_diff::diff_dir` prunes on both for the same reason.)
    let meta_changed = existing.is_some_and(|t| t.versions != entry.versions);
    let needs_write = create || content_changed || meta_changed;

    match entry.entry_type {
        EntryType::DirectoryPhysical => {
            if create {
                outcome.dirs += 1;
            }
            ops.push(ApplyOp::Dir {
                parent: entry.parent_node_id.clone(),
                name: entry.name.clone(),
                node_id: entry.node_id.clone(),
                create,
            });
        }
        EntryType::FilePhysicalVersion | EntryType::TablePhysicalVersion => {
            if create {
                outcome.files += 1;
            }
            let versions = if needs_write {
                vec![planned_version(
                    graph,
                    entry.child_hash,
                    entry.versions.first(),
                )?]
            } else {
                Vec::new()
            };
            ops.push(ApplyOp::File {
                parent: entry.parent_node_id.clone(),
                name: entry.name.clone(),
                node_id: entry.node_id.clone(),
                create,
                entry_type: entry.entry_type,
                versions,
            });
        }
        EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries => {
            if create {
                outcome.series += 1;
            }
            if needs_write {
                let series = series_v2(graph, entry.child_hash)?;
                let leaves_from = plan_series_v2_leaves(
                    entry,
                    series,
                    target_series_leaves,
                    target_series_manifests,
                    existing.map(|t| t.child_hash),
                )?;
                // Always emit the op on create (adopting the node even
                // if, defensively, it turned out to need no leaves), and
                // otherwise only when there is a real suffix to append.
                if create || leaves_from < series.manifest.leaf_count() {
                    ops.push(ApplyOp::SeriesV2 {
                        parent: entry.parent_node_id.clone(),
                        name: entry.name.clone(),
                        node_id: entry.node_id.clone(),
                        create,
                        entry_type: entry.entry_type,
                        manifest_hash: entry.child_hash,
                        leaves_from,
                        replicated_mtime: replicated_mtime(entry),
                    });
                }
            }
        }
        EntryType::Symlink => {
            if create {
                outcome.symlinks += 1;
            }
            if needs_write {
                let bytes = blob_bytes(graph, entry.child_hash)?;
                let target = String::from_utf8(bytes).map_err(|e| {
                    StewardError::Content(format!("symlink target is not utf-8: {e}"))
                })?;
                ops.push(ApplyOp::Symlink {
                    parent: entry.parent_node_id.clone(),
                    name: entry.name.clone(),
                    node_id: entry.node_id.clone(),
                    create,
                    target,
                    mtime: replicated_mtime(entry),
                });
            }
        }
        EntryType::DirectoryDynamic | EntryType::FileDynamic | EntryType::TableDynamic => {
            if create {
                outcome.dynamic += 1;
            }
            if needs_write {
                let bytes = blob_bytes(graph, entry.child_hash)?;
                let (factory, config) = decode_recipe(&bytes).map_err(|e| {
                    StewardError::Content(format!("decode recipe for {}: {e}", entry.name))
                })?;
                ops.push(ApplyOp::Dynamic {
                    parent: entry.parent_node_id.clone(),
                    name: entry.name.clone(),
                    node_id: entry.node_id.clone(),
                    create,
                    factory,
                    config,
                    mtime: replicated_mtime(entry),
                });
            }
        }
    }
    Ok(())
}

/// The mtime a single-version node (symlink, dynamic recipe) should adopt.
///
/// Such a node has exactly one [`VersionMeta`], so the last entry is the node's
/// current state; a node whose source recorded no mtime gets the local clock,
/// as before.
fn replicated_mtime(entry: &ManifestEntry) -> Option<i64> {
    entry.versions.last().and_then(|meta| meta.timestamp)
}

/// Decide the suffix of a v2 logical series' leaves the target still needs
/// (release blocker item 1, `docs/planning/0097-logical-series/logical-series-identity-design.md`).
///
/// A `watertown.series.v3` series' `child_hash` is its manifest hash, which is a pure
/// function of its whole logical content (leaf hashes, aggregate bounds,
/// schema, attributes -- everything except mtime); an unchanged `child_hash`
/// therefore means an unchanged logical state, full stop.
///
/// `pond maintain --collapse-versions` is an explicit no-op on a logical
/// series, so a verified series never legitimately un-prefixes what a
/// caught-up mirror already holds. If the target's already-materialized leaf
/// hashes are not an exact prefix of the source's, that is corruption or an
/// unsupported non-append change, not a case to reconcile by rewriting.
///
/// # Errors
///
/// Returns an error if the destination's persisted prior manifest does not
/// equal the fetched suffix's authenticated base. Complete rebuilds may still
/// compare full retained leaf lists; ordinary incremental pulls never do.
fn plan_series_v2_leaves(
    entry: &ManifestEntry,
    series: &FetchedSeriesV2,
    target_series_leaves: &HashMap<String, Vec<ObjectHash>>,
    target_series_manifests: &HashMap<String, SeriesManifest>,
    existing_child_hash: Option<ObjectHash>,
) -> Result<u64, StewardError> {
    if let Some(child_hash) = existing_child_hash
        && child_hash == entry.child_hash
    {
        return Ok(series.manifest.leaf_count());
    }

    if existing_child_hash.is_none() {
        if series.base_series_hash.is_some() || series.leaf_start != 0 {
            return Err(StewardError::Content(format!(
                "new v2 series node {} was fetched as only a suffix; a fresh node requires the \
                 complete linked segment chain",
                entry.node_id
            )));
        }
        return Ok(0);
    }

    if let Some(held_manifest) = target_series_manifests.get(&entry.node_id) {
        let held_hash = existing_child_hash.expect("checked Some above");
        if held_manifest.hash() != held_hash {
            return Err(StewardError::Content(format!(
                "v2 series node {} prior manifest hashes to {}, expected {}",
                entry.node_id,
                held_manifest.hash(),
                held_hash
            )));
        }
        let held_count = held_manifest.leaf_count();
        if held_count < series.leaf_start || held_count > series.manifest.leaf_count() {
            return Err(StewardError::Content(format!(
                "v2 series node {} holds {} leaves, but fetched authenticated coverage begins at \
                 {} and ends at {}",
                entry.node_id,
                held_count,
                series.leaf_start,
                series.manifest.leaf_count()
            )));
        }
        let prefix_len = usize::try_from(held_count - series.leaf_start).map_err(|_| {
            StewardError::Content("series prefix length does not fit usize".to_string())
        })?;
        let base_frontier = match &series.base_manifest {
            Some(base) if base.leaf_count() == series.leaf_start => base.merkle_frontier().clone(),
            None if series.leaf_start == 0 => sync_store::content::MerkleFrontier::empty(),
            _ => {
                return Err(StewardError::Content(format!(
                    "v2 series node {} has no authenticated frontier at fetched leaf {}",
                    entry.node_id, series.leaf_start
                )));
            }
        };
        let reconstructed = base_frontier
            .extended(&series.leaf_hashes[..prefix_len])
            .map_err(StewardError::Content)?;
        if reconstructed != *held_manifest.merkle_frontier() {
            return Err(StewardError::Content(format!(
                "v2 series node {} retained frontier does not match the fetched series prefix",
                entry.node_id
            )));
        }
        if held_manifest.payload_kind() != series.manifest.payload_kind() {
            return Err(StewardError::Content(format!(
                "v2 series node {} retained payload kind differs from the fetched series",
                entry.node_id
            )));
        }
        let mut logical_count = series
            .base_manifest
            .as_ref()
            .map_or(0, SeriesManifest::logical_count);
        let mut min_event_time = series
            .base_manifest
            .as_ref()
            .and_then(SeriesManifest::min_event_time);
        let mut max_event_time = series
            .base_manifest
            .as_ref()
            .and_then(SeriesManifest::max_event_time);
        let mut logical_attributes = series
            .base_manifest
            .as_ref()
            .and_then(SeriesManifest::logical_attributes)
            .map(<[u8]>::to_vec);
        for descriptor in series
            .packs
            .iter()
            .flat_map(|(_, pack)| pack.leaf_descriptors())
            .take(prefix_len)
        {
            logical_count = logical_count
                .checked_add(descriptor.logical_count())
                .ok_or_else(|| {
                    StewardError::Content(
                        "series retained-prefix logical count overflows u64".to_string(),
                    )
                })?;
            if let Some(value) = descriptor.min_event_time() {
                min_event_time = Some(min_event_time.map_or(value, |current| current.min(value)));
            }
            if let Some(value) = descriptor.max_event_time() {
                max_event_time = Some(max_event_time.map_or(value, |current| current.max(value)));
            }
            logical_attributes = descriptor.logical_attributes().map(<[u8]>::to_vec);
        }
        if held_manifest.logical_count() != logical_count
            || held_manifest.min_event_time() != min_event_time
            || held_manifest.max_event_time() != max_event_time
            || held_manifest.logical_attributes() != logical_attributes.as_deref()
        {
            return Err(StewardError::Content(format!(
                "v2 series node {} retained manifest metadata does not match the authenticated \
                 fetched prefix",
                entry.node_id
            )));
        }
        return Ok(held_count);
    }

    let held = target_series_leaves.get(&entry.node_id).ok_or_else(|| {
        StewardError::Content(format!(
            "v2 series node {} changed without an authenticated prior manifest",
            entry.node_id
        ))
    })?;
    if series.leaf_start != 0
        || series.leaf_hashes.len() < held.len()
        || series.leaf_hashes[..held.len()] != *held
    {
        return Err(StewardError::Content(format!(
            "v2 series node {} diverged from its previously materialized logical leaves",
            entry.node_id
        )));
    }
    Ok(held.len() as u64)
}

/// Depth of a target node from the root (root is 0), by walking parents.
fn target_depth(node_id: &str, target_nodes: &HashMap<String, ManifestEntry>) -> usize {
    let mut depth = 0;
    let mut current = node_id;
    while let Some(entry) = target_nodes.get(current) {
        if entry.parent_node_id.is_empty() {
            break;
        }
        depth += 1;
        current = &entry.parent_node_id;
    }
    depth
}

/// Reconstruct the absolute path of a target directory node from its manifest
/// parent chain (empty string for the root).
fn target_path(node_id: &str, target_nodes: &HashMap<String, ManifestEntry>) -> String {
    let mut names = Vec::new();
    let mut current = node_id;
    while let Some(entry) = target_nodes.get(current) {
        if entry.parent_node_id.is_empty() {
            break;
        }
        names.push(entry.name.as_str());
        current = &entry.parent_node_id;
    }
    names.reverse();
    if names.is_empty() {
        String::new()
    } else {
        format!("/{}", names.join("/"))
    }
}

/// Look up a leaf blob's bytes in the fetched graph.  Only valid for inline
/// blobs (symlink targets, recipes); a large external blob has no buffered
/// bytes and must be streamed instead (see [`version_source`]).
fn blob_bytes(graph: &FetchedGraph, hash: ObjectHash) -> Result<Vec<u8>, StewardError> {
    if !graph.blob_hashes.contains(&hash) {
        return Err(StewardError::Content(format!(
            "blob object {} missing from graph",
            hash.to_hex()
        )));
    }
    match graph.bytes.get(&hash) {
        Some(bytes) => Ok(bytes.clone()),
        None if graph.external_blobs.contains(&hash) => Err(StewardError::Content(format!(
            "object {} is a large external blob and cannot be buffered here",
            hash.to_hex()
        ))),
        None => Err(StewardError::Content(format!(
            "blob object {} missing from graph",
            hash.to_hex()
        ))),
    }
}

/// Resolve a file/series version blob to its apply-time source: buffered bytes
/// for an inline small blob, or the hash for a large external blob to stream.
fn version_source(graph: &FetchedGraph, hash: ObjectHash) -> Result<VersionSource, StewardError> {
    if !graph.blob_hashes.contains(&hash) {
        return Err(StewardError::Content(format!(
            "blob object {} missing from graph",
            hash.to_hex()
        )));
    }
    match graph.bytes.get(&hash) {
        Some(bytes) => Ok(VersionSource::Inline(bytes.clone())),
        None if graph.external_blobs.contains(&hash) => Ok(VersionSource::External(hash)),
        None => Err(StewardError::Content(format!(
            "blob object {} has no buffered or external payload",
            hash.to_hex()
        ))),
    }
}

/// Resolve a planned series version: its bytes source plus the node metadata
/// the source's directory entry recorded for it.
fn planned_version(
    graph: &FetchedGraph,
    hash: ObjectHash,
    meta: Option<&VersionMeta>,
) -> Result<PlannedVersion, StewardError> {
    Ok(PlannedVersion {
        source: version_source(graph, hash)?,
        meta: meta.cloned().unwrap_or_default(),
    })
}
