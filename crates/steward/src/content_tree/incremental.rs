// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Update the persistent manifest from a transaction's changed rows and their ancestors.

use super::series::{
    append_series_manifest, build_series_segment_pack, repeated_live_version, series_row,
};
use super::{
    SeriesVersionData, SpineInputs, in_txn_spine_inputs, local_children, row_blob_hash,
    row_version_meta,
};
use crate::StewardError;
use crate::local_content::LocalContentStore;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use sync_store::content::{
    ContentObjectKind, ManifestChange, ManifestEntry, ManifestMapEditor, ManifestRecord,
    ManifestRecordChild, MerkleFrontier, ObjectDescriptor, ObjectHash, PackDescriptor,
    SeriesManifest, TreeEntry, VersionMeta, decode_manifest_root, encode_manifest_root,
    encode_recipe, encode_tree,
};
use tinyfs::{EntryType, ROOT_UUID};
use tlogfs::schema::{CollapseRange, OplogEntry};

/// Compute a native-v2 commit delta from the prior persistent manifest root
/// and this transaction's touched rows.
///
/// Point lookups load only identities on changed/ancestor paths. Unchanged
/// Patricia subtrees and content objects remain addressed by their prior
/// hashes and are never enumerated.
pub(crate) async fn incremental_spine_inputs_v2(
    committed_table: deltalake::DeltaTable,
    prior_index_bytes: Option<Vec<u8>>,
    uncommitted: Vec<OplogEntry>,
    local_pond_id: &str,
    pond_path: &std::path::Path,
) -> Result<SpineInputs, StewardError> {
    let Some(prior_index_bytes) = prior_index_bytes else {
        return in_txn_spine_inputs(committed_table, uncommitted, local_pond_id).await;
    };
    let prior_root = decode_manifest_root(&prior_index_bytes).map_err(StewardError::Content)?;
    let local_store = LocalContentStore::new(pond_path);
    update_manifest(prior_root, uncommitted, local_pond_id, &local_store)
}

fn update_manifest(
    prior_root: ObjectHash,
    uncommitted: Vec<OplogEntry>,
    local_pond_id: &str,
    local_store: &LocalContentStore,
) -> Result<SpineInputs, StewardError> {
    let mut dir_rows: HashMap<String, (i64, Vec<u8>)> = HashMap::new();
    let mut leaf_latest: HashMap<String, OplogEntry> = HashMap::new();
    let mut series_new = HashMap::new();
    for row in uncommitted {
        if row.pond_id != local_pond_id {
            continue;
        }
        let node = row.node_id.to_string();
        match row.file_type {
            EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries => {
                let range = CollapseRange::of(&row);
                if range.merged {
                    return Err(StewardError::DeltaLake(format!(
                        "native series commit for node {node} contains a collapsed range \
                         [{}, {}]; logical series updates must be append-only",
                        range.lo, range.hi
                    )));
                }
                let data = series_row(&row, &node)?;
                let (entry_type, versions) = series_new
                    .entry(node.clone())
                    .or_insert_with(|| (row.file_type, BTreeMap::new()));
                if *entry_type != row.file_type {
                    return Err(StewardError::Content(format!(
                        "series {node} changed type from {entry_type:?} to {:?}",
                        row.file_type
                    )));
                }
                if versions.insert(row.version, data).is_some() {
                    return Err(repeated_live_version(&node, row.version));
                }
            }
            EntryType::DirectoryPhysical => {
                let content = row.content.clone().unwrap_or_default();
                let slot = dir_rows
                    .entry(node)
                    .or_insert((row.version, content.clone()));
                if row.version >= slot.0 {
                    *slot = (row.version, content);
                }
            }
            _ => {
                if leaf_latest
                    .get(&node)
                    .is_none_or(|prior| row.version >= prior.version)
                {
                    let _ = leaf_latest.insert(node, row);
                }
            }
        }
    }

    let mut update = ManifestUpdate::new(ManifestMapEditor::new(Some(prior_root), |hash| {
        local_store.read_string_error(hash)
    }));
    for (node, row) in leaf_latest {
        update.stage_leaf(node, row)?;
    }
    for (node, (kind, versions)) in series_new {
        update.stage_series(node, kind, versions.into_values().collect(), local_store)?;
    }
    update.stage_directories(dir_rows, local_pond_id)?;
    let root_tree_hash = update.rehash_directories()?;
    update.finish(root_tree_hash)
}

struct ManifestUpdate<F: FnMut(ObjectHash) -> Result<Vec<u8>, String>> {
    editor: ManifestMapEditor<F>,
    prior_cache: HashMap<String, Option<ManifestRecord>>,
    mutations: HashMap<String, Option<ManifestRecord>>,
    object_bytes: BTreeMap<ObjectHash, Vec<u8>>,
    introduced_objects: Vec<ObjectDescriptor>,
    pack_bytes: BTreeMap<ObjectHash, Vec<u8>>,
    introduced_packs: Vec<PackDescriptor>,
}

impl<F: FnMut(ObjectHash) -> Result<Vec<u8>, String>> ManifestUpdate<F> {
    fn new(editor: ManifestMapEditor<F>) -> Self {
        Self {
            editor,
            prior_cache: HashMap::new(),
            mutations: HashMap::new(),
            object_bytes: BTreeMap::new(),
            introduced_objects: Vec::new(),
            pack_bytes: BTreeMap::new(),
            introduced_packs: Vec::new(),
        }
    }

    fn stage_leaf(&mut self, node_id: String, row: OplogEntry) -> Result<(), StewardError> {
        let prior = self.prior(&node_id)?;
        let versions = vec![row_version_meta(&row)?];
        let (child_hash, object) = match row.file_type {
            EntryType::FilePhysicalVersion | EntryType::TablePhysicalVersion => {
                let hash = row_blob_hash(row.blake3.as_deref(), row.content.as_deref(), &node_id)?;
                (
                    hash,
                    row.content.map(|bytes| (ContentObjectKind::RawBlob, bytes)),
                )
            }
            EntryType::Symlink => {
                let bytes = row.content.unwrap_or_default();
                (
                    ObjectHash::of_bytes(&bytes),
                    Some((ContentObjectKind::RawBlob, bytes)),
                )
            }
            EntryType::DirectoryDynamic | EntryType::FileDynamic | EntryType::TableDynamic => {
                let factory = row.factory.as_deref().ok_or_else(|| {
                    StewardError::DeltaLake(format!(
                        "dynamic node {node_id} is missing its factory type"
                    ))
                })?;
                let bytes = encode_recipe(factory, row.content.as_deref().unwrap_or(&[]));
                (
                    ObjectHash::of_bytes(&bytes),
                    Some((ContentObjectKind::Recipe, bytes)),
                )
            }
            other => {
                return Err(StewardError::DeltaLake(format!(
                    "unexpected changed leaf type {other:?} for node {node_id}"
                )));
            }
        };
        if let Some((kind, bytes)) = object {
            insert_local_object(
                &mut self.object_bytes,
                &mut self.introduced_objects,
                kind,
                child_hash,
                bytes,
            )?;
        } else {
            self.introduced_objects.push(ObjectDescriptor::new(
                child_hash,
                ContentObjectKind::RawBlob,
            ));
        }
        self.set_leaf(node_id, prior, row.file_type, child_hash, versions)
    }

    fn stage_series(
        &mut self,
        node_id: String,
        entry_type: EntryType,
        appended_versions: Vec<SeriesVersionData>,
        local_store: &LocalContentStore,
    ) -> Result<(), StewardError> {
        let prior = self.prior(&node_id)?;
        if let Some(record) = &prior
            && record.entry.entry_type != entry_type
        {
            return Err(StewardError::Content(format!(
                "series {node_id} changed type from {:?} to {entry_type:?}",
                record.entry.entry_type
            )));
        }
        let prior_manifest = prior
            .as_ref()
            .map(|record| {
                let hash = record.entry.child_hash;
                let bytes = local_store.read(hash)?;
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
            })
            .transpose()?;
        let (manifest, meta) = append_series_manifest(
            entry_type,
            prior_manifest.as_ref(),
            prior
                .as_ref()
                .and_then(|record| record.entry.versions.first()),
            &appended_versions,
        )?;
        let series_hash = manifest.hash();
        insert_local_object(
            &mut self.object_bytes,
            &mut self.introduced_objects,
            ContentObjectKind::SeriesManifest,
            series_hash,
            manifest.encode(),
        )?;
        for version in &appended_versions {
            if version.blob_size == 0 {
                continue;
            }
            match &version.content {
                Some(bytes) => insert_local_object(
                    &mut self.object_bytes,
                    &mut self.introduced_objects,
                    ContentObjectKind::RawBlob,
                    version.blob_hash,
                    bytes.clone(),
                )?,
                None => self.introduced_objects.push(ObjectDescriptor::new(
                    version.blob_hash,
                    ContentObjectKind::RawBlob,
                )),
            }
        }
        let prior_leaf_count = prior_manifest
            .as_ref()
            .map_or(0, SeriesManifest::leaf_count);
        let appended_leaf_count = appended_versions
            .iter()
            .filter(|version| version.logical_leaf_hash.is_some())
            .count();
        if appended_leaf_count > 0 {
            let parent_series_hash = prior_manifest
                .as_ref()
                .filter(|manifest| manifest.leaf_count() > 0)
                .map(|_| {
                    prior
                        .as_ref()
                        .expect("a prior manifest implies a prior record")
                        .entry
                        .child_hash
                });
            let prefix = prior_manifest
                .as_ref()
                .map_or_else(MerkleFrontier::empty, |manifest| {
                    manifest.merkle_frontier().clone()
                });
            let pack = build_series_segment_pack(
                series_hash,
                entry_type,
                &manifest,
                parent_series_hash,
                prior_leaf_count,
                &prefix,
                &appended_versions,
            )?;
            let bytes = pack.encode();
            let pack_hash = ObjectHash::of_bytes(&bytes);
            let _ = self.pack_bytes.insert(pack_hash, bytes);
            self.introduced_packs
                .push(PackDescriptor::new(series_hash, pack_hash));
        }
        self.set_leaf(node_id, prior, entry_type, series_hash, vec![meta])
    }

    fn set_leaf(
        &mut self,
        node_id: String,
        prior: Option<ManifestRecord>,
        entry_type: EntryType,
        hash: ObjectHash,
        versions: Vec<VersionMeta>,
    ) -> Result<(), StewardError> {
        let (parent, name) = prior
            .map(|r| (r.entry.parent_node_id, r.entry.name))
            .unwrap_or_default();
        let entry = ManifestEntry::new(node_id.clone(), parent, name, entry_type, hash, versions);
        let record = ManifestRecord::new(entry, Vec::new()).map_err(StewardError::Content)?;
        let _ = self.mutations.insert(node_id, Some(record));
        Ok(())
    }

    fn stage_directories(
        &mut self,
        dir_rows: HashMap<String, (i64, Vec<u8>)>,
        local_pond_id: &str,
    ) -> Result<(), StewardError> {
        let mut attached = HashSet::new();
        let mut decoded_directories: HashMap<String, Vec<ManifestRecordChild>> = HashMap::new();
        for (directory_id, (_, content)) in &dir_rows {
            let children = local_children(content, local_pond_id)?;
            for child in &children {
                if !attached.insert(child.node_id.clone()) {
                    return Err(StewardError::DeltaLake(format!(
                        "node {} appears in more than one modified directory",
                        child.node_id
                    )));
                }
            }
            let _ = decoded_directories.insert(directory_id.clone(), children);
        }

        for (directory_id, children) in &decoded_directories {
            let current = self.current(directory_id)?;
            let mut entry = current.as_ref().map_or_else(
                || {
                    ManifestEntry::bare(
                        directory_id.clone(),
                        String::new(),
                        String::new(),
                        EntryType::DirectoryPhysical,
                        ObjectHash::of_bytes(&[]),
                    )
                },
                |record| record.entry.clone(),
            );
            entry.entry_type = EntryType::DirectoryPhysical;
            let record =
                ManifestRecord::new(entry, children.clone()).map_err(StewardError::Content)?;
            let _ = self.mutations.insert(directory_id.clone(), Some(record));

            for child in children {
                let current = self.current(&child.node_id)?;
                let current = match current {
                    Some(current) => current,
                    None if child.entry_type == EntryType::DirectoryPhysical => {
                        let bytes = encode_tree(&[]).map_err(StewardError::Content)?;
                        let hash = ObjectHash::of_bytes(&bytes);
                        insert_local_object(
                            &mut self.object_bytes,
                            &mut self.introduced_objects,
                            ContentObjectKind::Tree,
                            hash,
                            bytes,
                        )?;
                        ManifestRecord::new(
                            ManifestEntry::bare(
                                child.node_id.clone(),
                                directory_id.clone(),
                                child.name.clone(),
                                child.entry_type,
                                hash,
                            ),
                            Vec::new(),
                        )
                        .map_err(StewardError::Content)?
                    }
                    None => {
                        return Err(StewardError::DeltaLake(format!(
                            "modified directory {directory_id} references unknown child {}",
                            child.node_id
                        )));
                    }
                };
                let mut updated = current;
                updated.entry.parent_node_id = directory_id.clone();
                updated.entry.name = child.name.clone();
                updated.entry.entry_type = child.entry_type;
                let _ = self.mutations.insert(child.node_id.clone(), Some(updated));
            }
        }

        for (directory_id, children) in &decoded_directories {
            let prior = self.prior(directory_id)?;
            let new_ids = children
                .iter()
                .map(|child| child.node_id.as_str())
                .collect::<HashSet<_>>();
            for prior_child in prior.into_iter().flat_map(|record| record.children) {
                if !new_ids.contains(prior_child.node_id.as_str())
                    && !attached.contains(&prior_child.node_id)
                {
                    self.mark_deleted_subtree(&prior_child.node_id)?;
                }
            }
        }

        Ok(())
    }

    fn rehash_directories(&mut self) -> Result<ObjectHash, StewardError> {
        let mutation_ids = self.mutations.keys().cloned().collect::<Vec<_>>();
        let mut dirty_directories = BTreeSet::new();
        for node_id in mutation_ids {
            let before = self.prior(&node_id)?;
            let after = self.mutations.get(&node_id).cloned().flatten();
            for record in before.iter().chain(after.iter()) {
                if record.entry.entry_type == EntryType::DirectoryPhysical {
                    let _ = dirty_directories.insert(record.entry.node_id.clone());
                }
                let mut parent = record.entry.parent_node_id.clone();
                let mut seen = HashSet::new();
                while !parent.is_empty() && seen.insert(parent.clone()) {
                    let _ = dirty_directories.insert(parent.clone());
                    parent = self
                        .current(&parent)?
                        .or_else(|| self.prior_cache.get(&parent).cloned().flatten())
                        .map(|record| record.entry.parent_node_id)
                        .unwrap_or_default();
                }
            }
        }
        let _ = dirty_directories.insert(ROOT_UUID.to_string());

        let mut depth_cache = HashMap::new();
        let mut dirty_order = Vec::new();
        for node_id in dirty_directories {
            if matches!(self.mutations.get(&node_id), Some(None)) {
                continue;
            }
            let depth = self.directory_depth(&node_id, &mut depth_cache)?;
            dirty_order.push((std::cmp::Reverse(depth), node_id));
        }
        dirty_order.sort_unstable();
        for (_, directory_id) in dirty_order {
            let Some(mut directory) = self.current(&directory_id)? else {
                continue;
            };
            if directory.entry.entry_type != EntryType::DirectoryPhysical {
                continue;
            }
            let mut tree_entries = Vec::with_capacity(directory.children.len());
            for child in &directory.children {
                let child_record = self.current(&child.node_id)?.ok_or_else(|| {
                    StewardError::DeltaLake(format!(
                        "directory {directory_id} references deleted child {}",
                        child.node_id
                    ))
                })?;
                if child_record.entry.parent_node_id != directory_id
                    || child_record.entry.name != child.name
                    || child_record.entry.entry_type != child.entry_type
                {
                    return Err(StewardError::DeltaLake(format!(
                        "directory {directory_id} child identity {} disagrees with its manifest record",
                        child.node_id
                    )));
                }
                tree_entries.push(TreeEntry::new(
                    child.name.clone(),
                    child.entry_type,
                    child_record.entry.child_hash,
                    child_record.entry.versions.clone(),
                ));
            }
            let bytes = encode_tree(&tree_entries).map_err(StewardError::Content)?;
            let tree_hash = ObjectHash::of_bytes(&bytes);
            insert_local_object(
                &mut self.object_bytes,
                &mut self.introduced_objects,
                ContentObjectKind::Tree,
                tree_hash,
                bytes,
            )?;
            directory.entry.child_hash = tree_hash;
            directory.entry.versions.clear();
            let _ = self.mutations.insert(directory_id, Some(directory));
        }

        Ok(self
            .current(ROOT_UUID)?
            .ok_or_else(|| StewardError::DeltaLake("manifest update deleted the root".to_string()))?
            .entry
            .child_hash)
    }

    fn finish(mut self, root_tree_hash: ObjectHash) -> Result<SpineInputs, StewardError> {
        let mut manifest_changes = Vec::new();
        let mut ordered_mutations = std::mem::take(&mut self.mutations)
            .into_iter()
            .collect::<Vec<_>>();
        ordered_mutations.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
        for (node_id, after) in ordered_mutations {
            let before = self.prior(&node_id)?;
            if before == after {
                continue;
            }
            manifest_changes
                .push(ManifestChange::new(before, after.clone()).map_err(StewardError::Content)?);
            match after {
                Some(record) => self.editor.upsert(record).map_err(StewardError::Content)?,
                None => {
                    let removed = self
                        .editor
                        .remove(&node_id)
                        .map_err(StewardError::Content)?;
                    if !removed {
                        return Err(StewardError::DeltaLake(format!(
                            "manifest change deletes absent node {node_id}"
                        )));
                    }
                }
            }
        }
        let (manifest_root, manifest_objects) =
            self.editor.finish().map_err(StewardError::Content)?;
        for (hash, bytes) in manifest_objects {
            insert_local_object(
                &mut self.object_bytes,
                &mut self.introduced_objects,
                ContentObjectKind::ManifestNode,
                hash,
                bytes,
            )?;
        }
        self.introduced_objects.sort_unstable();
        self.introduced_objects.dedup();
        self.introduced_packs.sort_unstable();
        self.introduced_packs.dedup();

        Ok(SpineInputs {
            index_bytes: encode_manifest_root(manifest_root),
            root_tree_hash,
            manifest_root,
            manifest_changes,
            introduced_objects: self.introduced_objects,
            introduced_packs: self.introduced_packs,
            object_bytes: self.object_bytes,
            pack_bytes: self.pack_bytes,
        })
    }

    fn prior(&mut self, node_id: &str) -> Result<Option<ManifestRecord>, StewardError> {
        if let Some(record) = self.prior_cache.get(node_id) {
            return Ok(record.clone());
        }
        let record = self.editor.lookup(node_id).map_err(StewardError::Content)?;
        let _ = self.prior_cache.insert(node_id.to_string(), record.clone());
        Ok(record)
    }

    fn current(&mut self, node_id: &str) -> Result<Option<ManifestRecord>, StewardError> {
        match self.mutations.get(node_id) {
            Some(record) => Ok(record.clone()),
            None => self.prior(node_id),
        }
    }

    fn mark_deleted_subtree(&mut self, node_id: &str) -> Result<(), StewardError> {
        let Some(record) = self.current(node_id)? else {
            return Ok(());
        };
        for child in record.children {
            self.mark_deleted_subtree(&child.node_id)?;
        }
        let _ = self.mutations.insert(node_id.to_string(), None);
        Ok(())
    }

    fn directory_depth(
        &mut self,
        node_id: &str,
        depth_cache: &mut HashMap<String, usize>,
    ) -> Result<usize, StewardError> {
        let mut path = Vec::new();
        let mut seen = HashSet::new();
        let mut current = node_id.to_owned();
        let mut depth = loop {
            if current == ROOT_UUID {
                break 0;
            }
            if let Some(depth) = depth_cache.get(&current) {
                break *depth;
            }
            if !seen.insert(current.clone()) {
                return Err(StewardError::Content(format!(
                    "cycle in manifest ancestry at {current}"
                )));
            }
            let record = self.current(&current)?.ok_or_else(|| {
                StewardError::Content(format!("missing manifest ancestor {current} for {node_id}"))
            })?;
            if record.entry.parent_node_id.is_empty() {
                return Err(StewardError::Content(format!(
                    "non-root manifest node {current} has no parent"
                )));
            }
            path.push(current);
            current = record.entry.parent_node_id;
        };
        for node in path.into_iter().rev() {
            depth += 1;
            let _ = depth_cache.insert(node, depth);
        }
        Ok(depth)
    }
}

fn insert_local_object(
    object_bytes: &mut BTreeMap<ObjectHash, Vec<u8>>,
    descriptors: &mut Vec<ObjectDescriptor>,
    kind: ContentObjectKind,
    hash: ObjectHash,
    bytes: Vec<u8>,
) -> Result<(), StewardError> {
    let actual = ObjectHash::of_bytes(&bytes);
    if actual != hash {
        return Err(StewardError::Content(format!(
            "local {} object hashes to {}, expected {}",
            kind.as_str(),
            actual,
            hash
        )));
    }
    if let Some(existing) = object_bytes.insert(hash, bytes.clone())
        && existing != bytes
    {
        return Err(StewardError::Content(format!(
            "two local objects claim hash {} with different bytes",
            hash
        )));
    }
    descriptors.push(ObjectDescriptor::new(hash, kind));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::content_tree::{fold_rows, node_manifest_records};
    use sync_store::content::build_manifest_map;

    #[test]
    fn directory_order_propagates_manifest_read_failure() {
        let editor = ManifestMapEditor::new(Some(ObjectHash::of_bytes(b"root")), |_| {
            Err("unavailable manifest node".into())
        });
        let error = ManifestUpdate::new(editor)
            .directory_depth("child", &mut HashMap::new())
            .unwrap_err();
        assert!(
            error.to_string().contains("unavailable manifest node"),
            "{error}"
        );
    }

    #[test]
    fn incremental_leafless_series_matches_full_roots_across_commits() {
        use tinyfs::{DirectoryEntry, FileID};
        use tlogfs::schema::encode_directory_entries;

        let pond = tinyfs::local_pond_uuid();
        let pond_id = pond.to_string();
        let root = FileID::root_for(pond);
        for kind in [
            EntryType::TablePhysicalSeries,
            EntryType::FilePhysicalSeries,
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let store = LocalContentStore::new(tmp.path());
            let series = FileID::new_in_partition(root.part_id(), kind, pond);
            let mut rows = vec![OplogEntry::new_inline(root, 1, 1, Vec::new(), 1)];
            let full = |rows| {
                let tree = fold_rows(rows, &pond_id, None).unwrap();
                let (manifest, objects) =
                    build_manifest_map(&node_manifest_records(&tree).unwrap()).unwrap();
                (tree.root_tree_hash, manifest, objects)
            };
            let (_, mut base, objects) = full(rows.clone());
            store.put_batch(&objects).unwrap();
            let children = encode_directory_entries(&[DirectoryEntry::new(
                "series".into(),
                series.node_id(),
                kind,
                2,
            )])
            .unwrap();
            for change in [
                vec![
                    OplogEntry::new_inline(root, 2, 2, children, 2),
                    OplogEntry::new_small_file(series, 2, 1, Vec::new(), 2),
                ],
                vec![OplogEntry::new_small_file(series, 3, 2, Vec::new(), 3)],
            ] {
                rows.extend_from_slice(&change);
                let updated = update_manifest(base, change, &pond_id, &store).unwrap();
                let (tree, manifest, _) = full(rows.clone());
                assert_eq!(
                    (updated.root_tree_hash, updated.manifest_root),
                    (tree, manifest),
                    "{kind:?}"
                );
                store.put_batch(&updated.object_bytes).unwrap();
                base = updated.manifest_root;
            }
        }
    }
}
