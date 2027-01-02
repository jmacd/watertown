// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Per-version Parquet sidecar caches.
//!
//! Both [`crate::format_cache`] and [`crate::partial_aggregate_cache`] maintain the same
//! thing: a directory holding one Parquet sidecar per *version* of a node,
//! keyed by the version's content hash, written once and reused until the node
//! changes. That shape was copy-pasted rather than named, and the cost was a
//! silent corruption -- when the double-counting fix landed in one copy it
//! could not reach the other (testsuite 731 vs 733).
//!
//! This module names it once. The design goal is that the bug class is not
//! merely fixed but *unwritable*, via three barriers:
//!
//! 1. [`LiveVersions`] -- a version list is not a bare `Vec`; it is a
//!    node-scoped set that its constructor documents as live. "Did the caller
//!    pass the right list?" becomes a type question rather than a review one.
//!
//! 2. [`SidecarDir::reconcile`] -- reconciliation both ADDS missing sidecars
//!    and REMOVES stale ones, so the directory is a pure projection of the live
//!    set. Caches that only ever add are how a superseded version's sidecar
//!    survives to be read a second time.
//!
//! 3. [`CachedSet`] -- the only route to a `TableProvider`. It names its files
//!    explicitly and can only be obtained from a [`LiveVersions`]. There is
//!    deliberately no `fn(&Path) -> TableProvider` in this module, because
//!    every instance of the bug has been exactly that function.
//!
//! Barriers 2 and 3 are independent on purpose: with reconciliation alone a
//! stray directory listing would still be correct, and with explicit paths
//! alone the disk would still leak.
//!
//! ## Why collapse breaks the naive version
//!
//! Before version collapse these two sets were always equal:
//!
//! > {every sidecar ever written} == {sidecars of currently live versions}
//!
//! Collapse merges a run of versions into one new version that *stands in for*
//! them without deleting them, so the equality no longer holds. A cache that
//! lists its directory then returns both the merged sidecar and the superseded
//! ones it replaces -- double-counting every row in the collapsed window, and
//! again on each later collapse.

use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use futures::{Stream, StreamExt};
use parquet::arrow::AsyncArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use tinyfs::{FileID, FileVersionInfo, ProviderContext};

mod summary;
pub use crate::cache_identity::Recipe;
pub use summary::{Fold, SummaryWork, incremental_table_summary, table_summary};
pub(crate) use summary::{saved_sql_schema, table_leaf_summary};

type Result<T> = std::result::Result<T, crate::error::Error>;

/// A batch stream of the shape both caches write.
pub type BatchStream =
    Pin<Box<dyn Stream<Item = std::result::Result<RecordBatch, crate::error::Error>> + Send>>;

/// The set of versions of one node that are currently **live** -- i.e. not
/// superseded by a collapse run.
///
/// Exists so that "these are the live versions" is carried by the type rather
/// than assumed. Every cache entry point takes this instead of a bare slice,
/// which is what stops a historical or unfiltered list from reaching a cache.
///
/// The live set is decided in tlogfs (`live_series_entries`) and surfaces here
/// through `list_file_versions`; this type does not re-derive it, it only
/// prevents an arbitrary `Vec` from being mistaken for it.
#[derive(Debug, Clone)]
pub struct LiveVersions {
    node_id: tinyfs::NodeID,
    versions: Vec<FileVersionInfo>,
}

impl LiveVersions {
    /// Complete raw membership is shared across query plans. A selected
    /// suffix, a format projection and a latest-version probe never fill it.
    pub(crate) async fn load(context: &ProviderContext, id: FileID) -> tinyfs::Result<Arc<Self>> {
        Ok(Self::load_many(context, &[id]).await?.remove(0))
    }

    pub(crate) async fn load_many(
        context: &ProviderContext,
        ids: &[FileID],
    ) -> tinyfs::Result<Vec<Arc<Self>>> {
        let state = context.persistence.coherence_state();
        let generation = state.as_ref().map(|state| state.generation());
        let key = |id: FileID| format!("live-versions:{id}");
        let mut found = std::collections::HashMap::new();
        let mut missing = Vec::new();
        for &id in ids {
            if let std::collections::hash_map::Entry::Vacant(slot) = found.entry(id) {
                let known = generation.and_then(|_| context.get_transaction_memo::<Self>(&key(id)));
                if known.is_none() {
                    missing.push(id);
                }
                _ = slot.insert(known);
            }
        }
        let lists = match missing.as_slice() {
            [] => Vec::new(),
            [id] => vec![context.persistence.list_file_versions(*id).await?],
            ids => context.persistence.list_files_versions(ids).await?,
        };
        if lists.len() != missing.len() {
            return Err(tinyfs::Error::Other(format!(
                "received {} version lists for {} files",
                lists.len(),
                missing.len()
            )));
        }
        for (id, versions) in missing.into_iter().zip(lists) {
            let live = Arc::new(Self::from_persistence(id.node_id(), versions));
            if generation.is_some() {
                context.set_transaction_memo_at(key(id), live.clone(), generation)?;
            }
            _ = found.insert(id, Some(live));
        }
        if let Some((state, generation)) = state.zip(generation) {
            state.ensure_generation(generation)?;
        }
        Ok(ids
            .iter()
            .map(|id| found[id].as_ref().expect("listed once").clone())
            .collect())
    }

    pub(crate) fn into_versions(self) -> Vec<FileVersionInfo> {
        self.versions
    }

    /// Build from the result of a `list_file_versions` call.
    ///
    /// For reconciliation, `versions` must include every live version that
    /// requires a sidecar for this format, not a query-pruned or remembered subset.
    /// Pruning for a query's bounds happens later, in [`SidecarDir::cached_set`],
    /// so that reconciliation still sees the whole live set and does not delete
    /// sidecars merely because this query did not need them.
    #[must_use]
    pub fn from_persistence(node_id: tinyfs::NodeID, versions: Vec<FileVersionInfo>) -> Self {
        Self { node_id, versions }
    }

    #[must_use]
    pub fn node_id(&self) -> &tinyfs::NodeID {
        &self.node_id
    }

    #[must_use]
    pub fn as_slice(&self) -> &[FileVersionInfo] {
        &self.versions
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.versions.is_empty()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.versions.len()
    }
}

/// How sidecar files are named within a directory.
///
/// The distinction is load-bearing for deletion: in a [`Self::NodeScoped`]
/// directory, files belonging to *other* nodes are legitimately present, so
/// reconciliation must never treat them as stale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SidecarNaming {
    /// `v{version}_{key}.parquet`. The directory belongs to a single node, so
    /// every Parquet in it is that node's.
    NodeOwned,
    /// `{node_id}_v{version}_{key}.parquet`. The directory is shared by every
    /// node a pattern matched -- one rotated log file per node, each with its
    /// own versions.
    NodeScoped,
}

/// Cache key for a version: its blake3 content hash, or -- for dynamic inputs
/// that carry no blake3 -- the node's short id, which is itself content
/// derived (e.g. a git blob OID).
#[must_use]
fn version_key(node_id: &tinyfs::NodeID, version: &FileVersionInfo) -> String {
    match version.blake3.as_deref() {
        Some(hash) => hash.to_string(),
        None => node_id.to_short_string(),
    }
}

/// A directory of per-version Parquet sidecars.
#[derive(Debug, Clone)]
pub struct SidecarDir {
    dir: PathBuf,
    naming: SidecarNaming,
}

/// What [`SidecarDir::reconcile`] found and did.
#[derive(Debug, Default)]
pub struct Reconciliation {
    /// Live versions with no sidecar yet; the caller must write these.
    pub missing: Vec<FileVersionInfo>,
    /// Sidecars deleted because their version is no longer live.
    pub removed: Vec<PathBuf>,
}

impl SidecarDir {
    #[must_use]
    pub fn new(dir: PathBuf, naming: SidecarNaming) -> Self {
        Self { dir, naming }
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// Path of one version's sidecar.
    #[must_use]
    pub fn sidecar_path(&self, node_id: &tinyfs::NodeID, version: &FileVersionInfo) -> PathBuf {
        // One sidecar per live record: a repeated record is a separate
        // member of the scan, not a second reference to the same file.
        let key = format!(
            "{}{}",
            version_key(node_id, version),
            version.occurrence_suffix()
        );
        let name = match self.naming {
            SidecarNaming::NodeOwned => format!("v{}_{}.parquet", version.version, key),
            SidecarNaming::NodeScoped => {
                format!("{}_v{}_{}.parquet", node_id, version.version, key)
            }
        };
        self.dir.join(name)
    }

    /// Whether `path` is a sidecar this node owns.
    ///
    /// For [`SidecarNaming::NodeScoped`] this is the guard that keeps
    /// reconciliation from deleting a sibling node's sidecars out of a shared
    /// directory.
    fn owned_by(&self, node_id: &tinyfs::NodeID, path: &Path) -> bool {
        if path.extension().and_then(|e| e.to_str()) != Some("parquet") {
            return false; // ignore .tmp and anything else
        }
        match self.naming {
            SidecarNaming::NodeOwned => true,
            SidecarNaming::NodeScoped => path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with(&format!("{}_v", node_id))),
        }
    }

    /// Live versions that have no sidecar on disk yet.
    #[must_use]
    pub fn missing(&self, live: &LiveVersions) -> Vec<FileVersionInfo> {
        live.as_slice()
            .iter()
            .filter(|v| !self.sidecar_path(live.node_id(), v).exists())
            .cloned()
            .collect()
    }

    /// Sidecars of this node that no longer correspond to a live version.
    ///
    /// After a version collapse these are the superseded versions' sidecars:
    /// still on disk, no longer part of the series, and counted a second time
    /// by anything that lists the directory.
    pub fn stale(&self, live: &LiveVersions) -> Result<Vec<PathBuf>> {
        if !self.dir.exists() {
            return Ok(Vec::new());
        }
        let keep: std::collections::HashSet<PathBuf> = live
            .as_slice()
            .iter()
            .map(|v| self.sidecar_path(live.node_id(), v))
            .collect();

        let mut stale = Vec::new();
        for entry in std::fs::read_dir(&self.dir).map_err(crate::error::Error::Io)? {
            let path = entry.map_err(crate::error::Error::Io)?.path();
            if self.owned_by(live.node_id(), &path) && !keep.contains(&path) {
                stale.push(path);
            }
        }
        stale.sort();
        Ok(stale)
    }

    /// Make the directory a projection of `live`: delete this node's stale
    /// sidecars and report which live versions still need writing.
    ///
    /// Deleting is safe because a sidecar is derived data, regenerable from the
    /// source version. Doing it here rather than leaving it to a separate
    /// sweep is the point: a cache that only adds silently accumulates the
    /// superseded sidecars that produce double-counted reads.
    ///
    /// Reconciliation runs on the read path, and reads do not take the pond's
    /// write lock, so two readers can reconcile the same shared directory at
    /// once. A stale sidecar already removed by the other one satisfies this
    /// one's post-condition, so `NotFound` is success, not failure -- the same
    /// tolerance the write path gets from its tmp-file-and-rename.
    pub fn reconcile(&self, live: &LiveVersions) -> Result<Reconciliation> {
        let mut removed = Vec::new();
        for path in self.stale(live)? {
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    log::debug!("[SWEEP] sidecar cache: removed stale {}", path.display());
                    removed.push(path);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    log::debug!(
                        "[SWEEP] sidecar cache: stale {} already removed concurrently",
                        path.display()
                    );
                }
                Err(e) => return Err(crate::error::Error::Io(e)),
            }
        }
        Ok(Reconciliation {
            missing: self.missing(live),
            removed,
        })
    }

    /// The live versions' sidecars that exist on disk, as an explicit file set.
    ///
    /// `retain` prunes for a query's bounds; it does not affect what
    /// [`Self::reconcile`] considers live.
    #[must_use]
    pub fn cached_set(
        &self,
        live: &LiveVersions,
        mut retain: impl FnMut(&FileVersionInfo) -> bool,
    ) -> CachedSet {
        let (files, missing) = live
            .as_slice()
            .iter()
            .filter(|v| retain(v))
            .map(|v| self.sidecar_path(live.node_id(), v))
            .partition(|p| p.exists());
        CachedSet {
            files,
            missing,
            schema_files: live
                .as_slice()
                .iter()
                .map(|v| self.sidecar_path(live.node_id(), v))
                .collect(),
            empty_schema: None,
        }
    }

    /// Write one version's sidecar, streaming batches to disk.
    ///
    /// Atomic (`.tmp` then rename), so a crash never leaves a truncated file
    /// that a later run would mistake for a complete cached version.
    pub async fn write_sidecar(
        &self,
        node_id: &tinyfs::NodeID,
        version: &FileVersionInfo,
        schema: SchemaRef,
        stream: BatchStream,
    ) -> Result<PathBuf> {
        tokio::fs::create_dir_all(&self.dir).await?;
        let final_path = self.sidecar_path(node_id, version);
        // The sidecar's identity is its filename (node, version, blake3 of the
        // SOURCE), so the digest of the written Parquet is not recorded here.
        let _digest = write_parquet_atomic(&final_path, schema, stream).await?;
        log::debug!("[SAVE] sidecar cache: wrote {}", final_path.display());
        Ok(final_path)
    }
}

/// An explicit set of cached Parquet files for a node's live versions.
///
/// The only way to reach a `TableProvider` in this module. It carries file
/// paths, never a directory to list, so a superseded version's sidecar cannot
/// re-enter a read.
#[derive(Debug, Clone)]
pub struct CachedSet {
    files: Vec<PathBuf>,
    /// Live versions that were retained by the caller's predicate but whose
    /// sidecar is not on disk. Silently reading fewer rows is never correct, so
    /// this is reported rather than dropped; see [`CachedSet::missing`].
    missing: Vec<PathBuf>,
    /// Every query-selected live sidecar, before row pruning. Explicit paths
    /// exclude superseded versions and other nodes even for an empty scan.
    schema_files: Vec<PathBuf>,
    /// Schema of a proven rowless member when no sidecars supply a schema.
    /// Within a single format this must be a subset of every populated schema.
    empty_schema: Option<SchemaRef>,
}

impl CachedSet {
    #[must_use]
    pub fn files(&self) -> &[PathBuf] {
        &self.files
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// Retained live versions with no sidecar on disk.
    ///
    /// Normally empty: the caller caches every live version before reading. It
    /// is non-empty when a concurrent reconciler deleted a sidecar this reader
    /// still considers live (neither takes a lock), and it matters because a
    /// caller that RECORDS what it read -- the partial-aggregate manifest names the live
    /// source digests it covered -- would otherwise publish coverage it does not
    /// have, and then reuse that undercount forever because the record agrees
    /// with itself.
    #[must_use]
    pub fn missing(&self) -> &[PathBuf] {
        &self.missing
    }

    /// Absorb another node's cached set.
    ///
    /// A [`SidecarNaming::NodeScoped`] directory is read as one table spanning
    /// every source node, so the read side unions the per-node sets rather than
    /// listing the directory. Each set is still derived from its own node's
    /// live versions, which is what keeps a superseded sidecar out.
    pub fn extend(&mut self, other: CachedSet) {
        self.files.extend(other.files);
        self.missing.extend(other.missing);
        self.schema_files.extend(other.schema_files);
        if self.empty_schema.is_none() {
            self.empty_schema = other.empty_schema;
        }
    }

    /// An empty set with no schema members yet.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            files: Vec::new(),
            missing: Vec::new(),
            schema_files: Vec::new(),
            empty_schema: None,
        }
    }

    pub(crate) fn empty_with_schema(schema: SchemaRef) -> Self {
        Self {
            empty_schema: Some(schema),
            ..Self::empty()
        }
    }

    /// Build a `ListingTable` over exactly these files.
    ///
    /// Schemas are merged across all query-selected live versions, independent
    /// of row bounds, so columns remain available and NULL-filled when their
    /// only occurrences are in pruned versions. Superseded and unselected
    /// versions contribute neither rows nor schemas.
    pub async fn table_provider(&self) -> Result<Arc<dyn TableProvider>> {
        self.scan_members(self.schema().await?, 0..self.files.len())
    }

    pub(crate) async fn schema(&self) -> Result<SchemaRef> {
        match &self.empty_schema {
            Some(schema) if self.schema_files.is_empty() => Ok(schema.clone()),
            _ => cached_parquet_schema(&self.schema_files).await,
        }
    }

    pub(crate) fn scan_members(
        &self,
        merged_schema: SchemaRef,
        members: impl IntoIterator<Item = usize>,
    ) -> Result<Arc<dyn TableProvider>> {
        let paths = members
            .into_iter()
            .map(|i| ListingTableUrl::parse(format!("file://{}", self.files[i].display())))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        if paths.is_empty() {
            // Everything pruned: retain the full live schema without scanning
            // rows or admitting stale files from the cache directory.
            let table = datafusion::datasource::MemTable::try_new(merged_schema, vec![vec![]])?;
            return Ok(Arc::new(table));
        }

        let listing_options =
            ListingOptions::new(Arc::new(ParquetFormat::default())).with_file_extension(".parquet");
        let config = ListingTableConfig::new_with_multi_paths(paths)
            .with_listing_options(listing_options)
            .with_schema(merged_schema);
        Ok(Arc::new(ListingTable::try_new(config)?))
    }
}

const SCHEMA_INDEX: &str = "schemas-0002.json";
/// Earlier index formats, removed when the current index is written.
const LEGACY_SCHEMA_INDEXES: [&str; 1] = ["schemas-0001.json"];

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SchemaIndex {
    files: BTreeMap<String, SchemaIndexEntry>,
    schemas: BTreeMap<String, Vec<u8>>,
}

/// A sidecar's schema fingerprint, valid only while the file's size and
/// modification time are unchanged.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct SchemaIndexEntry {
    fingerprint: String,
    size: u64,
    modified_ns: i128,
}

fn modified_ns(metadata: &std::fs::Metadata, path: &Path) -> Result<i128> {
    let modified = metadata.modified()?;
    let ns = match modified.duration_since(std::time::UNIX_EPOCH) {
        Ok(after) => i128::try_from(after.as_nanos()),
        Err(before) => i128::try_from(before.duration().as_nanos()).map(|ns| -ns),
    };
    ns.map_err(|_| {
        crate::error::Error::Arrow(format!(
            "Modification time of '{}' is out of range",
            path.display()
        ))
    })
}

/// Schema metadata is disposable, but membership always comes from the caller.
/// An absent index is reconstructed; a present but invalid index is an error.
///
/// Concurrent readers may each rewrite the index. Publication is atomic, so a
/// lost update only costs a later footer read, never a wrong schema.
async fn cached_parquet_schema(files: &[PathBuf]) -> Result<SchemaRef> {
    let mut directories = BTreeMap::<PathBuf, Vec<&Path>>::new();
    for file in files {
        directories
            .entry(file.parent().expect("sidecar has parent").to_path_buf())
            .or_default()
            .push(file);
    }
    let mut schemas = BTreeMap::<String, Schema>::new();
    let mut schema_order = Vec::new();
    for (directory, files) in directories {
        let index_path = directory.join(SCHEMA_INDEX);
        let mut index: SchemaIndex = match tokio::fs::read(&index_path).await {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| {
                crate::error::Error::Arrow(format!(
                    "Invalid schema index '{}': {error}",
                    index_path.display()
                ))
            })?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => SchemaIndex::default(),
            Err(error) => return Err(error.into()),
        };
        let mut changed = false;
        let mut members = BTreeSet::new();
        for path in files {
            // A schema hit must not hide a missing live sidecar, even when its
            // rows were pruned or another member has the same schema.
            let metadata = tokio::fs::metadata(path).await?;
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| {
                    crate::error::Error::Arrow(format!(
                        "Invalid schema member path '{}'",
                        path.display()
                    ))
                })?;
            _ = members.insert(name.to_owned());
            let size = metadata.len();
            let modified_ns = modified_ns(&metadata, path)?;
            let fingerprint = match index.files.get(name) {
                Some(entry) if entry.size == size && entry.modified_ns == modified_ns => {
                    entry.fingerprint.clone()
                }
                _ => {
                    let schema = read_parquet_schema(path).await?;
                    let mut writer = arrow::ipc::writer::StreamWriter::try_new(Vec::new(), &schema)
                        .map_err(|error| crate::error::Error::Arrow(error.to_string()))?;
                    writer
                        .finish()
                        .map_err(|error| crate::error::Error::Arrow(error.to_string()))?;
                    let bytes = writer
                        .into_inner()
                        .map_err(|error| crate::error::Error::Arrow(error.to_string()))?;
                    let fingerprint = blake3::hash(&bytes).to_hex().to_string();
                    _ = index.schemas.insert(fingerprint.clone(), bytes);
                    _ = index.files.insert(
                        name.to_owned(),
                        SchemaIndexEntry {
                            fingerprint: fingerprint.clone(),
                            size,
                            modified_ns,
                        },
                    );
                    changed = true;
                    fingerprint
                }
            };
            if let std::collections::btree_map::Entry::Vacant(entry) = schemas.entry(fingerprint) {
                let fingerprint = entry.key();
                let bytes = index.schemas.get(fingerprint).ok_or_else(|| {
                    crate::error::Error::Arrow(format!(
                        "Schema index '{}' is missing schema {fingerprint}",
                        index_path.display()
                    ))
                })?;
                if blake3::hash(bytes).to_hex().as_str() != fingerprint.as_str() {
                    return Err(crate::error::Error::Arrow(format!(
                        "Schema index '{}' has invalid schema digest {fingerprint}",
                        index_path.display()
                    )));
                }
                let reader =
                    arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
                        .map_err(|error| crate::error::Error::Arrow(error.to_string()))?;
                schema_order.push(fingerprint.clone());
                _ = entry.insert(reader.schema().as_ref().clone());
            }
        }
        if changed {
            // Prune only when already writing: entries for other members are
            // harmless and checking them would stat every sidecar per read.
            let mut stale = Vec::new();
            for name in index.files.keys().filter(|name| !members.contains(*name)) {
                if !tokio::fs::try_exists(directory.join(name)).await? {
                    stale.push(name.clone());
                }
            }
            for name in stale {
                _ = index.files.remove(&name);
            }
            let live: BTreeSet<_> = index
                .files
                .values()
                .map(|entry| &entry.fingerprint)
                .collect();
            index
                .schemas
                .retain(|fingerprint, _| live.contains(fingerprint));
            write_cache_json(&index_path, &index).await?;
            for legacy in LEGACY_SCHEMA_INDEXES {
                match tokio::fs::remove_file(directory.join(legacy)).await {
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(error.into());
                    }
                    _ => {}
                }
            }
        }
    }
    if schemas.is_empty() {
        return Err(crate::error::Error::Arrow(
            "No live cached Parquet schema members".to_owned(),
        ));
    }
    Ok(Arc::new(
        Schema::try_merge(
            schema_order
                .into_iter()
                .map(|fingerprint| schemas.remove(&fingerprint).expect("recorded schema")),
        )
        .map_err(|error| crate::error::Error::Arrow(error.to_string()))?,
    ))
}

/// Publish shared derived-cache metadata without exposing a partial document.
pub(crate) async fn write_cache_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|error| {
        crate::error::Error::Arrow(format!("Serialize cache '{}': {error}", path.display()))
    })?;
    write_cache_bytes(path, &bytes).await
}

pub(crate) async fn write_cache_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let temporary = path.with_extension(format!("tmp-{}", uuid7::uuid7()));
    let result = async {
        tokio::fs::write(&temporary, bytes).await?;
        tokio::fs::rename(&temporary, path).await
    }
    .await;
    if let Err(error) = result {
        match tokio::fs::remove_file(&temporary).await {
            Ok(()) => {}
            Err(cleanup) if cleanup.kind() == std::io::ErrorKind::NotFound => {}
            Err(cleanup) => log::error!(
                "Failed to clean cache temporary '{}': {cleanup}",
                temporary.display()
            ),
        }
        return Err(error.into());
    }
    Ok(())
}

/// Stream `stream` into a Parquet file at `path` atomically (tmp + rename), and
/// return the blake3 digest of the bytes written.
/// Schema-declared encoding policies are enforced before publication.
///
/// The single Parquet writer for every on-disk cache in this crate: the
/// per-version sidecars, and the partial-aggregate cache's sealed runs and its
/// hot file. They had
/// diverged into two byte-identical copies differing only in whether the digest
/// was returned, which is the shape of duplication that later drifts apart.
/// Callers with nothing to record simply drop the digest.
pub async fn write_parquet_atomic(
    path: &Path,
    schema: SchemaRef,
    mut stream: BatchStream,
) -> Result<String> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    // Deliberately NOT `{stem}.parquet.tmp`: a partial write must not end in
    // `.parquet`, or a `ListingTable` filtering on that extension would scan it.
    let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
    let props = utilities::parquet_policy::writer_properties(
        &schema,
        WriterProperties::builder()
            .set_compression(Compression::ZSTD(parquet::basic::ZstdLevel::default())),
    )
    .map_err(|e| crate::error::Error::Arrow(e.to_string()))?;
    let file = tokio::fs::File::create(&tmp_path).await?;
    let mut writer = AsyncArrowWriter::try_new(file, schema.clone(), Some(props))
        .map_err(|e| crate::error::Error::Arrow(e.to_string()))?;

    while let Some(batch) = stream.next().await {
        let batch = batch?;
        utilities::parquet_policy::validate_batch(&batch)
            .map_err(|e| crate::error::Error::Arrow(e.to_string()))?;
        writer
            .write(&batch)
            .await
            .map_err(|e| crate::error::Error::Arrow(e.to_string()))?;
    }
    let metadata = writer
        .close()
        .await
        .map_err(|e| crate::error::Error::Arrow(e.to_string()))?;
    utilities::parquet_policy::validate_metadata(&schema, &metadata)
        .map_err(|e| crate::error::Error::Arrow(e.to_string()))?;

    // Digest the temp file, before the rename publishes it.
    let digest = file_blake3(&tmp_path)?;
    tokio::fs::rename(&tmp_path, path).await?;
    Ok(digest)
}

/// Hex blake3 digest of a file's bytes.
pub fn file_blake3(path: &Path) -> Result<String> {
    let mut hasher = blake3::Hasher::new();
    let mut file = std::fs::File::open(path).map_err(crate::error::Error::Io)?;
    let _copied = std::io::copy(&mut file, &mut hasher).map_err(crate::error::Error::Io)?;
    Ok(hasher.finalize().to_hex().to_string())
}

/// Read and merge the Arrow schemas of an explicit list of Parquet files.
///
/// When `files` is empty there is no live sidecar to describe the data, so fall
/// back to whatever `fallback_dir` holds -- the caller still needs a usable
/// schema for an empty table.
pub async fn merge_parquet_schemas(files: &[PathBuf], fallback_dir: &Path) -> Result<SchemaRef> {
    let fallback_dirs = [fallback_dir.to_path_buf()];
    merge_parquet_schemas_with_fallback_dirs(files, &fallback_dirs).await
}

async fn merge_parquet_schemas_with_fallback_dirs(
    files: &[PathBuf],
    fallback_dirs: &[PathBuf],
) -> Result<SchemaRef> {
    let mut schemas = Vec::with_capacity(files.len());
    for path in files {
        schemas.push(read_parquet_schema(path).await?);
    }
    if schemas.is_empty() {
        for fallback_dir in fallback_dirs {
            schemas.extend(read_parquet_schemas_in_dir(fallback_dir).await?);
        }
    }
    if schemas.is_empty() {
        return Err(crate::error::Error::Arrow(format!(
            "No cached parquet files found in schema fallback directories: {}",
            fallback_dirs
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    Ok(Arc::new(Schema::try_merge(schemas).map_err(|e| {
        crate::error::Error::Arrow(format!("Failed to merge parquet schemas: {e}"))
    })?))
}

/// Read the schemas of every `.parquet` directly under `dir`.
///
/// Private, and deliberately so: this is schema RECOVERY for the case where no
/// live member exists to describe the data, never a way to decide which files a
/// read scans. The last directory-shaped reader (the symlink glob dir) is gone;
/// keeping this unexported is what stops another one appearing.
async fn read_parquet_schemas_in_dir(dir: &Path) -> Result<Vec<Schema>> {
    let mut schemas = Vec::new();
    if dir.exists() {
        let mut entries = tokio::fs::read_dir(dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) == Some("parquet") {
                schemas.push(read_parquet_schema(&path).await?);
            }
        }
    }
    Ok(schemas)
}

async fn read_parquet_schema(path: &Path) -> Result<Schema> {
    #[cfg(test)]
    let _ = SCHEMA_FOOTER_READS.try_with(|reads| reads.set(reads.get() + 1));
    let file = tokio::fs::File::open(path).await?;
    let reader = parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder::new(file)
        .await
        .map_err(|e| {
            crate::error::Error::Arrow(format!(
                "Failed to read parquet metadata from '{}': {e}",
                path.display()
            ))
        })?;
    Ok(reader.schema().as_ref().clone())
}

#[cfg(test)]
tokio::task_local! {
    static SCHEMA_FOOTER_READS: std::cell::Cell<usize>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use tinyfs::EntryType;
    use utilities::parquet_policy::{
        self, DICTIONARY_V1, MAX_ROW_GROUP_ROWS, MAX_VALUE_BYTES, POLICY_KEY,
    };

    fn dictionary_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("page_uri", DataType::Utf8, false).with_metadata(
                std::collections::HashMap::from([(POLICY_KEY.into(), DICTIONARY_V1.into())]),
            ),
        ]))
    }

    #[tokio::test]
    async fn bounded_schema_discovery_reuses_metadata_across_fresh_contexts() {
        SCHEMA_FOOTER_READS
            .scope(std::cell::Cell::new(0), async {
                let tmp = tempfile::tempdir().unwrap();
                let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
                let schema = dictionary_schema();
                let mut versions = Vec::new();
                for count in [1, 16, 128] {
                    let added = count - versions.len();
                    while versions.len() < count {
                        let number = versions.len() as u64 + 1;
                        let version = version(number, Some(&format!("content-{number}")));
                        let batch = RecordBatch::try_new(
                            schema.clone(),
                            vec![Arc::new(StringArray::from(vec!["/page"]))],
                        )
                        .unwrap();
                        _ = dir
                            .write_sidecar(
                                &node(1),
                                &version,
                                schema.clone(),
                                Box::pin(futures::stream::iter([Ok(batch)])),
                            )
                            .await
                            .unwrap();
                        versions.push(version);
                    }
                    let live = LiveVersions::from_persistence(node(1), versions.clone());
                    SCHEMA_FOOTER_READS.with(|reads| reads.set(0));
                    let table = dir
                        .cached_set(&live, |_| false)
                        .table_provider()
                        .await
                        .unwrap();
                    assert_eq!(table.schema(), schema);
                    assert_eq!(
                        SCHEMA_FOOTER_READS.with(std::cell::Cell::get),
                        added,
                        "only newly encountered schemas require footer discovery"
                    );
                    SCHEMA_FOOTER_READS.with(|reads| reads.set(0));
                    for _ in 0..2 {
                        let reopened =
                            SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
                        let table = reopened
                            .cached_set(&live, |_| false)
                            .table_provider()
                            .await
                            .unwrap();
                        let session = datafusion::prelude::SessionContext::new();
                        assert!(
                            session
                                .read_table(table)
                                .unwrap()
                                .collect()
                                .await
                                .unwrap()
                                .is_empty()
                        );
                    }
                    assert_eq!(SCHEMA_FOOTER_READS.with(std::cell::Cell::get), 0);
                }

                std::fs::remove_file(tmp.path().join(SCHEMA_INDEX)).unwrap();
                SCHEMA_FOOTER_READS.with(|reads| reads.set(0));
                let live = LiveVersions::from_persistence(node(1), versions.clone());
                _ = dir
                    .cached_set(&live, |_| false)
                    .table_provider()
                    .await
                    .unwrap();
                assert_eq!(
                    SCHEMA_FOOTER_READS.with(std::cell::Cell::get),
                    versions.len(),
                    "a discarded index is reconstructible from exact live sidecars"
                );
                std::fs::remove_file(dir.sidecar_path(&node(1), &versions[0])).unwrap();
                assert!(
                    dir.cached_set(&live, |_| false)
                        .table_provider()
                        .await
                        .is_err(),
                    "a warm index must not hide a missing schema member"
                );
                std::fs::write(tmp.path().join(SCHEMA_INDEX), b"broken").unwrap();
                assert!(
                    dir.cached_set(&live, |_| false)
                        .table_provider()
                        .await
                        .is_err()
                );
            })
            .await;
    }

    #[tokio::test]
    async fn atomic_cache_write_preserves_dictionary_policy_and_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("counts.parquet");
        let schema = dictionary_schema();
        let values = (0..=MAX_ROW_GROUP_ROWS)
            .map(|index| format!("/{index:08}{}", "x".repeat(MAX_VALUE_BYTES - 9)))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(values))])
            .unwrap();
        _ = write_parquet_atomic(
            &path,
            schema.clone(),
            Box::pin(futures::stream::iter([Ok(batch.clone())])),
        )
        .await
        .unwrap();

        let reader =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
        assert_eq!(reader.schema(), &schema);
        assert_eq!(reader.metadata().num_row_groups(), 2);
        parquet_policy::validate_metadata(&schema, reader.metadata()).unwrap();
        let batches = reader
            .build()
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            arrow::compute::concat_batches(&schema, &batches).unwrap(),
            batch
        );
    }

    #[tokio::test]
    async fn atomic_cache_write_rejects_policy_violation_without_replacing_published_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("counts.parquet");
        let schema = dictionary_schema();
        let valid = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["/existing"]))],
        )
        .unwrap();
        _ = write_parquet_atomic(
            &path,
            schema.clone(),
            Box::pin(futures::stream::iter([Ok(valid.clone())])),
        )
        .await
        .unwrap();
        let previous = std::fs::read(&path).unwrap();
        let oversized = Arc::new(StringArray::from(vec!["x".repeat(MAX_VALUE_BYTES + 1)]));
        let invalid = RecordBatch::try_new(schema.clone(), vec![oversized.clone()]).unwrap();
        let error = write_parquet_atomic(
            &path,
            schema,
            Box::pin(futures::stream::iter([Ok(valid), Ok(invalid)])),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("exceeds {MAX_VALUE_BYTES} UTF-8 bytes"))
        );
        assert_eq!(std::fs::read(&path).unwrap(), previous);

        let unmarked_schema = Arc::new(Schema::new(vec![Field::new(
            "page_uri",
            DataType::Utf8,
            false,
        )]));
        let unmarked = RecordBatch::try_new(unmarked_schema.clone(), vec![oversized]).unwrap();
        _ = write_parquet_atomic(
            &tmp.path().join("unmarked.parquet"),
            unmarked_schema,
            Box::pin(futures::stream::iter([Ok(unmarked)])),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn schema_index_rereads_a_sidecar_rewritten_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
        let id = node(1);
        let live = LiveVersions::from_persistence(id, vec![version(1, Some("same"))]);
        let write = |columns: &'static [&'static str]| {
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|name| Field::new(*name, DataType::Utf8, false))
                    .collect::<Vec<_>>(),
            ));
            let batch = RecordBatch::try_new(
                schema.clone(),
                columns
                    .iter()
                    .map(|_| Arc::new(StringArray::from(vec!["x"])) as arrow::array::ArrayRef)
                    .collect(),
            )
            .unwrap();
            dir.write_sidecar(
                &id,
                &live.as_slice()[0],
                schema,
                Box::pin(futures::stream::iter([Ok(batch)])),
            )
        };
        std::fs::write(tmp.path().join("schemas-0001.json"), b"legacy").unwrap();
        _ = write(&["a"]).await.unwrap();
        let names = |table: Arc<dyn TableProvider>| {
            table
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>()
        };
        let table = dir
            .cached_set(&live, |_| false)
            .table_provider()
            .await
            .unwrap();
        assert_eq!(names(table), ["a"]);
        assert!(
            !tmp.path().join("schemas-0001.json").exists(),
            "a superseded index format is removed when the index is rewritten"
        );

        // Same name, new contents: the indexed fingerprint must not be trusted.
        _ = write(&["a", "b"]).await.unwrap();
        let table = dir
            .cached_set(&live, |_| false)
            .table_provider()
            .await
            .unwrap();
        assert_eq!(names(table), ["a", "b"]);
    }

    fn node(n: u64) -> tinyfs::NodeID {
        tinyfs::NodeID::new(format!("00000000-0000-7000-8000-{n:012x}"))
    }

    fn version(v: u64, blake3: Option<&str>) -> FileVersionInfo {
        FileVersionInfo {
            version: v,
            timestamp: 1_700_000_000_000_000,
            size: 128,
            blake3: blake3.map(str::to_string),
            entry_type: EntryType::FilePhysicalSeries,
            extended_metadata: None,
            occurrence: 0,
        }
    }

    fn touch(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"x").unwrap();
    }

    #[test]
    fn missing_reports_live_versions_without_sidecars() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
        let live = LiveVersions::from_persistence(
            node(1),
            vec![version(1, Some("aaa")), version(2, Some("bbb"))],
        );

        assert_eq!(dir.missing(&live).len(), 2);
        touch(&dir.sidecar_path(live.node_id(), &live.as_slice()[0]));
        let missing = dir.missing(&live);
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].version, 2);
    }

    /// The collapse case: versions 1..=3 are superseded by a merged version 4,
    /// so `list_file_versions` now returns only v4. The three superseded
    /// sidecars must be swept, or a directory listing counts their rows twice.
    #[test]
    fn reconcile_removes_sidecars_of_superseded_versions() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
        let n = node(1);

        let old: Vec<FileVersionInfo> = (1..=3)
            .map(|v| version(v, Some(&format!("hash{v}"))))
            .collect();
        for v in &old {
            touch(&dir.sidecar_path(&n, v));
        }

        // After collapse the live set is a single merged run.
        let merged = version(4, Some("merged"));
        let live = LiveVersions::from_persistence(n, vec![merged.clone()]);

        let rec = dir.reconcile(&live).unwrap();
        assert_eq!(rec.removed.len(), 3, "all superseded sidecars swept");
        assert_eq!(rec.missing.len(), 1, "the merged run still needs writing");
        for v in &old {
            assert!(!dir.sidecar_path(&n, v).exists());
        }
    }

    /// A shared glob dir holds one sidecar per (source node, version). Sweeping
    /// node A must not touch node B: the partial-aggregate cache's dir is shared by every
    /// file a pattern matched.
    #[test]
    fn reconcile_is_node_scoped_in_a_shared_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeScoped);
        let (a, b) = (node(1), node(2));

        let a_old = version(1, Some("a1"));
        let b_old = version(1, Some("b1"));
        touch(&dir.sidecar_path(&a, &a_old));
        touch(&dir.sidecar_path(&b, &b_old));

        // Node A collapsed; node B is untouched and still live at v1.
        let live_a = LiveVersions::from_persistence(a, vec![version(2, Some("a-merged"))]);
        let rec = dir.reconcile(&live_a).unwrap();

        assert_eq!(rec.removed.len(), 1);
        assert!(
            !dir.sidecar_path(&a, &a_old).exists(),
            "A's stale sidecar go"
        );
        assert!(
            dir.sidecar_path(&b, &b_old).exists(),
            "B's sidecar must survive a sweep scoped to A"
        );
    }

    #[test]
    fn reconcile_ignores_non_parquet_and_tmp_files() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
        let n = node(1);
        let live = LiveVersions::from_persistence(n, vec![version(1, Some("aaa"))]);
        touch(&dir.sidecar_path(&n, &live.as_slice()[0]));

        let tmp_file = tmp.path().join("v9_partial.parquet.tmp");
        let frontier = tmp.path().join("frontier.json");
        touch(&tmp_file);
        touch(&frontier);

        let rec = dir.reconcile(&live).unwrap();
        assert!(rec.removed.is_empty());
        assert!(tmp_file.exists(), "in-flight writes are not garbage");
        assert!(frontier.exists(), "sidecar sweep must not eat bookkeeping");
    }

    #[test]
    fn reconcile_tolerates_a_concurrently_removed_stale_sidecar() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
        let n = node(1);
        let live = LiveVersions::from_persistence(n, vec![version(1, Some("aaa"))]);
        touch(&dir.sidecar_path(&n, &live.as_slice()[0]));

        // A superseded sidecar that another reader deletes after we listed it
        // but before we unlink it. Reads take no write lock, so this race is
        // reachable by two concurrent reads of the same collapsed node.
        let doomed = dir.sidecar_path(&n, &version(9, Some("dead")));
        touch(&doomed);
        let stale = dir.stale(&live).unwrap();
        assert_eq!(stale, vec![doomed.clone()]);
        std::fs::remove_file(&doomed).unwrap();

        let rec = dir
            .reconcile(&live)
            .expect("losing the delete race is not an error");
        assert!(
            rec.removed.is_empty(),
            "we did not remove it; the other did"
        );
        assert!(!doomed.exists());
    }

    #[test]
    fn cached_set_names_only_live_present_files() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
        let n = node(1);
        let v1 = version(1, Some("aaa"));
        let v2 = version(2, Some("bbb"));

        // A superseded sidecar on disk that is NOT in the live set.
        touch(&dir.sidecar_path(&n, &version(9, Some("dead"))));
        touch(&dir.sidecar_path(&n, &v1));

        let live = LiveVersions::from_persistence(n, vec![v1.clone(), v2.clone()]);
        let set = dir.cached_set(&live, |_| true);

        // v2 has no file yet, and the dead sidecar is not reachable at all.
        assert_eq!(set.files().len(), 1);
        assert!(set.files()[0].ends_with("v1_aaa.parquet"));

        // v2 is live but absent, so it is REPORTED rather than silently
        // dropped: a caller that records what it covered must not claim it.
        assert_eq!(set.missing().len(), 1, "v2 is live with no sidecar");
        assert!(set.missing()[0].ends_with("v2_bbb.parquet"));
    }

    #[test]
    fn missing_excludes_versions_the_predicate_pruned() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
        let n = node(1);
        let v1 = version(1, Some("aaa"));
        let v2 = version(2, Some("bbb"));
        touch(&dir.sidecar_path(&n, &v1));

        // v2 has no sidecar, but the predicate excluded it, so it was never
        // going to be read: pruning for a query's bounds is not a lost race.
        let live = LiveVersions::from_persistence(n, vec![v1, v2]);
        let set = dir.cached_set(&live, |v| v.version < 2);
        assert_eq!(set.files().len(), 1);
        assert!(
            set.missing().is_empty(),
            "a pruned version is not missing: {:?}",
            set.missing()
        );
    }

    #[test]
    fn cached_set_respects_the_retain_predicate() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = SidecarDir::new(tmp.path().to_path_buf(), SidecarNaming::NodeOwned);
        let n = node(1);
        let v1 = version(1, Some("aaa"));
        let v2 = version(2, Some("bbb"));
        touch(&dir.sidecar_path(&n, &v1));
        touch(&dir.sidecar_path(&n, &v2));

        let live = LiveVersions::from_persistence(n, vec![v1, v2]);
        let set = dir.cached_set(&live, |v| v.version > 1);
        assert_eq!(set.files().len(), 1);
        assert!(set.files()[0].ends_with("v2_bbb.parquet"));
    }

    #[test]
    fn sidecar_naming_layouts() {
        let n = node(7);
        let v = version(3, Some("abc"));
        let owned = SidecarDir::new(PathBuf::from("/c"), SidecarNaming::NodeOwned);
        let scoped = SidecarDir::new(PathBuf::from("/c"), SidecarNaming::NodeScoped);

        assert_eq!(
            owned.sidecar_path(&n, &v).file_name().unwrap(),
            "v3_abc.parquet"
        );
        assert_eq!(
            scoped.sidecar_path(&n, &v).file_name().unwrap().to_str(),
            Some(format!("{n}_v3_abc.parquet").as_str())
        );
    }

    #[test]
    fn dynamic_versions_key_on_node_id() {
        let n = node(7);
        let v = version(1, None);
        let dir = SidecarDir::new(PathBuf::from("/c"), SidecarNaming::NodeOwned);
        let name = dir.sidecar_path(&n, &v);
        let name = name.file_name().unwrap().to_str().unwrap();
        assert!(name.starts_with("v1_"));
        assert!(name.contains(&n.to_short_string()));
    }
}
