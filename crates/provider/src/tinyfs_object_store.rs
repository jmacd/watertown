// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! TinyFS-backed ObjectStore implementation for DataFusion ListingTable integration.
//!
//! This module implements the object_store::ObjectStore trait to bridge TinyFS
//! storage with DataFusion's ListingTable. It maps ObjectStore paths to TinyFS
//! node IDs, enabling native predicate pushdown and streaming execution.
//!
//! Path format: "/node/{node_id}" maps to TinyFS node ID

use std::fmt;
use std::sync::Arc;

use crate::tinyfs_path::TinyFsPathBuilder;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use log::debug;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta, ObjectStore, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, Result as ObjectStoreResult, path::Path as ObjectPath,
};
use tinyfs::PersistenceLayer;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

struct ResolvedGet<'a> {
    file_id: tinyfs::FileID,
    info: tinyfs::FileVersionInfo,
    resolved: Option<Box<dyn tinyfs::ResolvedFileVersion + 'a>>,
    meta: ObjectMeta,
}

fn object_meta(
    location: ObjectPath,
    info: &tinyfs::FileVersionInfo,
) -> ObjectStoreResult<ObjectMeta> {
    let last_modified =
        chrono::DateTime::from_timestamp_micros(info.timestamp).ok_or_else(|| {
            object_store::Error::Generic {
                store: "TinyFS",
                source: format!(
                    "Invalid timestamp {} (Unix microseconds) for {location} record {}",
                    info.timestamp,
                    info.record_name()
                )
                .into(),
            }
        })?;
    Ok(ObjectMeta {
        location,
        last_modified,
        size: info.size,
        e_tag: None,
        version: None,
    })
}

/// TinyFS-backed ObjectStore implementation.
///
/// This store maps ObjectStore paths to TinyFS file handles:
/// - Path format: "/node/{node_id}"
/// - Generic over any PersistenceLayer implementation
/// - Provides file discovery and streaming access for DataFusion ListingTable
pub struct TinyFsObjectStore<P: PersistenceLayer> {
    /// Persistence layer for dynamic file discovery and version access
    persistence: P,
    #[cfg(feature = "sprintr")]
    trace: Arc<crate::recording_io::StoreTrace>,
}

impl<P: PersistenceLayer> TinyFsObjectStore<P> {
    /// Create a new TinyFS ObjectStore from any PersistenceLayer
    #[must_use]
    pub fn new(persistence: P) -> Self {
        Self {
            persistence,
            #[cfg(feature = "sprintr")]
            trace: Arc::default(),
        }
    }

    async fn resolve_get(
        &self,
        location: &ObjectPath,
        options: &GetOptions,
        parsed: Result<TinyFsPath, String>,
    ) -> ObjectStoreResult<ResolvedGet<'_>> {
        let parsed_path = parsed.map_err(|err| object_store::Error::Generic {
            store: "TinyFS",
            source: err.into(),
        })?;
        let version_num = parsed_path.version;
        debug!("ObjectStore get_opts called for location: {location}, version: {version_num:?}");
        let head = options.head;
        let range = format!("{:?}", options.range);
        let if_match = format!("{:?}", options.if_match);
        let if_none_match = format!("{:?}", options.if_none_match);
        debug!(
            "ObjectStore get_opts options: head={head}, range={range}, if_match={if_match}, if_none_match={if_none_match}"
        );

        // HEAD and conditional requests must check metadata before reading even
        // inline content. Ordinary exact-version reads can reuse one resolution.
        let resolved = if let Some(version) = version_num
            && !options.head
            && options.if_match.is_none()
            && options.if_none_match.is_none()
            && options.if_modified_since.is_none()
            && options.if_unmodified_since.is_none()
        {
            Some(
                self.persistence
                    .resolve_file_version(parsed_path.file_id, version)
                    .await
                    .map_err(|error| object_store::Error::Generic {
                        store: "TinyFS",
                        source: format!("Failed to resolve file version {version}: {error}").into(),
                    })?
                    .ok_or_else(|| object_store::Error::NotFound {
                        path: location.to_string(),
                        source: "No file versions found".into(),
                    })?,
            )
        } else {
            None
        };
        let info = if let Some(version) = &resolved {
            Some(version.info().clone())
        } else {
            match version_num {
                Some(version) => self
                    .persistence
                    .file_version_info(parsed_path.file_id, version)
                    .await
                    .map_err(|e| object_store::Error::Generic {
                        store: "TinyFS",
                        source: format!("Failed to read file version {version} metadata: {e}")
                            .into(),
                    })?,
                None => self
                    .persistence
                    .list_file_versions(parsed_path.file_id)
                    .await
                    .map_err(|e| object_store::Error::Generic {
                        store: "TinyFS",
                        source: format!("Failed to list file versions: {e}").into(),
                    })?
                    .into_iter()
                    .max_by_key(tinyfs::FileVersionInfo::record_name),
            }
        }
        .ok_or_else(|| object_store::Error::NotFound {
            path: location.to_string(),
            source: "No file versions found".into(),
        })?;
        if let Some(version) = version_num
            && info.record_name() != version
        {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: format!("Version {version} not found").into(),
            });
        }

        Ok(ResolvedGet {
            file_id: parsed_path.file_id,
            meta: object_meta(location.clone(), &info)?,
            info,
            resolved,
        })
    }

    async fn get_body(
        &self,
        options: &GetOptions,
        get: ResolvedGet<'_>,
    ) -> ObjectStoreResult<GetResult> {
        let ResolvedGet {
            file_id,
            info,
            resolved,
            meta: object_meta,
        } = get;
        let size = object_meta.size;
        debug!("ObjectStore file metadata - size: {size}");
        options.check_preconditions(&object_meta)?;

        // If this is a head request, return metadata only
        if options.head {
            return Ok(GetResult {
                meta: object_meta.clone(),
                payload: object_store::GetResultPayload::Stream(futures::stream::empty().boxed()),
                range: 0..object_meta.size,
                attributes: Default::default(),
            });
        }

        let version_to_read = info.record_name();
        drop(info);

        let response_range = match options.range.as_ref() {
            Some(range) => range
                .as_range(size)
                .map_err(|source| object_store::Error::Generic {
                    store: "TinyFS",
                    source: format!("Invalid range for object of size {size}: {source}").into(),
                })?,
            None => 0..size,
        };

        if options.range.is_some() {
            debug!(
                "ObjectStore reading version {version_to_read} range {response_range:?} from {}",
                file_id
            );
            let bytes = match resolved {
                Some(version) => version.read_range(response_range.clone()).await,
                None => {
                    self.persistence
                        .read_file_version_range(file_id, version_to_read, response_range.clone())
                        .await
                }
            }
            .map_err(|e| object_store::Error::Generic {
                store: "TinyFS",
                source: format!(
                    "Failed to read version {version_to_read} range {response_range:?}: {e}"
                )
                .into(),
            })?;
            utilities::pond_trace_event!(
                "read {} bytes from {} at {} of {}",
                utilities::recording::bytes_read = bytes.len() as u64,
                utilities::recording::object =
                    utilities::recording::detail(object_meta.location.as_ref()),
                utilities::recording::byte_offset = response_range.start,
                utilities::recording::object_size = size
            );
            return Ok(GetResult {
                meta: object_meta,
                payload: object_store::GetResultPayload::Stream(
                    futures::stream::once(async move { Ok(bytes) }).boxed(),
                ),
                range: response_range,
                attributes: Default::default(),
            });
        }

        let mut reader = match resolved {
            Some(version) => version.open().await,
            None => {
                self.persistence
                    .open_file_version(file_id, version_to_read)
                    .await
            }
        }
        .map_err(|e| object_store::Error::Generic {
            store: "TinyFS",
            source: format!("Failed to open version {}: {}", version_to_read, e).into(),
        })?;

        _ = reader
            .seek(std::io::SeekFrom::Start(response_range.start))
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "TinyFS",
                source: format!(
                    "Failed to seek version {version_to_read} to {}: {e}",
                    response_range.start
                )
                .into(),
            })?;

        let bytes_to_read = response_range.end - response_range.start;
        let stream = ReaderStream::new(reader.take(bytes_to_read)).map_err(move |e| {
            object_store::Error::Generic {
                store: "TinyFS",
                source: format!("Failed to stream version {version_to_read}: {e}").into(),
            }
        });

        debug!(
            "ObjectStore streaming version {version_to_read}, range {response_range:?}, logical size {size}"
        );

        Ok(GetResult {
            meta: object_meta.clone(),
            payload: object_store::GetResultPayload::Stream(stream.boxed()),
            range: response_range,
            attributes: Default::default(),
        })
    }
}

impl<P: PersistenceLayer> fmt::Display for TinyFsObjectStore<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TinyFsObjectStore")
    }
}

impl<P: PersistenceLayer> fmt::Debug for TinyFsObjectStore<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TinyFsObjectStore")
            .field("persistence", &"<Persistence>")
            .field("node_registry", &"<NodeRegistry>")
            .finish()
    }
}

#[async_trait]
impl<P: PersistenceLayer + Clone + 'static> ObjectStore for TinyFsObjectStore<P> {
    async fn put_opts(
        &self,
        _location: &ObjectPath,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        debug!("ObjectStore put_opts called for location: {_location}");
        // TinyFS ObjectStore is read-only - data is managed through TinyFS transactions
        Err(object_store::Error::Generic {
            store: "TinyFS",
            source: "TinyFS ObjectStore is read-only. Use TinyFS transactions to write data."
                .into(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _location: &ObjectPath,
        _opts: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn object_store::MultipartUpload>> {
        debug!("ObjectStore put_multipart_opts called for location: {_location}");
        // TinyFS ObjectStore is read-only - data is managed through TinyFS transactions
        Err(object_store::Error::Generic {
            store: "TinyFS",
            source: "TinyFS ObjectStore is read-only. Use TinyFS transactions to write data."
                .into(),
        })
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> ObjectStoreResult<GetResult> {
        let parsed = parse_tinyfs_path(location.as_ref(), self.persistence.pond_uuid());
        #[cfg(feature = "sprintr")]
        if crate::recording_io::active() {
            let address = parsed.as_ref().ok();
            let mut request = self.trace.get(
                address.map(|p| p.file_id),
                address.and_then(|p| p.version),
                location.as_ref(),
                &options,
            )?;
            let get = request
                .run(self.resolve_get(location, &options, parsed))
                .await?;
            request.resolved(&self.trace, get.file_id, &get.info, &get.meta)?;
            let result = request.run(self.get_body(&options, get)).await?;
            return Ok(request.response(result, options.head, options.range.is_some()));
        }
        let get = self.resolve_get(location, &options, parsed).await?;
        self.get_body(&options, get).await
    }

    #[cfg(feature = "sprintr")]
    async fn get_ranges(
        &self,
        location: &ObjectPath,
        ranges: &[std::ops::Range<u64>],
    ) -> ObjectStoreResult<Vec<bytes::Bytes>> {
        use object_store::{OBJECT_STORE_COALESCE_DEFAULT, ObjectStoreExt, coalesce_ranges};
        // Use ObjectStore's default coalescer; only get_opts accounts for bytes.
        let fetch = coalesce_ranges(
            ranges,
            |range| self.get_range(location, range),
            OBJECT_STORE_COALESCE_DEFAULT,
        );
        if !crate::recording_io::active() {
            return fetch.await;
        }
        let address = parse_tinyfs_path(location.as_ref(), self.persistence.pond_uuid()).ok();
        self.trace
            .batch(
                address.as_ref().map(|p| p.file_id),
                address.and_then(|p| p.version),
                location.as_ref(),
                ranges,
            )?
            .batch(fetch)
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<ObjectPath>>,
    ) -> BoxStream<'static, ObjectStoreResult<ObjectPath>> {
        locations
            .map(|location| match location {
                Ok(location) => {
                    debug!("ObjectStore delete called for location: {location}");
                    Err(object_store::Error::Generic {
                        store: "TinyFS",
                        source:
                            "TinyFS ObjectStore is read-only. Use TinyFS transactions to delete data."
                                .into(),
                    })
                }
                Err(error) => Err(error),
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        let persistence = self.persistence.clone();
        let prefix = prefix.map(|p| p.as_ref().to_string());
        let pond_id = self.persistence.pond_uuid();

        let prefix_str = prefix.as_ref().map(|p| p.as_ref()).unwrap_or("None");
        debug!("ObjectStore list called with prefix: {prefix_str}");

        #[cfg(feature = "sprintr")]
        let request = if crate::recording_io::active() {
            let id = prefix
                .as_deref()
                .and_then(|p| extract_node_and_part_ids_from_path(p, pond_id));
            match self.trace.list(id, prefix.as_deref()) {
                Ok(request) => Some(request),
                Err(err) => return futures::stream::once(async move { Err(err) }).boxed(),
            }
        } else {
            None
        };
        #[cfg(feature = "sprintr")]
        let trace = request.as_ref().map(|_| Arc::clone(&self.trace));
        let stream = async_stream::stream! {
            // Parse the prefix to extract both node_id and part_id for dynamic discovery
            if let Some(ref prefix_str) = prefix {
                if let Some(file_id) = extract_node_and_part_ids_from_path(prefix_str, pond_id) {
                    debug!("ObjectStore extracting file versions for file_id: {file_id}");

                    // Query persistence layer directly with FileID - no pre-registration needed!
                    // file_id already constructed by extract_node_and_part_ids_from_path
                    match persistence.list_file_versions(file_id).await {
                        Ok(versions) => {
                            let version_count = versions.len();
                            debug!("ObjectStore discovered {version_count} versions for {file_id}");

                            for version_info in versions {
                                // Filter by prefix before creating path
                                let version_path = TinyFsPathBuilder::specific_version(&file_id, version_info.record_name());
                                if !version_path.starts_with(prefix_str) {
                                    debug!("ObjectStore skipping version {version_path} (doesn't match prefix {prefix_str})");
                                    continue;
                                }

                                // CRITICAL: Skip 0-byte files during listing to prevent DataFusion schema inference issues
                                // 0-byte files are temporal override metadata only, not actual data files
                                if version_info.size == 0 {
                                    debug!("ObjectStore skipping 0-byte file: {version_path} (temporal override metadata only)");
                                    continue;
                                }

                                debug!("ObjectStore yielding ObjectMeta: path={version_path}, size={}", version_info.size);
                                let meta = object_meta(ObjectPath::from(version_path), &version_info);
                                #[cfg(feature = "sprintr")]
                                if let (Some(trace), Ok(meta)) = (&trace, &meta)
                                    && let Err(err) = trace.metadata(file_id, &version_info, meta)
                                {
                                    yield Err(err);
                                    return;
                                }
                                yield meta;
                            }
                        }
                        Err(e) => {
                            debug!("ObjectStore failed to list file versions for {file_id}: {e}");
                            yield Err(object_store::Error::Generic {
                                store: "TinyFS",
                                source: format!("Failed to list file versions for {}: {}", file_id, e).into(),
                            });
                        }
                    }
                } else {
                    debug!("ObjectStore could not extract node_id from prefix: {prefix_str}");
                }
            } else {
                debug!("ObjectStore list called with no prefix - no files to return");
            }
        };

        #[cfg(feature = "sprintr")]
        if let Some(request) = request {
            return request.stream(stream.boxed(), |_| {});
        }
        stream.boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> ObjectStoreResult<ListResult> {
        let prefix_str = prefix.map(|p| p.as_ref()).unwrap_or("None");
        debug!("ObjectStore list_with_delimiter called with prefix: {prefix_str}");
        // For simplicity, treat this the same as regular list since TinyFS
        // doesn't have a natural directory structure
        let objects: Vec<ObjectMeta> = self.list(prefix).try_collect().await?;

        let object_count = objects.len();
        debug!("ObjectStore list_with_delimiter returning {object_count} objects");
        Ok(ListResult {
            common_prefixes: vec![], // No directory structure in TinyFS
            objects,
        })
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        _options: CopyOptions,
    ) -> ObjectStoreResult<()> {
        debug!("ObjectStore copy called from: {from} to: {to}");
        // TinyFS ObjectStore is read-only - data is managed through TinyFS transactions
        Err(object_store::Error::Generic {
            store: "TinyFS",
            source: "TinyFS ObjectStore is read-only. Use TinyFS transactions to copy data.".into(),
        })
    }
}

/// Canonical TinyFS path parsing result
#[derive(Debug, Clone)]
struct TinyFsPath {
    file_id: tinyfs::FileID,
    version: Option<tinyfs::RecordName>, // None = all versions, Some(n) = one record
}

/// Single canonical method to parse all TinyFS path formats
/// This eliminates duplication and ensures consistency across all path parsing
fn parse_tinyfs_path(path: &str, default_pond_id: uuid7::Uuid) -> Result<TinyFsPath, String> {
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();

    // Handle directory paths: "directory/{node_id}"
    if parts.len() == 2 && parts[0] == "directory" {
        let node_id = parts[1]
            .parse::<uuid7::Uuid>()
            .map_err(|_| format!("Invalid directory node_id UUID: {}", parts[1]))
            .map(|uuid| tinyfs::NodeID::new(uuid.to_string()))?;

        // For directories, node_id == part_id
        let file_id = tinyfs::FileID::new_from_ids(
            tinyfs::PartID::from_node_id(node_id),
            node_id,
            default_pond_id,
        );
        return Ok(TinyFsPath {
            file_id,
            version: None,
        });
    }

    // Handle file paths with pond_id:
    //   "pond/{pond_id}/part/{part_id}/node/{node_id}/version/"
    //   "pond/{pond_id}/part/{part_id}/node/{node_id}/version/{version}.parquet"
    // Also supports legacy paths without pond_id:
    //   "part/{part_id}/node/{node_id}/version/..."
    let (pond_id, part_idx) = if parts.len() >= 2 && parts[0] == "pond" {
        let pid = parts[1]
            .parse::<uuid7::Uuid>()
            .map_err(|_| format!("Invalid pond_id UUID: {}", parts[1]))?;
        (pid, 2) // part_id starts at index 2
    } else {
        (default_pond_id, 0) // legacy path, use default
    };

    // Minimum remaining: ["part", part_id, "node", node_id, "version"]
    if parts.len() < part_idx + 5
        || parts[part_idx] != "part"
        || parts[part_idx + 2] != "node"
        || parts[part_idx + 4] != "version"
    {
        return Err(format!(
            "Invalid TinyFS path format. Expected: [pond/{{pond_id}}/]part/{{part_id}}/node/{{node_id}}/version/[{{version}}.parquet], got: {}",
            path
        ));
    }

    let part_id = parts[part_idx + 1]
        .parse::<uuid7::Uuid>()
        .map_err(|_| format!("Invalid part_id UUID: {}", parts[part_idx + 1]))
        .map(|uuid| tinyfs::PartID::new(uuid.to_string()))?;

    let node_id = parts[part_idx + 3]
        .parse::<uuid7::Uuid>()
        .map_err(|_| format!("Invalid node_id UUID: {}", parts[part_idx + 3]))
        .map(|uuid| tinyfs::NodeID::new(uuid.to_string()))?;

    let version = if parts.len() == part_idx + 5 {
        None
    } else if parts.len() == part_idx + 6 {
        let version_str = parts[part_idx + 5]
            .strip_suffix(".parquet")
            .ok_or_else(|| {
                format!(
                    "Version file must end with .parquet: {}",
                    parts[part_idx + 5]
                )
            })?;
        let version_num = version_str
            .parse::<tinyfs::RecordName>()
            .map_err(|_| format!("Invalid version number: {}", version_str))?;
        Some(version_num)
    } else {
        return Err(format!("Invalid TinyFS path length: {}", path));
    };

    let file_id = tinyfs::FileID::new_from_ids(part_id, node_id, pond_id);
    Ok(TinyFsPath { file_id, version })
}

/// Extract FileID from a tinyfs:// path using canonical parser
/// Examples:
/// - "part/987fcdeb-51a2-4321-8765-432109876543/node/019945f3-031b-7e54-863d-895392f16dac/version" -> Some(file_id)
/// - "part/987fcdeb-51a2-4321-8765-432109876543/node/019945f3-031b-7e54-863d-895392f16dac/version/1.parquet" -> Some(file_id)
fn extract_node_and_part_ids_from_path(path: &str, pond_id: uuid7::Uuid) -> Option<tinyfs::FileID> {
    parse_tinyfs_path(path, pond_id)
        .ok()
        .map(|parsed| parsed.file_id)
}

/// Register TinyFsObjectStore with a SessionContext
///
/// This is a helper function to register a TinyFsObjectStore with DataFusion's SessionContext,
/// making TinyFS files accessible via the `tinyfs:///` URL scheme.
///
/// Returns the registered ObjectStore for further use if needed.
pub fn register_tinyfs_object_store<P: PersistenceLayer + Clone + 'static>(
    ctx: &datafusion::execution::context::SessionContext,
    persistence: P,
) -> Result<Arc<TinyFsObjectStore<P>>, Box<dyn std::error::Error + Send + Sync>> {
    crate::register_datafusion_functions(ctx)?;
    let object_store = Arc::new(TinyFsObjectStore::new(persistence));

    let url =
        url::Url::parse("tinyfs:///").map_err(|e| format!("Failed to parse tinyfs URL: {}", e))?;

    _ = ctx
        .runtime_env()
        .register_object_store(&url, object_store.clone());
    #[cfg(feature = "sprintr")]
    ctx.state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::clone(&object_store.trace));

    debug!("Registered TinyFS ObjectStore with SessionContext - ready for any TinyFS path");
    Ok(object_store)
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{GetRange, ObjectStoreExt};
    use tinyfs::{EntryType, FileID, MemoryPersistence, PartID};

    async fn test_store() -> (
        TinyFsObjectStore<MemoryPersistence>,
        FileID,
        ObjectPath,
        Vec<u8>,
    ) {
        let persistence = MemoryPersistence::default();
        let id = FileID::new_in_partition(
            PartID::root(),
            EntryType::TablePhysicalVersion,
            tinyfs::local_pond_uuid(),
        );
        let content = b"0123456789abcdefghijklmnopqrstuvwxyz".to_vec();
        persistence
            .store_file_version(id, 1, content.clone())
            .await
            .unwrap();
        let path = ObjectPath::from(TinyFsPathBuilder::specific_version(
            &id,
            tinyfs::RecordName::first(1),
        ));
        (TinyFsObjectStore::new(persistence), id, path, content)
    }

    #[tokio::test]
    async fn each_record_sharing_a_version_number_has_its_own_path() {
        let persistence = MemoryPersistence::default();
        let id = FileID::new_in_partition(
            PartID::root(),
            EntryType::TablePhysicalVersion,
            tinyfs::local_pond_uuid(),
        );
        for content in [b"first".to_vec(), b"second".to_vec()] {
            persistence
                .store_file_version(id, 1, content)
                .await
                .unwrap();
        }
        let records = persistence.list_file_versions(id).await.unwrap();
        let store = TinyFsObjectStore::new(persistence);

        let prefix = ObjectPath::from(TinyFsPathBuilder::all_versions(&id));
        let listed: Vec<_> = store.list(Some(&prefix)).try_collect().await.unwrap();
        assert_eq!(listed.len(), 2);
        assert!(
            listed
                .iter()
                .any(|m| m.location.as_ref().ends_with("/version/1_1.parquet"))
        );

        let mut contents = Vec::new();
        for record in records {
            let path = ObjectPath::from(TinyFsPathBuilder::specific_version(
                &id,
                record.record_name(),
            ));
            let head = store.head(&path).await.unwrap();
            assert_eq!(head.location, path);
            assert_eq!(head.size, record.size);
            assert_eq!(head.last_modified.timestamp_micros(), record.timestamp);
            assert!(listed.contains(&head), "{head:?} missing from {listed:?}");
            assert_eq!(store.head(&path).await.unwrap(), head);
            let result = store.get(&path).await.unwrap();
            assert_eq!(result.meta, head);
            contents.push(result.bytes().await.unwrap().to_vec());
        }
        contents.sort();
        assert_eq!(contents, [b"first".to_vec(), b"second".to_vec()]);
    }

    #[tokio::test]
    async fn append_updates_latest_without_changing_the_previous_version() {
        let (store, id, path, _) = test_store().await;
        let latest = ObjectPath::from(TinyFsPathBuilder::all_versions(&id));
        let first = store.head(&path).await.unwrap();
        assert_eq!(
            store.head(&latest).await.unwrap(),
            ObjectMeta {
                location: latest.clone(),
                ..first.clone()
            }
        );

        store
            .persistence
            .store_file_version(id, 2, b"new".to_vec())
            .await
            .unwrap();
        let second = store
            .persistence
            .file_version_info(id, tinyfs::RecordName::first(2))
            .await
            .unwrap()
            .unwrap();
        let new_path = ObjectPath::from(TinyFsPathBuilder::specific_version(
            &id,
            second.record_name(),
        ));
        let head = store.head(&new_path).await.unwrap();
        assert_eq!(head.last_modified.timestamp_micros(), second.timestamp);
        assert_eq!(store.head(&path).await.unwrap(), first);
        let listed: Vec<_> = store.list(Some(&latest)).try_collect().await.unwrap();
        assert!(listed.contains(&first) && listed.contains(&head));

        let result = store.get(&latest).await.unwrap();
        assert_eq!(
            result.meta,
            ObjectMeta {
                location: latest,
                ..head
            }
        );
        assert_eq!(result.bytes().await.unwrap().as_ref(), b"new");
    }

    #[tokio::test]
    async fn conditional_get_uses_the_timestamp_returned_by_head() {
        let (store, _, path, content) = test_store().await;
        let head = store.head(&path).await.unwrap();
        let modified = GetOptions::new().with_if_modified_since(Some(head.last_modified));
        assert!(matches!(
            store.get_opts(&path, modified).await,
            Err(object_store::Error::NotModified { .. })
        ));
        assert_eq!(store.persistence.metrics().version_opens, 0);

        let unmodified = GetOptions::new().with_if_unmodified_since(Some(head.last_modified));
        let result = store.get_opts(&path, unmodified).await.unwrap();
        assert_eq!(result.meta, head);
        assert_eq!(result.bytes().await.unwrap().as_ref(), content);
    }

    #[tokio::test]
    async fn invalid_timestamp_reports_the_path_and_value() {
        let (store, id, path, _) = test_store().await;
        let mut info = store
            .persistence
            .list_file_versions(id)
            .await
            .unwrap()
            .pop()
            .unwrap();
        info.timestamp = i64::MAX;
        let error = object_meta(path.clone(), &info).unwrap_err().to_string();
        assert!(error.contains(path.as_ref()), "{error}");
        assert!(error.contains(&info.timestamp.to_string()), "{error}");
    }

    #[tokio::test]
    async fn datafusion_reuses_the_footer_across_exact_version_heads() {
        use crate::factory::test_support::create_parquet_from_batch;
        use arrow_array::record_batch;

        let persistence = MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        let batch = record_batch!(("value", Int64, [1_i64, 2])).unwrap();
        let id = create_parquet_from_batch(&fs, "/data", &batch, EntryType::TablePhysicalVersion)
            .await
            .unwrap();
        let session = utilities::query_session::pond_session().unwrap();
        let store = register_tinyfs_object_store(&session, persistence.clone()).unwrap();
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let prefix = ObjectPath::from(TinyFsPathBuilder::all_versions(&id));
        let path = store
            .list(Some(&prefix))
            .try_next()
            .await
            .unwrap()
            .unwrap()
            .location;
        let url = format!("tinyfs:///{path}");

        assert!(cache.get(&path).is_none());
        persistence.reset_metrics();
        _ = session
            .read_parquet(url.as_str(), Default::default())
            .await
            .unwrap();
        assert!(persistence.metrics().range_reads > 0);

        let cached = cache.get(&path).expect("missing Parquet footer");
        let current = store.head(&path).await.unwrap();
        assert!(
            cached.is_valid_for(&current),
            "stale footer: cached={:?}, current={current:?}",
            cached.meta
        );
        persistence.reset_metrics();
        _ = session
            .read_parquet(url.as_str(), Default::default())
            .await
            .unwrap();
        let metrics = persistence.metrics();
        assert!(metrics.version_info_reads > 0, "{metrics:?}");
        assert_eq!(metrics.range_reads, 0, "refetched the footer: {metrics:?}");
    }

    #[tokio::test]
    async fn get_range_returns_only_requested_version_bytes() {
        let (store, _, path, content) = test_store().await;
        let bytes = store.get_range(&path, 10..16).await.unwrap();
        assert_eq!(bytes.as_ref(), &content[10..16]);

        let bytes = store.get_range(&path, 30..100).await.unwrap();
        assert_eq!(bytes.as_ref(), &content[30..]);
    }

    #[cfg(feature = "sprintr")]
    #[test]
    fn recorded_reads_keep_coalescing_and_charge_only_returned_bytes() {
        use utilities::sprintr::{Argument, Logger, Message, span};
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut logger = Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            let (store, _, path, content) = rt.block_on(test_store());
            let parent = span!("read file");
            let body = parent.in_scope(|| {
                rt.block_on(async {
                    _ = store.head(&path).await.unwrap();
                    let parts = store.get_ranges(&path, &[10..12, 14..16]).await.unwrap();
                    assert_eq!(parts[0].as_ref(), &content[10..12]);
                    assert_eq!(parts[1].as_ref(), &content[14..16]);
                    _ = store.get_range(&path, 30..100).await.unwrap();
                    assert!(store.get_range(&path, 50..60).await.is_err());
                    drop(store.get(&path).await.unwrap());
                    store.get(&path).await.unwrap()
                })
            });
            assert_eq!(rt.block_on(body.bytes()).unwrap().as_ref(), content);
        });
        let events: Vec<Message> = serde_json::Deserializer::from_slice(&logger.into_inner())
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        let mut intervals = Vec::new();
        let mut targets = std::collections::HashSet::new();
        for event in &events {
            if let [
                Argument::Unsigned(bytes),
                Argument::String(_),
                Argument::Unsigned(offset),
                Argument::Unsigned(_),
            ] = event.args.as_slice()
            {
                assert!(
                    event.context["watertown.io.request"]
                        .external()
                        .unwrap()
                        .is_some()
                );
                assert!(
                    event.context["watertown.io.version"]
                        .external()
                        .unwrap()
                        .is_some()
                );
                _ = targets.insert(&event.context["watertown.io.target"].entity);
                intervals.push((*offset, *bytes));
            }
        }
        assert_eq!(targets.len(), 1);
        assert_eq!(intervals, [(10, 6), (30, 6), (0, 36)]);
        for status in ["cancelled", "failed"] {
            assert_eq!(
                events
                    .iter()
                    .filter(|e| e.args == [Argument::String(status.into())])
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn get_opts_honors_offset_and_suffix_ranges() {
        let (store, _, path, content) = test_store().await;

        let result = store
            .get_opts(
                &path,
                GetOptions {
                    range: Some(GetRange::Offset(12)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.range, 12..content.len() as u64);
        assert_eq!(result.bytes().await.unwrap().as_ref(), &content[12..]);

        let result = store
            .get_opts(
                &path,
                GetOptions {
                    range: Some(GetRange::Suffix(5)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.range, content.len() as u64 - 5..content.len() as u64);
        assert_eq!(
            result.bytes().await.unwrap().as_ref(),
            &content[content.len() - 5..]
        );
    }
}
