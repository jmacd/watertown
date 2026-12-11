// SPDX-License-Identifier: Apache-2.0

//! [`ContentRemote`]: native-v2 immutable payloads plus bounded transactional
//! publication state.
//!
//! Canonical content lives at raw object-store keys beneath `_content/v2/`.
//! Every payload uses conditional create and an authenticated immutable
//! receipt. Per-push publication records name only that push's additions.
//! Series packs are content-addressed linked suffix segments reached through
//! fixed-key per-series locators; explicit consolidated locators may select a
//! whole-range pack without rewriting old segments or listing the pack prefix.
//! `_publication/` is a separate Delta table containing one active row per
//! `(pond_id, ref_name)`; its generation/record-head CAS is the final
//! visibility operation. The generic [`Store`] retained at the remote root is
//! metadata/capsule infrastructure only and is not an ordinary payload, commit,
//! or ref representation.

mod objects;
mod packs;
mod recovery;

pub use objects::{ImmutableWriteOutcome, UploadCleanupOutcome};
pub use packs::ConsolidatedPackWriteOutcome;
pub use recovery::{
    CapsuleGcObject, CapsuleGcPlan, CapsulePublishOutcome, RecoveryRecipePublishOutcome,
    capsule_gc_plan_bytes, capsule_gc_plan_hash, decode_capsule_gc_plan,
};

use std::path::Path;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use object_store::{ObjectStoreExt, PutMode, PutOptions};
use uuid::Uuid;

use crate::content::{ObjectHash, PublicationRecord};
use crate::error::{Result, StoreError};
use crate::publication::{PublicationExpectation, PublicationState, PublicationTable};
use crate::store::Store;

/// Partition holding remote metadata; the source pond_id is stored here under
/// the nil pond partition so a consumer can discover it without knowing it.
const META_PARTITION: &str = "meta";
const POND_ID_KEY: &str = "pond_id";
macro_rules! native_content_prefix {
    ($suffix:literal) => {
        concat!("_content/v2/", $suffix)
    };
}
pub(crate) const V2_OBJECT_PREFIX: &str = native_content_prefix!("objects");
pub(crate) const V2_RECEIPT_PREFIX: &str = native_content_prefix!("receipts");
pub(crate) const V2_PUBLICATION_PREFIX: &str = native_content_prefix!("publications");
pub(crate) const V2_PACK_PREFIX: &str = native_content_prefix!("packs");
const V2_UPLOAD_PREFIX: &str = native_content_prefix!("fallback/uploads");
/// Deterministic one-shot publication failure used by retry/atomicity tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationFailurePoint {
    /// Before the first payload create.
    BeforeObjects,
    /// After this many payload objects have been processed.
    AfterObject(usize),
    /// After every payload object, before packs.
    AfterObjects,
    /// After packs, before the immutable publication record.
    AfterPacks,
    /// After the publication record, before the active-row CAS.
    AfterRecord,
    /// Immediately after the active-row CAS became visible.
    AfterRef,
    /// After a consolidated pack is durable, before its locator is installed.
    BeforeConsolidatedLocator,
}

/// The delta-managed content-addressed remote for one source pond.
///
/// All rows are written under the source pond's `pond_id`, matching the
/// store's per-`pond_id` physical partitioning.  Object hashes are
/// content-only and lineage-independent, so two ponds with identical content
/// produce identical object bytes under identical keys.  A node's content
/// includes the metadata its directory entry commits to, so a pond and its
/// replica share keys while two independently written ponds share only their
/// blobs.
pub struct ContentRemote {
    store: Store,
    publication: PublicationTable,
    pond_id: Uuid,
    failure_point: Option<PublicationFailurePoint>,
}

impl ContentRemote {
    /// Multipart providers require non-final parts of at least 5 MiB.
    const MULTIPART_PART_SIZE: usize = 5 * 1024 * 1024;
    /// Maximum in-flight multipart part uploads allowed while streaming a large
    /// blob to the remote (see [`Self::put_blob`]).  Bounds staged upload memory
    /// to this many [`Self::MULTIPART_PART_SIZE`] parts when the reader outpaces
    /// the network.
    const MAX_INFLIGHT_UPLOAD_PARTS: usize = 16;

    /// Create a fresh remote at `path`.  Errors if a Delta table already
    /// exists there.
    pub async fn create_at(path: impl AsRef<Path>, pond_id: Uuid) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let store = Store::create(&path).await?;
        let publication = PublicationTable::create(&path).await?;
        let mut me = Self {
            store,
            publication,
            pond_id,
            failure_point: None,
        };
        me.write_pond_id().await?;
        Ok(me)
    }

    /// Open an existing remote at `path`.
    pub async fn open_at(path: impl AsRef<Path>, pond_id: Uuid) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let store = Store::open(&path).await?;
        let publication = PublicationTable::open(&path).await?;
        Ok(Self {
            store,
            publication,
            pond_id,
            failure_point: None,
        })
    }

    /// Create a fresh remote at `url` with `storage_options` (e.g. S3 creds),
    /// recording `pond_id`.
    ///
    /// A provider may durably create a Delta table and still return an error.
    /// Resume only tables that contain their creation commit and no data; any
    /// non-pristine existing state remains an error.
    pub async fn create_at_url(
        url: &str,
        pond_id: Uuid,
        storage_options: std::collections::HashMap<String, String>,
    ) -> Result<Self> {
        let store = match Store::create_at_url(url, storage_options.clone()).await {
            Ok(store) => store,
            Err(create_error) => {
                let existing = Store::open_at_url(url, storage_options.clone()).await;
                match existing {
                    Ok(store) if store.is_pristine()? => store,
                    _ => return Err(create_error),
                }
            }
        };
        let publication = match PublicationTable::create_at_url(url, storage_options.clone()).await
        {
            Ok(publication) => publication,
            Err(create_error) => {
                let existing = PublicationTable::open_at_url(url, storage_options).await;
                match existing {
                    Ok(publication) if publication.is_pristine()? => publication,
                    _ => return Err(create_error),
                }
            }
        };
        let mut me = Self {
            store,
            publication,
            pond_id,
            failure_point: None,
        };
        me.write_pond_id().await?;
        Ok(me)
    }

    /// Open an existing remote at `url`, discovering its source pond_id from
    /// the recorded metadata.
    pub async fn open_at_url(
        url: &str,
        storage_options: std::collections::HashMap<String, String>,
    ) -> Result<Self> {
        let store = Store::open_at_url(url, storage_options.clone()).await?;
        let publication = PublicationTable::open_at_url(url, storage_options).await?;
        let bytes = store
            .get(Uuid::nil(), META_PARTITION, POND_ID_KEY)
            .await?
            .ok_or(StoreError::MissingPondId)?;
        let s = String::from_utf8(bytes)
            .map_err(|e| StoreError::Invariant(format!("pond_id not utf8: {e}")))?;
        let pond_id =
            Uuid::parse_str(&s).map_err(|e| StoreError::Invariant(format!("bad pond_id: {e}")))?;
        Ok(Self {
            store,
            publication,
            pond_id,
            failure_point: None,
        })
    }

    async fn write_pond_id(&mut self) -> Result<()> {
        let _ = self
            .store
            .put(
                Uuid::nil(),
                META_PARTITION,
                POND_ID_KEY,
                self.pond_id.to_string().into_bytes(),
            )
            .await?;
        Ok(())
    }

    /// The URL this remote lives at, which is the identity its storage budget
    /// is bound to.
    pub fn url(&self) -> String {
        self.store.url()
    }

    /// The pond whose objects this remote holds.
    pub fn pond_id(&self) -> Uuid {
        self.pond_id
    }

    /// Install a one-shot deterministic failure for publication tests.
    pub fn inject_publication_failure(&mut self, point: PublicationFailurePoint) {
        self.failure_point = Some(point);
    }

    /// Trigger and clear a matching one-shot publication failure.
    pub fn publication_stage(&mut self, point: PublicationFailurePoint) -> Result<()> {
        if self.failure_point == Some(point) {
            self.failure_point = None;
            return Err(StoreError::Invariant(format!(
                "injected publication failure at {point:?}"
            )));
        }
        Ok(())
    }

    fn v2_object_path(hash: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!("{V2_OBJECT_PREFIX}/blake3={}", hash.to_hex()))
    }

    fn v2_receipt_path(hash: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!("{V2_RECEIPT_PREFIX}/blake3={}", hash.to_hex()))
    }

    fn v2_publication_path(hash: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!("{V2_PUBLICATION_PREFIX}/blake3={}", hash.to_hex()))
    }

    fn v2_pack_path(hash: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!("{V2_PACK_PREFIX}/blake3={}", hash.to_hex()))
    }

    fn v2_series_pack_path(series_hash: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!(
            "{V2_PACK_PREFIX}/by-series/blake3={}",
            series_hash.to_hex()
        ))
    }

    fn v2_consolidated_series_pack_path(series_hash: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!(
            "{V2_PACK_PREFIX}/consolidated/by-series/blake3={}",
            series_hash.to_hex()
        ))
    }

    /// Read the fixed-size current publication row for one ref.
    pub async fn current_publication(&self, ref_name: &str) -> Result<Option<PublicationState>> {
        self.publication.get(self.pond_id, ref_name).await
    }

    /// Atomically replace exactly one active publication row.
    pub async fn compare_and_swap_publication(
        &mut self,
        expectation: PublicationExpectation,
        next: PublicationState,
    ) -> Result<PublicationState> {
        if next.pond_id != self.pond_id {
            return Err(StoreError::Invariant(format!(
                "publication pond {} does not match remote pond {}",
                next.pond_id, self.pond_id
            )));
        }
        self.publication.compare_and_swap(expectation, next).await
    }

    /// Current dedicated publication-table version, `None` only for a table
    /// that was never loaded.
    #[must_use]
    pub fn publication_version(&self) -> Option<u64> {
        self.publication.version()
    }

    /// Active Parquet files in the dedicated publication table.
    pub fn publication_active_file_count(&self) -> Result<usize> {
        self.publication.active_file_count()
    }

    /// Publish one canonical immutable per-push record.
    pub async fn put_publication_record(&self, record: &PublicationRecord) -> Result<bool> {
        if record.pond_id != self.pond_id {
            return Err(StoreError::Invariant(format!(
                "publication record pond {} does not match remote pond {}",
                record.pond_id, self.pond_id
            )));
        }
        let bytes = record.encode();
        let hash = record.hash();
        self.create_content_addressed_small(
            &Self::v2_publication_path(hash),
            hash,
            &bytes,
            crate::AccessClass::PublicationRecords,
            "publication record",
        )
        .await
    }

    /// Fetch and strictly decode one immutable publication record.
    pub async fn get_publication_record(
        &self,
        hash: ObjectHash,
    ) -> Result<Option<PublicationRecord>> {
        let bytes = self
            .read_content_addressed_small(
                &Self::v2_publication_path(hash),
                hash,
                "publication record",
            )
            .await?;
        bytes
            .map(|bytes| {
                PublicationRecord::decode(&bytes).map_err(|error| {
                    StoreError::Invariant(format!("decode publication record {hash}: {error}"))
                })
            })
            .transpose()
    }

    async fn create_content_addressed_small(
        &self,
        path: &object_store::path::Path,
        hash: ObjectHash,
        bytes: &[u8],
        class: crate::AccessClass,
        label: &str,
    ) -> Result<bool> {
        if ObjectHash::of_bytes(bytes) != hash {
            return Err(StoreError::Invariant(format!(
                "{label} bytes do not hash to {hash}"
            )));
        }
        match self
            .store
            .object_store()
            .put_opts(
                path,
                bytes.to_vec().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await
        {
            Ok(_) => {
                crate::metered_store::record_physical_create(
                    &crate::RemoteKey::new(&self.store.url()),
                    class,
                    bytes.len() as u64,
                );
                Ok(true)
            }
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = self
                    .read_content_addressed_small(path, hash, label)
                    .await?
                    .ok_or_else(|| {
                        StoreError::Invariant(format!(
                            "{label} {hash} disappeared after AlreadyExists"
                        ))
                    })?;
                if existing != bytes {
                    return Err(StoreError::Invariant(format!(
                        "existing {label} {hash} has conflicting bytes"
                    )));
                }
                Ok(false)
            }
            Err(error) => Err(StoreError::Invariant(format!(
                "create {label} {hash}: {error}"
            ))),
        }
    }

    async fn read_content_addressed_small(
        &self,
        path: &object_store::path::Path,
        hash: ObjectHash,
        label: &str,
    ) -> Result<Option<Vec<u8>>> {
        let result = match self.store.object_store().get(path).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => {
                return Err(StoreError::Invariant(format!(
                    "read {label} {hash}: {error}"
                )));
            }
        };
        let bytes = result
            .bytes()
            .await
            .map_err(|error| StoreError::Invariant(format!("collect {label} {hash}: {error}")))?;
        let actual = ObjectHash::of_bytes(&bytes);
        if actual != hash {
            return Err(StoreError::Invariant(format!(
                "{label} {hash} hashes to {actual}"
            )));
        }
        Ok(Some(bytes.to_vec()))
    }

    /// Read the tip commit hash for `ref_name`, or `None` if the ref does not
    /// exist.
    pub async fn get_tip(&self, ref_name: &str) -> Result<Option<ObjectHash>> {
        Ok(self
            .current_publication(ref_name)
            .await?
            .map(|state| state.snapshot_tip))
    }

    /// The current Delta table version, so a caller can prove an operation
    /// (such as [`Self::publish_pack`]) advanced no commit.
    pub fn delta_version(&self) -> u64 {
        self.store.delta_version()
    }

    async fn put_hashed_object<R>(
        &self,
        path: object_store::path::Path,
        hash: ObjectHash,
        expected_size: Option<u64>,
        mut reader: R,
    ) -> Result<()>
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        use tokio::io::AsyncReadExt;
        if expected_size == Some(0) {
            let mut probe = [0u8; 1];
            let count = reader.read(&mut probe).await.map_err(|error| {
                StoreError::Invariant(format!("read empty streamed object: {error}"))
            })?;
            let empty_hash = ObjectHash::of_bytes(&[]);
            if count != 0 || hash != empty_hash {
                return Err(StoreError::Invariant(format!(
                    "streamed object is not the declared empty payload {hash}"
                )));
            }
            self.store
                .object_store()
                .put(&path, Vec::new().into())
                .await
                .map_err(|error| {
                    StoreError::Invariant(format!("publish empty streamed object: {error}"))
                })?;
            return Ok(());
        }
        let upload = self
            .store
            .object_store()
            .put_multipart(&path)
            .await
            .map_err(|e| StoreError::Invariant(format!("blob put_multipart: {e}")))?;
        let mut upload = upload;
        let mut parts = FuturesUnordered::new();
        let mut hasher = blake3::Hasher::new();
        let mut size = 0u64;

        loop {
            if parts.len() >= Self::MAX_INFLIGHT_UPLOAD_PARTS {
                match parts.next().await {
                    Some(Ok(())) => {}
                    Some(Err(error)) => {
                        drop(parts);
                        let abort = upload.abort().await;
                        return Err(StoreError::Invariant(match abort {
                            Ok(()) => format!("blob upload part: {error}"),
                            Err(abort_error) => {
                                format!("blob upload part: {error}; abort failed: {abort_error}")
                            }
                        }));
                    }
                    None => {}
                }
            }

            let mut part = vec![0u8; Self::MULTIPART_PART_SIZE];
            let mut filled = 0;
            while filled < part.len() {
                let n = match reader.read(&mut part[filled..]).await {
                    Ok(n) => n,
                    Err(error) => {
                        drop(parts);
                        let abort = upload.abort().await;
                        return Err(StoreError::Invariant(match abort {
                            Ok(()) => format!("blob read: {error}"),
                            Err(abort_error) => {
                                format!("blob read: {error}; abort failed: {abort_error}")
                            }
                        }));
                    }
                };
                if n == 0 {
                    break;
                }
                hasher.update(&part[filled..filled + n]);
                size = match size.checked_add(n as u64) {
                    Some(size) => size,
                    None => {
                        drop(parts);
                        let abort = upload.abort().await;
                        return Err(StoreError::Invariant(match abort {
                            Ok(()) => "streamed object exceeds u64::MAX".to_string(),
                            Err(abort_error) => format!(
                                "streamed object exceeds u64::MAX; abort failed: {abort_error}"
                            ),
                        }));
                    }
                };
                filled += n;
            }
            if filled == 0 {
                break;
            }
            part.truncate(filled);
            parts.push(upload.put_part(part.into()));
        }

        // Verify the streamed content matches its claimed key BEFORE completing
        // the multipart upload.  A multipart object only becomes visible on
        // `finish()`, so aborting here discards the staged parts and a value is
        // never stored under a key it does not equal -- no temporary key needed.
        let computed = ObjectHash::from_bytes(*hasher.finalize().as_bytes());
        if computed != hash || expected_size.is_some_and(|expected| expected != size) {
            drop(parts);
            upload
                .abort()
                .await
                .map_err(|e| StoreError::Invariant(format!("blob abort: {e}")))?;
            return Err(StoreError::Invariant(format!(
                "streamed object has hash {} and size {size}, expected hash {} and size {:?}",
                computed.to_hex(),
                hash.to_hex(),
                expected_size
            )));
        }

        while let Some(result) = parts.next().await {
            if let Err(error) = result {
                drop(parts);
                let abort = upload.abort().await;
                return Err(StoreError::Invariant(match abort {
                    Ok(()) => format!("blob upload part: {error}"),
                    Err(abort_error) => {
                        format!("blob upload part: {error}; abort failed: {abort_error}")
                    }
                }));
            }
        }
        if let Err(error) = upload.complete().await {
            let abort = upload.abort().await;
            return Err(StoreError::Invariant(match abort {
                Ok(()) => format!("blob complete: {error}"),
                Err(abort_error) => {
                    format!("blob complete: {error}; abort failed: {abort_error}")
                }
            }));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn native_v2_paths_match_released_remote_keys() {
        let hash = ObjectHash::of_bytes(b"abc");
        let digest = "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85";
        for (key, directory) in [
            (ContentRemote::v2_object_path(hash), "_content/v2/objects"),
            (ContentRemote::v2_receipt_path(hash), "_content/v2/receipts"),
            (
                ContentRemote::v2_publication_path(hash),
                "_content/v2/publications",
            ),
            (ContentRemote::v2_pack_path(hash), "_content/v2/packs"),
            (
                ContentRemote::v2_series_pack_path(hash),
                "_content/v2/packs/by-series",
            ),
            (
                ContentRemote::v2_consolidated_series_pack_path(hash),
                "_content/v2/packs/consolidated/by-series",
            ),
        ] {
            assert_eq!(key.as_ref(), format!("{directory}/blake3={digest}"));
        }
    }

    #[tokio::test]
    async fn url_remote_persists_and_discovers_pond_id() {
        let dir = tempdir().unwrap();
        let remote = dir.path().join("remote");
        std::fs::create_dir(&remote).unwrap();
        let url = format!("file://{}", remote.display());
        let pond = Uuid::new_v4();
        let _ = ContentRemote::create_at_url(&url, pond, Default::default())
            .await
            .unwrap();
        let opened = ContentRemote::open_at_url(&url, Default::default())
            .await
            .unwrap();
        assert_eq!(opened.pond_id(), pond);
    }

    #[tokio::test]
    async fn url_remote_resumes_pristine_root_table() {
        let dir = tempdir().unwrap();
        let url = format!("file://{}/remote", dir.path().display());
        let pond = Uuid::new_v4();
        Store::create_at_url(&url, Default::default())
            .await
            .unwrap();

        ContentRemote::create_at_url(&url, pond, Default::default())
            .await
            .unwrap();

        let opened = ContentRemote::open_at_url(&url, Default::default())
            .await
            .unwrap();
        assert_eq!(opened.pond_id(), pond);
    }

    #[tokio::test]
    async fn url_remote_resumes_pristine_publication_table() {
        let dir = tempdir().unwrap();
        let url = format!("file://{}/remote", dir.path().display());
        let pond = Uuid::new_v4();
        Store::create_at_url(&url, Default::default())
            .await
            .unwrap();
        PublicationTable::create_at_url(&url, Default::default())
            .await
            .unwrap();

        ContentRemote::create_at_url(&url, pond, Default::default())
            .await
            .unwrap();

        let opened = ContentRemote::open_at_url(&url, Default::default())
            .await
            .unwrap();
        assert_eq!(opened.pond_id(), pond);
    }

    #[tokio::test]
    async fn url_remote_refuses_initialized_table() {
        let dir = tempdir().unwrap();
        let url = format!("file://{}/remote", dir.path().display());
        ContentRemote::create_at_url(&url, Uuid::new_v4(), Default::default())
            .await
            .unwrap();

        let error =
            match ContentRemote::create_at_url(&url, Uuid::new_v4(), Default::default()).await {
                Ok(_) => panic!("initialized remote must not be claimed"),
                Err(error) => error,
            };

        assert!(error.to_string().contains("already exists"));
    }

    #[tokio::test]
    async fn url_remote_refuses_foreign_pristine_table() {
        let dir = tempdir().unwrap();
        let remote = dir.path().join("remote");
        std::fs::create_dir(&remote).unwrap();
        let url = format!("file://{}", remote.display());
        deltalake::DeltaTable::try_from_url(url::Url::parse(&url).unwrap())
            .await
            .unwrap()
            .create()
            .with_columns(vec![deltalake::kernel::StructField::new(
                "foreign",
                deltalake::kernel::DataType::Primitive(deltalake::kernel::PrimitiveType::String),
                false,
            )])
            .with_save_mode(deltalake::protocol::SaveMode::ErrorIfExists)
            .await
            .unwrap();

        let error =
            match ContentRemote::create_at_url(&url, Uuid::new_v4(), Default::default()).await {
                Ok(_) => panic!("foreign pristine table must not be claimed"),
                Err(error) => error,
            };

        assert!(error.to_string().contains("already exists"));
    }
}
