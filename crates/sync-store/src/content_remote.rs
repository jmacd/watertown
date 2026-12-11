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

mod recovery;

pub use recovery::{
    CapsuleGcObject, CapsuleGcPlan, CapsulePublishOutcome, RecoveryRecipePublishOutcome,
    capsule_gc_plan_bytes, capsule_gc_plan_hash, decode_capsule_gc_plan,
};

use std::collections::HashMap;
use std::path::Path;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use object_store::{ObjectMeta, ObjectStoreExt, PutMode, PutOptions, PutResult};
use uuid::Uuid;

use crate::content::{
    ObjectDescriptor, ObjectHash, ObjectReceipt, PackDescriptor, PublicationRecord,
};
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
/// Physical effect of one immutable native-v2 create attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImmutableWriteOutcome {
    /// Whether this call established the canonical payload key.
    pub payload_created: bool,
    /// Whether this call established the canonical receipt.
    pub receipt_created: bool,
    /// Payload bytes physically created by this call.
    pub payload_bytes_created: u64,
}

/// Physical effect of explicitly publishing one consolidated series pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsolidatedPackWriteOutcome {
    /// Content address of the immutable pack index.
    pub pack_hash: ObjectHash,
    /// Whether this call created the immutable pack bytes.
    pub pack_created: bool,
    /// Whether this call installed the fixed-key consolidated locator.
    pub locator_created: bool,
}

/// Physical effect of one explicit stale-upload cleanup.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UploadCleanupOutcome {
    /// Staging objects deleted.
    pub objects_deleted: usize,
    /// Staging bytes deleted.
    pub bytes_deleted: u64,
}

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

    /// Write one canonical immutable payload and receipt.
    ///
    /// The payload bytes are verified against `descriptor.hash` before any
    /// request. `PutMode::Create` establishes the sole canonical key. A retry
    /// with a valid receipt reads only that small receipt plus payload metadata.
    /// If a prior create was interrupted before its receipt, the payload is
    /// downloaded and hashed once before the receipt is established.
    pub async fn put_immutable_object(
        &self,
        descriptor: ObjectDescriptor,
        bytes: &[u8],
    ) -> Result<ImmutableWriteOutcome> {
        let actual = ObjectHash::of_bytes(bytes);
        if actual != descriptor.hash {
            return Err(StoreError::Invariant(format!(
                "refusing {} object {} whose bytes hash to {}",
                descriptor.kind.as_str(),
                descriptor.hash,
                actual
            )));
        }
        if let Some(receipt) = self.read_receipt(descriptor.hash).await? {
            self.verify_receipt_identity(descriptor, bytes.len() as u64, &receipt)
                .await?;
            return Ok(ImmutableWriteOutcome {
                payload_created: false,
                receipt_created: false,
                payload_bytes_created: 0,
            });
        }
        let path = Self::v2_object_path(descriptor.hash);
        match self
            .store
            .object_store()
            .put_opts(
                &path,
                bytes.to_vec().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await
        {
            Ok(result) => {
                crate::metered_store::record_physical_create(
                    &crate::RemoteKey::new(&self.store.url()),
                    crate::AccessClass::ContentObjects,
                    bytes.len() as u64,
                );
                let receipt = receipt_from_put(descriptor, bytes.len() as u64, &result)?;
                let receipt_created = self.create_receipt(&receipt).await?;
                Ok(ImmutableWriteOutcome {
                    payload_created: true,
                    receipt_created,
                    payload_bytes_created: bytes.len() as u64,
                })
            }
            Err(object_store::Error::AlreadyExists { .. }) => {
                let receipt = self.read_receipt(descriptor.hash).await?;
                let receipt_created = match receipt {
                    Some(receipt) => {
                        self.verify_receipt_identity(descriptor, bytes.len() as u64, &receipt)
                            .await?;
                        false
                    }
                    None => {
                        let result =
                            self.store
                                .object_store()
                                .get(&path)
                                .await
                                .map_err(|error| {
                                    StoreError::Invariant(format!(
                                        "read receipt-less object {}: {error}",
                                        descriptor.hash
                                    ))
                                })?;
                        let metadata = result.meta.clone();
                        let existing = result.bytes().await.map_err(|error| {
                            StoreError::Invariant(format!(
                                "collect receipt-less object {}: {error}",
                                descriptor.hash
                            ))
                        })?;
                        let existing_hash = ObjectHash::of_bytes(&existing);
                        if existing_hash != descriptor.hash
                            || existing.len() != bytes.len()
                            || existing.as_ref() != bytes
                        {
                            return Err(StoreError::Invariant(format!(
                                "receipt-less object {} has conflicting bytes",
                                descriptor.hash
                            )));
                        }
                        let receipt =
                            receipt_from_meta(descriptor, existing.len() as u64, &metadata)?;
                        self.create_receipt(&receipt).await?
                    }
                };
                Ok(ImmutableWriteOutcome {
                    payload_created: false,
                    receipt_created,
                    payload_bytes_created: 0,
                })
            }
            Err(error) => Err(StoreError::Invariant(format!(
                "create immutable {} object {}: {error}",
                descriptor.kind.as_str(),
                descriptor.hash
            ))),
        }
    }

    /// Stream a potentially large canonical payload without buffering it.
    ///
    /// A valid receipt short-circuits before the reader is consumed. For a new
    /// payload, bytes are hash-verified in a unique staging object and promoted
    /// with atomic `copy_if_not_exists`; the staging key is deleted before the
    /// method returns. The canonical key therefore still has create-once
    /// semantics even on backends whose multipart API has no `PutMode`.
    pub async fn put_immutable_object_stream<R>(
        &self,
        descriptor: ObjectDescriptor,
        reader: R,
    ) -> Result<ImmutableWriteOutcome>
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        if let Some(receipt) = self.read_receipt(descriptor.hash).await? {
            self.verify_receipt_identity(descriptor, receipt.byte_length, &receipt)
                .await?;
            return Ok(ImmutableWriteOutcome {
                payload_created: false,
                receipt_created: false,
                payload_bytes_created: 0,
            });
        }

        let canonical = Self::v2_object_path(descriptor.hash);
        match self.store.object_store().head(&canonical).await {
            Ok(_) => {
                let receipt = self
                    .verify_receiptless_object(descriptor, &canonical)
                    .await?;
                let created = self.create_receipt(&receipt).await?;
                return Ok(ImmutableWriteOutcome {
                    payload_created: false,
                    receipt_created: created,
                    payload_bytes_created: 0,
                });
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => {
                return Err(StoreError::Invariant(format!(
                    "head immutable object {}: {error}",
                    descriptor.hash
                )));
            }
        }

        let staging =
            object_store::path::Path::from(format!("{V2_UPLOAD_PREFIX}/{}", uuid::Uuid::new_v4()));
        self.put_hashed_object(staging.clone(), descriptor.hash, None, reader)
            .await?;
        let staged_meta = match self.store.object_store().head(&staging).await {
            Ok(metadata) => metadata,
            Err(error) => {
                let cleanup = self.store.object_store().delete(&staging).await;
                return Err(StoreError::Invariant(match cleanup {
                    Ok(()) => format!("head staged immutable object {}: {error}", descriptor.hash),
                    Err(cleanup_error) => format!(
                        "head staged immutable object {}: {error}; staging cleanup failed: \
                         {cleanup_error}",
                        descriptor.hash
                    ),
                }));
            }
        };

        let copied = match self
            .store
            .object_store()
            .copy_if_not_exists(&staging, &canonical)
            .await
        {
            Ok(()) => true,
            Err(object_store::Error::AlreadyExists { .. }) => false,
            Err(error) => {
                let cleanup = self.store.object_store().delete(&staging).await;
                return Err(StoreError::Invariant(match cleanup {
                    Ok(()) => format!(
                        "promote immutable object {} with copy-if-absent: {error}",
                        descriptor.hash
                    ),
                    Err(cleanup_error) => format!(
                        "promote immutable object {}: {error}; staging cleanup failed: \
                         {cleanup_error}",
                        descriptor.hash
                    ),
                }));
            }
        };
        self.store
            .object_store()
            .delete(&staging)
            .await
            .map_err(|error| {
                StoreError::Invariant(format!(
                    "delete staged immutable object {}: {error}",
                    descriptor.hash
                ))
            })?;

        let receipt = if copied {
            crate::metered_store::record_physical_create(
                &crate::RemoteKey::new(&self.store.url()),
                crate::AccessClass::ContentObjects,
                staged_meta.size as u64,
            );
            let metadata = self
                .store
                .object_store()
                .head(&canonical)
                .await
                .map_err(|error| {
                    StoreError::Invariant(format!(
                        "head promoted immutable object {}: {error}",
                        descriptor.hash
                    ))
                })?;
            receipt_from_meta(descriptor, metadata.size as u64, &metadata)?
        } else {
            self.verify_receiptless_object(descriptor, &canonical)
                .await?
        };
        let receipt_created = self.create_receipt(&receipt).await?;
        Ok(ImmutableWriteOutcome {
            payload_created: copied,
            receipt_created,
            payload_bytes_created: if copied { receipt.byte_length } else { 0 },
        })
    }

    /// Delete upload-staging objects older than `older_than`.
    ///
    /// These keys are never publication roots. They can survive only when a
    /// process exits after multipart upload and before normal cleanup. The
    /// age boundary protects uploads that may still be in flight.
    pub async fn cleanup_stale_uploads(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
    ) -> Result<UploadCleanupOutcome> {
        let prefix = object_store::path::Path::from(V2_UPLOAD_PREFIX);
        let mut listed = self.store.object_store().list(Some(&prefix));
        let mut stale = Vec::new();
        while let Some(metadata) = listed.next().await {
            let metadata = metadata.map_err(|error| {
                StoreError::Invariant(format!("list immutable upload staging: {error}"))
            })?;
            if metadata.last_modified <= older_than {
                stale.push(metadata);
            }
        }

        let mut outcome = UploadCleanupOutcome::default();
        for metadata in stale {
            self.store
                .object_store()
                .delete(&metadata.location)
                .await
                .map_err(|error| {
                    StoreError::Invariant(format!(
                        "delete stale immutable upload staging {}: {error}",
                        metadata.location
                    ))
                })?;
            outcome.objects_deleted += 1;
            outcome.bytes_deleted = outcome.bytes_deleted.saturating_add(metadata.size);
        }
        Ok(outcome)
    }

    /// Read and hash-verify one native-v2 immutable payload.
    pub async fn get_immutable_object(&self, hash: ObjectHash) -> Result<Option<Vec<u8>>> {
        let result = match self
            .store
            .object_store()
            .get(&Self::v2_object_path(hash))
            .await
        {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => {
                return Err(StoreError::Invariant(format!(
                    "get immutable object {hash}: {error}"
                )));
            }
        };
        let bytes = result.bytes().await.map_err(|error| {
            StoreError::Invariant(format!("collect immutable object {hash}: {error}"))
        })?;
        let actual = ObjectHash::of_bytes(&bytes);
        if actual != hash {
            return Err(StoreError::Invariant(format!(
                "immutable object {hash} hashes to {actual}"
            )));
        }
        Ok(Some(bytes.to_vec()))
    }

    /// Receipt-authenticated payload length, or `None` if neither payload nor
    /// receipt exists.
    pub async fn immutable_object_size(&self, hash: ObjectHash) -> Result<Option<u64>> {
        match self.read_receipt(hash).await? {
            Some(receipt) => {
                let metadata = self
                    .store
                    .object_store()
                    .head(&Self::v2_object_path(hash))
                    .await
                    .map_err(|error| {
                        StoreError::Invariant(format!("head receipt-backed object {hash}: {error}"))
                    })?;
                verify_receipt_metadata(&receipt, &metadata)?;
                Ok(Some(receipt.byte_length))
            }
            None => match self
                .store
                .object_store()
                .head(&Self::v2_object_path(hash))
                .await
            {
                Ok(_) => Err(StoreError::Invariant(format!(
                    "immutable object {hash} is visible without a receipt"
                ))),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(error) => Err(StoreError::Invariant(format!(
                    "head immutable object {hash}: {error}"
                ))),
            },
        }
    }

    /// Open a streaming reader over one native-v2 immutable payload.
    pub async fn get_immutable_object_reader(
        &self,
        hash: ObjectHash,
    ) -> Result<Option<Box<dyn tokio::io::AsyncRead + Unpin + Send>>> {
        let result = match self
            .store
            .object_store()
            .get(&Self::v2_object_path(hash))
            .await
        {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => {
                return Err(StoreError::Invariant(format!(
                    "get immutable object stream {hash}: {error}"
                )));
            }
        };
        let stream = futures::TryStreamExt::map_err(result.into_stream(), std::io::Error::other);
        Ok(Some(Box::new(tokio_util::io::StreamReader::new(stream))))
    }

    /// Publish a canonical immutable pack index.
    pub async fn put_immutable_pack(
        &self,
        descriptor: PackDescriptor,
        bytes: &[u8],
    ) -> Result<bool> {
        let (created, pack) = self.store_immutable_pack(descriptor, bytes).await?;
        if pack.validate_series_segment().is_ok() {
            self.ensure_series_pack_locator(descriptor).await?;
        }
        Ok(created)
    }

    async fn store_immutable_pack(
        &self,
        descriptor: PackDescriptor,
        bytes: &[u8],
    ) -> Result<(bool, crate::content::PackIndex)> {
        let actual = ObjectHash::of_bytes(bytes);
        if actual != descriptor.pack_hash {
            return Err(StoreError::Invariant(format!(
                "pack bytes hash to {actual}, expected {}",
                descriptor.pack_hash
            )));
        }
        let pack = crate::content::PackIndex::decode(bytes)
            .map_err(|error| StoreError::Invariant(format!("decode pack: {error}")))?;
        if pack.series_hash() != descriptor.series_hash {
            return Err(StoreError::Invariant(format!(
                "pack {} names series {}, expected {}",
                descriptor.pack_hash,
                pack.series_hash(),
                descriptor.series_hash
            )));
        }
        let created = self
            .create_content_addressed_small(
                &Self::v2_pack_path(descriptor.pack_hash),
                descriptor.pack_hash,
                bytes,
                crate::AccessClass::ContentPacks,
                "pack",
            )
            .await?;
        Ok((created, pack))
    }

    /// Read the immutable ordinary append-segment locator for one series.
    ///
    /// This fixed-size point read intentionally ignores an optional
    /// consolidated locator so an incremental consumer can continue to fetch
    /// only its publication-window suffix.
    pub async fn canonical_pack_for_series(
        &self,
        series_hash: ObjectHash,
    ) -> Result<Option<PackDescriptor>> {
        self.read_series_pack_locator(
            series_hash,
            &Self::v2_series_pack_path(series_hash),
            "canonical",
        )
        .await
    }

    /// Read the optional full-range consolidated locator for one series.
    ///
    /// Fresh clones prefer this fixed-size point lookup when present. An
    /// incremental consumer deliberately uses [`Self::canonical_pack_for_series`]
    /// instead so maintenance cannot turn a suffix fetch back into a
    /// whole-series metadata read.
    pub async fn consolidated_pack_for_series(
        &self,
        series_hash: ObjectHash,
    ) -> Result<Option<PackDescriptor>> {
        self.read_series_pack_locator(
            series_hash,
            &Self::v2_consolidated_series_pack_path(series_hash),
            "consolidated",
        )
        .await
    }

    async fn read_series_pack_locator(
        &self,
        series_hash: ObjectHash,
        path: &object_store::path::Path,
        kind: &str,
    ) -> Result<Option<PackDescriptor>> {
        let bytes = match self.store.object_store().get(path).await {
            Ok(result) => result
                .bytes()
                .await
                .map_err(|error| {
                    StoreError::Invariant(format!(
                        "read {kind} pack locator for series {series_hash}: {error}"
                    ))
                })?
                .to_vec(),
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => {
                return Err(StoreError::Invariant(format!(
                    "get {kind} pack locator for series {series_hash}: {error}"
                )));
            }
        };
        let raw: [u8; 32] = bytes.try_into().map_err(|bytes: Vec<u8>| {
            StoreError::Invariant(format!(
                "{kind} pack locator for series {series_hash} is {} bytes, expected 32",
                bytes.len()
            ))
        })?;
        Ok(Some(PackDescriptor::new(
            series_hash,
            ObjectHash::from_bytes(raw),
        )))
    }

    async fn ensure_series_pack_locator(&self, descriptor: PackDescriptor) -> Result<()> {
        let path = Self::v2_series_pack_path(descriptor.series_hash);
        match self
            .store
            .object_store()
            .put_opts(
                &path,
                descriptor.pack_hash.as_bytes().to_vec().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = self
                    .canonical_pack_for_series(descriptor.series_hash)
                    .await?
                    .ok_or_else(|| {
                        StoreError::Invariant(format!(
                            "canonical pack locator for series {} disappeared",
                            descriptor.series_hash
                        ))
                    })?;
                if self.get_immutable_pack(existing).await?.is_none() {
                    return Err(StoreError::Invariant(format!(
                        "canonical pack locator for series {} names missing pack {}",
                        descriptor.series_hash, existing.pack_hash
                    )));
                }
                if existing.pack_hash != descriptor.pack_hash {
                    log::debug!(
                        "series {} already has verified canonical pack {}; retaining it instead of \
                         alternative segmentation {}",
                        descriptor.series_hash,
                        existing.pack_hash,
                        descriptor.pack_hash
                    );
                }
                Ok(())
            }
            Err(error) => Err(StoreError::Invariant(format!(
                "create canonical pack locator for series {}: {error}",
                descriptor.series_hash
            ))),
        }
    }

    async fn ensure_consolidated_series_pack_locator(
        &self,
        descriptor: PackDescriptor,
    ) -> Result<bool> {
        let path = Self::v2_consolidated_series_pack_path(descriptor.series_hash);
        match self
            .store
            .object_store()
            .put_opts(
                &path,
                descriptor.pack_hash.as_bytes().to_vec().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = self
                    .read_series_pack_locator(descriptor.series_hash, &path, "consolidated")
                    .await?
                    .ok_or_else(|| {
                        StoreError::Invariant(format!(
                            "consolidated pack locator for series {} disappeared",
                            descriptor.series_hash
                        ))
                    })?;
                if self.get_immutable_pack(existing).await?.is_none() {
                    return Err(StoreError::Invariant(format!(
                        "consolidated pack locator for series {} names missing pack {}",
                        descriptor.series_hash, existing.pack_hash
                    )));
                }
                if existing.pack_hash != descriptor.pack_hash {
                    return Err(StoreError::Invariant(format!(
                        "series {} already has consolidated pack {}, refusing conflicting pack {}",
                        descriptor.series_hash, existing.pack_hash, descriptor.pack_hash
                    )));
                }
                Ok(false)
            }
            Err(error) => Err(StoreError::Invariant(format!(
                "create consolidated pack locator for series {}: {error}",
                descriptor.series_hash
            ))),
        }
    }

    /// Fetch and verify one native-v2 immutable pack index.
    pub async fn get_immutable_pack(&self, descriptor: PackDescriptor) -> Result<Option<Vec<u8>>> {
        let bytes = self
            .read_content_addressed_small(
                &Self::v2_pack_path(descriptor.pack_hash),
                descriptor.pack_hash,
                "pack",
            )
            .await?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let pack = crate::content::PackIndex::decode(&bytes)
            .map_err(|error| StoreError::Invariant(format!("decode pack: {error}")))?;
        if pack.series_hash() != descriptor.series_hash {
            return Err(StoreError::Invariant(format!(
                "pack {} names series {}, expected {}",
                descriptor.pack_hash,
                pack.series_hash(),
                descriptor.series_hash
            )));
        }
        Ok(Some(bytes))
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

    /// Count canonical native-v2 payload keys without including receipts,
    /// records, packs, or Delta files.
    pub async fn immutable_object_count(&self) -> Result<u64> {
        let mut stream = self
            .store
            .object_store()
            .list(Some(&object_store::path::Path::from(V2_OBJECT_PREFIX)));
        let mut count = 0u64;
        while let Some(item) = stream.next().await {
            let metadata = item.map_err(|error| {
                StoreError::Invariant(format!("list immutable objects: {error}"))
            })?;
            if metadata
                .location
                .filename()
                .is_some_and(|name| name.starts_with("blake3="))
            {
                count = count.saturating_add(1);
            }
        }
        Ok(count)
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

    async fn verify_receiptless_object(
        &self,
        descriptor: ObjectDescriptor,
        path: &object_store::path::Path,
    ) -> Result<ObjectReceipt> {
        use futures::TryStreamExt;

        let result = self.store.object_store().get(path).await.map_err(|error| {
            StoreError::Invariant(format!(
                "read receipt-less object {}: {error}",
                descriptor.hash
            ))
        })?;
        let metadata = result.meta.clone();
        let mut stream = result.into_stream();
        let mut hasher = blake3::Hasher::new();
        let mut length = 0u64;
        while let Some(chunk) = stream.try_next().await.map_err(|error| {
            StoreError::Invariant(format!(
                "stream receipt-less object {}: {error}",
                descriptor.hash
            ))
        })? {
            let _ = hasher.update(&chunk);
            length = length.checked_add(chunk.len() as u64).ok_or_else(|| {
                StoreError::Invariant(format!(
                    "receipt-less object {} exceeds u64::MAX",
                    descriptor.hash
                ))
            })?;
        }
        let actual = ObjectHash::from_bytes(*hasher.finalize().as_bytes());
        if actual != descriptor.hash || length != metadata.size as u64 {
            return Err(StoreError::Invariant(format!(
                "receipt-less object {} has hash {} length {}, metadata length {}",
                descriptor.hash, actual, length, metadata.size
            )));
        }
        receipt_from_meta(descriptor, length, &metadata)
    }

    async fn read_receipt(&self, hash: ObjectHash) -> Result<Option<ObjectReceipt>> {
        let path = Self::v2_receipt_path(hash);
        let result = match self.store.object_store().get(&path).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => {
                return Err(StoreError::Invariant(format!(
                    "read receipt for {hash}: {error}"
                )));
            }
        };
        let bytes = result.bytes().await.map_err(|error| {
            StoreError::Invariant(format!("collect receipt for {hash}: {error}"))
        })?;
        let receipt = ObjectReceipt::decode(&bytes).map_err(|error| {
            StoreError::Invariant(format!("malformed receipt for {hash}: {error}"))
        })?;
        if receipt.payload_hash != hash {
            return Err(StoreError::Invariant(format!(
                "receipt path for {hash} names payload {}",
                receipt.payload_hash
            )));
        }
        Ok(Some(receipt))
    }

    async fn create_receipt(&self, receipt: &ObjectReceipt) -> Result<bool> {
        let path = Self::v2_receipt_path(receipt.payload_hash);
        let bytes = receipt.encode();
        match self
            .store
            .object_store()
            .put_opts(
                &path,
                bytes.clone().into(),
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
                    crate::AccessClass::ContentReceipts,
                    bytes.len() as u64,
                );
                Ok(true)
            }
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = self
                    .read_receipt(receipt.payload_hash)
                    .await?
                    .ok_or_else(|| {
                        StoreError::Invariant(format!(
                            "receipt {} disappeared after AlreadyExists",
                            receipt.payload_hash
                        ))
                    })?;
                if existing != *receipt {
                    return Err(StoreError::Invariant(format!(
                        "receipt {} conflicts with established identity",
                        receipt.payload_hash
                    )));
                }
                Ok(false)
            }
            Err(error) => Err(StoreError::Invariant(format!(
                "create receipt {}: {error}",
                receipt.payload_hash
            ))),
        }
    }

    async fn verify_receipt_identity(
        &self,
        descriptor: ObjectDescriptor,
        expected_length: u64,
        receipt: &ObjectReceipt,
    ) -> Result<()> {
        if receipt.payload_hash != descriptor.hash || receipt.byte_length != expected_length {
            return Err(StoreError::Invariant(format!(
                "receipt for {} does not match requested hash/length",
                descriptor.hash
            )));
        }
        let metadata = self
            .store
            .object_store()
            .head(&Self::v2_object_path(descriptor.hash))
            .await
            .map_err(|error| {
                StoreError::Invariant(format!(
                    "head receipt-backed object {}: {error}",
                    descriptor.hash
                ))
            })?;
        verify_receipt_metadata(receipt, &metadata)
    }

    /// Read the tip commit hash for `ref_name`, or `None` if the ref does not
    /// exist.
    pub async fn get_tip(&self, ref_name: &str) -> Result<Option<ObjectHash>> {
        Ok(self
            .current_publication(ref_name)
            .await?
            .map(|state| state.snapshot_tip))
    }

    /// Read the bytes of the object with the given hash, or `None` if absent.
    pub async fn get_object(&self, hash: ObjectHash) -> Result<Option<Vec<u8>>> {
        self.get_immutable_object(hash).await
    }

    /// Read exactly the requested native-v2 objects.
    pub async fn get_objects(&self, hashes: &[ObjectHash]) -> Result<HashMap<ObjectHash, Vec<u8>>> {
        let mut objects = HashMap::new();
        let mut unique = hashes.to_vec();
        unique.sort_unstable();
        unique.dedup();
        for hash in unique {
            if let Some(bytes) = self.get_immutable_object(hash).await? {
                let _ = objects.insert(hash, bytes);
            }
        }
        Ok(objects)
    }

    /// True if the object with the given hash is present on the remote.
    pub async fn has_object(&self, hash: ObjectHash) -> Result<bool> {
        Ok(self.get_object(hash).await?.is_some())
    }

    fn blob_path(hash: ObjectHash) -> object_store::path::Path {
        Self::v2_object_path(hash)
    }

    /// True if the external blob `hash` is already present in the remote blob
    /// store, so a producer can skip re-uploading it.
    ///
    /// Prefer [`Self::list_blobs`] when asking about more than a couple of
    /// blobs: this is one billed request per call.
    pub async fn has_blob(&self, hash: ObjectHash) -> Result<bool> {
        match self.store.object_store().head(&Self::blob_path(hash)).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(StoreError::Invariant(format!("blob head: {e}"))),
        }
    }

    /// The current Delta table version, so a caller can prove an operation
    /// (such as [`Self::publish_pack`]) advanced no commit.
    pub fn delta_version(&self) -> u64 {
        self.store.delta_version()
    }

    /// Explicit diagnostic scan of all immutable v2 pack indexes for one
    /// logical series. Ordinary publication and pull never call this.
    pub async fn diagnostic_list_pack_hashes(
        &self,
        series_hash: ObjectHash,
    ) -> Result<std::collections::HashSet<ObjectHash>> {
        use futures::StreamExt;

        let prefix = object_store::path::Path::from(V2_PACK_PREFIX);
        let mut stream = self.store.object_store().list(Some(&prefix));
        let mut out = std::collections::HashSet::new();
        while let Some(meta) = stream.next().await {
            let meta = meta.map_err(|e| StoreError::Invariant(format!("list packs: {e}")))?;
            if meta
                .location
                .as_ref()
                .starts_with(&format!("{V2_PACK_PREFIX}/by-series/"))
                || meta
                    .location
                    .as_ref()
                    .starts_with(&format!("{V2_PACK_PREFIX}/consolidated/"))
            {
                continue;
            }
            let Some(name) = meta.location.filename() else {
                continue;
            };
            let Some(hex) = name.strip_prefix("blake3=") else {
                continue;
            };
            let hash = ObjectHash::from_hex(hex).map_err(StoreError::Invariant)?;
            let Some(bytes) = self
                .read_content_addressed_small(&meta.location, hash, "pack")
                .await?
            else {
                continue;
            };
            let pack = crate::content::PackIndex::decode(&bytes).map_err(|error| {
                StoreError::Invariant(format!("decode diagnostic pack {hash}: {error}"))
            })?;
            if pack.series_hash() == series_hash {
                let _ = out.insert(hash);
            }
        }
        Ok(out)
    }

    /// Fetch one immutable native-v2 pack index.
    pub async fn get_pack_index_bytes(
        &self,
        series_hash: ObjectHash,
        pack_hash: ObjectHash,
    ) -> Result<Option<Vec<u8>>> {
        self.get_immutable_pack(PackDescriptor::new(series_hash, pack_hash))
            .await
    }

    async fn has_physical_object(&self, hash: ObjectHash) -> Result<bool> {
        Ok(self.immutable_object_size(hash).await?.is_some())
    }

    /// [`Self::publish_pack_with_known_present`] with an empty known-present
    /// set: every declared physical object is checked exactly, with no proof
    /// assumed. Use this whenever the caller does not itself know (from
    /// having just durably written them) which of a pack's physical objects
    /// are already present.
    pub async fn publish_pack(
        &self,
        series_hash: ObjectHash,
        pack_index: &crate::content::PackIndex,
        physical_blobs: &[(ObjectHash, Vec<u8>)],
    ) -> Result<ObjectHash> {
        self.publish_pack_with_known_present(
            series_hash,
            pack_index,
            physical_blobs,
            &std::collections::HashSet::new(),
        )
        .await
    }

    /// Publish one pack index and make it discoverable, uploading any of its
    /// declared physical blobs that `physical_blobs` supplies and that the
    /// remote does not already hold.
    ///
    /// `known_present` names physical object hashes the caller already proved
    /// durable in this operation. Every other declared hash is checked through
    /// its receipt-backed native-v2 key before the pack is created.
    ///
    /// Publication order is otherwise unchanged from [`Self::publish_pack`]:
    /// physical objects first (the design doc's "Physical pack index"
    /// section), pack index last, so a pack index never becomes visible
    /// while any physical object it names is missing.
    ///
    /// This never installs a fixed-key locator and never touches Delta
    /// publication state. Whole-range locator installation is reserved for
    /// [`Self::publish_consolidated_pack_with_known_present`].
    ///
    /// The write is idempotent and cheap to retry: if an advertisement
    /// already exists at `pack_index`'s own content-addressed key, this
    /// returns immediately without re-checking physical objects or
    /// re-writing the (necessarily identical) bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if `pack_index.series_hash()` does not equal
    /// `series_hash` (refusing to publish a pack under the wrong series'
    /// directory), or if any of `pack_index.physical_object_hashes()` not
    /// covered by `known_present` is still absent from the store after
    /// uploading every blob `physical_blobs` provides.
    pub async fn publish_pack_with_known_present(
        &self,
        series_hash: ObjectHash,
        pack_index: &crate::content::PackIndex,
        physical_blobs: &[(ObjectHash, Vec<u8>)],
        known_present: &std::collections::HashSet<ObjectHash>,
    ) -> Result<ObjectHash> {
        if pack_index.series_hash() != series_hash {
            return Err(StoreError::Invariant(format!(
                "refusing to publish pack under series={} for a pack index declaring series_hash={} (cross-series index)",
                series_hash.to_hex(),
                pack_index.series_hash().to_hex()
            )));
        }
        let bytes = pack_index.encode();
        let pack_hash = ObjectHash::of_bytes(&bytes);
        debug_assert_eq!(
            pack_hash,
            pack_index.hash(),
            "PackIndex::hash must equal blake3(encode())"
        );

        let mut uploaded: std::collections::HashSet<ObjectHash> = std::collections::HashSet::new();
        for (hash, blob_bytes) in physical_blobs {
            if uploaded.contains(hash)
                || known_present.contains(hash)
                || self.has_blob(*hash).await?
            {
                continue;
            }
            self.put_blob(*hash, &blob_bytes[..]).await?;
            let _ = uploaded.insert(*hash);
        }

        let mut checked: std::collections::HashSet<ObjectHash> = std::collections::HashSet::new();
        for hash in pack_index.physical_object_hashes() {
            if known_present.contains(hash) || !checked.insert(*hash) {
                continue;
            }
            if !self.has_physical_object(*hash).await? {
                return Err(StoreError::Invariant(format!(
                    "cannot publish pack {}: physical object {hash} is not present in the store",
                    pack_hash.to_hex()
                )));
            }
        }

        let descriptor = PackDescriptor::new(series_hash, pack_hash);
        let _ = self.store_immutable_pack(descriptor, &bytes).await?;
        Ok(pack_hash)
    }

    /// Publish an already-verified whole-range pack and then install its
    /// immutable consolidated locator.
    ///
    /// `manifest` must hash to `series_hash`, and the pack must verify as its
    /// complete parentless range. The caller first makes every hash in
    /// `known_present` durable through this remote. Any remaining referenced
    /// object is checked here. Pack bytes are created before the one-shot
    /// failure boundary and locator, so failure leaves the previous locator
    /// state valid and retry is physically idempotent.
    pub async fn publish_consolidated_pack_with_known_present(
        &mut self,
        series_hash: ObjectHash,
        manifest: &crate::content::SeriesManifest,
        pack_index: &crate::content::PackIndex,
        known_present: &std::collections::HashSet<ObjectHash>,
    ) -> Result<ConsolidatedPackWriteOutcome> {
        if manifest.hash() != series_hash {
            return Err(StoreError::Invariant(format!(
                "consolidated series manifest hashes to {}, expected {series_hash}",
                manifest.hash()
            )));
        }
        if pack_index.series_hash() != series_hash {
            return Err(StoreError::Invariant(format!(
                "refusing to publish consolidated pack under series={} for a pack declaring {}",
                series_hash,
                pack_index.series_hash()
            )));
        }
        crate::content::verify_complete_pack_against_manifest(series_hash, manifest, pack_index)
            .map_err(StoreError::Invariant)?;
        for hash in pack_index.physical_object_hashes() {
            if !known_present.contains(hash) && !self.has_physical_object(*hash).await? {
                return Err(StoreError::Invariant(format!(
                    "cannot publish consolidated pack: physical object {hash} is absent"
                )));
            }
        }

        let bytes = pack_index.encode();
        let pack_hash = ObjectHash::of_bytes(&bytes);
        let descriptor = PackDescriptor::new(series_hash, pack_hash);
        let (pack_created, _) = self.store_immutable_pack(descriptor, &bytes).await?;
        self.publication_stage(PublicationFailurePoint::BeforeConsolidatedLocator)?;
        let locator_created = self
            .ensure_consolidated_series_pack_locator(descriptor)
            .await?;
        Ok(ConsolidatedPackWriteOutcome {
            pack_hash,
            pack_created,
            locator_created,
        })
    }

    /// Stream a large blob's raw bytes from `reader` into the remote blob store,
    /// keyed by `hash`.  Chunks flow through a bounded buffer to a multipart
    /// upload; the bytes are hashed as they pass so a value can never be stored
    /// under a key it does not equal.  Never collects the whole blob in memory.
    ///
    /// Backpressure is applied so a fast local reader cannot outrun a slow
    /// upload.  Keeping the multipart handle here, rather than delegating the
    /// trailing-part flush to `WriteMultipart::finish`, also guarantees every
    /// failed or refused part can be followed by an explicit abort.
    pub async fn put_blob<R>(&self, hash: ObjectHash, mut reader: R) -> Result<()>
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        let _ = self
            .put_immutable_object_stream(
                ObjectDescriptor::new(hash, crate::content::ContentObjectKind::RawBlob),
                &mut reader,
            )
            .await?;
        Ok(())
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

    /// Open a streaming reader over a large blob's raw bytes by hash, or `None`
    /// if absent.  The body streams from object storage chunk by chunk; the
    /// caller re-hashes as it consumes so a multi-gigabyte blob never lands in a
    /// single buffer.  Unlike an in-memory fetch, integrity is the consumer's
    /// responsibility -- it must verify the streamed bytes hash to `hash`.
    pub async fn get_blob_reader(
        &self,
        hash: ObjectHash,
    ) -> Result<Option<Box<dyn tokio::io::AsyncRead + Unpin + Send>>> {
        self.get_immutable_object_reader(hash).await
    }
}

fn receipt_from_put(
    descriptor: ObjectDescriptor,
    byte_length: u64,
    result: &PutResult,
) -> Result<ObjectReceipt> {
    ObjectReceipt::new(
        descriptor.hash,
        byte_length,
        result.e_tag.clone(),
        result.version.clone(),
    )
    .map_err(StoreError::Invariant)
}

fn receipt_from_meta(
    descriptor: ObjectDescriptor,
    byte_length: u64,
    metadata: &ObjectMeta,
) -> Result<ObjectReceipt> {
    ObjectReceipt::new(
        descriptor.hash,
        byte_length,
        metadata.e_tag.clone(),
        metadata.version.clone(),
    )
    .map_err(StoreError::Invariant)
}

fn verify_receipt_metadata(receipt: &ObjectReceipt, metadata: &ObjectMeta) -> Result<()> {
    if metadata.size != receipt.byte_length {
        return Err(StoreError::Invariant(format!(
            "receipt-backed object {} has size {}, expected {}",
            receipt.payload_hash, metadata.size, receipt.byte_length
        )));
    }
    if receipt
        .e_tag
        .as_ref()
        .is_some_and(|expected| metadata.e_tag.as_ref() != Some(expected))
    {
        return Err(StoreError::Invariant(format!(
            "receipt-backed object {} ETag changed",
            receipt.payload_hash
        )));
    }
    if receipt
        .version
        .as_ref()
        .is_some_and(|expected| metadata.version.as_ref() != Some(expected))
    {
        return Err(StoreError::Invariant(format!(
            "receipt-backed object {} version changed",
            receipt.payload_hash
        )));
    }
    Ok(())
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
    async fn immutable_payload_retry_is_physically_unique() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let bytes = b"immutable payload".to_vec();
        let descriptor = ObjectDescriptor::new(
            ObjectHash::of_bytes(&bytes),
            crate::content::ContentObjectKind::RawBlob,
        );
        let first = remote
            .put_immutable_object(descriptor, &bytes)
            .await
            .unwrap();
        assert!(first.payload_created);
        assert!(first.receipt_created);
        let retry = remote
            .put_immutable_object(descriptor, &bytes)
            .await
            .unwrap();
        assert!(!retry.payload_created);
        assert!(!retry.receipt_created);
        assert_eq!(remote.immutable_object_count().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn concurrent_immutable_create_converges_to_one_payload() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let bytes = b"concurrent payload".to_vec();
        let descriptor = ObjectDescriptor::new(
            ObjectHash::of_bytes(&bytes),
            crate::content::ContentObjectKind::RawBlob,
        );
        let (left, right) = tokio::join!(
            remote.put_immutable_object(descriptor, &bytes),
            remote.put_immutable_object(descriptor, &bytes)
        );
        let left = left.unwrap();
        let right = right.unwrap();
        assert_eq!(
            usize::from(left.payload_created) + usize::from(right.payload_created),
            1
        );
        assert_eq!(remote.immutable_object_count().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn concurrent_publishers_fail_on_a_conflicting_canonical_key() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let expected = b"expected payload".to_vec();
        let descriptor = ObjectDescriptor::new(
            ObjectHash::of_bytes(&expected),
            crate::content::ContentObjectKind::RawBlob,
        );
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::v2_object_path(descriptor.hash),
                b"conflicting publisher bytes".to_vec().into(),
            )
            .await
            .unwrap();
        let (left, right) = tokio::join!(
            remote.put_immutable_object(descriptor, &expected),
            remote.put_immutable_object(descriptor, &expected)
        );
        assert!(left.unwrap_err().to_string().contains("conflicting bytes"));
        assert!(right.unwrap_err().to_string().contains("conflicting bytes"));
    }

    #[tokio::test]
    async fn receiptless_payload_is_verified_once_and_receipted() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let bytes = b"interrupted create".to_vec();
        let descriptor = ObjectDescriptor::new(
            ObjectHash::of_bytes(&bytes),
            crate::content::ContentObjectKind::RawBlob,
        );
        remote
            .store
            .object_store()
            .put_opts(
                &ContentRemote::v2_object_path(descriptor.hash),
                bytes.clone().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await
            .unwrap();
        let outcome = remote
            .put_immutable_object(descriptor, &bytes)
            .await
            .unwrap();
        assert!(!outcome.payload_created);
        assert!(outcome.receipt_created);
        assert!(
            remote
                .read_receipt(descriptor.hash)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn malformed_receipt_and_conflicting_existing_payload_fail_closed() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let bytes = b"valid payload".to_vec();
        let descriptor = ObjectDescriptor::new(
            ObjectHash::of_bytes(&bytes),
            crate::content::ContentObjectKind::RawBlob,
        );
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::v2_object_path(descriptor.hash),
                bytes.clone().into(),
            )
            .await
            .unwrap();
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::v2_receipt_path(descriptor.hash),
                b"malformed".to_vec().into(),
            )
            .await
            .unwrap();
        let error = remote
            .put_immutable_object(descriptor, &bytes)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("malformed receipt"));

        let other = b"expected bytes".to_vec();
        let other_descriptor = ObjectDescriptor::new(
            ObjectHash::of_bytes(&other),
            crate::content::ContentObjectKind::RawBlob,
        );
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::v2_object_path(other_descriptor.hash),
                b"conflicting bytes".to_vec().into(),
            )
            .await
            .unwrap();
        let error = remote
            .put_immutable_object(other_descriptor, &other)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("conflicting bytes"));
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
