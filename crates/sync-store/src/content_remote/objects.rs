// SPDX-License-Identifier: Apache-2.0

//! Create and read native immutable payloads, verify their receipts, and clean up staged uploads.

use super::{ContentRemote, V2_OBJECT_PREFIX, V2_UPLOAD_PREFIX};
use crate::content::{ObjectDescriptor, ObjectHash, ObjectReceipt};
use crate::error::{Result, StoreError};
use futures::StreamExt;
use object_store::{ObjectMeta, ObjectStoreExt, PutMode, PutOptions, PutResult};
use std::collections::HashMap;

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

/// Physical effect of one explicit stale-upload cleanup.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UploadCleanupOutcome {
    /// Staging objects deleted.
    pub objects_deleted: usize,
    /// Staging bytes deleted.
    pub bytes_deleted: u64,
}

impl ContentRemote {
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
    /// This makes one billed metadata request per call.
    pub async fn has_blob(&self, hash: ObjectHash) -> Result<bool> {
        match self.store.object_store().head(&Self::blob_path(hash)).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(StoreError::Invariant(format!("blob head: {e}"))),
        }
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
    use uuid::Uuid;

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
}
