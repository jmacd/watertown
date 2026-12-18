// SPDX-License-Identifier: Apache-2.0

//! Stage the plain payload bytes referenced by a recovery capsule.

use crate::content_tree::MaterializedObjects;
use crate::{Ship, StewardError};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use sync_store::{CapsuleObject, ObjectHash};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Disk-backed capsule payload closure.
#[derive(Debug)]
pub struct CapsulePayloads {
    directory: tempfile::TempDir,
    objects: BTreeMap<ObjectHash, CapsuleObject>,
}

impl CapsulePayloads {
    pub(super) fn new() -> Result<Self, StewardError> {
        Ok(Self {
            directory: tempfile::tempdir().map_err(|error| {
                StewardError::Content(format!("create capsule staging directory: {error}"))
            })?,
            objects: BTreeMap::new(),
        })
    }

    /// Directory containing payload files named `blake3=<hash>`.
    #[must_use]
    pub fn objects_dir(&self) -> &Path {
        self.directory.path()
    }

    /// Number of distinct staged payload objects.
    #[must_use]
    pub fn len(&self) -> usize {
        self.objects.len()
    }

    /// Whether no payload objects are staged.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    /// Path of a staged payload.
    #[must_use]
    pub fn path(&self, hash: ObjectHash) -> PathBuf {
        self.directory
            .path()
            .join(format!("blake3={}", hash.to_hex()))
    }

    /// Staged payload descriptors in hash order.
    pub fn objects(&self) -> impl Iterator<Item = &CapsuleObject> {
        self.objects.values()
    }

    pub(super) fn omit_empty_file(&mut self, hash: ObjectHash) {
        let _ = self.objects.remove(&hash);
    }

    pub(super) async fn stage(
        &mut self,
        ship: &Ship,
        materialized: &MaterializedObjects,
        hash: ObjectHash,
    ) -> Result<CapsuleObject, StewardError> {
        if let Some(existing) = self.objects.get(&hash) {
            return Ok(existing.clone());
        }
        if let Some(object) = materialized.inline.get(&hash) {
            return self.insert_payload(object.bytes.clone());
        }
        if !materialized.external_blobs.contains(&hash) {
            return Err(StewardError::Content(format!(
                "content object {hash} is missing"
            )));
        }
        let mut reader = ship
            .data_persistence()
            .open_large_file_reader_by_hash(&hash.to_hex())
            .await
            .map_err(|error| StewardError::Content(format!("open large file {hash}: {error}")))?;
        let partial = self
            .objects_dir()
            .join(format!(".partial-{}", hash.to_hex()));
        let mut file = tokio::fs::File::create(&partial).await.map_err(|error| {
            StewardError::Content(format!("create staged capsule payload {hash}: {error}"))
        })?;
        let mut hasher = blake3::Hasher::new();
        let mut size = 0u64;
        let mut buffer = vec![0u8; 1024 * 1024];
        loop {
            let count = reader.read(&mut buffer).await.map_err(|error| {
                StewardError::Content(format!("read large file {hash}: {error}"))
            })?;
            if count == 0 {
                break;
            }
            size = size.checked_add(count as u64).ok_or_else(|| {
                StewardError::Content(format!("capsule payload {hash} exceeds u64::MAX"))
            })?;
            let _ = hasher.update(&buffer[..count]);
            file.write_all(&buffer[..count]).await.map_err(|error| {
                StewardError::Content(format!("stage large file {hash}: {error}"))
            })?;
        }
        file.flush().await.map_err(|error| {
            StewardError::Content(format!("flush staged capsule payload {hash}: {error}"))
        })?;
        drop(file);
        let computed = ObjectHash::from_bytes(*hasher.finalize().as_bytes());
        if computed != hash {
            let _ = tokio::fs::remove_file(&partial).await;
            return Err(StewardError::Content(format!(
                "payload bytes hash to {computed}, expected {hash}"
            )));
        }
        tokio::fs::rename(&partial, self.path(hash))
            .await
            .map_err(|error| {
                StewardError::Content(format!("finish staged capsule payload {hash}: {error}"))
            })?;
        let object = CapsuleObject { hash, size };
        let _ = self.objects.insert(hash, object.clone());
        Ok(object)
    }

    fn insert_payload(&mut self, bytes: Vec<u8>) -> Result<CapsuleObject, StewardError> {
        let hash = ObjectHash::of_bytes(&bytes);
        let size = u64::try_from(bytes.len())
            .map_err(|_| StewardError::Content("capsule payload exceeds u64::MAX".to_string()))?;
        let object = CapsuleObject { hash, size };
        if let Some(existing) = self.objects.get(&hash) {
            if existing.size != size {
                return Err(StewardError::Content(format!(
                    "capsule payload hash collision at {hash}"
                )));
            }
            return Ok(existing.clone());
        }
        std::fs::write(self.path(hash), &bytes).map_err(|error| {
            StewardError::Content(format!("stage capsule payload {hash}: {error}"))
        })?;
        let _ = self.objects.insert(hash, object.clone());
        Ok(object)
    }
}
