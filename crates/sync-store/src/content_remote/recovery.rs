// SPDX-License-Identifier: Apache-2.0

//! Publish and read verified recovery generations. The latest ref is written
//! after the payloads, manifest, and recovery artifacts are durable.

mod bootstrap;
mod gc;

pub use bootstrap::RecoveryRecipePublishOutcome;
pub use gc::{
    CapsuleGcObject, CapsuleGcPlan, capsule_gc_plan_bytes, capsule_gc_plan_hash,
    decode_capsule_gc_plan,
};

use super::ContentRemote;
use crate::content::{
    CapsuleManifest, ObjectHash, capsule_manifest_bytes, capsule_root, decode_capsule_manifest,
    verify_capsule_payload_directory, verify_capsule_payloads,
    verify_incremental_capsule_payload_directory,
};
use crate::error::{Result, StoreError};
use futures::StreamExt;
use object_store::{ObjectStoreExt, PutMode, PutOptions};
use std::path::Path;
use uuid::Uuid;

const CAPSULE_PREFIX: &str = "recovery";
const CAPSULE_HISTORY_LIMIT: usize = 3;

const CAPSULE_README: &str = include_str!("../../recovery/watertown.commit.v1/CAPSULE-README.md");
const CAPSULE_FORMAT: &str = include_str!("../../recovery/watertown.commit.v1/CAPSULE-FORMAT.md");
const CAPSULE_TOOL: &str = include_str!("../../recovery/watertown.commit.v1/capsule.py");
const CAPSULE_PARQUET_SCHEMA: &str =
    include_str!("../../recovery/watertown.commit.v1/parquet_schema.py");
const CAPSULE_REQUIREMENTS: &str =
    include_str!("../../recovery/watertown.commit.v1/capsule-requirements.lock");
const CAPSULE_RECOVER: &str = include_str!("../../recovery/watertown.commit.v1/recover.sh");

/// Result of publishing one verified recovery-capsule generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapsulePublishOutcome {
    /// Capsule manifest root and generation identifier.
    pub root: ObjectHash,
    /// Number of previously absent payload objects uploaded.
    pub payloads_uploaded: usize,
    /// Total distinct payload objects referenced by the generation.
    pub payloads_total: usize,
}

#[derive(Clone, PartialEq, Eq)]
enum CapsuleRefVersion {
    Missing,
    Present { root: ObjectHash },
}

const CAPSULE_PUBLISH_LOCK_STALE_MICROS: i64 = 15 * 60 * 1_000_000;

impl ContentRemote {
    /// Publish a complete portable recovery-capsule generation.
    ///
    /// Plain payload objects are written first, followed by the manifest and
    /// generated recovery artifacts. `recovery/refs/latest` is updated last,
    /// so interruption leaves the previous verified generation current.
    ///
    /// # Errors
    ///
    /// Returns an error if the manifest is invalid, the supplied payload
    /// closure differs from the manifest, any payload bytes disagree with
    /// their key/declared size, or object-store publication fails.
    pub async fn publish_capsule(
        &self,
        manifest: &CapsuleManifest,
        payloads: &std::collections::BTreeMap<ObjectHash, Vec<u8>>,
    ) -> Result<CapsulePublishOutcome> {
        let root = capsule_root(manifest).map_err(StoreError::Invariant)?;
        let manifest_bytes = capsule_manifest_bytes(manifest).map_err(StoreError::Invariant)?;
        let declared = manifest.payload_objects().map_err(StoreError::Invariant)?;
        verify_capsule_payloads(manifest, payloads).map_err(StoreError::Invariant)?;
        if declared.len() != payloads.len() {
            return Err(StoreError::Invariant(format!(
                "capsule declares {} payloads but publisher supplied {}",
                declared.len(),
                payloads.len()
            )));
        }

        self.with_capsule_publish_lock(async {
            let expected_ref = self.capsule_ref_version().await?;
            let mut uploaded = 0usize;
            for object in &declared {
                let bytes = payloads.get(&object.hash).ok_or_else(|| {
                    StoreError::Invariant(format!(
                        "capsule payload {} was not supplied",
                        object.hash
                    ))
                })?;
                if ObjectHash::of_bytes(bytes) != object.hash {
                    return Err(StoreError::Invariant(format!(
                        "capsule payload bytes do not hash to {}",
                        object.hash
                    )));
                }
                if u64::try_from(bytes.len()).ok() != Some(object.size) {
                    return Err(StoreError::Invariant(format!(
                        "capsule payload {} has size {}, expected {}",
                        object.hash,
                        bytes.len(),
                        object.size
                    )));
                }
                let path = Self::capsule_payload_path(object.hash);
                self.store
                    .object_store()
                    .put(&path, bytes.clone().into())
                    .await
                    .map_err(|error| {
                        StoreError::Invariant(format!(
                            "publish capsule payload {}: {error}",
                            object.hash
                        ))
                    })?;
                uploaded += 1;
            }

            self.finish_capsule_publication_locked(
                root,
                manifest_bytes,
                &declared,
                uploaded,
                expected_ref,
            )
            .await
        })
        .await
    }

    /// Publish a capsule whose payload closure is staged as
    /// `blake3=<hash>` files in `objects_dir`.
    ///
    /// Payload files are verified before publication and loaded one at a time,
    /// avoiding retention of the complete capsule closure in memory.
    pub async fn publish_capsule_directory(
        &self,
        manifest: &CapsuleManifest,
        objects_dir: &Path,
    ) -> Result<CapsulePublishOutcome> {
        let root = capsule_root(manifest).map_err(StoreError::Invariant)?;
        let manifest_bytes = capsule_manifest_bytes(manifest).map_err(StoreError::Invariant)?;
        let declared = manifest.payload_objects().map_err(StoreError::Invariant)?;
        verify_capsule_payload_directory(manifest, objects_dir).map_err(StoreError::Invariant)?;

        self.with_capsule_publish_lock(async {
            let expected_ref = self.capsule_ref_version().await?;
            let mut uploaded = 0usize;
            for object in &declared {
                let source = objects_dir.join(format!("blake3={}", object.hash.to_hex()));
                let file = tokio::fs::File::open(&source).await.map_err(|error| {
                    StoreError::Invariant(format!(
                        "open staged capsule payload {}: {error}",
                        object.hash
                    ))
                })?;
                let path = Self::capsule_payload_path(object.hash);
                self.put_hashed_object(path, object.hash, Some(object.size), file)
                    .await
                    .map_err(|error| {
                        StoreError::Invariant(format!(
                            "publish capsule payload {}: {error}",
                            object.hash
                        ))
                    })?;
                uploaded += 1;
            }

            self.finish_capsule_publication_locked(
                root,
                manifest_bytes,
                &declared,
                uploaded,
                expected_ref,
            )
            .await
        })
        .await
    }

    /// Publish a capsule that inherits unstaged payloads from `prior`.
    ///
    /// Every unstaged descriptor must occur identically in the current remote
    /// generation, and every reused remote payload is streamed and verified
    /// against its declared hash and size. Newly staged payloads are streamed
    /// and verified as usual. Publication is refused if `prior` is no longer
    /// the current generation.
    pub async fn publish_capsule_incremental(
        &self,
        manifest: &CapsuleManifest,
        objects_dir: &Path,
        prior: &CapsuleManifest,
    ) -> Result<CapsulePublishOutcome> {
        let root = capsule_root(manifest).map_err(StoreError::Invariant)?;
        let manifest_bytes = capsule_manifest_bytes(manifest).map_err(StoreError::Invariant)?;
        let declared = manifest.payload_objects().map_err(StoreError::Invariant)?;
        let prior_root = capsule_root(prior).map_err(StoreError::Invariant)?;
        verify_incremental_capsule_payload_directory(manifest, prior, objects_dir)
            .map_err(StoreError::Invariant)?;
        let prior_objects = prior
            .payload_objects()
            .map_err(StoreError::Invariant)?
            .into_iter()
            .map(|object| (object.hash, object.size))
            .collect::<std::collections::HashMap<_, _>>();
        self.with_capsule_publish_lock(async {
            let _ = self.require_current_capsule(prior_root).await?;

            let mut uploaded = 0usize;
            for object in &declared {
                let source = objects_dir.join(format!("blake3={}", object.hash.to_hex()));
                let staged = tokio::fs::try_exists(&source).await.map_err(|error| {
                    StoreError::Invariant(format!(
                        "inspect staged capsule payload {}: {error}",
                        object.hash
                    ))
                })?;
                if prior_objects.get(&object.hash) == Some(&object.size) {
                    self.verify_remote_capsule_payload(object.hash, object.size)
                        .await?;
                    continue;
                }
                if !staged {
                    return Err(StoreError::Invariant(format!(
                        "unstaged capsule payload {} is not inherited from the prior generation",
                        object.hash
                    )));
                }
                let file = tokio::fs::File::open(&source).await.map_err(|error| {
                    StoreError::Invariant(format!(
                        "open staged capsule payload {}: {error}",
                        object.hash
                    ))
                })?;
                self.put_hashed_object(
                    Self::capsule_payload_path(object.hash),
                    object.hash,
                    Some(object.size),
                    file,
                )
                .await
                .map_err(|error| {
                    StoreError::Invariant(format!(
                        "publish capsule payload {}: {error}",
                        object.hash
                    ))
                })?;
                uploaded += 1;
            }

            let expected_ref = self.require_current_capsule(prior_root).await?;
            self.finish_capsule_publication_locked(
                root,
                manifest_bytes,
                &declared,
                uploaded,
                expected_ref,
            )
            .await
        })
        .await
    }

    async fn capsule_ref_version(&self) -> Result<CapsuleRefVersion> {
        let result = match self
            .store
            .object_store()
            .get(&Self::capsule_latest_path())
            .await
        {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(CapsuleRefVersion::Missing),
            Err(error) => {
                return Err(StoreError::Invariant(format!(
                    "get capsule latest ref version: {error}"
                )));
            }
        };
        let bytes = result.bytes().await.map_err(|error| {
            StoreError::Invariant(format!("read capsule latest ref version: {error}"))
        })?;
        let text = std::str::from_utf8(&bytes)
            .map_err(|error| StoreError::Invariant(format!("capsule ref is not UTF-8: {error}")))?
            .trim_end();
        let root = ObjectHash::from_hex(text).map_err(StoreError::Invariant)?;
        Ok(CapsuleRefVersion::Present { root })
    }

    async fn require_current_capsule(&self, expected: ObjectHash) -> Result<CapsuleRefVersion> {
        let current = self.capsule_ref_version().await?;
        let CapsuleRefVersion::Present { root, .. } = &current else {
            return Err(StoreError::Invariant(
                "incremental capsule publication requires a current generation".to_string(),
            ));
        };
        if *root != expected {
            return Err(StoreError::Invariant(format!(
                "capsule generation changed during incremental publication: expected {expected}, current {}",
                root
            )));
        }
        Ok(current)
    }

    async fn finish_capsule_publication_locked(
        &self,
        root: ObjectHash,
        manifest_bytes: Vec<u8>,
        declared: &[crate::content::CapsuleObject],
        uploaded: usize,
        expected_ref: CapsuleRefVersion,
    ) -> Result<CapsulePublishOutcome> {
        let manifest_path = Self::capsule_manifest_path(root);
        self.store
            .object_store()
            .put(&manifest_path, manifest_bytes.into())
            .await
            .map_err(|error| StoreError::Invariant(format!("publish capsule manifest: {error}")))?;

        let object_list = capsule_object_list(root, declared);
        let checksums = capsule_checksums(declared);
        let artifacts = [
            ("objects.list", object_list.into_bytes()),
            ("checksums", checksums.into_bytes()),
            ("RUNBOOK.txt", capsule_runbook(root).into_bytes()),
            ("download-az.sh", capsule_az_script(root).into_bytes()),
            ("download-mc.sh", capsule_mc_script(root).into_bytes()),
            ("CAPSULE-README.md", CAPSULE_README.as_bytes().to_vec()),
            ("CAPSULE-FORMAT.md", CAPSULE_FORMAT.as_bytes().to_vec()),
            ("capsule.py", CAPSULE_TOOL.as_bytes().to_vec()),
            (
                "parquet_schema.py",
                CAPSULE_PARQUET_SCHEMA.as_bytes().to_vec(),
            ),
            (
                "capsule-requirements.lock",
                CAPSULE_REQUIREMENTS.as_bytes().to_vec(),
            ),
            ("recover.sh", CAPSULE_RECOVER.as_bytes().to_vec()),
        ];
        for (name, bytes) in artifacts {
            let path = Self::capsule_generation_path(root, name);
            self.store
                .object_store()
                .put(&path, bytes.into())
                .await
                .map_err(|error| {
                    StoreError::Invariant(format!("publish capsule artifact {name}: {error}"))
                })?;
        }

        self.finish_capsule_refs_locked(root, expected_ref).await?;

        Ok(CapsulePublishOutcome {
            root,
            payloads_uploaded: uploaded,
            payloads_total: declared.len(),
        })
    }

    async fn finish_capsule_refs_locked(
        &self,
        root: ObjectHash,
        expected_ref: CapsuleRefVersion,
    ) -> Result<()> {
        let current = self.capsule_ref_version().await?;
        if current != expected_ref {
            return Err(StoreError::Invariant(
                "capsule latest ref changed before publication lock was acquired".to_string(),
            ));
        }
        let prior_history = self.capsule_history_bytes().await?;
        self.merge_capsule_history(root).await?;
        // Ref last: readers cannot discover this root before every generation
        // dependency and recovery artifact is durable.
        let latest = self
            .store
            .object_store()
            .put(
                &Self::capsule_latest_path(),
                format!("{}\n", root.to_hex()).into_bytes().into(),
            )
            .await;
        if let Err(error) = latest {
            let publish_error =
                StoreError::Invariant(format!("publish capsule latest ref: {error}"));
            return match self.restore_capsule_history(prior_history).await {
                Ok(()) => Err(publish_error),
                Err(restore_error) => Err(StoreError::Invariant(format!(
                    "{publish_error}; restore capsule history after failed latest ref: \
                     {restore_error}"
                ))),
            };
        }
        Ok(())
    }

    async fn acquire_capsule_publish_lock(&self) -> Result<Vec<u8>> {
        let path = Self::capsule_publish_lock_path();
        let created = chrono::Utc::now().timestamp_micros();
        let token = format!("{created}\n{}\n", Uuid::new_v4()).into_bytes();
        let result = self
            .store
            .object_store()
            .put_opts(
                &path,
                token.clone().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await;
        match result {
            Ok(_) => Ok(token),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = self
                    .store
                    .object_store()
                    .get(&path)
                    .await
                    .map_err(|error| {
                        StoreError::Invariant(format!("read capsule publication lock: {error}"))
                    })?
                    .bytes()
                    .await
                    .map_err(|error| {
                        StoreError::Invariant(format!("collect capsule publication lock: {error}"))
                    })?;
                let text = std::str::from_utf8(&existing).map_err(|error| {
                    StoreError::Invariant(format!("capsule publication lock is not UTF-8: {error}"))
                })?;
                let timestamp = text
                    .lines()
                    .next()
                    .ok_or_else(|| {
                        StoreError::Invariant(
                            "capsule publication lock has no timestamp".to_string(),
                        )
                    })?
                    .parse::<i64>()
                    .map_err(|error| {
                        StoreError::Invariant(format!(
                            "capsule publication lock timestamp is invalid: {error}"
                        ))
                    })?;
                let age = created.saturating_sub(timestamp);
                if age > CAPSULE_PUBLISH_LOCK_STALE_MICROS {
                    return Err(StoreError::Invariant(format!(
                        "stale capsule publication lock is {age} microseconds old; inspect and remove it explicitly"
                    )));
                }

                Err(StoreError::Invariant(
                    "another capsule publication holds the remote lock".to_string(),
                ))
            }
            Err(error) => Err(StoreError::Invariant(format!(
                "acquire capsule publication lock: {error}"
            ))),
        }
    }

    async fn with_capsule_publish_lock<T>(
        &self,
        operation: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let lock = self.acquire_capsule_publish_lock().await?;
        let result = operation.await;
        let release = self.release_capsule_publish_lock(&lock).await;
        match (result, release) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(error), Err(release_error)) => Err(StoreError::Invariant(format!(
                "{error}; release capsule publication lock: {release_error}"
            ))),
        }
    }

    async fn release_capsule_publish_lock(&self, token: &[u8]) -> Result<()> {
        let path = Self::capsule_publish_lock_path();
        let current = self
            .store
            .object_store()
            .get(&path)
            .await
            .map_err(|error| {
                StoreError::Invariant(format!("read capsule publication lock: {error}"))
            })?
            .bytes()
            .await
            .map_err(|error| {
                StoreError::Invariant(format!("collect capsule publication lock: {error}"))
            })?;
        if current.as_ref() != token {
            return Err(StoreError::Invariant(
                "capsule publication lock ownership changed".to_string(),
            ));
        }
        self.store
            .object_store()
            .delete(&path)
            .await
            .map_err(|error| {
                StoreError::Invariant(format!("release capsule publication lock: {error}"))
            })
    }

    async fn merge_capsule_history(&self, root: ObjectHash) -> Result<()> {
        let mut history = self.capsule_roots().await?;
        history.retain(|prior| *prior != root);
        history.insert(0, root);
        history.truncate(CAPSULE_HISTORY_LIMIT);
        let history_bytes = history
            .iter()
            .map(ObjectHash::to_hex)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        self.store
            .object_store()
            .put(
                &Self::capsule_history_path(),
                history_bytes.into_bytes().into(),
            )
            .await
            .map_err(|error| {
                StoreError::Invariant(format!("publish capsule history ref: {error}"))
            })?;
        Ok(())
    }

    async fn capsule_history_bytes(&self) -> Result<Option<Vec<u8>>> {
        match self
            .store
            .object_store()
            .get(&Self::capsule_history_path())
            .await
        {
            Ok(result) => result
                .bytes()
                .await
                .map(|bytes| Some(bytes.to_vec()))
                .map_err(|error| StoreError::Invariant(format!("read capsule history: {error}"))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(StoreError::Invariant(format!(
                "get capsule history: {error}"
            ))),
        }
    }

    async fn restore_capsule_history(&self, prior: Option<Vec<u8>>) -> Result<()> {
        let path = Self::capsule_history_path();
        match prior {
            Some(bytes) => self
                .store
                .object_store()
                .put(&path, bytes.into())
                .await
                .map(|_| ())
                .map_err(|error| {
                    StoreError::Invariant(format!("restore capsule history ref: {error}"))
                }),
            None => self
                .store
                .object_store()
                .delete(&path)
                .await
                .map_err(|error| {
                    StoreError::Invariant(format!("remove new capsule history ref: {error}"))
                }),
        }
    }

    /// Read and validate the latest capsule manifest, if one is published.
    pub async fn latest_capsule(&self) -> Result<Option<(ObjectHash, CapsuleManifest)>> {
        let reference = match self
            .store
            .object_store()
            .get(&Self::capsule_latest_path())
            .await
        {
            Ok(result) => result
                .bytes()
                .await
                .map_err(|error| StoreError::Invariant(format!("read capsule ref: {error}")))?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => {
                return Err(StoreError::Invariant(format!(
                    "get capsule latest ref: {error}"
                )));
            }
        };
        let root_text = std::str::from_utf8(&reference)
            .map_err(|error| StoreError::Invariant(format!("capsule ref is not UTF-8: {error}")))?
            .trim_end();
        let root = ObjectHash::from_hex(root_text).map_err(StoreError::Invariant)?;
        let manifest = self.capsule_manifest(root).await?;
        Ok(Some((root, manifest)))
    }

    /// Read and validate one retained capsule manifest by root.
    pub async fn capsule_manifest(&self, root: ObjectHash) -> Result<CapsuleManifest> {
        let bytes = self
            .store
            .object_store()
            .get(&Self::capsule_manifest_path(root))
            .await
            .map_err(|error| StoreError::Invariant(format!("get capsule manifest: {error}")))?
            .bytes()
            .await
            .map_err(|error| StoreError::Invariant(format!("read capsule manifest: {error}")))?;
        let manifest = decode_capsule_manifest(&bytes).map_err(StoreError::Invariant)?;
        let computed = capsule_root(&manifest).map_err(StoreError::Invariant)?;
        if computed != root {
            return Err(StoreError::Invariant(format!(
                "capsule manifest hashes to {computed}, latest ref names {root}"
            )));
        }
        Ok(manifest)
    }

    /// Retained verified capsule roots, newest first.
    pub async fn capsule_roots(&self) -> Result<Vec<ObjectHash>> {
        let bytes = match self.capsule_history_bytes().await? {
            Some(bytes) => bytes,
            None => return Ok(Vec::new()),
        };
        let text = std::str::from_utf8(&bytes).map_err(|error| {
            StoreError::Invariant(format!("capsule history is not UTF-8: {error}"))
        })?;
        let mut roots = Vec::new();
        for line in text.lines() {
            if line.is_empty() {
                return Err(StoreError::Invariant(
                    "capsule history contains an empty root".to_string(),
                ));
            }
            if line.bytes().any(|byte| byte.is_ascii_uppercase()) {
                return Err(StoreError::Invariant(
                    "capsule history root is not lowercase hexadecimal".to_string(),
                ));
            }
            let root = ObjectHash::from_hex(line).map_err(StoreError::Invariant)?;
            if roots.contains(&root) {
                return Err(StoreError::Invariant(format!(
                    "capsule history repeats root {root}"
                )));
            }
            roots.push(root);
        }
        if roots.len() > CAPSULE_HISTORY_LIMIT {
            return Err(StoreError::Invariant(format!(
                "capsule history contains {} roots, limit is {CAPSULE_HISTORY_LIMIT}",
                roots.len()
            )));
        }
        Ok(roots)
    }

    fn capsule_payload_path(hash: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!("{CAPSULE_PREFIX}/objects/blake3={}", hash.to_hex()))
    }

    async fn verify_remote_capsule_payload(
        &self,
        expected_hash: ObjectHash,
        expected_size: u64,
    ) -> Result<()> {
        let result = self
            .store
            .object_store()
            .get(&Self::capsule_payload_path(expected_hash))
            .await
            .map_err(|error| {
                StoreError::Invariant(format!(
                    "read inherited capsule payload {expected_hash}: {error}"
                ))
            })?;
        let mut stream = result.into_stream();
        let mut hasher = blake3::Hasher::new();
        let mut size = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| {
                StoreError::Invariant(format!(
                    "stream inherited capsule payload {expected_hash}: {error}"
                ))
            })?;
            size = size.checked_add(chunk.len() as u64).ok_or_else(|| {
                StoreError::Invariant(format!(
                    "inherited capsule payload {expected_hash} exceeds u64::MAX"
                ))
            })?;
            hasher.update(&chunk);
        }
        let computed_hash = ObjectHash::from_bytes(*hasher.finalize().as_bytes());
        if computed_hash != expected_hash || size != expected_size {
            return Err(StoreError::Invariant(format!(
                "inherited capsule payload {expected_hash} has hash {computed_hash} and size \
                 {size}, expected hash {expected_hash} and size {expected_size}"
            )));
        }
        Ok(())
    }

    #[cfg(test)]
    async fn list_capsule_payloads(&self) -> Result<std::collections::HashSet<ObjectHash>> {
        let prefix = object_store::path::Path::from(format!("{CAPSULE_PREFIX}/objects"));
        let mut stream = self.store.object_store().list(Some(&prefix));
        let mut hashes = std::collections::HashSet::new();
        while let Some(result) = stream.next().await {
            let metadata = result.map_err(|error| {
                StoreError::Invariant(format!("list capsule payloads: {error}"))
            })?;
            let Some(name) = metadata.location.filename() else {
                continue;
            };
            let Some(hex) = name.strip_prefix("blake3=") else {
                continue;
            };
            if let Ok(hash) = ObjectHash::from_hex(hex) {
                let _ = hashes.insert(hash);
            }
        }
        Ok(hashes)
    }

    fn capsule_manifest_path(root: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!("{CAPSULE_PREFIX}/manifests/{}.json", root.to_hex()))
    }

    fn capsule_generation_path(root: ObjectHash, name: &str) -> object_store::path::Path {
        object_store::path::Path::from(format!(
            "{CAPSULE_PREFIX}/generations/{}/{name}",
            root.to_hex()
        ))
    }

    fn capsule_latest_path() -> object_store::path::Path {
        object_store::path::Path::from(format!("{CAPSULE_PREFIX}/refs/latest"))
    }

    fn capsule_history_path() -> object_store::path::Path {
        object_store::path::Path::from(format!("{CAPSULE_PREFIX}/refs/history"))
    }

    fn capsule_publish_lock_path() -> object_store::path::Path {
        object_store::path::Path::from(format!("{CAPSULE_PREFIX}/locks/publish"))
    }
}

fn capsule_object_list(root: ObjectHash, objects: &[crate::content::CapsuleObject]) -> String {
    let root = root.to_hex();
    let mut output = format!("{CAPSULE_PREFIX}/manifests/{root}.json\n");
    for object in objects {
        output.push_str(&format!(
            "{CAPSULE_PREFIX}/objects/blake3={}\n",
            object.hash.to_hex()
        ));
    }
    for name in [
        "CAPSULE-README.md",
        "CAPSULE-FORMAT.md",
        "capsule.py",
        "parquet_schema.py",
        "capsule-requirements.lock",
        "recover.sh",
    ] {
        output.push_str(&format!("{CAPSULE_PREFIX}/generations/{root}/{name}\n"));
    }
    output
}

fn capsule_checksums(objects: &[crate::content::CapsuleObject]) -> String {
    let mut output = String::new();
    for object in objects {
        output.push_str(&format!(
            "{}  {CAPSULE_PREFIX}/objects/blake3={}\n",
            object.hash.to_hex(),
            object.hash.to_hex()
        ));
    }
    output
}

fn capsule_runbook(root: ObjectHash) -> String {
    format!(
        "Watertown recovery capsule {}\n\n\
         1. Download and review download-az.sh or download-mc.sh.\n\
         2. Authenticate with managed identity or your normal client environment.\n\
         3. Run the reviewed script; it embeds no credentials.\n\
         4. Authenticate the watertown.commit.v1 recovery kit through its independently \
            supplied README.sh hash.\n\
         5. Compare every downloaded recovery aid named in CAPSULE-README.md byte for \
            byte with the authenticated kit copies.\n\
         6. Read CAPSULE-README.md in the downloaded capsule.\n\
         7. Recover without Pond: sh /trusted/recovery-kit/recover.sh \
            <download-directory> <new-output-directory>\n\
         8. Read <new-output-directory>/README.txt and inventory.json.\n\
         9. Never delete the source namespace as part of recovery.\n",
        root.to_hex()
    )
}

fn capsule_az_script(root: ObjectHash) -> String {
    format!(
        "#!/bin/sh\nset -eu\n\
         : \"${{AZURE_CONTAINER:?set AZURE_CONTAINER}}\"\n\
         DEST=${{DEST:-capsule-{root}}}\n\
        case \"$DEST\" in ''|'/'|'.'|'..'|-*) printf '%s\\n' 'unsafe destination' >&2; exit 2;; esac\n\
        if [ -e \"$DEST\" ]; then printf '%s\\n' \"destination already exists: $DEST\" >&2; exit 2; fi\n\
        mkdir -p \"$DEST/recovery/generations/{root}\" \"$DEST/recovery/manifests\" \"$DEST/recovery/objects\" \"$DEST/recovery/refs\"\n\
         printf '%s\\n' '{root}' > \"$DEST/recovery/refs/latest\"\n\
         az storage blob download --auth-mode login --container-name \"$AZURE_CONTAINER\" --name \"recovery/generations/{root}/objects.list\" --file \"$DEST/recovery/generations/{root}/objects.list\" --overwrite\n\
         while IFS= read -r key; do\n\
           case \"$key\" in\n\
             \"recovery/manifests/{root}.json\") target=\"$DEST/$key\" ;;\n\
             recovery/objects/blake3=*) digest=${{key#recovery/objects/blake3=}}; case \"$digest\" in *[!0-9a-f]*|'') exit 1;; esac; [ \"${{#digest}}\" -eq 64 ] || exit 1; target=\"$DEST/$key\" ;;\n\
             \"recovery/generations/{root}/CAPSULE-README.md\") target=\"$DEST/CAPSULE-README.md\" ;;\n\
             \"recovery/generations/{root}/CAPSULE-FORMAT.md\") target=\"$DEST/CAPSULE-FORMAT.md\" ;;\n\
             \"recovery/generations/{root}/capsule.py\") target=\"$DEST/capsule.py\" ;;\n\
             \"recovery/generations/{root}/parquet_schema.py\") target=\"$DEST/parquet_schema.py\" ;;\n\
             \"recovery/generations/{root}/capsule-requirements.lock\") target=\"$DEST/capsule-requirements.lock\" ;;\n\
             \"recovery/generations/{root}/recover.sh\") target=\"$DEST/recover.sh\" ;;\n\
             *) exit 1 ;;\n\
           esac\n\
           mkdir -p \"$(dirname \"$target\")\"\n\
           az storage blob download --auth-mode login --container-name \"$AZURE_CONTAINER\" --name \"$key\" --file \"$target\" --overwrite\n\
         done < \"$DEST/recovery/generations/{root}/objects.list\"\n",
        root = root.to_hex()
    )
}

fn capsule_mc_script(root: ObjectHash) -> String {
    format!(
        "#!/bin/sh\nset -eu\n\
         : \"${{MC_SOURCE:?set MC_SOURCE to alias/bucket-or-prefix}}\"\n\
         DEST=${{DEST:-capsule-{root}}}\n\
        case \"$DEST\" in ''|'/'|'.'|'..'|-*) printf '%s\\n' 'unsafe destination' >&2; exit 2;; esac\n\
        if [ -e \"$DEST\" ]; then printf '%s\\n' \"destination already exists: $DEST\" >&2; exit 2; fi\n\
        mkdir -p \"$DEST/recovery/generations/{root}\" \"$DEST/recovery/manifests\" \"$DEST/recovery/objects\" \"$DEST/recovery/refs\"\n\
         printf '%s\\n' '{root}' > \"$DEST/recovery/refs/latest\"\n\
         mc cp \"$MC_SOURCE/recovery/generations/{root}/objects.list\" \"$DEST/recovery/generations/{root}/objects.list\"\n\
         while IFS= read -r key; do\n\
           case \"$key\" in\n\
             \"recovery/manifests/{root}.json\") target=\"$DEST/$key\" ;;\n\
             recovery/objects/blake3=*) digest=${{key#recovery/objects/blake3=}}; case \"$digest\" in *[!0-9a-f]*|'') exit 1;; esac; [ \"${{#digest}}\" -eq 64 ] || exit 1; target=\"$DEST/$key\" ;;\n\
             \"recovery/generations/{root}/CAPSULE-README.md\") target=\"$DEST/CAPSULE-README.md\" ;;\n\
             \"recovery/generations/{root}/CAPSULE-FORMAT.md\") target=\"$DEST/CAPSULE-FORMAT.md\" ;;\n\
             \"recovery/generations/{root}/capsule.py\") target=\"$DEST/capsule.py\" ;;\n\
             \"recovery/generations/{root}/parquet_schema.py\") target=\"$DEST/parquet_schema.py\" ;;\n\
             \"recovery/generations/{root}/capsule-requirements.lock\") target=\"$DEST/capsule-requirements.lock\" ;;\n\
             \"recovery/generations/{root}/recover.sh\") target=\"$DEST/recover.sh\" ;;\n\
             *) exit 1 ;;\n\
           esac\n\
           mkdir -p \"$(dirname \"$target\")\"\n\
           mc cp \"$MC_SOURCE/$key\" \"$target\"\n\
         done < \"$DEST/recovery/generations/{root}/objects.list\"\n",
        root = root.to_hex()
    )
}

#[cfg(test)]
mod tests;
