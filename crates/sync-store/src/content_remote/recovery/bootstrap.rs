// SPDX-License-Identifier: Apache-2.0

//! Install and verify the discoverable recovery bootstrap against its immutable copy.

use super::{CAPSULE_PREFIX, ContentRemote};
use crate::content::ObjectHash;
use crate::error::{Result, StoreError};
use object_store::{ObjectStoreExt, PutMode, PutOptions};

const RECIPE_NATIVE_FORMAT: &str = "watertown.commit.v1";

/// Result of installing the static recovery recipe for the current native format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryRecipePublishOutcome {
    /// Domain-separated identity of the exact bootstrap bytes.
    pub recipe_hash: ObjectHash,
    /// Whether this call created the immutable versioned recipe object.
    pub versioned_created: bool,
    /// Whether this call created the discoverable top-level bootstrap.
    pub discoverable_created: bool,
}

impl ContentRemote {
    fn recovery_recipe_versioned_path(hash: ObjectHash) -> object_store::path::Path {
        object_store::path::Path::from(format!(
            "{CAPSULE_PREFIX}/recipes/{RECIPE_NATIVE_FORMAT}/{}/README.sh",
            hash.to_hex()
        ))
    }

    fn recovery_recipe_discoverable_path() -> object_store::path::Path {
        object_store::path::Path::from(format!("{CAPSULE_PREFIX}/README.sh"))
    }

    async fn create_exact_object(
        &self,
        path: &object_store::path::Path,
        bytes: &[u8],
        label: &str,
    ) -> Result<bool> {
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
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = self
                    .store
                    .object_store()
                    .get(path)
                    .await
                    .map_err(|error| {
                        StoreError::Invariant(format!("read existing {label}: {error}"))
                    })?
                    .bytes()
                    .await
                    .map_err(|error| {
                        StoreError::Invariant(format!("collect existing {label}: {error}"))
                    })?;
                if existing.as_ref() != bytes {
                    return Err(StoreError::Invariant(format!(
                        "existing {label} differs from the reviewed recovery recipe"
                    )));
                }
                Ok(false)
            }
            Err(error) => Err(StoreError::Invariant(format!("create {label}: {error}"))),
        }
    }

    async fn read_recovery_recipe(
        &self,
        path: &object_store::path::Path,
        label: &str,
    ) -> Result<Vec<u8>> {
        self.store
            .object_store()
            .get(path)
            .await
            .map_err(|error| StoreError::Invariant(format!("read {label}: {error}")))?
            .bytes()
            .await
            .map_err(|error| StoreError::Invariant(format!("collect {label}: {error}")))
            .map(|bytes| bytes.to_vec())
    }

    /// Verify the discoverable bootstrap against the immutable object named
    /// by the domain-separated hash of its own exact bytes.
    async fn inspect_discoverable_recovery_recipe(&self) -> Result<ObjectHash> {
        let discoverable_path = Self::recovery_recipe_discoverable_path();
        let discoverable = self
            .read_recovery_recipe(&discoverable_path, "discoverable recovery recipe")
            .await?;
        let discoverable_hash = crate::recovery_recipe::recovery_recipe_hash(&discoverable);
        let immutable_path = Self::recovery_recipe_versioned_path(discoverable_hash);
        let immutable = self
            .read_recovery_recipe(
                &immutable_path,
                "immutable copy of discoverable recovery recipe",
            )
            .await?;
        if immutable != discoverable {
            return Err(StoreError::Invariant(format!(
                "discoverable recovery recipe differs from its immutable copy {discoverable_hash}"
            )));
        }
        Ok(discoverable_hash)
    }

    /// Create the discoverable bootstrap when absent. An existing bootstrap
    /// remains immutable and is accepted only when its own hash-addressed
    /// immutable copy already exists with byte-identical content.
    async fn ensure_discoverable_recovery_recipe(&self, current: &[u8]) -> Result<bool> {
        let discoverable_path = Self::recovery_recipe_discoverable_path();
        match self
            .store
            .object_store()
            .put_opts(
                &discoverable_path,
                current.to_vec().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let _ = self.inspect_discoverable_recovery_recipe().await?;
                Ok(false)
            }
            Err(error) => Err(StoreError::Invariant(format!(
                "create discoverable recovery recipe: {error}"
            ))),
        }
    }

    /// Install the reviewed `watertown.commit.v1` recovery recipe exactly once.
    ///
    /// The immutable hash-addressed object is created before the discoverable
    /// top-level bootstrap. An existing discoverable bootstrap may contain a
    /// different recipe version, but only when its exact bytes are already
    /// backed by their own hash-addressed immutable copy. Differing objects
    /// are never overwritten.
    pub async fn publish_recovery_recipe_watertown_commit_v1(
        &self,
    ) -> Result<RecoveryRecipePublishOutcome> {
        let bytes = crate::recovery_recipe_watertown_commit_v1();
        let recipe_hash = crate::recovery_recipe_watertown_commit_v1_hash();
        let versioned_created = self
            .create_exact_object(
                &Self::recovery_recipe_versioned_path(recipe_hash),
                &bytes,
                "versioned recovery recipe",
            )
            .await?;
        let discoverable_created = self.ensure_discoverable_recovery_recipe(&bytes).await?;
        Ok(RecoveryRecipePublishOutcome {
            recipe_hash,
            versioned_created,
            discoverable_created,
        })
    }

    /// Ensure the current recovery recipe is installed at both required paths.
    pub async fn ensure_recovery_recipe_watertown_commit_v1(&self) -> Result<ObjectHash> {
        self.publish_recovery_recipe_watertown_commit_v1()
            .await
            .map(|outcome| outcome.recipe_hash)
    }

    /// Verify the current immutable recipe and the discoverable bootstrap
    /// against its own immutable hash-addressed copy.
    pub async fn inspect_recovery_recipe_watertown_commit_v1(&self) -> Result<ObjectHash> {
        let expected = crate::recovery_recipe_watertown_commit_v1();
        let hash = crate::recovery_recipe_watertown_commit_v1_hash();
        let current = self
            .read_recovery_recipe(
                &Self::recovery_recipe_versioned_path(hash),
                "current versioned recovery recipe",
            )
            .await?;
        if current != expected {
            return Err(StoreError::Invariant(format!(
                "current versioned recovery recipe differs from recipe {hash}"
            )));
        }
        let _ = self.inspect_discoverable_recovery_recipe().await?;
        Ok(hash)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use uuid::Uuid;

    #[tokio::test]
    async fn static_recovery_recipe_is_immutable_and_idempotent() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let first = remote
            .publish_recovery_recipe_watertown_commit_v1()
            .await
            .unwrap();
        assert!(first.versioned_created);
        assert!(first.discoverable_created);
        assert_eq!(
            remote
                .inspect_recovery_recipe_watertown_commit_v1()
                .await
                .unwrap(),
            first.recipe_hash
        );

        let retry = remote
            .publish_recovery_recipe_watertown_commit_v1()
            .await
            .unwrap();
        assert_eq!(retry.recipe_hash, first.recipe_hash);
        assert!(!retry.versioned_created);
        assert!(!retry.discoverable_created);
    }

    #[tokio::test]
    async fn older_backed_discoverable_recipe_is_accepted_and_left_unchanged() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let older = b"#!/bin/sh\n# independently reviewed earlier recipe\n".to_vec();
        let older_hash = crate::recovery_recipe::recovery_recipe_hash(&older);
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::recovery_recipe_versioned_path(older_hash),
                older.clone().into(),
            )
            .await
            .unwrap();
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::recovery_recipe_discoverable_path(),
                older.clone().into(),
            )
            .await
            .unwrap();

        let published = remote
            .publish_recovery_recipe_watertown_commit_v1()
            .await
            .unwrap();
        assert!(published.versioned_created);
        assert!(!published.discoverable_created);
        assert_eq!(
            published.recipe_hash,
            crate::recovery_recipe_watertown_commit_v1_hash()
        );
        assert_eq!(
            remote
                .inspect_recovery_recipe_watertown_commit_v1()
                .await
                .unwrap(),
            published.recipe_hash
        );
        assert_eq!(
            remote
                .ensure_recovery_recipe_watertown_commit_v1()
                .await
                .unwrap(),
            published.recipe_hash
        );
        assert_eq!(
            remote
                .store
                .object_store()
                .get(&ContentRemote::recovery_recipe_discoverable_path())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            older.as_slice()
        );
    }

    #[tokio::test]
    async fn unbacked_discoverable_recipe_is_rejected_after_current_install() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let unbacked = b"#!/bin/sh\n# no immutable copy\n".to_vec();
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::recovery_recipe_discoverable_path(),
                unbacked.into(),
            )
            .await
            .unwrap();

        let error = remote
            .publish_recovery_recipe_watertown_commit_v1()
            .await
            .expect_err("an unbacked discoverable recipe must fail");
        assert!(
            error.to_string().contains("immutable copy"),
            "error must identify the missing immutable copy: {error}"
        );
        let current_hash = crate::recovery_recipe_watertown_commit_v1_hash();
        assert!(
            remote
                .store
                .object_store()
                .head(&ContentRemote::recovery_recipe_versioned_path(current_hash))
                .await
                .is_ok(),
            "the current immutable recipe must be installed before discoverable validation"
        );
        assert!(
            remote
                .ensure_recovery_recipe_watertown_commit_v1()
                .await
                .is_err()
        );
        assert!(
            remote
                .inspect_recovery_recipe_watertown_commit_v1()
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn mismatched_discoverable_immutable_copy_is_rejected() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let discoverable = b"#!/bin/sh\n# reviewed recipe\n".to_vec();
        let discoverable_hash = crate::recovery_recipe::recovery_recipe_hash(&discoverable);
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::recovery_recipe_versioned_path(discoverable_hash),
                b"different immutable bytes".to_vec().into(),
            )
            .await
            .unwrap();
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::recovery_recipe_discoverable_path(),
                discoverable.into(),
            )
            .await
            .unwrap();

        let error = remote
            .publish_recovery_recipe_watertown_commit_v1()
            .await
            .expect_err("a mismatched immutable copy must fail");
        assert!(
            error
                .to_string()
                .contains("differs from its immutable copy"),
            "error must identify the immutable mismatch: {error}"
        );
        assert!(
            remote
                .inspect_recovery_recipe_watertown_commit_v1()
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn corrupted_current_versioned_recipe_is_rejected() {
        let dir = tempdir().unwrap();
        let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
            .await
            .unwrap();
        let current_hash = crate::recovery_recipe_watertown_commit_v1_hash();
        remote
            .store
            .object_store()
            .put(
                &ContentRemote::recovery_recipe_versioned_path(current_hash),
                b"corrupt current recipe".to_vec().into(),
            )
            .await
            .unwrap();

        assert!(
            remote
                .publish_recovery_recipe_watertown_commit_v1()
                .await
                .is_err()
        );
        assert!(
            remote
                .ensure_recovery_recipe_watertown_commit_v1()
                .await
                .is_err()
        );
        assert!(
            remote
                .inspect_recovery_recipe_watertown_commit_v1()
                .await
                .is_err()
        );

        let discoverable_remote =
            ContentRemote::create_at(dir.path().join("discoverable-remote"), Uuid::new_v4())
                .await
                .unwrap();
        discoverable_remote
            .publish_recovery_recipe_watertown_commit_v1()
            .await
            .unwrap();
        discoverable_remote
            .store
            .object_store()
            .put(
                &ContentRemote::recovery_recipe_discoverable_path(),
                b"corrupt current discoverable recipe".to_vec().into(),
            )
            .await
            .unwrap();
        assert!(
            discoverable_remote
                .publish_recovery_recipe_watertown_commit_v1()
                .await
                .is_err()
        );
        assert!(
            discoverable_remote
                .inspect_recovery_recipe_watertown_commit_v1()
                .await
                .is_err()
        );
    }
}
