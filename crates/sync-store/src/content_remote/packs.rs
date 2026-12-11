// SPDX-License-Identifier: Apache-2.0

//! Publish immutable pack indexes and the locators used for incremental and full-series reads.

use super::{ContentRemote, PublicationFailurePoint, V2_PACK_PREFIX};
use crate::content::{ObjectHash, PackDescriptor};
use crate::error::{Result, StoreError};
use object_store::{ObjectStoreExt, PutMode, PutOptions};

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

impl ContentRemote {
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
    /// A retry verifies any physical objects outside `known_present` and
    /// accepts an existing index only if its bytes match.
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
}
