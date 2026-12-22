// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::recording::{
    cache_status, cached_modified, detail, execution_guid, file_metadata_cache, metadata_cache,
    object as path, object_modified, object_size,
};
use datafusion::{
    common::{HashMap, TableReference},
    execution::cache::{
        Cache, CacheEntryInfo,
        cache_manager::{CacheManagerConfig, CachedFileMetadataEntry as Entry, FileMetadataCache},
        default_cache::DefaultCache,
    },
    object_store::path::Path,
};
use sprintr_prototype::{Context, EntityContext, info};
use std::{io, sync::Arc, time::Duration};

pub(super) fn observe(mut config: CacheManagerConfig) -> io::Result<CacheManagerConfig> {
    if Context::current().span().is_none() {
        return Ok(config);
    }
    let inner = config.file_metadata_cache.take().unwrap_or_else(|| {
        Arc::new(
            DefaultCache::new(config.metadata_cache_limit).with_name("DefaultFileMetadataCache"),
        )
    });
    let target = file_metadata_cache.publish(
        execution_guid(),
        serde_json::json!({
            "display.name":inner.name(), "limit_bytes":inner.cache_limit()
        }),
    )?;
    let role = metadata_cache.context(&target)?;
    Ok(config.with_file_metadata_cache(Some(Arc::new(ObservedCache { inner, role }))))
}

struct ObservedCache {
    inner: Arc<FileMetadataCache>,
    role: EntityContext,
}

impl Cache<Path, Entry> for ObservedCache {
    fn get(&self, key: &Path) -> Option<Entry> {
        let entry = self.inner.get(key);
        if Context::current().span().is_some() {
            // DataFusion checks validity after get. Presence alone is not reuse.
            self.role.in_scope(|| match &entry {
                None => info!(
                    "metadata get {}: {}",
                    path = detail(key.as_ref()),
                    cache_status = "absent"
                ),
                Some(v) => info!(
                    "metadata get {}: {}, {} bytes, modified {}",
                    path = detail(key.as_ref()),
                    cache_status = "present",
                    object_size = v.meta.size,
                    cached_modified = v.meta.last_modified.to_rfc3339().as_str()
                ),
            });
        }
        entry
    }

    fn put(&self, key: &Path, value: Entry) -> Option<Entry> {
        if Context::current().span().is_none() {
            return self.inner.put(key, value);
        }
        let meta = value.meta.clone();
        let old = self.inner.put(key, value);
        self.role.in_scope(|| {
            let modified = meta.last_modified.to_rfc3339();
            if let Some(previous) = &old {
                let status = if previous.is_valid_for(&meta) {
                    "previous valid"
                } else {
                    "previous stale"
                };
                info!(
                    "metadata put {}: {}, {} bytes, modified {}, previous {}",
                    path = detail(key.as_ref()),
                    cache_status = status,
                    object_size = meta.size,
                    object_modified = modified.as_str(),
                    cached_modified = previous.meta.last_modified.to_rfc3339().as_str()
                );
            } else {
                info!(
                    "metadata put {}: {}, {} bytes, modified {}",
                    path = detail(key.as_ref()),
                    cache_status = "no previous entry returned",
                    object_size = meta.size,
                    object_modified = modified.as_str()
                );
            }
        });
        old
    }

    fn remove(&self, key: &Path) -> Option<Entry> {
        self.inner.remove(key)
    }
    fn contains_key(&self, key: &Path) -> bool {
        self.inner.contains_key(key)
    }
    fn len(&self) -> usize {
        self.inner.len()
    }
    fn clear(&self) {
        self.inner.clear();
    }
    fn name(&self) -> String {
        self.inner.name()
    }
    fn cache_limit(&self) -> usize {
        self.inner.cache_limit()
    }
    fn update_cache_limit(&self, limit: usize) {
        self.inner.update_cache_limit(limit);
    }
    fn cache_ttl(&self) -> Option<Duration> {
        self.inner.cache_ttl()
    }
    fn update_cache_ttl(&self, ttl: Option<Duration>) {
        self.inner.update_cache_ttl(ttl);
    }
    fn drop_table_entries(&self, table: &TableReference) -> datafusion::error::Result<()> {
        self.inner.drop_table_entries(table)
    }
    fn list_entries(&self) -> HashMap<Path, CacheEntryInfo<Entry>> {
        self.inner.list_entries()
    }
}
