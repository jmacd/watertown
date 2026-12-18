// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::config::parse_nesting_resolutions;
use super::membership::{CapturedPartition, CapturedSites, update_schema_hash};
use super::{TemporalReduceConfig, TemporalReduceSqlFile};
use crate::cache_identity::Recipe;
use async_trait::async_trait;
use futures::stream::{self, Stream};
use std::pin::Pin;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicU64 as TestAtomicU64;
use std::time::Duration;
use tinyfs::{
    DirHandle, Directory, EntryType, Node, NodeMetadata, NodeType, Result as TinyFSResult,
    ResultExt,
};

pub struct TemporalReduceDirectory {
    config: TemporalReduceConfig,
    context: crate::FactoryContext,
    parsed_resolutions: Vec<(String, Duration)>,
    #[cfg(test)]
    pub(super) source_membership_scans: TestAtomicU64,
}

impl TemporalReduceDirectory {
    pub fn new(config: TemporalReduceConfig, context: crate::FactoryContext) -> TinyFSResult<Self> {
        // Parse all resolutions upfront, validating that they nest so cascaded
        // rollups stay exact.
        _ = parse_nesting_resolutions(&config.resolutions)?;
        let mut parsed_resolutions = Vec::new();

        for res_str in &config.resolutions {
            let duration = humantime::parse_duration(res_str)
                .map_other_context(format!("Invalid resolution '{}'", res_str))?;
            parsed_resolutions.push((res_str.clone(), duration));
        }

        Ok(Self {
            config,
            context,
            parsed_resolutions,
            #[cfg(test)]
            source_membership_scans: TestAtomicU64::new(0),
        })
    }

    async fn captured_sites(&self) -> TinyFSResult<Arc<CapturedSites>> {
        #[cfg(test)]
        {
            _ = self
                .source_membership_scans
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        self.config.captured_sites(&self.context).await
    }

    /// Create a site directory node with consistent logic (eliminates duplication)
    fn create_site_directory_node(&self, site_name: String, source_node: Node) -> Node {
        let pattern_url = self.config.in_pattern.to_string();
        let mut site_directory = TemporalReduceSiteDirectory::new(
            site_name.clone(),
            self.config.in_pattern.path().to_owned(),
            source_node,
            pattern_url.clone(),
            self.config.clone(),
            self.context.clone(),
            self.parsed_resolutions.clone(),
        );
        if self.config.out_pattern.contains('$') {
            let mut hasher = Recipe::TemporalReduce.hasher();
            if let Some(root) = self.context.effective_root() {
                update_schema_hash(&mut hasher, root.id().to_string().as_bytes());
            }
            for value in [&pattern_url, &self.config.out_pattern, &site_name] {
                update_schema_hash(&mut hasher, value.as_bytes());
            }
            site_directory.partition = Some(Arc::new(CapturedPartition {
                key: format!("partition:{}", hasher.finalize().to_hex()),
                name: site_name.clone(),
            }));
        }

        Node::new(
            self.site_directory_id(&site_name),
            NodeType::Directory(site_directory.create_handle()),
        )
    }

    // Directory identity depends only on the capture, even if a member is a broken link.
    fn site_directory_id(&self, site_name: &str) -> tinyfs::FileID {
        let mut id_bytes = Vec::new();
        id_bytes.extend_from_slice(site_name.as_bytes());
        id_bytes.extend_from_slice(self.config.in_pattern.to_string().as_bytes());
        id_bytes.extend_from_slice(b"temporal-reduce-site-directory");
        // Use this temporal reduce directory's NodeID as the PartID for children
        let parent_part_id = tinyfs::PartID::from_node_id(self.context.file_id.node_id());
        tinyfs::FileID::from_content(
            parent_part_id,
            EntryType::DirectoryDynamic,
            &id_bytes,
            self.context.file_id.pond_id(),
        )
    }

    /// Create a DirHandle from this temporal reduce directory
    #[must_use]
    pub fn create_handle(self) -> DirHandle {
        DirHandle::new(Arc::new(tokio::sync::Mutex::new(Box::new(self))))
    }
}

#[async_trait]
impl Directory for TemporalReduceDirectory {
    async fn get(&self, name: &str) -> TinyFSResult<Option<Node>> {
        // A literal out_pattern declares exactly one stable directory name.
        // Defer source membership and schema work to the queryable file, where
        // snapshot-bound caches can prove an unchanged source set without
        // traversing retained history.
        if !self.config.out_pattern.contains('$') {
            if name != self.config.out_pattern {
                return Ok(None);
            }
            let root = self.context.root().await?;
            return Ok(Some(self.create_site_directory_node(
                name.to_owned(),
                root.node_path().node,
            )));
        }

        let sites = self.captured_sites().await?;
        let Some(files) = sites.get(name) else {
            return Ok(None);
        };
        let files = files
            .as_ref()
            .map_err(|message| tinyfs::Error::Other(message.clone()))?;
        Ok(files
            .first()
            .map(|file| self.create_site_directory_node(name.to_owned(), file.node.clone())))
    }

    async fn insert(&mut self, _name: String, _id: Node) -> TinyFSResult<()> {
        Err(tinyfs::Error::Other(
            "temporal-reduce directory is read-only".to_string(),
        ))
    }

    async fn remove(&mut self, _name: &str) -> TinyFSResult<Option<Node>> {
        Err(tinyfs::Error::Other(
            "temporal-reduce directory is read-only".to_string(),
        ))
    }

    async fn entries(
        &self,
    ) -> TinyFSResult<Pin<Box<dyn Stream<Item = TinyFSResult<tinyfs::DirectoryEntry>> + Send>>>
    {
        if !self.config.out_pattern.contains('$') {
            let entry = tinyfs::DirectoryEntry::new(
                self.config.out_pattern.clone(),
                self.site_directory_id(&self.config.out_pattern).node_id(),
                EntryType::DirectoryDynamic,
                0,
            );
            return Ok(Box::pin(stream::iter(vec![Ok(entry)])));
        }

        let sites = self.captured_sites().await?;
        let mut entries = Vec::new();
        for site_name in sites.keys() {
            let dir_entry = tinyfs::DirectoryEntry::new(
                site_name.clone(),
                self.site_directory_id(site_name).node_id(),
                EntryType::DirectoryDynamic,
                0,
            );
            entries.push(Ok(dir_entry));
        }

        let stream = stream::iter(entries);
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl tinyfs::Metadata for TemporalReduceDirectory {
    async fn metadata(&self) -> TinyFSResult<NodeMetadata> {
        Ok(NodeMetadata {
            version: 1,
            size: None,
            blake3: None,
            bao_outboard: None,
            entry_type: EntryType::DirectoryDynamic,
            timestamp: 0,
        })
    }
}

/// Intermediate directory for a specific site/output in temporal reduce
/// This creates the resolution files (res=1h.series, res=2h.series, etc.) for a single site
pub struct TemporalReduceSiteDirectory {
    site_name: String,
    source_path: String,
    source_node: Node,
    /// URL to use as the SqlDerived pattern source (may contain glob for multi-file cases).
    pattern_url: String,
    partition: Option<Arc<CapturedPartition>>,
    config: TemporalReduceConfig,
    context: crate::FactoryContext,
    parsed_resolutions: Vec<(String, Duration)>,
}

impl TemporalReduceSiteDirectory {
    #[must_use]
    pub fn new(
        site_name: String,
        source_path: String,
        source_node: Node,
        pattern_url: String,
        config: TemporalReduceConfig,
        context: crate::FactoryContext,
        parsed_resolutions: Vec<(String, Duration)>,
    ) -> Self {
        Self {
            site_name,
            source_path,
            source_node,
            pattern_url,
            partition: None,
            config,
            context,
            parsed_resolutions,
        }
    }

    #[must_use]
    pub fn create_handle(self) -> DirHandle {
        DirHandle::new(Arc::new(tokio::sync::Mutex::new(Box::new(self))))
    }

    /// Create a temporal SQL file for this site and resolution
    async fn create_temporal_sql_file(
        &self,
        duration: Duration,
    ) -> TinyFSResult<tinyfs::FileHandle> {
        let mut sql_file = TemporalReduceSqlFile::new(
            self.config.clone(),
            duration,
            self.source_node.clone(),
            self.source_path.clone(),
            self.pattern_url.clone(),
            self.context.clone(),
        );
        sql_file.partition.clone_from(&self.partition);

        Ok(tinyfs::FileHandle::new(Arc::new(tokio::sync::Mutex::new(
            Box::new(sql_file),
        ))))
    }
}

#[async_trait]
impl Directory for TemporalReduceSiteDirectory {
    async fn entries(
        &self,
    ) -> TinyFSResult<Pin<Box<dyn Stream<Item = TinyFSResult<tinyfs::DirectoryEntry>> + Send>>>
    {
        let mut entries = vec![];

        // Create DirectoryEntry for each resolution without creating the file yet
        for (res_str, _duration) in &self.parsed_resolutions {
            let filename = format!("res={}.series", res_str);

            // Create deterministic FileID for this entry - note: we already have the EntryType from dir_entry below
            // Use pattern_url (not source_path) so the ID is stable regardless
            // of which representative file was picked from a multi-file glob.
            let mut id_bytes = Vec::new();
            id_bytes.extend_from_slice(self.site_name.as_bytes());
            id_bytes.extend_from_slice(self.pattern_url.as_bytes());
            id_bytes.extend_from_slice(res_str.as_bytes());
            id_bytes.extend_from_slice(filename.as_bytes());
            id_bytes.extend_from_slice(b"temporal-reduce-site-entry");
            // Use this temporal reduce site directory's NodeID as the PartID for children
            let parent_part_id = tinyfs::PartID::from_node_id(self.context.file_id.node_id());
            let file_id = tinyfs::FileID::from_content(
                parent_part_id,
                EntryType::TableDynamic,
                &id_bytes,
                self.context.file_id.pond_id(),
            );

            let dir_entry = tinyfs::DirectoryEntry::new(
                filename.clone(),
                file_id.node_id(),
                EntryType::TableDynamic,
                0,
            );
            entries.push(Ok(dir_entry));
        }

        let stream = stream::iter(entries);
        Ok(Box::pin(stream))
    }

    async fn get(&self, name: &str) -> TinyFSResult<Option<Node>> {
        // Check if the requested name matches any of our resolution files
        for (res_str, duration) in &self.parsed_resolutions {
            let filename = format!("res={}.series", res_str);
            if filename == name {
                let sql_file = self.create_temporal_sql_file(*duration).await?;

                // Create deterministic FileID for this temporal-reduce entry
                // Use pattern_url (not source_path) so the ID is stable regardless
                // of which representative file was picked from a multi-file glob.
                let mut id_bytes = Vec::new();
                id_bytes.extend_from_slice(self.site_name.as_bytes());
                id_bytes.extend_from_slice(self.pattern_url.as_bytes());
                id_bytes.extend_from_slice(res_str.as_bytes());
                id_bytes.extend_from_slice(filename.as_bytes());
                id_bytes.extend_from_slice(b"temporal-reduce-site-entry");
                // Use this temporal reduce site directory's NodeID as the PartID for children
                let parent_part_id = tinyfs::PartID::from_node_id(self.context.file_id.node_id());
                let file_id = tinyfs::FileID::from_content(
                    parent_part_id,
                    EntryType::TableDynamic,
                    &id_bytes,
                    self.context.file_id.pond_id(),
                );

                let node_ref = Node::new(file_id, NodeType::File(sql_file));
                return Ok(Some(node_ref));
            }
        }
        Ok(None)
    }

    async fn insert(&mut self, _name: String, _node: Node) -> TinyFSResult<()> {
        // Temporal reduce site directories are read-only
        Err(tinyfs::Error::Other(
            "Temporal reduce site directories are read-only".to_string(),
        ))
    }

    async fn remove(&mut self, _name: &str) -> TinyFSResult<Option<Node>> {
        // Temporal reduce site directories are read-only
        Err(tinyfs::Error::Other(
            "Temporal reduce site directories are read-only".to_string(),
        ))
    }
}

#[async_trait]
impl tinyfs::Metadata for TemporalReduceSiteDirectory {
    async fn metadata(&self) -> TinyFSResult<NodeMetadata> {
        Ok(NodeMetadata {
            version: 1,
            size: None,
            blake3: None,
            bao_outboard: None,
            entry_type: EntryType::DirectoryDynamic,
            timestamp: 0,
        })
    }
}
