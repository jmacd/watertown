// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! TinyFS path handling utilities for ObjectStore integration
//!
//! Provides centralized path building for TinyFS files in ObjectStore contexts,
//! following the partition -> node -> version hierarchy.

use tinyfs::FileID;

/// Centralized TinyFS path handling following partition -> node -> version hierarchy
pub struct TinyFsPathBuilder;

impl TinyFsPathBuilder {
    /// Create path for all versions: "pond/{pond_id}/part/{part_id}/node/{node_id}/version/"
    #[must_use]
    pub fn all_versions(file_id: &FileID) -> String {
        format!(
            "pond/{}/part/{}/node/{}/version/",
            file_id.pond_id(),
            file_id.part_id(),
            file_id.node_id()
        )
    }

    /// Create path for one record: "pond/{pond_id}/part/{part_id}/node/{node_id}/version/{record}.parquet",
    /// where `{record}` is `N` for the first record of version `N` and `N~k` otherwise.
    #[must_use]
    pub fn specific_version(file_id: &FileID, version: tinyfs::RecordName) -> String {
        format!(
            "pond/{}/part/{}/node/{}/version/{}.parquet",
            file_id.pond_id(),
            file_id.part_id(),
            file_id.node_id(),
            version
        )
    }

    /// Create tinyfs:// URL for all versions
    #[must_use]
    pub fn url_all_versions(file_id: &FileID) -> String {
        format!("tinyfs:///{}", Self::all_versions(file_id))
    }

    /// Create tinyfs:// URL for specific version  
    #[must_use]
    pub fn url_specific_version(file_id: &FileID, version: tinyfs::RecordName) -> String {
        format!("tinyfs:///{}", Self::specific_version(file_id, version))
    }

    /// Create path for directory entries: "directory/{node_id}"
    #[must_use]
    pub fn directory(file_id: &FileID) -> String {
        format!("directory/{}", file_id.node_id())
    }

    /// Create tinyfs:// URL for directory entries
    #[must_use]
    pub fn url_directory(file_id: &FileID) -> String {
        format!("tinyfs:///{}", Self::directory(file_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_path_building() {
        // Use root FileID for testing
        let file_id = FileID::root();

        // Test all_versions path
        let path = TinyFsPathBuilder::all_versions(&file_id);
        assert!(path.starts_with("pond/"));
        assert!(path.contains("/part/"));
        assert!(path.contains("/node/"));
        assert!(path.ends_with("/version/"));

        // Test specific_version path
        let path = TinyFsPathBuilder::specific_version(&file_id, tinyfs::RecordName::first(42));
        assert!(path.starts_with("pond/"));
        assert!(path.contains("/part/"));
        assert!(path.contains("/node/"));
        assert!(path.ends_with("/version/42.parquet"));

        // Test URL formats
        let url = TinyFsPathBuilder::url_all_versions(&file_id);
        assert!(url.starts_with("tinyfs:///pond/"));

        let url = TinyFsPathBuilder::url_specific_version(&file_id, tinyfs::RecordName::first(42));
        assert!(url.starts_with("tinyfs:///pond/"));
        assert!(url.ends_with("/version/42.parquet"));

        // Test directory path
        let path = TinyFsPathBuilder::directory(&file_id);
        assert_eq!(path, format!("directory/{}", file_id.node_id()));

        let url = TinyFsPathBuilder::url_directory(&file_id);
        assert_eq!(url, format!("tinyfs:///directory/{}", file_id.node_id()));
    }
}
