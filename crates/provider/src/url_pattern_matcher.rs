// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! URL-Based Pattern Matching for TinyFS Queryable Files
//!
//! This module provides a unified API for factories to match files using URL patterns
//! that encode format, compression, and TinyFS glob patterns.
//!
//! ## URL Structure
//!
//! `scheme[+compression]:///path/pattern[?options]`
//!
//! - **scheme**: Format type or builtin file type
//!   - Builtin: `series`, `table`, `data` (maps to EntryType)
//!   - Format: `csv`, `excelhtml` (requires FormatProvider)
//! - **+compression** (optional): Decompression (gzip, zstd, bzip2)
//! - **path**: TinyFS glob pattern (e.g., `/data/**/*.csv`)
//! - **query** (optional): Format-specific parameters
//!
//! ## Examples
//!
//! ```ignore
//! // Builtin FileSeries (Parquet files)
//! "series:///data/sensors/*.series"
//! "series+gzip:///data/sensors/*.series.gz"
//!
//! // Builtin FileTable
//! "table:///locations/*.table"
//!
//! // CSV files with format conversion
//! "csv:///exports/*.csv?delimiter=;"
//! "csv+gzip:///exports/*.csv.gz"
//!
//! // HydroVu HTML exports
//! "excelhtml:///hydrovu/*.htm"
//! ```

use crate::{Error, Provider, Result, Url};
use std::path::PathBuf;
use tinyfs::{EntryType, NodePath, ProviderContext};

/// URL-based pattern matcher for queryable files
///
/// Unpacks URL to determine:
/// 1. File type (builtin EntryType or format provider)
/// 2. Compression requirements (from scheme suffix, e.g., `+gzip`)
/// 3. TinyFS glob pattern
/// 4. Format-specific options
pub struct UrlPatternMatcher {
    provider: Provider,
}

impl UrlPatternMatcher {
    /// Create a new matcher with a Provider for format handling
    #[must_use]
    pub fn new(provider: Provider) -> Self {
        Self { provider }
    }

    /// Match files using URL pattern
    ///
    /// Returns list of NodePath instances that match the pattern.
    /// The caller can then convert these to QueryableFiles or TableProviders.
    ///
    /// Resolution uses the provider's effective root, including for a subsite.
    pub async fn match_pattern(
        &self,
        url_str: &str,
        _context: &ProviderContext,
    ) -> Result<Vec<MatchedFile>> {
        let url = Url::parse(url_str)?;

        let members =
            crate::sources::named_tables(&self.provider.root().await?, &url, None).await?;
        if members.is_empty() {
            return Err(Error::NoFilesMatched(url.to_string()));
        }
        Ok(members
            .into_iter()
            .map(|member| MatchedFile {
                entry_type: member.node.id().entry_type(),
                node_path: NodePath {
                    node: member.node.node,
                    path: member.matched,
                },
                captures: member.captures,
                url: url.clone(),
            })
            .collect())
    }

    /// Get the Provider for creating TableProviders from matched files
    #[must_use]
    pub fn provider(&self) -> &Provider {
        &self.provider
    }
}

/// A file matched by URL pattern with its metadata
#[derive(Clone)]
pub struct MatchedFile {
    /// Matched path and resolved target node (even when the path names a link).
    pub node_path: NodePath,
    /// File entry type (Physical/Dynamic, Series/Table/Data)
    pub entry_type: EntryType,
    /// Captured wildcard groups from pattern
    pub captures: Vec<String>,
    /// Original URL used for matching (contains format/decompression info)
    pub url: Url,
}

impl MatchedFile {
    /// Get the full file path
    #[must_use]
    pub fn path(&self) -> PathBuf {
        self.node_path.path()
    }

    /// Get the file ID
    #[must_use]
    pub fn file_id(&self) -> tinyfs::FileID {
        self.node_path.id()
    }

    /// Check if this is a builtin queryable type (series/table)
    #[must_use]
    pub fn is_builtin_queryable(&self) -> bool {
        matches!(
            self.entry_type,
            EntryType::TablePhysicalSeries
                | EntryType::TableDynamic
                | EntryType::TablePhysicalVersion
        )
    }

    /// Check if this requires format provider
    #[must_use]
    pub fn requires_format_provider(&self) -> bool {
        !self.is_builtin_queryable()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn named_matches_use_the_effective_root_and_keep_link_names() {
        let (fs, ctx) = crate::factory::test_support::create_test_environment().await;
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/site").await.unwrap();
        let site = root.open_dir_path("/site").await.unwrap().as_root();
        let target = tinyfs::async_helpers::convenience::create_file_path_with_type(
            &site,
            "/readings",
            b"v\n1\n",
            EntryType::FilePhysicalSeries,
        )
        .await
        .unwrap()
        .id();
        for alias in ["/north.csv", "/south.csv"] {
            _ = site.create_symlink_path(alias, "/readings").await.unwrap();
        }
        let matcher =
            UrlPatternMatcher::new(Provider::new(std::sync::Arc::new(fs)).with_root(site.clone()));
        let mut files = matcher.match_pattern("csv:///*.csv", &ctx).await.unwrap();
        files.sort_by_key(MatchedFile::path);
        assert_eq!(files.len(), 2);
        for (file, name) in files.iter().zip(["north", "south"]) {
            assert_eq!(file.path(), PathBuf::from(format!("/{name}.csv")));
            assert_eq!(file.file_id(), target);
            assert_eq!(file.captures, [name]);
        }
        let exact = matcher
            .match_pattern("csv:///north.csv", &ctx)
            .await
            .unwrap();
        assert_eq!(exact[0].path(), PathBuf::from("/north.csv"));
        let error = matcher
            .match_pattern("series:///north.csv", &ctx)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("FilePhysicalSeries"), "{error}");

        let glob = Url::parse("csv:///*.csv").unwrap();
        assert!(
            crate::sources::named_tables(&site, &glob, Some("/optional.csv".as_ref()))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_url_pattern_validation() {
        // Valid builtin patterns
        assert!(Url::parse("series:///data/*.series").is_ok());
        assert!(Url::parse("table:///locations/*.table").is_ok());
        assert!(Url::parse("series+gzip:///data/*.series.gz").is_ok());

        // Valid format provider patterns
        assert!(Url::parse("csv:///exports/*.csv").is_ok());
        assert!(Url::parse("csv:///exports/*.csv?delimiter=;").is_ok());
        assert!(Url::parse("excelhtml:///hydrovu/*.htm").is_ok());
    }
}
