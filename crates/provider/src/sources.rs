// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! The one resolver from a source pattern to the files a read uses.
//!
//! Every matched entry is classified here: a symbolic link is resolved to the
//! file it names, a directory is not a source, and a file whose entry type
//! the reader cannot read is a failure with a reason, as is a dangling link.
//! An exact path that does not exist is an error; a glob that matches nothing
//! is an empty set. Callers decide which failures end the whole read and which
//! belong to one output (a captured partition), and how to deduplicate.

use crate::Url;
use tinyfs::{EntryType, NodePath, ResultExt};

/// A matched entry that is a source.
#[derive(Clone)]
pub(crate) struct SourceMember {
    /// The file read: the link target when the match is a symbolic link.
    pub node: NodePath,
    /// The path the pattern matched, which names a link rather than its target.
    pub matched: std::path::PathBuf,
    /// The glob captures of the matched path.
    pub captures: Vec<String>,
}

/// A matched entry that cannot be a source.
#[derive(Clone, Debug)]
pub(crate) struct SourceFailure {
    pub captures: Vec<String>,
    pub reason: String,
}

pub(crate) type SourceMatch = Result<SourceMember, SourceFailure>;

/// Resolve `url`'s path against `root`. `readable` lists the entry types the
/// caller's reader accepts; `None` accepts every file type and leaves the
/// check to the reader.
pub(crate) async fn resolve_pattern(
    root: &tinyfs::WD,
    url: &Url,
    readable: Option<&[EntryType]>,
) -> tinyfs::Result<Vec<SourceMatch>> {
    let path = url.path();
    let matches = if is_exact(path) {
        match root.resolve_path(path).await {
            Ok((_, tinyfs::Lookup::Found(node))) => vec![(node, Vec::new())],
            Ok((_, tinyfs::Lookup::NotFound(..))) => {
                return Err(tinyfs::Error::Other(format!(
                    "source '{url}' does not exist"
                )));
            }
            Ok((_, tinyfs::Lookup::Empty(_))) => {
                return Err(tinyfs::Error::Other(format!(
                    "source '{url}' names an empty path"
                )));
            }
            Err(error) => {
                return Err(tinyfs::Error::Other(format!(
                    "failed to resolve source '{url}': {error}"
                )));
            }
        }
    } else {
        root.collect_matches(path)
            .await
            .map_other_context(format!("failed to resolve source pattern '{url}'"))?
    };
    let mut resolved = Vec::with_capacity(matches.len());
    for (node, captures) in matches {
        if let Some(classified) = classify(root, url, node, captures, readable).await {
            resolved.push(classified);
        }
    }
    Ok(resolved)
}

/// Keep the first member naming each file.
pub(crate) fn dedup_members(members: &mut Vec<SourceMember>) {
    let mut seen = std::collections::HashSet::new();
    members.retain(|member| seen.insert(member.node.id()));
}

/// The members of a resolution in which every match must be a source: the
/// first failure ends the read.
pub(crate) fn require_members(
    url: &Url,
    matches: Vec<SourceMatch>,
) -> tinyfs::Result<Vec<SourceMember>> {
    let mut members = matches
        .into_iter()
        .map(|matched| {
            matched.map_err(|failure| {
                tinyfs::Error::Other(format!("source '{url}': {}", failure.reason))
            })
        })
        .collect::<tinyfs::Result<Vec<_>>>()?;
    dedup_members(&mut members);
    Ok(members)
}

/// The entry types a pattern of `url`'s scheme reads in place of each
/// `requested` table type. Format schemes read raw files that the format
/// decodes; an explicit `+series`/`+table` cast also reads data files as
/// Parquet (docs/url-entry-type-casting.md).
pub(crate) fn readable_entry_types(
    url: &Url,
    requested: &[EntryType],
) -> tinyfs::Result<Vec<EntryType>> {
    let mut types = Vec::new();
    for &entry_type in requested {
        for readable in entry_types_for(url, entry_type)? {
            if !types.contains(&readable) {
                types.push(readable);
            }
        }
    }
    Ok(types)
}

fn entry_types_for(url: &Url, entry_type: EntryType) -> tinyfs::Result<Vec<EntryType>> {
    let scheme = url.scheme();
    let expected_scheme = match entry_type {
        EntryType::TablePhysicalSeries | EntryType::TableDynamic => "series",
        EntryType::TablePhysicalVersion => "table",
        _ => {
            return Err(tinyfs::Error::Other(format!(
                "Unsupported entry_type {entry_type:?} for URL pattern"
            )));
        }
    };
    let is_format_provider = crate::FormatRegistry::get_provider(scheme).is_some();
    if scheme != expected_scheme && scheme != "file" && !is_format_provider {
        return Err(tinyfs::Error::Other(format!(
            "URL scheme '{scheme}' doesn't match entry_type {entry_type:?} (expected '{expected_scheme}', 'file', or format provider)"
        )));
    }
    Ok(if is_format_provider {
        match entry_type {
            EntryType::TablePhysicalSeries => vec![
                EntryType::FilePhysicalVersion,
                EntryType::FilePhysicalSeries,
            ],
            EntryType::TableDynamic => vec![EntryType::FileDynamic],
            EntryType::TablePhysicalVersion => vec![EntryType::FilePhysicalVersion],
            _ => vec![entry_type],
        }
    } else if url.entry_type().is_some() {
        vec![
            entry_type,
            EntryType::FileDynamic,
            EntryType::FilePhysicalVersion,
        ]
    } else {
        vec![entry_type]
    })
}

/// Whether a pattern path names one entry rather than a glob.
pub(crate) fn is_exact(path: &str) -> bool {
    !path.contains('*') && !path.contains('?') && !path.contains('[')
}

async fn classify(
    root: &tinyfs::WD,
    url: &Url,
    node: NodePath,
    captures: Vec<String>,
    readable: Option<&[EntryType]>,
) -> Option<SourceMatch> {
    let matched = node.path().to_path_buf();
    let node = if node.id().entry_type() == EntryType::Symlink {
        match root.get_node_path(&matched).await {
            Ok(target) => target,
            Err(error) => {
                return Some(Err(SourceFailure {
                    captures,
                    reason: format!(
                        "failed to resolve source link '{}': {error}",
                        matched.display()
                    ),
                }));
            }
        }
    } else {
        node
    };
    let entry_type = node.id().entry_type();
    if !entry_type.is_file() {
        return None;
    }
    if let Some(readable) = readable
        && !readable.contains(&entry_type)
    {
        return Some(Err(SourceFailure {
            captures,
            reason: format!(
                "'{}' is a {entry_type:?}, which '{}' patterns do not read (they read {readable:?})",
                matched.display(),
                url.full_scheme()
            ),
        }));
    }
    Some(Ok(SourceMember {
        node,
        matched,
        captures,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinyfs::async_helpers::convenience::create_file_path_with_type;

    #[tokio::test]
    async fn every_match_is_a_member_a_failure_or_not_a_source() {
        let (fs, _context) = crate::factory::test_support::create_test_environment().await;
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/in").await.unwrap();
        let series =
            create_file_path_with_type(&root, "/in/s", b"s", EntryType::FilePhysicalSeries)
                .await
                .unwrap()
                .id();
        _ = create_file_path_with_type(&root, "/in/v", b"v", EntryType::FilePhysicalVersion)
            .await
            .unwrap();
        _ = root.create_dir_path("/in/d").await.unwrap();
        _ = root.create_symlink_path("/in/link", "/in/s").await.unwrap();
        _ = root
            .create_symlink_path("/in/dangling", "/in/missing")
            .await
            .unwrap();

        let url = Url::parse("file:///in/*").unwrap();
        let readable = [EntryType::FilePhysicalSeries];
        let mut members = Vec::new();
        let mut failures = Vec::new();
        for matched in resolve_pattern(&root, &url, Some(&readable)).await.unwrap() {
            match matched {
                Ok(member) => members.push(member.node.id()),
                Err(failure) => failures.push(failure.reason),
            }
        }
        // The link reads /in/s; the directory is not a source.
        assert_eq!(members, [series, series]);
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert!(
            failures.iter().any(|f| f.contains("'/in/dangling'")),
            "{failures:?}"
        );
        assert!(
            failures
                .iter()
                .any(|f| f.contains("'/in/v' is a FilePhysicalVersion")),
            "{failures:?}"
        );

        let matches = resolve_pattern(&root, &url, Some(&readable)).await.unwrap();
        assert!(require_members(&url, matches).is_err());

        let missing = Url::parse("file:///in/nothing").unwrap();
        let error = resolve_pattern(&root, &missing, None).await.err().unwrap();
        assert!(error.to_string().contains("does not exist"), "{error}");
    }
}
