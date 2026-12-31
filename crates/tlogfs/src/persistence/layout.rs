// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Evidence for carrying local record names across one native Delta append.

use super::{PondTxnMetadata, State, metadata::single_node_floor};
use bytes::Bytes;
use deltalake::kernel::Action;
use std::path::{Path, PathBuf};
use tinyfs::persistence::TableLayoutChange;
use tinyfs::{EntryType, FileID, Result, ResultExt};

impl State {
    pub(super) async fn stable_snapshot(&self) -> Result<Option<(PathBuf, u64)>> {
        self.coherence.ensure_open()?;
        let inner = self.inner.lock().await;
        if !inner.records.is_empty()
            || !inner.pending_files.is_empty()
            || !inner.pending_mtimes.is_empty()
            || inner.versions.values().any(|v| v.pending_or_reserved > 0)
            || !inner.external_add_actions.is_empty()
            || inner
                .directories
                .values()
                .any(|directory| directory.modified)
        {
            return Ok(None);
        }
        Ok(inner
            .table
            .version()
            .map(|version| (inner.path.clone(), version)))
    }
}

pub(super) async fn snapshot_commit(path: &Path, version: u64) -> Result<Option<(String, Bytes)>> {
    let commit_path = path.join("_delta_log").join(format!("{version:020}.json"));
    let bytes = match tokio::fs::read(&commit_path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(error).map_other_context(format!(
                "read Delta snapshot identity '{}'",
                commit_path.display()
            ));
        }
    };
    let token = format!(
        "tlogfs:{}:{version}:{}",
        path.display(),
        blake3::hash(&bytes).to_hex()
    );
    Ok(Some((token, bytes.into())))
}

pub(super) async fn adjacent_table_change(
    path: &Path,
    version: u64,
    id: FileID,
    previous: &str,
    current: &str,
    through: u64,
) -> Result<TableLayoutChange> {
    use TableLayoutChange::{Appended, Unchanged, Unknown};

    if version == 0 || id.entry_type() != EntryType::TablePhysicalSeries {
        return Ok(Unknown);
    }
    // Use the transaction's pinned version, never a path or version supplied by the cache.
    let Some((base, _)) = snapshot_commit(path, version - 1).await? else {
        return Ok(Unknown);
    };
    if base != previous {
        return Ok(Unknown);
    }
    let Some((tip, bytes)) = snapshot_commit(path, version).await? else {
        return Ok(Unknown);
    };
    if tip != current {
        return Ok(Unknown);
    }
    let pond = id.pond_id().to_string();
    let part = id.part_id().to_string();
    let node = id.node_id().to_string();
    let mut native = false;
    let mut change = Unchanged;
    for action in deltalake::logstore::get_actions(version, &bytes)
        .map_other_context(format!("read Delta actions at {version} for {id}"))?
    {
        match action {
            Action::CommitInfo(info) => {
                let meta = PondTxnMetadata::try_from_delta_metadata(&info.info)
                    .map_other_context(format!("read pond transaction at {version} for {id}"))?;
                if native || !meta.is_some_and(|m| m.is_local_origin() && m.pond_id == pond) {
                    return Ok(Unknown);
                }
                native = true;
            }
            Action::Add(add) if add.data_change && add.deletion_vector.is_none() => {
                let partition =
                    |key: &str| add.partition_values.get(key).and_then(Option::as_deref);
                let (Some(owner), Some(directory)) = (partition("pond_id"), partition("part_id"))
                else {
                    return Ok(Unknown);
                };
                if owner != pond || directory != part {
                    continue;
                }
                let Some(raw) = add.stats else {
                    return Ok(Unknown);
                };
                let stats = serde_json::from_str(&raw)
                    .map_other_context(format!("decode Delta statistics for {}", add.path))?;
                let Some((candidate, floor)) = single_node_floor(&stats) else {
                    return Ok(Unknown);
                };
                if candidate != node {
                    continue;
                }
                // A repeated number can change occurrence ranks. A covering
                // merge can hide a prefix even with a higher physical version.
                let nulls = &stats["nullCount"];
                if !u64::try_from(floor).is_ok_and(|first| first > through)
                    || nulls["collapsed_from"] != stats["numRecords"]
                    || nulls["collapsed_through"] != stats["numRecords"]
                {
                    return Ok(Unknown);
                }
                change = Appended;
            }
            _ => return Ok(Unknown),
        }
    }
    Ok(if native { change } else { Unknown })
}
