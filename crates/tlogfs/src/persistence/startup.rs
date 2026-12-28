// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Resolve local identity and recover independent transaction sequences.

use super::{MAX_HINT_FILES, PondTxnMetadata, TLogFSError};
use arrow::array::StringArray;
use deltalake::{DeltaTable, kernel::Action};
use futures::TryStreamExt;
use std::collections::HashMap;

/// The preceding Delta version whose transaction sequences all belonged to
/// this commit's pond. A retried commit can land at a later version.
pub(super) const SINGLE_POND_BASE: &str = "pond_single_sequence_base";

pub(super) enum Identity {
    Known(String),
    Cached(String),
}

#[derive(Default)]
pub(super) struct Startup {
    first_local: Option<String>,
    seqs: HashMap<String, i64>,
}

impl Startup {
    pub(super) async fn read(table: &DeltaTable) -> Result<Self, TLogFSError> {
        let mut startup = Self::default();
        let store = table.log_store();
        let tip = table.snapshot()?.version();
        let mut version = tip;
        while let Some(bytes) = store.read_commit_entry(version).await? {
            if startup.observe_commit(version, &bytes)? || version == 0 {
                return Ok(startup);
            }
            version -= 1;
        }
        if version == tip {
            return Err(TLogFSError::Internal(format!(
                "missing Delta commit {tip} during sequence recovery"
            )));
        }

        // Retention can remove older JSONs. A gap does not prove that every
        // earlier commit expired. Delta's history(None) can also see newer
        // commits, so look only below the gap in this snapshot.
        log::debug!("Checking for retained Delta commits before missing version {version}");
        let prefix = format!("{}/", store.log_path());
        let mut entries = table.object_store().list(Some(store.log_path()));
        let mut earlier = Vec::new();
        while let Some(entry) = entries
            .try_next()
            .await
            .map_err(deltalake::DeltaTableError::from)?
        {
            if let Some(name) = entry.location.as_ref().strip_prefix(&prefix)
                && let Some(number) = name.strip_suffix(".json")
                && number.len() == 20
                && let Ok(v) = number.parse::<u64>()
                && v < version
            {
                earlier.push(v);
            }
        }
        earlier.sort_unstable();
        for v in earlier.into_iter().rev() {
            let bytes = store.read_commit_entry(v).await?.ok_or_else(|| {
                TLogFSError::Internal(format!(
                    "listed Delta commit {v} disappeared during sequence recovery"
                ))
            })?;
            if startup.observe_commit(v, &bytes)? {
                break;
            }
        }
        Ok(startup)
    }

    /// Return true when this transaction accounts for the remaining prefix.
    fn observe_commit(&mut self, version: u64, bytes: &bytes::Bytes) -> Result<bool, TLogFSError> {
        let Some(commit) = deltalake::logstore::get_actions(version, bytes)?
            .into_iter()
            .find_map(|action| match action {
                Action::CommitInfo(info) => Some(info),
                _ => None,
            })
        else {
            return Ok(false);
        };
        let base = commit
            .info
            .get(SINGLE_POND_BASE)
            .map(|value| {
                value.as_u64().ok_or_else(|| {
                    TLogFSError::Internal(format!(
                        "invalid {SINGLE_POND_BASE} at Delta version {version}"
                    ))
                })
            })
            .transpose()?;
        let Some(meta) = PondTxnMetadata::try_from_delta_metadata(&commit.info).map_err(|e| {
            TLogFSError::Internal(format!("invalid pond_txn at Delta version {version}: {e}"))
        })?
        else {
            if base.is_some() {
                return Err(TLogFSError::Internal(format!(
                    "missing pond_txn for {SINGLE_POND_BASE} at Delta version {version}"
                )));
            }
            return Ok(false);
        };
        if base.is_some() && (!meta.is_local_origin() || meta.txn_seq <= 0) {
            return Err(TLogFSError::Internal(format!(
                "invalid sequence owner or number at Delta version {version}"
            )));
        }
        self.observe(meta);
        Ok(base.is_some_and(|v| v.checked_add(1) == Some(version)))
    }

    fn observe(&mut self, meta: PondTxnMetadata) {
        // We visit newest first. The last local candidate is the
        // original writer, even if a foreign producer is far ahead.
        if meta.is_local_origin() {
            self.first_local = Some(meta.pond_id.clone());
        }
        let seq = self.seqs.entry(meta.pond_id).or_default();
        *seq = (*seq).max(meta.txn_seq);
    }

    /// One active file owned by the first local writer proves both identity
    /// rules agree: it is either the sole partition owner or the local origin
    /// of a mixed table. The control cache alone cannot supply this evidence.
    pub(super) fn confirmed_owner(
        &self,
        table: &DeltaTable,
    ) -> Result<Option<(&str, usize)>, TLogFSError> {
        let Some(local) = self.first_local.as_deref() else {
            return Ok(None);
        };
        let snapshot = table.snapshot()?;
        if !snapshot
            .schema()
            .field("pond_id")
            .is_some_and(|field| field.data_type() == &deltalake::kernel::DataType::STRING)
        {
            return Ok(None);
        }
        let files = snapshot.snapshot().try_log_data()?;
        for (index, file) in files.iter().take(MAX_HINT_FILES).enumerate() {
            let values = file.partition_values_map();
            if values.get("pond_id").and_then(Option::as_deref) == Some(local) {
                return Ok(Some((local, index + 1)));
            }
        }
        Ok(None)
    }

    pub(super) async fn pond_id(
        table: &DeltaTable,
        startup: Option<&Self>,
    ) -> Result<Option<String>, TLogFSError> {
        if let Some(known) = startup
            && let Some((local, examined)) = known.confirmed_owner(table)?
        {
            log::debug!("Confirmed local pond {local} after {examined} active Delta files");
            return Ok(Some(local.to_owned()));
        }
        let batch = table.snapshot()?.add_actions_table(true)?;
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let Some(column) = batch.column_by_name("partition.pond_id") else {
            return Ok(None);
        };
        let owners = column
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                TLogFSError::Internal("partition.pond_id column is not a StringArray".to_string())
            })?;
        let mut ids = owners.iter().flatten();
        let Some(first) = ids.next() else {
            return Ok(None);
        };
        if ids.all(|id| id == first) {
            return Ok(Some(first.to_owned()));
        }
        match startup {
            Some(known) => Ok(known.first_local.clone()),
            None => Ok(Self::read(table).await?.first_local),
        }
    }

    pub(super) async fn resolve(
        mut self,
        table: &DeltaTable,
        identity: Identity,
    ) -> Result<(String, HashMap<String, i64>, Option<u64>), TLogFSError> {
        let id = match identity {
            Identity::Known(id) => id,
            Identity::Cached(cached) => Self::pond_id(table, Some(&self)).await?.unwrap_or(cached),
        };
        let version = table.snapshot()?.version();
        let single_owner = (version == 0 && self.seqs.is_empty())
            || (self.seqs.len() == 1 && self.seqs.contains_key(&id));
        // A legacy unstamped sequence belongs to the resolved local pond.
        if let Some(legacy) = self.seqs.remove("") {
            let seq = self.seqs.entry(id.clone()).or_default();
            *seq = (*seq).max(legacy);
        }
        Ok((id, self.seqs, single_owner.then_some(version)))
    }
}
