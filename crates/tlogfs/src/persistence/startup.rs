// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Resolve local identity and recover independent transaction sequences.

use super::{PondTxnMetadata, TLogFSError};
use arrow::array::StringArray;
use deltalake::DeltaTable;
use futures::TryStreamExt;
use std::collections::HashMap;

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
        let mut history = table.history(None);
        while let Some(commit) = history.try_next().await? {
            let Some(meta) = PondTxnMetadata::from_delta_metadata(&commit.info) else {
                continue;
            };
            // Delta returns newest first. The last local candidate is the
            // original writer, even if a foreign producer is far ahead.
            if !meta.pond_id.is_empty()
                && !matches!(meta.user.args.as_slice(), [a, b, ..] if a == "internal" && b == "apply_pulled_bundle")
            {
                startup.first_local = Some(meta.pond_id.clone());
            }
            let seq = startup.seqs.entry(meta.pond_id).or_default();
            *seq = (*seq).max(meta.txn_seq);
        }
        Ok(startup)
    }

    pub(super) async fn pond_id(
        table: &DeltaTable,
        startup: Option<&Self>,
    ) -> Result<Option<String>, TLogFSError> {
        let batch = table.snapshot()?.add_actions_table(true)?;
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
    ) -> Result<(String, HashMap<String, i64>), TLogFSError> {
        let id = match identity {
            Identity::Known(id) => id,
            Identity::Cached(cached) => Self::pond_id(table, Some(&self)).await?.unwrap_or(cached),
        };
        // A legacy unstamped sequence belongs to the resolved local pond.
        if let Some(legacy) = self.seqs.remove("") {
            let seq = self.seqs.entry(id.clone()).or_default();
            *seq = (*seq).max(legacy);
        }
        Ok((id, self.seqs))
    }
}
