// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::StewardTransactionGuard;
use crate::StewardError;
use chrono::{DateTime, Utc};
use provider::{FactoryContext, FactoryRegistry, registry::PreCommitFn};
use tinyfs::{EntryType, FileID, WD};

pub(super) struct Hook {
    name: String,
    factory: &'static str,
    id: FileID,
    config: serde_json::Value,
    execute: PreCommitFn,
    evaluation_time: DateTime<Utc>,
}

// Inspect directory metadata before opening anything. A link, mount or
// dynamic directory must not redirect discovery or invoke a different factory.
async fn local_child(dir: &WD, name: &str, expected: EntryType) -> Result<FileID, StewardError> {
    let parent = dir.node_path();
    let path = parent.path().join(name);
    let entry = dir
        .entry(name)
        .await?
        .ok_or_else(|| StewardError::PreCommit(format!("missing path '{}'", path.display())))?;
    let id = parent.id().child_id(entry.child_node_id);
    if entry.pond_id.is_some() || entry.entry_type != expected || id.entry_type() != expected {
        return Err(StewardError::PreCommit(format!(
            "'{}' must be a local {expected:?}",
            path.display()
        )));
    }
    Ok(id)
}

impl StewardTransactionGuard<'_> {
    pub(crate) async fn prepare_hooks(
        &mut self,
        names: &[&str],
        evaluation_time: DateTime<Utc>,
    ) -> Result<(), StewardError> {
        let mut names = names.to_vec();
        names.sort_unstable();
        let mut dir = self.root().await?;
        for component in ["system", "precommit"] {
            _ = local_child(&dir, component, EntryType::DirectoryPhysical).await?;
            dir = dir.open_dir_path(component).await?;
        }

        for name in names {
            if matches!(name, "" | "." | "..") || name.contains('/') {
                return Err(StewardError::PreCommit(format!(
                    "invalid hook name '{name}'"
                )));
            }
            if self
                .pre_commit_hooks
                .last()
                .is_some_and(|hook| hook.name == name)
            {
                return Err(StewardError::PreCommit(format!("duplicate hook '{name}'")));
            }
            let id = local_child(&dir, name, EntryType::FileDynamic).await?;
            let (factory, raw) = self.get_dynamic_node_config(id).await?.ok_or_else(|| {
                StewardError::PreCommit(format!("missing factory config for '{name}'"))
            })?;
            let descriptor = FactoryRegistry::get_factory(&factory).ok_or_else(|| {
                StewardError::PreCommit(format!("unknown factory '{factory}' for '{name}'"))
            })?;
            let execute = descriptor.pre_commit.ok_or_else(|| {
                StewardError::PreCommit(format!("factory '{factory}' is not eligible for '{name}'"))
            })?;
            let config = descriptor.resolve_config(&raw).map_err(|error| {
                StewardError::PreCommit(format!("invalid config for '{name}': {error}"))
            })?;
            self.pre_commit_hooks.push(Hook {
                name: name.to_owned(),
                factory: descriptor.name,
                id,
                config,
                execute,
                evaluation_time,
            });
        }
        Ok(())
    }

    pub(super) async fn ensure_quiescent_and_run_hooks(&mut self) -> Result<(), StewardError> {
        let coherence = self.state()?.coherence_state();
        coherence.ensure_quiescent()?;
        for hook in std::mem::take(&mut self.pre_commit_hooks) {
            let context = FactoryContext::with_metadata(
                self.provider_context()?,
                hook.id,
                self.control_table.pond_metadata().clone(),
            )
            .with_txn_seq(self.txn_meta.txn_seq);
            let work = async { (hook.execute)(hook.config, context, hook.evaluation_time).await };
            self.trace
                .pre_commit_work(hook.factory, &hook.name, work)
                .await
                .and_then(|()| coherence.ensure_quiescent())
                .map_err(|error| {
                    StewardError::PreCommit(format!("'{}' failed: {error}", hook.name))
                })?;
        }
        Ok(())
    }
}
