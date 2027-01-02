// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Discover local `/system/run` factories and record each execution against the parent commit.

use super::{PostCommit, Trace, status};
use crate::control_table::TransactionType;
use crate::guard::reserved_nodes::write_reserved_nodes;
use crate::{PondTxnMetadata, StewardError};
use log::{debug, info};
use provider::registry::ExecutionContext;
use provider::{FactoryRegistry, PostCommitAccess};
use std::path::Path;
use std::time::Instant;
use tinyfs::FS;
use tlogfs::transaction_guard::TransactionGuard;

fn post_commit_factory_result(failures: Vec<String>) -> Result<(), StewardError> {
    if failures.is_empty() {
        Ok(())
    } else {
        Err(StewardError::Content(format!(
            "post-commit factory execution failed after local transaction committed: {}",
            failures.join("; ")
        )))
    }
}

/// Configuration for a post-commit factory to be executed
struct PostCommitFactoryConfig {
    factory_name: String,
    config_path: String,
    config_bytes: Vec<u8>,
    parent_node_id: tinyfs::FileID,
}

impl PostCommit<'_> {
    /// Run post-commit factories after a successful write transaction
    /// This discovers and executes factories from /system/run/* in order
    /// Only runs factories configured with "push" mode (skips "pull" mode factories)
    pub(super) async fn run_factories(
        &mut self,
        data_persistence: &mut tlogfs::OpLogPersistence,
    ) -> Result<(), StewardError> {
        debug!("Starting post-commit factory discovery and execution");

        let discovery_metadata = PondTxnMetadata::new(
            data_persistence.last_txn_seq(),
            tlogfs::PondUserMetadata::new(vec![
                "internal".to_string(),
                "post-commit-read".to_string(),
            ]),
        );
        let discovery_tx = data_persistence
            .begin_read(&discovery_metadata)
            .await
            .map_err(StewardError::DataInit)?;

        let execution_result = self
            .run_post_commit_factories_in_snapshot(&discovery_tx)
            .await;
        let close_result = discovery_tx
            .commit()
            .await
            .map(|_| ())
            .map_err(|error| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(error)));

        match (execution_result, close_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
            (Err(execution_error), Err(close_error)) => Err(StewardError::Content(format!(
                "post-commit factory execution failed and its read snapshot could not close: \
                 {execution_error}; close: {close_error}"
            ))),
        }
    }

    async fn run_post_commit_factories_in_snapshot(
        &mut self,
        discovery_tx: &TransactionGuard<'_>,
    ) -> Result<(), StewardError> {
        let (factory_configs, mut failures) =
            self.discover_post_commit_factories(discovery_tx).await?;

        debug!("Discovered {} factory node(s)", factory_configs.len());

        // Filter factories based on their execution mode
        let mut factories_to_run = Vec::new();

        for config in factory_configs {
            // Check factory mode setting - set default "push" for unconfigured factories
            let factory_mode = match self.control_table.get_factory_mode(&config.factory_name) {
                Some(mode) => mode,
                None => {
                    // Default to "push" mode for post-commit factories in /system/run/
                    info!(
                        "Factory '{}' has no mode configured, defaulting to 'push' (automatic execution)",
                        config.factory_name
                    );
                    // Set the default mode in control table for future use
                    if let Err(e) = self
                        .control_table
                        .set_factory_mode(&config.factory_name, "push")
                        .await
                    {
                        self.trace
                            .skipped_factory(&config.config_path, "mode_error");
                        failures.push(format!(
                            "{}: set default factory mode: {}",
                            config.config_path, e
                        ));
                        continue;
                    }
                    "push".to_string()
                }
            };

            if factory_mode == "pull" {
                self.trace.skipped_factory(&config.config_path, "pull_only");
                info!(
                    "Skipping factory '{}' (mode: pull, only runs on manual sync)",
                    config.factory_name
                );
                continue;
            }

            debug!(
                "Will execute factory '{}' (mode: {})",
                config.factory_name, factory_mode
            );
            let Some(access) = FactoryRegistry::post_commit_access(&config.factory_name) else {
                self.trace
                    .skipped_factory(&config.config_path, "ineligible");
                failures.push(format!(
                    "{}: factory '{}' is not registered for automatic post-commit execution",
                    config.config_path, config.factory_name
                ));
                continue;
            };
            factories_to_run.push((config, factory_mode, access));
        }

        if factories_to_run.is_empty() {
            info!("No factories configured for post-commit execution");
            return post_commit_factory_result(failures);
        }

        info!(
            "Executing {} post-commit factor{}",
            factories_to_run.len(),
            if factories_to_run.len() == 1 {
                "y"
            } else {
                "ies"
            }
        );

        // Record the full queue of pending tasks in a SINGLE control-table
        // commit rather than one per factory.
        let pending_entries: Vec<(i64, String, String)> = factories_to_run
            .iter()
            .enumerate()
            .map(|(i, (config, _, _))| {
                (
                    (i + 1) as i64,
                    config.factory_name.clone(),
                    config.config_path.clone(),
                )
            })
            .collect();
        if let Err(e) = self
            .control_table
            .record_post_commit_pending_batch(self.txn_meta, &pending_entries)
            .await
        {
            failures.push(format!("record post-commit pending batch: {e}"));
        }

        let total_factories = factories_to_run.len();

        // Execute each factory independently. Read-only factories record only
        // their PostPush* terminal result; read-write factories also record
        // their child data transaction lifecycle.
        for (execution_seq, (config, mode, access)) in factories_to_run.into_iter().enumerate() {
            let execution_seq = (execution_seq + 1) as i64; // 1-indexed
            debug!(
                "Executing post-commit factory {}/{}: {} from {} (mode: {})",
                execution_seq, total_factories, config.factory_name, config.config_path, mode
            );

            // Execute the factory
            let result = match access {
                PostCommitAccess::ReadOnly => {
                    self.execute_read_only(discovery_tx, execution_seq, &config, mode)
                        .await
                }
                PostCommitAccess::ReadWrite => {
                    self.execute_read_write(execution_seq, &config, mode).await
                }
            };
            self.trace.factory(
                execution_seq,
                &config.factory_name,
                &config.config_path,
                access,
                status(&result),
            );
            match result {
                Ok(()) => {
                    info!("Post-commit factory succeeded: {}", config.config_path);
                }
                Err(e) => {
                    log::error!("Post-commit factory failed: {} - {}", config.config_path, e);
                    failures.push(format!("{}: {}", config.config_path, e));
                }
            }
        }

        info!("Post-commit factory execution complete");
        post_commit_factory_result(failures)
    }

    /// Discover post-commit factory configurations from /system/run/*
    /// Returns factory configs sorted by config_path
    async fn discover_post_commit_factories(
        &self,
        discovery_tx: &TransactionGuard<'_>,
    ) -> Result<(Vec<PostCommitFactoryConfig>, Vec<String>), StewardError> {
        debug!("Discovering post-commit factories from /system/run/*");

        let fs = FS::new(discovery_tx.state()?)
            .await
            .map_err(|e| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))?;

        let root = fs
            .root()
            .await
            .map_err(|e| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))?;

        // No /system or no /system/run means no configs. Any other failure,
        // including a dangling link on the way, is an error: skipping
        // post-commit runs would leave their outputs stale without a trace.
        const RUN_DIR: &str = "/system/run";
        debug!(
            "Checking for {RUN_DIR} directory at txn_seq={}",
            self.txn_meta.txn_seq
        );
        match root.resolve_path(RUN_DIR).await {
            Ok((_, tinyfs::Lookup::NotFound(..))) => {
                debug!("{RUN_DIR} does not exist");
                return Ok((Vec::new(), Vec::new()));
            }
            Err(tinyfs::Error::NotFound(missing)) if missing == Path::new(RUN_DIR) => {
                debug!("/system does not exist");
                return Ok((Vec::new(), Vec::new()));
            }
            Ok(_) => debug!("Resolved {RUN_DIR}"),
            Err(e) => return Err(StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e))),
        }

        // Use collect_matches to find all configs in /system/run/*
        // Returns Vec<(NodePath, Vec<String>)> where first element is path, second is captures
        debug!("Looking for configs matching /system/run/*");
        let matches = root
            .collect_matches("/system/run/*")
            .await
            .map_err(|e| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))?;

        debug!("Found {} matches for /system/run/*", matches.len());

        // D5.7b.3: scope auto-exec to local pond_id. Configs whose
        // node lives under a cross-pond mount (foreign pond_id) are
        // skipped here -- they remain invokable via explicit
        // `pond run /imports/foo/system/run/whatever`.
        let local_pond_id_str = self.control_table.pond_metadata().pond_id.to_string();
        let local_pond_uuid: uuid7::Uuid = local_pond_id_str.parse().map_err(|e| {
            StewardError::ControlTable(format!(
                "local pond_id `{}` is not a valid uuid7: {}",
                local_pond_id_str, e
            ))
        })?;

        let mut factory_configs = Vec::new();
        let mut failures = Vec::new();

        for (node_path, _captures) in matches {
            let config_path_str = node_path.path().to_string_lossy().to_string();
            let config_file_id = node_path.id();

            if config_file_id.pond_id() != local_pond_uuid {
                self.trace.skipped_factory(&config_path_str, "foreign");
                debug!(
                    "Skipping foreign post-commit config {} (pond_id={} != local {})",
                    config_path_str,
                    config_file_id.pond_id(),
                    local_pond_uuid
                );
                continue;
            }

            debug!(
                "Found post-commit config: {} (id={})",
                config_path_str, config_file_id
            );

            // Get parent directory ID (needed for factory context)
            let parent_path = node_path.dirname();
            let (parent_wd, _lookup) = match root.resolve_path(&parent_path).await {
                Ok(result) => result,
                Err(e) => {
                    self.trace.skipped_factory(&config_path_str, "parent_error");
                    failures.push(format!(
                        "{}: resolve parent '{}': {}",
                        config_path_str,
                        parent_path.display(),
                        e
                    ));
                    continue;
                }
            };
            let parent_id = parent_wd.node_path().id();

            // Read the config file using async_reader_path + read_to_end
            let config_bytes = {
                let mut reader = match root.async_reader_path(node_path.path()).await {
                    Ok(r) => r,
                    Err(e) => {
                        self.trace.skipped_factory(&config_path_str, "open_error");
                        failures.push(format!("{}: open config: {}", config_path_str, e));
                        continue;
                    }
                };

                let mut buffer = Vec::new();
                match tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut buffer).await {
                    Ok(bytes_read) => {
                        debug!("Read {} bytes from config {}", bytes_read, config_path_str);
                        debug!("Config content: {}", String::from_utf8_lossy(&buffer));
                        buffer
                    }
                    Err(e) => {
                        self.trace.skipped_factory(&config_path_str, "read_error");
                        failures.push(format!("{}: read config: {}", config_path_str, e));
                        continue;
                    }
                }
            };

            // Get the factory name from the oplog entry for this config file
            let factory_name = match discovery_tx
                .state()?
                .get_factory_for_node(config_file_id)
                .await
            {
                Ok(Some(name)) => name,
                Ok(None) => {
                    self.trace.skipped_factory(&config_path_str, "not_factory");
                    failures.push(format!(
                        "{}: no factory is associated with the config node",
                        config_path_str
                    ));
                    continue;
                }
                Err(e) => {
                    self.trace.skipped_factory(&config_path_str, "lookup_error");
                    failures.push(format!(
                        "{}: read associated factory: {}",
                        config_path_str, e
                    ));
                    continue;
                }
            };

            factory_configs.push(PostCommitFactoryConfig {
                factory_name,
                config_path: config_path_str,
                config_bytes,
                parent_node_id: parent_id,
            });
        }

        // Sort by config_path for deterministic execution order
        factory_configs.sort_by(|a, b| a.config_path.cmp(&b.config_path));

        Ok((factory_configs, failures))
    }

    fn expand_post_commit_config(
        config_path: &str,
        config_bytes: &[u8],
    ) -> Result<Vec<u8>, StewardError> {
        let config = std::str::from_utf8(config_bytes).map_err(|error| {
            StewardError::Content(format!(
                "post-commit config '{config_path}' is not valid UTF-8: {error}"
            ))
        })?;
        if !utilities::env_substitution::has_env_refs(config) {
            return Ok(config_bytes.to_vec());
        }
        utilities::env_substitution::substitute_env_vars(config)
            .map(String::into_bytes)
            .map_err(|error| {
                StewardError::Content(format!(
                    "failed to expand environment variables in post-commit config \
                     '{config_path}': {error}"
                ))
            })
    }

    /// Execute a host-side post-commit factory against the shared committed snapshot.
    async fn execute_read_only(
        &mut self,
        discovery_tx: &TransactionGuard<'_>,
        execution_seq: i64,
        config: &PostCommitFactoryConfig,
        mode: String,
    ) -> Result<(), StewardError> {
        let factory_start = Instant::now();
        let factory_context = self.factory_context(discovery_tx, config)?;
        let expanded_config =
            Self::expand_post_commit_config(&config.config_path, &config.config_bytes)?;
        let work = FactoryRegistry::execute::<tlogfs::TLogFSError>(
            &config.factory_name,
            &expanded_config,
            factory_context,
            ExecutionContext::control_reader(vec![mode]),
        );
        // Readers share the dispatching commit's snapshot and have no child write.
        let result = self
            .trace
            .post_commit_work(
                execution_seq,
                &config.factory_name,
                &config.config_path,
                PostCommitAccess::ReadOnly,
                work,
            )
            .await;
        let duration_ms = factory_start.elapsed().as_millis() as i64;
        let outcome = result.as_ref().map(|_| ()).map_err(ToString::to_string);
        let record_result = self
            .control_table
            .record_read_only_factory_terminal(self.txn_meta, execution_seq, duration_ms, outcome)
            .await;

        match (result, record_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), Ok(())) => Err(StewardError::DataInit(error)),
            (Ok(()), Err(error)) => Err(error),
            (Err(execution_error), Err(record_error)) => Err(StewardError::Content(format!(
                "factory execution failed: {execution_error}; recording its failure also failed: \
                 {record_error}"
            ))),
        }
    }

    fn factory_context(
        &self,
        tx: &TransactionGuard<'_>,
        config: &PostCommitFactoryConfig,
    ) -> Result<provider::FactoryContext, StewardError> {
        Ok(provider::FactoryContext::with_metadata(
            tx.state()?.as_provider_context(),
            config.parent_node_id,
            self.control_table.get_pond_metadata().clone(),
        )
        .with_txn_seq(self.txn_meta.txn_seq))
    }

    async fn execute_read_write(
        &mut self,
        execution_seq: i64,
        config: &PostCommitFactoryConfig,
        mode: String,
    ) -> Result<(), StewardError> {
        let data_path = crate::get_data_path(self.pond_path);
        let pond_id = self.control_table.pond_metadata().pond_id.to_string();
        let mut data_persistence = tlogfs::OpLogPersistence::open(&data_path, pond_id)
            .await
            .map_err(StewardError::DataInit)?;

        // Open a new write transaction for factory execution.
        // Use `last_txn_seq + 1` from the freshly-opened persistence rather
        // than `self.txn_meta.txn_seq + 1`: if multiple post-commit factories
        // run in a single outer commit, each successive factory must allocate
        // the next sequence after the previous factory's commit.
        let factory_start = Instant::now();
        let factory_txn_seq = data_persistence.last_txn_seq() + 1;
        let metadata = PondTxnMetadata::new(
            factory_txn_seq,
            tlogfs::PondUserMetadata::new(vec![
                "internal".to_string(),
                "post-commit-factory".to_string(),
                config.factory_name.clone(),
                config.config_path.clone(),
            ]),
        );

        // Record `Begin` on the control table BEFORE opening the data
        // transaction so the factory's write has a complete audit trail.
        // Without this row, replication's `Remote::push` sees `NoSuchCommit`
        // for the factory's txn_seq and silently drops the bundle, breaking
        // cross-pond replication of factory-produced data.
        self.control_table
            .record_begin(
                &metadata,
                Some(self.txn_meta.txn_seq),
                TransactionType::Write,
            )
            .await
            .map_err(|e| {
                StewardError::ControlTable(format!(
                    "Failed to record post-commit factory begin: {}",
                    e
                ))
            })?;

        let factory_tx = data_persistence
            .begin_write(&metadata)
            .await
            .map_err(StewardError::DataInit)?;
        let trace = Trace::begin(
            self.control_table,
            &metadata,
            TransactionType::Write,
            Some((self.trace, execution_seq)),
        );

        let factory_context = self
            .factory_context(&factory_tx, config)
            .inspect_err(|_| trace.stopped("dropped", "factory_setup"))?;
        let expanded_config =
            Self::expand_post_commit_config(&config.config_path, &config.config_bytes)
                .inspect_err(|_| trace.stopped("dropped", "factory_setup"))?;
        let work = FactoryRegistry::execute(
            &config.factory_name,
            &expanded_config,
            factory_context,
            ExecutionContext::control_writer(vec![mode]),
        );
        let result = trace
            .post_commit_work(
                execution_seq,
                &config.factory_name,
                &config.config_path,
                PostCommitAccess::ReadWrite,
                work,
            )
            .await;

        self.finish_factory_write(
            factory_tx,
            &metadata,
            execution_seq,
            factory_start,
            result,
            trace,
        )
        .await
    }

    async fn finish_factory_write(
        &mut self,
        factory_tx: TransactionGuard<'_>,
        metadata: &PondTxnMetadata,
        execution_seq: i64,
        factory_start: Instant,
        result: Result<(), tlogfs::TLogFSError>,
        trace: Trace,
    ) -> Result<(), StewardError> {
        // A child write stamps the same reserved nodes as the primary write.
        let prepared_commit = {
            let counts = factory_tx
                .state()
                .inspect_err(|_| trace.stopped("dropped", "prepare"))?
                .try_pending_operation_counts();
            let reserve = counts.is_some_and(|(records, dirs)| records > 0 || dirs > 0);
            trace.pending(counts, reserve);
            if reserve {
                Some(
                    write_reserved_nodes(
                        &factory_tx,
                        self.pond_path,
                        self.control_table.pond_id_uuid(),
                        metadata,
                        &Default::default(),
                    )
                    .await
                    .inspect_err(|_| trace.stopped("dropped", "prepare"))?,
                )
            } else {
                None
            }
        };

        let commit_result = factory_tx.commit().await;
        let duration_ms = factory_start.elapsed().as_millis() as i64;

        // The PostPush outcome reflects the FACTORY's execution result, not
        // the data commit: a factory that errored may still have committed
        // partial data, in which case we record DataCommitted/Completed for
        // the factory transaction but PostPushFailed for the parent.
        let outcome: Result<(), String> = result.as_ref().map(|_| ()).map_err(|e| format!("{}", e));

        match commit_result {
            Ok((Some(new_version), persistence)) => {
                trace.committed(new_version);
                // Partition checksums are retired (Decision D9, step 5b): the
                // per-directory tree hashes in the content tree subsume them.
                //
                // The factory commit appended a commit-log leaf exactly when it
                // wrote reserved nodes (content changed).  Record its spine into
                // the disposable control-table cache and reconcile the tlog.
                let (factory_spine, log_update) = prepared_commit
                    .map(|prepared| (prepared.spine, prepared.log_update))
                    .unzip();

                // DataCommitted + Completed (factory txn) + PostPush* (parent)
                // in a single batched control-table commit.
                self.control_table
                    .record_factory_terminal_batch(
                        metadata,
                        self.txn_meta,
                        execution_seq,
                        Some(new_version),
                        duration_ms,
                        factory_spine,
                        outcome,
                    )
                    .await
                    .map_err(|e| {
                        trace.audit_failed("commit");
                        StewardError::ControlTable(format!(
                            "Failed to record post-commit factory terminal batch: {}",
                            e
                        ))
                    })?;
                super::publish_data_commit(
                    self.pond_path,
                    self.control_table.pond_id_uuid(),
                    persistence.table(),
                    log_update,
                )
                .await;
                debug!(
                    "Post-commit factory transaction {} committed (seq={}, version={})",
                    metadata.user.txn_id, metadata.txn_seq, new_version
                );
            }
            Ok((None, _persistence)) => {
                trace.unchanged();
                // Factory write was a no-op (no records produced).  Record
                // `Completed` + PostPush* so the audit trail terminates the
                // `Begin`; no DataCommitted since nothing was written.
                self.control_table
                    .record_factory_terminal_batch(
                        metadata,
                        self.txn_meta,
                        execution_seq,
                        None,
                        duration_ms,
                        None,
                        outcome,
                    )
                    .await
                    .map_err(|e| {
                        trace.audit_failed("completion");
                        StewardError::ControlTable(format!(
                            "Failed to record post-commit factory no-op terminal batch: {}",
                            e
                        ))
                    })?;
                debug!(
                    "Post-commit factory transaction {} was a write no-op (seq={})",
                    metadata.user.txn_id, metadata.txn_seq
                );
            }
            Err(commit_err) => {
                trace.stopped("failed", "commit");
                // Commit failed - record Failed + PostPushFailed so the Begin
                // row is terminated and the audit log isn't left dangling.
                let err_msg = format!("{}", commit_err);
                if let Err(record_err) = self
                    .control_table
                    .record_factory_aborted_batch(
                        metadata,
                        self.txn_meta,
                        execution_seq,
                        err_msg.clone(),
                        duration_ms,
                    )
                    .await
                {
                    trace.audit_failed("failure");
                    log::error!(
                        "Failed to record post-commit factory failure: {} (original error: {})",
                        record_err,
                        err_msg
                    );
                }
                return Err(StewardError::DataInit(tlogfs::TLogFSError::TinyFS(
                    commit_err,
                )));
            }
        }

        result.map_err(StewardError::DataInit)
    }
}
