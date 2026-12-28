// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Discover `/sys/remotes` attachments and publish the current tip to push-enabled remotes.

use super::PostCommit;
use crate::{PondTxnMetadata, StewardError};
use log::{debug, info};
use tinyfs::FS;

fn post_commit_remote_result(failures: Vec<String>) -> Result<(), StewardError> {
    if failures.is_empty() {
        Ok(())
    } else {
        Err(StewardError::Content(format!(
            "post-commit auto-push failed after local transaction committed: {}",
            failures.join("; ")
        )))
    }
}

impl PostCommit<'_> {
    /// D4 post-commit auto-push: scan `/sys/remotes/*` and push every
    /// pending `txn_seq` to each attachment whose mode is `push` or
    /// `both`.  This is the replacement for the legacy
    /// `/system/run/<N>-remote` factory dispatch.
    ///
    /// Failures do not roll back the already-durable local data commit, but
    /// they are returned after all configured remotes have been attempted so
    /// the caller cannot report a false success.
    pub(super) async fn push_remotes(&mut self) -> Result<(), StewardError> {
        debug!("Starting post-commit /sys/remotes/* discovery");

        let (remotes, mut failures) = self.discover_sys_remotes().await.map_err(|error| {
            StewardError::Content(format!(
                "post-commit auto-push failed after local transaction committed: \
                 discover /sys/remotes: {error}"
            ))
        })?;

        if remotes.is_empty() {
            debug!("No /sys/remotes/* entries found");
            return post_commit_remote_result(failures);
        }

        // Filter by mode (raw_config key `remote_mode:<name>`); default is push.
        let mut to_push: Vec<(String, crate::RemoteAttachment)> = Vec::new();
        for (name, attachment) in remotes {
            let mode_key = format!("{}{}", crate::REMOTE_MODE_PREFIX, name);
            let mode_str = match self.control_table.raw_config_get(&mode_key).await {
                Ok(Some(v)) if !v.is_empty() => v,
                Ok(_) => "push".to_string(),
                Err(error) => {
                    self.trace.remote(&name, "mode_error");
                    failures.push(format!("{name}: read mode: {error}"));
                    continue;
                }
            };
            let mode = match crate::RemoteMode::parse(&mode_str) {
                Ok(m) => m,
                Err(e) => {
                    self.trace.remote(&name, "mode_error");
                    failures.push(format!("{name}: invalid mode `{mode_str}`: {e}"));
                    continue;
                }
            };
            if !mode.pushes() {
                self.trace.remote(&name, "pull_only");
                debug!(
                    "post-commit auto-push: skipping `{}` (mode={})",
                    name,
                    mode.as_str()
                );
                continue;
            }
            to_push.push((name, attachment));
        }

        if to_push.is_empty() {
            debug!("No /sys/remotes/* entries are in push/both mode");
            return post_commit_remote_result(failures);
        }

        // Open a fresh Ship for the push.  This is safe because the
        // data transaction has already committed; the fresh Ship sees
        // the committed view and has its own ControlTable handle on
        // the same underlying Delta table.  `self.control_table` is
        // about to become stale but the guard drops immediately after
        // commit() returns.
        let mut steward = crate::Steward::open_pond(self.pond_path)
            .await
            .map_err(|error| {
                StewardError::Content(format!(
                    "post-commit auto-push failed after local transaction committed: \
                     reopen pond at {:?}: {error}",
                    self.pond_path
                ))
            })?;
        let ship = match steward.as_pond_mut() {
            Some(s) => s,
            None => {
                return Err(StewardError::Content(
                    "post-commit auto-push failed after local transaction committed: \
                     reopened steward is not a pond"
                        .to_string(),
                ));
            }
        };

        for (name, attachment) in to_push {
            match utilities::pond_trace_await!(
                crate::remote_ref_is_acknowledged(ship, &attachment.url, "main"),
                "check push acknowledgement for {}",
                utilities::recording::remote_name = name.as_str()
            ) {
                Ok(true) => {
                    self.trace.remote(&name, "already_acknowledged");
                    info!(
                        "post-commit auto-push: {} skipped; remote already acknowledged the \
                         current content tip",
                        name
                    );
                    continue;
                }
                Ok(false) => {}
                Err(error) => {
                    self.trace.remote(&name, "reconcile");
                    log::error!(
                        "post-commit auto-push: {} cannot validate local publication \
                         acknowledgement; reconciling against the remote: {}",
                        name,
                        error
                    );
                }
            }
            info!("post-commit auto-push: {} -> {}", name, attachment.url);
            // One dispatch (Decision A8).  Boxed for the same reason the
            // limiter bind below is: reading a profile opens a read
            // transaction, and the compiler cannot see that a read
            // transaction runs no post-commit work, so the cycle it infers
            // is not a real one.
            let storage_options =
                match Box::pin(crate::storage_profile::prepare_storage(ship, &attachment)).await {
                    Ok(o) => o,
                    Err(e) => {
                        self.trace.remote(&name, "storage_error");
                        failures.push(format!("{name}: bad storage options: {e}"));
                        continue;
                    }
                };
            // Bind before any network work: a limiter that names a missing
            // node or governs the wrong unit is a misconfiguration, and it
            // should surface without having spent anything first.
            let limit_spec = match attachment.resolved_limits() {
                Ok(v) => v,
                Err(e) => {
                    self.trace.remote(&name, "limits_error");
                    failures.push(format!("{name}: bad limits: {e}"));
                    continue;
                }
            };
            // Boxed to break an async recursion cycle: this runs from
            // `commit()`, and binding a limiter opens a read transaction whose
            // own `commit()` closes the loop.  The recursion is not real --
            // a read transaction runs no post-commit work -- but the future
            // type is infinitely sized without an indirection here.
            let mut limits = match Box::pin(crate::LimiterSet::open(ship, &limit_spec)).await {
                Ok(l) => l,
                Err(e) => {
                    self.trace.remote(&name, "limits_error");
                    failures.push(format!("{name}: could not bind limiters: {e}"));
                    continue;
                }
            };

            // Open inside the budget, not before it: opening a Delta table
            // reads the log, and that is the larger half of a tick's traffic.
            let pushed = utilities::pond_trace_await!(
                crate::open_and_push_to_remote_limited(
                    ship,
                    &attachment.url,
                    storage_options,
                    "main",
                    &mut limits,
                ),
                "push to {}",
                utilities::recording::remote_name = name.as_str()
            );

            // Record usage regardless of outcome: a push that failed partway
            // still spent what it spent, and an unattended retry every commit
            // would otherwise never be charged for its failures.
            if let Err(e) = limits.commit(ship.control_table_mut()).await {
                self.trace.remote(&name, "usage_error");
                failures.push(format!("{name}: failed to record limiter usage: {e}"));
            }

            match pushed {
                Ok(outcome) => {
                    let tip_hex = outcome.tip.to_hex();
                    info!(
                        "post-commit auto-push: {} done (objects_pushed={}, tip={})",
                        name, outcome.objects_pushed, tip_hex
                    );
                    if let Err(e) = crate::write_push_ack(
                        ship.control_table_mut(),
                        &attachment.url,
                        &outcome.state,
                    )
                    .await
                    {
                        self.trace.remote(&name, "ack_error");
                        failures.push(format!(
                            "{name}: pushed but failed to record acknowledgement: {e}"
                        ));
                    } else {
                        self.trace.remote(&name, "acknowledged");
                    }
                }
                Err(e) => {
                    self.trace.remote(&name, "push_error");
                    failures.push(format!("{name}: {e}"));
                }
            }
        }

        post_commit_remote_result(failures)
    }

    /// Discover all `/sys/remotes/*` entries and parse their YAML.
    /// Returns `(name, attachment)` pairs.  Quietly returns an empty
    /// list if `/sys/remotes` does not exist yet.
    async fn discover_sys_remotes(
        &self,
    ) -> Result<(Vec<(String, crate::RemoteAttachment)>, Vec<String>), StewardError> {
        let data_path = crate::get_data_path(self.pond_path);
        let pond_id = self.control_table.pond_metadata().pond_id.to_string();
        let mut data_persistence = tlogfs::OpLogPersistence::open(&data_path, pond_id)
            .await
            .map_err(StewardError::DataInit)?;

        let discovery_metadata = PondTxnMetadata::new(
            data_persistence.last_txn_seq(),
            tlogfs::PondUserMetadata::new(vec![
                "internal".to_string(),
                "post-commit-remote-discovery".to_string(),
            ]),
        );
        let discovery_tx = data_persistence
            .begin_read(&discovery_metadata)
            .await
            .map_err(StewardError::DataInit)?;

        let fs = FS::new(discovery_tx.state()?)
            .await
            .map_err(|e| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))?;
        let root = fs
            .root()
            .await
            .map_err(|e| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))?;

        // If /sys/remotes doesn't exist yet (no `pond remote add` has
        // been run), bail out cleanly.
        match root.resolve_path(crate::SYS_REMOTES_DIR).await {
            Ok(_) => {}
            Err(tinyfs::Error::NotFound(_)) => {
                let _ = discovery_tx
                    .commit()
                    .await
                    .map_err(|e| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))?;
                return Ok((Vec::new(), Vec::new()));
            }
            Err(error) => {
                return Err(StewardError::DataInit(tlogfs::TLogFSError::TinyFS(error)));
            }
        }

        let pattern = format!("{}/*", crate::SYS_REMOTES_DIR);
        let matches = root
            .collect_matches(&pattern)
            .await
            .map_err(|e| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))?;

        let mut out: Vec<(String, crate::RemoteAttachment)> = Vec::new();
        let mut failures = Vec::new();
        for (node_path, _captures) in matches {
            let cfg_path = node_path.path().to_path_buf();
            let name = match cfg_path.file_name().and_then(|n| n.to_str()) {
                Some(n) => n.to_string(),
                None => {
                    failures.push(format!(
                        "{}: attachment path has no UTF-8 file name",
                        cfg_path.display()
                    ));
                    continue;
                }
            };

            let mut reader = match root.async_reader_path(&cfg_path).await {
                Ok(r) => r,
                Err(e) => {
                    self.trace.remote(&name, "open_error");
                    failures.push(format!("{name}: cannot read {}: {e}", cfg_path.display()));
                    continue;
                }
            };
            let mut buf = Vec::new();
            if let Err(e) = tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut buf).await {
                self.trace.remote(&name, "read_error");
                failures.push(format!("{name}: read error on {}: {e}", cfg_path.display()));
                continue;
            }

            match crate::RemoteAttachment::from_yaml_bytes(&buf) {
                Ok(att) => out.push((name, att)),
                Err(e) => {
                    self.trace.remote(&name, "config_error");
                    failures.push(format!(
                        "{name}: invalid YAML in {}: {e}",
                        cfg_path.display()
                    ));
                }
            }
        }

        _ = discovery_tx
            .commit()
            .await
            .map_err(|e| StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))?;

        // Deterministic order so logs are easy to read.
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok((out, failures))
    }
}
