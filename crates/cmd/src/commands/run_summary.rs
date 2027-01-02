// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! One `pond run` supplies the CLI summary, independent phase timings and
//! optional recording. The one-shot CLI resolves at most one factory.

use std::sync::OnceLock;
use std::time::Instant;

pub(super) mod recording;

pub(super) use recording::observe;

static FACTORY: OnceLock<String> = OnceLock::new();

/// The summary and recording manifest use the first resolved factory.
pub fn record_factory(name: &str) {
    _ = FACTORY.get_or_init(|| name.to_owned());
    recording::resolved_factory(name);
}

#[must_use]
pub fn factory_name() -> Option<&'static str> {
    FACTORY.get().map(String::as_str)
}

/// Scope a future to one operation, including cleanup if the caller cancels it.
pub(super) trait RunWork: Future + Sized {
    async fn in_span(self, name: &'static str) -> Self::Output {
        utilities::pond_trace_await!(self, "{}", recording::step = name)
    }

    async fn in_factory(
        self,
        name: &str,
        begin: Option<sprintr_prototype::GlobalRecordRef>,
    ) -> Self::Output {
        utilities::recording::trace_work(self, &utilities::recording::operation, || {
            let name = recording::registered_name(name);
            match begin {
                Some(start) => {
                    sprintr_prototype::span!("execute factory {}", recording::factory = name;
                    utilities::recording::transaction = start)
                }
                None => sprintr_prototype::span!("execute factory {}", recording::factory = name),
            }
        })
        .await
    }
}

impl<F: Future> RunWork for F {}

/// Non-overlapping wall times for one pond run. Unreached phases are omitted.
pub(super) struct RunPhases {
    phase: &'static str,
    since: Instant,
    fields: String,
}

impl RunPhases {
    pub(super) fn new() -> Self {
        Self {
            phase: "open",
            since: Instant::now(),
            fields: String::new(),
        }
    }

    pub(super) async fn abort(
        &mut self,
        tx: steward::Transaction<'_>,
        error: anyhow::Error,
    ) -> anyhow::Error {
        utilities::pond_trace_event!("aborting after {} failed", recording::phase = self.phase);
        self.enter("abort");
        let status = tx.abort(&error).in_span("abort transaction").await;
        recording::aborted(error);
        status.into()
    }

    pub(super) fn local_complete(&mut self) {
        self.enter("post_commit");
        utilities::pond_trace_event!("local write complete; starting post-commit work");
    }

    pub(super) fn enter(&mut self, next: &'static str) {
        self.finish_phase();
        self.phase = next;
    }

    fn finish_phase(&mut self) {
        use std::fmt::Write;
        let now = Instant::now();
        let elapsed = now - self.since;
        self.since = now;
        if log::log_enabled!(target: "pond::run_phases", log::Level::Debug) {
            write!(self.fields, " {}_ms={}", self.phase, elapsed.as_millis())
                .expect("writing to a String cannot fail");
        }
        utilities::pond_trace_event!(
            "{} took {} microseconds",
            recording::phase = self.phase,
            recording::elapsed_us = elapsed.as_micros() as u64
        );
    }

    pub(super) fn report(mut self, path: &str, ok: bool) {
        self.finish_phase();
        if !ok && self.phase != "abort" {
            utilities::pond_trace_event!("run failed during {}", recording::phase = self.phase);
        }
        log::debug!(target: "pond::run_phases", "Run phases path={path} outcome={}{}",
            if ok { "ok" } else { "err" }, self.fields);
    }
}
