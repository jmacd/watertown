// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use sprintr_prototype::{Instrument, attributes, info, span};
use utilities::recording::{active, best_effort, span_role};

attributes! {
    /// Run that requested the work, even inside another operation
    invocation: entity(sprintr_prototype::schema::span) = "watertown.run";
    /// Operation within the run
    pub(super) step: str = "watertown.run.step";
    /// Result of the command, independent of recording success
    pub(crate) outcome: result = "watertown.run.outcome";
    /// Registered factory implementation
    pub(crate) factory: str = "watertown.run.factory";
    /// Stage of a pond-backed run
    pub(super) phase: str = "watertown.run.phase";
    /// Wall time spent in this stage, in microseconds
    pub(super) elapsed_us: u64 = "watertown.run.elapsed_us";
    /// UUID of the pond on which the transaction started
    pond_id: str = "watertown.pond.id";
    /// UUID of this attempt, independent of the write sequence
    transaction_id: str = "watertown.transaction.id";
    /// Current snapshot for reads or proposed sequence for writes
    sequence: u64 = "watertown.transaction.sequence";
    /// Delta version returned by a changed write
    delta_version: u64 = "watertown.transaction.delta_version";
}

tokio::task_local! {
    // Steward returns a text-only abort error. Retain the cause for the
    // enclosing report without changing the error returned to the CLI.
    static ABORTED: std::cell::OnceCell<anyhow::Result<()>>;
}

pub(super) fn aborted(cause: anyhow::Error) {
    if active() {
        match ABORTED.try_with(|slot| slot.set(Err(cause))) {
            Ok(Ok(())) => {}
            Ok(Err(_)) => utilities::recording::incomplete("duplicate run abort"),
            Err(error) => utilities::recording::incomplete(error),
        }
    }
}

pub(crate) async fn observe(work: impl Future<Output = anyhow::Result<()>>) -> anyhow::Result<()> {
    if !active() {
        return work.await;
    }
    let run = span!("pond run");
    let Some(role) = span_role(&run, &invocation) else {
        return work.await;
    };
    ABORTED
        .scope(std::cell::OnceCell::new(), async {
            let result = work.await;
            ABORTED.with(|slot| {
                let result = slot.get().unwrap_or(&result);
                utilities::pond_trace_event!("run finished: {}", outcome = result);
            });
            result
        })
        .instrument(run.with_binding(role))
        .await
}

pub(super) fn registered_name(name: &str) -> &'static str {
    provider::FactoryRegistry::get_factory(name).map_or("unregistered", |entry| entry.name)
}

pub(super) fn resolved_factory(name: &str) {
    if active() {
        info!("resolved factory {}", factory = registered_name(name));
    }
}

pub(super) fn transaction(tx: &steward::Transaction<'_>) {
    if !active() {
        return;
    }
    let Some(guard) = tx.as_pond() else { return };
    let meta = guard.txn_meta();
    let Some(seq) = best_effort(u64::try_from(meta.txn_seq)) else {
        return;
    };
    let pond = guard.control_table().pond_id_uuid().to_string();
    let id = meta.user.txn_id.to_string();
    if guard.is_read_transaction() {
        info!(
            "read {} on pond {} at snapshot {}",
            transaction_id = id,
            pond_id = pond,
            sequence = seq
        );
    } else {
        info!(
            "write {} on pond {} proposed sequence {}",
            transaction_id = id,
            pond_id = pond,
            sequence = seq
        );
    }
}

pub(crate) fn completed_transaction(version: Option<i64>, read_only: bool) {
    if !active() {
        return;
    }
    match version {
        Some(version) => {
            if let Some(version) = best_effort(u64::try_from(version)) {
                info!("committed Delta version {}", delta_version = version);
            }
        }
        None if read_only => info!("finished read snapshot"),
        None => info!("write completed without changes"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sprintr_prototype::{Argument, Logger, Message, reason};

    #[test]
    fn aborted_run_links_the_original_diagnostic_and_returns_the_steward_error() {
        let mut logger = Logger::new(Vec::new());
        logger.start().unwrap();
        let (failure, result) = logger.with_default(|| {
            let _root = span!("pond").enter();
            let failure = reason!(
                "cannot read {}",
                utilities::recording::file_path = "/config"
            );
            let result = futures::executor::block_on(observe(async {
                aborted(failure.clone().into());
                Err(steward::StewardError::Aborted(failure.to_string()).into())
            }));
            (failure, result)
        });
        assert!(matches!(
            result.unwrap_err().downcast::<steward::StewardError>().unwrap(),
            steward::StewardError::Aborted(message) if message == "cannot read /config"
        ));
        let target = failure.reference().unwrap().to_string();
        let events: Vec<Message> = serde_json::Deserializer::from_slice(&logger.into_inner())
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        let report = events
            .iter()
            .find(|e| e.context.contains_key("watertown.run.outcome.error"))
            .unwrap();
        assert_eq!(report.args, [Argument::String("err".into())]);
        assert_eq!(report.context["watertown.run.outcome.error"].entity, target);
    }
}
