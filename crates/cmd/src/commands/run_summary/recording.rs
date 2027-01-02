// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::common::failure::{ABORTED, diagnostic};
use sprintr_prototype::{Instrument, attributes, info, span};
pub(crate) use utilities::recording::run_factory as factory;
use utilities::recording::{active, span_role};

attributes! {
    /// Run that requested the work, even inside another operation
    invocation: entity(sprintr_prototype::schema::span) = "watertown.run";
    /// Operation within the run
    pub(super) step: str = "watertown.run.step";
    /// Result of the command, independent of recording success
    outcome: result = "watertown.run.outcome";
    /// Stage of a pond-backed run
    pub(super) phase: str = "watertown.run.phase";
    /// Wall time spent in this stage, in microseconds
    pub(super) elapsed_us: u64 = "watertown.run.elapsed_us";
}

pub(super) fn aborted(cause: anyhow::Error) {
    if active() {
        match ABORTED.try_with(|slot| slot.replace(Some(Err(cause)))) {
            Ok(None) => {}
            Ok(Some(_)) => utilities::recording::incomplete("duplicate run abort"),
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
    let observed = async {
        let result = work.await;
        ABORTED.with(|slot| {
            let original = slot.borrow();
            let report = original.as_ref().unwrap_or(&result);
            let diagnostic = diagnostic(report);
            let report = diagnostic.as_ref().unwrap_or(report);
            utilities::pond_trace_event!("run finished: {}", outcome = report);
        });
        result
    }
    .instrument(run.with_binding(role));
    let scoped = if ABORTED.try_with(|_| ()).is_ok() {
        futures::future::Either::Left(observed)
    } else {
        futures::future::Either::Right(ABORTED.scope(Default::default(), observed))
    };
    scoped.await
}

pub(super) fn registered_name(name: &str) -> &'static str {
    provider::FactoryRegistry::get_factory(name).map_or("unregistered", |entry| entry.name)
}

pub(super) fn resolved_factory(name: &str) {
    if active() {
        info!("resolved factory {}", factory = registered_name(name));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::run_summary::RunWork;
    use sprintr_prototype::{
        Argument, GlobalRecordRef, Logger, Message, Renderer, context, reason,
    };

    #[test]
    fn explicit_factory_links_the_pond_attempt_only_on_its_span_start() -> anyhow::Result<()> {
        let mut logger = Logger::new(Vec::new());
        logger.start()?;
        let begin = logger.with_default(|| {
            let root = span!("pond");
            root.in_scope(|| {
                let begin = GlobalRecordRef {
                    guid: utilities::recording::execution_guid(),
                    record: context!("begin").origin().unwrap(),
                };
                for attempt in [Some(begin), None] {
                    futures::executor::block_on(
                        async { info!("inside factory") }.in_factory("logfile-ingest", attempt),
                    );
                }
                begin
            })
        });
        let mut reader = Renderer::default();
        let mut calls = Vec::new();
        let mut members = Vec::new();
        for event in
            serde_json::Deserializer::from_slice(&logger.into_inner()).into_iter::<Message>()
        {
            let event = event?;
            _ = reader.render(&event)?;
            let statement = reader.statement(event.attrs["log.statement"]).unwrap();
            let link = statement
                .refs
                .iter()
                .find_map(|r| r.get("watertown.transaction"));
            if statement
                .refs
                .iter()
                .any(|r| r.contains_key("watertown.run.factory"))
            {
                calls.push((
                    event.address()?.unwrap(),
                    link.map(|b| event.args[b.argument].clone()),
                ));
            } else if statement.msg == "inside factory" {
                assert!(link.is_none() && !event.context.contains_key("watertown.transaction"));
                members.push(event.span_links()?.unwrap().current.address);
            }
        }
        assert_eq!(calls.len(), 2);
        assert_eq!(members, [calls[0].0, calls[1].0]);
        assert_eq!(
            calls[0].1,
            Some(Argument::Reference {
                target: begin.to_string()
            })
        );
        assert_eq!(calls[1].1, None);
        Ok(())
    }

    #[test]
    fn aborted_run_links_the_original_diagnostic_and_returns_the_steward_error() {
        let mut logger = Logger::new(Vec::new());
        logger.start().unwrap();
        let (failure, result) = logger.with_default(|| {
            let failure = reason!(
                "cannot read {}",
                utilities::recording::file_path = "/config"
            );
            let result = crate::common::failure::command(span!("pond"), || {
                futures::executor::block_on(observe(async {
                    aborted(failure.clone().into());
                    Err(steward::StewardError::Aborted(failure.to_string()).into())
                }))
            });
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
        assert_eq!(
            events.last().unwrap().context["span.outcome.error"].entity,
            target
        );
    }
}
