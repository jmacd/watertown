// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::recording::{
    best_effort, execution_guid, node_path, operator_context, operator_name, parent_node,
    partition, plan_node, span_role,
};
use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use datafusion::{
    common::{Statistics, config::ConfigOptions, tree_node::TreeNodeRecursion},
    error::{DataFusionError, Result},
    execution::TaskContext,
    physical_expr_common::sort_expr::OrderingRequirements,
    physical_optimizer::optimizer::PhysicalOptimizerRule,
    physical_plan::{
        ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
        InputDistributionRequirements, PhysicalExpr, PlanProperties, RecordBatchStream,
        ReplaceChildrenOptions, SendableRecordBatchStream, StatisticsArgs,
        execution_plan::InvariantLevel, metrics::MetricsSet,
    },
};
use futures::Stream;
use sprintr_prototype::{Context, GlobalRecordRef, Span, context, info, span};
use std::{
    any::Any,
    collections::HashMap,
    fmt,
    pin::Pin,
    sync::Arc,
    task::{Context as PollContext, Poll},
};

#[derive(Debug)]
pub(super) struct ObservePlan;

impl PhysicalOptimizerRule for ObservePlan {
    fn name(&self) -> &str {
        "watertown_recording"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !crate::recording::active() {
            return Ok(plan);
        }
        Ok(best_effort(observe(Arc::clone(&plan), "0", None, &mut HashMap::new())).unwrap_or(plan))
    }
}

// Keep shared plan nodes shared, including state used by parallel partitions.
fn observe(
    plan: Arc<dyn ExecutionPlan>,
    path: &str,
    parent: Option<GlobalRecordRef>,
    seen: &mut HashMap<*const (), Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let key = Arc::as_ptr(&plan).cast::<()>();
    let prior = seen.get(&key).unwrap_or(&plan);
    if let Some(existing) = (prior.as_ref() as &dyn Any).downcast_ref::<ObservedExec>() {
        if let Some(parent) = parent {
            info!(
                "shared plan node {} at {}, child of {}",
                plan_node = existing.definition,
                node_path = path,
                parent_node = parent
            );
        }
        return Ok(Arc::clone(prior));
    }
    // Optimizers may replace a scan plan. Only an exact surviving Arc carries
    // provider provenance; matching by operator name would misattribute scans.
    let provider = crate::recording_provider::scan_role(&plan);
    let mut capture = Context::current();
    if let Some(role) = &provider {
        capture.insert(role.clone());
    }
    let node = capture.in_scope(|| match parent {
        Some(parent) => context!(
            "{} at {}, child of {}",
            operator_name = plan.name(),
            node_path = path,
            parent_node = parent
        ),
        None => context!(
            "physical plan root: {} at {}",
            operator_name = plan.name(),
            node_path = path
        ),
    });
    let definition = GlobalRecordRef {
        guid: execution_guid(),
        record: node.origin().ok_or_else(|| {
            DataFusionError::Execution("physical plan definition was not accepted".into())
        })?,
    };
    let children = plan
        .children()
        .iter()
        .enumerate()
        .map(|(i, child)| {
            observe(
                Arc::clone(child),
                &format!("{path}.{i}"),
                Some(definition),
                seen,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let plan = if children.is_empty() {
        plan
    } else {
        plan.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )?
    };
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(ObservedExec {
        inner: plan,
        definition,
        provider,
    });
    _ = seen.insert(key, Arc::clone(&wrapped));
    Ok(wrapped)
}

struct ObservedExec {
    inner: Arc<dyn ExecutionPlan>,
    definition: GlobalRecordRef,
    provider: Option<sprintr_prototype::EntityContext>,
}

impl fmt::Debug for ObservedExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl ObservedExec {
    fn wrap(&self, inner: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(Self {
            inner,
            definition: self.definition,
            provider: self.provider.clone(),
        })
    }
}

impl DisplayAs for ObservedExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt_as(t, f)
    }
}

impl ExecutionPlan for ObservedExec {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.inner.as_ref())
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inner.children()
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }
    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.inner.dynamic_expressions_produced()
    }
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.inner.input_distribution_requirements()
    }
    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.inner.required_input_ordering()
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        self.inner.maintains_input_order()
    }
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.inner.benefits_from_input_partitioning()
    }
    fn fetch(&self) -> Option<usize> {
        self.inner.fetch()
    }
    fn check_invariants(&self, level: InvariantLevel) -> Result<()> {
        self.inner.check_invariants(level)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        self.inner.metrics()
    }
    fn statistics_from_inputs(
        &self,
        stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.inner.statistics_from_inputs(stats, args)
    }
    fn child_stats_requests(&self, p: Option<usize>) -> Vec<ChildStats> {
        self.inner.child_stats_requests(p)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        opts: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self.wrap(Arc::clone(&self.inner).replace_children(children, opts)?))
    }
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self.wrap(Arc::clone(&self.inner).reset_state()?))
    }
    fn with_new_state(&self, state: Arc<dyn Any + Send + Sync>) -> Option<Arc<dyn ExecutionPlan>> {
        self.inner.with_new_state(state).map(|p| self.wrap(p))
    }
    fn execute(&self, p: usize, task: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if !crate::recording::active() {
            return self.inner.execute(p, task);
        }
        let mut capture = Context::current();
        if let Some(role) = &self.provider {
            capture.insert(role.clone());
        }
        let owner = capture.in_scope(|| {
            span!(
                "{} [partition {}]",
                operator_name = self.inner.name(),
                partition = p as u64
            )
        });
        let mut active = owner.context().clone();
        let Some(role) = span_role(&owner, &operator_context) else {
            return self.inner.execute(p, task);
        };
        active.insert(role);
        let stream = active.in_scope(|| {
            info!("executing plan node {}", plan_node = self.definition);
            self.inner.execute(p, task)
        })?;
        Ok(Box::pin(PartitionStream {
            schema: stream.schema(),
            active,
            live: Some((stream, owner)),
            plan: Arc::clone(&self.inner),
            number: p,
            failed: false,
        }))
    }
}

struct PartitionStream {
    schema: SchemaRef,
    active: Context,
    live: Option<(SendableRecordBatchStream, Span)>,
    plan: Arc<dyn ExecutionPlan>,
    number: usize,
    failed: bool,
}

fn report_metrics(plan: &dyn ExecutionPlan, number: usize, outcome: &str) {
    use crate::recording::{metric_name, metric_value, stream_outcome};
    use datafusion::physical_plan::metrics::MetricValue;
    let Some(metrics) = plan.metrics() else {
        return;
    };
    let mut totals = std::collections::BTreeMap::<&str, u64>::new();
    for metric in metrics.iter().filter(|m| m.partition() == Some(number)) {
        let value = metric.value();
        let (name, count) = match value {
            MetricValue::OutputRows(_)
            | MetricValue::ElapsedCompute(_)
            | MetricValue::SpillCount(_)
            | MetricValue::SpilledBytes(_) => (value.name(), value.as_usize()),
            MetricValue::Count { name, count }
                if matches!(
                    name.as_ref(),
                    "bytes_scanned" | "row_groups_pruned_dynamic_filter"
                ) =>
            {
                (name.as_ref(), count.value())
            }
            MetricValue::PruningMetrics {
                name,
                pruning_metrics,
            } if name.starts_with("row_groups_pruned_") => {
                (name.as_ref(), pruning_metrics.pruned())
            }
            _ => continue,
        };
        let n = totals.entry(name).or_default();
        let Some(total) = n.checked_add(count as u64) else {
            crate::recording::incomplete("partition metric overflow");
            return;
        };
        *n = total;
    }
    for (name, value) in totals {
        info!(
            "{} = {} ({})",
            metric_name = name,
            metric_value = value,
            stream_outcome = outcome
        );
    }
}

impl PartitionStream {
    fn close(&mut self, exhausted: bool) {
        if let Some((stream, owner)) = self.live.take() {
            self.active.in_scope(|| {
                drop(stream);
                report_metrics(
                    self.plan.as_ref(),
                    self.number,
                    if self.failed {
                        "failed"
                    } else if exhausted {
                        "complete"
                    } else {
                        "partial"
                    },
                );
            });
            owner.end();
        }
    }
}
impl Drop for PartitionStream {
    fn drop(&mut self) {
        self.close(false);
    }
}
impl RecordBatchStream for PartitionStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
impl Stream for PartitionStream {
    type Item = Result<RecordBatch>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut PollContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some((stream, _)) = &mut this.live else {
            return Poll::Ready(None);
        };
        let result = this.active.in_scope(|| stream.as_mut().poll_next(cx));
        match result {
            Poll::Ready(None) => this.close(true),
            Poll::Ready(Some(Err(_))) => this.failed = true,
            _ => {}
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use std::{
        num::NonZeroU64,
        sync::atomic::{AtomicBool, Ordering},
        task::Waker,
    };

    #[test]
    fn partition_context_is_scoped_to_poll_and_cleanup() {
        struct Probe {
            owner: NonZeroU64,
            dropped: Arc<AtomicBool>,
        }
        impl Probe {
            fn check(&self) {
                let context = Context::current();
                assert_eq!(context.span().unwrap().span_id(), self.owner);
                assert!(context.get(&operator_context).unwrap().is_some());
            }
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                self.check();
                self.dropped.store(true, Ordering::Relaxed);
            }
        }
        let mut logger = sprintr_prototype::Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            span!("consumer").in_scope(|| {
                let consumer = Context::current().span().unwrap().span_id();
                for cancel in [true, false] {
                    let owner = span!("operator");
                    let mut active = owner.context().clone();
                    active.insert(span_role(&owner, &operator_context).unwrap());
                    let dropped = Arc::new(AtomicBool::new(false));
                    let probe = Probe {
                        owner: owner.span_id().unwrap(),
                        dropped: Arc::clone(&dropped),
                    };
                    let inner = futures::stream::poll_fn(move |_| {
                        probe.check();
                        if cancel {
                            Poll::Pending
                        } else {
                            Poll::Ready(None)
                        }
                    });
                    let schema = Arc::new(Schema::empty());
                    let inner = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), inner));
                    let mut stream = PartitionStream {
                        plan: Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                            Arc::clone(&schema),
                        )),
                        number: 0,
                        failed: false,
                        schema,
                        active,
                        live: Some((inner, owner)),
                    };
                    let poll = Pin::new(&mut stream)
                        .poll_next(&mut PollContext::from_waker(Waker::noop()));
                    assert_eq!(poll.is_pending(), cancel);
                    assert_eq!(dropped.load(Ordering::Relaxed), !cancel);
                    drop(stream);
                    assert!(dropped.load(Ordering::Relaxed));
                    assert_eq!(Context::current().span().unwrap().span_id(), consumer);
                    assert!(Context::current().get(&operator_context).unwrap().is_none());
                }
            })
        });
    }
}
