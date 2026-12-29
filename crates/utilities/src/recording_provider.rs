// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::recording::{
    active, best_effort, execution_guid, file, file_path, operator_name, provider_instance,
    redact_credentials, scan_filters, scan_limit, scan_projection, table_provider,
};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::{
    catalog::{ScanArgs, ScanResult, Session, TableProvider, view::ViewTable},
    common::{Constraints, DFSchemaRef, Statistics},
    datasource::{MemTable, listing::ListingTable},
    error::Result,
    logical_expr::{
        Expr, LogicalPlan, TableProviderFilterPushDown, TableType,
        dml::{InsertOp, MergeIntoClause},
    },
    physical_plan::ExecutionPlan,
};
use sprintr_prototype::{EntityContext, GlobalEntityRef, Instrument, info, span};
use std::{
    borrow::Cow,
    collections::HashMap,
    fmt, io,
    sync::{Arc, LazyLock, Mutex, Weak},
};

#[derive(Clone)]
struct Published {
    target: GlobalEntityRef,
    role: EntityContext,
}

struct LiveProvider {
    inner: Weak<dyn TableProvider>,
    observed: Weak<ObservedProvider>,
    entity: Published,
}

// Keep weak allocation identities, never raw addresses in the recording.
// A cached inner Arc can outlive an individual catalog registration.
static PROVIDERS: LazyLock<Mutex<HashMap<usize, LiveProvider>>> = LazyLock::new(Default::default);

struct ScanOrigin {
    plan: Weak<dyn ExecutionPlan>,
    provider: Option<Published>,
}
static SCANS: LazyLock<Mutex<HashMap<usize, ScanOrigin>>> = LazyLock::new(Default::default);

pub(super) fn scan_role(plan: &Arc<dyn ExecutionPlan>) -> Option<EntityContext> {
    best_effort(SCANS.lock())?
        .get(&Arc::as_ptr(plan).cast::<()>().addr())
        .and_then(|origin| origin.provider.as_ref())
        .map(|p| p.role.clone())
}

pub(super) fn role(provider: &Arc<dyn TableProvider>) -> Option<EntityContext> {
    provider
        .downcast_ref::<ObservedProvider>()
        .map(|p| p.entity.role.clone())
}

pub(super) fn target(provider: &Arc<dyn TableProvider>) -> Option<&GlobalEntityRef> {
    provider
        .downcast_ref::<ObservedProvider>()
        .map(|p| &p.entity.target)
}

fn observe(inner: Arc<dyn TableProvider>, url: &str) -> io::Result<Arc<dyn TableProvider>> {
    if inner.is::<ObservedProvider>() {
        return Ok(inner);
    }
    let mut live = PROVIDERS
        .lock()
        .map_err(|_| io::Error::other("table provider registry poisoned"))?;
    live.retain(|_, p| p.inner.strong_count() != 0);
    let key = Arc::as_ptr(&inner).cast::<()>().addr();
    let instance = match live.entry(key) {
        std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
        std::collections::hash_map::Entry::Vacant(e) => {
            let kind = if inner.is::<MemTable>() {
                "MemTable"
            } else if inner.is::<ListingTable>() {
                "ListingTable"
            } else if inner.is::<ViewTable>() {
                "ViewTable"
            } else {
                "TableProvider"
            };
            let columns: Vec<_> = inner
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    serde_json::json!({
                        "name": f.name(),
                        "type": f.data_type().to_string(),
                        "nullable": f.is_nullable(),
                    })
                })
                .collect();
            let metadata = serde_json::json!({
                "display.name": format!("{kind}: {url}"),
                "table_type": inner.table_type().to_string(),
                "columns": columns,
            });
            let target = table_provider.publish(execution_guid(), metadata)?;
            let role = provider_instance.context(&target)?;
            e.insert(LiveProvider {
                inner: Arc::downgrade(&inner),
                observed: Weak::new(),
                entity: Published { target, role },
            })
        }
    };
    if let Some(wrapper) = instance.observed.upgrade() {
        return Ok(wrapper);
    }
    let wrapper = Arc::new(ObservedProvider {
        inner,
        entity: instance.entity.clone(),
    });
    instance.observed = Arc::downgrade(&wrapper);
    Ok(wrapper)
}

pub(super) fn resolved(
    inner: Arc<dyn TableProvider>,
    url: &impl fmt::Display,
    inputs: impl Iterator<Item = (String, String)>,
    event_time_lo: Option<i64>,
    version_gt: Option<i64>,
) -> io::Result<Arc<dyn TableProvider>> {
    let raw = url.to_string();
    let url = redact_credentials(&raw);
    let provider = observe(inner, &url)?;
    let _provider = role(&provider)
        .ok_or_else(|| io::Error::other("missing provider recording role"))?
        .enter();
    let url = url.as_ref();
    info!("resolved table provider for {url:s}");
    for (path, id) in inputs {
        info!(
            "provider input {} is {}",
            file_path = path.as_str(),
            file = id.as_str()
        );
    }
    if let Some(lo) = event_time_lo {
        let lo = lo.to_string();
        info!("provider requested with event-time lower bound {lo:s}");
    }
    if let Some(gt) = version_gt {
        let gt = gt.to_string();
        info!("provider requested with versions above {gt:s}");
    }
    Ok(provider)
}

struct ObservedProvider {
    inner: Arc<dyn TableProvider>,
    entity: Published,
}
impl fmt::Debug for ObservedProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}
impl ObservedProvider {
    async fn observe_scan<T>(
        &self,
        args: &ScanArgs<'_>,
        work: impl Future<Output = Result<T>>,
        plan_of: fn(&T) -> &Arc<dyn ExecutionPlan>,
    ) -> Result<T> {
        if !active() {
            return work.await;
        }
        let projection = args.projection().map_or_else(
            || vec!["*".into()],
            |v| v.iter().map(usize::to_string).collect(),
        );
        let filters: Vec<_> = args
            .filters()
            .unwrap_or_default()
            .iter()
            .map(|filter| redact_credentials(&filter.to_string()).into_owned())
            .collect();
        let owner = self.entity.role.in_scope(|| {
            span!(
                attributes = [
                    scan_projection.bind(&projection),
                    scan_filters.bind(&filters)
                ],
                "scan table provider"
            )
        });
        async {
            if let Some(limit) = args.limit() {
                info!("scan requested at most {} rows", scan_limit = limit as u64);
            }
            let result = work.await?;
            let plan = plan_of(&result);
            info!("provider scan returned {}", operator_name = plan.name());
            let Some(mut scans) = best_effort(SCANS.lock()) else {
                return Ok(result);
            };
            scans.retain(|_, p| p.plan.strong_count() != 0);
            let origin = scans
                .entry(Arc::as_ptr(plan).cast::<()>().addr())
                .or_insert_with(|| ScanOrigin {
                    plan: Arc::downgrade(plan),
                    provider: Some(self.entity.clone()),
                });
            // A shared plan returned by different providers has no unique owner.
            if origin
                .provider
                .as_ref()
                .is_some_and(|p| p.target != self.entity.target)
            {
                origin.provider = None;
            }
            Ok(result)
        }
        .instrument(owner)
        .await
    }
}

#[async_trait]
impl TableProvider for ObservedProvider {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }
    fn constraints(&self) -> Option<&Constraints> {
        self.inner.constraints()
    }
    fn get_table_definition(&self) -> Option<&str> {
        self.inner.get_table_definition()
    }
    fn get_logical_plan(&self) -> Option<Cow<'_, LogicalPlan>> {
        let plan = self.inner.get_logical_plan();
        if plan.is_some() && active() {
            self.entity
                .role
                .in_scope(|| info!("provider exposed its logical plan"));
        }
        plan
    }
    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.inner.get_column_default(column)
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }
    fn statistics(&self) -> Option<Statistics> {
        self.inner.statistics()
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let args = ScanArgs::default()
            .with_projection(projection.map(Vec::as_slice))
            .with_filters(Some(filters))
            .with_limit(limit);
        self.observe_scan(
            &args,
            self.inner.scan(state, projection, filters, limit),
            |p| p,
        )
        .await
    }
    async fn scan_with_args<'a>(
        &self,
        state: &dyn Session,
        args: ScanArgs<'a>,
    ) -> Result<ScanResult> {
        self.observe_scan(
            &args,
            self.inner.scan_with_args(state, args.clone()),
            ScanResult::plan,
        )
        .await
    }
    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner.insert_into(state, input, op).await
    }
    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner.delete_from(state, filters).await
    }
    async fn update(
        &self,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner.update(state, assignments, filters).await
    }
    async fn truncate(&self, state: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner.truncate(state).await
    }
    async fn merge_into(
        &self,
        state: &dyn Session,
        source: Arc<dyn ExecutionPlan>,
        schema: DFSchemaRef,
        on: Expr,
        clauses: Vec<MergeIntoClause>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner
            .merge_into(state, source, schema, on, clauses)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;

    fn table() -> Arc<dyn TableProvider> {
        Arc::new(MemTable::try_new(Arc::new(Schema::empty()), vec![vec![]]).unwrap())
    }

    #[test]
    fn provider_identity_and_resolution_keep_noncredential_options() {
        let mut logger = sprintr_prototype::Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            let _provider = resolved(
                table(),
                &"csv:///readings?delimiter=;&token=do-not-record",
                std::iter::empty(),
                None,
                None,
            )
            .unwrap();
        });
        let output = String::from_utf8(logger.into_inner()).unwrap();
        assert!(!output.contains("do-not-record"));
        assert_eq!(output.matches("csv:///readings?delimiter=;").count(), 2);
    }

    #[test]
    fn cached_instance_keeps_its_identity_across_registrations() {
        let mut logger = sprintr_prototype::Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            let inner = table();
            let a = observe(Arc::clone(&inner), "first").unwrap();
            let b = observe(Arc::clone(&inner), "other alias").unwrap();
            assert!(Arc::ptr_eq(&a, &b));
            let id = |p: &Arc<dyn TableProvider>| {
                p.downcast_ref::<ObservedProvider>()
                    .unwrap()
                    .entity
                    .target
                    .clone()
            };
            let first = id(&a);
            drop((a, b));
            assert_eq!(id(&observe(inner, "again").unwrap()), first);
            assert_ne!(id(&observe(table(), "first").unwrap()), first);
        });
    }

    #[test]
    fn scan_provenance_requires_an_exact_plan_and_unambiguous_provider() {
        let empty = || -> Arc<dyn ExecutionPlan> {
            Arc::new(datafusion::physical_plan::empty::EmptyExec::new(Arc::new(
                Schema::empty(),
            )))
        };
        let mut logger = sprintr_prototype::Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            span!("query").in_scope(|| {
                let plan = empty();
                let scan = |provider: Arc<dyn TableProvider>| {
                    let observed = observe(provider, "same URL").unwrap();
                    let _ = futures::executor::block_on(
                        observed
                            .downcast_ref::<ObservedProvider>()
                            .unwrap()
                            .observe_scan(
                                &ScanArgs::default(),
                                async { Ok(Arc::clone(&plan)) },
                                |p| p,
                            ),
                    )
                    .unwrap();
                };
                scan(table());
                assert!(scan_role(&plan).is_some());
                assert!(scan_role(&empty()).is_none());
                scan(table());
                assert!(scan_role(&plan).is_none());
            })
        });
    }
}
