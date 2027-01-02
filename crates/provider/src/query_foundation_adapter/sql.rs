// SPDX-FileCopyrightText: 2027 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Push native SQL time predicates into the same index as direct latest reads.

use super::{EventTimeContract, QueryBounds, external_error, pages::PAGE_SIZE, with_index};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use query_foundation::provider::scan_chunks;
use std::sync::Arc;
use tinyfs::{FileID, FileVersionInfo, ProviderContext};

pub(crate) struct WindowTable {
    id: FileID,
    context: ProviderContext,
    contract: EventTimeContract,
    schema: SchemaRef,
    ordinary: Option<Arc<dyn TableProvider>>,
}

impl std::fmt::Debug for WindowTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WindowTable")
            .field("id", &self.id)
            .field("contract", &self.contract)
            .finish_non_exhaustive()
    }
}

impl WindowTable {
    pub(crate) fn common_axis(versions: &[FileVersionInfo]) -> Option<EventTimeContract> {
        let column = versions.first()?.attributes()?.timestamp_column()?;
        versions
            .iter()
            .all(|v| {
                v.size > 0
                    && v.attributes()
                        .and_then(tinyfs::LogicalAttributes::timestamp_column)
                        == Some(column)
                    && v.extended_metadata
                        .as_ref()
                        .is_some_and(|m| m.logical_leaf_hash.is_some())
            })
            .then(|| EventTimeContract::new(column))
    }

    pub(crate) async fn reopen(
        id: FileID,
        context: &ProviderContext,
    ) -> tinyfs::Result<Option<Arc<dyn TableProvider>>> {
        let Some((column, schema)) =
            crate::version_cache::saved_sql_schema(context, id, PAGE_SIZE).await?
        else {
            return Ok(None);
        };
        Ok(Some(Self::provider(
            id,
            context,
            EventTimeContract::new(column),
            schema,
            None,
        )))
    }

    pub(crate) fn wrap(
        id: FileID,
        context: &ProviderContext,
        contract: EventTimeContract,
        ordinary: Arc<dyn TableProvider>,
    ) -> Arc<dyn TableProvider> {
        if !ordinary
            .schema()
            .field_with_name(contract.column())
            .is_ok_and(|field| EventTimeContract::supports(field.data_type()))
        {
            return ordinary;
        }
        Self::provider(id, context, contract, ordinary.schema(), Some(ordinary))
    }

    fn provider(
        id: FileID,
        context: &ProviderContext,
        contract: EventTimeContract,
        schema: SchemaRef,
        ordinary: Option<Arc<dyn TableProvider>>,
    ) -> Arc<dyn TableProvider> {
        // A cached provider must not own the cache that contains it.
        let mut context = context.clone();
        context.table_provider_cache = Default::default();
        Arc::new(Self {
            id,
            context,
            contract,
            schema,
            ordinary,
        })
    }

    async fn unpruned(&self) -> Result<Arc<dyn TableProvider>> {
        if let Some(table) = &self.ordinary {
            return Ok(table.clone());
        }
        let live = crate::version_cache::LiveVersions::load(&self.context, self.id)
            .await
            .map_err(external_error)?;
        let table =
            crate::table_creation::membership_provider(self.id, &self.context, live.as_slice())
                .await
                .map_err(external_error)?;
        if table.schema() != self.schema {
            return Err(DataFusionError::Execution(format!(
                "live SQL schema disagrees with the index for {}",
                self.id
            )));
        }
        Ok(table)
    }
}

#[async_trait]
impl TableProvider for WindowTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self.schema();
        let field = schema.field_with_name(self.contract.column())?;
        if let Some(bounds) = QueryBounds::for_field(filters, field)
            && (self.ordinary.is_none()
                || self
                    .context
                    .table_series_identity(self.id)
                    .await
                    .map_err(external_error)?
                    .is_some())
        {
            let chunks = with_index(
                &self.context,
                self.id,
                Some(&self.contract),
                Some(&schema),
                |index| {
                    // A merged SQL field may use different units than a physical
                    // column. Only compare endpoints in exactly the same type.
                    let compatible = index.schemas.iter().all(|schema| {
                        schema
                            .field_with_name(field.name())
                            .is_ok_and(|f| f.data_type() == field.data_type())
                    });
                    let bounds = if compatible {
                        bounds
                    } else {
                        QueryBounds::default()
                    };
                    index.chunks(&self.context, self.id, Some(&self.contract), bounds)
                },
            )
            .await?;
            let selected = chunks.iter().collect::<Vec<_>>();
            return scan_chunks(state, schema, &selected, None, projection, filters, limit).await;
        }
        self.unpruned()
            .await?
            .scan(state, projection, filters, limit)
            .await
    }
}
