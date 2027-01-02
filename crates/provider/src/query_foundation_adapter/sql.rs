// SPDX-FileCopyrightText: 2027 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Push native SQL time predicates into the same index as direct latest reads.

use super::{EventTimeContract, QueryBounds, external_error, with_index};
use arrow::datatypes::{DataType, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::error::Result;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use query_foundation::provider::scan_chunks;
use std::sync::Arc;
use tinyfs::{FileID, FileVersionInfo, ProviderContext};

pub(crate) struct WindowTable {
    id: FileID,
    context: ProviderContext,
    contract: EventTimeContract,
    ordinary: Arc<dyn TableProvider>,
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

    pub(crate) fn wrap(
        id: FileID,
        context: &ProviderContext,
        contract: EventTimeContract,
        ordinary: Arc<dyn TableProvider>,
    ) -> Arc<dyn TableProvider> {
        if !ordinary
            .schema()
            .field_with_name(contract.column())
            .is_ok_and(|field| {
                matches!(
                    field.data_type(),
                    DataType::Int64 | DataType::Date64 | DataType::Timestamp(_, _)
                )
            })
        {
            return ordinary;
        }
        // A cached provider must not own the cache that contains it.
        let mut context = context.clone();
        context.table_provider_cache = Default::default();
        Arc::new(Self {
            id,
            context,
            contract,
            ordinary,
        })
    }
}

#[async_trait]
impl TableProvider for WindowTable {
    fn schema(&self) -> SchemaRef {
        self.ordinary.schema()
    }

    fn table_type(&self) -> TableType {
        self.ordinary.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.ordinary.supports_filters_pushdown(filters)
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
        let Some(bounds) = QueryBounds::for_field(filters, field) else {
            return self.ordinary.scan(state, projection, filters, limit).await;
        };
        if self
            .context
            .table_series_identity(self.id)
            .await
            .map_err(external_error)?
            .is_none()
        {
            return self.ordinary.scan(state, projection, filters, limit).await;
        }
        let chunks = with_index(&self.context, self.id, Some(&self.contract), |index| {
            index.chunks(&self.context, self.id, Some(&self.contract), bounds)
        })
        .await?;
        let selected = chunks.iter().collect::<Vec<_>>();
        scan_chunks(state, schema, &selected, None, projection, filters, limit).await
    }
}
