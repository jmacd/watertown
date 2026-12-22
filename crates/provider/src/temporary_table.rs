// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use datafusion::catalog::TableProvider;
use datafusion::common::{Result, TableReference};
use datafusion::prelude::SessionContext;
use std::fmt::Display;
use std::sync::Arc;

/// A temporary bare table name in the caller's catalog. Finish it before
/// publishing a successful result; an early return or cancellation also
/// removes the binding.
#[must_use]
pub struct TemporaryTable<'a> {
    ctx: &'a SessionContext,
    table: TableReference,
    active: bool,
}

impl<'a> TemporaryTable<'a> {
    pub fn register(
        ctx: &'a SessionContext,
        name: &str,
        provider: Arc<dyn TableProvider>,
    ) -> Result<Self> {
        let table = TableReference::bare(name);
        #[cfg(feature = "sprintr")]
        let role = utilities::recording::provider_role(&provider);
        _ = ctx.register_table(table.clone(), provider)?;
        #[cfg(feature = "sprintr")]
        if utilities::recording::active()
            && let Some(role) = role
        {
            role.in_scope(|| {
                utilities::sprintr::info!(
                    "registered table {}",
                    utilities::recording::table_alias = utilities::recording::detail(name)
                )
            });
        }
        Ok(Self {
            ctx,
            table,
            active: true,
        })
    }

    #[must_use]
    pub fn name(&self) -> &str {
        self.table.table()
    }

    pub fn finish(mut self) -> Result<()> {
        self.active = false;
        remove(self.ctx, &self.table)
    }

    /// Preserve the original query error, including when removal fails too.
    pub fn finish_with<T, E: Display>(
        self,
        query: std::result::Result<T, E>,
        error: impl FnOnce(String) -> E,
    ) -> std::result::Result<T, E> {
        match (query, self.finish()) {
            (query, Ok(())) => query,
            (Ok(_), Err(cleanup)) => Err(error(cleanup.to_string())),
            (Err(query), Err(cleanup)) => Err(error(format!("{query}; additionally: {cleanup}"))),
        }
    }
}

impl Drop for TemporaryTable<'_> {
    fn drop(&mut self) {
        if self.active {
            // Drop cannot return an error. remove logs it with the table name.
            let _ = remove(self.ctx, &self.table);
        }
    }
}

#[allow(
    clippy::disallowed_methods,
    reason = "single owner of temporary catalog removal"
)]
fn remove(ctx: &SessionContext, table: &TableReference) -> Result<()> {
    ctx.deregister_table(table.clone())
        .map(drop)
        .map_err(|error| error.context(format!("failed to deregister temporary table '{table}'")))
        .inspect_err(|error| log::error!("{error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;
    use datafusion::datasource::empty::EmptyTable;

    #[tokio::test]
    async fn a_failed_query_releases_the_name() {
        let ctx = utilities::query_session::pond_session().unwrap();
        let source = Arc::new(EmptyTable::new(Arc::new(Schema::empty())));
        let failed = async {
            let _guard = TemporaryTable::register(&ctx, "source", source.clone())?;
            assert!(TemporaryTable::register(&ctx, "source", source.clone()).is_err());
            ctx.sql("SELECT * FROM missing").await
        }
        .await;
        assert!(failed.is_err());
        assert!(!ctx.table_exist("source").unwrap());
        let guard = TemporaryTable::register(&ctx, "source", source).unwrap();
        _ = ctx
            .sql("DROP TABLE source")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        guard
            .finish()
            .expect("an already removed binding is harmless");
    }

    #[tokio::test]
    async fn a_missing_schema_surfaces_cleanup_alongside_the_query_error() {
        let ctx = utilities::query_session::pond_session().unwrap();
        let source = Arc::new(EmptyTable::new(Arc::new(Schema::empty())));
        let first = TemporaryTable::register(&ctx, "first", source.clone()).unwrap();
        let second = TemporaryTable::register(&ctx, "second", source).unwrap();
        let failed_query = ctx
            .sql("SELECT missing_column FROM second")
            .await
            .map(drop)
            .map_err(|e| e.to_string());
        _ = ctx
            .catalog("datafusion")
            .unwrap()
            .deregister_schema("public", true)
            .unwrap();
        let error = first.finish_with(Ok(()), |message| message).unwrap_err();
        assert!(
            error.contains("failed to deregister temporary table 'first'"),
            "{error}"
        );
        let error = second
            .finish_with(failed_query, |message| message)
            .unwrap_err();
        assert!(
            error.contains("missing_column")
                && error.contains("failed to deregister temporary table 'second'"),
            "{error}"
        );
    }
}
