// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::{AggregationType, TemporalReduceConfig};
use datafusion::common::Column;
use datafusion::functions::core::expr_fn::{coalesce, nullif};
use datafusion::logical_expr::{cast, col, lit};
use std::collections::HashMap;
use std::time::Duration;
use tinyfs::Result as TinyFSResult;

/// Convert Duration to SQL interval string compatible with DuckDB
#[cfg(test)]
fn duration_to_sql_interval(duration: Duration) -> String {
    let total_seconds = duration.as_secs();

    // Convert to appropriate SQL interval
    if total_seconds.is_multiple_of(86400) {
        // Days
        format!("INTERVAL {} DAY", total_seconds / 86400)
    } else if total_seconds.is_multiple_of(3600) {
        // Hours
        format!("INTERVAL {} HOUR", total_seconds / 3600)
    } else if total_seconds.is_multiple_of(60) {
        // Minutes
        format!("INTERVAL {} MINUTE", total_seconds / 60)
    } else {
        // Seconds
        format!("INTERVAL {} SECOND", total_seconds)
    }
}

/// Decomposable partial-aggregate kinds stored in the inner CTE.
///
/// Every supported output aggregation is reconstructed from one or more of
/// these associative partials so that the same machinery can later merge
/// partials across input versions and across cascaded resolutions. `Avg` is
/// never stored directly; it is lowered to `Sum` and `Count` and reconstructed
/// as `Sum / Count` in the final SELECT.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum PartialKind {
    Sum,
    Count,
    Min,
    Max,
    CountStar,
}

impl PartialKind {
    fn tag(self) -> &'static str {
        match self {
            PartialKind::Sum => "sum",
            PartialKind::Count => "count",
            PartialKind::Min => "min",
            PartialKind::Max => "max",
            PartialKind::CountStar => "cstar",
        }
    }

    /// SQL expression computing this partial over raw source rows, grouped into
    /// a time bucket. Aliased to the partial's internal column name.
    #[cfg(test)]
    fn raw_expr(self, column: &str, alias: &str) -> String {
        match self {
            PartialKind::Sum => format!("SUM(\"{column}\") AS \"{alias}\""),
            PartialKind::Count => format!("COUNT(\"{column}\") AS \"{alias}\""),
            PartialKind::Min => format!("MIN(\"{column}\") AS \"{alias}\""),
            PartialKind::Max => format!("MAX(\"{column}\") AS \"{alias}\""),
            PartialKind::CountStar => format!("COUNT(*) AS \"{alias}\""),
        }
    }

    /// Like [`raw_expr`], but emits a typed placeholder when the source column
    /// is absent from this input version. An oteljson source builds a per-file
    /// wide schema from the metric names present in that file, so a metric that
    /// appears or is renamed over history is missing from older versions. The
    /// single-pass query never sees this because it reads the unioned glob where
    /// the absent column reads as NULL, but a per-version partial query plans
    /// against one version's schema and would fail on `SUM("missing")`. The
    /// placeholder keeps the partial output schema identical across versions,
    /// which the cross-version merge listing table requires, and contributes
    /// nothing on merge: NULL sums/mins/maxes are ignored and a zero count adds
    /// nothing.
    #[cfg(test)]
    fn raw_expr_or_absent(self, column: &str, alias: &str, present: bool) -> String {
        if present || matches!(self, PartialKind::CountStar) {
            return self.raw_expr(column, alias);
        }
        match self {
            PartialKind::Sum | PartialKind::Min | PartialKind::Max => {
                format!("CAST(NULL AS DOUBLE) AS \"{alias}\"")
            }
            PartialKind::Count => format!("CAST(0 AS BIGINT) AS \"{alias}\""),
            PartialKind::CountStar => format!("COUNT(*) AS \"{alias}\""),
        }
    }

    /// SQL expression merging an already-computed partial across partitions
    /// (input versions, cascaded levels), grouped by `time_bucket`. The merge
    /// is associative: sums and counts add, mins/maxes extend. The result keeps
    /// the same alias so the reconstruction SELECT is identical whether it runs
    /// over raw-grouped or merged partials.
    #[cfg(test)]
    fn merge_expr(self, alias: &str) -> String {
        match self {
            // SUM is nullable in DataFusion; COUNT is not. Single-pass COUNT
            // columns are non-nullable, so restore that with COALESCE here to
            // keep the merged output schema identical (counts can never be
            // NULL: a bucket only exists because it had rows).
            PartialKind::Count | PartialKind::CountStar => {
                format!("COALESCE(SUM(\"{alias}\"), 0) AS \"{alias}\"")
            }
            PartialKind::Sum => format!("SUM(\"{alias}\") AS \"{alias}\""),
            PartialKind::Min => format!("MIN(\"{alias}\") AS \"{alias}\""),
            PartialKind::Max => format!("MAX(\"{alias}\") AS \"{alias}\""),
        }
    }
}

/// A single decomposable partial column in the bucketed partials table.
pub(super) struct PartialDef {
    kind: PartialKind,
    /// Source column name, or `"*"` for `COUNT(*)`.
    pub(super) column: String,
    /// Internal partial column alias, e.g. `__p_sum_0`.
    alias: String,
}

/// The decomposed form of a temporal aggregation: the set of decomposable
/// partial columns plus the output-column reconstructions that reference them.
///
/// The same pieces drive three SQL forms:
/// - the single-pass query ([`AggSqlPieces::full_sql`]) used when no rollup
///   cache is available (identical to a direct `AVG/MIN/MAX/...` GROUP BY);
/// - the per-version partial query ([`AggSqlPieces::partial_sql`]) whose output
///   is cached once per immutable input version;
/// - the cross-version merge query ([`AggSqlPieces::merge_sql`]) that combines
///   cached partials back into the final output.
pub(super) struct AggSqlPieces {
    group_by: Vec<String>,
    pub(super) partials: Vec<PartialDef>,
    pub(super) reconstructions: Vec<Reconstruction>,
}

pub(super) enum Reconstruction {
    Direct {
        partial: String,
        output: String,
    },
    Average {
        sum: String,
        count: String,
        output: String,
    },
}

impl Reconstruction {
    #[cfg(test)]
    pub(super) fn sql_expr(&self) -> String {
        match self {
            Self::Direct { partial, output } => format!("\"{partial}\" AS \"{output}\""),
            Self::Average { sum, count, output } => {
                format!("CAST(\"{sum}\" AS DOUBLE) / NULLIF(\"{count}\", 0) AS \"{output}\"")
            }
        }
    }
}

impl AggSqlPieces {
    /// Build the decomposed pieces from the (schema-filled) config.
    pub(super) fn build(config: &TemporalReduceConfig) -> TinyFSResult<Self> {
        config.validate_group_by()?;
        let mut aliases: HashMap<(PartialKind, String), String> = HashMap::new();
        let mut partials: Vec<PartialDef> = Vec::new();
        let mut reconstructions = Vec::new();
        let mut used_aliases = std::collections::HashSet::new();
        let mut output_names = std::collections::HashSet::from([config.time_column.clone()]);
        output_names.extend(config.group_by.iter().cloned());

        // Register a partial for (kind, column), deduplicating so e.g. Avg and
        // Sum on the same column share a single SUM partial. Returns its alias.
        fn register(
            kind: PartialKind,
            column: &str,
            aliases: &mut HashMap<(PartialKind, String), String>,
            partials: &mut Vec<PartialDef>,
        ) -> String {
            let key = (kind, column.to_string());
            if let Some(existing) = aliases.get(&key) {
                return existing.clone();
            }
            let alias = format!("__p_{}_{}", kind.tag(), partials.len());
            partials.push(PartialDef {
                kind,
                column: column.to_string(),
                alias: alias.clone(),
            });
            _ = aliases.insert(key, alias.clone());
            alias
        }

        fn output_name(
            default: String,
            configured: Option<&HashMap<String, String>>,
            used_aliases: &mut std::collections::HashSet<String>,
            output_names: &mut std::collections::HashSet<String>,
        ) -> TinyFSResult<String> {
            let output = configured
                .and_then(|aliases| aliases.get(&default))
                .cloned()
                .unwrap_or_else(|| default.clone());
            if output.is_empty() {
                return Err(tinyfs::Error::Other(format!(
                    "temporal-reduce output alias for '{default}' must not be empty"
                )));
            }
            if !output_names.insert(output.clone()) {
                return Err(tinyfs::Error::Other(format!(
                    "duplicate temporal-reduce output column '{output}'"
                )));
            }
            _ = used_aliases.insert(default);
            Ok(output)
        }

        for agg in &config.aggregations {
            let columns = agg.columns.as_ref().ok_or_else(|| {
                // This should never happen since
                // TemporalReduceSqlFile.generate_sql_with_discovered_schema()
                // fills in None columns before building the pieces.
                tinyfs::Error::Other(
                    "Internal error: AggSqlPieces::build called with None columns".to_string(),
                )
            })?;

            for column in columns {
                if column == "*" && matches!(agg.agg_type, AggregationType::Count) {
                    // Special case: count(*) becomes "timestamp.count".
                    let out_alias = output_name(
                        "timestamp.count".to_owned(),
                        config.output_aliases.as_ref(),
                        &mut used_aliases,
                        &mut output_names,
                    )?;
                    let p = register(PartialKind::CountStar, "*", &mut aliases, &mut partials);
                    reconstructions.push(Reconstruction::Direct {
                        partial: p,
                        output: out_alias,
                    });
                    continue;
                }

                // Generate alias in format: scope.parameter.unit.agg
                let out_alias = output_name(
                    format!("{}.{}", column, agg.agg_type.to_sql().to_lowercase()),
                    config.output_aliases.as_ref(),
                    &mut used_aliases,
                    &mut output_names,
                )?;
                match agg.agg_type {
                    AggregationType::Avg => {
                        // Avg is not associative; store Sum and Count partials
                        // and reconstruct Avg = Sum / Count. NULLIF guards the
                        // empty bucket so the result is NULL, matching AVG.
                        let sum = register(PartialKind::Sum, column, &mut aliases, &mut partials);
                        let count =
                            register(PartialKind::Count, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Average {
                            sum: sum.clone(),
                            count: count.clone(),
                            output: out_alias.clone(),
                        });
                    }
                    AggregationType::Sum => {
                        let p = register(PartialKind::Sum, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Direct {
                            partial: p.clone(),
                            output: out_alias.clone(),
                        });
                    }
                    AggregationType::Count => {
                        let p = register(PartialKind::Count, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Direct {
                            partial: p.clone(),
                            output: out_alias.clone(),
                        });
                    }
                    AggregationType::Min => {
                        let p = register(PartialKind::Min, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Direct {
                            partial: p.clone(),
                            output: out_alias.clone(),
                        });
                    }
                    AggregationType::Max => {
                        let p = register(PartialKind::Max, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Direct {
                            partial: p.clone(),
                            output: out_alias.clone(),
                        });
                    }
                }
            }
        }

        if let Some(configured) = &config.output_aliases
            && let Some(unknown) = configured.keys().find(|name| !used_aliases.contains(*name))
        {
            return Err(tinyfs::Error::Other(format!(
                "temporal-reduce output alias references unknown aggregate '{unknown}'"
            )));
        }

        Ok(Self {
            group_by: config.group_by.clone(),
            partials,
            reconstructions,
        })
    }

    /// Partial expressions computed over raw source rows (one row per bucket).
    #[cfg(test)]
    fn raw_partial_exprs(&self) -> Vec<String> {
        self.partials
            .iter()
            .map(|p| p.kind.raw_expr(&p.column, &p.alias))
            .collect()
    }

    /// Partial expressions for one input version, substituting typed
    /// placeholders for source columns absent from that version's schema.
    #[cfg(test)]
    fn raw_partial_exprs_for(&self, available: &std::collections::HashSet<String>) -> Vec<String> {
        self.partials
            .iter()
            .map(|p| {
                let present = p.column == "*" || available.contains(&p.column);
                p.kind.raw_expr_or_absent(&p.column, &p.alias, present)
            })
            .collect()
    }

    /// Partial expressions merging cached partials across partitions.
    #[cfg(test)]
    fn merge_partial_exprs(&self) -> Vec<String> {
        self.partials
            .iter()
            .map(|p| p.kind.merge_expr(&p.alias))
            .collect()
    }
}

/// Time-bucketing `date_bin` expression for an interval, binning from epoch.
///
/// DATE_TRUNC only supports single calendar units and discards the multiplier,
/// so DATE_TRUNC('hour', ts) is the same whether the config says 1h or 4h.
/// date_bin() properly handles multi-unit intervals like INTERVAL '4 HOUR'.
#[cfg(test)]
fn date_bin_expr(interval: &str, ts: &str) -> String {
    format!("date_bin({interval}, {ts}, TIMESTAMP '1970-01-01T00:00:00')")
}

/// Generate the single-pass SQL query for temporal aggregation.
///
/// The query groups the source into time buckets, computes the decomposable
/// partials (`Sum`, `Count`, `Min`, `Max`, `COUNT(*)`), and reconstructs the
/// requested output columns, including `Avg = Sum / Count`. Output column
/// names, ordering, and values are identical to a direct `AVG/MIN/MAX/...`
/// GROUP BY. This form is used when no partial-aggregate cache is available.
#[cfg(test)]
pub(super) async fn generate_temporal_sql(
    config: &TemporalReduceConfig,
    interval: Duration,
    _source_path: &str,
    _context: &crate::FactoryContext,
    pattern_name: &str,
) -> TinyFSResult<String> {
    let pieces = AggSqlPieces::build(config)?;
    Ok(pieces.full_sql(interval, &config.time_column, pattern_name))
}

impl AggSqlPieces {
    pub(super) fn timestamp_recipe(
        &self,
        interval: Duration,
        ts: &str,
    ) -> datafusion::error::Result<query_foundation::plans::reduce::TimestampWindowReduce> {
        use query_foundation::plans::reduce::TimestampPartialAggregate;

        let aggregates = self
            .partials
            .iter()
            .map(|partial| match partial.kind {
                PartialKind::Sum => TimestampPartialAggregate::Sum {
                    value: partial.column.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::Count => TimestampPartialAggregate::Count {
                    value: partial.column.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::Min => TimestampPartialAggregate::Min {
                    value: partial.column.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::Max => TimestampPartialAggregate::Max {
                    value: partial.column.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::CountStar => TimestampPartialAggregate::CountStar {
                    output: partial.alias.clone(),
                },
            })
            .collect();
        query_foundation::plans::reduce::TimestampWindowReduce::try_new(ts, interval, aggregates)
            .and_then(|recipe| recipe.with_groups(self.group_by.clone()))
    }

    pub(super) fn merge_partials_frame(
        &self,
        frame: datafusion::dataframe::DataFrame,
        output_interval: Duration,
        ts: &str,
        in_bucket_col: &str,
        lower_bound: Option<i64>,
        upper_bound: Option<i64>,
    ) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        use query_foundation::plans::reduce::TimestampPartialAggregate;

        let aggregates = self
            .partials
            .iter()
            .map(|partial| match partial.kind {
                PartialKind::Sum | PartialKind::Count | PartialKind::CountStar => {
                    TimestampPartialAggregate::Sum {
                        value: partial.alias.clone(),
                        output: partial.alias.clone(),
                    }
                }
                PartialKind::Min => TimestampPartialAggregate::Min {
                    value: partial.alias.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::Max => TimestampPartialAggregate::Max {
                    value: partial.alias.clone(),
                    output: partial.alias.clone(),
                },
            })
            .collect();
        let recipe = query_foundation::plans::reduce::TimestampWindowReduce::try_new(
            in_bucket_col,
            output_interval,
            aggregates,
        )?
        .with_groups(self.group_by.clone())?
        .with_epoch_second_bounds(lower_bound, upper_bound);
        let merged = query_foundation::plans::reduce::reduce_timestamp_windows(frame, &recipe)?;
        let output_timestamp =
            arrow::datatypes::DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None);
        let mut projection = vec![
            coalesce(vec![
                cast(
                    col(Column::from_name("time_bucket")),
                    output_timestamp.clone(),
                ),
                lit(datafusion::common::ScalarValue::TimestampMicrosecond(
                    Some(0),
                    None,
                )),
            ])
            .alias(ts),
        ];
        projection.extend(self.group_expressions());
        projection.extend(self.partials.iter().map(|partial| {
            let value = col(Column::from_name(&partial.alias));
            match partial.kind {
                PartialKind::Count | PartialKind::CountStar => {
                    coalesce(vec![value, lit(0_i64)]).alias(&partial.alias)
                }
                _ => value,
            }
        }));
        let order = std::iter::once(ts)
            .chain(self.group_by.iter().map(String::as_str))
            .map(|name| col(Column::from_name(name)).sort(true, true))
            .collect();
        merged.select(projection)?.sort(order)
    }

    /// Single-pass query: group raw rows into buckets, compute partials, and
    /// reconstruct the output columns in one statement.
    #[cfg(test)]
    pub(super) fn full_sql(&self, interval: Duration, ts: &str, table: &str) -> String {
        let interval = duration_to_sql_interval(interval);
        let bin = date_bin_expr(&interval, ts);
        // COALESCE forces DataFusion to infer a non-nullable timestamp schema,
        // even though the fallback is never used.
        format!(
            r#"
        WITH time_buckets AS (
          SELECT 
            {bin} AS time_bucket{groups},
            {partial_exprs}
          FROM {table}
          WHERE {ts} IS NOT NULL
          GROUP BY {bin}{groups}
        )
        SELECT 
          COALESCE(CAST(time_bucket AS TIMESTAMP), CAST(0 AS TIMESTAMP)) AS {ts},
          {select_exprs}
        FROM time_buckets
        ORDER BY time_bucket{groups}
        "#,
            groups = self.group_sql_suffix(),
            partial_exprs = self.raw_partial_exprs().join(",\n            "),
            select_exprs = self.reconstruction_sql_exprs().join(",\n          "),
        )
    }

    /// Per-version partial query: group one immutable input version into
    /// buckets and emit `time_bucket` plus the partial columns. The output is
    /// cached once per version; it carries no reconstruction so the partials
    /// stay mergeable across versions.
    #[cfg(test)]
    pub(super) fn partial_sql(
        &self,
        interval: Duration,
        ts: &str,
        version_table: &str,
        available: &std::collections::HashSet<String>,
    ) -> String {
        let interval = duration_to_sql_interval(interval);
        let bin = date_bin_expr(&interval, ts);
        format!(
            r#"
        SELECT 
          {bin} AS time_bucket{groups},
          {partial_exprs}
        FROM {version_table}
        WHERE {ts} IS NOT NULL
        GROUP BY {bin}{groups}
        "#,
            groups = self.group_sql_suffix(),
            partial_exprs = self.raw_partial_exprs_for(available).join(",\n          "),
        )
    }

    /// Cross-version merge query: merge cached per-version partials by
    /// `time_bucket`, re-binning to `output_interval`, then reconstruct the
    /// output columns. The reconstruction is identical to the single-pass form,
    /// so a straddling boundary bucket present in two versions is recombined
    /// exactly.
    ///
    /// Partials are stored at the finest resolution; `output_interval` may be a
    /// coarser nesting multiple, in which case `date_bin` re-buckets the finer
    /// partials into the coarser bucket. When `output_interval` equals the
    /// partial interval the re-bin is an identity because the partial
    /// `time_bucket` values are already aligned to that interval.
    ///
    /// `lower_bound` / `upper_bound` scope the aggregate to a bucket window: when
    /// `lower_bound` is `Some(lo)`, only partials whose output bucket is `>= lo`
    /// are fed to the `GROUP BY`; when `upper_bound` is `Some(hi)`, only those
    /// `< hi` (exclusive). Both are in **epoch seconds** (matching
    /// `min_output_bucket`'s `lo_secs`), so the comparison is independent of the
    /// partials' timestamp unit. Bounding the aggregate keeps the hash table to
    /// one accumulator per bucket in the window instead of one per bucket over
    /// all history (design §1a / Phase 1), and lets Phase 2 compute a segment
    /// `[lo, hi)` and the open hot window `[hi, ∞)` as two bounded merges. The
    /// predicate is pushed *into* the partials scan (a `WHERE` before the
    /// `GROUP BY`) so it prunes input rows rather than aggregation output. It is
    /// exact because every partial row in one output bucket shares the same
    /// `date_bin` value, so no output bucket straddles a bound. `None`/`None`
    /// aggregates all history (cold rebuild after a cache miss).
    ///
    /// Retained as the reference definition of the reconstructed output and as
    /// the equivalence oracle in tests; production now writes mergeable partials
    /// via [`merge_partials_frame`] and reconstructs at read time via
    /// [`reconstruct_frame`], whose composition is exactly this query.
    #[cfg(test)]
    pub(super) fn merge_sql(
        &self,
        output_interval: Duration,
        ts: &str,
        partials_table: &str,
        lower_bound: Option<i64>,
        upper_bound: Option<i64>,
    ) -> String {
        let interval = duration_to_sql_interval(output_interval);
        let bin = date_bin_expr(&interval, "time_bucket");
        let mut preds: Vec<String> = Vec::new();
        if let Some(lo) = lower_bound {
            preds.push(format!("CAST(EXTRACT(EPOCH FROM {bin}) AS BIGINT) >= {lo}"));
        }
        if let Some(hi) = upper_bound {
            preds.push(format!("CAST(EXTRACT(EPOCH FROM {bin}) AS BIGINT) < {hi}"));
        }
        let where_clause = if preds.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", preds.join(" AND "))
        };
        format!(
            r#"
        WITH merged AS (
          SELECT 
            {bin} AS time_bucket{groups},
            {merge_exprs}
          FROM {partials_table}
          {where_clause}
          GROUP BY {bin}{groups}
        )
        SELECT 
          COALESCE(CAST(time_bucket AS TIMESTAMP), CAST(0 AS TIMESTAMP)) AS {ts},
          {select_exprs}
        FROM merged
        ORDER BY time_bucket{groups}
        "#,
            groups = self.group_sql_suffix(),
            merge_exprs = self.merge_partial_exprs().join(",\n            "),
            select_exprs = self.reconstruction_sql_exprs().join(",\n          "),
        )
    }

    #[cfg(test)]
    fn group_sql_suffix(&self) -> String {
        self.group_by
            .iter()
            .map(|name| format!(", \"{}\"", name.replace('"', "\"\"")))
            .collect()
    }

    #[cfg(test)]
    fn reconstruction_sql_exprs(&self) -> Vec<String> {
        self.group_by
            .iter()
            .map(|name| format!("\"{}\"", name.replace('"', "\"\"")))
            .chain(self.reconstructions.iter().map(Reconstruction::sql_expr))
            .collect()
    }

    /// Reconstruct user-visible aggregates from stored mergeable partials.
    pub(super) fn reconstruct_frame(
        &self,
        frame: datafusion::dataframe::DataFrame,
        ts: &str,
    ) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        let mut projection = vec![col(Column::from_name(ts))];
        projection.extend(self.group_expressions());
        projection.extend(self.reconstruction_expressions());
        frame.select(projection)
    }

    pub(super) fn reconstruct_bucketed_frame(
        &self,
        frame: datafusion::dataframe::DataFrame,
        ts: &str,
    ) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        let mut projection = vec![
            coalesce(vec![
                cast(
                    col(Column::from_name("time_bucket")),
                    arrow::datatypes::DataType::Timestamp(
                        arrow::datatypes::TimeUnit::Microsecond,
                        None,
                    ),
                ),
                lit(datafusion::common::ScalarValue::TimestampMicrosecond(
                    Some(0),
                    None,
                )),
            ])
            .alias(ts),
        ];
        projection.extend(self.group_expressions());
        projection.extend(self.reconstruction_expressions());
        let order = std::iter::once(ts)
            .chain(self.group_by.iter().map(String::as_str))
            .map(|name| col(Column::from_name(name)).sort(true, true))
            .collect();
        frame.select(projection)?.sort(order)
    }

    fn group_expressions(&self) -> Vec<datafusion::logical_expr::Expr> {
        self.group_by
            .iter()
            .map(|name| col(Column::from_name(name)))
            .collect()
    }

    fn reconstruction_expressions(&self) -> Vec<datafusion::logical_expr::Expr> {
        self.reconstructions
            .iter()
            .map(|reconstruction| match reconstruction {
                Reconstruction::Direct { partial, output } => {
                    col(Column::from_name(partial)).alias(output)
                }
                Reconstruction::Average { sum, count, output } => (cast(
                    col(Column::from_name(sum)),
                    arrow::datatypes::DataType::Float64,
                ) / cast(
                    nullif(col(Column::from_name(count)), lit(0_i64)),
                    arrow::datatypes::DataType::Float64,
                ))
                .alias(output),
            })
            .collect()
    }
}
