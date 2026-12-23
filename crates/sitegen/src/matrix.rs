// SPDX-License-Identifier: Apache-2.0

//! Small, build-time pivots over curated query results, not browser exports.
use crate::markdown::{ShortcodeArgs, Shortcodes};
use datafusion::arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::{compute::cast, datatypes::DataType};
use maud::{Markup, html};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use tinyfs::ResultExt;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub struct MatrixConfig {
    pub source: String,
    pub series: Vec<Series>,
    #[serde(default)]
    pub usd_cents: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub struct Series {
    pub key: String,
    pub label: String,
    pub href: Option<String>,
    pub color: Option<String>,
    #[serde(default)]
    pub subtotal: bool,
}

struct Cell {
    value: i64,
    trend: Option<i64>,
}

type Panel = BTreeMap<String, BTreeMap<String, Cell>>;

#[derive(Default)]
pub(crate) struct Matrix {
    panels: BTreeMap<String, Panel>,
    series: Vec<Series>,
    usd_cents: bool,
}

pub(crate) async fn load(
    config: Option<&MatrixConfig>,
    root: &tinyfs::WD,
    ctx: &tinyfs::ProviderContext,
) -> Result<Arc<Matrix>, tinyfs::Error> {
    let Some(config) = config else {
        return Ok(Arc::default());
    };
    let reader =
        provider::Provider::with_context(Arc::new(ctx.filesystem()), Arc::new(ctx.clone()))
            .with_root(root.clone());
    let session = &ctx.datafusion_session;
    let source = reader
        .create_provider_for_url(&config.source, session)
        .await
        .map_other_context("matrix source")?;
    let batches = session
        .read_table(source)
        .map_other()?
        .collect()
        .await
        .map_other_context("matrix query")?;
    Matrix::decode(config, &batches)
        .map(Arc::new)
        .map_err(tinyfs::Error::Other)
}

impl Matrix {
    fn decode(config: &MatrixConfig, batches: &[RecordBatch]) -> Result<Self, String> {
        let mut matrix = Self {
            series: config.series.clone(),
            usd_cents: config.usd_cents,
            ..Self::default()
        };
        let mut keys = std::collections::BTreeSet::new();
        for s in &config.series {
            if s.key.is_empty() || !keys.insert(s.key.as_str()) {
                return Err(format!("empty or duplicate matrix series: {}", s.key));
            }
            if let Some(color) = &s.color
                && !color
                    .strip_prefix('#')
                    .is_some_and(|v| v.len() == 6 && v.bytes().all(|c| c.is_ascii_hexdigit()))
            {
                return Err(format!("matrix color must be #RRGGBB: {}", s.key));
            }
            if let Some(href) = &s.href
                && (!href.starts_with('/') || href.starts_with("//") || href.contains('\\'))
            {
                return Err("matrix links must be site-relative paths starting with /".into());
            }
        }
        for batch in batches {
            let column = |name: &str| {
                batch
                    .column_by_name(name)
                    .ok_or_else(|| format!("missing matrix column: {name}"))
            };
            let text = |name: &str| -> Result<StringArray, String> {
                let a = column(name)?;
                if a.null_count() != 0
                    || !matches!(
                        a.data_type(),
                        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                    )
                {
                    return Err(format!("matrix {name} requires non-null text"));
                }
                let utf8 = cast(a, &DataType::Utf8).map_err(|e| e.to_string())?;
                Ok(StringArray::from(utf8.to_data()))
            };
            let panels = text("panel")?;
            let periods = text("period")?;
            let series = text("series")?;
            let numbers = |name: &str| {
                column(name)?
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| format!("matrix {name} requires BIGINT"))
            };
            let values = numbers("amount")?;
            let trend = batch
                .column_by_name("trend")
                .map(|_| numbers("trend"))
                .transpose()?;
            for i in 0..batch.num_rows() {
                let key = series.value(i);
                if !keys.contains(key) || values.is_null(i) {
                    return Err(format!("unconfigured or null matrix series: {key}"));
                }
                let row = matrix
                    .panels
                    .entry(panels.value(i).into())
                    .or_default()
                    .entry(periods.value(i).into())
                    .or_default();
                let cell = Cell {
                    value: values.value(i),
                    trend: trend.filter(|c| c.is_valid(i)).map(|c| c.value(i)),
                };
                if row.insert(key.into(), cell).is_some() {
                    return Err(format!(
                        "duplicate matrix cell: {key} at {}",
                        periods.value(i)
                    ));
                }
            }
        }
        for panel in matrix.panels.values() {
            if let Some(first) = panel.values().next()
                && panel.values().any(|row| !row.keys().eq(first.keys()))
            {
                return Err("matrix panel has incomplete series coverage".into());
            }
        }
        if matrix.panels.is_empty() {
            return Err("empty matrix query".into());
        }
        Ok(matrix)
    }

    fn format(&self, n: i64) -> String {
        if !self.usd_cents {
            return n.to_string();
        }
        let abs = n.unsigned_abs();
        let mut whole = (abs / 100).to_string();
        for i in (1..whole.len()).rev().skip(2).step_by(3) {
            whole.insert(i, ',');
        }
        format!("{}${whole}.{:02}", if n < 0 { "-" } else { "" }, abs % 100)
    }

    fn render(&self, args: &ShortcodeArgs, chart: bool) -> Result<String, String> {
        let name = args.get_str("panel").ok_or("matrix requires panel")?;
        let panel = self
            .panels
            .get(name)
            .ok_or_else(|| format!("unknown matrix panel: {name}"))?;
        let first = panel.values().next().ok_or("empty matrix panel")?;
        let selected = args.get_str("series");
        let series: Vec<_> = self
            .series
            .iter()
            .filter(|s| first.contains_key(&s.key) && selected.is_none_or(|key| key == s.key))
            .collect();
        if series.is_empty() {
            return Err(format!("no matching series in {name}"));
        }
        if chart {
            return self.bars(panel, &series, args.get_str("trend").or(selected));
        }
        let mut periods: Vec<_> = panel.iter().collect();
        if args.get_str("order") == Some("desc") {
            periods.reverse();
        }
        let label = |s: &Series| {
            html! {
                @if let Some(href) = &s.href { a href=(href) { (s.label) } }
                @else { (s.label) }
            }
        };
        let heading = args.get_str("heading").unwrap_or("Period");
        Ok(html! {
            div class="ledger" tabindex="0" { table {
                @if args.get_str("layout") == Some("columns") {
                    thead { tr { th scope="col" { (heading) } @for s in &series { th scope="col" { (label(s)) } } } }
                    tbody { @for (period, cells) in periods { tr {
                        th scope="row" { (period) }
                        @for s in &series { td { (self.format(cells[&s.key].value)) } }
                    } } }
                } @else {
                    thead { tr { th scope="col" { (heading) } @for (period, _) in &periods { th scope="col" { (period) } } } }
                    tbody { @for s in series { tr class=[s.subtotal.then_some("subtotal")] {
                        th scope="row" { (label(s)) }
                        @for (_, cells) in &periods { td { (self.format(cells[&s.key].value)) } }
                    } } }
                }
            } }
        }.into_string())
    }

    fn bars(
        &self,
        panel: &Panel,
        series: &[&Series],
        trend: Option<&str>,
    ) -> Result<String, String> {
        let bars: Vec<_> = series.iter().filter(|s| s.color.is_some()).collect();
        if bars.is_empty() {
            return Err("bar chart needs a colored series".into());
        }
        let mut high = 0.0_f64;
        let mut low = 0.0_f64;
        for row in panel.values() {
            let mut pos = 0.0;
            let mut neg = 0.0;
            for s in &bars {
                let v = row[&s.key].value as f64;
                pos += v.max(0.);
                neg += v.min(0.);
            }
            let line = if let Some(k) = trend {
                row.get(k).ok_or("unknown trend series")?.trend.unwrap_or(0) as f64
            } else {
                0.
            };
            low = low.min(neg).min(line);
            high = high.max(pos).max(line);
        }
        let width = (30 * panel.len() + 100).max(720);
        let pitch = (width - 100) as f64 / panel.len() as f64;
        let y = |value: f64| 20. + 220. * (high - value) / (high - low).max(1.);
        let mut marks = Vec::<Markup>::new();
        let mut last = None;
        for (i, (period, row)) in panel.iter().enumerate() {
            let x = 90. + (i as f64 + 0.5) * pitch;
            let mut up = 0.;
            let mut down = 0.;
            if i % 3 == 0 {
                marks.push(html! { text x=(x) y="264" text-anchor="middle" { (period) } });
            }
            for s in &bars {
                let amount = row[&s.key].value;
                let base = if amount < 0 { &mut down } else { &mut up };
                let from = y(*base);
                *base += amount as f64;
                let to = y(*base);
                marks.push(html! {
                    rect x=(x-pitch*0.38) y=(from.min(to)) width=(pitch*0.76) height=((from-to).abs()) fill=[s.color.as_deref()] {
                        title { (period) " - " (s.label) ": " (self.format(amount)) }
                    }
                });
            }
            let point = trend.and_then(|k| row[k].trend).map(|n| (x, y(n as f64)));
            if let (Some((a, b)), Some((c, d))) = (last, point) {
                marks.push(html! { line x1=(a) y1=(b) x2=(c) y2=(d) stroke="#132c38" stroke-width="3" pointer-events="none" {} });
            }
            last = point;
        }
        Ok(html! {
            div class="timeline" tabindex="0" {
                svg viewBox=(format!("0 0 {width} 280")) style=(format!("min-width:{width}px")) role="img" aria-label="Stacked amounts by period" {
                    @for n in [low, high] {
                        text x="84" y=(y(n)+4.) text-anchor="end" { (self.format(n.round() as i64)) }
                    }
                    line x1="90" x2=(width) y1=(y(0.)) y2=(y(0.)) stroke="#c4d4da" {}
                    @for mark in marks { (mark) }
                }
            }
            div class="key" {
                @for s in bars {
                    span { i style=(format!("background:{}",s.color.as_deref().unwrap_or_default())) {}
                        @if let Some(href) = &s.href { a href=(href) { (s.label) } }
                        @else { (s.label) }
                    }
                }
            }
        }.into_string())
    }
}

pub(crate) fn register(sc: &mut Shortcodes, matrix: Arc<Matrix>) {
    let table = matrix.clone();
    sc.register_fallible("data_table", move |args| table.render(args, false));
    sc.register_fallible("data_bars", move |args| matrix.render(args, true));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::markdown::preprocess_shortcodes;

    #[test]
    fn signed_money_escaped_labels_and_duplicate_cells() {
        let config: MatrixConfig = serde_yaml::from_str(
            "source: file:///report\nusd_cents: true\nseries:\n  - {key: k, label: 'A & B', color: '#119988', href: /k.html}",
        ).unwrap();
        let batch = RecordBatch::try_from_iter([
            (
                "panel",
                Arc::new(StringArray::from(vec!["a", "a"])) as datafusion::arrow::array::ArrayRef,
            ),
            ("period", Arc::new(StringArray::from(vec!["Q2", "Q1"]))),
            ("series", Arc::new(StringArray::from(vec!["k", "k"]))),
            ("amount", Arc::new(Int64Array::from(vec![123456, -55]))),
        ])
        .unwrap();
        let matrix = Matrix::decode(&config, std::slice::from_ref(&batch)).unwrap();
        let mut registry = Shortcodes::new();
        register(&mut registry, Arc::new(matrix));
        let html = preprocess_shortcodes(
            r#"{{ data_table panel="a" /}}{{ data_bars panel="a" /}}"#,
            &registry,
            None,
        )
        .unwrap();
        assert!(html.contains("A &amp; B"));
        assert!(html.contains("<rect"));
        assert!(html.find("-$0.55").unwrap() < html.find("$1,234.56").unwrap());
        assert!(
            preprocess_shortcodes(r#"{{ data_table panel="unknown" /}}"#, &registry, None).is_err()
        );
        assert!(Matrix::decode(&config, &[batch.clone(), batch]).is_err());
    }
}
