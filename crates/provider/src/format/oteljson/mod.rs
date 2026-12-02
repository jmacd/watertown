// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! OpenTelemetry JSON Format Provider
//!
//! Reads OpenTelemetry JSON Lines files containing metrics data.
//! This implementation:
//! - Focuses ONLY on gauge data points from the metrics signal
//! - Performs two-pass reading: first pass discovers schema (all metric names + timestamps)
//! - Creates a wide schema with timestamp column + one nullable Float64 column per metric
//! - Discards metric attributes (only interested in metric names and values)
//! - Uses official opentelemetry-proto crate for type-safe parsing
//!
//! Data format: JSON Lines, each line is an OTLP ExportMetricsServiceRequest with structure
//! matching the OpenTelemetry Protocol specification.

use crate::format::FormatProvider;
use crate::{Error, Result, Url};
use arrow::array::{Float64Array, TimestampNanosecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::stream::Stream;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::Arc;
use tokio::io::AsyncRead;

/// Canonical logical attributes on a nonempty byte-version proven to contain
/// zero OTLP metric points. Other formats can still produce rows from it.
pub(crate) const NO_POINTS_ATTRIBUTES: &str =
    r#"{"watertown.oteljson.metric_points":"0","watertown.oteljson.point_time":"v1"}"#;

/// Written only after ingest has validated the timestamps on individual points.
pub(crate) const POINT_TIME_ATTRIBUTES: &str = r#"{"watertown.oteljson.point_time":"v1","watertown.timestamp_column":"timeUnixNano","watertown.timestamp_unit":"nanoseconds"}"#;

/// Distinguish derived results by pivot semantics and the proofs used for pruning.
/// The immutable per-version sidecars themselves have not changed format.
pub(crate) const ROW_RECIPE: &str = "oteljson:per-file-pivot:v2";

fn point_time_axis(attrs: &Value) -> bool {
    attrs
        .get("watertown.timestamp_column")
        .and_then(Value::as_str)
        == Some("timeUnixNano")
        && attrs
            .get("watertown.timestamp_unit")
            .and_then(Value::as_str)
            == Some("nanoseconds")
        && attrs
            .get("watertown.oteljson.point_time")
            .and_then(Value::as_str)
            == Some("v1")
}

pub(crate) fn has_point_time_bounds(version: &tinyfs::FileVersionInfo) -> bool {
    version
        .extended_metadata
        .as_ref()
        .and_then(|md| md.get("extended_attributes"))
        .and_then(|raw| serde_json::from_str(raw).ok())
        .is_some_and(|attrs| point_time_axis(&attrs))
}

pub(crate) fn known_empty_version(scheme: &str, version: &tinyfs::FileVersionInfo) -> bool {
    scheme == "oteljson"
        && version.entry_type == tinyfs::EntryType::FilePhysicalSeries
        && version.extended_metadata.as_ref().is_some_and(|md| {
            !md.contains_key("min_event_time")
                && !md.contains_key("max_event_time")
                && md.get("extended_attributes").map(String::as_str) == Some(NO_POINTS_ATTRIBUTES)
        })
}

pub(crate) fn known_empty_series(scheme: &str, versions: &[tinyfs::FileVersionInfo]) -> bool {
    scheme == "oteljson"
        && versions.iter().any(|v| v.size > 0)
        && versions
            .iter()
            .filter(|v| v.size > 0)
            .all(|v| known_empty_version(scheme, v))
}

/// Prove a timestamp-free line is an empty metrics request. Protobuf ignores
/// unknown fields, so check the envelope shape before accepting its defaults.
pub(crate) fn is_empty_metrics_request(record: &Value) -> bool {
    empty_point_lists(record).is_some() && ExportMetricsServiceRequest::deserialize(record).is_ok()
}

fn payload_metadata(kind: &str) -> Option<&'static [&'static str]> {
    match kind {
        "gauge" | "summary" => Some(&[]),
        "histogram" | "exponentialHistogram" => Some(&["aggregationTemporality"]),
        "sum" => Some(&["aggregationTemporality", "isMonotonic"]),
        _ => None,
    }
}

/// Check the wire points before protobuf defaults a missing time to zero.
/// Only collections on the OTLP metric path are point lists.
pub(crate) fn valid_metric_point_times(record: &Value) -> bool {
    fn members<'a>(parent: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
        parent
            .get(key)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
    }
    members(record, "resourceMetrics")
        .flat_map(|resource| members(resource, "scopeMetrics"))
        .flat_map(|scope| members(scope, "metrics"))
        .filter_map(Value::as_object)
        .flatten()
        .filter(|(kind, _)| payload_metadata(kind).is_some())
        .filter_map(|(_, payload)| payload.get("dataPoints"))
        .all(|list| {
            list.as_array()
                .is_some_and(|points| points.iter().all(valid_point_time))
        })
}

/// OTLP's uint64 nanoseconds must fit the reader's signed Arrow timestamp.
fn valid_point_time(point: &Value) -> bool {
    let time = match point.get("timeUnixNano") {
        Some(Value::String(s)) => s.parse::<u64>().ok(),
        Some(Value::Number(n)) => n.as_u64(),
        _ => None,
    };
    time.is_some_and(|ns| i64::try_from(ns).is_ok())
}

fn empty_point_lists(record: &Value) -> Option<()> {
    fn repeated<'a>(value: &'a Value, key: &str, other: &[&str]) -> Option<&'a [Value]> {
        let obj = value.as_object()?;
        if !obj.keys().all(|k| k == key || other.contains(&k.as_str())) {
            return None;
        }
        match obj.get(key) {
            None => Some(&[]),
            Some(values) => values.as_array().map(Vec::as_slice),
        }
    }

    _ = record.get("resourceMetrics")?;
    for resource in repeated(record, "resourceMetrics", &[])? {
        for scope in repeated(resource, "scopeMetrics", &["resource", "schemaUrl"])? {
            for metric in repeated(scope, "metrics", &["scope", "schemaUrl"])? {
                let mut payloads = metric.as_object()?.iter().filter(|(k, _)| {
                    !matches!(k.as_str(), "name" | "description" | "unit" | "metadata")
                });
                let (kind, payload) = payloads.next()?;
                let extra = payload_metadata(kind)?;
                if payloads.next().is_some() {
                    return None;
                }
                if !repeated(payload, "dataPoints", extra)?.is_empty() {
                    return None;
                }
            }
        }
    }
    Some(())
}

/// OpenTelemetry JSON format provider
pub struct OtelJsonProvider;

impl OtelJsonProvider {
    /// Create a new OtelJson provider
    pub fn new() -> Self {
        Self
    }
}

impl Default for OtelJsonProvider {
    fn default() -> Self {
        Self::new()
    }
}

/// Represents a single observation: timestamp + metric name + value
#[derive(Debug, Clone)]
struct Observation {
    timestamp_ns: i64,
    metric_name: String,
    value: f64,
}

pub(crate) fn decode_request(line: &str) -> serde_json::Result<ExportMetricsServiceRequest> {
    serde_json::from_str(line)
}

/// Parse a single JSON line using official OTLP types and extract gauge observations
fn parse_line(line: &str) -> Result<Vec<Observation>> {
    let request = decode_request(line)
        .map_err(|e| Error::Arrow(format!("Failed to parse OTLP JSON: {}", e)))?;

    let mut observations = Vec::new();

    for resource_metric in request.resource_metrics {
        for scope_metric in resource_metric.scope_metrics {
            for metric in scope_metric.metrics {
                // Only process gauge metrics - check the data field
                if let Some(Data::Gauge(gauge)) = metric.data {
                    for data_point in gauge.data_points {
                        // Extract the value - gauge data points have various value types
                        let value = match data_point.value {
                            Some(opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsDouble(v)) => v,
                            Some(opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsInt(v)) => v as f64,
                            None => continue, // Skip data points without values
                        };

                        observations.push(Observation {
                            timestamp_ns: data_point.time_unix_nano as i64,
                            metric_name: metric.name.clone(),
                            value,
                        });
                    }
                }
            }
        }
    }

    Ok(observations)
}

/// Read+parse the entire OTLP JSON Lines input.
///
/// Returns every gauge observation together with the sorted set of unique
/// metric names discovered (used to build the wide schema). Shared by
/// `infer_schema` and `open_stream` so the input is read and parsed once per
/// call instead of via two separate copies of the read loop.
async fn read_all(
    reader: Pin<Box<dyn AsyncRead + Send>>,
) -> Result<(Vec<Observation>, Vec<String>)> {
    let mut observations: Vec<Observation> = Vec::new();
    let metric_names = scan_metrics(reader, |obs| observations.extend(obs)).await?;
    Ok((observations, metric_names))
}

async fn scan_metrics(
    reader: Pin<Box<dyn AsyncRead + Send>>,
    mut consume: impl FnMut(Vec<Observation>),
) -> Result<Vec<String>> {
    let mut metric_names = BTreeSet::new();
    let skipped =
        crate::format::batch::read_clean_lines(reader, |trimmed| match parse_line(trimmed) {
            Ok(obs) => {
                for o in &obs {
                    let _ = metric_names.insert(o.metric_name.clone());
                }
                consume(obs);
                Ok(true)
            }
            Err(_) => Ok(false),
        })
        .await?;

    if skipped > 0 {
        log::warn!("oteljson: skipped {skipped} corrupt line(s) during read");
    }

    Ok(metric_names.into_iter().collect())
}

/// Without sidecar schemas, scan each live chunk once for columns. Only
/// retained observations participate in the file-wide, ordered pivot.
pub(crate) async fn bounded_series_batch(
    root: &tinyfs::WD,
    url: &Url,
    bounds: &tinyfs::SeriesReadBounds,
) -> Result<RecordBatch> {
    let mut versions = root.list_file_versions(url.path()).await?;
    versions.sort_by_key(crate::format_cache::otel_chunk_order);
    let mut observations = Vec::new();
    let mut names = BTreeSet::new();
    for version in versions {
        if known_empty_version("oteljson", &version) {
            continue;
        }
        let range = crate::format_cache::version_event_time_range("oteljson", &version);
        let keep = crate::format_cache::retains_otel_chunk(bounds, &version, range);
        let bytes = root.read_file_version(url.path(), version.version).await?;
        let reader = crate::format::compression::decompress(
            Box::pin(std::io::Cursor::new(bytes)),
            url.compression(),
        )?;
        names.extend(
            scan_metrics(reader, |obs| {
                if keep {
                    observations.extend(obs);
                }
            })
            .await?,
        );
    }
    let names = names.into_iter().collect::<Vec<_>>();
    build_record_batch(create_arrow_schema(&names), &observations, &names)
}

/// Create Arrow schema from discovered metric names
pub(crate) fn create_arrow_schema(metric_names: &[String]) -> SchemaRef {
    let mut fields = vec![Field::new(
        "timestamp",
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        false,
    )];

    for metric_name in metric_names {
        fields.push(Field::new(metric_name, DataType::Float64, true));
    }

    Arc::new(Schema::new(fields))
}

/// Build a single RecordBatch from observations
/// Each row represents one unique timestamp, with columns for each metric
fn build_record_batch(
    schema: SchemaRef,
    observations: &[Observation],
    metric_names: &[String],
) -> Result<RecordBatch> {
    // Group observations by timestamp
    let mut timestamp_map: BTreeMap<i64, BTreeMap<String, f64>> = BTreeMap::new();

    for obs in observations {
        let _ = timestamp_map
            .entry(obs.timestamp_ns)
            .or_default()
            .insert(obs.metric_name.clone(), obs.value);
    }

    // Build timestamp array
    let timestamps: Vec<i64> = timestamp_map.keys().copied().collect();
    let timestamp_array = TimestampNanosecondArray::from(timestamps.clone());

    // Build metric value arrays
    let mut metric_arrays = Vec::new();
    for metric_name in metric_names {
        let values: Vec<Option<f64>> = timestamps
            .iter()
            .map(|ts| {
                timestamp_map
                    .get(ts)
                    .and_then(|m| m.get(metric_name))
                    .copied()
            })
            .collect();
        metric_arrays.push(Arc::new(Float64Array::from(values)) as arrow::array::ArrayRef);
    }

    // Combine into columns
    let mut columns = vec![Arc::new(timestamp_array) as arrow::array::ArrayRef];
    columns.extend(metric_arrays);

    RecordBatch::try_new(schema, columns).map_err(|e| Error::Arrow(e.to_string()))
}

#[async_trait]
impl FormatProvider for OtelJsonProvider {
    fn name(&self) -> &str {
        "oteljson"
    }

    fn event_time_axis(&self, attributes: &Value) -> Option<crate::format::EventTimeAxis> {
        point_time_axis(attributes).then(|| crate::format::EventTimeAxis {
            column: "timestamp".to_owned(),
            encoding: None,
        })
    }

    async fn infer_schema(
        &self,
        reader: Pin<Box<dyn AsyncRead + Send>>,
        _url: &Url,
    ) -> Result<SchemaRef> {
        let metric_names = scan_metrics(reader, |_| {}).await?;
        Ok(create_arrow_schema(&metric_names))
    }

    async fn open_stream(
        &self,
        reader: Pin<Box<dyn AsyncRead + Send>>,
        _url: &Url,
    ) -> Result<(
        SchemaRef,
        Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>>,
    )> {
        let (observations, metric_names) = read_all(reader).await?;
        let schema = create_arrow_schema(&metric_names);
        let batch = build_record_batch(schema.clone(), &observations, &metric_names)?;
        let stream = crate::format::batch::single_batch_stream(batch);
        Ok((schema, stream))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn test_parse_gauge_data() {
        // JSON structure using OTLP format with proper field names
        let json = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"test_metric","gauge":{"dataPoints":[{"timeUnixNano":"1750424338211000000","asDouble":123.45}]}}]}]}]}"#;

        let observations = parse_line(json).unwrap();
        assert_eq!(observations.len(), 1);
        assert_eq!(observations[0].metric_name, "test_metric");
        assert_eq!(observations[0].value, 123.45);
        assert_eq!(observations[0].timestamp_ns, 1750424338211000000);
    }

    #[tokio::test]
    async fn test_schema_discovery() {
        let data = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"metric_a","gauge":{"dataPoints":[{"timeUnixNano":"1000000000","asDouble":1.0}]}}]}]}]}
{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"metric_b","gauge":{"dataPoints":[{"timeUnixNano":"2000000000","asDouble":2.0}]}}]}]}]}"#;

        let cursor = Cursor::new(data);
        let reader: Pin<Box<dyn AsyncRead + Send>> = Box::pin(cursor);

        let (_observations, metric_names) = read_all(reader).await.unwrap();
        assert_eq!(metric_names.len(), 2);
        assert!(metric_names.contains(&"metric_a".to_string()));
        assert!(metric_names.contains(&"metric_b".to_string()));
    }

    #[tokio::test]
    async fn test_oteljson_provider() {
        let data = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"temp","gauge":{"dataPoints":[{"timeUnixNano":"1000000000","asDouble":20.5}]}}]}]}]}
{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"humidity","gauge":{"dataPoints":[{"timeUnixNano":"1000000000","asDouble":65.0}]}},{"name":"temp","gauge":{"dataPoints":[{"timeUnixNano":"2000000000","asDouble":21.0}]}}]}]}]}"#;

        let cursor = Cursor::new(data);
        let reader: Pin<Box<dyn AsyncRead + Send>> = Box::pin(cursor);
        let url = Url::parse("oteljson:///test.json").unwrap();

        let provider = OtelJsonProvider::new();
        let (schema, mut stream) = provider.open_stream(reader, &url).await.unwrap();

        // Verify schema: timestamp + humidity + temp (alphabetically sorted)
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "timestamp");
        assert_eq!(schema.field(1).name(), "humidity");
        assert_eq!(schema.field(2).name(), "temp");

        // Verify we get one batch
        use futures::StreamExt;
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2); // Two unique timestamps
        assert_eq!(batch.num_columns(), 3);
    }
}

// Register the OtelJson provider
crate::register_format_provider!(scheme: "oteljson", provider: OtelJsonProvider::new);
