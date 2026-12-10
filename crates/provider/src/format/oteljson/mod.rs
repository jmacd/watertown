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
use opentelemetry_proto::tonic::metrics::v1::{Gauge, number_data_point};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use tinyfs::version_metadata::Contribution;
use tokio::io::AsyncRead;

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
    fn check(node: &Value, path: &[&str]) -> bool {
        // Serde also accepts positional arrays for structs. Only named
        // objects prove that we inspected the fields used by the decoder.
        let Some(object) = node.as_object() else {
            return false;
        };
        if let Some((key, rest)) = path.split_first() {
            return object
                .get(*key)
                .and_then(Value::as_array)
                .is_none_or(|members| members.iter().all(|member| check(member, rest)));
        }
        object
            .iter()
            .filter(|(kind, _)| payload_metadata(kind).is_some())
            .all(|(_, payload)| {
                payload.as_object().is_some_and(|p| {
                    p.get("dataPoints").is_none_or(|list| {
                        list.as_array()
                            .is_some_and(|points| points.iter().all(valid_point_time))
                    })
                })
            })
    }
    check(record, &["resourceMetrics", "scopeMetrics", "metrics"])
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

    for (name, gauge) in gauges(request) {
        for point in gauge.data_points {
            let value = match point.value {
                Some(number_data_point::Value::AsDouble(v)) => v,
                Some(number_data_point::Value::AsInt(v)) => v as f64,
                None => continue,
            };
            observations.push(Observation {
                timestamp_ns: point.time_unix_nano as i64,
                metric_name: name.clone(),
                value,
            });
        }
    }

    Ok(observations)
}

fn gauges(request: ExportMetricsServiceRequest) -> impl Iterator<Item = (String, Gauge)> {
    request
        .resource_metrics
        .into_iter()
        .flat_map(|resource| resource.scope_metrics)
        .flat_map(|scope| scope.metrics)
        .filter_map(|metric| match metric.data {
            Some(Data::Gauge(gauge)) => Some((metric.name, gauge)),
            _ => None,
        })
}

/// Match the wide reader exactly: a metric contributes a column only when
/// the decoded gauge has a value-bearing point.
pub(crate) fn collect_gauge_columns(line: &str, names: &mut BTreeSet<String>) {
    if let Ok(request) = decode_request(line) {
        names.extend(gauges(request).filter_map(|(name, gauge)| {
            gauge
                .data_points
                .iter()
                .any(|point| point.value.is_some())
                .then_some(name)
        }));
    }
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
    let metrics = scan_metrics(reader, |obs| observations.extend(obs)).await?;
    Ok((observations, metrics.names.into_iter().collect()))
}

#[derive(Default)]
struct MetricSchema {
    names: BTreeSet<String>,
    at_boundary: bool,
}

async fn scan_metrics(
    reader: Pin<Box<dyn AsyncRead + Send>>,
    mut consume: impl FnMut(Vec<Observation>),
) -> Result<MetricSchema> {
    let mut metric_names = BTreeSet::new();
    let (skipped, at_boundary) =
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

    Ok(MetricSchema {
        names: metric_names,
        at_boundary,
    })
}

/// A version boundary can fall inside a JSON line (or a compression frame).
/// Decode the selected bytes in file order using one reader.
fn version_reader(
    root: &tinyfs::WD,
    url: &Url,
    records: Vec<tinyfs::FileVersionInfo>,
) -> Result<Pin<Box<dyn AsyncRead + Send>>> {
    let root = root.clone();
    let path = url.path().to_owned();
    let chunks = async_stream::stream! {
        for record in records {
            yield root.read_file_version(&path, record.record_name()).await
                .map(bytes::Bytes::from).map_err(std::io::Error::other);
        }
    };
    crate::format::compression::decompress(
        Box::pin(tokio_util::io::StreamReader::new(chunks)),
        url.compression(),
    )
}

type VersionDigest = (u64, Option<String>);

fn digest(record: &tinyfs::FileVersionInfo) -> VersionDigest {
    (record.version, record.blake3.clone())
}

struct LegacySchema {
    versions: Vec<VersionDigest>,
    schema: MetricSchema,
}

/// One schema per unindexed file and URL, for this reader's lifetime. Only
/// an unchanged prefix ending at a record boundary can be extended.
#[derive(Default)]
struct LegacySchemas(tokio::sync::Mutex<HashMap<String, Arc<LegacySchema>>>);

impl LegacySchemas {
    async fn discover(
        &self,
        root: &tinyfs::WD,
        url: &Url,
        records: Vec<tinyfs::FileVersionInfo>,
        retained: &[tinyfs::FileVersionInfo],
        retained_schema: &MetricSchema,
    ) -> Result<Arc<LegacySchema>> {
        let versions: Vec<VersionDigest> = records.iter().map(digest).collect();
        let key = url.to_string();
        let cacheable = versions.iter().all(|(_, hash)| hash.is_some());
        let previous = self.0.lock().await.get(&key).cloned().filter(|old| {
            versions.starts_with(&old.versions)
                && (versions.len() == old.versions.len()
                    || (old.schema.at_boundary && url.compression().is_none()))
        });
        if let Some(old) = &previous
            && versions.len() == old.versions.len()
        {
            return Ok(old.clone());
        }
        let start = previous.as_ref().map_or(0, |old| old.versions.len());
        let suffix = &records[start..];
        let mut schema = if suffix.iter().map(digest).eq(retained.iter().map(digest)) {
            MetricSchema {
                names: retained_schema.names.clone(),
                at_boundary: retained_schema.at_boundary,
            }
        } else {
            scan_metrics(version_reader(root, url, suffix.to_vec())?, |_| {}).await?
        };
        if let Some(old) = previous {
            schema.names.extend(old.schema.names.iter().cloned());
        }
        let entry = Arc::new(LegacySchema { versions, schema });
        if cacheable {
            _ = self.0.lock().await.insert(key, entry.clone());
        }
        Ok(entry)
    }
}

async fn bounded_series_batch(
    root: &tinyfs::WD,
    url: &Url,
    bounds: &tinyfs::SeriesReadBounds,
    legacy_schemas: &LegacySchemas,
) -> Result<RecordBatch> {
    let mut versions = root.list_file_versions(url.path()).await?;
    versions.sort_by_key(crate::format_cache::byte_stream_order);
    let mut retained = Vec::new();
    let mut unindexed = Vec::new();
    let mut need_legacy_schema = false;
    let mut names = BTreeSet::new();
    for version in versions {
        let contribution = version.otlp_contribution();
        if version.size == 0 || contribution == Contribution::Empty {
            continue;
        }
        let keep = bounds.retains_version(&version, contribution);
        if keep {
            retained.push(version.clone());
        }
        if let Some(columns) = version
            .attributes()
            .and_then(tinyfs::LogicalAttributes::gauge_columns)
        {
            names.extend(columns.map(str::to_owned));
        } else {
            unindexed.push(version);
            need_legacy_schema |= !keep;
        }
    }
    let mut observations = Vec::new();
    let retained_schema = if retained.is_empty() {
        MetricSchema::default()
    } else {
        scan_metrics(version_reader(root, url, retained.clone())?, |obs| {
            observations.extend(obs)
        })
        .await?
    };
    if need_legacy_schema
        || (!unindexed.is_empty() && unindexed.iter().map(digest).eq(retained.iter().map(digest)))
    {
        // Indexed runs start and end at newlines. The remaining bytes may
        // span version boundaries and must still be decoded as a stream.
        let legacy = legacy_schemas
            .discover(root, url, unindexed, &retained, &retained_schema)
            .await?;
        names.extend(legacy.schema.names.iter().cloned());
    }
    names.extend(retained_schema.names);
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

    fn contribution(&self, version: &tinyfs::FileVersionInfo) -> Contribution {
        version.otlp_contribution()
    }

    fn row_recipe(&self) -> Option<&'static str> {
        Some(crate::cache_identity::Recipe::OtelJsonRows.identity())
    }

    async fn read_bounded_series(
        &self,
        root: &tinyfs::WD,
        url: &Url,
        bounds: &tinyfs::SeriesReadBounds,
        state: &crate::format::FormatReaderState,
    ) -> Result<Option<RecordBatch>> {
        let legacy_schemas = state.get::<LegacySchemas>();
        Ok(Some(
            bounded_series_batch(root, url, bounds, &legacy_schemas).await?,
        ))
    }

    fn chunk_rows(&self) -> crate::format::ChunkRows {
        crate::format::ChunkRows::PivotByTimestamp {
            schema: create_arrow_schema,
        }
    }

    fn event_time_axis(
        &self,
        attributes: &tinyfs::LogicalAttributes,
    ) -> Option<crate::format::EventTimeAxis> {
        attributes
            .has_point_time_axis()
            .then(|| crate::format::EventTimeAxis {
                column: "timestamp".to_owned(),
                encoding: None,
            })
    }

    async fn infer_schema(
        &self,
        reader: Pin<Box<dyn AsyncRead + Send>>,
        _url: &Url,
    ) -> Result<SchemaRef> {
        let schema = scan_metrics(reader, |_| {}).await?;
        Ok(create_arrow_schema(
            &schema.names.into_iter().collect::<Vec<_>>(),
        ))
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

    #[test]
    fn zero_point_proof_requires_the_exact_object_regardless_of_key_order() {
        let reversed =
            r#"{ "watertown.oteljson.point_time": "v2", "watertown.oteljson.metric_points": "0" }"#;
        let mut version = tinyfs::FileVersionInfo {
            entry_type: tinyfs::EntryType::FilePhysicalSeries,
            version: 1,
            timestamp: 0,
            size: 23,
            blake3: None,
            extended_metadata: None,
            occurrence: 0,
        };
        for raw in [
            reversed.to_owned(),
            r#"{"watertown.oteljson.metric_points":"0"}"#.into(),
            reversed.replace("\"0\"", "0"),
            reversed.replace("v2", "v1"),
            reversed.replace('{', r#"{"extra":true,"#),
        ] {
            version.extended_metadata = Some(
                tinyfs::VersionMetadata::from_fields(
                    "sensor",
                    1,
                    HashMap::from([(tinyfs::version_metadata::ATTRIBUTES_KEY.into(), raw.clone())]),
                )
                .unwrap(),
            );
            assert_eq!(
                OtelJsonProvider.contribution(&version) == Contribution::Empty,
                raw == reversed,
                "{raw}"
            );
        }
        for invalid in [
            reversed.replace('{', r#"{"watertown.oteljson.metric_points":"1","#),
            r#"["0","v2"]"#.into(),
            "{".into(),
        ] {
            assert!(
                tinyfs::VersionMetadata::from_fields(
                    "sensor",
                    1,
                    HashMap::from([(tinyfs::version_metadata::ATTRIBUTES_KEY.into(), invalid)])
                )
                .is_err()
            );
        }
        version.extended_metadata = Some(
            tinyfs::VersionMetadata::from_fields(
                "sensor",
                1,
                HashMap::from([
                    (
                        tinyfs::version_metadata::ATTRIBUTES_KEY.into(),
                        reversed.into(),
                    ),
                    ("min_event_time".into(), "0".into()),
                ]),
            )
            .unwrap(),
        );
        assert_ne!(OtelJsonProvider.contribution(&version), Contribution::Empty);
    }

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

    #[tokio::test]
    async fn rows_and_contributions_match_the_declared_recipe() {
        use crate::cache_identity::{Recipe, assert_golden, render_batches};
        use futures::StreamExt;

        // Two resources, an integer gauge, a valueless point, a sum, a corrupt
        // line, a repeated (time, metric) pair, and an empty request.
        let data = [
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"temp","gauge":{"dataPoints":[{"timeUnixNano":"1000000000","asDouble":20.5}]}},{"name":"humidity","gauge":{"dataPoints":[{"timeUnixNano":"1000000000","asInt":"65"}]}}]}]},{"scopeMetrics":[{"metrics":[{"name":"depth","gauge":{"dataPoints":[{"timeUnixNano":"1500000000","asDouble":44.5}]}}]}]}]}"#,
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"temp","gauge":{"dataPoints":[{"timeUnixNano":"2000000000","asDouble":21.0}]}},{"name":"pressure","gauge":{"dataPoints":[{"timeUnixNano":"2000000000"}]}},{"name":"runs","sum":{"dataPoints":[{"timeUnixNano":"2000000000","asDouble":3.0}],"aggregationTemporality":2,"isMonotonic":true}}]}]}]}"#,
            "not json",
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"temp","gauge":{"dataPoints":[{"timeUnixNano":"2000000000","asDouble":22.0}]}}]}]}]}"#,
            r#"{"resourceMetrics":[]}"#,
        ]
        .join("\n");
        let reader: Pin<Box<dyn AsyncRead + Send>> = Box::pin(Cursor::new(data));
        let url = Url::parse("oteljson:///golden.json").unwrap();
        let (_, stream) = OtelJsonProvider::new()
            .open_stream(reader, &url)
            .await
            .unwrap();
        let batches = stream
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let mut rendered = render_batches(&batches);

        let version = |fields: &[(&str, &str)]| tinyfs::FileVersionInfo {
            entry_type: tinyfs::EntryType::FilePhysicalSeries,
            version: 1,
            timestamp: 0,
            size: 23,
            blake3: None,
            extended_metadata: (!fields.is_empty()).then(|| {
                tinyfs::VersionMetadata::from_fields(
                    "sensor",
                    1,
                    fields
                        .iter()
                        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                        .collect(),
                )
                .unwrap()
            }),
            occurrence: 0,
        };
        let empty_proof =
            r#"{"watertown.oteljson.metric_points":"0","watertown.oteljson.point_time":"v2"}"#;
        let point_time = r#"{"watertown.oteljson.point_time":"v2","watertown.timestamp_column":"timeUnixNano","watertown.timestamp_unit":"nanoseconds"}"#;
        let attributes = tinyfs::version_metadata::ATTRIBUTES_KEY;
        for fields in [
            &[][..],
            &[(attributes, empty_proof)][..],
            &[
                (attributes, point_time),
                ("min_event_time", "1000000"),
                ("max_event_time", "2000000"),
            ][..],
            &[("min_event_time", "1000000"), ("max_event_time", "2000000")][..],
        ] {
            rendered.push_str(&format!(
                "{fields:?} -> {:?}\n",
                OtelJsonProvider.contribution(&version(fields))
            ));
        }
        assert_golden(Recipe::OtelJsonRows, &rendered);
    }
}

// Register the OtelJson provider
crate::register_format_provider!(scheme: "oteljson", provider: OtelJsonProvider::new);
