// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::{Error, Result};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;
use std::sync::Arc;

mod canonical;
pub use canonical::encode_canonical_attributes;

pub const ATTRIBUTES_KEY: &str = "extended_attributes";
pub const TIMESTAMP_COLUMN: &str = "watertown.timestamp_column";
const TIMESTAMP_UNIT: &str = "watertown.timestamp_unit";
const OTLP_POINT_TIME: &str = "watertown.oteljson.point_time";
const OTLP_POINTS: &str = "watertown.oteljson.metric_points";
const GAUGE_COLUMNS: &str = "watertown.oteljson.gauge_columns";

/// A checked attribute object and its exact wire encoding. Cloning a version
/// listing shares the decoded fields and their bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogicalAttributes(Arc<AttributeObject>);

#[derive(Debug, PartialEq, Eq)]
struct AttributeObject {
    value: Value,
    json: String,
    legacy_tree_json: Option<String>,
}

impl Default for LogicalAttributes {
    fn default() -> Self {
        Self::from_value(serde_json::json!({})).expect("empty attribute object")
    }
}

impl LogicalAttributes {
    pub fn from_value(value: Value) -> Result<Self> {
        Self::new(value, None)
    }

    fn new(value: Value, stored: Option<&str>) -> Result<Self> {
        let json = canonical::object(&value).map_err(Error::Other)?;
        for key in [TIMESTAMP_COLUMN, TIMESTAMP_UNIT] {
            if value.get(key).is_some_and(|v| !v.is_string()) {
                return Err(Error::Other(format!("{key} must be a string")));
            }
        }
        if value.get(OTLP_POINT_TIME).and_then(Value::as_str) == Some("v2")
            && let Some(columns) = value.get(GAUGE_COLUMNS)
            && !columns
                .as_array()
                .is_some_and(|a| a.iter().all(Value::is_string))
        {
            return Err(Error::Other(format!(
                "{GAUGE_COLUMNS} must be an array of strings"
            )));
        }
        // The original tree format sorted flat string maps but hashed other
        // objects verbatim. Keep those bytes only when the encodings differ.
        let legacy_tree_json = stored
            .filter(|s| {
                *s != json
                    && value
                        .as_object()
                        .is_some_and(|o| o.values().any(|v| !v.is_string()))
            })
            .map(str::to_owned);
        Ok(Self(Arc::new(AttributeObject {
            value,
            json,
            legacy_tree_json,
        })))
    }

    pub fn parse(json: &[u8]) -> Result<Self> {
        let stored = std::str::from_utf8(json)
            .map_err(|e| Error::Other(format!("invalid logical attributes UTF-8: {e}")))?;
        let value = serde_json::from_str::<crate::unique_json::UniqueValue>(stored)
            .map_err(|e| Error::Other(format!("invalid logical attributes JSON: {e}")))?
            .0;
        Self::new(value, Some(stored))
    }

    pub fn from_canonical(bytes: &[u8]) -> Result<Self> {
        let attrs = Self::parse(bytes)?;
        if attrs.as_json().as_bytes() != bytes {
            return Err(Error::Other(
                "logical attributes bytes are not canonical JSON".into(),
            ));
        }
        Ok(attrs)
    }

    #[must_use]
    pub fn as_json(&self) -> &str {
        &self.0.json
    }
    #[must_use]
    pub fn as_tree_json(&self) -> &str {
        self.0
            .legacy_tree_json
            .as_deref()
            .unwrap_or_else(|| self.as_json())
    }
    #[must_use]
    pub fn as_value(&self) -> &Value {
        &self.0.value
    }
    #[must_use]
    pub fn timestamp_column(&self) -> Option<&str> {
        self.as_value().get(TIMESTAMP_COLUMN)?.as_str()
    }
    #[must_use]
    pub fn timestamp_unit(&self) -> Option<&str> {
        self.as_value().get(TIMESTAMP_UNIT)?.as_str()
    }

    #[must_use]
    pub fn for_timestamp(column: &str, unit: Option<&str>) -> Self {
        let mut v = serde_json::json!({(TIMESTAMP_COLUMN):column});
        if let Some(unit) = unit {
            v[TIMESTAMP_UNIT] = unit.into();
        }
        Self::from_value(v).expect("timestamp metadata contains only strings")
    }
    #[must_use]
    pub fn otlp_empty() -> Self {
        Self::from_value(serde_json::json!({(OTLP_POINTS):"0",(OTLP_POINT_TIME):"v2"}))
            .expect("static OTLP empty proof")
    }
    #[must_use]
    pub fn otlp_points(columns: Option<&std::collections::BTreeSet<String>>) -> Self {
        let mut value = serde_json::json!({(TIMESTAMP_COLUMN):"timeUnixNano",(TIMESTAMP_UNIT):"nanoseconds",(OTLP_POINT_TIME):"v2"});
        if let Some(columns) = columns {
            value[GAUGE_COLUMNS] = serde_json::json!(columns);
        }
        Self::from_value(value).expect("OTLP proof contains only strings and column names")
    }
    #[must_use]
    pub fn has_point_time_axis(&self) -> bool {
        self.timestamp_column() == Some("timeUnixNano")
            && self.timestamp_unit() == Some("nanoseconds")
            && self.as_value()[OTLP_POINT_TIME] == "v2"
    }
    #[must_use]
    pub fn gauge_columns(&self) -> Option<impl Iterator<Item = &str>> {
        if !self.has_point_time_axis() {
            return None;
        }
        Some(
            self.as_value()
                .get(GAUGE_COLUMNS)?
                .as_array()?
                .iter()
                .map(|v| v.as_str().expect("checked gauge column")),
        )
    }
    fn is_empty_proof(&self) -> bool {
        self.as_value().as_object().is_some_and(|o| o.len() == 2)
            && self.as_value()[OTLP_POINT_TIME] == "v2"
            && self.as_value()[OTLP_POINTS] == "0"
    }
}

/// The rows one live version adds to a query. Each bound is an event time the
/// version's writer recorded; a missing bound leaves that side unknown, which
/// must never drop data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Contribution {
    /// Proven to add no rows.
    Empty,
    Rows {
        min_event_time: Option<i64>,
        max_event_time: Option<i64>,
    },
}

impl Contribution {
    pub const UNKNOWN: Self = Self::Rows {
        min_event_time: None,
        max_event_time: None,
    };

    /// Both event-time bounds, when the version recorded both.
    #[must_use]
    pub fn range(self) -> Option<(i64, i64)> {
        match self {
            Self::Rows {
                min_event_time: Some(lo),
                max_event_time: Some(hi),
            } => Some((lo, hi)),
            _ => None,
        }
    }

    #[must_use]
    pub fn max_event_time(self) -> Option<i64> {
        match self {
            Self::Rows { max_event_time, .. } => max_event_time,
            Self::Empty => None,
        }
    }
}

impl crate::FileVersionInfo {
    /// A legacy table has no identity triple. A partial triple is a damaged
    /// native record, never permission to treat the table as legacy.
    pub fn table_leaf(&self, id: crate::FileID) -> Result<Option<crate::RecordedLeaf<&str>>> {
        let Some(metadata) = self.extended_metadata.as_ref() else {
            return Ok(None);
        };
        let (hash, count, fingerprint) = match (
            metadata.logical_leaf_hash.as_deref(),
            metadata.logical_count,
            metadata.series_schema_fingerprint.as_deref(),
        ) {
            (None, None, None) => return Ok(None),
            (Some(hash), Some(count), Some(schema)) if count > 0 => (hash, count, schema),
            _ => {
                return Err(Error::Other(format!(
                    "table {id} record {} has incomplete native-v2 logical leaf metadata",
                    self.record_name()
                )));
            }
        };
        for (field, value) in [
            ("logical leaf hash", hash),
            ("series schema fingerprint", fingerprint),
        ] {
            if value.len() != 64
                || !value
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(Error::Other(format!(
                    "table {id} record {} has invalid {field} {value:?}",
                    self.record_name()
                )));
            }
        }
        Ok(Some(crate::RecordedLeaf {
            id: hash,
            count,
            schema: Some(fingerprint),
            range: crate::RecordedRange {
                min: metadata.min_event_time,
                max: metadata.max_event_time,
            },
        }))
    }

    /// The bounds storage recorded for this version, taken as its rows' range.
    #[must_use]
    pub fn recorded_contribution(&self) -> Contribution {
        let (min_event_time, max_event_time) = self.event_times();
        Contribution::Rows {
            min_event_time,
            max_event_time,
        }
    }

    /// OTLP's proofs: recorded bounds index raw JSON fields, and only the
    /// declared point-time axis proves the range of the pivoted rows.
    #[must_use]
    pub fn otlp_contribution(&self) -> Contribution {
        match (self.attributes(), self.event_times()) {
            (Some(attrs), (None, None))
                if self.entry_type == crate::EntryType::FilePhysicalSeries
                    && attrs.is_empty_proof() =>
            {
                Contribution::Empty
            }
            (Some(attrs), (Some(lo), Some(hi))) if attrs.has_point_time_axis() => {
                Contribution::Rows {
                    min_event_time: Some(lo),
                    max_event_time: Some(hi),
                }
            }
            _ => Contribution::UNKNOWN,
        }
    }

    /// The version number a bounded read compares with `version_gt`: the
    /// newest version a merged row covers, as the series byte reader uses.
    #[must_use]
    pub fn read_watermark(&self) -> i64 {
        self.extended_metadata
            .as_ref()
            .and_then(|m| m.collapsed_through)
            .unwrap_or(self.version as i64)
    }
}

/// The query-facing projection of a live record. Storage retains the exact
/// logical attribute bytes used to compute its identity.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VersionMetadata {
    pub min_event_time: Option<i64>,
    pub max_event_time: Option<i64>,
    pub collapsed_from: Option<i64>,
    pub collapsed_through: Option<i64>,
    pub attributes: Option<LogicalAttributes>,
    pub logical_leaf_hash: Option<String>,
    pub logical_count: Option<u64>,
    pub series_schema_fingerprint: Option<String>,
    pub other: BTreeMap<String, String>,
}

pub fn decode_attributes(
    file: impl Display,
    version: impl Display,
    json: &str,
) -> Result<LogicalAttributes> {
    LogicalAttributes::parse(json.as_bytes()).map_err(|e| {
        Error::Other(format!(
            "file {file} version {version}: invalid {ATTRIBUTES_KEY}: {e}"
        ))
    })
}

impl VersionMetadata {
    pub fn from_fields(
        file: impl Display,
        version: u64,
        mut fields: HashMap<String, String>,
    ) -> Result<Self> {
        let invalid = |key: &str, raw: &str| {
            Error::Other(format!(
                "file {file} version {version}: invalid {key} {raw:?}"
            ))
        };
        let mut number = |name| {
            fields
                .remove(name)
                .map(|s| s.parse::<i64>().map_err(|_| invalid(name, &s)))
                .transpose()
        };
        let min_event_time = number("min_event_time")?;
        let max_event_time = number("max_event_time")?;
        Self {
            min_event_time,
            max_event_time,
            collapsed_from: number("collapsed_from")?,
            collapsed_through: number("collapsed_through")?,
            attributes: fields
                .remove(ATTRIBUTES_KEY)
                .map(|s| decode_attributes(&file, version, &s))
                .transpose()?,
            logical_count: fields
                .remove("logical_count")
                .map(|s| s.parse().map_err(|_| invalid("logical_count", &s)))
                .transpose()?,
            logical_leaf_hash: fields.remove("logical_leaf_hash"),
            series_schema_fingerprint: fields.remove("series_schema_fingerprint"),
            other: fields.into_iter().collect(),
        }
        .checked(file, version)
    }

    pub fn checked(self, file: impl Display, version: impl Display) -> Result<Self> {
        if let (Some(lo), Some(hi)) = (self.min_event_time, self.max_event_time)
            && lo > hi
        {
            return Err(Error::Other(format!(
                "file {file} version {version}: min_event_time {lo} exceeds max_event_time {hi}"
            )));
        }
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_tree_and_canonical_leaf_keep_their_distinct_encodings() {
        let raw = r#"{ "b":[2,1], "a":null }"#;
        let attrs = LogicalAttributes::parse(raw.as_bytes()).unwrap();
        assert_eq!(attrs.as_tree_json(), raw);
        assert_eq!(attrs.as_json(), r#"{"a":null,"b":[2,1]}"#);
        assert!(LogicalAttributes::from_canonical(raw.as_bytes()).is_err());
        let flat = LogicalAttributes::parse(br#"{ "b":"2", "a":"1" }"#).unwrap();
        assert_eq!(flat.as_tree_json(), r#"{"a":"1","b":"2"}"#);
    }

    #[test]
    fn malformed_fields_name_the_record_instead_of_becoming_unknown() {
        for (key, raw) in [
            ("max_event_time", "not a time"),
            ("collapsed_through", "3.5"),
            (
                "extended_attributes",
                r#"{"watertown.timestamp_column":12}"#,
            ),
            ("extended_attributes", r#"{"unit":"a","unit":"b"}"#),
        ] {
            let fields = HashMap::from([(key.to_owned(), raw.to_owned())]);
            let err = VersionMetadata::from_fields("/sensor", 12, fields)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("/sensor version 12") && err.contains(key),
                "{err}"
            );
        }
        let legacy = VersionMetadata::from_fields("/sensor", 12, HashMap::new()).unwrap();
        assert_eq!(
            (
                legacy.min_event_time,
                legacy.max_event_time,
                legacy.attributes
            ),
            (None, None, None)
        );
    }
}
