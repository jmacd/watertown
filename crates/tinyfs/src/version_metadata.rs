// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::{Error, Result};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;

/// The query-facing projection of a live record. Storage retains the exact
/// logical attribute bytes used to compute its identity.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VersionMetadata {
    pub min_event_time: Option<i64>,
    pub max_event_time: Option<i64>,
    pub collapsed_from: Option<i64>,
    pub collapsed_through: Option<i64>,
    pub attributes: Option<Value>,
    pub logical_leaf_hash: Option<String>,
    pub logical_count: Option<u64>,
    pub series_schema_fingerprint: Option<String>,
    pub other: BTreeMap<String, String>,
}

pub fn decode_attributes(file: impl Display, version: impl Display, json: &str) -> Result<Value> {
    let invalid = |detail: &str| {
        Error::Other(format!(
            "file {file} version {version}: invalid extended_attributes: {detail}"
        ))
    };
    let value = serde_json::from_str::<crate::unique_json::UniqueValue>(json)
        .map_err(|e| invalid(&e.to_string()))?
        .0;
    if !value.is_object() {
        return Err(invalid("expected a JSON object"));
    }
    for key in ["watertown.timestamp_column", "watertown.timestamp_unit"] {
        if value.get(key).is_some_and(|v| !v.is_string()) {
            return Err(invalid(&format!("{key} must be a string")));
        }
    }
    Ok(value)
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
                .remove("extended_attributes")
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
