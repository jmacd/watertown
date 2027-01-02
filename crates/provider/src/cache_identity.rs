// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Identity of cached derived output.
//!
//! Every reader or recipe whose output Watertown caches is one [`Recipe`].
//! Its identity is its name and the blake3 hash of its output on a fixed
//! fixture, recorded in the table below. A golden test beside the reader
//! renders that output and compares it with the recorded hash. A change in
//! output fails CI until the hash is updated, and the updated hash changes
//! every cache key the identity enters, so rows computed under the old
//! meaning are never reused.
//!
//! A golden covers what its fixture exercises. A reader change that its
//! fixture cannot observe needs a fixture that can.

macro_rules! recipes {
    ($($(#[$doc:meta])* $variant:ident => $name:literal, $golden:literal;)*) => {
        /// A reader or recipe whose output is cached under derived keys.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Recipe {
            $($(#[$doc])* $variant,)*
        }

        impl Recipe {
            #[cfg(test)]
            pub(crate) const ALL: &'static [Self] = &[$(Self::$variant,)*];

            #[must_use]
            pub const fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name,)*
                }
            }

            #[must_use]
            pub(crate) const fn golden(self) -> &'static str {
                match self {
                    $(Self::$variant => $golden,)*
                }
            }

            /// The name and golden hash; the only version a cache key carries.
            #[must_use]
            pub const fn identity(self) -> &'static str {
                match self {
                    $(Self::$variant => concat!($name, "@", $golden),)*
                }
            }
        }
    };
}

recipes! {
    /// Native table footer evidence by event-time column.
    EventTimeIndex => "event-time-footers",
        "a98eb75484319e5046bcfbb2947d71e074c1399cdc7f36bcd41cb56f1ecb7ccc";
    /// Alert condition and evaluator health folded from committed transitions.
    AlertTransitions => "alert-transitions",
        "46d1be22df6e1bacb02e23fa7a380c96782b40193f5fb9f52016151a40d78938";
    /// The oteljson per-file pivot and the contribution proofs used to prune it.
    OtelJsonRows => "oteljson-rows",
        "ed4193fde33a3ffb81d2c54843ca0b1aa414acc9dec6b63e841d13db661b426d";
    /// The jsonlogs proof that every row lies within a version's recorded
    /// microsecond bounds.
    JsonlogsMicrosProof => "jsonlogs-micros-proof",
        "8fc7826b857faa96597cf149bc322d86ace3a845fb6ce8da589b43397b997ef1";
    /// The pump-state classifier.
    PumpState => "pump-state",
        "b8404c6623e814e4aeb5143b52b1f34df7be5c15ecd62e5bc6db0b200eae15e8";
    /// Timestamp-local SQL derivation.
    SqlDerived => "timestamp-local-sql",
        "c8f4b62e601aa14a4e9e5247581566df33a306670a3cd6eabf473d9e5c812f43";
    /// The timeseries pivot.
    TimeseriesPivot => "timeseries-pivot",
        "dda147962b867f9b6c03bc3003dddeb95f0deec9ff6ec25034f2417068305511";
    /// The timeseries join.
    TimeseriesJoin => "timeseries-join",
        "80b98e5853792af86f4fb464b03ee52ab204bb5d6aa0011d803b2c53ddceb980";
    /// Temporal reduction: its output, segment layout, schema and source
    /// caches, and captured partitions.
    TemporalReduce => "temporal-reduce",
        "c050e47bb95f967925edf438266aac3da8e799a22575f3ce4d42ba2fdde7b496";
}

impl Recipe {
    /// A hasher whose output is keyed by this recipe's identity.
    #[must_use]
    pub(crate) fn hasher(self) -> blake3::Hasher {
        let identity = self.identity().as_bytes();
        let mut hasher = blake3::Hasher::new();
        _ = hasher.update(&(identity.len() as u64).to_le_bytes());
        _ = hasher.update(identity);
        hasher
    }
}

/// Fail unless `rendered` hashes to the recipe's recorded golden. The
/// failure message carries the hash to record when the change is intended.
pub fn assert_golden(recipe: Recipe, rendered: &str) {
    let actual = blake3::hash(rendered.as_bytes()).to_hex();
    assert!(
        actual.as_str() == recipe.golden(),
        "{recipe:?} output changed: if intended, record golden \"{actual}\" for {recipe:?} \
         in crates/provider/src/cache_identity.rs\nrendered output:\n{rendered}"
    );
}

/// Render batches independently of batch boundaries and row order: the
/// schema, then one sorted line per row.
#[cfg(test)]
pub(crate) fn render_batches(batches: &[arrow::record_batch::RecordBatch]) -> String {
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    use std::fmt::Write;

    let mut out = String::new();
    if let Some(batch) = batches.first() {
        for field in batch.schema().fields() {
            let _ = writeln!(
                out,
                "{}: {} nullable={}",
                field.name(),
                field.data_type(),
                field.is_nullable()
            );
        }
    }
    let options = FormatOptions::default().with_null("null");
    let mut rows = Vec::new();
    for batch in batches {
        let formatters = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()
            .expect("arrow columns are displayable");
        for row in 0..batch.num_rows() {
            rows.push(
                formatters
                    .iter()
                    .map(|formatter| formatter.value(row).to_string())
                    .collect::<Vec<_>>()
                    .join(" | "),
            );
        }
    }
    rows.sort();
    for row in rows {
        out.push_str(&row);
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_recipe_has_a_distinct_name_and_a_recorded_golden() {
        let mut names = std::collections::BTreeSet::new();
        for recipe in Recipe::ALL {
            assert!(names.insert(recipe.name()), "{recipe:?} repeats a name");
            let golden = recipe.golden();
            assert!(
                golden.len() == 64 && golden.bytes().all(|b| b.is_ascii_hexdigit()),
                "{recipe:?} has no recorded golden; its golden test prints the hash to record"
            );
        }
    }
}
