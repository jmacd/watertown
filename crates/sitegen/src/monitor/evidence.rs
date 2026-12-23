// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::{Accumulation, AlignmentConfig, PredicateConfig, Sample};
use chrono::{DateTime, Utc};
use serde::Serialize;

#[derive(Debug, Default, Serialize)]
pub(super) struct Evidence {
    pub series: Vec<Series>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub freshness: Option<Freshness>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score_bands: Option<ScoreBands>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub condition: Option<Condition>,
}

#[derive(Debug, Serialize)]
pub(super) struct Freshness {
    pub column: String,
    pub window_seconds: u64,
    pub sample_count: usize,
    pub latest: Option<Sample>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub points: Vec<Sample>,
}

impl Freshness {
    pub fn new(column: &str, window_seconds: u64, samples: &[Sample]) -> Self {
        Self {
            column: column.to_owned(),
            window_seconds,
            sample_count: samples.len(),
            latest: samples.last().copied(),
            points: Vec::new(),
        }
    }
}

#[derive(Debug, Serialize)]
pub(super) struct ScoreBands {
    pub good_max: f64,
    pub watch_max: f64,
    pub concern_max: f64,
}

#[derive(Debug, Serialize)]
pub(super) struct Condition {
    pub predicate: PredicateConfig,
    pub alignment: AlignmentConfig,
    pub accumulation: Accumulation,
    pub latest_at: Option<DateTime<Utc>>,
    pub active_interval_count: usize,
}

#[derive(Debug, Serialize)]
pub(super) struct Series {
    pub column: String,
    sample_count: usize,
    latest: Option<Sample>,
    minimum: Option<Sample>,
    maximum: Option<Sample>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub below_threshold_count: Option<usize>,
    downsampled: bool,
    points: Vec<Sample>,
}

impl Series {
    pub fn new(column: &str, samples: &[Sample], threshold: Option<f64>) -> Self {
        let points = display_points(samples);
        Self {
            column: column.to_owned(),
            sample_count: samples.len(),
            latest: samples.last().copied(),
            minimum: samples
                .iter()
                .min_by(|a, b| a.value.total_cmp(&b.value))
                .copied(),
            maximum: samples
                .iter()
                .max_by(|a, b| a.value.total_cmp(&b.value))
                .copied(),
            below_threshold_count: threshold
                .map(|limit| samples.iter().filter(|sample| sample.value < limit).count()),
            downsampled: points.len() < samples.len(),
            points,
        }
    }
}

impl Evidence {
    pub fn single(column: &str, samples: &[Sample], threshold: Option<f64>) -> Self {
        Self {
            series: vec![Series::new(column, samples, threshold)],
            ..Self::default()
        }
    }
}

// Keep real timestamps, including both sides of a brief excursion. Leave
// empty time buckets empty; the evaluator always uses the original samples.
pub(super) fn display_points(samples: &[Sample]) -> Vec<Sample> {
    const MAX_POINTS: usize = 120;
    if samples.len() <= MAX_POINTS {
        return samples.to_vec();
    }
    let mut points = Vec::with_capacity(MAX_POINTS);
    let first = samples[0];
    let last = samples[samples.len() - 1];
    points.push(first);
    let buckets = (MAX_POINTS - 2) as i64 / 2;
    let width = (last.timestamp - first.timestamp).num_milliseconds() / buckets + 1;
    let bucket = |s: &Sample| (s.timestamp - first.timestamp).num_milliseconds() / width;
    for group in samples[1..samples.len() - 1].chunk_by(|a, b| bucket(a) == bucket(b)) {
        let mut low = 0;
        let mut high = 0;
        for (i, sample) in group.iter().enumerate() {
            if sample.value < group[low].value {
                low = i;
            }
            if sample.value >= group[high].value {
                high = i;
            }
        }
        points.push(group[low.min(high)]);
        if low != high {
            points.push(group[low.max(high)]);
        }
    }
    points.push(last);
    points
}
