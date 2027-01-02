// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Index validated snapshot members in append order without reordering them.

use super::{Bound, QueryBounds, TimeInterval};
use crate::plans::join::exact_event_time_filter;
use crate::snapshot::{
    ChunkDescriptor, DatasetSnapshot, EventTimeContract, validate_chunk_schema, validate_event_time,
};
use arrow::array::{Int64Array, RecordBatch};
use arrow::compute::{cast, concat_batches, filter_record_batch, kernels::cmp::eq, max};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use series_core::Frontier;
use std::collections::BinaryHeap;
use std::sync::Arc;

/// A conservative range and the address of the subtree it describes.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct RangeNode<T> {
    pub range: Option<TimeInterval>,
    pub address: T,
}

/// Both resident nodes and immutable pages use this tree. Only the operation
/// that stores a pair of children depends on the representation.
#[derive(Debug, Serialize, Deserialize)]
pub struct RangeTree<T>(Frontier<RangeNode<T>>);

impl<T> Default for RangeTree<T> {
    fn default() -> Self {
        Self(Frontier::default())
    }
}

impl<T: Clone> RangeTree<T> {
    #[must_use]
    pub fn count(&self) -> u64 {
        self.0.count()
    }

    #[must_use]
    pub fn roots(&self) -> &[RangeNode<T>] {
        self.0.roots()
    }

    #[must_use]
    pub fn into_roots(self) -> Vec<RangeNode<T>> {
        self.0.into_roots()
    }

    pub fn append(
        &mut self,
        leaf: RangeNode<T>,
        mut store: impl FnMut([RangeNode<T>; 2]) -> Result<T, String>,
    ) -> Result<(), String> {
        self.0.append(leaf, |left, right| {
            Ok(RangeNode {
                range: TimeInterval::cover(left.range, right.range),
                address: store([left.clone(), right])?,
            })
        })
    }
}

#[derive(Debug, Default)]
pub(crate) struct RangeIndex {
    nodes: Vec<Entry>,
    tree: RangeTree<usize>,
}

#[derive(Debug)]
enum Entry {
    Version(usize),
    Children([RangeNode<usize>; 2]),
}

impl RangeIndex {
    pub(crate) fn new(chunks: &[ChunkDescriptor]) -> Self {
        let mut index = Self::default();
        for (position, chunk) in chunks.iter().enumerate() {
            index.append(position, chunk);
        }
        index
    }

    fn append(&mut self, position: usize, chunk: &ChunkDescriptor) {
        if chunk.logical_count() == 0 {
            return;
        }
        let leaf = RangeNode {
            range: chunk.event_time_bounds(),
            address: self.nodes.len(),
        };
        self.nodes.push(Entry::Version(position));
        self.tree
            .append(leaf, |children| {
                self.nodes.push(Entry::Children(children));
                Ok(self.nodes.len() - 1)
            })
            .expect("a slice of chunks fits in the range frontier");
    }

    fn search<'a>(&'a self, chunks: &'a [ChunkDescriptor], bounds: QueryBounds) -> Search<'a> {
        let mut search = Search {
            nodes: &self.nodes,
            chunks,
            queue: RangeQueue::new(bounds),
        };
        for &root in self.tree.roots() {
            search.consider(root);
        }
        search
    }

    pub(crate) async fn latest_rows(
        &self,
        snapshot: &DatasetSnapshot,
        session: &SessionContext,
        contract: &EventTimeContract,
        window: Option<TimeInterval>,
    ) -> Result<RecordBatch> {
        let bounds = QueryBounds::inclusive(window);
        let (_, winners) = self
            .search(snapshot.chunks(), bounds)
            .latest(async |chunk| {
                read_latest(snapshot.schema(), session, contract, window, chunk).await
            })
            .await?;
        Ok(concat_batches(snapshot.schema(), winners.iter().flatten())?)
    }
}

async fn read_latest(
    schema: &SchemaRef,
    session: &SessionContext,
    contract: &EventTimeContract,
    window: Option<TimeInterval>,
    chunk: &ChunkDescriptor,
) -> Result<Option<(i64, Vec<RecordBatch>)>> {
    let column = contract.column();
    // Keep the logical schema even if the winning chunk predates some columns.
    let single = DatasetSnapshot::try_new(
        chunk.chunk_id(),
        Arc::clone(schema),
        vec![chunk.clone()],
        Some(contract.clone()),
        crate::overlap::OverlapPolicy::PreserveAll,
    )?;
    let mut frame = session.read_table(single.table_provider()?)?;
    if let Some(range) = window {
        let field = schema.field_with_name(column)?;
        frame = exact_event_time_filter(frame, column, range, field.data_type())?;
    }
    let mut stream = frame.execute_stream().await?;
    let mut best = None;
    let mut rows = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        let time = batch.column_by_name(column).ok_or_else(|| {
            DataFusionError::Execution(format!("missing event-time column '{column}'"))
        })?;
        let values = cast(time, &DataType::Int64)?;
        let times = values
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("cast to Int64");
        let Some(time) = max(times) else { continue };
        if best.is_some_and(|prior| time < prior) {
            continue;
        }
        if best != Some(time) {
            rows.clear();
            best = Some(time);
        }
        let mask = eq(times, &Int64Array::new_scalar(time))?;
        rows.push(filter_record_batch(&batch, &mask)?);
    }
    Ok(best.map(|time| (time, rows)))
}

impl QueryBounds {
    fn inclusive(window: Option<TimeInterval>) -> Self {
        let inclusive = |value| {
            Some(Bound {
                value,
                inclusive: true,
            })
        };
        window.map_or_else(Self::default, |range| Self {
            lower: inclusive(range.min()),
            upper: inclusive(range.max()),
        })
    }
}

/// Best-first traversal shared by resident and paged range trees.
struct RangeQueue {
    bounds: QueryBounds,
    candidates: BinaryHeap<(i64, usize)>,
    summaries_examined: usize,
}

impl RangeQueue {
    fn new(bounds: QueryBounds) -> Self {
        Self {
            bounds,
            candidates: BinaryHeap::new(),
            summaries_examined: 0,
        }
    }

    fn consider(&mut self, index: usize, range: Option<TimeInterval>) -> bool {
        self.summaries_examined += 1;
        if range.is_some_and(|r| !self.bounds.retains(r)) {
            return false;
        }
        self.candidates
            .push((range.map_or(i64::MAX, TimeInterval::max), index));
        true
    }

    /// Only a matching row may establish a cutoff. Keep every possible tie.
    fn next_candidate(&mut self, best: Option<i64>) -> Option<usize> {
        let (upper, index) = self.candidates.pop()?;
        best.is_none_or(|time| upper >= time).then_some(index)
    }
}

struct Winners<T> {
    best: Option<i64>,
    versions: Vec<(u64, T)>,
}

impl<T> Winners<T> {
    fn new() -> Self {
        Self {
            best: None,
            versions: Vec::new(),
        }
    }

    fn record(
        &mut self,
        bounds: QueryBounds,
        chunk: &ChunkDescriptor,
        time: i64,
        value: T,
    ) -> Result<()> {
        let sequence = chunk.sequence();
        if chunk
            .event_time_bounds()
            .is_some_and(|r| time < r.min() || time > r.max())
            || !bounds.retains(TimeInterval::try_new(time, time)?)
        {
            return Err(DataFusionError::Execution(format!(
                "version {sequence} returned time {time} outside its candidate range"
            )));
        }
        if self.best.is_none_or(|prior| time > prior) {
            self.versions.clear();
            self.best = Some(time);
        }
        if self.best == Some(time) {
            self.versions.push((sequence, value));
        }
        Ok(())
    }

    fn finish(mut self) -> (Option<i64>, Vec<T>) {
        self.versions
            .sort_unstable_by_key(|(sequence, _)| *sequence);
        (
            self.best,
            self.versions.into_iter().map(|(_, value)| value).collect(),
        )
    }
}

/// Drive a preserve-all query over a paged index. The caller supplies ranges
/// and expands candidates; only reading a row can advance the cutoff.
pub struct LatestRows<'a, T> {
    schema: SchemaRef,
    contract: EventTimeContract,
    session: &'a SessionContext,
    window: Option<TimeInterval>,
    queue: RangeQueue,
    entries: Vec<Option<T>>,
    winners: Winners<Vec<RecordBatch>>,
}

impl<'a, T> LatestRows<'a, T> {
    pub fn new(
        session: &'a SessionContext,
        schema: SchemaRef,
        contract: EventTimeContract,
        member_schemas: &[SchemaRef],
        window: Option<TimeInterval>,
    ) -> Result<Self> {
        validate_event_time(&schema, Some(&contract))?;
        for (index, fields) in member_schemas.iter().enumerate() {
            validate_chunk_schema(&schema, fields, &format!("schema {index}"), Some(&contract))?;
        }
        Ok(Self {
            schema,
            contract,
            session,
            window,
            queue: RangeQueue::new(QueryBounds::inclusive(window)),
            entries: Vec::new(),
            winners: Winners::new(),
        })
    }

    pub fn consider(&mut self, entry: T, range: Option<TimeInterval>) {
        if self.queue.consider(self.entries.len(), range) {
            self.entries.push(Some(entry));
        }
    }

    pub fn next_candidate(&mut self) -> Option<T> {
        let index = self.queue.next_candidate(self.winners.best)?;
        Some(self.entries[index].take().expect("queued once"))
    }

    pub async fn read(&mut self, chunk: &ChunkDescriptor) -> Result<()> {
        if let Some((time, rows)) = read_latest(
            &self.schema,
            self.session,
            &self.contract,
            self.window,
            chunk,
        )
        .await?
        {
            self.winners.record(self.queue.bounds, chunk, time, rows)?;
        }
        Ok(())
    }

    pub fn finish(self) -> Result<RecordBatch> {
        let (_, winners) = self.winners.finish();
        Ok(concat_batches(&self.schema, winners.iter().flatten())?)
    }
}

struct Search<'a> {
    nodes: &'a [Entry],
    chunks: &'a [ChunkDescriptor],
    queue: RangeQueue,
}

impl<'a> Search<'a> {
    fn consider(&mut self, node: RangeNode<usize>) {
        _ = self.queue.consider(node.address, node.range);
    }

    fn next_candidate(&mut self, best: Option<i64>) -> Option<&'a ChunkDescriptor> {
        while let Some(index) = self.queue.next_candidate(best) {
            match self.nodes[index] {
                Entry::Version(position) => return Some(&self.chunks[position]),
                Entry::Children([left, right]) => {
                    self.consider(left);
                    self.consider(right);
                }
            }
        }
        None
    }

    // Only an actual matching row can establish the cutoff. Keep every
    // version tied at the maximum for the caller's row-identity policy.
    async fn latest<T>(
        &mut self,
        mut read: impl AsyncFnMut(&'a ChunkDescriptor) -> Result<Option<(i64, T)>>,
    ) -> Result<(Option<i64>, Vec<T>)> {
        let mut winners = Winners::new();
        while let Some(chunk) = self.next_candidate(winners.best) {
            let Some((time, value)) = read(chunk).await? else {
                continue;
            };
            winners.record(self.queue.bounds, chunk, time, value)?;
        }
        Ok(winners.finish())
    }

    // Candidates arrive by descending upper endpoint. A gap below the
    // current component separates it from every remaining version.
    #[cfg(test)]
    fn merge_groups(&mut self) -> Vec<Vec<u64>> {
        let mut groups: Vec<(i64, Vec<u64>)> = Vec::new();
        while let Some(chunk) = self.next_candidate(None) {
            let sequence = chunk.sequence();
            let range = chunk.event_time_bounds();
            let lo = range.map_or(i64::MIN, TimeInterval::min);
            let hi = range.map_or(i64::MAX, TimeInterval::max);
            match groups.last_mut() {
                Some((start, members)) if hi >= *start => {
                    *start = (*start).min(lo);
                    members.push(sequence);
                }
                _ => groups.push((lo, vec![sequence])),
            }
        }
        groups
            .into_iter()
            .rev()
            .map(|(_, mut members)| {
                members.sort_unstable();
                members
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::statistics::event_time_bounds;
    use crate::testkit::FoundationFixture;
    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::{col, lit};
    use std::sync::Arc;

    fn fixture() -> FoundationFixture {
        FoundationFixture::new(Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Int64,
            false,
        )])))
    }

    #[tokio::test]
    async fn latest_reads_only_competitive_parquet_objects_after_filtering() -> Result<()> {
        let fixture = fixture();
        let data = [
            ("a.parquet", vec![0, 5]),
            ("b.parquet", vec![6, 10]),
            ("c.parquet", vec![15, 8]),
        ];
        let mut descriptors = Vec::new();
        for (name, times) in &data {
            let batch = RecordBatch::try_from_iter([(
                "ts",
                Arc::new(Int64Array::from(times.clone())) as arrow::array::ArrayRef,
            )])?;
            _ = fixture.put_parquet(name, &[batch], 2).await?;
            let lo = *times.iter().min().expect("nonempty");
            let hi = *times.iter().max().expect("nonempty");
            descriptors.push((
                *name,
                times.len() as u64,
                Some(TimeInterval::try_new(lo, hi)?),
            ));
        }
        let snapshot = fixture.timeseries_snapshot("all", "ts", &descriptors)?;
        let unindexed = fixture.snapshot(
            "reference",
            &[("a.parquet", 2), ("b.parquet", 2), ("c.parquet", 2)],
        )?;
        let index = RangeIndex::new(snapshot.chunks());
        assert_eq!(
            index
                .search(snapshot.chunks(), QueryBounds::default())
                .merge_groups(),
            [vec![0], vec![1, 2]]
        );
        for (before, expected_files) in [
            (16_i64, vec!["c.parquet"]),
            (12, vec!["b.parquet", "c.parquet"]),
            (8, vec!["b.parquet"]),
            (0, vec![]),
        ] {
            let filter = col("ts").lt(lit(before));
            let context = fixture.context()?;
            fixture.metrics().reset();
            let latest = snapshot
                .latest_by_event_time(&context, Some(TimeInterval::try_new(i64::MIN, before - 1)?))
                .await?;
            assert_eq!(
                fixture.metrics().snapshot().opened_objects,
                expected_files.into_iter().map(str::to_owned).collect()
            );
            let reference = context
                .read_table(unindexed.table_provider()?)?
                .filter(filter)?
                .sort(vec![col("ts").sort(false, false)])?
                .limit(0, Some(1))?
                .collect()
                .await?;
            assert_eq!(latest, concat_batches(snapshot.schema(), &reference)?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn latest_preserves_tied_rows_native_precision_and_historical_columns() -> Result<()> {
        use crate::overlap::OverlapPolicy;
        use crate::snapshot::EventTimeContract;
        use arrow::array::{ArrayRef, TimestampNanosecondArray};

        let times =
            |values: Vec<Option<i64>>| Arc::new(TimestampNanosecondArray::from(values)) as ArrayRef;
        let old = RecordBatch::try_from_iter([
            ("ts", times(vec![Some(-1100), None, Some(-1100)])),
            (
                "old",
                Arc::new(Int64Array::from(vec![Some(1), None, Some(2)])) as ArrayRef,
            ),
        ])?;
        let newer = RecordBatch::try_from_iter([("ts", times(vec![Some(-1099), Some(-1100)]))])?;
        let late = RecordBatch::try_from_iter([("ts", times(vec![Some(-1400)]))])?;
        let fixture = FoundationFixture::new(old.schema());
        let mut chunks = Vec::new();
        for (name, batch, range) in [
            ("old.parquet", &old, None),
            (
                "newer.parquet",
                &newer,
                Some(TimeInterval::try_new(-1100, -1099)?),
            ),
            (
                "late.parquet",
                &late,
                Some(TimeInterval::try_new(-1400, -1400)?),
            ),
        ] {
            _ = fixture
                .put_parquet(name, std::slice::from_ref(batch), 1)
                .await?;
            chunks.push(ChunkDescriptor::new(
                name,
                chunks.len() as u64,
                fixture.object_descriptor(name)?,
                batch.schema(),
                batch.num_rows() as u64,
                range,
            ));
        }
        let snapshot = DatasetSnapshot::try_new(
            "ties",
            old.schema(),
            chunks,
            Some(EventTimeContract::new("ts")),
            OverlapPolicy::PreserveAll,
        )?;
        let session = fixture.context()?;
        let latest = snapshot.latest_by_event_time(&session, None).await?;
        assert_eq!(latest.num_rows(), 1);
        assert_eq!(latest.column(0), &times(vec![Some(-1099)]));
        assert_eq!(latest.column(1).null_count(), 1);

        let tied = snapshot
            .latest_by_event_time(&session, Some(TimeInterval::try_new(-1100, -1100)?))
            .await?;
        assert_eq!(tied.schema(), old.schema());
        assert_eq!(tied.column(0), &times(vec![Some(-1100); 3]));
        let mut values = tied
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("old")
            .iter()
            .collect::<Vec<_>>();
        values.sort_unstable();
        assert_eq!(values, [None, Some(1), Some(2)]);
        Ok(())
    }

    #[tokio::test]
    async fn late_bridges_ties_and_unknown_ranges_agree_with_full_history() -> Result<()> {
        let fixture = fixture();
        let chunks = [
            ("a", 2, Some(TimeInterval::try_new(0, 5)?)),
            ("b", 2, Some(TimeInterval::try_new(10, 14)?)),
            ("c", 2, Some(TimeInterval::try_new(14, 18)?)),
            ("bridge", 2, Some(TimeInterval::try_new(5, 10)?)),
            ("empty", 0, None),
            ("loose", 1, Some(TimeInterval::try_new(6, 100)?)),
            ("tie", 1, Some(TimeInterval::try_new(18, 18)?)),
            ("unknown", 2, None),
        ];
        let rows: [&[i64]; 8] = [
            &[0, 5],
            &[10, 14],
            &[14, 18],
            &[5, 10],
            &[],
            &[7],
            &[18],
            &[-2, 23],
        ];
        let snapshot = fixture.timeseries_snapshot("late", "ts", &chunks)?;
        let mut index = RangeIndex::default();
        for (i, chunk) in snapshot.chunks().iter().enumerate() {
            index.append(i, chunk);
            if i == 3 {
                assert_eq!(
                    index
                        .search(snapshot.chunks(), QueryBounds::default())
                        .merge_groups(),
                    [vec![0, 1, 2, 3]]
                );
            }
            for lower in -3_i64..=23 {
                let upper = lower + 7;
                let bounds = event_time_bounds(
                    &[col("ts").gt_eq(lit(lower)), col("ts").lt(lit(upper))],
                    "ts",
                )
                .expect("half-open interval");
                let mut found = index
                    .search(snapshot.chunks(), bounds)
                    .merge_groups()
                    .concat();
                found.sort_unstable();
                let expected = chunks[..=i]
                    .iter()
                    .enumerate()
                    .filter(|(_, (_, count, range))| {
                        *count > 0 && range.is_none_or(|r| r.min() < upper && r.max() >= lower)
                    })
                    .map(|(seq, _)| seq as u64)
                    .collect::<Vec<_>>();
                assert_eq!(found, expected);

                let eligible = |t: &i64| (lower..upper).contains(t);
                let (latest, winners) = index
                    .search(snapshot.chunks(), bounds)
                    .latest(async |chunk| {
                        Ok(rows[chunk.sequence() as usize]
                            .iter()
                            .copied()
                            .filter(eligible)
                            .max()
                            .map(|time| (time, chunk.sequence())))
                    })
                    .await?;
                let reference = rows[..=i]
                    .iter()
                    .flat_map(|r| r.iter().copied())
                    .filter(eligible)
                    .max();
                assert_eq!(latest, reference);
                let expected = rows[..=i]
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| reference.is_some_and(|t| r.contains(&t)))
                    .map(|(seq, _)| seq as u64)
                    .collect::<Vec<_>>();
                assert_eq!(winners, expected);
            }
        }
        let failed = index
            .search(snapshot.chunks(), QueryBounds::default())
            .latest(async |chunk| {
                let seq = chunk.sequence();
                if seq == 7 {
                    return Err(DataFusionError::Execution(
                        "unknown chunk unreadable".into(),
                    ));
                }
                Ok(rows[seq as usize]
                    .iter()
                    .copied()
                    .max()
                    .map(|time| (time, seq)))
            })
            .await
            .expect_err("a read error cannot mean no observations");
        assert!(failed.to_string().contains("unknown chunk unreadable"));
        Ok(())
    }

    #[tokio::test]
    async fn ordered_history_needs_one_payload_and_logarithmic_metadata() -> Result<()> {
        let fixture = fixture();
        let paths: Vec<_> = (0..1_000).map(|i| format!("v{i}.parquet")).collect();
        let mut history = Vec::new();
        for (i, path) in paths.iter().enumerate() {
            let time = i as i64 - paths.len() as i64 + 1;
            let batch = RecordBatch::try_from_iter([(
                "ts",
                Arc::new(Int64Array::from(vec![time])) as arrow::array::ArrayRef,
            )])?;
            _ = fixture.put_parquet(path, &[batch], 1).await?;
            history.push((path.as_str(), 1, Some(TimeInterval::try_new(time, time)?)));
        }
        for count in [10_usize, 100, 1_000] {
            let chunks = &history[history.len() - count..];
            let snapshot = fixture.timeseries_snapshot("ordered", "ts", chunks)?;
            let session = fixture.context()?;
            fixture.metrics().reset();
            let actual = snapshot.latest_by_event_time(&session, None).await?;
            assert_eq!(actual.column(0).as_ref(), &Int64Array::from(vec![0_i64]));
            assert_eq!(
                fixture.metrics().snapshot().opened_objects,
                [paths.last().expect("latest").clone()]
                    .into_iter()
                    .collect()
            );
            let index = RangeIndex::new(snapshot.chunks());
            assert!(index.nodes.len() < 2 * count);
            let mut search = index.search(snapshot.chunks(), QueryBounds::default());
            let mut reads = 0;
            let (latest, winners) = search
                .latest(async |chunk| {
                    reads += 1;
                    Ok(Some((
                        chunk.sequence() as i64 - count as i64 + 1,
                        chunk.sequence(),
                    )))
                })
                .await?;
            assert_eq!(
                (latest, winners, reads),
                (Some(0), vec![count as u64 - 1], 1)
            );
            let budget = 3 * (count.ilog2() as usize + 1);
            assert!(search.queue.summaries_examined <= budget);
            let bounds =
                event_time_bounds(&[col("ts").gt_eq(lit(-1_i64))], "ts").expect("lower bound");
            let mut tail = index.search(snapshot.chunks(), bounds);
            assert_eq!(
                tail.merge_groups(),
                [vec![count as u64 - 2], vec![count as u64 - 1]]
            );
            assert!(tail.queue.summaries_examined <= budget);
        }
        Ok(())
    }
}
