// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Plan 0112 experiment. Index one stream of validated snapshot members in
//! append order, without changing their physical or logical order.

use super::{QueryBounds, TimeInterval};
use crate::snapshot::ChunkDescriptor;
use datafusion::error::{DataFusionError, Result};
use std::collections::BinaryHeap;

#[derive(Default)]
struct RangeIndex<'a> {
    nodes: Vec<Node<'a>>,
    // One complete tree per occupied bit of the nonempty chunk count.
    roots: Vec<Option<usize>>,
}

struct Node<'a> {
    range: Option<TimeInterval>,
    entry: Entry<'a>,
}

enum Entry<'a> {
    Version(&'a ChunkDescriptor),
    Children(usize, usize),
}

impl<'a> RangeIndex<'a> {
    fn append(&mut self, chunk: &'a ChunkDescriptor) {
        if chunk.logical_count() == 0 {
            return;
        }
        let mut right = self.nodes.len();
        self.nodes.push(Node {
            range: chunk.event_time_bounds(),
            entry: Entry::Version(chunk),
        });
        for root in &mut self.roots {
            let Some(left) = root.take() else {
                *root = Some(right);
                return;
            };
            // An unknown child prevents pruning the parent, not its sibling.
            let range = self.nodes[left]
                .range
                .zip(self.nodes[right].range)
                .map(|(a, b)| TimeInterval {
                    min: a.min().min(b.min()),
                    max: a.max().max(b.max()),
                });
            self.nodes.push(Node {
                range,
                entry: Entry::Children(left, right),
            });
            right = self.nodes.len() - 1;
        }
        self.roots.push(Some(right));
    }

    fn search(&self, bounds: QueryBounds) -> Search<'_> {
        let mut search = Search {
            nodes: &self.nodes,
            bounds,
            candidates: BinaryHeap::new(),
            summaries_examined: 0,
        };
        for &root in self.roots.iter().flatten() {
            search.consider(root);
        }
        search
    }
}

struct Search<'a> {
    nodes: &'a [Node<'a>],
    bounds: QueryBounds,
    candidates: BinaryHeap<(i64, usize)>,
    summaries_examined: usize,
}

impl<'a> Search<'a> {
    fn consider(&mut self, index: usize) {
        self.summaries_examined += 1;
        let range = self.nodes[index].range;
        if range.is_none_or(|r| self.bounds.retains(r)) {
            self.candidates
                .push((range.map_or(i64::MAX, TimeInterval::max), index));
        }
    }

    fn next_candidate(&mut self, best: Option<i64>) -> Option<&'a ChunkDescriptor> {
        while let Some((upper, index)) = self.candidates.pop() {
            if best.is_some_and(|time| upper < time) {
                return None;
            }
            let node = &self.nodes[index];
            match node.entry {
                Entry::Version(chunk) => return Some(chunk),
                Entry::Children(left, right) => {
                    self.consider(left);
                    self.consider(right);
                }
            }
        }
        None
    }

    // Only an actual matching row can establish the cutoff. Keep every
    // version tied at the maximum for the caller's row-identity policy.
    async fn latest(
        &mut self,
        mut read: impl AsyncFnMut(&'a ChunkDescriptor) -> Result<Option<i64>>,
    ) -> Result<(Option<i64>, Vec<u64>)> {
        let mut best = None;
        let mut versions = Vec::new();
        while let Some(chunk) = self.next_candidate(best) {
            let Some(time) = read(chunk).await? else {
                continue;
            };
            let sequence = chunk.sequence();
            if chunk
                .event_time_bounds()
                .is_some_and(|r| time < r.min() || time > r.max())
                || !self.bounds.retains(TimeInterval::try_new(time, time)?)
            {
                return Err(DataFusionError::Execution(format!(
                    "version {sequence} returned time {time} outside its candidate range"
                )));
            }
            if best.is_none_or(|prior| time > prior) {
                versions.clear();
                best = Some(time);
            }
            if best == Some(time) {
                versions.push(sequence);
            }
        }
        versions.sort_unstable();
        Ok((best, versions))
    }

    // Candidates arrive by descending upper endpoint. A gap below the
    // current component separates it from every remaining version.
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

mod tests {
    use super::*;
    use crate::snapshot::DatasetSnapshot;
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
        let mut index = RangeIndex::default();
        for chunk in snapshot.chunks() {
            index.append(chunk);
        }
        assert_eq!(
            index.search(QueryBounds::default()).merge_groups(),
            [vec![0], vec![1, 2]]
        );
        for (before, expected_files) in [
            (16_i64, vec!["c.parquet"]),
            (12, vec!["b.parquet", "c.parquet"]),
            (8, vec!["b.parquet"]),
            (0, vec![]),
        ] {
            let filter = col("ts").lt(lit(before));
            let bounds =
                event_time_bounds(std::slice::from_ref(&filter), "ts").expect("upper bound");
            let context = fixture.context()?;
            fixture.metrics().reset();
            let (latest, _) = index
                .search(bounds)
                .latest(async |chunk| {
                    let single = DatasetSnapshot::try_new(
                        chunk.chunk_id(),
                        Arc::clone(snapshot.schema()),
                        vec![chunk.clone()],
                        snapshot.event_time().cloned(),
                        snapshot.overlap().clone(),
                    )?;
                    let batches = context
                        .read_table(single.table_provider()?)?
                        .filter(filter.clone())?
                        .sort(vec![col("ts").sort(false, false)])?
                        .limit(0, Some(1))?
                        .collect()
                        .await?;
                    Ok(batches
                        .iter()
                        .find(|batch| batch.num_rows() != 0)
                        .map(|batch| {
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .expect("ts")
                                .value(0)
                        }))
                })
                .await?;
            let reference = data
                .iter()
                .flat_map(|(_, times)| times.iter().copied())
                .filter(|&t| t < before)
                .max();
            assert_eq!(latest, reference);
            assert_eq!(
                fixture.metrics().snapshot().opened_objects,
                expected_files.into_iter().map(str::to_owned).collect()
            );
        }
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
            index.append(chunk);
            if i == 3 {
                assert_eq!(
                    index.search(QueryBounds::default()).merge_groups(),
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
                let mut found = index.search(bounds).merge_groups().concat();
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
                    .search(bounds)
                    .latest(async |chunk| {
                        Ok(rows[chunk.sequence() as usize]
                            .iter()
                            .copied()
                            .filter(eligible)
                            .max())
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
            .search(QueryBounds::default())
            .latest(async |chunk| {
                let seq = chunk.sequence();
                if seq == 7 {
                    return Err(DataFusionError::Execution(
                        "unknown chunk unreadable".into(),
                    ));
                }
                Ok(rows[seq as usize].iter().copied().max())
            })
            .await
            .expect_err("a read error cannot mean no observations");
        assert!(failed.to_string().contains("unknown chunk unreadable"));
        Ok(())
    }

    #[tokio::test]
    async fn ordered_history_needs_one_payload_and_logarithmic_metadata() -> Result<()> {
        let fixture = fixture();
        for count in [10_usize, 100, 1_000] {
            let paths: Vec<_> = (0..count).map(|i| format!("v{i}.parquet")).collect();
            let mut chunks = Vec::new();
            for (i, path) in paths.iter().enumerate() {
                let time = i as i64 - count as i64 + 1;
                chunks.push((path.as_str(), 1, Some(TimeInterval::try_new(time, time)?)));
            }
            let snapshot = fixture.timeseries_snapshot("ordered", "ts", &chunks)?;
            let mut index = RangeIndex::default();
            for chunk in snapshot.chunks() {
                index.append(chunk);
            }
            assert!(index.nodes.len() < 2 * count);
            let mut search = index.search(QueryBounds::default());
            let mut reads = 0;
            let (latest, winners) = search
                .latest(async |chunk| {
                    reads += 1;
                    Ok(Some(chunk.sequence() as i64 - count as i64 + 1))
                })
                .await?;
            assert_eq!(
                (latest, winners, reads),
                (Some(0), vec![count as u64 - 1], 1)
            );
            let budget = 3 * (count.ilog2() as usize + 1);
            assert!(search.summaries_examined <= budget);
            let bounds =
                event_time_bounds(&[col("ts").gt_eq(lit(-1_i64))], "ts").expect("lower bound");
            let mut tail = index.search(bounds);
            assert_eq!(
                tail.merge_groups(),
                [vec![count as u64 - 2], vec![count as u64 - 1]]
            );
            assert!(tail.summaries_examined <= budget);
        }
        Ok(())
    }
}
