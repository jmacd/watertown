use super::collapse::{COLLAPSE_FANOUT, choose_collapse_window};
use crate::schema::OplogEntry;
use provider::size_tier::size_class;

/// A live row of the given byte size; only `size` affects window choice.
fn row(size: i64) -> OplogEntry {
    let mut e = OplogEntry::new_small_file(
        tinyfs::FileID::new_in_partition(
            tinyfs::FileID::root_for(tinyfs::local_pond_uuid()).part_id(),
            tinyfs::EntryType::FilePhysicalSeries,
            tinyfs::local_pond_uuid(),
        ),
        0,
        1,
        Vec::new(),
        0,
    );
    e.size = Some(size);
    e
}

fn window(sizes: &[i64], max_live: usize) -> Option<std::ops::Range<usize>> {
    let rows: Vec<OplogEntry> = sizes.iter().map(|s| row(*s)).collect();
    let live: Vec<&OplogEntry> = rows.iter().collect();
    choose_collapse_window(&live, max_live)
}

#[test]
fn fewer_than_two_live_rows_is_a_noop() {
    assert_eq!(window(&[], 1), None);
    assert_eq!(window(&[100], 1), None);
}

#[test]
fn size_classes_are_powers_of_the_fanout() {
    assert_eq!(size_class(0), 0);
    assert_eq!(size_class(COLLAPSE_FANOUT as u64 - 1), 0);
    assert_eq!(size_class(COLLAPSE_FANOUT as u64), 1);
    assert_eq!(size_class((COLLAPSE_FANOUT * COLLAPSE_FANOUT) as u64), 2);
}

/// The tiering rule: the oldest run of FANOUT same-class neighbours wins,
/// even when an older, larger run sits in front of it.
#[test]
fn prefers_the_oldest_same_class_group() {
    // One big run, then ten small same-class rows.
    let mut sizes = vec![1_000_000];
    sizes.extend(std::iter::repeat_n(5, COLLAPSE_FANOUT));
    assert_eq!(window(&sizes, usize::MAX), Some(1..1 + COLLAPSE_FANOUT));
}

/// Without a same-class group and within `max_live`, nothing is merged:
/// rewriting bytes to no purpose is worse than a few extra segments.
#[test]
fn ragged_classes_within_the_bound_are_left_alone() {
    let sizes: Vec<i64> = (0..6).map(|i| 10i64.pow(i)).collect();
    assert_eq!(window(&sizes, 100), None);
}

/// The backstop must NOT anchor at index 0.
///
/// After any previous collapse the oldest row is the large accumulated run,
/// so merging from index 0 rewrites it to absorb a few small rows -- the
/// `O(N^2)` behaviour size classes exist to prevent. Callers pass the same
/// number as both the candidacy threshold and `max_live`, so this path is
/// reached far more often than "drifted past the bound" suggests.
#[test]
fn backstop_merges_the_cheapest_window_not_the_oldest() {
    // A huge accumulated run, then rows whose classes are deliberately
    // ragged so no same-class group of FANOUT exists.
    let mut sizes = vec![100_000_000];
    for i in 0..(COLLAPSE_FANOUT * 2) {
        sizes.push(10i64.pow((i % 5) as u32 + 1));
    }
    let chosen = window(&sizes, 2).expect("backstop must fire past the bound");
    assert_ne!(
        chosen.start, 0,
        "must not rewrite the large accumulated run"
    );
    assert_eq!(chosen.len(), COLLAPSE_FANOUT);

    // And it really is the minimum-cost window.
    let cheapest = (0..=sizes.len() - COLLAPSE_FANOUT)
        .min_by_key(|&s| sizes[s..s + COLLAPSE_FANOUT].iter().sum::<i64>())
        .unwrap();
    assert_eq!(chosen.start, cheapest);
}

/// Ties resolve to the oldest window, so a uniform series still compacts
/// front to back rather than wandering.
#[test]
fn equal_cost_windows_resolve_to_the_oldest() {
    let sizes: Vec<i64> = std::iter::repeat_n(7, COLLAPSE_FANOUT + 3).collect();
    // All one class, so the same-class rule fires first -- also at 0.
    assert_eq!(window(&sizes, 2), Some(0..COLLAPSE_FANOUT));
}

/// Fewer live rows than the fanout still collapses under the backstop,
/// merging everything available.
#[test]
fn backstop_handles_a_series_shorter_than_the_fanout() {
    let sizes = vec![1, 1_000, 1_000_000];
    assert_eq!(window(&sizes, 1), Some(0..3));
}
