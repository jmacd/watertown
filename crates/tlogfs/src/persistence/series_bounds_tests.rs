use super::series_version_retained;
use tinyfs::SeriesReadBounds;

// Version number is irrelevant to the event-time predicate; use a fixed one.
const V: i64 = 1;

#[test]
fn no_bound_retains_all_versions() {
    // NONE reads the full series regardless of recorded bounds.
    assert!(series_version_retained(Some(0), V, &SeriesReadBounds::NONE));
    assert!(series_version_retained(
        Some(i64::MAX),
        V,
        &SeriesReadBounds::NONE
    ));
    assert!(series_version_retained(None, V, &SeriesReadBounds::NONE));
}

#[test]
fn event_time_bound_prunes_versions_strictly_below() {
    let b = SeriesReadBounds::from_event_time_lo(1_000);
    // Below the bound: pruned.
    assert!(!series_version_retained(Some(999), V, &b));
    // At the bound: retained (inclusive).
    assert!(series_version_retained(Some(1_000), V, &b));
    // Above the bound: retained.
    assert!(series_version_retained(Some(1_001), V, &b));
}

#[test]
fn null_event_time_versions_are_always_retained() {
    // Critical invariant: a version without a recorded max_event_time must
    // never be pruned by the event-time predicate, or windowed reads would
    // silently drop data.
    assert!(series_version_retained(
        None,
        V,
        &SeriesReadBounds::from_event_time_lo(1_000)
    ));
    assert!(series_version_retained(
        None,
        V,
        &SeriesReadBounds::from_event_time_lo(i64::MAX)
    ));
}

#[test]
fn version_watermark_is_exclusive() {
    let b = SeriesReadBounds::from_version_gt(5);
    // At or below the watermark: pruned (already folded).
    assert!(!series_version_retained(Some(0), 4, &b));
    assert!(!series_version_retained(Some(0), 5, &b));
    // Above the watermark: retained (unseen), even with NULL event time.
    assert!(series_version_retained(Some(0), 6, &b));
    assert!(series_version_retained(None, 6, &b));
}

#[test]
fn bounds_combine_with_and() {
    // Both an event-time floor and a version watermark: a version must
    // satisfy BOTH to be retained.
    let b = SeriesReadBounds {
        event_time_lo: Some(1_000),
        version_gt: Some(5),
    };
    // New enough version but too-old event time -> pruned.
    assert!(!series_version_retained(Some(999), 6, &b));
    // Recent event time but already-folded version -> pruned.
    assert!(!series_version_retained(Some(2_000), 5, &b));
    // Satisfies both -> retained.
    assert!(series_version_retained(Some(2_000), 6, &b));
    // NULL event time is retained by the event-time predicate, so version
    // gate alone decides.
    assert!(series_version_retained(None, 6, &b));
    assert!(!series_version_retained(None, 5, &b));
}
