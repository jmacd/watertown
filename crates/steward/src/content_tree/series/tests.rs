// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn producer_one_leaf_segment_metadata_is_bounded_after_1_100_1000_leaves() {
    fn build(prior_count: usize) -> sync_store::content::PackIndex {
        let prior_leaves = (0..prior_count)
            .map(|index| ObjectHash::of_bytes(format!("prior-{index}").as_bytes()))
            .collect::<Vec<_>>();
        let prior_frontier = MerkleFrontier::from_leaves(&prior_leaves);
        let prior_manifest = SeriesManifest::new(
            PayloadKind::File,
            prior_count as u64 * 8,
            prior_count as u64,
            None,
            None,
            None,
            prior_frontier.clone(),
        )
        .expect("prior manifest");
        let appended = SeriesVersionData {
            version: prior_count as i64 + 1,
            blob_hash: ObjectHash::of_bytes(b"new-blob"),
            content: None,
            meta: VersionMeta {
                timestamp: Some(1),
                min_event_time: None,
                max_event_time: None,
                extended_attributes: None,
            },
            raw_extended_attributes: None,
            logical_leaf_hash: Some(ObjectHash::of_bytes(b"new-leaf")),
            logical_count: Some(8),
            schema_fingerprint: None,
            blob_size: 8,
        };
        let (manifest, _) = append_series_manifest(
            EntryType::FilePhysicalSeries,
            Some(&prior_manifest),
            Some(&VersionMeta {
                timestamp: Some(0),
                min_event_time: None,
                max_event_time: None,
                extended_attributes: None,
            }),
            std::slice::from_ref(&appended),
        )
        .expect("append manifest");
        build_series_segment_pack(
            manifest.hash(),
            EntryType::FilePhysicalSeries,
            &manifest,
            Some(prior_manifest.hash()),
            prior_count as u64,
            &prior_frontier,
            &[appended],
        )
        .expect("build suffix segment")
    }

    let packs = [build(1), build(100), build(1_000)];
    for (prior, pack) in [1u64, 100, 1_000].into_iter().zip(&packs) {
        assert_eq!(pack.leaf_start(), prior);
        assert_eq!(pack.leaf_end(), prior + 1);
        assert_eq!(pack.leaf_descriptors().len(), 1);
        assert_eq!(pack.physical_object_hashes().len(), 1);
    }
    let sizes = packs.map(|pack| pack.encode().len() as u64);
    assert!(
        sizes.iter().max().unwrap() - sizes.iter().min().unwrap() <= 4 * 1024,
        "only bounded Merkle proof overhead may vary with prior leaf count: {sizes:?}"
    );
}

/// `build_series_manifest`'s aggregation must be a pure, repeatable
/// function of its input rows: same versions in, byte-identical manifest
/// and metadata out, every time. And per the design doc, an empty
/// (metadata-only, no logical leaf) version in the middle of a series
/// must be transparent to aggregation -- it contributes no leaf, no
/// count, and must not become the "latest" version merely by appearing
/// last in a slice; only leaf-bearing versions can be "the latest
/// logical append".
#[test]
fn build_series_manifest_aggregation_is_deterministic_and_uses_latest_leaf_bearing_version() {
    let leaf_a = ObjectHash::of_bytes(b"leaf-a");
    let leaf_b = ObjectHash::of_bytes(b"leaf-b");

    let v_a = SeriesVersionData {
        version: 1,
        blob_hash: ObjectHash::of_bytes(b"blob-a"),
        content: None,
        meta: VersionMeta {
            timestamp: Some(100),
            min_event_time: Some(10),
            max_event_time: Some(20),
            extended_attributes: Some("{\"a\":\"1\"}".to_string()),
        },
        raw_extended_attributes: Some("{\"a\":\"1\"}".to_string()),
        logical_leaf_hash: Some(leaf_a),
        logical_count: Some(4),
        schema_fingerprint: None,
        blob_size: 4,
    };
    // A metadata-only version between the two real leaves: no leaf hash,
    // so it must not perturb the aggregate bounds or become "latest".
    let v_metadata_only = SeriesVersionData {
        version: 2,
        blob_hash: ObjectHash::of_bytes(b"blob-meta"),
        content: None,
        meta: VersionMeta {
            timestamp: Some(150),
            min_event_time: Some(9_999),
            max_event_time: Some(9_999),
            extended_attributes: Some("{\"a\":\"should-not-win\"}".to_string()),
        },
        raw_extended_attributes: Some("{\"a\":\"should-not-win\"}".to_string()),
        logical_leaf_hash: None,
        logical_count: None,
        schema_fingerprint: None,
        blob_size: 0,
    };
    let v_b = SeriesVersionData {
        version: 3,
        blob_hash: ObjectHash::of_bytes(b"blob-b"),
        content: None,
        meta: VersionMeta {
            timestamp: Some(200),
            min_event_time: Some(30),
            max_event_time: Some(40),
            extended_attributes: Some("{\"a\":\"2\"}".to_string()),
        },
        raw_extended_attributes: Some("{\"a\":\"2\"}".to_string()),
        logical_leaf_hash: Some(leaf_b),
        logical_count: Some(6),
        schema_fingerprint: None,
        blob_size: 6,
    };
    let versions = vec![v_a, v_metadata_only, v_b];

    let (manifest_1, meta_1) =
        build_series_manifest(EntryType::FilePhysicalSeries, &versions).expect("fold 1");
    let (manifest_2, meta_2) =
        build_series_manifest(EntryType::FilePhysicalSeries, &versions).expect("fold 2");

    assert_eq!(
        manifest_1.hash(),
        manifest_2.hash(),
        "aggregation must be deterministic across repeated calls"
    );
    assert_eq!(manifest_1.logical_count(), 10);
    assert_eq!(manifest_1.leaf_count(), 2);
    assert_eq!(manifest_1.min_event_time(), Some(10));
    assert_eq!(manifest_1.max_event_time(), Some(40));
    assert_eq!(
        meta_1.timestamp,
        Some(200),
        "latest LEAF-BEARING version's timestamp wins, not the metadata-only row's"
    );
    assert_eq!(meta_1.min_event_time, Some(10));
    assert_eq!(meta_1.max_event_time, Some(40));
    assert_eq!(meta_1.timestamp, meta_2.timestamp);
    assert_eq!(meta_1.extended_attributes, meta_2.extended_attributes);

    let mut partial = versions;
    partial[0].meta.max_event_time = None;
    partial[2].meta.min_event_time = None;
    let kind = EntryType::FilePhysicalSeries;
    let (before, meta) = build_series_manifest(kind, &partial[..1]).unwrap();
    let (extended, _) =
        append_series_manifest(kind, Some(&before), Some(&meta), &partial[1..]).unwrap();
    let (full, _) = build_series_manifest(kind, &partial).unwrap();
    assert_eq!(extended, full);
    assert_eq!(
        full.recorded_range(),
        RecordedRange {
            min: Some(10),
            max: Some(40)
        }
    );
    partial[2].logical_count = Some(0);
    assert!(build_series_manifest(kind, &partial).is_err());
    assert!(append_series_manifest(kind, Some(&before), Some(&meta), &partial[1..]).is_err());
}

/// A genuinely empty table series has no leaf schema to record. The v2
/// manifest represents that state without inventing a global schema.
#[test]
fn build_series_manifest_represents_a_genuinely_empty_table_series() {
    let v_empty = SeriesVersionData {
        version: 4,
        blob_hash: ObjectHash::of_bytes(b""),
        content: Some(Vec::new()),
        meta: VersionMeta {
            timestamp: Some(100),
            min_event_time: None,
            max_event_time: None,
            extended_attributes: None,
        },
        raw_extended_attributes: None,
        logical_leaf_hash: None,
        logical_count: None,
        schema_fingerprint: None,
        blob_size: 0,
    };
    let versions = vec![v_empty];

    let (manifest, meta) =
        build_series_manifest(EntryType::TablePhysicalSeries, &versions).expect("fold");
    assert_eq!(manifest.payload_kind(), PayloadKind::Table);
    assert_eq!(manifest.leaf_count(), 0);
    assert_eq!(manifest.logical_count(), 0);
    assert_eq!(meta.timestamp, Some(100));
}

#[test]
fn build_series_manifest_accepts_heterogeneous_table_leaf_schemas() {
    let schema_a = ObjectHash::of_bytes(b"schema-a");
    let schema_b = ObjectHash::of_bytes(b"schema-b");
    let versions = vec![
        SeriesVersionData {
            version: 1,
            blob_hash: ObjectHash::of_bytes(b"blob-a"),
            content: None,
            meta: VersionMeta {
                timestamp: Some(100),
                min_event_time: Some(1),
                max_event_time: Some(2),
                extended_attributes: None,
            },
            raw_extended_attributes: None,
            logical_leaf_hash: Some(ObjectHash::of_bytes(b"leaf-a")),
            logical_count: Some(3),
            schema_fingerprint: Some(schema_a),
            blob_size: 10,
        },
        SeriesVersionData {
            version: 2,
            blob_hash: ObjectHash::of_bytes(b"blob-b"),
            content: None,
            meta: VersionMeta {
                timestamp: Some(200),
                min_event_time: Some(3),
                max_event_time: Some(4),
                extended_attributes: None,
            },
            raw_extended_attributes: None,
            logical_leaf_hash: Some(ObjectHash::of_bytes(b"leaf-b")),
            logical_count: Some(5),
            schema_fingerprint: Some(schema_b),
            blob_size: 20,
        },
    ];

    let (manifest, _) =
        build_series_manifest(EntryType::TablePhysicalSeries, &versions).expect("fold");
    assert_eq!(manifest.leaf_count(), 2);
    assert_eq!(manifest.logical_count(), 8);
    let material = SeriesPackMaterial {
        series_hash: manifest.hash(),
        entry_type: EntryType::TablePhysicalSeries,
        manifest,
        versions,
    };
    let pack = build_initial_pack_index(&material)
        .expect("build initial pack")
        .expect("nonempty pack");
    assert_eq!(
        pack.leaf_descriptors()[0].schema_fingerprint(),
        Some(schema_a)
    );
    assert_eq!(
        pack.leaf_descriptors()[1].schema_fingerprint(),
        Some(schema_b)
    );
    assert_eq!(
        pack.leaf_descriptors()[0].logical_leaf_hash(),
        ObjectHash::of_bytes(b"leaf-a")
    );
    assert_eq!(
        pack.object_spans()
            .iter()
            .map(|span| {
                (
                    span.logical_start(),
                    span.logical_end(),
                    span.physical_start(),
                    span.physical_end(),
                )
            })
            .collect::<Vec<_>>(),
        vec![(0, 3, 0, 10), (3, 8, 10, 30)]
    );
}

#[test]
fn build_series_manifest_rejects_table_leaf_without_schema() {
    let version = SeriesVersionData {
        version: 1,
        blob_hash: ObjectHash::of_bytes(b"blob"),
        content: None,
        meta: VersionMeta {
            timestamp: Some(100),
            min_event_time: None,
            max_event_time: None,
            extended_attributes: None,
        },
        raw_extended_attributes: None,
        logical_leaf_hash: Some(ObjectHash::of_bytes(b"leaf")),
        logical_count: Some(1),
        schema_fingerprint: None,
        blob_size: 10,
    };
    let err = build_series_manifest(EntryType::TablePhysicalSeries, &[version])
        .expect_err("schema-less table leaf must fail");
    assert!(err.to_string().contains("series_schema_fingerprint"));
}

/// BLOCKER 3: a nonempty leafless live row (`blob_size > 0` but no
/// `logical_leaf_hash`) must be treated as corruption and rejected, not
/// silently skipped -- silently skipping it would erase a real logical
/// leaf from the series' identity without a trace. Only a truly empty
/// row (`blob_size == 0`, covered above) may remain leafless.
#[test]
fn build_series_manifest_rejects_nonempty_leafless_live_row_as_corruption() {
    let leaf_a = ObjectHash::of_bytes(b"leaf-a");
    let v_a = SeriesVersionData {
        version: 5,
        blob_hash: ObjectHash::of_bytes(b"blob-a"),
        content: None,
        meta: VersionMeta {
            timestamp: Some(100),
            min_event_time: Some(10),
            max_event_time: Some(20),
            extended_attributes: None,
        },
        raw_extended_attributes: None,
        logical_leaf_hash: Some(leaf_a),
        logical_count: Some(4),
        schema_fingerprint: None,
        blob_size: 4,
    };
    // Corrupt: physically nonempty (blob_size > 0) but never stamped --
    // this must never happen via any public write path after BLOCKER 3,
    // but the fold must still refuse to silently accept it if it does.
    let v_corrupt = SeriesVersionData {
        version: 6,
        blob_hash: ObjectHash::of_bytes(b"blob-corrupt"),
        content: None,
        meta: VersionMeta {
            timestamp: Some(150),
            min_event_time: None,
            max_event_time: None,
            extended_attributes: None,
        },
        raw_extended_attributes: None,
        logical_leaf_hash: None,
        logical_count: None,
        schema_fingerprint: None,
        blob_size: 128,
    };
    let versions = vec![v_a, v_corrupt];

    let err = build_series_manifest(EntryType::FilePhysicalSeries, &versions)
        .expect_err("nonempty leafless row must be rejected, not silently skipped");
    let message = err.to_string();
    assert!(
        message.contains("logical_leaf_hash") || message.contains("corrupt"),
        "error should describe the missing-leaf corruption, got: {message}"
    );
}
