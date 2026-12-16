use super::{EntryType, FileID, OpLogPersistence};
use arrow::datatypes::{DataType, Field, Schema};
use arrow_array::{Int64Array, RecordBatch};
use tempfile::TempDir;

#[tokio::test]
async fn exact_attributes_cannot_replace_a_conflicting_column_beside_an_array() {
    let (_dir, persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::FilePhysicalSeries);
    let mut entry = crate::schema::OplogEntry::new_small_file(id, 1, 7, b"data".to_vec(), 1);
    let existing =
        r#"{"watertown.oteljson.gauge_columns":["flow"],"watertown.timestamp_column":"source"}"#;
    entry.extended_attributes = Some(existing.to_owned());
    let error = super::apply_exact_logical_attributes(
        &mut entry,
        Some(tinyfs::LogicalAttributes::for_timestamp("other", None)),
    )
    .expect_err("unrelated array-valued attributes cannot hide a conflict");
    for detail in ["version 7", "watertown.timestamp_column", "source", "other"] {
        assert!(error.to_string().contains(detail), "{error}");
    }
    assert_eq!(entry.extended_attributes.as_deref(), Some(existing));
}

fn parquet_bytes(values: &[i64]) -> Vec<u8> {
    let schema = std::sync::Arc::new(Schema::new(vec![
        Field::new("timestamp", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            std::sync::Arc::new(Int64Array::from(values.to_vec())),
            std::sync::Arc::new(Int64Array::from(values.to_vec())),
        ],
    )
    .expect("record batch");
    let mut buf = Vec::new();
    {
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).expect("writer");
        writer.write(&batch).expect("write batch");
        _ = writer.close().expect("close writer");
    }
    buf
}

/// A valid, schema-bearing but zero-row Parquet file: nonempty bytes
/// (footer/magic are still written even with no row groups) that decode
/// to `total_rows == 0`. Used to exercise the Item 5 write-choke-point
/// rejection of a physically nonempty append that carries no logical
/// rows.
fn parquet_bytes_zero_rows() -> Vec<u8> {
    let schema = std::sync::Arc::new(Schema::new(vec![
        Field::new("timestamp", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let mut buf = Vec::new();
    {
        let writer = parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).expect("writer");
        // No `.write()` call: close a writer that never received a
        // batch, producing a structurally valid Parquet file (schema in
        // the footer) with zero row groups.
        _ = writer.close().expect("close writer");
    }
    buf
}

/// Same shape as [`parquet_bytes`] but with an extra `extra` column, so
/// its schema fingerprint necessarily differs.
fn parquet_bytes_with_extra_column(values: &[i64]) -> Vec<u8> {
    let schema = std::sync::Arc::new(Schema::new(vec![
        Field::new("timestamp", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new("extra", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            std::sync::Arc::new(Int64Array::from(values.to_vec())),
            std::sync::Arc::new(Int64Array::from(values.to_vec())),
            std::sync::Arc::new(Int64Array::from(values.to_vec())),
        ],
    )
    .expect("record batch");
    let mut buf = Vec::new();
    {
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).expect("writer");
        writer.write(&batch).expect("write batch");
        _ = writer.close().expect("close writer");
    }
    buf
}

async fn new_test_persistence() -> (TempDir, OpLogPersistence) {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("pond").to_string_lossy().to_string();
    let persistence = OpLogPersistence::create_test(&path)
        .await
        .expect("create persistence");
    (dir, persistence)
}

fn series_id(persistence: &OpLogPersistence, entry_type: EntryType) -> FileID {
    let pond_uuid: uuid7::Uuid = persistence.pond_id().parse().expect("valid pond uuid");
    FileID::new_in_partition(FileID::root_for(pond_uuid).part_id(), entry_type, pond_uuid)
}

/// `store_file_series_from_parquet` previously pushed the raw
/// `OplogEntry` straight to `self.records`, entirely skipping
/// `stamp_logical_leaf` -- a nonempty `TablePhysicalSeries` row could
/// commit with no `logical_leaf_hash`/`logical_count`/
/// `series_schema_fingerprint`. It must now stamp correctly.
#[tokio::test]
async fn store_file_series_from_parquet_stamps_logical_leaf() {
    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::TablePhysicalSeries);
    let bytes = parquet_bytes(&[1, 2, 3]);

    let tx = persistence.begin_test().await.expect("begin");
    let state = tx.state().expect("state");
    let _ = state
        .store_file_series_from_parquet(id, &bytes, Some("timestamp"))
        .await
        .expect("store series from parquet");
    let pending = state.query_records(id).await.expect("query pending");
    tx.commit_test().await.expect("commit");

    assert_eq!(pending.len(), 1);
    let row = &pending[0];
    assert_eq!(row.file_type, EntryType::TablePhysicalSeries);
    assert!(
        row.logical_leaf_hash.is_some(),
        "nonempty TablePhysicalSeries row must carry a logical leaf hash"
    );
    assert!(
        row.logical_count.is_some_and(|c| c > 0),
        "nonempty TablePhysicalSeries row must carry a positive logical count"
    );
    assert!(
        row.series_schema_fingerprint.is_some(),
        "nonempty TablePhysicalSeries row must carry a schema fingerprint"
    );
}

/// Item 5: a physically nonempty append (real, schema-bearing Parquet
/// bytes) that decodes to zero rows must be rejected right here, at the
/// write choke point (`stamp_and_validate_series_entry`), instead of
/// being allowed through leafless (as a "no leaf to identify" append is,
/// per `stamp_logical_leaf`'s doc comment) only to later fail steward's
/// fold when it finds a nonempty-but-leafless row it cannot reconcile.
/// Constructs the `OplogEntry` directly (bypassing
/// `store_file_series_from_parquet`'s own temporal-metadata extraction,
/// which requires at least one row to detect a timestamp column) so the
/// choke point itself -- not an earlier, unrelated precondition -- is
/// what is being exercised.
#[tokio::test]
async fn table_series_nonempty_parquet_zero_rows_append_is_rejected_at_write_choke_point() {
    use crate::TLogFSError;
    use crate::schema::{ExtendedAttributes, OplogEntry};

    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::TablePhysicalSeries);
    let bytes = parquet_bytes_zero_rows();
    assert!(
        !bytes.is_empty(),
        "a structurally valid empty Parquet file still carries footer/magic bytes"
    );

    let tx = persistence.begin_test().await.expect("begin");
    let state = tx.state().expect("state");
    let mut inner = state.inner.lock().await;
    let next_version = inner
        .get_next_version_for_node(id)
        .await
        .expect("next version");
    let entry = OplogEntry::new_file_series(
        id,
        chrono::Utc::now().timestamp_micros(),
        next_version,
        bytes,
        0,
        0,
        ExtendedAttributes::default(),
        inner.txn_seq,
    );
    let err = inner
        .push_stamped_entry(entry)
        .await
        .expect_err("nonempty-but-zero-row TablePhysicalSeries append must be rejected");
    assert!(
        matches!(err, TLogFSError::SeriesZeroRowAppend { .. }),
        "expected SeriesZeroRowAppend, got: {err}"
    );
    drop(inner);
    tx.commit_test().await.expect("commit (nothing pending)");
}

/// `store_small_file_with_type` (reached via
/// `store_file_content_with_type`) previously skipped stamping too. A
/// small `FilePhysicalSeries` write must now stamp a logical leaf hash
/// and count.
#[tokio::test]
async fn store_small_file_with_type_stamps_logical_leaf() {
    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::FilePhysicalSeries);
    let content = b"hello logical leaf".to_vec();

    let tx = persistence.begin_test().await.expect("begin");
    let state = tx.state().expect("state");
    state
        .inner
        .lock()
        .await
        .store_small_file_with_type(id, &content)
        .await
        .expect("store small file");
    let pending = state.query_records(id).await.expect("query pending");
    tx.commit_test().await.expect("commit");

    assert_eq!(pending.len(), 1);
    let row = &pending[0];
    assert_eq!(row.file_type, EntryType::FilePhysicalSeries);
    assert!(
        row.logical_leaf_hash.is_some(),
        "nonempty FilePhysicalSeries row must carry a logical leaf hash"
    );
    assert!(
        row.logical_count.is_some_and(|c| c > 0),
        "nonempty FilePhysicalSeries row must carry a positive logical count"
    );
}

/// A genuinely empty append must remain leafless -- the invariant is
/// "nonempty implies stamped", not "always stamped". Exercised via
/// `store_small_file_with_type` (a `FilePhysicalSeries` write path):
/// `store_file_series_from_parquet` always requires valid, nonempty
/// Parquet bytes with a detectable timestamp column to extract temporal
/// bounds, so an empty call is not a supported input for that path.
#[tokio::test]
async fn empty_series_append_stays_leafless_without_erroring() {
    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::FilePhysicalSeries);

    let tx = persistence.begin_test().await.expect("begin");
    let state = tx.state().expect("state");
    state
        .inner
        .lock()
        .await
        .store_small_file_with_type(id, &[])
        .await
        .expect("store empty small file");
    let pending = state.query_records(id).await.expect("query pending");
    tx.commit_test().await.expect("commit");

    assert_eq!(pending.len(), 1);
    assert!(pending[0].logical_leaf_hash.is_none());
    assert!(pending[0].logical_count.is_none());
}

/// Release blocker item 2 (`docs/planning/0097-logical-series/logical-series-identity-design.md`): a
/// genuinely empty (leafless) append to a `FilePhysicalSeries` node is
/// only supported as the node's very first version (release blocker
/// item 1's empty-series-creation state); a LATER leafless append would
/// change series-level attributes/mtime independently of the last real
/// logical leaf, which `build_series_manifest`'s aggregation (steward's
/// source-side fold) intentionally ignores for every leafless version,
/// so it could never be reproduced by the v2 replication fold. Rejected
/// here, at the write choke point, before it could ever commit.
#[tokio::test]
async fn leafless_append_after_first_version_is_rejected() {
    use crate::TLogFSError;

    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::FilePhysicalSeries);

    // Version 1: a real, nonempty leaf.
    let tx = persistence.begin_test().await.expect("begin v1");
    let state = tx.state().expect("state");
    state
        .inner
        .lock()
        .await
        .store_small_file_with_type(id, b"first real leaf")
        .await
        .expect("store first version");
    tx.commit_test().await.expect("commit v1");

    // Version 2: a genuinely empty (leafless) append -- must be
    // rejected before it can ever reach commit.
    let tx = persistence.begin_test().await.expect("begin v2");
    let state = tx.state().expect("state");
    let err = state
        .inner
        .lock()
        .await
        .store_small_file_with_type(id, &[])
        .await
        .expect_err("a leafless append after the first version must be rejected");
    assert!(
        matches!(
            err,
            TLogFSError::SeriesLeaflessAppendAfterFirstVersion { version: 2, .. }
        ),
        "expected SeriesLeaflessAppendAfterFirstVersion{{version: 2}}, got: {err}"
    );
    tx.commit_test().await.expect("commit (nothing pending)");
}

/// A `TablePhysicalSeries` has no legitimate leafless state at any
/// version -- unlike `FilePhysicalSeries`, this is rejected even at
/// version 1 (see [`TLogFSError::SeriesTableRequiresSchemaBearingFirstVersion`]'s
/// doc comment: a table series can never obtain a schema fingerprint
/// without a real, nonempty Parquet append, and `SeriesManifest::new`
/// always requires one for `PayloadKind::Table`). Exercised via
/// `store_file_series_from_parquet` for a real first leaf (confirming
/// the *nonempty* path is unaffected) and a direct zero-byte
/// `store_small_file_with_type` call (bypassing the Parquet-only path,
/// which requires nonempty content) for the rejected, leafless second
/// append.
#[tokio::test]
async fn table_series_leafless_append_is_always_rejected() {
    use crate::TLogFSError;

    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::TablePhysicalSeries);

    let tx = persistence.begin_test().await.expect("begin v1");
    let state = tx.state().expect("state");
    let _ = state
        .store_file_series_from_parquet(id, &parquet_bytes(&[1, 2, 3]), Some("timestamp"))
        .await
        .expect("store first version");
    tx.commit_test().await.expect("commit v1");

    let tx = persistence.begin_test().await.expect("begin v2");
    let state = tx.state().expect("state");
    let err = state
        .inner
        .lock()
        .await
        .store_small_file_with_type(id, &[])
        .await
        .expect_err("a leafless TablePhysicalSeries append must always be rejected");
    assert!(
        matches!(
            err,
            TLogFSError::SeriesTableRequiresSchemaBearingFirstVersion { version: 2, .. }
        ),
        "expected SeriesTableRequiresSchemaBearingFirstVersion{{version: 2}}, got: {err}"
    );
    tx.commit_test().await.expect("commit (nothing pending)");
}

/// The genuinely-empty-first-version case too: a brand-new
/// `TablePhysicalSeries` node's very first append must be rejected if
/// it carries zero bytes, since (unlike a file series) it could never
/// be folded into a valid `watertown.series.v3` manifest afterward.
#[tokio::test]
async fn table_series_leafless_first_version_is_rejected() {
    use crate::TLogFSError;

    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::TablePhysicalSeries);

    let tx = persistence.begin_test().await.expect("begin v1");
    let state = tx.state().expect("state");
    let err = state
        .inner
        .lock()
        .await
        .store_small_file_with_type(id, &[])
        .await
        .expect_err("a leafless TablePhysicalSeries first version must be rejected");
    assert!(
        matches!(
            err,
            TLogFSError::SeriesTableRequiresSchemaBearingFirstVersion { version: 1, .. }
        ),
        "expected SeriesTableRequiresSchemaBearingFirstVersion{{version: 1}}, got: {err}"
    );
    tx.commit_test().await.expect("commit (nothing pending)");
}

/// Every nonempty table-series version retains its own logical schema
/// fingerprint. Additive schema evolution is valid: the query layer
/// derives a merged read schema without changing historical leaf identity.
#[tokio::test]
async fn table_series_schema_evolution_against_pending_leaf_preserves_both_fingerprints() {
    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::TablePhysicalSeries);

    let tx = persistence.begin_test().await.expect("begin");
    let state = tx.state().expect("state");
    let _ = state
        .store_file_series_from_parquet(id, &parquet_bytes(&[1, 2, 3]), Some("timestamp"))
        .await
        .expect("first append (2-column schema)");

    let _ = state
        .store_file_series_from_parquet(
            id,
            &parquet_bytes_with_extra_column(&[4, 5, 6]),
            Some("timestamp"),
        )
        .await
        .expect("additive schema evolution must be accepted before commit");

    let pending = state.query_records(id).await.expect("query pending");
    assert_eq!(pending.len(), 2);
    assert_ne!(
        pending[0].series_schema_fingerprint, pending[1].series_schema_fingerprint,
        "each historical table leaf retains its own schema fingerprint"
    );
    tx.commit_test().await.expect("commit");
}

/// Schema evolution remains valid when the earlier table leaf has already
/// committed in a prior transaction.
#[tokio::test]
async fn table_series_schema_evolution_against_committed_leaf_preserves_both_fingerprints() {
    let (_dir, mut persistence) = new_test_persistence().await;
    let id = series_id(&persistence, EntryType::TablePhysicalSeries);

    let tx1 = persistence.begin_test().await.expect("begin 1");
    {
        let state = tx1.state().expect("state 1");
        let _ = state
            .store_file_series_from_parquet(id, &parquet_bytes(&[1, 2, 3]), Some("timestamp"))
            .await
            .expect("first append (2-column schema)");
    }
    tx1.commit_test().await.expect("commit 1");

    let tx2 = persistence.begin_test().await.expect("begin 2");
    let state2 = tx2.state().expect("state 2");
    let _ = state2
        .store_file_series_from_parquet(
            id,
            &parquet_bytes_with_extra_column(&[4, 5, 6]),
            Some("timestamp"),
        )
        .await
        .expect("additive schema evolution must be accepted after commit");
    let committed = state2
        .query_records(id)
        .await
        .expect("query committed and pending");
    assert_eq!(committed.len(), 2);
    assert_ne!(
        committed[0].series_schema_fingerprint, committed[1].series_schema_fingerprint,
        "the committed and new leaves retain distinct schema fingerprints"
    );
}
