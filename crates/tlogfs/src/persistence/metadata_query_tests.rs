use super::*;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use query_foundation::metrics::ObjectStoreMetrics;

#[derive(Debug)]
struct Scan {
    columns: Vec<String>,
    filters: String,
}

#[derive(Debug)]
struct RecordingTable {
    inner: Arc<dyn TableProvider>,
    scans: Arc<std::sync::Mutex<Vec<Scan>>>,
}

#[async_trait]
impl TableProvider for RecordingTable {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let schema = self.schema();
        let columns = projection.map_or_else(
            || schema.fields().iter().map(|f| f.name().clone()).collect(),
            |indices| {
                indices
                    .iter()
                    .map(|i| schema.field(*i).name().clone())
                    .collect()
            },
        );
        self.scans.lock().expect("scans").push(Scan {
            columns,
            filters: filters
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" AND "),
        });
        self.inner.scan(state, projection, filters, limit).await
    }
}

async fn record_scans(state: &State) -> Arc<std::sync::Mutex<Vec<Scan>>> {
    let session = &state.session_context;
    let inner = session
        .table_provider("delta_table")
        .await
        .expect("Delta provider");
    let scans = Arc::new(std::sync::Mutex::new(Vec::new()));
    _ = session
        .deregister_table("delta_table")
        .expect("replace Delta provider");
    _ = session
        .register_table(
            "delta_table",
            Arc::new(RecordingTable {
                inner,
                scans: scans.clone(),
            }),
        )
        .expect("record Delta scans");
    scans
}

async fn fixture() -> (tempfile::TempDir, OpLogPersistence, FileID) {
    let dir = tempfile::tempdir().expect("tempdir");
    let persistence = OpLogPersistence::create_test(dir.path().join("pond").to_str().unwrap())
        .await
        .expect("create");
    let pond = persistence.pond_id().parse().expect("pond UUID");
    let id = FileID::new_in_partition(
        FileID::root_for(pond).part_id(),
        EntryType::FilePhysicalVersion,
        pond,
    );
    (dir, persistence, id)
}

async fn commit_rows(persistence: &mut OpLogPersistence, rows: Vec<OplogEntry>) {
    let tx = persistence.begin_test().await.expect("begin fixture");
    tx.state()
        .expect("state")
        .inner
        .lock()
        .await
        .records
        .extend(rows);
    tx.commit_test().await.expect("commit fixture");
}

async fn measured_snapshot(
    table: &DeltaTable,
) -> Result<(DeltaTable, Arc<ObjectStoreMetrics>), Box<dyn std::error::Error>> {
    use deltalake::DeltaTableBuilder;
    use query_foundation::testkit::InstrumentedObjectStore;

    let metrics = Arc::new(ObjectStoreMetrics::default());
    let store =
        InstrumentedObjectStore::new(table.object_store(), metrics.clone()).with_ordered_listing();
    let url = Url::parse("memory:///")?;
    let measured = DeltaTableBuilder::from_url(url.clone())?
        .with_storage_backend(Arc::new(store), url)
        .load()
        .await?;
    assert_eq!(measured.version(), table.version());
    metrics.reset();
    Ok((measured, metrics))
}

fn row(id: FileID, version: i64) -> OplogEntry {
    // Decreasing mtimes must not override logical version ordering.
    OplogEntry::new_small_file(id, 1000 - version, version, vec![version as u8; 4096], 2)
}

#[test]
fn recording_groups_revision_and_payload_by_lookup_in_one_snapshot() {
    use utilities::sprintr::{Argument, Logger, Message, Renderer, span};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut logger = Logger::new(Vec::new());
    logger.start().unwrap();
    let (file, transaction, snapshot) = logger.with_default(|| {
        runtime.block_on(async {
            let (_dir, mut persistence, id) = fixture().await;
            commit_rows(&mut persistence, vec![row(id, 3)]).await;
            let tx = persistence.begin_test().await.unwrap();
            let state = tx.state().unwrap();
            let mut inner = state.inner.lock().await;
            let _root = span!("read twice").enter();
            for _ in 0..2 {
                assert_eq!(inner.query_latest_record(id).await.unwrap().version, 3);
            }
            // A directory-only miss needs no payload. A pending file needs neither query.
            assert!(
                inner
                    .query_latest_directory_record(id)
                    .await
                    .unwrap()
                    .is_none()
            );
            inner.records.push(row(id, 4));
            assert_eq!(inner.query_latest_record(id).await.unwrap().version, 4);
            (
                id.to_string(),
                inner.txn_id.to_string(),
                inner.table.version().unwrap().to_string(),
            )
        })
    });

    let mut reader = Renderer::default();
    let mut lookups = Vec::new();
    let mut phases = Vec::new();
    for event in serde_json::Deserializer::from_slice(&logger.into_inner()).into_iter::<Message>() {
        let event = event.unwrap();
        _ = reader.render(&event).unwrap();
        let statement = reader.statement(event.attrs["log.statement"]).unwrap();
        let field = |key: &str| {
            statement.refs.iter().find_map(|refs| {
                refs.get(key)
                    .map(|binding| event.args[binding.argument].clone())
            })
        };
        if let Some(kind) = field("watertown.oplog.lookup") {
            assert_eq!(
                field("watertown.file.id"),
                Some(Argument::String(file.clone()))
            );
            assert_eq!(
                field("watertown.oplog.transaction_id"),
                Some(Argument::String(transaction.clone()))
            );
            assert_eq!(
                field("watertown.oplog.snapshot"),
                Some(Argument::String(snapshot.clone()))
            );
            lookups.push(kind);
        }
        if let Some(step) = field("watertown.oplog.phase") {
            let request = &event.context["watertown.requested_by"].entity;
            phases.push((request.clone(), step, field("watertown.file.version")));
        }
    }
    let text = |s: &str| Argument::String(s.to_owned());
    assert_eq!(lookups, ["node", "node", "directory"].map(text));
    assert_eq!(phases.len(), 5);
    for pair in phases[..4].chunks_exact(2) {
        assert_eq!(pair[0].0, pair[1].0);
        assert_eq!(pair[0].1, text("revision"));
        assert_eq!(pair[1].1, text("payload"));
        assert_eq!(pair[1].2, Some(Argument::Unsigned(3)));
    }
    assert_ne!(phases[0].0, phases[2].0);
    assert_eq!(phases[4].1, text("revision"));
}

#[test]
fn recording_distinguishes_missing_hints_retries_and_pending_table_reads()
-> Result<(), Box<dyn std::error::Error>> {
    use utilities::sprintr::{Argument, Logger, Message, Renderer, span};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut logger = Logger::new(Vec::new());
    logger.start()?;
    let (id, missing, transaction, snapshot) = logger.with_default(|| {
        runtime.block_on(async {
            let (_dir, mut persistence, file) = fixture().await;
            let series = || {
                FileID::new_in_partition(
                    file.part_id(),
                    EntryType::TablePhysicalSeries,
                    file.pond_id(),
                )
            };
            let id = series();
            let missing = series();
            commit_rows(&mut persistence, vec![row(id, 3)]).await;
            let empty = OplogEntry::new_small_file(id, 200, 4, Vec::new(), 2);
            commit_rows(&mut persistence, vec![empty]).await;
            let tx = persistence.begin_test().await?;
            let state = tx.state()?;
            let mut inner = state.inner.lock().await;
            let _root = span!("read native tables").enter();
            assert!(inner.latest_version_candidates(missing).await?.is_empty());
            let candidates = inner.latest_version_candidates(id).await?;
            let payload = candidates.iter().find(|v| v.size > 0).expect("payload");
            assert_eq!(payload.version, 3);

            // An imported row needs a comparison until the allocator knows the snapshot maximum.
            inner.records.push(row(id, 5));
            let imported = inner.latest_table_content(id).await?.expect("import");
            assert_eq!(imported.version, 5);
            let next = inner.allocate_version_for_write(id).await?;
            inner.records.push(row(id, next));
            let appended = inner.latest_table_content(id).await?.expect("append");
            assert_eq!(appended.version, 6);
            Ok::<_, Box<dyn std::error::Error>>((
                id,
                missing,
                inner.txn_id,
                inner.table.version().expect("snapshot"),
            ))
        })
    })?;

    let text = |s: &str| Argument::String(s.into());
    let number = |n| Some(Argument::Unsigned(n));
    let mut reader = Renderer::default();
    let mut plans = Vec::new();
    for event in serde_json::Deserializer::from_slice(&logger.into_inner()).into_iter::<Message>() {
        let event = event?;
        _ = reader.render(&event)?;
        let statement = reader
            .statement(event.attrs["log.statement"])
            .expect("statement");
        let field = |key: &str| {
            statement.refs.iter().find_map(|refs| {
                refs.get(key)
                    .map(|binding| event.args[binding.argument].clone())
            })
        };
        let Some(plan) = field("watertown.oplog.read_plan") else {
            continue;
        };
        assert_eq!(
            field("watertown.oplog.transaction_id"),
            Some(text(&transaction.to_string()))
        );
        assert_eq!(
            field("watertown.oplog.snapshot"),
            Some(text(&snapshot.to_string()))
        );
        let expected = if plan == text("unrestricted") {
            missing
        } else {
            id
        };
        assert_eq!(
            field("watertown.file.id"),
            Some(text(&expected.to_string()))
        );
        plans.push((
            field("watertown.oplog.table_read").expect("read kind"),
            plan,
            field("watertown.oplog.version_floor"),
            field("watertown.oplog.pending_version"),
        ));
    }
    assert_eq!(
        plans,
        [
            (text("latest_version"), text("unrestricted"), None, None),
            (text("latest_version"), text("suffix"), number(4), None),
            (text("latest_version"), text("retry_full"), number(4), None),
            (text("raw"), text("suffix"), number(3), None),
            (text("raw"), text("pending_after_lookup"), None, number(5)),
            (text("raw"), text("pending"), None, number(6)),
        ]
    );
    Ok(())
}

async fn append_metadata(
    table: &mut DeltaTable,
    info: HashMap<String, serde_json::Value>,
) -> Result<(), TLogFSError> {
    use deltalake::kernel::transaction::CommitBuilder;
    use deltalake::protocol::DeltaOperation;

    let committed = CommitBuilder::default()
        .with_app_metadata(info)
        .build(
            Some(table.snapshot()?),
            table.log_store().clone(),
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
        )
        .await?;
    table.state = Some(committed.snapshot);
    Ok(())
}

#[tokio::test]
async fn startup_reads_only_the_pinned_tip_until_maintenance_adds_a_suffix()
-> Result<(), Box<dyn std::error::Error>> {
    let (_dir, mut persistence, id) = fixture().await;
    for v in 1..=8 {
        commit_rows(&mut persistence, vec![row(id, v)]).await;
    }
    deltalake::checkpoints::create_checkpoint(persistence.table(), None).await?;
    let (pinned, reads) = measured_snapshot(persistence.table()).await?;
    let seq = persistence.last_txn_seq();
    let owner = persistence.pond_id().to_owned();
    let mut table = persistence.table().clone();
    let maintenance = PondTxnMetadata::new(seq + 100, PondUserMetadata::new(vec![]));
    append_metadata(&mut table, maintenance.to_delta_maintenance_metadata()).await?;
    let (maintained, suffix_reads) = measured_snapshot(&table).await?;

    // The directory now contains a newer local transaction than either reader.
    let mut future = PondTxnMetadata::new(seq + 1, PondUserMetadata::new(vec![]));
    future.pond_id = owner.clone();
    append_metadata(&mut table, future.to_delta_metadata()).await?;
    for (snapshot, meter, expected_gets) in [(&pinned, reads, 1), (&maintained, suffix_reads, 2)] {
        let state = Startup::read(snapshot).await?;
        assert_eq!(state.confirmed_owner(snapshot)?, Some((owner.as_str(), 1)));
        let (local, seqs, _) = state
            .resolve(snapshot, Identity::Cached(uuid7::uuid7().to_string()))
            .await?;
        assert_eq!(local, owner);
        assert_eq!(seqs[&local], seq);
        let work = meter.snapshot();
        assert_eq!(work.object_gets, expected_gets, "{work:?}");
        assert_eq!(work.list_calls, 0, "{work:?}");
    }
    Ok(())
}

#[tokio::test]
async fn startup_confirms_local_origin_only_with_an_active_partition()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("pond");
    std::fs::create_dir_all(&path)?;
    let local = uuid7::uuid7();
    let foreign = uuid7::uuid7();
    let mut persistence = OpLogPersistence::create_empty(&path, local.to_string()).await?;
    let empty = OpLogPersistence::open_with_cached_id(&path, local.to_string()).await?;
    assert_eq!(empty.pond_id(), local.to_string());
    assert_eq!(OpLogPersistence::peek_pond_id(&path).await?, None);

    // The commit belongs to the local writer, but the only active partition
    // belongs to another pond. Neither the writer nor the cache can win here.
    let id = FileID::new_in_partition(
        FileID::root_for(local).part_id(),
        EntryType::FilePhysicalVersion,
        local,
    );
    commit_rows(&mut persistence, vec![row(id.with_pond_id(foreign), 1)]).await;
    let table = persistence.table();
    let startup = Startup::read(table).await?;
    assert_eq!(startup.confirmed_owner(table)?, None);
    let sole = OpLogPersistence::open_with_cached_id(&path, local.to_string()).await?;
    assert_eq!(sole.pond_id(), foreign.to_string());
    assert_eq!(
        OpLogPersistence::peek_pond_id(&path).await?,
        Some(foreign.to_string())
    );

    commit_rows(&mut persistence, vec![row(id, 1)]).await;
    let table = persistence.table();
    let startup = Startup::read(table).await?;
    let (owner, examined) = startup.confirmed_owner(table)?.expect("active local file");
    assert_eq!(owner, local.to_string());
    assert!((1..=2).contains(&examined));
    let mixed = OpLogPersistence::open_with_cached_id(&path, foreign.to_string()).await?;
    assert_eq!(mixed.pond_id(), local.to_string());
    assert_eq!(
        OpLogPersistence::peek_pond_id(&path).await?,
        Some(local.to_string())
    );
    Ok(())
}

#[tokio::test]
async fn startup_resolves_mixed_ponds_before_assigning_legacy_sequences()
-> Result<(), Box<dyn std::error::Error>> {
    let (_dir, mut persistence, id) = fixture().await;
    let path = persistence.store_path().to_owned();
    let local = persistence.pond_id().to_owned();
    let foreign = uuid7::uuid7();
    commit_rows(&mut persistence, vec![row(id.with_pond_id(foreign), 1)]).await;

    let mut table = persistence.table().clone();
    for (owner, seq) in [(foreign.to_string(), 91), (String::new(), 7)] {
        let mut meta = PondTxnMetadata::new(
            seq,
            PondUserMetadata::new(vec!["internal".into(), "apply_pulled_bundle".into()]),
        );
        meta.pond_id = owner;
        append_metadata(&mut table, meta.to_delta_metadata()).await?;
    }
    append_metadata(&mut table, HashMap::new()).await?;
    let gap = table.snapshot()?.version();
    let mut retry = PondTxnMetadata::new(3, PondUserMetadata::new(vec!["retry".into()]));
    retry.pond_id = local.clone();
    let mut info = retry.to_delta_metadata();
    // The append was prepared before the two imports and landed after them.
    _ = info.insert(startup::SINGLE_POND_BASE.into(), 2.into());
    append_metadata(&mut table, info).await?;
    // An expired maintenance commit must not hide the retained foreign sequence.
    deltalake::checkpoints::create_checkpoint(&table, None).await?;
    std::fs::remove_file(path.join("_delta_log").join(format!("{gap:020}.json")))?;
    let mut opened = OpLogPersistence::open_with_cached_id(&path, foreign.to_string()).await?;
    assert_eq!(opened.pond_id(), local);
    assert_eq!(opened.last_txn_seq(), 7);
    assert_eq!(opened.last_txn_seq_for(&foreign.to_string()), 91);
    assert_eq!(
        OpLogPersistence::peek_pond_id(&path).await?,
        Some(local.clone())
    );
    commit_rows(&mut opened, vec![row(id, 2)]).await;
    let reopened = OpLogPersistence::open(&path, local).await?;
    assert_eq!(reopened.last_txn_seq(), 8);
    assert_eq!(reopened.last_txn_seq_for(&foreign.to_string()), 91);
    Ok(())
}

#[tokio::test]
async fn malformed_transaction_cannot_reset_the_allocator() -> Result<(), Box<dyn std::error::Error>>
{
    let (_dir, persistence, _) = fixture().await;
    let mut table = persistence.table().clone();
    append_metadata(
        &mut table,
        HashMap::from([("pond_txn".into(), "damaged".into())]),
    )
    .await?;
    let result =
        OpLogPersistence::open(persistence.store_path(), persistence.pond_id().to_owned()).await;
    assert!(
        matches!(result, Err(error) if error.to_string().contains("invalid pond_txn at Delta version 2"))
    );
    Ok(())
}

#[tokio::test]
async fn ordinary_append_preserves_expired_commit_history_after_a_checkpoint()
-> Result<(), Box<dyn std::error::Error>> {
    use std::time::{Duration, SystemTime};

    let (_dir, mut persistence, id) = fixture().await;
    let log = persistence.store_path().join("_delta_log");
    let root = log.join(format!("{:020}.json", 1));
    let original = std::fs::read(&root)?;
    commit_rows(&mut persistence, vec![row(id, 1)]).await;
    deltalake::checkpoints::create_checkpoint(persistence.table(), None).await?;

    // Leave the checkpoint and its commit current, but make the preceding
    // commits older than Delta's default 30-day retention.
    let old = SystemTime::now() - Duration::from_secs(31 * 86_400);
    for version in 0..=1 {
        std::fs::File::open(log.join(format!("{version:020}.json")))?.set_modified(old)?;
    }
    commit_rows(&mut persistence, vec![row(id, 2)]).await;
    assert_eq!(std::fs::read(root)?, original);
    Ok(())
}

#[tokio::test]
async fn selected_table_leaves_verify_hints_and_recover_live_positions_once()
-> Result<(), Box<dyn std::error::Error>> {
    use tinyfs::persistence::TableLeafResolver;

    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::TablePhysicalSeries,
        file.pond_id(),
    );
    let rows = [(3, "a"), (7, "b"), (11, "a")].map(|(version, hash)| {
        let mut entry = row(id, version);
        entry.logical_leaf_hash = Some(hash.to_owned());
        entry.logical_count = Some(1);
        entry
    });
    commit_rows(&mut persistence, rows.to_vec()).await;
    let tx = persistence.begin_test().await?;
    let state = tx.state()?;
    let scans = record_scans(&state).await;
    let cached = Arc::new(tinyfs::CachingPersistence::new(state.clone()));
    let lookup = TableLeafResolver::new(cached.clone(), id)?;
    assert_eq!(
        lookup.resolve(1, "b", RecordName::first(7)).await?.version,
        7
    );
    {
        let mut scans = scans.lock().expect("scans");
        assert_eq!(scans.len(), 1, "{scans:?}");
        assert!(scans[0].filters.contains("version"), "{scans:?}");
        scans.clear();
    }
    for hint in [3, 99] {
        let lookup = TableLeafResolver::new(cached.clone(), id)?;
        assert_eq!(
            lookup
                .resolve(1, "b", RecordName::first(hint))
                .await?
                .version,
            7
        );
        assert_eq!(
            lookup.resolve(2, "a", RecordName::first(1)).await?.version,
            11
        );
        assert!(
            lookup
                .resolve(0, "wrong", RecordName::first(3))
                .await
                .is_err()
        );
        let mut scans = scans.lock().expect("scans");
        assert_eq!(scans.len(), 2, "one hint and one shared listing: {scans:?}");
        scans.clear();
    }
    tx.commit_test().await?;
    assert!(lookup.resolve(1, "b", RecordName::first(7)).await.is_err());
    let mut invalid = row(id, 14);
    invalid.size = Some(-1);
    commit_rows(&mut persistence, vec![invalid]).await;
    let tx = persistence.begin_test().await?;
    let state = tx.state()?;
    let scans = record_scans(&state).await;
    let lookup = TableLeafResolver::new(Arc::new(state), id)?;
    let error = lookup
        .resolve(1, "b", RecordName::first(14))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("size"), "{error}");
    assert_eq!(
        scans.lock().expect("scans").len(),
        1,
        "failed read must not retry"
    );
    Ok(())
}

#[tokio::test]
async fn latest_version_floor_uses_only_live_files_of_the_requested_node() -> Result<(), TLogFSError>
{
    let (_dir, mut persistence, id) = fixture().await;
    let pond = id.pond_id().to_string();
    let part = id.part_id().to_string();
    let node = id.node_id().to_string();
    let floor = |table: &DeltaTable| latest_version_floor(table, &pond, &part, &node);
    assert_eq!(floor(persistence.table())?, None);

    let sibling = FileID::new_in_partition(id.part_id(), id.entry_type(), id.pond_id());
    let mut foreign = row(id, 100);
    foreign.pond_id = uuid7::uuid7().to_string();
    let mut elsewhere = row(id, 200);
    elsewhere.part_id = FileID::new_physical_dir_id(id.pond_id()).part_id();
    commit_rows(
        &mut persistence,
        vec![row(id, 3), row(id, 7), row(sibling, 90), foreign, elsewhere],
    )
    .await;
    let prior = persistence.table().clone();
    commit_rows(&mut persistence, vec![row(id, 11)]).await;
    assert_eq!(floor(&prior)?, Some(3));
    assert_eq!(floor(persistence.table())?, Some(11));
    for (snapshot, expected) in [(&prior, 3), (persistence.table(), 11)] {
        let floors = latest_version_floors(snapshot, &pond, &part)?;
        assert_eq!(floors[&node], expected);
        assert_eq!(floors[&sibling.node_id().to_string()], 90);
    }
    Ok(())
}

#[tokio::test]
async fn latest_reads_only_selected_payload_and_preserves_identity() {
    let (_dir, mut persistence, id) = fixture().await;
    let directory =
        FileID::new_in_partition(id.part_id(), EntryType::DirectoryPhysical, id.pond_id());
    let mut rows: Vec<_> = (1..=16).map(|version| row(id, version)).collect();
    let mut tied = row(id, 16);
    tied.timestamp += 1;
    tied.content = Some(b"newer timestamp".to_vec());
    tied.size = Some(15);
    rows.push(tied);
    let mut foreign = row(id, 100);
    foreign.pond_id = uuid7::uuid7().to_string();
    rows.push(foreign.clone());
    rows.extend(
        (1..=8).map(|v| OplogEntry::new_inline(directory, 1000 - v, v, vec![v as u8; 4096], 2)),
    );
    let mut not_directory = row(directory, 50);
    not_directory.file_type = EntryType::FilePhysicalVersion;
    rows.push(not_directory);
    commit_rows(&mut persistence, rows).await;

    let tx = persistence.begin_test().await.expect("begin read");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let mut inner = state.inner.lock().await;
    inner.records.push(foreign);
    let latest = inner.query_latest_record(id).await.expect("latest");
    assert_eq!(latest.version, 16);
    assert_eq!(
        latest.content.as_deref(),
        Some(b"newer timestamp".as_slice())
    );
    let latest_dir = inner
        .query_latest_directory_record(directory)
        .await
        .expect("directory")
        .expect("directory exists");
    assert_eq!(latest_dir.version, 8);
    {
        let scans = scans.lock().expect("scans");
        let payloads: Vec<_> = scans
            .iter()
            .filter(|s| s.columns.iter().any(|c| c == "content"))
            .collect();
        assert_eq!(payloads.len(), 2, "{scans:?}");
        for scan in payloads {
            assert!(
                scan.filters.contains("version = Int64(16)")
                    || scan.filters.contains("version = Int64(8)"),
                "payload scans must select an exact version, not sort all historical content: {scan:?}"
            );
        }
    }
    inner.records.push(row(id, 17));
    assert_eq!(
        inner
            .query_latest_record(id)
            .await
            .expect("pending latest")
            .version,
        17
    );
    inner.records.push(OplogEntry::new_inline(
        directory,
        1,
        9,
        b"pending".to_vec(),
        3,
    ));
    assert_eq!(
        inner
            .query_latest_directory_record(directory)
            .await
            .expect("pending dir")
            .unwrap()
            .version,
        9
    );
}

#[tokio::test]
async fn version_metadata_excludes_payload_and_preserves_live_membership() {
    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::FilePhysicalSeries,
        file.pond_id(),
    );
    let mut rows: Vec<_> = (1..=16)
        .map(|v| {
            let mut r = row(id, v);
            r.min_event_time = Some(v * 10);
            r.max_event_time = Some(v * 10 + 1);
            r.extended_attributes = Some(r#"{"timestamp_column":"ts"}"#.to_string());
            r.logical_leaf_hash = Some(format!("leaf-{v}"));
            r.logical_count = Some(4096);
            r.series_schema_fingerprint = Some("schema".to_string());
            r
        })
        .collect();
    rows[15].collapsed_from = Some(4);
    rows[15].collapsed_through = Some(12);
    let mut foreign = rows[0].clone();
    foreign.pond_id = uuid7::uuid7().to_string();
    foreign.version = 100;
    rows.push(foreign.clone());
    commit_rows(&mut persistence, rows).await;

    let tx = persistence.begin_test().await.expect("begin metadata");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    state
        .inner
        .lock()
        .await
        .records
        .extend([row(id, 17), foreign]);
    let versions = state.list_file_versions(id).await.expect("versions");
    assert_eq!(
        versions.iter().map(|v| v.version).collect::<Vec<_>>(),
        vec![1, 2, 3, 13, 14, 15, 16, 17]
    );
    for info in &versions {
        assert_eq!(info.size, 4096);
        assert_eq!(
            info.blake3.as_deref(),
            Some(
                blake3::hash(&vec![info.version as u8; 4096])
                    .to_hex()
                    .as_str()
            )
        );
    }
    let exact = state
        .file_version_info(id, RecordName::first(4))
        .await
        .expect("superseded exact version")
        .unwrap();
    let metadata = exact.extended_metadata.expect("extended metadata");
    assert_eq!(metadata.min_event_time, Some(40));
    assert_eq!(metadata.max_event_time, Some(41));
    assert_eq!(metadata.logical_leaf_hash.as_deref(), Some("leaf-4"));
    assert_eq!(metadata.logical_count, Some(4096));
    assert_eq!(
        metadata.series_schema_fingerprint.as_deref(),
        Some("schema")
    );
    assert_eq!(
        metadata
            .attributes
            .as_ref()
            .map(tinyfs::LogicalAttributes::as_value),
        Some(&serde_json::json!({"timestamp_column":"ts"}))
    );
    assert!(
        state
            .file_version_info(id, RecordName::first(999))
            .await
            .expect("missing version")
            .is_none()
    );
    {
        let scans = scans.lock().expect("scans");
        assert!(!scans.is_empty());
        for scan in scans.iter() {
            assert!(
                !scan
                    .columns
                    .iter()
                    .any(|c| c == "content" || c == "bao_outboard"),
                "metadata query must not load payload columns: {scan:?}"
            );
        }
    }
    scans.lock().expect("scans").clear();
    assert_eq!(
        state
            .file_version_info(id, RecordName::first(17))
            .await
            .expect("pending version")
            .unwrap()
            .size,
        4096
    );
    assert!(
        scans.lock().expect("scans").is_empty(),
        "pending exact version needs no committed query"
    );
}

#[tokio::test]
async fn version_metadata_handles_legacy_sizes_and_rejects_invalid_sizes() {
    let (_dir, mut persistence, id) = fixture().await;
    let mut legacy = row(id, 1);
    legacy.size = None;
    let large = OplogEntry::new_large_file(id, 2, 2, "large".to_string(), 131072, 2);
    let mut invalid = row(id, 3);
    invalid.size = Some(-1);
    let mut missing = row(id, 4);
    missing.size = None;
    missing.content = None;
    commit_rows(&mut persistence, vec![legacy, large, invalid, missing]).await;
    let tx = persistence.begin_test().await.expect("begin sizes");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    assert_eq!(
        state
            .file_version_info(id, RecordName::first(1))
            .await
            .expect("legacy")
            .unwrap()
            .size,
        4096
    );
    scans.lock().expect("scans").clear();
    assert_eq!(
        state
            .file_version_info(id, RecordName::first(2))
            .await
            .expect("large")
            .unwrap()
            .size,
        131072
    );
    assert!(
        scans
            .lock()
            .expect("scans")
            .iter()
            .all(|s| !s.columns.iter().any(|c| c == "content"))
    );
    assert!(
        state
            .file_version_info(id, RecordName::first(3))
            .await
            .expect_err("negative size")
            .to_string()
            .contains("size")
    );
    assert!(
        state
            .file_version_info(id, RecordName::first(4))
            .await
            .expect_err("missing size and content")
            .to_string()
            .contains("size")
    );
}

#[tokio::test]
async fn object_store_version_reads_resolve_record_once() {
    use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, path::Path};

    let (_dir, mut persistence, id) = fixture().await;
    let content: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
    let mut rows: Vec<_> = (1..=16).map(|version| row(id, version)).collect();
    rows[15].content = Some(content.clone());
    rows[15].blake3 = Some(blake3::hash(&content).to_hex().to_string());
    let mut foreign = row(id, 16);
    foreign.pond_id = uuid7::uuid7().to_string();
    rows.push(foreign.clone());
    commit_rows(&mut persistence, rows).await;

    let tx = persistence.begin_test().await.expect("begin object reads");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let store = provider::TinyFsObjectStore::new(state.clone());
    let path = Path::from(provider::TinyFsPathBuilder::specific_version(
        &id,
        RecordName::first(16),
    ));
    for (range, expected) in [
        (GetRange::Bounded(10..27), 10..27),
        (GetRange::Offset(4080), 4080..4096),
        (GetRange::Suffix(9), 4087..4096),
        (GetRange::Bounded(4090..5000), 4090..4096),
    ] {
        scans.lock().expect("scans").clear();
        let result = store
            .get_opts(
                &path,
                GetOptions {
                    range: Some(range),
                    ..Default::default()
                },
            )
            .await
            .expect("range");
        assert_eq!(result.range, expected);
        assert_eq!(result.meta.size, content.len() as u64);
        assert_eq!(
            result.bytes().await.expect("range bytes").as_ref(),
            &content[expected.start as usize..expected.end as usize]
        );
        assert_eq!(
            scans.lock().expect("scans").len(),
            1,
            "version metadata and content must share one lookup"
        );
    }
    scans.lock().expect("scans").clear();
    assert_eq!(
        store
            .get(&path)
            .await
            .expect("full get")
            .bytes()
            .await
            .expect("full bytes")
            .as_ref(),
        content
    );
    assert_eq!(scans.lock().expect("scans").len(), 1);

    scans.lock().expect("scans").clear();
    let conditional = store
        .get_opts(
            &path,
            GetOptions {
                if_match: Some("*".to_string()),
                range: Some(GetRange::Bounded(10..27)),
                ..Default::default()
            },
        )
        .await
        .expect("satisfied precondition");
    assert_eq!(
        conditional
            .bytes()
            .await
            .expect("conditional body")
            .as_ref(),
        &content[10..27]
    );
    assert!(
        !scans.lock().expect("scans")[0]
            .columns
            .iter()
            .any(|column| column == "content")
    );
    let latest = Path::from(provider::TinyFsPathBuilder::all_versions(&id));
    assert_eq!(
        store
            .get(&latest)
            .await
            .expect("latest get")
            .bytes()
            .await
            .expect("latest bytes")
            .as_ref(),
        content
    );

    let pending_content = b"pending version contents";
    let pending = OplogEntry::new_small_file(id, 1, 17, pending_content.to_vec(), 3);
    state.inner.lock().await.records.extend([pending, foreign]);
    scans.lock().expect("scans").clear();
    let pending_path = Path::from(provider::TinyFsPathBuilder::specific_version(
        &id,
        RecordName::first(17),
    ));
    assert_eq!(
        store
            .get_range(&pending_path, 3..10)
            .await
            .expect("pending range")
            .as_ref(),
        &pending_content[3..10]
    );
    assert!(
        scans.lock().expect("scans").is_empty(),
        "pending content must not query committed rows"
    );

    let missing = Path::from(provider::TinyFsPathBuilder::specific_version(
        &id,
        RecordName::first(999),
    ));
    assert!(matches!(
        store.get_range(&missing, 0..1).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn sql_and_event_time_share_only_complete_live_membership()
-> Result<(), Box<dyn std::error::Error>> {
    use provider::query_foundation_adapter::capture_tinyfs_snapshot;
    use query_foundation::{overlap::OverlapPolicy, snapshot::EventTimeContract};
    use tinyfs::arrow::ParquetExt;

    let (_dir, mut persistence, _) = fixture().await;
    let name = "/readings.series";
    let batch = |value: i64| {
        arrow::record_batch::RecordBatch::try_from_iter([(
            "timestamp",
            Arc::new(Int64Array::from(vec![value])) as arrow::array::ArrayRef,
        )])
    };
    let tx = persistence.begin_test().await?;
    let root = tx.root().await?;
    for value in [10, 20] {
        _ = root
            .write_series_from_batch(name, &batch(value)?, None)
            .await?;
    }
    let id = root.get_node_path(name).await?.id();
    tx.commit_test().await?;

    let tx = persistence.begin_test().await?;
    let state = tx.state()?;
    let context = state.as_provider_context();
    let scans = record_scans(&state).await;
    let latest = provider::create_latest_table_provider(id, &context).await?;
    assert_eq!(
        context
            .datafusion_session
            .read_table(latest)?
            .count()
            .await?,
        1
    );
    scans.lock().expect("scans").clear();
    let capture = async || {
        capture_tinyfs_snapshot(
            &context,
            id,
            "live",
            batch(10)?.schema(),
            Some(EventTimeContract::new("timestamp")),
            OverlapPolicy::PreserveAll,
        )
        .await
    };
    let listings = || {
        scans
            .lock()
            .expect("scans")
            .iter()
            .filter(|scan| {
                scan.columns
                    .iter()
                    .any(|column| column == "logical_leaf_hash")
                    && !scan.columns.iter().any(|column| column == "content")
                    && !scan.filters.contains("version")
            })
            .count()
    };
    let first = capture().await?;
    assert_eq!(first.snapshot().chunks().len(), 2);
    let sql = provider::create_listing_table_provider(id, &state.as_provider_context()).await?;
    assert_eq!(
        context.datafusion_session.read_table(sql)?.count().await?,
        2
    );
    assert_eq!(listings(), 1);

    _ = tx
        .root()
        .await?
        .write_series_from_batch(name, &batch(15)?, None)
        .await?;
    assert!(first.latest_by_event_time(None).await.is_err());
    let sql = provider::create_listing_table_provider(id, &context).await?;
    assert_eq!(
        context.datafusion_session.read_table(sql)?.count().await?,
        3
    );
    let second = capture().await?;
    assert_eq!(second.snapshot().chunks().len(), 3);
    assert_eq!(second.latest_by_event_time(None).await?, batch(20)?);
    assert_eq!(listings(), 2);
    Ok(())
}

#[tokio::test]
async fn append_preserves_committed_parquet_footer() -> Result<(), Box<dyn std::error::Error>> {
    use datafusion::datasource::listing::ListingTableUrl;
    use object_store::{ObjectStore, ObjectStoreExt, path::Path};
    use provider::TinyFsPathBuilder;
    use tokio::io::AsyncWriteExt;

    async fn append(
        root: &tinyfs::WD,
        time_ms: i64,
        mtime: i64,
    ) -> crate::test_utils::StdTestResult {
        let bytes =
            utilities::test_helpers::generate_parquet_with_timestamps(vec![(time_ms, 1.0)])?;
        let mut writer = root
            .async_writer_path_with_type("/cpu.series", EntryType::TablePhysicalSeries)
            .await?;
        writer.set_mtime(mtime);
        writer.write_all(&bytes).await?;
        _ = writer.infer_temporal_bounds().await?;
        Ok(())
    }

    const MTIME: i64 = 1_700_000_000_123_456;
    let (_dir, mut persistence, _) = fixture().await;
    let tx = persistence.begin_test().await?;
    let root = tx.root().await?;
    append(&root, 1000, MTIME).await?;
    let id = root.get_node_path("/cpu.series").await?.id();
    tx.commit_test().await?;

    let tx = persistence.begin_test().await?;
    let state = tx.state()?;
    let session = &state.session_context;
    let runtime = session.runtime_env();
    let version_url = |v| {
        ListingTableUrl::parse(TinyFsPathBuilder::url_specific_version(
            &id,
            RecordName::first(v),
        ))
    };
    let url = version_url(1)?;
    let store = runtime.object_store(&url)?;
    let prefix = Path::from(TinyFsPathBuilder::all_versions(&id));
    let path = url.prefix();
    let first = store.head(path).await?;
    assert_eq!(first.last_modified.timestamp_micros(), MTIME);
    assert_eq!(store.get(path).await?.meta, first);
    let listed: Vec<_> = store.list(Some(&prefix)).try_collect().await?;
    assert_eq!(listed, [first.clone()]);

    let scans = record_scans(&state).await;
    let reads_content = |scan: &Scan| scan.columns.iter().any(|column| column == "content");
    _ = session
        .read_parquet(url.as_str(), Default::default())
        .await?;
    assert!(
        scans.lock().expect("scans").iter().any(reads_content),
        "cold inference must fetch the footer"
    );
    let cache = runtime.cache_manager.get_file_metadata_cache();
    let cached = cache.get(path).expect("cached v1 footer");

    // A replicated append can have an earlier mtime than the preceding version.
    append(&tx.root().await?, 2000, MTIME - 1).await?;
    let second = store.head(version_url(2)?.prefix()).await?;
    assert_eq!(second.last_modified.timestamp_micros(), MTIME - 1);
    let current = store.head(path).await?;
    assert_eq!(current, first);
    assert!(cached.is_valid_for(&current));

    scans.lock().expect("scans").clear();
    _ = session
        .read_parquet(url.as_str(), Default::default())
        .await?;
    {
        let scans = scans.lock().expect("scans");
        assert!(
            !scans.iter().any(reads_content),
            "warm inference read payload: {scans:?}"
        );
    }
    tx.commit_test().await?;

    let tx = persistence.begin_test().await?;
    let store = provider::TinyFsObjectStore::new(tx.state()?);
    let listed: Vec<_> = store.list(Some(&prefix)).try_collect().await?;
    assert_eq!(listed, [first, second]);
    Ok(())
}

#[tokio::test]
async fn object_store_metadata_checks_precede_content_access() {
    use object_store::{GetOptions, GetRange, ObjectStore, path::Path};

    let (_dir, mut persistence, id) = fixture().await;
    // The metadata exists, but the external content deliberately does not.
    commit_rows(
        &mut persistence,
        vec![OplogEntry::new_large_file(
            id,
            1,
            1,
            "missing-content".to_string(),
            100,
            2,
        )],
    )
    .await;
    let tx = persistence
        .begin_test()
        .await
        .expect("begin conditional reads");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let store = provider::TinyFsObjectStore::new(state);
    let path = Path::from(provider::TinyFsPathBuilder::specific_version(
        &id,
        RecordName::first(1),
    ));
    let head = store
        .get_opts(
            &path,
            GetOptions {
                head: true,
                range: Some(GetRange::Offset(1000)),
                ..Default::default()
            },
        )
        .await
        .expect("HEAD must not open content or validate a body range");
    assert_eq!(head.range, 0..100);
    assert!(head.bytes().await.expect("HEAD bytes").is_empty());

    for options in [
        GetOptions {
            if_none_match: Some("*".to_string()),
            ..Default::default()
        },
        GetOptions {
            if_match: Some("absent".to_string()),
            ..Default::default()
        },
        GetOptions {
            if_modified_since: Some(chrono::DateTime::<Utc>::MAX_UTC),
            ..Default::default()
        },
        GetOptions {
            if_unmodified_since: Some(chrono::DateTime::<Utc>::MIN_UTC),
            ..Default::default()
        },
    ] {
        let error = store
            .get_opts(&path, options)
            .await
            .expect_err("precondition");
        assert!(
            matches!(
                error,
                object_store::Error::NotModified { .. } | object_store::Error::Precondition { .. }
            ),
            "{error}"
        );
    }
    assert!(
        scans.lock().expect("scans").iter().all(|scan| !scan
            .columns
            .iter()
            .any(|column| column == "content" || column == "bao_outboard")),
        "HEAD and rejected conditions must remain metadata-only"
    );

    let error = store
        .get_opts(
            &path,
            GetOptions {
                range: Some(GetRange::Offset(101)),
                ..Default::default()
            },
        )
        .await
        .expect_err("invalid range");
    assert!(error.to_string().contains("Invalid range"), "{error}");
}

#[tokio::test]
async fn object_store_large_ranges_reuse_resolved_record() {
    use object_store::{ObjectStoreExt, path::Path};

    let (_dir, mut persistence, _) = fixture().await;
    let content: Vec<u8> = (0..crate::large_files::LARGE_FILE_THRESHOLD + 50000)
        .map(|i| (i % 251) as u8)
        .collect();
    let tx = persistence.begin_test().await.expect("begin large write");
    let root = tx.root().await.expect("root");
    root.write_file_path_from_slice("/large.dat", &content)
        .await
        .expect("write large");
    let id = root
        .get_node_path("/large.dat")
        .await
        .expect("large node")
        .id();
    tx.commit_test().await.expect("commit large");

    let tx = persistence.begin_test().await.expect("begin large read");
    let state = tx.state().expect("state");
    let version = state.list_file_versions(id).await.expect("versions")[0].version;
    let scans = record_scans(&state).await;
    let store = provider::TinyFsObjectStore::new(state);
    let path = Path::from(provider::TinyFsPathBuilder::specific_version(
        &id,
        RecordName::first(version),
    ));
    let middle = (content.len() / 2) as u64;
    assert_eq!(
        store
            .get_range(&path, middle..middle + 257)
            .await
            .expect("large range")
            .as_ref(),
        &content[middle as usize..middle as usize + 257]
    );
    assert_eq!(
        scans.lock().expect("scans").len(),
        1,
        "large range must use one record lookup"
    );
}

#[tokio::test]
async fn resolved_versions_preserve_wrapper_and_transaction_contracts() {
    let (_dir, mut persistence, id) = fixture().await;
    commit_rows(&mut persistence, vec![row(id, 1)]).await;
    let tx = persistence.begin_test().await.expect("begin resolved read");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let cached = tinyfs::CachingPersistence::new(state.clone());
    let resolved = cached
        .resolve_file_version(id, RecordName::first(1))
        .await
        .expect("resolve through wrapper")
        .unwrap();
    assert_eq!(resolved.info().size, 4096);
    assert_eq!(
        resolved
            .read_range(3..10)
            .await
            .expect("resolved range")
            .as_ref(),
        &[1; 7]
    );
    assert_eq!(
        scans.lock().expect("scans").len(),
        1,
        "wrapper must preserve backend resolution"
    );

    let ranged = state
        .resolve_file_version(id, RecordName::first(1))
        .await
        .expect("resolve range")
        .unwrap();
    let streamed = cached
        .resolve_file_version(id, RecordName::first(1))
        .await
        .expect("resolve stream")
        .unwrap();
    tx.commit_test().await.expect("close transaction");
    scans.lock().expect("scans").clear();
    assert!(
        ranged
            .read_range(0..1)
            .await
            .expect_err("closed range")
            .to_string()
            .contains("closed")
    );
    assert!(
        streamed
            .open()
            .await
            .err()
            .expect("closed stream")
            .to_string()
            .contains("closed")
    );
    assert!(
        scans.lock().expect("scans").is_empty(),
        "closed handles must not query storage"
    );
}

async fn materialize(
    root_id: FileID,
    context: &tinyfs::ProviderContext,
    source: &str,
    target: &str,
) {
    provider::factory::materialize_series::execute(
        serde_json::json!({"source": source, "target": target, "time_column": "timestamp"}),
        FactoryContext::new(context.clone(), root_id),
        provider::ExecutionContext::pond_readwriter(Vec::new()),
    )
    .await
    .unwrap_or_else(|error| panic!("materialize {source} -> {target}: {error}"));
}

#[tokio::test]
async fn materialization_selfmon_format_axes_prune_before_execution() {
    use datafusion::physical_plan::display::DisplayableExecutionPlan;
    use datafusion::prelude::{col, lit};
    use datafusion::scalar::ScalarValue;
    use tokio::io::AsyncWriteExt;

    for (field, unit, grouped, joined) in [
        ("ts", "rfc3339", false, true),
        ("timestamp", "rfc3339", true, false),
        ("__REALTIME_TIMESTAMP", "microseconds", false, false),
    ] {
        let (_dir, mut persistence, _) = fixture().await;
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for second in 1..=3 {
            let timestamp = if unit == "rfc3339" {
                format!("1970-01-01T00:00:0{second}Z")
            } else {
                (second * 1_000_000).to_string()
            };
            let row = format!("{{\"{field}\":\"{timestamp}\",\"value\":1}}\n");
            // Exercise multiset semantics on the legacy journal chunk.
            let bytes = row.repeat(if unit == "microseconds" && second == 2 {
                2
            } else {
                1
            });
            let mut writer = root
                .async_writer_path_with_type("/events.jsonl", EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            writer.write_all(bytes.as_bytes()).await.unwrap();
            // Unknown-bound legacy versions must survive pruning.
            if second != 1 {
                writer.set_temporal_metadata(
                    second * 1_000_000,
                    second * 1_000_000,
                    field.to_owned(),
                );
                // The pre-unit journal writer stored bounds but not the
                // complete time-axis attributes. A later version is labeled.
                if unit != "microseconds" || second != 2 {
                    writer
                        .set_logical_attributes(tinyfs::LogicalAttributes::for_timestamp(
                            field,
                            Some(unit),
                        ))
                        .unwrap();
                } else {
                    writer
                        .set_logical_attributes(tinyfs::LogicalAttributes::default())
                        .unwrap();
                }
            }
            writer.shutdown().await.unwrap();
        }
        let expression = if unit == "rfc3339" {
            format!("CAST(\"{field}\" AS TIMESTAMP)")
        } else {
            format!("to_timestamp_micros(CAST(\"{field}\" AS BIGINT))")
        };
        let query = if grouped {
            format!(
                "WITH typed AS (SELECT {expression} AS timestamp FROM source) \
                SELECT timestamp, COUNT(*) AS count FROM typed GROUP BY timestamp ORDER BY timestamp"
            )
        } else {
            format!(
                "SELECT {expression} AS timestamp, CAST(value AS BIGINT) AS value FROM source ORDER BY timestamp"
            )
        };
        let paths: &[&str] = if joined {
            &["/typed", "/typed-other"]
        } else {
            &["/typed"]
        };
        for path in paths {
            _ = root
                .create_dynamic_path(
                    path,
                    EntryType::TableDynamic,
                    "sql-derived-series",
                    serde_json::to_vec(&serde_json::json!({
                        "patterns": {"source": "jsonlogs:///events.jsonl"},
                        "locality": {
                            "type": if grouped { "timestamp-grouped" } else { "timestamp-local" },
                            "event_time": "timestamp", "input_event_time": field,
                        },
                        "query": query,
                    }))
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        if joined {
            _ = root
                .create_dynamic_path(
                    "/joined",
                    EntryType::TableDynamic,
                    "timeseries-join",
                    serde_json::to_vec(&serde_json::json!({
                        "time_column": "timestamp",
                        "inputs": [
                            {"pattern": "series:///typed", "scope": "left"},
                            {"pattern": "series:///typed-other", "scope": "right"},
                        ],
                    }))
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        tx.commit_test().await.unwrap();
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        let context = tx.state().unwrap().as_provider_context();
        let api = provider::Provider::with_context(
            Arc::new(context.filesystem()),
            Arc::new(context.clone()),
        )
        .with_root(root.clone());
        let url = if joined {
            "series:///joined"
        } else {
            "series:///typed"
        };
        let session = &context.datafusion_session;
        let full = api.create_provider_for_url(url, session).await.unwrap();
        for lower in [2_000_000, 3_000_000, 4_000_000] {
            let predicate =
                col("timestamp").gt_eq(lit(ScalarValue::TimestampMicrosecond(Some(lower), None)));
            let expected = session
                .read_table(full.clone())
                .unwrap()
                .filter(predicate.clone())
                .unwrap()
                .collect()
                .await
                .unwrap();
            let bounded = api
                .create_provider_for_url_bounded(
                    url,
                    session,
                    tinyfs::SeriesReadBounds::from_event_time_lo(lower),
                )
                .await
                .unwrap();
            let frame = session
                .read_table(bounded)
                .unwrap()
                .filter(predicate)
                .unwrap();
            let plan = frame.clone().create_physical_plan().await.unwrap();
            let display = DisplayableExecutionPlan::new(plan.as_ref())
                .indent(true)
                .to_string();
            assert_eq!(
                display.contains("v2_"),
                lower <= 2_000_000,
                "prune the old indexed chunk only above its bound: {display}"
            );
            assert!(
                display.contains("v1_"),
                "unknown legacy chunk must remain: {display}"
            );
            assert_eq!(
                display.contains("v3_"),
                lower <= 3_000_000,
                "append/idle bounds must select only relevant indexed chunks: {display}"
            );
            if unit == "microseconds" && lower == 2_000_000 {
                assert_eq!(expected.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
            }
            assert_eq!(frame.collect().await.unwrap(), expected);
        }
        materialize(root.node_path().id(), &context, url, "/materialized").await;
        tx.commit_test().await.unwrap();

        // After a real commit, an idle tick and a strictly newer append must
        // reuse the checkpoint: no historical verification and no fallback.
        let root_id = root.node_path().id();
        let mut target_versions = Vec::new();
        for (label, append_second) in [("idle", None), ("append", Some(4_i64))] {
            if let Some(second) = append_second {
                let tx = persistence.begin_test().await.unwrap();
                let root = tx.root().await.unwrap();
                let timestamp = if unit == "rfc3339" {
                    format!("1970-01-01T00:00:0{second}Z")
                } else {
                    (second * 1_000_000).to_string()
                };
                let mut writer = root
                    .async_writer_path_with_type("/events.jsonl", EntryType::FilePhysicalSeries)
                    .await
                    .unwrap();
                writer
                    .write_all(format!("{{\"{field}\":\"{timestamp}\",\"value\":1}}\n").as_bytes())
                    .await
                    .unwrap();
                writer.set_temporal_metadata(
                    second * 1_000_000,
                    second * 1_000_000,
                    field.to_owned(),
                );
                writer
                    .set_logical_attributes(tinyfs::LogicalAttributes::for_timestamp(
                        field,
                        Some(unit),
                    ))
                    .unwrap();
                writer.shutdown().await.unwrap();
                tx.commit_test().await.unwrap();
            }
            let tx = persistence.begin_test().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            materialize(root_id, &context, url, "/materialized").await;
            let metrics = context.plan_visibility_metrics();
            assert_eq!(
                (
                    metrics.materialization_verifications,
                    metrics.non_incremental_plans
                ),
                (0, 0),
                "{field} {label}: warm checkpoint must avoid historical verification: {metrics:?}"
            );
            target_versions.push(
                tx.root()
                    .await
                    .unwrap()
                    .list_file_versions("/materialized")
                    .await
                    .unwrap()
                    .len(),
            );
            tx.commit_test().await.unwrap();
        }
        assert_eq!(
            target_versions[1],
            target_versions[0] + 1,
            "{field}: the strictly newer append adds exactly one target version"
        );

        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        let timestamp = if unit == "rfc3339" {
            "1970-01-01T00:00:03Z"
        } else {
            "3000000"
        };
        let mut writer = root
            .async_writer_path_with_type("/events.jsonl", EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        writer
            .write_all(format!("{{\"{field}\":\"{timestamp}\",\"value\":1}}\n").as_bytes())
            .await
            .unwrap();
        writer.set_temporal_metadata(3_000_000, 3_000_000, field.to_owned());
        writer
            .set_logical_attributes(tinyfs::LogicalAttributes::for_timestamp(field, Some(unit)))
            .unwrap();
        writer.shutdown().await.unwrap();
        let context = tx.state().unwrap().as_provider_context();
        let error = provider::factory::materialize_series::execute(
            serde_json::json!({
                "source": url, "target": "/materialized", "time_column": "timestamp",
            }),
            FactoryContext::new(context, root.node_path().id()),
            provider::ExecutionContext::pond_readwriter(Vec::new()),
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("rejects retroactive changes"),
            "{field}: {error}"
        );
        tx.commit_test().await.unwrap();
    }
}

#[tokio::test]
async fn materialization_rejects_recovered_join_input_without_advancing_target() {
    use tinyfs::arrow::ParquetExt;
    let (_dir, mut persistence, _) = fixture().await;
    let batch = |timestamp| {
        arrow::record_batch::RecordBatch::try_from_iter([
            (
                "timestamp",
                Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                    timestamp,
                ])) as arrow::array::ArrayRef,
            ),
            (
                "value",
                Arc::new(Int64Array::from(vec![timestamp])) as arrow::array::ArrayRef,
            ),
        ])
        .unwrap()
    };
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    for path in ["/left", "/right"] {
        _ = root
            .write_series_from_batch(path, &batch(1), Some("timestamp"))
            .await
            .unwrap();
    }
    _ = root
        .create_dynamic_path(
            "/joined",
            EntryType::TableDynamic,
            "timeseries-join",
            serde_yaml::to_string(&serde_json::json!({
                "time_column": "timestamp",
                "inputs": [
                    {"pattern": "series:///left", "scope": "left"},
                    {"pattern": "series:///right", "scope": "right"},
                ]
            }))
            .unwrap()
            .into_bytes(),
        )
        .await
        .unwrap();
    let root_id = root.node_path().id();
    tx.commit_test().await.unwrap();
    let tx = persistence.begin_test().await.unwrap();
    materialize(
        root_id,
        &tx.state().unwrap().as_provider_context(),
        "series:///joined",
        "/target",
    )
    .await;
    tx.commit_test().await.unwrap();

    // The right input's ingest failed, but the left input and target advance.
    let tx = persistence.begin_test().await.unwrap();
    _ = tx
        .root()
        .await
        .unwrap()
        .write_series_from_batch("/left", &batch(3), Some("timestamp"))
        .await
        .unwrap();
    tx.commit_test().await.unwrap();
    let tx = persistence.begin_test().await.unwrap();
    materialize(
        root_id,
        &tx.state().unwrap().as_provider_context(),
        "series:///joined",
        "/target",
    )
    .await;
    tx.commit_test().await.unwrap();

    // Recovery includes both an older event and a same-time join correction.
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    for time in [2, 3] {
        _ = root
            .write_series_from_batch("/right", &batch(time), Some("timestamp"))
            .await
            .unwrap();
    }
    tx.commit_test().await.unwrap();
    for _ in 0..2 {
        let tx = persistence.begin_test().await.unwrap();
        let context = tx.state().unwrap().as_provider_context();
        let error = provider::factory::materialize_series::execute(
            serde_json::json!({"source": "series:///joined", "target": "/target", "time_column": "timestamp"}),
            FactoryContext::new(context, root_id),
            provider::ExecutionContext::pond_readwriter(Vec::new()),
        ).await.expect_err("recovered input must not be silently skipped");
        assert!(
            error.to_string().contains("rejects retroactive changes"),
            "{error}"
        );
        assert_eq!(
            tx.root()
                .await
                .unwrap()
                .list_file_versions("/target")
                .await
                .unwrap()
                .len(),
            2
        );
    }
    let tx = persistence.begin_test().await.unwrap();
    assert_eq!(
        tx.root()
            .await
            .unwrap()
            .list_file_versions("/target")
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn materialization_preserves_columns_from_pruned_native_versions() {
    use arrow::array::{ArrayRef, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use tinyfs::arrow::ParquetExt;

    let (_dir, mut persistence, _) = fixture().await;
    let batch = |timestamp| {
        let mut fields = vec![Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )];
        let mut columns =
            vec![Arc::new(TimestampMicrosecondArray::from(vec![timestamp])) as ArrayRef];
        if timestamp == 1 {
            fields.push(Field::new("retired", DataType::Int64, true));
            columns.push(Arc::new(Int64Array::from(vec![Some(42)])));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    for timestamp in [1, 2] {
        _ = root
            .write_series_from_batch("/source.series", &batch(timestamp), Some("timestamp"))
            .await
            .unwrap();
    }
    _ = root
        .create_dynamic_path(
            "/local",
            EntryType::TableDynamic,
            "sql-derived-series",
            serde_yaml::to_string(&serde_json::json!({
                "patterns": {"source": "series:///source.series"},
                "locality": {"type": "timestamp-local", "event_time": "timestamp"},
                "query": "SELECT timestamp, retired FROM source",
            }))
            .unwrap()
            .into_bytes(),
        )
        .await
        .unwrap();
    let root_id = root.node_path().id();
    let source_id = root.get_node_path("/source.series").await.unwrap().id();
    tx.commit_test().await.unwrap();

    let sources = [
        ("series:///source.series", "/native.series"),
        ("series:///local", "/derived.series"),
    ];
    for (source, target) in sources {
        let tx = persistence.begin_test().await.unwrap();
        let context = tx.state().unwrap().as_provider_context();
        materialize(root_id, &context, source, target).await;
        tx.commit_test().await.unwrap();
    }
    let tx = persistence.begin_test().await.unwrap();
    _ = tx
        .root()
        .await
        .unwrap()
        .write_series_from_batch("/source.series", &batch(3), Some("timestamp"))
        .await
        .unwrap();
    tx.commit_test().await.unwrap();

    for (source, target) in sources {
        for _ in 0..2 {
            let tx = persistence.begin_test().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            materialize(root_id, &context, source, target).await;
            let root = tx.root().await.unwrap();
            assert_eq!(root.list_file_versions(target).await.unwrap().len(), 2);
            let provider = provider::Provider::with_context(
                Arc::new(context.filesystem()),
                Arc::new(context.clone()),
            )
            .with_root(root);
            let table = provider
                .create_provider_for_url(&format!("series://{target}"), &context.datafusion_session)
                .await
                .unwrap();
            let output = context
                .datafusion_session
                .read_table(table)
                .unwrap()
                .sort(vec![datafusion::prelude::col("timestamp").sort(true, true)])
                .unwrap()
                .collect()
                .await
                .unwrap();
            let output = arrow::compute::concat_batches(&output[0].schema(), &output).unwrap();
            assert_eq!(output.num_rows(), 3);
            let retired = output
                .column_by_name("retired")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(retired.iter().collect::<Vec<_>>(), [Some(42), None, None]);
            tx.commit_test().await.unwrap();
        }
    }

    let tx = persistence.begin_test().await.unwrap();
    let context = tx.state().unwrap().as_provider_context();
    for selection in [
        provider::VersionSelection::LatestVersion,
        provider::VersionSelection::SpecificVersion(2),
    ] {
        let table = provider::create_table_provider(
            source_id,
            &context,
            provider::TableProviderOptions {
                version_selection: selection,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(
            table.schema().field_with_name("retired").is_err(),
            "explicit version selection must not inherit unrelated historical columns"
        );
    }
}

#[tokio::test]
async fn materialization_bounds_native_and_declared_derived_sources_before_construction() {
    use tinyfs::arrow::ParquetExt;

    let (_dir, mut persistence, _) = fixture().await;
    let batch = |time_column, timestamp| {
        arrow::record_batch::RecordBatch::try_from_iter([
            (
                time_column,
                Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                    timestamp,
                ])) as arrow::array::ArrayRef,
            ),
            (
                "value",
                Arc::new(Int64Array::from(vec![timestamp])) as arrow::array::ArrayRef,
            ),
        ])
        .unwrap()
    };
    let sources = [
        ("series:///source.series", "/native.series"),
        ("series:///local", "/local.series"),
        ("series:///joined", "/joined.series"),
        ("series:///global", "/global.series"),
        ("series:///renamed", "/renamed.series"),
    ];
    let tx = persistence.begin_test().await.expect("begin fixture");
    let root = tx.root().await.expect("root");
    for timestamp in 1..=16 {
        _ = root
            .write_series_from_batch(
                "/source.series",
                &batch("timestamp", timestamp),
                Some("timestamp"),
            )
            .await
            .unwrap();
        _ = root
            .write_series_from_batch(
                "/other.series",
                &batch("timestamp", timestamp),
                Some("timestamp"),
            )
            .await
            .unwrap();
        _ = root
            .write_series_from_batch(
                "/renamed-source.series",
                &batch("ts", timestamp),
                Some("ts"),
            )
            .await
            .unwrap();
    }
    let source_id = root.get_node_path("/source.series").await.unwrap().id();
    let renamed_source_id = root
        .get_node_path("/renamed-source.series")
        .await
        .unwrap()
        .id();
    for (path, pattern, locality, query) in [
        (
            "/local",
            "series:///source.series",
            serde_json::json!({"type": "timestamp-local", "event_time": "timestamp"}),
            "SELECT timestamp, value FROM source ORDER BY timestamp",
        ),
        (
            "/global",
            "series:///source.series",
            serde_json::json!({"type": "global"}),
            "SELECT timestamp, COUNT(*) OVER () AS total FROM source",
        ),
        (
            "/renamed",
            "series:///renamed-source.series",
            serde_json::json!({
                "type": "timestamp-local", "event_time": "timestamp", "input_event_time": "ts"
            }),
            "WITH renamed AS (SELECT ts AS raw_time, value FROM source)
                 SELECT raw_time AS timestamp, value FROM renamed ORDER BY timestamp",
        ),
    ] {
        _ = root
            .create_dynamic_path(
                path,
                EntryType::TableDynamic,
                "sql-derived-series",
                serde_yaml::to_string(&serde_json::json!({
                    "patterns": {"source": pattern},
                    "locality": locality, "query": query,
                }))
                .unwrap()
                .into_bytes(),
            )
            .await
            .unwrap();
    }
    _ = root
        .create_dynamic_path(
            "/joined",
            EntryType::TableDynamic,
            "timeseries-join",
            serde_yaml::to_string(&serde_json::json!({
                "time_column": "timestamp",
                "inputs": [
                    {"pattern": "series:///local", "scope": "metrics"},
                    {"pattern": "series:///other.series", "scope": "copy"}
                ],
            }))
            .unwrap()
            .into_bytes(),
        )
        .await
        .unwrap();
    let root_id = root.node_path().id();
    tx.commit_test().await.unwrap();
    for (source, target) in sources {
        let tx = persistence.begin_test().await.unwrap();
        let context = tx.state().unwrap().as_provider_context();
        materialize(root_id, &context, source, target).await;
        tx.commit_test().await.unwrap();
    }

    let tx = persistence.begin_test().await.unwrap();
    _ = tx
        .root()
        .await
        .unwrap()
        .write_series_from_batch("/source.series", &batch("timestamp", 17), Some("timestamp"))
        .await
        .unwrap();
    _ = tx
        .root()
        .await
        .unwrap()
        .write_series_from_batch("/other.series", &batch("timestamp", 17), Some("timestamp"))
        .await
        .unwrap();
    _ = tx
        .root()
        .await
        .unwrap()
        .write_series_from_batch("/renamed-source.series", &batch("ts", 17), Some("ts"))
        .await
        .unwrap();
    tx.commit_test().await.unwrap();

    for (source, target) in sources {
        let tx = persistence.begin_test().await.unwrap();
        let state = tx.state().unwrap();
        let scans = record_scans(&state).await;
        let context = state.as_provider_context();
        if target == "/global.series" {
            let error = provider::factory::materialize_series::execute(
                serde_json::json!({"source": source, "target": target, "time_column": "timestamp"}),
                FactoryContext::new(context.clone(), root_id),
                provider::ExecutionContext::pond_readwriter(Vec::new()),
            )
            .await
            .expect_err("a changed global window must not leave a stale historical prefix");
            assert!(
                error.to_string().contains("rejects retroactive changes"),
                "{error}"
            );
            assert_eq!(
                tx.root()
                    .await
                    .unwrap()
                    .list_file_versions(target)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            continue;
        }
        materialize(root_id, &context, source, target).await;
        if target != "/global.series" {
            let source_id = if target == "/renamed.series" {
                renamed_source_id
            } else {
                source_id
            };
            let scans = scans.lock().expect("scans");
            for scan in scans.iter().filter(|scan| {
                scan.columns.iter().any(|column| column == "content")
                    && scan.filters.contains(&source_id.node_id().to_string())
            }) {
                assert!(
                    scan.filters.contains("version = Int64(16)")
                        || scan.filters.contains("version = Int64(17)"),
                    "{source} constructed or read historical source payload before its watermark: {scan:?}"
                );
            }
        }
        let root = tx.root().await.unwrap();
        let query = provider::Provider::with_context(
            Arc::new(context.filesystem()),
            Arc::new(context.clone()),
        )
        .with_root(root.clone());
        let table = query
            .create_provider_for_url(&format!("series://{target}"), &context.datafusion_session)
            .await
            .unwrap();
        let output = context
            .datafusion_session
            .read_table(table)
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            output.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            17,
            "{source}"
        );
        tx.commit_test().await.unwrap();
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        let context = tx.state().unwrap().as_provider_context();
        materialize(root_id, &context, source, target).await;
        assert_eq!(
            root.list_file_versions(target).await.unwrap().len(),
            2,
            "idle pass must not append"
        );
        tx.commit_test().await.unwrap();
    }
}

#[tokio::test]
async fn materialization_preserves_rows_through_mismatched_and_unknown_input_axes() {
    use tinyfs::arrow::ParquetExt;

    let (_dir, mut persistence, _) = fixture().await;
    let batch = |time| {
        arrow::record_batch::RecordBatch::try_from_iter([
            (
                "timestamp",
                Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                    time * 100,
                ])) as arrow::array::ArrayRef,
            ),
            (
                "ingest_time",
                Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![time]))
                    as arrow::array::ArrayRef,
            ),
            (
                "value",
                Arc::new(Int64Array::from(vec![time])) as arrow::array::ArrayRef,
            ),
        ])
        .unwrap()
    };
    let sources = [
        ("series:///local", "/local-target.series"),
        ("series:///grouped", "/grouped-target.series"),
        ("series:///joined", "/joined-target.series"),
        ("series:///nested", "/nested-target.series"),
        ("series:///unknown", "/unknown-target.series"),
    ];
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    for time in 1..=2 {
        for (path, column) in [
            ("/indexed.series", "ingest_time"),
            ("/unknown.series", "ingest_time"),
            ("/matched.series", "timestamp"),
        ] {
            _ = root
                .write_series_from_batch(path, &batch(time), Some(column))
                .await
                .unwrap();
        }
    }
    let unknown_id = root.get_node_path("/unknown.series").await.unwrap().id();
    for record in &mut tx.state().unwrap().inner.lock().await.records {
        if record.node_id == unknown_id.node_id() {
            record.extended_attributes = None;
        }
    }
    for (path, source, locality, query) in [
        (
            "/local",
            "series:///indexed.series",
            "timestamp-local",
            "SELECT timestamp, value FROM source",
        ),
        (
            "/grouped",
            "series:///indexed.series",
            "timestamp-grouped",
            "SELECT timestamp, SUM(value) AS value FROM source GROUP BY timestamp",
        ),
        (
            "/unknown",
            "series:///unknown.series",
            "timestamp-local",
            "SELECT timestamp, value FROM source",
        ),
    ] {
        _ = root
            .create_dynamic_path(
                path,
                EntryType::TableDynamic,
                "sql-derived-series",
                serde_yaml::to_string(&serde_json::json!({
                    "patterns": {"source": source},
                    "locality": {"type": locality, "event_time": "timestamp"},
                    "query": query,
                }))
                .unwrap()
                .into_bytes(),
            )
            .await
            .unwrap();
    }
    for (path, source) in [
        ("/joined", "series:///indexed.series"),
        ("/nested", "series:///local"),
    ] {
        _ = root
            .create_dynamic_path(
                path,
                EntryType::TableDynamic,
                "timeseries-join",
                serde_yaml::to_string(&serde_json::json!({
                    "time_column": "timestamp",
                    "inputs": [
                        {"pattern": source, "scope": "metrics"},
                        {"pattern": "series:///matched.series", "scope": "copy"}
                    ],
                }))
                .unwrap()
                .into_bytes(),
            )
            .await
            .unwrap();
    }
    let root_id = root.node_path().id();
    tx.commit_test().await.unwrap();
    for (source, target) in sources {
        let tx = persistence.begin_test().await.unwrap();
        materialize(
            root_id,
            &tx.state().unwrap().as_provider_context(),
            source,
            target,
        )
        .await;
        tx.commit_test().await.unwrap();
    }
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    // Two separate chunks ensure keeping only the newest schema fallback
    // cannot conceal an incorrectly pruned input.
    for time in 3..=4 {
        for (path, column) in [
            ("/indexed.series", "ingest_time"),
            ("/unknown.series", "ingest_time"),
            ("/matched.series", "timestamp"),
        ] {
            _ = root
                .write_series_from_batch(path, &batch(time), Some(column))
                .await
                .unwrap();
        }
    }
    for record in &mut tx.state().unwrap().inner.lock().await.records {
        if record.node_id == unknown_id.node_id() {
            record.extended_attributes = None;
        }
    }
    tx.commit_test().await.unwrap();

    for _ in 0..2 {
        for (source, target) in sources {
            let tx = persistence.begin_test().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            materialize(root_id, &context, source, target).await;
            let query = provider::Provider::with_context(
                Arc::new(context.filesystem()),
                Arc::new(context.clone()),
            );
            let table = query
                .create_provider_for_url(&format!("series://{target}"), &context.datafusion_session)
                .await
                .unwrap();
            let batches = context
                .datafusion_session
                .read_table(table)
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut times: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name("timestamp")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            times.sort_unstable();
            assert_eq!(times, [100, 200, 300, 400], "{source}");
            assert_eq!(
                tx.root()
                    .await
                    .unwrap()
                    .list_file_versions(target)
                    .await
                    .unwrap()
                    .len(),
                2,
                "idle materialization must not append for {source}"
            );
            tx.commit_test().await.unwrap();
        }
    }
}

#[tokio::test]
async fn materialization_preserves_negative_nanoseconds_with_mixed_legacy_bounds() {
    use tinyfs::arrow::ParquetExt;

    let (_dir, mut persistence, _) = fixture().await;
    let batch = |timestamp| {
        arrow::record_batch::RecordBatch::try_from_iter([(
            "timestamp",
            Arc::new(arrow::array::TimestampNanosecondArray::from(vec![
                timestamp,
            ])) as arrow::array::ArrayRef,
        )])
        .unwrap()
    };
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    let root_id = root.node_path().id();
    _ = root
        .write_series_from_batch("/source.series", &batch(-900), Some("timestamp"))
        .await
        .unwrap();
    let source_id = root.get_node_path("/source.series").await.unwrap().id();
    let state = tx.state().unwrap();
    materialize(
        root_id,
        &state.as_provider_context(),
        "series:///source.series",
        "/target.series",
    )
    .await;
    let target_id = root.get_node_path("/target.series").await.unwrap().id();
    // The old timestamp extractor truncated negative nanoseconds toward zero.
    for record in &mut state.inner.lock().await.records {
        if record.node_id == target_id.node_id() {
            record.max_event_time = Some(0);
        }
    }
    tx.commit_test().await.unwrap();

    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    for timestamp in [-800, -100] {
        _ = root
            .write_series_from_batch("/source.series", &batch(timestamp), Some("timestamp"))
            .await
            .unwrap();
    }
    // New chunks may instead carry correctly floored microsecond bounds.
    for record in &mut tx.state().unwrap().inner.lock().await.records {
        if record.node_id == source_id.node_id() {
            record.min_event_time = Some(-1);
            record.max_event_time = Some(-1);
        }
    }
    tx.commit_test().await.unwrap();

    for _ in 0..2 {
        let tx = persistence.begin_test().await.unwrap();
        let context = tx.state().unwrap().as_provider_context();
        materialize(
            root_id,
            &context,
            "series:///source.series",
            "/target.series",
        )
        .await;
        let query = provider::Provider::with_context(
            Arc::new(context.filesystem()),
            Arc::new(context.clone()),
        );
        let table = query
            .create_provider_for_url("series:///target.series", &context.datafusion_session)
            .await
            .unwrap();
        let batches = context
            .datafusion_session
            .read_table(table)
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("timestamp")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow::array::TimestampNanosecondArray>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        values.sort_unstable();
        assert_eq!(values, [-900, -800, -100]);
        assert_eq!(
            tx.root()
                .await
                .unwrap()
                .list_file_versions("/target.series")
                .await
                .unwrap()
                .len(),
            2
        );
        tx.commit_test().await.unwrap();
    }
}

#[tokio::test]
async fn timestamp_grouped_materialization_keeps_complete_groups_and_bounds_reads() {
    use tinyfs::arrow::ParquetExt;

    let (_dir, mut persistence, _) = fixture().await;
    let batch = |timestamp, value| {
        arrow::record_batch::RecordBatch::try_from_iter([
            (
                "timestamp",
                Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                    timestamp,
                ])) as arrow::array::ArrayRef,
            ),
            (
                "value",
                Arc::new(Int64Array::from(vec![value])) as arrow::array::ArrayRef,
            ),
        ])
        .unwrap()
    };
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    for time in 1..=8 {
        _ = root
            .write_series_from_batch("/source.series", &batch(time, time), Some("timestamp"))
            .await
            .unwrap();
    }
    let source_id = root.get_node_path("/source.series").await.unwrap().id();
    _ = root.create_dynamic_path("/grouped", EntryType::TableDynamic, "sql-derived-series",
        serde_yaml::to_string(&serde_json::json!({
            "patterns": {"source": "series:///source.series"},
            "locality": {"type": "timestamp-grouped", "event_time": "timestamp"},
            "query": "SELECT timestamp, MAX(value) AS value, COUNT(*) AS samples FROM source GROUP BY timestamp ORDER BY timestamp",
        })).unwrap().into_bytes()
    ).await.unwrap();
    let root_id = root.node_path().id();
    tx.commit_test().await.unwrap();
    let tx = persistence.begin_test().await.unwrap();
    materialize(
        root_id,
        &tx.state().unwrap().as_provider_context(),
        "series:///grouped",
        "/target.series",
    )
    .await;
    tx.commit_test().await.unwrap();
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    for (time, value) in [(9, 10), (9, 90), (10, 110)] {
        _ = root
            .write_series_from_batch("/source.series", &batch(time, value), Some("timestamp"))
            .await
            .unwrap();
    }
    tx.commit_test().await.unwrap();

    for _ in 0..2 {
        let tx = persistence.begin_test().await.unwrap();
        let state = tx.state().unwrap();
        let context = state.as_provider_context();
        let scans = record_scans(&state).await;
        materialize(root_id, &context, "series:///grouped", "/target.series").await;
        {
            let scans = scans.lock().unwrap();
            for scan in scans.iter().filter(|scan| {
                scan.columns.iter().any(|c| c == "content")
                    && scan.filters.contains(&source_id.node_id().to_string())
            }) {
                assert!(
                    (8..=11).any(|version| scan
                        .filters
                        .contains(&format!("version = Int64({version})"))),
                    "grouped materialization read old source payload: {scan:?}"
                );
            }
        }
        let query = provider::Provider::with_context(
            Arc::new(context.filesystem()),
            Arc::new(context.clone()),
        );
        let table = query
            .create_provider_for_url("series:///target.series", &context.datafusion_session)
            .await
            .unwrap();
        let batches = context
            .datafusion_session
            .read_table(table)
            .unwrap()
            .collect()
            .await
            .unwrap();
        let output = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(output.num_rows(), 10);
        let values = output
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = output
            .column_by_name("samples")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let group = values
            .values()
            .iter()
            .position(|value| *value == 90)
            .expect("both time-9 chunks must contribute");
        assert_eq!(counts.value(group), 2);
        assert_eq!(context.plan_visibility_metrics().global_plans, 0);
        assert_eq!(
            tx.root()
                .await
                .unwrap()
                .list_file_versions("/target.series")
                .await
                .unwrap()
                .len(),
            2
        );
        tx.commit_test().await.unwrap();
    }
}

fn assert_node_metadata_projection(
    scans: &Arc<std::sync::Mutex<Vec<Scan>>>,
    committed_version: Option<i64>,
) {
    let scans = scans.lock().expect("scans");
    assert!(
        scans
            .iter()
            .all(|scan| !scan.columns.iter().any(|column| column == "content")),
        "node metadata must not read content: {scans:?}"
    );
    let outboards: Vec<_> = scans
        .iter()
        .filter(|scan| scan.columns.iter().any(|column| column == "bao_outboard"))
        .collect();
    if let Some(version) = committed_version {
        assert_eq!(outboards.len(), 1, "{scans:?}");
        assert!(
            outboards[0]
                .filters
                .contains(&format!("version = Int64({version})")),
            "only the selected revision's outboard may be read: {scans:?}"
        );
    } else {
        assert!(
            outboards.is_empty(),
            "pending metadata needs no committed outboard: {scans:?}"
        );
    }
}

#[tokio::test]
async fn node_metadata_projects_only_selected_revision_and_merges_pending() {
    let (_dir, mut persistence, id) = fixture().await;
    let mut rows: Vec<_> = (1..=16)
        .map(|version| {
            let mut record = row(id, version);
            record.bao_outboard = Some(vec![version as u8; 1024]);
            record
        })
        .collect();
    let mut foreign = row(id, 100);
    foreign.pond_id = uuid7::uuid7().to_string();
    rows.push(foreign.clone());
    let directory =
        FileID::new_in_partition(id.part_id(), EntryType::DirectoryPhysical, id.pond_id());
    let symlink = FileID::new_in_partition(id.part_id(), EntryType::Symlink, id.pond_id());
    rows.push(OplogEntry::new_inline(
        directory,
        10,
        1,
        b"directory content".to_vec(),
        2,
    ));
    rows.push(OplogEntry::new_inline(
        symlink,
        20,
        1,
        b"/target".to_vec(),
        2,
    ));
    commit_rows(&mut persistence, rows).await;

    let tx = persistence.begin_test().await.expect("begin node metadata");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let mut older_pending = row(id, 15);
    older_pending.timestamp = 2000;
    state
        .inner
        .lock()
        .await
        .records
        .extend([older_pending, foreign]);
    let metadata = state.metadata(id).await.expect("committed metadata");
    assert_eq!(metadata.version, 16);
    assert_eq!(metadata.timestamp, 984);
    assert_eq!(metadata.size, Some(4096));
    assert_eq!(metadata.bao_outboard, Some(vec![16; 1024]));
    assert_node_metadata_projection(&scans, Some(16));

    for (node, timestamp) in [(directory, 10), (symlink, 20)] {
        scans.lock().expect("scans").clear();
        let metadata = state.metadata(node).await.expect("non-file metadata");
        assert_eq!(metadata.entry_type, node.entry_type());
        assert_eq!(metadata.size, None);
        assert_eq!(metadata.timestamp, timestamp);
        assert_node_metadata_projection(&scans, Some(1));
    }

    // A newer timestamp at the same logical version must win, but an
    // equal timestamp must retain the committed row's precedence.
    let mut pending = row(id, 16);
    pending.blake3 = Some("pending".to_string());
    state.inner.lock().await.records.push(pending.clone());
    assert_ne!(
        state
            .metadata(id)
            .await
            .expect("equal revision")
            .blake3
            .as_deref(),
        Some("pending")
    );
    pending.timestamp += 1;
    state.inner.lock().await.records.push(pending);
    scans.lock().expect("scans").clear();
    let metadata = state.metadata(id).await.expect("newer pending revision");
    assert_eq!(metadata.blake3.as_deref(), Some("pending"));
    assert_eq!(metadata.timestamp, 985);
    assert_node_metadata_projection(&scans, None);
}

#[tokio::test]
async fn node_metadata_preserves_series_tail_and_reads_only_its_outboard() {
    use utilities::bao_outboard::SeriesOutboard;

    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::FilePhysicalSeries,
        file.pond_id(),
    );
    let mut stream = Vec::new();
    let mut rows = Vec::new();
    for version in 1..=25 {
        let mut record = row(id, version);
        stream.extend_from_slice(record.content.as_ref().unwrap());
        let mut outboard = SeriesOutboard::first_version(&stream);
        outboard.version_size = 4096;
        record.bao_outboard = Some(outboard.to_bytes());
        rows.push(record);
    }
    let tail = rows[24].metadata();
    for (version, lo, hi) in [(26, 1, 10), (27, 11, 20)] {
        let mut merged = rows[hi as usize - 1].clone();
        merged.version = version;
        merged.collapsed_from = Some(lo);
        merged.collapsed_through = Some(hi);
        merged.content = Some(stream[(lo as usize - 1) * 4096..hi as usize * 4096].to_vec());
        merged.size = Some((hi - lo + 1) * 4096);
        rows.push(merged);
    }
    let empty = OplogEntry::new_small_file(id, 0, 28, Vec::new(), 2);
    rows.push(empty.clone());
    commit_rows(&mut persistence, rows).await;

    let tx = persistence.begin_test().await.expect("begin tail metadata");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let metadata = state.metadata(id).await.expect("stream tail");
    assert_eq!(metadata, tail);
    assert_eq!(metadata.version, 25);
    assert_eq!(
        SeriesOutboard::from_bytes(metadata.bao_outboard.as_ref().unwrap())
            .unwrap()
            .cumulative_size,
        stream.len() as u64
    );
    assert_node_metadata_projection(&scans, Some(25));

    let mut pending_run = row(id, 29);
    pending_run.collapsed_from = Some(1);
    pending_run.collapsed_through = Some(20);
    let mut pending_empty = empty;
    pending_empty.version = 30;
    state
        .inner
        .lock()
        .await
        .records
        .extend([pending_run, pending_empty]);
    scans.lock().expect("scans").clear();
    assert_eq!(
        state
            .metadata(id)
            .await
            .expect("tail with pending mid-stream merge"),
        tail
    );
    assert_node_metadata_projection(&scans, Some(25));

    let mut appended = row(id, 31);
    stream.extend_from_slice(appended.content.as_ref().unwrap());
    let mut outboard = SeriesOutboard::first_version(&stream);
    outboard.version_size = 4096;
    let expected_hash = blake3::Hash::from_bytes(outboard.cumulative_blake3)
        .to_hex()
        .to_string();
    appended.bao_outboard = Some(outboard.to_bytes());
    state.inner.lock().await.records.push(appended);
    scans.lock().expect("scans").clear();
    let metadata = state.metadata(id).await.expect("pending tail");
    assert_eq!(metadata.version, 31);
    assert_eq!(metadata.blake3.as_deref(), Some(expected_hash.as_str()));
    assert_node_metadata_projection(&scans, None);
}

#[tokio::test]
async fn node_metadata_preserves_empty_missing_and_unwritten_states() {
    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::FilePhysicalSeries,
        file.pond_id(),
    );
    let empty = OplogEntry::new_small_file(id, 10, 1, Vec::new(), 2);
    let mut unknown_size = row(id, 2);
    unknown_size.size = None;
    commit_rows(&mut persistence, vec![empty, unknown_size]).await;

    let tx = persistence
        .begin_test()
        .await
        .expect("begin empty metadata");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let metadata = state.metadata(id).await.expect("fallback to latest row");
    assert_eq!(metadata.version, 2);
    assert_eq!(metadata.size, None);
    assert_node_metadata_projection(&scans, Some(2));

    state
        .inner
        .lock()
        .await
        .records
        .push(OplogEntry::new_small_file(id, 1, 3, Vec::new(), 3));
    let metadata = state.metadata(id).await.expect("pending empty fallback");
    assert_eq!(metadata.version, 3);
    assert_eq!(metadata.size, Some(0));
    scans.lock().expect("scans").clear();
    _ = state
        .inner
        .lock()
        .await
        .pending_files
        .insert(file, EntryType::FilePhysicalVersion);
    let metadata = state.metadata(file).await.expect("unwritten node");
    assert_eq!(metadata.version, 0);
    assert_eq!(metadata.size, Some(0));
    assert!(scans.lock().expect("scans").is_empty());

    let missing = FileID::new_in_partition(
        file.part_id(),
        EntryType::FilePhysicalVersion,
        file.pond_id(),
    );
    assert!(matches!(
        state.metadata(missing).await,
        Err(tinyfs::Error::NotFound(_))
    ));
}

async fn append_series(root: &tinyfs::WD, path: &str, bytes: &[u8]) {
    use tokio::io::AsyncWriteExt;
    let mut writer = root
        .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
        .await
        .expect("series writer");
    writer.write_all(bytes).await.expect("write series");
    writer.shutdown().await.expect("close series");
}

#[tokio::test]
async fn reservations_and_imports_share_one_node_scoped_version_watermark() {
    let (_dir, mut persistence, id) = fixture().await;
    commit_rows(&mut persistence, vec![row(id, 9), row(id, 2)]).await;
    let tx = persistence.begin_test().await.expect("begin write");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    assert_eq!(
        state.allocate_version_for_write(id).await.expect("reserve"),
        10
    );
    assert_eq!(
        state.allocate_version_for_write(id).await.expect("reserve"),
        11
    );

    let foreign = FileID::new_from_ids(id.part_id(), id.node_id(), uuid7::uuid7());
    state
        .add_oplog_entry(row(foreign, 100))
        .await
        .expect("foreign import");
    let mut local = row(id, 40);
    local.pond_id.clear();
    state.add_oplog_entry(local).await.expect("local import");
    state
        .add_oplog_entry(row(id, 15))
        .await
        .expect("older import");
    state
        .store_file_content_ref(
            id,
            crate::file_writer::ContentRef::Small(vec![1]),
            crate::file_writer::FileMetadata::Data,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("unreserved write");
    assert_eq!(
        state.allocate_version_for_write(id).await.expect("reserve"),
        42
    );
    {
        let scans = scans.lock().expect("scans");
        assert_eq!(scans.len(), 1, "{scans:?}");
        assert!(
            !scans[0]
                .columns
                .iter()
                .any(|c| c == "content" || c == "bao_outboard")
        );
    }
    let mut malformed = row(id, 50);
    malformed.pond_id = "invalid-owner".to_string();
    state.inner.lock().await.records.push(malformed);
    let err = state
        .allocate_version_for_write(id)
        .await
        .expect_err("malformed pending owner");
    assert!(err.to_string().contains("invalid-owner"), "{err}");
}

#[tokio::test]
async fn cold_byte_writer_skips_objects_before_the_last_block()
-> Result<(), Box<dyn std::error::Error>> {
    use utilities::bao_outboard::{BLOCK_SIZE, SeriesOutboard};

    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::FilePhysicalSeries,
        file.pond_id(),
    );
    let mut stream = Vec::new();
    for (version, size) in [
        (1, BLOCK_SIZE - 3),
        (5, BLOCK_SIZE / 2),
        (7, BLOCK_SIZE / 2),
    ] {
        let bytes = vec![version as u8; size];
        stream.extend_from_slice(&bytes);
        let mut outboard = SeriesOutboard::first_version(&stream);
        outboard.version_size = size as u64;
        let mut entry = OplogEntry::new_small_file(id, 100 - version, version, bytes, 2);
        entry.set_bao_outboard(outboard.to_bytes());
        commit_rows(&mut persistence, vec![entry]).await;
    }
    let empty = OplogEntry::new_small_file(id, 1, 12, Vec::new(), 2);
    commit_rows(&mut persistence, vec![empty]).await;

    let (measured, metrics) = measured_snapshot(persistence.table()).await?;
    persistence.set_table(measured);
    let node = format!("node-{}-", id.node_id());
    let files_read = || {
        metrics
            .snapshot()
            .opened_objects
            .iter()
            .filter(|path| path.contains(&node))
            .count()
    };
    let tx = persistence.begin_test().await?;
    metrics.reset();
    let head = tx.state()?.writer_head(id, false).await?;
    assert_eq!(head.version, 13);
    assert_eq!(head.pending_bytes, &stream[BLOCK_SIZE..]);
    assert_eq!(files_read(), 3, "two data files and the empty revision");
    tx.commit_test().await?;

    let tx = persistence.begin_test().await?;
    metrics.reset();
    let full = tx.state()?.metadata(id).await?;
    assert_eq!(files_read(), 4);
    assert_eq!(full.version, 7);
    assert_eq!(
        head.previous.expect("baseline").to_bytes(),
        full.bao_outboard.expect("full outboard")
    );
    Ok(())
}

#[tokio::test]
async fn imported_merge_below_the_hint_can_hide_the_whole_candidate_block() {
    use utilities::bao_outboard::{BLOCK_SIZE, SeriesOutboard};

    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::FilePhysicalSeries,
        file.pond_id(),
    );
    let prefix = OplogEntry::new_small_file(id, 1, 1, b"prefix".to_vec(), 2);
    let mut merged = OplogEntry::new_small_file(id, 2, 2, b"merge".to_vec(), 2);
    merged.collapsed_from = Some(3);
    merged.collapsed_through = Some(7);
    let hidden = OplogEntry::new_small_file(id, 3, 7, vec![0; BLOCK_SIZE], 2);
    let mut tail = OplogEntry::new_small_file(id, 4, 8, b"end".to_vec(), 2);
    let mut outboard = SeriesOutboard::first_version(b"prefixmergeend");
    outboard.version_size = 3;
    tail.set_bao_outboard(outboard.to_bytes());
    for entry in [prefix, merged, hidden, tail] {
        commit_rows(&mut persistence, vec![entry]).await;
    }

    let tx = persistence.begin_test().await.expect("begin append");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let head = state.writer_head(id, false).await.expect("writer head");
    assert_eq!(head.version, 9);
    assert_eq!(head.pending_bytes, b"prefixmergeend");
    let scans = scans.lock().expect("scans");
    assert!(
        scans
            .iter()
            .any(|s| s.filters.contains("version >= Int64(7)")),
        "{scans:?}"
    );
}

#[tokio::test]
async fn cold_byte_writer_reserves_above_empty_versions_without_a_second_history_scan() {
    use utilities::bao_outboard::SeriesOutboard;

    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::FilePhysicalSeries,
        file.pond_id(),
    );
    let mut tail = OplogEntry::new_small_file(id, 10, 3, b"tail".to_vec(), 2);
    tail.set_bao_outboard(SeriesOutboard::first_version(b"tail").to_bytes());
    let empty = OplogEntry::new_small_file(id, 9, 7, Vec::new(), 2);
    let foreign = id.with_pond_id(uuid7::uuid7());
    commit_rows(&mut persistence, vec![tail, empty, row(foreign, 100)]).await;

    let tx = persistence.begin_test().await.expect("begin append");
    let state = tx.state().expect("state");
    let scans = record_scans(&state).await;
    let head = state.writer_head(id, false).await.expect("writer head");
    assert_eq!(head.version, 8);
    assert_eq!(head.pending_bytes, b"tail");
    assert_eq!(
        state
            .allocate_version_for_write(id)
            .await
            .expect("next reservation"),
        9
    );

    let scans = scans.lock().expect("scans");
    let history_scans = scans
        .iter()
        .filter(|scan| {
            scan.columns.iter().any(|c| c == "version")
                && !scan.filters.contains("version = Int64(")
        })
        .count();
    assert_eq!(history_scans, 1, "expected one metadata pass: {scans:?}");
}

#[tokio::test]
async fn consecutive_series_writers_preserve_runs_without_history_scans() {
    use tokio::io::AsyncWriteExt;
    use utilities::bao_outboard::{BLOCK_SIZE, SeriesOutboard};

    let (_dir, mut persistence, _) = fixture().await;
    let path = "/series.log";
    let mut stream = vec![b'x'; BLOCK_SIZE - 4];
    let tx = persistence.begin_test().await.expect("begin seed");
    let root = tx.root().await.expect("root");
    append_series(&root, path, &stream).await;
    tx.commit_test().await.expect("commit seed");

    let tx = persistence.begin_test().await.expect("begin append");
    let root = tx.root().await.expect("root");
    let state = tx.state().expect("state");
    let id = root.get_node_path(path).await.expect("file").id();
    append_series(&root, path, b"\n").await;
    stream.push(b'\n');
    let file = root
        .open_file_for_write_with_type(path, EntryType::FilePhysicalSeries)
        .await
        .expect("open destination");
    let scans = record_scans(&state).await;
    for i in 0..8 {
        let (bytes, attrs, time) = if i % 2 == 0 {
            (
                b"timed\n".as_slice(),
                r#"{"watertown.timestamp_column":"ts"}"#,
                Some(i),
            )
        } else {
            (b"empty\n".as_slice(), r#"{"points":"none"}"#, None)
        };
        let mut writer = file.async_writer().await.expect("writer");
        writer.write_all(bytes).await.expect("write");
        if let Some(t) = time {
            writer.set_temporal_metadata(t, t, "ts".to_string());
        }
        writer
            .set_logical_attributes(
                tinyfs::LogicalAttributes::from_canonical(attrs.as_bytes()).unwrap(),
            )
            .unwrap();
        writer.shutdown().await.expect("shutdown");
        stream.extend_from_slice(bytes);

        let inner = state.inner.lock().await;
        let record = inner.records.last().expect("queued run");
        assert_eq!(record.version, i + 3);
        assert_eq!(record.content.as_deref(), Some(bytes));
        assert_eq!(record.extended_attributes.as_deref(), Some(attrs));
        assert_eq!((record.min_event_time, record.max_event_time), (time, time));
        let leaf =
            sync_store::content::file_leaf_hash(bytes, time, time, Some(attrs)).expect("hash");
        assert_eq!(record.logical_leaf_hash, Some(leaf.to_hex()));
        let outboard =
            SeriesOutboard::from_bytes(record.bao_outboard.as_deref().expect("outboard"))
                .expect("decode");
        assert_eq!(outboard.cumulative_size, stream.len() as u64);
        assert_eq!(
            outboard.cumulative_blake3,
            SeriesOutboard::first_version(&stream).cumulative_blake3
        );
    }
    assert!(
        scans.lock().expect("scans").is_empty(),
        "reopened writers scanned Delta"
    );

    // An explicitly versioned import between writers must invalidate the
    // hot partial block as well as advance the next version.
    let mut imported = OplogEntry::new_small_file(id, 10, 70, b"import".to_vec(), 3);
    stream.extend_from_slice(b"import");
    let mut outboard = SeriesOutboard::first_version(&stream);
    outboard.version_size = 6;
    imported.set_bao_outboard(outboard.to_bytes());
    state.add_oplog_entry(imported).await.expect("import");
    append_series(&root, path, b"end").await;
    stream.extend_from_slice(b"end");
    let meta = state.metadata(id).await.expect("latest");
    assert_eq!(meta.version, 71);
    assert_eq!(
        SeriesOutboard::from_bytes(&meta.bao_outboard.expect("outboard"))
            .expect("decode")
            .cumulative_blake3,
        SeriesOutboard::first_version(&stream).cumulative_blake3
    );
}

#[tokio::test]
async fn series_writer_only_reuses_a_live_append_as_its_tail() {
    use utilities::bao_outboard::SeriesOutboard;

    let (_dir, mut persistence, _) = fixture().await;
    let path = "/series.log";
    let tx = persistence.begin_test().await.expect("begin seed");
    let root = tx.root().await.expect("root");
    append_series(&root, path, b"").await;
    let id = root.get_node_path(path).await.expect("file").id();
    // A raw import can carry a range beyond its physical version. The
    // next two allocated loose versions will not be the live stream tail.
    let mut merged = OplogEntry::new_small_file(id, 20, 2, b"prefix".to_vec(), 2);
    merged.collapsed_through = Some(4);
    merged.set_bao_outboard(SeriesOutboard::first_version(b"prefix").to_bytes());
    tx.state()
        .expect("state")
        .add_oplog_entry(merged)
        .await
        .expect("import");
    tx.commit_test().await.expect("commit fixture");

    let tx = persistence.begin_test().await.expect("begin append");
    let root = tx.root().await.expect("root");
    for bytes in [b"hidden one".as_slice(), b"hidden two", b"tail"] {
        append_series(&root, path, bytes).await;
    }
    let meta = tx.state().expect("state").metadata(id).await.expect("tail");
    assert_eq!(meta.version, 5);
    let outboard =
        SeriesOutboard::from_bytes(&meta.bao_outboard.expect("outboard")).expect("decode");
    assert_eq!(
        outboard.cumulative_blake3,
        SeriesOutboard::first_version(b"prefixtail").cumulative_blake3
    );
}

#[tokio::test]
async fn glob_loads_physical_children_without_record_scans() {
    let (_dir, mut persistence, _) = fixture().await;
    let tx = persistence.begin_test().await.expect("begin write");
    let root = tx.root().await.expect("root");
    _ = root.create_dir_path("/ingest").await.expect("mkdir");
    for index in 0..6 {
        root.write_file_path_from_slice(
            format!("/ingest/f{index}.json"),
            format!("{{\"n\":{index}}}").as_bytes(),
        )
        .await
        .expect("write");
        append_series(&root, &format!("/ingest/s{index}.json"), b"{\"n\":1}\n").await;
    }
    tx.commit_test().await.expect("commit");

    let tx = persistence.begin_test().await.expect("begin read");
    let state = tx.state().expect("state");
    let root = tx.root().await.expect("root");
    let scans = record_scans(&state).await;
    let matches = root.collect_matches("/ingest/*.json").await.expect("glob");
    assert_eq!(matches.len(), 12);
    {
        let scans = scans.lock().expect("scans");
        for (node_path, _) in &matches {
            let node_id = node_path.id().node_id().to_string();
            assert!(
                !scans.iter().any(|scan| scan.filters.contains(&node_id)),
                "child {} was looked up record by record: {scans:?}",
                node_path.path().display()
            );
        }
    }

    let first = root
        .read_file_path_to_vec("/ingest/f3.json")
        .await
        .expect("read physical child");
    assert_eq!(first, b"{\"n\":3}");
}

#[tokio::test]
async fn batched_version_listing_matches_per_file_listing_in_one_scan_per_partition() {
    let (_dir, mut persistence, _) = fixture().await;
    let tx = persistence.begin_test().await.expect("begin write");
    let root = tx.root().await.expect("root");
    _ = root.create_dir_path("/a").await.expect("mkdir a");
    _ = root.create_dir_path("/b").await.expect("mkdir b");
    for dir in ["a", "b"] {
        for index in 0..3 {
            append_series(&root, &format!("/{dir}/s{index}"), b"one\n").await;
        }
        root.write_file_path_from_slice(format!("/{dir}/v"), b"v1")
            .await
            .expect("write v");
    }
    tx.commit_test().await.expect("commit first");
    let tx = persistence.begin_test().await.expect("begin second");
    let root = tx.root().await.expect("root");
    append_series(&root, "/a/s1", b"two\n").await;
    append_series(&root, "/b/s2", b"two\n").await;
    tx.commit_test().await.expect("commit second");

    let tx = persistence.begin_test().await.expect("begin read");
    let state = tx.state().expect("state");
    let root = tx.root().await.expect("root");
    // A pending version must be merged exactly as the per-file path does.
    append_series(&root, "/a/s0", b"pending\n").await;
    let mut ids = Vec::new();
    for path in ["/a/s0", "/a/s1", "/a/s2", "/a/v", "/b/s0", "/b/s2", "/b/v"] {
        ids.push(root.get_node_path(path).await.expect("node").id());
    }
    ids.push(ids[1]);

    let normalize = |versions: &[FileVersionInfo]| {
        versions
            .iter()
            .map(|info| {
                let extended = &info.extended_metadata;
                format!(
                    "{} {} {} {:?} {:?} {extended:?}",
                    info.version, info.timestamp, info.size, info.blake3, info.entry_type
                )
            })
            .collect::<Vec<_>>()
    };
    let mut expected = Vec::new();
    for id in &ids {
        expected.push(normalize(
            &state.list_file_versions(*id).await.expect("one"),
        ));
    }
    let scans = record_scans(&state).await;
    let listed = state.list_files_versions(&ids).await.expect("batch");
    assert_eq!(
        listed
            .iter()
            .map(|versions| normalize(versions))
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(listed[0].len(), 2, "committed plus pending version");
    assert_eq!(listed[1].len(), 2);
    assert_eq!(
        scans.lock().expect("scans").len(),
        2,
        "one metadata scan per partition"
    );
}

#[tokio::test]
async fn raw_table_read_skips_empty_tips_and_fetches_only_the_winning_revision()
-> Result<(), Box<dyn std::error::Error>> {
    use tokio::io::AsyncReadExt;

    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::TablePhysicalSeries,
        file.pond_id(),
    );
    commit_rows(&mut persistence, vec![row(id, 1)]).await;
    let winner = OplogEntry::new_small_file(id, 100, 3, b"winner".to_vec(), 2);
    let earlier = OplogEntry::new_small_file(id, 90, 3, b"earlier".to_vec(), 2);
    commit_rows(&mut persistence, vec![earlier, winner]).await;
    let empty = OplogEntry::new_small_file(id, 200, 4, Vec::new(), 2);
    let mut unknown = row(id, 5);
    unknown.size = None;
    commit_rows(&mut persistence, vec![empty, unknown]).await;

    let tx = persistence.begin_test().await?;
    let state = tx.state()?;
    let scans = record_scans(&state).await;
    let mut bytes = Vec::new();
    _ = state
        .async_file_reader(id)
        .await?
        .read_to_end(&mut bytes)
        .await?;
    assert_eq!(bytes, b"winner");
    {
        let scans = scans.lock().expect("scans");
        assert_eq!(scans.len(), 2, "{scans:?}");
        assert!(!scans[0].columns.iter().any(|c| c == "content"));
        assert!(
            scans[0].filters.contains("version >= Int64(3)"),
            "{scans:?}"
        );
        assert!(scans[1].filters.contains("version = Int64(3)"), "{scans:?}");
    }

    // Imported pending rows can tie or precede a committed version.
    let tie = OplogEntry::new_small_file(id, 100, 3, b"tie".to_vec(), 2);
    let foreign = row(id.with_pond_id(uuid7::uuid7()), 9);
    state
        .inner
        .lock()
        .await
        .records
        .extend([row(id, 2), tie, foreign]);
    bytes.clear();
    _ = state
        .async_file_reader(id)
        .await?
        .read_to_end(&mut bytes)
        .await?;
    assert_eq!(bytes, b"winner");
    Ok(())
}

#[tokio::test]
async fn latest_table_candidates_keep_occurrences_and_closed_pending_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::TablePhysicalSeries,
        file.pond_id(),
    );
    commit_rows(&mut persistence, vec![row(id, 1)]).await;
    // The empty occurrence still participates in naming the payload.
    let empty = OplogEntry::new_small_file(id, 10, 7, Vec::new(), 2);
    let mut legacy = row(id, 7);
    legacy.size = None;
    commit_rows(&mut persistence, vec![empty, legacy]).await;
    let tx = persistence.begin_test().await?;
    let state = tx.state()?;
    let candidates = state.latest_version_candidates(id).await?;
    let names = |rows: &[FileVersionInfo]| {
        rows.iter()
            .map(FileVersionInfo::record_name)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(&candidates),
        names(&state.list_file_versions(id).await?[1..])
    );
    let payload = candidates.iter().find(|v| v.size > 0).expect("payload");
    assert_eq!(
        payload.record_name(),
        RecordName {
            version: 7,
            occurrence: 1
        }
    );
    assert_eq!(
        state.read_file_version(id, payload.record_name()).await?,
        vec![7; 4096]
    );

    let bytes = utilities::test_helpers::generate_parquet_with_timestamps(vec![(500, 10.0)])?;
    _ = state
        .store_file_series_from_parquet(id, &bytes, None)
        .await?;
    let candidates = state.latest_version_candidates(id).await?;
    assert_eq!(
        names(&candidates),
        names(&state.list_file_versions(id).await?[1..])
    );
    let pending = candidates.last().expect("pending append");
    assert_eq!(pending.version, 8);
    assert_eq!(
        state.read_file_version(id, pending.record_name()).await?,
        bytes
    );
    let scans = record_scans(&state).await;
    let mut raw = Vec::new();
    _ = tokio::io::AsyncReadExt::read_to_end(&mut state.async_file_reader(id).await?, &mut raw)
        .await?;
    assert_eq!(raw, bytes);
    assert!(scans.lock().expect("scans").is_empty());
    state
        .inner
        .lock()
        .await
        .records
        .last_mut()
        .expect("pending")
        .blake3 = Some("wrong".into());
    assert!(matches!(
        state.async_file_reader(id).await,
        Err(TLogFSError::ContentIntegrityError { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn latest_table_candidates_recover_below_empty_and_superseded_tips()
-> Result<(), Box<dyn std::error::Error>> {
    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::TablePhysicalSeries,
        file.pond_id(),
    );
    // The lower-numbered merge covers v7, but the loose v3 is still live.
    let mut merge = row(id, 2);
    merge.collapsed_from = Some(4);
    merge.collapsed_through = Some(7);
    commit_rows(&mut persistence, vec![merge, row(id, 3)]).await;
    for tip in [
        row(id, 7),
        OplogEntry::new_small_file(id, 1, 8, Vec::new(), 2),
    ] {
        commit_rows(&mut persistence, vec![tip]).await;
        let tx = persistence.begin_test().await?;
        let state = tx.state()?;
        let candidates = state.latest_version_candidates(id).await?;
        let winner = candidates
            .iter()
            .filter(|v| v.size > 0)
            .map(|v| v.version)
            .max();
        assert_eq!(winner, Some(3));
        tx.commit_test().await?;
    }
    Ok(())
}

#[tokio::test]
async fn latest_table_candidates_propagate_invalid_tip_metadata()
-> Result<(), Box<dyn std::error::Error>> {
    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::TablePhysicalSeries,
        file.pond_id(),
    );
    commit_rows(&mut persistence, vec![row(id, 1)]).await;
    let mut invalid = row(id, 2);
    invalid.size = Some(-1);
    commit_rows(&mut persistence, vec![invalid]).await;
    let tx = persistence.begin_test().await?;
    let state = tx.state()?;
    let scans = record_scans(&state).await;
    let error = state
        .latest_version_candidates(id)
        .await
        .expect_err("invalid size");
    assert!(
        error.to_string().contains("invalid logical size"),
        "{error}"
    );
    assert_eq!(
        scans.lock().expect("scans").len(),
        1,
        "must not retry a failed read"
    );
    Ok(())
}

#[tokio::test]
async fn table_suffix_pushes_the_version_cursor_into_delta()
-> Result<(), Box<dyn std::error::Error>> {
    let (_dir, mut persistence, file) = fixture().await;
    let id = FileID::new_in_partition(
        file.part_id(),
        EntryType::TablePhysicalSeries,
        file.pond_id(),
    );
    commit_rows(
        &mut persistence,
        vec![row(id, 1), row(id, 3), row(id, 8), row(file, 9)],
    )
    .await;
    let tx = persistence.begin_test().await?;
    let state = tx.state()?;
    let scans = record_scans(&state).await;
    let versions = state
        .committed_table_suffix(id, 3)
        .await?
        .expect("unique native versions");
    assert_eq!(versions.iter().map(|v| v.version).collect::<Vec<_>>(), [8]);
    let scans = scans.lock().expect("scans");
    assert_eq!(scans.len(), 1, "{scans:?}");
    let scan = &scans[0];
    assert!(scan.filters.contains("version > Int64(3)"), "{scan:?}");
    assert!(
        !scan
            .columns
            .iter()
            .any(|c| c == "content" || c == "bao_outboard"),
        "{scan:?}"
    );
    Ok(())
}

// Plan 0112: separate discovering six heads from reading six known records.
// This control uses only nonempty, single-writer table appends, one row each.
#[tokio::test]
async fn six_series_heads_after_reopen() -> Result<(), Box<dyn std::error::Error>> {
    use tokio::io::AsyncWriteExt;

    #[derive(Deserialize)]
    struct Head {
        node_id: String,
        version: i64,
    }

    let (dir, mut persistence, _) = fixture().await;
    let pond = persistence.pond_id().to_owned();
    let mut heads = HashMap::new();
    let updates: &[&[usize]] = &[&[0, 1, 2, 3, 4, 5], &[1, 3, 5], &[1, 5], &[1]];
    for (tick, changed) in updates.iter().enumerate() {
        let tx = persistence.begin_test().await?;
        let root = tx.root().await?;
        if tick == 0 {
            _ = root.create_dir_path("/alerts").await?;
        }
        for &check in *changed {
            // The last decision for check 1 refers to an older observation.
            let time_ms = if tick == 3 {
                500
            } else {
                (tick as i64 + 1) * 1000
            };
            let bytes = utilities::test_helpers::generate_parquet_with_timestamps(vec![(
                time_ms,
                check as f64,
            )])?;
            let mut writer = root
                .async_writer_path_with_type(
                    format!("/alerts/{check}.series"),
                    EntryType::TablePhysicalSeries,
                )
                .await?;
            writer.set_mtime(1_700_000_000_000_000 - tick as i64);
            writer.write_all(&bytes).await?;
            _ = writer.infer_temporal_bounds().await?;
        }
        root.write_file_path_from_slice("/alerts/unrelated", b"other")
            .await?;
        // Retain the writer's answers outside the pond as an oracle, not a cache.
        for record in tx.state()?.uncommitted_live_rows().await? {
            if record.file_type == EntryType::TablePhysicalSeries {
                _ = heads.insert(pending_record_owner(&record)?, record);
            }
        }
        tx.commit_test().await?;
    }
    drop(persistence);
    let mut reopened = OpLogPersistence::open(dir.path().join("pond"), pond.clone()).await?;
    let tx = reopened.begin_test().await?;
    let state = tx.state()?;
    let scans = record_scans(&state).await;
    let ids: Vec<_> = heads.keys().copied().collect();
    assert_eq!(ids.len(), 6);
    let part = ids[0].part_id();
    assert!(ids.iter().all(|id| id.part_id() == part));
    let history = state.list_files_versions(&ids).await?;
    assert_eq!(history.iter().map(Vec::len).sum::<usize>(), 12);
    let mut late_heads = 0;
    for (id, versions) in ids.iter().zip(&history) {
        let last = versions.iter().max_by_key(|v| v.version).expect("nonempty");
        let written = &heads[id];
        assert_eq!(last.version, written.version as u64);
        assert_eq!(last.timestamp, written.timestamp);
        assert_eq!(
            last.event_times(),
            (written.min_event_time, written.max_event_time)
        );
        let newest = versions
            .iter()
            .map(|v| v.event_times().1.expect("one timed row"))
            .max()
            .expect("nonempty");
        if last.event_times().1.expect("timed head") < newest {
            late_heads += 1;
        }
    }
    assert_eq!(late_heads, 1);

    let inner = state.inner.lock().await;
    let partition = format!("pond_id = '{pond}' AND part_id = '{part}'");
    let nodes = ids
        .iter()
        .map(|id| format!("'{}'", id.node_id()))
        .collect::<Vec<_>>()
        .join(", ");
    let discovered: Vec<Head> = inner
        .query_oplog_rows(&format!(
            "SELECT node_id, MAX(version) AS version FROM delta_table \
             WHERE {partition} AND node_id IN ({nodes}) GROUP BY node_id"
        ))
        .await?;
    assert_eq!(discovered.len(), heads.len());
    let selected = discovered
        .iter()
        .map(|head| {
            format!(
                "(node_id = '{}' AND version = {})",
                head.node_id, head.version
            )
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    let records: Vec<OplogEntry> = inner
        .query_oplog_rows(&format!(
            "SELECT * FROM delta_table WHERE {partition} AND ({selected})"
        ))
        .await?;
    for record in records {
        let expected = heads
            .remove(&pending_record_owner(&record)?)
            .expect("one record per head");
        assert_eq!(record.version, expected.version);
        assert_eq!(
            record.content.expect("inline table"),
            expected.content.expect("written table")
        );
    }
    assert!(heads.is_empty());
    let scans = scans.lock().expect("scans");
    assert_eq!(
        scans.len(),
        3,
        "list, grouped discovery, exact fetch: {scans:?}"
    );
    assert_eq!(
        scans
            .iter()
            .map(|s| s.columns.iter().any(|c| c == "content"))
            .collect::<Vec<_>>(),
        [false, false, true]
    );
    Ok(())
}
