// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for `pond apply` `kind: backup` / `kind: remote`
//! (Decisions L9/L11): authoring a governed attachment declaratively, in the
//! same document that creates the limiters governing it.
//!
//! The point of L11 is that YAML authoring is a *surface*, not a second
//! implementation: an attachment created by `pond apply` must be
//! indistinguishable from one created by `pond backup add`, and must be
//! governed by the limiters it names.  These tests assert both halves.
//!
//! All remotes are `file://`, so nothing here touches the network.

use cmd::commands::{
    apply_command, init_command, pull_command, pull_command_with_rebuild, push_command,
    remote::list_remote_names, remote::load_remote_attachment, status_command,
};
use cmd::common::ShipContext;
use object_store::ObjectStoreExt;
use provider::factory::rate_limit::LimitUnit;
use std::{collections::HashMap, sync::Once};
use steward::{PondUserMetadata, REMOTE_MODE_PREFIX, RemoteMode};
use tempfile::TempDir;
use tinyfs::EntryType;
use tokio::io::AsyncWriteExt;

static INIT_LOG: Once = Once::new();
fn init_log() {
    INIT_LOG.call_once(|| {
        let _ = env_logger::builder().is_test(true).try_init();
    });
}

fn ctx_for(pond_path: &std::path::Path, args: Vec<&str>) -> ShipContext {
    ShipContext {
        pond_path: Some(pond_path.to_path_buf()),
        host_root: None,
        mount_specs: Vec::new(),
        original_args: args.into_iter().map(String::from).collect(),
    }
}

/// Write `yaml` to a file under `dir` and run `pond apply -f` on it.
async fn apply_yaml(ctx: &ShipContext, dir: &std::path::Path, yaml: &str) -> anyhow::Result<()> {
    let path = dir.join(format!("apply-{}.yaml", uuid::Uuid::new_v4()));
    std::fs::write(&path, yaml)?;
    apply_command(ctx, &[path.to_string_lossy().to_string()]).await
}

async fn write_small_file(ctx: &ShipContext, path: &str, bytes: &[u8]) -> anyhow::Result<()> {
    let mut ship = ctx.open_pond().await?;
    ship.write_transaction(
        &PondUserMetadata::new(vec!["copy".to_string(), path.to_string()]),
        async |fs| {
            let root = fs.root().await?;
            let mut w = root
                .async_writer_path_with_type(path, EntryType::FilePhysicalVersion)
                .await?;
            w.write_all(bytes)
                .await
                .map_err(|e| steward::StewardError::Aborted(format!("write: {}", e)))?;
            w.shutdown()
                .await
                .map_err(|e| steward::StewardError::Aborted(format!("close: {}", e)))?;
            Ok(())
        },
    )
    .await?;
    Ok(())
}

async fn read_small_file(ctx: &ShipContext, path: &str) -> anyhow::Result<Vec<u8>> {
    let mut ship = ctx.open_pond().await?;
    let pond = ship
        .as_pond_mut()
        .ok_or_else(|| anyhow::anyhow!("expected pond steward"))?;
    let tx = pond
        .begin_read(&PondUserMetadata::new(vec![
            "test".to_string(),
            "read".to_string(),
            path.to_string(),
        ]))
        .await?;
    let bytes = tx.root().await?.read_file_path_to_vec(path).await?;
    let _ = tx.commit().await?;
    Ok(bytes)
}

/// One document creating a generous byte budget, one creating an ops budget,
/// and one attaching a backup governed by both.
/// Build a real upstream pond in `tmp` and push it to a `file://` content
/// store, returning that URL.  A pull-mode remote must point at an existing
/// pond, so an empty directory cannot stand in for one.
async fn publish_upstream(tmp: &TempDir, name: &str) -> String {
    let producer = tmp.path().join(format!("producer-{name}"));
    let url = sync_store::testing::in_memory_remote_url(name);

    let ctx = ctx_for(&producer, vec!["pond", "init"]);
    init_command(&ctx, "producer-host")
        .await
        .expect("init producer");
    write_small_file(&ctx, "/hello.txt", b"content for a governed consumer")
        .await
        .expect("write");
    // Generous budgets: this push is scaffolding, not the thing under test.
    apply_yaml(&ctx, tmp.path(), &governed_backup_yaml(&url, 1024, 100_000))
        .await
        .expect("apply producer backup");
    push_command(&ctx, Some("origin".to_string()))
        .await
        .expect("publish upstream");
    url
}

async fn publish_large_upstream(tmp: &TempDir, name: &str) -> String {
    const TWO_MIB: usize = 2 * 1024 * 1024;

    let producer = tmp.path().join(format!("producer-{name}"));
    let url = sync_store::testing::in_memory_remote_url(name);
    let ctx = ctx_for(&producer, vec!["pond", "init"]);
    init_command(&ctx, "producer-host")
        .await
        .expect("init producer");
    write_small_file(&ctx, "/large.bin", &vec![0xA5; TWO_MIB])
        .await
        .expect("write large file");
    apply_yaml(
        &ctx,
        tmp.path(),
        &governed_backup_yaml_with_burst(&url, 1024, 100_000, 8),
    )
    .await
    .expect("apply producer backup");
    push_command(&ctx, Some("origin".to_string()))
        .await
        .expect("publish large upstream");
    url
}

/// A pull-mode attachment governed by a byte and an ops limiter.
fn governed_pull_yaml(url: &str, mib_per_day: u64, ops_per_hour: u64) -> String {
    format!(
        r#"version: v1
kind: mknod
metadata:
  path: /sys/limits/pull-bytes
spec:
  factory: rate-limit
  config:
    unit: MiB/day
    limit: {mib_per_day}
    burst: 1
---
version: v1
kind: mknod
metadata:
  path: /sys/limits/pull-ops
spec:
  factory: rate-limit
  config:
    unit: ops/hour
    limit: {ops_per_hour}
---
version: v1
kind: remote
metadata:
  path: /sys/remotes/upstream
spec:
  url: {url}
  mount: /sources/upstream
  limits:
    bytes: /sys/limits/pull-bytes
    ops: /sys/limits/pull-ops
"#
    )
}

fn governed_backup_yaml(url: &str, mib_per_day: u64, ops_per_hour: u64) -> String {
    governed_backup_yaml_with_burst(url, mib_per_day, ops_per_hour, 2)
}

fn governed_backup_yaml_with_burst(
    url: &str,
    mib_per_day: u64,
    ops_per_hour: u64,
    byte_burst_mib: u64,
) -> String {
    format!(
        r#"version: v1
kind: mknod
metadata:
  path: /sys/limits/backup-bytes
spec:
  factory: rate-limit
  config:
    unit: MiB/day
    limit: {mib_per_day}
    burst: {byte_burst_mib}
---
version: v1
kind: mknod
metadata:
  path: /sys/limits/backup-ops
spec:
  factory: rate-limit
  config:
    unit: ops/hour
    limit: {ops_per_hour}
---
version: v1
kind: backup
metadata:
  path: /sys/remotes/origin
spec:
  url: {url}
  limits:
    bytes: /sys/limits/backup-bytes
    ops: /sys/limits/backup-ops
  overwrite: true
"#
    )
}

fn pull_remote_yaml(url: &str, overwrite: bool, migrate_watermark: bool) -> String {
    format!(
        r#"version: v1
kind: remote
metadata:
  path: /sys/remotes/upstream
spec:
  url: {url}
  mount: /sources/upstream
  overwrite: {overwrite}
  migrate_watermark: {migrate_watermark}
"#
    )
}

async fn publish_equivalent_remotes(tmp: &TempDir, name: &str) -> (ShipContext, String, String) {
    let producer = tmp.path().join(format!("producer-{name}"));
    let first = sync_store::testing::in_memory_remote_url(&format!("{name}-first"));
    let second = sync_store::testing::in_memory_remote_url(&format!("{name}-second"));
    let ctx = ctx_for(&producer, vec!["pond", "init"]);
    init_command(&ctx, "producer-host")
        .await
        .expect("init producer");
    apply_yaml(
        &ctx,
        tmp.path(),
        &format!(
            "version: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/first\nspec:\n  url: {first}\n---\nversion: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/second\nspec:\n  url: {second}\n"
        ),
    )
    .await
    .expect("attach equivalent producer remotes");
    write_small_file(&ctx, "/hello.txt", b"same commit on both remotes")
        .await
        .expect("write producer content");
    push_command(&ctx, None)
        .await
        .expect("publish identical producer tip");
    (ctx, first, second)
}

/// A governed backup authored entirely in YAML behaves like one authored with
/// `pond backup add`: it attaches, it records its limiter bindings, and a push
/// under a generous budget succeeds.
///
/// The limiters are created by `mknod` documents in the *same* file as the
/// attachment that names them, which is the case the phase ordering exists
/// for: attaching validates the limiter paths, so the nodes must already be
/// committed.
#[tokio::test]
async fn apply_creates_a_governed_backup_in_one_document() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let url = sync_store::testing::in_memory_remote_url("apply-governed-ok");

    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");
    write_small_file(&ctx, "/hello.txt", b"hello from an applied pond")
        .await
        .expect("write");

    apply_yaml(&ctx, tmp.path(), &governed_backup_yaml(&url, 100, 10_000))
        .await
        .expect("apply governed backup");

    let mut ship = ctx.open_pond().await.expect("open");
    let names = list_remote_names(&mut ship).await.expect("list");
    assert_eq!(names, vec!["origin".to_string()], "attachment not created");

    let attachment = load_remote_attachment(&mut ship, "origin")
        .await
        .expect("load");
    assert_eq!(attachment.url, url);

    // The bindings survived the round trip through the replicated document,
    // and resolve to the dimensions the limiters were created with.
    let mut limits = attachment.resolved_limits().expect("resolve limits");
    limits.sort_by_key(|(u, _)| format!("{u}"));
    assert_eq!(
        limits,
        vec![
            (LimitUnit::Bytes, "/sys/limits/backup-bytes".to_string()),
            (LimitUnit::Ops, "/sys/limits/backup-ops".to_string()),
        ]
    );
    drop(ship);

    push_command(&ctx, Some("origin".to_string()))
        .await
        .expect("push under a generous budget must succeed");
}

#[tokio::test]
async fn reapplying_an_unchanged_governed_backup_is_a_noop() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let url = sync_store::testing::in_memory_remote_url("apply-governed-noop");
    let yaml = governed_backup_yaml(&url, 100, 10_000);
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    apply_yaml(&ctx, tmp.path(), &yaml)
        .await
        .expect("first apply");
    let before_steward = ctx.open_pond().await.expect("open before");
    let before = before_steward
        .as_pond()
        .expect("pond steward")
        .last_write_seq();

    apply_yaml(&ctx, tmp.path(), &yaml)
        .await
        .expect("second apply");
    let after_steward = ctx.open_pond().await.expect("open after");
    let after = after_steward
        .as_pond()
        .expect("pond steward")
        .last_write_seq();

    assert_eq!(
        after, before,
        "an unchanged remote apply must not create a config commit"
    );
}

/// The monitoring API reports one bounded row per configured limiter without
/// opening the remote or scanning `/sys/limits/usage`.
#[tokio::test]
async fn limits_status_reports_governed_backup_by_path_and_unit() {
    init_log();
    let tmp = TempDir::new().expect("tempdir");
    let pond = tmp.path().join("pond");
    let url = sync_store::testing::in_memory_remote_url("limits-status");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "limits-status-pond")
        .await
        .expect("init");

    apply_yaml(&ctx, tmp.path(), &governed_backup_yaml(&url, 1024, 100_000))
        .await
        .expect("apply governed backup");

    let rows = cmd::commands::limits::collect_limiter_status(&ctx)
        .await
        .expect("collect limits");
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r.pond == "limits-status-pond"));
    assert!(rows.iter().all(|r| r.remotes == "origin"));
    assert!(rows.iter().all(|r| r.error.is_none()));
    assert!(
        rows.iter()
            .any(|r| { r.limiter == "/sys/limits/backup-bytes" && r.unit == "bytes" })
    );
    assert!(
        rows.iter()
            .any(|r| { r.limiter == "/sys/limits/backup-ops" && r.unit == "ops" })
    );
}

/// Several remotes may deliberately share one pond-wide budget.  Monitoring
/// reports that limiter once, preserving the remote names as context instead
/// of multiplying the same state by attachment count.
#[tokio::test]
async fn limits_status_deduplicates_a_shared_limiter() {
    init_log();
    let tmp = TempDir::new().expect("tempdir");
    let upstream = publish_upstream(&tmp, "limits-shared-upstream-a").await;
    let upstream2 = publish_upstream(&tmp, "limits-shared-upstream-b").await;
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "limits-shared-consumer")
        .await
        .expect("init");

    let mut yaml = governed_pull_yaml(&upstream, 1024, 100_000);
    yaml.push_str(&format!(
        r#"---
version: v1
kind: remote
metadata:
  path: /sys/remotes/upstream2
spec:
  url: {upstream2}
  mount: /sources/upstream2
  limits:
    bytes: /sys/limits/pull-bytes
    ops: /sys/limits/pull-ops
"#
    ));
    apply_yaml(&ctx, tmp.path(), &yaml)
        .await
        .expect("apply shared limits");

    let rows = cmd::commands::limits::collect_limiter_status(&ctx)
        .await
        .expect("collect limits");
    assert_eq!(rows.len(), 2, "shared byte/ops limiters must not repeat");
    assert!(
        rows.iter().all(|row| row.remotes == "upstream,upstream2"),
        "{rows:?}"
    );
}

/// The binding is not decorative: a backup attached by `pond apply` naming a
/// budget of one byte per day cannot push.
///
/// This is the failure the whole feature exists to prevent -- a runaway
/// process spending remote resources -- reached entirely through the
/// declarative surface.
#[tokio::test]
async fn an_applied_backup_is_actually_governed() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let url = sync_store::testing::in_memory_remote_url("apply-governed-denied");

    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");
    write_small_file(&ctx, "/hello.txt", b"hello from a throttled pond")
        .await
        .expect("write");

    // One op per hour cannot cover the post-commit push triggered by the
    // attachment. The attachment remains durably applied, but the command must
    // now surface that publication failure instead of reporting false success.
    let apply_error = apply_yaml(&ctx, tmp.path(), &governed_backup_yaml(&url, 100, 1))
        .await
        .expect_err("apply must surface the governed auto-push failure");
    let apply_message = format!("{apply_error:#}");
    assert!(
        apply_message.contains("rate limit") || apply_message.contains("retry in"),
        "expected a rate-limit refusal from apply, got: {apply_message}"
    );

    let err = push_command(&ctx, Some("origin".to_string()))
        .await
        .expect_err("push must be refused by the ops budget");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("rate limit") || msg.contains("retry in"),
        "expected a rate-limit refusal, got: {msg}"
    );
}

/// `kind: remote` requires a mount, because a pull-mode attachment has to say
/// where the imported pond lands.
#[tokio::test]
async fn a_remote_without_a_mount_is_refused() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: remote\nmetadata:\n  path: /sys/remotes/water\nspec:\n  url: file:///tmp/nope\n",
    )
    .await
    .expect_err("mountless remote must be refused");
    assert!(
        format!("{err:#}").contains("requires 'mount'"),
        "unexpected error: {err:#}"
    );
}

/// A backup mirrors the whole pond, so there is nothing for a mount to mean.
/// Accepting one silently would leave an operator believing a subtree was
/// being backed up when the entire pond was.
#[tokio::test]
async fn a_backup_with_a_mount_is_refused() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/origin\nspec:\n  url: file:///tmp/nope\n  mount: /sources/x\n",
    )
    .await
    .expect_err("mounted backup must be refused");
    assert!(
        format!("{err:#}").contains("not valid for kind 'backup'"),
        "unexpected error: {err:#}"
    );
}

/// An unknown limit dimension must fail at apply time, not at push time.  A
/// typo'd budget that is silently ignored is an ungoverned remote, which is
/// exactly the state this feature exists to make impossible.
#[tokio::test]
async fn an_unknown_limit_dimension_is_refused_at_apply_time() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/origin\nspec:\n  url: file:///tmp/nope\n  limits:\n    megabytes: /sys/limits/x\n",
    )
    .await
    .expect_err("unknown dimension must be refused");
    assert!(
        format!("{err:#}").contains("megabytes"),
        "unexpected error: {err:#}"
    );

    let mut ship = ctx.open_pond().await.expect("open");
    assert!(
        list_remote_names(&mut ship).await.expect("list").is_empty(),
        "a refused attachment must leave no trace"
    );
}

/// Naming a limiter that does not exist must fail loudly.  Treating a missing
/// budget as "unlimited" would turn a typo into an ungoverned remote.
#[tokio::test]
async fn a_missing_limiter_node_is_refused() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let remote = tmp.path().join("remote");
    std::fs::create_dir_all(&remote).expect("mkdir remote");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");
    write_small_file(&ctx, "/hello.txt", b"x")
        .await
        .expect("write");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        &format!(
            "version: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/origin\nspec:\n  url: file://{}\n  limits:\n    bytes: /sys/limits/does-not-exist\n",
            remote.display()
        ),
    )
    .await
    .expect_err("attach with a missing limiter must be refused");
    assert!(
        format!("{err:#}").contains("does-not-exist"),
        "unexpected error: {err:#}"
    );

    let mut ship = ctx.open_pond().await.expect("open");
    assert!(
        list_remote_names(&mut ship).await.expect("list").is_empty(),
        "a refused attachment must leave no trace"
    );
}

/// `bidirectional: true` selects `RemoteMode::Both` on a backup, and is
/// rejected on a `kind: remote`, matching the CLI verbs it replaces.
#[tokio::test]
async fn bidirectional_selects_both_on_a_backup_and_is_refused_on_a_remote() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let remote = tmp.path().join("remote");
    std::fs::create_dir_all(&remote).expect("mkdir remote");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    apply_yaml(
        &ctx,
        tmp.path(),
        &format!(
            "version: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/origin\nspec:\n  url: file://{}\n  bidirectional: true\n",
            remote.display()
        ),
    )
    .await
    .expect("apply bidirectional backup");

    let ship = ctx.open_pond().await.expect("open");
    let mode = ship
        .control_table()
        .raw_config_get(&format!("{REMOTE_MODE_PREFIX}origin"))
        .await
        .expect("get mode")
        .expect("mode set");
    assert_eq!(mode, RemoteMode::Both.as_str());
    drop(ship);

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: remote\nmetadata:\n  path: /sys/remotes/water\nspec:\n  url: file:///tmp/nope\n  mount: /sources/water\n  bidirectional: true\n",
    )
    .await
    .expect_err("bidirectional remote must be refused");
    assert!(
        format!("{err:#}").contains("not valid for kind 'remote'"),
        "unexpected error: {err:#}"
    );
}

// ===========================================================================
// Storage profiles (docs/planning/0096-storage-profiles/storage-profile-design.md)
// ===========================================================================

/// A profile and an inline connection field together must be refused at apply
/// time (Decision A4).  Silently preferring one would give an operator a
/// working pond talking to the wrong storage.
#[tokio::test]
async fn a_profile_plus_inline_credentials_is_refused() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/origin\nspec:\n  url: s3://bucket\n  storage: /sys/storage/minio\n  endpoint: http://elsewhere:9000\n",
    )
    .await
    .expect_err("conflicting authoring styles must be refused");
    assert!(
        format!("{err:#}").contains("endpoint"),
        "the conflicting field should be named: {err:#}"
    );
}

/// A literal credential in a profile must be refused at `pond apply` time
/// (Decision A1).  A profile node is replicated, and is more inviting to
/// `pond cat` than an attachment ever was.
#[tokio::test]
async fn a_literal_credential_in_a_profile_is_refused() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: mknod\nmetadata:\n  path: /sys/storage/minio\nspec:\n  factory: storage-minio\n  config:\n    endpoint: http://watershop:9000\n    access_key_id: ${env:S3_ACCESS_KEY}\n    secret_access_key: hunter2\n",
    )
    .await
    .expect_err("a literal secret must be refused");
    assert!(
        format!("{err:#}").contains("secret_access_key"),
        "unexpected error: {err:#}"
    );
}

/// A `storage-minio` profile does not serve a `file://` URL, and saying so at
/// attach time beats an opaque failure on the first push.
#[tokio::test]
async fn a_profile_that_does_not_serve_the_url_is_refused_at_attach() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let remote = tmp.path().join("remote");
    std::fs::create_dir_all(&remote).expect("mkdir remote");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        &format!(
            "version: v1\nkind: mknod\nmetadata:\n  path: /sys/storage/minio\nspec:\n  factory: storage-minio\n  config:\n    endpoint: http://watershop:9000\n    access_key_id: ${{env:PATH}}\n    secret_access_key: ${{env:PATH}}\n---\nversion: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/origin\nspec:\n  url: file://{}\n  storage: /sys/storage/minio\n",
            remote.display()
        ),
    )
    .await
    .expect_err("a minio profile must not serve file://");
    assert!(
        format!("{err:#}").contains("does not serve"),
        "unexpected error: {err:#}"
    );
}

/// Naming a profile that does not exist must fail loudly rather than fall
/// back to running without credentials.
#[tokio::test]
async fn a_missing_profile_is_refused_at_attach() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/origin\nspec:\n  url: s3://bucket\n  storage: /sys/storage/nope\n",
    )
    .await
    .expect_err("a missing profile must be refused");
    assert!(
        format!("{err:#}").contains("/sys/storage/nope"),
        "unexpected error: {err:#}"
    );

    let mut ship = ctx.open_pond().await.expect("open");
    assert!(
        list_remote_names(&mut ship).await.expect("list").is_empty(),
        "a refused attachment must leave no trace"
    );
}

/// Binding reads the *stored* config, where the `${env:...}` references
/// survive, not the node's rendered content, which is expanded and redacted.
/// This is what lets one replicated profile document authenticate each replica
/// as itself (Decision A6).
#[tokio::test]
async fn a_profile_binds_from_the_stored_reference_not_the_rendered_view() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: mknod\nmetadata:\n  path: /sys/storage/minio\nspec:\n  factory: storage-minio\n  config:\n    endpoint: http://watershop:9000\n    access_key_id: ${env:PATH}\n    secret_access_key: ${env:PATH}\n",
    )
    .await
    .expect("apply profile");

    let mut ship = ctx.open_pond().await.expect("open");
    let pond = ship.as_pond_mut().expect("pond steward");
    let profile = steward::ResolvedStorage::open(pond, "/sys/storage/minio")
        .await
        .expect("read profile back");
    assert_eq!(profile.kind(), "storage-minio");
    assert!(profile.describe().contains("watershop:9000"));
    assert!(profile.serves_scheme("s3://bucket"));

    // The credential reference survived replication as text, and resolves
    // here rather than having been baked in at apply time (Decision A6).
    let opts = profile.to_storage_options().expect("resolve");
    let path = std::env::var("PATH").expect("PATH is set");
    assert_eq!(
        opts.get("secret_access_key").map(String::as_str),
        Some(path.as_str())
    );
    assert_eq!(opts.get("allow_http").map(String::as_str), Some("true"));
}

/// Phase A1: `pond status` still renders on a pond containing a profile node.
///
/// Deliberately narrow, and worth stating why.  A `file://` backup cannot name
/// a MinIO profile -- the schemes must agree -- and an `s3://` one cannot be
/// attached here, because attach performs a real push.  So the *profile-backed*
/// status line cannot be reached end-to-end without a reachable MinIO; its
/// rendering is covered instead by `format_storage_line`'s unit tests, and this
/// asserts only that a profile node in the pond does not disturb `status`.
///
/// The gap closes when the staging MinIO is restored -- the same prerequisite
/// as measuring real push bandwidth.
#[tokio::test]
async fn status_renders_on_a_pond_holding_a_profile() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    // A `file://` backup cannot name a MinIO profile (schemes must agree), so
    // the profile is applied on its own and the status path is exercised by
    // attaching it to a remote whose URL it does serve.
    let remote = tmp.path().join("remote");
    std::fs::create_dir_all(&remote).expect("mkdir");
    apply_yaml(
        &ctx,
        tmp.path(),
        &format!(
            "version: v1\nkind: mknod\nmetadata:\n  path: /sys/storage/minio\nspec:\n  factory: storage-minio\n  config:\n    endpoint: http://watershop:9000\n    access_key_id: ${{env:PATH}}\n    secret_access_key: ${{env:PATH}}\n---\nversion: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/origin\nspec:\n  url: file://{}\n",
            remote.display()
        ),
    )
    .await
    .expect("apply");

    status_command(&ctx).await.expect("status with a profile");
}

/// Only pushes are governed.  A pull-only remote carrying `limits` would
/// otherwise parse, validate, and appear in `pond status` while enforcing
/// nothing -- a claimed protection that does not exist is worse than an
/// obviously absent one.
#[tokio::test]
async fn limits_on_a_pull_only_remote_are_accepted() {
    // Ingress is governed too: a pull charges the same budget a push does, via
    // the governed content source.  So limits on a pull-only remote are a real
    // claim and must attach, not be refused as an empty one.
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_upstream(&tmp, "pull-accepted").await;

    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");

    apply_yaml(&ctx, tmp.path(), &governed_pull_yaml(&url, 10, 100))
        .await
        .expect("a governed pull-only remote should attach");

    assert_eq!(
        list_remote_names(&mut ctx.open_pond().await.expect("open"))
            .await
            .expect("list"),
        vec!["upstream".to_string()],
    );
}

/// Governing ingress must not break it: with budgets above what the transfer
/// needs, the pull still completes and the imported subtree is mounted.  This
/// is the regression guard for the governed source itself -- charging ops for
/// reads served from the preloaded snapshot, for instance, would exhaust a
/// realistic budget and turn a working pull into a throttled one.
#[tokio::test]
async fn a_governed_pull_within_budget_still_succeeds() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_upstream(&tmp, "pull-within-budget").await;

    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");

    apply_yaml(&ctx, tmp.path(), &governed_pull_yaml(&url, 1024, 100_000))
        .await
        .expect("apply");

    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("a pull inside its budget must succeed");

    let ship = ctx.open_pond().await.expect("open");
    let tip = steward::read_pull_ack(
        ship.control_table(),
        &url,
        sync_store::ContentRemote::open_at_url(&url, HashMap::new())
            .await
            .expect("open remote")
            .pond_id(),
        "main",
    )
    .await
    .expect("read acknowledgement");
    assert!(
        tip.is_some(),
        "a successful governed pull must record its acknowledgement"
    );
}

#[tokio::test]
async fn missing_watermark_retries_graft_after_authenticating_remote_head() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_upstream(&tmp, "watermark-retry").await;
    let pond = tmp.path().join("consumer-watermark-retry");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&url, false, false))
        .await
        .expect("attach pull remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("initial pull");

    let mut ship = ctx.open_pond().await.expect("open consumer");
    let remote = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
        .await
        .expect("open remote");
    let remote_pond_id = remote.pond_id();
    let remote_state = remote
        .current_publication("main")
        .await
        .expect("read remote state")
        .expect("remote publication");
    let pulled = steward::read_pull_ack(ship.control_table(), &url, remote_pond_id, "main")
        .await
        .expect("read acknowledgement")
        .expect("acknowledgement");
    let pulled_tip = pulled.snapshot_tip.clone();
    let version = ship
        .as_pond()
        .expect("pond steward")
        .data_persistence()
        .table()
        .version();
    steward::clear_acknowledgements(ship.control_table_mut(), &url, remote_pond_id, "main")
        .await
        .expect("simulate lost acknowledgement");
    drop(ship);

    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("retry after watermark loss");
    let ship = ctx.open_pond().await.expect("reopen consumer");
    assert_eq!(
        ship.as_pond()
            .expect("pond steward")
            .data_persistence()
            .table()
            .version(),
        version,
        "idempotent retry must not add a data commit"
    );
    let restored = steward::read_pull_ack(ship.control_table(), &url, remote_pond_id, "main")
        .await
        .expect("read restored acknowledgement")
        .expect("restored acknowledgement");
    let restored_state = restored
        .state(&url, remote_pond_id, "main")
        .expect("decode restored acknowledgement");
    assert!(steward::same_publication_identity(
        &restored_state,
        &remote_state
    ));
    assert_eq!(restored.snapshot_tip, pulled_tip);
}

#[tokio::test]
async fn cleared_ack_graft_authenticates_pinned_boundary_before_advanced_pull() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_upstream(&tmp, "cleared-ack-advanced").await;
    let pond = tmp.path().join("consumer-cleared-ack-advanced");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&url, false, false))
        .await
        .expect("attach pull remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("initial pull");

    let mut ship = ctx.open_pond().await.expect("open consumer");
    let remote_pond_id = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
        .await
        .expect("open remote")
        .pond_id();
    steward::clear_acknowledgements(ship.control_table_mut(), &url, remote_pond_id, "main")
        .await
        .expect("clear acknowledgement while retaining graft pin");
    drop(ship);

    let producer = tmp.path().join("producer-cleared-ack-advanced");
    let producer_ctx = ctx_for(&producer, vec!["pond", "push"]);
    write_small_file(&producer_ctx, "/advanced.txt", b"advanced after clear")
        .await
        .expect("advance producer");
    push_command(&producer_ctx, Some("origin".to_string()))
        .await
        .expect("publish advanced generation");
    let advanced = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
        .await
        .expect("open advanced remote")
        .current_publication("main")
        .await
        .expect("read advanced state")
        .expect("advanced publication");

    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("authenticate retained pin boundary and apply advanced suffix");
    let ship = ctx.open_pond().await.expect("reopen consumer");
    let acknowledgement =
        steward::read_pull_ack(ship.control_table(), &url, remote_pond_id, "main")
            .await
            .expect("read restored acknowledgement")
            .expect("restored acknowledgement")
            .state(&url, remote_pond_id, "main")
            .expect("decode restored acknowledgement");
    assert!(steward::same_publication_identity(
        &acknowledgement,
        &advanced
    ));
    assert_eq!(
        read_small_file(&ctx, "/sources/upstream/advanced.txt")
            .await
            .expect("read advanced graft content"),
        b"advanced after clear"
    );
}

#[tokio::test]
async fn missing_watermark_graft_rejects_unauthenticated_remote_head() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_upstream(&tmp, "watermark-authentication").await;
    let pond = tmp.path().join("consumer-watermark-authentication");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&url, false, false))
        .await
        .expect("attach pull remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("initial pull");

    let mut ship = ctx.open_pond().await.expect("open consumer");
    let remote_pond_id = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
        .await
        .expect("open remote")
        .pond_id();
    let pulled = steward::read_pull_ack(ship.control_table(), &url, remote_pond_id, "main")
        .await
        .expect("read acknowledgement")
        .expect("acknowledgement");
    let pulled_tip = pulled.snapshot_tip.clone();
    steward::clear_acknowledgements(ship.control_table_mut(), &url, remote_pond_id, "main")
        .await
        .expect("simulate lost acknowledgement");
    drop(ship);

    let raw = sync_store::raw_object_store_at_url(&url, HashMap::new())
        .await
        .expect("open raw remote");
    raw.delete(&object_store::path::Path::from(format!(
        "_content/v2/objects/blake3={pulled_tip}"
    )))
    .await
    .expect("remove tip object while retaining ref");

    let error = pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect_err("graft pin must not trust an unauthenticated remote row");
    assert!(
        format!("{error:#}").contains("authenticate immutable publication head"),
        "unexpected error: {error:#}"
    );
    let ship = ctx.open_pond().await.expect("reopen consumer");
    assert!(
        steward::read_pull_ack(ship.control_table(), &url, remote_pond_id, "main")
            .await
            .expect("read acknowledgement after failure")
            .is_none(),
        "failed authentication must not restore the acknowledgement"
    );
}

#[tokio::test]
async fn matching_tip_with_changed_publication_identity_is_rejected() {
    init_log();
    for mutation in ["record", "root", "generation"] {
        let tmp = TempDir::new().expect("tmp");
        let url = publish_upstream(&tmp, &format!("same-tip-changed-{mutation}")).await;
        let pond = tmp
            .path()
            .join(format!("consumer-same-tip-changed-{mutation}"));
        let ctx = ctx_for(&pond, vec!["pond", "init"]);
        init_command(&ctx, "consumer-host").await.expect("init");
        apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&url, false, false))
            .await
            .expect("attach pull remote");
        pull_command(&ctx, Some("upstream".to_string()))
            .await
            .expect("initial pull");

        let mut remote = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
            .await
            .expect("open remote");
        let original = remote
            .current_publication("main")
            .await
            .expect("read original state")
            .expect("original publication");
        let mut changed_root = original.manifest_root;
        let mut changed_record_hash = original.publication_record;
        if mutation != "generation" {
            if mutation == "root" {
                changed_root = sync_store::content::ObjectHash::of_bytes(b"changed manifest root");
            }
            let changed_record = sync_store::content::PublicationRecord::new(
                original.pond_id,
                "main",
                original.snapshot_tip,
                changed_root,
                Some(original.publication_record),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            )
            .expect("changed publication record");
            changed_record_hash = changed_record.hash();
            let _ = remote
                .put_publication_record(&changed_record)
                .await
                .expect("store changed publication record");
        }
        let changed = sync_store::PublicationState::new(
            original.pond_id,
            "main",
            original.snapshot_tip,
            changed_root,
            changed_record_hash,
            original.generation + 1,
            original.updated_at + 1,
        )
        .expect("changed publication state");
        let _ = remote
            .compare_and_swap_publication(
                sync_store::PublicationExpectation::Existing {
                    generation: original.generation,
                    publication_record: original.publication_record,
                },
                changed,
            )
            .await
            .expect("advance changed publication identity");

        let error = pull_command(&ctx, Some("upstream".to_string()))
            .await
            .expect_err("same tip with changed publication identity must be rejected");
        assert!(
            format!("{error:#}").contains("publication identity changed at acknowledged tip"),
            "unexpected {mutation} error: {error:#}"
        );
        let ship = ctx.open_pond().await.expect("reopen consumer");
        let preserved =
            steward::read_pull_ack(ship.control_table(), &url, original.pond_id, "main")
                .await
                .expect("read preserved acknowledgement")
                .expect("preserved acknowledgement")
                .state(&url, original.pond_id, "main")
                .expect("decode preserved acknowledgement");
        assert!(steward::same_publication_identity(&preserved, &original));
    }
}

#[tokio::test]
async fn matching_tip_does_not_short_circuit_a_mismatched_graft_pin() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_upstream(&tmp, "pin-identity").await;
    let pond = tmp.path().join("consumer-pin-identity");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&url, false, false))
        .await
        .expect("attach pull remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("initial pull");

    let pin_path = steward::GraftPin::pin_path("upstream");
    let mut ship = ctx.open_pond().await.expect("open consumer");
    let pond = ship.as_pond_mut().expect("pond steward");
    let tx = pond
        .begin_read(&PondUserMetadata::new(vec![
            "test".to_string(),
            "read-pin".to_string(),
        ]))
        .await
        .expect("begin pin read");
    let pin_bytes = tx
        .root()
        .await
        .expect("root")
        .read_file_path_to_vec(&pin_path)
        .await
        .expect("read pin");
    let _ = tx.commit().await.expect("close pin read");
    let mut pin = steward::GraftPin::from_yaml_bytes(&pin_bytes).expect("parse pin");
    pin.mount_path = "/wrong/path".to_string();
    let wrong_yaml = pin.to_yaml().expect("serialize wrong pin");
    pond.write_transaction(
        &PondUserMetadata::new(vec!["test".to_string(), "wrong-pin".to_string()]),
        async |fs| {
            let root = fs.root().await?;
            root.open_dir_path(steward::SYS_GRAFTS_DIR)
                .await?
                .remove_entry("upstream")
                .await?;
            let mut writer = root
                .async_writer_path_with_type(&pin_path, EntryType::FilePhysicalVersion)
                .await?;
            writer.write_all(wrong_yaml.as_bytes()).await?;
            writer.shutdown().await?;
            Ok(())
        },
    )
    .await
    .expect("write mismatched pin");
    let version_before = pond.data_persistence().table().version();
    drop(ship);

    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("repair mismatched pin");
    let mut ship = ctx.open_pond().await.expect("reopen consumer");
    let pond = ship.as_pond_mut().expect("pond steward");
    assert_eq!(
        pond.data_persistence().table().version(),
        version_before.map(|version| version + 1),
        "pin identity mismatch must bypass the matching-tip shortcut"
    );
    let tx = pond
        .begin_read(&PondUserMetadata::new(vec![
            "test".to_string(),
            "verify-pin".to_string(),
        ]))
        .await
        .expect("begin pin verification");
    let pin_bytes = tx
        .root()
        .await
        .expect("root")
        .read_file_path_to_vec(&pin_path)
        .await
        .expect("read repaired pin");
    let _ = tx.commit().await.expect("close pin verification");
    let pin = steward::GraftPin::from_yaml_bytes(&pin_bytes).expect("parse repaired pin");
    assert_eq!(pin.mount_path, "/sources/upstream");
}

#[tokio::test]
async fn rebuild_graft_command_runs_end_to_end() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_upstream(&tmp, "rebuild-graft-command").await;
    let pond = tmp.path().join("consumer-rebuild-graft");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&url, false, false))
        .await
        .expect("attach pull remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("initial pull");

    let ship = ctx.open_pond().await.expect("open consumer");
    let version_before = ship
        .as_pond()
        .expect("pond steward")
        .data_persistence()
        .table()
        .version();
    let source_pond_id = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
        .await
        .expect("open remote")
        .pond_id();
    let watermark_before =
        steward::read_pull_ack(ship.control_table(), &url, source_pond_id, "main")
            .await
            .expect("read acknowledgement");
    drop(ship);

    let producer = tmp.path().join("producer-rebuild-graft-command");
    let producer_ctx = ctx_for(&producer, vec!["pond", "push"]);
    write_small_file(&producer_ctx, "/advanced.txt", b"new upstream generation")
        .await
        .expect("advance producer");
    push_command(&producer_ctx, Some("origin".to_string()))
        .await
        .expect("publish advanced upstream");
    let advanced_state = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
        .await
        .expect("open advanced remote")
        .current_publication("main")
        .await
        .expect("read advanced publication")
        .expect("advanced publication exists");

    pull_command_with_rebuild(&ctx, Some("upstream".to_string()), true)
        .await
        .expect("explicit graft rebuild");
    let ship = ctx.open_pond().await.expect("reopen consumer");
    assert_eq!(
        ship.as_pond()
            .expect("pond steward")
            .data_persistence()
            .table()
            .version(),
        version_before.map(|version| version + 1),
        "scoped replacement must land as one data commit"
    );
    let watermark_after =
        steward::read_pull_ack(ship.control_table(), &url, source_pond_id, "main")
            .await
            .expect("read acknowledgement")
            .expect("advanced acknowledgement");
    assert_ne!(Some(watermark_after.clone()), watermark_before);
    assert_eq!(
        watermark_after.snapshot_tip,
        advanced_state.snapshot_tip.to_hex()
    );

    let err = pull_command_with_rebuild(&ctx, None, true)
        .await
        .expect_err("rebuild requires one named graft");
    assert!(format!("{err:#}").contains("requires one remote name"));

    let mirror_url = sync_store::testing::in_memory_remote_url("rebuild-graft-mirror");
    apply_yaml(
        &ctx,
        tmp.path(),
        &format!(
            "version: v1\nkind: backup\nmetadata:\n  path: /sys/remotes/mirror\nspec:\n  url: {mirror_url}\n"
        ),
    )
    .await
    .expect("attach local mirror backup");
    push_command(&ctx, Some("mirror".to_string()))
        .await
        .expect("publish local mirror");
    let err = pull_command_with_rebuild(&ctx, Some("mirror".to_string()), true)
        .await
        .expect_err("rebuild-graft must reject a root mirror");
    assert!(format!("{err:#}").contains("only replaces a non-root graft"));
}

#[tokio::test]
async fn out_of_order_remote_tip_cannot_roll_back_a_graft() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let (producer, url, _second) = publish_equivalent_remotes(&tmp, "tip-regression").await;
    let remote = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
        .await
        .expect("open remote");
    let old_state = remote
        .current_publication("main")
        .await
        .expect("read old publication")
        .expect("old publication");
    let old_tip = old_state.snapshot_tip;

    let pond = tmp.path().join("consumer-tip-regression");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&url, false, false))
        .await
        .expect("attach pull remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("pull old tip");

    write_small_file(&producer, "/later.txt", b"newer")
        .await
        .expect("advance producer");
    push_command(&producer, None)
        .await
        .expect("publish newer tip");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("pull newer tip");

    let ship = ctx.open_pond().await.expect("open advanced consumer");
    let new_ack = steward::read_pull_ack(ship.control_table(), &url, old_state.pond_id, "main")
        .await
        .expect("read newer acknowledgement")
        .expect("newer acknowledgement");
    assert_ne!(new_ack.snapshot_tip, old_tip.to_hex());
    let version = ship
        .as_pond()
        .expect("pond steward")
        .data_persistence()
        .table()
        .version();
    drop(ship);

    let mut remote = sync_store::ContentRemote::open_at_url(&url, HashMap::new())
        .await
        .expect("reopen current remote");
    let current = remote
        .current_publication("main")
        .await
        .expect("current publication")
        .expect("current state");
    let old_commit_bytes = remote
        .get_immutable_object(old_tip)
        .await
        .expect("read old commit")
        .expect("old commit retained");
    let old_commit =
        sync_store::content::Commit::decode(&old_commit_bytes).expect("decode old commit");
    let record = sync_store::content::PublicationRecord::new(
        current.pond_id,
        "main",
        old_tip,
        old_commit.manifest_root,
        Some(current.publication_record),
        vec![],
        vec![],
        vec![],
    )
    .expect("stale publication record");
    let _ = remote
        .put_publication_record(&record)
        .await
        .expect("publish stale record");
    let stale = sync_store::PublicationState::new(
        current.pond_id,
        "main",
        old_tip,
        old_commit.manifest_root,
        record.hash(),
        current.generation + 1,
        current.updated_at + 1,
    )
    .expect("stale state");
    let _ = remote
        .compare_and_swap_publication(
            sync_store::PublicationExpectation::Existing {
                generation: current.generation,
                publication_record: current.publication_record,
            },
            stale,
        )
        .await
        .expect("publish stale ref view");
    let err = pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect_err("older remote tip must be rejected");
    assert!(format!("{err:#}").contains("does not descend"));

    let ship = ctx.open_pond().await.expect("reopen consumer");
    assert_eq!(
        ship.as_pond()
            .expect("pond steward")
            .data_persistence()
            .table()
            .version(),
        version
    );
    let preserved = steward::read_pull_ack(ship.control_table(), &url, old_state.pond_id, "main")
        .await
        .expect("read preserved acknowledgement")
        .expect("preserved acknowledgement");
    assert_eq!(preserved.snapshot_tip, new_ack.snapshot_tip);
}

#[tokio::test]
async fn overwrite_can_migrate_a_verified_pull_watermark_between_equivalent_remotes() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let (_producer, first, second) = publish_equivalent_remotes(&tmp, "migration-ok").await;
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");

    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&first, false, false))
        .await
        .expect("attach first remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("pull first remote");

    let first_pond_id = sync_store::ContentRemote::open_at_url(&first, HashMap::new())
        .await
        .expect("open first remote")
        .pond_id();
    let old_ship = ctx.open_pond().await.expect("open");
    let old_ack = steward::read_pull_ack(old_ship.control_table(), &first, first_pond_id, "main")
        .await
        .expect("read old acknowledgement")
        .expect("old acknowledgement");
    drop(old_ship);

    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&second, true, true))
        .await
        .expect("migrate equivalent remote watermark");

    let mut ship = ctx.open_pond().await.expect("open migrated pond");
    assert_eq!(
        load_remote_attachment(&mut ship, "upstream")
            .await
            .expect("load migrated attachment")
            .url,
        second
    );
    let migrated = steward::read_pull_ack(ship.control_table(), &second, first_pond_id, "main")
        .await
        .expect("read migrated acknowledgement")
        .expect("migrated acknowledgement");
    assert_eq!(migrated.snapshot_tip, old_ack.snapshot_tip);
    assert_eq!(migrated.manifest_root, old_ack.manifest_root);
    assert!(
        steward::read_pull_ack(ship.control_table(), &first, first_pond_id, "main")
            .await
            .expect("read retained old acknowledgement")
            .is_some()
    );
    drop(ship);

    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&second, true, true))
        .await
        .expect("reapplying a completed migration must be safe");
}

#[tokio::test]
async fn watermark_migration_refuses_an_advanced_destination_without_replacing_the_remote() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let (producer, first, second) = publish_equivalent_remotes(&tmp, "migration-advanced").await;
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&first, false, false))
        .await
        .expect("attach first remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("pull first remote");

    write_small_file(&producer, "/later.txt", b"new producer commit")
        .await
        .expect("advance producer");
    push_command(&producer, None)
        .await
        .expect("publish advanced tip");

    let err = apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&second, true, true))
        .await
        .expect_err("advanced destination must not inherit an older watermark");
    assert!(
        format!("{err:#}").contains("does not exactly match pinned tip"),
        "unexpected migration error: {err:#}"
    );

    let mut ship = ctx.open_pond().await.expect("open unchanged pond");
    assert_eq!(
        load_remote_attachment(&mut ship, "upstream")
            .await
            .expect("load original attachment")
            .url,
        first
    );
    let pond_id = sync_store::ContentRemote::open_at_url(&second, HashMap::new())
        .await
        .expect("open replacement")
        .pond_id();
    assert!(
        steward::read_pull_ack(ship.control_table(), &second, pond_id, "main")
            .await
            .expect("read replacement acknowledgement")
            .is_none()
    );
}

#[tokio::test]
async fn watermark_migration_refuses_a_different_producer_identity() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let (_producer, first, _equivalent) =
        publish_equivalent_remotes(&tmp, "migration-identity-a").await;
    let different = publish_upstream(&tmp, "migration-identity-b").await;
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&first, false, false))
        .await
        .expect("attach first remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("pull first producer");

    let err = apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&different, true, true))
        .await
        .expect_err("a different producer must not inherit the watermark");
    assert!(
        format!("{err:#}").contains("replacement remote has pond_id"),
        "unexpected identity error: {err:#}"
    );
    let mut ship = ctx.open_pond().await.expect("open unchanged pond");
    assert_eq!(
        load_remote_attachment(&mut ship, "upstream")
            .await
            .expect("load original attachment")
            .url,
        first
    );
}

#[tokio::test]
async fn watermark_migration_refuses_when_the_graft_pin_is_missing() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let (_producer, first, second) = publish_equivalent_remotes(&tmp, "migration-no-pin").await;
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&first, false, false))
        .await
        .expect("attach first remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("pull first remote");

    let mut ship = ctx.open_pond().await.expect("open consumer");
    ship.write_transaction(
        &PondUserMetadata::new(vec!["test".to_string(), "remove-graft-pin".to_string()]),
        async |fs| {
            let root = fs.root().await?;
            root.open_dir_path(steward::SYS_GRAFTS_DIR)
                .await?
                .remove_entry("upstream")
                .await?;
            Ok(())
        },
    )
    .await
    .expect("remove graft pin");
    drop(ship);

    let err = apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&second, true, true))
        .await
        .expect_err("missing graft pin must prevent migration");
    assert!(
        format!("{err:#}").contains("graft pin `/sys/grafts/upstream` does not exist"),
        "unexpected missing-pin error: {err:#}"
    );
    let mut ship = ctx.open_pond().await.expect("open unchanged pond");
    assert_eq!(
        load_remote_attachment(&mut ship, "upstream")
            .await
            .expect("load original attachment")
            .url,
        first
    );
}

#[tokio::test]
async fn watermark_migration_refuses_a_watermark_that_disagrees_with_the_graft_pin() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let (_producer, first, second) =
        publish_equivalent_remotes(&tmp, "migration-bad-watermark").await;
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&first, false, false))
        .await
        .expect("attach first remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("pull first remote");

    let mut ship = ctx.open_pond().await.expect("open consumer");
    let pond_id = sync_store::ContentRemote::open_at_url(&first, HashMap::new())
        .await
        .expect("open first remote")
        .pond_id();
    let acknowledgement = steward::read_pull_ack(ship.control_table(), &first, pond_id, "main")
        .await
        .expect("read acknowledgement")
        .expect("acknowledgement");
    let mut state = acknowledgement
        .state(&first, pond_id, "main")
        .expect("decode acknowledgement");
    state.snapshot_tip =
        sync_store::content::ObjectHash::from_hex(&"0".repeat(64)).expect("zero hash");
    steward::clear_acknowledgements(ship.control_table_mut(), &first, pond_id, "main")
        .await
        .expect("explicitly clear acknowledgement before corruption fixture");
    steward::write_pull_ack(ship.control_table_mut(), &first, &state)
        .await
        .expect("corrupt old acknowledgement");
    drop(ship);

    let err = apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&second, true, true))
        .await
        .expect_err("watermark and graft pin disagreement must prevent migration");
    assert!(
        format!("{err:#}").contains("graft pin tip")
            && format!("{err:#}").contains("differs from existing URL watermark"),
        "unexpected mismatched-watermark error: {err:#}"
    );
}

#[tokio::test]
async fn watermark_migration_refuses_a_destination_missing_the_pinned_commit() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let (_producer, first, second) =
        publish_equivalent_remotes(&tmp, "migration-missing-commit").await;
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&first, false, false))
        .await
        .expect("attach first remote");
    pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect("pull first remote");

    let remote = sync_store::ContentRemote::open_at_url(&second, HashMap::new())
        .await
        .expect("open equivalent remote");
    let tip = remote
        .get_tip("main")
        .await
        .expect("read remote tip")
        .expect("remote tip");
    let raw = sync_store::raw_object_store_at_url(&second, HashMap::new())
        .await
        .expect("open raw store");
    raw.delete(&object_store::path::Path::from(format!(
        "_content/v2/objects/blake3={tip}"
    )))
    .await
    .expect("remove pinned commit while retaining the ref");

    let err = apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&second, true, true))
        .await
        .expect_err("missing pinned commit must prevent migration");
    assert!(
        format!("{err:#}").contains("does not contain pinned commit"),
        "unexpected missing-commit error: {err:#}"
    );
    let mut ship = ctx.open_pond().await.expect("open unchanged pond");
    assert_eq!(
        load_remote_attachment(&mut ship, "upstream")
            .await
            .expect("load original attachment")
            .url,
        first
    );
}

#[tokio::test]
async fn ordinary_overwrite_without_a_prior_pull_does_not_require_migration_state() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let (_producer, first, second) = publish_equivalent_remotes(&tmp, "ordinary-overwrite").await;
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");
    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&first, false, false))
        .await
        .expect("attach first remote");

    apply_yaml(&ctx, tmp.path(), &pull_remote_yaml(&second, true, false))
        .await
        .expect("ordinary overwrite remains unchanged");
    let mut ship = ctx.open_pond().await.expect("open overwritten pond");
    assert_eq!(
        load_remote_attachment(&mut ship, "upstream")
            .await
            .expect("load replacement attachment")
            .url,
        second
    );
    let pond_id = sync_store::ContentRemote::open_at_url(&second, HashMap::new())
        .await
        .expect("open replacement")
        .pond_id();
    assert!(
        steward::read_pull_ack(ship.control_table(), &second, pond_id, "main")
            .await
            .expect("read absent acknowledgement")
            .is_none()
    );
}

#[tokio::test]
async fn watermark_migration_requires_overwrite() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        &pull_remote_yaml("file:///unused", false, true),
    )
    .await
    .expect_err("migration without overwrite must fail during parsing");
    assert!(
        format!("{err:#}").contains("'migrate_watermark: true' requires 'overwrite: true'"),
        "unexpected apply guard error: {err:#}"
    );
}

/// The other half of the claim: an attached pull remote is not merely allowed
/// to name limiters, it is actually stopped by them.  A budget of one remote
/// operation per hour cannot cover a graph fetch, so the pull must be refused
/// -- the same proof `an_applied_backup_is_actually_governed` makes for egress.
#[tokio::test]
async fn an_applied_pull_remote_is_actually_governed() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_upstream(&tmp, "pull-refused").await;

    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");

    apply_yaml(&ctx, tmp.path(), &governed_pull_yaml(&url, 100, 1))
        .await
        .expect("apply");

    let err = pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect_err("pull must be refused by the ops budget");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("rate limit") || msg.contains("retry in"),
        "expected a rate-limit refusal, got: {msg}"
    );
}

#[tokio::test]
async fn a_pull_refuses_a_blob_larger_than_the_remaining_byte_burst() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let url = publish_large_upstream(&tmp, "pull-byte-refused").await;
    let key = sync_store::RemoteKey::new(&url);
    let observed_before = sync_store::observed_under(&key).1;

    let pond = tmp.path().join("consumer");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "consumer-host").await.expect("init");

    // The daily allowance is generous, but governed_pull_yaml's 1 MiB burst
    // cannot admit the upstream's 2 MiB blob in one response.
    apply_yaml(&ctx, tmp.path(), &governed_pull_yaml(&url, 100, 100_000))
        .await
        .expect("apply");

    let err = pull_command(&ctx, Some("upstream".to_string()))
        .await
        .expect_err("pull must be refused by the byte burst");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("rate limit") || msg.contains("retry in"),
        "expected a typed rate-limit refusal, got: {msg}"
    );
    assert!(
        msg.contains("/sys/limits/pull-bytes"),
        "the oversized body must be refused by the byte limiter, not an unrelated budget: {msg}"
    );

    let observed_after = sync_store::observed_under(&key).1;
    assert!(
        observed_after.saturating_sub(observed_before) < 2 * 1024 * 1024,
        "the oversized blob body must not be consumed before refusal"
    );
}

/// Phase A3, end to end: an Azure profile survives `pond apply` and reads back
/// as an Azure profile.
///
/// The round trip is the point.  Dispatch keys off the factory recorded on the
/// node (Decision A9), so this is what proves the name is actually stored and
/// returned -- a unit test can only assert that a name it supplied is honoured.
#[tokio::test]
async fn an_azure_profile_applies_and_reads_back_as_azure() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: mknod\nmetadata:\n  path: /sys/storage/azure\nspec:\n  factory: storage-azure\n  config:\n    account_name: casparwater\n    account_key: ${env:PATH}\n",
    )
    .await
    .expect("apply azure profile");

    let mut ship = ctx.open_pond().await.expect("open");
    let pond = ship.as_pond_mut().expect("pond steward");
    let profile = steward::ResolvedStorage::open(pond, "/sys/storage/azure")
        .await
        .expect("read profile back");

    assert_eq!(profile.kind(), "storage-azure");
    assert!(profile.serves_scheme("az://container/prefix"));
    assert!(
        !profile.serves_scheme("s3://bucket"),
        "an azure profile must not claim an s3 URL"
    );

    // The reference survived as text and resolves here, not at apply time
    // (Decision A6).
    let opts = profile.to_storage_options().expect("resolve");
    let path = std::env::var("PATH").expect("PATH is set");
    assert_eq!(
        opts.get("account_key").map(String::as_str),
        Some(path.as_str())
    );
    assert_eq!(
        opts.get("account_name").map(String::as_str),
        Some("casparwater")
    );
}

/// An Azure profile with two credential shapes is refused at `pond apply`,
/// not stored and left to fail on first push (Decision A4).
#[tokio::test]
async fn an_ambiguous_azure_profile_is_refused_at_apply() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: mknod\nmetadata:\n  path: /sys/storage/azure\nspec:\n  factory: storage-azure\n  config:\n    account_name: casparwater\n    account_key: ${env:PATH}\n    sas_token: ${env:PATH}\n",
    )
    .await
    .expect_err("two credentials must be refused");
    assert!(format!("{err:#}").contains("exactly one"), "{err:#}");
}

/// An Azure profile with no credential is refused at apply too: authenticating
/// with nothing is an outage deferred to first push.
#[tokio::test]
async fn an_azure_profile_without_a_credential_is_refused_at_apply() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: mknod\nmetadata:\n  path: /sys/storage/azure\nspec:\n  factory: storage-azure\n  config:\n    account_name: casparwater\n",
    )
    .await
    .expect_err("no credential must be refused");
    assert!(format!("{err:#}").contains("exactly one"), "{err:#}");
}

/// A literal Azure credential must be refused at apply, exactly as a literal
/// S3 secret is: the node replicates to every backup.
#[tokio::test]
async fn a_literal_azure_credential_is_refused_at_apply() {
    init_log();
    let tmp = TempDir::new().expect("tmp");
    let pond = tmp.path().join("pond");
    let ctx = ctx_for(&pond, vec!["pond", "init"]);
    init_command(&ctx, "test-host").await.expect("init");

    let err = apply_yaml(
        &ctx,
        tmp.path(),
        "version: v1\nkind: mknod\nmetadata:\n  path: /sys/storage/azure\nspec:\n  factory: storage-azure\n  config:\n    account_name: casparwater\n    account_key: hunter2\n",
    )
    .await
    .expect_err("a literal secret must be refused");
    assert!(format!("{err:#}").contains("account_key"), "{err:#}");
}
