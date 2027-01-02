// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::{PondUserMetadata, Ship};
use anyhow::Result;
use std::collections::BTreeMap;
use tinyfs::async_helpers::convenience::create_file_path;
use utilities::sprintr::{Argument, GlobalRecordRef, Logger, Message, Renderer, span};

struct Row {
    address: Argument,
    span_start: Option<Argument>,
    fields: BTreeMap<String, Argument>,
}

fn reference(record: utilities::sprintr::RecordAddress) -> Argument {
    Argument::Reference {
        target: GlobalRecordRef {
            guid: utilities::recording::execution_guid(),
            record,
        }
        .to_string(),
    }
}

fn record(work: impl Future<Output = Result<()>>) -> Result<Vec<Row>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut logger = Logger::new(Vec::new());
    logger.start()?;
    logger.with_default(|| span!("pond").in_scope(|| rt.block_on(work)))?;
    let mut reader = Renderer::default();
    let mut rows = Vec::new();
    for event in serde_json::Deserializer::from_slice(&logger.into_inner()).into_iter::<Message>() {
        let event = event?;
        _ = reader.render(&event)?;
        let statement = reader
            .statement(event.attrs["log.statement"])
            .expect("accepted statement");
        let fields: BTreeMap<_, _> = statement
            .refs
            .iter()
            .flatten()
            .map(|(name, binding)| (name.clone(), event.args[binding.argument].clone()))
            .collect();
        if fields.keys().any(|k| {
            k.starts_with("watertown.transaction")
                || k == "watertown.run.factory"
                || k == "watertown.ingest.decision"
        }) {
            assert!(!event.context.contains_key("watertown.transaction"));
            rows.push(Row {
                address: reference(event.address()?.expect("addressed transaction event")),
                span_start: event
                    .span_links()?
                    .map(|links| reference(links.current.address)),
                fields,
            });
        }
    }
    Ok(rows)
}

fn text(value: &str) -> Argument {
    Argument::String(value.to_owned())
}

#[test]
fn sibling_factory_spans_distinguish_attempts_with_the_same_sequence() -> Result<()> {
    let rows = record(async {
        let dir = tempfile::tempdir()?;
        let mut ship = Ship::create_pond(&dir.path().join("pond"), "test").await?;
        let tx = ship
            .begin_write(&PondUserMetadata::new(vec!["test".into()]))
            .await?;
        let root = tx.root().await?;
        _ = root.create_dir_all("/system/run").await?;
        for name in ["first", "second"] {
            let input = dir.path().join(name);
            _ = root
                .create_dynamic_path(
                    format!("/system/run/{name}"),
                    tinyfs::EntryType::FileDynamic,
                    "logfile-ingest",
                    format!(
                        "archived_pattern: '{}.*'\nactive_pattern: '{}'\npond_path: /{name}\n",
                        input.display(),
                        input.display()
                    )
                    .into_bytes(),
                )
                .await?;
        }
        _ = tx.commit().await?;
        Ok(())
    })?;
    let children: Vec<_> = rows
        .iter()
        .filter(|r| r.fields.contains_key("watertown.transaction.parent"))
        .collect();
    assert_eq!(children.len(), 2);
    assert_eq!(
        children[0].fields["watertown.transaction.sequence"],
        children[1].fields["watertown.transaction.sequence"]
    );
    let decisions: Vec<_> = rows
        .iter()
        .filter(|r| r.fields.contains_key("watertown.ingest.decision"))
        .collect();
    assert_eq!(decisions.len(), 2);
    for (index, name) in ["first", "second"].into_iter().enumerate() {
        let destination = text(&format!("/{name}"));
        let decision = decisions
            .iter()
            .find(|r| r.fields.get("watertown.ingest.destination") == Some(&destination))
            .expect("decision for this input");
        assert!(!decision.fields.contains_key("watertown.transaction"));
        let invocation = rows
            .iter()
            .find(|r| Some(&r.address) == decision.span_start.as_ref())
            .expect("decision belongs to a recorded invocation");
        assert_eq!(
            invocation.fields["watertown.run.factory"],
            text("logfile-ingest")
        );
        assert_eq!(
            invocation.fields["watertown.file.path"],
            text(&format!("/system/run/{name}"))
        );
        let ordinal = Argument::Unsigned(index as u64 + 1);
        let child = children
            .iter()
            .find(|r| r.fields["watertown.post_commit.execution_sequence"] == ordinal)
            .expect("child attempt for this queue entry");
        assert_eq!(invocation.fields["watertown.transaction"], child.address);
        assert_eq!(
            invocation.fields["watertown.post_commit.execution_sequence"],
            ordinal
        );
    }
    Ok(())
}

#[test]
fn reused_sequence_keeps_distinct_attempts_and_only_noop_retries_publication() -> Result<()> {
    let rows = record(async {
        let dir = tempfile::tempdir()?;
        let mut ship = Ship::create_pond(&dir.path().join("pond"), "test").await?;
        let meta = || PondUserMetadata::new(vec!["test".into()]);
        drop(ship.begin_write(&meta()).await?);
        let _ = ship.begin_write(&meta()).await?.abort("cancel").await;
        assert_eq!(ship.begin_write(&meta()).await?.commit().await?, None);
        assert_eq!(ship.begin_read(&meta()).await?.commit().await?, None);
        Ok(())
    })?;
    let starts: Vec<_> = rows
        .iter()
        .filter(|r| r.fields.contains_key("watertown.transaction.id"))
        .collect();
    assert_eq!(starts.len(), 4);
    assert_eq!(
        starts[0].fields["watertown.transaction.sequence"],
        starts[2].fields["watertown.transaction.sequence"]
    );
    for (start, expected) in starts
        .iter()
        .zip(["dropped", "aborted", "unchanged", "read"])
    {
        let outcomes: Vec<_> = rows
            .iter()
            .filter(|r| r.fields.get("watertown.transaction") == Some(&start.address))
            .filter_map(|r| r.fields.get("watertown.transaction.outcome"))
            .collect();
        assert_eq!(outcomes, [&text(expected)]);
    }
    let dispatches: Vec<_> = rows
        .iter()
        .filter(|r| r.fields.contains_key("watertown.post_commit.policy"))
        .collect();
    assert_eq!(dispatches.len(), 1);
    let retry = &dispatches[0].fields;
    assert_eq!(retry["watertown.transaction"], starts[2].address);
    assert_eq!(retry["watertown.post_commit.policy"], text("retry"));
    assert_eq!(retry["watertown.post_commit.factories"], text("skipped"));
    assert_eq!(retry["watertown.post_commit.remotes"], text("ok"));
    let noop = rows
        .iter()
        .find(|r| {
            r.fields
                .contains_key("watertown.transaction.reserved_nodes")
        })
        .expect("no-op preparation");
    assert_eq!(noop.fields["watertown.transaction"], starts[2].address);
    assert_eq!(
        noop.fields["watertown.transaction.reserved_nodes"],
        text("skip")
    );
    assert_eq!(
        noop.fields["watertown.transaction.pending_records"],
        Argument::Unsigned(0)
    );
    Ok(())
}

#[test]
fn failed_dispatch_preserves_parent_and_child_commit_evidence() -> Result<()> {
    let rows = record(async {
        let dir = tempfile::tempdir()?;
        let mut ship = Ship::create_pond(&dir.path().join("pond"), "test").await?;
        let input = dir.path().join("input.log");
        std::fs::write(&input, b"one\n")?;
        let tx = ship
            .begin_write(&PondUserMetadata::new(vec!["test".into()]))
            .await?;
        let root = tx.root().await?;
        _ = root.create_dir_all("/system/run").await?;
        _ = root.create_dir_all("/sys/remotes").await?;
        _ = root.create_dir_all("/logs").await?;
        _ = root
            .create_dynamic_path(
                "/system/run/10-logs",
                tinyfs::EntryType::FileDynamic,
                "logfile-ingest",
                format!(
                    "archived_pattern: '{}.*'\nactive_pattern: '{}'\npond_path: /logs\n",
                    input.display(),
                    input.display()
                )
                .into_bytes(),
            )
            .await?;
        _ = create_file_path(&root, "/system/run/plain", b"not a factory").await?;
        _ = root
            .create_dynamic_path(
                "/system/run/20-reader",
                tinyfs::EntryType::FileDynamic,
                "test-executor",
                b"message: read-only\nfail: true\n".to_vec(),
            )
            .await?;
        _ = create_file_path(&root, "/sys/remotes/broken.yaml", b"[").await?;
        let error = tx.commit().await.expect_err("both dispatches must fail");
        assert!(error.to_string().contains("broken.yaml"), "{error}");
        Ok(())
    })?;
    let find = |key: &str| {
        rows.iter()
            .position(|r| r.fields.contains_key(key))
            .unwrap_or_else(|| panic!("missing {key}"))
    };
    let child = find("watertown.transaction.parent");
    let parent = &rows[child].fields["watertown.transaction.parent"];
    let factory = find("watertown.post_commit.factory");
    let dispatch = find("watertown.post_commit.policy");
    let commits: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r.fields.contains_key("watertown.transaction.delta_version"))
        .collect();
    assert_eq!(commits.len(), 2);
    assert!(
        commits[0].0 < child
            && child < commits[1].0
            && commits[1].0 < factory
            && factory < dispatch
    );
    assert_eq!(&commits[0].1.fields["watertown.transaction"], parent);
    assert_eq!(
        commits[1].1.fields["watertown.transaction"],
        rows[child].address
    );
    assert_eq!(&rows[factory].fields["watertown.transaction"], parent);
    let reader = rows
        .iter()
        .find(|r| r.fields.get("watertown.run.factory") == Some(&text("test-executor")))
        .expect("read-only factory invocation");
    assert_eq!(reader.span_start.as_ref(), Some(&reader.address));
    assert_eq!(&reader.fields["watertown.transaction"], parent);
    assert_eq!(reader.fields["watertown.post_commit.access"], text("read"));
    assert_eq!(
        reader.fields["watertown.post_commit.execution_sequence"],
        Argument::Unsigned(2)
    );
    assert_eq!(
        rows[factory].fields["watertown.post_commit.execution_sequence"],
        rows[child].fields["watertown.post_commit.execution_sequence"]
    );
    assert_eq!(
        rows[factory].fields["watertown.post_commit.factory_outcome"],
        text("ok")
    );
    let result = &rows[dispatch].fields;
    assert_eq!(&result["watertown.transaction"], parent);
    assert_eq!(result["watertown.post_commit.factories"], text("failed"));
    assert_eq!(result["watertown.post_commit.remotes"], text("failed"));
    let broken = &rows[find("watertown.post_commit.publication")].fields;
    assert_eq!(&broken["watertown.transaction"], parent);
    assert_eq!(
        broken["watertown.post_commit.publication"],
        text("config_error")
    );
    Ok(())
}
