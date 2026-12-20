// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use std::{fs, process::Command};

#[test]
fn maintenance_phases_distinguish_work_noops_and_refused_prune() {
    let dir = tempfile::tempdir().unwrap();
    let logs = dir.path().join("input.log");
    let recipe = dir.path().join("ingest.yaml");
    let trace = "warn,pond::maintain_phases=debug";
    let pond = |args: &[&str], filter: &str, success: bool| {
        let output = Command::new(env!("CARGO_BIN_EXE_pond"))
            .env("POND", dir.path().join("pond"))
            .env("RUST_LOG", filter)
            .args(args)
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.success(), success, "{args:?}: {stderr}");
        stderr
    };
    fs::write(
        &recipe,
        format!(
            "archived_pattern: '{}.*'\nactive_pattern: '{}'\npond_path: /logs\n",
            logs.display(),
            logs.display()
        ),
    )
    .unwrap();
    for args in [
        vec!["init", "--birthplace", "maintain-phases"],
        vec!["mkdir", "/logs"],
        vec![
            "mknod",
            "logfile-ingest",
            "/ingest",
            "--config-path",
            recipe.to_str().unwrap(),
        ],
    ] {
        let _ = pond(&args, "warn", true);
    }
    // Enough independent cold series to cross a discovery batch boundary.
    // Only the active file below has multiple versions and should be repacked.
    for n in 0..129 {
        fs::write(
            dir.path().join(format!("input.log.{n}")),
            format!("archived {n}\n"),
        )
        .unwrap();
    }
    for content in ["one\n", "one\ntwo\n"] {
        fs::write(&logs, content).unwrap();
        let _ = pond(&["run", "/ingest", "push"], "warn", true);
    }

    let args = [
        "maintain",
        "--compact",
        "--prune",
        "--allow-no-remote",
        "--collapse-versions",
        "1",
    ];
    let first = pond(&args, trace, true);
    let warm = pond(&args, trace, true);
    let phase = |text: &str, scope, name| {
        let tag = format!("Maintain phase scope={scope} phase={name} elapsed_ms=");
        let mut matches = text.lines().filter_map(|line| line.split_once(&tag));
        let (_, fields) = matches
            .next()
            .unwrap_or_else(|| panic!("missing {tag} in {text}"));
        assert!(matches.next().is_none(), "duplicate {tag}");
        let (ms, work) = fields.split_once(" outcome=").unwrap();
        assert!(ms.parse::<u128>().is_ok());
        work.to_owned()
    };
    let discovery = phase(&first, "pack", "discover");
    assert!(discovery.contains("selected=1 "));
    assert!(discovery.contains("file_no_cover=1 file_relayout=0"));
    let prefix = phase(&first, "pack", "prefix");
    assert!(prefix.contains("commits=0 segments=0"));
    assert!(prefix.contains("too_short=1 "));
    assert!(prefix.contains("incremental=false"));
    assert!(phase(&warm, "pack", "prefix").contains("too_short=0 "));
    for run in [&first, &warm] {
        let detail = run
            .lines()
            .find(|l| l.contains("Pack discovery detail"))
            .unwrap();
        assert!(detail.contains(" metadata_queries=2 "), "{detail}");
    }
    let spool = phase(&first, "pack", "spool");
    assert!(spool.contains("delta_scans=1 inline_bytes=8"));
    assert!(
        spool.contains("file_versions=2 file_delta_rows=2 file_delta_bytes=8 file_spooled_bytes=8")
    );
    assert!(first.contains("Pack spool detail batches="));
    assert!(!warm.contains("Pack spool detail"));
    let repack = phase(&first, "pack", "repack");
    assert!(repack.contains("series=1 objects_written=1 bytes_written=8"));
    assert!(repack.contains("file_external_bytes=0 file_hashed_bytes=8"));
    assert!(repack.contains("table_external_bytes=0 table_decoded_bytes=0"));
    assert!(phase(&warm, "pack", "spool").contains("delta_scans=0 inline_bytes=0 file_versions=0"));
    let settled = phase(&warm, "pack", "repack");
    assert!(settled.contains("series=0 objects_written=0 bytes_written=0"));
    assert!(settled.contains("file_hashed_bytes=0 file_objects_reused=0"));
    for (scope, name) in [
        ("control", "prune"),
        ("data", "reclaim_index"),
        ("pack", "gc"),
        ("data", "root_before"),
        ("data", "compact"),
        ("control", "compact"),
        ("data", "vacuum"),
        ("control", "vacuum"),
        ("data", "checkpoint"),
        ("control", "checkpoint"),
    ] {
        assert!(phase(&first, scope, name).starts_with("ok "));
    }
    let refused = pond(&["maintain", "--prune"], trace, false);
    assert_eq!(phase(&refused, "control", "prune").trim(), "incomplete");
    assert!(!refused.contains("Maintain phase scope=data"));
    let preview = pond(
        &["maintain", "--dry-run", "--collapse-versions", "1"],
        trace,
        true,
    );
    assert!(!preview.contains("Maintain phase scope=pack"));
    assert!(!pond(&["maintain"], "info", true).contains("Maintain phase "));
    let invalid = pond(&["maintain", "--incremental-packs"], trace, false);
    assert!(invalid.contains("--incremental-packs requires --collapse-versions"));
    assert!(!invalid.contains("Maintain phase "));
    let incremental = pond(
        &[
            "maintain",
            "--collapse-versions",
            "1",
            "--incremental-packs",
        ],
        trace,
        true,
    );
    assert!(phase(&incremental, "pack", "prefix").contains("incremental=true"));
    assert!(phase(&incremental, "pack", "spool").contains("delta_scans=0 inline_bytes=0"));
}
