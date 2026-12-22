// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "sprintr")]

use sprintr_prototype::{Logger, buffer::HeapBuffer, span};
use std::{fs, io, process::Command};

/// A rejected operation start must still poll the original future exactly once.
#[test]
fn missing_span_does_not_replace_the_application_result() {
    let mut logger =
        Logger::with_buffer(io::sink(), HeapBuffer::with_capacity_and_limit(2048, 65536));
    logger.start().unwrap();
    let mut calls = 0;
    let value = "x".repeat(131072);
    let result = logger.with_default(|| {
        span!("parent").in_scope(|| {
            assert!(utilities::recording::active());
            futures::executor::block_on(async {
                utilities::pond_trace_await!(
                    async {
                        calls += 1;
                        Err::<(), _>("application error")
                    },
                    "oversized operation {:s}",
                    value.as_str()
                )
            })
        })
    });
    assert_eq!(result, Err("application error"));
    assert_eq!(calls, 1);
    assert!(utilities::recording::failure().is_some());
}

/// The provider's column description exceeds the recorder's 256 KiB limit.
/// Query execution and errors must be the same as without recording.
#[test]
fn rejected_provider_keeps_the_query_and_marks_partial_output() {
    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join("data.csv"),
        format!("{}\n1\n2\n", "x".repeat(300_000)),
    )
    .unwrap();
    for (name, sql) in [
        ("good", "SELECT COUNT(*) AS n FROM source"),
        ("bad", "SELECT FROM"),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pond"));
        _ = command
            .env_remove("POND_SPRINTR_DIR")
            .env_remove("POND_SPRINTR_LOG")
            .env_remove("POND_SPRINTR_BENCH")
            .env("POND_SPRINTR_WRITER", "threaded")
            .env("POND_SPRINTR_STACK_DEPTH", "0")
            .env("RUST_LOG", "warn")
            .args(["cat", "-d"])
            .arg(root.path())
            .args(["host+csv:///data.csv", "--format=csv", "--sql", sql]);
        let baseline = command.output().unwrap();
        let dest = root.path().join(name);
        let recorded = command.env("POND_SPRINTR_DIR", &dest).output().unwrap();
        assert_eq!(baseline.status.success(), name == "good");
        assert_eq!(recorded.status, baseline.status);
        assert_eq!(recorded.stdout, baseline.stdout);
        let stderr = String::from_utf8(recorded.stderr).unwrap();
        assert!(stderr.contains("Sprintr recording incomplete"), "{stderr}");
        if name == "bad" {
            assert!(stderr.contains("Failed to execute SQL query"), "{stderr}");
        }
        let marker: serde_json::Value =
            serde_json::from_slice(&fs::read(dest.join("INCOMPLETE")).unwrap()).unwrap();
        assert_eq!(marker["complete"], false);
        assert_eq!(
            marker["command_outcome"],
            if name == "good" { "success" } else { "error" }
        );
    }
}

/// The command itself claims the destination between staging and publication.
#[test]
fn failed_publication_preserves_the_new_pond_and_the_recording() {
    let root = tempfile::tempdir().unwrap();
    let pond = root.path().join("pond");
    let output = Command::new(env!("CARGO_BIN_EXE_pond"))
        .env("POND", &pond)
        .env("POND_SPRINTR_DIR", &pond)
        .env("POND_SPRINTR_WRITER", "legible")
        .env("POND_SPRINTR_STACK_DEPTH", "0")
        .env_remove("POND_SPRINTR_LOG")
        .env_remove("POND_SPRINTR_BENCH")
        .env("RUST_LOG", "warn")
        .args(["init", "--birthplace", "recording-test"])
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    assert!(stderr.contains("cannot publish"), "{stderr}");
    assert!(pond.join("data/_delta_log").is_dir());
    assert!(!pond.join("INCOMPLETE").exists());
    let staging = fs::read_dir(root.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.join("INCOMPLETE").is_file())
        .unwrap();
    assert!(staging.join("sprintr.jsonl").is_file());
}
