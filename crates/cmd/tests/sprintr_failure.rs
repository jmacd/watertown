// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use sprintr_prototype::{Logger, buffer::HeapBuffer, span};
use std::{fs, io, process::Command};

#[test]
fn root_completion_distinguishes_usage_from_command_errors_and_successful_exits() {
    use sprintr_prototype::{Argument, Message};

    let root = tempfile::tempdir().unwrap();
    for (name, args, code) in [
        ("help", &["--help"][..], 0),
        ("version", &["--version"], 0),
        ("usage", &["not-a-command"], 2),
        ("failure", &["list", "/"], 1),
    ] {
        let dest = root.path().join(name);
        let mut command = Command::new(env!("CARGO_BIN_EXE_pond"));
        _ = command
            .env_remove("POND_SPRINTR_DIR")
            .env_remove("POND_SPRINTR_ROOT")
            .env_remove("POND_SPRINTR_LOG")
            .env("POND", root.path().join("absent"))
            .env("POND_SPRINTR_WRITER", "legible")
            .env("POND_SPRINTR_STACK_DEPTH", "0")
            .args(args);
        let baseline = command.output().unwrap();
        let recorded = command.env("POND_SPRINTR_DIR", &dest).output().unwrap();
        assert_eq!(recorded.status.code(), Some(code));
        assert_eq!(recorded.status, baseline.status);
        assert_eq!(recorded.stdout, baseline.stdout);
        if code == 2 {
            assert_eq!(recorded.stderr, baseline.stderr);
        }
        let events: Vec<Message> = serde_json::Deserializer::from_reader(
            fs::File::open(dest.join("sprintr.jsonl")).unwrap(),
        )
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
        let end = events.last().unwrap();
        let status = if code == 0 { "ok" } else { "err" };
        assert_eq!(end.args, [Argument::String(status.into())]);
        let target = end.context.get("span.outcome.error");
        assert_eq!(target.is_some(), code != 0);
        if let Some(target) = target {
            let key = target.entity.split_once("#/defs/").unwrap().1;
            let cause = events.iter().find(|e| e.defs.contains_key(key)).unwrap();
            assert_eq!(
                cause.args == [Argument::String("InvalidSubcommand".into())],
                code == 2
            );
        }
    }
}

#[test]
fn refused_erase_reports_the_missing_confirmation_without_recording_credentials() {
    use sprintr_prototype::{Argument, Message};

    let root = tempfile::tempdir().unwrap();
    let dest = root.path().join("capture");
    let mut command = Command::new(env!("CARGO_BIN_EXE_pond"));
    _ = command
        .env_remove("POND_SPRINTR_ROOT")
        .env_remove("POND_SPRINTR_LOG")
        .env_remove("POND_SPRINTR_DIR")
        .env("POND_SPRINTR_WRITER", "legible")
        .env("POND_SPRINTR_STACK_DEPTH", "0")
        .args([
            "emergency",
            "erase-bucket",
            "s3://example",
            "--endpoint",
            "http://localhost",
            "--region",
            "local",
            "--access-key",
            "placeholder",
            "--secret-key",
            "private-value",
        ]);
    let original = command.output().unwrap();
    let recorded = command.env("POND_SPRINTR_DIR", &dest).output().unwrap();
    assert_eq!(recorded.status.code(), Some(1));
    assert_eq!(recorded.status, original.status);
    assert!(
        String::from_utf8(recorded.stderr)
            .unwrap()
            .contains("--dangerous")
    );
    let log = fs::read_to_string(dest.join("sprintr.jsonl")).unwrap();
    assert!(!log.contains("private-value"));
    let events: Vec<_> = serde_json::Deserializer::from_str(&log)
        .into_iter::<Message>()
        .collect::<Result<_, _>>()
        .unwrap();
    let target = &events.last().unwrap().context["span.outcome.error"];
    let key = target.entity.split_once("#/defs/").unwrap().1;
    let failure = events.iter().find(|e| e.defs.contains_key(key)).unwrap();
    assert_eq!(
        failure.args,
        ["erase_bucket", "confirmation_required"].map(|s| Argument::String(s.into()))
    );
}

/// A missing host input rejects the request before launching a process,
/// even on hosts without bubblewrap.
#[test]
fn exec_rejection_reaches_the_run_outcome_through_the_registry() {
    use sprintr_prototype::{Argument, Definition, Message};

    let root = tempfile::tempdir().unwrap();
    let dest = root.path().join("capture");
    fs::write(
        root.path().join("exec.yaml"),
        "program: /bin/cat\ninputs: []\nhost_inputs:\n  - source: /missing\n    target: /inbox\n",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pond"))
        .env("POND_SPRINTR_DIR", &dest)
        .env("POND_SPRINTR_WRITER", "legible")
        .env("POND_SPRINTR_STACK_DEPTH", "0")
        .env_remove("POND_SPRINTR_LOG")
        .args(["run", "-d"])
        .arg(root.path())
        .arg("host+exec:///exec.yaml")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!dest.join("INCOMPLETE").exists());
    let events: Vec<Message> =
        serde_json::Deserializer::from_reader(fs::File::open(dest.join("sprintr.jsonl")).unwrap())
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
    let report = events
        .iter()
        .find_map(|e| e.context.get("watertown.run.outcome.error"))
        .unwrap();
    assert_eq!(
        events.last().unwrap().context["span.outcome.error"].entity,
        report.entity
    );
    let definition = |target: &str| {
        let key = target.split_once("#/defs/").unwrap().1;
        events
            .iter()
            .find_map(|e| match e.defs.get(key) {
                Some(Definition::Entity(fields)) => Some((&e.args, fields)),
                _ => None,
            })
            .unwrap()
    };
    let (wrapper, fields) = definition(&report.entity);
    assert_eq!(wrapper.as_slice(), [Argument::String("exec".into())]);
    let (rejection, _) = definition(fields["exception.cause"]["$ref"].as_str().unwrap());
    assert_eq!(rejection[0], Argument::String("/missing".into()));
}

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
            .env_remove("POND_SPRINTR_ROOT")
            .env_remove("POND_SPRINTR_LOG")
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

/// A suite can launch several commands at once, including intentional failures
/// and calls handled by Clap before dispatch.
#[cfg(unix)]
#[test]
fn grouped_recordings_keep_individual_results() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Stdio;

    let root = tempfile::tempdir().unwrap();
    let captures = root.path().join("captures");
    fs::create_dir(&captures).unwrap();
    fs::set_permissions(&captures, fs::Permissions::from_mode(0o700)).unwrap();
    let launch = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pond"))
            .env_remove("POND_SPRINTR_DIR")
            .env("POND_SPRINTR_ROOT", &captures)
            .env("POND", root.path().join("absent"))
            .env("RUST_LOG", "warn")
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let help = launch(&["copy", "--help"]);
    let invalid = launch(&["not-a-command"]);
    let failed = launch(&["list", "/"]);
    let output = help.wait_with_output().unwrap();
    assert!(output.status.success() && !output.stdout.is_empty());
    assert_eq!(invalid.wait_with_output().unwrap().status.code(), Some(2));
    assert_eq!(failed.wait_with_output().unwrap().status.code(), Some(1));

    let mut outcomes = Vec::new();
    for entry in fs::read_dir(&captures).unwrap() {
        let dir = entry.unwrap().path();
        let manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(manifest["complete"], true);
        assert!(manifest["events"].as_u64().unwrap() > 0);
        assert!(dir.join("capture/logs").is_dir());
        outcomes.push((
            manifest["argv"][1].as_str().unwrap().to_owned(),
            manifest["command_outcome"].as_str().unwrap().to_owned(),
        ));
    }
    outcomes.sort();
    assert_eq!(
        outcomes,
        [
            ("copy".into(), "success".into()),
            ("list".into(), "error".into()),
            ("not-a-command".into(), "error".into()),
        ]
    );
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
