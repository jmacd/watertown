// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::sandbox::SandboxError;
use sprintr_prototype::{Reason, attributes, reason};
use std::{path::PathBuf, process::ExitStatus};

attributes! {
    /// Executable selected by the factory
    program: str = "watertown.exec.program";
    /// Nonzero status returned by the program
    exit_code: u64 = "watertown.exec.exit_code";
    /// Termination without a portable exit code
    termination: str = "watertown.exec.termination";
    /// Declared host input that could not be mounted
    host_input: str = "watertown.exec.host_input";
    /// Configured execution deadline, in seconds
    timeout_seconds: u64 = "watertown.exec.timeout_seconds";
    /// Output whose pre-existing contents must survive the attempt
    output_path: str = "watertown.exec.output";
    /// Stored prefix digest for the append-only output
    expected_prefix: str = "watertown.exec.expected_prefix";
    /// Prefix digest after the program finished
    actual_prefix: str = "watertown.exec.actual_prefix";
}

pub(super) fn exit(executable: &str, status: ExitStatus) -> Reason {
    match status.code().and_then(|code| u64::try_from(code).ok()) {
        Some(code) => reason!(
            "exec: program '{}' exited with exit status: {}; pond is unchanged",
            program = executable,
            exit_code = code
        ),
        None => reason!(
            "exec: program '{}' exited with {}; pond is unchanged",
            program = executable,
            termination = status.to_string()
        ),
    }
}

pub(super) fn deleted(executable: &str, paths: &[PathBuf]) -> Reason {
    if let [path] = paths
        && let Some(path) = path.to_str()
        && !path.contains(['"', '\\'])
        && !path.contains(char::is_control)
    {
        return reason!(
            "exec: program '{}' deleted declared output path(s) [\"{}\"]; deletions are not \
             supported in v1, pond is unchanged",
            program = executable,
            output_path = path
        );
    }
    reason!(
        "exec: program '{}' deleted declared output path(s) {paths:?}; deletions are not \
         supported in v1, pond is unchanged",
        program = executable
    )
}

pub(super) fn rewritten(executable: &str, path: &str, expected: &str, actual: &str) -> Reason {
    reason!(
        "exec: program '{}' rewrote, truncated, or deleted append-only series \
         output '{}' instead of only appending to it (expected blake3={}, \
         got blake3={}); pond is unchanged",
        program = executable,
        output_path = path,
        expected_prefix = expected,
        actual_prefix = actual
    )
}

pub(super) fn sandbox(error: SandboxError) -> Reason {
    match error {
        SandboxError::MissingHostRoot => {
            reason!("exec: sandbox failed: host input requires an explicit pond -d hostmount root")
        }
        SandboxError::InvalidHostInput(path, detail) => reason!(
            "exec: sandbox failed: invalid host input '{}': {detail:s}",
            host_input = path
        ),
        SandboxError::Timeout(timeout) => reason!(
            "exec: sandbox failed: sandboxed program timed out after {}s",
            timeout_seconds = timeout.as_secs()
        ),
        SandboxError::BwrapNotFound | SandboxError::Spawn(_) | SandboxError::Wait(_) => {
            reason!("exec: sandbox failed", cause = error)
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use sprintr_prototype::{Argument, Logger, Message, info};
    use std::os::unix::process::ExitStatusExt;

    #[test]
    fn failed_exit_and_deleted_output_publish_different_typed_evidence() {
        let mut logger = Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            let failed = exit("/bin/sh", ExitStatus::from_raw(1 << 8));
            let removed = deleted("/bin/sh", &["data/out.txt".into()]);
            info!("failed {failed}");
            info!("removed {removed}");
        });
        let events = logger.into_inner();
        let failures: Vec<_> = serde_json::Deserializer::from_slice(&events)
            .into_iter::<Message>()
            .map(Result::unwrap)
            .filter(|e| e.defs.keys().any(|key| key.starts_with("exception:")))
            .map(|e| e.args)
            .collect();
        assert_eq!(
            failures,
            [
                [Argument::String("/bin/sh".into()), Argument::Unsigned(1)],
                [
                    Argument::String("/bin/sh".into()),
                    Argument::String("data/out.txt".into())
                ],
            ]
        );
    }
}
