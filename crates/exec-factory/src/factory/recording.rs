// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::config::ExecConfig;
use utilities::sprintr::attributes;

attributes! {
    /// Executable selected by the factory
    pub(super) program: str = "watertown.exec.program";
    /// Pond path of a declared output
    pub(super) output_path: str = "watertown.exec.output";
    /// Read-only pond inputs staged before the sandbox attempt
    inputs: u64 = "watertown.exec.inputs";
    /// Requested read-only host mounts
    host_inputs: u64 = "watertown.exec.host_inputs";
    /// Ordinary output declarations, including directory prefixes
    outputs: u64 = "watertown.exec.output_specs";
    /// Ordinary files in the staging snapshot before execution
    existing: u64 = "watertown.exec.existing_outputs";
    /// Writable series files prepared before execution
    series: u64 = "watertown.exec.series_outputs";
    /// Decision about the child's output, before any pond writes
    decision: str = "watertown.exec.decision";
    /// New or modified ordinary files in the validated diff
    changed: u64 = "watertown.exec.changed_files";
    /// Nonempty append-only suffixes in the validated diff
    appends: u64 = "watertown.exec.series_appends";
    /// Kind of output written into the enclosing transaction
    write: str = "watertown.exec.write";
    /// Bytes handed to the transaction, excluding retained series prefixes
    written: u64 = "watertown.exec.bytes_written";
}

pub(super) fn prepared(config: &ExecConfig, files: usize) {
    utilities::pond_trace_event!(
        "prepared {}: {} inputs, {} existing files for {} output specs, {} series, {} requested host mounts",
        program = config.program.as_str(),
        inputs = config.inputs.len() as u64,
        existing = files as u64,
        outputs = config.outputs.len() as u64,
        series = config.series_outputs.len() as u64,
        host_inputs = config.host_inputs.len() as u64
    );
}

pub(super) fn rejected(action: &str) {
    utilities::pond_trace_event!("exec: {}", decision = action);
}

pub(super) fn validated(files: usize, suffixes: usize) {
    utilities::pond_trace_event!(
        "exec: {}, {} changed files and {} series appends",
        decision = if files == 0 && suffixes == 0 {
            "unchanged"
        } else {
            "stage_changes"
        },
        changed = files as u64,
        appends = suffixes as u64
    );
}

pub(super) fn staged(path: &str, action: &str, bytes: usize) {
    utilities::pond_trace_event!(
        "exec staged {} to {}: {} bytes",
        write = action,
        output_path = path,
        written = bytes as u64
    );
}
