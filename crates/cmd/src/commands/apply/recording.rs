// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::{ApplyKind, ApplySpec, RemoteMode, ResourceDoc};
use utilities::recording::{active, redact_credentials};
use utilities::sprintr::{attributes, info};

attributes! {
    /// Resource file supplied to apply
    source: str = "watertown.apply.source";
    /// Zero-based document index within the original file
    document: u64 = "watertown.apply.document";
    /// Requested pond resource path
    pub(super) path: str = "watertown.apply.path";
    /// Resource kind
    kind: str = "watertown.apply.kind";
    /// Registered factory for a mknod resource
    factory: str = "watertown.apply.factory";
    /// Validation step or execution phase
    phase: str = "watertown.apply.phase";
    /// Result of this step, independent of the enclosing transaction's outcome
    outcome: str = "watertown.apply.outcome";
}

pub(super) fn invalid_file(file: &str, step: &str) {
    utilities::pond_trace_event!(
        "apply {}: {} {}",
        source = redact_credentials(file).as_ref(),
        phase = step,
        outcome = "rejected"
    );
}

pub(super) fn invalid_document(file: &str, index: usize) {
    utilities::pond_trace_event!(
        "apply {}[{}]: {} {}",
        source = redact_credentials(file).as_ref(),
        document = index as u64,
        phase = "document",
        outcome = "rejected"
    );
}

pub(super) fn rejected(file: &str, index: usize, doc: &ResourceDoc, step: &str) {
    if !active() {
        return;
    }
    let (resource_kind, name) = match doc.kind.as_str() {
        "mknod" => (
            "mknod",
            doc.spec
                .as_ref()
                .and_then(|spec| spec.get("factory"))
                .and_then(serde_yaml::Value::as_str),
        ),
        known @ ("mkdir" | "copy" | "remote" | "backup") => (known, None),
        _ => ("unknown", None),
    };
    record(
        file,
        index,
        resource_kind,
        &doc.metadata.path,
        name,
        step,
        "rejected",
    );
}

pub(super) fn resource(spec: &ApplySpec, step: &str, result: &str) {
    if !active() {
        return;
    }
    let (resource_kind, name) = match &spec.kind {
        ApplyKind::Mkdir => ("mkdir", None),
        ApplyKind::Copy(_) => ("copy", None),
        ApplyKind::Mknod { factory_type, .. } => ("mknod", Some(factory_type.as_str())),
        ApplyKind::Remote {
            mode: RemoteMode::Pull,
            ..
        } => ("remote", None),
        ApplyKind::Remote { .. } => ("backup", None),
    };
    record(
        &spec.source_file,
        spec.index,
        resource_kind,
        &spec.path,
        name,
        step,
        result,
    );
}

fn record(
    file: &str,
    index: usize,
    resource_kind: &str,
    target: &str,
    name: Option<&str>,
    step: &str,
    result: &str,
) {
    let file = redact_credentials(file);
    let target = redact_credentials(target);
    if let Some(name) = name {
        let registered = provider::FactoryRegistry::get_factory(name);
        let step = if step == "raw_config" && registered.is_none() {
            "factory_lookup"
        } else {
            step
        };
        info!(
            "apply {}[{}]: {} {} ({}) {} {}",
            source = file.as_ref(),
            document = index as u64,
            kind = resource_kind,
            path = target.as_ref(),
            factory = registered.map_or("unregistered", |f| f.name),
            phase = step,
            outcome = result
        );
    } else {
        info!(
            "apply {}[{}]: {} {} {} {}",
            source = file.as_ref(),
            document = index as u64,
            kind = resource_kind,
            path = target.as_ref(),
            phase = step,
            outcome = result
        );
    }
}
