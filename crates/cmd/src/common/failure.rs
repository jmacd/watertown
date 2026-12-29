// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use utilities::recording::{Diagnostic, active};
use utilities::sprintr::{attributes, reason};

tokio::task_local! {
    // Steward returns a text-only abort. Retain the original for both reports.
    pub(crate) static ABORTED: std::cell::RefCell<Option<anyhow::Result<()>>>;
}

pub(crate) fn diagnostic(result: &anyhow::Result<()>) -> Option<anyhow::Result<()>> {
    let error = result.as_ref().err()?;
    let reason = if let Some(failure) = error.downcast_ref::<Diagnostic>() {
        failure.reason.clone()
    } else {
        let storage = error.downcast_ref::<steward::storage_profile::StorageProfileError>()?;
        describe("prepare_storage", storage)
    };
    Some(Err(reason.into()))
}

/// The CLI polls its top-level future on the calling thread. Report the
/// original failure but return the application's result to the caller.
pub fn command(
    root: sprintr_prototype::Span,
    work: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    ABORTED.sync_scope(Default::default(), || {
        let result = root.in_scope(work);
        let original = ABORTED.with(std::cell::RefCell::take);
        if result.is_err()
            && let Some(report) = diagnostic(original.as_ref().unwrap_or(&result)).or(original)
        {
            _ = root.finish(report);
            return result;
        }
        root.finish(result)
    })
}

attributes! {
    /// Operation that failed, independent of the CLI verb
    operation_name: str = "watertown.command.operation";
    /// Classification at the failure site, without rejected input or error text
    failure_kind: str = "watertown.command.failure";
}

pub(crate) fn raw_config_step(factory: &str) -> &'static str {
    if active() && provider::FactoryRegistry::get_factory(factory).is_none() {
        "factory_lookup"
    } else {
        "raw_config"
    }
}

pub(crate) fn rejected(step: &'static str, kind: &'static str, message: String) -> anyhow::Error {
    if !active() {
        return anyhow::Error::msg(message);
    }
    Diagnostic::new(message, rejection(step, kind)).into()
}

fn rejection(step: &'static str, kind: &str) -> utilities::sprintr::Reason {
    reason!("{} failed: {}", operation_name = step, failure_kind = kind)
}

pub(crate) fn operation(
    step: &'static str,
    error: &(dyn Error + 'static),
    message: String,
) -> anyhow::Error {
    if !active() {
        return anyhow::Error::msg(message);
    }
    Diagnostic::new(message, describe(step, error)).into()
}

pub(crate) fn describe(
    step: &'static str,
    error: &(dyn Error + 'static),
) -> utilities::sprintr::Reason {
    use steward::storage_profile::StorageProfileError;
    for error in std::iter::successors(Some(error), |&e| e.source()).take(32) {
        if let Some(e) = error.downcast_ref::<tinyfs::Error>() {
            let kind = match e {
                tinyfs::Error::NotFound(_) => "not_found",
                tinyfs::Error::ReadOnlyImport(_) => "read_only_import",
                tinyfs::Error::AlreadyExists(_) => "already_exists",
                tinyfs::Error::NotADirectory(_) => "not_a_directory",
                tinyfs::Error::NotAFile(_) => "not_a_file",
                tinyfs::Error::EntryTypeMismatch { .. } => "entry_type_mismatch",
                tinyfs::Error::InvalidConfig(_) => "invalid_config",
                _ => "filesystem",
            };
            return rejection(step, kind);
        }
        if let Some(e) = error.downcast_ref::<std::io::Error>() {
            return rejection(step, &format!("{:?}", e.kind()));
        }
        if let Some(e) = error.downcast_ref::<Diagnostic>() {
            return e.reason.clone();
        }
        if let Some(e) = error.downcast_ref::<utilities::sprintr::Reason>() {
            return e.clone();
        }
        if let Some(e) = error.downcast_ref::<StorageProfileError>() {
            return rejection(
                step,
                match e {
                    StorageProfileError::NotFound { .. } => "profile_unavailable",
                    StorageProfileError::NotAProfile { .. } => "invalid_profile",
                    StorageProfileError::SchemeMismatch { .. } => "scheme_mismatch",
                    StorageProfileError::Unresolvable { .. } => "profile_environment",
                    StorageProfileError::Inline { .. } => "inline_storage_options",
                },
            );
        }
        if let Some(e) = error.downcast_ref::<provider::Error>() {
            let kind = match e {
                provider::Error::InvalidUrl(_) => "invalid_url",
                provider::Error::NoFilesMatched(_) => "no_files_matched",
                provider::Error::Arrow(_) => "arrow",
                provider::Error::CacheCorrupt(_) => "cache_corrupt",
                _ => continue,
            };
            return rejection(step, kind);
        }
        if let Some(e) = error.downcast_ref::<datafusion::error::DataFusionError>() {
            use datafusion::error::DataFusionError;
            let kind = match e {
                DataFusionError::Plan(_) => "plan",
                DataFusionError::Execution(_) => "execution",
                DataFusionError::SchemaError(..) => "schema",
                DataFusionError::ParquetError(..) => "parquet",
                _ => continue,
            };
            return rejection(step, kind);
        }
    }

    reason!("{} failed", operation_name = step)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_failure_preserves_a_nested_filesystem_reason_without_rendering_the_path() {
        let error = steward::StewardError::from(tinyfs::Error::read_only_import("/private"));
        let reason = describe("create_directory", &error);
        assert_eq!(
            reason.to_string(),
            "create_directory failed: read_only_import"
        );
    }
}
