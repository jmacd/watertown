// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! The one owner of "what rows does a live version add to a query".
//!
//! A format answers per version through [`FormatProvider::contribution`];
//! schemes without a format provider take storage's recorded bounds. Every
//! generic decision about pruning, skipping, lineage and source ranges asks
//! here, so a format's proofs never leak into generic code.

use crate::{FormatProvider, FormatRegistry};
use std::sync::Arc;
use tinyfs::FileVersionInfo;
pub(crate) use tinyfs::version_metadata::Contribution;

/// The contribution rule for one URL scheme.
pub(crate) struct ContributionRule(Option<Arc<dyn FormatProvider>>);

impl ContributionRule {
    pub(crate) fn for_scheme(scheme: &str) -> Self {
        Self(FormatRegistry::get_provider(scheme))
    }

    /// The rule of a scheme read through a format provider, if any.
    pub(crate) fn for_format_scheme(scheme: &str) -> Option<Self> {
        FormatRegistry::get_provider(scheme).map(|format| Self(Some(format)))
    }

    pub(crate) fn of(&self, version: &FileVersionInfo) -> Contribution {
        match &self.0 {
            Some(format) => format.contribution(version),
            None => version.recorded_contribution(),
        }
    }

    pub(crate) fn retains(
        &self,
        bounds: &tinyfs::SeriesReadBounds,
        version: &FileVersionInfo,
    ) -> bool {
        bounds.retains_version(version, self.of(version))
    }

    pub(crate) fn is_empty(&self, version: &FileVersionInfo) -> bool {
        self.of(version) == Contribution::Empty
    }

    /// A file with bytes, all of which are proven to add no rows.
    pub(crate) fn proves_empty_series(&self, versions: &[FileVersionInfo]) -> bool {
        let mut nonempty = versions.iter().filter(|v| v.size > 0).peekable();
        nonempty.peek().is_some() && nonempty.all(|v| self.is_empty(v))
    }
}
