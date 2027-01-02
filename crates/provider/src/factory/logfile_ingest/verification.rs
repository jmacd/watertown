// SPDX-FileCopyrightText: 2027 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::{PondFileState, source_path};
use crate::series_append::{PondSeriesState, VerificationWork, verify_prefix_with_work};
use std::{fs::File, io::Read, path::Path};
use tinyfs::{Result, ResultExt};
use utilities::{
    recording,
    sprintr::{attributes, instruments, span, span_end},
};

attributes! {
    /// Why the ingest is comparing host bytes with the tracked log
    purpose: str = "watertown.ingest.verify.purpose";
    /// How the host input was selected for verification
    method: str = "watertown.ingest.verify.method";
    /// Result of the comparison, independent of the subsequent ingest decision
    outcome: str = "watertown.ingest.verify.outcome";
}

instruments! {
    /// Host bytes returned to this verification, including partial reads
    bytes_read: counter<u64> = "watertown.ingest.verify.bytes_read", unit = "By", temporality = delta;
    /// Host payload bytes submitted for hashing, excluding saved subtree hashes
    bytes_hashed: counter<u64> = "watertown.ingest.verify.bytes_hashed", unit = "By", temporality = delta;
}

#[derive(Clone, Copy)]
pub(super) enum Check {
    SameSize,
    Growth,
    Append,
    Archive,
    Rotation,
}

impl Check {
    pub(super) fn verify(self, path: &Path, prior: &PondFileState) -> Result<(bool, String)> {
        let mut work = VerificationWork::default();
        if !recording::active() {
            return self.compare(path, prior, &mut work);
        }
        let why = match self {
            Self::SameSize | Self::Growth => "active",
            Self::Append => "append",
            Self::Archive => "archive",
            Self::Rotation => "rotation",
        };
        let owner = span!("verify {} log", purpose = why;
            source_path = path.to_string_lossy().as_ref(),
            recording::file = prior.node_id.to_string(), recording::file_version = prior.version);
        let result = owner.in_scope(|| self.compare(path, prior, &mut work));
        let how = match self {
            Self::SameSize | Self::Archive => "full",
            Self::Rotation => "rotation_prefix",
            Self::Growth | Self::Append if prior.cumulative_size == 0 => "empty",
            Self::Growth | Self::Append if prior.frontier.is_some() => "frontier",
            Self::Growth | Self::Append => "legacy_prefix",
        };
        let status = match &result {
            Ok((true, _)) => "match",
            Ok((false, _)) => "mismatch",
            Err(_) => "error",
        };
        span_end!(owner, "verification {}: {}", method = how, outcome = status;
            bytes_read = work.bytes_read, bytes_hashed = work.bytes_hashed);
        result
    }

    fn compare(
        self,
        path: &Path,
        prior: &PondFileState,
        work: &mut VerificationWork,
    ) -> Result<(bool, String)> {
        let root = match self {
            Self::Growth | Self::Append => {
                let state = PondSeriesState {
                    blake3: prior.blake3.clone(),
                    cumulative_size: prior.cumulative_size,
                    frontier: prior.frontier.clone(),
                };
                return verify_prefix_with_work(path, &state, work);
            }
            Self::SameSize => {
                let bytes = work.read_exact(
                    File::open(path).map_other()?,
                    prior.cumulative_size as usize,
                )?;
                work.hash(&bytes)
            }
            Self::Archive | Self::Rotation => {
                let mut bytes = Vec::new();
                let read = File::open(path).map_other()?.read_to_end(&mut bytes);
                work.bytes_read = bytes.len() as u64;
                _ = read.map_other()?;
                // Rotation reads the candidate but only compares the tracked prefix.
                let input = if matches!(self, Self::Rotation) {
                    bytes.get(..prior.cumulative_size as usize).ok_or_else(|| {
                        tinyfs::Error::Other(format!(
                            "rotation candidate {} shrank during verification",
                            path.display()
                        ))
                    })?
                } else {
                    &bytes
                };
                work.hash(input)
            }
        };
        Ok((root == prior.blake3, root))
    }
}
