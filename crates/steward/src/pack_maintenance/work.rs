// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Per-pass work at the pack discovery, spool and repack boundaries.

use crate::{StewardError, maintenance::PhaseTimer, pack_store};
use std::{path::Path, time::Duration};
use sync_store::content::{ObjectHash, PayloadKind};

/// Work performed by one pack sweep, split by logical payload kind.
#[derive(Debug, Clone, Copy, Default)]
pub struct PackWork {
    pub files: PackKindWork,
    pub tables: PackKindWork,
    /// File prefix comparison or reuse, depending on the mode.
    pub file_prefix: FilePrefixWork,
}

/// Matching file prefixes. In full mode these counts are predictions only.
#[derive(Debug, Clone, Copy, Default)]
pub struct FilePrefixWork {
    /// Whether matched objects were retained instead of being rebuilt.
    pub incremental: bool,
    /// Commits read once across all selected files.
    pub commits: usize,
    /// Ordinary append segments inspected.
    pub segments: usize,
    /// Encoded commit, segment and parent manifest bytes read from local storage.
    pub history_bytes: u64,
    /// Encoded maintenance indexes read under prior manifest hashes.
    pub index_bytes: u64,
    /// Files too short for an ancestor to contain a complete object.
    pub too_short: usize,
    /// Files without an earlier local cover in the available history.
    pub no_predecessor: usize,
    /// Files whose history search stopped at the lookback limit.
    pub limit_reached: usize,
    /// Files whose predecessor layout cannot supply a complete prefix.
    pub incompatible_layout: usize,
    /// Files with a matching full-object prefix.
    pub matched: usize,
    /// Complete prefix objects and their total length, counted per occurrence.
    pub objects: usize,
    pub object_bytes: u64,
    /// Entire leaves ending within those objects. A leaf spanning the cut
    /// still requires full verification and contributes nothing here.
    pub whole_leaves: usize,
    pub whole_leaf_bytes: u64,
}

impl FilePrefixWork {
    pub(super) fn finish(&self, phase: PhaseTimer<'_>) {
        phase.finish(format_args!(
            "commits={} segments={} history_bytes={} index_bytes={} \
             too_short={} no_predecessor={} limit_reached={} incompatible_layout={} \
             matched={} prefix_objects={} prefix_bytes={} whole_leaves={} whole_leaf_bytes={} \
             incremental={} boundary_bytes={}",
            self.commits,
            self.segments,
            self.history_bytes,
            self.index_bytes,
            self.too_short,
            self.no_predecessor,
            self.limit_reached,
            self.incompatible_layout,
            self.matched,
            self.objects,
            self.object_bytes,
            self.whole_leaves,
            self.whole_leaf_bytes,
            self.incremental,
            self.object_bytes - self.whole_leaf_bytes,
        ));
    }
}

/// Byte counts describe payloads at each boundary, not physical disk I/O.
/// The same bytes can be returned by Delta, spooled, and then hashed.
#[derive(Debug, Clone, Copy, Default)]
pub struct PackKindWork {
    /// Time looking up and verifying current pack indexes during discovery.
    pub index_lookup: Duration,
    /// Encoded index bytes read during discovery, excluding layout markers and GC.
    pub index_bytes: u64,
    /// Selected series with no whole-range pack for the current manifest.
    pub no_cover: usize,
    /// Selected series whose existing cover could use fewer objects.
    pub relayout: usize,
    /// Leaf-bearing versions requested from the shared content scan.
    pub requested_versions: usize,
    /// Query output before filtering out unrequested (node, version) pairs.
    pub delta_rows: usize,
    /// Non-null content bytes in those rows. External references contribute zero.
    pub delta_bytes: u64,
    /// Inline bytes actually written to the temporary spool.
    pub spooled_bytes: u64,
    /// Payload bytes returned by external blob readers.
    pub external_bytes: u64,
    /// File bytes fed into leaf hashers, or Parquet bytes fed into table decoders.
    pub leaf_input_bytes: u64,
    /// Physical objects rebuilt but already present, including repeats within a pass.
    pub objects_reused: usize,
    /// Encoded payload bytes in those objects.
    pub bytes_reused: u64,
    /// New physical objects and their encoded payload bytes.
    pub objects_written: usize,
    pub bytes_written: u64,
}

impl PackWork {
    pub(crate) fn for_kind(&mut self, kind: PayloadKind) -> &mut PackKindWork {
        match kind {
            PayloadKind::File => &mut self.files,
            PayloadKind::Table => &mut self.tables,
        }
    }

    pub(crate) fn objects_written(&self) -> usize {
        self.files.objects_written + self.tables.objects_written
    }

    pub(crate) fn bytes_written(&self) -> u64 {
        self.files.bytes_written + self.tables.bytes_written
    }

    pub(super) fn finish_discovery(
        &self,
        phase: PhaseTimer<'_>,
        surveyed: usize,
        candidates: usize,
        selected: usize,
    ) {
        let (f, t) = (&self.files, &self.tables);
        phase.finish(format_args!(
            "surveyed={surveyed} candidates={candidates} selected={selected} \
             file_index_ms={} file_index_bytes={} file_no_cover={} file_relayout={} \
             table_index_ms={} table_index_bytes={} table_no_cover={} table_relayout={}",
            f.index_lookup.as_millis(),
            f.index_bytes,
            f.no_cover,
            f.relayout,
            t.index_lookup.as_millis(),
            t.index_bytes,
            t.no_cover,
            t.relayout,
        ));
    }

    pub(super) fn finish_spool(&self, phase: PhaseTimer<'_>, scans: usize) {
        let (f, t) = (&self.files, &self.tables);
        phase.finish(format_args!(
            "delta_scans={scans} inline_bytes={} \
             file_versions={} file_delta_rows={} file_delta_bytes={} file_spooled_bytes={} \
             table_versions={} table_delta_rows={} table_delta_bytes={} table_spooled_bytes={}",
            f.spooled_bytes + t.spooled_bytes,
            f.requested_versions,
            f.delta_rows,
            f.delta_bytes,
            f.spooled_bytes,
            t.requested_versions,
            t.delta_rows,
            t.delta_bytes,
            t.spooled_bytes,
        ));
    }

    pub(super) fn finish_repack(&self, phase: PhaseTimer<'_>, series: usize) {
        let (f, t) = (&self.files, &self.tables);
        phase.finish(format_args!(
            "series={series} objects_written={} bytes_written={} \
             file_external_bytes={} file_hashed_bytes={} file_objects_reused={} \
             file_bytes_reused={} file_objects_written={} file_bytes_written={} \
             table_external_bytes={} table_decoded_bytes={} table_objects_reused={} \
             table_bytes_reused={} table_objects_written={} table_bytes_written={}",
            self.objects_written(),
            self.bytes_written(),
            f.external_bytes,
            f.leaf_input_bytes,
            f.objects_reused,
            f.bytes_reused,
            f.objects_written,
            f.bytes_written,
            t.external_bytes,
            t.leaf_input_bytes,
            t.objects_reused,
            t.bytes_reused,
            t.objects_written,
            t.bytes_written,
        ));
    }
}

impl PackKindWork {
    pub(super) async fn write_object(
        &mut self,
        pond_root: &Path,
        bytes: &[u8],
    ) -> Result<ObjectHash, StewardError> {
        let (hash, wrote) = pack_store::write_pack_object(pond_root, bytes).await?;
        if wrote {
            self.objects_written += 1;
            self.bytes_written += bytes.len() as u64;
        } else {
            self.objects_reused += 1;
            self.bytes_reused += bytes.len() as u64;
        }
        Ok(hash)
    }
}
