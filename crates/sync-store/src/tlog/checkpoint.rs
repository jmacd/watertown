// SPDX-License-Identifier: Apache-2.0

//! The transparency-log checkpoint: a signed-tree-head in the C2SP
//! `tlog-checkpoint` note-body format.
//!
//! A checkpoint is the published commitment to the log's state at a given size.
//! Its body is three newline-terminated lines (design Section 7, Decision D5):
//!
//! ```text
//! <origin>
//! <size>
//! <base64(root_hash)>
//! ```
//!
//! * `origin` -- a schema-less identifier for the log (Watertown uses
//!   `watertown/<pond_id>`), distinguishing this log from any other.
//! * `size` -- the number of leaves (commit spine records) folded into the tree.
//! * `root_hash` -- the RFC 6962 tree head over those leaves, SHA-256, standard
//!   base64 with padding.
//!
//! Signing is deferred with the rest of the trust root (design Section 10), so
//! the checkpoint is written as a bare note body with no signature lines.  The
//! body is exactly the byte string a future signer will sign, so adding
//! signatures later does not change the checkpoint's meaning.

use std::io;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use super::merkle::LogHash;

/// The file name of the checkpoint within a log directory.
pub const CHECKPOINT_FILE: &str = "checkpoint";

/// The file name of the append-only checkpoint history within a log directory.
///
/// Each line records one *published* checkpoint as `origin SP size SP
/// base64(root)`.  The published `checkpoint` file always holds the latest tree
/// head; this history keeps the earlier ones so a verifier can prove, with an
/// RFC 6962 consistency proof, that every checkpoint the pond ever published is
/// a prefix of the current log (append-only, no history rewrite).  It is a
/// derived, re-materializable index -- not the signed artifact -- so a compact
/// one-line-per-record encoding is used rather than the note-body format.
pub const CHECKPOINT_HISTORY_FILE: &str = "checkpoints";

/// A parsed transparency-log checkpoint (unsigned tlog-checkpoint note body).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checkpoint {
    /// The log's schema-less origin identifier.
    pub origin: String,
    /// The number of leaves folded into `root`.
    pub size: u64,
    /// The RFC 6962 tree head over the first `size` leaves.
    pub root: LogHash,
}

impl Checkpoint {
    /// Construct a checkpoint for `size` leaves with tree head `root`.
    #[must_use]
    pub fn new(origin: impl Into<String>, size: u64, root: LogHash) -> Self {
        Self {
            origin: origin.into(),
            size,
            root,
        }
    }

    /// Encode the checkpoint as a C2SP tlog-checkpoint note body.
    #[must_use]
    pub fn encode(&self) -> String {
        format!(
            "{}\n{}\n{}\n",
            self.origin,
            self.size,
            BASE64.encode(self.root.as_bytes())
        )
    }

    /// Parse a checkpoint note body.
    ///
    /// The three required lines are read; any trailing extension lines are
    /// ignored so a future signer's added lines do not break parsing.
    ///
    /// # Errors
    ///
    /// Returns an error if the body has fewer than three lines, the size is not
    /// a non-negative integer, or the root is not a 32-byte base64 value.
    pub fn parse(body: &str) -> Result<Self, CheckpointError> {
        let mut lines = body.lines();
        let origin = lines
            .next()
            .ok_or(CheckpointError::MissingLine("origin"))?
            .to_string();
        let size = lines
            .next()
            .ok_or(CheckpointError::MissingLine("size"))?
            .parse::<u64>()
            .map_err(|_| CheckpointError::BadSize)?;
        let root_b64 = lines.next().ok_or(CheckpointError::MissingLine("root"))?;
        let root_bytes = BASE64
            .decode(root_b64.as_bytes())
            .map_err(|_| CheckpointError::BadRoot)?;
        let root_arr: [u8; 32] = root_bytes
            .try_into()
            .map_err(|_| CheckpointError::BadRoot)?;
        Ok(Self {
            origin,
            size,
            root: LogHash::from_bytes(root_arr),
        })
    }

    /// Atomically write this checkpoint into the log directory `dir`.
    ///
    /// # Errors
    ///
    /// Returns any I/O error from creating the directory or writing the file.
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        super::tiles::write_atomic(&checkpoint_path(dir), self.encode().as_bytes())
    }

    /// Read the checkpoint from the log directory `dir`, if present.
    ///
    /// # Errors
    ///
    /// Returns an I/O error other than "not found", or a parse error if the
    /// file exists but is malformed.
    pub fn read(dir: &Path) -> Result<Option<Self>, CheckpointError> {
        let path = checkpoint_path(dir);
        match std::fs::read_to_string(&path) {
            Ok(body) => Ok(Some(Self::parse(&body)?)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(CheckpointError::Io(e)),
        }
    }

    /// Encode this checkpoint as one history record: `origin SP size SP
    /// base64(root)`.  None of the fields contain spaces (`origin` is a
    /// schema-less identifier, `size` an integer, `root` standard base64), so
    /// the record splits unambiguously on whitespace.
    #[must_use]
    fn encode_history_line(&self) -> String {
        format!(
            "{} {} {}",
            self.origin,
            self.size,
            BASE64.encode(self.root.as_bytes())
        )
    }

    /// Parse one history record produced by [`Self::encode_history_line`].
    fn parse_history_line(line: &str) -> Option<Self> {
        let mut fields = line.split_whitespace();
        let origin = fields.next()?.to_string();
        let size = fields.next()?.parse::<u64>().ok()?;
        let root_bytes = BASE64.decode(fields.next()?.as_bytes()).ok()?;
        let root_arr: [u8; 32] = root_bytes.try_into().ok()?;
        Some(Self {
            origin,
            size,
            root: LogHash::from_bytes(root_arr),
        })
    }

    /// Append this checkpoint to the log's append-only history, returning
    /// whether a record was written.
    ///
    /// The history is monotonic in `size`: the record is appended only if this
    /// checkpoint is strictly larger than the last recorded one (and non-empty),
    /// so re-emitting or repairing to an already-recorded size is a no-op and an
    /// empty log is never recorded.  A torn trailing append is truncated before
    /// the new record is written, so it never merges into the next line.
    ///
    /// # Errors
    ///
    /// Returns any I/O error from reading the existing history or appending the
    /// new record, and `InvalidData` for a corrupt complete record.
    pub fn append_to_history(&self, dir: &Path) -> io::Result<bool> {
        if self.size == 0 {
            return Ok(false);
        }
        let path = checkpoint_history_path(dir);
        let (history, complete_len) = Self::read_history_with_len(&path)?;
        if self.size <= history.last().map_or(0, |c| c.size) {
            return Ok(false);
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut line = self.encode_history_line();
        line.push('\n');
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        f.set_len(complete_len)?;
        f.write_all(line.as_bytes())?;
        Ok(true)
    }

    /// Read the append-only checkpoint history from the log directory `dir`, in
    /// the order the checkpoints were published.  Returns an empty vector if no
    /// history file exists.  A final line without a newline is a torn append
    /// and is skipped; every complete line must parse.
    ///
    /// # Errors
    ///
    /// Returns an I/O error other than "not found", and `InvalidData` naming
    /// the line for a corrupt complete record.
    pub fn read_history(dir: &Path) -> io::Result<Vec<Self>> {
        Self::read_history_with_len(&checkpoint_history_path(dir)).map(|(history, _)| history)
    }

    /// The history and the byte length of its complete lines.
    fn read_history_with_len(path: &Path) -> io::Result<(Vec<Self>, u64)> {
        let body = match std::fs::read_to_string(path) {
            Ok(body) => body,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
            Err(e) => return Err(e),
        };
        let mut history = Vec::new();
        let mut complete_len = 0;
        for (index, line) in body.split_inclusive('\n').enumerate() {
            let Some(record) = line.strip_suffix('\n') else {
                break;
            };
            history.push(Self::parse_history_line(record).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "corrupt checkpoint history record at {}:{}: {record:?}",
                        path.display(),
                        index + 1
                    ),
                )
            })?);
            complete_len += line.len() as u64;
        }
        Ok((history, complete_len))
    }
}

/// The checkpoint file path within a log directory.
#[must_use]
pub fn checkpoint_path(dir: &Path) -> PathBuf {
    dir.join(CHECKPOINT_FILE)
}

/// The checkpoint-history file path within a log directory.
#[must_use]
pub fn checkpoint_history_path(dir: &Path) -> PathBuf {
    dir.join(CHECKPOINT_HISTORY_FILE)
}

/// Errors from checkpoint parsing or I/O.
#[derive(Debug)]
pub enum CheckpointError {
    /// A required line was absent from the note body.
    MissingLine(&'static str),
    /// The size line was not a non-negative integer.
    BadSize,
    /// The root line was not a 32-byte base64 value.
    BadRoot,
    /// An underlying I/O error while reading the checkpoint.
    Io(io::Error),
}

impl std::fmt::Display for CheckpointError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CheckpointError::MissingLine(name) => write!(f, "checkpoint missing {name} line"),
            CheckpointError::BadSize => write!(f, "checkpoint size is not an integer"),
            CheckpointError::BadRoot => write!(f, "checkpoint root is not a 32-byte base64 value"),
            CheckpointError::Io(e) => write!(f, "checkpoint I/O error: {e}"),
        }
    }
}

impl std::error::Error for CheckpointError {}

impl From<io::Error> for CheckpointError {
    fn from(e: io::Error) -> Self {
        CheckpointError::Io(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tlog::hash_leaf;

    #[test]
    fn checkpoint_round_trips() {
        let cp = Checkpoint::new("watertown/pond-a", 42, hash_leaf(b"leaf"));
        let encoded = cp.encode();
        assert_eq!(encoded.lines().count(), 3);
        assert!(encoded.ends_with('\n'));
        let parsed = Checkpoint::parse(&encoded).expect("parse");
        assert_eq!(parsed, cp);
    }

    #[test]
    fn checkpoint_ignores_trailing_extension_lines() {
        let cp = Checkpoint::new("watertown/pond-a", 7, hash_leaf(b"x"));
        let mut body = cp.encode();
        body.push_str("timestamp 1700000000\n");
        let parsed = Checkpoint::parse(&body).expect("parse");
        assert_eq!(parsed, cp);
    }

    #[test]
    fn checkpoint_rejects_short_body() {
        assert!(matches!(
            Checkpoint::parse("origin\n1\n"),
            Err(CheckpointError::MissingLine("root"))
        ));
    }

    #[test]
    fn checkpoint_rejects_bad_root() {
        assert!(matches!(
            Checkpoint::parse("origin\n1\nnot-base64!!\n"),
            Err(CheckpointError::BadRoot)
        ));
    }

    #[test]
    fn checkpoint_file_round_trips() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(Checkpoint::read(dir.path()).expect("read empty").is_none());
        let cp = Checkpoint::new("watertown/pond-b", 3, hash_leaf(b"root"));
        cp.write(dir.path()).expect("write");
        let read = Checkpoint::read(dir.path()).expect("read").expect("some");
        assert_eq!(read, cp);
    }

    #[test]
    fn history_records_growing_checkpoints_in_order() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(
            Checkpoint::read_history(dir.path())
                .expect("empty")
                .is_empty()
        );

        let cps = [
            Checkpoint::new("watertown/pond-h", 1, hash_leaf(b"a")),
            Checkpoint::new("watertown/pond-h", 2, hash_leaf(b"b")),
            Checkpoint::new("watertown/pond-h", 5, hash_leaf(b"c")),
        ];
        for cp in &cps {
            assert!(cp.append_to_history(dir.path()).expect("append"));
        }
        let hist = Checkpoint::read_history(dir.path()).expect("read history");
        assert_eq!(hist, cps);
    }

    #[test]
    fn history_is_monotonic_and_skips_empty() {
        let dir = tempfile::tempdir().expect("tempdir");

        // The empty log is never recorded.
        assert!(
            !Checkpoint::new("o", 0, hash_leaf(b"z"))
                .append_to_history(dir.path())
                .expect("append empty")
        );
        assert!(Checkpoint::read_history(dir.path()).unwrap().is_empty());

        assert!(
            Checkpoint::new("o", 3, hash_leaf(b"a"))
                .append_to_history(dir.path())
                .expect("append 3")
        );
        // Re-emitting the same or a smaller size is a no-op.
        assert!(
            !Checkpoint::new("o", 3, hash_leaf(b"a"))
                .append_to_history(dir.path())
                .expect("re-append 3")
        );
        assert!(
            !Checkpoint::new("o", 2, hash_leaf(b"x"))
                .append_to_history(dir.path())
                .expect("append 2")
        );
        let hist = Checkpoint::read_history(dir.path()).unwrap();
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0].size, 3);
    }

    #[test]
    fn history_read_skips_torn_trailing_line() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cp = Checkpoint::new("watertown/pond-t", 4, hash_leaf(b"ok"));
        cp.append_to_history(dir.path()).expect("append");
        // Simulate a torn append leaving a partial trailing record.
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(checkpoint_history_path(dir.path()))
            .expect("open");
        f.write_all(b"watertown/pond-t 5 not-bas")
            .expect("partial write");
        let hist = Checkpoint::read_history(dir.path()).expect("read history");
        assert_eq!(hist, vec![cp.clone()]);

        // The next append replaces the torn tail instead of extending it.
        let next = Checkpoint::new("watertown/pond-t", 6, hash_leaf(b"next"));
        assert!(
            next.append_to_history(dir.path())
                .expect("append after tear")
        );
        let hist = Checkpoint::read_history(dir.path()).expect("read history");
        assert_eq!(hist, vec![cp, next]);
    }

    #[test]
    fn history_rejects_a_corrupt_complete_record() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cp = Checkpoint::new("watertown/pond-c", 4, hash_leaf(b"ok"));
        cp.append_to_history(dir.path()).expect("append");
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(checkpoint_history_path(dir.path()))
            .expect("open");
        f.write_all(b"watertown/pond-c five bad\n")
            .expect("corrupt write");
        let error = Checkpoint::read_history(dir.path()).expect_err("corrupt record");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains(":2:"), "{error}");
    }
}
