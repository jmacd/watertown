// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! One replaceable derived answer per physical table series and computation.

use datafusion::prelude::DataFrame;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::path::Path;
use std::time::{Duration, Instant};
use tinyfs::{FileID, FileVersionInfo, ProviderContext, Result, ResultExt};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RowPrefix {
    identity: String,
    through: u64,
    schema: String,
}

impl RowPrefix {
    // A suffix provider sees only the added files. Use it only when it
    // exposes the same schema as a full read, including older columns.
    fn capture(identity: &str, versions: &[FileVersionInfo]) -> Option<Self> {
        let mut schema = None;
        let mut through = 0;
        for v in versions.iter().filter(|v| v.size > 0) {
            let fingerprint = v
                .extended_metadata
                .as_ref()?
                .series_schema_fingerprint
                .as_ref()?;
            if schema.is_some_and(|s| s != fingerprint) || v.version <= through || v.occurrence != 0
            {
                return None;
            }
            schema = Some(fingerprint);
            through = v.version;
        }
        Some(Self {
            identity: identity.to_owned(),
            through,
            schema: schema?.clone(),
        })
    }
}

// Preserve the original serialized row-prefix shape and checksum. A summary
// containing local record names also depends on its physical snapshot.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Prefix {
    Rows(RowPrefix),
    Records { identity: String, physical: String },
}

impl Prefix {
    fn inputs(&self) -> (&str, Option<&str>) {
        match self {
            Self::Rows(prefix) => (&prefix.identity, None),
            Self::Records { identity, physical } => (identity, Some(physical)),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    input: String,
    result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prefix: Option<Prefix>,
    checksum: String,
}

impl Checkpoint {
    fn checksum(&self) -> Result<String> {
        let mut hash = blake3::Hasher::new();
        _ = hash
            .update(self.input.as_bytes())
            .update(self.result.as_bytes());
        if let Some(prefix) = &self.prefix {
            _ = hash.update(&serde_json::to_vec(prefix).map_other_context("encode table prefix")?);
        }
        Ok(hash.finalize().to_hex().to_string())
    }

    async fn read(path: &Path) -> Result<Option<Self>> {
        let bytes = match tokio::fs::read(path).await {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(tinyfs::Error::Other(format!(
                    "read {}: {e}",
                    path.display()
                )));
            }
        };
        let saved: Self = serde_json::from_slice(&bytes)
            .map_other_context(format!("decode table summary {}", path.display()))?;
        if saved.checksum != saved.checksum()? {
            return Err(tinyfs::Error::Other(format!(
                "table summary checksum mismatch at {}",
                path.display()
            )));
        }
        Ok(Some(saved))
    }

    fn decode<T: DeserializeOwned>(&self, path: &Path) -> Result<T> {
        serde_json::from_str(&self.result)
            .map_other_context(format!("decode result from {}", path.display()))
    }
}

/// Reuse a deterministic fold of one live table series. Include all other
/// inputs and the interpretation of the rows in `recipe`. Never cache a
/// pending append or use a cached result to skip time-dependent evaluation.
pub async fn table_summary<T: Serialize + DeserializeOwned>(
    context: &ProviderContext,
    id: FileID,
    name: &str,
    recipe: &impl Serialize,
    fold: impl AsyncFnOnce() -> Result<T>,
) -> Result<T> {
    cached_summary(context, id, name, recipe, None, |_, _| async move {
        Ok((fold().await?, None))
    })
    .await
    .map(|(value, _)| value)
}

pub(crate) struct SavedRecords<T> {
    pub value: T,
    pub series: String,
    pub physical: String,
}

/// A changed physical snapshot needs a fresh proof even when the logical
/// series is unchanged. Only offer a previous result for the same recipe.
pub(crate) async fn table_record_summary<T: Serialize + DeserializeOwned>(
    context: &ProviderContext,
    id: FileID,
    name: &str,
    recipe: &impl Serialize,
    physical: &str,
    refresh: impl AsyncFnOnce(Option<SavedRecords<T>>, Option<&str>) -> Result<T>,
) -> Result<T> {
    cached_summary(
        context,
        id,
        name,
        recipe,
        Some(physical),
        |identity, saved| async move {
            let previous = match saved {
                Some((value, Prefix::Records { identity, physical })) => Some(SavedRecords {
                    value,
                    series: identity,
                    physical,
                }),
                _ => None,
            };
            let value = refresh(previous, identity.as_deref()).await?;
            let prefix = identity.map(|identity| Prefix::Records {
                identity,
                physical: physical.to_owned(),
            });
            Ok((value, prefix))
        },
    )
    .await
    .map(|(value, _)| value)
}

/// Discovery work before the caller decodes any rows.
#[derive(Default, Debug)]
pub struct SummaryWork {
    /// Time spent finding the pinned parent commit and looking up the node.
    pub identity_elapsed: Duration,
    /// Version descriptions presented to the planner, including a rejected split.
    pub versions: usize,
    pub resumed: bool,
}

/// Physical appends need not be in the consumer's logical order. A fold can
/// decline the split without turning a failed read into a retry.
pub enum Fold<T> {
    Complete(T),
    Replay,
}

/// Fold a complete table or extend a saved result with a verified, schema-
/// compatible suffix. Return `Replay` if the new rows affect the old result
/// in a way that requires the full history.
pub async fn incremental_table_summary<T: Serialize + DeserializeOwned, F>(
    context: &ProviderContext,
    id: FileID,
    name: &str,
    recipe: &impl Serialize,
    mut fold: impl FnMut(Option<T>, DataFrame) -> F,
) -> Result<(T, SummaryWork)>
where
    F: Future<Output = Result<Fold<T>>> + Send,
{
    let mut work = SummaryWork::default();
    let stats = &mut work;
    let (result, elapsed) = cached_summary(
        context,
        id,
        name,
        recipe,
        None,
        |identity, saved| async move {
            if let (Some(identity), Some((prior, Prefix::Rows(prefix)))) =
                (identity.as_deref(), saved)
            {
                if let Some(versions) = context
                    .verified_table_suffix(id, &prefix.identity, prefix.through, identity)
                    .await?
                {
                    stats.versions += versions.len();
                    if let Some(next) = RowPrefix::capture(identity, &versions)
                        && next.schema == prefix.schema
                        && let Fold::Complete(value) =
                            fold(Some(prior), frame(context, id, &versions).await?).await?
                    {
                        stats.resumed = true;
                        return Ok((value, Some(Prefix::Rows(next))));
                    }
                }
                log::info!(
                    "table summary {name} for {id}: cannot extend the saved fold; replaying"
                );
            }
            let versions = context.persistence.list_file_versions(id).await?;
            stats.versions += versions.len();
            let prefix = identity
                .as_deref()
                .and_then(|key| RowPrefix::capture(key, &versions))
                .map(Prefix::Rows);
            let frame = frame(context, id, &versions).await?;
            match fold(None, frame).await? {
                Fold::Complete(value) => Ok((value, prefix)),
                Fold::Replay => Err(tinyfs::Error::Other(format!(
                    "table summary {name} for {id} requested replay of a full scan"
                ))),
            }
        },
    )
    .await?;
    work.identity_elapsed = elapsed;
    Ok((result, work))
}

async fn frame(
    context: &ProviderContext,
    id: FileID,
    versions: &[FileVersionInfo],
) -> Result<DataFrame> {
    let table = crate::table_creation::summary_provider(id, context, versions)
        .await
        .map_other()?;
    context.datafusion_session.read_table(table).map_other()
}

async fn cached_summary<T: Serialize + DeserializeOwned, F>(
    context: &ProviderContext,
    id: FileID,
    name: &str,
    recipe: &impl Serialize,
    physical: Option<&str>,
    fold: impl FnOnce(Option<String>, Option<(T, Prefix)>) -> F,
) -> Result<(T, Duration)>
where
    F: Future<Output = Result<(T, Option<Prefix>)>>,
{
    let (Some(dir), Some(coherence)) = (context.cache_dir(), context.persistence.coherence_state())
    else {
        return Ok((fold(None, None).await?.0, Duration::ZERO));
    };
    let generation = coherence.generation();
    let start = Instant::now();
    let identity = context.table_series_identity(id).await?;
    let elapsed = start.elapsed();
    let Some(identity) = identity else {
        return Ok((fold(None, None).await?.0, elapsed));
    };
    let scope =
        serde_json::to_vec(&(id.to_string(), name)).map_other_context("table summary scope")?;
    let path = dir.join(format!("summary_{}.json", blake3::hash(&scope).to_hex()));
    let key = |identity: &str, layout: Option<&str>| -> Result<String> {
        let bytes = match layout {
            None => serde_json::to_vec(&(id.to_string(), name, recipe, identity)),
            Some(snapshot) => {
                serde_json::to_vec(&(id.to_string(), name, recipe, identity, snapshot))
            }
        }
        .map_other_context("table summary identity")?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    };
    let input = key(&identity, physical)?;
    let mut prior = None;
    if let Some(mut saved) = Checkpoint::read(&path).await? {
        if saved.input == input {
            coherence.ensure_generation(generation)?;
            return Ok((saved.decode(&path)?, elapsed));
        }
        if let Some(prefix) = saved.prefix.take() {
            let (prior_identity, prior_layout) = prefix.inputs();
            if prior_layout.is_some() == physical.is_some()
                && saved.input == key(prior_identity, prior_layout)?
            {
                prior = Some((saved.decode(&path)?, prefix));
            }
        }
    }

    let (value, prefix) = fold(Some(identity), prior).await?;
    coherence.ensure_generation(generation)?;
    let result = serde_json::to_string(&value).map_other_context("encode table summary")?;
    let mut saved = Checkpoint {
        checksum: String::new(),
        input,
        result,
        prefix,
    };
    saved.checksum = saved.checksum()?;
    super::write_cache_json(&path, &saved)
        .await
        .map_other_context(format!("save table summary {}", path.display()))?;
    coherence.ensure_generation(generation)?;
    Ok((value, elapsed))
}
