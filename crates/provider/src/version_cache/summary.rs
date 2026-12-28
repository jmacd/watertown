// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! One replaceable derived answer per physical table series and computation.

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::path::Path;
use tinyfs::{FileID, ProviderContext, Result, ResultExt};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    input: String,
    result: String,
    checksum: String,
}

impl Checkpoint {
    fn checksum(input: &str, result: &str) -> String {
        let mut hash = blake3::Hasher::new();
        hash.update(input.as_bytes())
            .update(result.as_bytes())
            .finalize()
            .to_hex()
            .to_string()
    }

    async fn read<T: DeserializeOwned>(path: &Path, input: &str) -> Result<Option<T>> {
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
        if saved.checksum != Self::checksum(&saved.input, &saved.result) {
            return Err(tinyfs::Error::Other(format!(
                "table summary checksum mismatch at {}",
                path.display()
            )));
        }
        if saved.input != input {
            return Ok(None);
        }
        serde_json::from_str(&saved.result)
            .map(Some)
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
    let (Some(dir), Some(coherence)) = (context.cache_dir(), context.persistence.coherence_state())
    else {
        return fold().await;
    };
    let generation = coherence.generation();
    let Some(identity) = context.table_series_identity(id).await? else {
        return fold().await;
    };
    let scope =
        serde_json::to_vec(&(id.to_string(), name)).map_other_context("table summary scope")?;
    let path = dir.join(format!("summary_{}.json", blake3::hash(&scope).to_hex()));
    let input = serde_json::to_vec(&(id.to_string(), name, recipe, identity))
        .map_other_context("table summary identity")?;
    let input = blake3::hash(&input).to_hex().to_string();
    if let Some(result) = Checkpoint::read(&path, &input).await? {
        coherence.ensure_generation(generation)?;
        return Ok(result);
    }

    log::debug!("table summary {name} for {id}: no matching checkpoint; reading the series");
    let value = fold().await?;
    coherence.ensure_generation(generation)?;
    let result = serde_json::to_string(&value).map_other_context("encode table summary")?;
    let saved = Checkpoint {
        checksum: Checkpoint::checksum(&input, &result),
        input,
        result,
    };
    super::write_cache_json(&path, &saved)
        .await
        .map_other_context(format!("save table summary {}", path.display()))?;
    coherence.ensure_generation(generation)?;
    Ok(value)
}
