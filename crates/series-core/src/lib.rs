// SPDX-FileCopyrightText: 2027 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Ordered append structure, independent of the payload and its encoding.

use serde::{Deserialize, Deserializer, Serialize};

/// One logical contribution. Position and storage address belong to the
/// enclosing sequence, so identical leaves may occur more than once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Leaf<Id, Schema, Range> {
    pub id: Id,
    pub count: u64,
    pub schema: Schema,
    pub range: Range,
}

impl<I, S, R> Leaf<I, S, R> {
    pub fn map_schema<T>(self, map: impl FnOnce(S) -> T) -> Leaf<I, T, R> {
        Leaf {
            id: self.id,
            count: self.count,
            schema: map(self.schema),
            range: self.range,
        }
    }
}

/// The writer can record either endpoint independently. Aggregating the
/// known endpoints is distinct from proving coverage for query pruning.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecordedRange {
    pub min: Option<i64>,
    pub max: Option<i64>,
}

impl RecordedRange {
    pub fn include(&mut self, other: Self) {
        if let Some(lo) = other.min {
            self.min = Some(self.min.map_or(lo, |prior| prior.min(lo)));
        }
        if let Some(hi) = other.max {
            self.max = Some(self.max.map_or(hi, |prior| prior.max(hi)));
        }
    }
}

/// Persisted content hash, row/byte count, optional table fingerprint and
/// writer-supplied endpoints. The hash representation belongs to the codec.
pub type RecordedLeaf<H> = Leaf<H, Option<H>, RecordedRange>;

/// The complete subtrees of an append-only sequence, largest first. The set
/// bits of `count` give their sizes. Each consumer defines how to join two
/// subtrees; only the frontier decides which ones to join and in what order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Frontier<T> {
    count: u64,
    roots: Vec<T>,
}

impl<T> Default for Frontier<T> {
    fn default() -> Self {
        Self {
            count: 0,
            roots: Vec::new(),
        }
    }
}

impl<T> Frontier<T> {
    pub fn from_roots(count: u64, roots: Vec<T>) -> Result<Self, String> {
        let expected = count.count_ones() as usize;
        if roots.len() != expected {
            return Err(format!(
                "frontier for {count} leaves needs {expected} peak(s), got {}",
                roots.len()
            ));
        }
        Ok(Self { count, roots })
    }

    #[must_use]
    pub fn count(&self) -> u64 {
        self.count
    }

    #[must_use]
    pub fn roots(&self) -> &[T] {
        &self.roots
    }

    #[must_use]
    pub fn into_roots(self) -> Vec<T> {
        self.roots
    }

    pub fn subtrees(&self) -> impl Iterator<Item = (u64, &T)> {
        let mut remaining = self.count;
        self.roots.iter().map(move |root| {
            let size = 1u64 << (63 - remaining.leading_zeros());
            remaining -= size;
            (size, root)
        })
    }

    /// Build the new path before replacing any roots. A failed join leaves
    /// the previous frontier available to the caller.
    pub fn append(
        &mut self,
        mut right: T,
        mut join: impl FnMut(&T, T) -> Result<T, String>,
    ) -> Result<(), String> {
        let next = self
            .count
            .checked_add(1)
            .ok_or("frontier leaf count overflow")?;
        let keep = self.roots.len() - self.count.trailing_ones() as usize;
        for left in self.roots[keep..].iter().rev() {
            right = join(left, right)?;
        }
        self.roots.truncate(keep);
        self.roots.push(right);
        self.count = next;
        Ok(())
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Frontier<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Saved<T> {
            count: u64,
            roots: Vec<T>,
        }
        let saved = Saved::deserialize(deserializer)?;
        Self::from_roots(saved.count, saved.roots).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_carry_preserves_the_previous_prefix() {
        let mut tree =
            Frontier::from_roots(7, vec!["abcd".to_owned(), "ef".into(), "g".into()]).unwrap();
        let before = tree.clone();
        let interrupted = tree.append("h".into(), |left, right| {
            if left == "ef" {
                return Err("failed to store parent".into());
            }
            Ok(format!("{left}{right}"))
        });
        assert!(interrupted.is_err());
        assert_eq!(tree, before);
        tree.append("h".into(), |left, right| Ok(format!("{left}{right}")))
            .unwrap();
        assert_eq!(tree.roots(), ["abcdefgh"]);
    }
}
