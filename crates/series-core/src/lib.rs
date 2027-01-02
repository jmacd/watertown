// SPDX-FileCopyrightText: 2027 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Ordered append structure, independent of the payload and its encoding.

use serde::{Deserialize, Deserializer, Serialize};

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
