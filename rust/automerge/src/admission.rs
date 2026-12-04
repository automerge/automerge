//! Select the largest causally closed subset of already-proved fragments.
//!
//! Canonical fragment membership, actor chains, and cryptographic proofs are
//! established before calling this selector. Because each fragment's proof is
//! independent of other fragments, excluding an unresolvable fragment can only
//! withdraw causal support, never invalidate another fragment's proof. Selection
//! therefore converges in a single exclusion worklist pass.

use std::collections::{HashMap, HashSet};

use crate::ChangeHash;

/// A fragment named by change hashes: the head, its level, the nearest
/// level-or-higher ancestors on each path, the leveled members below the head
/// and every member. Members are those of the head's ancestry outside the
/// boundary's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HashFragment {
    pub(crate) head: ChangeHash,
    pub(crate) level: usize,
    pub(crate) boundary: Vec<ChangeHash>,
    pub(crate) checkpoints: Vec<ChangeHash>,
    pub(crate) members: Vec<ChangeHash>,
}

/// Membership in dependency-closed published history.
pub(crate) trait PublishedHistory {
    fn contains(&self, hash: &ChangeHash) -> bool;
}

/// Partition of input fragment occurrences into causally admissible and waiting sets.
#[derive(Debug)]
#[must_use]
pub(crate) struct Selection<'a> {
    selected: Vec<(usize, &'a HashFragment)>,
    pending: Vec<(usize, &'a HashFragment)>,
}

impl<'a> Selection<'a> {
    pub(crate) fn selected(&self) -> impl ExactSizeIterator<Item = &'a HashFragment> + '_ {
        self.selected.iter().map(|(_, fragment)| *fragment)
    }

    pub(crate) fn selected_indices(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.selected.iter().map(|(index, _)| *index)
    }

    pub(crate) fn pending_indices(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.pending.iter().map(|(index, _)| *index)
    }
}

/// Select every proved fragment whose causal boundary is satisfied by `published`
/// and/or other selected fragments.
pub(crate) fn select_fragments<'a>(
    published: &impl PublishedHistory,
    fragments: &'a [HashFragment],
) -> Selection<'a> {
    let mut counts: HashMap<ChangeHash, usize> = HashMap::new();
    for fragment in fragments {
        for &hash in &fragment.members {
            *counts.entry(hash).or_default() += 1;
        }
    }

    let mut dependents: HashMap<ChangeHash, Vec<usize>> = HashMap::new();
    let mut to_exclude = Vec::new();
    for (index, fragment) in fragments.iter().enumerate() {
        let members: HashSet<_> = fragment.members.iter().copied().collect();
        let dependencies: HashSet<_> = fragment
            .boundary
            .iter()
            .copied()
            .filter(|hash| !members.contains(hash) && !published.contains(hash))
            .collect();
        for dependency in dependencies {
            if !counts.contains_key(&dependency) {
                to_exclude.push(index);
            }
            dependents.entry(dependency).or_default().push(index);
        }
    }

    let mut excluded = vec![false; fragments.len()];
    while let Some(index) = to_exclude.pop() {
        if excluded[index] {
            continue;
        }
        excluded[index] = true;
        for &hash in &fragments[index].members {
            let count = counts.get_mut(&hash).expect("fragment member was counted");
            *count -= 1;
            if *count == 0 && !published.contains(&hash) {
                if let Some(waiting) = dependents.get(&hash) {
                    to_exclude.extend(waiting.iter().copied());
                }
            }
        }
    }

    let mut selected = Vec::new();
    let mut pending = Vec::new();
    for (index, fragment) in fragments.iter().enumerate() {
        if excluded[index] {
            pending.push((index, fragment));
        } else {
            selected.push((index, fragment));
        }
    }
    Selection { selected, pending }
}

#[cfg(test)]
mod tests;
