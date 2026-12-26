//! Type-5 bundles that arrived before a change they build on.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use crate::storage::BundleNext;
use crate::{ActorId, Change, ChangeHash};

/// Each waits for one actor to reach a sequence number.
#[derive(Debug, Clone, Default)]
pub(super) struct StagedBundles {
    /// By order of arrival.
    staged: BTreeMap<usize, Staged>,
    waiting: HashMap<ActorId, BTreeSet<(u64, usize)>>,
    keys: HashSet<Key>,
}

#[derive(Debug, Clone)]
struct Staged {
    bundle: Arc<BundleNext>,
    waits_for: (ActorId, u64),
    changes: OnceLock<Vec<Change>>,
}

/// The named hashes, which include the heads, and the deps.
type Key = (Vec<ChangeHash>, Vec<ChangeHash>);

fn key(bundle: &BundleNext) -> Key {
    (bundle.named_hashes().collect(), bundle.deps().to_vec())
}

impl Staged {
    /// Empty if the bundle is malformed.
    fn changes(&self) -> &[Change] {
        self.changes
            .get_or_init(|| self.bundle.to_changes().unwrap_or_default())
    }
}

impl StagedBundles {
    pub(super) fn is_empty(&self) -> bool {
        self.staged.is_empty()
    }

    pub(super) fn changes(&self) -> impl Iterator<Item = &Change> {
        self.staged.values().flat_map(Staged::changes)
    }

    pub(super) fn deps(&self) -> impl Iterator<Item = &ChangeHash> {
        self.staged.values().flat_map(|s| s.bundle.deps())
    }

    pub(super) fn add(&mut self, bundle: Arc<BundleNext>, waits_for: (ActorId, u64)) {
        if !self.keys.insert(key(&bundle)) {
            return;
        }
        let number = self.staged.last_key_value().map_or(0, |(last, _)| last + 1);
        let (actor, seq) = waits_for.clone();
        let waiting = self.waiting.entry(actor).or_default();
        waiting.insert((seq, number));
        let staged = Staged {
            bundle,
            waits_for,
            changes: OnceLock::new(),
        };
        self.staged.insert(number, staged);
    }

    pub(super) fn into_bundles(self) -> Vec<Arc<BundleNext>> {
        self.staged.into_values().map(|s| s.bundle).collect()
    }

    /// Those whose wait is over, `seq_of` giving how far each actor is.
    pub(super) fn take_ready(&mut self, seq_of: impl Fn(&ActorId) -> u64) -> Vec<Arc<BundleNext>> {
        let mut ready: Vec<usize> = Vec::new();
        for (actor, waiting) in &self.waiting {
            let reached = waiting.range(..=(seq_of(actor), usize::MAX));
            ready.extend(reached.map(|(_, number)| *number));
        }
        ready.sort_unstable();
        ready
            .into_iter()
            .map(|number| self.remove(number).bundle)
            .collect()
    }

    fn remove(&mut self, number: usize) -> Staged {
        let staged = self.staged.remove(&number).expect("a staged bundle");
        let (actor, seq) = &staged.waits_for;
        let waiting = self.waiting.get_mut(actor).expect("an entry for each");
        waiting.remove(&(*seq, number));
        if waiting.is_empty() {
            self.waiting.remove(actor);
        }
        self.keys.remove(&key(&staged.bundle));
        staged
    }

    pub(super) fn discard(&mut self, removed: &HashSet<ChangeHash>) {
        self.remove_where(|staged| staged.changes().iter().any(|c| removed.contains(&c.hash())));
    }

    /// Remove those that hold or build on a change at or after a cutoff, which
    /// is an actor's sequence number, and then those that build on them.
    /// Returns the hashes of the changes removed.
    pub(super) fn remove_referring_to(
        &mut self,
        mut cutoffs: Vec<(ActorId, u64)>,
    ) -> HashSet<ChangeHash> {
        let mut removed = HashSet::new();
        while let Some((actor, seq)) = cutoffs.pop() {
            for staged in self.remove_where(|staged| staged.bundle.refers_to(&actor, seq)) {
                let first_seqs = staged.bundle.first_seqs();
                cutoffs.extend(first_seqs.map(|(actor, seq)| (actor.clone(), seq)));
                removed.extend(staged.changes().iter().map(Change::hash));
            }
        }
        removed
    }

    fn remove_where(&mut self, matches: impl Fn(&Staged) -> bool) -> Vec<Staged> {
        let matching = self.staged.iter().filter(|(_, staged)| matches(staged));
        let matching: Vec<_> = matching.map(|(number, _)| *number).collect();
        matching
            .into_iter()
            .map(|number| self.remove(number))
            .collect()
    }
}
