//! Hold unapplied changes and prepare causally ready history without consuming it.
//!
//! Missing dependencies leave changes staged for a later attempt. Preparation
//! borrows ready contents in dependency order. After application succeeds, use
//! [`StagedChanges::remove_completed`] to remove the completed entries.

use crate::hash_retention::HashRetention;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::ControlFlow;

use crate::{change_graph::ChangeGraph, ActorId, AutomergeError, Change, ChangeHash, Fragment};

mod group;

pub(crate) use group::StagedGroup;

#[derive(Debug, Clone)]
pub(crate) struct ChangeBatch {
    changes: Vec<Change>,
    hashes: HashSet<ChangeHash>,
    incoming_actor_seqs: HashSet<(ActorId, u64)>,
}

impl ChangeBatch {
    pub(crate) fn new() -> Self {
        Self {
            changes: Vec::new(),
            hashes: HashSet::new(),
            incoming_actor_seqs: HashSet::new(),
        }
    }

    pub(crate) fn push(&mut self, change: Change) -> Result<(), AutomergeError> {
        let hash = change.hash();
        if self.hashes.contains(&hash) {
            return Ok(());
        }

        let actor_seq = (change.actor_id().clone(), change.seq());
        if !self.incoming_actor_seqs.insert(actor_seq) {
            return Err(AutomergeError::DuplicateSeqNumber(
                change.seq(),
                change.actor_id().clone(),
            ));
        }

        self.hashes.insert(hash);
        self.changes.push(change);
        Ok(())
    }

    pub(crate) fn has_hash(&self, hash: &ChangeHash) -> bool {
        self.hashes.contains(hash)
    }

    pub(crate) fn has_actor_seq(&self, change: &Change) -> bool {
        let actor_seq = (change.actor_id().clone(), change.seq());
        self.incoming_actor_seqs.contains(&actor_seq)
    }
}

/// Unapplied change contents held for possible application.
///
/// Owns each staged change once, with indexes for its hash and actor/sequence.
/// Staging alone does not establish causal readiness or attestation requirements.
#[derive(Debug, Clone)]
pub(crate) struct StagedChanges {
    changes: Vec<Change>,
    /// Hash membership for staged changes.
    hashes: HashSet<ChangeHash>,
    incoming_actor_seqs: HashSet<(ActorId, u64)>,
    /// Known grouping, without owning another copy of member contents.
    groups: Vec<StagedGroup>,
}

impl StagedChanges {
    /// Borrow all causally ready staged changes in dependency order.
    ///
    /// Dependencies may already be applied or become available earlier in this
    /// batch. Missing dependencies keep a change and its dependents out of the
    /// result, without preventing unrelated ready history from proceeding.
    ///
    /// Leaves staging unchanged, including the prepared changes. An empty result
    /// is valid. The result borrows staged contents, not the applied graph.
    pub(crate) fn prepare<H: HashRetention>(
        &self,
        applied: &ChangeGraph<H>,
    ) -> PreparedChanges<'_> {
        Preparation::new(self, applied).run()
    }

    pub(crate) fn new() -> Self {
        Self {
            changes: Vec::new(),
            hashes: HashSet::new(),
            incoming_actor_seqs: HashSet::new(),
            groups: Vec::new(),
        }
    }

    /// Borrow known grouping without exposing mutable staging state.
    ///
    /// Contents without a corresponding group remain unclassified. This view
    /// does not establish causal readiness or signature admission.
    pub(crate) fn groups(&self) -> &[StagedGroup] {
        &self.groups
    }

    pub(crate) fn has_hash(&self, hash: &ChangeHash) -> bool {
        self.hashes.contains(hash)
    }

    pub(crate) fn has_actor_seq(&self, change: &Change) -> bool {
        let actor_seq = (change.actor_id().clone(), change.seq());
        self.incoming_actor_seqs.contains(&actor_seq)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Change> {
        self.changes.iter()
    }

    /// Remove staged changes at or after an incompatible actor sequence,
    /// together with changes which transitively depend on that branch.
    pub(crate) fn remove_actor_branch_from(&mut self, actor: &ActorId, seq: u64) {
        let mut removed = self
            .changes
            .iter()
            .filter(|change| change.actor_id() == actor && change.seq() >= seq)
            .map(Change::hash)
            .collect::<HashSet<_>>();

        let mut dependents: HashMap<ChangeHash, Vec<ChangeHash>> = HashMap::new();
        for change in &self.changes {
            for dep in change.deps() {
                dependents.entry(*dep).or_default().push(change.hash());
            }
        }

        let mut to_remove = removed.iter().copied().collect::<VecDeque<_>>();
        while let Some(hash) = to_remove.pop_front() {
            if let Some(children) = dependents.remove(&hash) {
                for child in children {
                    if removed.insert(child) {
                        to_remove.push_back(child);
                    }
                }
            }
        }

        self.discard(&removed);
    }

    /// Remove changes that will never be applied, and every group they were
    /// members of. Their dependents stay, unready.
    pub(crate) fn discard(&mut self, removed: &HashSet<ChangeHash>) {
        self.changes.retain(|change| {
            if removed.contains(&change.hash()) {
                self.hashes.remove(&change.hash());
                self.incoming_actor_seqs
                    .remove(&(change.actor_id().clone(), change.seq()));
                false
            } else {
                true
            }
        });

        self.groups
            .retain(|group| !group.members().iter().any(|hash| removed.contains(hash)));
    }

    /// Insert validated contents with known grouping from an internal producer.
    ///
    /// Members may be applied already, held here, or supplied in `batch`. The
    /// batch contains only new unapplied contents, as required by [`Self::extend`].
    /// Level-zero descriptors identify loose changes. Nonzero descriptors keep
    /// their complete fragment membership. Fully applied groups are not retained.
    /// This does not validate canonicality or change causal-readiness policy.
    ///
    /// # Panics
    ///
    /// Asserts before modifying staging if an internally supplied descriptor is
    /// malformed, disagrees with another descriptor for its head, or names a
    /// member unavailable in the document, staging, and batch. Missing external
    /// dependencies are permitted and leave the affected contents causally blocked.
    pub(crate) fn extend_with_fragments<H: HashRetention>(
        &mut self,
        batch: ChangeBatch,
        fragments: impl IntoIterator<Item = Fragment>,
        applied: &ChangeGraph<H>,
    ) {
        let incoming_groups = fragments
            .into_iter()
            .map(StagedGroup::from_fragment)
            .collect::<Vec<_>>();
        {
            let mut by_head: HashMap<ChangeHash, &StagedGroup> = self
                .groups()
                .iter()
                .map(|group| (*group.head(), group))
                .collect();

            for group in &incoming_groups {
                if let Some(existing) = by_head.get(group.head()) {
                    assert!(
                        existing.same_descriptor(group),
                        "inconsistent fragment descriptor for {}",
                        group.head()
                    );
                } else {
                    by_head.insert(*group.head(), group);
                }

                for member in group.members() {
                    assert!(
                        applied.has_change(member)
                            || self.hashes.contains(member)
                            || batch.hashes.contains(member),
                        "fragment {} has unavailable member {}",
                        group.head(),
                        member,
                    )
                }
            }
        }

        self.extend(batch);

        let mut seen = self
            .groups
            .iter()
            .map(|group| *group.head())
            .collect::<HashSet<_>>();
        let waiting = incoming_groups
            .into_iter()
            .filter(|group| !group.is_fully_applied(applied))
            .filter(|group| seen.insert(*group.head()));
        self.groups.extend(waiting);
    }

    pub(crate) fn extend(&mut self, batch: ChangeBatch) {
        for c in batch.changes {
            let incoming_actor_seq = (c.actor_id().clone(), c.seq());
            debug_assert!(!self.incoming_actor_seqs.contains(&incoming_actor_seq));
            debug_assert!(!self.hashes.contains(&c.hash()));
            self.incoming_actor_seqs.insert(incoming_actor_seq);
            self.hashes.insert(c.hash());
            self.changes.push(c);
        }
    }

    /// Remove completed contents and retire fully applied groups.
    ///
    /// Preserves other contents and their order, including dependents of completed
    /// changes. Hashes absent from staging are ignored. The caller establishes
    /// successful application before calling this method and supplies the matching
    /// applied graph.
    ///
    /// Partly applied groups keep their full descriptors. Group retirement uses
    /// the graph, not absence from staging, and also runs when `completed` is empty.
    pub(crate) fn remove_completed<H: HashRetention>(
        &mut self,
        completed: &HashSet<ChangeHash>,
        applied: &ChangeGraph<H>,
    ) {
        let is_completed = |change: &Change| completed.contains(&change.hash());
        if self.changes.iter().all(is_completed) {
            self.changes = Vec::new();
            self.hashes = HashSet::new();
            self.incoming_actor_seqs = HashSet::new();
        } else if !completed.is_empty() {
            self.changes.retain(|change| {
                let hash = change.hash();
                if !completed.contains(&hash) {
                    return true;
                }

                self.hashes.remove(&hash);
                self.incoming_actor_seqs
                    .remove(&(change.actor_id().clone(), change.seq()));
                false
            });
        }

        if !self.groups.is_empty() {
            self.groups.retain(|group| !group.is_fully_applied(applied));
        }
    }
}

/// Causally ready staged changes in application order.
///
/// Construct through [`StagedChanges::prepare`]. Dropping the result has no effect.
/// Keep preparation and application within one document operation. This value
/// does not retain or establish the identity of the consulted graph.
#[derive(Debug)]
pub(crate) struct PreparedChanges<'staged> {
    ordered: Vec<&'staged Change>,
}

impl<'staged> PreparedChanges<'staged> {
    /// Borrow the ready changes in dependency order.
    pub(crate) fn changes(&self) -> &[&'staged Change] {
        &self.ordered
    }
}

struct Preparation<'staged> {
    /// All staged changes, kept in staging order.
    changes: Vec<&'staged Change>,
    /// Dependencies not already applied or emitted, including missing history.
    waiting: Vec<usize>,
    /// When this hash is emitted, which changes move closer to readiness?
    dependents: HashMap<ChangeHash, Vec<usize>>,
    /// Indices into `changes` whose waiting count is zero.
    ready: VecDeque<usize>,
    /// References appended in application order.
    ordered: Vec<&'staged Change>,
}

impl<'staged> Preparation<'staged> {
    fn new<H: HashRetention>(staged: &'staged StagedChanges, applied: &ChangeGraph<H>) -> Self {
        let changes = staged.iter().collect::<Vec<_>>();

        let mut waiting = vec![0; changes.len()];
        let mut dependents: HashMap<ChangeHash, Vec<usize>> = HashMap::new();
        let mut ready = VecDeque::with_capacity(changes.len());
        for (index, change) in changes.iter().enumerate() {
            for dep in change.deps() {
                if !applied.has_change(dep) {
                    // Missing hashes never emit a notification, so their
                    // dependents remain blocked when the ready queue empties.
                    waiting[index] += 1;
                    dependents.entry(*dep).or_default().push(index);
                }
            }
            if waiting[index] == 0 {
                ready.push_back(index);
            }
        }

        let ordered = Vec::with_capacity(changes.len());

        Self {
            changes,
            waiting,
            dependents,
            ready,
            ordered,
        }
    }

    fn step(mut self) -> ControlFlow<PreparedChanges<'staged>, Self> {
        let Some(index) = self.ready.pop_front() else {
            return ControlFlow::Break(self.finish());
        };

        let change = self.changes[index];
        self.ordered.push(change);

        if let Some(dependents) = self.dependents.remove(&change.hash()) {
            for dependent in dependents {
                self.waiting[dependent] -= 1;

                if self.waiting[dependent] == 0 {
                    self.ready.push_back(dependent);
                }
            }
        }

        ControlFlow::Continue(self)
    }

    fn run(mut self) -> PreparedChanges<'staged> {
        loop {
            match self.step() {
                ControlFlow::Continue(next) => self = next,
                ControlFlow::Break(result) => return result,
            }
        }
    }

    fn finish(self) -> PreparedChanges<'staged> {
        PreparedChanges {
            ordered: self.ordered,
        }
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests;
