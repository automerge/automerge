//! Hash-named views of the graph for signing: canonical fragments at any
//! leveled change, their proof requirements, and published projections.
//!
//! Attested documents retain every change hash, so these return `None` only
//! for changes the graph does not hold.

use std::collections::HashSet;

use crate::admission::HashFragment;
use crate::clock::SeqClock;
use crate::hash_retention::HashRetention;
use crate::signature::FragmentRequirements;
use crate::ChangeHash;

use super::{ChangeGraph, NodeIdx};

impl<H: HashRetention> ChangeGraph<H> {
    /// Whether the graph holds the change with exactly this hash.
    pub(crate) fn contains_hash(&self, hash: &ChangeHash) -> bool {
        self.nodes_by_hash.contains_key(hash)
    }

    pub(crate) fn actor_seq_for_hash(&self, hash: &ChangeHash) -> Option<(usize, u32)> {
        let node = self.node_by_hash(hash)?;
        Some(self.actor_seq(node))
    }

    /// Application order of the change, later changes ranking higher.
    pub(crate) fn node_rank(&self, hash: &ChangeHash) -> Option<u32> {
        self.node_by_hash(hash).map(|n| n.0)
    }

    pub(crate) fn hash_for_actor_seq(&self, actor: usize, seq: u32) -> Option<ChangeHash> {
        let node = *self
            .seq_index
            .get(actor)?
            .get((seq as usize).checked_sub(1)?)?;
        self.hashes.get(node)
    }

    /// The dependency hashes of `hash`.
    ///
    /// # Panics
    ///
    /// If a dependency's hash was freed.
    pub(crate) fn dep_hashes(&self, hash: &ChangeHash) -> Vec<ChangeHash> {
        let Some(node) = self.node_by_hash(hash) else {
            return Vec::new();
        };
        self.parent_slice(node)
            .iter()
            .map(|p| self.hashes.get(*p).expect("signing retains every hash"))
            .collect()
    }

    /// Hashes of the changes in `clock` that no other change in it depends on.
    pub(crate) fn heads_at_clock(&self, clock: &SeqClock) -> Vec<ChangeHash> {
        let tips: Vec<NodeIdx> = clock
            .iter()
            .filter_map(|(actor, seq)| {
                let seq = seq?.get() as usize;
                self.seq_index.get(actor)?.get(seq - 1).copied()
            })
            .collect();
        let clocks: Vec<SeqClock> = tips
            .iter()
            .map(|t| self.calculate_clock(vec![*t]))
            .collect();
        let mut heads: Vec<ChangeHash> = tips
            .iter()
            .enumerate()
            .filter(|(i, t)| {
                !clocks
                    .iter()
                    .enumerate()
                    .any(|(j, c)| j != *i && self.is_covered_by(**t, c))
            })
            .map(|(_, t)| self.hashes.get(*t).expect("signing retains every hash"))
            .collect();
        heads.sort_unstable();
        heads
    }

    /// The canonical fragment `head` ends, whether or not it is cached: for
    /// a level-0 change just the change, bounded by its dependencies.
    pub(crate) fn hash_fragment(&self, head: ChangeHash) -> Option<HashFragment> {
        let node = self.node_by_hash(&head)?;
        let hash = |n: NodeIdx| self.hashes.get(n).expect("signing retains every hash");
        let level = head.fragment_level();
        if level == 0 {
            return Some(HashFragment {
                head,
                level,
                boundary: self.parent_slice(node).iter().map(|p| hash(*p)).collect(),
                checkpoints: Vec::new(),
                members: vec![head],
            });
        }
        let clock = self.calculate_clock(vec![node]);
        let (deps, boundary) = self.fragment_boundary(node, &clock, level);
        let members = self.nodes_between(&boundary, &clock);
        let checkpoints = members
            .iter()
            .map(|n| hash(*n))
            .filter(|h| *h != head && h.fragment_level() > 0)
            .collect();
        Some(HashFragment {
            head,
            level,
            boundary: deps.into_iter().map(hash).collect(),
            checkpoints,
            members: members.into_iter().map(hash).collect(),
        })
    }

    /// Nodes `upper` covers and `lower` does not.
    fn nodes_between(&self, lower: &SeqClock, upper: &SeqClock) -> Vec<NodeIdx> {
        let mut nodes = Vec::new();
        for (actor, top) in upper.iter() {
            let Some(top) = top else { continue };
            let bottom = lower.get_for_actor(&actor).map_or(0, |s| s.get());
            let chain = &self.seq_index[actor];
            nodes.extend_from_slice(&chain[bottom as usize..top.get() as usize]);
        }
        nodes
    }

    /// Each actor's latest member of the fragment `head` ends: the changes
    /// whose signatures prove it.
    pub(crate) fn fragment_requirements(&self, head: ChangeHash) -> Option<FragmentRequirements> {
        let fragment = self.hash_fragment(head)?;
        Some(FragmentRequirements::for_members(
            fragment.members.iter().map(|h| {
                let (actor, seq) = self.actor_seq_for_hash(h).expect("member is in the graph");
                (actor, u64::from(seq), *h)
            }),
        ))
    }

    /// Whether `predicate` holds for every member of the fragment `head` ends.
    pub(crate) fn fragment_members_all(
        &self,
        head: ChangeHash,
        predicate: impl FnMut(&ChangeHash) -> bool,
    ) -> bool {
        self.hash_fragment(head)
            .is_some_and(|f| f.members.iter().all(predicate))
    }

    /// Every change in the graph by hash.
    pub(crate) fn applied_hash_set(&self) -> HashSet<ChangeHash> {
        self.hashes.iter().map(|(_, h)| h).collect()
    }
}
