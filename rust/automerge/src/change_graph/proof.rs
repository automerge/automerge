//! Hash-named views of the graph for signing: canonical fragments at any
//! leveled change, their proof requirements, and published projections.
//!
//! Attested documents retain every change hash, so these return `None` only
//! for changes the graph does not hold.

use std::collections::HashSet;

use crate::admission::{Fragment, HashFragment, NodeFragment};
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
    #[cfg(test)]
    pub(crate) fn heads_at_clock(&self, clock: &SeqClock) -> Vec<ChangeHash> {
        let mut heads: Vec<ChangeHash> = self
            .head_nodes_at_clock(clock)
            .into_iter()
            .map(|t| self.hashes.get(t).expect("signing retains every hash"))
            .collect();
        heads.sort_unstable();
        heads
    }

    /// The changes in `clock` that no other change in it depends on.
    pub(crate) fn head_nodes_at_clock(&self, clock: &SeqClock) -> Vec<NodeIdx> {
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
        tips.iter()
            .enumerate()
            .filter(|(i, t)| {
                !clocks
                    .iter()
                    .enumerate()
                    .any(|(j, c)| j != *i && self.is_covered_by(**t, c))
            })
            .map(|(_, t)| *t)
            .collect()
    }

    /// A node's fragment level; a node whose hash was freed is level 0,
    /// since leveled hashes are always kept.
    pub(crate) fn node_level(&self, node: NodeIdx) -> usize {
        self.hashes.get(node).map_or(0, |h| h.fragment_level())
    }

    /// The canonical fragment `head` ends, whether or not it is cached: for
    /// a level-0 change just the change, bounded by its dependencies.
    pub(crate) fn node_fragment(&self, head: NodeIdx) -> NodeFragment {
        let level = self.node_level(head);
        if level == 0 {
            return Fragment {
                head,
                level,
                boundary: self.parent_slice(head).to_vec(),
                checkpoints: Vec::new(),
                members: vec![head],
            };
        }
        let clock = self.calculate_clock(vec![head]);
        let (boundary, below) = self.fragment_boundary(head, &clock, level);
        let members = self.nodes_between(&below, &clock);
        let checkpoints = members
            .iter()
            .copied()
            .filter(|n| *n != head && self.node_level(*n) > 0)
            .collect();
        Fragment {
            head,
            level,
            boundary,
            checkpoints,
            members,
        }
    }

    /// Each actor's latest member of the fragment `head` ends: the changes
    /// whose signatures prove it, in actor order.
    pub(crate) fn fragment_frontiers(&self, head: NodeIdx) -> Vec<NodeIdx> {
        if self.node_level(head) == 0 {
            return vec![head];
        }
        let clock = self.calculate_clock(vec![head]);
        let (_, below) = self.fragment_boundary(head, &clock, self.node_level(head));
        clock
            .iter()
            .filter_map(|(actor, top)| {
                let top = top?.get();
                let bottom = below.get_for_actor(&actor).map_or(0, |s| s.get());
                (top > bottom).then(|| self.seq_index[actor][top as usize - 1])
            })
            .collect()
    }

    /// # Panics
    ///
    /// If a hash the fragment names was freed.
    pub(crate) fn fragment_hashes(&self, fragment: &NodeFragment) -> HashFragment {
        let hash = |n: &NodeIdx| self.hashes.get(*n).expect("signing retains every hash");
        Fragment {
            head: hash(&fragment.head),
            level: fragment.level,
            boundary: fragment.boundary.iter().map(hash).collect(),
            checkpoints: fragment.checkpoints.iter().map(hash).collect(),
            members: fragment.members.iter().map(hash).collect(),
        }
    }

    pub(crate) fn hash_fragment(&self, head: ChangeHash) -> Option<HashFragment> {
        let node = self.node_by_hash(&head)?;
        Some(self.fragment_hashes(&self.node_fragment(node)))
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

    pub(crate) fn fragment_requirements(&self, head: ChangeHash) -> Option<FragmentRequirements> {
        let frontiers = self.fragment_frontiers(self.node_by_hash(&head)?);
        Some(FragmentRequirements::for_members(
            frontiers.into_iter().map(|n| {
                let (actor, seq) = self.actor_seq(n);
                let hash = self.hashes.get(n).expect("signing retains every hash");
                (actor, u64::from(seq), hash)
            }),
        ))
    }

    /// Every change in the graph by hash.
    pub(crate) fn applied_hash_set(&self) -> HashSet<ChangeHash> {
        self.hashes.iter().map(|(_, h)| h).collect()
    }
}
