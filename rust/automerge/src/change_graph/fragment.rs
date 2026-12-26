//! Fragment boundaries and their cached causal coverage.

use crate::hash_retention::HashRetention;
use std::borrow::Cow;
use std::ops::RangeBounds;

use crate::actor::{ActorIndexed, ActorRemoval, ActorShift, ActorTable};
use crate::clock::SeqClock;
use crate::signature::FragmentRequirements;
use crate::ChangeHash;

use super::{ChangeGraph, Fragment, NodeIdx};

#[derive(Debug, Clone)]
pub(crate) struct FragmentCache {
    top: SeqClock,
    fragments: Vec<FragmentNode>,
    /// Each actor's changes above level 0, in `seq` order, whether or not a
    /// cached fragment still ends at them.
    leveled: ActorIndexed<Vec<NodeIdx>>,
}

pub(super) struct Candidate {
    fragment: FragmentNode,
    supersede: Vec<usize>,
}

impl FragmentCache {
    pub(super) fn new(actors: &ActorTable) -> Self {
        Self {
            top: SeqClock::new(actors),
            fragments: vec![],
            leveled: ActorIndexed::new(actors),
        }
    }

    /// The nodes whose hashes a document needs to export each cached fragment
    /// whose head passes `include`: its members' parents outside it, and each
    /// actor's last member.
    pub(super) fn pinned_nodes<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        include: impl Fn(NodeIdx) -> bool,
    ) -> Vec<NodeIdx> {
        let mut pinned = Vec::new();
        for fragment in self.fragments.iter().filter(|f| include(f.head)) {
            let boundary = graph.calculate_clock(fragment.deps.iter().copied().collect());
            let covered = |clock: &SeqClock, actor| {
                clock.get_for_actor(&actor).map_or(0, |seq| seq.get()) as usize
            };
            for (actor, nodes) in graph.seq_index.iter().enumerate() {
                let members = covered(&boundary, actor)..covered(&fragment.clock, actor);
                let Some(members) = nodes.get(members) else {
                    continue;
                };
                pinned.extend(members.last());
                pinned.extend(members.iter().flat_map(|m| graph.parents(*m)).filter(|p| {
                    let i = p.0 as usize;
                    covered(&boundary, graph.actors[i].into()) >= graph.seq[i] as usize
                }));
            }
        }
        pinned
    }

    /// Construct an empty clock with the same actor slots as this cache.
    pub(super) fn empty_clock(&self) -> SeqClock {
        self.top.empty_like()
    }

    pub(super) fn insert_actor(&mut self, shift: &ActorShift) {
        self.top.shift_actor(shift);
        for fragment in &mut self.fragments {
            fragment.clock.shift_actor(shift);
        }
        self.leveled.insert(shift, vec![]);
    }

    pub(super) fn remove_actor(&mut self, removal: &ActorRemoval) {
        self.top.remove_actor(removal);
        for fragment in &mut self.fragments {
            fragment.clock.remove_actor(removal);
        }
        self.leveled.remove(removal);
    }

    pub(super) fn leveled(&self) -> impl Iterator<Item = (usize, &[NodeIdx])> {
        self.leveled.iter().map(Vec::as_slice).enumerate()
    }

    pub(super) fn candidate<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        head: NodeIdx,
        level: usize,
    ) -> Candidate {
        debug_assert!(level > 0);
        let mut supersede = vec![];
        let fragment = FragmentNode::new(graph, head, level);
        for (i, cached) in self.fragments.iter().enumerate().rev() {
            // Cache compaction is independent of DAG-derived boundaries.
            if graph.level(cached.head) < level && fragment.clock.covers(&cached.clock) {
                supersede.push(i);
            }
        }
        Candidate {
            fragment,
            supersede,
        }
    }

    pub(super) fn install(&mut self, actor: usize, candidate: Candidate) {
        self.leveled.as_mut_slice()[actor].push(candidate.fragment.head);
        for i in candidate.supersede {
            self.fragments.remove(i);
        }
        SeqClock::merge(&mut self.top, &candidate.fragment.clock);
        self.fragments.push(candidate.fragment);
    }

    fn canonical_at(&self, head: NodeIdx) -> Option<&FragmentNode> {
        assert!(self.fragments.is_sorted_by(|a, b| a.head.0 < b.head.0));
        self.fragments
            .binary_search_by_key(&head, |f| f.head)
            .ok()
            .map(|i| &self.fragments[i])
    }

    fn historical_at<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        head: NodeIdx,
    ) -> Cow<'_, FragmentNode> {
        if let Some(node) = self.canonical_at(head) {
            return Cow::Borrowed(node);
        }
        let level = graph.level(head);
        debug_assert!(level > 0);
        Cow::Owned(FragmentNode::new(graph, head, level))
    }

    pub(crate) fn get_fragment<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        head: ChangeHash,
    ) -> Option<Fragment> {
        let node = *graph.nodes_by_hash.get(&head)?;
        self.canonical_at(node).map(|f| f.export(graph))
    }

    pub(super) fn requirements<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        head: ChangeHash,
    ) -> Option<FragmentRequirements> {
        let node = *graph.nodes_by_hash.get(&head)?;
        Some(self.historical_at(graph, node).requirements(graph))
    }

    pub(super) fn get_historical_fragment<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        head: ChangeHash,
    ) -> Option<Fragment> {
        let node = *graph.nodes_by_hash.get(&head)?;
        Some(self.historical_at(graph, node).export(graph))
    }

    pub(super) fn historical_members_all<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        head: ChangeHash,
        predicate: impl FnMut(ChangeHash) -> bool,
    ) -> bool {
        let Some(&node) = graph.nodes_by_hash.get(&head) else {
            return false;
        };
        let fragment = self.historical_at(graph, node);
        let boundary_clock = graph.calculate_clock(fragment.deps.iter().copied().collect());
        let covered = graph.fragment_content(node, &boundary_clock).all(predicate);
        covered
    }

    pub(crate) fn fragments<'a, H: HashRetention, R: RangeBounds<usize> + 'a>(
        &'a self,
        graph: &'a ChangeGraph<H>,
        levels: R,
    ) -> impl Iterator<Item = Fragment> + 'a {
        self.fragments_matching(graph, levels, |_| true)
    }

    pub(crate) fn fragments_matching<'a, H: HashRetention, R: RangeBounds<usize> + 'a>(
        &'a self,
        graph: &'a ChangeGraph<H>,
        levels: R,
        include: impl Fn(ChangeHash) -> bool + 'a,
    ) -> impl Iterator<Item = Fragment> + 'a {
        let mut loose = levels
            .contains(&0)
            .then(|| self.loose_fragments(graph))
            .into_iter()
            .flatten();
        let mut cached = self.fragments.iter().rev();
        std::iter::from_fn(move || {
            // Selection must not prune traversal to a rejected head's ancestors.
            for fragment in loose.by_ref() {
                if include(fragment.head) {
                    return Some(fragment);
                }
            }
            for fragment in cached.by_ref() {
                let head = graph.hash(fragment.head);
                if levels.contains(&head.fragment_level()) && include(head) {
                    return Some(fragment.export(graph));
                }
            }
            None
        })
    }

    fn loose_fragments<'a, H: HashRetention>(
        &'a self,
        graph: &'a ChangeGraph<H>,
    ) -> impl Iterator<Item = Fragment> + 'a {
        let nodes = graph
            .heads()
            .filter_map(|h| graph.nodes_by_hash.get(&h).copied())
            .filter(|n| !self.covers(graph, *n));
        graph
            .bfs_until_clock(nodes, &self.top)
            .filter_map(|n| graph.loose_commit(n))
    }

    pub(super) fn covers<H: HashRetention>(&self, graph: &ChangeGraph<H>, n: NodeIdx) -> bool {
        graph.is_covered(n, &self.top)
    }
}

#[derive(Debug, PartialEq, Clone)]
struct FragmentNode {
    head: NodeIdx,
    deps: Vec<NodeIdx>,
    clock: SeqClock,
}

impl FragmentNode {
    fn new<H: HashRetention>(graph: &ChangeGraph<H>, head: NodeIdx, level: usize) -> Self {
        let clock = graph.calculate_clock([head].into());
        let deps = graph.fragment_boundary(head, &clock, level);
        Self { head, deps, clock }
    }

    fn requirements<H: HashRetention>(&self, graph: &ChangeGraph<H>) -> FragmentRequirements {
        let boundary = graph.calculate_clock(self.deps.iter().copied().collect());
        // A fragment is its head's causal past minus its boundary's causal past.
        // Linear actor chains make each nonempty difference an actor interval.
        // Its maximum is sufficient; no member contents need reconstructing.
        FragmentRequirements::for_members(graph.seq_index.iter().enumerate().filter_map(
            |(actor, nodes)| {
                let seq = self.clock.get_for_actor(&actor)?;
                if Some(seq) <= boundary.get_for_actor(&actor) {
                    return None;
                }
                let hash = graph.hash(nodes[seq.get() as usize - 1]);
                Some((actor, u64::from(seq.get()), hash))
            },
        ))
    }

    fn export<H: HashRetention>(&self, graph: &ChangeGraph<H>) -> Fragment {
        export_fragment(graph, self.head, &self.deps)
    }
}

#[inline(never)]
fn export_fragment<H: HashRetention>(
    graph: &ChangeGraph<H>,
    head_node: NodeIdx,
    deps: &[NodeIdx],
) -> Fragment {
    let head = graph.hash(head_node);
    let level = head.fragment_level();
    let boundary = deps.iter().map(|d| graph.hash(*d)).collect();
    let clock = graph.calculate_clock(deps.iter().copied().collect());
    let members: Vec<_> = graph.fragment_content(head_node, &clock).collect();
    let checkpoints = members
        .iter()
        .copied()
        .filter(|h| *h != head && h.fragment_level() > 0)
        .collect();
    Fragment {
        head,
        level,
        boundary,
        checkpoints,
        members,
    }
}
