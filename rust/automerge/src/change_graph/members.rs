//! Parts of the graph, as a type-5 bundle lists them.

use std::cell::OnceCell;
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::ops::Range;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::clock::SeqClock;
use crate::hash_retention::HashRetention;
use crate::storage::bundle_next::{ChangeWriter, UsedActors};
use crate::ChangeHash;

use super::{ChangeGraph, NodeIdx};

/// A change with at most this many ops is smaller than its hash.
const TINY_CHANGE_OPS: u64 = 8;
/// A reader rehashes a history within both limits in about a millisecond, so
/// a bundle need not name the hashes of its tiny changes.
const REHASHABLE_CHANGES: usize = 500;
const REHASHABLE_OPS: u64 = 5_000;

/// Whether a bundle of a whole history of this size may leave out hashes.
pub(crate) fn is_rehashable(num_changes: usize, num_ops: u64) -> bool {
    num_changes <= REHASHABLE_CHANGES && num_ops <= REHASHABLE_OPS
}

/// Some changes, in the order every peer holding them lists them.
pub(crate) struct Members<'a, H: HashRetention> {
    graph: &'a ChangeGraph<H>,
    /// Ascending.
    nodes: Vec<NodeIdx>,
    /// The members as they are listed and each of `nodes`' place there, unless
    /// that is the order of `nodes`.
    order: Option<(Vec<NodeIdx>, Vec<u32>)>,
    /// What the members depend on besides each other, in the order they name
    /// it.
    external: Vec<NodeIdx>,
    /// Whether each of `nodes` is needed; see [`Members::needed`].
    needed: OnceCell<Vec<bool>>,
}

impl<H: HashRetention> ChangeGraph<H> {
    /// `nodes` must ascend.
    pub(crate) fn members(&self, nodes: impl IntoIterator<Item = NodeIdx>) -> Members<'_, H> {
        let nodes: Vec<_> = nodes.into_iter().collect();
        debug_assert!(nodes.is_sorted_by(|a, b| a < b));
        let mut members = Members::new(self, nodes);
        members.order = members.sort();
        members.find_external();
        members
    }

    /// `order` must list parents first.
    pub(crate) fn members_in_order(&self, order: Vec<NodeIdx>) -> Members<'_, H> {
        let mut nodes = order.clone();
        nodes.sort();
        let mut members = Members::new(self, nodes);
        if order != members.nodes {
            let mut places = vec![0; order.len()];
            for (place, n) in order.iter().enumerate() {
                places[members.index_of(*n).expect("a member")] = place as u32;
            }
            members.order = Some((order, places));
        }
        members.find_external();
        members
    }

    /// The changes under `clock` whose hashes a document needs in order to
    /// extend them, save them and export their fragments.
    pub(super) fn needed_nodes(&self, clock: &SeqClock) -> BTreeSet<NodeIdx> {
        let leveled: BTreeSet<NodeIdx> = self
            .fragment_cache
            .leveled()
            .flat_map(|(_, nodes)| nodes.iter().copied())
            .filter(|n| self.is_covered(*n, clock))
            .collect();
        let in_fragments = self.calculate_clock(leveled.clone());
        let mut needed = leveled;
        for (actor, nodes) in self.seq_index.iter().enumerate() {
            let covered =
                |clock: &SeqClock| clock.get_for_actor(&actor).map_or(0, |seq| seq.get()) as usize;
            let nodes = &nodes[..covered(clock)];
            needed.extend(nodes.last());
            for n in nodes.get(covered(&in_fragments)..).unwrap_or_default() {
                needed.insert(*n);
                needed.extend(self.parents(*n));
            }
        }
        needed.extend(
            self.fragment_cache
                .pinned_nodes(self, |head| self.is_covered(head, clock)),
        );
        needed
    }

    pub(crate) fn is_covered(&self, n: NodeIdx, clock: &SeqClock) -> bool {
        let i = n.0 as usize;
        clock
            .get_for_actor(&self.actors[i].into())
            .is_some_and(|seq| seq.get() >= self.seq[i])
    }
}

impl<'a, H: HashRetention> Members<'a, H> {
    fn new(graph: &'a ChangeGraph<H>, nodes: Vec<NodeIdx>) -> Self {
        Self {
            graph,
            nodes,
            order: None,
            external: Vec::new(),
            needed: OnceCell::new(),
        }
    }

    /// Parents first; then a change's successor by its own actor when
    /// listing it freed one; otherwise the least ready `(actor, seq)`.
    /// Every peer must list them alike, so that equal histories encode to equal
    /// bytes.
    fn sort(&self) -> Option<(Vec<NodeIdx>, Vec<u32>)> {
        let graph = self.graph;
        let nodes = &self.nodes;
        let is_linear = nodes
            .windows(2)
            .all(|pair| graph.parents(pair[1]).any(|p| p == pair[0]));
        if is_linear {
            return None;
        }
        let mut waiting = vec![0u32; nodes.len()];
        // The children of i are at child_ends[i - 1]..child_ends[i].
        let mut child_ends = vec![0u32; nodes.len()];
        let edges = || {
            nodes.iter().enumerate().flat_map(|(i, n)| {
                let parents = graph.parents(*n).filter_map(|p| self.index_of(p));
                parents.map(move |p| (p, i))
            })
        };
        for (p, i) in edges() {
            waiting[i] += 1;
            child_ends[p] += 1;
        }
        let mut sum = 0;
        for end in &mut child_ends {
            let count = *end;
            *end = sum;
            sum += count;
        }
        let mut children = vec![0u32; sum as usize];
        for (p, i) in edges() {
            children[child_ends[p] as usize] = i as u32;
            child_ends[p] += 1;
        }
        let key = |i: usize| {
            let n = nodes[i].0 as usize;
            (usize::from(graph.actors[n]), graph.seq[n], i)
        };
        let is_ready = |i: &usize| waiting[*i] == 0;
        let mut ready: BinaryHeap<_> = (0..nodes.len())
            .filter(is_ready)
            .map(|i| Reverse(key(i)))
            .collect();
        let mut order = Vec::with_capacity(nodes.len());
        let mut places = vec![0; nodes.len()];
        let mut next = None;
        while let Some(i) = next
            .take()
            .or_else(|| ready.pop().map(|Reverse((.., i))| i))
        {
            places[i] = order.len() as u32;
            order.push(nodes[i]);
            let start = i.checked_sub(1).map_or(0, |i| child_ends[i]);
            for child in &children[start as usize..child_ends[i] as usize] {
                let child = *child as usize;
                waiting[child] -= 1;
                if waiting[child] > 0 {
                    continue;
                }
                let mut later = child;
                if key(child).0 == key(i).0 {
                    match next {
                        Some(chosen) if key(chosen) < key(child) => {}
                        chosen => {
                            next = Some(child);
                            match chosen {
                                Some(chosen) => later = chosen,
                                None => continue,
                            }
                        }
                    }
                }
                ready.push(Reverse(key(later)));
            }
        }
        (order != *nodes).then_some((order, places))
    }

    fn find_external(&mut self) {
        let mut seen = FxHashSet::default();
        let mut external = Vec::new();
        for n in self.order() {
            for p in self.graph.parents(*n) {
                if self.index_of(p).is_none() && seen.insert(p) {
                    external.push(p);
                }
            }
        }
        self.external = external;
    }

    pub(crate) fn order(&self) -> &[NodeIdx] {
        match &self.order {
            Some((order, _)) => order,
            None => &self.nodes,
        }
    }

    fn index_of(&self, n: NodeIdx) -> Option<usize> {
        let (first, last) = (self.nodes.first()?.0, self.nodes.last()?.0);
        let is_range = (last - first) as usize == self.nodes.len() - 1;
        match is_range {
            true => (first..=last)
                .contains(&n.0)
                .then(|| (n.0 - first) as usize),
            false => self.nodes.binary_search(&n).ok(),
        }
    }

    fn place(&self, n: NodeIdx) -> Option<usize> {
        let i = self.index_of(n)?;
        let sorted = self.order.as_ref();
        Some(sorted.map_or(i, |(_, places)| places[i] as usize))
    }

    pub(crate) fn len(&self) -> usize {
        self.nodes.len()
    }

    pub(crate) fn nodes(&self) -> &[NodeIdx] {
        &self.nodes
    }

    pub(crate) fn external(&self) -> &[NodeIdx] {
        &self.external
    }

    /// The actor, seq, first op and last op of each member, in the order the
    /// document has them.
    pub(crate) fn op_spans(&self) -> impl Iterator<Item = (usize, u64, u64, u64)> + '_ {
        let graph = self.graph;
        let range = match (self.nodes.first(), self.nodes.last()) {
            (Some(first), Some(last)) => first.0 as usize..last.0 as usize + 1,
            _ => 0..0,
        };
        let mut num_ops = graph.num_ops.iter_range(range);
        self.nodes.iter().map(move |n| {
            let i = n.0 as usize;
            let num_ops = num_ops.nth(i - num_ops.pos()).expect("a node has a count");
            let last = u64::from(graph.max_ops[i]);
            let (actor, seq) = graph.actor_seq(*n);
            (actor, seq, last + 1 - num_ops, last)
        })
    }

    pub(crate) fn write_changes(&self, actors: &mut UsedActors) -> ChangeWriter<'a> {
        let graph = self.graph;
        let mut to = ChangeWriter::default();
        let ranges = node_ranges(self.order());
        let (Some(first), Some(last)) = (self.nodes.first(), self.nodes.last()) else {
            return to;
        };
        let span = first.0 as usize..last.0 as usize + 1;
        // Seeking to a range costs about as much as reading this many rows.
        const SEEK_ROWS: usize = 32;
        if ranges.len() > 1 && ranges.len() * SEEK_ROWS >= span.len() {
            self.write_scattered(span, &mut to);
        } else {
            for range in ranges {
                self.write_range(range, &mut to);
            }
        }

        let external: FxHashMap<_, _> = self.external.iter().zip(self.len()..).collect();
        let mut last_actor = None;
        for n in self.order() {
            let i = n.0 as usize;
            if last_actor.replace(graph.actors[i]) != Some(graph.actors[i]) {
                actors.include(graph.actors[i]);
            }
            to.actor.append(graph.actors[i]);
            to.seq.append(graph.seq[i].into());
            to.max_op.append(graph.max_ops[i].into());
            let deps = graph.parents(*n);
            to.dep_count.append(deps.len() as u32);
            for dep in deps {
                let place = self.place(dep).unwrap_or_else(|| external[&dep]);
                to.deps.append(place as i64);
            }
        }
        to
    }

    fn write_range(&self, range: Range<usize>, to: &mut ChangeWriter<'a>) {
        let graph = self.graph;
        for run in graph.num_ops.iter_range(range.clone()).runs() {
            to.num_ops.append_n(run.value, run.count);
        }
        for timestamp in graph.timestamps.iter_range(range.clone()) {
            to.timestamp.append(timestamp);
        }
        for run in graph.messages.iter_range(range.clone()).runs() {
            to.message.append_n(run.value, run.count);
        }
        let meta = &graph.extra_bytes_meta;
        let bytes = meta.get_prefix(range.start) as usize..meta.get_prefix(range.end) as usize;
        for run in meta.iter_range(range).runs() {
            to.extra_meta.append_n(run.value, run.count);
        }
        to.extra.extend_from_slice(&graph.extra_bytes_raw[bytes]);
    }

    /// Reads the columns once over the members' `span` rather than seeking to
    /// each of many short ranges.
    fn write_scattered(&self, span: Range<usize>, to: &mut ChangeWriter<'a>) {
        let graph = self.graph;
        let num_ops: Vec<_> = graph.num_ops.iter_range(span.clone()).collect();
        let timestamps: Vec<_> = graph.timestamps.iter_range(span.clone()).collect();
        let messages: Vec<_> = graph.messages.iter_range(span.clone()).collect();
        let extra: Vec<_> = graph.extra_bytes_meta.iter_range(span.clone()).collect();
        for n in self.order() {
            let i = n.0 as usize - span.start;
            to.num_ops.append(num_ops[i]);
            to.timestamp.append(timestamps[i]);
            to.message.append(messages[i]);
            to.extra_meta.append(extra[i].value);
            let bytes = extra[i].prefix() as usize..extra[i].total() as usize;
            to.extra.extend_from_slice(&graph.extra_bytes_raw[bytes]);
        }
    }

    /// For each of `nodes`, whether a document that frees the hashes it can do
    /// without must be told this one.
    fn needed(&self) -> Vec<bool> {
        let graph = self.graph;
        let mut needed = vec![false; self.nodes.len()];
        let mut leveled = BTreeSet::new();
        for (i, n) in self.nodes.iter().enumerate() {
            if graph.level(*n) > 0 {
                needed[i] = true;
                leveled.insert(*n);
            }
        }
        let in_fragments = graph.calculate_clock(leveled);
        let mut later_actors = FxHashSet::default();
        let mut last_actor = None;
        for (i, n) in self.nodes.iter().enumerate().rev() {
            let actor = graph.actors[n.0 as usize];
            if last_actor.replace(actor) != Some(actor) && later_actors.insert(actor) {
                needed[i] = true;
            }
            if !graph.is_covered(*n, &in_fragments) {
                needed[i] = true;
                for p in graph.parents(*n).filter_map(|p| self.index_of(p)) {
                    needed[p] = true;
                }
            }
        }
        let is_member = |head| self.index_of(head).is_some();
        for n in graph.fragment_cache.pinned_nodes(graph, is_member) {
            if let Some(i) = self.index_of(n) {
                needed[i] = true;
            }
        }
        #[cfg(feature = "slow_path_assertions")]
        if self.external.is_empty() {
            let clock = graph.calculate_clock(self.nodes.iter().copied().collect());
            let found = std::iter::zip(&self.nodes, &needed);
            let found: BTreeSet<_> = found.filter(|(_, is)| **is).map(|(n, _)| *n).collect();
            assert_eq!(found, graph.needed_nodes(&clock));
        }
        needed
    }

    /// The place and node of each member whose hash a bundle must name, in
    /// order. `rehashable` leaves out tiny changes when a reader can cheaply
    /// rehash them.
    pub(crate) fn named(&self, rehashable: bool) -> Vec<(usize, NodeIdx)> {
        let graph = self.graph;
        let num_ops = |n: &NodeIdx| graph.num_ops.get(n.0 as usize).unwrap_or_default();
        let skip_tiny = rehashable
            && self.external.is_empty()
            && self.len() <= REHASHABLE_CHANGES
            && is_rehashable(self.len(), self.nodes.iter().map(num_ops).sum());

        let mut is_head = vec![true; self.nodes.len()];
        for n in &self.nodes {
            for p in graph.parents(*n).filter_map(|p| self.index_of(p)) {
                is_head[p] = false;
            }
        }
        let needed = self.needed.get_or_init(|| self.needed());
        let is_named = |i: &usize| {
            let n = &self.nodes[*i];
            let is_skipped = || skip_tiny && graph.level(*n) == 0 && num_ops(n) <= TINY_CHANGE_OPS;
            is_head[*i] || (needed[*i] && !is_skipped())
        };
        let places = self.order.as_ref().map(|(_, places)| places);
        let place = |i: usize| places.map_or(i, |places| places[i] as usize);
        let mut named: Vec<_> = (0..self.nodes.len())
            .filter(is_named)
            .map(|i| (place(i), self.nodes[i]))
            .collect();
        named.sort_unstable();
        named
    }
}

fn node_ranges(nodes: &[NodeIdx]) -> Vec<Range<usize>> {
    let mut ranges: Vec<Range<usize>> = Vec::new();
    for n in nodes {
        let i = n.0 as usize;
        match ranges.last_mut() {
            Some(range) if range.end == i => range.end = i + 1,
            _ => ranges.push(i..i + 1),
        }
    }
    ranges
}

impl<H: HashRetention> ChangeGraph<H> {
    /// Panics if the hash was freed and is not in `rebuilt`.
    pub(crate) fn hash_or(
        &self,
        node: NodeIdx,
        rebuilt: &HashMap<NodeIdx, ChangeHash>,
    ) -> ChangeHash {
        let kept = self.hashes.get(node);
        kept.unwrap_or_else(|| rebuilt[&node])
    }
}
