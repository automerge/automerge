//! Signature readiness tracking and outgoing fragment cover selection.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

use crate::admission::NodeFragment;
use crate::change_graph::{ChangeGraph, NodeIdx};
use crate::hash_retention::HashRetention;

#[derive(Debug, Clone)]
#[cfg_attr(test, derive(PartialEq, Eq))]
struct CandidateFrontiers {
    required: Vec<NodeIdx>,
    missing: HashSet<NodeIdx>,
}

/// Tracker for which hard-head fragments have their required frontier signatures.
#[derive(Debug, Clone, Default)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub(super) struct FragmentReadiness {
    /// For each registered fragment head, its fixed required frontiers and remaining missing subset.
    candidates_by_head: HashMap<NodeIdx, CandidateFrontiers>,
    /// Reverse index from each unsigned frontier to the fragment heads waiting on it.
    heads_waiting_for_frontier: HashMap<NodeIdx, HashSet<NodeIdx>>,
}

impl FragmentReadiness {
    /// Register a newly applied hard head without scanning existing candidates.
    pub(super) fn register(
        &mut self,
        graph: &ChangeGraph<impl HashRetention>,
        head: NodeIdx,
        mut has_signature: impl FnMut(NodeIdx) -> bool,
    ) {
        if graph.node_level(head) == 0 || self.candidates_by_head.contains_key(&head) {
            return;
        }
        let required = graph.fragment_frontiers(head);
        let mut missing = HashSet::new();
        for &frontier in &required {
            if !has_signature(frontier) {
                self.heads_waiting_for_frontier
                    .entry(frontier)
                    .or_default()
                    .insert(head);
                missing.insert(frontier);
            }
        }
        self.candidates_by_head
            .insert(head, CandidateFrontiers { required, missing });
    }

    fn forget(&mut self, head: &NodeIdx) {
        if let Some(candidate) = self.candidates_by_head.remove(head) {
            for frontier in candidate.missing {
                let heads = self.heads_waiting_for_frontier.get_mut(&frontier).unwrap();
                heads.remove(head);
                if heads.is_empty() {
                    self.heads_waiting_for_frontier.remove(&frontier);
                }
            }
        }
    }

    /// Forget candidates whose complete membership is represented by the
    /// *published* proved cover, returning that cover's member set.
    ///
    /// A candidate that is merely signature-ready may still be exportable, but
    /// it cannot retire an older candidate: only a cover whose every member has
    /// been published (per `is_published`) counts as a replacement. Callers
    /// invoke this on every reclamation pass, so publication-only progress (no
    /// new evidence) still prunes.
    pub(super) fn prune_covered(
        &mut self,
        graph: &ChangeGraph<impl HashRetention>,
        is_published: impl FnMut(NodeIdx) -> bool,
    ) -> HashSet<NodeIdx> {
        let (selected, represented) =
            OutgoingSelection::new(graph, self).select_cover(is_published);
        let selected_heads: HashSet<_> = selected.iter().map(|fragment| fragment.head).collect();
        let obsolete: Vec<_> = self
            .candidates_by_head
            .keys()
            .filter(|head| represented.contains(head) && !selected_heads.contains(head))
            .filter(|head| {
                graph
                    .node_fragment(**head)
                    .members
                    .iter()
                    .all(|member| represented.contains(member))
            })
            .copied()
            .collect();
        for head in obsolete {
            self.forget(&head);
        }
        represented
    }

    /// Every required frontier across all currently registered candidates.
    pub(super) fn required_frontiers(&self) -> impl Iterator<Item = &NodeIdx> {
        self.candidates_by_head
            .values()
            .flat_map(|candidate| candidate.required.iter())
    }

    /// Record first eligible evidence for `frontier`.
    pub(super) fn signature_added(&mut self, frontier: NodeIdx) {
        if let Some(heads) = self.heads_waiting_for_frontier.remove(&frontier) {
            for head in heads {
                let candidate = self.candidates_by_head.get_mut(&head).unwrap();
                let removed = candidate.missing.remove(&frontier);
                debug_assert!(removed);
            }
        }
    }

    pub(super) fn is_ready(&self, head: &NodeIdx) -> bool {
        self.candidates_by_head
            .get(head)
            .is_some_and(|c| c.missing.is_empty())
    }

    #[cfg(test)]
    pub(super) fn from_graph(
        graph: &ChangeGraph<impl HashRetention>,
        mut has_signature: impl FnMut(NodeIdx) -> bool,
    ) -> Self {
        let mut readiness = Self::default();
        for head in 0..graph.len() {
            readiness.register(graph, NodeIdx(head as u32), &mut has_signature);
        }
        readiness
    }
}

/// Select an independently proved outgoing cover (newest to oldest) without
/// mutating structural fragment decomposition.
pub(super) struct OutgoingSelection<'a, H: HashRetention> {
    graph: &'a ChangeGraph<H>,
    readiness: &'a FragmentReadiness,
}

impl<'a, H: HashRetention> OutgoingSelection<'a, H> {
    pub(super) fn new(graph: &'a ChangeGraph<H>, readiness: &'a FragmentReadiness) -> Self {
        Self { graph, readiness }
    }

    fn select_cover(
        &self,
        mut eligible: impl FnMut(NodeIdx) -> bool,
    ) -> (Vec<NodeFragment>, HashSet<NodeIdx>) {
        let mut candidates: Vec<_> = self.readiness.candidates_by_head.keys().copied().collect();
        candidates.sort_unstable_by_key(|head| Reverse(*head));
        let mut selected = Vec::new();
        let mut represented = HashSet::new();
        for head in candidates {
            if !self.readiness.is_ready(&head) || !eligible(head) {
                continue;
            }
            let fragment = self.graph.node_fragment(head);
            if fragment.members.iter().any(|n| !represented.contains(n)) {
                represented.extend(fragment.members.iter().copied());
                selected.push(fragment);
            }
        }
        (selected, represented)
    }

    /// Collect a proved cover within an eligibility boundary, starting from its
    /// heads. Filtering precedes cover selection, preserving published fallbacks.
    pub(super) fn collect_from(
        &self,
        heads: impl IntoIterator<Item = NodeIdx>,
        mut eligible: impl FnMut(NodeIdx) -> bool,
        mut has_signature: impl FnMut(NodeIdx) -> bool,
    ) -> Vec<NodeFragment> {
        let (mut result, represented) = self.select_cover(&mut eligible);
        let mut pending: BinaryHeap<NodeIdx> = heads
            .into_iter()
            .chain(
                result
                    .iter()
                    .flat_map(|fragment| fragment.boundary.iter().copied()),
            )
            .collect();
        let mut visited = HashSet::new();
        while let Some(node) = pending.pop() {
            if !eligible(node) || represented.contains(&node) || !visited.insert(node) {
                continue;
            }
            pending.extend(self.graph.parent_slice(node).iter().copied());
            if self.graph.node_level(node) == 0 && has_signature(node) {
                result.push(self.graph.node_fragment(node));
            }
        }
        result.sort_unstable_by_key(|fragment| Reverse(fragment.head));
        result
    }
}
