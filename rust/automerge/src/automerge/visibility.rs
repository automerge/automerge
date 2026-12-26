//! The [`FrontierVisibility`] that is derived from a [`WriteFrontier`].

use crate::hash_retention::HashRetention;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;

use super::view::Mask;
use crate::actor::{ActorRemoval, ActorShift, ActorTable};
use crate::author::Authors;
use crate::change_graph::{ChangeGraph, FreshActor};
use crate::clock::{Clock, SeqClock};
use crate::types::OpId;
use crate::write_frontier::WriteFrontier;
use crate::ChangeHash;

/// The visibility derived from a write-frontier policy.
#[derive(Clone, Debug)]
pub(super) struct FrontierVisibility<N = ChangeHash> {
    /// When `mask` is `None`, this implies that there is no write-frontier.
    pub(super) mask: Option<Mask>,
    /// Boundaries referenced by the policy and absent from the graph.
    pub(super) pending: HashSet<N>,
}

impl<N: Ord + Hash + Clone> FrontierVisibility<N> {
    /// Derive the visibility for `policy` over the document's graph and
    /// authors. For each author and heads pair in the policy:
    ///
    /// - Derive a clock from the known heads. Missing heads are added to
    ///   [`FrontierVisibility::pending`]; learning them can expand the clock,
    ///   but cannot invalidate the history included by a known head.
    /// - The bound is the max op of the actor's change at the known boundary
    ///   sequence number, or `0` when the actor has no change at or before
    ///   any known head, i.e. it has no visible ops.
    /// - Actors of unmasked authors are unrestricted.
    #[inline(never)]
    pub(super) fn new<H: HashRetention<Name = N>>(
        policy: &WriteFrontier<N>,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        actors: &ActorTable,
    ) -> Self {
        if policy.is_empty() {
            return Self {
                mask: None,
                pending: HashSet::new(),
            };
        }
        let mut pending = HashSet::new();
        let mut bounds = vec![u32::MAX; actors.len()];
        // Authors are commonly bounded at the same heads ("revoke these
        // authors as of now"), and the clock at a set of heads is a graph
        // traversal, so compute each distinct set once.
        let mut clocks: HashMap<&[N], SeqClock> = HashMap::new();
        for (author, heads) in policy.get_write_frontier() {
            pending.extend(
                heads
                    .iter()
                    .filter(|head| H::find(graph, actors, head).is_none())
                    .cloned(),
            );
            let clock = clocks
                .entry(heads.as_slice())
                .or_insert_with(|| graph.calculate_clock(graph.nodes_named(heads, actors)));
            for actor in authors.get_actors_for_author(author) {
                bounds[actor] = match clock.get_for_actor(&actor) {
                    // A seq the graph handed out always names a change, so
                    // the translation cannot miss; 0 is unreachable here
                    // but hides rather than reveals.
                    Some(seq) => graph.max_op_for_seq(actor, seq).unwrap_or(0),
                    // No change at or before a known head: nothing visible.
                    None => 0,
                };
            }
        }
        let mask = Mask::new(Clock::from_actor_fn(actors, |actor| bounds[actor]));
        Self {
            mask: Some(mask),
            pending,
        }
    }

    /// Refresh derived visibility and report whether the mask changed.
    ///
    /// Derive using [`FrontierVisibility::new`] and replace both the mask and
    /// pending boundary hashes, even when the mask compares equal. The return
    /// value concerns only the mask, not pending-boundary bookkeeping.
    pub(super) fn refresh<H: HashRetention<Name = N>>(
        &mut self,
        policy: &WriteFrontier<N>,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        actors: &ActorTable,
    ) -> bool {
        let new = Self::new(policy, graph, authors, actors);
        let changed = self.mask() != new.mask();
        *self = new;
        changed
    }

    pub(super) fn mask(&self) -> Option<&Mask> {
        self.mask.as_ref()
    }

    pub(super) fn hides(&self, id: &OpId) -> bool {
        self.mask.as_ref().is_some_and(|m| m.hides(id))
    }

    pub(super) fn insert_actor(&mut self, shift: &ActorShift) {
        if let Some(mask) = self.mask.as_mut() {
            mask.insert_actor(shift);
        }
    }

    pub(super) fn remove_actor(&mut self, removal: &ActorRemoval) {
        if let Some(mask) = self.mask.as_mut() {
            mask.remove_actor(removal);
        }
    }

    /// If there is a [`Mask`], then mutate it with
    /// [`Mask::set_fresh_bound_masked`].
    pub(super) fn bound_masked_actor(&mut self, actor: &FreshActor) {
        if let Some(mask) = self.mask.as_mut() {
            mask.set_fresh_bound_masked(actor);
        }
    }

    pub(super) fn is_pending(&self, name: &N) -> bool {
        self.pending.contains(name)
    }

    pub(super) fn pending(&self) -> impl Iterator<Item = &N> {
        self.pending.iter()
    }
}

#[cfg(test)]
mod tests {
    //! Unit and lockstep tests for [`FrontierVisibility::new`], driven with
    //! real change graphs built through [`AutoCommit`]: the expected bounds
    //! are computed independently from the generated commit history (the max op
    //! counter of the change at the boundary), never by calling the graph's own
    //! clock translation.

    use super::FrontierVisibility;
    use crate::automerge::view::Mask;
    use crate::clock::Clock;
    use crate::transaction::Transactable;
    use crate::write_frontier::WriteFrontier;
    use crate::{Author, AutoCommit, ChangeHash, ROOT};
    use proptest::prelude::*;
    use std::collections::{HashMap, HashSet};

    /// The [`Author`] for author number `n` (a one-byte identity).
    fn author(n: usize) -> Author<'static> {
        Author::from(vec![n as u8 + 1])
    }

    /// A hash that no generated change can plausibly collide with.
    fn unknown_hash(n: u8) -> ChangeHash {
        ChangeHash([n; 32])
    }

    /// A document built from real commits: author `a`'s changes are
    /// contiguous, so each author maps to exactly one actor.
    struct Built {
        doc: AutoCommit,
        /// Per commit, in order: (author number, change hash, max op).
        commits: Vec<(usize, ChangeHash, u32)>,
    }

    /// Commit `counts[a]` single-op changes for each author `a`, in order.
    fn build(counts: &[usize]) -> Built {
        let mut doc = AutoCommit::new();
        let mut commits = Vec::new();
        let mut value = 0i64;
        for (a, &n) in counts.iter().enumerate() {
            doc = doc.fork_with_author(Some(author(a))).unwrap();
            for _ in 0..n {
                value += 1;
                doc.put(ROOT, "k", value).unwrap();
                doc.commit();
                let hash = doc.get_heads()[0];
                let max_op = doc.document().change_graph.max_op() as u32;
                commits.push((a, hash, max_op));
            }
        }
        Built { doc, commits }
    }

    impl Built {
        /// The single actor index of author `a` (commits are contiguous).
        fn actor_of(&mut self, a: usize) -> usize {
            let actors: Vec<usize> = self
                .doc
                .document()
                .authors
                .get_actors_for_author(&author(a))
                .collect();
            assert_eq!(actors.len(), 1, "one actor per author by construction");
            actors[0]
        }

        /// Run [`derive`] over the real graph with the given policy.
        fn frontier_visibility(&mut self, policy: &WriteFrontier) -> FrontierVisibility {
            let doc = self.doc.document();
            FrontierVisibility::new(policy, &doc.change_graph, &doc.authors, doc.actors())
        }

        fn num_actors(&mut self) -> usize {
            self.doc.document().actors().len()
        }
    }

    fn policy(entries: Vec<(usize, Vec<ChangeHash>)>) -> WriteFrontier {
        WriteFrontier::from(
            entries
                .into_iter()
                .map(|(a, heads)| (author(a), heads))
                .collect::<HashMap<_, _>>(),
        )
    }

    /// A known single-head boundary bounds the author's actor at the
    /// boundary change's max op; other authors stay unrestricted.
    #[test]
    fn known_boundary_bounds_actor_at_the_changes_max_op() {
        let mut built = build(&[3, 1]);
        let (_, c2, c2_max_op) = built.commits[1];
        let derived = built.frontier_visibility(&policy(vec![(0, vec![c2])]));
        let mut expected = vec![u32::MAX; built.num_actors()];
        expected[built.actor_of(0)] = c2_max_op;
        assert_eq!(
            derived.mask,
            Some(Mask::new(Clock::from_counters(
                expected.into_iter().map(Some)
            )))
        );
        assert!(derived.pending.is_empty());
    }

    /// A boundary head missing from the graph hides the author entirely
    /// and is reported as pending.
    #[test]
    fn unknown_boundary_hides_author_and_is_pending() {
        let mut built = build(&[3, 1]);
        let unknown = unknown_hash(0xEE);
        let derived = built.frontier_visibility(&policy(vec![(0, vec![unknown])]));
        let mut expected = vec![u32::MAX; built.num_actors()];
        expected[built.actor_of(0)] = 0;
        assert_eq!(
            derived.mask,
            Some(Mask::new(Clock::from_counters(
                expected.into_iter().map(Some)
            )))
        );
        assert_eq!(derived.pending, HashSet::from([unknown]));
    }

    /// Partially known heads reveal only the author's known boundary history.
    #[test]
    fn partially_unknown_heads_bound_author_at_known_heads() {
        let mut built = build(&[3, 1]);
        let (_, c2, c2_max_op) = built.commits[1];
        let unknown = unknown_hash(0xEE);
        let derived = built.frontier_visibility(&policy(vec![(0, vec![c2, unknown])]));
        let mut expected = vec![u32::MAX; built.num_actors()];
        expected[built.actor_of(0)] = c2_max_op;
        assert_eq!(
            derived.mask,
            Some(Mask::new(Clock::from_counters(
                expected.into_iter().map(Some)
            )))
        );
        assert_eq!(derived.pending, HashSet::from([unknown]));
    }

    /// No write-frontier means no mask and nothing pending.
    #[test]
    fn empty_policy_derives_no_mask() {
        let mut built = build(&[3, 1]);
        let derived = built.frontier_visibility(&WriteFrontier::new());
        assert_eq!(derived.mask, None);
        assert!(derived.pending.is_empty());
    }

    /// A masked author with no actors contributes no entry, but the
    /// mask is still `Some` when another author is masked.
    #[test]
    fn author_without_actors_contributes_no_entry() {
        let mut built = build(&[3, 1]);
        let (_, c2, c2_max_op) = built.commits[1];
        let derived = built.frontier_visibility(&policy(vec![(0, vec![c2]), (7, vec![c2])]));
        let mut expected = vec![u32::MAX; built.num_actors()];
        expected[built.actor_of(0)] = c2_max_op;
        assert_eq!(
            derived.mask,
            Some(Mask::new(Clock::from_counters(
                expected.into_iter().map(Some)
            )))
        );
        assert!(derived.pending.is_empty());
    }

    /// Registering a masked author's fresh actor leaves the mask equal to a
    /// full derivation.
    #[test]
    fn registering_a_masked_authors_fresh_actor_matches_a_full_derivation() {
        let mut built = build(&[3, 1]);
        let (_, c2, _) = built.commits[1];
        built.doc.mask_author(author(0), &[c2]);
        built.doc.mask_author(author(5), &[c2]);

        built.doc = built.doc.fork_with_author(Some(author(5))).unwrap();
        built.doc.put(ROOT, "k", 99).unwrap();
        built.doc.commit();

        let doc = built.doc.document();
        let derived = FrontierVisibility::new(
            &doc.write_frontier,
            &doc.change_graph,
            &doc.authors,
            doc.actors(),
        );
        assert_eq!(doc.mask(), derived.mask());
    }

    /// Registering actors in bulk leaves the mask equal to a full derivation.
    #[test]
    fn bulk_registration_matches_a_full_derivation() {
        let mut built = build(&[2]);
        let (_, c1, _) = built.commits[0];
        built.doc.mask_author(author(1), &[c1]);

        // Author 1 is masked, author 2 is not.
        let mut remote = built.doc.fork();
        for a in [1usize, 2] {
            remote = remote.fork_with_author(Some(author(a))).unwrap();
            remote.put(ROOT, "k", a as i64).unwrap();
            remote.commit();
        }
        let heads = built.doc.get_heads();
        let changes: Vec<_> = remote.get_changes(&heads);
        built.doc.apply_changes(changes).unwrap();

        let doc = built.doc.document();
        let derived = FrontierVisibility::new(
            &doc.write_frontier,
            &doc.change_graph,
            &doc.authors,
            doc.actors(),
        );
        assert_eq!(doc.mask(), derived.mask());
    }

    /// Registration does not clear a pending boundary.
    #[test]
    fn registering_an_actor_preserves_pending() {
        let mut built = build(&[2]);
        let unknown = unknown_hash(0xEE);
        built.doc.mask_author(author(0), &[unknown]);
        built.doc.mask_author(author(5), &[unknown]);
        assert!(built.doc.document().visibility.is_pending(&unknown));

        built.doc = built.doc.fork_with_author(Some(author(5))).unwrap();
        built.doc.put(ROOT, "k", 1).unwrap();
        built.doc.commit();

        assert!(
            built.doc.document().visibility.is_pending(&unknown),
            "registration dropped a pending boundary"
        );
    }

    /// One boundary head in a generated policy: either a known commit
    /// (by index into the linear history) or a hash absent from the graph.
    #[derive(Debug, Clone)]
    enum Head {
        Known(usize),
        Unknown(u8),
    }

    fn gen_heads() -> impl Strategy<Value = Vec<Head>> {
        proptest::collection::vec(
            prop_oneof![
                any::<usize>().prop_map(Head::Known),
                (0..8u8).prop_map(Head::Unknown),
            ],
            1..=2,
        )
    }

    /// 2–3 authors × 1–4 changes each, plus a per-author optional boundary.
    fn gen_case() -> impl Strategy<Value = (Vec<usize>, Vec<Option<Vec<Head>>>)> {
        proptest::collection::vec(1..=4usize, 2..=3).prop_flat_map(|counts| {
            let n = counts.len();
            (
                Just(counts),
                proptest::collection::vec(proptest::option::of(gen_heads()), n),
            )
        })
    }

    proptest! {
        /// Lockstep over real graphs: the expected bound for a masked
        /// author is the max op of their last change at or before a known
        /// boundary head (the history is linear, so a multi-head boundary
        /// reduces to its latest known commit), or 0 when they have none;
        /// unmasked authors are unrestricted.
        #[test]
        fn lockstep_matches_generated_history((counts, boundaries) in gen_case()) {
            let mut built = build(&counts);
            let mut map = HashMap::new();
            let mut expected_pending = HashSet::new();
            let mut expected_bounds: HashMap<usize, u32> = HashMap::new();
            for (a, heads) in boundaries.iter().enumerate() {
                let Some(heads) = heads else { continue };
                let mut resolved = Vec::new();
                let mut boundary_idx = None;
                for head in heads {
                    match head {
                        Head::Known(i) => {
                            let i = i % built.commits.len();
                            resolved.push(built.commits[i].1);
                            boundary_idx =
                                Some(boundary_idx.map_or(i, |b: usize| b.max(i)));
                        }
                        Head::Unknown(n) => {
                            let hash = unknown_hash(*n);
                            resolved.push(hash);
                            expected_pending.insert(hash);
                        }
                    }
                }
                // The last change by `a` at or before any known head.
                let bound = boundary_idx
                    .and_then(|idx| {
                        built.commits[..=idx]
                            .iter()
                            .rev()
                            .find(|(ca, _, _)| *ca == a)
                    })
                    .map(|(_, _, max_op)| *max_op)
                    .unwrap_or(0);
                expected_bounds.insert(a, bound);
                map.insert(author(a), resolved);
            }

            let is_empty = map.is_empty();
            let derived = built.frontier_visibility(&WriteFrontier::from(map));
            if is_empty {
                prop_assert_eq!(derived.mask, None);
                prop_assert!(derived.pending.is_empty());
            } else {
                let mut expected = vec![u32::MAX; built.num_actors()];
                for (a, bound) in expected_bounds {
                    expected[built.actor_of(a)] = bound;
                }
                prop_assert_eq!(derived.mask, Some(Mask::new(Clock::from_counters(expected.into_iter().map(Some)))));
                prop_assert_eq!(derived.pending, expected_pending);
            }
        }
    }
}
