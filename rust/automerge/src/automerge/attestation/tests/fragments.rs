//! Outgoing fragment readiness, candidate/signature GC, and proof-bearing export tests.

use std::collections::{BTreeMap, HashSet};

use itertools::Itertools;

use super::super::has_signature;
use super::super::readiness::FragmentReadiness;
use super::*;
use crate::admission::HashFragment;
use crate::signature::error::AttestationError;
use crate::storage::signatures::HashEntries;
use crate::{AutomergeError, Change, Fragment, FragmentMeta, LoadedGroup};

fn document() -> (Automerge, SigningKey) {
    let k = key(7);
    let doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    (doc, k)
}

/// Commit `put(ROOT, prop, value)` onto `heads` at an exact `time`.
///
/// Used for the level-2 fixtures, whose commit times were precomputed; the
/// level search in [`super::append_at_level`] is impractically slow there.
#[cfg(not(feature = "small_fragments"))]
fn commit_with_time(
    doc: &mut Automerge,
    heads: Option<&[ChangeHash]>,
    prop: &str,
    value: i64,
    time: i64,
) -> ChangeHash {
    let mut tx = match heads {
        Some(heads) => doc.transaction_at(heads).unwrap(),
        None => doc.transaction(),
    };
    tx.put(ROOT, prop, value).unwrap();
    tx.commit_with(CommitOptions::default().with_time(time))
        .unwrap()
}

/// `meta` with its member, boundary and checkpoint sets in a fixed order.
fn normalized(meta: &FragmentMeta) -> FragmentMeta {
    let mut meta = meta.clone();
    meta.members.sort_unstable();
    meta.boundary.sort_unstable();
    meta.checkpoints.sort_unstable();
    meta
}

fn meta_of(fragment: &HashFragment) -> FragmentMeta {
    normalized(&FragmentMeta {
        head: fragment.head,
        level: fragment.level,
        boundary: fragment.boundary.clone(),
        checkpoints: fragment.checkpoints.clone(),
        members: fragment.members.clone(),
    })
}

fn metas(fragments: &[Fragment]) -> Vec<FragmentMeta> {
    fragments.iter().map(|f| normalized(&f.meta)).collect()
}

fn historical(doc: &Automerge, head: ChangeHash) -> HashFragment {
    doc.0.change_graph.hash_fragment(head).unwrap()
}

/// Whether the document holds `head` as a current, unsuperseded fragment.
#[cfg(not(feature = "small_fragments"))]
fn is_current_fragment(doc: &Automerge, head: ChangeHash) -> bool {
    doc.0
        .change_graph
        .get_fragment_meta(head, &doc.0.ops.actors)
        .is_some()
}

fn is_unsupported(result: Result<Vec<Fragment>, AutomergeError>) -> bool {
    matches!(
        result,
        Err(AutomergeError::Signing(
            AttestationError::BundleNotSupported
        ))
    )
}

/// The graph's own current fragments: in an attested document, those of its
/// published history.
fn canonical_fragments(doc: &Automerge) -> Vec<HashFragment> {
    doc.0
        .change_graph
        .fragments_meta(&doc.0.get_head_hashes(), .., &doc.0.ops.actors)
        .into_iter()
        .map(|meta| historical(doc, meta.head))
        .collect()
}

fn assert_readiness_matches_graph(doc: &mut Automerge) {
    let signing = doc.0.try_attested().unwrap();
    let mut expected = FragmentReadiness::from_graph(signing.graph, |hash| {
        has_signature(
            signing.graph,
            signing.authors,
            &signing.state.signatures,
            hash,
        )
    });
    let published = &signing.state.published;
    expected.prune_covered(signing.graph, |node| {
        published.contains_node(signing.graph, node)
    });
    assert_eq!(signing.state.fragment_readiness, expected);
}

#[cfg(not(feature = "small_fragments"))]
fn is_candidate(doc: &mut Automerge, head: &ChangeHash) -> bool {
    let head = doc.0.change_graph.node_by_hash(head);
    doc.0
        .try_attested()
        .unwrap()
        .state
        .fragment_readiness
        .required_frontiers()
        .any(|frontier| head == Some(*frontier))
}

/// Build the probe history: published loose `a` (level 0), an independent
/// unpublished level-1 `b` by another actor, and `c` (level 1) depending on
/// both, so that `G = {a, c}` has boundary `{b}` and `F = {a}` is its fallback.
#[allow(deprecated)]
fn fallback_and_blocked_cover() -> (Automerge, SigningKey, [ChangeHash; 3]) {
    let ka = key(7);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&ka)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    sign_doc(&mut doc, a, &ka);
    assert!(is_published(&mut doc, &a));
    doc.set_actor(ActorId::from([2])).unwrap();
    let b = append_at_level(&mut doc, Some(&[]), 2, 1);
    doc.set_actor(ActorId::from([1])).unwrap();
    let c = append_at_level(&mut doc, Some(&[a, b]), 3, 1);
    (doc, ka, [a, b, c])
}

/// Signing `c` makes the cover `{a, c}` ready and exportable, but its boundary
/// `b` is unpublished, so the cover is not published and the already published
/// fallback `{a}` must remain independently proved.
#[test]
fn ready_but_unpublished_cover_keeps_the_published_fallback_proof() {
    let (mut doc, ka, [a, b, c]) = fallback_and_blocked_cover();
    let fallback = doc.get_fragment(a).unwrap();
    assert_eq!(fallback.meta.members, [a]);

    sign_doc(&mut doc, c, &ka);

    let covering = doc.get_fragment(c).unwrap();
    assert_eq!(covering.meta.boundary, [b]);
    assert_eq!(sorted(&covering.meta.members), sorted(&[a, c]));
    assert!(is_published(&mut doc, &a));
    assert!(!is_published(&mut doc, &b));
    assert!(!is_published(&mut doc, &c));
    assert_eq!(
        doc.fragments_from_meta([covering.meta.clone()]).unwrap(),
        [covering]
    );
    assert_eq!(doc.get_fragment(a), Some(fallback.clone()));
    assert_eq!(
        doc.fragments_from_meta([fallback.meta.clone()]).unwrap(),
        [fallback],
        "published fallback proof must survive until its cover is published",
    );
    assert_eq!(signature_count(&mut doc, &a), 1);
    assert_eq!(signature_count(&mut doc, &c), 1);
    assert_readiness_matches_graph(&mut doc);
}

/// Publishing the boundary `b` publishes the cover `{a, c}`, which retires the
/// fallback `{a}` and reclaims its now redundant signature without touching
/// the signature on `c`.
#[test]
fn publishing_the_boundary_retires_the_fallback_and_reclaims_its_signature() {
    let (mut doc, ka, [a, b, c]) = fallback_and_blocked_cover();
    let fallback = doc.get_fragment(a).unwrap();
    sign_doc(&mut doc, c, &ka);
    let covering = doc.get_fragment(c).unwrap();

    sign_doc(&mut doc, b, &ka);

    assert!(is_published(&mut doc, &a));
    assert!(is_published(&mut doc, &b));
    assert!(is_published(&mut doc, &c));
    assert_eq!(signature_count(&mut doc, &a), 0);
    assert_eq!(signature_count(&mut doc, &b), 1);
    assert_eq!(signature_count(&mut doc, &c), 1);
    assert!(doc.get_fragment(a).is_none());
    assert!(is_unsupported(doc.fragments_from_meta([fallback.meta])));
    assert_eq!(
        doc.fragments_from_meta([covering.meta.clone()]).unwrap(),
        std::slice::from_ref(&covering)
    );
    assert_eq!(doc.fragments(..).len(), 2);
    assert!(doc.fragments(..).contains(&covering));
    assert_readiness_matches_graph(&mut doc);
}

// counts fragments at byte-granular levels
#[cfg(not(feature = "small_fragments"))]
#[test]
#[allow(deprecated)]
fn candidate_subscriptions_survive_until_replacement_publishes() {
    // Hard fallback F1 = {a1} (level 1) is proved and published; a2 is a loose
    // level-0 member with no candidate of its own. G = {a1, a2, c} covers both
    // but waits on unpublished boundary b. Candidate a1 may not be forgotten
    // while G is only ready, and publication-only progress on b must clean up
    // both the tracker and the store.
    let ka = key(7);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&ka)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a1 = append_at_level(&mut doc, None, 1, 1);
    sign_doc(&mut doc, a1, &ka);
    assert!(is_published(&mut doc, &a1));
    doc.set_actor(ActorId::from([2])).unwrap();
    let b = commit_with_time(&mut doc, Some(&[]), "value", 2, 67_577);
    assert_eq!(b.fragment_level(), 2);
    doc.set_actor(ActorId::from([1])).unwrap();
    let a2 = append_at_level(&mut doc, Some(&[a1]), 3, 0);
    let c = commit_with_time(&mut doc, Some(&[a2, b]), "value", 4, 21_539);
    assert_eq!(c.fragment_level(), 2);
    let covering = historical(&doc, c);
    assert_eq!(covering.boundary, [b]);
    assert_eq!(covering.members.len(), 3);

    sign_doc(&mut doc, c, &ka);
    assert!(is_candidate(&mut doc, &a1));
    assert!(!is_published(&mut doc, &c));
    assert_eq!(
        doc.get_fragment(c).map(|f| normalized(&f.meta)),
        Some(meta_of(&covering))
    );
    assert_eq!(signature_count(&mut doc, &a1), 1);
    let a1_fragment = doc.get_fragment(a1).unwrap();
    assert_eq!(
        doc.fragments_from_meta([a1_fragment.meta.clone()]).unwrap(),
        [a1_fragment]
    );
    assert_readiness_matches_graph(&mut doc);

    sign_doc(&mut doc, b, &ka);
    assert!(is_published(&mut doc, &c));
    assert!(!is_candidate(&mut doc, &a1));
    assert_eq!(signature_count(&mut doc, &a1), 0);
    assert!(doc.get_fragment(a1).is_none());
    let boundary = doc.get_fragment(b).unwrap();
    assert_eq!(
        metas(&doc.fragments(..)),
        [normalized(&boundary.meta), meta_of(&covering)]
    );
    assert_readiness_matches_graph(&mut doc);
}

/// The members and proof of one encoded group: exactly one content chunk and
/// the signatures chunk attached to it.
fn decode_group(bytes: &[u8]) -> (Vec<Change>, HashEntries) {
    let group = LoadedGroup::try_from(bytes).unwrap();
    let proof = group
        .signatures
        .clone()
        .expect("proof must immediately follow content");
    (group.changes().to_vec(), proof)
}

/// The fragment descriptors derivable from a document's change graph alone.
struct GraphExpectation {
    /// Every current graph fragment.
    canonical: Vec<HashFragment>,
    /// Position of each change in `get_changes(&[])`, used to order exports.
    positions: BTreeMap<ChangeHash, usize>,
    /// The level-0 fragments, i.e. the per-change fallbacks.
    singletons: Vec<HashFragment>,
    /// Per `canonical` entry, the hashes its proof must cover.
    frontier_sets: Vec<HashSet<ChangeHash>>,
}

impl GraphExpectation {
    fn new(doc: &Automerge) -> Self {
        let mut unattested = Automerge::new();
        unattested.apply_changes(doc.get_changes(&[])).unwrap();
        let canonical = canonical_fragments(&unattested);
        let changes = doc.get_changes(&[]);
        let positions = changes
            .iter()
            .enumerate()
            .map(|(i, change)| (change.hash(), i))
            .collect();
        let singletons = changes
            .iter()
            .filter(|change| change.hash().fragment_level() == 0)
            .map(|change| historical(doc, change.hash()))
            .collect();
        let frontier_sets = canonical
            .iter()
            .map(|fragment| {
                doc.0
                    .change_graph
                    .fragment_requirements(fragment.head)
                    .unwrap()
                    .hashes()
                    .copied()
                    .collect()
            })
            .collect();
        Self {
            canonical,
            positions,
            singletons,
            frontier_sets,
        }
    }

    /// The fragments a document must offer once exactly `signed` is signed,
    /// oldest first.
    fn exportable(&self, signed: &HashSet<ChangeHash>) -> Vec<FragmentMeta> {
        let mut expected: Vec<_> = self
            .canonical
            .iter()
            .zip(&self.frontier_sets)
            .filter(|(fragment, frontiers)| fragment.level > 0 && frontiers.is_subset(signed))
            .map(|(fragment, _)| fragment.clone())
            .collect();
        let represented: HashSet<_> = expected
            .iter()
            .flat_map(|fragment| fragment.members.iter().copied())
            .collect();
        expected.extend(
            self.singletons
                .iter()
                .filter(|fragment| {
                    signed.contains(&fragment.head) && !represented.contains(&fragment.head)
                })
                .cloned(),
        );
        expected.sort_unstable_by_key(|fragment| self.positions[&fragment.head]);
        expected.iter().map(meta_of).collect()
    }
}

/// Sign `order` one hash at a time, asserting after each step that the exports
/// are exactly those derivable from the graph, with valid attached proofs.
fn assert_exports_match_graph(
    doc: &mut Automerge,
    k: &SigningKey,
    order: Vec<ChangeHash>,
    expectation: &GraphExpectation,
) {
    let mut signed = HashSet::new();
    let mut previously_emitted = BTreeMap::new();
    for hash in order {
        sign_doc(doc, hash, k);
        assert_readiness_matches_graph(doc);
        signed.insert(hash);

        let actual = doc.fragments(..);
        assert_eq!(metas(&actual), expectation.exportable(&signed));

        for fragment in actual {
            assert_eq!(doc.get_fragment(fragment.meta.head), Some(fragment.clone()));
            assert_eq!(
                doc.fragments_from_meta([fragment.meta.clone()]).unwrap(),
                std::slice::from_ref(&fragment)
            );
            let (decoded_members, proof) = decode_group(&fragment.bytes);
            assert_eq!(
                decoded_members
                    .iter()
                    .map(Change::hash)
                    .collect::<HashSet<_>>(),
                fragment.meta.members.iter().copied().collect(),
            );
            let reqs = doc
                .0
                .change_graph
                .fragment_requirements(fragment.meta.head)
                .unwrap();
            assert_eq!(
                proof,
                HashEntries::canonicalize(
                    reqs.hashes()
                        .map(|hash| (*hash, crate::Signature::ed25519(sig(k, hash))))
                )
                .unwrap(),
            );
            let entry = previously_emitted
                .entry(fragment.meta.head)
                .or_insert_with(|| fragment.clone());
            assert_eq!(*entry, fragment);
        }
    }
    assert_eq!(canonical_fragments(doc), expectation.canonical);
}

#[test]
#[allow(deprecated)]
fn every_signature_order_emits_only_graph_derived_descriptors_and_valid_proofs() {
    let (mut original, k) = document();
    let a1 = append_at_level(&mut original, None, 1, 0);
    let a2 = append_at_level(&mut original, None, 2, 1);
    original.set_actor(ActorId::from([3])).unwrap();
    let b1 = append_at_level(&mut original, Some(&[a1]), 3, 1);
    original.set_actor(ActorId::from([1])).unwrap();
    let a3 = append_at_level(&mut original, None, 4, 1);
    original.set_actor(ActorId::from([4])).unwrap();
    let loose = append_at_level(&mut original, None, 5, 0);

    let expectation = GraphExpectation::new(&original);

    for order in [a1, a2, b1, a3, loose].into_iter().permutations(5) {
        assert_exports_match_graph(&mut original.clone(), &k, order, &expectation);
    }
}

// counts fragments at byte-granular levels
#[cfg(not(feature = "small_fragments"))]
#[test]
fn supersession_reclaims_the_covered_candidate_and_its_signature_bytes() {
    // Linear level-2 supersession: keeps fallback until new head is signed,
    // then reclaims old candidate and signature bytes while preserving DAG lookup.
    let (mut doc, k) = document();
    append_at_level(&mut doc, None, 1, 0);
    let old = append_at_level(&mut doc, None, 2, 1);
    let loose = append_at_level(&mut doc, None, 3, 0);
    sign_doc(&mut doc, old, &k);
    sign_doc(&mut doc, loose, &k);
    let before = doc.fragments(..);
    assert_eq!(before.len(), 2);

    // Precomputed level-2 commit timestamp for this deterministic fixture.
    let new = commit_with_time(&mut doc, None, "value", 4, 45_260);
    assert_eq!(new.fragment_level(), 2);
    assert!(is_current_fragment(&doc, old));
    assert_eq!(doc.fragments(..), before);
    assert_eq!(doc.fragments(1..), [before[0].clone()]);
    assert_eq!(doc.fragments(0..=0), [before[1].clone()]);

    sign_doc(&mut doc, new, &k);
    assert!(!is_current_fragment(&doc, old));
    let replacement = doc.get_fragment(new).unwrap();
    assert_eq!(doc.fragments(..), [replacement]);
    assert!(doc.fragments(0..=1).is_empty());
    assert_eq!(meta_of(&historical(&doc, old)), normalized(&before[0].meta));
    assert!(doc.get_fragment(old).is_none());
    assert!(is_unsupported(
        doc.fragments_from_meta([before[0].meta.clone()])
    ));
    assert_eq!(doc.0.try_attested().unwrap().state.signatures.len(), 1);
    assert_readiness_matches_graph(&mut doc);
}

// counts fragments at byte-granular levels
#[cfg(not(feature = "small_fragments"))]
#[test]
#[allow(deprecated)]
fn shared_frontier_signature_is_retained_until_every_branch_is_covered() {
    let k1 = key(1);
    let k2 = k1.clone();
    let k3 = k1.clone();
    let mut branched =
        Automerge::from_config(crate::Config::default().attested(author(&k1)).unwrap())
            .with_actor(ActorId::from([1]))
            .unwrap();
    let a1 = append_at_level(&mut branched, None, 1, 0);
    branched.set_actor(ActorId::from([2])).unwrap();
    let b1 = append_at_level(&mut branched, Some(&[a1]), 2, 1);
    branched.set_actor(ActorId::from([3])).unwrap();
    let c1 = append_at_level(&mut branched, Some(&[a1]), 3, 1);

    sign_doc(&mut branched, a1, &k1);
    sign_doc(&mut branched, b1, &k2);
    branched.set_actor(ActorId::from([1])).unwrap();
    let a2 = append_at_level(&mut branched, Some(&[b1]), 4, 0);
    branched.set_actor(ActorId::from([2])).unwrap();
    let b2 = commit_with_time(&mut branched, Some(&[a2]), "b2", 5, 63_663);
    assert_eq!(b2.fragment_level(), 2);
    sign_doc(&mut branched, a2, &k1);
    sign_doc(&mut branched, b2, &k2);

    assert_eq!(
        signature_count(&mut branched, &a1),
        1,
        "shared frontier a1 must stay retained for incomplete branch c1",
    );
    sign_doc(&mut branched, c1, &k3);
    assert!(branched.get_fragment(c1).is_some());

    // Joining above b2 and c1 at level 2 covers c1 via b2's causal past and
    // drops the last obligation on a1.
    branched.set_actor(ActorId::from([3])).unwrap();
    let c2 = commit_with_time(&mut branched, Some(&[b2, c1]), "c2", 6, 351_962);
    assert_eq!(c2.fragment_level(), 2);
    sign_doc(&mut branched, c2, &k3);
    assert_eq!(signature_count(&mut branched, &a1), 0);
}

/// A two-actor document whose level-1 head fragment covers both members.
#[allow(deprecated)]
fn fragment_with_two_members() -> (Automerge, SigningKey, ChangeHash, FragmentMeta) {
    let (mut doc, k) = document();
    append_at_level(&mut doc, None, 1, 0);
    doc.set_actor(ActorId::from([2])).unwrap();
    let other = append_at_level(&mut doc, None, 2, 0);
    doc.set_actor(ActorId::from([1])).unwrap();
    let head = append_at_level(&mut doc, None, 3, 1);
    let fragment = meta_of(&historical(&doc, head));
    (doc, k, other, fragment)
}

#[test]
fn fragments_from_meta_withholds_a_group_until_every_required_proof_is_present() {
    let (mut doc, k, other, fragment) = fragment_with_two_members();
    let head = fragment.head;

    assert!(is_unsupported(doc.fragments_from_meta([fragment.clone()])));
    sign_doc(&mut doc, head, &k);
    assert!(is_unsupported(doc.fragments_from_meta([fragment.clone()])));
    sign_doc(&mut doc, other, &k);
    assert_eq!(doc.fragments_from_meta([fragment]).unwrap().len(), 1);
}

#[test]
fn fragments_from_meta_withholds_malformed_descriptors_but_accepts_reordered_members() {
    let (mut doc, k, other, fragment) = fragment_with_two_members();
    sign_doc(&mut doc, fragment.head, &k);
    sign_doc(&mut doc, other, &k);

    let mut missing = fragment.clone();
    missing.members.pop();
    let mut duplicated = fragment.clone();
    duplicated.members.push(fragment.head);
    let mut bad_level = fragment.clone();
    bad_level.level = 0;
    for malformed in [missing, duplicated, bad_level] {
        assert!(is_unsupported(doc.fragments_from_meta([malformed])));
    }

    let mut reordered = fragment;
    reordered.members.reverse();
    assert_eq!(doc.fragments_from_meta([reordered]).unwrap().len(), 1);
}

#[test]
fn fragments_of_an_unsigned_document_are_bare_content_chunks() {
    let (mut doc, k, other, fragment) = fragment_with_two_members();
    sign_doc(&mut doc, fragment.head, &k);
    sign_doc(&mut doc, other, &k);

    let mut unsigned = Automerge::new();
    unsigned.apply_changes(doc.get_changes(&[])).unwrap();
    let fragments = unsigned.fragments(..);
    assert!(!fragments.is_empty());
    for fragment in fragments {
        let (remaining, content) =
            crate::storage::Chunk::parse(crate::storage::parse::Input::new(&fragment.bytes))
                .unwrap();
        assert!(content.checksum_valid());
        assert!(remaining.is_empty());
    }
}

// counts fragments at byte-granular levels
#[cfg(not(feature = "small_fragments"))]
#[test]
fn sync_serves_the_level_1_an_unsigned_level_2_supersedes() {
    let (mut doc, k) = document();
    let first = append_at_level(&mut doc, None, 1, 0);
    let old = append_at_level(&mut doc, None, 2, 1);
    let loose = append_at_level(&mut doc, None, 3, 0);
    sign_doc(&mut doc, old, &k);
    sign_doc(&mut doc, loose, &k);
    let before = doc.fragments(..);
    let new = commit_with_time(&mut doc, None, "value", 4, 45_260);
    assert_eq!(new.fragment_level(), 2);
    assert!(is_current_fragment(&doc, old));

    let mut peer = signing_doc(&key(8), 8);
    let served = doc.sync_fragments(&[], &peer.get_heads()).unwrap();
    assert_eq!(served, before);
    for f in &served {
        peer.load_incremental(&f.bytes).unwrap();
    }
    assert_eq!(peer.get_heads(), vec![loose]);
    let partial = Fragment {
        meta: FragmentMeta {
            head: old,
            level: 1,
            boundary: vec![first],
            checkpoints: vec![],
            members: vec![],
        },
        bytes: vec![],
    };
    assert!(!partial.meta.is_whole());
    assert_eq!(
        doc.sync_fragments(std::slice::from_ref(&partial), &peer.get_heads())
            .unwrap(),
        [before[0].clone()]
    );
    assert_eq!(before[0].meta.head, old);

    sign_doc(&mut doc, new, &k);
    let served = doc.sync_fragments(&[], &peer.get_heads()).unwrap();
    assert_eq!(served, [doc.get_fragment(new).unwrap()]);
    for f in &served {
        peer.load_incremental(&f.bytes).unwrap();
    }
    assert_eq!(peer.get_heads(), vec![new]);
    let mut late = signing_doc(&key(9), 9);
    let served = doc.sync_fragments(&[partial], &late.get_heads()).unwrap();
    assert_eq!(served, [doc.get_fragment(new).unwrap()]);
    for f in &served {
        late.load_incremental(&f.bytes).unwrap();
    }
    assert_eq!(late.get_heads(), vec![new]);
}
