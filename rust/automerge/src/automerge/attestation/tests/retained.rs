//! A signed document that frees change hashes admits the same signed history
//! as one that keeps them.

use ed25519_dalek::SigningKey;

use super::{append_at_level, author, key, sign_doc, signed_wire, signing_doc};
use crate::change_graph::NodeIdx;
use crate::hash_retention::Retained;
use crate::signing::{Signed, Signing as _};
use crate::{ActorId, Automerge, ChangeHash};

pub(super) type SignedNext = crate::automerge::Automerge<Retained, Signed>;

pub(super) fn signed_next(seed: u8, actor: u8) -> SignedNext {
    SignedNext::with_config(
        crate::Config::default()
            .attested(author(&key(seed)))
            .unwrap(),
    )
    .with_actor(ActorId::from([actor]))
    .unwrap()
}

/// `n` signed changes on the current heads, every fourth at level 1.
fn extend_signed(doc: &mut Automerge, key: &SigningKey, n: usize) -> Vec<ChangeHash> {
    (0..n)
        .map(|i| {
            let level = usize::from(i % 4 == 3);
            let hash = append_at_level(doc, None, i as i64, level);
            sign_doc(doc, hash, key);
            hash
        })
        .collect()
}

fn freed(doc: &SignedNext) -> usize {
    (0..doc.change_graph.len())
        .filter(|n| doc.change_graph.hash_for_node(NodeIdx(*n as u32)).is_none())
        .count()
}

#[test]
fn overlapping_signed_history_admits_over_freed_hashes() {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    extend_signed(&mut alice, &ka, 8);
    let mut bob = signed_next(2, 2);
    bob.load_incremental(&signed_wire(&alice)).unwrap();
    bob.gc();
    assert!(freed(&bob) > 0, "the fixture must free some hashes");

    extend_signed(&mut alice, &ka, 8);
    bob.load_incremental(&signed_wire(&alice)).unwrap();
    assert_eq!(bob.get_head_hashes(), alice.get_heads());
}

#[test]
fn a_fragment_is_admitted_over_a_change_on_a_freed_hash() {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    let first = append_at_level(&mut alice, None, 1, 0);
    let forked = append_at_level(&mut alice, None, 2, 0);
    let third = append_at_level(&mut alice, None, 3, 0);
    let leveled = append_at_level(&mut alice, None, 4, 1);
    let loose = append_at_level(&mut alice, Some(&[forked]), 5, 0);
    for hash in [first, forked, third, leveled, loose] {
        sign_doc(&mut alice, hash, &ka);
    }
    let mut bob = signed_next(2, 2);
    bob.load_incremental(&signed_wire(&alice)).unwrap();
    bob.gc();
    assert!(freed(&bob) > 0, "the fixture must free some hashes");

    let merged = append_at_level(&mut alice, None, 6, 1);
    sign_doc(&mut alice, merged, &ka);
    let fragment = alice.get_fragment(merged).unwrap();
    assert_eq!(bob.load_incremental(&fragment.bytes).unwrap(), 1);
    assert_eq!(bob.get_head_hashes(), [merged]);
}

/// Bob as an audit document and as one that frees hashes, fed the same
/// deliveries.
struct Twins {
    audit: Automerge,
    retained: SignedNext,
}

impl Twins {
    fn new() -> Self {
        Self {
            audit: signing_doc(&key(2), 2),
            retained: signed_next(2, 2),
        }
    }

    /// Deliver `wire` to both, then free what the retained twin may.
    fn deliver(&mut self, wire: &[u8]) -> Result<(), String> {
        let audit = self.audit.load_incremental(wire).map(|_| ());
        let retained = self.retained.load_incremental(wire).map(|_| ());
        self.retained.gc();
        assert_eq!(
            audit.as_ref().map_err(ToString::to_string),
            retained.as_ref().map_err(ToString::to_string),
            "outcome differs"
        );
        assert_eq!(self.retained.get_head_hashes(), self.audit.get_heads());
        assert_eq!(
            self.retained.attestation.pending_group_count(),
            self.audit.0.attestation.pending_group_count()
        );
        audit.map_err(|e| e.to_string())
    }
}

#[test]
fn reused_sequence_over_freed_hashes_is_refused_as_in_audit_mode() {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    extend_signed(&mut alice, &ka, 4);
    let mut forked = alice.clone();
    extend_signed(&mut alice, &ka, 8);
    let mut bob = Twins::new();
    bob.deliver(&signed_wire(&alice)).unwrap();
    assert!(
        freed(&bob.retained) > 0,
        "the fixture must free some hashes"
    );

    // the same actor's sequence 5.. again, with other content
    for i in 0..8 {
        let level = usize::from(i % 4 == 3);
        let hash = append_at_level(&mut forked, None, 100 + i, level);
        sign_doc(&mut forked, hash, &ka);
    }
    assert!(bob.deliver(&signed_wire(&forked)).is_err());
    assert!(
        freed(&bob.retained) > 0,
        "admission must not keep rebuilt hashes"
    );
}

#[test]
fn overlap_ending_inside_a_fragment_admits_as_in_audit_mode() {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    let mut bob = Twins::new();
    for round in 0..4 {
        extend_signed(&mut alice, &ka, 3 + round);
        bob.deliver(&signed_wire(&alice)).unwrap();
    }
}

/// Commit on `doc`, varying the time until the hash lands on `level`.
fn commit_at_level(doc: &mut SignedNext, value: i64, level: usize) -> ChangeHash {
    for time in 0..10_000 {
        let mut next = doc.clone();
        let mut tx = next.transaction();
        crate::next::transaction::Transactable::put(&mut tx, crate::ROOT, "n", value).unwrap();
        tx.commit_with(crate::next::transaction::CommitOptions::default().with_time(time));
        let hash = next.get_head_hashes()[0];
        if hash.fragment_level() == level {
            *doc = next;
            return hash;
        }
    }
    panic!("fixture level search exhausted for level {level}");
}

fn sign_requested(doc: &mut SignedNext, key: &SigningKey) {
    let requests = doc.signing_requests().unwrap();
    let signatures: Vec<_> = requests
        .iter()
        .map(|r| (r.hash(), super::sig(key, &r.hash())))
        .collect();
    doc.insert_signatures(signatures);
}

#[test]
fn local_signed_history_exports_from_freed_hashes() {
    let kb = key(2);
    let mut bob = signed_next(2, 2);
    for i in 0..12 {
        commit_at_level(&mut bob, i, usize::from(i % 4 == 3));
        sign_requested(&mut bob, &kb);
        bob.gc();
    }
    assert!(bob.signing_requests().unwrap().is_empty());
    assert!(freed(&bob) > 0, "the fixture must free some hashes");

    let mut carol = signing_doc(&key(3), 3);
    let wire: Vec<u8> = bob
        .fragments(..)
        .into_iter()
        .flat_map(|f| f.bytes)
        .collect();
    carol.load_incremental(&wire).unwrap();
    assert_eq!(carol.get_heads(), bob.get_head_hashes());
}

#[test]
fn a_loose_change_on_a_freed_dependency_admits_as_in_audit_mode() {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    let history = extend_signed(&mut alice, &ka, 8);
    let mut bob = Twins::new();
    bob.deliver(&signed_wire(&alice)).unwrap();
    assert!(
        freed(&bob.retained) > 0,
        "the fixture must free some hashes"
    );

    let interior = history[4];
    let loose = append_at_level(&mut alice, Some(&[interior]), 99, 0);
    sign_doc(&mut alice, loose, &ka);
    let fragment = alice
        .get_fragment(loose)
        .expect("a signed loose change is proved");
    assert!(
        bob.retained.change_graph.node_by_hash(&interior).is_none(),
        "the dependency's hash must be freed"
    );
    bob.deliver(&fragment.bytes).unwrap();
    assert!(bob.retained.get_head_hashes().contains(&loose));
}

#[test]
fn signed_save_from_freed_hashes_loads_as_the_audit_save_does() {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    extend_signed(&mut alice, &ka, 8);
    let mut bob = Twins::new();
    bob.deliver(&signed_wire(&alice)).unwrap();
    let kb = key(2);
    for i in 0..6 {
        commit_at_level(&mut bob.retained, i, usize::from(i % 3 == 2));
        sign_requested(&mut bob.retained, &kb);
    }
    bob.retained.gc();
    assert!(
        freed(&bob.retained) > 0,
        "the fixture must free some hashes"
    );

    let saved = bob.retained.save();
    let loaded = Automerge::load_with_options(
        &saved,
        crate::LoadOptions::new().attested(author(&kb)).unwrap(),
    )
    .unwrap();
    assert_eq!(loaded.get_heads(), bob.retained.get_head_hashes());
}

fn trusted_load(bytes: &[u8], seed: u8) -> Result<SignedNext, crate::AutomergeError> {
    let mut options = crate::automerge::LoadOptions::new();
    options.attested =
        Some(crate::signature::ed25519::VerifyingAuthor::new(author(&key(seed))).unwrap());
    SignedNext::load_as(bytes, options)
}

/// Bob with published history from alice and himself, then two drafts.
fn bob_with_drafts() -> (SignedNext, [ChangeHash; 2]) {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    extend_signed(&mut alice, &ka, 6);
    let mut bob = signed_next(2, 2);
    bob.load_incremental(&signed_wire(&alice)).unwrap();
    for i in 0..5 {
        commit_at_level(&mut bob, i, usize::from(i % 3 == 2));
        sign_requested(&mut bob, &key(2));
    }
    let first = commit_at_level(&mut bob, 10, 0);
    let second = commit_at_level(&mut bob, 11, 0);
    bob.gc();
    (bob, [first, second])
}

#[test]
fn bundle_is_mains_signed_save_of_published_history() {
    let (bob, drafts) = bob_with_drafts();
    let bytes = bob.bundle();
    assert_eq!(bytes, bob.save());

    let audit = Automerge::load_with_options(
        &bytes,
        crate::LoadOptions::new().attested(author(&key(3))).unwrap(),
    )
    .unwrap();
    let mut reloaded = trusted_load(&bytes, 2).unwrap();
    assert_eq!(audit.get_heads(), reloaded.get_head_hashes());
    for draft in drafts {
        assert!(!audit.get_heads().contains(&draft));
    }
    assert!(reloaded.signing_requests().unwrap().is_empty());
}

#[test]
fn bundle_with_drafts_restores_them_for_their_author_only() {
    let (mut bob, drafts) = bob_with_drafts();
    let bytes = bob.bundle_with_drafts();

    let mut reloaded = trusted_load(&bytes, 2).unwrap();
    assert_eq!(reloaded.get_head_hashes(), bob.get_head_hashes());
    let requested = |doc: &mut SignedNext| -> Vec<ChangeHash> {
        doc.signing_requests()
            .unwrap()
            .iter()
            .map(|r| r.hash())
            .collect()
    };
    assert_eq!(requested(&mut reloaded), requested(&mut bob));
    assert_eq!(requested(&mut reloaded), super::sorted(&drafts));

    sign_requested(&mut reloaded, &key(2));
    assert!(reloaded.signing_requests().unwrap().is_empty());
    let mut carol = signing_doc(&key(3), 3);
    carol.load_incremental(&reloaded.bundle()).unwrap();
    assert_eq!(carol.get_heads(), reloaded.get_head_hashes());

    assert!(trusted_load(&bytes, 3).is_err(), "another author's drafts");
}

#[test]
fn bundle_queue_requeues_pending_groups() {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    let first = extend_signed(&mut alice, &ka, 4);
    let mut bob = signed_next(2, 2);
    bob.load_incremental(&alice.get_fragment(first[3]).unwrap().bytes)
        .unwrap();
    let later = extend_signed(&mut alice, &ka, 4);
    let blocked = alice.get_fragment(later[3]).unwrap().bytes;
    let mut fresh = signed_next(2, 2);
    fresh.load_incremental(&blocked).unwrap();
    assert_eq!(fresh.attestation.pending_group_count(), 1);

    let mut restored = trusted_load(&fresh.bundle(), 2).unwrap();
    restored.load_incremental(&fresh.bundle_queue()).unwrap();
    assert_eq!(restored.attestation.pending_group_count(), 1);
    restored
        .load_incremental(&alice.get_fragment(first[3]).unwrap().bytes)
        .unwrap();
    assert_eq!(restored.attestation.pending_group_count(), 0);
    assert_eq!(restored.get_head_hashes(), alice.get_heads());
    let _ = bob;
}

#[test]
fn signed_save_is_one_bundle_carrying_its_signatures() {
    use crate::storage::{parse::Input, Chunk};
    let (bob, _) = bob_with_drafts();
    let bytes = bob.bundle();
    let (rest, Chunk::Bundle(bundle, _)) = Chunk::parse(Input::new(&bytes)).unwrap() else {
        panic!("a signed next save is a bundle");
    };
    assert!(rest.is_empty());
    assert!(bundle.is_signed());

    let (bundle, signatures, _) =
        crate::storage::load::parse_signed_document_bundle(&bytes).unwrap();
    let verifier = crate::signature::ed25519::VerifyingAuthor::new(author(&key(2))).unwrap();
    let mut trusted = SignedNext::load_trusted_bundle(bundle, &signatures, verifier).unwrap();
    let mut verified = trusted_load(&bytes, 2).unwrap();
    assert_eq!(trusted.get_head_hashes(), verified.get_head_hashes());
    assert_eq!(trusted.bundle(), verified.bundle());
    assert!(trusted.signing_requests().unwrap().is_empty());
    assert!(verified.signing_requests().unwrap().is_empty());
}

#[test]
fn signed_save_carries_a_frontier_two_cover_fragments_share() {
    let k = key(7);
    let mut base = signing_doc(&k, 3);
    let x = append_at_level(&mut base, None, 0, 0);
    sign_doc(&mut base, x, &k);
    let mut left = base.fork().with_actor(ActorId::from([1])).unwrap();
    let mut right = base.fork().with_actor(ActorId::from([2])).unwrap();
    let y = append_at_level(&mut left, Some(&[x]), 1, 1);
    sign_doc(&mut left, y, &k);
    let z = append_at_level(&mut right, Some(&[x]), 2, 1);
    sign_doc(&mut right, z, &k);
    left.merge(&mut right).unwrap();
    let mut bob = signed_next(7, 4);
    bob.load_incremental(&signed_wire(&left)).unwrap();
    assert_eq!(bob.get_head_hashes(), super::sorted(&[y, z]));
    let loaded = trusted_load(&bob.save(), 7).unwrap();
    assert_eq!(loaded.get_head_hashes(), bob.get_head_hashes());
}

#[test]
fn sync_fragments_over_freed_hashes_answers_as_in_audit_mode() {
    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    let early = extend_signed(&mut alice, &ka, 8);
    let carol = alice.clone();
    extend_signed(&mut alice, &ka, 8);
    let mut bob = Twins::new();
    bob.deliver(&signed_wire(&alice)).unwrap();
    assert!(
        freed(&bob.retained) > 0,
        "the fixture must free some hashes"
    );

    let later = extend_signed(&mut alice, &ka, 8);
    let mut offered = alice.fragments(..);
    let head = later[3];
    let whole = offered
        .iter()
        .find(|f| f.meta.head == head)
        .expect("the level-1 change heads a fragment")
        .clone();
    offered.push(crate::Fragment {
        meta: crate::FragmentMeta {
            head,
            level: 1,
            boundary: vec![later[2]],
            checkpoints: vec![],
            members: vec![],
        },
        bytes: vec![],
    });
    assert!(!offered.last().unwrap().meta.is_whole());
    assert!(whole.meta.is_whole());
    let mut offered_core = alice.0.fragments(..);
    offered_core.push(crate::change_graph::Fragment {
        meta: crate::change_graph::FragmentMeta {
            head,
            level: 1,
            boundary: vec![later[2]],
            checkpoints: vec![],
            members: vec![],
        },
        bytes: vec![],
    });

    let heads = carol.get_heads();
    assert!(heads.iter().all(|h| early.contains(h)));
    let ids = crate::audit::known_ids(&bob.audit.0, &heads);
    let audit = bob.audit.sync_fragments(&offered, &heads).unwrap();
    let retained = bob.retained.sync_fragments(&offered_core, &ids).unwrap();
    bob.retained.gc();
    assert_eq!(bob.retained.get_head_hashes(), bob.audit.get_heads());
    assert_eq!(
        audit
            .iter()
            .map(|f| (f.meta.head, &f.bytes))
            .collect::<Vec<_>>(),
        retained
            .iter()
            .map(|f| (f.meta.head, &f.bytes))
            .collect::<Vec<_>>()
    );
    assert!(retained.iter().any(|f| f.meta.head == head));

    let mut peer = carol;
    for f in &retained {
        peer.load_incremental(&f.bytes).unwrap();
    }
    assert_eq!(peer.get_heads(), vec![head]);
}

#[test]
fn sync_fragments_never_returns_an_unproved_draft_from_freed_hashes() {
    let kb = key(2);
    let mut bob = signed_next(2, 2);
    for i in 0..7 {
        commit_at_level(&mut bob, i, usize::from(i % 4 == 3));
        sign_requested(&mut bob, &kb);
        bob.gc();
    }
    let a = bob.get_head_hashes()[0];
    let d = commit_at_level(&mut bob, 99, 1);
    bob.gc();
    assert!(freed(&bob) > 0, "the fixture must free some hashes");
    let partial = crate::change_graph::Fragment {
        meta: crate::change_graph::FragmentMeta {
            head: d,
            level: 1,
            boundary: vec![a],
            checkpoints: vec![],
            members: vec![],
        },
        bytes: vec![],
    };
    let out = bob.sync_fragments(&[partial], &[]).unwrap();
    assert!(!out.is_empty());
    assert!(out.iter().all(|f| f.meta.head != d));
    assert!(out
        .iter()
        .all(|f| crate::LoadedGroup::try_from(f.bytes.as_slice())
            .unwrap()
            .is_signed()));
}

/// A level-1 draft on a published level-0 tip leaves the tip's hash held
/// until the draft is published; then its fragment forms.
#[test]
fn a_draft_holds_its_fragment_until_published() {
    let kb = key(2);
    let mut bob = signed_next(2, 2);
    for i in 0..7 {
        commit_at_level(&mut bob, i, usize::from(i % 4 == 3));
        sign_requested(&mut bob, &kb);
        bob.gc();
    }
    let tip = bob.get_head_hashes()[0];
    assert_eq!(tip.fragment_level(), 0);
    let draft = commit_at_level(&mut bob, 99, 1);
    bob.gc();
    assert!(bob.change_graph.node_by_hash(&tip).is_some());

    let mut audit = signing_doc(&key(3), 3);
    audit.load_incremental(&bob.save()).unwrap();
    assert_eq!(audit.get_heads(), vec![tip]);

    sign_requested(&mut bob, &kb);
    assert!(bob.signing_requests().unwrap().is_empty());
    bob.gc();
    assert!(bob.change_graph.node_by_hash(&tip).is_none());
    let mut carol = signing_doc(&key(3), 3);
    let wire: Vec<u8> = bob
        .fragments(..)
        .into_iter()
        .flat_map(|f| f.bytes)
        .collect();
    carol.load_incremental(&wire).unwrap();
    assert_eq!(carol.get_heads(), vec![draft]);
    audit.load_incremental(&bob.save()).unwrap();
    assert_eq!(audit.get_heads(), vec![draft]);
}

#[test]
fn a_bundle_with_damaged_signatures_is_never_skipped() {
    use crate::storage::load::Error as LoadError;
    use crate::storage::{ChunkType, Header};
    use crate::{AutomergeError, OnPartialLoad};

    let ka = key(1);
    let mut alice = signing_doc(&ka, 1);
    extend_signed(&mut alice, &ka, 4);
    let mut source = signed_next(1, 2);
    source.load_incremental(&signed_wire(&alice)).unwrap();
    let bytes = source.save();
    assert_eq!(bytes[8], u8::from(ChunkType::Bundle));
    let mut body = &bytes[9..];
    leb128::read::unsigned(&mut body).unwrap();
    let framed = |data: &[u8]| {
        let mut out = Vec::new();
        Header::new(ChunkType::Bundle, data).write(&mut out);
        out.extend(data);
        out
    };
    let load = |bytes: &[u8]| {
        let options = crate::automerge::LoadOptions::default()
            .attested(author(&key(8)))
            .unwrap()
            .on_partial_load(OnPartialLoad::Ignore);
        SignedNext::load_signed(bytes, options)
    };
    assert_eq!(load(&framed(body)).unwrap().get_heads(), source.get_heads());

    let earlier = signing_doc(&key(9), 9).save();
    for damaged in [
        framed(&body[..body.len() - 1]),
        framed(&[body, &[1, 64]].concat()),
    ] {
        for stream in [damaged.clone(), [earlier.clone(), damaged].concat()] {
            let error = load(&stream).map(drop).unwrap_err();
            assert!(
                matches!(error, AutomergeError::Load(LoadError::InvalidSignatures(_))),
                "{error:?}"
            );
        }
    }
}
