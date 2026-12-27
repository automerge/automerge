//! Attested handle, signature insertion, and automatic local publication tests.
//!
//! Ported from main. The root [`crate::Automerge`] wraps the generic document
//! as `.0`, which these helpers reach for signing internals.

use ed25519_dalek::{Signer, SigningKey};

use crate::signature::{ed25519, signing_message, Insert};
use crate::signing::Signing as _;
use crate::transaction::{CommitOptions, Transactable};
use crate::{ActorId, Author, Automerge, Change, ChangeHash, ReadDoc, ROOT};

use super::error;
use crate::{SignatureBatchOutcome, SignatureInsertError};

mod actor_binding;
mod author_invariant;
mod batch;
mod fork;
mod fragments;
mod hash_fragments;
mod incoming;
mod ingress;
mod merge;
mod mode;
mod parity;
mod persistence;
mod requests;
mod retained;
mod sync;

/// A deterministic signing key derived from `seed`.
pub(super) fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

/// The author identity (raw verifying key bytes) of `key`.
pub(super) fn author(key: &SigningKey) -> Author<'static> {
    Author::from(key.verifying_key().to_bytes().to_vec())
}

/// An ed25519 signature by `key` over the signing message for `hash`.
pub(super) fn sig(key: &SigningKey, hash: &ChangeHash) -> ed25519::Signature {
    ed25519::Signature::from_bytes(key.sign(&signing_message(hash)).to_bytes())
}

/// Insert `key`'s signature for `hash` into `doc`, panicking if it is rejected.
pub(super) fn sign_doc(doc: &mut Automerge, hash: ChangeHash, key: &SigningKey) {
    insert_one(doc, hash, &sig(key, &hash)).unwrap();
}

pub(super) fn replica(doc: &Automerge, author: Author<'static>, actor: ActorId) -> Automerge {
    let mut remote = Automerge::from_config(crate::Config::default().author(Some(author)))
        .with_actor(actor)
        .unwrap();
    remote.apply_changes(doc.get_changes(&[])).unwrap();
    remote
}

pub(super) fn requested_hashes(doc: &mut Automerge) -> Vec<ChangeHash> {
    doc.signing_requests()
        .unwrap()
        .iter()
        .map(|request| request.hash())
        .collect()
}

/// Whether `doc` has locally published `hash`.
pub(super) fn is_published(doc: &mut Automerge, hash: &ChangeHash) -> bool {
    doc.0.try_attested().unwrap().is_published(hash)
}

/// The unpublished local drafts `doc` is tracking, in commit order.
pub(super) fn drafts(doc: &mut Automerge) -> Vec<ChangeHash> {
    doc.0
        .try_attested()
        .unwrap()
        .state
        .local_drafts
        .iter()
        .map(|(_, hash)| hash)
        .collect()
}

/// An attested document authored by `key` with deterministic `actor`.
pub(super) fn signing_doc(key: &SigningKey, actor: u8) -> Automerge {
    Automerge::from_config(crate::Config::default().attested(author(key)).unwrap())
        .with_actor(ActorId::from([actor]))
        .unwrap()
}

/// How many Ed25519 signatures `doc` retains for `hash`.
pub(super) fn signature_count(doc: &mut Automerge, hash: &ChangeHash) -> usize {
    doc.0
        .try_attested()
        .unwrap()
        .state
        .signatures
        .entries_for_hash(hash)
        .count()
}

/// Push `change` straight into applied history without proof, bypassing
/// admission: a deliberate ingress violation.
pub(super) fn inject_applied_change(doc: &mut Automerge, change: &Change) {
    let doc = &mut doc.0;
    doc.put_actor_refs(std::slice::from_ref(change.actor_id()));
    doc.update_history(change);
    doc.attestation
        .changes_added(&doc.change_graph, &doc.authors, [change.hash()]);
}

/// Every proof-ready fragment of `doc`, as one signed wire stream.
pub(super) fn signed_wire(doc: &Automerge) -> Vec<u8> {
    doc.fragments(..)
        .into_iter()
        .flat_map(|f| f.bytes)
        .collect()
}

/// `content` carrying `entries`, i.e. a proof-bearing group as it travels
/// on the wire: a bundle signed in place, anything else followed by one
/// signatures chunk.
pub(super) fn attach(
    content: &[u8],
    entries: impl IntoIterator<Item = (ChangeHash, crate::Signature)>,
) -> Vec<u8> {
    let entries: Vec<_> = entries.into_iter().collect();
    if let Ok(mut bundle) = crate::Bundle::try_from(content) {
        let ids: std::collections::HashMap<ChangeHash, crate::ChangeId> = bundle
            .to_changes()
            .unwrap()
            .iter()
            .map(|c| {
                (
                    c.hash(),
                    crate::ChangeId::from_doc_seq(c.seq(), c.actor_id().clone(), 0),
                )
            })
            .collect();
        bundle
            .sign(entries.into_iter().map(|(h, s)| (ids[&h].clone(), h, s)))
            .unwrap();
        return bundle.bytes();
    }
    let chunk = crate::storage::signatures::SignaturesChunk::encode(
        crate::storage::signatures::HashEntries::canonicalize(entries).unwrap(),
    );
    [content, chunk.bytes()].concat()
}

/// A chunk of `chunk_type` framed with a valid header and checksum.
pub(super) fn framed(chunk_type: crate::storage::ChunkType, body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    crate::storage::Header::new(chunk_type, body).write(&mut bytes);
    bytes.extend_from_slice(body);
    bytes
}

pub(super) fn sorted(hashes: &[ChangeHash]) -> Vec<ChangeHash> {
    let mut hashes = hashes.to_vec();
    hashes.sort_unstable();
    hashes
}

/// Insert `sig` for `hash` into `doc` through the batch API, returning that
/// one entry's insertion outcome.
pub(super) fn insert_one(
    doc: &mut Automerge,
    hash: ChangeHash,
    sig: &ed25519::Signature,
) -> Result<Insert, SignatureInsertError> {
    match doc.insert_signatures([(hash, *sig)]) {
        SignatureBatchOutcome::Completed { mut insertions }
        | SignatureBatchOutcome::PublicationFailed { mut insertions, .. } => {
            insertions
                .pop()
                .expect("one input yields one outcome")
                .result
        }
        SignatureBatchOutcome::Rejected { error } => panic!("batch rejected: {error}"),
    }
}

/// Commit `put(ROOT, "value", value)` onto `heads` at fragment level `level`.
///
/// A change's "level" is the number of leading zero bytes in its hash, i.e.
/// [`ChangeHash::fragment_level`]. Since the hash covers the commit time, this
/// varies the commit time until the resulting hash lands on `level`, then keeps
/// that transaction.
pub(super) fn append_at_level(
    doc: &mut Automerge,
    heads: Option<&[ChangeHash]>,
    value: i64,
    level: usize,
) -> ChangeHash {
    for time in 0..10_000 {
        let mut next = doc.clone();
        let mut tx = match heads {
            Some(heads) => next.transaction_at(heads).unwrap(),
            None => next.transaction(),
        };
        tx.put(ROOT, "value", value).unwrap();
        let hash = tx.commit_with(CommitOptions::default().with_time(time));
        let hash = hash.unwrap();
        if hash.fragment_level() == level {
            *doc = next;
            return hash;
        }
    }
    panic!("fixture level search exhausted for level {level}");
}

/// An attested document authored by `key`, plus its first level-0 change.
fn signed_by(key: &SigningKey) -> (Automerge, ChangeHash) {
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(key)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let first = append_at_level(&mut doc, None, 1, 0);
    (doc, first)
}

#[test]
fn unattested_document_rejects_try_attested_without_converting() {
    let mut doc = Automerge::new().with_actor(ActorId::from([1])).unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "value", 1).unwrap();
    tx.commit();
    let heads = doc.get_heads();
    assert!(matches!(doc.0.try_attested(), Err(error::NotAttested)));
    assert_eq!(doc.get_heads(), heads);
}

#[test]
fn local_edits_are_visible_immediately_and_published_automatically_when_signed() {
    let k = key(7);
    let (mut doc, a1) = signed_by(&k);

    assert_eq!(doc.get_heads(), [a1]);
    assert_eq!(doc.get(ROOT, "value").unwrap().unwrap().0, 1.into());
    assert!(!is_published(&mut doc, &a1));

    assert_eq!(
        insert_one(&mut doc, a1, &sig(&k, &a1)).unwrap(),
        Insert::Stored
    );
    assert!(is_published(&mut doc, &a1));
}

#[test]
fn signature_by_other_than_recorded_author_is_a_verification_error() {
    let alice = key(7);
    let bob = key(8);
    let (mut doc, a1) = signed_by(&alice);

    assert!(matches!(
        insert_one(&mut doc, a1, &sig(&bob, &a1)),
        Err(error::InsertSignature::Verification { change, .. }) if change == a1
    ));
}

#[test]
fn signature_for_hash_outside_the_document_is_unknown_change() {
    let alice = key(7);
    let (mut doc, _) = signed_by(&alice);
    let unknown = ChangeHash([0xff; 32]);

    assert!(matches!(
        insert_one(&mut doc, unknown, &sig(&alice, &unknown)),
        Err(error::InsertSignature::UnknownChange { change }) if change == unknown
    ));
}

/// Build Bob's signed change on top of `a1`, deliver its wire bytes to `doc`,
/// and return the hash plus bytes. It depends on the unpublished `a1`, so it
/// stays pending until `a1` is signed and the bytes are redelivered.
fn pending_group_from_bob(
    doc: &mut Automerge,
    a1: ChangeHash,
    bob: &SigningKey,
) -> (ChangeHash, Vec<u8>) {
    let mut bobs = Automerge::from_config(crate::Config::default().author(Some(author(bob))))
        .with_actor(ActorId::from([2]))
        .unwrap();
    bobs.apply_changes([doc.get_change_by_hash(&a1).unwrap()])
        .unwrap();
    let b1 = append_at_level(&mut bobs, None, 2, 0);
    let bytes = attach(
        bobs.get_change_by_hash(&b1).unwrap().raw_bytes(),
        [(b1, crate::Signature::ed25519(sig(bob, &b1)))],
    );
    assert_eq!(doc.load_incremental(&bytes).unwrap(), 0);
    (b1, bytes)
}

#[test]
fn signature_for_a_pending_incoming_change_is_unknown_change() {
    let alice = key(7);
    let bob = key(8);
    let mut doc =
        Automerge::from_config(crate::Config::default().attested(author(&alice)).unwrap())
            .with_actor(ActorId::from([1]))
            .unwrap();
    let a1 = append_at_level(&mut doc, None, 1, 0);
    let (b1, _) = pending_group_from_bob(&mut doc, a1, &bob);

    assert!(matches!(
        insert_one(&mut doc, b1, &sig(&bob, &b1)),
        Err(error::InsertSignature::UnknownChange { change }) if change == b1
    ));
}

#[test]
fn publishing_the_dependency_admits_the_pending_group_under_its_recorded_author() {
    let alice = key(7);
    let bob = key(8);
    let mut doc =
        Automerge::from_config(crate::Config::default().attested(author(&alice)).unwrap())
            .with_actor(ActorId::from([1]))
            .unwrap();
    let a1 = append_at_level(&mut doc, None, 1, 0);
    let (b1, b1_bytes) = pending_group_from_bob(&mut doc, a1, &bob);

    sign_doc(&mut doc, a1, &alice);
    doc.load_incremental(&b1_bytes).unwrap();
    assert!(is_published(&mut doc, &a1));
    assert!(is_published(&mut doc, &b1));
    assert_eq!(
        doc.get_author_for_actor(&ActorId::from([2])),
        Some(author(&bob))
    );
    // `b1`'s recorded author is Bob, so only Bob's signature verifies it.
    assert!(matches!(
        insert_one(&mut doc, b1, &sig(&alice, &b1)),
        Err(error::InsertSignature::Verification { change, .. }) if change == b1
    ));
}

#[test]
#[allow(deprecated)]
fn publication_survives_actor_shift_and_rolled_back_transaction() {
    let k = key(7);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([2]))
        .unwrap();
    let first = append_at_level(&mut doc, None, 1, 0);
    sign_doc(&mut doc, first, &k);
    assert!(is_published(&mut doc, &first));

    doc.set_actor(ActorId::from([0])).unwrap();
    {
        let mut tx = doc.transaction();
        tx.put(ROOT, "value", 2).unwrap();
        assert_eq!(tx.rollback(), 1);
    }

    assert!(is_published(&mut doc, &first));
}

#[test]
fn clone_copies_publication_and_later_signatures_do_not_leak_between_copies() {
    let k = key(7);
    let (mut doc, first) = signed_by(&k);
    sign_doc(&mut doc, first, &k);
    let second = append_at_level(&mut doc, None, 3, 0);

    let mut cloned = doc.clone();
    assert!(is_published(&mut cloned, &first));
    assert!(!is_published(&mut cloned, &second));

    sign_doc(&mut cloned, second, &k);
    assert!(is_published(&mut cloned, &second));
    assert!(!is_published(&mut doc, &second));
}

#[test]
fn publication_waits_for_the_gap_in_a_partially_signed_chain() {
    let k1 = key(1);
    let mut chain = Automerge::from_config(crate::Config::default().attested(author(&k1)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let c0 = append_at_level(&mut chain, None, 1, 0);
    let c1 = append_at_level(&mut chain, None, 2, 0);
    let c2 = append_at_level(&mut chain, None, 3, 0);

    sign_doc(&mut chain, c0, &k1);
    sign_doc(&mut chain, c2, &k1);
    assert!(is_published(&mut chain, &c0));
    assert!(!is_published(&mut chain, &c1));
    assert!(!is_published(&mut chain, &c2));

    sign_doc(&mut chain, c1, &k1);
    assert!(is_published(&mut chain, &c1));
    assert!(is_published(&mut chain, &c2));
}

#[test]
#[allow(deprecated)]
fn local_fallback_is_published_while_its_container_waits_on_an_unpublished_boundary() {
    let k1 = key(1);

    // `c` contains {a, c} but depends on boundary `b` from another actor.
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k1)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    doc.set_actor(ActorId::from([2])).unwrap();
    let b = append_at_level(&mut doc, Some(&[]), 2, 1);
    doc.set_actor(ActorId::from([1])).unwrap();
    let c = append_at_level(&mut doc, Some(&[a, b]), 3, 1);

    sign_doc(&mut doc, c, &k1);
    assert!(!is_published(&mut doc, &a));
    assert!(!is_published(&mut doc, &c));
    assert_eq!(doc.fragments(..).len(), 1);

    // Signing fallback `a` publishes `a` even though container `{a, c}` is already
    // ready for outgoing export while waiting on unpublished boundary `b`.
    sign_doc(&mut doc, a, &k1);
    assert!(is_published(&mut doc, &a));
    assert!(!is_published(&mut doc, &b));
    assert!(!is_published(&mut doc, &c));

    // Signing the boundary completes publication and reclaims sig(a).
    sign_doc(&mut doc, b, &k1);
    assert!(is_published(&mut doc, &b));
    assert!(is_published(&mut doc, &c));
    assert_eq!(doc.0.try_attested().unwrap().state.signatures.len(), 2);
}

/// A change by `alice` under actor `[9]`, made on a separate document.
fn forged_by(alice: &Author<'static>) -> (ChangeHash, Change) {
    let mut remote = Automerge::from_config(crate::Config::default().author(Some(alice.clone())))
        .with_actor(ActorId::from([9]))
        .unwrap();
    let mut tx = remote.transaction();
    tx.put(ROOT, "sneaky", "forged").unwrap();
    let hash = tx.commit().unwrap();
    (hash, remote.get_change_by_hash(&hash).unwrap())
}

#[test]
fn required_signatures_omits_an_injected_non_local_change_with_the_local_author() {
    let k1 = key(1);
    let alice = author(&k1);
    let (_, remote_change) = forged_by(&alice);

    // Even if an unverified non-local change bearing `alice`'s author somehow
    // entered `ChangeGraph` directly, it was not locally authored in `doc` and
    // must never be returned by `required_signatures`.
    let mut doc = Automerge::from_config(crate::Config::default().attested(alice).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    inject_applied_change(&mut doc, &remote_change);

    assert!(requested_hashes(&mut doc).is_empty());
    assert!(!doc.has_unpublished_changes());
}

#[test]
fn signing_requests_track_a_local_commit_until_it_is_signed() {
    let k1 = key(1);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k1)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();

    let local_hash = append_at_level(&mut doc, None, 10, 0);

    assert_eq!(requested_hashes(&mut doc), [local_hash]);
    sign_doc(&mut doc, local_hash, &k1);
    assert!(requested_hashes(&mut doc).is_empty());
    assert!(is_published(&mut doc, &local_hash));
}

#[test]
fn a_local_commit_depending_on_injected_history_is_requested_but_never_publishes() {
    let k1 = key(1);
    let alice = author(&k1);
    let (remote_hash, remote_change) = forged_by(&alice);
    let mut doc = Automerge::from_config(crate::Config::default().attested(alice).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    inject_applied_change(&mut doc, &remote_change);

    // Local signatures are requested even when publication is blocked by
    // injected history. The imported hash never becomes eligible.
    let dependent = append_at_level(&mut doc, Some(&[remote_hash]), 11, 0);
    let local_hash = append_at_level(&mut doc, Some(&[]), 10, 0);
    let mut expected = vec![local_hash, dependent];
    expected.sort_unstable();
    assert_eq!(requested_hashes(&mut doc), expected);

    sign_doc(&mut doc, local_hash, &k1);
    assert!(is_published(&mut doc, &local_hash));
    assert!(!is_published(&mut doc, &dependent));
    assert_eq!(requested_hashes(&mut doc), [dependent]);

    sign_doc(&mut doc, dependent, &k1);
    assert!(requested_hashes(&mut doc).is_empty());
    assert!(!is_published(&mut doc, &dependent));
    assert!(doc.has_unpublished_changes());
}

#[test]
fn with_attestation_skips_the_callback_on_an_unattested_document() {
    let mut unsigned = Automerge::new();
    assert!(!unsigned
        .0
        .with_attestation::<bool>(|_| panic!("unsigned callback")));
    assert!(matches!(
        unsigned
            .0
            .try_with_attestation::<()>(|_| panic!("unsigned callback")),
        Err(error::NotAttested)
    ));
}

#[test]
fn with_attestation_runs_the_callback_with_attested_access() {
    let mut doc =
        Automerge::from_config(crate::Config::default().attested(author(&key(7))).unwrap());
    let hash = append_at_level(&mut doc, None, 1, 0);
    let value = doc
        .0
        .try_with_attestation(|signing| {
            assert!(!signing.is_published(&hash));
            signing
                .signing_requests()
                .iter()
                .any(|request| request.hash() == hash)
        })
        .unwrap();
    assert!(value);
    assert_eq!(doc.0.with_attestation(|_| 7usize), 7);
}

#[test]
fn when_attested_skips_the_closure_on_an_unattested_document() {
    use std::cell::Cell;
    let unsigned = Automerge::new();
    let calls = Cell::new(0);
    assert_eq!(
        unsigned.0.attestation.when_attested(|| {
            calls.set(calls.get() + 1);
            Err::<(), &str>("never evaluated")
        }),
        Ok(())
    );
    assert_eq!(calls.get(), 0);
}

#[test]
fn when_attested_propagates_ok_and_err_from_the_closure() {
    use std::cell::Cell;
    let required =
        Automerge::from_config(crate::Config::default().attested(author(&key(7))).unwrap());
    let calls = Cell::new(0);
    assert_eq!(
        required.0.attestation.when_attested(|| {
            calls.set(calls.get() + 1);
            Ok::<(), &str>(())
        }),
        Ok(())
    );
    assert_eq!(calls.get(), 1);
    assert_eq!(
        required.0.attestation.when_attested(|| {
            calls.set(calls.get() + 1);
            Err::<(), &str>("rejected")
        }),
        Err("rejected")
    );
    assert_eq!(calls.get(), 2);
}
