//! Signed save, snapshot and incremental persistence tests.
//!
//! An attested document saves its published cover as fragment bundles, each
//! followed by its proof. Loaders still accept main's signed snapshot, a
//! document chunk followed by one signatures chunk, which
//! [`snapshot_with_entries`] builds.

use std::collections::HashMap;

use crate::signature::error::AttestationError;
use crate::storage::ChunkType;
use crate::{AutoCommit, AutomergeError, Change, LoadOptions, OnPartialLoad, ReadDoc, Signature};

use super::*;

fn load_opts(seed: u8) -> LoadOptions {
    LoadOptions::new().attested(author(&key(seed))).unwrap()
}

fn signed(k: &SigningKey, hash: &ChangeHash) -> (ChangeHash, Signature) {
    (*hash, Signature::ed25519(sig(k, hash)))
}

fn saved_groups(bytes: &[u8]) -> Vec<crate::LoadedGroup> {
    crate::storage::load::parse_groups(bytes, false).unwrap()
}

/// Every change the saved groups hold, sorted.
fn saved_hashes(bytes: &[u8]) -> Vec<ChangeHash> {
    let hashes: Vec<_> = saved_groups(bytes)
        .iter()
        .flat_map(|group| group.changes().iter().map(Change::hash))
        .collect();
    sorted(&hashes)
}

fn chunk_types(bytes: &[u8]) -> Vec<ChunkType> {
    use crate::storage::{parse::Input, Chunk};
    let mut input = Input::new(bytes);
    let mut types = Vec::new();
    while !input.is_empty() {
        let (rest, chunk) = Chunk::parse(input).unwrap();
        types.push(match chunk {
            Chunk::Document(_) => ChunkType::Document,
            Chunk::Change(_) => ChunkType::Change,
            Chunk::CompressedChange(..) => ChunkType::Compressed,
            Chunk::BundleV0(_) => ChunkType::BundleV0,
            Chunk::Bundle(..) => ChunkType::Bundle,
            Chunk::Signatures(_) => ChunkType::Signatures,
        });
        input = rest.reset();
    }
    types
}

fn every_group_is_signed(bytes: &[u8]) -> bool {
    saved_groups(bytes).iter().all(|group| group.is_signed())
}

/// A correctly checksummed chunk with an arbitrary (possibly unknown) type tag.
fn framed_raw(tag: u8, body: &[u8]) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let mut hashed = vec![tag];
    leb128::write::unsigned(&mut hashed, body.len() as u64).unwrap();
    hashed.extend_from_slice(body);
    let hash = Sha256::digest(&hashed);
    let mut bytes = vec![0x85, 0x6f, 0x4a, 0x83];
    bytes.extend_from_slice(&hash[..4]);
    bytes.extend_from_slice(&hashed);
    bytes
}

/// `doc`'s applied history as an uncompressed document chunk.
fn document_chunk(doc: &Automerge) -> Vec<u8> {
    crate::storage::Document::new(
        &doc.0.ops,
        &doc.0.change_graph,
        crate::storage::document::CompressConfig::None,
    )
    .into_bytes()
}

/// Encode `doc`'s applied history as an unsigned snapshot followed by one
/// signatures chunk holding `entries`.
fn snapshot_with_entries(
    doc: &Automerge,
    entries: impl IntoIterator<Item = (ChangeHash, Signature)>,
) -> Vec<u8> {
    attach(&document_chunk(doc), entries)
}

/// `doc`'s history as a signed snapshot, every change signed by `k`.
fn signed_snapshot(doc: &Automerge, k: &SigningKey) -> Vec<u8> {
    let hashes: Vec<_> = doc.get_changes(&[]).iter().map(Change::hash).collect();
    snapshot_with_entries(doc, hashes.iter().map(|hash| signed(k, hash)))
}

/// `bytes` with the one occurrence of `from` replaced by `to`, which has the
/// same length.
fn replace_once(bytes: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
    assert_eq!(from.len(), to.len());
    let at: Vec<usize> = bytes
        .windows(from.len())
        .enumerate()
        .filter(|(_, window)| *window == from)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(at.len(), 1, "pattern must occur exactly once");
    let mut out = bytes.to_vec();
    out[at[0]..at[0] + to.len()].copy_from_slice(to);
    out
}

/// A document chunk with its body edited by `edit`, reframed with a valid
/// checksum.
fn edited_document_chunk(document: &[u8], edit: impl FnOnce(&[u8]) -> Vec<u8>) -> Vec<u8> {
    let (rest, crate::storage::Chunk::Document(_)) =
        crate::storage::Chunk::parse(crate::storage::parse::Input::new(document)).unwrap()
    else {
        panic!("expected a document chunk");
    };
    assert!(rest.is_empty());
    let mut header_len = 8 + 1;
    let mut len_bytes = &document[header_len..];
    let body_len = leb128::read::unsigned(&mut len_bytes).unwrap() as usize;
    header_len = document.len() - len_bytes.len();
    assert_eq!(document.len() - header_len, body_len);
    framed(ChunkType::Document, &edit(&document[header_len..]))
}

/// An attested document holding one published change and one unsigned draft.
fn one_published_one_draft(k: &SigningKey) -> (Automerge, [ChangeHash; 2]) {
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    let b = append_at_level(&mut doc, None, 2, 0);
    sign_doc(&mut doc, a, k);
    assert!(is_published(&mut doc, &a));
    assert!(!is_published(&mut doc, &b));
    (doc, [a, b])
}

/// The document chunk of an attested document holding one published change.
fn published_snapshot_split(k: &SigningKey) -> (ChangeHash, Vec<u8>) {
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    sign_doc(&mut doc, a, k);
    (a, document_chunk(&doc))
}

#[test]
fn signed_save_contains_a_document_chunk_followed_by_a_signatures_chunk() {
    let (doc, _) = one_published_one_draft(&key(1));
    assert_eq!(
        chunk_types(&doc.save()),
        [ChunkType::Document, ChunkType::Signatures]
    );
}

#[test]
fn saving_does_not_disturb_the_sources_draft_or_request() {
    let (mut doc, [_, b]) = one_published_one_draft(&key(1));
    let _ = doc.save();
    assert_eq!(doc.get_heads(), [b]);
    assert_eq!(requested_hashes(&mut doc), [b]);
}

#[test]
fn a_signed_save_reloads_as_fully_published_history_without_drafts() {
    let (doc, [a, _]) = one_published_one_draft(&key(1));
    let bytes = doc.save();

    let mut loaded = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();
    assert_eq!(loaded.get_heads(), [a]);
    assert_eq!(
        loaded.get_change_by_hash(&a).unwrap().raw_bytes(),
        doc.get_change_by_hash(&a).unwrap().raw_bytes()
    );
    assert!(is_published(&mut loaded, &a));
    assert!(!loaded.has_unpublished_changes());
    assert!(loaded.signing_requests().unwrap().is_empty());
    assert!(drafts(&mut loaded).is_empty());
    assert_eq!(loaded.get(ROOT, "value").unwrap().unwrap().0, 1.into());

    // Re-export from the reloaded copy yields a save a third peer accepts.
    let third = Automerge::load_with_options(&loaded.save(), load_opts(201)).unwrap();
    assert_eq!(third.get_heads(), [a]);
}

#[test]
fn a_signed_snapshot_reloads_as_fully_published_history() {
    let k = key(1);
    let (a, document) = published_snapshot_split(&k);
    let snapshot = attach(&document, [signed(&k, &a)]);

    let mut loaded = Automerge::load_with_options(&snapshot, load_opts(200)).unwrap();
    assert_eq!(loaded.get_heads(), [a]);
    assert!(is_published(&mut loaded, &a));
    assert!(!loaded.has_unpublished_changes());
    let third = Automerge::load_with_options(&loaded.save(), load_opts(201)).unwrap();
    assert_eq!(third.get_heads(), [a]);
}

#[test]
fn unattested_loaders_reject_a_signed_save() {
    let (doc, _) = one_published_one_draft(&key(1));
    let (a, document) = published_snapshot_split(&key(1));
    let snapshot = attach(&document, [signed(&key(1), &a)]);

    for bytes in [doc.save(), snapshot] {
        assert!(Automerge::load(&bytes).is_err());
        let mut unsigned = Automerge::new();
        assert!(unsigned.load_incremental(&bytes).is_err());
        assert!(unsigned.get_heads().is_empty());
    }
}

#[test]
fn empty_signed_save_round_trips() {
    let doc = Automerge::from_config(crate::Config::default().attested(author(&key(1))).unwrap());
    let bytes = doc.save();
    assert_eq!(
        chunk_types(&bytes),
        [ChunkType::Document, ChunkType::Signatures]
    );
    let loaded = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();
    assert!(loaded.get_heads().is_empty());
    assert!(loaded.0.attestation.is_attested());
    assert!(!loaded.has_unpublished_changes());
}

#[test]
fn unattested_loader_rejects_an_empty_signed_save() {
    let doc = Automerge::from_config(crate::Config::default().attested(author(&key(1))).unwrap());
    assert!(Automerge::load(&doc.save()).is_err());
}

#[test]
fn unsigned_loader_rejects_an_empty_signed_snapshot() {
    let empty = Automerge::from_config(crate::Config::default().attested(author(&key(1))).unwrap());
    let snapshot = snapshot_with_entries(&empty, []);
    assert!(Automerge::load(&snapshot).is_err());
    let loaded = Automerge::load_with_options(&snapshot, load_opts(200)).unwrap();
    assert!(loaded.get_heads().is_empty());
    assert!(loaded.0.attestation.is_attested());
}

#[test]
fn attested_loader_rejects_a_bare_unsigned_snapshot() {
    let unsigned = Automerge::new().save();
    assert!(matches!(
        crate::storage::Chunk::parse(crate::storage::parse::Input::new(&unsigned)),
        Ok((rest, crate::storage::Chunk::Document(_))) if rest.is_empty()
    ));
    assert!(matches!(
        Automerge::load_with_options(&unsigned, load_opts(200)),
        Err(AutomergeError::Signing(
            AttestationError::UnauthenticatedChanges
        ))
    ));
    // Unsigned fixtures unchanged.
    assert_eq!(Automerge::new().save(), unsigned);
    assert!(Automerge::load(&unsigned).unwrap().get_heads().is_empty());
}

#[test]
fn required_receiver_accepts_a_signed_empty_save_incrementally() {
    let empty = Automerge::from_config(crate::Config::default().attested(author(&key(1))).unwrap());
    for bytes in [empty.save(), snapshot_with_entries(&empty, [])] {
        let mut receiver =
            Automerge::from_config(crate::Config::default().attested(author(&key(3))).unwrap());
        assert_eq!(receiver.load_incremental(&bytes).unwrap(), 0);
    }
}

#[test]
fn attested_receiver_rejects_a_bare_snapshot_incrementally() {
    let unsigned = Automerge::new().save();
    let mut receiver =
        Automerge::from_config(crate::Config::default().attested(author(&key(3))).unwrap());
    assert!(matches!(
        receiver.load_incremental(&unsigned),
        Err(AutomergeError::Signing(
            AttestationError::UnauthenticatedChanges
        ))
    ));
}

#[test]
#[allow(deprecated)]
fn ready_unpublished_cover_does_not_hide_published_fallback_in_snapshot() {
    let k = key(1);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    // F = loose a (published); G = hard fragment {a, c} over boundary b (unpublished).
    let a = append_at_level(&mut doc, None, 1, 0);
    doc.set_actor(ActorId::from([2])).unwrap();
    let b = append_at_level(&mut doc, Some(&[]), 2, 1);
    doc.set_actor(ActorId::from([1])).unwrap();
    let c = append_at_level(&mut doc, Some(&[a, b]), 3, 1);
    sign_doc(&mut doc, c, &k); // G = {a, c} is ready, blocked on b.
    sign_doc(&mut doc, a, &k); // F = {a} published.
    assert!(is_published(&mut doc, &a));
    assert!(!is_published(&mut doc, &c));
    assert_eq!(doc.fragments(..).len(), 1, "ready G is exportable");

    let bytes = doc.save();
    let mut loaded = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();
    assert_eq!(loaded.get_heads(), [a]);
    assert!(is_published(&mut loaded, &a));

    // Publish b (hence c), then the save carries everything and reloads.
    sign_doc(&mut doc, b, &k);
    assert!(is_published(&mut doc, &c));
    let bytes = doc.save();
    let mut loaded = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();
    assert_eq!(loaded.get_heads(), doc.get_heads());
    for hash in [a, b, c] {
        assert!(is_published(&mut loaded, &hash));
    }
    let reexport = loaded.save();
    let third = Automerge::load_with_options(&reexport, load_opts(201)).unwrap();
    assert_eq!(third.get_heads(), doc.get_heads());
}

#[test]
fn bare_snapshot_without_proof_is_rejected() {
    let (_, document) = published_snapshot_split(&key(1));
    assert!(Automerge::load_with_options(&document, load_opts(200)).is_err());
}

#[test]
fn empty_proof_for_nonempty_history_is_rejected() {
    let (_, document) = published_snapshot_split(&key(1));
    let empty = [
        document.as_slice(),
        framed(ChunkType::Signatures, &[0]).as_slice(),
    ]
    .concat();
    assert!(Automerge::load_with_options(&empty, load_opts(200)).is_err());
}

#[test]
fn proof_from_the_wrong_key_is_rejected() {
    let (a, document) = published_snapshot_split(&key(1));
    let wrong = attach(&document, [signed(&key(9), &a)]);
    assert!(Automerge::load_with_options(&wrong, load_opts(200)).is_err());
}

#[test]
fn malformed_signatures_chunk_is_rejected_under_both_partial_load_policies() {
    let (_, document) = published_snapshot_split(&key(1));
    let malformed = [
        document.as_slice(),
        framed(ChunkType::Signatures, &[1]).as_slice(),
    ]
    .concat();
    for policy in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
        assert!(
            Automerge::load_with_options(&malformed, load_opts(200).on_partial_load(policy))
                .is_err(),
            "{policy:?}"
        );
    }
}

#[test]
fn valid_proof_with_garbage_extra_entries_loads() {
    let k = key(1);
    let (a, document) = published_snapshot_split(&k);
    let extras = attach(
        &document,
        [
            signed(&k, &a),
            signed(&key(9), &a),
            (ChangeHash([7; 32]), Signature::ed25519(sig(&key(9), &a))),
        ],
    );
    let mut loaded = Automerge::load_with_options(&extras, load_opts(200)).unwrap();
    assert!(is_published(&mut loaded, &a));
}

#[test]
fn dont_check_does_not_grant_publication_to_an_unsigned_snapshot() {
    let (_, document) = published_snapshot_split(&key(1));
    let empty = [
        document.as_slice(),
        framed(ChunkType::Signatures, &[0]).as_slice(),
    ]
    .concat();
    assert!(Automerge::load_with_options(
        &empty,
        load_opts(200).verification_mode(crate::VerificationMode::DontCheck)
    )
    .is_err());
}

/// Frontier signatures authenticate transitive history, but cannot bridge
/// an actor sequence whose predecessor lies on an unrelated branch.
#[test]
#[allow(deprecated)]
fn signed_snapshots_require_predecessor_ancestry_not_a_direct_edge() {
    let kx = key(1);
    let ky = key(2);
    let mut doc = Automerge::from_config(crate::Config::default().author(Some(author(&kx))))
        .with_actor(ActorId::from([1]))
        .unwrap();
    let x1 = append_at_level(&mut doc, None, 1, 0);
    let mut other = doc.fork_with_author(Some(author(&ky))).unwrap();
    other.set_actor(ActorId::from([2])).unwrap();
    let y1 = append_at_level(&mut other, None, 2, 0);
    doc.merge(&mut other).unwrap();
    let x2 = append_at_level(&mut doc, Some(&[y1]), 3, 0);
    assert_eq!(doc.get_change_by_hash(&x2).unwrap().deps(), &[y1]);
    let bytes = snapshot_with_entries(&doc, [signed(&kx, &x1), signed(&ky, &y1), signed(&kx, &x2)]);
    let loaded = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();
    assert_eq!(loaded.get_heads(), [x2]);

    // X:2 now starts an independent branch. Its actor and signature still
    // match X:1, but neither is evidence of a causal path.
    let mut branch = Automerge::from_config(crate::Config::default().author(Some(author(&ky))))
        .with_actor(ActorId::from([2]))
        .unwrap();
    let root = append_at_level(&mut branch, None, 2, 0);
    let tip = append_at_level(&mut branch, None, 3, 0);
    let mut expanded = crate::ExpandedChange::from(&branch.get_change_by_hash(&tip).unwrap());
    expanded.actor_id = ActorId::from([1]);
    expanded.hash = None;
    let unrelated = Change::from(expanded);
    let mut detached = Automerge::new();
    detached
        .apply_changes([doc.get_change_by_hash(&x1).unwrap()])
        .unwrap();
    detached
        .apply_changes([branch.get_change_by_hash(&root).unwrap(), unrelated.clone()])
        .unwrap();
    let bytes = snapshot_with_entries(
        &detached,
        [(x1, &kx), (root, &ky), (unrelated.hash(), &kx)]
            .map(|(h, k)| (h, Signature::ed25519(sig(k, &h)))),
    );
    for mode in [
        crate::VerificationMode::Check,
        crate::VerificationMode::DontCheck,
    ] {
        let error = Automerge::load_with_options(&bytes, load_opts(200).verification_mode(mode))
            .expect_err("chain-incomplete signed snapshot must be rejected");
        assert!(
            matches!(
                error,
                AutomergeError::Signing(AttestationError::InvalidFragment(
                    crate::signature::error::InvalidFragment::BrokenActorChain(h)
                )) if h == unrelated.hash()
            ),
            "{mode:?}: {error:?}"
        );
        let mut receiver = Automerge::from_config(
            crate::Config::default()
                .attested(author(&key(200)))
                .unwrap(),
        );
        assert!(receiver.load_incremental(&bytes).is_err());
        assert!(receiver.get_heads().is_empty());
    }
}

/// Two published changes by one author, with the signed save and the
/// document chunk of their history.
fn two_published_with_document(k: &SigningKey) -> (Automerge, [ChangeHash; 2], Vec<u8>, Vec<u8>) {
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    let b = append_at_level(&mut doc, None, 2, 0);
    sign_doc(&mut doc, a, k);
    sign_doc(&mut doc, b, k);
    let honest = doc.save();
    let document = document_chunk(&doc);
    (doc, [a, b], honest, document)
}

/// A tampered signed snapshot must fail before any receiver mutation: neither
/// an initial signed load nor an incremental load into a receiver holding the
/// honest history plus a draft may change anything. Returns the initial-load
/// error so callers can pin its variant.
#[allow(deprecated)]
fn assert_tampered_snapshot_rejected(
    bytes: &[u8],
    honest: &[u8],
    k: &SigningKey,
    published: ChangeHash,
    absent: &[ChangeHash],
) -> AutomergeError {
    let error = Automerge::load_with_options(bytes, load_opts(200))
        .expect_err("tampered snapshot must be rejected");

    let mut receiver = Automerge::load_with_options(honest, load_opts(200)).unwrap();
    receiver.set_actor(ActorId::from([200])).unwrap();
    let draft = append_at_level(&mut receiver, None, 7, 0);
    let heads_before = receiver.get_heads();
    let published_before = is_published(&mut receiver, &published);
    let before = receiver.view_point();
    assert!(receiver.load_incremental(bytes).is_err());
    assert_eq!(receiver.get_heads(), heads_before);
    assert_eq!(is_published(&mut receiver, &published), published_before);
    assert!(!is_published(&mut receiver, &draft));
    assert!(receiver.diff(before, receiver.view_point()).is_empty());
    for hash in absent {
        assert!(receiver.get_change_by_hash(hash).is_none());
    }
    assert!(receiver.get_author_for_actor(&ActorId::from([1])) == Some(author(k)));

    // The honest save still loads, pinning that only the tampering failed.
    assert_eq!(
        Automerge::load_with_options(honest, load_opts(200))
            .unwrap()
            .get_heads(),
        [published]
    );
    error
}

/// A proof for the head produced by a key that is not the bound author.
#[test]
fn foreign_proof_on_the_head_is_rejected() {
    let k = key(1);
    let mallory = key(9);
    let (_doc, [a, b], honest, document) = two_published_with_document(&k);
    let foreign_proof = attach(&document, [signed(&k, &a), signed(&mallory, &b)]);
    assert_tampered_snapshot_rejected(&foreign_proof, &honest, &k, b, &[]);
}

/// An author footer swapped on seq 1 while the snapshot still claims the
/// honest hashes: reconstruction detects the mismatch, and Mallory's proof for
/// the claimed hash cannot repair it.
#[test]
fn swapped_seq_one_author_footer_is_rejected() {
    let k = key(1);
    let mallory = key(9);
    let (_doc, [a, b], honest, _document) = two_published_with_document(&k);
    let mut single = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let only = append_at_level(&mut single, None, 1, 0);
    assert_eq!(only, a, "same deterministic first change");
    let honest_footer = crate::change::encode_author_footer(&Some(author(&k)));
    let forged_footer = crate::change::encode_author_footer(&Some(author(&mallory)));
    let forged = edited_document_chunk(&document_chunk(&single), |body| {
        replace_once(body, &honest_footer, &forged_footer)
    });
    let swapped = attach(&forged, [signed(&mallory, &a)]);
    assert_tampered_snapshot_rejected(&swapped, &honest, &k, b, &[]);
}

/// An author footer on seq 2 reconstructed from a snapshot breaks the
/// reconstruction rule, whatever proof accompanies it.
#[test]
fn author_footer_on_seq_two_is_rejected() {
    let k = key(1);
    let (doc, [a, b], honest, _document) = two_published_with_document(&k);
    let footer = crate::change::encode_author_footer(&Some(author(&k))).to_vec();
    let with_extra = |extra: Vec<u8>| {
        let mut expanded = crate::ExpandedChange::from(&doc.get_change_by_hash(&b).unwrap());
        expanded.extra_bytes = extra;
        expanded.hash = None;
        Change::from(expanded)
    };
    let forged_b = with_extra(footer.clone());
    assert_eq!(forged_b.seq(), 2);
    assert!(forged_b.author().is_some());
    // A same-length placeholder that is not a footer applies, and its bytes
    // and hash are then swapped for the forged change's in the snapshot.
    let mut placeholder = footer.clone();
    placeholder[0] = 2;
    let stand_in = with_extra(placeholder.clone());
    assert!(stand_in.author().is_none());
    let mut carrier = Automerge::new();
    carrier
        .apply_changes([doc.get_change_by_hash(&a).unwrap(), stand_in.clone()])
        .unwrap();
    let fb = forged_b.hash();
    let forged = edited_document_chunk(&document_chunk(&carrier), |body| {
        let body = replace_once(body, &placeholder, &footer);
        replace_once(&body, &stand_in.hash().0, &fb.0)
    });
    let bytes = attach(&forged, [signed(&k, &a), signed(&k, &fb)]);
    let error = assert_tampered_snapshot_rejected(&bytes, &honest, &k, b, &[fb]);
    assert!(
        matches!(error, AutomergeError::AuthorOnNonInitialSeq(2, _)),
        "{error:?}"
    );
}

/// `StringMigration::ConvertToText` under an attested load creates new local
/// work: an unpublished draft with a request for the configured author. The
/// loaded history stays published and saves omit the migration until signed.
#[test]
#[allow(deprecated)]
fn string_migration_under_attested_load_is_new_local_unpublished_work() {
    let k = key(1);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "s", "hello").unwrap();
    let a = tx.commit().unwrap();
    sign_doc(&mut doc, a, &k);
    let saved = doc.save();
    let snapshot = signed_snapshot(&doc, &k);

    for bytes in [saved, snapshot] {
        let loader = key(200);
        let mut loaded = Automerge::load_with_options(
            &bytes,
            load_opts(200).migrate_strings(crate::StringMigration::ConvertToText),
        )
        .unwrap();
        // The migration is a new local change by the loader, not loaded history.
        let heads = loaded.get_heads();
        assert_eq!(heads.len(), 1);
        let migration = heads[0];
        assert_ne!(migration, a);
        assert!(is_published(&mut loaded, &a));
        assert!(!is_published(&mut loaded, &migration));
        assert!(loaded.has_unpublished_changes());
        assert_eq!(requested_hashes(&mut loaded), [migration]);
        assert_eq!(
            loaded.get_change_by_hash(&migration).unwrap().author(),
            Some(author(&loader))
        );
        let (value, _) = loaded.get(ROOT, "s").unwrap().unwrap();
        assert!(matches!(value, crate::Value::Object(crate::ObjType::Text)));

        // Saving omits the unsigned migration; the original history is intact.
        let resaved = loaded.save();
        let mut reloaded = Automerge::load_with_options(&resaved, load_opts(201)).unwrap();
        assert_eq!(reloaded.get_heads(), [a]);
        assert!(is_published(&mut reloaded, &a));
        assert_eq!(
            reloaded.get(ROOT, "s").unwrap().unwrap().0,
            crate::Value::Scalar(std::borrow::Cow::Owned("hello".into()))
        );

        // Once signed, the migration is published and persists.
        sign_doc(&mut loaded, migration, &loader);
        assert!(!loaded.has_unpublished_changes());
        let published = Automerge::load_with_options(&loaded.save(), load_opts(202)).unwrap();
        assert_eq!(published.get_heads(), [migration]);

        // Without migration configured no local work is manufactured.
        let plain = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();
        assert!(!plain.has_unpublished_changes());
        assert_eq!(plain.get_heads(), [a]);
    }
}

#[test]
#[allow(deprecated)]
fn autocommit_incremental_cursor_tracks_published_emission_only() {
    let k = key(1);
    let mut doc = AutoCommit::from_config(crate::Config::default().attested(author(&k)).unwrap());
    doc.set_actor(ActorId::from([1])).unwrap();
    doc.put(ROOT, "v", 1).unwrap();
    let a = doc.commit().unwrap();
    let a_sig = sig(&k, &a);
    doc.insert_signatures([(a, a_sig)]);
    let full = doc.save();
    assert_eq!(
        chunk_types(&full),
        [ChunkType::Document, ChunkType::Signatures]
    );

    // A local unsigned draft is not emitted and must not move the cursor.
    doc.put(ROOT, "v", 2).unwrap();
    let b = doc.commit().unwrap();
    assert!(doc.save_incremental().is_empty());
    assert!(doc.has_unpublished_changes());

    // Publishing b emits it incrementally with its proof.
    doc.insert_signatures([(b, sig(&k, &b))]);
    let inc = doc.save_incremental();
    assert_eq!(saved_hashes(&inc), [b]);
    assert!(every_group_is_signed(&inc));
    assert!(doc.save_incremental().is_empty());

    let mut loaded = Automerge::load_with_options(&full, load_opts(200)).unwrap();
    assert_eq!(loaded.get_heads(), [a]);
    assert_eq!(loaded.load_incremental(&inc).unwrap(), 1);
    assert_eq!(loaded.get_heads(), [b]);
    assert!(!loaded.has_unpublished_changes());
    // Replaying the same increment applies nothing new.
    assert_eq!(loaded.load_incremental(&inc).unwrap(), 0);
    assert_eq!(loaded.get_heads(), [b]);

    // Full save after increments also moves the cursor to the published heads.
    doc.put(ROOT, "v", 3).unwrap();
    let c = doc.commit().unwrap();
    doc.insert_signatures([(c, sig(&k, &c))]);
    let _ = doc.save();
    assert!(doc.save_incremental().is_empty());

    // save_and_verify validates the published projection in an attested document.
    doc.put(ROOT, "v", 4).unwrap();
    doc.commit().unwrap();
    assert!(doc.save_and_verify().is_ok());
}

/// Two authors, two actors each, overlapping hard fragments, a message, an
/// empty change and a mask, all published: `alice` holds the whole history.
#[allow(deprecated)]
fn fully_published_multi_actor_history() -> (Automerge, SigningKey, [ChangeHash; 6]) {
    let ka = key(1);
    let kb = key(2);
    let mut alice = Automerge::from_config(crate::Config::default().attested(author(&ka)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a1 = append_at_level(&mut alice, None, 1, 0);
    let mut tx = alice.transaction();
    tx.put(ROOT, "msg", "hello").unwrap();
    let a2 = tx
        .commit_with(CommitOptions::default().with_message("with a message"))
        .unwrap();
    let a3 = alice.empty_commit(CommitOptions::default().with_time(5));
    alice.set_actor(ActorId::from([3])).unwrap();
    let a4 = append_at_level(&mut alice, None, 4, 1);

    // Bob works from Alice's published prefix as an unsigned replica, then his
    // signed groups are delivered to Alice.
    for hash in [a1, a2, a3, a4] {
        sign_doc(&mut alice, hash, &ka);
    }
    assert!(!alice.has_unpublished_changes());
    let mut bob = replica(&alice, author(&kb), ActorId::from([2]));
    let b1 = append_at_level(&mut bob, None, 10, 0);
    bob.set_actor(ActorId::from([4])).unwrap();
    let b2 = append_at_level(&mut bob, None, 11, 1);
    // b2 is a hard head whose canonical fragment contains b1; deliver the
    // loose b1 and the canonical bundle {b1, b2} with its frontier proofs.
    let b2_fragment = bob.get_fragment(b2).unwrap();
    assert!(b2_fragment.meta.members.contains(&b1));
    let delivery: Vec<u8> = [
        attach(
            bob.get_change_by_hash(&b1).unwrap().raw_bytes(),
            [signed(&kb, &b1)],
        ),
        attach(&b2_fragment.bytes, [signed(&kb, &b1), signed(&kb, &b2)]),
    ]
    .concat();
    alice.load_incremental(&delivery).unwrap();
    assert_eq!(alice.get_heads(), bob.get_heads());
    assert!(!alice.has_unpublished_changes());
    (alice, kb, [a1, a2, a3, a4, b1, b2])
}

#[test]
fn fully_published_multi_actor_save_round_trips_metadata() {
    let (alice, _kb, hashes) = fully_published_multi_actor_history();
    let [a1, a2, a3, a4, b1, b2] = hashes;

    for bytes in [alice.save(), signed_snapshot_of_two_authors(&alice)] {
        let mut loaded = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();
        assert_eq!(loaded.get_heads(), alice.get_heads());
        assert_eq!(
            loaded.get_change_by_hash(&a2).unwrap().message(),
            Some("with a message")
        );
        assert_eq!(loaded.get_change_by_hash(&a3).unwrap().timestamp(), 5);
        for hash in [a1, a2, a3, a4, b1, b2] {
            assert!(is_published(&mut loaded, &hash), "{hash}");
            assert_eq!(
                loaded.get_change_by_hash(&hash).unwrap().raw_bytes(),
                alice.get_change_by_hash(&hash).unwrap().raw_bytes()
            );
        }
        assert!(!loaded.has_unpublished_changes());
    }
}

/// `doc`'s history as a signed snapshot, each change signed by its author
/// among keys 1 and 2.
fn signed_snapshot_of_two_authors(doc: &Automerge) -> Vec<u8> {
    let entries: Vec<_> = doc
        .get_changes(&[])
        .iter()
        .map(|change| {
            let owner = doc.get_author_for_actor(change.actor_id()).unwrap();
            let k = [key(1), key(2)]
                .into_iter()
                .find(|k| author(k) == owner)
                .unwrap();
            signed(&k, &change.hash())
        })
        .collect();
    snapshot_with_entries(doc, entries)
}

#[test]
fn write_frontier_mask_hides_only_changes_above_the_frontier() {
    let (alice, kb, hashes) = fully_published_multi_actor_history();
    let b1 = hashes[4];

    for bytes in [alice.save(), signed_snapshot_of_two_authors(&alice)] {
        let loaded = Automerge::load_with_options(
            &bytes,
            load_opts(200).write_frontier(HashMap::from([(author(&kb), vec![b1])])),
        )
        .unwrap();
        // The mask hides b2 (actor 4, Bob) but not b1.
        assert_eq!(loaded.get(ROOT, "value").unwrap().unwrap().0, 10.into());
        assert_eq!(
            loaded.get_author_for_actor(&ActorId::from([4])),
            Some(author(&kb))
        );
        assert_eq!(
            loaded.get_author_for_actor(&ActorId::from([2])),
            Some(author(&kb))
        );
    }
}

#[test]
fn speculative_pending_groups_are_not_persisted() {
    let k = key(1);
    let other = key(2);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    sign_doc(&mut doc, a, &k);
    // A signed group that depends on an unknown change waits as pending.
    let mut remote = replica(&doc, author(&other), ActorId::from([2]));
    let _r1 = append_at_level(&mut remote, None, 2, 0);
    let r2 = append_at_level(&mut remote, None, 3, 0);
    let r2_bytes = attach(
        remote.get_change_by_hash(&r2).unwrap().raw_bytes(),
        [signed(&other, &r2)],
    );
    assert_eq!(doc.load_incremental(&r2_bytes).unwrap(), 0);
    assert!(doc.0.attestation.has_pending_groups());

    let bytes = doc.save();
    let loaded = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();
    assert_eq!(loaded.get_heads(), [a]);
    assert!(!loaded.0.attestation.has_pending_groups());
    assert!(loaded.get_missing_deps(&[]).is_empty());
    assert_eq!(saved_hashes(&doc.save_after(&[])), [a]);
    assert!(
        doc.0.attestation.has_pending_groups(),
        "save did not disturb pending"
    );
}

/// Published history without resident proof is an internal inconsistency.
/// Save must fail loudly in every build instead of emitting a save whose
/// attached proof cannot cover it (bytes no attested loader accepts).
#[test]
fn save_panics_in_all_builds_when_published_history_lacks_resident_proof() {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    let k = key(1);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    let b = append_at_level(&mut doc, None, 2, 0);
    sign_doc(&mut doc, a, &k);
    sign_doc(&mut doc, b, &k);
    assert!(is_published(&mut doc, &b));
    let honest = doc.save();
    let honest_groups = doc.0.published_fragments(Vec::new()).len();

    // Corrupt internal state: forget b's proof while b stays published.
    let crate::signing::Runtime::Attested(attested) = &mut doc.0.attestation else {
        panic!("an attested document");
    };
    attested.signatures.retain(|_, hash| *hash != b);
    assert!(is_published(&mut doc, &b));

    let save = catch_unwind(AssertUnwindSafe(|| doc.save()));
    let groups = catch_unwind(AssertUnwindSafe(|| doc.0.published_fragments(Vec::new())));
    let incremental = catch_unwind(AssertUnwindSafe(|| doc.save_after(&[])));
    for (label, outcome) in [
        ("save", save.as_ref().map(|_| ())),
        ("published_fragments", groups.as_ref().map(|_| ())),
        ("save_after", incremental.as_ref().map(|_| ())),
    ] {
        let error = outcome.expect_err(label);
        let message = error
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| error.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default();
        assert!(
            message.contains("published") && message.contains("proof"),
            "{label}: inconsistency must be explained, got {message:?}"
        );
    }
    // The untouched document produced a complete, loadable save.
    assert!(honest_groups >= 1);
    assert_eq!(
        Automerge::load_with_options(&honest, load_opts(200))
            .unwrap()
            .get_heads(),
        [b]
    );
}

/// A source with published `a`, `b`, `c` and a receiver that knows only `a`
/// and holds its own unpublished draft `d`.
#[allow(deprecated)]
fn overlapping_source_and_receiver(
    k: &SigningKey,
) -> (Automerge, Automerge, [ChangeHash; 3], ChangeHash) {
    let mut source = Automerge::from_config(crate::Config::default().attested(author(k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut source, None, 1, 0);
    sign_doc(&mut source, a, k);

    let mut receiver = Automerge::load_with_options(
        &source.save(),
        LoadOptions::new().attested(author(&key(2))).unwrap(),
    )
    .unwrap();
    receiver.set_actor(ActorId::from([9])).unwrap();
    let d = append_at_level(&mut receiver, None, 99, 0);
    assert!(receiver.has_unpublished_changes());

    let b = append_at_level(&mut source, None, 2, 0);
    let c = append_at_level(&mut source, None, 3, 1);
    sign_doc(&mut source, b, k);
    sign_doc(&mut source, c, k);
    (source, receiver, [a, b, c], d)
}

#[test]
fn signed_save_merges_into_a_receiver_without_disturbing_its_draft() {
    let k = key(1);
    for snapshot in [false, true] {
        let (source, mut receiver, [a, b, c], d) = overlapping_source_and_receiver(&k);
        let bytes = if snapshot {
            signed_snapshot(&source, &k)
        } else {
            source.save()
        };

        let before = receiver.view_point();
        let applied = receiver.load_incremental(&bytes).unwrap();
        assert!(applied > 0);
        let mut expected = source.get_heads();
        expected.push(d);
        expected.sort();
        assert_eq!(receiver.get_heads(), expected);
        for hash in [a, b, c] {
            assert!(is_published(&mut receiver, &hash));
        }
        assert!(!is_published(&mut receiver, &d));
        assert!(receiver.has_unpublished_changes());
        assert_eq!(requested_hashes(&mut receiver), [d]);
        assert!(!receiver.diff(before, receiver.view_point()).is_empty());
    }
}

#[test]
fn replaying_a_signed_save_into_a_receiver_applies_nothing() {
    let k = key(1);
    for snapshot in [false, true] {
        let (source, mut receiver, _, _) = overlapping_source_and_receiver(&k);
        let bytes = if snapshot {
            signed_snapshot(&source, &k)
        } else {
            source.save()
        };
        receiver.load_incremental(&bytes).unwrap();
        let expected = receiver.get_heads();

        assert_eq!(receiver.load_incremental(&bytes).unwrap(), 0);
        assert_eq!(receiver.get_heads(), expected);
    }
}

/// Incremental groups from the source after a known cut resend complete
/// groups and apply once.
#[test]
fn incremental_save_after_a_known_cut_applies_once() {
    let k = key(1);
    let (mut source, mut receiver, [_, _, c], _) = overlapping_source_and_receiver(&k);
    receiver.load_incremental(&source.save()).unwrap();

    let e = append_at_level(&mut source, None, 4, 0);
    sign_doc(&mut source, e, &k);
    let inc = source.save_after(&[c]);
    assert_eq!(saved_hashes(&inc), [e]);
    assert!(every_group_is_signed(&inc));
    assert_eq!(receiver.load_incremental(&inc).unwrap(), 1);
    assert_eq!(receiver.load_incremental(&inc).unwrap(), 0);
    assert!(is_published(&mut receiver, &e));
}

/// A signed save, the same history as a signed snapshot, and a signed
/// incremental group on top of either.
fn snapshot_and_group(k: &SigningKey) -> ([Vec<u8>; 2], Vec<u8>, ChangeHash) {
    let mut source = Automerge::from_config(crate::Config::default().attested(author(k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut source, None, 1, 0);
    sign_doc(&mut source, a, k);
    let saves = [source.save(), signed_snapshot(&source, k)];
    let b = append_at_level(&mut source, None, 2, 0);
    sign_doc(&mut source, b, k);
    let group = source.save_after(&[a]);
    (saves, group, a)
}

/// Both partial-load policies reject `bytes`, and an incremental load into a
/// receiver holding `snapshot` fails without mutating it. `check` pins the
/// error variant where it is part of the contract.
fn assert_damaged_stream_rejected(
    bytes: &[u8],
    snapshot: &[u8],
    head: ChangeHash,
    check: impl Fn(&AutomergeError, OnPartialLoad),
) {
    for policy in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
        let error = Automerge::load_with_options(bytes, load_opts(200).on_partial_load(policy))
            .err()
            .unwrap_or_else(|| panic!("{policy:?}: damaged signed stream must not load"));
        check(&error, policy);
    }
    let mut receiver = Automerge::load_with_options(snapshot, load_opts(200)).unwrap();
    assert!(receiver.load_incremental(bytes).is_err());
    assert_eq!(receiver.get_heads(), [head]);
    assert!(!receiver.0.attestation.has_pending_groups());
}

#[test]
fn a_forged_signature_in_a_signed_group_is_rejected() {
    let (saves, group, a) = snapshot_and_group(&key(1));
    let mut bundle = crate::Bundle::try_from(&group[..]).unwrap();
    let forged: Vec<_> = bundle
        .signature_entries()
        .iter()
        .map(|(h, _)| (*h, crate::Signature::ed25519(sig(&key(9), h))))
        .collect();
    bundle.signatures.clear();
    let forged = attach(&bundle.bytes(), forged);
    for save in &saves {
        for policy in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
            let stream = [save.as_slice(), &forged].concat();
            let opts = load_opts(200).on_partial_load(policy);
            assert!(
                Automerge::load_with_options(&stream, opts).is_err(),
                "{policy:?}"
            );
        }
        let mut receiver = Automerge::load_with_options(save, load_opts(200)).unwrap();
        assert!(receiver.load_incremental(&forged).is_err());
        assert_eq!(receiver.get_heads(), [a]);
        assert!(!receiver.0.attestation.has_pending_groups());
    }
}

#[test]
fn unknown_chunk_type_after_a_signed_save_is_rejected() {
    let (saves, _group, a) = snapshot_and_group(&key(1));
    // Valid framing (magic, checksum over type+length+body) with an
    // unrecognised type, so the failure is the type itself, not a checksum.
    for save in &saves {
        let bytes = [save.as_slice(), &framed_raw(9, &[])].concat();
        assert_damaged_stream_rejected(&bytes, save, a, |error, policy| {
            assert!(
                matches!(
                    error,
                    AutomergeError::Load(crate::storage::load::Error::UnknownChunkType(9))
                ),
                "{policy:?}: {error}"
            );
        });
    }
}

#[test]
fn unknown_chunk_type_after_a_signed_group_is_rejected() {
    let (saves, group, a) = snapshot_and_group(&key(1));
    let bytes = [group.as_slice(), &framed_raw(9, &[])].concat();
    for save in &saves {
        assert_damaged_stream_rejected(&bytes, save, a, |error, policy| {
            assert!(
                matches!(
                    error,
                    AutomergeError::Load(crate::storage::load::Error::UnknownChunkType(9))
                ),
                "{policy:?}: {error}"
            );
        });
    }
}

#[test]
fn bad_checksum_after_a_signed_save_is_rejected() {
    let (saves, _group, a) = snapshot_and_group(&key(1));
    let mut bad_checksum = framed(ChunkType::Signatures, &[0]);
    bad_checksum[4] ^= 0xff;
    for save in &saves {
        let bytes = [save.as_slice(), &bad_checksum].concat();
        assert_damaged_stream_rejected(&bytes, save, a, |error, policy| {
            assert!(
                matches!(
                    error,
                    AutomergeError::Load(crate::storage::load::Error::BadChecksum)
                ),
                "{policy:?}: {error}"
            );
        });
    }
}

#[test]
fn a_signed_group_stripped_of_its_proof_is_rejected() {
    let (saves, group, a) = snapshot_and_group(&key(1));
    let mut bundle = crate::Bundle::try_from(&group[..]).unwrap();
    assert!(bundle.is_signed());
    bundle.signatures.clear();
    let bare = bundle.bytes();
    for save in &saves {
        assert_damaged_stream_rejected(&bare, save, a, |_, _| {});
    }
}

mod properties {
    //! Generated commit/sign/save/reload/append schedules checked against the
    //! semantic contract: saved bytes carry exactly the published history,
    //! reload re-derives publication for all of it with no drafts, and an
    //! incremental stream converges a stale copy to the same published state.

    use proptest::prelude::*;
    use std::collections::BTreeSet;

    use super::*;

    #[derive(Clone, Debug)]
    enum Step {
        /// Commit with actor index (0..3); the level search gives a mix of
        /// loose and hard heads naturally.
        Commit(u8),
        /// Sign the n-th outstanding (unsigned, unpublished) hash.
        Sign(u8),
        /// Full save, reload, compare; also snapshot the incremental cursor.
        Save,
        /// Incremental save into the stale copy made at the last `Save`.
        Increment,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (0u8..3).prop_map(Step::Commit),
            4 => (0u8..6).prop_map(Step::Sign),
            1 => Just(Step::Save),
            1 => Just(Step::Increment),
        ]
    }

    fn published_set(doc: &mut Automerge) -> BTreeSet<ChangeHash> {
        let hashes: Vec<_> = doc.get_changes(&[]).iter().map(Change::hash).collect();
        hashes
            .into_iter()
            .filter(|hash| is_published(doc, hash))
            .collect()
    }

    fn all_set(doc: &Automerge) -> BTreeSet<ChangeHash> {
        doc.get_changes(&[]).iter().map(Change::hash).collect()
    }

    fn check_reload(doc: &mut Automerge, bytes: &[u8]) -> Automerge {
        let mut loaded = Automerge::load_with_options(bytes, load_opts(200)).unwrap();
        let published = published_set(doc);
        assert_eq!(
            all_set(&loaded),
            published,
            "reload carries exactly published history"
        );
        assert_eq!(
            published_set(&mut loaded),
            published,
            "reload re-derives publication"
        );
        assert!(!loaded.has_unpublished_changes());
        assert!(drafts(&mut loaded).is_empty());
        assert!(loaded.signing_requests().unwrap().is_empty());
        for hash in &published {
            assert_eq!(
                loaded.get_change_by_hash(hash).unwrap().raw_bytes(),
                doc.get_change_by_hash(hash).unwrap().raw_bytes()
            );
        }
        assert_eq!(loaded.get_heads(), doc.0.published_head_hashes());
        // An empty third peer accepts the re-export, and it equals a direct save.
        let again = loaded.save();
        let third = Automerge::load_with_options(&again, load_opts(201)).unwrap();
        assert_eq!(all_set(&third), published);
        loaded
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        #[test]
        #[allow(deprecated)]
        fn signed_persistence_tracks_publication(steps in prop::collection::vec(step(), 1..24)) {
            let k = key(1);
            let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap()).with_actor(ActorId::from([1])).unwrap();
            let mut value = 0i64;
            // Stale copy from the last full save plus the cursor at that time.
            let mut stale: Option<(Automerge, Vec<ChangeHash>)> = None;
            for s in steps {
                match s {
                    Step::Commit(actor) => {
                        doc.set_actor(ActorId::from([actor + 1])).unwrap();
                        value += 1;
                        let mut tx = doc.transaction();
                        tx.put(ROOT, "v", value).unwrap();
                        tx.commit();
                    }
                    Step::Sign(n) => {
                        let hashes: Vec<ChangeHash> =
                            doc.get_changes(&[]).iter().map(Change::hash).collect();
                        let mut outstanding: Vec<ChangeHash> = Vec::new();
                        for h in hashes {
                            if is_published(&mut doc, &h) {
                                continue;
                            }
                            let attested = doc.0.try_attested().unwrap();
                            if !attested.graph.node_by_hash(&h).is_some_and(|node| {
                                crate::automerge::attestation::has_signature(
                                    attested.graph,
                                    attested.authors,
                                    &attested.state.signatures,
                                    node,
                                )
                            }) {
                                outstanding.push(h);
                            }
                        }
                        outstanding.sort();
                        if !outstanding.is_empty() {
                            let hash = outstanding[usize::from(n) % outstanding.len()];
                            doc.insert_signatures([(hash, sig(&k, &hash))]);
                        }
                    }
                    Step::Save => {
                        let bytes = doc.save();
                        let loaded = check_reload(&mut doc, &bytes);
                        stale = Some((loaded, doc.0.published_head_hashes()));
                    }
                    Step::Increment => {
                        if let Some((copy, cursor)) = stale.as_mut() {
                            let inc = doc.save_after(cursor);
                            copy.load_incremental(&inc).unwrap();
                            let published = published_set(&mut doc);
                            prop_assert_eq!(all_set(copy), published.clone());
                            prop_assert_eq!(published_set(copy), published);
                            prop_assert!(!copy.has_unpublished_changes());
                            *cursor = doc.0.published_head_hashes();
                            // Replay is idempotent.
                            prop_assert_eq!(copy.load_incremental(&inc).unwrap(), 0);
                        }
                    }
                }
                // Invariant: published history is always a reloadable projection.
                let published = published_set(&mut doc);
                let bytes = doc.save();
                prop_assert_eq!(all_set(&check_reload(&mut doc, &bytes)), published);
            }
        }
    }
}

/// What an attested document's state shows to every caller, independent of
/// internal ordering.
fn attested_observables(
    doc: &crate::automerge::Automerge<crate::hash_retention::Full, crate::signing::Runtime>,
) -> impl PartialEq + std::fmt::Debug {
    let state = doc.attestation.attested().unwrap();
    let graph = &doc.change_graph;
    let mut signed: Vec<ChangeHash> = state
        .signatures
        .keys()
        .map(|node| graph.hash_for_node(*node).unwrap())
        .collect();
    signed.sort_unstable();
    let mut fragments: Vec<_> = state
        .fragment_heads(graph, &doc.authors, ..)
        .iter()
        .map(|fragment| graph.fragment_hashes(fragment))
        .collect();
    fragments.sort_unstable_by_key(|fragment| fragment.head);
    let mut ready: Vec<_> = state
        .fragment_readiness
        .required_frontiers()
        .map(|node| graph.hash_for_node(*node).unwrap())
        .collect();
    ready.sort_unstable();
    (
        signed,
        fragments,
        ready,
        format!("{:?}", state.published.clock),
        doc.save(),
        doc.get_heads(),
    )
}

#[test]
fn adopting_a_verified_snapshot_matches_admitting_its_groups() {
    let (alice, _, _) = fully_published_multi_actor_history();
    let bytes = alice.save();
    let adopted = Automerge::load_with_options(&bytes, load_opts(200)).unwrap();

    let (groups, failure) = crate::storage::load::parse_groups_signed(&bytes);
    assert!(failure.is_none());
    let mut admitted = Automerge::from_config(
        crate::Config::default()
            .attested(author(&key(200)))
            .unwrap(),
    );
    let groups = admitted.0.expand_signed_snapshots(groups).unwrap();
    admitted.0.admit_loaded_groups(groups).unwrap();

    assert_eq!(
        attested_observables(&adopted.0),
        attested_observables(&admitted.0)
    );
}
