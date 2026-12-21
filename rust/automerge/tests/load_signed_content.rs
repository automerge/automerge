//! Ports of origin/main's crate-private storage/load.rs unit tests whose
//! behaviour is observable through the public API. Error variants are matched
//! by message since the storage error type is crate-private on hashless.

#![allow(deprecated)]

use automerge::{
    transaction::Transactable, ActorId, Automerge, AutomergeError, Change, LoadOptions,
    LoadedGroup, OnPartialLoad, ReadDoc, ROOT,
};
use sha2::{Digest, Sha256};

const SIGNATURES: u8 = 4;

fn framed(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut hashed = vec![tag];
    leb128::write::unsigned(&mut hashed, body.len() as u64).unwrap();
    hashed.extend_from_slice(body);
    let hash = Sha256::digest(&hashed);
    let mut bytes = vec![0x85, 0x6f, 0x4a, 0x83];
    bytes.extend_from_slice(&hash[..4]);
    bytes.extend_from_slice(&hashed);
    bytes
}

fn change(actor: u8) -> Change {
    let mut doc = Automerge::new()
        .with_actor(ActorId::from(vec![actor]))
        .unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "a", i64::from(actor)).unwrap();
    let hash = tx.commit().unwrap();
    doc.get_change_by_hash(&hash).unwrap()
}

fn is_signed_content(error: &AutomergeError) -> bool {
    matches!(error, AutomergeError::Load(_))
        && error
            .to_string()
            .contains("attached signatures require loading as an attested document")
}

fn is_parse(error: &AutomergeError) -> bool {
    // main: AutomergeError::Load(Error::Parse(_))
    matches!(error, AutomergeError::Load(_)) && !is_signed_content(error)
}

#[test]
fn invalid_magic_tail_respects_partial_load_policy_after_snapshot() {
    let mut doc = Automerge::new();
    doc.apply_changes([change(1)]).unwrap();
    let mut stream = doc.save();
    stream.extend_from_slice(&[1, 2, 3, 4]);
    let error = Automerge::load_with_options(
        &stream,
        LoadOptions::new().on_partial_load(OnPartialLoad::Error),
    )
    .unwrap_err();
    assert!(is_parse(&error), "{error:?}");
    let recovered = Automerge::load_with_options(
        &stream,
        LoadOptions::new().on_partial_load(OnPartialLoad::Ignore),
    )
    .expect("ignore policy recovers complete snapshot");
    assert_eq!(recovered.get_heads(), doc.get_heads());
    assert_eq!(
        recovered.get(ROOT, "a").unwrap().unwrap().0.as_i64(),
        Some(1)
    );

    let mut signed = doc.save();
    signed.extend(framed(SIGNATURES, &[0]));
    signed.extend_from_slice(&[1, 2, 3, 4]);
    for policy in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
        let error =
            Automerge::load_with_options(&signed, LoadOptions::new().on_partial_load(policy))
                .unwrap_err();
        assert!(is_signed_content(&error), "{policy:?}: {error}");
    }
}

#[test]
fn unsigned_load_rejects_a_signed_snapshot_instead_of_discarding_its_proof() {
    let mut doc = Automerge::new().with_actor(ActorId::from(vec![1])).unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "snapshot", 1).unwrap();
    tx.commit();
    let snapshot = doc.save();

    let mut tx = doc.transaction();
    tx.put(ROOT, "later", 2).unwrap();
    let head = tx.commit().unwrap();
    let later = doc.get_change_by_hash(&head).unwrap();
    let signatures = framed(SIGNATURES, &[0]);
    let stream = [
        snapshot.as_slice(),
        signatures.as_slice(),
        later.raw_bytes(),
    ]
    .concat();
    for policy in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
        let error =
            Automerge::load_with_options(&stream, LoadOptions::new().on_partial_load(policy))
                .unwrap_err();
        assert!(is_signed_content(&error), "unexpected error: {error:?}");
    }
    let mut incremental = Automerge::new();
    incremental.apply_changes([change(3)]).unwrap();
    let before = incremental.get_heads();
    let error = incremental.load_incremental(&stream).unwrap_err();
    assert!(is_signed_content(&error), "{error:?}");
    assert_eq!(incremental.get_heads(), before);
    let loaded = Automerge::load(&[snapshot.as_slice(), later.raw_bytes()].concat()).unwrap();
    assert_eq!(loaded.get_heads(), vec![head]);
}

#[test]
fn trailing_signatures_after_change_are_rejected_by_unsigned_initial_load() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    tx.put(ROOT, "a", 1).unwrap();
    let hash = tx.commit().unwrap();
    let change = doc.get_change_by_hash(&hash).unwrap();
    let mut bytes = change.raw_bytes().to_vec();
    bytes.extend(framed(SIGNATURES, &[0]));
    let error = Automerge::load(&bytes).unwrap_err();
    assert!(is_signed_content(&error), "{error:?}");
    let loaded = Automerge::load(change.raw_bytes()).unwrap();
    assert_eq!(loaded.get_heads(), vec![hash]);
}

#[test]
fn unsigned_prefix_followed_by_signed_group_is_rejected_under_ignore() {
    let mut doc = Automerge::new().with_actor(ActorId::from(vec![1])).unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "first", 1).unwrap();
    let first = tx.commit().unwrap();
    let snapshot = doc.save();
    let loose = doc.get_change_by_hash(&first).unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "later", 2).unwrap();
    let later_hash = tx.commit().unwrap();
    let later = doc.get_change_by_hash(&later_hash).unwrap();
    let signed_later = [later.raw_bytes(), framed(SIGNATURES, &[0]).as_slice()].concat();
    let streams = [
        [snapshot.as_slice(), signed_later.as_slice()].concat(),
        [loose.raw_bytes(), signed_later.as_slice()].concat(),
    ];
    for stream in &streams {
        for policy in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
            let error =
                Automerge::load_with_options(stream, LoadOptions::new().on_partial_load(policy))
                    .expect_err("signed group after unsigned prefix must be rejected");
            assert!(is_signed_content(&error), "{policy:?}: {error:?}");
        }
        let mut empty = Automerge::new();
        let error = empty.load_incremental(stream).unwrap_err();
        assert!(is_signed_content(&error), "{error:?}");
        assert!(empty.get_heads().is_empty());
        let mut nonempty = Automerge::new();
        nonempty.apply_changes([change(3)]).unwrap();
        let before = nonempty.get_heads();
        let error = nonempty.load_incremental(stream).unwrap_err();
        assert!(is_signed_content(&error), "{error:?}");
        assert_eq!(nonempty.get_heads(), before);
    }
    let damaged = [snapshot.as_slice(), &[1, 2, 3, 4]].concat();
    let recovered = Automerge::load_with_options(
        &damaged,
        LoadOptions::new().on_partial_load(OnPartialLoad::Ignore),
    )
    .unwrap();
    assert_eq!(recovered.get_heads(), vec![first]);
}

#[test]
fn malformed_snapshot_signatures_are_not_ignored_by_partial_load_policy() {
    let doc = Automerge::new();
    let stream = [doc.save().as_slice(), framed(SIGNATURES, &[1]).as_slice()].concat();
    for policy in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
        let result =
            Automerge::load_with_options(&stream, LoadOptions::new().on_partial_load(policy));
        let error = result.expect_err("malformed signatures must not be ignored");
        assert!(is_parse(&error), "{policy:?}: {error:?}");
    }
}

#[test]
fn signatures_chunk_with_no_preceding_group_is_an_error() {
    let bytes = framed(SIGNATURES, &[0]);
    let error = Automerge::load(&bytes).expect_err("signatures require a preceding group");
    assert!(
        error.to_string().to_lowercase().contains("signatures"),
        "expected orphan signatures error, got {error:?} / {error}"
    );
}

#[test]
fn unsigned_apply_rejects_decoded_groups_carrying_signatures() {
    let plain = change(1);
    let signed = change(2);
    let bytes = [signed.raw_bytes(), framed(SIGNATURES, &[0]).as_slice()].concat();
    let decoded = LoadedGroup::try_from(bytes.as_slice()).unwrap();
    assert!(decoded.is_signed());

    let mut doc = Automerge::new();
    let error = doc
        .apply_changes([LoadedGroup::from(plain.clone()), decoded])
        .unwrap_err();
    assert!(is_signed_content(&error), "{error:?}");
    assert!(doc.get_heads().is_empty(), "whole delivery left unapplied");
    let error = doc.apply_changes([bytes]).unwrap_err();
    assert!(is_signed_content(&error), "{error:?}");
    assert!(doc.get_heads().is_empty());
    doc.apply_changes([plain.clone(), signed.clone()]).unwrap();
    let mut heads = doc.get_heads();
    heads.sort();
    let mut expected = vec![plain.hash(), signed.hash()];
    expected.sort();
    assert_eq!(heads, expected);
}

#[test]
fn signed_compressed_change_is_not_loaded_unsigned() {
    // main also covers an arbitrary bundle + signatures; hashless has no
    // arbitrary bundle(), so only the compressed-change half is ported.
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    tx.put(ROOT, "text", "compressible".repeat(1000)).unwrap();
    let hash = tx.commit().unwrap();
    let mut change = doc.get_change_by_hash(&hash).unwrap();
    let compressed = change.bytes().into_owned();
    assert_ne!(compressed, change.raw_bytes());
    let stream = [compressed.as_slice(), framed(SIGNATURES, &[0]).as_slice()].concat();
    let group = LoadedGroup::try_from(stream.as_slice()).unwrap();
    assert_eq!(group.changes()[0].raw_bytes(), change.raw_bytes());
    let error = Automerge::load(&stream).unwrap_err();
    assert!(is_signed_content(&error), "{error:?}");
}
