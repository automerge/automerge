//! Tests around loading documents whose stored heads don't match the change
//! hashes recomputed at load time (see
//! <https://github.com/automerge/automerge/issues/697>).
//!
//! `Automerge::load` rejects such documents with "mismatching heads", while
//! `Automerge::load_unverified_heads` permits inspecting their contents. The
//! unverified document comes with no further guarantees (in particular,
//! `save()` is not guaranteed to work on it).

use automerge::{
    next, transaction::Transactable, AutoCommit, Automerge, AutomergeError, LoadOptions, ReadDoc,
    VerificationMode, ROOT,
};
use sha2::{Digest, Sha256};

/// Produce document bytes whose stored heads don't match the hashes of the
/// contained changes, mimicking a document written by an old JS automerge.
///
/// We corrupt one byte of the head hash stored in the document chunk and then
/// fix up the chunk checksum so the bytes still parse.
fn doc_with_mismatching_heads() -> Vec<u8> {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    tx.put(ROOT, "key", "value").unwrap();
    tx.commit();

    let mut saved = doc.save();
    let heads = doc.get_heads();
    assert_eq!(heads.len(), 1);

    // Locate the stored head hash inside the document chunk and flip a byte.
    let head_bytes: &[u8] = heads[0].as_ref();
    let pos = saved
        .windows(head_bytes.len())
        .position(|w| w == head_bytes)
        .expect("saved document should contain the head hash");
    saved[pos] ^= 0xff;

    // Fix up the chunk checksum: the first 4 bytes of
    // sha256(chunk_type ++ uleb(data_len) ++ data), i.e. everything after
    // magic (4 bytes) + checksum (4 bytes).
    let digest = Sha256::digest(&saved[8..]);
    saved[4..8].copy_from_slice(&digest[..4]);

    saved
}

#[test]
fn load_rejects_mismatching_heads() {
    let data = doc_with_mismatching_heads();
    let err = Automerge::load(&data).unwrap_err();
    assert!(
        err.to_string().contains("mismatching heads"),
        "expected 'mismatching heads' error, got: {}",
        err
    );
}

#[test]
fn load_unverified_heads_allows_inspection() {
    let data = doc_with_mismatching_heads();
    let doc = Automerge::load_unverified_heads(&data).unwrap();
    assert_eq!(doc.keys(ROOT).collect::<Vec<_>>(), vec!["key"]);
    assert_eq!(
        doc.get(ROOT, "key")
            .unwrap()
            .map(|(v, _)| v.into_string().unwrap()),
        Some("value".to_string())
    );

    let heads = doc.get_heads();
    assert_eq!(heads.len(), 1);
    assert_eq!(doc.get_change_by_hash(&heads[0]), None);
    assert_eq!(doc.keys_at(ROOT, &heads).count(), 1);
    assert_eq!(doc.keys_at(ROOT, []).count(), 0);
    assert_eq!(doc.current_state().len(), 1);
    assert_eq!(doc.fork().get_heads(), heads);
}

#[test]
#[allow(deprecated)]
fn edits_to_a_document_with_unverified_heads_save_incrementally() {
    let data = doc_with_mismatching_heads();
    let options = LoadOptions::new().verification_mode(VerificationMode::DontCheck);
    let mut doc = AutoCommit::load_with_options(&data, options).unwrap();
    doc.put(ROOT, "key", "edited").unwrap();
    assert!(!doc.save_incremental().is_empty());
}

#[test]
fn next_refuses_mismatching_heads() {
    let data = doc_with_mismatching_heads();
    let options = LoadOptions::new().verification_mode(VerificationMode::DontCheck);
    let error = next::Automerge::load_with_options(&data, options).unwrap_err();
    assert!(matches!(error, AutomergeError::InvalidHash(_)), "{error}");
}
