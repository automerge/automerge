//! The public signed next document types.

use automerge::next::transaction::Transactable;
use automerge::next::{LoadOptions, ReadDoc, SignedAutoCommit, SignedAutomerge};
use automerge::signature::ed25519;
use automerge::signature::error::AttestationError;
use automerge::{Author, AutomergeError, Config, SignatureBatchOutcome, ROOT};
use ed25519_dalek::{Signer, SigningKey};

fn signer(seed: u8) -> (SigningKey, Author<'static>) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    let author = Author::from(key.verifying_key().to_bytes().to_vec());
    (key, author)
}

fn signed_doc(seed: u8) -> SignedAutoCommit {
    SignedAutoCommit::signed(Config::default().attested(signer(seed).1).unwrap()).unwrap()
}

fn attested(seed: u8) -> LoadOptions {
    LoadOptions::new().attested(signer(seed).1).unwrap()
}

fn sign_all(doc: &mut SignedAutoCommit, key: &SigningKey) {
    let requests = doc.signing_requests().unwrap();
    let outcome = doc.insert_signatures(requests.iter().map(|r| {
        (
            r.hash(),
            ed25519::Signature::from_bytes(key.sign(r.message()).to_bytes()),
        )
    }));
    let SignatureBatchOutcome::Completed { insertions } = outcome else {
        panic!("{outcome:?}");
    };
    assert!(insertions.iter().all(|i| i.result.is_ok()));
}

fn value(doc: &SignedAutoCommit, key: &str) -> Option<i64> {
    doc.get(ROOT, key).unwrap().and_then(|(v, _)| v.as_i64())
}

/// A signed document with `n` published changes.
fn published(seed: u8, n: i64) -> SignedAutoCommit {
    let mut doc = signed_doc(seed);
    for i in 0..n {
        doc.put(ROOT, "n", i).unwrap();
        doc.commit();
    }
    assert!(doc.has_unpublished_changes());
    sign_all(&mut doc, &signer(seed).0);
    assert!(!doc.has_unpublished_changes());
    doc
}

#[test]
fn a_signed_document_needs_an_attested_author() {
    assert!(matches!(
        SignedAutomerge::signed(Config::default()),
        Err(AttestationError::AttestedAuthorRequired)
    ));
    assert!(matches!(
        SignedAutoCommit::load_signed(&[], LoadOptions::new()),
        Err(AutomergeError::Signing(
            AttestationError::AttestedAuthorRequired
        ))
    ));
}

#[test]
fn an_unsigned_next_document_refuses_an_attested_load() {
    assert!(matches!(
        automerge::next::AutoCommit::load_with_options(&[], attested(1)),
        Err(AutomergeError::Signing(
            AttestationError::SignedTypeRequired
        ))
    ));
}

#[test]
fn published_history_saves_and_loads_verified() {
    let mut doc = published(1, 5);
    let mut loaded = SignedAutoCommit::load_signed(&doc.save(), attested(2)).unwrap();
    assert_eq!(loaded.get_heads(), doc.get_heads());
    assert_eq!(value(&loaded, "n"), Some(4));
    assert!(!loaded.has_unpublished_changes());
    assert!(loaded.is_attested());
}

#[test]
fn bundle_with_drafts_restores_the_authors_drafts() {
    let mut doc = published(1, 3);
    doc.put(ROOT, "draft", 1).unwrap();
    doc.commit();
    assert!(doc.has_unpublished_changes());

    let stranger = SignedAutoCommit::load_signed(&doc.bundle(), attested(2)).unwrap();
    assert_eq!(value(&stranger, "draft"), None);
    assert!(!stranger.has_unpublished_changes());

    let mut author = SignedAutoCommit::load_signed(&doc.bundle_with_drafts(), attested(1)).unwrap();
    assert_eq!(value(&author, "draft"), Some(1));
    assert!(author.has_unpublished_changes());
    sign_all(&mut author, &signer(1).0);
    assert!(!author.has_unpublished_changes());
    assert_eq!(author.get_heads(), doc.get_heads());
}

#[test]
fn signed_peers_exchange_published_history() {
    let mut a = published(1, 4);
    let mut b = published(2, 2);
    b.load_incremental(&a.save()).unwrap();
    a.load_incremental(&b.save()).unwrap();
    let mut heads_a = a.get_heads();
    let mut heads_b = b.get_heads();
    heads_a.sort();
    heads_b.sort();
    assert_eq!(heads_a, heads_b);

    let mut unsigned = automerge::next::AutoCommit::new();
    unsigned.put(ROOT, "x", 1).unwrap();
    unsigned.commit();
    assert!(a.load_incremental(&unsigned.save()).is_err());
}

#[test]
fn a_signed_document_converts_to_the_audited_api() {
    let mut doc = published(1, 3);
    let hashes = doc.get_head_hashes();
    let mut audit = doc.into_audit().unwrap();
    assert!(audit.is_attested());
    assert_eq!(audit.get_heads(), hashes);
    assert!(!audit.has_unpublished_changes());
}
