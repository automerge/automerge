//! Attested documents of the `next` types behave as those of the root do.

use automerge::next::transaction::Transactable;
use automerge::next::{self, ReadDoc};
use automerge::signature::ed25519;
use automerge::{
    Author, AutomergeError, Config, LoadOptions, SaveFormat, SaveOptions, SignatureBatchOutcome,
    ROOT,
};
use ed25519_dalek::{Signer, SigningKey};

fn signer(seed: u8) -> (SigningKey, Author<'static>) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    let author = Author::from(key.verifying_key().to_bytes().to_vec());
    (key, author)
}

fn new(seed: u8) -> next::AutoCommit {
    next::AutoCommit::from_config(Config::default().attested(signer(seed).1).unwrap())
}

fn attested(seed: u8) -> LoadOptions {
    LoadOptions::new().attested(signer(seed).1).unwrap()
}

fn sign_all(doc: &mut next::AutoCommit, seed: u8) {
    let requests = doc.signing_requests().unwrap();
    let key = signer(seed).0;
    let outcome = doc.insert_signatures(requests.iter().map(|request| {
        let signature = key.sign(request.message()).to_bytes();
        (request.hash(), ed25519::Signature::from_bytes(signature))
    }));
    let SignatureBatchOutcome::Completed { insertions } = outcome else {
        panic!("{outcome:?}");
    };
    assert!(insertions.iter().all(|i| i.result.is_ok()));
    assert!(!doc.has_unpublished_changes());
}

fn commit(doc: &mut next::AutoCommit, n: i64) {
    for i in 0..n {
        doc.put(ROOT, "n", i).unwrap();
        doc.commit();
    }
}

fn value(doc: &next::AutoCommit, key: &str) -> Option<i64> {
    doc.get(ROOT, key).unwrap().and_then(|(v, _)| v.as_i64())
}

fn published(seed: u8, n: i64) -> next::AutoCommit {
    let mut doc = new(seed);
    commit(&mut doc, n);
    assert!(doc.has_unpublished_changes());
    sign_all(&mut doc, seed);
    doc
}

#[test]
fn published_history_saves_and_loads_verified() {
    for n in [5, 700] {
        let mut doc = published(1, n);
        let heads = doc.get_heads();
        doc.put(ROOT, "draft", 1).unwrap();
        doc.commit();
        for format in [SaveFormat::BundleNext, SaveFormat::Document] {
            let bytes = doc.save_with_options(SaveOptions {
                format,
                ..Default::default()
            });
            let mut loaded = next::AutoCommit::load_with_options(&bytes, attested(2)).unwrap();
            assert_eq!(loaded.get_heads(), heads);
            assert_eq!(value(&loaded, "n"), Some(n - 1));
            assert_eq!(value(&loaded, "draft"), None);
            assert_eq!(loaded.published_heads(), heads);
            let root = automerge::AutoCommit::load_with_options(&bytes, attested(2));
            assert_eq!(root.unwrap().get_heads(), loaded.get_head_hashes());

            assert!(next::AutoCommit::load(&bytes).is_err());
            let last = bytes.len() - 1;
            let mut forged = bytes.clone();
            forged[last] ^= 1;
            assert!(next::AutoCommit::load_with_options(&forged, attested(2)).is_err());
        }
    }
}

#[test]
fn an_attested_document_refuses_unsigned_data() {
    let mut unsigned = next::AutoCommit::new();
    unsigned.put(ROOT, "x", 1).unwrap();
    let bytes = unsigned.save();
    assert!(next::AutoCommit::load_with_options(&bytes, attested(1)).is_err());

    let mut doc = published(1, 3);
    let heads = doc.get_heads();
    assert!(doc.load_incremental(&bytes).is_err());
    assert!(matches!(
        doc.merge(&mut unsigned),
        Err(AutomergeError::Signing(_))
    ));
    assert_eq!(doc.get_heads(), heads);

    let known = unsigned.get_heads();
    let signed = doc.save();
    assert!(unsigned.load_incremental(&signed).is_err());
    assert_eq!(unsigned.get_heads(), known);
}

#[test]
fn signed_peers_exchange_published_history() {
    let mut a = published(1, 400);
    let mut b = published(2, 2);
    b.load_incremental(&a.save()).unwrap();
    a.merge(&mut b).unwrap();
    assert_eq!(a.get_heads(), b.get_heads());

    // a chain of deliveries, each by another route
    for round in 0..6 {
        let known = b.get_heads();
        commit(&mut a, 40);
        sign_all(&mut a, 1);
        a.put(ROOT, "draft", round).unwrap();
        a.commit();
        match round % 3 {
            0 => drop(b.merge(&mut a).unwrap()),
            1 => {
                let bytes = a.save_after(&known).unwrap();
                b.load_incremental(&bytes).unwrap();
            }
            _ => {
                for fragment in a.fragments_since(&known, ..).unwrap() {
                    b.load_incremental(&fragment.bytes).unwrap();
                }
            }
        }
        assert_eq!(value(&b, "draft"), (round > 0).then_some(round - 1));
        assert_ne!(b.get_heads(), known);
        sign_all(&mut a, 1);
        b.merge(&mut a).unwrap();
        assert_eq!(a.get_heads(), b.get_heads());
    }
}

#[test]
fn an_attested_document_converts_both_ways() {
    let mut doc = published(1, 300);
    doc.put(ROOT, "draft", 1).unwrap();
    doc.commit();
    let hashes = doc.get_head_hashes();
    let heads = doc.get_heads();
    let mut audit = doc.into_audit().unwrap();
    assert_eq!(audit.get_heads(), hashes);
    assert!(audit.has_unpublished_changes());
    let mut again = audit.into_next().unwrap();
    assert_eq!(again.get_heads(), heads);
    sign_all(&mut again, 1);
    assert_eq!(again.published_heads(), heads);
}
