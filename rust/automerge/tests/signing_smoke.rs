use automerge::signature::ed25519;
use automerge::transaction::Transactable;
use automerge::{Author, AutoCommit, Config, ReadDoc, SignatureBatchOutcome, ROOT};
use ed25519_dalek::{Signer, SigningKey};

fn signer(seed: u8) -> (SigningKey, Author<'static>) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    let author = Author::from(key.verifying_key().to_bytes().to_vec());
    (key, author)
}

fn sign_all(doc: &mut AutoCommit, key: &SigningKey) {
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

#[test]
fn local_drafts_publish_and_transfer_as_proved_fragments() {
    let (key, author) = signer(1);
    let mut doc = AutoCommit::from_config(Config::default().attested(author.clone()).unwrap());
    for i in 0..20 {
        doc.put(ROOT, "n", i).unwrap();
        doc.commit();
    }
    assert!(doc.has_unpublished_changes());
    assert!(doc.fragments(..).is_empty());
    sign_all(&mut doc, &key);
    assert!(!doc.has_unpublished_changes());
    assert!(doc.signing_requests().unwrap().is_empty());

    let fragments = doc.fragments(..);
    assert!(!fragments.is_empty());

    let (_, peer_author) = signer(2);
    let mut peer = AutoCommit::from_config(Config::default().attested(peer_author).unwrap());
    peer.apply_fragments(&fragments).unwrap();
    assert_eq!(peer.get_heads(), doc.get_heads());
    assert_eq!(peer.get(ROOT, "n").unwrap().unwrap().0.as_i64(), Some(19));

    // unattested documents refuse the signed bytes, and signing ones bare changes
    let mut unsigned = AutoCommit::new();
    assert!(unsigned.apply_fragments(&fragments).is_err());
    let mut strict = AutoCommit::from_config(Config::default().attested(signer(3).1).unwrap());
    assert!(strict.apply_changes(doc.get_changes(&[])).is_err());
}

#[test]
fn signing_documents_merge_published_history_only() {
    let (key, author) = signer(1);
    let mut a = AutoCommit::from_config(Config::default().attested(author).unwrap());
    a.put(ROOT, "a", 1).unwrap();
    a.commit();
    sign_all(&mut a, &key);
    a.put(ROOT, "draft", 1).unwrap();
    a.commit();

    let mut b = AutoCommit::from_config(Config::default().attested(signer(2).1).unwrap());
    b.merge(&mut a).unwrap();
    assert!(b.get(ROOT, "a").unwrap().is_some());
    assert!(b.get(ROOT, "draft").unwrap().is_none());

    let mut unsigned = AutoCommit::new();
    assert!(unsigned.merge(&mut a).is_err());
}
