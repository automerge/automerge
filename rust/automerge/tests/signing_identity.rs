//! An attested document's author is fixed at construction; forks decide before closing edits.

use automerge::signature::error::AttestationError;
use automerge::signature::{ed25519, signing_message};
use automerge::transaction::Transactable;
use automerge::{
    ActorId, Author, AutoCommit, Automerge, AutomergeError, ChangeHash, Config, ForkOptions,
    LoadOptions, ReadDoc, TextEncoding, ROOT,
};
use ed25519_dalek::{Signer, SigningKey};

fn author(seed: u8) -> Author<'static> {
    Author::from(
        SigningKey::from_bytes(&[seed; 32])
            .verifying_key()
            .to_bytes()
            .to_vec(),
    )
}

fn signature(seed: u8, hash: &ChangeHash) -> ed25519::Signature {
    ed25519::Signature::from_bytes(
        SigningKey::from_bytes(&[seed; 32])
            .sign(&signing_message(hash))
            .to_bytes(),
    )
}

#[test]
fn defaults_are_unsigned_and_use_platform_encoding() {
    let mut doc = Automerge::from_config(Config::default());
    assert!(doc.get_author().is_none());
    assert_eq!(doc.text_encoding(), TextEncoding::platform_default());
    assert!(doc.signing_requests().is_err());
    assert!(!doc.has_unpublished_changes());
    assert!(Automerge::new_with_encoding(TextEncoding::Utf8CodeUnit)
        .get_author()
        .is_none());
    assert!(AutoCommit::new_with_encoding(TextEncoding::Utf8CodeUnit)
        .get_author()
        .is_none());
}

#[test]
fn unsigned_author_configuration_does_not_infer_signing_from_key_bytes() {
    for author in [None, Some(Author::from(vec![1, 2, 3])), Some(author(7))] {
        let mut doc = Automerge::from_config(
            Config::default()
                .author(author.clone())
                .text_encoding(TextEncoding::Utf16CodeUnit),
        );
        assert_eq!(doc.get_author(), author.as_ref());
        assert_eq!(doc.text_encoding(), TextEncoding::Utf16CodeUnit);
        assert!(doc.signing_requests().is_err());
        let mut tx = doc.transaction();
        tx.put(ROOT, "value", 1).unwrap();
        let hash = tx.commit().unwrap();
        assert_eq!(doc.get_change_by_hash(&hash).unwrap().author(), author);
    }
}

#[test]
fn signing_configuration_validates_once_and_constructs_without_an_error_channel() {
    let author = author(7);
    let config = Config::default().attested(author.clone()).unwrap();
    let mut doc: Automerge = Automerge::from_config(config);
    assert_eq!(doc.get_author(), Some(&author));
    assert!(doc.signing_requests().unwrap().is_empty());
    assert!(doc.get_heads().is_empty());

    let mut auto = AutoCommit::from_config(
        Config::default()
            .text_encoding(TextEncoding::Utf8CodeUnit)
            .attested(author.clone())
            .unwrap(),
    );
    assert_eq!(auto.get_author(), Some(&author));
    assert_eq!(auto.text_encoding(), TextEncoding::Utf8CodeUnit);
    auto.put(ROOT, "value", 1).unwrap();
    assert_eq!(auto.signing_requests().unwrap().len(), 1);
}

#[test]
fn load_options_establish_signing_without_a_separate_mode_flag() {
    let local = author(7);
    let mut doc =
        Automerge::load_with_options(&[], LoadOptions::default().attested(local.clone()).unwrap())
            .unwrap();
    assert_eq!(doc.get_author(), Some(&local));
    assert!(doc.signing_requests().unwrap().is_empty());
    assert!(LoadOptions::default()
        .attested(Author::from(vec![1, 2, 3]))
        .is_err());

    let mut unsigned = Automerge::load_with_options(
        &[],
        LoadOptions::default()
            .attested(local.clone())
            .unwrap()
            .author(local.clone()),
    )
    .unwrap();
    assert_eq!(unsigned.get_author(), Some(&local));
    assert!(unsigned.signing_requests().is_err());
}

#[test]
fn author_builders_replace_configuration_intent() {
    let mut unsigned =
        Automerge::from_config(Config::default().attested(author(7)).unwrap().author(None));
    assert!(unsigned.get_author().is_none());
    assert!(unsigned.signing_requests().is_err());

    let author = author(7);
    let mut signed = Automerge::from_config(
        Config::default()
            .author(Some(Author::from(vec![1])))
            .attested(author.clone())
            .unwrap(),
    );
    assert_eq!(signed.get_author(), Some(&author));
    assert!(signed.signing_requests().is_ok());
}

#[test]
fn rejected_author_fork_does_not_close_an_open_transaction() {
    let mut weak = vec![0; 32];
    weak[0] = 1;
    for proposed in [
        None,
        Some(Author::from(vec![1, 2, 3])),
        Some(Author::from(weak)),
        Some(author(8)),
    ] {
        let mut doc = AutoCommit::from_config(Config::default().attested(author(7)).unwrap());
        doc.put(ROOT, "pending", 1).unwrap();
        assert_eq!(doc.pending_ops(), 1);
        let before = format!("{doc:?}");
        let error = doc.fork_with_author(proposed.clone()).unwrap_err();
        match proposed {
            Some(candidate) if candidate == author(8) => assert!(matches!(
                error,
                AutomergeError::Signing(AttestationError::UnpublishedLocalChanges)
            )),
            _ => assert!(matches!(error, AutomergeError::SigningAuthor(_))),
        }
        assert_eq!(format!("{doc:?}"), before);
        assert_eq!(doc.rollback(), 1);
        assert!(doc.get_heads().is_empty());
        assert!(doc.get(ROOT, "pending").unwrap().is_none());
    }
}

#[test]
fn rolled_back_transaction_permits_a_different_author_fork_of_published_work() {
    let mut doc = AutoCommit::from_config(Config::default().attested(author(7)).unwrap());
    doc.put(ROOT, "x", 1).unwrap();
    let hash = doc.commit().unwrap();
    doc.insert_signatures([(hash, signature(7, &hash))]);
    assert!(!doc.has_unpublished_changes());

    doc.put(ROOT, "y", 2).unwrap();
    assert!(doc.fork_with_author(Some(author(8))).is_err());
    assert_eq!(doc.pending_ops(), 1);
    doc.rollback();

    let fork = doc.fork_with_author(Some(author(8))).unwrap();
    assert_eq!(fork.get_author(), Some(&author(8)));
    assert_ne!(fork.get_actor(), doc.get_actor());
}

#[test]
fn same_author_fork_commits_pending_work_and_rotates_only_the_fork_actor() {
    let mut doc = AutoCommit::from_config(Config::default().attested(author(7)).unwrap());
    doc.put(ROOT, "pending", 1).unwrap();
    let actor = doc.get_actor().clone();
    let mut fork = doc.fork_with_author(Some(author(7))).unwrap();
    assert_eq!(doc.pending_ops(), 0, "pending work was drained");
    assert_eq!(doc.get_actor(), &actor);
    assert_ne!(fork.get_actor(), &actor);
    assert_eq!(fork.get_heads(), doc.get_heads());
    assert_eq!(fork.get_author(), Some(&author(7)));
    assert_eq!(fork.signing_requests().unwrap().len(), 1);
    let changes = doc.get_changes(&[]);
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].actor_id(), &actor);
    assert_eq!(changes[0].author(), Some(author(7)));
    assert_eq!(fork.get_changes(&[]).len(), 1);
}

#[test]
fn same_author_pending_fork_keeps_newly_committed_draft_state() {
    let local = author(1);
    let mut source = AutoCommit::from_config(Config::default().attested(local.clone()).unwrap());
    source.put(ROOT, "pending", 1).unwrap();
    let mut fork = source
        .fork_with_options(ForkOptions::default().author(Some(local)))
        .unwrap();
    assert_eq!(source.pending_ops(), 0);
    assert_eq!(
        source.signing_requests().unwrap(),
        fork.signing_requests().unwrap()
    );
    assert_eq!(fork.signing_requests().unwrap().len(), 1);
    assert!(fork.has_unpublished_changes());
}

#[test]
#[allow(deprecated)]
fn changed_author_fork_after_empty_transaction_keeps_aligned_publication() {
    let key = SigningKey::from_bytes(&[1; 32]);
    let mut peer = AutoCommit::from_config(Config::default().attested(author(1)).unwrap());
    peer.set_actor(ActorId::from([0xff; 16])).unwrap();
    peer.put(ROOT, "peer", 1).unwrap();
    let requests = peer.signing_requests().unwrap();
    peer.insert_signatures(requests.iter().map(|r| {
        (
            r.hash(),
            ed25519::Signature::from_bytes(key.sign(r.message()).to_bytes()),
        )
    }));
    let bytes = peer.save();
    let mut source = AutoCommit::from_config(Config::default().attested(author(2)).unwrap());
    source.set_actor(ActorId::from([0; 16])).unwrap();
    source.load_incremental(&bytes).unwrap();
    let _ = source.delete(ROOT, "missing");
    assert_eq!(source.pending_ops(), 0);
    let mut fork = source
        .fork_with_options(ForkOptions::default().author(Some(author(3))))
        .unwrap();
    let loaded = Automerge::load_with_options(
        &fork.save(),
        LoadOptions::new().attested(author(4)).unwrap(),
    )
    .unwrap();
    assert_eq!(
        loaded.get_changes(&[]).len(),
        1,
        "publication clock stays aligned after actor removal"
    );
    assert!(!fork.has_unpublished_changes());
}

// main: src/autocommit/author_tests.rs
#[test]
fn unsigned_constructors_and_forks_remain_permissive() {
    let arbitrary = Author::from(vec![1, 2, 3]);
    let mut doc =
        AutoCommit::from_config(automerge::Config::default().author(Some(arbitrary.clone())));
    doc.put(ROOT, "pending", 1).unwrap();
    let mut fork = doc.fork_with_author(None).unwrap();
    assert_eq!(doc.pending_ops(), 0);
    assert_eq!(fork.get_heads(), doc.get_heads(), "pending edits committed");
    assert_eq!(doc.get_changes(&[])[0].author(), Some(arbitrary.clone()));
    assert_eq!(doc.get_author(), Some(&arbitrary));
    assert!(fork.get_author().is_none());
    let replaced = doc.fork_with_author(Some(Author::from(vec![2]))).unwrap();
    assert_eq!(replaced.get_author(), Some(&Author::from(vec![2])));
    let doc = AutoCommit::from_config(automerge::Config::default().author(None));
    assert!(doc.get_author().is_none());
}
