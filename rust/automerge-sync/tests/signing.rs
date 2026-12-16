//! Attested documents transfer published history by save/load or merge; the
//! sync protocol refuses them.

use automerge::signature::error::AttestationError;
use automerge::transaction::Transactable;
use automerge::{Author, AutoCommit, Automerge, AutomergeError, Config, ROOT};
use automerge_sync::{AutoCommitSync, AutomergeSync, State, SyncDoc};
use ed25519_dalek::SigningKey;

fn signing_config() -> Config {
    let key = SigningKey::from_bytes(&[1; 32]);
    let author = Author::from(key.verifying_key().to_bytes().to_vec());
    Config::default().attested(author).unwrap()
}

fn refused<T>(result: Result<T, AutomergeError>) -> bool {
    matches!(
        result,
        Err(AutomergeError::Signing(AttestationError::SyncNotSupported))
    )
}

#[test]
fn signing_documents_cannot_sync() {
    let mut doc = Automerge::from_config(signing_config());
    assert!(refused(doc.sync()));
}

#[test]
fn a_signing_autocommit_is_refused_before_its_pending_edits_commit() {
    let mut doc = AutoCommit::from_config(signing_config());
    doc.put(ROOT, "pending", 1).unwrap();
    assert!(refused(doc.sync()));
    assert_eq!(doc.pending_ops(), 1);
}

#[test]
fn unsigned_documents_still_sync_to_quiescence() {
    let mut a = AutoCommit::new();
    a.put(ROOT, "a", 1).unwrap();
    let mut b = Automerge::new();
    let (mut sa, mut sb) = (State::new(), State::new());
    loop {
        let to_b = a.sync().unwrap().generate_sync_message(&mut sa);
        if let Some(m) = to_b.clone() {
            b.sync().unwrap().receive_sync_message(&mut sb, m).unwrap();
        }
        let to_a = b.sync().unwrap().generate_sync_message(&mut sb);
        if let Some(m) = to_a.clone() {
            a.sync().unwrap().receive_sync_message(&mut sa, m).unwrap();
        }
        if to_b.is_none() && to_a.is_none() {
            break;
        }
    }
    assert_eq!(a.get_heads(), b.get_heads());
}
