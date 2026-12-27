//! An attested document never becomes an unsigned next document.

use crate::signature::error::AttestationError;
use crate::{next, AutoCommit, AutomergeError, Config};

use super::*;

fn signing() -> Config {
    Config::default().attested(author(&key(1))).unwrap()
}

#[test]
fn unsigned_next_documents_refuse_signing() {
    assert!(matches!(
        next::Automerge::from_config(signing()),
        Err(AttestationError::SignedTypeRequired)
    ));
    assert!(matches!(
        next::AutoCommit::from_config(signing()),
        Err(AttestationError::SignedTypeRequired)
    ));
}

#[test]
fn a_signing_document_stays_in_audit_mode() {
    let mut doc = AutoCommit::from_config(signing());
    doc.put(ROOT, "draft", 1).unwrap();
    doc.commit();
    doc.put(ROOT, "pending", 1).unwrap();
    let error = doc.into_next().unwrap_err();
    assert!(matches!(
        error.error,
        AutomergeError::Signing(AttestationError::AuditModeRequired)
    ));
    let doc = *error.doc;
    assert_eq!(doc.pending_ops(), 1, "refused before committing");
    assert!(doc.has_unpublished_changes());
    assert_eq!(doc.get_author(), Some(&author(&key(1))));

    let doc = Automerge::from_config(signing());
    let error = doc.into_next().unwrap_err();
    assert!(error.doc.is_attested());
}
