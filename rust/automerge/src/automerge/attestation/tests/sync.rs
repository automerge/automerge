//! Sync eligibility is checked before acquiring protocol access.
//!
//! The protocol lives in `automerge-sync`, which links its own copy of this
//! crate, so a unit test cannot call it on these documents. What is checked
//! here is the mode flag it refuses on, and that reading it leaves an
//! `AutoCommit` transaction open.

use crate::AutoCommit;

use super::*;

#[test]
fn required_mode_documents_report_signing() {
    let doc = Automerge::from_config(crate::Config::default().attested(author(&key(1))).unwrap());
    assert!(doc.is_attested());
    assert!(!Automerge::new().is_attested());
}

#[test]
fn required_mode_autocommit_reports_signing_and_keeps_the_transaction_open() {
    let mut auto =
        AutoCommit::from_config(crate::Config::default().attested(author(&key(1))).unwrap());
    auto.put(ROOT, "pending", 1).unwrap();
    assert!(auto.is_attested());
    assert_eq!(auto.pending_ops(), 1);
    assert!(!auto.has_unpublished_changes());
    assert!(!AutoCommit::new().is_attested());
}
