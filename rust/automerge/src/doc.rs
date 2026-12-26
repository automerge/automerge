//! The types behind [`Automerge`](crate::Automerge),
//! [`AutoCommit`](crate::AutoCommit) and their
//! [transactions](crate::transaction).
//!
//! They are generic over which change hashes a document keeps. The names in
//! the crate root and [`transaction`](crate::transaction) are these types with
//! every hash kept, and are what most code should use.

pub use crate::autocommit::AutoCommit;
pub use crate::automerge::Automerge;
pub use crate::hash_retention::{Full, HashRetention};
pub use crate::transaction::manual_transaction::Transaction;
pub use crate::transaction::owned_transaction::OwnedTransaction;
