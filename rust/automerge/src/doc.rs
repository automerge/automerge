//! The generic types behind [`Automerge`](crate::Automerge),
//! [`AutoCommit`](crate::AutoCommit), their
//! [transactions](crate::transaction), [`ViewPoint`](crate::ViewPoint) and
//! [`WriteFrontier`](crate::WriteFrontier).
//!
//! They differ in which change hashes a document keeps, and so in what it
//! names changes by. The names in the crate root and
//! [`transaction`](crate::transaction) are for documents that keep every hash,
//! and are what most code should use.

pub use crate::autocommit::AutoCommit;
pub use crate::automerge::Automerge;
pub use crate::hash_retention::{Full, HashRetention, Retained};
pub use crate::transaction::manual_transaction::Transaction;
pub use crate::transaction::owned_transaction::OwnedTransaction;
pub use crate::view_point::ViewPoint;
pub use crate::write_frontier::WriteFrontier;
