//! EXPERIMENTAL: documents that free the change hashes they don't need.
//!
//! [`next::Automerge`](Automerge) and [`next::AutoCommit`](AutoCommit) run on
//! the same engine as [`crate::Automerge`] and [`crate::AutoCommit`], and
//! read and write the same data. They differ in how they treat history:
//!
//! - A change is named by its [`ChangeId`], an actor and a sequence number,
//!   rather than by its hash.
//! - Methods which take [`ChangeId`]s return an error if the document does
//!   not have one of them.
//! - Most change hashes are freed once the document no longer needs them. The
//!   methods which take or return a [`ChangeHash`](crate::ChangeHash) still
//!   work for every change, but may have to rebuild hashes, which can take as
//!   long as loading the document.
//! - [`Automerge::save`], [`Automerge::save_after`] and
//!   [`Automerge::fragments`] write the type-5 bundle format.
//! - [`Automerge::load`] loads that format quickly by trusting it, so it must
//!   come from a source you trust.
//!
//! Convert between the two with [`crate::Automerge::into_next`] and
//! [`Automerge::into_audit`]. This module may change without warning.

mod autocommit;
mod automerge;
mod error;
mod fragment;
mod impls;
mod read;
mod transactable;

#[cfg(test)]
mod tests;

use crate::hash_retention::Retained;

pub use crate::change_id::{ChangeId, ParseChangeIdError};
pub use crate::read::Stats;
pub use crate::{Config, ForkOptions, LoadOptions, SaveFormat, SaveOptions};
pub use error::ConsumeError;
pub use fragment::{Fragment, FragmentMeta};
pub use read::ReadDoc;
use transactable::Transactable;

/// A document whose transactions are opened explicitly. See
/// [`crate::Automerge`].
pub type Automerge = crate::doc::Automerge<Retained>;

/// A document which opens transactions as needed. See [`crate::AutoCommit`].
pub type AutoCommit = crate::doc::AutoCommit<Retained>;

/// A [`crate::ViewPoint`] whose heads are [`ChangeId`]s.
pub type ViewPoint = crate::view_point::ViewPoint<ChangeId>;

/// A [`crate::WriteFrontier`] whose heads are [`ChangeId`]s.
pub type WriteFrontier = crate::write_frontier::WriteFrontier<ChangeId>;

/// Transactions on [`next`](crate::next) documents.
pub mod transaction {
    use super::{ChangeId, Retained};

    pub use super::transactable::Transactable;
    pub use crate::transaction::{BlockOrText, CommitOptions, Failure};

    /// See [`crate::transaction::Transaction`].
    pub type Transaction<'a> = crate::doc::Transaction<'a, Retained>;
    /// See [`crate::transaction::OwnedTransaction`].
    pub type OwnedTransaction = crate::doc::OwnedTransaction<Retained>;
    /// See [`crate::transaction::Success`].
    pub type Success<O> = crate::transaction::Success<O, ChangeId>;
    /// See [`crate::transaction::Result`].
    pub type Result<O, E> = crate::transaction::Result<O, E, ChangeId>;
}
