//! The next document API.
//!
//! [`next::Automerge`](Automerge) and [`next::AutoCommit`](AutoCommit) run on the
//! same engine as the default document types, but do not keep every change
//! hash in the document's history. History is addressed by
//! [`ChangeId`](crate::ChangeId) (an actor and sequence number) instead of by
//! hash, operations that may touch history return `Result`s, and documents
//! save in the compact bundle format by default.
//!
//! The default types in the crate root keep every hash and the API they
//! have always had. Convert between the two with `into_next` and
//! `into_audit`.

pub use crate::autocommit::AutoCommit;
pub use crate::automerge::{
    Automerge, DisableAuditModeError, EnableAuditModeError, GcMode, LoadOptions, SaveFormat,
    SaveOptions,
};
pub use crate::read::ReadDoc;

/// A [`ViewPoint`](crate::ViewPoint) whose heads are [`ChangeId`](crate::ChangeId)s.
/// Make one with `ViewPoint::from(heads)` or a document's `view_point()`.
pub type ViewPoint = crate::ViewPoint<crate::ChangeId>;
/// A [`WriteFrontier`](crate::WriteFrontier) whose heads are
/// [`ChangeId`](crate::ChangeId)s. Make one with `WriteFrontier::from(map)`.
pub type WriteFrontier = crate::WriteFrontier<crate::ChangeId>;
pub use crate::{Config, ForkOptions};

#[doc(hidden)]
pub use crate::change_graph::{Fragment, FragmentMeta};

/// Testing hook; use `into_audit` / `into_next` instead.
#[doc(hidden)]
pub use crate::automerge::AuditMode;

/// A signed [`Automerge`]: every change is authored by an Ed25519 key, and
/// history from other peers is admitted only in fragments whose signatures
/// verify. Local changes are drafts until signed: see `signing_requests`
/// and `insert_signatures`. Create one with [`Automerge::signed`], or load
/// one with [`Automerge::load_signed`].
pub type SignedAutomerge =
    crate::automerge::Automerge<crate::hash_retention::Retained, crate::signing::Signed>;

/// The [`AutoCommit`] form of a [`SignedAutomerge`].
pub type SignedAutoCommit =
    crate::autocommit::AutoCommit<crate::hash_retention::Retained, crate::signing::Signed>;

/// A next [`AutoCommit`] whose attestation its [`Config`] or
/// [`LoadOptions`] chooses at runtime, so one type serves both.
#[doc(hidden)]
pub type RuntimeSignedAutoCommit =
    crate::autocommit::AutoCommit<crate::hash_retention::Retained, crate::signing::Runtime>;

/// The [`Automerge`] that `enable_audit_mode` returns, which keeps every
/// change hash.
#[doc(hidden)]
pub type AuditedAutomerge =
    crate::automerge::Automerge<crate::hash_retention::Full, crate::signing::Runtime>;

/// The [`AutoCommit`] that `enable_audit_mode` returns.
#[doc(hidden)]
pub type AuditedAutoCommit =
    crate::autocommit::AutoCommit<crate::hash_retention::Full, crate::signing::Runtime>;

/// Transactions on [`next`](crate::next) documents.
pub mod transaction {
    pub use crate::tx::{
        BlockOrText, CommitOptions, Failure, OwnedTransaction, Result, Success, Transactable,
        Transaction,
    };
}
