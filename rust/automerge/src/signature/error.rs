//! Structural and admission errors for change signatures and signed fragments.

use crate::ChangeHash;

use super::ed25519;

/// A signature length exceeding the maximum of 1024 bytes.
#[derive(Debug, thiserror::Error)]
pub enum SignatureBytes {
    #[error("the signature size, '{actual}' bytes, exceeds the maximum")]
    ExceededSize {
        /// Length of the rejected signature bytes.
        actual: u64,
    },
}

/// A malformed domain-separated signing message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SigningMessage {
    #[error("signing message does not begin with the automerge-change-signature-v1 domain prefix")]
    InvalidPrefix,
    #[error("signing message hash suffix must be 32 bytes, found {actual}")]
    InvalidHashLength { actual: usize },
}

/// Structural canonicality or actor-chain failure for an incoming signed group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidFragment {
    #[error("incoming group has no changes")]
    Empty,
    #[error("incoming group contains duplicate member {0}")]
    DuplicateMember(ChangeHash),
    #[error("incoming group does not have a single reachable head")]
    NotSingleHeaded,
    #[error("level-zero head {0} cannot have additional fragment members")]
    NonSingletonLoose(ChangeHash),
    #[error("member {member} does not belong below head {head} at its fragment level")]
    InvalidMemberLevel {
        head: ChangeHash,
        member: ChangeHash,
    },
    #[error("actor sequence chain is discontinuous or missing predecessor ancestry at {0}")]
    BrokenActorChain(ChangeHash),
    #[error("incoming group for head {0} does not match canonical fragment membership")]
    NonCanonicalMembership(ChangeHash),
}

/// Failure to verify an incoming group's attached proof against established authors.
#[derive(Debug, thiserror::Error)]
pub enum ProofError {
    #[error("attached proof has no valid signature for required change {0}")]
    MissingSignature(ChangeHash),
    #[error("required change {0} has no established author")]
    MissingAuthor(ChangeHash),
    #[error("author of required change {hash} cannot supply an Ed25519 key: {source}")]
    InvalidAuthorKey {
        hash: ChangeHash,
        #[source]
        source: ed25519::error::VerifyingAuthor,
    },
}

/// Failure to import or apply history in an attested document.
#[derive(Debug, thiserror::Error)]
pub enum AttestationError {
    #[error("unauthenticated changes cannot be imported into an attested document")]
    UnauthenticatedChanges,
    #[error("fork_at is not supported by an attested document")]
    ForkAtNotSupported,
    #[error("arbitrary bundling is not supported by an attested document; use fragment export")]
    BundleNotSupported,
    #[error("merge requires both documents to be attested or both unattested")]
    MergeModeMismatch,
    #[error("the sync protocol is not supported by an attested document; transfer published history with save/load or merge")]
    SyncNotSupported,
    #[error("rescue cannot evaluate signed data; load it as an attested document instead")]
    RescueNotSupported,
    #[error("local changes are still unpublished; publish or keep the current author before forking with a different author")]
    UnpublishedLocalChanges,
    #[error("an attested document must keep every change hash")]
    AuditModeRequired,
    #[error("this document type cannot be attested; use next::SignedAutomerge")]
    SignedTypeRequired,
    #[error("a signed document needs an attested author")]
    AttestedAuthorRequired,
    #[error("incoming group is not a canonical fragment: {0}")]
    InvalidFragment(#[from] InvalidFragment),
    #[error("incoming group has an invalid or incomplete proof: {0}")]
    InvalidProof(#[from] ProofError),
}
