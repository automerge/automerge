use crate::author::Author;
use crate::storage::load::Error as LoadError;
use crate::types::{ActorId, ScalarValue};
use crate::value::DataType;
use crate::{Change, ChangeHash, Cursor, LoadChangeError, ObjType, PatchAction};
use thiserror::Error;

pub use crate::change_graph::{MissingDep, UnretainedHashes};

/// An attested document's current author is absent or cannot supply a usable
/// Ed25519 key.
///
/// Returned by attested construction, loading and forking. Rejection
/// leaves the source document unchanged. No signing key is required.
#[derive(Error, Debug)]
#[error("{0}")]
pub struct AttestationAuthorError(#[source] pub(crate) AttestationAuthorErrorInner);

#[derive(Error, Debug)]
pub(crate) enum AttestationAuthorErrorInner {
    #[error("an attested document needs an author")]
    MissingAuthor,
    #[error("attested author is unusable: {0}")]
    InvalidKey(#[source] crate::signature::ed25519::error::VerifyingAuthor),
}

#[derive(Error, Debug)]
pub enum AutomergeError {
    #[error("actor {actor} is associated with a different author identity")]
    ActorAuthorMismatch { actor: ActorId },
    #[error(transparent)]
    ChangeGraph(#[from] MissingDep),
    /// Writing a bundle needs hashes this document has freed.
    #[error(transparent)]
    UnretainedHashes(#[from] UnretainedHashes),
    #[error("failed to load compressed data: {0}")]
    Deflate(#[source] std::io::Error),
    #[error("duplicate seq {0} found for actor {1}")]
    DuplicateSeqNumber(u64, ActorId),
    #[error("duplicate author assignment {0} for actor {1} found for seq {2}")]
    DuplicateAuthor(Author<'static>, ActorId, u64),
    #[error("change for actor {1} has an author footer but seq is {0}, expected 1")]
    AuthorOnNonInitialSeq(u64, ActorId),
    #[error("duplicate actor {0}: possible document clone")]
    DuplicateActorId(ActorId),
    #[error("general failure")]
    Fail,
    #[error("invalid actor ID `{0}`")]
    InvalidActorId(String),
    #[error("invalid actor index `{0}`")]
    InvalidActorIndex(usize),
    #[error(transparent)]
    InvalidChangeHashBytes(#[from] InvalidChangeHashSlice),
    #[error("invalid UTF-8 character at {0}")]
    InvalidCharacter(usize),
    #[error("invalid hash {0}")]
    InvalidHash(ChangeHash),
    #[error("this operation needs change hashes that are only kept in audit mode, call enable_audit_mode() first")]
    AuditModeRequired,
    #[error("index {0} is out of bounds")]
    InvalidIndex(usize),
    #[error("invalid obj id `{0}`")]
    InvalidObjId(String),
    #[error("invalid obj id format `{0}`")]
    InvalidObjIdFormat(String),
    /// An incoming change cannot be applied: it is malformed, or it does not
    /// fit the history it depends on.
    #[error("invalid change: {0}")]
    InvalidChange(&'static str),
    #[error("the timestamp {0} is out of range")]
    InvalidTimestamp(i64),
    #[error("invalid op for object of type `{0}`")]
    InvalidOp(ObjType),
    #[error("seq {0} is out of bounds")]
    InvalidSeq(u64),
    #[error("cursor {0} is invalid")]
    InvalidCursor(Cursor),
    #[error("op has no valid cursor")] // this error sucks
    InvalidCursorOp,
    #[error("cursor format is invalid")]
    InvalidCursorFormat,
    #[error("invalid type of value, expected `{expected}` but received `{unexpected}`")]
    InvalidValueType {
        expected: String,
        unexpected: String,
    },
    #[error(transparent)]
    Load(#[from] LoadError),
    #[error(transparent)]
    LoadChangeError(#[from] LoadChangeError),
    #[error("increment operations must be against a counter value")]
    MissingCounter,
    #[error("hash {0} does not correspond to a change in this document")]
    MissingHash(ChangeHash),
    #[error("change id {0} does not correspond to a change in this document")]
    InvalidChangeId(String),
    #[error("change's deps should already be in the document")]
    MissingDeps,
    #[error("compressed chunk was not a change")]
    NonChangeCompressed,
    #[error("id was not an object id")]
    NotAnObject,
    #[error(transparent)]
    HydrateError(#[from] HydrateError),
    #[error("{0}")]
    EncodingError(String),
    #[error("failed to decode bundle: {0}")]
    DecodeBundle(Box<dyn std::error::Error + Send + Sync + 'static>),
    /// A caller-supplied [`crate::FragmentMeta`] names history this document
    /// cannot resolve.
    #[error("invalid fragment: {0}")]
    InvalidFragment(&'static str),
    /// A bundle is malformed or its metadata contradicts its contents.
    #[error(transparent)]
    MalformedBundle(#[from] crate::MalformedBundle),
    #[error(transparent)]
    Signing(#[from] crate::signature::error::AttestationError),
    #[error(transparent)]
    SigningAuthor(#[from] AttestationAuthorError),
}

impl AutomergeError {
    pub(crate) fn encoding(error: impl std::fmt::Display) -> Self {
        Self::EncodingError(error.to_string())
    }

    pub(crate) fn duplicate_seq(c: &Change) -> Self {
        Self::DuplicateSeqNumber(c.seq(), c.actor_id().clone())
    }

    pub(crate) fn duplicate_author(c: &Change) -> Self {
        Self::DuplicateAuthor(
            c.author()
                .map_or(Author::from(vec![]), |author| author.into_owned()),
            c.actor_id().clone(),
            c.seq(),
        )
    }

    pub(crate) fn author_on_non_initial_seq(c: &Change) -> Self {
        Self::AuthorOnNonInitialSeq(c.seq(), c.actor_id().clone())
    }
}

impl PartialEq for AutomergeError {
    fn eq(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }
}

#[cfg(feature = "wasm")]
impl From<AutomergeError> for wasm_bindgen::JsValue {
    fn from(err: AutomergeError) -> Self {
        js_sys::Error::new(&std::format!("{}", err)).into()
    }
}

#[derive(Error, Debug)]
#[error("Invalid actor ID: {0}")]
pub struct InvalidActorId(pub String);

#[derive(Error, Debug)]
#[error("Invalid author: {0}")]
pub struct InvalidAuthor(pub String);

#[derive(Error, Debug, PartialEq)]
#[error("Invalid scalar value, expected {expected} but received {unexpected}")]
pub(crate) struct InvalidScalarValue {
    pub(crate) raw_value: ScalarValue,
    pub(crate) datatype: DataType,
    pub(crate) unexpected: String,
    pub(crate) expected: String,
}

#[derive(Error, Debug, Eq, PartialEq)]
#[error("Invalid change hash slice: {0:?}")]
pub struct InvalidChangeHashSlice(pub Vec<u8>);

#[derive(Error, Debug, Eq, PartialEq)]
#[error("Invalid object ID: {0}")]
pub struct InvalidObjectId(pub String);

#[derive(Error, Debug)]
#[error("Invalid element ID: {0}")]
pub struct InvalidElementId(pub String);

#[derive(Error, Debug)]
#[error("Invalid OpID: {0}")]
pub struct InvalidOpId(pub String);

#[derive(Error, Debug)]
pub enum InvalidOpType {
    #[error("unrecognized action index {0}")]
    UnknownAction(u64),
    #[error("non numeric argument for inc op")]
    NonNumericInc,
}

#[derive(Error, Debug)]
pub enum HydrateError {
    //#[error(transparent)]
    //ChangeGraph(#[from] MissingDep),
    #[error("general failure")]
    Fail,
    #[error("invalid index {0} for sequence")]
    InvalidIndex(usize),
    #[error("invalid key {0} for map")]
    InvalidKey(String),
    #[error("increment of a non-counter")]
    BadIncrement,
    #[error("invalid op applied to map")]
    InvalidMapOp,
    #[error("invalid op appied to list")]
    InvalidListOp,
    #[error("invalid op applied to map: {0}")]
    InvalidTextOp(PatchAction),
    #[error("invalid prop in patch: {0}")]
    ApplyInvalidProp(PatchAction),
    #[error("invalid encoding for text value")]
    InvalidEncoding,
}

#[derive(Error, Debug)]
pub enum UpdateObjectError {
    #[error("cannot change object type")]
    ChangeType,
    #[error(transparent)]
    Automerge(#[from] AutomergeError),
}

impl From<std::convert::Infallible> for AutomergeError {
    fn from(error: std::convert::Infallible) -> Self {
        match error {}
    }
}
