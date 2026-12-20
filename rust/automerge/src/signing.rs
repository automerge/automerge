// The public document aliases make this trait reachable, but it is sealed
// and its module is private, so the crate-private types it names never leak.
#![allow(private_interfaces)]

use std::ops::RangeBounds;

use crate::actor::{ActorRemoval, ActorShift, ActorTable};
use crate::admission::NodeFragment;
use crate::author::Authors;
use crate::automerge::attestation::AttestedState;
use crate::change_graph::{ChangeGraph, NodeIdx};
use crate::config::DocumentAuthor;
use crate::hash_retention::HashRetention;
use crate::signature::Signature;
use crate::{Author, AutomergeError, Change, ChangeHash};

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::Unsigned {}
    impl Sealed for super::Runtime {}
    impl Sealed for super::Signed {}
}

/// Whether a document type can be attested, and the attested state it owns.
pub trait Signing:
    sealed::Sealed + std::fmt::Debug + Clone + Default + Send + Sync + 'static
{
    /// `false` makes every attested path a constant no-op.
    const ATTESTABLE: bool;

    /// The state for a new document authored by `author`, and the
    /// document's author bytes.
    ///
    /// # Panics
    ///
    /// If `author` selects attestation and `Self` cannot attest.
    fn new(author: DocumentAuthor<'static>, actors: &ActorTable)
        -> (Self, Option<Author<'static>>);

    /// # Panics
    ///
    /// If `runtime` is attested and `Self` cannot attest.
    fn from_runtime(runtime: Runtime) -> Self;

    fn into_runtime(self) -> Runtime;

    fn attested(&self) -> Option<&AttestedState>;

    fn attested_mut(&mut self) -> Option<&mut AttestedState>;

    fn is_attested(&self) -> bool {
        Self::ATTESTABLE && self.attested().is_some()
    }

    fn is_same_mode<T: Signing>(&self, other: &T) -> bool {
        self.is_attested() == other.is_attested()
    }

    fn when_attested<E>(&self, f: impl FnOnce() -> Result<(), E>) -> Result<(), E> {
        if self.is_attested() {
            f()
        } else {
            Ok(())
        }
    }

    fn has_pending_groups(&self) -> bool {
        self.pending_group_count() > 0
    }

    /// Number of retained incoming groups still waiting for causal context.
    fn pending_group_count(&self) -> usize {
        self.attested()
            .map_or(0, AttestedState::pending_group_count)
    }

    fn queued_changes(&self) -> impl Iterator<Item = &Change> {
        self.attested()
            .map(AttestedState::queued_changes)
            .into_iter()
            .flatten()
    }

    fn insert_actor(&mut self, actor: &ActorShift) {
        if let Some(attested) = self.attested_mut() {
            attested.insert_actor(actor);
        }
    }

    fn remove_actor(&mut self, actor: &ActorRemoval) {
        if let Some(attested) = self.attested_mut() {
            attested.remove_actor(actor);
        }
    }

    /// Whether any locally committed change is still unpublished.
    ///
    /// Signed-but-unpublished drafts count; retained incoming groups do not.
    fn has_local_drafts(&self) -> bool {
        self.attested().is_some_and(AttestedState::has_local_drafts)
    }

    /// Record a successful local commit as an unpublished draft.
    ///
    /// Only the local commit path may call this; imports and loads never
    /// create drafts.
    fn record_local_change(&mut self, node: NodeIdx, hash: ChangeHash) {
        if let Some(attested) = self.attested_mut() {
            attested.record_local_change(node, hash);
        }
    }

    /// Register newly applied changes as fragment candidates.
    fn changes_added<H: HashRetention>(
        &mut self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        hashes: impl IntoIterator<Item = ChangeHash>,
    ) {
        if let Some(attested) = self.attested_mut() {
            attested.changes_added(graph, authors, hashes);
        }
    }

    /// Proof-ready fragments within `levels`, newest first, or `None` for an
    /// unattested document.
    fn fragment_heads<H: HashRetention, R: RangeBounds<usize>>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        levels: R,
    ) -> Option<Vec<NodeFragment>> {
        Some(self.attested()?.fragment_heads(graph, authors, levels))
    }

    /// Whether the fragment `head` ends has its complete proof, or `None`
    /// for an unattested document.
    fn is_fragment_proved<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        head: ChangeHash,
    ) -> Option<bool> {
        Some(self.attested()?.is_fragment_proved(graph, authors, head))
    }

    /// The signatures proving `head`'s fragment, each with the node and
    /// hash it covers, when the document is attested and holds the proof.
    fn fragment_proof<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        head: ChangeHash,
    ) -> Option<Vec<(NodeIdx, ChangeHash, Signature)>> {
        self.attested()?.fragment_proof(graph, authors, head)
    }

    /// The identity a fork of this document takes: `author` if given,
    /// otherwise the current one, in this document's mode.
    fn prepare_fork_author(
        &self,
        current: Option<&Author<'static>>,
        author: Option<Option<Author<'static>>>,
        has_pending_edits: bool,
    ) -> Result<DocumentAuthor<'static>, AutomergeError> {
        let author = author.unwrap_or_else(|| current.cloned());
        match self.attested() {
            None => Ok(author.into()),
            Some(attested) => attested.prepare_fork_author(author, has_pending_edits),
        }
    }

    /// Install a prepared identity on a freshly cloned state.
    fn replace_fork_author(&mut self, author: &DocumentAuthor<'static>) {
        match (self.attested_mut(), author) {
            (None, DocumentAuthor::Unset | DocumentAuthor::Set(_)) => {}
            (Some(attested), DocumentAuthor::Verifier(verifier)) => {
                attested.replace_author(verifier.clone())
            }
            _ => unreachable!("prepared fork must preserve attestation"),
        }
    }
}

/// A document type that is never attested.
#[derive(Clone, Copy, Debug, Default)]
pub struct Unsigned;

impl Signing for Unsigned {
    const ATTESTABLE: bool = false;

    fn new(author: DocumentAuthor<'static>, _: &ActorTable) -> (Self, Option<Author<'static>>) {
        match author {
            DocumentAuthor::Unset => (Self, None),
            DocumentAuthor::Set(author) => (Self, Some(author)),
            DocumentAuthor::Verifier(_) => {
                panic!("attested mode needs a document type that can attest")
            }
        }
    }

    fn from_runtime(runtime: Runtime) -> Self {
        match runtime {
            Runtime::Unattested => Self,
            Runtime::Attested(_) => panic!("attested state needs a document type that can attest"),
        }
    }

    fn into_runtime(self) -> Runtime {
        Runtime::Unattested
    }

    #[inline]
    fn attested(&self) -> Option<&AttestedState> {
        None
    }

    #[inline]
    fn attested_mut(&mut self) -> Option<&mut AttestedState> {
        None
    }
}

/// Attestation chosen per document by its [`crate::Config`].
#[derive(Clone, Debug, Default)]
pub enum Runtime {
    #[default]
    Unattested,
    Attested(Box<AttestedState>),
}

impl Signing for Runtime {
    const ATTESTABLE: bool = true;

    fn new(
        author: DocumentAuthor<'static>,
        actors: &ActorTable,
    ) -> (Self, Option<Author<'static>>) {
        match author {
            DocumentAuthor::Unset => (Self::Unattested, None),
            DocumentAuthor::Set(author) => (Self::Unattested, Some(author)),
            DocumentAuthor::Verifier(verifier) => {
                let author = verifier.author().clone();
                (
                    Self::Attested(Box::new(AttestedState::new(actors, verifier))),
                    Some(author),
                )
            }
        }
    }

    fn from_runtime(runtime: Runtime) -> Self {
        runtime
    }

    fn into_runtime(self) -> Runtime {
        self
    }

    #[inline]
    fn attested(&self) -> Option<&AttestedState> {
        match self {
            Self::Unattested => None,
            Self::Attested(attested) => Some(attested),
        }
    }

    #[inline]
    fn attested_mut(&mut self) -> Option<&mut AttestedState> {
        match self {
            Self::Unattested => None,
            Self::Attested(attested) => Some(attested),
        }
    }
}

/// A document type that is always attested once constructed.
#[derive(Clone, Debug, Default)]
pub struct Signed(Runtime);

impl Signing for Signed {
    const ATTESTABLE: bool = true;

    /// # Panics
    ///
    /// If `author` does not select attestation.
    fn new(
        author: DocumentAuthor<'static>,
        actors: &ActorTable,
    ) -> (Self, Option<Author<'static>>) {
        assert!(
            matches!(author, DocumentAuthor::Verifier(_)),
            "a signed document needs an attested author"
        );
        let (runtime, author) = Runtime::new(author, actors);
        (Self(runtime), author)
    }

    fn from_runtime(runtime: Runtime) -> Self {
        Self(runtime)
    }

    fn into_runtime(self) -> Runtime {
        self.0
    }

    #[inline]
    fn attested(&self) -> Option<&AttestedState> {
        self.0.attested()
    }

    #[inline]
    fn attested_mut(&mut self) -> Option<&mut AttestedState> {
        self.0.attested_mut()
    }
}
