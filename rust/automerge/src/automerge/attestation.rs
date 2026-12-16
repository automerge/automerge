//! Document-owned attestation state and access to attested operations.
//!
//! Create an empty attested document with [`crate::Config::attested`] and
//! `from_config` (or load a signed fragment stream with
//! [`crate::LoadOptions::attested`]). Discover attested work with
//! [`crate::Automerge::signing_requests`], sign each request's message
//! externally, and submit the results through
//! [`crate::Automerge::insert_signatures`];
//! [`crate::Automerge::has_unpublished_changes`] reports whether local drafts
//! are still waiting on publication. The document retains its published
//! clock, pending groups, and required signatures across those calls; the
//! internal `AttestedDocument` handle that implements them is not part of the
//! public API.
//!
//! An attested document always has a current [`Author`] whose bytes form a
//! usable Ed25519 verifying key. The author is fixed at construction and
//! validated before any state exists; a new-author fork validates its author
//! first; see [`crate::AttestationAuthorError`]. The fixed author writes only
//! through actors it owns: `set_actor` rejects an actor bound to another
//! identity whether or not the document is attested. If an import later binds a manually selected
//! actor to another identity, local transaction entry panics before applying
//! operations; prefer automatic actor management.
//!
//! # Workflow
//!
//! 1. Configure with [`crate::Config::attested`], then construct with
//!    `from_config`, using the public key bytes as the author; the private
//!    key never enters Automerge. Load published bytes with
//!    [`crate::LoadOptions::attested`].
//! 2. Commit locally as usual. Local commits are immediately readable and
//!    become *drafts*: unpublished history only this author can prove.
//! 3. Call `signing_requests` for an owned [`SigningRequests`] snapshot of
//!    every unsigned local draft, without waiting for causal publication.
//!    Sign each [`SigningRequest::message`] (exactly those bytes; see
//!    [`crate::signature::signing_message`]) with the configured author's key
//!    outside Automerge.
//! 4. Submit `(hash, signature)` pairs with `insert_signatures`. Every entry
//!    gets an owned result; invalid or stale entries do not stop the rest.
//!    [`SignatureBatchOutcome::Completed`] means the batch was processed and
//!    completion ran once, **not** that everything is published: history
//!    blocked behind dependencies other authors still have to publish waits.
//!    [`SignatureBatchOutcome::PublicationFailed`] keeps all inserted
//!    evidence and completed local publication.
//! 5. To shut down: stop editing, commit, process signing, then wait for
//!    `has_unpublished_changes` to return `false` with the application's own
//!    timeout. The library has no worker or timer, and a timeout never
//!    relaxes proof requirements. Empty requests with unpublished history
//!    means publication is blocked on peers. `save` returns bytes only
//!    (durability is the caller's job) and contains published history with
//!    its proofs; drafts stay live in the document but are not recoverable
//!    from the bytes after exit.
//!
//! # Limits
//!
//! - Unsupported in an attested document, with checked errors: `fork_at` (signed
//!   historical views), building bundles (`make_bundle`, `bundle_document`),
//!   the sync protocol, and merging with an unattested document in either
//!   direction. Transfer published history with save/load, incremental saves,
//!   fragments or merge between //!   attested documents.
//! - Raw inspectors (`get_changes`, `get_change_by_hash`) show applied
//!   drafts and are not authenticated transport. `fragments` exports
//!   proof-ready fragments whose bytes carry their proof; only signed groups
//!   with complete proof are admitted on ingress.
//! - Published saves name only the actors their published changes
//!   reference: no draft operations, change bodies or draft-only actor IDs.
//! - Ingress enforces the existing per-hash byte and signature-entry limits
//!   on the wire; these do not cap a group's contents or total memory. Each
//!   retained incoming group owns its own copy of duplicated data, and there
//!   is no document-wide pending budget: a resource limitation, not a
//!   security bound. There is no state recovery after panic or crash.
//! - `anonymize` of an attested document is a new unattested diagnostic copy
//!   without proofs or drafts.
//! - Signing state is keyed by change hash, so only documents that retain
//!   every hash (the default document types) can be attested.

use std::collections::HashSet;
use std::ops::RangeBounds;

use crate::actor::{ActorRemoval, ActorShift, ActorTable};
use crate::admission::{select_fragments, HashFragment, PublishedHistory};
use crate::author::Authors;
use crate::change_graph::ChangeGraph;
use crate::clock::SeqClock;
use crate::config::DocumentAuthor;
use crate::error::AttestationAuthorErrorInner;
use crate::hash_retention::HashRetention;
use crate::op_set2::OpSet;
use crate::signature::error::AttestationError;
use crate::signature::Insert;
use crate::signature::{ed25519, Signature, SignatureStore};
use crate::storage::signatures::{HashEntries, SignaturesChunk};
use crate::{AttestationAuthorError, Author, Change, ChangeHash};
use error::InsertSignature;

use super::Automerge;

mod batch;
mod incoming;
pub(crate) mod persistence;
mod readiness;
mod requests;

use crate::storage::load::LoadedGroup;
use crate::AutomergeError;
pub use batch::{
    PublicationError, SignatureBatchOutcome, SignatureInsertError, SignatureInsertOutcome,
    SignatureRejection,
};
use incoming::{Incoming, PendingGroups, PreparedAdmission};
use persistence::PublishedGroup;
use readiness::{FragmentReadiness, OutgoingSelection};
use requests::LocalDrafts;
pub use requests::{SigningRequest, SigningRequests};

#[cfg(test)]
mod tests;

/// Contiguous published change sequences, maintained as a dependency-closed prefix.
#[derive(Clone, Debug)]
pub(super) struct PublishedClock {
    clock: SeqClock,
}

impl PublishedClock {
    fn new(actors: &ActorTable) -> Self {
        Self {
            clock: SeqClock::new(actors),
        }
    }

    pub(super) fn is_published_actor_seq(&self, actor: usize, seq: u32) -> bool {
        self.clock
            .get_for_actor(&actor)
            .is_some_and(|published| seq <= published.get())
    }

    fn insert_actor(&mut self, actor: &ActorShift) {
        self.clock.shift_actor(actor);
    }

    fn remove_actor(&mut self, actor: &ActorRemoval) {
        self.clock.remove_actor(actor);
    }

    pub(super) fn include_hashes<H: HashRetention>(
        &mut self,
        graph: &ChangeGraph<H>,
        hashes: impl IntoIterator<Item = ChangeHash>,
    ) {
        for hash in hashes {
            let (actor, seq) = graph
                .actor_seq_for_hash(&hash)
                .expect("published change belongs to the applied graph");
            self.clock.include(actor, Some(seq));
        }
    }
}

/// Whether the documentis attested, together with any attested state it owns.
#[derive(Clone, Debug, Default)]
pub(crate) enum AttestationState {
    #[default]
    Unattested,
    Attested(Box<AttestedState>),
}

impl AttestationState {
    /// The state for `author`, and the document's author bytes.
    pub(super) fn new(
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

    /// The identity a fork of this document takes: `author` if given,
    /// otherwise the current one, in this document's mode.
    pub(super) fn prepare_fork_author(
        &self,
        current: Option<&Author<'static>>,
        author: Option<Option<Author<'static>>>,
        has_pending_edits: bool,
    ) -> Result<DocumentAuthor<'static>, AutomergeError> {
        let author = author.unwrap_or_else(|| current.cloned());
        match self {
            Self::Unattested => Ok(author.into()),
            Self::Attested(attested) => {
                let author = author.ok_or(AttestationAuthorError(
                    AttestationAuthorErrorInner::MissingAuthor,
                ))?;
                let changed = &author != attested.author.author();
                let prepared = if changed {
                    ed25519::VerifyingAuthor::new(author).map_err(|error| {
                        AttestationAuthorError(AttestationAuthorErrorInner::InvalidKey(error))
                    })?
                } else {
                    attested.author.clone()
                };
                if changed && (has_pending_edits || !attested.local_drafts.is_empty()) {
                    return Err(AttestationError::UnpublishedLocalChanges.into());
                }
                Ok(DocumentAuthor::Verifier(prepared))
            }
        }
    }

    /// Install a prepared identity on a freshly cloned state.
    pub(super) fn replace_fork_author(&mut self, author: &DocumentAuthor<'static>) {
        match (self, author) {
            (Self::Unattested, DocumentAuthor::Unset | DocumentAuthor::Set(_)) => {}
            (Self::Attested(state), DocumentAuthor::Verifier(value)) => {
                state.author = value.clone()
            }
            _ => unreachable!("prepared fork must preserve attestation"),
        }
    }

    pub(crate) fn is_same_mode(&self, other: &Self) -> bool {
        self.is_attested() == other.is_attested()
    }

    pub(crate) fn is_attested(&self) -> bool {
        matches!(self, Self::Attested(_))
    }

    /// Run `f` only when the document is attested, propagating its result.
    pub(crate) fn when_attested<E>(&self, f: impl FnOnce() -> Result<(), E>) -> Result<(), E> {
        match self {
            Self::Unattested => Ok(()),
            Self::Attested(_) => f(),
        }
    }

    pub(super) fn has_pending_groups(&self) -> bool {
        self.pending_group_count() > 0
    }

    /// Number of retained incoming groups still waiting for causal context.
    pub(super) fn pending_group_count(&self) -> usize {
        match self {
            Self::Unattested => 0,
            Self::Attested(attested) => attested.pending.len(),
        }
    }

    pub(crate) fn queued_changes(&self) -> impl Iterator<Item = &Change> {
        match self {
            Self::Unattested => None,
            Self::Attested(attested) => Some(attested.pending.queued_changes()),
        }
        .into_iter()
        .flatten()
    }

    pub(crate) fn insert_actor(&mut self, actor: &ActorShift) {
        if let Self::Attested(attested) = self {
            attested.published.insert_actor(actor);
        }
    }

    pub(crate) fn remove_actor(&mut self, actor: &ActorRemoval) {
        if let Self::Attested(attested) = self {
            attested.published.remove_actor(actor);
        }
    }

    /// Whether any locally committed change is still unpublished.
    ///
    /// Signed-but-unpublished drafts count; retained incoming groups do not.
    pub(super) fn has_local_drafts(&self) -> bool {
        match self {
            Self::Unattested => false,
            Self::Attested(attested) => !attested.local_drafts.is_empty(),
        }
    }

    /// Record a successful local commit as an unpublished draft.
    ///
    /// Only the local commit path may call this; imports and loads never
    /// create drafts.
    pub(crate) fn record_local_change(&mut self, hash: ChangeHash) {
        if let Self::Attested(attested) = self {
            attested.local_drafts.insert(hash);
        }
    }

    /// Register newly applied changes as fragment candidates.
    pub(crate) fn changes_added<H: HashRetention>(
        &mut self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        hashes: impl IntoIterator<Item = ChangeHash>,
    ) {
        let Self::Attested(attested) = self else {
            return;
        };
        let mut ready = false;
        for hash in hashes {
            if hash.fragment_level() == 0 {
                continue;
            }
            attested.fragment_readiness.register(graph, hash, |hash| {
                has_signature(graph, authors, &attested.signatures, hash)
            });
            ready |= attested.fragment_readiness.is_ready(&hash);
        }
        if ready {
            attested.reclaim_covered(graph);
        }
    }

    /// Proof-ready fragments within `levels`, newest first, or `None` for an
    /// unattested document.
    pub(super) fn fragment_heads<H: HashRetention, R: RangeBounds<usize>>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        levels: R,
    ) -> Option<Vec<HashFragment>> {
        let Self::Attested(attested) = self else {
            return None;
        };
        let mut fragments = OutgoingSelection::new(graph, &attested.fragment_readiness)
            .collect(|hash| has_signature(graph, authors, &attested.signatures, hash));
        fragments.retain(|fragment| levels.contains(&fragment.level));
        Some(fragments)
    }

    /// Whether the fragment `head` ends has its complete proof, or `None`
    /// for an unattested document.
    pub(super) fn is_fragment_proved<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        head: ChangeHash,
    ) -> Option<bool> {
        let Self::Attested(attested) = self else {
            return None;
        };
        Some(
            graph
                .fragment_requirements(head)
                .is_some_and(|requirements| {
                    requirements.is_satisfied_by(|hash| {
                        has_signature(graph, authors, &attested.signatures, hash)
                    })
                }),
        )
    }

    /// The signatures chunk proving `head`'s fragment, when the document is
    /// attested and holds the proof.
    pub(super) fn fragment_proof<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        head: ChangeHash,
    ) -> Option<SignaturesChunk<'static>> {
        let Self::Attested(attested) = self else {
            return None;
        };
        attested.fragment_proof(graph, authors, head)
    }

    fn attested_mut(&mut self) -> Result<&mut AttestedState, error::NotAttested> {
        match self {
            AttestationState::Unattested => Err(error::NotAttested),
            AttestationState::Attested(attested) => Ok(attested),
        }
    }
}

/// Long-lived attested data owned by the document.
#[derive(Clone, Debug)]
pub(crate) struct AttestedState {
    author: ed25519::VerifyingAuthor<'static>,
    published: PublishedClock,
    signatures: SignatureStore,
    fragment_readiness: FragmentReadiness,
    pending: PendingGroups,
    local_drafts: LocalDrafts,
}

impl AttestedState {
    fn new(actors: &ActorTable, author: ed25519::VerifyingAuthor<'static>) -> Self {
        Self {
            author,
            published: PublishedClock::new(actors),
            signatures: SignatureStore::default(),
            fragment_readiness: FragmentReadiness::default(),
            pending: PendingGroups::default(),
            local_drafts: LocalDrafts::default(),
        }
    }

    pub(crate) fn verifier(&self) -> &ed25519::VerifyingAuthor<'static> {
        &self.author
    }

    /// Encode the trailing signature chunk for `head`'s canonical fragment,
    /// or `None` if a required signature is missing.
    pub(super) fn fragment_proof<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        head: ChangeHash,
    ) -> Option<SignaturesChunk<'static>> {
        let requirements = graph.fragment_requirements(head)?;
        let entries: Option<Vec<_>> = requirements
            .hashes()
            .map(|hash| {
                signature_for(graph, authors, &self.signatures, hash)
                    .map(|signature| (*hash, Signature::ed25519(*signature)))
            })
            .collect();
        let entries = HashEntries::canonicalize(entries?)
            .expect("one signature per distinct required hash is within wire limits");
        Some(SignaturesChunk::encode(entries))
    }

    /// Reclaim fragment candidates and signature records made redundant by a
    /// *published* replacement cover.
    ///
    /// Retains every frontier of a still-registered candidate, all evidence for
    /// unpublished changes, and published loose fallbacks that no published
    /// cover represents. A cover that is merely signature-ready (exportable but
    /// blocked on an unpublished boundary) never retires anything.
    pub(super) fn reclaim_covered<H: HashRetention>(&mut self, graph: &ChangeGraph<H>) {
        let published = &self.published;
        let represented = self.fragment_readiness.prune_covered(graph, |hash| {
            graph
                .actor_seq_for_hash(hash)
                .is_some_and(|(actor, seq)| published.is_published_actor_seq(actor, seq))
        });
        let live_frontiers: HashSet<ChangeHash> = self
            .fragment_readiness
            .required_frontiers()
            .copied()
            .collect();

        self.signatures.retain_hashes(|hash| {
            if live_frontiers.contains(hash) {
                return true;
            }
            let Some((actor, seq)) = graph.actor_seq_for_hash(hash) else {
                debug_assert!(
                    false,
                    "retained signature hash {hash} missing from ChangeGraph"
                );
                return false;
            };
            if !published.is_published_actor_seq(actor, seq) {
                return true;
            }
            // Published hard heads are no longer candidates, so a published
            // cover already represents them; published loose fallbacks survive
            // until a published cover represents them.
            hash.fragment_level() == 0 && !represented.contains(hash)
        });
    }

    /// Remove local drafts that are now published, whether by local
    /// completion or by incoming admission.
    pub(super) fn remove_published_drafts<H: HashRetention>(&mut self, graph: &ChangeGraph<H>) {
        let published = &self.published;
        self.local_drafts.remove(|hash| {
            graph
                .actor_seq_for_hash(hash)
                .is_some_and(|(actor, seq)| published.is_published_actor_seq(actor, seq))
        });
    }
}

pub(super) fn signature_for<'a, H: HashRetention>(
    graph: &ChangeGraph<H>,
    authors: &Authors,
    signatures: &'a SignatureStore,
    hash: &ChangeHash,
) -> Option<&'a ed25519::Signature> {
    let (actor, _) = graph.actor_seq_for_hash(hash)?;
    let author = authors.get_author_for_actor(actor)?;
    signatures
        .ed25519_entries(hash)
        .find_map(|(signed_author, signature)| (*signed_author == author).then_some(signature))
}

pub(super) fn has_signature<H: HashRetention>(
    graph: &ChangeGraph<H>,
    authors: &Authors,
    signatures: &SignatureStore,
    hash: &ChangeHash,
) -> bool {
    signature_for(graph, authors, signatures, hash).is_some()
}

/// Access to an attested document in an attested document, obtained via
/// [`Automerge::try_attested`].
#[derive(Debug)]
pub(crate) struct AttestedDocument<'a, H: HashRetention> {
    graph: &'a ChangeGraph<H>,
    ops: &'a OpSet,
    authors: &'a Authors,
    state: &'a mut AttestedState,
}

impl<H: HashRetention> AttestedDocument<'_, H> {
    fn admit_with_pending(
        &self,
        groups: Vec<LoadedGroup>,
    ) -> Result<PreparedAdmission, AutomergeError> {
        Incoming {
            graph: self.graph,
            ops: self.ops,
            authors: self.authors,
            state: self.state,
        }
        .prepare(groups)
    }

    fn signing_requests(&self) -> SigningRequests {
        SigningRequests::for_hashes(self.state.local_drafts.iter().filter(|hash| {
            !has_signature(self.graph, self.authors, &self.state.signatures, hash)
                && self
                    .graph
                    .actor_seq_for_hash(hash)
                    .and_then(|(actor, _)| self.authors.get_author_for_actor(actor))
                    .is_some_and(|author| {
                        author.as_bytes() == self.state.author.author().as_bytes()
                    })
        }))
    }

    /// Whether this exact applied change belongs to published history.
    pub(crate) fn is_published(&self, hash: &ChangeHash) -> bool {
        self.graph
            .actor_seq_for_hash(hash)
            .is_some_and(|(actor, seq)| self.state.published.is_published_actor_seq(actor, seq))
    }

    fn publish_proved_local(&mut self) {
        let fragments = self.local_candidate_fragments();
        let selection = select_fragments(&*self, &fragments);
        let members: Vec<ChangeHash> = selection
            .selected()
            .flat_map(|fragment| fragment.members.iter().copied())
            .collect();
        self.state.published.include_hashes(self.graph, members);
    }

    /// Independently proved, not-wholly-published local descriptors.
    ///
    /// Every fragment requires a signature on its own head (the maximum sequence
    /// for the head's actor), so scanning `verified_hashes` visits only live
    /// signed heads rather than every applied change in the document.
    ///
    /// Each required frontier must carry its own exact signature. Published
    /// membership of a frontier is not proof: a published change's evidence
    /// may have been reclaimed by a published cover, and that cover supports
    /// the previously published contents, not a new candidate including them.
    fn local_candidate_fragments(&self) -> Vec<HashFragment> {
        let mut candidates = Vec::new();
        for &head in self.state.signatures.verified_hashes() {
            if self.is_published(&head)
                || !has_signature(self.graph, self.authors, &self.state.signatures, &head)
            {
                continue;
            }
            let Some(requirements) = self.graph.fragment_requirements(head) else {
                debug_assert!(
                    false,
                    "verified signature hash {head} missing from ChangeGraph"
                );
                continue;
            };
            if requirements.is_satisfied_by(|hash| {
                has_signature(self.graph, self.authors, &self.state.signatures, hash)
            }) {
                let fragment = self
                    .graph
                    .hash_fragment(head)
                    .expect("local head belongs to the graph");
                candidates.push(fragment);
            }
        }
        candidates
    }

    /// Verify `signature` under the change's historical author and retain it.
    ///
    /// Pure receipt: no publication, retirement or reclamation happens here.
    pub(super) fn receive_signature(
        &mut self,
        hash: &ChangeHash,
        signature: &ed25519::Signature,
    ) -> Result<Insert, InsertSignature> {
        let (actor, _) = self
            .graph
            .actor_seq_for_hash(hash)
            .ok_or(InsertSignature::UnknownChange { change: *hash })?;
        let actor_id = &self.ops.actors[actor];
        let author = self.authors.get_author_for_actor(actor).ok_or_else(|| {
            InsertSignature::MissingAuthor {
                change: *hash,
                actor: actor_id.clone(),
            }
        })?;
        let prepared;
        let verifier = if author.as_bytes() == self.state.author.author().as_bytes() {
            &self.state.author
        } else {
            prepared = ed25519::VerifyingAuthor::new(author).map_err(|source| {
                InsertSignature::InvalidAuthorKey {
                    change: *hash,
                    actor: actor_id.clone(),
                    source,
                }
            })?;
            &prepared
        };
        let witness =
            verifier
                .verify_hash(hash, signature)
                .map_err(|e| InsertSignature::Verification {
                    change: *hash,
                    source: e,
                })?;
        let had_evidence = has_signature(self.graph, self.authors, &self.state.signatures, hash);
        let inserted =
            self.state
                .signatures
                .insert_ed25519(witness)
                .map_err(|e| InsertSignature::Store {
                    change: *hash,
                    source: e,
                })?;
        if !had_evidence && has_signature(self.graph, self.authors, &self.state.signatures, hash) {
            self.state.fragment_readiness.signature_added(hash);
        }
        Ok(inserted)
    }

    /// Publish proved local history, retire published tracking entries and
    /// reclaim evidence made redundant by published covers.
    pub(super) fn publish_local(&mut self) {
        self.publish_proved_local();
        self.state.reclaim_covered(self.graph);
        self.state.remove_published_drafts(self.graph);
    }
}

impl<H: HashRetention> PublishedHistory for AttestedDocument<'_, H> {
    fn contains(&self, hash: &ChangeHash) -> bool {
        self.is_published(hash)
    }
}

impl<H: HashRetention> Automerge<H> {
    /// Validate proof-bearing input before applying any newly selected contents.
    pub(crate) fn admit_loaded_groups(
        &mut self,
        groups: Vec<LoadedGroup>,
    ) -> Result<(), AutomergeError> {
        if groups.is_empty() {
            return Ok(());
        }
        self.admit_attested_groups(groups)
    }

    fn retry_pending_groups(&mut self) -> Result<(), AutomergeError> {
        if !self.attestation.has_pending_groups() {
            return Ok(());
        }
        self.admit_attested_groups(Vec::new())
    }

    fn admit_attested_groups(&mut self, groups: Vec<LoadedGroup>) -> Result<(), AutomergeError> {
        let prepared = self
            .try_with_attestation(|signing| signing.admit_with_pending(groups))
            .expect("signed admission requires an attested document")?;
        let changes: Vec<Change> = prepared.changes().into_iter().cloned().collect();
        if !changes.is_empty() {
            let hashes: Vec<ChangeHash> = changes.iter().map(Change::hash).collect();
            self.apply_changes_batch_with(changes, false)?;
            self.attestation
                .changes_added(&self.change_graph, &self.authors, hashes);
        }
        // Graph/actor mutation ended; use a fresh aligned view for publication.
        self.try_with_attestation(|mut signing| prepared.complete(&mut signing))
            .expect("application preserves attestation");
        Ok(())
    }

    /// Verify and insert signatures for applied changes, then complete
    /// publication once.
    ///
    /// Inputs are processed in order; every occurrence, including duplicates,
    /// receives an owned [`SignatureInsertOutcome`]. Each signature is checked
    /// against the author recorded for the change's actor, not the current
    /// local author.
    pub fn insert_signatures(
        &mut self,
        inputs: impl IntoIterator<Item = (ChangeHash, ed25519::Signature)>,
    ) -> SignatureBatchOutcome {
        if !self.is_attested() {
            return SignatureBatchOutcome::Rejected {
                error: error::NotAttested.into(),
            };
        }
        let insertions = match self.try_with_attestation(|mut signing| {
            inputs
                .into_iter()
                .map(|(hash, signature)| SignatureInsertOutcome {
                    hash,
                    signature,
                    result: signing.receive_signature(&hash, &signature),
                })
                .collect::<Vec<_>>()
        }) {
            Err(error) => {
                return SignatureBatchOutcome::Rejected {
                    error: error.into(),
                }
            }
            Ok(insertions) => insertions,
        };
        match self.complete_publication() {
            Ok(()) => SignatureBatchOutcome::Completed { insertions },
            Err(error) => SignatureBatchOutcome::PublicationFailed { insertions, error },
        }
    }

    /// Publish newly proved local history and admit pending groups enabled by
    /// it, repeating only while the retry settles a retained group.
    ///
    /// A retry with no new input can only make progress by selecting a pending
    /// group, and every selected group leaves the pending set whether it
    /// applied new history, merely merged proof for already-applied contents
    /// or only advanced publication. Any of those can enable a further local
    /// publication, so another local pass follows. The pending set is finite
    /// and strictly shrinks on each continued iteration, bounding the loop.
    ///
    /// Local publication is attempted first and always retained. Incoming
    /// retry failures surface as [`PublicationError`] with everything done so
    /// far kept.
    pub(crate) fn complete_publication(&mut self) -> Result<(), PublicationError> {
        if !self.is_attested() {
            return Ok(());
        }
        loop {
            self.with_attestation(|mut signing| signing.publish_local());
            let before = self.attestation.pending_group_count();
            if before == 0 {
                return Ok(());
            }
            self.retry_pending_groups()
                .map_err(PublicationError::Admission)?;
            if self.attestation.pending_group_count() == before {
                return Ok(());
            }
        }
    }

    /// Return owned messages for every unsigned local draft.
    ///
    /// Discovery does not wait for dependencies to publish and does not consume
    /// requests. Imported changes are never eligible. Empty requests may coexist
    /// with signed-but-unpublished work.
    ///
    /// # Errors
    /// Returns an error for unattested documents.
    pub fn signing_requests(&mut self) -> Result<SigningRequests, error::NotAttested> {
        if !self.is_attested() {
            return Err(error::NotAttested);
        }
        self.try_with_attestation(|attested| attested.signing_requests())
    }

    /// Whether locally committed history still awaits publication.
    ///
    /// Read-only; ignores unapplied incoming groups and uncommitted operations.
    /// Signed-but-unpublished drafts count; unattested documents return false.
    pub fn has_unpublished_changes(&self) -> bool {
        self.attestation.has_local_drafts()
    }

    /// Whether the document is in an attested document.
    #[inline]
    pub fn is_attested(&self) -> bool {
        // a constant for documents that cannot sign, so their builds drop
        // the signing paths
        H::AUDIT == crate::automerge::AuditMode::Enabled && self.attestation.is_attested()
    }

    /// Run an attested operation, or return the default result without
    /// evaluating it on an unattested document.
    pub(crate) fn with_attestation<T: Default>(
        &mut self,
        operation: impl FnOnce(AttestedDocument<'_, H>) -> T,
    ) -> T {
        self.try_with_attestation(operation).unwrap_or_default()
    }

    /// Run an operation with established attested access.
    pub(crate) fn try_with_attestation<T>(
        &mut self,
        operation: impl FnOnce(AttestedDocument<'_, H>) -> T,
    ) -> Result<T, error::NotAttested> {
        self.try_attested().map(operation)
    }

    /// Borrow this document's [`AttestedDocument`] handle.
    ///
    /// # Errors
    ///
    /// Fails if the document is not attested.
    pub(crate) fn try_attested(&mut self) -> Result<AttestedDocument<'_, H>, error::NotAttested> {
        let state = self.attestation.attested_mut()?;
        Ok(AttestedDocument {
            graph: &self.change_graph,
            ops: &self.ops,
            authors: &self.authors,
            state,
        })
    }

    /// Complete published canonical groups with their own proofs, newest first.
    ///
    /// Returns an empty list for unattested documents. Members already known to
    /// a receiver are included: groups are never truncated. Groups whose
    /// history is entirely within the causal past of `known_heads` are
    /// omitted; a group with any member outside that past is emitted whole.
    pub(crate) fn published_groups(&self, known_heads: &[ChangeHash]) -> Vec<PublishedGroup> {
        let (true, AttestationState::Attested(signing)) = (self.is_attested(), &self.attestation)
        else {
            return Vec::new();
        };
        let known = self
            .change_graph
            .seq_clock_for_heads(known_heads)
            .unwrap_or_else(|_| self.change_graph.empty_clock());
        persistence::published_cover(&self.change_graph, &self.authors, signing)
            .into_iter()
            .filter(|fragment| {
                fragment.members.iter().any(|hash| {
                    let (actor, seq) = self
                        .change_graph
                        .actor_seq_for_hash(hash)
                        .expect("cover member is applied");
                    known
                        .get_for_actor(&actor)
                        .is_none_or(|bound| bound.get() < seq)
                })
            })
            .map(|fragment| {
                let proof = signing
                    .fragment_proof(&self.change_graph, &self.authors, fragment.head)
                    .expect("published cover fragments carry complete resident proof");
                let changes = self
                    .get_changes_by_hashes(fragment.members.iter().copied())
                    .expect("published members are applied");
                PublishedGroup {
                    fragment,
                    changes,
                    signatures: proof.into_entries(),
                }
            })
            .collect()
    }

    /// Heads of the published projection (the published subgraph's own heads).
    pub(crate) fn published_heads(&self) -> Vec<ChangeHash> {
        let (true, AttestationState::Attested(signing)) = (self.is_attested(), &self.attestation)
        else {
            return self.change_graph.heads().collect();
        };
        self.change_graph.heads_at_clock(&signing.published.clock)
    }
}

pub mod error {
    use crate::signature;
    use crate::signature::ed25519;
    use crate::{ActorId, ChangeHash};

    /// Failure to verify and insert a signature for an already-applied change.
    #[derive(Debug, thiserror::Error)]
    pub enum InsertSignature {
        #[error("change {change} is not applied in this document")]
        UnknownChange { change: ChangeHash },
        #[error("actor {actor} of change {change} has no recorded author")]
        MissingAuthor { change: ChangeHash, actor: ActorId },
        #[error(
            "author of actor {actor} for change {change} cannot supply an Ed25519 key: {source}"
        )]
        InvalidAuthorKey {
            change: ChangeHash,
            actor: ActorId,
            #[source]
            source: ed25519::error::VerifyingAuthor,
        },
        #[error("signature verification failed for change {change}: {source}")]
        Verification {
            change: ChangeHash,
            #[source]
            source: ed25519::error::Verification,
        },
        #[error("signature insertion failed for change {change}: {source}")]
        Store {
            change: ChangeHash,
            #[source]
            source: signature::InsertError,
        },
    }

    /// An operation available only to attested documents was requested on an
    /// unattested one.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
    #[error("operation requires an attested document")]
    pub struct NotAttested;
}
