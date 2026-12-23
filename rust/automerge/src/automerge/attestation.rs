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
use crate::admission::{select_fragments, NodeFragment, PublishedHistory};
use crate::author::Authors;
use crate::change_graph::{ChangeGraph, NodeIdx};
use crate::clock::SeqClock;
use crate::config::DocumentAuthor;
use crate::error::AttestationAuthorErrorInner;
use crate::hash_retention::HashRetention;
use crate::hash_retention::Retained;
use crate::op_set2::OpSet;
use crate::signature::error::AttestationError;
use crate::signature::Insert;
use crate::signature::{ed25519, Signature, SignatureStore};
use crate::signing::{Signing, Unsigned};
use crate::storage::signatures::{HashEntries, SignaturesChunk};
use crate::storage::{CompressConfig, Document};
use crate::{ActorId, AttestationAuthorError, Author, Change, ChangeHash, ChangeId};
use error::InsertSignature;

use super::{Automerge, GcMode};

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
use incoming::{Incoming, PendingGroup, PendingGroups, PreparedAdmission};
use readiness::{FragmentReadiness, OutgoingSelection};
use requests::LocalDrafts;
pub use requests::{SigningRequest, SigningRequests};

#[cfg(test)]
#[allow(deprecated)]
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
        self.include_nodes(
            graph,
            hashes.into_iter().map(|hash| {
                graph
                    .node_by_hash(&hash)
                    .expect("published change belongs to the applied graph")
            }),
        );
    }

    pub(super) fn include_nodes<H: HashRetention>(
        &mut self,
        graph: &ChangeGraph<H>,
        nodes: impl IntoIterator<Item = NodeIdx>,
    ) {
        for node in nodes {
            let (actor, seq) = graph.actor_seq(node);
            self.clock.include(actor, Some(seq));
        }
    }

    pub(super) fn contains_node<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        node: NodeIdx,
    ) -> bool {
        let (actor, seq) = graph.actor_seq(node);
        self.is_published_actor_seq(actor, seq)
    }
}

/// Long-lived attested data owned by the document.
#[derive(Clone, Debug)]
pub(crate) struct AttestedState {
    author: ed25519::VerifyingAuthor<'static>,
    published: PublishedClock,
    signatures: SignatureStore<NodeIdx>,
    fragment_readiness: FragmentReadiness,
    pending: PendingGroups,
    local_drafts: LocalDrafts,
}

impl AttestedState {
    pub(crate) fn new(actors: &ActorTable, author: ed25519::VerifyingAuthor<'static>) -> Self {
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

    /// The identity a fork takes, given `author` (none is an error).
    pub(crate) fn prepare_fork_author(
        &self,
        author: Option<Author<'static>>,
        has_pending_edits: bool,
    ) -> Result<DocumentAuthor<'static>, AutomergeError> {
        let author = author.ok_or(AttestationAuthorError(
            AttestationAuthorErrorInner::MissingAuthor,
        ))?;
        let changed = &author != self.author.author();
        let prepared = if changed {
            ed25519::VerifyingAuthor::new(author).map_err(|error| {
                AttestationAuthorError(AttestationAuthorErrorInner::InvalidKey(error))
            })?
        } else {
            self.author.clone()
        };
        if changed && (has_pending_edits || !self.local_drafts.is_empty()) {
            return Err(AttestationError::UnpublishedLocalChanges.into());
        }
        Ok(DocumentAuthor::Verifier(prepared))
    }

    pub(crate) fn replace_author(&mut self, author: ed25519::VerifyingAuthor<'static>) {
        self.author = author;
    }

    pub(crate) fn pending_group_count(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn queued_changes(&self) -> impl Iterator<Item = &Change> {
        self.pending.queued_changes()
    }

    pub(crate) fn insert_actor(&mut self, actor: &ActorShift) {
        self.published.insert_actor(actor);
    }

    pub(crate) fn remove_actor(&mut self, actor: &ActorRemoval) {
        self.published.remove_actor(actor);
    }

    pub(crate) fn has_local_drafts(&self) -> bool {
        !self.local_drafts.is_empty()
    }

    pub(crate) fn record_local_change(&mut self, node: NodeIdx, hash: ChangeHash) {
        self.local_drafts.insert(node, hash);
    }

    pub(crate) fn changes_added<H: HashRetention>(
        &mut self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        hashes: impl IntoIterator<Item = ChangeHash>,
    ) {
        let mut ready = false;
        for hash in hashes {
            if hash.fragment_level() == 0 {
                continue;
            }
            let head = graph
                .node_by_hash(&hash)
                .expect("leveled hashes are always kept");
            self.fragment_readiness.register(graph, head, |node| {
                has_signature(graph, authors, &self.signatures, node)
            });
            ready |= self.fragment_readiness.is_ready(&head);
        }
        if ready {
            self.reclaim_covered(graph);
        }
    }

    pub(crate) fn fragment_heads<H: HashRetention, R: RangeBounds<usize>>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        levels: R,
    ) -> Vec<NodeFragment> {
        let heads = graph
            .heads()
            .map(|h| graph.node_by_hash(&h).expect("heads are always kept"));
        OutgoingSelection::new(graph, &self.fragment_readiness)
            .collect_from(
                heads,
                |_| true,
                |node| has_signature(graph, authors, &self.signatures, node),
            )
            .into_iter()
            .filter(|fragment| levels.contains(&fragment.level))
            .collect()
    }

    pub(crate) fn is_fragment_proved<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        head: ChangeHash,
    ) -> bool {
        graph.node_by_hash(&head).is_some_and(|head| {
            graph
                .fragment_frontiers(head)
                .into_iter()
                .all(|node| has_signature(graph, authors, &self.signatures, node))
        })
    }

    /// The signatures proving `head`'s canonical fragment, each with the
    /// node and hash it covers, or `None` if one is missing.
    pub(crate) fn fragment_proof<H: HashRetention>(
        &self,
        graph: &ChangeGraph<H>,
        authors: &Authors,
        head: ChangeHash,
    ) -> Option<Vec<(NodeIdx, ChangeHash, Signature)>> {
        graph
            .fragment_frontiers(graph.node_by_hash(&head)?)
            .into_iter()
            .map(|node| signed_frontier(graph, authors, &self.signatures, node))
            .collect()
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
        let represented = self
            .fragment_readiness
            .prune_covered(graph, |node| published.contains_node(graph, node));
        let live_frontiers: HashSet<NodeIdx> = self
            .fragment_readiness
            .required_frontiers()
            .copied()
            .collect();

        self.signatures.retain(|node, hash| {
            if live_frontiers.contains(&node) || !published.contains_node(graph, node) {
                return true;
            }
            // Published hard heads are no longer candidates, so a published
            // cover already represents them; published loose fallbacks survive
            // until a published cover represents them.
            hash.fragment_level() == 0 && !represented.contains(&node)
        });
    }

    /// Remove local drafts that are now published, whether by local
    /// completion or by incoming admission.
    pub(super) fn remove_published_drafts<H: HashRetention>(&mut self, graph: &ChangeGraph<H>) {
        let published = &self.published;
        self.local_drafts
            .remove(|node| published.contains_node(graph, node));
    }
}

/// The applied change's hash and its signature under the change's author.
pub(super) fn signature_for<'a, H: HashRetention>(
    graph: &ChangeGraph<H>,
    authors: &Authors,
    signatures: &'a SignatureStore<NodeIdx>,
    node: NodeIdx,
) -> Option<(ChangeHash, &'a ed25519::Signature)> {
    let (hash, mut entries) = signatures.entries(&node)?;
    let (actor, _) = graph.actor_seq(node);
    let author = authors.get_author_for_actor(actor)?;
    entries.find_map(|(signed_author, signature)| {
        (*signed_author == author).then_some((hash, signature))
    })
}

fn signed_frontier<H: HashRetention>(
    graph: &ChangeGraph<H>,
    authors: &Authors,
    signatures: &SignatureStore<NodeIdx>,
    node: NodeIdx,
) -> Option<(NodeIdx, ChangeHash, Signature)> {
    signature_for(graph, authors, signatures, node)
        .map(|(hash, signature)| (node, hash, Signature::ed25519(*signature)))
}

pub(super) fn has_signature<H: HashRetention>(
    graph: &ChangeGraph<H>,
    authors: &Authors,
    signatures: &SignatureStore<NodeIdx>,
    node: NodeIdx,
) -> bool {
    signature_for(graph, authors, signatures, node).is_some()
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
        SigningRequests::for_hashes(
            self.state
                .local_drafts
                .iter()
                .filter(|(node, _)| {
                    !has_signature(self.graph, self.authors, &self.state.signatures, *node)
                        && self
                            .authors
                            .get_author_for_actor(self.graph.actor_seq(*node).0)
                            .is_some_and(|author| {
                                author.as_bytes() == self.state.author.author().as_bytes()
                            })
                })
                .map(|(_, hash)| hash),
        )
    }

    #[cfg(test)]
    pub(crate) fn is_published(&self, hash: &ChangeHash) -> bool {
        self.graph
            .node_by_hash(hash)
            .is_some_and(|node| self.state.published.contains_node(self.graph, node))
    }

    /// Returns whether it published anything.
    fn publish_proved_local(&mut self) -> bool {
        let fragments = self.local_candidate_fragments();
        let selection = select_fragments(&PublishedNodes(self), &fragments);
        let members: Vec<NodeIdx> = selection
            .selected()
            .flat_map(|fragment| fragment.members.iter().copied())
            .collect();
        let advanced = !members.is_empty();
        self.state.published.include_nodes(self.graph, members);
        advanced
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
    fn local_candidate_fragments(&self) -> Vec<NodeFragment> {
        let has_signature =
            |node| has_signature(self.graph, self.authors, &self.state.signatures, node);
        let mut candidates = Vec::new();
        for &head in self.state.signatures.keys() {
            if self.state.published.contains_node(self.graph, head) || !has_signature(head) {
                continue;
            }
            if self
                .graph
                .fragment_frontiers(head)
                .into_iter()
                .all(has_signature)
            {
                candidates.push(self.graph.node_fragment(head));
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
        let node = self
            .state
            .local_drafts
            .node(hash)
            .or_else(|| self.graph.node_by_hash(hash))
            .ok_or(InsertSignature::UnknownChange { change: *hash })?;
        let (actor, _) = self.graph.actor_seq(node);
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
        let had_evidence = has_signature(self.graph, self.authors, &self.state.signatures, node);
        let inserted = self
            .state
            .signatures
            .insert_ed25519_at(node, witness)
            .map_err(|e| InsertSignature::Store {
                change: *hash,
                source: e,
            })?;
        if !had_evidence && has_signature(self.graph, self.authors, &self.state.signatures, node) {
            self.state.fragment_readiness.signature_added(node);
        }
        Ok(inserted)
    }

    /// Publish proved local history, retire published tracking entries and
    /// reclaim evidence made redundant by published covers. Returns whether
    /// it published anything.
    pub(super) fn publish_local(&mut self) -> bool {
        let advanced = self.publish_proved_local();
        self.state.reclaim_covered(self.graph);
        self.state.remove_published_drafts(self.graph);
        advanced
    }
}

struct PublishedNodes<'a, 'b, H: HashRetention>(&'a AttestedDocument<'b, H>);

impl<H: HashRetention> PublishedHistory<NodeIdx> for PublishedNodes<'_, '_, H> {
    fn contains(&self, node: &NodeIdx) -> bool {
        self.0.state.published.contains_node(self.0.graph, *node)
    }
}

impl<H: crate::hash_retention::Supports<S>, S: Signing> Automerge<H, S> {
    /// Validate proof-bearing input before applying any newly selected contents.
    pub(crate) fn admit_loaded_groups(
        &mut self,
        groups: Vec<LoadedGroup>,
    ) -> Result<(), AutomergeError> {
        if groups.is_empty() {
            return Ok(());
        }
        self.admit_attested_groups(groups)?;
        Ok(())
    }

    fn retry_pending_groups(&mut self) -> Result<(), AutomergeError> {
        if !self.attestation.has_pending_groups() {
            return Ok(());
        }
        match self.admit_attested_groups(Vec::new())? {
            Some(rivalry) => Err(rivalry),
            None => Ok(()),
        }
    }

    /// Returns why groups that could be admitted were left queued, if any
    /// were.
    fn admit_attested_groups(
        &mut self,
        groups: Vec<LoadedGroup>,
    ) -> Result<Option<AutomergeError>, AutomergeError> {
        // admission names applied changes by hash until it completes
        let gc_mode = self.gc_mode();
        self.change_graph.set_gc_mode(GcMode::Manual);
        self.rebuild_overlapped_hashes(&groups);
        let result = self.admit_attested_groups_inner(groups);
        self.with_attestation(|signing| signing.state.pending.end_delivery());
        self.form_published_fragments();
        self.set_gc_mode(gc_mode);
        result
    }

    /// Forms the held fragments of the drafts publication has reached.
    fn form_published_fragments(&mut self) {
        let Some(state) = self.attestation.attested() else {
            return;
        };
        if self
            .change_graph
            .form_held_fragments(&state.published.clock)
        {
            self.change_graph.gc_after_batch();
        }
    }

    /// Rebuilds, from this document's own ops, the freed hashes of the held
    /// changes `groups` and the pending groups overlap, of their
    /// dependencies, and of the changes their bundles depend on. Admission
    /// then compares them with the hashes the groups carry, as it does for
    /// hashes never freed.
    fn rebuild_overlapped_hashes(&mut self, groups: &[LoadedGroup]) {
        if self.change_graph.has_every_hash() {
            return;
        }
        let mut nodes = Vec::new();
        let incoming = groups
            .iter()
            .flat_map(LoadedGroup::changes)
            .chain(self.attestation.queued_changes());
        for change in incoming {
            if self.change_graph.contains_hash(&change.hash()) {
                continue;
            }
            if let Some(node) = self.node_for_change_id(&change.id()) {
                nodes.push(node);
                nodes.extend_from_slice(self.change_graph.parent_slice(node));
            }
        }
        let external = groups.iter().flat_map(|group| group.external.iter()).chain(
            self.attestation
                .attested()
                .into_iter()
                .flat_map(|attested| attested.pending.queued_external()),
        );
        for (hash, id) in external {
            if !self.change_graph.contains_hash(hash) {
                nodes.extend(self.node_for_change_id(id));
            }
        }
        nodes.sort_unstable();
        nodes.dedup();
        if self.rebuild_hashes(nodes) {
            self.change_graph.gc_after_batch();
        }
    }

    fn admit_attested_groups_inner(
        &mut self,
        groups: Vec<LoadedGroup>,
    ) -> Result<Option<AutomergeError>, AutomergeError> {
        let prepared = self.prepare_attested_groups(groups)?;
        let Err(error) = self.apply_prepared(&prepared) else {
            let rivalry = prepared.rivalry();
            self.complete_prepared(prepared);
            return Ok(rivalry);
        };
        let (queued, incoming) = prepared.into_queued_and_incoming();
        if queued.is_empty() {
            return Err(error);
        }
        // what waited must not fail the call that enabled it
        if let Err(error) = self.admit_queued(incoming) {
            self.replace_queued(queued);
            return Err(error);
        }
        let mut waiting = self.replace_queued(Vec::new());
        waiting.extend(queued);
        Ok(self.admit_apart(waiting))
    }

    fn prepare_attested_groups(
        &mut self,
        groups: Vec<LoadedGroup>,
    ) -> Result<PreparedAdmission, AutomergeError> {
        self.try_with_attestation(|signing| signing.admit_with_pending(groups))
            .expect("signed admission requires an attested document")
    }

    /// Admits each of `groups` that applies, dropping those that cannot
    /// without taking others with them, and queues the rest.
    fn admit_apart(&mut self, groups: Vec<PendingGroup>) -> Option<AutomergeError> {
        self.replace_queued(groups);
        let prepared = self.prepare_attested_groups(Vec::new()).ok()?;
        let (enabled, mut waiting) = prepared.into_enabled_and_waiting();
        // Halved rather than tried one by one, because a peer chooses how
        // many wait.
        let mut parts = vec![enabled];
        while let Some(part) = parts.pop() {
            let applied = self.admit_queued(part).is_ok();
            let mut left = self.replace_queued(Vec::new());
            if applied {
                waiting.append(&mut left);
            } else if left.len() > 1 {
                let second = left.split_off(left.len() / 2);
                parts.extend([second, left]);
            }
        }
        self.replace_queued(waiting);
        let prepared = self.prepare_attested_groups(Vec::new()).ok()?;
        let rivalry = prepared.rivalry();
        if self.apply_prepared(&prepared).is_ok() {
            self.complete_prepared(prepared);
        }
        rivalry
    }

    /// Admits what it can of `groups`, leaving the rest as the only queued
    /// groups. If that fails, all of them are left queued.
    fn admit_queued(&mut self, groups: Vec<PendingGroup>) -> Result<(), AutomergeError> {
        self.replace_queued(groups);
        let prepared = self.prepare_attested_groups(Vec::new())?;
        self.apply_prepared(&prepared)?;
        self.complete_prepared(prepared);
        Ok(())
    }

    fn replace_queued(&mut self, groups: Vec<PendingGroup>) -> Vec<PendingGroup> {
        self.with_attestation(|signing| {
            std::mem::replace(&mut signing.state.pending.groups, groups)
        })
    }

    fn apply_prepared(&mut self, prepared: &PreparedAdmission) -> Result<(), AutomergeError> {
        let changes: Vec<Change> = prepared.changes().into_iter().cloned().collect();
        if !changes.is_empty() {
            let hashes: Vec<ChangeHash> = changes.iter().map(Change::hash).collect();
            self.apply_changes_batch_with(changes, false)?;
            self.attestation
                .changes_added(&self.change_graph, &self.authors, hashes);
        }
        Ok(())
    }

    fn complete_prepared(&mut self, prepared: PreparedAdmission) {
        // Graph/actor mutation ended; use a fresh aligned view for publication.
        self.try_with_attestation(|mut signing| prepared.complete(&mut signing))
            .expect("application preserves attestation");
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
    /// it, repeating only while that lets more local history publish.
    ///
    /// Settling pending groups alone is no reason to repeat: a peer chooses
    /// how many there are, and could have each retry settle just one.
    ///
    /// Local publication is attempted first and always retained. Incoming
    /// retry failures surface as [`PublicationError`] with everything done so
    /// far kept.
    pub(crate) fn complete_publication(&mut self) -> Result<(), PublicationError> {
        if !self.is_attested() {
            return Ok(());
        }
        self.publish_local_drafts();
        loop {
            let before = self.attestation.pending_group_count();
            let retried = self.retry_pending_groups();
            let settled = self.attestation.pending_group_count() != before;
            if !(settled && self.publish_local_drafts()) {
                return retried.map_err(PublicationError::Admission);
            }
        }
    }

    fn publish_local_drafts(&mut self) -> bool {
        let advanced = self.with_attestation(|mut signing| signing.publish_local());
        self.form_published_fragments();
        advanced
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
        self.attestation.is_attested()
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
        let state = self.attestation.attested_mut().ok_or(error::NotAttested)?;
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
    /// The published cover's fragments with a member outside the past of
    /// `known`, newest first.
    pub(crate) fn published_fragments(&self, known: Vec<NodeIdx>) -> Vec<NodeFragment> {
        let Some(signing) = self.attestation.attested() else {
            return Vec::new();
        };
        let graph = &self.change_graph;
        let known = graph.calculate_clock(known);
        persistence::published_cover(graph, &self.authors, signing)
            .into_iter()
            .filter(|fragment| {
                fragment.members.iter().any(|node| {
                    let (actor, seq) = graph.actor_seq(*node);
                    known
                        .get_for_actor(&actor)
                        .is_none_or(|bound| bound.get() < seq)
                })
            })
            .collect()
    }

    /// Published history as main saves it: a snapshot of the published
    /// projection, then one signatures chunk proving a published cover.
    pub(crate) fn save_published_snapshot(&self, compress: CompressConfig) -> Vec<u8> {
        let signing = self
            .attestation
            .attested()
            .expect("published save requires an attested document");
        let graph = &self.change_graph;
        let entries = HashEntries::canonicalize(
            self.published_proof(signing)
                .into_iter()
                .map(|(_, hash, signature)| (hash, signature)),
        )
        .expect("one signature per distinct frontier is within wire limits");
        let published = &signing.published.clock;
        let published_len: usize = published
            .iter()
            .map(|(_, seq)| seq.map_or(0, |s| s.get() as usize))
            .sum();
        let mut bytes = if published_len == graph.len() {
            Document::new(&self.ops, graph, compress).into_bytes()
        } else {
            // unpublished drafts sit above the published clock
            let mut projection = Automerge::<Retained, Unsigned>::empty(self.text_encoding());
            let bundle = self
                .bundle_nodes(graph.nodes_covered_by(published))
                .expect("published history is applied");
            if let Some(bundle) = bundle {
                projection
                    .apply_bundle(bundle)
                    .expect("published history is dependency closed");
            }
            Document::new(&projection.ops, &projection.change_graph, compress).into_bytes()
        };
        bytes.extend_from_slice(SignaturesChunk::encode(entries).bytes());
        bytes
    }

    /// Published history as one whole-document bundle carrying its
    /// signatures: what a non-audit attested document saves. Empty when
    /// nothing is published.
    pub(crate) fn save_published_bundle(&self, options: &crate::automerge::SaveOptions) -> Vec<u8> {
        let signing = self
            .attestation
            .attested()
            .expect("published save requires an attested document");
        let graph = &self.change_graph;
        let nodes = graph.nodes_covered_by(&signing.published.clock);
        if nodes.is_empty() {
            return Vec::new();
        }
        let members = graph.bundle_members(&nodes);
        let storage = crate::storage::Bundle::storage_for_nodes(&self.ops, graph, &members)
            .expect("published history is applied");
        let heads: Vec<ChangeHash> = graph
            .heads_of(&nodes)
            .into_iter()
            .map(|node| {
                graph
                    .hash_for_node(node)
                    .or_else(|| signing.signatures.entries(&node).map(|(hash, _)| hash))
                    .expect("a published head is retained or signed")
            })
            .collect();
        let mut bundle = self
            .assemble_bundle(
                graph,
                &heads,
                &members,
                storage,
                crate::automerge::NameHashes::All,
            )
            .expect("published history is dependency closed");
        bundle
            .sign(
                self.published_proof(signing)
                    .into_iter()
                    .map(|(node, hash, sig)| (graph.change_id(node, &self.ops.actors), hash, sig)),
            )
            .expect("a published bundle carries its cover's frontiers");
        options.encode(&bundle)
    }

    fn published_proof(&self, signing: &AttestedState) -> Vec<(NodeIdx, ChangeHash, Signature)> {
        let graph = &self.change_graph;
        // cover fragments can share a frontier
        let mut nodes: Vec<NodeIdx> = persistence::published_cover(graph, &self.authors, signing)
            .iter()
            .flat_map(|fragment| graph.fragment_frontiers(fragment.head))
            .collect();
        nodes.sort_unstable();
        nodes.dedup();
        nodes
            .into_iter()
            .map(|node| {
                signed_frontier(graph, &self.authors, &signing.signatures, node)
                    .expect("cover fragment has complete resident proof")
            })
            .collect()
    }

    /// The attested document a verified snapshot reconstructs, every change
    /// published under its proof: the state admitting the snapshot's groups
    /// into an empty document builds, without applying them again.
    pub(crate) fn adopt_verified_snapshot(
        mut scratch: Automerge<crate::hash_retention::Full, crate::signing::Runtime>,
        proofs: &[SignatureStore],
        verifier: ed25519::VerifyingAuthor<'static>,
    ) -> Self {
        scratch.author = Some(verifier.author().clone().into_owned());
        scratch.attestation = crate::signing::Runtime::Attested(Box::new(AttestedState::new(
            &scratch.ops.actors,
            verifier,
        )));
        scratch.publish_whole_history(proofs);
        H::from_full(scratch)
    }

    /// A whole-document bundle applied without hashing its members, every
    /// attached Ed25519 entry taken as valid for the author bound to its
    /// change: a load that trusts local bytes.
    #[cfg(test)]
    pub(crate) fn load_trusted_bundle(
        bundle: crate::storage::Bundle,
        signatures: &HashEntries,
        verifier: ed25519::VerifyingAuthor<'static>,
    ) -> Result<Self, AutomergeError> {
        let mut doc = Self::with_config(crate::Config {
            text_encoding: crate::TextEncoding::platform_default(),
            author: crate::config::DocumentAuthor::Verifier(verifier),
        });
        let gc_mode = doc.gc_mode();
        doc.change_graph.set_gc_mode(GcMode::Manual);
        doc.apply_bundle_columns(bundle, None)?;
        let mut store = SignatureStore::default();
        for hash in signatures.hashes() {
            let Some(node) = doc.change_graph.node_by_hash(hash) else {
                continue;
            };
            let (actor, _) = doc.change_graph.actor_seq(node);
            let (Some(author), Some(signature)) = (
                doc.authors.get_author_for_actor(actor),
                signatures.for_hash(hash).find_map(|s| s.as_ed25519()),
            ) else {
                continue;
            };
            store
                .insert_ed25519(ed25519::VerifiedSignature::assume_verified(
                    author.into_owned(),
                    *hash,
                    signature,
                ))
                .expect("one author per actor");
        }
        doc.publish_whole_history(&[store]);
        doc.set_gc_mode(gc_mode);
        Ok(doc)
    }

    /// Every applied change becomes published under `proofs`, whose frontier
    /// hashes the graph must still hold.
    fn publish_whole_history(&mut self, proofs: &[SignatureStore]) {
        let graph = &self.change_graph;
        let state = self
            .attestation
            .attested_mut()
            .expect("publication requires an attested document");
        for proof in proofs {
            state
                .signatures
                .merge_verified_with(proof, |hash| {
                    graph
                        .node_by_hash(hash)
                        .expect("a proved frontier is in the history")
                })
                .expect("verification bound each actor to one author");
        }
        state.published.clock = graph.current_seq_clock();
        let leveled: Vec<ChangeHash> = graph
            .applied_hash_set()
            .into_iter()
            .filter(|hash| hash.fragment_level() > 0)
            .collect();
        state.changes_added(graph, &self.authors, leveled);
        state.reclaim_covered(graph);
    }

    /// Apply `drafts` as this document's own unpublished commits.
    ///
    /// # Errors
    ///
    /// [`AttestationError::UnauthenticatedChanges`] unless every change is by
    /// this document's author; [`AutomergeError::MissingDeps`] if one depends
    /// on history the document lacks.
    pub(crate) fn restore_drafts(&mut self, drafts: Vec<Change>) -> Result<(), AutomergeError> {
        let signing = self
            .attestation
            .attested()
            .expect("drafts belong to an attested document");
        let local = signing.author.author().as_bytes();
        let is_local = |author: Option<Author<'_>>| author.is_some_and(|a| a.as_bytes() == local);
        let mut local_actors: HashSet<&ActorId> = HashSet::new();
        for change in &drafts {
            let actor = change.actor_id();
            let ours = if change.seq() == 1 {
                is_local(crate::change::decode_author_footer(change.extra_bytes()))
            } else {
                local_actors.contains(actor)
                    || is_local(
                        self.ops
                            .lookup_actor(actor)
                            .and_then(|idx| self.authors.get_author_for_actor(idx)),
                    )
            };
            if !ours {
                return Err(AttestationError::UnauthenticatedChanges.into());
            }
            local_actors.insert(actor);
        }
        let draft_hashes: HashSet<ChangeHash> = drafts.iter().map(Change::hash).collect();
        let missing = drafts
            .iter()
            .flat_map(|c| c.deps())
            .any(|dep| !draft_hashes.contains(dep) && !self.change_graph.contains_hash(dep));
        if missing {
            return Err(AutomergeError::MissingDeps);
        }
        let hashes: Vec<ChangeHash> = drafts.iter().map(Change::hash).collect();
        let gc_mode = self.gc_mode();
        self.change_graph.set_gc_mode(GcMode::Manual);
        self.change_graph.hold_fragments(true);
        let applied = self.apply_changes_batch_with(drafts, false);
        self.change_graph.hold_fragments(false);
        if applied.is_ok() {
            for hash in &hashes {
                let node = self
                    .change_graph
                    .node_by_hash(hash)
                    .expect("drafts were just applied");
                self.attestation.record_local_change(node, *hash);
            }
            self.attestation
                .changes_added(&self.change_graph, &self.authors, hashes);
        }
        self.set_gc_mode(gc_mode);
        applied
    }

    /// The heads of the published history: the document's heads unless
    /// it is attested, when unpublished local drafts and incoming groups
    /// still pending are left out.
    pub fn published_heads(&self) -> Vec<ChangeId> {
        let graph = &self.change_graph;
        let nodes = match self.attestation.attested() {
            Some(signing) => graph.head_nodes_at_clock(&signing.published.clock),
            None => return self.get_heads(),
        };
        nodes
            .into_iter()
            .map(|n| graph.change_id(n, &self.ops.actors))
            .collect()
    }

    pub(crate) fn published_head_hashes(&self) -> Vec<ChangeHash> {
        let Some(signing) = self.attestation.attested() else {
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

impl Automerge<Retained, crate::signing::Signed> {
    /// Published history as one whole-document bundle carrying its
    /// signatures; empty when nothing is published. Unpublished drafts and
    /// queued incoming groups are left out.
    ///
    /// Encodes the whole published history.
    pub fn bundle(&self) -> Vec<u8> {
        self.save()
    }

    /// [`Self::bundle`] followed by this document's unpublished drafts, as
    /// unsigned changes in commit order. A trusted load by the same author
    /// restores them as drafts, which [`Self::signing_requests`] then asks
    /// to have signed again; any other loader refuses them.
    pub fn bundle_with_drafts(&self) -> Vec<u8> {
        let mut bytes = self.bundle();
        if let Some(signing) = self.attestation.attested() {
            let drafts = signing.local_drafts.iter().map(|(_, hash)| hash);
            for change in self
                .get_changes_by_hashes(drafts)
                .expect("drafts are applied")
            {
                bytes.extend_from_slice(change.raw_bytes());
            }
        }
        bytes
    }

    /// The incoming groups still waiting for causal context, each as it
    /// arrived with its signatures. Loading them with
    /// [`Self::load_incremental`] queues them again.
    pub fn bundle_queue(&self) -> Vec<u8> {
        self.attestation
            .attested()
            .map(|signing| signing.pending.encode())
            .unwrap_or_default()
    }
}
