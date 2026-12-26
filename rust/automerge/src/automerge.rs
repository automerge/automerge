use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::fmt::Debug;
use std::num::NonZeroU64;
use std::ops::RangeBounds;

use itertools::Itertools;

use crate::author::{Author, Authors};
use crate::config::{Config, DocumentAuthor, ForkOptions};
pub(crate) use crate::op_set2::change::ChangeCollector;
pub(crate) use crate::op_set2::types::ScalarValue;
pub(crate) use crate::op_set2::{
    ChangeMetadata, KeyRef, OpQuery, OpQueryTerm, OpSet, OpType, Parents,
};
pub(crate) use crate::read::ReadDoc;
use crate::view_point::ViewPoint;

use crate::actor::{ActorRemoval, ActorShift, ActorTable, HasActorIndices};
use crate::change_graph::ChangeGraph;
use crate::clock::{Clock, SeqClock};
use crate::cursor::{CursorPosition, MoveCursor, OpCursor};
use crate::exid::ExId;
use crate::hydrate;
use crate::iter::{DiffIter, DocIter, Keys, ListRange, MapRange, Spans, Values};
use crate::marks::{Mark, MarkAccumulator, MarkSet};
use crate::patches::{Patch, PatchLog};
use crate::staging::StagedChanges;
use crate::storage::document::ReconstructError;
use crate::storage::{
    self, change, load, parse, Bundle, CompressConfig, Document, VerificationMode,
};
use crate::transaction::{
    self, CommitOptions, Failure, OwnedTransaction, Success, Transactable, Transaction,
    TransactionArgs,
};
use crate::types::{ActorId, ChangeHash, ObjId, ObjMeta, OpId, SequenceType, TextEncoding, Value};
use crate::write_frontier::WriteFrontier;
use crate::{AutomergeError, Change, Cursor, Fragment, ObjType, Prop};
use actor::ActorMaintenance;
use attestation::AttestationState;
use author::AuthorRegistration;
use history::History;
use std::borrow::Cow;
use view::{ClockRange, Mask, ReadAt, VisibleClock};

mod actor;
mod apply;
pub mod attestation;
mod author;
pub(crate) mod current_state;
mod dirty_diff;
#[cfg(test)]
mod dirty_diff_tests;
mod history;
pub(crate) mod view;
mod visibility;

// FIXME
//#[cfg(test)]
//mod tests;

#[cfg(test)]
mod rollback_tests;

#[cfg(test)]
mod resolve_mask_tests;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Actor {
    Unused(ActorId),
    Cached(usize),
}

impl Actor {
    /// React to `removed` having been removed from the actor table. If it
    /// was this actor, fall back to holding the id directly.
    fn remove_actor(&mut self, removal: &ActorRemoval, removed: ActorId) {
        if let Actor::Cached(idx) = self {
            match idx.removed(removal) {
                Some(new_idx) => *idx = new_idx,
                None => *self = Actor::Unused(removed),
            }
        }
    }

    fn shift(&mut self, shift: &ActorShift) {
        if let Actor::Cached(idx) = self {
            *idx = idx.shifted(shift);
        }
    }
}

/// Outcome of [`Automerge::update_history`].
///
/// Every mutation path must consume this: when a change resolves a pending
/// write-frontier boundary, the new visibility has to be published through
/// [`Automerge::republish_mask`] once the op set is consistent again.
#[must_use = "a resolved pending boundary must be republished"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HistoryUpdate {
    /// The change did not resolve a pending write-frontier boundary.
    Unchanged,
    /// The change was a pending write-frontier boundary: the caller must publish
    /// the visibility change once the op set is consistent again.
    BoundaryResolved,
}

/// What to do when loading a document partially succeeds
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnPartialLoad {
    /// Ignore the error and return the loaded changes
    Ignore,
    /// Fail the entire load
    Error,
}

/// Whether to convert [`ScalarValue::Str`]s in the loaded document to [`ObjType::Text`]
#[derive(Debug)]
pub enum StringMigration {
    /// Don't convert anything
    NoMigration,
    /// Convert all strings to text
    ConvertToText,
}

#[derive(Debug)]
pub struct LoadOptions<'a> {
    on_partial_load: OnPartialLoad,
    verification_mode: VerificationMode,
    string_migration: StringMigration,
    patch_log: Option<&'a mut PatchLog>,
    text_encoding: TextEncoding,
    author: DocumentAuthor<'static>,
    write_frontier: HashMap<Author<'static>, Vec<ChangeHash>>,
}

impl<'a> LoadOptions<'a> {
    pub fn new() -> LoadOptions<'static> {
        LoadOptions::default()
    }

    /// What to do when loading a document partially succeeds
    ///
    /// The default is [`OnPartialLoad::Error`]
    pub fn on_partial_load(self, on_partial_load: OnPartialLoad) -> Self {
        Self {
            on_partial_load,
            ..self
        }
    }

    /// Whether to verify the head hashes after loading
    ///
    /// The default is [`VerificationMode::Check`]
    pub fn verification_mode(self, verification_mode: VerificationMode) -> Self {
        Self {
            verification_mode,
            ..self
        }
    }

    /// A [`PatchLog`] to log the changes required to materialize the current state of the
    ///
    /// The default is to not log patches
    pub fn patch_log(self, patch_log: &'a mut PatchLog) -> Self {
        Self {
            patch_log: Some(patch_log),
            ..self
        }
    }

    /// Whether to convert [`ScalarValue::Str`]s in the loaded document to [`ObjType::Text`]
    ///
    /// Until version 2.1.0 of the javascript library strings (as in, the native string of the JS
    /// runtime) were represented in the document as [`ScalarValue::Str`] and there was a special
    /// JS class called `Text` which users were expected to use for [`ObjType::Text`]. In `2.1.0`
    /// we changed this so that native strings were represented as [`ObjType::Text`] and
    /// [`ScalarValue::Str`] was represented as a special `RawString` class. This means
    /// that upgrading the application code to use the new API would require either
    ///
    /// a) Maintaining two code paths in the application to deal with both `string` and `RawString`
    ///    types
    /// b) Writing a migration script to convert all `RawString` types to `string`
    ///
    /// The latter is logic which is the same for all applications so we implement it in the
    /// library for convenience. The way this works is that after loading the document we iterate
    /// through all visible [`ScalarValue::Str`] values and emit a change which creates a new
    /// [`ObjType::Text`] at the same path with the same content.
    ///
    /// Under [`LoadOptions::attested`] the migration change is ordinary new
    /// local work authored by the configured [`LoadOptions::author`]: it is
    /// an unpublished draft with a signing request, is omitted from saves
    /// until signed, and the loaded history remains published.
    #[deprecated(
        since = "0.13.0",
        note = "migrate legacy scalar strings explicitly in application code"
    )]
    pub fn migrate_strings(self, migration: StringMigration) -> Self {
        Self {
            string_migration: migration,
            ..self
        }
    }

    pub fn text_encoding(self, text_encoding: TextEncoding) -> Self {
        Self {
            text_encoding,
            ..self
        }
    }

    /// Load as an unattested document with this local author.
    ///
    /// This replaces a previous attestation choice without changing historical
    /// authors.
    pub fn author(self, author: Author<'static>) -> Self {
        Self {
            author: DocumentAuthor::Set(author),
            ..self
        }
    }

    /// The write-frontier to apply to the loaded document.
    ///
    /// See [`Automerge::set_write_frontier`].
    pub fn write_frontier(self, write_frontier: HashMap<Author<'static>, Vec<ChangeHash>>) -> Self {
        Self {
            write_frontier,
            ..self
        }
    }

    /// Load the stream as an attested document, admitting only canonical
    /// fragments and loose changes with valid attached proofs.
    ///
    /// Document snapshots are admitted only with their attached signatures
    /// chunk (as written by an attested [`Automerge::save`]); the
    /// snapshot's history is reconstructed and its canonical groups verified
    /// before anything is adopted. Bare snapshots are rejected.
    ///
    /// Conversely, loading without this option rejects any stream containing
    /// a signed group (`load::Error::SignedContent`) under either
    /// [`OnPartialLoad`] policy; signatures are never silently stripped.
    ///
    /// # Errors
    ///
    /// Returns [`crate::AttestationAuthorError`] if `author` is not a usable Ed25519 key.
    pub fn attested(self, author: Author<'static>) -> Result<Self, crate::AttestationAuthorError> {
        Ok(Self {
            author: DocumentAuthor::attested(author)?,
            ..self
        })
    }
}

impl std::default::Default for LoadOptions<'static> {
    fn default() -> Self {
        Self {
            on_partial_load: OnPartialLoad::Error,
            verification_mode: VerificationMode::Check,
            patch_log: None,
            string_migration: StringMigration::NoMigration,
            text_encoding: TextEncoding::platform_default(),
            author: DocumentAuthor::Unset,
            write_frontier: HashMap::new(),
        }
    }
}

/// An automerge document which does not manage transactions for you.
///
/// ## Creating, loading, merging and forking documents
///
/// A new document can be created with [`Self::new()`], which will create a document with a random
/// [`ActorId`]. Existing documents can be loaded with [`Self::load()`], or [`Self::load_with()`].
///
/// If you have two documents and you want to merge the changes from one into the other you can use
/// [`Self::merge()`] or [`Self::merge_and_log_patches()`].
///
/// If you have a document you want to split into two concurrent threads of execution you can use
/// [`Self::fork()`]. If you want to split a document from ealier in its history you can use
/// [`Self::fork_at()`].
///
/// ## Reading values
///
/// [`Self`] implements [`ReadDoc`], which provides methods for reading values from the document.
///
/// ## Modifying a document (Transactions)
///
/// [`Automerge`] provides an interface for viewing and modifying automerge documents which does
/// not manage transactions for you. To create changes you use either [`Automerge::transaction()`] or
/// [`Automerge::transact()`] (or the `_with` variants).
///
/// ## Sync
///
/// Use [`Self::sync`] to acquire an implementation of [`crate::sync::SyncDoc`]
///
/// ## Authors and Actors
///
/// It's often useful to be able to know who made some change. For this purpose Automerge has the
/// concept of an "author ID". An author ID is an opaque byte array which can be associated with a
/// change. This author ID will become part of the document history so you can later examine the
/// changes in a document and see which author made the change.
///
/// Author IDs are set on document construction. If you don't set an author then changes produced
/// by the document will have no author ([`Change::author`] will return `None`).
///
/// ## Masking and Revealing Author Changes
///
/// Use [`Automerge::mask_author`] to restrict an author's contribution to
/// the materialized view of a document. The supplied heads define that
/// author's write-frontier: their changes within the causal history of
/// those heads, including the heads themselves, remain eligible to
/// contribute to the view. Their other changes are hidden.
///
/// If some of the write-frontier's heads have not yet been received, only
/// the author's changes within the causal history of the known heads are
/// eligible to contribute. As missing heads arrive, more changes may become
/// eligible. If no heads are known, all of the author's changes are hidden.
/// This can happen when the write-frontier is received separately from the
/// changes it references.
///
/// Use [`Automerge::reveal_author`] to remove the author's write-frontier
/// restriction. Their changes are then subject to the document's usual
/// visibility rules.
///
/// Masking affects the materialized view, not the stored history:
/// hidden changes remain in the change graph.
///
/// ### Example
///
/// ```rust
/// # use automerge::{Author, Automerge, AutomergeError, ROOT, transaction::Transactable};
/// let author = Author::from(vec![1,2,3]);
/// let mut doc = Automerge::from_config(automerge::Config::default().author(Some(author.clone())));
/// doc.transact(|tx| {
///     tx.put(ROOT, "foo", "bar")?;
///     Ok::<_, AutomergeError>(())
/// }).unwrap();
/// let change = doc.get_last_local_change().unwrap();
/// assert_eq!(change.author().unwrap(), author);
/// ```
///
/// ### Relationship to Actor IDs
///
/// Every automerge commit has an "actor ID", which represents a sequential execution. Actor IDs
/// should be considered a low level implementation detail and as much as possible should be left
/// to automerge to manage.
///
/// Prior to the introduction of author IDs, actor IDs were often used in applications to determine
/// authorship. New code should migrate to using author IDs. If you do need to map from an actor ID
/// to an author ID you can use [`Automerge::get_author_for_actor`].
///
/// ### Immutable instance author
///
/// The local author is fixed when the instance is created: by
/// [`Config::author`] (unattested, any author or none),
/// [`Config::attested`] (attested, validated Ed25519 author) or
/// [`LoadOptions::author`]/[`LoadOptions::attested`]. There is no setter. To write under a different
/// author create a new instance with [`Automerge::fork_with_author`], which in
/// an attested document is only allowed once every local draft has been published.
#[derive(Debug, Clone)]
pub struct Automerge {
    /// Unapplied change contents held for possible application.
    pub(crate) staged: StagedChanges,
    /// Graph of changes
    pub(crate) change_graph: ChangeGraph,
    /// Whether the document is attested, and any attested state it retains.
    pub(crate) attestation: AttestationState,
    authors: Authors,
    /// Authors whose changes are hidden past a heads boundary.
    ///
    /// The visibility based on these policies is derived in one place as
    /// [`Automerge::visibility`].
    write_frontier: WriteFrontier,
    /// Visibility derived from the write-frontier, the change graph, and the
    /// author set. Written only by [`Automerge::republish_mask`], registration,
    /// and actor column shifts.
    visibility: visibility::FrontierVisibility,
    /// Current dependencies of this document (heads hashes).
    deps: HashSet<ChangeHash>,
    /// The set of operations that form this document.
    pub(crate) ops: OpSet,
    /// The current actor.
    actor: Actor,
}

/// Validated full-fork identity choices, consumed after pending edits commit.
pub(crate) struct PreparedFork {
    author: Option<DocumentAuthor<'static>>,
    actor: ActorId,
}

impl Automerge {
    /// Create a new document with a random actor id.
    pub fn new() -> Self {
        Self::from_config(Config::default())
    }

    /// Create a document using its construction-time configuration.
    ///
    /// Attested keys are prepared by [`Config::attested`]; consuming the
    /// configuration cannot fail or change its attestation intent.
    pub fn from_config(config: Config) -> Self {
        let ops = OpSet::new(config.text_encoding);
        let change_graph = ChangeGraph::new(&ops.actors);
        let authors = Authors::new(&ops.actors);
        let write_frontier = WriteFrontier::new();
        let visibility = visibility::FrontierVisibility::new(
            &write_frontier,
            &change_graph,
            &authors,
            &ops.actors,
        );
        let attestation = AttestationState::new(config.author, &ops.actors);
        Self {
            staged: StagedChanges::new(),
            change_graph,
            attestation,
            authors,
            write_frontier,
            visibility,
            ops,
            deps: Default::default(),
            actor: Actor::Unused(ActorId::random()),
        }
    }

    /// Return a copy of this document with its data anonymized using a fresh random seed.
    ///
    /// The result is a diagnostic transformation, not a mode conversion: it is
    /// always a new **unattested** document with rewritten change hashes and no
    /// authors, signatures, publication state or local drafts, regardless of
    /// whether `self` is attested. It therefore carries no signature or
    /// publication guarantee and cannot be merged or loaded into an
    /// attested document. `self` is left unchanged, including any
    /// unpublished drafts and pending incoming groups.
    ///
    // Anonymization replaces actor IDs, map keys, mark names, scalar values, change metadata, and
    // extra bytes. It retains the change graph, operation and object types, sequence positions,
    // scalar string and byte-value lengths, and the UTF-8/UTF-16 width of each character. The
    // intention is to make a document that has very similar performance characteristics to the
    // original. This makes it useful when you want to send a document which is causing performance
    // problems to someone to diagnose.
    //
    // That said, the data scrubbing here is best-effort. The anonymized document still reveals
    // a bunch of information about editing patterns. A determined adversary could probably still
    // learn a great deal from such a document. The intended use is really for sending documents
    // to mostly trusted parties who are helping with bug fixing (e.g. library maintainers).
    pub fn anonymize(&self) -> Result<Self, crate::AnonymizeError> {
        crate::anonymize::anonymize(self)
    }

    /// Like [`Self::anonymize`], but deterministic: anonymizing the same
    /// document with the same `seed` always produces the same result,
    /// including the same rewritten change hashes.
    pub fn anonymize_with_seed(&self, seed: [u8; 32]) -> Result<Self, crate::AnonymizeError> {
        crate::anonymize::anonymize_with_seed(self, seed)
    }

    /// Overwrite the keys of the root object with the values from `value`
    ///
    /// This is useful to initialize an empty document with a large initial
    /// value. Note that existing keys which are not in `value` are left as is
    pub fn init_from_hydrate(&mut self, value: &crate::hydrate::Map) -> Result<(), AutomergeError> {
        let mut tx = self.transaction();
        tx.batch_init_root_map(value)?;
        tx.commit();
        Ok(())
    }

    pub fn new_with_encoding(encoding: TextEncoding) -> Self {
        Self::from_config(Config::default().text_encoding(encoding))
    }

    // TODO(finto): document that there are various invariants on the
    // relationships between OpSet, ChangeGraph, and Authors.
    pub(crate) fn from_parts(
        ops: OpSet,
        change_graph: ChangeGraph,
        authors: Authors,
        write_frontier: HashMap<Author<'static>, Vec<ChangeHash>>,
    ) -> Self {
        let deps = change_graph.heads().collect();
        let write_frontier = WriteFrontier::from(write_frontier);
        let visibility = visibility::FrontierVisibility::new(
            &write_frontier,
            &change_graph,
            &authors,
            &ops.actors,
        );
        let mut doc = Automerge {
            staged: StagedChanges::new(),
            change_graph,
            attestation: AttestationState::default(),
            authors,
            write_frontier,
            visibility,
            ops,
            deps,
            actor: Actor::Unused(ActorId::random()),
        };
        doc.remove_unused_actors(false);
        if doc.mask_hides_existing_ops() {
            doc.ops
                .recompute_indexes(doc.visible_current().clock(), |_| false);
        }
        doc
    }

    /// Whether the mask hides any op the document currently holds.
    ///
    /// A mask bounds each masked actor at the counter of its last op before
    /// the write-frontier. When that is also the actor's last op overall, the
    /// bound restricts only ops that do not exist yet: indexes built without
    /// the mask are correct under it, while a fresh op by that actor is still
    /// hidden by [`Automerge::transaction_args`].
    fn mask_hides_existing_ops(&self) -> bool {
        self.visibility.mask().is_some_and(|mask| {
            mask.clock()
                .counters()
                .enumerate()
                .any(|(actor, bound)| u64::from(bound) < self.change_graph.max_op_for_actor(actor))
        })
    }

    pub(crate) fn ops_mut(&mut self) -> &mut OpSet {
        &mut self.ops
    }

    pub(crate) fn ops(&self) -> &OpSet {
        &self.ops
    }

    /// The actors known to this document, in canonical (sorted) order.
    pub(crate) fn actors(&self) -> &ActorTable {
        &self.ops.actors
    }

    pub(crate) fn changes(&self) -> &ChangeGraph {
        &self.change_graph
    }

    /// Whether this document has any operations
    pub fn is_empty(&self) -> bool {
        self.change_graph.is_empty() && self.staged.is_empty()
    }

    pub(crate) fn actor_id(&self) -> &ActorId {
        match &self.actor {
            Actor::Unused(id) => id,
            Actor::Cached(idx) => self.ops.get_actor(*idx),
        }
    }

    /// Choose an actor for this document, consuming it. See [`Self::set_actor`]
    /// for the consequences of manually selecting an actor before imports.
    ///
    /// # Errors
    ///
    /// Fails if the actor's established identity differs from the local author.
    #[deprecated(
        since = "0.13.0",
        note = "configure an Author and let Automerge manage actors"
    )]
    pub fn with_actor(mut self, actor: ActorId) -> Result<Self, AutomergeError> {
        self.select_actor(actor)?;
        Ok(self)
    }

    /// Choose an actor without changing its established author association.
    ///
    /// Prefer automatic actor management. If later imports bind a previously
    /// unused selected actor to a different identity, starting a local
    /// transaction panics rather than continuing that identity's chain, in
    /// either mode. Choose a fresh compatible actor before editing.
    ///
    /// # Errors
    ///
    /// Returns an error if named or anonymous actor history belongs to a
    /// different local identity. Rejection leaves the selected actor unchanged.
    #[deprecated(
        since = "0.13.0",
        note = "configure an Author and let Automerge manage actors"
    )]
    pub fn set_actor(&mut self, actor: ActorId) -> Result<&mut Self, AutomergeError> {
        self.select_actor(actor)
    }

    pub(crate) fn select_actor(&mut self, actor: ActorId) -> Result<&mut Self, AutomergeError> {
        match self.ops.lookup_actor(&actor) {
            Some(idx) => {
                self.check_actor_author(idx)?;
                self.actor = Actor::Cached(idx);
            }
            None => self.actor = Actor::Unused(actor),
        }
        Ok(self)
    }

    /// Check actor identity without assignment, before other side effects
    /// such as committing pending edits for a fork.
    pub fn check_actor_binding(&self, actor: &ActorId) -> Result<(), AutomergeError> {
        match self.ops.lookup_actor(actor) {
            Some(index) => self.check_actor_author(index),
            None => Ok(()),
        }
    }

    /// An established named or anonymous actor may only continue under the
    /// same identity. Unbound slots have no history to attribute yet.
    fn check_actor_author(&self, index: usize) -> Result<(), AutomergeError> {
        let bound = self.authors.get_author_for_actor(index);
        if self.authors.is_bound(index)
            && bound.as_ref().map(Author::as_bytes) != self.get_author().map(Author::as_bytes)
        {
            return Err(AutomergeError::ActorAuthorMismatch {
                actor: self.ops.actors[index].clone(),
            });
        }
        Ok(())
    }

    /// Set the write-frontier for this document.
    pub fn with_write_frontier(
        mut self,
        write_frontier: HashMap<Author<'static>, Vec<ChangeHash>>,
    ) -> Self {
        self.set_write_frontier(write_frontier);
        self
    }

    /// For each [`Author`] key in the map, mask all changes for that author
    /// after their corresponding heads value.
    ///
    /// This clears all previous write-frontier state and publishes the resulting
    /// visibility exactly once, even when `write_frontier` is empty.
    pub fn set_write_frontier(
        &mut self,
        write_frontier: HashMap<Author<'static>, Vec<ChangeHash>>,
    ) {
        self.set_write_frontier_log_patches(write_frontier, &mut PatchLog::inactive())
            .expect("a fresh patch log belongs to any document");
    }

    /// Like [`Automerge::set_write_frontier`], but records the visibility
    /// transition from the old policy to the new one in `log`.
    ///
    /// Returns [`PatchLogMismatch`] if the log's actors are incompatible with
    /// this document, without changing write-frontier.
    ///
    /// [`PatchLogMismatch`]: crate::PatchLogMismatch
    pub fn set_write_frontier_log_patches(
        &mut self,
        write_frontier: HashMap<Author<'static>, Vec<ChangeHash>>,
        log: &mut PatchLog,
    ) -> Result<(), crate::PatchLogMismatch> {
        self.republish_mask(log, |policy| *policy = WriteFrontier::from(write_frontier))
    }

    /// Get the current author of this document.
    ///
    /// The author is fixed for the lifetime of the instance; see
    /// [`Self::fork_with_author`] to obtain an instance with another author.
    pub fn get_author(&self) -> Option<&Author<'static>> {
        self.attestation.author()
    }

    /// Mask all changes made by `author` after the `from` heads.
    ///
    /// Heads not yet present in the document are recorded as pending, and until
    /// they are witnessed the author is hidden entirely.
    ///
    /// Changes beyond a masked author's write-frontier — including this
    /// document's own author — are still recorded and synced but hidden.
    /// Positions in sequence operations refer to the visible document.
    ///
    /// # Errors
    ///
    /// Returns [`PatchLogMismatch`] if the log's actors are incompatible with
    /// this document, without changing the write frontier.
    ///
    /// [`PatchLogMismatch`]: crate::PatchLogMismatch
    pub fn mask_author(
        &mut self,
        author: Author<'static>,
        from: &[ChangeHash],
        log: &mut PatchLog,
    ) -> Result<(), crate::PatchLogMismatch> {
        self.republish_mask(log, |policy| policy.mask_author(author, from.to_vec()))
    }

    /// Reveal the `author`, restoring their changes.
    ///
    /// # Errors
    ///
    /// Returns [`PatchLogMismatch`] if the log's actors are incompatible with
    /// this document, without changing the write-frontier.
    ///
    /// [`PatchLogMismatch`]: crate::PatchLogMismatch
    pub fn reveal_author(
        &mut self,
        author: &Author<'static>,
        log: &mut PatchLog,
    ) -> Result<(), crate::PatchLogMismatch> {
        self.republish_mask(log, |policy| policy.reveal_author(author))
    }

    /// Apply `update` to the write-frontier policy and publish the result.
    ///
    /// Re-derives the visibility from the updated policy, rebuilds the op-set
    /// indexes under the new mask, and records the change from the current
    /// visibility to the new one as a single transition in `log`. If the
    /// derived mask is unchanged, the rebuild and transition are skipped.
    ///
    /// This is the only path that changes visibility in a way that affects
    /// existing ops. The other writers of `visibility`, actor registration and
    /// actor column shifts, only touch actors that have no ops yet.
    pub(crate) fn republish_mask(
        &mut self,
        log: &mut PatchLog,
        update: impl FnOnce(&mut WriteFrontier),
    ) -> Result<(), crate::PatchLogMismatch> {
        log.transition_to(self, |d| d.visible_current())?;
        update(&mut self.write_frontier);
        let before = self.mask().cloned();
        let changed = self.visibility.refresh(
            &self.write_frontier,
            &self.change_graph,
            &self.authors,
            &self.ops.actors,
        );
        // An update that leaves the mask as it was (e.g. setting an empty
        // policy on a document that had none, or re-witnessing a resolved
        // boundary) changes no visibility: the indexes are already correct
        // and the first transition already bound the log, so the expensive
        // reindex can be skipped.
        if changed {
            let after = self.visible_current();
            let now = self.mask().cloned();
            self.ops.recompute_indexes(after.clock(), |id| {
                Mask::toggles(before.as_ref(), now.as_ref(), id)
            });
            log.transition_to(self, |_| after)?;
        }
        Ok(())
    }

    /// The active visibility mask, if any author is masked.
    pub(crate) fn mask(&self) -> Option<&Mask> {
        self.visibility.mask()
    }

    /// Return the write-frontier, per [`Author`].
    pub fn get_write_frontier(&self) -> HashMap<Author<'static>, Vec<ChangeHash>> {
        self.write_frontier.get_write_frontier().clone()
    }

    /// Return the current [`WriteFrontier`] policy.
    pub fn write_frontier(&self) -> WriteFrontier {
        self.write_frontier.clone()
    }

    /// Whether `author` is currently masked, e.g. so an application can
    /// disable editing for a masked local author.
    pub fn is_author_masked(&self, author: &Author<'_>) -> bool {
        self.write_frontier.is_author_masked(author)
    }

    /// Single-pair form of [`Automerge::register_actors`].
    fn register_actor(&mut self, author: Author<'static>, actor: usize) {
        self.register_actors([(author, actor)]);
    }

    /// If an `author` is masked, then assign its `actor` to the `author`, and
    /// zero out the `actor` in the visibility mask. See
    /// [`AuthorRegistration::register`].
    ///
    /// # Panics
    ///
    /// If a masked author's `actor` is not a [`FreshActor`].
    ///
    /// [`FreshActor`]: crate::change_graph::FreshActor
    pub(crate) fn register_actors(
        &mut self,
        pairs: impl IntoIterator<Item = (Author<'static>, usize)>,
    ) {
        AuthorRegistration::new(
            &mut self.authors,
            &mut self.visibility,
            &self.change_graph,
            &self.write_frontier,
        )
        .register(pairs);
    }

    /// Ensure that the current visibility mask is the same as the mask that
    /// would be derived by the current state of the document, i.e. the
    /// visibility mask is not lagging behind.
    ///
    /// This is used in `op_set2::change::batch` to ensure that the document
    /// state has not diverged before applying the incoming changes.
    pub(crate) fn assert_mask_derived(&self) {
        // Compare only the mask: `pending` is intentionally stale between
        // derivations so `update_history` can recognise a boundary it was
        // waiting for (see the note there).
        debug_assert_eq!(
            self.visibility.mask(),
            visibility::FrontierVisibility::new(
                &self.write_frontier,
                &self.change_graph,
                &self.authors,
                self.actors(),
            )
            .mask()
        );
    }

    pub fn get_actors_for_author(&self, author: &Author<'_>) -> Vec<ActorId> {
        self.authors
            .get_actors_for_author(author)
            .filter_map(|idx| self.ops.actors.get(idx).cloned())
            .collect()
    }

    pub fn get_authors(&self) -> &[Author<'static>] {
        self.authors.get_authors()
    }

    pub fn get_author_for_actor(&self, actor: &ActorId) -> Option<Author<'_>> {
        let actor_index = self.ops.actors.lookup(actor)?;
        self.authors.get_author_for_actor(actor_index)
    }

    /// Get the current actor id of this document.
    pub fn get_actor(&self) -> &ActorId {
        match &self.actor {
            Actor::Unused(actor) => actor,
            Actor::Cached(index) => self.ops.get_actor(*index),
        }
    }

    /// Remove the actor at index `actor`, which must have no changes in the
    /// document, from every actor-indexed structure.
    pub(crate) fn remove_actor(&mut self, actor: usize) {
        ActorMaintenance::new(
            &mut self.ops,
            &mut self.change_graph,
            &mut self.actor,
            &mut self.authors,
            &mut self.visibility,
            &mut self.attestation,
        )
        .remove(actor);
    }

    pub(crate) fn assert_no_unused_actors(&self, panic: bool) {
        if self.ops.actors.len() != self.change_graph.actor_ids().count() {
            let unused = self.change_graph.unused_actors().collect::<Vec<_>>();
            log!("AUTOMERGE :: unused actor found when none expected");
            log!(" :: ops={}", self.ops.actors.len());
            log!(" :: graph={}", self.change_graph.all_actor_ids().count());
            log!(" :: unused={:?}", unused);
            log!(" :: actors={:?}", self.ops.actors);
            assert!(!panic);
        }
    }

    pub(crate) fn remove_unused_actors(&mut self, panic: bool) {
        if panic {
            self.assert_no_unused_actors(cfg!(debug_assertions));
        }
        ActorMaintenance::new(
            &mut self.ops,
            &mut self.change_graph,
            &mut self.actor,
            &mut self.authors,
            &mut self.visibility,
            &mut self.attestation,
        )
        .remove_unused();
    }

    fn get_or_create_actor_index(&mut self) -> usize {
        match &self.actor {
            Actor::Unused(actor) => {
                let index = self.put_actor(actor.clone());
                self.actor = Actor::Cached(index);
                index
            }
            Actor::Cached(index) => *index,
        }
    }

    fn get_actor_index(&self) -> Option<usize> {
        match &self.actor {
            Actor::Unused(_) => None,
            Actor::Cached(index) => Some(*index),
        }
    }

    /// Start a transaction.
    pub fn transaction(&mut self) -> Transaction<'_> {
        let patch_log = PatchLog::inactive();
        let args = self.transaction_args(None);
        Transaction::new(self, args, patch_log)
    }

    /// Start a transaction which records changes in a [`PatchLog`]
    ///
    /// Returns [`PatchLogMismatch`](crate::PatchLogMismatch) if `patch_log` does not belong to
    /// this document. This probably means a patch log created for one document was reused with
    /// another document.
    pub fn transaction_log_patches(
        &mut self,
        mut patch_log: PatchLog,
    ) -> Result<Transaction<'_>, crate::PatchLogMismatch> {
        let args = self.transaction_args(None);
        patch_log.begin_transaction(self, &args)?;
        Ok(Transaction::new(self, args, patch_log))
    }

    /// Start a transaction isolated at a given heads
    ///
    /// Returns [`PatchLogMismatch`](crate::PatchLogMismatch) if `patch_log` does not belong to
    /// this document. This probably means a patch log created for one document was reused with
    /// another document.
    pub fn transaction_at(
        &mut self,
        mut patch_log: PatchLog,
        heads: &[ChangeHash],
    ) -> Result<Transaction<'_>, crate::PatchLogMismatch> {
        let args = self.transaction_args(Some(heads));
        patch_log.begin_transaction(self, &args)?;
        Ok(Transaction::new(self, args, patch_log))
    }

    /// Start a transaction that owns the document, consuming `self`.
    ///
    /// This is useful when the transaction must be `'static` (e.g. storing across an FFI
    /// boundary or in a struct that requires `'static`). The document is returned when the
    /// transaction is committed or rolled back.
    ///
    /// # Arguments
    /// * `patch_log` - An optional [`PatchLog`] to log the changes in this transaction to
    /// * `heads` - An optional set of heads to isolate this transaction at, or `None` to use the
    ///   current heads of the document
    ///
    /// Returns [`PatchLogMismatch`](crate::PatchLogMismatch) if `patch_log` does not belong to
    /// this document. This probably means a patch log created for one document was reused with
    /// another document.
    pub fn into_transaction(
        self,
        patch_log: Option<PatchLog>,
        heads: Option<&[ChangeHash]>,
    ) -> Result<OwnedTransaction, crate::PatchLogMismatch> {
        OwnedTransaction::new(self, patch_log, heads)
    }

    pub(crate) fn transaction_args(&mut self, heads: Option<&[ChangeHash]>) -> TransactionArgs {
        let actor_index;
        let seq;
        // The heads already cover the actor's previous change: isolation only
        // reuses an actor whose latest sequence is in the requested ancestry.
        let deps;
        let scope;
        match heads {
            Some(heads) => {
                deps = heads.to_vec();
                let isolation = self.isolate_actor(heads);
                actor_index = isolation.actor_index;
                seq = isolation.seq;
                scope = Some(isolation.clock);
            }
            None => {
                actor_index = self.get_or_create_actor_index();
                seq = self.change_graph.seq_for_actor(actor_index) + 1;
                deps = self.get_heads();
                scope = None;
            }
        }

        // A previously configured actor may have been bound to another author
        // by an import since it was chosen; a local change must never
        // continue that author's chain. Checked before any mutation below.
        self.check_actor_author(actor_index)
            .expect("local actor identity must match the document author");

        // A local change claims this actor sequence. Any queued change at the
        // same or a later sequence belongs to an incompatible actor branch;
        // retaining it would allow save() to encode duplicate sequence numbers.
        let actor = self.ops.actors[actor_index].clone();
        self.staged.remove_actor_branch_from(&actor, seq);

        let start_op = NonZeroU64::MIN.saturating_add(self.change_graph.max_op());
        let author = if seq == 1 {
            self.get_author().cloned()
        } else {
            None
        };
        if let Some(author) = &author {
            self.register_actor(author.clone(), actor_index);
        }
        let masked = self
            .visibility
            .hides(&OpId::new(start_op.get(), actor_index));
        TransactionArgs {
            actor_index,
            seq,
            start_op,
            deps,
            scope,
            author,
            masked,
        }
    }

    #[cfg(test)]
    pub(crate) fn save_checkpoint(&self) -> std::collections::HashMap<&'static str, Vec<u8>> {
        self.ops.save_checkpoint()
    }

    /// Run a transaction on this document in a closure, automatically handling commit or rollback
    /// afterwards.
    pub fn transact<F, O, E>(&mut self, f: F) -> transaction::Result<O, E>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<O, E>,
    {
        self.transact_with_impl(None::<&dyn Fn(&O) -> CommitOptions>, f)
    }

    /// Like [`Self::transact()`] but with a function for generating the commit options.
    pub fn transact_with<F, O, E, C>(&mut self, c: C, f: F) -> transaction::Result<O, E>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<O, E>,
        C: FnOnce(&O) -> CommitOptions,
    {
        // FIXME
        self.transact_with_impl(Some(c), f)
    }

    fn transact_with_impl<F, O, E, C>(&mut self, c: Option<C>, f: F) -> transaction::Result<O, E>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<O, E>,
        C: FnOnce(&O) -> CommitOptions,
    {
        let mut tx = self.transaction();
        let result = f(&mut tx);
        match result {
            Ok(result) => {
                let (hash, patch_log) = if let Some(c) = c {
                    let commit_options = c(&result);
                    tx.commit_with(commit_options)
                } else {
                    tx.commit()
                };
                Ok(Success {
                    result,
                    hash,
                    patch_log,
                })
            }
            Err(error) => Err(Failure {
                error,
                cancelled: tx.rollback(),
            }),
        }
    }

    /// Run a transaction on this document in a closure, collecting patches, automatically handling commit or rollback
    /// afterwards.
    ///
    /// The collected patches are available in the return value of [`Transaction::commit()`]
    pub fn transact_and_log_patches<F, O, E>(&mut self, f: F) -> transaction::Result<O, E>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<O, E>,
    {
        self.transact_and_log_patches_with_impl(None::<&dyn Fn(&O) -> CommitOptions>, f)
    }

    /// Like [`Self::transact_and_log_patches()`] but with a function for generating the commit options
    pub fn transact_and_log_patches_with<F, O, E, C>(
        &mut self,
        c: C,
        f: F,
    ) -> transaction::Result<O, E>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<O, E>,
        C: FnOnce(&O) -> CommitOptions,
    {
        self.transact_and_log_patches_with_impl(Some(c), f)
    }

    fn transact_and_log_patches_with_impl<F, O, E, C>(
        &mut self,
        c: Option<C>,
        f: F,
    ) -> transaction::Result<O, E>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<O, E>,
        C: FnOnce(&O) -> CommitOptions,
    {
        let mut tx = self
            .transaction_log_patches(PatchLog::active())
            .expect("new patch log should not mismatch");
        let result = f(&mut tx);
        match result {
            Ok(result) => {
                let (hash, history) = if let Some(c) = c {
                    let commit_options = c(&result);
                    tx.commit_with(commit_options)
                } else {
                    tx.commit()
                };
                Ok(Success {
                    result,
                    hash,
                    patch_log: history,
                })
            }
            Err(error) => Err(Failure {
                error,
                cancelled: tx.rollback(),
            }),
        }
    }

    /// Generate an empty change
    ///
    /// The main reason to do this is if you want to create a "merge commit", which is a change
    /// that has all the current heads of the document as dependencies.
    pub fn empty_commit(&mut self, opts: CommitOptions) -> ChangeHash {
        // No patch log is recorded for an empty change, so migrate a throwaway one.
        let args = self.transaction_args(None);
        Transaction::empty(self, args, opts)
    }

    /// Fork this document at the current point for use by a different actor.
    ///
    /// This will create a new actor ID for the forked document
    pub fn fork(&self) -> Self {
        let mut f = self.clone();
        f.actor = Actor::Unused(ActorId::random());
        f
    }

    /// Fork this document at the current point for use by `author`.
    ///
    /// The fork is a full copy with a fresh actor, like [`Self::fork`], whose
    /// local author is `author` instead of this document's. Unattested documents
    /// accept any author, including `None`. Historical authors, proofs and the
    /// source document are never changed, and the fork inherits no attestation
    /// eligibility it would not otherwise have.
    ///
    /// Requesting the same author as this document behaves exactly like
    /// [`Self::fork`].
    ///
    /// # Errors
    ///
    /// In an attested document the new author must be a usable Ed25519 key
    /// ([`AttestationAuthorError`]), and switching to a *different* author is only
    /// allowed once no local draft remains unpublished
    /// ([`AttestationError::UnpublishedLocalChanges`]). Signed-but-unpublished
    /// drafts still block; retained incoming groups do not. Publish the drafts
    /// first (see [`Self::signing_requests`]) or keep the current author.
    ///
    /// [`AttestationAuthorError`]: crate::AttestationAuthorError
    /// [`AttestationError::UnpublishedLocalChanges`]: crate::signature::error::AttestationError::UnpublishedLocalChanges
    pub fn fork_with_author(
        &self,
        author: Option<Author<'static>>,
    ) -> Result<Self, AutomergeError> {
        self.fork_with_options(ForkOptions::default().author(author))
    }

    /// Create a full fork after checking all requested identity choices.
    /// Rejection leaves this document unchanged; attestation is inherited.
    ///
    /// # Errors
    /// Rejects unusable attested author keys, incompatible actor identities,
    /// or changing the attested author while local drafts remain unpublished.
    pub fn fork_with_options(&self, options: ForkOptions) -> Result<Self, AutomergeError> {
        let prepared = self.prepare_fork(options, None)?;
        Ok(self.fork_prepared(prepared))
    }

    pub(crate) fn prepare_fork(
        &self,
        options: ForkOptions,
        pending_actor: Option<&ActorId>,
    ) -> Result<PreparedFork, AutomergeError> {
        let author = options.author.unwrap_or_else(|| self.get_author().cloned());
        let changed = author.as_ref() != self.get_author();
        let prepared_author = if changed {
            Some(
                self.attestation
                    .prepare_fork_author(author.clone(), pending_actor.is_some())?,
            )
        } else {
            None
        };
        if let Some(actor) = &options.actor {
            if let Some(index) = self.ops.lookup_actor(actor) {
                let existing = self.authors.get_author_for_actor(index);
                if self.authors.is_bound(index)
                    && existing.as_ref().map(Author::as_bytes)
                        != author.as_ref().map(Author::as_bytes)
                {
                    return Err(AutomergeError::ActorAuthorMismatch {
                        actor: actor.clone(),
                    });
                }
            }
        }
        if let Some(actor) = pending_actor {
            if changed && options.actor.as_ref() == Some(actor) {
                return Err(AutomergeError::ActorAuthorMismatch {
                    actor: actor.clone(),
                });
            }
        }
        Ok(PreparedFork {
            author: prepared_author,
            actor: options.actor.unwrap_or_else(ActorId::random),
        })
    }

    pub(crate) fn fork_prepared(&self, prepared: PreparedFork) -> Self {
        let mut fork = self.clone();
        if let Some(author) = prepared.author {
            fork.attestation.replace_fork_author(author);
        }
        fork.actor = match fork.ops.lookup_actor(&prepared.actor) {
            Some(index) => Actor::Cached(index),
            None => Actor::Unused(prepared.actor),
        };
        fork
    }

    /// Fork this document at the view point `at`, such as the given heads
    ///
    /// This will create a new actor ID for the forked document.
    ///
    /// The fork reads under the write-frontier of `at`. Bare heads, or a view
    /// point without a write-frontier, carry the process-local write-frontier
    /// policy into the fork like [`Automerge::fork`]: a masked author stays
    /// hidden in the forked document. A boundary that is not reachable from
    /// the heads is simply pending in the fork.
    pub fn fork_at(&self, at: impl Into<ViewPoint>) -> Result<Self, AutomergeError> {
        if self.attestation.is_attested() {
            return Err(crate::signature::error::AttestationError::ForkAtNotSupported.into());
        }
        let at = at.into();
        let mut seen = HashSet::new();
        let mut heads = at
            .heads()
            .iter()
            .filter(|head| seen.insert(**head))
            .copied()
            .collect::<Vec<_>>();
        let mut hashes = vec![];
        while let Some(hash) = heads.pop() {
            if !self.change_graph.has_change(&hash) {
                return Err(AutomergeError::InvalidHash(hash));
            }
            for dep in self.change_graph.deps(&hash) {
                if seen.insert(dep) {
                    heads.push(dep);
                }
            }
            hashes.push(hash);
        }
        let mut f = Self::new_with_encoding(self.text_encoding());
        let changes = self.get_changes_by_hashes(hashes.into_iter().rev())?;
        f.apply_changes(changes)?;
        f.set_write_frontier(match at.write_frontier() {
            Some(write_frontier) => write_frontier.get_write_frontier().clone(),
            None => self.get_write_frontier(),
        });
        Ok(f)
    }

    pub(crate) fn get_changes_by_hashes<I>(&self, hashes: I) -> Result<Vec<Change>, AutomergeError>
    where
        I: IntoIterator<Item = ChangeHash>,
    {
        ChangeCollector::for_hashes(&self.ops, &self.change_graph, hashes)
    }

    pub(crate) fn exid_to_opid(&self, id: &ExId) -> Result<OpId, AutomergeError> {
        match id {
            ExId::Root => Ok(OpId::new(0, 0)),
            ExId::Id(ctr, actor, idx) => {
                let opid = if self.ops.get_actor_safe(*idx) == Some(actor) {
                    OpId::new(*ctr, *idx)
                } else if let Some(backup_idx) = self.ops.lookup_actor(actor) {
                    OpId::new(*ctr, backup_idx)
                } else {
                    return Err(AutomergeError::InvalidObjId(id.to_string()));
                };
                Ok(opid)
            }
        }
    }

    pub(crate) fn get_obj_meta(&self, id: ObjId) -> Result<ObjMeta, AutomergeError> {
        if id.is_root() {
            Ok(ObjMeta::root())
        } else if let Some(typ) = self.ops.object_type(&id) {
            Ok(ObjMeta { id, typ })
        } else {
            Err(AutomergeError::NotAnObject)
        }
    }

    pub(crate) fn op_cursor_to_opid(
        &self,
        cursor: &OpCursor,
        clock: Option<&Clock>,
    ) -> Result<OpId, AutomergeError> {
        if let Some(idx) = self.ops.lookup_actor(&cursor.actor) {
            let opid = OpId::new(cursor.ctr, idx);
            match clock {
                Some(clock) if !clock.covers(&opid) => {
                    Err(AutomergeError::InvalidCursor(Cursor::Op(cursor.clone())))
                }
                _ => Ok(opid),
            }
        } else {
            Err(AutomergeError::InvalidCursor(Cursor::Op(cursor.clone())))
        }
    }

    pub(crate) fn exid_to_obj(&self, id: &ExId) -> Result<ObjMeta, AutomergeError> {
        let opid = self.exid_to_opid(id)?;
        let obj = ObjId(opid);
        self.get_obj_meta(obj)
    }

    pub(crate) fn id_to_exid(&self, id: OpId) -> ExId {
        self.ops.id_to_exid(id)
    }

    pub fn diff_opset(&self, other: &Self) -> Result<(), AutomergeError> {
        let (ops_meta1, ops_out1) = self.ops.export();
        let (ops_meta2, ops_out2) = other.ops.export();
        if ops_meta1 != ops_meta2 {
            let specs: std::collections::BTreeSet<_> = ops_meta1
                .0
                .iter()
                .chain(ops_meta2.0.iter())
                .map(|c| c.spec())
                .collect();
            for s in specs {
                let d1 = ops_meta1
                    .0
                    .iter()
                    .find(|c| c.spec() == s)
                    .map(|c| c.data())
                    .unwrap_or(0..0);
                let d2 = ops_meta2
                    .0
                    .iter()
                    .find(|c| c.spec() == s)
                    .map(|c| c.data())
                    .unwrap_or(0..0);
                let d1 = &ops_out1[d1];
                let d2 = &ops_out2[d2];
                if d1 != d2 {
                    log!(" s={:?}|{:?} ", s.id(), s.col_type());
                    log!(" {:?} ", d1);
                    log!(" {:?} ", d2);
                }
            }
        }
        Ok(())
    }

    /// Load a document.
    pub fn load(data: &[u8]) -> Result<Self, AutomergeError> {
        Self::load_with_options(data, Default::default())
    }

    /// Load a document without verifying the head hashes
    ///
    /// This is useful for debugging as it allows you to examine a corrupted document.
    ///
    /// The resulting document is only intended for inspection (e.g. with
    /// [`ReadDoc`] methods). Because the stored heads may not correspond to the
    /// changes in the document there is no guarantee that other operations will
    /// work on the resulting document. In particular, calling
    /// [`Automerge::save`] on it may panic.
    pub fn load_unverified_heads(data: &[u8]) -> Result<Self, AutomergeError> {
        Self::load_with_options(
            data,
            LoadOptions {
                verification_mode: VerificationMode::DontCheck,
                ..Default::default()
            },
        )
    }

    /// Load a document, with options
    ///
    /// # Arguments
    /// * `data` - The data to load
    /// * `on_error` - What to do if the document is only partially loaded. This can happen if some
    ///                prefix of `data` contains valid data.
    /// * `mode` - Whether to verify the head hashes after loading
    /// * `patch_log` - A [`PatchLog`] to log the changes required to materialize the current state of
    ///                 the document once loaded
    #[deprecated(since = "0.5.2", note = "Use `load_with_options` instead")]
    #[tracing::instrument(skip(data), err)]
    pub fn load_with(
        data: &[u8],
        on_error: OnPartialLoad,
        mode: VerificationMode,
        patch_log: &mut PatchLog,
    ) -> Result<Self, AutomergeError> {
        Self::load_with_options(
            data,
            LoadOptions::new()
                .on_partial_load(on_error)
                .verification_mode(mode)
                .patch_log(patch_log),
        )
    }

    /// Load a document, with options
    ///
    /// # Arguments
    /// * `data` - The data to load
    /// * `options` - The options to use when loading
    #[tracing::instrument(skip(data), err)]
    pub fn load_with_options(
        data: &[u8],
        options: LoadOptions<'_>,
    ) -> Result<Self, AutomergeError> {
        Self::load_with_options_and_mark_validation(
            data,
            options,
            load::MarkOrderValidation::Validate,
        )
    }

    /// Best-effort rescue for documents which fail strict loading.
    ///
    /// This returns only the current hydrated value and does not preserve the original change graph.
    ///
    /// Rescue is an unattested diagnostic: it has no author and performs no
    /// proof validation, so it refuses bytes carrying attached signatures
    /// with [`AttestationError::RescueNotSupported`] rather than presenting
    /// signed history as if it had been loaded without its guarantees. Load
    /// such bytes with [`LoadOptions::attested`] instead.
    ///
    /// [`AttestationError::RescueNotSupported`]: crate::signature::error::AttestationError::RescueNotSupported
    pub fn rescue(data: &[u8]) -> Result<hydrate::Value, AutomergeError> {
        match Self::load_with_options_and_mark_validation(
            data,
            Default::default(),
            load::MarkOrderValidation::AllowInvalid,
        ) {
            Ok(doc) => Ok(doc.hydrate(None)),
            Err(AutomergeError::Load(load::Error::SignedContent)) => {
                Err(crate::signature::error::AttestationError::RescueNotSupported.into())
            }
            Err(error) => Err(error),
        }
    }

    fn load_with_options_and_mark_validation(
        data: &[u8],
        mut options: LoadOptions<'_>,
        mark_order: load::MarkOrderValidation,
    ) -> Result<Self, AutomergeError> {
        let author = match std::mem::take(&mut options.author) {
            DocumentAuthor::Verifier(verifier) => {
                options.author = DocumentAuthor::Verifier(verifier);
                return Self::load_attested_with_options(data, options);
            }
            DocumentAuthor::Unset => None,
            DocumentAuthor::Set(author) => Some(author),
        };
        if data.is_empty() {
            tracing::trace!("no data, initializing empty document");
            let mut doc = Self::from_config(
                Config::default()
                    .text_encoding(options.text_encoding)
                    .author(author),
            );
            if !options.write_frontier.is_empty() {
                doc.set_write_frontier(options.write_frontier);
            }
            return Ok(doc);
        }
        tracing::trace!("loading first chunk group");
        let mut reader = storage::load::ChunkGroupReader::new(parse::Input::new(data));
        let first_group = reader
            .next()
            .transpose()
            .map_err(|e| e.error)?
            .expect("nonempty input must yield a chunk group or a loading error");

        // Snapshot reconstruction consumes the write frontier. For other
        // bodies, apply it after loading the changes below.
        let mut write_frontier = Some(options.write_frontier);
        let initial = first_group.initialize_with::<Automerge, AutomergeError>(|document| {
            match document.reconstruct(
                options.verification_mode,
                options.text_encoding,
                write_frontier.take().unwrap_or_default(),
            ) {
                Ok(doc) => Ok(doc),
                Err(ReconstructError::InvalidMarkOrderDoc {
                    doc,
                    error_message: _,
                }) if mark_order.allows_invalid() => Ok(*doc),
                // Same policy violation, same error as the apply path.
                Err(ReconstructError::AuthorOnNonInitialSeq(seq, actor)) => {
                    Err(AutomergeError::AuthorOnNonInitialSeq(seq, actor))
                }
                Err(e) => Err(load::Error::InflateDocument(Box::new(e)).into()),
            }
        })?;
        let (mut document, pending_changes, from_snapshot) = match initial {
            load::InitialLoad::Document(document) => (document, Vec::new(), true),
            load::InitialLoad::Changes(changes) => (
                Self::new_with_encoding(options.text_encoding),
                changes,
                false,
            ),
        };
        tracing::trace!("loading remaining chunk groups");
        match reader.load_changes(options.text_encoding, &document.change_graph, mark_order) {
            load::LoadedChanges::Complete(c) => {
                document.apply_changes(pending_changes.into_iter().chain(c))?;
                // Only allow missing deps if the first group contained a document
                // See https://github.com/automerge/automerge/pull/599#issuecomment-1549667472
                if !document.staged.is_empty()
                    && !from_snapshot
                    && options.on_partial_load == OnPartialLoad::Error
                {
                    return Err(AutomergeError::MissingDeps);
                }
            }
            // Signed content anywhere in an unattested load is a mismatch,
            // not a damaged tail: never recover the unattested prefix around it.
            load::LoadedChanges::Partial {
                error: error @ load::Error::SignedContent,
                ..
            } => return Err(error.into()),
            load::LoadedChanges::Partial { error, .. } => {
                if options.on_partial_load == OnPartialLoad::Error {
                    return Err(error.into());
                }
            }
        }
        // A migration produces local history. Establish the configured identity
        // first so its initial actor binding agrees with later local changes.
        document.attestation = AttestationState::Unattested { author };
        if let StringMigration::ConvertToText = options.string_migration {
            document.convert_scalar_strings_to_text()?;
        }
        // For non-document bodies the write frontier was not passed through
        // `reconstruct`. Apply it before logging current-state patches so the
        // logged state is masked.
        if let Some(write_frontier) = write_frontier.take() {
            if !write_frontier.is_empty() {
                document.set_write_frontier(write_frontier);
            }
        }
        if let Some(patch_log) = options.patch_log {
            if patch_log.is_active() {
                document.log_current_state(ObjMeta::root(), patch_log, true);
            }
        }
        Ok(document)
    }

    fn load_attested_with_options(
        data: &[u8],
        options: LoadOptions<'_>,
    ) -> Result<Self, AutomergeError> {
        let mut document = Self::from_config(Config {
            author: options.author,
            text_encoding: options.text_encoding,
        });
        if !data.is_empty() {
            let reader = storage::load::ChunkGroupReader::new(parse::Input::new(data));
            match reader.load_groups() {
                load::LoadedGroups::Complete(groups) => {
                    let groups = document.expand_signed_snapshots(groups)?;
                    document.admit_loaded_groups(groups, &mut PatchLog::inactive())?;
                    if document.attestation.has_pending_groups()
                        && options.on_partial_load == OnPartialLoad::Error
                    {
                        return Err(AutomergeError::MissingDeps);
                    }
                }
                load::LoadedGroups::Partial {
                    mut loaded,
                    error,
                    kind,
                    ..
                } => {
                    // Damaged proof and unrecognised chunk types are never
                    // skippable in a signed stream: an unknown chunk may be
                    // evidence this loader cannot evaluate.
                    if options.on_partial_load == OnPartialLoad::Error
                        || matches!(
                            kind,
                            load::FailureKind::Signatures | load::FailureKind::UnknownChunkType
                        )
                    {
                        return Err(error.into());
                    }
                    // An incomplete prefix (< 9 bytes) may have truncated a trailing
                    // signatures chunk before its type was identifiable. Never treat
                    // bare content before that boundary as authenticated.
                    if kind == load::FailureKind::IncompletePrefix
                        && loaded
                            .last()
                            .is_some_and(|group| group.signatures.is_none())
                    {
                        loaded.pop();
                    }
                    let loaded = document.expand_signed_snapshots(loaded)?;
                    document.admit_loaded_groups(loaded, &mut PatchLog::inactive())?;
                }
            }
        }
        if let StringMigration::ConvertToText = options.string_migration {
            document.convert_scalar_strings_to_text()?;
        }
        if !options.write_frontier.is_empty() {
            document.set_write_frontier(options.write_frontier);
        }
        if let Some(patch_log) = options.patch_log {
            if patch_log.is_active() {
                document.log_current_state(ObjMeta::root(), patch_log, true);
            }
        }
        Ok(document)
    }

    /// Create the patches from a [`PatchLog`]
    ///
    /// See the documentation for [`PatchLog`] for more details on this
    pub fn make_patches(&self, patch_log: &mut PatchLog) -> Vec<Patch> {
        patch_log.make_patches(self)
    }

    /// Get a set of [`Patch`]es which materialize the current state of the document
    ///
    /// This is a convienence method for [`doc.diff(&[], current_heads)`][diff]
    ///
    /// [diff]: Self::diff()
    pub fn current_state(&self) -> Vec<Patch> {
        let mut patch_log = PatchLog::active();
        self.log_current_state(ObjMeta::root(), &mut patch_log, true);
        patch_log.make_patches(self)
    }

    /// Load an incremental save of a document.
    ///
    /// Unlike [`Self::load()`] this imports changes into an existing document. It will work with
    /// both the output of [`Self::save()`] and [`Self::save_after()`]
    ///
    /// The return value is the number of ops which were applied, this is not useful and will
    /// change in future.
    pub fn load_incremental(&mut self, data: &[u8]) -> Result<usize, AutomergeError> {
        self.load_incremental_log_patches(data, &mut PatchLog::inactive())
    }

    /// Like [`Self::load_incremental()`] but log the changes to the current state of the document
    /// to [`PatchLog`]
    pub fn load_incremental_log_patches(
        &mut self,
        data: &[u8],
        patch_log: &mut PatchLog,
    ) -> Result<usize, AutomergeError> {
        if self.attestation.is_attested() {
            patch_log.validate(&self.ops.actors)?;
            let groups =
                match storage::load::ChunkGroupReader::new(storage::parse::Input::new(data))
                    .load_groups()
                {
                    load::LoadedGroups::Complete(groups) => groups,
                    load::LoadedGroups::Partial { error, .. } => return Err(error.into()),
                };
            let groups = self.expand_signed_snapshots(groups)?;
            let start = self.ops.len();
            self.admit_loaded_groups(groups, patch_log)?;
            return Ok(self.ops.len() - start);
        }
        if self.is_empty() {
            let mut doc = Self::load_with_options(
                data,
                LoadOptions::new()
                    .text_encoding(self.text_encoding())
                    .on_partial_load(OnPartialLoad::Ignore)
                    .verification_mode(VerificationMode::Check),
            )?;
            // Ensure that the author, actor, and write-frontier state are carried
            // over for an empty document.
            doc.attestation = AttestationState::Unattested {
                author: self.get_author().cloned(),
            };
            doc.select_actor(self.actor_id().clone())?;
            doc.set_write_frontier(self.get_write_frontier());
            // Finish the log's pending segment against the OLD document
            // before it is replaced: its observed view and events name this
            // document's actors and views, which cannot be resolved once
            // `self` is the loaded document.
            patch_log.transition_to(self, |d| d.visible_current())?;
            if patch_log.is_active() {
                doc.log_current_state(ObjMeta::root(), patch_log, true);
            }
            *self = doc;
            return Ok(self.ops.len());
        }
        let changes = match storage::load::ChunkGroupReader::new(storage::parse::Input::new(data))
            .load_changes(
                self.text_encoding(),
                &self.change_graph,
                load::MarkOrderValidation::Validate,
            ) {
            load::LoadedChanges::Complete(c) => c,
            // Signed content is a deliberate rejection, not a damaged tail to
            // recover from: nothing in the delivery is applied.
            load::LoadedChanges::Partial {
                error: error @ load::Error::SignedContent,
                ..
            } => return Err(error.into()),
            load::LoadedChanges::Partial { error, loaded, .. } => {
                tracing::warn!(successful_chunks=loaded.len(), err=?error, "partial load");
                loaded
            }
        };
        let start = self.ops.len();
        self.apply_changes_log_patches(changes, patch_log)?;
        let delta = self.ops.len() - start;
        Ok(delta)
    }

    pub(crate) fn log_current_state(
        &self,
        obj: ObjMeta,
        patch_log: &mut PatchLog,
        recursive: bool,
    ) {
        let path_map = patch_log
            .record(
                self,
                |events| {
                    let clock = ClockRange::to(self.read_current());
                    DiffIter::log(self, obj, clock, events, recursive)
                },
                |d| d.visible_current(),
            )
            .expect("patch log actors must match the document when binding a view");
        patch_log.path_hint(path_map);
    }

    fn seq_for_actor(&self, actor: &ActorId) -> u64 {
        self.ops
            .lookup_actor(actor)
            .map(|idx| self.change_graph.seq_for_actor(idx))
            .unwrap_or(0)
    }

    pub(crate) fn has_actor_seq(&self, change: &Change) -> bool {
        self.seq_for_actor(change.actor_id()) >= change.seq()
    }

    /// Apply changes or chunk groups to this document.
    ///
    /// Each item may be a [`Change`], a [`crate::LoadedGroup`], a parsed change,
    /// or encoded bytes containing one change/bundle chunk with an optional
    /// trailing signatures chunk. Already-decoded inputs are not parsed again.
    /// Use [`Self::load_incremental`] for a stream containing multiple groups or
    /// a document snapshot.
    ///
    /// In an attested document each group must carry its own valid proof; bare
    /// changes are rejected. In an unattested document any group carrying
    /// attached signatures is rejected with a load error rather than silently
    /// stripped.
    /// All inputs are converted before any history is applied, so a conversion
    /// error leaves the document unchanged. Already-applied changes are ignored.
    ///
    /// ```
    /// # use automerge::{Author, Automerge, AutomergeError, LoadedGroup};
    /// # fn example(author: Author<'static>, encoded_groups: Vec<Vec<u8>>, encoded_group: Vec<u8>) -> Result<(), AutomergeError> {
    /// let mut doc = Automerge::from_config(automerge::Config::default().attested(author)?);
    /// doc.apply_changes(encoded_groups)?;
    ///
    /// // Or inspect decoded contents before admitting the same proof-bearing groups.
    /// let group = LoadedGroup::try_from(encoded_group)?;
    /// for change in group.changes() {
    ///     println!("{}", change.hash());
    /// }
    /// doc.apply_changes([group])?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn apply_changes<I>(&mut self, changes: I) -> Result<(), AutomergeError>
    where
        I: IntoIterator,
        I::Item: TryInto<crate::LoadedGroup>,
        AutomergeError: From<<I::Item as TryInto<crate::LoadedGroup>>::Error>,
    {
        self.apply_changes_log_patches(changes, &mut PatchLog::inactive())
    }

    /// Like [`Self::apply_changes()`] but log the resulting changes to the current state of the
    /// document to `patch_log`
    pub fn apply_changes_log_patches<I>(
        &mut self,
        changes: I,
        patch_log: &mut PatchLog,
    ) -> Result<(), AutomergeError>
    where
        I: IntoIterator,
        I::Item: TryInto<crate::LoadedGroup>,
        AutomergeError: From<<I::Item as TryInto<crate::LoadedGroup>>::Error>,
    {
        self.apply_changes_batch_log_patches(changes, patch_log)
    }

    /// Takes all the changes in `other` which are not in `self` and applies them
    ///
    /// Both documents must agree on attestation; see
    /// [`Self::merge_and_log_patches`] for the attested contract.
    pub fn merge(&mut self, other: &mut Self) -> Result<Vec<ChangeHash>, AutomergeError> {
        self.merge_and_log_patches(other, &mut PatchLog::inactive())
    }

    /// Takes all the changes in `other` which are not in `self` and applies them whilst logging
    /// the resulting changes to the current state of the document to `patch_log`
    ///
    /// Unattested documents merge all applied history as before. When both
    /// documents are attested, only the source's *published*
    /// history is transferred, as complete canonical groups with their proofs,
    /// through the same admission as [`Self::apply_changes`]: the source's
    /// unpublished drafts and retained pending groups are left out without
    /// rejecting the merge, and publication is re-derived by the receiver
    /// (never copied). Receiver drafts unrelated to the imported groups are
    /// retained as drafts. A merge can publish history the receiver already
    /// holds as a draft when the source supplies the proof; on such an actual
    /// publication the receiver's existing local provenance for that history
    /// is retired, exactly as a locally completed group would retire it. No
    /// provenance is imported from the source.
    ///
    /// An attested merge copies the selected source groups (changes and
    /// proofs) before admitting them, so its peak memory is bounded by the
    /// published history being transferred. This is a known limitation of
    /// the current implementation, recorded rather than optimised.
    ///
    /// The returned heads are the receiver's applied heads, so in an attested
    /// document they may include receiver drafts that are not yet published.
    ///
    /// # Errors
    ///
    /// Mixing an unattested document with an attested one in either
    /// direction fails with [`AttestationError::MergeModeMismatch`] before any
    /// document or log mutation, even when both documents are empty.
    ///
    /// [`AttestationError::MergeModeMismatch`]: crate::signature::error::AttestationError::MergeModeMismatch
    pub fn merge_and_log_patches(
        &mut self,
        other: &mut Self,
        patch_log: &mut PatchLog,
    ) -> Result<Vec<ChangeHash>, AutomergeError> {
        self.try_guard_mode(other)?;
        if self.attestation.is_attested() {
            let mut groups = other.published_groups(&self.published_heads());
            // Oldest first so admission resolves causal context in one pass.
            groups.reverse();
            let groups = groups.into_iter().map(crate::LoadedGroup::from).collect();
            self.admit_loaded_groups(groups, patch_log)?;
            return Ok(self.get_heads());
        }
        // TODO: Make this fallible and figure out how to do this transactionally
        let changes = self.get_changes_added(other);

        let fragments = if changes.is_empty() {
            Vec::new()
        } else {
            let incoming_hashes = changes.iter().map(Change::hash).collect::<HashSet<_>>();

            let mut fragments: Vec<_> = other
                .change_graph
                .fragments_filtered(.., |head| incoming_hashes.contains(head))
                .collect();
            fragments.reverse();
            fragments
        };

        tracing::trace!(changes=?changes.iter().map(|c| c.hash()).collect::<Vec<_>>(), "merging new changes");
        self.apply_changes_with_fragments_log_patches(changes, fragments, patch_log)?;
        Ok(self.get_heads())
    }

    /// Reject a merge between documents that disagree on attestation.
    ///
    /// Shared with [`crate::AutoCommit`], which must decide before closing
    /// either document's open transaction.
    pub(crate) fn try_guard_mode(&self, other: &Self) -> Result<(), AutomergeError> {
        if !self.attestation.is_same_mode(&other.attestation) {
            return Err(crate::signature::error::AttestationError::MergeModeMismatch.into());
        }
        Ok(())
    }

    /// EXPERIMENTAL: Write the set of changes in `hashes` to a "bundle"
    ///
    /// A "bundle" is a compact representation of a set of changes which uses
    /// the same compression tricks as the document encoding we use in
    /// [`Automerge::save`].
    ///
    /// Only unattested documents support arbitrary bundles. In an attested
    /// document, use [`Self::bundle_fragments`] to transfer complete
    /// proof-bearing groups.
    ///
    /// This is an experimental API, the bundle format is still subject to change
    /// and so should not be used in production just yet.
    ///
    /// # Errors
    /// Returns [`AttestationError::BundleNotSupported`] for an attested
    /// document, or a missing-change error when an unattested bundle names
    /// unknown history.
    ///
    /// [`AttestationError::BundleNotSupported`]: crate::signature::error::AttestationError::BundleNotSupported
    pub fn bundle<I>(&self, hashes: I) -> Result<Bundle, AutomergeError>
    where
        I: IntoIterator<Item = ChangeHash>,
    {
        self.attestation
            .when_attested(|| Err(crate::signature::error::AttestationError::BundleNotSupported))?;
        Bundle::for_hashes(&self.ops, &self.change_graph, hashes)
    }

    /// Save the entirety of this document in a compact form.
    ///
    /// In an attested document only *published* history is saved, as a
    /// snapshot followed by the signatures chunk proving it; local drafts and
    /// pending incoming groups stay in the live document. The actor table may
    /// include IDs used only by drafts; this is not a metadata-privacy boundary.
    /// See [`Self::save`].
    pub fn save_with_options(&self, options: SaveOptions) -> Vec<u8> {
        self.assert_no_unused_actors(true);
        if self.attestation.is_attested() {
            return self.save_published(options.compress());
        }

        let doc = Document::new(&self.ops, &self.change_graph, options.compress());
        let mut bytes = doc.into_bytes();

        if options.retain_orphans {
            for orphaned in self.staged.iter() {
                bytes.extend(orphaned.raw_bytes());
            }
        }
        bytes
    }

    #[cfg(test)]
    pub fn debug_cmp(&self, other: &Self) {
        self.ops.debug_cmp(&other.ops);
    }

    /// Save the entirety of this document in a compact form.
    ///
    /// Unattested documents produce a plain snapshot. Attested documents
    /// produce a snapshot of the published projection plus one trailing
    /// signatures chunk carrying the complete proof of a published cover
    /// (an empty signatures chunk for an empty document). Unpublished drafts
    /// and pending groups are not saved and remain in the live document; use
    /// [`Self::has_unpublished_changes`] before shutdown. Neither attestation
    /// itself nor the published clock is serialized: load with
    /// [`LoadOptions::attested`] and a local author, and the loader re-derives
    /// publication from the proof. Unattested loaders reject signed bytes.
    pub fn save(&self) -> Vec<u8> {
        self.save_with_options(SaveOptions::default())
    }

    /// Save the document and attempt to load it before returning - slow!
    ///
    /// In an attested document this verifies the published projection with an
    /// attested load, not an unattested one.
    pub fn save_and_verify(&self) -> Result<Vec<u8>, AutomergeError> {
        let bytes = self.save();
        self.verify_saved(&bytes)?;
        Ok(bytes)
    }

    pub(crate) fn verify_saved(&self, bytes: &[u8]) -> Result<(), AutomergeError> {
        match self.get_author() {
            Some(_) if self.attestation.is_attested() => {
                Self::load_with_options(
                    bytes,
                    LoadOptions {
                        author: self.attestation.document_author(),
                        text_encoding: self.text_encoding(),
                        ..LoadOptions::default()
                    },
                )?;
            }
            _ => {
                Self::load(bytes)?;
            }
        }
        Ok(())
    }

    /// Save this document, but don't run it through `DEFLATE` afterwards
    pub fn save_nocompress(&self) -> Vec<u8> {
        self.save_with_options(SaveOptions {
            deflate: false,
            ..Default::default()
        })
    }

    /// Save the changes since the given heads
    ///
    /// The output of this will not be a compressed document format, but a series of individual
    /// changes. This is useful if you know you have only made a small change since the last
    /// [`Self::save()`] and you want to immediately send it somewhere (e.g. you've inserted a
    /// single character in a text object).
    ///
    /// In an attested document the output contains only *published* history,
    /// as complete canonical groups (a change or bundle chunk followed by its
    /// signatures chunk). A group is emitted whole whenever any of its members
    /// lies outside the causal past of `heads`, so already-known members and
    /// proofs may be resent; receivers ignore duplicates. Unpublished drafts
    /// are never emitted.
    pub fn save_after(&self, heads: &[ChangeHash]) -> Vec<u8> {
        if self.attestation.is_attested() {
            let mut groups = self.published_groups(heads);
            // Oldest first so a receiver can apply in one pass.
            groups.reverse();
            return self.encode_published_groups(groups);
        }
        let changes = self.get_changes(heads);
        let mut bytes = vec![];
        for c in changes {
            bytes.extend(c.raw_bytes());
        }
        bytes
    }

    fn encode_published_groups(
        &self,
        groups: Vec<attestation::persistence::PublishedGroup>,
    ) -> Vec<u8> {
        let mut bytes = Vec::new();
        for mut group in groups {
            if group.changes.len() == 1 && group.fragment.head.fragment_level() == 0 {
                bytes.extend_from_slice(&group.changes[0].bytes());
            } else {
                let bundle = Bundle::for_hashes(
                    &self.ops,
                    &self.change_graph,
                    group.fragment.members.iter().copied(),
                )
                .expect("published members are applied");
                bytes.extend_from_slice(bundle.bytes());
            }
            bytes.extend_from_slice(
                storage::signatures::SignaturesChunk::encode(group.signatures).bytes(),
            );
        }
        bytes
    }

    /// Filter the changes down to those that are not transitive dependencies of the heads.
    ///
    /// Thus a graph with these heads has not seen the remaining changes.
    pub(crate) fn filter_changes(
        &self,
        heads: &[ChangeHash],
        changes: &mut BTreeSet<ChangeHash>,
    ) -> Result<(), AutomergeError> {
        let heads = heads
            .iter()
            .filter(|hash| self.has_change(hash))
            .copied()
            .collect::<Vec<_>>();

        self.change_graph.remove_ancestors(changes, &heads);

        Ok(())
    }

    /// Get the last change this actor made to the document.
    pub fn get_last_local_change(&self) -> Option<Change> {
        let actor = self.get_actor_index()?;
        let seq = self.change_graph.seq_for_actor(actor);
        let hash = self.change_graph.get_hash_for_actor_seq(actor, seq).ok()?;
        self.get_change_by_hash(&hash)
    }

    pub(crate) fn clock_range(&self, before: &ViewPoint, after: &ViewPoint) -> ClockRange<'static> {
        ClockRange::between(self.visible_at(before), self.visible_at(after))
    }

    /// The clock a read at `heads` observes: causal(heads) ∩ mask.
    ///
    /// The mask is always the document's *currently derived* one. Use
    /// [`Automerge::visible_at`] when a [`ViewPoint`] may have its own
    /// write-frontier.
    pub(crate) fn causal_clock(&self, heads: &[ChangeHash]) -> Clock {
        self.change_graph.clock_at(heads)
    }

    pub(crate) fn visible(&self, heads: &[ChangeHash]) -> VisibleClock {
        VisibleClock::new(self.change_graph.clock_at(heads), self.mask())
    }

    /// The clock a read at `at` observes: causal(at.heads()) ∩ mask, where the
    /// mask is the one `at` resolves to rather than always the document's.
    ///
    /// A view point that follows the document, or whose write-frontier resolves
    /// to the document's own mask, is exactly [`Automerge::visible`] at its
    /// heads. A view point whose write-frontier differs from the document's
    /// reads under the mask derived from *that* write-frontier, so the view it
    /// describes is stable across later write-frontier changes.
    ///
    /// See [`Automerge::resolve_mask`] for the resolution and its cost.
    pub(crate) fn visible_at(&self, at: &ViewPoint) -> VisibleClock {
        match self.resolve_mask(at) {
            ResolvedMask::Document => self.visible(at.heads()),
            ResolvedMask::Derived(mask) => {
                VisibleClock::new(self.change_graph.clock_at(at.heads()), mask.as_ref())
            }
        }
    }

    /// Resolve the mask that `at` reads under.
    ///
    /// The result will be a [`ResolvedMask::Document`] in the following cases:
    ///
    ///   1. The [`ViewPoint`] does not specify a [`WriteFrontier`],
    ///   2. The [`ViewPoint`] and document's [`WriteFrontier`] are equal
    ///      (`O(authors × heads)` comparison) or,
    ///   3. The newly derived [`Mask`] from the [`ViewPoint`] is equal to the
    ///      document's mask.
    ///
    /// Otherwise, the newly derived [`Mask`] is returned under the
    /// [`ResolvedMask::Derived`] variant.
    ///
    /// Note that the derived [`Mask`] could hide no [`Author`]s, which would
    /// also be equivalent to the document not having a mask. While the results
    /// will be the same, the computation will not use the fast path indexes.
    fn resolve_mask(&self, at: &ViewPoint) -> ResolvedMask {
        match at.write_frontier() {
            None => ResolvedMask::Document,
            Some(frontier) if self.write_frontier == *frontier => ResolvedMask::Document,
            Some(frontier) => {
                let frontier = visibility::FrontierVisibility::new(
                    frontier,
                    &self.change_graph,
                    &self.authors,
                    self.actors(),
                );
                let other = frontier.mask();
                if self.mask() == other {
                    ResolvedMask::Document
                } else {
                    ResolvedMask::Derived(other.cloned())
                }
            }
        }
    }

    /// Similar to [`Automerge::visible`], but the [`SeqClock`] is predefined
    /// rather than calculated from a set of heads.
    fn visible_from(&self, clock: &SeqClock) -> VisibleClock {
        VisibleClock::new(self.change_graph.clock_from_seq_clock(clock), self.mask())
    }

    /// The visible clock at the current heads.
    pub(crate) fn visible_current(&self) -> VisibleClock {
        self.visible(&self.get_heads())
    }

    /// Return a [`ReadAt`] that depends on the provided [`ViewPoint`].
    ///
    /// If `at` is `None` or is at the current set of heads, then a current
    /// read ([`ReadAt::current`]) is returned, carrying the active mask.
    ///
    /// Otherwise, a historical snapshot ([`ReadAt::at`]) is taken at the
    /// provided view point.
    pub(crate) fn read_at(&self, at: Option<&ViewPoint>) -> ReadAt<'_> {
        match at {
            Some(view) => match self.resolve_mask(view) {
                ResolvedMask::Document if self.change_graph.heads_are_current(view.heads()) => {
                    self.read_current()
                }
                ResolvedMask::Document => ReadAt::at(Cow::Owned(self.visible(view.heads()))),
                ResolvedMask::Derived(mask) => ReadAt::at(Cow::Owned(VisibleClock::new(
                    self.change_graph.clock_at(view.heads()),
                    mask.as_ref(),
                ))),
            },
            None => self.read_current(),
        }
    }

    /// Return a [`ReadAt`] for the current state of the document, carrying
    /// the active write-frontier [`Mask`], if any.
    ///
    /// Equivalent to `doc.read_at(None)`.
    pub(crate) fn read_current(&self) -> ReadAt<'_> {
        ReadAt::current(self.mask().map(Cow::Borrowed))
    }

    /// Read at the given [`VisibleClock`], taking the indexed fast path when the
    /// given clock is the current visible clock.
    ///
    /// Use this only for a view that was fully resolved against the committed
    /// document, such as a patch log's observed view. Do not use it while a
    /// transaction is open or for an isolation scope: in both cases the indexes
    /// can include ops that the clock does not, so the fast path would expose
    /// them. Use [`Self::read_scoped`] there instead.
    pub(crate) fn read_visible<'a>(&'a self, v: &'a VisibleClock) -> ReadAt<'a> {
        if *v == self.visible_current() {
            self.read_current()
        } else {
            ReadAt::at(Cow::Borrowed(v))
        }
    }

    /// Read at a caller-held scope, which is always a historical snapshot.
    ///
    /// This is the producer for in-flight-transaction scopes: pending ops are
    /// indexed but absent from the graph heads, and a masked isolated actor's
    /// scope can equal [`Automerge::visible_current`], so the fast paths of
    /// [`Automerge::read_at`] and [`Automerge::read_visible`] must not apply.
    pub(crate) fn read_scoped<'a>(&self, scope: Cow<'a, VisibleClock>) -> ReadAt<'a> {
        ReadAt::at(scope)
    }

    /// Choose an actor for a transaction isolated at the heads `seq_clock` was
    /// built from, without mutating the document.
    ///
    /// Prefers `base_index`, then successive concurrency actors derived from it:
    ///   * [`ChosenIsolatedActor::Existing`] for an actor already in the table
    ///     whose latest change is in the ancestry, or
    ///   * [`ChosenIsolatedActor::Fresh`] for the first derived actor absent from
    ///     the table, which therefore has no changes.
    fn choose_isolation_actor(
        &self,
        base_index: usize,
        seq_clock: &SeqClock,
    ) -> ChosenIsolatedActor {
        if self
            .change_graph
            .is_actor_chain_within(base_index, seq_clock)
        {
            return ChosenIsolatedActor::Existing(base_index);
        }
        let base = self.ops.get_actor(base_index).clone();
        (1..)
            .find_map(|level| {
                let derived = base.with_concurrency(level);
                match self.ops.lookup_actor(&derived) {
                    None => Some(ChosenIsolatedActor::Fresh(derived)),
                    Some(idx) if self.change_graph.is_actor_chain_within(idx, seq_clock) => {
                        Some(ChosenIsolatedActor::Existing(idx))
                    }
                    Some(_) => None,
                }
            })
            .expect("unused concurrency levels are unbounded")
    }

    /// Selects an actor for a transaction isolated at `heads` (see
    /// [`Automerge::choose_isolation_actor`]), returning its next change sequence
    /// number and operation visibility clock.
    ///
    /// For an unmasked actor, adjusts the returned clock to make its new
    /// operations visible within the transaction. For a masked actor, leaves
    /// the clock unchanged so its operations remain hidden.
    pub(crate) fn isolate_actor(&mut self, heads: &[ChangeHash]) -> Isolation {
        // This may widen the actor table, so it must always happen before
        // computing the `seq_clock` below.
        let base_index = self.get_or_create_actor_index();
        let seq_clock = self.change_graph.seq_clock_for_heads(heads);

        let (actor_index, mut clock) = match self.choose_isolation_actor(base_index, &seq_clock) {
            // The actor is already in the actor table, so actor indices are
            // unchanged. Derive the `VisibleClock` from `seq_clock`.
            ChosenIsolatedActor::Existing(idx) => (idx, self.visible_from(&seq_clock)),
            // The actor table is modified by `put_actor`, making `seq_clock`
            // stale. Build a fresh `VisibleClock`.
            ChosenIsolatedActor::Fresh(actor_id) => {
                let idx = self.put_actor(actor_id);
                (idx, self.visible(heads))
            }
        };

        // Preserve masking, including for a fresh actor whose local author
        // already has a write frontier.
        let max_op = self.change_graph.max_op_for_actor(actor_index);
        let masked = self.visibility.hides(&OpId::new(max_op + 1, actor_index))
            || (max_op == 0
                && self.get_author().is_some_and(|a| {
                    self.write_frontier
                        .get_write_frontier_for_author(a)
                        .is_some()
                }));
        if !masked {
            clock.isolate(actor_index);
        }
        let seq = self.change_graph.seq_for_actor(actor_index) + 1;
        Isolation {
            actor_index,
            seq,
            clock,
        }
    }

    /// Add the change to the graph. Returns
    /// [`HistoryUpdate::BoundaryResolved`] if it was a pending write-frontier
    /// boundary; witnessing one updates the stored seq-mask, but never the
    /// visibility [`Mask`] — publishing that is the caller's single
    /// [`Automerge::republish_mask`] step after the op set is consistent.
    pub(crate) fn update_history(&mut self, change: &Change) -> HistoryUpdate {
        let update = History::new(
            &mut self.change_graph,
            &mut self.deps,
            &mut self.authors,
            &self.ops.actors,
            &self.visibility,
            &mut self.attestation,
        )
        .update(change);
        let has_recorded_author = self
            .ops
            .actors
            .lookup(change.actor_id())
            .and_then(|actor| self.authors.get_author_for_actor(actor))
            .is_some();
        if has_recorded_author {
            self.attestation.record_local_change(change.hash());
        }
        update
    }

    /// Ensure `actor` is in the actor table and return its index, shifting
    /// every actor-indexed structure if it had to be inserted.
    pub(crate) fn put_actor(&mut self, actor: ActorId) -> usize {
        ActorMaintenance::new(
            &mut self.ops,
            &mut self.change_graph,
            &mut self.actor,
            &mut self.authors,
            &mut self.visibility,
            &mut self.attestation,
        )
        .insert(actor)
    }

    #[doc(hidden)]
    pub fn import(&self, s: &str) -> Result<(ExId, ObjType), AutomergeError> {
        let obj = self.import_obj(s)?;
        if obj == ExId::Root {
            Ok((ExId::Root, ObjType::Map))
        } else {
            let obj_type = self
                .object_type(&obj)
                .map_err(|_| AutomergeError::InvalidObjId(s.to_owned()))?;
            Ok((obj, obj_type))
        }
    }

    #[doc(hidden)]
    pub fn import_obj(&self, s: &str) -> Result<ExId, AutomergeError> {
        if s == "_root" {
            Ok(ExId::Root)
        } else {
            let n = s
                .find('@')
                .ok_or_else(|| AutomergeError::InvalidObjIdFormat(s.to_owned()))?;
            let counter = s[0..n]
                .parse()
                .map_err(|_| AutomergeError::InvalidObjIdFormat(s.to_owned()))?;
            let actor = ActorId::from(hex::decode(&s[(n + 1)..]).unwrap());
            let actor = self
                .ops
                .lookup_actor(&actor)
                .ok_or_else(|| AutomergeError::InvalidObjId(s.to_owned()))?;
            let obj = ExId::Id(counter, self.ops.get_actor(actor).clone(), actor);
            Ok(obj)
        }
    }

    pub fn dump(&self) {
        /*
                log!(
                    "  {:12} {:3} {:12} {:12} {:12} {:12} {:12}",
                    "id",
                    "ins",
                    "obj",
                    "key",
                    "value",
                    "pred",
                    "succ"
                );
        */
        self.ops.dump();
        /*
                for op in self.ops.iter() {
                    let id = self.to_short_string(op.id);
                    let obj = self.to_short_string(op.obj);
                    let key = match op.key {
                        KeyRef::Map(n) => n.to_owned(),
                        KeyRef::Seq(n) => self.to_short_string(n),
                    };
                    let value: String = match op.op_type() {
                        OpType::Put(value) => format!("{}", value),
                        OpType::Make(obj) => format!("make({})", obj),
                        OpType::Increment(obj) => format!("inc({})", obj),
                        OpType::Delete => format!("del{}", 0),
                        OpType::MarkBegin(_, MarkData { name, value }) => {
                            format!("mark({},{})", name, value)
                        }
                        OpType::MarkEnd(_) => "/mark".to_string(),
                    };
                    //let pred: Vec<_> = op.pred().map(|id| self.to_short_string(id)).collect();
                    let succ: Vec<_> = op.succ().map(|id| self.to_short_string(id)).collect();
                    let insert = match op.insert {
                        true => "t",
                        false => "f",
                    };
                    log!(
                        //"  {:12} {:3} {:12} {:12} {:12} {:12?} {:12?}",
                        "  {:12} {:3} {:12} {:12} {:12} {:12?}",
                        id,
                        insert,
                        obj,
                        key,
                        value,
                        //pred,
                        succ
                    );
                }
        */
    }

    /// Create patches representing the change in the current state of the document between the
    /// `before` and `after` view points.  If the arguments are reverse it will observe the same
    /// changes in the opposite order.
    pub fn diff(&self, before: impl Into<ViewPoint>, after: impl Into<ViewPoint>) -> Vec<Patch> {
        let before = before.into();
        let after = after.into();
        let clock = self.clock_range(&before, &after);
        let mut patch_log = PatchLog::active();
        patch_log
            .record(
                self,
                |events| {
                    DiffIter::log(self, ObjMeta::root(), clock, events, true);
                },
                |d| d.visible_at(&after),
            )
            .expect("a fresh patch log belongs to any document");
        patch_log.make_patches(self)
    }

    /// Create patches representing the change in the current state of an object
    /// in the document between the `before` and `after` view points. If
    /// the arguments are reverse it will observe the same changes in the
    /// opposite order.
    ///
    /// # Arguments
    ///
    /// * `obj` - The object to start the diff at.
    /// * `before` - a [`ViewPoint`] (e.g. from [`Self::view_point()`]) at the
    ///   beginning point in the documents history
    /// * `after` - a [`ViewPoint`] at the ending point in the documents history.
    /// * `recursive` - if false, do not also diff child objects
    ///
    /// Note: `before` and `after` do not have to be chronological.
    /// Document state can move backward.
    pub fn diff_obj(
        &self,
        obj: &ExId,
        before: impl Into<ViewPoint>,
        after: impl Into<ViewPoint>,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        let obj = self.exid_to_obj(obj.as_ref())?;
        let before = before.into();
        let after = after.into();
        let clock = self.clock_range(&before, &after);
        let mut patch_log = PatchLog::active();
        patch_log
            .record(
                self,
                |events| {
                    DiffIter::log(self, obj, clock, events, recursive);
                },
                |d| d.visible_at(&after),
            )
            .expect("a fresh patch log belongs to any document");
        Ok(patch_log.make_patches(self))
    }

    /// EXPERIMENTAL: Return the fragments covering the document history at
    /// the given levels, ordered oldest to newest.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments<R: RangeBounds<usize>>(&self, levels: R) -> Vec<Fragment> {
        // these produce fragments newest to oldest
        let mut fragments = self
            .attestation
            .fragments(&self.change_graph, &self.authors, levels);
        // but we want to return them oldest to newest
        fragments.reverse();
        fragments
    }

    /// EXPERIMENTAL: Return the fragments covering changes published since
    /// `heads` at the given levels, ordered oldest to newest.
    ///
    /// In an attested document this selects from the published cover only
    /// (excluding unpublished drafts and ready-but-unpublished fragments); pass
    /// heads obtained from [`Self::published_heads`]. A covering fragment is
    /// included whole whenever any of its members lies outside the causal past
    /// of `heads`. In an unattested document all applied changes are treated as
    /// published.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_since<R: RangeBounds<usize>>(
        &self,
        heads: &[ChangeHash],
        levels: R,
    ) -> Vec<Fragment> {
        let mut fragments =
            self.attestation
                .fragments_since(&self.change_graph, &self.authors, heads, levels);
        fragments.reverse();
        fragments
    }

    /// EXPERIMENTAL: Return the fragment with the given head hash, if any.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn get_fragment(&self, head: ChangeHash) -> Option<Fragment> {
        self.attestation
            .get_fragment(&self.change_graph, &self.authors, head)
    }

    /// EXPERIMENTAL: Encode each fragment as bytes, either as a single change
    /// (level-0 fragments with one member) or as a bundle.
    /// In an attested document, each content chunk is immediately followed by its complete
    /// signature chunk; noncanonical descriptors or fragments lacking proof are
    /// omitted rather than emitted without signatures.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn bundle_fragments<I: IntoIterator<Item = Fragment>>(&self, fragments: I) -> Vec<Vec<u8>> {
        fragments
            .into_iter()
            .filter_map(|f| {
                let proof = match &self.attestation {
                    AttestationState::Unattested { .. } => None,
                    AttestationState::Attested(attested) => {
                        Some(attested.fragment_proof(&self.change_graph, &self.authors, &f)?)
                    }
                };
                let mut bytes = if f.head.fragment_level() == 0 && f.members.len() == 1 {
                    self.get_change_by_hash(&f.head)?.bytes().to_vec()
                } else {
                    // The proof (if any) is appended below; encode the bare
                    // chunk rather than going through the public `bundle`.
                    Bundle::for_hashes(&self.ops, &self.change_graph, f.members)
                        .ok()?
                        .bytes()
                        .to_vec()
                };
                if let Some(proof) = proof {
                    bytes.extend_from_slice(proof.bytes());
                }
                Some(bytes)
            })
            .collect()
    }

    /// Get the heads of this document.
    pub fn get_heads(&self) -> Vec<ChangeHash> {
        let mut deps: Vec<_> = self.deps.iter().copied().collect();
        deps.sort_unstable();
        deps
    }

    /// The [`ViewPoint`] of the current state of this document.
    ///
    /// The view point describes the document's current heads and
    /// write-frontier.
    ///
    /// This provides a way to snapshot the document before later changes. That
    /// is, if the document undergoes further changes, the previous state could
    /// be read again by using the view point.
    pub fn view_point(&self) -> ViewPoint {
        ViewPoint::new(self.get_heads()).with_write_frontier(self.write_frontier())
    }

    /// The construction of a [`ViewPoint`] via [`ViewPoint::new`] and
    /// `ViewPoint::from(heads)` will result in a [`ViewPoint`] that does not
    /// set a write-frontier, and follows the current write-frontier of the
    /// document, at any point in time.
    ///
    /// This method takes a [`ViewPoint`] and sets the write-frontier of the
    /// current document, effectively pinning the write-frontier to this point
    /// in time.
    ///
    /// If the [`ViewPoint`] already has a write-frontier, then [`ViewPoint`] is
    /// returned unchanged.
    pub fn view_at(&self, at: impl Into<ViewPoint>) -> ViewPoint {
        let at = at.into();
        at.or_write_frontier(|| self.write_frontier())
    }

    /// Get every applied change that is not a transitive dependency of
    /// `have_deps`.
    ///
    /// This is an *inspector*: it returns raw applied history, including
    /// unpublished drafts in an attested document, and carries no proof.
    /// Raw changes are not authenticated transport and are rejected by an
    /// attested receiver; transfer published history with
    /// [`Self::save`]/[`Self::save_after`], [`Self::merge`] or
    /// [`Self::bundle_fragments`] instead.
    pub fn get_changes(&self, have_deps: &[ChangeHash]) -> Vec<Change> {
        ChangeCollector::exclude_hashes(&self.ops, &self.change_graph, have_deps)
    }

    pub fn get_changes_meta(&self, have_deps: &[ChangeHash]) -> Vec<ChangeMetadata<'_>> {
        ChangeCollector::exclude_hashes_meta(
            &self.ops,
            &self.change_graph,
            &self.authors,
            have_deps,
        )
    }

    pub fn get_change_meta_by_hash(&self, hash: &ChangeHash) -> Option<ChangeMetadata<'_>> {
        ChangeCollector::meta_for_hashes(&self.ops, &self.change_graph, &self.authors, [*hash])
            .ok()?
            .pop()
    }

    /// Get changes in `other` that are not in `self`
    pub fn get_changes_added(&self, other: &Self) -> Vec<Change> {
        // Depth-first traversal from the heads through the dependency graph,
        // until we reach a change that is already present in other
        let mut stack: Vec<_> = other.get_heads();
        tracing::trace!(their_heads=?stack, "finding changes to merge");
        let mut seen_hashes = HashSet::new();
        let mut added_change_hashes = Vec::new();
        while let Some(hash) = stack.pop() {
            if !seen_hashes.contains(&hash) && !self.has_change(&hash) {
                seen_hashes.insert(hash);
                added_change_hashes.push(hash);
                stack.extend(other.change_graph.deps(&hash));
            }
        }
        // Return those changes in the reverse of the order in which the depth-first search
        // found them. This is not necessarily a topological sort, but should usually be close.
        added_change_hashes.reverse();

        // safe to unwrap here b/c added_changes all came from the change_graph
        other.get_changes_by_hashes(added_change_hashes).unwrap()
    }

    /// Get the hash of the change that contains the given `opid`.
    ///
    /// Returns [`None`] if the `opid`:
    /// - is the root object id
    /// - does not exist in this document
    pub fn hash_for_opid(&self, exid: &ExId) -> Option<ChangeHash> {
        match exid {
            ExId::Root => None,
            ExId::Id(..) => {
                let opid = self.exid_to_opid(exid).ok()?;
                self.change_graph.opid_to_hash(opid)
            }
        }
    }

    fn calculate_marks(&self, obj: &ExId, read: ReadAt<'_>) -> Result<Vec<Mark>, AutomergeError> {
        let obj = self.exid_to_obj(obj.as_ref())?;

        let Some(seq_type) = obj.typ.as_sequence_type() else {
            // Really we should return an error here but we don't in order to stay
            // compatibile with older implementations
            return Ok(Vec::new());
        };

        // present-time text marks come straight from the mark and text
        // indexes — no op materialization (the text index carries text
        // widths, so lists still take the walk below)
        if read.historical().is_none() && seq_type == SequenceType::Text {
            let fast = self.ops().calculate_marks_fast(&obj.id);
            #[cfg(feature = "slow_path_assertions")]
            {
                let slow = self.calculate_marks_slow(&obj, read.borrow(), seq_type);
                assert_eq!(fast, slow, "indexed marks != walked marks");
            }
            return Ok(fast);
        }

        Ok(self.calculate_marks_slow(&obj, read, seq_type))
    }

    fn calculate_marks_slow(
        &self,
        obj: &crate::types::ObjMeta,
        read: ReadAt<'_>,
        seq_type: SequenceType,
    ) -> Vec<Mark> {
        let mut top_ops = self.ops().top_ops(&obj.id, read).marks();

        let mut index = 0;
        let mut acc = MarkAccumulator::default();
        let mut last_marks = None;
        let mut mark_len = 0;
        let mut mark_index = 0;
        while let Some(o) = top_ops.next() {
            let marks = top_ops.get_marks();
            let len = o.width(seq_type, self.text_encoding());
            if last_marks.as_ref() != marks {
                match last_marks.as_ref() {
                    Some(m) if mark_len > 0 => acc.add(mark_index, mark_len, m),
                    _ => (),
                }
                last_marks = marks.cloned();
                mark_index = index;
                mark_len = 0;
            }
            mark_len += len;
            index += len;
        }
        match last_marks.as_ref() {
            Some(m) if mark_len > 0 => acc.add(mark_index, mark_len, m),
            _ => (),
        }
        acc.into_iter_no_unmark().collect()
    }

    /// Materialise the whole document at the given [`ViewPoint`], or the
    /// current state when `at` is `None`.
    pub fn hydrate(&self, at: Option<ViewPoint>) -> hydrate::Value {
        let read = self.read_at(at.as_ref());
        self.hydrate_map(&ObjId::root(), &read)
    }

    /// Test oracle: the current view materialised through the filtered
    /// (non-indexed) path. Never use for production reads.
    ///
    /// `read_at(Some(heads))` collapses to the indexed `ReadAt::Current`
    /// when `heads` are current, so tests cannot force the filtered path
    /// through heads; this method reads under `ReadAt::At` explicitly.
    #[doc(hidden)]
    pub fn read_forced_slow_hydrate(&self) -> hydrate::Value {
        self.hydrate_map(
            &ObjId::root(),
            &ReadAt::at(Cow::Owned(self.visible_current())),
        )
    }

    pub(crate) fn hydrate_obj_for(
        &self,
        obj: &crate::ObjId,
        read: ReadAt<'_>,
    ) -> Result<hydrate::Value, AutomergeError> {
        let obj = self.exid_to_obj(obj)?;
        Ok(match obj.typ {
            ObjType::Map | ObjType::Table => self.hydrate_map(&obj.id, &read),
            ObjType::List => self.hydrate_list(&obj.id, &read),
            ObjType::Text => self.hydrate_text(&obj.id, &read),
        })
    }

    pub(crate) fn parents_for<'a>(
        &'a self,
        obj: &ExId,
        read: ReadAt<'a>,
    ) -> Result<Parents<'a>, AutomergeError> {
        let obj = self.exid_to_obj(obj)?;
        // FIXME - now that we have blocks a correct text_rep is relevent
        Ok(self.ops.parents(obj.id, read))
    }

    pub(crate) fn keys_for(&self, obj: &ExId, read: ReadAt<'_>) -> Keys<'_> {
        self.exid_to_obj(obj)
            .ok()
            .map(|obj| self.ops.keys(&obj.id, read))
            .unwrap_or_default()
    }

    pub(crate) fn iter_for<'a>(&'a self, obj: &ExId, read: ReadAt<'a>) -> DocIter<'a> {
        self.exid_to_obj(obj)
            .ok()
            .map(|obj| DocIter::new(self, obj, read))
            .unwrap_or_else(|| DocIter::empty(self.text_encoding()))
    }

    pub(crate) fn map_range_for<'a, R: RangeBounds<String> + 'a>(
        &'a self,
        obj: &ExId,
        range: R,
        read: ReadAt<'a>,
    ) -> MapRange<'a> {
        self.exid_to_obj(obj)
            .ok()
            .map(|obj| self.ops.map_range(&obj.id, range, read))
            .unwrap_or_else(MapRange::empty)
    }

    pub(crate) fn list_range_for<'a, R: RangeBounds<usize>>(
        &'a self,
        obj: &ExId,
        range: R,
        read: ReadAt<'a>,
    ) -> ListRange<'a> {
        self.exid_to_obj(obj)
            .ok()
            .map(|obj| self.ops.list_range(&obj.id, range, read))
            .unwrap_or_else(ListRange::empty)
    }

    pub(crate) fn values_for(&self, obj: &ExId, read: ReadAt<'_>) -> Values<'_> {
        self.exid_to_obj(obj)
            .ok()
            .map(|obj| Values::new(&self.ops, self.ops.top_ops(&obj.id, read.borrow())))
            .unwrap_or_default()
    }

    pub(crate) fn length_for(&self, obj: &ExId, read: ReadAt<'_>) -> usize {
        // FIXME - is doc.length() for a text always the string length?
        self.exid_to_obj(obj)
            .map(|obj| self.ops.seq_length(&obj.id, self.text_encoding(), &read))
            .unwrap_or(0)
    }

    pub(crate) fn text_for(&self, obj: &ExId, read: ReadAt<'_>) -> Result<String, AutomergeError> {
        let obj = self.exid_to_obj(obj)?;
        Ok(self.ops.text(&obj.id, read))
    }

    pub(crate) fn spans_for<'a>(
        &'a self,
        obj: &ExId,
        read: ReadAt<'a>,
    ) -> Result<Spans<'a>, AutomergeError> {
        let obj = self.exid_to_obj(obj)?;
        Ok(Spans::new(self.ops.spans(&obj.id, read)))
    }

    pub(crate) fn get_cursor_for(
        &self,
        obj: &ExId,
        position: CursorPosition,
        read: ReadAt<'_>,
        move_cursor: MoveCursor,
    ) -> Result<Cursor, AutomergeError> {
        let obj = self.exid_to_obj(obj)?;
        let Some(seq_type) = obj.typ.as_sequence_type() else {
            return Err(AutomergeError::InvalidOp(obj.typ));
        };
        match position {
            CursorPosition::Start => Ok(Cursor::Start),
            CursorPosition::End => Ok(Cursor::End),
            CursorPosition::Index(i) => {
                let found = self.ops.seek_ops_by_index(&obj.id, i, seq_type, &read);

                if let Some(op) = found.ops.last() {
                    Ok(Cursor::Op(OpCursor::new(op.id, &self.ops, move_cursor)))
                } else {
                    Err(AutomergeError::InvalidIndex(i))
                }
            }
        }
    }

    pub(crate) fn get_cursor_position_for(
        &self,
        obj: &ExId,
        cursor: &Cursor,
        read: ReadAt<'_>,
    ) -> Result<usize, AutomergeError> {
        match cursor {
            Cursor::Start => Ok(0),
            Cursor::End => Ok(self.length_for(obj, read)),
            Cursor::Op(op) => {
                let obj_meta = self.exid_to_obj(obj)?;

                let Some(seq_type) = obj_meta.typ.as_sequence_type() else {
                    return Err(AutomergeError::InvalidCursor(cursor.clone()));
                };

                let opid = self.op_cursor_to_opid(op, read.historical_slow())?;

                let found = self
                    .ops
                    .seek_list_opid(&obj_meta.id, opid, seq_type, &read)
                    .ok_or_else(|| AutomergeError::InvalidCursor(cursor.clone()))?;

                match op.move_cursor {
                    // `MoveCursor::After` mimics the original behavior of cursors.
                    //
                    // The original behavior was to just return the `FoundOpId::index` found by
                    // `OpSetInternal::seek_list_opid()`.
                    //
                    // This index always corresponds to the:
                    // - index of the item itself (if it's visible at `clock`)
                    // - next index of visible item that **was also visible at the time of cursor creation**
                    //   (if the item is not visible at `clock`).
                    // - or `sequence.length` if none of the next items are visible at `clock`.
                    MoveCursor::After => Ok(found.index),
                    MoveCursor::Before => {
                        // `MoveCursor::Before` behaves like `MoveCursor::After` but in the opposite direction:
                        //
                        // - if the item is visible at `clock`, just return its index
                        // - if the item isn't visible at `clock`, find the index of the **previous** item
                        //   that's visible at `clock` that was also visible at the time of cursor creation.
                        // - if none of the previous items are visible (or the index of the original item is 0),
                        //   our index is `0`.
                        if found.visible || found.index == 0 {
                            Ok(found.index)
                        } else {
                            // FIXME: this should probably be an `OpSet` query
                            // also this implementation is likely very inefficient

                            // current implementation walks upwards through `key` of op pointed to by cursor
                            // and checks if `key` is visible by using `seek_list_opid()`.

                            let mut key = found
                                .op.key.elemid()
                                .expect("failed to retrieve initial cursor op key for MoveCursor::Before")
                                .0;

                            loop {
                                let f = self.ops.seek_list_opid(&obj_meta.id, key, seq_type, &read);

                                match f {
                                    Some(f) => {
                                        if f.visible {
                                            return Ok(f.index);
                                        }

                                        key = f
                                            .op
                                            .key
                                            .elemid()
                                            .expect(
                                                "failed to retrieve op key in MoveCursor::Before",
                                            )
                                            .0;
                                    }
                                    // reached when we've gone before the beginning of the sequence
                                    None => break Ok(0),
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn marks_for(
        &self,
        obj: &ExId,
        read: ReadAt<'_>,
    ) -> Result<Vec<Mark>, AutomergeError> {
        self.calculate_marks(obj, read)
    }

    pub(crate) fn get_for(
        &self,
        obj: &ExId,
        prop: Prop,
        read: ReadAt<'_>,
    ) -> Result<Option<(Value<'_>, ExId)>, AutomergeError> {
        let obj = self.exid_to_obj(obj)?;
        let op = match (obj.typ, prop) {
            (ObjType::Map | ObjType::Table, Prop::Map(key)) => self
                .ops
                .seek_ops_by_map_key(&obj.id, &key, &read)
                .ops
                .into_iter()
                .next_back()
                .map(|op| op.tagged_value(self.ops())),
            (ObjType::List | ObjType::Text, Prop::Seq(i)) => {
                let seq_type = obj
                    .typ
                    .as_sequence_type()
                    .expect("list and text must have a sequence type");
                self.ops
                    .seek_ops_by_index(&obj.id, i, seq_type, &read)
                    .ops
                    .into_iter()
                    .next_back()
                    .map(|op| op.tagged_value(self.ops()))
            }
            _ => return Err(AutomergeError::InvalidOp(obj.typ)),
        };
        Ok(op)
    }

    pub(crate) fn get_all_for<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
        read: ReadAt<'_>,
    ) -> Result<Vec<(Value<'_>, ExId)>, AutomergeError> {
        let prop = prop.into();
        let obj = self.exid_to_obj(obj.as_ref())?;
        let values = match (obj.typ, prop) {
            (ObjType::Map | ObjType::Table, Prop::Map(key)) => self
                .ops
                .seek_ops_by_map_key(&obj.id, &key, &read)
                .ops
                .into_iter()
                .map(|op| op.tagged_value(self.ops()))
                .collect::<Vec<_>>(),
            (ObjType::List | ObjType::Text, Prop::Seq(i)) => {
                let seq_type = obj
                    .typ
                    .as_sequence_type()
                    .expect("list and text must have a sequence type");
                self.ops
                    .seek_ops_by_index(&obj.id, i, seq_type, &read)
                    .ops
                    .into_iter()
                    .map(|op| op.tagged_value(self.ops()))
                    .collect::<Vec<_>>()
            }
            _ => return Err(AutomergeError::InvalidOp(obj.typ)),
        };
        // this is a test to make sure opid and exid are always sorting the same way
        assert_eq!(
            values.iter().map(|v| &v.1).collect::<Vec<_>>(),
            values.iter().map(|v| &v.1).sorted().collect::<Vec<_>>()
        );
        Ok(values)
    }

    pub(crate) fn get_marks_for<O: AsRef<ExId>>(
        &self,
        obj: O,
        index: usize,
        read: ReadAt<'_>,
    ) -> Result<MarkSet, AutomergeError> {
        let obj = self.exid_to_obj(obj.as_ref())?;

        if read.historical().is_none() && obj.typ == ObjType::Text {
            let fast = self.ops().get_marks_fast(&obj.id, index);
            #[cfg(feature = "slow_path_assertions")]
            {
                let slow = self.get_marks_slow(&obj, index, read);
                assert_eq!(fast, slow, "indexed marks != walked marks");
            }
            return Ok(fast);
        }

        Ok(self.get_marks_slow(&obj, index, read))
    }

    fn get_marks_slow(
        &self,
        obj: &crate::types::ObjMeta,
        index: usize,
        read: ReadAt<'_>,
    ) -> MarkSet {
        let Some(seq_type) = obj.typ.as_sequence_type() else {
            return MarkSet::default();
        };
        let mut iter = self.ops.top_ops(&obj.id, read).marks();
        let mut pos = 0;
        while let Some(op) = iter.next() {
            pos += op.width(seq_type, self.text_encoding());
            if pos > index {
                return match iter.get_marks() {
                    Some(arc) => arc.as_ref().clone().without_unmarks(),
                    None => MarkSet::default(),
                };
            }
        }
        MarkSet::default()
    }

    fn convert_scalar_strings_to_text(&mut self) -> Result<(), AutomergeError> {
        struct Conversion {
            obj_id: ExId,
            prop: Prop,
            text: smol_str::SmolStr,
        }
        let mut to_convert = Vec::new();
        for (obj, ops) in self.ops.iter_objs() {
            match obj.typ {
                ObjType::Map | ObjType::List => {
                    for op in ops.visible_slow(None) {
                        //if !op.visible() {
                        //    continue;
                        //}
                        if let OpType::Put(ScalarValue::Str(s)) = op.op_type() {
                            let prop = match op.key {
                                KeyRef::Map(prop) => Prop::Map(prop.into()),
                                KeyRef::Seq(_) => {
                                    let Some(found) = self.ops.seek_list_opid(
                                        &obj.id,
                                        op.id,
                                        SequenceType::List,
                                        &self.read_current(),
                                    ) else {
                                        continue;
                                    };
                                    Prop::Seq(found.index)
                                }
                            };
                            to_convert.push(Conversion {
                                obj_id: self.ops.id_to_exid(obj.id.0),
                                prop,
                                text: smol_str::SmolStr::from(s),
                            })
                        }
                    }
                }
                _ => {}
            }
        }

        if !to_convert.is_empty() {
            let mut tx = self.transaction();
            for Conversion { obj_id, prop, text } in to_convert {
                let text_id = tx.put_object(obj_id, prop, ObjType::Text)?;
                tx.splice_text(&text_id, 0, 0, &text)?;
            }
            tx.commit();
        }

        Ok(())
    }

    /// Whether the peer represented by `other` has all the changes we have
    pub fn has_our_changes(&self, other: &crate::sync::State) -> bool {
        other.shared_heads == self.get_heads()
    }

    pub(crate) fn has_change(&self, head: &ChangeHash) -> bool {
        self.change_graph.has_change(head)
    }

    /// The first hash on each path back from `start` which is neither applied nor queued,
    /// traversing through the dependencies of queued changes on the way.
    pub(crate) fn missing_deps_from(
        &self,
        start: impl Iterator<Item = ChangeHash>,
    ) -> Vec<ChangeHash> {
        let queued_changes = self
            .staged
            .iter()
            .chain(self.attestation.queued_changes())
            .map(|change| (change.hash(), change))
            .collect::<HashMap<_, _>>();

        let mut missing = HashSet::new();
        let mut seen = HashSet::new();
        let mut stack = start.collect::<Vec<_>>();

        while let Some(hash) = stack.pop() {
            if self.has_change(&hash) || !seen.insert(hash) {
                continue;
            }

            if let Some(change) = queued_changes.get(&hash) {
                stack.extend(change.deps().iter().copied());
            } else {
                missing.insert(hash);
            }
        }

        let mut missing = missing.into_iter().collect::<Vec<_>>();
        missing.sort();
        missing
    }

    pub fn text_encoding(&self) -> TextEncoding {
        self.ops.text_encoding
    }
}

impl ReadDoc for Automerge {
    fn parents<O: AsRef<ExId>>(&self, obj: O) -> Result<Parents<'_>, AutomergeError> {
        self.parents_for(obj.as_ref(), self.read_current())
    }

    fn parents_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Parents<'_>, AutomergeError> {
        self.parents_for(obj.as_ref(), self.read_at(Some(&at.into())))
    }

    fn keys<O: AsRef<ExId>>(&self, obj: O) -> Keys<'_> {
        self.keys_for(obj.as_ref(), self.read_current())
    }

    fn keys_at<O: AsRef<ExId>>(&self, obj: O, at: impl Into<ViewPoint>) -> Keys<'_> {
        self.keys_for(obj.as_ref(), self.read_at(Some(&at.into())))
    }

    fn iter_at<O: AsRef<ExId>>(&self, obj: O, at: Option<ViewPoint>) -> DocIter<'_> {
        //let obj = self.exid_to_obj(obj.as_ref()).unwrap();
        self.iter_for(obj.as_ref(), self.read_at(at.as_ref()))
    }

    fn map_range<'a, O: AsRef<ExId>, R: RangeBounds<String> + 'a>(
        &'a self,
        obj: O,
        range: R,
    ) -> MapRange<'a> {
        self.map_range_for(obj.as_ref(), range, self.read_current())
    }

    fn map_range_at<'a, O: AsRef<ExId>, R: RangeBounds<String> + 'a>(
        &'a self,
        obj: O,
        range: R,
        at: impl Into<ViewPoint>,
    ) -> MapRange<'a> {
        self.map_range_for(obj.as_ref(), range, self.read_at(Some(&at.into())))
    }

    fn list_range<O: AsRef<ExId>, R: RangeBounds<usize>>(&self, obj: O, range: R) -> ListRange<'_> {
        self.list_range_for(obj.as_ref(), range, self.read_current())
    }

    fn list_range_at<O: AsRef<ExId>, R: RangeBounds<usize>>(
        &self,
        obj: O,
        range: R,
        at: impl Into<ViewPoint>,
    ) -> ListRange<'_> {
        self.list_range_for(obj.as_ref(), range, self.read_at(Some(&at.into())))
    }

    fn values<O: AsRef<ExId>>(&self, obj: O) -> Values<'_> {
        self.values_for(obj.as_ref(), self.read_current())
    }

    fn values_at<O: AsRef<ExId>>(&self, obj: O, at: impl Into<ViewPoint>) -> Values<'_> {
        self.values_for(obj.as_ref(), self.read_at(Some(&at.into())))
    }

    fn length<O: AsRef<ExId>>(&self, obj: O) -> usize {
        self.length_for(obj.as_ref(), self.read_current())
    }

    fn length_at<O: AsRef<ExId>>(&self, obj: O, at: impl Into<ViewPoint>) -> usize {
        self.length_for(obj.as_ref(), self.read_at(Some(&at.into())))
    }

    fn text<O: AsRef<ExId>>(&self, obj: O) -> Result<String, AutomergeError> {
        self.text_for(obj.as_ref(), self.read_current())
    }

    fn spans<O: AsRef<ExId>>(&self, obj: O) -> Result<Spans<'_>, AutomergeError> {
        self.spans_for(obj.as_ref(), self.read_current())
    }

    fn spans_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Spans<'_>, AutomergeError> {
        self.spans_for(obj.as_ref(), self.read_at(Some(&at.into())))
    }

    fn get_cursor<O: AsRef<ExId>, I: Into<CursorPosition>>(
        &self,
        obj: O,
        position: I,
        at: Option<ViewPoint>,
    ) -> Result<Cursor, AutomergeError> {
        self.get_cursor_for(
            obj.as_ref(),
            position.into(),
            self.read_at(at.as_ref()),
            MoveCursor::After,
        )
    }

    fn get_cursor_moving<O: AsRef<ExId>, I: Into<CursorPosition>>(
        &self,
        obj: O,
        position: I,
        at: Option<ViewPoint>,
        move_cursor: MoveCursor,
    ) -> Result<Cursor, AutomergeError> {
        self.get_cursor_for(
            obj.as_ref(),
            position.into(),
            self.read_at(at.as_ref()),
            move_cursor,
        )
    }

    fn get_cursor_position<O: AsRef<ExId>>(
        &self,
        obj: O,
        cursor: &Cursor,
        at: Option<ViewPoint>,
    ) -> Result<usize, AutomergeError> {
        self.get_cursor_position_for(obj.as_ref(), cursor, self.read_at(at.as_ref()))
    }

    fn text_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<String, AutomergeError> {
        self.text_for(obj.as_ref(), self.read_at(Some(&at.into())))
    }

    fn marks<O: AsRef<ExId>>(&self, obj: O) -> Result<Vec<Mark>, AutomergeError> {
        self.marks_for(obj.as_ref(), self.read_current())
    }

    fn marks_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Vec<Mark>, AutomergeError> {
        self.marks_for(obj.as_ref(), self.read_at(Some(&at.into())))
    }

    fn hydrate<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: Option<ViewPoint>,
    ) -> Result<hydrate::Value, AutomergeError> {
        let obj = self.exid_to_obj(obj.as_ref())?;
        let read = self.read_at(at.as_ref());
        Ok(match obj.typ {
            ObjType::List => self.hydrate_list(&obj.id, &read),
            ObjType::Text => self.hydrate_text(&obj.id, &read),
            _ => self.hydrate_map(&obj.id, &read),
        })
    }

    fn get_marks<O: AsRef<ExId>>(
        &self,
        obj: O,
        index: usize,
        at: Option<ViewPoint>,
    ) -> Result<MarkSet, AutomergeError> {
        self.get_marks_for(obj.as_ref(), index, self.read_at(at.as_ref()))
    }

    fn get<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
    ) -> Result<Option<(Value<'_>, ExId)>, AutomergeError> {
        self.get_for(obj.as_ref(), prop.into(), self.read_current())
    }

    fn get_at<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
        at: impl Into<ViewPoint>,
    ) -> Result<Option<(Value<'_>, ExId)>, AutomergeError> {
        self.get_for(obj.as_ref(), prop.into(), self.read_at(Some(&at.into())))
    }

    fn get_all<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
    ) -> Result<Vec<(Value<'_>, ExId)>, AutomergeError> {
        self.get_all_for(obj.as_ref(), prop.into(), self.read_current())
    }

    fn get_all_at<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
        at: impl Into<ViewPoint>,
    ) -> Result<Vec<(Value<'_>, ExId)>, AutomergeError> {
        self.get_all_for(obj.as_ref(), prop.into(), self.read_at(Some(&at.into())))
    }

    fn object_type<O: AsRef<ExId>>(&self, obj: O) -> Result<ObjType, AutomergeError> {
        let obj = obj.as_ref();
        let opid = self.exid_to_opid(obj)?;
        let typ = self.ops.object_type(&ObjId(opid));
        typ.ok_or_else(|| AutomergeError::InvalidObjId(obj.to_string()))
    }

    fn get_missing_deps(&self, heads: &[ChangeHash]) -> Vec<ChangeHash> {
        let queued = self
            .staged
            .iter()
            .chain(self.attestation.queued_changes())
            .map(|change| change.hash());
        self.missing_deps_from(queued.chain(heads.iter().copied()))
    }

    fn get_change_by_hash(&self, hash: &ChangeHash) -> Option<Change> {
        ChangeCollector::for_hashes(&self.ops, &self.change_graph, [*hash])
            .ok()?
            .pop()
    }

    fn stats(&self) -> crate::read::Stats {
        let num_changes = self.change_graph.len() as u64;
        let num_ops = self.ops.len() as u64;
        let num_actors = self.ops.actors.len() as u64;
        let cargo_package_name = env!("CARGO_PKG_NAME");
        let cargo_package_version = env!("CARGO_PKG_VERSION");
        let rustc_version = env!("CARGO_PKG_RUST_VERSION");
        crate::read::Stats {
            num_changes,
            num_ops,
            num_actors,
            cargo_package_name,
            cargo_package_version,
            rustc_version,
        }
    }

    fn text_encoding(&self) -> TextEncoding {
        self.ops.text_encoding
    }
}

impl Default for Automerge {
    fn default() -> Self {
        Self::new()
    }
}

/// Options to pass to [`Automerge::save_with_options()`] and [`crate::AutoCommit::save_with_options()`]
#[derive(Debug)]
pub struct SaveOptions {
    /// Whether to apply DEFLATE compression to the RLE encoded columns in the document
    pub deflate: bool,
    /// Whether to save changes which we do not have the dependencies for
    pub retain_orphans: bool,
}

impl SaveOptions {
    fn compress(&self) -> CompressConfig {
        if self.deflate {
            CompressConfig::Threshold(change::DEFLATE_MIN_SIZE)
        } else {
            CompressConfig::None
        }
    }
}

impl std::default::Default for SaveOptions {
    fn default() -> Self {
        Self {
            deflate: true,
            retain_orphans: true,
        }
    }
}

#[derive(Debug)]
pub(crate) struct Isolation {
    actor_index: usize,
    seq: u64,
    clock: VisibleClock,
}

/// The mask a [`ViewPoint`] reads under, as resolved by
/// [`Automerge::resolve_mask`].
///
/// [`ResolvedMask::Document`] is the assertion that reading `at` is
/// indistinguishable from reading under the document's own mask. It is what
/// licenses the op-set index fast path in [`Automerge::read_at`], so it must
/// only be produced when the masks genuinely agree — either because the view
/// point follows the document, because its write-frontier equals the document's,
/// or because its derived mask compared equal.
#[derive(Debug)]
enum ResolvedMask {
    /// Read under the document's mask.
    Document,
    /// Read under this mask, derived from the view point's write-frontier,
    /// which differs from the document's.
    ///
    /// # Performance
    ///
    /// Note that an unrestricted mask can be equivalent to the document not
    /// having any mask at all. However, these are not equivalent with
    /// performance, since using the document's mask means it can take advantage
    /// of indexes.
    Derived(Option<Mask>),
}

/// A candidate actor for an isolated transaction.
enum ChosenIsolatedActor {
    /// The actor is already in the actor table, so actor indices are unchanged.
    Existing(usize),
    /// The actor is absent from the actor table, so it has no changes and no
    /// index yet.
    Fresh(ActorId),
}
