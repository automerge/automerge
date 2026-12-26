use std::ops::RangeBounds;
use std::sync::Arc;

use crate::author::Author;
use crate::automerge::view::{ActorBoundClock, ClockRange, ReadAt};
use crate::automerge::{HistoryUpdate, SaveOptions};
use crate::cursor::{CursorPosition, MoveCursor};
use crate::exid::ExId;
use crate::iter::{DocIter, Keys, ListRange, MapRange, Span, Spans, Values};
use crate::marks::UpdateSpansConfig;
use crate::marks::{ExpandMark, Mark, MarkSet};
use crate::op_set2::{ChangeMetadata, Parents};
use crate::patches::PatchAccumulator;
use crate::sync::SyncDoc;
use crate::transaction::{CommitOptions, Transactable};
use crate::types::ObjMeta;
use crate::view_point::ViewPoint;
use crate::SignatureBatchOutcome;
use crate::{hydrate, AnonymizeError, Bundle, Fragment, OnPartialLoad, TextEncoding};
use crate::{sync, ObjType, Patch, ReadDoc, ScalarValue, ROOT};
use crate::{
    transaction::TransactionInner, ActorId, Automerge, AutomergeError, Change, ChangeHash, Cursor,
    Prop, Value,
};
use crate::{LoadOptions, VerificationMode};

/// An automerge document that automatically manages transactions.
///
/// ## Creating, loading, merging and forking documents
///
/// A new document can be created with [`Self::new()`], which will create a document with a random
/// [`ActorId`]. Existing documents can be loaded with [`Self::load()`].
///
/// If you have two documents and you want to merge the changes from one into the other you can use
/// [`Self::merge()`].
///
/// If you have a document you want to split into two concurrent threads of execution you can use
/// [`Self::fork()`]. If you want to split a document from ealier in its history you can use
/// [`Self::fork_at()`].
///
/// ## Reading values
///
/// [`Self`] implements [`ReadDoc`], which provides methods for reading values from the document.
///
/// ## Modifying a document
///
/// This type implements [`Transactable`] directly, so you can modify it using methods from [`Transactable`].
///
/// ## Synchronization
///
/// To synchronise call [`Self::sync()`], which checks eligibility before returning [`SyncDoc`] access
///
/// ## Patches, maintaining materialized views
///
/// [`AutoCommit`] allows you to generate [`Patch`]es representing changes to the current state of
/// the document which you can use to maintain a materialized view of the current state. There are
/// several ways to use this. See the documentation on [`Self::diff_incremental()`] for more details, but the key
/// point to remember is that [`AutoCommit`] manages an internal "diff cursor" for you. This is a
/// representation of the heads of the document last time you called [`Self::diff_incremental()`]
/// but you can also manage it directly using [`Self::update_diff_cursor()`] and
/// [`Self::reset_diff_cursor()`].
///
/// ## Authors and Actors
///
/// See the ["Authors and Actors"](`Automerge#authors-and-actors`) docs.
#[derive(Debug, Clone, Default)]
pub struct AutoCommit {
    pub(crate) doc: Automerge,
    transaction: Option<TransactionInner>,
    diff_cursor: ViewPoint,
    /// The visible clock at `diff_cursor`, and whether the document was
    /// isolated there. The op set's dirty bits were last cleared at it.
    cursor_view: Option<(ActorBoundClock, bool)>,
    diff_memo: Option<Arc<DiffMemo>>,
    save_cursor: Vec<ChangeHash>,
    isolation: Option<Vec<ChangeHash>>,
}

/// The last diff not read from the dirty bits. A diff is a function of its
/// arguments, the document's history, which its heads name, and its
/// write-frontier, which `view` holds with the heads.
#[derive(Debug)]
struct DiffMemo {
    args: (ExId, ViewPoint, ViewPoint, bool),
    view: ViewPoint,
    patches: Vec<Patch>,
}

impl AutoCommit {
    pub fn new() -> AutoCommit {
        AutoCommit::default()
    }

    pub fn diff_opset(&self, other: &AutoCommit) -> Result<(), AutomergeError> {
        self.doc.diff_opset(&other.doc)
    }

    /// Create a document from construction-time configuration.
    pub fn from_config(config: crate::Config) -> AutoCommit {
        Self::from_document(Automerge::from_config(config))
    }

    pub fn new_with_encoding(encoding: TextEncoding) -> AutoCommit {
        Self::from_document(Automerge::new_with_encoding(encoding))
    }

    /// Wrap a fresh document with no transaction, patches or cursors.
    fn from_document(doc: Automerge) -> AutoCommit {
        AutoCommit {
            doc,
            transaction: None,
            diff_cursor: ViewPoint::default(),
            cursor_view: None,
            diff_memo: None,
            save_cursor: Vec::new(),
            isolation: None,
        }
    }

    /// Verify and insert signatures for applied changes, then complete
    /// publication once. See [`Automerge::insert_signatures`].
    ///
    /// The attested check runs first: an unattested document returns
    /// [`SignatureBatchOutcome::Rejected`] with its pending transaction left
    /// open. In an attested document the pending transaction is committed, then the
    /// batch runs.
    pub fn insert_signatures(
        &mut self,
        inputs: impl IntoIterator<Item = (ChangeHash, crate::signature::ed25519::Signature)>,
    ) -> SignatureBatchOutcome {
        if let Err(error) = self.doc.attestation.require_attested() {
            return SignatureBatchOutcome::Rejected {
                error: error.into(),
            };
        }
        self.ensure_transaction_closed();
        self.doc.insert_signatures(inputs)
    }

    /// Discover the signatures the fixed local author should produce next.
    /// See [`Automerge::signing_requests`].
    ///
    /// The attested check runs first: an unattested document fails with its
    /// pending transaction left open. In an attested document the pending
    /// transaction is committed so its change can be requested, then the
    /// owned snapshot is returned.
    pub fn signing_requests(
        &mut self,
    ) -> Result<crate::SigningRequests, crate::attestation::error::NotAttested> {
        self.doc.attestation.require_attested()?;
        self.ensure_transaction_closed();
        self.doc.signing_requests()
    }

    /// Whether locally committed drafts remain unpublished. See
    /// [`Automerge::has_unpublished_changes`].
    ///
    /// Read-only: an open transaction is neither closed nor counted, since
    /// its operations are not applied history yet.
    pub fn has_unpublished_changes(&self) -> bool {
        self.doc.has_unpublished_changes()
    }

    /// Return a copy of this document with its data anonymized, committing
    /// pending edits first.
    ///
    /// The copy is always a new unattested diagnostic document with rewritten
    /// hashes and no proofs, drafts or publication state; see
    /// [`Automerge::anonymize`].
    pub fn anonymize(&mut self) -> Result<Self, AnonymizeError> {
        self.ensure_transaction_closed();
        Ok(Self::wrap_anonymized(self.doc.anonymize()?))
    }

    /// Like [`Self::anonymize`], but deterministic: anonymizing the same
    /// document with the same `seed` always produces the same result,
    /// including the same rewritten change hashes.
    pub fn anonymize_with_seed(&mut self, seed: [u8; 32]) -> Result<Self, AnonymizeError> {
        self.ensure_transaction_closed();
        Ok(Self::wrap_anonymized(self.doc.anonymize_with_seed(seed)?))
    }

    fn wrap_anonymized(doc: Automerge) -> Self {
        Self {
            doc,
            transaction: None,
            diff_cursor: ViewPoint::default(),
            cursor_view: None,
            diff_memo: None,
            save_cursor: Vec::new(),
            isolation: None,
        }
    }

    pub fn load(data: &[u8]) -> Result<Self, AutomergeError> {
        let doc = Automerge::load(data)?;
        Ok(Self {
            doc,
            transaction: None,
            diff_cursor: ViewPoint::default(),
            cursor_view: None,
            diff_memo: None,
            save_cursor: Vec::new(),
            isolation: None,
        })
    }

    /// Load a document without verifying the head hashes
    ///
    /// See [`Automerge::load_unverified_heads`]. The resulting document is
    /// only intended for inspection; there is no guarantee that other
    /// operations will work on it. In particular, calling [`Self::save`] on it
    /// may panic.
    pub fn load_unverified_heads(data: &[u8]) -> Result<Self, AutomergeError> {
        let doc = Automerge::load_unverified_heads(data)?;
        Ok(Self {
            doc,
            transaction: None,
            diff_cursor: ViewPoint::default(),
            cursor_view: None,
            diff_memo: None,
            save_cursor: Vec::new(),
            isolation: None,
        })
    }

    #[deprecated(since = "0.5.2", note = "use `load_with_options` instead")]
    pub fn load_with(
        data: &[u8],
        on_error: OnPartialLoad,
        mode: VerificationMode,
    ) -> Result<Self, AutomergeError> {
        Self::load_with_options(
            data,
            LoadOptions::new()
                .on_partial_load(on_error)
                .verification_mode(mode),
        )
    }

    pub fn load_with_options(data: &[u8], options: LoadOptions) -> Result<Self, AutomergeError> {
        let doc = Automerge::load_with_options(data, options)?;
        Ok(Self {
            doc,
            transaction: None,
            diff_cursor: ViewPoint::default(),
            cursor_view: None,
            diff_memo: None,
            save_cursor: Vec::new(),
            isolation: None,
        })
    }

    /// Erases the diff cursor created by [`Self::update_diff_cursor()`].
    pub fn reset_diff_cursor(&mut self) {
        self.ensure_transaction_closed();
        self.diff_cursor = ViewPoint::default();
        self.cursor_view = None;
    }

    /// Sets the [`Self::diff_cursor()`] to the current [`ViewPoint`], so
    /// [`Self::diff_incremental()`] reports the changes since this view. These
    /// include write-frontier visibility changes and transitions into or out
    /// of isolation.
    pub fn update_diff_cursor(&mut self) {
        self.ensure_transaction_closed();
        let cursor = self.view_point();
        self.cursor_view = (!cursor.heads().is_empty()).then(|| {
            let causal = match &self.isolation {
                Some(heads) => self.doc.causal_clock(heads),
                None => self.doc.causal_current(),
            };
            (self.doc.bind_clock(causal), self.isolation.is_some())
        });
        self.doc.ops_mut().clear_dirty();
        self.diff_cursor = cursor;
    }

    /// Returns the cursor set by [`Self::update_diff_cursor()`].
    ///
    /// Before tracking starts, or after [`Self::reset_diff_cursor()`], this is
    /// the empty document.
    pub fn diff_cursor(&self) -> ViewPoint {
        self.diff_cursor.clone()
    }

    fn dirty_cursor_for(&self, before: &ViewPoint, after: &ViewPoint) -> Option<&ActorBoundClock> {
        match &self.cursor_view {
            Some((cursor, false)) if before.heads() == self.diff_cursor.heads() => self
                .doc
                .reads_dirty_bits(cursor, before, after)
                .then_some(cursor),
            _ => None,
        }
    }

    /// Compares the document at the view points `before` and `after`.
    ///
    /// A view point is read under its own write-frontier, or under the
    /// document's current write-frontier if it has none. A [`ViewPoint`] from
    /// [`Self::view_point()`] or [`Self::view_at()`] carries the current
    /// write-frontier, so it keeps describing the same view after a later
    /// [`Self::mask_author()`] or [`Self::reveal_author()`]. Comparing two such
    /// view points at the same heads yields exactly the visibility change between
    /// them, as patches revealing or hiding the affected authors' ops.
    ///
    /// The view points need not be chronological: if `after` precedes `before`,
    /// the patches move the document backwards. They are also independent of
    /// isolation: while the document is isolated with [`Self::isolate()`], each
    /// view point is still read at its own heads, not at the isolated ones.
    ///
    /// This comparison does not move the diff cursor. Use
    /// [`Self::diff_incremental()`] to update a previously observed view.
    ///
    /// Diffs generally require a sequential scan of the document's operations.
    pub fn diff(
        &mut self,
        before: impl Into<ViewPoint>,
        after: impl Into<ViewPoint>,
    ) -> Vec<Patch> {
        self.diff_inner(ObjMeta::root(), before.into(), after.into(), true)
    }

    #[inline(never)]
    fn diff_inner(
        &mut self,
        obj: ObjMeta,
        before: ViewPoint,
        after: ViewPoint,
        recursive: bool,
    ) -> Vec<Patch> {
        self.ensure_transaction_closed();
        // A view point from bare heads follows the document, so compare under
        // the document's write-frontier rather than structurally.
        if before.eq_under(&after, || self.doc.write_frontier()) {
            return Vec::new();
        }
        if obj.id.is_root() && recursive {
            if let Some(cursor) = self.dirty_cursor_for(&before, &after) {
                return self.doc.dirty_diff_patches(cursor);
            }
        }
        let view = self.doc.view_point();
        let args = (self.doc.id_to_exid(obj.id.0), before, after, recursive);
        if let Some(memo) = &self.diff_memo {
            if memo.args == args && memo.view == view {
                return memo.patches.clone();
            }
        }
        let patches = self.diff_uncached(obj, &args.1, &args.2, recursive);
        self.diff_memo = Some(Arc::new(DiffMemo {
            args,
            view,
            patches: patches.clone(),
        }));
        patches
    }

    fn diff_uncached(
        &self,
        obj: ObjMeta,
        before: &ViewPoint,
        after: &ViewPoint,
        recursive: bool,
    ) -> Vec<Patch> {
        let view = self.doc.view_point();
        if before.heads().is_empty() && after.eq_under(&view, || self.doc.write_frontier()) {
            let mut patches = PatchAccumulator::new(None);
            self.doc.log_current_state(obj, &mut patches, recursive);
            patches.make_patches(&self.doc)
        } else {
            let clock = self.doc.clock_range(before, after);
            self.doc.diff_range(obj, clock, recursive)
        }
    }

    /// Compares view points for a given object, as in [`Self::diff()`].
    ///
    /// `diff(before, after)` is equivalent to
    /// `diff_obj(&ROOT, before, after, true)`.
    ///
    /// # Arguments
    ///
    /// * `obj` - The object to start the diff at.
    /// * `before` - a [`ViewPoint`] (e.g. from [`Self::view_point()`]) at the beginning point in the documents history
    /// * `after` - a [`ViewPoint`] at the ending point in the documents history.
    /// * `recursive` - if false, do not also diff child objects
    ///
    /// Note: `before` and `after` do not have to be chronological. Document state can move backward.
    pub fn diff_obj(
        &mut self,
        obj: &ExId,
        before: impl Into<ViewPoint>,
        after: impl Into<ViewPoint>,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        let meta = self.doc.exid_to_obj(obj)?;
        Ok(self.diff_inner(meta, before.into(), after.into(), recursive))
    }

    /// Returns patches updating the view observed at the diff cursor to the
    /// current view, then advances the cursor and begins tracking again.
    ///
    /// This includes write-frontier visibility changes even when the heads are
    /// unchanged. Unlike [`Self::diff()`], it compares against the previously
    /// observed write-frontier state rather than comparing both histories under
    /// today's state.
    ///
    /// Before tracking starts, after [`Self::reset_diff_cursor()`], or while
    /// the cursor is still at the empty document, this falls back to a
    /// historical diff from the empty document to the current view. Call
    /// [`Self::update_diff_cursor()`] to start tracking from an existing view
    /// without returning its patches.
    pub fn diff_incremental(&mut self) -> Vec<Patch> {
        self.ensure_transaction_closed();
        let current = self.view_point();
        let patches = match &self.cursor_view {
            // the indexes, and so the dirty bits, follow the document's own
            // heads, not an isolated view
            Some((before, false)) if self.isolation.is_none() => {
                self.doc.dirty_diff_patches(before)
            }
            Some((before, _)) => {
                let before = before.for_actors(self.doc.actors()).0;
                let clock = ClockRange::between(before, self.doc.read_at(Some(&current)));
                self.doc.diff_range(ObjMeta::root(), clock, true)
            }
            None => self.diff(ViewPoint::default(), current),
        };
        self.update_diff_cursor();
        patches
    }

    pub fn fork(&mut self) -> Self {
        self.ensure_transaction_closed();
        Self {
            doc: self.doc.fork(),
            transaction: self.transaction.clone(),
            diff_cursor: ViewPoint::default(),
            cursor_view: None,
            diff_memo: None,
            save_cursor: vec![],
            isolation: None,
        }
    }

    /// Fork this document for use by `author`. See
    /// [`Automerge::fork_with_author`].
    ///
    /// # Errors
    ///
    /// Eligibility is decided before the open transaction is closed: a
    /// rejected different-author fork leaves pending edits, author and actor
    /// untouched. Uncommitted edits count as unpublished local changes in
    /// an attested document. A permitted fork first commits pending edits into this
    /// document, as [`Self::fork`] does.
    pub fn fork_with_author(
        &mut self,
        author: Option<Author<'static>>,
    ) -> Result<Self, AutomergeError> {
        self.fork_with_options(crate::ForkOptions::default().author(author))
    }

    /// Check all full-fork choices before committing pending source edits.
    ///
    /// # Errors
    /// See [`Automerge::fork_with_options`]. Pending edits also prevent changing
    /// an attested author or taking their actor under a different identity.
    pub fn fork_with_options(
        &mut self,
        options: crate::ForkOptions,
    ) -> Result<Self, AutomergeError> {
        let pending_actor = self
            .transaction
            .as_ref()
            .filter(|_| self.pending_ops() > 0)
            .map(|tx| &self.doc.ops.actors[tx.actor_index()]);
        let prepared = self.doc.prepare_fork(options, pending_actor)?;
        self.ensure_transaction_closed();
        Ok(Self::from_document(self.doc.fork_prepared(prepared)))
    }

    /// Fork this document at the view point `at`, such as the given heads,
    /// committing pending edits first. See [`Automerge::fork_at`] for the
    /// write-frontier of the fork.
    ///
    /// Not supported in an attested document: the request is rejected with
    /// [`AttestationError::ForkAtNotSupported`] before the open transaction is
    /// closed, so pending edits stay pending.
    ///
    /// [`AttestationError::ForkAtNotSupported`]: crate::signature::error::AttestationError::ForkAtNotSupported
    pub fn fork_at(&mut self, at: impl Into<ViewPoint>) -> Result<Self, AutomergeError> {
        self.doc
            .attestation
            .when_attested(|| Err(crate::signature::error::AttestationError::ForkAtNotSupported))?;
        self.ensure_transaction_closed();
        Ok(Self {
            doc: self.doc.fork_at(at)?,
            transaction: self.transaction.clone(),
            diff_cursor: ViewPoint::default(),
            cursor_view: None,
            diff_memo: None,
            save_cursor: vec![],
            isolation: None,
        })
    }

    /// Get the inner document.
    #[doc(hidden)]
    pub fn document(&mut self) -> &Automerge {
        self.ensure_transaction_closed();
        &self.doc
    }

    /// Choose an actor, consuming this document. See [`Self::set_actor`].
    #[deprecated(
        since = "0.13.0",
        note = "configure an Author and let Automerge manage actors"
    )]
    pub fn with_actor(mut self, actor: ActorId) -> Result<Self, AutomergeError> {
        self.select_actor(actor)?;
        Ok(self)
    }

    /// Choose an actor, checking its identity before committing pending edits.
    ///
    /// Prefer automatic actor management. If later imports bind a previously
    /// unused selected actor to a different identity, the next local edit
    /// panics; see [`Automerge::set_actor`].
    ///
    /// # Errors
    ///
    /// Rejects an actor established under a different named or anonymous
    /// identity, leaving the transaction open and the current actor unchanged.
    #[deprecated(
        since = "0.13.0",
        note = "configure an Author and let Automerge manage actors"
    )]
    pub fn set_actor(&mut self, actor: ActorId) -> Result<&mut Self, AutomergeError> {
        self.select_actor(actor)
    }

    fn select_actor(&mut self, actor: ActorId) -> Result<&mut Self, AutomergeError> {
        self.check_actor_binding(&actor)?;
        self.ensure_transaction_closed();
        self.doc.select_actor(actor)?;
        Ok(self)
    }

    pub fn get_actor(&self) -> &ActorId {
        self.doc.get_actor()
    }

    pub fn get_actors_for_author(&self, author: &Author<'_>) -> Vec<ActorId> {
        self.doc.get_actors_for_author(author)
    }

    /// Read-only check that `actor` may be used by this document's fixed
    /// author; see [`Automerge::check_actor_binding`]. Does not close the
    /// open transaction.
    pub fn check_actor_binding(&self, actor: &ActorId) -> Result<(), AutomergeError> {
        self.doc.check_actor_binding(actor)
    }

    pub fn get_author_for_actor(&self, actor: &ActorId) -> Option<Author<'_>> {
        self.doc.get_author_for_actor(actor)
    }

    pub fn get_author(&self) -> Option<&Author<'static>> {
        self.doc.get_author()
    }

    pub fn get_authors(&self) -> &[Author<'static>] {
        self.doc.get_authors()
    }

    /// Mask all changes made by `author` after `heads`.
    ///
    /// Changes beyond a masked author's write-frontier — including this
    /// document's own author — are still recorded and synced but hidden.
    /// Positions in sequence operations refer to the visible document.
    ///
    /// Use [`Self::update_diff_cursor()`] before masking the author to track
    /// the resulting patches, then retrieve them with
    /// [`Self::diff_incremental()`].
    pub fn mask_author(&mut self, author: Author<'static>, heads: &[ChangeHash]) {
        self.ensure_transaction_closed();
        self.doc.mask_author(author, heads)
    }

    /// Whether `author` is currently masked, e.g. so an application can
    /// disable editing for a masked local author.
    pub fn is_author_masked(&self, author: &Author<'_>) -> bool {
        self.doc.is_author_masked(author)
    }

    /// Reveal all the changes of `author`.
    ///
    /// Use [`Self::update_diff_cursor()`] before revealing the author to track
    /// the resulting patches, then retrieve them with
    /// [`Self::diff_incremental()`].
    pub fn reveal_author(&mut self, author: &Author<'static>) {
        self.ensure_transaction_closed();
        self.doc.reveal_author(author)
    }

    /// Pin the document's causal history to `heads`. Incoming changes are not
    /// visible until integration, but resolving a pending write-frontier
    /// boundary can change visibility at these heads.
    pub fn isolate(&mut self, heads: &[ChangeHash]) {
        self.ensure_transaction_closed();
        self.isolation = Some(heads.to_vec());
    }

    pub fn integrate(&mut self) {
        self.ensure_transaction_closed();
        self.isolation = None;
    }

    pub(crate) fn ensure_transaction_open(&mut self) {
        if self.transaction.is_none() {
            let args = self.doc.transaction_args(self.isolation.as_deref());
            self.transaction = Some(TransactionInner::new(args));
        }
    }

    pub(crate) fn ensure_transaction_closed(&mut self) {
        if let Some(tx) = self.transaction.take() {
            self.commit_tx(tx, None, None);
        }
    }

    fn commit_tx(
        &mut self,
        tx: TransactionInner,
        message: Option<String>,
        time: Option<i64>,
    ) -> Option<ChangeHash> {
        let (hash, history) = match tx.commit(&mut self.doc, message, time) {
            Some((hash, history)) => (Some(hash), history),
            None => (None, HistoryUpdate::Unchanged),
        };
        if self.isolation.is_some() && hash.is_some() {
            self.isolation = hash.map(|h| vec![h])
        }
        if let HistoryUpdate::BoundaryResolved = history {
            self.doc.republish_mask(|_| {});
        }
        hash
    }

    /// Load an incremental save of a document.
    ///
    /// Unlike [`Self::load()`] this imports changes into an existing document. It will work with both
    /// the output of [`Self::save()`] and [`Self::save_incremental()`]
    ///
    /// The return value is the number of ops which were applied, this is not useful and will
    /// change in future.
    pub fn load_incremental(&mut self, data: &[u8]) -> Result<usize, AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.load_incremental(data)
    }

    /// Apply changes, encoded chunk groups, or already-decoded groups.
    /// See [`Automerge::apply_changes`] for accepted inputs and attestation rules.
    pub fn apply_changes<I>(&mut self, changes: I) -> Result<(), AutomergeError>
    where
        I: IntoIterator,
        I::Item: TryInto<crate::LoadedGroup>,
        AutomergeError: From<<I::Item as TryInto<crate::LoadedGroup>>::Error>,
    {
        self.ensure_transaction_closed();
        self.doc.apply_changes(changes)
    }

    pub fn apply_changes_batch<I>(&mut self, changes: I) -> Result<(), AutomergeError>
    where
        I: IntoIterator,
        I::Item: TryInto<crate::LoadedGroup>,
        AutomergeError: From<<I::Item as TryInto<crate::LoadedGroup>>::Error>,
    {
        self.ensure_transaction_closed();
        self.doc.apply_changes_batch(changes)
    }

    /// Takes all the changes in `other` which are not in `self` and applies them
    ///
    /// See [`Automerge::merge`] for the attestation contract.
    /// A mode mismatch is rejected before either document's open transaction
    /// is closed, so pending edits on both sides are left as they were.
    pub fn merge(&mut self, other: &mut AutoCommit) -> Result<Vec<ChangeHash>, AutomergeError> {
        self.doc.try_guard_mode(&other.doc)?;
        other.ensure_transaction_closed();
        self.ensure_transaction_closed();
        self.doc.merge(&mut other.doc)
    }

    /// Save the entirety of this document in a compact form.
    pub fn save(&mut self) -> Vec<u8> {
        self.save_with_options(SaveOptions::default())
    }

    /// See [`Automerge::save_with_options`]. In an attested document the
    /// incremental cursor advances to the published heads actually emitted,
    /// not to the document heads.
    pub fn save_with_options(&mut self, options: SaveOptions) -> Vec<u8> {
        self.ensure_transaction_closed();
        self.doc.remove_unused_actors(true);
        self.doc.ops.settle_actors();
        let bytes = self.doc.save_with_options(options);
        if !bytes.is_empty() {
            self.save_cursor = self.doc.published_heads()
        }
        bytes
    }

    /// Save the document and attempt to load it before returning - slow!
    ///
    /// See [`Automerge::save_and_verify`]: attested output is verified
    /// by an attested load of the published projection.
    pub fn save_and_verify(&mut self) -> Result<Vec<u8>, AutomergeError> {
        let bytes = self.save();
        self.doc.verify_saved(&bytes)?;
        Ok(bytes)
    }

    /// EXPERIMENTAL: Write the set of changes in `hashes` to a "bundle".
    /// See [`Automerge::bundle`] for rejection in an attested document.
    ///
    /// A "bundle" is a compact representation of a set of changes which uses
    /// the same compression tricks as the document encoding we use in
    /// [`Automerge::save`].
    ///
    /// This is an experimental API, the bundle format is still subject to change
    /// and so should not be used in production just yet.
    pub fn bundle<I>(&self, hashes: I) -> Result<Bundle, AutomergeError>
    where
        I: IntoIterator<Item = ChangeHash>,
    {
        self.doc.bundle(hashes)
    }

    #[cfg(test)]
    pub fn debug_cmp(&self, other: &Self) {
        self.doc.debug_cmp(&other.doc);
    }

    #[cfg(test)]
    pub(crate) fn validate_top_index(&self) -> bool {
        self.doc.ops.validate_top_index()
    }

    /// Save this document, but don't run it through DEFLATE afterwards
    pub fn save_nocompress(&mut self) -> Vec<u8> {
        self.save_with_options(SaveOptions {
            deflate: false,
            ..Default::default()
        })
    }

    /// Save the changes since the last call to [`Self::save()`]
    ///
    /// The output of this will not be a compressed document format, but a series of individual
    /// changes. This is useful if you know you have only made a small change since the last [`Self::save()`]
    /// and you want to immediately send it somewhere (e.g. you've inserted a single character in a
    /// text object).
    ///
    /// In an attested document only published history is emitted (see
    /// [`Automerge::save_after`]) and the cursor records the published heads
    /// that were actually emitted, so drafts published later are still
    /// included by a subsequent call.
    pub fn save_incremental(&mut self) -> Vec<u8> {
        self.ensure_transaction_closed();
        let bytes = self.doc.save_after(&self.save_cursor);
        if !bytes.is_empty() {
            self.save_cursor = self.doc.published_heads()
        }
        bytes
    }

    pub fn is_empty(&self) -> bool {
        self.doc.is_empty()
    }

    /// Save everything which is not a (transitive) dependency of `heads`
    pub fn save_after(&mut self, heads: &[ChangeHash]) -> Vec<u8> {
        self.ensure_transaction_closed();
        self.doc.save_after(heads)
    }

    pub fn get_missing_deps(&mut self, heads: &[ChangeHash]) -> Vec<ChangeHash> {
        self.ensure_transaction_closed();
        self.doc.get_missing_deps(heads)
    }

    /// Get the last change made by this documents actor ID
    pub fn get_last_local_change(&mut self) -> Option<Change> {
        self.ensure_transaction_closed();
        self.doc.get_last_local_change()
    }

    pub fn get_changes(&mut self, have_deps: &[ChangeHash]) -> Vec<Change> {
        self.ensure_transaction_closed();
        self.doc.get_changes(have_deps)
    }

    pub fn get_changes_meta(&mut self, have_deps: &[ChangeHash]) -> Vec<ChangeMetadata<'_>> {
        self.ensure_transaction_closed();
        self.doc.get_changes_meta(have_deps)
    }

    pub fn get_change_by_hash(&mut self, hash: &ChangeHash) -> Option<Change> {
        self.ensure_transaction_closed();
        self.doc.get_change_by_hash(hash)
    }

    pub fn get_change_meta_by_hash(&mut self, hash: &ChangeHash) -> Option<ChangeMetadata<'_>> {
        self.ensure_transaction_closed();
        self.doc.get_change_meta_by_hash(hash)
    }

    /// Get changes in `other` that are not in `self`
    pub fn get_changes_added(&mut self, other: &mut Self) -> Vec<Change> {
        self.ensure_transaction_closed();
        other.ensure_transaction_closed();
        self.doc.get_changes_added(&other.doc)
    }

    #[doc(hidden)]
    pub fn import(&self, s: &str) -> Result<(ExId, ObjType), AutomergeError> {
        self.doc.import(s)
    }

    #[doc(hidden)]
    pub fn import_obj(&self, s: &str) -> Result<ExId, AutomergeError> {
        self.doc.import_obj(s)
    }

    #[doc(hidden)]
    pub fn dump(&mut self) {
        self.ensure_transaction_closed();
        self.doc.dump()
    }

    /// EXPERIMENTAL: Return the fragments covering the document history at
    /// the given levels, ordered oldest to newest.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments<R: RangeBounds<usize>>(&self, levels: R) -> Vec<Fragment> {
        self.doc.fragments(levels)
    }

    /// EXPERIMENTAL: Return the fragments covering changes published since
    /// `heads` at the given levels, ordered oldest to newest. See
    /// [`Automerge::fragments_since`].
    ///
    /// This closes the transaction first, if one is in progress.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_since<R: RangeBounds<usize>>(
        &mut self,
        heads: &[ChangeHash],
        levels: R,
    ) -> Vec<Fragment> {
        self.ensure_transaction_closed();
        self.doc.fragments_since(heads, levels)
    }

    /// EXPERIMENTAL: Return the fragment with the given head hash, if any.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn get_fragment(&self, head: ChangeHash) -> Option<Fragment> {
        self.doc.get_fragment(head)
    }

    /// EXPERIMENTAL: Encode each fragment as bytes, either as a single change
    /// (level-0 fragments with one member) or as a bundle.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn bundle_fragments<I: IntoIterator<Item = Fragment>>(&self, fragments: I) -> Vec<Vec<u8>> {
        self.doc.bundle_fragments(fragments)
    }

    /// Get the current heads of the document.
    ///
    /// This closes the transaction first, if one is in progress.
    pub fn get_heads(&mut self) -> Vec<ChangeHash> {
        self.ensure_transaction_closed();
        if let Some(i) = &self.isolation {
            i.clone()
        } else {
            self.doc.get_heads()
        }
    }

    /// Get the frontier heads of the published history of this document.
    ///
    /// In an attested document these exclude unpublished local drafts and
    /// unapplied pending groups. In an unattested document this returns the
    /// document's applied heads.
    ///
    /// This closes the transaction first, if one is in progress.
    pub fn published_heads(&mut self) -> Vec<ChangeHash> {
        self.ensure_transaction_closed();
        self.doc.published_heads()
    }

    /// The [`ViewPoint`] of the current state of the document.
    ///
    /// This closes the transaction first, if one is in progress. While
    /// isolated, the view point is at the isolation heads, like
    /// [`Self::get_heads`].
    pub fn view_point(&mut self) -> ViewPoint {
        let view = ViewPoint::new(self.get_heads());
        view.with_write_frontier(self.doc.write_frontier())
    }

    /// The view point at `at`, with the document's current write-frontier, see
    /// [`Automerge::view_at`].
    pub fn view_at(&mut self, at: impl Into<ViewPoint>) -> ViewPoint {
        self.doc.view_at(at)
    }

    /// Commit any uncommitted changes
    ///
    /// Returns [`None`] if there were no operations to commit
    pub fn commit(&mut self) -> Option<ChangeHash> {
        self.commit_with(CommitOptions::default())
    }

    /// Commit the current operations with some options.
    ///
    /// Returns [`None`] if there were no operations to commit
    ///
    /// ```
    /// # use automerge::transaction::CommitOptions;
    /// # use automerge::transaction::Transactable;
    /// # use automerge::ROOT;
    /// # use automerge::AutoCommit;
    /// # use automerge::ObjType;
    /// # use std::time::SystemTime;
    /// let mut doc = AutoCommit::new();
    /// doc.put_object(&ROOT, "todos", ObjType::List).unwrap();
    /// let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs() as
    /// i64;
    /// doc.commit_with(CommitOptions::default().with_message("Create todos list").with_time(now));
    /// ```
    pub fn commit_with(&mut self, options: CommitOptions) -> Option<ChangeHash> {
        // ensure that even no changes triggers a change
        self.ensure_transaction_open();
        let tx = self.transaction.take().unwrap();
        self.commit_tx(tx, options.message, options.time)
    }

    /// Remove any changes that have been made in the current transaction from the document
    pub fn rollback(&mut self) -> usize {
        self.transaction
            .take()
            .map(|tx| tx.rollback(&mut self.doc))
            .unwrap_or(0)
    }

    /// Generate an empty change
    ///
    /// The main reason to do this is if you wish to create a "merge commit" which has all the
    /// current heads of the documents as dependencies but you have no new operations to create.
    ///
    /// Because this structure is an "autocommit" there may actually be outstanding operations to
    /// submit. If this is the case this function will create two changes, one with the outstanding
    /// operations and a new one with no operations. The returned [`ChangeHash`] will always be the
    /// hash of the empty change.
    pub fn empty_change(&mut self, options: CommitOptions) -> ChangeHash {
        self.ensure_transaction_closed();
        let args = self.doc.transaction_args(None);
        let (result, history) =
            TransactionInner::empty(&mut self.doc, args, options.message, options.time);
        if let HistoryUpdate::BoundaryResolved = history {
            self.doc.republish_mask(|_| {});
        }
        result
    }

    /// Acquire borrowed sync access, committing pending edits only after
    /// checking that this unattested document can use the protocol.
    ///
    /// # Errors
    /// Required attestation returns [`AttestationError::SyncNotSupported`]
    /// without closing the open transaction.
    ///
    /// [`AttestationError::SyncNotSupported`]: crate::signature::error::AttestationError::SyncNotSupported
    pub fn sync(&mut self) -> Result<impl SyncDoc + '_, AutomergeError> {
        self.doc
            .attestation
            .when_attested(|| Err(crate::signature::error::AttestationError::SyncNotSupported))?;
        self.ensure_transaction_closed();
        Ok(SyncWrapper { inner: self })
    }

    /// Get the hash of the change that contains the given `opid`.
    ///
    /// Returns [`None`] if the `opid`:
    /// - Is the root object id
    /// - Does not exist in this document
    /// - Is for an operation in a transaction
    pub fn hash_for_opid(&self, opid: &ExId) -> Option<ChangeHash> {
        self.doc.hash_for_opid(opid)
    }

    fn get_scope(&self, at: Option<&ViewPoint>) -> ReadAt<'_> {
        // an explicit view point takes priority
        if let Some(view) = at {
            // the heads == current-heads shortcut (an unscoped read) is only
            // sound with no transaction in flight: pending ops are already in
            // the op set but not yet under the graph's heads
            return if self.transaction.is_none() {
                self.doc.read_at(Some(view))
            } else {
                self.doc
                    .read_scoped(std::borrow::Cow::Owned(self.doc.visible_at(view)))
            };
        }
        match (&self.isolation, &self.transaction) {
            // then look at in progress isolated transaction
            (Some(_), Some(t)) => t.read_at(&self.doc),
            // then look at clock for isolation (no transaction is open, so
            // isolation at the current heads can read unscoped)
            (Some(i), None) => self.doc.read_at(Some(&ViewPoint::from(i))),
            _ => self.doc.read_current(),
        }
    }

    /// Whether the peer represented by `other` has all the changes we have
    pub fn has_our_changes(&mut self, state: &crate::sync::State) -> bool {
        self.ensure_transaction_closed();
        self.doc.has_our_changes(state)
    }
}

impl ReadDoc for AutoCommit {
    fn parents<O: AsRef<ExId>>(&self, obj: O) -> Result<Parents<'_>, AutomergeError> {
        self.doc.parents_for(obj.as_ref(), self.get_scope(None))
    }

    fn parents_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Parents<'_>, AutomergeError> {
        self.doc
            .parents_for(obj.as_ref(), self.get_scope(Some(&at.into())))
    }

    fn keys<O: AsRef<ExId>>(&self, obj: O) -> Keys<'_> {
        self.doc.keys_for(obj.as_ref(), self.get_scope(None))
    }

    fn keys_at<O: AsRef<ExId>>(&self, obj: O, at: impl Into<ViewPoint>) -> Keys<'_> {
        self.doc
            .keys_for(obj.as_ref(), self.get_scope(Some(&at.into())))
    }

    fn iter_at<O: AsRef<ExId>>(&self, obj: O, at: Option<ViewPoint>) -> DocIter<'_> {
        self.doc.iter_for(obj.as_ref(), self.get_scope(at.as_ref()))
    }

    fn iter(&self) -> DocIter<'_> {
        self.doc.iter_for(&ROOT, self.get_scope(None))
    }

    fn map_range<'a, O: AsRef<ExId>, R: RangeBounds<String> + 'a>(
        &'a self,
        obj: O,
        range: R,
    ) -> MapRange<'a> {
        self.doc
            .map_range_for(obj.as_ref(), range, self.get_scope(None))
    }

    fn map_range_at<'a, O: AsRef<ExId>, R: RangeBounds<String> + 'a>(
        &'a self,
        obj: O,
        range: R,
        at: impl Into<ViewPoint>,
    ) -> MapRange<'a> {
        self.doc
            .map_range_for(obj.as_ref(), range, self.get_scope(Some(&at.into())))
    }

    fn list_range<O: AsRef<ExId>, R: RangeBounds<usize>>(&self, obj: O, range: R) -> ListRange<'_> {
        self.doc
            .list_range_for(obj.as_ref(), range, self.get_scope(None))
    }

    fn list_range_at<O: AsRef<ExId>, R: RangeBounds<usize>>(
        &self,
        obj: O,
        range: R,
        at: impl Into<ViewPoint>,
    ) -> ListRange<'_> {
        self.doc
            .list_range_for(obj.as_ref(), range, self.get_scope(Some(&at.into())))
    }

    fn values<O: AsRef<ExId>>(&self, obj: O) -> Values<'_> {
        self.doc.values_for(obj.as_ref(), self.get_scope(None))
    }

    fn values_at<O: AsRef<ExId>>(&self, obj: O, at: impl Into<ViewPoint>) -> Values<'_> {
        self.doc
            .values_for(obj.as_ref(), self.get_scope(Some(&at.into())))
    }

    fn length<O: AsRef<ExId>>(&self, obj: O) -> usize {
        self.doc.length_for(obj.as_ref(), self.get_scope(None))
    }

    fn length_at<O: AsRef<ExId>>(&self, obj: O, at: impl Into<ViewPoint>) -> usize {
        self.doc
            .length_for(obj.as_ref(), self.get_scope(Some(&at.into())))
    }

    fn object_type<O: AsRef<ExId>>(&self, obj: O) -> Result<ObjType, AutomergeError> {
        self.doc.object_type(obj)
    }

    fn marks<O: AsRef<ExId>>(&self, obj: O) -> Result<Vec<Mark>, AutomergeError> {
        self.doc.marks_for(obj.as_ref(), self.get_scope(None))
    }

    fn marks_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Vec<Mark>, AutomergeError> {
        self.doc
            .marks_for(obj.as_ref(), self.get_scope(Some(&at.into())))
    }

    fn get_marks<O: AsRef<ExId>>(
        &self,
        obj: O,
        index: usize,
        at: Option<ViewPoint>,
    ) -> Result<MarkSet, AutomergeError> {
        self.doc
            .get_marks_for(obj.as_ref(), index, self.get_scope(at.as_ref()))
    }

    fn text<O: AsRef<ExId>>(&self, obj: O) -> Result<String, AutomergeError> {
        self.doc.text_for(obj.as_ref(), self.get_scope(None))
    }

    fn text_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<String, AutomergeError> {
        self.doc
            .text_for(obj.as_ref(), self.get_scope(Some(&at.into())))
    }

    fn spans<O: AsRef<ExId>>(&self, obj: O) -> Result<Spans<'_>, AutomergeError> {
        self.doc.spans_for(obj.as_ref(), self.get_scope(None))
    }

    fn spans_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Spans<'_>, AutomergeError> {
        self.doc
            .spans_for(obj.as_ref(), self.get_scope(Some(&at.into())))
    }

    fn get_cursor<O: AsRef<ExId>, I: Into<CursorPosition>>(
        &self,
        obj: O,
        position: I,
        at: Option<ViewPoint>,
    ) -> Result<Cursor, AutomergeError> {
        self.doc.get_cursor_for(
            obj.as_ref(),
            position.into(),
            self.get_scope(at.as_ref()),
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
        self.doc.get_cursor_for(
            obj.as_ref(),
            position.into(),
            self.get_scope(at.as_ref()),
            move_cursor,
        )
    }

    fn get_cursor_position<O: AsRef<ExId>>(
        &self,
        obj: O,
        cursor: &Cursor,
        at: Option<ViewPoint>,
    ) -> Result<usize, AutomergeError> {
        self.doc
            .get_cursor_position_for(obj.as_ref(), cursor, self.get_scope(at.as_ref()))
    }

    fn hydrate<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: Option<ViewPoint>,
    ) -> Result<hydrate::Value, AutomergeError> {
        // Like every other read, hydration goes through `get_scope` so an
        // isolated document (or one with a transaction in flight) hydrates
        // the view the other reads see.
        self.doc
            .hydrate_obj_for(obj.as_ref(), self.get_scope(at.as_ref()))
    }

    fn get<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
    ) -> Result<Option<(Value<'_>, ExId)>, AutomergeError> {
        self.doc
            .get_for(obj.as_ref(), prop.into(), self.get_scope(None))
    }

    fn get_at<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
        at: impl Into<ViewPoint>,
    ) -> Result<Option<(Value<'_>, ExId)>, AutomergeError> {
        self.doc
            .get_for(obj.as_ref(), prop.into(), self.get_scope(Some(&at.into())))
    }

    fn get_all<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
    ) -> Result<Vec<(Value<'_>, ExId)>, AutomergeError> {
        self.doc
            .get_all_for(obj.as_ref(), prop.into(), self.get_scope(None))
    }

    fn get_all_at<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
        at: impl Into<ViewPoint>,
    ) -> Result<Vec<(Value<'_>, ExId)>, AutomergeError> {
        self.doc
            .get_all_for(obj.as_ref(), prop.into(), self.get_scope(Some(&at.into())))
    }

    fn get_missing_deps(&self, heads: &[ChangeHash]) -> Vec<ChangeHash> {
        self.doc.get_missing_deps(heads)
    }

    fn get_change_by_hash(&self, hash: &ChangeHash) -> Option<Change> {
        self.doc.get_change_by_hash(hash)
    }

    fn stats(&self) -> crate::read::Stats {
        self.doc.stats()
    }

    fn text_encoding(&self) -> crate::TextEncoding {
        self.doc.text_encoding()
    }
}

impl Transactable for AutoCommit {
    fn pending_ops(&self) -> usize {
        self.transaction
            .as_ref()
            .map(|t| t.pending_ops())
            .unwrap_or(0)
    }

    fn put<O: AsRef<ExId>, P: Into<Prop>, V: Into<ScalarValue>>(
        &mut self,
        obj: O,
        prop: P,
        value: V,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.put(&mut self.doc, obj.as_ref(), prop, value)
    }

    fn put_object<O: AsRef<ExId>, P: Into<Prop>>(
        &mut self,
        obj: O,
        prop: P,
        value: ObjType,
    ) -> Result<ExId, AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.put_object(&mut self.doc, obj.as_ref(), prop, value)
    }

    fn insert<O: AsRef<ExId>, V: Into<ScalarValue>>(
        &mut self,
        obj: O,
        index: usize,
        value: V,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.insert(&mut self.doc, obj.as_ref(), index, value)
    }

    fn insert_object<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        index: usize,
        value: ObjType,
    ) -> Result<ExId, AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.insert_object(&mut self.doc, obj.as_ref(), index, value)
    }

    fn increment<O: AsRef<ExId>, P: Into<Prop>>(
        &mut self,
        obj: O,
        prop: P,
        value: i64,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.increment(&mut self.doc, obj.as_ref(), prop, value)
    }

    fn delete<O: AsRef<ExId>, P: Into<Prop>>(
        &mut self,
        obj: O,
        prop: P,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.delete(&mut self.doc, obj.as_ref(), prop)
    }

    /// Splice new elements into the given sequence
    fn splice<O: AsRef<ExId>, V: Into<crate::hydrate::Value>, I: IntoIterator<Item = V>>(
        &mut self,
        obj: O,
        pos: usize,
        del: isize,
        vals: I,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.splice(&mut self.doc, obj.as_ref(), pos, del, vals)
    }

    fn splice_text<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        pos: usize,
        del: isize,
        text: &str,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.splice_text(&mut self.doc, obj.as_ref(), pos, del, text)?;
        Ok(())
    }

    fn mark<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        mark: Mark,
        expand: ExpandMark,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.mark(&mut self.doc, obj.as_ref(), mark, expand)
    }

    fn unmark<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        key: &str,
        start: usize,
        end: usize,
        expand: ExpandMark,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.unmark(&mut self.doc, obj.as_ref(), key, start, end, expand)
    }

    fn split_block<'p, O>(&mut self, obj: O, index: usize) -> Result<ExId, AutomergeError>
    where
        O: AsRef<ExId>,
    {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.split_block(&mut self.doc, obj.as_ref(), index)
    }

    fn join_block<O: AsRef<ExId>>(&mut self, text: O, index: usize) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.join_block(&mut self.doc, text.as_ref(), index)
    }

    fn replace_block<'p, O>(&mut self, text: O, index: usize) -> Result<ExId, AutomergeError>
    where
        O: AsRef<ExId>,
    {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.replace_block(&mut self.doc, text.as_ref(), index)
    }

    fn base_heads(&self) -> Vec<ChangeHash> {
        if let Some(i) = &self.isolation {
            i.clone()
        } else {
            self.doc.get_heads()
        }
    }

    fn update_text<S: AsRef<str>>(
        &mut self,
        obj: &ExId,
        new_text: S,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        crate::text_diff::myers_diff(&mut self.doc, tx, obj, new_text)
    }

    fn update_spans<O: AsRef<ExId>, I: IntoIterator<Item = Span>>(
        &mut self,
        text: O,
        config: UpdateSpansConfig,
        new_text: I,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        crate::text_diff::myers_block_diff(&mut self.doc, tx, text.as_ref(), new_text, &config)
    }

    fn update_object<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        new_value: &crate::hydrate::Value,
    ) -> Result<(), crate::error::UpdateObjectError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.update_object(&mut self.doc, obj.as_ref(), new_value)
    }

    fn batch_create_object<O: AsRef<ExId>, P: Into<Prop>>(
        &mut self,
        obj: O,
        prop: P,
        value: &crate::hydrate::Value,
        insert: bool,
    ) -> Result<ExId, AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.batch_create_object(&mut self.doc, obj.as_ref(), prop.into(), value, insert)
    }

    fn init_root_from_hydrate(
        &mut self,
        value: &crate::hydrate::Map,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().unwrap();
        tx.batch_init_root_map(&mut self.doc, value)?;
        Ok(())
    }
}

// A wrapper we return from [`AutoCommit::sync()`] to ensure that transactions are closed before we
// start syncing
struct SyncWrapper<'a> {
    inner: &'a mut AutoCommit,
}

impl SyncDoc for SyncWrapper<'_> {
    fn generate_sync_message(&self, sync_state: &mut sync::State) -> Option<sync::Message> {
        self.inner.doc.generate_unattested_sync_message(sync_state)
    }

    fn receive_sync_message(
        &mut self,
        sync_state: &mut sync::State,
        message: sync::Message,
    ) -> Result<(), AutomergeError> {
        self.inner.ensure_transaction_closed();
        self.inner
            .doc
            .receive_sync_message_inner(sync_state, message)
    }
}

#[cfg(test)]
#[path = "autocommit/author_tests.rs"]
mod author_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction::Transactable;
    use crate::{Author, WriteFrontier, ROOT};

    fn is_send<S: Send>() {}

    #[test]
    fn test_autocommit_is_send() {
        is_send::<AutoCommit>();
    }

    /// A document with two committed changes; returns the heads after the first.
    fn doc_with_history() -> (AutoCommit, Vec<ChangeHash>) {
        let mut doc = AutoCommit::new();
        doc.put(ROOT, "a", 1).unwrap();
        doc.commit();
        let before = doc.get_heads();
        doc.put(ROOT, "b", 2).unwrap();
        doc.commit();
        (doc, before)
    }

    #[test]
    fn view_point_is_current_heads() {
        let (mut doc, _) = doc_with_history();
        let inner = doc.document();
        assert_eq!(
            inner.view_point(),
            inner.view_at(ViewPoint::from(inner.get_heads()))
        );
        let view = ViewPoint::from(doc.get_heads());
        assert_eq!(doc.view_point(), doc.view_at(view));
    }

    #[test]
    fn view_point_closes_open_transaction() {
        let (mut doc, _) = doc_with_history();
        let committed = doc.get_heads();
        doc.put(ROOT, "pending", 1).unwrap();
        let vp = doc.view_point();
        assert_ne!(vp.heads(), committed.as_slice());
        assert_eq!(vp.heads(), doc.get_heads().as_slice());
    }

    #[test]
    fn view_point_follows_isolation() {
        let (mut doc, before) = doc_with_history();
        let after = doc.get_heads();
        doc.isolate(&before);
        assert_eq!(doc.view_point(), doc.view_at(ViewPoint::from(&before)));
        doc.integrate();
        assert_eq!(doc.view_point(), doc.view_at(ViewPoint::from(&after)));
    }

    /// The same heads in a different order denote the same [`ViewPoint`], so
    /// the `before == after` short-circuit in `diff` fires.
    #[test]
    fn diff_equal_short_circuit_is_order_independent() {
        let mut doc = AutoCommit::new();
        doc.put(ROOT, "a", 1).unwrap();
        doc.commit();
        let mut other = doc.fork();
        other.put(ROOT, "b", 2).unwrap();
        other.commit();
        doc.put(ROOT, "c", 3).unwrap();
        doc.commit();
        doc.merge(&mut other).unwrap();
        let heads = doc.get_heads();
        assert_eq!(heads.len(), 2, "need two heads to permute");
        let reversed = vec![heads[1], heads[0]];
        assert!(doc.diff(heads.clone(), reversed.clone()).is_empty());
        assert!(doc.document().diff(heads, reversed).is_empty());
    }

    #[test]
    fn diff_cursor_is_a_view_point() {
        let (mut doc, _) = doc_with_history();
        doc.update_diff_cursor();
        assert_eq!(doc.diff_cursor(), doc.view_point());

        doc.put(ROOT, "later", 1).unwrap();
        doc.commit();
        assert_ne!(doc.diff_cursor(), doc.view_point());
        let _ = doc.diff_incremental();
        assert_eq!(doc.diff_cursor(), doc.view_point());

        doc.reset_diff_cursor();
        assert_eq!(doc.diff_cursor(), ViewPoint::default());
    }

    #[test]
    fn view_point_carries_the_write_frontier() {
        let (mut doc, _) = doc_with_history();
        let vp = doc.view_point();
        assert_eq!(vp.write_frontier(), Some(&doc.document().write_frontier()));
        assert_eq!(vp.heads(), doc.get_heads().as_slice());
    }

    #[test]
    fn view_at_gives_heads_the_current_write_frontier() {
        let (mut doc, before) = doc_with_history();
        let vp = doc.view_at(&before);
        assert_eq!(vp.heads(), before.as_slice());
        assert_eq!(vp.write_frontier(), Some(&doc.document().write_frontier()));
        // at the current heads it is exactly view_point()
        let heads = doc.get_heads();
        assert_eq!(doc.view_at(&heads), doc.view_point());
    }

    #[test]
    fn view_at_keeps_an_existing_write_frontier() {
        let (mut doc, before) = doc_with_history();
        let view = ViewPoint::from(&before).with_write_frontier(WriteFrontier::new());
        // mask someone so the document's frontier differs from the view's
        doc.mask_author(Author::from(vec![9u8; 4]), &[]);
        assert_ne!(doc.document().write_frontier(), WriteFrontier::new());
        assert_eq!(doc.view_at(view.clone()), view);
    }

    #[test]
    fn view_point_is_stable_across_frontier_changes() {
        let (mut doc, _) = doc_with_history();
        let taken = doc.view_point();
        doc.mask_author(Author::from(vec![9u8; 4]), &[]);
        assert_ne!(taken, doc.view_point());
        assert_eq!(taken.heads(), doc.view_point().heads());
    }

    #[test]
    fn following_view_point_is_not_structurally_equal_to_view_point() {
        let (mut doc, _) = doc_with_history();
        let heads = doc.get_heads();
        assert_ne!(ViewPoint::from(&heads), doc.view_point());
        assert!(
            ViewPoint::from(&heads).eq_under(&doc.view_point(), || doc.document().write_frontier())
        );
    }

    /// `diff(&heads, &heads)` has two following view points and
    /// `diff(view_point(), view_point())` two with a write-frontier. Both must
    /// still short-circuit, and so must the mixed case.
    #[test]
    fn diff_short_circuit_holds_with_and_without_a_write_frontier() {
        let (mut doc, _) = doc_with_history();
        let heads = doc.get_heads();
        let vp = doc.view_point();
        assert!(doc.diff(&heads, &heads).is_empty());
        assert!(doc.diff(vp.clone(), vp.clone()).is_empty());
        assert!(doc.diff(&heads, vp.clone()).is_empty());
        assert!(doc.diff(vp, &heads).is_empty());
    }

    /// The empty-to-current fast path must fire whether `after` follows the
    /// document or carries its current write-frontier. Both routes must agree
    /// with the historical path on `Automerge`.
    #[test]
    fn diff_fast_path_fires_with_and_without_a_write_frontier() {
        let (mut doc, _) = doc_with_history();
        let heads = doc.get_heads();
        let vp = doc.view_point();
        let expected = doc.document().clone().diff([], &heads);
        assert!(!expected.is_empty());
        assert_eq!(doc.diff([], &heads), expected);
        assert_eq!(doc.diff([], vp), expected);
    }
}
