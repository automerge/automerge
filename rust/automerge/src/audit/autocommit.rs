use std::ops::RangeBounds;

use crate::automerge::{DisableAuditModeError, EnableAuditModeError};
use crate::exid::ExId;
use crate::hash_retention::{Full, Retained};
use crate::op_set2::ChangeMetadata;
use crate::patches::Patch;
use crate::storage::VerificationMode;
use crate::tx::CommitOptions;
use crate::{
    ActorId, AnonymizeError, Author, AutomergeError, Change, ChangeHash, ChangeId, ObjType,
};
use crate::{OnPartialLoad, TextEncoding};

use super::automerge::{Automerge, Fragment, FragmentMeta, LoadOptions, SaveOptions};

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
/// [`Self`] implements [`ReadDoc`](crate::ReadDoc), which provides methods for reading values from the document.
///
/// ## Modifying a document
///
/// This type implements [`Transactable`](crate::transaction::Transactable) directly, so you can modify it using methods from [`Transactable`](crate::transaction::Transactable).
///
/// ## Synchronization
///
/// To synchronise use the `automerge-sync` crate, whose `AutoCommitSync` trait provides `sync()`.
///
/// ## Patches, maintaining materialized views
///
/// [`AutoCommit`] allows you to generate [`Patch`]es representing changes to the current state of
/// the document which you can use to maintain a materialized view of the current state. There are
/// several ways to use this. See the documentation on [`Self::diff()`] for more details, but the key
/// point to remember is that [`AutoCommit`] manages an internal "diff cursor" for you. This is a
/// representation of the heads of the document last time you called [`Self::diff_incremental()`]
/// but you can also manage it directly using [`Self::update_diff_cursor()`] and
/// [`Self::reset_diff_cursor()`].
///
/// ## Authors and Actors
///
/// See the ["Authors and Actors"](`Automerge#authors-and-actors`) docs.
#[derive(Debug, Clone)]
pub struct AutoCommit(
    pub(crate) crate::autocommit::AutoCommit<Full>,
    /// reported by `get_heads` until a commit moves the isolation on
    Option<IsolatedAt>,
);

#[derive(Debug, Clone)]
struct IsolatedAt {
    given: Vec<ChangeHash>,
    resolved: Vec<ChangeId>,
}

impl AutoCommit {
    fn wrap(doc: crate::autocommit::AutoCommit<Full>) -> Self {
        AutoCommit(doc, None)
    }
}

impl Default for AutoCommit {
    fn default() -> Self {
        Self::new()
    }
}

impl AutoCommit {
    pub fn new() -> AutoCommit {
        Self::new_with_encoding(TextEncoding::platform_default())
    }

    pub fn diff_opset(&self, other: &AutoCommit) -> Result<(), AutomergeError> {
        self.0.diff_opset(&other.0)
    }

    pub fn new_with_encoding(encoding: TextEncoding) -> AutoCommit {
        Self::from_config(crate::Config::default().text_encoding(encoding))
    }

    /// Create a document from construction-time choices.
    /// See [`Automerge::from_config`].
    pub fn from_config(config: crate::Config) -> AutoCommit {
        Self::wrap(crate::autocommit::AutoCommit::<Full>::from_doc(
            crate::automerge::Automerge::<Full>::with_config(config).with_manual_gc(),
            Vec::new(),
        ))
    }

    /// Return a copy of this document with its data anonymized.
    ///
    /// A signing document's copy is unsigned: a diagnostic without proofs or
    /// drafts.
    pub fn anonymize(&mut self) -> Result<Self, AnonymizeError> {
        Ok(Self::wrap(self.0.anonymize()?))
    }

    pub fn load(data: &[u8]) -> Result<Self, AutomergeError> {
        Self::load_with_options(data, LoadOptions::default())
    }

    pub fn load_unverified_heads(data: &[u8]) -> Result<Self, AutomergeError> {
        Self::load_with_options(
            data,
            LoadOptions::new().verification_mode(VerificationMode::DontCheck),
        )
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
        Ok(Self::wrap(crate::autocommit::AutoCommit::<Full>::load_as(
            data,
            options.into_next(),
        )?))
    }

    /// Erases the diff cursor created by [`Self::update_diff_cursor()`] and no
    /// longer indexes changes to the document.
    pub fn reset_diff_cursor(&mut self) {
        self.0.reset_diff_cursor()
    }

    /// Sets the [`Self::diff_cursor()`] to current heads of the document and will begin
    /// building an index with every change moving forward.
    ///
    /// If [`Self::diff()`] is called with [`Self::diff_cursor()`] as `before` and
    /// [`Self::get_heads`()] as `after` - the index will be used
    ///
    /// If the cursor is no longer needed it can be reset with
    /// [`Self::reset_diff_cursor()`]
    pub fn update_diff_cursor(&mut self) {
        self.0.update_diff_cursor()
    }

    /// Returns the cursor set by [`Self::update_diff_cursor()`]
    pub fn diff_cursor(&self) -> Vec<ChangeHash> {
        let ids = self.0.diff_cursor();
        super::hashes_of(&self.0.doc, &ids)
    }

    /// Generates a diff from `before` to `after`
    ///
    /// By default the diff requires a sequental scan of all the ops in the doc.
    ///
    /// To do a fast indexed diff `before` must equal [`Self::diff_cursor()`] and
    /// `after` must equal [`Self::get_heads()`]. The diff cursor is managed with
    /// [`Self::update_diff_cursor()`] and [`Self::reset_diff_cursor()`]
    ///
    /// Managing the diff index has a small but non-zero overhead.  It should be
    /// disabled if no longer needed.  If a signifigantly large change is applied
    /// to the document it may be faster to reset the index before applying it,
    /// doing an unindxed diff afterwards and then reenable the index.
    ///
    /// # Arguments
    ///
    /// * `before` - heads from [`Self::get_heads()`] at beginning point in the documents history
    /// * `after` - heads from [`Self::get_heads()`] at ending point in the documents history.
    ///
    /// Note: `before` and `after` do not have to be chronological.  Document state can move backward.
    /// Normal use might look like:
    ///
    /// # Example
    ///
    /// ```
    /// use automerge::{ AutoCommit };
    ///
    /// let mut doc = AutoCommit::new(); // or AutoCommit::load(data)
    /// // make some changes - use and update the index
    /// let heads = doc.get_heads();
    /// let diff_cursor = doc.diff_cursor();
    /// let patches = doc.diff(&diff_cursor, &heads);
    /// doc.update_diff_cursor();
    /// ```
    ///
    /// See [`Self::diff_incremental()`] for encapsulating this pattern.
    pub fn diff(
        &mut self,
        before: impl crate::HeadsOrViewpoint,
        after: impl crate::HeadsOrViewpoint,
    ) -> Vec<Patch> {
        let before = before.into_viewpoint(&self.0.doc);
        let after = after.into_viewpoint(&self.0.doc);
        self.0.diff(before, after).unwrap_or_default()
    }

    /// Generates a diff from `before` to `after` for a given `object`
    ///
    /// By default the diff requires a sequental scan of all the ops in the doc.
    ///
    /// [Self::diff()] is the equivelent to [Self::diff_obj(&ROOT, before, after)]
    ///
    /// Managing the diff index has a small but non-zero overhead.  It should be
    /// disabled if no longer needed.  If a signifigantly large change is applied
    /// to the document it may be faster to reset the index before applying it,
    /// doing an unindxed diff afterwards and then reenable the index.
    ///
    /// # Arguments
    ///
    /// * `obj` - The object to start the diff at.
    /// * `before` - heads or a [`Viewpoint`](crate::Viewpoint) at the beginning point
    /// * `after` - heads or a [`Viewpoint`](crate::Viewpoint) at the ending point
    /// * `recursive` - if false, do not also diff child objects
    ///
    /// Note: `before` and `after` do not have to be chronological.  Document state can move backward.
    pub fn diff_obj(
        &mut self,
        obj: &ExId,
        before: impl crate::HeadsOrViewpoint,
        after: impl crate::HeadsOrViewpoint,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        let before = before.into_viewpoint(&self.0.doc);
        let after = after.into_viewpoint(&self.0.doc);
        self.0.diff_obj(obj, before, after, recursive)
    }

    /// This is a convience function that encapsulates the following common pattern
    /// ```
    /// use automerge::AutoCommit;
    /// let mut doc = AutoCommit::new();
    /// // make some changes
    /// let heads = doc.get_heads();
    /// let diff_cursor = doc.diff_cursor();
    /// let patches = doc.diff(&diff_cursor, &heads);
    /// doc.update_diff_cursor();
    /// ```
    pub fn diff_incremental(&mut self) -> Vec<Patch> {
        self.0.diff_incremental()
    }

    /// Fork this document at the current point for use by `author`.
    ///
    /// The fork is a full copy with a fresh actor, like `fork`, whose local
    /// author is `author` instead of this document's. Unsigned documents
    /// accept any author, including `None`. Historical authors, proofs and the
    /// source document are never changed. Requesting this document's own
    /// author behaves exactly like `fork`.
    ///
    /// # Errors
    ///
    /// In required signing mode the new author must be a usable Ed25519 key
    /// ([`SigningAuthorError`]), and switching to a *different* author is only
    /// allowed once no local draft remains unpublished
    /// ([`SigningError::UnpublishedLocalChanges`]); retained incoming groups
    /// do not block. Publish the drafts first (see `signing_requests`) or keep
    /// the current author.
    ///
    /// [`SigningAuthorError`]: crate::SigningAuthorError
    /// [`SigningError::UnpublishedLocalChanges`]: crate::signature::error::SigningError::UnpublishedLocalChanges
    pub fn fork_with_author(
        &mut self,
        author: Option<Author<'static>>,
    ) -> Result<Self, AutomergeError> {
        Ok(Self::wrap(self.0.fork_with_author(author)?))
    }

    /// Create a full fork after validating all choices before closing pending
    /// edits. Rejection leaves the source and its pending edits unchanged.
    pub fn fork_with_options(
        &mut self,
        options: crate::ForkOptions,
    ) -> Result<Self, AutomergeError> {
        Ok(Self::wrap(self.0.fork_with_options(options)?))
    }

    pub fn fork(&mut self) -> Self {
        Self::wrap(self.0.fork())
    }

    /// Fork this document at the given heads, with a new actor ID.
    ///
    /// # Errors
    ///
    /// Fails in required signing mode
    /// ([`SigningError::ForkAtNotSupported`]): a historical view can't be
    /// signed.
    ///
    /// [`SigningError::ForkAtNotSupported`]: crate::signature::error::SigningError::ForkAtNotSupported
    pub fn fork_at(&mut self, heads: &[ChangeHash]) -> Result<Self, AutomergeError> {
        let ids = super::strict_ids(&self.0.doc, heads)?;
        Ok(Self::wrap(self.0.fork_at(&ids)?))
    }

    /// Get the inner document.
    #[doc(hidden)]
    pub fn document(&mut self) -> &Automerge {
        Automerge::from_next_ref(self.0.document())
    }

    /// Choose an actor, consuming this document. See [`Self::set_actor`].
    pub fn with_actor(mut self, actor: ActorId) -> Result<Self, AutomergeError> {
        self.0 = self.0.with_actor(actor)?;
        Ok(self)
    }

    /// Choose an actor, checking its identity before committing pending edits.
    ///
    /// Prefer automatic actor management. If later imports bind a previously
    /// unused selected actor to a different identity, the next local edit
    /// panics.
    ///
    /// # Errors
    ///
    /// Rejects an actor established under a different named or anonymous
    /// identity, leaving the transaction open and the current actor unchanged.
    #[deprecated(
        since = "0.13.0",
        note = "configure an Author and let Automerge manage actors"
    )]
    #[allow(deprecated)]
    pub fn set_actor(&mut self, actor: ActorId) -> Result<&mut Self, AutomergeError> {
        self.0.set_actor(actor)?;
        Ok(self)
    }

    /// Check actor identity without closing pending edits.
    pub fn check_actor_binding(&self, actor: &ActorId) -> Result<(), AutomergeError> {
        self.0.check_actor_binding(actor)
    }

    pub fn get_actor(&self) -> &ActorId {
        self.0.get_actor()
    }

    pub fn get_actors_for_author(&self, author: &Author<'_>) -> Vec<ActorId> {
        self.0.get_actors_for_author(author)
    }

    pub fn get_author_for_actor(&self, actor: &ActorId) -> Option<Author<'_>> {
        self.0.get_author_for_actor(actor)
    }

    pub fn get_author(&self) -> Option<&Author<'static>> {
        self.0.get_author()
    }

    /// Hide every change by `author` that is not in the history of `heads`.
    ///
    /// Until every one of `heads` is in the document the author is hidden
    /// entirely. Hidden changes, including this document's own author's, are
    /// still recorded, saved and synced; sequence positions refer to the
    /// visible document. Take a [`Self::viewpoint`] beforehand and call
    /// [`Self::diff`] to get the resulting patches.
    ///
    /// Rebuilds the document's indexes when the visible set changes.
    pub fn mask_author(&mut self, author: Author<'static>, heads: &[ChangeHash]) {
        self.__document_mut().mask_author(author, heads);
    }

    /// Stop hiding `author`'s changes.
    ///
    /// Rebuilds the document's indexes when the visible set changes.
    pub fn reveal_author(&mut self, author: &Author<'static>) {
        self.0.reveal_author(author);
    }

    /// Replace the write-frontier: hide each author's changes past their heads.
    pub fn set_write_frontier(
        &mut self,
        write_frontier: std::collections::HashMap<Author<'static>, Vec<ChangeHash>>,
    ) {
        self.__document_mut().set_write_frontier(write_frontier);
    }

    /// Whether `author` is masked, e.g. so an application can disable editing
    /// for a masked local author.
    pub fn is_author_masked(&self, author: &Author<'_>) -> bool {
        self.0.is_author_masked(author)
    }

    /// The write-frontier, per [`Author`], including boundaries this document
    /// has not received yet.
    pub fn get_write_frontier(
        &self,
    ) -> std::collections::HashMap<Author<'static>, Vec<ChangeHash>> {
        self.__document().get_write_frontier()
    }

    /// The document's current [`Viewpoint`](crate::Viewpoint).
    pub fn viewpoint(&mut self) -> crate::Viewpoint {
        self.0.viewpoint()
    }

    pub fn get_authors(&self) -> &[Author<'static>] {
        self.0.get_authors()
    }

    pub fn isolate(&mut self, heads: &[ChangeHash]) {
        let ids = super::known_ids(&self.0.doc, heads);
        // isolating at heads the document has cannot fail
        let _ = self.0.isolate(&ids);
        self.1 = Some(IsolatedAt {
            given: heads.to_vec(),
            resolved: ids,
        });
    }

    pub fn integrate(&mut self) {
        self.0.integrate();
        self.1 = None;
    }

    /// Load an incremental save of a document.
    ///
    /// Unlike [`Self::load()`] this imports changes into an existing document. It will work with both
    /// the output of [`Self::save()`] and [`Self::save_incremental()`]
    ///
    /// The return value is the number of ops which were applied, this is not useful and will
    /// change in future.
    pub fn load_incremental(&mut self, data: &[u8]) -> Result<usize, AutomergeError> {
        self.0.load_incremental(data)
    }

    /// EXPERIMENTAL: See [`crate::Automerge::apply_fragments`].
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn apply_fragments(&mut self, fragments: &[Fragment]) -> Result<(), AutomergeError> {
        self.0.ensure_transaction_closed();
        self.__document_mut().apply_fragments(fragments)
    }

    /// EXPERIMENTAL: [`Automerge::sync_fragments`] from the heads the last
    /// call, load or fork left this document at, moving them to the
    /// current heads.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn sync_fragments(
        &mut self,
        fragments: &[Fragment],
    ) -> Result<Vec<Fragment>, AutomergeError> {
        let (bytes, partial) = super::automerge::sync_parts(fragments);
        let out = self.0.sync_fragment_bytes(&bytes, partial)?;
        Ok(self.__document().audited_fragments(out))
    }

    /// Apply changes, or groups of changes each with its attached proof.
    ///
    /// Accepts anything convertible into a [`LoadedGroup`](crate::LoadedGroup):
    /// a [`Change`], or the bytes of one encoded group. In signing mode each
    /// group must carry its own complete proof; bare changes fail with
    /// [`SigningError::UnauthenticatedChanges`]. Unsigned documents reject
    /// signed input whole rather than strip its proof.
    ///
    /// [`SigningError::UnauthenticatedChanges`]: crate::signature::error::SigningError::UnauthenticatedChanges
    pub fn apply_changes<I>(&mut self, changes: I) -> Result<(), AutomergeError>
    where
        I: IntoIterator,
        I::Item: TryInto<crate::LoadedGroup>,
        AutomergeError: From<<I::Item as TryInto<crate::LoadedGroup>>::Error>,
    {
        let groups = changes
            .into_iter()
            .map(|item| item.try_into().map_err(AutomergeError::from))
            .collect::<Result<Vec<_>, _>>()?;
        self.0.apply_groups(groups)
    }

    /// Verify and insert signatures for applied changes, then complete
    /// publication once. See [`crate::signing`].
    pub fn insert_signatures(
        &mut self,
        inputs: impl IntoIterator<Item = (ChangeHash, crate::signature::ed25519::Signature)>,
    ) -> crate::SignatureBatchOutcome {
        self.0.insert_signatures(inputs)
    }

    /// Owned messages for every unsigned local draft. See [`crate::signing`].
    ///
    /// # Errors
    /// Returns a mode error for unsigned documents.
    pub fn signing_requests(
        &mut self,
    ) -> Result<crate::SigningRequests, crate::signing::error::SigningMode> {
        self.0.signing_requests()
    }

    /// Whether locally committed history still awaits publication.
    pub fn has_unpublished_changes(&self) -> bool {
        self.0.has_unpublished_changes()
    }

    /// Whether the document is in required signing mode.
    pub fn is_signing(&self) -> bool {
        self.0.is_signing()
    }

    /// [`Self::apply_changes`].
    pub fn apply_changes_batch<I>(&mut self, changes: I) -> Result<(), AutomergeError>
    where
        I: IntoIterator,
        I::Item: TryInto<crate::LoadedGroup>,
        AutomergeError: From<<I::Item as TryInto<crate::LoadedGroup>>::Error>,
    {
        self.apply_changes(changes)
    }

    /// Takes all the changes in `other` which are not in `self` and applies them
    ///
    /// Both documents must share a signing mode
    /// ([`SigningError::MergeModeMismatch`] otherwise). Between signing
    /// documents only `other`'s published history moves, with its proof;
    /// its local drafts stay with it.
    ///
    /// [`SigningError::MergeModeMismatch`]: crate::signature::error::SigningError::MergeModeMismatch
    pub fn merge(&mut self, other: &mut AutoCommit) -> Result<Vec<ChangeHash>, AutomergeError> {
        self.0.merge(&mut other.0)?;
        Ok(self.get_heads())
    }

    /// Save the entirety of this document in a compact form; see
    /// [`Self::save_with_options`].
    pub fn save(&mut self) -> Vec<u8> {
        self.save_with_options(SaveOptions::default())
    }

    /// Save the entirety of this document in a compact form.
    ///
    /// In required signing mode only *published* history is saved: its
    /// fragments, oldest first, each followed by the signatures chunk proving
    /// it (no bytes for an empty document). Local drafts and pending incoming
    /// groups are not saved and remain in the live document; check
    /// [`Self::has_unpublished_changes`] before shutdown. Neither the signing
    /// mode nor the published clock is saved: load with
    /// [`LoadOptions::signing`](crate::LoadOptions::signing) and the loader
    /// re-derives publication from the proofs. Unsigned loaders reject signed
    /// bytes.
    pub fn save_with_options(&mut self, options: SaveOptions) -> Vec<u8> {
        self.0.save_with_options(options.into_next())
    }

    /// Save the document and attempt to load it before returning - slow!
    pub fn save_and_verify(&mut self) -> Result<Vec<u8>, AutomergeError> {
        let bytes = self.save();
        self.0.doc.verify_saved(&bytes)?;
        Ok(bytes)
    }

    #[cfg(test)]
    pub fn debug_cmp(&self, other: &Self) {
        self.0.debug_cmp(&other.0)
    }

    /// Save this document, but don't run it through DEFLATE afterwards
    pub fn save_nocompress(&mut self) -> Vec<u8> {
        self.save_with_options(SaveOptions {
            deflate: false,
            ..Default::default()
        })
    }

    /// Save the changes since the last call to [`Self::save()`] or this, as
    /// one bundle: cheap to send right after a small edit. In required
    /// signing mode, as [`Self::save_after`].
    pub fn save_incremental(&mut self) -> Vec<u8> {
        self.0
            .save_incremental_with_options(SaveOptions::default().into_next())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Save everything which is not a (transitive) dependency of `heads`, as
    /// one bundle.
    ///
    /// In required signing mode the output holds only *published* history, as
    /// whole fragments each followed by its signatures chunk. A fragment is
    /// sent whole whenever any of its members lies outside the causal past of
    /// `heads`, so already-known changes and proofs may be resent; receivers
    /// ignore duplicates. Unpublished drafts are never sent.
    pub fn save_after(&mut self, heads: &[ChangeHash]) -> Vec<u8> {
        self.document().save_after(heads)
    }

    pub fn get_missing_deps(&mut self, heads: &[ChangeHash]) -> Vec<ChangeHash> {
        self.0
            .document()
            .missing_deps_with_queued(heads)
            .unwrap_or_default()
    }

    /// Get the last change made by this documents actor ID
    pub fn get_last_local_change(&mut self) -> Option<Change> {
        self.0.get_last_local_change_legacy().ok().flatten()
    }

    /// Get every applied change that is not a transitive dependency of
    /// `have_deps`.
    ///
    /// An inspector: in required signing mode it includes unpublished drafts
    /// and carries no proof, and a signing receiver rejects the bare changes.
    /// Transfer published history with [`Self::save`], [`Self::save_after`],
    /// [`Self::merge`] or fragments instead.
    pub fn get_changes(&mut self, have_deps: &[ChangeHash]) -> Vec<Change> {
        self.document().get_changes(have_deps)
    }

    pub fn get_changes_meta(&mut self, have_deps: &[ChangeHash]) -> Vec<ChangeMetadata<'_>> {
        self.document().get_changes_meta(have_deps)
    }

    pub fn get_change_by_hash(&mut self, hash: &ChangeHash) -> Option<Change> {
        self.0.get_change_by_hash(hash).ok().flatten()
    }

    /// The change identified by `id`, or `None` if this document does not
    /// contain it.
    pub fn get_change_by_id(&mut self, id: &ChangeId) -> Option<Change> {
        self.0
            .get_change_by_id(id)
            .expect("an audited document keeps every hash a change embeds")
    }

    /// Whether this document contains the change with `hash`.
    pub fn has_change(&mut self, hash: &ChangeHash) -> bool {
        self.0
            .document()
            .has_change(hash)
            .expect("an audited document keeps every hash")
    }

    pub fn get_change_meta_by_hash(&mut self, hash: &ChangeHash) -> Option<ChangeMetadata<'_>> {
        self.document().get_change_meta_by_hash(hash)
    }

    /// Get changes in `other` that are not in `self`
    pub fn get_changes_added(&mut self, other: &mut Self) -> Vec<Change> {
        let theirs = other.0.document();
        self.0.document().changes_added_by_hash(theirs)
    }

    #[doc(hidden)]
    pub fn import(&self, s: &str) -> Result<(ExId, ObjType), AutomergeError> {
        self.0.import(s)
    }

    #[doc(hidden)]
    pub fn import_obj(&self, s: &str) -> Result<ExId, AutomergeError> {
        self.0.import_obj(s)
    }

    #[doc(hidden)]
    pub fn dump(&mut self) {
        self.0.dump()
    }

    /// EXPERIMENTAL: See [`crate::Automerge::fragments`].
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments<R: RangeBounds<usize>>(&self, levels: R) -> Vec<Fragment> {
        self.__document().fragments(levels)
    }

    /// EXPERIMENTAL: See [`crate::Automerge::fragments_meta`].
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_meta<R: RangeBounds<usize>>(&self, levels: R) -> Vec<FragmentMeta> {
        self.__document().fragments_meta(levels)
    }

    /// EXPERIMENTAL: See [`crate::Automerge::fragments_after`].
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_after(
        &self,
        heads: &[ChangeHash],
        partial: bool,
    ) -> Result<Vec<Fragment>, AutomergeError> {
        self.__document().fragments_after(heads, partial)
    }

    /// EXPERIMENTAL: See [`crate::Automerge::fragments_after_meta`].
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_after_meta(
        &self,
        heads: &[ChangeHash],
        partial: bool,
    ) -> Result<Vec<FragmentMeta>, AutomergeError> {
        self.__document().fragments_after_meta(heads, partial)
    }

    /// EXPERIMENTAL: Return the fragment with the given head hash, if any.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn get_fragment(&self, head: ChangeHash) -> Option<Fragment> {
        self.__document().get_fragment(head)
    }

    /// EXPERIMENTAL: See [`crate::Automerge::get_fragment_meta`].
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn get_fragment_meta(&self, head: ChangeHash) -> Option<FragmentMeta> {
        self.__document().get_fragment_meta(head)
    }

    /// Get the current heads of the document.
    ///
    /// This closes the transaction first, if one is in progress.
    pub fn get_heads(&mut self) -> Vec<ChangeHash> {
        if self.0.isolation.is_none() {
            return self.0.get_head_hashes();
        }
        let ids = self.0.get_heads();
        match &self.1 {
            Some(IsolatedAt { given, resolved }) if *resolved == ids => given.clone(),
            _ => super::hashes_of(&self.0.doc, &ids),
        }
    }

    /// Commit any uncommitted changes
    ///
    /// Returns [`None`] if there were no operations to commit
    pub fn commit(&mut self) -> Option<ChangeHash> {
        let id = self.0.commit()?;
        Some(super::hashes_of(&self.0.doc, &[id])[0])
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
        let id = self.0.commit_with(options)?;
        Some(super::hashes_of(&self.0.doc, &[id])[0])
    }

    /// Remove any changes that have been made in the current transaction from the document
    pub fn rollback(&mut self) -> usize {
        self.0.rollback()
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
        let id = self.0.empty_change(options);
        super::hashes_of(&self.0.doc, &[id])[0]
    }

    /// Get the hash of the change that contains the given `opid`.
    ///
    /// Returns [`None`] if the `opid`:
    /// - Is the root object id
    /// - Does not exist in this document
    /// - Is for an operation in a transaction
    pub fn hash_for_opid(&self, opid: &ExId) -> Option<ChangeHash> {
        self.__document().hash_for_opid(opid)
    }

    /// EXPERIMENTAL: See [`crate::Automerge::fragments_from_meta`].
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_from_meta<I: IntoIterator<Item = FragmentMeta>>(
        &self,
        metas: I,
    ) -> Result<Vec<Fragment>, AutomergeError> {
        self.__document().fragments_from_meta(metas)
    }

    /// Convert to the [`next`](crate::next) API, which keeps only the hashes a
    /// document needs and names history by [`ChangeId`].
    ///
    /// # Errors
    ///
    /// [`SigningError::AuditModeRequired`](crate::signature::error::SigningError::AuditModeRequired)
    /// for a signing document, which comes back unchanged inside the error.
    pub fn into_next(self) -> Result<crate::next::AutoCommit, DisableAuditModeError<Self>> {
        self.0
            .disable_audit_mode()
            .map_err(|e| DisableAuditModeError {
                error: e.error,
                doc: Box::new(AutoCommit::wrap(*e.doc)),
            })
    }

    /// The document as it stands, without committing an open transaction,
    /// for the `automerge-sync` crate.
    #[doc(hidden)]
    pub fn __document(&self) -> &Automerge {
        Automerge::from_next_ref(&self.0.doc)
    }

    /// The document, with any open transaction committed first, for the
    /// `automerge-sync` crate.
    #[doc(hidden)]
    pub fn __document_mut(&mut self) -> &mut Automerge {
        Automerge::from_next_mut(self.0.document_mut())
    }
}

impl super::AuditWrapper for AutoCommit {
    type Next = crate::autocommit::AutoCommit<Full>;

    fn next(&self) -> &Self::Next {
        &self.0
    }

    fn next_mut(&mut self) -> &mut Self::Next {
        &mut self.0
    }

    fn doc(&self) -> &crate::automerge::Automerge<Full> {
        &self.0.doc
    }
}

impl crate::autocommit::AutoCommit<Full> {
    /// Convert to the audited API.
    pub fn into_audit(self) -> AutoCommit {
        AutoCommit::wrap(self)
    }
}

impl crate::autocommit::AutoCommit<Retained> {
    /// Convert to the audited API, recomputing and keeping the hash of every
    /// change in the document's history.
    ///
    /// Fails if a hash the document already held does not match the
    /// change it names; the document then comes back unchanged, inside
    /// the error.
    pub fn into_audit(self) -> Result<AutoCommit, EnableAuditModeError<Self>> {
        self.enable_audit_mode().map(AutoCommit::wrap)
    }
}
