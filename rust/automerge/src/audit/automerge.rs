use std::ops::RangeBounds;

use crate::automerge::{DisableAuditModeError, EnableAuditModeError};
use crate::exid::ExId;
use crate::hash_retention::{Full, Retained};
use crate::op_set2::ChangeMetadata;
use crate::patches::Patch;
use crate::storage::VerificationMode;
use crate::tx::CommitOptions;
use crate::write_frontier::FrontierHead;
use crate::{hydrate, ActorId, Author, AutomergeError, Change, ChangeHash, ObjType, TextEncoding};
use crate::{OnPartialLoad, StringMigration};

use super::transaction::{self, Failure, OwnedTransaction, Success, Transaction};

/// Options to pass to [`Automerge::load_with_options()`] and [`crate::AutoCommit::load_with_options()`]
#[derive(Debug)]
pub struct LoadOptions {
    on_partial_load: OnPartialLoad,
    verification_mode: VerificationMode,
    string_migration: StringMigration,
    text_encoding: TextEncoding,
    author: Option<Author<'static>>,
    write_frontier: std::collections::HashMap<Author<'static>, Vec<ChangeHash>>,
    attested: Option<crate::signature::ed25519::VerifyingAuthor<'static>>,
}

impl LoadOptions {
    pub fn new() -> LoadOptions {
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

    /// Whether to check the document is well formed
    ///
    /// The default is [`VerificationMode::Check`]
    pub fn verification_mode(self, verification_mode: VerificationMode) -> Self {
        Self {
            verification_mode,
            ..self
        }
    }

    /// Whether to convert [`ScalarValue::Str`](crate::ScalarValue::Str)s in the loaded document to [`ObjType::Text`]
    ///
    /// Until version 2.1.0 of the javascript library strings (as in, the native string of the JS
    /// runtime) were represented in the document as [`ScalarValue::Str`](crate::ScalarValue::Str) and there was a special
    /// JS class called `Text` which users were expected to use for [`ObjType::Text`]. In `2.1.0`
    /// we changed this so that native strings were represented as [`ObjType::Text`] and
    /// [`ScalarValue::Str`](crate::ScalarValue::Str) was represented as a special `RawString` class. This means
    /// that upgrading the application code to use the new API would require either
    ///
    /// a) Maintaining two code paths in the application to deal with both `string` and `RawString`
    ///    types
    /// b) Writing a migration script to convert all `RawString` types to `string`
    ///
    /// The latter is logic which is the same for all applications so we implement it in the
    /// library for convenience. The way this works is that after loading the document we iterate
    /// through all visible [`ScalarValue::Str`](crate::ScalarValue::Str) values and emit a change which creates a new
    /// [`ObjType::Text`] at the same path with the same content.
    ///
    /// Under [`LoadOptions::attested`] the migration change is ordinary new
    /// local work authored by the configured author: an unpublished draft
    /// with a signing request, omitted from saves until signed, while the
    /// loaded history remains published.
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

    pub fn author(self, author: Author<'static>) -> Self {
        Self {
            author: Some(author),
            attested: None,
            ..self
        }
    }

    /// Load as an attested document with `author` as the local author,
    /// admitting only canonical groups with complete proof. Replaces a
    /// previous [`Self::author`] choice.
    ///
    /// # Errors
    ///
    /// Returns [`crate::AttestationAuthorError`] if `author` is not a usable
    /// Ed25519 key.
    pub fn attested(self, author: Author<'static>) -> Result<Self, crate::AttestationAuthorError> {
        let verifier = crate::config::verifying_author(author.clone())?;
        Ok(Self {
            author: Some(author),
            attested: Some(verifier),
            ..self
        })
    }

    /// The write-frontier to apply to the loaded document. See
    /// [`Automerge::set_write_frontier`].
    pub fn write_frontier(
        self,
        write_frontier: std::collections::HashMap<Author<'static>, Vec<ChangeHash>>,
    ) -> Self {
        Self {
            write_frontier,
            ..self
        }
    }
}

impl LoadOptions {
    #[allow(deprecated)]
    pub(crate) fn into_next(self) -> crate::automerge::LoadOptions {
        let options = crate::automerge::LoadOptions::new()
            .on_partial_load(self.on_partial_load)
            .verification_mode(self.verification_mode)
            .migrate_strings(self.string_migration)
            .text_encoding(self.text_encoding)
            .write_frontier_boundaries(crate::write_frontier::WriteFrontier::from(
                self.write_frontier,
            ));
        let mut options = match self.author {
            Some(author) => options.author(author),
            None => options,
        };
        options.attested = self.attested;
        options
    }
}

impl std::default::Default for LoadOptions {
    fn default() -> Self {
        Self {
            on_partial_load: OnPartialLoad::Error,
            verification_mode: VerificationMode::Check,
            string_migration: StringMigration::NoMigration,
            text_encoding: TextEncoding::platform_default(),
            author: None,
            write_frontier: std::collections::HashMap::new(),
            attested: None,
        }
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
    pub(crate) fn into_next(self) -> crate::automerge::SaveOptions {
        crate::automerge::SaveOptions {
            deflate: self.deflate,
            retain_orphans: self.retain_orphans,
            format: crate::automerge::SaveFormat::Legacy,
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

/// EXPERIMENTAL: A section of the change graph identified by its head hash.
///
/// This is an experimental API, it may change or be removed without warning.
#[doc(hidden)]
#[derive(Debug, PartialEq, Clone)]
pub struct FragmentMeta {
    pub head: ChangeHash,
    pub level: usize,
    pub boundary: Vec<ChangeHash>,
    pub checkpoints: Vec<ChangeHash>,
    pub members: Vec<ChangeHash>,
}

impl FragmentMeta {
    /// The number of changes in the fragment.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Never true of a fragment a document lists, which holds at least its
    /// head.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Whether this is the whole fragment its head's hash gives rather than
    /// part of one: no boundary hash has a lower
    /// [`fragment_level`](ChangeHash::fragment_level) than the head. Reads
    /// only the head and boundary hashes.
    pub fn is_whole(&self) -> bool {
        let level = self.head.fragment_level();
        self.boundary.iter().all(|b| b.fragment_level() >= level)
    }

    pub(crate) fn into_next(
        self,
        doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
    ) -> crate::change_graph::FragmentMeta {
        crate::change_graph::FragmentMeta {
            head: self.head,
            level: self.level,
            boundary: self.boundary,
            checkpoints: self.checkpoints,
            members: super::known_ids(doc, &self.members),
        }
    }

    pub(crate) fn from_next(
        doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
        f: crate::change_graph::FragmentMeta,
    ) -> Self {
        Self {
            head: f.head,
            level: f.level,
            boundary: f.boundary,
            checkpoints: f.checkpoints,
            members: super::hashes_of(doc, &f.members),
        }
    }
}

/// EXPERIMENTAL: A [`FragmentMeta`] and its changes, encoded as a bundle.
///
/// This is an experimental API, it may change or be removed without warning.
#[doc(hidden)]
#[derive(Debug, PartialEq, Clone)]
pub struct Fragment {
    pub meta: FragmentMeta,
    pub bytes: Vec<u8>,
}

impl Fragment {
    /// The number of changes in the fragment.
    pub fn len(&self) -> usize {
        self.meta.len()
    }

    /// Never true of a fragment a document lists, which holds at least its
    /// head.
    pub fn is_empty(&self) -> bool {
        self.meta.is_empty()
    }

    fn from_next(
        doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
        f: crate::change_graph::Fragment,
    ) -> Self {
        Self {
            meta: FragmentMeta::from_next(doc, f.meta),
            bytes: f.bytes,
        }
    }
}

/// An automerge document which does not manage transactions for you.
///
/// ## Creating, loading, merging and forking documents
///
/// A new document can be created with [`Self::new()`], which will create a document with a random
/// [`ActorId`]. Existing documents can be loaded with [`Self::load()`], or [`Self::load_with_options()`].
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
/// ## Modifying a document (Transactions)
///
/// [`Automerge`] provides an interface for viewing and modifying automerge documents which does
/// not manage transactions for you. To create changes you use either [`Automerge::transaction()`] or
/// [`Automerge::transact()`] (or the `_with` variants).
///
/// ## Sync
///
/// The sync protocol lives in the `automerge-sync` crate, which implements its `SyncDoc` trait
/// for this type.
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
#[derive(Debug, Clone)]
#[repr(transparent)]
pub struct Automerge(pub(crate) crate::automerge::Automerge<Full, crate::signing::Runtime>);

impl Automerge {
    /// Create a new document with a random actor id.
    pub fn new() -> Self {
        Self(
            crate::automerge::Automerge::<Full, crate::signing::Runtime>::empty(
                TextEncoding::platform_default(),
            ),
        )
    }

    /// Return a copy of this document with its data anonymized.
    ///
    /// An attested document's copy is unsigned: a diagnostic without proofs or
    /// drafts.
    pub fn anonymize(&self) -> Result<Self, crate::AnonymizeError> {
        Ok(Self(self.0.anonymize()?))
    }

    /// Like [`Self::anonymize`], but deterministic: anonymizing the same
    /// document with the same `seed` always produces the same result,
    /// including the same rewritten change hashes.
    pub fn anonymize_with_seed(&self, seed: [u8; 32]) -> Result<Self, crate::AnonymizeError> {
        Ok(Self(self.0.anonymize_with_seed(seed)?))
    }

    /// Overwrite the keys of the root object with the values from `value`
    ///
    /// This is useful to initialize an empty document with a large initial
    /// value. Note that existing keys which are not in `value` are left as is
    pub fn init_from_hydrate(&mut self, value: &crate::hydrate::Map) -> Result<(), AutomergeError> {
        self.0.init_from_hydrate(value)
    }

    pub fn new_with_encoding(encoding: TextEncoding) -> Self {
        Self(crate::automerge::Automerge::<Full, crate::signing::Runtime>::empty(encoding))
    }

    /// Create a document from construction-time choices.
    pub fn from_config(config: crate::Config) -> Self {
        Self(crate::automerge::Automerge::<Full, crate::signing::Runtime>::with_config(config))
    }

    /// Whether this document has any operations
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Choose an actor for this document, consuming it. See [`Self::set_actor`].
    ///
    /// # Errors
    ///
    /// Fails if the actor's established identity differs from the local author.
    #[deprecated(
        since = "0.13.0",
        note = "configure an Author and let Automerge manage actors"
    )]
    pub fn with_actor(mut self, actor: ActorId) -> Result<Self, AutomergeError> {
        self.0.select_actor(actor)?;
        Ok(self)
    }

    /// Choose an actor without changing its established author association.
    ///
    /// Prefer automatic actor management. If later imports bind a previously
    /// unused selected actor to a different identity, starting a local
    /// transaction panics rather than continuing that identity's chain.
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
        self.0.select_actor(actor)?;
        Ok(self)
    }

    /// Check actor identity without selecting it.
    pub fn check_actor_binding(&self, actor: &ActorId) -> Result<(), AutomergeError> {
        self.0.check_actor_binding(actor)
    }

    /// Get the current author of this document.
    pub fn get_author(&self) -> Option<&Author<'static>> {
        self.0.get_author()
    }

    /// Hide every change by `author` that is not in the history of `heads`.
    ///
    /// Until every one of `heads` is in the document the author is hidden
    /// entirely. Hidden changes, including this document's own author's, are
    /// still recorded, saved and synced; sequence positions refer to the
    /// visible document. Take a [`Self::view_point`] beforehand and call
    /// [`Self::diff`] to get the resulting patches.
    ///
    /// Rebuilds the document's indexes when the visible set changes.
    pub fn mask_author(&mut self, author: Author<'static>, heads: &[ChangeHash]) {
        let heads = heads.iter().map(|h| FrontierHead::Hash(*h)).collect();
        self.0.mask_author_boundaries(author, heads);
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
        self.0
            .set_write_frontier_boundaries(crate::write_frontier::WriteFrontier::from(
                write_frontier,
            ));
    }

    /// Whether `author` is masked, e.g. so an application can disable editing
    /// for a masked local author.
    pub fn is_author_masked(&self, author: &Author<'_>) -> bool {
        self.0.is_author_masked(author)
    }

    /// Replace the write-frontier: hide each author's changes past their heads.
    pub fn with_write_frontier(
        mut self,
        write_frontier: std::collections::HashMap<Author<'static>, Vec<ChangeHash>>,
    ) -> Self {
        self.set_write_frontier(write_frontier);
        self
    }

    /// The write-frontier, per [`Author`], including boundaries this document
    /// has not received yet.
    pub fn get_write_frontier(
        &self,
    ) -> std::collections::HashMap<Author<'static>, Vec<ChangeHash>> {
        self.write_frontier().get_write_frontier().clone()
    }

    /// Return the current [`WriteFrontier`](crate::WriteFrontier) policy.
    pub fn write_frontier(&self) -> crate::WriteFrontier {
        super::hash_frontier(&self.0, self.0.frontier_policy())
    }

    /// Test oracle: the current view read through the filtered, non-indexed
    /// path.
    #[doc(hidden)]
    pub fn read_forced_slow_hydrate(&self) -> crate::hydrate::Value {
        self.0.read_forced_slow_hydrate()
    }

    /// The [`ViewPoint`](crate::ViewPoint) of the current state of this
    /// document: its current heads and write-frontier.
    ///
    /// This provides a way to snapshot the document before later changes. That
    /// is, if the document undergoes further changes, the previous state could
    /// be read again by using the view point.
    pub fn view_point(&self) -> crate::ViewPoint {
        crate::ViewPoint::new(self.get_heads()).with_write_frontier(self.write_frontier())
    }

    /// A [`ViewPoint`](crate::ViewPoint) built from heads alone follows the
    /// document's write-frontier at whatever time it is read. This pins such
    /// a view point to the document's current write-frontier; one which
    /// already has a write-frontier is returned unchanged.
    pub fn view_at(&self, at: impl Into<crate::ViewPoint>) -> crate::ViewPoint {
        at.into().or_write_frontier(|| self.write_frontier())
    }

    pub fn get_actors_for_author(&self, author: &Author<'_>) -> Vec<ActorId> {
        self.0.get_actors_for_author(author)
    }

    pub fn get_authors(&self) -> &[Author<'static>] {
        self.0.get_authors()
    }

    pub fn get_author_for_actor(&self, actor: &ActorId) -> Option<Author<'_>> {
        self.0.get_author_for_actor(actor)
    }

    /// Get the current actor id of this document.
    pub fn get_actor(&self) -> &ActorId {
        self.0.get_actor()
    }

    /// Start a transaction.
    pub fn transaction(&mut self) -> Transaction<'_> {
        Transaction(self.0.transaction())
    }

    /// Start a transaction isolated at a given heads
    pub fn transaction_at(
        &mut self,
        heads: &[ChangeHash],
    ) -> Result<Transaction<'_>, AutomergeError> {
        let ids = super::known_ids(&self.0, heads);
        Ok(Transaction(self.0.transaction_at(&ids)?))
    }

    /// Start a transaction that owns the document, consuming `self`.
    ///
    /// This is useful when the transaction must be `'static` (e.g. storing across an FFI
    /// boundary or in a struct that requires `'static`). The document is returned when the
    /// transaction is committed or rolled back.
    ///
    /// # Arguments
    /// * `heads` - An optional set of heads to isolate this transaction at, or `None` to use the
    ///   current heads of the document
    pub fn into_transaction(
        self,
        heads: Option<&[ChangeHash]>,
    ) -> Result<OwnedTransaction, AutomergeError> {
        let ids = heads.map(|h| super::known_ids(&self.0, h));
        Ok(OwnedTransaction(self.0.into_transaction(ids.as_deref())?))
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
        self.transact_with_impl(Some(c), f)
    }

    /// Generate an empty change
    ///
    /// The main reason to do this is if you want to create a "merge commit", which is a change
    /// that has all the current heads of the document as dependencies.
    pub fn empty_commit(&mut self, opts: CommitOptions) -> ChangeHash {
        let id = self.0.empty_commit(opts);
        super::hashes_of(&self.0, &[id])[0]
    }

    /// Fork this document at the current point for use by `author`.
    ///
    /// The fork is a full copy with a fresh actor, like `fork`, whose local
    /// author is `author` instead of this document's. Unattested documents
    /// accept any author, including `None`. Historical authors, proofs and the
    /// source document are never changed. Requesting this document's own
    /// author behaves exactly like `fork`.
    ///
    /// # Errors
    ///
    /// In an attested document the new author must be a usable Ed25519 key
    /// ([`AttestationAuthorError`]), and switching to a *different* author is only
    /// allowed once no local draft remains unpublished
    /// ([`AttestationError::UnpublishedLocalChanges`]); retained incoming groups
    /// do not block. Publish the drafts first (see `signing_requests`) or keep
    /// the current author.
    ///
    /// [`AttestationAuthorError`]: crate::AttestationAuthorError
    /// [`AttestationError::UnpublishedLocalChanges`]: crate::signature::error::AttestationError::UnpublishedLocalChanges
    pub fn fork_with_author(
        &self,
        author: Option<Author<'static>>,
    ) -> Result<Self, AutomergeError> {
        Ok(Self(self.0.fork_with_author(author)?))
    }

    /// Create a full writable fork after checking author and actor choices.
    ///
    /// # Errors
    ///
    /// Rejects an actor whose established identity differs from the fork's
    /// author. Rejection leaves the source unchanged.
    pub fn fork_with_options(&self, options: crate::ForkOptions) -> Result<Self, AutomergeError> {
        Ok(Self(self.0.fork_with_options(options)?))
    }

    /// Fork this document at the current point with a fresh actor and the same author.
    pub fn fork(&self) -> Self {
        Self(self.0.fork())
    }

    /// Fork this document at the given heads
    ///
    /// This will create a new actor ID for the forked document.
    ///
    /// The fork reads under the write-frontier of `at`; heads, or a view
    /// point without a write-frontier, carry the document's.
    ///
    /// # Errors
    ///
    /// Fails in an attested document
    /// ([`AttestationError::ForkAtNotSupported`]): a historical view can't be
    /// signed.
    ///
    /// [`AttestationError::ForkAtNotSupported`]: crate::signature::error::AttestationError::ForkAtNotSupported
    pub fn fork_at(&self, at: impl Into<crate::ViewPoint>) -> Result<Self, AutomergeError> {
        let at = at.into();
        let ids = super::strict_ids(&self.0, at.heads())?;
        let write_frontier = match at.write_frontier() {
            Some(frontier) => frontier.get_write_frontier().clone().into(),
            None => self.0.frontier_policy().clone(),
        };
        Ok(Self(self.0.fork_at_under(&ids, write_frontier)?))
    }

    pub fn diff_opset(&self, other: &Self) -> Result<(), AutomergeError> {
        self.0.diff_opset(&other.0)
    }

    /// Load a document.
    pub fn load(data: &[u8]) -> Result<Self, AutomergeError> {
        Self::load_with_options(data, LoadOptions::default())
    }

    /// Load a document without checking it is well formed, as far as it
    /// can be loaded: see [`VerificationMode::DontCheck`].
    ///
    /// This is useful for debugging as it allows you to examine a corrupted document.
    ///
    /// The resulting document is only intended for inspection (e.g. with
    /// [`crate::ReadDoc`] methods): there is no guarantee that other operations
    /// will work on it. In particular, [`Automerge::save`] may panic.
    pub fn load_unverified_heads(data: &[u8]) -> Result<Self, AutomergeError> {
        Self::load_with_options(
            data,
            LoadOptions::new().verification_mode(VerificationMode::DontCheck),
        )
    }

    /// Load a document, with options
    ///
    /// # Arguments
    /// * `data` - The data to load
    /// * `options` - The options to use when loading
    #[tracing::instrument(skip(data), err)]
    pub fn load_with_options(data: &[u8], options: LoadOptions) -> Result<Self, AutomergeError> {
        Ok(Self(crate::automerge::Automerge::<
            Full,
            crate::signing::Runtime,
        >::load_as(data, options.into_next())?))
    }

    /// Best-effort rescue for documents which fail strict loading.
    ///
    /// This returns only the current hydrated value and does not preserve the original change graph.
    /// Signed data fails with [`AttestationError::RescueNotSupported`] rather than being presented as
    /// if it had loaded without its guarantees.
    ///
    /// [`AttestationError::RescueNotSupported`]: crate::signature::error::AttestationError::RescueNotSupported
    pub fn rescue(data: &[u8]) -> Result<hydrate::Value, AutomergeError> {
        crate::automerge::Automerge::rescue(data)
    }

    /// Get a set of [`Patch`]es which materialize the current state of the document
    ///
    /// This is a convienence method for [`doc.diff(&[], current_heads)`][diff]
    ///
    /// [diff]: Self::diff()
    pub fn current_state(&self) -> Vec<Patch> {
        self.0.current_state()
    }

    /// Load an incremental save of a document.
    ///
    /// Unlike [`Self::load()`] this imports changes into an existing document. It will work with
    /// both the output of [`Self::save()`] and [`Self::save_after()`]
    ///
    /// The return value is the number of ops which were applied, this is not useful and will
    /// change in future.
    pub fn load_incremental(&mut self, data: &[u8]) -> Result<usize, AutomergeError> {
        self.0.load_incremental(data)
    }

    /// EXPERIMENTAL: [`Self::load_incremental`] of the fragments' bytes.
    /// The metadata is not checked against the bytes.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn apply_fragments(&mut self, fragments: &[Fragment]) -> Result<(), AutomergeError> {
        let bytes: Vec<u8> = fragments.iter().flat_map(|f| &f.bytes).copied().collect();
        self.load_incremental(&bytes)?;
        Ok(())
    }

    /// EXPERIMENTAL: Exchanges fragments with a peer that holds `heads`.
    /// Applies `fragments` and returns [`Self::fragments_after`]`(heads, true)`
    /// as it was before them, followed by the whole fragment for each of
    /// `fragments` that is only part of one, as
    /// [`FragmentMeta::is_whole`] tells. Encodes each whole fragment it
    /// returns, so one over a long history costs about as much as saving it.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn sync_fragments(
        &mut self,
        fragments: &[Fragment],
        heads: &[ChangeHash],
    ) -> Result<Vec<Fragment>, AutomergeError> {
        let (bytes, partial) = sync_parts(fragments);
        let ids = super::known_ids(&self.0, heads);
        let out = self.0.sync_fragment_bytes(&bytes, partial, &ids)?;
        Ok(self.audited_fragments(out))
    }

    /// Apply changes, or groups of changes each with its attached proof.
    ///
    /// Idempotent: changes already applied are ignored.
    ///
    /// Accepts anything convertible into a [`LoadedGroup`](crate::LoadedGroup):
    /// a [`Change`], or the bytes of one encoded group. In an attested document each
    /// group must carry its own complete proof; bare changes fail with
    /// [`AttestationError::UnauthenticatedChanges`]. Unattested documents reject
    /// signed input whole rather than strip its proof.
    ///
    /// [`AttestationError::UnauthenticatedChanges`]: crate::signature::error::AttestationError::UnauthenticatedChanges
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
    /// publication once. See [`crate::attestation`].
    pub fn insert_signatures(
        &mut self,
        inputs: impl IntoIterator<Item = (ChangeHash, crate::signature::ed25519::Signature)>,
    ) -> crate::SignatureBatchOutcome {
        self.0.insert_signatures(inputs)
    }

    /// Owned messages for every unsigned local draft. See [`crate::attestation`].
    ///
    /// # Errors
    /// Returns a mode error for unattested documents.
    pub fn signing_requests(
        &mut self,
    ) -> Result<crate::SigningRequests, crate::attestation::error::NotAttested> {
        self.0.signing_requests()
    }

    /// Whether locally committed history still awaits publication.
    pub fn has_unpublished_changes(&self) -> bool {
        self.0.has_unpublished_changes()
    }

    /// Whether the document is in an attested document.
    pub fn is_attested(&self) -> bool {
        self.0.is_attested()
    }

    /// Takes all the changes in `other` which are not in `self` and applies them
    ///
    /// Both documents must agree on attestation
    /// ([`AttestationError::MergeModeMismatch`] otherwise). Between signing
    /// documents only `other`'s published history moves, with its proof;
    /// its local drafts stay with it.
    ///
    /// [`AttestationError::MergeModeMismatch`]: crate::signature::error::AttestationError::MergeModeMismatch
    pub fn merge(&mut self, other: &mut Self) -> Result<Vec<ChangeHash>, AutomergeError> {
        self.0.merge(&mut other.0)?;
        Ok(self.get_heads())
    }

    /// Save the entirety of this document in a compact form.
    ///
    /// In an attested document only *published* history is saved: its
    /// fragments, oldest first, each followed by the signatures chunk proving
    /// it (no bytes for an empty document). Local drafts and pending incoming
    /// groups are not saved and remain in the live document; check
    /// [`Self::has_unpublished_changes`] before shutdown. Neither the signing
    /// mode nor the published clock is saved: load with
    /// [`LoadOptions::attested`](crate::LoadOptions::attested) and the loader
    /// re-derives publication from the proofs. Unsigned loaders reject signed
    /// bytes.
    pub fn save_with_options(&self, options: SaveOptions) -> Vec<u8> {
        self.0.save_with_options(options.into_next())
    }

    #[cfg(test)]
    pub fn debug_cmp(&self, other: &Self) {
        self.0.debug_cmp(&other.0)
    }

    /// Save the entirety of this document in a compact form; see
    /// [`Self::save_with_options`].
    pub fn save(&self) -> Vec<u8> {
        self.save_with_options(SaveOptions::default())
    }

    /// Save the document and attempt to load it before returning - slow!
    pub fn save_and_verify(&self) -> Result<Vec<u8>, AutomergeError> {
        let bytes = self.save();
        self.0.verify_saved(&bytes)?;
        Ok(bytes)
    }

    /// Save this document, but don't run it through `DEFLATE` afterwards
    pub fn save_nocompress(&self) -> Vec<u8> {
        self.save_with_options(SaveOptions {
            deflate: false,
            ..Default::default()
        })
    }

    /// Save the changes since the given heads, as one bundle: cheap to send
    /// right after a small edit.
    ///
    /// In an attested document the output holds only *published* history, as
    /// whole fragments each followed by its signatures chunk. A fragment is
    /// sent whole whenever any of its members lies outside the causal past of
    /// `heads`, so already-known changes and proofs may be resent; receivers
    /// ignore duplicates. Unpublished drafts are never sent.
    pub fn save_after(&self, heads: &[ChangeHash]) -> Vec<u8> {
        let ids = super::known_ids(&self.0, heads);
        self.0
            .save_after_with_options(&ids, SaveOptions::default().into_next())
            .unwrap_or_default()
    }

    /// Get the last change this actor made to the document.
    pub fn get_last_local_change(&self) -> Option<Change> {
        self.0.get_last_local_change_legacy().ok().flatten()
    }

    #[doc(hidden)]
    pub fn import(&self, s: &str) -> Result<(ExId, ObjType), AutomergeError> {
        self.0.import(s)
    }

    #[doc(hidden)]
    pub fn import_obj(&self, s: &str) -> Result<ExId, AutomergeError> {
        self.0.import_obj(s)
    }

    pub fn dump(&self) {
        self.0.dump()
    }

    /// Create patches representing the change in the current state of the document between
    /// `before` and `after`, each a [`ViewPoint`](crate::ViewPoint) or heads. If the
    /// arguments are reverse it will observe the same changes in the opposite order.
    pub fn diff(
        &self,
        before: impl Into<crate::ViewPoint>,
        after: impl Into<crate::ViewPoint>,
    ) -> Vec<Patch> {
        let before = super::id_view_point(&self.0, &before.into());
        let after = super::id_view_point(&self.0, &after.into());
        self.0.diff(before, after).unwrap_or_default()
    }

    /// [`Self::diff`] starting at `obj`; with `recursive` false, child objects
    /// are not diffed.
    pub fn diff_obj(
        &self,
        obj: &ExId,
        before: impl Into<crate::ViewPoint>,
        after: impl Into<crate::ViewPoint>,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        let before = super::id_view_point(&self.0, &before.into());
        let after = super::id_view_point(&self.0, &after.into());
        self.0.diff_obj(obj, before, after, recursive)
    }

    /// EXPERIMENTAL: The fragments covering the document history at the
    /// given levels, in apply order. Encodes every fragment listed, so costs
    /// about as much as saving the history they cover.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments<R: RangeBounds<usize>>(&self, levels: R) -> Vec<Fragment> {
        self.audited_fragments(self.0.fragments(levels))
    }

    pub(super) fn audited_fragments(
        &self,
        fragments: Vec<crate::change_graph::Fragment>,
    ) -> Vec<Fragment> {
        fragments
            .into_iter()
            .map(|f| Fragment::from_next(&self.0, f))
            .collect()
    }

    /// EXPERIMENTAL: [`Self::fragments`] without encoding them.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_meta<R: RangeBounds<usize>>(&self, levels: R) -> Vec<FragmentMeta> {
        self.0
            .fragments_meta(levels)
            .into_iter()
            .map(|f| FragmentMeta::from_next(&self.0, f))
            .collect()
    }

    /// EXPERIMENTAL: The fragments, loose commits included, holding a
    /// change `heads` does not cover, in apply order. Hashes this document
    /// does not know are ignored. A fragment `heads` partly covers is sent
    /// whole, so some changes may be sent again, unless `partial`: then it
    /// is sent as the smaller fragments it superseded, down to loose
    /// commits, so each change is sent exactly once.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_after(
        &self,
        heads: &[ChangeHash],
        partial: bool,
    ) -> Result<Vec<Fragment>, AutomergeError> {
        let ids = super::known_ids(&self.0, heads);
        Ok(self.audited_fragments(self.0.fragments_after(&ids, partial)?))
    }

    /// EXPERIMENTAL: The fragments covering changes published since `heads`
    /// at `levels`, in apply order. A fragment holding any change outside
    /// the causal past of `heads` is included whole; hashes this document
    /// does not know are ignored. Give an attested document heads from
    /// [`Self::published_heads`].
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_since<R: RangeBounds<usize>>(
        &self,
        heads: &[ChangeHash],
        levels: R,
    ) -> Vec<Fragment> {
        let ids = super::known_ids(&self.0, heads);
        self.audited_fragments(self.0.fragments_since(&ids, levels))
    }

    /// EXPERIMENTAL: [`Self::fragments_since`] without encoding them.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_since_meta<R: RangeBounds<usize>>(
        &self,
        heads: &[ChangeHash],
        levels: R,
    ) -> Vec<FragmentMeta> {
        let ids = super::known_ids(&self.0, heads);
        self.0
            .fragments_since_meta(&ids, levels)
            .into_iter()
            .map(|f| FragmentMeta::from_next(&self.0, f))
            .collect()
    }

    /// The heads of the published history of this document.
    ///
    /// In an attested document these exclude unpublished local drafts and
    /// unapplied pending groups. In an unattested document this returns the
    /// document's applied heads.
    pub fn published_heads(&self) -> Vec<ChangeHash> {
        self.0.published_head_hashes()
    }

    /// EXPERIMENTAL: [`Self::fragments_after`] without encoding them.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_after_meta(
        &self,
        heads: &[ChangeHash],
        partial: bool,
    ) -> Result<Vec<FragmentMeta>, AutomergeError> {
        let ids = super::known_ids(&self.0, heads);
        Ok(self
            .0
            .fragments_after_meta(&ids, partial)?
            .into_iter()
            .map(|f| FragmentMeta::from_next(&self.0, f))
            .collect())
    }

    /// EXPERIMENTAL: Return the fragment with the given head hash, if any.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn get_fragment(&self, head: ChangeHash) -> Option<Fragment> {
        let f = self.0.get_fragment(head)?;
        Some(Fragment::from_next(&self.0, f))
    }

    /// EXPERIMENTAL: [`Self::get_fragment`] without encoding it.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn get_fragment_meta(&self, head: ChangeHash) -> Option<FragmentMeta> {
        self.0
            .get_fragment_meta(head)
            .map(|f| FragmentMeta::from_next(&self.0, f))
    }

    /// Get the heads of this document.
    pub fn get_heads(&self) -> Vec<ChangeHash> {
        self.0.get_head_hashes()
    }

    /// Get every applied change that is not a transitive dependency of
    /// `have_deps`.
    ///
    /// An inspector: in an attested document it includes unpublished drafts
    /// and carries no proof, and an attested receiver rejects the bare changes.
    /// Transfer published history with [`Self::save`], [`Self::save_after`],
    /// [`Self::merge`] or fragments instead.
    pub fn get_changes(&self, have_deps: &[ChangeHash]) -> Vec<Change> {
        let ids = super::known_ids(&self.0, have_deps);
        self.0.get_changes(&ids).unwrap_or_default()
    }

    pub fn get_changes_meta(&self, have_deps: &[ChangeHash]) -> Vec<ChangeMetadata<'_>> {
        let ids = super::known_ids(&self.0, have_deps);
        self.0.get_changes_meta(&ids).unwrap_or_default()
    }

    pub fn get_change_meta_by_hash(&self, hash: &ChangeHash) -> Option<ChangeMetadata<'_>> {
        self.0.get_change_meta_by_hash(hash).ok().flatten()
    }

    /// Get changes in `other` that are not in `self`
    pub fn get_changes_added(&self, other: &Self) -> Vec<Change> {
        self.0.changes_added_by_hash(&other.0)
    }

    /// Get the hash of the change that contains the given `opid`.
    ///
    /// Returns [`None`] if the `opid`:
    /// - is the root object id
    /// - does not exist in this document
    pub fn hash_for_opid(&self, exid: &ExId) -> Option<ChangeHash> {
        self.0.hash_for_opid(exid).ok().flatten()
    }

    /// Materialise the whole document at the given [`ViewPoint`](crate::ViewPoint),
    /// or the current document when `at` is `None`.
    pub fn hydrate(&self, at: Option<crate::ViewPoint>) -> hydrate::Value {
        let at = at.map(|at| super::id_view_point(&self.0, &at));
        self.0.hydrate(at).expect("known heads always resolve")
    }

    pub fn text_encoding(&self) -> TextEncoding {
        self.0.text_encoding()
    }

    /// EXPERIMENTAL: Encodes each fragment's changes as a bundle. Fails if
    /// one names a change this document does not have.
    ///
    /// This is an experimental API, it may change or be removed without
    /// warning.
    #[doc(hidden)]
    pub fn fragments_from_meta<I: IntoIterator<Item = FragmentMeta>>(
        &self,
        metas: I,
    ) -> Result<Vec<Fragment>, AutomergeError> {
        let metas: Vec<_> = metas.into_iter().map(|f| f.into_next(&self.0)).collect();
        Ok(self.audited_fragments(self.0.fragments_from_meta(metas)?))
    }

    /// Apply a batch of changes to this document. See [`Self::apply_changes()`].
    /// [`Self::apply_changes`].
    pub fn apply_changes_batch<I>(&mut self, changes: I) -> Result<(), AutomergeError>
    where
        I: IntoIterator,
        I::Item: TryInto<crate::LoadedGroup>,
        AutomergeError: From<<I::Item as TryInto<crate::LoadedGroup>>::Error>,
    {
        self.apply_changes(changes)
    }

    /// Convert to the [`next`](crate::next) API, which keeps only the hashes a
    /// document needs and names history by [`ChangeId`](crate::ChangeId).
    ///
    /// # Errors
    ///
    /// [`AttestationError::AuditModeRequired`](crate::signature::error::AttestationError::AuditModeRequired)
    /// for an attested document, which comes back unchanged inside the error.
    pub fn into_next(self) -> Result<crate::next::Automerge, DisableAuditModeError<Self>> {
        self.0
            .disable_audit_mode()
            .map_err(|e| DisableAuditModeError {
                error: e.error,
                doc: Box::new(Automerge(*e.doc)),
            })
    }

    /// The next document behind this one, for the `automerge-sync` crate.
    #[doc(hidden)]
    pub fn __next(&self) -> &crate::automerge::Automerge<Full, crate::signing::Runtime> {
        &self.0
    }

    /// The next document behind this one, for the `automerge-sync` crate.
    #[doc(hidden)]
    pub fn __next_mut(
        &mut self,
    ) -> &mut crate::automerge::Automerge<Full, crate::signing::Runtime> {
        &mut self.0
    }

    pub(crate) fn from_next_mut(
        doc: &mut crate::automerge::Automerge<Full, crate::signing::Runtime>,
    ) -> &mut Self {
        // SAFETY: `Automerge` is a `repr(transparent)` wrapper around the next type
        unsafe {
            &mut *(doc as *mut crate::automerge::Automerge<Full, crate::signing::Runtime>
                as *mut Self)
        }
    }

    pub(crate) fn from_next_ref(
        doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
    ) -> &Self {
        // SAFETY: `Automerge` is a `repr(transparent)` wrapper around the next type
        unsafe {
            &*(doc as *const crate::automerge::Automerge<Full, crate::signing::Runtime>
                as *const Self)
        }
    }

    fn transact_with_impl<F, O, E, C>(&mut self, c: Option<C>, f: F) -> transaction::Result<O, E>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<O, E>,
        C: FnOnce(&O) -> CommitOptions,
    {
        let mut tx = self.transaction();
        match f(&mut tx) {
            Ok(result) => {
                let hash = match c {
                    Some(c) => {
                        let options = c(&result);
                        tx.commit_with(options)
                    }
                    None => tx.commit(),
                };
                Ok(Success { result, hash })
            }
            Err(error) => Err(Failure {
                error,
                cancelled: tx.rollback(),
            }),
        }
    }
}

impl Default for Automerge {
    fn default() -> Self {
        Self::new()
    }
}

impl super::AuditWrapper for Automerge {
    type Next = crate::automerge::Automerge<Full, crate::signing::Runtime>;

    fn next(&self) -> &Self::Next {
        &self.0
    }

    fn next_mut(&mut self) -> &mut Self::Next {
        &mut self.0
    }

    fn doc(&self) -> &crate::automerge::Automerge<Full, crate::signing::Runtime> {
        &self.0
    }
}

impl crate::automerge::Automerge<Full, crate::signing::Runtime> {
    /// Convert to the audited API.
    pub fn into_audit(self) -> Automerge {
        Automerge(self)
    }
}

impl<S: crate::signing::Signing> crate::automerge::Automerge<Retained, S>
where
    Retained: crate::hash_retention::Supports<S>,
{
    /// Convert to the audited API, recomputing and keeping the hash of every
    /// change in the document's history.
    ///
    /// Fails if a hash the document already held does not match the
    /// change it names; the document then comes back unchanged, inside
    /// the error.
    pub fn into_audit(self) -> Result<Automerge, EnableAuditModeError<Self>> {
        self.enable_audit_mode().map(Automerge)
    }
}

/// The concatenated bytes of `fragments`, and the heads of those that are
/// only part of the fragment their head's hash gives.
pub(super) fn sync_parts(fragments: &[Fragment]) -> (Vec<u8>, Vec<ChangeHash>) {
    let bytes = fragments.iter().flat_map(|f| &f.bytes).copied().collect();
    let partial = fragments
        .iter()
        .filter(|f| !f.meta.is_whole())
        .map(|f| f.meta.head)
        .collect();
    (bytes, partial)
}
