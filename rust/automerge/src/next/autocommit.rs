use super::{AutoCommit, Automerge, ChangeId, ViewPoint};
use crate::exid::ExId;
use crate::signature::error::AttestationError;
use crate::types::ObjMeta;
use crate::{AutomergeError, Change, ChangeHash, ChangeMetadata, LoadOptions, Patch};

impl AutoCommit {
    /// See [`Automerge::load`].
    pub fn load(data: &[u8]) -> Result<Self, AutomergeError> {
        Ok(Self::from_document(Automerge::load(data)?))
    }

    /// See [`Automerge::load_with_options`].
    pub fn load_with_options(data: &[u8], options: LoadOptions) -> Result<Self, AutomergeError> {
        let doc = Automerge::load_with_options(data, options)?;
        Ok(Self::from_document(doc))
    }

    /// See [`Automerge::load_incremental`].
    pub fn load_incremental(&mut self, data: &[u8]) -> Result<usize, AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.load_incremental(data)
    }

    /// Save the changes made since the last save.
    pub fn save_incremental(&mut self) -> Vec<u8> {
        self.ensure_transaction_closed();
        let bytes = self.doc.save_after(&self.save_cursor);
        let bytes = bytes.expect("the save cursor is in the document");
        if !bytes.is_empty() {
            self.save_cursor = self.doc.published_heads();
        }
        bytes
    }

    /// See [`Automerge::save_after`].
    pub fn save_after(&mut self, heads: &[ChangeId]) -> Result<Vec<u8>, AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.save_after(heads)
    }

    /// See [`Automerge::fork_at`].
    pub fn fork_at(&mut self, at: impl Into<ViewPoint>) -> Result<Self, AutomergeError> {
        self.doc
            .attestation
            .when_attested(|| Err(AttestationError::ForkAtNotSupported))?;
        self.ensure_transaction_closed();
        Ok(Self::from_document(self.doc.fork_at(at)?))
    }

    /// See [`Automerge::merge`].
    pub fn merge(&mut self, other: &mut Self) -> Result<Vec<ChangeId>, AutomergeError> {
        self.doc.try_guard_mode(&other.doc)?;
        other.ensure_transaction_closed();
        self.ensure_transaction_closed();
        self.doc.merge(&mut other.doc)
    }

    /// Read and edit the document as of `heads` until
    /// [`Self::integrate`] is called.
    pub fn isolate(&mut self, heads: &[ChangeId]) -> Result<(), AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.check_ids(heads)?;
        self.isolate_at(heads);
        Ok(())
    }

    /// See [`Automerge::diff`]. This does not move the diff cursor.
    pub fn diff(
        &mut self,
        before: impl Into<ViewPoint>,
        after: impl Into<ViewPoint>,
    ) -> Result<Vec<Patch>, AutomergeError> {
        self.diff_from(ObjMeta::root(), before.into(), after.into(), true)
    }

    /// See [`Automerge::diff_obj`]. This does not move the diff cursor.
    pub fn diff_obj(
        &mut self,
        obj: &ExId,
        before: impl Into<ViewPoint>,
        after: impl Into<ViewPoint>,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        let obj = self.doc.exid_to_obj(obj)?;
        self.diff_from(obj, before.into(), after.into(), recursive)
    }

    fn diff_from(
        &mut self,
        obj: ObjMeta,
        before: ViewPoint,
        after: ViewPoint,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.check_ids(before.heads())?;
        self.doc.check_ids(after.heads())?;
        Ok(self.diff_inner(obj, before, after, recursive))
    }

    /// See [`Automerge::get_changes`].
    pub fn get_changes(&mut self, have_deps: &[ChangeId]) -> Result<Vec<Change>, AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.get_changes(have_deps)
    }

    /// See [`Automerge::get_changes_meta`].
    pub fn get_changes_meta(
        &mut self,
        have_deps: &[ChangeId],
    ) -> Result<Vec<ChangeMetadata<'_>>, AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.get_changes_meta(have_deps)
    }

    /// See [`Automerge::get_change_meta_by_id`].
    pub fn get_change_meta_by_id(&mut self, id: &ChangeId) -> Option<ChangeMetadata<'_>> {
        self.ensure_transaction_closed();
        self.doc.get_change_meta_by_id(id)
    }

    /// See [`Automerge::get_changes_added`].
    pub fn get_changes_added(&mut self, other: &mut Self) -> Result<Vec<Change>, AutomergeError> {
        self.ensure_transaction_closed();
        other.ensure_transaction_closed();
        self.doc.get_changes_added(&mut other.doc)
    }

    /// See [`Automerge::get_change_by_id`].
    pub fn get_change_by_id(&mut self, id: &ChangeId) -> Option<Change> {
        self.ensure_transaction_closed();
        self.doc.get_change_by_id(id)
    }

    /// See [`Automerge::get_last_local_change`].
    pub fn get_last_local_change(&mut self) -> Option<Change> {
        self.ensure_transaction_closed();
        self.doc.get_last_local_change()
    }

    /// See [`Automerge::has_change_id`].
    pub fn has_change_id(&mut self, id: &ChangeId) -> bool {
        self.ensure_transaction_closed();
        self.doc.has_change_id(id)
    }

    /// The hashes of [`Self::get_heads`].
    ///
    /// While isolated, this can take as long as loading the document.
    pub fn get_head_hashes(&mut self) -> Vec<ChangeHash> {
        let heads = self.get_heads();
        let hashes = self.doc.change_ids_to_hashes(&heads);
        hashes.expect("the heads are in the document")
    }

    /// See [`Automerge::change_id_to_hash`].
    pub fn change_id_to_hash(&mut self, id: &ChangeId) -> Option<ChangeHash> {
        self.ensure_transaction_closed();
        self.doc.change_id_to_hash(id)
    }

    /// See [`Automerge::hash_to_change_id`].
    pub fn hash_to_change_id(&mut self, hash: &ChangeHash) -> Option<ChangeId> {
        self.ensure_transaction_closed();
        self.doc.hash_to_change_id(hash)
    }

    /// See [`Automerge::change_ids_to_hashes`].
    pub fn change_ids_to_hashes(
        &mut self,
        ids: &[ChangeId],
    ) -> Result<Vec<ChangeHash>, AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.change_ids_to_hashes(ids)
    }

    /// See [`Automerge::hashes_to_change_ids`].
    pub fn hashes_to_change_ids(
        &mut self,
        hashes: &[ChangeHash],
    ) -> Result<Vec<ChangeId>, AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.hashes_to_change_ids(hashes)
    }
}
