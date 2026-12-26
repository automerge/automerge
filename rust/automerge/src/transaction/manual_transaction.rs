use crate::automerge::view;
use crate::exid::ExId;
use crate::hash_retention::{Full, HashRetention};
use crate::ChangeHash;
use crate::{automerge::Automerge, AutomergeError};

use super::{CommitOptions, TransactionArgs, TransactionInner};

/// See [`crate::transaction::Transaction`].
#[derive(Debug)]
pub struct Transaction<'a, H: HashRetention> {
    // this is an option so that we can take it during commit and rollback to prevent it being
    // rolled back during drop.
    pub(crate) inner: Option<TransactionInner>,
    pub(crate) doc: &'a mut Automerge<H>,
}

impl<'a, H: HashRetention> Transaction<'a, H> {
    pub(crate) fn new(doc: &'a mut Automerge<H>, args: TransactionArgs) -> Self {
        Self {
            inner: Some(TransactionInner::new(args)),
            doc,
        }
    }
}

impl Transaction<'_, Full> {
    /// Get the hash of the change that contains the given opid.
    ///
    /// Returns none if the opid:
    /// - is the root object id
    /// - does not exist in this document
    /// - is for an operation in this transaction
    pub fn hash_for_opid(&self, opid: &ExId) -> Option<ChangeHash> {
        self.doc.hash_for_opid(opid)
    }
}

impl<'a, H: HashRetention> Transaction<'a, H> {
    pub(crate) fn empty(
        doc: &'a mut Automerge<H>,
        args: TransactionArgs,
        opts: CommitOptions,
    ) -> ChangeHash {
        let (hash, history) = TransactionInner::empty(doc, args, opts.message, opts.time);
        if let crate::automerge::HistoryUpdate::BoundaryResolved = history {
            doc.republish_mask(|_| {});
        }
        hash
    }
}

impl<H: HashRetention> Transaction<'_, H> {
    /// Get the heads of the document before this transaction was started.
    pub fn get_heads(&self) -> Vec<H::Name> {
        self.doc.get_heads()
    }

    /// Commit the operations performed in this transaction, returning the hashes corresponding to
    /// the new heads.
    pub fn commit(mut self) -> Option<H::Name> {
        let tx = self.inner.take().unwrap();
        super::commit_transaction(tx, self.doc, CommitOptions::default())
    }

    /// Commit the operations in this transaction with some options.
    ///
    /// ```
    /// # use automerge::transaction::CommitOptions;
    /// # use automerge::transaction::Transactable;
    /// # use automerge::ROOT;
    /// # use automerge::Automerge;
    /// # use automerge::ObjType;
    /// # use std::time::SystemTime;
    /// let mut doc = Automerge::new();
    /// let mut tx = doc.transaction();
    /// tx.put_object(ROOT, "todos", ObjType::List).unwrap();
    /// let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs() as
    /// i64;
    /// tx.commit_with(CommitOptions::default().with_message("Create todos list").with_time(now));
    /// ```
    pub fn commit_with(mut self, options: CommitOptions) -> Option<H::Name> {
        let tx = self.inner.take().unwrap();
        super::commit_transaction(tx, self.doc, options)
    }

    /// Undo the operations added in this transaction, returning the number of cancelled
    /// operations.
    pub fn rollback(mut self) -> usize {
        self.inner.take().unwrap().rollback(self.doc)
    }

    pub(crate) fn do_tx<F, O>(&mut self, f: F) -> O
    where
        F: FnOnce(&mut TransactionInner, &mut Automerge<H>) -> O,
    {
        let tx = self.inner.as_mut().unwrap();
        f(tx, self.doc)
    }

    pub(crate) fn get_scope(
        &self,
        at: Option<&crate::view_point::ViewPoint<H::Name>>,
    ) -> view::ReadAt<'_> {
        super::get_scope(self.doc, self.inner.as_ref(), at)
    }

    pub(crate) fn batch_init_root_map(
        &mut self,
        value: &crate::hydrate::Map,
    ) -> Result<(), AutomergeError> {
        self.do_tx(move |tx, doc| tx.batch_init_root_map(doc, value))
    }
}

super::impl_read_doc_for_tx!(Transaction<'_, Full>);
super::impl_transactable_for_tx!(Transaction<'_, Full>);

impl<H: HashRetention> Drop for Transaction<'_, H> {
    /// If a transaction is not commited or rolled back manually then it can leave the document in
    /// an intermediate state.
    /// This defaults to rolling back the transaction to be compatible with [`?`][std::ops::Try]
    /// error returning before reaching a call to [`Self::commit()`].
    fn drop(&mut self) {
        if let Some(txn) = self.inner.take() {
            txn.rollback(self.doc);
        }
    }
}
