//! Converting a document between hash retentions.

use std::collections::BTreeSet;

use super::{visibility, Automerge};
use crate::change_graph::{ChangeGraph, NodeIdx};
use crate::change_id::ChangeId;
use crate::hash_retention::{HashRetention, Retained};
use crate::next::ConsumeError;
use crate::write_frontier::WriteFrontier;
use crate::{AutomergeError, ChangeHash};

impl Automerge {
    /// Convert this document to one that names changes by
    /// [`ChangeId`](crate::next::ChangeId) and frees the change hashes it does
    /// not need.
    ///
    /// # Errors
    ///
    /// If the write-frontier or the heads name a change this document does not
    /// have. Only a load that skips verification gives such heads.
    pub fn into_next(self) -> Result<Automerge<Retained>, ConsumeError<Self>> {
        let mut heads = self.get_heads().into_iter();
        if let Some(hash) = heads.find(|hash| !self.change_graph.has_change(hash)) {
            return Err(ConsumeError::new(self, AutomergeError::InvalidHash(hash)));
        }
        match self.write_frontier.try_map(|hash| self.id_of(hash)) {
            Ok(write_frontier) => Ok(self.into_next_with(write_frontier)),
            Err(error) => Err(ConsumeError::new(self, error)),
        }
    }

    pub(crate) fn id_of(&self, hash: &ChangeHash) -> Result<ChangeId, AutomergeError> {
        let graph = &self.change_graph;
        let node = graph
            .node_for_hash(hash)
            .ok_or(AutomergeError::InvalidHash(*hash))?;
        let (actor, seq) = graph.actor_seq(node);
        let id = self.ops.actors[actor].clone();
        Ok(ChangeId::from_doc_seq(seq, id, actor))
    }

    fn into_next_with(self, write_frontier: WriteFrontier<ChangeId>) -> Automerge<Retained> {
        let needed: BTreeSet<NodeIdx> = if self.attestation.is_attested() {
            (0..self.change_graph.len() as u32).map(NodeIdx).collect()
        } else {
            self.nodes_named_by_queue()
        };
        self.with_retention(|graph| graph.into_retained(needed), write_frontier)
    }
}

impl Automerge<Retained> {
    /// Convert this document to one that names changes by hash and keeps
    /// every hash. Takes about as long as loading the document.
    ///
    /// # Errors
    ///
    /// If the write-frontier names a change this document does not have.
    pub fn into_audit(self) -> Result<Automerge, ConsumeError<Self>> {
        let hashes = self.every_hash();
        self.into_audit_with(hashes)
    }

    /// `hashes` must be those of [`Self::every_hash`].
    pub(crate) fn into_audit_with(
        self,
        hashes: Vec<ChangeHash>,
    ) -> Result<Automerge, ConsumeError<Self>> {
        let write_frontier = self
            .write_frontier
            .try_map(|id| Ok(hashes[self.node_of(id)?.0 as usize]));
        match write_frontier {
            Ok(write_frontier) => {
                let mut doc = self.with_retention(|graph| graph.into_full(hashes), write_frontier);
                // bundles leave out hashes that this document has to keep
                for bundle in doc.staged.take_bundles() {
                    let changes = bundle.to_changes().unwrap_or_default();
                    if let Err(error) = doc.apply_changes(changes) {
                        tracing::warn!(err=?error, "dropped a bundle that waited");
                    }
                }
                Ok(doc)
            }
            Err(error) => Err(ConsumeError::new(self, error)),
        }
    }
}

impl<H: HashRetention> Automerge<H> {
    fn with_retention<H2: HashRetention>(
        self,
        convert: impl FnOnce(ChangeGraph<H>) -> ChangeGraph<H2>,
        write_frontier: WriteFrontier<H2::Name>,
    ) -> Automerge<H2> {
        let change_graph = convert(self.change_graph);
        let visibility = visibility::FrontierVisibility::new(
            &write_frontier,
            &change_graph,
            &self.authors,
            &self.ops.actors,
        );
        Automerge {
            staged: self.staged,
            change_graph,
            attestation: self.attestation,
            authors: self.authors,
            write_frontier,
            visibility,
            ops: self.ops,
            actor: self.actor,
        }
    }
}
