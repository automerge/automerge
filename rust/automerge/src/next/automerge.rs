use std::collections::BTreeSet;

use super::transaction::{OwnedTransaction, Transaction};
use super::{Automerge, ChangeId, ConsumeError, ViewPoint};
use crate::change_graph::NodeIdx;
use crate::exid::ExId;
use crate::hash_retention::HashRetention;
use crate::op_set2::change::ChangeCollector;
use crate::signature::error::AttestationError;
use crate::types::ObjMeta;
#[cfg(doc)]
use crate::SaveFormat;
use crate::{AutomergeError, Change, ChangeHash, ChangeMetadata, LoadOptions, Patch};

impl Automerge {
    /// Load a document.
    ///
    /// A whole history saved as [`SaveFormat::BundleNext`], which is what
    /// [`save`](Self::save) writes, loads much faster than any other data,
    /// but is not checked against its change hashes. Load it only from a
    /// source you trust: a forged one can make documents that hold the same
    /// changes differ. [`crate::Automerge::load`] checks everything.
    pub fn load(data: &[u8]) -> Result<Self, AutomergeError> {
        Self::load_with_options(data, LoadOptions::default())
    }

    /// Load a document, with options. [`load`](Self::load) says which data
    /// must come from a source you trust.
    ///
    /// # Errors
    ///
    /// Besides a failed load, if the write-frontier in `options` names a
    /// change the document does not have.
    pub fn load_with_options(data: &[u8], options: LoadOptions) -> Result<Self, AutomergeError> {
        Self::load_trusted(data, options)
    }

    /// Load saved changes or a saved document into this one, returning how
    /// many ops were added.
    ///
    /// `data` must come from a source you trust: changes saved by a `next`
    /// document are not checked against their hashes.
    ///
    /// On an error, any chunks of `data` before the one that failed may have
    /// been added.
    pub fn load_incremental(&mut self, data: &[u8]) -> Result<usize, AutomergeError> {
        if self.is_empty() || self.attestation.is_attested() {
            return self.load_incremental_with(data, Self::load_with_options);
        }
        let start = self.ops.len();
        self.load_onto(data)?;
        Ok(self.ops.len() - start)
    }

    /// Save the changes which are not in the history of `heads`, or nothing if
    /// there are none.
    pub fn save_after(&self, heads: &[ChangeId]) -> Result<Vec<u8>, AutomergeError> {
        if self.attestation.is_attested() {
            let mut groups = self.published_groups(&self.change_ids_to_hashes(heads)?);
            groups.reverse();
            return Ok(self.encode_published_groups(groups));
        }
        self.check_ids(heads)?;
        let clock = self.change_graph.calculate_clock(self.nodes_named(heads));
        let missing: Vec<_> = self
            .change_graph
            .nodes_outside(&clock)
            .into_iter()
            .collect();
        let missing = (!missing.is_empty()).then_some(missing);
        Ok(self.bundle_each(missing).pop().unwrap_or_default())
    }

    /// Start a transaction isolated at the given heads.
    pub fn transaction_at(
        &mut self,
        heads: &[ChangeId],
    ) -> Result<Transaction<'_>, AutomergeError> {
        self.check_ids(heads)?;
        let args = self.transaction_args(Some(heads));
        Ok(Transaction::new(self, args))
    }

    /// Start a transaction that owns the document, isolated at `heads` if
    /// there are any. The document is returned when the transaction ends.
    pub fn into_transaction(
        self,
        heads: Option<&[ChangeId]>,
    ) -> Result<OwnedTransaction, ConsumeError<Self>> {
        match self.check_ids(heads.unwrap_or_default()) {
            Ok(()) => Ok(OwnedTransaction::new(self, heads)),
            Err(error) => Err(ConsumeError::new(self, error)),
        }
    }

    /// Fork this document at the view point `at`, with a new actor. The fork
    /// reads under the write-frontier of `at`, or this document's if it has
    /// none.
    pub fn fork_at(&self, at: impl Into<ViewPoint>) -> Result<Self, AutomergeError> {
        self.attestation
            .when_attested(|| Err(AttestationError::ForkAtNotSupported))?;
        let at = at.into();
        self.check_ids(at.heads())?;
        let clock = self
            .change_graph
            .calculate_clock(self.nodes_named(at.heads()));
        let mut fork = Self::new_with_encoding(self.text_encoding());
        let nodes = self.change_graph.nodes_within(&clock);
        if !fork.copy_changes(self, nodes.iter().copied().collect())? {
            fork.apply_changes(self.changes_at(&nodes))?;
        }
        fork.set_write_frontier(match at.write_frontier() {
            Some(write_frontier) => write_frontier.get_write_frontier().clone(),
            None => self.get_write_frontier(),
        });
        Ok(fork)
    }

    /// Apply the changes in `other` which this document does not have,
    /// returning the new heads.
    pub fn merge(&mut self, other: &mut Self) -> Result<Vec<ChangeId>, AutomergeError> {
        self.try_guard_mode(other)?;
        if self.attestation.is_attested() {
            return self.merge_published(other);
        }
        let added = self.nodes_added(other);
        if let Err(AutomergeError::DuplicateSeqNumber(seq, actor)) = &added {
            self.staged.remove_actor_branch_from(actor, seq + 1);
        }
        let added = added?;
        if !self.copy_changes(other, added.iter().copied().collect())? {
            self.apply_changes(other.changes_at(&added))?;
        }
        self.apply_waiting_bundles();
        Ok(self.get_heads())
    }

    /// Get changes in `other` that are not in `self`, as
    /// [`crate::Automerge::apply_changes`] takes them.
    ///
    /// # Errors
    ///
    /// If an actor made different changes in the two documents.
    pub fn get_changes_added(&mut self, other: &mut Self) -> Result<Vec<Change>, AutomergeError> {
        let added = self.nodes_added(other)?;
        Ok(other.changes_at(&added))
    }

    fn nodes_added(&mut self, other: &mut Self) -> Result<BTreeSet<NodeIdx>, AutomergeError> {
        let ours: Vec<_> = (0..other.ops.actors.len())
            .map(|actor| self.ops.lookup_actor(&other.ops.actors[actor]))
            .collect();
        let known = other.change_graph.seq_clock_from_fn(|actor| {
            ours[actor].map_or(0, |actor| self.change_graph.seq_for_actor(actor))
        });
        let missing = other.change_graph.nodes_outside(&known);
        let our_node = |doc: &Self, theirs: NodeIdx| {
            let (actor, seq) = other.change_graph.actor_seq(theirs);
            doc.change_graph.node_at(ours[actor]?, seq)
        };

        let boundary: Vec<_> = other
            .change_graph
            .outside_parents(&missing)
            .into_iter()
            .map(|theirs| (theirs, our_node(self, theirs).expect("a change we have")))
            .collect();
        let last_shared: Vec<_> = (0..ours.len())
            .filter_map(|actor| {
                let seq = known.get_for_actor(&actor)?.get();
                let theirs = other.change_graph.node_at(actor, seq.into())?;
                Some((theirs, our_node(self, theirs)?))
            })
            .collect();
        let shared: Vec<_> = boundary.into_iter().chain(last_shared).collect();
        other.restore_hashes(shared.iter().map(|(theirs, _)| *theirs).collect());
        self.restore_hashes(shared.iter().map(|(_, ours)| *ours).collect());

        // An actor used by two documents at once has two changes with one id.
        for (theirs, ours) in shared {
            if other.change_graph.hash(theirs) != self.change_graph.hash(ours) {
                let (actor, seq) = self.change_graph.actor_seq(ours);
                let actor = self.ops.actors[actor].clone();
                return Err(AutomergeError::DuplicateSeqNumber(seq, actor));
            }
        }
        Ok(missing)
    }

    /// Patches which turn the document at `before` into the document at
    /// `after`.
    pub fn diff(
        &self,
        before: impl Into<ViewPoint>,
        after: impl Into<ViewPoint>,
    ) -> Result<Vec<Patch>, AutomergeError> {
        self.diff_from(ObjMeta::root(), before.into(), after.into(), true)
    }

    /// Patches which turn the object `obj` at `before` into `obj` at `after`,
    /// and the objects inside it if `recursive`.
    pub fn diff_obj(
        &self,
        obj: &ExId,
        before: impl Into<ViewPoint>,
        after: impl Into<ViewPoint>,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        let obj = self.exid_to_obj(obj)?;
        self.diff_from(obj, before.into(), after.into(), recursive)
    }

    fn diff_from(
        &self,
        obj: ObjMeta,
        before: ViewPoint,
        after: ViewPoint,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        self.check_ids(before.heads())?;
        self.check_ids(after.heads())?;
        let clock = self.clock_range(&before, &after);
        Ok(self.diff_range(obj, clock, recursive))
    }

    /// The changes which are not in the history of `have_deps`.
    pub fn get_changes(&self, have_deps: &[ChangeId]) -> Result<Vec<Change>, AutomergeError> {
        self.check_ids(have_deps)?;
        let clock = self
            .change_graph
            .calculate_clock(self.nodes_named(have_deps));
        Ok(self.changes_at(&self.change_graph.nodes_outside(&clock)))
    }

    /// [`Self::get_changes`] as metadata.
    ///
    /// Can take as long as loading the document, if any of the hashes were
    /// freed.
    pub fn get_changes_meta(
        &self,
        have_deps: &[ChangeId],
    ) -> Result<Vec<ChangeMetadata<'_>>, AutomergeError> {
        self.check_ids(have_deps)?;
        let clock = self
            .change_graph
            .calculate_clock(self.nodes_named(have_deps));
        Ok(self.describe_changes(&self.change_graph.nodes_outside(&clock)))
    }

    /// [`Self::get_change_by_id`] as metadata.
    ///
    /// Can take as long as loading the document, if its hash or those of its
    /// deps were freed.
    pub fn get_change_meta_by_id(&self, id: &ChangeId) -> Option<ChangeMetadata<'_>> {
        let node = self.node_of(id).ok()?;
        self.describe_changes(&BTreeSet::from([node])).pop()
    }

    fn describe_changes(&self, nodes: &BTreeSet<NodeIdx>) -> Vec<ChangeMetadata<'_>> {
        let graph = &self.change_graph;
        let named = nodes.iter().copied().chain(graph.outside_parents(nodes));
        let freed = named.filter(|n| graph.index_to_hash(n.0 as usize).is_none());
        let rebuilt = self.rebuild_hashes(&freed.collect());
        let changes = graph.get_build_metadata_for_indexes(nodes.iter().copied());
        ChangeCollector::describe(&self.ops, &self.authors, changes, &|node| {
            graph.hash_or(node, &rebuilt)
        })
    }

    /// `None` if the document does not have the change.
    pub fn get_change_by_id(&self, id: &ChangeId) -> Option<Change> {
        let node = self.node_of(id).ok()?;
        self.changes_at(&BTreeSet::from([node])).pop()
    }

    /// The last change this document's actor made.
    pub fn get_last_local_change(&self) -> Option<Change> {
        let actor = self.ops.lookup_actor(self.get_actor())?;
        let seq = self.change_graph.seq_for_actor(actor);
        let node = self.change_graph.node_at(actor, seq)?;
        self.changes_at(&BTreeSet::from([node])).pop()
    }

    /// Whether the document has the change `id` names.
    pub fn has_change_id(&self, id: &ChangeId) -> bool {
        self.node_of(id).is_ok()
    }

    /// The hashes of the current heads.
    pub fn get_head_hashes(&self) -> Vec<ChangeHash> {
        self.head_hashes()
    }

    /// `None` if the document does not have the change.
    ///
    /// Can take as long as loading the document, if the hash was freed.
    pub fn change_id_to_hash(&self, id: &ChangeId) -> Option<ChangeHash> {
        self.change_ids_to_hashes(std::slice::from_ref(id))
            .ok()?
            .pop()
    }

    /// `None` if the document does not have the change.
    ///
    /// Can take as long as loading the document, if the hash was freed or the
    /// document does not have the change.
    pub fn hash_to_change_id(&self, hash: &ChangeHash) -> Option<ChangeId> {
        self.hashes_to_change_ids(std::slice::from_ref(hash))
            .ok()?
            .pop()
    }

    /// The hash of each of `ids`, in order.
    ///
    /// Can take as long as loading the document, if any of the hashes were
    /// freed.
    pub fn change_ids_to_hashes(
        &self,
        ids: &[ChangeId],
    ) -> Result<Vec<ChangeHash>, AutomergeError> {
        let nodes = ids
            .iter()
            .map(|id| self.node_of(id))
            .collect::<Result<Vec<_>, _>>()?;
        let hash_at = |n: &NodeIdx| self.change_graph.index_to_hash(n.0 as usize);
        let freed = nodes.iter().filter(|n| hash_at(n).is_none());
        let rebuilt = self.rebuild_hashes(&freed.copied().collect());
        Ok(nodes
            .iter()
            .map(|n| hash_at(n).unwrap_or_else(|| rebuilt[n]))
            .collect())
    }

    /// The id of each change in `hashes`, in order.
    ///
    /// Can take as long as loading the document, if any of the hashes were
    /// freed or are not in the document.
    pub fn hashes_to_change_ids(
        &self,
        hashes: &[ChangeHash],
    ) -> Result<Vec<ChangeId>, AutomergeError> {
        hashes
            .iter()
            .map(|hash| {
                self.node_with_hash(hash)
                    .map(|node| self.id_at(node))
                    .ok_or(AutomergeError::InvalidHash(*hash))
            })
            .collect()
    }

    fn node_with_hash(&self, hash: &ChangeHash) -> Option<NodeIdx> {
        let graph = &self.change_graph;
        let rebuild = || self.rebuild_hashes(&graph.unhashed_nodes().collect());
        graph
            .node_for_hash(hash)
            .or_else(|| graph.hashes.find_freed(hash, rebuild))
    }

    pub(crate) fn every_hash(&self) -> Vec<ChangeHash> {
        let rebuilt = self.rebuild_hashes(&self.change_graph.unhashed_nodes().collect());
        (0..self.change_graph.len())
            .map(|i| {
                let kept = self.change_graph.index_to_hash(i);
                kept.unwrap_or_else(|| rebuilt[&NodeIdx(i as u32)])
            })
            .collect()
    }

    pub(super) fn change_with_hash(&self, hash: &ChangeHash) -> Option<Change> {
        let node = self.node_with_hash(hash)?;
        self.changes_at(&BTreeSet::from([node])).pop()
    }

    pub(super) fn missing_deps_of(
        &self,
        heads: &[ChangeId],
    ) -> Result<Vec<ChangeHash>, AutomergeError> {
        self.check_ids(heads)?;
        Ok(self.missing_deps_from(self.queued_hashes()))
    }

    pub(super) fn check_ids(&self, ids: &[ChangeId]) -> Result<(), AutomergeError> {
        ids.iter().try_for_each(|id| self.node_of(id).map(|_| ()))
    }

    pub(crate) fn node_of(&self, id: &ChangeId) -> Result<NodeIdx, AutomergeError> {
        let node = self.nodes_named(std::slice::from_ref(id)).pop_first();
        node.ok_or_else(|| AutomergeError::InvalidChangeId(id.clone()))
    }

    pub(super) fn id_at(&self, node: NodeIdx) -> ChangeId {
        HashRetention::name(&self.change_graph, &self.ops.actors, node)
    }

    pub(crate) fn changes_at(&self, nodes: &BTreeSet<NodeIdx>) -> Vec<Change> {
        ChangeCollector::for_nodes(&self.ops, &self.change_graph, nodes)
            .into_iter()
            .map(|(_, change)| change)
            .collect()
    }
}
