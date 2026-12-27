use crate::automerge::{AuditMode, Automerge, LoadOptions};
use crate::change_graph::{ChangeGraph, Members, NodeIdx, UncheckedHashes};
use crate::signing::{Runtime, Signed, Signing, Unsigned};
use crate::storage::bundle::Bundle;
use crate::storage::load::LoadData;
use crate::types::ChangeHash;
use crate::AutomergeError;

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::Full {}
    impl Sealed for super::Retained {}
}

pub trait HashRetention:
    sealed::Sealed + std::fmt::Debug + Clone + Default + Send + Sync + 'static
{
    const AUDIT: AuditMode;

    /// Every node, hashed or not.
    fn len(&self) -> usize;

    fn get(&self, node: NodeIdx) -> Option<ChangeHash>;

    fn try_get(&self, node: NodeIdx) -> Result<ChangeHash, UncheckedHashes> {
        self.get(node).ok_or(UncheckedHashes)
    }

    fn iter(&self) -> impl Iterator<Item = (NodeIdx, ChangeHash)> + '_;

    fn push(&mut self, hash: ChangeHash);

    /// Appends `n` nodes, with their hashes when given.
    fn extend(&mut self, n: usize, hashes: Option<&[ChangeHash]>);

    fn has_every_hash(&self) -> bool;

    fn all(&self) -> Option<&[ChangeHash]>;

    /// In node order.
    fn leveled_members(&self, members: &Members<'_>) -> Vec<(NodeIdx, ChangeHash)>;

    /// Whether the store kept the hash.
    fn learn(&mut self, node: NodeIdx, hash: ChangeHash) -> bool;

    fn collect_garbage(graph: &mut ChangeGraph<Self>);
}

/// The retention and signing pairs that make a document type.
// Concrete impls keep these bodies, and everything they reach, compiled once
// in this crate rather than again in every crate that names a document type.
pub trait Supports<S: Signing>: HashRetention {
    fn from_full(doc: Automerge<Full, Runtime>) -> Automerge<Self, S>;

    fn apply_bundle(doc: &mut Automerge<Self, S>, bundle: Bundle) -> Result<(), AutomergeError>;

    fn load(data: LoadData<'_>, options: LoadOptions)
        -> Result<Automerge<Self, S>, AutomergeError>;
}

/// Every change hash is kept: audit mode.
#[derive(Debug, Clone, Default)]
pub struct Full(pub(crate) Vec<ChangeHash>);

impl HashRetention for Full {
    const AUDIT: AuditMode = AuditMode::Enabled;

    fn len(&self) -> usize {
        self.0.len()
    }

    fn get(&self, node: NodeIdx) -> Option<ChangeHash> {
        self.0.get(node.0 as usize).copied()
    }

    fn iter(&self) -> impl Iterator<Item = (NodeIdx, ChangeHash)> + '_ {
        self.0
            .iter()
            .enumerate()
            .map(|(i, h)| (NodeIdx(i as u32), *h))
    }

    fn push(&mut self, hash: ChangeHash) {
        self.0.push(hash);
    }

    fn extend(&mut self, n: usize, hashes: Option<&[ChangeHash]>) {
        let hashes = hashes.expect("audit mode is given every hash");
        assert_eq!(hashes.len(), n);
        self.0.extend_from_slice(hashes);
    }

    fn has_every_hash(&self) -> bool {
        true
    }

    fn all(&self) -> Option<&[ChangeHash]> {
        Some(&self.0)
    }

    fn learn(&mut self, _node: NodeIdx, _hash: ChangeHash) -> bool {
        false
    }

    fn collect_garbage(_graph: &mut ChangeGraph<Self>) {}

    fn leveled_members(&self, members: &Members<'_>) -> Vec<(NodeIdx, ChangeHash)> {
        members
            .nodes()
            .iter()
            .filter_map(|n| Some((*n, self.get(*n)?)))
            .filter(|(_, h)| h.fragment_level() > 0)
            .collect()
    }
}

impl Supports<Runtime> for Full {
    fn from_full(doc: Automerge<Full, Runtime>) -> Automerge<Self, Runtime> {
        doc
    }

    fn apply_bundle(
        doc: &mut Automerge<Self, Runtime>,
        bundle: Bundle,
    ) -> Result<(), AutomergeError> {
        doc.apply_bundle_verified(bundle)
    }

    fn load(
        data: LoadData<'_>,
        options: LoadOptions,
    ) -> Result<Automerge<Self, Runtime>, AutomergeError> {
        Automerge::load_parsed(data, options)
    }
}

/// Only the retained set of hashes is kept.
#[derive(Debug, Clone, Default)]
pub struct Retained {
    pub(crate) map: crate::types::SmallHashMap<NodeIdx, ChangeHash>,
    pub(crate) len: usize,
}

impl Retained {
    pub(crate) fn forget(&mut self, node: NodeIdx) {
        self.map.remove(&node);
    }
}

impl HashRetention for Retained {
    const AUDIT: AuditMode = AuditMode::Disabled;

    fn len(&self) -> usize {
        self.len
    }

    fn get(&self, node: NodeIdx) -> Option<ChangeHash> {
        self.map.get(&node).copied()
    }

    fn iter(&self) -> impl Iterator<Item = (NodeIdx, ChangeHash)> + '_ {
        self.map.iter().map(|(n, h)| (*n, *h))
    }

    fn push(&mut self, hash: ChangeHash) {
        self.map.insert(NodeIdx(self.len as u32), hash);
        self.len += 1;
    }

    fn extend(&mut self, n: usize, hashes: Option<&[ChangeHash]>) {
        for (i, hash) in hashes.into_iter().flatten().enumerate() {
            self.map.insert(NodeIdx((self.len + i) as u32), *hash);
        }
        self.len += n;
    }

    fn has_every_hash(&self) -> bool {
        self.map.len() == self.len
    }

    fn all(&self) -> Option<&[ChangeHash]> {
        None
    }

    fn learn(&mut self, node: NodeIdx, hash: ChangeHash) -> bool {
        self.map.insert(node, hash);
        true
    }

    fn collect_garbage(graph: &mut ChangeGraph<Self>) {
        graph.retain_hashes_only();
    }

    fn leveled_members(&self, members: &Members<'_>) -> Vec<(NodeIdx, ChangeHash)> {
        // walk the smaller side: a small export of a document that hasn't
        // been GC'd holds far more hashes than members
        if members.nodes().len() <= self.map.len() {
            return members
                .nodes()
                .iter()
                .filter_map(|n| Some((*n, *self.map.get(n)?)))
                .filter(|(_, h)| h.fragment_level() > 0)
                .collect();
        }
        let mut found: Vec<_> = self
            .map
            .iter()
            .filter(|(n, h)| h.fragment_level() > 0 && members.position(**n).is_some())
            .map(|(n, h)| (*n, *h))
            .collect();
        found.sort_unstable_by_key(|(n, _)| *n);
        found
    }
}

impl Supports<Unsigned> for Retained {
    fn from_full(doc: Automerge<Full, Runtime>) -> Automerge<Self, Unsigned> {
        doc.into_retained()
    }

    fn apply_bundle(
        doc: &mut Automerge<Self, Unsigned>,
        bundle: Bundle,
    ) -> Result<(), AutomergeError> {
        doc.apply_bundle_columns(bundle, None)
    }

    fn load(
        data: LoadData<'_>,
        options: LoadOptions,
    ) -> Result<Automerge<Self, Unsigned>, AutomergeError> {
        // only a bundle names the hashes a document outside audit mode keeps
        if data.doc.is_none() && data.changes.is_empty() {
            Automerge::load_parsed(data, options)
        } else {
            Automerge::<Full, Runtime>::load_parsed(data, options).map(Self::from_full)
        }
    }
}

impl Supports<Runtime> for Retained {
    fn from_full(doc: Automerge<Full, Runtime>) -> Automerge<Self, Runtime> {
        doc.into_retained()
    }

    fn apply_bundle(
        doc: &mut Automerge<Self, Runtime>,
        bundle: Bundle,
    ) -> Result<(), AutomergeError> {
        if doc.is_attested() {
            return Err(crate::signature::error::AttestationError::UnauthenticatedChanges.into());
        }
        doc.apply_bundle_columns(bundle, None)
    }

    fn load(
        data: LoadData<'_>,
        options: LoadOptions,
    ) -> Result<Automerge<Self, Runtime>, AutomergeError> {
        if data.doc.is_none() && data.changes.is_empty() {
            Automerge::load_parsed(data, options)
        } else {
            Automerge::<Full, Runtime>::load_parsed(data, options).map(Self::from_full)
        }
    }
}

impl Supports<Signed> for Retained {
    fn from_full(doc: Automerge<Full, Runtime>) -> Automerge<Self, Signed> {
        doc.into_retained()
    }

    fn apply_bundle(_: &mut Automerge<Self, Signed>, _: Bundle) -> Result<(), AutomergeError> {
        Err(crate::signature::error::AttestationError::UnauthenticatedChanges.into())
    }

    fn load(
        data: LoadData<'_>,
        options: LoadOptions,
    ) -> Result<Automerge<Self, Signed>, AutomergeError> {
        Automerge::<Full, Runtime>::load_parsed(data, options).map(Self::from_full)
    }
}
