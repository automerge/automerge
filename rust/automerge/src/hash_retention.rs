use crate::actor::ActorTable;
use crate::change_graph::{ChangeGraph, NodeIdx};
use crate::types::SmallHashMap;
use crate::{ChangeHash, ChangeId, SaveFormat};
use std::collections::{BTreeSet, HashMap};
use std::sync::OnceLock;

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::Full {}
    impl Sealed for super::Retained {}
}

/// Which change hashes a document keeps.
// Large functions generic over this are `#[inline(never)]`: rustc then links
// this crate's copy into dependent crates instead of compiling another, which
// would add over 10% to the wasm.
//
// The methods name private types, which never leak: the trait is sealed and
// they are hidden.
#[allow(private_interfaces)]
pub trait HashRetention:
    sealed::Sealed + std::fmt::Debug + Clone + Default + Send + Sync + 'static
{
    /// What a save writes unless told otherwise.
    #[doc(hidden)]
    const SAVE_FORMAT: SaveFormat;

    /// What the document's API names a change by.
    type Name: Ord + std::hash::Hash + Clone + std::fmt::Debug + Send + Sync + 'static;

    /// `None` if the hash was not kept.
    #[doc(hidden)]
    fn get(&self, node: NodeIdx) -> Option<ChangeHash>;

    #[doc(hidden)]
    fn push(&mut self, hash: ChangeHash);

    /// Add `len` changes, knowing only the `named` hashes, in order.
    ///
    /// Panics if that leaves out one that must be kept.
    #[doc(hidden)]
    fn extend(&mut self, len: usize, named: Vec<(NodeIdx, ChangeHash)>);

    /// Keep the hash of a change that was freed.
    #[doc(hidden)]
    fn restore(&mut self, node: NodeIdx, hash: ChangeHash);

    /// Whether enough hashes were added since the last sweep to pay for one.
    #[doc(hidden)]
    fn sweep_due(&self) -> bool;

    /// Every freed hash was restored: keep them a while, as what needed one
    /// may soon need another.
    #[doc(hidden)]
    fn restored_all(&mut self);

    /// Free the hashes of all but `needed`, returning them.
    #[doc(hidden)]
    fn sweep(&mut self, needed: &BTreeSet<NodeIdx>) -> Vec<ChangeHash>;

    /// `None` if the document does not have the change.
    #[doc(hidden)]
    fn find(graph: &ChangeGraph<Self>, actors: &ActorTable, name: &Self::Name) -> Option<NodeIdx>;

    #[doc(hidden)]
    fn name(graph: &ChangeGraph<Self>, actors: &ActorTable, node: NodeIdx) -> Self::Name;

    /// Panics if the name isn't the hash itself and `graph` does not have the
    /// change, or freed its hash.
    #[doc(hidden)]
    fn name_of_hash(
        graph: &ChangeGraph<Self>,
        actors: &ActorTable,
        hash: &ChangeHash,
    ) -> Self::Name;

    /// The heads of `graph`, in order.
    #[doc(hidden)]
    fn head_names(graph: &ChangeGraph<Self>, actors: &ActorTable) -> Vec<Self::Name>;

    /// Whether `names` are exactly the heads of `graph`, in any order.
    #[doc(hidden)]
    fn are_heads(graph: &ChangeGraph<Self>, actors: &ActorTable, names: &[Self::Name]) -> bool;

    /// The deps of a change made at `heads`.
    #[doc(hidden)]
    fn dep_hashes(
        graph: &ChangeGraph<Self>,
        actors: &ActorTable,
        heads: &[Self::Name],
    ) -> Vec<ChangeHash>;
}

/// Every change hash is kept.
#[derive(Debug, Clone, Default)]
pub struct Full(pub(crate) Vec<ChangeHash>);

#[allow(private_interfaces)]
impl HashRetention for Full {
    const SAVE_FORMAT: SaveFormat = SaveFormat::Document;

    type Name = ChangeHash;

    fn get(&self, node: NodeIdx) -> Option<ChangeHash> {
        self.0.get(node.0 as usize).copied()
    }

    fn push(&mut self, hash: ChangeHash) {
        self.0.push(hash);
    }

    fn extend(&mut self, len: usize, named: Vec<(NodeIdx, ChangeHash)>) {
        let end = self.0.len() + len;
        for (node, hash) in named {
            assert_eq!(node.0 as usize, self.0.len(), "a change without its hash");
            self.0.push(hash);
        }
        assert_eq!(self.0.len(), end, "a change without its hash");
    }

    fn restore(&mut self, _node: NodeIdx, _hash: ChangeHash) {}

    fn sweep_due(&self) -> bool {
        false
    }

    fn restored_all(&mut self) {}

    fn sweep(&mut self, _needed: &BTreeSet<NodeIdx>) -> Vec<ChangeHash> {
        Vec::new()
    }

    fn find(graph: &ChangeGraph<Self>, _actors: &ActorTable, name: &ChangeHash) -> Option<NodeIdx> {
        graph.node_for_hash(name)
    }

    fn name(graph: &ChangeGraph<Self>, _actors: &ActorTable, node: NodeIdx) -> ChangeHash {
        graph.hashes.0[node.0 as usize]
    }

    fn name_of_hash(
        _graph: &ChangeGraph<Self>,
        _actors: &ActorTable,
        hash: &ChangeHash,
    ) -> ChangeHash {
        *hash
    }

    fn head_names(graph: &ChangeGraph<Self>, _actors: &ActorTable) -> Vec<ChangeHash> {
        graph.heads().collect()
    }

    fn are_heads(graph: &ChangeGraph<Self>, _actors: &ActorTable, names: &[ChangeHash]) -> bool {
        let names: BTreeSet<_> = names.iter().copied().collect();
        names.into_iter().eq(graph.heads())
    }

    fn dep_hashes(
        _graph: &ChangeGraph<Self>,
        _actors: &ActorTable,
        heads: &[ChangeHash],
    ) -> Vec<ChangeHash> {
        heads.to_vec()
    }
}

/// Only the hashes needed to extend, save and share the document are kept.
#[derive(Debug, Clone, Default)]
pub struct Retained {
    kept: SmallHashMap<NodeIdx, ChangeHash>,
    len: usize,
    /// How many hashes to keep before the next sweep, if over `MIN_SWEEP`.
    limit: usize,
    /// Every freed hash, if one was asked for since a change last lost its own.
    freed: OnceLock<SmallHashMap<ChangeHash, NodeIdx>>,
}

impl Retained {
    pub(crate) fn new(len: usize, kept: SmallHashMap<NodeIdx, ChangeHash>) -> Self {
        let mut this = Self {
            kept,
            len,
            limit: 0,
            freed: OnceLock::new(),
        };
        this.set_limit();
        this
    }

    /// The change with `hash`, if its hash was freed. `rebuild` gives every
    /// freed hash.
    pub(crate) fn find_freed(
        &self,
        hash: &ChangeHash,
        rebuild: impl FnOnce() -> HashMap<NodeIdx, ChangeHash>,
    ) -> Option<NodeIdx> {
        let freed = self.freed.get_or_init(|| {
            let rebuilt = rebuild().into_iter();
            rebuilt.map(|(node, hash)| (hash, node)).collect()
        });
        freed.get(hash).copied()
    }

    fn set_limit(&mut self) {
        self.limit = self.kept.len() + Self::MIN_SWEEP.max(self.len / Self::CHANGES_PER_FREED);
    }

    const MIN_SWEEP: usize = if cfg!(test) { 8 } else { 1024 };
    /// A sweep visits every change, so there must be one hash to free for
    /// every few changes.
    const CHANGES_PER_FREED: usize = 8;
}

#[allow(private_interfaces)]
impl HashRetention for Retained {
    const SAVE_FORMAT: SaveFormat = SaveFormat::BundleNext;

    type Name = ChangeId;

    fn get(&self, node: NodeIdx) -> Option<ChangeHash> {
        self.kept.get(&node).copied()
    }

    fn push(&mut self, hash: ChangeHash) {
        self.kept.insert(NodeIdx(self.len as u32), hash);
        self.len += 1;
    }

    fn extend(&mut self, len: usize, named: Vec<(NodeIdx, ChangeHash)>) {
        self.len += len;
        self.kept.extend(named);
        self.freed.take();
    }

    fn restore(&mut self, node: NodeIdx, hash: ChangeHash) {
        self.kept.insert(node, hash);
    }

    fn sweep_due(&self) -> bool {
        self.kept.len() >= self.limit.max(Self::MIN_SWEEP)
    }

    fn restored_all(&mut self) {
        self.limit = self.kept.len() + Self::MIN_SWEEP;
    }

    fn sweep(&mut self, needed: &BTreeSet<NodeIdx>) -> Vec<ChangeHash> {
        let mut freed = Vec::new();
        self.kept.retain(|node, hash| {
            let keep = needed.contains(node);
            if !keep {
                freed.push(*hash);
            }
            keep
        });
        self.kept.shrink_to_fit();
        self.freed.take();
        self.set_limit();
        freed
    }

    fn find(graph: &ChangeGraph<Self>, actors: &ActorTable, name: &ChangeId) -> Option<NodeIdx> {
        let hint = name.actor_idx_hint();
        let actor = if actors.get(hint) == Some(name.actor()) {
            hint
        } else {
            actors.lookup(name.actor())?
        };
        graph.node_at(actor, name.seq())
    }

    fn name(graph: &ChangeGraph<Self>, actors: &ActorTable, node: NodeIdx) -> ChangeId {
        let (actor, seq) = graph.actor_seq(node);
        ChangeId::from_doc_seq(seq, actors[actor].clone(), actor)
    }

    fn name_of_hash(graph: &ChangeGraph<Self>, actors: &ActorTable, hash: &ChangeHash) -> ChangeId {
        let node = graph.node_for_hash(hash).expect("a change with its hash");
        Self::name(graph, actors, node)
    }

    fn head_names(graph: &ChangeGraph<Self>, actors: &ActorTable) -> Vec<ChangeId> {
        let names = graph.head_nodes().map(|n| Self::name(graph, actors, n));
        let mut names: Vec<_> = names.collect();
        names.sort_unstable();
        names
    }

    fn are_heads(graph: &ChangeGraph<Self>, actors: &ActorTable, names: &[ChangeId]) -> bool {
        let named = graph.nodes_named(names, actors);
        named == graph.head_nodes().collect()
    }

    fn dep_hashes(
        graph: &ChangeGraph<Self>,
        actors: &ActorTable,
        heads: &[ChangeId],
    ) -> Vec<ChangeHash> {
        graph
            .nodes_named(heads, actors)
            .into_iter()
            .map(|node| graph.hash(node))
            .collect()
    }
}
