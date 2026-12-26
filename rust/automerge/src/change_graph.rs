use crate::change::decode_author_footer;
use crate::hash_retention::HashRetention;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::num::NonZeroU32;
use std::ops::Add;
use std::ops::RangeBounds;

use crate::actor::{ActorIndexed, ActorRefs, ActorRemoval, ActorShift, ActorTable};
use crate::hash_retention::{Full, Retained};
use crate::storage::BundleMetadata;
use crate::{
    author::{Author, Authors},
    clock::{Clock, SeqClock},
    error::AutomergeError,
    op_set2::{
        change::{BuildChangeMetadata, CollectedHashes},
        ActorIdx, ValueMeta,
    },
    storage::columns::compression::Uncompressed,
    storage::columns::BadColumnLayout,
    storage::document::ReconstructError as LoadError,
    storage::{Columns, Document, RawColumn, RawColumns},
    types::{is_valid_timestamp, OpId, SmallHashMap},
    Change, ChangeHash,
};

mod fragment;
use fragment::FragmentCache;
pub(crate) use fragment::NodeFragment;
mod members;
pub(crate) use members::{is_rehashable, Members};

/// The graph of changes
///
/// Changes are nodes numbered in the order they were added, parents before children, and each of
/// their properties is a column indexed by node.
#[derive(Debug, Clone)]
pub(crate) struct ChangeGraph<H: HashRetention = crate::hash_retention::Full> {
    pub(crate) hashes: H,
    /// Each change's actor, indexed by change.
    actors: ActorRefs<Vec<ActorIdx>>,
    /// Every change's parents, in node order.
    parents: Vec<NodeIdx>,
    /// Where each change's parents end in `parents`; they start where those of
    /// the change before end.
    parents_end: Vec<u32>,
    seq: Vec<u32>,
    /// A mapping from a [`NodeIdx`] to the maximum op-counter in a given
    /// commit.
    max_ops: Vec<u32>,
    max_op: u32,
    num_ops: hexane::Column<u64>,
    timestamps: hexane::DeltaColumn<i64>,
    messages: hexane::Column<Option<String>>,
    extra_bytes_meta: hexane::PrefixColumn<ValueMeta>,
    extra_bytes_raw: Vec<u8>,
    heads: BTreeSet<ChangeHash>,
    nodes_by_hash: SmallHashMap<ChangeHash, NodeIdx>,
    /// The clock of every [`CACHE_STEP`]th change.
    clock_cache: SmallHashMap<NodeIdx, SeqClock>,
    /// Each actor's changes, in `seq` order.
    seq_index: ActorIndexed<Vec<NodeIdx>>,
    fragment_cache: FragmentCache,
    /// Changes a new fragment needs the hashes of, freed before it formed.
    missing_hashes: Vec<NodeIdx>,
}

pub(crate) struct ChangeGraphCols(ChangeGraph);

/// The columns a graph is loaded from, a row for each change.
pub(crate) struct GraphColumns {
    pub(crate) actors: Vec<ActorIdx>,
    pub(crate) seq: Vec<u32>,
    pub(crate) max_ops: Vec<u32>,
    pub(crate) deps_count: Vec<u32>,
    /// Each change's deps, as rows before its own.
    pub(crate) deps: Vec<u32>,
    pub(crate) timestamps: hexane::DeltaColumn<i64>,
    pub(crate) messages: hexane::Column<Option<String>>,
    pub(crate) extra_meta: hexane::PrefixColumn<ValueMeta>,
    pub(crate) extra: Vec<u8>,
}

const CACHE_STEP: u32 = 16;

/// A copy of `clock`, in one of `spare` if there is any.
fn copied(spare: &mut Vec<SeqClock>, clock: &SeqClock) -> SeqClock {
    match spare.pop() {
        Some(mut row) => {
            row.copy_from(clock);
            row
        }
        None => clock.clone(),
    }
}

#[derive(Hash, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct NodeIdx(pub(crate) u32);

impl Add<usize> for NodeIdx {
    type Output = Self;

    fn add(self, other: usize) -> Self {
        NodeIdx(self.0 + other as u32)
    }
}

/// The index of an actor if they are freshly inserted into the [`ChangeGraph`],
/// i.e. their sequence number is `0`.
///
/// A [`FreshActor`] acts as a witness to ensure type-safety for modifying the
/// actor's related data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FreshActor(usize);

impl FreshActor {
    /// Return the index of the actor.
    pub(crate) fn actor_index(&self) -> usize {
        self.0
    }

    /// Fabricate a witness for tests which model an actor-indexed structure
    /// in isolation from an actual change graph.
    #[cfg(test)]
    pub(crate) fn for_test(index: usize) -> Self {
        Self(index)
    }
}

impl ChangeGraph<Full> {
    pub(crate) fn into_retained(self, also_keep: BTreeSet<NodeIdx>) -> ChangeGraph<Retained> {
        let mut needed = self.needed_nodes(&self.current_seq_clock());
        needed.extend(also_keep);
        let kept = needed.into_iter().map(|n| (n, self.hash(n))).collect();
        let hashes = Retained::new(self.len(), kept);
        self.with_hashes(hashes)
    }
}

impl<H: HashRetention> ChangeGraph<H> {
    pub(crate) fn lacks_needed_hashes(&self) -> bool {
        !self.keeps_every_hash()
            && self
                .needed_nodes(&self.current_seq_clock())
                .iter()
                .any(|n| self.hashes.get(*n).is_none())
    }

    /// Add changes knowing only the `named` hashes, which must include those
    /// of the changes no other depends on. Each change's `deps` are places in
    /// `changes` before its own or, from the end of `changes` on, in
    /// `external`. Each change must be its actor's next, `actors` having the
    /// document's index of each of theirs.
    pub(crate) fn add_unhashed(
        &mut self,
        changes: &[BuildChangeMetadata<'_>],
        actors: &[usize],
        external: &[NodeIdx],
        named: &[(usize, ChangeHash)],
        authors: &mut Authors,
    ) {
        let start = self.len();
        for change in changes.iter().filter(|change| change.seq == 1) {
            let author = decode_author_footer(&change.extra).map(Author::into_owned);
            authors
                .assign_identity(author, actors[change.actor])
                .expect("initial change must match the actor's author association");
        }
        for change in changes {
            let actor = actors[change.actor];
            assert_eq!(self.seq_index[actor].len() as u64 + 1, change.seq);
            self.seq_index.as_mut_slice()[actor].push(NodeIdx(self.parents_end.len() as u32));
            for &dep in &change.deps {
                let dep = dep as usize;
                self.parents.push(match dep.checked_sub(changes.len()) {
                    Some(dep) => external[dep],
                    None => NodeIdx((start + dep) as u32),
                });
            }
            self.parents_end.push(self.parents.len() as u32);
            self.extra_bytes_raw.extend_from_slice(&change.extra);
            self.max_op = self.max_op.max(change.max_op as u32);
        }
        self.actors
            .extend(changes.iter().map(|c| ActorIdx::from(actors[c.actor])));
        self.seq.extend(changes.iter().map(|c| c.seq as u32));
        self.max_ops.extend(changes.iter().map(|c| c.max_op as u32));
        self.num_ops
            .extend(changes.iter().map(|c| c.num_ops() as u64));
        self.timestamps.extend(changes.iter().map(|c| c.timestamp));
        self.messages
            .extend(changes.iter().map(|c| c.message.as_deref()));
        self.extra_bytes_meta
            .extend(changes.iter().map(|c| ValueMeta::from(&*c.extra)));

        let mut unnamed_heads: BTreeSet<_> = (0..changes.len() as u64).collect();
        for dep in changes.iter().flat_map(|c| &c.deps) {
            unnamed_heads.remove(dep);
        }
        for parent in external {
            if let Some(hash) = self.hashes.get(*parent) {
                self.heads.remove(&hash);
            }
        }
        for (place, hash) in named {
            self.nodes_by_hash
                .insert(*hash, NodeIdx((start + place) as u32));
            if unnamed_heads.remove(&(*place as u64)) {
                self.heads.insert(*hash);
            }
        }
        assert!(unnamed_heads.is_empty(), "a head without its hash");
        let named = named.iter();
        self.hashes.extend(
            changes.len(),
            named
                .map(|(place, hash)| (NodeIdx((start + place) as u32), *hash))
                .collect(),
        );
        self.fill_caches(start);
    }

    pub(crate) fn has_unused_actor(&self) -> bool {
        self.seq_index.iter().any(|changes| changes.is_empty())
    }
}

impl ChangeGraph<Retained> {
    /// `hashes` must have the hash of every change, in order.
    pub(crate) fn into_full(self, hashes: Vec<ChangeHash>) -> ChangeGraph<Full> {
        assert_eq!(hashes.len(), self.len());
        self.with_hashes(Full(hashes))
    }
}

impl<H: HashRetention> ChangeGraph<H> {
    fn with_hashes<H2: HashRetention>(self, hashes: H2) -> ChangeGraph<H2> {
        let nodes_by_hash = self
            .node_ids()
            .filter_map(|n| Some((hashes.get(n)?, n)))
            .collect();
        ChangeGraph {
            hashes,
            nodes_by_hash,
            actors: self.actors,
            parents: self.parents,
            parents_end: self.parents_end,
            seq: self.seq,
            max_ops: self.max_ops,
            max_op: self.max_op,
            num_ops: self.num_ops,
            timestamps: self.timestamps,
            messages: self.messages,
            extra_bytes_meta: self.extra_bytes_meta,
            extra_bytes_raw: self.extra_bytes_raw,
            heads: self.heads,
            clock_cache: self.clock_cache,
            seq_index: self.seq_index,
            fragment_cache: self.fragment_cache,
            missing_hashes: self.missing_hashes,
        }
    }

    /// An empty graph tracking the actors in `actors`.
    pub(crate) fn new(actors: &ActorTable) -> Self {
        Self {
            nodes_by_hash: SmallHashMap::default(),
            hashes: H::default(),
            actors: ActorRefs::default(),
            max_ops: Vec::new(),
            max_op: 0,
            num_ops: hexane::Column::new(),
            seq: Vec::new(),
            parents: Vec::new(),
            parents_end: Vec::new(),
            messages: hexane::Column::new(),
            timestamps: hexane::DeltaColumn::new(),
            extra_bytes_meta: hexane::PrefixColumn::new(),
            extra_bytes_raw: Vec::new(),
            heads: BTreeSet::new(),
            clock_cache: SmallHashMap::default(),
            seq_index: ActorIndexed::new(actors),
            fragment_cache: FragmentCache::new(actors),
            missing_hashes: Vec::new(),
        }
    }

    pub(crate) fn all_actor_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.seq_index.iter().enumerate().map(|(i, _)| i)
    }

    pub(crate) fn actor_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.seq_index
            .iter()
            .enumerate()
            .filter_map(|(i, v)| if !v.is_empty() { Some(i) } else { None })
    }

    pub(crate) fn unused_actors(&self) -> impl Iterator<Item = usize> + '_ {
        self.seq_index
            .iter()
            .enumerate()
            .filter_map(|(i, v)| if v.is_empty() { Some(i) } else { None })
    }

    pub(crate) fn heads(&self) -> impl Iterator<Item = ChangeHash> + '_ {
        self.heads.iter().cloned()
    }

    /// A document loaded without verifying its heads may name ones it does not
    /// have; they are left out.
    pub(crate) fn head_nodes(&self) -> impl Iterator<Item = NodeIdx> + '_ {
        self.heads
            .iter()
            .filter_map(|h| self.nodes_by_hash.get(h).copied())
    }

    pub(crate) fn node_for_hash(&self, hash: &ChangeHash) -> Option<NodeIdx> {
        self.nodes_by_hash.get(hash).copied()
    }

    /// The nodes of the `names` this graph has.
    pub(crate) fn nodes_named(&self, names: &[H::Name], actors: &ActorTable) -> BTreeSet<NodeIdx> {
        names
            .iter()
            .filter_map(|name| H::find(self, actors, name))
            .collect()
    }

    pub(crate) fn head_indexes(&self) -> impl Iterator<Item = u64> + '_ {
        self.heads.iter().map(|h| self.nodes_by_hash[h].0 as u64)
    }

    /// Get the maximum operation of the `actor` and `seq` number.
    pub(crate) fn max_op_for_seq(&self, actor: usize, seq: NonZeroU32) -> Option<u32> {
        self.seq_index
            .get(actor)
            .and_then(|v| v.get(seq.get() as usize - 1))
            .and_then(|n| self.max_ops.get(n.0 as usize))
            .copied()
    }

    /// Make room for an actor just inserted into the document's actor table.
    pub(crate) fn insert_actor(&mut self, shift: &ActorShift) {
        self.actors.shift_actors(shift);

        for clock in self.clock_cache.values_mut() {
            clock.shift_actor(shift)
        }
        self.fragment_cache.insert_actor(shift);
        self.seq_index.insert(shift, vec![]);
    }

    /// Forget an actor just removed from the document's actor table. The
    /// actor must have no changes in the graph.
    pub(crate) fn remove_actor(&mut self, removal: &ActorRemoval) {
        let idx = removal.index();
        self.actors
            .remove_actor(removal)
            .expect("removed actor still has changes in the graph");
        if self.seq_index.get(idx).is_some() {
            assert!(self.seq_index[idx].is_empty());
            self.seq_index.remove(removal);
        }
        for clock in &mut self.clock_cache.values_mut() {
            clock.remove_actor(removal)
        }
        self.fragment_cache.remove_actor(removal);
    }

    /// Returns [`FreshActor`] if the given `actor` has no changes in the
    /// [`ChangeGraph`].
    pub(crate) fn fresh_actor(&self, actor: usize) -> Option<FreshActor> {
        (self.seq_for_actor(actor) == 0).then_some(FreshActor(actor))
    }

    pub(crate) fn len(&self) -> usize {
        self.actors.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.actors.is_empty()
    }

    pub(crate) fn hash_to_index(&self, hash: &ChangeHash) -> Option<usize> {
        self.nodes_by_hash.get(hash).map(|n| n.0 as usize)
    }

    pub(crate) fn index_to_hash(&self, index: usize) -> Option<ChangeHash> {
        self.hashes.get(NodeIdx(index as u32))
    }

    pub(crate) fn max_op(&self) -> u64 {
        self.max_op as u64
    }

    pub(crate) fn max_op_for_actor(&self, actor_index: usize) -> u64 {
        self.seq_index
            .get(actor_index)
            .and_then(|s| s.last())
            .and_then(|index| self.max_ops.get(index.0 as usize).cloned())
            .unwrap_or(0) as u64
    }

    /// The clock at the current heads.
    pub(crate) fn current_clock(&self) -> Clock {
        Clock::from_slots_of(&self.seq_index, |changes| {
            changes
                .last()
                .map_or(0, |node| self.max_ops[node.0 as usize])
        })
    }

    pub(crate) fn seq_for_actor(&self, actor: usize) -> u64 {
        self.seq_index
            .get(actor)
            .map(|v| v.len() as u64)
            .unwrap_or(0)
    }

    /// Return the stored actor-table index and sequence for an exact change hash.
    ///
    /// Returns `None` if the hash is absent.
    pub(crate) fn actor_seq_for_hash(&self, hash: &ChangeHash) -> Option<(usize, u32)> {
        let index = self.hash_to_index(hash)?;
        let actor = usize::from(self.actors[index]);
        let seq = self.seq[index];
        Some((actor, seq))
    }

    /// Is the immediately preceding sequence for this actor reachable from
    /// these applied dependencies? Use the sequence clock (not op visibility)
    /// so empty changes count, and test the parent hashes first on linear runs.
    pub(crate) fn has_actor_predecessor(
        &self,
        deps: &[ChangeHash],
        actor: usize,
        predecessor_seq: u64,
    ) -> bool {
        let Ok(predecessor) = self.get_hash_for_actor_seq(actor, predecessor_seq) else {
            return false;
        };
        deps.contains(&predecessor)
            || self
                .seq_clock_for_heads(deps)
                .get_for_actor(&actor)
                .is_some_and(|seq| u64::from(seq.get()) == predecessor_seq)
    }

    /// Returns `true` if `actor_index` can safely advance its sequence under
    /// the heads `seq_clock` was built from: either it has no changes, or its
    /// latest change is covered.
    ///
    /// This checks change ancestry rather than operation visibility, since an
    /// empty change advances an actor's sequence without introducing any
    /// operations.
    ///
    /// Relies on an actor's sequence numbers being contiguous, so that
    /// [`ChangeGraph::seq_for_actor`] names its latest change: [`ChangeGraph::add_changes`]
    /// asserts this, and non-contiguous sequences are rejected on load before
    /// the graph is built.
    pub(crate) fn is_actor_chain_within(&self, actor_index: usize, seq_clock: &SeqClock) -> bool {
        let latest_seq = self.seq_for_actor(actor_index);
        latest_seq == 0
            || seq_clock
                .get_for_actor(&actor_index)
                .is_some_and(|covered| u64::from(covered.get()) >= latest_seq)
    }

    fn num_deps(&self) -> impl Iterator<Item = usize> + '_ {
        self.node_ids().map(|n| self.parents(n).len())
    }

    fn node_ids(&self) -> impl Iterator<Item = NodeIdx> {
        let end = self.len() as u32;
        (0..end).map(NodeIdx)
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) -> RawColumns<Uncompressed> {
        use hexane::EncoderApi;
        use ids::*;

        let actor = hexane::Encoder::<ActorIdx>::encode_to(out, self.actors.iter().copied());
        let seq =
            hexane::DeltaEncoder::<usize>::encode_to(out, self.seq.iter().map(|s| *s as usize));
        let max_op =
            hexane::DeltaEncoder::<usize>::encode_to(out, self.max_ops.iter().map(|m| *m as usize));
        let time_start = out.len();
        out.extend_from_slice(&self.timestamps.save());
        let time = time_start..out.len();
        let message = self.messages.save_to_unless(out, None);

        let num_deps = hexane::Encoder::<usize>::encode_to(out, self.num_deps());
        let deps = hexane::DeltaEncoder::<usize>::encode_to(
            out,
            self.parents.iter().map(|n| n.0 as usize),
        );

        // FIXME - we could eliminate this column if empty but meta isnt all null
        let meta = self.extra_bytes_meta.save_to(out);
        let raw = out.len()..out.len() + self.extra_bytes_raw.len();
        out.extend(&self.extra_bytes_raw);

        [
            RawColumn::new(ACTOR_COL_SPEC, actor),
            RawColumn::new(SEQ_COL_SPEC, seq),
            RawColumn::new(MAX_OP_COL_SPEC, max_op),
            RawColumn::new(TIME_COL_SPEC, time),
            RawColumn::new(MESSAGE_COL_SPEC, message),
            RawColumn::new(DEPS_COUNT_COL_SPEC, num_deps),
            RawColumn::new(DEPS_VAL_COL_SPEC, deps),
            RawColumn::new(EXTRA_META_COL_SPEC, meta),
            RawColumn::new(EXTRA_VAL_COL_SPEC, raw),
        ]
        .into_iter()
        .collect()
    }

    pub(crate) fn is_all_within(&self, clock: &SeqClock) -> bool {
        (0..self.seq_index.len()).all(|actor| {
            let covered = clock.get_for_actor(&actor).map_or(0, |seq| seq.get());
            u64::from(covered) >= self.seq_for_actor(actor)
        })
    }

    /// Node-ordered change hashes included in a causally closed sequence clock.
    pub(crate) fn hashes_at_clock(&self, clock: &SeqClock) -> Vec<ChangeHash> {
        let mut nodes = Vec::new();
        for (actor, changes) in self.seq_index.iter().enumerate() {
            if let Some(seq) = clock.get_for_actor(&actor) {
                nodes.extend_from_slice(&changes[..seq.get() as usize]);
            }
        }
        nodes.sort_unstable();
        nodes.into_iter().map(|n| self.hash(n)).collect()
    }

    /// Reduce the latest included change per actor to causal heads, using the
    /// existing clock cache rather than walking every predecessor unconditionally.
    #[inline(never)]
    pub(crate) fn heads_at_clock(&self, clock: &SeqClock) -> Vec<ChangeHash> {
        let candidates = self
            .seq_index
            .iter()
            .enumerate()
            .filter_map(|(actor, nodes)| {
                let seq = clock.get_for_actor(&actor)?;
                Some(nodes[seq.get() as usize - 1])
            })
            .collect();
        self.maximal_nodes(candidates)
            .into_iter()
            .map(|n| self.hash(n))
            .collect()
    }

    /// Discard candidates in another candidate's past. Node indices are topological;
    /// only the final hash ordering is observable across replicas.
    fn maximal_nodes(&self, mut candidates: Vec<NodeIdx>) -> Vec<NodeIdx> {
        if candidates.len() < 2 {
            return candidates;
        }
        candidates.sort_unstable();
        let mut represented = self.fragment_cache.empty_clock();
        let mut heads = Vec::new();
        while let Some(node) = candidates.pop() {
            let index = node.0 as usize;
            let actor: usize = self.actors[index].into();
            if represented
                .get_for_actor(&actor)
                .is_some_and(|seq| seq.get() >= self.seq[index])
            {
                continue;
            }
            heads.push(node);
            if !candidates.is_empty() {
                SeqClock::merge(
                    &mut represented,
                    &self.calculate_clock(BTreeSet::from([node])),
                );
            }
        }
        heads.sort_unstable_by_key(|n| self.hash(*n));
        heads
    }

    /// Encode change columns for an aligned, dependency-closed sequence clock.
    /// Panics if a selected change depends on history outside that clock.
    pub(crate) fn encode_at_clock(
        &self,
        clock: &SeqClock,
        out: &mut Vec<u8>,
    ) -> (RawColumns<Uncompressed>, Vec<ChangeHash>, Vec<u64>) {
        use hexane::EncoderApi;
        use ids::*;
        let hashes = self.hashes_at_clock(clock);
        let changes = self
            .get_build_metadata(hashes.iter().copied())
            .expect("clock changes are applied");
        let positions: HashMap<usize, usize> = changes
            .iter()
            .enumerate()
            .map(|(i, c)| (c.builder, i))
            .collect();
        let actor =
            hexane::Encoder::<ActorIdx>::encode_to(out, changes.iter().map(|c| c.actor.into()));
        let seq =
            hexane::DeltaEncoder::<usize>::encode_to(out, changes.iter().map(|c| c.seq as usize));
        let max_op = hexane::DeltaEncoder::<usize>::encode_to(
            out,
            changes.iter().map(|c| c.max_op as usize),
        );
        let time = hexane::DeltaEncoder::<i64>::encode_to(out, changes.iter().map(|c| c.timestamp));
        let message = hexane::Encoder::<Option<String>>::encode_to_unless(
            out,
            changes.iter().map(|c| c.message.as_deref()),
            None,
        );
        let num_deps =
            hexane::Encoder::<usize>::encode_to(out, changes.iter().map(|c| c.deps.len()));
        let deps = hexane::DeltaEncoder::<usize>::encode_to(
            out,
            changes
                .iter()
                .flat_map(|c| c.deps.iter().map(|n| positions[&(*n as usize)])),
        );
        let meta = hexane::Encoder::<ValueMeta>::encode_to(
            out,
            changes.iter().map(|c| ValueMeta::from(c.extra.as_ref())),
        );
        let raw_start = out.len();
        for c in &changes {
            out.extend_from_slice(&c.extra);
        }
        let raw = raw_start..out.len();
        let heads = self.heads_at_clock(clock);
        let head_indexes = heads
            .iter()
            .map(|h| positions[&(self.nodes_by_hash[h].0 as usize)] as u64)
            .collect();
        let columns = [
            RawColumn::new(ACTOR_COL_SPEC, actor),
            RawColumn::new(SEQ_COL_SPEC, seq),
            RawColumn::new(MAX_OP_COL_SPEC, max_op),
            RawColumn::new(TIME_COL_SPEC, time),
            RawColumn::new(MESSAGE_COL_SPEC, message),
            RawColumn::new(DEPS_COUNT_COL_SPEC, num_deps),
            RawColumn::new(DEPS_VAL_COL_SPEC, deps),
            RawColumn::new(EXTRA_META_COL_SPEC, meta),
            RawColumn::new(EXTRA_VAL_COL_SPEC, raw),
        ]
        .into_iter()
        .collect();
        (columns, heads, head_indexes)
    }

    pub(crate) fn validate(
        bytes: usize,
        cols: &RawColumns<Uncompressed>,
    ) -> Result<RawColumns<Uncompressed>, BadColumnLayout> {
        use ids::*;
        let _ = Columns::parse2(bytes, cols.iter())?;
        Ok(cols
            .iter()
            .filter(|col| {
                matches!(
                    col.spec(),
                    ACTOR_COL_SPEC
                        | SEQ_COL_SPEC
                        | MAX_OP_COL_SPEC
                        | TIME_COL_SPEC
                        | MESSAGE_COL_SPEC
                        | DEPS_COUNT_COL_SPEC
                        | DEPS_VAL_COL_SPEC
                        | EXTRA_META_COL_SPEC
                        | EXTRA_VAL_COL_SPEC
                )
            })
            .cloned()
            .collect())
    }

    pub(crate) fn opid_to_hash(&self, id: OpId) -> Option<ChangeHash> {
        let actor_indices = self.seq_index.get(id.actor())?;
        let counter = id.counter();
        let index = actor_indices
            .binary_search_by(|n| {
                let i = n.0 as usize;
                let num_ops = self.num_ops.get(i).unwrap_or_default();
                let max_op = self.max_ops[i];
                let start = max_op as u64 - num_ops + 1;
                if counter < start {
                    Ordering::Greater
                } else if (max_op as u64) < counter {
                    Ordering::Less
                } else {
                    Ordering::Equal
                }
            })
            .ok()?;
        let node_idx = actor_indices[index];
        self.hashes.get(node_idx)
    }

    pub(crate) fn has_change(&self, hash: &ChangeHash) -> bool {
        self.nodes_by_hash.contains_key(hash)
    }

    pub(crate) fn get_bundle_metadata<I>(
        &self,
        hashes: I,
    ) -> impl Iterator<Item = Result<BundleMetadata<'_>, MissingDep>>
    where
        I: IntoIterator<Item = ChangeHash>,
    {
        hashes.into_iter().map(|hash| {
            let index = self
                .nodes_by_hash
                .get(&hash)
                .cloned()
                .ok_or(MissingDep(hash))?;
            let i = index.0 as usize;
            let actor = self.actors[i].into();
            let timestamp = self.timestamps.get(i).unwrap_or_default();
            let max_op = self.max_ops[i] as u64;
            let num_ops = self.num_ops.get(i).unwrap_or_default();
            let message = self.messages.get(i).flatten().map(Cow::Borrowed);

            let meta = self.extra_bytes_meta.get(i).unwrap();
            let meta_range = meta.prefix() as usize..meta.total() as usize;
            let extra = Cow::Borrowed(&self.extra_bytes_raw[meta_range]);

            let deps = self
                .parents(index)
                .map(|p| self.hash(p))
                .collect::<Vec<_>>();

            let start_op = max_op - num_ops + 1;
            let seq = self.seq[i] as u64;
            Ok(BundleMetadata {
                hash,
                actor,
                seq,
                start_op,
                max_op,
                timestamp,
                message,
                extra,
                deps,
                builder: i,
            })
        })
    }

    pub(crate) fn get_build_metadata<I>(
        &self,
        hashes: I,
    ) -> Result<Vec<BuildChangeMetadata<'_>>, MissingDep>
    where
        I: IntoIterator<Item = ChangeHash>,
    {
        let indexes: Vec<_> = hashes
            .into_iter()
            .map(|hash| {
                self.nodes_by_hash
                    .get(&hash)
                    .cloned()
                    .ok_or(MissingDep(hash))
            })
            .collect::<Result<_, _>>()?;

        Ok(self.get_build_metadata_for_indexes(indexes))
    }

    pub(crate) fn iter(&self) -> ChangeIter<'_, H> {
        ChangeIter {
            index: 0,
            actors: self.actors.iter(),
            seq: self.seq.iter(),
            max_ops: self.max_ops.iter(),
            num_ops: self.num_ops.iter(),
            timestamps: self.timestamps.iter(),
            messages: self.messages.iter(),
            extra_bytes_meta: self
                .extra_bytes_meta
                .iter_range(0..self.extra_bytes_meta.len()),
            graph: self,
        }
    }

    #[inline(never)]
    pub(crate) fn get_build_metadata_for_indexes<I>(
        &self,
        indexes: I,
    ) -> Vec<BuildChangeMetadata<'_>>
    where
        I: IntoIterator<Item = NodeIdx>,
    {
        let changes = indexes
            .into_iter()
            .map(|index| {
                let i = index.0 as usize;
                let actor = self.actors[i].into();
                let timestamp = self.timestamps.get(i).unwrap_or_default();
                let max_op = self.max_ops[i] as u64;
                let num_ops = self.num_ops.get(i).unwrap_or_default();
                let message = self.messages.get(i).flatten().map(Cow::Borrowed);

                let meta = self.extra_bytes_meta.get(i).unwrap();
                let meta_range = meta.prefix() as usize..meta.total() as usize;
                let extra = Cow::Borrowed(&self.extra_bytes_raw[meta_range]);

                let deps = self.parents(index).map(|p| p.0 as u64).collect::<Vec<_>>();
                let start_op = max_op - num_ops + 1;
                let seq = self.seq[i] as u64;
                BuildChangeMetadata {
                    actor,
                    seq,
                    start_op,
                    max_op,
                    timestamp,
                    message,
                    extra,
                    deps,
                    builder: i,
                }
            })
            .collect();
        changes
    }

    fn get_build_indexes(&self, clock: SeqClock) -> Vec<NodeIdx> {
        let mut change_indexes: Vec<NodeIdx> = Vec::new();
        // walk the state from the given deps clock and add them into the vec
        for (actor_index, actor_changes) in self.seq_index.iter().enumerate() {
            if let Some(seq) = clock.get_for_actor(&actor_index) {
                // find the change in this actors sequence of changes that corresponds to the max_op
                // recorded for them in the clock
                change_indexes.extend(&actor_changes[seq.get() as usize..]);
            } else {
                change_indexes.extend(&actor_changes[..]);
            }
        }

        // ensure the changes are still in sorted order
        change_indexes.sort_unstable();

        change_indexes
    }

    pub(crate) fn get_build_metadata_clock(
        &self,
        have_deps: &[ChangeHash],
    ) -> Vec<BuildChangeMetadata<'_>> {
        let clock = self.seq_clock_for_heads(have_deps);
        let change_indexes = self.get_build_indexes(clock);
        self.get_build_metadata_for_indexes(change_indexes)
    }

    pub(crate) fn get_hash_for_actor_seq(
        &self,
        actor: usize,
        seq: u64,
    ) -> Result<ChangeHash, AutomergeError> {
        self.seq_index
            .get(actor)
            .and_then(|v| v.get(seq as usize - 1))
            .and_then(|i| self.hashes.get(*i))
            .ok_or(AutomergeError::InvalidSeq(seq))
    }

    fn update_heads(&mut self, change: &Change) {
        for d in change.deps() {
            self.heads.remove(d);
        }
        self.heads.insert(change.hash());
    }

    pub(crate) fn add_nodes<
        'a,
        I: Iterator<Item = (&'a Change, usize)> + ExactSizeIterator + Clone,
    >(
        &mut self,
        iter: I,
    ) {
        self.actors
            .extend(iter.clone().map(|(_, a)| ActorIdx::from(a)));
        self.seq.extend(iter.clone().map(|(c, _)| c.seq() as u32));
        self.max_ops
            .extend(iter.clone().map(|(c, _)| c.max_op() as u32));
        self.num_ops
            .extend(iter.clone().map(|(c, _)| c.len() as u64));
        self.timestamps
            .extend(iter.clone().map(|(c, _)| c.timestamp()));
        self.messages.extend(iter.clone().map(|(c, _)| c.message()));
        self.extra_bytes_meta
            .extend(iter.clone().map(|(c, _)| ValueMeta::from(c.extra_bytes())));
        for (c, _) in iter {
            self.extra_bytes_raw.extend_from_slice(c.extra_bytes());
        }
    }

    pub(crate) fn get_fragment(&self, head: ChangeHash) -> Option<Fragment> {
        let fragment = self.node_fragment(self.node_for_hash(&head)?)?;
        Some(self.describe(&fragment))
    }

    /// The fragment `head` ends, if it is one of [`Self::node_fragments`].
    pub(crate) fn listed_fragment(&self, head: NodeIdx) -> Option<NodeFragment> {
        if self.level(head) == 0 && self.fragment_cache.covers(self, head) {
            return None;
        }
        self.node_fragment(head)
    }

    /// The fragment `head` ends, unless a larger one superseded it.
    pub(crate) fn node_fragment(&self, head: NodeIdx) -> Option<NodeFragment> {
        match self.level(head) {
            0 => Some(self.loose_change(head)),
            _ => self.fragment_cache.cached_at(self, head),
        }
    }

    /// Independent proof obligations for any applied fragment, without exporting
    /// its descriptor or reconstructing its members.
    #[inline(never)]
    pub(crate) fn fragment_requirements(
        &self,
        head: ChangeHash,
    ) -> Option<crate::signature::FragmentRequirements> {
        if head.fragment_level() == 0 {
            let (actor, seq) = self.actor_seq_for_hash(&head)?;
            Some(crate::signature::FragmentRequirements::for_members([(
                actor,
                u64::from(seq),
                head,
            )]))
        } else {
            self.fragment_cache.requirements(self, head)
        }
    }

    /// Reconstruct a fixed historical descriptor, including superseded heads.
    #[inline(never)]
    pub(crate) fn get_historical_fragment(&self, head: ChangeHash) -> Option<Fragment> {
        let n = self.nodes_by_hash.get(&head).copied()?;
        if head.fragment_level() == 0 {
            Some(self.describe(&self.loose_change(n)))
        } else {
            self.fragment_cache.get_historical_fragment(self, head)
        }
    }

    /// Check whether every member of `head`'s historical fragment passes `predicate`
    /// without allocating a descriptor.
    pub(crate) fn historical_members_all(
        &self,
        head: ChangeHash,
        mut predicate: impl FnMut(ChangeHash) -> bool,
    ) -> bool {
        if head.fragment_level() == 0 {
            self.nodes_by_hash.contains_key(&head) && predicate(head)
        } else {
            self.fragment_cache
                .historical_members_all(self, head, predicate)
        }
    }

    /// Return the topological node index for `hash`, if present.
    pub(crate) fn node_rank(&self, hash: &ChangeHash) -> Option<u32> {
        self.nodes_by_hash.get(hash).map(|node| node.0)
    }

    fn loose_change(&self, n: NodeIdx) -> NodeFragment {
        assert_eq!(self.level(n), 0);
        NodeFragment {
            head: n,
            boundary: self.parents(n).collect(),
            members: vec![n],
        }
    }

    /// Panics if a hash of `fragment` was freed.
    #[inline(never)]
    pub(crate) fn describe(&self, fragment: &NodeFragment) -> Fragment {
        let hashes = |nodes: &[NodeIdx]| nodes.iter().map(|n| self.hash(*n)).collect();
        let head = self.hash(fragment.head);
        let members: Vec<_> = hashes(&fragment.members);
        let checkpoints = members
            .iter()
            .copied()
            .filter(|h| *h != head && h.fragment_level() > 0)
            .collect();
        Fragment {
            head,
            level: head.fragment_level(),
            boundary: hashes(&fragment.boundary),
            checkpoints,
            members,
        }
    }

    pub(crate) fn fragments<'a, R: RangeBounds<usize> + 'a>(
        &'a self,
        levels: R,
    ) -> impl Iterator<Item = Fragment> + 'a {
        self.fragments_filtered(levels, |_| true)
    }

    pub(crate) fn fragments_filtered<'a, R: RangeBounds<usize> + 'a>(
        &'a self,
        levels: R,
        include_head: impl Fn(&ChangeHash) -> bool + Copy + 'a,
    ) -> impl Iterator<Item = Fragment> + 'a {
        self.node_fragments(levels, move |head| include_head(&self.hash(head)))
            .map(|f| self.describe(&f))
    }

    /// The fragments covering this history at `levels` whose heads pass
    /// `include`, newest first.
    pub(crate) fn node_fragments<'a, R: RangeBounds<usize> + 'a>(
        &'a self,
        levels: R,
        include: impl Fn(NodeIdx) -> bool + 'a,
    ) -> impl Iterator<Item = NodeFragment> + 'a {
        self.fragment_cache.matching(self, levels, include)
    }

    fn bfs_until_clock<'a, I>(
        &'a self,
        seed: I,
        clock: &'a SeqClock,
    ) -> impl Iterator<Item = NodeIdx> + 'a
    where
        I: IntoIterator<Item = NodeIdx>,
    {
        let mut to_visit: VecDeque<_> = seed.into_iter().collect();
        let mut seen: rustc_hash::FxHashSet<_> = to_visit.iter().copied().collect();

        std::iter::from_fn(move || {
            let idx = to_visit.pop_front()?;
            for p in self.parents(idx) {
                if !seen.contains(&p) {
                    let actor = self.actors[p.0 as usize].into();
                    let seq = self.seq[p.0 as usize];
                    if clock.get_for_actor(&actor) < NonZeroU32::new(seq) {
                        seen.insert(p);
                        to_visit.push_back(p);
                    }
                }
            }
            Some(idx)
        })
    }

    fn fill_caches(&mut self, from: usize) {
        self.cache_clocks_from(from);
        for n in from as u32..self.len() as u32 {
            self.cache_fragment(NodeIdx(n));
        }
    }

    pub(crate) fn hash(&self, node: NodeIdx) -> ChangeHash {
        self.hashes.get(node).expect("the change's hash is kept")
    }

    /// A freed hash is always at level 0.
    fn level(&self, node: NodeIdx) -> usize {
        self.hashes
            .get(node)
            .map_or(0, |hash| hash.fragment_level())
    }

    /// Whether the change at `node` has the op ids, time, message and deps of
    /// `change`, whose deps are places among `deps`.
    pub(crate) fn is_like(
        &self,
        node: NodeIdx,
        change: &BuildChangeMetadata<'_>,
        deps: &[Option<NodeIdx>],
    ) -> bool {
        let i = node.0 as usize;
        let mut parents: Vec<_> = self.parents(node).map(Some).collect();
        let mut deps: Vec<_> = change.deps.iter().map(|dep| deps[*dep as usize]).collect();
        parents.sort_unstable();
        deps.sort_unstable();
        u64::from(self.max_ops[i]) == change.max_op
            && self.num_ops.get(i) == Some(change.num_ops() as u64)
            && self.timestamps.get(i) == Some(change.timestamp)
            && self.messages.get(i).flatten() == change.message.as_deref()
            && parents == deps
    }

    pub(crate) fn node_at(&self, actor: usize, seq: u64) -> Option<NodeIdx> {
        let index = usize::try_from(seq).ok()?.checked_sub(1)?;
        self.seq_index.get(actor)?.get(index).copied()
    }

    pub(crate) fn actor_seq(&self, node: NodeIdx) -> (usize, u64) {
        let i = node.0 as usize;
        (self.actors[i].into(), self.seq[i].into())
    }

    /// `nodes`, and the ancestors whose freed hashes theirs depend on.
    pub(crate) fn with_unhashed_ancestors(
        &self,
        nodes: impl IntoIterator<Item = NodeIdx>,
    ) -> BTreeSet<NodeIdx> {
        let mut found: BTreeSet<_> = nodes.into_iter().collect();
        let mut pending: Vec<_> = found.iter().copied().collect();
        while let Some(node) = pending.pop() {
            for parent in self.parents(node) {
                if self.hashes.get(parent).is_none() && found.insert(parent) {
                    pending.push(parent);
                }
            }
        }
        found
    }

    pub(crate) fn take_missing_hashes(&mut self) -> Vec<NodeIdx> {
        std::mem::take(&mut self.missing_hashes)
    }

    pub(crate) fn restore_hash(&mut self, node: NodeIdx, hash: ChangeHash) {
        self.hashes.restore(node, hash);
        self.nodes_by_hash.insert(hash, node);
    }

    pub(crate) fn restored_every_hash(&mut self) {
        self.hashes.restored_all();
    }

    pub(crate) fn keeps_every_hash(&self) -> bool {
        self.nodes_by_hash.len() == self.len()
    }

    pub(crate) fn unhashed_nodes(&self) -> impl Iterator<Item = NodeIdx> + '_ {
        self.node_ids().filter(|n| self.hashes.get(*n).is_none())
    }

    pub(crate) fn is_sweep_due(&self) -> bool {
        self.hashes.sweep_due()
    }

    pub(crate) fn free_hashes(&mut self, also_keep: BTreeSet<NodeIdx>) {
        let mut needed = self.needed_nodes(&self.current_seq_clock());
        needed.extend(also_keep);
        for hash in self.hashes.sweep(&needed) {
            self.nodes_by_hash.remove(&hash);
        }
        self.nodes_by_hash.shrink_to_fit();
    }

    pub(crate) fn nodes_outside(&self, clock: &SeqClock) -> BTreeSet<NodeIdx> {
        self.nodes_by_actor(clock)
            .flat_map(|(_, outside)| outside)
            .copied()
            .collect()
    }

    pub(crate) fn nodes_within(&self, clock: &SeqClock) -> BTreeSet<NodeIdx> {
        self.nodes_by_actor(clock)
            .flat_map(|(within, _)| within)
            .copied()
            .collect()
    }

    fn nodes_by_actor<'a>(
        &'a self,
        clock: &'a SeqClock,
    ) -> impl Iterator<Item = (&'a [NodeIdx], &'a [NodeIdx])> {
        self.seq_index.iter().enumerate().map(|(actor, nodes)| {
            let covered = clock.get_for_actor(&actor).map_or(0, |seq| seq.get());
            nodes.split_at(covered as usize)
        })
    }

    /// The order [`StagedChanges`](crate::staging::StagedChanges) would ready
    /// `nodes` in, had they been staged in this one with every outside dep applied.
    pub(crate) fn in_ready_order(&self, nodes: Vec<NodeIdx>) -> Vec<NodeIdx> {
        let mut places = SmallHashMap::default();
        places.extend(nodes.iter().zip(0u32..).map(|(n, i)| (*n, i)));
        let mut waiting = vec![0; nodes.len()];
        let mut dependents = vec![Vec::new(); nodes.len()];
        for (i, n) in nodes.iter().enumerate() {
            for parent in self.parents(*n).filter_map(|p| places.get(&p)) {
                waiting[i] += 1;
                dependents[*parent as usize].push(i);
            }
        }
        let mut ready: VecDeque<_> = (0..nodes.len()).filter(|i| waiting[*i] == 0).collect();
        let mut ordered = Vec::with_capacity(nodes.len());
        while let Some(i) = ready.pop_front() {
            ordered.push(nodes[i]);
            for &dependent in &dependents[i] {
                waiting[dependent] -= 1;
                if waiting[dependent] == 0 {
                    ready.push_back(dependent);
                }
            }
        }
        ordered
    }

    pub(crate) fn outside_parents(&self, nodes: &BTreeSet<NodeIdx>) -> BTreeSet<NodeIdx> {
        nodes
            .iter()
            .flat_map(|n| self.parents(*n))
            .filter(|p| !nodes.contains(p))
            .collect()
    }

    /// The clock with the first `seq(actor)` changes of each actor.
    pub(crate) fn seq_clock_from_fn(&self, seq: impl Fn(usize) -> u64) -> SeqClock {
        let mut clock = self.fragment_cache.empty_clock();
        for actor in 0..self.seq_index.len() {
            let seq = seq(actor).min(self.seq_for_actor(actor));
            clock.include(actor, (seq > 0).then_some(seq as u32));
        }
        clock
    }

    pub(crate) fn current_seq_clock(&self) -> SeqClock {
        self.calculate_clock(self.head_nodes().collect())
    }

    /// The nearest strict ancestors of `head` at `level` or above, less those
    /// in another's ancestry. `clock` is the clock of `head`.
    fn fragment_boundary(&self, head: NodeIdx, clock: &SeqClock, level: usize) -> Vec<NodeIdx> {
        // The nearest by each actor is enough: an actor's earlier changes are
        // ancestors of its later ones.
        let candidates = self.fragment_cache.leveled().filter_map(|(actor, nodes)| {
            let covered = clock.get_for_actor(&actor)?.get();
            let end = nodes.partition_point(|n| self.seq[n.0 as usize] <= covered);
            nodes[..end]
                .iter()
                .rev()
                .copied()
                .find(|n| *n != head && self.level(*n) >= level)
        });
        let boundary = self.maximal_nodes(candidates.collect());
        #[cfg(feature = "slow_path_assertions")]
        assert_eq!(boundary, self.fragment_boundary_slow(head, level));
        boundary
    }

    #[cfg(feature = "slow_path_assertions")]
    fn fragment_boundary_slow(&self, head: NodeIdx, level: usize) -> Vec<NodeIdx> {
        let mut pending: Vec<_> = self.parents(head).collect();
        let mut seen = HashSet::new();
        let mut boundary = Vec::new();
        while let Some(node) = pending.pop() {
            if !seen.insert(node) {
                continue;
            }
            if self.level(node) >= level {
                boundary.push(node);
            } else {
                pending.extend(self.parents(node));
            }
        }
        self.maximal_nodes(boundary)
    }

    fn cache_fragment(&mut self, head: NodeIdx) {
        let level = self.level(head);
        if level == 0 {
            return;
        }
        let candidate = self.fragment_cache.candidate(self, head, level);
        let actor = self.actors[head.0 as usize].into();
        self.fragment_cache.install(actor, candidate);
        if self.keeps_every_hash() {
            return;
        }
        let needed = self.fragment_cache.pinned_nodes(self, |n| n == head);
        self.missing_hashes
            .extend(needed.iter().filter(|n| self.hashes.get(**n).is_none()));
    }

    /// Panics unless each change is its actor's next and comes after its deps.
    pub(crate) fn add_changes(&mut self, changes: &[(&Change, usize)], authors: &mut Authors) {
        let base = self.len();
        self.add_nodes(changes.iter().copied());
        for (i, (change, actor)) in changes.iter().enumerate() {
            let (hash, actor) = (change.hash(), *actor);
            let node_idx = NodeIdx((base + i) as u32);

            self.max_op = std::cmp::max(self.max_op, change.max_op() as u32);
            self.hashes.push(hash);
            debug_assert!(!self.nodes_by_hash.contains_key(&hash));
            self.nodes_by_hash.insert(hash, node_idx);
            self.update_heads(change);

            if change.seq() == 1 {
                authors
                    .assign_identity(change.author().map(Author::into_owned), actor)
                    .expect("initial change must match the actor's author association");
            } else {
                assert!(change.author().is_none());
            }

            assert!(actor < self.seq_index.len());
            assert_eq!(self.seq_index[actor].len() + 1, change.seq() as usize);
            self.seq_index.as_mut_slice()[actor].push(node_idx);

            self.parents
                .extend(change.deps().iter().map(|h| self.nodes_by_hash[h]));
            self.parents_end.push(self.parents.len() as u32);
        }
        self.fill_caches(base);
    }

    /// Caches the clock of every [`CACHE_STEP`]th change from `base` on.
    ///
    /// A row is kept only until its change's last child, so memory is bounded
    /// by the graph's width. Costs a [`Self::calculate_clock`] for each parent
    /// from before `base`.
    fn cache_clocks_from(&mut self, base: usize) {
        let cached = |n: usize| (n as u32 + 1).is_multiple_of(CACHE_STEP);
        let Some(last) = (base..self.len()).rev().find(|n| cached(*n)) else {
            return;
        };
        let mut children = vec![0u32; last + 1 - base];
        let mut earlier = SmallHashMap::default();
        for n in base..=last {
            for parent in self.parents(NodeIdx(n as u32)) {
                match (parent.0 as usize).checked_sub(base) {
                    Some(row) => children[row] += 1,
                    None => {
                        earlier
                            .entry(parent)
                            .or_insert_with(|| self.calculate_clock([parent].into()));
                    }
                }
            }
        }

        let empty = self.fragment_cache.empty_clock();
        let mut rows: Vec<Option<SeqClock>> = vec![None; children.len()];
        let mut spare: Vec<SeqClock> = Vec::new();
        for n in base..=last {
            let node = NodeIdx(n as u32);
            let mut clock: Option<SeqClock> = None;
            for parent in self.parents(node) {
                let row = (parent.0 as usize).checked_sub(base);
                if let Some(row) = row {
                    children[row] -= 1;
                    if children[row] == 0 {
                        let last_use = rows[row].take().expect("a parent precedes its children");
                        match &mut clock {
                            Some(clock) => {
                                SeqClock::merge(clock, &last_use);
                                spare.push(last_use);
                            }
                            None => clock = Some(last_use),
                        }
                        continue;
                    }
                }
                let shared = match row {
                    Some(row) => rows[row].as_ref().expect("a parent precedes its children"),
                    None => &earlier[&parent],
                };
                match &mut clock {
                    Some(clock) => SeqClock::merge(clock, shared),
                    None => clock = Some(copied(&mut spare, shared)),
                }
            }
            let mut clock = clock.unwrap_or_else(|| copied(&mut spare, &empty));
            clock.include(self.actors[n].into(), self.clock_data_for(node));
            if cached(n) {
                self.clock_cache.insert(node, clock.clone());
            }
            if children[n - base] == 0 {
                spare.push(clock);
            } else {
                rows[n - base] = Some(clock);
            }
        }
    }

    pub(crate) fn deps(&self, hash: &ChangeHash) -> impl Iterator<Item = ChangeHash> + '_ {
        let mut iter = self.nodes_by_hash.get(hash).map(|node| self.parents(*node));
        std::iter::from_fn(move || {
            let next = iter.as_mut()?.next()?;
            self.hashes.get(next)
        })
    }

    pub(crate) fn parents(&self, node_idx: NodeIdx) -> impl ExactSizeIterator<Item = NodeIdx> + '_ {
        let i = node_idx.0 as usize;
        let start = i.checked_sub(1).map_or(0, |prev| self.parents_end[prev]);
        self.parents[start as usize..self.parents_end[i] as usize]
            .iter()
            .copied()
    }

    fn heads_to_nodes<'a>(
        &self,
        heads: &'a [ChangeHash],
    ) -> impl Iterator<Item = NodeIdx> + use<'a, '_, H> {
        heads
            .iter()
            .filter_map(|h| self.nodes_by_hash.get(h))
            .copied()
    }

    pub(crate) fn clock_at_nodes(&self, nodes: BTreeSet<NodeIdx>) -> Clock {
        self.clock_from_seq_clock(&self.calculate_clock(nodes))
    }

    /// The ops of `nodes` and all they build on, or `None` if that is every
    /// op.
    pub(crate) fn history_of(&self, nodes: &[NodeIdx]) -> Option<Clock> {
        let clock = self.calculate_clock(nodes.iter().copied().collect());
        (!self.is_all_within(&clock)).then(|| self.clock_from_seq_clock(&clock))
    }

    pub(crate) fn seq_clock_for_heads(&self, heads: &[ChangeHash]) -> SeqClock {
        let nodes = self.heads_to_nodes(heads);
        self.calculate_clock(nodes.collect())
    }

    #[inline]
    pub(crate) fn clock_from_seq_clock(&self, clock: &SeqClock) -> Clock {
        clock.map_to_clock(|actor, seq| {
            self.seq_index
                .get(actor)
                .and_then(|v| v.get(seq.get() as usize - 1))
                .and_then(|i| self.max_ops.get(i.0 as usize))
                .copied()
        })
    }

    fn clock_data_for(&self, idx: NodeIdx) -> Option<u32> {
        Some(*self.seq.get(idx.0 as usize)?)
    }

    #[inline(never)]
    pub(crate) fn calculate_clock(&self, mut to_visit: BTreeSet<NodeIdx>) -> SeqClock {
        let mut clock = self.fragment_cache.empty_clock();
        // The cached clocks merged so far: they account for all of a covered
        // change's ancestors, not only for the change.
        let mut covered = self.fragment_cache.empty_clock();

        while let Some(node) = to_visit.pop_last() {
            let actor = usize::from(self.actors[node.0 as usize]);
            let seq = self.clock_data_for(node);
            if covered.get_for_actor(&actor) >= seq.and_then(NonZeroU32::new) {
                continue;
            }
            if let Some(cached) = self.clock_cache.get(&node) {
                SeqClock::merge(&mut clock, cached);
                SeqClock::merge(&mut covered, cached);
            } else {
                clock.include(actor, seq);
                to_visit.extend(self.parents(node));
            }
        }

        clock
    }

    pub(crate) fn remove_ancestors(
        &self,
        changes: &mut BTreeSet<ChangeHash>,
        heads: &[ChangeHash],
    ) {
        let nodes = self.heads_to_nodes(heads);
        self.traverse_ancestors(nodes.collect(), |idx| {
            changes.remove(&self.hash(idx));
            true
        });
    }

    fn traverse_ancestors<F: FnMut(NodeIdx) -> bool>(&self, mut to_visit: Vec<NodeIdx>, mut f: F) {
        let mut visited = BTreeSet::new();

        while let Some(idx) = to_visit.pop() {
            if visited.contains(&idx) {
                continue;
            } else {
                visited.insert(idx);
            }
            if f(idx) {
                to_visit.extend(self.parents(idx));
            }
        }
    }
}

impl ChangeGraph<Full> {
    pub(crate) fn get_hashes(&self, have_deps: &[ChangeHash]) -> Cow<'_, [ChangeHash]> {
        if have_deps.is_empty() {
            Cow::Borrowed(&self.hashes.0)
        } else {
            let clock = self.seq_clock_for_heads(have_deps);
            Cow::Owned(
                self.get_build_indexes(clock)
                    .into_iter()
                    .map(|node| self.hash(node))
                    .collect(),
            )
        }
    }

    /// Borrow all applied change hashes in graph order.
    pub(crate) fn applied_hashes(&self) -> &[ChangeHash] {
        &self.hashes.0
    }

    /// Overwrite the stored extra bytes of the applied head `old` with those of
    /// `forged`, which must differ only in its extra bytes (and therefore its
    /// hash). With `rename` the recorded hash is updated to `forged.hash()`;
    /// without it the snapshot keeps claiming `old` for a body that no longer
    /// hashes to it. For forging snapshot fixtures that no honest encoder
    /// produces. `old` must be a head so no dependency edge names it.
    #[cfg(test)]
    pub(crate) fn forge_head_extra_bytes_for_test(
        &mut self,
        old: &ChangeHash,
        forged: &Change,
        rename: bool,
    ) {
        let index = self.hash_to_index(old).expect("hash is applied");
        assert!(self.heads.contains(old), "only heads can be forged");
        let extra = forged.extra_bytes();
        let new_hash = forged.hash();
        let mut raw = Vec::with_capacity(self.extra_bytes_raw.len() + extra.len());
        let mut meta = hexane::PrefixColumn::<ValueMeta>::new();
        for i in 0..self.extra_bytes_meta.len() {
            let current = self.extra_bytes_meta.get(i).unwrap();
            let range = current.prefix() as usize..current.total() as usize;
            let bytes: &[u8] = if i == index {
                extra
            } else {
                &self.extra_bytes_raw[range]
            };
            meta.push(ValueMeta::from(bytes));
            raw.extend_from_slice(bytes);
        }
        self.extra_bytes_meta = meta;
        self.extra_bytes_raw = raw;
        if !rename {
            return;
        }
        self.hashes.0[index] = new_hash;
        let node = self.nodes_by_hash.remove(old).unwrap();
        self.nodes_by_hash.insert(new_hash, node);
        self.heads.remove(old);
        self.heads.insert(new_hash);
    }
}

impl ChangeGraphCols {
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn iter(&self) -> ChangeIter<'_> {
        self.0.iter()
    }

    pub(crate) fn finalize(
        self,
        changes: CollectedHashes,
        actor_table: &ActorTable,
        authors: &mut Authors,
    ) -> Result<ChangeGraph, LoadError> {
        let mut graph = self.0;
        assert_eq!(changes.hashes.len(), graph.len());

        // The encoded change columns only contain each change's maximum op.
        // `load()` estimates op counts from dependencies, but that is ambiguous
        // for an isolated actor whose first change can start above counter 1.
        // Reconstruction counted the ops.
        graph.num_ops = changes.num_ops.into_iter().collect();

        for ((actor, seq), meta) in graph
            .actors
            .iter()
            .zip(&graph.seq)
            .zip(graph.extra_bytes_meta.iter())
        {
            let actor = usize::from(*actor);
            let extra = &graph.extra_bytes_raw[meta.prefix() as usize..meta.total() as usize];
            match decode_author_footer(extra) {
                // Honest encoders only carry the author footer on seq=1; the
                // apply path rejects anything else. Loading must reject it
                // too: skipping the footer would leave the ops unattributed
                // (so masking could never hide them) while Change::author
                // still reports the author.
                Some(_) if *seq != 1 => {
                    let actor = actor_table[actor].clone();
                    return Err(LoadError::AuthorOnNonInitialSeq((*seq).into(), actor));
                }
                Some(author) => authors.assign_author(author.into_owned(), actor)?,
                None if *seq == 1 => authors.assign_identity(None, actor)?,
                None => {}
            }
        }

        let nodes = (0..).map(NodeIdx);
        graph.nodes_by_hash = changes.hashes.iter().copied().zip(nodes).collect();
        graph.hashes = Full(changes.hashes);
        graph.fill_caches(0);

        Ok(graph)
    }

    /// The graph of changes that make `num_ops` ops each, knowing only the
    /// `named` hashes, which must include those of the heads.
    pub(crate) fn finalize_named<H: HashRetention>(
        self,
        num_ops: hexane::Column<u64>,
        named: &[(usize, ChangeHash)],
        actor_table: &ActorTable,
        authors: &mut Authors,
    ) -> Result<ChangeGraph<H>, LoadError> {
        let named = named.iter().map(|(i, hash)| (NodeIdx(*i as u32), *hash));
        let mut hashes = H::default();
        hashes.extend(self.0.len(), named.collect());
        let mut graph = self.0.with_hashes(hashes);
        if num_ops
            .iter()
            .zip(&graph.max_ops)
            .any(|(n, m)| n > (*m).into())
        {
            return Err(LoadError::InvalidMaxOp);
        }
        graph.num_ops = num_ops;

        let mut is_head = vec![true; graph.len()];
        for parent in &graph.parents {
            is_head[parent.0 as usize] = false;
        }
        let heads = graph.node_ids().filter(|n| is_head[n.0 as usize]);
        graph.heads = heads.map(|n| graph.hash(n)).collect();

        let mut next_seq = vec![1; actor_table.len()];
        let mut extra = &graph.extra_bytes_raw[..];
        for ((actor, seq), meta) in graph
            .actors
            .iter()
            .zip(&graph.seq)
            .zip(graph.extra_bytes_meta.iter())
        {
            let actor = usize::from(*actor);
            let (own, rest) = extra.split_at(meta.value.length());
            extra = rest;
            if *seq != next_seq[actor] {
                return Err(LoadError::InvalidSeq(
                    (*seq).into(),
                    actor_table[actor].clone(),
                ));
            }
            next_seq[actor] += 1;
            match decode_author_footer(own) {
                Some(_) if *seq != 1 => {
                    let actor = actor_table[actor].clone();
                    return Err(LoadError::AuthorOnNonInitialSeq((*seq).into(), actor));
                }
                Some(author) => authors.assign_author(author.into_owned(), actor)?,
                None if *seq == 1 => authors.assign_identity(None, actor)?,
                None => {}
            }
        }

        graph.fill_caches(0);
        // `lacks_needed_hashes` finds these too
        graph.missing_hashes.clear();

        Ok(graph)
    }

    /// Load the change columns of `doc`, whose actors are `actor_table`.
    pub(crate) fn load(doc: &Document<'_>, actor_table: &ActorTable) -> Result<Self, LoadError> {
        use ids::*;

        let meta = doc.change_meta();
        let bytes = doc.change_bytes();

        let actors: Vec<ActorIdx> =
            hexane::try_decoder::<ActorIdx>(meta.bytes(ACTOR_COL_SPEC, bytes))?.collect();
        let opts = hexane::LoadOpts::new().with_length(actors.len());
        let deltas = |spec| hexane::DeltaDecoder::<u32>::try_new(meta.bytes(spec, bytes));

        let columns = GraphColumns {
            seq: deltas(SEQ_COL_SPEC)?.collect(),
            max_ops: deltas(MAX_OP_COL_SPEC)?.collect(),
            deps_count: hexane::try_decoder::<u32>(meta.bytes(DEPS_COUNT_COL_SPEC, bytes))?
                .collect(),
            deps: deltas(DEPS_VAL_COL_SPEC)?.collect(),
            timestamps: hexane::DeltaColumn::load_with(
                meta.bytes(TIME_COL_SPEC, bytes),
                opts.with_fill(0i64),
            )?,
            messages: hexane::Column::load_with(
                meta.bytes(MESSAGE_COL_SPEC, bytes),
                opts.with_fill(None),
            )?,
            extra_meta: hexane::PrefixColumn::load_with(
                meta.bytes(EXTRA_META_COL_SPEC, bytes),
                opts,
            )?,
            extra: meta.bytes(EXTRA_VAL_COL_SPEC, bytes).to_vec(),
            actors,
        };
        Self::from_columns(columns, doc.heads().iter().copied().collect(), actor_table)
    }

    pub(crate) fn from_columns(
        columns: GraphColumns,
        heads: BTreeSet<ChangeHash>,
        actor_table: &ActorTable,
    ) -> Result<Self, LoadError> {
        use ids::*;

        let GraphColumns {
            actors,
            seq,
            max_ops,
            deps_count,
            deps,
            timestamps,
            messages,
            extra_meta,
            extra,
        } = columns;
        let num_actors = actor_table.len();
        let max_op = max_ops.iter().copied().max().unwrap_or(0);

        if let Some(a) = actors.iter().copied().map(usize::from).max() {
            if a >= num_actors {
                return Err(LoadError::InvalidActorId(a));
            }
        }

        let len = actors.len();
        if max_ops.len() != len {
            return Err(LoadError::InvalidColumnLength(MAX_OP_COL_SPEC));
        }
        if seq.len() != len {
            return Err(LoadError::InvalidColumnLength(SEQ_COL_SPEC));
        }
        if timestamps.len() != len {
            return Err(LoadError::InvalidColumnLength(TIME_COL_SPEC));
        }
        if let Some(time) = timestamps.iter().find(|t| !is_valid_timestamp(*t)) {
            return Err(LoadError::InvalidTimestamp(time));
        }
        if messages.len() != len {
            return Err(LoadError::InvalidColumnLength(MESSAGE_COL_SPEC));
        }

        let mut seq_index: ActorIndexed<Vec<NodeIdx>> = ActorIndexed::new(actor_table);
        for (i, actor) in actors.iter().enumerate() {
            let actor = actor.0 as usize;
            seq_index.as_mut_slice()[actor].push(NodeIdx(i as u32));
        }

        if deps_count.len() != len {
            return Err(LoadError::InvalidColumnLength(DEPS_COUNT_COL_SPEC));
        }

        let mut parents: Vec<NodeIdx> = deps.into_iter().map(NodeIdx).collect();
        let mut parents_end = Vec::with_capacity(len);
        let mut num_ops_vec = Vec::with_capacity(len);
        let mut start = 0;
        for (count, max_op) in deps_count.into_iter().zip(&max_ops) {
            let mut last_max_op = 0;
            let end = start + count as usize;
            for dep in parents
                .get(start..end)
                .ok_or(LoadError::InvalidColumnLength(DEPS_VAL_COL_SPEC))?
            {
                let dep_max_op = max_ops
                    .get(dep.0 as usize)
                    .ok_or(LoadError::InvalidDep(dep.0))?;
                last_max_op = std::cmp::max(last_max_op, *dep_max_op);
            }
            let num_ops = max_op
                .checked_sub(last_max_op)
                .ok_or(LoadError::InvalidMaxOp)?;
            num_ops_vec.push(num_ops as u64);
            parents_end.push(end as u32);
            start = end;
        }
        parents.truncate(start);
        let num_ops: hexane::Column<u64> = num_ops_vec.into_iter().collect();

        // blank - to be filled out later
        let clock_cache = SmallHashMap::default();
        let hashes = Full::default();
        let nodes_by_hash = SmallHashMap::default();
        let fragment_cache = FragmentCache::new(actor_table);

        Ok(ChangeGraphCols(ChangeGraph {
            hashes,
            actors: ActorRefs(actors),
            parents,
            parents_end,
            seq,
            max_ops,
            max_op,
            num_ops,
            timestamps,
            messages,
            extra_bytes_meta: extra_meta,
            extra_bytes_raw: extra,
            heads,
            nodes_by_hash,
            missing_hashes: Vec::new(),
            clock_cache,
            seq_index,
            fragment_cache,
        }))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("attempted to derive a clock for a change with dependencies we don't have")]
pub struct MissingDep(pub(crate) ChangeHash);

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use std::collections::BTreeMap;

    use crate::{
        make_rng,
        op_set2::{change::build_change, op_set::ResolvedAction, OpSet, TxOp},
        transaction::Transactable,
        types::{ObjMeta, OpId, OpType},
        ActorId, AutoCommit, Automerge, TextEncoding, ROOT,
    };
    use rand::RngExt;

    use super::*;

    mod filtered;

    #[test]
    fn cached_clocks_match_an_uncached_walk() {
        let mut builder = TestGraphBuilder::new();
        let actors: Vec<_> = (0..4).map(|_| builder.actor()).collect();
        let mut last: Vec<_> = actors.iter().map(|a| builder.change(a, 1, &[])).collect();
        for i in 0..60 {
            let (a, b) = (i % 4, i * 7 % 3);
            for _ in 0..i % 6 {
                last[a] = builder.change(&actors[a], 1, &[last[a]]);
            }
            let deps: BTreeSet<_> = [last[a], last[b]].into();
            last[b] = builder.change(&actors[b], 1, &Vec::from_iter(deps));
        }
        let graph = builder.build();

        let mut uncached = graph.clone();
        uncached.clock_cache.clear();
        for base in [0, 1, 15, 16, 40, graph.len()] {
            let mut swept = uncached.clone();
            swept.cache_clocks_from(base);
            let step = CACHE_STEP as usize;
            assert_eq!(
                swept.clock_cache.len(),
                graph.len() / step - base / step,
                "from {base}"
            );
            for n in 0..graph.len() as u32 {
                let clock = uncached.calculate_clock([NodeIdx(n)].into());
                assert_eq!(swept.calculate_clock([NodeIdx(n)].into()), clock);
                if let Some(cached) = swept.clock_cache.get(&NodeIdx(n)) {
                    assert_eq!(*cached, clock);
                }
            }
        }
    }

    #[test]
    fn a_dep_outside_the_columns_is_refused() {
        let actors = ActorTable::from_actors([ActorId::from([1u8])]);
        let load = |dep| {
            let columns = GraphColumns {
                actors: vec![ActorIdx(0), ActorIdx(0)],
                seq: vec![1, 2],
                max_ops: vec![1, 2],
                deps_count: vec![0, 1],
                deps: vec![dep],
                timestamps: [0, 0].into_iter().collect(),
                messages: [None::<String>, None].into_iter().collect(),
                extra_meta: [ValueMeta::from(&[][..]); 2].into_iter().collect(),
                extra: vec![],
            };
            ChangeGraphCols::from_columns(columns, BTreeSet::new(), &actors)
        };
        assert!(load(0).is_ok());
        assert!(matches!(load(2), Err(LoadError::InvalidDep(2))));
    }

    #[test]
    fn deps_past_the_counts_are_dropped() {
        let actors = ActorTable::from_actors([ActorId::from([1u8])]);
        let columns = GraphColumns {
            actors: vec![ActorIdx(0), ActorIdx(0)],
            seq: vec![1, 2],
            max_ops: vec![1, 2],
            deps_count: vec![0, 1],
            deps: vec![0, 1, 7],
            timestamps: [0, 0].into_iter().collect(),
            messages: [None::<String>, None].into_iter().collect(),
            extra_meta: [ValueMeta::from(&[][..]); 2].into_iter().collect(),
            extra: vec![],
        };
        let graph = ChangeGraphCols::from_columns(columns, BTreeSet::new(), &actors).unwrap();
        assert_eq!(graph.0.parents, [NodeIdx(0)]);
    }

    /// A witness is available only for an actor with no changes.
    #[test]
    fn fresh_actor_witnesses_only_actors_without_changes() {
        let mut builder = TestGraphBuilder::new();
        let actor1 = builder.actor();
        let actor2 = builder.actor();
        builder.change(&actor1, 3, &[]);
        let graph = builder.build();

        let (idx1, idx2) = (builder.index(&actor1), builder.index(&actor2));
        assert_eq!(graph.fresh_actor(idx1), None);
        assert_eq!(graph.fresh_actor(idx2).map(|f| f.actor_index()), Some(idx2));
    }

    #[test]
    fn clock_by_heads() {
        let mut builder = TestGraphBuilder::new();
        let actor1 = builder.actor();
        let actor2 = builder.actor();
        let actor3 = builder.actor();
        let change1 = builder.change(&actor1, 10, &[]);
        let change2 = builder.change(&actor2, 20, &[change1]);
        let change3 = builder.change(&actor3, 30, &[change1]);
        let change4 = builder.change(&actor1, 10, &[change2, change3]);
        let graph = builder.build();

        // todo - why 4?
        let mut expected_clock = SeqClock::new(&builder.actors);
        expected_clock.include(builder.index(&actor1), Some(2));
        expected_clock.include(builder.index(&actor2), Some(1));
        expected_clock.include(builder.index(&actor3), Some(1));

        let clock = graph.seq_clock_for_heads(&[change4]);
        assert_eq!(clock, expected_clock);
    }

    /// The error in making a graph of `changes` from its columns.
    fn finalize_error(changes: &[Change], authors: &mut Authors, actors: &ActorTable) -> LoadError {
        let mut graph = ChangeGraph::new(actors);
        graph.add_nodes(changes.iter().map(|c| (c, 0)));
        let collected = CollectedHashes {
            hashes: changes.iter().map(Change::hash).collect(),
            num_ops: changes.iter().map(|c| c.len() as u64).collect(),
            heads: BTreeSet::new(),
        };
        let graph = ChangeGraphCols(graph).finalize(collected, actors, authors);
        graph.expect_err("the changes are malformed")
    }

    fn two_changes() -> (Vec<Change>, ActorTable) {
        let mut doc = AutoCommit::new();
        doc.put(ROOT, "k1", "v1").unwrap();
        doc.commit();
        doc.put(ROOT, "k2", "v2").unwrap();
        doc.commit();
        let changes = doc.get_changes(&[]);
        let actors = ActorTable::from_actors([changes[0].actor_id().clone()]);
        (changes, actors)
    }

    /// An author footer on a seq!=1 change must fail to load, exactly like
    /// the same change applied directly
    /// (`AutomergeError::AuthorOnNonInitialSeq`). Skipping the footer would
    /// leave the ops unattributed, so unhideable by masking, while
    /// `Change::author` still reports the author.
    #[test]
    fn finalize_rejects_author_footer_at_non_initial_seq() {
        use crate::ExpandedChange;

        let (mut changes, actors) = two_changes();
        // the encoding transaction/inner.rs::extra_bytes writes: the
        // Footer::Author discriminant, then a LEB128 length
        let mut forged: ExpandedChange = (&changes[1]).into();
        forged.extra_bytes = vec![1, 2, 0xff, 0xff];
        changes[1] = forged.into();
        assert_eq!(changes[1].seq(), 2);
        assert!(changes[1].author().is_some());

        let err = finalize_error(&changes, &mut Authors::new(&actors), &actors);
        assert!(
            matches!(err, LoadError::AuthorOnNonInitialSeq(2, _)),
            "expected AuthorOnNonInitialSeq(2, _), got {err:?}"
        );
    }

    #[test]
    fn finalize_rejects_conflicting_initial_actor_identities() {
        use crate::ExpandedChange;

        let (mut changes, actors) = two_changes();
        let mut forged: ExpandedChange = (&changes[1]).into();
        forged.seq = 1;
        forged.extra_bytes = vec![1, 1, 9];
        changes[1] = forged.into();
        let mut authors = Authors::new(&actors);
        assert!(matches!(
            finalize_error(&changes, &mut authors, &actors),
            LoadError::AuthorConflict(_)
        ));
        assert!(
            authors.get_authors().is_empty(),
            "rejected named identity was not inserted"
        );
    }

    #[test]
    fn actor_seq_for_hash_resolves_exact_changes_including_empty_changes() {
        let mut builder = TestGraphBuilder::new();
        let actor_a = builder.actor();
        let actor_b = builder.actor();

        let a1 = builder.change(&actor_a, 10, &[]);
        let a2 = builder.change(&actor_a, 0, &[a1]);
        let b1 = builder.change(&actor_b, 1, &[]);
        let graph = builder.build();

        assert_eq!(
            graph.actor_seq_for_hash(&a1),
            Some((builder.index(&actor_a), 1)),
        );
        // Empty changes advance the change sequence, not the operation counter.
        assert_eq!(
            graph.actor_seq_for_hash(&a2),
            Some((builder.index(&actor_a), 2)),
        );
        assert_eq!(
            graph.actor_seq_for_hash(&b1),
            Some((builder.index(&actor_b), 1)),
        );
        assert_eq!(graph.actor_seq_for_hash(&ChangeHash([0xff; 32])), None,);
    }

    #[test]
    fn max_op_for_seq_translates_a_seq_to_that_changes_max_op() {
        let mut builder = TestGraphBuilder::new();
        let actor1 = builder.actor();
        let actor2 = builder.actor();
        let change1 = builder.change(&actor1, 10, &[]); // ops 1..=10
        builder.change(&actor1, 5, &[change1]); // ops 11..=15
        let graph = builder.build();
        let a1 = builder.index(&actor1);
        let a2 = builder.index(&actor2);
        let seq = |n: u32| std::num::NonZeroU32::new(n).unwrap();
        // a known seq maps to the max op counter of that change
        assert_eq!(graph.max_op_for_seq(a1, seq(1)), Some(10));
        assert_eq!(graph.max_op_for_seq(a1, seq(2)), Some(15));
        // a seq past the actor's recorded history has no translation
        assert_eq!(graph.max_op_for_seq(a1, seq(3)), None);
        // an actor with no changes has none either
        assert_eq!(graph.max_op_for_seq(a2, seq(1)), None);
        // as does an actor the graph has never seen
        assert_eq!(graph.max_op_for_seq(99, seq(1)), None);
    }

    #[test]
    fn remove_ancestors() {
        let mut builder = TestGraphBuilder::new();
        let actor1 = builder.actor();
        let actor2 = builder.actor();
        let actor3 = builder.actor();
        let change1 = builder.change(&actor1, 10, &[]);
        let change2 = builder.change(&actor2, 20, &[change1]);
        let change3 = builder.change(&actor3, 30, &[change1]);
        let change4 = builder.change(&actor1, 10, &[change2, change3]);
        let graph = builder.build();

        let mut changes = vec![change1, change2, change3, change4]
            .into_iter()
            .collect::<BTreeSet<_>>();
        let heads = vec![change2];
        graph.remove_ancestors(&mut changes, &heads);

        let expected_changes = vec![change3, change4].into_iter().collect::<BTreeSet<_>>();

        assert_eq!(changes, expected_changes);
    }

    struct TestGraphBuilder {
        actors: ActorTable,
        changes: Vec<Change>,
        graph: ChangeGraph,
        seqs_by_actor: BTreeMap<ActorId, u64>,
        rng: rand::rngs::SmallRng,
    }

    impl TestGraphBuilder {
        fn new() -> Self {
            let actors = ActorTable::new();
            TestGraphBuilder {
                graph: ChangeGraph::new(&actors),
                actors,
                changes: Vec::new(),
                seqs_by_actor: BTreeMap::new(),
                rng: crate::make_rng(),
            }
        }

        /// Create a new random [`ActorId`], inserted into the graph.
        fn actor(&mut self) -> ActorId {
            use rand::RngExt;
            let actor = ActorId::from(self.rng.random::<[u8; 16]>().to_vec());
            let shift = self.actors.insert([actor.clone()]);
            self.graph
                .insert_actor(&shift.expect("random actor already present"));
            actor
        }

        fn index(&self, actor: &ActorId) -> usize {
            self.actors.lookup(actor).unwrap()
        }

        /// Create a change with `num_new_ops` and `parents` for `actor`
        ///
        /// The `start_op` and `seq` of the change will be computed from the
        /// previous changes for the same actor.
        fn change(
            &mut self,
            actor: &ActorId,
            num_new_ops: usize,
            parents: &[ChangeHash],
        ) -> ChangeHash {
            let mut authors = Authors::new(&self.actors);
            let osd = OpSet::from_actors(self.actors.to_vec(), TextEncoding::platform_default());

            let start_op = parents
                .iter()
                .map(|c| {
                    self.changes
                        .iter()
                        .find(|change| change.hash() == *c)
                        .unwrap()
                        .max_op()
                })
                .max()
                .unwrap_or(0)
                + 1;

            let actor_idx = self.index(actor);
            let ops = (0..num_new_ops)
                .map(|opnum| {
                    TxOp::map(
                        OpId::new(start_op + opnum as u64, actor_idx),
                        ObjMeta::root(),
                        0,
                        ResolvedAction::VisibleUpdate(OpType::Put("value".into())),
                        "key".to_string(),
                        vec![],
                    )
                })
                .collect::<Vec<_>>();

            let timestamp = 0;
            let seq = self.seqs_by_actor.entry(actor.clone()).or_insert(1);
            let meta = BuildChangeMetadata {
                actor: actor_idx,
                builder: 0,
                deps: parents
                    .iter()
                    .map(|h| self.graph.hash_to_index(h).unwrap() as u64)
                    .collect(),
                seq: *seq,
                max_op: start_op + ops.len() as u64 - 1,
                start_op,
                timestamp,
                message: None,
                extra: Cow::Owned(vec![]),
            };
            let change = Change::new(build_change(&ops, &meta, &self.graph, &osd.actors));
            *seq = seq.checked_add(1).unwrap();
            let hash = change.hash();
            self.graph
                .add_changes(&[(&change, actor_idx)], &mut authors);
            self.changes.push(change);
            hash
        }

        fn build(&self) -> ChangeGraph {
            let mut authors = Authors::new(&self.actors);
            let mut graph = ChangeGraph::new(&self.actors);
            for change in &self.changes {
                let actor_idx = self.index(change.actor_id());
                graph.add_changes(&[(change, actor_idx)], &mut authors);
            }
            graph
        }

        fn all_hashes(&self) -> Vec<ChangeHash> {
            self.changes.iter().map(|c| c.hash()).collect()
        }
    }

    fn fragment_fork_changes() -> [Change; 3] {
        // These are hardcoded changes that reproduce a structure like this:
        //
        //           F  (level 1)
        //          / \
        //         H   K
        //  (level 1) (level 2)
        //
        // They can be produced by the following (using the JS API):
        //
        // F = emptyChange(init({ actor: "aa" }), { time: 304 })
        // H = emptyChange(clone(F, { actor: "cc" }), { time: 381 })
        // K = emptyChange(clone(F, { actor: "bb" }), { time: 17758 })
        //
        // The distinct actor IDs make H and K independent writers. Timestamps
        // are mined hash nonces giving F/H level 1 and K level 2, not an ordering:
        // H and K are concurrent because they both depend only on F.
        // Each hex string is that document's own change (not its ancestors).
        // Keeping the mined bytes avoids searching for a level-2 hash at runtime.
        [
            "856f4a8300779194010a0001aa0101b002000000",
            "856f4a8300619aad012a01007791944ed174f20cb0268401fab1528d20835916d604b0a0fe591eb690ad2201cc0101fd02000000",
            "856f4a8300001334012b01007791944ed174f20cb0268401fab1528d20835916d604b0a0fe591eb690ad2201bb0101de8a01000000",
        ]
        .map(|bytes| Change::from_bytes(hex::decode(bytes).unwrap()).unwrap())
    }

    fn fragment_snapshot(doc: &Automerge) -> (Vec<Fragment>, Vec<Vec<u8>>) {
        // Compare sets of fragments, independently of their enumeration order.
        let mut fragments = doc.fragments(..);
        fragments.sort_by_key(|f| f.head);
        assert_fragment_invariants(&fragments);
        let bundles = doc.bundle_fragments(fragments.clone());
        (fragments, bundles)
    }

    #[test]
    fn fragment_boundaries_ignore_concurrent_coalescing() {
        let [f, h, k] = fragment_fork_changes();
        assert_eq!(f.hash().fragment_level(), 1);
        assert_eq!(h.hash().fragment_level(), 1);
        assert_eq!(k.hash().fragment_level(), 2);

        let mut expected = Automerge::new();
        expected
            .apply_changes([f.clone(), h.clone(), k.clone()])
            .unwrap();
        let expected_h = Fragment {
            head: h.hash(),
            level: 1,
            boundary: vec![f.hash()],
            checkpoints: vec![],
            members: vec![h.hash()],
        };
        assert_eq!(expected.get_fragment(h.hash()), Some(expected_h.clone()));
        let snapshot = fragment_snapshot(&expected);

        // Include out-of-order delivery to exercise queued changes as well.
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let changes = [&f, &h, &k];
            let mut doc = Automerge::new();
            for i in order {
                doc.apply_changes([changes[i].clone()]).unwrap();
            }
            assert_eq!(doc.get_fragment(h.hash()), Some(expected_h.clone()));
            assert_eq!(fragment_snapshot(&doc), snapshot);
            assert_eq!(
                fragment_snapshot(&Automerge::load(&doc.save()).unwrap()),
                snapshot
            );

            let bundle = doc.bundle([h.hash()]).unwrap();
            assert_eq!(bundle.deps(), &[f.hash()]);
            assert_eq!(
                bundle
                    .to_changes()
                    .unwrap()
                    .iter()
                    .map(Change::hash)
                    .collect::<Vec<_>>(),
                vec![h.hash()]
            );

            let mut loaded = Automerge::new();
            for bytes in &snapshot.1 {
                loaded.load_incremental(bytes).unwrap();
            }
            assert_eq!(loaded.get_heads(), doc.get_heads());
            assert_eq!(fragment_snapshot(&loaded), snapshot);
        }

        let mut left = Automerge::new();
        left.apply_changes([f.clone(), h]).unwrap();
        let before = fragment_snapshot(&left);
        let mut right = Automerge::new();
        right.apply_changes([f, k]).unwrap();
        let right_before = fragment_snapshot(&right);
        let mut merged = left.clone();
        merged.merge(&mut right).unwrap();
        assert_eq!(fragment_snapshot(&merged), snapshot);
        assert_eq!(
            fragment_snapshot(&left),
            before,
            "merging a clone changed its source"
        );
        assert_eq!(fragment_snapshot(&right), right_before);
        right.merge(&mut left).unwrap();
        assert_eq!(fragment_snapshot(&right), snapshot);
    }

    fn change_at_level(mut change: crate::ExpandedChange, level: usize) -> Change {
        for time in 0..1_000_000 {
            change.time = time;
            let candidate = Change::from(change.clone());
            if candidate.hash().fragment_level() == level {
                return candidate;
            }
        }
        panic!("could not find a change at level {level}");
    }

    #[test]
    #[allow(deprecated)]
    fn fragment_merge_bundles_ignore_arrival_order() {
        let [f, _, _] = fragment_fork_changes();
        let mut base = Automerge::new();
        base.apply_changes([f.clone()]).unwrap();
        let branches: Vec<_> = [1u8, 2]
            .into_iter()
            .map(|actor| {
                let mut branch = base.clone();
                branch.set_actor(ActorId::from(&[actor][..])).unwrap();
                let mut tx = branch.transaction();
                tx.put(ROOT, "value", actor as i64).unwrap();
                tx.put(ROOT, format!("branch{actor}"), true).unwrap();
                tx.commit();
                let change = branch.get_changes(&[f.hash()]).pop().unwrap();
                change_at_level((&change).into(), 0)
            })
            .collect();
        let mut merge: crate::ExpandedChange = (&f).into();
        merge.actor_id = ActorId::from(&[3][..]);
        merge.start_op = std::num::NonZeroU64::new(3).unwrap();
        merge.deps = branches.iter().map(Change::hash).collect();
        merge.deps.sort();
        let merge = change_at_level(merge, 1);

        let mut expected = None;
        for order in [[0, 1], [1, 0]] {
            let mut doc = base.clone();
            for i in order {
                doc.apply_changes([branches[i].clone()]).unwrap();
            }
            doc.apply_changes([merge.clone()]).unwrap();
            let fragment = doc.get_fragment(merge.hash()).unwrap();
            assert_eq!(fragment.boundary, vec![f.hash()]);
            assert!(fragment.checkpoints.is_empty());
            assert_eq!(fragment.members.len(), 3);
            let snapshot = fragment_snapshot(&doc);
            if let Some(expected) = &expected {
                assert_eq!(&snapshot, expected);
            } else {
                expected = Some(snapshot.clone());
            }
            assert_eq!(
                fragment_snapshot(&Automerge::load(&doc.save()).unwrap()),
                snapshot
            );
            let mut loaded = Automerge::new();
            for bytes in &snapshot.1 {
                loaded.load_incremental(bytes).unwrap();
            }
            assert_eq!(loaded.get_heads(), doc.get_heads());
            assert_eq!(loaded.hydrate(None), doc.hydrate(None));
            assert_eq!(fragment_snapshot(&loaded), snapshot);
        }
    }

    #[test]
    fn fragment_boundary_stops_at_nearest_ancestor() {
        let [f, h, _] = fragment_fork_changes();
        let mut child: crate::ExpandedChange = (&f).into();
        child.actor_id = ActorId::from(&[5][..]);
        child.deps = vec![h.hash()];
        let child = change_at_level(child, 1);
        let mut doc = Automerge::new();
        doc.apply_changes([f, h.clone(), child.clone()]).unwrap();
        let fragment = doc.get_fragment(child.hash()).unwrap();
        assert_eq!(fragment.boundary, vec![h.hash()]);
        assert_eq!(fragment.members, vec![child.hash()]);
        assert!(fragment.checkpoints.is_empty());
    }

    #[test]
    fn historical_fragment_keeps_the_maximal_boundary_after_compaction() {
        let [a, b, _] = fragment_fork_changes();
        let child = |actor: u8, deps: &[ChangeHash], level| {
            let mut change: crate::ExpandedChange = (&a).into();
            change.actor_id = ActorId::from([actor]);
            change.deps = deps.to_vec();
            change.deps.sort();
            change_at_level(change, level)
        };
        let x = child(3, &[a.hash()], 0);
        let h = child(4, &[b.hash(), x.hash()], 1);
        let higher = child(5, &[h.hash()], 2);
        let mut doc = Automerge::new();
        doc.apply_changes([h.clone(), x.clone(), b.clone(), a])
            .unwrap();
        let expected = doc.get_fragment(h.hash()).unwrap();
        assert_eq!(expected.boundary, [b.hash()]);
        assert_eq!(expected.members, [h.hash(), x.hash()]);
        doc.apply_changes([higher]).unwrap();
        for doc in [Automerge::load(&doc.save()).unwrap(), doc] {
            assert!(doc.get_fragment(h.hash()).is_none());
            assert_eq!(
                doc.change_graph.get_historical_fragment(h.hash()),
                Some(expected.clone())
            );
        }
    }

    #[test]
    fn fragment_merge_boundary_is_a_causal_cut() {
        let [f, h, k] = fragment_fork_changes();
        let mut merge: crate::ExpandedChange = (&f).into();
        merge.actor_id = ActorId::from(&[4][..]);
        merge.deps = vec![h.hash(), k.hash()];
        merge.deps.sort();
        let merge = change_at_level(merge, 2);
        let mut expected = None;
        for branches in [[h.clone(), k.clone()], [k.clone(), h.clone()]] {
            let mut doc = Automerge::new();
            doc.apply_changes([f.clone()]).unwrap();
            doc.apply_changes(branches).unwrap();
            doc.apply_changes([merge.clone()]).unwrap();
            let fragment = doc.get_fragment(merge.hash()).unwrap();
            assert_eq!(fragment.boundary, vec![k.hash()]);
            assert_eq!(fragment.checkpoints, vec![h.hash()]);
            // F is reachable through H, but is already in K's causal history.
            assert_eq!(fragment.members, vec![merge.hash(), h.hash()]);
            let bundle = doc.bundle(fragment.members.clone()).unwrap();
            assert_eq!(
                bundle.deps().iter().copied().collect::<BTreeSet<_>>(),
                BTreeSet::from([f.hash(), k.hash()])
            );
            let mut loaded = Automerge::new();
            loaded.apply_changes([f.clone(), k.clone()]).unwrap();
            loaded
                .apply_changes([fragment.parse_with_signatures(bundle.bytes()).unwrap()])
                .unwrap();
            assert_eq!(loaded.get_heads(), doc.get_heads());
            let snapshot = fragment_snapshot(&doc);
            assert_eq!(fragment_snapshot(&loaded), snapshot);
            if let Some(expected) = &expected {
                assert_eq!(&snapshot, expected);
            } else {
                expected = Some(snapshot);
            }
        }
    }

    #[test]
    fn fragments_converge_after_shuffled_delivery() {
        use rand::{seq::SliceRandom, SeedableRng};

        let mut builder = TestGraphBuilder::new();
        builder.rng = rand::rngs::SmallRng::seed_from_u64(42);
        let a = builder.actor();
        let b = builder.actor();
        let root = builder.change(&a, 1, &[]);
        let (mut left, mut right) = (root, root);
        for i in 0..600 {
            left = builder.change(&a, 1, &[left]);
            right = builder.change(&b, 1, &[right]);
            if i % 50 == 49 {
                left = builder.change(&a, 1, &[left, right]);
                right = left;
            }
        }
        let mut doc = Automerge::new();
        doc.apply_changes(builder.changes.clone()).unwrap();
        assert!(!doc.fragments(1..).is_empty());
        let expected = fragment_snapshot(&doc);
        for _ in 0..5 {
            builder.changes.shuffle(&mut builder.rng);
            let mut replica = Automerge::new();
            replica.apply_changes(builder.changes.clone()).unwrap();
            assert_eq!(fragment_snapshot(&replica), expected);
            let loaded = Automerge::load(&replica.save()).unwrap();
            assert_eq!(fragment_snapshot(&loaded), expected);
        }
    }

    #[test]
    fn fragment_clock_requirements_match_exported_membership() {
        use rand::SeedableRng;

        let mut builder = TestGraphBuilder::new();
        // Fixed seed: the hashes depend only on the random actors, and about 1
        // in 100 runs too few of them land at fragment level >= 1 for any
        // fragment to have a boundary.
        builder.rng = rand::rngs::SmallRng::seed_from_u64(42);
        let a = builder.actor();
        let b = builder.actor();
        let mut left = builder.change(&a, 0, &[]);
        let mut right = builder.change(&b, 0, &[]);
        for i in 0..600 {
            left = builder.change(&a, 0, &[left]);
            right = builder.change(&b, 0, &[right]);
            if i % 50 == 49 {
                left = builder.change(&a, 0, &[left, right]);
                right = left;
            }
        }
        let graph = builder.build();
        let fragments: Vec<_> = graph.fragments(..).collect();
        assert!(fragments.iter().any(|f| f.level > 0));
        assert!(fragments.iter().any(|f| !f.boundary.is_empty()));
        for fragment in fragments {
            let expected = crate::signature::FragmentRequirements::for_members(
                fragment.members.iter().map(|hash| {
                    let (actor, seq) = graph.actor_seq_for_hash(hash).unwrap();
                    (actor, u64::from(seq), *hash)
                }),
            );
            assert_eq!(graph.fragment_requirements(fragment.head), Some(expected));
            assert_eq!(graph.get_historical_fragment(fragment.head), Some(fragment));
        }
        assert!(graph
            .fragment_requirements(ChangeHash([0xff; 32]))
            .is_none());
    }

    #[test]
    fn fragments_cover_all_changes() {
        // Create a long linear chain — with ~1000 changes, we expect several
        // with fragment_level >= 1 (roughly 1 in 256).
        let mut builder = TestGraphBuilder::new();
        let actor = builder.actor();
        let mut prev = vec![];
        for _ in 0..1000 {
            let h = builder.change(&actor, 1, &prev);
            prev = vec![h];
        }
        let graph = builder.build();
        let all_hashes: BTreeSet<_> = builder.all_hashes().into_iter().collect();

        let fragments: Vec<_> = graph.fragments(..).collect();

        // Collect all members hashes across all fragments
        // (hashes may appear in multiple fragments — this is expected)
        let mut covered: BTreeSet<ChangeHash> = BTreeSet::new();
        for f in &fragments {
            for h in &f.members {
                covered.insert(*h);
            }
        }

        // Every change must appear in at least one fragment
        let missing: Vec<_> = all_hashes.difference(&covered).collect();
        assert!(
            missing.is_empty(),
            "changes not covered by any fragment: {:?}",
            missing,
        );
    }

    fn assert_fragment_invariants(fragments: &[Fragment]) {
        for f in fragments {
            // level must match the fragment_level of the id hash
            assert_eq!(
                f.level,
                f.head.fragment_level(),
                "fragment level mismatch for {:?}",
                f.head
            );

            // id must be in members
            assert!(
                f.members.contains(&f.head),
                "fragment id {:?} not found in its own members",
                f.head
            );

            // Checkpoints must exclude both the head and the boundary.
            assert!(!f.checkpoints.contains(&f.head));
            for boundary in &f.boundary {
                assert!(!f.checkpoints.contains(boundary));
            }
            for checkpoint in &f.checkpoints {
                assert!(f.members.contains(checkpoint));
                assert!(checkpoint.fragment_level() > 0);
                assert!(checkpoint.fragment_level() < f.level);
            }

            // deps must be equal or higher level than the fragment
            for dep in &f.boundary {
                assert!(
                    dep.fragment_level() >= f.level,
                    "fragment {:?} (level {}) has dep {:?} with lower level {}",
                    f.head,
                    f.level,
                    dep,
                    dep.fragment_level(),
                );
            }

            // members must not contain a hash with a higher level than the id
            for h in &f.members {
                assert!(
                    h.fragment_level() <= f.level,
                    "fragment {:?} (level {}) contains {:?} with higher level {}",
                    f.head,
                    f.level,
                    h,
                    h.fragment_level(),
                );
            }
        }
    }

    #[test]
    fn fragment_id_and_level_consistent() {
        let mut builder = TestGraphBuilder::new();
        let actor = builder.actor();
        let mut prev = vec![];
        for _ in 0..1000 {
            let h = builder.change(&actor, 1, &prev);
            prev = vec![h];
        }
        let graph = builder.build();
        let fragments: Vec<_> = graph.fragments(..).collect();

        assert_fragment_invariants(&fragments);
    }

    #[test]
    fn fragment_checkpoints_exclude_head_and_boundary() {
        // Fix the actor and change contents so fragment levels are deterministic.
        let mut doc = AutoCommit::new()
            .with_actor(ActorId::from(&[1][..]))
            .unwrap();
        for value in 0..1500 {
            doc.put(ROOT, "counter", value).unwrap();
            doc.commit();
        }

        let fragments = doc.fragments(1..);
        assert!(!fragments.is_empty(), "expected bundled fragments");
        assert!(
            fragments.iter().any(|f| !f.boundary.is_empty()),
            "expected a fragment with a boundary to exercise boundary exclusion",
        );
        for fragment in fragments {
            assert!(fragment.members.contains(&fragment.head));
            assert!(
                !fragment.checkpoints.contains(&fragment.head),
                "fragment {:?} contains its own head as a checkpoint",
                fragment.head,
            );
            for boundary in &fragment.boundary {
                assert!(
                    !fragment.checkpoints.contains(boundary),
                    "fragment {:?} contains boundary {:?} as a checkpoint",
                    fragment.head,
                    boundary,
                );
            }
            assert_eq!(doc.get_fragment(fragment.head), Some(fragment));
        }
    }

    #[test]
    fn fragments_work_with_concurrent_actors() {
        let mut builder = TestGraphBuilder::new();
        let actor1 = builder.actor();
        let actor2 = builder.actor();

        // Build two concurrent chains that merge periodically
        let root = builder.change(&actor1, 1, &[]);
        let mut tip1 = root;
        let mut tip2 = root;
        for i in 0..500 {
            tip1 = builder.change(&actor1, 1, &[tip1]);
            tip2 = builder.change(&actor2, 1, &[tip2]);
            if i % 50 == 49 {
                // merge
                let merge = builder.change(&actor1, 1, &[tip1, tip2]);
                tip1 = merge;
                tip2 = merge;
            }
        }
        let graph = builder.build();
        let all_hashes: BTreeSet<_> = builder.all_hashes().into_iter().collect();
        let fragments: Vec<_> = graph.fragments(..).collect();

        let mut covered: BTreeSet<ChangeHash> = BTreeSet::new();
        for f in &fragments {
            for h in &f.members {
                covered.insert(*h);
            }
        }

        let missing: Vec<_> = all_hashes.difference(&covered).collect();
        assert!(
            missing.is_empty(),
            "changes not covered by any fragment: {:?}",
            missing,
        );

        assert_fragment_invariants(&fragments);
    }

    #[test]
    fn fragment_deps_reference_known_hashes() {
        let mut builder = TestGraphBuilder::new();
        let actor = builder.actor();
        let mut prev = vec![];
        for _ in 0..1000 {
            let h = builder.change(&actor, 1, &prev);
            prev = vec![h];
        }
        let graph = builder.build();
        let all_hashes: BTreeSet<_> = builder.all_hashes().into_iter().collect();
        let fragments: Vec<_> = graph.fragments(..).collect();
        let covered: BTreeSet<_> = fragments
            .iter()
            .flat_map(|f| f.members.iter().copied())
            .collect();

        for f in &fragments {
            for dep in &f.boundary {
                assert!(
                    all_hashes.contains(dep),
                    "fragment {:?} has dep {:?} not in change graph",
                    f.head,
                    dep
                );
                // A boundary need not remain a standalone fragment head: it
                // can be covered by a higher-level fragment on another branch.
                assert!(covered.contains(dep));
            }
        }
    }

    #[test]
    fn fragments_filtered_by_levels() {
        // 5000 changes gives ~20 expected level-1 fragments (1 hash in 256)
        // so seeing zero cached fragments would be extraordinarily unlikely.
        let mut builder = TestGraphBuilder::new();
        let actor = builder.actor();
        let mut prev = vec![];
        for _ in 0..5000 {
            let h = builder.change(&actor, 1, &prev);
            prev = vec![h];
        }
        let graph = builder.build();
        let heads: Vec<_> = graph.heads().collect();

        let all: Vec<_> = graph.fragments(..).collect();
        let loose: Vec<_> = graph.fragments(0..=0).collect();
        let cached: Vec<_> = graph.fragments(1..).collect();

        // loose + cached partition the full range
        assert_eq!(loose.len() + cached.len(), all.len());
        assert!(
            !cached.is_empty(),
            "expected at least one cached fragment from 5000 changes",
        );
        // ~1 run in 256 the head hash itself has a leading zero byte:
        // the head is then a cached fragment head, every change is
        // covered, and an empty loose set is the correct answer
        if heads.iter().all(|h| h.fragment_level() > 0) {
            assert!(loose.is_empty(), "cached head must cover everything");
        } else {
            assert!(!loose.is_empty());
        }

        for f in &loose {
            assert_eq!(f.level, 0, "0..=0 returned a non-zero level fragment");
        }
        for f in &cached {
            assert!(f.level >= 1, "1.. returned a level-0 fragment");
        }

        // empty range yields nothing
        assert_eq!(graph.fragments(0..0).count(), 0);
    }

    #[test]
    fn fragments_with_cached_head() {
        // force the rare branch the two tests above only hit by luck:
        // rebuild small graphs until the head hash has a leading zero
        // byte (expected ~256 tries), then loose must be empty and the
        // cached fragments must cover every change
        for _ in 0..10_000 {
            let mut builder = TestGraphBuilder::new();
            let actor = builder.actor();
            let mut prev = vec![];
            for _ in 0..8 {
                let h = builder.change(&actor, 1, &prev);
                prev = vec![h];
            }
            if prev[0].fragment_level() == 0 {
                continue;
            }
            let graph = builder.build();

            let loose: Vec<_> = graph.fragments(0..=0).collect();
            assert!(loose.is_empty(), "cached head must cover everything");

            let cached: Vec<_> = graph.fragments(1..).collect();
            let covered: BTreeSet<ChangeHash> = cached
                .iter()
                .flat_map(|f| f.members.iter().copied())
                .collect();
            let all: BTreeSet<ChangeHash> = builder.all_hashes().into_iter().collect();
            assert_eq!(covered, all, "cached fragments must cover all changes");
            return;
        }
        panic!("no level>=1 head hash in 10k tries (p ~ 1e-17)");
    }

    #[test]
    fn get_fragment_returns_loose_and_cached() {
        let mut builder = TestGraphBuilder::new();
        let actor = builder.actor();
        let mut prev = vec![];
        for _ in 0..5000 {
            let h = builder.change(&actor, 1, &prev);
            prev = vec![h];
        }
        let graph = builder.build();
        let heads: Vec<_> = graph.heads().collect();

        let loose: Vec<_> = graph.fragments(0..=0).collect();
        let cached: Vec<_> = graph.fragments(1..).collect();
        assert!(!cached.is_empty(), "expected at least one cached fragment");

        // get_fragment on a loose (level 0) commit hash returns an
        // equivalent Fragment. Loose can be legitimately empty (~1 run
        // in 256) when the head hash itself is a fragment head
        if let Some(l) = loose.first() {
            let got = graph.get_fragment(l.head).expect("loose fragment exists");
            assert_eq!(got, *l);
        } else {
            assert!(heads.iter().all(|h| h.fragment_level() > 0));
        }

        // get_fragment on a cached (level >= 1) fragment id returns an equivalent Fragment
        let c = &cached[0];
        let got = graph.get_fragment(c.head).expect("cached fragment exists");
        assert_eq!(got, *c);

        // unknown hash returns None
        assert!(graph.get_fragment(ChangeHash([0xff; 32])).is_none());
    }

    #[test]
    fn bundle_fragments_roundtrips_through_load_incremental() {
        let mut rng = make_rng();
        let mut doc = Automerge::new();

        for _ in 0..1_000 {
            let key = format!("k{}", rng.random::<u32>() % 32);
            let value = (rng.random::<u32>() % 1000) as i64;
            let mut tx = doc.transaction();
            tx.put(ROOT, key, value).unwrap();
            tx.commit();
        }

        let fragments = doc.fragments(..);

        let bundles = doc.bundle_fragments(fragments);

        let joined: Vec<u8> = bundles.into_iter().flatten().collect();

        let mut loaded = AutoCommit::new();
        loaded.load_incremental(&joined).unwrap();

        assert_eq!(doc.get_heads(), loaded.get_heads());

        let a = doc.save();
        let b = loaded.save();
        assert_eq!(a, b);
    }

    /// Regression test: `bundle()` must be insensitive to the order in which
    /// callers provide change hashes. The change-metadata columns inside a
    /// bundle are RLE/delta encoded, so if `from_meta` didn't sort its input
    /// the column data would thrash and the bundle would inflate 10–20× on
    /// common workloads (this is what `bundle_fragments` was hitting because
    /// `Fragment::members` is in topological iteration order, not start_op
    /// order).
    #[test]
    #[allow(deprecated)]
    fn bundle_size_is_independent_of_input_hash_order() {
        use crate::transaction::Transactable;
        use crate::ROOT;

        let mut doc = Automerge::new();
        doc.set_actor(crate::ActorId::from(b"alice" as &[u8]))
            .unwrap();
        let mut tx = doc.transaction();
        tx.put(ROOT, "counter", 0i64).unwrap();
        tx.commit();
        for i in 1..=1_000_i64 {
            let mut tx = doc.transaction();
            tx.put(ROOT, "counter", i).unwrap();
            tx.commit();
        }

        let hashes: Vec<_> = doc.get_changes(&[]).iter().map(|c| c.hash()).collect();

        let sorted_bytes = doc.bundle(hashes.iter().copied()).unwrap().bytes().len();

        let mut reversed = hashes.clone();
        reversed.reverse();
        let reversed_bytes = doc.bundle(reversed).unwrap().bytes().len();

        // Implementation must internally sort; the two bundles' sizes should
        // be identical (or at worst within a handful of bytes from differing
        // varint widths). They must NOT differ by an order of magnitude.
        assert_eq!(
            sorted_bytes, reversed_bytes,
            "bundle size depends on input hash order (sorted={}, reversed={}). \
             from_meta must sort by start_op before encoding columns.",
            sorted_bytes, reversed_bytes
        );

        // Sanity: the bundle should be within a small constant factor of the
        // doc's save_nocompress() size — the underlying columnar encoding is
        // the same, just without DEFLATE.
        let snc = doc.save_nocompress().len();
        assert!(
            sorted_bytes < snc * 2,
            "bundle of all changes ({} B) is suspiciously larger than \
             save_nocompress() ({} B); columns may not be packing.",
            sorted_bytes,
            snc
        );
    }
}

pub(crate) struct ChangeIter<'a, H: HashRetention = Full> {
    index: usize,
    actors: std::slice::Iter<'a, ActorIdx>,
    seq: std::slice::Iter<'a, u32>,
    max_ops: std::slice::Iter<'a, u32>,
    num_ops: hexane::Iter<'a, u64>,
    timestamps: hexane::DeltaIter<'a, i64>,
    messages: hexane::Iter<'a, Option<String>>,
    extra_bytes_meta: hexane::prefix::PrefixIter<'a, ValueMeta>,
    graph: &'a ChangeGraph<H>,
}

impl<'a, H: HashRetention> Iterator for ChangeIter<'a, H> {
    type Item = BuildChangeMetadata<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let i = self.index;
        self.index += 1;
        let actor = (*self.actors.next()?).into();
        let seq = *self.seq.next()? as u64;
        let max_op = *self.max_ops.next()? as u64;
        let num_ops = self.num_ops.next().unwrap_or_default();
        let timestamp = self.timestamps.next().unwrap_or_default();
        let message = self.messages.next().flatten().map(Cow::Borrowed);

        let start_op = max_op - num_ops + 1;

        let meta = self.extra_bytes_meta.next()?;
        let meta_range = meta.prefix() as usize..meta.total() as usize;
        let extra = Cow::Borrowed(&self.graph.extra_bytes_raw[meta_range]);
        let deps = self
            .graph
            .parents(NodeIdx(i as u32))
            .map(|n| n.0 as u64)
            .collect();
        Some(BuildChangeMetadata {
            actor,
            seq,
            start_op,
            max_op,
            timestamp,
            message,
            extra,
            deps,
            builder: 0,
        })
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        let i = self.index + n;
        self.index += n + 1;

        let actor = (*self.actors.nth(n)?).into();
        let seq = *self.seq.nth(n)? as u64;
        let max_op = *self.max_ops.nth(0)? as u64;
        let num_ops = self.num_ops.next().unwrap_or_default();
        let timestamp = self.timestamps.next().unwrap_or_default();
        let message = self.messages.next().flatten().map(Cow::Borrowed);

        let start_op = max_op - num_ops + 1;

        let meta = self.extra_bytes_meta.delta_nth(n)?;
        let meta_start = meta.delta as usize;
        let meta_range = meta_start..(meta_start + meta.pv.value.length());
        let extra = Cow::Borrowed(&self.graph.extra_bytes_raw[meta_range]);

        let deps = self
            .graph
            .parents(NodeIdx(i as u32))
            .map(|n| n.0 as u64)
            .collect();

        Some(BuildChangeMetadata {
            actor,
            seq,
            start_op,
            max_op,
            timestamp,
            message,
            extra,
            deps,
            builder: 0,
        })
    }
}

/// EXPERIMENTAL: A section of the change graph identified by its head hash.
///
/// This is an experimental API, it may change or be removed without warning.
#[doc(hidden)]
#[derive(Debug, PartialEq, Clone)]
pub struct Fragment {
    pub head: ChangeHash,
    /// Hash-hardness level of the head; zero for loose changes.
    pub level: usize,
    /// Maximal strict ancestors at or above this fragment's level (direct parents
    /// for a loose change). Their combined causal past is excluded from `members`.
    /// This frontier need not equal a bundle's literal external dependencies.
    pub boundary: Vec<ChangeHash>,
    /// Non-zero-level members strictly below this fragment's level.
    pub checkpoints: Vec<ChangeHash>,
    pub members: Vec<ChangeHash>,
}

/// EXPERIMENTAL: Failure to parse and validate encoded fragment bytes against a
/// [`Fragment`] descriptor.
#[doc(hidden)]
#[derive(Debug, thiserror::Error)]
pub enum InvalidFragmentBytes {
    #[error("fragment bytes contained no chunks")]
    Empty,
    #[error("fragment bytes contained leftover data after the chunk group")]
    LeftoverData,
    #[error("invalid fragment chunk group: {0}")]
    Load(#[from] crate::storage::load::Error),
    #[error("fragment chunk body must be a change or bundle, not a document snapshot")]
    WrongChunkType,
    #[error("fragment level mismatch: expected {expected}, actual {actual}")]
    LevelMismatch { expected: usize, actual: usize },
    #[error("fragment head {0} is missing from members")]
    HeadMissing(ChangeHash),
    #[error("fragment members do not match encoded changes")]
    MembersMismatch,
    #[error("fragment boundary is inconsistent with encoded dependencies")]
    BoundaryMismatch,
}

fn same_unique_hashes(left: &[ChangeHash], right: &[ChangeHash]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let left_set: HashSet<_> = left.iter().collect();
    let right_set: HashSet<_> = right.iter().collect();
    left_set.len() == left.len() && left_set == right_set
}

impl Fragment {
    /// Descriptor identity ignores list order but not duplicated or missing hashes.
    /// Callers establish canonicality separately; this only compares descriptors.
    pub(crate) fn same_descriptor(&self, other: &Self) -> bool {
        self.head == other.head
            && self.level == other.level
            && same_unique_hashes(&self.members, &other.members)
            && same_unique_hashes(&self.boundary, &other.boundary)
            && same_unique_hashes(&self.checkpoints, &other.checkpoints)
    }

    /// EXPERIMENTAL: Parse encoded fragment bytes (a change or bundle chunk with
    /// an optional trailing signatures chunk), validate them against this
    /// fragment's descriptor metadata, and retain any attached signatures.
    ///
    /// A hard fragment's boundary claim is advisory beyond its consistency
    /// with the encoded dependencies: receivers rebuild canonical fragment
    /// metadata from their own change graph once the members apply.
    #[doc(hidden)]
    pub fn parse_with_signatures(
        &self,
        bytes: &[u8],
    ) -> Result<crate::LoadedGroup, InvalidFragmentBytes> {
        let read = FragmentBytes::read(bytes)?;
        self.check(&read)?;
        Ok(read.into())
    }

    pub(crate) fn check(&self, read: &FragmentBytes) -> Result<(), InvalidFragmentBytes> {
        let expected_level = self.head.fragment_level();
        if expected_level != self.level {
            return Err(InvalidFragmentBytes::LevelMismatch {
                expected: expected_level,
                actual: self.level,
            });
        }
        if !self.members.contains(&self.head) {
            return Err(InvalidFragmentBytes::HeadMissing(self.head));
        }
        let actual_members: Vec<_> = read.changes.iter().map(Change::hash).collect();
        if !same_unique_hashes(&actual_members, &self.members) {
            return Err(InvalidFragmentBytes::MembersMismatch);
        }
        // A loose change names its literal parents. A hard fragment's maximal
        // boundary may omit encoded dependencies that another boundary change
        // dominates, and a legacy first-hit descriptor names all of them, so
        // only require consistency with the encoded dependencies.
        let boundary: HashSet<_> = self.boundary.iter().copied().collect();
        let external: HashSet<_> = read.deps.iter().copied().collect();
        if external.len() != read.deps.len()
            || boundary.len() != self.boundary.len()
            || !boundary.is_subset(&external)
            || boundary.is_empty() != external.is_empty()
            || (self.level == 0 && boundary != external)
        {
            return Err(InvalidFragmentBytes::BoundaryMismatch);
        }
        Ok(())
    }
}

/// What the bytes of one fragment hold.
pub(crate) struct FragmentBytes {
    pub(crate) changes: Vec<Change>,
    deps: Vec<ChangeHash>,
    signatures: Option<crate::storage::signatures::HashEntries>,
}

impl FragmentBytes {
    pub(crate) fn read(bytes: &[u8]) -> Result<Self, InvalidFragmentBytes> {
        use crate::storage::load::{
            ChunkBody, ChunkGroupReader, Error as LoadError, SingleGroupError,
        };
        use crate::storage::parse::Input;
        use crate::storage::signatures::SignaturesChunk;

        let group = ChunkGroupReader::read_single(Input::new(bytes)).map_err(|err| match err {
            SingleGroupError::Empty => InvalidFragmentBytes::Empty,
            SingleGroupError::LeftoverData => InvalidFragmentBytes::LeftoverData,
            SingleGroupError::Load(load) => InvalidFragmentBytes::Load(load),
        })?;
        let signatures = group.signatures.map(SignaturesChunk::into_entries);

        let (changes, deps) = match *group.body {
            ChunkBody::Change(change) | ChunkBody::CompressedChange(change) => {
                let deps = change.deps().to_vec();
                (vec![change], deps)
            }
            ChunkBody::Bundle(bundle) => {
                let changes = bundle
                    .to_changes()
                    .map_err(|e| LoadError::InvalidBundleChange(e.into()))?;
                let deps = bundle.deps().to_vec();
                (changes, deps)
            }
            ChunkBody::BundleNext(bundle) => {
                let changes = bundle
                    .to_changes()
                    .map_err(|e| LoadError::InvalidBundleChange(e.into()))?;
                (changes, bundle.deps().to_vec())
            }
            ChunkBody::Document(_) => return Err(InvalidFragmentBytes::WrongChunkType),
        };
        Ok(Self {
            changes,
            deps,
            signatures,
        })
    }
}

impl From<FragmentBytes> for crate::LoadedGroup {
    fn from(read: FragmentBytes) -> Self {
        Self {
            body: crate::storage::load::LoadedGroupBody::Changes(read.changes),
            signatures: read.signatures,
        }
    }
}

#[rustfmt::skip]
pub(crate) mod ids {
    use crate::storage::{columns::ColumnId, ColumnSpec};

    const ACTOR_COL_ID: ColumnId = ColumnId::new(0);
    const SEQ_COL_ID: ColumnId = ColumnId::new(0);
    const MAX_OP_COL_ID: ColumnId = ColumnId::new(1);
    const TIME_COL_ID: ColumnId = ColumnId::new(2);
    const MESSAGE_COL_ID: ColumnId = ColumnId::new(3);
    const DEPS_COL_ID: ColumnId = ColumnId::new(4);
    const EXTRA_COL_ID: ColumnId = ColumnId::new(5);

    pub(super) const ACTOR_COL_SPEC:      ColumnSpec = ColumnSpec::new_actor(ACTOR_COL_ID);
    pub(super) const SEQ_COL_SPEC:        ColumnSpec = ColumnSpec::new_delta(SEQ_COL_ID);
    pub(super) const MAX_OP_COL_SPEC:     ColumnSpec = ColumnSpec::new_delta(MAX_OP_COL_ID);
    pub(super) const TIME_COL_SPEC:       ColumnSpec = ColumnSpec::new_delta(TIME_COL_ID);
    pub(super) const MESSAGE_COL_SPEC:    ColumnSpec = ColumnSpec::new_string(MESSAGE_COL_ID);
    pub(super) const DEPS_COUNT_COL_SPEC: ColumnSpec = ColumnSpec::new_group(DEPS_COL_ID);
    pub(super) const DEPS_VAL_COL_SPEC:   ColumnSpec = ColumnSpec::new_delta(DEPS_COL_ID);
    pub(super) const EXTRA_META_COL_SPEC: ColumnSpec = ColumnSpec::new_value_metadata(EXTRA_COL_ID);
    pub(super) const EXTRA_VAL_COL_SPEC:  ColumnSpec = ColumnSpec::new_value(EXTRA_COL_ID);
}
