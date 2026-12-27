use crate::change_graph::ChangeGraph;
use crate::op_set2::change::{length_prefixed_bytes, ActorMapper, BuildChangeMetadata};
use crate::op_set2::types::ActorIdx;
use crate::op_set2::OpSet;
use crate::signature::Signature;
use crate::storage::change::Verified;
use crate::storage::signatures::{encode_signature, parse_signature, HashEntries};
use crate::storage::{parse, ChunkType, Header};
use crate::types::{ActorId, ChangeHash};
use crate::{AutomergeError, Change, ChangeId};

use std::borrow::Cow;
use std::collections::HashMap;
use std::num::NonZeroU64;

mod builder;
mod error;
mod storage;
mod wire;

pub(crate) use builder::ops;
pub(crate) use builder::{
    BundleBuilder, BundleChangeCols, BundleChangeIterUnverified, BundleChangeWriter,
    BundleOpWriter, BundleOpsColumns, DeltaRunGrouper, ManifoldOp, ManifoldOps,
};
pub(crate) use error::ParseError;
pub(crate) use storage::{BundleStorage, Compressed};
pub(crate) use wire::{put, saturating_usize, SectionColumns};

/// EXPERIMENTAL: A set of changes in compressed columnar form, plus the
/// fragment metadata needed to apply them to a document that does not know
/// every change's hash.
///
/// The wire layout after the chunk header is:
///
/// ```text
/// actors      uleb count, then length-prefixed actor ids, ascending
/// hashes      uleb count, a delta column of member indexes, then that many
///             32-byte hashes: the signed ones first, each part ascending
/// changes     uleb rows, uleb (byte length << 1 | deflated), then the change
///             metadata columns in a fixed order, with no specs or lengths
/// ops         the same for the op columns
/// external    optional: uleb count; then, if not 0, uleb count and
///             length-prefixed ids of actors missing from the table, a uleb
///             column of actor indexes, a delta column of seqs, and the hashes
/// signatures  optional, to the end: scheme tag byte, uleb length, bytes;
///             signature i covers the i-th hash
/// ```
///
/// Each column holds one item per row, or for a group's values and raw
/// values, as many as the group counts or value lengths sum to. Trailing
/// columns that hold only their default value are left out.
///
/// Member indexes refer to the carried changes in topological order. The
/// hashes are those of the members nothing else depends on, the other
/// fragment-level members, and the level-0 member hashes the receiver keeps.
/// The external changes start with the members' deps, which the deps column
/// numbers from the member count up, and continue with the outside changes
/// the receiver's fragments pin.
///
/// The format may still change — do not use it in systems where you expect
/// data to stick around.
#[derive(Debug, Clone)]
pub struct Bundle {
    /// `(hash, member index)`
    pub(crate) heads: Vec<(ChangeHash, usize)>,
    /// `(member index, hash)`
    pub(crate) checkpoints: Vec<(usize, ChangeHash)>,
    /// `(member index, hash)`, level-0 only and disjoint from `heads`.
    pub(crate) retained: Vec<(usize, ChangeHash)>,
    pub(crate) boundary: Vec<(ChangeHash, ChangeId)>,
    /// Aligned with [`Self::deps`].
    pub(crate) dep_ids: Vec<ChangeId>,
    /// Validated at parse time; aligned with the members.
    pub(crate) member_actors: Vec<ActorIdx>,
    pub(crate) member_seqs: Vec<NonZeroU64>,
    /// `(member index, signature)`, ascending; each member's hash is named.
    pub(crate) signatures: Vec<(usize, Signature)>,
    pub(crate) storage: BundleStorage<'static, Verified>,
}

/// A change with at most this many ops is smaller than its hash.
pub(crate) const TINY_CHANGE_OPS: u64 = 8;
/// A load rehashes a bundle within both limits in about a millisecond.
pub(crate) const REHASHABLE_CHANGES: usize = 500;
pub(crate) const REHASHABLE_OPS: u64 = 5_000;

pub(crate) fn rehashable(num_changes: usize, num_ops: u64) -> bool {
    num_changes <= REHASHABLE_CHANGES && num_ops <= REHASHABLE_OPS
}

impl Bundle {
    /// Whether a load may rehash the members whose hashes this bundle
    /// leaves out: it depends on nothing outside itself and is small.
    pub(crate) fn is_rehashable(&self) -> bool {
        // decoding the members' metadata is O(members), so count them first
        self.deps().is_empty()
            && self.boundary.is_empty()
            && self.member_seqs.len() <= REHASHABLE_CHANGES
            && self.changes().is_ok_and(|changes| {
                rehashable(
                    changes.len(),
                    changes
                        .iter()
                        .map(|c| (c.max_op + 1).saturating_sub(c.start_op))
                        .sum(),
                )
            })
    }

    pub(crate) fn change_cols(&self) -> BundleChangeCols<'_> {
        self.storage
            .change_cols()
            .expect("a parsed bundle's change columns are well formed")
    }

    /// The members no other member of the bundle depends on.
    pub fn heads(&self) -> impl ExactSizeIterator<Item = ChangeHash> + '_ {
        self.heads.iter().map(|(h, _)| *h)
    }

    /// The changes carried by the bundle, in topological order.
    pub fn to_changes(&self) -> Result<Vec<Change>, AutomergeError> {
        self.storage
            .to_changes()
            .map_err(|e| AutomergeError::DecodeBundle(Box::new(e)))
    }

    /// What [`Self::to_changes`] would return, or with `M = ChangeHash` just
    /// the changes' hashes, in topological order, after checking that
    /// everything the bundle says about them is true. Two things cannot
    /// be checked without the sender's document: that it retains every hash
    /// a receiver will need, and its op hints.
    ///
    /// Hashes every carried change; `M = Change` also rebuilds each one.
    pub fn audit<M: AuditedMember>(&self) -> Result<Vec<M>, MalformedBundle> {
        use std::collections::HashSet;

        let members = M::decode(self)?;
        let hash = |i: usize| members[i].hash();
        let num_members = members.len();
        let decode = |e| MalformedBundle::Decode(Box::new(e));

        // decoding checked that the actors are unique, so an index names one
        let mut member_ids = HashSet::with_capacity(num_members);
        let mut depended_on = vec![false; num_members];
        let mut used_deps = vec![false; self.deps().len()];
        let mut num_meta = 0;
        for (i, m) in self.storage.iter_change_meta().map_err(decode)?.enumerate() {
            let m = m.map_err(decode)?;
            num_meta += 1;
            if m.actor >= self.actors().len() {
                return Err(MalformedBundle::Invalid("member actor out of range"));
            }
            if !member_ids.insert((m.actor, m.seq)) {
                let actor = self.actors()[m.actor].clone();
                return Err(MalformedBundle::DuplicateMember(ChangeId::from_doc_seq(
                    m.seq, actor, 0,
                )));
            }
            for d in &m.deps {
                let d = *d as usize;
                match d.checked_sub(num_members) {
                    None if d < i => depended_on[d] = true,
                    None => return Err(MalformedBundle::NotTopological(i)),
                    Some(e) => {
                        *used_deps
                            .get_mut(e)
                            .ok_or(MalformedBundle::Invalid("member dep out of range"))? = true
                    }
                }
            }
        }
        if num_meta != num_members {
            return Err(MalformedBundle::Invalid("member count mismatch"));
        }
        let is_member = |id: &ChangeId| {
            self.actors()
                .binary_search(id.actor())
                .is_ok_and(|actor| member_ids.contains(&(actor, id.seq())))
        };

        let names = |index: usize, h: ChangeHash| index < num_members && hash(index) == h;
        for &(hash, index) in &self.heads {
            if !names(index, hash) {
                return Err(MalformedBundle::WrongHeadHash { hash, index });
            }
        }
        for &(index, hash) in &self.checkpoints {
            if !names(index, hash) {
                return Err(MalformedBundle::WrongCheckpointHash { hash, index });
            }
        }
        for &(index, hash) in &self.retained {
            if !names(index, hash) {
                return Err(MalformedBundle::WrongRetainedHash { hash, index });
            }
        }

        let mut declared_heads: Vec<usize> = self.heads.iter().map(|(_, i)| *i).collect();
        declared_heads.sort_unstable();
        let actual_heads: Vec<usize> = (0..num_members).filter(|i| !depended_on[*i]).collect();
        if declared_heads != actual_heads {
            return Err(MalformedBundle::WrongHeads);
        }

        let carried = |hashes: &HashSet<ChangeHash>| {
            if hashes.is_empty() {
                return None;
            }
            (0..num_members).map(hash).find(|h| hashes.contains(h))
        };
        let declared_deps: HashSet<ChangeHash> = self.deps().iter().copied().collect();
        if declared_deps.len() != self.deps().len()
            || used_deps.contains(&false)
            || carried(&declared_deps).is_some()
        {
            return Err(MalformedBundle::WrongDeps);
        }

        let mut declared_checkpoints: Vec<usize> =
            self.checkpoints.iter().map(|(i, _)| *i).collect();
        declared_checkpoints.sort_unstable();
        let actual_checkpoints: Vec<usize> = (0..num_members)
            .filter(|i| hash(*i).fragment_level() > 0 && depended_on[*i])
            .collect();
        if declared_checkpoints != actual_checkpoints {
            return Err(MalformedBundle::WrongCheckpoints);
        }

        if let Some(id) = self.dep_ids.iter().find(|id| is_member(id)) {
            return Err(MalformedBundle::ExternalIdIsMember(id.clone()));
        }
        let boundary: HashSet<ChangeHash> = self.boundary.iter().map(|(h, _)| *h).collect();
        if let Some(hash) = carried(&boundary) {
            return Err(MalformedBundle::BoundaryIsMember(hash));
        }
        for (hash, id) in &self.boundary {
            if is_member(id) {
                return Err(MalformedBundle::ExternalIdIsMember(id.clone()));
            }
            if let Some(k) = self.deps().iter().position(|d| d == hash) {
                if self.dep_ids[k] != *id {
                    return Err(MalformedBundle::BoundaryDisagreesWithDep(*hash));
                }
            }
        }

        Ok(members)
    }

    /// Metadata for each carried change, in topological order, without
    /// decoding its ops. The metadata is decoded on the first call, which
    /// fails if it is malformed.
    pub fn iter_changes(
        &self,
    ) -> Result<std::slice::Iter<'_, BundleChange<'static>>, AutomergeError> {
        Ok(self.changes()?.iter())
    }

    pub(crate) fn take_bundle_ops(&mut self) -> Result<OpSet, AutomergeError> {
        self.storage
            .take_bundle_ops()
            .map_err(|e| AutomergeError::DecodeBundle(Box::new(e)))
    }

    pub(crate) fn changes(&self) -> Result<&[BundleChange<'static>], AutomergeError> {
        self.storage
            .changes()
            .map_err(|e| AutomergeError::DecodeBundle(Box::new(e)))
    }

    /// The hashes this bundle depends on but does not carry.
    pub fn deps(&self) -> &[ChangeHash] {
        self.storage.deps()
    }

    pub(crate) fn actors(&self) -> &[ActorId] {
        &self.storage.actors
    }

    pub(crate) fn is_signed(&self) -> bool {
        !self.signatures.is_empty()
    }

    /// The signatures the bundle carries, keyed by the hash each covers.
    pub(crate) fn signature_entries(&self) -> HashEntries {
        let named: HashMap<usize, ChangeHash> = self.named_hashes().into_iter().collect();
        HashEntries::canonicalize(self.signatures.iter().map(|(i, s)| (named[i], s.clone())))
            .expect("one signature per member is within wire limits")
    }

    /// Carries a signature over each `(change, hash)`, naming a hash the
    /// bundle does not. Fails, leaving the bundle in an unspecified state,
    /// if a change is not a member, its hash disagrees with the one named,
    /// a fragment-level hash is not named, or a member is signed twice.
    pub(crate) fn sign(
        &mut self,
        signatures: impl IntoIterator<Item = (ChangeId, ChangeHash, Signature)>,
    ) -> Result<(), InvalidBundle> {
        let bad = |s: &str| InvalidBundle(s.to_string());
        let member: HashMap<(usize, u64), usize> = self
            .member_actors
            .iter()
            .zip(&self.member_seqs)
            .enumerate()
            .map(|(i, (a, s))| ((usize::from(*a), s.get()), i))
            .collect();
        let mut named: HashMap<usize, ChangeHash> = self.named_hashes().into_iter().collect();
        for (id, hash, signature) in signatures {
            let i = self
                .actors()
                .binary_search(id.actor())
                .ok()
                .and_then(|a| member.get(&(a, id.seq())).copied())
                .ok_or_else(|| bad("a signed change is not a member"))?;
            match named.get(&i) {
                Some(h) if *h != hash => return Err(bad("a signed hash disagrees with its name")),
                Some(_) => {}
                None if hash.fragment_level() == 0 => {
                    self.retained.push((i, hash));
                    named.insert(i, hash);
                }
                None => return Err(bad("a signed fragment-level hash is not named")),
            }
            self.signatures.push((i, signature));
        }
        self.retained.sort_unstable();
        self.signatures.sort_unstable_by_key(|(i, _)| *i);
        if self.signatures.windows(2).any(|w| w[0].0 == w[1].0) {
            return Err(bad("a member is signed twice"));
        }
        Ok(())
    }

    #[cfg(feature = "slow_path_assertions")]
    pub(crate) fn storage_for_hashes<I, H: crate::hash_retention::HashRetention>(
        op_set: &OpSet,
        change_graph: &ChangeGraph<H>,
        hashes: I,
    ) -> Result<BundleStorage<'static, Verified>, AutomergeError>
    where
        I: IntoIterator<Item = ChangeHash>,
    {
        let mut nodes = hashes
            .into_iter()
            .map(|h| change_graph.node_by_hash(&h))
            .collect::<Option<Vec<_>>>()
            .ok_or(crate::change_graph::MissingDep)?;
        nodes.sort_unstable();
        let members = crate::change_graph::Members::new(&nodes);
        Self::storage_for_nodes(op_set, change_graph, &members)
    }

    pub(crate) fn storage_for_nodes<H: crate::hash_retention::HashRetention>(
        op_set: &OpSet,
        change_graph: &ChangeGraph<H>,
        members: &crate::change_graph::Members<'_>,
    ) -> Result<BundleStorage<'static, Verified>, AutomergeError> {
        Ok(
            Self::storage_for_node_sets(op_set, change_graph, std::slice::from_ref(members))?
                .pop()
                .expect("one set in, one out"),
        )
    }

    /// Copies every op row verbatim, so the op set must hold no
    /// uncommitted ops.
    pub(crate) fn storage_for_document<H: crate::hash_retention::HashRetention>(
        op_set: &OpSet,
        change_graph: &ChangeGraph<H>,
        members: &crate::change_graph::Members<'_>,
    ) -> Result<BundleStorage<'static, Verified>, AutomergeError> {
        let mut mapper = ActorMapper::new(&op_set.actors);
        let mut change_writer = BundleChangeWriter::new(members.nodes().len());
        change_graph.write_bundle_changes(members, &mut change_writer, &mut mapper)?;
        if mapper.sees_every_actor() {
            return Ok(BundleBuilder::encode(mapper, change_writer, |_, data| {
                op_set.write_bundle_op_columns(data)
            }));
        }
        let mut op_writer = BundleOpWriter::default();
        op_set.write_all_bundle_ops(&mut op_writer, &mut mapper);
        Ok(BundleBuilder::encode(
            mapper,
            change_writer,
            |mapper, data| op_writer.finish(mapper, data, &std::collections::HashMap::new()),
        ))
    }

    /// [`Self::storage_for_nodes`] for several bundles at once.
    pub(crate) fn storage_for_node_sets<H: crate::hash_retention::HashRetention>(
        op_set: &OpSet,
        change_graph: &ChangeGraph<H>,
        node_sets: &[crate::change_graph::Members<'_>],
    ) -> Result<Vec<BundleStorage<'static, Verified>>, AutomergeError> {
        let mut jobs = Vec::with_capacity(node_sets.len());
        let current = change_graph.current_clock();
        for members in node_sets {
            let clock = change_graph.clock_for_nodes(members.nodes().to_vec());
            let mapper = ActorMapper::new(&op_set.actors);
            let mut collector = BundleBuilder::from_graph(op_set, change_graph, members, mapper)?;
            collector
                .walk(op_set)
                .expect("the document's own columns decode");
            let covers_all = clock
                .counters()
                .zip(current.counters())
                .all(|(c, d)| c >= d);
            jobs.push(HintJob {
                targets_by_obj: collector.hint_targets_by_obj(),
                ranks: std::collections::HashMap::new(),
                member_rows: collector.take_member_rows(),
                near: collector.take_target_rows(),
                covers_all,
                clock,
                collector,
            });
        }
        Self::rank_hints(op_set, &mut jobs);
        Ok(jobs
            .into_iter()
            .map(|j| j.collector.finish_with_ranks(&j.ranks))
            .collect())
    }

    /// A target's rank is the number of rows before it in its object that
    /// its job's clock covers, less the job's members. For a job whose
    /// clock covers the whole document that is the target's position;
    /// otherwise the object's id runs, read once for every job, are
    /// counted. O(targets · log rows + members + jobs · id runs before the
    /// targets).
    fn rank_hints(op_set: &OpSet, jobs: &mut [HintJob<'_>]) {
        #[cfg(feature = "slow_path_assertions")]
        let expected: Vec<_> = {
            let targets: Vec<_> = jobs.iter().map(|j| j.targets_by_obj.clone()).collect();
            Self::resolve_hint_ranks(op_set, jobs);
            jobs.iter_mut()
                .zip(targets)
                .map(|(j, t)| {
                    j.targets_by_obj = t;
                    std::mem::take(&mut j.ranks)
                })
                .collect()
        };
        let mut starts: std::collections::BTreeMap<crate::types::ObjId, usize> = jobs
            .iter()
            .flat_map(|j| j.targets_by_obj.keys().map(|obj| (*obj, 0)))
            .collect();
        let mut obj_id_iter = op_set.obj_id_iter();
        for (obj, start) in starts.iter_mut() {
            *start = obj_id_iter.seek_to_value(*obj).start;
        }
        // each object's targets, by job, with their rows ascending
        type Targets = Vec<(usize, crate::types::OpId)>;
        let mut by_obj: std::collections::BTreeMap<crate::types::ObjId, Vec<(usize, Targets)>> =
            std::collections::BTreeMap::new();
        for (j, job) in jobs.iter_mut().enumerate() {
            let rows = Self::target_rows(op_set, &job.targets_by_obj, &starts, &job.near);
            for (obj, targets) in job.targets_by_obj.drain() {
                let mut targets: Targets = targets.into_iter().map(|t| (rows[&t], t)).collect();
                targets.sort_unstable();
                by_obj.entry(obj).or_default().push((j, targets));
            }
        }
        for (obj, entries) in by_obj {
            let start = starts[&obj];
            let end = entries
                .iter()
                .filter(|(j, _)| !jobs[*j].covers_all)
                .filter_map(|(_, targets)| targets.last().map(|(row, _)| *row))
                .max();
            let runs = match end {
                Some(end) => op_set
                    .id_runs(start..end)
                    .expect("the document's own columns decode"),
                None => Vec::new(),
            };
            for (j, targets) in entries {
                let job = &mut jobs[j];
                let members_from = job.member_rows.partition_point(|r| *r < start);
                let mut next = 0;
                let mut covered = 0;
                for (row, target) in targets {
                    let before = if job.covers_all {
                        row - start
                    } else {
                        while next < runs.len() && runs[next].row + runs[next].count <= row {
                            covered += runs[next].covered(runs[next].count, &job.clock);
                            next += 1;
                        }
                        covered
                            + runs
                                .get(next)
                                .map_or(0, |r| r.covered(row - r.row, &job.clock))
                    };
                    let members_before =
                        job.member_rows.partition_point(|r| *r < row) - members_from;
                    job.ranks.insert(target, (before - members_before) as u64);
                }
            }
        }
        #[cfg(feature = "slow_path_assertions")]
        for (job, expected) in jobs.iter().zip(expected) {
            assert_eq!(
                job.ranks, expected,
                "hint ranks by position diverge from the scan"
            );
        }
    }

    /// The row of each hint target. `near` names, for some, a row the
    /// target precedes; an anchor almost always sits just before the op
    /// that targets it, so the rows just before those are read first, in
    /// one forward pass, and only the rest are searched for.
    fn target_rows(
        op_set: &OpSet,
        targets_by_obj: &std::collections::HashMap<
            crate::types::ObjId,
            rustc_hash::FxHashSet<crate::types::OpId>,
        >,
        starts: &std::collections::BTreeMap<crate::types::ObjId, usize>,
        near: &[(crate::types::OpId, usize)],
    ) -> rustc_hash::FxHashMap<crate::types::OpId, usize> {
        let near: rustc_hash::FxHashMap<_, _> = near.iter().copied().collect();
        let mut rows = rustc_hash::FxHashMap::default();
        let mut wanted: rustc_hash::FxHashMap<_, _> = targets_by_obj
            .iter()
            .flat_map(|(obj, targets)| targets.iter().map(|t| (*t, starts[obj])))
            .collect();
        // a short look back finds nearly all; a longer one most of the rest
        for (skip, back) in [(0, 32), (32, 1024)] {
            let mut windows: Vec<_> = wanted
                .iter()
                .filter_map(|(t, &start)| {
                    let after = near.get(t)?.saturating_sub(skip);
                    (after > start).then(|| after.saturating_sub(back - skip).max(start)..after)
                })
                .collect();
            windows.sort_unstable_by_key(|w| w.start);
            let mut ids = op_set.id_iter();
            let mut next = 0;
            for w in windows {
                let from = w.start.max(next);
                if from >= w.end {
                    continue;
                }
                if from > ids.pos() {
                    ids.nth(from - ids.pos() - 1);
                }
                for row in from..w.end {
                    let id = ids.next().expect("a row of the document");
                    if wanted.remove(&id).is_some() {
                        rows.insert(id, row);
                    }
                }
                next = w.end;
            }
        }
        for t in wanted.into_keys() {
            let row = op_set
                .get_op_id_pos(t)
                .expect("a hint target is an op of the document");
            rows.insert(t, row);
        }
        rows
    }

    #[cfg(feature = "slow_path_assertions")]
    fn resolve_hint_ranks(op_set: &OpSet, jobs: &mut [HintJob<'_>]) {
        // `ObjId` order is document order, so one forward-only cursor
        // covers every object
        let mut objs: std::collections::BTreeMap<crate::types::ObjId, Vec<usize>> =
            std::collections::BTreeMap::new();
        for (i, job) in jobs.iter().enumerate() {
            for obj in job.targets_by_obj.keys() {
                objs.entry(*obj).or_default().push(i);
            }
        }

        let mut obj_id_iter = op_set.obj_id_iter();

        for (obj, interested) in objs {
            let scope = obj_id_iter.seek_to_value(obj);
            let targets: Vec<rustc_hash::FxHashSet<crate::types::OpId>> = interested
                .iter()
                .map(|&i| jobs[i].targets_by_obj.remove(&obj).unwrap_or_default())
                .collect();
            let mut rank: Vec<u64> = vec![0; interested.len()];
            let mut remaining: Vec<usize> = targets.iter().map(|t| t.len()).collect();
            let mut active: Vec<usize> = (0..interested.len())
                .filter(|&k| remaining[k] > 0)
                .collect();

            for id in op_set.id_iter_range(&scope) {
                let mut k = 0;
                while k < active.len() {
                    let slot = active[k];
                    let job = &mut jobs[interested[slot]];
                    let wanted = targets[slot].contains(&id);
                    let covered = job.clock.covers(&id);
                    if !covered && !wanted {
                        k += 1;
                        continue;
                    }
                    // a receiver applying the bundle does not have its
                    // members yet, so they do not count towards the rank
                    if job.collector.is_member(id) {
                        k += 1;
                        continue;
                    }
                    if wanted {
                        job.ranks.insert(id, rank[slot]);
                        remaining[slot] -= 1;
                    }
                    if covered {
                        rank[slot] += 1;
                    }
                    if remaining[slot] == 0 {
                        active.swap_remove(k);
                        continue;
                    }
                    k += 1;
                }
                if active.is_empty() {
                    break;
                }
            }
            debug_assert!(active.is_empty(), "hint target missing from its object",);
        }
    }

    /// The encoded chunk, with large columns DEFLATE-compressed.
    pub fn bytes(&self) -> Vec<u8> {
        self.bytes_with(true)
    }

    /// [`Self::bytes`] with no column compressed.
    pub fn bytes_uncompressed(&self) -> Vec<u8> {
        self.bytes_with(false)
    }

    fn bytes_with(&self, deflate: bool) -> Vec<u8> {
        let actors = self.actors();
        let mut data = Vec::new();
        leb128::write::unsigned(&mut data, actors.len() as u64).unwrap();
        for a in actors {
            length_prefixed_bytes(a.to_bytes(), &mut data);
        }

        let named = self.named_hashes();
        leb128::write::unsigned(&mut data, named.len() as u64).unwrap();
        wire::put_deltas(named.iter().map(|(i, _)| *i as i64), &mut data);
        for (_, h) in &named {
            data.extend_from_slice(h.as_bytes());
        }

        self.storage.write_sections(deflate, &mut data);

        let external: Vec<(&ChangeHash, &ChangeId)> = self
            .deps()
            .iter()
            .zip(&self.dep_ids)
            .chain(self.boundary.iter().map(|(h, id)| (h, id)))
            .collect();
        if !external.is_empty() || !self.signatures.is_empty() {
            leb128::write::unsigned(&mut data, external.len() as u64).unwrap();
        }
        if !external.is_empty() {
            let mut missing: Vec<&ActorId> = external
                .iter()
                .map(|(_, id)| id.actor())
                .filter(|a| actors.binary_search(a).is_err())
                .collect();
            missing.sort_unstable();
            missing.dedup();
            leb128::write::unsigned(&mut data, missing.len() as u64).unwrap();
            for a in &missing {
                length_prefixed_bytes(a.to_bytes(), &mut data);
            }
            let actor_index = |a: &ActorId| match actors.binary_search(a) {
                Ok(i) => i as u64,
                Err(_) => (actors.len() + missing.binary_search(&a).unwrap()) as u64,
            };
            wire::put_uints(
                external.iter().map(|(_, id)| actor_index(id.actor())),
                &mut data,
            );
            wire::put_deltas(external.iter().map(|(_, id)| id.seq() as i64), &mut data);
            for (h, _) in &external {
                data.extend_from_slice(h.as_bytes());
            }
        }
        for (_, s) in &self.signatures {
            encode_signature(s, &mut data);
        }

        let header = Header::new(ChunkType::Bundle, &data);
        let mut out = Vec::with_capacity(header.len() + data.len());
        header.write(&mut out);
        out.extend(data);
        out
    }

    /// `(member index, hash)` in wire order: signed members first.
    fn named_hashes(&self) -> Vec<(usize, ChangeHash)> {
        let mut named: Vec<(usize, ChangeHash)> = self
            .heads
            .iter()
            .map(|(h, i)| (*i, *h))
            .chain(self.checkpoints.iter().copied())
            .chain(self.retained.iter().copied())
            .collect();
        let signed = |i: usize| {
            self.signatures
                .binary_search_by_key(&i, |(j, _)| *j)
                .is_ok()
        };
        named.sort_unstable_by_key(|(i, _)| (!signed(*i), *i));
        named
    }
}

struct HintJob<'a> {
    collector: BundleBuilder<'a>,
    clock: crate::clock::Clock,
    /// the clock covers every op of the document
    covers_all: bool,
    member_rows: Vec<usize>,
    near: Vec<(crate::types::OpId, usize)>,
    targets_by_obj:
        std::collections::HashMap<crate::types::ObjId, rustc_hash::FxHashSet<crate::types::OpId>>,
    ranks: std::collections::HashMap<crate::types::OpId, u64>,
}

const HASH: usize = 32;

#[derive(Debug, thiserror::Error)]
#[error("invalid bundle: {0}")]
pub struct InvalidBundle(pub(crate) String);

/// Which part of a bundle chunk's body did not parse.
#[derive(Debug)]
pub(crate) enum BodyError {
    Content(InvalidBundle),
    Signatures(InvalidBundle),
}

impl BodyError {
    fn into_inner(self) -> InvalidBundle {
        match self {
            Self::Content(e) | Self::Signatures(e) => e,
        }
    }
}

impl From<InvalidBundle> for BodyError {
    fn from(e: InvalidBundle) -> Self {
        Self::Content(e)
    }
}

/// Why a bundle was rejected as malformed.
#[derive(Debug, thiserror::Error)]
pub enum MalformedBundle {
    #[error("malformed bundle: {0}")]
    Invalid(&'static str),
    #[error("malformed bundle: unable to rebuild the carried changes: {0}")]
    Decode(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("malformed bundle: change {0} is carried twice")]
    DuplicateMember(ChangeId),
    #[error("malformed bundle: member {0} depends on a member after it")]
    NotTopological(usize),
    #[error("malformed bundle: head {hash} does not name member {index}")]
    WrongHeadHash { hash: ChangeHash, index: usize },
    #[error("malformed bundle: checkpoint {hash} does not name member {index}")]
    WrongCheckpointHash { hash: ChangeHash, index: usize },
    #[error("malformed bundle: retained hash {hash} does not name member {index}")]
    WrongRetainedHash { hash: ChangeHash, index: usize },
    #[error("malformed bundle: the heads are not the members nothing else depends on")]
    WrongHeads,
    #[error("malformed bundle: the deps are not what the members depend on but do not carry")]
    WrongDeps,
    #[error("malformed bundle: the checkpoints are not the non-head fragment-level members")]
    WrongCheckpoints,
    #[error("malformed bundle: boundary {0} is a carried change")]
    BoundaryIsMember(ChangeHash),
    #[error("malformed bundle: dep or boundary id {0} is a carried change")]
    ExternalIdIsMember(ChangeId),
    #[error("malformed bundle: boundary {0} and the dep with its hash have different change ids")]
    BoundaryDisagreesWithDep(ChangeHash),
}

/// What [`Bundle::audit`] returns for each carried change: the whole
/// [`Change`], or only its [`ChangeHash`].
pub trait AuditedMember: Sized + sealed::Sealed {
    #[doc(hidden)]
    fn decode(bundle: &Bundle) -> Result<Vec<Self>, MalformedBundle>;
    #[doc(hidden)]
    fn hash(&self) -> ChangeHash;
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for crate::Change {}
    impl Sealed for crate::ChangeHash {}
}

impl AuditedMember for Change {
    fn decode(bundle: &Bundle) -> Result<Vec<Self>, MalformedBundle> {
        bundle
            .storage
            .to_changes()
            .map_err(|e| MalformedBundle::Decode(Box::new(e)))
    }

    fn hash(&self) -> ChangeHash {
        Change::hash(self)
    }
}

impl AuditedMember for ChangeHash {
    fn decode(bundle: &Bundle) -> Result<Vec<Self>, MalformedBundle> {
        bundle
            .storage
            .hash_members()
            .map_err(|e| MalformedBundle::Decode(Box::new(e)))
    }

    fn hash(&self) -> ChangeHash {
        *self
    }
}

/// Metadata for one change carried by a bundle.
#[derive(Clone, Debug)]
pub struct BundleChange<'a> {
    pub actor: usize,
    pub author: Option<usize>,
    pub seq: u64,
    pub start_op: u64,
    pub max_op: u64,
    pub timestamp: i64,
    pub message: Option<Cow<'a, str>>,
    pub deps: Vec<u64>,
    pub extra: Cow<'a, [u8]>,
}

impl BundleChange<'_> {
    pub(crate) fn into_owned(self) -> BundleChange<'static> {
        BundleChange {
            actor: self.actor,
            author: self.author,
            seq: self.seq,
            start_op: self.start_op,
            max_op: self.max_op,
            timestamp: self.timestamp,
            message: self.message.map(|m| Cow::Owned(m.into_owned())),
            deps: self.deps,
            extra: Cow::Owned(self.extra.into_owned()),
        }
    }
}

impl<'a> From<BundleChange<'a>> for BuildChangeMetadata<'a> {
    fn from(bundle: BundleChange<'a>) -> Self {
        BuildChangeMetadata {
            actor: bundle.actor,
            seq: bundle.seq,
            start_op: bundle.start_op,
            max_op: bundle.max_op,
            timestamp: bundle.timestamp,
            message: bundle.message,
            deps: bundle.deps,
            extra: bundle.extra,
            builder: 0,
        }
    }
}

impl TryFrom<&[u8]> for Bundle {
    type Error = InvalidBundle;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        let input = parse::Input::new(bytes);
        let (i, header) = Header::parse::<crate::storage::chunk::error::Header>(input)
            .map_err(|e| InvalidBundle(format!("invalid header: {}", e)))?;
        if header.chunk_type() != ChunkType::Bundle {
            return Err(InvalidBundle("not a bundle chunk".to_string()));
        }
        if !header.checksum_valid() {
            return Err(InvalidBundle("bad checksum".to_string()));
        }
        Self::parse_body(&i.unconsumed_bytes()[..header.data_bytes().len()])
            .map_err(BodyError::into_inner)
    }
}

impl Bundle {
    /// The hashes an unsigned bundle chunk names, read without parsing its
    /// columns; `None` for a signed one. They include its heads, so a
    /// document that has them all has every member. Nothing else about the
    /// chunk is checked.
    pub(crate) fn parse_named_hashes(data: &[u8]) -> Option<Vec<ChangeHash>> {
        let mut c = Cursor(data);
        let actors = c.actors().ok()?;
        let named = c.named().ok()?;
        Some(named.into_iter().map(|(_, h)| h).collect()).filter(|_| {
            let rest = c.skip_section().and_then(|_| c.skip_section());
            rest.is_ok() && (c.0.is_empty() || c.external(&actors).is_ok_and(|_| c.0.is_empty()))
        })
    }

    pub(crate) fn parse_after_header(i: parse::Input<'_>) -> Result<Self, BodyError> {
        Self::parse_body(i.unconsumed_bytes())
    }

    fn parse_body(data: &[u8]) -> Result<Self, BodyError> {
        let bad = |s: &str| BodyError::Content(InvalidBundle(s.to_string()));
        let mut c = Cursor(data);
        let actors = c.actors()?;
        if actors.windows(2).any(|w| w[0] >= w[1]) {
            return Err(bad("actors are not ascending"));
        }
        let named = c.named()?;

        let sections = c.0;
        let (change_rows, change_wire, change_deflated) = c.section()?;
        let (op_rows, op_wire, op_deflated) = c.section()?;
        let stored = (change_deflated || op_deflated)
            .then(|| sections[..sections.len() - c.0.len()].to_vec());
        let storage = BundleStorage::from_sections(
            actors.clone(),
            (change_rows, &change_wire),
            (op_rows, &op_wire),
            stored,
        )
        .map_err(|e| InvalidBundle(format!("invalid carried changes: {}", e)))?;

        let external = if c.0.is_empty() {
            Vec::new()
        } else {
            let external = c.external(&actors)?;
            if external.is_empty() && c.0.is_empty() {
                return Err(bad("an empty external section ends the bundle"));
            }
            external
        };
        let bad_signatures = |s: String| BodyError::Signatures(InvalidBundle(s));
        let mut signatures = Vec::new();
        while !c.0.is_empty() {
            let (i, s) = parse_signature(parse::Input::new(c.0))
                .map_err(|e| bad_signatures(format!("invalid signature: {}", e)))?;
            c.0 = i.unconsumed_bytes();
            signatures.push(s);
        }
        if signatures.len() > named.len() {
            return Err(bad_signatures("more signatures than named hashes".into()));
        }

        let mut storage = storage
            .verify()
            .map_err(|e| InvalidBundle(format!("unable to verify ops: {}", e)))?
            .into_owned();
        let members = storage
            .member_ids()
            .map_err(|e| InvalidBundle(e.to_string()))?;
        if members.num_deps > external.len() {
            return Err(bad("dep index out of range"));
        }
        let mut boundary = external;
        let deps: Vec<(ChangeHash, ChangeId)> = boundary.drain(..members.num_deps).collect();
        storage.deps = deps.iter().map(|(h, _)| *h).collect();
        let dep_ids = deps.into_iter().map(|(_, id)| id).collect();
        let num_members = members.seqs.len();
        let mut is_head = vec![false; num_members];
        for h in &members.heads {
            is_head[*h] = true;
        }
        let (signed, unsigned) = named.split_at(signatures.len());
        let ascending = |part: &[(usize, ChangeHash)]| part.windows(2).all(|w| w[0].0 < w[1].0);
        if !ascending(signed) || !ascending(unsigned) {
            return Err(bad("named hashes are not ascending"));
        }
        let mut seen = vec![false; num_members];
        let mut heads = Vec::with_capacity(members.heads.len());
        let mut checkpoints = Vec::new();
        let mut retained = Vec::new();
        for (i, h) in &named {
            match seen.get_mut(*i) {
                None => return Err(bad("named hash index out of range")),
                Some(true) => return Err(bad("a member is named twice")),
                Some(s) => *s = true,
            }
            if is_head[*i] {
                heads.push((*h, *i));
            } else if h.fragment_level() > 0 {
                checkpoints.push((*i, *h));
            } else {
                retained.push((*i, *h));
            }
        }
        if heads.len() != members.heads.len() {
            return Err(bad("the heads are not all named"));
        }
        heads.sort_unstable_by_key(|(_, i)| *i);
        checkpoints.sort_unstable_by_key(|(_, h)| *h);
        retained.sort_unstable();
        let signatures = signed.iter().map(|(i, _)| *i).zip(signatures).collect();

        Ok(Bundle {
            heads,
            checkpoints,
            retained,
            boundary,
            dep_ids,
            member_actors: members.actors,
            member_seqs: members.seqs,
            signatures,
            storage,
        })
    }
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn fail(e: impl std::fmt::Display) -> InvalidBundle {
        InvalidBundle(format!("truncated or malformed: {}", e))
    }

    fn uleb(&mut self) -> Result<u64, InvalidBundle> {
        let (i, v) = parse::leb128_u64::<parse::leb128::Error>(parse::Input::new(self.0))
            .map_err(Self::fail)?;
        self.0 = i.unconsumed_bytes();
        Ok(v)
    }

    fn take(&mut self, n: u64) -> Result<&'a [u8], InvalidBundle> {
        let n = usize::try_from(n).ok().filter(|n| *n <= self.0.len());
        let (head, rest) = self.0.split_at(n.ok_or_else(|| Self::fail("short input"))?);
        self.0 = rest;
        Ok(head)
    }

    /// A count of at most what the remaining input could hold.
    fn count(&mut self, min_entry_bytes: usize) -> Result<usize, InvalidBundle> {
        let n = self.uleb()?;
        usize::try_from(n)
            .ok()
            .filter(|n| n.saturating_mul(min_entry_bytes) <= self.0.len())
            .ok_or_else(|| Self::fail("count exceeds the input"))
    }

    fn actors(&mut self) -> Result<Vec<ActorId>, InvalidBundle> {
        let n = self.count(1)?;
        (0..n)
            .map(|_| {
                let len = self.uleb()?;
                Ok(ActorId::from(self.take(len)?))
            })
            .collect()
    }

    fn hashes(&mut self, n: usize) -> Result<Vec<ChangeHash>, InvalidBundle> {
        let bytes = self.take((n * HASH) as u64)?;
        Ok(bytes
            .chunks_exact(HASH)
            .map(|h| ChangeHash(h.try_into().unwrap()))
            .collect())
    }

    /// `(member index, hash)` in wire order.
    fn named(&mut self) -> Result<Vec<(usize, ChangeHash)>, InvalidBundle> {
        let n = self.count(HASH)?;
        let (indexes, rest) = wire::take_deltas(self.0, n).map_err(Self::fail)?;
        self.0 = rest;
        let hashes = self.hashes(n)?;
        indexes
            .into_iter()
            .zip(hashes)
            .map(|(i, h)| Ok((usize::try_from(i).map_err(Self::fail)?, h)))
            .collect()
    }

    fn skip_section(&mut self) -> Result<(), InvalidBundle> {
        self.uleb()?;
        let len = self.uleb()?;
        self.take(len >> 1)?;
        Ok(())
    }

    /// A section's rows, its columns, and whether they were compressed.
    fn section(&mut self) -> Result<(usize, Cow<'a, [u8]>, bool), InvalidBundle> {
        let rows = self.uleb()? as usize;
        let len = self.uleb()?;
        let bytes = self.take(len >> 1)?;
        if len & 1 == 0 {
            return Ok((rows, Cow::Borrowed(bytes), false));
        }
        let mut inflated = Vec::new();
        std::io::Read::read_to_end(
            &mut flate2::bufread::DeflateDecoder::new(bytes),
            &mut inflated,
        )
        .map_err(Self::fail)?;
        Ok((rows, Cow::Owned(inflated), true))
    }

    fn external(
        &mut self,
        actors: &[ActorId],
    ) -> Result<Vec<(ChangeHash, ChangeId)>, InvalidBundle> {
        let bad = |s: &str| InvalidBundle(s.to_string());
        let n = self.count(HASH)?;
        if n == 0 {
            return Ok(Vec::new());
        }
        let missing = self.actors()?;
        if missing.windows(2).any(|w| w[0] >= w[1])
            || missing.iter().any(|a| actors.binary_search(a).is_ok())
        {
            return Err(bad("external actors are not ascending and new"));
        }
        let (actor_idx, rest) = wire::take_uints(self.0, n).map_err(Self::fail)?;
        let (seqs, rest) = wire::take_deltas(rest, n).map_err(Self::fail)?;
        self.0 = rest;
        let hashes = self.hashes(n)?;
        let mut used = vec![false; missing.len()];
        let mut out = Vec::with_capacity(n);
        for ((a, s), h) in actor_idx.into_iter().zip(seqs).zip(hashes) {
            let a = a as usize;
            let actor = match actors.get(a) {
                Some(actor) => actor,
                None => {
                    let m = a.checked_sub(actors.len()).filter(|m| *m < missing.len());
                    let m = m.ok_or_else(|| bad("bad actor index"))?;
                    used[m] = true;
                    &missing[m]
                }
            };
            let seq = u64::try_from(s)
                .ok()
                .and_then(NonZeroU64::new)
                .ok_or_else(|| bad("change sequence number is zero"))?;
            out.push((h, ChangeId::new(seq, actor.clone(), 0)));
        }
        if used.contains(&false) {
            return Err(bad("an external actor is unused"));
        }
        let mut sorted: Vec<&ChangeHash> = out.iter().map(|(h, _)| h).collect();
        sorted.sort_unstable();
        if sorted.windows(2).any(|w| w[0] == w[1]) {
            return Err(bad("an external change is named twice"));
        }
        Ok(out)
    }
}

/// `chunk`, one bundle, with column `at` of its change section (`ops ==
/// false`) or op section replaced by `new` of it, and the layout entry of
/// that column. Both sections are written uncompressed and the checksum is
/// fixed up. `None` if the section does not hold column `at`.
#[cfg(test)]
pub(crate) fn replace_bundle_column(
    chunk: &[u8],
    ops: bool,
    at: usize,
    new: &dyn Fn(&[u8]) -> Vec<u8>,
) -> Option<(Vec<u8>, &'static wire::Col)> {
    use crate::op_set2::columns::BundleOpColumns;
    let (_, header) =
        Header::parse::<crate::storage::chunk::error::Header>(parse::Input::new(chunk)).ok()?;
    let body = &chunk[header.data_bytes()];
    let mut c = Cursor(body);
    c.actors().ok()?;
    c.named().ok()?;
    let prefix = &body[..body.len() - c.0.len()];
    let (change_rows, change_bytes, _) = c.section().ok()?;
    let (op_rows, op_bytes, _) = c.section().ok()?;
    let rest = c.0;
    let (layout, rows, bytes): (&'static [wire::Col], usize, &[u8]) = if ops {
        (&wire::OP_COLS, op_rows, &op_bytes)
    } else {
        (&wire::CHANGE_COLS, change_rows, &change_bytes)
    };
    let ranges = if ops {
        wire::load_section(layout, rows, bytes, &mut BundleOpColumns::default())
    } else {
        wire::load_section(layout, rows, bytes, &mut builder::ChangeColumns::default())
    }
    .ok()?;
    let range = ranges.get(at)?.clone();
    let replaced = [
        &bytes[..range.start],
        &new(&bytes[range.clone()]),
        &bytes[range.end..],
    ]
    .concat();
    let section = |out: &mut Vec<u8>, rows: usize, bytes: &[u8]| {
        leb128::write::unsigned(out, rows as u64).unwrap();
        leb128::write::unsigned(out, (bytes.len() as u64) << 1).unwrap();
        out.extend_from_slice(bytes);
    };
    let mut data = prefix.to_vec();
    if ops {
        section(&mut data, change_rows, &change_bytes);
        section(&mut data, op_rows, &replaced);
    } else {
        section(&mut data, change_rows, &replaced);
        section(&mut data, op_rows, &op_bytes);
    }
    data.extend_from_slice(rest);
    let mut out = Vec::new();
    Header::new(ChunkType::Bundle, &data).write(&mut out);
    out.extend(data);
    Some((out, &layout[at]))
}

#[cfg(test)]
#[allow(deprecated)]
mod malformed_row_tests;

#[cfg(test)]
#[allow(deprecated)]
mod tests {

    use super::*;
    use crate::op_set2::types::{Action, ActorIdx, KeyRef, ScalarValue};
    use crate::op_set2::OpBuilder;
    use crate::types::{ObjId, OpId};

    #[test]
    fn bundles_carry_their_fragment_level_members_as_checkpoints() {
        use crate::autocommit::AutoCommit;
        use crate::tx::{CommitOptions, Transactable};
        use crate::{ActorId, ROOT};

        let mut doc = AutoCommit::new()
            .with_actor(ActorId::from(&b"aaaa"[..]))
            .unwrap();
        for i in 0..2000 {
            doc.put(ROOT, "k", i as i64).unwrap();
            doc.commit_with(CommitOptions::default().with_time(0));
        }
        let _ = doc.save();
        for i in 0..1000 {
            doc.put(ROOT, "k", 100_000 + i as i64).unwrap();
            doc.commit_with(CommitOptions::default().with_time(0));
        }

        let bytes = doc.save_incremental();
        let cs = Bundle::try_from(bytes.as_slice()).unwrap();

        let heads: Vec<ChangeHash> = cs.heads().collect();
        let mut expected: Vec<ChangeHash> = cs
            .to_changes()
            .unwrap()
            .iter()
            .map(|c| c.hash())
            .filter(|h| h.fragment_level() > 0 && !heads.contains(h))
            .collect();
        let mut got: Vec<ChangeHash> = cs.checkpoints.iter().map(|(_, h)| *h).collect();
        expected.sort_unstable();
        got.sort_unstable();
        assert_eq!(
            got, expected,
            "a bundle must carry exactly its non-head fragment-level members",
        );
        assert!(cs
            .checkpoints
            .iter()
            .all(|(i, _)| *i < cs.member_seqs.len()));
    }

    /// A bundle's bytes must be a function of its content, and batched
    /// bundling must agree with bundling one fragment at a time.
    #[test]
    fn bundling_is_deterministic() {
        use crate::autocommit::AutoCommit;
        use crate::tx::Transactable;
        use crate::{ObjType, ROOT};

        // concurrent deletes of one span put several pending deletes in
        // the same key group
        let mut doc = AutoCommit::new()
            .with_actor(crate::ActorId::from(&[0u8][..]))
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
        doc.splice_text(&text, 0, 0, &"abcdefghij".repeat(8))
            .unwrap();
        doc.commit();

        for round in 0..6u8 {
            for a in 1..=6u8 {
                let mut fork = doc
                    .fork()
                    .with_actor(crate::ActorId::from(&[round * 16 + a][..]))
                    .unwrap();
                let _ = fork.splice_text(&text, 0, 4, "");
                let _ = fork.splice_text(&text, 2, 3, "X");
                fork.commit();
                doc.merge(&mut fork).unwrap();
            }
        }
        doc.put(ROOT, "done", true).unwrap();
        doc.commit();

        let fragments = doc.document().fragments_meta(..);
        assert!(!fragments.is_empty());
        for f in &fragments {
            let first = doc.document().bundle_for_fragment(f).unwrap().bytes();
            for _ in 0..4 {
                assert_eq!(
                    doc.document().bundle_for_fragment(f).unwrap().bytes(),
                    first,
                    "bundle bytes vary between identical calls"
                );
            }
        }

        let batched = doc
            .document()
            .fragments_from_meta(fragments.clone())
            .unwrap()
            .into_iter()
            .map(|f| f.bytes)
            .collect::<Vec<_>>();
        let singly: Vec<Vec<u8>> = fragments
            .iter()
            .map(|f| doc.document().bundle_for_fragment(f).unwrap().bytes())
            .collect();
        assert_eq!(batched, singly, "batched bundling diverges");
    }

    fn leb(n: u64, out: &mut Vec<u8>) {
        leb128::write::unsigned(out, n).unwrap();
    }

    fn chunk(data: Vec<u8>) -> Vec<u8> {
        let mut out = Vec::new();
        Header::new(ChunkType::Bundle, &data).write(&mut out);
        out.extend(data);
        out
    }

    #[test]
    fn an_op_count_beyond_the_members_ops_is_an_error() {
        let rows = (1u64 << 31) - 1;
        let mut columns = Vec::new();
        // no object, then a key, an id, no insert, and an action
        for _ in ["actor", "counter"] {
            columns.push(0);
            leb128::write::unsigned(&mut columns, rows).unwrap();
        }
        for value in [&[1, b'a'][..], &[0], &[1]] {
            leb128::write::signed(&mut columns, rows as i64).unwrap();
            columns.extend_from_slice(value);
        }
        leb128::write::unsigned(&mut columns, rows).unwrap();
        leb128::write::signed(&mut columns, rows as i64).unwrap();
        columns.push(1);

        // one actor, one named hash, and one change of one op
        let mut body = vec![1, 1, 9, 1, 127, 0];
        body.extend_from_slice(&[0u8; 32]);
        body.extend_from_slice(&[1, 20, 127, 0, 127, 1, 127, 1, 127, 1, 127, 0]);
        leb128::write::unsigned(&mut body, rows).unwrap();
        leb128::write::unsigned(&mut body, (columns.len() as u64) << 1).unwrap();
        body.extend_from_slice(&columns);

        let error = Bundle::try_from(&chunk(body)[..]).unwrap_err();
        assert!(error.0.contains("not those of the members"), "{error}");
    }

    #[test]
    fn absurd_counts_error_instead_of_allocating() {
        for section in 0..5 {
            let mut data = Vec::new();
            leb(0, &mut data); // no actors
            for s in 0..5 {
                leb(if s == section { u64::MAX / 64 } else { 0 }, &mut data);
                if s == section {
                    break;
                }
            }
            let Err(e) = Bundle::try_from(&chunk(data)[..]) else {
                panic!("section {section} should not parse");
            };
            assert!(
                !e.to_string().contains("checksum"),
                "section {section}: {e}"
            );
        }
    }

    #[test]
    fn a_bundle_with_no_heads_is_rejected() {
        let mut doc = crate::automerge::Automerge::new()
            .enable_audit_mode()
            .unwrap();
        {
            use crate::tx::Transactable;
            let mut tx = doc.transaction();
            tx.put(crate::ROOT, "k", 1).unwrap();
            tx.commit();
        }
        let f = &doc.fragments_meta(..)[0];
        let good = doc.bundle_for_fragment(f).unwrap();
        assert_eq!(good.heads().len(), 1);

        let mut b = Bundle::try_from(&good.bytes()[..]).unwrap();
        b.heads.clear();
        let err = Bundle::try_from(&b.bytes()[..]).expect_err("no heads must be rejected");
        assert!(err.0.contains("heads"), "got {err}");
    }

    /// A zero seq must be a parse error, not a panic in `ChangeId`.
    #[test]
    fn zero_sequence_numbers_are_rejected() {
        use crate::automerge::Automerge;
        use crate::tx::Transactable;
        use crate::ROOT;

        // pinned actor and timestamp fix which commits are fragment heads
        let mut src = Automerge::new()
            .with_actor(crate::ActorId::from(&b"zsn"[..]))
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        for i in 0..6 {
            let mut tx = src.transaction();
            tx.put(ROOT, "k", i).unwrap();
            tx.commit_with(crate::tx::CommitOptions::default().with_time(0));
        }
        let frags = src.fragments_meta(0..=0);
        // the second fragment has a boundary entry (its dep on the first)
        let mut bytes = src.bundle_for_fragment(&frags[1]).unwrap().bytes();
        assert!(Bundle::try_from(&bytes[..]).is_ok(), "baseline parses");

        // zero the first external change's seq
        let (_, header) =
            Header::parse::<crate::storage::chunk::error::Header>(parse::Input::new(&bytes))
                .unwrap();
        let body = &bytes[header.data_bytes()];
        let mut c = Cursor(body);
        c.actors().unwrap();
        c.named().unwrap();
        c.section().unwrap();
        c.section().unwrap();
        let n = c.uleb().unwrap() as usize;
        assert!(n > 0, "fixture needs an external change");
        c.actors().unwrap();
        let (_, seq_col) = wire::take_uints(c.0, n).unwrap();
        let (mut seqs, after) = wire::take_deltas(seq_col, n).unwrap();
        assert_ne!(seqs[0], 0);
        seqs[0] = 0;
        let mut zeroed = body[..body.len() - seq_col.len()].to_vec();
        wire::put_deltas(seqs.into_iter(), &mut zeroed);
        zeroed.extend_from_slice(after);
        let header = Header::new(ChunkType::Bundle, &zeroed);
        bytes.clear();
        header.write(&mut bytes);
        bytes.extend(zeroed);

        let err = Bundle::try_from(&bytes[..]).expect_err("zero seq must be rejected");
        assert!(err.0.contains("sequence number"), "got {err}");
    }

    fn audited(
        actor: &[u8],
    ) -> crate::automerge::Automerge<crate::hash_retention::Full, crate::signing::Runtime> {
        crate::automerge::Automerge::new()
            .with_actor(crate::ActorId::from(actor))
            .unwrap()
            .enable_audit_mode()
            .unwrap()
    }

    fn put(
        doc: &mut crate::automerge::Automerge<crate::hash_retention::Full, crate::signing::Runtime>,
        i: i64,
    ) {
        use crate::tx::{CommitOptions, Transactable};
        let mut tx = doc.transaction();
        tx.put(crate::ROOT, "k", i).unwrap();
        tx.commit_with(CommitOptions::default().with_time(0));
    }

    #[test]
    fn an_audited_apply_skips_members_it_has() {
        let src = audit_fixture();
        let mut doc = audited(b"rcv");
        let first = src.bundle_for_fragment(&src.fragments_meta(..)[0]).unwrap();
        doc.apply_bundle(first).unwrap();
        doc.apply_bundle(src.bundle_document().unwrap()).unwrap();
        assert_eq!(doc.get_heads(), src.get_heads());
        assert_eq!(doc.save(), src.save());
    }

    #[test]
    fn an_audited_apply_rejects_a_forked_actor() {
        let mut ours = audited(b"zsn");
        put(&mut ours, 1);
        let mut theirs = audited(b"zsn");
        put(&mut theirs, 2);
        put(&mut theirs, 3);
        let err = ours
            .apply_bundle(theirs.bundle_document().unwrap())
            .unwrap_err();
        assert!(
            matches!(err, AutomergeError::DuplicateSeqNumber(1, _)),
            "{err}"
        );
    }

    #[test]
    fn an_audited_apply_rejects_a_dep_id_naming_another_change() {
        let mut base = audited(b"aaa");
        put(&mut base, 1);
        put(&mut base, 2);
        let mut src = base
            .fork()
            .with_actor(crate::ActorId::from(&b"bbb"[..]))
            .unwrap();
        put(&mut src, 3);
        let at = |seq| {
            crate::ChangeId::from_parts(
                crate::ActorId::from(&b"aaa"[..]),
                NonZeroU64::new(seq).unwrap(),
            )
        };
        let mut cs = src.single_bundle_after(&[at(2)]).unwrap().unwrap();
        assert_eq!(cs.dep_ids, vec![at(2)]);
        cs.dep_ids[0] = at(1);
        for (_, id) in &mut cs.boundary {
            *id = at(1);
        }
        cs.audit::<ChangeHash>().unwrap();
        let err = base.apply_bundle(cs).unwrap_err();
        assert!(
            matches!(
                err,
                AutomergeError::MalformedBundle(MalformedBundle::Invalid(_))
            ),
            "{err}"
        );
        assert_eq!(base.get_changes(&[]).unwrap().len(), 2);
    }

    #[test]
    fn a_bundle_delivers_queued_changes() {
        let mut doc = audited(b"rcv");
        let mut src = audited(b"src");
        for i in 0..3 {
            put(&mut src, i);
        }
        let changes = src.get_changes(&[]).unwrap();
        doc.apply_changes(changes[1..].to_vec()).unwrap();
        assert!(!doc.staged.is_empty());
        doc.apply_bundle(src.bundle_document().unwrap()).unwrap();
        assert!(doc.staged.is_empty());
        doc.apply_changes(changes).unwrap();
        assert_eq!(doc.get_heads(), src.get_heads());
    }

    fn audit_fixture(
    ) -> crate::automerge::Automerge<crate::hash_retention::Full, crate::signing::Runtime> {
        use crate::automerge::Automerge;
        use crate::tx::{CommitOptions, Transactable};
        use crate::ROOT;

        // pinned actors and timestamps fix which commits are fragment heads
        let mut doc = Automerge::new()
            .with_actor(crate::ActorId::from(&b"zsn"[..]))
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let commit = |doc: &mut Automerge<_, _>, k: &str, i: i64| {
            let mut tx = doc.transaction();
            tx.put(ROOT, k, i).unwrap();
            tx.commit_with(CommitOptions::default().with_time(0));
        };
        for i in 0..300 {
            commit(&mut doc, "k", i);
        }
        let mut fork = doc
            .fork()
            .with_actor(crate::ActorId::from(&b"other"[..]))
            .unwrap();
        for i in 0..4 {
            commit(&mut doc, "k", 10 + i);
            commit(&mut fork, "j", 20 + i);
        }
        doc.merge(&mut fork).unwrap();
        commit(&mut doc, "k", 30);
        doc
    }

    fn first_change() -> crate::ChangeId {
        crate::ChangeId::from_parts(
            crate::ActorId::from(&b"zsn"[..]),
            NonZeroU64::new(1).unwrap(),
        )
    }

    fn assert_audits(cs: &Bundle) {
        let audited = cs
            .audit::<Change>()
            .unwrap_or_else(|e| panic!("audit failed: {e}"));
        let decoded = cs.to_changes().unwrap();
        let hashes = decoded.iter().map(|c| c.hash()).collect::<Vec<_>>();
        assert_eq!(audited.iter().map(|c| c.hash()).collect::<Vec<_>>(), hashes);
        assert_eq!(cs.audit::<ChangeHash>().unwrap(), hashes);
    }

    #[test]
    fn bundles_from_every_builder_pass_audit() {
        let doc = audit_fixture();
        let frags = doc.fragments_meta(..);
        assert!(frags.len() > 1, "fixture needs several fragments");

        assert_audits(&doc.bundle_document().unwrap());
        for f in &frags {
            assert_audits(&doc.bundle_for_fragment(f).unwrap());
            assert_audits(&doc.make_bundle_from_fragment(f).unwrap());
        }
        for f in doc.fragments_from_meta(frags.clone()).unwrap() {
            assert_audits(&Bundle::try_from(&f.bytes[..]).unwrap());
        }
        assert_audits(&doc.single_bundle_after(&[first_change()]).unwrap().unwrap());

        let retained = crate::automerge::Automerge::load(&doc.save()).unwrap();
        assert_audits(&retained.bundle_document().unwrap());
        for f in &retained.fragments_meta(..) {
            assert_audits(&retained.make_bundle_from_fragment(f).unwrap());
        }
    }

    #[test]
    fn audit_rejects_a_bundle_that_misdescribes_its_changes() {
        let doc = audit_fixture();
        let good = doc.single_bundle_after(&[first_change()]).unwrap().unwrap();
        assert_audits(&good);
        assert!(!good.checkpoints.is_empty(), "fixture needs a checkpoint");
        let changes = good.to_changes().unwrap();
        macro_rules! rejects {
            ($cs:expr, $why:literal, $err:pat) => {
                let err = $cs
                    .audit::<Change>()
                    .expect_err(concat!("audit should reject ", $why));
                assert!(matches!(err, $err), "{}: got {err}", $why);
                let err = $cs
                    .audit::<ChangeHash>()
                    .expect_err(concat!("audit should reject ", $why));
                assert!(matches!(err, $err), "{}: got {err}", $why);
            };
        }

        let mut cs = good.clone();
        cs.heads[0].0 = changes[0].hash();
        rejects!(
            cs,
            "a head hash that names another member",
            MalformedBundle::WrongHeadHash { .. }
        );

        let mut cs = good.clone();
        cs.heads[0].1 = 0;
        cs.heads[0].0 = changes[0].hash();
        rejects!(
            cs,
            "a head that other members depend on",
            MalformedBundle::WrongHeads
        );

        let mut cs = good.clone();
        cs.heads.push((changes[0].hash(), 0));
        rejects!(cs, "an extra head", MalformedBundle::WrongHeads);

        let mut cs = good.clone();
        cs.retained.push((0, changes[1].hash()));
        rejects!(
            cs,
            "a retained hash that names another member",
            MalformedBundle::WrongRetainedHash { .. }
        );

        let mut cs = good.clone();
        cs.checkpoints.push((0, changes[0].hash()));
        rejects!(
            cs,
            "a checkpoint that is not fragment-level",
            MalformedBundle::WrongCheckpoints
        );

        let mut cs = good.clone();
        cs.checkpoints.pop();
        rejects!(
            cs,
            "a missing checkpoint",
            MalformedBundle::WrongCheckpoints
        );

        let mut cs = good.clone();
        cs.boundary.push((changes[0].hash(), cs.dep_ids[0].clone()));
        rejects!(
            cs,
            "a boundary entry that names a member",
            MalformedBundle::BoundaryIsMember(_)
        );

        let mut cs = good.clone();
        let member = changes[0].clone();
        cs.boundary.push((
            ChangeHash([7; 32]),
            crate::ChangeId::from_parts(
                member.actor_id().clone(),
                NonZeroU64::new(member.seq()).unwrap(),
            ),
        ));
        rejects!(
            cs,
            "a boundary id that names a member",
            MalformedBundle::ExternalIdIsMember(_)
        );

        let mut cs = good.clone();
        let other = cs.dep_ids[0].clone();
        let dep = cs.deps()[0];
        cs.boundary.push((
            dep,
            crate::ChangeId::from_parts(
                other.actor().clone(),
                NonZeroU64::new(other.seq() + 1000).unwrap(),
            ),
        ));
        rejects!(
            cs,
            "a dep id that disagrees with the boundary",
            MalformedBundle::BoundaryDisagreesWithDep(_)
        );
    }

    #[test]
    fn a_bad_checksum_is_rejected() {
        let mut bytes = audit_fixture().save();
        assert_eq!(bytes[8], u8::from(ChunkType::Bundle));
        bytes[4] ^= 0xff;

        let err = Bundle::try_from(&bytes[..]).expect_err("try_from should reject it");
        assert!(err.0.contains("checksum"), "got {err}");
        assert!(matches!(
            crate::automerge::Automerge::load(&bytes),
            Err(AutomergeError::Load(
                crate::storage::load::Error::BadChecksum
            ))
        ));
        assert!(matches!(
            crate::audit::Automerge::load(&bytes),
            Err(AutomergeError::Load(
                crate::storage::load::Error::BadChecksum
            ))
        ));
    }

    #[test]
    fn an_audit_load_rejects_a_bundle_that_fails_audit() {
        let doc = audit_fixture();
        let mut cs = Bundle::try_from(&doc.save()[..]).unwrap();
        cs.heads[0].0 = cs.to_changes().unwrap()[0].hash();

        let err = crate::audit::Automerge::load(&cs.bytes()).expect_err("audit load should fail");
        assert!(
            matches!(
                err,
                AutomergeError::MalformedBundle(MalformedBundle::WrongHeadHash { .. })
            ),
            "got {err}"
        );
    }

    /// `good` with its op rows replaced, each given with its member
    /// successors. The rows' actor indexes are the bundle's own.
    fn with_rows(good: &Bundle, rows: &[(OpBuilder<'static>, Vec<OpId>)]) -> Bundle {
        let actors = crate::actor::ActorTable::from_sorted(good.actors().to_vec()).unwrap();
        let mut mapper = crate::op_set2::change::ActorMapper::new(&actors);
        let mut writer = BundleOpWriter::default();
        for (op, succ) in rows {
            writer.add(op, succ, &mut mapper, None);
        }
        mapper.mapping = (0..actors.len()).map(|i| Some(ActorIdx::from(i))).collect();
        let mut data = Vec::new();
        let cols = writer.finish(&mapper, &mut data, &Default::default());

        let mut bundle = good.clone();
        let storage = &mut bundle.storage;
        let mut bytes = storage.bytes[storage.changes_data.clone()].to_vec();
        storage.changes_data = 0..bytes.len();
        let raw = cols.raw_columns();
        storage.ops_meta = wire::write_section(
            &wire::OP_COLS,
            rows.len(),
            |spec| {
                raw.iter()
                    .find(|c| c.spec() == spec)
                    .map_or(&[][..], |c| &data[c.data()])
            },
            &mut bytes,
        );
        storage.ops_data = storage.changes_data.end..bytes.len();
        storage.bytes = bytes.into();
        storage.compressed = Compressed::AsIs;
        storage.bundle_ops = Default::default();
        if let Ok(changes) = bundle.to_changes() {
            bundle.heads[0].0 = changes[0].hash();
        }
        bundle
    }

    #[test]
    fn an_audit_document_refuses_a_bundle_no_changes_could_make() {
        use crate::tx::Transactable;
        let mut doc = audited(&[1]);
        let mut tx = doc.transaction();
        tx.put(crate::ROOT, "key", "v").unwrap();
        let list = tx
            .put_object(crate::ROOT, "list", crate::ObjType::List)
            .unwrap();
        tx.insert(&list, 0, "x").unwrap();
        tx.commit();
        let base = doc.get_heads();
        let mut source = doc.fork().with_actor(crate::ActorId::from([2])).unwrap();
        let mut tx = source.transaction();
        tx.put(crate::ROOT, "key", "w").unwrap();
        tx.commit();
        let good = source.single_bundle_after(&base).unwrap().unwrap();

        let actor = |byte: u8| {
            let id = crate::ActorId::from([byte]);
            good.actors().iter().position(|a| *a == id).unwrap()
        };
        let (theirs, own) = (actor(1), actor(2));
        let key = |k: &'static str| KeyRef::Map(k.into());
        let elem = KeyRef::Seq(crate::types::ElemId(OpId::new(3, theirs)));
        let list = ObjId(OpId::new(2, theirs));
        let put = |obj, key, pred| OpBuilder {
            id: OpId::new(4, own),
            obj,
            action: Action::Set,
            value: ScalarValue::Str("w".into()),
            key,
            insert: false,
            expand: false,
            mark_name: None,
            pred,
        };
        let root = ObjId::root;
        let old = || vec![OpId::new(1, theirs)];
        let valid = || put(root(), key("key"), old());
        let bad = [
            (
                "delete with a value",
                OpBuilder {
                    action: Action::Delete,
                    ..valid()
                },
                vec![],
            ),
            (
                "delete of nothing",
                OpBuilder {
                    action: Action::Delete,
                    value: ScalarValue::Null,
                    pred: vec![],
                    ..valid()
                },
                vec![],
            ),
            (
                "delete with a successor",
                OpBuilder {
                    action: Action::Delete,
                    value: ScalarValue::Null,
                    ..valid()
                },
                vec![OpId::new(5, own)],
            ),
            (
                "own pred",
                put(root(), key("a"), vec![OpId::new(4, own)]),
                vec![],
            ),
            (
                "own successor",
                put(root(), key("a"), vec![]),
                vec![OpId::new(4, own)],
            ),
            (
                "pred under another key",
                put(root(), key("a"), old()),
                vec![],
            ),
            ("map key in a list", put(list, key("a"), vec![]), vec![]),
            (
                "list key in a map",
                put(root(), elem.clone(), vec![]),
                vec![],
            ),
            (
                "insert in a map",
                OpBuilder {
                    insert: true,
                    ..put(root(), key("a"), vec![])
                },
                vec![],
            ),
            (
                "mark in a list",
                OpBuilder {
                    action: Action::Mark,
                    value: ScalarValue::Null,
                    insert: true,
                    ..put(list, elem.clone(), vec![])
                },
                vec![],
            ),
            (
                "increment by a string",
                OpBuilder {
                    action: Action::Increment,
                    ..valid()
                },
                vec![],
            ),
            (
                "unknown object",
                put(ObjId(OpId::new(9, own)), key("a"), vec![]),
                vec![],
            ),
        ];

        let apply = |rows: &[(OpBuilder<'static>, Vec<OpId>)]| {
            let bytes = with_rows(&good, rows).bytes();
            let mut receiver = doc.clone();
            let before = receiver.save();
            let result = Bundle::try_from(&bytes[..])
                .map_err(|e| e.to_string())
                .and_then(|b| receiver.apply_bundle(b).map_err(|e| e.to_string()));
            (result, receiver.save() == before)
        };
        assert_eq!(apply(&[(valid(), vec![])]), (Ok(()), false));
        for (name, op, succ) in bad {
            let (result, unchanged) = apply(&[(op, succ)]);
            let error = result.expect_err(name);
            assert!(unchanged, "{name}: {error}");
            assert!(!error.contains("hash"), "{name}: {error}");
        }
    }
}
