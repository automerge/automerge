use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;

use crate::actor::ActorList;
use crate::author::Authors;
use crate::change_graph::{ChangeGraphCols, GraphColumns};
use crate::clock::Clock;
use crate::hash_retention::HashRetention;
use crate::op_set2::change::batch::{PlacedBatch, ResolvedBatch};
use crate::op_set2::change::{BuildChangeMetadata, ChangeCollector};
use crate::op_set2::columns::Columns;
use crate::op_set2::meta::ValueMeta;
use crate::op_set2::op::Op;
use crate::op_set2::op_set::MappedColumn;
use crate::op_set2::types::{Action, ActorIdx};
use crate::op_set2::{OpSet, ScalarValue};
use crate::storage::document::{assemble, ReconstructError};
use crate::storage::RawColumn;
use crate::types::OpId;
use crate::{Author, Automerge, AutomergeError, Change, ChangeHash, TextEncoding};

use super::rows::RowCheck;
use super::wire::{self, put, saturating_usize, ChangeCol, OpCol, SectionColumns};
use super::{BundleNext, ParseError};

#[derive(Clone, Debug, Default)]
pub(super) struct ChangeColumns {
    actor: hexane::Column<ActorIdx>,
    seq: hexane::DeltaColumn<i64>,
    max_op: hexane::DeltaColumn<i64>,
    num_ops: hexane::Column<u64>,
    timestamp: hexane::DeltaColumn<i64>,
    dep_count: hexane::PrefixColumn<u32>,
    deps: hexane::DeltaColumn<i64>,
    message: hexane::Column<Option<String>>,
    extra_meta: hexane::PrefixColumn<ValueMeta>,
    extra: Vec<u8>,
}

fn take_raw(n: usize, data: &[u8]) -> Result<(Vec<u8>, usize), hexane::PackError> {
    match data.get(..n) {
        Some(raw) => Ok((raw.to_vec(), n)),
        None => Err(hexane::PackError::InvalidLength(data.len(), n)),
    }
}

impl SectionColumns<ChangeCol> for ChangeColumns {
    fn load(&mut self, col: ChangeCol, n: usize, d: &[u8]) -> Result<usize, hexane::PackError> {
        use hexane::{Column, DeltaColumn, PrefixColumn};
        Ok(match col {
            ChangeCol::Actor => put(&mut self.actor, Column::load_exactly_n(n, d)?),
            ChangeCol::Seq => put(&mut self.seq, DeltaColumn::load_exactly_n(n, d)?),
            ChangeCol::MaxOp => put(&mut self.max_op, DeltaColumn::load_exactly_n(n, d)?),
            ChangeCol::NumOps => put(&mut self.num_ops, Column::load_exactly_n(n, d)?),
            ChangeCol::Timestamp => put(&mut self.timestamp, DeltaColumn::load_exactly_n(n, d)?),
            ChangeCol::DepCount => put(&mut self.dep_count, PrefixColumn::load_exactly_n(n, d)?),
            ChangeCol::Deps => put(&mut self.deps, DeltaColumn::load_exactly_n(n, d)?),
            ChangeCol::Message => put(&mut self.message, Column::load_exactly_n(n, d)?),
            ChangeCol::ExtraMeta => put(&mut self.extra_meta, PrefixColumn::load_exactly_n(n, d)?),
            ChangeCol::Extra => put(&mut self.extra, take_raw(n, d)?),
        })
    }

    fn total(&self, col: ChangeCol) -> usize {
        match col {
            ChangeCol::DepCount => {
                saturating_usize(self.dep_count.get_prefix(self.dep_count.len()))
            }
            ChangeCol::ExtraMeta => {
                saturating_usize(self.extra_meta.get_prefix(self.extra_meta.len()))
            }
            col => unreachable!("{col:?} is not summed"),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct OpColumns {
    pub(super) cols: Columns,
    preds: ExternalPreds,
    /// The bytes the columns were read from, and where those of each of
    /// [`wire::OP_COLS`] are.
    wire: Vec<u8>,
    ranges: Vec<Range<usize>>,
}

#[derive(Clone, Debug, Default)]
struct ExternalPreds {
    count: hexane::PrefixColumn<u32>,
    actor: hexane::Column<ActorIdx>,
    ctr: hexane::DeltaColumn<u32>,
}

impl SectionColumns<OpCol> for OpColumns {
    fn load(&mut self, col: OpCol, n: usize, d: &[u8]) -> Result<usize, hexane::PackError> {
        use hexane::{Column, DeltaColumn, PrefixColumn};
        Ok(match col {
            OpCol::ObjActor => put(
                &mut self.cols.obj_actor,
                MappedColumn::load_exactly_n(n, d)?,
            ),
            OpCol::ObjCtr => put(&mut self.cols.obj_ctr, Column::load_exactly_n(n, d)?),
            OpCol::KeyStr => put(&mut self.cols.key_str, Column::load_exactly_n(n, d)?),
            OpCol::IdActor => put(&mut self.cols.id_actor, MappedColumn::load_exactly_n(n, d)?),
            OpCol::IdCtr => put(&mut self.cols.id_ctr, DeltaColumn::load_exactly_n(n, d)?),
            OpCol::Insert => put(&mut self.cols.insert, PrefixColumn::load_exactly_n(n, d)?),
            OpCol::Action => put(&mut self.cols.action, Column::load_exactly_n(n, d)?),
            OpCol::ValueMeta => put(
                &mut self.cols.value_meta,
                PrefixColumn::load_exactly_n(n, d)?,
            ),
            OpCol::Value => {
                let (raw, len) = take_raw(n, d)?;
                put(&mut self.cols.value, (hexane::RawColumn::load(&raw)?, len))
            }
            OpCol::PredCount => put(&mut self.preds.count, PrefixColumn::load_exactly_n(n, d)?),
            OpCol::PredActor => put(&mut self.preds.actor, Column::load_exactly_n(n, d)?),
            OpCol::PredCtr => put(&mut self.preds.ctr, DeltaColumn::load_exactly_n(n, d)?),
            OpCol::KeyActor => put(
                &mut self.cols.key_actor,
                MappedColumn::load_exactly_n(n, d)?,
            ),
            OpCol::KeyCtr => put(&mut self.cols.key_ctr, DeltaColumn::load_exactly_n(n, d)?),
            OpCol::Hint => hexane::DeltaColumn::<Option<i64>>::load_exactly_n(n, d)?.1,
            OpCol::SuccCount => put(
                &mut self.cols.succ_count,
                PrefixColumn::load_exactly_n(n, d)?,
            ),
            OpCol::SuccActor => put(
                &mut self.cols.succ_actor,
                MappedColumn::load_exactly_n(n, d)?,
            ),
            OpCol::SuccCtr => put(&mut self.cols.succ_ctr, DeltaColumn::load_exactly_n(n, d)?),
            OpCol::Expand => put(&mut self.cols.expand, Column::load_exactly_n(n, d)?),
            OpCol::MarkName => put(&mut self.cols.mark_name, Column::load_exactly_n(n, d)?),
        })
    }

    fn total(&self, col: OpCol) -> usize {
        match col {
            OpCol::ValueMeta => {
                saturating_usize(self.cols.value_meta.get_prefix(self.cols.value_meta.len()))
            }
            OpCol::PredCount => {
                saturating_usize(self.preds.count.get_prefix(self.preds.count.len()))
            }
            OpCol::SuccCount => {
                saturating_usize(self.cols.succ_count.get_prefix(self.cols.succ_count.len()))
            }
            col => unreachable!("{col:?} is not summed"),
        }
    }
}

impl ChangeColumns {
    pub(super) fn load(rows: usize, wire: &[u8], num_actors: usize) -> Result<Self, ParseError> {
        let mut cols = Self::default();
        wire::load_section(&wire::CHANGE_COLS, rows, wire, &mut cols)?;
        check_actors(cols.actor.iter().runs().map(|r| Some(r.value)), num_actors)?;
        Ok(cols)
    }

    pub(super) fn len(&self) -> usize {
        self.actor.len()
    }

    /// How many ops the members say they have.
    pub(super) fn num_ops(&self) -> u64 {
        self.num_ops.iter().runs().fold(0, |sum, run| {
            sum.saturating_add(run.value.saturating_mul(run.count as u64))
        })
    }

    /// How many hashes outside the bundle the members depend on, and whether
    /// each member is a head: one that no other depends on.
    pub(super) fn deps_and_heads(
        &self,
        num_named: usize,
    ) -> Result<(usize, Vec<bool>), ParseError> {
        // Refuses most false row counts before anything is sized by them. A
        // few bytes can still claim a long chain of members, or a long run of
        // ops or successors, as they can in a document chunk.
        if self.len() > num_named.saturating_add(self.deps.len()) {
            return Err(ParseError::Invalid("the heads are not all named"));
        }
        let mut is_head = vec![true; self.len()];
        let mut num_external = 0;
        let mut deps = self.deps.iter();
        for (member, count) in self.dep_count.iter().enumerate() {
            for dep in deps.by_ref().take(count.value as usize) {
                let dep = usize::try_from(dep)
                    .map_err(|_| ParseError::Invalid("dep index out of range"))?;
                match dep.checked_sub(self.len()) {
                    Some(external) => num_external = num_external.max(external + 1),
                    None if dep < member => is_head[dep] = false,
                    None => return Err(ParseError::Invalid("a member precedes its dep")),
                }
            }
        }
        Ok((num_external, is_head))
    }

    pub(super) fn ids(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        let seqs = self.seq.iter().map(|seq| seq as u64);
        self.actor.iter().map(usize::from).zip(seqs)
    }

    fn metadata(&self) -> Result<Vec<BuildChangeMetadata<'_>>, ParseError> {
        let mut deps = self.deps.iter();
        let mut extra = &self.extra[..];
        let mut out = Vec::new();
        let rows = self
            .actor
            .iter()
            .zip(self.seq.iter())
            .zip(self.max_op.iter())
            .zip(self.num_ops.iter())
            .zip(self.timestamp.iter())
            .zip(self.message.iter())
            .zip(self.dep_count.iter())
            .zip(self.extra_meta.iter());
        for (((((((actor, seq), max_op), num_ops), timestamp), message), dep_count), meta) in rows {
            let seq = u64::from(read_seq(seq)?);
            let max_op = u64::from(read_max_op(max_op)?);
            let start_op = (max_op + 1)
                .checked_sub(num_ops)
                .filter(|s| *s > 0)
                .ok_or(ParseError::Invalid("more ops than op counters"))?;
            let (this, rest) = extra.split_at(meta.value.length());
            extra = rest;
            out.push(BuildChangeMetadata {
                actor: actor.into(),
                seq,
                start_op,
                max_op,
                timestamp,
                message: message.map(Cow::Borrowed),
                deps: deps
                    .by_ref()
                    .take(dep_count.value as usize)
                    .map(|d| d as u64)
                    .collect(),
                extra: Cow::Borrowed(this),
                builder: 0,
            });
        }
        Ok(out)
    }

    /// Whether each member has its actor's previous one in its history. Only
    /// for members that depend on nothing else.
    fn check_actor_chains(&self, num_actors: usize) -> Result<(), ParseError> {
        let deps: Vec<usize> = self.deps.iter().map(|d| d as usize).collect();
        let mut ends = Vec::with_capacity(self.len() + 1);
        ends.push(0);
        for count in self.dep_count.iter() {
            ends.push(ends[ends.len() - 1] + count.value as usize);
        }
        // Where the row of members before each starts, all in its history: with
        // many actors, an actor's last may be far back.
        let mut row_starts: Vec<usize> = Vec::with_capacity(self.len());
        let mut latest = vec![None; num_actors];
        let mut seen_by = vec![0; self.len()];
        let mut pending = Vec::new();
        for (member, actor) in self.actor.iter().enumerate() {
            row_starts.push(match member.checked_sub(1) {
                Some(last) if deps[ends[member]..ends[member + 1]].contains(&last) => {
                    row_starts[last]
                }
                _ => member,
            });
            let Some(previous) = latest[usize::from(actor)].replace(member) else {
                continue;
            };
            pending.push(member);
            loop {
                let Some(next) = pending.pop() else {
                    return Err(ParseError::Invalid("a member skips its actor's last"));
                };
                if row_starts[next] <= previous {
                    break;
                }
                for &dep in &deps[ends[next]..ends[next + 1]] {
                    // Deps precede members, so no path leads on from before it.
                    if dep >= previous && seen_by[dep] != member {
                        seen_by[dep] = member;
                        pending.push(dep);
                    }
                }
            }
            pending.clear();
        }
        Ok(())
    }

    fn into_graph_columns(self) -> Result<GraphColumns, ParseError> {
        Ok(GraphColumns {
            actors: self.actor.iter().collect(),
            seq: self.seq.iter().map(read_seq).collect::<Result<_, _>>()?,
            max_ops: self
                .max_op
                .iter()
                .map(read_max_op)
                .collect::<Result<_, _>>()?,
            deps_count: self.dep_count.iter().map(|c| c.value).collect(),
            deps: self.deps.iter().map(|d| d as u32).collect(),
            timestamps: self.timestamp,
            messages: self.message,
            extra_meta: self.extra_meta,
            extra: self.extra,
        })
    }
}

fn read_seq(seq: i64) -> Result<u32, ParseError> {
    u32::try_from(seq)
        .ok()
        .filter(|seq| *seq > 0)
        .ok_or(ParseError::Invalid("bad sequence number"))
}

fn read_max_op(max_op: i64) -> Result<u32, ParseError> {
    u32::try_from(max_op)
        .ok()
        .filter(|max_op| *max_op < u32::MAX)
        .ok_or(ParseError::Invalid("bad max op"))
}

impl OpColumns {
    pub(super) fn load(rows: usize, wire: Vec<u8>, num_actors: usize) -> Result<Self, ParseError> {
        let mut ops = Self::default();
        ops.ranges = wire::load_section(&wire::OP_COLS, rows, &wire, &mut ops)?;
        ops.wire = wire;
        let cols = &ops.cols;
        let preds = ops.preds.actor.iter().runs().map(|r| Some(r.value));
        check_actors(preds, num_actors)?;
        for column in [&cols.id_actor, &cols.succ_actor] {
            check_actors(column.runs().map(|r| Some(r.value)), num_actors)?;
        }
        for column in [&cols.obj_actor, &cols.key_actor] {
            check_actors(column.runs().map(|r| r.value), num_actors)?;
        }
        // Reads take this for the root, but indexes take it for another object.
        if cols.obj_ctr.iter().runs().any(|r| r.value == Some(0)) {
            return Err(ParseError::Invalid("the root object has an id"));
        }
        Ok(ops)
    }
}

fn check_actors(
    mut actors: impl Iterator<Item = Option<ActorIdx>>,
    num_actors: usize,
) -> Result<(), ParseError> {
    match actors.any(|a| a.is_some_and(|a| usize::from(a) >= num_actors)) {
        true => Err(ParseError::Invalid("actor index out of range")),
        false => Ok(()),
    }
}

pub(super) const OPS_MISMATCH: ParseError =
    ParseError::Invalid("the ops are not those of the members");

fn check_op_spans(metadata: &[BuildChangeMetadata<'_>]) -> Result<(), ParseError> {
    let mut spans: Vec<_> = metadata
        .iter()
        .map(|c| (c.actor, c.start_op, c.max_op))
        .collect();
    spans.sort_unstable();
    match spans
        .windows(2)
        .any(|w| w[0].0 == w[1].0 && w[0].2 >= w[1].1)
    {
        true => Err(ParseError::Invalid("two members share an op id")),
        false => Ok(()),
    }
}

/// Every op has a row, but for deletes, which are at least a successor.
fn check_op_count(changes: &ChangeColumns, rows: usize, succ: usize) -> Result<(), ParseError> {
    let (rows, claimed) = (rows as u64, changes.num_ops());
    match rows > claimed || claimed > rows.saturating_add(succ as u64) {
        true => Err(OPS_MISMATCH),
        false => Ok(()),
    }
}

/// The members of `changes` with their ops, the rows of `ops`, each passed to
/// `check` first. If `hashing`, only the hashes are kept.
fn collect<'a>(
    changes: &'a ChangeColumns,
    ops: &'a OpSet,
    preds: &ExternalPreds,
    hashing: bool,
    mut check: impl FnMut(&Op<'a>) -> Result<(), ParseError>,
) -> Result<ChangeCollector<'a>, ParseError> {
    // before building rows, or members, that a few bytes may have claimed
    check_op_count(changes, ops.len(), ops.succ_entries())?;
    let metadata = changes.metadata()?;
    check_op_spans(&metadata)?;
    let mut collector = ChangeCollector::try_from_change_meta(metadata, &ops.actors)
        .map_err(|e| ParseError::Rebuild(Box::new(e)))?;
    if hashing {
        collector = collector.hashing(true);
    }
    let mut counts = preds.count.iter();
    let mut preds = preds.actor.iter().zip(preds.ctr.iter());
    collector.process_ops_with(ops, |op, out| {
        if op.action == Action::Increment
            && !matches!(op.value, ScalarValue::Int(_) | ScalarValue::Uint(_))
        {
            return Err(ParseError::Invalid("an increment by a non-number"));
        }
        let count = counts.next().map_or(0, |c| c.value as usize);
        for (actor, ctr) in preds.by_ref().take(count) {
            out.push(OpId::try_load(Some(actor), Some(ctr.into()))?);
        }
        check(op)
    })?;
    match collector.has_every_op() {
        true => Ok(collector),
        false => Err(OPS_MISMATCH),
    }
}

impl BundleNext {
    /// The members, in topological order, each hash the bundle names having
    /// been checked against the change it names.
    pub(crate) fn to_changes(&self) -> Result<Vec<Change>, ParseError> {
        let actors = ActorList::from_stored(self.actors.clone()).into_table()?;
        let encoding = TextEncoding::platform_default();
        let ops = OpSet::from_columns(self.ops.cols.clone(), actors, encoding);
        let changes = collect(&self.changes, &ops, &self.ops.preds, false, |_| Ok(()))?
            .unbundle(&self.deps)
            .map_err(|e| ParseError::Rebuild(Box::new(e)))?;
        check_hashes(&self.named, |i| changes[i].hash())?;
        Ok(changes)
    }

    /// The members, in topological order, without checking that they have the
    /// hashes the bundle names.
    pub(crate) fn members(&self) -> Result<Vec<BuildChangeMetadata<'_>>, ParseError> {
        let members = self.changes.metadata()?;
        check_op_spans(&members)?;
        Ok(members)
    }

    /// The ops, leaving the bundle without any until they are put back.
    pub(crate) fn take_ops(&mut self) -> Result<OpColumns, ParseError> {
        let ops = &self.ops.cols;
        check_op_count(&self.changes, ops.id_actor.len(), ops.succ_actor.len())?;
        Ok(std::mem::take(&mut self.ops))
    }

    pub(crate) fn put_ops(&mut self, ops: OpColumns) {
        self.ops = ops;
    }
}

impl OpColumns {
    pub(super) fn hints(&self) -> impl Iterator<Item = Option<i64>> + '_ {
        let at = wire::OP_COLS.iter().position(|c| c.name == OpCol::Hint);
        let bytes = &self.wire[self.ranges[at.expect("a column of ops")].clone()];
        hexane::DeltaDecoder::<Option<i64>>::new(bytes)
    }

    /// Whether all but the hints are the same.
    pub(super) fn is_like(&self, other: &OpColumns) -> bool {
        let mut ranges = wire::OP_COLS.iter().zip(&self.ranges).zip(&other.ranges);
        ranges.all(|((col, ours), theirs)| {
            col.name == OpCol::Hint || self.wire[ours.clone()] == other.wire[theirs.clone()]
        })
    }

    pub(super) fn preds(&self) -> impl Iterator<Item = Result<Vec<OpId>, ParseError>> + '_ {
        let mut ids = self.preds.actor.iter().zip(self.preds.ctr.iter());
        self.preds.count.iter().map(move |count| {
            let ids = ids.by_ref().take(count.value as usize);
            ids.map(|(actor, ctr)| Ok(OpId::try_load(Some(actor), Some(ctr.into()))?))
                .collect()
        })
    }

    /// Check the ops against `doc`, whose ops `clock_before` covers exactly
    /// and which knows the bundle's actors by the indexes in `actors`. `None`
    /// if there are none.
    pub(crate) fn place(
        self,
        actors: &[usize],
        doc: &OpSet,
        clock_before: &Clock,
        mask: Option<&Clock>,
    ) -> Result<Option<ResolvedBatch>, AutomergeError> {
        let OpColumns {
            mut cols,
            wire,
            ranges,
            ..
        } = self;
        if cols.id_actor.len() == 0 {
            return Ok(None);
        }
        let is_moved = actors.iter().enumerate().any(|(i, actor)| i != *actor);
        if is_moved {
            cols.remap_actors(&|actor| ActorIdx::from(actors[usize::from(actor)]));
        }
        let frag = OpSet::fragment_from_columns(cols, doc, mask)
            .map_err(|_| AutomergeError::InvalidChange("an op holds an unreadable value"))?;
        let columns = std::iter::zip(&wire::OP_COLS, ranges)
            .map(|(col, range)| RawColumn::new(col.name.spec(), range))
            .collect();
        let placed = PlacedBatch::place(
            frag,
            (&columns, &wire),
            is_moved.then_some(actors),
            doc,
            clock_before,
            mask,
        )?;
        Ok(Some(ResolvedBatch::Merge(Box::new(placed))))
    }
}

impl BundleNext {
    /// The document whose whole history this is, every hash the bundle names
    /// having been checked.
    ///
    /// Panics if the members depend on changes outside the bundle.
    pub(crate) fn reconstruct(
        self,
        text_encoding: TextEncoding,
        write_frontier: HashMap<Author<'static>, Vec<ChangeHash>>,
    ) -> Result<Automerge, ReconstructError> {
        assert!(self.is_closed(), "not the whole of a history");
        let OpColumns { cols, preds, .. } = self.ops;
        if !preds.ctr.is_empty() {
            return Err(ParseError::Invalid("a predecessor that is not a member").into());
        }
        let actors = ActorList::from_stored(self.actors).into_table()?;
        let ops = OpSet::from_columns(cols, actors, text_encoding);
        let mut rows = RowCheck::new();
        let collector = collect(&self.changes, &ops, &preds, true, |op| rows.check(op))?;
        rows.finish()?;
        self.changes.check_actor_chains(ops.actors.len())?;
        let changes = collector.collect_hashes()?;
        check_hashes(&self.named, |i| changes.hashes[i])?;
        let columns = self.changes.into_graph_columns()?;
        let graph = ChangeGraphCols::from_columns(columns, changes.heads.clone(), &ops.actors)?;
        assemble(ops, graph, changes, write_frontier)
    }

    /// The document [`Self::reconstruct`] gives, but without checking that
    /// the hashes are those of the changes. `None` if the bundle leaves out a
    /// hash the document needs, as small ones do, or lists an actor that has
    /// no member.
    ///
    /// Panics if the members depend on changes outside the bundle.
    pub(crate) fn open_unchecked<H: HashRetention>(
        self,
        text_encoding: TextEncoding,
    ) -> Result<Option<crate::automerge::Automerge<H>>, ReconstructError> {
        assert!(self.is_closed(), "not the whole of a history");
        let OpColumns { cols, preds, .. } = self.ops;
        if !preds.ctr.is_empty() {
            return Err(ParseError::Invalid("a predecessor that is not a member").into());
        }
        let actors = ActorList::from_stored(self.actors).into_table()?;
        let mut authors = Authors::new(&actors);
        let mut ops = OpSet::from_columns(cols, actors.clone(), text_encoding);
        check_op_count(&self.changes, ops.len(), ops.succ_entries())?;
        let num_ops = self.changes.num_ops.clone();
        let columns = self.changes.into_graph_columns()?;
        let graph = ChangeGraphCols::from_columns(columns, BTreeSet::new(), &actors)?
            .finalize_named::<H>(num_ops, &self.named, &actors, &mut authors)?;
        if graph.lacks_needed_hashes() || graph.has_unused_actor() {
            return Ok(None);
        }

        let indexes = ops.build_indexes()?;
        if !indexes.obj_info.is_acyclic() {
            return Err(ParseError::Invalid("an object inside itself").into());
        }
        ops.set_indexes(indexes);
        let write_frontier = HashMap::new();
        let document = crate::automerge::Automerge::from_parts(ops, graph, authors, write_frontier);
        Ok(Some(document))
    }
}

fn check_hashes(
    named: &[(usize, ChangeHash)],
    hash: impl Fn(usize) -> ChangeHash,
) -> Result<(), ParseError> {
    match named.iter().all(|(i, h)| hash(*i) == *h) {
        true => Ok(()),
        false => Err(ParseError::Invalid("a named hash is not its member's")),
    }
}

#[cfg(test)]
impl OpColumns {
    pub(crate) fn shift_preds_for_test(&mut self) {
        let at = |col| wire::OP_COLS.iter().position(|c| c.name == col).unwrap();
        let mut columns: Vec<_> = self
            .ranges
            .iter()
            .map(|r| self.wire[r.clone()].to_vec())
            .collect();
        let preds: hexane::DeltaColumn<i64> =
            self.preds.ctr.iter().map(|c| i64::from(c) + 100).collect();
        columns[at(OpCol::PredCtr)] = preds.save();
        *self = Self::load(self.cols.id_actor.len(), columns.concat(), usize::MAX).unwrap();
    }
}

/// `doc` saved and loaded again without checking its hashes.
#[cfg(test)]
pub(crate) fn reopen_unchecked(doc: &crate::next::Automerge) -> crate::next::Automerge {
    use crate::storage::{parse::Input, Chunk};
    let bytes = doc.save();
    let (_, Chunk::BundleNext(mut bundle)) = Chunk::parse(Input::new(&bytes)).unwrap() else {
        panic!("expected a bundle");
    };
    let graph = &doc.change_graph;
    let members = graph.members(graph.nodes_within(&graph.current_seq_clock()));
    // a small document's save would leave some out
    let named = members.named(false).into_iter();
    bundle.named = named.map(|(i, n)| (i, graph.hash(n))).collect();
    let opened = bundle.open_unchecked(doc.text_encoding()).unwrap();
    opened.expect("every needed hash is named")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Members given as their actor and deps.
    fn chains(members: &[(u32, &[i64])]) -> Result<(), String> {
        let columns = ChangeColumns {
            actor: members.iter().map(|(actor, _)| ActorIdx(*actor)).collect(),
            dep_count: members.iter().map(|(_, deps)| deps.len() as u32).collect(),
            deps: members
                .iter()
                .flat_map(|(_, deps)| *deps)
                .copied()
                .collect(),
            ..Default::default()
        };
        columns.check_actor_chains(3).map_err(|e| e.to_string())
    }

    #[test]
    fn a_member_must_have_its_actors_previous_one_in_its_history() {
        assert_eq!(chains(&[(0, &[]), (1, &[]), (0, &[0]), (1, &[1])]), Ok(()));
        // through another actor's, and past one that leads elsewhere
        let merged: &[(u32, &[i64])] = &[
            (0, &[]),
            (1, &[]),
            (2, &[0, 1]),
            (1, &[2]),
            (2, &[2]),
            (0, &[3, 4]),
        ];
        assert_eq!(chains(merged), Ok(()));

        let skips = Err("a member skips its actor's last".to_string());
        assert_eq!(chains(&[(1, &[]), (0, &[0]), (0, &[])]), skips);
        assert_eq!(chains(&[(1, &[]), (0, &[0]), (0, &[0])]), skips);
        assert_eq!(
            chains(&[(0, &[]), (0, &[0]), (1, &[0]), (1, &[2]), (0, &[3])]),
            skips
        );
    }
}
