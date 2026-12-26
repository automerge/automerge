use crate::hash_retention::HashRetention;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::marker::PhantomData;
use std::mem::size_of;
use std::num::NonZero;
use std::ops::Range;

use super::super::types::{Action, ActorIdx};
use super::super::ValueMeta;
use super::{length_prefixed_bytes, shift_range};
use super::{ActorMapper, ChangeOpsColumns};

use crate::actor::ActorTable;
use crate::author::Authors;
use crate::change_graph::{ChangeGraph, ChangeGraphCols, NodeIdx};
use crate::error::AutomergeError;
use crate::op_set2::change::{write_change_ops, GetHash};
use crate::op_set2::op_set::MarkOrderValidator;
use crate::storage::bundle::BundleChange;
use crate::storage::change::{Change as StoredChange, Verified};
use crate::storage::load::change_collector::Error;
use crate::storage::{hash_parts, ChunkType, Header};
use crate::{
    change::Change,
    op_set2::{ChangeMetadata, KeyRef, Op, OpBuilder, OpSet, ReadOpError},
    types::{ActorId, ChangeHash, ObjId, OpId, SmallHashMap},
};

#[derive(Debug, thiserror::Error)]
#[error("out of memory")]
pub(crate) struct OutOfMemory;

pub(crate) struct ChangeCollector<'a> {
    mapper: ActorMapper<'a>,
    changes: Vec<BuildChangeMetadata<'a>>,
    pub(crate) builders: Vec<ChangeBuilder<'a>>,
    last: Option<(ObjId, KeyRef<'a>)>,
    preds: SmallHashMap<OpId, Vec<OpId>>,
    hashing: Option<Box<HashCursor>>,
    error: Option<Error>,
    ops_added: u64,
}

#[derive(Clone, PartialEq, Debug)]
pub(crate) struct BuildChangeMetadata<'a> {
    pub(crate) actor: usize,
    pub(crate) seq: u64,
    pub(crate) max_op: u64,
    pub(crate) timestamp: i64,
    pub(crate) message: Option<Cow<'a, str>>,
    pub(crate) deps: Vec<u64>,
    pub(crate) extra: Cow<'a, [u8]>,
    pub(crate) start_op: u64,
    pub(crate) builder: usize,
}

impl BuildChangeMetadata<'_> {
    pub(crate) fn num_ops(&self) -> usize {
        (1 + self.max_op - self.start_op) as usize
    }

    pub(crate) fn message_str(&self) -> &str {
        self.message.as_deref().unwrap_or_default()
    }
}

#[derive(Debug)]
pub(crate) struct ChangeBuilder<'a> {
    actor: usize,
    seq: u64,
    change: usize,
    start_op: u64,
    num_ops: u64,
    received: u64,
    encoder: OpEncoderStrategy<'a>,
}

#[derive(Debug, Default)]
enum OpEncoderStrategy<'a> {
    #[default]
    Unstarted,
    Ops(VecEncoder<'a>),
    Enc(Box<ProgressiveEncoder<'a>>),
    /// The encoding of a change after its dependency hashes, and its op count.
    Tail(Box<[u8]>, u64),
}

impl<'a> OpEncoderStrategy<'a> {
    fn new(num_ops: usize) -> Self {
        let ops_size = num_ops * size_of::<Option<OpBuilder<'_>>>();
        let enc_size = size_of::<ProgressiveEncoder<'_>>();
        if ops_size > enc_size {
            Self::Enc(Box::default())
        } else {
            Self::Ops(VecEncoder::new(num_ops as u64))
        }
    }

    fn try_new(num_ops: usize) -> Result<Self, OutOfMemory> {
        if CAN_OOM {
            // VecEncoder is not ideal for large changes
            // but allocates all its memory up front which allows us to
            // detect OOM errors
            Ok(Self::Ops(VecEncoder::try_new(num_ops as u64)?))
        } else {
            Ok(Self::new(num_ops))
        }
    }

    fn add(&mut self, index: usize, op: OpBuilder<'a>) -> Result<(), Error> {
        match self {
            Self::Ops(v) => v.add(index, op),
            Self::Enc(e) => e.add(index, op),
            Self::Unstarted => return Err(Error::InvalidState),
            Self::Tail(..) => return Err(Error::DuplicateOp),
        }
        Ok(())
    }

    fn is_complete(&self, num_ops: u64) -> bool {
        match self {
            Self::Ops(v) => v.data.iter().all(Option::is_some),
            Self::Enc(e) => e.len as u64 == num_ops && e.stray.is_empty(),
            Self::Unstarted => num_ops == 0,
            Self::Tail(_, len) => *len == num_ops,
        }
    }

    fn into_tail(
        self,
        change: &BuildChangeMetadata<'_>,
        mapper: &mut ActorMapper<'_>,
        mut data: Vec<u8>,
    ) -> Result<ChangeTail, Error> {
        mapper.reset();
        let cols = match self {
            Self::Ops(mut v) => v.finish(change, mapper)?,
            Self::Enc(e) => e.finish(change, mapper),
            Self::Unstarted | Self::Tail(..) => return Err(Error::InvalidState),
        };
        let start_op = cols.start_op.unwrap_or(change.max_op + 1);

        data.reserve(cols.data.len() + change.extra.len() + 64);

        length_prefixed_bytes(&cols.actor, &mut data);

        leb128::write::unsigned(&mut data, change.seq).unwrap();
        leb128::write::unsigned(&mut data, start_op).unwrap();
        leb128::write::signed(&mut data, change.timestamp).unwrap();

        length_prefixed_bytes(change.message_str(), &mut data);

        leb128::write::unsigned(&mut data, cols.other_actors.len() as u64).unwrap();

        for actor in cols.other_actors.iter() {
            length_prefixed_bytes(actor, &mut data);
        }

        cols.meta.raw_columns().write(&mut data);

        let ops_data_start = data.len();
        let ops_data = ops_data_start..(ops_data_start + cols.data.len());

        data.extend(cols.data);
        let extra_bytes = data.len()..(data.len() + change.extra.len());
        data.extend(change.extra.as_ref());

        Ok(ChangeTail {
            data,
            actor: cols.actor,
            other_actors: cols.other_actors,
            start_op,
            ops_meta: cols.meta,
            ops_data,
            extra_bytes,
            num_ops: cols.num_ops,
        })
    }
}

/// What of a change can be written before its dependency hashes are known.
struct ChangeTail {
    data: Vec<u8>,
    actor: ActorId,
    other_actors: Vec<ActorId>,
    start_op: u64,
    ops_meta: crate::storage::change::ChangeOpsColumns,
    ops_data: Range<usize>,
    extra_bytes: Range<usize>,
    num_ops: u64,
}

impl ChangeTail {
    fn into_change(
        self,
        change: &BuildChangeMetadata<'_>,
        deps: Vec<ChangeHash>,
    ) -> StoredChange<'static, Verified> {
        let header = Header::new(ChunkType::Change, &self.data);

        let mut bytes = Vec::with_capacity(header.len() + self.data.len());
        header.write(&mut bytes);
        bytes.extend(self.data);

        let ops_data = shift_range(self.ops_data, header.len());
        let extra_bytes = shift_range(self.extra_bytes, header.len());

        StoredChange {
            bytes: Cow::Owned(bytes),
            header,
            dependencies: deps,
            actor: self.actor,
            other_actors: self.other_actors,
            seq: change.seq,
            start_op: NonZero::new(self.start_op).unwrap(),
            timestamp: change.timestamp,
            message: change.message.as_ref().map(|s| s.to_string()),
            ops_meta: self.ops_meta,
            ops_data,
            extra_bytes,
            num_ops: self.num_ops as usize,
            _phantom: PhantomData,
        }
    }
}

fn deps_prefix(
    change: &BuildChangeMetadata<'_>,
    graph: &impl GetHash,
) -> Result<(Vec<u8>, Vec<ChangeHash>), Error> {
    let deps: Vec<_> = change
        .deps
        .iter()
        .map(|i| graph.get_hash(*i as usize).ok_or(Error::ChangesOutOfOrder))
        .collect::<Result<_, _>>()?;
    let mut data = Vec::with_capacity(1 + deps.len() * 32);
    leb128::write::unsigned(&mut data, deps.len() as u64).unwrap();
    for hash in &deps {
        data.extend_from_slice(hash.as_bytes());
    }
    Ok((data, deps))
}

#[derive(Clone, Debug, Default)]
pub(crate) struct VecEncoder<'a> {
    data: Vec<Option<OpBuilder<'a>>>,
    has_duplicate: bool,
}

impl<'a> VecEncoder<'a> {
    fn new(num_ops: u64) -> Self {
        Self {
            data: vec![None; num_ops as usize],
            has_duplicate: false,
        }
    }

    fn try_new(num_ops: u64) -> Result<Self, OutOfMemory> {
        let num_ops = num_ops as usize;
        let mut data = Vec::new();
        data.try_reserve(num_ops).map_err(|_| OutOfMemory)?;
        data.extend(std::iter::repeat_n(None, num_ops));
        Ok(Self {
            data,
            has_duplicate: false,
        })
    }

    fn add(&mut self, index: usize, op: OpBuilder<'a>) {
        self.has_duplicate |= self.data[index].replace(op).is_some();
    }

    fn finish(
        &mut self,
        change: &BuildChangeMetadata<'_>,
        mapper: &mut ActorMapper<'_>,
    ) -> Result<ChangeCols, Error> {
        if self.has_duplicate {
            return Err(Error::DuplicateOp);
        }
        let start_pos = self.data.iter().position(|op| op.is_some()).unwrap_or(0);
        let ops = &self.data[start_pos..];
        if ops.iter().any(|o| o.is_none()) {
            return Err(Error::MissingOps);
        }

        if let Some(Some(last)) = ops.last() {
            assert_eq!(last.id.counter(), change.max_op);
        }

        let mut data = vec![];
        let meta = write_change_ops(ops, change.actor, &mut data, mapper);
        let actor = mapper.actors[change.actor].clone();
        let other_actors = mapper.iter().collect();

        Ok(ChangeCols {
            actor,
            other_actors,
            start_op: ops
                .first()
                .and_then(|op| op.as_ref())
                .map(|op| op.id.counter()),
            num_ops: ops.len() as u64,
            data,
            meta,
        })
    }
}

#[derive(Debug, Default)]
pub(crate) struct ProgressiveEncoder<'a> {
    pub(crate) len: usize,
    pub(crate) start_op: Option<u64>,
    actors: Vec<bool>,
    /// slot `i` holds op `len + i`; grown only while at least half full
    window: VecDeque<Option<OpBuilder<'a>>>,
    window_filled: usize,
    /// ops past the window, boxed so rebalancing moves pointers
    sparse: BTreeMap<usize, Box<OpBuilder<'a>>>,
    /// ops before `len`, from a malformed document; kept so its hash fails
    stray: Vec<OpBuilder<'a>>,
    obj_actor: hexane::Encoder<'a, Option<ActorIdx>>,
    obj_ctr: hexane::Encoder<'a, Option<u64>>,
    key_actor: hexane::Encoder<'a, Option<ActorIdx>>,
    key_ctr: hexane::DeltaEncoder<'a, Option<i64>>,
    key_str: hexane::Encoder<'a, Option<String>>,
    insert: hexane::Encoder<'a, bool>,
    action: hexane::Encoder<'a, Action>,
    value_meta: hexane::Encoder<'a, ValueMeta>,
    value: Vec<u8>,
    pred_count: hexane::Encoder<'a, u64>,
    pred_actor: hexane::Encoder<'a, ActorIdx>,
    pred_ctr: hexane::DeltaEncoder<'a, i64>,
    expand: hexane::Encoder<'a, bool>,
    mark_name: hexane::Encoder<'a, Option<String>>,
}

impl<'a> ProgressiveEncoder<'a> {
    fn process_actor(&mut self, actor: usize) {
        if actor >= self.actors.len() {
            self.actors.resize(actor + 1, false);
        }
        self.actors[actor] = true;
    }
    fn process_op(&mut self, op: &OpBuilder<'a>) {
        if let Some(actor) = op.obj.actor() {
            self.process_actor(usize::from(actor));
        }
        if let Some(actor) = op.key.actor() {
            self.process_actor(usize::from(actor));
        }
        for id in &op.pred {
            self.process_actor(id.actor());
        }
    }

    fn add(&mut self, index: usize, op: OpBuilder<'a>) {
        self.process_op(&op);
        let Some(slot) = index.checked_sub(self.len) else {
            self.stray.push(op);
            return;
        };
        if slot == 0 {
            self.window.pop_front();
            self.append(op);
            self.len += 1;
            while let Some(op) = self.next_queued() {
                self.append(op);
                self.len += 1;
            }
        } else if slot < self.window.len() {
            self.window[slot] = Some(op);
            self.window_filled += 1;
        } else if slot < 2 * (self.window_filled + 1) + 64 {
            self.window.resize_with(slot + 1, || None);
            self.window[slot] = Some(op);
            self.window_filled += 1;
            self.absorb_sparse();
        } else {
            self.sparse.insert(index, Box::new(op));
            let span = index + 1 - self.len;
            if 2 * (self.window_filled + self.sparse.len()) >= span {
                self.window.resize_with(span, || None);
                self.absorb_sparse();
            }
        }
    }

    fn absorb_sparse(&mut self) {
        let end = self.len + self.window.len();
        let beyond = self.sparse.split_off(&end);
        for (i, op) in std::mem::replace(&mut self.sparse, beyond) {
            self.window[i - self.len] = Some(*op);
            self.window_filled += 1;
        }
    }

    fn next_queued(&mut self) -> Option<OpBuilder<'a>> {
        match self.window.front() {
            Some(Some(_)) => {
                self.window_filled -= 1;
                self.window.pop_front().flatten()
            }
            Some(None) => None,
            None => self.sparse.remove(&self.len).map(|op| *op),
        }
    }

    fn append(&mut self, op: OpBuilder<'a>) {
        if self.start_op.is_none() {
            self.start_op = Some(op.id.counter());
        }
        self.obj_actor.append(op.obj.actor());
        self.obj_ctr.append(op.obj.counter());
        self.key_actor.append(op.key.actor());
        self.key_ctr.append(op.key.icounter());
        self.key_str
            .append_owned(op.key.key_str().map(|s| s.into_owned()));
        self.insert.append(op.insert);
        self.action.append(op.action);
        self.value_meta.append(op.value.meta());
        if let Some(bytes) = op.value.as_raw() {
            self.value.extend(&*bytes);
        }
        self.pred_count.append(op.pred.len() as u64);
        for id in op.pred {
            self.pred_actor.append(id.actoridx());
            self.pred_ctr.append(id.icounter());
        }
        self.expand.append(op.expand);
        self.mark_name
            .append_owned(op.mark_name.map(|s| s.into_owned()));
    }

    fn flush(&mut self) {
        let window = std::mem::take(&mut self.window);
        let sparse = std::mem::take(&mut self.sparse);
        let stray = std::mem::take(&mut self.stray);
        self.window_filled = 0;
        for op in window
            .into_iter()
            .flatten()
            .chain(sparse.into_values().map(|op| *op))
            .chain(stray)
        {
            self.append(op);
            self.len += 1;
        }
    }

    pub(crate) fn build_mapping(
        &mut self,
        default: usize,
        m: &mut ActorMapper<'_>,
    ) -> Vec<Option<ActorIdx>> {
        m.other_actors.truncate(0);
        let mut seen_index = 1;
        if default >= self.actors.len() {
            self.actors.resize(default + 1, false);
        }
        let mut mapping = vec![None; self.actors.len()];

        self.actors[default] = false;
        mapping[default] = Some(ActorIdx(0));

        for (index, seen) in self.actors.iter().enumerate() {
            if *seen {
                m.other_actors.push(index);
                mapping[index] = Some(ActorIdx(seen_index));
                seen_index += 1;
            }
        }

        mapping
    }

    pub(crate) fn save_to(
        mut self,
        actor: usize,
        data: &mut Vec<u8>,
        mapper: &mut ActorMapper<'_>,
    ) -> ChangeOpsColumns {
        let mapper = self.build_mapping(actor, mapper);

        let remap_opt = |actor: Option<ActorIdx>| actor.map(|a| mapper[usize::from(a)].unwrap());
        let remap = |a: ActorIdx| mapper[usize::from(a)].unwrap();

        let obj_actor = self
            .obj_actor
            .save_to_unless_and_remap(data, None, &remap_opt);
        let obj_ctr = self.obj_ctr.save_to_unless(data, None);
        let key_actor = self
            .key_actor
            .save_to_unless_and_remap(data, None, &remap_opt);
        let key_ctr = self.key_ctr.save_to_unless(data, None);
        let key_str = self.key_str.save_to_unless(data, None);
        let insert = self.insert.save_to(data);
        let action = self.action.save_to(data);
        let value_meta = self.value_meta.save_to(data);
        let value = {
            let start = data.len();
            data.extend(self.value);
            start..data.len()
        };
        let pred_count = self.pred_count.save_to(data);
        let pred_actor = self.pred_actor.save_to_and_remap(data, &remap);
        let pred_ctr = self.pred_ctr.save_to(data);
        let expand = self.expand.save_to_unless(data, false);
        let mark_name = self.mark_name.save_to_unless(data, None);

        ChangeOpsColumns {
            obj_actor,
            obj_ctr,
            key_actor,
            key_ctr,
            key_str,
            insert,
            action,
            value_meta,
            value,
            pred_count,
            pred_actor,
            pred_ctr,
            expand,
            mark_name,
        }
    }

    fn finish(
        mut self,
        change: &BuildChangeMetadata<'_>,
        mapper: &mut ActorMapper<'_>,
    ) -> ChangeCols {
        self.flush();

        let mut data = vec![];
        let num_ops = self.len as u64;
        let start_op = self.start_op;
        let meta = self.save_to(change.actor, &mut data, mapper).into();
        let actor = mapper.actors[change.actor].clone();
        let other_actors = mapper.iter().collect();

        ChangeCols {
            actor,
            other_actors,
            start_op,
            num_ops,
            data,
            meta,
        }
    }
}

impl<'a> ChangeBuilder<'a> {
    fn new(change: usize, meta: &BuildChangeMetadata<'_>) -> Self {
        ChangeBuilder {
            actor: meta.actor,
            seq: meta.seq,
            change,
            start_op: meta.start_op,
            num_ops: meta.num_ops() as u64,
            received: 0,
            encoder: OpEncoderStrategy::Unstarted,
        }
    }

    fn max_op(&self) -> u64 {
        self.start_op + self.num_ops - 1
    }

    fn start(&mut self) -> Result<(), Error> {
        if matches!(self.encoder, OpEncoderStrategy::Unstarted) {
            if self.received > 0 {
                // hashed already, with an op for each of its ids
                return Err(Error::DuplicateOp);
            }
            self.encoder = OpEncoderStrategy::try_new(self.num_ops as usize)?;
        }
        Ok(())
    }

    /// Whether `op` was the change's last.
    fn add(&mut self, op: OpBuilder<'a>) -> Result<bool, Error> {
        self.start()?;
        let index = (op.id.counter() - self.start_op) as usize;
        self.encoder.add(index, op)?;
        self.received += 1;
        Ok(self.received == self.num_ops)
    }

    fn take_tail(
        &mut self,
        change: &BuildChangeMetadata<'_>,
        mapper: &mut ActorMapper<'_>,
        prefix: Vec<u8>,
    ) -> Result<ChangeTail, Error> {
        self.start()?;
        std::mem::take(&mut self.encoder).into_tail(change, mapper, prefix)
    }

    fn finish(
        &mut self,
        change: &BuildChangeMetadata<'_>,
        graph: &impl GetHash,
        mapper: &mut ActorMapper<'_>,
    ) -> Result<StoredChange<'static, Verified>, Error> {
        let (prefix, deps) = deps_prefix(change, graph)?;
        let tail = self.take_tail(change, mapper, prefix)?;
        Ok(tail.into_change(change, deps))
    }
}

struct HashCursor {
    order: OrderCheck,
    /// whether changes must have every op their metadata says they have
    exact: bool,
    collected: CollectedHashes,
}

#[derive(Default)]
pub(crate) struct CollectedHashes {
    pub(crate) hashes: Vec<ChangeHash>,
    pub(crate) num_ops: Vec<u64>,
    pub(crate) heads: BTreeSet<ChangeHash>,
}

impl HashCursor {
    // Inlined, it slows the loop over the ops.
    #[inline(never)]
    fn hash(
        &mut self,
        change: &BuildChangeMetadata<'_>,
        builder: &mut ChangeBuilder<'_>,
        mapper: &mut ActorMapper<'_>,
    ) -> Result<(), Error> {
        self.order.check(change)?;
        self.check_complete(builder)?;
        let collected = &mut self.collected;
        let (prefix, deps) = deps_prefix(change, &collected.hashes)?;
        let (hash, num_ops) = match &builder.encoder {
            OpEncoderStrategy::Tail(tail, num_ops) => {
                let hash = hash_parts(ChunkType::Change, &[&prefix[..], tail]);
                let num_ops = *num_ops;
                builder.encoder = OpEncoderStrategy::Unstarted;
                (hash, num_ops)
            }
            _ => {
                let tail = builder.take_tail(change, mapper, prefix)?;
                (hash_parts(ChunkType::Change, &[&tail.data]), tail.num_ops)
            }
        };
        for dep in &deps {
            collected.heads.remove(dep);
        }
        collected.heads.insert(hash);
        collected.hashes.push(hash);
        collected.num_ops.push(num_ops);
        Ok(())
    }

    fn encode_early(
        &self,
        change: &BuildChangeMetadata<'_>,
        builder: &mut ChangeBuilder<'_>,
        mapper: &mut ActorMapper<'_>,
    ) -> Result<(), Error> {
        // the few ops of a small one take less than its encoding
        if matches!(builder.encoder, OpEncoderStrategy::Enc(_)) {
            self.check_complete(builder)?;
            let tail = builder.take_tail(change, mapper, Vec::new())?;
            builder.encoder = OpEncoderStrategy::Tail(tail.data.into(), tail.num_ops);
        }
        Ok(())
    }

    fn check_complete(&self, builder: &ChangeBuilder<'_>) -> Result<(), Error> {
        if self.exact && !builder.encoder.is_complete(builder.num_ops) {
            return Err(Error::MissingOps);
        }
        Ok(())
    }
}

struct OrderCheck {
    max_ops: Vec<u64>,
    seq: Vec<u64>,
}

impl OrderCheck {
    fn new(num_actors: usize) -> Self {
        OrderCheck {
            max_ops: vec![0; num_actors],
            seq: vec![0; num_actors],
        }
    }

    fn check(&mut self, change: &BuildChangeMetadata<'_>) -> Result<(), Error> {
        let actor = change.actor;
        let seq = self.seq.get_mut(actor).ok_or(Error::MissingActor)?;
        *seq += 1;
        if *seq != change.seq {
            return Err(Error::ChangesOutOfOrder);
        }
        if change.start_op == 0 || change.max_op < self.max_ops[actor] {
            return Err(Error::IncorrectMaxOp);
        }
        self.max_ops[actor] = change.max_op;
        Ok(())
    }
}

impl<'a> ChangeCollector<'a> {
    pub(crate) fn try_new(
        change_cols: &'a ChangeGraphCols,
        op_set: &'a OpSet,
    ) -> Result<ChangeCollector<'a>, OutOfMemory> {
        let mut meta = Vec::new();
        meta.try_reserve(change_cols.len())
            .map_err(|_| OutOfMemory)?;
        for c in change_cols.iter() {
            meta.push(c);
        }
        ChangeCollector::try_from_change_meta(meta, &op_set.actors)
    }

    pub(crate) fn process_ops(
        &mut self,
        op_set: &'a OpSet,
        mark_order: &mut MarkOrderValidator,
    ) -> Result<(), ReadOpError> {
        self.process_ops_with(op_set, |op, _| {
            mark_order.process_op(op);
            Ok(())
        })
    }

    /// Calls `visit` with each op before adding it. `visit` may push preds that
    /// the op set's successors don't show.
    pub(crate) fn process_ops_with<E: From<ReadOpError>>(
        &mut self,
        op_set: &'a OpSet,
        mut visit: impl FnMut(&Op<'a>, &mut Vec<OpId>) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut iter = op_set.iter();
        let mut other_preds = Vec::new();

        while let Some(op) = iter.try_next()? {
            let op_id = op.id;
            let op_succ = op.succ();

            visit(&op, &mut other_preds)?;
            self.process_op_with(op, &mut other_preds);

            for id in op_succ {
                self.process_succ(op_id, id);
            }
        }
        Ok(())
    }

    /// Each op once.
    pub(crate) fn has_every_op(&mut self) -> bool {
        self.flush_deletes();
        self.advance(true);
        let claimed = self.changes.iter().map(|c| c.num_ops() as u64).sum::<u64>();
        let is_complete = |b: &ChangeBuilder<'_>| b.encoder.is_complete(b.num_ops);
        claimed == self.ops_added
            && match self.hashing {
                Some(_) => !matches!(self.error, Some(Error::MissingOps | Error::DuplicateOp)),
                None => self.builders.iter().all(is_complete),
            }
    }

    pub(crate) fn from_bundle_changes(
        changes: Vec<BundleChange<'a>>,
        actors: &'a ActorTable,
    ) -> ChangeCollector<'a> {
        let changes = changes.into_iter().map(|c| c.into()).collect();
        Self::from_change_meta(changes, actors)
    }

    pub(crate) fn try_from_change_meta(
        mut changes: Vec<BuildChangeMetadata<'a>>,
        actors: &'a ActorTable,
    ) -> Result<ChangeCollector<'a>, OutOfMemory> {
        let mut builders = Vec::new();
        builders
            .try_reserve(changes.len())
            .map_err(|_| OutOfMemory)?;
        for (index, e) in changes.iter().enumerate() {
            builders.push(ChangeBuilder::new(index, e));
        }

        builders.sort_unstable_by(|a, b| a.actor.cmp(&b.actor).then(a.seq.cmp(&b.seq)));

        let mapper = ActorMapper::new(actors);

        builders
            .iter()
            .enumerate()
            .for_each(|(index, b)| changes[b.change].builder = index);

        Ok(ChangeCollector {
            mapper,
            changes,
            builders,
            last: None,
            preds: SmallHashMap::default(),
            hashing: None,
            error: None,
            ops_added: 0,
        })
    }

    /// If `exact`, a change that lacks some of its ops is an error.
    pub(crate) fn hashing(mut self, exact: bool) -> Self {
        self.hashing = Some(Box::new(HashCursor {
            order: OrderCheck::new(self.mapper.actors.len()),
            exact,
            collected: CollectedHashes::default(),
        }));
        self.advance(false);
        self
    }

    pub(crate) fn from_change_meta(
        changes: Vec<BuildChangeMetadata<'a>>,
        actors: &'a ActorTable,
    ) -> ChangeCollector<'a> {
        Self::try_from_change_meta(changes, actors).unwrap()
    }

    pub(crate) fn exclude_hashes<H: HashRetention>(
        op_set: &'a OpSet,
        change_graph: &'a ChangeGraph<H>,
        have_deps: &[ChangeHash],
    ) -> Vec<Change> {
        let changes = change_graph.get_build_metadata_clock(have_deps);
        Self::from_build_meta(op_set, change_graph, changes)
    }

    #[inline(never)]
    pub(crate) fn describe(
        op_set: &'a OpSet,
        authors: &'a Authors,
        changes: Vec<BuildChangeMetadata<'a>>,
        hash: &dyn Fn(NodeIdx) -> ChangeHash,
    ) -> Vec<ChangeMetadata<'a>> {
        changes
            .into_iter()
            .map(|c| ChangeMetadata {
                actor: Cow::Borrowed(&op_set.actors[c.actor]),
                author: authors.get_author_for_actor(c.actor),
                seq: c.seq,
                start_op: c.start_op,
                max_op: c.max_op,
                timestamp: c.timestamp,
                message: c.message,
                deps: c.deps.iter().map(|n| hash(NodeIdx(*n as u32))).collect(),
                hash: hash(NodeIdx(c.builder as u32)),
                extra: c.extra,
            })
            .collect()
    }

    pub(crate) fn for_hashes<H: HashRetention, I>(
        op_set: &'a OpSet,
        change_graph: &'a ChangeGraph<H>,
        hashes: I,
    ) -> Result<Vec<Change>, AutomergeError>
    where
        I: IntoIterator<Item = ChangeHash>,
    {
        let changes = change_graph.get_build_metadata(hashes)?;
        Ok(Self::from_build_meta(op_set, change_graph, changes))
    }

    pub(crate) fn for_nodes<H: HashRetention>(
        op_set: &'a OpSet,
        change_graph: &'a ChangeGraph<H>,
        nodes: &BTreeSet<NodeIdx>,
    ) -> Vec<(NodeIdx, Change)> {
        if nodes.is_empty() {
            return Vec::new();
        }
        let all = change_graph.with_unhashed_ancestors(nodes.iter().copied());
        let metadata = change_graph.get_build_metadata_for_indexes(all.iter().copied());
        let changes = Self::from_build_meta_inner(op_set, change_graph, metadata);
        all.into_iter()
            .zip(changes)
            .filter(|(node, _)| nodes.contains(node))
            .collect()
    }

    #[inline(never)]
    fn from_build_meta<H: HashRetention>(
        op_set: &'a OpSet,
        change_graph: &'a ChangeGraph<H>,
        changes: Vec<BuildChangeMetadata<'a>>,
    ) -> Vec<Change> {
        let r1 = Self::from_build_meta_inner(op_set, change_graph, changes);
        #[cfg(debug_assertions)]
        {
            // Bundle::from_meta sorts changes by (start_op, actor) before
            // encoding columns, so the two paths produce the same set of
            // changes but not necessarily in the same order. Compare as sets
            // keyed by hash.
            let bundle_changes = crate::storage::Bundle::for_hashes(
                op_set,
                change_graph,
                r1.iter().map(|c| c.hash()),
            )
            .unwrap()
            .to_changes()
            .unwrap();
            let r1_hashes: std::collections::HashSet<_> = r1.iter().map(|c| c.hash()).collect();
            let bundle_hashes: std::collections::HashSet<_> =
                bundle_changes.iter().map(|c| c.hash()).collect();
            debug_assert_eq!(r1_hashes, bundle_hashes);
        }
        r1
    }

    fn from_build_meta_inner<H: HashRetention>(
        op_set: &'a OpSet,
        change_graph: &'a ChangeGraph<H>,
        changes: Vec<BuildChangeMetadata<'a>>,
    ) -> Vec<Change> {
        let min = changes
            .iter()
            .map(|c| c.start_op as usize)
            .min()
            .unwrap_or(0);
        let max = changes.iter().map(|c| c.max_op as usize).max().unwrap_or(0) + 1;

        let mut collector = Self::from_change_meta(changes, &op_set.actors);

        for op in op_set.iter_ctr_range(min..max) {
            let op_id = op.id;
            let op_succ = op.succ();
            collector.process_op(op);

            for id in op_succ {
                collector.process_succ(op_id, id);
            }
        }

        collector.finish(change_graph).unwrap()
    }

    pub(crate) fn process_succ(&mut self, op_id: OpId, succ_id: OpId) {
        self.preds.entry(succ_id).or_default().push(op_id);
    }

    pub(crate) fn process_op(&mut self, op: Op<'a>) {
        self.process_op_with(op, &mut Vec::new());
    }

    fn process_op_with(&mut self, op: Op<'a>, other_preds: &mut Vec<OpId>) {
        let next = Some((op.obj, op.elemid_or_key()));
        let flush = self.last != next;

        if flush {
            self.flush_deletes();
        }

        let mut pred = self.preds.remove(&op.id).unwrap_or_default();
        if !other_preds.is_empty() {
            pred.append(other_preds);
            pred.sort_unstable();
        }

        self.add(op.build(pred));

        if flush {
            self.last = next;
        }
    }

    pub(crate) fn add(&mut self, op: OpBuilder<'a>) {
        self.ops_added += 1;
        let Some(index) = self.builders_index(op.id) else {
            return;
        };
        match self.builders[index].add(op) {
            Ok(false) => {}
            Ok(true) => self.complete(index),
            Err(e) => self.fail(e),
        }
    }

    fn take_error(&mut self) -> Result<(), Error> {
        self.error.take().map_or(Ok(()), Err)
    }

    fn fail(&mut self, error: Error) {
        self.error.get_or_insert(error);
    }

    fn complete(&mut self, index: usize) {
        let Some(cursor) = &self.hashing else {
            return;
        };
        let builder = &mut self.builders[index];
        if builder.change == cursor.collected.hashes.len() {
            self.advance(false);
        } else {
            let change = &self.changes[builder.change];
            if let Err(e) = cursor.encode_early(change, builder, &mut self.mapper) {
                self.fail(e);
            }
        }
    }

    /// If `force`, hashes changes that still lack ops too.
    fn advance(&mut self, force: bool) {
        let Some(cursor) = &mut self.hashing else {
            return;
        };
        while self.error.is_none() {
            let Some(change) = self.changes.get(cursor.collected.hashes.len()) else {
                break;
            };
            let builder = &mut self.builders[change.builder];
            if !force && builder.received < builder.num_ops {
                break;
            }
            self.error = cursor.hash(change, builder, &mut self.mapper).err();
        }
    }

    pub(crate) fn builders_index(&self, id: OpId) -> Option<usize> {
        self.builders
            .binary_search_by(|builder| {
                builder
                    .actor
                    .cmp(&id.actor())
                    .then_with(|| match id.counter() {
                        c if c < builder.start_op => Ordering::Greater,
                        c if c > builder.max_op() => Ordering::Less,
                        _ => Ordering::Equal,
                    })
            })
            .ok()
    }

    pub(crate) fn flush_deletes(&mut self) {
        if let Some((obj, key)) = self.last.take() {
            if self.preds.is_empty() {
                return;
            }
            // Not drained: that takes time in proportion to the most it ever held.
            for (id, pred) in std::mem::take(&mut self.preds) {
                self.add(Op::del(id, obj, key.clone()).build(pred));
            }
        }
    }

    pub(crate) fn finish<H: HashRetention>(
        mut self,
        graph: &ChangeGraph<H>,
    ) -> Result<Vec<Change>, Error> {
        self.flush_deletes();
        self.take_error()?;

        let mut changes = Vec::with_capacity(self.changes.len());
        let mut hashes = GraphHashes {
            graph,
            freed: HashMap::new(),
        };

        for change in self.changes.into_iter() {
            let actor = change.actor;

            if actor >= self.mapper.actors.len() {
                return Err(Error::MissingActor);
            }

            let node = graph.node_at(actor, change.seq);
            let change =
                self.builders[change.builder].finish(&change, &hashes, &mut self.mapper)?;
            let change = Change::new(change);

            if let Some(node) = node.filter(|n| graph.index_to_hash(n.0 as usize).is_none()) {
                hashes.freed.insert(node.0 as usize, change.hash());
            }
            changes.push(change)
        }

        Ok(changes)
    }

    pub(crate) fn unbundle(mut self, deps: &[ChangeHash]) -> Result<Vec<Change>, Error> {
        self.take_error()?;
        let num_actors = self.mapper.actors.len();
        let num_changes = self.changes.len();
        let mut changes = Vec::with_capacity(num_changes);

        for change in self.changes.into_iter() {
            if change.actor >= num_actors {
                return Err(Error::MissingActor);
            }

            let all_deps = BundleDeps::new(num_changes, &changes, deps);
            let change =
                self.builders[change.builder].finish(&change, &all_deps, &mut self.mapper)?;

            changes.push(Change::from(change));
        }
        Ok(changes)
    }

    pub(crate) fn collect(mut self) -> Result<Vec<Change>, Error> {
        self.flush_deletes();
        self.take_error()?;

        let mut order = OrderCheck::new(self.mapper.actors.len());
        let mut changes = Vec::with_capacity(self.changes.len());
        for change in &self.changes {
            order.check(change)?;
            let built = self.builders[change.builder].finish(change, &changes, &mut self.mapper)?;
            changes.push(Change::from(built));
        }
        Ok(changes)
    }

    /// Like [`Self::collect`], but without holding the changes. Panics unless
    /// [`Self::hashing`] came before the ops.
    pub(crate) fn collect_hashes(mut self) -> Result<CollectedHashes, Error> {
        self.flush_deletes();
        self.advance(true);
        self.take_error()?;
        Ok(self.hashing.expect("the changes were hashed").collected)
    }
}

struct GraphHashes<'a, H: HashRetention> {
    graph: &'a ChangeGraph<H>,
    freed: HashMap<usize, ChangeHash>,
}

impl<H: HashRetention> GetHash for GraphHashes<'_, H> {
    fn get_hash(&self, index: usize) -> Option<ChangeHash> {
        self.graph
            .index_to_hash(index)
            .or_else(|| self.freed.get(&index).copied())
    }
}

struct BundleDeps<'a> {
    num_changes: usize,
    changes: &'a Vec<Change>,
    deps: &'a [ChangeHash],
}

impl<'a> BundleDeps<'a> {
    fn new(num_changes: usize, changes: &'a Vec<Change>, deps: &'a [ChangeHash]) -> Self {
        Self {
            num_changes,
            changes,
            deps,
        }
    }
}

impl GetHash for BundleDeps<'_> {
    fn get_hash(&self, index: usize) -> Option<ChangeHash> {
        if index >= self.num_changes {
            self.deps.get(index - self.num_changes).copied()
        } else {
            Some(self.changes.get(index)?.hash())
        }
    }
}

#[derive(Clone, PartialEq, Debug)]
pub(crate) struct ChangeCols {
    pub(crate) num_ops: u64,
    pub(crate) start_op: Option<u64>,
    pub(crate) meta: crate::storage::change::ChangeOpsColumns,
    pub(crate) actor: ActorId,
    pub(crate) other_actors: Vec<ActorId>,
    pub(crate) data: Vec<u8>,
}

#[cfg(all(feature = "wasm", target_family = "wasm"))]
const CAN_OOM: bool = true;

#[cfg(not(all(feature = "wasm", target_family = "wasm")))]
const CAN_OOM: bool = false;
