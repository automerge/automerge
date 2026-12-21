use std::borrow::Cow;

use rustc_hash::FxHashMap;

use crate::actor::ActorList;
use crate::op_set2::change::{BuildChangeMetadata, ChangeCollector};
use crate::op_set2::meta::ValueMeta;
use crate::op_set2::op::{Op, OpBuilder};
use crate::op_set2::types::{Action, ActorIdx, KeyRef};
use crate::op_set2::{ReadOpError, ScalarValue};
use crate::types::{ElemId, ObjId, OpId};
use crate::Change;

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
pub(super) struct OpColumns {
    obj_actor: hexane::Column<Option<ActorIdx>>,
    obj_ctr: hexane::Column<Option<u32>>,
    key_str: hexane::Column<Option<String>>,
    id_actor: hexane::Column<ActorIdx>,
    id_ctr: hexane::DeltaColumn<u32>,
    insert: hexane::Column<bool>,
    action: hexane::Column<Action>,
    value_meta: hexane::PrefixColumn<ValueMeta>,
    value: Vec<u8>,
    pred_count: hexane::PrefixColumn<u32>,
    pred_actor: hexane::Column<ActorIdx>,
    pred_ctr: hexane::DeltaColumn<u32>,
    key_actor: hexane::Column<Option<ActorIdx>>,
    key_ctr: hexane::DeltaColumn<Option<u32>>,
    succ_count: hexane::PrefixColumn<u32>,
    succ_actor: hexane::Column<ActorIdx>,
    succ_ctr: hexane::DeltaColumn<u32>,
    expand: hexane::Column<bool>,
    mark_name: hexane::Column<Option<String>>,
}

impl SectionColumns<OpCol> for OpColumns {
    fn load(&mut self, col: OpCol, n: usize, d: &[u8]) -> Result<usize, hexane::PackError> {
        use hexane::{Column, DeltaColumn, PrefixColumn};
        Ok(match col {
            OpCol::ObjActor => put(&mut self.obj_actor, Column::load_exactly_n(n, d)?),
            OpCol::ObjCtr => put(&mut self.obj_ctr, Column::load_exactly_n(n, d)?),
            OpCol::KeyStr => put(&mut self.key_str, Column::load_exactly_n(n, d)?),
            OpCol::IdActor => put(&mut self.id_actor, Column::load_exactly_n(n, d)?),
            OpCol::IdCtr => put(&mut self.id_ctr, DeltaColumn::load_exactly_n(n, d)?),
            OpCol::Insert => put(&mut self.insert, Column::load_exactly_n(n, d)?),
            OpCol::Action => put(&mut self.action, Column::load_exactly_n(n, d)?),
            OpCol::ValueMeta => put(&mut self.value_meta, PrefixColumn::load_exactly_n(n, d)?),
            OpCol::Value => put(&mut self.value, take_raw(n, d)?),
            OpCol::PredCount => put(&mut self.pred_count, PrefixColumn::load_exactly_n(n, d)?),
            OpCol::PredActor => put(&mut self.pred_actor, Column::load_exactly_n(n, d)?),
            OpCol::PredCtr => put(&mut self.pred_ctr, DeltaColumn::load_exactly_n(n, d)?),
            OpCol::KeyActor => put(&mut self.key_actor, Column::load_exactly_n(n, d)?),
            OpCol::KeyCtr => put(&mut self.key_ctr, DeltaColumn::load_exactly_n(n, d)?),
            OpCol::Hint => hexane::DeltaColumn::<Option<i64>>::load_exactly_n(n, d)?.1,
            OpCol::SuccCount => put(&mut self.succ_count, PrefixColumn::load_exactly_n(n, d)?),
            OpCol::SuccActor => put(&mut self.succ_actor, Column::load_exactly_n(n, d)?),
            OpCol::SuccCtr => put(&mut self.succ_ctr, DeltaColumn::load_exactly_n(n, d)?),
            OpCol::Expand => put(&mut self.expand, Column::load_exactly_n(n, d)?),
            OpCol::MarkName => put(&mut self.mark_name, Column::load_exactly_n(n, d)?),
        })
    }

    fn total(&self, col: OpCol) -> usize {
        match col {
            OpCol::ValueMeta => saturating_usize(self.value_meta.get_prefix(self.value_meta.len())),
            OpCol::PredCount => saturating_usize(self.pred_count.get_prefix(self.pred_count.len())),
            OpCol::SuccCount => saturating_usize(self.succ_count.get_prefix(self.succ_count.len())),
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
    fn num_ops(&self) -> u64 {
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
            let seq = u64::try_from(seq)
                .ok()
                .filter(|s| *s > 0 && *s <= u32::MAX.into())
                .ok_or(ParseError::Invalid("bad sequence number"))?;
            let max_op = u64::try_from(max_op)
                .ok()
                .filter(|m| *m <= u32::MAX.into())
                .ok_or(ParseError::Invalid("bad max op"))?;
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
}

impl OpColumns {
    pub(super) fn load(rows: usize, wire: &[u8], num_actors: usize) -> Result<Self, ParseError> {
        let mut cols = Self::default();
        wire::load_section(&wire::OP_COLS, rows, wire, &mut cols)?;
        for column in [&cols.id_actor, &cols.pred_actor, &cols.succ_actor] {
            check_actors(column.iter().runs().map(|r| Some(r.value)), num_actors)?;
        }
        for column in [&cols.obj_actor, &cols.key_actor] {
            check_actors(column.iter().runs().map(|r| r.value), num_actors)?;
        }
        Ok(cols)
    }

    fn len(&self) -> usize {
        self.id_actor.len()
    }

    /// Every op of the members, with all its predecessors.
    fn ops(&self) -> Result<Vec<OpBuilder<'_>>, ParseError> {
        struct Delete<'a> {
            obj: ObjId,
            key: KeyRef<'a>,
            pred: Vec<OpId>,
        }

        fn ids<'a>(
            actors: &'a hexane::Column<ActorIdx>,
            counters: &'a hexane::DeltaColumn<u32>,
        ) -> impl Iterator<Item = Result<OpId, ReadOpError>> + 'a {
            actors
                .iter()
                .zip(counters.iter())
                .map(|(a, c)| OpId::try_load(Some(a), Some(c.into())))
        }

        let mut external = ids(&self.pred_actor, &self.pred_ctr);
        let mut succ = ids(&self.succ_actor, &self.succ_ctr);
        let mut values = &self.value[..];
        // every successor starts out as a delete, until its row turns up
        let mut deletes: FxHashMap<OpId, Delete<'_>> = FxHashMap::default();
        let mut ops = Vec::new();

        let ids = self.id_actor.iter().zip(self.id_ctr.iter());
        let objs = self.obj_actor.iter().zip(self.obj_ctr.iter());
        let keys = self
            .key_str
            .iter()
            .zip(self.key_actor.iter())
            .zip(self.key_ctr.iter());
        let actions = self.action.iter().zip(self.value_meta.iter());
        let flags = self.insert.iter().zip(self.expand.iter());
        let counts = self.pred_count.iter().zip(self.succ_count.iter());
        let rows = ids
            .zip(objs)
            .zip(keys)
            .zip(actions)
            .zip(flags)
            .zip(self.mark_name.iter())
            .zip(counts);
        for ((((((id, obj), key), (action, meta)), (insert, expand)), mark_name), counts) in rows {
            let id = OpId::try_load(Some(id.0), Some(id.1.into()))?;
            let obj = ObjId::try_load(obj.0, obj.1.map(i64::from))?;
            let ((key_str, key_actor), key_ctr) = key;
            let key = KeyRef::try_load(key_str, key_actor, key_ctr.map(i64::from))?;
            let (raw, rest) = values.split_at(meta.value.length());
            values = rest;
            let (pred_count, succ_count) = counts;
            let pred = external
                .by_ref()
                .take(pred_count.value as usize)
                .collect::<Result<Vec<_>, _>>()?;
            for s in succ.by_ref().take(succ_count.value as usize) {
                deletes
                    .entry(s?)
                    .or_insert_with(|| Delete {
                        obj,
                        key: match insert {
                            true => KeyRef::Seq(ElemId(id)),
                            false => key.clone(),
                        },
                        pred: Vec::new(),
                    })
                    .pred
                    .push(id);
            }
            let value = ScalarValue::from_raw(meta.value, raw)
                .map_err(|_| ReadOpError::MissingValue("value"))?;
            if action == Action::Increment
                && !matches!(value, ScalarValue::Int(_) | ScalarValue::Uint(_))
            {
                return Err(ParseError::Invalid("an increment by a non-number"));
            }
            ops.push(OpBuilder {
                id,
                obj,
                action,
                key,
                value,
                insert,
                expand,
                mark_name: mark_name.map(Cow::Borrowed),
                pred,
            });
        }
        for op in &mut ops {
            if let Some(d) = deletes.remove(&op.id) {
                op.pred.extend(d.pred);
                op.pred.sort_unstable();
            }
        }
        ops.extend(deletes.into_iter().map(|(id, mut d)| {
            d.pred.sort_unstable();
            Op::del(id, d.obj, d.key).build(d.pred)
        }));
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

const OPS_MISMATCH: ParseError = ParseError::Invalid("the ops are not those of the members");

/// Checks that `ops` are exactly the ops the members say they have. Building
/// the changes allocates what the metadata asks for and trusts that each op
/// is there once.
fn check_op_ids(
    metadata: &[BuildChangeMetadata<'_>],
    ops: &[OpBuilder<'_>],
) -> Result<(), ParseError> {
    let mut spans: Vec<_> = metadata
        .iter()
        .map(|c| (c.actor, c.start_op, c.max_op))
        .collect();
    spans.sort_unstable();
    if spans
        .windows(2)
        .any(|w| w[0].0 == w[1].0 && w[0].2 >= w[1].1)
    {
        return Err(ParseError::Invalid("two members share an op id"));
    }
    let mut ids: Vec<_> = ops.iter().map(|o| (o.id.actor(), o.id.counter())).collect();
    ids.sort_unstable();
    let mut ids = ids.into_iter();
    for (actor, start, max) in spans {
        for counter in start..=max {
            if ids.next() != Some((actor, counter)) {
                return Err(OPS_MISMATCH);
            }
        }
    }
    match ids.next() {
        Some(_) => Err(OPS_MISMATCH),
        None => Ok(()),
    }
}

impl BundleNext {
    /// The members, in topological order, each hash the bundle names having
    /// been checked against the change it names.
    pub(crate) fn to_changes(&self) -> Result<Vec<Change>, ParseError> {
        // before building rows that a few bytes may have claimed
        if self.ops.len() as u64 > self.changes.num_ops() {
            return Err(OPS_MISMATCH);
        }
        let metadata = self.changes.metadata()?;
        let ops = self.ops.ops()?;
        check_op_ids(&metadata, &ops)?;
        let actors = ActorList::from_stored(self.actors.clone()).into_table()?;
        let mut collector = ChangeCollector::try_from_change_meta(metadata, &actors)
            .map_err(|e| ParseError::Rebuild(Box::new(e)))?;
        for op in ops {
            collector.add(op);
        }
        let changes = collector
            .unbundle(&actors, &self.deps)
            .map_err(|e| ParseError::Rebuild(Box::new(e)))?;
        if self.named.iter().any(|(i, h)| changes[*i].hash() != *h) {
            return Err(ParseError::Invalid("a named hash is not its member's"));
        }
        Ok(changes)
    }
}
