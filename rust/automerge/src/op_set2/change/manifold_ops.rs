//! The op columns a batch is written to for the manifold, and the forward
//! reader the manifold walks them with.
//!
//! The columns are the document op columns plus a pred column, holding the
//! preds outside the batch (successors inside it are written as succ), and a
//! hint column.

use std::collections::HashMap;

use hexane::RunDecoder;

use crate::op_set2::meta::{ValueMeta, ValueType};
use crate::op_set2::op::OpBuilder;
use crate::op_set2::types::{Action, ActorIdx};
use crate::op_set2::ScalarValue;
use crate::storage::columns::{compression, ColumnId, ColumnType};
use crate::storage::{ColumnSpec, RawColumn, RawColumns};
use crate::types::{ElemId, ObjId, OpId};

const OBJ_COL_ID: ColumnId = ColumnId::new(0);
const KEY_COL_ID: ColumnId = ColumnId::new(1);
const ID_COL_ID: ColumnId = ColumnId::new(2);
const INSERT_COL_ID: ColumnId = ColumnId::new(3);
const ACTION_COL_ID: ColumnId = ColumnId::new(4);
const VAL_COL_ID: ColumnId = ColumnId::new(5);
const PRED_COL_ID: ColumnId = ColumnId::new(7);
const SUCC_COL_ID: ColumnId = ColumnId::new(8);
const EXPAND_COL_ID: ColumnId = ColumnId::new(9);
const MARK_NAME_COL_ID: ColumnId = ColumnId::new(10);
/// The rank of the op's key-elem row among the document rows of its
/// object: a lower bound on that row's position. Null for ops with no such
/// row: map keys, the list head, rows inside the batch.
const HINT_COL_ID: ColumnId = ColumnId::new(12);

#[rustfmt::skip]
pub(crate) mod specs {
    use super::*;

    pub(crate) const OBJ_ACTOR:  ColumnSpec = ColumnSpec::new_actor(OBJ_COL_ID);
    pub(crate) const OBJ_CTR:    ColumnSpec = ColumnSpec::new_integer(OBJ_COL_ID);
    pub(crate) const KEY_ACTOR:  ColumnSpec = ColumnSpec::new_actor(KEY_COL_ID);
    pub(crate) const KEY_CTR:    ColumnSpec = ColumnSpec::new_delta(KEY_COL_ID);
    pub(crate) const KEY_STR:    ColumnSpec = ColumnSpec::new_string(KEY_COL_ID);
    pub(crate) const ID_ACTOR:   ColumnSpec = ColumnSpec::new_actor(ID_COL_ID);
    pub(crate) const ID_CTR:     ColumnSpec = ColumnSpec::new_delta(ID_COL_ID);
    pub(crate) const INSERT:     ColumnSpec = ColumnSpec::new_boolean(INSERT_COL_ID);
    pub(crate) const ACTION:     ColumnSpec = ColumnSpec::new_integer(ACTION_COL_ID);
    pub(crate) const VALUE_META: ColumnSpec = ColumnSpec::new_value_metadata(VAL_COL_ID);
    pub(crate) const VALUE:      ColumnSpec = ColumnSpec::new_value(VAL_COL_ID);
    pub(crate) const PRED_COUNT: ColumnSpec = ColumnSpec::new_group(PRED_COL_ID);
    pub(crate) const PRED_ACTOR: ColumnSpec = ColumnSpec::new_actor(PRED_COL_ID);
    pub(crate) const PRED_CTR:   ColumnSpec = ColumnSpec::new_delta(PRED_COL_ID);
    pub(crate) const SUCC_COUNT: ColumnSpec = ColumnSpec::new_group(SUCC_COL_ID);
    pub(crate) const SUCC_ACTOR: ColumnSpec = ColumnSpec::new_actor(SUCC_COL_ID);
    pub(crate) const SUCC_CTR:   ColumnSpec = ColumnSpec::new_delta(SUCC_COL_ID);
    pub(crate) const EXPAND:     ColumnSpec = ColumnSpec::new_boolean(EXPAND_COL_ID);
    pub(crate) const MARK_NAME:  ColumnSpec = ColumnSpec::new_string(MARK_NAME_COL_ID);
    pub(crate) const HINT:       ColumnSpec = ColumnSpec::new_delta(HINT_COL_ID);
}

#[derive(Default)]
pub(crate) struct ManifoldOpWriter<'a> {
    /// `(row, hint target)`
    targets: Vec<(usize, OpId)>,
    obj_actor: hexane::Encoder<'a, Option<ActorIdx>>,
    obj_ctr: hexane::Encoder<'a, Option<u64>>,
    key_actor: hexane::Encoder<'a, Option<ActorIdx>>,
    key_ctr: hexane::DeltaEncoder<'a, Option<i64>>,
    key_str: hexane::Encoder<'a, Option<String>>,
    id_actor: hexane::Encoder<'a, ActorIdx>,
    id_ctr: hexane::DeltaEncoder<'a, Option<i64>>,
    insert: hexane::Encoder<'a, bool>,
    action: hexane::Encoder<'a, Action>,
    value_meta: hexane::Encoder<'a, ValueMeta>,
    value: Vec<u8>,
    pred_count: hexane::Encoder<'a, u32>,
    pred_actor: hexane::Encoder<'a, ActorIdx>,
    pred_ctr: hexane::DeltaEncoder<'a, i64>,
    succ_count: hexane::Encoder<'a, u32>,
    succ_actor: hexane::Encoder<'a, ActorIdx>,
    succ_ctr: hexane::DeltaEncoder<'a, i64>,
    expand: hexane::Encoder<'a, bool>,
    mark_name: hexane::Encoder<'a, Option<String>>,
}

impl ManifoldOpWriter<'_> {
    /// `op.pred` must hold only the preds outside the batch. `target` is the
    /// document element the op's hint ranks, if it has one.
    pub(crate) fn add(&mut self, op: &OpBuilder<'_>, succ: &[OpId], target: Option<OpId>) {
        if let Some(t) = target {
            self.targets.push((self.id_actor.len(), t));
        }
        self.succ_count.append(succ.len() as u32);
        for s in succ {
            self.succ_actor.append(s.actoridx());
            self.succ_ctr.append(s.icounter());
        }
        self.id_actor.append(op.id.actoridx());
        self.id_ctr.append(Some(op.id.icounter()));
        self.obj_actor.append(op.obj.actor());
        self.obj_ctr.append(op.obj.counter());
        self.key_actor.append(op.key.actor());
        self.key_ctr.append(op.key.icounter());
        self.key_str
            .append_owned(op.key.key_str().map(|s| s.into_owned()));
        self.insert.append(op.insert);
        self.action.append(op.action);
        self.value_meta.append(op.value.meta());
        if let Some(bytes) = op.value.to_raw() {
            self.value.extend_from_slice(&bytes);
        }
        self.pred_count.append(op.pred.len() as u32);
        for p in &op.pred {
            self.pred_actor.append(p.actoridx());
            self.pred_ctr.append(p.icounter());
        }
        self.expand.append(op.expand);
        self.mark_name
            .append_owned(op.mark_name.as_deref().map(str::to_owned));
    }

    /// `ranks` maps each hint target to its value in the hint column.
    pub(crate) fn finish(
        self,
        ranks: &HashMap<OpId, u64>,
    ) -> (RawColumns<compression::Uncompressed>, Vec<u8>) {
        use specs::*;
        let mut data = Vec::new();
        let data = &mut data;
        let mut hint_enc = hexane::DeltaEncoder::<Option<i64>>::default();
        let mut row = 0;
        for (at, id) in &self.targets {
            hint_enc.append_n(None, at - row);
            hint_enc.append(ranks.get(id).map(|&r| r as i64));
            row = at + 1;
        }
        if !self.targets.is_empty() {
            hint_enc.append_n(None, self.id_actor.len() - row);
        }
        let mut cols = [
            (OBJ_ACTOR, self.obj_actor.save_to_unless(data, None)),
            (OBJ_CTR, self.obj_ctr.save_to_unless(data, None)),
            (KEY_ACTOR, self.key_actor.save_to_unless(data, None)),
            (KEY_CTR, self.key_ctr.save_to_unless(data, None)),
            (KEY_STR, self.key_str.save_to_unless(data, None)),
            (ID_ACTOR, self.id_actor.save_to(data)),
            (ID_CTR, self.id_ctr.save_to(data)),
            (INSERT, self.insert.save_to(data)),
            (ACTION, self.action.save_to(data)),
            (VALUE_META, self.value_meta.save_to(data)),
            (VALUE, {
                let start = data.len();
                data.extend_from_slice(&self.value);
                start..data.len()
            }),
            (PRED_COUNT, self.pred_count.save_to_unless(data, 0)),
            (PRED_ACTOR, self.pred_actor.save_to(data)),
            (PRED_CTR, self.pred_ctr.save_to(data)),
            (SUCC_COUNT, self.succ_count.save_to(data)),
            (SUCC_ACTOR, self.succ_actor.save_to(data)),
            (SUCC_CTR, self.succ_ctr.save_to(data)),
            (EXPAND, self.expand.save_to_unless(data, false)),
            (MARK_NAME, self.mark_name.save_to_unless(data, None)),
            (HINT, hint_enc.save_to_unless(data, None)),
        ];
        cols.sort_unstable_by_key(|(spec, _)| *spec);
        let raw = cols
            .into_iter()
            .map(|(spec, range)| RawColumn::new(spec, range))
            .collect();
        (raw, std::mem::take(data))
    }
}

#[derive(Debug)]
pub(crate) struct ManifoldOp<'a> {
    pub(crate) id: OpId,
    pub(crate) obj: ObjId,
    pub(crate) key: ManifoldKey<'a>,
    pub(crate) insert: bool,
    pub(crate) action: Action,
    /// preds outside the batch
    pub(crate) preds: Vec<OpId>,
    /// no successor in the batch deletes this op (an increment does not)
    pub(crate) alive: bool,
    /// increments only: the amount added
    pub(crate) inc: Option<i64>,
    pub(crate) sub_len: usize,
    pub(crate) val_len: usize,
    pub(crate) hint: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ManifoldKey<'a> {
    Map(&'a str),
    Seq(ElemId),
}

impl ManifoldKey<'_> {
    pub(crate) fn key_str(&self) -> Option<&str> {
        match self {
            ManifoldKey::Map(s) => Some(s),
            ManifoldKey::Seq(_) => None,
        }
    }

    pub(crate) fn elemid(&self) -> Option<ElemId> {
        match self {
            ManifoldKey::Map(_) => None,
            ManifoldKey::Seq(e) => Some(*e),
        }
    }
}

/// How many of the next `max` items satisfy `pred`; tests once per run.
fn run_len_while<D: hexane::RunDecoder + Clone>(
    d: &D,
    max: usize,
    pred: impl Fn(&D::Item) -> bool,
) -> usize {
    if max == 0 {
        return 0;
    }
    let mut d = d.clone();
    let mut n = 0;
    while n < max {
        match d.next_run_max(max - n) {
            Some(run) if pred(&run.value) => n += run.count,
            _ => break,
        }
    }
    n
}

// no `MakeTable`: it has no `ObjType`, so the manifold never records it
fn makes_no_object(a: &Option<Action>) -> bool {
    !matches!(
        a,
        Some(Action::MakeMap) | Some(Action::MakeList) | Some(Action::MakeText)
    )
}

fn is_zero_count(c: &Option<u64>) -> bool {
    c.unwrap_or(0) == 0
}

fn last_true_offset(mut d: hexane::Decoder<'_, bool>, max: usize) -> Option<usize> {
    let mut seen = 0;
    let mut last = None;
    while seen < max {
        let Some(run) = d.next_run_max(max - seen) else {
            break;
        };
        if run.value {
            last = Some(seen + run.count - 1);
        }
        seen += run.count;
    }
    last
}

pub(crate) struct CleanRun {
    pub(crate) last_id: OpId,
    pub(crate) val_bytes: usize,
}

pub(crate) struct TailRun {
    pub(crate) sub: usize,
    pub(crate) val: usize,
    pub(crate) last_insert: Option<OpId>,
}

/// Forward-only reader over manifold op columns, decoding only what the
/// manifold reads.
#[derive(Clone)]
pub(crate) struct ManifoldOps<'a> {
    /// The document's index of each actor, where the columns have others.
    actors: Option<&'a [usize]>,
    pub(crate) pos: usize,
    pub(crate) len: usize,
    succ_entries: usize,
    value_bytes: usize,
    id_actor: hexane::Decoder<'a, Option<ActorIdx>>,
    id_ctr: hexane::DeltaDecoder<'a, Option<i64>>,
    obj_actor: hexane::Decoder<'a, Option<ActorIdx>>,
    obj_ctr: hexane::Decoder<'a, Option<u64>>,
    key_actor: hexane::Decoder<'a, Option<ActorIdx>>,
    key_ctr: hexane::DeltaDecoder<'a, Option<i64>>,
    key_str: hexane::Decoder<'a, Option<String>>,
    insert: hexane::Decoder<'a, bool>,
    action: hexane::Decoder<'a, Option<Action>>,
    pred_count: hexane::Decoder<'a, Option<u64>>,
    pred_actor: hexane::Decoder<'a, Option<ActorIdx>>,
    pred_ctr: hexane::DeltaDecoder<'a, Option<i64>>,
    succ_count: hexane::Decoder<'a, Option<u64>>,
    succ_actor: hexane::Decoder<'a, Option<ActorIdx>>,
    succ_ctr: hexane::DeltaDecoder<'a, Option<i64>>,
    value_meta: hexane::Decoder<'a, Option<ValueMeta>>,
    value: &'a [u8],
    val_pos: usize,
    /// indexed by succ position, `Some` exactly where the successor is an
    /// increment
    inc: &'a hexane::Column<Option<i64>>,
    mask: Option<&'a crate::clock::Clock>,
    sub_pos: usize,
    hint: hexane::DeltaDecoder<'a, Option<i64>>,
    /// unmapped, for comparing against the raw obj columns
    cur_obj_raw: (Option<ActorIdx>, Option<u64>),
    /// an elided column is one unbounded run of the default
    pred_absent: bool,
    succ_absent: bool,
    obj_absent: bool,
}

impl<'a> ManifoldOps<'a> {
    /// `frag` is the op set loaded from the same columns.
    pub(crate) fn new(
        columns: &RawColumns<compression::Uncompressed>,
        data: &'a [u8],
        frag: &'a crate::op_set2::OpSet,
    ) -> Self {
        let mut s = ManifoldOps {
            actors: None,
            pos: 0,
            len: frag.len(),
            succ_entries: frag.succ_entries(),
            value_bytes: frag.value_bytes(),
            id_actor: hexane::decoder::<Option<ActorIdx>>(&[]),
            id_ctr: hexane::DeltaDecoder::<Option<i64>>::new(&[]),
            obj_actor: hexane::decoder::<Option<ActorIdx>>(&[]),
            obj_ctr: hexane::decoder::<Option<u64>>(&[]),
            key_actor: hexane::decoder::<Option<ActorIdx>>(&[]),
            key_ctr: hexane::DeltaDecoder::<Option<i64>>::new(&[]),
            key_str: hexane::decoder::<Option<String>>(&[]),
            insert: hexane::decoder::<bool>(&[]),
            action: hexane::decoder::<Option<Action>>(&[]),
            pred_count: hexane::decoder::<Option<u64>>(&[]),
            pred_actor: hexane::decoder::<Option<ActorIdx>>(&[]),
            pred_ctr: hexane::DeltaDecoder::<Option<i64>>::new(&[]),
            succ_count: hexane::decoder::<Option<u64>>(&[]),
            succ_actor: hexane::decoder::<Option<ActorIdx>>(&[]),
            succ_ctr: hexane::DeltaDecoder::<Option<i64>>::new(&[]),
            value_meta: hexane::decoder::<Option<ValueMeta>>(&[]),
            value: &[],
            val_pos: 0,
            inc: frag.inc_index(),
            mask: None,
            sub_pos: 0,
            hint: hexane::DeltaDecoder::<Option<i64>>::new(&[]),
            cur_obj_raw: (None, None),
            pred_absent: true,
            succ_absent: true,
            obj_absent: true,
        };
        for col in columns.iter() {
            let d = &data[col.data()];
            type C = ColumnType;
            match (col.spec().id(), col.spec().col_type()) {
                (OBJ_COL_ID, C::Actor) => {
                    s.obj_actor = hexane::decoder::<Option<ActorIdx>>(d);
                    s.obj_absent = d.is_empty();
                }
                (OBJ_COL_ID, C::Integer) => s.obj_ctr = hexane::decoder::<Option<u64>>(d),
                (KEY_COL_ID, C::Actor) => s.key_actor = hexane::decoder::<Option<ActorIdx>>(d),
                (KEY_COL_ID, C::DeltaInteger) => {
                    s.key_ctr = hexane::DeltaDecoder::<Option<i64>>::new(d)
                }
                (KEY_COL_ID, C::String) => s.key_str = hexane::decoder::<Option<String>>(d),
                (ID_COL_ID, C::Actor) => s.id_actor = hexane::decoder::<Option<ActorIdx>>(d),
                (ID_COL_ID, C::DeltaInteger) => {
                    s.id_ctr = hexane::DeltaDecoder::<Option<i64>>::new(d)
                }
                (INSERT_COL_ID, C::Boolean) => s.insert = hexane::decoder::<bool>(d),
                (ACTION_COL_ID, C::Integer) => s.action = hexane::decoder::<Option<Action>>(d),
                (PRED_COL_ID, C::Group) => {
                    s.pred_count = hexane::decoder::<Option<u64>>(d);
                    s.pred_absent = d.is_empty();
                }
                (PRED_COL_ID, C::Actor) => s.pred_actor = hexane::decoder::<Option<ActorIdx>>(d),
                (PRED_COL_ID, C::DeltaInteger) => {
                    s.pred_ctr = hexane::DeltaDecoder::<Option<i64>>::new(d)
                }
                (SUCC_COL_ID, C::Group) => {
                    s.succ_count = hexane::decoder::<Option<u64>>(d);
                    s.succ_absent = d.is_empty();
                }
                (SUCC_COL_ID, C::Actor) => s.succ_actor = hexane::decoder::<Option<ActorIdx>>(d),
                (SUCC_COL_ID, C::DeltaInteger) => {
                    s.succ_ctr = hexane::DeltaDecoder::<Option<i64>>::new(d)
                }
                (VAL_COL_ID, C::ValueMetadata) => {
                    s.value_meta = hexane::decoder::<Option<ValueMeta>>(d)
                }
                (VAL_COL_ID, C::Value) => s.value = d,
                (HINT_COL_ID, C::DeltaInteger) => {
                    s.hint = hexane::DeltaDecoder::<Option<i64>>::new(d)
                }
                _ => {}
            }
        }
        s
    }

    pub(crate) fn with_actors(mut self, actors: Option<&'a [usize]>) -> Self {
        self.actors = actors;
        self
    }

    fn op_id(&self, actor: ActorIdx, ctr: i64) -> OpId {
        let actor = usize::from(actor);
        OpId::new(
            ctr as u64,
            self.actors.map_or(actor, |actors| actors[actor]),
        )
    }

    pub(crate) fn with_mask(mut self, mask: Option<&'a crate::clock::Clock>) -> Self {
        self.mask = mask;
        self
    }

    pub(crate) fn next_op(&mut self) -> ManifoldOp<'a> {
        debug_assert!(self.pos < self.len, "read past the end of the batch");
        self.pos += 1;

        let actor = self.id_actor.next().flatten().expect("id actor");
        let ctr = self.id_ctr.next().flatten().expect("id ctr");
        let id = self.op_id(actor, ctr);

        let oa = self.obj_actor.next().flatten();
        let oc = self.obj_ctr.next().flatten();
        self.cur_obj_raw = (oa, oc);
        let obj = match (oa, oc) {
            (Some(a), Some(c)) if c > 0 => ObjId(self.op_id(a, c as i64)),
            _ => ObjId::root(),
        };

        let ks = self.key_str.next().flatten();
        let ka = self.key_actor.next().flatten();
        let kc = self.key_ctr.next().flatten();
        let key = match ks {
            Some(sv) => ManifoldKey::Map(sv),
            None => {
                let e = match (ka, kc) {
                    (None, Some(0)) | (None, None) => ElemId(OpId::new(0, 0)),
                    (Some(a), Some(c)) => ElemId(self.op_id(a, c)),
                    _ => panic!("invalid elem key"),
                };
                ManifoldKey::Seq(e)
            }
        };

        let insert = self.insert.next().unwrap_or_default();
        let action = self.action.next().flatten().expect("action");

        let n_pred = self.pred_count.next().flatten().unwrap_or(0) as usize;
        let mut preds = Vec::with_capacity(n_pred);
        for _ in 0..n_pred {
            let pa = self.pred_actor.next().flatten().expect("pred actor");
            let pc = self.pred_ctr.next().flatten().expect("pred ctr");
            preds.push(self.op_id(pa, pc));
        }

        let vm = self.value_meta.next().flatten();
        let val_len = vm.map_or(0, |m| m.length());
        let is_counter = vm.is_some_and(|m| matches!(m.type_code(), ValueType::Counter));
        let inc = (action == Action::Increment).then(|| {
            let raw = &self.value[self.val_pos..self.val_pos + val_len];
            match ScalarValue::from_raw(vm.expect("an increment has a value"), raw)
                .expect("validated value")
            {
                ScalarValue::Int(i) => i,
                ScalarValue::Uint(u) => u as i64,
                _ => 0,
            }
        });
        self.val_pos += val_len;

        let n_succ = self.succ_count.next().flatten().unwrap_or(0) as usize;
        let sub = self.sub_pos;
        self.sub_pos += n_succ;
        let alive = match self.mask {
            None => {
                self.succ_actor.advance_by(n_succ);
                self.succ_ctr.advance_by(n_succ);
                n_succ == 0
                    || (is_counter && self.inc.iter_range(sub..sub + n_succ).all(|v| v.is_some()))
            }
            // only successors the mask lets through can delete
            Some(mask) => {
                let mut alive = mask.covers(&id);
                for inc in self.inc.iter_range(sub..sub + n_succ) {
                    let sa = self.succ_actor.next().flatten().expect("succ actor");
                    let sc = self.succ_ctr.next().flatten().expect("succ ctr");
                    let succ = self.op_id(sa, sc);
                    if mask.covers(&succ) && !(is_counter && inc.is_some()) {
                        alive = false;
                    }
                }
                alive
            }
        };

        let hint = self.hint.next().flatten().map(|h| h as u64);

        ManifoldOp {
            id,
            obj,
            key,
            insert,
            action,
            preds,
            alive,
            inc,
            sub_len: n_succ,
            val_len,
            hint,
        }
    }

    /// How many upcoming ops are plain `Set` inserts into the same object
    /// with no preds and no succ.
    pub(crate) fn clean_insert_run(&self) -> usize {
        let mut n = run_len_while(&self.insert, self.len - self.pos, |i| *i);
        n = run_len_while(&self.action, n, |a| *a == Some(Action::Set));
        if !self.pred_absent {
            n = run_len_while(&self.pred_count, n, is_zero_count);
        }
        if !self.succ_absent {
            n = run_len_while(&self.succ_count, n, is_zero_count);
        }
        self.same_obj_run(n)
    }

    pub(crate) fn pred_free_run(&self) -> usize {
        if self.pred_absent {
            return self.len - self.pos;
        }
        run_len_while(&self.pred_count, self.len - self.pos, is_zero_count)
    }

    pub(crate) fn same_obj_run(&self, max: usize) -> usize {
        if self.obj_absent {
            return max.min(self.len - self.pos);
        }
        let (actor, ctr) = self.cur_obj_raw;
        let n = run_len_while(&self.obj_ctr, max, |c| *c == ctr);
        run_len_while(&self.obj_actor, n, |a| *a == actor)
    }

    pub(crate) fn make_free_run(&self, max: usize) -> usize {
        run_len_while(&self.action, max, makes_no_object)
    }

    /// Marks every remaining row consumed without advancing the decoders,
    /// so no column may be read afterwards. Returns the total succ entries
    /// and value bytes.
    pub(crate) fn consume_rest(&mut self) -> (usize, usize) {
        self.pos = self.len;
        (self.succ_entries, self.value_bytes)
    }

    /// The ops must have no preds.
    pub(crate) fn skip_tail(&mut self, n: usize) -> TailRun {
        debug_assert!(n > 0 && self.pos + n <= self.len);

        // `nth` on the real decoders, not a clone: one pass over the runs
        let last_insert = match last_true_offset(self.insert.clone(), n) {
            Some(off) => {
                let a = self.id_actor.nth(off).flatten().expect("id actor");
                let c = self.id_ctr.nth(off).flatten().expect("id ctr");
                let rest = n - off - 1;
                self.id_actor.advance_by(rest);
                self.id_ctr.advance_by(rest);
                Some(self.op_id(a, c))
            }
            None => {
                self.id_actor.advance_by(n);
                self.id_ctr.advance_by(n);
                None
            }
        };
        self.advance_row_cols(n);
        let sub = run_sum(&mut self.succ_count, n, |c| c.unwrap_or(0) as usize);
        self.succ_actor.advance_by(sub);
        self.succ_ctr.advance_by(sub);

        let val = self.skip_value_meta(n);

        self.pos += n;
        self.sub_pos += sub;
        TailRun {
            sub,
            val,
            last_insert,
        }
    }

    /// The ops must have no preds and no succ.
    pub(crate) fn skip_clean(&mut self, n: usize) -> CleanRun {
        debug_assert!(n > 0 && self.pos + n <= self.len);
        let last_actor = self.id_actor.nth(n - 1).flatten().expect("id actor");
        let last_ctr = self.id_ctr.nth(n - 1).flatten().expect("id ctr");
        // all counts are zero, so the pred/succ sub-columns stay put
        self.advance_row_cols(n);
        self.succ_count.advance_by(n);
        let val_bytes = self.skip_value_meta(n);
        self.pos += n;
        CleanRun {
            last_id: self.op_id(last_actor, last_ctr),
            val_bytes,
        }
    }

    fn advance_row_cols(&mut self, n: usize) {
        self.obj_actor.advance_by(n);
        self.obj_ctr.advance_by(n);
        self.key_actor.advance_by(n);
        self.key_ctr.advance_by(n);
        self.key_str.advance_by(n);
        self.insert.advance_by(n);
        self.action.advance_by(n);
        self.pred_count.advance_by(n);
        self.hint.advance_by(n);
    }

    fn skip_value_meta(&mut self, n: usize) -> usize {
        let bytes = run_sum(&mut self.value_meta, n, |m| m.map_or(0, |v| v.length()));
        self.val_pos += bytes;
        bytes
    }
}

/// An elided column sums to 0.
fn run_sum<D: hexane::RunDecoder>(d: &mut D, n: usize, f: impl Fn(&D::Item) -> usize) -> usize {
    let mut sum = 0;
    let mut m = 0;
    while m < n {
        let Some(run) = d.next_run_max(n - m) else {
            break;
        };
        sum += f(&run.value) * run.count;
        m += run.count;
    }
    sum
}
