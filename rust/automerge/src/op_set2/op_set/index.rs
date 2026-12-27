use super::run_head::{Rle, RunHead};
use crate::actor::{ActorRefs, ActorRemoval, ActorShift, HasActorIndices};
use crate::clock::Clock;
use crate::iter::tools::Shiftable;
use crate::op_set2::meta::ValueType;
use crate::op_set2::op_set::ColumnValidationError;
use crate::op_set2::op_set::OpIdIter;
use crate::op_set2::op_set::{MarkIdx, MarkIndexBuilder, MarkIndexColumn};
use crate::op_set2::types::{Action, ScalarValue};
use crate::op_set2::MarkData;
use crate::op_set2::OpSet;
use crate::op_set2::ValueMeta;
use crate::op_set2::{ChangeOp, Op, OpBuilder, ReadOpError};
use crate::types::SequenceType;
use crate::types::{ElemId, ObjId, ObjType, OpId, TextEncoding};
use hexane::encoder::{BoolEncoder, RleEncoder};
use hexane::{EncoderApi, RunSrc};
use rustc_hash::FxHashMap;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::num::NonZeroU32;

/// Streaming index builder: ops are buffered one register at a time and
/// flushed to run-length encoders at each register boundary.
pub(crate) struct IndexBuilder {
    /// by counter succ id
    counters: FxHashMap<OpId, CounterSucc>,
    /// further counters sharing a succ id, which only conflicting counters
    /// do: chained from `counters`, so each increment walks only its own
    shared_counters: Vec<CounterSucc>,
    /// the current, unflushed register
    group: Vec<GroupOp>,
    group_incs: Vec<Option<i64>>,
    group_marks: Vec<Option<MarkIdx>>,
    /// (index in `group`, total) of the register's counters, ascending:
    /// sparse so that registers without counters pay nothing for them
    group_totals: Vec<(usize, i64)>,
    text: RleEncoder<'static, Option<u32>>,
    top: BoolEncoder,
    visible: BoolEncoder,
    inc: RleEncoder<'static, Option<i64>>,
    counter: RleEncoder<'static, Option<i64>>,
    marks: RleEncoder<'static, Option<MarkIdx>>,
    mark_cache: HashMap<OpId, MarkData<'static>>,
    obj_info: ObjIndex,
    text_encoding: TextEncoding,
    mark_order: MarkOrderValidator,
    split_by_elem: bool,
    refuse_bad_increments: bool,
    /// objects the input creates itself, whose registers are always
    /// insert-bounded; a `Make` row always precedes its object's rows
    own_objs: rustc_hash::FxHashSet<ObjId>,
}

/// A counter's successor, before the successor itself is reached. Small, as a
/// counter can have very many.
#[derive(Debug, Clone, Copy)]
struct CounterSucc {
    /// in `group_incs`
    inc_index: u32,
    /// in `group`
    op_index: u32,
    /// one more than the index in `shared_counters` of the next with the
    /// same succ id
    shared: Option<NonZeroU32>,
}

#[derive(Debug, Clone, Copy)]
struct GroupOp {
    /// see [`vis_succ`]; decremented as a counter's increments apply
    succ: u32,
    width: u32,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct MarkOrderValidator {
    begins: HashMap<OpId, ObjId>,
    error: Option<String>,
}

impl MarkOrderValidator {
    pub(crate) fn process_op(&mut self, op: &Op<'_>) {
        let mark_index = op.mark_index();
        self.process_mark_index(op, &mark_index);
    }

    pub(crate) fn process_mark_index(
        &mut self,
        op: &Op<'_>,
        mark_index: &Option<MarkIndexBuilder>,
    ) {
        self.check_mark_op(op, mark_index);
    }

    pub(crate) fn take_error(&mut self) -> Option<String> {
        self.error.take()
    }

    /// Check that mark ops:
    /// * Always start and end in the same object
    /// * Have the start op appear before the end op
    fn check_mark_op(&mut self, op: &Op<'_>, mark_index: &Option<MarkIndexBuilder>) {
        self.check_mark(op.obj, op.id, mark_index)
    }

    fn check_mark(&mut self, obj: ObjId, op_id: OpId, mark_index: &Option<MarkIndexBuilder>) {
        if self.error.is_some() {
            return;
        }
        match mark_index {
            Some(MarkIndexBuilder::Start(id, _)) => {
                self.begins.insert(*id, obj);
            }
            Some(MarkIndexBuilder::End(begin)) => match self.begins.get(begin) {
                Some(o) if *o == obj => {}
                Some(_) => {
                    self.error = Some(format!(
                        "mark end {:?} references mark begin {:?} in a different object",
                        op_id, begin
                    ));
                }
                None => {
                    self.error = Some(format!(
                        "mark end {:?} occurs before mark begin {:?}",
                        op_id, begin
                    ));
                }
            },
            None => {}
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct ObjIndex(pub(crate) ActorRefs<HashMap<OpId, ObjInfo>>);

impl ObjIndex {
    pub(crate) fn object_type(&self, obj: &ObjId) -> Option<ObjType> {
        if obj.is_root() {
            Some(ObjType::Map)
        } else {
            self.0.get(&obj.0).map(|p| p.obj_type)
        }
    }

    pub(crate) fn object_parent(&self, obj: &ObjId) -> Option<ObjId> {
        if obj.is_root() {
            None
        } else {
            self.0.get(&obj.0).map(|p| p.parent)
        }
    }

    pub(crate) fn insert(&mut self, id: OpId, obj_info: ObjInfo) {
        self.0.insert(id, obj_info);
    }

    pub(crate) fn remove(&mut self, id: OpId) {
        self.0.remove(&id);
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct ObjInfo {
    pub(crate) parent: ObjId,
    pub(crate) obj_type: ObjType,
}

impl HasActorIndices for ObjInfo {
    fn shifted(self, shift: &ActorShift) -> Self {
        Self {
            parent: self.parent.shifted(shift),
            obj_type: self.obj_type,
        }
    }

    fn removed(self, removal: &ActorRemoval) -> Option<Self> {
        Some(Self {
            parent: self.parent.removed(removal)?,
            obj_type: self.obj_type,
        })
    }
}

impl Op<'_> {
    pub(crate) fn obj_info(&self) -> Option<ObjInfo> {
        let obj_type = ObjType::try_from(self.action).ok()?;
        let parent = self.obj;
        Some(ObjInfo { parent, obj_type })
    }
}

impl ChangeOp {
    pub(crate) fn obj_info(&self) -> Option<ObjInfo> {
        self.bld.obj_info()
    }
}

impl OpBuilder<'_> {
    pub(crate) fn obj_info(&self) -> Option<ObjInfo> {
        let obj_type = ObjType::try_from(self.action).ok()?;
        let parent = self.obj;
        Some(ObjInfo { parent, obj_type })
    }
}

pub(crate) struct Indexes {
    pub(crate) text: hexane::PrefixColumn<Option<u32>>,
    pub(crate) top: hexane::PrefixColumn<bool>,
    pub(crate) visible: hexane::Column<bool>,
    pub(crate) inc: hexane::Column<Option<i64>>,
    pub(crate) counter: hexane::Column<Option<i64>>,
    pub(crate) mark: MarkIndexColumn,
    pub(crate) obj_info: ObjIndex,
}

/// Object ranges from the obj_actor / obj_ctr run streams. Errors if an id
/// is half null or the ids are not strictly increasing.
pub(crate) struct ObjRunWalk<'a, A, C>
where
    A: RunSrc<'a, Option<crate::op_set2::ActorIdx>>,
    C: RunSrc<'a, Option<u32>>,
{
    actor: RunHead<Rle<'a, Option<crate::op_set2::ActorIdx>, A>>,
    ctr: RunHead<Rle<'a, Option<u32>, C>>,
    pos: usize,
    prev: Option<ObjId>,
}

impl<'a, A, C> ObjRunWalk<'a, A, C>
where
    A: RunSrc<'a, Option<crate::op_set2::ActorIdx>>,
    C: RunSrc<'a, Option<u32>>,
{
    pub(crate) fn new(actor: A, ctr: C) -> Self {
        Self {
            actor: RunHead::rle(actor, "obj_actor"),
            ctr: RunHead::rle(ctr, "obj_ctr"),
            pos: 0,
            prev: None,
        }
    }

    pub(crate) fn try_next_obj(&mut self) -> Result<Option<(ObjId, usize)>, ReadOpError> {
        let (Some(actor), Some(ctr)) = (self.actor.peek()?, self.ctr.peek()?) else {
            return Ok(None);
        };
        let obj = ObjId::load(ctr.value.map(|c| c as u64), actor.value)
            .ok_or(ReadOpError::InvalidObjId(self.pos))?;
        if self.prev.is_some_and(|p| obj <= p) {
            return Err(ReadOpError::ObjOutOfOrder(self.pos));
        }
        self.prev = Some(obj);
        let count = actor.count.min(ctr.count);
        self.pos += count;
        self.actor.consume(count);
        self.ctr.consume(count);
        Ok(Some((obj, count)))
    }
}

/// Forward-only access to the columns needed to materialize rare ops.
pub(crate) struct RareOps<'a> {
    ids: OpIdIter<'a>,
    marks: super::MarkInfoIter<'a>,
    succ_ids: OpIdIter<'a>,
    raw: hexane::RawColumnIter<'a>,
}

impl<'a> RareOps<'a> {
    pub(crate) fn new(
        ids: OpIdIter<'a>,
        marks: super::MarkInfoIter<'a>,
        succ_ids: OpIdIter<'a>,
        raw: hexane::RawColumnIter<'a>,
    ) -> Self {
        Self {
            ids,
            marks,
            succ_ids,
            raw,
        }
    }

    fn id_at(&mut self, pos: usize) -> Result<OpId, ReadOpError> {
        self.ids
            .shift_next(pos..pos + 1)
            .ok_or(ReadOpError::MissingValue("id"))
    }

    fn mark_at(&mut self, pos: usize) -> Result<Option<&'a str>, ReadOpError> {
        self.marks
            .shift_next(pos..pos + 1)
            .map(|(name, _expand)| name)
            .ok_or(ReadOpError::MissingValue("mark_name"))
    }

    fn raw_at(&mut self, start: usize, len: usize) -> Result<&'a [u8], ReadOpError> {
        let short = || ReadOpError::MissingValue("raw value bytes");
        let skip = start.checked_sub(self.raw.pos()).ok_or_else(short)?;
        if !self.raw.try_skip(skip) {
            return Err(short());
        }
        self.raw.try_take(len).ok_or_else(short)
    }

    fn value_at(&mut self, meta: ValueMeta, start: usize) -> Result<ScalarValue<'a>, ReadOpError> {
        let raw = self.raw_at(start, meta.length())?;
        Ok(ScalarValue::from_raw(meta, raw)?)
    }
}

impl IndexBuilder {
    pub(crate) fn new(encoding: TextEncoding) -> Self {
        Self {
            counters: FxHashMap::default(),
            shared_counters: Vec::new(),
            group: Vec::new(),
            group_incs: Vec::new(),
            group_marks: Vec::new(),
            group_totals: Vec::new(),
            text: RleEncoder::new().with_segments(),
            top: BoolEncoder::new().with_segments(),
            visible: BoolEncoder::new().with_segments(),
            inc: RleEncoder::new().with_segments(),
            counter: RleEncoder::new().with_segments(),
            marks: RleEncoder::new().with_segments(),
            mark_cache: HashMap::new(),
            obj_info: ObjIndex::default(),
            text_encoding: encoding,
            mark_order: MarkOrderValidator::default(),
            split_by_elem: false,
            refuse_bad_increments: false,
            own_objs: rustc_hash::FxHashSet::default(),
        }
    }

    /// Bound sequence registers by element identity rather than by the
    /// insert column alone. Needed for a fragment with deps.
    pub(crate) fn split_by_elem(&mut self) {
        self.split_by_elem = true;
    }

    fn ops_flushed(&self) -> usize {
        self.visible.len()
    }

    /// Ops processed so far, flushed or buffered.
    pub(crate) fn ops_len(&self) -> usize {
        self.ops_flushed() + self.group.len()
    }

    /// Close the current register.
    pub(crate) fn flush(&mut self) {
        if self.group.is_empty() {
            debug_assert!(self.group_incs.is_empty());
            return;
        }
        match self.group.iter().rposition(|g| g.succ == 0) {
            Some(t) => {
                self.top.append_n(false, t);
                self.top.append(true);
                self.top.append_n(false, self.group.len() - t - 1);
                self.text.append_n(None, t);
                self.text.append(Some(self.group[t].width));
                self.text.append_n(None, self.group.len() - t - 1);
            }
            None => {
                self.top.append_n(false, self.group.len());
                self.text.append_n(None, self.group.len());
            }
        }
        for g in &self.group {
            self.visible.append(g.succ == 0);
        }
        let mut next = 0;
        for &(i, total) in &self.group_totals {
            self.counter.append_n(None, i - next);
            self.counter.append(Some(total));
            next = i + 1;
        }
        self.counter.append_n(None, self.group.len() - next);
        for &v in &self.group_incs {
            self.inc.append(v);
        }
        for &m in &self.group_marks {
            self.marks.append(m);
        }
        self.group.clear();
        self.group_incs.clear();
        self.group_marks.clear();
        self.group_totals.clear();
        // successors share their target's register, so leftovers can never match
        self.counters.clear();
        self.shared_counters.clear();
    }

    #[allow(clippy::too_many_arguments)]
    fn process_op_parts(
        &mut self,
        obj: ObjId,
        id: OpId,
        mark_index: Option<MarkIndexBuilder>,
        inc_value: Option<i64>,
        obj_info: Option<ObjInfo>,
        succ_vis: u32,
        width: u32,
        total: Option<i64>,
    ) {
        self.mark_order.check_mark(obj, id, &mark_index);
        self.push_mark(mark_index);
        self.apply_increment(id, inc_value, true);

        if let Some(obj_info) = obj_info {
            self.obj_info.insert(id, obj_info);
            if self.split_by_elem {
                self.own_objs.insert(ObjId(id));
            }
        }

        if let Some(total) = total {
            self.group_totals.push((self.group.len(), total));
        }
        self.group.push(GroupOp {
            succ: succ_vis,
            width,
        });
    }

    /// Add `op` and its successors. With a `clock`, ops it does not cover are
    /// invisible and neither hide values nor add increments; the mark index
    /// lists every mark regardless. Call [`Self::flush`] between registers.
    pub(crate) fn process_op(&mut self, op: &Op<'_>, clock: Option<&Clock>) {
        let visible = clock.is_none_or(|clock| clock.covers(&op.id));
        let mark_index = op.mark_index();
        self.mark_order.process_mark_index(op, &mark_index);
        self.push_mark(mark_index);
        self.apply_increment(op.id, op.get_increment_value(), visible);

        if let Some(obj_info) = op.obj_info() {
            self.obj_info.insert(op.id, obj_info);
        }

        if let ScalarValue::Counter(n) = op.value {
            self.group_totals.push((self.group.len(), n));
        }
        self.group.push(GroupOp {
            succ: vis_num(op, clock),
            width: op.width(SequenceType::Text, self.text_encoding) as u32,
        });
        for succ in op.succ() {
            self.process_succ(op.is_counter(), succ);
        }
    }

    fn push_mark(&mut self, mark_index: Option<MarkIndexBuilder>) {
        let cache = &mut self.mark_cache;
        self.group_marks.push(mark_index.map(|m| m.into_idx(cache)));
    }

    fn apply_increment(&mut self, id: OpId, inc_value: Option<i64>, visible: bool) {
        let mut next = self.counters.remove(&id);
        let Some(i) = inc_value else {
            return;
        };
        while let Some(succ) = next {
            // a counter and its increments share a register
            self.group_incs[succ.inc_index as usize] = Some(i);
            if visible {
                let g = succ.op_index as usize;
                self.group[g].succ -= 1;
                if let Ok(at) = self.group_totals.binary_search_by_key(&g, |(at, _)| *at) {
                    let total = &mut self.group_totals[at].1;
                    *total = total.wrapping_add(i);
                }
            }
            next = succ
                .shared
                .map(|at| self.shared_counters[at.get() as usize - 1]);
        }
    }

    pub(crate) fn process_succ(&mut self, op_is_counter: bool, id: OpId) {
        if op_is_counter {
            let mut succ = CounterSucc {
                inc_index: self.group_incs.len() as u32,
                op_index: self.group.len() as u32 - 1,
                shared: None,
            };
            match self.counters.entry(id) {
                Entry::Vacant(v) => {
                    v.insert(succ);
                }
                Entry::Occupied(mut o) => {
                    let first = o.get_mut();
                    self.shared_counters.push(*first);
                    succ.shared = NonZeroU32::new(self.shared_counters.len() as u32);
                    *first = succ;
                }
            }
        }
        self.group_incs.push(None);
    }

    /// True if this run needs its ops materialized one at a time.
    fn is_rare(&self, run: &IndexRun) -> bool {
        run.action == Action::Mark
            || run.action == Action::Increment
            || ObjType::try_from(run.action).is_ok()
            || run.meta.type_code() == ValueType::Counter
            || !self.counters.is_empty()
    }

    /// Build the index from a loaded op set's columns.
    pub(crate) fn process_op_set(&mut self, op_set: &OpSet) -> Result<(), ReadOpError> {
        self.process_op_set_with(op_set, None)
    }

    /// [`Self::process_op_set`] for columns whose ops may belong to
    /// objects created outside them, in `known`.
    pub(crate) fn process_op_set_with(
        &mut self,
        op_set: &OpSet,
        known: Option<&ObjIndex>,
    ) -> Result<(), ReadOpError> {
        let rare = RareOps::new(
            OpIdIter::new(op_set.cols.id_actor.iter(), op_set.cols.id_ctr.iter()),
            super::MarkInfoIter::new(op_set.cols.mark_name.iter(), op_set.cols.expand.iter()),
            OpIdIter::new(op_set.cols.succ_actor.iter(), op_set.cols.succ_ctr.iter()),
            op_set.cols.value.iter(),
        );
        let elem = self.split_by_elem.then(|| ElemBounds {
            elems: super::op_iter::ElemIdIter::new(
                op_set.cols.key_actor.iter(),
                op_set.cols.key_ctr.iter(),
            ),
            ids: OpIdIter::new(op_set.cols.id_actor.iter(), op_set.cols.id_ctr.iter()),
            ids_pos: 0,
            span: None,
            peeked: None,
        });
        self.process_columns(
            ObjRunWalk::new(op_set.cols.obj_actor.iter(), op_set.cols.obj_ctr.iter()),
            op_set.cols.action.iter(),
            op_set.cols.value_meta.values().iter(),
            op_set.cols.succ_count.values().iter(),
            op_set.cols.insert.values().iter(),
            op_set.cols.key_str.iter(),
            rare,
            elem,
            known,
        )
    }

    /// Build the index by walking column run streams. Only rare ops
    /// (marks, object creation, increments, counters) are materialized.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn process_columns<'a, OA, OC, A, M, S, I, K>(
        &mut self,
        mut objs: ObjRunWalk<'a, OA, OC>,
        action: A,
        meta: M,
        succ: S,
        inserts: I,
        keys: K,
        mut rare: RareOps<'_>,
        elem: Option<ElemBounds<'_>>,
        known: Option<&ObjIndex>,
    ) -> Result<(), ReadOpError>
    where
        OA: RunSrc<'a, Option<crate::op_set2::ActorIdx>>,
        OC: RunSrc<'a, Option<u32>>,
        A: RunSrc<'a, Action>,
        M: RunSrc<'a, ValueMeta>,
        S: RunSrc<'a, u32>,
        I: RunSrc<'a, bool>,
        K: RunSrc<'a, Option<String>>,
    {
        let objrep = self.text_encoding.width("\u{fffc}") as u32;
        let mut iter = IndexIter::new(action, meta, succ);
        let mut bounds = BoundaryIter::new(inserts, keys, elem);
        let mut pos = 0;

        while let Some((obj, obj_len)) = objs.try_next_obj()? {
            let obj_type = self
                .obj_info
                .object_type(&obj)
                .or_else(|| known?.object_type(&obj));
            let seq = matches!(obj_type, Some(ObjType::List) | Some(ObjType::Text));
            let split = self.split_by_elem && !self.own_objs.contains(&obj);
            bounds.start_obj(seq, obj_len, split)?;

            while let Some((group_len, repeat)) = bounds.next_batch()? {
                if group_len == 1 && repeat > 1 {
                    let mut remaining = repeat;
                    while remaining > 0 {
                        let run = iter
                            .next_run(remaining)?
                            .ok_or(ReadOpError::MissingValue("index columns"))?;
                        remaining -= run.count;
                        if self.is_rare(&run) {
                            self.rare_run(&run, pos, obj, objrep, &mut rare, true)?;
                        } else {
                            self.stream_singletons(&run, objrep, &mut rare)?;
                        }
                        pos += run.count;
                    }
                } else {
                    for _ in 0..repeat {
                        let mut remaining = group_len;
                        while remaining > 0 {
                            let run = iter
                                .next_run(remaining)?
                                .ok_or(ReadOpError::MissingValue("index columns"))?;
                            remaining -= run.count;
                            if self.is_rare(&run) {
                                self.rare_run(&run, pos, obj, objrep, &mut rare, false)?;
                            } else {
                                self.buffer_run(&run, objrep, &mut rare)?;
                            }
                            pos += run.count;
                        }
                        self.flush();
                    }
                }
            }
        }
        Ok(())
    }

    /// The text width of the `i`th op of a non-mark run; mirrors `Op::width`.
    fn str_width(
        &mut self,
        run: &IndexRun,
        i: usize,
        objrep: u32,
        rare: &mut RareOps<'_>,
    ) -> Result<u32, ReadOpError> {
        if run.action != Action::Set {
            return Ok(objrep);
        }
        let len = run.meta.length();
        let value = rare.value_at(run.meta, run.raw_prefix as usize + i * len)?;
        Ok(match &value {
            ScalarValue::Str(s) => self.text_encoding.width(s) as u32,
            _ => objrep,
        })
    }

    fn stream_singletons(
        &mut self,
        run: &IndexRun,
        objrep: u32,
        rare: &mut RareOps<'_>,
    ) -> Result<(), ReadOpError> {
        debug_assert!(self.group.is_empty());
        let vis = vis_succ(run) == 0;
        self.visible.append_n(vis, run.count);
        self.counter.append_n(None, run.count);
        self.top.append_n(vis, run.count);
        self.marks.append_n(None, run.count);
        self.inc.append_n(None, run.count * run.succ as usize);
        if !vis {
            self.text.append_n(None, run.count);
        } else if run.meta.type_code() != ValueType::String {
            self.text.append_n(Some(objrep), run.count);
        } else if run.meta.length() <= 1 {
            // a string of at most one utf8 byte is that many ascii characters
            // wide in every encoding
            self.text
                .append_n(Some(run.meta.length() as u32), run.count);
        } else {
            for i in 0..run.count {
                let w = self.str_width(run, i, objrep, rare)?;
                self.text.append(Some(w));
            }
        }
        Ok(())
    }

    fn buffer_run(
        &mut self,
        run: &IndexRun,
        objrep: u32,
        rare: &mut RareOps<'_>,
    ) -> Result<(), ReadOpError> {
        if run.meta.type_code() == ValueType::String && run.meta.length() > 1 {
            for i in 0..run.count {
                let width = self.str_width(run, i, objrep, rare)?;
                self.group.push(GroupOp {
                    succ: vis_succ(run),
                    width,
                });
            }
        } else {
            let width = if run.meta.type_code() == ValueType::String {
                run.meta.length() as u32 // ascii, see above
            } else {
                objrep
            };
            self.group.extend(std::iter::repeat_n(
                GroupOp {
                    succ: vis_succ(run),
                    width,
                },
                run.count,
            ));
        }
        self.group_incs
            .extend(std::iter::repeat_n(None, run.count * run.succ as usize));
        self.group_marks
            .extend(std::iter::repeat_n(None, run.count));
        Ok(())
    }

    /// Fail on an increment by a non-number, which documents have always
    /// been allowed to hold.
    pub(crate) fn refusing_bad_increments(mut self) -> Self {
        self.refuse_bad_increments = true;
        self
    }

    /// With `singletons`, each op is its own register.
    fn rare_run(
        &mut self,
        run: &IndexRun,
        pos: usize,
        obj: ObjId,
        objrep: u32,
        rare: &mut RareOps<'_>,
        singletons: bool,
    ) -> Result<(), ReadOpError> {
        if self.refuse_bad_increments && run.action == Action::Increment && !run.meta.is_integer() {
            return Err(ColumnValidationError::NonNumericIncrement.into());
        }
        let len = run.meta.length();
        for i in 0..run.count {
            let p = pos + i;
            let id = rare.id_at(p)?;
            let value = rare.value_at(run.meta, run.raw_prefix as usize + i * len)?;

            // mirrors `Op::mark_index`
            let mark_index = if run.action == Action::Mark {
                match rare.mark_at(p)? {
                    Some(name) => Some(MarkIndexBuilder::Start(
                        id,
                        MarkData {
                            name: std::borrow::Cow::Owned(name.to_string()),
                            value: value.clone().into_owned(),
                        },
                    )),
                    None => Some(MarkIndexBuilder::End(id.prev())),
                }
            } else {
                None
            };

            // mirrors `OpBuilder::get_increment_value`
            let inc_value = match (run.action, &value) {
                (Action::Increment, ScalarValue::Int(n)) => Some(*n),
                (Action::Increment, ScalarValue::Uint(n)) => Some(*n as i64),
                _ => None,
            };

            let obj_info = ObjType::try_from(run.action).ok().map(|obj_type| ObjInfo {
                parent: obj,
                obj_type,
            });

            // mirrors `OpBuilder::width` / `as_str`
            let width = match (run.action, &value) {
                (Action::Mark, _) => 0,
                (Action::Set, ScalarValue::Str(s)) => self.text_encoding.width(s) as u32,
                _ => objrep,
            };

            let total = match value {
                ScalarValue::Counter(n) => Some(n),
                _ => None,
            };
            let is_counter = total.is_some();
            let succ_vis = vis_succ(run);

            self.process_op_parts(
                obj, id, mark_index, inc_value, obj_info, succ_vis, width, total,
            );

            if run.succ > 0 {
                if is_counter {
                    let start = run.succ_prefix as usize + i * run.succ as usize;
                    let end = start + run.succ as usize;
                    self.counters.reserve(run.succ as usize);
                    let mut next_id = rare.succ_ids.shift_next(start..end);
                    while let Some(succ_id) = next_id {
                        self.process_succ(true, succ_id);
                        next_id = rare.succ_ids.next();
                    }
                } else {
                    self.group_incs
                        .extend(std::iter::repeat_n(None, run.succ as usize));
                }
            }
            if singletons {
                self.flush();
            }
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> (Indexes, MarkOrderValidator) {
        self.flush();
        let text = hexane::PrefixColumn::from_column(self.text.into_column());
        let top = hexane::PrefixColumn::from_column(self.top.into_column());
        let visible: hexane::Column<bool> = self.visible.into_column();
        let inc: hexane::Column<Option<i64>> = self.inc.into_column();
        let counter: hexane::Column<Option<i64>> = self.counter.into_column();
        let mark = MarkIndexColumn::from_parts(
            hexane::PrefixColumn::from_column(self.marks.into_column()),
            self.mark_cache,
        );

        (
            Indexes {
                text,
                top,
                visible,
                inc,
                counter,
                mark,
                obj_info: self.obj_info,
            },
            self.mark_order,
        )
    }
}

impl Indexes {
    #[cfg(test)]
    pub(crate) fn assert_same(&self, other: &Self) {
        assert_eq!(
            self.visible.save(),
            other.visible.save(),
            "index drift: visible"
        );
        assert_eq!(self.top.save(), other.top.save(), "index drift: top");
        assert_eq!(self.text.save(), other.text.save(), "index drift: text");
        assert_eq!(self.inc.save(), other.inc.save(), "index drift: inc");
        assert_eq!(
            self.counter.save(),
            other.counter.save(),
            "index drift: counter"
        );
        self.mark.assert_same(&other.mark);
        assert_eq!(self.obj_info.0, other.obj_info.0, "index drift: obj_info");
    }
}

/// Element identity and op id at a row, for splitting sequence registers
/// in a fragment with deps: such a fragment can update an element it does
/// not contain, which the insert column alone would attach to the
/// register before it.
pub(crate) struct ElemBounds<'a> {
    elems: super::op_iter::ElemIdIter<'a>,
    ids: OpIdIter<'a>,
    /// row after the last one `ids` read
    ids_pos: usize,
    /// the span [`elem_run`](Self::elem_run) last measured, which the
    /// next call may ask for again
    span: Option<(usize, Option<ElemId>, usize)>,
    /// the row that ended the last span
    peeked: Option<(usize, Option<ElemId>)>,
}

impl ElemBounds<'_> {
    fn id_at(&mut self, pos: usize) -> Result<OpId, ReadOpError> {
        let skip = pos
            .checked_sub(self.ids_pos)
            .expect("ElemBounds::id_at went backwards");
        self.ids_pos = pos + 1;
        self.ids
            .maybe_try_nth(skip)?
            .ok_or(ReadOpError::MissingValue("id"))
    }

    /// The run of rows from `start` sharing one element id, capped at
    /// `max`: the id and the run's length.
    fn elem_run(
        &mut self,
        start: usize,
        max: usize,
    ) -> Result<(Option<ElemId>, usize), ReadOpError> {
        if let Some((s, elem, n)) = self.span {
            if s == start {
                return Ok((elem, n.min(max)));
            }
        }
        let first = match self.peeked.take() {
            Some((p, v)) if p == start => v,
            _ => self.elems.at(start)?,
        };
        let mut n = 1;
        while n < max {
            let next = self.elems.at(start + n)?;
            if next != first {
                self.peeked = Some((start + n, next));
                break;
            }
            n += 1;
        }
        self.span = Some((start, first, n));
        Ok((first, n))
    }
}

/// Yields the register lengths of the current object: key_str runs for
/// maps (runs are canonical, so each is one key), insert-run structure for
/// sequences, refined by [`ElemBounds`] when present.
struct BoundaryIter<'e, 'a, I, K>
where
    I: RunSrc<'a, bool>,
    K: RunSrc<'a, Option<String>>,
{
    inserts: RunHead<Rle<'a, bool, I>>,
    keys: RunHead<Rle<'a, Option<String>, K>>,
    /// items owed to each stream by objects that did not consult it
    insert_owed: usize,
    keys_owed: usize,
    seq: bool,
    /// ops left in the current object
    remaining: usize,
    /// pending trues from the current insert run; all but the last are
    /// singleton registers, the last stays open for its trailing falses
    ones: usize,
    /// rows pulled from the insert stream so far
    abs: usize,
    elem: Option<ElemBounds<'e>>,
    split: bool,
    /// non-insert rows of the current run not yet assigned to a register
    /// (split objects only)
    falses: usize,
    false_start: usize,
}

impl<'e, 'a, I, K> BoundaryIter<'e, 'a, I, K>
where
    I: RunSrc<'a, bool>,
    K: RunSrc<'a, Option<String>>,
{
    fn new(inserts: I, keys: K, elem: Option<ElemBounds<'e>>) -> Self {
        Self {
            inserts: RunHead::rle(inserts, "insert"),
            keys: RunHead::rle(keys, "key_str"),
            insert_owed: 0,
            keys_owed: 0,
            seq: false,
            remaining: 0,
            ones: 0,
            abs: 0,
            elem,
            split: false,
            falses: 0,
            false_start: 0,
        }
    }

    fn start_obj(&mut self, seq: bool, len: usize, split: bool) -> Result<(), ReadOpError> {
        debug_assert_eq!(self.remaining, 0);
        debug_assert_eq!(self.ones, 0);
        debug_assert_eq!(self.falses, 0);
        self.seq = seq;
        self.split = seq && split && self.elem.is_some();
        self.remaining = len;
        if seq {
            self.keys_owed += len;
        } else {
            self.insert_owed += len;
        }
        Ok(())
    }

    /// The next insert run, clipped to the current object.
    fn next_insert_run(&mut self) -> Result<Option<(bool, usize)>, ReadOpError> {
        self.inserts.skip(self.insert_owed)?;
        self.abs += self.insert_owed;
        self.insert_owed = 0;
        if self.remaining == 0 {
            return Ok(None);
        }
        let run = self.inserts.peek_some()?;
        let take = run.count.min(self.remaining);
        self.inserts.consume(take);
        self.remaining -= take;
        self.abs += take;
        Ok(Some((run.value, take)))
    }

    /// The next key run length, clipped to the current object.
    fn next_key_run(&mut self) -> Result<Option<usize>, ReadOpError> {
        self.keys.skip(self.keys_owed)?;
        self.keys_owed = 0;
        if self.remaining == 0 {
            return Ok(None);
        }
        let take = self.keys.peek_some()?.count.min(self.remaining);
        self.keys.consume(take);
        self.remaining -= take;
        Ok(Some(take))
    }

    /// The next batch of registers as `(len, repeat)`: `repeat` consecutive
    /// registers of `len` ops each. `repeat > 1` only when `len == 1`.
    fn next_batch(&mut self) -> Result<Option<(usize, usize)>, ReadOpError> {
        if self.seq {
            self.next_seq()
        } else {
            Ok(self.next_key_run()?.map(|count| (count, 1)))
        }
    }

    fn next_seq(&mut self) -> Result<Option<(usize, usize)>, ReadOpError> {
        loop {
            if self.ones > 1 {
                let repeat = self.ones - 1;
                self.ones = 1;
                return Ok(Some((1, repeat)));
            }
            if self.falses > 0 {
                return self.next_elem_span().map(Some);
            }
            match self.next_insert_run()? {
                Some((true, count)) => self.ones += count,
                Some((false, count)) => {
                    if self.split {
                        self.false_start = self.abs - count;
                        self.falses = count;
                        continue;
                    }
                    // `ones` is 0 only for a headless run
                    let result = self.ones + count;
                    self.ones = 0;
                    return Ok(Some((result, 1)));
                }
                None if self.ones > 0 => {
                    self.ones = 0;
                    return Ok(Some((1, 1)));
                }
                None => return Ok(None),
            }
        }
    }

    /// The next register out of the pending non-insert rows. Only the
    /// run's first span can continue the insert before it, and only if it
    /// names that insert.
    fn next_elem_span(&mut self) -> Result<(usize, usize), ReadOpError> {
        let start = self.false_start;
        let bounds = self.elem.as_mut().expect("split object without elem ids");
        let (elem, n) = bounds.elem_run(start, self.falses)?;
        if self.ones == 1 {
            let ins = bounds.id_at(start - 1)?;
            self.ones = 0;
            if elem != Some(ElemId(ins)) {
                // the insert is alone; this span is asked for again next call
                return Ok((1, 1));
            }
            self.falses -= n;
            self.false_start += n;
            return Ok((1 + n, 1));
        }
        self.falses -= n;
        self.false_start += n;
        Ok((n, 1))
    }
}

/// The action, value meta and succ count streams, advanced run-at-a-time.
struct IndexIter<'a, A, M, S>
where
    A: RunSrc<'a, Action>,
    M: RunSrc<'a, ValueMeta>,
    S: RunSrc<'a, u32>,
{
    action: RunHead<Rle<'a, Action, A>>,
    meta: RunHead<Rle<'a, ValueMeta, M>>,
    succ: RunHead<Rle<'a, u32, S>>,
    /// absolute succ-column offset at the current position
    succ_prefix: u64,
    /// absolute raw value byte offset at the current position
    raw_prefix: u64,
}

/// The successor count a row's visibility is judged by; `u32::MAX` means
/// never visible. A fragment's delete rows are dropped by the merge, so
/// they must never take `top`.
fn vis_succ(run: &IndexRun) -> u32 {
    match run.action {
        Action::Increment | Action::Delete => u32::MAX,
        _ => run.succ,
    }
}

/// A block of consecutive ops sharing one action, one value meta and one
/// succ count.
#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexRun {
    pub(crate) count: usize,
    pub(crate) action: Action,
    pub(crate) meta: ValueMeta,
    pub(crate) succ: u32,
    /// absolute succ-column offset of the first op's succ entries
    pub(crate) succ_prefix: u64,
    /// absolute raw value byte offset of the first op's value
    pub(crate) raw_prefix: u64,
}

impl<'a, A, M, S> IndexIter<'a, A, M, S>
where
    A: RunSrc<'a, Action>,
    M: RunSrc<'a, ValueMeta>,
    S: RunSrc<'a, u32>,
{
    fn new(action: A, meta: M, succ: S) -> Self {
        Self {
            action: RunHead::rle(action, "action"),
            meta: RunHead::rle(meta, "value_meta"),
            succ: RunHead::rle(succ, "succ_count"),
            succ_prefix: 0,
            raw_prefix: 0,
        }
    }

    /// The next run of at most `max` ops sharing action, meta and succ.
    fn next_run(&mut self, max: usize) -> Result<Option<IndexRun>, ReadOpError> {
        let (Some(action), Some(meta), Some(succ)) =
            (self.action.peek()?, self.meta.peek()?, self.succ.peek()?)
        else {
            return Ok(None);
        };
        let count = max.min(action.count).min(meta.count).min(succ.count);
        debug_assert!(count > 0);
        self.action.consume(count);
        self.meta.consume(count);
        self.succ.consume(count);

        let run = IndexRun {
            count,
            action: action.value,
            meta: meta.value,
            succ: succ.value,
            succ_prefix: self.succ_prefix,
            raw_prefix: self.raw_prefix,
        };
        self.succ_prefix += succ.value as u64 * count as u64;
        self.raw_prefix += meta.value.length() as u64 * count as u64;
        Ok(Some(run))
    }
}

/// Compress an iterator into [`hexane::Run`]s.
pub(crate) fn runs<T: PartialEq>(
    iter: impl Iterator<Item = T>,
) -> impl Iterator<Item = hexane::Run<T>> {
    let mut iter = iter.peekable();
    std::iter::from_fn(move || {
        let value = iter.next()?;
        let mut count = 1;
        while iter.next_if(|v| *v == value).is_some() {
            count += 1;
        }
        Some(hexane::Run { count, value })
    })
}

/// As [`vis_succ`], op by op.
fn vis_num(op: &Op<'_>, clock: Option<&Clock>) -> u32 {
    if op.is_inc() || op.action == Action::Delete {
        return u32::MAX;
    }
    match clock {
        None => op.succ().len() as u32,
        Some(clock) if !clock.covers(&op.id) => u32::MAX,
        Some(clock) => op.succ().filter(|id| clock.covers(id)).count() as u32,
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use crate::automerge::Automerge;
    use crate::tx::Transactable;
    use crate::{ObjType, ROOT};

    fn assert_builders_match<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        doc: &Automerge<H, S>,
    ) {
        let bytes = doc.save();
        let reloaded = Automerge::load(&bytes).unwrap();
        let op_set = reloaded.ops();

        let mut by_ops = op_set.index_builder();
        let mut last = None;
        for op in op_set.iter() {
            let next = Some((op.obj, op.elemid_or_key()));
            if last != next {
                by_ops.flush();
                last = next;
            }
            by_ops.process_op(&op, None);
        }
        let (ops_indexes, _) = by_ops.finish();

        let mut by_cols = op_set.index_builder();
        by_cols.process_op_set(op_set).unwrap();
        let (cols_indexes, _) = by_cols.finish();

        ops_indexes.assert_same(&cols_indexes);
    }

    #[test]
    fn column_index_builder_matches_op_index_builder() {
        use crate::marks::{ExpandMark, Mark};

        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        let text = tx.put_object(ROOT, "text", ObjType::Text).unwrap();
        tx.splice_text(&text, 0, 0, "hello wörld £5 <20").unwrap();
        tx.mark(
            &text,
            Mark::new("bold".into(), true, 2, 9),
            ExpandMark::After,
        )
        .unwrap();
        tx.splice_text(&text, 4, 3, "XY").unwrap();
        tx.unmark(&text, "bold", 3, 6, ExpandMark::After).unwrap();
        tx.commit();
        assert_builders_match(&doc);

        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        tx.put(ROOT, "c", crate::ScalarValue::Counter(10.into()))
            .unwrap();
        tx.increment(ROOT, "c", 5).unwrap();
        tx.increment(ROOT, "c", -3).unwrap();
        tx.put(ROOT, "d", crate::ScalarValue::Counter(1.into()))
            .unwrap();
        tx.put(ROOT, "d", 99).unwrap(); // overwrite counter with non-increment
        tx.commit();
        assert_builders_match(&doc);

        let mut doc1 = Automerge::new()
            .with_actor("aaaaaa".try_into().unwrap())
            .unwrap();
        let mut tx = doc1.transaction();
        let list = tx.put_object(ROOT, "list", ObjType::List).unwrap();
        tx.insert(&list, 0, 1).unwrap();
        tx.insert(&list, 1, 2).unwrap();
        tx.insert(&list, 2, 3).unwrap();
        let map = tx.put_object(ROOT, "map", ObjType::Map).unwrap();
        tx.put(&map, "k", "v").unwrap();
        tx.commit();
        let mut doc2 = doc1
            .fork()
            .with_actor("bbbbbb".try_into().unwrap())
            .unwrap();
        let mut tx = doc2.transaction();
        tx.put(&map, "k", "w").unwrap();
        tx.put(&list, 1, 20).unwrap();
        tx.commit();
        let mut tx = doc1.transaction();
        tx.put(&map, "k", "x").unwrap();
        tx.delete(&list, 0).unwrap();
        tx.commit();
        doc1.merge(&mut doc2).unwrap();
        assert_builders_match(&doc1);

        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        tx.put(ROOT, "a", "").unwrap();
        tx.put(ROOT, "b", "").unwrap();
        let text = tx.put_object(ROOT, "t", ObjType::Text).unwrap();
        tx.splice_text(&text, 0, 0, "ab").unwrap();
        tx.put(&text, 1, "").unwrap();
        tx.insert(&text, 0, "").unwrap();
        tx.insert(&text, 0, "").unwrap();
        tx.commit();
        assert_builders_match(&doc);

        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        let l = tx.put_object(ROOT, "l", ObjType::List).unwrap();
        tx.insert(&l, 0, crate::ScalarValue::Counter(0.into()))
            .unwrap();
        tx.increment(&l, 0, 7).unwrap();
        tx.commit();
        assert_builders_match(&doc);
    }

    #[test]
    fn a_make_op_with_a_string_value_is_as_wide_as_any_object() {
        use crate::ReadDoc;
        // a text object holding a map, whose make op has the value ""
        let bytes = hex::decode(
            "856f4a832bb9248001340001aa010100000008010402041304150534024203560370020001\
             7f0000017f0100017f007f0174000101017e04007e00060200",
        )
        .unwrap();
        let doc = crate::Automerge::load(&bytes).unwrap();
        let (_, text) = doc.get(ROOT, "t").unwrap().unwrap();
        assert_eq!(doc.length(&text), 1);
        assert_builders_match(&doc.0);
    }
}
