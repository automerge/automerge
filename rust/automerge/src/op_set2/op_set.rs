use super::parents::Parents;
use crate::actor::{ActorRemoval, ActorShift, ActorTable};
use crate::automerge::view::{ClockRange, ReadAt};
use crate::clock::Clock;
use crate::exid::ExId;
use crate::iter::tools::{BoolColumnSkipper, MergeIter, SkipIter, SkipWrap};
use crate::marks::{MarkSet, RichTextQueryState};
use crate::op_set2::op_set::index::Indexes;
use crate::storage::columns::BadColumnLayout;
use crate::storage::document::ReconstructError as LoadError;
use crate::storage::{columns::compression::Uncompressed, Document, RawColumns};
use crate::types;
use crate::types::{
    ActorId, ElemId, Export, Exportable, ObjId, ObjMeta, ObjType, OpId, Prop, SequenceType,
    TextEncoding,
};
use crate::AutomergeError;

use super::op::{Op, OpLike, SuccCursors, SuccInsert, TxOp};

use super::columns::Columns;

use super::types::{Action, ActorIdx, KeyRef, MarkData, OpType, ScalarValue};

use hexane::PackError;
use itertools::Itertools;

use std::borrow::Cow;
use std::cmp::Ordering;
use std::num::NonZeroUsize;
use std::ops::{Range, RangeBounds};

mod counter_index;
mod found_op;
mod index;
mod insert;
pub(crate) mod manifold;
mod mapped_column;
mod mark_index;
mod marks;
mod op_iter;
mod op_query;
mod row_copier;
mod row_runs;
mod run_head;
mod top_op;
mod visible;

pub(crate) use index::{IndexBuilder, MarkOrderValidator, ObjIndex, ObjInfo};

pub(crate) use crate::iter::{Keys, ListRange, MapRange, SpansInternal};

pub(crate) use counter_index::CounterIndex;
pub(crate) use found_op::OpsFoundIter;
pub(crate) use insert::InsertQuery;
pub(crate) use mapped_column::{ActorMap, MappedColumn, MappedIter};
pub(crate) use mark_index::{MarkIdx, MarkIndexBuilder, MarkIndexColumn};
pub(crate) use marks::{MarkIter, NoMarkIter};
pub(crate) use op_iter::{
    ActionIter, ActionValueIter, CtrWalker, InsertIter, KeyIter, MarkInfoIter, ObjIdIter, OpIdIter,
    OpIter, ReadOpError, SuccIterIter, SuccWalker, ValueIter, WidthIter,
};
pub(crate) use op_query::{FixCounters, OpQuery, OpQueryTerm};
pub(crate) use row_copier::RowCopier;
pub(crate) use row_runs::{IdRun, RowRun, RowRuns, Steps};
pub(crate) use top_op::{TopIter, TopOps};
pub(crate) use visible::{VisIter, VisibleOpIter};

pub(crate) type InsertAcc<'a> = hexane::PrefixIter<'a, bool>;

#[derive(Debug, Clone)]
pub(crate) struct OpSet {
    pub(crate) actors: ActorTable,
    pub(crate) obj_info: ObjIndex,
    cols: Columns,
    pub(crate) text_encoding: TextEncoding,
}

impl OpSet {
    #[cfg(test)]
    pub(crate) fn debug_cmp(&self, other: &Self) {
        self.cols.debug_cmp(&other.cols)
    }

    /// Panics if an index differs from one rebuilt from the op columns
    /// under `mask`.
    #[cfg(test)]
    pub(crate) fn validate_indexes(&self, mask: Option<&Clock>) {
        let (fresh, _) = self.indexes_under(mask, |_| false);
        let index = &self.cols.index;
        assert!(
            index.text.values().iter().eq(fresh.text.values().iter()),
            "text index diverges from rebuild"
        );
        assert!(
            index.top.values().iter().eq(fresh.top.values().iter()),
            "top index diverges from rebuild"
        );
        assert!(
            index.visible.iter().eq(fresh.visible.iter()),
            "visible index diverges from rebuild"
        );
        assert!(
            index.inc.iter().eq(fresh.inc.iter()),
            "inc index diverges from rebuild"
        );
        assert!(
            index.counter.iter().eq(fresh.counter.iter()),
            "counter index diverges from rebuild"
        );
        assert!(
            index.mark.iter().eq(fresh.mark.iter()),
            "mark index diverges from rebuild"
        );
        assert_eq!(
            *self.obj_info.0, *fresh.obj_info.0,
            "obj info diverges from rebuild"
        );
    }

    #[cfg(test)]
    pub(crate) fn save_checkpoint(&self) -> std::collections::HashMap<&'static str, Vec<u8>> {
        self.cols.save_checkpoint()
    }

    #[cfg(test)]
    pub(crate) fn from_actors(actors: Vec<ActorId>, encoding: TextEncoding) -> Self {
        OpSet {
            actors: ActorTable::from_actors(actors),
            cols: Columns::default(),
            obj_info: ObjIndex::default(),
            text_encoding: encoding,
        }
    }

    pub(crate) fn dump(&self) {
        log!("OpSet");
        log!("  len: {}", self.len());
        log!("  actors: {:?}", self.actors);
        self.cols.dump();
    }

    pub(crate) fn parents<'a>(&'a self, obj: ObjId, read: ReadAt<'a>) -> Parents<'a> {
        Parents {
            obj,
            ops: self,
            read,
        }
    }

    /// The current total of the counter op at `pos`, or `None` if the op at
    /// `pos` is not a counter.
    ///
    /// Authoritative for current reads only: the index is built under the
    /// write-frontier mask, so a masked increment is already excluded, but a
    /// historical read must sum against its own clock
    /// ([`Op::fix_counter`]).
    pub(crate) fn counter_total_at(&self, pos: usize) -> Option<i64> {
        self.cols.index.counter.get(pos)
    }

    pub(crate) fn index_builder(&self) -> IndexBuilder {
        IndexBuilder::new(self.text_encoding)
    }

    /// With no op hidden.
    pub(crate) fn build_indexes(&self) -> Result<Indexes, ReadOpError> {
        let mut builder = self.index_builder();
        builder.process_op_set(self, None)?;
        let (indexes, _) = builder.finish();
        #[cfg(any(test, feature = "slow_path_assertions"))]
        indexes.assert_same(&self.indexes_under(None, |_| false).0);
        Ok(indexes)
    }

    pub(crate) fn reset_top(&mut self, range: Range<usize>) {
        let top = self.cols.index.top.values().iter_range(range.clone());
        let vis = self.cols.index.visible.iter_range(range.clone());

        let mut conflicts = vec![];
        let mut expose = None;
        let mut last_t = None;
        for (i, (v, t)) in vis.zip(top).enumerate() {
            if t {
                assert!(v);
                if let Some(n) = last_t {
                    conflicts.push(n);
                }
                last_t = Some(i);
                expose = None;
            } else if v {
                if let Some(n) = last_t {
                    conflicts.push(n);
                }
                last_t = None;
                expose = Some(i);
            }
        }

        for n in conflicts {
            self.conflict(range.start + n)
        }

        if let Some(n) = expose {
            self.expose(range.start + n)
        }
    }

    pub(crate) fn conflict(&mut self, pos: usize) {
        const NONE: Option<u32> = None;
        self.cols.index.top.splice(pos, 1, [false]);
        // Make sure losing ops are not contributing width to the text sequence length.
        self.cols.index.text.splice(pos, 1, [NONE]);
        self.cols.index.dirty.splice(pos, 1, [true]);
    }

    pub(crate) fn expose(&mut self, pos: usize) {
        self.cols.index.top.splice(pos, 1, [true]);
        self.cols.index.dirty.splice(pos, 1, [true]);
        // Note we alwasy set the exposed widht using the text type, as the text
        // index is only used for text width. Non-text ops are never measured
        // anyway. We could alternatively require the caller pass the object type
        // and just not set the width for non-text ops, but we haven't done that
        // here.
        let width = self
            .get(pos)
            .map(|op| op.width(SequenceType::Text, self.text_encoding) as u32);
        self.cols.index.text.splice(pos, 1, [width]);
    }

    pub(crate) fn validate(
        bytes: usize,
        cols: &RawColumns<Uncompressed>,
    ) -> Result<RawColumns<Uncompressed>, BadColumnLayout> {
        Columns::validate(bytes, cols)
    }

    pub(crate) fn validate_op_order(&self) -> bool {
        let mut stepper = Default::default();
        for op in self.iter() {
            if !op.step(&mut stepper) {
                return false;
            }
        }
        true
    }

    pub(crate) fn validate_top_index(&self) -> bool {
        let _top = &self.cols.index.top;
        let _visible = &self.cols.index.visible;

        assert_eq!(_top.len(), _visible.len());
        assert_eq!(_top.len(), self.len());

        let top_iter = _top.values().iter();
        let vis_iter = _visible.iter();
        let op_iter = self.iter();

        let mut last_op = None;
        let mut first_top = None;
        let mut last_vis = None;

        for ((top, vis), op) in top_iter.zip(vis_iter).zip(op_iter) {
            let this_op = Some((op.obj, op.elemid_or_key()));

            if this_op != last_op {
                assert_eq!(first_top, last_vis);
                last_op = this_op;
                first_top = None;
                last_vis = None;
            }

            if top {
                assert!(vis);
                if first_top.is_none() {
                    first_top = Some(op.pos);
                }
            }
            if vis {
                last_vis = Some(op.pos);
            }
        }
        assert_eq!(first_top, last_vis);
        true
    }

    pub(crate) fn set_indexes(&mut self, indexes: Indexes) {
        assert_eq!(indexes.text.len(), self.len());
        assert_eq!(indexes.top.len(), self.len());
        assert_eq!(indexes.mark.len(), self.len());
        assert_eq!(indexes.counter.len(), self.len());
        assert_eq!(indexes.visible.len(), self.len());
        assert_eq!(indexes.inc.len(), self.cols.sub_len());

        self.cols.index.text = indexes.text;
        self.cols.index.top = indexes.top;
        self.cols.index.visible = indexes.visible;
        self.cols.index.inc = indexes.inc;
        self.cols.index.mark = indexes.mark;
        self.cols.index.counter = indexes.counter;
        self.obj_info = indexes.obj_info;
        // A rebuild over the same rows keeps the live dirty bits; a new op
        // set has no diff cursor yet, so everything it shows is new.
        if self.cols.index.dirty.len() != self.len() {
            self.cols.index.dirty = self.cols.index.visible.clone();
        }
    }

    #[cfg(test)]
    pub(crate) fn mark_dirty(&mut self, pos: usize) {
        self.cols
            .index
            .dirty
            .edit()
            .seek(pos)
            .replace(|_| true)
            .finish();
    }

    /// The indexes now describe the view an incremental diff will start from.
    pub(crate) fn clear_dirty(&mut self) {
        self.cols.index.dirty = hexane::Column::fill(self.len(), false);
    }

    pub(crate) fn mark_all_dirty(&mut self) {
        self.cols.index.dirty = hexane::Column::fill(self.len(), true);
    }

    /// Marks exactly the visible rows dirty: an incremental diff will start
    /// from an empty document.
    pub(crate) fn mark_all_visible_dirty(&mut self) {
        self.cols.index.dirty = self.cols.index.visible.clone();
    }

    /// Marks `rows` dirty if they are visible: a successor can only change
    /// what a visible row shows, so rows already hidden stay clean.
    fn mark_visible_rows_dirty(&mut self, rows: impl Iterator<Item = usize>) {
        let mut rows: Vec<usize> = rows.collect();
        rows.sort_unstable();
        rows.dedup();
        let index = &mut self.cols.index;
        let mut visible = index.visible.iter();
        let mut marks = index.dirty.edit();
        for pos in rows {
            visible.advance_to(pos);
            if visible.next() == Some(true) {
                marks.seek(pos).replace(|_| true);
            }
        }
        marks.finish();
    }

    #[cfg(test)]
    pub(crate) fn dirty_positions(&self) -> impl Iterator<Item = usize> {
        self.dirty_runs().flatten()
    }

    pub(crate) fn dirty_runs(&self) -> impl Iterator<Item = Range<usize>> {
        let mut out: Vec<Range<usize>> = vec![];
        let mut pos = 0;
        let mut iter = self.cols.index.dirty.iter();
        while let Some(run) = iter.next_run() {
            let start = pos;
            pos += run.count;
            if run.value {
                match out.last_mut() {
                    Some(last) if last.end == start => last.end = pos,
                    _ => out.push(start..pos),
                }
            }
        }
        out.into_iter()
    }

    pub(crate) fn obj_range_containing(&self, pos: usize) -> Option<(ObjId, Range<usize>)> {
        if pos >= self.len() {
            return None;
        }
        let ctr = self.cols.obj_ctr.get(pos)?;
        let actor = self.cols.obj_actor.get(pos)?;
        let obj = ObjId::load(ctr.map(u64::from), actor)?;
        Some((obj, self.scope_to_obj(&obj)))
    }

    /// The contiguous run of ops sharing the map key of the op at `pos`,
    /// clamped to `obj_range`. O(log n).
    pub(crate) fn map_key_register_at_pos(
        &self,
        pos: usize,
        obj_range: Range<usize>,
    ) -> Range<usize> {
        let Some(key) = self.cols.key_str.get(pos) else {
            return pos..pos;
        };
        self.cols.key_str.scope_to_value(key, obj_range)
    }

    /// `range` (within `obj_range`) widened to whole sequence registers.
    pub(crate) fn expand_to_seq_register_boundaries(
        &self,
        range: Range<usize>,
        obj_range: Range<usize>,
    ) -> Range<usize> {
        if range.is_empty() {
            return range;
        }
        let start = self
            .list_register_at_pos(range.start, obj_range.clone())
            .start;
        let end = self.list_register_at_pos(range.end - 1, obj_range).end;
        start..end.max(range.end)
    }

    pub(crate) fn map_range_is_on_key_boundaries(
        &self,
        range: &Range<usize>,
        obj_range: Range<usize>,
    ) -> bool {
        self.is_on_register_boundaries(range, obj_range, Self::map_key_register_at_pos)
    }

    pub(crate) fn list_range_is_on_register_boundaries(
        &self,
        range: &Range<usize>,
        obj_range: Range<usize>,
    ) -> bool {
        self.is_on_register_boundaries(range, obj_range, Self::list_register_at_pos)
    }

    fn is_on_register_boundaries(
        &self,
        range: &Range<usize>,
        obj_range: Range<usize>,
        register_at: fn(&Self, usize, Range<usize>) -> Range<usize>,
    ) -> bool {
        if range.is_empty() {
            return true;
        }
        if register_at(self, range.start, obj_range.clone()).start != range.start {
            return false;
        }
        range.end >= obj_range.end || register_at(self, range.end, obj_range).start == range.end
    }

    pub(crate) fn list_index_at(&self, obj_start: usize, pos: usize) -> usize {
        let top = &self.cols.index.top;
        top.get_prefix(pos) - top.get_prefix(obj_start)
    }

    pub(crate) fn text_index_at(&self, obj_start: usize, pos: usize) -> usize {
        let text = &self.cols.index.text;
        (text.get_prefix(pos) - text.get_prefix(obj_start)) as usize
    }

    pub(crate) fn mark_index(&self) -> &MarkIndexColumn {
        &self.cols.index.mark
    }

    pub(crate) fn splice_objects<O: OpLike>(&mut self, ops: &[O]) {
        for op in ops {
            if let Some(obj_info) = op.obj_info() {
                self.obj_info.insert(op.id(), obj_info);
            }
        }
    }

    #[inline(never)]
    pub(crate) fn splice<O: OpLike>(&mut self, pos: usize, ops: &[O]) -> usize {
        let added = self.cols.splice(pos, ops, self.text_encoding);
        self.splice_objects(ops);
        added
    }

    /// Check [`CounterIndex`] against a slow re-sum of every op's successors.
    ///
    /// `mask` is the current write-frontier clock, if any; masked increments
    /// must not be counted. Wired into the `slow_path_assertions` checks at
    /// the mutation boundaries (local op, rollback, batch apply).
    #[cfg(any(test, feature = "slow_path_assertions"))]
    pub(crate) fn assert_counter_index_matches(&self, mask: Option<&Clock>) {
        self.cols.index.counter.assert_matches(self, mask);
    }

    pub(crate) fn undo_op(&mut self, op: &TxOp) {
        if !op.undo.is_empty() {
            self.undo_succ(&op.undo);
        }
        self.cols.remove_ops(op.pos, &[op]);
        if op.obj_info().is_some() {
            self.obj_info.remove(op.id());
        }
        if let Some(range) = &op.reset_range {
            self.reset_top(range.clone());
        }
    }

    pub(crate) fn add_succ(&mut self, s: manifold::DocSucc) {
        if s.is_empty() {
            return;
        }
        let splices = || s.splices.iter().cloned();
        let map = self.cols.actor_map().clone();
        self.cols
            .succ_actor
            .copy_ranges(MappedColumn::from_logical_values(s.actors, map), splices());
        self.cols
            .succ_ctr
            .copy_ranges(hexane::DeltaColumn::from_values(s.ctrs), splices());
        self.cols
            .index
            .inc
            .copy_ranges(hexane::Column::from_values(s.incs), splices());

        let counts = hexane::Column::from_values(s.counts.iter().map(|(_, c)| *c).collect());
        let changed_rows = || replace_each_row(s.counts.iter().map(|(pos, _)| *pos));
        self.cols
            .succ_count
            .copy_ranges(hexane::PrefixColumn::from_column(counts), changed_rows());
        self.mark_visible_rows_dirty(s.counts.iter().map(|(pos, _)| *pos));

        self.cols.index.counter.add_increments(&s.incs_by_row);

        if !s.clears.is_empty() {
            let n = s.clears.len();
            let clear_splices = || replace_each_row(s.clears.iter().copied());
            self.cols
                .index
                .visible
                .copy_ranges(hexane::Column::from_values(vec![false; n]), clear_splices());
            self.cols.index.top.copy_ranges(
                hexane::PrefixColumn::from_values(vec![false; n]),
                clear_splices(),
            );
            self.cols.index.text.copy_ranges(
                hexane::PrefixColumn::from_values(vec![None::<u32>; n]),
                clear_splices(),
            );
        }
    }

    pub(crate) fn add_succ_with_undo(&mut self, op_pos: &[SuccInsert]) -> Vec<SuccUndo> {
        self.mark_visible_rows_dirty(op_pos.iter().map(|i| i.pos));
        let mut undo = vec![];
        let mut succ_inc = 0;
        let mut last_pos = None;
        let mut expose = false;
        let mut delete = false;
        for i in op_pos.iter().rev() {
            if last_pos == Some(i.pos) {
                succ_inc += 1;
            } else {
                last_pos = Some(i.pos);
                succ_inc = 1;
            }
            self.cols
                .succ_count
                .splice(i.pos, 1, [(i.len + succ_inc) as u32]);
            self.cols.succ_actor.splice(i.sub_pos, 0, [i.id.actoridx()]);
            self.cols
                .succ_ctr
                .splice(i.sub_pos, 0, [i.id.counter() as u32]);
            self.cols.index.inc.splice(i.sub_pos, 0, [i.inc]);
            self.cols.index.counter.add_succ(i);
            if i.masked {
                undo.push(SuccUndo::new(*i, None, None, None));
            } else if i.inc.is_none() {
                delete = true;
                let visible = self.cols.index.visible.get(i.pos);
                let text = self.cols.index.text.values().get(i.pos);
                let top = self.cols.index.top.values().get(i.pos);
                undo.push(SuccUndo::new(*i, visible, text, top));
                self.cols.index.visible.splice(i.pos, 1, [false]);
                self.cols.index.text.splice(i.pos, 1, [None::<u32>]);
                self.cols.index.top.splice(i.pos, 1, [false]);
            } else if delete && !expose {
                expose = true;
                let top = self.cols.index.top.values().get(i.pos);
                undo.push(SuccUndo::new(*i, None, None, top));
                self.cols.index.top.splice(i.pos, 1, [true]);
            } else {
                undo.push(SuccUndo::new(*i, None, None, None));
            }
        }
        undo
    }

    pub(crate) fn undo_succ(&mut self, op_pos: &[SuccUndo]) {
        for undo in op_pos.iter().rev() {
            let i = undo.succ;
            self.cols.succ_count.splice(i.pos, 1, [i.len as u32]);
            self.cols
                .succ_actor
                .splice(i.sub_pos, 1, std::iter::empty::<ActorIdx>());
            self.cols
                .succ_ctr
                .splice(i.sub_pos, 1, std::iter::empty::<u32>());
            self.cols
                .index
                .inc
                .splice(i.sub_pos, 1, std::iter::empty::<Option<i64>>());
            self.cols.index.counter.undo_succ(&i);
            if let Some(vis) = undo.visible {
                self.cols.index.visible.splice(i.pos, 1, [vis]);
            }
            if let Some(text) = undo.text {
                self.cols.index.text.splice(i.pos, 1, [text]);
            }
            if let Some(top) = undo.top {
                self.cols.index.top.splice(i.pos, 1, [top]);
            }
        }
    }

    pub(crate) fn parent_object(&self, child: &ObjId, read: &ReadAt<'_>) -> Option<Parent> {
        let (op, visible) = self.find_op_by_id_and_vis(child.id()?, read)?;
        let obj = op.obj;
        let typ = self.object_type(&obj)?;
        let prop = match op.key {
            KeyRef::Map(k) => Prop::Map(k.to_string()),
            KeyRef::Seq(_) => {
                let seq_type = match typ {
                    ObjType::List => SequenceType::List,
                    ObjType::Text => SequenceType::Text,
                    _ => panic!("unexpected object type {:?} for seq key {:?}", typ, op.key),
                };
                let index = self.seek_list_opid(&op.obj, op.id, seq_type, read)?.index;
                Prop::Seq(index)
            }
        };
        Some(Parent {
            typ,
            obj: op.obj,
            prop,
            visible,
        })
    }

    pub(crate) fn keys<'a>(&'a self, obj: &ObjId, read: ReadAt<'_>) -> Keys<'a> {
        Keys::new(self, self.top_ops(obj, read))
    }

    pub(crate) fn spans<'a>(&'a self, obj: &ObjId, read: ReadAt<'a>) -> SpansInternal<'a> {
        let range = self.scope_to_obj(obj);
        SpansInternal::new(self, range, read, self.text_encoding)
    }

    pub(crate) fn list_range<'a, R: RangeBounds<usize>>(
        &'a self,
        obj: &ObjId,
        range: R,
        read: ReadAt<'a>,
    ) -> ListRange<'a> {
        let obj_range = self.scope_to_obj(obj);
        ListRange::new(self, obj_range, read, range)
    }

    pub(crate) fn map_range<'a, R: RangeBounds<String>>(
        &'a self,
        obj: &ObjId,
        range: R,
        read: ReadAt<'a>,
    ) -> MapRange<'a> {
        let obj_range = self.scope_to_obj(obj);

        let scope = |s: &str| self.cols.key_str.scope_to_value(Some(s), obj_range.clone());

        let start = match range.start_bound() {
            std::ops::Bound::Unbounded => obj_range.start,
            std::ops::Bound::Included(s) => scope(s.as_str()).start,
            std::ops::Bound::Excluded(s) => scope(s.as_str()).end,
        };

        let end = match range.end_bound() {
            std::ops::Bound::Unbounded => obj_range.end,
            std::ops::Bound::Included(s) => scope(s.as_str()).end,
            std::ops::Bound::Excluded(s) => scope(s.as_str()).start,
        };

        MapRange::new(self, start..end, read)
    }

    pub(crate) fn len(&self) -> usize {
        self.cols.len()
    }

    pub(crate) fn seq_length(
        &self,
        obj: &ObjId,
        text_encoding: TextEncoding,
        read: &ReadAt<'_>,
    ) -> usize {
        let range = self.scope_to_obj(obj);
        let typ = self.object_type(obj).unwrap_or(ObjType::Map);
        if typ == ObjType::Text {
            if read.historical().is_none() {
                self.cols.index.text.sum_range(range.clone()) as usize
            } else {
                self.action_value_iter(range.clone(), read.historical_slow())
                    .map(|(action, value, _)| match (action, &value) {
                        (Action::Set, ScalarValue::Str(s)) => text_encoding.width(s),
                        (Action::Mark, _) => 0,
                        _ => text_encoding.width("\u{fffc}"),
                    })
                    .sum()
            }
        } else if typ == ObjType::List {
            let insert = self
                .cols
                .insert
                .iter_range(range.clone())
                .map(|pv| pv.total());
            self.count_visible_registers(insert, read.historical(), range)
        } else {
            let key = self.cols.key_str.iter_range(range.clone());
            self.count_visible_registers(key, read.historical(), range)
        }
    }

    fn count_visible_registers<I>(
        &self,
        registers: I,
        clock: Option<&Clock>,
        range: Range<usize>,
    ) -> usize
    where
        I: Iterator + std::fmt::Debug + Clone,
        I::Item: PartialEq,
    {
        if clock.is_some() {
            let vis = VisIter::new(self, clock, range);
            SkipIter::new(registers, vis).dedup().count()
        } else {
            // read the index directly: going through VisIter dispatches on its
            // variant for every op, which is most of the work in this loop
            let visible = self.cols.index.visible.iter_range(range.clone());
            let vis = BoolColumnSkipper::new(visible, range);
            SkipIter::new(registers, vis).dedup().count()
        }
    }

    pub(crate) fn query_insert_at_text(
        &self,
        obj: &ObjId,
        index: NonZeroUsize,
    ) -> Option<QueryNth> {
        let range = self.scope_to_obj(obj);

        let mut text_iter = self.cols.index.text.iter_range(range.clone());
        let tx = text_iter.advance_prefix((index.get() - 1) as u64)?;

        let index = tx.delta as usize + tx.pv.value.unwrap_or(0) as usize;

        let (mut elemid, pos) = self.elemid_at(tx.pos, range.end)?;
        text_iter.advance_by(pos - tx.pos);

        let pre_marks_pos = pos;
        let pos = self.scan_for_sticky_marks(text_iter, pos).unwrap_or(pos);
        if pos != pre_marks_pos {
            elemid = self.elemid_at(pos, range.end)?.0;
        }

        Some(QueryNth {
            pos: pos + 1,
            index,
            elemid,
        })
    }

    fn scan_for_sticky_marks(
        &self,
        mut text_iter: hexane::PrefixIter<'_, Option<u32>>,
        mut pos: usize,
    ) -> Option<usize> {
        let end = text_iter.end_pos();
        let mut expand = self.cols.expand.iter();
        let mut marks = self.cols.index.mark.iter();
        let mut found: Vec<(MarkIdx, usize)> = vec![];

        while let Some(run) = text_iter.next_run() {
            match run.value.value {
                None => (), // deleted chars
                Some(0) => {
                    for i in 0..run.count {
                        let p = pos + i + 1;
                        // Zero-width text-index entries can be sticky mark ops,
                        // but they can also be visible text elements such as an
                        // empty string scalar. Only mark ops are transparent for
                        // this scan; a visible non-mark element is a real insertion
                        // boundary.
                        if self.get(p).is_some_and(|op| !op.is_mark()) {
                            return found.last().map(|p| p.1);
                        }
                        let e = expand.shift_next(p..end)?;
                        if let Some(Some(m)) = marks.shift_next(p..end) {
                            // can't insert between mark start/end pair
                            if let MarkIdx::End(id) = m {
                                if let Some(j) =
                                    found.iter().position(|m| m.0 == MarkIdx::Start(id))
                                {
                                    found.truncate(j);
                                    continue;
                                }
                            }
                            if matches!(
                                (m, e),
                                (MarkIdx::Start(_), true) | (MarkIdx::End(_), false)
                            ) {
                                found.push((m, p));
                            }
                        }
                    }
                }
                _ => break, // end
            }
            pos += run.count;
        }

        found.last().map(|p| p.1)
    }

    pub(crate) fn query_insert_at_list(
        &self,
        obj: &ObjId,
        index: NonZeroUsize,
    ) -> Option<QueryNth> {
        let range = self.scope_to_obj(obj);

        let mut top_iter = self.cols.index.top.iter_range(range.clone());
        let tx = top_iter.advance_prefix(index.get() - 1)?;

        let iter = self.iter_range(&(tx.pos..range.end));
        let mut query = InsertQuery::new(
            iter,
            index.get(),
            SequenceType::List,
            self.text_encoding,
            None,
        );
        query.resolve(index.get() - 1).ok()
    }

    pub(crate) fn query_insert_at(
        &self,
        obj: &ObjId,
        index: usize,
        seq_type: SequenceType,
        read: &ReadAt<'_>,
    ) -> Result<QueryNth, AutomergeError> {
        if read.historical().is_none() && index > 0 {
            let index = NonZeroUsize::new(index).unwrap();
            let query = if seq_type == SequenceType::List {
                self.query_insert_at_list(obj, index)
            } else {
                self.query_insert_at_text(obj, index)
            };
            if let Some(q) = query {
                #[cfg(feature = "slow_path_assertions")]
                assert_eq!(
                    Ok(&q),
                    InsertQuery::new(
                        self.iter_obj(obj),
                        index.get(),
                        seq_type,
                        self.text_encoding,
                        read.historical_slow().cloned(),
                    )
                    .resolve(0)
                    .as_ref()
                );
                return Ok(q);
            }
        }
        InsertQuery::new(
            self.iter_obj(obj),
            index,
            seq_type,
            self.text_encoding,
            read.historical_slow().cloned(),
        )
        .resolve(0)
    }

    pub(crate) fn seek_ops_by_map_key<'a>(
        &'a self,
        obj: &ObjId,
        key: &str,
        read: &ReadAt<'_>,
    ) -> OpsFound<'a> {
        let range = self.prop_range(obj, key);
        let iter = self.iter_range(&range);
        let end_pos = iter.end_pos();
        let ops = iter.visible(self, read).collect::<Vec<_>>();
        assert_eq!(end_pos, range.end);
        OpsFound {
            index: 0,
            ops,
            range,
            end_pos,
        }
    }

    // TODO called only needs op ids, width, elemid,
    // this could touch a lot less data
    pub(crate) fn seek_ops_by_index<'a>(
        &'a self,
        obj: &ObjId,
        index: usize,
        seq_type: SequenceType,
        read: &ReadAt<'_>,
    ) -> OpsFound<'a> {
        if let Some(clock) = read.historical() {
            self.seek_ops_by_index_slow(obj, index, seq_type, Some(clock))
        } else {
            let found = if seq_type == SequenceType::List {
                self.seek_list_ops_by_index_fast(obj, index, read)
            } else {
                self.seek_text_ops_by_index_fast(obj, index, read)
            };
            #[cfg(feature = "slow_path_assertions")]
            {
                let slow =
                    self.seek_ops_by_index_slow(obj, index, seq_type, read.historical_slow());
                assert_eq!(found, slow, "fast != slow");
            }
            found
        }
    }

    pub(crate) fn seek_ops_by_index_slow<'a>(
        &'a self,
        obj: &ObjId,
        index: usize,
        seq_type: SequenceType,
        clock: Option<&Clock>,
    ) -> OpsFound<'a> {
        let sub_iter = self.iter_obj(obj);
        let end = sub_iter.range.end;
        let mut end_pos = sub_iter.pos();
        let iter = OpsFoundIter::new(sub_iter.no_marks(), clock.cloned());
        let mut len = 0;
        let mut range = end_pos..end_pos;
        for mut ops in iter {
            let width = ops.width(seq_type, self.text_encoding);
            if len + width > index {
                ops.index = len;
                return ops;
            }
            len += width;
            end_pos = ops.end_pos;
            range = ops.range;
        }
        assert_eq!(range.end, end_pos);
        OpsFound {
            index,
            ops: vec![],
            end_pos: end,
            range: end..end,
        }
    }

    fn list_register_at_pos(&self, pos: usize, range: Range<usize>) -> Range<usize> {
        let mut iter = self.cols.insert.iter_range(0..range.end);
        let at_pos = iter.nth(pos);
        let next_run = iter.next_run();
        match (at_pos, next_run) {
            (Some(pv), Some(run)) if pv.value && !run.value.value => pos..pos + run.count + 1,
            (Some(pv), _) if pv.value => pos..pos + 1,
            (Some(pv), run) => {
                let start = self.cols.insert.get_index_for_total(pv.total());
                match run {
                    Some(run) if !run.value.value => start..pos + run.count + 1,
                    _ => start..pos + 1,
                }
            }
            _ => pos..pos,
        }
    }

    pub(crate) fn seek_list_ops_by_index_fast<'a>(
        &'a self,
        obj: &ObjId,
        index: usize,
        read: &ReadAt<'_>,
    ) -> OpsFound<'a> {
        let range = self.scope_to_obj(obj);

        let mut top_iter = self.cols.index.top.iter_range(range.clone());
        if let Some(tx) = top_iter.advance_prefix(index) {
            let range = self.list_register_at_pos(tx.pos, range);
            let end_pos = range.end;
            let ops = self.iter_range(&range).visible(self, read).collect();
            OpsFound {
                index,
                ops,
                range,
                end_pos,
            }
        } else {
            let end_pos = range.end;
            OpsFound {
                index,
                ops: vec![],
                range: end_pos..end_pos,
                end_pos,
            }
        }
    }

    /// Returns true if `op`, for text register selection, is visible.
    ///
    /// When `filter` is `None` this is equivalent to the `op` having no
    /// successors.
    ///
    /// Otherwise, `op` must be covered by `filter`, and no successor that
    /// overwrites or deletes it may be covered. Increment successors do not
    /// hide `op`.
    fn text_register_visible(op: &Op<'_>, filter: Option<&Clock>) -> bool {
        match filter {
            None => op.succ().len() == 0,
            Some(clock) => {
                clock.covers(&op.id)
                    && !op
                        .succ_inc()
                        .any(|(id, inc)| inc.is_none() && clock.covers(&id))
            }
        }
    }

    pub(crate) fn seek_text_ops_by_index_fast<'a>(
        &'a self,
        obj: &ObjId,
        mut index: usize,
        read: &ReadAt<'_>,
    ) -> OpsFound<'a> {
        let mut range = self.scope_to_obj(obj);
        let mut text_iter = self.cols.index.text.iter_range(range.clone());
        let seek = text_iter.advance_prefix(index as u64);

        let mut ops = vec![];
        let mut end_pos = range.end;
        if let Some(tx) = seek {
            debug_assert!(tx.delta <= index as u64);
            // The `text` index carries an element's width on its `top` op, which is
            // the element's LAST op, so `advance_prefix` lands on that final op. Expand
            // back to the element's first op (its insert) so the scan below collects
            // every op of the element, including conflicting values that sort before
            // the winner.
            range.start = self.list_register_at_pos(tx.pos, range.clone()).start;
            index = tx.delta as usize;
            // TODO
            // could use a SkipIter here
            // could grab only needed fields and not all ops
            for op in self.iter_range(&range) {
                if op.insert {
                    if !ops.is_empty() {
                        break;
                    }
                    range.start = op.pos;
                }
                end_pos = op.pos + 1;
                range.end = op.pos + 1;
                if op.action != Action::Mark
                    && Self::text_register_visible(&op, read.historical_slow())
                {
                    ops.push(op);
                }
            }
            return OpsFound {
                index,
                ops,
                range,
                end_pos,
            };
        }
        OpsFound {
            index,
            ops: vec![],
            range: range.end..range.end,
            end_pos,
        }
    }

    fn get(&self, pos: usize) -> Option<Op<'_>> {
        self.iter_range(&(pos..(pos + 1))).next()
    }

    /// The ElemId of the element the op at `pos` belongs to, and the last
    /// following op position belonging to that same element. The ElemId is the
    /// op's own id for insert ops, or its key's elemid otherwise.
    fn elemid_at(&self, pos: usize, end: usize) -> Option<(ElemId, usize)> {
        let range = pos..end;
        let mut insert = self.cols.insert.values().iter_range(range.clone());
        let mut id_ctr = self.cols.id_ctr.iter_range(range.clone());
        let mut id_actor = self.cols.id_actor.iter_range(range.clone());
        let mut key_ctr = self.cols.key_ctr.iter_range(range.clone());
        let mut key_actor = self.cols.key_actor.iter_range(range);

        let mut next_elemid = || {
            let insert = insert.next()?;
            let id_ctr = id_ctr.next()?;
            let id_actor = id_actor.next()?;
            let key_ctr = key_ctr.next()?;
            let key_actor = key_actor.next()?;
            if insert {
                Some(ElemId(
                    OpId::try_load(Some(id_actor), Some(i64::from(id_ctr))).ok()?,
                ))
            } else {
                ElemId::try_load(key_actor, key_ctr.map(i64::from))
                    .ok()
                    .flatten()
            }
        };

        let elemid = next_elemid()?;
        let mut last_pos = pos;
        for next_pos in (pos + 1)..end {
            if next_elemid()? == elemid {
                last_pos = next_pos;
            } else {
                break;
            }
        }
        Some((elemid, last_pos))
    }

    pub(crate) fn get_op_id_pos(&self, id: OpId) -> Option<usize> {
        self.cols
            .id_ctr
            .find_by_value(id.counter() as u32)
            .find(|&pos| self.cols.id_actor.get(pos) == Some(id.actoridx()))
    }

    pub(crate) fn seek_list_opid(
        &self,
        obj: &ObjId,
        opid: OpId,
        seq_type: SequenceType,
        read: &ReadAt<'_>,
    ) -> Option<FoundOpId<'_>> {
        if let Some(clock) = read.historical() {
            self.seek_list_opid_slow(obj, opid, seq_type, Some(clock))
        } else {
            let found = self.seek_list_opid_fast(obj, opid, seq_type);
            #[cfg(feature = "slow_path_assertions")]
            assert_eq!(
                found,
                self.seek_list_opid_slow(obj, opid, seq_type, read.historical_slow())
            );
            found
        }
    }

    pub(crate) fn seek_list_opid_fast(
        &self,
        obj: &ObjId,
        id: OpId,
        encoding: SequenceType,
    ) -> Option<FoundOpId<'_>> {
        let obj_range = self.scope_to_obj(obj);
        let pos = self.get_op_id_pos(id)?;
        if !obj_range.contains(&pos) {
            return None;
        }
        let op = self.get(pos)?;
        let visible;
        let index;
        if encoding == SequenceType::List {
            let prefix = self.cols.index.top.delta(obj_range.start, pos).unwrap();
            visible = prefix.pv.value;
            index = prefix.delta;
        } else {
            let prefix = self.cols.index.text.delta(obj_range.start, pos).unwrap();
            visible = prefix.pv.value.is_some();
            index = prefix.delta as usize;
        }
        Some(FoundOpId { op, index, visible })
    }

    pub(crate) fn seek_list_opid_slow(
        &self,
        obj: &ObjId,
        opid: OpId,
        seq_type: SequenceType,
        clock: Option<&Clock>,
    ) -> Option<FoundOpId<'_>> {
        let op = self.iter_obj(obj).find(|op| op.id == opid)?;
        let iter = OpsFoundIter::new(self.iter_obj(obj).no_marks(), clock.cloned());
        let mut index = 0;
        for ops in iter {
            if ops.end_pos > op.pos {
                let visible = ops.ops.contains(&op);
                return Some(FoundOpId { op, index, visible });
            }
            index += ops.width(seq_type, self.text_encoding);
        }
        // No visible element at or after `op` (`OpsFoundIter` skips invisible keys):
        // - `op` is in `obj` (checked above)
        // - it is deleted, overwritten, or not yet created at `clock`
        // - all visible elements precede it, so `index` is the sequence length
        // - matches the loop for an invisible `op` followed by a visible
        //   element, and `seek_list_opid_fast` when `clock` is `None`
        Some(FoundOpId {
            op,
            index,
            visible: false,
        })
    }

    /// The rows of mark ops inside `ranges`, which must ascend, each with the
    /// id of the op which began the mark. Costs time in the number of runs of
    /// equal actions, not of rows.
    pub(crate) fn mark_rows<'a>(
        &'a self,
        ranges: &'a [Range<usize>],
    ) -> impl Iterator<Item = (usize, OpId)> + 'a {
        use hexane::Shiftable;

        let mut actions = self.cols.action.iter();
        let mut ids = self.id_iter();
        let mut names = self.cols.mark_name.iter();
        let rows = ranges.iter().flat_map(move |range| {
            actions.shift(range.clone());
            let mut rows = vec![];
            let mut pos = range.start;
            while let Some(run) = actions.next_run() {
                if run.value == Action::Mark {
                    rows.extend(pos..pos + run.count);
                }
                pos += run.count;
            }
            rows
        });
        rows.filter_map(move |pos| {
            let id = ids.seek_to(pos)?;
            let begins = names.seek_to(pos)?.is_some();
            let begin = if begins { id } else { id.prev() };
            Some((pos, begin))
        })
    }

    pub(crate) fn action_iter_range(&self, range: &Range<usize>) -> ActionIter<'_> {
        ActionIter::new(self.cols.action.iter_range(range.clone()))
    }

    pub(crate) fn insert_acc_range(&self, range: &Range<usize>) -> InsertAcc<'_> {
        self.cols.insert.iter_range(range.clone())
    }

    pub(crate) fn insert_iter_range(&self, range: &Range<usize>) -> InsertIter<'_> {
        InsertIter::new(self.cols.insert.values().iter_range(range.clone()))
    }

    pub(crate) fn top_index_range(&self, range: &Range<usize>) -> hexane::Iter<'_, bool> {
        self.cols.index.top.values().iter_range(range.clone())
    }

    /// Checks whether every op in the given range is "top" (i.e. every op has
    /// no successor and there are no conflicts).
    pub(crate) fn all_of_range_is_top(&self, range: &Range<usize>) -> bool {
        // Lets span iteration skip top-filtering entirely for dense current docs.
        range.is_empty()
            || self
                .cols
                .index
                .top
                .delta(range.start, range.end)
                .is_some_and(|delta| delta.delta == range.len())
    }

    pub(crate) fn key_str_iter_range(
        &self,
        range: &Range<usize>,
    ) -> hexane::Iter<'_, Option<String>> {
        self.cols.key_str.iter_range(range.clone())
    }

    pub(crate) fn action_value_iter(
        &self,
        range: Range<usize>,
        clock: Option<&Clock>,
    ) -> SkipIter<ActionValueIter<'_>, VisIter<'_>> {
        let value = self.value_iter_range(&range);
        let action = self.action_iter_range(&range);
        let vis = VisIter::new(self, clock, range);
        let iter = ActionValueIter::new(action, value);
        SkipIter::new(iter, vis)
    }

    /// Like [`Self::action_value_iter`] but yielding only each element's
    /// top (winning, visible) op — one item per element, so a conflicted
    /// text position contributes a single character.
    pub(crate) fn action_value_top_iter(
        &self,
        range: Range<usize>,
        clock: Option<Clock>,
    ) -> SkipIter<ActionValueIter<'_>, TopIter<'_>> {
        let value = self.value_iter_range(&range);
        let action = self.action_iter_range(&range);
        let top = TopIter::new(self, clock, range);
        let iter = ActionValueIter::new(action, value);
        SkipIter::new(iter, top)
    }

    pub(crate) fn calculate_marks_fast(&self, obj: &ObjId) -> Vec<crate::marks::Mark> {
        use super::op_set::mark_index::MarkIdx;
        use crate::marks::MarkAccumulator;

        let mut acc = MarkAccumulator::default();
        if !self.cols.index.mark.has_any_marks() {
            return vec![];
        }
        let range = self.scope_to_obj(obj);
        let text = &self.cols.index.text;
        // Sequence positions are exclusive prefix sums of the text index (which
        // tracks text widths). Boundaries arrive in ascending position order,
        // so one forward width iterator serves them all in O(1) amortized per
        // boundary.
        let mut widths = text.iter_range(range.clone());
        let base = widths.total();
        let mut widths_at = range.start;

        let mut state = RichTextQueryState::default();
        let mut seg: Option<(usize, std::sync::Arc<MarkSet>)> = None;
        let mut iter = self.cols.index.mark.iter_range(range.clone());
        let mut pos = range.start;
        while let Some(run) = iter.next_run() {
            let Some(idx) = run.value else {
                pos += run.count;
                continue;
            };
            // distinct op ids make runs of identical Some values length 1,
            // but stay honest about the count anyway
            for _ in 0..run.count {
                let seek = widths
                    .delta_nth(pos - widths_at)
                    .expect("mark boundary lies within the text index");
                widths_at = pos + 1;
                let seq = (seek.pv.prefix() - base) as usize;
                if let Some((start, set)) = seg.take() {
                    if seq > start {
                        acc.add(start, seq - start, &set);
                    }
                }
                match idx {
                    MarkIdx::Start(id) => {
                        if let Some(data) = self.cols.index.mark.mark_data(&id) {
                            state.map.insert(id, data.clone());
                        }
                    }
                    MarkIdx::End(id) => {
                        state.map.remove(&id);
                    }
                }
                if let Some(set) = MarkSet::from_query_state(&state) {
                    seg = Some((seq, set));
                }
                pos += 1;
            }
        }
        if let Some((start, set)) = seg {
            let end = (text.get_prefix(range.end) - base) as usize;
            if end > start {
                acc.add(start, end - start, &set);
            }
        }
        acc.into_iter_no_unmark().collect()
    }

    pub(crate) fn get_marks_fast(&self, obj: &ObjId, index: usize) -> MarkSet {
        if !self.cols.index.mark.has_any_marks() {
            return MarkSet::default();
        }
        let range = self.scope_to_obj(obj);
        let mut widths = self.cols.index.text.iter_range(range);
        let Some(seek) = widths.advance_prefix(index as u64) else {
            return MarkSet::default();
        };
        let state = self.cols.index.mark.rich_text_at(seek.pos, None);
        MarkSet::from_query_state(&state)
            .map(|set| set.as_ref().clone())
            .unwrap_or_default()
    }

    pub(crate) fn text(&self, obj: &ObjId, read: ReadAt<'_>) -> String {
        // only the action and value columns are needed: the `TopIter`
        // skipper jumps between top ops without materializing full ops
        let range = self.scope_to_obj(obj);
        self.action_value_top_iter(range, read.historical().cloned())
            .map(|(action, value, _)| match (action, value) {
                (Action::Set, ScalarValue::Str(s)) => s,
                (Action::Mark, _) => Cow::Borrowed(""),
                (_, _) => Cow::Borrowed("\u{fffc}"),
            })
            .collect()
    }

    pub(crate) fn id_to_exid(&self, id: OpId) -> ExId {
        if id == types::ROOT {
            ExId::Root
        } else {
            ExId::Id(id.counter(), self.actors[id.actor()].clone(), id.actor())
        }
    }

    pub(crate) fn iter_obj_ids(&self) -> IterObjIds<'_> {
        let mut v1_ctr = self.cols.obj_ctr.iter();
        let mut v1_actor = self.cols.obj_actor.iter();
        let next_ctr = v1_ctr.next_run();
        let next_actor = v1_actor.next_run();

        IterObjIds {
            v1_ctr,
            v1_actor,
            next_ctr,
            next_actor,
            pos: 0,
        }
    }

    pub(crate) fn iter_objs(&self) -> impl Iterator<Item = (ObjMeta, OpIter<'_>)> {
        self.iter_obj_ids().filter_map(|(id, range)| {
            let typ = self.object_type(&id)?;
            let obj_meta = ObjMeta { id, typ };
            Some((obj_meta, self.iter_range(&range)))
        })
    }

    pub(crate) fn top_ops<'a>(&'a self, obj: &ObjId, read: ReadAt<'_>) -> TopOps<'a> {
        let range = self.scope_to_obj(obj);
        let fast = TopOps::new(self, &read, range);
        #[cfg(feature = "slow_path_assertions")]
        top_op::assert_matches_slow(self, obj, read.historical_slow().cloned(), fast.clone());
        fast
    }

    pub(crate) fn to_string<E: Exportable>(&self, id: E) -> String {
        match id.export() {
            Export::Id(id) => format!("{}@{}", id.counter(), self.actors[id.actor()]),
            Export::Special(s) => s,
        }
    }

    pub(crate) fn find_op_by_id_and_vis(
        &self,
        id: &OpId,
        read: &ReadAt<'_>,
    ) -> Option<(Op<'_>, bool)> {
        if let Some(clock) = read.historical() {
            self.find_op_by_id_and_vis_slow(id, Some(clock))
        } else {
            let result = self.find_op_by_id_and_vis_fast(id);
            #[cfg(feature = "slow_path_assertions")]
            assert_eq!(
                result,
                self.find_op_by_id_and_vis_slow(id, read.historical_slow())
            );
            result
        }
    }

    pub(crate) fn find_op_by_id_and_vis_fast(&self, id: &OpId) -> Option<(Op<'_>, bool)> {
        let pos = self.get_op_id_pos(*id)?;
        let visible = self.cols.index.top.values().get(pos).unwrap_or(false);
        let op = self.get(pos)?;
        Some((op, visible))
    }

    pub(crate) fn find_op_by_id_and_vis_slow(
        &self,
        id: &OpId,
        clock: Option<&Clock>,
    ) -> Option<(Op<'_>, bool)> {
        let start = self.get_op_id_pos(*id)?;
        let mut iter = self.iter_range(&(start..self.len()));
        let mut o1 = iter.next()?;
        let mut vis = o1.scope_to_clock(clock);
        for mut o2 in iter {
            if o2.obj != o1.obj || o1.elemid_or_key() != o2.elemid_or_key() {
                break;
            }
            if o2.scope_to_clock(clock) {
                vis = false;
                break;
            }
        }
        Some((o1, vis))
    }

    pub(crate) fn get_increment_diff_at_pos(
        &self,
        pos: usize,
        clock: &ClockRange<'_>,
    ) -> (i64, i64) {
        if let Some(sc) = self.cols.succ_count.get(pos) {
            let start = sc.prefix() as usize;
            let len = sc.value as usize;
            let end = sc.total() as usize;
            let succ = SuccCursors {
                len,
                succ_actor: self.cols.succ_actor.iter_range(start..end),
                succ_counter: self.cols.succ_ctr.iter_range(start..end),
                inc_values: self.cols.index.inc.iter_range(start..end),
            };
            let mut inc1 = 0;
            let mut inc2 = 0;
            for (id, value) in succ.with_inc() {
                if let Some(i) = value {
                    if clock.visible_before(&id) {
                        inc1 += i;
                    }
                    if clock.visible_after(&id) {
                        inc2 += i;
                    }
                }
            }
            (inc1, inc2)
        } else {
            (0, 0)
        }
    }

    pub(crate) fn object_type(&self, obj: &ObjId) -> Option<ObjType> {
        self.obj_info.object_type(obj)
    }

    pub(crate) fn object_parent(&self, obj: &ObjId) -> Option<ObjId> {
        self.obj_info.object_parent(obj)
    }

    pub(crate) fn get_actor(&self, idx: usize) -> &ActorId {
        &self.actors[idx]
    }

    pub(crate) fn get_actor_safe(&self, idx: usize) -> Option<&ActorId> {
        self.actors.get(idx)
    }

    pub(crate) fn lookup_actor(&self, actor: &ActorId) -> Option<usize> {
        self.actors.lookup(actor)
    }

    pub(crate) fn new(text_encoding: TextEncoding) -> Self {
        OpSet {
            actors: ActorTable::new(),
            cols: Columns::default(),
            obj_info: ObjIndex::default(),
            text_encoding,
        }
    }

    /// Adopt the ops of a document chunk directly.
    ///
    /// The op columns index actors by position in the document's stored actor
    /// list, and a live op set relies on that order being sorted (for
    /// `lookup_actor` and `OpId` ordering), so the list is checked as it is
    /// promoted to an [`ActorTable`].
    pub(crate) fn load(doc: &Document<'_>, text_encoding: TextEncoding) -> Result<Self, LoadError> {
        let actors = doc.actors().clone().into_table()?;
        // FIXME - shouldn't need to clone bytes here (eventually)
        let data = doc.op_raw_bytes();
        Ok(Self::from_parts(
            doc.op_metadata.clone(),
            data,
            actors,
            text_encoding,
        )?)
    }

    #[cfg(test)]
    pub(crate) fn from_doc_ops<
        'a,
        I: Iterator<Item = super::op::Op<'a>> + ExactSizeIterator + Clone,
    >(
        actors: Vec<ActorId>,
        ops: I,
    ) -> Self {
        let cols = Columns::new(ops);
        OpSet {
            actors: ActorTable::from_actors(actors),
            cols,
            obj_info: ObjIndex::default(),
            text_encoding: TextEncoding::platform_default(),
        }
    }

    pub(crate) fn from_columns(
        cols: Columns,
        actors: ActorTable,
        text_encoding: TextEncoding,
    ) -> Self {
        OpSet {
            actors,
            cols,
            obj_info: ObjIndex::default(),
            text_encoding,
        }
    }

    fn from_parts(
        cols: RawColumns<Uncompressed>,
        data: &[u8],
        actors: ActorTable,
        text_encoding: TextEncoding,
    ) -> Result<Self, PackError> {
        let cols = Columns::load(cols.as_map(), data, &actors)?;
        Ok(Self::from_columns(cols, actors, text_encoding))
    }

    /// In wire order.
    pub(crate) fn save_as_bundle(&self) -> Vec<Vec<u8>> {
        let mut no_counts = hexane::Encoder::<u32>::default();
        let mut no_hints = hexane::DeltaEncoder::<Option<i64>>::default();
        no_counts.append_n(0, self.len());
        no_hints.append_n(None, self.len());
        let c = &self.cols;
        vec![
            c.obj_actor.save(),
            c.obj_ctr.save(),
            c.key_str.save(),
            c.id_actor.save(),
            c.id_ctr.save(),
            c.insert.save(),
            c.action.save(),
            c.value_meta.save(),
            c.value.save(),
            no_counts.save(),
            Vec::new(),
            Vec::new(),
            c.key_actor.save(),
            c.key_ctr.save(),
            no_hints.save(),
            c.succ_count.save(),
            c.succ_actor.save(),
            c.succ_ctr.save(),
            c.expand.save(),
            c.mark_name.save(),
        ]
    }

    pub(crate) fn export(&self) -> (RawColumns<Uncompressed>, Vec<u8>) {
        self.cols.export()
    }

    pub(crate) fn export_at_clock(
        &self,
        clock: &crate::clock::Clock,
    ) -> (RawColumns<Uncompressed>, Vec<u8>) {
        self.cols.export_at_clock(clock)
    }

    pub(crate) fn scope_to_obj(&self, obj: &ObjId) -> Range<usize> {
        let range = self
            .cols
            .obj_ctr
            .scope_to_value(obj.counter().map(|c| c as u32), ..);
        self.cols.obj_actor.scope_to_value(obj.actor(), range)
    }

    pub(crate) fn iter_ctr_range(
        &self,
        range: Range<usize>,
    ) -> SkipIter<OpIter<'_>, SkipWrap<MergeIter<CtrWalker<'_>, SuccWalker<'_>>>> {
        SkipIter::new(
            self.iter(),
            MergeIter::new(
                CtrWalker::new(&self.cols.id_ctr, range.clone()),
                SuccWalker::new(self, range),
            )
            .skip(),
        )
    }

    /// Ranges holding the rows whose id counter, or one of whose
    /// successors' counters, is in `counters`; two that are less than
    /// `gap` apart are joined.
    pub(crate) fn ctr_ranges(&self, counters: Range<usize>, gap: usize) -> Vec<Range<usize>> {
        let mut ids = CtrWalker::new(&self.cols.id_ctr, counters.clone());
        let mut succ = SuccWalker::new(self, counters);
        let mut rows: Vec<_> = std::iter::from_fn(|| ids.next_range()).collect();
        rows.extend(std::iter::from_fn(|| succ.next_range()));
        rows.sort_unstable_by_key(|r| r.start);
        let mut merged: Vec<Range<usize>> = Vec::with_capacity(rows.len());
        for r in rows {
            match merged.last_mut() {
                Some(last) if r.start < last.end + gap => last.end = last.end.max(r.end),
                _ => merged.push(r),
            }
        }
        merged
    }

    pub(crate) fn prop_range(&self, obj: &ObjId, prop: &str) -> Range<usize> {
        let range = self.scope_to_obj(obj);
        self.cols.key_str.scope_to_value(Some(prop), range)
    }

    pub(crate) fn iter_obj<'a>(&'a self, obj: &ObjId) -> OpIter<'a> {
        let range = self.scope_to_obj(obj);
        self.iter_range(&range)
    }

    pub(crate) fn value_iter_range(&self, range: &Range<usize>) -> ValueIter<'_> {
        let meta = self.cols.value_meta.iter_range(range.clone());
        let value_advance = self.cols.value_meta.get_prefix(range.start) as usize;
        let value_raw = self.cols.value.iter_at(value_advance);
        ValueIter::new(meta, value_raw)
    }

    pub(crate) fn id_iter_range(&self, range: &Range<usize>) -> OpIdIter<'_> {
        OpIdIter::new(
            self.cols.id_actor.iter_range(range.clone()),
            self.cols.id_ctr.iter_range(range.clone()),
        )
    }

    pub(crate) fn mark_info_iter_range(&self, range: &Range<usize>) -> MarkInfoIter<'_> {
        MarkInfoIter::new(
            self.cols.mark_name.iter_range(range.clone()),
            self.cols.expand.iter_range(range.clone()),
        )
    }

    /// Rebuild every op index with visibility computed under `clock`,
    /// making the indexes authoritative for reads at that visibility. Marks
    /// dirty every op whose id or a successor's id satisfies `dirty`: a delete
    /// has no row of its own, only a successor link on its target.
    pub(crate) fn recompute_indexes(&mut self, clock: &Clock, dirty: impl Fn(&OpId) -> bool) {
        let (indexes, dirty_rows) = self.indexes_under(Some(clock), dirty);
        self.set_indexes(indexes);
        let mut marks = self.cols.index.dirty.edit();
        for pos in dirty_rows {
            marks.seek(pos).replace(|_| true);
        }
        marks.finish();
    }

    fn indexes_under(
        &self,
        clock: Option<&Clock>,
        dirty: impl Fn(&OpId) -> bool,
    ) -> (Indexes, Vec<usize>) {
        let mut builder = self.index_builder();
        let mut last = None;
        let mut dirty_rows = vec![];
        for op in self.iter() {
            let next = Some((op.obj, op.elemid_or_key()));

            if last != next {
                builder.flush();
                last = next;
            }

            if dirty(&op.id) || op.succ().any(|id| dirty(&id)) {
                dirty_rows.push(op.pos);
            }
            builder.process_op(&op, clock);
        }
        let (indexes, _) = builder.finish();
        (indexes, dirty_rows)
    }

    /// `raw` must use `doc`'s actor indexes. Ops `mask` does not cover are
    /// indexed as hidden.
    pub(crate) fn load_fragment(
        raw: &RawColumns<Uncompressed>,
        data: &[u8],
        doc: &OpSet,
        mask: Option<&Clock>,
    ) -> Result<Self, ReadOpError> {
        Self::unindexed(raw, data, doc)?.into_fragment(doc, mask)
    }

    /// `cols` must be in document order and use `doc`'s actor indexes. Ops
    /// `mask` does not cover are indexed as hidden.
    pub(crate) fn fragment_from_columns(
        cols: Columns,
        doc: &OpSet,
        mask: Option<&Clock>,
    ) -> Result<Self, ReadOpError> {
        Self::from_columns(cols, doc.actors.clone(), doc.text_encoding).into_fragment(doc, mask)
    }

    fn into_fragment(mut self, doc: &OpSet, mask: Option<&Clock>) -> Result<Self, ReadOpError> {
        let indexes = match mask {
            // the columns can only be walked a run at a time when every op is visible
            Some(_) => self.indexes_under(mask, |_| false).0,
            None => {
                let mut builder = self.index_builder();
                // the batch updates elements it does not hold
                builder.split_by_elem();
                builder.process_op_set(&self, Some(&doc.obj_info))?;
                let indexes = builder.finish().0;
                #[cfg(any(test, feature = "slow_path_assertions"))]
                indexes.assert_same(&self.indexes_under(None, |_| false).0);
                indexes
            }
        };
        self.set_indexes(indexes);
        self.cols.adopt_actor_map(doc.cols.actor_map());
        Ok(self)
    }

    /// `raw` must use `doc`'s actor indexes.
    pub(crate) fn load_document_batch(
        raw: &RawColumns<Uncompressed>,
        data: &[u8],
        doc: &OpSet,
    ) -> Result<Self, ReadOpError> {
        let mut op_set = Self::unindexed(raw, data, doc)?;
        let indexes = op_set.build_indexes()?;
        op_set.set_indexes(indexes);
        Ok(op_set)
    }

    fn unindexed(
        raw: &RawColumns<Uncompressed>,
        data: &[u8],
        doc: &OpSet,
    ) -> Result<Self, ReadOpError> {
        let cols = Columns::load(raw.as_map(), data, &doc.actors)?;
        Ok(Self::from_columns(
            cols,
            doc.actors.clone(),
            doc.text_encoding,
        ))
    }

    pub(crate) fn succ_entries(&self) -> usize {
        self.cols.succ_actor.len()
    }

    /// Keyed by succ position.
    pub(crate) fn inc_index(&self) -> &hexane::Column<Option<i64>> {
        &self.cols.index.inc
    }

    pub(crate) fn value_bytes(&self) -> usize {
        self.cols.value.len()
    }

    /// Set the `top` bit of each `(row, top)`, rows strictly ascending, and
    /// mark the rows dirty if `dirty`. A row set `top` must be visible.
    pub(crate) fn write_tops(&mut self, writes: &[(usize, bool)], dirty: bool) {
        if writes.is_empty() {
            return;
        }
        debug_assert!(
            writes.windows(2).all(|w| w[0].0 < w[1].0),
            "write_tops wants strictly ascending positions"
        );
        debug_assert!(writes
            .iter()
            .all(|&(pos, t)| !t || self.cols.index.visible.get(pos) == Some(true)));
        let cols = &mut self.cols;
        let index = &mut cols.index;

        let mut top = index.top.edit();
        for &(pos, t) in writes {
            top.seek(pos).replace(|_| t);
        }
        top.finish();

        let mut widths = WidthIter::new(
            cols.action.iter(),
            ValueIter::new(cols.value_meta.iter(), cols.value.iter()),
            self.text_encoding,
        );
        let mut text = index.text.edit();
        for &(pos, t) in writes {
            text.seek(pos).replace(|_| t.then(|| widths.seek_to(pos)));
        }
        text.finish();

        if dirty {
            let mut marks = index.dirty.edit();
            for &(pos, _) in writes {
                marks.seek(pos).replace(|_| true);
            }
            marks.finish();
        }
    }

    pub(crate) fn merge(&mut self, frag: OpSet, runs: &[manifold::CopyRange]) {
        self.obj_info.0.extend(frag.obj_info.0 .0);
        self.cols.merge(frag.cols, runs);
    }

    pub(crate) fn id_iter(&self) -> OpIdIter<'_> {
        OpIdIter::new(self.cols.id_actor.iter(), self.cols.id_ctr.iter())
    }

    pub(crate) fn key_str_iter(&self) -> hexane::Iter<'_, Option<String>> {
        self.cols.key_str.iter()
    }

    pub(crate) fn insert(&self) -> &hexane::PrefixColumn<bool> {
        &self.cols.insert
    }

    pub(crate) fn succ_iter(&self) -> SuccIterIter<'_> {
        SuccIterIter::new(
            self.cols.succ_count.iter(),
            self.cols.succ_actor.iter(),
            self.cols.succ_ctr.iter(),
            self.cols.index.inc.iter(),
        )
    }

    pub(crate) fn succ_iter_range(&self, range: &Range<usize>) -> SuccIterIter<'_> {
        let succ_start = self.cols.succ_count.get_prefix(range.start) as usize;
        let succ_count = self.cols.succ_count.iter_range(range.clone());
        let succ_actor = self
            .cols
            .succ_actor
            .iter_range(succ_start..self.cols.succ_actor.len());
        let succ_counter = self
            .cols
            .succ_ctr
            .iter_range(succ_start..self.cols.succ_ctr.len());
        let inc_values = self
            .cols
            .index
            .inc
            .iter_range(succ_start..self.cols.index.inc.len());
        SuccIterIter::new(succ_count, succ_actor, succ_counter, inc_values)
    }

    pub(crate) fn iter_range(&self, range: &Range<usize>) -> OpIter<'_> {
        let value = self.value_iter_range(range);
        let succ = self.succ_iter_range(range);

        OpIter {
            pos: range.start,
            id: self.id_iter_range(range),
            obj: ObjIdIter::new_range(
                self.cols.obj_actor.iter_range(range.clone()),
                self.cols.obj_ctr.iter_range(range.clone()),
            ),
            key: KeyIter::new(
                self.cols.key_str.iter_range(range.clone()),
                self.cols.key_actor.iter_range(range.clone()),
                self.cols.key_ctr.iter_range(range.clone()),
            ),
            succ,
            insert: InsertIter::new(self.cols.insert.values().iter_range(range.clone())),
            action: ActionIter::new(self.cols.action.iter_range(range.clone())),
            value,
            marks: self.mark_info_iter_range(range),
            range: range.clone(),
            op_set: self,
        }
    }

    pub(crate) fn obj_id_iter(&self) -> ObjIdIter<'_> {
        ObjIdIter::new(self.cols.obj_actor.iter(), self.cols.obj_ctr.iter())
    }

    pub(crate) fn iter(&self) -> OpIter<'_> {
        OpIter {
            pos: 0,
            id: OpIdIter::new(self.cols.id_actor.iter(), self.cols.id_ctr.iter()),
            obj: ObjIdIter::new(self.cols.obj_actor.iter(), self.cols.obj_ctr.iter()),
            key: KeyIter::new(
                self.cols.key_str.iter(),
                self.cols.key_actor.iter(),
                self.cols.key_ctr.iter(),
            ),
            succ: SuccIterIter::new(
                self.cols.succ_count.iter(),
                self.cols.succ_actor.iter(),
                self.cols.succ_ctr.iter(),
                self.cols.index.inc.iter(),
            ),
            insert: InsertIter::new(self.cols.insert.values().iter()),
            action: ActionIter::new(self.cols.action.iter()),
            value: ValueIter::new(self.cols.value_meta.iter(), self.cols.value.iter()),
            marks: MarkInfoIter::new(self.cols.mark_name.iter(), self.cols.expand.iter()),
            range: 0..self.len(),
            op_set: self,
        }
    }

    // iter ops

    // better error handling
    // export bytes
    // insert op
    // seek nth (read)
    // seek nth (insert)
    // seek prop
    // seek opid
    // seek mark

    // split slabs at some point

    // slab in-place edits
    // slab index vec<cursor>

    // ugly api stuff
    //
    // * boolean packable has unused pack/unpack - maybe we want two traits
    //    one for Rle<> and one for Cursor<> that overlap?
    // * columns that don't handle nulls still take Option<Item> and the
    //    iterator still returns Option<item> - could be nice to more cleanly
    //    handle columns that can't take nulls - currently hide this with
    //    MaybePackable allowing you to pass in Item or Option<Item> to splice
    // * maybe do something with types to make scan required to get
    //    validated bytes

    /// Ensure `actors` are in the actor table.
    ///
    /// The returned token must be applied to every other actor-indexed
    /// structure in the document.
    pub(crate) fn insert_actors(
        &mut self,
        actors: impl IntoIterator<Item = ActorId>,
    ) -> Option<ActorShift> {
        let len = self.actors.len();
        let shift = self.actors.insert(actors)?;
        if shift.places()[0] != len {
            self.shift_index_sidecars(&shift);
        }
        let map = self.cols.actor_map().insert(&shift, len);
        self.cols.set_actor_map(map);
        Some(shift)
    }

    /// Saves renumber the actors each time until this is called.
    pub(crate) fn settle_actors(&mut self) {
        self.cols.flush_actor_map();
    }

    /// The op columns are left alone; they translate through [`ActorMap`].
    fn shift_index_sidecars(&mut self, shift: &ActorShift) {
        self.cols.index.mark.shift(shift);
        self.obj_info.0.shift_actors(shift);
    }

    /// Remove the actor at `idx` from the actor table. The actor must have
    /// no ops in the document.
    ///
    /// The returned token must be applied to every other actor-indexed
    /// structure in the document.
    pub(crate) fn remove_actor(&mut self, idx: usize) -> (ActorId, ActorRemoval) {
        let (actor, removal) = self.actors.remove(idx);
        self.cols.rewrite_without_actor(idx);
        self.cols.index.mark.remove_actor(&removal);
        self.obj_info
            .0
            .remove_actor(&removal)
            .expect("removed actor still owns objects");
        (actor, removal)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Parent {
    pub(crate) obj: ObjId,
    pub(crate) typ: ObjType,
    pub(crate) prop: Prop,
    pub(crate) visible: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct QueryNth {
    pub(crate) pos: usize,
    pub(crate) index: usize,
    pub(crate) elemid: ElemId,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FoundOpId<'a> {
    pub(crate) op: Op<'a>,
    pub(crate) index: usize,
    pub(crate) visible: bool,
}

#[derive(Debug, Default, PartialEq, Clone)]
pub(crate) struct OpsFound<'a> {
    pub(crate) index: usize,
    pub(crate) ops: Vec<Op<'a>>,
    pub(crate) end_pos: usize,
    pub(crate) range: Range<usize>,
}

impl OpsFound<'_> {
    fn width(&self, seq_type: SequenceType, text_encoding: TextEncoding) -> usize {
        self.ops
            .last()
            .map(|o| o.width(seq_type, text_encoding))
            .unwrap_or(0)
    }

    /// Determine what action to take based on the found operations
    ///
    /// The action provided by the user may actually not be needed, or it may
    /// not result in visible changes to the document. This method determines
    /// what the `ResolvedAction` representing these cases should be and also
    /// updates the `OpsFound::ops` where necessary.
    ///
    /// # Returns
    ///
    /// `Some(ResolvedAction)` if there is an op which needs to be inserted into
    /// the opset, or `None` otherwise
    pub(crate) fn resolve_action(
        &mut self,
        original_action: types::OpType,
    ) -> Option<ResolvedAction> {
        if let Some(op) = self.ops.last() {
            if let types::OpType::Put(v) = &original_action {
                if op.action == Action::Set && &op.value == v {
                    if self.ops.len() == 1 {
                        // There's one operation with the same value as the incoming action,
                        // we don't need to do anything at all
                        return None;
                    } else {
                        // We want to emit a delete op for all the ops which did not "win", i.e.
                        // every op apart from the first one in the found ops - which is first
                        // because it is ordered by lamport timestamp and thus is the winner.
                        // Therefore, pop the winning op off the stack and resolve the action
                        // to a delete for the remaining ops
                        self.ops.pop();
                        return Some(ResolvedAction::ConflictResolution(types::OpType::Delete));
                    }
                }
            }
        } else if original_action == types::OpType::Delete {
            // If the original action is a delete and there are no existing ops we don't need to do anything
            return None;
        }
        Some(ResolvedAction::VisibleUpdate(original_action))
    }

    pub(crate) fn elemid(&self) -> Option<ElemId> {
        self.ops.last().and_then(|o| o.cursor().ok())
    }
}

/// The "resolved" action of an operation returned by the `OpsFound::resolve_action` method.
///
/// This enum is necessary to distinguish between two kinds of action we need to take:
///
/// * Actions which have a visible effect on the document, such as inserting new values
/// * Actions which just resolve conflicts, without changing the document state
///
/// It's useful to distinguish these so that we can tell whether we need to generate
/// patches for the operation or not.
pub(crate) enum ResolvedAction {
    // An operation which resolves a conflict but does not change the observed state
    // I.e. it is invisible to the materialized view
    ConflictResolution(types::OpType),
    // A normal operation which is visible in the document
    VisibleUpdate(types::OpType),
}

impl ResolvedAction {
    pub(crate) fn is_increment(&self) -> bool {
        let action = match self {
            ResolvedAction::ConflictResolution(action) => action,
            ResolvedAction::VisibleUpdate(action) => action,
        };
        matches!(action, types::OpType::Increment { .. })
    }
}

pub(crate) struct IterObjIds<'a> {
    v1_ctr: hexane::Iter<'a, Option<u32>>,
    v1_actor: MappedIter<'a, Option<ActorIdx>>,
    next_ctr: Option<hexane::Run<Option<u32>>>,
    next_actor: Option<hexane::Run<Option<ActorIdx>>>,
    pos: usize,
}

impl Iterator for IterObjIds<'_> {
    type Item = (ObjId, Range<usize>);

    fn next(&mut self) -> Option<Self::Item> {
        let start = self.pos;
        match (self.next_ctr, self.next_actor) {
            (Some(mut run1), Some(mut run2)) => {
                match run1.count.cmp(&run2.count) {
                    Ordering::Less => {
                        run2.count -= run1.count;
                        self.next_actor = Some(run2);
                        self.pos += run1.count;
                        self.next_ctr = self.v1_ctr.next_run();
                    }
                    Ordering::Greater => {
                        run1.count -= run2.count;
                        self.next_ctr = Some(run1);
                        self.pos += run2.count;
                        self.next_actor = self.v1_actor.next_run();
                    }
                    Ordering::Equal => {
                        self.pos += run1.count;
                        self.next_ctr = self.v1_ctr.next_run();
                        self.next_actor = self.v1_actor.next_run();
                    }
                }
                let end = self.pos;
                let obj = ObjId::load(run1.value.map(|c| c as u64), run2.value)?;
                Some((obj, start..end))
            }
            (None, None) => None,
            _ => panic!(),
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
pub(crate) struct SuccUndo {
    pub(crate) succ: SuccInsert,
    pub(crate) visible: Option<bool>,
    pub(crate) text: Option<Option<u32>>,
    pub(crate) top: Option<bool>,
}

impl SuccUndo {
    fn new(
        succ: SuccInsert,
        visible: Option<bool>,
        text: Option<Option<u32>>,
        top: Option<bool>,
    ) -> Self {
        Self {
            succ,
            visible,
            text,
            top,
        }
    }
}

fn replace_each_row(
    positions: impl Iterator<Item = usize>,
) -> impl Iterator<Item = hexane::Splice> {
    positions.enumerate().map(|(k, pos)| hexane::Splice {
        pos,
        delete: 1,
        range: k..k + 1,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    use crate::{
        op_set2::{
            op::SuccCursors,
            types::{Action, ScalarValue},
            KeyRef,
        },
        storage::Document,
        transaction::Transactable,
        types::{ObjId, OpId},
        ActorId, AutoCommit, ObjType,
    };

    use super::OpSet;

    use rand::distr::Alphanumeric;
    use rand::RngExt;

    #[test]
    fn suspend_resume_op_set_iter() {
        // most likely place for errors would be
        // in the values column (raw reader) and succ column
        // make sure to have a mix of small and large values
        // and a mix of succ column values with delets and counters

        let mut doc = AutoCommit::new();
        let rand_text: String = rand::rng()
            .sample_iter(&Alphanumeric)
            .take(1000)
            .map(char::from)
            .collect();

        doc.put(crate::ROOT, "aaa_int", 123).unwrap();
        doc.put(crate::ROOT, "mid_int", 123).unwrap();
        doc.put(crate::ROOT, "zzz_int", 123).unwrap();
        doc.put(crate::ROOT, "aaa_str", "abc").unwrap();
        doc.put(crate::ROOT, "mid_str", "abc").unwrap();
        doc.put(crate::ROOT, "zzz_str", "abc").unwrap();

        let text = doc.put_object(crate::ROOT, "text", ObjType::Text).unwrap();
        doc.splice_text(&text, 0, 0, &rand_text).unwrap();
        let _ = doc.get_heads(); // force a new change
        doc.splice_text(&text, 100, 100, "").unwrap();
        let _ = doc.get_heads(); // force a new change

        doc.put(crate::ROOT, "a_large", &rand_text).unwrap();
        doc.put(crate::ROOT, "z_large", &rand_text).unwrap();

        doc.put(crate::ROOT, "a_large", ScalarValue::Counter(100))
            .unwrap();
        doc.put(crate::ROOT, "z_large", ScalarValue::Counter(200))
            .unwrap();
        for _ in 0..1000 {
            doc.increment(crate::ROOT, "a_large", 1).unwrap();
            doc.increment(crate::ROOT, "z_large", 1).unwrap();
        }

        let _ = doc.get_heads(); // force a new change

        let iter1 = doc.doc.ops().iter();
        let mut iter2 = doc.doc.ops().iter();

        for op1 in iter1 {
            let op2 = iter2.next().unwrap();
            assert_eq!(op1, op2);
            let suspend = iter2.suspend();
            iter2 = suspend.try_resume(doc.doc.ops()).unwrap();
        }
    }

    #[test]
    fn column_data_basic_iteration() {
        let mut doc = AutoCommit::new();
        let text = doc.put_object(crate::ROOT, "text", ObjType::Text).unwrap();
        doc.splice_text(&text, 0, 0, "hello").unwrap();
        doc.put(crate::ROOT, "key", "value").unwrap();
        doc.put(crate::ROOT, "key2", "value2").unwrap();
        doc.delete(crate::ROOT, "key2").unwrap();
        let saved = doc.save();
        let doc_chunk = load_document_chunk(&saved);
        let opset = super::OpSet::load(&doc_chunk, TextEncoding::platform_default()).unwrap();
        let ops = opset.iter().collect::<Vec<_>>();
        let actual_ops = doc.doc.ops().iter().collect::<Vec<_>>();
        if ops != actual_ops {
            for (i, (a, b)) in actual_ops.iter().zip(ops.iter()).enumerate() {
                if b != a {
                    println!("op {} mismatch", i);
                    println!("expected: {:?}", a);
                    println!("actual: {:?}", b);
                }
            }
        }
        assert_eq!(ops, actual_ops);
    }

    fn load_document_chunk(data: &[u8]) -> Document<'_> {
        let input = crate::storage::parse::Input::new(data);
        let (_i, chunk) = crate::storage::Chunk::parse(input).unwrap();
        let crate::storage::Chunk::Document(doc) = chunk else {
            panic!("expected document chunk");
        };
        doc
    }

    /// Test-only op description, shared with `automerge::view`'s relocated
    /// iteration test (see [`with_test_ops`]).
    #[derive(Debug, Clone)]
    pub(crate) struct TestOp {
        pub(crate) id: OpId,
        pub(crate) obj: ObjId,
        pub(crate) action: Action,
        pub(crate) value: ScalarValue<'static>,
        pub(crate) key: KeyRef<'static>,
        pub(crate) insert: bool,
        pub(crate) succs: Vec<OpId>,
        pub(crate) expand: bool,
        pub(crate) mark_name: Option<&'static str>,
    }

    impl<'a> PartialEq<super::super::op::Op<'a>> for TestOp {
        fn eq(&self, other: &super::super::op::Op<'a>) -> bool {
            let other_succ = other.succ().collect::<Vec<_>>();
            self.id == other.id
                && self.obj == other.obj
                && self.action == other.action
                && self.value == other.value
                && self.key == other.key
                && self.insert == other.insert
                && self.succs == other_succ
                && self.expand == other.expand
                && self.mark_name == other.mark_name
        }
    }

    /// Build an [`OpSet`] from `test_ops` and hand it to `f`.
    pub(crate) fn with_test_ops<F>(actors: Vec<ActorId>, test_ops: &[TestOp], f: F)
    where
        F: FnOnce(super::OpSet),
    {
        let mut ops = Vec::new();

        let group_counts: Vec<u32> = test_ops.iter().map(|o| o.succs.len() as u32).collect();
        let succ_actors: Vec<ActorIdx> = test_ops
            .iter()
            .flat_map(|o| o.succs.iter().map(|s| s.actoridx()))
            .collect();
        let succ_counters: Vec<u32> = test_ops
            .iter()
            .flat_map(|o| o.succs.iter().map(|s| s.counter() as u32))
            .collect();
        let group_col = hexane::PrefixColumn::<u32>::from_values(group_counts);
        let actor_col = MappedColumn::from_logical(hexane::Column::from_values(succ_actors));
        let counter_col = hexane::DeltaColumn::<u32>::from_values(succ_counters);
        let inc_col = hexane::Column::<Option<i64>>::fill(actor_col.len(), None);

        let mut group_iter = group_col.iter();
        let mut actor_iter = actor_col.iter();
        let mut counter_iter = counter_col.iter();
        let mut inc_values = inc_col.iter();

        // first encode the succs
        for test_op in test_ops {
            let group_count = group_iter.next().unwrap().value;
            let op = super::super::op::Op {
                pos: 0,
                id: test_op.id,
                obj: test_op.obj,
                action: test_op.action,
                value: test_op.value.clone(),
                key: test_op.key.clone(),
                insert: test_op.insert,
                expand: test_op.expand,
                mark_name: test_op.mark_name,
                conflict: false,
                succ_cursors: SuccCursors {
                    len: group_count as usize,
                    succ_counter: counter_iter.clone(),
                    succ_actor: actor_iter.clone(),
                    inc_values: inc_values.clone(),
                },
            };
            for _ in 0..group_count {
                counter_iter.next();
                actor_iter.next();
                inc_values.next();
            }
            ops.push(op);
        }
        let op_set = OpSet::from_doc_ops(actors, ops.iter().cloned());
        f(op_set);
    }

    #[test]
    fn column_data_iter_range() {
        let mut actors = vec![crate::ActorId::random(), crate::ActorId::random()];
        actors.sort();

        let ops = vec![
            TestOp {
                id: OpId::new(1, 1),
                obj: ObjId::root(),
                action: Action::MakeMap,
                value: ScalarValue::Null,
                key: KeyRef::Map("key".into()),
                insert: false,
                succs: vec![OpId::new(5, 1), OpId::new(6, 1), OpId::new(10, 1)],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(2, 1),
                obj: ObjId::root(),
                action: Action::Set,
                value: ScalarValue::str("value1"),
                key: KeyRef::Map("key1".into()),
                insert: false,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(3, 1),
                obj: ObjId::root(),
                action: Action::Set,
                value: ScalarValue::str("value2"),
                key: KeyRef::Map("key2".into()),
                insert: false,
                succs: vec![OpId::new(6, 1)],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(4, 1),
                obj: ObjId(OpId::new(1, 1)),
                action: Action::Set,
                value: ScalarValue::str("inner_value1"),
                key: KeyRef::Map("inner_key1".into()),
                insert: false,
                succs: vec![OpId::new(7, 1), OpId::new(8, 2), OpId::new(9, 1)],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(5, 1),
                obj: ObjId(OpId::new(1, 1)),
                action: Action::Set,
                value: ScalarValue::str("inner_value2"),
                key: KeyRef::Map("inner_key2".into()),
                insert: false,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
        ];

        with_test_ops(actors, &ops, |opset| {
            let range = opset.scope_to_obj(&ObjId(OpId::new(1, 1)));
            let mut iter = opset.iter_range(&range);
            println!(
                "ITER :: range={:?} pos={} max={}",
                range,
                iter.pos(),
                iter.end_pos()
            );
            for o in &ops {
                println!("OP={:?}", o);
            }
            let op = iter.next().unwrap();
            assert_eq!(ops[3], op);
            let op = iter.next().unwrap();
            assert_eq!(ops[4], op);
            let op = iter.next();
            assert!(op.is_none());
        });
    }
}
