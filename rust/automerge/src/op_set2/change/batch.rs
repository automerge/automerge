use crate::actor::ActorTable;
use crate::automerge::view::Mask;
use crate::hydrate::Value;
use crate::iter::RichTextDiff;
use crate::op_set2::op::SuccessorValue;
use crate::op_set2::types::{Action, KeyRef, MarkData, PropRef, ScalarValue as OpScalarValue};
use crate::op_set2::SuccInsert;
use crate::patches::Events;
use crate::types::{ElemId, ObjId, ObjType, OpId, ScalarValue, SequenceType, SmallHashMap};
use crate::{Automerge, Change, PatchLog, PatchLogMismatch};
use crate::{AutomergeError, TextEncoding};

use super::super::op::{ChangeOp, Op, OpBuilder};
use super::super::op_set::{ObjIdIter, ObjIndex, OpIter, OpSet};

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::Range;

mod transition;
use transition::{CandidateSummary, ValueTransition};

type PredCache = SmallHashMap<OpId, Vec<SuccessorValue>>;

/// Operation scratch data for a dependency-ordered batch of changes.
///
/// The coordinator establishes actors and history before importing operations,
/// then walks the document and installs the resulting updates.
#[derive(Debug, Clone, Default)]
pub(crate) struct BatchApply<'change> {
    ops: Vec<ChangeOp>,
    changes: Vec<&'change Change>,
    pred: PredCache,
    obj_spans: Vec<ObjSpan>,
}

/// Operation-set updates calculated by [`BatchApply::walk_and_record`].
///
/// Pass to [`BatchApply::install`] against the same operation set without
/// intervening mutations. The recorded positions refer to that operation set.
pub(crate) struct BatchUpdates {
    succ: Vec<SuccInsert>,
    conflicts: Vec<Adjust>,
}

struct Untangler<'a> {
    // the tangle of change ops we need to navigate
    change_ops: &'a mut [ChangeOp],
    // these are entry points into the change_op tangle
    // when we see a doc_op.id equal to key, put this vec onto the stack
    // ops inserted after HEAD are put onto the stack immidately
    entry: SmallHashMap<OpId, Vec<usize>>,
    // same concept as entry but internal to the change_ops array
    gosub: SmallHashMap<usize, Vec<usize>>,
    // stack of change ops ready to be processed
    stack: Vec<usize>,
    // these are change ops updating a pre-existing doc op elemid's
    // and are handled differently than inserts
    updates: SmallHashMap<ElemId, Vec<usize>>,
    updates_stack: Vec<usize>,
    pred: &'a mut PredCache,
    // Top and Conflicts keep track of changes that need to
    // be made to the index.top and index.visible columns
    top: Top,
    conflicts: &'a mut Vec<Adjust>,
    value: ValueState<'a>,
    seq_type: SequenceType,
    text_encoding: TextEncoding,
    count: usize,
    index: usize,
    max: usize,
    width: usize,
    stop_after: Option<usize>,
    track_marks: bool,
}

impl<'a> Untangler<'a> {
    fn flush(&mut self, log: &mut Events<'_>) {
        self.value.list_flush(self.index, log);
        self.top.reset(self.conflicts);
        self.index += self.width;
        self.width = 0;
    }

    fn handle_doc_op(&mut self, doc_op: &Op<'a>, succ: &mut Vec<SuccInsert>, log: &mut Events<'_>) {
        let effect @ SuccessorEffect { deleted, .. } = process_pred(doc_op, self.pred, succ);

        if doc_op.insert {
            self.flush(log);
            self.value.key = Some(PropRef::Seq(self.index));
        }

        // A doc op hidden by the mask snapshot is invisible: it occupies no
        // width in the patch index and takes no part in top/conflict tracking.
        // Mask-aware visibility is computed once here and shared by the
        // width accounting, the candidate summaries and top/conflict
        // tracking: an op whose only deleting successor is hidden by the
        // mask is visible (restored), so raw `Op::visible()` must not be
        // consulted for any of them.
        let hidden = self.value.hides(&doc_op.id);
        let visible = !hidden && self.value.masked_visible(doc_op);
        if visible && !deleted {
            self.width = doc_op.width(self.seq_type, self.text_encoding);
        }
        self.value.process_doc_op(doc_op, effect);
        if !hidden {
            self.top
                .process_doc_op(self.change_ops, doc_op, deleted, visible);
        }
    }

    fn element_update(&mut self, doc_op: &Op<'_>) {
        while let Some(last) = self.updates_stack.last().copied() {
            if doc_op.insert || doc_op.id > self.change_ops[last].id() {
                self.updates_stack.pop();
                self.change_ops[last].pos = Some(doc_op.pos);
                self.change_ops[last].subsort = self.count;
                if self.change_ops[last].visible() {
                    self.width = self.change_ops[last].width(self.seq_type, self.text_encoding);
                }
                self.value.process_change_op(&self.change_ops[last]);
                self.count += 1;
                self.top
                    .process_change_op(self.conflicts, self.change_ops, last);
            } else {
                break;
            }
        }
    }

    fn finish_updates(&mut self) {
        for i in self.updates_stack.iter().rev() {
            self.change_ops[*i].pos = Some(self.max);
            self.change_ops[*i].subsort = self.count;
            // as in `element_update`: the doc op's walk already counted the
            // element, unless a successor in this batch deletes it; an
            // update that isn't visible (an increment, or one the mask
            // hides) leaves it as it is
            if self.change_ops[*i].visible() {
                self.width = self.change_ops[*i].width(self.seq_type, self.text_encoding);
            }
            self.value.process_change_op(&self.change_ops[*i]);

            self.top
                .process_change_op(self.conflicts, self.change_ops, *i);

            self.count += 1;
        }
    }

    fn finish_inserts(&mut self, log: &mut Events<'_>) {
        while !self.stack.is_empty() {
            self.untangle_inner(self.max, log);
        }
    }

    fn finish(mut self, log: &mut Events<'_>) {
        self.finish_updates();

        self.flush(log);

        assert!(self.entry.is_empty());

        self.finish_inserts(log);

        self.flush(log);

        assert_eq!(self.top, Top::Nothing);

        self.change_ops.sort_by(|a, b| {
            a.pos
                .unwrap()
                .cmp(&b.pos.unwrap())
                .then_with(|| a.subsort.cmp(&b.subsort))
        });
    }

    fn untangle_inserts(&mut self, id: OpId, insert_pos: usize, log: &mut Events<'_>) {
        self.flush(log);

        if let Err(n) = self
            .stack
            .binary_search_by(|n| self.change_ops[*n].id().cmp(&id))
        {
            while self.stack.len() > n {
                self.untangle_inner(insert_pos, log);
            }
        }
        if let Some(v) = self.entry.remove(&id) {
            self.stack.extend(v);
        }
        if let Some(u) = self.updates.get(&ElemId(id)) {
            self.updates_stack.extend(u.iter().rev());
        }
    }

    fn untangle_inner(&mut self, insert_pos: usize, log: &mut Events<'_>) -> Option<()> {
        let mut pos = self.stack.pop()?;
        let op = self.change_ops.get_mut(pos)?;

        let mut conflict = false;
        let mut vis = None;

        let key = KeyRef::Seq(ElemId(op.id()));

        assert!(op.pos.is_none());
        op.pos = Some(insert_pos);
        op.subsort = self.count;
        self.count += 1;

        if op.is_set_or_make() && !op.has_succ() && !op.masked {
            vis = Some(pos);
        } else if op.action() == Action::Mark && !op.masked {
            self.value.process_mark(op.id(), op.mark_data());
        }

        if let Some(v) = self.gosub.get(&pos) {
            self.stack.extend(v);
        }

        for i in (pos + 1)..self.change_ops.len() {
            let next_vis = {
                let next_op = &mut self.change_ops[i];

                pos += 1;

                if next_op.insert() || next_op.key() != &key {
                    break;
                }

                next_op.pos = Some(insert_pos);
                next_op.subsort = self.count;
                self.count += 1;

                next_op.is_set_or_make() && !next_op.has_succ() && !next_op.masked
            };

            if next_vis {
                // borrow checker stuff
                if let Some(conflict_pos) = vis {
                    self.change_ops[conflict_pos].conflicted = true;
                    conflict = true;
                }
                vis = Some(pos);
            }
        }

        if let Some(p) = vis {
            let op = &mut self.change_ops[p];
            if self.seq_type == SequenceType::List {
                let value = op.hydrate_value_and_fix_counters(self.text_encoding);
                log.insert(op.bld.obj, self.index, value, op.id(), conflict);
                self.index += 1;
            } else {
                let marks = self.value.marks.after.current_without_unmarks();
                match op.bld.action {
                    Action::MakeMap => {
                        // Block markers
                        log.insert(
                            op.bld.obj,
                            self.index,
                            Value::map(),
                            op.bld.id,
                            op.conflicted,
                        );
                    }
                    _ => {
                        log.splice(op.bld.obj, self.index, op.bld.as_str(), marks);
                    }
                }
                self.index += op.width(self.seq_type, self.text_encoding);
            }
        }

        Some(())
    }

    fn new(
        value: ValueState<'a>,
        conflicts: &'a mut Vec<Adjust>,
        change_ops: &'a mut [ChangeOp],
        pred: &'a mut PredCache,
        max: usize,
    ) -> Self {
        let mut e_to_i = SmallHashMap::default();
        let mut gosub: SmallHashMap<usize, Vec<usize>> = HashMap::default();
        let mut entry: SmallHashMap<OpId, Vec<usize>> = HashMap::default();
        let mut stack: Vec<usize> = Vec::with_capacity(change_ops.len());
        let mut updates: SmallHashMap<ElemId, Vec<usize>> = HashMap::default();
        let mut last_e = None;
        for (i, op) in change_ops.iter_mut().enumerate() {
            if let Some(mut successors) = pred.remove(&op.id()) {
                let is_counter = matches!(op.bld.value, OpScalarValue::Counter(_));
                normalize_increment_successors(is_counter, &mut successors);
                op.succ = successors;
            }
            if let KeyRef::Seq(e) = op.key() {
                if op.insert() {
                    if let Some(j) = e_to_i.get(e) {
                        gosub.entry(*j).or_default().push(i);
                    } else if e.is_head() {
                        stack.push(i);
                    } else {
                        entry.entry(e.0).or_default().push(i);
                    }
                } else if last_e != Some(*e) {
                    updates.entry(*e).or_default().push(i);
                }
                if op.insert() {
                    let this_e = ElemId(op.id());
                    e_to_i.insert(this_e, i);
                    last_e = Some(this_e);
                }
            }
        }
        let updates_stack = Vec::with_capacity(change_ops.len());
        Self {
            gosub,
            entry,
            stack,
            pred,
            change_ops,
            updates,
            seq_type: value.seq_type,
            text_encoding: value.text_encoding,
            conflicts,
            updates_stack,
            top: Top::Nothing,
            count: 0,
            index: 0,
            width: 0,
            value,
            max,
            stop_after: None,
            track_marks: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct SeqReach {
    first: usize,
    last: usize,
}

impl SeqReach {
    fn find(ops: &OpSet, obj_range: &Range<usize>, change_ops: &[ChangeOp]) -> Option<Self> {
        let mut reach: Option<SeqReach> = None;
        let mut touch = |pos: usize| {
            reach = Some(match reach.take() {
                None => SeqReach {
                    first: pos,
                    last: pos,
                },
                Some(r) => SeqReach {
                    first: r.first.min(pos),
                    last: r.last.max(pos),
                },
            })
        };
        let mut last_e = None;
        for op in change_ops {
            if let KeyRef::Seq(e) = op.key() {
                if e.is_head() {
                    if op.insert() {
                        return None;
                    }
                } else if last_e != Some(*e) {
                    if let Some(pos) = ops.op_pos_in(e.0, obj_range) {
                        touch(pos);
                    }
                }
                last_e = Some(*e);
            }
            for p in op.pred() {
                if let Some(pos) = ops.op_pos_in(*p, obj_range) {
                    touch(ops.element_start(pos, obj_range)?);
                }
            }
        }
        reach
    }
}

#[cfg(test)]
thread_local! {
    static WALKED_DOC_OPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<'a> Untangler<'a> {
    fn start_at(&mut self, ops: &OpSet, obj_range: &Range<usize>, reach: &SeqReach, marks: bool) {
        self.index = ops.seq_index_at(obj_range, reach.first, self.seq_type);
        if marks {
            for (id, data) in ops.open_marks_at(obj_range, reach.first) {
                self.value.marks.before.mark_begin(id, data.clone());
                self.value.marks.after.mark_begin(id, data);
            }
        }
        self.track_marks = marks;
        self.stop_after = Some(reach.last);
        #[cfg(any(test, feature = "slow_path_assertions"))]
        self.check_start(ops, obj_range, reach.first, marks);
    }

    #[cfg(any(test, feature = "slow_path_assertions"))]
    fn check_start(&self, ops: &OpSet, obj_range: &Range<usize>, first: usize, marks: bool) {
        let mut index = 0;
        let mut width = 0;
        let mut state = RichTextDiff::default();
        for op in ops.iter_range(&(obj_range.start..first)) {
            if op.insert {
                index += width;
                width = 0;
            }
            let hidden = self.value.hides(&op.id);
            if !hidden && self.value.masked_visible(&op) {
                width = op.width(self.seq_type, self.text_encoding);
            }
            if op.action == Action::Mark && !hidden {
                state.before.process(op.id, op.action());
                state.after.process(op.id, op.action());
            }
        }
        assert!(ops
            .iter_range(&(first..first + 1))
            .next()
            .is_some_and(|op| op.insert));
        assert_eq!(self.index, index + width);
        if marks {
            assert_eq!(self.value.marks.before, state.before);
            assert_eq!(self.value.marks.after, state.after);
        }
    }

    fn done_before(&self, doc_op: &Op<'_>) -> bool {
        doc_op.insert
            && self.stop_after.is_some_and(|last| doc_op.pos > last)
            && self.stack.is_empty()
            && self.updates_stack.is_empty()
            && self.entry.is_empty()
            && (!self.track_marks || self.value.marks.before == self.value.marks.after)
    }
}

fn walk_list<'a>(
    mut ut: Untangler<'a>,
    doc_ops: OpIter<'a>,
    succ: &mut Vec<SuccInsert>,
    log: &mut Events<'_>,
) {
    for op in doc_ops {
        if ut.done_before(&op) {
            break;
        }
        #[cfg(test)]
        WALKED_DOC_OPS.with(|n| n.set(n.get() + 1));
        ut.element_update(&op);

        if op.insert {
            ut.untangle_inserts(op.id, op.pos, log);
        }

        ut.handle_doc_op(&op, succ, log);
    }

    ut.finish(log);
}

struct MapWalker<'a, 'b, 'c> {
    ops: OpIter<'a>,
    log: &'b mut Events<'c>,
    pred: &'b mut PredCache,
    succ: &'b mut Vec<SuccInsert>,
    value: ValueState<'a>,
    pos: usize,
    doc_op: Option<Op<'a>>,
    conflicts: &'b mut Vec<Adjust>,
    top: Top,
}

#[derive(Debug, Clone)]
enum Adjust {
    Conflict(usize),
    Expose(usize),
}

#[derive(PartialEq, Debug)]
enum Top {
    Nothing,
    ChangeIndex(usize),
    Doc(usize),
    Expose(usize),
}

impl Top {
    fn reset(&mut self, conflicts: &mut Vec<Adjust>) {
        if let Top::Expose(i) = self {
            conflicts.push(Adjust::Expose(*i));
        }
        *self = Top::Nothing;
    }

    fn process_doc_op(&mut self, ops: &mut [ChangeOp], d: &Op<'_>, deleted: bool, visible: bool) {
        // `visible` is the caller's mask-aware visibility for `d`; the raw
        // successor check would miss values restored by the mask.
        if visible {
            if deleted {
                if let Top::Doc(i) = self {
                    *self = Top::Expose(*i)
                }
            } else {
                if let Top::ChangeIndex(i) = self {
                    ops[*i].conflicted = true
                }
                *self = Top::Doc(d.pos);
            }
        }
    }

    fn process_change_op(&mut self, conflicts: &mut Vec<Adjust>, ops: &mut [ChangeOp], pos: usize) {
        if ops[pos].visible() {
            match self {
                Top::ChangeIndex(i) => ops[*i].conflicted = true,
                Top::Doc(i) => conflicts.push(Adjust::Conflict(*i)),
                _ => {}
            }
            *self = Top::ChangeIndex(pos);
        }
    }
}

impl<'a, 'b, 'c> MapWalker<'a, 'b, 'c> {
    fn new(
        value: ValueState<'a>,
        mut ops: OpIter<'a>,
        pred: &'b mut PredCache,
        succ: &'b mut Vec<SuccInsert>,
        log: &'b mut Events<'c>,
        conflicts: &'b mut Vec<Adjust>,
    ) -> Self {
        let pos = ops.pos();
        let doc_op = ops.next();
        let top = Top::Nothing;
        MapWalker {
            ops,
            log,
            pos,
            doc_op,
            pred,
            succ,
            value,
            conflicts,
            top,
        }
    }

    fn next_doc_op(&mut self) {
        self.pos = self.ops.pos();
        self.doc_op = self.ops.next();
    }

    fn change_op(&mut self, ops: &mut [ChangeOp], pos: usize) {
        if let Some(mut successors) = self.pred.remove(&ops[pos].id()) {
            let is_counter = matches!(ops[pos].bld.value, OpScalarValue::Counter(_));
            normalize_increment_successors(is_counter, &mut successors);
            ops[pos].succ = successors
        }

        self.advance_doc_op(pos, ops);

        if ops[pos].prop() != self.value.key {
            self.value.map_flush(self.log);
            self.value.key = ops[pos].prop_static();
            self.top.reset(self.conflicts);
        }
        self.value.process_change_op(&ops[pos]);

        ops[pos].pos = Some(self.pos);

        self.top.process_change_op(self.conflicts, ops, pos);
    }

    fn advance_doc_op(&mut self, pos: usize, ops: &mut [ChangeOp]) {
        while let Some(d) = self.doc_op.as_ref() {
            // TODO - sometimes we can fast forward to the next property
            match d.key.partial_cmp(ops[pos].key()) {
                Some(Ordering::Greater) => break,
                Some(Ordering::Equal) if d.id > ops[pos].id() => break,
                _ => {
                    let effect @ SuccessorEffect { deleted, .. } =
                        process_pred(d, self.pred, self.succ);
                    if d.prop() != self.value.key {
                        self.value.map_flush(self.log);
                        self.value.key = d.prop();
                        self.top.reset(self.conflicts);
                    }
                    self.value.process_doc_op(d, effect);
                    if !self.value.hides(&d.id) {
                        let visible = self.value.masked_visible(d);
                        self.top.process_doc_op(ops, d, deleted, visible);
                    }
                }
            }
            self.next_doc_op();
        }
    }

    fn finish(&mut self, ops: &mut [ChangeOp]) {
        while let Some(d) = self.doc_op.as_ref() {
            let effect @ SuccessorEffect { deleted, .. } = process_pred(d, self.pred, self.succ);
            if d.prop() == self.value.key {
                if !self.value.hides(&d.id) {
                    let visible = self.value.masked_visible(d);
                    self.top.process_doc_op(ops, d, deleted, visible);
                }
                self.value.process_doc_op(d, effect);
                self.next_doc_op();
            } else {
                break;
            }
        }
        self.value.map_flush(self.log);
        self.top.reset(self.conflicts);
    }
}

/// For a non-counter predecessor, replace increment amounts with `None` so
/// those successors are treated as overwrites. Counter predecessors retain
/// their increment amounts.
fn normalize_increment_successors(is_counter: bool, successors: &mut [SuccessorValue]) {
    if !is_counter {
        for value in successors {
            value.reset_increment();
        }
    }
}

/// The combined effect of this batch’s successors on an existing operation:
/// whether they suppress it, and their total counter increment.
#[derive(Debug, Default, Clone, Copy)]
struct SuccessorEffect {
    deleted: bool,
    increment: i64,
}

impl SuccessorEffect {
    fn increment(&mut self, n: i64) {
        self.increment += n
    }

    fn deleted(&mut self) {
        self.deleted = true;
    }
}

/// Collect the incoming successors of `d`, append their links to the deferred
/// successor buffer, and return their combined effect on `d`.
///
/// After normalization, a `None` increment denotes a suppressing successor;
/// `Some(n)` contributes a counter increment. A masked successor keeps its
/// link in the index but contributes neither.
fn process_pred(d: &Op<'_>, pred: &mut PredCache, succ: &mut Vec<SuccInsert>) -> SuccessorEffect {
    let Some(mut successors) = pred.remove(&d.id) else {
        return SuccessorEffect::default();
    };
    normalize_increment_successors(d.is_counter(), &mut successors);
    let (effect, items) = successors.iter().fold(
        (
            SuccessorEffect::default(),
            Vec::with_capacity(successors.len()),
        ),
        |(mut effect, mut items), v| {
            let inc = v.get_increment();
            if !v.is_masked() {
                match inc {
                    Some(n) => effect.increment(n),
                    None => effect.deleted(),
                }
            }
            items.push(*v);
            (effect, items)
        },
    );
    succ.extend(d.add_succs(items));
    effect
}

/// Tracks one map property or sequence element while a batch is walked: its
/// visible candidates before and after the batch, and its formatting context.
///
/// Flushing hands the two summaries to the private `transition` module, which
/// classifies and encodes the change into the patch log.
#[derive(Debug, Clone)]
struct ValueState<'a> {
    obj: ObjId,
    seq_type: SequenceType,
    text_encoding: TextEncoding,
    key: Option<PropRef<'a>>,
    before: CandidateSummary,
    after: CandidateSummary,
    marks: RichTextDiff<'a>,
    /// The mask snapshot the batch walks under; fixed for the whole walk.
    /// A doc op it hides is not a candidate in either summary.
    mask: Option<&'a Mask>,
    /// The op set the batch walks over, for its visibility index. The walk
    /// completes before the batch mutates the op set, so the index is the
    /// one derived under `mask`.
    op_set: &'a OpSet,
}

impl<'a> ValueState<'a> {
    fn new(
        obj: ObjId,
        encoding: SequenceType,
        text_encoding: TextEncoding,
        mask: Option<&'a Mask>,
        op_set: &'a OpSet,
    ) -> Self {
        Self {
            obj,
            seq_type: encoding,
            text_encoding,
            key: None,
            before: CandidateSummary::default(),
            after: CandidateSummary::default(),
            marks: RichTextDiff::default(),
            mask,
            op_set,
        }
    }

    /// Whether the mask snapshot hides this doc op.
    fn hides(&self, id: &OpId) -> bool {
        self.mask.is_some_and(|m| m.hides(id))
    }

    /// Whether this doc op is visible under the mask snapshot: a stored
    /// successor only overwrites it if the mask does not hide that
    /// successor too. The visibility index is built under the mask, so it
    /// holds the answer.
    fn masked_visible(&self, doc_op: &Op<'a>) -> bool {
        self.op_set.indexed_visible(doc_op.pos)
    }

    fn process_doc_op(&mut self, doc_op: &Op<'a>, effect: SuccessorEffect) {
        // A hidden doc op is invisible before and after the batch: it enters
        // neither summary and its mark must not leak into the rich-text diff.
        if self.hides(&doc_op.id) {
            return;
        }
        match doc_op.action {
            Action::Increment => {}
            Action::Mark => {
                self.marks.before.process(doc_op.id, doc_op.action());
                self.marks.after.process(doc_op.id, doc_op.action());
            }
            _ => {
                if self.masked_visible(doc_op) {
                    // OpIter yields stored counter bases, not their current
                    // totals. Under a mask only un-hidden increments count.
                    let mut doc_op = doc_op.clone();
                    doc_op.set_counter_from_index(self.op_set);
                    let mut value = doc_op.hydrate_value(self.text_encoding);
                    // Before always includes this candidate, even if the batch
                    // deletes it. Only after gets new counter contributions.
                    self.before.add_existing(doc_op.id, value.clone());
                    if !effect.deleted {
                        if let Value::Scalar(ScalarValue::Counter(c)) = &mut value {
                            c.increment(effect.increment);
                        }
                        self.after.add_existing(doc_op.id, value);
                    }
                }
            }
        }
    }

    fn process_mark(&mut self, id: OpId, data: Option<MarkData<'static>>) {
        if let Some(data) = data {
            self.marks.after.mark_begin(id, data);
        } else {
            self.marks.after.mark_end(id);
        }
    }

    fn process_change_op(&mut self, op: &ChangeOp) {
        // A masked incoming op is never a candidate and its mark is skipped.
        if op.masked {
            return;
        }
        match op.action() {
            // Successor lists already supply the complete counter contribution.
            Action::Delete | Action::Increment => {}
            Action::Mark => self.process_mark(op.id(), op.mark_data()),
            _ => {
                if op.visible() {
                    self.after.add_incoming(
                        op.id(),
                        op.hydrate_value_and_fix_counters(self.text_encoding),
                    );
                }
            }
        }
    }

    fn map_flush(&mut self, log: &mut Events<'_>) {
        let before = std::mem::take(&mut self.before);
        let after = std::mem::take(&mut self.after);
        if let Some(PropRef::Map(key)) = self.key.take() {
            ValueTransition::new(before, after).emit_map(self.obj, &key, log);
        }
    }

    fn list_flush(&mut self, index: usize, log: &mut Events<'_>) {
        if self.key.take().is_none() {
            return;
        }
        let before = std::mem::take(&mut self.before);
        let after = std::mem::take(&mut self.after);
        ValueTransition::new(before, after).emit_sequence(
            self.obj,
            index,
            self.seq_type,
            self.text_encoding,
            &self.marks,
            log,
        );
    }
}

fn walk_map(mw: &mut MapWalker<'_, '_, '_>, change_ops: &mut [ChangeOp]) {
    for pos in 0..change_ops.len() {
        mw.change_op(change_ops, pos);
    }
    mw.finish(change_ops);
}

impl<'change> BatchApply<'change> {
    pub(crate) fn new(changes: Vec<&'change Change>) -> Self {
        Self {
            ops: Vec::default(),
            changes,
            pred: PredCache::default(),
            obj_spans: Vec::default(),
        }
    }

    pub(crate) fn changes(&self) -> &[&'change Change] {
        &self.changes
    }

    /// Convert incoming operations using the actor table and mask snapshot.
    pub(crate) fn import_ops(&mut self, actors: &ActorTable, mask: Option<&Mask>) {
        for change in &self.changes {
            self.ops
                .extend(import_change_ops(change, actors, mask).unwrap());
        }
    }

    pub(crate) fn install(&mut self, ops: &mut OpSet, updates: BatchUpdates) {
        for adjustment in updates.conflicts {
            match adjustment {
                Adjust::Conflict(index) => ops.conflict(index),
                Adjust::Expose(index) => ops.expose(index),
            }
        }

        ops.add_succ(&updates.succ);
        self.insert_runs_of_ops(ops);
    }

    pub(crate) fn walk_and_record(
        &mut self,
        doc: &Automerge,
        log: &mut PatchLog,
        mask: Option<&Mask>,
    ) -> Result<BatchUpdates, PatchLogMismatch> {
        let mut obj_info = doc.ops().obj_info.clone();

        self.order_ops_for_doc(&mut obj_info);

        let mut succ = vec![];

        let mut conflicts = vec![];

        // The walk records the batch's events and moves the observed view past
        // it in one operation. That view only depends on the change graph and
        // the mask (`mask`), so computing it here — before the deferred op-set
        // mutations in install — names the same view as after them. The
        // coordinator already aligned the log with the pre-insertion actors, so
        // migrating onto the superset of actors cannot fail.
        {
            let ops = &mut self.ops;
            let pred = &mut self.pred;
            let obj_spans = &self.obj_spans;
            let succ = &mut succ;
            let conflicts = &mut conflicts;
            log.record(
                doc,
                |log| {
                    let mut walker = ObjWalker::new(doc.ops());
                    for os in obj_spans {
                        let obj_range = walker.seek_to_obj(os.obj);
                        let doc_ops = doc.ops().iter_range(&obj_range);
                        match obj_info.object_type(&os.obj) {
                            Some(ObjType::Map) => {
                                let value = ValueState::new(
                                    os.obj,
                                    SequenceType::List,
                                    doc.text_encoding(),
                                    mask,
                                    doc.ops(),
                                );
                                let mut walker =
                                    MapWalker::new(value, doc_ops, pred, succ, log, conflicts);
                                let change_ops = &mut ops[os.span.clone()];
                                walk_map(&mut walker, change_ops);
                            }
                            Some(otype) if otype.is_sequence() => {
                                let sequence_type = match otype {
                                    ObjType::Text => SequenceType::Text,
                                    ObjType::List => SequenceType::List,
                                    _ => unreachable!(),
                                };
                                let value = ValueState::new(
                                    os.obj,
                                    sequence_type,
                                    doc.text_encoding(),
                                    mask,
                                    doc.ops(),
                                );
                                let change_ops = &mut ops[os.span.clone()];
                                let reach = SeqReach::find(doc.ops(), &obj_range, change_ops);
                                let mut ut = Untangler::new(
                                    value,
                                    conflicts,
                                    change_ops,
                                    pred,
                                    doc_ops.end_pos(),
                                );
                                let doc_ops = match reach {
                                    Some(reach) => {
                                        let marks = log.is_active();
                                        ut.start_at(doc.ops(), &obj_range, &reach, marks);
                                        doc.ops().iter_range(&(reach.first..obj_range.end))
                                    }
                                    None => doc_ops,
                                };
                                walk_list(ut, doc_ops, succ, log);
                            }
                            _ => panic!("Obj {:?} Missing from Index", os.obj),
                        }
                    }
                },
                |d| d.visible_current(),
            )?;
        }

        #[cfg(feature = "slow_path_assertions")]
        {
            // should always be ordered correctly - just double checking
            let mut tmp_succ = succ.clone();
            tmp_succ.sort_by(|a, b| {
                a.pos
                    .cmp(&b.pos)
                    .then_with(|| a.sub_pos.cmp(&b.sub_pos))
                    .then_with(|| a.id.counter().cmp(&b.id.counter()))
                    .then_with(|| a.id.actor().cmp(&b.id.actor()))
            });
            debug_assert_eq!(succ, tmp_succ);
        }

        Ok(BatchUpdates { succ, conflicts })
    }

    fn insert_runs_of_ops(&mut self, ops: &mut OpSet) {
        let mut last_pos = None;
        let mut start = 0;
        let mut shift = 0;
        for (i, op) in self.ops.iter().enumerate() {
            if op.pos != last_pos {
                if let Some(pos) = last_pos {
                    let end = i;
                    shift += self.insert_ops(ops, pos + shift, start..end);
                    start = end;
                }
                last_pos = op.pos;
            }
        }
        if let Some(pos) = last_pos {
            self.insert_ops(ops, pos + shift, start..self.ops.len());
        }
    }

    fn insert_ops(&self, ops: &mut OpSet, pos: usize, range: Range<usize>) -> usize {
        let batch = &self.ops[range];
        let start = ops.len();
        ops.splice(pos, batch);
        ops.len() - start
    }

    fn order_ops_for_doc(&mut self, obj_info: &mut ObjIndex) {
        self.ops.sort_by(|a, b| {
            a.bld.obj.cmp(&b.bld.obj).then_with(|| {
                match a.elemid_or_key().partial_cmp(&b.elemid_or_key()) {
                    Some(Ordering::Equal) | None => a.bld.id.cmp(&b.bld.id),
                    Some(order) => order,
                }
            })
        });
        let mut start = 0;
        let mut last_obj = None;
        for (i, o) in self.ops.iter().enumerate() {
            for p in o.pred().iter() {
                self.pred.entry(*p).or_default().push(SuccessorValue::new(
                    o.id(),
                    o.get_increment_value(),
                    o.masked,
                ))
            }
            if let Some(info) = o.obj_info() {
                obj_info.insert(o.id(), info)
            }
            if Some(o.bld.obj) != last_obj {
                if let Some(obj) = last_obj {
                    self.obj_spans.push(ObjSpan {
                        obj,
                        span: start..i,
                    });
                }
                start = i;
                last_obj = Some(o.bld.obj);
            }
        }
        if let Some(obj) = last_obj {
            let span = start..self.ops.len();
            self.obj_spans.push(ObjSpan { obj, span });
        }
    }
}

#[derive(Debug, Clone)]
struct ObjWalker<'a> {
    iter: ObjIdIter<'a>,
}

impl<'a> ObjWalker<'a> {
    fn new(ops: &'a OpSet) -> Self {
        let iter = ops.obj_id_iter();
        Self { iter }
    }

    fn seek_to_obj(&mut self, obj: ObjId) -> Range<usize> {
        self.iter.seek_to_value(obj)
    }
}

#[derive(Debug, Clone, Default)]
struct ObjSpan {
    obj: ObjId,
    span: Range<usize>,
}

/// Convert a change's operations to document-local actor indices.
///
/// Every actor referenced by the change must already be in `actors`. The mask
/// uses those same indices. Neither input is modified, and returned operations
/// have not been installed into the operation set.
fn import_change_ops(
    change: &Change,
    actors: &ActorTable,
    mask: Option<&Mask>,
) -> Result<Vec<ChangeOp>, AutomergeError> {
    let actors: Vec<_> = change.actors().map(|a| actors.lookup(a).unwrap()).collect();

    change
        .iter_ops()
        .enumerate()
        .map(|(i, c)| {
            let id = OpId::new(change.start_op().get() + i as u64, 0).map(&actors)?;
            let key = c.key.map(&actors)?;
            let obj = c.obj.map(&actors)?;
            let pred = c
                .pred
                .into_iter()
                .map(|id| id.map(&actors))
                .collect::<Result<Vec<_>, _>>()?;
            let bld = OpBuilder {
                id,
                obj,
                key,
                action: c.action.try_into().map_err(AutomergeError::encoding)?,
                value: c.val.into_ref(),
                mark_name: c.mark_name.map(String::from).map(Cow::Owned),
                expand: c.expand,
                insert: c.insert,
                pred,
            };
            let change = ChangeOp {
                pos: None,
                subsort: 0,
                conflicted: false,
                succ: vec![],
                // The invariant fact for this batch: hidden by the mask
                // snapshot taken before the graph was updated.
                masked: mask.is_some_and(|m| m.hides(&id)),
                bld,
            };
            Ok(change)
        })
        .collect()
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;
    use crate::marks::{ExpandMark, Mark};
    use crate::read::ReadDoc;
    use crate::transaction::Transactable;
    use crate::types;
    use crate::{make_rng, ActorId, AutoCommit, Patch, PatchAction, ROOT};
    use rand::prelude::*;

    /// InsertQuery::resolve had a bug where an increment op before a trailing
    /// insert made the insert resolve to the wrong position. That corrupted the
    /// op grouping so that reconstructing the change via get_changes wrote two
    /// ops into the same column slot.
    #[test]
    fn increment_plus_trailing_insert_keeps_group_order() {
        let mut doc = AutoCommit::new()
            .with_actor("aa".try_into().unwrap())
            .unwrap();
        let list = doc.put_object(&ROOT, "list", crate::ObjType::List).unwrap();
        doc.insert(&list, 0, crate::ScalarValue::counter(5))
            .unwrap();
        let heads = doc.get_heads();

        let mut f = doc.fork().with_actor("bb".try_into().unwrap()).unwrap();
        f.increment(&list, 0, 1).unwrap();
        f.insert(&list, 1, "x").unwrap();

        doc.merge(&mut f).unwrap();

        assert_eq!(doc.length(&list), 2);
        assert_eq!(
            doc.get(&list, 0).unwrap().map(|(v, _)| v),
            Some(crate::Value::counter(6))
        );
        assert_eq!(doc.get(&list, 1).unwrap().map(|(v, _)| v), Some("x".into()));

        let changes = doc.doc.get_changes(&heads);
        let mut replayed = doc.fork_at(&heads).unwrap();
        replayed.apply_changes(changes).unwrap();
        replayed.doc.debug_cmp(&doc.doc);
    }

    impl AutoCommit {
        fn apply_changes_iter(
            &mut self,
            changes: impl IntoIterator<Item = Change> + Clone,
        ) -> Result<(), AutomergeError> {
            let changes = changes.into_iter().collect::<Vec<_>>();
            for c in changes {
                self.apply_changes([c])?;
            }
            self.validate_top_index();
            Ok(())
        }
    }

    #[test]
    fn map_batch_apply() {
        let actor3 = ActorId::try_from("aaaaaa").unwrap();
        let actor2 = ActorId::try_from("bbbbbb").unwrap();
        let actor1 = ActorId::try_from("cccccc").unwrap();

        let mut doc1 = AutoCommit::new().with_actor(actor1).unwrap();
        let map1 = doc1.put_object(&ROOT, "map", ObjType::Map).unwrap();
        doc1.put(&map1, "key1", "val1").unwrap();
        doc1.put(&map1, "key2", "val2").unwrap();

        let heads1 = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(actor2).unwrap();
        doc2.put(&map1, "key1", "val3a").unwrap();
        doc2.put(&map1, "key1", "val3a.1").unwrap();
        doc2.put(&map1, "key1", "val3a.2").unwrap();
        doc2.delete(&map1, "key2").unwrap();
        doc2.put(&map1, "key3", "val4a").unwrap();
        let map2 = doc2.put_object(&map1, "map2", ObjType::Map).unwrap();
        doc2.put(&map2, "key1", "val5a").unwrap();

        let map3 = doc1.put_object(&map1, "map3", ObjType::Map).unwrap();
        doc1.put(&map1, "key1", "val6a").unwrap();
        doc1.put(&map3, "key1", "val7a").unwrap();

        let mut doc3 = doc1.fork().with_actor(actor3).unwrap();
        doc3.put(&map1, "key1", "val3b").unwrap();
        doc3.put(&map1, "key3", "val4b").unwrap();

        let mut doc1_test = doc1.fork();
        let mut changes2 = doc2.get_changes(&heads1);

        let changes3 = doc3.get_changes(&heads1);
        changes2.extend(changes3);

        doc1.apply_changes_iter(changes2.clone()).unwrap();
        doc1_test.doc.apply_changes_batch(changes2.clone()).unwrap();
        doc1_test.validate_top_index();

        doc1.dump();
        doc1_test.dump();
        doc1.doc.debug_cmp(&doc1_test.doc);
    }

    #[test]
    fn list_batch_apply() {
        let actor3 = ActorId::try_from("aaaaaa").unwrap();
        let actor2 = ActorId::try_from("bbbbbb").unwrap();
        let actor1 = ActorId::try_from("cccccc").unwrap();

        let mut doc1 = AutoCommit::new().with_actor(actor1).unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "val1").unwrap();
        doc1.insert(&list, 1, "val2").unwrap();
        doc1.insert(&list, 2, "val3").unwrap();

        let heads1 = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(actor2).unwrap();
        doc2.insert(&list, 1, "val4a").unwrap();
        doc2.insert(&list, 1, "val4b").unwrap();
        doc2.insert(&list, 2, "val4c").unwrap();
        doc2.insert(&list, 0, "val4d").unwrap();
        doc2.insert(&list, 0, "val4e").unwrap();
        doc2.insert(&list, 0, "val4f").unwrap();

        let mut doc3 = doc1.fork().with_actor(actor3).unwrap();
        doc3.insert(&list, 1, "val5a").unwrap();
        doc3.insert(&list, 1, "val5b").unwrap();
        doc3.insert(&list, 2, "val5c").unwrap();
        doc3.insert(&list, 3, "val5d").unwrap();
        doc3.insert(&list, 1, "val5e").unwrap();
        doc3.insert(&list, 1, "val5f").unwrap();
        doc3.insert(&list, 0, "val5g").unwrap();
        doc3.insert(&list, 0, "val5h").unwrap();

        let mut doc1_test = doc1.fork();
        let mut changes2 = doc2.get_changes(&heads1);
        let changes3 = doc3.get_changes(&heads1);
        changes2.extend(changes3);

        doc1.apply_changes_iter(changes2.clone()).unwrap();
        doc1_test.doc.apply_changes_batch(changes2.clone()).unwrap();
        doc1_test.validate_top_index();

        doc1.dump();
        doc1_test.dump();

        doc1.doc.debug_cmp(&doc1_test.doc);
    }

    #[test]
    fn text_batch_apply() {
        let actor3 = ActorId::try_from("aaaaaa").unwrap();
        let actor2 = ActorId::try_from("bbbbbb").unwrap();
        let actor1 = ActorId::try_from("cccccc").unwrap();

        let mut doc1 = AutoCommit::new().with_actor(actor1).unwrap();
        let text = doc1.put_object(&ROOT, "text", ObjType::Text).unwrap();
        doc1.splice_text(&text, 0, 0, "the quick fox jumped over the lazy dog")
            .unwrap();

        let heads1 = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(actor2).unwrap();
        doc2.splice_text(&text, 0, 0, "abc").unwrap();

        let mut doc3 = doc1.fork().with_actor(actor3).unwrap();
        doc3.splice_text(&text, 3, 1, "aalks").unwrap();

        let mut doc1_test = doc1.fork();
        let mut changes2 = doc2.get_changes(&heads1);
        let changes3 = doc3.get_changes(&heads1);
        changes2.extend(changes3);

        doc1.apply_changes_iter(changes2.clone()).unwrap();
        doc1_test.apply_changes_batch(changes2.clone()).unwrap();
        doc1_test.validate_top_index();

        doc1.dump();
        doc1_test.dump();

        doc1.doc.debug_cmp(&doc1_test.doc);
        //assert_eq!(doc1.save(), doc1_test.save());
    }

    #[test]
    fn multi_put_batch_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let heads = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        for i in 0..10 {
            let mut tmp = doc1.fork().with_actor(rng.random()).unwrap();
            tmp.put(&list, 0, i).unwrap();
            doc2.merge(&mut tmp).unwrap();
        }
        let changes = doc2.get_changes(&heads);
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn multi_insert_batch_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let heads = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for i in 0..10 {
            let mut tmp = doc1.fork().with_actor(rng.random()).unwrap();
            tmp.insert(&list, 1, i).unwrap();
            //let change = tmp.get_last_local_change().unwrap();
            doc2.merge(&mut tmp).unwrap();
        }

        let changes = doc2.get_changes(&heads);
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn multi_update_batch_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let heads = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for i in 0..3 {
            let mut tmp = doc1.fork().with_actor(rng.random()).unwrap();
            tmp.put(&list, 2, i).unwrap();
            doc2.merge(&mut tmp).unwrap();
        }

        let changes = doc2.get_changes(&heads);
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn fuzz_batch_list_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut doc1_tmp = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for _ in 0..3 {
            for _ in 0..30 {
                let mut tmp = doc1_tmp.fork().with_actor(rng.random()).unwrap();
                let num_inserts = rng.random::<u32>() % 10 + 1;
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_inserts {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.insert(&list, pos as usize, val()).unwrap();
                }
                for _ in 0..num_updates {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.put(&list, pos as usize, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.delete(&list, pos as usize).unwrap();
                }
                doc2.merge(&mut tmp).unwrap();
            }
            doc1_tmp.merge(&mut doc2).unwrap();
        }

        let changes = doc2.get_changes(&heads);
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn fuzz_batch_map1_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let map1 = doc1.put_object(&ROOT, "map1", ObjType::Map).unwrap();
        let map2 = doc1.put_object(&map1, "map2", ObjType::Map).unwrap();
        let map3 = doc1.put_object(&map2, "map3", ObjType::Map).unwrap();
        let maps = [map1, map2, map3];
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut doc1_tmp = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for _ in 0..3 {
            for _ in 0..30 {
                let mut tmp = doc1_tmp.fork().with_actor(rng.random()).unwrap();
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_updates {
                    let key = format!("key{}", rng.random::<u32>() % 20);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.put(&maps[map as usize], key, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let key = format!("key{}", rng.random::<u32>() % 20);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.delete(&maps[map as usize], key).unwrap();
                }
                doc2.merge(&mut tmp).unwrap();
            }
            doc1_tmp.merge(&mut doc2).unwrap();
        }

        let changes = doc2.get_changes(&heads);
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn fuzz_batch_map2_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let map1 = doc1.put_object(&ROOT, "map1", ObjType::Map).unwrap();
        let map2 = doc1.put_object(&map1, "map2", ObjType::Map).unwrap();
        let map3 = doc1.put_object(&map2, "map3", ObjType::Map).unwrap();
        let maps = [map1, map2, map3];
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut doc1_tmp = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for _ in 0..3 {
            for _ in 0..30 {
                let mut tmp = doc1_tmp.fork().with_actor(rng.random()).unwrap();
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_updates {
                    let key = format!("key{}", rng.random::<u32>() % 1000);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.put(&maps[map as usize], key, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let key = format!("key{}", rng.random::<u32>() % 1000);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.delete(&maps[map as usize], key).unwrap();
                }
                doc2.merge(&mut tmp).unwrap();
            }
            doc1_tmp.merge(&mut doc2).unwrap();
        }

        let changes = doc2.get_changes(&heads);

        let mut doc_a = doc1;
        let mut doc_b = doc_a.clone();

        doc_a.update_diff_cursor();
        doc_a.apply_changes_batch(changes.clone()).unwrap();
        doc_a.validate_top_index();
        doc_b.apply_changes_iter(changes).unwrap();

        let final_heads = doc_a.get_heads();

        assert_eq!(doc_a.save(), doc_b.save());

        let pa = doc_a.diff_incremental();
        let pb = doc_b.diff(&heads, &final_heads);

        let len = std::cmp::max(pa.len(), pb.len());

        for i in 0..len {
            if pa.get(i) != pb.get(i) {
                log!(" i={} ", i);
                log!(" pa={:?}", pa.get(i));
                log!(" pb={:?}", pb.get(i));
            }
        }

        if pa != pb {
            panic!()
        }
    }

    #[test]
    fn fuzz_batch_map_counter_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let map1 = doc1.put_object(&ROOT, "map1", ObjType::Map).unwrap();
        doc1.put(&map1, "key1", ScalarValue::counter(10)).unwrap();
        doc1.increment(&map1, "key1", 15).unwrap();
        doc1.increment(&map1, "key1", 10).unwrap();
        let map2 = doc1.put_object(&map1, "map2", ObjType::Map).unwrap();
        doc1.put(&map2, "key1", ScalarValue::counter(100)).unwrap();
        doc1.increment(&map2, "key1", 20).unwrap();
        doc1.increment(&map2, "key1", 1).unwrap();
        doc1.delete(&map2, "key1").unwrap();
        doc1.put(&map2, "key1", ScalarValue::counter(101)).unwrap();
        doc1.increment(&map2, "key1", 1).unwrap();
        let map3 = doc1.put_object(&map2, "map3", ObjType::Map).unwrap();
        doc1.put(&map3, "key1", ScalarValue::counter(1000)).unwrap();
        doc1.increment(&map3, "key1", 30).unwrap();
        let maps = [map1, map2, map3];
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut doc1_tmp = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for _ in 0..4 {
            for _ in 0..30 {
                let mut tmp = doc1_tmp.fork().with_actor(rng.random()).unwrap();
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_updates {
                    let key = format!("key{}", rng.random::<u32>() % 30);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    if let Ok(Some((
                        types::Value::Scalar(Cow::Owned(ScalarValue::Counter(_))),
                        _,
                    ))) = tmp.get(&maps[map as usize], &key)
                    {
                        tmp.increment(&maps[map as usize], key, val()).unwrap();
                    } else {
                        tmp.put(&maps[map as usize], key, ScalarValue::counter(val()))
                            .unwrap();
                    }
                }
                for _ in 0..num_deletes {
                    let key = format!("key{}", rng.random::<u32>() % 30);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.delete(&maps[map as usize], key).unwrap();
                }
                doc2.merge(&mut tmp).unwrap();
            }
            doc1_tmp.merge(&mut doc2).unwrap();
        }

        let changes = doc2.get_changes(&heads);

        let mut doc_a = doc1;
        let mut doc_b = doc_a.clone();

        doc_a.update_diff_cursor();
        doc_a.apply_changes_batch(changes.clone()).unwrap();
        doc_a.validate_top_index();

        doc_b.apply_changes_iter(changes).unwrap();

        let final_heads = doc_a.get_heads();

        assert_eq!(doc_a.save(), doc_b.save());

        let pa = doc_a.diff_incremental();
        let pb = doc_b.diff(&heads, &final_heads);

        let len = std::cmp::max(pa.len(), pb.len());

        for i in 0..len {
            if pa.get(i) != pb.get(i) {
                log!(" i={} ", i);
                log!(" pa={:?}", pa.get(i));
                log!(" pb={:?}", pb.get(i));
            }
        }

        if pa != pb {
            panic!()
        }
    }

    #[test]
    fn batch_counter_list_patch() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let list1 = doc1.put_object(&ROOT, "list1", ObjType::List).unwrap();
        doc1.insert(&list1, 0, ScalarValue::counter(val())).unwrap();
        doc1.insert(&list1, 1, ScalarValue::counter(val())).unwrap();
        doc1.insert(&list1, 2, ScalarValue::counter(val())).unwrap();

        let mut doc1_copy = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2_copy = doc1.fork().with_actor(rng.random()).unwrap();

        let mut changes = vec![];
        //for _ in 0..3 {
        for _ in 0..2 {
            //for _ in 0..10 {
            for _ in 0..2 {
                let mut tmp = doc2.fork().with_actor(rng.random()).unwrap();
                //let num_updates = rng.gen::<usize>() % 10 + 1;
                let num_updates = 2;
                //let num_inserts = rng.gen::<usize>() % 10 + 1;
                let num_inserts = 2;
                //let num_deletes = rng.gen::<usize>() % 2;
                let num_deletes = 1;
                for _ in 0..num_updates {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.increment(&list1, index as usize, val()).unwrap();
                }
                for _ in 0..num_inserts {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.insert(&list1, index as usize, ScalarValue::counter(val()))
                        .unwrap();
                }
                for _ in 0..num_deletes {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.delete(&list1, index as usize).unwrap();
                }
                let change = tmp.get_last_local_change().unwrap();
                changes.push(change);
            }
            merge_and_diff(&mut doc2, &mut doc2_copy, &changes);
        }
        merge_and_diff(&mut doc1, &mut doc1_copy, &changes);
    }

    #[test]
    fn batch_list_patch() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let list1 = doc1.put_object(&ROOT, "list1", ObjType::List).unwrap();
        doc1.insert(&list1, 0, val()).unwrap();
        doc1.insert(&list1, 1, val()).unwrap();
        doc1.insert(&list1, 2, val()).unwrap();

        let mut doc1_copy = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2_copy = doc1.fork().with_actor(rng.random()).unwrap();

        let mut changes = vec![];
        for _ in 0..3 {
            for _ in 0..30 {
                let mut tmp = doc2.fork().with_actor(rng.random()).unwrap();
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_inserts = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_updates {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.put(&list1, index as usize, val()).unwrap();
                }
                for _ in 0..num_inserts {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.insert(&list1, index as usize, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.delete(&list1, index as usize).unwrap();
                }
                let change = tmp.get_last_local_change().unwrap();
                changes.push(change);
            }
            merge_and_diff(&mut doc2, &mut doc2_copy, &changes);
        }
        merge_and_diff(&mut doc1, &mut doc1_copy, &changes);
    }

    #[test]
    fn batch_text_patch() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let text1 = doc1.put_object(&ROOT, "text1", ObjType::Text).unwrap();
        doc1.splice_text(&text1, 0, 0, "--------").unwrap();

        let mut doc1_copy = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2_copy = doc1.fork().with_actor(rng.random()).unwrap();

        let mut changes = vec![];
        for _ in 0..10 {
            for _ in 0..5 {
                let mut tmp = doc2.fork().with_actor(rng.random()).unwrap();
                let num_splices = rng.random::<u32>() % 10 + 1;
                for _ in 0..num_splices {
                    let len = tmp.length(&text1) as u32;
                    let index = rng.random::<u32>() % len;
                    let del = std::cmp::min(rng.random::<u32>() % 2, len - index);
                    tmp.splice_text(
                        &text1,
                        index as usize,
                        del as isize,
                        &format!("[{}]", val()),
                    )
                    .unwrap();
                }
                let change = tmp.get_last_local_change().unwrap();
                changes.push(change);
            }
            merge_and_diff(&mut doc2, &mut doc2_copy, &changes);
        }
        merge_and_diff(&mut doc1, &mut doc1_copy, &changes);
    }

    #[test]
    fn batch_marks_patch() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let text1 = doc1.put_object(&ROOT, "text1", ObjType::Text).unwrap();
        doc1.splice_text(&text1, 0, 0, "---------------------")
            .unwrap();

        let mut doc1_copy = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2_copy = doc1.fork().with_actor(rng.random()).unwrap();

        let mut changes = vec![];
        for _ in 0..5 {
            for _ in 0..10 {
                let mut tmp = doc2.fork().with_actor(rng.random()).unwrap();
                let num_splices = rng.random::<u32>() % 10 + 1;
                for _ in 0..num_splices {
                    let len = tmp.length(&text1) as u32;
                    let index = rng.random::<u32>() % len;
                    let del = std::cmp::min(rng.random::<u32>() % 2, len - index);
                    tmp.splice_text(
                        &text1,
                        index as usize,
                        del as isize,
                        &format!("[{}]", val()),
                    )
                    .unwrap();
                }
                let num_marks = rng.random::<u32>() % 3 + 1;
                for _ in 0..num_marks {
                    let len = tmp.length(&text1) as u32;
                    let a = rng.random::<u32>() % len;
                    let b = rng.random::<u32>() % len;
                    if a == b {
                        continue;
                    }
                    let start = std::cmp::min(a, b);
                    let end = std::cmp::max(a, b);
                    let name = "bold".into();
                    let value = ScalarValue::from(val());
                    let mark = Mark {
                        start: start as usize,
                        end: end as usize,
                        name,
                        value,
                    };
                    tmp.mark(&text1, mark, ExpandMark::After).unwrap();
                }
                let change = tmp.get_last_local_change().unwrap();
                changes.push(change);
            }
            merge_and_diff(&mut doc2, &mut doc2_copy, &changes);
        }
        merge_and_diff(&mut doc1, &mut doc1_copy, &changes);
    }

    #[test]
    fn batch_insert_into_unmarked_text_has_no_marks() {
        let mut doc = AutoCommit::new();
        let text = doc.put_object(&ROOT, "text", ObjType::Text).unwrap();
        doc.splice_text(&text, 0, 0, "0123456789").unwrap();
        let mark = Mark::new("bold".into(), true, 0, 10);
        doc.mark(&text, mark, ExpandMark::Both).unwrap();
        doc.unmark(&text, "bold", 3, 7, ExpandMark::Both).unwrap();
        doc.commit();

        let mut other = doc.fork();
        other.splice_text(&text, 5, 0, "x").unwrap();
        other.commit();
        let change = other.get_last_local_change().unwrap();

        let heads = doc.get_heads();
        doc.update_diff_cursor();
        doc.apply_changes([change]).unwrap();
        let patches = doc.diff_incremental();
        let after = doc.get_heads();
        assert_eq!(patches, doc.diff(&heads, &after));
        assert!(
            matches!(
                &patches[..],
                [Patch {
                    action: PatchAction::SpliceText { marks: None, .. },
                    ..
                }]
            ),
            "{patches:?}"
        );
    }

    fn merge_and_diff(a: &mut AutoCommit, a_copy: &mut AutoCommit, changes: &[Change]) {
        let heads = a.get_heads();

        a.update_diff_cursor();
        a.apply_changes_batch(changes.to_owned()).unwrap();
        a.validate_top_index();
        let pa = a.diff_incremental();
        let final_heads = a.get_heads();

        a_copy.apply_changes_iter(changes.to_owned()).unwrap();
        let pb = a_copy.diff(&heads, &final_heads);

        let len = std::cmp::max(pa.len(), pb.len());

        assert_eq!(a.get_heads(), a_copy.get_heads());

        for i in 0..len {
            if pa.get(i) != pb.get(i) {
                log!(" i={} ", i);
                log!(" pa={:?}", pa.get(i));
                log!(" pb={:?}", pb.get(i));
            }
        }

        if pa != pb {
            panic!()
        }
    }

    fn walked<T>(f: impl FnOnce() -> T) -> (usize, T) {
        let before = WALKED_DOC_OPS.with(|n| n.get());
        let r = f();
        (WALKED_DOC_OPS.with(|n| n.get()) - before, r)
    }

    fn long_text(len: usize) -> (Automerge, crate::ObjId) {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        let text = tx.put_object(&ROOT, "text", ObjType::Text).unwrap();
        let line: String = "the quick brown fox jumps over the lazy dog\n"
            .chars()
            .cycle()
            .take(len)
            .collect();
        tx.splice_text(&text, 0, 0, &line).unwrap();
        let mark = Mark::new("bold".into(), true, len / 4, len * 3 / 4);
        tx.mark(&text, mark, ExpandMark::Both).unwrap();
        tx.commit();
        (doc, text)
    }

    #[test]
    fn remote_change_to_long_text_walks_where_it_lands() {
        type Edit = fn(&mut crate::transaction::Transaction<'_>, &crate::ObjId, usize);
        let edits: [(&str, Edit); 5] = [
            ("insert", |tx, text, len| {
                tx.splice_text(text, len / 2, 0, "hello").unwrap();
            }),
            ("delete", |tx, text, len| {
                tx.splice_text(text, len / 2, 3, "").unwrap();
            }),
            ("mark", |tx, text, len| {
                let mark = Mark::new("italic".into(), true, len / 2, len / 2 + 5);
                tx.mark(text, mark, ExpandMark::After).unwrap();
            }),
            ("unmark", |tx, text, len| {
                tx.unmark(text, "bold", len / 2, len / 2 + 5, ExpandMark::Both)
                    .unwrap();
            }),
            ("append", |tx, text, len| {
                tx.splice_text(text, len, 0, "!").unwrap();
            }),
        ];
        for (name, edit) in edits {
            let mut counts = vec![];
            for len in [1_000, 20_000] {
                let (doc, text) = long_text(len);
                let mut other = doc.fork();
                let mut tx = other.transaction();
                edit(&mut tx, &text, len);
                tx.commit();
                let change = other.get_last_local_change().unwrap().clone();

                let mut quiet = doc.clone();
                let (n_quiet, _) = walked(|| quiet.apply_changes([change.clone()]).unwrap());

                let mut logged = doc.clone();
                let mut log = PatchLog::active();
                let (n_logged, _) = walked(|| {
                    logged
                        .apply_changes_log_patches([change.clone()], &mut log)
                        .unwrap()
                });
                let patches = logged.make_patches(&mut log);
                assert_eq!(
                    patches,
                    other.diff(&doc.get_heads(), &other.get_heads()),
                    "{name}"
                );
                assert_eq!(quiet.save(), other.save(), "{name}");
                assert_eq!(logged.save(), other.save(), "{name}");
                counts.push((n_quiet, n_logged));
            }
            assert_eq!(counts[0], counts[1], "{name}: walk grows with the text");
            assert!(counts[1].0 < 20 && counts[1].1 < 20, "{name}: {counts:?}");
        }
    }

    #[test]
    fn fuzz_small_remote_changes_to_text() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let (base, text) = long_text(400);
        let mut doc = AutoCommit::load(&base.save()).unwrap();
        let mut doc_copy = doc.fork();
        let mut forks: Vec<AutoCommit> = (0..3)
            .map(|_| doc.fork().with_actor(rng.random()))
            .collect();
        for _ in 0..300 {
            let f = &mut forks[rng.random::<u32>() as usize % 3];
            let len = f.length(&text) as u32;
            match rng.random::<u32>() % 5 {
                0 | 1 => {
                    let at = rng.random::<u32>() % (len + 1);
                    f.splice_text(&text, at as usize, 0, &format!("<{}>", val()))
                        .unwrap();
                }
                2 => {
                    let at = rng.random::<u32>() % len;
                    let del = std::cmp::min(rng.random::<u32>() % 4 + 1, len - at);
                    f.splice_text(&text, at as usize, del as isize, "").unwrap();
                }
                3 => {
                    let a = rng.random::<u32>() % len;
                    let b = std::cmp::min(a + rng.random::<u32>() % 20 + 1, len);
                    let name = ["bold", "italic"][rng.random::<u32>() as usize % 2];
                    let mark = Mark::new(name.into(), val(), a as usize, b as usize);
                    let expand = [ExpandMark::Before, ExpandMark::After, ExpandMark::Both]
                        [rng.random::<u32>() as usize % 3];
                    f.mark(&text, mark, expand).unwrap();
                }
                _ => {
                    let a = rng.random::<u32>() % len;
                    let b = std::cmp::min(a + rng.random::<u32>() % 20 + 1, len);
                    f.unmark(&text, "bold", a as usize, b as usize, ExpandMark::After)
                        .unwrap();
                }
            }
            f.commit();
            let change = f.get_last_local_change().unwrap();
            merge_and_diff(&mut doc, &mut doc_copy, &[change]);
            if rng.random::<u32>() % 8 == 0 {
                let f = &mut forks[rng.random::<u32>() as usize % 3];
                f.merge(&mut doc).unwrap();
            }
        }
        let mut whole = AutoCommit::new();
        whole.apply_changes(doc.get_changes(&[])).unwrap();
        whole.doc.debug_cmp(&doc.doc);
        assert_eq!(whole.text(&text).unwrap(), doc.text(&text).unwrap());
        assert_eq!(
            whole.spans(&text).unwrap().collect::<Vec<_>>(),
            doc.spans(&text).unwrap().collect::<Vec<_>>()
        );
    }

    #[test]
    fn map_key_conflict() {
        let mut rng = make_rng();
        let mut doc = AutoCommit::new().with_actor(rng.random()).unwrap();

        doc.put(&ROOT, "key1", "value1").unwrap();

        const CYCLES: u32 = 10;
        const DOCS: u32 = 5;
        const KEYS: u32 = 4;

        let mut docs = vec![];

        for _ in 0..DOCS {
            docs.push(doc.fork().with_actor(rng.random()).unwrap());
        }

        for _ in 0..CYCLES {
            for d in &mut docs {
                for _ in 0..10 {
                    let k = rng.random::<u32>() % KEYS;
                    let val = rng.random::<u32>();
                    d.put(&ROOT, format!("key{}", k), format!("value{}", val))
                        .unwrap();
                }
                let k = rng.random::<u32>() % KEYS;
                let _ = d.delete(&ROOT, format!("key{}", k));
            }

            let changes: Vec<_> = docs
                .iter_mut()
                .map(|d| d.get_last_local_change().unwrap())
                .collect();

            doc.apply_changes(changes).unwrap();

            doc.validate_top_index();
        }
    }

    #[test]
    fn list_element_conflict() {
        let mut rng = make_rng();
        let mut doc = AutoCommit::new().with_actor(rng.random()).unwrap();

        let list = doc.put_object(&ROOT, "list", ObjType::List).unwrap();

        const CYCLES: u32 = 5;
        const DOCS: u32 = 6;
        const KEYS: u32 = 3;

        for i in 0..KEYS {
            doc.insert(&list, i as usize, "_").unwrap();
        }

        let mut docs = vec![];

        for _ in 0..DOCS {
            docs.push(doc.fork().with_actor(rng.random()).unwrap());
        }

        for _ in 0..CYCLES {
            for d in &mut docs {
                for _ in 0..3 {
                    let k = rng.random::<u32>() % KEYS;
                    let val = rng.random::<u32>();
                    d.put(&list, k as usize, format!("value{}", val)).unwrap();
                }
            }

            let changes: Vec<_> = docs
                .iter_mut()
                .map(|d| d.get_last_local_change().unwrap())
                .collect();

            doc.apply_changes(changes).unwrap();
            doc.validate_top_index();
        }
    }

    #[test]
    fn conflicts_with_isolate() {
        let mut rng = make_rng();
        let mut doc = AutoCommit::new().with_actor(rng.random()).unwrap();

        let list = doc.put_object(&ROOT, "list", ObjType::List).unwrap();
        let map = doc.put_object(&ROOT, "map", ObjType::Map).unwrap();
        doc.insert(&list, 0, "_").unwrap();
        doc.put(&map, "key", "_").unwrap();

        const CYCLES: u32 = 5;
        const DOCS: u32 = 6;

        let mut docs = vec![];
        let mut heads = vec![doc.get_heads()];

        for _ in 0..DOCS {
            docs.push(doc.fork().with_actor(rng.random()).unwrap());
        }

        for _ in 0..CYCLES {
            for d in &mut docs {
                let head = rng.random::<u32>() % (heads.len() as u32);
                d.isolate(&heads[head as usize]);
                for _ in 0..3 {
                    let del = rng.random::<u32>() % 5;
                    let val = rng.random::<u32>();
                    let len = d.length(&list);
                    let val = format!("value{}", val);
                    if del == 0 {
                        if len > 0 {
                            d.delete(&list, 0).unwrap();
                        }
                        d.delete(&map, "key").unwrap();
                    } else {
                        if len > 0 {
                            d.put(&list, 0, &val).unwrap();
                        } else {
                            d.insert(&list, 0, &val).unwrap();
                        }
                        d.put(&map, "key", &val).unwrap();
                    }
                }
                d.integrate();
                d.validate_top_index();
            }

            let changes: Vec<_> = docs
                .iter_mut()
                .map(|d| d.get_last_local_change().unwrap())
                .collect();

            doc.apply_changes(changes).unwrap();

            heads.push(doc.get_heads());

            doc.validate_top_index();
        }
    }

    #[test]
    fn batch_multiple_changes_same_author() {
        let author = crate::Author::try_from("aabbccdd").unwrap();
        let mut doc1 =
            AutoCommit::from_config(crate::Config::default().author(Some(author.clone())));
        doc1.put(&ROOT, "key1", "value1").unwrap();
        doc1.commit();
        doc1.put(&ROOT, "key2", "value2").unwrap();
        doc1.commit();

        let heads0 = [];
        let changes = doc1.get_changes(&heads0);
        assert_eq!(changes.len(), 2);

        let mut doc2 = AutoCommit::new();
        doc2.apply_changes_batch(changes).unwrap();
    }

    /// An edit to a list of counters, its index taken modulo the list's
    /// length (one more for an insert).
    #[derive(Clone, Debug)]
    enum ListEdit {
        Insert(usize),
        Delete(usize),
        Increment(usize),
        Put(usize),
    }

    fn list_edit() -> impl proptest::strategy::Strategy<Value = ListEdit> {
        use proptest::strategy::Strategy;
        proptest::prop_oneof![
            (0usize..4).prop_map(ListEdit::Insert),
            (0usize..4).prop_map(ListEdit::Delete),
            (0usize..4).prop_map(ListEdit::Increment),
            (0usize..4).prop_map(ListEdit::Put),
        ]
    }

    /// Make `edits` to `list` in `doc` and commit them, `next` numbering
    /// the counters inserted or put so that each is told apart.
    fn edit_list(doc: &mut AutoCommit, list: &crate::ObjId, edits: &[ListEdit], next: &mut i64) {
        for edit in edits {
            let len = doc.length(list);
            *next += 1;
            let counter = crate::ScalarValue::counter(*next);
            match *edit {
                ListEdit::Insert(i) => doc.insert(list, i % (len + 1), counter).unwrap(),
                ListEdit::Delete(i) if len > 0 => doc.delete(list, i % len).unwrap(),
                ListEdit::Increment(i) if len > 0 => doc.increment(list, i % len, 1).unwrap(),
                ListEdit::Put(i) if len > 0 => doc.put(list, i % len, counter).unwrap(),
                _ => {}
            }
        }
        doc.commit();
    }

    // Applying a batch, an update to a list's last element (an increment,
    // or one the write frontier hides) that left it visible lost the
    // element's width, so the patch of an insert after it in the same
    // batch had the element's index rather than the next.

    proptest::proptest! {
        /// Two peers, one whose author may be masked partway, edit a list
        /// of counters, and their changes reach the document in batches.
        /// Each batch's patches, replayed onto the list as it was, give the
        /// list as it now is.
        #[test]
        fn list_patches_replay_to_the_document(
            initial in 0usize..3,
            a_edits in proptest::collection::vec(list_edit(), 0..3),
            b_edits in proptest::collection::vec(list_edit(), 0..3),
            mask in proptest::prelude::any::<bool>(),
            b_sees_a in proptest::prelude::any::<bool>(),
            b_later in proptest::collection::vec(list_edit(), 0..3),
        ) {
            use crate::Author;
            let bob = Author::try_from("bbbb").unwrap();
            let mut main = AutoCommit::new()
                .with_actor(ActorId::from(vec![0x01]))
                .unwrap();
            let list = main.put_object(ROOT, "list", crate::ObjType::List).unwrap();
            for i in 0..initial {
                main.insert(&list, i, crate::ScalarValue::counter(0)).unwrap();
            }
            main.commit();
            let mut a = main.fork().with_actor(ActorId::from(vec![0xA0])).unwrap();
            let mut b = main
                .fork_with_author(Some(bob.clone()))
                .unwrap()
                .with_actor(ActorId::from(vec![0xB0]))
                .unwrap();

            let encoding = main.text_encoding();
            let mut model = main.hydrate(&ROOT, None).unwrap();
            main.update_diff_cursor();
            let mut check = |main: &mut AutoCommit| -> Result<(), proptest::test_runner::TestCaseError> {
                model.apply_patches(encoding, main.diff_incremental()).unwrap();
                proptest::prop_assert_eq!(&model, &main.hydrate(&ROOT, None).unwrap());
                Ok(())
            };

            let mut next = 0;
            edit_list(&mut a, &list, &a_edits, &mut next);
            edit_list(&mut b, &list, &b_edits, &mut next);
            if mask {
                // hide bob's later changes
                main.merge(&mut b).unwrap();
                check(&mut main)?;
                main.mask_author(bob, &b.get_heads());
                check(&mut main)?;
            }
            if b_sees_a {
                b.merge(&mut a).unwrap();
            }
            edit_list(&mut b, &list, &b_later, &mut next);
            // the rest in one batch
            b.merge(&mut a).unwrap();
            main.merge(&mut b).unwrap();
            check(&mut main)?;
        }
    }
}
