use std::ops::Range;

use crate::iter::{DiffIter, ListDiff, MapDiff, SpansDiff};
use crate::op_set2::types::Action;
use crate::patches::{Events, PatchLog};
use crate::types::{ObjId, ObjMeta, ObjType};
use crate::Patch;

use super::view::{ActorBoundClock, ClockRange, VisibleClock};
use super::Automerge;

#[derive(Debug, Clone)]
struct DirtyObject {
    obj: ObjId,
    typ: ObjType,
    range: Range<usize>,
}

impl Automerge {
    /// Patches from `before` to the current state. `before` must be the view
    /// the op set's dirty bits were last cleared at.
    pub(crate) fn dirty_diff_patches(&self, before: &ActorBoundClock) -> Vec<Patch> {
        let mut log = PatchLog::active();
        self.log_dirty_diff(before, &mut log.events());
        log.make_patches(self)
    }

    /// Patches from `before` to `after`, comparing the two clocks over the
    /// whole document.
    pub(crate) fn clock_diff_patches(
        &self,
        before: &ActorBoundClock,
        after: VisibleClock,
    ) -> Vec<Patch> {
        let clock = ClockRange::between(before.for_actors(self.actors()).0, after.clone());
        let mut log = PatchLog::active();
        log.record(
            self,
            |events| {
                DiffIter::log(self, ObjMeta::root(), clock, events, true);
            },
            |_| after,
        )
        .expect("a fresh patch log belongs to any document");
        log.make_patches(self)
    }

    /// Log the changes from `before` to the current state, walking only the
    /// registers that hold dirty rows. `before` must be the view the dirty
    /// bits were last cleared at.
    pub(crate) fn log_dirty_diff(&self, before: &ActorBoundClock, log: &mut Events<'_>) {
        let encoding = self.text_encoding();
        let ops = self.ops();
        let clock = ClockRange::since_dirty_cleared(before, self.read_current(), self.actors());
        for (object, range) in self.dirty_ranges_by_object() {
            let obj = object.obj;
            match object.typ {
                ObjType::Map | ObjType::Table => {
                    debug_assert!(
                        ops.map_range_is_on_key_boundaries(&range, object.range.clone()),
                        "dirty range {range:?} splits a key register",
                    );
                    for item in MapDiff::new(ops, range, clock.clone()) {
                        item.log(obj, log, encoding);
                    }
                }
                ObjType::List => {
                    debug_assert!(
                        ops.list_range_is_on_register_boundaries(&range, object.range.clone()),
                        "dirty range {range:?} splits a list register",
                    );
                    let index = ops.list_index_at(object.range.start, range.start);
                    for item in ListDiff::new(ops, range, clock.clone()).starting_at(index) {
                        item.log(obj, log, encoding);
                    }
                }
                ObjType::Text => {
                    let index = ops.text_index_at(object.range.start, range.start);
                    let spans =
                        SpansDiff::new(ops, range, clock.clone(), encoding).starting_at(index);
                    for item in spans {
                        item.log(obj, log);
                    }
                }
            }
        }
    }

    /// Clean registers between nearby ones are included.
    fn dirty_ranges_by_object(&self) -> Vec<(DirtyObject, Range<usize>)> {
        let mut object: Option<DirtyObject> = None;
        let mut ranges = Vec::new();
        for dirty in self.ops().dirty_runs() {
            let mut start = dirty.start;
            while start < dirty.end {
                let object = match &object {
                    Some(o) if o.range.contains(&start) => o.clone(),
                    _ => object.insert(self.dirty_object_at(start)).clone(),
                };
                let end = dirty.end.min(object.range.end);
                let range = self.widen_to_registers(&object, start..end);
                ranges.push((object, range));
                start = end;
            }
        }
        self.widen_to_mark_extents(&mut ranges);
        normalize(ranges)
    }

    fn dirty_object_at(&self, pos: usize) -> DirtyObject {
        let (obj, range) = self
            .ops()
            .obj_range_containing(pos)
            .expect("a dirty row lies inside an object");
        let typ = self
            .ops()
            .object_type(&obj)
            .expect("an object in the op set has a type");
        DirtyObject { obj, typ, range }
    }

    fn widen_to_registers(&self, object: &DirtyObject, range: Range<usize>) -> Range<usize> {
        match object.typ {
            ObjType::Map | ObjType::Table => {
                let start = self
                    .ops()
                    .map_key_register_at_pos(range.start, object.range.clone())
                    .start;
                let end = self
                    .ops()
                    .map_key_register_at_pos(range.end - 1, object.range.clone())
                    .end
                    .max(range.end);
                start..end
            }
            ObjType::List | ObjType::Text => self
                .ops()
                .expand_to_seq_register_boundaries(range, object.range.clone()),
        }
    }

    /// A dirty mark changes the formatting of its whole span, so the span
    /// must be diffed too. A mark's begin and end change together, so each
    /// text object's span from its first dirty mark row to its last covers
    /// every changed mark. The rows are found by action rather than in the
    /// mark index, which leaves out marks the write-frontier hides.
    fn widen_to_mark_extents(&self, ranges: &mut Vec<(DirtyObject, Range<usize>)>) {
        let mut extents: Vec<(DirtyObject, Range<usize>)> = Vec::new();
        for dirty in self.ops().dirty_runs() {
            let actions = self.ops().action_iter_range(&dirty);
            for (pos, action) in dirty.clone().zip(actions) {
                if action != Action::Mark {
                    continue;
                }
                match extents.last_mut() {
                    Some((object, extent)) if object.range.contains(&pos) => extent.end = pos + 1,
                    _ => {
                        let object = self.dirty_object_at(pos);
                        if object.typ == ObjType::Text {
                            extents.push((object, pos..pos + 1));
                        }
                    }
                }
            }
        }
        for (object, extent) in extents {
            let extent = self
                .ops()
                .expand_to_seq_register_boundaries(extent, object.range.clone());
            ranges.push((object, extent));
        }
    }
}

/// Walking this many clean rows costs about as much as starting afresh after
/// them.
const MAX_GAP: usize = 32;

fn normalize(mut ranges: Vec<(DirtyObject, Range<usize>)>) -> Vec<(DirtyObject, Range<usize>)> {
    ranges.retain(|(_, range)| range.start < range.end);
    ranges.sort_unstable_by(|(left_obj, left), (right_obj, right)| {
        left_obj
            .range
            .start
            .cmp(&right_obj.range.start)
            .then_with(|| left.start.cmp(&right.start))
            .then_with(|| left.end.cmp(&right.end))
    });
    let mut normalized: Vec<(DirtyObject, Range<usize>)> = Vec::with_capacity(ranges.len());
    for (object, range) in ranges {
        if let Some((last_object, last_range)) = normalized.last_mut() {
            if last_object.obj == object.obj && range.start <= last_range.end + MAX_GAP {
                last_range.end = last_range.end.max(range.end);
                continue;
            }
        }
        normalized.push((object, range));
    }
    normalized
}
