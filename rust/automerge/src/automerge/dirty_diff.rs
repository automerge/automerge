use crate::hash_retention::HashRetention;
use rustc_hash::FxHashMap;
use std::ops::Range;

use crate::iter::{ListDiff, MapDiff, SpansDiff};
use crate::patches::PatchAccumulator;
use crate::types::{ObjId, ObjType, OpId};
use crate::Patch;

use super::view::{ActorBoundClock, ClockRange};
use super::Automerge;

#[derive(Debug, Clone)]
struct DirtyObject {
    obj: ObjId,
    typ: ObjType,
    range: Range<usize>,
}

impl<H: HashRetention> Automerge<H> {
    /// Patches from `before` to the current state. `before` must be the view
    /// the op set's dirty bits were last cleared at.
    pub(crate) fn dirty_diff_patches(&self, before: &ActorBoundClock) -> Vec<Patch> {
        let mut patches = PatchAccumulator::new(None);
        let log = &mut patches;
        let encoding = self.text_encoding();
        let ops = self.ops();
        let clock = ClockRange::since_dirty_cleared(before, self.read_current(), self.actors());
        let mut maps = None;
        let mut lists = None;
        let mut texts = None;
        for (object, range) in self.dirty_ranges_by_object() {
            let obj = object.obj;
            match object.typ {
                ObjType::Map | ObjType::Table => {
                    debug_assert!(
                        ops.map_range_is_on_key_boundaries(&range, object.range.clone()),
                        "dirty range {range:?} splits a key register",
                    );
                    let maps = maps.get_or_insert_with(|| MapDiff::new(ops, 0..0, clock.clone()));
                    maps.shift(range);
                    for item in maps {
                        item.log(obj, log, encoding);
                    }
                }
                ObjType::List => {
                    debug_assert!(
                        ops.list_range_is_on_register_boundaries(&range, object.range.clone()),
                        "dirty range {range:?} splits a list register",
                    );
                    let index = ops.list_index_at(object.range.start, range.start);
                    let lists =
                        lists.get_or_insert_with(|| ListDiff::new(ops, 0..0, clock.clone()));
                    lists.shift(range, index);
                    for item in lists {
                        item.log(obj, log, encoding);
                    }
                }
                ObjType::Text => {
                    let index = ops.text_index_at(object.range.start, range.start);
                    let texts = texts
                        .get_or_insert_with(|| SpansDiff::new(ops, 0..0, clock.clone(), encoding));
                    texts.shift(range, index);
                    for item in texts {
                        item.log(obj, log);
                    }
                }
            }
        }
        patches.make_patches(self)
    }

    /// Clean registers between nearby ones are included.
    fn dirty_ranges_by_object(&self) -> Vec<(DirtyObject, Range<usize>)> {
        let mut object: Option<DirtyObject> = None;
        let mut ranges = Vec::new();
        let dirty: Vec<_> = self.ops().dirty_runs().collect();
        for dirty in &dirty {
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
        self.widen_to_mark_extents(&dirty, &mut ranges);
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
    /// must be diffed too. A mark's begin and end change together, so both
    /// are among the `dirty` rows.
    fn widen_to_mark_extents(
        &self,
        dirty: &[Range<usize>],
        ranges: &mut Vec<(DirtyObject, Range<usize>)>,
    ) {
        let mut half_seen: FxHashMap<OpId, usize> = FxHashMap::default();
        let mut object: Option<DirtyObject> = None;
        for (pos, id) in self.ops().mark_rows(dirty) {
            let Some(other) = half_seen.remove(&id) else {
                half_seen.insert(id, pos);
                continue;
            };
            let object = match &object {
                Some(o) if o.range.contains(&pos) => o.clone(),
                _ => object.insert(self.dirty_object_at(pos)).clone(),
            };
            if object.typ == ObjType::Text {
                let extent = self
                    .ops()
                    .expand_to_seq_register_boundaries(other..pos + 1, object.range.clone());
                ranges.push((object, extent));
            }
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
