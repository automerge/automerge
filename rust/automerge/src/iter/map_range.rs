use super::tools::{Diff, DiffIter, ExIdPromise, Shiftable, Unshift, WinnerReader};
use crate::automerge::view::{ClockRange, ReadAt};
use crate::exid::ExId;
use crate::op_set2::op_set::{ActionIter, OpSet};
use crate::op_set2::types::{Action, ValueRef};
use crate::patches::{winner_unchanged, PatchAccumulator};
use crate::types::{ObjId, OpId, TextEncoding};

use std::borrow::Cow;
use std::fmt::Debug;
use std::ops::Range;

#[derive(Debug, Clone, PartialEq)]
pub struct MapRangeItem<'a> {
    pub key: Cow<'a, str>,
    pub value: ValueRef<'a>,
    pub conflict: bool,
    pub(crate) maybe_exid: ExIdPromise<'a>,
    pos: usize,
}

impl MapRangeItem<'_> {
    pub(crate) fn op_id(&self) -> OpId {
        self.maybe_exid.id
    }

    pub fn id(&self) -> ExId {
        self.maybe_exid.exid()
    }

    pub fn into_owned(self) -> MapRangeItem<'static> {
        MapRangeItem {
            key: Cow::Owned(self.key.into_owned()),
            value: self.value.into_owned(),
            conflict: self.conflict,
            pos: self.pos,
            maybe_exid: self.maybe_exid.into_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MapDiffItem<'a> {
    pub(crate) diff: Diff,
    pub(crate) key: &'a str,
    pub(crate) id: OpId,
    pub(crate) value: ValueRef<'a>,
    inc: i64,
    conflict: winner_unchanged::Conflict,
    expose: bool,
    pos: usize,
}

impl<'a> MapDiffItem<'a> {
    pub(crate) fn export(self, op_set: &'a OpSet) -> MapRangeItem<'a> {
        let maybe_exid = ExIdPromise::new(op_set, self.id);
        MapRangeItem {
            key: Cow::Borrowed(self.key),
            value: self.value,
            conflict: self.conflict.after_conflicted(),
            pos: self.pos,
            maybe_exid,
        }
    }
    pub(crate) fn log(self, obj: ObjId, log: &mut PatchAccumulator, encoding: TextEncoding) {
        match self.diff {
            Diff::Add => log.put_map(
                obj,
                self.key,
                self.value.hydrate(encoding),
                self.id,
                self.conflict.after_conflicted(),
                self.expose,
            ),
            Diff::Same => winner_unchanged::Facts {
                conflict: self.conflict,
                counter_delta: winner_unchanged::CounterDelta::new(self.inc),
            }
            .emit_map(obj, self.key, self.id, || self.value.hydrate(encoding), log),
            Diff::Del => log.delete_map(obj, self.key),
        }
    }
}

#[derive(Debug, Clone)]
pub struct MapRange<'a> {
    iter: MapDiff<'a>,
}

impl<'a> MapRange<'a> {
    #[inline]
    pub(crate) const fn empty() -> Self {
        Self {
            iter: MapDiff::empty(),
        }
    }
}

impl<'a> Iterator for MapRange<'a> {
    type Item = MapRangeItem<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(self.iter.next()?.export(self.iter.op_set()?))
    }
}

#[derive(Clone, Default, Debug)]
struct MapIter<'a> {
    key_str: hexane::Iter<'a, Option<String>>,
    action: ActionIter<'a>,
}

impl Shiftable for MapIter<'_> {
    fn shift_next(&mut self, range: Range<usize>) -> Option<<Self as Iterator>::Item> {
        let key = self.key_str.shift_next(range.clone());
        let action = self.action.shift_next(range);
        let pos = self.key_str.pos() - 1;
        Some(MapEntry {
            pos,
            key: key??,
            action: action?,
        })
    }
}

#[derive(Clone, Debug)]
struct MapEntry<'a> {
    pos: usize,
    key: &'a str,
    action: Action,
}

impl<'a> Iterator for MapIter<'a> {
    type Item = MapEntry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let key = self.key_str.next()??;
        let action = self.action.next()?;
        let pos = self.key_str.pos() - 1;
        Some(MapEntry { pos, key, action })
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        let key = self.key_str.nth(n)??;
        let action = self.action.nth(n)?;
        let pos = self.key_str.pos() - 1;
        Some(MapEntry { pos, key, action })
    }
}

/// A register's winner whose id and value are yet to be read.
#[derive(Clone, Debug)]
struct Winner<'a> {
    diff: Diff,
    map: MapEntry<'a>,
    conflict: winner_unchanged::Conflict,
    expose: bool,
}

impl<'a> Winner<'a> {
    fn read(
        self,
        reader: &mut WinnerReader<'a>,
        clock: &ClockRange<'_>,
    ) -> Option<MapDiffItem<'a>> {
        let MapEntry { pos, key, action } = self.map;
        let (id, value, inc) = reader.read(pos, action, clock)?;
        let diff = match self.diff {
            Diff::Same if self.expose => Diff::Add,
            diff => diff,
        };
        Some(MapDiffItem {
            diff,
            key,
            id,
            value,
            inc,
            conflict: self.conflict,
            expose: self.expose || (diff == Diff::Add && clock.predates(&id)),
            pos,
        })
    }
}

impl<'a> MapRange<'a> {
    pub(crate) fn new(op_set: &'a OpSet, range: Range<usize>, read: ReadAt<'a>) -> Self {
        let iter = MapDiff::new(op_set, range, read.into_range());
        Self { iter }
    }

    pub(crate) fn shift_next(&mut self, range: Range<usize>) -> Option<<Self as Iterator>::Item> {
        self.iter.shift(range);
        self.next()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct MapDiff<'a>(MapDiffInner<'a>);

#[derive(Debug, Clone)]
enum MapDiffInner<'a> {
    Empty,
    Reading {
        reader: Box<WinnerReader<'a>>,
        iter: Box<Unshift<DiffIter<'a, MapIter<'a>>>>,
        clock: ClockRange<'a>,
    },
}

impl<'a> Iterator for MapDiff<'a> {
    type Item = MapDiffItem<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let Self(MapDiffInner::Reading {
            reader,
            iter,
            clock,
        }) = self
        else {
            return None;
        };
        let mut last_is_same = false;
        let mut num_new = 0;
        let mut num_old = 0;
        let mut last_visible: Option<Winner<'a>> = None;

        while let Some((diff, map)) = iter.next() {
            match diff {
                Diff::Del => num_old += 1,
                Diff::Same => {
                    last_is_same = true;
                    num_new += 1;
                    num_old += 1;
                }
                Diff::Add => {
                    last_is_same = false;
                    num_new += 1;
                }
            }
            let expose = diff.is_del() && last_is_same;
            let conflict = winner_unchanged::Conflict::new(num_old > 1, num_new > 1);

            if let Some((next_diff, next_map)) = iter.peek() {
                if next_map.key == map.key {
                    if diff.is_visible() && next_diff.is_del() {
                        last_visible = Some(Winner {
                            diff,
                            map,
                            conflict,
                            expose,
                        });
                    }
                    continue;
                }
            }

            if diff.is_del() {
                if let Some(mut last) = last_visible.take() {
                    let newly_visible = last.diff == Diff::Same;
                    last.expose |= expose || newly_visible;
                    // Deleting the winning value exposes `last`, so its put
                    // patch must describe the conflict state after deletion,
                    // not merely whether the conflict is newly created.
                    last.conflict = last.conflict.with_after(num_new > 1);
                    return last.read(reader, clock);
                }
            }
            let winner = Winner {
                diff,
                map,
                conflict,
                expose,
            };
            return winner.read(reader, clock);
        }
        None
    }
}

impl<'a> MapDiff<'a> {
    pub(crate) fn new(op_set: &'a OpSet, range: Range<usize>, clock: ClockRange<'a>) -> Self {
        let key_str = op_set.key_str_iter_range(&range);
        let action = op_set.action_iter_range(&range);
        let reader = Box::new(WinnerReader::new(op_set, range.start));

        let map_iter = MapIter { key_str, action };

        let skip = DiffIter::new(op_set, map_iter, clock.clone(), range);
        let iter = Box::new(Unshift::new(skip));

        Self(MapDiffInner::Reading {
            reader,
            iter,
            clock,
        })
    }

    #[inline]
    const fn empty() -> Self {
        Self(MapDiffInner::Empty)
    }

    pub(crate) fn shift_next(&mut self, range: Range<usize>) -> Option<<Self as Iterator>::Item> {
        self.shift(range);
        self.next()
    }

    pub(crate) fn shift(&mut self, range: Range<usize>) {
        if let MapDiffInner::Reading { ref mut iter, .. } = self.0 {
            iter.shift(range);
        }
    }

    fn op_set(&self) -> Option<&'a OpSet> {
        match &self.0 {
            MapDiffInner::Empty => None,
            MapDiffInner::Reading { reader, .. } => Some(reader.op_set()),
        }
    }
}
