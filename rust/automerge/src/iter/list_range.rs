use crate::automerge::view::{ClockRange, ReadAt};
use crate::exid::ExId;
use crate::iter::tools::{DiffIter, ExIdPromise, Shiftable, Unshift, WinnerReader};
use crate::iter::Diff;
use crate::op_set2::op_set::{ActionIter, InsertAcc};
use crate::op_set2::types::{Action, ValueRef};
use crate::op_set2::OpSet;
use crate::patches::{winner_unchanged, PatchAccumulator};
use crate::types::{ObjId, OpId, TextEncoding};

use std::fmt::Debug;
use std::ops::{Bound, Range, RangeBounds};

#[derive(PartialEq, Clone, Debug)]
pub struct ListRangeItem<'a> {
    pub index: usize,
    pub value: ValueRef<'a>,
    pub conflict: bool,
    pub(crate) maybe_exid: ExIdPromise<'a>,
}

impl ListRangeItem<'_> {
    pub(crate) fn op_id(&self) -> OpId {
        self.maybe_exid.id
    }

    pub fn id(&self) -> ExId {
        self.maybe_exid.exid()
    }

    pub fn into_owned(self) -> ListRangeItem<'static> {
        ListRangeItem {
            index: self.index,
            value: self.value.into_owned(),
            conflict: self.conflict,
            maybe_exid: self.maybe_exid.into_owned(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ListDiff<'a>(ListDiffInner<'a>);

#[derive(Clone, Debug)]
enum ListDiffInner<'a> {
    Empty,
    Reading {
        reader: Box<WinnerReader<'a>>,
        iter: Box<Unshift<DiffIter<'a, ListIter<'a>>>>,
        index: usize,
        clock: ClockRange<'a>,
    },
}

impl<'a> ListDiff<'a> {
    pub(crate) fn new(op_set: &'a OpSet, range: Range<usize>, clock: ClockRange<'a>) -> Self {
        let inserts = op_set.insert_acc_range(&range);
        let action = op_set.action_iter_range(&range);
        let reader = Box::new(WinnerReader::new(op_set, range.start));

        let list_iter = ListIter { action, inserts };

        let skip = DiffIter::new(op_set, list_iter, clock.clone(), range);
        let iter = Box::new(Unshift::new(skip));

        Self(ListDiffInner::Reading {
            reader,
            iter,
            clock,
            index: 0,
        })
    }

    #[inline]
    const fn empty() -> Self {
        Self(ListDiffInner::Empty)
    }

    pub(crate) fn shift_next(&mut self, range: Range<usize>) -> Option<<Self as Iterator>::Item> {
        self.shift(range, 0);
        self.next()
    }

    /// Only moves forward. `start` is the list index at `range`.
    pub(crate) fn shift(&mut self, range: Range<usize>, start: usize) {
        if let ListDiffInner::Reading { iter, index, .. } = &mut self.0 {
            iter.shift(range);
            *index = start;
        }
    }

    fn op_set(&self) -> Option<&'a OpSet> {
        match &self.0 {
            ListDiffInner::Empty => None,
            ListDiffInner::Reading { reader, .. } => Some(reader.op_set()),
        }
    }
}

/// An element's winner whose id and value are yet to be read.
#[derive(Debug, Clone)]
struct Winner {
    diff: Diff,
    list: List,
    conflict: winner_unchanged::Conflict,
    expose: bool,
    existed: bool,
}

impl Winner {
    fn read<'a>(
        self,
        reader: &mut WinnerReader<'a>,
        index: usize,
        clock: &ClockRange<'_>,
    ) -> Option<ListDiffItem<'a>> {
        let List { action, pos, .. } = self.list;
        let (id, value, inc) = reader.read(pos, action, clock)?;
        let diff = match self.diff {
            Diff::Same if self.expose => Diff::Add,
            diff => diff,
        };
        let added = diff == Diff::Add;
        Some(ListDiffItem {
            diff,
            index,
            id,
            value,
            inc,
            conflict: self.conflict,
            update: added && self.existed,
            expose: self.expose || (added && clock.predates(&id)),
        })
    }
}

impl<'a> Iterator for ListDiff<'a> {
    type Item = ListDiffItem<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let Self(ListDiffInner::Reading {
            reader,
            iter,
            index,
            clock,
        }) = self
        else {
            return None;
        };
        let mut last_is_same = false;
        let mut num_old = 0;
        let mut num_new = 0;
        let mut last_visible: Option<Winner> = None;

        while let Some((diff, list)) = iter.next() {
            if list.action == Action::Mark {
                continue;
            }
            match diff {
                Diff::Del => num_old += 1,
                Diff::Same => {
                    last_is_same = true;
                    num_old += 1;
                    num_new += 1;
                }
                Diff::Add => {
                    last_is_same = false;
                    num_new += 1;
                }
            }
            let expose = diff.is_del() && last_is_same;
            let inserts = list.inserts;
            let winner = Winner {
                diff,
                list,
                conflict: winner_unchanged::Conflict::new(num_old > 1, num_new > 1),
                expose,
                existed: num_old > 0,
            };

            if let Some((next_diff, next_list)) = iter.peek() {
                if next_list.inserts == inserts {
                    if diff.is_visible() && next_diff.is_del() {
                        last_visible = Some(winner);
                    }
                    continue;
                }
            }

            let winner = match last_visible {
                Some(mut last) if diff.is_del() => {
                    let newly_visible = last.diff == Diff::Same;
                    last.expose |= expose || newly_visible;
                    last.existed = true;
                    // Deleting the winning value exposes `last`, so its put
                    // patch must carry the remaining register's conflict state.
                    last.conflict = last.conflict.with_after(num_new > 1);
                    last
                }
                _ => winner,
            };
            let item = winner.read(reader, *index, clock)?;
            if item.diff.is_visible() {
                *index += 1;
            }
            return Some(item);
        }
        None
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ListDiffItem<'a> {
    pub(crate) diff: Diff,
    pub(crate) index: usize,
    pub(crate) id: OpId,
    pub(crate) value: ValueRef<'a>,
    inc: i64,
    conflict: winner_unchanged::Conflict,
    update: bool,
    expose: bool,
}

impl<'a> ListDiffItem<'a> {
    pub(crate) fn export(self, op_set: &'a OpSet) -> ListRangeItem<'a> {
        let maybe_exid = ExIdPromise::new(op_set, self.id);
        ListRangeItem {
            index: self.index,
            value: self.value,
            conflict: self.conflict.after_conflicted(),
            maybe_exid,
        }
    }

    pub(crate) fn log(self, obj: ObjId, log: &mut PatchAccumulator, encoding: TextEncoding) {
        let Self {
            diff,
            update,
            index,
            value,
            inc,
            id,
            conflict,
            expose,
        } = self;
        match diff {
            Diff::Add => {
                let value = value.hydrate(encoding);
                let conflict = conflict.after_conflicted();
                if update {
                    log.put_seq(obj, index, value, id, conflict, expose);
                } else {
                    log.insert_and_maybe_expose(obj, index, value, id, conflict, expose);
                }
            }
            Diff::Same => {
                winner_unchanged::Facts {
                    conflict,
                    counter_delta: winner_unchanged::CounterDelta::new(inc),
                }
                .emit_list(obj, index, id, || value.hydrate(encoding), log);
            }
            Diff::Del => log.delete_seq(obj, index, 1),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ListRange<'a> {
    iter: ListDiff<'a>,
    range: Range<usize>,
}

impl<'a> ListRange<'a> {
    /// A range over no document; yields nothing.
    #[inline]
    pub(crate) const fn empty() -> Self {
        Self {
            iter: ListDiff::empty(),
            range: 0..0,
        }
    }
}

#[derive(Clone, Default, Debug)]
struct ListIter<'a> {
    inserts: InsertAcc<'a>,
    action: ActionIter<'a>,
}

impl Shiftable for ListIter<'_> {
    fn shift_next(&mut self, range: Range<usize>) -> Option<<Self as Iterator>::Item> {
        let action = self.action.shift_next(range.clone());
        let inserts = self.inserts.shift_next(range)?.total();
        let pos = self.inserts.pos() - 1;
        Some(List {
            inserts,
            action: action?,
            pos,
        })
    }
}

#[derive(Clone, Debug)]
struct List {
    inserts: usize,
    action: Action,
    pos: usize,
}

impl Iterator for ListIter<'_> {
    type Item = List;

    fn next(&mut self) -> Option<Self::Item> {
        let inserts = self.inserts.next()?.total();
        let action = self.action.next()?;
        let pos = self.inserts.pos() - 1;
        Some(List {
            inserts,
            action,
            pos,
        })
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        let inserts = self.inserts.nth(n)?.total();
        let action = self.action.nth(n)?;
        let pos = self.inserts.pos() - 1;
        Some(List {
            inserts,
            action,
            pos,
        })
    }
}

impl<'a> ListRange<'a> {
    pub(crate) fn new<R: RangeBounds<usize>>(
        op_set: &'a OpSet,
        obj_range: Range<usize>,
        read: ReadAt<'a>,
        range: R,
    ) -> Self {
        let (start, end) = normalize_range(range);
        let range = start..end;

        let clock = read.into_range();
        let iter = ListDiff::new(op_set, obj_range, clock);
        Self { range, iter }
    }

    pub(crate) fn shift_next(&mut self, range: Range<usize>) -> Option<<Self as Iterator>::Item> {
        self.iter.shift(range, 0);
        self.next()
    }
}

impl<'a> Iterator for ListRange<'a> {
    type Item = ListRangeItem<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let item = self.iter.next()?;
            if !self.range.contains(&item.index) {
                continue;
            }
            return Some(item.export(self.iter.op_set()?));
        }
    }
}

fn normalize_range<R: RangeBounds<usize>>(range: R) -> (usize, usize) {
    let start = match range.start_bound() {
        Bound::Unbounded => usize::MIN,
        Bound::Included(n) => *n,
        Bound::Excluded(n) => *n - 1,
    };

    let end = match range.end_bound() {
        Bound::Unbounded => usize::MAX,
        Bound::Included(n) => *n + 1,
        Bound::Excluded(n) => *n,
    };
    (start, end)
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;
    use crate::marks::{ExpandMark, Mark};
    use crate::transaction::Transactable;
    use crate::types;
    use crate::{Automerge, ObjType, ReadDoc, ROOT};

    #[test]
    fn list_range_bounds() {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        let list = tx.put_object(&ROOT, "list", ObjType::List).unwrap();
        let values = [1, 2, 3, 4, 5]
            .into_iter()
            .map(types::ScalarValue::Int)
            .collect::<Vec<_>>();
        tx.splice(&list, 0, 0, values.clone()).unwrap();
        tx.commit();
        let values = values.into_iter().map(ValueRef::from).collect::<Vec<_>>();
        let v: Vec<_> = doc.list_range(&list, ..).map(|v| v.value).collect();
        assert_eq!(&v, &values[..]);
        let v: Vec<_> = doc.list_range(&list, 2..).map(|v| v.value).collect();
        assert_eq!(&v, &values[2..]);
        let v: Vec<_> = doc.list_range(&list, 1..4).map(|v| v.value).collect();
        assert_eq!(&v, &values[1..4]);
        let v: Vec<_> = doc.list_range(&list, ..3).map(|v| v.value).collect();
        assert_eq!(&v, &values[..3]);
        let v: Vec<_> = doc.list_range(&list, ..=3).map(|v| v.value).collect();
        assert_eq!(&v, &values[..=3]);
        let v: Vec<_> = doc.list_range(&list, 1..=3).map(|v| v.value).collect();
        assert_eq!(&v, &values[1..=3]);
    }

    #[test]
    fn list_range_conflict() {
        let actor1 = "aaaaaaaa".try_into().unwrap();
        let actor2 = "bbbbbbbb".try_into().unwrap();
        let mut doc1 = Automerge::new().with_actor(actor1).unwrap();
        let mut tx1 = doc1.transaction();
        let list = tx1.put_object(&ROOT, "list", ObjType::List).unwrap();
        let values = [1, 2, 3, 4, 5]
            .into_iter()
            .map(types::ScalarValue::Int)
            .collect::<Vec<_>>();
        tx1.splice(&list, 0, 0, values.clone()).unwrap();
        tx1.commit();

        let mut doc2 = doc1.fork().with_actor(actor2).unwrap();

        let mut tx2 = doc2.transaction();
        tx2.put(&list, 3, 11).unwrap();
        tx2.commit();

        let mut tx1 = doc1.transaction();
        tx1.put(&list, 3, 10).unwrap();
        tx1.commit();

        doc2.merge(&mut doc1).unwrap();

        let list_vals: Vec<_> = doc2.list_range(&list, ..).collect();
        let conflict: Vec<_> = list_vals.iter().map(|v| v.conflict).collect();
        let vals: Vec<_> = list_vals.into_iter().map(|v| v.value).collect();

        assert_eq!(vals.len(), values.len());
        assert_eq!(vals[3], 11.into());
        assert_eq!(conflict, vec![false, false, false, true, false]);
    }

    #[test]
    fn list_range_skips_marks() {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        let text = tx.put_object(&ROOT, "text", ObjType::Text).unwrap();
        tx.splice_text(&text, 0, 0, "hello world").unwrap();
        let mark = Mark::new("highlight".into(), "pink", 2, 7);
        tx.mark(&text, mark, ExpandMark::None).unwrap();
        tx.commit();

        let chars = |s: &str| {
            s.chars()
                .map(|c| crate::Value::str(&c.to_string()))
                .collect::<Vec<_>>()
        };
        let values = |r: std::ops::RangeFrom<usize>| {
            doc.list_range(&text, r)
                .map(|i| (i.index, i.value.to_value()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            values(0..),
            chars("hello world")
                .into_iter()
                .enumerate()
                .collect::<Vec<_>>()
        );
        assert_eq!(
            values(6..),
            chars("world")
                .into_iter()
                .zip(6..)
                .map(|(v, i)| (i, v))
                .collect::<Vec<_>>()
        );
    }
}
