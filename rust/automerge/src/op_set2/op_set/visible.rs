use crate::{marks::MarkSet, types::Clock};

use super::{ActionIter, Op, OpId, OpIdIter, OpQueryTerm, SuccIterIter};
use crate::op_set2::types::{Action, ScalarValue};
use crate::op_set2::OpSet;

use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

use crate::iter::tools::{BoolColumnSkipper, Shiftable, Skipper};

impl Shiftable for VisIter<'_> {
    fn shift_next(&mut self, range: Range<usize>) -> Option<usize> {
        match self {
            Self::Indexed(index) => index.shift_next(range),
            Self::Scan(scan) => scan.shift_next(range),
            Self::Dirty(dirty) => dirty.shift_next(range),
        }
    }
}

impl Shiftable for ScanVisIter<'_> {
    fn shift_next(&mut self, range: Range<usize>) -> Option<usize> {
        let vis = self.shift_visible(range)?;
        if vis {
            Some(0)
        } else {
            let skip = self.next().unwrap_or(0);
            Some(skip + 1)
        }
    }
}

impl Shiftable for IndexedVisIter<'_> {
    fn shift_next(&mut self, range: Range<usize>) -> Option<usize> {
        self.iter.shift_next(range)
    }
}

#[derive(Clone, Debug)]
pub(crate) enum VisIter<'a> {
    Indexed(IndexedVisIter<'a>),
    Scan(Box<ScanVisIter<'a>>),
    Dirty(Box<DirtyVisIter<'a>>),
}

impl Default for VisIter<'_> {
    fn default() -> Self {
        Self::Indexed(IndexedVisIter::default())
    }
}

impl Skipper for VisIter<'_> {}

impl<'a> VisIter<'a> {
    pub(crate) fn new(op_set: &'a OpSet, clock: Option<&Clock>, range: Range<usize>) -> Self {
        if let Some(clock) = clock {
            let scan = ScanVisIter::new(op_set, range, clock.clone());
            Self::Scan(Box::new(scan))
        } else {
            let indexed = IndexedVisIter::new(op_set, range);
            Self::Indexed(indexed)
        }
    }

    /// Visibility under `clock`, which must be the view the op set's dirty
    /// bits were last cleared at. Costs time in the number of index runs and
    /// dirty rows in `range`, not its length.
    pub(crate) fn since_dirty(op_set: &'a OpSet, clock: &Clock, range: Range<usize>) -> Self {
        Self::Dirty(Box::new(DirtyVisIter::new(op_set, range, clock.clone())))
    }
}

impl Iterator for VisIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Scan(s) => s.next(),
            Self::Indexed(i) => i.next(),
            Self::Dirty(d) => d.next(),
        }
    }
}

#[derive(Clone, Default, Debug)]
pub(crate) struct IndexedVisIter<'a> {
    iter: BoolColumnSkipper<'a>,
}

impl<'a> IndexedVisIter<'a> {
    fn new(op_set: &'a OpSet, range: Range<usize>) -> Self {
        let iter = op_set.cols.index.visible.iter_range(range.clone());
        Self {
            iter: BoolColumnSkipper::new(iter, range),
        }
    }
}

impl Iterator for IndexedVisIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        self.iter.next()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ScanVisIter<'a> {
    id: OpIdIter<'a>,
    action: ActionIter<'a>,
    succ: SuccIterIter<'a>,
    clock: Clock,
}

impl<'a> ScanVisIter<'a> {
    pub(super) fn new(op_set: &'a OpSet, range: Range<usize>, clock: Clock) -> Self {
        let id = op_set.id_iter_range(&range);
        let action = op_set.action_iter_range(&range);
        let succ = op_set.succ_iter_range(&range);
        Self {
            id,
            succ,
            action,
            clock,
        }
    }

    pub(super) fn shift_visible(&mut self, range: Range<usize>) -> Option<bool> {
        let id = self.id.shift_next(range.clone())?;
        let action = self.action.shift_next(range.clone())?;
        hexane::Shiftable::shift(&mut self.succ, range);
        self.is_visible(id, action)
    }

    pub(super) fn next_visible(&mut self) -> Option<bool> {
        let id = self.id.next()?;
        let action = self.action.next()?;
        self.is_visible(id, action)
    }

    /// Leaves `succ` past the op.
    #[inline]
    fn is_visible(&mut self, id: OpId, action: Action) -> Option<bool> {
        if action == Action::Increment || !self.clock.covers(&id) {
            self.succ.skip_next()?;
            return Some(false);
        }
        Some(!self.succ.next_deleted_in(&self.clock)?)
    }
}

impl Iterator for ScanVisIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        let mut skip = 0;
        while let Some(vis) = self.next_visible() {
            if vis {
                break;
            } else {
                skip += 1;
            }
        }
        Some(skip)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DirtyVisIter<'a> {
    op_set: &'a OpSet,
    dirty: hexane::Iter<'a, bool>,
    visible: hexane::Iter<'a, bool>,
    // the column iterators hand out whole runs; these are the unconsumed
    // tails, as (value, count)
    dirty_run: Option<(bool, usize)>,
    visible_run: Option<(bool, usize)>,
    scan: ScanVisIter<'a>,
    /// The row `scan` reads next, once its window ends at `end`.
    scan_pos: Option<usize>,
    pending_visible: usize,
    pos: usize,
    end: usize,
    exhausted: bool,
}

impl<'a> DirtyVisIter<'a> {
    fn new(op_set: &'a OpSet, range: Range<usize>, clock: Clock) -> Self {
        let index = &op_set.cols.index;
        Self {
            op_set,
            dirty: index.dirty.iter_range(range.clone()),
            visible: index.visible.iter_range(range.clone()),
            dirty_run: None,
            visible_run: None,
            scan: ScanVisIter::new(op_set, range.clone(), clock),
            scan_pos: Some(range.start),
            pending_visible: 0,
            pos: range.start,
            end: range.end,
            exhausted: false,
        }
    }

    fn fill(
        run: &mut Option<(bool, usize)>,
        iter: &mut hexane::Iter<'a, bool>,
    ) -> Option<(bool, usize)> {
        while run.is_none_or(|(_, count)| count == 0) {
            let next = iter.next_run()?;
            *run = Some((next.value, next.count));
        }
        *run
    }

    fn consume(&mut self, n: usize) {
        for (_, count) in [&mut self.dirty_run, &mut self.visible_run]
            .into_iter()
            .flatten()
        {
            *count -= n;
        }
        self.pos += n;
    }

    fn dirty_row_visible(&mut self) -> Option<bool> {
        let visible = if self.scan_pos == Some(self.pos) {
            self.scan.next_visible()
        } else {
            self.scan.shift_visible(self.pos..self.end)
        };
        self.scan_pos = Some(self.pos + 1);
        visible
    }
}

impl Shiftable for DirtyVisIter<'_> {
    fn shift_next(&mut self, range: Range<usize>) -> Option<usize> {
        let index = &self.op_set.cols.index;
        self.dirty = index.dirty.iter_range(range.clone());
        self.visible = index.visible.iter_range(range.clone());
        self.dirty_run = None;
        self.visible_run = None;
        self.scan_pos = None;
        self.pending_visible = 0;
        self.exhausted = false;
        self.pos = range.start;
        self.end = range.end;
        self.next()
    }
}

impl Iterator for DirtyVisIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        if self.exhausted {
            return None;
        }
        if self.pending_visible > 0 {
            self.pending_visible -= 1;
            return Some(0);
        }
        let mut skip = 0;
        while self.pos < self.end {
            let (Some((dirty, dirty_left)), Some((visible, visible_left))) = (
                Self::fill(&mut self.dirty_run, &mut self.dirty),
                Self::fill(&mut self.visible_run, &mut self.visible),
            ) else {
                break;
            };
            if dirty {
                let visible = self
                    .dirty_row_visible()
                    .expect("a dirty row inside the range has an op");
                self.consume(1);
                if visible {
                    return Some(skip);
                }
                skip += 1;
                continue;
            }
            let n = dirty_left.min(visible_left).min(self.end - self.pos);
            self.consume(n);
            if visible {
                self.pending_visible = n - 1;
                return Some(skip);
            }
            skip += n;
        }
        self.exhausted = true;
        Some(skip)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct VisibleOpIter<'a, I: Iterator<Item = Op<'a>> + Clone> {
    clock: Option<Clock>,
    iter: I,
}

impl<'a, I: OpQueryTerm<'a> + Clone> VisibleOpIter<'a, I> {
    pub(crate) fn new(iter: I, clock: Option<Clock>) -> Self {
        Self { iter, clock }
    }
}

/// Returns `true` if the [`OpId`] is covered by the [`Clock`] (see [`Clock::covers`]).
///
/// If no [`Clock`] is provided, then this will always return `true`.
fn vis(clock: Option<&Clock>, id: &OpId) -> bool {
    clock.is_none_or(|c| c.covers(id))
}

impl<'a, I: OpQueryTerm<'a> + Clone> Iterator for VisibleOpIter<'a, I> {
    type Item = Op<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let clock = self.clock.as_ref();
        for mut op in self.iter.by_ref() {
            if op.action == Action::Increment {
                continue;
            }
            if op.scope_to_clock(clock) {
                return Some(op);
            }
        }
        None
    }
}

impl<'a> Op<'a> {
    fn maybe_scope_counter_to_clock(
        &self,
        counter: i64,
        clock: Option<&Clock>,
    ) -> (bool, Option<i64>) {
        let mut inc = 0;
        let mut deleted = false;
        for (i, val) in self.succ_inc() {
            if vis(clock, &i) {
                if let Some(v) = val {
                    inc += v;
                } else {
                    deleted = true;
                }
            }
        }
        (deleted, Some(counter + inc))
    }

    pub(crate) fn scope_to_clock(&mut self, clock: Option<&Clock>) -> bool {
        let visibility = self.maybe_scope_to_clock(clock);
        let result = visibility.visible();
        if let Some(v) = visibility.counter_value {
            self.value = ScalarValue::Counter(v);
        }
        result
    }

    fn maybe_scope_to_clock(&mut self, clock: Option<&Clock>) -> Visibility {
        let predates = vis(clock, &self.id);
        if let ScalarValue::Counter(n) = self.value {
            let (deleted, counter_value) = self.maybe_scope_counter_to_clock(n, clock);
            Visibility {
                predates,
                deleted,
                counter_value,
            }
        } else {
            let deleted = self.succ().any(|i| vis(clock, &i));
            let counter_value = None;
            Visibility {
                predates,
                deleted,
                counter_value,
            }
        }
    }
}

/// Track if an [`Op`] is considered visible, usually in relation to a
/// [`Clock`], if one is given.
///
/// The [`Op`] is considered visible if it predates the given [`Clock`], and is
/// not considered deleted within the given [`Clock`] timeframe.
#[derive(Debug)]
struct Visibility {
    predates: bool,
    deleted: bool,
    /// If the [`Op`] is a [`Counter`] value, the increments are kept track of
    /// to update the [`Op::value`].
    ///
    /// [`Counter`]: ScalarValue::Counter
    counter_value: Option<i64>,
}

impl Visibility {
    fn visible(&self) -> bool {
        self.predates && !self.deleted
    }
}

impl<'a, I: OpQueryTerm<'a> + Clone> OpQueryTerm<'a> for VisibleOpIter<'a, I> {
    fn get_marks(&self) -> Option<&Arc<MarkSet>> {
        self.iter.get_marks()
    }

    fn range(&self) -> Range<usize> {
        self.iter.range()
    }
}
