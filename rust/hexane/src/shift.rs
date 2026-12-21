use std::fmt::Debug;
use std::ops::Range;

use crate::column::Iter;
use crate::delta::{DeltaIter, DeltaValue};
use crate::prefix::{PrefixIter, PrefixValue};
use crate::ColumnValueRef;

/// An iterator over a positional window that can be repositioned.
///
/// Implementations provide the kernel — [`Self::get_pos`],
/// [`Self::get_max`] and [`Self::set_max`] — and inherit the rest.
/// Repositioning only moves forward: a new range must start at or
/// after the current position.
///
/// The default `advance_to`/`advance_by` (and therefore `shift` and
/// `shift_next`) walk via [`Iterator::nth`]; iterators with a faster
/// way to move (multi-column wrappers, skippers) should override.
pub trait Shiftable: Iterator + Debug {
    /// The position of the item the next call to `next()` returns.
    fn get_pos(&self) -> usize;

    /// The end of the iterator's window (exclusive).
    fn get_max(&self) -> usize;

    /// Truncate the window: iteration stops at `pos`.
    fn set_max(&mut self, pos: usize);

    /// The remaining window: `get_pos()..get_max()`.
    fn get_range(&self) -> Range<usize> {
        self.get_pos()..self.get_max()
    }

    /// Advance so the next item returned is the one at `target` (no-op
    /// if the iterator is already at or past it).
    fn advance_to(&mut self, target: usize) {
        if target > self.get_pos() {
            self.nth(target - self.get_pos() - 1);
        }
    }

    /// Advance past `amount` items.
    fn advance_by(&mut self, amount: usize) {
        if amount > 0 {
            self.nth(amount - 1);
        }
    }

    /// Reposition the window to `range`: iteration yields the items in
    /// `range` and then stops. It moves only forwards: if `range` starts
    /// before [`get_pos`](Self::get_pos), iteration goes on from
    /// `get_pos()` to `range.end`.
    fn shift(&mut self, range: Range<usize>) {
        self.set_max(range.end);
        self.advance_to(range.start);
    }

    /// [`Self::shift`], returning the item at `range.start`.
    ///
    /// One `nth` call, not a reposition-then-`next` pair.
    fn shift_next(&mut self, range: Range<usize>) -> Option<<Self as Iterator>::Item> {
        assert!(range.start >= self.get_pos());
        self.set_max(range.end);
        self.nth(range.start - self.get_pos())
    }

    /// Consume through `pos`, returning the item there. Equivalent to
    /// `nth(pos - get_pos())`; `pos` must be at or ahead of the
    /// current position, otherwise returns None
    fn seek_to(&mut self, pos: usize) -> Option<<Self as Iterator>::Item> {
        if pos >= self.get_pos() {
            self.nth(pos - self.get_pos())
        } else {
            None
        }
    }

    /// Wrap in an [`Unshift`], pulling the first item as the lookahead.
    fn unshift(self) -> Unshift<Self>
    where
        Self: Sized,
    {
        Unshift::new(self)
    }

    /// Chain multiple windows: yield the items of each range in turn.
    /// Whatever remains of the current window is discarded; ranges
    /// must be ascending and non-overlapping (touching is fine).
    fn ranges<R>(self, ranges: R) -> Ranges<Self, R::IntoIter>
    where
        Self: Sized,
        R: IntoIterator<Item = Range<usize>>,
    {
        let mut iter = self;
        // empty the window so the first next() pulls the first range
        iter.set_max(iter.get_pos());
        Ranges {
            iter,
            ranges: ranges.into_iter(),
        }
    }
}

/// Iterator adapter chaining several positional windows of a
/// [`Shiftable`] iterator; created by [`Shiftable::ranges`].
#[derive(Clone, Debug)]
pub struct Ranges<I, R> {
    iter: I,
    ranges: R,
}

impl<I: Shiftable, R: Iterator<Item = Range<usize>>> Iterator for Ranges<I, R> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(v) = self.iter.next() {
                return Some(v);
            }
            let r = self.ranges.next()?;
            assert!(
                r.start >= self.iter.get_pos(),
                "ranges must be ascending and non-overlapping"
            );
            self.iter.shift(r);
        }
    }
}

impl<T: ColumnValueRef> Shiftable for Iter<'_, T> {
    fn get_pos(&self) -> usize {
        Iter::pos(self)
    }

    fn get_max(&self) -> usize {
        Iter::end_pos(self)
    }

    fn set_max(&mut self, pos: usize) {
        Iter::set_max(self, pos)
    }
}

impl<T: PrefixValue> Shiftable for PrefixIter<'_, T> {
    fn get_pos(&self) -> usize {
        PrefixIter::pos(self)
    }

    fn get_max(&self) -> usize {
        PrefixIter::end_pos(self)
    }

    fn set_max(&mut self, pos: usize) {
        PrefixIter::set_max(self, pos)
    }
}

impl<T: DeltaValue> Shiftable for DeltaIter<'_, T> {
    fn get_pos(&self) -> usize {
        DeltaIter::pos(self)
    }

    fn get_max(&self) -> usize {
        DeltaIter::end_pos(self)
    }

    fn set_max(&mut self, pos: usize) {
        DeltaIter::set_max(self, pos)
    }
}

// The run adapters position by *item*, not by run — the trait's
// `nth`-based defaults would skip a run per step — so everything
// positional delegates to the inner iterator.

impl<'a, T: ColumnValueRef, C: crate::Codec + Debug> Shiftable for crate::column::Runs<'a, T, C> {
    fn get_pos(&self) -> usize {
        self.0.pos()
    }

    fn get_max(&self) -> usize {
        self.0.end_pos()
    }

    fn set_max(&mut self, pos: usize) {
        self.0.set_max(pos)
    }

    fn advance_to(&mut self, target: usize) {
        self.0.advance_to(target)
    }

    fn advance_by(&mut self, amount: usize) {
        self.0.advance_by(amount)
    }

    fn shift_next(&mut self, range: Range<usize>) -> Option<crate::Run<T::Get<'a>>> {
        self.0.shift(range);
        self.next()
    }

    fn seek_to(&mut self, pos: usize) -> Option<crate::Run<T::Get<'a>>> {
        if pos < self.0.pos() {
            return None;
        }
        self.0.advance_to(pos);
        self.next()
    }
}

impl<T: DeltaValue, C: crate::Codec + Debug> Shiftable for crate::delta::DeltaRuns<'_, T, C> {
    fn get_pos(&self) -> usize {
        self.0.pos()
    }

    fn get_max(&self) -> usize {
        self.0.end_pos()
    }

    fn set_max(&mut self, pos: usize) {
        self.0.set_max(pos)
    }

    fn advance_to(&mut self, target: usize) {
        self.0.advance_to(target)
    }

    fn advance_by(&mut self, amount: usize) {
        self.0.advance_by(amount)
    }

    fn shift_next(&mut self, range: Range<usize>) -> Option<crate::delta::DeltaRun> {
        self.0.shift(range);
        self.next()
    }

    fn seek_to(&mut self, pos: usize) -> Option<crate::delta::DeltaRun> {
        if pos < self.0.pos() {
            return None;
        }
        self.0.advance_to(pos);
        self.next()
    }
}

/// A [`Shiftable`] iterator that gives an item per value, each at one
/// position: the column iterators ([`Iter`], [`PrefixIter`],
/// [`DeltaIter`]), but not the run adapters ([`Runs`](crate::Runs),
/// [`DeltaRuns`](crate::DeltaRuns)), whose items stand for whole runs.
/// [`Unshift::shift`] needs one: it takes its lookahead's position to be
/// the one just before the inner iterator's.
///
/// ```compile_fail
/// use hexane::{Column, Unshift};
///
/// let col = Column::<u64>::from_values(vec![7, 7, 7, 9, 9]);
/// let mut u = Unshift::new(col.iter().runs());
/// u.shift(2..5); // a run adapter is not `ItemPerValue`
/// ```
pub trait ItemPerValue: Shiftable {}

impl<T: ColumnValueRef> ItemPerValue for Iter<'_, T> {}

impl<T: PrefixValue> ItemPerValue for PrefixIter<'_, T> {}

impl<T: DeltaValue> ItemPerValue for DeltaIter<'_, T> {}

/// An iterator with its lookahead already pulled.
///
/// `new` immediately draws the first item, so [`Self::peek`] is free
/// and needs no `&mut`. [`Self::shift`] repositions the inner
/// [`Shiftable`] iterator and refills the lookahead from the start of
/// the new range; it needs an inner iterator that gives an item per value
/// ([`ItemPerValue`]).
#[derive(Clone, Debug)]
pub struct Unshift<T: Iterator> {
    inner: T,
    next: Option<T::Item>,
    /// the lookahead is outside the window (an empty shift at it): kept,
    /// for a later shift that starts there, but not yielded
    hidden: bool,
}

impl<T: Iterator + Default> Default for Unshift<T> {
    fn default() -> Self {
        Self {
            inner: T::default(),
            next: None,
            hidden: false,
        }
    }
}

impl<T: Iterator> Unshift<T> {
    pub fn new(mut inner: T) -> Self {
        let next = inner.next();
        Self {
            inner,
            next,
            hidden: false,
        }
    }

    pub fn peek(&self) -> Option<&T::Item> {
        if self.hidden {
            return None;
        }
        self.next.as_ref()
    }
}

impl<T: ItemPerValue> Unshift<T> {
    /// Reposition to `range`: the lookahead becomes the item at
    /// `range.start`, and iteration stops at `range.end`. The range may
    /// start at the lookahead's own item, which is then kept (hidden while
    /// the range is empty, for a later one starting there), or after it.
    pub fn shift(&mut self, range: Range<usize>) {
        // the lookahead is the item just before the inner's position
        if self.next.is_some() && range.start.checked_add(1) == Some(self.inner.get_pos()) {
            self.inner.set_max(range.end);
            self.hidden = range.is_empty();
            return;
        }
        self.hidden = false;
        self.next = self.inner.shift_next(range);
    }
}

impl<T: Iterator> Iterator for Unshift<T> {
    type Item = T::Item;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.hidden {
            return None;
        }
        let mut next = self.inner.next();
        std::mem::swap(&mut next, &mut self.next);
        next
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        if n == 0 {
            return self.next();
        }
        if self.hidden {
            return None;
        }
        // the lookahead is item 0, so item `n` is the inner's `n - 1`
        let out = self.inner.nth(n - 1);
        self.next = self.inner.next();
        out
    }
}
