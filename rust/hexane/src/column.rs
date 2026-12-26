use crate::btree::SlabAggregate;
use crate::sealed::Sealed;
use std::cmp::Ordering;
use std::marker::PhantomData;
use std::ops::{AddAssign, Range, SubAssign};

use crate::btree::{FindByValue, FindByValueRange, SlabAgg, SlabBTree};
use crate::edit::Edit;
use crate::encoding::{ColumnEncoding, RunDecoder};
use crate::index::ColumnIndex;
use crate::PackError;
use crate::{AsColumnRef, Codec, ColumnValueRef, Leb128, LoadOpts, MaybeFill, RleValue, Run};

/// Type alias for the slab tail metadata of a column value type.
pub type TailOf<T, C = Leb128> = <<T as ColumnValueRef>::Encoding<C> as ColumnEncoding>::Tail;

/// Default maximum number of RLE/bool segments per slab.
///
/// Slabs are loaded at half capacity (`max / 2`) to leave room for inserts
/// without overflowing. A splice that exceeds `max` triggers an overflow split.
pub const DEFAULT_MAX_SEG: usize = 64;

// ── Slab ─────────────────────────────────────────────────────────────────────

#[doc(hidden)]
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Slab<Tail: Copy + Clone + std::fmt::Debug + Default = ()> {
    pub(crate) data: Vec<u8>,
    pub(crate) len: usize,
    pub(crate) segments: usize,
    pub(crate) tail: Tail,
}

impl<Tail: Copy + Clone + std::fmt::Debug + Default> Slab<Tail> {
    pub(crate) fn new(data: Vec<u8>, len: usize, segments: usize) -> Self {
        Self {
            data,
            len,
            segments,
            tail: Tail::default(),
        }
    }
}

// ── SlabWeight ───────────────────────────────────────────────────────────────

/// A value stored in a Fenwick tree (BIT) node.
///
/// For plain `Column`, this is `usize` (just the slab item count).
/// For columns that track prefix sums, this is a compound value carrying
/// both the item count and the slab's contribution to the prefix sum.
#[doc(hidden)]
pub trait SlabWeight: Sealed + Clone + Default + std::fmt::Debug + AddAssign + SubAssign {
    /// The length (item count) component of this weight.
    fn len(&self) -> usize;

    /// Whether this weight represents zero items.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Sealed for usize {}

impl SlabWeight for usize {
    #[inline]
    fn len(&self) -> usize {
        *self
    }
}

// ── WeightFn ─────────────────────────────────────────────────────────────────

/// Strategy for computing a [`SlabWeight`] from a slab's data.
///
/// This is a zero-sized type parameter on [`Column`] that controls what
/// the Fenwick tree stores.  The default [`LenWeight`] records only item
/// counts.  Prefix-aware columns use a compound weight that also tracks
/// prefix sums in the same BIT.
#[doc(hidden)]
pub trait WeightFn<T: ColumnValueRef, C: Codec = Leb128>: Sealed {
    /// The per-slab weight type.
    ///
    /// For the Fenwick-BIT-backed [`Column`] and [`BitIndex`](crate::index::BitIndex),
    /// this must additionally implement [`SlabWeight`] (invertible aggregation
    /// via `AddAssign`/`SubAssign`).  For the B-tree-backed path it only needs
    /// [`SlabAggregate`](SlabAggregate), which permits
    /// non-invertible aggregates like min/max.
    type Weight: Clone + Default + std::fmt::Debug + SlabAggregate;
    fn compute(slab: &Slab<TailOf<T, C>>) -> Self::Weight;

    /// `true` when `compute` has to re-decode the slab bytes (prefix sums,
    /// delta aggregates).  The streaming loader then builds each slab's
    /// weight incrementally via [`accumulate_run`](Self::accumulate_run)
    /// as runs stream past, instead of a second decode pass at the end.
    const ACCUMULATES: bool = false;

    /// Fold a run of `count` copies of `value` into an in-progress slab
    /// weight (starting from `Default`).  Must agree exactly with
    /// [`compute`](Self::compute); runs may arrive split into pieces.
    ///
    /// Only called during load, so it is fallible: weight functions whose
    /// arithmetic can overflow on hostile bytes (delta aggregates) return
    /// an error instead of wrapping or panicking.
    fn accumulate_run(
        weight: &mut Self::Weight,
        count: usize,
        value: T::Get<'_>,
    ) -> Result<(), PackError>;

    /// `true` when the weights of a column's slabs can overflow together
    /// where none of them does on its own (prefix sums), so that every
    /// load checks [`check_total`](Self::check_total), and every edit
    /// [`check_splice`](Self::check_splice), before the weights reach the
    /// index.
    const CHECKS_TOTAL: bool = false;

    /// Check that one column of `len` items can hold slabs of weights
    /// `ws`. The default accepts any.
    #[inline(always)]
    fn check_total(_ws: &[Self::Weight], _len: usize) -> Result<(), PackError> {
        Ok(())
    }

    /// Check that `index` can take `new` in place of the weights of slabs
    /// `old`, leaving a column of `len` items; panic if not. The default
    /// accepts any.
    #[inline(always)]
    fn check_splice<Idx: ColumnIndex<Self::Weight>>(
        _index: &Idx,
        _old: Range<usize>,
        _new: &[Self::Weight],
        _len: usize,
    ) {
    }
}

/// Default weight strategy: BIT stores only slab lengths.
#[doc(hidden)]
#[derive(Clone)]
pub struct LenWeight;

impl Sealed for LenWeight {}

impl<T: ColumnValueRef, C: Codec> WeightFn<T, C> for LenWeight {
    type Weight = usize;
    #[inline]
    fn compute(slab: &Slab<TailOf<T, C>>) -> usize {
        slab.len
    }

    // `compute` is O(1) here, so the loader keeps its fast drain path
    // (`ACCUMULATES = false`); this impl exists for completeness.
    #[inline]
    fn accumulate_run(
        weight: &mut usize,
        count: usize,
        _value: T::Get<'_>,
    ) -> Result<(), PackError> {
        *weight += count;
        Ok(())
    }
}

// ── Fenwick tree helpers ─────────────────────────────────────────────────────

/// Rebuild BIT from scratch. O(S).
/// The BIT is 1-indexed: `bit\[0\]` is unused, `bit\[1..=n\]` holds the tree.
///
/// Generic over the slab type and weight: callers pass a closure that extracts
/// the per-slab weight. `Column` passes `WF::compute`; other column types
/// (e.g. the raw-byte arena) pass their own slab-length extractor.
pub(crate) fn rebuild_bit<S, W: SlabWeight>(slabs: &[S], weight: impl Fn(&S) -> W) -> Vec<W> {
    let n = slabs.len();
    let mut bit = vec![W::default(); n + 1];
    for i in 0..n {
        bit[i + 1] = weight(&slabs[i]);
    }
    // Standard O(n) BIT construction: propagate to parent.
    for i in 1..=n {
        let parent = i + (i & i.wrapping_neg());
        if parent <= n {
            let child = bit[i].clone();
            bit[parent] += child;
        }
    }
    bit
}

/// Update the BIT at slab index `si` after a weight change. O(log S).
///
/// Subtracts the old weight and adds the new weight at every ancestor node.
#[inline]
pub(crate) fn bit_point_update<W: SlabWeight>(bit: &mut [W], si: usize, old: W, new: W) {
    let mut i = si + 1; // BIT is 1-indexed
    while i < bit.len() {
        bit[i] -= old.clone();
        bit[i] += new.clone();
        i += i & i.wrapping_neg();
    }
}

/// Walk the four slab boundaries around a recently-modified range and attempt
/// to merge undersized neighbours.  The decision of *whether* two adjacent
/// slabs can merge is column-specific (encoding-aware for RLE, byte-count-only
/// for a raw arena); the caller passes `try_merge_pair(a, b)` which returns
/// `true` if it actually merged slabs `a` and `b` (removing slab `b`).
///
/// Returns the adjusted range accounting for any merges that happened — the
/// end shrinks by one for every merge that collapses two in-range slabs.
pub(crate) fn try_merge_range_skeleton(
    range: Range<usize>,
    mut try_merge_pair: impl FnMut(usize, usize) -> bool,
) -> Range<usize> {
    let mut start = range.start;
    let mut end = range.end;

    if !range.is_empty() {
        // Only three slabs of a rebuilt range can be undersized, so only
        // the pairs around them are worth testing — a splice that spills
        // a thousand slabs should not walk them.
        //
        //   [ edited | spill | spill | … | spill | partial ]
        //
        // The spills in the middle were cut at the segment budget, so
        // they are full by construction. What can be short is the *first*
        // slab (a delete shrank the one being edited), the *last spill*
        // (it holds whatever was left over), and the *last* slab (one a
        // cascading delete only partly consumed). `check_invariants`
        // asserts the result globally, so a violation of that reasoning
        // fails the fuzz rather than passing silently.
        //
        // Right end first: merging there shortens the range, and the left
        // end's indices do not move.
        if end >= start + 3 && try_merge_pair(end - 3, end - 2) {
            end -= 1;
        }
        if end >= start + 2 && try_merge_pair(end - 2, end - 1) {
            end -= 1;
        }
        // external right — keep merging outward
        while try_merge_pair(end - 1, end) {}
        // the edited slab against the first slab that follows it
        if end >= start + 2 && try_merge_pair(start, start + 1) {
            end -= 1;
        }
        // external left — keep merging outward
        while start > 0 && try_merge_pair(start - 1, start) {
            start -= 1;
            end -= 1;
        }
    }

    start..end
}

/// Normalize any `RangeBounds` into a concrete `(start, end)` pair, with
/// `max` standing in for an unbounded end.  Moved verbatim from the v0
/// `columndata` module — callers (`iter_range`, `set_max`, `advance_to`)
/// do their own clamping.
pub(crate) fn normalize_range_max<R: std::ops::RangeBounds<usize>>(
    range: R,
    max: usize,
) -> (usize, usize) {
    use std::ops::Bound;
    let start = match range.start_bound() {
        Bound::Unbounded => usize::MIN,
        Bound::Included(n) => *n,
        // past `usize::MAX` there are no items: saturating is exact
        Bound::Excluded(n) => n.saturating_add(1),
    };

    let end = match range.end_bound() {
        Bound::Unbounded => max,
        Bound::Included(n) => n.saturating_add(1),
        Bound::Excluded(n) => *n,
    };
    if start > end {
        (start, start)
    } else {
        (start, end)
    }
}

/// Byte-level `Vec::splice` without the per-element iterator dance.
///
/// `Vec::splice(range, iter)` in stdlib walks the iterator and does a
/// `ptr::write` per element in its drop handler — no memcpy fast path for
/// `Copy` types with a known size.  This replacement uses three safe
/// stdlib calls that all lower to SIMD memcpy / memmove:
///
///   * [`Vec::resize`] (memset-for-`u8`) to grow,
///   * [`<[u8]>::copy_within`] to shift the suffix,
///   * [`<[u8]>::copy_from_slice`] to drop the new bytes in.
///
/// Compared to `Vec::splice` the inserted bytes go in as one memcpy instead
/// of a byte-at-a-time `ptr::write` loop.  Compared to a hand-rolled
/// `unsafe` version this leaves one wasted pass over the grown tail
/// (the memset-to-zero before we overwrite it), which is negligible:
/// `bytes.len()` is typically tiny next to the suffix shift.
///
/// Used by the RLE, bool, and raw splice paths.
#[inline]
pub(crate) fn splice_bytes(vec: &mut Vec<u8>, index: usize, del: usize, bytes: &[u8]) {
    let old_len = vec.len();
    debug_assert!(index + del <= old_len);
    let insert = bytes.len();
    let new_len = old_len - del + insert;

    use std::cmp::Ordering;
    match insert.cmp(&del) {
        Ordering::Greater => {
            vec.resize(new_len, 0);
            vec.copy_within(index + del..old_len, index + insert);
        }
        Ordering::Less => {
            vec.copy_within(index + del..old_len, index + insert);
            vec.truncate(new_len);
        }
        Ordering::Equal => {}
    }
    vec[index..index + insert].copy_from_slice(bytes);
}

// Find slab containing logical index. Returns (slab_index, offset_within_slab). O(log S).
// Uses binary lifting on the BIT.
#[inline]
pub(crate) fn find_slab_bit<W: SlabWeight>(bit: &[W], index: usize, n: usize) -> (usize, usize) {
    if n == 0 {
        return (0, 0);
    }
    let mut pos = 0usize;
    let mut idx = 0usize;
    let mut bit_k = 1;
    while bit_k <= n {
        bit_k <<= 1;
    }
    bit_k >>= 1;
    while bit_k > 0 {
        let next = idx + bit_k;
        if next <= n && pos + bit[next].len() <= index {
            pos += bit[next].len();
            idx = next;
        }
        bit_k >>= 1;
    }
    (idx, index - pos)
}

// ── Iter ─────────────────────────────────────────────────────────────────────

/// Object-safe view of a `Column` used by [`Iter`] for index-assisted
/// slab lookups, independent of the column's `WF` / `Idx` parameters.
pub(crate) trait ColumnRef<T: ColumnValueRef> {
    fn len(&self) -> usize;
    fn find_slab(&self, index: usize) -> (usize, usize);
    fn slab_data(&self, index: usize) -> &[u8];
    fn slab_start(&self, index: usize) -> usize;
}

impl<T, C, WF, Idx> ColumnRef<T> for Column<T, C, WF, Idx>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight>,
{
    fn len(&self) -> usize {
        self.total_len
    }

    fn find_slab(&self, index: usize) -> (usize, usize) {
        self.index.find_slab(index)
    }

    fn slab_start(&self, index: usize) -> usize {
        self.slab_start(index)
    }

    fn slab_data(&self, index: usize) -> &[u8] {
        &self.slabs[index].data
    }
}

/// Forward iterator over column items.
///
/// Created by [`Column::iter`] or [`Column::iter_range`].
///
/// `nth()` is O(log S + runs_skipped) — uses the column's index structure
/// to skip directly to the target slab.
pub struct Iter<'a, T: ColumnValueRef, C: Codec = Leb128> {
    pub(crate) slabs: &'a [Slab<TailOf<T, C>>],
    pub(crate) col: Option<&'a dyn ColumnRef<T>>,
    pub(crate) slab_idx: usize,
    pub(crate) decoder: <T::Encoding<C> as ColumnEncoding>::Decoder<'a>,
    pub(crate) items_left: usize,
    pub(crate) slab_remaining: usize,
    pub(crate) pos: usize,
    pub(crate) counter: usize,
}

impl<T: ColumnValueRef, C: Codec> Default for Iter<'_, T, C> {
    fn default() -> Self {
        Self {
            slabs: &[],
            col: None,
            slab_idx: 0,
            decoder: T::Encoding::<C>::slab_decoder(&[], crate::sealed::Trusted),
            items_left: 0,
            slab_remaining: 0,
            pos: 0,
            counter: 0,
        }
    }
}

impl<'a, T: ColumnValueRef, C: Codec> Iterator for Iter<'a, T, C> {
    type Item = T::Get<'a>;

    #[inline]
    fn next(&mut self) -> Option<T::Get<'a>> {
        if self.items_left == 0 {
            return None;
        }
        loop {
            if let Some(v) = self.decoder.next() {
                self.items_left -= 1;
                self.slab_remaining -= 1;
                self.pos += 1;
                return Some(v);
            }
            self.slab_idx += 1;
            if self.slab_idx >= self.slabs.len() {
                self.items_left = 0;
                return None;
            }
            self.slab_remaining = self.slabs[self.slab_idx].len;
            self.decoder = T::Encoding::<C>::slab_decoder(
                &self.slabs[self.slab_idx].data,
                crate::sealed::Trusted,
            );
        }
    }

    /// O(log S + runs_skipped) — uses the column's index for slab lookup.
    fn nth(&mut self, n: usize) -> Option<T::Get<'a>> {
        if n >= self.items_left {
            if self.items_left > 0 {
                self.nth(self.items_left - 1);
            }
            return None;
        }

        // Fast path: target is within the current slab.
        if n < self.slab_remaining {
            self.items_left -= n + 1;
            self.slab_remaining -= n + 1;
            self.pos += n + 1;
            return self.decoder.nth(n);
        }

        // Use the column's index for O(log S) slab lookup.
        let target_pos = self.pos + n;
        let (si, offset) = match self.col {
            Some(col) => col.find_slab(target_pos),
            // a default iterator: no column, no slabs
            None => (0, target_pos),
        };
        // past the data (the window can run past it), stop at its end
        let pos = if si < self.slabs.len() {
            target_pos - offset
        } else {
            self.col.map_or(0, |col| col.slab_start(self.slabs.len()))
        };
        if !self.advance_to_slab(si, pos) {
            return None;
        }
        self.slab_remaining -= offset + 1;
        self.items_left -= offset + 1;
        self.pos += offset + 1;
        debug_assert_eq!(self.pos, target_pos + 1);
        self.decoder.nth(offset)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        // the window (`set_max`) can run past the column's end
        let left = match self.col {
            Some(col) => self.items_left.min(col.len().saturating_sub(self.pos)),
            None => 0,
        };
        (left, Some(left))
    }

    fn fold<B, F>(mut self, init: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        let mut acc = init;
        while self.items_left > 0 {
            if let Some(run) = self.decoder.next_run() {
                let count = run.count.min(self.items_left);
                for _ in 0..count {
                    acc = f(acc, run.value);
                }
                self.items_left -= count;
                self.slab_remaining = self.slab_remaining.saturating_sub(count);
            } else {
                self.slab_idx += 1;
                if self.slab_idx >= self.slabs.len() {
                    break;
                }
                self.decoder = T::Encoding::<C>::slab_decoder(
                    &self.slabs[self.slab_idx].data,
                    crate::sealed::Trusted,
                );
                self.slab_remaining = self.slabs[self.slab_idx].len;
            }
        }
        acc
    }
}

impl<T: ColumnValueRef, C: Codec> ExactSizeIterator for Iter<'_, T, C> {}

impl<'a, T: ColumnValueRef, C: Codec> crate::encoding::RunSrc<'a, T> for Iter<'a, T, C> {
    fn try_next_run(&mut self) -> Result<Option<Run<T::Get<'a>>>, PackError> {
        Ok(self.next_run())
    }
}

impl<T: ColumnValueRef, C: Codec> std::fmt::Debug for Iter<'_, T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Iter")
            .field("pos", &self.pos)
            .field("items_left", &self.items_left)
            .finish()
    }
}

impl<T: ColumnValueRef, C: Codec> Clone for Iter<'_, T, C> {
    fn clone(&self) -> Self {
        Self {
            slabs: self.slabs,
            col: self.col,
            slab_idx: self.slab_idx,
            decoder: self.decoder.clone(),
            items_left: self.items_left,
            slab_remaining: self.slab_remaining,
            pos: self.pos,
            counter: self.counter,
        }
    }
}

impl<'a, T: ColumnValueRef, C: Codec> Iter<'a, T, C> {
    /// Set the iterator to yield items up to (but not past) `pos`.
    ///
    /// Can both shorten and extend the iterator window. If `pos` is
    /// beyond the column length, the iterator will cleanly return `None`
    /// when it reaches the end of the data.
    pub fn set_max(&mut self, pos: usize) {
        self.items_left = pos.saturating_sub(self.pos);
    }

    /// Returns the index of the current slab.
    #[inline]
    pub fn get_slab(&self) -> usize {
        self.slab_idx
    }

    /// Returns the index of the next item to be yielded.
    #[inline]
    pub fn pos(&self) -> usize {
        self.pos
    }

    #[inline]
    pub fn end_pos(&self) -> usize {
        self.pos + self.items_left
    }

    pub fn advance_to(&mut self, target: usize) {
        if target > self.pos {
            self.nth(target - self.pos - 1);
        }
    }

    /// Reposition the iterator window to `range`.
    ///
    /// After this call the iterator yields the items in `range` and then
    /// returns `None`. Equivalent to `set_max(range.end)` followed by
    /// `advance_to(range.start)`. It moves only forwards: if `range`
    /// starts before [`pos`](Self::pos), it yields the items from `pos()`
    /// to `range.end`.
    ///
    /// ```
    /// let col = hexane::Column::<u64>::from_values(vec![10, 20, 30, 40, 50]);
    /// let mut it = col.iter();
    /// it.shift(1..3);
    /// assert_eq!(it.collect::<Vec<_>>(), vec![20, 30]);
    /// let mut it = col.iter();
    /// it.nth(2);
    /// it.shift(1..4); // already at 3
    /// assert_eq!(it.collect::<Vec<_>>(), vec![40]);
    /// ```
    pub fn shift(&mut self, range: Range<usize>) {
        self.set_max(range.end);
        self.advance_to(range.start);
    }

    pub fn advance_by(&mut self, amount: usize) {
        self.advance_to(self.pos.saturating_add(amount))
    }

    /// Returns the next run of identical values, merging across slab boundaries.
    ///
    /// For repeat runs, returns the full count. For literal runs, returns
    /// count=1 per value. Null runs return the null value with the full count.
    pub fn next_run(&mut self) -> Option<crate::Run<T::Get<'a>>> {
        self.next_run_max(self.items_left)
    }

    /// Adapt into an iterator of [`Run`]s — the item shape
    /// [`Column::splice_runs`] accepts.
    pub fn runs(self) -> Runs<'a, T, C> {
        Runs(self)
    }

    pub(crate) fn next_run_max(&mut self, mut max: usize) -> Option<crate::Run<T::Get<'a>>> {
        if max == 0 {
            return None;
        }
        let run = loop {
            let _max = self.items_left.min(self.slab_remaining).min(max);
            if let Some(run) = self.decoder.next_run_max(_max) {
                break run;
            }
            self.slab_idx += 1;
            if self.slab_idx >= self.slabs.len() {
                self.items_left = 0;
                return None;
            }
            self.slab_remaining = self.slabs[self.slab_idx].len;
            self.decoder = T::Encoding::<C>::slab_decoder(
                &self.slabs[self.slab_idx].data,
                crate::sealed::Trusted,
            );
        };

        let value = run.value;
        let count = run.count;
        max -= count;
        self.items_left -= count;
        self.slab_remaining -= count;
        self.pos += count;
        let mut total_count = count;

        while self.slab_remaining == 0 && self.items_left > 0 {
            self.slab_idx += 1;
            if self.slab_idx >= self.slabs.len() {
                break;
            }
            self.slab_remaining = self.slabs[self.slab_idx].len;
            self.decoder = T::Encoding::<C>::slab_decoder(
                &self.slabs[self.slab_idx].data,
                crate::sealed::Trusted,
            );

            let _max = self.items_left.min(self.slab_remaining).min(max);
            if let Some(next_run) = self.decoder.next_run_max(_max) {
                if next_run.value == value {
                    let c = next_run.count;
                    total_count += c;
                    max -= c;
                    self.items_left -= c;
                    self.slab_remaining -= c;
                    self.pos += c;
                    continue;
                } else {
                    // Value doesn't match — reset decoder so the consumed
                    // run can be re-read by subsequent calls.
                    self.decoder = T::Encoding::<C>::slab_decoder(
                        &self.slabs[self.slab_idx].data,
                        crate::sealed::Trusted,
                    );
                }
            }
            break;
        }

        Some(crate::Run {
            count: total_count,
            value,
        })
    }

    /// Moves the iterator window to `range` and returns the item at `range.start`.
    ///
    /// # Panics
    ///
    /// Panics if `range.start < self.pos()`.
    pub fn shift_next(&mut self, range: Range<usize>) -> Option<T::Get<'a>> {
        assert!(range.start >= self.pos);
        self.set_max(range.end);
        self.nth(range.start - self.pos)
    }

    // Invariant: `pos >= self.pos`. This holds because iterators are
    // always positioned at construction (see `iter_range` — even empty
    // ranges seek), and every advance moves forward.
    pub(crate) fn advance_to_slab(&mut self, si: usize, pos: usize) -> bool {
        if si >= self.slabs.len() {
            self.slab_idx = si;
            self.pos = pos;
            self.items_left = 0;
            // else a later re-extend decodes items already passed
            self.slab_remaining = 0;
            self.decoder = T::Encoding::<C>::slab_decoder(&[], crate::sealed::Trusted);
            false
        } else {
            debug_assert!(pos >= self.pos);
            let skipped = pos - self.pos;
            self.pos = pos;
            self.slab_idx = si;
            self.slab_remaining = self.slabs[si].len;
            self.decoder =
                T::Encoding::<C>::slab_decoder(&self.slabs[si].data, crate::sealed::Trusted);
            self.items_left -= skipped;
            true
        }
    }
}

// ── copy_ranges support ─────────────────────────────────────────────────────

/// Below this many source slabs, inverting never pays.
const INVERT_MIN_SLABS: usize = 8;

/// Execution strategy for `copy_ranges`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CopyStrategy {
    Direct,
    Invert,
    /// All of a small source into an empty destination: move it in.
    Take,
}

/// Safety factor favouring Direct in [`Column::copy_strategy`].  The
/// seam term is already a gross upper bound, so 1 is not aggressive;
/// see `copy_ranges_bench`.
pub(crate) const COPY_INVERT_FACTOR: usize = 1;

/// Clamp `ranges` to `len`, drop empties, merge touching neighbours,
/// and assert ascending/non-overlapping.
#[cfg(test)]
pub(crate) fn normalize_ranges(
    ranges: impl IntoIterator<Item = Range<usize>>,
    len: usize,
) -> Vec<Range<usize>> {
    let mut out: Vec<Range<usize>> = Vec::new();
    let mut pos = 0usize;
    for r in ranges {
        assert!(
            r.start >= pos,
            "ranges must be ascending and non-overlapping"
        );
        pos = pos.max(r.end);
        let start = r.start.min(len);
        let end = r.end.min(len);
        if end > start {
            match out.last_mut() {
                Some(last) if last.end == start => last.end = end,
                _ => out.push(start..end),
            }
        }
    }
    out
}

/// One point of a multi-point [`Column::copy_ranges`]: at destination
/// position `pos` (pre-splice coordinates), delete `delete` rows and
/// insert the source rows `range`.
///
/// The default is *all of the source, inserted at the front, deleting
/// nothing* — source ranges are clamped to the source's length, so
/// `0..usize::MAX` is the whole column. Copying a whole column onto the
/// end of another is then `Splice { pos: dst.len(), ..Default::default() }`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Splice {
    pub pos: usize,
    pub delete: usize,
    pub range: Range<usize>,
}

impl Default for Splice {
    fn default() -> Self {
        Self {
            pos: 0,
            delete: 0,
            range: 0..usize::MAX,
        }
    }
}

/// Normalize a multi-point splice list: clamp src ranges to `src_len`,
/// drop no-ops, and merge contiguous neighbours (next edit starting
/// where the previous one ended, with touching src ranges). Asserts
/// destination regions are ascending/non-overlapping and in bounds,
/// and src ranges globally ascending/non-overlapping.
pub(crate) fn normalize_splices(
    splices: impl IntoIterator<Item = Splice>,
    src_len: usize,
    dst_len: usize,
) -> Vec<Splice> {
    let mut out: Vec<Splice> = Vec::new();
    let mut src_pos = 0usize;
    let mut dst_pos = 0usize;
    for sp in splices {
        assert!(
            sp.pos >= dst_pos,
            "destination regions must be ascending and non-overlapping"
        );
        // `pos + delete` could overflow
        assert!(
            sp.pos <= dst_len && sp.delete <= dst_len - sp.pos,
            "splice out of bounds"
        );
        assert!(
            sp.range.start >= src_pos,
            "src ranges must be ascending and non-overlapping"
        );
        dst_pos = sp.pos + sp.delete;
        src_pos = src_pos.max(sp.range.end);
        let start = sp.range.start.min(src_len);
        let end = sp.range.end.min(src_len);
        // an empty range (a reversed one too, as a `Range`) copies
        // nothing, and stays where the copying is: at the end of the last
        // range kept, so the ranges kept still ascend
        let (start, end) = if start < end {
            (start, end)
        } else if sp.delete == 0 {
            continue;
        } else {
            let at = out.last().map_or(0, |last| last.range.end);
            (at, at)
        };
        match out.last_mut() {
            Some(last) if last.pos + last.delete == sp.pos && last.range.end == start => {
                last.delete += sp.delete;
                last.range.end = end;
            }
            _ => out.push(Splice {
                pos: sp.pos,
                delete: sp.delete,
                range: start..end,
            }),
        }
    }
    out
}

// ── Runs ────────────────────────────────────────────────────────────────────

/// Iterator adapter yielding [`Run`]s instead of individual items;
/// created by [`Iter::runs`].
#[derive(Debug)]
pub struct Runs<'a, T: ColumnValueRef, C: Codec = Leb128>(pub(crate) Iter<'a, T, C>);

impl<'a, T: ColumnValueRef, C: Codec> Iterator for Runs<'a, T, C> {
    type Item = Run<T::Get<'a>>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next_run()
    }
}

// ── IterState (suspend / resume) ────────────────────────────────────────────

/// Serializable snapshot of an [`Iter`] position.
///
/// Created by [`Iter::suspend`] and restored by [`IterState::try_resume`].
pub struct IterState {
    counter: usize,
    num_slabs: usize,
    slab_idx: usize,
    pos: usize,
    items_left: usize,
    /// How many items from the start of the current slab have been consumed.
    slab_consumed: usize,
}

impl IterState {
    /// Restores the iterator position in any column.
    ///
    /// Returns [`PackError::InvalidResume`] if `column` was mutated since
    /// [`Iter::suspend`], or if the position doesn't fit it (a state taken
    /// from another column).
    pub fn try_resume<'a, T, C, WF, Idx>(
        &self,
        column: &'a Column<T, C, WF, Idx>,
    ) -> Result<Iter<'a, T, C>, PackError>
    where
        T: ColumnValueRef,
        C: Codec,
        WF: WeightFn<T, C>,
        Idx: ColumnIndex<WF::Weight>,
    {
        if self.counter != column.counter {
            return Err(PackError::InvalidResume);
        }
        if self.num_slabs != column.slabs.len() {
            return Err(PackError::InvalidResume);
        }
        let slabs = &column.slabs[..];
        if self.slab_idx >= slabs.len() {
            // past the last slab: at or past the column's end
            if self.pos < column.len() {
                return Err(PackError::InvalidResume);
            }
            return Ok(Iter {
                slabs,
                col: Some(column),
                slab_idx: slabs.len(),
                decoder: T::Encoding::<C>::slab_decoder(&[], crate::sealed::Trusted),
                items_left: 0,
                slab_remaining: 0,
                pos: self.pos,
                counter: self.counter,
            });
        }
        let slab = &slabs[self.slab_idx];
        // the slab and the offset in it must put the iterator where the
        // state says, in this column
        let slab_start = column.index.items_before(self.slab_idx);
        if self.slab_consumed > slab.len
            || slab_start.checked_add(self.slab_consumed) != Some(self.pos)
            || self.pos.checked_add(self.items_left).is_none()
        {
            return Err(PackError::InvalidResume);
        }
        let mut decoder = T::Encoding::<C>::slab_decoder(&slab.data, crate::sealed::Trusted);
        if self.slab_consumed > 0 {
            decoder.nth(self.slab_consumed - 1);
        }
        let slab_remaining = slab.len - self.slab_consumed;
        Ok(Iter {
            slabs,
            col: Some(column),
            slab_idx: self.slab_idx,
            decoder,
            items_left: self.items_left,
            slab_remaining,
            pos: self.pos,
            counter: self.counter,
        })
    }
}

impl<'a, T: ColumnValueRef, C: Codec> Iter<'a, T, C> {
    /// Captures the current iterator position so it can be restored later.
    pub fn suspend(&self) -> IterState {
        let slab_len = if self.slab_idx < self.slabs.len() {
            self.slabs[self.slab_idx].len
        } else {
            0
        };
        IterState {
            counter: self.counter,
            num_slabs: self.slabs.len(),
            slab_idx: self.slab_idx,
            pos: self.pos,
            items_left: self.items_left,
            slab_consumed: slab_len - self.slab_remaining,
        }
    }
}

impl<'a, T: ColumnValueRef, C: Codec> Iter<'a, T, C> {
    /// Scan forward for the next occurrence of `target`.
    ///
    /// Unlike [`Self::seek_to_value`] the values need not be sorted —
    /// this is a find, walked run-at-a-time (for RLE data that is one
    /// step per run, not per item). On a hit, returns `Some(pos)` with
    /// the value consumed: iteration continues with the item after it —
    /// so repeated calls walk successive occurrences, including
    /// consecutive items inside one run, with no caller-side run state.
    /// On a miss, returns `None` with the iterator at the end of its
    /// window.
    pub fn scan_to_value<'t>(&mut self, target: T::Get<'t>) -> Option<usize> {
        let end = self.end_pos();
        let mut probe = self.clone();
        let mut pos = probe.pos();
        while pos < end {
            let Some(run) = probe.next_run() else {
                break;
            };
            if T::eq(run.value, T::shorten(&target)) {
                // consume self through the hit (one indexed jump)
                self.nth(pos - self.pos())?;
                return Some(pos);
            }
            pos += run.count;
        }
        self.advance_to(end);
        None
    }

    /// Find the items equal to `target` within `range` of the window,
    /// whose values are sorted, and move the iterator to the first of
    /// them: returns their range, or, if there are none, the empty range
    /// where `target` would go, with the iterator there. The window keeps
    /// its end.
    ///
    /// Assumes values within `range` are sorted.  If they aren't, the
    /// result is unspecified — a wrong or empty range may be returned —
    /// but never a panic, memory unsafety, or column corruption.
    ///
    /// ```
    /// let col = hexane::Column::<u64>::from_values(vec![1, 2, 4, 4, 5]);
    /// let mut it = col.iter();
    /// assert_eq!(it.seek_to_value(4, ..), 2..4);
    /// assert_eq!(it.next(), Some(4));
    /// let mut it = col.iter();
    /// assert_eq!(it.seek_to_value(3, ..), 2..2);
    /// assert_eq!((it.pos(), it.next()), (2, Some(4)));
    /// ```
    pub fn seek_to_value<'t>(
        &mut self,
        target: T::Get<'t>,
        range: impl std::ops::RangeBounds<usize>,
    ) -> Range<usize>
    where
        for<'x> T::Get<'x>: Ord + crate::AsColumnRef<T>,
    {
        let (start, end) = normalize_range_max(range, self.end_pos());
        // the iterator cannot leave its window, so neither can the search
        let end = end.min(self.end_pos());

        if start > self.pos {
            self.advance_to(start);
        }

        let mut checkpoint = self.clone();
        checkpoint.set_max(end);
        let range = checkpoint.sorted_scan_to_value(target);

        self.advance_to(range.start);

        range
    }

    fn sorted_scan_to_value<'t>(mut self, target: T::Get<'t>) -> Range<usize>
    where
        for<'x> T::Get<'x>: Ord,
    {
        let col = self.col.unwrap();
        let start = self.pos();
        let end = self.end_pos();

        let first_run = match self.next_run() {
            Some(r) => r,
            None => return start..start,
        };
        let si_start = self.get_slab();

        // the column's values and the caller's target have unrelated
        // borrow lifetimes; shorten both to compare
        match T::shorten(&first_run.value).cmp(&T::shorten(&target)) {
            Ordering::Equal => {
                assert!(start + first_run.count <= end);
                start..start + first_run.count
            }
            Ordering::Greater => start..start,
            Ordering::Less => {
                let (si_end, _) = col.find_slab(end - 1);
                // a window running past the column's end lands one past
                // the last slab; search only the slabs there are
                let si_end = si_end.min(self.slabs.len() - 1);

                // Binary search slabs si_start+1..=si_end by first element.
                let mut lo = si_start + 1;
                let mut hi = si_end + 1;
                let mut candidate = None;

                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let mut dec =
                        T::Encoding::<C>::slab_decoder(col.slab_data(mid), crate::sealed::Trusted);
                    let head = dec.next_run().unwrap();
                    match T::shorten(&head.value).cmp(&T::shorten(&target)) {
                        Ordering::Less => {
                            candidate = Some(mid);
                            lo = mid + 1;
                        }
                        // there is a possible optimization here where
                        // if equal we can call tail(previous_slab)
                        // but is tricky bc if it has 1 segment we may need to
                        // keep stepping back
                        Ordering::Greater | Ordering::Equal => hi = mid,
                    }
                }

                // `candidate` is the last slab whose first element < target.
                // The target (if present) is at the end of this slab.
                if let Some(i) = candidate {
                    let pos = col.slab_start(i);
                    self.advance_to(pos);
                };

                let mut pos = self.pos();
                while let Some(run) = self.next_run() {
                    match T::shorten(&run.value).cmp(&T::shorten(&target)) {
                        Ordering::Less => {
                            pos += run.count;
                        }
                        Ordering::Greater => return pos..pos,
                        Ordering::Equal => return pos..pos + run.count,
                    }
                }
                pos..pos
            }
        }
    }
}

// ── Column (B-tree indexed, pluggable WF + Idx) ─────────────────────────────
//
// Default `Idx` is `SlabBTree<WF::Weight>`.  Swap to `BitIndex<WF::Weight>`
// for a Fenwick-BIT backing.  `splice_inner` inlines the body of
// `ColumnEncoding::splice`'s default — that trait method is parameterised
// over the old BIT-backed Column (now deleted); this is the equivalent for
// the B-tree path, mutating via the `ColumnIndex` trait.

/// A typed column of RLE- or bool-encoded values with O(log S) random
/// access and in-place splice.
///
/// **Treat the public type as `Column<T>`.**  The `WF` (per-slab weight
/// strategy) and `Idx` (index backend) parameters are internal plumbing
/// with the right defaults; the traits behind them are sealed and may
/// change shape in any release.  `PrefixColumn` and `DeltaColumn` are the
/// supported ways to get non-default weights.
pub struct Column<
    T: ColumnValueRef,
    C: Codec = Leb128,
    WF: WeightFn<T, C> = LenWeight,
    Idx = SlabBTree<<WF as WeightFn<T, C>>::Weight>,
> where
    Idx: ColumnIndex<WF::Weight>,
{
    pub(crate) slabs: Vec<Slab<TailOf<T, C>>>,
    /// Per-slab aggregate index (B-tree by default, Fenwick BIT optional).
    pub(crate) index: Idx,
    pub(crate) total_len: usize,
    pub(crate) max_segments: usize,
    pub(crate) counter: usize,
    #[allow(clippy::type_complexity)]
    _phantom: PhantomData<fn() -> (T, C, WF)>,
}

impl<T, C, WF, Idx> Clone for Column<T, C, WF, Idx>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight> + Clone,
{
    fn clone(&self) -> Self {
        Self {
            slabs: self.slabs.clone(),
            index: self.index.clone(),
            total_len: self.total_len,
            max_segments: self.max_segments,
            counter: self.counter,
            _phantom: PhantomData,
        }
    }
}

impl<T, C, WF, Idx> std::fmt::Debug for Column<T, C, WF, Idx>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Column")
            .field("len", &self.total_len)
            .field("slabs", &self.slabs.len())
            .finish()
    }
}

impl<T, C, WF, Idx> Default for Column<T, C, WF, Idx>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight>,
{
    fn default() -> Self {
        Self::new()
    }
}

/// Call `f` for each gap between `splices`, with the source range to read
/// and the position in the retained column it belongs at.
///
/// Positions are the copied ranges' running length: the rows a gap brings
/// back land before the next copied range and do not move it.
pub(crate) fn for_each_gap(
    splices: &[Splice],
    src_len: usize,
    mut f: impl FnMut(usize, Range<usize>),
) {
    let mut end = 0;
    let mut at = 0;
    for sp in splices {
        if sp.pos > end {
            f(at, end..sp.pos);
        }
        end = sp.pos + sp.delete;
        at += sp.range.len();
    }
    if src_len > end {
        f(at, end..src_len);
    }
}

impl<T, C, WF, Idx> Column<T, C, WF, Idx>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight>,
{
    pub fn new() -> Self {
        Self::with_max_segments(DEFAULT_MAX_SEG)
    }

    pub fn with_max_segments(max_segments: usize) -> Self {
        // `load` splits slabs at `max_segments / 2` and `splice` asserts
        // `slab.segments <= max_segments`, so budgets below 2 produce
        // columns that panic on their next mutation.  Reject up front
        // (same policy as `RawColumn::with_max_segments`).
        assert!(max_segments >= 2, "max_segments must be at least 2");
        Self {
            slabs: Vec::new(),
            index: Idx::default(),
            total_len: 0,
            max_segments,
            counter: 0,
            _phantom: PhantomData,
        }
    }

    pub fn from_values(values: Vec<T>) -> Self {
        Self::from_values_with_max_segments(values, DEFAULT_MAX_SEG)
    }

    pub fn from_values_with_max_segments(values: Vec<T>, max_segments: usize) -> Self {
        let mut col = Self::with_max_segments(max_segments);
        col.splice_inner(0, 0, values.into_iter().map(|v| (v, 1)));
        col
    }

    pub fn load(data: &[u8]) -> Result<Self, PackError> {
        Self::load_iter(data, LoadOpts::new()).finalize()
    }

    /// Deserialize with options.  Supports:
    ///   * `with_length(n)` — validate the column has exactly `n` items.
    ///   * `with_fill(v)` — when data is empty and `length` is set, read
    ///     as `length` copies of `v` instead of an empty column.
    ///   * `with_max_segments(n)` — override the slab segment budget.
    pub fn load_with<'a, F>(data: &'a [u8], opts: LoadOpts<F>) -> Result<Self, PackError>
    where
        F: MaybeFill<T::Get<'a>>,
    {
        Self::load_iter(data, opts).finalize()
    }

    /// Load the column of exactly `n` items at the front of `data`, and
    /// return it with the number of bytes it took.
    ///
    /// For columns written back to back with no lengths between them.
    /// Errors if a run crosses the `n`th item, the data ends first, or
    /// the column's bytes do not load.
    pub fn load_exactly_n(n: usize, data: &[u8]) -> Result<(Self, usize), PackError> {
        Self::load_iter_exactly_n(n, data).finalize_counted()
    }

    /// The streaming form of [`load_exactly_n`](Self::load_exactly_n): see
    /// [`load_iter`](Self::load_iter).
    pub fn load_iter_exactly_n(n: usize, data: &[u8]) -> ColumnLoadIter<'_, T, C, WF, Idx> {
        ColumnLoadIter {
            iter: T::Encoding::<C>::load_iter_exactly_n(data, n, DEFAULT_MAX_SEG),
            fill: None,
            fill_emitted: false,
            length: Some(n),
            max_segments: DEFAULT_MAX_SEG,
            weights: Vec::new(),
            cur_weight: WF::Weight::default(),
            cur_emitted: 0,
            failed: false,
            _phantom: PhantomData,
        }
    }

    /// Streaming load: decode + validate the saved bytes run by run while
    /// the column's slabs build underneath (the loader's byte-copy
    /// mechanics), then [`finalize`](ColumnLoadIter::finalize) into the
    /// column.
    ///
    /// Pulling runs is optional — `load_iter(data, opts).finalize()` is a
    /// plain load — but consumers that need the data anyway (like an
    /// index builder) can walk the canonical runs during the same decode
    /// pass. A fill option on empty data emits one run and writes one
    /// slab.
    pub fn load_iter<'a, F>(data: &'a [u8], opts: LoadOpts<F>) -> ColumnLoadIter<'a, T, C, WF, Idx>
    where
        F: MaybeFill<T::Get<'a>>,
    {
        assert!(opts.max_segments >= 2, "max_segments must be at least 2");
        let fill = match (data.is_empty(), opts.length) {
            // a fill is one run, which holds at most `i64::MAX` items
            // (`Column::fill`); past that, the empty data loads as it is
            // and the length check rejects it
            (true, Some(len)) if len <= i64::MAX as usize => {
                opts.fill.fill_value().map(|value| (value, len))
            }
            _ => None,
        };
        ColumnLoadIter {
            iter: T::Encoding::<C>::load_iter(data, opts.max_segments),
            fill,
            fill_emitted: false,
            length: opts.length,
            max_segments: opts.max_segments,
            weights: Vec::new(),
            cur_weight: WF::Weight::default(),
            cur_emitted: 0,
            failed: false,
            _phantom: PhantomData,
        }
    }

    /// Build a column directly from pre-encoded slabs, skipping the
    /// decode/validate pass that `load` performs.
    ///
    /// Callers must guarantee each slab is well-formed with correct
    /// `len` / `segments` / `tail` metadata and `segments <= max_segments`
    /// (debug builds verify).  Used by the streaming encoders'
    /// `into_column` fast path.
    pub(crate) fn from_slabs(slabs: Vec<Slab<TailOf<T, C>>>, max_segments: usize) -> Self {
        #[cfg(debug_assertions)]
        for s in &slabs {
            let info = T::Encoding::<C>::validate_encoding(&s.data)
                .unwrap_or_else(|e| panic!("from_slabs: invalid slab encoding: {e}"));
            debug_assert_eq!(s.len, info.len, "from_slabs: slab len mismatch");
            debug_assert_eq!(
                s.segments, info.segments,
                "from_slabs: slab segments mismatch"
            );
            debug_assert!(s.segments <= max_segments);
        }
        let total_len: usize = slabs.iter().map(|s| s.len).sum();
        let index = if WF::CHECKS_TOTAL {
            let weights: Vec<WF::Weight> = slabs.iter().map(WF::compute).collect();
            if let Err(e) = WF::check_total(&weights, total_len) {
                panic!("from_slabs: {e}");
            }
            Idx::from_weights(weights)
        } else {
            Idx::from_weights(slabs.iter().map(WF::compute))
        };
        Self {
            slabs,
            index,
            total_len,
            max_segments,
            counter: 0,
            _phantom: PhantomData,
        }
    }

    /// Create a column of `len` copies of `value`.
    pub fn fill(len: usize, value: T::Get<'_>) -> Self {
        assert!(
            len <= i64::MAX as usize,
            "fill length {len} is not encodable"
        );
        if len == 0 {
            return Self::new();
        }
        let slab = T::Encoding::<C>::fill(len, value);
        let index = Idx::from_weights(std::iter::once(WF::compute(&slab)));
        Self {
            slabs: vec![slab],
            index,
            total_len: len,
            max_segments: DEFAULT_MAX_SEG,
            counter: 0,
            _phantom: PhantomData,
        }
    }

    pub fn len(&self) -> usize {
        self.total_len
    }

    pub fn is_empty(&self) -> bool {
        self.total_len == 0
    }

    pub fn slab_count(&self) -> usize {
        self.slabs.len()
    }

    pub fn get(&self, index: usize) -> Option<T::Get<'_>> {
        self.iter().nth(index)
    }

    /// Replace this column with a re-encoded version where every item has
    /// been transformed by `f`.
    ///
    /// Walks runs (not items) so a single `f` call covers a whole repeat
    /// run.  For nullable columns, `f` sees `None` for null entries.
    pub fn remap<F>(&mut self, f: F)
    where
        F: Fn(T) -> T,
    {
        let counter = self.counter;
        *self = T::Encoding::<C>::remap(self.iter(), self.max_segments, f);
        // a write like any other: iterators suspended before it can't
        // resume (the rebuilt column's count starts again at 0)
        self.counter = counter.wrapping_add(1);
    }

    /// Check the *structural* invariants of the slab vector and index —
    /// the things [`save`](Self::save) cannot catch, because it
    /// re-encodes canonically and so hides slab layout entirely:
    ///
    /// * no empty slab (they carry no weight but are not transparent to
    ///   sequential readers)
    /// * no slab over the segment budget
    /// * no adjacent pair that the merge policy should have coalesced —
    ///   i.e. one of them under `max_segments / 4` and the two fitting
    ///   in one slab
    /// * each slab's cached `len` / `segments` / `tail` agrees with a
    ///   fresh parse of its own bytes
    /// * `total_len` is the sum of the slab lengths, and the index has
    ///   one entry per slab with the matching weight
    ///
    /// Debug/test helper: O(items).
    #[doc(hidden)]
    pub fn check_invariants(&self)
    where
        WF::Weight: PartialEq + std::fmt::Debug,
    {
        let max = self.max_segments;
        let min = (max / 4).max(1);
        if self.total_len == 0 {
            // an empty column keeps one empty slab to land the next
            // splice in; more than that is a leak
            assert!(
                self.slabs.len() <= 1,
                "empty column holds {} slabs",
                self.slabs.len()
            );
            return;
        }
        for (i, slab) in self.slabs.iter().enumerate() {
            assert_ne!(slab.len, 0, "slab {i} of {} is empty", self.slabs.len());
            assert!(
                slab.segments <= max || slab.segments == 1,
                "slab {i} has {} segments, over the budget of {max} \
                 (only a single oversize value may exceed it)",
                slab.segments
            );
            let info = T::Encoding::<C>::validate_encoding(&slab.data)
                .unwrap_or_else(|e| panic!("slab {i} does not parse: {e}"));
            assert_eq!(info.len, slab.len, "slab {i} cached len");
            assert_eq!(info.segments, slab.segments, "slab {i} cached segments");
        }
        for i in 1..self.slabs.len() {
            let (a, b) = (self.slabs[i - 1].segments, self.slabs[i].segments);
            assert!(
                !((a < min || b < min) && a + b <= max),
                "slabs {} and {i} ({a} and {b} segments) should have been merged \
                 (min {min}, max {max})",
                i - 1
            );
        }
        assert_eq!(
            self.total_len,
            self.slabs.iter().map(|s| s.len).sum::<usize>(),
            "total_len"
        );
        assert_eq!(self.index.len(), self.slabs.len(), "index length");
        let mut before = 0usize;
        for (i, slab) in self.slabs.iter().enumerate() {
            assert_eq!(
                self.index.items_before(i),
                before,
                "index items_before({i})"
            );
            before += slab.len;
        }
    }

    /// Validate that the canonical encoding is well-formed.
    pub fn validate_encoding(&self) -> Result<(), PackError> {
        let bytes = self.save();
        T::Encoding::<C>::validate_encoding(&bytes)?;
        Ok(())
    }

    pub fn save(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.save_to(&mut out);
        out
    }

    pub fn save_to(&self, out: &mut Vec<u8>) -> Range<usize> {
        let start = out.len();
        if let Some(first) = self.slabs.first() {
            out.extend_from_slice(&first.data);
            let mut tail = first.tail;
            let mut segments = first.segments;
            let mut buf = Vec::new();
            for s in &self.slabs[1..] {
                let (new_seg, new_tail) =
                    T::Encoding::<C>::do_merge(out, tail, segments, s, &mut buf);
                segments = new_seg;
                tail = new_tail;
                buf.clear();
            }
        }
        start..out.len()
    }

    /// [`save_to`](Self::save_to) with every value mapped through `f`, for
    /// little more than the cost of a plain save.
    ///
    /// `f` must be one-to-one and keep nulls null: otherwise the output
    /// isn't canonical and [`load`](Self::load) can reject it.
    pub fn save_to_and_remap<F>(&self, out: &mut Vec<u8>, f: F) -> Range<usize>
    where
        T: RleValue,
        F: Fn(T) -> T,
    {
        let start = out.len();
        let saved = self.save();
        out.reserve(saved.len());
        let mut rest = saved.as_slice();
        while let Some((header, count)) = C::read_signed(rest) {
            let copy = if count == 0 {
                header + C::unsigned_len(&rest[header..]).unwrap_or(0)
            } else {
                header
            };
            out.extend_from_slice(&rest[..copy]);
            rest = &rest[copy..];
            let values = if count > 0 { 1 } else { count.unsigned_abs() };
            for _ in 0..values {
                let (len, value) = T::unpack::<C>(rest);
                T::pack::<C>(f(T::to_owned(value)).as_column_ref(), out);
                rest = &rest[len..];
            }
        }
        start..out.len()
    }

    pub fn iter(&self) -> Iter<'_, T, C> {
        self.iter_range(0..self.total_len)
    }

    /// Iterator over items in `range`, clamped to the column's length.
    /// O(log S) seek via the index, O(1) per item after.
    pub fn iter_range(&self, range: Range<usize>) -> Iter<'_, T, C> {
        let start = range.start.min(self.total_len);
        let end = range.end.min(self.total_len).max(start);
        // Even an empty range must leave the iterator *positioned* at
        // `start` (decoder and slab state valid): windows are routinely
        // re-extended later via `set_max`/`shift`, and an unpositioned
        // iterator would yield nothing from `next` and violate
        // `advance_to_slab`'s forward invariant from `nth`. Only a
        // start at/past the end of the data — where there is nothing
        // to sit on — takes the unpositioned shortcut.
        if start >= self.total_len || self.slabs.is_empty() {
            return Iter {
                slabs: &self.slabs,
                col: Some(self),
                slab_idx: self.slabs.len(),
                decoder: T::Encoding::<C>::slab_decoder(&[], crate::sealed::Trusted),
                items_left: 0,
                slab_remaining: 0,
                pos: start,
                counter: self.counter,
            };
        }
        let (si, offset) = self.index.find_slab(start);
        let mut decoder =
            T::Encoding::<C>::slab_decoder(&self.slabs[si].data, crate::sealed::Trusted);
        if offset > 0 {
            decoder.nth(offset - 1);
        }
        Iter {
            slabs: &self.slabs,
            col: Some(self),
            slab_idx: si,
            decoder,
            items_left: end - start,
            slab_remaining: self.slabs[si].len - offset,
            pos: start,
            counter: self.counter,
        }
    }

    /// Collect all values into a Vec.
    pub fn to_vec(&self) -> Vec<T::Get<'_>> {
        self.iter().collect()
    }

    /// Returns `true` if the column is empty or every item equals `value`.
    pub fn is_only(&self, value: T::Get<'_>) -> bool {
        self.total_len == 0
            || self.slabs.iter().all(|s| {
                if s.len == 0 {
                    return true;
                }
                let mut dec = T::Encoding::<C>::slab_decoder(&s.data, crate::sealed::Trusted);
                match dec.next_run() {
                    Some(run) => {
                        run.count == s.len && T::eq(run.value, value) && dec.next_run().is_none()
                    }
                    None => true,
                }
            })
    }

    /// Serialize, unless all values equal `value` — in which case
    /// return an empty range (and write nothing to `out`).
    pub fn save_to_unless(&self, out: &mut Vec<u8>, value: T::Get<'_>) -> Range<usize> {
        if self.is_only(value) {
            out.len()..out.len()
        } else {
            self.save_to(out)
        }
    }

    pub fn slab_lens(&self) -> Vec<usize> {
        self.slabs.iter().map(|s| s.len).collect()
    }

    pub fn slab_segments(&self) -> Vec<usize> {
        self.slabs.iter().map(|s| s.segments).collect()
    }

    pub fn dump_slabs(&self) {
        let mut offset = 0;
        for (i, s) in self.slabs.iter().enumerate() {
            let mut dec = T::Encoding::<C>::slab_decoder(&s.data, crate::sealed::Trusted);
            let first = dec.next_run();
            let last = T::Encoding::<C>::last_run(s);
            log!(
                "  slab[{i}]: offset={offset} len={} segments={} first={:?} last={:?}",
                s.len,
                s.segments,
                first,
                last
            );
            offset += s.len;
        }
    }

    /// Sum of slab lengths over `0..si`.  O(log S) via the index — used by
    /// `scope_to_value`'s slab binary search.
    fn slab_start(&self, si: usize) -> usize {
        self.index.items_before(si)
    }

    /// Narrow a range to the contiguous run of items matching `value`.
    ///
    /// Assumes values within `range` are sorted.  If they aren't, the
    /// result is unspecified — a wrong or empty range may be returned —
    /// but never a panic, memory unsafety, or column corruption.
    ///
    /// Returns the sub-range of `range` where every item equals `value`,
    /// or an empty range at the appropriate insertion point if `value` is
    /// not present.
    pub fn scope_to_value<V: AsColumnRef<T>>(
        &self,
        value: V,
        range: impl std::ops::RangeBounds<usize>,
    ) -> Range<usize>
    where
        for<'x> T::Get<'x>: Ord,
    {
        let (start, end) = normalize_range_max(range, self.total_len);
        let target = value.as_column_ref();
        self.iter_range(start..end).sorted_scan_to_value(target)
    }

    // ── Mutations ───────────────────────────────────────────────────────

    pub fn insert(&mut self, index: usize, value: impl AsColumnRef<T>) {
        self.splice_inner(index, 0, [(value, 1)]);
    }

    pub fn remove(&mut self, index: usize) {
        if index < self.total_len {
            self.splice_inner::<T, _>(index, 1, std::iter::empty());
        }
    }

    /// Remove `n` items starting at `index` — same arguments as
    /// [`splice`](Self::splice)`(index, n, [])`, without the typed
    /// empty-iterator dance.
    ///
    /// # Panics
    ///
    /// Panics if `index + n` exceeds the column length (matching
    /// `splice`'s contract).
    pub fn remove_n(&mut self, index: usize, n: usize) {
        if n > 0 {
            self.splice_inner::<T, _>(index, n, std::iter::empty());
        }
    }

    pub fn push(&mut self, value: impl AsColumnRef<T>) {
        let len = self.total_len;
        self.splice_inner(len, 0, [(value, 1)]);
    }

    pub fn clear(&mut self) {
        let len = self.total_len;
        if len > 0 {
            self.splice_inner::<T, _>(0, len, std::iter::empty());
        }
    }

    pub fn truncate(&mut self, len: usize) {
        if len < self.total_len {
            self.splice_inner::<T, _>(len, self.total_len - len, std::iter::empty());
        }
    }

    pub fn splice<V, I>(&mut self, index: usize, del: usize, values: I)
    where
        V: AsColumnRef<T>,
        I: IntoIterator<Item = V>,
    {
        self.splice_inner(index, del, values.into_iter().map(|v| (v, 1)));
    }

    /// Splice [`Run`]s in — the run-aware fast path for bulk uniform data.
    /// Accepts `Run<T::Get<'_>>` straight from a column iterator, or runs of
    /// any other insertable form.
    pub fn splice_runs<V, I>(&mut self, index: usize, del: usize, runs: I)
    where
        V: AsColumnRef<T>,
        I: IntoIterator<Item = Run<V>>,
    {
        self.splice_inner(index, del, runs.into_iter().map(|r| (r.value, r.count)));
    }

    /// Splice `ranges` of `src` into `self` at `index`, deleting `del`
    /// rows — equivalent to
    /// `splice_runs(index, del, src.iter().runs().ranges(ranges))`.
    /// Takes `src` by value so the implementation may invert: swap the
    /// columns, delete the gaps (reusing `src`'s slabs without
    /// decoding), and splice the old `self` back around them.  The
    /// choice is unobservable — both paths yield identical values and
    /// `save()` bytes.
    ///
    /// Ranges must be ascending and non-overlapping (touching is fine)
    /// and are clamped to `src`'s length.
    pub fn copy_ranges<I>(&mut self, src: Self, splices: I)
    where
        I: IntoIterator<Item = Splice>,
        for<'b> T::Get<'b>: AsColumnRef<T>,
    {
        let splices = normalize_splices(splices, src.len(), self.len());
        if splices.is_empty() {
            return;
        }
        let strategy = self.copy_strategy_for(&src, &splices);
        self.copy_splices_with(src, &splices, strategy);
    }

    /// [`copy_ranges`](Self::copy_ranges) with the strategy pinned;
    /// `splices` must already be normalized.
    pub(crate) fn copy_splices_with(
        &mut self,
        mut src: Self,
        splices: &[Splice],
        strategy: CopyStrategy,
    ) where
        for<'b> T::Get<'b>: AsColumnRef<T>,
    {
        use crate::shift::Shiftable;
        match strategy {
            CopyStrategy::Direct => {
                // Two forward passes that never restart. The source
                // ranges ascend and never overlap, so one iterator covers
                // them; the splice positions ascend in the original
                // coordinates a cursor seeks in, so one cursor covers
                // those, and the ones landing in a slab share its rebuild.
                let mut runs = src.iter().runs();
                let mut e = self.edit();
                for sp in splices {
                    runs.shift(sp.range.clone());
                    e.seek(sp.pos).delete(sp.delete).insert_runs(&mut runs);
                }
                e.finish();
            }
            CopyStrategy::Take => self.swap_contents(&mut src),
            CopyStrategy::Invert => {
                // keep src's slabs: swap, drop the gaps (interior slabs
                // undecoded), then splice the old column's kept
                // segments in between the retained groups (deleted old
                // rows simply never come back)
                let old_len = self.len();
                self.swap_contents(&mut src);
                let ranges: Vec<Range<usize>> = splices.iter().map(|sp| sp.range.clone()).collect();
                self.retain_ranges(&ranges);
                let mut runs = src.iter().runs();
                let mut e = self.edit();
                for_each_gap(splices, old_len, |at, gap| {
                    runs.shift(gap);
                    e.seek(at).insert_runs(&mut runs);
                });
                e.finish();
            }
        }
    }

    /// `splices` must be normalized.
    pub(crate) fn copy_strategy_for(&self, src: &Self, splices: &[Splice]) -> CopyStrategy {
        if src.slabs.len() >= INVERT_MIN_SLABS {
            let ranges: Vec<Range<usize>> = splices.iter().map(|sp| sp.range.clone()).collect();
            return self.copy_strategy(src, &ranges, splices.len());
        }
        // Moving a large source in keeps its slab layout, which made later
        // edits slower than re-encoding it; only small sources are moved.
        let takes_all = self.is_empty() && matches!(splices, [sp] if sp.range == (0..src.len()));
        if takes_all && self.max_segments == src.max_segments {
            CopyStrategy::Take
        } else {
            CopyStrategy::Direct
        }
    }

    /// Decide direct vs inverted for [`copy_ranges`](Self::copy_ranges)
    /// from stored per-slab item/segment counts — O(slabs), no data
    /// decoded.
    pub(crate) fn copy_strategy(
        &self,
        src: &Self,
        ranges: &[Range<usize>],
        points: usize,
    ) -> CopyStrategy {
        // Inverting keeps src's slabs, built under src's segment
        // budget — only sound when the budgets match.
        if self.max_segments != src.max_segments || src.slabs.len() < INVERT_MIN_SLABS {
            return CopyStrategy::Direct;
        }

        let mut item_prefix = Vec::with_capacity(src.slabs.len() + 1);
        let mut seg_prefix = Vec::with_capacity(src.slabs.len() + 1);
        item_prefix.push(0usize);
        seg_prefix.push(0usize);
        for s in &src.slabs {
            item_prefix.push(item_prefix.last().unwrap() + s.len);
            seg_prefix.push(seg_prefix.last().unwrap() + s.segments);
        }
        let slab_of = |row: usize| item_prefix.partition_point(|&p| p <= row) - 1;

        // Segments the direct path would decode + re-encode.
        let mut retained_segs = 0usize;
        for r in ranges {
            // a splice that only deletes copies nothing
            if r.is_empty() {
                continue;
            }
            let sa = slab_of(r.start);
            let sb = slab_of(r.end - 1);
            if sa == sb {
                retained_segs += src.slabs[sa].segments;
            } else {
                retained_segs += src.slabs[sa].segments
                    + src.slabs[sb].segments
                    + (seg_prefix[sb] - seg_prefix[sa + 1]);
            }
        }

        // Direct-path work also cuts a seam in self per insertion
        // point.
        let direct_cost = retained_segs + points * 2 * self.max_segments;

        // Inverted-path work: re-encode all of self, boundary segments
        // per gap seam and per insertion point, O(slabs) bookkeeping.
        let dest_segs: usize = self.slabs.iter().map(|s| s.segments).sum();
        let seam_segs = (ranges.len() + points) * 2 * self.max_segments;
        let invert_cost = dest_segs + seam_segs + src.slabs.len();

        if direct_cost > COPY_INVERT_FACTOR * invert_cost {
            CopyStrategy::Invert
        } else {
            CopyStrategy::Direct
        }
    }

    /// Single-point [`copy_ranges`](Self::copy_ranges) with a deletion
    /// count and the strategy pinned — kept for the strategy-agreement
    /// tests, which exercise `del`.
    #[cfg(test)]
    pub(crate) fn copy_ranges_with(
        &mut self,
        index: usize,
        del: usize,
        mut src: Self,
        ranges: Vec<Range<usize>>,
        strategy: CopyStrategy,
    ) where
        for<'b> T::Get<'b>: AsColumnRef<T>,
    {
        // `index + del` could overflow
        assert!(
            index <= self.len() && del <= self.len() - index,
            "splice range out of bounds"
        );
        match strategy {
            CopyStrategy::Direct => {
                use crate::shift::Shiftable;
                self.splice_runs(index, del, src.iter().runs().ranges(ranges));
            }
            CopyStrategy::Invert | CopyStrategy::Take => {
                let old_len = self.len();
                self.swap_contents(&mut src);
                self.retain_ranges(&ranges);
                let retained = self.len();
                if index > 0 {
                    self.splice_runs(0, 0, src.iter_range(0..index).runs());
                }
                if index + del < old_len {
                    self.splice_runs(
                        index + retained,
                        0,
                        src.iter_range(index + del..old_len).runs(),
                    );
                }
            }
        }
    }

    /// Keep only the rows in `ranges` (normalized), deleting the gaps
    /// back-to-front; interior slabs of a gap drop without decoding.
    pub(crate) fn retain_ranges(&mut self, ranges: &[Range<usize>]) {
        let mut end = self.len();
        for r in ranges.iter().rev() {
            if r.end < end {
                self.remove_n(r.end, end - r.end);
            }
            end = r.start;
        }
        if end > 0 {
            self.remove_n(0, end);
        }
    }

    /// Swap contents with `other`, keeping this column's segment budget
    /// and bumping the counter past both so suspended iterators of
    /// either column can't resume against the swapped data.
    pub(crate) fn swap_contents(&mut self, other: &mut Self) {
        let counter = self.counter.max(other.counter) + 1;
        std::mem::swap(self, other);
        std::mem::swap(&mut self.max_segments, &mut other.max_segments);
        self.counter = counter;
    }

    /// Returns the affected slab range (post-merge), mirroring
    /// `Column::splice_inner`.
    ///
    /// Each iterator item is `(value, count)` — pass `count = 1` for a single
    /// value, or a larger count to insert a run of identical values in bulk.
    /// The one write path: every mutation goes through the edit cursor.
    pub(crate) fn splice_inner<V, I>(&mut self, index: usize, del: usize, values: I)
    where
        V: AsColumnRef<T>,
        I: IntoIterator<Item = (V, usize)>,
    {
        // `index + del` could overflow
        assert!(
            index <= self.total_len && del <= self.total_len - index,
            "splice range out of bounds"
        );
        let mut e = self.edit_at(index);
        e.delete(del);
        for (v, n) in values {
            e.insert_run(v, n);
        }
        e.finish();
    }

    fn try_merge(&mut self, index_a: usize, index_b: usize) -> bool {
        let max = self.max_segments;
        // clamped so that even at tiny max_segments a slab emptied by a
        // deletion (0 segments) always merges away
        let min = (self.max_segments / 4).max(1);
        if let Some(a) = self.slabs.get(index_a).map(|s| s.segments) {
            if let Some(b) = self.slabs.get(index_b).map(|s| s.segments) {
                if (a < min || b < min) && a + b <= max {
                    let slab_b = self.slabs.remove(index_b);
                    T::Encoding::<C>::merge_slabs(&mut self.slabs[index_a], slab_b);
                    return true;
                }
            }
        }
        false
    }

    pub(crate) fn try_merge_range(&mut self, range: Range<usize>) -> Range<usize> {
        try_merge_range_skeleton(range, |a, b| self.try_merge(a, b))
    }
}

// ── Value-range queries (B-tree + SlabAgg weight only) ─────────────────────

impl<T, C, WF> Column<T, C, WF, SlabBTree<SlabAgg>>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C, Weight = SlabAgg>,
{
    /// Iterator over `(slab_idx, items_before_slab)` for slabs whose
    /// prefix-sum range covers `target`.  Passes through to
    /// `SlabBTree::find_by_value` on the inner index.
    pub fn find_by_value(&self, target: i64) -> FindByValue<'_> {
        self.index.find_by_value(target)
    }

    /// Iterator over `(slab_idx, items_before_slab)` for slabs whose
    /// prefix-sum range overlaps `[lo, hi]`.
    pub fn find_by_value_range(&self, lo: i64, hi: i64) -> FindByValueRange<'_> {
        self.index.find_by_value_range(lo, hi)
    }
}

// ── ColumnLoadIter ──────────────────────────────────────────────────────────

/// A loaded column and the number of bytes it was read from.
pub type Counted<T> = (T, usize);

/// Streaming column load — see [`Column::load_iter`].
///
/// Yields the input's runs while the slabs build underneath. The input
/// must be canonical — non-canonical structure (adjacent mergeable runs,
/// count-0 runs, count-1 repeats) is a load error — so consumers get the
/// "adjacent runs never carry equal values" contract by construction.
/// All methods return `Result` — the bytes are untrusted.
pub struct ColumnLoadIter<
    'a,
    T,
    C = Leb128,
    WF = LenWeight,
    Idx = SlabBTree<<WF as WeightFn<T, C>>::Weight>,
> where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
{
    iter: <T::Encoding<C> as ColumnEncoding>::LoadIter<'a>,
    /// engaged when the data was absent and the load options carried a
    /// fill: emit one run, write one slab
    fill: Option<(T::Get<'a>, usize)>,
    fill_emitted: bool,
    length: Option<usize>,
    max_segments: usize,
    /// per-slab weights accumulated as runs stream past — only when
    /// `WF::ACCUMULATES`, sparing `finalize` the `WF::compute` re-decode
    weights: Vec<WF::Weight>,
    /// weight of the slab currently being cut
    cur_weight: WF::Weight,
    /// items already attributed to the slab currently being cut
    cur_emitted: usize,
    /// an error ended the load: the runs after it don't make a column
    failed: bool,
    _phantom: PhantomData<(WF, Idx)>,
}

impl<'a, T, C, WF, Idx> ColumnLoadIter<'a, T, C, WF, Idx>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight>,
{
    /// The next canonical run, or `None` at end of input. A fill emits
    /// its entire contents as one run. An error ends the load: later calls,
    /// and [`finalize`](Self::finalize), return [`PackError::BadFormat`].
    pub fn try_next_run(&mut self) -> Result<Option<Run<T::Get<'a>>>, PackError> {
        if self.failed {
            return Err(PackError::BadFormat);
        }
        let r = self.next_run_inner();
        self.failed = r.is_err();
        r
    }

    fn next_run_inner(&mut self) -> Result<Option<Run<T::Get<'a>>>, PackError> {
        use crate::encoding::LoadIterApi;
        if let Some((value, len)) = self.fill {
            if self.fill_emitted || len == 0 {
                return Ok(None);
            }
            self.fill_emitted = true;
            return Ok(Some(Run { count: len, value }));
        }
        let run = self.iter.try_next_run()?;
        if WF::ACCUMULATES {
            if let Some(run) = &run {
                self.attribute(run.count, run.value)?;
            }
        }
        Ok(run)
    }

    /// Attribute a pulled run's items to the current slab's weight.
    /// Every run is exactly one wire segment (canonical input is
    /// enforced by the loader), so a run never spans a slab boundary —
    /// if this run's segment completed a slab, the cut landed at the
    /// run's end and the weight closes with it.
    fn attribute(&mut self, count: usize, value: T::Get<'a>) -> Result<(), PackError> {
        use crate::encoding::LoadIterApi;
        WF::accumulate_run(&mut self.cur_weight, count, value)?;
        self.cur_emitted += count;
        if self.weights.len() < self.iter.slabs_completed() {
            debug_assert_eq!(
                self.cur_emitted,
                self.iter.completed_slab_len(self.weights.len())
            );
            self.weights.push(std::mem::take(&mut self.cur_weight));
            self.cur_emitted = 0;
        }
        Ok(())
    }

    /// Drain and validate whatever was not pulled, apply the length check
    /// from the load options, and return the finished column.
    pub fn finalize(self) -> Result<Column<T, C, WF, Idx>, PackError> {
        Ok(self.finalize_counted()?.0)
    }

    /// [`finalize`](Self::finalize), also returning the number of bytes
    /// read.
    pub fn finalize_counted(self) -> Result<Counted<Column<T, C, WF, Idx>>, PackError> {
        self.finalize_with(|_| Ok(()))
    }

    /// Like [`finalize_counted`](Self::finalize_counted), but runs
    /// `check` over every slab's weight (in column order) *before* any
    /// weight enters the index — so callers can validate aggregates (e.g.
    /// delta domain bounds) before they reach the index's merge
    /// arithmetic.
    pub(crate) fn finalize_with(
        mut self,
        mut check: impl FnMut(&WF::Weight) -> Result<(), PackError>,
    ) -> Result<Counted<Column<T, C, WF, Idx>>, PackError> {
        use crate::encoding::LoadIterApi;
        if self.failed {
            return Err(PackError::BadFormat);
        }
        if let Some((value, len)) = self.fill {
            // the fill's one slab is `len` copies of `value`: its weight
            // gets the checks a loaded slab's does
            if WF::ACCUMULATES && len > 0 {
                let mut w = WF::Weight::default();
                WF::accumulate_run(&mut w, len, value)?;
                check(&w)?;
            }
            if len == 0 {
                return Ok((Column::with_max_segments(self.max_segments), 0));
            }
            let mut col = Column::fill(len, value);
            // `fill` makes one slab of at most two segments, within any
            // budget `load_iter` accepts
            col.max_segments = self.max_segments;
            return Ok((col, 0));
        }
        if WF::ACCUMULATES {
            // `iter.finalize()` below drains and validates whatever is
            // left, but its fast discard loop never materializes runs —
            // accumulating weights need every run to pass through
            // `attribute`, so eat the tail here first (the finalize
            // below then only flushes the last slab)
            while self.next_run_inner()?.is_some() {}
        }
        let (slabs, read) = self.iter.finalize_counted()?;
        let total_len: usize = slabs.iter().map(|s| s.len).sum();
        if let Some(expected) = self.length {
            if total_len != expected {
                return Err(PackError::InvalidLength(total_len, expected));
            }
        }
        let weights: Vec<WF::Weight> = if WF::ACCUMULATES {
            let mut weights = self.weights;
            // the final slab is only cut by `finalize` itself; whatever is
            // not yet attributed to a closed slab belongs to it
            if weights.len() < slabs.len() {
                weights.push(self.cur_weight);
            }
            debug_assert_eq!(weights.len(), slabs.len());
            weights
        } else {
            slabs.iter().map(WF::compute).collect()
        };
        for w in &weights {
            check(w)?;
        }
        if WF::CHECKS_TOTAL {
            WF::check_total(&weights, total_len)?;
        }
        let index = Idx::from_weights(weights);
        Ok((
            Column {
                slabs,
                index,
                total_len,
                max_segments: self.max_segments,
                counter: 0,
                _phantom: PhantomData,
            },
            read,
        ))
    }
}

impl<'a, T, C, WF, Idx> crate::encoding::RunSrc<'a, T> for ColumnLoadIter<'a, T, C, WF, Idx>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight>,
{
    fn try_next_run(&mut self) -> Result<Option<Run<T::Get<'a>>>, PackError> {
        ColumnLoadIter::try_next_run(self)
    }
}

// ── Trait impls ─────────────────────────────────────────────────────────────

impl<T: ColumnValueRef> FromIterator<T> for Column<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self::from_values(iter.into_iter().collect())
    }
}

impl<V, T, C, WF, Idx> Extend<V> for Column<T, C, WF, Idx>
where
    V: AsColumnRef<T>,
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight>,
{
    fn extend<I: IntoIterator<Item = V>>(&mut self, iter: I) {
        let len = self.total_len;
        self.splice_inner(len, 0, iter.into_iter().map(|v| (v, 1)));
    }
}

impl<T, C, WF, Idx> Column<T, C, WF, Idx>
where
    T: ColumnValueRef,
    C: Codec,
    WF: WeightFn<T, C>,
    Idx: ColumnIndex<WF::Weight>,
{
    /// Open a forward-only read/write cursor at the start of the column.
    ///
    /// ```ignore
    /// col.edit()
    ///     .seek(10).delete(2).insert(value)
    ///     .seek(100).replace(|n| n + 1)
    ///     .finish();
    /// ```
    pub fn edit(&mut self) -> Edit<'_, T, C, WF, Idx> {
        Edit::new(self, 0)
    }

    /// [`edit`](Self::edit) starting at original position `at`.
    pub fn edit_at(&mut self, at: usize) -> Edit<'_, T, C, WF, Idx> {
        Edit::new(self, at)
    }
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::column::Column;
    use crate::index::BitIndex;

    fn parity_column<T>(values: Vec<T>)
    where
        T: ColumnValueRef + Clone + PartialEq + std::fmt::Debug + AsColumnRef<T>,
        for<'a> T::Get<'a>: PartialEq + std::fmt::Debug,
    {
        let base: Column<T> = Column::from_values(values.clone());
        let v2: Column<T> = Column::from_values(values.clone());
        assert_eq!(v2.len(), base.len());
        assert_eq!(v2.slab_count(), base.slab_count());
        assert_eq!(v2.save(), base.save());
        for i in 0..values.len() {
            assert_eq!(v2.get(i), base.get(i), "get({i})");
        }
    }

    #[test]
    fn parity_empty() {
        let base: Column<u64> = Column::new();
        let v2: Column<u64> = Column::new();
        assert_eq!(v2.len(), base.len());
        assert_eq!(v2.save(), base.save());
    }

    #[test]
    fn parity_u64_sequential() {
        parity_column((0u64..50).collect());
    }

    #[test]
    fn parity_u64_duplicates() {
        parity_column(vec![42u64; 100]);
    }

    #[test]
    fn parity_u64_large() {
        parity_column((0u64..5_000).collect());
    }

    #[test]
    fn parity_splice_roundtrip() {
        let mut base: Column<u64> = Column::from_values((0u64..20).collect());
        let mut v2: Column<u64> = Column::from_values((0u64..20).collect());

        base.splice(5, 3, [100u64, 200, 300, 400]);
        v2.splice(5, 3, [100u64, 200, 300, 400]);
        assert_eq!(v2.len(), base.len());
        assert_eq!(v2.save(), base.save());
        for i in 0..base.len() {
            assert_eq!(v2.get(i), base.get(i));
        }

        base.insert(0, 999u64);
        v2.insert(0, 999u64);
        for i in 0..base.len() {
            assert_eq!(v2.get(i), base.get(i));
        }

        base.remove(10);
        v2.remove(10);
        for i in 0..base.len() {
            assert_eq!(v2.get(i), base.get(i));
        }
    }

    #[test]
    fn parity_load_save() {
        let col: Column<u64> = Column::from_values((0u64..100).collect());
        let bytes = col.save();
        let v2: Column<u64> = Column::load(&bytes).unwrap();
        assert_eq!(v2.len(), col.len());
        assert_eq!(v2.save(), bytes);
    }

    #[test]
    fn parity_with_bit_index() {
        // Column backed by BitIndex — same semantics, different guts.
        let base: Column<u64> = Column::from_values((0u64..100).collect());
        let v2: Column<u64, Leb128, LenWeight, BitIndex<usize>> =
            Column::from_values((0u64..100).collect());
        assert_eq!(v2.len(), base.len());
        assert_eq!(v2.save(), base.save());
        for i in 0..base.len() {
            assert_eq!(v2.get(i), base.get(i));
        }
    }

    #[test]
    fn fuzz_parity() {
        use rand::{RngExt, SeedableRng};

        let mut rng = rand::rngs::SmallRng::seed_from_u64(0xFEEDFACE);
        let init: Vec<u64> = (0..40).map(|_| rng.random_range(0..1000)).collect();
        let mut base: Column<u64> = Column::from_values(init.clone());
        let mut v2: Column<u64> = Column::from_values(init);

        for step in 0..400 {
            let op = rng.random_range(0..3);
            let len = base.len();
            match op {
                0 => {
                    let at = rng.random_range(0..=len);
                    let v = rng.random_range(0..1000);
                    base.insert(at, v);
                    v2.insert(at, v);
                }
                1 if len > 0 => {
                    let at = rng.random_range(0..len);
                    base.remove(at);
                    v2.remove(at);
                }
                _ if len > 0 => {
                    let at = rng.random_range(0..len);
                    let del = rng.random_range(1..=(len - at).min(4));
                    let count = rng.random_range(1..=4);
                    let new: Vec<u64> = (0..count).map(|_| rng.random_range(0..1000)).collect();
                    base.splice(at, del, new.clone());
                    v2.splice(at, del, new);
                }
                _ => {}
            }
            assert_eq!(v2.len(), base.len(), "len mismatch at step {step}");
            if !base.is_empty() {
                for probe in [0, base.len() / 2, base.len() - 1] {
                    assert_eq!(v2.get(probe), base.get(probe), "step={step} probe={probe}");
                }
            }
        }

        assert_eq!(v2.save(), base.save());
    }

    #[test]
    fn column_u32_rejects_u64_overflow() {
        let col = Column::<u64>::from_values(vec![u32::MAX as u64 + 1]);
        let bytes = col.save();
        let result = Column::<u32>::load(&bytes);
        assert!(
            result.is_err(),
            "Column<u32> should reject u64 value > u32::MAX"
        );
    }

    #[test]
    fn column_u32_accepts_max_u32() {
        let col = Column::<u64>::from_values(vec![u32::MAX as u64]);
        let bytes = col.save();
        let loaded = Column::<u32>::load(&bytes);
        assert!(loaded.is_ok(), "Column<u32> should accept u32::MAX");
        assert_eq!(loaded.unwrap().get(0), Some(u32::MAX));
    }

    /// Pull up to `pulled` runs of `bytes` through `load_iter`, then
    /// `finalize`. If a run failed, every later call fails too, and so
    /// does `load`. Otherwise `finalize` gives what `load` does, to the
    /// byte.
    fn check_errors_are_final<T, WF>(
        bytes: &[u8],
        pulled: usize,
    ) -> Result<(), proptest::test_runner::TestCaseError>
    where
        T: ColumnValueRef,
        WF: WeightFn<T, crate::Leb128>,
    {
        use proptest::{prop_assert, prop_assert_eq};
        let loaded = Column::<T, crate::Leb128, WF>::load(bytes)
            .ok()
            .map(|c| c.save());
        let mut it = Column::<T, crate::Leb128, WF>::load_iter(bytes, LoadOpts::new());
        for _ in 0..pulled {
            match it.try_next_run() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {
                    prop_assert!(matches!(it.try_next_run(), Err(PackError::BadFormat)));
                    prop_assert!(matches!(it.try_next_run(), Err(PackError::BadFormat)));
                    prop_assert!(it.finalize().is_err());
                    prop_assert!(loaded.is_none());
                    return Ok(());
                }
            }
        }
        prop_assert_eq!(it.finalize().ok().map(|c| c.save()), loaded);
        Ok(())
    }

    // `try_next_run` returned an error for a bad run, but the loader had
    // already moved past it, so a caller could go on pulling runs and
    // `finalize` a wrong column: a delta run whose sum left `i64` was in
    // the slabs but not the index, and a non-canonical run's bytes were
    // copied into a slab without being counted.

    proptest::proptest! {
        /// Columns saved one after another (so that the runs where they
        /// meet may not be canonical), of values at the ends of `i64` and
        /// small ones, loaded as `i64`, `u64` and delta columns: an error
        /// pulling a run ends the load, and a load without one gives the
        /// column `load` does.
        #[test]
        fn load_iter_errors_are_final(
            parts in proptest::collection::vec(
                proptest::collection::vec(
                    proptest::sample::select(vec![0i64, 3, 5, -1, i64::MAX, i64::MIN]),
                    1..4,
                ),
                1..4,
            ),
            pulled in 0usize..8,
        ) {
            use crate::delta::indexed::IndexedDeltaWeightFn;
            let bytes: Vec<u8> = parts
                .iter()
                .flat_map(|part| Column::<i64>::from_values(part.clone()).save())
                .collect();
            check_errors_are_final::<i64, LenWeight>(&bytes, pulled)?;
            check_errors_are_final::<u64, LenWeight>(&bytes, pulled)?;
            check_errors_are_final::<i64, IndexedDeltaWeightFn>(&bytes, pulled)?;
        }
    }

    /// Check a filled load of empty data with the length `len`: of the
    /// length when one run can hold it, `InvalidLength(0, len)` past that,
    /// and never a panic.
    #[cfg(target_pointer_width = "64")]
    fn check_filled_load(
        name: &str,
        len: usize,
        load: impl FnOnce() -> Result<usize, PackError>,
    ) -> Result<(), proptest::test_runner::TestCaseError> {
        let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(load))
            .map_err(|_| proptest::test_runner::TestCaseError::fail(format!("{name}: panicked")))?;
        match got {
            Ok(n) => proptest::prop_assert!(len <= i64::MAX as usize && n == len, "{name}: {n}"),
            Err(PackError::InvalidLength(0, n)) => {
                proptest::prop_assert!(len > i64::MAX as usize && n == len, "{name}: {n}")
            }
            Err(e) => proptest::prop_assert!(false, "{name}: {e}"),
        }
        Ok(())
    }

    // A filled load of empty data builds one run of the fill, which holds
    // at most `i64::MAX` items, and `Column::fill` asserted that, so a
    // longer length panicked. The length isn't always the caller's own:
    // automerge loads its op columns with the length of the id column it
    // loaded first.

    #[cfg(target_pointer_width = "64")]
    proptest::proptest! {
        /// A filled load of empty data, with lengths around `i64::MAX` and
        /// up to `usize::MAX`, gives a column of that length when one run
        /// can hold it, and `InvalidLength` past that: for plain, nullable,
        /// bool, prefix and delta columns.
        #[test]
        fn a_filled_load_holds_one_run(
            len in proptest::sample::select(vec![
                0usize,
                1,
                5,
                i64::MAX as usize - 1,
                i64::MAX as usize,
                i64::MAX as usize + 1,
                (i64::MAX as usize) * 2,
                usize::MAX,
            ]),
            fill in proptest::option::of(0u64..10),
            flag in proptest::prelude::any::<bool>(),
        ) {
            let opts = || LoadOpts::new().with_length(len);
            check_filled_load("Column<Option<u64>>", len, || {
                Column::<Option<u64>>::load_with(&[], opts().with_fill(fill)).map(|c| c.len())
            })?;
            check_filled_load("Column<u64>", len, || {
                Column::<u64>::load_with(&[], opts().with_fill(fill.unwrap_or(7))).map(|c| c.len())
            })?;
            check_filled_load("Column<bool>", len, || {
                Column::<bool>::load_with(&[], opts().with_fill(flag)).map(|c| c.len())
            })?;
            check_filled_load("PrefixColumn<bool>", len, || {
                crate::PrefixColumn::<bool>::load_with(&[], opts().with_fill(flag)).map(|c| c.len())
            })?;
            check_filled_load("DeltaColumn<i64>", len, || {
                crate::DeltaColumn::<i64>::load_with(&[], opts().with_fill(0i64)).map(|c| c.len())
            })?;
            if len > 0 && len <= i64::MAX as usize {
                let col = Column::<Option<u64>>::load_with(&[], opts().with_fill(fill)).unwrap();
                proptest::prop_assert_eq!(col.get(len - 1), Some(fill));
            }
        }
    }

    // A filled load built its column with `Column::fill`, which takes the
    // default segment budget, whatever `with_max_segments` asked for.

    proptest::proptest! {
        /// A filled load of empty data keeps the load's segment budget:
        /// after the same splice, its slabs match those of the same values
        /// loaded from bytes with that budget, for nullable, bool and
        /// prefix columns.
        #[test]
        fn a_filled_load_keeps_the_segment_budget(
            len in 1usize..40,
            max_seg in 2usize..9,
            fill in proptest::option::of(0u64..4),
            flag in proptest::prelude::any::<bool>(),
            at in proptest::prelude::any::<proptest::sample::Index>(),
            inserted in proptest::collection::vec(proptest::option::of(0u64..4), 0..200),
        ) {
            use proptest::prop_assert_eq;
            let opts = || LoadOpts::new().with_length(len).with_max_segments(max_seg);
            let at = at.index(len + 1);

            let mut filled = Column::<Option<u64>>::load_with(&[], opts().with_fill(fill)).unwrap();
            let bytes = Column::<Option<u64>>::from_values(vec![fill; len]).save();
            let mut loaded = Column::<Option<u64>>::load_with(&bytes, opts()).unwrap();
            prop_assert_eq!(filled.max_segments, max_seg);
            filled.splice(at, 0, inserted.iter().copied());
            loaded.splice(at, 0, inserted.iter().copied());
            prop_assert_eq!(filled.slab_segments(), loaded.slab_segments());

            let flags: Vec<bool> = inserted.iter().map(|v| v.is_some()).collect();
            let mut filled = Column::<bool>::load_with(&[], opts().with_fill(flag)).unwrap();
            let bytes = Column::<bool>::from_values(vec![flag; len]).save();
            let mut loaded = Column::<bool>::load_with(&bytes, opts()).unwrap();
            prop_assert_eq!(filled.max_segments, max_seg);
            filled.splice(at, 0, flags.iter().copied());
            loaded.splice(at, 0, flags.iter().copied());
            prop_assert_eq!(filled.slab_segments(), loaded.slab_segments());

            let mut filled =
                crate::PrefixColumn::<bool>::load_with(&[], opts().with_fill(flag)).unwrap();
            let mut loaded = crate::PrefixColumn::<bool>::load_with(&bytes, opts()).unwrap();
            filled.splice(at, 0, flags.iter().copied());
            loaded.splice(at, 0, flags.iter().copied());
            prop_assert_eq!(filled.values().slab_segments(), loaded.values().slab_segments());
        }
    }

    /// A range of positions as a pair of bounds, of any kind.
    pub(crate) type Bounds = (std::ops::Bound<usize>, std::ops::Bound<usize>);

    /// Bounds of every kind: unbounded, or included or excluded at a
    /// position below `near`, or at the end of `usize`.
    pub(crate) fn bounds(near: usize) -> impl proptest::strategy::Strategy<Value = Bounds> {
        use proptest::strategy::{Just, Strategy};
        use std::ops::Bound;
        let at = move || proptest::prop_oneof![0..near, (0usize..2).prop_map(|k| usize::MAX - k)];
        let bound = move || {
            proptest::prop_oneof![
                Just(Bound::Unbounded),
                at().prop_map(Bound::Included),
                at().prop_map(Bound::Excluded),
            ]
        };
        (bound(), bound())
    }

    /// The positions `bounds` holds below `end`, worked out without
    /// arithmetic that can overflow. Empty, it starts where the bounds
    /// start (a reversed `5..2` is `5..5`), or at `end` if that comes
    /// first.
    pub(crate) fn positions_below(bounds: &Bounds, end: usize) -> std::ops::Range<usize> {
        use std::ops::Bound;
        let start = match bounds.0 {
            Bound::Unbounded => 0,
            Bound::Included(n) => n as u128,
            Bound::Excluded(n) => n as u128 + 1,
        };
        let stop = match bounds.1 {
            Bound::Unbounded => end as u128,
            Bound::Included(n) => n as u128 + 1,
            Bound::Excluded(n) => n as u128,
        };
        let start = start.min(end as u128);
        let stop = stop.min(end as u128).max(start);
        start as usize..stop as usize
    }

    // `seek_to_value` binary-searched slabs up to the one holding the
    // window's last row. For a window running past the column's end (by
    // its range, or an earlier `set_max`) that was one past the last
    // slab, and a target above the values reached read it and panicked.
    // And `normalize_range_max` read an excluded start `n` as `n - 1`,
    // underflowing at 0, and overflowed on an inclusive end at
    // `usize::MAX`.

    proptest::proptest! {
        /// On sorted columns of many slabs or one, empty ones included,
        /// `seek_to_value` over bounds of every kind, in a window that may
        /// run past the column's end, returns the items equal to the
        /// target within the range (or where it would go) and moves the
        /// iterator to their start, as a model over the values does. So
        /// does `Column::scope_to_value`.
        #[test]
        fn seek_to_value_matches_a_model(
            steps in proptest::collection::vec(0u64..3, 0..120),
            max_seg in proptest::sample::select(vec![2usize, 4, 64]),
            target in 0u64..60,
            range in bounds(160),
            window in proptest::option::of(0usize..160),
        ) {
            use proptest::prop_assert_eq;
            // sorted, with repeats
            let values: Vec<u64> = steps
                .iter()
                .scan(0u64, |v, &s| {
                    *v += s;
                    Some(*v)
                })
                .collect();
            let len = values.len();
            let col = Column::<u64>::from_values_with_max_segments(values.clone(), max_seg);
            let mut it = col.iter();
            if let Some(w) = window {
                it.set_max(w);
            }
            let got = it.seek_to_value(target, range);
            // the search stays in the window, and in the column
            let window_end = window.unwrap_or(len).min(len);
            let within = positions_below(&range, window_end);
            if !within.is_empty() {
                let (start, end) = (within.start, within.end);
                let lo = start + values[start..end].partition_point(|&v| v < target);
                let hi = start + values[start..end].partition_point(|&v| v <= target);
                prop_assert_eq!(got.clone(), lo..hi, "{:?}", range);
                prop_assert_eq!(it.pos(), lo);
            } else {
                proptest::prop_assert!(got.is_empty(), "{:?}", got);
            }

            let within = positions_below(&range, len);
            let want = if within.is_empty() {
                None
            } else {
                let (start, end) = (within.start, within.end);
                let lo = start + values[start..end].partition_point(|&v| v < target);
                let hi = start + values[start..end].partition_point(|&v| v <= target);
                Some(lo..hi)
            };
            let got = col.scope_to_value(target, range);
            match want {
                Some(want) => prop_assert_eq!(got, want, "{:?}", range),
                None => proptest::prop_assert!(got.is_empty(), "{:?} in {:?}", got, range),
            }
        }
    }

    #[derive(Clone, Debug)]
    enum Write {
        Push(u64),
        Splice(usize, usize, Vec<u64>),
        Truncate(usize),
        Remap(u64),
        /// not a write: suspend an iterator `n` items in
        Suspend(usize),
    }

    fn write() -> impl proptest::strategy::Strategy<Value = Write> {
        use proptest::strategy::Strategy;
        proptest::prop_oneof![
            (0u64..5).prop_map(Write::Push),
            (
                0usize..20,
                0usize..3,
                proptest::collection::vec(0u64..5, 1..3)
            )
                .prop_map(|(at, del, vals)| Write::Splice(at, del, vals)),
            (0usize..20).prop_map(Write::Truncate),
            (1u64..5).prop_map(Write::Remap),
            (0usize..20).prop_map(Write::Suspend),
        ]
    }

    // `remap` rebuilt the column, starting its write count again at 0, so
    // a state suspended before earlier writes could match the count again
    // and resume over values it never described.

    proptest::proptest! {
        /// Over writes of every kind, `remap` among them, an iterator
        /// state resumes exactly when the column hasn't been written since
        /// it was suspended, and then reads the column from where it was.
        #[test]
        fn a_suspended_state_resumes_only_without_writes_since(
            values in proptest::collection::vec(0u64..5, 0..20),
            steps in proptest::collection::vec(write(), 0..12),
        ) {
            use proptest::{prop_assert, prop_assert_eq};
            let mut col = Column::<u64>::from_values(values.clone());
            let mut values = values;
            // states, with the writes made before each and its position
            let mut states = vec![];
            let mut writes = 0usize;
            for step in &steps {
                match step {
                    Write::Push(v) => {
                        col.push(*v);
                        values.push(*v);
                        writes += 1;
                    }
                    Write::Splice(at, del, vals) => {
                        let at = (*at).min(values.len());
                        let del = (*del).min(values.len() - at);
                        col.splice(at, del, vals.iter().copied());
                        values.splice(at..at + del, vals.iter().copied());
                        writes += 1;
                    }
                    // only a truncate that removes something is a write
                    Write::Truncate(n) if *n < values.len() => {
                        col.truncate(*n);
                        values.truncate(*n);
                        writes += 1;
                    }
                    Write::Truncate(_) => continue,
                    Write::Remap(k) => {
                        col.remap(|v| v + k);
                        values.iter_mut().for_each(|v| *v += k);
                        writes += 1;
                    }
                    Write::Suspend(n) => {
                        let n = (*n).min(values.len());
                        let mut it = col.iter();
                        it.advance_by(n);
                        states.push((it.suspend(), writes, n));
                    }
                }
                for (state, at, pos) in &states {
                    let resumed = state.try_resume(&col);
                    prop_assert_eq!(resumed.is_ok(), *at == writes, "{:?}", steps);
                    if let Ok(it) = resumed {
                        prop_assert_eq!(it.pos(), *pos);
                        prop_assert!(it.eq(values[*pos..].iter().copied()), "{:?}", steps);
                    }
                }
            }
        }
    }

    /// `values` saved and loaded, so that columns loaded alike share an
    /// edit count.
    pub(crate) fn loaded(values: &[u64], max_seg: usize) -> Column<u64> {
        let bytes = Column::<u64>::from_values(values.to_vec()).save();
        Column::<u64>::load_with(&bytes, LoadOpts::new().with_max_segments(max_seg)).unwrap()
    }

    // `IterState::try_resume` checked a state's edit count and slab count
    // and took the rest on trust, so a state from another column loaded
    // alike resumed at a position that didn't fit it: debug builds
    // panicked, and release builds gave an iterator past its end.

    proptest::proptest! {
        /// A state suspended from one column resumes on another loaded
        /// alike exactly when its slab and the offset in it put it at its
        /// position there, or it is past the last slab and at or past the
        /// end. Resumed, it reads that column from its position, to its
        /// window's end. It always resumes on its own column.
        #[test]
        fn a_state_resumes_where_it_fits(
            a in proptest::collection::vec(0u64..3, 0..40),
            b in proptest::collection::vec(0u64..3, 0..40),
            max_seg in proptest::sample::select(vec![2usize, 4]),
            n in 0usize..45,
            window in proptest::option::of(0usize..60),
        ) {
            use proptest::{prop_assert, prop_assert_eq};
            let (col_a, col_b) = (loaded(&a, max_seg), loaded(&b, max_seg));
            let mut it = col_a.iter();
            if let Some(w) = window {
                it.set_max(w);
            }
            it.advance_by(n);
            let state = it.suspend();
            let end = it.end_pos();

            for (col, values) in [(&col_a, &a), (&col_b, &b)] {
                let fits = state.num_slabs == col.slabs.len()
                    && if state.slab_idx >= col.slabs.len() {
                        state.pos >= col.len()
                    } else {
                        state.slab_consumed <= col.slabs[state.slab_idx].len
                            && col.index.items_before(state.slab_idx) + state.slab_consumed
                                == state.pos
                    };
                let resumed = state.try_resume(col);
                prop_assert_eq!(resumed.is_ok(), fits, "{:?} on {:?}", (state.slab_idx, state.slab_consumed, state.pos), values);
                if let Ok(it) = resumed {
                    prop_assert_eq!(it.pos(), state.pos);
                    let to = end.min(values.len()).max(state.pos.min(values.len()));
                    let from = state.pos.min(to);
                    prop_assert!(it.eq(values[from..to].iter().copied()), "{:?}", (state.slab_idx, state.slab_consumed, state.pos));
                }
            }
            prop_assert!(state.try_resume(&col_a).is_ok());
        }
    }

    // `iter_range` over a reversed range (`4..2`) left a delta or prefix
    // column's iterator at the range's end rather than its start, so
    // extending the window yielded items before the start.

    proptest::proptest! {
        /// `iter_range` over any range, reversed or past the end included,
        /// yields the items in it and sits at its start (clamped to the
        /// column), with its window ending at the range's end, or its
        /// start if that comes later. Extended with `set_max`, it goes on
        /// from there. So it is for plain, delta and prefix columns, and a
        /// prefix column's running totals count from the column's start.
        #[test]
        fn iter_range_matches_a_model(
            values in proptest::collection::vec(0u64..20, 0..40),
            max_seg in proptest::sample::select(vec![2usize, 4, 64]),
            start in 0usize..50,
            end in 0usize..50,
            extend in 0usize..50,
        ) {
            use proptest::{prop_assert, prop_assert_eq};
            let len = values.len();
            let from = start.min(len);
            let to = end.min(len).max(from);
            let then = extend.min(len).max(from);

            let col = Column::<u64>::from_values_with_max_segments(values.clone(), max_seg);
            let mut delta = crate::DeltaColumn::<u64>::with_max_segments(max_seg);
            delta.splice(0, 0, values.iter().copied());
            let mut prefix = crate::PrefixColumn::<u64>::with_max_segments(max_seg);
            prefix.splice(0, 0, values.iter().copied());

            let it = col.iter_range(start..end);
            prop_assert_eq!((it.pos(), it.end_pos()), (from, to));
            prop_assert!(it.eq(values[from..to].iter().copied()));
            let it = delta.iter_range(start..end);
            prop_assert_eq!((it.pos(), it.end_pos()), (from, to));
            prop_assert!(it.eq(values[from..to].iter().copied()));
            let it = prefix.iter_range(start..end);
            prop_assert_eq!((it.pos(), it.end_pos()), (from, to));
            prop_assert!(it.map(|v| v.value).eq(values[from..to].iter().copied()));

            let mut it = col.iter_range(start..end);
            it.set_max(extend);
            prop_assert!(it.eq(values[from..then].iter().copied()));
            let mut it = delta.iter_range(start..end);
            it.set_max(extend);
            prop_assert!(it.eq(values[from..then].iter().copied()));
            let mut it = prefix.iter_range(start..end);
            it.set_max(extend);
            let totals = values
                .iter()
                .scan(0u128, |sum, &v| {
                    *sum += v as u128;
                    Some(*sum)
                })
                .collect::<Vec<_>>();
            prop_assert!(it.map(|v| v.total()).eq(totals[from..then].iter().copied()));
        }
    }

    // The run iterators override `seek_to`, and didn't check its direction:
    // a backwards `seek_to` returned the run at the current position
    // rather than `None`, as `Shiftable::seek_to` documents.

    proptest::proptest! {
        /// Seeks on `Iter::runs` and `DeltaIter::runs` to any position: one
        /// behind the iterator is `None` and doesn't move it. One ahead
        /// returns the run from that position (its items equal for a plain
        /// column, following its delta for a delta column), and leaves the
        /// iterator at the run's end. Past the column it is `None`.
        #[test]
        fn run_seeks_match_a_model(
            values in proptest::collection::vec(0u64..3, 0..40),
            max_seg in proptest::sample::select(vec![2usize, 4, 64]),
            seeks in proptest::collection::vec(0usize..45, 0..10),
        ) {
            use crate::Shiftable;
            use proptest::{prop_assert, prop_assert_eq};
            let len = values.len();
            let col = Column::<u64>::from_values_with_max_segments(values.clone(), max_seg);
            let delta = crate::DeltaColumn::<u64>::with_max_segments(max_seg);
            let mut delta = delta;
            delta.splice(0, 0, values.iter().copied());
            let mut runs = col.iter().runs();
            let mut delta_runs = delta.iter().runs();
            for &at in &seeks {
                let (before, delta_before) = (runs.get_pos(), delta_runs.get_pos());
                let run = runs.seek_to(at);
                let delta_run = delta_runs.seek_to(at);
                if at < before {
                    prop_assert!(run.is_none(), "{} from {}", at, before);
                    prop_assert_eq!(runs.get_pos(), before);
                } else if let Some(run) = run {
                    prop_assert!(run.count > 0 && at + run.count <= len);
                    prop_assert!(values[at..at + run.count].iter().all(|&v| v == run.value));
                    prop_assert_eq!(runs.get_pos(), at + run.count);
                } else {
                    prop_assert!(at >= len, "nothing at {} of {}", at, len);
                }
                if at < delta_before {
                    prop_assert!(delta_run.is_none(), "{} from {}", at, delta_before);
                    prop_assert_eq!(delta_runs.get_pos(), delta_before);
                } else if let Some(run) = delta_run {
                    prop_assert!(run.count > 0 && at + run.count <= len);
                    let before = if at == 0 { 0 } else { values[at - 1] as i64 };
                    prop_assert_eq!(run.prefix, before);
                    let delta = run.delta.unwrap();
                    for (k, &v) in values[at..at + run.count].iter().enumerate() {
                        prop_assert_eq!(v as i64, before + (k as i64 + 1) * delta);
                    }
                    prop_assert_eq!(delta_runs.get_pos(), at + run.count);
                } else {
                    prop_assert!(at >= len, "nothing at {} of {}", at, len);
                }
            }
        }
    }

    /// Run `f`, returning its panic's message as `Err`.
    fn caught<R>(f: impl FnOnce() -> R + std::panic::UnwindSafe) -> Result<R, String> {
        std::panic::catch_unwind(f).map_err(|e| {
            e.downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| e.downcast_ref::<String>().cloned())
                .unwrap_or_default()
        })
    }

    /// A small amount, or one near `usize::MAX`.
    fn small_or_near_usize_max() -> impl proptest::strategy::Strategy<Value = usize> {
        use proptest::strategy::Strategy;
        proptest::prop_oneof![0usize..25, (0usize..3).prop_map(|k| usize::MAX - k)]
    }

    // Splices checked `index + del <= len`, which could overflow: with
    // `del` near `usize::MAX` it wrapped in release builds, so the check
    // passed and the splice deleted the rest of the column. Debug builds
    // panicked on the add.

    proptest::proptest! {
        /// `Column::splice` and `remove_n`, `DeltaColumn::splice`,
        /// `PrefixColumn::splice`, and both columns' `copy_ranges` (in
        /// each strategy), at indices and
        /// deletions up to `usize::MAX`, panic with their out-of-bounds
        /// message exactly when the range runs past the column, and
        /// otherwise splice as a `Vec` does.
        #[test]
        fn splices_check_their_bounds(
            values in proptest::collection::vec(0u64..5, 0..20),
            index in small_or_near_usize_max(),
            del in small_or_near_usize_max(),
            insert in proptest::collection::vec(0u64..5, 0..3),
        ) {
            use proptest::prop_assert_eq;
            use std::panic::AssertUnwindSafe;
            let len = values.len();
            let fits = index <= len && del <= len - index;
            let model = |insert: &[u64]| {
                let mut want = values.clone();
                want.splice(index..index + del, insert.iter().copied());
                want
            };
            let out = |msg: &str| Err(msg.to_string());

            let mut col = Column::<u64>::from_values(values.clone());
            let got = caught(AssertUnwindSafe(|| {
                col.splice(index, del, insert.iter().copied());
                col.to_vec()
            }));
            let want = if fits { Ok(model(&insert)) } else { out("splice range out of bounds") };
            prop_assert_eq!(got, want.clone(), "splice");

            let mut col = Column::<u64>::from_values(values.clone());
            let got = caught(AssertUnwindSafe(|| {
                col.remove_n(index, del);
                col.to_vec()
            }));
            // removing nothing is a no-op, even past the end
            let removed = if del == 0 {
                Ok(values.clone())
            } else if fits {
                Ok(model(&[]))
            } else {
                out("splice range out of bounds")
            };
            prop_assert_eq!(got, removed, "remove_n");

            let mut delta = crate::DeltaColumn::<u64>::from_values(values.clone());
            let got = caught(AssertUnwindSafe(|| {
                delta.splice(index, del, insert.iter().copied());
                delta.to_vec()
            }));
            prop_assert_eq!(got, want.clone(), "delta");

            let mut prefix = crate::PrefixColumn::<u64>::from_values(values.clone());
            let got = caught(AssertUnwindSafe(|| {
                prefix.splice(index, del, insert.iter().copied());
                prefix.iter().map(|v| v.value).collect::<Vec<_>>()
            }));
            prop_assert_eq!(got, want.clone(), "prefix");

            let mut col = Column::<u64>::from_values(values.clone());
            let src = Column::<u64>::from_values(insert.clone());
            let got = caught(AssertUnwindSafe(|| {
                let splice = crate::Splice { pos: index, delete: del, range: 0..insert.len() };
                col.copy_ranges(src, [splice]);
                col.to_vec()
            }));
            let want = if fits { Ok(model(&insert)) } else { out("splice out of bounds") };
            prop_assert_eq!(got, want.clone(), "copy_ranges");

            let mut delta = crate::DeltaColumn::<u64>::from_values(values.clone());
            let src = crate::DeltaColumn::<u64>::from_values(insert.clone());
            let got = caught(AssertUnwindSafe(|| {
                let splice = crate::Splice { pos: index, delete: del, range: 0..insert.len() };
                delta.copy_ranges(src, [splice]);
                delta.to_vec()
            }));
            prop_assert_eq!(got, want.clone(), "delta copy_ranges");

            // each strategy, as `copy_ranges` picks one
            let want = if fits { Ok(model(&insert)) } else { out("splice range out of bounds") };
            for strategy in [CopyStrategy::Direct, CopyStrategy::Invert] {
                let mut col = Column::<u64>::from_values(values.clone());
                let src = Column::<u64>::from_values(insert.clone());
                let got = caught(AssertUnwindSafe(|| {
                    col.copy_ranges_with(index, del, src, std::iter::once(0..insert.len()).collect(), strategy);
                    col.to_vec()
                }));
                prop_assert_eq!(got, want.clone(), "copy_ranges_with {:?}", strategy);
                let mut delta = crate::DeltaColumn::<u64>::from_values(values.clone());
                let src = crate::DeltaColumn::<u64>::from_values(insert.clone());
                let got = caught(AssertUnwindSafe(|| {
                    delta.copy_ranges_with(index, del, src, std::iter::once(0..insert.len()).collect(), strategy);
                    delta.to_vec()
                }));
                prop_assert_eq!(got, want.clone(), "delta copy_ranges_with {:?}", strategy);
            }

        }
    }

    // `Unshift` holds the next item as a lookahead, so its inner iterator
    // sits one item further on. `shift` to a range starting at the
    // lookahead's own item asked the inner iterator to go back, and
    // panicked.

    #[derive(Clone, Copy, Debug)]
    enum UnshiftStep {
        Next,
        Nth(usize),
        /// a range starting `k` items after the lookahead (or the inner
        /// position, with no lookahead), `len` long
        Shift(usize, usize),
    }

    fn unshift_step() -> impl proptest::strategy::Strategy<Value = UnshiftStep> {
        use proptest::strategy::Strategy;
        proptest::prop_oneof![
            proptest::strategy::Just(UnshiftStep::Next),
            (0usize..4).prop_map(UnshiftStep::Nth),
            (0usize..3, 0usize..6).prop_map(|(k, n)| UnshiftStep::Shift(k, n)),
        ]
    }

    proptest::proptest! {
        /// Over `next`, `nth` and `shift`, to ranges starting at the
        /// lookahead or after it, an `Unshift` over a plain, delta or prefix
        /// iterator peeks and yields what a model does. Shifting to a range
        /// at the lookahead keeps it, hidden while the range is empty: a
        /// later range starting there shows it again.
        #[test]
        fn unshift_matches_a_model(
            values in proptest::collection::vec(0u64..5, 0..30),
            max_seg in proptest::sample::select(vec![2usize, 4, 64]),
            steps in proptest::collection::vec(unshift_step(), 0..10),
        ) {
            use crate::Shiftable;
            use proptest::prop_assert_eq;
            let len = values.len();
            let col = Column::<u64>::from_values_with_max_segments(values.clone(), max_seg);
            let mut delta = crate::DeltaColumn::<u64>::with_max_segments(max_seg);
            delta.splice(0, 0, values.iter().copied());
            let mut prefix = crate::PrefixColumn::<u64>::with_max_segments(max_seg);
            prefix.splice(0, 0, values.iter().copied());
            let mut plain = col.iter().unshift();
            let mut deltas = delta.iter().unshift();
            let mut prefixes = prefix.iter().unshift();

            // the model: the inner iterator's position and window end, and
            // the lookahead's position
            let (mut pos, mut max) = (0usize, len);
            // the inner iterator's `nth(n)`, as `iter_steps_match_a_model`
            let nth = |n: usize, pos: &mut usize, max: &mut usize| -> Option<usize> {
                let end = (*max).min(len);
                match pos.checked_add(n).filter(|&at| at < end) {
                    Some(at) => {
                        *pos = at + 1;
                        Some(at)
                    }
                    None => {
                        (*pos, *max) = (end.max(*pos), end.max(*pos));
                        None
                    }
                }
            };
            let mut ahead = nth(0, &mut pos, &mut max);
            // an empty shift at the lookahead hides it
            let mut hidden = false;
            for step in &steps {
                match *step {
                    UnshiftStep::Next | UnshiftStep::Nth(_) => {
                        let n = match *step {
                            UnshiftStep::Nth(n) => n,
                            _ => 0,
                        };
                        // item `n` from the lookahead, then the next one ahead
                        let want = if hidden {
                            None
                        } else if n == 0 {
                            let at = ahead;
                            ahead = nth(0, &mut pos, &mut max);
                            at.map(|at| values[at])
                        } else {
                            let at = nth(n - 1, &mut pos, &mut max);
                            ahead = nth(0, &mut pos, &mut max);
                            at.map(|at| values[at])
                        };
                        let take = |it: &mut dyn Iterator<Item = u64>| if n == 0 { it.next() } else { it.nth(n) };
                        prop_assert_eq!(take(&mut plain), want, "{:?}", steps);
                        prop_assert_eq!(take(&mut deltas), want, "delta {:?}", steps);
                        let got = if n == 0 { prefixes.next() } else { prefixes.nth(n) };
                        prop_assert_eq!(got.map(|v| v.value), want, "prefix {:?}", steps);
                    }
                    UnshiftStep::Shift(k, n) => {
                        let start = ahead.unwrap_or(pos) + k;
                        let range = start..start + n;
                        if ahead == Some(start) {
                            // the lookahead's own item: kept, and hidden while
                            // the range is empty
                            max = range.end.max(pos);
                            hidden = range.is_empty();
                        } else {
                            // `shift_next`: the window, then `nth`
                            hidden = false;
                            max = range.end.max(pos);
                            ahead = nth(start - pos, &mut pos, &mut max);
                        }
                        plain.shift(range.clone());
                        deltas.shift(range.clone());
                        prefixes.shift(range);
                    }
                }
                let want = ahead.filter(|_| !hidden).map(|at| values[at]);
                prop_assert_eq!(plain.peek().copied(), want, "{:?}", steps);
                prop_assert_eq!(deltas.peek().copied(), want, "delta {:?}", steps);
                prop_assert_eq!(prefixes.peek().map(|v| v.value), want, "prefix {:?}", steps);
            }
            // a hidden lookahead ends iteration
            let rest: Vec<u64> = if hidden {
                vec![]
            } else {
                ahead.into_iter().chain(pos..max.min(len)).map(|at| values[at]).collect()
            };
            prop_assert_eq!(plain.collect::<Vec<_>>(), rest.clone());
            prop_assert_eq!(deltas.collect::<Vec<_>>(), rest.clone());
            prop_assert_eq!(prefixes.map(|v| v.value).collect::<Vec<_>>(), rest);
        }
    }

    // A filled load took a shortcut, `Column::fill`, past the checks a
    // load makes of each slab's weight: a delta column filled with deltas
    // whose sums leave `i64` panicked or held values outside its domain,
    // and a prefix column's sums wrapped.

    #[cfg(target_pointer_width = "64")]
    proptest::proptest! {
        /// A filled load of empty data loads exactly when the same run,
        /// saved as data, loads, and then holds the same values at its
        /// ends and the same total: for delta columns of `i64`, `u64` and
        /// `u32` filled with deltas near the ends of `i64`, and prefix
        /// columns of `u32` and `u64` filled with values near their ends.
        #[test]
        fn a_filled_load_checks_its_weight_as_loaded_data(
            len in proptest::sample::select(vec![1usize, 2, 3, 5, 1 << 33, 1 << 40, i64::MAX as usize]),
            delta in proptest::sample::select(vec![0i64, 1, 2, -1, 1 << 31, 1 << 62, i64::MAX, i64::MIN]),
            value in proptest::sample::select(vec![0u64, 1, u32::MAX as u64, u64::MAX / 2, u64::MAX]),
        ) {
            use proptest::prop_assert_eq;
            let opts = || LoadOpts::new().with_length(len);
            let run = Column::<i64>::fill(len, delta).save();
            macro_rules! same_as_data {
                ($t:ty) => {{
                    let filled = crate::DeltaColumn::<$t>::load_with(&[], opts().with_fill(delta));
                    let loaded = crate::DeltaColumn::<$t>::load(&run);
                    let ends = |c: &crate::DeltaColumn<$t>| (c.len(), c.get(0), c.get(len - 1));
                    prop_assert_eq!(
                        filled.as_ref().map(ends).ok(),
                        loaded.as_ref().map(ends).ok(),
                        "{} filled with {} x {}",
                        stringify!($t),
                        len,
                        delta
                    );
                }};
            }
            same_as_data!(i64);
            same_as_data!(u64);
            same_as_data!(u32);

            let v32 = value.min(u32::MAX as u64) as u32;
            let filled = crate::PrefixColumn::<u32>::load_with(&[], opts().with_fill(v32));
            let loaded = crate::PrefixColumn::<u32>::load(&Column::<u32>::fill(len, v32).save());
            let total = |c: &crate::PrefixColumn<u32>| (c.len(), c.get_total(len - 1));
            prop_assert_eq!(filled.as_ref().map(total).ok(), loaded.as_ref().map(total).ok(), "u32 {} x {}", len, v32);
            let filled = crate::PrefixColumn::<u64>::load_with(&[], opts().with_fill(value));
            let loaded = crate::PrefixColumn::<u64>::load(&Column::<u64>::fill(len, value).save());
            let total = |c: &crate::PrefixColumn<u64>| (c.len(), c.get_total(len - 1));
            prop_assert_eq!(filled.as_ref().map(total).ok(), loaded.as_ref().map(total).ok(), "u64 {} x {}", len, value);
        }
    }

    #[derive(Clone, Debug)]
    enum IterStep {
        Next,
        Nth(usize),
        SetMax(usize),
        Shift(usize, usize),
        SeekTo(usize),
        AdvanceTo(usize),
    }

    fn iter_step() -> impl proptest::strategy::Strategy<Value = IterStep> {
        use proptest::strategy::Strategy;
        // positions near the ends of the columns, and far past them
        let at = || proptest::prop_oneof![0usize..80, (0usize..3).prop_map(|k| usize::MAX - k)];
        proptest::prop_oneof![
            proptest::strategy::Just(IterStep::Next),
            at().prop_map(IterStep::Nth),
            at().prop_map(IterStep::SetMax),
            (at(), at()).prop_map(|(a, b)| IterStep::Shift(a, b)),
            at().prop_map(IterStep::SeekTo),
            at().prop_map(IterStep::AdvanceTo),
        ]
    }

    /// Take `step` with `it`, returning whether it yielded an item.
    fn take_step<I: crate::Shiftable>(it: &mut I, step: &IterStep) -> bool {
        match *step {
            IterStep::Next => it.next().is_some(),
            IterStep::Nth(n) => it.nth(n).is_some(),
            IterStep::SetMax(m) => {
                it.set_max(m);
                false
            }
            IterStep::Shift(a, b) => {
                it.shift(a..b);
                false
            }
            IterStep::AdvanceTo(at) => {
                it.advance_to(at);
                false
            }
            IterStep::SeekTo(at) => it.seek_to(at).is_some(),
        }
    }

    /// [`take_step`], but through `$it`'s inherent `shift` and `advance_to`
    /// where it has its own, rather than [`crate::Shiftable`]'s.
    macro_rules! inherent_step {
        ($it:expr, $step:expr) => {
            match *$step {
                IterStep::Shift(a, b) => {
                    $it.shift(a..b);
                    false
                }
                IterStep::AdvanceTo(at) => {
                    $it.advance_to(at);
                    false
                }
                _ => take_step(&mut $it, $step),
            }
        };
    }

    // A column iterator's window can run past the column's end
    // (`set_max`). `nth` to an item past the data returned `None` but
    // left `pos()` at that item, a position the column doesn't have.

    proptest::proptest! {
        /// Over steps of `next`, `nth`, `set_max`, `shift`, `seek_to` and
        /// `advance_to`, with amounts near the columns' ends and up to
        /// `usize::MAX`, a column iterator yields what a model over the
        /// values does, and stays within the column. So do a bool
        /// column's, and the delta and prefix iterators over the same
        /// values. `shift` and `advance_to` go through the plain, delta and
        /// prefix iterators' own methods, and the bool one's `Shiftable`'s;
        /// both move only forwards. Each one's `len()` is
        /// the number of items it will yield, and a default iterator
        /// behaves as an empty column's.
        #[test]
        fn iter_steps_match_a_model(
            values in proptest::collection::vec(0u64..3, 0..60),
            max_seg in proptest::sample::select(vec![2usize, 4, 64]),
            steps in proptest::collection::vec(iter_step(), 0..10),
        ) {
            use proptest::prop_assert_eq;
            let len = values.len();
            let col = Column::<u64>::from_values_with_max_segments(values.clone(), max_seg);
            let flags = Column::<bool>::from_values_with_max_segments(
                values.iter().map(|&v| v == 0).collect(),
                max_seg,
            );
            let delta = crate::DeltaColumn::<u64>::from_values(values.clone());
            let prefix = crate::PrefixColumn::<u64>::from_values(values.clone());
            let (mut it, mut flag_it) = (col.iter(), flags.iter());
            let (mut delta_it, mut prefix_it) = (delta.iter(), prefix.iter());
            // a default iterator, which has no column, is an empty one's
            let mut default_it = values.is_empty().then(crate::Iter::<u64>::default);

            // the model: the next position, and the window's end
            let (mut pos, mut max) = (0usize, len);
            for step in &steps {
                let before = pos;
                // `nth(n)`: the item `n` on, if the window and the data
                // hold it, or else the end of both
                let nth = |n: usize, pos: &mut usize, max: &mut usize| -> Option<u64> {
                    let end = (*max).min(len);
                    match pos.checked_add(n).filter(|&at| at < end) {
                        Some(at) => {
                            *pos = at + 1;
                            Some(values[at])
                        }
                        None => {
                            (*pos, *max) = (end.max(*pos), end.max(*pos));
                            None
                        }
                    }
                };
                let want = match *step {
                    IterStep::Next => nth(0, &mut pos, &mut max),
                    IterStep::Nth(n) => nth(n, &mut pos, &mut max),
                    IterStep::SetMax(m) => {
                        max = m.max(pos);
                        None
                    }
                    IterStep::Shift(a, b) => {
                        max = b.max(pos);
                        if a > pos {
                            nth(a - pos - 1, &mut pos, &mut max);
                        }
                        None
                    }
                    // behind the iterator, nothing and no move
                    IterStep::SeekTo(at) if at < pos => None,
                    IterStep::SeekTo(at) => nth(at - pos, &mut pos, &mut max),
                    IterStep::AdvanceTo(at) => {
                        if at > pos {
                            nth(at - pos - 1, &mut pos, &mut max);
                        }
                        None
                    }
                };
                let got = match *step {
                    IterStep::Next => it.next(),
                    IterStep::Nth(n) => it.nth(n),
                    IterStep::SeekTo(at) => crate::Shiftable::seek_to(&mut it, at),
                    _ => {
                        inherent_step!(it, step);
                        None
                    }
                };
                prop_assert_eq!(got, want, "{:?} from {} in {:?}", step, before, steps);
                prop_assert_eq!(it.pos(), pos, "{:?} from {} in {:?}", step, before, steps);
                proptest::prop_assert!(pos <= len);

                let hit = want.is_some();
                prop_assert_eq!(take_step(&mut flag_it, step), hit, "bool {:?}", steps);
                prop_assert_eq!(flag_it.pos(), pos, "bool {:?}", steps);
                prop_assert_eq!(inherent_step!(delta_it, step), hit, "delta {:?}", steps);
                prop_assert_eq!(delta_it.pos(), pos, "delta {:?}", steps);
                prop_assert_eq!(inherent_step!(prefix_it, step), hit, "prefix {:?}", steps);
                prop_assert_eq!(prefix_it.pos(), pos, "prefix {:?}", steps);

                // each counts the items it will yield
                let left = max.min(len) - pos;
                prop_assert_eq!((it.len(), it.size_hint()), (left, (left, Some(left))));
                prop_assert_eq!(it.clone().count(), left);
                prop_assert_eq!(flag_it.len(), left);
                prop_assert_eq!(flag_it.clone().count(), left);
                prop_assert_eq!(delta_it.len(), left);
                prop_assert_eq!(delta_it.clone().count(), left);
                prop_assert_eq!(prefix_it.len(), left);
                prop_assert_eq!(prefix_it.clone().count(), left);
                if let Some(default_it) = &mut default_it {
                    prop_assert_eq!(take_step(default_it, step), false);
                    prop_assert_eq!((default_it.pos(), default_it.len()), (0, 0));
                }
            }
        }
    }
}

#[cfg(test)]
mod edit_tests {
    use super::*;
    /// The cursor and a loop of one-shot splices must agree exactly —
    /// values, saved bytes and length — for every edit script.
    fn check(input: Vec<u64>, script: Vec<(usize, usize, Vec<u64>)>, max_seg: usize) {
        let mut a = Column::<u64>::from_values_with_max_segments(input.clone(), max_seg);
        let mut b = a.clone();

        // via the cursor: one pass, forward only
        {
            let mut e = a.edit_at(0);
            for (pos, del, ins) in &script {
                e.seek(*pos)
                    .delete(*del)
                    .insert_runs(ins.iter().map(|v| Run {
                        count: 1,
                        value: *v,
                    }));
            }
            e.finish();
        }

        // via one-shot splices. The cursor seeks in *original*
        // coordinates, so the equivalent splice sequence is back to
        // front — each splice then sees the same positions the cursor
        // did, with no shift bookkeeping on either side.
        for (pos, del, ins) in script.iter().rev() {
            b.splice(*pos, *del, ins.iter().copied());
        }

        a.check_invariants();
        b.check_invariants();
        assert_eq!(
            a.iter().collect::<Vec<_>>(),
            b.iter().collect::<Vec<_>>(),
            "values for {script:?}"
        );
        assert_eq!(a.len(), b.len(), "len for {script:?}");
        assert_eq!(a.save(), b.save(), "bytes for {script:?}");
    }

    #[test]
    fn single_insert() {
        check(vec![1, 1, 2, 3], vec![(2, 0, vec![9])], 64);
    }

    #[test]
    fn two_edits_same_slab() {
        check(
            vec![1, 1, 1, 1, 1, 1, 1, 1],
            vec![(1, 0, vec![7]), (4, 0, vec![8, 8])],
            64,
        );
    }

    #[test]
    fn edits_with_deletes() {
        check(
            (0..40u64).map(|i| i / 3).collect(),
            vec![(3, 2, vec![9]), (10, 1, vec![]), (20, 0, vec![5, 5, 5])],
            64,
        );
    }

    #[test]
    fn peek_and_replace() {
        let mut col = Column::<u64>::from_values_with_max_segments(vec![1, 2, 2, 3, 9], 4);
        {
            let mut e = col.edit();
            assert_eq!(e.peek(), Some(1));
            e.seek(1);
            assert_eq!(e.peek(), Some(2));
            // read-modify-write, the succ-count / visibility shape
            e.replace(|v| v + 10);
            assert_eq!(e.pos(), 2, "replace consumes the item it rewrote");
            e.seek(4).replace(|v| v * 2);
            e.finish();
        }
        assert_eq!(col.iter().collect::<Vec<_>>(), vec![1, 12, 2, 3, 18]);
    }

    /// A replace that does not change the value must leave the slab
    /// clean — no rebuild at all.
    #[test]
    fn noop_replace_stays_clean() {
        let mut col = Column::<u64>::from_values_with_max_segments(vec![5, 5, 5, 7, 7], 4);
        let before = col.save();
        {
            let mut e = col.edit();
            e.seek(1).replace(|v| v); // same value
            e.seek(3).replace(|v| v);
            assert_eq!(e.rebuilds(), 0, "a no-op replace must not rebuild");
            e.finish();
            // and the cursor is still where a real replace would leave it
        }
        assert_eq!(col.save(), before, "bytes unchanged");
        col.check_invariants();

        // one real change rebuilds exactly one slab
        let mut e = col.edit();
        e.seek(1).replace(|v| v + 1);
        assert_eq!(e.rebuilds(), 0, "not yet — the rebuild closes at finish");
        e.finish();
        assert_eq!(e.rebuilds(), 1, "one slab touched");
        drop(e);
        assert_eq!(col.iter().collect::<Vec<_>>(), vec![5, 6, 5, 7, 7]);
        col.check_invariants();
    }

    #[test]
    fn peek_past_the_end_is_none() {
        let mut col = Column::<u64>::from_values(vec![1, 2]);
        let mut e = col.edit();
        e.seek(2);
        assert_eq!(e.peek(), None);
        e.finish();
    }

    #[test]
    fn across_slabs() {
        // small budget so the column has many slabs
        check(
            (0..500u64).collect(),
            vec![(5, 0, vec![9]), (100, 3, vec![7]), (400, 0, vec![1, 1])],
            8,
        );
    }

    #[test]
    fn overflowing_insert() {
        // insert enough distinct values in one place to outgrow the budget
        check(
            (0..100u64).collect(),
            vec![(50, 0, (1000..1100u64).collect())],
            8,
        );
    }

    #[test]
    fn delete_across_slabs() {
        check((0..300u64).collect(), vec![(10, 120, vec![7])], 8);
    }
}

#[cfg(test)]
mod edit_fuzz {
    use super::*;

    /// xorshift, so the cases are reproducible without a dev-dependency
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn below(&mut self, n: usize) -> usize {
            if n == 0 {
                0
            } else {
                (self.next() % n as u64) as usize
            }
        }
    }

    /// An edit script in original coordinates: ascending positions, each
    /// with a delete count and a run of inserts.
    fn script(rng: &mut Rng, len: usize, edits: usize) -> Vec<(usize, usize, usize)> {
        let mut out = Vec::new();
        let mut pos = 0usize;
        for _ in 0..edits {
            pos += rng.below(len / edits.max(1) + 2);
            if pos > len {
                break;
            }
            let del = rng.below(4).min(len - pos);
            let ins = rng.below(5);
            out.push((pos, del, ins));
            pos += del;
            if pos > len {
                break;
            }
        }
        out
    }

    /// The cursor and a loop of one-shot splices must agree exactly, for
    /// every value shape and every slab budget.
    fn run<T, F>(seed: u64, make: F, max_seg: usize)
    where
        T: ColumnValueRef + Clone + PartialEq + std::fmt::Debug,
        for<'x> T::Get<'x>: AsColumnRef<T> + PartialEq + std::fmt::Debug,
        F: Fn(&mut Rng) -> T,
    {
        let mut rng = Rng(seed.max(1));
        let len = 1 + rng.below(120);
        let vals: Vec<T> = (0..len).map(|_| make(&mut rng)).collect();
        let mut a = Column::<T>::from_values_with_max_segments(vals.clone(), max_seg);
        let mut b = a.clone();
        let edits = 1 + rng.below(6);
        let plan = script(&mut rng, len, edits);
        let inserts: Vec<Vec<T>> = plan
            .iter()
            .map(|(_, _, n)| (0..*n).map(|_| make(&mut rng)).collect())
            .collect();

        {
            let mut e = a.edit();
            for ((pos, del, _), ins) in plan.iter().zip(&inserts) {
                e.seek(*pos).delete(*del);
                for v in ins {
                    e.insert(v.clone());
                }
            }
            e.finish();
        }
        for ((pos, del, _), ins) in plan.iter().zip(&inserts).rev() {
            b.splice(*pos, *del, ins.iter().cloned());
        }

        a.check_invariants();
        b.check_invariants();
        let av: Vec<T> = a.iter().map(T::to_owned).collect();
        let bv: Vec<T> = b.iter().map(T::to_owned).collect();
        assert_eq!(av, bv, "values seed={seed} max_seg={max_seg} plan={plan:?}");
        assert_eq!(a.len(), b.len(), "len seed={seed}");
        assert_eq!(a.save(), b.save(), "bytes seed={seed} plan={plan:?}");
    }

    #[test]
    fn u64_columns() {
        for seed in 1..300u64 {
            for max_seg in [4usize, 8, 64] {
                // a mix of long runs and distinct values, so slabs hold
                // both repeat runs and literal groups
                run::<u64, _>(seed, |r| r.below(6) as u64, max_seg);
                run::<u64, _>(seed, |r| r.next() % 10_000, max_seg);
            }
        }
    }

    #[test]
    fn nullable_columns() {
        for seed in 1..200u64 {
            for max_seg in [4usize, 64] {
                run::<Option<u64>, _>(
                    seed,
                    |r| match r.below(3) {
                        0 => None,
                        _ => Some(r.below(5) as u64),
                    },
                    max_seg,
                );
            }
        }
    }

    /// The clone the owned cursor state pays only shows up here.
    #[test]
    fn string_columns() {
        for seed in 1..150u64 {
            for max_seg in [4usize, 64] {
                run::<Option<String>, _>(
                    seed,
                    |r| match r.below(4) {
                        0 => None,
                        _ => Some(format!("v{}", r.below(4))),
                    },
                    max_seg,
                );
            }
        }
    }
}

#[cfg(test)]
mod merge_skeleton {
    use super::try_merge_range_skeleton;

    /// Merge the pair when either side is under `min` and the two fit —
    /// `Column::try_merge`'s rule, over a list of segment counts.
    fn walk(segs: &mut Vec<usize>, range: std::ops::Range<usize>, min: usize, max: usize) {
        try_merge_range_skeleton(range, |a, b| {
            if b >= segs.len() {
                return false;
            }
            if (segs[a] < min || segs[b] < min) && segs[a] + segs[b] <= max {
                segs[a] += segs[b];
                segs.remove(b);
                return true;
            }
            false
        });
    }

    /// The undersized slab is in the middle of the range, which is where
    /// a rebuild that spills and then cascades a delete puts it.
    #[test]
    fn merges_an_interior_pair() {
        let mut segs = vec![8, 4, 1, 8];
        walk(&mut segs, 0..4, 2, 8);
        assert_eq!(segs, vec![8, 5, 8]);
    }

    /// The last spill and the partly-consumed slab both short: the merge
    /// walks from the right end, so the second pair sees the first's
    /// result.
    #[test]
    fn merges_both_short_slabs_at_the_right_end() {
        let mut segs = vec![8, 4, 1, 1];
        walk(&mut segs, 0..4, 2, 8);
        assert_eq!(segs, vec![8, 6]);
    }

    /// Merging outward, past the right end of the range.
    #[test]
    fn merges_past_the_right_end() {
        let mut segs = vec![3, 1, 3];
        walk(&mut segs, 1..2, 2, 8);
        assert_eq!(segs, vec![3, 4]);
    }

    /// And past the left end.
    #[test]
    fn merges_past_the_left_end() {
        let mut segs = vec![1, 3, 5];
        walk(&mut segs, 1..2, 2, 8);
        assert_eq!(segs, vec![4, 5]);
    }

    /// Neighbours too big to absorb an undersized slab are left alone —
    /// merging is bounded by the budget, not obligatory.
    #[test]
    fn leaves_a_pair_that_would_overflow() {
        let mut segs = vec![8, 1, 8];
        walk(&mut segs, 1..2, 2, 8);
        assert_eq!(segs, vec![8, 1, 8]);
    }
}

#[cfg(test)]
mod edit_small {
    use super::*;

    /// Exhaustive over small scripts — cheap, and it is what caught the
    /// end-of-column reposition bug (a delete, then a seek to the end,
    /// then an insert, landing through a stale slab offset).
    #[test]
    fn small_scripts_exhaustive() {
        for len in 2..10usize {
            for max_seg in [4usize] {
                let vals: Vec<u64> = (0..len as u64).collect();
                for p0 in 0..len {
                    for d0 in 0..=(len - p0).min(3) {
                        for p1 in (p0 + d0)..=len {
                            for i1 in 0..2usize {
                                let mut a = Column::<u64>::from_values_with_max_segments(
                                    vals.clone(),
                                    max_seg,
                                );
                                let mut b = a.clone();
                                {
                                    let mut e = a.edit();
                                    e.seek(p0).delete(d0).seek(p1);
                                    for k in 0..i1 {
                                        e.insert(100 + k as u64);
                                    }
                                    e.finish();
                                }
                                b.splice(p1, 0, (0..i1).map(|k| 100 + k as u64));
                                b.splice(p0, d0, std::iter::empty::<u64>());
                                b.check_invariants();
                                a.check_invariants();
                                let av: Vec<u64> = a.iter().collect();
                                let bv: Vec<u64> = b.iter().collect();
                                if av != bv {
                                    panic!(
                                        "len={len} p0={p0} d0={d0} p1={p1} ins={i1}\n cursor={av:?}\n splice={bv:?}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
