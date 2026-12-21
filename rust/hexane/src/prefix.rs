use crate::column::IterState;
use crate::sealed::Sealed;
use std::marker::PhantomData;
use std::ops::{Add, AddAssign, Div, Range, Sub, SubAssign};

use crate::column::{Column, Iter, Slab, SlabWeight, TailOf, WeightFn};
use crate::encoding::{ColumnEncoding, RunDecoder};
use crate::index::ColumnIndex;
use crate::PackError;
use crate::{Codec, Leb128};
use crate::{ColumnValueRef, RleValue, Run};

// ── UnsignedPrefix marker ────────────────────────────────────────────────────

/// Marker trait for unsigned prefix types.
///
/// `get_index_for_prefix`, `get_index_for_total`, `find_prefix_in_slab`,
/// and `advance_prefix` rely on monotonically increasing prefix sums.
/// Signed prefix types (e.g. `i128`) can decrease, making these operations
/// incorrect. This trait gates those methods at compile time.
///
/// `Copy` is a supertrait — the inverse-prefix search uses scalar
/// arithmetic (`Add`/`Sub`/`Div`) by-value many times per iteration, and
/// every concrete `UnsignedPrefix` type (u32/u64/u128/usize) is `Copy`.
pub trait UnsignedPrefix: Copy {
    /// `self + rhs`, or `None` if that overflows.
    fn checked_add(self, rhs: Self) -> Option<Self>;
}

macro_rules! unsigned_prefix {
    ($($t:ty),*) => {$(
        impl UnsignedPrefix for $t {
            #[inline]
            fn checked_add(self, rhs: Self) -> Option<Self> {
                <$t>::checked_add(self, rhs)
            }
        }
    )*};
}
unsigned_prefix!(u32, u64, usize, u128);

// ── PrefixValue trait ────────────────────────────────────────────────────────

/// Trait for column value types that support prefix-sum queries.
///
/// The `Prefix` type is typically one size larger than the value type to
/// avoid overflow when summing many values:
///
/// | Value type       | `Prefix` |
/// |------------------|----------|
/// | `u64`            | `u128`   |
/// | `i64`            | `i128`   |
/// | `u32`            | `u64`    |
/// | `NonZeroU32`     | `u64`    |
/// | `bool`           | `usize`  |
/// | `Option<T>`      | `T`'s    |
pub trait PrefixValue: ColumnValueRef {
    /// The accumulator type for prefix sums.
    ///
    /// The bounds here cover only what's needed for forward queries
    /// (accumulating left-to-right, computing deltas).  Inverse queries —
    /// "find the row where the running sum reaches `target`" — additionally
    /// require `Ord + Div + TryFrom<usize> + TryInto<usize>` and are gated
    /// behind `T::Prefix: UnsignedPrefix` on the relevant impl blocks.
    ///
    /// Bounded on `Clone` (not `Copy`) so non-scalar prefix types — e.g.
    /// a `HashMap`-backed mark set — can serve as the accumulator.  For
    /// scalar `Copy` types, `Clone` inlines to a memcpy, so there is no
    /// runtime cost.
    type Prefix: Default
        + Clone
        + std::fmt::Debug
        + Add<Output = Self::Prefix>
        + Sub<Output = Self::Prefix>
        + AddAssign
        + SubAssign
        + for<'a> AddAssign<&'a Self::Prefix>;

    /// Accumulate one value into `target` in place.  Required.
    ///
    /// In-place is the hot path for non-scalar prefixes (HashMap-backed
    /// `MarkAcc`, etc.) — implementations mutate `target` directly rather
    /// than allocating a fresh `Prefix` per value and merging.  For Copy
    /// scalars this is a single `*target += val.into()`.
    fn accumulate(target: &mut Self::Prefix, val: Self::Get<'_>);

    /// Accumulate an entire run into `target` in place.  Required.
    ///
    /// The run-shaped form lets RLE-friendly impls scale by `run.count`
    /// in a single op (`*target += val * count`) instead of looping;
    /// non-scalar impls typically just do the same single-entry update
    /// scaled by `count` (Start/End OpIds are unique, so runs of length
    /// > 1 are rare in practice but still cheap).
    fn accumulate_run(target: &mut Self::Prefix, run: &Run<Self::Get<'_>>);

    /// The most values whose sum always fits `Prefix`. A column longer
    /// than this has its sums checked, with
    /// [`try_accumulate_run`](Self::try_accumulate_run) and
    /// [`try_add_prefix`](Self::try_add_prefix), so that a sum the prefix
    /// can't hold is rejected rather than wrapped. An implementation that
    /// lowers it overrides both, and its values add nonnegative amounts,
    /// so that the column's total bounds every prefix sum. The default
    /// says no column's sums overflow: right for prefix types wide
    /// enough (`u64`'s `u128`, `i64`'s `i128`, `bool`'s `usize`).
    const MAX_UNCHECKED_LEN: usize = usize::MAX;

    /// [`accumulate_run`](Self::accumulate_run), unless the sum would not
    /// fit `Prefix`: then `false`, with `target` as it was. Loading uses
    /// it, so that data whose sums the prefix can't hold is rejected
    /// rather than wrapped. The default never fails, as befits the
    /// default [`MAX_UNCHECKED_LEN`](Self::MAX_UNCHECKED_LEN).
    fn try_accumulate_run(target: &mut Self::Prefix, run: &Run<Self::Get<'_>>) -> bool {
        Self::accumulate_run(target, run);
        true
    }

    /// `*total += part`, unless the sum would not fit `Prefix`: then
    /// `false`. See [`try_accumulate_run`](Self::try_accumulate_run).
    fn try_add_prefix(total: &mut Self::Prefix, part: &Self::Prefix) -> bool {
        *total += part;
        true
    }

    /// Sum all values in a slab.  Walks the encoded runs directly for
    /// efficiency — O(segments) rather than O(items).
    fn slab_sum<C: Codec>(slab: &Slab<TailOf<Self, C>>) -> Self::Prefix {
        let mut decoder = Self::Encoding::<C>::slab_decoder(&slab.data, crate::sealed::Trusted);
        let mut acc = Self::Prefix::default();
        while let Some(run) = decoder.next_run() {
            Self::accumulate_run(&mut acc, &run);
        }
        acc
    }

    /// Compute the partial prefix sum of the first `count` items in a slab.
    fn partial_sum<C: Codec>(slab: &Slab<TailOf<Self, C>>, count: usize) -> Self::Prefix {
        let mut decoder = Self::Encoding::<C>::slab_decoder(&slab.data, crate::sealed::Trusted);
        let mut acc = Self::Prefix::default();
        let mut items = 0;
        while let Some(mut run) = decoder.next_run() {
            run.count = run.count.min(count - items);
            Self::accumulate_run(&mut acc, &run);
            items += run.count;
            if items >= count {
                break;
            }
        }
        acc
    }
}

/// Find the first index within a slab where the running sum reaches or
/// exceeds `target`.  Returns items consumed.
///
/// Only correct for unsigned prefix types where sums are monotonically
/// increasing.  Callers are gated by `T::Prefix: UnsignedPrefix`.
fn find_prefix_in_slab<T: PrefixValue, C: Codec>(
    slab: &Slab<TailOf<T, C>>,
    target: T::Prefix,
) -> usize
where
    T::Prefix: UnsignedPrefix + Div<Output = T::Prefix> + TryInto<usize> + TryFrom<usize> + Ord,
{
    let zero = T::Prefix::default();
    let one_p = T::Prefix::try_from(1).unwrap_or_default();
    let mut decoder = T::Encoding::<C>::slab_decoder(&slab.data, crate::sealed::Trusted);
    let mut acc = zero;
    let mut items = 0;
    while let Some(run) = decoder.next_run() {
        // Peek at the run's contribution without losing `acc`.  This
        // function is bounded on `UnsignedPrefix` which implies `Copy`,
        // so the assignment is a memcpy rather than a clone.
        let mut peek = acc;
        T::accumulate_run(&mut peek, &run);
        if peek >= target {
            // Target is within this run — ceiling division by the
            // single-value contribution `p`. `remaining` is at least one
            // (`acc` is below `target`), and `remaining + p - 1` could
            // overflow when the sums come near the prefix type's limit.
            let mut p = T::Prefix::default();
            T::accumulate(&mut p, run.value);
            let remaining = target - acc;
            let needed: T::Prefix = (remaining - one_p) / p + one_p;
            let needed_usize: usize = needed.try_into().unwrap_or(run.count);
            assert!(needed_usize <= run.count);
            items += needed_usize;
            break;
        }
        acc = peek;
        items += run.count;
    }
    items
}

// ── Compound weight ──────────────────────────────────────────────────────────

/// A BIT node value that carries both item count and prefix sum.
///
/// This allows a single Fenwick tree to support both O(log S) position
/// queries (via the `len` component) and O(log S) prefix-sum queries
/// (via the `prefix` component).
#[derive(Clone, Default, Debug)]
pub struct PrefixSlabWeight<P: Clone + Default + std::fmt::Debug + AddAssign + SubAssign> {
    pub(crate) len: usize,
    pub(crate) prefix: P,
}

impl<P: Clone + Default + std::fmt::Debug + AddAssign + SubAssign> Copy for PrefixSlabWeight<P> where
    P: Copy
{
}

impl<P: Clone + Default + std::fmt::Debug + AddAssign + SubAssign> AddAssign
    for PrefixSlabWeight<P>
{
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        self.len += rhs.len;
        self.prefix += rhs.prefix;
    }
}

impl<P: Clone + Default + std::fmt::Debug + AddAssign + SubAssign> SubAssign
    for PrefixSlabWeight<P>
{
    #[inline]
    fn sub_assign(&mut self, rhs: Self) {
        self.len -= rhs.len;
        self.prefix -= rhs.prefix;
    }
}

impl<P: Clone + Default + std::fmt::Debug + AddAssign + SubAssign> Sealed for PrefixSlabWeight<P> {}

impl<P: Clone + Default + std::fmt::Debug + AddAssign + SubAssign> SlabWeight
    for PrefixSlabWeight<P>
{
    #[inline]
    fn len(&self) -> usize {
        self.len
    }
}

/// Weight function for prefix-sum tracking.
///
/// Computes compound weights `(length, prefix_sum)` so that a single BIT
/// supports both position queries and prefix-sum queries.
#[derive(Clone)]
pub struct PrefixWeightFn<T>(PhantomData<fn() -> T>);

impl<T> Sealed for PrefixWeightFn<T> {}

impl<T: PrefixValue, C: Codec> WeightFn<T, C> for PrefixWeightFn<T> {
    type Weight = PrefixSlabWeight<T::Prefix>;

    #[inline]
    fn compute(slab: &Slab<TailOf<T, C>>) -> PrefixSlabWeight<T::Prefix> {
        let prefix = if slab.len <= T::MAX_UNCHECKED_LEN {
            T::slab_sum::<C>(slab)
        } else {
            checked_slab_sum::<T, C>(slab)
        };
        PrefixSlabWeight {
            len: slab.len,
            prefix,
        }
    }

    // `compute` re-decodes the slab (`slab_sum`); let the streaming
    // loader accumulate weights as the runs go past instead.
    const ACCUMULATES: bool = true;

    #[inline]
    fn accumulate_run(
        weight: &mut Self::Weight,
        count: usize,
        value: T::Get<'_>,
    ) -> Result<(), crate::PackError> {
        weight.len += count;
        if !T::try_accumulate_run(&mut weight.prefix, &Run { count, value }) {
            return Err(prefix_overflows());
        }
        Ok(())
    }

    // each slab's sum fits its prefix type (`try_accumulate_run`); so
    // must their total, which the index keeps
    const CHECKS_TOTAL: bool = T::MAX_UNCHECKED_LEN < usize::MAX;

    #[inline]
    fn check_total(ws: &[Self::Weight], len: usize) -> Result<(), crate::PackError> {
        if len <= T::MAX_UNCHECKED_LEN {
            return Ok(());
        }
        let mut total = T::Prefix::default();
        for w in ws {
            if !T::try_add_prefix(&mut total, &w.prefix) {
                return Err(prefix_overflows());
            }
        }
        Ok(())
    }

    #[inline]
    fn check_splice<Idx: ColumnIndex<Self::Weight>>(
        index: &Idx,
        old: Range<usize>,
        new: &[Self::Weight],
        len: usize,
    ) {
        if len > T::MAX_UNCHECKED_LEN {
            check_spliced_total::<T, Idx>(index, old, new);
        }
    }
}

/// [`PrefixValue::slab_sum`], but panicking rather than letting the sum
/// wrap.
#[cold]
#[inline(never)]
fn checked_slab_sum<T: PrefixValue, C: Codec>(slab: &Slab<TailOf<T, C>>) -> T::Prefix {
    let mut decoder = T::Encoding::<C>::decoder(&slab.data);
    let mut acc = T::Prefix::default();
    while let Some(run) = decoder.next_run() {
        if !T::try_accumulate_run(&mut acc, &run) {
            panic!("prefix sum overflows its type");
        }
    }
    acc
}

/// Panic unless the column `index` indexes, with `new` in place of the
/// weights of slabs `old`, sums within `T::Prefix`. Its values add
/// nonnegative amounts, so the total bounds every prefix sum.
#[cold]
#[inline(never)]
fn check_spliced_total<T, Idx>(index: &Idx, old: Range<usize>, new: &[PrefixSlabWeight<T::Prefix>])
where
    T: PrefixValue,
    Idx: ColumnIndex<PrefixSlabWeight<T::Prefix>>,
{
    // the other slabs' total: it fits, as the column's did
    let mut total = index.total().prefix;
    for i in old {
        total -= index.weight(i).prefix;
    }
    for w in new {
        if !T::try_add_prefix(&mut total, &w.prefix) {
            panic!("prefix sum overflows its type");
        }
    }
}

// ── PrefixValue impls using decoders ─────────────────────────────────────────

impl PrefixValue for u64 {
    type Prefix = u128;
    fn accumulate(target: &mut u128, val: u64) {
        *target += val as u128;
    }
    fn accumulate_run(target: &mut u128, run: &Run<u64>) {
        *target += run.value as u128 * run.count as u128;
    }
}

impl PrefixValue for i64 {
    type Prefix = i128;
    fn accumulate(target: &mut i128, val: i64) {
        *target += val as i128;
    }
    fn accumulate_run(target: &mut i128, run: &Run<i64>) {
        *target += run.value as i128 * run.count as i128;
    }
}

impl PrefixValue for u32 {
    type Prefix = u64;
    fn accumulate(target: &mut u64, val: u32) {
        *target += val as u64;
    }
    fn accumulate_run(target: &mut u64, run: &Run<u32>) {
        *target += run.value as u64 * run.count as u64;
    }
    const MAX_UNCHECKED_LEN: usize = U32_SUMS_FIT;
    fn try_accumulate_run(target: &mut u64, run: &Run<u32>) -> bool {
        try_add_u64(target, run.value as u64, run.count)
    }
    fn try_add_prefix(total: &mut u64, part: &u64) -> bool {
        try_add_u64(total, *part, 1)
    }
}

impl PrefixValue for std::num::NonZeroU32 {
    type Prefix = u64;
    fn accumulate(target: &mut u64, val: std::num::NonZeroU32) {
        *target += val.get() as u64;
    }
    fn accumulate_run(target: &mut u64, run: &Run<std::num::NonZeroU32>) {
        *target += run.value.get() as u64 * run.count as u64;
    }
    const MAX_UNCHECKED_LEN: usize = U32_SUMS_FIT;
    fn try_accumulate_run(target: &mut u64, run: &Run<std::num::NonZeroU32>) -> bool {
        try_add_u64(target, run.value.get() as u64, run.count)
    }
    fn try_add_prefix(total: &mut u64, part: &u64) -> bool {
        try_add_u64(total, *part, 1)
    }
}

/// `u32::MAX * (2^32 + 1) == u64::MAX`: that many `u32`s always sum to a
/// `u64` (and on 32-bit targets any column's do).
const U32_SUMS_FIT: usize = (u32::MAX as usize).saturating_add(2);

/// `*target += value * count`, unless that overflows a `u64`. (`value`
/// is a `u32`'s, so the product fits a `u128`.)
#[inline(always)]
fn try_add_u64(target: &mut u64, value: u64, count: usize) -> bool {
    let sum = *target as u128 + value as u128 * count as u128;
    if sum > u64::MAX as u128 {
        return false;
    }
    *target = sum as u64;
    true
}

fn prefix_overflows() -> crate::PackError {
    crate::PackError::InvalidValue("prefix sum overflows its type".into())
}

// ── Blanket Option<T> impl ──────────────────────────────────────────────────
//
// Any RLE-encoded `T: PrefixValue` automatically yields a nullable
// `Option<T>: PrefixValue`, where `None` contributes the prefix identity
// and `Some(v)` delegates to `T`.  This is also the workaround for the
// orphan rule: downstream crates that define a local `T: PrefixValue +
// RleValue` get `Option<T>: PrefixValue` for free.

impl<T> PrefixValue for Option<T>
where
    T: PrefixValue + RleValue,
{
    type Prefix = T::Prefix;

    #[inline]
    fn accumulate(target: &mut T::Prefix, val: Option<T::Get<'_>>) {
        if let Some(v) = val {
            T::accumulate(target, v);
        }
    }

    #[inline]
    fn accumulate_run(target: &mut T::Prefix, run: &Run<Option<T::Get<'_>>>) {
        if let Some(v) = run.value {
            T::accumulate_run(
                target,
                &Run {
                    count: run.count,
                    value: v,
                },
            );
        }
    }

    const MAX_UNCHECKED_LEN: usize = T::MAX_UNCHECKED_LEN;

    #[inline]
    fn try_accumulate_run(target: &mut T::Prefix, run: &Run<Option<T::Get<'_>>>) -> bool {
        match run.value {
            Some(v) => T::try_accumulate_run(
                target,
                &Run {
                    count: run.count,
                    value: v,
                },
            ),
            None => true,
        }
    }

    #[inline]
    fn try_add_prefix(total: &mut T::Prefix, part: &T::Prefix) -> bool {
        T::try_add_prefix(total, part)
    }
}

// ── bool impl ────────────────────────────────────────────────────────────────

impl PrefixValue for bool {
    type Prefix = usize;

    fn accumulate(target: &mut usize, val: bool) {
        *target += val as usize;
    }
    fn accumulate_run(target: &mut usize, run: &Run<bool>) {
        *target += run.value as usize * run.count;
    }
}

// ── Load / save with options ────────────────────────────────────────────────

impl<T: PrefixValue, C: Codec> PrefixColumn<T, C> {
    /// Deserialize with options. See [`LoadOpts`](crate::LoadOpts).
    /// Streaming load — the [`Column::load_iter`] of prefix columns:
    /// pull the canonical runs during the decode pass, then
    /// [`finalize`](PrefixColumnLoadIter::finalize) into the finished
    /// `PrefixColumn` (per-slab prefix weights included).
    pub fn load_iter<'a, F>(
        data: &'a [u8],
        opts: crate::LoadOpts<F>,
    ) -> PrefixColumnLoadIter<'a, T, C>
    where
        F: crate::MaybeFill<T::Get<'a>>,
    {
        PrefixColumnLoadIter(Column::load_iter(data, opts))
    }

    pub fn load_with<'a, F>(
        data: &'a [u8],
        opts: crate::LoadOpts<F>,
    ) -> Result<Self, crate::PackError>
    where
        F: crate::MaybeFill<T::Get<'a>>,
    {
        let col = Column::<T, C, PrefixWeightFn<T>>::load_with(data, opts)?;
        Ok(Self { col })
    }

    /// Load the column of exactly `n` items at the front of `data`, and
    /// return it with the number of bytes it took. See
    /// [`Column::load_exactly_n`].
    pub fn load_exactly_n(n: usize, data: &[u8]) -> Result<(Self, usize), PackError> {
        Self::load_iter_exactly_n(n, data).finalize_counted()
    }

    /// The streaming form of [`load_exactly_n`](Self::load_exactly_n).
    pub fn load_iter_exactly_n(n: usize, data: &[u8]) -> PrefixColumnLoadIter<'_, T, C> {
        PrefixColumnLoadIter(Column::load_iter_exactly_n(n, data))
    }

    /// Serialize unless all values equal `value`.
    pub fn save_to_unless(&self, out: &mut Vec<u8>, value: T::Get<'_>) -> std::ops::Range<usize> {
        self.col.save_to_unless(out, value)
    }
}

// ── PrefixSeek ──────────────────────────────────────────────────────────────

/// Result of a seek operation on a [`PrefixIter`].
///
/// Returned by [`PrefixIter::advance_prefix`], [`PrefixIter::delta_nth`],
/// and [`PrefixColumn::delta`].  After the call the iterator is positioned
/// at `pos + 1`, ready to yield subsequent items.
pub struct PrefixSeek<'a, T: PrefixValue> {
    /// Position (index) of the item landed on.
    pub pos: usize,
    /// Prefix consumed between the iterator's running total when the seek
    /// began and this item, **exclusive** of the item itself.  For a seek
    /// spanning `from..to`, this is the sum over `[from, to)`.
    pub delta: T::Prefix,
    /// The item itself, with its absolute running sums
    /// ([`prefix()`](PrefixedValue::prefix) / [`total()`](PrefixedValue::total)).
    pub pv: PrefixedValue<'a, T>,
}

impl<'a, T: PrefixValue> Clone for PrefixSeek<'a, T> {
    fn clone(&self) -> Self {
        Self {
            pos: self.pos,
            delta: self.delta.clone(),
            pv: self.pv.clone(),
        }
    }
}

impl<'a, T: PrefixValue> Copy for PrefixSeek<'a, T> where T::Prefix: Copy {}

impl<'a, T: PrefixValue> std::fmt::Debug for PrefixSeek<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrefixSeek")
            .field("pos", &self.pos)
            .field("delta", &self.delta)
            .field("pv", &self.pv)
            .finish()
    }
}

impl<'a, T: PrefixValue> PartialEq for PrefixSeek<'a, T>
where
    T::Prefix: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.pos == other.pos && self.delta == other.delta && self.pv == other.pv
    }
}
// ── PrefixColumn (B-tree backed — one aggregate for len+prefix queries) ────
//
// Wraps a `Column<T, C, PrefixWeightFn<T>>`; the inner B-tree carries
// `PrefixSlabWeight<T::Prefix>` per slab, answering both positional and
// prefix-sum queries without a sidecar.

pub struct PrefixColumn<T: PrefixValue, C: Codec = Leb128> {
    pub(crate) col: Column<T, C, PrefixWeightFn<T>>,
}

impl<T: PrefixValue, C: Codec> Clone for PrefixColumn<T, C> {
    fn clone(&self) -> Self {
        Self {
            col: self.col.clone(),
        }
    }
}

impl<T: PrefixValue, C: Codec> std::fmt::Debug for PrefixColumn<T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrefixColumn")
            .field("len", &self.col.len())
            .field("slabs", &self.col.slab_count())
            .finish()
    }
}

impl<T: PrefixValue, C: Codec> Default for PrefixColumn<T, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: PrefixValue, C: Codec> PrefixColumn<T, C> {
    pub fn new() -> Self {
        Self { col: Column::new() }
    }

    pub fn with_max_segments(max_segments: usize) -> Self {
        Self {
            col: Column::with_max_segments(max_segments),
        }
    }

    pub fn from_values(values: Vec<T>) -> Self {
        Self {
            col: Column::from_values(values),
        }
    }

    pub fn load(data: &[u8]) -> Result<Self, PackError> {
        Ok(Self {
            col: Column::load(data)?,
        })
    }

    // ── Delegated read methods ───────────────────────────────────────────

    pub fn len(&self) -> usize {
        self.col.len()
    }

    pub fn is_empty(&self) -> bool {
        self.col.is_empty()
    }

    pub fn save(&self) -> Vec<u8> {
        self.col.save()
    }

    pub fn slab_count(&self) -> usize {
        self.col.slab_count()
    }

    // ── Mutations ───────────────────────────────────────────────────────

    pub fn insert(&mut self, index: usize, value: impl crate::AsColumnRef<T>) {
        self.col.insert(index, value);
    }

    pub fn remove(&mut self, index: usize) {
        self.col.remove(index);
    }

    /// Remove `n` items starting at `index` — same arguments as
    /// [`splice`](Self::splice)`(index, n, [])`, without the typed
    /// empty-iterator dance.  Panics if `index + n` exceeds the length.
    pub fn remove_n(&mut self, index: usize, n: usize) {
        self.col.remove_n(index, n);
    }

    pub fn push(&mut self, value: impl crate::AsColumnRef<T>) {
        self.col.push(value);
    }

    pub fn clear(&mut self) {
        self.col.clear();
    }

    pub fn truncate(&mut self, len: usize) {
        self.col.truncate(len);
    }

    pub fn splice<V, I>(&mut self, index: usize, del: usize, values: I)
    where
        V: crate::AsColumnRef<T>,
        I: IntoIterator<Item = V>,
    {
        self.col
            .splice_inner(index, del, values.into_iter().map(|v| (v, 1)));
    }

    /// Splice [`crate::Run`]s in — the run-aware fast path for bulk uniform
    /// data.  Accepts `Run<T::Get<'_>>` straight from a column iterator, or
    /// runs of any other insertable form.
    pub fn splice_runs<V, I>(&mut self, index: usize, del: usize, runs: I)
    where
        V: crate::AsColumnRef<T>,
        I: IntoIterator<Item = crate::Run<V>>,
    {
        self.col
            .splice_inner(index, del, runs.into_iter().map(|r| (r.value, r.count)));
    }

    /// See [`Column::copy_ranges`](crate::Column::copy_ranges).
    pub fn copy_ranges<I>(&mut self, src: Self, splices: I)
    where
        I: IntoIterator<Item = crate::Splice>,
        for<'b> T::Get<'b>: crate::AsColumnRef<T>,
    {
        self.col.copy_ranges(src.col, splices);
    }

    // ── Prefix-sum queries — via Column's B-tree ───────────────────────

    /// **Exclusive** prefix sum at `index` — the sum of values at
    /// indices `0..index`: what [`PrefixedValue::prefix`] shows for the
    /// item at `index`.
    pub fn get_prefix(&self, index: usize) -> T::Prefix {
        self.iter_range(index..self.len()).total
    }

    /// **Inclusive** prefix sum through `index`: what
    /// [`PrefixedValue::total`] shows for the item at `index`.  Equals
    /// `get_prefix(index + 1)`.
    pub fn get_total(&self, index: usize) -> T::Prefix {
        // past `usize::MAX` is past the end too
        self.get_prefix(index.saturating_add(1))
    }

    /// Seek to position `to`, returning the item there together with the
    /// prefix consumed over `[from, to)` in [`PrefixSeek::delta`].
    ///
    /// # Panics
    ///
    /// Panics if `to < from` (inverted range is a caller error, matching
    /// [`PrefixIter::shift_next`]).
    pub fn delta(&self, from: usize, to: usize) -> Option<PrefixSeek<'_, T>> {
        assert!(to >= from);
        let mut iter = self.iter();
        iter.advance_to(from);
        iter.delta_nth(to - from)
    }

    /// Sum of the values in `range` — `get_prefix(range.end)` minus
    /// `get_prefix(range.start)`, computed in one pass. An empty range sums
    /// to zero, and so does a reversed one, which a `Range` holds no items
    /// of.
    pub fn sum_range(&self, range: std::ops::Range<usize>) -> T::Prefix {
        if range.start >= range.end || self.col.is_empty() {
            T::Prefix::default()
        } else {
            let mut iter = self.iter();
            iter.advance_to(range.start);
            let base = iter.total.clone();
            iter.advance_to(range.end);
            iter.total - base
        }
    }
}

// ── Unsigned-prefix-only methods ────────────────────────────────────────────

impl<T: PrefixValue, C: Codec> PrefixColumn<T, C>
where
    T::Prefix: UnsignedPrefix + Div<Output = T::Prefix> + TryInto<usize> + TryFrom<usize> + Ord,
{
    /// Index of the item whose **inclusive** total
    /// ([`PrefixedValue::total`]) first reaches `target` — the inverse of
    /// [`get_total`](Self::get_total).  Equals
    /// `get_index_for_prefix(target).saturating_sub(1)`.
    pub fn get_index_for_total(&self, target: T::Prefix) -> usize {
        self.get_index_for_prefix(target).saturating_sub(1)
    }

    /// First index `i` where the **exclusive** prefix
    /// ([`get_prefix`](Self::get_prefix)`(i)`, i.e. what
    /// [`PrefixedValue::prefix`] shows at `i`) reaches `target`.
    /// Returns `0` when `target` is zero (or non-positive) and
    /// `len() + 1` when `target` exceeds the grand total.
    pub fn get_index_for_prefix(&self, target: T::Prefix) -> usize {
        if target <= T::Prefix::default() {
            return 0;
        }
        if self.col.is_empty() {
            return self.col.len() + 1;
        }

        let (si, prefix_before, items_before) = self.col.index.find_slab_at_prefix(target);

        if si >= self.col.slab_count() {
            return self.col.len() + 1;
        }

        let remaining = target - prefix_before;
        let slab = &self.col.slabs[si];
        let idx_in_slab = find_prefix_in_slab::<T, C>(slab, remaining);
        items_before + idx_in_slab
    }
}

// ── More PrefixColumn methods (port from old BIT-backed variant) ───────────

impl<T: PrefixValue, C: Codec> PrefixColumn<T, C> {
    pub fn save_to(&self, out: &mut Vec<u8>) -> std::ops::Range<usize> {
        self.col.save_to(out)
    }

    pub fn to_vec(&self) -> Vec<T::Get<'_>> {
        self.col.to_vec()
    }

    /// Reference to the inner `Column` — the gateway for value-level
    /// reads that don't need prefix sums:
    ///
    /// * `col.values().get(i)` — value at `i`
    /// * `col.values().iter()` / `.iter_range(a..b)` — plain value iteration
    ///
    /// (`PrefixColumn::get` / `iter` return [`PrefixedValue`]s.)
    pub fn values(&self) -> &Column<T, C, PrefixWeightFn<T>> {
        &self.col
    }

    /// Wrap an existing [`Column`] that already tracks `PrefixWeightFn<T>`.
    pub fn from_column(col: Column<T, C, PrefixWeightFn<T>>) -> Self {
        Self { col }
    }

    /// Returns the [`PrefixedValue`] at `index` via the iterator.
    pub fn get(&self, index: usize) -> Option<PrefixedValue<'_, T>> {
        self.iter().nth(index)
    }

    /// Iterator yielding a [`PrefixedValue`] per item.
    pub fn iter(&self) -> PrefixIter<'_, T, C> {
        PrefixIter {
            col: Some(self),
            inner: self.col.iter(),
            total: T::Prefix::default(),
            base: T::Prefix::default(),
            base_at: 0,
        }
    }

    /// Iterator over the items in `range` (clamped to the column), yielding
    /// a [`PrefixedValue`] per item: its value, and the running sum of the
    /// column through it.
    pub fn iter_range(&self, range: std::ops::Range<usize>) -> PrefixIter<'_, T, C> {
        let start = range.start.min(self.col.len());
        // a reversed range is empty at `start`, as for `Column::iter_range`
        let end = range.end.min(self.col.len()).max(start);
        let mut iter = self.iter();
        iter.set_max(end);
        iter.advance_by(start);
        iter
    }
}

// ── PrefixIter ──────────────────────────────────────────────────────────────

/// A value paired with its running prefix sum — the item type of
/// [`PrefixIter`] and return type of [`PrefixColumn::get`].
///
/// Both views of the accumulator are available as methods, named to make
/// the inclusive/exclusive distinction impossible to miss:
///
/// * [`prefix()`](Self::prefix) — running sum **before** this item
///   (exclusive).
/// * [`total()`](Self::total) — running sum **through** this item
///   (inclusive).
///
/// With unit widths `[1, 1, 1]`, item 1 has `prefix() == 1` and
/// `total() == 2`.  A byte-offset column reads naturally as
/// `pv.prefix()..pv.total()` — the item's byte range.
///
/// For run-shaped access ([`PrefixIter::next_run`]) the `PrefixedValue`
/// describes the run's **final** item: `total()` is the sum through the
/// end of the run, `prefix()` the sum before that last item.
pub struct PrefixedValue<'a, T: PrefixValue> {
    /// The item's value.
    pub value: T::Get<'a>,
    total: T::Prefix,
}

impl<'a, T: PrefixValue> PrefixedValue<'a, T> {
    /// Running sum **through** this item (inclusive).
    #[inline]
    pub fn total(&self) -> T::Prefix {
        self.total.clone()
    }

    /// Running sum of the items **before** this one (exclusive) —
    /// `total()` minus this value's own contribution.
    #[inline]
    pub fn prefix(&self) -> T::Prefix {
        let mut single = T::Prefix::default();
        T::accumulate(&mut single, self.value);
        self.total.clone() - single
    }
}

impl<'a, T: PrefixValue> Clone for PrefixedValue<'a, T> {
    fn clone(&self) -> Self {
        Self {
            value: self.value,
            total: self.total.clone(),
        }
    }
}

impl<'a, T: PrefixValue> Copy for PrefixedValue<'a, T> where T::Prefix: Copy {}

impl<'a, T: PrefixValue> std::fmt::Debug for PrefixedValue<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrefixedValue")
            .field("value", &self.value)
            .field("total", &self.total)
            .finish()
    }
}

impl<'a, T: PrefixValue> PartialEq for PrefixedValue<'a, T>
where
    T::Prefix: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        T::eq(self.value, other.value) && self.total == other.total
    }
}

/// Forward iterator over a [`PrefixColumn`], yielding a [`PrefixedValue`]
/// per item.
///
/// `next()` is O(1) — it accumulates the running total from each value.
/// `nth(n)` is O(log S) via the B-tree.
pub struct PrefixIter<'a, T: PrefixValue, C: Codec = Leb128> {
    col: Option<&'a PrefixColumn<T, C>>,
    inner: Iter<'a, T, C>,
    total: T::Prefix,
    /// Offset subtracted from the column's absolute prefixes; see
    /// [`reset_prefix`](Self::reset_prefix). Invariant:
    /// `total == absolute_prefix_at_pos - base`.
    base: T::Prefix,
    /// Where `base` was taken: the position the running total counts
    /// from (0 until a reset).
    base_at: usize,
}

impl<T: PrefixValue, C: Codec> Default for PrefixIter<'_, T, C> {
    fn default() -> Self {
        Self {
            col: None,
            inner: Iter::default(),
            total: T::Prefix::default(),
            base: T::Prefix::default(),
            base_at: 0,
        }
    }
}

impl<T: PrefixValue, C: Codec> Clone for PrefixIter<'_, T, C> {
    fn clone(&self) -> Self {
        Self {
            col: self.col,
            inner: self.inner.clone(),
            total: self.total.clone(),
            base: self.base.clone(),
            base_at: self.base_at,
        }
    }
}

impl<T: PrefixValue, C: Codec> std::fmt::Debug for PrefixIter<'_, T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrefixIter")
            .field("total", &self.total)
            .field("pos", &self.inner.pos)
            .finish()
    }
}

impl<'a, T: PrefixValue, C: Codec> Iterator for PrefixIter<'a, T, C> {
    type Item = PrefixedValue<'a, T>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let value = self.inner.next()?;
        T::accumulate(&mut self.total, value);
        Some(PrefixedValue {
            value,
            total: self.total.clone(),
        })
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        if n >= self.inner.items_left {
            if self.inner.items_left > 0 {
                self.nth(self.inner.items_left - 1);
            }
            return None;
        }

        // Fast path: within current slab — accumulate via next_run.
        if n < self.inner.slab_remaining {
            return Some(self.same_slab_nth(n));
        }

        let target_pos = self.inner.pos + n;

        let Some(col) = self.col else {
            // a default iterator: no column, no values
            self.inner.nth(n);
            return None;
        };
        let found = col.col.index.find_slab_at_item(target_pos);

        let in_slab = self.inner.advance_to_slab(found.index, found.pos);

        // the tree hands back the absolute prefix at the slab start (past
        // the last slab, the column's total); carry any reset_prefix
        // offset across the jump
        self.total = found.prefix - self.base.clone();

        if !in_slab {
            return None;
        }

        Some(self.same_slab_nth(target_pos - found.pos))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<T: PrefixValue, C: Codec> ExactSizeIterator for PrefixIter<'_, T, C> {}

impl<'a, T: PrefixValue, C: Codec> PrefixIter<'a, T, C> {
    fn same_slab_nth(&mut self, mut n: usize) -> PrefixedValue<'a, T> {
        while let Some(run) = self.inner.next_run_max(n + 1) {
            T::accumulate_run(&mut self.total, &run);
            if run.count > n {
                return PrefixedValue {
                    value: run.value,
                    total: self.total.clone(),
                };
            }
            n -= run.count;
        }
        panic!("same_slab_nth called with n > slab len");
    }

    #[inline]
    pub fn pos(&self) -> usize {
        self.inner.pos
    }

    /// The running sum of everything consumed so far — equivalently, the
    /// **exclusive** prefix of the next item to be yielded. Immediately
    /// after [`PrefixColumn::iter_range`] this is the prefix at the
    /// range's start, already paid for by the construction's tree descent.
    #[inline]
    pub fn total(&self) -> T::Prefix {
        self.total.clone()
    }

    /// Zero the running total at the current position without moving
    /// the iterator: subsequent [`total()`](Self::total)s and yielded
    /// [`PrefixedValue`]s are relative to here. Useful when the iterator
    /// tracks running totals over a sub-portion of the column.
    ///
    /// Only the accumulator is affected — position, window and seek
    /// behaviour are unchanged ([`advance_prefix`](Self::advance_prefix)
    /// still interprets its argument as units past the current
    /// position, and slab jumps in `nth` carry the offset).
    pub fn reset_prefix(&mut self) {
        self.base += &self.total;
        self.total = T::Prefix::default();
        self.base_at = self.inner.pos;
    }

    #[inline]
    pub fn items_left(&self) -> usize {
        self.inner.items_left
    }

    #[inline]
    pub fn end_pos(&self) -> usize {
        self.inner.pos + self.inner.items_left
    }

    pub fn set_max(&mut self, pos: usize) {
        self.inner.set_max(pos);
    }

    pub fn advance_by(&mut self, amount: usize) {
        if amount > 0 {
            self.nth(amount - 1);
        }
    }

    pub fn suspend(&self) -> PrefixIterState<T> {
        PrefixIterState {
            inner: self.inner.suspend(),
            base_at: self.base_at,
            _phantom: std::marker::PhantomData,
        }
    }

    /// Move the iterator window to `range` and return the item at `range.start`.
    ///
    /// After this call the iterator yields items from `range.start + 1`
    /// through `range.end - 1`.
    ///
    /// Panics if `range.start < self.pos()`.
    pub fn shift_next(&mut self, range: std::ops::Range<usize>) -> Option<PrefixedValue<'a, T>> {
        assert!(range.start >= self.pos());
        self.set_max(range.end);
        self.nth(range.start - self.pos())
    }

    /// Adapt into an iterator of plain value [`Run`]s, discarding the
    /// running prefix; use [`next_run`](Self::next_run) for prefixed runs.
    pub fn runs(self) -> crate::column::Runs<'a, T, C> {
        crate::column::Runs(self.inner)
    }

    /// Next run of identical values as a [`PrefixedValue`] describing the
    /// run's final item: `total()` is the sum through the end of the run.
    pub fn next_run(&mut self) -> Option<Run<PrefixedValue<'a, T>>> {
        let run = self.inner.next_run()?;
        T::accumulate_run(&mut self.total, &run);
        Some(Run {
            count: run.count,
            value: PrefixedValue {
                value: run.value,
                total: self.total.clone(),
            },
        })
    }

    /// Advance so that the next item returned is the one at `target`
    /// (a no-op if the iterator is already at or past it): the running
    /// total is then the sum of the items before it.
    pub fn advance_to(&mut self, target: usize) {
        if target > self.pos() {
            self.nth(target - self.pos() - 1);
        }
    }

    /// Reposition the iterator window to `range`.
    ///
    /// After this call the iterator yields the items in `range` and then
    /// returns `None`. Equivalent to `set_max(range.end)` followed by
    /// `advance_to(range.start)`. It moves only forwards: if `range`
    /// starts before [`pos`](Self::pos), it yields the items from `pos()`
    /// to `range.end`.
    pub fn shift(&mut self, range: std::ops::Range<usize>) {
        self.set_max(range.end);
        self.advance_to(range.start);
    }

    /// The accumulated prefix over all items before the current position —
    /// i.e. the exclusive prefix of the item that `next()` would yield.
    pub fn prefix(&self) -> T::Prefix {
        self.total.clone()
    }

    pub fn delta_nth(&mut self, n: usize) -> Option<PrefixSeek<'a, T>> {
        let base = self.total.clone();
        let pv = self.nth(n)?;
        let pos = self.pos() - 1;
        Some(PrefixSeek {
            pos,
            delta: pv.prefix() - base, // prefix consumed before the item
            pv,
        })
    }
}

impl<'a, T: PrefixValue, C: Codec> PrefixIter<'a, T, C>
where
    T::Prefix: UnsignedPrefix + Div<Output = T::Prefix> + TryInto<usize> + TryFrom<usize> + Ord,
{
    /// Advance **past** `n` prefix units (cumulative sum) and return the
    /// item landed on — i.e. the item containing unit `n + 1`.
    ///
    /// Boundary contract (automerge's text indexing depends on this): with
    /// unit widths `[1, 1, 1]`, `advance_prefix(0)` lands on item 0 and
    /// `advance_prefix(1)` lands on item **1** — passing item 0's single
    /// unit lands *past* it.  An item whose cumulative sum exactly equals
    /// `n` is skipped, not returned.
    pub fn advance_prefix(&mut self, n: T::Prefix) -> Option<PrefixSeek<'a, T>> {
        // this does an O(slabs) lookup even if the destination is on the current slab
        // if we stored slab_prefix on the iterator we could avoid that
        // but doing so would require an O(slab) lookup on each slab change
        // unless we had an Iterator<Item=(slab,prefix)> instead of doing a slab_index +=1
        // currently this isnt a bottleneck anywhere so not a big deal
        // a default iterator has no column: it is empty, as for `next`
        let col = self.col?;
        // get_index_for_total works in absolute prefixes: undo any
        // reset_prefix offset before seeking the tree. A target past the
        // prefix type's limit is past every item.
        let one = T::Prefix::try_from(1).unwrap_or_default();
        let seek_target = UnsignedPrefix::checked_add(self.total + self.base, n)
            .and_then(|target| UnsignedPrefix::checked_add(target, one));
        let target_pos = match seek_target {
            Some(seek_target) => col.get_index_for_total(seek_target),
            None => col.len(),
        };

        if target_pos < self.inner.pos || target_pos >= self.inner.pos + self.inner.items_left {
            if self.inner.items_left > 0 {
                self.nth(self.inner.items_left - 1);
            }
            return None;
        }

        self.delta_nth(target_pos - self.inner.pos)
    }
}

// ── PrefixIterState ────────────────────────────────────────────────────────

pub struct PrefixIterState<T: PrefixValue> {
    inner: IterState,
    /// where the running total counts from (see `PrefixIter::reset_prefix`)
    base_at: usize,
    _phantom: std::marker::PhantomData<T>,
}

impl<T: PrefixValue> PrefixIterState<T> {
    pub fn try_resume<'a, C: Codec>(
        &self,
        column: &'a PrefixColumn<T, C>,
    ) -> Result<PrefixIter<'a, T, C>, crate::PackError> {
        let inner = self.inner.try_resume(column.values())?;
        // the running total is this column's, from the position it counts
        // from (a state from another column has another's sums)
        let base = column.get_prefix(self.base_at);
        let total = column.get_prefix(inner.pos()) - base.clone();
        Ok(PrefixIter {
            col: Some(column),
            inner,
            total,
            base,
            base_at: self.base_at,
        })
    }
}

// ── Cursor ──────────────────────────────────────────────────────────────────

impl<T: PrefixValue, C: Codec> PrefixColumn<T, C> {
    /// Open a forward-only read/write cursor at the start of the column
    /// — see [`Column::edit`]. The prefix sums ride the slab weights the
    /// cursor reconciles anyway, so they need no separate maintenance.
    pub fn edit(
        &mut self,
    ) -> crate::edit::Edit<
        '_,
        T,
        C,
        PrefixWeightFn<T>,
        crate::btree::SlabBTree<PrefixSlabWeight<T::Prefix>>,
    > {
        self.col.edit()
    }

    /// [`edit`](Self::edit) starting at original position `at`.
    pub fn edit_at(
        &mut self,
        at: usize,
    ) -> crate::edit::Edit<
        '_,
        T,
        C,
        PrefixWeightFn<T>,
        crate::btree::SlabBTree<PrefixSlabWeight<T::Prefix>>,
    > {
        self.col.edit_at(at)
    }
}

// ── Trait impls ─────────────────────────────────────────────────────────────

impl<T: PrefixValue, C: Codec> FromIterator<T> for PrefixColumn<T, C> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self::from_values(iter.into_iter().collect())
    }
}

impl<V, T: PrefixValue, C: Codec> Extend<V> for PrefixColumn<T, C>
where
    V: crate::AsColumnRef<T>,
{
    fn extend<I: IntoIterator<Item = V>>(&mut self, iter: I) {
        let len = self.col.len();
        self.col
            .splice_inner(len, 0, iter.into_iter().map(|v| (v, 1)));
    }
}

impl<'a, T: PrefixValue, C: Codec> IntoIterator for &'a PrefixColumn<T, C> {
    type Item = PrefixedValue<'a, T>;
    type IntoIter = PrefixIter<'a, T, C>;

    fn into_iter(self) -> PrefixIter<'a, T, C> {
        self.iter()
    }
}

// ── Tests ───────────────────────────────────────────────────────────────────

/// Streaming prefix-column load — see [`PrefixColumn::load_iter`].
pub struct PrefixColumnLoadIter<'a, T: PrefixValue, C: Codec = Leb128>(
    crate::column::ColumnLoadIter<'a, T, C, PrefixWeightFn<T>>,
);

impl<'a, T: PrefixValue, C: Codec> PrefixColumnLoadIter<'a, T, C> {
    /// The next canonical run, or `None` at end of input.
    pub fn try_next_run(&mut self) -> Result<Option<crate::Run<T::Get<'a>>>, crate::PackError> {
        self.0.try_next_run()
    }

    /// Drain and validate whatever was not pulled, apply the length check
    /// from the load options, and return the finished column.
    pub fn finalize(self) -> Result<PrefixColumn<T, C>, crate::PackError> {
        Ok(PrefixColumn::from_column(self.0.finalize()?))
    }

    /// [`finalize`](Self::finalize), also returning the number of bytes
    /// read.
    pub fn finalize_counted(self) -> Result<(PrefixColumn<T, C>, usize), crate::PackError> {
        let (col, read) = self.0.finalize_counted()?;
        Ok((PrefixColumn::from_column(col), read))
    }
}

impl<'a, T: PrefixValue, C: Codec> crate::encoding::RunSrc<'a, T>
    for PrefixColumnLoadIter<'a, T, C>
{
    fn try_next_run(&mut self) -> Result<Option<crate::Run<T::Get<'a>>>, crate::PackError> {
        PrefixColumnLoadIter::try_next_run(self)
    }
}

#[cfg(test)]
mod tests {
    use crate::prefix::PrefixColumn;
    use crate::{Iter, Shiftable};

    use super::PrefixIter;

    #[test]
    fn advancing_a_default_prefix_iterator_finds_nothing() {
        let mut it = PrefixIter::<u64>::default();
        assert!(it.advance_prefix(0).is_none());
        assert!(it.advance_prefix(5).is_none());
        assert!(it.next().is_none());
    }

    // A default iterator has no column. Widened with `set_max`, its window
    // reaches past the (empty) column's end, and `nth` used to panic
    // looking for the column. It must return `None`, as `next` does.

    #[derive(Clone, Debug)]
    enum Op {
        SetMax(usize),
        Nth(usize),
        Next,
        Shift(std::ops::Range<usize>),
    }

    fn op() -> impl proptest::strategy::Strategy<Value = Op> {
        use proptest::prelude::*;
        prop_oneof![
            (0..20usize).prop_map(Op::SetMax),
            (0..20usize).prop_map(Op::Nth),
            Just(Op::Next),
            (0..10usize, 0..10usize).prop_map(|(a, n)| Op::Shift(a..a + n)),
        ]
    }

    /// Run `ops` on the default iterator `it`: it yields nothing and stays
    /// at position 0, however its window is moved.
    fn stays_empty<I: Shiftable>(
        mut it: I,
        ops: &[Op],
    ) -> Result<I, proptest::test_runner::TestCaseError> {
        use proptest::prop_assert;
        for op in ops {
            match op {
                Op::SetMax(m) => it.set_max(*m),
                Op::Nth(n) => prop_assert!(it.nth(*n).is_none(), "{:?}", ops),
                Op::Next => prop_assert!(it.next().is_none(), "{:?}", ops),
                Op::Shift(r) => it.shift(r.clone()),
            }
            prop_assert!(it.get_pos() == 0, "pos {} after {:?}", it.get_pos(), ops);
        }
        Ok(it)
    }

    proptest::proptest! {
        #[test]
        fn a_default_iterator_yields_nothing(
            ops in proptest::collection::vec(op(), 0..8),
        ) {
            stays_empty(Iter::<u64>::default(), &ops)?;
            let it = stays_empty(PrefixIter::<u64>::default(), &ops)?;
            proptest::prop_assert_eq!(it.total(), 0, "{:?}", ops);
        }
    }

    #[test]
    fn reset_prefix_tracks_subportion_totals() {
        // enough values for several slabs so nth's slab jumps are hit
        let values: Vec<u64> = (0..2000).map(|i| (i % 13) + 1).collect();
        let col = PrefixColumn::<u64>::from_values(values.clone());

        // reset mid-column: totals become relative to the reset point
        let mut it = col.iter();
        it.advance_by(100);
        assert_eq!(it.total(), col.get_prefix(100));
        it.reset_prefix();
        assert_eq!(it.total(), 0);
        assert_eq!(it.pos(), 100, "reset must not move the iterator");

        // sequential next(): running totals of values[100..]
        let mut expect = 0u128;
        for (i, pv) in (&mut it).take(50).enumerate() {
            expect += values[100 + i] as u128;
            assert_eq!(pv.total(), expect, "at offset {i}");
        }

        // a far nth crosses slab boundaries: the tree's absolute prefix
        // must be re-based, not clobber the relative total
        let hop = 1500;
        let pv = it.nth(hop - 1).unwrap();
        let expect: u128 = values[100..100 + 50 + hop].iter().map(|v| *v as u128).sum();
        assert_eq!(pv.total(), expect, "relative total lost across slab jump");
        assert_eq!(it.total(), expect);

        // double reset composes
        it.reset_prefix();
        assert_eq!(it.total(), 0);
        let pv = it.next().unwrap();
        assert_eq!(pv.total(), values[it.pos() - 1] as u128);
    }

    #[test]
    fn reset_prefix_advance_prefix_still_absolute_safe() {
        let values: Vec<u64> = vec![1; 1000];
        let col = PrefixColumn::<u64>::from_values(values);

        // reference: no reset
        let mut a = col.iter();
        a.advance_by(200);
        let ra = a.advance_prefix(300).unwrap();

        // with reset: advance_prefix must land on the same item
        let mut b = col.iter();
        b.advance_by(200);
        b.reset_prefix();
        let rb = b.advance_prefix(300).unwrap();

        assert_eq!(ra.pos, rb.pos);
        assert_eq!(ra.delta, rb.delta, "delta is relative either way");
        assert_eq!(a.pos(), b.pos());
        // totals differ by exactly the prefix at the reset point
        assert_eq!(
            ra.pv.total() - rb.pv.total(),
            col.get_prefix(200),
            "reset offset"
        );
    }

    #[test]
    fn reset_prefix_survives_suspend_resume() {
        let values: Vec<u64> = (0..600).map(|i| i + 1).collect();
        let col = PrefixColumn::<u64>::from_values(values.clone());

        let mut it = col.iter();
        it.advance_by(50);
        it.reset_prefix();
        it.advance_by(10);
        let expect = it.total();

        let mut resumed = it.suspend().try_resume(&col).unwrap();
        assert_eq!(resumed.total(), expect);
        // and the offset still applies across a post-resume slab jump
        let pv = resumed.nth(400).unwrap();
        let want: u128 = values[50..50 + 10 + 401].iter().map(|v| *v as u128).sum();
        assert_eq!(pv.total(), want);
    }

    #[test]
    fn iter_total_is_prefix_at_range_start() {
        let values: Vec<u64> = (0..500).map(|i| i % 7).collect();
        let col = PrefixColumn::<u64>::from_values(values);
        for i in 0..=col.len() {
            assert_eq!(
                col.iter_range(i..col.len()).total(),
                col.get_prefix(i),
                "iter_range({i}..).total() != get_prefix({i})",
            );
        }
    }

    fn parity_check(values: Vec<u64>) {
        let col = PrefixColumn::<u64>::from_values(values.clone());
        let tree = PrefixColumn::<u64>::from_values(values.clone());
        let n = values.len();

        assert_eq!(tree.len(), col.len());
        assert_eq!(tree.save(), col.save());

        for i in 0..=n {
            assert_eq!(
                tree.get_prefix(i),
                col.get_prefix(i),
                "get_prefix({i}) mismatch",
            );
        }

        for lo in 0..=n {
            for hi in lo..=n {
                assert_eq!(
                    tree.sum_range(lo..hi),
                    col.sum_range(lo..hi),
                    "sum_range({lo}..{hi}) mismatch",
                );
            }
        }

        let total: u128 = values.iter().map(|&v| v as u128).sum();
        for target in 0..=total + 2 {
            assert_eq!(
                tree.get_index_for_prefix(target),
                col.get_index_for_prefix(target),
                "get_index_for_prefix({target}) mismatch",
            );
        }
    }

    #[test]
    fn empty_parity() {
        parity_check(vec![]);
    }

    #[test]
    fn single_parity() {
        parity_check(vec![42]);
    }

    #[test]
    fn small_sequential_parity() {
        parity_check((1..=20).collect());
    }

    #[test]
    fn duplicates_parity() {
        parity_check(vec![5; 50]);
    }

    #[test]
    fn mixed_parity() {
        parity_check(vec![1, 100, 2, 200, 3, 300, 4, 400, 5, 500]);
    }

    #[test]
    fn many_slabs_parity() {
        let values: Vec<u64> = (0..5_000).map(|i| (i * 3) as u64 + 1).collect();
        let col = PrefixColumn::<u64>::from_values(values.clone());
        let tree = PrefixColumn::<u64>::from_values(values);
        assert_eq!(tree.len(), col.len());
        for i in [0usize, 1, 100, 500, 2500, 4999, 5000] {
            assert_eq!(tree.get_prefix(i), col.get_prefix(i));
        }
        let grand_total: u128 = col.get_prefix(col.len());
        for t in [
            1u128,
            100,
            10_000,
            grand_total / 2,
            grand_total,
            grand_total + 1,
        ] {
            assert_eq!(
                tree.get_index_for_prefix(t),
                col.get_index_for_prefix(t),
                "target={t}",
            );
        }
    }

    #[test]
    fn mutations_parity() {
        let mut col = PrefixColumn::<u64>::from_values((1..=20).collect());
        let mut tree = PrefixColumn::<u64>::from_values((1..=20).collect());

        col.insert(5, 100u64);
        tree.insert(5, 100u64);
        for i in 0..=col.len() {
            assert_eq!(tree.get_prefix(i), col.get_prefix(i));
        }

        col.remove(10);
        tree.remove(10);
        for i in 0..=col.len() {
            assert_eq!(tree.get_prefix(i), col.get_prefix(i));
        }

        col.splice(3, 4, vec![50u64, 60, 70]);
        tree.splice(3, 4, vec![50u64, 60, 70]);
        assert_eq!(tree.len(), col.len());
        for i in 0..=col.len() {
            assert_eq!(tree.get_prefix(i), col.get_prefix(i), "i={i}");
        }

        let n = col.len();
        assert_eq!(tree.get_prefix(n), col.get_prefix(n));
    }

    #[test]
    fn fuzz_mutation_parity() {
        use rand::{RngExt, SeedableRng};

        let mut rng = rand::rngs::SmallRng::seed_from_u64(0xCAFE);
        let init: Vec<u64> = (0..50).map(|_| rng.random_range(1..=100)).collect();
        let mut col = PrefixColumn::<u64>::from_values(init.clone());
        let mut tree = PrefixColumn::<u64>::from_values(init);

        for _ in 0..500 {
            let op = rng.random_range(0..3);
            let len = col.len();
            match op {
                0 => {
                    let at = rng.random_range(0..=len);
                    let v = rng.random_range(1..=100);
                    col.insert(at, v);
                    tree.insert(at, v);
                }
                1 if len > 0 => {
                    let at = rng.random_range(0..len);
                    col.remove(at);
                    tree.remove(at);
                }
                _ if len > 0 => {
                    let at = rng.random_range(0..len);
                    let del = rng.random_range(1..=(len - at).min(4));
                    let count = rng.random_range(1..=4);
                    let new: Vec<u64> = (0..count).map(|_| rng.random_range(1..=100)).collect();
                    col.splice(at, del, new.clone());
                    tree.splice(at, del, new);
                }
                _ => {}
            }
            assert_eq!(tree.len(), col.len());
            for probe in [0, tree.len() / 2, tree.len()] {
                assert_eq!(tree.get_prefix(probe), col.get_prefix(probe));
            }
        }
    }

    // A prefix column's sums are kept in `T::Prefix`, which for `u32` (and
    // `NonZeroU32`, and their `Option`s) is a `u64`. A run is cheap to
    // encode, so a few bytes can hold values whose sum overflows it:
    // loading them panicked in debug builds, and in release builds gave a
    // column whose prefix sums had wrapped. `load` now rejects them.

    /// Runs of values small and near `u32::MAX`, some longer than 2^32,
    /// so that a few can overflow a `u64` sum, alone or together.
    #[cfg(target_pointer_width = "64")]
    fn long_runs() -> impl proptest::strategy::Strategy<Value = Vec<(u32, usize)>> {
        proptest::collection::vec(
            (
                proptest::sample::select(vec![1u32, 7, u32::MAX - 1, u32::MAX]),
                proptest::sample::select(vec![1usize, 1 << 26, 1 << 32, (1 << 32) + 1, 1 << 40]),
            ),
            1..5,
        )
    }

    /// Whether `load` gives a column with `want` as its total (`None`: an
    /// overflowing sum, which it must reject).
    #[cfg(target_pointer_width = "64")]
    fn loads_with_total<T: super::PrefixValue<Prefix = u64>>(
        load: Result<PrefixColumn<T>, crate::PackError>,
        want: Option<u64>,
    ) -> Result<(), proptest::test_runner::TestCaseError> {
        match (load, want) {
            (Ok(col), Some(want)) => {
                proptest::prop_assert_eq!(col.get_total(col.len() - 1), want);
            }
            (Err(crate::PackError::InvalidValue(_)), None) => {}
            (load, want) => {
                let load = load.map(|c| c.get_total(c.len() - 1));
                proptest::prop_assert!(false, "loaded {:?}, want {:?}", load, want);
            }
        }
        Ok(())
    }

    #[cfg(target_pointer_width = "64")]
    proptest::proptest! {
        /// Every load path takes the data exactly when its sum fits a
        /// `u64`, a slab's alone or the slabs' together, and then has that
        /// sum as its total: for `u32`, `Option<u32>` (nulls add nothing)
        /// and `NonZeroU32` columns.
        #[test]
        fn prefix_load_rejects_sums_that_overflow(
            runs in long_runs(),
            nulls in proptest::collection::vec(proptest::prelude::any::<bool>(), 5),
        ) {
            use crate::encoder::RleEncoder;
            use crate::prefix::PrefixWeightFn;
            use crate::{Leb128, LoadOpts};
            use std::num::NonZeroU32;

            let fits = |sum: u128| u64::try_from(sum).ok();
            let sum: u128 = runs.iter().map(|&(v, n)| v as u128 * n as u128).sum();

            let mut e = RleEncoder::<u32>::new();
            for &(v, n) in &runs {
                e.append_n(v, n);
            }
            let bytes = e.save();
            loads_with_total(PrefixColumn::<u32>::load(&bytes), fits(sum))?;
            // in one slab, and in a slab per run, whose sums can each fit
            // while their total doesn't
            for max_seg in [crate::column::DEFAULT_MAX_SEG, 2] {
                let opts = || LoadOpts::new().with_max_segments(max_seg);
                loads_with_total(PrefixColumn::<u32>::load_with(&bytes, opts()), fits(sum))?;
                let iter = PrefixColumn::<u32>::load_iter(&bytes, opts());
                loads_with_total(iter.finalize(), fits(sum))?;
                let col = crate::Column::<u32, Leb128, PrefixWeightFn<u32>>::load_with(&bytes, opts());
                proptest::prop_assert_eq!(col.is_ok(), fits(sum).is_some());
            }

            let mut e = RleEncoder::<NonZeroU32>::new();
            for &(v, n) in &runs {
                e.append_n(NonZeroU32::new(v).unwrap(), n);
            }
            loads_with_total(PrefixColumn::<NonZeroU32>::load(&e.save()), fits(sum))?;

            let mut e = RleEncoder::<Option<u32>>::new();
            let mut sum = 0u128;
            for (&(v, n), &null) in runs.iter().zip(&nulls) {
                let v = (!null).then_some(v);
                e.append_n(v, n);
                sum += v.unwrap_or(0) as u128 * n as u128;
            }
            loads_with_total(PrefixColumn::<Option<u32>>::load(&e.save()), fits(sum))?;
        }
    }

    // `PrefixColumn<T, C>::load_iter` returned a `PrefixColumnLoadIter<'a,
    // T>`, whose codec is the default, so a column with another codec was
    // decoded as LEB128: it failed or read wrong values.

    #[cfg(feature = "bijou64")]
    proptest::proptest! {
        /// A bijou64 prefix column saved and streamed back through
        /// `load_iter` holds its values and their sums, as `load` gives
        /// them.
        #[test]
        fn load_iter_decodes_with_the_columns_codec(
            values in proptest::collection::vec(
                proptest::prop_oneof![0u64..4, 0u64..1 << 20, 0u64..1 << 40],
                1..300,
            ),
            max_seg in proptest::sample::select(vec![2usize, 64]),
        ) {
            use crate::{Bijou64, LoadOpts};
            use proptest::prop_assert_eq;
            let bytes = PrefixColumn::<u64, Bijou64>::from_values(values.clone()).save();
            let opts = LoadOpts::new().with_max_segments(max_seg);
            let col = PrefixColumn::<u64, Bijou64>::load_iter(&bytes, opts).finalize();
            let col = match col {
                Ok(col) => col,
                Err(e) => return Err(proptest::test_runner::TestCaseError::fail(format!("{e:?}"))),
            };
            prop_assert_eq!(col.to_vec(), values.clone());
            let loaded = PrefixColumn::<u64, Bijou64>::load(&bytes).unwrap();
            for i in 0..=values.len() {
                prop_assert_eq!(col.get_prefix(i), loaded.get_prefix(i), "get_prefix({})", i);
            }
        }
    }

    // `get_total(index)` is `get_prefix(index + 1)`, which overflowed at
    // `usize::MAX`: a debug build panicked, and a release build answered
    // `get_prefix(0)`, nothing summed.

    proptest::proptest! {
        /// `get_total(i)` sums the values through `i`, or all of them for
        /// an `i` at or past the end, up to `usize::MAX`.
        #[test]
        fn get_total_sums_through_the_index(
            values in proptest::collection::vec(0u64..100, 0..200),
        ) {
            let col = PrefixColumn::<u64>::from_values(values.clone());
            let len = values.len();
            let indices = (0..len + 2).chain([usize::MAX - 1, usize::MAX]);
            for i in indices {
                let want: u128 = values.iter().take(i.saturating_add(1)).map(|&v| v as u128).sum();
                proptest::prop_assert_eq!(col.get_total(i), want, "get_total({}) of {:?}", i, values);
            }
        }
    }

    // `advance_prefix(n)` computed its target unit as `total + base + n +
    // 1` unchecked, which wrapped for an `n` near the prefix type's limit:
    // release builds landed on an early item, and debug builds panicked.

    #[derive(Clone, Debug)]
    enum Step {
        Next,
        ResetPrefix,
        AdvancePrefix(u64),
    }

    fn step() -> impl proptest::strategy::Strategy<Value = Step> {
        use proptest::strategy::Strategy;
        proptest::prop_oneof![
            proptest::strategy::Just(Step::Next),
            proptest::strategy::Just(Step::ResetPrefix),
            (0u64..8).prop_map(Step::AdvancePrefix),
            (0u64..3).prop_map(|k| Step::AdvancePrefix(u64::MAX - k)),
        ]
    }

    proptest::proptest! {
        /// Over steps of `next`, `reset_prefix` and `advance_prefix`, by
        /// small amounts and amounts near `u64::MAX`, a `u32` column's
        /// iterator lands on the item holding unit `n + 1` past its
        /// position, or runs to the end and returns `None` when there is
        /// none, as a model over the values does.
        #[test]
        fn advance_prefix_matches_a_model(
            values in proptest::collection::vec(0u32..4, 0..40),
            steps in proptest::collection::vec(step(), 0..12),
        ) {
            use proptest::prop_assert_eq;
            let col = PrefixColumn::<u32>::from_values(values.clone());
            let mut it = col.iter();
            let mut pos = 0;
            for s in &steps {
                match *s {
                    Step::Next => {
                        prop_assert_eq!(it.next().is_some(), pos < values.len(), "{:?}", steps);
                        pos = (pos + 1).min(values.len());
                    }
                    Step::ResetPrefix => it.reset_prefix(),
                    Step::AdvancePrefix(n) => {
                        // the first item whose units, from `pos` through
                        // it, number more than `n`
                        let mut sum = 0u128;
                        let want = (pos..values.len()).find(|&j| {
                            sum += values[j] as u128;
                            sum > n as u128
                        });
                        let got = it.advance_prefix(n).map(|s| s.pos);
                        prop_assert_eq!(got, want, "advance_prefix({}) in {:?}", n, steps);
                        pos = want.map_or(values.len(), |j| j + 1);
                    }
                }
                prop_assert_eq!(it.pos(), pos, "{:?}", steps);
            }
        }
    }

    #[derive(Clone, Debug)]
    enum PrefixStep {
        Next,
        Nth(usize),
        SetMax(usize),
        ResetPrefix,
    }

    fn prefix_step() -> impl proptest::strategy::Strategy<Value = PrefixStep> {
        use proptest::strategy::Strategy;
        let at = || proptest::prop_oneof![0usize..120, (0usize..3).prop_map(|k| usize::MAX - k)];
        proptest::prop_oneof![
            proptest::strategy::Just(PrefixStep::Next),
            at().prop_map(PrefixStep::Nth),
            at().prop_map(PrefixStep::SetMax),
            proptest::strategy::Just(PrefixStep::ResetPrefix),
        ]
    }

    // `PrefixIter::nth` past the column's end, in a window reaching past
    // it, consumed the rest of the column, but returned before setting
    // its running total, which kept the sum from before the jump.

    proptest::proptest! {
        /// Over steps of `next`, `nth`, `set_max` and `reset_prefix`,
        /// with amounts near the column's end and up to `usize::MAX`, a
        /// prefix iterator's position and running total match a model:
        /// the sum of the values from the last reset to the position.
        #[test]
        fn prefix_iter_steps_match_a_model(
            values in proptest::collection::vec(0u64..20, 0..100),
            max_seg in proptest::sample::select(vec![2usize, 4, 64]),
            steps in proptest::collection::vec(prefix_step(), 0..10),
        ) {
            use proptest::prop_assert_eq;
            let len = values.len();
            let mut col = PrefixColumn::<u64>::with_max_segments(max_seg);
            col.splice(0, 0, values.iter().copied());
            let mut it = col.iter();
            // the model: the next position, the window's end, and the
            // position the total counts from
            let (mut pos, mut max, mut base) = (0usize, len, 0usize);
            for step in &steps {
                let before = pos;
                match *step {
                    PrefixStep::Next | PrefixStep::Nth(_) => {
                        let n = if let PrefixStep::Nth(n) = *step { n } else { 0 };
                        let end = max.min(len);
                        let got = if let PrefixStep::Nth(n) = *step { it.nth(n) } else { it.next() };
                        match pos.checked_add(n).filter(|&at| at < end) {
                            Some(at) => {
                                pos = at + 1;
                                prop_assert_eq!(got.map(|v| v.value), Some(values[at]));
                            }
                            None => {
                                (pos, max) = (end.max(pos), end.max(pos));
                                proptest::prop_assert!(got.is_none());
                            }
                        }
                    }
                    PrefixStep::SetMax(m) => {
                        it.set_max(m);
                        max = m.max(pos);
                    }
                    PrefixStep::ResetPrefix => {
                        it.reset_prefix();
                        base = pos;
                    }
                }
                let total: u128 = values[base..pos].iter().map(|&v| v as u128).sum();
                prop_assert_eq!(it.pos(), pos, "{:?} from {} in {:?}", step, before, steps);
                prop_assert_eq!(it.total(), total, "{:?} from {} in {:?}", step, before, steps);
            }
        }
    }

    // `get_index_for_prefix` found the item within a run by a ceiling
    // division, `(remaining + p - 1) / p`, whose sum overflowed when the
    // column's sums came near the prefix type's limit.

    /// The first index whose exclusive prefix reaches `target`, over runs
    /// of `(value, count)`: 0 for a target of 0, one past the end for a
    /// target past the total.
    #[cfg(target_pointer_width = "64")]
    fn index_for_prefix(runs: &[(u32, usize)], target: u128) -> usize {
        if target == 0 {
            return 0;
        }
        let (mut acc, mut items) = (0u128, 0usize);
        for &(v, c) in runs {
            let v = v as u128;
            if v > 0 && acc + v * c as u128 >= target {
                return items + ((target - acc - 1) / v + 1) as usize;
            }
            acc += v * c as u128;
            items += c;
        }
        items + 1
    }

    #[cfg(target_pointer_width = "64")]
    proptest::proptest! {
        /// Over runs of zeros, small values and values near `u32::MAX`, up
        /// to 2^32 + 1 long so that the sums reach `u64::MAX`, in slabs
        /// large and small, `get_index_for_prefix` and
        /// `get_index_for_total` match a model for targets at, inside and
        /// either side of every run's bounds, and at the ends of `u64`.
        #[test]
        fn prefix_searches_match_a_model(
            runs in proptest::collection::vec(
                (
                    proptest::sample::select(vec![0u32, 1, 7, u32::MAX - 1, u32::MAX]),
                    proptest::sample::select(vec![1usize, 2, 3, 1 << 26, 1 << 32, (1 << 32) + 1]),
                ),
                0..5,
            ),
            max_seg in proptest::sample::select(vec![2usize, 4, 64]),
        ) {
            use proptest::prop_assert_eq;
            let total: u128 = runs.iter().map(|&(v, c)| v as u128 * c as u128).sum();
            proptest::prop_assume!(total <= u64::MAX as u128);
            let mut col = PrefixColumn::<u32>::with_max_segments(max_seg);
            col.splice_runs(0, 0, runs.iter().map(|&(value, count)| crate::Run { count, value }));

            let mut targets = vec![0u128, 1, total, total + 1, u64::MAX as u128 - 1, u64::MAX as u128];
            let mut acc = 0u128;
            for &(v, c) in &runs {
                let (v, c) = (v as u128, c as u128);
                targets.extend([acc, acc + 1, acc + v, acc + v + 1, (acc + v * c).saturating_sub(1), acc + v * c]);
                acc += v * c;
            }
            for t in targets {
                let Ok(target) = u64::try_from(t) else { continue };
                let want = index_for_prefix(&runs, t);
                prop_assert_eq!(col.get_index_for_prefix(target), want, "prefix {}", target);
                prop_assert_eq!(col.get_index_for_total(target), want.saturating_sub(1), "total {}", target);
            }
        }
    }

    // A resumed prefix iterator restored the running total it saved, so a
    // state from another column loaded alike reported that column's sums.
    // And after `reset_prefix`, the offset it saved, the first column's
    // sum to the reset, could exceed the other column's sum: resuming
    // underflowed.

    proptest::proptest! {
        /// A prefix iterator suspended on one column and resumed on
        /// another loaded alike, or on its own, reports the running total
        /// of the column it resumed on: the sum of its values from the
        /// position of the last `reset_prefix`, if any, to the position.
        #[test]
        fn a_resumed_prefix_iterator_sums_its_own_column(
            a in proptest::collection::vec(0u64..20, 0..40),
            b in proptest::collection::vec(0u64..20, 0..40),
            max_seg in proptest::sample::select(vec![2usize, 4]),
            n in 0usize..45,
            reset in proptest::option::of(0usize..45),
        ) {
            use proptest::prop_assert_eq;
            let load = |values: &[u64]| {
                let bytes = crate::Column::<u64>::from_values(values.to_vec()).save();
                let opts = crate::LoadOpts::new().with_max_segments(max_seg);
                PrefixColumn::<u64>::load_with(&bytes, opts).unwrap()
            };
            let (col_a, col_b) = (load(&a), load(&b));
            let mut it = col_a.iter();
            // where the running total counts from
            let mut from = 0;
            if let Some(r) = reset {
                it.advance_to(r.min(n));
                it.reset_prefix();
                from = it.pos();
            }
            it.advance_to(n);
            // the state keeps its window, which ends at the first column's end
            let end = it.end_pos();
            let state = it.suspend();
            for (col, values) in [(&col_a, &a), (&col_b, &b)] {
                let Ok(mut it) = state.try_resume(col) else { continue };
                let pos = it.pos().min(values.len());
                let from = from.min(values.len());
                let sum = |to: usize| values[from..to].iter().map(|&v| v as u128).sum::<u128>();
                prop_assert_eq!(it.total(), sum(pos), "at {} of {:?}", pos, values);
                if pos < end.min(values.len()) {
                    prop_assert_eq!(it.next().map(|v| v.total()), Some(sum(pos + 1)));
                }
            }
        }
    }

    // Loading rejects prefix data whose sums overflow `T::Prefix`, but
    // edits and builds made such columns unchecked: release builds
    // wrapped the sums, and debug builds panicked partway through.

    /// A run count: a few, or past `u32::MAX`, where a `u32` column's sums
    /// can overflow `u64`.
    fn psum_count() -> impl proptest::strategy::Strategy<Value = usize> {
        proptest::prop_oneof![
            1usize..3,
            proptest::sample::select(vec![1usize << 32, 1 << 33])
        ]
    }

    fn psum_value() -> impl proptest::strategy::Strategy<Value = u32> {
        proptest::sample::select(vec![0u32, 1, u32::MAX - 1, u32::MAX])
    }

    #[derive(Clone, Debug)]
    enum PsumEdit {
        Runs(proptest::sample::Index, Vec<(u32, usize)>),
        Insert(proptest::sample::Index, u32),
        Push(u32),
        Cursor(proptest::sample::Index, u32, usize),
        Remove(proptest::sample::Index, usize),
    }

    fn psum_edit() -> impl proptest::strategy::Strategy<Value = PsumEdit> {
        use proptest::prelude::*;
        let at = any::<proptest::sample::Index>;
        prop_oneof![
            (
                at(),
                proptest::collection::vec((psum_value(), psum_count()), 1..4)
            )
                .prop_map(|(i, r)| PsumEdit::Runs(i, r)),
            (at(), psum_value()).prop_map(|(i, v)| PsumEdit::Insert(i, v)),
            psum_value().prop_map(PsumEdit::Push),
            (at(), psum_value(), psum_count()).prop_map(|(i, v, n)| PsumEdit::Cursor(i, v, n)),
            (at(), psum_count()).prop_map(|(i, n)| PsumEdit::Remove(i, n)),
        ]
    }

    /// `runs` (value, count) with `new` spliced in at item `at`, after
    /// deleting `del` items there.
    fn splice_psum_runs(runs: &mut Vec<(u32, u128)>, at: u128, del: u128, new: &[(u32, u128)]) {
        let mut out = vec![];
        let (mut pos, mut inserted) = (0u128, false);
        let put = |out: &mut Vec<(u32, u128)>, run: (u32, u128)| {
            if run.1 > 0 {
                out.push(run);
            }
        };
        for &(v, n) in runs.iter() {
            let (start, end) = (pos, pos + n);
            pos = end;
            // the part before `at`, the deleted part, and the part after
            put(&mut out, (v, n.min(at.saturating_sub(start))));
            if !inserted && at <= end {
                for &r in new {
                    put(&mut out, r);
                }
                inserted = true;
            }
            let kept_from = start.max(at + del);
            put(&mut out, (v, end.saturating_sub(kept_from).min(n)));
        }
        if !inserted {
            for &r in new {
                put(&mut out, r);
            }
        }
        *runs = out;
    }

    /// Run `f`, a write. A panic must say a prefix sum overflows, and is
    /// returned as `Err`.
    fn psum_check<R>(f: impl FnOnce() -> R + std::panic::UnwindSafe) -> Result<R, ()> {
        std::panic::catch_unwind(f).map_err(|e| {
            let msg = e
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| e.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            assert!(
                msg.contains("prefix sum overflows"),
                "unexpected panic: {msg}"
            );
        })
    }

    #[cfg(target_pointer_width = "64")]
    proptest::proptest! {
        /// Spliced runs, inserts, pushes, a cursor's inserted runs and
        /// removes on a `u32` prefix column, with runs longer than
        /// `u32::MAX`, panic exactly when its total would pass `u64::MAX`.
        /// Otherwise its total at the end of every run is the model's,
        /// and it saves and loads with them.
        #[test]
        fn prefix_edits_reject_overflowing_sums(
            edits in proptest::collection::vec(psum_edit(), 1..5),
            max_seg in proptest::sample::select(vec![2usize, 64]),
        ) {
            use proptest::prop_assert_eq;
            use std::panic::AssertUnwindSafe;
            let fits = |runs: &[(u32, u128)]| {
                runs.iter().map(|&(v, n)| v as u128 * n).sum::<u128>() <= u64::MAX as u128
            };
            let mut col = PrefixColumn::<u32>::with_max_segments(max_seg);
            let mut runs: Vec<(u32, u128)> = vec![];
            for edit in &edits {
                let len: u128 = runs.iter().map(|r| r.1).sum();
                let at = |i: &proptest::sample::Index| i.index(len as usize + 1);
                let mut want = runs.clone();
                let done = match edit {
                    PsumEdit::Runs(i, new) => {
                        let at = at(i);
                        let new128: Vec<_> = new.iter().map(|&(v, n)| (v, n as u128)).collect();
                        splice_psum_runs(&mut want, at as u128, 0, &new128);
                        let new: Vec<_> = new.iter().map(|&(v, n)| crate::Run { count: n, value: v }).collect();
                        psum_check(AssertUnwindSafe(|| col.splice_runs(at, 0, new)))
                    }
                    PsumEdit::Insert(i, v) => {
                        let at = at(i);
                        splice_psum_runs(&mut want, at as u128, 0, &[(*v, 1)]);
                        psum_check(AssertUnwindSafe(|| col.insert(at, *v)))
                    }
                    PsumEdit::Push(v) => {
                        splice_psum_runs(&mut want, len, 0, &[(*v, 1)]);
                        psum_check(AssertUnwindSafe(|| col.push(*v)))
                    }
                    PsumEdit::Cursor(i, v, n) => {
                        let at = at(i);
                        splice_psum_runs(&mut want, at as u128, 0, &[(*v, *n as u128)]);
                        psum_check(AssertUnwindSafe(|| {
                            let mut e = col.edit();
                            e.seek(at);
                            e.insert_run(*v, *n);
                            e.finish();
                        }))
                    }
                    PsumEdit::Remove(_, _) if len == 0 => continue,
                    PsumEdit::Remove(i, n) => {
                        let at = i.index(len as usize);
                        let n = (*n as u128).min(len - at as u128);
                        splice_psum_runs(&mut want, at as u128, n, &[]);
                        psum_check(AssertUnwindSafe(|| col.remove_n(at, n as usize)))
                    }
                };
                prop_assert_eq!(done.is_ok(), fits(&want), "{:?} on {:?}", edit, runs);
                if done.is_err() {
                    break;
                }
                runs = want;
                let (mut end, mut total) = (0u128, 0u128);
                let saved = PrefixColumn::<u32>::load(&col.save()).unwrap();
                for &(v, n) in &runs {
                    end += n;
                    total += v as u128 * n;
                    let at = end as usize - 1;
                    prop_assert_eq!(col.get_total(at) as u128, total, "at {} of {:?}", at, runs);
                    prop_assert_eq!(saved.get_total(at) as u128, total);
                }
                prop_assert_eq!(col.len() as u128, end);
            }
        }
    }

    /// `Column::fill` with prefix weights checks its one run's sum.
    #[cfg(target_pointer_width = "64")]
    #[test]
    #[should_panic(expected = "prefix sum overflows")]
    fn a_filled_prefix_column_overflowing_its_sums_panics() {
        crate::Column::<u32, crate::Leb128, super::PrefixWeightFn<u32>>::fill(1 << 33, u32::MAX);
    }

    /// An encoder's `into_column` with prefix weights checks its slabs'
    /// total, which overflows here though each slab's sum fits.
    #[cfg(target_pointer_width = "64")]
    #[test]
    #[should_panic(expected = "prefix sum overflows")]
    fn an_encoded_prefix_column_overflowing_its_sums_panics() {
        use crate::EncoderApi;
        let mut e = crate::encoder::RleEncoder::<u32>::new().with_max_segments(2);
        e.append_n(u32::MAX, 1 << 32);
        e.append(0);
        e.append_n(u32::MAX - 1, 1 << 32);
        let _: crate::Column<u32, crate::Leb128, super::PrefixWeightFn<u32>> = e.into_column();
    }
}
