mod decoder;
pub mod indexed;
pub use decoder::DeltaDecoder;

use crate::column::{normalize_range_max, Iter, IterState};
use crate::encoder::RleEncoderState;
use crate::{Codec, Leb128};
use std::fmt::Debug;
use std::marker::PhantomData;
use std::ops::Range;

use crate::column::Column;
use crate::LoadOpts;
use crate::PackError;
pub use indexed::IndexedDeltaWeightFn;

// ── DeltaValue trait ────────────────────────────────────────────────────────

/// Sealed inner storage type of a [`DeltaColumn`]: `i64` when `T` is
/// non-nullable, `Option<i64>` when nullable. The wire format is
/// identical either way (nullable RLE of `i64` deltas — a non-nullable
/// column simply never contains null runs, and `Column<i64>` *rejects*
/// them at decode). Delta logic is written against `to_opt`/`from_opt`;
/// for `i64` the null branches are statically dead and compile away,
/// which removes the `Option` widening tax (16-byte values, per-run
/// discriminant compares) from non-nullable columns.
pub trait DeltaInner:
    crate::RleValue
    + crate::ColumnValueRef<Encoding<Leb128> = crate::RleEncoding<Self, Leb128>>
    + crate::AsColumnRef<Self>
    + crate::sealed::Sealed
    + Copy
    + Debug
    + Sized
    + 'static
{
    /// View a decoded value as an optional delta.
    fn to_opt(v: Self::Get<'_>) -> Option<i64>;
    /// Build a storable value from an optional delta. `None` means null —
    /// unreachable for `i64`, whose columns cannot contain nulls.
    fn from_opt(v: Option<i64>) -> Self;
}

impl crate::sealed::Sealed for i64 {}
impl crate::sealed::Sealed for Option<i64> {}

impl DeltaInner for i64 {
    #[inline]
    fn to_opt(v: i64) -> Option<i64> {
        Some(v)
    }
    #[inline]
    fn from_opt(v: Option<i64>) -> i64 {
        v.expect("null delta in a non-nullable delta column")
    }
}

impl DeltaInner for Option<i64> {
    #[inline]
    fn to_opt(v: Option<i64>) -> Option<i64> {
        v
    }
    #[inline]
    fn from_opt(v: Option<i64>) -> Option<i64> {
        v
    }
}

/// Trait for value types that can be stored in a delta-encoded column.
///
/// Deltas are stored internally as [`Self::Inner`] (`i64` for
/// non-nullable types, `Option<i64>` for nullable ones); this trait maps
/// `T` to and from that inner representation.
///
/// # Value domain
///
/// All realized values in a column must lie within a 2^63-wide range —
/// for unsigned types that means `< 2^63`.  This is not an accumulator
/// limitation but the wire format's closure boundary: deltas are stored
/// as `i64`, and deleting an element makes its two neighbours adjacent,
/// so *any* pair of values in the column may end up needing their
/// difference encoded as a single delta.  If values could span 2^63 or
/// more, a deletion could produce a delta that doesn't fit the wire
/// format.
///
/// Unsigned [`to_i64`](Self::to_i64) implementations **panic** outside
/// this domain (a precondition violation on the writer's own data);
/// [`load`](DeltaColumn::load) **rejects** out-of-domain data with an
/// error (untrusted bytes must never panic).
pub trait DeltaValue: Copy + PartialEq + Default + Debug {
    /// Whether this type supports null values.
    const NULLABLE: bool;

    /// The inner column storage type: `i64` for non-nullable `Self`,
    /// `Option<i64>` for nullable — see [`DeltaInner`].
    type Inner: DeltaInner;

    /// Inclusive bounds of the realized-value domain, as `i64`. Must
    /// accept exactly the values [`try_from_i64`](Self::try_from_i64)
    /// accepts; [`load`](DeltaColumn::load) validates each slab's
    /// realized min/max aggregate against them.
    const MIN_I64: i64;
    const MAX_I64: i64;

    /// Convert to `i64` for delta computation. Returns `None` for null values.
    ///
    /// Write paths funnel through this, so implementations for types whose
    /// domain exceeds `i64` (`u64`, `usize`) **panic** on out-of-domain
    /// values — see the trait-level domain contract.
    fn to_i64(self) -> Option<i64>;

    /// Non-panicking variant of [`to_i64`](Self::to_i64) for query paths.
    ///
    /// Returns `None` for nulls *and* for values outside the domain —
    /// such values can never be stored, so a query for one is simply
    /// "not found".  The default delegates to `to_i64`; implementations
    /// whose `to_i64` panics (unsigned types) must override this.
    fn try_to_i64(self) -> Option<i64> {
        self.to_i64()
    }

    /// Convert from an `i64` realized value back to this type.
    fn from_i64(v: i64) -> Self;

    /// Checked conversion from `i64`.  Returns `Err` if the value is
    /// out of range for `Self` (e.g. negative for unsigned types, or
    /// exceeds the type's max).  Used during `load` to validate data.
    fn try_from_i64(v: i64) -> Result<Self, String> {
        Ok(Self::from_i64(v))
    }

    /// Create a null value. Panics for non-nullable types.
    fn null_value() -> Self;
}

// ── Non-nullable impls ──────────────────────────────────────────────────────

impl DeltaValue for u32 {
    const NULLABLE: bool = false;
    type Inner = i64;
    const MIN_I64: i64 = 0;
    const MAX_I64: i64 = u32::MAX as i64;
    fn to_i64(self) -> Option<i64> {
        Some(self as i64)
    }
    fn from_i64(v: i64) -> Self {
        v as u32
    }
    fn try_from_i64(v: i64) -> Result<Self, String> {
        u32::try_from(v).map_err(|_| format!("delta value {} out of u32 range", v))
    }
    fn null_value() -> Self {
        panic!("non-nullable u32")
    }
}

impl DeltaValue for u64 {
    const NULLABLE: bool = false;
    type Inner = i64;
    const MIN_I64: i64 = 0;
    const MAX_I64: i64 = i64::MAX;
    /// # Panics
    ///
    /// Panics for values `> i64::MAX` — see the [`DeltaValue`] domain
    /// contract (2^63 is the wire format's closure boundary under
    /// deletion).
    fn to_i64(self) -> Option<i64> {
        assert!(
            self <= i64::MAX as u64,
            "DeltaColumn<u64> values must fit in i64 (wire deltas are i64): {self}"
        );
        Some(self as i64)
    }
    fn from_i64(v: i64) -> Self {
        v as u64
    }
    fn try_to_i64(self) -> Option<i64> {
        i64::try_from(self).ok()
    }
    fn try_from_i64(v: i64) -> Result<Self, String> {
        u64::try_from(v).map_err(|_| format!("delta value {} out of u64 range", v))
    }
    fn null_value() -> Self {
        panic!("non-nullable u64")
    }
}

impl DeltaValue for i32 {
    const NULLABLE: bool = false;
    type Inner = i64;
    const MIN_I64: i64 = i32::MIN as i64;
    const MAX_I64: i64 = i32::MAX as i64;
    fn to_i64(self) -> Option<i64> {
        Some(self as i64)
    }
    fn from_i64(v: i64) -> Self {
        v as i32
    }
    fn try_from_i64(v: i64) -> Result<Self, String> {
        i32::try_from(v).map_err(|_| format!("delta value {} out of i32 range", v))
    }
    fn null_value() -> Self {
        panic!("non-nullable i32")
    }
}

impl DeltaValue for i64 {
    const NULLABLE: bool = false;
    type Inner = i64;
    const MIN_I64: i64 = i64::MIN;
    const MAX_I64: i64 = i64::MAX;
    fn to_i64(self) -> Option<i64> {
        Some(self)
    }
    fn from_i64(v: i64) -> Self {
        v
    }
    fn null_value() -> Self {
        panic!("non-nullable i64")
    }
}

impl DeltaValue for usize {
    const NULLABLE: bool = false;
    type Inner = i64;
    const MIN_I64: i64 = 0;
    // 32-bit targets (wasm) have a smaller usize domain
    const MAX_I64: i64 = if usize::BITS >= 64 {
        i64::MAX
    } else {
        usize::MAX as i64
    };
    /// # Panics
    ///
    /// Panics for values `> i64::MAX` — see the [`DeltaValue`] domain
    /// contract.
    fn to_i64(self) -> Option<i64> {
        assert!(
            self as u64 <= i64::MAX as u64,
            "DeltaColumn<usize> values must fit in i64 (wire deltas are i64): {self}"
        );
        Some(self as i64)
    }
    fn from_i64(v: i64) -> Self {
        v as usize
    }
    fn try_to_i64(self) -> Option<i64> {
        i64::try_from(self).ok()
    }
    fn try_from_i64(v: i64) -> Result<Self, String> {
        usize::try_from(v).map_err(|_| format!("delta value {} out of usize range", v))
    }
    fn null_value() -> Self {
        panic!("non-nullable usize")
    }
}

// ── Nullable impls ──────────────────────────────────────────────────────────

impl DeltaValue for Option<u32> {
    const NULLABLE: bool = true;
    type Inner = Option<i64>;
    const MIN_I64: i64 = u32::MIN_I64;
    const MAX_I64: i64 = u32::MAX_I64;
    fn to_i64(self) -> Option<i64> {
        self.map(|v| v as i64)
    }
    fn from_i64(v: i64) -> Self {
        Some(v as u32)
    }
    fn try_from_i64(v: i64) -> Result<Self, String> {
        u32::try_from(v)
            .map(Some)
            .map_err(|_| format!("delta value {} out of u32 range", v))
    }
    fn null_value() -> Self {
        None
    }
}

impl DeltaValue for Option<u64> {
    const NULLABLE: bool = true;
    type Inner = Option<i64>;
    const MIN_I64: i64 = u64::MIN_I64;
    const MAX_I64: i64 = u64::MAX_I64;
    /// # Panics
    ///
    /// Panics for `Some(v)` with `v > i64::MAX` — see [`DeltaValue`].
    fn to_i64(self) -> Option<i64> {
        self.and_then(DeltaValue::to_i64)
    }
    fn from_i64(v: i64) -> Self {
        Some(v as u64)
    }
    fn try_to_i64(self) -> Option<i64> {
        self.and_then(DeltaValue::try_to_i64)
    }
    fn try_from_i64(v: i64) -> Result<Self, String> {
        u64::try_from_i64(v).map(Some)
    }
    fn null_value() -> Self {
        None
    }
}

impl DeltaValue for Option<i32> {
    const NULLABLE: bool = true;
    type Inner = Option<i64>;
    const MIN_I64: i64 = i32::MIN_I64;
    const MAX_I64: i64 = i32::MAX_I64;
    fn to_i64(self) -> Option<i64> {
        self.map(|v| v as i64)
    }
    fn from_i64(v: i64) -> Self {
        Some(v as i32)
    }
    fn try_from_i64(v: i64) -> Result<Self, String> {
        i32::try_from_i64(v).map(Some)
    }
    fn null_value() -> Self {
        None
    }
}

impl DeltaValue for Option<i64> {
    const NULLABLE: bool = true;
    type Inner = Option<i64>;
    const MIN_I64: i64 = i64::MIN;
    const MAX_I64: i64 = i64::MAX;
    fn to_i64(self) -> Option<i64> {
        self
    }
    fn from_i64(v: i64) -> Self {
        Some(v)
    }
    fn null_value() -> Self {
        None
    }
}

impl DeltaValue for Option<usize> {
    const NULLABLE: bool = true;
    type Inner = Option<i64>;
    const MIN_I64: i64 = usize::MIN_I64;
    const MAX_I64: i64 = usize::MAX_I64;
    /// # Panics
    ///
    /// Panics for `Some(v)` with `v > i64::MAX` — see [`DeltaValue`].
    fn to_i64(self) -> Option<i64> {
        self.and_then(DeltaValue::to_i64)
    }
    fn from_i64(v: i64) -> Self {
        Some(v as usize)
    }
    fn try_to_i64(self) -> Option<i64> {
        self.and_then(DeltaValue::try_to_i64)
    }
    fn try_from_i64(v: i64) -> Result<Self, String> {
        usize::try_from_i64(v).map(Some)
    }
    fn null_value() -> Self {
        None
    }
}

// ── DeltaEncoder ────────────────────────────────────────────────────────────

/// State half of [`DeltaEncoder`] — owns delta tracking and inner-RLE
/// state but **not** the output buffer.  Every mutating method takes a
/// `&mut Vec<u8>` so the caller decides where bytes land.  Used by the
/// fast-path `encode_to_unless` static path to avoid a per-call heap
/// allocation in the change-encoding loop.
pub struct DeltaEncoderState<'a, T: DeltaValue, C: Codec = Leb128> {
    inner: RleEncoderState<'a, Option<i64>, C>,
    abs: i64,
    /// Tracks whether every appended value has been equal so far.
    ///
    /// - `None` — either nothing has been appended yet, or the appended
    ///   values are not all equal (i.e. the column is "mixed").
    /// - `Some(v)` — every appended value has been equal to `v`.
    ///
    /// Used by [`save_to_unless`](DeltaEncoder::save_to_unless) to match v0's
    /// `encode_unless_empty` semantics for nullable columns (where
    /// `v == null`) and to provide RleEncoder-style single-run-of-value
    /// elision for non-nullable columns.
    uniform: Option<T>,
    /// The least and greatest values appended (`low > high` before any):
    /// they must span less than 2^63 (see [`DeltaValue`]).
    low: i64,
    high: i64,
    _phantom: PhantomData<T>,
}

impl<T: DeltaValue, C: Codec> Default for DeltaEncoderState<'_, T, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a, T: DeltaValue, C: Codec> DeltaEncoderState<'a, T, C> {
    pub fn new() -> Self {
        Self {
            inner: RleEncoderState::new(),
            abs: 0,
            uniform: None,
            low: i64::MAX,
            high: i64::MIN,
            _phantom: PhantomData,
        }
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn append(&mut self, buf: &mut Vec<u8>, value: T) {
        self.append_n(buf, value, 1);
    }

    pub fn append_n(&mut self, buf: &mut Vec<u8>, value: T, n: usize) {
        if n == 0 {
            return;
        }
        // Update the uniform tracker.
        if self.inner.is_empty() {
            self.uniform = Some(value);
        } else if self.uniform != Some(value) {
            self.uniform = None;
        }
        match value.to_i64() {
            Some(v) => {
                self.widen_span(v);
                // wraps only if the values span 2^63 or more, which
                // `finish` rejects
                let first_delta = v.wrapping_sub(self.abs);
                self.abs = v;
                self.inner.append_n_owned(buf, Some(first_delta), 1);
                if n > 1 {
                    self.inner.append_n_owned(buf, Some(0), n - 1);
                }
            }
            None => {
                self.inner.append_n_owned(buf, None, n);
            }
        }
    }

    pub fn extend<I: IntoIterator<Item = T>>(&mut self, buf: &mut Vec<u8>, iter: I) {
        for v in iter {
            self.append(buf, v);
        }
    }

    /// Append the values of a [`DeltaRun`], in constant time however long it is.
    /// `prefix` need not match the last value appended.
    pub fn append_run(&mut self, buf: &mut Vec<u8>, run: DeltaRun) {
        if run.count == 0 {
            return;
        }
        let Some(delta) = run.delta else {
            self.append_n(buf, T::null_value(), run.count);
            return;
        };
        let first = run.prefix + delta;
        self.append(buf, T::from_i64(first));
        let rest = run.count - 1;
        if rest > 0 {
            if delta != 0 {
                self.uniform = None;
            }
            self.inner.append_n_owned(buf, Some(delta), rest);
            self.abs = first + delta * rest as i64;
            self.widen_span(self.abs);
        }
    }

    #[inline]
    fn widen_span(&mut self, v: i64) {
        // Only a domain as wide as `i64`'s can span 2^63; for the others this
        // is compiled out.
        if T::MAX_I64 as i128 - T::MIN_I64 as i128 > i64::MAX as i128 {
            self.low = self.low.min(v);
            self.high = self.high.max(v);
        }
    }

    /// Flush any pending run into `buf`.
    pub fn finish(&mut self, buf: &mut Vec<u8>) {
        if self.low <= self.high && self.high.checked_sub(self.low).is_none() {
            values_too_wide();
        }
        self.inner.finish(buf);
    }

    /// True if every appended value equals `value` (or no values have been
    /// appended at all).  Caller is responsible for not having flushed yet
    /// when this is used to drive elision.
    pub fn is_uniform(&self, value: T) -> bool {
        self.inner.is_empty() || self.uniform == Some(value)
    }
}

/// Values spanning 2^63 or more, outside the [`DeltaValue`] domain: a
/// precondition violation on the writer's own data, which `load` would
/// reject.
#[cold]
#[inline(never)]
fn values_too_wide() -> ! {
    panic!("delta values out of domain: they span 2^63 or more")
}

/// Streaming encoder for delta-encoded columns.
///
/// Mirrors [`RleEncoder`](crate::encoder::RleEncoder)'s interface but applies
/// delta encoding on append: each absolute value is transformed into the
/// difference from the previous non-null value before being written to an
/// inner RLE encoder.  The serialized bytes are byte-compatible with both
/// [`DeltaColumn::save`] and v0's `DeltaCursor::encode`.
///
/// Use this when you need to build a delta column incrementally (e.g. while
/// walking change ops) rather than collecting a `Vec` and calling
/// [`DeltaColumn::from_values`].
///
/// ```no_run
/// # use hexane::delta::DeltaEncoder;
/// let mut enc = DeltaEncoder::<i64>::new();
/// enc.append(10);
/// enc.append(20);
/// enc.append(30);
/// let bytes = enc.save(); // [10, 10, 10] deltas, RLE-encoded
/// ```
pub struct DeltaEncoder<'a, T: DeltaValue, C: Codec = Leb128> {
    data: Vec<u8>,
    state: DeltaEncoderState<'a, T, C>,
}

impl<T: DeltaValue, C: Codec> Default for DeltaEncoder<'_, T, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DeltaValue, C: Codec> Debug for DeltaEncoder<'_, T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaEncoder")
            .field("len", &self.state.inner.len())
            .field("abs", &self.state.abs)
            .finish()
    }
}

impl<'a, T: DeltaValue, C: Codec> DeltaEncoder<'a, T, C> {
    /// Create a new empty delta encoder.
    pub fn new() -> Self {
        Self {
            data: Vec::new(),
            state: DeltaEncoderState::new(),
        }
    }

    /// Number of items appended so far.
    pub fn len(&self) -> usize {
        self.state.len()
    }

    /// Returns `true` if no items have been appended.
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Append a single (absolute) value.
    ///
    /// For non-nullable types the value is always stored.  For nullable
    /// types, a `null` value does not advance the running absolute — it's
    /// emitted as a null entry in the inner column.
    pub fn append(&mut self, value: T) {
        self.state.append(&mut self.data, value);
    }

    /// Append `n` copies of the same (absolute) `value`.
    ///
    /// The first copy is encoded as `value - prev_abs`; subsequent copies
    /// are encoded as `0` (since the absolute hasn't changed).  For a null
    /// value, `n` null entries are emitted and `abs` is unchanged.
    pub fn append_n(&mut self, value: T, n: usize) {
        self.state.append_n(&mut self.data, value, n);
    }

    /// Alias for [`append`](Self::append) — provided so call sites that
    /// use [`append_owned`](crate::encoder::RleEncoder::append_owned) on
    /// `RleEncoder` can swap encoders without edits.
    pub fn append_owned(&mut self, value: T) {
        self.append(value);
    }

    /// Append all values from an iterator.
    pub fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        self.state.extend(&mut self.data, iter);
    }

    /// See [`DeltaEncoderState::append_run`].
    pub fn append_run(&mut self, run: DeltaRun) {
        self.state.append_run(&mut self.data, run);
    }

    fn finish(&mut self) {
        self.state.finish(&mut self.data);
    }

    /// Flush and return the encoded bytes.  Consumes the encoder.
    pub fn save(mut self) -> Vec<u8> {
        self.finish();
        self.data
    }

    /// Flush and append the encoded bytes to `out`.  Consumes the encoder.
    /// Returns the byte range written.
    pub fn save_to(mut self, out: &mut Vec<u8>) -> std::ops::Range<usize> {
        self.finish();
        let start = out.len();
        out.extend_from_slice(&self.data);
        start..out.len()
    }

    /// Flush and append the encoded bytes to `out`, returning an empty
    /// range when the encoder is empty or every appended value equals
    /// `value`.
    ///
    /// Mirrors [`RleEncoder::save_to_unless`](crate::encoder::RleEncoder::save_to_unless)
    /// on the absolute (realized) values.  For nullable delta columns
    /// pass `None` to get v0's `encode_unless_empty` semantics (elide on
    /// empty or all-null).
    pub fn save_to_unless(self, out: &mut Vec<u8>, value: T) -> std::ops::Range<usize> {
        if self.state.is_uniform(value) {
            return out.len()..out.len();
        }
        self.save_to(out)
    }

    /// Encode values from an iterator and return the raw bytes.
    pub fn encode<I: IntoIterator<Item = T>>(iter: I) -> Vec<u8> {
        let mut enc = Self::new();
        enc.extend(iter);
        enc.save()
    }

    /// Encode values from an iterator and append the bytes to `out`.
    /// Returns the byte range written.
    ///
    /// Fast-path: writes through to `out` via [`DeltaEncoderState`] without
    /// allocating an inner `Vec<u8>`.
    pub fn encode_to<I: IntoIterator<Item = T>>(
        out: &mut Vec<u8>,
        iter: I,
    ) -> std::ops::Range<usize> {
        let start = out.len();
        let mut state = DeltaEncoderState::<'a, T, C>::new();
        state.extend(out, iter);
        state.finish(out);
        start..out.len()
    }

    /// Encode values from an iterator and append the bytes to `out`,
    /// eliding the column if it's empty or every value equals `value`.
    /// See [`save_to_unless`](Self::save_to_unless).
    ///
    /// Fast-path: writes through to `out` via [`DeltaEncoderState`].  When
    /// the uniform check passes we truncate `out` back to `start` to undo
    /// any in-progress writes from `extend`.
    pub fn encode_to_unless<I: IntoIterator<Item = T>>(
        out: &mut Vec<u8>,
        iter: I,
        value: T,
    ) -> std::ops::Range<usize> {
        let start = out.len();
        let mut state = DeltaEncoderState::<'a, T, C>::new();
        state.extend(out, iter);
        if state.is_uniform(value) {
            out.truncate(start);
            return start..start;
        }
        state.finish(out);
        start..out.len()
    }
}

// ── DeltaColumn ────────────────────────────────────────────────────────────
//
// Deltas are stored as `Column<T::Inner, C, IndexedDeltaWeightFn>` — `i64`
// for non-nullable `T`, `Option<i64>` for nullable (see [`DeltaInner`]);
// the wire bytes are identical either way.  `T` only affects how realized
// values are materialized on read (and validated on load).  The `SlabAgg` aggregate (len + total +
// min/max offsets) unlocks `find_by_value` / `find_by_range` via min/max
// pruning.

/// A delta-encoded column.
///
/// Values must respect the [`DeltaValue`] domain contract: all realized
/// values lie within a 2^63-wide range (for unsigned types, `< 2^63`).
/// Writes outside the domain panic; [`load`](DeltaColumn::load) rejects
/// out-of-domain data with an error.
pub struct DeltaColumn<T: DeltaValue, C: Codec = Leb128> {
    pub(crate) col: Column<T::Inner, C, IndexedDeltaWeightFn>,
    _phantom: PhantomData<T>,
}

impl<T: DeltaValue, C: Codec> Clone for DeltaColumn<T, C> {
    fn clone(&self) -> Self {
        Self {
            col: self.col.clone(),
            _phantom: PhantomData,
        }
    }
}

impl<T: DeltaValue, C: Codec> Debug for DeltaColumn<T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaColumn")
            .field("len", &self.col.len())
            .field("slabs", &self.col.slab_count())
            .finish()
    }
}

impl<T: DeltaValue, C: Codec> Default for DeltaColumn<T, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DeltaValue, C: Codec> DeltaColumn<T, C> {
    pub fn new() -> Self {
        Self {
            col: Column::new(),
            _phantom: PhantomData,
        }
    }

    pub fn with_max_segments(max_segments: usize) -> Self {
        Self {
            col: Column::with_max_segments(max_segments),
            _phantom: PhantomData,
        }
    }

    /// Slab-arrangement and index checks on the delta storage — see
    /// [`Column::check_invariants`](crate::Column::check_invariants).
    #[doc(hidden)]
    pub fn check_invariants(&self) {
        self.col.check_invariants();
    }

    pub fn from_values(values: Vec<T>) -> Self {
        let inner: Vec<Option<i64>> = values.into_iter().map(|t| t.to_i64()).collect();
        let mut col = Column::new();
        // the values' bound, taken as they go past
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        let values = inner.iter().map(|v| {
            if let (true, Some(v)) = (SpanBound::needed::<T>(), *v) {
                lo = lo.min(v);
                hi = hi.max(v);
            }
            *v
        });
        col.splice_inner(0, 0, deltas_from::<T::Inner>(values, 0).map(|v| (v, 1)));
        let mut bound = SpanBound::none();
        if lo <= hi {
            bound.add(lo as i128);
            bound.add(hi as i128);
        }
        check_span::<T, C>(&col, &bound);
        Self {
            col,
            _phantom: PhantomData,
        }
    }

    /// Deserialize with options; see [`LoadOpts`]. A fill is a delta,
    /// stored as is: on empty data, `length` copies of the delta `d` read
    /// as the values `d, 2d, 3d, …`.
    ///
    /// ```
    /// use hexane::{DeltaColumn, LoadOpts};
    ///
    /// let opts = LoadOpts::new().with_length(3).with_fill(2i64);
    /// let col = DeltaColumn::<u64>::load_with(&[], opts).unwrap();
    /// assert_eq!(col.to_vec(), vec![2, 4, 6]);
    /// ```
    pub fn load_with<'a, F>(data: &'a [u8], opts: LoadOpts<F>) -> Result<Self, PackError>
    where
        F: crate::MaybeFill<<T::Inner as crate::ColumnValueRef>::Get<'a>>,
    {
        Ok(Self::finish_load(data, InnerColumn::<T, C>::load_iter(data, opts))?.0)
    }

    /// Load the column of exactly `n` values at the front of `data`, and
    /// return it with the number of bytes it took. See
    /// [`Column::load_exactly_n`].
    pub fn load_exactly_n(n: usize, data: &[u8]) -> Result<(Self, usize), PackError> {
        Self::finish_load(data, InnerColumn::<T, C>::load_iter_exactly_n(n, data))
    }

    fn finish_load(
        data: &[u8],
        iter: crate::column::ColumnLoadIter<'_, T::Inner, C, IndexedDeltaWeightFn>,
    ) -> Result<(Self, usize), PackError> {
        // Non-nullable T stores `Column<i64>`, whose decoder rejects null
        // runs at the segment level — no run-level null scan needed.
        // Domain validation per slab: the aggregates accumulated during
        // the load (exact — `accumulate_run` errors on any within-slab
        // overflow) hold each slab's realized min/max as offsets from its
        // start. Walking them with a widened running sum catches both
        // out-of-domain values and cross-slab overflow, before any
        // aggregate reaches the index's merge arithmetic. On valid data
        // `running` never leaves the domain; i128 keeps the comparisons
        // exact when a hostile slab would wrap them.
        let (lo, hi) = (T::MIN_I64 as i128, T::MAX_I64 as i128);
        let mut running: i128 = 0;
        // the range the values could span: nulls hold the running value,
        // so it can include a 0 that is no value
        let (mut low, mut high) = (i128::MAX, i128::MIN);
        let (col, read) = iter.finalize_with(|w| {
            if w.len == 0 {
                return Ok(());
            }
            let (min, max) = (
                running + w.min_offset as i128,
                running + w.max_offset as i128,
            );
            if min < lo || max > hi {
                return Err(PackError::InvalidValue("delta value out of domain".into()));
            }
            (low, high) = (low.min(min), high.max(max));
            running += w.total as i128;
            Ok(())
        })?;
        // The values must also lie within a 2^63-wide range, so that a
        // delete can store the difference of any two (see `DeltaValue`).
        // Only `i64`'s domain is wider than that. Where the slabs' bound
        // on the range is too wide, measure the range itself.
        if low <= high && high - low > i64::MAX as i128 && !within_2_63::<T, C>(&data[..read]) {
            return Err(PackError::InvalidValue(
                "delta values out of domain: they span 2^63 or more".into(),
            ));
        }
        Ok((
            Self {
                col,
                _phantom: PhantomData,
            },
            read,
        ))
    }

    pub fn load(data: &[u8]) -> Result<Self, PackError> {
        Self::load_with(data, crate::LoadOpts::default())
    }

    pub fn len(&self) -> usize {
        self.col.len()
    }

    pub fn is_empty(&self) -> bool {
        self.col.is_empty()
    }

    pub fn slab_count(&self) -> usize {
        self.col.slab_count()
    }

    pub fn save(&self) -> Vec<u8> {
        self.col.save()
    }

    pub fn save_to(&self, out: &mut Vec<u8>) -> std::ops::Range<usize> {
        self.col.save_to(out)
    }

    /// Serialize, unless every **realized** value equals `value` — in
    /// which case write nothing and return an empty range.
    ///
    /// The sentinel is expressed in `T`, like the rest of the API, and is
    /// compared against realized values (matching
    /// [`DeltaEncoder::save_to_unless`]): a uniform column `[7, 7, 7]`
    /// elides on sentinel `7` even though its stored deltas are
    /// `[7, 0, 0]`.
    ///
    /// # Panics
    ///
    /// Inherits [`DeltaValue::to_i64`]'s domain check for unsigned
    /// sentinels (an unstorable sentinel is a caller bug).
    pub fn save_to_unless(&self, out: &mut Vec<u8>, value: T) -> std::ops::Range<usize> {
        match value.to_i64() {
            // Null sentinel: elide iff every entry is null.
            None => {
                let null = T::Inner::from_opt(None);
                self.col
                    .save_to_unless(out, crate::AsColumnRef::as_column_ref(&null))
            }
            // Realized sentinel v: uniform iff the first delta realizes v
            // and every later delta is zero.
            Some(v) => {
                let uniform = self.col.is_empty() || {
                    let mut it = self.col.iter();
                    let mut ok = it.next().map(T::Inner::to_opt) == Some(Some(v));
                    while ok {
                        match it.next_run() {
                            Some(run) if T::Inner::to_opt(run.value) != Some(0) => ok = false,
                            Some(_) => {}
                            None => break,
                        }
                    }
                    ok
                };
                if uniform {
                    out.len()..out.len()
                } else {
                    self.col.save_to(out)
                }
            }
        }
    }

    /// Collect realized values into a Vec.
    pub fn to_vec(&self) -> Vec<T> {
        self.iter().collect()
    }

    pub fn get(&self, index: usize) -> Option<T> {
        self.iter().nth(index)
    }

    pub fn iter(&self) -> DeltaIter<'_, T, C> {
        DeltaIter {
            inner: self.col.iter(),
            running: 0,
            col: Some(&self.col),
            _phantom: PhantomData,
        }
    }

    pub fn iter_range(&self, range: Range<usize>) -> DeltaIter<'_, T, C> {
        let start = range.start.min(self.col.len());
        // a reversed range is empty at `start`, as for `Column::iter_range`
        let end = range.end.min(self.col.len()).max(start);
        let mut iter = self.iter();
        iter.set_max(end);
        iter.advance_by(start);
        iter
    }

    /// Narrow a range to the contiguous run of items matching `value`.
    ///
    /// Assumes realized values within `range` are sorted.  If they
    /// aren't, the result is unspecified — a wrong or empty range may
    /// be returned — but never a panic, memory unsafety, or column
    /// corruption.
    ///
    /// Returns the sub-range of `range` where every item equals
    /// `value`, or an empty range at the appropriate insertion point if
    /// `value` is not present.
    ///
    /// Same contract as [`Column::scope_to_value`](crate::Column::scope_to_value),
    /// backed by [`DeltaIter::seek_to_value`]: an O(log S) slab-prefix
    /// descent plus a single slab decode, rather than a scan.
    pub fn scope_to_value(&self, value: T, range: impl std::ops::RangeBounds<usize>) -> Range<usize>
    where
        T: Ord,
    {
        // clamped to the column, as `Column::scope_to_value` does, so an
        // insertion point is never past the last row
        let (start, end) = normalize_range_max(range, self.len());
        let start = start.min(self.len());
        let end = end.min(self.len()).max(start);
        self.iter().seek_to_value(value, start..end)
    }

    pub fn insert(&mut self, index: usize, value: T) {
        self.splice(index, 0, [value]);
    }

    pub fn remove(&mut self, index: usize) {
        if index < self.col.total_len {
            self.splice(index, 1, std::iter::empty());
        }
    }

    /// Remove `n` items starting at `index` — same arguments as
    /// [`splice`](Self::splice)`(index, n, [])`.  Panics if `index + n`
    /// exceeds the column length.
    pub fn remove_n(&mut self, index: usize, n: usize) {
        if n > 0 {
            self.splice(index, n, std::iter::empty());
        }
    }

    pub fn push(&mut self, value: T) {
        let len = self.col.len();
        self.insert(len, value);
    }

    pub fn pop(&mut self) -> Option<T> {
        if self.is_empty() {
            return None;
        }
        let val = self.get(self.col.len() - 1)?;
        self.remove(self.col.len() - 1);
        Some(val)
    }

    pub fn first(&self) -> Option<T> {
        self.get(0)
    }

    pub fn last(&self) -> Option<T> {
        if self.is_empty() {
            None
        } else {
            self.get(self.col.len() - 1)
        }
    }

    pub fn clear(&mut self) {
        self.col.clear();
    }

    pub fn truncate(&mut self, len: usize) {
        let cur = self.col.len();
        if len < cur {
            self.splice(len, cur - len, std::iter::empty::<T>());
        }
    }

    pub fn splice(&mut self, index: usize, del: usize, values: impl IntoIterator<Item = T>) {
        self.splice_inner(index, del, values);
    }

    pub(crate) fn splice_inner(
        &mut self,
        index: usize,
        del: usize,
        values: impl IntoIterator<Item = T>,
    ) {
        self.splice_items_inner(
            index,
            del,
            values.into_iter().map(|t| SpliceItem::Value(t.to_i64())),
        )
    }

    /// Splice [`DeltaRun`]s in — the run-aware fast path for bulk data.
    /// A run whose `prefix` matches the running value copies through as
    /// one inner run; a mismatch costs one peeled fix-up delta.
    ///
    /// Each run's realized values must lie in `T`'s value domain (a
    /// writer-side contract, like [`DeltaValue::to_i64`]); null runs
    /// panic on non-nullable columns.
    pub fn splice_runs(
        &mut self,
        index: usize,
        del: usize,
        runs: impl IntoIterator<Item = DeltaRun>,
    ) {
        self.splice_items_inner(
            index,
            del,
            runs.into_iter()
                .filter(|r| r.count > 0)
                .inspect(DeltaRun::check_domain::<T>)
                .map(SpliceItem::Run),
        );
    }

    /// Delta-column version of
    /// [`Column::copy_ranges`](crate::Column::copy_ranges); seam deltas
    /// re-anchor through the same fix-up machinery as `splice_runs`.
    pub fn copy_ranges<I>(&mut self, src: Self, splices: I)
    where
        I: IntoIterator<Item = crate::Splice>,
        T::Inner: crate::ColumnValueRef<Encoding<C> = crate::RleEncoding<T::Inner, C>>,
    {
        let splices = crate::column::normalize_splices(splices, src.len(), self.len());
        if splices.is_empty() {
            return;
        }
        let strategy = self.col.copy_strategy_for(&src.col, &splices);
        self.copy_splices_with(src, &splices, strategy);
    }

    /// [`copy_ranges`](Self::copy_ranges) with the strategy pinned;
    /// `splices` must already be normalized.
    pub(crate) fn copy_splices_with(
        &mut self,
        mut src: Self,
        splices: &[crate::Splice],
        strategy: crate::column::CopyStrategy,
    ) where
        T::Inner: crate::ColumnValueRef<Encoding<C> = crate::RleEncoding<T::Inner, C>>,
    {
        use crate::column::CopyStrategy;
        use crate::Shiftable;
        match strategy {
            CopyStrategy::Direct => {
                // as `Column::copy_splices_with`, and the cursor carries
                // the running realized value too, so the per-splice
                // boundary lookup goes as well: a run that arrives
                // already anchored copies straight through.
                let mut runs = src.iter().runs();
                let mut e = self.edit();
                for sp in splices {
                    runs.shift(sp.range.clone());
                    e.seek(sp.pos).delete(sp.delete).insert_runs(&mut runs);
                }
                e.finish();
            }
            CopyStrategy::Take => self.col.swap_contents(&mut src.col),
            CopyStrategy::Invert => {
                let old_len = self.len();
                self.col.swap_contents(&mut src.col);
                let ranges: Vec<std::ops::Range<usize>> =
                    splices.iter().map(|sp| sp.range.clone()).collect();
                self.retain_ranges(&ranges);
                let mut runs = src.iter().runs();
                let mut e = self.edit();
                crate::column::for_each_gap(splices, old_len, |at, gap| {
                    runs.shift(gap);
                    e.seek(at).insert_runs(&mut runs);
                });
                e.finish();
            }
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
        strategy: crate::column::CopyStrategy,
    ) {
        use crate::column::CopyStrategy;
        // `index + del` could overflow
        assert!(
            index <= self.len() && del <= self.len() - index,
            "splice range out of bounds"
        );
        match strategy {
            CopyStrategy::Direct => {
                use crate::Shiftable;
                self.splice_runs(index, del, src.iter().runs().ranges(ranges));
            }
            CopyStrategy::Invert | CopyStrategy::Take => {
                let old_len = self.len();
                self.col.swap_contents(&mut src.col);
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
    /// back-to-front.
    fn retain_ranges(&mut self, ranges: &[Range<usize>]) {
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

    fn splice_items_inner(
        &mut self,
        index: usize,
        del: usize,
        items: impl Iterator<Item = SpliceItem>,
    ) {
        let len = self.col.len();
        // `index + del` could overflow
        assert!(
            index <= len && del <= len - index,
            "splice range out of bounds"
        );

        let mut items = items.peekable();
        if del == 0 && items.peek().is_none() {
            return;
        }

        // a deletion alone can't widen the values' span
        let inserts = items.peek().is_some();
        let mut bound = if inserts {
            SpanBound::of::<T, C>(&self.col)
        } else {
            SpanBound::none()
        };
        let items = items.inspect(|item| {
            if SpanBound::needed::<T>() {
                bound.add_item(item)
            }
        });
        let (prev, skip, next_val) = self.find_boundaries(index, del);
        // When a boundary non-null follows the splice, replace `del` original
        // items + `skip` preserved nulls + 1 boundary, and inline the bulk
        // null run + a recomputed boundary delta to keep the realized value
        // of `next_val` intact.
        let total_del = del + if next_val.is_some() { skip + 1 } else { 0 };
        let iter = SpliceDeltaIter::<_, T::Inner>::new(items, prev, skip, next_val);
        self.col.splice_inner(index, total_del, iter);
        if inserts {
            check_span::<T, C>(&self.col, &bound);
        }
    }

    /// Find the boundary data needed to fix up a splice at `[index, index + del)`.
    ///
    /// Returns `(prev, skip, next_val)` where:
    /// - `prev` is the realized prefix at `index` (running before position `index`).
    /// - `skip` is the number of null entries between `index + del` and the
    ///   next non-null (or the end of the column).
    /// - `next_val` is the realized value of that next non-null (or `None` if
    ///   there isn't one).  Subsequent deltas decode against this value, so
    ///   fix-ups must re-establish it to preserve the column's realized values.
    fn find_boundaries(&self, index: usize, del: usize) -> (i64, usize, Option<i64>) {
        let mut iter = self.iter();
        iter.advance_by(index);
        let prev = iter.running;
        iter.advance_by(del);

        // RLE merges consecutive null runs, so at most one null run sits
        // between `index + del` and the next non-null — no loop needed.
        match iter.inner.next_run() {
            None => (prev, 0, None),
            Some(run) if T::Inner::to_opt(run.value).is_none() => {
                (prev, run.count, iter.next().map(|_| iter.running))
            }
            Some(run) => (
                prev,
                0,
                Some(iter.running + T::Inner::to_opt(run.value).unwrap()),
            ),
        }
    }
}

// ── DeltaEdit ───────────────────────────────────────────────────────────────

/// The inner cursor a [`DeltaEdit`] drives — an ordinary column cursor
/// over the delta storage.
type InnerEdit<'a, T, C> = crate::edit::Edit<
    'a,
    <T as DeltaValue>::Inner,
    C,
    IndexedDeltaWeightFn,
    crate::btree::SlabBTree<crate::btree::SlabAgg>,
>;

/// A cursor over a [`DeltaColumn`], in realized values.
///
/// The storage underneath is an ordinary RLE column of deltas, so this is
/// [`Column::edit`](crate::Column::edit) with two things attached:
///
/// * an **accumulator** — the realized value standing before the cursor,
///   which every op needs and which `splice` looks up per call in
///   `find_boundaries`. The cursor watches the runs the rebuild carries
///   and keeps it in step for free; only a jump over untouched slabs
///   loses it, and that reads it back from the index there and then.
///
/// * a pending **fix-up** — after an edit the next non-null delta has to
///   absorb the difference, or every realized value after the cursor
///   shifts. A splice pays that per call; a cursor pays it once, when it
///   moves on. Nulls hold no delta, so they carry through and the debt
///   lands on the first non-null after them.
///
/// The delta storage is RLE for every codec, but only the `Leb128`
/// instance says so in the type system, which is why the edit API
/// restates it.
pub struct DeltaEdit<'a, T: DeltaValue, C: Codec = Leb128>
where
    T::Inner: crate::ColumnValueRef<Encoding<C> = crate::RleEncoding<T::Inner, C>>,
{
    inner: InnerEdit<'a, T, C>,
    /// realized value of the last item before the cursor, in the column
    /// being written
    running: i64,
    /// what the next non-null original delta owes: the original running
    /// value minus the one being written
    adjust: i64,
    /// the values the column can hold once the edit is done
    bound: SpanBound,
    _phantom: PhantomData<T>,
}

impl<'a, T: DeltaValue, C: Codec> DeltaEdit<'a, T, C>
where
    T::Inner: crate::ColumnValueRef<Encoding<C> = crate::RleEncoding<T::Inner, C>>,
{
    fn new(col: &'a mut InnerColumn<T, C>, at: usize) -> Self {
        // before the cursor borrows the column: the realized value it
        // starts from, which position 0 gets for nothing
        let running = Self::prefix_at(col, at);
        let bound = SpanBound::of::<T, C>(col);
        DeltaEdit {
            inner: col.edit_at(at),
            running,
            adjust: 0,
            bound,
            _phantom: PhantomData,
        }
    }

    /// The realized value `at` items into `col` — an index jump, the same
    /// one [`DeltaColumn::splice`] makes on every call.
    fn prefix_at(col: &InnerColumn<T, C>, at: usize) -> i64 {
        if at == 0 {
            return 0;
        }
        let mut iter: DeltaIter<'_, T, C> = DeltaIter {
            inner: col.iter(),
            running: 0,
            col: Some(col),
            _phantom: PhantomData,
        };
        iter.advance_by(at);
        iter.running
    }

    /// The cursor's position in the column's original coordinates.
    pub fn pos(&self) -> usize {
        self.inner.pos()
    }

    /// Move forward to original position `to`, carrying everything in
    /// between through unchanged. Forward-only, like the inner cursor.
    pub fn seek(&mut self, to: usize) -> &mut Self {
        let n = to.saturating_sub(self.inner.pos());
        self.advance(n)
    }

    /// Move forward `n` items from wherever the cursor is.
    pub fn advance(&mut self, n: usize) -> &mut Self {
        let mut want = n;
        // The fix-up lands on the first non-null item carried across, so
        // it is paid *out of* this move, not before it: settling first
        // and then moving `n` would carry one item too many.
        while want > 0 && self.adjust != 0 && self.pay_step() {
            want -= 1;
        }
        if want == 0 {
            return self;
        }
        let mut sum = 0i64;
        let jumped = self.inner.advance_with(want, |v, count| {
            sum += T::Inner::to_opt(v).unwrap_or(0) * count as i64
        });
        if jumped > 0 {
            // The cursor jumped whole slabs without reading them, so the
            // accumulator lost track. A jump closes any open rebuild, so
            // the column is consistent right here and can be asked — and
            // it has to be asked *now*: the next op may open a rebuild,
            // after which the index no longer describes the column.
            self.running = Self::prefix_at(self.inner.column(), self.inner.out_pos());
        } else {
            self.running += sum;
        }
        self
    }

    /// The realized value at the cursor, without consuming it.
    pub fn peek(&mut self) -> Option<T> {
        let cur = self.inner.peek().map(T::Inner::to_opt)?;
        match cur {
            None => Some(T::null_value()),
            Some(d) => {
                // the original delta is relative to the original running
                // value, which is what the fix-up has yet to close
                let orig = self.running + self.adjust;
                Some(T::try_from_i64(orig + d).expect("a stored value is in the domain"))
            }
        }
    }

    /// Insert one realized `value` at the cursor.
    pub fn insert(&mut self, value: T) -> &mut Self {
        self.insert_run(value, 1)
    }

    /// Insert `n` copies of a realized `value` — one delta to reach it,
    /// then a run of zeroes, which is what a repeated value is.
    pub fn insert_run(&mut self, value: T, n: usize) -> &mut Self {
        if n == 0 {
            return self;
        }
        match value.to_i64() {
            None => {
                // nulls hold no delta and leave the running value alone
                self.inner.insert_run(T::Inner::from_opt(None), n);
            }
            Some(v) => {
                if SpanBound::needed::<T>() {
                    self.bound.add(v as i128);
                }
                let r = self.running;
                self.inner.insert(T::Inner::from_opt(Some(v - r)));
                if n > 1 {
                    self.inner.insert_run(T::Inner::from_opt(Some(0)), n - 1);
                }
                // the original values after the cursor are still relative
                // to where they were; the difference is now owed
                self.adjust += r - v;
                self.running = v;
            }
        }
        self
    }

    /// Insert [`DeltaRun`]s at the cursor — the run-aware path, for
    /// copying spans of one delta column into another.
    ///
    /// A run whose `prefix` already matches the running value copies
    /// through as one inner run; a mismatch costs one peeled delta to
    /// re-anchor it, and the rest still copies as a run. That is the same
    /// bargain [`DeltaColumn::splice_runs`] makes, except the running
    /// value is already in hand rather than looked up per call.
    pub fn insert_runs(&mut self, runs: impl IntoIterator<Item = DeltaRun>) -> &mut Self {
        for run in runs {
            if run.count == 0 {
                continue;
            }
            run.check_domain::<T>();
            let Some(d) = run.delta else {
                // a null run holds no delta and leaves the running value
                // where it is
                self.inner.insert_run(T::Inner::from_opt(None), run.count);
                continue;
            };
            if SpanBound::needed::<T>() {
                self.bound.add_run(run.prefix, d, run.count);
            }
            let r = self.running;
            let first = run.prefix + d;
            if first - r == d {
                // already anchored where this run expects: copy verbatim
                self.inner
                    .insert_run(T::Inner::from_opt(Some(d)), run.count);
            } else {
                self.inner.insert(T::Inner::from_opt(Some(first - r)));
                if run.count > 1 {
                    self.inner
                        .insert_run(T::Inner::from_opt(Some(d)), run.count - 1);
                }
            }
            self.running = run.prefix + d * run.count as i64;
            // the original values after the cursor are still relative to
            // where they were; the difference is now owed
            self.adjust += r - self.running;
        }
        self
    }

    /// Delete `n` items at the cursor.
    pub fn delete(&mut self, n: usize) -> &mut Self {
        if n == 0 {
            return self;
        }
        // one cell, two closures: the runs of a partly-consumed slab and
        // the aggregate of one dropped whole both land in the same sum
        let sum = std::cell::Cell::new(0i64);
        self.inner.delete_with(
            n,
            |v, count| sum.set(sum.get() + T::Inner::to_opt(v).unwrap_or(0) * count as i64),
            // a slab dropped whole is never decoded; its aggregate holds
            // the sum of every delta in it
            |w| sum.set(sum.get() + w.total),
        );
        // the deleted items are gone from the output but the ones after
        // them still decode against their sum
        self.adjust += sum.get();
        self
    }

    /// Read the value at the cursor and replace it with what `f` returns.
    pub fn replace(&mut self, f: impl FnOnce(T) -> T) -> &mut Self {
        let Some(cur) = self.peek() else {
            return self;
        };
        let next = f(cur);
        if next == cur {
            return self.advance(1);
        }
        self.delete(1);
        self.insert(next)
    }

    /// Close the cursor: pay the boundary and write back (as dropping it
    /// does).
    ///
    /// ```
    /// use hexane::DeltaColumn;
    ///
    /// let mut col = DeltaColumn::<i64>::from_values(vec![10, 20, 30]);
    /// let mut e = col.edit();
    /// e.seek(1).insert(15).insert(17);
    /// e.finish();
    /// assert_eq!(col.to_vec(), vec![10, 15, 17, 20, 30]);
    ///
    /// // dropping the cursor does the same
    /// let mut col = DeltaColumn::<Option<i64>>::from_values(vec![Some(10), None, Some(30)]);
    /// {
    ///     let mut e = col.edit();
    ///     e.seek(1).delete(1).insert(Some(25));
    /// }
    /// assert_eq!(col.to_vec(), vec![Some(10), Some(25), Some(30)]);
    /// ```
    ///
    /// This takes the cursor: paying the boundary moves it past the next
    /// value, so it is no longer where the edits left it, and an edit after
    /// `finish` would land past that value.
    ///
    /// ```compile_fail
    /// let mut col = hexane::DeltaColumn::<i64>::from_values(vec![10, 20, 30]);
    /// let mut e = col.edit();
    /// e.seek(1).insert(15);
    /// e.finish();
    /// e.insert(17); // the cursor is gone
    /// ```
    pub fn finish(mut self) {
        self.settle();
        self.inner.finish();
        check_span::<T, C>(self.inner.column(), &self.bound);
    }

    // ── internals ───────────────────────────────────────────────────

    /// Delete the item at the cursor and return the delta it held.
    ///
    /// A single item can still be a whole slab — a cursor resting at a
    /// slab's end deletes into the next one — and a slab consumed whole
    /// is never decoded, so its aggregate is what reports it.
    fn take_delta(&mut self) -> i64 {
        let d = std::cell::Cell::new(0i64);
        self.inner.delete_with(
            1,
            |v, _| d.set(d.get() + T::Inner::to_opt(v).unwrap_or(0)),
            |w| d.set(d.get() + w.total),
        );
        d.get()
    }

    /// Hand the debt to the next real delta, one item at a time. Returns
    /// whether it consumed one.
    fn pay_step(&mut self) -> bool {
        if self.inner.remaining() == 0 {
            // nothing follows, so nothing decodes against the cursor
            self.adjust = 0;
            return false;
        }
        // a null holds no delta: carry it and keep looking
        if T::NULLABLE && self.inner.peek().map(T::Inner::to_opt) == Some(None) {
            self.inner.advance(1);
            return true;
        }
        let d = self.take_delta() + self.adjust;
        self.running += d;
        self.adjust = 0;
        self.inner.insert(T::Inner::from_opt(Some(d)));
        true
    }

    /// Pay the debt wherever it falls: the next non-null delta absorbs
    /// what the edits before it owe, so every realized value after the
    /// cursor is what it was. Unbounded, for a cursor that is closing.
    fn settle(&mut self) {
        while self.adjust != 0 {
            self.pay_step();
        }
    }
}

impl<T: DeltaValue, C: Codec> Drop for DeltaEdit<'_, T, C>
where
    T::Inner: crate::ColumnValueRef<Encoding<C> = crate::RleEncoding<T::Inner, C>>,
{
    fn drop(&mut self) {
        // a dropped cursor still owes the boundary
        self.settle();
        self.inner.finish();
        if !std::thread::panicking() {
            check_span::<T, C>(self.inner.column(), &self.bound);
        }
    }
}

impl<T: DeltaValue, C: Codec> DeltaColumn<T, C>
where
    T::Inner: crate::ColumnValueRef<Encoding<C> = crate::RleEncoding<T::Inner, C>>,
{
    /// A cursor at the front of the column — see [`DeltaEdit`].
    pub fn edit(&mut self) -> DeltaEdit<'_, T, C> {
        DeltaEdit::new(&mut self.col, 0)
    }

    /// A cursor at item `at`.
    pub fn edit_at(&mut self, at: usize) -> DeltaEdit<'_, T, C> {
        DeltaEdit::new(&mut self.col, at)
    }
}

// ── DeltaRun ────────────────────────────────────────────────────────────────

/// A run from a [`DeltaColumn`] iterator: one run of identical deltas,
/// realizing the values `[prefix + delta, prefix + 2*delta, …,
/// prefix + count*delta]`.  A null run (`delta: None`) is `count` nulls
/// and leaves the running value at `prefix`.
///
/// Carrying `prefix` makes each run self-describing, so
/// [`DeltaColumn::splice_runs`] can copy aligned runs verbatim and fix
/// up misaligned ones by peeling the first item.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaRun {
    /// Realized running value immediately before the run.
    pub prefix: i64,
    /// The per-item delta; `None` is a run of nulls.
    pub delta: Option<i64>,
    pub count: usize,
}

impl DeltaRun {
    /// Panic unless the run's values lie in `T`'s domain: a run carries
    /// no type, so one from a wider column (an `i64` one, say) can hold
    /// values a `T` column can't. A run's values move one way, so its
    /// ends bound them.
    #[inline(always)]
    fn check_domain<T: DeltaValue>(&self) {
        // a domain of all of `i64` holds any run an `i64` can describe
        if T::MIN_I64 == i64::MIN && T::MAX_I64 == i64::MAX {
            return;
        }
        let Some(d) = self.delta else {
            return;
        };
        if self.count == 0 {
            return;
        }
        let p = self.prefix as i128;
        let first = p + d as i128;
        let last = p + d as i128 * self.count as i128;
        let (lo, hi) = (T::MIN_I64 as i128, T::MAX_I64 as i128);
        assert!(
            lo <= first.min(last) && first.max(last) <= hi,
            "delta run out of domain: its values run from {first} to {last}"
        );
    }
}

// ── DeltaIter ──────────────────────────────────────────────────────────────

/// Whether the delta column `data`, which has loaded, holds values that
/// lie within a 2^63-wide range. Only nulls make this differ from the
/// bound `DeltaColumn::load_with` keeps; they are rare near the limit, so
/// this walk is too.
fn within_2_63<T: DeltaValue, C: Codec>(data: &[u8]) -> bool {
    runs_within_2_63::<T, C>([data])
}

/// [`within_2_63`] for a column's slabs, one after another.
fn runs_within_2_63<'a, T: DeltaValue, C: Codec>(
    slabs: impl IntoIterator<Item = &'a [u8]>,
) -> bool {
    let (low, high) = runs_range::<T, C>(slabs);
    low > high || high - low <= i64::MAX as i128
}

/// The least and greatest running sums of the deltas in `slabs`, exactly
/// (`low > high` if there are none).
fn runs_range<'a, T: DeltaValue, C: Codec>(
    slabs: impl IntoIterator<Item = &'a [u8]>,
) -> (i128, i128) {
    use crate::encoding::RunDecoder;
    let mut running: i128 = 0;
    let (mut low, mut high) = (i128::MAX, i128::MIN);
    for data in slabs {
        let mut decoder = crate::decoder_in::<T::Inner, C>(data);
        while let Some(run) = decoder.next_run() {
            if let Some(d) = T::Inner::to_opt(run.value) {
                // a run's values move one way, so its ends bound them
                let first = running + d as i128;
                let last = running + d as i128 * run.count as i128;
                (low, high) = (low.min(first.min(last)), high.max(first.max(last)));
                running = last;
            }
        }
    }
    (low, high)
}

/// Panic unless the column's values lie within a 2^63-wide range, the
/// [`DeltaValue`] domain contract (which `load` holds data to). Only
/// `i64`'s domain is wider than that. The index's aggregate bounds the
/// range; only where the bound is too wide (a null holds the running
/// value, which before the first value is a 0 the column doesn't hold)
/// are the values walked.
fn check_span<T: DeltaValue, C: Codec>(col: &InnerColumn<T, C>, bound: &SpanBound) {
    if !SpanBound::needed::<T>() {
        return;
    }
    if bound.fits::<T>() {
        return;
    }
    // where the values span 2^63 or more, a delta between them wraps, and
    // the running sum then leaves the domain
    let (low, high) = runs_range::<T, C>(col.slabs.iter().map(|s| &s.data[..]));
    let fits = SpanBound { lo: low, hi: high }.fits::<T>();
    if !fits {
        panic!("delta values out of domain: they would span 2^63 or more");
    }
}

/// A bound on the values of a delta column being edited: those it held
/// before (its index's root aggregate, exact while they span less than
/// 2^63, as they did), and those the edit inserts. Every value after the
/// edit is one or the other. The root aggregate after an edit is no
/// bound: the index merges with wrapping arithmetic, so where values that
/// span 2^63 or more meet, its sums wrap.
#[derive(Clone, Copy)]
struct SpanBound {
    lo: i128,
    hi: i128,
}

impl SpanBound {
    fn none() -> Self {
        SpanBound {
            lo: i128::MAX,
            hi: i128::MIN,
        }
    }

    /// Whether `T`'s values can span 2^63 or more at all (only `i64`'s
    /// can): if not, there is nothing to bound.
    #[inline(always)]
    fn needed<T: DeltaValue>() -> bool {
        (T::MAX_I64 as i128) - (T::MIN_I64 as i128) > i64::MAX as i128
    }

    fn of<T: DeltaValue, C: Codec>(col: &InnerColumn<T, C>) -> Self {
        if !Self::needed::<T>() {
            return Self::none();
        }
        let agg = col.index.root_agg();
        if agg.len == 0 {
            return Self::none();
        }
        SpanBound {
            lo: agg.min_offset as i128,
            hi: agg.max_offset as i128,
        }
    }

    fn add(&mut self, v: i128) {
        self.lo = self.lo.min(v);
        self.hi = self.hi.max(v);
    }

    /// A run of `count` deltas `d` after `prefix`: its values lie between
    /// its first and last.
    fn add_run(&mut self, prefix: i64, d: i64, count: usize) {
        let p = prefix as i128;
        self.add(p + d as i128);
        self.add(p.saturating_add((d as i128).saturating_mul(count as i128)));
    }

    fn add_item(&mut self, item: &SpliceItem) {
        match *item {
            SpliceItem::Value(Some(v)) => self.add(v as i128),
            SpliceItem::Run(DeltaRun {
                prefix,
                delta: Some(d),
                count,
            }) if count > 0 => self.add_run(prefix, d, count),
            _ => {}
        }
    }

    /// The values lie in `T`'s domain, within a range less than 2^63
    /// wide.
    fn fits<T: DeltaValue>(&self) -> bool {
        self.lo > self.hi
            || (self.hi - self.lo <= i64::MAX as i128
                && self.lo >= T::MIN_I64 as i128
                && self.hi <= T::MAX_I64 as i128)
    }
}

type InnerColumn<T, C = Leb128> = Column<<T as DeltaValue>::Inner, C, IndexedDeltaWeightFn>;

/// Iterator over realized values in a [`DeltaColumn`].
///
/// `next()` walks the underlying `Column` value-by-value and
/// accumulates a running `i64` prefix.  `nth(n)` uses the column's
/// B-tree to jump directly to the target position and reset the
/// running prefix in O(log n), avoiding an O(n) replay.
pub struct DeltaIter<'a, T: DeltaValue, C: Codec = Leb128> {
    inner: Iter<'a, T::Inner, C>,
    running: i64,
    col: Option<&'a InnerColumn<T, C>>,
    _phantom: PhantomData<T>,
}

impl<T: DeltaValue, C: Codec> Default for DeltaIter<'_, T, C> {
    fn default() -> Self {
        Self {
            inner: Default::default(),
            running: 0,
            col: None,
            _phantom: PhantomData,
        }
    }
}

impl<T: DeltaValue, C: Codec> Iterator for DeltaIter<'_, T, C> {
    type Item = T;

    #[inline]
    fn next(&mut self) -> Option<T> {
        match T::Inner::to_opt(self.inner.next()?) {
            None => Some(T::null_value()),
            Some(d) => {
                self.running += d;
                Some(T::from_i64(self.running))
            }
        }
    }

    fn nth(&mut self, mut n: usize) -> Option<T> {
        if n == 0 {
            return self.next();
        }
        if n >= self.inner.items_left {
            if self.inner.items_left > 0 {
                self.nth(self.inner.items_left - 1);
            }
            return None;
        }

        if self.inner.slab_remaining <= n {
            let pos = self.pos();
            let col = self.col?;
            let found = col.index.find_slab_at_item(pos + n);
            self.running = found.prefix;
            if !self.inner.advance_to_slab(found.index, found.pos) {
                return None;
            }
            n -= self.pos() - pos;
        }
        while let Some(run) = self.inner.next_run_max(n + 1) {
            let delta = T::Inner::to_opt(run.value);
            if let Some(d) = delta {
                self.running += d * run.count as i64;
            }
            if run.count > n {
                return Some(match delta {
                    None => T::null_value(),
                    Some(_) => T::from_i64(self.running),
                });
            }
            n -= run.count
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<T: DeltaValue, C: Codec> Debug for DeltaIter<'_, T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaIter")
            .field("pos", &self.inner.pos())
            .field("running", &self.running)
            .field("items_left", &self.inner.len())
            .finish()
    }
}

impl<T: DeltaValue, C: Codec> ExactSizeIterator for DeltaIter<'_, T, C> {}

impl<'a, T: DeltaValue, C: Codec> DeltaIter<'a, T, C> {
    #[inline]
    pub fn pos(&self) -> usize {
        self.inner.pos()
    }

    #[inline]
    pub fn end_pos(&self) -> usize {
        self.inner.end_pos()
    }

    pub fn set_max(&mut self, pos: usize) {
        self.inner.set_max(pos);
    }

    /// Advance so that the next item is the one at `target`; at or past
    /// it already, stay (as [`Iter::advance_to`] does).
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
    pub fn shift(&mut self, range: Range<usize>) {
        self.set_max(range.end);
        self.advance_to(range.start);
    }

    pub fn advance_by(&mut self, amount: usize) {
        if amount > 0 {
            self.nth(amount - 1);
        }
    }

    pub fn shift_next(&mut self, range: Range<usize>) -> Option<T> {
        assert!(range.start >= self.inner.pos);
        self.inner.set_max(range.end);
        self.nth(range.start - self.inner.pos)
    }

    pub fn suspend(&self) -> DeltaIterState {
        DeltaIterState {
            inner: self.inner.suspend(),
        }
    }

    /// Returns the next [`DeltaRun`], anchored at the current running
    /// value.  Respects the iterator window; a clipped run's remainder
    /// is still a valid self-describing `DeltaRun`.
    pub fn next_run(&mut self) -> Option<DeltaRun> {
        let run = self.inner.next_run()?;
        let prefix = self.running;
        let delta = T::Inner::to_opt(run.value);
        if let Some(d) = delta {
            self.running += d * run.count as i64;
        }
        Some(DeltaRun {
            prefix,
            delta,
            count: run.count,
        })
    }

    /// Adapt into an iterator of [`DeltaRun`]s — the item shape
    /// [`DeltaColumn::splice_runs`] accepts.
    pub fn runs(self) -> DeltaRuns<'a, T, C> {
        DeltaRuns(self)
    }

    /// Narrow the iterator window to the contiguous run of `target`
    /// within a sorted range, returning that range.
    ///
    /// If the value is not found, returns an empty range at the
    /// insertion point and the iterator is positioned there.
    ///
    /// Assumes values within `range` are sorted by `T`'s `Ord` (for
    /// nullable columns that puts null rows first). If they aren't,
    /// the result is unspecified — a wrong or empty range may be
    /// returned — but never a panic, memory unsafety, or column
    /// corruption.
    ///
    /// The encoding stores deltas, so unlike
    /// [`Iter::seek_to_value`](crate::Iter::seek_to_value) there are no
    /// slab-head values to compare against. But the B-tree knows the
    /// running prefix at the start of every slab, and for sorted data
    /// the prefix *is* the realized value — so one descent
    /// (`find_slab_at_prefix`) lands on the
    /// slab where the running sum first reaches the target, without
    /// decoding anything. Only that slab is decoded: a run walk finds
    /// the exact position (repeats of a value are runs of zero deltas,
    /// which is also how the run of the target is extended).
    pub fn seek_to_value(
        &mut self,
        target: T,
        range: impl std::ops::RangeBounds<usize>,
    ) -> Range<usize>
    where
        T: Ord,
    {
        let (start, end) = normalize_range_max(range, self.end_pos());
        self.set_max(end);
        if start > self.pos() {
            self.advance_to(start);
        }
        let start = self.pos();
        if start >= end {
            return start..start;
        }

        // null targets sort first: the run, if any, is the window's
        // leading null rows
        if T::NULLABLE && target == T::null_value() {
            let mut probe = self.clone();
            let mut run_end = start;
            while run_end < end {
                let Some(run) = probe.inner.next_run() else {
                    break;
                };
                if T::Inner::to_opt(run.value).is_some() {
                    break;
                }
                run_end += run.count;
            }
            return start..run_end.min(end);
        }

        let Some(t) = target.try_to_i64() else {
            // outside the storable domain: greater than anything here,
            // so it goes where the items end (the window's end, or the
            // column's if that comes first)
            self.advance_to(end);
            let at = self.pos();
            return at..at;
        };

        // jump the probe to the slab where the running prefix first
        // reaches the target. With garbage outside the (sorted) window
        // the descent can only land early, never late, so clamping to
        // the window start keeps this correct — just slower.
        let mut probe = self.clone();
        if let Some(col) = probe.col {
            let (si, prefix, pos) = col.index.find_slab_at_prefix(t);
            let jump = if pos > start && pos < end {
                Some((si, prefix, pos))
            } else if T::NULLABLE {
                // a null-led slab's prefix is garbage from before the window
                None
            } else {
                // the descent missed the window (the column is sorted only
                // inside it): binary search the window's own slab starts
                let mut lo = col.index.find_slab_at_item(start).index + 1;
                let mut hi = col.index.find_slab_at_item(end - 1).index + 1;
                let mut found = None;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let (prefix, pos) = col.index.slab_start(mid);
                    if prefix < t {
                        found = Some((mid, prefix, pos));
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                found
            };
            if let Some((si, prefix, pos)) = jump {
                probe.running = prefix;
                if !probe.inner.advance_to_slab(si, pos) {
                    probe = self.clone();
                }
            }
        }

        // decode from the slab start: find the first value >= target
        let mut pos = probe.pos();
        let mut running = probe.running;
        let mut run_start = end;
        let mut run_end = end;
        while pos < end {
            let Some(run) = probe.inner.next_run() else {
                break;
            };
            let count = run.count.min(end - pos);
            match T::Inner::to_opt(run.value) {
                // null rows sort before every value
                None => pos += count,
                Some(d) => {
                    let run_final = running + d * count as i64;
                    if run_final < t {
                        running = run_final;
                        pos += count;
                        continue;
                    }
                    // the crossing is inside this run: the j-th item
                    // (1-based) realizes running + j*d
                    // d <= 0 happens at the window boundary (the run
                    // bridges pre-window data) or on all-equal runs: the
                    // first item is the only candidate either way, as it
                    // is when the run starts at or past the target
                    let steps = if d <= 0 || t <= running {
                        1
                    } else {
                        // the least j with running + j*d >= t; `t -
                        // running` is at most the run's `d * count`, but
                        // `t - running + d - 1` can overflow
                        ((t - running - 1) / d + 1) as usize
                    };
                    run_start = pos + steps - 1;
                    let found = running + d * steps as i64 == t;
                    run_end = run_start;
                    if found {
                        run_end += 1;
                        if d == 0 {
                            // the rest of this run repeats the target
                            run_end = pos + count;
                        }
                        if run_end == pos + count {
                            // ended at a run boundary: adjacent runs of
                            // zero deltas keep repeating the target
                            while run_end < end {
                                let Some(run) = probe.inner.next_run() else {
                                    break;
                                };
                                if T::Inner::to_opt(run.value) != Some(0) {
                                    break;
                                }
                                run_end += run.count;
                            }
                            run_end = run_end.min(end);
                        }
                    }
                    break;
                }
            }
        }
        self.advance_to(run_start);
        if run_start == end {
            // above every value: where the items end
            let at = self.pos();
            return at..at;
        }
        run_start..run_end
    }

    /// Scan forward for the next occurrence of `target`, letting the
    /// column's value aggregates skip slabs that cannot contain it.
    ///
    /// Unlike [`Self::seek_to_value`] the values need not be sorted —
    /// this is a find. On a hit, returns the position with the value
    /// consumed: iteration continues with the item after it. On a
    /// miss, returns `None` with the iterator at the end of its
    /// window.
    pub fn scan_to_value(&mut self, target: T) -> Option<usize> {
        if target.try_to_i64().is_none() && T::NULLABLE && target == T::null_value() {
            // nulls are invisible to the value aggregates — plain run scan
            let end = self.end_pos();
            return self.scan_to_null(end);
        }
        self.scan_to_range(target..=target).map(|(pos, _)| pos)
    }

    /// Scan forward for the next value inside `range`, letting the
    /// column's value aggregates skip slabs whose value span cannot
    /// overlap it.
    ///
    /// The values need not be sorted. Within a slab the scan is
    /// run-by-run (a run's values form an arithmetic progression, so
    /// interval membership is O(1)); when a slab is exhausted the
    /// index supplies the next candidate slab and everything in
    /// between is skipped without decoding. Null rows never match.
    ///
    /// On a hit, returns `Some((pos, value))` with the value consumed:
    /// iteration continues with the item after it. On a miss, returns
    /// `None` with the iterator at the end of its window.
    pub fn scan_to_range(&mut self, range: impl std::ops::RangeBounds<T>) -> Option<(usize, T)> {
        use std::ops::Bound;
        let end = self.end_pos();
        if self.pos() >= end {
            return None;
        }

        // resolve the bounds to an inclusive i64 interval, clamped to
        // the storable domain: a null sorts below every value, and a
        // value the domain can't hold (unsigned, past `i64::MAX`) above
        // every value. `None` when nothing can be in range.
        fn bounds<T: DeltaValue>(range: &impl std::ops::RangeBounds<T>) -> Option<(i64, i64)> {
            let null = |v: &T| T::NULLABLE && *v == T::null_value();
            let lo = match range.start_bound() {
                Bound::Unbounded => T::MIN_I64,
                Bound::Included(v) | Bound::Excluded(v) if null(v) => T::MIN_I64,
                Bound::Included(v) => v.try_to_i64()?,
                Bound::Excluded(v) => v.try_to_i64()?.checked_add(1)?,
            };
            let hi = match range.end_bound() {
                Bound::Unbounded => T::MAX_I64,
                Bound::Included(v) | Bound::Excluded(v) if null(v) => return None,
                Bound::Included(v) => v.try_to_i64().unwrap_or(T::MAX_I64),
                Bound::Excluded(v) => match v.try_to_i64() {
                    Some(v) => v.checked_sub(1)?,
                    None => T::MAX_I64,
                },
            };
            (lo <= hi).then_some((lo, hi))
        }
        let Some((lo, hi)) = bounds(&range) else {
            // a miss leaves the iterator at the end of its window
            self.advance_to(end);
            return None;
        };

        // the first item of a delta run hitting `[lo, hi]`, if any:
        // values are `running + d*j` for `j` in `1..=count`
        fn run_hit(running: i64, d: i64, count: usize, lo: i64, hi: i64) -> Option<usize> {
            let j = if d == 0 {
                1
            } else if d > 0 {
                // increasing: first j at or above lo
                match lo.checked_sub(running) {
                    // overflow means further than `count` steps, not one
                    Some(gap) => gap
                        .checked_add(d - 1)
                        .map_or(count as i64, |n| n.div_euclid(d))
                        .max(1),
                    None if lo > running => return None,
                    None => 1,
                }
            } else {
                // decreasing: first j at or below hi. `-i64::MIN` has no
                // negation, and admits only `j == 1` anyway.
                match d.checked_neg() {
                    None => 1,
                    Some(d) => match running.checked_sub(hi) {
                        Some(gap) => gap
                            .checked_add(d - 1)
                            .map_or(count as i64, |n| n.div_euclid(d))
                            .max(1),
                        None if hi > running => 1,
                        None => return None,
                    },
                }
            };
            if j as usize > count {
                return None;
            }
            let v = d.checked_mul(j).and_then(|o| running.checked_add(o))?;
            (lo <= v && v <= hi).then_some(j as usize)
        }

        let mut candidates = self.col.map(|c| c.find_by_value_range(lo, hi));
        loop {
            // scan the rest of the current slab; on a hit, rewind to
            // the mark and step precisely onto it
            let mark = self.clone();
            let mut pos = self.pos();
            let mut running = self.running;
            let mut hit = None;
            while self.inner.slab_remaining > 0 && pos < end {
                let Some(run) = self.inner.next_run() else {
                    break;
                };
                let count = run.count.min(end - pos);
                match T::Inner::to_opt(run.value) {
                    None => pos += count,
                    Some(d) => {
                        if let Some(j) = run_hit(running, d, count, lo, hi) {
                            hit = Some(pos + j - 1);
                            break;
                        }
                        running += d * count as i64;
                        pos += count;
                    }
                }
            }
            if let Some(h) = hit {
                *self = mark;
                let v = self.nth(h - self.pos())?;
                return Some((h, v));
            }

            // No hit in this slab: park or jump. The probe above
            // consumed runs from `self.inner` while tracking pos and
            // running in locals, so any exit that does not fully
            // reposition (the candidate jump resets both) must first
            // rewind to `mark` — otherwise `running` is stale and
            // every value realized after a later window extension is
            // wrong by the unfolded deltas.
            let Some(cands) = candidates.as_mut() else {
                *self = mark;
                self.advance_to(end);
                return None;
            };
            loop {
                let Some((si, items_before, prefix)) = cands.next() else {
                    *self = mark;
                    self.advance_to(end);
                    return None;
                };
                if items_before >= end {
                    *self = mark;
                    self.advance_to(end);
                    return None;
                }
                // candidates arrive in slab order; skip any starting
                // inside the region the probe already cleared
                if items_before < self.pos() {
                    continue;
                }
                self.running = prefix;
                if !self.inner.advance_to_slab(si, items_before) {
                    *self = mark;
                    self.advance_to(end);
                    return None;
                }
                break;
            }
        }
    }

    fn scan_to_null(&mut self, end: usize) -> Option<usize> {
        let mark = self.clone();
        let mut pos = self.pos();
        let mut hit = None;
        while pos < end {
            let Some(run) = self.inner.next_run() else {
                break;
            };
            if T::Inner::to_opt(run.value).is_none() {
                hit = Some(pos);
                break;
            }
            pos += run.count;
        }
        match hit {
            Some(h) if h < end => {
                *self = mark;
                self.nth(h - self.pos())?;
                Some(h)
            }
            _ => {
                // the probe consumed runs without folding them into the
                // iterator state — rewind before parking (see
                // `scan_to_range`)
                *self = mark;
                self.advance_to(end);
                None
            }
        }
    }
}

/// Iterator adapter yielding [`DeltaRun`]s instead of realized values;
/// created by [`DeltaIter::runs`].
#[derive(Debug)]
pub struct DeltaRuns<'a, T: DeltaValue, C: Codec = Leb128>(pub(crate) DeltaIter<'a, T, C>);

impl<T: DeltaValue, C: Codec> Iterator for DeltaRuns<'_, T, C> {
    type Item = DeltaRun;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next_run()
    }
}

pub struct DeltaIterState {
    inner: IterState,
}

impl DeltaIterState {
    pub fn try_resume<'a, T: DeltaValue, C: Codec>(
        &self,
        column: &'a DeltaColumn<T, C>,
    ) -> Result<DeltaIter<'a, T, C>, crate::PackError> {
        let inner = self.inner.try_resume(&column.col)?;
        // the running value is this column's (a state from another column
        // has another's)
        let mut before = column.iter();
        before.advance_by(inner.pos());
        Ok(DeltaIter {
            inner,
            running: before.running,
            col: Some(&column.col),
            _phantom: PhantomData,
        })
    }
}

impl<'a, T: DeltaValue, C: Codec> Clone for DeltaIter<'a, T, C> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            running: self.running,
            col: self.col,
            _phantom: PhantomData,
        }
    }
}

// ── Free helpers ────────────────────────────────────────────────────────────

/// Iterator that maps realized values to their delta encoding relative to
/// a running `prev_realized`.  Null values pass through as `None` and leave
/// `prev_realized` untouched.  No allocation.
pub(crate) fn deltas_from<I: DeltaInner>(
    values: impl Iterator<Item = Option<i64>>,
    mut prev_realized: i64,
) -> impl Iterator<Item = I> {
    values.map(move |v| match v {
        None => I::from_opt(None),
        Some(r) => {
            let d = r - prev_realized;
            prev_realized = r;
            I::from_opt(Some(d))
        }
    })
}

/// One inserted element of a delta splice: a lone realized value
/// (from `splice`) or a whole [`DeltaRun`] (from `splice_runs`).
enum SpliceItem {
    Value(Option<i64>),
    Run(DeltaRun),
}

/// Streaming iterator turning [`SpliceItem`]s + the result of
/// `find_boundaries` into the `(delta, count)` pairs
/// `Column::splice_inner` consumes.  Aligned runs pass through as one
/// pair; a mismatched prefix peels the run's first item into a fix-up
/// delta.  After the input, emits the preserved null run and a
/// recomputed boundary delta.
struct SpliceDeltaIter<It, Out> {
    iter: It,
    running: i64,
    /// Remainder of a peeled run: `(delta, count)` still to emit.
    pending: Option<(i64, usize)>,
    skip: usize,
    next_val: Option<i64>,
    phase: SplicePhase,
    _out: PhantomData<Out>,
}

enum SplicePhase {
    Values,
    NullRun,
    Boundary,
    Done,
}

impl<It: Iterator<Item = SpliceItem>, Out: DeltaInner> SpliceDeltaIter<It, Out> {
    fn new(iter: It, prev: i64, skip: usize, next_val: Option<i64>) -> Self {
        Self {
            iter,
            running: prev,
            pending: None,
            skip,
            next_val,
            phase: SplicePhase::Values,
            _out: PhantomData,
        }
    }
}

impl<It: Iterator<Item = SpliceItem>, Out: DeltaInner> Iterator for SpliceDeltaIter<It, Out> {
    type Item = (Out, usize);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.phase {
                SplicePhase::Values => {
                    if let Some((d, count)) = self.pending.take() {
                        return Some((Out::from_opt(Some(d)), count));
                    }
                    match self.iter.next() {
                        Some(SpliceItem::Value(None)) => return Some((Out::from_opt(None), 1)),
                        Some(SpliceItem::Value(Some(r))) => {
                            let d = r - self.running;
                            self.running = r;
                            return Some((Out::from_opt(Some(d)), 1));
                        }
                        Some(SpliceItem::Run(DeltaRun {
                            delta: None, count, ..
                        })) => return Some((Out::from_opt(None), count)),
                        Some(SpliceItem::Run(DeltaRun {
                            prefix,
                            delta: Some(d),
                            count,
                        })) => {
                            let aligned = prefix == self.running;
                            let first = prefix + d - self.running;
                            self.running = prefix + d * count as i64;
                            if aligned {
                                return Some((Out::from_opt(Some(d)), count));
                            }
                            // Peel: fix-up delta for the first item, then
                            // the rest of the run verbatim.
                            if count > 1 {
                                self.pending = Some((d, count - 1));
                            }
                            return Some((Out::from_opt(Some(first)), 1));
                        }
                        None => {
                            self.phase = if self.next_val.is_some() {
                                SplicePhase::NullRun
                            } else {
                                SplicePhase::Done
                            };
                        }
                    }
                }
                SplicePhase::NullRun => {
                    self.phase = SplicePhase::Boundary;
                    // don't construct a null for a zero-length run — the
                    // non-nullable inner type can't represent one
                    if self.skip > 0 {
                        return Some((Out::from_opt(None), self.skip));
                    }
                }
                SplicePhase::Boundary => {
                    self.phase = SplicePhase::Done;
                    let next = self.next_val.expect("boundary phase requires next_val");
                    return Some((Out::from_opt(Some(next - self.running)), 1));
                }
                SplicePhase::Done => return None,
            }
        }
    }
}

// ── FromIterator / Extend / IntoIterator ────────────────────────────────────

impl<T: DeltaValue, C: Codec> FromIterator<T> for DeltaColumn<T, C> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self::from_values(iter.into_iter().collect())
    }
}

impl<T: DeltaValue, C: Codec> Extend<T> for DeltaColumn<T, C> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        let vals: Vec<T> = iter.into_iter().collect();
        if !vals.is_empty() {
            let len = self.len();
            self.splice(len, 0, vals);
        }
    }
}

impl<'a, T: DeltaValue, C: Codec> IntoIterator for &'a DeltaColumn<T, C> {
    type Item = T;
    type IntoIter = DeltaIter<'a, T, C>;

    fn into_iter(self) -> DeltaIter<'a, T, C> {
        self.iter()
    }
}

// ── Overflow safety tests ───────────────────────────────────────────────────

#[cfg(test)]
mod overflow_tests {
    use super::*;

    #[test]
    fn delta_u32_rejects_i64_overflow() {
        let col = DeltaColumn::<i64>::from_values(vec![u32::MAX as i64 + 1]);
        let bytes = col.save();
        let result = DeltaColumn::<u32>::load(&bytes);
        assert!(
            result.is_err(),
            "DeltaColumn<u32> should reject realized value > u32::MAX"
        );
    }

    #[test]
    fn delta_u32_rejects_negative() {
        let col = DeltaColumn::<i64>::from_values(vec![10, -5]);
        let bytes = col.save();
        let result = DeltaColumn::<u32>::load(&bytes);
        assert!(
            result.is_err(),
            "DeltaColumn<u32> should reject negative delta"
        );
    }

    // ── u64 / usize / i32 domain validation ────────────────────────────

    #[test]
    #[should_panic(expected = "must fit in i64")]
    fn delta_u64_write_panics_above_2_63() {
        let _ = DeltaColumn::<u64>::from_values(vec![i64::MAX as u64 + 1]);
    }

    #[test]
    #[should_panic(expected = "must fit in i64")]
    fn delta_opt_u64_write_panics_above_2_63() {
        let mut col = DeltaColumn::<Option<u64>>::new();
        col.push(Some(u64::MAX));
    }

    #[test]
    #[should_panic(expected = "must fit in i64")]
    fn delta_usize_write_panics_above_2_63() {
        let _ = DeltaColumn::<usize>::from_values(vec![i64::MAX as usize + 1]);
    }

    #[test]
    fn delta_save_to_unless_realized_semantics() {
        // Uniform realized values elide (deltas are [7, 0, 0] internally).
        let col = DeltaColumn::<u64>::from_values(vec![7, 7, 7]);
        let mut out = Vec::new();
        assert!(col.save_to_unless(&mut out, 7).is_empty());
        assert!(out.is_empty());
        // Non-uniform saves, and the bytes match save().
        let col = DeltaColumn::<u64>::from_values(vec![7, 7, 8]);
        let range = col.save_to_unless(&mut out, 7);
        assert_eq!(&out[range], col.save().as_slice());
        // Nullable: all-null elides on None sentinel.
        let col = DeltaColumn::<Option<u32>>::from_values(vec![None, None]);
        let mut out = Vec::new();
        assert!(col.save_to_unless(&mut out, None).is_empty());
        // Mixed does not.
        let col = DeltaColumn::<Option<u32>>::from_values(vec![None, Some(2)]);
        assert!(!col.save_to_unless(&mut out, None).is_empty());
        // Empty column always elides.
        let col = DeltaColumn::<u64>::new();
        let mut out = Vec::new();
        assert!(col.save_to_unless(&mut out, 0).is_empty());
    }

    #[test]
    fn delta_u64_write_accepts_domain_max() {
        let col = DeltaColumn::<u64>::from_values(vec![0, i64::MAX as u64]);
        assert_eq!(col.get(1), Some(i64::MAX as u64));
        let bytes = col.save();
        let loaded = DeltaColumn::<u64>::load(&bytes).unwrap();
        assert_eq!(loaded.get(1), Some(i64::MAX as u64));
    }

    #[test]
    fn delta_u64_load_rejects_negative() {
        let col = DeltaColumn::<i64>::from_values(vec![10, -5]);
        let bytes = col.save();
        assert!(
            DeltaColumn::<u64>::load(&bytes).is_err(),
            "DeltaColumn<u64> should reject negative realized values"
        );
    }

    #[test]
    fn delta_opt_u64_load_rejects_negative() {
        let col = DeltaColumn::<Option<i64>>::from_values(vec![Some(3), Some(-1)]);
        let bytes = col.save();
        assert!(DeltaColumn::<Option<u64>>::load(&bytes).is_err());
    }

    #[test]
    fn delta_usize_load_rejects_negative() {
        let col = DeltaColumn::<i64>::from_values(vec![0, -1]);
        let bytes = col.save();
        assert!(DeltaColumn::<usize>::load(&bytes).is_err());
    }

    #[test]
    fn delta_i32_load_rejects_out_of_range() {
        let col = DeltaColumn::<i64>::from_values(vec![i32::MAX as i64 + 1]);
        let bytes = col.save();
        assert!(
            DeltaColumn::<i32>::load(&bytes).is_err(),
            "DeltaColumn<i32> should reject values above i32::MAX"
        );
        let col = DeltaColumn::<i64>::from_values(vec![i32::MIN as i64 - 1]);
        let bytes = col.save();
        assert!(DeltaColumn::<i32>::load(&bytes).is_err());
    }

    #[test]
    fn delta_i32_load_accepts_bounds() {
        let col = DeltaColumn::<i64>::from_values(vec![i32::MIN as i64, i32::MAX as i64]);
        let bytes = col.save();
        let loaded = DeltaColumn::<i32>::load(&bytes).unwrap();
        assert_eq!(loaded.get(0), Some(i32::MIN));
        assert_eq!(loaded.get(1), Some(i32::MAX));
    }

    #[test]
    fn delta_load_rejects_running_sum_overflow() {
        // Hostile bytes: two i64::MAX deltas overflow the running sum.
        // Must be a clean Err in every build profile, never a panic.
        use crate::encoding::EncoderApi;
        let bytes = crate::Encoder::<Option<i64>>::encode([Some(i64::MAX), Some(i64::MAX)]);
        assert!(
            DeltaColumn::<i64>::load(&bytes).is_err(),
            "overflowing running sum should be a load error"
        );
    }

    #[test]
    fn delta_load_rejects_wrapped_within_slab_overflow() {
        // A single run {delta: 2^62, count: 8}: true partials climb to
        // 2^65 (overflow), but *wrapping* math lands back on 0, making
        // the slab aggregate read as a plausible {min: 0, max: 2^62}.
        // Checked accumulation must reject it instead.
        use crate::encoding::EncoderApi;
        let bytes = crate::Encoder::<Option<i64>>::encode(std::iter::repeat_n(Some(1i64 << 62), 8));
        assert!(
            DeltaColumn::<u64>::load(&bytes).is_err(),
            "wrapped within-slab overflow must be a load error"
        );
    }

    #[test]
    fn delta_load_rejects_cross_slab_overflow() {
        // Each slab's partials fit i64, but the running sum across slabs
        // exceeds the domain — only the per-slab aggregate walk sees it.
        use crate::encoding::EncoderApi;
        let bytes = crate::Encoder::<Option<i64>>::encode([
            Some((1i64 << 62) - 1),
            Some(1),
            Some((1i64 << 62) - 1),
            Some(1),
        ]);
        let opts = crate::LoadOpts::new().with_max_segments(2);
        assert!(
            DeltaColumn::<u64>::load_with(&bytes, opts).is_err(),
            "cross-slab running-sum overflow must be a load error"
        );
    }

    #[test]
    fn delta_u64_find_by_value_out_of_domain_is_empty() {
        // Queries for unstorable values are "not found", not a panic —
        // consistent with find_by_range's TryInto guard.
        let col = DeltaColumn::<u64>::from_values(vec![1, 2, 3]);
        assert_eq!(col.find_by_value(u64::MAX).count(), 0);
        assert_eq!(col.find_first(i64::MAX as u64 + 1), None);
        // In-domain queries still work.
        assert_eq!(col.find_first(2), Some(1));
    }

    #[test]
    fn delta_opt_u64_find_by_value_out_of_domain_is_empty() {
        let col = DeltaColumn::<Option<u64>>::from_values(vec![Some(1), None, Some(3)]);
        assert_eq!(col.find_by_value(Some(u64::MAX)).count(), 0);
        assert_eq!(col.find_first(Some(3)), Some(2));
    }

    #[test]
    fn delta_u64_find_by_range_out_of_domain_is_empty() {
        // find_by_range guards via TryInto and returns empty for
        // unrepresentable targets (find_by_value panics instead — the
        // loud variant of the same domain violation).
        let col = DeltaColumn::<u64>::from_values(vec![1, 2, 3]);
        assert_eq!(col.find_by_range(u64::MAX - 1..u64::MAX).count(), 0);
    }

    #[test]
    fn delta_u32_accepts_max_u32() {
        let col = DeltaColumn::<i64>::from_values(vec![u32::MAX as i64]);
        let bytes = col.save();
        let loaded = DeltaColumn::<u32>::load(&bytes);
        assert!(loaded.is_ok(), "DeltaColumn<u32> should accept u32::MAX");
        assert_eq!(loaded.unwrap().get(0), Some(u32::MAX));
    }

    // ── DeltaEncoder domain ────────────────────────────────────────────
    //
    // A delta column's values must lie within a range narrower than 2^63
    // (see `DeltaValue`): a delete can make any two of them neighbours, and
    // their difference must fit in a delta. `DeltaColumn` panics on writes
    // outside that domain and `load` rejects bytes holding them, but
    // `DeltaEncoder` wrote them, so its bytes then failed to load (in debug
    // builds, it sometimes panicked on the arithmetic instead).

    /// Whether `f` panics with the encoder's out-of-domain message, or
    /// returns its result.
    fn out_of_domain<R>(f: impl FnOnce() -> R + std::panic::UnwindSafe) -> Result<R, ()> {
        panics_with("delta values out of domain", f)
    }

    /// Whether `f` panics with a message containing `expected`, or
    /// returns its result.
    fn panics_with<R>(
        expected: &str,
        f: impl FnOnce() -> R + std::panic::UnwindSafe,
    ) -> Result<R, ()> {
        std::panic::catch_unwind(f).map_err(|e| {
            let msg = e
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| e.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            assert!(msg.contains(expected), "unexpected panic: {msg}");
        })
    }

    /// Mostly values at the domain's edges and around 0, where a span is
    /// just under or just over 2^63.
    fn edge_or_any() -> impl proptest::strategy::Strategy<Value = i64> {
        use proptest::prelude::*;
        prop_oneof![
            proptest::sample::select(vec![
                i64::MIN,
                i64::MIN + 1,
                -1,
                0,
                1,
                i64::MAX - 1,
                i64::MAX
            ]),
            any::<i64>(),
        ]
    }

    proptest::proptest! {
        /// `DeltaEncoder` panics exactly when the values (nulls aside) span
        /// 2^63 or more, even when neighbours are close; otherwise its
        /// bytes load back as the values. Both `append` and `encode_to`.
        #[test]
        fn delta_encoder_rejects_values_spanning_2_63(
            vals in proptest::collection::vec(proptest::option::of(edge_or_any()), 0..8),
        ) {
            let present = vals.iter().flatten().map(|&v| v as i128);
            let span = present.clone().max().unwrap_or(0) - present.min().unwrap_or(0);
            let in_domain = span <= i64::MAX as i128;

            let appended = out_of_domain(|| {
                let mut e = DeltaEncoder::<Option<i64>>::new();
                for &v in &vals {
                    e.append(v);
                }
                e.save()
            });
            let encoded = out_of_domain(|| {
                let mut out = Vec::new();
                DeltaEncoder::<Option<i64>>::encode_to(&mut out, vals.iter().copied());
                out
            });
            let flat: Vec<i64> = vals.iter().flatten().copied().collect();
            let non_null = out_of_domain(|| {
                let mut e = DeltaEncoder::<i64>::new();
                for &v in &flat {
                    e.append(v);
                }
                e.save()
            });
            proptest::prop_assert_eq!(appended.is_ok(), in_domain, "append {:?}", vals);
            proptest::prop_assert_eq!(encoded.is_ok(), in_domain, "encode_to {:?}", vals);
            proptest::prop_assert_eq!(non_null.is_ok(), in_domain, "non-null {:?}", flat);

            if let (Ok(appended), Ok(encoded), Ok(non_null)) = (appended, encoded, non_null) {
                proptest::prop_assert_eq!(&appended, &encoded);
                let loaded = DeltaColumn::<Option<i64>>::load(&appended).unwrap().to_vec();
                proptest::prop_assert_eq!(loaded, vals);
                let loaded = DeltaColumn::<i64>::load(&non_null).unwrap().to_vec();
                proptest::prop_assert_eq!(loaded, flat);
            }
        }
    }

    // ── DeltaRun domain ────────────────────────────────────────────────
    //
    // `DeltaColumn::splice_runs` and `DeltaEdit::insert_runs` take
    // `DeltaRun`s, whose values must lie in the column's domain. But a run
    // carries no type, so runs from an `i64` column went into a `u32`
    // column unchecked: `[-5, 7]` spliced into `[1, 2, 3]` read back as
    // `[1, 4294967291, 7, 2, 3]`, which `save` then wrote and `load`
    // rejected. Now each run's values are checked against the domain.

    /// Mostly values in or near a `u32`'s domain, some far outside it.
    fn around_u32() -> impl proptest::strategy::Strategy<Value = i64> {
        use proptest::prelude::*;
        prop_oneof![
            4 => 0..20i64,
            1 => proptest::sample::select(vec![
                -5,
                -1,
                u32::MAX as i64,
                u32::MAX as i64 + 1,
                1 << 40,
            ]),
        ]
    }

    proptest::proptest! {
        /// Runs copied from a wider column panic exactly when one of their
        /// values is outside the column's domain, through `splice_runs` or
        /// the cursor's `insert_runs`. Otherwise they copy as values do,
        /// and the column saves and loads.
        #[test]
        fn delta_runs_inserted_must_lie_in_the_domain(
            src in proptest::collection::vec(around_u32(), 0..8),
            opt_src in proptest::collection::vec(proptest::option::of(-2..3i64), 0..8),
            dst in proptest::collection::vec(0..5u32, 1..6),
            at in proptest::prelude::any::<proptest::sample::Index>(),
            del in 0..3usize,
        ) {
            use proptest::prop_assert_eq;
            let at = at.index(dst.len() + 1);
            let del = del.min(dst.len() - at);

            let in_domain = src.iter().all(|&v| u32::try_from(v).is_ok());
            let spliced = panics_with("delta run out of domain", || {
                let src = DeltaColumn::<i64>::from_values(src.clone());
                let mut col = DeltaColumn::<u32>::from_values(dst.clone());
                col.splice_runs(at, del, src.iter().runs());
                col
            });
            prop_assert_eq!(spliced.is_ok(), in_domain, "{:?} into a u32 column", src);
            if let Ok(col) = spliced {
                let mut want = dst.clone();
                want.splice(at..at + del, src.iter().map(|&v| v as u32));
                prop_assert_eq!(col.to_vec(), want.clone());
                prop_assert_eq!(DeltaColumn::<u32>::load(&col.save()).unwrap().to_vec(), want);
            }

            let dst: Vec<Option<u64>> = dst.iter().map(|&v| Some(v as u64)).collect();
            let in_domain = opt_src.iter().flatten().all(|&v| v >= 0);
            let inserted = panics_with("delta run out of domain", || {
                let src = DeltaColumn::<Option<i64>>::from_values(opt_src.clone());
                let mut col = DeltaColumn::<Option<u64>>::from_values(dst.clone());
                {
                    let mut e = col.edit();
                    e.seek(at).delete(del).insert_runs(src.iter().runs());
                }
                col
            });
            prop_assert_eq!(inserted.is_ok(), in_domain, "{:?} into an Option<u64> column", opt_src);
            if let Ok(col) = inserted {
                let mut want = dst.clone();
                want.splice(at..at + del, opt_src.iter().map(|v| v.map(|v| v as u64)));
                prop_assert_eq!(col.to_vec(), want.clone());
                prop_assert_eq!(DeltaColumn::<Option<u64>>::load(&col.save()).unwrap().to_vec(), want);
            }
        }
    }

    // ── load: values spanning 2^63 ─────────────────────────────────────
    //
    // A delta column's values must lie within a 2^63-wide range, so that
    // a delete can always store the difference of the two values it makes
    // neighbours. `load` checked each value against the type's bounds,
    // all of `i64` for `i64` columns, but not the range they span. So it
    // accepted the values `i64::MAX, 0, i64::MIN + 2`, and deleting the 0
    // then panicked. The bytes are untrusted: automerge loads its change
    // timestamps as a `DeltaColumn<i64>`.

    /// Mostly deltas at `i64`'s edges, where values or their span overflow.
    fn edge_delta() -> impl proptest::strategy::Strategy<Value = i64> {
        use proptest::prelude::*;
        prop_oneof![
            -3..3i64,
            proptest::sample::select(vec![
                i64::MAX,
                -i64::MAX,
                i64::MIN,
                i64::MIN + 2,
                1 << 62,
                -(1 << 62),
            ]),
        ]
    }

    /// The values `deltas` realize (nulls hold no delta), or `None` if
    /// a delta column must reject them: a value outside `i64`, or values
    /// spanning 2^63 or more.
    fn realize(deltas: &[Option<i64>]) -> Option<Vec<Option<i64>>> {
        let mut running = 0i128;
        let values: Vec<Option<i128>> = deltas
            .iter()
            .map(|d| {
                d.map(|d| {
                    running += d as i128;
                    running
                })
            })
            .collect();
        let present = values.iter().flatten();
        let (lo, hi) = (present.clone().min(), present.max());
        if let (Some(&lo), Some(&hi)) = (lo, hi) {
            if lo < i64::MIN as i128 || hi > i64::MAX as i128 || hi - lo > i64::MAX as i128 {
                return None;
            }
        }
        Some(values.into_iter().map(|v| v.map(|v| v as i64)).collect())
    }

    /// Load `bytes` as a delta column with `max_seg`: it must load
    /// exactly when `want` is `Some`, hold those values, and take a delete
    /// of any one of them.
    fn check_load_span<T>(
        bytes: &[u8],
        max_seg: usize,
        want: Option<Vec<T>>,
    ) -> Result<(), proptest::test_runner::TestCaseError>
    where
        T: DeltaValue + PartialEq + Debug,
    {
        use proptest::{prop_assert, prop_assert_eq};
        let opts = crate::LoadOpts::new().with_max_segments(max_seg);
        let loaded = DeltaColumn::<T>::load_with(bytes, opts);
        let Some(want) = want else {
            let rejected = matches!(&loaded, Err(PackError::InvalidValue(_)));
            prop_assert!(
                rejected,
                "expected an invalid-value error, got {:?}",
                loaded.map(|c| c.to_vec())
            );
            return Ok(());
        };
        let col =
            loaded.map_err(|e| proptest::test_runner::TestCaseError::fail(format!("{e:?}")))?;
        prop_assert_eq!(&col.to_vec(), &want);
        for i in 0..want.len() {
            let mut edited = col.clone();
            edited.remove(i);
            let mut want = want.clone();
            want.remove(i);
            prop_assert_eq!(edited.to_vec(), want, "after deleting {}", i);
        }
        Ok(())
    }

    proptest::proptest! {
        /// Data loads exactly when every value fits an `i64` and the
        /// non-null values span less than 2^63, in one slab or a slab per
        /// value. A leading null doesn't widen the span to the 0 the
        /// running sum starts from. What loads holds its values, and any
        /// one of them can be deleted.
        #[test]
        fn delta_load_rejects_values_spanning_2_63(
            deltas in proptest::collection::vec(proptest::option::of(edge_delta()), 0..6),
            max_seg in proptest::sample::select(vec![2usize, 64]),
        ) {
            use crate::encoding::EncoderApi;
            let want = realize(&deltas);
            let bytes = crate::Encoder::<Option<i64>>::encode(deltas.iter().copied());
            check_load_span(&bytes, max_seg, want)?;

            let flat: Vec<Option<i64>> = deltas.iter().flatten().map(|&d| Some(d)).collect();
            let want = realize(&flat).map(|v| v.into_iter().flatten().collect::<Vec<i64>>());
            let flat: Vec<i64> = flat.into_iter().flatten().collect();
            let bytes = crate::Encoder::<i64>::encode(flat.iter().copied());
            check_load_span(&bytes, max_seg, want)?;
        }
    }

    // ── edits: values spanning 2^63 ────────────────────────────────────
    //
    // Edits checked each value against the type's bounds, all of `i64`,
    // but not the range the values span: inserts could build a column
    // `load` rejects, whose later deletes panicked.

    /// Values near both ends of `i64` and around 0.
    fn span_edge() -> impl proptest::strategy::Strategy<Value = Option<i64>> {
        proptest::option::weighted(
            0.85,
            proptest::sample::select(vec![
                0,
                1,
                -5,
                1 << 62,
                -(1 << 62),
                i64::MAX,
                i64::MAX - 5,
                i64::MIN,
                i64::MIN + 1,
                i64::MIN + 4,
            ]),
        )
    }

    #[derive(Clone, Debug)]
    enum SpanEdit {
        Insert(proptest::sample::Index, Option<i64>),
        Push(Option<i64>),
        Cursor(proptest::sample::Index, Vec<Option<i64>>),
        /// runs copied from a column of these values (if it is one)
        Runs(proptest::sample::Index, Vec<Option<i64>>),
        Remove(proptest::sample::Index),
    }

    fn span_edit() -> impl proptest::strategy::Strategy<Value = SpanEdit> {
        use proptest::prelude::*;
        let values = || proptest::collection::vec(span_edge(), 1..3);
        prop_oneof![
            (any::<proptest::sample::Index>(), span_edge())
                .prop_map(|(i, v)| SpanEdit::Insert(i, v)),
            span_edge().prop_map(SpanEdit::Push),
            (any::<proptest::sample::Index>(), values()).prop_map(|(i, v)| SpanEdit::Cursor(i, v)),
            (any::<proptest::sample::Index>(), values()).prop_map(|(i, v)| SpanEdit::Runs(i, v)),
            any::<proptest::sample::Index>().prop_map(SpanEdit::Remove),
        ]
    }

    /// Whether the non-null `values` span less than 2^63.
    fn within_span(values: &[Option<i64>]) -> bool {
        let present = values.iter().flatten().map(|&v| v as i128);
        match (present.clone().min(), present.max()) {
            (Some(lo), Some(hi)) => hi - lo <= i64::MAX as i128,
            _ => true,
        }
    }

    /// Run `f`, a write. A panic must say the values would span 2^63 or
    /// more, or that a slab's aggregate overflows, or, in a debug build,
    /// be an arithmetic overflow on the way there (where the index's
    /// aggregates would wrap); it is returned as `Err`.
    fn span_check<R>(f: impl FnOnce() -> R + std::panic::UnwindSafe) -> Result<R, String> {
        std::panic::catch_unwind(f).map_err(|e| {
            let msg = e
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| e.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            let overflow = cfg!(debug_assertions) && msg.contains("with overflow");
            // (or, before the check, a slab's aggregate overflowing)
            let rejected = msg.contains("span 2^63 or more")
                || (msg.contains("delta value overflows i64")
                    || msg.contains("delta run overflows i64"));
            assert!(rejected || overflow, "unexpected panic: {msg}");
            msg
        })
    }

    /// Whether writes that must be rejected can be run, through a `DeltaEdit`
    /// cursor (`cursor`) or not. A rejection can panic partway through an
    /// edit, and the cursor's `Drop` then settles again, or the column's
    /// `Edit` closes, and panics again while unwinding, which aborts: a
    /// separate bug. A cursor's can in any build, a splice's in a debug
    /// build, where it can overflow first.
    fn rejections_run(cursor: bool) -> bool {
        !cursor && !cfg!(debug_assertions)
    }

    /// [`span_check`] for a write leaving the column `want`, or `None`
    /// where it must be rejected and [`rejections_run`] says not to run it.
    fn guarded<R>(
        cursor: bool,
        want: &[Option<i64>],
        f: impl FnOnce() -> R + std::panic::UnwindSafe,
    ) -> Option<Result<R, String>> {
        (rejections_run(cursor) || within_span(want)).then(|| span_check(f))
    }

    // Rejections a debug build can run (see [`rejections_run`]): each
    // panics once, on the span check.

    #[test]
    #[should_panic(expected = "span 2^63 or more")]
    fn inserts_that_widen_the_span_panic() {
        let mut col = DeltaColumn::<i64>::from_values(vec![0, 1, 2]);
        col.insert(3, i64::MAX);
        col.insert(0, i64::MIN + 1);
    }

    /// (`from_values` used to panic only where two equal deltas formed a
    /// run whose sum overflows.)
    #[test]
    #[should_panic(expected = "span 2^63 or more")]
    fn from_values_that_span_too_much_panics() {
        DeltaColumn::<i64>::from_values(vec![i64::MIN + 1, 0, 1, i64::MAX]);
    }

    #[test]
    #[should_panic(expected = "span 2^63 or more")]
    fn a_push_one_past_the_widest_span_panics() {
        let mut col = DeltaColumn::<i64>::from_values(vec![0, i64::MAX]);
        col.push(-1);
    }

    /// -5, then 2^62 - 5 and 2^63 - 4: every delta and sum fits, the span
    /// doesn't.
    #[test]
    #[should_panic(expected = "span 2^63 or more")]
    fn a_run_that_widens_the_span_panics() {
        let mut col = DeltaColumn::<i64>::from_values(vec![-5]);
        let runs = [
            DeltaRun {
                prefix: -5,
                delta: Some(1 << 62),
                count: 1,
            },
            DeltaRun {
                prefix: (1 << 62) - 5,
                delta: Some((1 << 62) + 1),
                count: 1,
            },
        ];
        col.splice_runs(1, 0, runs);
    }

    /// A cursor insert that widens the span panics when the cursor
    /// finishes.
    #[test]
    #[should_panic(expected = "span 2^63 or more")]
    fn a_cursor_insert_that_widens_the_span_panics() {
        let mut col = DeltaColumn::<Option<i64>>::from_values(vec![Some(5), None, Some(i64::MAX)]);
        let mut e = col.edit();
        e.insert(Some(-2));
        e.finish();
    }

    /// The index merges its slabs' aggregates with wrapping arithmetic, so
    /// after an edit its root can't bound the values. Here the slabs hold
    /// `MAX - 5` and `MAX - 5, MIN + 4`: the step between them wraps to
    /// +10, and the root's least and greatest running sums both come out
    /// as `MAX - 5`. (A debug build panics before that, on the
    /// subtraction.)
    #[test]
    #[should_panic]
    fn a_cursor_span_the_index_wraps_around_panics() {
        let mut col = DeltaColumn::<i64>::with_max_segments(2);
        col.splice(0, 0, [i64::MAX - 5]);
        let mut e = col.edit();
        e.seek(1);
        e.insert(i64::MAX - 5);
        e.insert(i64::MIN + 4);
        e.finish();
    }

    proptest::proptest! {
        /// `from_values`, `insert`, `push`, a cursor's inserts and
        /// `splice_runs` on a nullable `i64` column, with values near both
        /// ends of `i64`, panic exactly when the column's non-null values
        /// would span 2^63 or more. Otherwise it holds the model's values,
        /// saves, loads, and takes a delete of any one of them. Removes
        /// never panic. Writes that must be rejected run only where
        /// [`rejections_run`].
        #[test]
        fn delta_edits_reject_values_spanning_2_63(
            start in proptest::collection::vec(span_edge(), 0..4),
            edits in proptest::collection::vec(span_edit(), 0..5),
            max_seg in proptest::sample::select(vec![2usize, 64]),
        ) {
            use proptest::prop_assert_eq;
            use std::panic::AssertUnwindSafe;
            if !rejections_run(false) && !within_span(&start) {
                return Ok(());
            }
            let built = span_check(|| {
                let mut col = DeltaColumn::<Option<i64>>::with_max_segments(max_seg);
                col.splice(0, 0, start.iter().copied());
                col
            });
            let from_values = span_check(|| DeltaColumn::<Option<i64>>::from_values(start.clone()));
            prop_assert_eq!(built.is_ok(), within_span(&start), "{:?}", start);
            prop_assert_eq!(from_values.is_ok(), within_span(&start), "from_values {:?}", start);
            let Ok(mut col) = built else { return Ok(()) };
            let mut model = start.clone();

            for edit in &edits {
                let mut want = model.clone();
                let len = model.len();
                let done = match edit {
                    SpanEdit::Insert(i, v) => {
                        let at = i.index(len + 1);
                        want.insert(at, *v);
                        guarded(false, &want, AssertUnwindSafe(|| col.insert(at, *v)))
                    }
                    SpanEdit::Push(v) => {
                        want.push(*v);
                        guarded(false, &want, AssertUnwindSafe(|| col.push(*v)))
                    }
                    SpanEdit::Cursor(i, vs) => {
                        let at = i.index(len + 1);
                        // in a debug build, a cursor insert 2^63 or more from the
                        // value the cursor started after (or 0 at the front)
                        // overflows what `DeltaEdit::insert` owes the values after
                        // it (`adjust += r - v`), a separate bug
                        let running = model[..at].iter().flatten().last().copied().unwrap_or(0);
                        let far = vs
                            .iter()
                            .flatten()
                            .any(|&v| (v as i128 - running as i128).abs() > i64::MAX as i128);
                        if cfg!(debug_assertions) && far {
                            continue;
                        }
                        want.splice(at..at, vs.iter().copied());
                        guarded(true, &want, AssertUnwindSafe(|| {
                            let mut e = col.edit();
                            e.seek(at);
                            for &v in vs {
                                e.insert(v);
                            }
                            e.finish();
                        }))
                    }
                    SpanEdit::Runs(i, vs) => {
                        // a source column must hold values that fit too
                        if !within_span(vs) {
                            continue;
                        }
                        let src = DeltaColumn::<Option<i64>>::from_values(vs.clone());
                        let at = i.index(len + 1);
                        want.splice(at..at, vs.iter().copied());
                        guarded(false, &want, AssertUnwindSafe(|| col.splice_runs(at, 0, src.iter().runs())))
                    }
                    SpanEdit::Remove(_) if len == 0 => continue,
                    SpanEdit::Remove(i) => {
                        let at = i.index(len);
                        want.remove(at);
                        guarded(false, &want, AssertUnwindSafe(|| col.remove(at)))
                    }
                };
                let Some(done) = done else { continue };
                prop_assert_eq!(done.is_ok(), within_span(&want), "{:?} on {:?}", edit, model);
                if done.is_err() {
                    break;
                }
                model = want;
                prop_assert_eq!(col.to_vec(), model.clone(), "{:?}", edit);
                check_load_span(&col.save(), max_seg, Some(model.clone()))?;
            }
        }
    }
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;

    #[test]
    fn append_run_matches_per_value_appends() {
        let cases: Vec<(Vec<i64>, usize)> = vec![
            (vec![10, 20, 30, 40, 5, 5, 5, 6, 7, 8], 0),
            (vec![7, 7, 7, 7], 0),
            (vec![1, 2, 3, 4, 5, 6], 3),
            (vec![3, 1, 4, 1, 5, 9, 2, 6], 2),
        ];
        for (values, split) in cases {
            let col = DeltaColumn::<i64>::from_values(values.clone());
            // start the copy mid-column so the first run's prefix is not
            // the encoder's own running value
            let mut by_value = DeltaEncoder::<i64>::new();
            let mut by_run = DeltaEncoder::<i64>::new();
            by_value.append(-3);
            by_run.append(-3);
            by_value.extend(values[split..].iter().copied());
            for run in col.iter_range(split..values.len()).runs() {
                by_run.append_run(run);
            }
            assert_eq!(by_run.save(), by_value.save(), "{values:?} from {split}");
        }
    }

    #[test]
    #[should_panic(expected = "span 2^63 or more")]
    fn append_run_refuses_values_too_far_apart() {
        let mut enc = DeltaEncoder::<i64>::new();
        enc.append(-2);
        enc.append_run(DeltaRun {
            prefix: 0,
            delta: Some(i64::MAX / 2),
            count: 2,
        });
        enc.save();
    }

    #[test]
    fn append_run_keeps_uniform_and_nulls() {
        let mut by_run = DeltaEncoder::<i64>::new();
        by_run.append_run(DeltaRun {
            prefix: 0,
            delta: Some(4),
            count: 1,
        });
        by_run.append_run(DeltaRun {
            prefix: 4,
            delta: Some(0),
            count: 5,
        });
        assert_eq!(by_run.save_to_unless(&mut Vec::new(), 4), 0..0);

        let mut by_run = DeltaEncoder::<i64>::new();
        by_run.append_run(DeltaRun {
            prefix: 0,
            delta: Some(4),
            count: 3,
        });
        assert_ne!(by_run.save_to_unless(&mut Vec::new(), 4), 0..0);

        let mut by_value = DeltaEncoder::<Option<i64>>::new();
        let mut by_run = DeltaEncoder::<Option<i64>>::new();
        for v in [Some(2), None, None, Some(3), Some(4)] {
            by_value.append(v);
        }
        by_run.append_run(DeltaRun {
            prefix: 0,
            delta: Some(2),
            count: 1,
        });
        by_run.append_run(DeltaRun {
            prefix: 2,
            delta: None,
            count: 2,
        });
        by_run.append_run(DeltaRun {
            prefix: 2,
            delta: Some(1),
            count: 2,
        });
        assert_eq!(by_run.save(), by_value.save());
    }

    // ── next_run / runs / splice_runs ──────────────────────────────────────

    #[test]
    fn next_run_shapes() {
        // deltas: [10, 10, 10, 10, -35] → one run of 4, one of 1
        let col = DeltaColumn::<_>::from_values(vec![10i64, 20, 30, 40, 5]);
        let mut it = col.iter();
        assert_eq!(
            it.next_run(),
            Some(DeltaRun {
                prefix: 0,
                delta: Some(10),
                count: 4
            })
        );
        assert_eq!(
            it.next_run(),
            Some(DeltaRun {
                prefix: 40,
                delta: Some(-35),
                count: 1
            })
        );
        assert_eq!(it.next_run(), None);
    }

    #[test]
    fn next_run_partial_after_advance() {
        let col = DeltaColumn::<_>::from_values(vec![10u64, 20, 30, 40]);
        let mut it = col.iter();
        it.advance_by(2);
        // remainder of the run, re-anchored at the current running value
        assert_eq!(
            it.next_run(),
            Some(DeltaRun {
                prefix: 20,
                delta: Some(10),
                count: 2
            })
        );
    }

    #[test]
    fn next_run_nulls() {
        let col =
            DeltaColumn::<Option<u32>>::from_values(vec![Some(1), None, None, Some(2), Some(3)]);
        let mut it = col.iter();
        assert_eq!(
            it.next_run(),
            Some(DeltaRun {
                prefix: 0,
                delta: Some(1),
                count: 1
            })
        );
        // nulls don't advance the running value
        assert_eq!(
            it.next_run(),
            Some(DeltaRun {
                prefix: 1,
                delta: None,
                count: 2
            })
        );
        assert_eq!(
            it.next_run(),
            Some(DeltaRun {
                prefix: 1,
                delta: Some(1),
                count: 2
            })
        );
        assert_eq!(it.next_run(), None);
    }

    #[test]
    fn splice_runs_hand_built() {
        let mut col = DeltaColumn::<u64>::new();
        col.splice_runs(
            0,
            0,
            [DeltaRun {
                prefix: 0,
                delta: Some(1),
                count: 5,
            }],
        );
        assert_eq!(col.to_vec(), vec![1, 2, 3, 4, 5]);

        // zero-count runs are a no-op
        col.splice_runs(
            0,
            0,
            [DeltaRun {
                prefix: 0,
                delta: Some(7),
                count: 0,
            }],
        );
        assert_eq!(col.to_vec(), vec![1, 2, 3, 4, 5]);
    }

    /// runs()-based splice must produce the same realized values as
    /// per-item splice, across aligned, misaligned, deleting, and
    /// null-bearing cases.
    #[test]
    fn splice_runs_matches_per_item_splice() {
        let base: Vec<Option<i64>> = vec![Some(100), Some(200), None, Some(300)];
        let src: Vec<Option<i64>> = vec![
            Some(5),
            Some(6),
            Some(7),
            Some(8),
            None,
            None,
            Some(8),
            Some(1000),
        ];
        let src_col = DeltaColumn::<_>::from_values(src.clone());
        let ranges = [0..8, 1..4, 2..7, 3..3, 5..8];
        for range in ranges {
            for (at, del) in [(0, 0), (1, 0), (2, 2), (4, 0), (0, 4)] {
                let mut a = DeltaColumn::<_>::from_values(base.clone());
                let mut b = DeltaColumn::<_>::from_values(base.clone());
                a.splice_runs(at, del, src_col.iter_range(range.clone()).runs());
                b.splice(at, del, src_col.iter_range(range.clone()));
                assert_eq!(a.to_vec(), b.to_vec(), "range={range:?} at={at} del={del}");
            }
        }
    }

    /// Splicing a mid-column range of one delta column into another:
    /// the first non-null run misaligns (one peel), everything after
    /// lines up and copies run-for-run.
    #[test]
    fn splice_runs_cross_column() {
        let src = DeltaColumn::<_>::from_values(vec![5u64, 6, 7, 8, 9, 50, 51, 52]);
        let mut dst = DeltaColumn::<_>::from_values(vec![1000u64, 2000, 3000]);
        dst.splice_runs(1, 0, src.iter_range(1..7).runs());
        assert_eq!(dst.to_vec(), vec![1000, 6, 7, 8, 9, 50, 51, 2000, 3000]);
    }

    /// runs().ranges() on a delta column: scattered ranges splice like
    /// the per-item equivalent, each range re-anchored mid-run; touching
    /// ranges behave like their union.
    #[test]
    fn splice_runs_with_ranges() {
        use crate::Shiftable;
        let values: Vec<u64> = (0..40).map(|i| i * 3).collect();
        let src = DeltaColumn::<_>::from_values(values.clone());

        let mut a = DeltaColumn::<_>::from_values(vec![7u64, 8]);
        let mut b = a.clone();
        a.splice_runs(1, 0, src.iter().runs().ranges([0..4, 10..13, 20..33]));
        b.splice(
            1,
            0,
            [0..4, 10..13, 20..33]
                .into_iter()
                .flat_map(|r| values[r].to_vec()),
        );
        assert_eq!(a.to_vec(), b.to_vec());

        // touching ranges == their union, and the clipped run re-merges
        // into canonical form
        let mut a = DeltaColumn::<_>::from_values(vec![7u64, 8]);
        let mut b = a.clone();
        a.splice_runs(1, 0, src.iter().runs().ranges([10..15, 15..20]));
        b.splice_runs(1, 0, src.iter().runs().ranges([10..20]));
        assert_eq!(a.to_vec(), b.to_vec());
        assert_eq!(a.save(), b.save());
    }

    /// copy_ranges: direct and inverted agree with the per-item
    /// reference — misaligned seams, null runs, deletes — and produce
    /// identical canonical bytes.
    #[test]
    fn copy_ranges_strategies_agree() {
        use crate::column::{normalize_ranges, CopyStrategy};

        let src_vals: Vec<Option<i64>> = (0..2000)
            .map(|i| match i % 11 {
                0 => None,
                _ => Some((i as i64) * 3),
            })
            .collect();
        let dest_vals: Vec<Option<i64>> = vec![Some(7), None, Some(9)];
        let src = DeltaColumn::<_>::from_values(src_vals.clone());

        let cases: Vec<(usize, usize, Vec<Range<usize>>)> = vec![
            (0, 0, vec![0..2000]),
            (1, 0, vec![0..1000, 1000..2000]), // touching
            (2, 1, vec![3..700, 800..1999]),
            (1, 0, vec![22..1500]), // range starts on a null run
            (3, 0, vec![]),
            (0, 3, vec![10..11]),
        ];

        for (index, del, ranges) in cases {
            let norm = normalize_ranges(ranges.iter().cloned(), src.len());
            let mut direct = DeltaColumn::<_>::from_values(dest_vals.clone());
            let mut invert = direct.clone();
            direct.copy_ranges_with(index, del, src.clone(), norm.clone(), CopyStrategy::Direct);
            invert.copy_ranges_with(index, del, src.clone(), norm.clone(), CopyStrategy::Invert);

            let mut want = dest_vals[..index].to_vec();
            for r in &norm {
                want.extend_from_slice(&src_vals[r.clone()]);
            }
            want.extend_from_slice(&dest_vals[index + del..]);

            assert_eq!(direct.to_vec(), want, "direct idx={index} del={del}");
            assert_eq!(invert.to_vec(), want, "invert idx={index} del={del}");
            assert_eq!(direct.save(), invert.save(), "bytes idx={index} del={del}");
        }
    }

    /// The public delta copy_ranges picks inversion for a bulk copy and
    /// produces correct realized values end to end.
    #[test]
    fn copy_ranges_bulk() {
        use crate::column::CopyStrategy;
        // delta pattern [1,1,1,8] — enough segments that the source
        // spans many slabs (uniform deltas would collapse to one run)
        let v = |i: u64| (i / 4) * 7 + i;
        let src = DeltaColumn::<_>::from_values((0..100_000).map(v).collect::<Vec<_>>());
        let dest = DeltaColumn::<_>::from_values(vec![1u64, 5]);
        let norm = crate::column::normalize_ranges([0..100_000], src.len());
        assert_eq!(
            dest.col.copy_strategy(&src.col, &norm, 1),
            CopyStrategy::Invert
        );

        let mut dest2 = dest.clone();
        dest2.copy_ranges(
            src,
            [crate::Splice {
                pos: 1,
                delete: 0,
                range: 0..100_000,
            }],
        );
        assert_eq!(dest2.len(), 100_002);
        assert_eq!(dest2.get(0), Some(1));
        assert_eq!(dest2.get(1), Some(v(0)));
        assert_eq!(dest2.get(2), Some(v(1)));
        assert_eq!(dest2.get(100_000), Some(v(99_999)));
        assert_eq!(dest2.get(100_001), Some(5));
    }

    // ── seek_to_value ───────────────────────────────────────────────────────

    /// linear reference: the run of `target` within `window`, or the
    /// empty range at the insertion point
    fn seek_reference<T: DeltaValue + Ord>(
        values: &[T],
        target: T,
        window: Range<usize>,
    ) -> Range<usize> {
        let vals = &values[window.clone()];
        let start = window.start + vals.iter().take_while(|v| **v < target).count();
        let count = values[start..window.end]
            .iter()
            .take_while(|v| **v == target)
            .count();
        start..start + count
    }

    #[test]
    fn seek_to_value_basic() {
        let values = vec![1u64, 3, 3, 3, 7, 9];
        let col = DeltaColumn::<u64>::from_values(values.clone());

        let mut iter = col.iter();
        assert_eq!(iter.seek_to_value(3, ..), 1..4);
        // positioned at the run start
        assert_eq!(iter.next(), Some(3));

        // miss: empty range at the insertion point
        let mut iter = col.iter();
        assert_eq!(iter.seek_to_value(5, ..), 4..4);
        assert_eq!(iter.next(), Some(7));

        // before everything / after everything
        assert_eq!(col.iter().seek_to_value(0, ..), 0..0);
        assert_eq!(col.iter().seek_to_value(10, ..), 6..6);
    }

    #[test]
    fn seek_to_value_windowed() {
        let values = vec![1u64, 3, 3, 3, 7, 9];
        let col = DeltaColumn::<u64>::from_values(values.clone());

        // the run is clipped to the window
        assert_eq!(col.iter().seek_to_value(3, 2..5), 2..4);
        // target exists in the column but not in the window
        assert_eq!(col.iter().seek_to_value(3, 4..6), 4..4);
        // sequential seeks over one iterator
        let mut iter = col.iter();
        assert_eq!(iter.seek_to_value(1, ..), 0..1);
        assert_eq!(iter.seek_to_value(7, ..), 4..5);
    }

    #[test]
    fn seek_to_value_nullable() {
        // nulls sort first for Option's Ord
        let values = vec![None, None, Some(2u32), Some(2), Some(5)];
        let col = DeltaColumn::<Option<u32>>::from_values(values.clone());

        assert_eq!(col.iter().seek_to_value(None, ..), 0..2);
        assert_eq!(col.iter().seek_to_value(Some(2), ..), 2..4);
        assert_eq!(col.iter().seek_to_value(Some(3), ..), 4..4);
        assert_eq!(col.iter().seek_to_value(Some(9), ..), 5..5);
    }

    #[test]
    fn scan_to_value_basic() {
        // unsorted: scan finds occurrences in order, consuming each hit
        let values = vec![5u64, 100, 3, 42, 7, 42];
        let col = DeltaColumn::<u64>::from_values(values.clone());

        let mut iter = col.iter();
        assert_eq!(iter.scan_to_value(42), Some(3));
        // the hit is consumed: iteration continues after it
        assert_eq!(iter.pos(), 4);
        assert_eq!(iter.next(), Some(7));
        assert_eq!(iter.scan_to_value(42), Some(5));
        // miss: iterator parks at the end of the window
        assert_eq!(iter.scan_to_value(42), None);
        assert_eq!(iter.next(), None);

        // window-scoped
        let mut iter = col.iter();
        iter.shift(1..4);
        assert_eq!(iter.scan_to_value(42), Some(3));
        let mut iter = col.iter();
        iter.shift(1..3);
        assert_eq!(iter.scan_to_value(42), None);
        assert_eq!(iter.pos(), 3);
    }

    #[test]
    fn scan_to_value_nullable() {
        let values = vec![Some(9u32), None, Some(2), None, Some(9)];
        let col = DeltaColumn::<Option<u32>>::from_values(values.clone());

        let mut iter = col.iter();
        assert_eq!(iter.scan_to_value(None), Some(1));
        assert_eq!(iter.scan_to_value(None), Some(3));
        assert_eq!(iter.scan_to_value(None), None);

        let mut iter = col.iter();
        assert_eq!(iter.scan_to_value(Some(9)), Some(0));
        assert_eq!(iter.scan_to_value(Some(9)), Some(4));
    }

    #[test]
    fn scan_to_value_prunes_to_deep_slab() {
        // a single 42 buried in a large constant column: the scan must
        // hop straight to the one candidate slab
        let mut values = vec![1u64; 20_000];
        values[17_777] = 42;
        let col = DeltaColumn::<u64>::from_values(values.clone());
        let mut iter = col.iter();
        assert_eq!(iter.scan_to_value(42), Some(17_777));
        assert_eq!(iter.next(), Some(1));
        assert_eq!(iter.scan_to_value(42), None);
    }

    #[test]
    fn scan_to_value_fuzz() {
        use rand::RngExt;
        use rand::SeedableRng;
        let mut rng = rand::rngs::SmallRng::seed_from_u64(2718);
        for _ in 0..32 {
            let len = rng.random_range(1..4000usize);
            let values: Vec<u64> = (0..len).map(|_| rng.random_range(0..200u64)).collect();
            let col = DeltaColumn::<u64>::from_values(values.clone());

            for _ in 0..16 {
                let target = rng.random_range(0..210u64);
                let want: Vec<usize> = values
                    .iter()
                    .enumerate()
                    .filter(|(_, v)| **v == target)
                    .map(|(i, _)| i)
                    .collect();
                let mut got = vec![];
                let mut iter = col.iter();
                while let Some(pos) = iter.scan_to_value(target) {
                    got.push(pos);
                }
                assert_eq!(got, want, "target {target} len {len}");
                assert_eq!(iter.next(), None, "iterator parks at the end");
            }
        }
    }

    /// A windowed scan that misses must leave the iterator able to
    /// realize later values correctly once the window is extended: the
    /// probe consumes runs whose deltas must be folded back (or the
    /// iterator rewound) before parking. Regression for the manifold's
    /// seek-mode pattern: narrow scan miss, widen, seek.
    #[test]
    fn scan_miss_preserves_running() {
        let values = vec![10u64, 13, 3, 12, 12, 10];
        let col = DeltaColumn::<_>::from_values(values.clone());
        let mut iter = col.iter();
        iter.set_max(2);
        assert_eq!(iter.scan_to_range(..=5u64), None);
        assert_eq!(iter.pos(), 2);
        iter.set_max(6);
        assert_eq!(iter.next(), Some(3), "running went stale after the miss");
        assert_eq!(iter.seek_to_value(12, ..), 3..5);
    }

    /// Same shape for the null scan: the non-null runs the probe
    /// consumed must not corrupt later realized values.
    #[test]
    fn scan_null_miss_preserves_running() {
        let values = vec![Some(5u64), Some(9), None, Some(7)];
        let col = DeltaColumn::<Option<u64>>::from_values(values.clone());
        let mut iter = col.iter();
        iter.set_max(2);
        assert_eq!(iter.scan_to_value(None), None);
        assert_eq!(iter.pos(), 2);
        iter.set_max(4);
        assert_eq!(iter.next(), Some(None));
        assert_eq!(
            iter.next(),
            Some(Some(7)),
            "running went stale after the miss"
        );
    }

    #[test]
    #[allow(clippy::reversed_empty_ranges)]
    fn scan_to_range_basic() {
        let values = vec![50u64, 3, 90, 12, 7, 60, 11];
        let col = DeltaColumn::<u64>::from_values(values.clone());

        // first value inside [10, 20)
        let mut iter = col.iter();
        assert_eq!(iter.scan_to_range(10..20), Some((3, 12)));
        assert_eq!(iter.scan_to_range(10..20), Some((6, 11)));
        assert_eq!(iter.scan_to_range(10..20), None);
        assert_eq!(iter.next(), None);

        // inclusive / unbounded flavors
        assert_eq!(col.iter().scan_to_range(..=3u64), Some((1, 3)));
        assert_eq!(col.iter().scan_to_range(60u64..), Some((2, 90)));
        assert_eq!(col.iter().scan_to_range(..), Some((0, 50)));
        // empty interval
        #[allow(clippy::reversed_empty_ranges)]
        {
            assert_eq!(col.iter().scan_to_range(20u64..10), None);
        }
    }

    #[test]
    fn scan_to_range_fuzz() {
        use rand::RngExt;
        use rand::SeedableRng;
        let mut rng = rand::rngs::SmallRng::seed_from_u64(1618);
        for _ in 0..32 {
            let len = rng.random_range(1..3000usize);
            let values: Vec<u64> = (0..len).map(|_| rng.random_range(0..300u64)).collect();
            let col = DeltaColumn::<u64>::from_values(values.clone());

            for _ in 0..16 {
                let a = rng.random_range(0..310u64);
                let b = rng.random_range(0..310u64);
                let (lo, hi) = (a.min(b), a.max(b));
                let want: Vec<(usize, u64)> = values
                    .iter()
                    .enumerate()
                    .filter(|(_, v)| (lo..hi).contains(*v))
                    .map(|(i, v)| (i, *v))
                    .collect();
                let mut got = vec![];
                let mut iter = col.iter();
                while let Some(hit) = iter.scan_to_range(lo..hi) {
                    got.push(hit);
                }
                assert_eq!(got, want, "range {lo}..{hi} len {len}");
            }
        }
    }

    /// Scan `values[window]` for `range` again and again: the hits must be
    /// the non-null values in the window that `range` contains (null rows
    /// never match), each consumed, and the final miss must leave the
    /// iterator at the window's end.
    fn check_scan_to_range<T>(
        values: &[T],
        max_seg: usize,
        window: Range<usize>,
        range: (std::ops::Bound<T>, std::ops::Bound<T>),
    ) -> Result<(), proptest::test_runner::TestCaseError>
    where
        T: DeltaValue + Ord + Copy + Debug,
    {
        use proptest::prop_assert_eq;
        use std::ops::RangeBounds;
        let mut col = DeltaColumn::<T>::with_max_segments(max_seg);
        col.splice(0, 0, values.iter().copied());
        let want: Vec<(usize, T)> = values[window.clone()]
            .iter()
            .enumerate()
            .filter(|(_, v)| !(T::NULLABLE && **v == T::null_value()) && range.contains(*v))
            .map(|(i, v)| (window.start + i, *v))
            .collect();

        let mut iter = col.iter_range(window.clone());
        let mut got = vec![];
        while let Some(hit) = iter.scan_to_range(range) {
            prop_assert_eq!(iter.pos(), hit.0 + 1, "consumed {:?}", hit);
            got.push(hit);
        }
        prop_assert_eq!(&got, &want, "{:?} in {:?}", range, window);
        prop_assert_eq!(iter.pos(), window.end, "a miss ends the window");
        Ok(())
    }

    fn bound<T: Clone + Debug + 'static>(
        edges: Vec<T>,
    ) -> impl proptest::strategy::Strategy<Value = std::ops::Bound<T>> {
        use proptest::prelude::*;
        use std::ops::Bound;
        prop_oneof![
            Just(Bound::Unbounded),
            proptest::sample::select(edges.clone()).prop_map(Bound::Included),
            proptest::sample::select(edges).prop_map(Bound::Excluded),
        ]
    }

    proptest::proptest! {
        /// `scan_to_range` clamps any bound to the values the column can
        /// hold: a null sorts below every value, and a value past the
        /// domain (unsigned, past `i64::MAX`) above every value. Such a
        /// bound used to end the scan with `None` (on a `u64` column,
        /// `0..u64::MAX` found nothing), and a miss decided before scanning
        /// left the iterator where it was, not at the end of its window.
        #[test]
        fn scan_to_range_clamps_its_bounds(
            unsigned in proptest::collection::vec(0..20u64, 0..30),
            nullable in proptest::collection::vec(proptest::option::of(-5..15i64), 0..30),
            max_seg in proptest::sample::select(vec![2usize, 64]),
            a in proptest::prelude::any::<proptest::sample::Index>(),
            b in proptest::prelude::any::<proptest::sample::Index>(),
            u_lo in bound(vec![0u64, 5, 19, 20, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX]),
            u_hi in bound(vec![0u64, 5, 19, 20, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX]),
            n_lo in bound(vec![None, Some(i64::MIN), Some(-1), Some(0), Some(7), Some(i64::MAX)]),
            n_hi in bound(vec![None, Some(i64::MIN), Some(-1), Some(0), Some(7), Some(i64::MAX)]),
        ) {
            let window = |len: usize| {
                let (a, b) = (a.index(len + 1), b.index(len + 1));
                a.min(b)..a.max(b)
            };
            check_scan_to_range(&unsigned, max_seg, window(unsigned.len()), (u_lo, u_hi))?;
            check_scan_to_range(&nullable, max_seg, window(nullable.len()), (n_lo, n_hi))?;
        }
    }

    #[test]
    fn seek_to_value_insertion_point() {
        // a miss returns the empty range exactly between the two
        // values the target would be inserted between
        let values = vec![10u64, 20, 30, 40];
        let col = DeltaColumn::<u64>::from_values(values.clone());
        for (target, at) in [(5, 0), (15, 1), (25, 2), (35, 3), (45, 4)] {
            let mut iter = col.iter();
            let got = iter.seek_to_value(target, ..);
            assert_eq!(got, at..at, "insertion point for {target}");
            // positioned between the neighbors: next() is the first
            // value greater than the target
            assert_eq!(iter.pos(), at);
            assert_eq!(iter.next(), values.get(at).copied(), "value after {target}");
        }
    }

    #[test]
    fn seek_to_value_respects_max() {
        // a long run of the target straddles the window end: the
        // returned range must clip at the window, and the iterator
        // must yield nothing past it
        let mut values = vec![1u64, 2];
        values.extend(std::iter::repeat_n(5u64, 50));
        values.push(9);
        let col = DeltaColumn::<u64>::from_values(values.clone());

        let mut iter = col.iter();
        let got = iter.seek_to_value(5, 0..10);
        assert_eq!(got, 2..10, "run clipped at the window end");
        // positioned at the run start...
        assert_eq!(iter.pos(), 2);
        // ...and iteration stops at the window end, not the run end
        assert_eq!(iter.by_ref().take(20).count(), 8);
        assert_eq!(iter.next(), None);

        // a miss positions the iterator at the insertion point and
        // next() yields the first value greater than the target
        let mut iter = col.iter();
        let got = iter.seek_to_value(3, 0..10);
        assert_eq!(got, 2..2);
        assert_eq!(iter.pos(), 2);
        assert_eq!(iter.next(), Some(5));

        // a miss past everything in the window yields None
        let mut iter = col.iter();
        let got = iter.seek_to_value(9, 0..10);
        assert_eq!(got, 10..10);
        assert_eq!(iter.pos(), 10);
        assert_eq!(iter.next(), None);
    }

    #[test]
    fn seek_to_value_window_after_unsorted_slabs() {
        // slabs of larger values before the window send the prefix
        // descent there, so the window's own slabs are searched
        let mut values: Vec<i64> = (0..3000).map(|i| 10_000 + (i * 7919) % 5000).collect();
        let window = values.len()..values.len() + 3000;
        values.extend((0..3000).map(|i| i / 3 * 2));
        values.extend([5, 1, 9_999]);
        let col = DeltaColumn::<i64>::from_values(values.clone());

        let mut iter = col.iter();
        for target in (0..2100).step_by(7) {
            let want = seek_reference(&values, target, window.clone());
            let got = iter.seek_to_value(target, window.clone());
            assert_eq!(got, want, "target {target}");
            assert_eq!(iter.pos(), want.start);
        }
    }

    #[test]
    fn seek_to_value_window_sorted_only() {
        // the column is not globally sorted — only the window is. The
        // slab-prefix descent may land early (pre-window prefixes cross
        // the target) but never late, so clamped results stay exact.
        let values = vec![500i64, 400, 1, 2, 2, 3, 7, 9, 600, 0];
        let col = DeltaColumn::<i64>::from_values(values.clone());
        let window = 2..8;

        for target in [0i64, 1, 2, 3, 5, 7, 9, 10] {
            let want = seek_reference(&values, target, window.clone());
            let mut iter = col.iter();
            let got = iter.seek_to_value(target, window.clone());
            assert_eq!(got, want, "target {target}");
            assert_eq!(iter.pos(), want.start);
        }
    }

    #[test]
    fn seek_to_value_fuzz() {
        use rand::RngExt;
        use rand::SeedableRng;
        let mut rng = rand::rngs::SmallRng::seed_from_u64(31415);
        for _ in 0..64 {
            // sorted values with heavy duplication, big enough for
            // several slabs
            let len = rng.random_range(1..4000usize);
            let mut values: Vec<u64> = (0..len).map(|_| rng.random_range(0..500u64)).collect();
            values.sort_unstable();
            let col = DeltaColumn::<u64>::from_values(values.clone());

            for _ in 0..32 {
                let a = rng.random_range(0..=len);
                let b = rng.random_range(0..=len);
                let window = a.min(b)..a.max(b);
                let target = rng.random_range(0..510u64);

                let want = seek_reference(&values, target, window.clone());
                let mut iter = col.iter();
                let got = iter.seek_to_value(target, window.clone());
                assert_eq!(got, want, "target {target} in {window:?} of len {len}");
                assert!(
                    got.start >= window.start && got.end <= window.end,
                    "range escapes the window"
                );
                assert_eq!(iter.pos(), want.start, "iterator position");
                if !want.is_empty() {
                    assert_eq!(iter.next(), Some(target), "value at run start");
                }
                // iteration after the seek never leaves the window
                assert!(iter.count() <= window.end.saturating_sub(want.start));
            }

            // same column with unsorted noise around it: only query the
            // still-sorted middle
            let mut noisy: Vec<u64> = (0..rng.random_range(1..50usize))
                .map(|_| rng.random_range(0..1000u64))
                .collect();
            let offset = noisy.len();
            noisy.extend(values.iter().copied());
            noisy.extend((0..rng.random_range(1..50usize)).map(|_| rng.random_range(0..1000u64)));
            let noisy_col = DeltaColumn::<u64>::from_values(noisy.clone());
            for _ in 0..8 {
                let a = offset + rng.random_range(0..=len);
                let b = offset + rng.random_range(0..=len);
                let window = a.min(b)..a.max(b);
                let target = rng.random_range(0..510u64);
                let want = seek_reference(&noisy, target, window.clone());
                let got = noisy_col.iter().seek_to_value(target, window.clone());
                assert_eq!(got, want, "noisy: target {target} in {window:?}");
            }
        }
    }

    proptest::proptest! {
        /// A missing target gives an empty range at the insertion point,
        /// with the iterator there, even when the window runs past the
        /// column's end. Above every value, that's where the items end: the
        /// window's end, or the column's if that comes first. It used to
        /// return the window's end (`100..100` on a 3-item column) while
        /// the iterator stopped at the column's end. A target outside the
        /// domain (`u64::MAX`) goes there too. Bounds of every kind
        /// are read as `Column`'s are.
        #[test]
        fn seek_to_value_past_the_end(
            mut values in proptest::collection::vec(0..20u64, 0..40),
            max_seg in proptest::sample::select(vec![2usize, 64]),
            window in crate::column::tests::bounds(60),
            target in proptest::prop_oneof![
                0..25u64,
                proptest::strategy::Just(u64::MAX),
            ],
        ) {
            use proptest::{prop_assert, prop_assert_eq};
            values.sort_unstable();
            let len = values.len();
            let mut col = DeltaColumn::<u64>::with_max_segments(max_seg);
            col.splice(0, 0, values.iter().copied());
            let mut iter = col.iter();
            let got = iter.seek_to_value(target, window);
            let start = match window.0 {
                std::ops::Bound::Unbounded => 0,
                std::ops::Bound::Included(n) => n as u128,
                std::ops::Bound::Excluded(n) => n as u128 + 1,
            };
            if start <= len as u128 {
                let inside = crate::column::tests::positions_below(&window, len);
                let want = seek_reference(&values, target, inside);
                prop_assert_eq!(got.clone(), want, "{:?} in {:?}", target, window);
                prop_assert_eq!(iter.pos(), got.start, "iterator position");
            } else {
                // nothing to find: empty, wherever the iterator stopped
                prop_assert!(got.is_empty(), "{:?} in {:?}", got, window);
                prop_assert_eq!(iter.pos(), got.start, "iterator position");
            }
        }
    }

    proptest::proptest! {
        /// `DeltaColumn::scope_to_value` keeps `Column::scope_to_value`'s
        /// contract, which clamps the range to the column first: it used
        /// to pass a range running past the end through, and answer with
        /// positions past the last row (`400..400` on a 200-row column),
        /// which no insert accepts. Now both agree for bounds of every
        /// kind and any target, with a model over the values, and the
        /// answer lies within the column, so an insert at it is accepted.
        #[test]
        fn scope_to_value_matches_column(
            mut values in proptest::collection::vec(0..30u64, 0..40),
            max_seg in proptest::sample::select(vec![2usize, 64]),
            range in crate::column::tests::bounds(60),
            target in 0..35u64,
        ) {
            use proptest::{prop_assert, prop_assert_eq};
            values.sort_unstable();
            let col = Column::<u64>::from_values_with_max_segments(values.clone(), max_seg);
            let mut delta = DeltaColumn::<u64>::with_max_segments(max_seg);
            delta.splice(0, 0, values.iter().copied());
            // the items equal to `target` within the range, or where it
            // would go
            let within = crate::column::tests::positions_below(&range, values.len());
            let got = delta.scope_to_value(target, range);
            prop_assert_eq!(got.clone(), col.scope_to_value(target, range), "{} in {:?}", target, range);
            if !within.is_empty() {
                let (start, end) = (within.start, within.end);
                let lo = start + values[start..end].partition_point(|&v| v < target);
                let hi = start + values[start..end].partition_point(|&v| v <= target);
                prop_assert_eq!(got.clone(), lo..hi, "{} in {:?}", target, range);
            }
            prop_assert!(got.end <= values.len(), "{:?} past the end", got);

            delta.insert(got.start, target);
            let mut want = values;
            want.insert(got.start, target);
            prop_assert_eq!(delta.to_vec(), want);
        }
    }

    // A resumed delta iterator restored the running value it saved, so a
    // state from another column loaded alike read values off by the
    // difference between the two columns.

    proptest::proptest! {
        /// A delta iterator suspended on one column and resumed on another
        /// loaded alike, or on its own, reads the values of the column it
        /// resumed on from its position.
        #[test]
        fn a_resumed_delta_iterator_reads_its_own_column(
            a in proptest::collection::vec(-50i64..50, 0..40),
            b in proptest::collection::vec(-50i64..50, 0..40),
            max_seg in proptest::sample::select(vec![2usize, 4]),
            n in 0usize..45,
        ) {
            use proptest::prop_assert;
            let load = |values: &[i64]| {
                let bytes = DeltaColumn::<i64>::from_values(values.to_vec()).save();
                let opts = crate::LoadOpts::new().with_max_segments(max_seg);
                DeltaColumn::<i64>::load_with(&bytes, opts).unwrap()
            };
            let (col_a, col_b) = (load(&a), load(&b));
            let mut it = col_a.iter();
            it.advance_by(n);
            // the state keeps its window, which ends at the first column's end
            let end = it.end_pos();
            let state = it.suspend();
            for (col, values) in [(&col_a, &a), (&col_b, &b)] {
                let Ok(it) = state.try_resume(col) else { continue };
                let to = end.min(values.len());
                let pos = it.pos().min(to);
                let want = values[pos..to].iter().copied();
                prop_assert!(it.eq(want), "at {} of {:?}", pos, values);
            }
        }
    }

    /// Values from `start` by runs of equal deltas, `(delta, count)`,
    /// stopping before they would leave `i64` or span 2^63 or more (out of
    /// the delta domain). Sorted when the deltas are non-negative.
    pub(super) fn delta_runs(start: i64, runs: &[(i64, usize)]) -> Vec<i64> {
        let mut values = vec![start];
        let mut last = start as i128;
        let (mut lo, mut hi) = (last, last);
        for &(d, count) in runs {
            for _ in 0..count {
                let next = last + d as i128;
                let (new_lo, new_hi) = (lo.min(next), hi.max(next));
                if new_lo < i64::MIN as i128
                    || new_hi > i64::MAX as i128
                    || new_hi - new_lo > i64::MAX as i128
                {
                    return values;
                }
                (lo, hi) = (new_lo, new_hi);
                values.push(next as i64);
                last = next;
            }
        }
        values
    }

    proptest::proptest! {
        /// `seek_to_value` finds the item in a run of equal deltas where
        /// the running sum reaches the target by a division, which used to
        /// overflow for deltas near 2^62: debug builds panicked, and
        /// release builds could return the wrong range. With small and
        /// large deltas, it matches a linear search for every value, the
        /// values either side, and the domain's ends, in any window.
        #[test]
        fn seek_to_value_among_large_deltas(
            start in proptest::sample::select(vec![i64::MIN, -(1i64 << 62), -5, 0]),
            runs in proptest::collection::vec(
                (
                    proptest::sample::select(vec![
                        0i64,
                        1,
                        7,
                        1 << 61,
                        (1 << 62) - 1,
                        1 << 62,
                    ]),
                    1..4usize,
                ),
                0..6,
            ),
            max_seg in proptest::sample::select(vec![2usize, 64]),
            a in proptest::prelude::any::<proptest::sample::Index>(),
            b in proptest::prelude::any::<proptest::sample::Index>(),
        ) {
            use proptest::prop_assert_eq;
            let values = delta_runs(start, &runs);
            let len = values.len();
            let mut col = DeltaColumn::<i64>::with_max_segments(max_seg);
            col.splice(0, 0, values.iter().copied());
            let (a, b) = (a.index(len + 1), b.index(len + 1));
            let window = a.min(b)..a.max(b);

            let targets = values
                .iter()
                .flat_map(|&v| [v.saturating_sub(1), v, v.saturating_add(1)])
                .chain([i64::MIN, -1, 0, 1, i64::MAX]);
            for t in targets {
                let want = seek_reference(&values, t, 0..len);
                prop_assert_eq!(col.scope_to_value(t, ..), want, "{} in {:?}", t, values);

                let want = seek_reference(&values, t, window.clone());
                let mut iter = col.iter();
                let got = iter.seek_to_value(t, window.clone());
                prop_assert_eq!(got.clone(), want, "{} in {:?} of {:?}", t, window, values);
                prop_assert_eq!(iter.pos(), got.start, "iterator position");
            }
        }
    }

    fn assert_col<T: DeltaValue + PartialEq + Debug>(col: &DeltaColumn<T>, expected: &[T]) {
        assert_eq!(col.len(), expected.len(), "length mismatch");
        for (i, exp) in expected.iter().enumerate() {
            assert_eq!(col.get(i).as_ref(), Some(exp), "mismatch at index {i}");
        }
    }

    // ── Basic ───────────────────────────────────────────────────────────────

    #[test]
    fn empty() {
        let col = DeltaColumn::<u64>::new();
        assert_eq!(col.len(), 0);
        assert_eq!(col.get(0), None);
    }

    #[test]
    fn single() {
        let col = DeltaColumn::<u64>::from_values(vec![42]);
        assert_col(&col, &[42]);
    }

    #[test]
    fn constant_stride() {
        let col = DeltaColumn::<u64>::from_values(vec![10, 20, 30, 40]);
        assert_col(&col, &[10, 20, 30, 40]);
    }

    #[test]
    fn non_monotonic() {
        let col = DeltaColumn::<i64>::from_values(vec![5, 3, 8, 2, 10]);
        assert_col(&col, &[5, 3, 8, 2, 10]);
    }

    #[test]
    fn unsigned_non_monotonic() {
        let col = DeltaColumn::<u64>::from_values(vec![100, 50, 200, 10]);
        assert_col(&col, &[100, 50, 200, 10]);
    }

    // ── Insert ──────────────────────────────────────────────────────────────

    #[test]
    fn insert_at_start() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.insert(0, 5);
        assert_col(&col, &[5, 10, 20, 30]);
    }

    #[test]
    fn insert_at_end() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.insert(3, 40);
        assert_col(&col, &[10, 20, 30, 40]);
    }

    #[test]
    fn insert_in_middle() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.insert(1, 15);
        assert_col(&col, &[10, 15, 20, 30]);
    }

    #[test]
    fn insert_preserves_subsequent() {
        let mut col = DeltaColumn::<i64>::from_values(vec![6, 7, 8, 9]);
        col.insert(2, 10);
        assert_col(&col, &[6, 7, 10, 8, 9]);
    }

    #[test]
    fn sequential_inserts() {
        let mut col = DeltaColumn::<u64>::new();
        for i in 0..20 {
            col.insert(i, (i + 1) as u64 * 100);
        }
        let expected: Vec<u64> = (1..=20).map(|i| i * 100).collect();
        assert_col(&col, &expected);
    }

    // ── Remove ──────────────────────────────────────────────────────────────

    #[test]
    fn remove_first() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.remove(0);
        assert_col(&col, &[20, 30]);
    }

    #[test]
    fn remove_last() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.remove(2);
        assert_col(&col, &[10, 20]);
    }

    #[test]
    fn remove_middle() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.remove(1);
        assert_col(&col, &[10, 30]);
    }

    #[test]
    fn remove_preserves_subsequent() {
        let mut col = DeltaColumn::<i64>::from_values(vec![6, 7, 8, 9]);
        col.remove(1);
        assert_col(&col, &[6, 8, 9]);
    }

    #[test]
    fn remove_all() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.remove(0);
        col.remove(0);
        col.remove(0);
        assert_eq!(col.len(), 0);
    }

    // ── Splice ──────────────────────────────────────────────────────────────

    #[test]
    fn splice_replace() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30, 40, 50]);
        col.splice(1, 2, [25, 35]);
        assert_col(&col, &[10, 25, 35, 40, 50]);
    }

    #[test]
    fn splice_insert_only() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.splice(1, 0, [15, 17]);
        assert_col(&col, &[10, 15, 17, 20, 30]);
    }

    #[test]
    fn splice_delete_only() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30, 40, 50]);
        col.splice(1, 3, std::iter::empty());
        assert_col(&col, &[10, 50]);
    }

    #[test]
    fn splice_at_end() {
        let mut col = DeltaColumn::<u64>::from_values(vec![10, 20, 30]);
        col.splice(2, 1, [100, 200]);
        assert_col(&col, &[10, 20, 100, 200]);
    }

    // ── Save / Load ─────────────────────────────────────────────────────────

    #[test]
    fn save_load_roundtrip() {
        let col = DeltaColumn::<u64>::from_values(vec![100, 200, 300, 400, 500]);
        let bytes = col.save();
        let loaded = DeltaColumn::<u64>::load(&bytes).unwrap();
        assert_col(&loaded, &[100, 200, 300, 400, 500]);
    }

    #[test]
    fn save_load_negative_deltas() {
        let col = DeltaColumn::<i64>::from_values(vec![10, 5, 15, 3, 20]);
        let bytes = col.save();
        let loaded = DeltaColumn::<i64>::load(&bytes).unwrap();
        assert_col(&loaded, &[10, 5, 15, 3, 20]);
    }

    // ── Multi-slab ──────────────────────────────────────────────────────────

    #[test]
    fn multi_slab_get() {
        let values: Vec<u64> = (0..50)
            .map(|i| if i % 2 == 0 { i * 3 } else { i * 7 })
            .collect();
        let mut col = DeltaColumn::<u64>::with_max_segments(4);
        for (i, &v) in values.iter().enumerate() {
            col.insert(i, v);
        }
        assert!(col.slab_count() > 1, "should have multiple slabs");
        assert_col(&col, &values);
    }

    #[test]
    fn multi_slab_insert_remove() {
        let mut col = DeltaColumn::<u64>::with_max_segments(4);
        let mut mirror: Vec<u64> = Vec::new();
        for i in 0..30 {
            let v = (i * 7 + 3) as u64;
            col.insert(i, v);
            mirror.push(v);
        }
        assert_col(&col, &mirror);
        for _ in 0..5 {
            col.remove(10);
            mirror.remove(10);
        }
        assert_col(&col, &mirror);
        for i in 0..5 {
            let v = (1000 + i) as u64;
            col.insert(5, v);
            mirror.insert(5, v);
        }
        assert_col(&col, &mirror);
    }

    #[test]
    fn multi_slab_save_load() {
        let mut col = DeltaColumn::<u64>::with_max_segments(4);
        let values: Vec<u64> = (1..=100).collect();
        for (i, &v) in values.iter().enumerate() {
            col.insert(i, v);
        }
        let bytes = col.save();
        let loaded = DeltaColumn::<u64>::load(&bytes).unwrap();
        assert_col(&loaded, &values);
    }

    // ── Type variants ───────────────────────────────────────────────────────

    #[test]
    fn u32_type() {
        let col = DeltaColumn::<u32>::from_values(vec![1, 2, 3, 4, 5]);
        assert_col(&col, &[1, 2, 3, 4, 5]);
    }

    #[test]
    fn i32_type() {
        let col = DeltaColumn::<i32>::from_values(vec![10, -5, 20, -10, 0]);
        assert_col(&col, &[10, -5, 20, -10, 0]);
    }

    // ── Nullable ────────────────────────────────────────────────────────────

    #[test]
    fn nullable_basic() {
        let col = DeltaColumn::<Option<u64>>::from_values(vec![Some(5), None, Some(8), Some(10)]);
        assert_col(&col, &[Some(5), None, Some(8), Some(10)]);
    }

    #[test]
    fn nullable_insert_before_null() {
        let mut col = DeltaColumn::<Option<u64>>::from_values(vec![Some(5), None, Some(8)]);
        col.insert(1, Some(6));
        assert_col(&col, &[Some(5), Some(6), None, Some(8)]);
    }

    #[test]
    fn nullable_insert_null() {
        let mut col = DeltaColumn::<Option<u64>>::from_values(vec![Some(5), Some(8), Some(10)]);
        col.insert(1, None);
        assert_col(&col, &[Some(5), None, Some(8), Some(10)]);
    }

    #[test]
    fn nullable_remove_null() {
        let mut col = DeltaColumn::<Option<u64>>::from_values(vec![Some(5), None, Some(8)]);
        col.remove(1);
        assert_col(&col, &[Some(5), Some(8)]);
    }

    #[test]
    fn nullable_remove_before_null() {
        let mut col =
            DeltaColumn::<Option<u64>>::from_values(vec![Some(5), Some(8), None, Some(12)]);
        col.remove(1);
        assert_col(&col, &[Some(5), None, Some(12)]);
    }

    #[test]
    fn nullable_splice() {
        let mut col =
            DeltaColumn::<Option<u64>>::from_values(vec![Some(5), Some(8), Some(10), Some(15)]);
        col.splice(1, 2, [None, Some(12)]);
        assert_col(&col, &[Some(5), None, Some(12), Some(15)]);
    }

    #[test]
    fn nullable_all_null() {
        let col = DeltaColumn::<Option<u64>>::from_values(vec![None, None, None]);
        assert_col(&col, &[None, None, None]);
    }

    #[test]
    fn nullable_save_load() {
        let col =
            DeltaColumn::<Option<u64>>::from_values(vec![Some(5), None, Some(8), None, Some(12)]);
        let bytes = col.save();
        let loaded = DeltaColumn::<Option<u64>>::load(&bytes).unwrap();
        assert_col(&loaded, &[Some(5), None, Some(8), None, Some(12)]);
    }

    // ── DeltaEncoder ────────────────────────────────────────────────────────

    /// Encode `values` via the streaming `DeltaEncoder` and via
    /// `DeltaColumn::from_values` — both must produce identical bytes.
    /// (Byte-format stability itself is frozen by the golden fixtures in
    /// `v1::tests`.)
    fn assert_delta_encoder_match(values: &[Option<i64>]) {
        let v1_col = DeltaColumn::<Option<i64>>::from_values(values.to_vec());
        let v1_col_bytes = v1_col.save();

        let mut enc = DeltaEncoder::<Option<i64>>::new();
        for v in values {
            enc.append(*v);
        }
        let enc_bytes = enc.save();

        assert_eq!(
            enc_bytes, v1_col_bytes,
            "DeltaEncoder vs from_values mismatch for {:?}",
            values
        );

        // Sanity: bytes reload into a DeltaColumn with the same values.
        let reloaded = DeltaColumn::<Option<i64>>::load(&enc_bytes).unwrap();
        for (i, exp) in values.iter().enumerate() {
            assert_eq!(
                reloaded.get(i).as_ref(),
                Some(exp),
                "reload mismatch at {i}"
            );
        }
    }

    #[test]
    fn delta_encoder_empty() {
        assert_delta_encoder_match(&[]);
    }

    #[test]
    fn delta_encoder_single() {
        assert_delta_encoder_match(&[Some(42)]);
    }

    #[test]
    fn delta_encoder_constant_stride() {
        assert_delta_encoder_match(&[Some(10), Some(20), Some(30), Some(40)]);
    }

    #[test]
    fn delta_encoder_with_nulls() {
        assert_delta_encoder_match(&[None, Some(0), Some(2), Some(3)]);
    }

    #[test]
    fn delta_encoder_trailing_nulls() {
        assert_delta_encoder_match(&[Some(1), Some(2), None, None, Some(3)]);
    }

    #[test]
    fn delta_encoder_non_monotonic() {
        assert_delta_encoder_match(&[Some(5), Some(3), Some(8), Some(2), Some(10)]);
    }

    #[test]
    fn delta_encoder_repeated_values() {
        // Same value repeated produces delta-0 runs; confirm those encode correctly.
        assert_delta_encoder_match(&[Some(5), Some(5), Some(5), Some(10), Some(10)]);
    }

    #[test]
    fn delta_encoder_append_n() {
        // Verify append_n produces the same bytes as the same value appended
        // one at a time.
        let values: Vec<Option<i64>> = vec![Some(5); 7];
        let single_bytes = {
            let mut enc = DeltaEncoder::<Option<i64>>::new();
            for v in &values {
                enc.append(*v);
            }
            enc.save()
        };
        let append_n_bytes = {
            let mut enc = DeltaEncoder::<Option<i64>>::new();
            enc.append_n(Some(5), 7);
            enc.save()
        };
        assert_eq!(single_bytes, append_n_bytes);
    }

    #[test]
    fn delta_encoder_non_nullable_i64() {
        // DeltaEncoder<i64> (non-nullable) should produce the same bytes as
        // DeltaEncoder<Option<i64>> with all-Some values.
        let values: Vec<i64> = vec![1, 3, 6, 10, 15];
        let non_null = {
            let mut enc = DeltaEncoder::<i64>::new();
            for v in &values {
                enc.append(*v);
            }
            enc.save()
        };
        let nullable = {
            let mut enc = DeltaEncoder::<Option<i64>>::new();
            for v in &values {
                enc.append(Some(*v));
            }
            enc.save()
        };
        assert_eq!(non_null, nullable);
    }

    // ── encode_to / encode_to_unless in the encoder's codec ─────────────
    //
    // `DeltaEncoder::<T, C>::encode_to` and `encode_to_unless` built their
    // encoder state with the default codec, so they wrote LEB128 whatever
    // `C` was. With `Bijou64`, `encode_to` of `[100, 200, 300]` wrote
    // `[3, 228, 0]` where `encode` writes `[6, 200]`, and loading those
    // bytes as a `Bijou64` delta column gave `[114, 114]`.

    /// `encode_to` appends what `encode` returns after `prefix`, which it
    /// leaves alone, and the bytes load back as `vals`. `encode_to_unless`
    /// does the same, unless every value equals `value` (or there are
    /// none): then it writes nothing.
    fn check_encode_to<C: Codec>(
        prefix: &[u8],
        vals: &[Option<i64>],
        value: Option<i64>,
    ) -> Result<(), proptest::test_runner::TestCaseError> {
        use proptest::prop_assert_eq;
        let encoded = DeltaEncoder::<Option<i64>, C>::encode(vals.iter().copied());

        let mut out = prefix.to_vec();
        let range = DeltaEncoder::<Option<i64>, C>::encode_to(&mut out, vals.iter().copied());
        prop_assert_eq!(&out[..prefix.len()], prefix);
        prop_assert_eq!(range.clone(), prefix.len()..out.len());
        prop_assert_eq!(&out[range.clone()], &encoded[..]);
        let loaded = DeltaColumn::<Option<i64>, C>::load(&out[range])
            .unwrap()
            .to_vec();
        prop_assert_eq!(loaded, vals);

        let mut out = prefix.to_vec();
        let range =
            DeltaEncoder::<Option<i64>, C>::encode_to_unless(&mut out, vals.iter().copied(), value);
        if vals.iter().all(|&v| v == value) {
            prop_assert_eq!(range, prefix.len()..prefix.len());
            prop_assert_eq!(out, prefix);
        } else {
            prop_assert_eq!(&out[..prefix.len()], prefix);
            prop_assert_eq!(range.clone(), prefix.len()..out.len());
            prop_assert_eq!(&out[range], &encoded[..]);
        }
        Ok(())
    }

    /// A few values, so runs and uniform columns are common, some of which
    /// encode differently in LEB128 and Bijou64, and any `i32`.
    fn small_or_wide() -> impl proptest::strategy::Strategy<Value = Option<i64>> {
        use proptest::prelude::*;
        proptest::option::of(prop_oneof![
            proptest::sample::select(vec![0i64, 1, 100, 300, -200, 70_000]),
            any::<i32>().prop_map(i64::from),
        ])
    }

    proptest::proptest! {
        #[test]
        fn delta_encode_to_writes_the_encoders_codec(
            prefix in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..4),
            vals in proptest::collection::vec(small_or_wide(), 0..8),
            value in small_or_wide(),
        ) {
            check_encode_to::<Leb128>(&prefix, &vals, value)?;
            #[cfg(feature = "bijou64")]
            check_encode_to::<crate::Bijou64>(&prefix, &vals, value)?;
        }
    }

    // ── encode_to_unless / save_to_unless ────────────────────────────────

    #[test]
    fn delta_encoder_unless_empty_elides() {
        // Empty iterator → empty range regardless of `value`.
        let mut out = Vec::new();
        let range =
            DeltaEncoder::<Option<i64>>::encode_to_unless(&mut out, std::iter::empty(), None);
        assert!(range.is_empty());
        assert!(out.is_empty());
    }

    #[test]
    fn delta_encoder_unless_all_null_elides() {
        // Nullable column, all-null sequence, `value = None` → elide.
        let mut out = Vec::new();
        let range =
            DeltaEncoder::<Option<i64>>::encode_to_unless(&mut out, vec![None, None, None], None);
        assert!(range.is_empty());
        assert!(out.is_empty());
    }

    #[test]
    fn delta_encoder_unless_mixed_nulls_and_values_saves() {
        // Not all-null → must save normally.
        let mut out = Vec::new();
        let range = DeltaEncoder::<Option<i64>>::encode_to_unless(
            &mut out,
            vec![None, Some(5), None, Some(10)],
            None,
        );
        assert!(!range.is_empty());

        // And the bytes should round-trip via DeltaColumn::load.
        let loaded = DeltaColumn::<Option<i64>>::load(&out[range]).unwrap();
        assert_eq!(loaded.get(0), Some(None));
        assert_eq!(loaded.get(1), Some(Some(5)));
        assert_eq!(loaded.get(2), Some(None));
        assert_eq!(loaded.get(3), Some(Some(10)));
    }

    #[test]
    fn delta_encoder_unless_single_run_of_non_null_value_elides() {
        // Non-null column, all values equal to `value` → elide.
        // This is RleEncoder-style single-run elision on absolute values.
        let mut out = Vec::new();
        let range = DeltaEncoder::<i64>::encode_to_unless(&mut out, vec![7, 7, 7], 7);
        assert!(range.is_empty());
        assert!(out.is_empty());
    }

    #[test]
    fn delta_encoder_unless_non_matching_value_saves() {
        // Non-null column, all values equal but `value` doesn't match → save.
        let mut out = Vec::new();
        let range = DeltaEncoder::<i64>::encode_to_unless(&mut out, vec![7, 7, 7], 0);
        assert!(!range.is_empty());
    }

    #[test]
    fn delta_encoder_unless_mixed_values_saves() {
        // Non-null column, values differ → save regardless of `value`.
        let mut out = Vec::new();
        let range = DeltaEncoder::<i64>::encode_to_unless(&mut out, vec![5, 6, 7], 5);
        assert!(!range.is_empty());
    }

    #[test]
    fn delta_encoder_unless_agrees_with_column_for_all_sequences() {
        // Fuzz: DeltaEncoder::encode_to_unless(None) and
        // DeltaColumn::save_to_unless(None) must agree — same elision
        // decision, same bytes — for every nullable input.
        use rand::RngExt;
        use rand::SeedableRng;
        let mut rng = rand::rngs::SmallRng::seed_from_u64(77777);

        for _ in 0..200 {
            let len = rng.random_range(0..50);
            let mut values: Vec<Option<i64>> = Vec::with_capacity(len);
            for _ in 0..len {
                let r: u32 = rng.random_range(0..10);
                if r == 0 {
                    values.push(None);
                } else {
                    values.push(Some(rng.random_range(0..100)));
                }
            }

            let mut enc_out = Vec::new();
            let enc_range = DeltaEncoder::<Option<i64>>::encode_to_unless(
                &mut enc_out,
                values.iter().copied(),
                None,
            );

            let col = DeltaColumn::<Option<i64>>::from_values(values.clone());
            let mut col_out = Vec::new();
            let col_range = col.save_to_unless(&mut col_out, None);

            assert_eq!(
                &enc_out[enc_range], &col_out[col_range],
                "encoder vs column elision mismatch for {:?}",
                values
            );
        }
    }

    #[test]
    fn delta_encoder_fuzz() {
        use rand::RngExt;
        use rand::SeedableRng;
        let mut rng = rand::rngs::SmallRng::seed_from_u64(54321);

        for _ in 0..200 {
            let len = rng.random_range(0..50);
            let mut values: Vec<Option<i64>> = Vec::with_capacity(len);
            for _ in 0..len {
                let r: u32 = rng.random_range(0..10);
                if r == 0 {
                    values.push(None);
                } else {
                    values.push(Some(rng.random_range(0..100)));
                }
            }
            assert_delta_encoder_match(&values);
        }
    }

    // ── Stress / fuzz ───────────────────────────────────────────────────────

    #[test]
    fn fuzz_insert_remove() {
        let mut col = DeltaColumn::<i64>::new();
        let mut mirror: Vec<i64> = Vec::new();
        let values: Vec<i64> = vec![
            100, 50, 200, 150, 300, 10, 500, 250, 400, 350, 80, 90, 70, 60, 40, 30, 20, 15, 5, 1,
        ];
        for (i, &v) in values.iter().enumerate() {
            col.insert(i, v);
            mirror.push(v);
            assert_col(&col, &mirror);
        }
        for &idx in &[5, 0, 10, 3, 7, 1, 0, 0, 0, 0] {
            if idx < col.len() {
                col.remove(idx);
                mirror.remove(idx);
                assert_col(&col, &mirror);
            }
        }
        for (i, &v) in [999, 888, 777, 666].iter().enumerate() {
            let pos = i.min(col.len());
            col.insert(pos, v);
            mirror.insert(pos, v);
            assert_col(&col, &mirror);
        }
    }

    #[test]
    fn fuzz_splice() {
        let mut col = DeltaColumn::<u64>::from_values((1..=20).collect());
        let mut mirror: Vec<u64> = (1..=20).collect();
        for iter in 0..10 {
            let len = col.len();
            if len < 4 {
                break;
            }
            let pos = (iter * 3 + 1) % (len - 2);
            let del = 2.min(len - pos);
            let new_vals: Vec<u64> = (0..3).map(|j| (iter * 100 + j + 1) as u64).collect();
            col.splice(pos, del, new_vals.clone());
            mirror.splice(pos..pos + del, new_vals);
            assert_col(&col, &mirror);
        }
    }

    // A delete that empties a slab's tail can merge it with the next slab
    // before the delta bridging the deleted items is written, and a delete
    // that drops a slab joins its neighbours in the index the same way.
    // Weighing them then met sums outside `i64` and panicked, though every
    // value is in the domain.

    /// Values near both ends of `u64`'s delta domain, `0..=i64::MAX`.
    fn domain_end() -> impl proptest::strategy::Strategy<Value = u64> {
        use proptest::prelude::*;
        const M: u64 = i64::MAX as u64;
        prop_oneof![Just(0u64), Just(M), 0u64..5, (0u64..5).prop_map(|k| M - k)]
    }

    #[derive(Clone, Copy, Debug)]
    enum DeleteBy {
        Splice,
        RemoveN,
        Cursor,
    }

    proptest::proptest! {
        /// Deletes across slabs, by `splice`, `remove_n` or a cursor, from
        /// a column of values near both ends of the domain, give the
        /// model's values. After each, the slabs keep their invariants,
        /// and `find_by_value` (which prunes slabs by the index's
        /// aggregates) and `get` agree with the values.
        #[test]
        fn deletes_across_slabs_keep_the_index(
            values in proptest::collection::vec(domain_end(), 1..120),
            max_seg in 2usize..10,
            deletes in proptest::collection::vec(
                (
                    proptest::prelude::any::<proptest::sample::Index>(),
                    proptest::prelude::any::<proptest::sample::Index>(),
                    proptest::sample::select(vec![DeleteBy::Splice, DeleteBy::RemoveN, DeleteBy::Cursor]),
                ),
                1..6,
            ),
            probe in proptest::prelude::any::<proptest::sample::Index>(),
        ) {
            use proptest::prop_assert_eq;
            const M: u64 = i64::MAX as u64;
            let mut col = DeltaColumn::<u64>::with_max_segments(max_seg);
            col.splice(0, 0, values.iter().copied());
            let mut model = values;
            for (at, del, by) in &deletes {
                if model.is_empty() {
                    break;
                }
                let at = at.index(model.len());
                let del = del.index(model.len() - at) + 1;
                match by {
                    DeleteBy::Splice => col.splice(at, del, []),
                    DeleteBy::RemoveN => col.remove_n(at, del),
                    DeleteBy::Cursor => {
                        let mut e = col.edit();
                        e.seek(at);
                        e.delete(del);
                        e.finish();
                    }
                }
                model.drain(at..at + del);
                col.check_invariants();
                prop_assert_eq!(col.to_vec(), model.clone(), "{:?}", by);
                // (not `M` itself: a search for `i64::MAX` is fixed
                // separately, on fix/delta-find-at-i64-limits)
                for t in [0, 1, 4, M - 4, M - 1] {
                    let want: Vec<usize> = (0..model.len()).filter(|&i| model[i] == t).collect();
                    prop_assert_eq!(col.find_by_value(t).collect::<Vec<_>>(), want, "find {}", t);
                }
                if !model.is_empty() {
                    let i = probe.index(model.len());
                    prop_assert_eq!(col.get(i), Some(model[i]));
                }
            }
            prop_assert_eq!(DeltaColumn::<u64>::load(&col.save()).unwrap().to_vec(), model);
        }
    }
}
