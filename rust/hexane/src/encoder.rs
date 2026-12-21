//! Streaming encoder for building column data from a sequence of values.
//!
//! Unlike [`Column`] which supports random-access splice,
//! `Encoder<T>` is append-only and produces a single contiguous byte buffer.
//! This is used for building change data where values arrive in order.
//!
//! ```no_run
//! # use hexane::encoder::RleEncoder;
//! let mut enc = RleEncoder::<u64>::default();
//! enc.append(1);
//! enc.append(1);
//! enc.append(2);
//! let bytes = enc.save();
//! ```

use crate::btree::SlabAggregate;
use crate::column::WeightFn;
use crate::column::{Column, Slab, DEFAULT_MAX_SEG};
use crate::encoding::EncoderApi;
use crate::index::ColumnIndex;
use crate::rle::splice::do_merge;
use crate::rle::state::{FlushState, RleCow, RleState};
use crate::rle::RleEncoding;
use crate::rle::RleTail;
use crate::RleValue;
use crate::{Codec, Leb128};

use std::ops::Range;

// ── RLE Encoder ─────────────────────────────────────────────────────────────

/// An encoder's count of values after `n` more. Checked before anything
/// is written: every run's count is at most the encoder's, so none wraps.
///
/// # Panics
///
/// Past `usize::MAX` values, which no column can hold.
#[inline(always)]
fn count_after(len: usize, n: usize) -> usize {
    match len.checked_add(n) {
        Some(len) => len,
        None => too_many_values(),
    }
}

#[cold]
#[inline(never)]
fn too_many_values() -> ! {
    panic!("encoder too long to append to")
}

/// State half of [`RleEncoder`] — owns the run/flush bookkeeping but **not**
/// the output buffer.  Every mutating method takes a `&mut Vec<u8>` so the
/// caller decides where bytes land.
///
/// Use [`RleEncoder`] when you want a self-contained encoder that owns its
/// buffer.  Use this directly (via the `encode_to_unless` static path on
/// [`crate::encoding::EncoderApi`]) when you want to write through to a
/// caller-owned buffer with no per-call heap allocation.
pub struct RleEncoderState<'a, T: RleValue, C: Codec = Leb128> {
    state: RleState<'a, T, T, C>,
    flush: FlushState,
    len: usize,
}

impl<T: RleValue, C: Codec> Default for RleEncoderState<'_, T, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a, T: RleValue, C: Codec> RleEncoderState<'a, T, C> {
    pub fn new() -> Self {
        Self {
            state: RleState::empty(),
            flush: FlushState::default(),
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn append(&mut self, buf: &mut Vec<u8>, value: T::Get<'a>) {
        let len = count_after(self.len, 1);
        self.flush += self.state.append(buf, RleCow::Ref(value));
        self.len = len;
    }

    pub fn append_owned(&mut self, buf: &mut Vec<u8>, value: T) {
        let len = count_after(self.len, 1);
        self.flush += self.state.append(buf, value);
        self.len = len;
    }

    pub fn append_n(&mut self, buf: &mut Vec<u8>, value: T::Get<'a>, n: usize) {
        let len = count_after(self.len, n);
        self.flush += self.state.append_n(buf, RleCow::Ref(value), n);
        self.len = len;
    }

    pub fn append_n_owned(&mut self, buf: &mut Vec<u8>, value: T, n: usize) {
        let len = count_after(self.len, n);
        self.flush += self.state.append_n(buf, value, n);
        self.len = len;
    }

    pub fn extend(&mut self, buf: &mut Vec<u8>, iter: impl IntoIterator<Item = T::Get<'a>>) {
        for value in iter {
            self.append(buf, value);
        }
    }

    /// Flush any pending run into `buf`.
    pub fn finish(&mut self, buf: &mut Vec<u8>) {
        self.flush += self.state.flush(buf);
    }

    /// True if the entire encoded sequence so far represents a single run
    /// of `value` (or is empty).  Both clauses must hold:
    ///   1. `flush.segments == 0` — no run has been flushed to `buf` yet.
    ///      `segments` counts only flushed runs, *not* the in-progress one.
    ///   2. The in-progress state is empty or a single run of `value`.
    ///      Call before `finish`; once you flush, the in-progress run is folded
    ///      into `segments` and this check stops being useful.
    pub fn is_single_run_of(&self, value: T::Get<'a>) -> bool {
        self.flush.segments == 0 && self.state.is_single_run_of(RleCow::Ref(value))
    }

    pub(crate) fn flush_state(&self) -> FlushState {
        self.flush
    }
}

/// Streaming encoder for RLE-encoded types (`u64`, `i64`, `String`, `Option<u64>`, etc.).
///
/// Accepts values via [`append`](RleEncoder::append) and
/// [`append_n`](RleEncoder::append_n), then produces the encoded bytes
/// with [`save`](RleEncoder::save) or [`save_to`](RleEncoder::save_to).
/// Both output methods consume the encoder.
///
/// When a slab segment budget is set via
/// [`EncoderApi::max_segments`]
/// **before appending**, the encoder rolls completed output into [`Slab`]s
/// as it goes, and [`into_column`](crate::encoding::EncoderApi::into_column)
/// hands them to the column directly — no decode/validate pass.
///
/// The lifetime `'a` ties borrowed values (e.g. `&'a str` for `String` columns)
/// to the encoder. For `Copy` types like `u64`, `'a` is typically `'static`.
pub struct RleEncoder<'a, T: RleValue, C: Codec = Leb128> {
    data: Vec<u8>,
    state: RleEncoderState<'a, T, C>,
    /// Completed slabs, populated only when `max_segments` is set.
    slabs: Vec<Slab<RleTail>>,
    /// Slab rollover budget.  `None` = single contiguous buffer (default).
    max_segments: Option<usize>,
    /// Items already rolled into `slabs` (`state.len()` is cumulative).
    len_flushed: usize,
}

impl<T: RleValue, C: Codec> Default for RleEncoder<'_, T, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: RleValue, C: Codec> std::fmt::Debug for RleEncoder<'_, T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RleEncoder")
            .field("len", &self.state.len)
            .field("buf_len", &self.data.len())
            .finish()
    }
}

impl<'a, T: RleValue, C: Codec> RleEncoder<'a, T, C> {
    /// Create a new empty encoder.
    pub fn new() -> Self {
        Self {
            data: Vec::new(),
            state: RleEncoderState::new(),
            slabs: Vec::new(),
            max_segments: None,
            len_flushed: 0,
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

    /// Roll the pending buffer into a completed slab once the segment
    /// budget is reached.  No-op unless `max_segments` is set.  Called
    /// before each append so a run in progress is never left dangling.
    ///
    /// Cuts at `max / 2` (half-full slabs) to mirror `load`'s split
    /// policy, leaving room for later inserts.
    #[inline]
    fn maybe_cut(&mut self) {
        let Some(max) = self.max_segments else { return };
        let target = max / 2;
        if target == 0 || self.state.flush.segments + self.state.state.pending_segments() < target {
            return;
        }
        self.state.finish(&mut self.data);
        let len = self.state.len() - self.len_flushed;
        if len == 0 {
            return;
        }
        let flush = self.state.flush;
        // A pure encoder owns every literal header it writes, so a
        // deferred header rewrite can never be pending here.
        debug_assert!(flush.rewrite.is_none());
        let tail = flush.wpos.as_tail(0, self.data.len());
        // Successive slabs are similar-sized — pre-size the next buffer to
        // avoid incremental realloc traffic (one alloc per slab, like load).
        let next_capacity = self.data.len();
        self.slabs.push(Slab {
            data: std::mem::replace(&mut self.data, Vec::with_capacity(next_capacity)),
            len,
            segments: flush.segments,
            tail,
        });
        self.len_flushed = self.state.len();
        self.state.flush = FlushState::default();
    }

    /// Flush pending state and return all slabs (rollover slabs + final).
    fn take_slabs(&mut self) -> Vec<Slab<RleTail>> {
        self.state.finish(&mut self.data);
        let len = self.state.len() - self.len_flushed;
        if len > 0 {
            let flush = self.state.flush;
            debug_assert!(flush.rewrite.is_none());
            let tail = flush.wpos.as_tail(0, self.data.len());
            self.slabs.push(Slab {
                data: std::mem::take(&mut self.data),
                len,
                segments: flush.segments,
                tail,
            });
            self.len_flushed = self.state.len();
        }
        std::mem::take(&mut self.slabs)
    }

    /// Append a single value.
    pub fn append(&mut self, value: T::Get<'a>) {
        self.maybe_cut();
        self.state.append(&mut self.data, value);
    }

    pub fn append_owned(&mut self, value: T) {
        self.maybe_cut();
        self.state.append_owned(&mut self.data, value);
    }

    /// Append `n` copies of `value`.
    pub fn append_n(&mut self, value: T::Get<'a>, n: usize) {
        self.maybe_cut();
        self.state.append_n(&mut self.data, value, n);
    }

    /// Append `n` copies of `value`.
    pub fn append_n_owned(&mut self, value: T, n: usize) {
        self.maybe_cut();
        self.state.append_n_owned(&mut self.data, value, n);
    }

    /// Append all values from an iterator.
    pub fn extend(&mut self, iter: impl IntoIterator<Item = T::Get<'a>>) {
        for value in iter {
            self.append(value);
        }
    }

    fn finish(&mut self) {
        self.state.finish(&mut self.data);
    }

    /// Flush and return the encoded bytes. Consumes the encoder.
    pub fn save(mut self) -> Vec<u8> {
        if !self.slabs.is_empty() {
            let mut out = Vec::new();
            self.save_to(&mut out);
            return out;
        }
        self.finish();
        self.data
    }

    /// Flush and append the encoded bytes to `out`. Consumes the encoder.
    /// Returns the byte range written.
    pub fn save_to(mut self, out: &mut Vec<u8>) -> Range<usize> {
        let start = out.len();
        if self.slabs.is_empty() {
            self.finish();
            out.extend_from_slice(&self.data);
            return start..out.len();
        }
        // Slab rollover happened — fold the slabs back into canonical
        // bytes, merging boundary runs (same walk as `Column::save_to`).
        let slabs = self.take_slabs();
        let mut iter = slabs.into_iter();
        let first = iter.next().expect("take_slabs: slabs are non-empty");
        out.extend_from_slice(&first.data);
        let mut tail = first.tail;
        let mut segments = first.segments;
        let mut buf = Vec::new();
        for s in iter {
            let (new_seg, new_tail) = do_merge::<T, C>(out, tail, segments, &s, &mut buf);
            segments = new_seg;
            tail = new_tail;
            buf.clear();
        }
        start..out.len()
    }

    /// Like [`save_to`](Self::save_to) but returns an empty range if the
    /// encoded data is empty or consists entirely of a single run of `value`.
    ///
    /// Note: once slab rollover has cut (only possible with `max_segments`
    /// set and multi-run data — or a degenerate budget ≤ 3), elision is
    /// skipped; uniform data never cuts under a sane budget, so this only
    /// forgoes elision where it wouldn't apply anyway.
    pub fn save_to_unless(self, out: &mut Vec<u8>, value: T::Get<'a>) -> Range<usize> {
        if self.slabs.is_empty() && self.state.is_single_run_of(value) {
            return out.len()..out.len();
        }
        self.save_to(out)
    }

    /// Like [`save_to`](Self::save_to) but applies `f` to every value before
    /// re-encoding.  The encoder's accumulated runs are walked directly with
    /// [`RleDecoder`](crate::rle::RleDecoder), so this avoids the round-trip
    /// through [`Column`] that
    /// [`Column::remap`] would require.  Always writes
    /// — no elision.
    pub fn save_to_and_remap<F>(self, out: &mut Vec<u8>, f: F) -> Range<usize>
    where
        F: Fn(T) -> T,
    {
        let mut new_enc = RleEncoder::<'a, T, C>::new();
        self.walk_runs(&mut new_enc, f);
        new_enc.save_to(out)
    }

    /// Like [`save_to_unless`](Self::save_to_unless) but applies `f` to every
    /// value before re-encoding.  See [`save_to_and_remap`](Self::save_to_and_remap)
    /// for the non-eliding variant.
    pub fn save_to_unless_and_remap<F>(
        self,
        out: &mut Vec<u8>,
        unless: T::Get<'a>,
        f: F,
    ) -> Range<usize>
    where
        F: Fn(T) -> T,
    {
        let mut new_enc = RleEncoder::<'a, T, C>::new();
        self.walk_runs(&mut new_enc, f);
        new_enc.save_to_unless(out, unless)
    }

    /// Flush `self` and walk every run through `f`, re-emitting into `dst`.
    /// Shared implementation for the `*_and_remap` methods.
    ///
    /// Walks any rollover slabs first, then the pending buffer; `dst`'s
    /// state machine re-merges runs that were split at slab cuts.
    fn walk_runs<F>(mut self, dst: &mut RleEncoder<'a, T, C>, f: F)
    where
        F: Fn(T) -> T,
    {
        use crate::encoding::RunDecoder;
        use crate::rle::RleDecoder;
        self.finish();
        for slab in self
            .slabs
            .iter()
            .map(|s| &s.data[..])
            .chain([&self.data[..]])
        {
            let mut dec = RleDecoder::<'_, T, C>::new(slab);
            while let Some(run) = dec.next_run() {
                let value = T::to_owned(run.value);
                dst.append_n_owned(f(value), run.count);
            }
        }
    }
}

impl<'a, T, C> EncoderApi<'a, T, C> for RleEncoder<'a, T, C>
where
    C: Codec,
    T: RleValue + crate::ColumnValueRef<Encoding<C> = RleEncoding<T, C>>,
{
    type Tail = RleTail;
    fn append(&mut self, value: T::Get<'a>) {
        self.append(value);
    }
    fn append_owned(&mut self, value: T) {
        self.append_owned(value);
    }
    fn append_n(&mut self, value: T::Get<'a>, n: usize) {
        self.append_n(value, n);
    }
    fn append_n_owned(&mut self, value: T, n: usize) {
        self.append_n_owned(value, n);
    }
    fn extend(&mut self, iter: impl IntoIterator<Item = T::Get<'a>>) {
        self.extend(iter);
    }
    fn len(&self) -> usize {
        self.state.len()
    }
    fn save(self) -> Vec<u8> {
        self.save()
    }
    fn save_to(self, out: &mut Vec<u8>) -> Range<usize> {
        self.save_to(out)
    }
    fn save_to_unless(self, out: &mut Vec<u8>, value: T::Get<'a>) -> Range<usize> {
        self.save_to_unless(out, value)
    }

    /// Enable slab rollover: completed output is cut into [`Slab`]s at
    /// `max / 2` segments as values arrive, so
    /// [`into_column`](crate::encoding::EncoderApi::into_column) can build
    /// the column directly.  Must be called before appending.
    fn max_segments(&mut self, max: usize) {
        assert!(max >= 2, "max_segments must be at least 2");
        debug_assert!(
            self.state.is_empty(),
            "max_segments must be set before appending"
        );
        self.max_segments = Some(max);
    }

    /// Direct path: hand the rollover slabs to the column, skipping the
    /// decode/validate pass that the save-then-load default performs.
    /// Falls back to that default when `max_segments` was never set
    /// (no cut points were tracked, so the slab split is unknown).
    fn into_column<WF, Idx>(mut self) -> Column<T, C, WF, Idx>
    where
        WF: WeightFn<T, C>,
        WF::Weight: SlabAggregate,
        Idx: ColumnIndex<WF::Weight>,
    {
        match self.max_segments {
            Some(max) => Column::from_slabs(self.take_slabs(), max),
            None => Column::load(&self.save()).unwrap(),
        }
    }

    fn into_slab(mut self) -> Slab<Self::Tail> {
        debug_assert!(
            self.slabs.is_empty(),
            "into_slab is single-slab only — don't combine with max_segments"
        );
        self.finish();
        let flush = self.state.flush_state();
        let tail = flush.wpos.as_tail(0, self.data.len());
        Slab {
            data: self.data,
            len: self.state.len(),
            segments: flush.segments,
            tail,
        }
    }

    /// Fast-path: skip the wrapper `Vec<u8>` allocation **and** the full
    /// `FlushState` accounting that [`RleEncoderState`] does for `into_slab`.
    /// We only need raw byte output, so just drive RleState directly.
    fn encode_to(buf: &mut Vec<u8>, iter: impl IntoIterator<Item = T::Get<'a>>) -> Range<usize> {
        let start = buf.len();
        let mut state: RleState<'a, T, T, C> = RleState::empty();
        for v in iter {
            let _ = state.append(buf, RleCow::Ref(v));
        }
        let _ = state.flush(buf);
        start..buf.len()
    }

    /// Fast-path: drive RleState directly and only track `segments`
    /// (the single field needed for the elision check).  When the entire
    /// input is a single run of `value` we truncate `buf` back to `start`
    /// to undo any in-progress writes.
    fn encode_to_unless(
        buf: &mut Vec<u8>,
        iter: impl IntoIterator<Item = T::Get<'a>>,
        value: T::Get<'a>,
    ) -> Range<usize> {
        let start = buf.len();
        let mut state: RleState<'a, T, T, C> = RleState::empty();
        let mut segments_flushed: usize = 0;
        for v in iter {
            segments_flushed += state.append(buf, RleCow::Ref(v)).segments;
        }
        if segments_flushed == 0 && state.is_single_run_of(RleCow::Ref(value)) {
            buf.truncate(start);
            return start..start;
        }
        let _ = state.flush(buf);
        start..buf.len()
    }
}

// ── Bool Encoder ────────────────────────────────────────────────────────────

/// State half of [`BoolEncoder`] — owns the run bookkeeping but **not**
/// the output buffer.  Every mutating method takes a `&mut Vec<u8>`.
pub struct BoolEncoderState<C: Codec = Leb128> {
    cur_value: bool,
    cur_count: usize,
    segments: usize,
    len: usize,
    _codec: std::marker::PhantomData<fn() -> C>,
}

impl<C: Codec> Default for BoolEncoderState<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: Codec> BoolEncoderState<C> {
    pub fn new() -> Self {
        Self {
            cur_value: false,
            cur_count: 0,
            segments: 0,
            len: 0,
            _codec: std::marker::PhantomData,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn append(&mut self, buf: &mut Vec<u8>, value: bool) {
        let len = count_after(self.len, 1);
        if value == self.cur_value {
            self.cur_count += 1;
        } else {
            self.flush_run(buf);
            self.cur_value = value;
            self.cur_count = 1;
        }
        self.len = len;
    }

    pub fn append_n(&mut self, buf: &mut Vec<u8>, value: bool, n: usize) {
        if n == 0 {
            return;
        }
        let len = count_after(self.len, n);
        if value == self.cur_value {
            self.cur_count += n;
        } else {
            self.flush_run(buf);
            self.cur_value = value;
            self.cur_count = n;
        }
        self.len = len;
    }

    pub fn extend(&mut self, buf: &mut Vec<u8>, iter: impl IntoIterator<Item = bool>) {
        for v in iter {
            self.append(buf, v);
        }
    }

    /// Write the pending run out and start the next, of the other value.
    ///
    /// The run is written even when empty: the format stores no values,
    /// only alternating counts, so every run must be counted to keep the
    /// parity of those after it. An empty one only happens first (the
    /// zero-count false run a slab starting with `true` needs) or after
    /// [`finish`](Self::finish) flushed the run before it.
    fn flush_run(&mut self, buf: &mut Vec<u8>) {
        buf.extend(C::encode_count(self.cur_count));
        self.segments += 1;
        self.cur_count = 0;
        self.cur_value = !self.cur_value;
    }

    /// Flush any pending run into `buf`. Appending afterwards goes on
    /// from the run after it, which has the other value.
    pub fn finish(&mut self, buf: &mut Vec<u8>) {
        if self.cur_count > 0 {
            buf.extend(C::encode_count(self.cur_count));
            self.segments += 1;
            self.cur_count = 0;
            self.cur_value = !self.cur_value;
        }
    }

    /// True if every appended value equals `value` (or nothing has been
    /// appended).  Used to decide elision before flushing — no decoder
    /// round-trip and no trailing count byte to write+truncate.
    ///
    /// `cur_count == len` holds iff no run transition has occurred, which
    /// means every appended value was equal to `cur_value`.  Note the leading
    /// 0-count false run that `flush_run` emits when transitioning into the
    /// first true is *encoding-level* padding — semantically the data is
    /// still a single run of `cur_value`.
    pub fn all_equal_pre_finish(&self, value: bool) -> bool {
        self.len == 0 || (self.cur_count == self.len && self.cur_value == value)
    }
}

/// Streaming encoder for boolean columns.
///
/// Uses the alternating run-length format: `[false_count, true_count, false_count, ...]`.
///
/// Like [`RleEncoder`], setting a segment budget via
/// [`EncoderApi::max_segments`]
/// before appending enables slab rollover for a direct
/// [`into_column`](crate::encoding::EncoderApi::into_column) path.
pub struct BoolEncoder<C: Codec = Leb128> {
    data: Vec<u8>,
    state: BoolEncoderState<C>,
    /// Completed slabs, populated only when `max_segments` is set.
    slabs: Vec<Slab<u8>>,
    /// Slab rollover budget.  `None` = single contiguous buffer (default).
    max_segments: Option<usize>,
    /// Items already rolled into `slabs` (`state.len` is cumulative).
    len_flushed: usize,
}

impl<C: Codec> Default for BoolEncoder<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: Codec> std::fmt::Debug for BoolEncoder<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoolEncoder")
            .field("len", &self.state.len)
            .field("buf_len", &self.data.len())
            .finish()
    }
}

impl<C: Codec> BoolEncoder<C> {
    /// Create a new empty encoder.
    pub fn new() -> Self {
        Self {
            data: Vec::new(),
            state: BoolEncoderState::new(),
            slabs: Vec::new(),
            max_segments: None,
            len_flushed: 0,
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

    /// Roll the pending buffer into a completed slab once the segment
    /// budget is reached.  No-op unless `max_segments` is set.  Only cuts
    /// when `incoming` closes the current run, so the pending run always
    /// lands whole in the finished slab.  The fresh state restarts on a
    /// false run; `flush_run`'s zero-count pad handles a true `incoming`.
    #[inline]
    fn maybe_cut(&mut self, incoming: bool) {
        let Some(max) = self.max_segments else { return };
        let target = max / 2;
        if target == 0
            || incoming == self.state.cur_value
            || self.state.cur_count == 0
            || self.state.segments + 1 < target
        {
            return;
        }
        // Tail = byte length of the last count written (the pending run
        // that `finish` is about to flush).
        let tail = C::encode_count(self.state.cur_count).len() as u8;
        self.state.finish(&mut self.data);
        let len = self.state.len - self.len_flushed;
        self.slabs.push(Slab {
            data: std::mem::take(&mut self.data),
            len,
            segments: self.state.segments,
            tail,
        });
        self.len_flushed = self.state.len;
        self.state.segments = 0;
        self.state.cur_value = false;
        self.state.cur_count = 0;
    }

    /// Flush pending state and return all slabs (rollover slabs + final).
    fn take_slabs(&mut self) -> Vec<Slab<u8>> {
        let tail = if self.state.cur_count > 0 {
            C::encode_count(self.state.cur_count).len() as u8
        } else {
            0
        };
        self.state.finish(&mut self.data);
        let len = self.state.len - self.len_flushed;
        if len > 0 {
            self.slabs.push(Slab {
                data: std::mem::take(&mut self.data),
                len,
                segments: self.state.segments,
                tail,
            });
            self.len_flushed = self.state.len;
        }
        std::mem::take(&mut self.slabs)
    }

    /// Append a single boolean value.
    pub fn append(&mut self, value: bool) {
        self.maybe_cut(value);
        self.state.append(&mut self.data, value);
    }

    /// Append `n` copies of `value`.
    pub fn append_n(&mut self, value: bool, n: usize) {
        if n == 0 {
            return;
        }
        self.maybe_cut(value);
        self.state.append_n(&mut self.data, value, n);
    }

    fn finish(&mut self) {
        self.state.finish(&mut self.data);
    }

    /// Flush and return the encoded bytes. Consumes the encoder.
    pub fn save(mut self) -> Vec<u8> {
        if !self.slabs.is_empty() {
            let mut out = Vec::new();
            self.save_to(&mut out);
            return out;
        }
        self.finish();
        self.data
    }

    /// Flush and append the encoded bytes to `out`. Consumes the encoder.
    /// Returns the byte range written.
    pub fn save_to(mut self, out: &mut Vec<u8>) -> Range<usize> {
        if !self.slabs.is_empty() {
            // Slab rollover happened — merge boundary runs back into
            // canonical bytes via the column save path.
            let max = self.max_segments.unwrap_or(DEFAULT_MAX_SEG);
            let col: Column<bool, C> = Column::from_slabs(self.take_slabs(), max);
            return col.save_to(out);
        }
        self.finish();
        let start = out.len();
        out.extend_from_slice(&self.data);
        start..out.len()
    }

    /// Like [`save_to`](Self::save_to) but returns an empty range if the
    /// encoded data is empty or consists entirely of a single run of `value`.
    ///
    /// Uses the pre-finish check (`all_equal_pre_finish`) so we never write
    /// the trailing count byte we'd just throw away on elision, and we
    /// handle `[true]` + sentinel=true correctly (the leading 0-count
    /// false run is part of the encoding, not part of the logical content).
    pub fn save_to_unless(self, out: &mut Vec<u8>, value: bool) -> Range<usize> {
        if self.slabs.is_empty() && self.state.all_equal_pre_finish(value) {
            return out.len()..out.len();
        }
        self.save_to(out)
    }

    /// Append all values from an iterator.
    pub fn extend(&mut self, iter: impl IntoIterator<Item = bool>) {
        for value in iter {
            self.append(value);
        }
    }
}

impl<'a, C: Codec> EncoderApi<'a, bool, C> for BoolEncoder<C> {
    type Tail = u8;
    fn append(&mut self, value: bool) {
        self.append(value);
    }

    fn append_owned(&mut self, value: bool) {
        self.append(value);
    }
    fn append_n(&mut self, value: bool, n: usize) {
        self.append_n(value, n);
    }
    fn append_n_owned(&mut self, value: bool, n: usize) {
        self.append_n(value, n);
    }
    fn extend(&mut self, iter: impl IntoIterator<Item = bool>) {
        self.extend(iter);
    }
    fn len(&self) -> usize {
        self.state.len()
    }
    fn save(self) -> Vec<u8> {
        self.save()
    }
    fn save_to(self, out: &mut Vec<u8>) -> Range<usize> {
        self.save_to(out)
    }
    fn save_to_unless(self, out: &mut Vec<u8>, value: bool) -> Range<usize> {
        self.save_to_unless(out, value)
    }

    /// Enable slab rollover — see [`RleEncoder`]'s
    /// [`max_segments`](crate::encoding::EncoderApi::max_segments).
    /// Must be called before appending.
    fn max_segments(&mut self, max: usize) {
        assert!(max >= 2, "max_segments must be at least 2");
        debug_assert!(
            self.state.is_empty(),
            "max_segments must be set before appending"
        );
        self.max_segments = Some(max);
    }

    /// Direct path: hand the rollover slabs to the column, skipping the
    /// decode pass.  Falls back to save-then-load when `max_segments`
    /// was never set.
    fn into_column<WF, Idx>(mut self) -> Column<bool, C, WF, Idx>
    where
        WF: WeightFn<bool, C>,
        WF::Weight: SlabAggregate,
        Idx: ColumnIndex<WF::Weight>,
    {
        match self.max_segments {
            Some(max) => Column::from_slabs(self.take_slabs(), max),
            None => Column::load(&self.save()).unwrap(),
        }
    }

    fn into_slab(mut self) -> Slab<Self::Tail> {
        debug_assert!(
            self.slabs.is_empty(),
            "into_slab is single-slab only — don't combine with max_segments"
        );
        // Compute the tail *before* finish, from the pending run — the
        // codec's bytes can't be scanned backwards (only LEB128's
        // continuation bits made that possible).  Any append leaves
        // `cur_count >= 1`, so a non-empty encoder always has a pending
        // run here and the last count written by `finish` is its.
        let tail = if self.state.cur_count > 0 {
            C::encode_count(self.state.cur_count).len() as u8
        } else {
            0
        };
        self.finish();
        Slab {
            data: self.data,
            len: self.state.len(),
            segments: self.state.segments,
            tail,
        }
    }

    /// Fast-path: write through to `buf` via [`BoolEncoderState`] without
    /// allocating an inner `Vec<u8>`.
    fn encode_to(buf: &mut Vec<u8>, iter: impl IntoIterator<Item = bool>) -> Range<usize> {
        let start = buf.len();
        let mut state = BoolEncoderState::<C>::new();
        state.extend(buf, iter);
        state.finish(buf);
        start..buf.len()
    }

    /// Fast-path: write through to `buf` via [`BoolEncoderState`].  Decide
    /// elision *before* flushing — `all_equal_pre_finish` only consults the
    /// state's `cur_value` / `cur_count` / `len`, no decoder round-trip and
    /// no extra count byte to truncate.
    fn encode_to_unless(
        buf: &mut Vec<u8>,
        iter: impl IntoIterator<Item = bool>,
        value: bool,
    ) -> Range<usize> {
        let start = buf.len();
        let mut state = BoolEncoderState::<C>::new();
        state.extend(buf, iter);
        if state.all_equal_pre_finish(value) {
            buf.truncate(start);
            return start..start;
        }
        state.finish(buf);
        start..buf.len()
    }
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::BoolEncoderState;
    use crate::bool::{BoolDecoder, BoolEncoding};
    use crate::encoding::{ColumnEncoding, EncoderApi};
    use crate::rle::{RleDecoder, RleEncoding};
    use crate::Leb128;
    use crate::{Column, ColumnValueRef, Encoder};

    /// Create an encoder for type T via the encoding trait.
    fn encoder<'a, T: ColumnValueRef>() -> Encoder<'a, T> {
        T::Encoding::encoder()
    }

    #[test]
    fn rle_encoder_u64() {
        let mut enc = encoder::<u64>();
        enc.append(1u64);
        enc.append(1u64);
        enc.append(1u64);
        enc.append(2u64);
        enc.append(3u64);
        assert_eq!(enc.len(), 5);

        let bytes = enc.save();
        let info = RleEncoding::<u64>::validate_encoding(&bytes).unwrap();
        assert_eq!(info.len, 5);

        let vals: Vec<u64> = RleDecoder::<u64>::new(&bytes).collect();
        assert_eq!(vals, vec![1, 1, 1, 2, 3]);
    }

    #[test]
    fn rle_encoder_append_n() {
        let mut enc = encoder::<u64>();
        enc.append_n(7u64, 100);
        enc.append(8u64);
        assert_eq!(enc.len(), 101);

        let bytes = enc.save();
        let vals: Vec<u64> = RleDecoder::<u64>::new(&bytes).collect();
        assert_eq!(vals.len(), 101);
        assert!(vals[..100].iter().all(|&v| v == 7));
        assert_eq!(vals[100], 8);
    }

    #[test]
    fn rle_encoder_string() {
        let mut enc = encoder::<String>();
        enc.append("hello");
        enc.append("hello");
        enc.append("world");
        assert_eq!(enc.len(), 3);

        let bytes = enc.save();
        let vals: Vec<&str> = RleDecoder::<String>::new(&bytes).collect();
        assert_eq!(vals, vec!["hello", "hello", "world"]);
    }

    #[test]
    fn rle_encoder_nullable() {
        let mut enc = encoder::<Option<u64>>();
        enc.append(Some(1u64));
        enc.append(None);
        enc.append(None);
        enc.append(Some(2u64));
        assert_eq!(enc.len(), 4);

        let bytes = enc.save();
        let vals: Vec<Option<u64>> = RleDecoder::<Option<u64>>::new(&bytes).collect();
        assert_eq!(vals, vec![Some(1), None, None, Some(2)]);
    }

    #[test]
    fn rle_encoder_save_to() {
        let mut enc = encoder::<u64>();
        enc.append(42u64);
        enc.append(42u64);

        let mut out = vec![0xFF]; // prefix byte
        let range = enc.save_to(&mut out);
        assert_eq!(range.start, 1);
        assert!(!range.is_empty());
    }

    #[test]
    fn rle_encoder_empty() {
        let enc = encoder::<u64>();
        assert!(enc.is_empty());
        let bytes = enc.save();
        assert!(bytes.is_empty());
    }

    #[test]
    fn bool_encoder_basic() {
        let mut enc = encoder::<bool>();
        enc.append(false);
        enc.append(false);
        enc.append(true);
        enc.append(true);
        enc.append(true);
        enc.append(false);
        assert_eq!(enc.len(), 6);

        let bytes = enc.save();
        let vals: Vec<bool> = BoolDecoder::<Leb128>::new(&bytes).collect();
        assert_eq!(vals, vec![false, false, true, true, true, false]);
    }

    #[test]
    fn bool_encoder_starts_true() {
        let mut enc = encoder::<bool>();
        enc.append(true);
        enc.append(true);
        enc.append(false);
        assert_eq!(enc.len(), 3);

        let bytes = enc.save();
        // Wire format: [0 false, 2 true, 1 false]
        let vals: Vec<bool> = BoolDecoder::<Leb128>::new(&bytes).collect();
        assert_eq!(vals, vec![true, true, false]);
    }

    #[test]
    fn bool_encoder_append_n() {
        let mut enc = encoder::<bool>();
        enc.append_n(true, 100);
        enc.append_n(false, 50);
        assert_eq!(enc.len(), 150);

        let bytes = enc.save();
        let vals: Vec<bool> = BoolDecoder::<Leb128>::new(&bytes).collect();
        assert_eq!(vals.len(), 150);
        assert!(vals[..100].iter().all(|&v| v));
        assert!(vals[100..].iter().all(|&v| !v));
    }

    #[test]
    fn bool_encoder_empty() {
        let enc = encoder::<bool>();
        assert!(enc.is_empty());
        let bytes = enc.save();
        assert!(bytes.is_empty());
    }

    #[test]
    fn bool_encoder_save_to_unless() {
        // Empty encoder — skipped regardless of value
        let enc = encoder::<bool>();
        let mut out = vec![];
        let range = enc.save_to_unless(&mut out, false);
        assert!(range.is_empty());

        // Single run of false — skipped when value=false
        let mut enc = encoder::<bool>();
        enc.append_n(false, 10);
        let range = enc.save_to_unless(&mut out, false);
        assert!(range.is_empty());

        // Single run of true — NOT skipped when value=false
        let mut enc = encoder::<bool>();
        enc.append_n(true, 10);
        let range = enc.save_to_unless(&mut out, false);
        assert!(!range.is_empty());

        // Mixed — never skipped
        out.clear();
        let mut enc = encoder::<bool>();
        enc.append(true);
        enc.append(false);
        let range = enc.save_to_unless(&mut out, false);
        assert!(!range.is_empty());
    }

    #[test]
    fn rle_encoder_save_to_unless() {
        let mut out = vec![];

        // Empty — skipped
        let enc = encoder::<u64>();
        let range = enc.save_to_unless(&mut out, 0u64);
        assert!(range.is_empty());

        // Single run of 0 — skipped when value=0
        let mut enc = encoder::<u64>();
        enc.append_n(0u64, 100);
        let range = enc.save_to_unless(&mut out, 0u64);
        assert!(range.is_empty());

        // Single run of 0 — NOT skipped when value=1
        let mut enc = encoder::<u64>();
        enc.append_n(0u64, 100);
        let range = enc.save_to_unless(&mut out, 1u64);
        assert!(!range.is_empty());

        // Multiple values — never skipped
        out.clear();
        let mut enc = encoder::<u64>();
        enc.append(1u64);
        enc.append(2u64);
        let range = enc.save_to_unless(&mut out, 0u64);
        assert!(!range.is_empty());
    }

    #[test]
    fn nullable_encoder_save_to_unless() {
        let mut out = vec![];

        // All nulls — skipped when value=None
        let mut enc = encoder::<Option<u64>>();
        enc.append_n(None, 50);
        let range = enc.save_to_unless(&mut out, None);
        assert!(range.is_empty());

        // All nulls — NOT skipped when value=Some(0)
        let mut enc = encoder::<Option<u64>>();
        enc.append_n(None, 50);
        let range = enc.save_to_unless(&mut out, Some(0u64));
        assert!(!range.is_empty());
    }

    #[test]
    fn rle_encoder_roundtrip_with_column() {
        let values = [1u64, 2, 3, 3, 3, 4, 5, 5, 6];
        let bytes = Encoder::<u64>::encode(values);
        let col = Column::<u64>::load(&bytes).unwrap();
        assert_eq!(col.to_vec(), values);
    }

    #[test]
    fn bool_encoder_roundtrip_with_column() {
        let values = [true, false, true, true, false, false, true];
        let bytes = Encoder::<bool>::encode(values);
        let col = Column::<bool>::load(&bytes).unwrap();
        assert_eq!(col.to_vec(), values);
    }

    #[test]
    fn rle_encode_slab() {
        let slab = Encoder::<u64>::encode_slab([1u64, 1, 1, 2, 3]);
        assert_eq!(slab.len, 5);
        assert!(slab.segments > 0);
        let info = RleEncoding::<u64>::validate_encoding(&slab.data).unwrap();
        assert_eq!(info.len, slab.len);
        assert_eq!(info.segments, slab.segments);
        assert_eq!(info.tail, slab.tail);
    }

    #[test]
    fn bool_encode_slab() {
        let slab = Encoder::<bool>::encode_slab([false, true, true, false]);
        assert_eq!(slab.len, 4);
        assert_eq!(slab.segments, 3);
        let info = BoolEncoding::<Leb128>::validate_encoding(&slab.data).unwrap();
        assert_eq!(info.len, slab.len);
        assert_eq!(info.segments, slab.segments);
        assert_eq!(info.tail, slab.tail);
    }

    #[test]
    fn encoder_extend() {
        let bytes = Encoder::<u64>::encode([1u64, 2, 3, 3, 3]);
        let vals: Vec<u64> = RleDecoder::<u64>::new(&bytes).collect();
        assert_eq!(vals, vec![1, 2, 3, 3, 3]);
    }

    #[test]
    fn bool_encoder_extend() {
        let bytes = Encoder::<bool>::encode([true, true, false, true]);
        let vals: Vec<bool> = BoolDecoder::<Leb128>::new(&bytes).collect();
        assert_eq!(vals, vec![true, true, false, true]);
    }

    // `BoolEncoderState::finish` flushes the pending run into the caller's
    // buffer and the state stays usable. Appending after it must keep the
    // values: the bool format has no stored values, only alternating run
    // counts, so a run flushed early still decides the parity of every run
    // after it.

    fn bool_encode_in_two(first: &[bool], second: &[bool]) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut st = BoolEncoderState::<Leb128>::new();
        for &v in first {
            st.append(&mut buf, v);
        }
        st.finish(&mut buf);
        for &v in second {
            st.append(&mut buf, v);
        }
        st.finish(&mut buf);
        buf
    }

    /// The same value after a finish used to be counted as the other value:
    /// `[false, false] | [false]` decoded as `[false, false, true]`.
    #[test]
    fn bool_appending_the_same_value_after_finish_keeps_it() {
        let bytes = bool_encode_in_two(&[false, false], &[false]);
        let vals: Vec<bool> = BoolDecoder::<Leb128>::new(&bytes).collect();
        assert_eq!(vals, [false, false, false]);

        let bytes = bool_encode_in_two(&[true], &[true, true]);
        let vals: Vec<bool> = BoolDecoder::<Leb128>::new(&bytes).collect();
        assert_eq!(vals, [true, true, true]);
    }

    /// A different value after a finish was and stays canonical: it loads.
    #[test]
    fn bool_appending_the_other_value_after_finish_still_loads() {
        let bytes = bool_encode_in_two(&[true], &[false, false]);
        assert_eq!(
            Column::<bool>::load(&bytes).unwrap().to_vec(),
            [true, false, false]
        );
    }

    proptest::proptest! {
        /// Every split of a sequence, with a finish at the split, decodes
        /// to the sequence.
        #[test]
        fn bool_any_split_keeps_the_values(
            vals in proptest::collection::vec(proptest::prelude::any::<bool>(), 0..64),
            cut in proptest::prelude::any::<proptest::sample::Index>(),
        ) {
            let cut = cut.index(vals.len() + 1);
            let bytes = bool_encode_in_two(&vals[..cut], &vals[cut..]);
            let decoded: Vec<bool> = BoolDecoder::<Leb128>::new(&bytes).collect();
            proptest::prop_assert_eq!(decoded, vals, "split at {}", cut);
        }
    }

    // A column's slabs need a budget of at least two segments, and
    // `Column::with_max_segments` panics on less. The encoders'
    // `with_max_segments` took 0 or 1, and the encoder then cut slabs the
    // column can't hold: `into_column` failed an internal assertion after
    // all the values were in. Now the encoders reject the budget when it's
    // set, with the column's message.

    /// Run `f`, which sets an encoder's segment budget. A panic must carry
    /// the column's message, and is returned as `Err`.
    fn budget_check<R>(f: impl FnOnce() -> R + std::panic::UnwindSafe) -> Result<R, ()> {
        std::panic::catch_unwind(f).map_err(|e| {
            let msg = e
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| e.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            assert_eq!(msg, "max_segments must be at least 2");
        })
    }

    proptest::proptest! {
        /// The RLE and bool encoders panic on a budget below two when it's
        /// set. With two or more, the column holds the values, and no slab
        /// goes over the budget.
        #[test]
        fn encoders_reject_a_segment_budget_below_two(
            max in 0..6usize,
            vals in proptest::collection::vec(proptest::option::of(0..4u64), 0..40),
        ) {
            use proptest::{prop_assert, prop_assert_eq};
            let bools: Vec<bool> = vals.iter().map(|v| *v == Some(0)).collect();
            let rle = budget_check(|| {
                let mut e = encoder::<Option<u64>>().with_max_segments(max);
                for &v in &vals {
                    e.append(v);
                }
                e.into_column::<_, _>()
            });
            let bool = budget_check(|| {
                let mut e = encoder::<bool>().with_max_segments(max);
                for &v in &bools {
                    e.append(v);
                }
                e.into_column::<_, _>()
            });
            prop_assert_eq!(rle.is_ok(), max >= 2);
            prop_assert_eq!(bool.is_ok(), max >= 2);
            if let (Ok(rle), Ok(bool)) = (rle, bool) {
                let rle: Column<Option<u64>> = rle;
                let bool: Column<bool> = bool;
                prop_assert_eq!(rle.to_vec(), vals);
                prop_assert!(rle.slabs.iter().all(|s| s.segments <= max));
                prop_assert_eq!(bool.to_vec(), bools);
                prop_assert!(bool.slabs.iter().all(|s| s.segments <= max));
            }
        }
    }

    // An encoder counted its values with an unchecked add, and `append_n`
    // makes appending many cheap: past `usize::MAX` values the count
    // wrapped in release builds, and debug builds panicked on the add.

    #[derive(Clone, Copy, Debug)]
    enum Append {
        One,
        Owned,
        N(usize),
        NOwned(usize),
    }

    impl Append {
        fn count(self) -> usize {
            match self {
                Append::One | Append::Owned => 1,
                Append::N(n) | Append::NOwned(n) => n,
            }
        }
    }

    fn append() -> impl proptest::strategy::Strategy<Value = Append> {
        use proptest::strategy::Strategy;
        // a few, or a quarter to a half of `usize::MAX`: each fits a run
        let n = proptest::prop_oneof![0usize..4, usize::MAX / 4..=usize::MAX / 2];
        proptest::prop_oneof![
            proptest::strategy::Just(Append::One),
            proptest::strategy::Just(Append::Owned),
            n.clone().prop_map(Append::N),
            n.prop_map(Append::NOwned),
        ]
    }

    /// Run `f`, an append. A panic must say the encoder is too long, and
    /// is returned as `Err`.
    fn count_check(f: impl FnOnce() + std::panic::UnwindSafe) -> Result<(), ()> {
        std::panic::catch_unwind(f).map_err(|e| {
            let msg = e
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| e.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            assert_eq!(msg, "encoder too long to append to");
        })
    }

    proptest::proptest! {
        /// RLE and bool encoders count every value appended, through each
        /// way of appending, and panic on the first append that would take
        /// them past `usize::MAX` values (no column can hold that many).
        #[test]
        fn encoders_count_up_to_usize_max(
            appends in proptest::collection::vec((append(), proptest::prelude::any::<bool>()), 0..8),
        ) {
            use proptest::prop_assert_eq;
            use std::panic::AssertUnwindSafe;
            let mut rle = super::RleEncoder::<u64>::new();
            let mut bool = super::BoolEncoder::<Leb128>::new();
            let mut total = 0u128;
            for (i, &(a, b)) in appends.iter().enumerate() {
                total += a.count() as u128;
                let fits = total <= usize::MAX as u128;
                // a new value each time, so no run is longer than an append
                let v = i as u64;
                let rle_ok = count_check(AssertUnwindSafe(|| match a {
                    Append::One => rle.append(v),
                    Append::Owned => rle.append_owned(v),
                    Append::N(n) => rle.append_n(v, n),
                    Append::NOwned(n) => rle.append_n_owned(v, n),
                }));
                let bool_ok = count_check(AssertUnwindSafe(|| match a {
                    Append::One | Append::Owned => bool.append(b),
                    Append::N(n) | Append::NOwned(n) => bool.append_n(b, n),
                }));
                prop_assert_eq!(rle_ok.is_ok(), fits, "{:?}", appends);
                prop_assert_eq!(bool_ok.is_ok(), fits, "{:?}", appends);
                if !fits {
                    break;
                }
                prop_assert_eq!(rle.len() as u128, total);
                prop_assert_eq!(bool.len() as u128, total);
            }
        }
    }

    /// On a 32-bit target a run's own count wrapped too: two appends of
    /// 3,000,000,000 equal values saved a column of 1,705,032,704 (checked
    /// by hand on wasm32-wasip1, where libtest ignores `should_panic`).
    #[cfg(target_pointer_width = "32")]
    #[test]
    #[should_panic(expected = "encoder too long to append to")]
    fn a_run_past_usize_max_values_panics() {
        let mut e = super::RleEncoder::<u64>::new();
        e.append_n(5, 3_000_000_000);
        e.append_n(5, 3_000_000_000);
    }

    #[test]
    fn encoder_100_unique_strings() {
        let values: Vec<String> = (0..100).map(|i| format!("item_{i:04}")).collect();
        let mut enc = encoder::<String>();
        for s in &values {
            enc.append(s.as_str());
        }
        let bytes = enc.save();
        let col = Column::<String>::load(&bytes).unwrap();
        let loaded: Vec<&str> = col.iter().collect();
        let expected: Vec<&str> = values.iter().map(|s| s.as_str()).collect();
        assert_eq!(loaded, expected);
    }

    #[test]
    fn encoder_nullable_with_runs_and_nulls() {
        use rand::{RngExt, SeedableRng};
        let mut rng = rand::rngs::SmallRng::seed_from_u64(42);
        let choices: [Option<u64>; 4] = [None, Some(1), Some(2), Some(3)];
        let values: Vec<Option<u64>> = (0..100).map(|_| choices[rng.random_range(0..4)]).collect();

        let mut enc = encoder::<Option<u64>>();
        for &v in &values {
            enc.append(v);
        }
        assert_eq!(enc.len(), 100);

        // Validate encode_slab metadata
        let slab = Encoder::<Option<u64>>::encode_slab(values.iter().copied());
        let info = RleEncoding::<Option<u64>>::validate_encoding(&slab.data).unwrap();
        assert_eq!(info.len, slab.len);
        assert_eq!(info.segments, slab.segments);
        assert_eq!(info.tail, slab.tail);

        // Validate save → load roundtrip
        let bytes = enc.save();
        let col = Column::<Option<u64>>::load(&bytes).unwrap();
        assert_eq!(col.to_vec(), values);
    }
}
