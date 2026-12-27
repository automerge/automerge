use crate::column;
use crate::column::{Column, Slab, WeightFn};
use crate::index::ColumnIndex;
use crate::PackError;
use crate::{AsColumnRef, ColumnValueRef, Run};

/// Trait abstracting the byte-level encoding strategy for a column.
///
/// Implementors provide `get`, bulk encoding/decoding, split/merge, and
/// validation operations on raw `Vec<u8>` slabs.  [`Column`] delegates
/// to `T::Encoding`.
///
/// Both [`crate::rle::RleEncoding`] and [`crate::bool::BoolEncoding`]
/// are zero-sized types — all state lives in the slab bytes.
pub trait ColumnEncoding: Default {
    /// The varint codec this encoding reads and writes with.
    type Codec: crate::Codec;

    /// The column value type this encoding operates on.
    type Value: ColumnValueRef<Encoding<Self::Codec> = Self>;

    /// Per-slab metadata stored alongside data/len/segments.
    type Tail: Copy + Clone + std::fmt::Debug + Default;

    /// Create an empty slab with no items.
    fn empty_slab() -> Slab<Self::Tail> {
        Slab::new(vec![], 0, 0)
    }

    /// Create a slab of `len` copies of `value`. O(1).
    fn fill(len: usize, value: <Self::Value as ColumnValueRef>::Get<'_>) -> Slab<Self::Tail>;

    /// Merge slab `b` into `a` in place. Both slabs must be non-empty.
    fn merge_slabs(a: &mut Slab<Self::Tail>, b: Slab<Self::Tail>);

    /// Validate that `slab` is in canonical encoding form.
    ///
    /// Returns `Ok(())` if the encoding is canonical, or `Err(description)` if
    /// any invariant is violated.  This is intended for testing and debugging.
    fn validate_encoding(slab: &[u8]) -> Result<SlabInfo<Self::Tail>, PackError>;

    /// Merge slab `b`'s data into accumulator `acc`.
    /// `a_tail` and `a_segments` describe the current state of `acc`.
    /// Returns `(segment_delta, new_tail)`, or `None` if `b` is empty.
    fn do_merge(
        acc: &mut Vec<u8>,
        a_tail: Self::Tail,
        a_segments: usize,
        b: &Slab<Self::Tail>,
        buf: &mut Vec<u8>,
    ) -> (usize, Self::Tail);

    /// Splice a single slab: delete `del` items at `index`, insert values.
    /// Each iterator item is `(value, count)` — pass `count = 1` for a single
    /// value, or a larger count to insert a run of identical values in bulk.
    /// `del` may exceed the slab length — the excess is returned as `overflow_del`.
    /// Returns `(overflow_slabs, overflow_del)`.
    fn splice_slab<V: AsColumnRef<Self::Value>>(
        slab: &mut Slab<Self::Tail>,
        index: usize,
        del: usize,
        values: impl Iterator<Item = (V, usize)>,
        max_segments: usize,
    ) -> (Vec<Slab<Self::Tail>>, usize);

    fn remap<'a, F, WF, Idx>(
        mut iter: column::Iter<'a, Self::Value, Self::Codec>,
        max: usize,
        f: F,
    ) -> Column<Self::Value, Self::Codec, WF, Idx>
    where
        WF: WeightFn<Self::Value, Self::Codec>,
        Idx: ColumnIndex<WF::Weight>,
        F: Fn(Self::Value) -> Self::Value,
    {
        let mut encoder = Self::encoder();
        encoder.max_segments(max);
        // (constructed via `encoder()`, not `with_max_segments`, because
        // `Self::Encoder` isn't bound by `Default` here)
        while let Some(run) = iter.next_run() {
            let value = <Self::Value as ColumnValueRef>::to_owned(run.value);
            let value = f(value);
            encoder.append_n_owned(value, run.count);
        }
        encoder.into_column()
    }

    /// Decode the last run of a slab using tail metadata.
    ///
    /// Returns the value and count of the final run without decoding
    /// the entire slab.  Returns `None` for empty slabs.
    fn last_run(slab: &Slab<Self::Tail>) -> Option<Run<<Self::Value as ColumnValueRef>::Get<'_>>>;

    /// Decoder type for iterating over all items in a slab.
    type Decoder<'a>: Iterator<Item = <Self::Value as ColumnValueRef>::Get<'a>> + RunDecoder + Clone;

    /// Create a decoder that yields all items in `slab` in order.
    fn decoder(slab: &[u8]) -> Self::Decoder<'_>;

    /// [`decoder`](Self::decoder) for a slab of this crate's own, whose
    /// bytes were checked when they were loaded or written, without the
    /// checks `decoder` makes of bytes from outside.
    ///
    /// Other crates can't call it: its token's type is private to this
    /// crate, so they can't make one.
    ///
    /// ```compile_fail,E0603
    /// use hexane::{ColumnEncoding, RleEncoding};
    ///
    /// let bytes = hexane::Column::<u64>::from_values(vec![1, 2]).save();
    /// let _ = RleEncoding::<u64>::slab_decoder(&bytes, hexane::sealed::Trusted);
    /// ```
    #[doc(hidden)]
    fn slab_decoder(slab: &[u8], _: crate::sealed::Trusted) -> Self::Decoder<'_> {
        Self::decoder(slab)
    }

    /// A [`Decoder`](Self::Decoder)'s position, detached from the bytes
    /// it was reading.
    ///
    /// Holding no borrow is the point: a caller can keep one beside a
    /// `&mut` to the column the slab belongs to, which is what lets a
    /// cursor carry its reader across writes.
    type State: Clone;

    /// A reader at item `at`, read from the slab's start — O(runs before
    /// `at`), and free at `at == 0`. The fallback for a reader that has
    /// lost its place, never the way to walk.
    fn state_at(slab: &Slab<Self::Tail>, at: usize) -> Self::State;

    /// The value at the reader, without moving it.
    fn state_peek<'s>(
        slab: &'s Slab<Self::Tail>,
        state: &Self::State,
    ) -> Option<<Self::Value as ColumnValueRef>::Get<'s>>;

    /// Move the reader forward `n` items — O(runs crossed).
    fn state_advance(slab: &Slab<Self::Tail>, state: &mut Self::State, n: usize);

    /// Streaming encoder for building encoded bytes from a sequence of values.
    type Encoder<'a>: EncoderApi<'a, Self::Value, Self::Codec>;

    /// Create a new empty encoder.
    fn encoder<'a>() -> Self::Encoder<'a>;

    /// Streaming load iterator: decode + validate saved bytes run by run.
    type LoadIter<'a>: LoadIterApi<'a, Self::Value, Tail = Self::Tail>;

    /// Create a load iterator over saved bytes. `max_segments` is the
    /// slab budget for the slabs it builds as the stream is consumed.
    fn load_iter(data: &[u8], max_segments: usize) -> Self::LoadIter<'_>;

    /// A load iterator over the column of exactly `n` items at the front
    /// of `data`. It ends after the `n`th item, and errors if a run
    /// crosses it or the data ends first.
    fn load_iter_exactly_n(data: &[u8], n: usize, max_segments: usize) -> Self::LoadIter<'_>;

    fn encode<V: AsColumnRef<Self::Value>>(values: impl Iterator<Item = V>) -> Slab<Self::Tail> {
        let mut slab = Self::empty_slab();
        Self::splice_slab(&mut slab, 0, 0, values.map(|v| (v, 1)), usize::MAX);
        slab
    }
}

/// Streaming decode + validate over saved column bytes.
///
/// The load-side dual of [`EncoderApi`]: yields the canonical runs of the
/// input while performing the same structural validation as a full load.
/// Consuming the stream to the end validates the whole input. Everything
/// returns `Result` — the bytes are untrusted.
pub trait LoadIterApi<'a, T: ColumnValueRef> {
    /// The next canonical run, or `None` at end of input.
    fn try_next_run(&mut self) -> Result<Option<Run<T::Get<'a>>>, PackError>;

    /// Number of slabs already cut and completed behind the stream.
    ///
    /// Together with [`completed_slab_len`](Self::completed_slab_len) this
    /// lets a caller attribute the runs it pulls to individual slabs (for
    /// incremental weight accumulation) without re-decoding them later.
    /// Cutting happens at segment granularity and every yielded run is
    /// one wire segment (canonical input is enforced), so a run never
    /// spans a slab boundary and a cut is visible as soon as the run
    /// that triggered it is yielded.
    fn slabs_completed(&self) -> usize;

    /// Item count of completed slab `i`.
    fn completed_slab_len(&self, i: usize) -> usize;

    /// Per-slab tail metadata type of the encoding being loaded.
    type Tail: Copy + Clone + std::fmt::Debug + Default;

    /// Drain and validate whatever the consumer did not pull, and return
    /// the finished slabs (built with the loader's byte-copy mechanics as
    /// the stream was consumed) and the number of bytes read.
    fn finalize_counted(self) -> Result<crate::column::Counted<Vec<Slab<Self::Tail>>>, PackError>
    where
        Self: Sized;

    /// [`finalize_counted`](Self::finalize_counted) without the count.
    fn finalize(self) -> Result<Vec<Slab<Self::Tail>>, PackError>
    where
        Self: Sized,
    {
        Ok(self.finalize_counted()?.0)
    }
}

/// How far a load iterator reads: to the end of its data, or exactly a
/// given number of items. Generic so the unbounded loop compiles to the
/// same code as one with no bound at all.
pub(crate) trait Bound: Copy {
    fn done(&self) -> bool;
    /// Errors unless `count` more items fit.
    fn fits(&self, count: usize) -> Result<(), PackError>;
    /// Counts `count` items against the bound.
    fn take(&mut self, count: usize) -> Result<(), PackError>;
    /// Errors if the data ended before the bound.
    fn at_end(&self) -> Result<(), PackError>;
}

#[derive(Clone, Copy)]
pub(crate) struct Unbounded;

impl Bound for Unbounded {
    #[inline(always)]
    fn done(&self) -> bool {
        false
    }

    #[inline(always)]
    fn fits(&self, _count: usize) -> Result<(), PackError> {
        Ok(())
    }

    #[inline(always)]
    fn take(&mut self, _count: usize) -> Result<(), PackError> {
        Ok(())
    }

    #[inline(always)]
    fn at_end(&self) -> Result<(), PackError> {
        Ok(())
    }
}

/// The items a bounded load has left to read.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limit {
    n: usize,
    left: usize,
}

impl Limit {
    pub(crate) fn new(n: usize) -> Self {
        Limit { n, left: n }
    }
}

impl Bound for Limit {
    #[inline(always)]
    fn done(&self) -> bool {
        self.left == 0
    }

    #[inline(always)]
    fn fits(&self, count: usize) -> Result<(), PackError> {
        if count > self.left {
            return Err(PackError::InvalidLength(self.n - self.left + count, self.n));
        }
        Ok(())
    }

    #[inline(always)]
    fn take(&mut self, count: usize) -> Result<(), PackError> {
        self.fits(count)?;
        self.left -= count;
        Ok(())
    }

    #[inline(always)]
    fn at_end(&self) -> Result<(), PackError> {
        if self.left > 0 {
            return Err(PackError::InvalidLength(self.n - self.left, self.n));
        }
        Ok(())
    }
}

/// A source of value runs — an in-memory column iterator or a streaming
/// load iterator, unified for consumers generic over "some run stream"
/// (like an index builder walking columns while they load).
///
/// The single method is fallible because load sources are still
/// validating untrusted bytes; in-memory iterators always return `Ok`.
pub trait RunSrc<'a, T: ColumnValueRef> {
    /// The next canonical run, or `None` at end of input.
    fn try_next_run(&mut self) -> Result<Option<Run<T::Get<'a>>>, PackError>;
}

impl<'a, T: ColumnValueRef, S: RunSrc<'a, T> + ?Sized> RunSrc<'a, T> for &mut S {
    fn try_next_run(&mut self) -> Result<Option<Run<T::Get<'a>>>, PackError> {
        (**self).try_next_run()
    }
}

/// Trait for streaming encoders that build encoded bytes from a sequence of values.
/// `C` is the varint codec the encoder writes with.
pub trait EncoderApi<'a, T: ColumnValueRef, C: crate::Codec = crate::Leb128>: Sized {
    /// Append a single value.
    fn append(&mut self, value: T::Get<'a>);
    fn append_owned(&mut self, value: T);
    /// Append `n` copies of `value`.
    fn append_n(&mut self, value: T::Get<'a>, n: usize);
    fn append_n_owned(&mut self, value: T, n: usize);

    /// Append all values from an iterator.
    fn extend(&mut self, iter: impl IntoIterator<Item = T::Get<'a>>) {
        for value in iter {
            self.append(value);
        }
    }

    /// Number of items appended so far.
    fn len(&self) -> usize;

    /// Returns `true` if no items have been appended.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Set the slab segment budget for [`into_column`](Self::into_column).
    ///
    /// Encoders that support slab rollover (`RleEncoder`, `BoolEncoder`)
    /// use this to cut completed output into slabs as values arrive, so
    /// `into_column` can build the column directly without re-decoding.
    /// Must be called before appending, and panics if `max < 2`, like
    /// [`Column::with_max_segments`](crate::Column::with_max_segments).
    /// The default is a no-op.
    fn max_segments(&mut self, _max: usize) {}

    /// Create an encoder with an explicit slab segment budget already set,
    /// so [`into_column`](Self::into_column) is a direct slab handoff.
    fn with_max_segments(mut self, max: usize) -> Self {
        self.max_segments(max);
        self
    }

    /// Create an encoder with the default slab segment budget
    /// ([`DEFAULT_MAX_SEG`](crate::column::DEFAULT_MAX_SEG)) already set.
    fn with_segments(self) -> Self {
        self.with_max_segments(crate::column::DEFAULT_MAX_SEG)
    }

    /// Build a [`Column`] from the encoder's contents.
    ///
    /// The default round-trips through `save` + `load` (one full decode +
    /// validate pass).  Encoders with slab rollover override this with a
    /// direct slab handoff when [`max_segments`](Self::max_segments) was
    /// set.
    fn into_column<WF, Idx>(self) -> Column<T, C, WF, Idx>
    where
        WF: WeightFn<T, C>,
        Idx: ColumnIndex<WF::Weight>,
    {
        Column::load(&self.save()).unwrap()
    }

    /// Flush and return the encoded bytes. Consumes the encoder.
    fn save(self) -> Vec<u8>;
    /// Flush and append the encoded bytes to `out`. Returns the byte range written.
    fn save_to(self, out: &mut Vec<u8>) -> std::ops::Range<usize>;
    /// Like `save_to` but returns an empty range if the encoded data is empty
    /// or consists entirely of a single run of `value`.
    fn save_to_unless(self, out: &mut Vec<u8>, value: T::Get<'a>) -> std::ops::Range<usize>;
    /// Flush and return a single [`Slab`] with correct len, segments, and tail.
    fn into_slab(self) -> Slab<Self::Tail>;
    /// The tail metadata type for this encoding.
    type Tail: Copy + Clone + std::fmt::Debug + Default;

    /// Encode values from an iterator and return the raw bytes.
    fn encode(iter: impl IntoIterator<Item = T::Get<'a>>) -> Vec<u8>
    where
        Self: Default,
    {
        let mut buf = vec![];
        Self::encode_to(&mut buf, iter);
        buf
    }

    fn encode_to(
        buf: &mut Vec<u8>,
        iter: impl IntoIterator<Item = T::Get<'a>>,
    ) -> std::ops::Range<usize>
    where
        Self: Default,
    {
        let mut enc = Self::default();
        enc.extend(iter);
        enc.save_to(buf)
    }

    fn encode_to_unless(
        buf: &mut Vec<u8>,
        iter: impl IntoIterator<Item = T::Get<'a>>,
        value: T::Get<'a>,
    ) -> std::ops::Range<usize>
    where
        Self: Default,
    {
        let mut enc = Self::default();
        enc.extend(iter);
        enc.save_to_unless(buf, value)
    }

    /// Encode values from an iterator and return a [`Slab`] with correct metadata.
    fn encode_slab(iter: impl IntoIterator<Item = T::Get<'a>>) -> Slab<Self::Tail>
    where
        Self: Default,
    {
        let mut enc = Self::default();
        enc.extend(iter);
        enc.into_slab()
    }
}

/// Trait for decoders that can yield runs of values.
///
/// See [`Run`] for the semantics of each run kind.
pub trait RunDecoder: Iterator {
    /// Returns the next run of values without consuming individual items.
    ///
    /// For repeat runs, returns the remaining count and the repeated value.
    /// For null runs, returns the remaining count and the null representation.
    /// For literal runs, returns count=1 and the next value (consuming it).
    ///
    /// Returns `None` when the iterator is exhausted.
    fn next_run(&mut self) -> Option<Run<Self::Item>>;

    /// Like [`next_run`](Self::next_run) but consumes at most `max` items
    /// from repeat/null runs.  The remaining items stay in the decoder
    /// for subsequent calls. With `max == 0` there is no run to give: it
    /// returns `None` and consumes nothing.
    fn next_run_max(&mut self, max: usize) -> Option<Run<Self::Item>>;

    /// Advance past `n` items in O(runs skipped), decoding no values.
    ///
    /// Stops at the end of the column rather than panicking when it
    /// holds fewer than `n`.
    fn advance_by(&mut self, n: usize) {
        if n > 0 {
            self.nth(n - 1);
        }
    }

    /// Scan forward for `target`, assuming runs are sorted ascending.
    ///
    /// Walks runs (consuming at most `max` items total) until either the
    /// target is found, a run greater than the target is encountered, or
    /// the decoder is exhausted.
    ///
    /// Returns `(skipped, count)` where `skipped` is items consumed before
    /// the match/insertion point and `count` is the length of the matching
    /// run (or `0` if not found).
    fn scan_for(&mut self, target: Self::Item, max: usize) -> (usize, usize)
    where
        Self::Item: Ord,
    {
        use std::cmp::Ordering;
        let mut skipped = 0;
        while let Some(run) = self.next_run_max(max - skipped) {
            match run.value.cmp(&target) {
                Ordering::Equal => return (skipped, run.count),
                Ordering::Greater => return (skipped, 0),
                Ordering::Less => skipped += run.count,
            }
        }
        (skipped, 0)
    }
}

/// Metadata extracted from a validated slab encoding.
///
/// Returned by [`ColumnEncoding::validate_encoding`] and
/// [`Column::validate_encoding`](crate::Column::validate_encoding).
pub struct SlabInfo<T> {
    /// Number of RLE/bool segments in the slab.
    pub segments: usize,
    /// Number of logical items in the slab.
    pub len: usize,
    /// Per-encoding tail metadata (e.g. [`RleTail`](crate::rle::RleTail) for RLE columns).
    pub tail: T,
}
