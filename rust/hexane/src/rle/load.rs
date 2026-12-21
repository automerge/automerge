//! RLE validation and load (deserialize + verify).

use std::num::NonZeroU32;

use crate::encoding::{Bound, Limit, SlabInfo, Unbounded};
use crate::rle::decoder::{RleDecoder, RleSegment};
use crate::rle::{RleTail, Slab};
use crate::ColumnValueRef;
use crate::PackError;
use crate::RleValue;
use crate::{Codec, Leb128};

// ── validate_encoding ────────────────────────────────────────────────────────

/// A run's byte length, as a slab's [`RleTail`] records it: a run of
/// 4 GiB or more has no tail record, so it is not loadable.
fn tail_bytes(bytes: usize) -> Result<u32, PackError> {
    u32::try_from(bytes).map_err(|_| over_4gib())
}

#[cold]
#[inline(never)]
fn over_4gib() -> PackError {
    PackError::InvalidValue("a run must stay under 4 GiB".to_string())
}

pub(crate) fn rle_validate_encoding<T: RleValue, C: Codec>(
    slab: &[u8],
) -> Result<SlabInfo<RleTail>, PackError> {
    let mut decoder = RleDecoder::<T, C>::new(slab);
    let mut len = 0;
    let mut segments = 0;
    let mut tail = RleTail::default();
    // the last run's length, checked against its u32 record at the end
    let mut tail_len: usize = 0;
    let mut prev: Option<RleSegment<'_, T>> = None;
    let mut prev_lit: Option<T::Get<'_>> = None;

    while let Some(segment) = decoder.try_next_segment()? {
        segment
            .validate_after(&prev, prev_lit)
            .map_err(|e| PackError::InvalidValue(e.to_string()))?;

        match segment {
            RleSegment::LitHead { bytes, .. } => {
                prev_lit = None;
                tail_len = bytes;
            }
            RleSegment::Lit { value, bytes } => {
                prev_lit = Some(value);
                prev = Some(segment);
                len = add_len(len, 1)?;
                segments += 1;
                tail.lit_tail = NonZeroU32::new(bytes as u32);
                tail_len += bytes;
            }
            RleSegment::Run { count, bytes, .. } => {
                prev = Some(segment);
                len = add_len(len, count)?;
                segments += 1;
                tail.lit_tail = None;
                tail_len = bytes;
            }
            RleSegment::Null { count, bytes } => {
                prev = Some(segment);
                len = add_len(len, count)?;
                segments += 1;
                tail.lit_tail = None;
                tail_len = bytes;
            }
        }
    }
    tail.bytes = tail_bytes(tail_len)?;
    Ok(SlabInfo {
        segments,
        len,
        tail,
    })
}

/// `len + count`, or an error if the column would be longer than a `usize`
/// can count (the counts come from untrusted bytes).
#[inline(always)]
fn add_len(len: usize, count: usize) -> Result<usize, PackError> {
    len.checked_add(count).ok_or_else(len_overflow)
}

#[cold]
#[inline(never)]
fn len_overflow() -> PackError {
    PackError::InvalidValue("column length overflows usize".to_string())
}

// ── Load iterator ──────────────────────────────────────────────────────────

/// Streaming decode + validate over saved RLE bytes.
///
/// Yields the runs of the input while building the output slabs with
/// the same byte-copy mechanics as the block loader: byte ranges of the
/// input are copied verbatim, with a literal-run header rewrite when a
/// cut lands inside a literal run. The input must be **canonical** —
/// non-canonical structure (mergeable adjacent runs, count-0 runs,
/// count-1 repeats) is a load error, as are value decode errors and
/// nulls in non-nullable columns — so consumers get the "adjacent runs
/// never carry equal values" contract by construction. All methods
/// return `Result` — the bytes are untrusted.
///
/// [`finalize`](Self::finalize) drains whatever the consumer did not pull
/// (validating it) and returns the finished slabs.
pub struct RleLoadIter<'a, T: RleValue, C: Codec = Leb128> {
    decoder: RleDecoder<'a, T, C>,
    input: &'a [u8],
    /// canonical-form validation state: the last value-bearing segment
    /// and the previous literal value within the current literal run —
    /// non-canonical structure (mergeable adjacent runs, count-0 runs,
    /// count-1 repeats) is a load error
    prev: Option<RleSegment<'a, T>>,
    prev_lit: Option<T::Get<'a>>,
    /// values read so far, literal runs counted at their heads; bounds every
    /// slab's `len`
    len: usize,
    cut: CutState,
    target_segments: usize,
    limit: Option<Limit>,
}

/// The slab-cutting state of an in-progress load, identical to the block
/// loader's. One copy of the (subtle) literal-split bookkeeping, shared by
/// the resumable iterator (state in the struct) and `finalize`'s
/// run-to-completion drain (state hoisted into a local).
#[derive(Default)]
struct CutState {
    slabs: Vec<Slab>,
    slab: Slab,
    start: usize,
    last_lit_count: usize,
    lit_count: usize,
    pending_header: usize,
    /// the byte length of the slab's last run so far, recorded in its
    /// `u32` tail when the slab is cut (an error if it is 4 GiB or more)
    tail_len: usize,
}

impl CutState {
    /// Per-segment slab bookkeeping; yields the segment's run, if any.
    /// `#[inline(always)]` so a caller that discards the run compiles down
    /// to the bare bookkeeping. Callers run `validate_after` (which
    /// rejects nulls in non-nullable columns, among other things)
    /// *before* tracking — keeping this infallible lets the discard
    /// path fold completely.
    #[inline(always)]
    fn track<'a, T: RleValue>(
        &mut self,
        segment: RleSegment<'a, T>,
    ) -> Option<crate::Run<T::Get<'a>>> {
        match segment {
            RleSegment::LitHead { count, bytes } => {
                if self.last_lit_count < self.lit_count {
                    self.pending_header = self.lit_count;
                }
                self.tail_len = bytes;
                self.last_lit_count = count;
                self.lit_count = 0;
                None
            }
            RleSegment::Lit { value, bytes } => {
                self.slab.len += 1;
                self.slab.segments += 1;
                self.slab.tail.lit_tail = NonZeroU32::new(bytes as u32);
                self.tail_len += bytes;
                self.lit_count += 1;
                Some(crate::Run { count: 1, value })
            }
            RleSegment::Run {
                count,
                value,
                bytes,
            } => {
                self.slab.len += count;
                self.slab.segments += 1;
                self.slab.tail.lit_tail = None;
                self.tail_len = bytes;
                (count > 0).then_some(crate::Run { count, value })
            }
            RleSegment::Null { count, bytes } => {
                self.slab.len += count;
                self.slab.segments += 1;
                self.slab.tail.lit_tail = None;
                self.tail_len = bytes;
                (count > 0).then_some(crate::Run {
                    count,
                    value: T::get_null(),
                })
            }
        }
    }

    /// Cut a slab at byte position `pos` (the block loader's split,
    /// byte-for-byte).
    fn cut_slab<C: Codec>(&mut self, input: &[u8], pos: usize) -> Result<(), PackError> {
        self.slab.tail.bytes = tail_bytes(self.tail_len)?;
        if !self.slab.copy_from::<C>(
            &input[self.start..pos],
            self.pending_header,
            self.lit_count,
            self.last_lit_count,
        ) {
            return Err(over_4gib());
        }
        self.slabs.push(std::mem::take(&mut self.slab));
        self.tail_len = 0;
        self.pending_header = 0;
        self.last_lit_count = 0;
        self.lit_count = 0;
        self.start = pos;
        Ok(())
    }
}

impl<'a, T: RleValue, C: Codec> RleLoadIter<'a, T, C> {
    /// # Panics
    ///
    /// If `max_segments < 2`: it halves to a zero cut target, which emits
    /// an empty slab.
    pub fn new(data: &'a [u8], max_segments: usize) -> Self {
        assert!(max_segments >= 2, "max_segments must be at least 2");
        Self {
            decoder: RleDecoder::new(data),
            input: data,
            prev: None,
            prev_lit: None,
            len: 0,
            cut: CutState::default(),
            target_segments: max_segments / 2,
            limit: None,
        }
    }

    /// Like [`new`](Self::new), for the column of exactly `n` items at the
    /// front of `data`.
    pub fn new_exactly_n(data: &'a [u8], n: usize, max_segments: usize) -> Self {
        Self {
            limit: Some(Limit::new(n)),
            ..Self::new(data, max_segments)
        }
    }

    /// The next canonical run, or `None` at end of input. Non-canonical
    /// structure — anything a canonical encoder would have merged or
    /// never emitted — is a load error (`validate_after`), so the run
    /// stream keeps the "adjacent runs never carry equal values" contract
    /// by construction, and every run is exactly one wire segment.
    #[inline]
    pub fn try_next_run(&mut self) -> Result<Option<crate::Run<T::Get<'a>>>, PackError> {
        match self.limit {
            None => self.next_run_within(&mut Unbounded),
            Some(mut limit) => {
                let run = self.next_run_within(&mut limit);
                self.limit = Some(limit);
                run
            }
        }
    }

    #[inline(always)]
    fn next_run_within<B: Bound>(
        &mut self,
        bound: &mut B,
    ) -> Result<Option<crate::Run<T::Get<'a>>>, PackError> {
        loop {
            if bound.done() {
                return Ok(None);
            }
            let Some(segment) = self.decoder.try_next_segment()? else {
                bound.at_end()?;
                return Ok(None);
            };
            segment
                .validate_after(&self.prev, self.prev_lit)
                .map_err(|e| PackError::InvalidValue(e.to_string()))?;
            // a literal run's values are counted at its head
            match segment {
                RleSegment::LitHead { count, .. } => {
                    bound.fits(count)?;
                    self.len = add_len(self.len, count)?;
                    self.prev_lit = None
                }
                RleSegment::Lit { value, .. } => {
                    bound.take(1)?;
                    self.prev_lit = Some(value);
                    self.prev = Some(segment);
                }
                RleSegment::Run { count, .. } | RleSegment::Null { count, .. } => {
                    bound.take(count)?;
                    self.len = add_len(self.len, count)?;
                    self.prev = Some(segment)
                }
            }
            let out = self.cut.track::<T>(segment);
            if self.cut.slab.segments == self.target_segments {
                self.cut.cut_slab::<C>(self.input, self.decoder.pos())?;
            }
            if let Some(run) = out {
                return Ok(Some(run));
            }
        }
    }

    /// Drain and validate whatever the consumer did not pull, flush the
    /// final slab, and return the finished slabs and the bytes read.
    pub fn finalize_counted(self) -> Result<(Vec<Slab>, usize), PackError> {
        match self.limit {
            None => self.drain(Unbounded),
            Some(limit) => self.drain(limit),
        }
    }

    fn drain<B: Bound>(self, mut bound: B) -> Result<(Vec<Slab>, usize), PackError> {
        // hoist the cutting state into a local so the drain loop keeps it
        // in registers; `track` inlines to bare bookkeeping when its run
        // is discarded
        let mut cut = self.cut;
        let target_segments = self.target_segments;
        let input = self.input;
        let mut decoder = self.decoder;
        let mut prev = self.prev;
        let mut prev_lit = self.prev_lit;
        let mut len = self.len;

        while !bound.done() {
            let Some(segment) = decoder.try_next_segment()? else {
                bound.at_end()?;
                break;
            };
            segment
                .validate_after(&prev, prev_lit)
                .map_err(|e| PackError::InvalidValue(e.to_string()))?;
            match segment {
                RleSegment::LitHead { count, .. } => {
                    bound.fits(count)?;
                    len = add_len(len, count)?;
                    prev_lit = None
                }
                RleSegment::Lit { value, .. } => {
                    bound.take(1)?;
                    prev_lit = Some(value);
                    prev = Some(segment);
                }
                RleSegment::Run { count, .. } | RleSegment::Null { count, .. } => {
                    bound.take(count)?;
                    len = add_len(len, count)?;
                    prev = Some(segment)
                }
            }
            let _ = cut.track::<T>(segment);
            if cut.slab.segments == target_segments {
                cut.cut_slab::<C>(input, decoder.pos())?;
            }
        }
        if cut.slab.segments > 0 {
            cut.cut_slab::<C>(input, decoder.pos())?;
        }
        Ok((cut.slabs, decoder.pos()))
    }

    pub fn finalize(self) -> Result<Vec<Slab>, PackError> {
        Ok(self.finalize_counted()?.0)
    }
}

impl<'a, T, C> crate::encoding::LoadIterApi<'a, T> for RleLoadIter<'a, T, C>
where
    C: Codec,
    T: RleValue + ColumnValueRef<Encoding<C> = crate::rle::RleEncoding<T, C>>,
{
    type Tail = crate::rle::RleTail;

    fn try_next_run(&mut self) -> Result<Option<crate::Run<T::Get<'a>>>, PackError> {
        RleLoadIter::try_next_run(self)
    }

    fn slabs_completed(&self) -> usize {
        self.cut.slabs.len()
    }

    fn completed_slab_len(&self, i: usize) -> usize {
        self.cut.slabs[i].len
    }

    fn finalize_counted(self) -> Result<(Vec<Slab>, usize), PackError> {
        RleLoadIter::finalize_counted(self)
    }
}

impl Slab {
    /// Returns false if the slab's last run grows to 4 GiB or more,
    /// which its tail record can't hold.
    #[must_use]
    fn copy_from<C: Codec>(
        &mut self,
        input: &[u8],
        pending_header: usize,
        lit_count: usize,
        last_lit_count: usize,
    ) -> bool {
        if pending_header > 0 {
            // we split a lit run but it terminated
            let hdr = C::encode_signed(-(pending_header as i64));
            self.data.extend_from_slice(hdr.as_bytes());
        } else if lit_count > last_lit_count && last_lit_count == 0 {
            // we split a lit run and its ongoing
            let hdr = C::encode_signed(-(lit_count as i64));
            if self.tail.lit_tail.is_some() {
                // header and tail
                match self.tail.bytes.checked_add(hdr.len() as u32) {
                    Some(b) => self.tail.bytes = b,
                    None => return false,
                }
            }
            self.data.extend_from_slice(hdr.as_bytes());
        }
        self.data.extend_from_slice(input);
        if lit_count < last_lit_count {
            let header_pos = self.data.len() - self.tail.bytes as usize;
            let delta = C::rewrite_lit_header(&mut self.data, header_pos, lit_count);
            match u32::try_from(self.tail.bytes as i64 + delta) {
                Ok(b) => self.tail.bytes = b,
                Err(_) => return false,
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use crate::rle::state::{RleCow, RleState};
    use crate::rle::*;
    use crate::rle::{RleDecoder, RleEncoding};

    // A slab records its last run's byte length in a `u32`, and loading
    // truncated a run of 4 GiB or more to fit.

    #[cfg(target_pointer_width = "64")]
    #[derive(Clone, Debug)]
    enum Seg {
        Run(usize),
        Null(usize),
        /// a header's bytes, then each value's
        Lit(usize, Vec<usize>),
    }

    #[cfg(target_pointer_width = "64")]
    proptest::proptest! {
        /// A slab cut after complete runs records its last run's byte
        /// length (a literal's header and values), and is an error when
        /// that's 4 GiB or more. Longer runs before the last load.
        #[test]
        fn a_slab_records_its_last_run(
            segs in proptest::collection::vec(
                {
                    use proptest::strategy::Strategy;
                    let bytes = proptest::sample::select(vec![
                        1usize, 2, 1 << 31, u32::MAX as usize, 1 << 32,
                    ]);
                    proptest::prop_oneof![
                        bytes.clone().prop_map(Seg::Run),
                        bytes.clone().prop_map(Seg::Null),
                        (1usize..3, proptest::collection::vec(bytes, 1..4))
                            .prop_map(|(h, v)| Seg::Lit(h, v)),
                    ]
                },
                1..5,
            ),
        ) {
            use crate::rle::decoder::RleSegment;
            use proptest::prop_assert_eq;
            let mut cut = super::CutState::default();
            let mut last = 0usize;
            let mut lit_tail = None;
            for seg in &segs {
                match seg {
                    Seg::Run(bytes) => {
                        let _ = cut.track::<Option<u64>>(RleSegment::Run {
                            count: 2,
                            value: Some(1),
                            bytes: *bytes,
                        });
                        (last, lit_tail) = (*bytes, None);
                    }
                    Seg::Null(bytes) => {
                        let _ = cut.track::<Option<u64>>(RleSegment::Null { count: 2, bytes: *bytes });
                        (last, lit_tail) = (*bytes, None);
                    }
                    Seg::Lit(head, values) => {
                        let _ = cut.track::<Option<u64>>(RleSegment::LitHead {
                            count: values.len(),
                            bytes: *head,
                        });
                        for &bytes in values {
                            let _ = cut.track::<Option<u64>>(RleSegment::Lit { value: Some(1), bytes });
                        }
                        last = head + values.iter().sum::<usize>();
                        lit_tail = values.last().map(|&b| b as u32);
                    }
                }
            }
            let got = cut.cut_slab::<Leb128>(&[], 0).map(|()| cut.slabs[0].tail);
            let want = u32::try_from(last).map(|bytes| RleTail {
                bytes,
                lit_tail: lit_tail.and_then(std::num::NonZeroU32::new),
            });
            prop_assert_eq!(got.ok(), want.ok(), "{:?}", segs);
        }
    }

    use crate::{Codec as _, Leb128};
    use crate::{Column, ColumnValueRef};

    fn check_validate2<T: RleValue + ColumnValueRef<Encoding<Leb128> = RleEncoding<T>>>(
        data: &[u8],
    ) {
        let v1 = rle_validate_encoding::<T, Leb128>(data).unwrap();
        let v2 = rle_validate_encoding::<T, Leb128>(data).unwrap();
        assert_eq!(v1.len, v2.len, "len mismatch");
        assert_eq!(v1.segments, v2.segments, "segments mismatch");
        assert_eq!(
            v1.tail, v2.tail,
            "tail mismatch: v1={:?} v2={:?}",
            v1.tail, v2.tail
        );
    }

    #[test]
    fn validate_matches_u64() {
        // Various patterns: repeats, literals, mixed
        for vals in &[
            vec![1u64, 1, 1, 2, 3, 3, 4, 5, 6, 6, 6],
            vec![1, 2, 3, 4, 5], // all literal
            vec![7, 7, 7, 7, 7], // all repeat
            vec![1],             // single
            vec![],              // empty
        ] {
            let col = Column::<u64>::from_values(vals.clone());
            for slab in &col.slabs {
                check_validate2::<u64>(&slab.data);
            }
        }
    }

    #[test]
    fn validate_matches_nullable() {
        let vals: Vec<Option<u64>> = vec![Some(1), None, None, Some(2), Some(2), None];
        let col = Column::<Option<u64>>::from_values(vals);
        for slab in &col.slabs {
            check_validate2::<Option<u64>>(&slab.data);
        }
    }

    // ── validate2 error case tests ──────────────────────────────────────

    /// Helper: hand-build raw RLE bytes.
    fn rle_bytes(runs: &[(&str, &[u8])]) -> Vec<u8> {
        let mut out = Vec::new();
        for &(kind, data) in runs {
            match kind {
                "repeat" => {
                    // data = [count_byte, value_bytes...]
                    out.extend_from_slice(data);
                }
                "lit" => {
                    // data = [neg_count_byte, value_bytes...]
                    out.extend_from_slice(data);
                }
                "null" => {
                    // data = [0x00, unsigned_count_bytes...]
                    out.extend_from_slice(data);
                }
                _ => panic!("unknown kind"),
            }
        }
        out
    }

    #[test]
    fn validate_repeat_count_less_than_2() {
        // Repeat with count=1: signed(1) = 0x01, then a u64 value (0x05)
        let data = rle_bytes(&[("repeat", &[0x01, 0x05])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_null_count_zero() {
        // Null with count=0: signed(0)=0x00, unsigned(0)=0x00
        let data = rle_bytes(&[("null", &[0x00, 0x00])]);
        assert!(rle_validate_encoding::<Option<u64>, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_null_in_non_nullable() {
        // Null run in a u64 column: signed(0)=0x00, unsigned(1)=0x01
        let data = rle_bytes(&[("null", &[0x00, 0x01])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_empty_literal() {
        // Literal with count=0: signed(0) is actually null marker, so
        // use signed(-0) which doesn't exist. Actually count=0 literal
        // means signed(0) which is null. We can't encode an empty literal
        // in valid LEB128. Skip — the decoder won't produce LitHead{count:0}
        // from valid data.
    }

    #[test]
    fn validate_consecutive_equal_in_literal() {
        // Literal [-2] with two identical values: signed(-2)=0x7e, then 0x05, 0x05
        let data = rle_bytes(&[("lit", &[0x7e, 0x05, 0x05])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_adjacent_literals() {
        // Two separate literal runs: [-1, v1] then [-1, v2]
        let data = rle_bytes(&[("lit", &[0x7f, 0x01]), ("lit", &[0x7f, 0x02])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_adjacent_nulls() {
        // Two null runs: [0, 1] [0, 1]
        let data = rle_bytes(&[("null", &[0x00, 0x01]), ("null", &[0x00, 0x01])]);
        assert!(rle_validate_encoding::<Option<u64>, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_adjacent_repeats_same_value() {
        // Two repeat runs with same value: [2, 5] [2, 5]
        let data = rle_bytes(&[("repeat", &[0x02, 0x05]), ("repeat", &[0x02, 0x05])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_adjacent_repeats_different_value_ok() {
        // Two repeat runs with different values: [2, 5] [2, 7] — should be OK
        let data = rle_bytes(&[("repeat", &[0x02, 0x05]), ("repeat", &[0x02, 0x07])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_ok());
    }

    #[test]
    fn validate_boundary_repeat_then_literal_same_value() {
        // Repeat [2, 5] then literal [-1, 5] — last repeat value == first lit value
        let data = rle_bytes(&[("repeat", &[0x02, 0x05]), ("lit", &[0x7f, 0x05])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_boundary_literal_then_repeat_same_value() {
        // Literal [-1, 5] then repeat [2, 5] — last lit value == repeat value
        let data = rle_bytes(&[("lit", &[0x7f, 0x05]), ("repeat", &[0x02, 0x05])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_err());
    }

    #[test]
    fn validate_boundary_different_values_ok() {
        // Literal [-1, 3] then repeat [2, 5] — different values, should be OK
        let data = rle_bytes(&[("lit", &[0x7f, 0x03]), ("repeat", &[0x02, 0x05])]);
        assert!(rle_validate_encoding::<u64, Leb128>(&data).is_ok());
    }

    #[test]
    fn validate_boundary_repeat_then_literal_same_value_string() {
        // Build: Run(2, "aaa") then Lit ["aaa", "bbb"]
        // This must be rejected — "aaa" at boundary.
        let mut buf = Vec::new();
        let mut state = RleState::<String, &str>::empty();
        // Force a repeat of "aaa" × 2
        state.append(&mut buf, RleCow::Ref("aaa"));
        state.append(&mut buf, RleCow::Ref("aaa"));
        state.flush(&mut buf);
        // Now manually append a literal starting with "aaa"
        buf.extend(Leb128::encode_signed(-2));
        // "aaa" = leb(3) + b"aaa"
        buf.push(3);
        buf.extend_from_slice(b"aaa");
        buf.push(3);
        buf.extend_from_slice(b"bbb");

        assert!(rle_validate_encoding::<String, Leb128>(&buf).is_err());
    }

    #[test]
    fn validate_load_rejects_null_in_non_nullable() {
        // Null run in a u64 column
        let data = rle_bytes(&[("null", &[0x00, 0x01])]);
        assert!(RleLoadIter::<u64>::new(&data, 16).finalize().is_err());
    }

    #[test]
    fn validate_load_empty_input() {
        let result = RleLoadIter::<u64>::new(&[], 16).finalize().unwrap();
        assert!(result.is_empty());
    }

    // ── Load: literal run split across slab boundary ────────────────────

    fn load_roundtrip<T: RleValue + ColumnValueRef<Encoding<Leb128> = RleEncoding<T>>>(
        vals: Vec<T>,
        max_segments: usize,
    ) where
        for<'a> T::Get<'a>: std::fmt::Debug,
    {
        let col = Column::<T>::from_values(vals.clone());
        let saved = col.save();
        let slabs = RleLoadIter::<T>::new(&saved, max_segments)
            .finalize()
            .unwrap();

        // Every slab must be well-formed with correct tail.
        let mut total_len = 0;
        for (i, slab) in slabs.iter().enumerate() {
            assert!(slab.len > 0, "slab {i} is empty");
            let info = rle_validate_encoding::<T, Leb128>(&slab.data)
                .unwrap_or_else(|e| panic!("slab {i} encoding invalid: {e}"));
            assert_eq!(slab.len, info.len, "slab {i}: len mismatch");
            assert_eq!(slab.segments, info.segments, "slab {i}: segments mismatch");
            assert_eq!(slab.tail, info.tail, "slab {i}: tail mismatch");
            total_len += slab.len;
        }

        // Total items must match original.
        assert_eq!(
            total_len,
            col.len(),
            "total len mismatch: loaded={total_len} original={}",
            col.len()
        );

        // Concatenated values must match original.
        let mut loaded_vals = vec![];
        for slab in &slabs {
            let decoder = RleDecoder::<T>::new(&slab.data);
            loaded_vals.extend(decoder);
        }
        let orig_vals: Vec<_> = col.iter().collect();
        assert_eq!(loaded_vals, orig_vals, "value mismatch after load");
    }

    #[test]
    fn load_split_long_literal_run() {
        // A long literal run (all unique values) that must be split across slabs.
        let vals: Vec<u64> = (0..100).collect();
        load_roundtrip(vals, 4);
    }

    #[test]
    fn load_split_literal_at_various_segments() {
        // Test with different max_segments to hit different split points.
        let vals: Vec<u64> = (0..50).collect();
        for max_seg in [2, 3, 4, 6, 8, 16] {
            load_roundtrip(vals.clone(), max_seg);
        }
    }

    #[test]
    fn load_split_mixed_literal_and_repeat() {
        // Literal runs interspersed with repeats — split should handle
        // mid-literal and mid-repeat boundaries.
        let mut vals = vec![];
        for i in 0..20u64 {
            vals.push(i); // literal
            for _ in 0..3 {
                vals.push(i + 100); // repeat of 3
            }
        }
        load_roundtrip(vals, 4);
    }

    #[test]
    fn load_split_nullable_with_nulls() {
        // Nullable column with null runs interspersed.
        let vals: Vec<Option<u64>> = (0..60)
            .map(|i| if i % 5 == 0 { None } else { Some(i) })
            .collect();
        load_roundtrip(vals, 4);
    }

    #[test]
    fn load_split_string_literal() {
        // String columns have variable-length values, testing header rewrite.
        let vals: Vec<String> = (0..40).map(|i| format!("item_{i:04}")).collect();
        load_roundtrip(vals, 4);
    }

    #[test]
    fn load_split_string_mixed() {
        // Strings with repeats and literals.
        let mut vals: Vec<String> = vec![];
        for i in 0..15 {
            vals.push(format!("unique_{i}"));
            for _ in 0..3 {
                vals.push("repeated".into());
            }
        }
        load_roundtrip(vals, 6);
    }

    #[test]
    fn load_split_then_save_roundtrip() {
        // Load with small slabs, reassemble into a column, save, and verify
        // the saved bytes match the original.
        let vals: Vec<u64> = (0..200).map(|i| i % 13).collect();
        let col = Column::<u64>::from_values(vals.clone());
        let saved = col.save();
        let loaded = Column::<u64>::load(&saved).unwrap();
        assert_eq!(loaded.to_vec(), col.to_vec());
        // Re-save and compare
        let resaved = loaded.save();
        let reloaded = Column::<u64>::load(&resaved).unwrap();
        assert_eq!(reloaded.to_vec(), col.to_vec());
    }

    /// The length of the column `bytes` load as, pulling up to `pulled`
    /// runs through `try_next_run` and leaving the rest to `finalize`.
    fn load_pulling<T: ColumnValueRef>(
        bytes: &[u8],
        pulled: usize,
    ) -> Result<usize, crate::PackError> {
        let mut it = Column::<T>::load_iter(bytes, crate::LoadOpts::new());
        for _ in 0..pulled {
            if it.try_next_run()?.is_none() {
                break;
            }
        }
        Ok(it.finalize()?.len())
    }

    // Run counts come from untrusted bytes, and the loader added them up
    // unchecked: counts summing past `usize::MAX` panicked in debug
    // builds, and in release builds loaded a column whose length had
    // wrapped. A literal header of `i64::MIN` overflowed its negation, a
    // panic in debug builds.

    proptest::proptest! {
        /// Runs of a few values up to `i64::MAX` long (`u64::MAX` for a
        /// null run) load, through every path, exactly when their total
        /// fits a `usize`, and then as a column of that length. A literal
        /// run longer than its data, even with a header of `i64::MIN`, is
        /// an error.
        #[test]
        fn rle_load_rejects_a_length_past_usize(
            runs in proptest::collection::vec(
                (
                    proptest::sample::select(vec![2u64, 3, 1 << 62, i64::MAX as u64, u64::MAX]),
                    proptest::prelude::any::<bool>(),
                ),
                1..5,
            ),
            pulled in 0usize..6,
        ) {
            use proptest::prop_assert_eq;
            let fits = |total: u128| usize::try_from(total).ok();
            // repeat runs only, of distinct values
            let mut bytes = vec![];
            let mut total = 0u128;
            for (i, &(count, _)) in runs.iter().enumerate() {
                let count = count.min(i64::MAX as u64);
                bytes.extend_from_slice(&Leb128::encode_signed(count as i64));
                bytes.extend_from_slice(&Leb128::encode_unsigned(i as u64 + 1));
                total += count as u128;
            }
            let want = fits(total);
            prop_assert_eq!(Column::<u64>::load(&bytes).ok().map(|c| c.len()), want);
            prop_assert_eq!(load_pulling::<u64>(&bytes, pulled).ok(), want);
            prop_assert_eq!(load_pulling::<Option<u64>>(&bytes, pulled).ok(), want);
            prop_assert_eq!(rle_validate_encoding::<u64, Leb128>(&bytes).is_ok(), want.is_some());
            if want.is_none() {
                proptest::prop_assert!(crate::DeltaColumn::<u64>::load(&bytes).is_err());
            }

            // with null runs, never two in a row
            let mut bytes = vec![];
            let mut total = 0u128;
            let mut was_null = false;
            for (i, &(count, null)) in runs.iter().enumerate() {
                let null = null && !was_null;
                if null {
                    bytes.push(0);
                    bytes.extend_from_slice(&Leb128::encode_unsigned(count));
                    total += count as u128;
                } else {
                    let count = count.min(i64::MAX as u64);
                    bytes.extend_from_slice(&Leb128::encode_signed(count as i64));
                    bytes.extend_from_slice(&Leb128::encode_unsigned(i as u64 + 1));
                    total += count as u128;
                }
                was_null = null;
            }
            let want = fits(total);
            prop_assert_eq!(load_pulling::<Option<u64>>(&bytes, pulled).ok(), want);
            prop_assert_eq!(
                rle_validate_encoding::<Option<u64>, Leb128>(&bytes).is_ok(),
                want.is_some()
            );

            // with literal runs, never two in a row: a short one with its
            // values, a long one (`u64::MAX` is a header of `i64::MIN`)
            // running out of data
            let mut bytes = vec![];
            let mut total = 0u128;
            let mut truncated = false;
            let mut was_literal = false;
            let mut value = 0u64;
            for &(count, literal) in &runs {
                let literal = literal && !was_literal;
                if literal {
                    let header = if count == u64::MAX { i64::MIN } else { -(count as i64) };
                    bytes.extend_from_slice(&Leb128::encode_signed(header));
                    for _ in 0..count.min(3) {
                        value += 1;
                        bytes.extend_from_slice(&Leb128::encode_unsigned(value));
                    }
                    truncated |= count > 3;
                    total += count as u128;
                } else {
                    let count = count.min(i64::MAX as u64);
                    value += 1;
                    bytes.extend_from_slice(&Leb128::encode_signed(count as i64));
                    bytes.extend_from_slice(&Leb128::encode_unsigned(value));
                    total += count as u128;
                }
                was_literal = literal;
            }
            let want = if truncated { None } else { fits(total) };
            prop_assert_eq!(Column::<u64>::load(&bytes).ok().map(|c| c.len()), want);
            prop_assert_eq!(load_pulling::<u64>(&bytes, pulled).ok(), want);
            prop_assert_eq!(load_pulling::<Option<u64>>(&bytes, pulled).ok(), want);
            prop_assert_eq!(rle_validate_encoding::<u64, Leb128>(&bytes).is_ok(), want.is_some());

        }
    }
}
