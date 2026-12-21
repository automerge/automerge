//! Streaming decoder for delta-encoded column bytes.
//!
//! Counterpart to [`DeltaEncoder`](crate::delta::DeltaEncoder).  Reads raw
//! `Option<i64>` deltas from a byte slice and accumulates them into
//! realised `T` values, without allocating a [`DeltaColumn`](crate::delta::DeltaColumn) or its
//! slab/B-tree index.  Use this when a single linear pass is all you
//! need — `DeltaColumn::load` + [`DeltaIter`](crate::delta::DeltaIter) is the
//! heavier alternative for when you also want random access.

use std::fmt::Debug;
use std::marker::PhantomData;

use crate::delta::DeltaValue;
use crate::{Codec, Leb128};

/// Streaming decoder over delta-encoded column bytes.  See module docs.
///
/// `next()` is O(1) per item.  There is no `nth` fast path because this
/// decoder doesn't have an index to consult — for skipping, build a
/// [`DeltaColumn`](crate::delta::DeltaColumn) instead.
#[derive(Clone)]
pub struct DeltaDecoder<'a, T: DeltaValue, C: Codec = Leb128> {
    inner: crate::Decoder<'a, T::Inner, C>,
    running: i64,
    _phantom: PhantomData<fn() -> T>,
}

impl<'a, T: DeltaValue, C: Codec> DeltaDecoder<'a, T, C> {
    /// Construct a decoder over delta-encoded column `data`, which must be
    /// a valid encoding whose values lie in `T`'s domain, as an encoder or
    /// [`DeltaColumn::save`](crate::DeltaColumn::save) writes: on other
    /// bytes the decoder may panic or yield nonsense. For bytes from
    /// outside the program, use [`try_new`](Self::try_new).
    pub fn new(data: &'a [u8]) -> Self {
        Self {
            inner: crate::decoder_in::<T::Inner, C>(data),
            running: 0,
            _phantom: PhantomData,
        }
    }

    /// Like [`new`](Self::new), but first checks that `data` is a valid
    /// encoding of deltas whose running sums all lie in `T`'s domain:
    /// on any other bytes, the error, rather than a decoder that could
    /// panic on them.
    ///
    /// It may accept values spanning 2^63 or more, which
    /// [`DeltaColumn::load`](crate::DeltaColumn::load) rejects (see
    /// [`DeltaValue`]): a column's index can't hold
    /// them, but a decoder has none and yields each value as written.
    pub fn try_new(data: &'a [u8]) -> Result<Self, crate::PackError> {
        use crate::delta::DeltaInner;
        use crate::encoding::{ColumnEncoding, RunDecoder};
        <<T::Inner as crate::ColumnValueRef>::Encoding<C> as ColumnEncoding>::validate_encoding(
            data,
        )?;
        let in_domain = |v: i64| T::MIN_I64 <= v && v <= T::MAX_I64;
        let mut runs = crate::decoder_in::<T::Inner, C>(data);
        let mut running = 0i64;
        while let Some(run) = runs.next_run() {
            let Some(d) = T::Inner::to_opt(run.value) else {
                continue;
            };
            // a run's values lie between its first and its last
            let first = running.checked_add(d);
            let last = i64::try_from(run.count)
                .ok()
                .and_then(|n| d.checked_mul(n))
                .and_then(|step| running.checked_add(step));
            match (first, last) {
                (Some(f), Some(l)) if in_domain(f) && in_domain(l) => running = l,
                _ => {
                    return Err(crate::PackError::InvalidValue(
                        "delta value out of domain".into(),
                    ))
                }
            }
        }
        Ok(Self::new(data))
    }

    /// Consume the next run of *raw deltas* (at most `max` items),
    /// folding them into the running sum. `value` is the shared delta:
    /// `Some(0)` means the realized value repeats for the whole run,
    /// `None` is a null run, and literal (varying) deltas come out one
    /// item at a time.
    pub fn next_delta_run_max(&mut self, max: usize) -> Option<crate::Run<Option<i64>>> {
        use crate::delta::DeltaInner;
        use crate::encoding::RunDecoder;
        let run = self.inner.next_run_max(max)?;
        let value = T::Inner::to_opt(run.value);
        if let Some(d) = value {
            self.running = self.running.wrapping_add(d.wrapping_mul(run.count as i64));
        }
        Some(crate::Run {
            count: run.count,
            value,
        })
    }

    /// Advance past `n` items in O(runs), leaving the running sum where
    /// item `n` starts. Stops at the end of the column.
    pub fn advance_by(&mut self, n: usize) {
        if n > 0 {
            self.nth(n - 1);
        }
    }
}

impl<T: DeltaValue, C: Codec> Iterator for DeltaDecoder<'_, T, C> {
    type Item = T;

    #[inline]
    fn next(&mut self) -> Option<T> {
        use crate::delta::DeltaInner;
        match T::Inner::to_opt(self.inner.next()?) {
            None => Some(T::null_value()),
            Some(d) => {
                self.running = self.running.wrapping_add(d);
                Some(T::from_i64(self.running))
            }
        }
    }

    fn nth(&mut self, n: usize) -> Option<T> {
        let mut left = n;
        while left > 0 {
            left -= self.next_delta_run_max(left)?.count;
        }
        self.next()
    }
}

impl<T: DeltaValue, C: Codec> Debug for DeltaDecoder<'_, T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaDecoder")
            .field("running", &self.running)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use crate::delta::DeltaDecoder;
    use crate::delta::DeltaValue;
    use crate::DeltaColumn;

    /// Round-trip parity: bytes saved by `DeltaColumn::save` should
    /// decode to the same sequence via `DeltaDecoder` as via
    /// `DeltaColumn::load(...).iter()`.
    fn parity<T>(values: Vec<T>)
    where
        T: DeltaValue + PartialEq + std::fmt::Debug,
    {
        let col = DeltaColumn::<T>::from_values(values.clone());
        let bytes = col.save();
        let via_iter: Vec<T> = DeltaColumn::<T>::load(&bytes).unwrap().iter().collect();
        let via_decoder: Vec<T> = DeltaDecoder::<T>::new(&bytes).collect();
        assert_eq!(via_decoder, via_iter, "decoder vs DeltaIter mismatch");
        assert_eq!(via_decoder, values, "decoder vs source mismatch");
    }

    #[test]
    fn empty() {
        parity::<u64>(vec![]);
    }

    #[test]
    fn monotonic() {
        parity::<u64>(vec![10, 20, 30, 40]);
    }

    #[test]
    fn non_monotonic_signed() {
        parity::<i64>(vec![5, 3, 8, 2, 10, -100, 0]);
    }

    #[test]
    fn unsigned_non_monotonic() {
        parity::<u64>(vec![100, 50, 200, 10]);
    }

    #[test]
    fn many_runs() {
        let mut v: Vec<u64> = Vec::with_capacity(10_000);
        let mut x = 0u64;
        for i in 0..10_000 {
            // Mix of constant strides + jumps to exercise multi-slab.
            x = x.wrapping_add(if i % 17 == 0 { 1000 } else { 1 });
            v.push(x);
        }
        parity::<u64>(v);
    }
}
