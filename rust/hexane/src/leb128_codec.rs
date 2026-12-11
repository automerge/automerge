//! Canonical LEB128 decoding.
//!
//! Unsigned and signed LEB128 as hexane writes them, with decoders that
//! accept only *canonical* encodings: the shortest one for each value.
//! LEB128 itself admits redundant forms (`0x80 0x00` also spells 0), and a
//! decoder that accepted them would let two byte strings stand for one
//! column, so re-encoding loaded data would not reproduce its bytes.
//!
//! With the `verus` feature, [`decode`] and [`decode_signed`] are proved to
//! succeed exactly when the input starts with the encoding of some `u64` /
//! `i64`, returning that value and its length; every other input is an
//! error. The format is `crate::spec::model::leb128`, and that an encoding
//! is unique is `crate::spec::property::leb128`.

#[cfg(feature = "verus")]
#[allow(unused_imports)]
use vstd::prelude::*;

#[cfg(all(feature = "verus", verus_only))]
#[allow(unused_imports)]
use crate::spec::{exec::leb128::*, lemma::leb128::*, model::leb128::*, property::leb128::*};

/// Why a byte string does not start with a canonical LEB128 value.
#[cfg_attr(feature = "verus", verus_verify)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// The input ends inside an encoding.
    Truncated,
    /// The encoding has a redundant final byte.
    Overlong,
    /// The value does not fit in 64 bits.
    Overflow,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            DecodeError::Truncated => "truncated LEB128 value",
            DecodeError::Overlong => "overlong (non-canonical) LEB128 value",
            DecodeError::Overflow => "LEB128 value does not fit in 64 bits",
        })
    }
}

impl std::error::Error for DecodeError {}

/// Decodes a canonical unsigned LEB128 value from the front of `buf`,
/// returning `(value, bytes_consumed)`. A value below 128, one byte, is
/// read inline; longer ones by [`decode_long`].
#[inline(always)]
#[cfg_attr(feature = "verus", verus_spec(r =>
    ensures decode_ok(buf@, r),
))]
pub(crate) fn decode(buf: &[u8]) -> Result<(u64, usize), DecodeError> {
    #[allow(clippy::len_zero)] // Verus has no specification of `is_empty`
    if buf.len() > 0 && buf[0] < 0x80 {
        proof! { lemma_one_byte(buf@); }
        return Ok((buf[0] as u64, 1));
    }
    decode_long(buf)
}

/// [`decode`], for any value.
#[cold]
#[inline(never)]
#[cfg_attr(verus_only, verifier::spinoff_prover)]
#[cfg_attr(feature = "verus", verus_spec(r =>
    ensures decode_ok(buf@, r),
))]
fn decode_long(buf: &[u8]) -> Result<(u64, usize), DecodeError> {
    let mut result: u64 = 0;
    let mut i: usize = 0;
    proof! { lemma_shift(0); }
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= 9,
            continued(buf@, i as int),
            result as nat == groups(buf@.subrange(0, i as int)),
            result < (1u64 << (7 * i) as u64),
        decreases 10 - i,
    ))]
    loop {
        proof! { lemma_shift(i as u64); }
        if i == buf.len() {
            proof! { lemma_truncated(buf@); }
            return Err(DecodeError::Truncated);
        }
        let b = buf[i];
        if i == 9 {
            // Only bit 63 is left, so the last byte must be exactly 1.
            if b != 1 {
                proof! { lemma_tenth_not_one(buf@); }
                return Err(if b == 0 {
                    DecodeError::Overlong
                } else {
                    DecodeError::Overflow
                });
            }
            proof! { lemma_tenth_one(buf@, result); }
            return Ok((result | 1u64 << 63u64, 10));
        }
        let shift = (7 * i) as u64;
        proof! {
            lemma_next_group(buf@, i as int);
            lemma_accumulate(result, b, shift);
            lemma_shift((i + 1) as u64);
        }
        result |= ((b & 0x7f) as u64) << shift;
        if b < 0x80 {
            if b == 0 && i > 0 {
                proof! { lemma_overlong(buf@, i as int); }
                return Err(DecodeError::Overlong);
            }
            proof! { lemma_shape_encode(buf@.subrange(0, i + 1)); }
            return Ok((result, i + 1));
        }
        i += 1;
    }
}

/// Decodes a canonical signed LEB128 value from the front of `buf`,
/// returning `(value, bytes_consumed)`. A value in `-64..64`, one byte, is
/// read inline; longer ones by [`decode_signed_long`].
#[inline(always)]
#[cfg_attr(feature = "verus", verus_spec(r =>
    ensures decode_signed_ok(buf@, r),
))]
pub(crate) fn decode_signed(buf: &[u8]) -> Result<(i64, usize), DecodeError> {
    #[allow(clippy::len_zero)] // Verus has no specification of `is_empty`
    if buf.len() > 0 && buf[0] < 0x80 {
        let b = buf[0];
        proof! { lemma_one_byte(buf@); }
        return Ok((if b >= 0x40 { b as i64 - 128 } else { b as i64 }, 1));
    }
    decode_signed_long(buf)
}

/// [`decode_signed`], for any value.
#[cold]
#[inline(never)]
#[cfg_attr(verus_only, verifier::spinoff_prover)]
#[cfg_attr(feature = "verus", verus_spec(r =>
    ensures decode_signed_ok(buf@, r),
))]
fn decode_signed_long(buf: &[u8]) -> Result<(i64, usize), DecodeError> {
    let mut result: u64 = 0;
    let mut i: usize = 0;
    // the previous byte, whose bit 6 a redundant final byte would repeat
    let mut prev: u8 = 0;
    proof! { lemma_shift(0); }
    #[cfg_attr(verus_only, verus_spec(
        invariant
            i <= 9,
            continued(buf@, i as int),
            i > 0 ==> prev == buf@[i - 1],
            result as nat == groups(buf@.subrange(0, i as int)),
            result < (1u64 << (7 * i) as u64),
        decreases 10 - i,
    ))]
    loop {
        proof! { lemma_shift(i as u64); }
        if i == buf.len() {
            proof! { lemma_truncated(buf@); }
            return Err(DecodeError::Truncated);
        }
        let b = buf[i];
        // A final byte that only repeats the previous byte's sign.
        let redundant = i > 0 && b == (if prev & 0x40 != 0 { 0x7f } else { 0 });
        if i == 9 {
            // Only the sign is left, so the last byte must be 0x00 or 0x7f.
            if (b != 0 && b != 0x7f) || redundant {
                proof! { lemma_tenth_signed_invalid(buf@); }
                return Err(if redundant {
                    DecodeError::Overlong
                } else {
                    DecodeError::Overflow
                });
            }
            proof! { lemma_tenth_signed(buf@, result); }
            let x = result as i64;
            // The tenth group is bit 63 alone, as 0 or -1 (0x7f).
            return Ok((if b == 0 { x } else { x | i64::MIN }, 10));
        }
        let shift = (7 * i) as u64;
        proof! {
            lemma_next_group(buf@, i as int);
            lemma_accumulate(result, b, shift);
            lemma_shift((i + 1) as u64);
        }
        result |= ((b & 0x7f) as u64) << shift;
        if b < 0x80 {
            if redundant {
                proof! { lemma_overlong_signed(buf@, i as int); }
                return Err(DecodeError::Overlong);
            }
            let k = shift + 7;
            proof! { lemma_last_signed(buf@, i as int, result, k); }
            let x = result as i64;
            if b & 0x40 == 0 {
                return Ok((x, i + 1));
            }
            // Sign-extend from bit k - 1.
            return Ok((x | (-1i64 << k), i + 1));
        }
        prev = b;
        i += 1;
    }
}

#[cfg(test)]
mod tests;
