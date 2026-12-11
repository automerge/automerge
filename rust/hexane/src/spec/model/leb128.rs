//! LEB128, as hexane writes it: the canonical encodings of unsigned and
//! signed integers, and what a decoder of them must do.
//!
//! The format is the "LEB128" of the Automerge binary format
//! specification (<https://automerge.org/automerge-binary-format-spec/>),
//! restricted to the shortest encoding of each value, which is the only
//! one hexane writes and, since its decoders are canonical, reads.
//! Numbers here are unbounded (`nat`, `int`); the bounds of `u64` and
//! `i64` are stated where they matter.
use vstd::prelude::*;

use crate::leb128_codec::DecodeError;

verus! {

/// The most bytes the encoding of a 64-bit number can take.
pub open spec fn max_bytes() -> nat {
    10
}

/// The canonical unsigned LEB128 encoding of `v`.
pub open spec fn spec_encode(v: nat) -> Seq<u8>
    decreases v,
{
    if v < 128 {
        seq![v as u8]
    } else {
        seq![(v % 128 + 128) as u8] + spec_encode(v / 128)
    }
}

/// The canonical signed LEB128 encoding of `v`: the same 7-bit groups of
/// `v` in two's complement (`%` and `/` round towards −∞), ending as soon
/// as what is left is in `-64..64`, where the final byte's bit 6 can carry
/// the sign.
pub open spec fn spec_encode_signed(v: int) -> Seq<u8>
    decreases (if v < 0 { -v } else { v }),
{
    if -64 <= v < 64 {
        seq![(v % 128) as u8]
    } else {
        seq![(v % 128 + 128) as u8] + spec_encode_signed(v / 128)
    }
}

/// What [`crate::leb128_codec::decode`] promises: it succeeds exactly when
/// `buf` starts with the encoding of a `u64`, giving that value and the
/// encoding's length; and it says the input is truncated only when every
/// byte of a short input carries a continuation bit.
pub open spec fn decode_ok(buf: Seq<u8>, r: Result<(u64, usize), DecodeError>) -> bool {
    match r {
        Ok((v, n)) => n <= buf.len() && buf.subrange(0, n as int) == spec_encode(v as nat),
        Err(e) => {
            &&& forall|v: nat| v <= u64::MAX ==> !(#[trigger] spec_encode(v)).is_prefix_of(buf)
            &&& e == DecodeError::Truncated ==> buf.len() < max_bytes()
                && forall|j: int| 0 <= j < buf.len() ==> #[trigger] buf[j] >= 128
        },
    }
}

/// What [`crate::leb128_codec::decode_signed`] promises, as
/// [`decode_ok`] for `i64`.
pub open spec fn decode_signed_ok(buf: Seq<u8>, r: Result<(i64, usize), DecodeError>) -> bool {
    match r {
        Ok((v, n)) => n <= buf.len() && buf.subrange(0, n as int) == spec_encode_signed(v as int),
        Err(e) => {
            &&& forall|v: int| i64::MIN <= v <= i64::MAX
                ==> !(#[trigger] spec_encode_signed(v)).is_prefix_of(buf)
            &&& e == DecodeError::Truncated ==> buf.len() < max_bytes()
                && forall|j: int| 0 <= j < buf.len() ==> #[trigger] buf[j] >= 128
        },
    }
}

} // verus!
