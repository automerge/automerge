//! The theorems about LEB128.
//!
//! * [`lemma_unique`], [`lemma_unique_signed`]: a byte string starts
//!   with at most one encoding, so a canonical decoder's answer is the
//!   only one there is;
//! * [`lemma_prefix_free`], [`lemma_prefix_free_signed`]: the same, for
//!   an encoding followed by anything, as the RLE format needs;
//! * [`lemma_u64_len`], [`lemma_i64_len`]: a 64-bit number takes at most
//!   ten bytes, and what the tenth can be.
use vstd::prelude::*;

use crate::spec::{lemma::leb128::*, model::leb128::*};

verus! {

/// Unique decoding: a byte string starts with at most one encoding.
pub proof fn lemma_unique(v: nat, w: nat, s: Seq<u8>)
    requires spec_encode(v).is_prefix_of(s), spec_encode(w).is_prefix_of(s),
    ensures v == w,
{
    lemma_encode_shape(v);
    lemma_encode_shape(w);
    lemma_framed_prefix(spec_encode(v), spec_encode(w), s);
}

/// Unique decoding of signed encodings.
pub proof fn lemma_unique_signed(v: int, w: int, s: Seq<u8>)
    requires spec_encode_signed(v).is_prefix_of(s), spec_encode_signed(w).is_prefix_of(s),
    ensures v == w,
{
    lemma_encode_signed_shape(v);
    lemma_encode_signed_shape(w);
    lemma_framed_prefix(spec_encode_signed(v), spec_encode_signed(w), s);
}

/// A `u64` needs at most ten bytes, the tenth being `0x01`.
pub proof fn lemma_u64_len(v: nat)
    requires v <= u64::MAX,
    ensures
        spec_encode(v).len() <= 10,
        spec_encode(v).len() == 10 ==> spec_encode(v)[9] == 1,
{
    let e = spec_encode(v);
    lemma_pow128_constants();
    lemma_len(v, 10);
    if e.len() == 10 {
        lemma_encode_shape(v);
        assert(e =~= e.subrange(0, 9).push(e[9]));
        lemma_groups_push(e.subrange(0, 9), e[9]);
        lemma_groups_bound(e.subrange(0, 9));
        // v = low + x * 2^63, with low < 2^63, x < 128 and x != 0, so x is 1.
        let x = (e[9] % 128) as nat;
        let low = groups(e.subrange(0, 9));
        assert(e[9] < 128 && e[9] != 0);
        assert(x == 1) by (nonlinear_arith)
            requires
                low + x * 0x8000_0000_0000_0000nat <= 0xffff_ffff_ffff_ffffnat,
                1 <= x,
        {}
    }
}

/// An `i64` needs at most ten bytes, the tenth being `0x00` or `0x7f`.
pub proof fn lemma_i64_len(v: int)
    requires i64::MIN <= v <= i64::MAX,
    ensures
        spec_encode_signed(v).len() <= 10,
        spec_encode_signed(v).len() == 10 ==> spec_encode_signed(v)[9] == 0
            || spec_encode_signed(v)[9] == 0x7f,
{
    let e = spec_encode_signed(v);
    lemma_pow128_constants();
    lemma_len_signed(v, 10);
    if e.len() == 10 {
        lemma_encode_signed_shape(v);
        assert(e =~= e.subrange(0, 9).push(e[9]));
        lemma_groups_signed_push(e.subrange(0, 9), e[9]);
        lemma_groups_bound(e.subrange(0, 9));
        // v = low + g * 2^63, with 0 <= low < 2^63, so g is 0 or -1.
        let g = signed_group(e[9]);
        let low = groups(e.subrange(0, 9));
        assert(e[9] < 128);
        assert(g == 0 || g == -1) by (nonlinear_arith)
            requires
                -0x8000_0000_0000_0000int <= low + g * 0x8000_0000_0000_0000int,
                low + g * 0x8000_0000_0000_0000int <= 0x7fff_ffff_ffff_ffffint,
                0 <= low < 0x8000_0000_0000_0000int,
        {}
    }
}

/// Encodings are nonempty, and whatever follows them, two strings that
/// start with encodings and are equal start with the same one.
pub proof fn lemma_prefix_free(v: u64, w: u64, s: Seq<u8>, t: Seq<u8>)
    ensures
        spec_encode(v as nat).len() > 0,
        spec_encode(v as nat) + s == spec_encode(w as nat) + t ==> v == w,
{
    lemma_encode_shape(v as nat);
    if spec_encode(v as nat) + s == spec_encode(w as nat) + t {
        lemma_cat_prefix(spec_encode(v as nat), s, spec_encode(w as nat), t);
        lemma_unique(v as nat, w as nat, spec_encode(v as nat) + s);
    }
}

/// [`lemma_prefix_free`], for signed encodings.
pub proof fn lemma_prefix_free_signed(v: i64, w: i64, s: Seq<u8>, t: Seq<u8>)
    ensures
        spec_encode_signed(v as int).len() > 0,
        spec_encode_signed(v as int) + s == spec_encode_signed(w as int) + t ==> v == w,
{
    lemma_encode_signed_shape(v as int);
    if spec_encode_signed(v as int) + s == spec_encode_signed(w as int) + t {
        lemma_cat_prefix(spec_encode_signed(v as int), s, spec_encode_signed(w as int), t);
        lemma_unique_signed(v as int, w as int, spec_encode_signed(v as int) + s);
    }
}

} // verus!
