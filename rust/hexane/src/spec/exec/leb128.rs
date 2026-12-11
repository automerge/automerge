//! Lemmas that serve the LEB128 decoders in `src/leb128_codec.rs`.
//!
//! One lemma per decision a decoder makes, stated over the input bytes
//! `s` and how far it has read (`i`), so that each branch of a decoder
//! carries one line of proof: why it may give up ([`lemma_truncated`],
//! [`lemma_overlong`], [`lemma_tenth_not_one`], ...) or why what it
//! returns is the encoding ([`lemma_one_byte`], [`lemma_tenth_one`],
//! [`lemma_last_signed`], ...). Below them, the machine shifts and or-s
//! the decoders use, as arithmetic on the groups.
use vstd::prelude::*;

use crate::spec::{lemma::leb128::*, model::leb128::*, property::leb128::*};

verus! {

/// `1 << 7i` is `128^i`.
pub proof fn lemma_shift(i: u64)
    requires i <= 9,
    ensures (1u64 << (7 * i)) as nat == pow128(i as nat),
{
    lemma_pow128_constants();
    assert(1u64 << 0u64 == 1) by (bit_vector);
    assert(1u64 << 7u64 == 0x80) by (bit_vector);
    assert(1u64 << 14u64 == 0x4000) by (bit_vector);
    assert(1u64 << 21u64 == 0x20_0000) by (bit_vector);
    assert(1u64 << 28u64 == 0x1000_0000) by (bit_vector);
    assert(1u64 << 35u64 == 0x8_0000_0000) by (bit_vector);
    assert(1u64 << 42u64 == 0x400_0000_0000) by (bit_vector);
    assert(1u64 << 49u64 == 0x2_0000_0000_0000) by (bit_vector);
    assert(1u64 << 56u64 == 0x100_0000_0000_0000) by (bit_vector);
    assert(1u64 << 63u64 == 0x8000_0000_0000_0000) by (bit_vector);
}

/// Adding the group at `shift` to an accumulator below `1 << shift`.
pub proof fn lemma_accumulate(acc: u64, b: u8, shift: u64)
    requires shift <= 56, acc < (1u64 << shift),
    ensures
        (acc | ((b & 0x7f) as u64) << shift) == acc + (b % 128) as nat * (1u64 << shift),
        (acc | ((b & 0x7f) as u64) << shift) < (1u64 << (shift + 7)),
{
    let x = (b & 0x7f) as u64;
    assert(b & 0x7f == b % 128) by (bit_vector);
    assert(x < 128 && shift <= 56 && acc < (1u64 << shift) ==> {
        &&& (acc | (x << shift)) == acc + (x << shift)
        &&& (x << shift) == x * (1u64 << shift)
        &&& acc + (x << shift) < (1u64 << (shift + 7))
    }) by (bit_vector);
}

/// `-1 << 7i` is `-(128^i)`.
pub proof fn lemma_neg_shift(i: u64)
    requires 1 <= i <= 9,
    ensures (-1i64 << (7 * i)) as int == -pow128(i as nat),
{
    lemma_pow128_constants();
    assert(-1i64 << 7u64 == -0x80) by (bit_vector);
    assert(-1i64 << 14u64 == -0x4000) by (bit_vector);
    assert(-1i64 << 21u64 == -0x20_0000) by (bit_vector);
    assert(-1i64 << 28u64 == -0x1000_0000) by (bit_vector);
    assert(-1i64 << 35u64 == -0x8_0000_0000) by (bit_vector);
    assert(-1i64 << 42u64 == -0x400_0000_0000) by (bit_vector);
    assert(-1i64 << 49u64 == -0x2_0000_0000_0000) by (bit_vector);
    assert(-1i64 << 56u64 == -0x100_0000_0000_0000) by (bit_vector);
    assert(-1i64 << 63u64 == -0x8000_0000_0000_0000) by (bit_vector);
}

/// An accumulator below `1 << k` fits an `i64`, and or-ing in `-1 << k`
/// sign-extends it from bit `k - 1`.
pub proof fn lemma_sign_extend(r: u64, k: u64)
    requires 7 <= k <= 63, r < (1u64 << k),
    ensures
        r as i64 == r,
        ((r as i64) | (-1i64 << k)) == r + (-1i64 << k),
{
    assert(7 <= k <= 63 && r < (1u64 << k) ==> r < 0x8000_0000_0000_0000u64) by (bit_vector);
    let x = r as i64;
    assert(7 <= k <= 63 && r < (1u64 << k) && r < 0x8000_0000_0000_0000u64
        ==> (#[verifier::truncate] (r as i64)) >> k == 0) by (bit_vector);
    assert(7 <= k <= 63 && x >= 0 && x >> k == 0 ==> (x | (-1i64 << k)) == x + (-1i64 << k))
        by (bit_vector);
}

// ── What a decoder has read ─────────────────────────────────────────────────

/// The first `i` bytes of `s` carry continuation bits.
pub open spec fn continued(s: Seq<u8>, i: int) -> bool {
    &&& 0 <= i <= s.len()
    &&& forall|j: int| 0 <= j < i ==> #[trigger] s[j] >= 128
}

/// No `u64`'s encoding starts `s`.
pub open spec fn no_u64(s: Seq<u8>) -> bool {
    forall|v: nat| v <= u64::MAX ==> !(#[trigger] spec_encode(v)).is_prefix_of(s)
}

/// No `i64`'s encoding starts `s`.
pub open spec fn no_i64(s: Seq<u8>) -> bool {
    forall|v: int| i64::MIN <= v <= i64::MAX ==> !(#[trigger] spec_encode_signed(v)).is_prefix_of(s)
}

/// A final byte `b` that only repeats the sign bit (bit 6) of the byte
/// before it, `prev`: a signed encoding one byte too long.
pub open spec fn repeats_sign(prev: u8, b: u8) -> bool {
    b == (if prev & 0x40 != 0 { 0x7fu8 } else { 0u8 })
}

proof fn lemma_bit6(b: u8)
    ensures
        (b & 0x40 == 0) == (b % 128 < 64),
        b & 0x7f == b % 128,
{
    assert((b & 0x40 == 0) == (b % 128 < 64)) by (bit_vector);
    assert(b & 0x7f == b % 128) by (bit_vector);
}

// ── Why a decoder may give up ───────────────────────────────────────────────

/// The input ends inside an encoding: none starts it.
pub proof fn lemma_truncated(s: Seq<u8>)
    requires continued(s, s.len() as int),
    ensures no_u64(s), no_i64(s),
{
    assert forall|v: nat| v <= u64::MAX implies !(#[trigger] spec_encode(v)).is_prefix_of(s) by {
        if spec_encode(v).is_prefix_of(s) {
            lemma_encode_shape(v);
            lemma_framed_end(spec_encode(v), s, s.len() as int);
        }
    }
    assert forall|v: int| i64::MIN <= v <= i64::MAX
        implies !(#[trigger] spec_encode_signed(v)).is_prefix_of(s) by {
        if spec_encode_signed(v).is_prefix_of(s) {
            lemma_encode_signed_shape(v);
            lemma_framed_end(spec_encode_signed(v), s, s.len() as int);
        }
    }
}

/// An unsigned value whose last byte, after the first, is zero is one
/// byte too long: no encoding starts it.
pub proof fn lemma_overlong(s: Seq<u8>, i: int)
    requires continued(s, i), 0 < i < s.len(), s[i] == 0,
    ensures no_u64(s),
{
    assert forall|v: nat| v <= u64::MAX implies !(#[trigger] spec_encode(v)).is_prefix_of(s) by {
        if spec_encode(v).is_prefix_of(s) {
            lemma_encode_shape(v);
            lemma_framed_end(spec_encode(v), s, i);
        }
    }
}

/// A signed value whose last byte only repeats the sign is one byte too
/// long: no encoding starts it.
pub proof fn lemma_overlong_signed(s: Seq<u8>, i: int)
    requires continued(s, i), 0 < i < s.len(), s[i] < 128, repeats_sign(s[i - 1], s[i]),
    ensures no_i64(s),
{
    lemma_bit6(s[i - 1]);
    assert forall|v: int| i64::MIN <= v <= i64::MAX
        implies !(#[trigger] spec_encode_signed(v)).is_prefix_of(s) by {
        if spec_encode_signed(v).is_prefix_of(s) {
            lemma_encode_signed_shape(v);
            lemma_framed_end(spec_encode_signed(v), s, i);
            assert(spec_encode_signed(v)[i - 1] == s[i - 1]);
        }
    }
}

/// Only bit 63 is left for a `u64`'s tenth byte, so it must be exactly 1.
pub proof fn lemma_tenth_not_one(s: Seq<u8>)
    requires continued(s, 9), s.len() > 9, s[9] != 1,
    ensures no_u64(s),
{
    assert forall|v: nat| v <= u64::MAX implies !(#[trigger] spec_encode(v)).is_prefix_of(s) by {
        if spec_encode(v).is_prefix_of(s) {
            lemma_encode_shape(v);
            lemma_u64_len(v);
            lemma_framed_end(spec_encode(v), s, 9);
            assert(spec_encode(v)[9] == s[9]);
        }
    }
}

/// Only the sign is left for an `i64`'s tenth byte, so it must be 0x00 or
/// 0x7f, and not only repeat the ninth's sign.
pub proof fn lemma_tenth_signed_invalid(s: Seq<u8>)
    requires
        continued(s, 9), s.len() > 9,
        (s[9] != 0 && s[9] != 0x7f) || repeats_sign(s[8], s[9]),
    ensures no_i64(s),
{
    lemma_bit6(s[8]);
    assert forall|v: int| i64::MIN <= v <= i64::MAX
        implies !(#[trigger] spec_encode_signed(v)).is_prefix_of(s) by {
        if spec_encode_signed(v).is_prefix_of(s) {
            lemma_encode_signed_shape(v);
            lemma_i64_len(v);
            lemma_framed_end(spec_encode_signed(v), s, 9);
            assert(spec_encode_signed(v)[9] == s[9]);
            assert(spec_encode_signed(v)[8] == s[8]);
        }
    }
}

// ── Why what a decoder returns is the encoding ──────────────────────────────

/// A byte without a continuation bit is a whole encoding.
pub proof fn lemma_one_byte(s: Seq<u8>)
    requires s.len() > 0, s[0] < 128,
    ensures
        s.subrange(0, 1) == spec_encode(s[0] as nat),
        s.subrange(0, 1) == spec_encode_signed(if s[0] >= 0x40 { s[0] - 128 } else { s[0] as int }),
{
    let b = s[0];
    let t = s.subrange(0, 1);
    assert(t =~= Seq::<u8>::empty().push(b));
    lemma_groups_push(Seq::<u8>::empty(), b);
    reveal_with_fuel(groups, 1);
    assert(pow128(0) == 1) by {
        reveal_with_fuel(pow128, 1);
    }
    lemma_shape_encode(t);
    assert(t =~= seq![b]);
    assert(groups_signed(t) == signed_group(b));
    lemma_shape_encode_signed(t);
}

/// Reading byte `i` adds its group at `128^i`, unsigned or as the last.
pub proof fn lemma_next_group(s: Seq<u8>, i: int)
    requires 0 <= i < s.len(),
    ensures
        groups(s.subrange(0, i + 1)) == groups(s.subrange(0, i)) + (s[i] % 128) as nat * pow128(i as nat),
        groups_signed(s.subrange(0, i + 1)) == groups(s.subrange(0, i)) + signed_group(s[i]) * pow128(i as nat),
{
    let prefix = s.subrange(0, i);
    assert(s.subrange(0, i + 1) =~= prefix.push(s[i]));
    lemma_groups_push(prefix, s[i]);
    lemma_groups_signed_push(prefix, s[i]);
}

/// A tenth byte of 1 ends a `u64` with bit 63 set.
pub proof fn lemma_tenth_one(s: Seq<u8>, result: u64)
    requires
        continued(s, 9), s.len() > 9, s[9] == 1,
        result as nat == groups(s.subrange(0, 9)),
        result < (1u64 << 63u64),
    ensures
        s.subrange(0, 10) == spec_encode((result | 1u64 << 63u64) as nat),
{
    let t = s.subrange(0, 10);
    let b = s[9];
    lemma_shift(9);
    lemma_next_group(s, 9);
    lemma_pow128_constants();
    assert(result < 0x8000_0000_0000_0000u64);
    assert(result | 1u64 << 63u64 == result + 0x8000_0000_0000_0000)
        by (bit_vector) requires result < 0x8000_0000_0000_0000u64;
    assert((b % 128) as nat * pow128(9) == 0x8000_0000_0000_0000) by (nonlinear_arith)
        requires b == 1, pow128(9) == 0x8000_0000_0000_0000;
    assert(groups(t) == (result | 1u64 << 63u64) as nat);
    assert(framed(t));
    assert(minimal(t));
    lemma_shape_encode(t);
}

/// A tenth byte of 0x00 or 0x7f, not repeating the ninth's sign, ends an
/// `i64` whose bit 63 is that sign.
pub proof fn lemma_tenth_signed(s: Seq<u8>, result: u64)
    requires
        continued(s, 9), s.len() > 9,
        s[9] == 0 || s[9] == 0x7f,
        !repeats_sign(s[8], s[9]),
        result as nat == groups(s.subrange(0, 9)),
        result < (1u64 << 63u64),
    ensures
        s.subrange(0, 10) == spec_encode_signed(
            (if s[9] == 0 { result as i64 } else { (result as i64) | i64::MIN }) as int,
        ),
{
    let t = s.subrange(0, 10);
    let b = s[9];
    lemma_shift(9);
    lemma_next_group(s, 9);
    lemma_bit6(s[8]);
    lemma_pow128_constants();
    assert(t[8] == s[8]);
    lemma_shape_encode_signed(t);
    let x = result as i64;
    assert(result < 0x8000_0000_0000_0000u64);
    assert(x == result);
    assert(x >= 0 ==> (x | i64::MIN) == x + i64::MIN) by (bit_vector);
    if b != 0 {
        assert(signed_group(b) * pow128(9) == -0x8000_0000_0000_0000int) by (nonlinear_arith)
            requires signed_group(b) == -1, pow128(9) == 0x8000_0000_0000_0000int;
    } else {
        assert(signed_group(b) * pow128(9) == 0) by (nonlinear_arith)
            requires signed_group(b) == 0;
    }
}

/// A last byte at `i` below 9, not repeating the sign before it, ends an
/// `i64`: the groups read so far, sign-extended from bit `k - 1`.
pub proof fn lemma_last_signed(s: Seq<u8>, i: int, result: u64, k: u64)
    requires
        continued(s, i), 0 <= i < 9, i < s.len(), s[i] < 128,
        !(i > 0 && repeats_sign(s[i - 1], s[i])),
        k == 7 * (i + 1),
        result as nat == groups(s.subrange(0, i + 1)),
        result < (1u64 << k),
    ensures
        s.subrange(0, i + 1) == spec_encode_signed(
            (if s[i] & 0x40 == 0 { result as i64 } else { (result as i64) | (-1i64 << k) }) as int,
        ),
{
    let b = s[i];
    lemma_next_group(s, i);
    lemma_bit6(b);
    if i > 0 {
        lemma_bit6(s[i - 1]);
        assert(s.subrange(0, i + 1)[i - 1] == s[i - 1]);
    }
    lemma_shape_encode_signed(s.subrange(0, i + 1));
    lemma_sign_extend(result, k);
    lemma_neg_shift((i + 1) as u64);
    let p = pow128(i as nat);
    assert(pow128((i + 1) as nat) == 128 * p) by {
        reveal(pow128);
    }
    assert((b % 128 - 128) * p == (b % 128) as int * p - 128 * p) by (nonlinear_arith);
}

} // verus!
