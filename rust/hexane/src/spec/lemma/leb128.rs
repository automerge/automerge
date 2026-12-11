//! Facts about LEB128 encodings: how the 7-bit groups of a byte string
//! add up to a number, and that the encodings are exactly the framed,
//! minimal byte strings.
use vstd::prelude::*;

use crate::spec::model::leb128::*;

verus! {

// ── Proof vocabulary ────────────────────────────────────────────────────────

pub open spec fn pow128(e: nat) -> nat
    decreases e,
{
    if e == 0 { 1 } else { 128 * pow128((e - 1) as nat) }
}

/// The number the 7-bit groups of `s` stand for, least significant first.
pub open spec fn groups(s: Seq<u8>) -> nat
    decreases s.len(),
{
    if s.len() == 0 { 0 } else { (s[0] % 128) as nat + 128 * groups(s.drop_first()) }
}

/// A final byte's group as a 7-bit two's complement number.
pub open spec fn signed_group(b: u8) -> int {
    if b % 128 >= 64 { b % 128 - 128 } else { (b % 128) as int }
}

/// The groups of `s` with the last one sign-extended.
pub open spec fn groups_signed(s: Seq<u8>) -> int
    decreases s.len(),
{
    if s.len() == 0 {
        0
    } else if s.len() == 1 {
        signed_group(s[0])
    } else {
        (s[0] % 128) + 128 * groups_signed(s.drop_first())
    }
}

/// The continuation bit is set on every byte but the last.
pub open spec fn framed(s: Seq<u8>) -> bool {
    &&& s.len() >= 1
    &&& forall|j: int| 0 <= j < s.len() - 1 ==> #[trigger] s[j] >= 128
    &&& s.last() < 128
}

/// No redundant final byte: a zero group adds nothing to an unsigned value.
pub open spec fn minimal(s: Seq<u8>) -> bool {
    s.len() == 1 || s.last() != 0
}

/// No redundant final byte: `0x00` after a group whose bit 6 is clear, or
/// `0x7f` after one whose bit 6 is set, only repeats the sign.
pub open spec fn minimal_signed(s: Seq<u8>) -> bool {
    s.len() == 1 || {
        let p = s[s.len() - 2] % 128;
        !(s.last() == 0 && p < 64) && !(s.last() == 0x7f && p >= 64)
    }
}

// ── Facts about the definitions ─────────────────────────────────────────────

pub proof fn lemma_pow128_constants()
    ensures
        pow128(0) == 1,
        pow128(1) == 0x80,
        pow128(2) == 0x4000,
        pow128(3) == 0x20_0000,
        pow128(4) == 0x1000_0000,
        pow128(5) == 0x8_0000_0000,
        pow128(6) == 0x400_0000_0000,
        pow128(7) == 0x2_0000_0000_0000,
        pow128(8) == 0x100_0000_0000_0000,
        pow128(9) == 0x8000_0000_0000_0000,
        pow128(10) == 0x40_0000_0000_0000_0000,
{
    reveal_with_fuel(pow128, 11);
}

pub proof fn lemma_pow128_positive(e: nat)
    ensures pow128(e) >= 1,
    decreases e,
{
    if e > 0 { lemma_pow128_positive((e - 1) as nat); }
}

/// Appending a byte adds its group at the next power of 128.
pub proof fn lemma_groups_push(s: Seq<u8>, b: u8)
    ensures groups(s.push(b)) == groups(s) + (b % 128) as nat * pow128(s.len()),
    decreases s.len(),
{
    let t = s.push(b);
    if s.len() == 0 {
        reveal_with_fuel(groups, 2);
        assert(t.drop_first() =~= Seq::<u8>::empty());
        assert(t[0] == b);
        assert(groups(t) == (b % 128) as nat);
        assert(pow128(0) == 1);
        assert(groups(s) == 0);
        assert(pow128(s.len()) == 1);
        let x = (b % 128) as nat;
        let p = pow128(s.len());
        assert(x * p == x) by (nonlinear_arith) requires p == 1;
    } else {
        assert(t[0] == s[0]);
        assert(t.drop_first() =~= s.drop_first().push(b));
        lemma_groups_push(s.drop_first(), b);
        let x = (b % 128) as nat;
        let p = pow128((s.len() - 1) as nat);
        assert(128 * (groups(s.drop_first()) + x * p) == 128 * groups(s.drop_first()) + x * (128 * p))
            by (nonlinear_arith);
        assert(groups(t) == (t[0] % 128) as nat + 128 * groups(t.drop_first()));
        assert(groups(t.drop_first()) == groups(s.drop_first()) + x * p);
        assert(groups(s) == (s[0] % 128) as nat + 128 * groups(s.drop_first()));
        assert(pow128(s.len()) == 128 * p);
        assert(x * (128 * p) == x * pow128(s.len()));
    }
}

/// Appending a final byte adds its sign-extended group.
pub proof fn lemma_groups_signed_push(s: Seq<u8>, b: u8)
    ensures groups_signed(s.push(b)) == groups(s) + signed_group(b) * pow128(s.len()),
    decreases s.len(),
{
    let t = s.push(b);
    if s.len() == 0 {
        assert(t[0] == b);
        assert(groups(s) == 0);
        assert(groups_signed(t) == signed_group(b));
        assert(pow128(0) == 1);
        assert(pow128(s.len()) == 1);
        let x = signed_group(b);
        let p = pow128(s.len());
        assert(x * p == x) by (nonlinear_arith) requires p == 1;
    } else {
        assert(t[0] == s[0]);
        assert(t.drop_first() =~= s.drop_first().push(b));
        lemma_groups_signed_push(s.drop_first(), b);
        let x = signed_group(b);
        let p = pow128((s.len() - 1) as nat);
        assert(128 * (groups(s.drop_first()) + x * p) == 128 * groups(s.drop_first()) + x * (128 * p))
            by (nonlinear_arith);
        assert(groups_signed(t) == (t[0] % 128) as int + 128 * groups_signed(t.drop_first()));
        assert(groups(s) == (s[0] % 128) as nat + 128 * groups(s.drop_first()));
        assert(pow128(s.len()) == 128 * p);
        assert(x * (128 * p) == x * pow128(s.len()));
    }
}

pub proof fn lemma_groups_bound(s: Seq<u8>)
    ensures groups(s) < pow128(s.len()),
    decreases s.len(),
{
    if s.len() > 0 {
        lemma_groups_bound(s.drop_first());
    }
}

/// Every encoding is framed, minimal, and spells its value.
pub proof fn lemma_encode_shape(v: nat)
    ensures
        framed(spec_encode(v)),
        minimal(spec_encode(v)),
        groups(spec_encode(v)) == v,
    decreases v,
{
    let e = spec_encode(v);
    if v < 128 {
        reveal_with_fuel(groups, 2);
        assert(e.drop_first() =~= Seq::<u8>::empty());
    } else {
        let t = spec_encode(v / 128);
        lemma_encode_shape(v / 128);
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(v as int, 128);
        assert(e[0] % 128 == v % 128);
        assert(e.drop_first() =~= t);
        assert forall|j: int| 0 <= j < e.len() - 1 implies #[trigger] e[j] >= 128 by {
            if j > 0 { assert(e[j] == t[j - 1]); }
        }
        if t.len() == 1 {
            assert(t[0] == (v / 128) as u8);
        }
    }
}

/// The converse: a framed, minimal byte string is the encoding of the
/// number it spells.
pub proof fn lemma_shape_encode(s: Seq<u8>)
    requires framed(s), minimal(s),
    ensures s == spec_encode(groups(s)),
    decreases s.len(),
{
    if s.len() == 1 {
        reveal_with_fuel(groups, 2);
        assert(s.drop_first() =~= Seq::<u8>::empty());
        assert(s =~= seq![s[0]]);
    } else {
        let t = s.drop_first();
        assert forall|j: int| 0 <= j < t.len() - 1 implies #[trigger] t[j] >= 128 by {
            assert(t[j] == s[j + 1]);
        }
        assert(t.last() == s.last());
        lemma_shape_encode(t);
        let w = groups(t);
        if w == 0 {
            // t would be [0], so s ends in a redundant zero byte
            assert(t.len() == 1);
            assert(false);
        }
        let v = groups(s);
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(
            v as int, 128, w as int, (s[0] % 128) as int);
        assert(s =~= seq![s[0]] + t);
    }
}

/// Every signed encoding is framed, minimal, and spells its value.
pub proof fn lemma_encode_signed_shape(v: int)
    ensures
        framed(spec_encode_signed(v)),
        minimal_signed(spec_encode_signed(v)),
        groups_signed(spec_encode_signed(v)) == v,
    decreases (if v < 0 { -v } else { v }),
{
    let e = spec_encode_signed(v);
    if !(-64 <= v < 64) {
        let t = spec_encode_signed(v / 128);
        lemma_encode_signed_shape(v / 128);
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(v, 128);
        assert(e[0] % 128 == v % 128);
        assert(e.drop_first() =~= t);
        assert forall|j: int| 0 <= j < e.len() - 1 implies #[trigger] e[j] >= 128 by {
            if j > 0 { assert(e[j] == t[j - 1]); }
        }
        if t.len() == 1 {
            assert(e[e.len() - 2] == e[0]);
        } else {
            assert(e[e.len() - 2] == t[t.len() - 2]);
        }
    }
}

/// A lone final byte is the encoding of its sign-extended group.
pub proof fn lemma_encode_signed_one(b: u8)
    requires b < 128,
    ensures spec_encode_signed(signed_group(b)) == seq![b],
{
    let v = signed_group(b);
    assert(-64 <= v < 64);
    assert(v % 128 == b) by {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(
            v, 128, if b >= 64 { -1 } else { 0 }, b as int);
    }
    assert(spec_encode_signed(v) =~= seq![b]);
}

/// A number too big for one byte is encoded as its low group `g`, with
/// the continuation bit, and then the encoding of the rest, `w`.
pub proof fn lemma_encode_signed_step(g: int, w: int)
    requires
        0 <= g < 128,
        !(-64 <= g + 128 * w < 64),
    ensures
        spec_encode_signed(g + 128 * w) == seq![(g + 128) as u8] + spec_encode_signed(w),
{
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(g + 128 * w, 128, w, g);
}

/// A number in `-64..64` spelled as a group `g` and a rest `w`: the rest
/// is 0 or -1, encoded as one byte that only repeats the sign of `g`.
pub proof fn lemma_encode_signed_redundant(g: int, w: int)
    requires
        0 <= g < 128,
        -64 <= g + 128 * w < 64,
    ensures
        g < 64 ==> spec_encode_signed(w) == seq![0u8],
        g >= 64 ==> spec_encode_signed(w) == seq![0x7fu8],
{
    if g < 64 {
        assert(w == 0);
        assert(spec_encode_signed(0) =~= seq![0u8]);
    } else {
        assert(w == -1);
        assert((-1int) % 128 == 127) by {
            vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(-1, 128, -1, 127);
        }
        assert(spec_encode_signed(-1) =~= seq![0x7fu8]);
    }
}

/// The converse for signed encodings.
pub proof fn lemma_shape_encode_signed(s: Seq<u8>)
    requires framed(s), minimal_signed(s),
    ensures s == spec_encode_signed(groups_signed(s)),
    decreases s.len(),
{
    hide(spec_encode_signed);
    if s.len() == 1 {
        lemma_encode_signed_one(s[0]);
        assert(groups_signed(s) == signed_group(s[0]));
        assert(s =~= seq![s[0]]);
    } else {
        let t = s.drop_first();
        assert forall|j: int| 0 <= j < t.len() - 1 implies #[trigger] t[j] >= 128 by {
            assert(t[j] == s[j + 1]);
        }
        if t.len() > 1 {
            assert(t[t.len() - 2] == s[s.len() - 2]);
        }
        assert(t.last() == s.last());
        lemma_shape_encode_signed(t);
        let w = groups_signed(t);
        let g = (s[0] % 128) as int;
        assert(groups_signed(s) == g + 128 * w);
        if -64 <= g + 128 * w < 64 {
            // then w is 0 or -1, whose encodings are one byte that only
            // repeats the sign of s[0]
            lemma_encode_signed_redundant(g, w);
            assert(t.len() == 1);
            assert(s.last() == t[0]);
            assert(s[s.len() - 2] == s[0]);
            assert(false);
        }
        lemma_encode_signed_step(g, w);
        assert(s[0] == (g + 128) as u8);
        assert(s =~= seq![s[0]] + t);
    }
}

/// How many bytes an unsigned value needs.
pub proof fn lemma_len(v: nat, k: nat)
    requires k >= 1,
    ensures (spec_encode(v).len() <= k) == (v < pow128(k)),
    decreases k,
{
    reveal_with_fuel(pow128, 2);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(v as int, 128);
    if k > 1 {
        lemma_pow128_positive((k - 1) as nat);
        if v >= 128 { lemma_len(v / 128, (k - 1) as nat); }
    }
}

/// How many bytes a signed value needs.
pub proof fn lemma_len_signed(v: int, k: nat)
    requires k >= 1,
    ensures
        (spec_encode_signed(v).len() <= k)
            == (-64 * pow128((k - 1) as nat) <= v < 64 * pow128((k - 1) as nat)),
    decreases k,
{
    reveal_with_fuel(pow128, 2);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(v, 128);
    if k > 1 {
        lemma_pow128_positive((k - 2) as nat);
        if !(-64 <= v < 64) { lemma_len_signed(v / 128, (k - 1) as nat); }
    }
}

/// Two framed prefixes of one byte string are the same prefix: each ends
/// at the string's first byte without a continuation bit.
pub proof fn lemma_framed_prefix(p: Seq<u8>, q: Seq<u8>, s: Seq<u8>)
    requires framed(p), framed(q), p.is_prefix_of(s), q.is_prefix_of(s),
    ensures p == q,
{
    if p.len() < q.len() {
        assert(q[p.len() - 1] == s[p.len() - 1]);
    } else if q.len() < p.len() {
        assert(p[q.len() - 1] == s[q.len() - 1]);
    }
    assert(p =~= q);
}

/// Where a framed prefix of `s` ends, given `s`'s first `i` bytes carry
/// continuation bits: past them, and at byte `i` if that one doesn't.
pub proof fn lemma_framed_end(p: Seq<u8>, s: Seq<u8>, i: int)
    requires
        framed(p), p.is_prefix_of(s), 0 <= i <= s.len(),
        forall|j: int| 0 <= j < i ==> #[trigger] s[j] >= 128,
    ensures
        p.len() > i,
        i < s.len() && s[i] < 128 ==> p == s.subrange(0, i + 1),
{
    assert(p[p.len() - 1] == s[p.len() - 1]);
    if i < s.len() && s[i] < 128 && p.len() > i + 1 {
        assert(p[i] == s[i]);
    }
}

/// Two strings `x + s` and `y + t` that are equal start with both `x` and
/// `y`.
pub proof fn lemma_cat_prefix(x: Seq<u8>, s: Seq<u8>, y: Seq<u8>, t: Seq<u8>)
    requires x + s == y + t,
    ensures x.is_prefix_of(x + s), y.is_prefix_of(x + s),
{
    assert((x + s).subrange(0, x.len() as int) =~= x);
    assert((y + t).subrange(0, y.len() as int) =~= y);
}

} // verus!
