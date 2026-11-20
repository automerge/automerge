//! Top-level formal specification of `hexane`, checked with Verus.
//!
//! This module collects **what `hexane` does and what Verus proves about it**
//! in a single file, separated from the ~60,000 lines of internal slab,
//! cursor, B+tree, Fenwick-tree, and state-machine proofs that establish it.
//!
//! # How to read this file (and ignore the rest)
//!
//! Every item below is inside `verus!`, with **zero proof bodies** and **zero
//! `#[verifier::external_body]` escapes**:
//!
//! 1. **Sections 1–2 — Wire formats as pure mathematics (`open spec fn`):**
//!    The canonical byte encodings of unsigned/signed varints (`Leb128`,
//!    `Bijou64`), RLE columns, and boolean columns, together with the
//!    uniqueness / round-trip contracts (`VarintCodecSpec`, `WireFormatSpec`).
//! 2. **Section 3 — Pure sequence models (`open spec fn`):**
//!    What splicing, multi-range copying (`copy_ranges`), windowed iteration,
//!    sorted search, prefix sums, and delta encoding mean on mathematical
//!    sequences `Seq<V>`.
//! 3. **Section 4 — Executable specifications (`*Spec` traits) & round-trip:**
//!    Bodyless Verus traits giving the `requires` / `ensures` contracts of
//!    columns, streaming loaders, iterators, progressive edit cursors,
//!    prefix columns, delta columns, streaming encoders, and `RawColumn` —
//!    plus `theorem_load_save_roundtrip`, proved directly from those traits.
//! 4. **Section 5 — Static bindings to executable types ([`bindings`]):**
//!    Compile-time witness bounds checked by both `rustc` and Verus that bind
//!    every `*Spec` trait in this file to the concrete types backing the
//!    public API (`Leb128`, `Bijou64`, `ColumnCore`, `LoadCore`, `ICore`,
//!    `EditCore`, `DeltaEditCore`, `REncoder`, `BEncoder`, `DStream`,
//!    `RawColumn`, `RawColumnIter`). The trait implementations live in
//!    `crate::spec_proofs`.
//!
//! # Trusted computing base (TCB)
//!
//! To trust the theorems here without reading the internal proof modules, two
//! boundaries outside this file matter:
//!
//! * **No hidden proof escapes:** Integration test `tests/verus_tcb_audit.rs`
//!   (run by `cargo test -p hexane`) scans `src/` and enforces zero `admit`,
//!   zero `assume`, zero `unsafe` outside the single UTF-8 slice conversion in
//!   `lib.rs` (backed by validate-on-load), and an explicit allowlist of every
//!   `#[verifier::external_body]` wrapper and non-`verus!` file.
//! * **Generic Rust trait & API glue:** Because Verus does not directly check
//!   GATs (`ColumnValueRef::Get<'a>`), closures, `RangeBounds`, or `Drop`,
//!   thin unverified wrappers forward from `Column<T>` / `PrefixColumn<T>` /
//!   `DeltaColumn<T>` to the verified cores below, and value/codec/prefix
//!   types are trusted to satisfy the explicit `axiom_*` contracts stated on
//!   [`RleEncodingModel`], [`BoolCountModel`], [`PrefixModelSpec`], and
//!   [`UnsignedPrefixModelSpec`].

#![allow(clippy::len_zero, clippy::too_many_arguments, dead_code)]

use crate::splices::Normalized;
#[cfg(verus_keep_ghost)]
use crate::Splice;
use crate::{PackError, Run};
use std::ops::Range;
use vstd::prelude::*;

verus! {

// ═══════════════════════════════════════════════════════════════════════════
// 1. Varint Wire Formats (LEB128 & Bijou64)
// ═══════════════════════════════════════════════════════════════════════════

/// Canonical unsigned LEB128 encoding of `v`: 7 bits per byte, least
/// significant group first, continuation bit (`0x80`) set on every byte
/// except the final one, stopping as soon as the remaining bits fit in `< 128`.
pub(crate) open spec fn leb128_encode(v: nat) -> Seq<u8>
    decreases v,
{
    if v < 128 {
        seq![v as u8]
    } else {
        seq![(v % 128 + 128) as u8] + leb128_encode(v / 128)
    }
}

/// Canonical signed LEB128 encoding of `v`: 7-bit two's-complement groups
/// (`%` and `/` rounding toward $-\infty$), stopping as soon as the remaining
/// value lies in `-64..64`, where bit 6 of the final byte carries the sign.
pub(crate) open spec fn leb128_encode_signed(v: int) -> Seq<u8>
    decreases (if v < 0 { -v } else { v }),
{
    if -64 <= v < 64 {
        seq![(v % 128) as u8]
    } else {
        seq![(v % 128 + 128) as u8] + leb128_encode_signed(v / 128)
    }
}

/// $256^e$, for big-endian Bijou64 payloads.
#[cfg(feature = "bijou64")]
pub(crate) open spec fn bijou64_pow256(e: nat) -> nat
    decreases e,
{
    if e == 0 { 1 } else { 256 * bijou64_pow256((e - 1) as nat) }
}

/// Starting value of Bijou64 tier `t` (`0..=8`): tier 0 is bare `0..=247`;
/// each higher tier `t` starts where tier `t - 1`'s code space ends, making
/// all encodings disjoint and canonical by construction.
#[cfg(feature = "bijou64")]
pub(crate) open spec fn bijou64_offset(t: nat) -> nat
    decreases t,
{
    if t <= 1 {
        248 * t
    } else {
        bijou64_offset((t - 1) as nat) + bijou64_pow256((t - 1) as nat)
    }
}

/// `x` formatted as `n` big-endian bytes.
#[cfg(feature = "bijou64")]
pub(crate) open spec fn bijou64_be_bytes(x: nat, n: nat) -> Seq<u8>
    decreases n,
{
    if n == 0 {
        Seq::empty()
    } else {
        bijou64_be_bytes(x / 256, (n - 1) as nat).push((x % 256) as u8)
    }
}

/// Bijou64 tier (`0..=8`) containing `v` (every `u64` is `< bijou64_offset(9)`).
#[cfg(feature = "bijou64")]
pub(crate) open spec fn bijou64_tier(v: nat) -> nat {
    if v < bijou64_offset(1) { 0 }
    else if v < bijou64_offset(2) { 1 }
    else if v < bijou64_offset(3) { 2 }
    else if v < bijou64_offset(4) { 3 }
    else if v < bijou64_offset(5) { 4 }
    else if v < bijou64_offset(6) { 5 }
    else if v < bijou64_offset(7) { 6 }
    else if v < bijou64_offset(8) { 7 }
    else { 8 }
}

/// Canonical unsigned Bijou64 encoding of `v`: single byte `0..=247` in tier 0,
/// or tag byte `247 + t` followed by `t` big-endian payload bytes of `v - offset(t)`.
#[cfg(feature = "bijou64")]
pub(crate) open spec fn bijou64_encode(v: nat) -> Seq<u8> {
    let t = bijou64_tier(v);
    if t == 0 {
        seq![v as u8]
    } else {
        seq![(247 + t) as u8] + bijou64_be_bytes((v - bijou64_offset(t)) as nat, t)
    }
}

/// Zigzag bijection `0, -1, 1, -2, 2, ... |-> 0, 1, 2, 3, 4, ...`.
#[cfg(feature = "bijou64")]
pub(crate) open spec fn bijou64_zigzag(n: int) -> nat {
    if n >= 0 { (2 * n) as nat } else { (-2 * n - 1) as nat }
}

/// Canonical signed Bijou64s encoding of `n`: zigzag composed with `bijou64_encode`.
#[cfg(feature = "bijou64")]
pub(crate) open spec fn bijou64_encode_signed(n: int) -> Seq<u8> {
    bijou64_encode(bijou64_zigzag(n))
}

/// Specification of a canonical 64-bit variable-length integer codec.
///
/// Every `u64` and `i64` has a unique, non-empty, prefix-free byte encoding;
/// decoding succeeds if and only if the input starts with the canonical
/// encoding of a 64-bit value, rejecting overlong, truncated, or overflowing
/// byte sequences.
pub(crate) trait VarintCodecSpec: Sized {
    type Error;

    spec fn bytes_view(&self) -> Seq<u8>;

    spec fn spec_u64(v: nat) -> Seq<u8>;

    spec fn spec_i64(v: int) -> Seq<u8>;

    /// Unsigned encodings are non-empty and prefix-free (hence injective).
    proof fn prefix_free_u64(a: u64, b: u64, rest_a: Seq<u8>, rest_b: Seq<u8>)
        ensures
            Self::spec_u64(a as nat).len() > 0,
            Self::spec_u64(a as nat) + rest_a == Self::spec_u64(b as nat) + rest_b ==> a == b
                && rest_a == rest_b,
    ;

    /// Signed encodings are non-empty and prefix-free (hence injective).
    proof fn prefix_free_i64(a: i64, b: i64, rest_a: Seq<u8>, rest_b: Seq<u8>)
        ensures
            Self::spec_i64(a as int).len() > 0,
            Self::spec_i64(a as int) + rest_a == Self::spec_i64(b as int) + rest_b ==> a == b
                && rest_a == rest_b,
    ;

    fn encode_u64(v: u64) -> (r: Self)
        ensures
            r.bytes_view() == Self::spec_u64(v as nat),
    ;

    fn encode_i64(v: i64) -> (r: Self)
        ensures
            r.bytes_view() == Self::spec_i64(v as int),
    ;

    fn encoded_len_u64(v: u64) -> (n: usize)
        ensures
            n == Self::spec_u64(v as nat).len(),
    ;

    fn encoded_len_i64(v: i64) -> (n: usize)
        ensures
            n == Self::spec_i64(v as int).len(),
    ;

    fn decode_u64(buf: &[u8]) -> (r: Result<(u64, usize), Self::Error>)
        ensures
            match r {
                Ok((v, n)) => n <= buf@.len() && buf@.subrange(0, n as int) == Self::spec_u64(
                    v as nat,
                ),
                Err(_) => forall|v: u64|
                    !(#[trigger] Self::spec_u64(v as nat)).is_prefix_of(buf@),
            },
    ;

    fn decode_i64(buf: &[u8]) -> (r: Result<(i64, usize), Self::Error>)
        ensures
            match r {
                Ok((v, n)) => n <= buf@.len() && buf@.subrange(0, n as int) == Self::spec_i64(
                    v as int,
                ),
                Err(_) => forall|v: i64|
                    !(#[trigger] Self::spec_i64(v as int)).is_prefix_of(buf@),
            },
    ;
}

/// Ties [`crate::Leb128`] to `leb128_encode` and `leb128_encode_signed`.
pub(crate) trait Leb128FormatSpec: VarintCodecSpec {
    proof fn matches_leb128_math()
        ensures
            forall|v: nat| #[trigger] Self::spec_u64(v) == leb128_encode(v),
            forall|v: int| #[trigger] Self::spec_i64(v) == leb128_encode_signed(v),
    ;
}

/// Ties [`crate::Bijou64`] to `bijou64_encode` and `bijou64_encode_signed`.
#[cfg(feature = "bijou64")]
pub(crate) trait Bijou64FormatSpec: VarintCodecSpec {
    proof fn matches_bijou64_math()
        ensures
            forall|v: nat| #[trigger] Self::spec_u64(v) == bijou64_encode(v),
            forall|v: int| #[trigger] Self::spec_i64(v) == bijou64_encode_signed(v),
    ;
}

// ═══════════════════════════════════════════════════════════════════════════
// 2. Column Wire Formats (RLE & Boolean) & Canonical Uniqueness
// ═══════════════════════════════════════════════════════════════════════════

/// Trusted contract assumed of a column's value type and varint codec by the
/// RLE wire format (`RleValue` + `Codec`).
pub(crate) trait RleEncodingModel {
    type V;

    spec fn nullable() -> bool;

    spec fn is_null(v: Self::V) -> bool;

    spec fn null() -> Self::V;

    spec fn enc(v: Self::V) -> Seq<u8>;

    spec fn enc_signed(n: i64) -> Seq<u8>;

    spec fn enc_unsigned(n: u64) -> Seq<u8>;

    /// Non-null value encodings are non-empty and prefix-free; nullable
    /// columns have a single canonical null; signed/unsigned varint encodings
    /// are non-empty and prefix-free.
    proof fn axiom_prefix_free(
        v: Self::V,
        w: Self::V,
        sa: i64,
        sb: i64,
        ua: u64,
        ub: u64,
        s: Seq<u8>,
        t: Seq<u8>,
    )
        ensures
            Self::enc(v).len() > 0,
            !Self::is_null(v) && !Self::is_null(w) && Self::enc(v) + s == Self::enc(w) + t
                ==> v == w,
            Self::nullable() ==> (Self::is_null(v) == (v == Self::null())),
            Self::enc_signed(sa).len() > 0,
            Self::enc_signed(sa) + s == Self::enc_signed(sb) + t ==> sa == sb,
            Self::enc_unsigned(ua).len() > 0,
            Self::enc_unsigned(ua) + s == Self::enc_unsigned(ub) + t ==> ua == ub,
    ;
}

/// One wire group in the Automerge RLE column format:
///
/// * `Run { count, value }` ($n \ge 2$): `signed(n)` followed by `enc(value)`.
/// * `Lit { values }` ($k = |\text{values}| \ge 1$): `signed(-k)` followed by `enc(v_0) ... enc(v_{k-1})`.
/// * `Null { count }` ($n \ge 1$): `signed(0)` followed by `unsigned(n)`.
pub(crate) enum RleGroup<V> {
    Run { count: nat, value: V },
    Lit { values: Seq<V> },
    Null { count: nat },
}

/// Values represented by one RLE group.
pub(crate) open spec fn rle_group_values<V>(g: RleGroup<V>, null: V) -> Seq<V> {
    match g {
        RleGroup::Run { count, value } => Seq::new(count, |_i: int| value),
        RleGroup::Lit { values } => values,
        RleGroup::Null { count } => Seq::new(count, |_i: int| null),
    }
}

/// Values represented by a sequence of RLE groups.
pub(crate) open spec fn rle_groups_values<V>(gs: Seq<RleGroup<V>>, null: V) -> Seq<V>
    decreases gs.len(),
{
    if gs.len() == 0 {
        Seq::empty()
    } else {
        rle_groups_values(gs.drop_last(), null) + rle_group_values(gs.last(), null)
    }
}

/// Number of items in one RLE group.
pub(crate) open spec fn rle_group_len<V>(g: RleGroup<V>) -> nat {
    match g {
        RleGroup::Run { count, .. } => count,
        RleGroup::Lit { values } => values.len(),
        RleGroup::Null { count } => count,
    }
}

/// Total number of items in a sequence of RLE groups.
pub(crate) open spec fn rle_groups_len<V>(gs: Seq<RleGroup<V>>) -> nat
    decreases gs.len(),
{
    if gs.len() == 0 {
        0
    } else {
        rle_groups_len(gs.drop_last()) + rle_group_len(gs.last())
    }
}

/// Concatenated value encodings of `vs`.
pub(crate) open spec fn rle_value_bytes<M: RleEncodingModel>(vs: Seq<M::V>) -> Seq<u8>
    decreases vs.len(),
{
    if vs.len() == 0 {
        Seq::empty()
    } else {
        rle_value_bytes::<M>(vs.drop_last()) + M::enc(vs.last())
    }
}

/// Wire bytes of one RLE group.
pub(crate) open spec fn rle_group_bytes<M: RleEncodingModel>(g: RleGroup<M::V>) -> Seq<u8> {
    match g {
        RleGroup::Run { count, value } => M::enc_signed(count as i64) + M::enc(value),
        RleGroup::Lit { values } => {
            M::enc_signed(-(values.len() as int) as i64) + rle_value_bytes::<M>(values)
        },
        RleGroup::Null { count } => M::enc_signed(0) + M::enc_unsigned(count as u64),
    }
}

/// Wire bytes of a sequence of RLE groups.
pub(crate) open spec fn rle_groups_bytes<M: RleEncodingModel>(gs: Seq<RleGroup<M::V>>) -> Seq<u8>
    decreases gs.len(),
{
    if gs.len() == 0 {
        Seq::empty()
    } else {
        rle_groups_bytes::<M>(gs.drop_last()) + rle_group_bytes::<M>(gs.last())
    }
}

/// Well-formedness of an individual RLE group: repeat runs have count in
/// `2..=i64::MAX` of a non-null value; literals have `1..=i64::MAX` non-null
/// values with no equal neighbors; null runs have count in `1..=u64::MAX` and
/// are permitted only in nullable columns.
pub(crate) open spec fn rle_group_ok<M: RleEncodingModel>(g: RleGroup<M::V>) -> bool {
    match g {
        RleGroup::Run { count, value } => 2 <= count <= i64::MAX && !M::is_null(value),
        RleGroup::Lit { values } => {
            &&& 1 <= values.len() <= i64::MAX
            &&& forall|i: int| 0 <= i < values.len() ==> !M::is_null(#[trigger] values[i])
            &&& forall|i: int| 0 < i < values.len() ==> values[i - 1] != #[trigger] values[i]
        },
        RleGroup::Null { count } => 1 <= count <= u64::MAX && M::nullable(),
    }
}

/// Adjacency canonicality between consecutive RLE groups: no two literals or
/// two null runs back to back, and no equal value straddling a `Run`/`Run`,
/// `Run`/`Lit`, or `Lit`/`Run` boundary.
pub(crate) open spec fn rle_adjacent_ok<V>(a: RleGroup<V>, b: RleGroup<V>) -> bool {
    match (a, b) {
        (RleGroup::Lit { .. }, RleGroup::Lit { .. }) => false,
        (RleGroup::Null { .. }, RleGroup::Null { .. }) => false,
        (RleGroup::Run { value: x, .. }, RleGroup::Run { value: y, .. }) => x != y,
        (RleGroup::Run { value: x, .. }, RleGroup::Lit { values }) => x != values[0],
        (RleGroup::Lit { values }, RleGroup::Run { value: y, .. }) => values.last() != y,
        _ => true,
    }
}

/// Canonical RLE grouping: every group is well-formed and no adjacent pair
/// could be coalesced or regrouped.
pub(crate) open spec fn rle_canonical<M: RleEncodingModel>(gs: Seq<RleGroup<M::V>>) -> bool {
    &&& forall|i: int| 0 <= i < gs.len() ==> rle_group_ok::<M>(#[trigger] gs[i])
    &&& forall|i: int| 0 < i < gs.len() ==> rle_adjacent_ok(gs[i - 1], #[trigger] gs[i])
}

/// `gs` is the canonical parse of `bytes`, representing at most `usize::MAX` items.
pub(crate) open spec fn rle_parses<M: RleEncodingModel>(gs: Seq<RleGroup<M::V>>, bytes: Seq<u8>) -> bool {
    &&& rle_canonical::<M>(gs)
    &&& rle_groups_len(gs) <= usize::MAX
    &&& rle_groups_bytes::<M>(gs) == bytes
}

/// `bytes` is a valid canonical RLE column encoding.
pub(crate) open spec fn rle_valid<M: RleEncodingModel>(bytes: Seq<u8>) -> bool {
    exists|gs: Seq<RleGroup<M::V>>| rle_parses::<M>(gs, bytes)
}

/// Values decoded from a valid canonical RLE byte sequence.
pub(crate) open spec fn rle_values<M: RleEncodingModel>(bytes: Seq<u8>) -> Seq<M::V> {
    let gs = choose|gs: Seq<RleGroup<M::V>>| rle_parses::<M>(gs, bytes);
    rle_groups_values(gs, M::null())
}

/// Trusted contract assumed of the unsigned varint codec for boolean columns.
pub(crate) trait BoolCountModel {
    spec fn enc_count(n: u64) -> Seq<u8>;

    proof fn axiom_prefix_free(a: u64, b: u64, s: Seq<u8>, t: Seq<u8>)
        ensures
            0 < Self::enc_count(a).len() <= 10,
            Self::enc_count(a) + s == Self::enc_count(b) + t ==> a == b,
    ;
}

/// Boolean run `i`'s value: runs alternate starting with `false` (`false, true, false, ...`).
pub(crate) open spec fn bool_run_value(i: int) -> bool {
    i % 2 == 1
}

/// Wire bytes of boolean run counts `cs`.
pub(crate) open spec fn bool_counts_bytes<K: BoolCountModel>(cs: Seq<u64>) -> Seq<u8>
    decreases cs.len(),
{
    if cs.len() == 0 {
        Seq::empty()
    } else {
        bool_counts_bytes::<K>(cs.drop_last()) + K::enc_count(cs.last())
    }
}

/// Total number of booleans represented by counts `cs`.
pub(crate) open spec fn bool_counts_len(cs: Seq<u64>) -> nat
    decreases cs.len(),
{
    if cs.len() == 0 {
        0
    } else {
        bool_counts_len(cs.drop_last()) + cs.last() as nat
    }
}

/// Boolean sequence represented by alternating run counts `cs`.
pub(crate) open spec fn bool_counts_values(cs: Seq<u64>) -> Seq<bool>
    decreases cs.len(),
{
    if cs.len() == 0 {
        Seq::empty()
    } else {
        bool_counts_values(cs.drop_last())
            + Seq::new(cs.last() as nat, |_j: int| bool_run_value(cs.len() - 1))
    }
}

/// Canonical boolean run counts: only the first count may be zero (so a column
/// can start with `true`), and the last count is never zero.
pub(crate) open spec fn bool_counts_ok(cs: Seq<u64>) -> bool {
    &&& forall|i: int| 1 <= i < cs.len() ==> #[trigger] cs[i] > 0
    &&& cs.len() > 0 ==> cs.last() > 0
}

/// `cs` is the canonical parse of boolean column `bytes` ($\le \text{usize::MAX}$ items).
pub(crate) open spec fn bool_parses<K: BoolCountModel>(cs: Seq<u64>, bytes: Seq<u8>) -> bool {
    &&& bool_counts_ok(cs)
    &&& bool_counts_len(cs) <= usize::MAX
    &&& bool_counts_bytes::<K>(cs) == bytes
}

/// `bytes` is a valid canonical boolean column encoding.
pub(crate) open spec fn bool_valid<K: BoolCountModel>(bytes: Seq<u8>) -> bool {
    exists|cs: Seq<u64>| bool_parses::<K>(cs, bytes)
}

/// Booleans decoded from a valid canonical boolean column byte sequence.
pub(crate) open spec fn bool_values<K: BoolCountModel>(bytes: Seq<u8>) -> Seq<bool> {
    let cs = choose|cs: Seq<u64>| bool_parses::<K>(cs, bytes);
    bool_counts_values(cs)
}

/// Abstract wire-format specification satisfied by both RLE and boolean columns.
pub(crate) trait WireFormatSpec {
    type V;

    /// Whether `bytes` is a canonical encoding of a column.
    spec fn valid(bytes: Seq<u8>) -> bool;

    /// The sequence of values `bytes` decodes to.
    spec fn values(bytes: Seq<u8>) -> Seq<Self::V>;

    /// Canonical uniqueness: every sequence of values has **at most one**
    /// valid byte encoding. Two valid encodings of the same values are
    /// byte-for-byte identical.
    proof fn canonical_unique(a: Seq<u8>, b: Seq<u8>)
        requires
            Self::valid(a),
            Self::valid(b),
            Self::values(a) == Self::values(b),
        ensures
            a == b,
    ;
}

/// Ties the RLE `WireFormatSpec` implementation directly to `rle_valid` and `rle_values`.
pub(crate) trait RleWireEquivSpec: WireFormatSpec {
    type Model: RleEncodingModel<V = Self::V>;

    proof fn matches_rle_math(bytes: Seq<u8>)
        ensures
            Self::valid(bytes) == rle_valid::<Self::Model>(bytes),
            Self::valid(bytes) ==> Self::values(bytes) == rle_values::<Self::Model>(bytes),
    ;
}

/// Ties the boolean `WireFormatSpec` implementation directly to `bool_valid` and `bool_values`.
pub(crate) trait BoolWireEquivSpec: WireFormatSpec<V = bool> {
    type Model: BoolCountModel;

    proof fn matches_bool_math(bytes: Seq<u8>)
        ensures
            Self::valid(bytes) == bool_valid::<Self::Model>(bytes),
            Self::valid(bytes) ==> Self::values(bytes) == bool_values::<Self::Model>(bytes),
    ;
}

// ═══════════════════════════════════════════════════════════════════════════
// 3. Pure Sequence Semantics (Splices, Windows, Search, Prefix, Delta)
// ═══════════════════════════════════════════════════════════════════════════

/// `n` consecutive copies of `v`.
pub(crate) open spec fn repeat_val<V>(n: nat, v: V) -> Seq<V> {
    Seq::new(n, |_i: int| v)
}

/// Replace `del` items at `at` in `s` with `ins`.
pub(crate) open spec fn splice_seq<V>(s: Seq<V>, at: int, del: int, ins: Seq<V>) -> Seq<V> {
    s.take(at) + ins + s.skip(at + del)
}

/// Minimum of two mathematical integers.
pub(crate) open spec fn min_int(a: int, b: int) -> int {
    if a <= b { a } else { b }
}

/// Source slice copied by one [`Splice`] (clamped to `src.len()`, empty if reversed).
pub(crate) open spec fn splice_copied<V>(src: Seq<V>, sp: Splice) -> Seq<V> {
    let start = min_int(sp.range.start as int, src.len() as int);
    let end = min_int(sp.range.end as int, src.len() as int);
    if start < end { src.subrange(start, end) } else { Seq::empty() }
}

/// Destination position where the last splice in `sps` ends (`0` when empty).
pub(crate) open spec fn splice_end(sps: Seq<Splice>) -> int {
    if sps.len() == 0 { 0 } else { sps.last().pos + sps.last().delete }
}

/// Prefix of the result produced up through `splice_end(sps)`.
pub(crate) open spec fn splices_produced<V>(dst: Seq<V>, src: Seq<V>, sps: Seq<Splice>) -> Seq<V>
    decreases sps.len(),
{
    if sps.len() == 0 {
        Seq::empty()
    } else {
        let pre = sps.drop_last();
        splices_produced(dst, src, pre)
            + dst.subrange(splice_end(pre), sps.last().pos as int)
            + splice_copied(src, sps.last())
    }
}

/// Result of applying ascending, non-overlapping `sps` to `dst` copying from `src`.
pub(crate) open spec fn apply_splices<V>(dst: Seq<V>, src: Seq<V>, sps: Seq<Splice>) -> Seq<V> {
    splices_produced(dst, src, sps) + dst.subrange(splice_end(sps), dst.len() as int)
}

/// Items of `v` inside window `start..end` (clamped to `v.len()`, empty if `end <= start`).
pub(crate) open spec fn seq_window<V>(v: Seq<V>, start: int, end: int) -> Seq<V> {
    if start >= v.len() || end <= start {
        Seq::empty()
    } else if end <= v.len() {
        v.subrange(start, end)
    } else {
        v.subrange(start, v.len() as int)
    }
}

/// Remaining suffix of `o` after advancing `k` items (`o` if `k <= 0`, empty if `k >= o.len()`).
pub(crate) open spec fn seq_past<V>(o: Seq<V>, k: int) -> Seq<V> {
    if k <= 0 {
        o
    } else if k <= o.len() {
        o.skip(k)
    } else {
        Seq::empty()
    }
}

/// Abstract three-way comparison against a target (`< 0` below, `0` equal, `> 0` above).
pub(crate) trait ProbeSpec<V> {
    spec fn cmp_target(&self, v: V) -> int;
}

/// `w` is monotonically non-decreasing with respect to `p`.
pub(crate) open spec fn is_sorted_by<V, P: ProbeSpec<V>>(p: P, w: Seq<V>) -> bool {
    forall|i: int, j: int| 0 <= i < j < w.len() ==> p.cmp_target(#[trigger] w[i]) <= p.cmp_target(#[trigger] w[j])
}

/// `a..b` is the exact subrange of `w` matching target `p` (or the insertion
/// point `a == b` where target belongs if absent).
pub(crate) open spec fn sorted_range<V, P: ProbeSpec<V>>(p: P, w: Seq<V>, a: int, b: int) -> bool {
    forall|k: int| #![trigger w[k]] 0 <= k < w.len() ==> {
        &&& (k < a) == (p.cmp_target(w[k]) < 0)
        &&& (k < b) == (p.cmp_target(w[k]) <= 0)
    }
}

/// Trusted monoid/group laws assumed of a prefix-sum accumulator `P`.
pub(crate) trait PrefixModelSpec<V> {
    type P;

    spec fn zero() -> Self::P;

    spec fn add(a: Self::P, b: Self::P) -> Self::P;

    spec fn contrib(v: V) -> Self::P;

    proof fn axiom_monoid(a: Self::P, b: Self::P, c: Self::P)
        ensures
            Self::add(Self::add(a, b), c) == Self::add(a, Self::add(b, c)),
            Self::add(Self::zero(), a) == a,
            Self::add(a, Self::zero()) == a,
    ;
}

/// Running sum of `vs` under `M`.
pub(crate) open spec fn prefix_sum<V, M: PrefixModelSpec<V>>(vs: Seq<V>) -> M::P
    decreases vs.len(),
{
    if vs.len() == 0 {
        M::zero()
    } else {
        M::add(prefix_sum::<V, M>(vs.drop_last()), M::contrib(vs.last()))
    }
}

/// Exclusive prefix `vs[..index]` (clamped to `0..=vs.len()`).
pub(crate) open spec fn prefix_before_seq<V>(vs: Seq<V>, index: int) -> Seq<V> {
    if index <= 0 {
        Seq::empty()
    } else if index <= vs.len() {
        vs.take(index)
    } else {
        vs
    }
}

/// Trusted order/numeric laws on an unsigned prefix type for binary searches.
pub(crate) trait UnsignedPrefixModelSpec<V>: PrefixModelSpec<V> {
    spec fn as_nat(p: Self::P) -> nat;

    spec fn max_nat() -> nat;
}

/// Natural-number sum of `vs` under an unsigned prefix model.
pub(crate) open spec fn prefix_nat_sum<V, M: UnsignedPrefixModelSpec<V>>(vs: Seq<V>) -> nat
    decreases vs.len(),
{
    if vs.len() == 0 {
        0
    } else {
        prefix_nat_sum::<V, M>(vs.drop_last()) + M::as_nat(M::contrib(vs.last()))
    }
}

/// `r` is the first index in `0..=v.len()` whose exclusive prefix sum reaches
/// `target`, or `v.len() + 1` if even the total sum is `< target` (whenever
/// the column's total sum fits `M::max_nat()`).
pub(crate) open spec fn first_index_reaching<V, M: UnsignedPrefixModelSpec<V>>(
    v: Seq<V>,
    target: M::P,
    r: int,
) -> bool {
    prefix_nat_sum::<V, M>(v) <= M::max_nat() ==> {
        &&& 0 <= r <= v.len() + 1
        &&& forall|i: int|
            0 <= i < r && i <= v.len() ==> prefix_nat_sum::<V, M>(#[trigger] v.take(i))
                < M::as_nat(target)
        &&& r <= v.len() ==> M::as_nat(target) <= prefix_nat_sum::<V, M>(v.take(r))
    }
}

/// Step contributed by a stored delta (`None` is a null entry, leaving the
/// running sum unchanged).
pub(crate) open spec fn delta_step(d: Option<i64>) -> int {
    match d {
        Some(v) => v as int,
        None => 0,
    }
}

/// Exact mathematical running sum after deltas `ds`.
pub(crate) open spec fn delta_psum(ds: Seq<Option<i64>>) -> int
    decreases ds.len(),
{
    if ds.len() == 0 {
        0
    } else {
        delta_psum(ds.drop_last()) + delta_step(ds.last())
    }
}

/// Two's-complement wrapping truncation of `x` modulo $2^{64}$ into `i64`
/// (equal to `x` whenever `i64::MIN <= x <= i64::MAX`).
pub(crate) open spec fn wrapping_i64(x: int) -> i64 {
    vstd::wrapping::i64_specs::signed_crop(x)
}

/// Realized value at delta `d` following exact running sum `running_before`.
pub(crate) open spec fn realize_delta(running_before: int, d: Option<i64>) -> Option<i64> {
    match d {
        Some(v) => Some(wrapping_i64(running_before + v)),
        None => None,
    }
}

/// Realized sequence of `Option<i64>` values represented by stored deltas `ds`.
pub(crate) open spec fn realize_deltas(ds: Seq<Option<i64>>) -> Seq<Option<i64>> {
    Seq::new(ds.len(), |i: int| realize_delta(delta_psum(ds.take(i)), ds[i]))
}

/// Realized values of a run of `n` copies of non-null delta `d` after `prefix`.
pub(crate) open spec fn realize_delta_run(prefix: int, d: i64, n: nat) -> Seq<Option<i64>> {
    Seq::new(n, |k: int| Some(wrapping_i64(prefix + (k + 1) * d)))
}

/// Delta-column domain invariant: at most `i64::MAX` items, and every
/// difference between any two running sums (including the initial `0`) fits in
/// `i64` — equivalently, realized values span less than $2^{63}$.
pub(crate) open spec fn delta_domain_ok(ds: Seq<Option<i64>>) -> bool {
    &&& ds.len() <= i64::MAX
    &&& forall|i: int, j: int|
        0 <= i <= j <= ds.len() ==> i64::MIN <= #[trigger] (delta_psum(ds.take(j)) - delta_psum(
            ds.take(i),
        )) <= i64::MAX
}

// ═══════════════════════════════════════════════════════════════════════════
// 4. Top-Level Executable Contracts & End-to-End Theorems
// ═══════════════════════════════════════════════════════════════════════════

/// Specification of a stream of `(value, count)` runs fed into `splice`.
pub(crate) trait RunSourceSpec<W: WireFormatSpec> {
    spec fn inv(&self) -> bool;

    spec fn yielded(&self) -> Seq<W::V>;

    spec fn ended(&self) -> bool;
}

/// Specification of a column's core state, construction, length, and canonical
/// serialization (`ColumnCore`).
///
/// The column's internal B+tree / Fenwick index and slab invariants are
/// encapsulated as a Verus `#[verifier::type_invariant]`, so operations
/// require no structural preconditions from callers.
pub(crate) trait ColumnSpec<W: WireFormatSpec>: Sized {
    /// Logical sequence of values stored in the column (`self@`).
    spec fn view(&self) -> Seq<W::V>;

    /// No in-progress edit currently holds the column's parts out.
    spec fn ready(&self) -> bool;

    /// Segment budget per slab ($\ge 2$).
    spec fn max_segments_spec(&self) -> usize;

    fn spec_new(max_segments: usize) -> (r: Self)
        ensures
            r.ready(),
            r@ == Seq::<W::V>::empty(),
            r.max_segments_spec() == max_segments,
    ;

    fn spec_len(&self) -> (n: usize)
        ensures
            n == self@.len(),
    ;

    /// Serialize the column's values to `out` as a canonical wire encoding,
    /// leaving prior bytes in `out` untouched and returning the written range.
    fn spec_save_to(&self, out: &mut Vec<u8>) -> (r: Range<usize>)
        ensures
            r.start == old(out)@.len(),
            r.end == final(out)@.len(),
            r.start <= r.end,
            final(out)@.take(r.start as int) == old(out)@,
            W::valid(final(out)@.skip(r.start as int)),
            W::values(final(out)@.skip(r.start as int)) == self@,
    ;
}

/// Specification of a column's in-place mutation operations (`splice` and
/// `copy_ranges`).
pub(crate) trait ColumnMutSpec<W: WireFormatSpec, X, F, R: RunSourceSpec<W>>:
    ColumnSpec<W>
{
    /// Replace `del` items starting at `at` with all runs produced by `feed`.
    fn spec_splice(
        &mut self,
        at: usize,
        del: usize,
        visitor: &mut F,
        feed: &mut R,
    ) -> (inserted: Ghost<Seq<W::V>>)
        requires
            at <= old(self)@.len(),
            del <= old(self)@.len() - at,
            old(feed).inv(),
        ensures
            final(self).ready(),
            final(self)@ == splice_seq(old(self)@, at as int, del as int, inserted@),
            final(feed).yielded() == old(feed).yielded() + inserted@,
            final(feed).ended(),
    ;

    /// Multi-point `copy_ranges` (via either direct cursor steps or inverted
    /// gap cutting): leaves `apply_splices(old(self)@, old(src)@, list.seen())`.
    fn spec_copy_ranges(
        &mut self,
        list: &Normalized,
        src: &mut Self,
        invert: bool,
        visitor: &mut F,
    )
        ensures
            final(self).ready(),
            final(self)@ == apply_splices(old(self)@, old(src)@, list.seen()),
    ;
}

/// Specification of streaming validation and slab-cutting load (`LoadCore`).
pub(crate) trait LoadSpec<'a, W: WireFormatSpec, I>: Sized {
    type Column: ColumnSpec<W>;
    type ReadItem: Copy;

    spec fn inv(&self) -> bool;

    spec fn input(&self) -> Seq<u8>;

    spec fn pulled(&self) -> Seq<Self::ReadItem>;

    fn spec_start(data: &'a [u8], max_segments: usize) -> (l: Self)
        requires
            max_segments >= 2,
        ensures
            l.inv(),
            l.input() == data@,
            l.pulled() == Seq::<Self::ReadItem>::empty(),
    ;

    fn spec_step(&mut self) -> (r: Result<Option<Run<Self::ReadItem>>, PackError>)
        requires
            old(self).inv(),
        ensures
            r is Ok ==> final(self).inv() && final(self).input() == old(self).input(),
            r matches Ok(Some(run)) ==> run.count > 0 && final(self).pulled()
                == old(self).pulled() + repeat_val(run.count as nat, run.value),
            r matches Ok(None) ==> final(self).pulled() == old(self).pulled(),
    ;

    fn spec_finish(
        self,
        max_segments: usize,
        expected: Option<usize>,
        lo: i64,
        hi: i64,
    ) -> (r: Result<Self::Column, PackError>)
        requires
            self.inv(),
        ensures
            r matches Ok(col) ==> {
                &&& col.ready()
                &&& col.max_segments_spec() == max_segments
                &&& W::valid(self.input())
                &&& col@ == W::values(self.input())
                &&& expected matches Some(n) ==> col@.len() == n
            },
    ;
}

/// **End-to-end round-trip theorem:** Any byte slice accepted by `load`
/// (`W::valid(input)` with `col@ == W::values(input)`), when serialized back
/// with `save_to` (`W::valid(saved)` with `W::values(saved) == col@`),
/// reproduces the **exact** input bytes (`saved == input`).
pub(crate) proof fn theorem_load_save_roundtrip<W: WireFormatSpec>(
    input: Seq<u8>,
    col_vals: Seq<W::V>,
    saved: Seq<u8>,
)
    requires
        W::valid(input),
        col_vals == W::values(input),
        W::valid(saved),
        W::values(saved) == col_vals,
    ensures
        saved == input,
{
    W::canonical_unique(saved, input);
}

/// Specification of `Column::remap` (`ColumnCore::remap`).
pub(crate) trait ColumnRemapSpec<'a, W: WireFormatSpec, X, N, M>: ColumnSpec<W> {
    type ReadItem: Copy;
    type Mapped;

    spec fn read_vals(&self) -> Seq<Self::ReadItem>;

    spec fn maps_item(m: &M, input: Self::ReadItem, output: Self::Mapped) -> bool;

    spec fn mapped_val(output: Self::Mapped) -> W::V;

    fn spec_remap(&'a self, m: &M) -> (r: (Self, Ghost<Seq<Self::Mapped>>))
        ensures
            r.0.ready(),
            r.0@.len() == self@.len(),
            r.1@.len() == self@.len(),
            forall|i: int|
                0 <= i < self@.len() ==> Self::maps_item(
                    m,
                    self.read_vals()[i],
                    #[trigger] r.1@[i],
                ) && r.0@[i] == Self::mapped_val(r.1@[i]),
    ;
}

/// Specification of column reading, indexed iterator movement, sorted
/// value search, and suspend/resume round-tripping (`ColumnCore` + `ICore`).
pub(crate) trait ColumnReadSpec<'a, W: WireFormatSpec, X, Item: Copy, P: ProbeSpec<Item>>:
    ColumnSpec<W>
{
    type Iter: IterSpec<'a, X, Item = Item>;

    spec fn slabs_view(&self) -> Seq<<Self::Iter as IterSpec<'a, X>>::Slab>;

    spec fn read_vals(&self) -> Seq<Item>;

    spec fn own_read(v: Item) -> W::V;

    /// Open an iterator over window `start..end`.
    fn spec_reader(&'a self, start: usize, end: usize) -> (it: Self::Iter)
        requires
            start <= end <= self@.len(),
        ensures
            it.wf(self.slabs_view()),
            it.pos_spec() == start,
            it.remaining_spec(self.slabs_view())
                == self.read_vals().subrange(start as int, end as int),
            it.remaining_spec(self.slabs_view()).map_values(|v: Item| Self::own_read(v))
                == self@.subrange(start as int, end as int),
    ;

    /// Indexed O(log S) jump to the `n`-th remaining item in the window.
    fn spec_iter_nth(&'a self, it: &mut Self::Iter, n: usize) -> (r: Option<Item>)
        requires
            old(it).wf(self.slabs_view()),
        ensures
            final(it).wf(self.slabs_view()),
            n < old(it).remaining_spec(self.slabs_view()).len() ==> {
                &&& r == Some(old(it).remaining_spec(self.slabs_view())[n as int])
                &&& final(it).remaining_spec(self.slabs_view())
                    == old(it).remaining_spec(self.slabs_view()).skip(n + 1)
                &&& final(it).pos_spec() == old(it).pos_spec() + n + 1
            },
            n >= old(it).remaining_spec(self.slabs_view()).len() ==> r is None
                && final(it).remaining_spec(self.slabs_view()).len() == 0,
    ;

    /// Advance forward to absolute position `target` (clamped to current window).
    fn spec_iter_advance_to(&'a self, it: &mut Self::Iter, target: usize)
        requires
            old(it).wf(self.slabs_view()),
        ensures
            final(it).wf(self.slabs_view()),
            final(it).remaining_spec(self.slabs_view()) == seq_past(
                old(it).remaining_spec(self.slabs_view()),
                target - old(it).pos_spec(),
            ),
    ;

    /// Reposition window forward to `start..end` (`Shiftable::shift`).
    fn spec_iter_shift(&'a self, it: &mut Self::Iter, start: usize, end: usize)
        requires
            old(it).wf(self.slabs_view()),
        ensures
            final(it).wf(self.slabs_view()),
            final(it).remaining_spec(self.slabs_view()) == seq_window(
                self.read_vals(),
                if start <= old(it).pos_spec() {
                    old(it).pos_spec() as int
                } else {
                    start as int
                },
                end as int,
            ),
    ;

    /// Binary/run search over the iterator's window: when the window is
    /// sorted under `probe`, returns the exact equal subrange (`sorted_range`).
    fn spec_iter_seek_value(&'a self, it: &mut Self::Iter, probe: &P) -> (r: (usize, usize))
        requires
            old(it).wf(self.slabs_view()),
        ensures
            ({
                let w = old(it).remaining_spec(self.slabs_view());
                let p0 = old(it).pos_spec();
                &&& p0 <= r.0 <= r.1 <= p0 + w.len()
                &&& is_sorted_by(*probe, w) ==> sorted_range(*probe, w, r.0 - p0, r.1 - p0)
            }),
    ;

    /// Suspending `it` and resuming on the same column always succeeds and
    /// yields an iterator with the exact same position and remaining values.
    fn spec_suspend_and_resume(&'a self, it: &Self::Iter) -> (resumed: Option<Self::Iter>)
        requires
            it.wf(self.slabs_view()),
        ensures
            resumed is Some,
            resumed->Some_0.wf(self.slabs_view()),
            resumed->Some_0.pos_spec() == it.pos_spec(),
            resumed->Some_0.remaining_spec(self.slabs_view())
                == it.remaining_spec(self.slabs_view()),
    ;
}

/// Specification of windowed column iteration (`ICore`).
pub(crate) trait IterSpec<'a, X>: Sized {
    type Item: Copy;
    type Slab;

    spec fn wf(&self, slabs: Seq<Self::Slab>) -> bool;

    spec fn col_vals(slabs: Seq<Self::Slab>) -> Seq<Self::Item>;

    spec fn pos_spec(&self) -> usize;

    spec fn remaining_spec(&self, slabs: Seq<Self::Slab>) -> Seq<Self::Item>;

    fn spec_next(&mut self, slabs: &'a [Self::Slab]) -> (r: Option<Self::Item>)
        requires
            old(self).wf(slabs@),
        ensures
            final(self).wf(slabs@),
            match r {
                Some(v) => old(self).remaining_spec(slabs@).len() > 0
                    && v == old(self).remaining_spec(slabs@)[0]
                    && final(self).remaining_spec(slabs@) == old(self).remaining_spec(slabs@).skip(1)
                    && final(self).pos_spec() == old(self).pos_spec() + 1,
                None => old(self).remaining_spec(slabs@).len() == 0
                    && final(self).remaining_spec(slabs@).len() == 0,
            },
    ;

    fn spec_next_run_max(&mut self, slabs: &'a [Self::Slab], max: usize) -> (r: Option<
        Run<Self::Item>,
    >)
        requires
            old(self).wf(slabs@),
            max >= 1,
        ensures
            final(self).wf(slabs@),
            match r {
                Some(run) => {
                    let rem = old(self).remaining_spec(slabs@);
                    &&& 1 <= run.count <= max
                    &&& run.count <= rem.len()
                    &&& rem.take(run.count as int) == repeat_val(run.count as nat, run.value)
                    &&& final(self).remaining_spec(slabs@) == rem.skip(run.count as int)
                    &&& final(self).pos_spec() == old(self).pos_spec() + run.count
                    &&& run.count < max && run.count < rem.len() ==> rem[run.count as int]
                        != run.value
                },
                None => old(self).remaining_spec(slabs@).len() == 0
                    && final(self).pos_spec() == old(self).pos_spec(),
            },
    ;
}

/// Specification of the progressive forward-only column edit cursor (`EditCore`).
pub(crate) trait EditSpec<W: WireFormatSpec, F, Ins>: Sized {
    type Column: ColumnSpec<W>;

    spec fn inv(&self) -> bool;

    /// Column values when the edit cursor opened.
    spec fn orig_vals(&self) -> Seq<W::V>;

    /// Current cursor position in `orig_vals` (`0 <= pos <= orig_vals.len()`).
    spec fn pos_spec(&self) -> int;

    /// Values emitted before the cursor so far.
    spec fn written(&self) -> Seq<W::V>;

    spec fn ins_val(x: &Ins) -> W::V;

    /// Step length clamped to remaining original items.
    open spec fn clamped_step(&self, n: usize) -> int {
        let left = self.orig_vals().len() - self.pos_spec();
        if n <= left { n as int } else { left }
    }

    fn spec_begin(col: &mut Self::Column, at: usize) -> (e: Self)
        ensures
            e.inv(),
            e.orig_vals() == old(col)@,
            e.pos_spec() == at,
            e.written() == old(col)@.take(at as int),
    ;

    fn spec_advance(&mut self, n: usize, visitor: &mut F) -> (jumped: usize)
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).orig_vals() == old(self).orig_vals(),
            final(self).pos_spec() == old(self).pos_spec() + old(self).clamped_step(n),
            final(self).written() == old(self).written() + old(self).orig_vals().subrange(
                old(self).pos_spec(),
                old(self).pos_spec() + old(self).clamped_step(n),
            ),
    ;

    fn spec_insert(&mut self, x: Ins, n: usize)
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).orig_vals() == old(self).orig_vals(),
            final(self).pos_spec() == old(self).pos_spec(),
            final(self).written() == old(self).written() + repeat_val(
                n as nat,
                Self::ins_val(&x),
            ),
    ;

    fn spec_delete(&mut self, n: usize, visitor: &mut F)
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).orig_vals() == old(self).orig_vals(),
            final(self).pos_spec() == old(self).pos_spec() + old(self).clamped_step(n),
            final(self).written() == old(self).written(),
    ;

    fn spec_end(self, col: &mut Self::Column)
        requires
            self.inv(),
        ensures
            final(col)@ == self.written() + self.orig_vals().skip(self.pos_spec()),
    ;
}

/// Specification of O(log n) prefix-sum queries on a prefix-indexed column.
pub(crate) trait PrefixColumnSpec<Item: Copy, M: PrefixModelSpec<Item>> {
    spec fn items_view(&self) -> Seq<Item>;

    /// Exclusive prefix sum of `items[..index]` (all items when `index >= len`).
    fn spec_prefix_before(&self, index: usize) -> (r: M::P)
        ensures
            r == prefix_sum::<Item, M>(prefix_before_seq(self.items_view(), index as int)),
    ;

    /// Range sum `r` over `start..end`, satisfying `prefix(start) + r == prefix(end)`.
    fn spec_sum_range(&self, start: usize, end: usize) -> (r: M::P)
        requires
            start < end,
        ensures
            M::add(
                prefix_sum::<Item, M>(prefix_before_seq(self.items_view(), start as int)),
                r,
            ) == prefix_sum::<Item, M>(prefix_before_seq(self.items_view(), end as int)),
    ;
}

/// Specification of inverse binary search by prefix sum (`get_index_for_prefix`).
pub(crate) trait PrefixSearchSpec<Item: Copy, M: UnsignedPrefixModelSpec<Item>>:
    PrefixColumnSpec<Item, M>
{
    fn spec_index_for_prefix(&self, target: M::P) -> (r: usize)
        ensures
            first_index_reaching::<Item, M>(self.items_view(), target, r as int),
    ;
}

/// Base specification of a delta-encoded column's values and domain invariant.
pub(crate) trait DeltaColumnSpec: Sized {
    /// Stored `Option<i64>` deltas of the column.
    spec fn stored_deltas(&self) -> Seq<Option<i64>>;

    /// Realized values read by `DeltaColumn` (`realize_deltas(stored_deltas)`).
    open spec fn realized_values(&self) -> Seq<Option<i64>> {
        realize_deltas(self.stored_deltas())
    }

    spec fn ready(&self) -> bool;

    spec fn max_segments_spec(&self) -> usize;

    /// Every delta column's type invariant guarantees `delta_domain_ok`.
    fn domain_invariant(&self)
        requires
            self.ready(),
        ensures
            delta_domain_ok(self.stored_deltas()),
    ;
}

/// Specification of delta-encoded column mutations (`splice`, `from_values`,
/// and `copy_ranges`), stated on realized `Option<i64>` values.
pub(crate) trait DeltaColumnMutSpec<F, S, V>: DeltaColumnSpec {
    spec fn splice_items_vals(taken: Seq<crate::delta::ddomain::SpliceItem>) -> Seq<Option<i64>>;

    fn spec_splice_delta(
        &mut self,
        at: usize,
        del: usize,
        items: Option<S>,
        min: i64,
        max: i64,
        visitor: &mut F,
    ) -> (taken: Ghost<Seq<crate::delta::ddomain::SpliceItem>>)
        requires
            at <= old(self).realized_values().len(),
            del <= old(self).realized_values().len() - at,
        ensures
            final(self).ready(),
            final(self).realized_values() == splice_seq(
                old(self).realized_values(),
                at as int,
                del as int,
                Self::splice_items_vals(taken@),
            ),
    ;

    fn spec_fill_delta(
        &mut self,
        items: V,
        min: i64,
        max: i64,
        visitor: &mut F,
    ) -> (taken: Ghost<Seq<Option<i64>>>)
        requires
            old(self).realized_values().len() == 0,
        ensures
            final(self).ready(),
            final(self).realized_values() == taken@,
    ;

    fn spec_copy_delta(
        &mut self,
        list: &Normalized,
        src: &mut Self,
        min: i64,
        max: i64,
        invert: bool,
        visitor: &mut F,
    )
        ensures
            final(self).realized_values() == apply_splices(
                old(self).realized_values(),
                old(src).realized_values(),
                list.seen(),
            ),
    ;
}

/// Whether realized delta value `v` is non-null and lies in `lo..=hi`.
pub(crate) open spec fn delta_in_range(v: Option<i64>, lo: i64, hi: i64) -> bool {
    v matches Some(x) && lo <= x <= hi
}

/// Strict ordering on `Option<i64>` with `None` (nulls) sorting first.
pub(crate) open spec fn delta_below(a: Option<i64>, b: Option<i64>) -> bool {
    match (a, b) {
        (None, Some(_)) => true,
        (Some(x), Some(y)) => x < y,
        _ => false,
    }
}

/// `vals` is sorted in non-decreasing `Option<i64>` order (nulls first).
pub(crate) open spec fn delta_is_sorted(vals: Seq<Option<i64>>) -> bool {
    forall|i: int, j: int|
        0 <= i <= j < vals.len() ==> !delta_below(#[trigger] vals[j], #[trigger] vals[i])
}

/// Specification of random-access reads, min/max-pruned range scans, and
/// sorted value searches on a `DeltaColumn`, derived from its type invariant.
pub(crate) trait DeltaQuerySpec<'a>: DeltaColumnSpec {
    /// Read the realized `Option<i64>` value at `index` (`None` if `index >= len`).
    fn spec_delta_get(&'a self, index: usize) -> (r: Option<Option<i64>>)
        ensures
            index < self.realized_values().len() ==> r == Some(
                self.realized_values()[index as int],
            ),
            index >= self.realized_values().len() ==> r is None,
    ;

    /// Find the first item whose realized value lies in `lo..=hi`
    /// (`DeltaIter::scan_to_range`, pruning non-matching slabs via `SlabAgg`).
    fn spec_delta_scan_range(&'a self, lo: i64, hi: i64) -> (r: Option<(usize, i64)>)
        ensures
            match r {
                Some((idx, val)) => {
                    let vals = self.realized_values();
                    &&& idx < vals.len()
                    &&& vals[idx as int] == Some(val)
                    &&& lo <= val <= hi
                    &&& forall|j: int|
                        0 <= j < idx ==> !delta_in_range(#[trigger] vals[j], lo, hi)
                },
                None => forall|j: int|
                    0 <= j < self.realized_values().len()
                        ==> !delta_in_range(#[trigger] self.realized_values()[j], lo, hi),
            },
    ;

    /// Narrow a sorted delta column to the range of items equal to `target`
    /// (`DeltaColumn::scope_to_value` / `DeltaIter::seek_to_value`).
    fn spec_delta_scope_to_value(&'a self, target: i64) -> (r: (usize, usize))
        ensures
            ({
                let vals = self.realized_values();
                &&& r.0 <= r.1 <= vals.len()
                &&& delta_is_sorted(vals) ==> forall|k: int|
                    #![trigger vals[k]]
                    0 <= k < vals.len() ==> {
                        &&& (k < r.0) == delta_below(vals[k], Some(target))
                        &&& (k < r.1) == !delta_below(Some(target), vals[k])
                    }
            }),
    ;
}

/// Specification of the progressive delta edit cursor (`DeltaEditCore`),
/// stated directly on realized `Option<i64>` values.
pub(crate) trait DeltaEditSpec: Sized {
    type Column: DeltaColumnSpec;

    spec fn inv(&self) -> bool;

    spec fn orig_values(&self) -> Seq<Option<i64>>;

    spec fn pos_spec(&self) -> int;

    spec fn written_values(&self) -> Seq<Option<i64>>;

    open spec fn clamped_step(&self, n: usize) -> int {
        let left = self.orig_values().len() - self.pos_spec();
        if n <= left { n as int } else { left }
    }

    fn spec_begin(col: &mut Self::Column, at: usize) -> (e: Self)
        ensures
            e.inv(),
            e.orig_values() == old(col).realized_values(),
            e.pos_spec() == at,
            e.written_values() == old(col).realized_values().take(at as int),
    ;

    fn spec_advance(&mut self, n: usize)
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).orig_values() == old(self).orig_values(),
            final(self).pos_spec() == old(self).pos_spec() + old(self).clamped_step(n),
            final(self).written_values() == old(self).written_values()
                + old(self).orig_values().subrange(
                    old(self).pos_spec(),
                    old(self).pos_spec() + old(self).clamped_step(n),
                ),
    ;

    fn spec_insert_value(&mut self, v: i64, n: usize)
        requires
            old(self).inv(),
            n >= 1,
        ensures
            final(self).inv(),
            final(self).orig_values() == old(self).orig_values(),
            final(self).pos_spec() == old(self).pos_spec(),
            final(self).written_values() == old(self).written_values() + repeat_val(
                n as nat,
                Some(v),
            ),
    ;

    fn spec_insert_nulls(&mut self, n: usize)
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).orig_values() == old(self).orig_values(),
            final(self).pos_spec() == old(self).pos_spec(),
            final(self).written_values() == old(self).written_values() + repeat_val(
                n as nat,
                None,
            ),
    ;

    fn spec_delete(&mut self, n: usize)
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).orig_values() == old(self).orig_values(),
            final(self).pos_spec() == old(self).pos_spec() + old(self).clamped_step(n),
            final(self).written_values() == old(self).written_values(),
    ;

    fn spec_peek_value(&mut self) -> (r: Option<Option<i64>>)
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).orig_values() == old(self).orig_values(),
            final(self).pos_spec() == old(self).pos_spec(),
            final(self).written_values() == old(self).written_values(),
            r is None <==> old(self).pos_spec() == old(self).orig_values().len(),
            r matches Some(v) ==> v == old(self).orig_values()[old(self).pos_spec()],
    ;

    fn spec_end(&mut self, col: &mut Self::Column, min: i64, max: i64)
        requires
            old(self).inv(),
        ensures
            final(col).realized_values() == old(self).written_values()
                + old(self).orig_values().skip(old(self).pos_spec()),
    ;
}

/// Specification of streaming encoders (`REncoder`, `BEncoder`) that append
/// runs and emit canonical bytes or slabs.
pub(crate) trait StreamingEncoderSpec<W: WireFormatSpec>: Sized {
    type Input;

    spec fn inv(&self) -> bool;

    spec fn appended(&self) -> Seq<W::V>;

    spec fn single_slab(&self) -> bool;

    spec fn input_val(v: Self::Input) -> W::V;

    fn spec_append(&mut self, value: Self::Input, count: usize)
        requires
            old(self).inv(),
        ensures
            final(self).inv(),
            final(self).appended() == old(self).appended() + repeat_val(
                count as nat,
                Self::input_val(value),
            ),
    ;

    fn spec_finish_bytes(&mut self) -> (bytes: Vec<u8>)
        requires
            old(self).inv(),
            old(self).single_slab(),
        ensures
            W::valid(bytes@),
            W::values(bytes@) == old(self).appended(),
    ;
}

/// Specification of streaming delta encoding (`DStream`): transforms realized
/// `Option<i64>` values into canonical RLE bytes of deltas in caller's `buf`
/// (panicking if values span $2^{63}$ or more).
pub(crate) trait DeltaStreamSpec<W: WireFormatSpec<V = Option<i64>>>: Sized {
    spec fn inv(&self, buf: Seq<u8>, lo: i64, hi: i64) -> bool;

    spec fn head_of(&self, buf: Seq<u8>) -> Seq<u8>;

    spec fn appended(&self) -> Seq<Option<i64>>;

    fn spec_new() -> (s: Self)
        ensures
            s.appended() == Seq::<Option<i64>>::empty(),
            forall|buf: Seq<u8>, lo: i64, hi: i64| s.inv(buf, lo, hi),
    ;

    fn spec_append(&mut self, buf: &mut Vec<u8>, v: Option<i64>, n: usize, lo: i64, hi: i64)
        requires
            old(self).inv(old(buf)@, lo, hi),
            v is Some ==> lo <= v->Some_0 <= hi,
        ensures
            final(self).inv(final(buf)@, lo, hi),
            final(self).head_of(final(buf)@) == old(self).head_of(old(buf)@),
            final(self).appended() == old(self).appended() + repeat_val(n as nat, v),
    ;

    fn spec_finish(&mut self, buf: &mut Vec<u8>, lo: i64, hi: i64)
        requires
            old(self).inv(old(buf)@, lo, hi),
        ensures
            ({
                let prefix = old(self).head_of(old(buf)@);
                let written = final(buf)@.skip(prefix.len() as int);
                &&& prefix.len() <= final(buf)@.len()
                &&& final(buf)@.take(prefix.len() as int) == prefix
                &&& W::valid(written)
                &&& realize_deltas(W::values(written)) == old(self).appended()
            }),
    ;
}

/// Specification of [`crate::RawColumn`] (uncompressed byte arena with slab-aligned
/// zero-copy reads and O(log S) splices).
pub(crate) trait RawColumnSpec: Sized {
    spec fn wf(&self) -> bool;

    spec fn bytes_view(&self) -> Seq<u8>;

    spec fn in_one_slab(&self, start: int, end: int) -> bool;

    fn spec_new() -> (r: Self)
        ensures
            r.wf(),
            r.bytes_view() == Seq::<u8>::empty(),
    ;

    fn spec_len(&self) -> (n: usize)
        requires
            self.wf(),
        ensures
            n == self.bytes_view().len(),
    ;

    fn spec_try_splice_slice(&mut self, index: usize, del: usize, bytes: &[u8]) -> (r: Result<
        (),
        PackError,
    >)
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            r is Ok <==> index + del <= old(self).bytes_view().len()
                && old(self).bytes_view().len() - del + bytes@.len() <= usize::MAX,
            r is Ok ==> final(self).bytes_view() == splice_seq(
                old(self).bytes_view(),
                index as int,
                del as int,
                bytes@,
            ),
            r is Err ==> final(self).bytes_view() == old(self).bytes_view(),
    ;

    fn spec_splice_slice(&mut self, index: usize, del: usize, bytes: &[u8])
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self).bytes_view() == splice_seq(
                old(self).bytes_view(),
                index as int,
                del as int,
                bytes@,
            ),
    ;

    fn spec_get_span(&self, start: usize, end: usize) -> (r: Result<&[u8], PackError>)
        requires
            self.wf(),
        ensures
            r is Ok <==> start <= end <= self.bytes_view().len()
                && (start == end || self.in_one_slab(start as int, end as int)),
            r is Ok ==> r->Ok_0@ == self.bytes_view().subrange(start as int, end as int),
    ;

    fn spec_copy_from(&mut self, src: &Self, list: &Normalized)
        requires
            old(self).wf(),
            src.wf(),
        ensures
            final(self).wf(),
            final(self).bytes_view() == apply_splices(
                old(self).bytes_view(),
                src.bytes_view(),
                list.seen(),
            ),
    ;

    fn spec_save(&self) -> (out: Vec<u8>)
        requires
            self.wf(),
        ensures
            out@ == self.bytes_view(),
    ;

    fn spec_load(data: &[u8], max_segments: usize) -> (r: Result<Self, PackError>)
        ensures
            r is Ok,
            r->Ok_0.wf(),
            r->Ok_0.bytes_view() == data@,
    ;
}

/// Specification of sequential zero-copy byte reading over [`crate::RawColumn`] (`RawColumnIter`).
pub(crate) trait RawColumnIterSpec<'a>: Sized {
    spec fn wf(&self) -> bool;

    spec fn bytes_view(&self) -> Seq<u8>;

    spec fn pos_spec(&self) -> nat;

    spec fn fits_in_slab(&self, n: nat) -> bool;

    fn spec_take(&mut self, n: usize) -> (out: &'a [u8])
        requires
            old(self).wf(),
        ensures
            old(self).fits_in_slab(n as nat),
            final(self).wf(),
            final(self).bytes_view() == old(self).bytes_view(),
            old(self).pos_spec() + n <= old(self).bytes_view().len(),
            final(self).pos_spec() == old(self).pos_spec() + n,
            out@ == old(self).bytes_view().subrange(
                old(self).pos_spec() as int,
                old(self).pos_spec() + n,
            ),
    ;

    fn spec_skip(&mut self, n: usize)
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self).bytes_view() == old(self).bytes_view(),
            old(self).pos_spec() + n <= old(self).bytes_view().len(),
            final(self).pos_spec() == old(self).pos_spec() + n,
    ;

    fn spec_seek_to(&mut self, target: usize)
        requires
            old(self).wf(),
        ensures
            final(self).wf(),
            final(self).bytes_view() == old(self).bytes_view(),
            old(self).pos_spec() <= target <= old(self).bytes_view().len(),
            final(self).pos_spec() == target,
    ;
}

// ═══════════════════════════════════════════════════════════════════════════
// 5. Static Bindings to Concrete Executable Types
// ═══════════════════════════════════════════════════════════════════════════

/// Compile-time and Verus-checked witnesses asserting that Hexane's actual
/// executable structs implement the specification traits above (see
/// `crate::spec_proofs` for the verified `impl`s).
pub(crate) mod bindings {
    use super::*;
    use crate::bool_edit::{BoolLoader, BoolModel};
    use crate::bool_enc::BEncoder;
    use crate::bool_wire::CountsOf;
    use crate::btree::{SlabAgg, SlabBTree};
    use crate::column_core::ColumnCore;
    use crate::cursor::{ReadsAgree, Saves, Slabs, Weigh};
    use crate::delta::ddomain::DeltaWrite;
    use crate::delta::dedit_core::DeltaEditCore;
    use crate::delta::stream::DStream;
    use crate::edit_core::EditCore;
    use crate::index::IndexOps;
    use crate::iter_core::{Decode, Decoders, ICore};
    use crate::load_core::{LoadCore, Loads};
    use crate::prefix::PrefixSlabWeight;
    use crate::prefix_search::PrefixOrd;
    use crate::raw::RawColumnIter;
    use crate::rle::cut::Load;
    use crate::rle::dec::RleReads;
    use crate::rle::edit::RleModel;
    use crate::rle::enc::REncoder;
    use crate::rle::lift::Lift;
    use crate::rle::model::{RleOps, WriteOps};
    use crate::weights::{DeltaModel, LoadWeigh, PrefixModel};
    use crate::RawColumn;
    use std::ops::{Add, AddAssign, SubAssign};

    fn assert_leb128_codec()
        where
            crate::leb128_codec::Encoded: Leb128FormatSpec,
    {
    }

    #[cfg(feature = "bijou64")]
    fn assert_bijou64_codec()
        where
            crate::bijou64::EncodedU64: Bijou64FormatSpec,
    {
    }

    fn assert_wire_formats<L, C>()
        where
            L: for<'s> Lift<'s, W = L>,
            C: CountsOf,
            RleModel<L>: RleWireEquivSpec,
            BoolModel<C>: BoolWireEquivSpec,
    {
    }

    fn assert_column_and_edit<'a, E, X, W, I, G, F, R, Ins, P, N, M>()
        where
            E: Slabs + Saves + WireFormatSpec<V = <E as Slabs>::V> + for<'b> ReadsAgree<'b, X>,
            X: for<'b> Decoders<'b, Tail = E::Tail>,
            I: IndexOps<W>,
            G: Weigh<E, W>,
            F: crate::cursor::Visitor<E>,
            R: crate::cursor::RunFeed<E> + RunSourceSpec<E>,
            Ins: crate::cursor::Insertable<E>,
            P: crate::iter_core::Probe<<<X as Decoders<'a>>::D as Decode>::Item>,
            N: crate::remap::Encodes<E>,
            M: crate::remap::Mapping<<<X as Decoders<'a>>::D as Decode>::Item, N::In>,
            ColumnCore<E, W, I, G>: ColumnMutSpec<E, X, F, R>
                + ColumnReadSpec<'a, E, X, <<X as Decoders<'a>>::D as Decode>::Item, P>
                + ColumnRemapSpec<'a, E, X, N, M>,
            EditCore<E, W, I, G>: EditSpec<E, F, Ins, Column = ColumnCore<E, W, I, G>>,
    {
    }

    fn assert_loaders<'a, L, O, C, W1, I1, G1, W2, I2, G2>()
        where
            L: for<'s> Lift<'s, W = L> + for<'s> WriteOps<'s, R = O>,
            O: for<'b> RleOps<'b>,
            C: CountsOf,
            I1: IndexOps<W1>,
            G1: LoadWeigh<'a, RleModel<L>, RleReads<O>, W1>,
            I2: IndexOps<W2>,
            G2: LoadWeigh<'a, BoolModel<C>, crate::bool_wire::BoolReads<C>, W2>,
            Load<'a, L>: Loads<'a, RleModel<L>, RleReads<O>>,
            BoolLoader<'a, C>: Loads<'a, BoolModel<C>, crate::bool_wire::BoolReads<C>>,
            LoadCore<'a, RleModel<L>, RleReads<O>, W1, G1, Load<'a, L>>: LoadSpec<
                'a,
                RleModel<L>,
                I1,
                Column = ColumnCore<RleModel<L>, W1, I1, G1>,
            >,
            LoadCore<'a, BoolModel<C>, crate::bool_wire::BoolReads<C>, W2, G2, BoolLoader<'a, C>>:
                LoadSpec<'a, BoolModel<C>, I2, Column = ColumnCore<BoolModel<C>, W2, I2, G2>>,
    {
    }

    fn assert_iter<'a, X: Decoders<'a>>()
        where
            ICore<X::D>: IterSpec<'a, X>,
    {
    }

    fn assert_prefix_column<E, X, B, P>()
        where
            E: Slabs + for<'a> ReadsAgree<'a, X>,
            X: for<'a> Decoders<'a, Tail = E::Tail>,
            B: for<'a> PrefixOrd<<<X as Decoders<'a>>::D as Decode>::Item, P = P>,
            P: Clone
                + Default
                + std::fmt::Debug
                + Ord
                + AddAssign
                + SubAssign
                + Add<Output = P>
                + for<'b> AddAssign<&'b P>,
            ColumnCore<E, PrefixSlabWeight<P>, SlabBTree<PrefixSlabWeight<P>>, PrefixModel<X, B>>:
                PrefixSearchSpec<
                    <<X as Decoders<'static>>::D as Decode>::Item,
                    crate::spec_proofs::PrefixSpecAdapter<B>,
                >,
    {
    }

    fn assert_delta_column_and_edit<'q, L, O, B, F, S, V>()
        where
            L: for<'t> Lift<'t, W = L> + for<'t> WriteOps<'t, R = O>,
            O: for<'b> RleOps<'b>,
            B: for<'a> DeltaWrite<'a, RleModel<L>, RleReads<O>>,
            F: crate::cursor::Visitor<RleModel<L>>,
            S: crate::delta::ddomain::SpliceItems,
            V: crate::delta::ddomain::ValueItems,
            ColumnCore<RleModel<L>, SlabAgg, SlabBTree<SlabAgg>, DeltaModel<RleReads<O>, B>>:
                DeltaColumnMutSpec<F, S, V> + DeltaQuerySpec<'q>,
            DeltaEditCore<L, O, B>: DeltaEditSpec<
                Column = ColumnCore<
                    RleModel<L>,
                    SlabAgg,
                    SlabBTree<SlabAgg>,
                    DeltaModel<RleReads<O>, B>,
                >,
            >,
    {
    }

    fn assert_encoders<'a, L, C, DL>()
        where
            L: for<'s> Lift<'s, W = L>,
            C: CountsOf,
            DL: for<'s> Lift<'s, W = DL>,
            <DL as WriteOps<'static>>::R: RleOps<'static, V = Option<i64>>,
            REncoder<'a, L>: StreamingEncoderSpec<RleModel<L>>,
            BEncoder: StreamingEncoderSpec<BoolModel<C>>,
            DStream<'static, DL>: DeltaStreamSpec<RleModel<DL>>,
    {
    }

    fn assert_raw_column<'a>()
        where
            RawColumn: RawColumnSpec,
            RawColumnIter<'a>: RawColumnIterSpec<'a>,
    {
    }
}

} // verus!
