//! The RLE wire format as mathematics.
//!
//! A slab stands for a sequence of values (`Seq<V>`, nulls included). Its
//! bytes are a sequence of [`Group`]s (repeat runs, literal runs and null
//! runs), each written as a signed header and its payload:
//!
//! ```text
//!   Run(n, v)   : signed(n)  enc(v)                n >= 2
//!   Lit(vs)     : signed(-k) enc(v0) … enc(vk-1)   k = |vs| >= 1
//!   Null(n)     : signed(0)  unsigned(n)           n >= 1
//! ```
//!
//! This is the RLE column encoding of the Automerge binary format
//! specification (<https://automerge.org/automerge-binary-format-spec/>),
//! with hexane's choice of one grouping among those it allows:
//! [`canonical`] picks out the one grouping of each value sequence a
//! writer may produce (no two adjacent literals or null runs, no equal
//! values side by side across a group boundary or inside a literal, and
//! no repeat run shorter than two).
//!
//! The value type and the varint codec come in through [`RleEncoding`]:
//! what they must satisfy (encodings are prefix-free and nonempty).
//!
//! The exec code of `src/rle` is not yet tied to this model.
#![allow(clippy::len_zero)]

use vstd::prelude::*;

verus! {

/// What the RLE format needs of a column's value type `V` and its varint
/// codec: their encodings, and that those are prefix-free. The spec half
/// of what an exec value type provides.
pub trait RleEncoding {
    type V;
    /// Whether the column type allows nulls.
    spec fn nullable() -> bool;

    spec fn is_null(v: Self::V) -> bool;

    /// The encoding of a non-null value.
    spec fn enc(v: Self::V) -> Seq<u8>;

    /// The column type's null value (meaningful if it is nullable).
    spec fn null() -> Self::V;

    /// The codec's encoding of a signed integer.
    spec fn enc_signed(n: i64) -> Seq<u8>;

    /// The codec's encoding of an unsigned integer.
    spec fn enc_unsigned(n: u64) -> Seq<u8>;

    /// Value encodings are nonempty, and no two values' encodings start
    /// the same string (so they are injective and prefix-free).
    proof fn axiom_enc(v: Self::V, w: Self::V, s: Seq<u8>, t: Seq<u8>)
        ensures
            Self::enc(v).len() > 0,
            !Self::is_null(v) && !Self::is_null(w) && Self::enc(v) + s == Self::enc(w) + t ==> v == w;

    /// In a nullable column, the null value is a null. Other values may
    /// be nulls too, in the words of `is_null`: values that no column can
    /// hold, as a string too long to be in memory. A writer is never
    /// handed one (`WriteOps::cow_is_null`).
    proof fn axiom_null()
        ensures Self::nullable() ==> Self::is_null(Self::null());

    /// The same, for the codec's signed integers.
    proof fn axiom_enc_signed(a: i64, b: i64, s: Seq<u8>, t: Seq<u8>)
        ensures
            Self::enc_signed(a).len() > 0,
            Self::enc_signed(a) + s == Self::enc_signed(b) + t ==> a == b;

    /// The same, for the codec's unsigned integers.
    proof fn axiom_enc_unsigned(a: u64, b: u64, s: Seq<u8>, t: Seq<u8>)
        ensures
            Self::enc_unsigned(a).len() > 0,
            Self::enc_unsigned(a) + s == Self::enc_unsigned(b) + t ==> a == b;
}


// ── Groups ──────────────────────────────────────────────────────────────────

/// One run of a slab's encoding (for specifications only).
#[allow(dead_code)]
pub enum Group<V> {
    /// `count` copies of a non-null value.
    Run { count: nat, value: V },
    /// Values written out one by one.
    Lit { values: Seq<V> },
    /// `count` nulls.
    Null { count: nat },
}

/// The values a group stands for; `null` is the column type's null.
pub open spec fn group_values<V>(g: Group<V>, null: V) -> Seq<V> {
    match g {
        Group::Run { count, value } => Seq::new(count, |_i| value),
        Group::Lit { values } => values,
        Group::Null { count } => Seq::new(count, |_i| null),
    }
}

/// The number of values a group stands for.
pub open spec fn group_len<V>(g: Group<V>) -> nat {
    match g {
        Group::Run { count, .. } => count,
        Group::Lit { values } => values.len(),
        Group::Null { count } => count,
    }
}

/// The number of values a sequence of groups stands for.
pub open spec fn groups_len<V>(gs: Seq<Group<V>>) -> nat
    decreases gs.len(),
{
    if gs.len() == 0 { 0 } else { groups_len(gs.drop_last()) + group_len(gs.last()) }
}

/// A slab's segment count: one per repeat or null run, one per literal
/// value.
pub open spec fn group_segments<V>(g: Group<V>) -> nat {
    match g {
        Group::Lit { values } => values.len(),
        _ => 1,
    }
}

pub open spec fn groups_segments<V>(gs: Seq<Group<V>>) -> nat
    decreases gs.len(),
{
    if gs.len() == 0 { 0 } else { groups_segments(gs.drop_last()) + group_segments(gs.last()) }
}

/// The values of a sequence of groups.
pub open spec fn groups_values<V>(gs: Seq<Group<V>>, null: V) -> Seq<V>
    decreases gs.len(),
{
    if gs.len() == 0 { Seq::empty() } else { groups_values(gs.drop_last(), null) + group_values(gs.last(), null) }
}

/// The concatenated encodings of `vs`.
pub open spec fn encs<O: RleEncoding>(vs: Seq<O::V>) -> Seq<u8>
    decreases vs.len(),
{
    if vs.len() == 0 { Seq::empty() } else { encs::<O>(vs.drop_last()) + O::enc(vs.last()) }
}

/// A group's bytes.
pub open spec fn group_bytes<O: RleEncoding>(g: Group<O::V>) -> Seq<u8> {
    match g {
        Group::Run { count, value } => O::enc_signed(count as i64) + O::enc(value),
        Group::Lit { values } => O::enc_signed(-(values.len() as int) as i64) + encs::<O>(values),
        Group::Null { count } => O::enc_signed(0) + O::enc_unsigned(count as u64),
    }
}

/// A slab's bytes.
pub open spec fn groups_bytes<O: RleEncoding>(gs: Seq<Group<O::V>>) -> Seq<u8>
    decreases gs.len(),
{
    if gs.len() == 0 { Seq::empty() } else { groups_bytes::<O>(gs.drop_last()) + group_bytes::<O>(gs.last()) }
}

/// A group a writer may emit, on its own: a repeat run of at least two
/// non-null values, a nonempty literal of non-null values with no two
/// equal neighbours, or a nonempty null run in a nullable column — each
/// with a count its header can hold.
pub open spec fn group_ok<O: RleEncoding>(g: Group<O::V>) -> bool {
    match g {
        Group::Run { count, value } => 2 <= count <= i64::MAX && !O::is_null(value),
        Group::Lit { values } => {
            &&& 1 <= values.len() <= i64::MAX
            &&& forall|i: int| 0 <= i < values.len() ==> !O::is_null(#[trigger] values[i])
            &&& forall|i: int| 0 < i < values.len() ==> values[i - 1] != #[trigger] values[i]
        },
        Group::Null { count } => 1 <= count <= u64::MAX && O::nullable(),
    }
}

/// `b` may follow `a`: the two could not be one group, or regrouped.
pub open spec fn adjacent_ok<V>(a: Group<V>, b: Group<V>) -> bool {
    match (a, b) {
        (Group::Lit { .. }, Group::Lit { .. }) => false,
        (Group::Null { .. }, Group::Null { .. }) => false,
        (Group::Run { value: x, .. }, Group::Run { value: y, .. }) => x != y,
        (Group::Run { value: x, .. }, Group::Lit { values }) => x != values[0],
        (Group::Lit { values }, Group::Run { value: y, .. }) => values.last() != y,
        _ => true,
    }
}

/// The groups are the canonical encoding of their values.
pub open spec fn canonical<O: RleEncoding>(gs: Seq<Group<O::V>>) -> bool {
    &&& forall|i: int| 0 <= i < gs.len() ==> group_ok::<O>(#[trigger] gs[i])
    &&& forall|i: int| 0 < i < gs.len() ==> adjacent_ok(gs[i - 1], #[trigger] gs[i])
}

/// A repeat run's value.
pub open spec fn run_value<V>(g: Group<V>) -> V {
    match g {
        Group::Run { value, .. } => value,
        _ => arbitrary(),
    }
}

/// A literal run's header, for `k` values.
pub open spec fn lit_head<O: RleEncoding>(k: nat) -> Seq<u8> {
    O::enc_signed(-(k as int) as i64)
}

/// A group's header value.
pub open spec fn header_of<V>(g: Group<V>) -> int {
    match g {
        Group::Run { count, .. } => count as int,
        Group::Lit { values } => -(values.len() as int),
        Group::Null { .. } => 0,
    }
}

/// A group's bytes after its header.
pub open spec fn payload<O: RleEncoding>(g: Group<O::V>) -> Seq<u8> {
    match g {
        Group::Run { value, .. } => O::enc(value),
        Group::Lit { values } => encs::<O>(values),
        Group::Null { count } => O::enc_unsigned(count as u64),
    }
}

/// A canonical encoding of `data` of at most `usize::MAX` values, which
/// a slab's length can count.
#[verifier::opaque]
pub open spec fn parses<O: RleEncoding>(gs: Seq<Group<O::V>>, data: Seq<u8>) -> bool {
    &&& canonical::<O>(gs)
    &&& groups_len(gs) <= usize::MAX
    &&& groups_bytes::<O>(gs) == data
}

// ── Lemmas ──────────────────────────────────────────────────────────────────

} // verus!
