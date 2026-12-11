//! The theorems about the RLE format.
//!
//! * [`lemma_groups_unique`]: the bytes of groups a writer may emit
//!   determine the groups, so a slab parses one way only;
//! * [`lemma_canonical_unique`]: the values determine the canonical
//!   groups, so [`lemma_canonical_bytes`]: two canonical slabs of the same
//!   values are the same bytes. A column that loads saves back to the
//!   bytes it was loaded from;
//! * [`Leb128U64`]: LEB128 `u64` values, as main's `Column<u64>` writes
//!   them, meet what the format asks of a value encoding.
//!
//! Each uniqueness theorem is an induction on the groups whose steps are
//! lemmas in `lemma::rle`: no bytes (values) means no groups, and two
//! sequences with the same bytes (values) start with the same group and
//! go on alike.
use vstd::prelude::*;

use crate::spec::{
    lemma::rle::*,
    model::{leb128::*, rle::*},
    property::leb128::*,
};

verus! {

/// Writable groups are determined by their bytes.
pub proof fn lemma_groups_unique<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>)
    requires all_ok::<O>(a), all_ok::<O>(b), groups_bytes::<O>(a) == groups_bytes::<O>(b),
    ensures a == b,
    decreases a.len(),
{
    lemma_no_bytes::<O>(a);
    lemma_no_bytes::<O>(b);
    if a.len() > 0 {
        lemma_first_by_bytes::<O>(a, b);
        lemma_groups_unique::<O>(a.skip(1), b.skip(1));
        lemma_cons(a);
        lemma_cons(b);
    }
}

/// The values determine the canonical groups: two canonical sequences of
/// groups with the same values are the same.
pub proof fn lemma_canonical_unique<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>)
    requires
        canonical::<O>(a),
        canonical::<O>(b),
        groups_values(a, O::null()) == groups_values(b, O::null()),
    ensures
        a == b,
    decreases a.len(),
{
    lemma_no_values::<O>(a);
    lemma_no_values::<O>(b);
    if a.len() > 0 {
        lemma_first_by_values::<O>(a, b);
        lemma_canonical_unique::<O>(a.skip(1), b.skip(1));
        lemma_cons(a);
        lemma_cons(b);
    }
}

/// Two canonical groupings of the same values are the same bytes.
pub proof fn lemma_canonical_bytes<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>)
    requires
        canonical::<O>(a),
        canonical::<O>(b),
        groups_values(a, O::null()) == groups_values(b, O::null()),
    ensures
        groups_bytes::<O>(a) == groups_bytes::<O>(b),
{
    lemma_canonical_unique::<O>(a, b);
}

/// A column of `u64` written with LEB128 (no nulls).
pub struct Leb128U64;

impl RleEncoding for Leb128U64 {
    type V = u64;

    open spec fn nullable() -> bool {
        false
    }

    open spec fn is_null(v: u64) -> bool {
        false
    }

    open spec fn enc(v: u64) -> Seq<u8> {
        spec_encode(v as nat)
    }

    open spec fn null() -> u64 {
        0
    }

    open spec fn enc_signed(n: i64) -> Seq<u8> {
        spec_encode_signed(n as int)
    }

    open spec fn enc_unsigned(n: u64) -> Seq<u8> {
        spec_encode(n as nat)
    }

    proof fn axiom_enc(v: u64, w: u64, s: Seq<u8>, t: Seq<u8>) {
        lemma_prefix_free(v, w, s, t);
    }

    proof fn axiom_null() {
    }

    proof fn axiom_enc_signed(a: i64, b: i64, s: Seq<u8>, t: Seq<u8>) {
        lemma_prefix_free_signed(a, b, s, t);
    }

    proof fn axiom_enc_unsigned(a: u64, b: u64, s: Seq<u8>, t: Seq<u8>) {
        lemma_prefix_free(a, b, s, t);
    }
}

} // verus!
