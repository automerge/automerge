//! Proofs connecting `crate::spec`'s mathematical definitions and traits to
//! `hexane`'s verified cores.
//!
//! Nothing here is `external_body` or `assume`/`admit`; `tests/verus_tcb_audit.rs`
//! checks that this file stays 100% inside `verus!` with zero escapes.

#![allow(clippy::len_zero, clippy::too_many_arguments, dead_code)]

use crate::bool_edit::BoolModel;
use crate::bool_enc::BEncoder;
use crate::bool_wire::{CountOps, CountsOf};
use crate::btree::{SlabAgg, SlabBTree};
use crate::column::Slab;
use crate::column_core::ColumnCore;
use crate::cursor::{Insertable, ReadsAgree, RunFeed, Saves, Slabs, Visitor, Weigh};
use crate::delta::ddomain::{DeltaWrite, SpliceItem, SpliceItems, ValueItems};
use crate::delta::dedit_core::DeltaEditCore;
use crate::delta::stream::DStream;
use crate::edit_core::EditCore;
use crate::index::IndexOps;
use crate::iter_core::{Decode, Decoders, ICore};
use crate::load_core::{LoadCore, Loads};
use crate::prefix::PrefixSlabWeight;
use crate::prefix_core::PrefixOps;
use crate::prefix_search::PrefixOrd;
use crate::raw::RawColumnIter;
use crate::rle::dec::RleReads;
use crate::rle::edit::RleModel;
use crate::rle::enc::REncoder;
use crate::rle::lift::Lift;
#[cfg(verus_keep_ghost)]
use crate::rle::model::Group;
use crate::rle::model::{RleOps, WriteOps};
use crate::spec::*;
use crate::splices::Normalized;
use crate::weights::{DeltaModel, LoadWeigh, PrefixModel};
#[cfg(verus_keep_ghost)]
use crate::Splice;
use crate::{PackError, RawColumn, Run};
use std::marker::PhantomData;
use std::ops::{Add, AddAssign, Range, SubAssign};
use vstd::prelude::*;

verus! {

// ═══════════════════════════════════════════════════════════════════════════
// 1. Varint Codecs (Leb128 & Bijou64)
// ═══════════════════════════════════════════════════════════════════════════

proof fn lemma_leb128_u64_eq(v: nat)
    ensures
        crate::leb128_codec::spec_encode(v) == leb128_encode(v),
    decreases v,
{
    if v >= 128 {
        lemma_leb128_u64_eq(v / 128);
    }
}

proof fn lemma_leb128_i64_eq(v: int)
    ensures
        crate::leb128_codec::spec_encode_signed(v) == leb128_encode_signed(v),
    decreases (if v < 0 { -v } else { v }),
{
    if v < -64 || v >= 64 {
        lemma_leb128_i64_eq(v / 128);
    }
}

impl VarintCodecSpec for crate::leb128_codec::Encoded {
    type Error = crate::leb128_codec::DecodeError;

    open spec fn bytes_view(&self) -> Seq<u8> {
        self@
    }

    open spec fn spec_u64(v: nat) -> Seq<u8> {
        crate::leb128_codec::spec_encode(v)
    }

    open spec fn spec_i64(v: int) -> Seq<u8> {
        crate::leb128_codec::spec_encode_signed(v)
    }

    proof fn prefix_free_u64(a: u64, b: u64, rest_a: Seq<u8>, rest_b: Seq<u8>) {
        let ea = crate::leb128_codec::spec_encode(a as nat);
        let eb = crate::leb128_codec::spec_encode(b as nat);
        assert(ea.len() > 0) by {
            if a < 128 {
                assert(ea == seq![a as u8]);
            } else {
                assert(ea
                    == seq![(a as nat % 128 + 128) as u8]
                        + crate::leb128_codec::spec_encode(a as nat / 128));
            }
        }
        if ea + rest_a == eb + rest_b {
            let s = ea + rest_a;
            assert(ea.is_prefix_of(s)) by {
                assert(s.subrange(0, ea.len() as int) =~= ea);
            }
            assert(eb.is_prefix_of(s)) by {
                assert(s.subrange(0, eb.len() as int) =~= eb);
            }
            crate::leb128_codec::lemma_unique(a as nat, b as nat, s);
            assert(rest_a =~= s.skip(ea.len() as int));
            assert(rest_b =~= (eb + rest_b).skip(eb.len() as int));
        }
    }

    proof fn prefix_free_i64(a: i64, b: i64, rest_a: Seq<u8>, rest_b: Seq<u8>) {
        let ea = crate::leb128_codec::spec_encode_signed(a as int);
        let eb = crate::leb128_codec::spec_encode_signed(b as int);
        assert(ea.len() > 0) by {
            if -64 <= a as int && (a as int) < 64 {
                assert(ea == seq![(a as int % 128) as u8]);
            } else {
                assert(ea
                    == seq![(a as int % 128 + 128) as u8]
                        + crate::leb128_codec::spec_encode_signed(a as int / 128));
            }
        }
        if ea + rest_a == eb + rest_b {
            let s = ea + rest_a;
            assert(ea.is_prefix_of(s)) by {
                assert(s.subrange(0, ea.len() as int) =~= ea);
            }
            assert(eb.is_prefix_of(s)) by {
                assert(s.subrange(0, eb.len() as int) =~= eb);
            }
            crate::leb128_codec::lemma_unique_signed(a as int, b as int, s);
            assert(rest_a =~= s.skip(ea.len() as int));
            assert(rest_b =~= (eb + rest_b).skip(eb.len() as int));
        }
    }

    fn encode_u64(v: u64) -> (r: Self) {
        crate::leb128_codec::encode(v)
    }

    fn encode_i64(v: i64) -> (r: Self) {
        crate::leb128_codec::encode_signed(v)
    }

    fn encoded_len_u64(v: u64) -> (n: usize) {
        crate::leb128_codec::encoded_len(v)
    }

    fn encoded_len_i64(v: i64) -> (n: usize) {
        crate::leb128_codec::encoded_len_signed(v)
    }

    fn decode_u64(buf: &[u8]) -> (r: Result<(u64, usize), Self::Error>) {
        crate::leb128_codec::decode(buf)
    }

    fn decode_i64(buf: &[u8]) -> (r: Result<(i64, usize), Self::Error>) {
        crate::leb128_codec::decode_signed(buf)
    }
}

impl Leb128FormatSpec for crate::leb128_codec::Encoded {
    proof fn matches_leb128_math() {
        assert forall|v: nat| #[trigger] Self::spec_u64(v) == leb128_encode(v) by {
            lemma_leb128_u64_eq(v);
        }
        assert forall|v: int| #[trigger] Self::spec_i64(v) == leb128_encode_signed(v) by {
            lemma_leb128_i64_eq(v);
        }
    }
}

#[cfg(feature = "bijou64")]
mod bijou64_proofs {
    use super::*;

    proof fn lemma_pow256_eq(e: nat)
        ensures
            crate::bijou64::pow256(e) == bijou64_pow256(e),
        decreases e,
    {
        if e > 0 {
            lemma_pow256_eq((e - 1) as nat);
        }
    }

    proof fn lemma_offset_eq(t: nat)
        ensures
            crate::bijou64::offset(t) == bijou64_offset(t),
        decreases t,
    {
        if t > 1 {
            lemma_offset_eq((t - 1) as nat);
            lemma_pow256_eq((t - 1) as nat);
        }
    }

    proof fn lemma_be_bytes_eq(x: nat, n: nat)
        ensures
            crate::bijou64::be_bytes(x, n) == bijou64_be_bytes(x, n),
        decreases n,
    {
        if n > 0 {
            lemma_be_bytes_eq(x / 256, (n - 1) as nat);
        }
    }

    proof fn lemma_bijou64_u64_eq(v: nat)
        ensures
            crate::bijou64::spec_encode(v) == bijou64_encode(v),
    {
        lemma_offset_eq(1);
        lemma_offset_eq(2);
        lemma_offset_eq(3);
        lemma_offset_eq(4);
        lemma_offset_eq(5);
        lemma_offset_eq(6);
        lemma_offset_eq(7);
        lemma_offset_eq(8);
        let t = bijou64_tier(v);
        assert(crate::bijou64::tier(v) == t);
        if t > 0 {
            lemma_offset_eq(t);
            lemma_be_bytes_eq((v - bijou64_offset(t)) as nat, t);
        }
    }

    proof fn lemma_zigzag_in_u64(v: i64)
        ensures
            crate::bijou64::spec_zigzag(v as int) <= u64::MAX,
    {
    }

    impl VarintCodecSpec for crate::bijou64::EncodedU64 {
        type Error = crate::bijou64::DecodeError;

        open spec fn bytes_view(&self) -> Seq<u8> {
            self@
        }

        open spec fn spec_u64(v: nat) -> Seq<u8> {
            crate::bijou64::spec_encode(v)
        }

        open spec fn spec_i64(v: int) -> Seq<u8> {
            crate::bijou64::spec_encode_signed(v)
        }

        proof fn prefix_free_u64(a: u64, b: u64, rest_a: Seq<u8>, rest_b: Seq<u8>) {
            let ea = crate::bijou64::spec_encode(a as nat);
            let eb = crate::bijou64::spec_encode(b as nat);
            assert(ea.len() > 0);
            if ea + rest_a == eb + rest_b {
                let s = ea + rest_a;
                crate::bijou64::lemma_roundtrip(a as nat, rest_a);
                crate::bijou64::lemma_roundtrip(b as nat, rest_b);
                assert(a == b);
                assert(rest_a =~= s.skip(ea.len() as int));
                assert(rest_b =~= (eb + rest_b).skip(eb.len() as int));
            }
        }

        proof fn prefix_free_i64(a: i64, b: i64, rest_a: Seq<u8>, rest_b: Seq<u8>) {
            let za = crate::bijou64::spec_zigzag(a as int);
            let zb = crate::bijou64::spec_zigzag(b as int);
            lemma_zigzag_in_u64(a);
            lemma_zigzag_in_u64(b);
            let ea = crate::bijou64::spec_encode(za);
            let eb = crate::bijou64::spec_encode(zb);
            assert(ea.len() > 0);
            if ea + rest_a == eb + rest_b {
                let s = ea + rest_a;
                crate::bijou64::lemma_roundtrip(za, rest_a);
                crate::bijou64::lemma_roundtrip(zb, rest_b);
                crate::bijou64::lemma_zigzag_injective(a as int, b as int);
                assert(rest_a =~= s.skip(ea.len() as int));
                assert(rest_b =~= (eb + rest_b).skip(eb.len() as int));
            }
        }

        fn encode_u64(v: u64) -> (r: Self) {
            crate::bijou64::encoded_bytes(v)
        }

        fn encode_i64(v: i64) -> (r: Self) {
            crate::bijou64::encoded_bytes_signed(v)
        }

        fn encoded_len_u64(v: u64) -> (n: usize) {
            crate::bijou64::encoded_len(v)
        }

        fn encoded_len_i64(v: i64) -> (n: usize) {
            crate::bijou64::encoded_len_signed(v)
        }

        fn decode_u64(buf: &[u8]) -> (r: Result<(u64, usize), Self::Error>) {
            let r = crate::bijou64::decode(buf);
            proof {
                if r is Err {
                    assert forall|v: u64|
                        !(#[trigger] crate::bijou64::spec_encode(v as nat)).is_prefix_of(buf@) by {
                        let e = crate::bijou64::spec_encode(v as nat);
                        if e.is_prefix_of(buf@) {
                            let rest = buf@.skip(e.len() as int);
                            assert(buf@ =~= e + rest);
                            crate::bijou64::lemma_roundtrip(v as nat, rest);
                        }
                    }
                }
            }
            r
        }

        fn decode_i64(buf: &[u8]) -> (r: Result<(i64, usize), Self::Error>) {
            let r = crate::bijou64::decode_signed(buf);
            proof {
                if r is Err {
                    assert forall|v: i64|
                        !(#[trigger] crate::bijou64::spec_encode_signed(v as int)).is_prefix_of(
                            buf@,
                        ) by {
                        let z = crate::bijou64::spec_zigzag(v as int);
                        lemma_zigzag_in_u64(v);
                        let e = crate::bijou64::spec_encode(z);
                        if e.is_prefix_of(buf@) {
                            let rest = buf@.skip(e.len() as int);
                            assert(buf@ =~= e + rest);
                            crate::bijou64::lemma_roundtrip(z, rest);
                        }
                    }
                }
            }
            r
        }
    }

    impl Bijou64FormatSpec for crate::bijou64::EncodedU64 {
        proof fn matches_bijou64_math() {
            assert forall|v: nat| #[trigger] Self::spec_u64(v) == bijou64_encode(v) by {
                lemma_bijou64_u64_eq(v);
            }
            assert forall|v: int| #[trigger] Self::spec_i64(v) == bijou64_encode_signed(v) by {
                lemma_bijou64_u64_eq(crate::bijou64::spec_zigzag(v));
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 2. Column Wire Formats (Saves -> WireFormatSpec, RLE & Bool Math)
// ═══════════════════════════════════════════════════════════════════════════

impl<E: Saves> WireFormatSpec for E {
    type V = <E as Slabs>::V;

    open spec fn valid(bytes: Seq<u8>) -> bool {
        <E as Saves>::wire_valid(bytes)
    }

    open spec fn values(bytes: Seq<u8>) -> Seq<Self::V> {
        <E as Saves>::wire_values(bytes)
    }

    proof fn canonical_unique(a: Seq<u8>, b: Seq<u8>) {
        <E as Saves>::lemma_wire_unique(a, b);
    }
}

pub(crate) struct RleSpecAdapter<O>(PhantomData<O>);

impl<O: RleOps<'static>> RleEncodingModel for RleSpecAdapter<O> {
    type V = O::V;

    open spec fn nullable() -> bool {
        O::nullable()
    }

    open spec fn is_null(v: O::V) -> bool {
        O::is_null(v)
    }

    open spec fn null() -> O::V {
        O::null()
    }

    open spec fn enc(v: O::V) -> Seq<u8> {
        O::enc(v)
    }

    open spec fn enc_signed(n: i64) -> Seq<u8> {
        O::enc_signed(n)
    }

    open spec fn enc_unsigned(n: u64) -> Seq<u8> {
        O::enc_unsigned(n)
    }

    proof fn axiom_prefix_free(
        v: O::V,
        w: O::V,
        sa: i64,
        sb: i64,
        ua: u64,
        ub: u64,
        s: Seq<u8>,
        t: Seq<u8>,
    ) {
        O::axiom_enc(v, w, s, t);
        O::axiom_null(v);
        O::axiom_enc_signed(sa, sb, s, t);
        O::axiom_enc_unsigned(ua, ub, s, t);
    }
}

spec fn to_spec_group<V>(g: Group<V>) -> RleGroup<V> {
    match g {
        Group::Run { count, value } => RleGroup::Run { count, value },
        Group::Lit { values } => RleGroup::Lit { values },
        Group::Null { count } => RleGroup::Null { count },
    }
}

spec fn from_spec_group<V>(g: RleGroup<V>) -> Group<V> {
    match g {
        RleGroup::Run { count, value } => Group::Run { count, value },
        RleGroup::Lit { values } => Group::Lit { values },
        RleGroup::Null { count } => Group::Null { count },
    }
}

spec fn to_spec_groups<V>(gs: Seq<Group<V>>) -> Seq<RleGroup<V>> {
    gs.map_values(|g: Group<V>| to_spec_group(g))
}

spec fn from_spec_groups<V>(gs: Seq<RleGroup<V>>) -> Seq<Group<V>> {
    gs.map_values(|g: RleGroup<V>| from_spec_group(g))
}

proof fn lemma_rle_encs_eq<O: RleOps<'static>>(vs: Seq<O::V>)
    ensures
        crate::rle::model::encs::<O>(vs) == rle_value_bytes::<RleSpecAdapter<O>>(vs),
    decreases vs.len(),
{
    if vs.len() > 0 {
        lemma_rle_encs_eq::<O>(vs.drop_last());
    }
}

proof fn lemma_rle_group_eq<O: RleOps<'static>>(g: Group<O::V>)
    ensures
        from_spec_group(to_spec_group(g)) == g,
        crate::rle::model::group_len(g) == rle_group_len(to_spec_group(g)),
        crate::rle::model::group_values(g, O::null()) == rle_group_values(
            to_spec_group(g),
            O::null(),
        ),
        crate::rle::model::group_bytes::<O>(g) == rle_group_bytes::<RleSpecAdapter<O>>(
            to_spec_group(g),
        ),
        crate::rle::model::group_ok::<O>(g) == rle_group_ok::<RleSpecAdapter<O>>(to_spec_group(g)),
{
    if let Group::Lit { values } = g {
        lemma_rle_encs_eq::<O>(values);
    }
}

proof fn lemma_rle_groups_to_spec<O: RleOps<'static>>(gs: Seq<Group<O::V>>)
    ensures
        crate::rle::model::groups_len(gs) == rle_groups_len(to_spec_groups(gs)),
        crate::rle::model::groups_values(gs, O::null()) == rle_groups_values(
            to_spec_groups(gs),
            O::null(),
        ),
        crate::rle::model::groups_bytes::<O>(gs) == rle_groups_bytes::<RleSpecAdapter<O>>(
            to_spec_groups(gs),
        ),
        crate::rle::model::canonical::<O>(gs) == rle_canonical::<RleSpecAdapter<O>>(
            to_spec_groups(gs),
        ),
    decreases gs.len(),
{
    let sgs = to_spec_groups(gs);
    if gs.len() > 0 {
        assert(sgs.drop_last() =~= to_spec_groups(gs.drop_last()));
        lemma_rle_groups_to_spec::<O>(gs.drop_last());
        lemma_rle_group_eq::<O>(gs.last());
    }
    assert((forall|i: int| 0 <= i < gs.len() ==> crate::rle::model::group_ok::<O>(#[trigger] gs[i]))
        == (forall|i: int|
            0 <= i < sgs.len() ==> rle_group_ok::<RleSpecAdapter<O>>(#[trigger] sgs[i]))) by {
        if forall|i: int| 0 <= i < gs.len() ==> crate::rle::model::group_ok::<O>(#[trigger] gs[i]) {
            assert forall|i: int|
                0 <= i < sgs.len() implies rle_group_ok::<RleSpecAdapter<O>>(#[trigger] sgs[i]) by {
                lemma_rle_group_eq::<O>(gs[i]);
            }
        }
        if forall|i: int|
            0 <= i < sgs.len() ==> rle_group_ok::<RleSpecAdapter<O>>(#[trigger] sgs[i]) {
            assert forall|i: int|
                0 <= i < gs.len() implies crate::rle::model::group_ok::<O>(#[trigger] gs[i]) by {
                assert(sgs[i] == to_spec_group(gs[i]));
                lemma_rle_group_eq::<O>(gs[i]);
            }
        }
    }
    assert((forall|i: int|
        0 < i < gs.len() ==> crate::rle::model::adjacent_ok(gs[i - 1], #[trigger] gs[i]))
        == (forall|i: int| 0 < i < sgs.len() ==> rle_adjacent_ok(sgs[i - 1], #[trigger] sgs[i]))) by {
        if forall|i: int|
            0 < i < gs.len() ==> crate::rle::model::adjacent_ok(gs[i - 1], #[trigger] gs[i]) {
            assert forall|i: int|
                0 < i < sgs.len() implies rle_adjacent_ok(sgs[i - 1], #[trigger] sgs[i]) by {
                assert(crate::rle::model::adjacent_ok(gs[i - 1], gs[i]));
            }
        }
        if forall|i: int| 0 < i < sgs.len() ==> rle_adjacent_ok(sgs[i - 1], #[trigger] sgs[i]) {
            assert forall|i: int|
                0 < i < gs.len() implies crate::rle::model::adjacent_ok(
                gs[i - 1],
                #[trigger] gs[i],
            ) by {
                assert(sgs[i] == to_spec_group(gs[i]));
                assert(sgs[i - 1] == to_spec_group(gs[i - 1]));
                assert(rle_adjacent_ok(sgs[i - 1], sgs[i]));
            }
        }
    }
}

type RleStaticOps<L> = <L as WriteOps<'static>>::R;

impl<L> RleWireEquivSpec for RleModel<L> where L: for<'s> Lift<'s, W = L> {
    type Model = RleSpecAdapter<RleStaticOps<L>>;

    #[verifier::spinoff_prover]
    proof fn matches_rle_math(bytes: Seq<u8>) {
        reveal(crate::rle::model::parses);
        if crate::rle::dec::valid_slab::<RleStaticOps<L>>(bytes) {
            let gs = crate::rle::dec::slab_groups::<RleStaticOps<L>>(bytes);
            lemma_rle_groups_to_spec::<RleStaticOps<L>>(gs);
            assert(rle_parses::<RleSpecAdapter<RleStaticOps<L>>>(to_spec_groups(gs), bytes));
        }
        if rle_valid::<RleSpecAdapter<RleStaticOps<L>>>(bytes) {
            let sgs = choose|sgs: Seq<RleGroup<<RleStaticOps<L> as RleOps<'static>>::V>>|
                rle_parses::<RleSpecAdapter<RleStaticOps<L>>>(sgs, bytes);
            let gs = from_spec_groups(sgs);
            assert(to_spec_groups(gs) =~= sgs) by {
                assert forall|i: int| 0 <= i < gs.len() implies to_spec_groups(gs)[i] == #[trigger] sgs[i] by {
                    match sgs[i] {
                        RleGroup::Run { .. } | RleGroup::Lit { .. } | RleGroup::Null { .. } => {},
                    }
                }
            }
            lemma_rle_groups_to_spec::<RleStaticOps<L>>(gs);
            assert(crate::rle::model::parses::<RleStaticOps<L>>(gs, bytes));
            let gs0 = crate::rle::dec::slab_groups::<RleStaticOps<L>>(bytes);
            crate::rle::model::lemma_groups_unique::<RleStaticOps<L>>(gs0, gs);
            lemma_rle_groups_to_spec::<RleStaticOps<L>>(gs0);
            assert(to_spec_groups(gs0) == sgs);
        }
    }
}

pub(crate) struct BoolCountAdapter<K>(PhantomData<K>);

impl<K: CountOps> BoolCountModel for BoolCountAdapter<K> {
    open spec fn enc_count(n: u64) -> Seq<u8> {
        K::enc(n)
    }

    proof fn axiom_prefix_free(a: u64, b: u64, s: Seq<u8>, t: Seq<u8>) {
        K::axiom_enc(a, b, s, t);
    }
}

proof fn lemma_bool_counts_eq<K: CountOps>(cs: Seq<u64>)
    ensures
        crate::bool_wire::counts_bytes::<K>(cs) == bool_counts_bytes::<BoolCountAdapter<K>>(cs),
        crate::bool_wire::counts_len(cs) == bool_counts_len(cs),
        crate::bool_wire::counts_values(cs) == bool_counts_values(cs),
    decreases cs.len(),
{
    if cs.len() > 0 {
        lemma_bool_counts_eq::<K>(cs.drop_last());
    }
}

impl<C: CountsOf> BoolWireEquivSpec for BoolModel<C> {
    type Model = BoolCountAdapter<C::K>;

    #[verifier::spinoff_prover]
    proof fn matches_bool_math(bytes: Seq<u8>) {
        if crate::bool_wire::bool_valid::<C::K>(bytes) {
            let cs = crate::bool_wire::bool_counts::<C::K>(bytes);
            lemma_bool_counts_eq::<C::K>(cs);
            assert(bool_parses::<BoolCountAdapter<C::K>>(cs, bytes));
        }
        if bool_valid::<BoolCountAdapter<C::K>>(bytes) {
            let cs = choose|cs: Seq<u64>| bool_parses::<BoolCountAdapter<C::K>>(cs, bytes);
            lemma_bool_counts_eq::<C::K>(cs);
            assert(crate::bool_wire::bool_parses::<C::K>(cs, bytes));
            let cs0 = crate::bool_wire::bool_counts::<C::K>(bytes);
            crate::bool_wire::lemma_unique::<C::K>(cs0, cs);
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 3. Pure Sequence Equivalence Lemmas
// ═══════════════════════════════════════════════════════════════════════════

proof fn lemma_splices_produced_eq<V>(dst: Seq<V>, src: Seq<V>, sps: Seq<Splice>)
    ensures
        crate::splices::produced(dst, src, sps) == splices_produced(dst, src, sps),
    decreases sps.len(),
{
    if sps.len() > 0 {
        lemma_splices_produced_eq(dst, src, sps.drop_last());
    }
}

proof fn lemma_apply_splices_eq<V>(dst: Seq<V>, src: Seq<V>, sps: Seq<Splice>)
    ensures
        crate::splices::applied(dst, src, sps) == apply_splices(dst, src, sps),
{
    lemma_splices_produced_eq(dst, src, sps);
}

// ═══════════════════════════════════════════════════════════════════════════
// 4. ColumnCore, LoadCore, ICore, EditCore
// ═══════════════════════════════════════════════════════════════════════════

impl<E: Slabs + Saves, R: RunFeed<E>> RunSourceSpec<E> for R {
    open spec fn inv(&self) -> bool {
        RunFeed::inv(self)
    }

    open spec fn yielded(&self) -> Seq<E::V> {
        self.given()
    }

    open spec fn ended(&self) -> bool {
        RunFeed::ended(self)
    }
}

impl<E, W, I, G> ColumnSpec<E> for ColumnCore<E, W, I, G>
where
    E: Slabs + Saves,
    I: IndexOps<W>,
    G: Weigh<E, W>,
{
    open spec fn view(&self) -> Seq<E::V> {
        ColumnCore::view(self)
    }

    open spec fn ready(&self) -> bool {
        ColumnCore::ready(self)
    }

    open spec fn max_segments_spec(&self) -> usize {
        self.budget()
    }

    fn spec_new(max_segments: usize) -> (r: Self) {
        let r = ColumnCore::new(max_segments);
        proof {
            assert(r@ =~= Seq::<E::V>::empty());
        }
        r
    }

    fn spec_len(&self) -> (n: usize) {
        self.len()
    }

    fn spec_save_to(&self, out: &mut Vec<u8>) -> (r: Range<usize>) {
        self.save_to(out)
    }
}

impl<E, X, W, I, G, F, R> ColumnMutSpec<E, X, F, R> for ColumnCore<E, W, I, G>
where
    E: Slabs + Saves + for<'a> ReadsAgree<'a, X>,
    X: for<'a> Decoders<'a, Tail = E::Tail>,
    I: IndexOps<W>,
    G: Weigh<E, W>,
    F: Visitor<E>,
    R: RunFeed<E>,
{
    fn spec_splice(
        &mut self,
        at: usize,
        del: usize,
        visitor: &mut F,
        feed: &mut R,
    ) -> (inserted: Ghost<Seq<E::V>>) {
        self.splice(at, del, visitor, feed)
    }

    fn spec_copy_ranges(
        &mut self,
        list: &Normalized,
        src: &mut Self,
        invert: bool,
        visitor: &mut F,
    ) {
        let ghost d0 = self@;
        let ghost s0 = src@;
        self.copy::<X, F>(list, src, invert, visitor);
        proof {
            lemma_apply_splices_eq(d0, s0, list.seen());
        }
    }
}

impl<'a, E, X, W, I, G, LD> LoadSpec<'a, E, I> for LoadCore<'a, E, X, W, G, LD>
where
    E: ReadsAgree<'a, X> + Saves,
    X: Decoders<'a, Tail = <E as Slabs>::Tail>,
    I: IndexOps<W>,
    G: LoadWeigh<'a, E, X, W>,
    LD: Loads<'a, E, X>,
{
    type Column = ColumnCore<E, W, I, G>;
    type ReadItem = <X::D as Decode>::Item;

    open spec fn inv(&self) -> bool {
        LoadCore::inv(self)
    }

    open spec fn input(&self) -> Seq<u8> {
        self.ld.data()
    }

    open spec fn pulled(&self) -> Seq<Self::ReadItem> {
        self.ld.pulled()
    }

    fn spec_start(data: &'a [u8], max_segments: usize) -> (l: Self) {
        let l: Self = LoadCore::start(data, max_segments);
        proof {
            assert(l.ld.pulled() =~= Seq::<Self::ReadItem>::empty());
        }
        l
    }

    fn spec_step(&mut self) -> (r: Result<Option<Run<Self::ReadItem>>, PackError>) {
        self.next_run()
    }

    fn spec_finish(
        self,
        max_segments: usize,
        expected: Option<usize>,
        lo: i64,
        hi: i64,
    ) -> (r: Result<Self::Column, PackError>) {
        self.finish::<I>(max_segments, expected, lo, hi)
    }
}

impl<V, P: crate::iter_core::Probe<V>> ProbeSpec<V> for P {
    open spec fn cmp_target(&self, v: V) -> int {
        self.side(v)
    }
}

impl<'a, E, X, W, I, G, N, M> ColumnRemapSpec<'a, E, X, N, M> for ColumnCore<E, W, I, G>
where
    E: Slabs + Saves + ReadsAgree<'a, X>,
    X: Decoders<'a, Tail = E::Tail>,
    I: IndexOps<W>,
    G: Weigh<E, W>,
    N: crate::remap::Encodes<E>,
    M: crate::remap::Mapping<<X::D as Decode>::Item, N::In>,
{
    type ReadItem = <X::D as Decode>::Item;
    type Mapped = N::In;

    open spec fn read_vals(&self) -> Seq<Self::ReadItem> {
        crate::iter_core::vals_of::<X>(self.slabs_spec())
    }

    open spec fn maps_item(m: &M, input: Self::ReadItem, output: Self::Mapped) -> bool {
        m.maps(input, output)
    }

    open spec fn mapped_val(output: Self::Mapped) -> E::V {
        N::val(output)
    }

    fn spec_remap(&'a self, m: &M) -> (r: (Self, Ghost<Seq<Self::Mapped>>)) {
        self.remap::<X, N, M>(m)
    }
}

impl<'a, E, X, W, I, G, P>
    ColumnReadSpec<'a, E, X, <X::D as Decode>::Item, P>
    for ColumnCore<E, W, I, G>
where
    E: Slabs + Saves + ReadsAgree<'a, X>,
    X: Decoders<'a, Tail = E::Tail>,
    I: IndexOps<W>,
    G: Weigh<E, W>,
    P: crate::iter_core::Probe<<X::D as Decode>::Item>,
{
    type Iter = ICore<X::D>;

    open spec fn slabs_view(&self) -> Seq<Slab<E::Tail>> {
        self.slabs_spec()
    }

    open spec fn read_vals(&self) -> Seq<<X::D as Decode>::Item> {
        crate::iter_core::vals_of::<X>(self.slabs_spec())
    }

    open spec fn own_read(v: <X::D as Decode>::Item) -> E::V {
        E::own(v)
    }

    fn spec_reader(&'a self, start: usize, end: usize) -> (it: Self::Iter) {
        self.reader::<X>(start, end)
    }

    fn spec_iter_nth(&'a self, it: &mut Self::Iter, n: usize) -> (r: Option<<X::D as Decode>::Item>) {
        self.lemma_column();
        let slabs = self.slabs();
        let index = self.index();
        let find = |t: usize| -> (r: (usize, usize))
            requires
                index.ok(),
                crate::index::wlens::<W, I>(index.ws()) == crate::cursor::slab_lens(slabs@),
            ensures
                crate::iter_core::find_ok(slabs@, t, r),
            {
                let r = index.ix_find(t);
                proof {
                    assert(index.ws().map_values(|w: W| I::wlen(w))
                        =~= crate::index::wlens::<W, I>(index.ws()));
                }
                if r.0 >= slabs.len() {
                    (slabs.len(), 0)
                } else {
                    r
                }
            };
        let start_of = |i: usize| -> (n: usize)
            requires
                index.ok(),
                crate::index::wlens::<W, I>(index.ws()) == crate::cursor::slab_lens(slabs@),
                i <= slabs@.len(),
            ensures
                n == crate::fenwick::sum(crate::cursor::slab_lens(slabs@), 0, i as int),
            {
                let n = index.ix_before(i);
                proof {
                    assert(index.ws().map_values(|w: W| I::wlen(w))
                        =~= crate::index::wlens::<W, I>(index.ws()));
                }
                n
            };
        it.nth::<X, _, _>(slabs, n, &find, &start_of)
    }

    fn spec_iter_advance_to(&'a self, it: &mut Self::Iter, target: usize) {
        self.lemma_column();
        let slabs = self.slabs();
        let index = self.index();
        let find = |t: usize| -> (r: (usize, usize))
            requires
                index.ok(),
                crate::index::wlens::<W, I>(index.ws()) == crate::cursor::slab_lens(slabs@),
            ensures
                crate::iter_core::find_ok(slabs@, t, r),
            {
                let r = index.ix_find(t);
                proof {
                    assert(index.ws().map_values(|w: W| I::wlen(w))
                        =~= crate::index::wlens::<W, I>(index.ws()));
                }
                if r.0 >= slabs.len() {
                    (slabs.len(), 0)
                } else {
                    r
                }
            };
        let start_of = |i: usize| -> (n: usize)
            requires
                index.ok(),
                crate::index::wlens::<W, I>(index.ws()) == crate::cursor::slab_lens(slabs@),
                i <= slabs@.len(),
            ensures
                n == crate::fenwick::sum(crate::cursor::slab_lens(slabs@), 0, i as int),
            {
                let n = index.ix_before(i);
                proof {
                    assert(index.ws().map_values(|w: W| I::wlen(w))
                        =~= crate::index::wlens::<W, I>(index.ws()));
                }
                n
            };
        it.advance_to::<X, _, _>(slabs, target, &find, &start_of)
    }

    fn spec_iter_shift(&'a self, it: &mut Self::Iter, start: usize, end: usize) {
        self.lemma_column();
        let slabs = self.slabs();
        let index = self.index();
        let find = |t: usize| -> (r: (usize, usize))
            requires
                index.ok(),
                crate::index::wlens::<W, I>(index.ws()) == crate::cursor::slab_lens(slabs@),
            ensures
                crate::iter_core::find_ok(slabs@, t, r),
            {
                let r = index.ix_find(t);
                proof {
                    assert(index.ws().map_values(|w: W| I::wlen(w))
                        =~= crate::index::wlens::<W, I>(index.ws()));
                }
                if r.0 >= slabs.len() {
                    (slabs.len(), 0)
                } else {
                    r
                }
            };
        let start_of = |i: usize| -> (n: usize)
            requires
                index.ok(),
                crate::index::wlens::<W, I>(index.ws()) == crate::cursor::slab_lens(slabs@),
                i <= slabs@.len(),
            ensures
                n == crate::fenwick::sum(crate::cursor::slab_lens(slabs@), 0, i as int),
            {
                let n = index.ix_before(i);
                proof {
                    assert(index.ws().map_values(|w: W| I::wlen(w))
                        =~= crate::index::wlens::<W, I>(index.ws()));
                }
                n
            };
        it.shift::<X, _, _>(slabs, start, end, &find, &start_of)
    }

    fn spec_iter_seek_value(&'a self, it: &mut Self::Iter, probe: &P) -> (r: (usize, usize)) {
        self.lemma_column();
        let slabs = self.slabs();
        let index = self.index();
        let ghost w0 = it.out::<X>(slabs@);
        let find = |t: usize| -> (r: (usize, usize))
            requires
                index.ok(),
                crate::index::wlens::<W, I>(index.ws()) == crate::cursor::slab_lens(slabs@),
            ensures
                crate::iter_core::find_ok(slabs@, t, r),
            {
                let r = index.ix_find(t);
                proof {
                    assert(index.ws().map_values(|w: W| I::wlen(w))
                        =~= crate::index::wlens::<W, I>(index.ws()));
                }
                if r.0 >= slabs.len() {
                    (slabs.len(), 0)
                } else {
                    r
                }
            };
        let start_of = |i: usize| -> (n: usize)
            requires
                index.ok(),
                crate::index::wlens::<W, I>(index.ws()) == crate::cursor::slab_lens(slabs@),
                i <= slabs@.len(),
            ensures
                n == crate::fenwick::sum(crate::cursor::slab_lens(slabs@), 0, i as int),
            {
                let n = index.ix_before(i);
                proof {
                    assert(index.ws().map_values(|w: W| I::wlen(w))
                        =~= crate::index::wlens::<W, I>(index.ws()));
                }
                n
            };
        proof {
            if is_sorted_by(*probe, w0) {
                assert forall|i: int, j: int| 0 <= i <= j < w0.len() implies #[trigger] probe.side(w0[i])
                    <= #[trigger] probe.side(w0[j]) by {
                    if i < j {
                        assert(probe.cmp_target(w0[i]) <= probe.cmp_target(w0[j]));
                    }
                }
            }
        }
        it.seek_value::<X, P, _, _>(slabs, probe, &find, &start_of)
    }

    fn spec_suspend_and_resume(&'a self, it: &Self::Iter) -> (resumed: Option<Self::Iter>) {
        self.lemma_column();
        let slabs = self.slabs();
        let index = self.index();
        let (si, consumed, pos, n) = it.suspended::<X>(slabs);
        let resumed = ICore::resume::<X, W, I>(slabs, index, si, consumed, pos, n);
        proof {
            it.lemma_resumed::<X>(resumed->Some_0, slabs@);
        }
        resumed
    }
}

impl<'a, X: Decoders<'a>> IterSpec<'a, X> for ICore<X::D> {
    type Item = <X::D as Decode>::Item;
    type Slab = Slab<X::Tail>;

    open spec fn wf(&self, slabs: Seq<Self::Slab>) -> bool {
        ICore::wf::<X>(self, slabs)
    }

    open spec fn col_vals(slabs: Seq<Self::Slab>) -> Seq<Self::Item> {
        crate::iter_core::vals_of::<X>(slabs)
    }

    open spec fn pos_spec(&self) -> usize {
        self.pos
    }

    open spec fn remaining_spec(&self, slabs: Seq<Self::Slab>) -> Seq<Self::Item> {
        self.out::<X>(slabs)
    }

    fn spec_next(&mut self, slabs: &'a [Self::Slab]) -> (r: Option<Self::Item>) {
        self.next::<X>(slabs)
    }

    fn spec_next_run_max(&mut self, slabs: &'a [Self::Slab], max: usize) -> (r: Option<
        Run<Self::Item>,
    >) {
        self.next_run_max::<X>(slabs, max)
    }
}

impl<E, W, I, G, F, Ins> EditSpec<E, F, Ins> for EditCore<E, W, I, G>
where
    E: Slabs + Saves,
    I: IndexOps<W>,
    G: Weigh<E, W>,
    F: Visitor<E>,
    Ins: Insertable<E>,
{
    type Column = ColumnCore<E, W, I, G>;

    open spec fn inv(&self) -> bool {
        EditCore::inv(self)
    }

    open spec fn orig_vals(&self) -> Seq<E::V> {
        EditCore::orig_vals(self)
    }

    open spec fn pos_spec(&self) -> int {
        self.at()
    }

    open spec fn written(&self) -> Seq<E::V> {
        EditCore::written(self)
    }

    open spec fn ins_val(x: &Ins) -> E::V {
        x.val()
    }

    fn spec_begin(col: &mut Self::Column, at: usize) -> (e: Self) {
        EditCore::begin(col, at)
    }

    fn spec_advance(&mut self, n: usize, visitor: &mut F) -> (jumped: usize) {
        self.advance_with(n, visitor)
    }

    fn spec_insert(&mut self, x: Ins, n: usize) {
        self.insert(x, n)
    }

    fn spec_delete(&mut self, n: usize, visitor: &mut F) {
        self.delete_with(n, visitor)
    }

    fn spec_end(self, col: &mut Self::Column) {
        self.end(col)
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 5. PrefixColumnSpec & PrefixSearchSpec
// ═══════════════════════════════════════════════════════════════════════════

pub(crate) struct PrefixSpecAdapter<B>(PhantomData<B>);

impl<V: Copy, B: PrefixOps<V>> PrefixModelSpec<V> for PrefixSpecAdapter<B> {
    type P = B::P;

    open spec fn zero() -> B::P {
        crate::btree::prefix_zero()
    }

    open spec fn add(a: B::P, b: B::P) -> B::P {
        crate::btree::prefix_add(a, b)
    }

    open spec fn contrib(v: V) -> B::P {
        B::contrib(v)
    }

    proof fn axiom_monoid(a: B::P, b: B::P, c: B::P) {
        crate::btree::axiom_prefix_add(a, b, c);
    }
}

impl<V: Copy, B: PrefixOrd<V>> UnsignedPrefixModelSpec<V> for PrefixSpecAdapter<B> {
    open spec fn as_nat(p: B::P) -> nat {
        crate::prefix_search::pnum(p)
    }

    open spec fn max_nat() -> nat {
        crate::prefix_search::pmax::<B::P>()
    }
}

proof fn lemma_prefix_vsum_eq<V: Copy, B: PrefixOps<V>>(vs: Seq<V>)
    ensures
        crate::prefix_core::vsum::<V, B>(vs) == prefix_sum::<V, PrefixSpecAdapter<B>>(vs),
    decreases vs.len(),
{
    if vs.len() > 0 {
        lemma_prefix_vsum_eq::<V, B>(vs.drop_last());
    }
}

proof fn lemma_prefix_nsum_eq<V: Copy, B: PrefixOrd<V>>(vs: Seq<V>)
    ensures
        crate::prefix_search::nsum::<V, B>(vs) == prefix_nat_sum::<V, PrefixSpecAdapter<B>>(vs),
    decreases vs.len(),
{
    if vs.len() > 0 {
        lemma_prefix_nsum_eq::<V, B>(vs.drop_last());
    }
}

impl<E, X, B, P>
    PrefixColumnSpec<<<X as Decoders<'static>>::D as Decode>::Item, PrefixSpecAdapter<B>>
    for ColumnCore<E, PrefixSlabWeight<P>, SlabBTree<PrefixSlabWeight<P>>, PrefixModel<X, B>>
where
    E: Slabs + for<'a> ReadsAgree<'a, X>,
    X: for<'a> Decoders<'a, Tail = E::Tail>,
    B: for<'a> PrefixOps<<<X as Decoders<'a>>::D as Decode>::Item, P = P>,
    P: Clone
        + Default
        + std::fmt::Debug
        + AddAssign
        + SubAssign
        + Add<Output = P>
        + for<'b> AddAssign<&'b P>,
{
    open spec fn items_view(&self) -> Seq<<<X as Decoders<'static>>::D as Decode>::Item> {
        crate::iter_core::vals_of::<X>(self.slabs_spec())
    }

    fn spec_prefix_before(&self, index: usize) -> (r: P) {
        let r = self.prefix_before(index);
        proof {
            let b = crate::prefix_core::before::<X>(self.slabs_spec(), index as int);
            assert(b == prefix_before_seq(self.items_view(), index as int));
            lemma_prefix_vsum_eq::<StaticItem<X>, B>(b);
        }
        r
    }

    fn spec_sum_range(&self, start: usize, end: usize) -> (r: P) {
        let r = self.sum_range(start, end);
        proof {
            let bs = crate::prefix_core::before::<X>(self.slabs_spec(), start as int);
            let be = crate::prefix_core::before::<X>(self.slabs_spec(), end as int);
            lemma_prefix_vsum_eq::<StaticItem<X>, B>(bs);
            lemma_prefix_vsum_eq::<StaticItem<X>, B>(be);
        }
        r
    }
}

type StaticItem<X> = <<X as Decoders<'static>>::D as Decode>::Item;

impl<E, X, B, P>
    PrefixSearchSpec<StaticItem<X>, PrefixSpecAdapter<B>>
    for ColumnCore<E, PrefixSlabWeight<P>, SlabBTree<PrefixSlabWeight<P>>, PrefixModel<X, B>>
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
{
    fn spec_index_for_prefix(&self, target: P) -> (r: usize) {
        let r = self.index_for_prefix(target);
        proof {
            let v = self.items_view();
            lemma_prefix_nsum_eq::<StaticItem<X>, B>(v);
            if prefix_nat_sum::<StaticItem<X>, PrefixSpecAdapter<B>>(v)
                <= <PrefixSpecAdapter<B> as UnsignedPrefixModelSpec<StaticItem<X>>>::max_nat()
            {
                assert forall|i: int| 0 <= i < r && i <= v.len() implies prefix_nat_sum::<
                    StaticItem<X>,
                    PrefixSpecAdapter<B>,
                >(#[trigger] v.take(i))
                    < crate::prefix_search::pnum(target) by {
                    lemma_prefix_nsum_eq::<StaticItem<X>, B>(v.take(i));
                    assert(crate::prefix_search::nsum::<StaticItem<X>, B>(v.take(i))
                        < crate::prefix_search::pnum(target));
                }
                if r <= v.len() {
                    lemma_prefix_nsum_eq::<StaticItem<X>, B>(v.take(r as int));
                }
            }
        }
        r
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 6. DeltaColumnSpec, DeltaColumnMutSpec & DeltaEditSpec
// ═══════════════════════════════════════════════════════════════════════════

proof fn lemma_delta_psum_eq(ds: Seq<Option<i64>>)
    ensures
        crate::delta::agg::psum(ds) == delta_psum(ds),
    decreases ds.len(),
{
    if ds.len() > 0 {
        lemma_delta_psum_eq(ds.drop_last());
    }
}

proof fn lemma_realize_deltas_eq(ds: Seq<Option<i64>>)
    ensures
        crate::delta::dedit::rz(0, ds) == realize_deltas(ds),
{
    assert(crate::delta::dedit::rz(0, ds) =~= realize_deltas(ds)) by {
        assert forall|i: int| 0 <= i < ds.len() implies crate::delta::dedit::rz(0, ds)[i]
            == #[trigger] realize_deltas(ds)[i] by {
            lemma_delta_psum_eq(ds.take(i));
        }
    }
}

proof fn lemma_steps_fit_eq(ds: Seq<Option<i64>>)
    requires
        crate::delta::agg::steps_fit(ds),
    ensures
        delta_domain_ok(ds),
{
    assert forall|i: int, j: int|
        0 <= i <= j <= ds.len() implies i64::MIN <= #[trigger] (delta_psum(ds.take(j)) - delta_psum(
            ds.take(i),
        )) <= i64::MAX by {
        lemma_delta_psum_eq(ds.take(i));
        lemma_delta_psum_eq(ds.take(j));
        assert(crate::btree::in_i64(crate::delta::agg::pdiff(ds, i, j)));
    }
}

impl<L, O, B> DeltaColumnSpec
    for ColumnCore<RleModel<L>, SlabAgg, SlabBTree<SlabAgg>, DeltaModel<RleReads<O>, B>>
where
    L: for<'t> Lift<'t, W = L> + for<'t> WriteOps<'t, R = O>,
    O: for<'b> RleOps<'b>,
    B: for<'a> DeltaWrite<'a, RleModel<L>, RleReads<O>>,
{
    open spec fn stored_deltas(&self) -> Seq<Option<i64>> {
        self@.map_values(
            |o: <O as RleOps<'static>>::V| <B as DeltaWrite<'static, RleModel<L>, RleReads<O>>>::dvo(o),
        )
    }

    open spec fn ready(&self) -> bool {
        ColumnCore::ready(self)
    }

    open spec fn max_segments_spec(&self) -> usize {
        self.budget()
    }

    #[inline(always)]
    fn domain_invariant(&self) {
        self.lemma_column();
        proof {
            let s = self.slabs_spec();
            crate::cursor::lemma_lens_ok::<RleModel<L>, RleReads<O>>(s);
            crate::delta::ddomain::lemma_dslabs_own::<RleModel<L>, RleReads<O>, B>(s);
            assert(self.stored_deltas() =~= crate::delta::ddomain::dslabs::<RleReads<O>, B>(s));
            lemma_steps_fit_eq(self.stored_deltas());
        }
    }
}

impl<L, O, B, F, S, V> DeltaColumnMutSpec<F, S, V>
    for ColumnCore<RleModel<L>, SlabAgg, SlabBTree<SlabAgg>, DeltaModel<RleReads<O>, B>>
where
    L: for<'t> Lift<'t, W = L> + for<'t> WriteOps<'t, R = O>,
    O: for<'b> RleOps<'b>,
    B: for<'a> DeltaWrite<'a, RleModel<L>, RleReads<O>>,
    F: Visitor<RleModel<L>>,
    S: SpliceItems,
    V: ValueItems,
{
    open spec fn splice_items_vals(taken: Seq<SpliceItem>) -> Seq<Option<i64>> {
        crate::delta::ddomain::items_vals(taken)
    }

    fn spec_splice_delta(
        &mut self,
        at: usize,
        del: usize,
        items: Option<S>,
        min: i64,
        max: i64,
        visitor: &mut F,
    ) -> (taken: Ghost<Seq<SpliceItem>>) {
        proof {
            lemma_realize_deltas_eq(self.stored_deltas());
        }
        let taken = self.splice_delta(at, del, items, min, max, visitor);
        proof {
            lemma_realize_deltas_eq(old(self).stored_deltas());
            lemma_realize_deltas_eq(self.stored_deltas());
        }
        taken
    }

    fn spec_fill_delta(
        &mut self,
        items: V,
        min: i64,
        max: i64,
        visitor: &mut F,
    ) -> (taken: Ghost<Seq<Option<i64>>>) {
        proof {
            lemma_realize_deltas_eq(self.stored_deltas());
        }
        let taken = self.fill_delta(items, min, max, visitor);
        proof {
            lemma_realize_deltas_eq(self.stored_deltas());
        }
        taken
    }

    fn spec_copy_delta(
        &mut self,
        list: &Normalized,
        src: &mut Self,
        min: i64,
        max: i64,
        invert: bool,
        visitor: &mut F,
    ) {
        let ghost d0 = crate::delta::ddomain::rvals::<RleModel<L>, RleReads<O>, B>(self@);
        let ghost s0 = crate::delta::ddomain::rvals::<RleModel<L>, RleReads<O>, B>(src@);
        crate::delta::dcopy::copy(self, list, src, invert, min, max, visitor);
        proof {
            lemma_realize_deltas_eq(old(self).stored_deltas());
            lemma_realize_deltas_eq(old(src).stored_deltas());
            lemma_realize_deltas_eq(self.stored_deltas());
            lemma_apply_splices_eq(d0, s0, list.seen());
        }
    }
}

impl<'a, L, O, B> DeltaQuerySpec<'a>
    for ColumnCore<RleModel<L>, SlabAgg, SlabBTree<SlabAgg>, DeltaModel<RleReads<O>, B>>
where
    L: for<'t> Lift<'t, W = L> + for<'t> WriteOps<'t, R = O>,
    O: for<'b> RleOps<'b>,
    B: for<'c> DeltaWrite<'c, RleModel<L>, RleReads<O>>,
{
    #[verifier::spinoff_prover]
    fn spec_delta_get(&'a self, index: usize) -> (r: Option<Option<i64>>) {
        let _ = self.index();
        self.lemma_column();
        let len = self.len();
        let (slabs, ix) = self.delta_parts();
        let mut core = self.reader::<RleReads<O>>(0, len);
        let mut running: i64 = 0;
        proof {
            assert(crate::prefix_core::before::<RleReads<O>>(slabs@, 0)
                =~= Seq::<<O as RleOps<'a>>::V>::empty());
            assert(crate::delta::diter::dbefore::<RleReads<O>, B>(slabs@, 0)
                =~= Seq::<Option<i64>>::empty());
            crate::delta::diter::lemma_crop(0);
            crate::delta::ddomain::lemma_dslabs_own::<RleModel<L>, RleReads<O>, B>(slabs@);
            lemma_realize_deltas_eq(self.stored_deltas());
        }
        let r = crate::delta::diter::d_nth::<RleReads<O>, B>(&mut core, slabs, Some(ix), index, &mut running);
        proof {
            let raw = crate::iter_core::vals_of::<RleReads<O>>(slabs@);
            let ds = crate::delta::ddomain::dslabs::<RleReads<O>, B>(slabs@);
            assert(self.stored_deltas() =~= ds);
            assert(raw.subrange(0, len as int) =~= raw);
            if index < raw.len() {
                assert(crate::delta::agg::deltas_of::<_, B>(raw.take(index as int))
                    =~= ds.take(index as int));
                lemma_delta_psum_eq(ds.take(index as int));
                assert(crate::delta::diter::realized_at::<_, B>(raw, 0, index as int)
                    == realize_deltas(ds)[index as int]);
            }
        }
        r
    }

    #[verifier::spinoff_prover]
    fn spec_delta_scan_range(&'a self, lo: i64, hi: i64) -> (r: Option<(usize, i64)>) {
        let _ = self.index();
        self.lemma_column();
        let len = self.len();
        let (slabs, ix) = self.delta_parts();
        let mut core = self.reader::<RleReads<O>>(0, len);
        let mut running: i64 = 0;
        proof {
            assert(crate::prefix_core::before::<RleReads<O>>(slabs@, 0)
                =~= Seq::<<O as RleOps<'a>>::V>::empty());
            assert(crate::delta::diter::dbefore::<RleReads<O>, B>(slabs@, 0)
                =~= Seq::<Option<i64>>::empty());
            crate::delta::diter::lemma_crop(0);
            crate::delta::ddomain::lemma_dslabs_own::<RleModel<L>, RleReads<O>, B>(slabs@);
        }
        let r = crate::delta::dscan::d_scan::<RleReads<O>, B>(&mut core, slabs, Some(ix), &mut running, lo, hi);
        proof {
            let raw = crate::iter_core::vals_of::<RleReads<O>>(slabs@);
            let ds = crate::delta::ddomain::dslabs::<RleReads<O>, B>(slabs@);
            assert(self.stored_deltas() =~= ds);
            assert(raw.subrange(0, len as int) =~= raw);
            let vals = self.realized_values();
            assert forall|j: int| 0 <= j < vals.len() implies {
                let h = crate::delta::dfind::col_hit::<RleReads<O>, B>(slabs@, lo as int, hi as int, j);
                &&& h == delta_in_range(#[trigger] vals[j], lo, hi)
                &&& (<B as crate::delta::agg::DeltaOps<_>>::dv(raw[j]) is Some ==> vals[j]
                    == Some(crate::delta::dseek::rsum::<RleReads<O>, B>(slabs@, j + 1) as i64))
            } by {
                crate::delta::dseek::lemma_sums_fit::<RleReads<O>, B>(ix@, slabs@, j + 1);
                assert(ds[j] == <B as crate::delta::agg::DeltaOps<_>>::dv(raw[j]));
                assert(crate::delta::agg::deltas_of::<_, B>(raw.take(j + 1)) =~= ds.take(j + 1));
                assert(crate::delta::agg::deltas_of::<_, B>(raw.take(j)) =~= ds.take(j));
                assert(ds.take(j + 1) =~= ds.take(j).push(ds[j]));
                crate::delta::agg::lemma_push(ds.take(j), ds[j]);
                lemma_delta_psum_eq(ds.take(j));
                let s1 = crate::delta::dseek::rsum::<RleReads<O>, B>(slabs@, j + 1);
                assert(crate::btree::in_i64(s1));
                crate::delta::diter::lemma_crop(s1);
            }
        }
        r
    }

    #[verifier::spinoff_prover]
    fn spec_delta_scope_to_value(&'a self, target: i64) -> (r: (usize, usize)) {
        let _ = self.index();
        self.lemma_column();
        let len = self.len();
        let (slabs, ix) = self.delta_parts();
        let mut core = self.reader::<RleReads<O>>(0, len);
        let mut running: i64 = 0;
        proof {
            assert(crate::prefix_core::before::<RleReads<O>>(slabs@, 0)
                =~= Seq::<<O as RleOps<'a>>::V>::empty());
            assert(crate::delta::diter::dbefore::<RleReads<O>, B>(slabs@, 0)
                =~= Seq::<Option<i64>>::empty());
            crate::delta::diter::lemma_crop(0);
            crate::delta::ddomain::lemma_dslabs_own::<RleModel<L>, RleReads<O>, B>(slabs@);
        }
        let r = crate::delta::dseek::d_seek::<RleReads<O>, B>(&mut core, slabs, Some(ix), &mut running, target);
        proof {
            let raw = crate::iter_core::vals_of::<RleReads<O>>(slabs@);
            let ds = crate::delta::ddomain::dslabs::<RleReads<O>, B>(slabs@);
            assert(self.stored_deltas() =~= ds);
            assert(raw.subrange(0, len as int) =~= raw);
            let vals = self.realized_values();
            assert forall|j: int| 0 <= j < vals.len() implies {
                let rvj = crate::delta::dseek::rv::<RleReads<O>, B>(slabs@, j);
                &&& match #[trigger] vals[j] {
                    Some(v) => rvj == Some(v as int),
                    None => rvj is None,
                }
                &&& match #[trigger] crate::delta::dseek::rv::<RleReads<O>, B>(slabs@, j) {
                    Some(x) => crate::btree::in_i64(x) && vals[j] == Some(x as i64),
                    None => vals[j] is None,
                }
            } by {
                crate::delta::dseek::lemma_sums_fit::<RleReads<O>, B>(ix@, slabs@, j + 1);
                assert(ds[j] == <B as crate::delta::agg::DeltaOps<_>>::dv(raw[j]));
                assert(crate::delta::agg::deltas_of::<_, B>(raw.take(j + 1)) =~= ds.take(j + 1));
                assert(crate::delta::agg::deltas_of::<_, B>(raw.take(j)) =~= ds.take(j));
                assert(ds.take(j + 1) =~= ds.take(j).push(ds[j]));
                crate::delta::agg::lemma_push(ds.take(j), ds[j]);
                lemma_delta_psum_eq(ds.take(j));
                let s1 = crate::delta::dseek::rsum::<RleReads<O>, B>(slabs@, j + 1);
                assert(crate::btree::in_i64(s1));
                crate::delta::diter::lemma_crop(s1);
            }
            if delta_is_sorted(vals) {
                assert(crate::delta::dseek::dsorted::<RleReads<O>, B>(slabs@, 0, vals.len() as int)) by {
                    assert forall|i: int, j: int| 0 <= i <= j < vals.len() implies !crate::delta::dseek::below(
                        #[trigger] crate::delta::dseek::rv::<RleReads<O>, B>(slabs@, j),
                        #[trigger] crate::delta::dseek::rv::<RleReads<O>, B>(slabs@, i),
                    ) by {
                        assert(!delta_below(vals[j], vals[i]));
                    }
                }
                assert forall|k: int| #![trigger vals[k]] 0 <= k < vals.len() implies {
                    &&& (k < r.0) == delta_below(vals[k], Some(target))
                    &&& (k < r.1) == !delta_below(Some(target), vals[k])
                } by {
                    let rvk = crate::delta::dseek::rv::<RleReads<O>, B>(slabs@, k);
                    assert((k < r.0) == crate::delta::dseek::below(rvk, Some(target as int)));
                    assert((k < r.1) == !crate::delta::dseek::below(Some(target as int), rvk));
                }
            }
        }
        r
    }
}

impl<L, O, B> DeltaEditSpec for DeltaEditCore<L, O, B>
where
    L: for<'t> Lift<'t, W = L> + for<'t> WriteOps<'t, R = O>,
    O: for<'b> RleOps<'b>,
    B: for<'a> DeltaWrite<'a, RleModel<L>, RleReads<O>>,
{
    type Column = ColumnCore<RleModel<L>, SlabAgg, SlabBTree<SlabAgg>, DeltaModel<RleReads<O>, B>>;

    open spec fn inv(&self) -> bool {
        DeltaEditCore::inv(self) && self.edit.held()
    }

    open spec fn orig_values(&self) -> Seq<Option<i64>> {
        self.rorig()
    }

    open spec fn pos_spec(&self) -> int {
        self.at()
    }

    open spec fn written_values(&self) -> Seq<Option<i64>> {
        self.rwritten()
    }

    fn spec_begin(col: &mut Self::Column, at: usize) -> (e: Self) {
        let e = DeltaEditCore::begin(col, at);
        proof {
            lemma_realize_deltas_eq(old(col).stored_deltas());
        }
        e
    }

    fn spec_advance(&mut self, n: usize) {
        proof {
            assert(self.rorig().len() == self.edit.orig_vals().len());
        }
        self.advance(n);
    }

    fn spec_insert_value(&mut self, v: i64, n: usize) {
        self.insert_value(v, n);
    }

    fn spec_insert_nulls(&mut self, n: usize) {
        self.insert_nulls(n);
    }

    fn spec_delete(&mut self, n: usize) {
        proof {
            assert(self.rorig().len() == self.edit.orig_vals().len());
        }
        self.delete(n);
    }

    fn spec_peek_value(&mut self) -> (r: Option<Option<i64>>) {
        proof {
            assert(self.rorig().len() == self.edit.orig_vals().len());
        }
        self.peek_value()
    }

    fn spec_end(&mut self, col: &mut Self::Column, min: i64, max: i64) {
        self.end(col, min, max);
        proof {
            lemma_realize_deltas_eq(col.stored_deltas());
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 7. Streaming Encoders (REncoder, BEncoder, DStream)
// ═══════════════════════════════════════════════════════════════════════════

impl<'a, L> StreamingEncoderSpec<RleModel<L>> for REncoder<'a, L> where L: for<'s> Lift<'s, W = L> {
    type Input = <L as WriteOps<'a>>::Cow;

    open spec fn inv(&self) -> bool {
        REncoder::inv(self)
    }

    open spec fn appended(&self) -> Seq<<<L as WriteOps<'static>>::R as RleOps<'static>>::V> {
        self.values()
    }

    open spec fn single_slab(&self) -> bool {
        self.slabs@.len() == 0
    }

    open spec fn input_val(v: Self::Input) -> <<L as WriteOps<'static>>::R as RleOps<'static>>::V {
        <L as Lift<'a>>::lift(<L as WriteOps<'a>>::val(v))
    }

    fn spec_append(&mut self, value: Self::Input, count: usize) {
        let ghost v0 = <L as WriteOps<'a>>::val(value);
        self.append(value, count);
        proof {
            let c = crate::rle::state::copies(count as nat, v0);
            assert(crate::rle::lift::lift_seq::<'a, L>(c)
                =~= repeat_val(count as nat, <L as Lift<'a>>::lift(v0)));
        }
    }

    #[verifier::spinoff_prover]
    fn spec_finish_bytes(&mut self) -> (bytes: Vec<u8>) {
        let ghost cur = self.cur@;
        let bytes = self.take_bytes();
        proof {
            let segs = choose|segs: int|
                crate::rle::postfix::encodes::<<L as WriteOps<'a>>::R>(bytes@, cur, segs);
            let gs = choose|gs: Seq<Group<<<L as WriteOps<'a>>::R as RleOps<'a>>::V>>|
                #[trigger] crate::rle::model::canonical::<<L as WriteOps<'a>>::R>(gs)
                    && crate::rle::model::groups_bytes::<<L as WriteOps<'a>>::R>(gs) == bytes@
                    && crate::rle::model::groups_values(
                        gs,
                        <<L as WriteOps<'a>>::R as RleOps<'a>>::null(),
                    ) == cur
                    && crate::rle::model::groups_segments(gs) == segs;
            crate::rle::dec::lemma_groups_values_concat(
                gs,
                Seq::empty(),
                <<L as WriteOps<'a>>::R as RleOps<'a>>::null(),
            );
            assert(crate::rle::model::groups_len(gs) == cur.len());
            reveal(crate::rle::model::parses);
            assert(crate::rle::model::parses::<<L as WriteOps<'a>>::R>(gs, bytes@));
            let gs0 = crate::rle::dec::slab_groups::<<L as WriteOps<'a>>::R>(bytes@);
            crate::rle::model::lemma_groups_unique::<<L as WriteOps<'a>>::R>(gs0, gs);
            assert(crate::rle::dec::slab_values::<<L as WriteOps<'a>>::R>(bytes@) == cur);
            crate::rle::lift::lemma_lift_slab::<'a, L>(bytes@);
        }
        bytes
    }
}

impl<C: CountsOf> StreamingEncoderSpec<BoolModel<C>> for BEncoder {
    type Input = bool;

    open spec fn inv(&self) -> bool {
        BEncoder::inv::<C::K>(self)
    }

    open spec fn appended(&self) -> Seq<bool> {
        self.values::<C::K>()
    }

    open spec fn single_slab(&self) -> bool {
        self.slabs@.len() == 0
    }

    open spec fn input_val(v: bool) -> bool {
        v
    }

    fn spec_append(&mut self, value: bool, count: usize) {
        self.append::<C::K>(value, count);
    }

    fn spec_finish_bytes(&mut self) -> (bytes: Vec<u8>) {
        let (bytes, _, _, _) = self.take_slab::<C::K>();
        bytes
    }
}

proof fn lemma_dstream_realize_eq(ds: Seq<Option<i64>>, vals: Seq<Option<i64>>)
    requires
        crate::delta::stream::realize(ds) == crate::delta::stream::ivals(vals),
    ensures
        realize_deltas(ds) == vals,
    decreases ds.len(),
{
    if ds.len() == 0 {
        assert(vals.len() == 0) by {
            assert(crate::delta::stream::realize(ds).len() == crate::delta::stream::ivals(vals).len());
        }
        assert(realize_deltas(ds) =~= vals);
    } else {
        let ds0 = ds.drop_last();
        assert(crate::delta::stream::realize(ds).len() == ds.len()) by {
            lemma_stream_realize_len(ds);
        }
        assert(vals.len() == ds.len()) by {
            assert(crate::delta::stream::ivals(vals).len() == vals.len());
        }
        let vals0 = vals.drop_last();
        assert(crate::delta::stream::ivals(vals).drop_last() =~= crate::delta::stream::ivals(vals0));
        assert(crate::delta::stream::realize(ds).drop_last() =~= crate::delta::stream::realize(ds0));
        lemma_dstream_realize_eq(ds0, vals0);
        let last_idx = (ds.len() - 1) as int;
        assert(ds.take(last_idx) =~= ds0);
        lemma_delta_psum_eq(ds0);
        assert(crate::delta::stream::realize(ds).last() == crate::delta::stream::ivals(vals).last());
        match ds.last() {
            Some(d) => match vals.last() {
                Some(v) => {
                    assert(crate::delta::agg::psum(ds) == v as int);
                    crate::delta::diter::lemma_crop(v as int);
                    assert(realize_delta(delta_psum(ds0), Some(d)) == Some(v));
                },
                None => {
                    assert(false);
                },
            },
            None => {
                assert(vals.last() is None);
            },
        }
        assert(realize_deltas(ds) =~= vals) by {
            assert forall|i: int| 0 <= i < ds.len() implies realize_deltas(ds)[i] == #[trigger] vals[i] by {
                if i < last_idx {
                    assert(ds.take(i) =~= ds0.take(i));
                    assert(realize_deltas(ds)[i] == realize_deltas(ds0)[i]);
                    assert(vals[i] == vals0[i]);
                }
            }
        }
    }
}

proof fn lemma_stream_realize_len(ds: Seq<Option<i64>>)
    ensures
        crate::delta::stream::realize(ds).len() == ds.len(),
    decreases ds.len(),
{
    if ds.len() > 0 {
        lemma_stream_realize_len(ds.drop_last());
    }
}

impl<DL> DeltaStreamSpec<RleModel<DL>> for DStream<'static, DL>
where
    DL: for<'s> Lift<'s, W = DL>,
    <DL as WriteOps<'static>>::R: RleOps<'static, V = Option<i64>>,
{
    open spec fn inv(&self, buf: Seq<u8>, lo: i64, hi: i64) -> bool {
        DStream::inv(self, buf, lo, hi)
    }

    open spec fn head_of(&self, buf: Seq<u8>) -> Seq<u8> {
        self.s.head_of(buf)
    }

    open spec fn appended(&self) -> Seq<Option<i64>> {
        self.vals@
    }

    fn spec_new() -> (s: Self) {
        DStream::new()
    }

    fn spec_append(&mut self, buf: &mut Vec<u8>, v: Option<i64>, n: usize, lo: i64, hi: i64) {
        self.append(buf, v, n, lo, hi);
    }

    #[verifier::spinoff_prover]
    fn spec_finish(&mut self, buf: &mut Vec<u8>, lo: i64, hi: i64) {
        let ghost prefix = self.s.head_of(buf@);
        let ghost cur = self.s.cur@;
        let ghost vals = self.vals@;
        self.finish(buf, lo, hi);
        proof {
            let written = buf@.skip(prefix.len() as int);
            let segs = choose|segs: int|
                crate::rle::postfix::encodes::<RleStaticOps<DL>>(written, cur, segs);
            let gs = choose|gs: Seq<Group<Option<i64>>>|
                #[trigger] crate::rle::model::canonical::<RleStaticOps<DL>>(gs)
                    && crate::rle::model::groups_bytes::<RleStaticOps<DL>>(gs) == written
                    && crate::rle::model::groups_values(gs, RleStaticOps::<DL>::null()) == cur
                    && crate::rle::model::groups_segments(gs) == segs;
            crate::rle::dec::lemma_groups_values_concat(gs, Seq::empty(), RleStaticOps::<DL>::null());
            assert(crate::rle::model::groups_len(gs) == cur.len());
            reveal(crate::rle::model::parses);
            assert(crate::rle::model::parses::<RleStaticOps<DL>>(gs, written));
            let gs0 = crate::rle::dec::slab_groups::<RleStaticOps<DL>>(written);
            crate::rle::model::lemma_groups_unique::<RleStaticOps<DL>>(gs0, gs);
            assert(crate::rle::dec::slab_values::<RleStaticOps<DL>>(written) == cur);
            lemma_dstream_realize_eq(cur, vals);
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 8. RawColumn & RawColumnIter
// ═══════════════════════════════════════════════════════════════════════════

impl RawColumnSpec for RawColumn {
    open spec fn wf(&self) -> bool {
        RawColumn::wf(self)
    }

    open spec fn bytes_view(&self) -> Seq<u8> {
        self@
    }

    open spec fn in_one_slab(&self, start: int, end: int) -> bool {
        RawColumn::in_one_slab(self, start, end)
    }

    fn spec_new() -> (r: Self) {
        RawColumn::new()
    }

    fn spec_len(&self) -> (n: usize) {
        self.len()
    }

    fn spec_try_splice_slice(&mut self, index: usize, del: usize, bytes: &[u8]) -> (r: Result<
        (),
        PackError,
    >) {
        self.try_splice_slice(index, del, bytes)
    }

    fn spec_splice_slice(&mut self, index: usize, del: usize, bytes: &[u8]) {
        self.splice_slice(index, del, bytes)
    }

    fn spec_get_span(&self, start: usize, end: usize) -> (r: Result<&[u8], PackError>) {
        self.get_span(start, end)
    }

    fn spec_copy_from(&mut self, src: &Self, list: &Normalized) {
        let ghost d0 = self@;
        let ghost s0 = src@;
        self.copy_from(src, list);
        proof {
            lemma_apply_splices_eq(d0, s0, list.seen());
        }
    }

    fn spec_save(&self) -> (out: Vec<u8>) {
        self.save()
    }

    fn spec_load(data: &[u8], max_segments: usize) -> (r: Result<Self, PackError>) {
        RawColumn::load_with_max_segments(data, max_segments)
    }
}

impl<'a> RawColumnIterSpec<'a> for RawColumnIter<'a> {
    open spec fn wf(&self) -> bool {
        RawColumnIter::wf(self)
    }

    open spec fn bytes_view(&self) -> Seq<u8> {
        self.bytes()
    }

    open spec fn pos_spec(&self) -> nat {
        self.spec_pos()
    }

    open spec fn fits_in_slab(&self, n: nat) -> bool {
        self.fits(n)
    }

    fn spec_take(&mut self, n: usize) -> (out: &'a [u8]) {
        self.take(n)
    }

    fn spec_skip(&mut self, n: usize) {
        self.skip(n)
    }

    fn spec_seek_to(&mut self, target: usize) {
        self.seek_to(target)
    }
}

} // verus!
