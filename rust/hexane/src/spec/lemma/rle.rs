//! Facts about RLE groups: how their bytes and values concatenate, and
//! the steps of the proofs that bytes and values each determine canonical
//! groups.
//!
//! The theorems in `property::rle` use the lemmas of the last section:
//! [`lemma_no_bytes`] and [`lemma_first_by_bytes`] for bytes,
//! [`lemma_no_values`] and [`lemma_first_by_values`] for values. The
//! latter rests on [`lemma_first_group`], one lemma per pair of group
//! kinds that could start two sequences of the same values.
#![allow(clippy::len_zero)]

use vstd::prelude::*;

use crate::spec::model::rle::*;

verus! {

pub proof fn lemma_groups_bytes_concat<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>)
    ensures groups_bytes::<O>(a + b) == groups_bytes::<O>(a) + groups_bytes::<O>(b),
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
    } else {
        assert((a + b).drop_last() =~= a + b.drop_last());
        lemma_groups_bytes_concat::<O>(a, b.drop_last());
    }
}

pub proof fn lemma_groups_len_concat<V>(a: Seq<Group<V>>, b: Seq<Group<V>>)
    ensures
        groups_len(a + b) == groups_len(a) + groups_len(b),
        groups_segments(a + b) == groups_segments(a) + groups_segments(b),
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
    } else {
        assert((a + b).drop_last() =~= a + b.drop_last());
        lemma_groups_len_concat(a, b.drop_last());
    }
}

pub proof fn lemma_encs_concat<O: RleEncoding>(a: Seq<O::V>, b: Seq<O::V>)
    ensures encs::<O>(a + b) == encs::<O>(a) + encs::<O>(b),
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
    } else {
        assert((a + b).drop_last() =~= a + b.drop_last());
        lemma_encs_concat::<O>(a, b.drop_last());
    }
}

/// The bytes of the groups from `n` on, split off their first.
pub proof fn lemma_groups_bytes_at<O: RleEncoding>(gs: Seq<Group<O::V>>, n: int)
    requires 0 <= n < gs.len(),
    ensures
        groups_bytes::<O>(gs) == groups_bytes::<O>(gs.take(n)) + group_bytes::<O>(gs[n])
            + groups_bytes::<O>(gs.skip(n + 1)),
{
    assert(gs =~= gs.take(n) + seq![gs[n]] + gs.skip(n + 1));
    lemma_groups_bytes_concat::<O>(gs.take(n) + seq![gs[n]], gs.skip(n + 1));
    lemma_groups_bytes_concat::<O>(gs.take(n), seq![gs[n]]);
    assert(seq![gs[n]].drop_last() =~= Seq::<Group<O::V>>::empty());
    reveal_with_fuel(groups_bytes, 2);
    assert(groups_bytes::<O>(seq![gs[n]]) =~= group_bytes::<O>(gs[n]));
}

/// The bytes of values from `n` on, split off their first.
pub proof fn lemma_encs_at<O: RleEncoding>(vs: Seq<O::V>, n: int)
    requires 0 <= n < vs.len(),
    ensures encs::<O>(vs) == encs::<O>(vs.take(n)) + O::enc(vs[n]) + encs::<O>(vs.skip(n + 1)),
{
    assert(vs =~= vs.take(n) + seq![vs[n]] + vs.skip(n + 1));
    lemma_encs_concat::<O>(vs.take(n) + seq![vs[n]], vs.skip(n + 1));
    lemma_encs_concat::<O>(vs.take(n), seq![vs[n]]);
    assert(seq![vs[n]].drop_last() =~= Seq::<O::V>::empty());
    reveal_with_fuel(encs, 2);
    assert(encs::<O>(seq![vs[n]]) =~= O::enc(vs[n]));
}

/// Two strings that start with encodings of `a` and `b` and are equal
/// start with the same one.
pub proof fn lemma_same_start(x: Seq<u8>, s: Seq<u8>, y: Seq<u8>, t: Seq<u8>, rest: Seq<u8>)
    requires x + s == y + t, x.len() == y.len(),
    ensures x == y, s == t,
{
    assert(x =~= (x + s).take(x.len() as int));
    assert(y =~= (y + t).take(y.len() as int));
    assert(s =~= (x + s).skip(x.len() as int));
    assert(t =~= (y + t).skip(y.len() as int));
}

// ── Uniqueness: bytes determine groups ──────────────────────────────────────

/// Groups each of which a writer may emit on its own.
pub open spec fn all_ok<O: RleEncoding>(gs: Seq<Group<O::V>>) -> bool {
    forall|i: int| 0 <= i < gs.len() ==> group_ok::<O>(#[trigger] gs[i])
}

/// A sequence's bytes, split after its first group.
pub proof fn lemma_groups_bytes_first<O: RleEncoding>(gs: Seq<Group<O::V>>)
    requires gs.len() > 0,
    ensures groups_bytes::<O>(gs) == group_bytes::<O>(gs[0]) + groups_bytes::<O>(gs.skip(1)),
{
    assert(gs =~= seq![gs[0]] + gs.skip(1));
    lemma_groups_bytes_concat::<O>(seq![gs[0]], gs.skip(1));
    assert(seq![gs[0]].drop_last() =~= Seq::<Group<O::V>>::empty());
    reveal_with_fuel(groups_bytes, 2);
    assert(groups_bytes::<O>(seq![gs[0]]) =~= group_bytes::<O>(gs[0]));
}

/// Values' bytes, split after the first.
pub proof fn lemma_encs_first<O: RleEncoding>(vs: Seq<O::V>)
    requires vs.len() > 0,
    ensures encs::<O>(vs) == O::enc(vs[0]) + encs::<O>(vs.skip(1)),
{
    assert(vs =~= seq![vs[0]] + vs.skip(1));
    lemma_encs_concat::<O>(seq![vs[0]], vs.skip(1));
    assert(seq![vs[0]].drop_last() =~= Seq::<O::V>::empty());
    reveal_with_fuel(encs, 2);
    assert(encs::<O>(seq![vs[0]]) =~= O::enc(vs[0]));
}

/// Two equal strings that start with encodings of non-null values `a`
/// and `b` start with the same one.
pub proof fn lemma_values_unique<O: RleEncoding>(a: Seq<O::V>, b: Seq<O::V>, s: Seq<u8>, t: Seq<u8>)
    requires
        a.len() == b.len(),
        forall|i: int| 0 <= i < a.len() ==> !O::is_null(#[trigger] a[i]),
        forall|i: int| 0 <= i < b.len() ==> !O::is_null(#[trigger] b[i]),
        encs::<O>(a) + s == encs::<O>(b) + t,
    ensures a == b, s == t,
    decreases a.len(),
{
    hide(encs);
    if a.len() == 0 {
        assert(a =~= b);
        assert(encs::<O>(a) =~= Seq::<u8>::empty() && encs::<O>(b) =~= Seq::<u8>::empty()) by {
            reveal(encs);
        }
        assert(encs::<O>(a) + s =~= s);
        assert(encs::<O>(b) + t =~= t);
    } else {
        lemma_encs_first::<O>(a);
        lemma_encs_first::<O>(b);
        let (ra, rb) = (encs::<O>(a.skip(1)) + s, encs::<O>(b.skip(1)) + t);
        assert(O::enc(a[0]) + ra =~= encs::<O>(a) + s);
        assert(O::enc(b[0]) + rb =~= encs::<O>(b) + t);
        O::axiom_enc(a[0], b[0], ra, rb);
        lemma_same_start(O::enc(a[0]), ra, O::enc(b[0]), rb, Seq::empty());
        lemma_values_unique::<O>(a.skip(1), b.skip(1), s, t);
        assert(a =~= seq![a[0]] + a.skip(1));
        assert(b =~= seq![b[0]] + b.skip(1));
    }
}

/// Two equal strings that start with the bytes of writable groups `g`
/// and `h` start with the same group.
pub proof fn lemma_group_unique<O: RleEncoding>(g: Group<O::V>, h: Group<O::V>, s: Seq<u8>, t: Seq<u8>)
    requires group_ok::<O>(g), group_ok::<O>(h), group_bytes::<O>(g) + s == group_bytes::<O>(h) + t,
    ensures g == h, s == t,
{
    let hg = header_of(g) as i64;
    let hh = header_of(h) as i64;
    let (pg, ph) = (payload::<O>(g) + s, payload::<O>(h) + t);
    assert(group_bytes::<O>(g) + s =~= O::enc_signed(hg) + pg);
    assert(group_bytes::<O>(h) + t =~= O::enc_signed(hh) + ph);
    O::axiom_enc_signed(hg, hh, pg, ph);
    lemma_same_start(O::enc_signed(hg), pg, O::enc_signed(hh), ph, Seq::empty());
    match g {
        Group::Run { count, value } => {
            let v2 = run_value(h);
            assert(h is Run);
            O::axiom_enc(value, v2, s, t);
            lemma_same_start(O::enc(value), s, O::enc(v2), t, Seq::empty());
        },
        Group::Lit { values } => {
            assert(h is Lit);
            lemma_values_unique::<O>(values, h->values, s, t);
        },
        Group::Null { count } => {
            assert(h is Null);
            O::axiom_enc_unsigned(count as u64, h->Null_count as u64, s, t);
            lemma_same_start(O::enc_unsigned(count as u64), s, O::enc_unsigned(h->Null_count as u64), t, Seq::empty());
        },
    }
}

/// A group's bytes are nonempty.
pub proof fn lemma_group_bytes_nonempty<O: RleEncoding>(g: Group<O::V>)
    ensures group_bytes::<O>(g).len() > 0,
{
    O::axiom_enc_signed(header_of(g) as i64, 0, Seq::empty(), Seq::empty());
    match g {
        Group::Run { count, value } => {
            O::axiom_enc_signed(count as i64, 0, Seq::empty(), Seq::empty());
        },
        Group::Lit { values } => {
            O::axiom_enc_signed(-(values.len() as int) as i64, 0, Seq::empty(), Seq::empty());
        },
        Group::Null { .. } => {
            O::axiom_enc_signed(0, 0, Seq::empty(), Seq::empty());
        },
    }
}


pub proof fn lemma_group_values_len<V>(g: Group<V>, null: V)
    ensures group_values(g, null).len() == group_len(g),
{
}

pub proof fn lemma_groups_values_concat<V>(a: Seq<Group<V>>, b: Seq<Group<V>>, null: V)
    ensures
        groups_values(a + b, null) == groups_values(a, null) + groups_values(b, null),
        groups_values(a, null).len() == groups_len(a),
    decreases a.len() + b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
        if a.len() > 0 {
            lemma_groups_values_concat(a.drop_last(), Seq::empty(), null);
        }
    } else {
        assert((a + b).drop_last() =~= a + b.drop_last());
        lemma_groups_values_concat(a, b.drop_last(), null);
    }
}


/// A group's last value.
pub open spec fn last_val<V>(g: Group<V>, null: V) -> V {
    group_values(g, null).last()
}

/// Groups' values, split after the first group.
pub proof fn lemma_values_first<V>(gs: Seq<Group<V>>, null: V)
    requires
        gs.len() > 0,
    ensures
        groups_values(gs, null) == group_values(gs[0], null) + groups_values(gs.skip(1), null),
{
    assert(gs =~= seq![gs[0]] + gs.skip(1));
    lemma_groups_values_concat(seq![gs[0]], gs.skip(1), null);
    assert(seq![gs[0]].drop_last() =~= Seq::<Group<V>>::empty());
    reveal_with_fuel(groups_values, 2);
    assert(groups_values(seq![gs[0]], null) =~= group_values(gs[0], null));
}

/// A canonical sequence's first group, and what follows it: the end of
/// the values, or the next group's first value (twice, for a run).
pub proof fn lemma_after_first<O: RleEncoding>(gs: Seq<Group<O::V>>)
    requires
        canonical::<O>(gs),
        gs.len() > 0,
    ensures
        ({
            let vs = groups_values(gs, O::null());
            let g = group_values(gs[0], O::null());
            let k = group_len(gs[0]) as int;
            &&& 1 <= k <= vs.len()
            &&& g.len() == k
            &&& forall|i: int| 0 <= i < k ==> vs[i] == #[trigger] g[i]
            &&& gs.len() == 1 ==> vs.len() == k
            &&& gs.len() > 1 ==> k < vs.len() && vs[k] == group_values(gs[1], O::null())[0]
            &&& gs.len() > 1 && gs[1] is Run ==> k + 1 < vs.len() && vs[k + 1] == vs[k]
            &&& groups_values(gs.skip(1), O::null()) == vs.skip(k)
            &&& canonical::<O>(gs.skip(1))
        }),
{
    let null = O::null();
    let vs = groups_values(gs, null);
    lemma_values_first(gs, null);
    lemma_group_values_len(gs[0], null);
    assert(group_ok::<O>(gs[0]));
    let rest = gs.skip(1);
    assert(vs.skip(group_len(gs[0]) as int) =~= groups_values(rest, null));
    assert forall|i: int| 0 <= i < rest.len() implies group_ok::<O>(#[trigger] rest[i]) by {
        assert(rest[i] == gs[i + 1]);
    }
    assert forall|i: int| 0 < i < rest.len() implies adjacent_ok(rest[i - 1], #[trigger] rest[i]) by {
        assert(rest[i] == gs[i + 1]);
        assert(rest[i - 1] == gs[i]);
    }
    if gs.len() == 1 {
        assert(rest =~= Seq::<Group<O::V>>::empty());
        assert(groups_values(rest, null) =~= Seq::<O::V>::empty());
    } else {
        lemma_values_first(rest, null);
        assert(rest[0] == gs[1]);
        assert(group_ok::<O>(gs[1]));
        lemma_group_values_len(gs[1], null);
    }
}

/// Across the first group boundary of a canonical sequence the value
/// changes: the next group's first value is not the first group's last.
pub proof fn lemma_boundary_differs<O: RleEncoding>(gs: Seq<Group<O::V>>)
    requires
        canonical::<O>(gs),
        gs.len() > 1,
    ensures
        group_values(gs[1], O::null())[0] != last_val(gs[0], O::null()),
        gs[0] is Null ==> !(gs[1] is Null) && !O::is_null(group_values(gs[1], O::null())[0]),
{
    let null = O::null();
    assert(adjacent_ok(gs[0], gs[1]));
    assert(group_ok::<O>(gs[0]) && group_ok::<O>(gs[1]));
    lemma_group_values_len(gs[0], null);
    lemma_group_values_len(gs[1], null);
    let x = last_val(gs[0], null);
    let y = group_values(gs[1], null)[0];
    // a null meets a value: they differ, as null is one value
    O::axiom_null();
    match gs[0] {
        Group::Run { count, value } => {
            assert(x == value);
        },
        Group::Lit { values } => {
            assert(x == values.last());
            assert(!O::is_null(values[values.len() - 1]));
        },
        Group::Null { count } => {
            assert(x == null);
        },
    }
    match gs[1] {
        Group::Run { count, value } => {
            assert(y == value);
        },
        Group::Lit { values } => {
            assert(y == values[0]);
        },
        Group::Null { count } => {
            assert(y == null);
        },
    }
}

/// Every value of a group that isn't a null run is non-null.
pub proof fn lemma_non_null<O: RleEncoding>(g: Group<O::V>, i: int)
    requires
        group_ok::<O>(g),
        !(g is Null),
        0 <= i < group_len(g),
    ensures
        !O::is_null(group_values(g, O::null())[i]),
{
}

/// Two canonical sequences with the same values cannot start with a null
/// run of `c` and one of `d > c` nulls.
pub proof fn lemma_null_runs<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>, c: nat, d: nat)
    requires
        canonical::<O>(a),
        canonical::<O>(b),
        a.len() > 0 && b.len() > 0,
        groups_values(a, O::null()) == groups_values(b, O::null()),
        a[0] == (Group::<O::V>::Null { count: c }),
        b[0] == (Group::<O::V>::Null { count: d }),
        c < d,
    ensures
        false,
{
    let null = O::null();
    lemma_after_first::<O>(a);
    lemma_after_first::<O>(b);
    let vs = groups_values(a, null);
    // in `b` the value at `c` is a null; in `a` it starts the next group,
    // which is not a null run
    assert(vs[c as int] == group_values(b[0], null)[c as int]);
    lemma_boundary_differs::<O>(a);
    assert(group_ok::<O>(b[0]));
    O::axiom_null();
}

/// A run of `c` copies of `x` and a run of `d > c` copies of it cannot
/// both start canonical sequences with the same values.
pub proof fn lemma_runs<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>, c: nat, d: nat, x: O::V)
    requires
        canonical::<O>(a),
        canonical::<O>(b),
        a.len() > 0 && b.len() > 0,
        groups_values(a, O::null()) == groups_values(b, O::null()),
        a[0] == (Group::<O::V>::Run { count: c, value: x }),
        b[0] == (Group::<O::V>::Run { count: d, value: x }),
        c < d,
    ensures
        false,
{
    let null = O::null();
    lemma_after_first::<O>(a);
    lemma_after_first::<O>(b);
    let vs = groups_values(a, null);
    assert(vs[c as int] == group_values(b[0], null)[c as int]);
    lemma_boundary_differs::<O>(a);
    assert(last_val(a[0], null) == x);
}

/// A run cannot start one canonical sequence and a literal another with
/// the same values: the run's second value repeats its first, the
/// literal's doesn't.
pub proof fn lemma_run_lit<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>)
    requires
        canonical::<O>(a),
        canonical::<O>(b),
        a.len() > 0 && b.len() > 0,
        groups_values(a, O::null()) == groups_values(b, O::null()),
        a[0] is Run,
        b[0] is Lit,
    ensures
        false,
{
    let null = O::null();
    lemma_after_first::<O>(a);
    lemma_after_first::<O>(b);
    let vs = groups_values(a, null);
    assert(group_ok::<O>(a[0]) && group_ok::<O>(b[0]));
    // the run's first two values are equal
    if let Group::Run { count, value } = a[0] {
        let g = group_values(a[0], null);
        assert(vs[0] == g[0] && vs[1] == g[1]);
        assert(g[0] == value && g[1] == value);
    }
    assert(vs[1] == vs[0]);
    if let Group::Lit { values } = b[0] {
        if values.len() >= 2 {
            assert(vs[1] == values[1] && vs[0] == values[0]);
        } else {
            lemma_boundary_differs::<O>(b);
            assert(last_val(b[0], null) == values[0]);
        }
    }
}

/// Group `i` of a canonical sequence is one a writer emits, after the
/// group before it.
pub proof fn lemma_canonical_at<O: RleEncoding>(gs: Seq<Group<O::V>>, i: int)
    requires
        canonical::<O>(gs),
        0 <= i < gs.len(),
    ensures
        group_ok::<O>(gs[i]),
        i > 0 ==> adjacent_ok(gs[i - 1], gs[i]),
{
}

/// Value `i` of a literal that starts a canonical sequence is not null,
/// and differs from the value before it.
pub proof fn lemma_lit_at<O: RleEncoding>(gs: Seq<Group<O::V>>, va: Seq<O::V>, i: int)
    requires
        canonical::<O>(gs),
        gs.len() > 0,
        gs[0] == (Group::<O::V>::Lit { values: va }),
        0 <= i < va.len(),
    ensures
        ({
            let vs = groups_values(gs, O::null());
            &&& i < vs.len()
            &&& !O::is_null(vs[i])
            &&& i > 0 ==> vs[i - 1] != vs[i]
        }),
{
    hide(canonical);
    lemma_canonical_at::<O>(gs, 0);
    lemma_values_first(gs, O::null());
}

/// Where a literal of `l` values that starts a canonical sequence ends,
/// the values end, or change to a null or to two equal values.
pub proof fn lemma_lit_end<O: RleEncoding>(gs: Seq<Group<O::V>>, va: Seq<O::V>)
    requires
        canonical::<O>(gs),
        gs.len() > 0,
        gs[0] == (Group::<O::V>::Lit { values: va }),
    ensures
        ({
            let vs = groups_values(gs, O::null());
            let l = va.len() as int;
            &&& 1 <= l <= vs.len()
            &&& l < vs.len() ==> vs[l] != vs[l - 1]
            &&& l < vs.len() ==> O::is_null(vs[l]) || (l + 1 < vs.len() && vs[l + 1] == vs[l])
        }),
{
    hide(canonical);
    let null = O::null();
    let vs = groups_values(gs, null);
    let l = va.len() as int;
    lemma_canonical_at::<O>(gs, 0);
    lemma_after_first::<O>(gs);
    if gs.len() > 1 {
        lemma_canonical_at::<O>(gs, 1);
        lemma_boundary_differs::<O>(gs);
        assert(vs[l - 1] == group_values(gs[0], null)[l - 1]);
        O::axiom_null();
    }
}

/// A literal of `l` values and a literal of `m > l` values cannot both
/// start canonical sequences with the same values: where the shorter one
/// ends, the values reach a null or two equal values, which the longer one
/// does not hold there.
pub proof fn lemma_lits<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>, va: Seq<O::V>, vb: Seq<O::V>)
    requires
        canonical::<O>(a),
        canonical::<O>(b),
        a.len() > 0 && b.len() > 0,
        groups_values(a, O::null()) == groups_values(b, O::null()),
        a[0] == (Group::<O::V>::Lit { values: va }),
        b[0] == (Group::<O::V>::Lit { values: vb }),
        va.len() < vb.len(),
    ensures
        false,
{
    hide(canonical);
    hide(groups_values);
    let l = va.len() as int;
    lemma_lit_end::<O>(a, va);
    lemma_lit_end::<O>(b, vb);
    // `b` has a value at `l`, and no two equal values there
    lemma_lit_at::<O>(b, vb, l);
    if l + 1 < vb.len() {
        lemma_lit_at::<O>(b, vb, l + 1);
    }
}

/// Two canonical sequences with the same values start with the same group.
pub proof fn lemma_first_group<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>)
    requires
        canonical::<O>(a),
        canonical::<O>(b),
        a.len() > 0 && b.len() > 0,
        groups_values(a, O::null()) == groups_values(b, O::null()),
    ensures
        a[0] == b[0],
{
    let null = O::null();
    lemma_after_first::<O>(a);
    lemma_after_first::<O>(b);
    let vs = groups_values(a, null);
    assert(group_ok::<O>(a[0]) && group_ok::<O>(b[0]));
    assert(vs[0] == group_values(a[0], null)[0]);
    assert(vs[0] == group_values(b[0], null)[0]);
    O::axiom_null();
    match (a[0], b[0]) {
        (Group::Null { count: c }, Group::Null { count: d }) => {
            if c < d {
                lemma_null_runs::<O>(a, b, c, d);
            } else if d < c {
                lemma_null_runs::<O>(b, a, d, c);
            }
        },
        (Group::Run { count: c, value: x }, Group::Run { count: d, value: y }) => {
            assert(x == y);
            if c < d {
                lemma_runs::<O>(a, b, c, d, x);
            } else if d < c {
                lemma_runs::<O>(b, a, d, c, x);
            }
        },
        (Group::Lit { values: va }, Group::Lit { values: vb }) => {
            if va.len() < vb.len() {
                lemma_lits::<O>(a, b, va, vb);
            } else if vb.len() < va.len() {
                lemma_lits::<O>(b, a, vb, va);
            }
            assert forall|i: int| 0 <= i < va.len() implies va[i] == vb[i] by {
                assert(vs[i] == va[i] && vs[i] == vb[i]);
            }
            assert(va =~= vb);
        },
        (Group::Run { .. }, Group::Lit { .. }) => {
            lemma_run_lit::<O>(a, b);
        },
        (Group::Lit { .. }, Group::Run { .. }) => {
            lemma_run_lit::<O>(b, a);
        },
        (Group::Null { .. }, _) => {
            lemma_non_null::<O>(b[0], 0);
        },
        (_, Group::Null { .. }) => {
            lemma_non_null::<O>(a[0], 0);
        },
    }
}

// ── The steps of the uniqueness theorems ────────────────────────────────────

/// A sequence is its first element and the rest.
pub proof fn lemma_cons<V>(gs: Seq<Group<V>>)
    requires gs.len() > 0,
    ensures gs == seq![gs[0]] + gs.skip(1),
{
    assert(gs =~= seq![gs[0]] + gs.skip(1));
}

/// Writable groups have no bytes exactly when there are none.
pub proof fn lemma_no_bytes<O: RleEncoding>(gs: Seq<Group<O::V>>)
    requires all_ok::<O>(gs),
    ensures (groups_bytes::<O>(gs).len() == 0) == (gs.len() == 0),
{
    if gs.len() > 0 {
        lemma_groups_bytes_first::<O>(gs);
        lemma_group_bytes_nonempty::<O>(gs[0]);
    }
}

/// Two writable sequences with the same bytes start with the same group,
/// and what follows is writable and the same bytes.
pub proof fn lemma_first_by_bytes<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>)
    requires
        all_ok::<O>(a), all_ok::<O>(b),
        a.len() > 0, b.len() > 0,
        groups_bytes::<O>(a) == groups_bytes::<O>(b),
    ensures
        a[0] == b[0],
        all_ok::<O>(a.skip(1)), all_ok::<O>(b.skip(1)),
        groups_bytes::<O>(a.skip(1)) == groups_bytes::<O>(b.skip(1)),
{
    lemma_groups_bytes_first::<O>(a);
    lemma_groups_bytes_first::<O>(b);
    assert(group_ok::<O>(a[0]) && group_ok::<O>(b[0]));
    lemma_group_unique::<O>(a[0], b[0], groups_bytes::<O>(a.skip(1)), groups_bytes::<O>(b.skip(1)));
    assert forall|i: int| 0 <= i < a.skip(1).len() implies group_ok::<O>(#[trigger] a.skip(1)[i]) by {
        assert(a.skip(1)[i] == a[i + 1]);
    }
    assert forall|i: int| 0 <= i < b.skip(1).len() implies group_ok::<O>(#[trigger] b.skip(1)[i]) by {
        assert(b.skip(1)[i] == b[i + 1]);
    }
}

/// Canonical groups have no values exactly when there are none.
pub proof fn lemma_no_values<O: RleEncoding>(gs: Seq<Group<O::V>>)
    requires canonical::<O>(gs),
    ensures (groups_values(gs, O::null()).len() == 0) == (gs.len() == 0),
{
    if gs.len() > 0 {
        lemma_after_first::<O>(gs);
    }
}

/// Two canonical sequences with the same values start with the same
/// group, and what follows is canonical and the same values.
pub proof fn lemma_first_by_values<O: RleEncoding>(a: Seq<Group<O::V>>, b: Seq<Group<O::V>>)
    requires
        canonical::<O>(a), canonical::<O>(b),
        a.len() > 0, b.len() > 0,
        groups_values(a, O::null()) == groups_values(b, O::null()),
    ensures
        a[0] == b[0],
        canonical::<O>(a.skip(1)), canonical::<O>(b.skip(1)),
        groups_values(a.skip(1), O::null()) == groups_values(b.skip(1), O::null()),
{
    lemma_first_group::<O>(a, b);
    lemma_after_first::<O>(a);
    lemma_after_first::<O>(b);
}

} // verus!
