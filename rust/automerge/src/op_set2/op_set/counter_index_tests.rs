//! The counter index, checked against a from-scratch index rebuild and
//! against reads.

use crate::autocommit::AutoCommit;
use crate::op_set2::types::ScalarValue as Scalar;
use crate::read::ReadDoc;
use crate::tx::Transactable;
use crate::{ActorId, Author, ChangeId, ObjType, ScalarValue, Value, ROOT};
use proptest::prelude::*;
use std::collections::{BTreeMap, HashMap};

fn actor(byte: u8) -> ActorId {
    ActorId::from(vec![byte])
}

/// A document whose actor sorts first.
fn doc_a() -> AutoCommit {
    AutoCommit::new().with_actor(actor(0x10)).unwrap()
}

/// Fork `doc` onto an actor that sorts after [`doc_a`]'s.
fn fork_b(doc: &mut AutoCommit) -> AutoCommit {
    doc.fork().with_actor(actor(0x20)).unwrap()
}

/// Panics unless every index equals a rebuild under the document's mask.
/// Leaves an open transaction open.
fn check(doc: &AutoCommit) {
    if doc.doc.mask().is_some() {
        // the mask's clock does not cover an open transaction's ops
        assert_eq!(
            doc.pending_ops(),
            0,
            "masked check with an open transaction"
        );
        doc.doc.debug_assert_mask_indexes();
    } else {
        doc.doc.ops().validate_indexes();
    }
}

fn as_counter(v: Value<'_>) -> Option<i64> {
    match v {
        Value::Scalar(s) => match s.as_ref() {
            ScalarValue::Counter(c) => Some(c.into()),
            _ => None,
        },
        _ => None,
    }
}

fn counter_value(doc: &AutoCommit, key: &str) -> Option<i64> {
    as_counter(doc.get(ROOT, key).unwrap()?.0)
}

fn counter_value_at(doc: &AutoCommit, key: &str, heads: &[ChangeId]) -> Option<i64> {
    as_counter(doc.get_at(ROOT, key, heads).unwrap()?.0)
}

fn all_counters(doc: &AutoCommit, key: &str) -> Vec<i64> {
    doc.get_all(ROOT, key)
        .unwrap()
        .into_iter()
        .filter_map(|(v, _)| as_counter(v))
        .collect()
}

#[test]
fn check_leaves_the_transaction_open() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(1)).unwrap();
    check(&doc);
    assert_eq!(doc.pending_ops(), 1);
}

#[test]
fn fresh_counter_has_its_base_in_the_index() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    check(&doc);
    assert_eq!(counter_value(&doc, "c"), Some(10));
}

#[test]
fn local_increments_accumulate() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    for n in 1..=5 {
        doc.increment(ROOT, "c", n).unwrap();
        check(&doc);
    }
    assert_eq!(counter_value(&doc, "c"), Some(15));
}

#[test]
fn increments_across_commits_accumulate() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    doc.commit();
    doc.increment(ROOT, "c", 3).unwrap();
    doc.commit();
    doc.increment(ROOT, "c", 4).unwrap();
    doc.commit();
    check(&doc);
    assert_eq!(counter_value(&doc, "c"), Some(7));
}

#[test]
fn rollback_undoes_increments() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    doc.commit();
    doc.increment(ROOT, "c", 5).unwrap();
    doc.increment(ROOT, "c", 6).unwrap();
    doc.rollback();
    check(&doc);
    assert_eq!(counter_value(&doc, "c"), Some(10));
}

#[test]
fn rollback_undoes_a_new_counter() {
    let mut doc = doc_a();
    doc.put(ROOT, "a", 1).unwrap();
    doc.commit();
    doc.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    doc.increment(ROOT, "c", 5).unwrap();
    doc.rollback();
    check(&doc);
    assert_eq!(counter_value(&doc, "c"), None);
}

#[test]
fn rollback_of_an_extreme_increment() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    doc.commit();
    doc.increment(ROOT, "c", i64::MIN).unwrap();
    doc.rollback();
    check(&doc);
    assert_eq!(counter_value(&doc, "c"), Some(0));
}

#[test]
fn overwriting_a_counter_leaves_its_total_intact() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    doc.increment(ROOT, "c", 5).unwrap();
    doc.put(ROOT, "c", "now a string").unwrap();
    check(&doc);
    assert_eq!(counter_value(&doc, "c"), None);
}

#[test]
fn deleting_a_counter() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    doc.increment(ROOT, "c", 5).unwrap();
    doc.delete(ROOT, "c").unwrap();
    check(&doc);
    assert_eq!(counter_value(&doc, "c"), None);
}

#[test]
fn apply_a_delete_over_an_incremented_counter() {
    let mut a = doc_a();
    a.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    a.commit();
    let mut b = fork_b(&mut a);
    b.increment(ROOT, "c", 7).unwrap();
    b.commit();
    a.delete(ROOT, "c").unwrap();
    a.commit();

    let heads = b.get_heads();
    b.apply_changes(a.get_changes(&heads).unwrap()).unwrap();
    check(&b);
    assert_eq!(counter_value(&b, "c"), None);
}

#[test]
fn remote_increments_arrive_via_apply() {
    let mut a = doc_a();
    a.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    a.commit();
    let mut b = fork_b(&mut a);
    for _ in 0..10 {
        a.increment(ROOT, "c", 1).unwrap();
    }
    a.commit();

    let heads = b.get_heads();
    b.apply_changes(a.get_changes(&heads).unwrap()).unwrap();
    check(&b);
    assert_eq!(counter_value(&b, "c"), Some(10));
}

#[test]
fn apply_onto_a_counter_with_existing_increments() {
    let mut a = doc_a();
    a.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    a.commit();
    let mut b = fork_b(&mut a);
    for _ in 0..5 {
        b.increment(ROOT, "c", 1).unwrap();
    }
    b.commit();
    for _ in 0..3 {
        a.increment(ROOT, "c", 10).unwrap();
    }
    a.commit();

    let heads = b.get_heads();
    b.apply_changes(a.get_changes(&heads).unwrap()).unwrap();
    check(&b);
    assert_eq!(counter_value(&b, "c"), Some(35));
}

#[test]
fn concurrent_increments_from_two_actors_sum() {
    let mut a = doc_a();
    a.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    a.commit();
    let mut b = fork_b(&mut a);
    a.increment(ROOT, "c", 3).unwrap();
    b.increment(ROOT, "c", 4).unwrap();
    a.merge(&mut b).unwrap();
    b.merge(&mut a).unwrap();
    check(&a);
    check(&b);
    assert_eq!(counter_value(&a, "c"), Some(7));
    assert_eq!(counter_value(&b, "c"), Some(7));
}

#[test]
fn conflicting_counters_each_carry_their_own_total() {
    let mut a = doc_a();
    a.put(ROOT, "x", 1).unwrap();
    a.commit();
    let mut b = fork_b(&mut a);
    a.put(ROOT, "c", ScalarValue::counter(100)).unwrap();
    a.increment(ROOT, "c", 1).unwrap();
    b.put(ROOT, "c", ScalarValue::counter(200)).unwrap();
    b.increment(ROOT, "c", 2).unwrap();
    a.merge(&mut b).unwrap();
    check(&a);
    assert_eq!(all_counters(&a, "c"), vec![101, 202]);
}

#[test]
fn increment_onto_conflicted_register_increments_the_counter() {
    let mut a = doc_a();
    a.put(ROOT, "x", 1).unwrap();
    a.commit();
    let mut b = fork_b(&mut a);
    a.put(ROOT, "c", ScalarValue::counter(100)).unwrap();
    b.put(ROOT, "c", "str").unwrap();
    a.merge(&mut b).unwrap();
    a.increment(ROOT, "c", 5).unwrap();
    check(&a);
    assert_eq!(counter_value(&a, "c"), Some(105));
}

#[test]
fn counters_in_lists() {
    let mut doc = doc_a();
    let list = doc.put_object(ROOT, "l", ObjType::List).unwrap();
    doc.insert(&list, 0, ScalarValue::counter(0)).unwrap();
    doc.insert(&list, 1, "between").unwrap();
    doc.insert(&list, 2, ScalarValue::counter(10)).unwrap();
    doc.increment(&list, 0, 1).unwrap();
    doc.increment(&list, 2, 2).unwrap();
    doc.delete(&list, 1).unwrap();
    check(&doc);
    assert_eq!(as_counter(doc.get(&list, 0).unwrap().unwrap().0), Some(1));
    assert_eq!(as_counter(doc.get(&list, 1).unwrap().unwrap().0), Some(12));
}

#[test]
fn save_and_load_rebuilds_the_index() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    for _ in 0..7 {
        doc.increment(ROOT, "c", 1).unwrap();
    }
    doc.put(ROOT, "s", "string").unwrap();
    doc.commit();

    let loaded = AutoCommit::load(&doc.save()).unwrap();
    check(&loaded);
    assert_eq!(counter_value(&loaded, "c"), Some(17));
}

#[test]
fn save_and_load_then_increment() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    doc.increment(ROOT, "c", 1).unwrap();
    doc.commit();

    let mut loaded = AutoCommit::load(&doc.save()).unwrap();
    loaded.increment(ROOT, "c", 1).unwrap();
    check(&loaded);
    assert_eq!(counter_value(&loaded, "c"), Some(12));
}

#[test]
fn set_counter_from_index_matches_fix_counter_on_a_current_read() {
    let mut a = doc_a();
    a.put(ROOT, "c", ScalarValue::counter(1)).unwrap();
    a.put(ROOT, "s", "a string").unwrap();
    a.commit();
    let mut b = fork_b(&mut a);
    a.increment(ROOT, "c", 2).unwrap();
    b.increment(ROOT, "c", 3).unwrap();
    a.merge(&mut b).unwrap();

    let op_set = a.doc.ops();
    let mut seen = 0;
    for op in op_set.iter() {
        let mut indexed = op.clone();
        indexed.set_counter_from_index(op_set);
        let mut summed = op.clone();
        summed.fix_counter(None);
        assert_eq!(indexed.value, summed.value);
        if matches!(op.value, Scalar::Counter(_)) {
            seen += 1;
            assert_eq!(op.value, Scalar::Counter(1));
            assert_eq!(indexed.value, Scalar::Counter(6));
        }
    }
    assert_eq!(seen, 1);
}

#[test]
fn historical_get_sees_only_increments_up_to_those_heads() {
    let mut doc = doc_a();
    doc.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    doc.increment(ROOT, "c", 1).unwrap();
    doc.commit();
    let early = doc.get_heads();
    doc.increment(ROOT, "c", 10).unwrap();
    doc.commit();

    assert_eq!(counter_value(&doc, "c"), Some(11));
    assert_eq!(counter_value_at(&doc, "c", &early), Some(1));
}

#[test]
fn historical_get_before_the_counter_existed() {
    let mut doc = doc_a();
    doc.put(ROOT, "x", 1).unwrap();
    doc.commit();
    let before = doc.get_heads();
    doc.put(ROOT, "c", ScalarValue::counter(5)).unwrap();
    doc.increment(ROOT, "c", 5).unwrap();
    doc.commit();

    assert_eq!(counter_value_at(&doc, "c", &before), None);
    assert_eq!(counter_value(&doc, "c"), Some(10));
}

#[test]
fn historical_read_of_a_concurrent_increment() {
    let mut a = doc_a();
    a.put(ROOT, "c", ScalarValue::counter(0)).unwrap();
    a.commit();
    let mut b = fork_b(&mut a);
    let forked = a.get_heads();
    a.increment(ROOT, "c", 3).unwrap();
    a.commit();
    b.increment(ROOT, "c", 4).unwrap();
    b.commit();
    a.merge(&mut b).unwrap();

    assert_eq!(counter_value(&a, "c"), Some(7));
    assert_eq!(counter_value_at(&a, "c", &forked), Some(0));
}

fn authored(author: &str) -> AutoCommit {
    let author = Author::try_from(author).unwrap();
    AutoCommit::from_config(crate::Config::default().author(Some(author))).unwrap()
}

/// A masked author's increments, whether present when the mask is set or
/// applied under it, are left out of the total; unmasking counts them.
#[test]
fn masked_increments_are_left_out() {
    let bad = Author::try_from("badd").unwrap();
    let mut good = authored("900d");
    let list = good.put_object(ROOT, "l", ObjType::List).unwrap();
    good.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    good.insert(&list, 0, ScalarValue::counter(100)).unwrap();
    good.commit();

    let mut evil = good.fork_with_author(Some(bad.clone())).unwrap();
    evil.increment(ROOT, "c", 1000).unwrap();
    evil.commit();
    good.merge(&mut evil).unwrap();
    good.mask_author(bad, &[]);
    check(&good);
    assert_eq!(counter_value(&good, "c"), Some(10));

    // applied under the mask
    evil.increment(ROOT, "c", 1000).unwrap();
    evil.increment(&list, 0, 1000).unwrap();
    evil.commit();
    good.merge(&mut evil).unwrap();
    check(&good);
    assert_eq!(counter_value(&good, "c"), Some(10));
    assert_eq!(
        as_counter(good.get(&list, 0).unwrap().unwrap().0),
        Some(100)
    );

    // local increments and their rollback under the mask
    good.increment(ROOT, "c", 1).unwrap();
    assert_eq!(counter_value(&good, "c"), Some(11));
    good.rollback();
    check(&good);
    assert_eq!(counter_value(&good, "c"), Some(10));
    good.increment(ROOT, "c", 2).unwrap();
    good.commit();
    check(&good);
    assert_eq!(counter_value(&good, "c"), Some(12));

    good.set_write_frontier(HashMap::new());
    check(&good);
    assert_eq!(counter_value(&good, "c"), Some(2012));
    assert_eq!(
        as_counter(good.get(&list, 0).unwrap().unwrap().0),
        Some(1100)
    );
}

#[derive(Debug, Clone)]
enum Step {
    PutCounter {
        actor: usize,
        key: u8,
        base: i64,
    },
    PutInt {
        actor: usize,
        key: u8,
    },
    /// skipped if the key holds no counter
    Increment {
        actor: usize,
        key: u8,
        n: i64,
    },
    /// skipped if the key is absent
    Delete {
        actor: usize,
        key: u8,
    },
    Commit {
        actor: usize,
    },
    /// merge the other document into `to`
    Merge {
        to: usize,
    },
    Rollback {
        actor: usize,
    },
}

fn any_step() -> impl Strategy<Value = Step> {
    let actor = 0usize..2;
    let key = 0u8..3;
    prop_oneof![
        3 => (actor.clone(), key.clone(), -20i64..20)
            .prop_map(|(actor, key, base)| Step::PutCounter { actor, key, base }),
        1 => (actor.clone(), key.clone()).prop_map(|(actor, key)| Step::PutInt { actor, key }),
        8 => (actor.clone(), key.clone(), -5i64..5)
            .prop_map(|(actor, key, n)| Step::Increment { actor, key, n }),
        1 => (actor.clone(), key.clone()).prop_map(|(actor, key)| Step::Delete { actor, key }),
        2 => actor.clone().prop_map(|actor| Step::Commit { actor }),
        2 => actor.clone().prop_map(|to| Step::Merge { to }),
        1 => actor.prop_map(|actor| Step::Rollback { actor }),
    ]
}

fn key_name(key: u8) -> String {
    format!("k{key}")
}

fn counter_keys(doc: &AutoCommit) -> BTreeMap<u8, i64> {
    (0..3)
        .filter_map(|k| counter_value(doc, &key_name(k)).map(|v| (k, v)))
        .collect()
}

fn two_docs() -> Vec<AutoCommit> {
    let mut root = doc_a();
    root.put(ROOT, "init", 0).unwrap();
    root.commit();
    vec![
        root.fork().with_actor(actor(0x20)).unwrap(),
        root.fork().with_actor(actor(0x30)).unwrap(),
    ]
}

fn run(docs: &mut [AutoCommit], step: Step) {
    match step {
        Step::PutCounter { actor, key, base } => {
            docs[actor]
                .put(ROOT, key_name(key), ScalarValue::counter(base))
                .unwrap();
        }
        Step::PutInt { actor, key } => {
            docs[actor].put(ROOT, key_name(key), 1).unwrap();
        }
        Step::Increment { actor, key, n } => {
            if counter_keys(&docs[actor]).contains_key(&key) {
                docs[actor].increment(ROOT, key_name(key), n).unwrap();
            }
        }
        Step::Delete { actor, key } => {
            if docs[actor].get(ROOT, key_name(key)).unwrap().is_some() {
                docs[actor].delete(ROOT, key_name(key)).unwrap();
            }
        }
        Step::Commit { actor } => {
            docs[actor].commit();
        }
        Step::Merge { to } => {
            let (l, r) = docs.split_at_mut(1);
            let (a, b) = (&mut l[0], &mut r[0]);
            if to == 0 {
                a.merge(b).unwrap();
            } else {
                b.merge(a).unwrap();
            }
        }
        Step::Rollback { actor } => {
            docs[actor].rollback();
        }
    }
}

#[derive(Debug, Clone)]
enum IncStep {
    Local(i64),
    Remote(i64),
    Commit,
    Merge,
}

fn any_inc_step() -> impl Strategy<Value = IncStep> {
    prop_oneof![
        5 => (-20i64..20).prop_map(IncStep::Local),
        5 => (-20i64..20).prop_map(IncStep::Remote),
        2 => Just(IncStep::Commit),
        2 => Just(IncStep::Merge),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn index_matches_rebuild_after_every_step(
        steps in proptest::collection::vec(any_step(), 1..40),
    ) {
        let mut docs = two_docs();
        for step in steps {
            run(&mut docs, step);
            for doc in docs.iter() {
                check(doc);
            }
        }
    }

    #[test]
    fn merged_docs_agree_and_survive_reload(
        steps in proptest::collection::vec(any_step(), 1..40),
    ) {
        let mut docs = two_docs();
        for step in steps {
            if !matches!(step, Step::Merge { .. } | Step::Rollback { .. }) {
                run(&mut docs, step);
            }
        }
        let (a, b) = docs.split_at_mut(1);
        let (a, b) = (&mut a[0], &mut b[0]);
        a.merge(b).unwrap();
        b.merge(a).unwrap();
        check(a);
        check(b);
        prop_assert_eq!(counter_keys(a), counter_keys(b));

        let reloaded = AutoCommit::load(&a.save()).unwrap();
        prop_assert_eq!(counter_keys(&reloaded), counter_keys(a));
    }

    #[test]
    fn current_read_equals_the_sum_of_all_increments(
        base in -100i64..100,
        steps in proptest::collection::vec(any_inc_step(), 1..30),
    ) {
        let mut local = doc_a();
        local.put(ROOT, "c", ScalarValue::counter(base)).unwrap();
        local.commit();
        let mut remote = fork_b(&mut local);

        let mut expected = base;
        for step in steps {
            match step {
                IncStep::Local(n) => {
                    local.increment(ROOT, "c", n).unwrap();
                    expected += n;
                }
                IncStep::Remote(n) => {
                    remote.increment(ROOT, "c", n).unwrap();
                    expected += n;
                }
                IncStep::Commit => {
                    local.commit();
                    remote.commit();
                }
                IncStep::Merge => {
                    local.merge(&mut remote).unwrap();
                    remote.merge(&mut local).unwrap();
                }
            }
            check(&local);
            check(&remote);
        }
        local.merge(&mut remote).unwrap();
        remote.merge(&mut local).unwrap();
        prop_assert_eq!(counter_value(&local, "c"), Some(expected));
        prop_assert_eq!(counter_value(&remote, "c"), Some(expected));
    }

    #[test]
    fn historical_reads_track_their_heads(
        base in -100i64..100,
        increments in proptest::collection::vec(-20i64..20, 1..12),
    ) {
        let mut doc = doc_a();
        doc.put(ROOT, "c", ScalarValue::counter(base)).unwrap();
        doc.commit();

        let mut checkpoints = vec![(doc.get_heads(), base)];
        let mut running = base;
        for n in increments {
            doc.increment(ROOT, "c", n).unwrap();
            doc.commit();
            running += n;
            checkpoints.push((doc.get_heads(), running));
        }
        prop_assert_eq!(counter_value(&doc, "c"), Some(running));
        for (heads, expected) in checkpoints {
            prop_assert_eq!(counter_value_at(&doc, "c", &heads), Some(expected));
        }
    }
}
