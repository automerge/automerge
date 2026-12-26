//! Bugs that are to be fixed in future PRs. Each test fails until its fix
//! lands, which removes the `ignore`.
#![allow(deprecated)]

use std::num::NonZeroU64;

use automerge::legacy::{ElementId, Key, ObjectId, Op, OpId, OpType};
use automerge::marks::{ExpandMark, Mark};
use automerge::transaction::Transactable;
use automerge::{
    ActorId, AutoCommit, Automerge, Change, ExpandedChange, LoadOptions, ObjType, OnPartialLoad,
    Patch, PatchAction, ReadDoc, ScalarValue, TextEncoding, ROOT,
};

fn doc_with(actor: u8, encoding: TextEncoding) -> AutoCommit {
    AutoCommit::new_with_encoding(encoding)
        .with_actor(ActorId::from([actor]))
        .unwrap()
}

/// Ops 1: a = 1, 2: list, 3: list[0] = "x", 4: list[1] = "y", 5: a = 2,
/// 6: text.
fn base() -> Change {
    let mut doc = doc_with(1, TextEncoding::platform_default());
    doc.put(ROOT, "a", 1).unwrap();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, "x").unwrap();
    doc.insert(&list, 1, "y").unwrap();
    doc.put(ROOT, "a", 2).unwrap();
    doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.get_changes(&[]).remove(0)
}

/// The first change of actor 2, made after `base`.
fn change(start_op: u64, operations: Vec<Op>) -> ExpandedChange {
    ExpandedChange {
        operations,
        actor_id: ActorId::from([2]),
        hash: None,
        seq: 1,
        start_op: NonZeroU64::new(start_op).unwrap(),
        time: 0,
        message: None,
        deps: vec![base().hash()],
        extra_bytes: vec![],
        author: None,
    }
}

fn base_op(counter: u64) -> OpId {
    OpId::new(counter, &ActorId::from([1]))
}

fn own_op(counter: u64) -> OpId {
    OpId::new(counter, &ActorId::from([2]))
}

fn put(obj: ObjectId, key: Key, pred: Vec<OpId>) -> Op {
    Op {
        action: OpType::Put("new".into()),
        obj,
        key,
        pred: pred.into(),
        insert: false,
    }
}

/// An op on `list`, at the element `elem` made.
fn in_list(elem: OpId, pred: Vec<OpId>) -> Op {
    let list = ObjectId::Id(base_op(2));
    put(list, Key::Seq(ElementId::Id(elem)), pred)
}

fn insert(op: Op) -> Op {
    Op { insert: true, ..op }
}

/// Either refuse the change or be able to give it back.
fn check_malformed(operations: Vec<Op>) {
    check_malformed_from(7, operations)
}

fn check_malformed_from(start_op: u64, operations: Vec<Op>) {
    let mut doc = Automerge::new();
    doc.apply_changes([base()]).unwrap();
    let bad = Change::from(change(start_op, operations));
    if doc.apply_changes([bad]).is_ok() {
        assert_eq!(doc.get_changes(&[]).len(), 2);
        let reloaded = Automerge::load(&doc.save()).unwrap();
        assert_eq!(reloaded.get_heads(), doc.get_heads());
    }
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn an_insert_with_a_pred() {
    check_malformed(vec![insert(in_list(base_op(3), vec![base_op(4)]))]);
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn a_pred_under_another_element() {
    check_malformed(vec![
        insert(in_list(base_op(3), vec![])),
        in_list(own_op(7), vec![base_op(4)]),
    ]);
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn a_delete_whose_pred_is_under_another_element() {
    let delete = Op {
        action: OpType::Delete,
        ..in_list(own_op(7), vec![base_op(3)])
    };
    check_malformed(vec![insert(in_list(base_op(4), vec![])), delete]);
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn a_pred_of_an_actor_the_document_does_not_know() {
    let unknown = OpId::new(6, &ActorId::from([3]));
    check_malformed(vec![put(ObjectId::Root, "a".into(), vec![unknown])]);
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn a_mark_that_ends_without_beginning() {
    let text = ObjectId::Id(base_op(6));
    let end = Op {
        action: OpType::MarkEnd(false),
        ..put(text, Key::Seq(ElementId::Head), vec![])
    };
    check_malformed(vec![insert(end)]);
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn an_op_id_that_is_the_highest_storable() {
    check_malformed_from(
        u32::MAX as u64,
        vec![put(ObjectId::Root, "b".into(), vec![])],
    );
}

/// 0@2 reads as the root.
#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn an_object_id_with_a_zero_counter() {
    check_malformed(vec![put(ObjectId::Id(own_op(0)), "b".into(), vec![])]);
}

/// Encoded in a way the library reads but would not write, so the document
/// gives it back with another hash.
#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn a_change_that_is_not_canonically_encoded() {
    let first = "856f4a83aebd67410183010001aa01010000000c010a020a110a130b15113403420a560a57087004710273030003020000017f0000010003020300017f03000100047f0000017f00000100037e000400017f0000017d01610162016c00027f016d00017f016203020302017f0202017d00010302267f0002167d00260076617662787978320600020102007e047e";
    let second = "856f4a83bbeffea6014001aebd6741f02e8ef234570d7e26174f20def7391b61c625e112c0bc27882362bf01cc0109000000061503340142025602570170027f0161017f017f16637f00";
    // two runs of one action rather than a run of two
    let split_run = "856f4a83f8e026e2015401bbeffea6d1b4b5a73139d47e8aa1e0c7ca61df209964458deb462dd9d5769c6201bb010a00000201aa01cc08150534014204560257027003710373037e01610171027f017f01021631327e02007e01027e0108";
    let read = |hex| Change::from_bytes(hex::decode(hex).unwrap()).unwrap();
    let mut doc = Automerge::new();
    doc.apply_changes([read(first), read(second)]).unwrap();
    if doc.apply_changes([read(split_run)]).is_ok() {
        Automerge::load(&doc.save()).unwrap();
    }
}

/// The document's own next op has an id it cannot store.
#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn editing_after_a_change_with_nearly_the_highest_op_id() {
    let mut doc = doc_with(1, TextEncoding::platform_default());
    let last = change(
        u32::MAX as u64 - 1,
        vec![put(ObjectId::Root, "b".into(), vec![])],
    );
    let last = Change::from(ExpandedChange {
        deps: vec![],
        ..last
    });
    if doc.apply_changes([last]).is_ok() && doc.put(ROOT, "a", 1).is_ok() {
        doc.get_changes(&[]);
    }
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn parsing_a_change_with_an_unstorable_pred() {
    let pred = base_op(1 << 33);
    let change = change(7, vec![put(ObjectId::Root, "a".into(), vec![pred])]);
    // refusing it is as good as reading it, but neither may panic
    let _ = Change::from_bytes(Change::from(change).raw_bytes().to_vec());
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn a_partial_load_keeps_every_chunk_before_the_damage() {
    let mut doc = AutoCommit::new();
    doc.put(ROOT, "a", 1).unwrap();
    let mut data = doc.save();
    doc.put(ROOT, "b", 2).unwrap();
    data.extend(doc.save_incremental());
    let heads = doc.get_heads();
    doc.put(ROOT, "c", 3).unwrap();
    let mut damaged = doc.save_incremental();
    *damaged.last_mut().unwrap() ^= 1;
    data.extend(damaged);

    let options = LoadOptions::new().on_partial_load(OnPartialLoad::Ignore);
    let loaded = Automerge::load_with_options(&data, options).unwrap();
    assert_eq!(loaded.get_heads(), heads);
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn every_value_of_an_incremented_counter_in_text() {
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.insert(&text, 0, ScalarValue::counter(1)).unwrap();
    doc.increment(&text, 0, 5).unwrap();
    let values = doc.get_all(&text, 0).unwrap();
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].0, ScalarValue::counter(6).into());
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn an_increment_of_counters_in_conflict_with_another_value() {
    let mut base = doc_with(1, TextEncoding::platform_default());
    let list = base.put_object(ROOT, "list", ObjType::List).unwrap();
    base.insert(&list, 0, "x").unwrap();
    base.insert(&list, 1, "last").unwrap();
    let mut put = |actor, value: ScalarValue| {
        let mut doc = base.fork().with_actor(ActorId::from([actor])).unwrap();
        doc.put(&list, 0, value).unwrap();
        doc
    };
    let mut doc = put(2, ScalarValue::counter(1));
    doc.merge(&mut put(3, "y".into())).unwrap();
    doc.merge(&mut put(4, ScalarValue::counter(1))).unwrap();
    doc.increment(&list, 0, 2).unwrap();
    let (last, _) = doc.get(&list, 1).unwrap().unwrap();
    assert_eq!(last, "last".into());
}

fn assert_incremental_patches(doc: &mut AutoCommit, view: &mut automerge::hydrate::Value) {
    let patches = doc.diff_incremental();
    view.apply_patches(doc.text_encoding(), patches.clone())
        .unwrap();
    assert_eq!(*view, doc.hydrate(ROOT, None).unwrap(), "{patches:?}");
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn incremental_patches_for_text_replacing_a_marked_block() {
    let mut doc = doc_with(1, TextEncoding::UnicodeCodePoint);
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.update_diff_cursor();
    doc.split_block(&text, 0).unwrap();
    let mark = Mark::new("bold".to_string(), true, 0, 1);
    doc.mark(&text, mark, ExpandMark::Before).unwrap();
    doc.put(&text, 0, "q").unwrap();
    let patches = doc.diff_incremental();
    let last = patches.last();
    assert!(
        matches!(
            last,
            Some(Patch {
                action: PatchAction::SpliceText { marks: Some(_), .. } | PatchAction::Mark { .. },
                ..
            })
        ),
        "{last:?}"
    );
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn incremental_patches_for_an_increment_of_conflicting_counters() {
    let mut a = doc_with(1, TextEncoding::UnicodeCodePoint);
    a.put(ROOT, "a", 0).unwrap();
    let mut b = a.fork().with_actor(ActorId::from([2])).unwrap();
    a.update_diff_cursor();
    let mut view = a.hydrate(ROOT, None).unwrap();
    b.put(ROOT, "k", ScalarValue::counter(1)).unwrap();
    a.put(ROOT, "k", ScalarValue::counter(2)).unwrap();
    a.merge(&mut b).unwrap();
    a.increment(ROOT, "k", -1).unwrap();
    assert_incremental_patches(&mut a, &mut view);
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn incremental_patches_for_an_empty_string_in_merged_text() {
    let mut a = doc_with(2, TextEncoding::Utf8CodeUnit);
    let first = a.put_object(ROOT, "first", ObjType::Text).unwrap();
    let text = a.put_object(ROOT, "text", ObjType::Text).unwrap();
    let mut b = a.fork().with_actor(ActorId::from([1])).unwrap();
    b.update_diff_cursor();
    let mut view = b.hydrate(ROOT, None).unwrap();

    b.split_block(&first, 0).unwrap();
    a.splice_text(&text, 0, 0, "RS").unwrap();
    b.splice_text(&text, 0, 0, "a").unwrap();
    b.merge(&mut a).unwrap();
    a.put(&text, 0, "QQ").unwrap();
    a.merge(&mut b).unwrap();
    b.put(&text, 1, "").unwrap();
    a.delete(&text, 0).unwrap();
    b.merge(&mut a).unwrap();
    assert_incremental_patches(&mut b, &mut view);
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn replacing_an_incremented_counter_in_text() {
    let mut doc = doc_with(1, TextEncoding::Utf8CodeUnit);
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "abc").unwrap();
    doc.insert(&text, 1, ScalarValue::counter(1)).unwrap();
    doc.increment(&text, 1, 1).unwrap();
    doc.put(&text, 1, "q").unwrap();
    assert_eq!(doc.text(&text).unwrap(), "aqbc");
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn merging_a_change_made_while_isolated_at_a_repeated_head() {
    let mut a = doc_with(1, TextEncoding::platform_default());
    a.put(ROOT, "k", 1).unwrap();
    let head = a.commit().unwrap();
    let mut b = a.fork().with_actor(ActorId::from([2])).unwrap();
    a.isolate(&[head, head]);
    a.put(ROOT, "k", 2).unwrap();
    a.integrate();
    b.merge(&mut a).unwrap();
    assert_eq!(b.get_heads(), a.get_heads());
}

#[test]
#[ignore = "bug: to be fixed in a future PR"]
fn incrementing_a_counter_in_conflict_that_was_overwritten_since_the_isolated_heads() {
    let mut doc = doc_with(1, TextEncoding::platform_default());
    let mut other = doc_with(2, TextEncoding::platform_default());
    doc.put(ROOT, "a", ScalarValue::counter(1)).unwrap();
    other.put(ROOT, "a", 1).unwrap();
    doc.merge(&mut other).unwrap();
    let heads = doc.get_heads();
    doc.put(ROOT, "a", 2).unwrap();
    doc.isolate(&heads);
    doc.increment(ROOT, "a", 1).unwrap();
}
