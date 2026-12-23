//! Changes no document could have made fail their batch and leave the
//! document as it was.

use crate::legacy::{ElementId, Key, ObjectId, Op, OpId, OpType};
use crate::transaction::Transactable;
use crate::{
    ActorId, Author, AutoCommit, Automerge, AutomergeError, Change, ExpandedChange, ObjType,
    ReadDoc, ScalarValue, TextEncoding, ROOT,
};

/// ops 1: key = "v", 2: gone = "v", 3: list, 4: list[0] = "x", 5: delete gone
fn target_history(actor: &ActorId) -> Change {
    let mut doc = Automerge::new().with_actor(actor.clone()).unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "key", "v").unwrap();
    tx.put(ROOT, "gone", "v").unwrap();
    let list = tx.put_object(ROOT, "list", ObjType::List).unwrap();
    tx.insert(&list, 0, "x").unwrap();
    tx.delete(ROOT, "gone").unwrap();
    let hash = tx.commit().unwrap();
    doc.get_change_by_hash(&hash).unwrap()
}

fn put_op(obj: ObjectId, key: impl Into<Key>, pred: Vec<OpId>) -> Op {
    Op {
        action: OpType::Put("new".into()),
        obj,
        key: key.into(),
        pred: pred.into(),
        insert: false,
    }
}

#[test]
fn a_change_the_document_could_not_give_back_is_refused_whole() {
    let actor = ActorId::from([1]);
    let writer = ActorId::from([2]);
    let base = target_history(&actor);
    let id = |counter| OpId::new(counter, &actor);
    let own = |counter| OpId::new(counter, &writer);
    let root = || ObjectId::Root;
    let list = || ObjectId::Id(id(3));
    let elem = |id| Key::Seq(ElementId::Id(id));
    let delete = |key: Key, pred| Op {
        action: OpType::Delete,
        ..put_op(ObjectId::Root, key, pred)
    };
    let insert = |op| Op { insert: true, ..op };
    let mark = |op| Op {
        action: OpType::MarkEnd(false),
        ..op
    };

    let invalid: Vec<(&str, Vec<Op>)> = vec![
        (
            "pred under another key",
            vec![put_op(root(), "a", vec![id(1)])],
        ),
        (
            "pred in another object",
            vec![put_op(root(), "key", vec![id(4)])],
        ),
        (
            "pred is a delete",
            vec![put_op(root(), "gone", vec![id(5)])],
        ),
        (
            "pred nobody has",
            vec![put_op(root(), "key", vec![own(90)])],
        ),
        (
            "pred in the batch under another key",
            vec![
                put_op(root(), "a", vec![]),
                put_op(root(), "b", vec![own(6)]),
            ],
        ),
        (
            "pred in the batch is a delete",
            vec![
                delete("key".into(), vec![id(1)]),
                put_op(root(), "key", vec![own(6)]),
            ],
        ),
        ("delete of nothing", vec![delete("key".into(), vec![])]),
        (
            "op that is its own pred",
            vec![put_op(root(), "a", vec![own(6)])],
        ),
        (
            "pred later in the batch",
            vec![
                put_op(root(), "a", vec![own(7)]),
                put_op(root(), "a", vec![]),
            ],
        ),
        ("mark in a map", vec![mark(put_op(root(), "a", vec![]))]),
        (
            "mark in a list",
            vec![mark(insert(put_op(list(), elem(id(4)), vec![])))],
        ),
        (
            "map and list keys in one object",
            (0..60u64)
                .map(|i| match i % 3 {
                    0 => put_op(list(), elem(id(4)), vec![]),
                    _ => put_op(list(), format!("{}", i * 7 % 60), vec![]),
                })
                .collect(),
        ),
        (
            "unknown object",
            vec![put_op(ObjectId::Id(own(90)), "a", vec![])],
        ),
        (
            "unknown object after appended ops",
            vec![
                insert(put_op(list(), elem(id(4)), vec![])),
                insert(put_op(list(), elem(own(6)), vec![])),
                put_op(ObjectId::Id(own(90)), "a", vec![]),
            ],
        ),
        (
            "unknown element",
            vec![put_op(list(), elem(own(90)), vec![])],
        ),
        (
            "insert after an unknown element",
            vec![insert(put_op(list(), elem(own(90)), vec![]))],
        ),
        (
            "list key in a map",
            vec![put_op(root(), elem(id(4)), vec![])],
        ),
        ("map key in a list", vec![put_op(list(), "a", vec![])]),
        ("insert in a map", vec![insert(put_op(root(), "a", vec![]))]),
        (
            "insert with a pred",
            vec![insert(put_op(list(), elem(id(4)), vec![id(4)]))],
        ),
        (
            "delete flagged insert",
            vec![insert(Op {
                obj: list(),
                ..delete(elem(id(4)), vec![id(4)])
            })],
        ),
        (
            "increment flagged insert",
            vec![insert(Op {
                action: OpType::Increment(1),
                ..put_op(list(), elem(id(4)), vec![])
            })],
        ),
        (
            "insert after a later element",
            vec![
                insert(put_op(list(), elem(own(7)), vec![])),
                insert(put_op(list(), elem(id(4)), vec![])),
            ],
        ),
        (
            "op in an object made later",
            vec![
                put_op(ObjectId::Id(own(7)), "a", vec![]),
                Op {
                    action: OpType::Make(ObjType::Map),
                    ..put_op(root(), "map", vec![])
                },
            ],
        ),
        (
            "pred in the document on an element of the batch",
            vec![
                insert(put_op(list(), Key::Seq(ElementId::Head), vec![])),
                put_op(list(), elem(own(6)), vec![id(4)]),
            ],
        ),
        (
            "the same after an op with no preds",
            vec![
                insert(put_op(list(), Key::Seq(ElementId::Head), vec![])),
                put_op(list(), elem(own(6)), vec![]),
                put_op(list(), elem(own(6)), vec![id(4)]),
            ],
        ),
        (
            "delete of a document op under an element of the batch",
            vec![
                insert(put_op(list(), elem(id(4)), vec![])),
                Op {
                    obj: list(),
                    ..delete(elem(own(6)), vec![id(4)])
                },
            ],
        ),
        (
            "mark that ends without beginning",
            vec![
                Op {
                    action: OpType::Make(ObjType::Text),
                    ..put_op(root(), "text", vec![])
                },
                mark(insert(put_op(
                    ObjectId::Id(own(6)),
                    Key::Seq(ElementId::Head),
                    vec![],
                ))),
            ],
        ),
    ];

    let change = |ops, seq, start_op, deps| {
        Change::from(ExpandedChange {
            operations: ops,
            actor_id: writer.clone(),
            hash: None,
            seq,
            start_op: std::num::NonZeroU64::new(start_op).unwrap(),
            time: 0,
            message: None,
            deps,
            extra_bytes: vec![],
            author: None,
        })
    };
    let good = change(
        vec![put_op(root(), "good", vec![])],
        1,
        6,
        vec![base.hash()],
    );
    let mut cases: Vec<(&str, Vec<Change>)> = invalid
        .into_iter()
        .map(|(name, ops)| (name, vec![change(ops, 1, 6, vec![base.hash()])]))
        .collect();
    for (name, start_op) in [
        ("reused op id", 6),
        ("highest op id", u32::MAX as u64),
        ("op id out of range", 1 << 32),
    ] {
        let ops = vec![put_op(root(), "other", vec![])];
        let bad = change(ops, 2, start_op, vec![good.hash()]);
        cases.push((name, vec![good.clone(), bad]));
    }
    let empty = change(vec![], 2, 6, vec![good.hash()]);
    cases.push(("empty change starting too low", vec![good.clone(), empty]));
    let ops = vec![put_op(root(), "other", vec![])];
    cases.push(("skipped seq", vec![change(ops, 3, 6, vec![base.hash()])]));

    let mut with_base = Automerge::new();
    with_base.apply_changes([base.clone()]).unwrap();
    for (name, incoming) in cases {
        for (mut doc, prefix) in [
            (with_base.clone(), vec![]),
            (Automerge::new(), vec![base.clone()]),
        ] {
            let before = doc.save();
            let batch = prefix.iter().cloned().chain(incoming.clone());
            let error = doc.apply_changes(batch).expect_err(name);
            assert!(
                matches!(
                    error,
                    AutomergeError::InvalidChange(_)
                        | AutomergeError::InvalidOp(_)
                        | AutomergeError::InvalidSeq(_)
                ),
                "{name}: {error:?}"
            );
            assert_eq!(doc.save(), before, "{name}");

            // the same actor's real change is still welcome
            doc.apply_changes(prefix.into_iter().chain([good.clone()]))
                .expect(name);
            let reloaded = Automerge::load(&doc.save()).expect(name);
            assert_eq!(reloaded.get_heads(), [good.hash()], "{name}");
        }
    }
}

#[test]
fn a_delete_carrying_a_value_is_refused() {
    // key = "va", then a change that deletes it with the value "JUNK" and
    // puts c = "hello"
    let bytes = hex::decode(
        "856f4a83d81ec75e01210001aa0101000000061503340142025602570270027f0161017f017f2676617f00\
         856f4a83dd330fb3015501d81ec75eb1ddb171b0f5331b437ed5b76cb31fb7bbe7916d7d8a84a51c3a9787\
         01aa020200000008150534014203560357097003710273027e01610163027e03017e46564a554e4b68656c\
         6c6f7e01007f007f01",
    )
    .unwrap();
    assert!(matches!(
        Automerge::load(&bytes).unwrap_err(),
        AutomergeError::InvalidChange(_)
    ));
}

#[test]
fn the_first_batch_reports_what_a_mask_leaves_visible() {
    let author = |n: u8| Author::from(vec![n]);
    let mut source = AutoCommit::from_config(crate::Config::default().author(Some(author(1))));
    source.put(ROOT, "k", "kept").unwrap();
    source.commit();
    let mut masked = source.fork_with_author(Some(author(2))).unwrap();
    masked.put(ROOT, "x", 1).unwrap();
    let bound = masked.commit().unwrap();
    masked.delete(ROOT, "k").unwrap();
    masked.commit();
    let changes = masked.get_changes(&[]);

    for frontier in [vec![], vec![bound]] {
        let mut doc = AutoCommit::new();
        doc.mask_author(author(2), &frontier);
        doc.update_diff_cursor();
        let mut view = doc.hydrate(ROOT, None).unwrap();
        doc.apply_changes(changes.clone()).unwrap();

        assert_eq!(
            doc.get(ROOT, "k").unwrap().unwrap().0,
            ScalarValue::from("kept").into()
        );
        view.apply_patches(TextEncoding::platform_default(), doc.diff_incremental())
            .unwrap();
        assert_eq!(view, doc.hydrate(ROOT, None).unwrap());
    }
}

#[test]
fn a_timestamp_too_far_from_others_to_store_is_refused() {
    let at = |time, seq| {
        Change::from(ExpandedChange {
            operations: vec![],
            actor_id: ActorId::from([seq as u8]),
            hash: None,
            seq: 1,
            start_op: std::num::NonZeroU64::MIN,
            time,
            message: None,
            deps: vec![],
            extra_bytes: vec![],
            author: None,
        })
    };
    let max = crate::types::MAX_TIMESTAMP;
    let mut doc = Automerge::new();
    doc.apply_changes([at(max, 1), at(-max, 2)]).unwrap();
    let saved = doc.save();
    assert_eq!(
        Automerge::load(&saved).unwrap().get_heads(),
        doc.get_heads()
    );
    crate::next::Automerge::load(&saved).unwrap();

    for time in [max + 1, -max - 1, i64::MAX, i64::MIN] {
        let error = doc.apply_changes([at(time, 3)]).unwrap_err();
        assert!(matches!(error, AutomergeError::InvalidTimestamp(t) if t == time));
        assert_eq!(doc.save(), saved);
    }

    let mut tx = doc.transaction();
    tx.put(ROOT, "k", 1).unwrap();
    let options = crate::transaction::CommitOptions::default().with_time(i64::MIN);
    let hash = tx.commit_with(options).unwrap();
    let committed = doc.get_change_by_hash(&hash).unwrap();
    assert_eq!(committed.timestamp(), -max);
}
