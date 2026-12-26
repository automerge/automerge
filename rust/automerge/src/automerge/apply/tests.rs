//! Grouped input shares the ordinary import preflight and causal application.

use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};

use crate::legacy::{ElementId, Key, ObjectId, Op, OpId, OpType};
use crate::staging::StagedGroup;
use crate::storage::{ChunkType, Header};
use crate::transaction::{CommitOptions, Transactable};
use crate::types::MAX_TIMESTAMP;
use crate::{
    ActorId, Author, AutoCommit, Automerge, AutomergeError, Change, ExpandedChange, Fragment,
    ObjType, ReadDoc, ScalarValue, TextEncoding, ROOT,
};

fn at_level(doc: &mut Automerge, value: i64, level: usize) -> Change {
    for time in 0..10_000 {
        let mut next = doc.clone();
        let mut tx = next.transaction();
        tx.put(ROOT, "value", value).unwrap();
        let hash = tx.commit_with(CommitOptions::default().with_time(time));
        let hash = hash.unwrap();
        if hash.fragment_level() == level {
            let change = next.get_change_by_hash(&hash).unwrap();
            *doc = next;
            return change;
        }
    }
    panic!("fixture level search exhausted");
}

fn history(levels: &[usize]) -> (Automerge, Vec<Change>) {
    let mut source = Automerge::new().with_actor(ActorId::from([1])).unwrap();
    let changes = levels
        .iter()
        .enumerate()
        .map(|(i, level)| at_level(&mut source, i as i64 + 1, *level))
        .collect();
    (source, changes)
}

fn assert_fragment(doc: &Automerge, expected: &Fragment) {
    let [StagedGroup::Fragment(actual)] = doc.staged.groups() else {
        panic!("expected exactly one retained fragment");
    };
    assert_eq!(actual, expected);
}

#[test]
fn grouped_import_matches_raw_order_and_patches_with_an_applied_prefix() {
    let (source, changes) = history(&[0, 0, 1]);
    let fragment = source.get_fragment(changes[2].hash()).unwrap();
    let mut grouped = Automerge::new();
    grouped.apply_changes([changes[0].clone()]).unwrap();
    let mut raw = grouped.clone();
    let incoming = grouped.get_changes_added(&source);
    assert_eq!(incoming.len(), 2);

    // Repeat the original delivery: even fully applied descriptors are checked,
    // but must not leave grouping behind or emit duplicate patches.
    for _ in 0..2 {
        let grouped_before = grouped.view_point();
        let raw_before = raw.view_point();
        grouped
            .apply_changes_with_fragments(incoming.clone(), vec![fragment.clone()])
            .unwrap();
        raw.apply_changes_batch(incoming.clone()).unwrap();
        assert_eq!(grouped.get_heads(), source.get_heads());
        assert_eq!(grouped.get_heads(), raw.get_heads());
        assert_eq!(grouped.hydrate(None), raw.hydrate(None));
        assert_eq!(grouped.save_nocompress(), raw.save_nocompress());
        assert_eq!(
            grouped.diff(grouped_before, grouped.view_point()),
            raw.diff(raw_before, raw.view_point())
        );
        assert!(grouped.staged.is_empty());
        assert!(grouped.staged.groups().is_empty());
        assert!(grouped.get_missing_deps(&[]).is_empty());
    }
}

#[test]
fn grouped_import_keeps_blocked_fragment_while_applying_ready_loose_history() {
    let (mut source, changes) = history(&[1, 0, 1]);
    let mut independent = Automerge::new().with_actor(ActorId::from([2])).unwrap();
    let ready = at_level(&mut independent, 4, 0);
    source.apply_changes([ready.clone()]).unwrap();
    let fragment = source.get_fragment(changes[2].hash()).unwrap();
    assert_eq!(
        fragment.members.iter().copied().collect::<HashSet<_>>(),
        HashSet::from([changes[1].hash(), changes[2].hash()])
    );
    assert!(fragment.boundary.contains(&changes[0].hash()));
    let loose = source.get_fragment(ready.hash()).unwrap();
    assert_eq!(loose.level, 0);
    assert_eq!(loose.members, [ready.hash()]);
    let cover = source.fragments(..);
    assert!(cover.contains(&fragment));
    assert!(
        cover.contains(&loose),
        "ready loose descriptor must belong to the source cover"
    );
    let mut receiver = Automerge::new();
    // Deliberately not causal order; missing a blocks b/c, not the loose root.
    receiver
        .apply_changes_with_fragments(
            [changes[2].clone(), ready.clone(), changes[1].clone()],
            vec![loose, fragment.clone()],
        )
        .unwrap();
    assert_eq!(receiver.get_heads(), [ready.hash()]);
    assert_eq!(receiver.get_missing_deps(&[]), [changes[0].hash()]);
    assert_eq!(
        receiver.staged.iter().collect::<Vec<_>>(),
        [&changes[2], &changes[1]]
    );
    assert_fragment(&receiver, &fragment);

    // The unclassified route must complete previously grouped work as well.
    receiver.apply_changes([changes[0].clone()]).unwrap();
    assert_eq!(receiver.get_heads(), source.get_heads());
    assert_eq!(receiver.hydrate(None), source.hydrate(None));
    assert!(receiver.staged.is_empty());
    assert!(receiver.staged.groups().is_empty());
}

#[test]
fn grouping_is_processed_when_all_supplied_contents_are_already_staged() {
    let (source, changes) = history(&[1, 0, 1]);
    let fragment = source.get_fragment(changes[2].hash()).unwrap();
    let contents = vec![changes[2].clone(), changes[1].clone()];
    let mut receiver = Automerge::new();
    receiver.apply_changes(contents.clone()).unwrap();
    assert!(receiver.staged.groups().is_empty());

    // First send duplicate contents, then just the descriptor. Both yield an
    // empty validated batch, but that must not bypass processing grouping.
    for delivery in [contents.clone(), Vec::new()] {
        receiver
            .apply_changes_with_fragments(delivery, vec![fragment.clone()])
            .unwrap();
        assert_eq!(
            receiver.staged.iter().collect::<Vec<_>>(),
            contents.iter().collect::<Vec<_>>()
        );
        assert_fragment(&receiver, &fragment);
        assert!(receiver.get_heads().is_empty());
        assert_eq!(receiver.get_missing_deps(&[]), [changes[0].hash()]);
    }
}

#[test]
fn inconsistent_group_descriptors_assert_before_insertion_or_application() {
    let (source, changes) = history(&[0, 0, 1]);
    let fragment = source.get_fragment(changes[2].hash()).unwrap();
    let mut inconsistent = fragment.clone();
    inconsistent
        .members
        .retain(|hash| *hash != changes[0].hash());
    let mut receiver = Automerge::new();
    receiver.apply_changes([changes[2].clone()]).unwrap();
    let before = receiver.save_nocompress();
    let before_view = receiver.hydrate(None);
    let before_ops = receiver.ops.len();
    let view_before = receiver.view_point();

    let failure = catch_unwind(AssertUnwindSafe(|| {
        receiver
            .apply_changes_with_fragments(
                changes[..2].to_vec(),
                vec![fragment.clone(), inconsistent],
            )
            .unwrap();
    }))
    .expect_err("inconsistent internal descriptors must assert");
    let message = failure
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| failure.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(
        message.contains("inconsistent fragment descriptor")
            && message.contains(&fragment.head.to_string()),
        "expected descriptor disagreement identifying the head, got: {message}"
    );
    assert_eq!(receiver.save_nocompress(), before);
    assert_eq!(receiver.hydrate(None), before_view);
    assert_eq!(receiver.ops.len(), before_ops);
    assert!(receiver.get_heads().is_empty());
    assert_eq!(receiver.staged.iter().collect::<Vec<_>>(), [&changes[2]]);
    assert!(receiver.staged.groups().is_empty());
    assert!(receiver.diff(view_before, receiver.view_point()).is_empty());
}

#[test]
fn queued_sequence_conflict_rejects_the_whole_grouped_batch() {
    let (base, prefix) = history(&[0]);
    let mut left = base.clone();
    let pending = at_level(&mut left, 2, 1);
    let mut right = base;
    let alternative = at_level(&mut right, 3, 1);
    assert_eq!(pending.actor_id(), alternative.actor_id());
    assert_eq!(pending.seq(), alternative.seq());
    assert_ne!(pending.hash(), alternative.hash());
    let fragment = right.get_fragment(alternative.hash()).unwrap();
    let mut receiver = Automerge::new();
    receiver.apply_changes([pending.clone()]).unwrap();
    let before = receiver.save_nocompress();
    let view_before = receiver.view_point();

    let error = receiver
        .apply_changes_with_fragments([prefix[0].clone(), alternative.clone()], vec![fragment])
        .unwrap_err();
    assert!(
        matches!(error, AutomergeError::DuplicateSeqNumber(seq, actor)
        if seq == alternative.seq() && &actor == alternative.actor_id())
    );
    assert_eq!(receiver.save_nocompress(), before);
    assert!(receiver.get_heads().is_empty());
    assert_eq!(receiver.staged.iter().collect::<Vec<_>>(), [&pending]);
    assert!(receiver.staged.groups().is_empty());
    assert!(receiver.diff(view_before, receiver.view_point()).is_empty());
}

/// A batch that inserts new actors and resolves a write-frontier boundary
/// still diffs from the view before it.
#[test]
fn batch_with_new_actors_and_resolved_boundary_diffs_from_prior_view() {
    use crate::Author;

    let author_a = Author::from(vec![0xaa]);
    let author_b = Author::from(vec![0xbb]);
    let mut source =
        Automerge::from_config(crate::Config::default().author(Some(author_a.clone())))
            .with_actor(ActorId::from([1]))
            .unwrap();
    let a1 = at_level(&mut source, 1, 0);

    // Receiver has only actor 1 applied.
    let mut receiver = Automerge::new();
    receiver.apply_changes([a1.clone()]).unwrap();

    // Pending boundary: masking author_b from `a1` before author_b's first
    // change exists makes the incoming batch resolve the boundary.
    receiver.mask_author(author_b.clone(), &[a1.hash()]);
    let view_before = receiver.view_point();

    source = source
        .fork_with_author(Some(author_b))
        .unwrap()
        .with_actor(ActorId::from([2]))
        .unwrap();
    let b1 = at_level(&mut source, 2, 0);
    source = source
        .fork_with_author(Some(author_a))
        .unwrap()
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a2 = at_level(&mut source, 3, 0);

    receiver.apply_changes_batch(Vec::<Change>::new()).unwrap();
    receiver.apply_changes_batch([b1, a2]).unwrap();
    assert_eq!(receiver.get_heads(), source.get_heads());
    assert_eq!(receiver.actors().len(), 2);
    receiver.assert_no_unused_actors(true);
    let patches = receiver.diff(view_before, receiver.view_point());
    assert!(!patches.is_empty());
    // Masked author's contribution is invisible; the visible view is a's.
    assert_eq!(receiver.get(ROOT, "value").unwrap().unwrap().0, 3.into());
}

fn change_at(actor: u8, time: i64) -> Change {
    let mut doc = Automerge::new().with_actor(ActorId::from([actor])).unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "key", 1).unwrap();
    tx.commit();
    let mut change = doc.get_changes(&[])[0].decode();
    change.time = time;
    change.into()
}

#[test]
fn changes_as_far_apart_in_time_as_they_can_be_apply_save_and_load() {
    let mut doc = Automerge::new();
    for (actor, time) in [(1, MAX_TIMESTAMP), (2, -MAX_TIMESTAMP), (3, 0)] {
        doc.apply_changes([change_at(actor, time)]).unwrap();
    }
    let loaded = Automerge::load(&doc.save()).unwrap();
    assert_eq!(loaded.get_heads(), doc.get_heads());
}

#[test]
fn a_change_with_an_out_of_bounds_timestamp_is_refused() {
    for time in [i64::MIN, -MAX_TIMESTAMP - 1, MAX_TIMESTAMP + 1, i64::MAX] {
        let mut doc = Automerge::new();
        let result = doc.apply_changes([change_at(1, 1), change_at(2, time)]);
        assert!(matches!(result, Err(AutomergeError::InvalidTimestamp(t)) if t == time));
        assert!(doc.is_empty());
        let bytes = change_at(2, time).raw_bytes().to_vec();
        assert!(doc.load_incremental(&bytes).is_err());
        assert!(Automerge::load(&bytes).is_err());
    }
}

#[test]
fn a_document_with_an_out_of_bounds_timestamp_is_refused() {
    let mut doc = Automerge::new();
    doc.apply_changes([change_at(1, MAX_TIMESTAMP)]).unwrap();
    let saved = doc.save_nocompress();
    let mut body = &saved[9..];
    leb128::read::unsigned(&mut body).unwrap();
    // as long when encoded, and one too low
    let sleb = |time| {
        let mut out = Vec::new();
        leb128::write::signed(&mut out, time).unwrap();
        out
    };
    let (valid, invalid) = (sleb(MAX_TIMESTAMP), sleb(-MAX_TIMESTAMP - 1));
    assert_eq!(valid.len(), invalid.len());
    let at = body.windows(valid.len()).position(|w| w == valid).unwrap();
    let body = [&body[..at], &invalid, &body[at + valid.len()..]].concat();
    let mut bytes = Vec::new();
    Header::new(ChunkType::Document, &body).write(&mut bytes);
    bytes.extend(body);
    let error = Automerge::load(&bytes).unwrap_err().to_string();
    assert!(error.contains("is out of bounds"), "{error}");
}

#[test]
fn a_commit_clamps_its_timestamp() {
    for (time, expected) in [
        (i64::MIN, -MAX_TIMESTAMP),
        (i64::MAX, MAX_TIMESTAMP),
        (5, 5),
    ] {
        let mut doc = Automerge::new();
        doc.empty_commit(CommitOptions::default().with_time(time));
        let mut tx = doc.transaction();
        tx.put(ROOT, "key", 1).unwrap();
        tx.commit_with(CommitOptions::default().with_time(time));
        let changes = doc.get_changes(&[]);
        assert_eq!(changes.len(), 2);
        assert!(changes.iter().all(|c| c.timestamp() == expected));
    }
}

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
            assert!(doc.staged.is_empty(), "{name}");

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
fn a_refused_change_leaves_unrelated_staged_changes_alone() {
    let base = target_history(&ActorId::from([1]));
    let (_, later) = history(&[0, 0]);
    let mut doc = Automerge::new();
    doc.apply_changes([later[1].clone()]).unwrap();

    let mut bad = ExpandedChange::from(&base);
    bad.hash = None;
    bad.actor_id = ActorId::from([9]);
    bad.operations = vec![put_op(
        ObjectId::Root,
        "a",
        vec![OpId::new(90, &bad.actor_id)],
    )];
    doc.apply_changes([Change::from(bad)]).unwrap_err();

    assert_eq!(doc.staged.iter().collect::<Vec<_>>(), [&later[1]]);
    doc.apply_changes([later[0].clone()]).unwrap();
    assert_eq!(doc.get_heads(), [later[1].hash()]);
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
