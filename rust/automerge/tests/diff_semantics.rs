#![allow(deprecated)]

use automerge::ViewPoint;
use automerge::{
    marks::{ExpandMark, Mark},
    transaction::Transactable,
    ActorId, Author, AutoCommit, Automerge, ObjId, ObjType, Patch, PatchAction, ReadDoc,
    TextEncoding, ROOT,
};

const ENCODING: TextEncoding = TextEncoding::UnicodeCodePoint;

// =============== write-frontier & historical diff semantics ===============

fn historical_and_incremental_diffs_are_distinct(isolated: bool) {
    let author = Author::try_from("aaaa").unwrap();
    let mut doc = AutoCommit::from_config(
        automerge::Config::default()
            .text_encoding(ENCODING)
            .author(Some(author.clone())),
    );
    doc.put(ROOT, "x", 1).unwrap();
    let before = doc.get_heads();

    if isolated {
        doc = doc
            .fork_with_author(Some(Author::try_from("bbbb").unwrap()))
            .unwrap();
        doc.put(ROOT, "y", 2).unwrap();
        let after = doc.get_heads();
        doc.put(ROOT, "z", 3).unwrap();
        doc.commit();
        doc.isolate(&before);
        doc.update_diff_cursor();
        let mut view = doc.hydrate(ROOT, Some(ViewPoint::from(&before))).unwrap();
        doc.mask_author(author, &[]);
        doc.isolate(&after);
        check_diffs(&mut doc, &before, &after, &mut view);
    } else {
        // Fork first: the diff cursor belongs to the instance that observes.
        doc = doc
            .fork_with_author(Some(Author::try_from("bbbb").unwrap()))
            .unwrap();
        doc.update_diff_cursor();
        let mut view = doc.hydrate(ROOT, None).unwrap();
        doc.mask_author(author, &[]);
        doc.put(ROOT, "y", 2).unwrap();
        let after = doc.get_heads();
        check_diffs(&mut doc, &before, &after, &mut view);
    }
}

fn check_diffs(
    doc: &mut AutoCommit,
    before: &[automerge::ChangeHash],
    after: &[automerge::ChangeHash],
    view: &mut automerge::hydrate::Value,
) {
    // Both historical states already hide x. Only y differs, even though the
    // requested range matches the cursor and the current view heads.
    let historical = doc.diff(before, after);
    assert_eq!(historical.len(), 1);
    assert!(matches!(
        &historical[0].action,
        PatchAction::PutMap { key, value, .. } if key == "y" && value.0 == 2.into()
    ));
    assert_eq!(doc.diff(before, after), historical);
    for recursive in [false, true] {
        assert_eq!(
            doc.diff_obj(&ROOT, before, after, recursive).unwrap(),
            historical
        );
    }
    assert!(doc.diff(after, after).is_empty());

    // The previously observed view still has x. Its incremental update needs
    // the deletion as well, unaffected by the historical calls above.
    let incremental = doc.diff_incremental();
    assert_eq!(incremental.len(), 2);
    assert!(matches!(
        &incremental[0].action,
        PatchAction::DeleteMap { key } if key == "x"
    ));
    assert_eq!(incremental[1], historical[0]);
    view.apply_patches(ENCODING, incremental).unwrap();
    assert_eq!(
        *view,
        doc.hydrate(ROOT, Some(ViewPoint::from(after))).unwrap()
    );
    assert_eq!(doc.diff_cursor(), doc.view_at(ViewPoint::from(after)));
    assert!(doc.diff_incremental().is_empty());
}

#[test]
fn historical_diff_does_not_use_accumulated_transitions() {
    historical_and_incremental_diffs_are_distinct(false);
}

#[test]
fn isolated_incremental_diff_tracks_transitions_between_different_heads() {
    historical_and_incremental_diffs_are_distinct(true);
}

#[test]
fn historical_object_diff_respects_object_and_recursive_scope() {
    let author = Author::try_from("aaaa").unwrap();
    let mut doc = AutoCommit::new_with_encoding(ENCODING);
    let map = doc
        .put_object(ROOT, "map", automerge::ObjType::Map)
        .unwrap();
    let child = doc
        .put_object(&map, "child", automerge::ObjType::Map)
        .unwrap();
    let epoch = doc.get_heads();
    doc = doc.fork_with_author(Some(author.clone())).unwrap();
    doc.put(&map, "x", 1).unwrap();
    doc.put(&child, "x", 1).unwrap();
    let before = doc.get_heads();
    let mut observed = doc.hydrate(ROOT, None).unwrap();
    doc.update_diff_cursor();

    doc.mask_author(author, &epoch);
    doc = doc
        .fork_with_author(Some(Author::try_from("bbbb").unwrap()))
        .unwrap();
    doc.put(&map, "y", 2).unwrap();
    doc.put(&child, "y", 2).unwrap();
    doc.put(ROOT, "unrelated", true).unwrap();
    let after = doc.get_heads();

    let shallow = doc.diff_obj(&map, &before, &after, false).unwrap();
    assert_eq!(shallow.len(), 1);
    assert_eq!(shallow[0].obj, map);
    let recursive = doc.diff_obj(&map, &before, &after, true).unwrap();
    assert_eq!(recursive.len(), 2);
    assert!(recursive.iter().all(|patch| {
        (patch.obj == map || patch.obj == child)
            && matches!(&patch.action, PatchAction::PutMap { key, .. } if key == "y")
    }));
    // Object-scoped patches retain their paths from ROOT, so apply them to a
    // root view and compare just the map (the unrelated root edit is excluded).
    let mut root = doc.hydrate(ROOT, Some(ViewPoint::from(&before))).unwrap();
    root.apply_patches(ENCODING, recursive).unwrap();
    let automerge::hydrate::Value::Map(root) = root else {
        panic!("expected root map");
    };
    assert_eq!(
        root.get("map").unwrap(),
        &doc.hydrate(&map, Some(ViewPoint::from(&after))).unwrap()
    );

    observed
        .apply_patches(ENCODING, doc.diff_incremental())
        .unwrap();
    assert_eq!(observed, doc.hydrate(ROOT, None).unwrap());
}

// ==================== restored-subtree exposure ====================

fn authored_doc() -> (Automerge, Author<'static>) {
    let author = Author::try_from("aaaa").unwrap();
    let doc = Automerge::from_config(
        automerge::Config::default()
            .text_encoding(ENCODING)
            .author(Some(author.clone())),
    )
    .with_actor(ActorId::from(vec![0x80]))
    .unwrap();
    (doc, author)
}

#[allow(deprecated)]
fn other_author(doc: &mut Automerge) {
    *doc = doc
        .fork_with_author(Some(Author::try_from("bbbb").unwrap()))
        .unwrap();
    doc.set_actor(ActorId::from(vec![0x10])).unwrap();
}

#[test]
fn restored_nested_lists_include_unchanged_other_author_descendants() {
    let (mut doc, author) = authored_doc();
    let mut tx = doc.transaction();
    let list = tx.put_object(ROOT, "list", ObjType::List).unwrap();
    let nested = tx.insert_object(&list, 0, ObjType::List).unwrap();
    tx.insert(&nested, 0, "original").unwrap();
    tx.commit();

    other_author(&mut doc);
    let mut tx = doc.transaction();
    tx.insert(&nested, 1, "other").unwrap();
    let map = tx.insert_object(&list, 1, ObjType::Map).unwrap();
    tx.put(&map, "value", 42).unwrap();
    let deeper = tx.put_object(&map, "deeper", ObjType::List).unwrap();
    tx.insert(&deeper, 0, true).unwrap();
    tx.commit();

    doc.mask_author(author.clone(), &[]);
    let mut view = doc.hydrate(None);
    let before = doc.view_point();
    doc.reveal_author(&author);
    let patches = doc.diff(&before, doc.view_point());
    assert_eq!(patches, doc.diff([], doc.get_heads()));
    view.apply_patches(ENCODING, patches).unwrap();
    assert_eq!(view, doc.hydrate(None));
}

#[test]
fn restored_text_preserves_other_author_marks_and_block_children() {
    let (mut doc, author) = authored_doc();
    let mut tx = doc.transaction();
    let text = tx.put_object(ROOT, "text", ObjType::Text).unwrap();
    tx.splice_text(&text, 0, 0, "abc").unwrap();
    let block = tx.split_block(&text, 0).unwrap();
    tx.commit();

    other_author(&mut doc);
    let mut tx = doc.transaction();
    tx.splice_text(&text, 4, 0, "XYZ").unwrap();
    tx.mark(
        &text,
        Mark::new("bold".into(), true, 1, 7),
        ExpandMark::Both,
    )
    .unwrap();
    tx.put(&block, "type", "paragraph").unwrap();
    let attrs = tx.put_object(&block, "attrs", ObjType::Map).unwrap();
    tx.put(&attrs, "level", 2).unwrap();
    tx.commit();

    doc.mask_author(author.clone(), &[]);
    let before = doc.view_point();
    doc.reveal_author(&author);
    let patches = doc.diff(&before, doc.view_point());
    // Hydrated text currently does not model marks/block children, so verify
    // the actual rich-text patches, including their complete paths and IDs.
    assert_eq!(patches, doc.diff([], doc.get_heads()));
    assert!(patches.iter().any(|p| p.obj == text && matches!(
        &p.action,
        PatchAction::SpliceText { value, marks: Some(marks), .. }
            if value.make_string() == "abcXYZ" && marks.iter().any(|(name, value)| name == "bold" && value == &automerge::ScalarValue::Boolean(true))
    )));
    assert!(patches.iter().any(|p| p.obj == text
        && matches!(
            &p.action, PatchAction::Insert { index: 0, values }
                if values.len() == 1 && values.get(0).unwrap().1 == block
        )));
    assert!(patches.iter().any(|p| p.obj == attrs
        && matches!(
            &p.action, PatchAction::PutMap { key, value, .. }
                if key == "level" && value.0 == 2.into()
        )));
}

#[test]
fn historical_exposure_preserves_marks_and_block_children() {
    let mut doc = AutoCommit::new_with_encoding(ENCODING);
    let map = doc.put_object(ROOT, "map", ObjType::Map).unwrap();
    let list = doc.put_object(&map, "list", ObjType::List).unwrap();
    let text = doc.insert_object(&list, 0, ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "hello").unwrap();
    doc.mark(
        &text,
        Mark::new("bold".into(), true, 0, 5),
        ExpandMark::Both,
    )
    .unwrap();
    let block_text = doc.put_object(&map, "text", ObjType::Text).unwrap();
    let block = doc.split_block(&block_text, 0).unwrap();
    doc.put(&block, "type", "paragraph").unwrap();
    let visible = doc.get_heads();
    doc.delete(ROOT, "map").unwrap();
    doc.delete(&map, "list").unwrap();
    doc.delete(&list, 0).unwrap();
    doc.join_block(&block_text, 0).unwrap();
    let hidden = doc.get_heads();

    // The existing exposure queue also serves historical diffs. Its text
    // reconstruction must preserve the same rich content as write-frontier patches.
    let recursive = doc.diff_obj(&ROOT, &hidden, &visible, true).unwrap();
    assert!(recursive.iter().any(|p| p.obj == text
        && matches!(
            &p.action, PatchAction::SpliceText { value, marks: Some(marks), .. }
                if value.make_string() == "hello" && !marks.is_empty()
        )));
    assert!(recursive.iter().any(|p| p.obj == block));
}

#[test]
fn historical_diff_restored_siblings_do_not_snapshot_retained_objects() {
    let mut doc = AutoCommit::new_with_encoding(ENCODING);
    // Interleave exposed and retained objects of each kind to check that the
    // exposure queue snapshots only restored subtrees, not retained siblings.
    let mut restored = Vec::new();
    let mut retained = Vec::new();
    for i in 0..3 {
        let map = doc
            .put_object(ROOT, format!("restored{i}"), ObjType::Map)
            .unwrap();
        let list = doc.put_object(&map, "list", ObjType::List).unwrap();
        let text = doc.put_object(&map, "text", ObjType::Text).unwrap();
        doc.insert(&list, 0, "unchanged").unwrap();
        doc.splice_text(&text, 0, 0, "unchanged").unwrap();
        restored.push(map);
        let map = doc
            .put_object(ROOT, format!("retained{i}"), ObjType::Map)
            .unwrap();
        let list = doc.put_object(&map, "list", ObjType::List).unwrap();
        let text = doc.put_object(&map, "text", ObjType::Text).unwrap();
        doc.put(&map, "unchanged", true).unwrap();
        doc.insert(&list, 0, "unchanged").unwrap();
        doc.splice_text(&text, 0, 0, "unchanged").unwrap();
        retained.push((map, list, text));
    }
    let after = doc.get_heads();
    for (i, (map, list, text)) in retained.iter().enumerate() {
        doc.delete(ROOT, format!("restored{i}")).unwrap();
        doc.put(map, "changed", true).unwrap();
        doc.insert(list, 1, "new").unwrap();
        doc.splice_text(text, 9, 0, "new").unwrap();
    }
    let before = doc.get_heads();
    // A later edit must not leak into the historical after-state snapshot.
    doc.put(&restored[0], "future", true).unwrap();
    doc.commit();

    let patches = doc.diff(&before, &after);
    for (map, list, text) in &retained {
        let map_patches: Vec<_> = patches.iter().filter(|p| &p.obj == map).collect();
        assert_eq!(map_patches.len(), 1);
        assert!(
            matches!(&map_patches[0].action, PatchAction::DeleteMap { key } if key == "changed")
        );
        for (obj, expected_length) in [(list, 1), (text, 3)] {
            let delta: Vec<_> = patches.iter().filter(|p| &p.obj == obj).collect();
            assert_eq!(delta.len(), 1);
            assert!(
                matches!(&delta[0].action, PatchAction::DeleteSeq { length, .. } if *length == expected_length)
            );
        }
    }
    let mut view = doc.hydrate(ROOT, Some(ViewPoint::from(&before))).unwrap();
    view.apply_patches(ENCODING, patches).unwrap();
    assert_eq!(
        view,
        doc.hydrate(ROOT, Some(ViewPoint::from(&after))).unwrap()
    );
}

#[test]
fn pending_events_survive_load_incremental_into_empty_document() {
    let mut other = AutoCommit::new_with_encoding(ENCODING)
        .with_actor(ActorId::try_from("aaaaaa").unwrap())
        .unwrap();
    other.put(ROOT, "a", 1).unwrap();
    other.put(ROOT, "b", 2).unwrap();
    other.commit();
    let bytes = other.save();
    let expected = other.document().hydrate(None);

    let assert_state_once = |patches: &[automerge::Patch]| {
        let mut puts: Vec<String> = patches
            .iter()
            .filter_map(|p| match &p.action {
                PatchAction::PutMap { key, .. } => Some(key.clone()),
                _ => None,
            })
            .collect();
        let unique = puts.len();
        puts.sort();
        puts.dedup();
        assert_eq!(unique, puts.len(), "duplicate PutMap patches: {patches:?}");
    };

    // An empty AutoCommit with an active diff cursor takes the empty-document
    // fast path in `load_incremental`: the incremental diff must report the
    // loaded state exactly once.
    let mut doc = AutoCommit::new_with_encoding(ENCODING);
    doc.update_diff_cursor();
    doc.load_incremental(&bytes).unwrap();
    let patches = doc.diff_incremental();
    assert_state_once(&patches);
    let mut view = AutoCommit::new_with_encoding(ENCODING)
        .hydrate(ROOT, None)
        .unwrap();
    view.apply_patches(ENCODING, patches).unwrap();
    assert_eq!(view, expected);

    // The same rule for a caller-held view taken before an `Automerge`'s
    // empty-document fast path and diffed after a later incremental load.
    let heads = other.get_heads();
    let mut third = other
        .fork()
        .with_actor(ActorId::try_from("bbbbbb").unwrap())
        .unwrap();
    third.put(ROOT, "c", 3).unwrap();
    third.commit();
    let more = third.save_after(&heads);

    let mut doc = Automerge::new_with_encoding(ENCODING);
    let before = doc.view_point();
    doc.load_incremental(&bytes).unwrap();
    doc.load_incremental(&more).unwrap();
    let patches = doc.diff(&before, doc.view_point());
    assert_state_once(&patches);
    let mut view = AutoCommit::new_with_encoding(ENCODING)
        .hydrate(ROOT, None)
        .unwrap();
    view.apply_patches(ENCODING, patches).unwrap();
    assert_eq!(view, third.document().hydrate(None));
}

#[test]
fn local_commit_before_merge_does_not_split_the_pending_segment() {
    // A local commit moves the log's observed view forward, but forward progress
    // must not finalize the pending segment: the local events and the
    // subsequent merge's events must be resolved together at the final view,
    // where an event addressed to a superseded object is dropped.
    let mut doc1 = AutoCommit::new_with_encoding(ENCODING)
        .with_actor(ActorId::try_from("aaaaaa").unwrap())
        .unwrap();
    let map = doc1.put_object(ROOT, "map", ObjType::Map).unwrap();
    doc1.put(&map, "foo", "bar").unwrap();
    doc1.commit();
    let mut doc2 = doc1
        .fork()
        .with_actor(ActorId::try_from("bbbbbb").unwrap())
        .unwrap();

    doc1.update_diff_cursor();
    let foo1 = doc1.put_object(&map, "foo", ObjType::Map).unwrap();
    doc1.put(&foo1, "from", "doc1").unwrap();
    doc1.put(&foo1, "other", 1).unwrap();
    doc1.commit();
    assert_eq!(doc1.diff_incremental().len(), 3);

    let foo2 = doc2.put_object(&map, "foo", ObjType::Map).unwrap();
    doc2.put(&foo2, "from", "doc2").unwrap();
    doc2.put(&foo2, "something", 2).unwrap();
    doc2.commit();

    // The local edit addresses doc1's `foo`, which the merge supersedes:
    // no patch may surface it.
    doc1.put(&foo1, "other", 10).unwrap();
    doc1.commit();
    doc1.merge(&mut doc2).unwrap();
    let patches = doc1.diff_incremental();

    let keys: Vec<_> = patches
        .iter()
        .map(|p| match &p.action {
            PatchAction::PutMap { key, .. } => key.clone(),
            other => panic!("unexpected patch action: {other:?}"),
        })
        .collect();
    assert_eq!(
        keys,
        ["foo", "from", "something"],
        "unexpected patches: {patches:?}"
    );
    assert!(
        matches!(
            &patches[0].action,
            PatchAction::PutMap { conflict: true, .. }
        ),
        "winning foo must be flagged as a conflict: {:?}",
        patches[0]
    );
}

/// The patches since the diff cursor, from `diff` and `diff_incremental`,
/// which must agree and take `view` to the current document.
fn agreeing_patches(
    doc: &mut AutoCommit,
    view: &mut automerge::hydrate::Value,
    encoding: TextEncoding,
) -> Vec<Patch> {
    let before = doc.diff_cursor();
    let after = doc.view_point();
    let patches = doc.diff(before, after);
    assert_eq!(doc.diff_incremental(), patches);
    view.apply_patches(encoding, patches.clone()).unwrap();
    assert_eq!(*view, doc.hydrate(ROOT, None).unwrap());
    patches
}

fn byte_actor(b: u8) -> ActorId {
    ActorId::from([b].as_slice())
}

#[test]
fn overwriting_a_conflicted_list_winner_reports_the_new_value() {
    let mut a = AutoCommit::new_with_encoding(ENCODING)
        .with_actor(byte_actor(1))
        .unwrap();
    let list = a.put_object(ROOT, "list", ObjType::List).unwrap();
    a.insert(&list, 0, "base").unwrap();
    a.commit();
    let mut b = a.fork().with_actor(byte_actor(2)).unwrap();
    a.put(&list, 0, "loser").unwrap();
    b.put(&list, 0, "winner").unwrap();
    b.commit();
    a.merge(&mut b.clone()).unwrap();
    a.update_diff_cursor();
    let mut view = a.hydrate(ROOT, None).unwrap();

    b.put(&list, 0, "overwrite").unwrap();
    a.merge(&mut b).unwrap();
    agreeing_patches(&mut a, &mut view, ENCODING);
}

#[test]
fn marks_on_two_texts_are_reported_on_their_own_text() {
    let mut doc = AutoCommit::new_with_encoding(ENCODING);
    let first = doc.put_object(ROOT, "first", ObjType::Text).unwrap();
    doc.splice_text(&first, 0, 0, "hello").unwrap();
    let second = doc.put_object(ROOT, "second", ObjType::Text).unwrap();
    doc.splice_text(&second, 0, 0, "world").unwrap();
    doc.update_diff_cursor();
    let before = doc.get_heads();

    for (text, start, end) in [(&first, 0, 2), (&second, 3, 5)] {
        let bold = Mark::new("bold".into(), true, start, end);
        doc.mark(text, bold, ExpandMark::None).unwrap();
    }
    let after = doc.get_heads();
    let patches = doc.diff_incremental();
    assert_eq!(patches, doc.diff(&before, &after));
    let marked: Vec<(ObjId, usize, usize)> = patches
        .into_iter()
        .flat_map(|p| match p.action {
            PatchAction::Mark { marks } => marks
                .into_iter()
                .map(|m| (p.obj.clone(), m.start, m.end))
                .collect::<Vec<_>>(),
            other => panic!("unexpected patch {other:?}"),
        })
        .collect();
    assert_eq!(marked, [(first, 0, 2), (second, 3, 5)]);
}

#[test]
fn deleted_graphemes_are_counted_as_the_document_counts_them() {
    let encoding = TextEncoding::GraphemeCluster;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    // "\r\n" is one grapheme, but these are two elements of width one.
    doc.splice_text(&text, 0, 0, "x\r").unwrap();
    doc.splice_text(&text, 2, 0, "\n").unwrap();
    doc.splice_text(&text, 3, 0, "y").unwrap();
    doc.update_diff_cursor();
    let before = doc.get_heads();

    doc.splice_text(&text, 1, 2, "").unwrap();
    assert_eq!(doc.text(&text).unwrap(), "xy");
    let after = doc.get_heads();
    let patches = doc.diff_incremental();
    assert_eq!(patches, doc.diff(&before, &after));
    assert_eq!(patches.len(), 1);
    assert_eq!(
        patches[0].action,
        PatchAction::DeleteSeq {
            index: 1,
            length: 2
        }
    );
}

#[test]
fn typing_in_a_mark_after_the_first_transaction_was_undone() {
    for rollback in [true, false] {
        let mut a = AutoCommit::new_with_encoding(ENCODING)
            .with_actor(byte_actor(0x50))
            .unwrap();
        let text = a.put_object(ROOT, "text", ObjType::Text).unwrap();
        a.splice_text(&text, 0, 0, "abc").unwrap();
        let bold = Mark::new("bold".into(), true, 0, 3);
        a.mark(&text, bold, ExpandMark::None).unwrap();
        a.commit();

        // Sorts before `a`, so dropping it again renumbers `a`.
        let mut b = AutoCommit::new_with_encoding(ENCODING)
            .with_actor(byte_actor(0x30))
            .unwrap();
        b.merge(&mut a).unwrap();
        if rollback {
            b.put(ROOT, "k", 1).unwrap();
            b.rollback();
        } else {
            b.splice_text(&text, 0, 0, "").unwrap();
            b.commit();
        }
        b.update_diff_cursor();
        let mut view = b.hydrate(ROOT, None).unwrap();

        b.splice_text(&text, 1, 0, "Z").unwrap();
        let patches = agreeing_patches(&mut b, &mut view, ENCODING);
        assert_eq!(patches.len(), 1);
        assert!(matches!(
            &patches[0].action,
            PatchAction::SpliceText { index: 1, marks: Some(marks), .. }
                if marks.iter().any(|(name, _)| name == "bold")
        ));
    }
}
