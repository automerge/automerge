#![allow(deprecated)]

use automerge::ViewPoint;
use automerge::{
    marks::{ExpandMark, Mark},
    transaction::Transactable,
    ActorId, Author, AutoCommit, Automerge, ForkOptions, LoadOptions, ObjType, PatchAction,
    ReadDoc, ScalarValue, TextEncoding, ROOT,
};

#[path = "support/rich_model.rs"]
mod rich_model;

// ============================= reads =============================

fn two_authors() -> (Automerge, Author<'static>, Vec<automerge::ChangeHash>) {
    let alice = Author::try_from("aaaa").unwrap();
    let bob = Author::try_from("bbbb").unwrap();
    let mut a = AutoCommit::from_config(automerge::Config::default().author(Some(alice.clone())));
    a.put(ROOT, "x", 1).unwrap();
    a.commit();
    let epoch = a.get_heads();
    a.put(ROOT, "y", 2).unwrap();
    a.commit();
    let mut b = a.fork_with_author(Some(bob)).unwrap();
    b.put(ROOT, "z", 3).unwrap();
    b.commit();
    a.merge(&mut b).unwrap();
    // The write-frontier is process-local, so applying `mask_author` on a
    // freshly loaded document exercises the same state as the original.
    let doc = Automerge::load(&a.save()).unwrap();
    (doc, alice, epoch)
}

#[test]
fn mask_apply_changes() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good.clone())));
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    let map = doc.put_object(ROOT, "map", ObjType::Map).unwrap();
    doc.put(ROOT, "counter", ScalarValue::counter(1)).unwrap();
    doc.increment(ROOT, "counter", 2).unwrap();
    doc.put(&map, "key1", "value1").unwrap();
    doc.put(&map, "key2", "value2").unwrap();
    doc.put(&map, "key3", "value3").unwrap();
    doc.splice(&list, 0, 0, [1, 2, 3, 4]).unwrap();
    doc.splice_text(&text, 0, 0, "the quick fox jumped over the lazy dog")
        .unwrap();

    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork.increment(ROOT, "counter", 4).unwrap();

    doc.merge(&mut fork).unwrap();

    let epoc = doc.get_heads();

    let mut remote = AutoCommit::new();
    remote
        .load_incremental(&[doc.save(), fork.save()].concat())
        .unwrap();
    remote.mask_author(bad, &epoc);
    remote.update_diff_cursor();

    doc.increment(ROOT, "counter", 8).unwrap();
    // Concurrent with fork's put of the same key below: the masked side of
    // the conflict loses, so good's value must win visibly.
    doc.put(&map, "conflict", "good_update").unwrap();
    fork.increment(ROOT, "counter", 16).unwrap();
    fork.delete(&map, "key1").unwrap();
    fork.put(&map, "key2", "value4").unwrap();
    fork.put(&map, "key3", "value5").unwrap();
    fork.put(&map, "conflict", "bad_update").unwrap();
    fork.delete(&list, 1).unwrap();
    fork.insert(&list, 1, 100).unwrap();
    fork.splice_text(&text, 4, 5, "free").unwrap();
    let bad_map = fork.put_object(ROOT, "bad_map", ObjType::Map).unwrap();

    doc.merge(&mut fork).unwrap();

    doc.put(&map, "key3", "value6").unwrap();
    doc.put(&bad_map, "bad_key", "bad_val").unwrap();
    doc.insert(&list, 2, 200).unwrap();
    doc.splice_text(&text, 6, 2, "endly").unwrap();

    remote
        .load_incremental(&[doc.save_incremental(), fork.save_incremental()].concat())
        .unwrap();

    assert_eq!(
        remote.get(ROOT, "counter").unwrap().unwrap().0.as_i64(),
        Some(15)
    );
    assert_eq!(
        remote.get(&map, "key1").unwrap().unwrap().0,
        "value1".into()
    );
    assert_eq!(
        remote.get(&map, "key2").unwrap().unwrap().0,
        "value2".into()
    );
    assert_eq!(
        remote.get(&map, "key3").unwrap().unwrap().0,
        "value6".into()
    );
    assert_eq!(
        remote.get(&map, "conflict").unwrap().unwrap().0,
        "good_update".into()
    );
    assert_eq!(remote.get(&list, 1).unwrap().unwrap().0, 200.into());
    assert_eq!(
        remote.text(&text).unwrap(),
        "the endlyquick fox jumped over the lazy dog"
    );

    let patches = remote.diff_incremental();

    assert_eq!(patches.len(), 5);
    assert!(patches
        .iter()
        .any(|p| matches!(p.action, PatchAction::Increment { value: 8, .. })));
    assert!(patches
        .iter()
        .any(|p| matches!(&p.action, PatchAction::SpliceText { .. })));
    assert!(patches.iter().any(
        |p| matches!(&p.action, PatchAction::Insert { values, .. } if values.get(0).unwrap().0 == 200.into())
    ));
    assert!(patches.iter().any(
        |p| matches!(&p.action, PatchAction::PutMap { value, .. } if value.0 == "value6".into())
    ));
    assert!(patches.iter().any(
        |p| matches!(&p.action, PatchAction::PutMap { value, .. } if value.0 == "good_update".into())
    ));
}

#[test]
fn pending_change_hides_author_entirely() {
    let (mut doc, alice, _) = two_authors();
    let unseen = automerge::ChangeHash([7; 32]);
    doc.mask_author(alice, &[unseen]);
    assert!(doc.get(ROOT, "x").unwrap().is_none());
    assert!(doc.get(ROOT, "y").unwrap().is_none());
    assert_eq!(doc.get(ROOT, "z").unwrap().unwrap().0.as_i64(), Some(3));
}

/// A partially known boundary reveals the known history, but does not
/// allow the author's changes after the known head.
#[test]
fn partially_unknown_boundary_reveals_known_history() {
    let (mut doc, alice, epoch) = two_authors();
    let unseen = automerge::ChangeHash([7; 32]);
    doc.mask_author(alice, &[epoch[0], unseen]);
    assert_eq!(doc.get(ROOT, "x").unwrap().unwrap().0.as_i64(), Some(1));
    assert!(doc.get(ROOT, "y").unwrap().is_none());
    assert_eq!(doc.get(ROOT, "z").unwrap().unwrap().0.as_i64(), Some(3));
}

#[test]
fn current_slow_paths_honour_mask() {
    // alice creates text + marks, bob appends; mask alice at epoch
    // (before her mark), so slow read paths on CURRENT heads must apply
    // the mask.
    let alice = Author::try_from("aaaa").unwrap();
    let bob = Author::try_from("bbbb").unwrap();
    let mut a = AutoCommit::from_config(automerge::Config::default().author(Some(alice.clone())));
    let text = a.put_object(ROOT, "text", ObjType::Text).unwrap();
    a.splice_text(&text, 0, 0, "hello").unwrap();
    a.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    a.commit();
    let epoch = a.get_heads();
    a.mark(
        &text,
        Mark::new("bold".into(), true, 0, 5),
        ExpandMark::Both,
    )
    .unwrap();
    a.splice_text(&text, 5, 0, " alice").unwrap();
    a.increment(ROOT, "c", 5).unwrap();
    a.put(ROOT, "sig", "alice").unwrap();
    a.commit();
    let mut b = a.fork_with_author(Some(bob)).unwrap();
    b.splice_text(&text, 0, 0, "bob ").unwrap();
    b.increment(ROOT, "c", 1).unwrap();
    b.commit();
    a.merge(&mut b).unwrap();
    let mut doc = Automerge::load(&a.save()).unwrap();
    doc.mask_author(alice, &epoch);

    assert_eq!(doc.text(&text).unwrap(), "bob hello");
    assert!(doc.marks(&text).unwrap().is_empty());
    let spans: String = doc
        .spans(&text)
        .unwrap()
        .filter_map(|s| match s {
            automerge::iter::Span::Text { text, .. } => Some(text),
            _ => None,
        })
        .collect();
    assert_eq!(spans, "bob hello");
    assert_eq!(doc.length(&text), 9);
    assert_eq!(doc.keys(ROOT).count(), 2);
    // counter slow path: alice's post-epoch increment is masked out
    assert_eq!(doc.get(ROOT, "c").unwrap().unwrap().0.as_i64(), Some(11));
    // values() must agree with keys(): alice's post-epoch put is filtered
    let values: Vec<_> = doc
        .values(ROOT)
        .map(|(v, _)| v.into_string().unwrap_or_default())
        .collect();
    assert!(
        !values.contains(&"alice".to_string()),
        "sig should be filtered by values(); got values={:?}",
        values
    );

    // transaction-scoped reads see the mask too
    let tx = doc.transaction();
    assert_eq!(tx.text(&text).unwrap(), "bob hello");
    assert_eq!(tx.get(ROOT, "c").unwrap().unwrap().0.as_i64(), Some(11));
    tx.rollback();
}

#[test]
fn current_state_patches_honour_mask() {
    // alice's post-epoch change is a counter increment; patches produced
    // by the current-state walk must report the masked counter value.
    let alice = Author::try_from("aaaa").unwrap();
    let bob = Author::try_from("bbbb").unwrap();
    let mut a = AutoCommit::from_config(automerge::Config::default().author(Some(alice.clone())));
    a.put(ROOT, "c", ScalarValue::counter(10)).unwrap();
    a.commit();
    let epoch = a.get_heads();
    a.increment(ROOT, "c", 5).unwrap();
    a.commit();
    let mut b = a.fork_with_author(Some(bob)).unwrap();
    b.increment(ROOT, "c", 1).unwrap();
    b.commit();
    a.merge(&mut b).unwrap();
    let mut doc = Automerge::load(&a.save()).unwrap();
    doc.mask_author(alice, &epoch);

    // sanity: the direct read path is masked
    assert_eq!(doc.get(ROOT, "c").unwrap().unwrap().0.as_i64(), Some(11));

    let patches = doc.current_state();
    let counter = patches.iter().find_map(|p| match &p.action {
        PatchAction::PutMap { key, value, .. } if key == "c" => value.0.as_i64(),
        _ => None,
    });
    assert_eq!(counter, Some(11));
}

#[test]
fn autocommit_isolation_reads_honour_mask() {
    let (doc, alice, epoch) = two_authors();
    let mut doc = AutoCommit::load(&doc.save()).unwrap();
    let heads = doc.get_heads();
    doc.mask_author(alice, &epoch);
    doc.isolate(&heads);
    assert!(doc.get(ROOT, "y").unwrap().is_none());
    // Open a transaction: scoped reads inside it must honour the mask too.
    doc.put(ROOT, "w", 4).unwrap();
    assert!(doc.get(ROOT, "y").unwrap().is_none());
    assert_eq!(doc.get(ROOT, "x").unwrap().unwrap().0.as_i64(), Some(1));
    doc.integrate();
}

#[test]
fn mask_list_insert_delete() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();

    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good.clone())));
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.splice(&list, 0, 0, [1, 2, 3]).unwrap();

    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    doc.merge(&mut fork).unwrap();
    let epoch = doc.get_heads();

    // Bad author inserts and deletes in the list. The delete targets an
    // element inserted before the epoch, so masking bad must undo it.
    fork.insert(&list, 1, 99).unwrap(); // [1, 99, 2, 3]
    fork.delete(&list, 3).unwrap(); // [1, 99, 2]
    doc.merge(&mut fork).unwrap();

    // Good author inserts anchored after bad's (to-be-masked) insert, and
    // at the head of the list.
    doc.insert(&list, 2, 100).unwrap(); // [1, 99, 100, 2]
    doc.insert(&list, 0, 0).unwrap(); // [0, 1, 99, 100, 2]

    let mut remote = AutoCommit::new();
    remote
        .load_incremental(&[doc.save(), fork.save()].concat())
        .unwrap();
    remote.mask_author(bad, &epoch);

    // Bad's insert of 99 is hidden, bad's delete of 3 is undone, and good's
    // inserts keep their positions even though 100 anchors after the hidden
    // 99.
    assert_eq!(remote.length(&list), 5);
    assert_eq!(remote.get(&list, 0).unwrap().unwrap().0, 0.into());
    assert_eq!(remote.get(&list, 1).unwrap().unwrap().0, 1.into());
    assert_eq!(remote.get(&list, 2).unwrap().unwrap().0, 100.into());
    assert_eq!(remote.get(&list, 3).unwrap().unwrap().0, 2.into());
    assert_eq!(remote.get(&list, 4).unwrap().unwrap().0, 3.into());
}

#[test]
fn mask_text_mark() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();

    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good.clone())));
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "hello world").unwrap();
    // Good author adds an italic mark on "world" before the epoch
    doc.mark(
        &text,
        Mark::new("italic".to_string(), true, 6, 11),
        ExpandMark::Both,
    )
    .unwrap();

    let epoch = doc.get_heads();
    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();

    // Bad author adds a bold mark on "hello"
    fork.mark(
        &text,
        Mark::new("bold".to_string(), true, 0, 5),
        ExpandMark::Both,
    )
    .unwrap();

    doc.merge(&mut fork).unwrap();

    let mut remote = AutoCommit::new();
    remote
        .load_incremental(&[doc.save(), fork.save()].concat())
        .unwrap();
    remote.update_diff_cursor();
    remote.mask_author(bad, &epoch);
    let patches = remote.diff_incremental();

    // Patches should reflect the removal of bad's bold mark but not italic
    let mark_patches: Vec<_> = patches
        .iter()
        .filter_map(|p| {
            if let PatchAction::Mark { marks } = &p.action {
                Some(marks)
            } else {
                None
            }
        })
        .collect();
    assert!(!mark_patches.is_empty(), "expected at least one Mark patch");
    let patch_names: Vec<&str> = mark_patches
        .iter()
        .flat_map(|marks| marks.iter().map(|m| m.name()))
        .collect();
    assert!(
        patch_names.contains(&"bold"),
        "expected a patch removing bold"
    );
    assert!(
        !patch_names.contains(&"italic"),
        "expected no patch touching italic"
    );

    // Bad's mark should be masked
    let marks = remote.marks(&text).unwrap();
    assert!(marks.iter().all(|m| m.name() != "bold"));

    // Good's italic mark should still exist
    assert!(marks.iter().any(|m| m.name() == "italic"));

    // spans() should show the italic mark on "world" but not bold on "hello"
    let spans: Vec<_> = remote.spans(&text).unwrap().collect();
    let has_italic = spans.iter().any(|s| {
        if let automerge::Span::Text { marks: Some(m), .. } = s {
            m.iter().any(|(name, _)| name == "italic")
        } else {
            false
        }
    });
    assert!(has_italic, "italic mark should survive mask");
    let has_bold = spans.iter().any(|s| {
        if let automerge::Span::Text { marks: Some(m), .. } = s {
            m.iter().any(|(name, _)| name == "bold")
        } else {
            false
        }
    });
    assert!(!has_bold, "bold mark should be masked");
}

#[test]
fn mask_valid_put_in_masked_object() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();

    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good.clone())));

    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    doc.merge(&mut fork).unwrap();
    let epoch = doc.get_heads();

    // Bad author creates a map object
    let bad_map = fork.put_object(ROOT, "bad_map", ObjType::Map).unwrap();
    doc.merge(&mut fork).unwrap();

    // Good author puts into the bad object
    doc.put(&bad_map, "good_key", "good_val").unwrap();

    let mut remote = AutoCommit::new();
    remote
        .load_incremental(&[doc.save(), fork.save()].concat())
        .unwrap();
    remote.mask_author(bad, &epoch);

    // The bad_map itself was created by bad, so it should be masked
    // Good author's put into it won't be visible since the parent is gone
    assert!(remote.get(ROOT, "bad_map").unwrap().is_none());
}

#[test]
fn cached_mask_handles_multi_op_changes() {
    let bad = Author::try_from("ffff").unwrap();

    let mut doc = AutoCommit::new();
    doc.put(ROOT, "good_key", "good").unwrap();

    // Bad author makes a SINGLE change containing multiple ops. The change
    // has seq=1, but its ops have global op-counters > 1 (the global counter
    // is incremented per op, across all actors).
    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork.put(ROOT, "k1", "v1").unwrap();
    fork.put(ROOT, "k2", "v2").unwrap();
    fork.put(ROOT, "k3", "v3").unwrap();
    fork.commit();

    let pre_mask_heads = fork.get_heads();

    // A second change which should actually be masked.
    fork.put(ROOT, "post_mask", "post").unwrap();
    fork.commit();

    doc.merge(&mut fork).unwrap();

    // Mask at heads after the multi-op change, so k1/k2/k3 stay; post_mask
    // goes.
    doc.mask_author(bad, &pre_mask_heads);

    // Sanity check: the indexed fast path correctly preserves k1/k2/k3.
    assert_eq!(doc.get(ROOT, "k1").unwrap().unwrap().0, "v1".into());
    assert_eq!(doc.get(ROOT, "k2").unwrap().unwrap().0, "v2".into());
    assert_eq!(doc.get(ROOT, "k3").unwrap().unwrap().0, "v3".into());
    assert!(doc.get(ROOT, "post_mask").unwrap().is_none());

    let keys: Vec<String> = doc.keys(ROOT).collect();
    assert!(keys.contains(&"good_key".to_string()));
    assert!(
        keys.contains(&"k1".to_string()),
        "k1 should be visible (before mask point); got keys={:?}",
        keys
    );
    assert!(
        keys.contains(&"k2".to_string()),
        "k2 should be visible (before mask point); got keys={:?}",
        keys
    );
    assert!(
        keys.contains(&"k3".to_string()),
        "k3 should be visible (before mask point); got keys={:?}",
        keys
    );
    assert!(
        !keys.contains(&"post_mask".to_string()),
        "post_mask should be filtered; got keys={:?}",
        keys
    );
}

/// Shrunk from `patches_replay_to_hydrate` (seed `d9712cca…`): alice marks
/// a range after her write-frontier boundary, so the mark is masked. A local
/// text insert at the mark's position must not stick to the invisible mark:
/// `InsertQuery` considered non-visible mark ops as sticky insertion
/// candidates, moving the insert past the masked mark's boundary op and
/// returning the mark op itself as the insert's predecessor element —
/// diverging from the (mask-aware) indexed fast path.
#[test]
fn regression_masked_mark_does_not_attract_inserts() {
    let alice = Author::try_from("aaaa").unwrap();
    let carol = Author::try_from("cccc").unwrap();
    let mut main = AutoCommit::from_config(
        automerge::Config::default()
            .text_encoding(TextEncoding::UnicodeCodePoint)
            .author(Some(carol.clone())),
    )
    .with_actor(ActorId::from(vec![0x01]))
    .unwrap();
    let text = main.put_object(ROOT, "text", ObjType::Text).unwrap();
    main.commit();
    let mut peer = main
        .fork_with_author(Some(alice.clone()))
        .unwrap()
        .with_actor(ActorId::from(vec![0xA0]))
        .unwrap();
    peer.split_block(&text, 0).unwrap();
    peer.commit();
    let boundary = peer.get_heads();
    peer.mark(
        &text,
        Mark::new("bold".into(), 0i64, 0, 1),
        ExpandMark::None,
    )
    .unwrap();
    peer.commit();
    main.mask_author(alice.clone(), &boundary);
    main.merge(&mut peer).unwrap();
    // Visible text is just the block marker; insert after it.
    main.splice_text(&text, 1, 0, "a").unwrap();
    assert_eq!(main.text(&text).unwrap(), "\u{fffc}a");
    // The insert's recorded predecessor is a real element, not a mark op:
    // the history round-trips and reads back identically.
    let reload = Automerge::load_with_options(
        &main.save(),
        LoadOptions::new().text_encoding(TextEncoding::UnicodeCodePoint),
    )
    .expect("saved document reloads");
    assert_eq!(
        main.document().hydrate(None),
        reload
            .clone()
            .with_write_frontier(main.document().get_write_frontier())
            .hydrate(None)
    );
    // Unmasking the mark reveals it without disturbing the inserted text.
    main.reveal_author(&alice);
    assert_eq!(main.text(&text).unwrap(), "\u{fffc}a");
    assert_eq!(
        main.document().hydrate(None),
        reload.hydrate(None),
        "unmasked view equals a fresh load without the policy"
    );
}

// ======================= authors & actors =======================

#[test]
fn mask_with_new_actor_same_author() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();

    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good.clone())));
    doc.put(ROOT, "key", "original").unwrap();

    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    let epoch = doc.get_heads();

    // Bad author makes changes with first actor
    fork.put(ROOT, "key1", "bad1").unwrap();

    // Create a new doc with the same bad author (different actor)
    let mut fork2 = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork2.put(ROOT, "key2", "bad2").unwrap();

    doc.merge(&mut fork).unwrap();

    let mut remote = AutoCommit::new();
    remote.mask_author(bad, &epoch);
    remote.merge(&mut doc).unwrap();

    // new actor already masked
    remote.update_diff_cursor();
    remote.merge(&mut fork2).unwrap();
    let patches = remote.diff_incremental();
    // patches should not contain bad keys
    for p in &patches {
        if let PatchAction::PutMap { key, .. } = &p.action {
            assert_ne!(key.as_str(), "key1");
            assert_ne!(key.as_str(), "key2");
        }
    }

    // Both actors under the bad author should be masked
    assert!(remote.get(ROOT, "key1").unwrap().is_none());
    assert!(remote.get(ROOT, "key2").unwrap().is_none());
    assert_eq!(
        remote.get(ROOT, "key").unwrap().unwrap().0,
        "original".into()
    );
    // iter() should not contain bad keys
    let iter_keys: Vec<_> = remote
        .iter()
        .filter_map(|item| item.key().map(String::from))
        .collect();
    assert!(!iter_keys.contains(&"key1".to_string()));
    assert!(!iter_keys.contains(&"key2".to_string()));
    assert!(iter_keys.contains(&"key".to_string()));
}

// Regression test for a bug in `change_graph::insert_actor`.
//
// When a new actor is inserted at a sorted position lower than existing
// actors, all existing actor indices shift up. `insert_actor` updates
// `self.actors`, `self.seq_index`, `self.actor_author`, and the per-node
// clocks in `clock_cache`, but it does **not** re-key the write-frontier mask.
// After a shift, the mask still has entries keyed at the old (now stale)
// indices.
//
// As a result, write-frontier mask (rebuilt from the stale mask) marks the
// wrong actors as masked. The slow query path that consults the active
// write-frontier clock then filters incorrectly.
#[test]
#[allow(deprecated)]
fn write_frontier_mask_survives_actor_reordering() {
    let bad = Author::try_from("ffff").unwrap();

    // Two actor IDs with deterministic sort order: `actor_late` sorts AFTER
    // `actor_early`. We add `actor_late` first, then `actor_early`, forcing
    // an actor reordering on the second add.
    let actor_late = ActorId::try_from("ff").unwrap();
    let actor_early = ActorId::try_from("00").unwrap();

    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::try_from("aa").unwrap()).unwrap(); // doc's own actor, between early and late
    doc.put(ROOT, "good_key", "good").unwrap();

    let pre_change = doc.get_heads();

    // First bad actor publishes a change.
    let mut fork_late = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork_late.set_actor(actor_late).unwrap();
    fork_late.put(ROOT, "late_actor_key", "from_late").unwrap();
    fork_late.commit();

    doc.merge(&mut fork_late).unwrap();

    // Mask bad at `pre_change` — bad has no pre-change history, so all of
    // bad's changes (current and future) should be masked.
    doc.mask_author(bad.clone(), &pre_change);

    // Sanity check: the late-actor key is correctly hidden.
    assert!(doc.get(ROOT, "late_actor_key").unwrap().is_none());

    // Now add a second bad actor with an ID that sorts BEFORE the existing
    // bad actor. This forces `insert_actor` to insert at a low index,
    // shifting the existing bad actor (and the doc actor) up.
    let mut fork_early = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork_early.set_actor(actor_early).unwrap();
    fork_early
        .put(ROOT, "early_actor_key", "from_early")
        .unwrap();
    fork_early.commit();
    doc.merge(&mut fork_early).unwrap();

    // After the actor reordering, both bad-actor keys should still be
    // masked (same author).
    assert!(
        doc.get(ROOT, "late_actor_key").unwrap().is_none(),
        "late_actor_key should remain masked after actor reordering"
    );
    assert!(
        doc.get(ROOT, "early_actor_key").unwrap().is_none(),
        "early_actor_key should be masked (same author)"
    );

    let keys: Vec<String> = doc.keys(ROOT).collect();
    assert!(
        keys.contains(&"good_key".to_string()),
        "good_key should remain visible; got keys={:?}",
        keys
    );
    assert!(
        !keys.contains(&"late_actor_key".to_string()),
        "late_actor_key should be filtered by keys(); got keys={:?}",
        keys
    );
    assert!(
        !keys.contains(&"early_actor_key".to_string()),
        "early_actor_key should be filtered by keys(); got keys={:?}",
        keys
    );
}

// Each author in a batch is bound to its own actor, whatever order the
// actors sort in.
#[test]
fn batch_with_two_new_actors_binds_each_author_to_its_own_actor() {
    let hidden = Author::try_from("ffff").unwrap();
    let shown = Author::try_from("aaaa").unwrap();

    // `actor_late` sorts after `actor_early`, and the batch applies
    // late-first, so inserting `actor_early` shifts `actor_late` up by one.
    let actor_late = ActorId::try_from("ff").unwrap();
    let actor_early = ActorId::try_from("00").unwrap();

    // Sorts between the two, so a stale index can land on it.
    let mut doc = AutoCommit::new()
        .with_actor(ActorId::try_from("aa").unwrap())
        .unwrap();
    doc.put(ROOT, "good_key", "good").unwrap();
    doc.commit();
    let epoch = doc.get_heads();

    // A new author would otherwise mint a fresh random actor, so pin the
    // actor id or the chosen sort order is lost.
    let mut fork_late = doc
        .fork_with_options(
            ForkOptions::default()
                .author(Some(hidden.clone()))
                .actor(actor_late),
        )
        .unwrap();
    fork_late.put(ROOT, "late_key", "from_late").unwrap();
    fork_late.commit();

    let mut fork_early = doc
        .fork_with_options(
            ForkOptions::default()
                .author(Some(shown.clone()))
                .actor(actor_early),
        )
        .unwrap();
    fork_early.put(ROOT, "early_key", "from_early").unwrap();
    fork_early.commit();

    doc.mask_author(hidden.clone(), &epoch);

    // One batch: separate merges would not interleave the insertions.
    let mut changes = fork_late.get_changes(&epoch);
    changes.extend(fork_early.get_changes(&epoch));
    doc.apply_changes(changes).unwrap();

    assert!(
        doc.get(ROOT, "late_key").unwrap().is_none(),
        "the masked author's op must be hidden"
    );
    assert!(
        doc.get(ROOT, "early_key").unwrap().is_some(),
        "the unmasked author's op must stay visible"
    );
    assert!(
        doc.get(ROOT, "good_key").unwrap().is_some(),
        "the document's own op must stay visible"
    );
}

// TODO(finto): test mask at empty heads, i.e. document inception

// Regression: hydration with no heads and with explicitly supplied current
// heads must both apply the active mask, including when summing counter
// increments (which cannot rely on the visibility index alone).
#[test]
fn mask_reflected_in_hydrate_with_implicit_and_explicit_current_heads() {
    let ffff = Author::try_from("ffff").unwrap();
    let aaaa = Author::try_from("aaaa").unwrap();

    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(ffff.clone())));
    doc.put(ROOT, "key1", "val1").unwrap();
    doc.put(ROOT, "counter", ScalarValue::counter(10)).unwrap();
    doc.increment(ROOT, "counter", 1).unwrap();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.splice(&list, 0, 0, [1, 2, 3, 4]).unwrap();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "hello world").unwrap();
    let heads1 = doc.get_heads();
    let before = doc.hydrate(&ROOT, None).unwrap();

    doc = doc.fork_with_author(Some(aaaa.clone())).unwrap();
    doc.put(ROOT, "key1", "val2").unwrap();
    doc.increment(ROOT, "counter", 2).unwrap();
    doc.insert(&list, 3, "cat").unwrap();
    doc.splice_text(&text, 6, 0, "big ").unwrap();
    let heads2 = doc.get_heads();
    let after = doc.hydrate(&ROOT, None).unwrap();
    assert_ne!(before, after);

    doc.mask_author(aaaa.clone(), &heads1);
    assert_eq!(
        doc.hydrate(&ROOT, None).unwrap(),
        before,
        "materializing with no heads must hide masked ops"
    );
    assert_eq!(doc.get_heads(), heads2);
    assert_eq!(
        doc.hydrate(&ROOT, Some(ViewPoint::from(&heads2))).unwrap(),
        before,
        "current heads must also exclude masked counter increments"
    );
    assert_eq!(
        doc.document().hydrate(Some(ViewPoint::from(&heads2))),
        before
    );
    assert_eq!(
        doc.hydrate(&ROOT, Some(ViewPoint::from(&heads1))).unwrap(),
        before
    );

    doc.reveal_author(&aaaa);
    assert_eq!(
        doc.hydrate(&ROOT, None).unwrap(),
        after,
        "unmask must restore the materialized state"
    );
    assert_eq!(doc.get_heads(), heads2);
    assert_eq!(
        doc.hydrate(&ROOT, Some(ViewPoint::from(&heads2))).unwrap(),
        after
    );
    assert_eq!(
        doc.document().hydrate(Some(ViewPoint::from(&heads2))),
        after
    );
    assert_eq!(
        doc.hydrate(&ROOT, Some(ViewPoint::from(&heads1))).unwrap(),
        before
    );
}

/// Positional reads share the indexed fast path with `text()`/`length()`,
/// but register selection within an element is op-by-op: a delete from a
/// masked author must not hide the character it targeted. The reload
/// oracle (fresh `load` + the same policy) materializes independently of
/// the live document's index state.
#[test]
fn masked_text_delete_preserves_positional_get() {
    let good = Author::try_from("900d").unwrap();
    let bad = Author::try_from("badd").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good)));
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "abc").unwrap();
    doc.commit();

    let mut b = doc.fork_with_author(Some(bad.clone())).unwrap();
    b.splice_text(&text, 0, 1, "").unwrap();
    b.commit();

    doc.merge(&mut b).unwrap();
    doc.mask_author(bad, &[]);

    assert_eq!(doc.text(&text).unwrap(), "abc");
    assert_eq!(doc.length(&text), 3);

    let oracle = Automerge::load(&doc.document().save())
        .unwrap()
        .with_write_frontier(doc.document().get_write_frontier());
    let heads = doc.get_heads();
    let live = doc.get(&text, 0).unwrap().map(|v| v.0.into_owned());
    let at = doc
        .get_at(&text, 0, &heads)
        .unwrap()
        .map(|v| v.0.into_owned());
    let reload = oracle.get(&text, 0).unwrap().map(|v| v.0.into_owned());
    assert_eq!(live, at, "get vs get_at at current heads");
    assert_eq!(live, reload, "get vs fresh reload oracle");
    assert_eq!(
        live.and_then(|v| v.into_string().ok()),
        Some("a".to_string()),
        "positional get must see the restored first character"
    );
}

/// The list fast seeker's counter aggregation (`FixCounters`) must not sum
/// increments from a masked author: a counter of 10 incremented by 5 by a
/// masked author must still read 10.
#[test]
fn masked_list_increment_does_not_leak() {
    let good = Author::try_from("900d").unwrap();
    let bad = Author::try_from("badd").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good)));
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, ScalarValue::counter(10)).unwrap();
    doc.commit();

    let mut b = doc.fork_with_author(Some(bad.clone())).unwrap();
    b.increment(&list, 0, 5).unwrap();
    b.commit();

    doc.merge(&mut b).unwrap();
    doc.mask_author(bad, &[]);

    let oracle = Automerge::load(&doc.document().save())
        .unwrap()
        .with_write_frontier(doc.document().get_write_frontier());
    let live = doc.get(&list, 0).unwrap().map(|v| v.0.into_owned());
    let reload = oracle.get(&list, 0).unwrap().map(|v| v.0.into_owned());
    assert_eq!(live, reload, "get vs fresh reload oracle");
    assert_eq!(
        live.and_then(|v| v.as_i64()),
        Some(10),
        "masked increment must not leak into positional counter reads"
    );
}

// ==================== transitions & patch log ====================

#[test]
fn mask_is_included_in_incremental_diff() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good)));
    doc.put(ROOT, "key", "original").unwrap();
    let epoch = doc.get_heads();

    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork.put(ROOT, "key", "replacement").unwrap();
    doc.merge(&mut fork).unwrap();
    doc.update_diff_cursor();
    let heads = doc.get_heads();

    doc.mask_author(bad, &epoch);
    // The write-frontier changes the visible state without advancing the heads,
    // but incremental diffs must still include the transition.
    let patches = doc.diff_incremental();
    assert_eq!(doc.get_heads(), heads);
    assert_eq!(doc.get(ROOT, "key").unwrap().unwrap().0, "original".into());
    assert_eq!(patches.len(), 1);
    assert!(matches!(
        &patches[0].action,
        PatchAction::PutMap { key, value, .. }
            if key == "key" && value.0 == "original".into()
    ));

    assert!(doc.diff_incremental().is_empty());
}

#[test]
fn unmask_is_included_in_incremental_diff() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good)));
    doc.put(ROOT, "key", "original").unwrap();

    // Bad overwrites the key before the epoch, then makes more changes
    // after it.
    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork.put(ROOT, "key", "value2").unwrap();
    doc.merge(&mut fork).unwrap();
    let epoch = doc.get_heads();
    fork.put(ROOT, "key", "replacement").unwrap();
    fork.put(ROOT, "new_key", "new_bad_value").unwrap();
    doc.merge(&mut fork).unwrap();

    doc.mask_author(bad.clone(), &epoch);
    // Post-epoch changes are hidden; the pre-epoch overwrite survives.
    assert_eq!(doc.get(ROOT, "key").unwrap().unwrap().0, "value2".into());
    assert!(doc.get(ROOT, "new_key").unwrap().is_none());
    let all = doc.get_all(ROOT, "key").unwrap();
    assert!(all.iter().any(|(v, _)| *v == "value2".into()));
    let iter_keys: Vec<_> = doc
        .iter()
        .filter_map(|item| item.key().map(String::from))
        .collect();
    assert!(iter_keys.contains(&"key".to_string()));
    assert!(!iter_keys.contains(&"new_key".to_string()));

    doc.update_diff_cursor();
    let heads = doc.get_heads();

    doc.reveal_author(&bad);
    let patches = doc.diff_incremental();
    assert_eq!(doc.get_heads(), heads);
    assert_eq!(
        doc.get(ROOT, "key").unwrap().unwrap().0,
        "replacement".into()
    );
    assert_eq!(
        doc.get(ROOT, "new_key").unwrap().unwrap().0,
        "new_bad_value".into()
    );
    let iter_keys: Vec<_> = doc
        .iter()
        .filter_map(|item| item.key().map(String::from))
        .collect();
    assert!(iter_keys.contains(&"key".to_string()));
    assert!(iter_keys.contains(&"new_key".to_string()));
    assert_eq!(patches.len(), 2);
    assert!(patches.iter().any(|p| matches!(
        &p.action,
        PatchAction::PutMap { key, value, .. }
            if key == "key" && value.0 == "replacement".into()
    )));
    assert!(patches.iter().any(|p| matches!(
        &p.action,
        PatchAction::PutMap { key, value, .. }
            if key == "new_key" && value.0 == "new_bad_value".into()
    )));

    assert!(doc.diff_incremental().is_empty());
}

#[test]
fn historical_diff_reflects_current_write_frontier_state() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good)));
    doc.put(ROOT, "key", "original").unwrap();
    let epoch = doc.get_heads();
    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork.put(ROOT, "key", "replacement").unwrap();
    doc.merge(&mut fork).unwrap();
    let heads = doc.get_heads();

    // Repeating a historical diff reflects changes in write-frontier state even
    // though the heads have not changed.
    let original = doc.diff([], &heads);
    doc.mask_author(bad.clone(), &epoch);
    let masked = doc.diff([], &heads);
    assert_ne!(masked, original);
    doc.reveal_author(&bad);
    assert_eq!(doc.diff([], &heads), original);

    doc.update_diff_cursor();
    assert!(doc.diff(&heads, &heads).is_empty());
    doc.mask_author(bad.clone(), &epoch);
    assert_eq!(doc.diff_incremental(), masked);
    assert!(doc.diff_incremental().is_empty());
    doc.reveal_author(&bad);
    assert_eq!(doc.diff_incremental(), original);
    assert!(doc.diff_incremental().is_empty());

    // Historical diffs never return cursor-relative visibility transitions.
    // Resetting the cursor discards those transitions, so the next incremental
    // diff instead returns the current state from the empty document.
    doc.mask_author(bad, &epoch);
    assert!(doc.diff(&heads, &heads).is_empty());
    doc.reset_diff_cursor();
    assert!(doc.diff(&heads, &heads).is_empty());
    assert_eq!(doc.diff_incremental(), masked);
    assert!(doc.diff_incremental().is_empty());
}

#[test]
fn write_frontier_preserves_pending_patch_paths_and_order() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good)));
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    let good_map = doc.insert_object(&list, 0, ObjType::Map).unwrap();
    doc.put(&good_map, "value", "initial").unwrap();
    let epoch = doc.get_heads();

    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    let bad_map = fork.insert_object(&list, 0, ObjType::Map).unwrap();
    fork.put(&bad_map, "bad", true).unwrap();
    doc.merge(&mut fork).unwrap();
    let mut view = doc.hydrate(&ROOT, None).unwrap();
    doc.update_diff_cursor();

    // The same object's path moves from list[1] to list[0] and back. Keep
    // edits pending across both transitions to exercise path resolution and
    // ordering.
    doc.put(&good_map, "value", "before mask").unwrap();
    doc.mask_author(bad.clone(), &epoch);
    doc.put(&good_map, "value", "before unmask").unwrap();
    doc.reveal_author(&bad);
    doc.put(&good_map, "value", "after unmask").unwrap();

    view.apply_patches(TextEncoding::UnicodeCodePoint, doc.diff_incremental())
        .unwrap();
    assert_eq!(view, doc.hydrate(&ROOT, None).unwrap());
    assert!(doc.diff_incremental().is_empty());
}

#[test]
#[allow(deprecated)]
fn write_frontier_view_diff_tracks_actor_reordering() {
    let author = Author::try_from("aaaa").unwrap();
    let mut doc = Automerge::from_config(
        automerge::Config::default()
            .text_encoding(TextEncoding::UnicodeCodePoint)
            .author(Some(author.clone())),
    )
    .with_actor(ActorId::from(vec![0x80]))
    .unwrap();
    let mut tx = doc.transaction();
    let text = tx.put_object(ROOT, "text", ObjType::Text).unwrap();
    tx.splice_text(&text, 0, 0, "abc").unwrap();
    tx.commit();
    doc.mask_author(author.clone(), &[]);
    let mut view = doc.hydrate(None);
    let before = doc.view_point();
    doc.reveal_author(&author);

    // The view taken before the reveal already references actor 0x80. A
    // subsequent transaction inserts actor 0x00 before it in the actor table.
    // These fixed identities make the required reindexing deterministic.
    doc = doc
        .fork_with_author(Some(Author::try_from("bbbb").unwrap()))
        .unwrap();
    doc.set_actor(ActorId::from(vec![0x00])).unwrap();
    let mut tx = doc.transaction();
    tx.put(ROOT, "other", 1).unwrap();
    tx.commit();

    assert_eq!(doc.text(&text).unwrap(), "abc");
    assert_eq!(doc.get(ROOT, "other").unwrap().unwrap().0, 1.into());
    let patches = doc.diff(&before, doc.view_point());
    view.apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();
    assert_eq!(view, doc.hydrate(None));
}

#[test]
fn mask_tracks_the_isolated_view() {
    let good = Author::try_from("aaaa").unwrap();
    let bad = Author::try_from("ffff").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(good)));
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, 1).unwrap();
    let epoch = doc.get_heads();
    let mut fork = doc.fork_with_author(Some(bad.clone())).unwrap();
    fork.insert(&list, 0, 2).unwrap();
    doc.merge(&mut fork).unwrap();

    doc.isolate(&epoch);
    let mut view = doc.hydrate(&ROOT, Some(ViewPoint::from(&epoch))).unwrap();
    doc.update_diff_cursor();
    // Neither transition changes the isolated view. Only integration should
    // produce the insertion patch in the internal log.
    doc.mask_author(bad.clone(), &epoch);
    doc.reveal_author(&bad);
    doc.integrate();
    view.apply_patches(TextEncoding::UnicodeCodePoint, doc.diff_incremental())
        .unwrap();
    assert_eq!(view, doc.hydrate(&ROOT, None).unwrap());
}

// ============================ policy ============================

// `replacing_write_frontier_equals_fresh_load_with_new_policy` lived here; it
// is superseded by the generated `BulkReplacePolicy` op in
// `tests/write_frontier_parity.rs`, which checks the same fresh-load
// equivalence (and the logged-transition replay) against generated
// documents and policies on every occurrence.

#[test]
fn set_write_frontier_view_diff_replays_to_hydrate() {
    use std::collections::HashMap;

    let (mut doc, alice, epoch) = two_authors();
    let bob = Author::try_from("bbbb").unwrap();
    doc.set_write_frontier(HashMap::from([(alice.clone(), epoch.clone())]));

    let mut view = doc.hydrate(None);
    let before = doc.view_point();
    doc.set_write_frontier(HashMap::from([(bob, Vec::new())]));
    let patches = doc.diff(&before, doc.view_point());
    view.apply_patches(doc.text_encoding(), patches).unwrap();
    assert_eq!(view, doc.hydrate(None));

    // Replacing with the empty policy is also one view transition, and
    // restores full visibility.
    let before = doc.view_point();
    doc.set_write_frontier(HashMap::new());
    let patches = doc.diff(&before, doc.view_point());
    view.apply_patches(doc.text_encoding(), patches).unwrap();
    assert_eq!(view, doc.hydrate(None));
    assert!(doc.get_write_frontier().is_empty());
    assert_eq!(doc.get(ROOT, "y").unwrap().unwrap().0.as_i64(), Some(2));
    assert_eq!(doc.get(ROOT, "z").unwrap().unwrap().0.as_i64(), Some(3));
}

#[test]
fn load_change_chunks_applies_write_frontier() {
    use std::collections::HashMap;

    let (doc, alice, epoch) = two_authors();
    // Save as raw change chunks (no document chunk).
    let mut bytes = Vec::new();
    for c in doc.get_changes(&[]) {
        bytes.extend(c.raw_bytes());
    }
    let write_frontier: HashMap<_, _> = [(alice, epoch)].into_iter().collect();
    let loaded = Automerge::load_with_options(
        &bytes,
        automerge::LoadOptions::new().write_frontier(write_frontier.clone()),
    )
    .unwrap();
    assert!(loaded.get(ROOT, "y").unwrap().is_none());
    assert_eq!(loaded.keys(ROOT).count(), 2);
    assert_eq!(loaded.get_write_frontier(), write_frontier);
    // The initial-state patches after load must be masked too.
    let patches = loaded.diff([], loaded.get_heads());
    assert!(!patches
        .iter()
        .any(|p| matches!(&p.action, PatchAction::PutMap { key, .. } if key == "y")));
}

/// A frontier at the document's heads hides no existing op, so the indexes
/// built during load are already correct and the masked reindex is skipped.
/// The mask must still be present — a fresh op by the masked author is hidden
/// — and the document must read identically to an unmasked load.
#[test]
fn load_with_write_frontier_at_heads_hides_nothing() {
    use std::collections::HashMap;

    let (doc, alice, _) = two_authors();
    let bytes = doc.save();
    let heads = doc.get_heads();
    let write_frontier: HashMap<_, _> = [(alice.clone(), heads)].into_iter().collect();

    let mut loaded = Automerge::load_with_options(
        &bytes,
        automerge::LoadOptions::new().write_frontier(write_frontier.clone()),
    )
    .unwrap()
    .fork_with_author(Some(alice.clone()))
    .unwrap();

    assert!(loaded.is_author_masked(&alice));
    assert_eq!(loaded.get_write_frontier(), write_frontier);
    assert_eq!(
        loaded.keys(ROOT).collect::<Vec<_>>(),
        doc.keys(ROOT).collect::<Vec<_>>()
    );
    assert!(
        loaded.get(ROOT, "y").unwrap().is_some(),
        "y is at the boundary"
    );

    loaded
        .transact(|tx| {
            use automerge::transaction::Transactable;
            tx.put(ROOT, "after", 1)
        })
        .unwrap();
    assert!(
        loaded.get(ROOT, "after").unwrap().is_none(),
        "alice's op after the boundary is hidden"
    );
}

/// A frontier before the document's heads hides existing ops, so the indexes
/// built during load must be rebuilt under the mask.
#[test]
fn load_with_write_frontier_before_heads_hides_later_ops() {
    use std::collections::HashMap;

    let (doc, alice, epoch) = two_authors();
    let bytes = doc.save();
    let write_frontier: HashMap<_, _> = [(alice.clone(), epoch)].into_iter().collect();

    let loaded = Automerge::load_with_options(
        &bytes,
        automerge::LoadOptions::new().write_frontier(write_frontier),
    )
    .unwrap();

    assert!(
        loaded.get(ROOT, "x").unwrap().is_some(),
        "x is at the boundary"
    );
    assert!(loaded.get(ROOT, "y").unwrap().is_none(), "y is after it");
    assert!(loaded.get(ROOT, "z").unwrap().is_some(), "bob is unmasked");
    assert_eq!(loaded.keys(ROOT).count(), 2);
}

/// The `load_incremental` empty-document fast path replaces the document
/// wholesale; it must carry over the local author (before the actor, so the
/// actor is not regenerated) as well as the actor and write-frontier policy.
/// Otherwise a masked local author's next edit is indexed visible and its
/// change loses the author footer.
#[test]
fn load_incremental_into_empty_doc_preserves_author() {
    let alice = Author::try_from("aaaa").unwrap();
    let mut doc = Automerge::from_config(automerge::Config::default().author(Some(alice.clone())));
    doc.mask_author(alice.clone(), &[]);

    // A non-empty document from another author.
    let mut other = AutoCommit::from_config(
        automerge::Config::default().author(Some(Author::try_from("bbbb").unwrap())),
    );
    other.put(ROOT, "seed", 1).unwrap();
    let bytes = other.document().save();

    doc.load_incremental(&bytes).unwrap();
    assert_eq!(
        doc.get_author(),
        Some(&alice),
        "the empty-doc fast path must keep the local author"
    );
    assert!(doc.is_author_masked(&alice));

    doc.transact(|tx| {
        use automerge::transaction::Transactable;
        tx.put(ROOT, "x", 1)
    })
    .unwrap();
    assert!(
        doc.get(ROOT, "x").unwrap().is_none(),
        "the masked local author's edit must stay hidden"
    );
    let change = doc.get_last_local_change().expect("local change exists");
    assert_eq!(
        change.author(),
        Some(alice),
        "the change must carry the author footer"
    );
}

/// Both fork flavours carry the process-local write-frontier policy: `fork`
/// clones it, and `fork_at` re-applies it after rebuilding from the
/// selected changes.
#[test]
fn fork_and_fork_at_carry_write_frontier() {
    let (mut doc, alice, epoch) = two_authors();
    doc.mask_author(alice.clone(), &epoch);
    assert!(doc.get(ROOT, "y").unwrap().is_none());

    let fork = doc.fork();
    assert!(fork.is_author_masked(&alice));
    assert!(fork.get(ROOT, "y").unwrap().is_none());

    let fork_at = doc.fork_at(doc.get_heads()).unwrap();
    assert!(fork_at.is_author_masked(&alice));
    assert!(
        fork_at.get(ROOT, "y").unwrap().is_none(),
        "fork_at must not materialize the masked author"
    );
}

/// `fork_at` a view point with a write-frontier gives the fork that
/// write-frontier, not the document's: here, nothing masked.
#[test]
fn fork_at_view_point_takes_its_write_frontier() {
    let (mut doc, alice, epoch) = two_authors();
    let revealed = doc.view_point();
    doc.mask_author(alice.clone(), &epoch);

    let fork = doc.fork_at(&revealed).unwrap();
    assert!(!fork.is_author_masked(&alice));
    assert_eq!(fork.get(ROOT, "y").unwrap().unwrap().0, 2.into());
    assert_eq!(fork.view_point(), revealed);
}

/// As above, but the view point masks an author the document reveals.
#[test]
fn fork_at_masked_view_point_masks_the_fork() {
    let (mut doc, alice, epoch) = two_authors();
    doc.mask_author(alice.clone(), &epoch);
    let masked = doc.view_point();
    doc.reveal_author(&alice);

    let fork = doc.fork_at(&masked).unwrap();
    assert!(fork.is_author_masked(&alice));
    assert!(fork.get(ROOT, "y").unwrap().is_none());
    assert_eq!(fork.view_point(), masked);
}

/// `fork_at` a view point without a write-frontier keeps the document's, as
/// `fork_at` bare heads does.
#[test]
fn fork_at_view_point_without_write_frontier_takes_the_documents() {
    let (mut doc, alice, epoch) = two_authors();
    doc.mask_author(alice.clone(), &epoch);

    let fork = doc.fork_at(ViewPoint::new(doc.get_heads())).unwrap();
    assert!(fork.is_author_masked(&alice));
    assert_eq!(fork.view_point(), doc.view_point());
}

/// The forced-slow oracle materialises the current view through the
/// filtered (non-indexed) path; under a write-frontier mask it must agree with
/// the indexed fast path used by `hydrate(None)`.
#[test]
fn forced_slow_hydrate_matches_current_under_mask() {
    let (mut doc, alice, epoch) = two_authors();
    doc.mask_author(alice, &epoch);
    assert_eq!(
        doc.hydrate(None),
        doc.read_forced_slow_hydrate(),
        "indexed fast path disagrees with the forced-slow filtered path"
    );
}

/// Replaying mark/block patches into the rich-text model reproduces the
/// document's own `spans()`; `hydrate::Value` cannot hold marks or block
/// markers, so this model is the oracle for `Mark`/`SplitBlock` replay.
#[test]
fn rich_model_replays_mark_patches() {
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "hello").unwrap();
    doc.update_diff_cursor();

    let mut model = rich_model::RichText::from_doc(doc.document(), &text);
    doc.mark(
        &text,
        Mark {
            start: 0,
            end: 5,
            name: "bold".into(),
            value: true.into(),
        },
        ExpandMark::Both,
    )
    .unwrap();
    doc.split_block(&text, 2).unwrap();

    for patch in doc.diff_incremental() {
        if patch.obj == text {
            model.apply(&patch);
        }
    }
    assert_eq!(model, rich_model::RichText::from_doc(doc.document(), &text));
}

/// A hash boundary resolved during a load survives conversion to the `next`
/// API, which frees interior hashes: the author stays masked at the boundary
/// rather than becoming entirely hidden.
#[test]
fn loaded_hash_boundary_survives_into_next() {
    use automerge::next::ReadDoc as _;
    let alice = Author::try_from("aaaa").unwrap();
    let mut a = AutoCommit::from_config(automerge::Config::default().author(Some(alice.clone())));
    a.put(ROOT, "early", 1).unwrap();
    a.commit();
    let boundary = a.get_heads();
    for i in 0..40 {
        a.put(ROOT, format!("late{i}"), i).unwrap();
        a.commit();
    }
    let saved = a.save();

    let options = automerge::LoadOptions::new()
        .write_frontier(std::collections::HashMap::from([(alice.clone(), boundary)]));
    let mut next = Automerge::load_with_options(&saved, options)
        .unwrap()
        .into_next()
        .unwrap();
    assert_eq!(next.get_write_frontier()[&alice].len(), 1);

    let mut other = AutoCommit::new();
    other.put(ROOT, "other", 1).unwrap();
    next.apply_changes(other.get_changes(&[])).unwrap();

    assert!(next.get(ROOT, "early").unwrap().is_some());
    assert!(next.get(ROOT, "late0").unwrap().is_none());
    assert_eq!(next.get_write_frontier()[&alice].len(), 1);
}

/// A view's cached clock is only reused by the document that made it: a fork
/// with the same number of actors but a different table must not reuse it.
#[test]
#[allow(deprecated)]
fn view_from_a_fork_is_not_trusted() {
    use automerge::next::{transaction::Transactable as _, AutoCommit as Next};
    let mut a = Next::new();
    a.put(ROOT, "x", 1).unwrap();
    a.commit();
    let mut b = a.fork();
    a.set_actor(ActorId::from(vec![0x10])).unwrap();
    a.put(ROOT, "p", 1).unwrap();
    a.commit();
    b.set_actor(ActorId::from(vec![0x20])).unwrap();
    b.put(ROOT, "q", 1).unwrap();
    b.commit();
    let view = a.view_point();
    let after = b.view_point();
    assert!(matches!(
        b.diff(&view, &after),
        Err(automerge::AutomergeError::InvalidChangeId(_))
    ));
}

/// A view point's boundary the document holds bounds its author even when it
/// is outside the history of the view point's heads, as in audit mode.
#[test]
fn view_point_resolves_boundaries_outside_its_heads() {
    use automerge::next::{transaction::Transactable as _, AutoCommit as Next};
    use automerge::next::{ViewPoint, WriteFrontier};
    let alice = Author::try_from("aaaa").unwrap();
    let mut doc =
        Next::from_config(automerge::Config::default().author(Some(alice.clone()))).unwrap();
    doc.put(ROOT, "a1", 1).unwrap();
    doc.commit();
    let early = doc.get_heads();
    doc.put(ROOT, "a2", 2).unwrap();
    doc.commit();
    let late = doc.get_heads();
    doc = doc.fork_with_author(None).unwrap();
    doc.put(ROOT, "other", 3).unwrap();
    doc.commit();

    let frontier = WriteFrontier::from(std::collections::HashMap::from([(alice.clone(), late)]));
    let before = ViewPoint::from(early).with_write_frontier(frontier.clone());
    let after = ViewPoint::from(doc.get_heads()).with_write_frontier(frontier);
    let patches = doc.diff(&before, &after).unwrap();
    let keys: Vec<_> = patches
        .iter()
        .filter_map(|p| match &p.action {
            PatchAction::PutMap { key, .. } => Some(key.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(keys, vec!["a2", "other"]);
}

/// A masked author's new actor arriving in an apply is hidden from its first
/// op, without a rebuild: its author is known before the ops are indexed.
#[test]
fn masked_authors_new_actor_is_hidden_on_arrival() {
    let alice = Author::try_from("aaaa").unwrap();
    let mut doc = AutoCommit::from_config(automerge::Config::default().author(Some(alice.clone())));
    doc.put(ROOT, "early", 1).unwrap();
    doc.commit();
    let boundary = doc.get_heads();

    let mut other = AutoCommit::new();
    other.put(ROOT, "other", 1).unwrap();
    doc.merge(&mut other).unwrap();
    doc.mask_author(alice.clone(), &boundary);

    let mut device = doc.fork_with_author(Some(alice)).unwrap();
    device.put(ROOT, "late", 2).unwrap();
    device.put(ROOT, "early", 3).unwrap();
    device.commit();
    doc.merge(&mut device).unwrap();

    assert_eq!(doc.get(ROOT, "late").unwrap(), None);
    assert_eq!(
        doc.get(ROOT, "early").unwrap().map(|(v, _)| v.as_i64()),
        Some(Some(1))
    );
}

#[test]
fn next_write_frontier_names_each_masked_authors_heads() {
    use automerge::next::{transaction::Transactable as _, AutoCommit as Next};
    let alice = Author::try_from("aaaa").unwrap();
    let mut doc =
        Next::from_config(automerge::Config::default().author(Some(alice.clone()))).unwrap();
    assert!(doc.write_frontier().is_empty());
    doc.put(ROOT, "a", 1).unwrap();
    doc.commit();
    let heads = doc.get_heads();
    doc.mask_author(alice.clone(), &heads);
    let frontier = doc.write_frontier();
    assert_eq!(
        frontier.get_write_frontier_for_author(&alice),
        Some(heads.as_slice())
    );
    assert_eq!(frontier.get_write_frontier(), &doc.get_write_frontier());
}
