// Actors are pinned so register order, and so the patches, are fixed.
#![allow(deprecated)]

use std::ops::Range;

use crate::{
    exid::ExId,
    marks::{ExpandMark, Mark},
    op_set2::types::Action,
    transaction::{Transactable, Transaction},
    types::ObjId,
    ActorId, ChangeHash, ObjType, ScalarValue, ROOT,
};

use crate::autocommit::AutoCommit;

use crate::automerge::view::ActorBoundClock;
use crate::automerge::Automerge;

fn cursor_at(doc: &Automerge, heads: &[ChangeHash]) -> ActorBoundClock {
    ActorBoundClock::new(doc.visible(heads), doc.causal_clock(heads), doc.actors())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Via {
    Local,
    Apply,
    Batch,
    Load,
}

fn dirty_ranges(doc: &Automerge) -> Vec<Range<usize>> {
    doc.ops().dirty_runs().collect()
}

fn ranges_contain(ranges: &[Range<usize>], needle: Range<usize>) -> bool {
    ranges
        .iter()
        .any(|range| range.start <= needle.start && needle.end <= range.end)
}

fn assert_dirty_diff_matches_full(doc: &Automerge, before: &[ChangeHash], after: &[ChangeHash]) {
    let full = doc.diff(before, after);
    assert_eq!(after, doc.get_heads().as_slice());
    let dirty = doc.dirty_diff_patches(&cursor_at(doc, before));
    assert_eq!(dirty, full, "dirty diff differs from full diff");
}

fn assert_autocommit_incremental_matches_full(
    doc: &mut AutoCommit,
    before: &[ChangeHash],
    after: &[ChangeHash],
) {
    let full = doc.document().diff(before, after);
    let incremental = doc.diff_incremental();
    assert_eq!(incremental, full, "incremental diff differs from full diff");
}

fn assert_local_edit_matches_full<T>(
    setup: impl FnOnce(&mut Transaction<'_>) -> T,
    edit: impl FnOnce(&mut Transaction<'_>, &T),
) -> (Automerge, T) {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let obj = setup(&mut tx);
    tx.commit();

    doc.ops_mut().clear_dirty();
    let before = doc.get_heads();
    let mut tx = doc.transaction();
    edit(&mut tx, &obj);
    tx.commit();
    let after = doc.get_heads();

    assert_dirty_diff_matches_full(&doc, &before, &after);
    (doc, obj)
}

#[allow(deprecated)]
fn assert_remote_edit_matches_full<T>(
    mut doc1: Automerge,
    remote_actor: Option<ActorId>,
    setup: impl FnOnce(&mut Transaction<'_>) -> T,
    local: impl FnOnce(&mut Transaction<'_>, &T),
    remote: impl FnOnce(&mut Transaction<'_>, &T),
    via: Via,
) -> (Automerge, T) {
    let mut tx = doc1.transaction();
    let obj = setup(&mut tx);
    tx.commit();
    let mut doc2 = doc1.fork();
    if let Some(actor) = remote_actor {
        doc2.set_actor(actor).unwrap();
    }

    let mut tx = doc1.transaction();
    local(&mut tx, &obj);
    tx.commit();
    let mut tx = doc2.transaction();
    remote(&mut tx, &obj);
    tx.commit();

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    match via {
        Via::Local => unreachable!("a local edit has nothing to deliver"),
        Via::Apply => doc1.apply_changes(doc2.get_changes(&before)).unwrap(),
        Via::Batch => doc1.apply_changes_batch(doc2.get_changes(&before)).unwrap(),
        // what receiving a v2 sync message does
        Via::Load => {
            doc1.load_incremental(&doc2.save()).unwrap();
        }
    }
    let after = doc1.get_heads();

    assert_dirty_diff_matches_full(&doc1, &before, &after);
    (doc1, obj)
}

fn put_list(tx: &mut Transaction<'_>, items: &[&str]) -> ExId {
    let list = tx.put_object(ROOT, "list", ObjType::List).unwrap();
    for (index, item) in items.iter().enumerate() {
        tx.insert(&list, index, *item).unwrap();
    }
    list
}

fn put_text(tx: &mut Transaction<'_>, content: &str, marks: Vec<Mark>) -> ExId {
    let text = tx.put_object(ROOT, "text", ObjType::Text).unwrap();
    tx.splice_text(&text, 0, 0, content).unwrap();
    for mark in marks {
        tx.mark(&text, mark, ExpandMark::Both).unwrap();
    }
    text
}

fn bold(start: usize, end: usize) -> Mark {
    Mark::new("bold".to_string(), true, start, end)
}

fn put_text_with_one_mark(tx: &mut Transaction<'_>) -> ExId {
    put_text(tx, "abcdef", vec![bold(2, 4)])
}

fn put_text_with_nested_marks(tx: &mut Transaction<'_>) -> ExId {
    put_text(
        tx,
        "abcdefghij",
        vec![
            bold(2, 8),
            Mark::new("italic".to_string(), true, 4, 6),
            Mark::new("color".to_string(), "red", 5, 9),
        ],
    )
}

/// Dirt need not fall on register boundaries: the dirty diff widens to
/// them itself.
fn assert_list_dirt_inside_list(doc: &Automerge, list: &ExId) -> Vec<Range<usize>> {
    let ranges = dirty_ranges(doc);
    let list_obj = doc.exid_to_obj(list).unwrap().id;
    let list_range = doc.ops().scope_to_obj(&list_obj);
    assert!(ranges_contain_all(&list_range, &ranges));
    ranges
}

fn ranges_contain_all(outer: &Range<usize>, ranges: &[Range<usize>]) -> bool {
    ranges
        .iter()
        .all(|range| outer.start <= range.start && range.end <= outer.end)
}

#[test]
fn dirty_diff_matches_full_diff_for_map_put() {
    assert_local_edit_matches_full(|_| (), |tx, _| tx.put(ROOT, "key", 1).unwrap());
}

#[test]
fn dirty_diff_expands_partial_register_marks() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let list = put_list(&mut tx, &["a"]);
    tx.commit();
    let before = doc.get_heads();

    let mut tx = doc.transaction();
    tx.put(&list, 0, "A").unwrap();
    tx.commit();
    let after = doc.get_heads();

    // one dirty row inside a multi-row register must widen to the register
    doc.ops_mut().clear_dirty();
    doc.ops_mut().mark_dirty(1);
    let patches = doc.dirty_diff_patches(&cursor_at(&doc, &before));
    doc.ops_mut().clear_dirty();
    let expected = doc.diff(&before, &after);
    assert_eq!(patches, expected);
    assert!(doc.ops().dirty_runs().next().is_none());
}

#[test]
fn autocommit_diff_incremental_repeated_empty_and_rollback_lifecycle() {
    let mut doc = AutoCommit::new();

    assert!(doc.diff_incremental().is_empty());

    doc.put(ROOT, "key", 1).unwrap();
    assert!(!doc.diff_incremental().is_empty());
    assert!(doc.document().ops().dirty_runs().next().is_none());
    assert!(doc.diff_incremental().is_empty());

    let heads = doc.get_heads();
    doc.reset_diff_cursor();
    assert_autocommit_incremental_matches_full(&mut doc, &[], &heads);
    assert!(doc.document().ops().dirty_runs().next().is_none());
    assert!(doc.diff_incremental().is_empty());

    doc.put(ROOT, "key", 2).unwrap();
    assert_eq!(doc.rollback(), 1);
    assert!(doc.diff_incremental().is_empty());
    assert!(doc.document().ops().dirty_runs().next().is_none());

    doc.put(ROOT, "key", 3).unwrap();
    assert!(!doc.diff_incremental().is_empty());
    assert!(doc.document().ops().dirty_runs().next().is_none());
}

#[test]
fn dirty_diff_matches_full_diff_for_map_update() {
    assert_local_edit_matches_full(
        |tx| tx.put(ROOT, "key", 1).unwrap(),
        |tx, _| tx.put(ROOT, "key", 2).unwrap(),
    );
}

#[test]
fn adjacent_map_updates_dirty_contiguous_key_ranges() {
    let (doc, _) = assert_local_edit_matches_full(
        |tx| {
            tx.put(ROOT, "a", 1).unwrap();
            tx.put(ROOT, "b", 2).unwrap();
            tx.put(ROOT, "c", 3).unwrap();
        },
        |tx, _| {
            tx.put(ROOT, "a", 10).unwrap();
            tx.put(ROOT, "b", 20).unwrap();
        },
    );

    let a = doc.ops().prop_range(&ObjId::root(), "a");
    let b = doc.ops().prop_range(&ObjId::root(), "b");
    assert_eq!(dirty_ranges(&doc), vec![a.start..b.end]);
}

#[test]
fn remote_map_update_and_adjacent_insert_dirty_contiguous_key_ranges() {
    let (doc1, _) = assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| {
            tx.put(ROOT, "a", 1).unwrap();
            tx.put(ROOT, "c", 3).unwrap();
        },
        |_, _| (),
        |tx, _| {
            tx.put(ROOT, "a", 10).unwrap();
            tx.put(ROOT, "b", 2).unwrap();
        },
        Via::Apply,
    );

    let a = doc1.ops().prop_range(&ObjId::root(), "a");
    let b = doc1.ops().prop_range(&ObjId::root(), "b");
    assert_eq!(a.end, b.start);
    assert_eq!(dirty_ranges(&doc1), vec![a.start..b.end]);
}

#[test]
fn dirty_diff_matches_full_diff_for_map_delete() {
    assert_local_edit_matches_full(
        |tx| tx.put(ROOT, "key", 1).unwrap(),
        |tx, _| tx.delete(ROOT, "key").unwrap(),
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_map_increment() {
    assert_local_edit_matches_full(
        |tx| tx.put(ROOT, "counter", ScalarValue::counter(1)).unwrap(),
        |tx, _| tx.increment(ROOT, "counter", 2).unwrap(),
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_list_insert() {
    assert_local_edit_matches_full(
        |tx| put_list(tx, &[]),
        |tx, list| tx.insert(list, 0, "a").unwrap(),
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_list_update() {
    assert_local_edit_matches_full(
        |tx| put_list(tx, &["a", "b", "c"]),
        |tx, list| tx.put(list, 1, "B").unwrap(),
    );
}

#[test]
fn adjacent_list_updates_dirty_contiguous_register_ranges() {
    let (doc, list) = assert_local_edit_matches_full(
        |tx| put_list(tx, &["a", "b", "c"]),
        |tx, list| {
            tx.put(list, 1, "B").unwrap();
            tx.put(list, 2, "C").unwrap();
        },
    );
    assert_eq!(assert_list_dirt_inside_list(&doc, &list), vec![2..6]);
}

#[test]
fn remote_adjacent_list_updates_dirty_contiguous_register_ranges() {
    let (doc1, list) = assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| put_list(tx, &["a", "b", "c"]),
        |_, _| (),
        |tx, list| {
            tx.put(list, 1, "B").unwrap();
            tx.put(list, 2, "C").unwrap();
        },
        Via::Apply,
    );
    assert_eq!(assert_list_dirt_inside_list(&doc1, &list), vec![2..6]);
}

#[test]
fn batch_remote_adjacent_list_update_and_conflict_dirty_register_ranges() {
    let (doc1, list) = assert_remote_edit_matches_full(
        Automerge::new().with_actor(ActorId::from([1])).unwrap(),
        Some(ActorId::from([2])),
        |tx| put_list(tx, &["a", "b", "c"]),
        |tx, list| tx.put(list, 1, "local-b").unwrap(),
        |tx, list| {
            tx.put(list, 1, "remote-b").unwrap();
            tx.put(list, 2, "remote-c").unwrap();
        },
        Via::Batch,
    );
    assert_eq!(assert_list_dirt_inside_list(&doc1, &list).len(), 1);
}

#[test]
fn batch_remote_list_update_plus_nearby_insert_dirty_register_ranges() {
    let (doc1, list) = assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| put_list(tx, &["a", "b", "c"]),
        |_, _| (),
        |tx, list| {
            tx.put(list, 1, "B").unwrap();
            tx.insert(list, 2, "X").unwrap();
        },
        Via::Batch,
    );
    assert_list_dirt_inside_list(&doc1, &list);
}

#[test]
fn batch_remote_insert_before_updated_list_element_matches_full_diff() {
    let (doc1, list) = assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| put_list(tx, &["a", "b", "c", "d"]),
        |_, _| (),
        |tx, list| {
            tx.insert(list, 1, "X").unwrap();
            tx.put(list, 2, "B").unwrap();
            tx.put(list, 3, "C").unwrap();
        },
        Via::Batch,
    );
    assert_list_dirt_inside_list(&doc1, &list);
}

#[test]
fn batch_remote_insert_before_conflicting_list_element_matches_full_diff() {
    let (doc1, list) = assert_remote_edit_matches_full(
        Automerge::new().with_actor(ActorId::from([1])).unwrap(),
        Some(ActorId::from([2])),
        |tx| put_list(tx, &["a", "b", "c"]),
        |tx, list| tx.put(list, 1, "local-b").unwrap(),
        |tx, list| {
            tx.insert(list, 1, "X").unwrap();
            tx.put(list, 2, "remote-b").unwrap();
        },
        Via::Batch,
    );
    assert_list_dirt_inside_list(&doc1, &list);
}

#[test]
fn batch_remote_dependent_insert_and_update_list_changes_match_full_diff() {
    let mut doc1 = Automerge::new();
    let mut tx = doc1.transaction();
    let list = put_list(&mut tx, &["a", "b", "c", "d"]);
    tx.commit();
    let mut doc2 = doc1.fork();

    let mut tx = doc2.transaction();
    tx.insert(&list, 1, "X").unwrap();
    tx.commit();
    let mut tx = doc2.transaction();
    tx.put(&list, 3, "C").unwrap();
    tx.insert(&list, 4, "Y").unwrap();
    tx.commit();
    let changes = doc2.get_changes(&doc1.get_heads());

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.apply_changes_batch(changes).unwrap();
    let after = doc1.get_heads();

    assert_list_dirt_inside_list(&doc1, &list);
    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

fn next_dirty_diff_test_rand(seed: &mut u64) -> usize {
    *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    (*seed >> 32) as usize
}

fn assert_batch_random_list_changes_match_full_diff(mut seed: u64, split_changes: bool) {
    let mut doc1 = Automerge::new();
    let mut tx = doc1.transaction();
    let list = tx.put_object(ROOT, "list", ObjType::List).unwrap();
    for index in 0..8 {
        tx.insert(&list, index, format!("v{index}")).unwrap();
    }
    tx.commit();
    let mut doc2 = doc1.fork();
    let mut model_len = 8;
    let mut value_counter = 0;

    let change_count = if split_changes { 3 } else { 1 };
    let ops_per_change = if split_changes { 5 } else { 15 };
    for _ in 0..change_count {
        let mut tx = doc2.transaction();
        for _ in 0..ops_per_change {
            value_counter += 1;
            match next_dirty_diff_test_rand(&mut seed) % 4 {
                // shifts the ranges of later updates in the same batch
                0 if model_len > 0 => {
                    let index = next_dirty_diff_test_rand(&mut seed) % model_len;
                    tx.insert(&list, index, format!("i{value_counter}"))
                        .unwrap();
                    model_len += 1;
                }
                // identity resolves only after the batch's splices
                1 if model_len > 0 => {
                    let index = next_dirty_diff_test_rand(&mut seed) % model_len;
                    tx.put(&list, index, format!("u{value_counter}")).unwrap();
                }
                2 => {
                    let index = next_dirty_diff_test_rand(&mut seed) % (model_len + 1);
                    tx.insert(&list, index, format!("j{value_counter}"))
                        .unwrap();
                    model_len += 1;
                }
                // moves later dirty registers left
                _ if model_len > 1 => {
                    let index = next_dirty_diff_test_rand(&mut seed) % model_len;
                    tx.delete(&list, index).unwrap();
                    model_len -= 1;
                }
                _ => {
                    tx.insert(&list, 0, format!("k{value_counter}")).unwrap();
                    model_len += 1;
                }
            }
        }
        tx.commit();
    }
    let changes = doc2.get_changes(&doc1.get_heads());

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.apply_changes_batch(changes).unwrap();
    let after = doc1.get_heads();

    assert!(!assert_list_dirt_inside_list(&doc1, &list).is_empty());
    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn batch_randomized_list_splices_and_existing_updates_match_full_diff() {
    for seed in [1, 2, 3, 5, 8, 13, 21, 34] {
        assert_batch_random_list_changes_match_full_diff(seed, false);
        assert_batch_random_list_changes_match_full_diff(seed, true);
    }
}

#[test]
fn dirty_diff_matches_full_diff_for_list_delete() {
    assert_local_edit_matches_full(
        |tx| put_list(tx, &["a", "b", "c"]),
        |tx, list| tx.delete(list, 1).unwrap(),
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_object_creation_with_child_mutations() {
    assert_local_edit_matches_full(
        |_| (),
        |tx, _| {
            let list = tx.put_object(ROOT, "todos", ObjType::List).unwrap();
            tx.insert(&list, 0, "a").unwrap();
            tx.insert(&list, 1, "b").unwrap();
        },
    );
}

#[test]
fn remote_object_creation_with_child_mutations_dirties_parent_and_child_ranges() {
    let mut doc1 = Automerge::new();
    let mut doc2 = doc1.fork();

    let mut tx = doc2.transaction();
    let list = tx.put_object(ROOT, "todos", ObjType::List).unwrap();
    tx.insert(&list, 0, "a").unwrap();
    tx.insert(&list, 1, "b").unwrap();
    tx.commit();
    let changes = doc2.get_changes(&doc1.get_heads());

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.apply_changes(changes).unwrap();
    let after = doc1.get_heads();

    let parent_range = doc1.ops().prop_range(&ObjId::root(), "todos");
    let list_obj = doc1.exid_to_obj(&list).unwrap().id;
    let child_range = doc1.ops().scope_to_obj(&list_obj);
    assert_eq!(parent_range.end, child_range.start);
    assert_eq!(
        dirty_ranges(&doc1),
        vec![parent_range.start..child_range.end]
    );
    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn remote_nested_object_creation_in_complex_layout_dirties_subtree_ranges() {
    let mut doc1 = Automerge::new();
    let mut tx = doc1.transaction();
    tx.put(ROOT, "a", 1).unwrap();
    tx.put(ROOT, "z", 26).unwrap();
    tx.commit();
    let mut doc2 = doc1.fork();

    let mut tx = doc2.transaction();
    let map = tx.put_object(ROOT, "m", ObjType::Map).unwrap();
    tx.put(&map, "scalar", 10).unwrap();
    let list = tx.put_object(&map, "list", ObjType::List).unwrap();
    tx.insert(&list, 0, "a").unwrap();
    tx.insert(&list, 1, "b").unwrap();
    let text = tx.put_object(&map, "text", ObjType::Text).unwrap();
    tx.splice_text(&text, 0, 0, "hello").unwrap();
    tx.commit();
    let changes = doc2.get_changes(&doc1.get_heads());

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.apply_changes_batch(changes).unwrap();
    let after = doc1.get_heads();

    let ranges = dirty_ranges(&doc1);
    let parent_range = doc1.ops().prop_range(&ObjId::root(), "m");
    assert!(ranges_contain(&ranges, parent_range));
    for obj in [&map, &list, &text] {
        let range = doc1.ops().scope_to_obj(&doc1.exid_to_obj(obj).unwrap().id);
        assert!(ranges_contain(&ranges, range));
    }
    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn dirty_diff_matches_full_diff_for_child_mutation_followed_by_parent_delete() {
    assert_local_edit_matches_full(
        |tx| {
            let map = tx.put_object(ROOT, "map", ObjType::Map).unwrap();
            tx.put(&map, "key", 1).unwrap();
            map
        },
        |tx, map| {
            tx.put(map, "key", 2).unwrap();
            tx.delete(ROOT, "map").unwrap();
        },
    );
}

#[test]
fn concurrent_child_mutation_and_parent_delete_matches_full_diff() {
    // pinned time: a random hash could land on a fragment head and free
    // hashes this test needs
    let mut doc1 = Automerge::new().with_actor(ActorId::from([1])).unwrap();
    let mut tx = doc1.transaction();
    let map = tx.put_object(ROOT, "map", ObjType::Map).unwrap();
    tx.put(&map, "key", 1).unwrap();
    tx.commit_with(crate::transaction::CommitOptions::default().with_time(0));
    let before = doc1.get_heads();
    let mut doc2 = doc1.fork().with_actor(ActorId::from([2])).unwrap();

    doc1.ops_mut().clear_dirty();
    let mut tx = doc1.transaction();
    tx.put(&map, "key", 2).unwrap();
    tx.put(&map, "other", 3).unwrap();
    tx.commit_with(crate::transaction::CommitOptions::default().with_time(0));

    let mut tx = doc2.transaction();
    tx.delete(ROOT, "map").unwrap();
    tx.commit_with(crate::transaction::CommitOptions::default().with_time(0));
    let changes = doc2.get_changes(&before);
    doc1.apply_changes_batch(changes).unwrap();
    let after = doc1.get_heads();

    let ranges = dirty_ranges(&doc1);
    let parent_range = doc1.ops().prop_range(&ObjId::root(), "map");
    let child_range = doc1.ops().scope_to_obj(&doc1.exid_to_obj(&map).unwrap().id);
    assert!(ranges_contain(&ranges, parent_range));
    assert!(ranges_contain(&ranges, child_range));
    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn dirty_diff_matches_full_diff_for_remote_map_conflict() {
    assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| tx.put(ROOT, "key", 1).unwrap(),
        |tx, _| tx.put(ROOT, "key", 2).unwrap(),
        |tx, _| tx.put(ROOT, "key", 3).unwrap(),
        Via::Apply,
    );
}

/// The map twin of [`remote_list_conflict_dirties_changed_rows`],
/// run with the batch op winning once and losing once.
#[test]
fn remote_map_conflict_dirties_changed_rows() {
    for local in ["0b", "fb"] {
        let (doc1, _) = assert_remote_edit_matches_full(
            Automerge::new()
                .with_actor(local.try_into().unwrap())
                .unwrap(),
            Some("aa".try_into().unwrap()),
            |tx| tx.put(ROOT, "key", 1).unwrap(),
            |tx, _| tx.put(ROOT, "key", 2).unwrap(),
            |tx, _| tx.put(ROOT, "key", 3).unwrap(),
            Via::Apply,
        );

        let key_range = doc1.ops().prop_range(&ObjId::root(), "key");
        let ranges = dirty_ranges(&doc1);
        // the rows whose visibility or `top` moved; the base put was
        // already hidden by the local put, so it stays clean
        assert_eq!(ranges.len(), 1, "local {local}");
        assert!(
            ranges_contain(std::slice::from_ref(&key_range), ranges[0].clone()),
            "local {local}: {:?} outside {:?}",
            ranges[0],
            key_range
        );
        assert_eq!(ranges[0].start, key_range.start + 1, "local {local}");
    }
}

#[test]
fn deep_key_history_merge_and_resolve_dirty_only_visible_rows() {
    fn overwrite(doc: &mut Automerge, n: i64) {
        for i in 0..n {
            let mut tx = doc.transaction();
            tx.put(ROOT, "key", i).unwrap();
            tx.commit();
        }
    }
    let mut doc1 = Automerge::new().with_actor(ActorId::from([1])).unwrap();
    let mut doc2 = Automerge::new().with_actor(ActorId::from([2])).unwrap();
    overwrite(&mut doc1, 200);
    overwrite(&mut doc2, 200);

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.merge(&mut doc2).unwrap();
    let after = doc1.get_heads();
    // doc2's surviving put, and doc1's, which it displaces as `top`;
    // neither history is dirtied
    assert_eq!(
        dirty_ranges(&doc1).iter().map(|r| r.len()).sum::<usize>(),
        2
    );
    assert_dirty_diff_matches_full(&doc1, &before, &after);

    doc1.ops_mut().clear_dirty();
    let before = after;
    let mut tx = doc1.transaction();
    tx.put(ROOT, "key", "resolved").unwrap();
    tx.commit();
    let after = doc1.get_heads();
    // the new put and the two conflicting values it hides
    assert_eq!(
        dirty_ranges(&doc1).iter().map(|r| r.len()).sum::<usize>(),
        3
    );
    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn deep_list_element_history_merge_and_resolve_dirty_only_visible_rows() {
    fn overwrite(doc: &mut Automerge, list: &ExId, n: i64) {
        for i in 0..n {
            let mut tx = doc.transaction();
            tx.put(list, 0, i).unwrap();
            tx.commit();
        }
    }
    let mut doc1 = Automerge::new().with_actor(ActorId::from([1])).unwrap();
    let mut tx = doc1.transaction();
    let list = put_list(&mut tx, &["a", "b"]);
    tx.commit();
    let mut doc2 = doc1.fork().with_actor(ActorId::from([2])).unwrap();
    overwrite(&mut doc1, &list, 200);
    overwrite(&mut doc2, &list, 200);

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.merge(&mut doc2).unwrap();
    let after = doc1.get_heads();
    assert_eq!(
        dirty_ranges(&doc1).iter().map(|r| r.len()).sum::<usize>(),
        2
    );
    assert_dirty_diff_matches_full(&doc1, &before, &after);

    doc1.ops_mut().clear_dirty();
    let before = after;
    let mut tx = doc1.transaction();
    tx.put(&list, 0, "resolved").unwrap();
    tx.commit();
    let after = doc1.get_heads();
    assert_eq!(
        dirty_ranges(&doc1).iter().map(|r| r.len()).sum::<usize>(),
        3
    );
    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn batched_remote_map_conflict_dirties_whole_new_key_register() {
    let mut doc1 = Automerge::new();
    let mut doc2 = doc1.fork().with_actor(ActorId::from([2])).unwrap();
    let mut doc3 = doc1.fork().with_actor(ActorId::from([3])).unwrap();

    let mut tx = doc2.transaction();
    tx.put(ROOT, "key", "a").unwrap();
    tx.commit();

    let mut tx = doc3.transaction();
    tx.put(ROOT, "key", "b").unwrap();
    tx.commit();

    let mut changes = doc2.get_changes(&doc1.get_heads());
    changes.extend(doc3.get_changes(&doc1.get_heads()));
    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.apply_changes(changes).unwrap();
    let after = doc1.get_heads();

    let key_range = doc1.ops().prop_range(&ObjId::root(), "key");
    assert_eq!(dirty_ranges(&doc1), vec![key_range]);
    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn dirty_diff_matches_full_diff_for_remote_list_conflict() {
    assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| put_list(tx, &["a"]),
        |tx, list| tx.put(list, 0, "A").unwrap(),
        |tx, list| tx.put(list, 0, "B").unwrap(),
        Via::Apply,
    );
}

/// The local actor sorts on each side of the remote, so the batch op
/// wins once and loses once; either way only the changed rows are dirty.
#[test]
fn remote_list_conflict_dirties_changed_rows() {
    for local in ["0b", "fb"] {
        let (doc1, list) = assert_remote_edit_matches_full(
            Automerge::new()
                .with_actor(local.try_into().unwrap())
                .unwrap(),
            Some("aa".try_into().unwrap()),
            |tx| put_list(tx, &["a"]),
            |tx, list| tx.put(list, 0, "A").unwrap(),
            |tx, list| tx.put(list, 0, "B").unwrap(),
            Via::Apply,
        );

        let list_obj = doc1.exid_to_obj(&list).unwrap().id;
        let list_range = doc1.ops().scope_to_obj(&list_obj);
        let ranges = dirty_ranges(&doc1);
        // one run, inside the register; the element row the batch's put
        // deletes was already hidden by the local put, so it stays clean
        assert_eq!(ranges.len(), 1, "local {local}");
        assert!(
            ranges_contain(std::slice::from_ref(&list_range), ranges[0].clone()),
            "local {local}: {:?} outside {:?}",
            ranges[0],
            list_range
        );
        assert_eq!(ranges[0].start, list_range.start + 1, "local {local}");
    }
}

#[test]
fn remote_insert_then_update_same_list_element_dirties_new_register() {
    let (doc1, list) = assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| put_list(tx, &[]),
        |_, _| (),
        |tx, list| {
            tx.insert(list, 0, "a").unwrap();
            tx.put(list, 0, "A").unwrap();
        },
        Via::Apply,
    );

    let list_obj = doc1.exid_to_obj(&list).unwrap().id;
    let list_range = doc1.ops().scope_to_obj(&list_obj);
    // the inserted element arrives already overwritten, so only the put
    // that replaced it is dirty
    assert_eq!(
        assert_list_dirt_inside_list(&doc1, &list),
        vec![list_range.start + 1..list_range.end]
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_remote_map_conflict_resolution_exposes_value() {
    // `get_changes` needs every hash it names
    let mut doc1 = Automerge::new().with_actor(ActorId::from([1])).unwrap();
    let mut tx = doc1.transaction();
    tx.put(ROOT, "key", "base").unwrap();
    tx.commit_with(crate::transaction::CommitOptions::default().with_time(0));
    let mut doc2 = doc1.fork().with_actor(ActorId::from([2])).unwrap();

    let mut tx = doc1.transaction();
    tx.put(ROOT, "key", "a").unwrap();
    tx.commit_with(crate::transaction::CommitOptions::default().with_time(0));

    let mut tx = doc2.transaction();
    tx.put(ROOT, "key", "b").unwrap();
    tx.commit_with(crate::transaction::CommitOptions::default().with_time(0));
    doc1.apply_changes(doc2.get_changes(&doc1.get_heads()))
        .unwrap();

    let mut tx = doc2.transaction();
    tx.delete(ROOT, "key").unwrap();
    tx.commit_with(crate::transaction::CommitOptions::default().with_time(0));
    let changes = doc2.get_changes(&doc1.get_heads());

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.apply_changes(changes).unwrap();
    let after = doc1.get_heads();

    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn dirty_diff_matches_full_diff_for_remote_list_conflict_resolution_exposes_value() {
    let mut doc1 = Automerge::new().with_actor(ActorId::from([1])).unwrap();
    let mut tx = doc1.transaction();
    let list = put_list(&mut tx, &["base"]);
    tx.commit();
    let mut doc2 = doc1.fork().with_actor(ActorId::from([2])).unwrap();

    let mut tx = doc1.transaction();
    tx.put(&list, 0, "a").unwrap();
    tx.commit();

    let mut tx = doc2.transaction();
    tx.put(&list, 0, "b").unwrap();
    tx.commit();
    doc1.apply_changes(doc2.get_changes(&doc1.get_heads()))
        .unwrap();

    let mut tx = doc2.transaction();
    tx.delete(&list, 0).unwrap();
    tx.commit();
    let changes = doc2.get_changes(&doc1.get_heads());

    doc1.ops_mut().clear_dirty();
    let before = doc1.get_heads();
    doc1.apply_changes(changes).unwrap();
    let after = doc1.get_heads();

    assert_dirty_diff_matches_full(&doc1, &before, &after);
}

#[test]
fn dirty_diff_matches_full_diff_for_remote_counter_increment() {
    assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| tx.put(ROOT, "counter", ScalarValue::counter(1)).unwrap(),
        |_, _| (),
        |tx, _| tx.increment(ROOT, "counter", 2).unwrap(),
        Via::Apply,
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_remote_text_insert() {
    assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| put_text(tx, "abc", vec![]),
        |_, _| (),
        |tx, text| tx.splice_text(text, 1, 0, "X").unwrap(),
        Via::Apply,
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_remote_mark() {
    assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| put_text(tx, "abc", vec![]),
        |_, _| (),
        |tx, text| tx.mark(text, bold(0, 3), ExpandMark::Both).unwrap(),
        Via::Apply,
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_remote_middle_mark() {
    let (doc1, _) = assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        |tx| put_text(tx, "abcdef", vec![]),
        |_, _| (),
        |tx, text| tx.mark(text, bold(2, 4), ExpandMark::Both).unwrap(),
        Via::Apply,
    );
    // only the mark rows are dirty; the diff must widen to the marked span
    assert!(doc1.ops().dirty_runs().next().is_some());
}

#[test]
fn dirty_diff_matches_full_diff_for_text_insert_without_marks() {
    assert_local_edit_matches_full(
        |tx| put_text(tx, "abc", vec![]),
        |tx, text| tx.splice_text(text, 1, 0, "X").unwrap(),
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_text_delete() {
    assert_local_edit_matches_full(
        |tx| put_text(tx, "abc", vec![]),
        |tx, text| tx.splice_text(text, 1, 1, "").unwrap(),
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_text_insert_inside_mark() {
    assert_local_edit_matches_full(
        |tx| put_text(tx, "abc", vec![bold(0, 3)]),
        |tx, text| tx.splice_text(text, 1, 0, "X").unwrap(),
    );
}

#[test]
fn text_insert_at_mark_boundaries_stays_localized() {
    for index in [1, 3] {
        let (doc, text) = assert_local_edit_matches_full(
            |tx| put_text(tx, "abcd", vec![bold(1, 3)]),
            |tx, text| tx.splice_text(text, index, 0, "X").unwrap(),
        );

        let text_obj = doc.exid_to_obj(&text).unwrap().id;
        let text_range = doc.ops().scope_to_obj(&text_obj);
        let ranges = dirty_ranges(&doc);
        assert_eq!(ranges.len(), 1);
        assert!(text_range.start <= ranges[0].start && ranges[0].end <= text_range.end);
        assert_ne!(ranges[0], text_range);
        assert!(doc
            .ops()
            .action_iter_range(&ranges[0])
            .all(|action| action != Action::Mark));
    }
}

const VIAS: [Via; 4] = [Via::Local, Via::Apply, Via::Batch, Via::Load];

const SPLICES_AROUND_ONE_MARK: &[(usize, isize, &str)] = &[
    (1, 1, ""),   // delete immediately before mark begin
    (2, 1, ""),   // delete at mark begin
    (3, 1, ""),   // delete inside marked span
    (4, 1, ""),   // delete immediately after mark end
    (1, 4, ""),   // delete through both mark anchors
    (2, 1, "X"),  // replace at mark begin
    (3, 1, "X"),  // replace inside marked span
    (2, 2, "XY"), // replace whole marked span
    (1, 4, "XY"), // replace across both mark anchors
];

const SPLICES_AROUND_NESTED_MARKS: &[(usize, isize, &str)] = &[
    (4, 0, "X"),  // at nested mark begin
    (5, 1, ""),   // at overlapping mark begin
    (6, 2, "XY"), // through nested mark end
    (8, 1, ""),   // at outer mark end
];

fn assert_splice_matches_full(
    setup: fn(&mut Transaction<'_>) -> ExId,
    via: Via,
    (index, del, value): (usize, isize, &str),
) {
    let edit =
        |tx: &mut Transaction<'_>, text: &ExId| tx.splice_text(text, index, del, value).unwrap();
    if via == Via::Local {
        assert_local_edit_matches_full(setup, edit);
    } else {
        assert_remote_edit_matches_full(Automerge::new(), None, setup, |_, _| (), edit, via);
    }
}

#[test]
fn text_splices_around_a_mark_match_full_diff() {
    for via in VIAS {
        for &splice in SPLICES_AROUND_ONE_MARK {
            assert_splice_matches_full(put_text_with_one_mark, via, splice);
        }
    }
}

#[test]
fn text_splices_around_nested_overlapping_marks_match_full_diff() {
    for via in VIAS {
        for &splice in SPLICES_AROUND_NESTED_MARKS {
            assert_splice_matches_full(put_text_with_nested_marks, via, splice);
        }
    }
}

#[test]
fn batch_text_edit_plus_mark_in_same_change_matches_full_diff() {
    let (doc1, _) = assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        put_text_with_one_mark,
        |_, _| (),
        |tx, text| {
            tx.splice_text(text, 2, 1, "X").unwrap();
            tx.mark(
                text,
                Mark::new("italic".to_string(), true, 1, 5),
                ExpandMark::Both,
            )
            .unwrap();
        },
        Via::Batch,
    );
    // only the touched rows are dirty; the diff must widen to the marked span
    assert!(doc1.ops().dirty_runs().next().is_some());
}

#[test]
fn batch_multiple_text_edits_around_same_mark_match_full_diff() {
    assert_remote_edit_matches_full(
        Automerge::new(),
        None,
        put_text_with_one_mark,
        |_, _| (),
        |tx, text| {
            tx.splice_text(text, 4, 1, "Y").unwrap();
            tx.splice_text(text, 2, 1, "X").unwrap();
        },
        Via::Batch,
    );
}

#[test]
fn dirty_diff_matches_full_diff_for_mark() {
    assert_local_edit_matches_full(
        |tx| put_text(tx, "abc", vec![]),
        |tx, text| tx.mark(text, bold(0, 3), ExpandMark::Both).unwrap(),
    );
}

/// The dirty diff relies on this to pair a mark's begin and end; a
/// half-dirty mark would silently drop its patch.
#[test]
fn mark_dirties_both_of_its_ops() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let text = put_text(&mut tx, "abc", vec![]);
    tx.commit();
    let before = doc.get_heads();
    doc.ops_mut().clear_dirty();

    let mut tx = doc.transaction();
    tx.mark(&text, bold(1, 2), ExpandMark::Both).unwrap();
    tx.commit();
    let after = doc.get_heads();

    let text_obj = doc.exid_to_obj(&text).unwrap().id;
    let text_range = doc.ops().scope_to_obj(&text_obj);
    let mark_rows: Vec<usize> = doc
        .ops()
        .iter_range(&text_range)
        .filter(|op| op.action == Action::Mark)
        .map(|op| op.pos)
        .collect();
    assert_eq!(mark_rows.len(), 2, "a mark writes a begin and an end");

    let dirty: std::collections::BTreeSet<usize> = doc.ops().dirty_positions().collect();
    for row in &mark_rows {
        assert!(dirty.contains(row), "mark op at {row} was not dirtied");
    }

    assert_dirty_diff_matches_full(&doc, &before, &after);
    doc.dirty_diff_patches(&cursor_at(&doc, &before));
    doc.ops_mut().clear_dirty();
    assert!(doc.ops().dirty_runs().next().is_none());
}
