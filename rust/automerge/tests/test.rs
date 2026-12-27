#![allow(deprecated)]

use automerge::marks::{ExpandMark, Mark};
use automerge::sync::{Message, MessageVersion, State};
//use automerge::op_tree::B;
use automerge::transaction::{CommitOptions, Transactable};
use automerge::ViewPoint;
use automerge::{
    sync::SyncDoc, ActorId, Author, AutoCommit, Automerge, AutomergeError, Change, ExpandedChange,
    LoadOptions, ObjId, ObjType, Patch, PatchAction, PatchLog, Prop, ReadDoc, ScalarValue,
    SequenceTree, TextEncoding, Value, ROOT,
};

const B: usize = 16;

#[allow(deprecated)]
fn patch_log_from_actor(actor: &[u8]) -> PatchLog {
    let mut source = AutoCommit::new();
    source.set_actor(ActorId::from(actor)).unwrap();
    source.put(ROOT, "source", "value").unwrap();
    let source_changes = source.get_changes(&[]);

    let mut patch_log = PatchLog::active();
    let mut doc = Automerge::new();
    doc.apply_changes_log_patches(source_changes, &mut patch_log)
        .unwrap();
    patch_log
}

#[allow(deprecated)]
fn doc_with_actor(actor: &[u8]) -> Automerge {
    let mut source = AutoCommit::new();
    source.set_actor(ActorId::from(actor)).unwrap();
    source.put(ROOT, "key", "value").unwrap();
    let changes = source.get_changes(&[]);

    let mut doc = Automerge::new();
    doc.apply_changes(changes).unwrap();
    doc
}

#[test]
fn make_patches_migrates_log_after_inactive_actor_insertion() {
    // Bind an active log to a document whose only actor sorts high.
    let mut doc = Automerge::new()
        .with_actor(ActorId::from(&[0xffu8][..]))
        .unwrap();
    let mut tx = doc.transaction_log_patches(PatchLog::active()).unwrap();
    tx.put(ROOT, "x", 1).unwrap();
    let (_, mut log) = tx.commit();

    // Import a lexically earlier actor through an inactive log, shifting the
    // bound actor to index 1 without updating the caller-held log.
    let mut other = Automerge::new()
        .with_actor(ActorId::from(&[0u8][..]))
        .unwrap();
    let mut tx = other.transaction();
    tx.put(ROOT, "y", 2).unwrap();
    tx.commit();
    doc.apply_changes(other.get_changes(&[])).unwrap();

    // Materialization must align the held log with the grown actor list.
    let patches = doc.make_patches(&mut log);
    assert_eq!(
        patches.len(),
        1,
        "expected only the logged put: {patches:?}"
    );
    match &patches[0].action {
        PatchAction::PutMap { key, value, .. } => {
            assert_eq!(key, "x");
            assert_eq!(
                value.1.to_string(),
                "1@ff",
                "the logged op must stay attributed to actor ff"
            );
        }
        other => panic!("expected the logged put of x, got {other:?}"),
    }
}

#[test]
#[allow(deprecated)]
fn applying_changes_with_patch_log_from_another_document_returns_error_not_panic() {
    let mut patch_log = patch_log_from_actor(b"bbbbbb");
    let mut source = AutoCommit::new();
    source.set_actor(ActorId::from(b"cccccc" as &[u8])).unwrap();
    source.put(ROOT, "source", "value").unwrap();
    let changes = source.get_changes(&[]);

    let mut doc = Automerge::new();
    let result = doc.apply_changes_log_patches(changes, &mut patch_log);

    assert!(matches!(result, Err(AutomergeError::PatchLogMismatch(_))));
}

#[test]
fn transaction_with_patch_log_from_another_document_does_not_panic() {
    let patch_log = patch_log_from_actor(b"bbbbbb");
    let mut doc = doc_with_actor(b"cccccc");

    let result = doc.transaction_log_patches(patch_log);

    assert!(matches!(result, Err(automerge::PatchLogMismatch)));
}

#[test]
fn transaction_at_with_patch_log_from_another_document_does_not_panic() {
    let patch_log = patch_log_from_actor(b"bbbbbb");
    let mut doc = doc_with_actor(b"cccccc");
    let heads = doc.get_heads();

    let result = doc.transaction_at(patch_log, &heads);

    assert!(matches!(result, Err(automerge::PatchLogMismatch)));
}

#[test]
fn owned_transaction_with_patch_log_from_another_document_does_not_panic() {
    let patch_log = patch_log_from_actor(b"bbbbbb");
    let doc = doc_with_actor(b"cccccc");

    let result = doc.into_transaction(Some(patch_log), None);

    assert!(matches!(result, Err(automerge::PatchLogMismatch)));
}

use std::fs;

// set up logging for all the tests
use test_log::test;

#[allow(unused_imports)]
use automerge_test::{
    assert_doc, assert_obj, list, map, mk_counter, new_doc, new_doc_with_actor, pretty_print,
    realize, realize_obj, sorted_actors, RealizedObject,
};
use pretty_assertions::assert_eq;

#[test]
#[allow(deprecated)]
fn merge_patches_clear_conflict_after_losing_list_value_is_deleted_from_fuzz_trace() {
    // Minimized from a fuzz crash. Deleting the losing value from a conflicted
    // list register leaves the winning value unchanged, but must emit a PutSeq
    // patch to clear the materialized conflict flag.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![2])).unwrap();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, ScalarValue::Null).unwrap();
    doc.commit();

    let mut left = doc.fork();
    left.set_actor(ActorId::from(vec![3])).unwrap();
    left.put(&list, 0, 10).unwrap();
    left.commit();
    let mut right = doc.fork();
    right.set_actor(ActorId::from(vec![2])).unwrap();
    right.put(&list, 0, "a").unwrap();
    right.commit();

    doc.merge(&mut left).unwrap();
    doc.merge(&mut right).unwrap();
    right.delete(&list, 0).unwrap();
    right.commit();

    let mut doc = doc.document().clone();
    let mut right = right.document().clone();
    let mut actual = doc.hydrate(None);
    let mut patch_log = PatchLog::active();
    doc.merge_and_log_patches(&mut right, &mut patch_log)
        .unwrap();
    let expected = doc.hydrate(None);
    let patches = doc.make_patches(&mut patch_log);
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn bundle_with_mark_columns_decodes_from_fuzz_trace() {
    // Minimized from a fuzz crash. A mark populates both the expand and mark-name
    // operation columns; the bundle must write their metadata in normalized order.
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "a").unwrap();
    doc.mark(
        &text,
        Mark::new("bold".to_string(), true, 0, 1),
        ExpandMark::Both,
    )
    .unwrap();
    doc.commit();

    let hashes = doc.get_changes(&[]).into_iter().map(|change| change.hash());
    let bundle = doc.bundle(hashes).unwrap();
    automerge::Bundle::try_from(bundle.bytes()).unwrap();
}

#[test]
fn fork_at_rejects_edit_to_object_outside_isolation_from_fuzz_trace() {
    // The list was created after the empty heads, so editing it while isolated at those heads must
    // be rejected rather than creating a change which references an actor absent from its history.
    let mut doc = AutoCommit::new();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.commit();
    doc.isolate(&[]);

    let result = doc.insert(&list, 0, 1);
    let heads = doc.get_heads();
    let fork = doc.fork_at(&heads);

    assert!(matches!(result, Err(AutomergeError::InvalidObjId(_))));
    assert!(fork.is_ok());
}

#[test]
fn historical_owned_transaction_omits_patches_for_unreachable_object_from_fuzz_trace() {
    // Minimized from fuzz crash 2. The text object does not exist at the empty
    // historical heads, so the edit must be rejected and must not emit a patch
    // with a path through the hidden object.
    let mut source = AutoCommit::new();
    let text = source.put_object(ROOT, "text", ObjType::Text).unwrap();
    source.commit();
    let doc = source.document().clone();
    let mut actual = doc.hydrate(Some(ViewPoint::from(&[])));

    let mut tx = doc
        .into_transaction(Some(PatchLog::active()), Some(&[]))
        .unwrap();
    let result = tx.insert(&text, 0, ScalarValue::counter(-104));
    assert!(matches!(result, Err(AutomergeError::InvalidObjId(_))));
    let (doc, hash, mut patch_log) = tx.commit();
    let branch_heads = hash.into_iter().collect::<Vec<_>>();
    let expected = doc.hydrate(Some(ViewPoint::from(&branch_heads)));
    let patches = doc.make_patches(&mut patch_log);
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn diff_incremental_respects_isolated_heads_from_fuzz_trace() {
    //  Once the document is isolated at its empty heads, both ends of the incremental diff are
    //  empty and it must not emit patches for changes hidden by the isolation scope.
    let mut doc = AutoCommit::new();
    doc.put_object(ROOT, "map", ObjType::Map).unwrap();
    doc.commit();
    doc.isolate(&[]);

    let mut actual = doc.hydrate(&ROOT, None).unwrap();
    let expected = actual.clone();
    let patches = doc.diff_incremental();
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
#[allow(deprecated)]
fn fork_at_with_increment_over_conflicted_counter_survives_save_load_from_fuzz_trace() {
    // An increment resolves a conflict between a counter and a scalar in favor of the counter.
    // Rebuilding that history in fork_at must produce the same top value as rebuilding it during
    // load.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    let mut counter = AutoCommit::new();
    counter.set_actor(ActorId::from(vec![1])).unwrap();
    counter.put(ROOT, "key", ScalarValue::counter(34)).unwrap();
    counter.commit();
    let mut scalar = AutoCommit::new();
    scalar.set_actor(ActorId::from(vec![2])).unwrap();
    scalar.put(ROOT, "key", ScalarValue::Null).unwrap();
    scalar.commit();

    doc.merge(&mut counter).unwrap();
    doc.merge(&mut scalar).unwrap();
    doc.increment(ROOT, "key", -59).unwrap();
    doc.commit();

    let heads = doc.get_heads();
    let mut fork = doc.fork_at(&heads).unwrap();
    let before = fork.hydrate(&ROOT, None).unwrap();
    let bytes = fork.save_nocompress();
    let loaded = AutoCommit::load_with_options(&bytes, LoadOptions::new()).unwrap();
    let after = loaded.hydrate(&ROOT, None).unwrap();

    assert_eq!(before, after);
}

#[test]
fn transaction_patches_replace_multi_character_string_in_text_from_fuzz_trace() {
    // A string scalar is one text sequence element even when it renders as multiple characters.
    // Transaction patches must replace its entire rendered width, not just the first character.
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let text = tx.put_object(ROOT, "text", ObjType::Text).unwrap();
    tx.insert(&text, 0, "ab").unwrap();
    tx.commit();

    let mut actual = doc.hydrate(None);
    let mut tx = doc.transaction_log_patches(PatchLog::active()).unwrap();
    tx.put(&text, 1, f64::MAX).unwrap();
    let (_, mut patch_log) = tx.commit();
    let expected = doc.hydrate(None);
    let patches = doc.make_patches(&mut patch_log);
    assert!(matches!(
        patches.as_slice(),
        [
            Patch {
                action: PatchAction::DeleteSeq {
                    index: 0,
                    length: 2
                },
                ..
            },
            Patch {
                action: PatchAction::SpliceText { index: 0, value, .. },
                ..
            }
        ] if value.make_string() == "\u{fffc}"
    ));
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn merge_patches_replace_multi_character_string_in_text_from_fuzz_trace() {
    // A string scalar is one text sequence element even when it renders as multiple characters.
    // Replacing it must remove its entire rendered width from an existing hydrated value.
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.insert(&text, 0, "ab").unwrap();
    doc.commit();

    let mut branch = doc.fork();
    branch.put(&text, 0, ScalarValue::Null).unwrap();
    branch.commit();

    let mut doc = doc.document().clone();
    let mut branch = branch.document().clone();
    let mut actual = doc.hydrate(None);
    let mut patch_log = PatchLog::active();
    doc.merge_and_log_patches(&mut branch, &mut patch_log)
        .unwrap();
    let expected = doc.hydrate(None);
    let patches = doc.make_patches(&mut patch_log);
    assert!(matches!(
        patches.as_slice(),
        [
            Patch {
                action: PatchAction::DeleteSeq {
                    index: 0,
                    length: 2
                },
                ..
            },
            Patch {
                action: PatchAction::SpliceText { index: 0, value, .. },
                ..
            }
        ] if value.make_string() == "\u{fffc}"
    ));
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn merge_patches_include_text_element_update_from_fuzz_trace() {
    // A remote branch replaces a character in a text object with a scalar. Merging with patch
    // logging must emit the deletion and splice needed to update an existing hydrated view.
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "a").unwrap();
    doc.commit();

    let mut branch = doc.fork();
    branch.put(&text, 0, ScalarValue::Int(10)).unwrap();
    branch.commit();

    let mut doc = doc.document().clone();
    let mut branch = branch.document().clone();
    let mut actual = doc.hydrate(None);
    let mut patch_log = PatchLog::active();
    doc.merge_and_log_patches(&mut branch, &mut patch_log)
        .unwrap();
    let expected = doc.hydrate(None);
    let patches = doc.make_patches(&mut patch_log);
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
#[allow(deprecated)]
fn diff_preserves_conflict_after_winning_value_is_deleted_from_fuzz_trace() {
    // Three actors concurrently assign a map property. Deleting the winning value reveals another
    // value, but the property remains conflicted because two concurrent values still exist.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    let mut second = doc.fork();
    second.set_actor(ActorId::from(vec![1])).unwrap();
    let mut third = doc.fork();
    third.set_actor(ActorId::from(vec![2])).unwrap();

    doc.put(ROOT, "key", false).unwrap();
    doc.commit();
    second.put(ROOT, "key", ScalarValue::Null).unwrap();
    second.commit();
    third.put(ROOT, "key", -88).unwrap();
    third.commit();
    doc.merge(&mut second).unwrap();
    doc.merge(&mut third).unwrap();
    let before_heads = doc.get_heads();

    third.delete(ROOT, "key").unwrap();
    third.commit();
    doc.merge(&mut third).unwrap();
    let current_heads = doc.get_heads();

    let mut actual = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&before_heads)))
        .unwrap();
    let expected = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&current_heads)))
        .unwrap();
    let patches = doc.diff(&before_heads, &current_heads);
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn incremental_put_seq_in_text_applies_to_hydrated_value_from_fuzz_trace() {
    //  Updating a text element with a scalar produces a PutSeq patch, which must update the
    //  rendered hydrated text.
    let mut doc = AutoCommit::new_with_encoding(TextEncoding::GraphemeCluster);
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "a").unwrap();
    doc.commit();
    let before_heads = doc.get_heads();
    doc.update_diff_cursor();

    doc.put(&text, 0, ScalarValue::Null).unwrap();
    doc.commit();
    let current_heads = doc.get_heads();

    let mut actual = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&before_heads)))
        .unwrap();
    let expected = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&current_heads)))
        .unwrap();
    let patches = doc.diff_incremental();
    actual
        .apply_patches(TextEncoding::GraphemeCluster, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[cfg(not(any(feature = "utf16-indexing", feature = "utf8-indexing")))]
#[test]
fn current_state_diff_with_block_applies_to_hydrated_value_from_fuzz_trace() {
    // Minimized from a fuzz crash. Hydrated text represents a block only
    // as an object-replacement character, so applying its current-state
    // patches must handle the block insertion and ignore its nested contents.
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.update_spans(
        &text,
        automerge::marks::UpdateSpansConfig::default(),
        [automerge::iter::Span::Block(automerge::hydrate_map! {
            "type" => "paragraph",
        })],
    )
    .unwrap();
    doc.commit();
    let current_heads = doc.get_heads();

    let mut actual = doc.hydrate(&ROOT, Some(ViewPoint::from(&[]))).unwrap();
    let expected = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&current_heads)))
        .unwrap();
    let patches = doc.diff([], &current_heads);
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn reverse_diff_of_replaced_lists_applies_to_hydrated_value_from_fuzz_trace() {
    // Minimized from a fuzz crash. Both lists are replaced, then the old
    // second list is changed while hidden. A reverse diff must not emit a
    // deletion against the empty replacement list in the hydrated value.
    let mut doc = AutoCommit::new();
    doc.put_object(ROOT, "first", ObjType::List).unwrap();
    let old_second = doc.put_object(ROOT, "second", ObjType::List).unwrap();
    doc.commit();
    let historical_heads = doc.get_heads();

    doc.put_object(ROOT, "first", ObjType::List).unwrap();
    doc.put_object(ROOT, "second", ObjType::Text).unwrap();
    doc.insert(&old_second, 0, 1).unwrap();
    doc.commit();
    let current_heads = doc.get_heads();

    let mut actual = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&current_heads)))
        .unwrap();
    let expected = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&historical_heads)))
        .unwrap();
    let patches = doc.diff(&current_heads, &historical_heads);
    actual
        .apply_patches(TextEncoding::UnicodeCodePoint, patches)
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
#[allow(deprecated)]
fn unmark_at_end_of_remotely_inserted_conflicted_scalar_in_text_from_fuzz_trace() {
    // A scalar inserted into a text object on a remote fork is overwritten concurrently
    // by two actors, then merged. Unmarking at the document's reported length must not
    // trip the op-set insert-index consistency assertion.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.commit();

    let mut inserted = doc.fork();
    inserted.set_actor(ActorId::from(vec![1])).unwrap();
    inserted.insert(&text, 0, ScalarValue::Uint(155)).unwrap();
    inserted.commit();

    let mut left = inserted.fork();
    left.set_actor(ActorId::from(vec![2])).unwrap();
    left.put(&text, 0, ScalarValue::Uint(187)).unwrap();
    left.commit();

    let mut right = inserted.fork();
    right.set_actor(ActorId::from(vec![3])).unwrap();
    right.put(&text, 0, ScalarValue::Boolean(false)).unwrap();
    right.commit();

    inserted.merge(&mut left).unwrap();
    inserted.merge(&mut right).unwrap();
    doc.merge(&mut inserted).unwrap();

    let len = doc.length(&text);
    doc.unmark(&text, "color", len, len, ExpandMark::Before)
        .unwrap();
}

#[test]
#[allow(deprecated)]
fn insert_into_replaced_text_run_with_trailing_zero_width_unmark_from_fuzz_trace() {
    // A zero-width unmark on an empty text object sorts after a later text run. If that
    // text run has an invisible conflicted sibling after it, inserting into the run must
    // choose the same op-set position in the fast text-index query and the slow query.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.commit();

    doc.set_actor(ActorId::from(vec![1])).unwrap();
    doc.unmark(&text, "comment", 0, 0, ExpandMark::Both)
        .unwrap();
    doc.insert(&text, 0, "o").unwrap();
    doc.commit();

    let mut left = doc.fork();
    left.set_actor(ActorId::from(vec![1])).unwrap();
    left.put(&text, 0, "multi\nline").unwrap();
    left.commit();

    let mut right = doc.fork();
    right.set_actor(ActorId::from(vec![2])).unwrap();
    right.put(&text, 0, ScalarValue::Null).unwrap();
    right.commit();
    right.delete(&text, 0).unwrap();
    right.commit();

    doc.merge(&mut left).unwrap();
    doc.merge(&mut right).unwrap();

    doc.insert(&text, 5, ScalarValue::Int(-85)).unwrap();
}

#[test]
fn update_text_after_marking_text_with_hidden_scalar() {
    // minimized from a fuzz crash
    // an invisible empty-string scalar, and a mark over the visible character.
    // Updating the text must not trip the op-set insert-index consistency check.
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();

    doc.splice_text(&text, 0, 0, "a").unwrap();
    doc.insert(&text, 0, ScalarValue::Str("".into())).unwrap();
    doc.mark(
        &text,
        Mark::new("bold".to_string(), ScalarValue::Boolean(true), 0, 1),
        ExpandMark::Before,
    )
    .unwrap();

    doc.update_text(&text, "hello").unwrap();
    assert_eq!(doc.text(&text).unwrap(), "hello");
}

#[test]
fn rollback_after_save_load_of_deep_hydrated_root_map_from_fuzz_trace() {
    fn fuzz_text(slot: u8) -> String {
        const STRINGS: &[&str] = &[
            "",
            "a",
            "hello",
            "hello world",
            "🦊🐻",
            "multi\nline",
            "abcdefghijklmnopqrstuvwxyz",
        ];
        if slot.is_multiple_of(8) {
            "the quick brown fox jumps over the lazy dog".to_string()
        } else {
            STRINGS[usize::from(slot) % STRINGS.len()].to_string()
        }
    }

    fn fuzz_hydrated_map(seed: u8, depth: u8) -> automerge::hydrate::Value {
        let mut entries = std::collections::HashMap::new();
        entries.insert(format!("m{}", seed % 8), fuzz_hydrated_value(seed, depth));
        entries.insert(
            format!("n{}", seed % 8),
            fuzz_hydrated_value(seed.wrapping_add(1), depth.saturating_sub(1)),
        );
        automerge::hydrate::Value::Map(entries.into())
    }

    fn fuzz_hydrated_list(seed: u8, depth: u8) -> automerge::hydrate::Value {
        automerge::hydrate::Value::from(vec![
            fuzz_hydrated_value(seed, depth),
            fuzz_hydrated_value(seed.wrapping_add(1), depth.saturating_sub(1)),
        ])
    }

    fn fuzz_hydrated_value(seed: u8, depth: u8) -> automerge::hydrate::Value {
        if depth == 0 {
            return automerge::hydrate::Value::Scalar(ScalarValue::Int(i64::from(seed) - 128));
        }
        match seed % 4 {
            0 => fuzz_hydrated_map(seed, depth - 1),
            1 => fuzz_hydrated_list(seed, depth - 1),
            2 => automerge::hydrate::Value::text(
                automerge::TextEncoding::UnicodeCodePoint,
                &fuzz_text(seed),
            ),
            _ => automerge::hydrate::Value::Scalar(ScalarValue::Str("a".into())),
        }
    }

    // Minimized from a fuzz crash: load a document whose root object was
    // replaced with a deep hydrated map, start a transaction, roll it back,
    // then hydrate the rolled-back document.
    let mut doc = AutoCommit::new();
    doc.update_object(ROOT, &fuzz_hydrated_map(0, 42)).unwrap();
    doc.commit();

    let mut loaded = AutoCommit::load(&doc.save()).unwrap();
    let mut plain = loaded.document().clone();
    let before = plain.hydrate(None);

    let mut tx = plain.transaction();
    tx.put(ROOT, "k0", "a").unwrap();
    tx.rollback();

    assert_eq!(plain.hydrate(None), before);
}

#[test]
#[allow(deprecated)]
fn fork_at_preserves_text_encoding() {
    // Minimized from a fuzz crash: an empty text object created under grapheme
    // cluster encoding, forked at the document's current heads, hydrates
    // differently after save/load.
    let mut doc = AutoCommit::new_with_encoding(TextEncoding::GraphemeCluster);
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.commit();

    let heads = doc.get_heads();
    let mut forked = doc.fork_at(&heads).unwrap();
    forked.set_actor(ActorId::from(vec![2])).unwrap();

    let before = forked.hydrate(&ROOT, None).unwrap();
    let bytes = forked.save();
    let loaded = AutoCommit::load_with_options(
        &bytes,
        LoadOptions::new().text_encoding(TextEncoding::GraphemeCluster),
    )
    .unwrap();
    let after = loaded.hydrate(&ROOT, None).unwrap();

    assert_eq!(after, before);
}

#[test]
#[allow(deprecated)]
fn load_incremental_into_empty_doc_preserves_utf8_text_encoding() {
    // Minimized from a fuzz crash: sync into an empty UTF-8 document uses the
    // same empty-document load_incremental fast path. That path must preserve
    // the receiver's text encoding.
    let mut source = AutoCommit::new_with_encoding(TextEncoding::Utf8CodeUnit);
    source.set_actor(ActorId::from(vec![1])).unwrap();
    source.put_object(ROOT, "text", ObjType::Text).unwrap();
    source.commit();

    let mut receiver = AutoCommit::new_with_encoding(TextEncoding::Utf8CodeUnit);
    receiver.set_actor(ActorId::from(vec![0])).unwrap();
    receiver.load_incremental(&source.save()).unwrap();

    let before = receiver.hydrate(&ROOT, None).unwrap();
    let bytes = receiver.save();
    let loaded = AutoCommit::load_with_options(
        &bytes,
        LoadOptions::new().text_encoding(TextEncoding::Utf8CodeUnit),
    )
    .unwrap();
    let after = loaded.hydrate(&ROOT, None).unwrap();

    assert_eq!(after, before);
}

#[test]
#[allow(deprecated)]
fn spans_match_text_after_merge_of_conflicting_text_overwrites_from_fuzz_trace() {
    // A text element is concurrently overwritten by two strings. The visible
    // text reconstructed from spans() should match text(), i.e. spans() should
    // not emit the losing side of the conflict.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.insert(&text, 0, "base").unwrap();
    doc.commit();

    let mut left = doc.fork();
    left.set_actor(ActorId::from(vec![1])).unwrap();
    left.put(&text, 0, "left").unwrap();
    left.commit();

    let mut right = doc.fork();
    right.set_actor(ActorId::from(vec![2])).unwrap();
    right.put(&text, 0, "right").unwrap();
    right.commit();

    left.merge(&mut right).unwrap();

    let from_text = left.text(&text).unwrap();
    let from_spans = left
        .spans(&text)
        .unwrap()
        .filter_map(|span| match span {
            automerge::iter::Span::Text { text, .. } => Some(text),
            automerge::iter::Span::Block(_) => None,
        })
        .collect::<String>();

    assert_eq!(from_spans, from_text);
}

#[test]
#[allow(deprecated)]
fn doc_iter_spans_skip_losing_conflicting_text_overwrites_after_object_shift() {
    // DocIter reuses one SpansDiff while shifting between objects. The fast
    // all-top path for the root object must not be reused for a conflicted text
    // object reached later.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.insert(&text, 0, "base").unwrap();
    doc.commit();

    let mut left = doc.fork();
    left.set_actor(ActorId::from(vec![1])).unwrap();
    left.put(&text, 0, "left").unwrap();
    left.commit();

    let mut right = doc.fork();
    right.set_actor(ActorId::from(vec![2])).unwrap();
    right.put(&text, 0, "right").unwrap();
    right.commit();

    left.merge(&mut right).unwrap();

    let from_text = left.text(&text).unwrap();
    let from_doc_iter = left
        .iter()
        .filter_map(|item| match item.item {
            automerge::iter::DocItem::Text(automerge::iter::Span::Text { text, .. }) => Some(text),
            _ => None,
        })
        .collect::<String>();

    assert_eq!(from_doc_iter, from_text);
}

#[test]
fn diff_spans_preserve_marks_on_inserted_text() {
    // Historical top scanning must group inserted ops by elemid_or_key(), not
    // raw key, so mark ops sharing an insertion key with text ops are retained.
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.commit();
    let before = doc.get_heads();

    doc.splice_text(&text, 0, 0, "abc").unwrap();
    doc.mark(
        &text,
        Mark {
            start: 0,
            end: 3,
            name: "bold".into(),
            value: ScalarValue::from(1),
        },
        ExpandMark::After,
    )
    .unwrap();
    let after = doc.get_heads();

    let patches = doc.diff(&before, &after);
    let has_marked_splice = patches.iter().any(|patch| {
        matches!(
            &patch.action,
            PatchAction::SpliceText { marks: Some(_), .. }
        )
    });

    assert!(has_marked_splice);
}

#[test]
#[allow(deprecated)]
fn diff_spans_skip_losing_conflicting_text_overwrites() {
    // The diff path uses SpansDiff rather than SpansInternal. It should apply
    // the same top-op filtering and avoid emitting the losing text value.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.insert(&text, 0, "base").unwrap();
    doc.commit();
    let before = doc.get_heads();

    let mut left = doc.fork();
    left.set_actor(ActorId::from(vec![1])).unwrap();
    left.put(&text, 0, "left").unwrap();
    left.commit();

    let mut right = doc.fork();
    right.set_actor(ActorId::from(vec![2])).unwrap();
    right.put(&text, 0, "right").unwrap();
    right.commit();

    left.merge(&mut right).unwrap();
    let after = left.get_heads();

    let spliced_text = left
        .diff(&before, &after)
        .into_iter()
        .filter_map(|patch| match patch.action {
            PatchAction::SpliceText { value, .. } => Some(value.make_string()),
            _ => None,
        })
        .collect::<String>();

    assert_eq!(spliced_text, left.text(&text).unwrap());
}

#[test]
fn no_conflict_on_repeated_assignment() {
    let mut doc = AutoCommit::new();
    doc.put(&automerge::ROOT, "foo", 1).unwrap();
    doc.put(&automerge::ROOT, "foo", 2).unwrap();
    assert_doc!(
        &doc,
        map! {
            "foo" => { 2 },
        }
    );
}

#[test]
fn repeated_map_assignment_which_resolves_conflict_not_ignored() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    doc1.put(&automerge::ROOT, "field", 123).unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc2.put(&automerge::ROOT, "field", 456).unwrap();
    doc1.put(&automerge::ROOT, "field", 789).unwrap();
    doc1.merge(&mut doc2).unwrap();
    assert_eq!(doc1.get_all(&automerge::ROOT, "field").unwrap().len(), 2);

    doc1.put(&automerge::ROOT, "field", 123).unwrap();
    assert_doc!(
        &doc1,
        map! {
            "field" => { 123 }
        }
    );
}

#[test]
fn repeated_list_assignment_which_resolves_conflict_not_ignored() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    let list_id = doc1
        .put_object(&automerge::ROOT, "list", ObjType::List)
        .unwrap();
    doc1.insert(&list_id, 0, 123).unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc2.put(&list_id, 0, 456).unwrap();
    doc1.merge(&mut doc2).unwrap();
    doc1.put(&list_id, 0, 789).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "list" => {
                 list![
                    { 789 },
                ]
            }
        }
    );
}

#[test]
fn list_deletion() {
    let mut doc = new_doc();
    let list_id = doc
        .put_object(&automerge::ROOT, "list", ObjType::List)
        .unwrap();
    doc.insert(&list_id, 0, 123).unwrap();
    doc.insert(&list_id, 1, 456).unwrap();
    doc.insert(&list_id, 2, 789).unwrap();
    doc.delete(&list_id, 1).unwrap();
    assert_doc!(
        &doc,
        map! {
            "list" => { list![
                { 123 },
                { 789 },
            ]}
        }
    )
}

#[test]
fn merge_concurrent_map_prop_updates() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    doc1.put(&automerge::ROOT, "foo", "bar").unwrap();
    doc2.put(&automerge::ROOT, "hello", "world").unwrap();
    doc1.merge(&mut doc2).unwrap();
    assert_eq!(
        doc1.get(&automerge::ROOT, "foo").unwrap().unwrap().0,
        "bar".into()
    );
    assert_doc!(
        &doc1,
        map! {
            "foo" => {  "bar" },
            "hello" => { "world" },
        }
    );
    doc2.merge(&mut doc1).unwrap();
    assert_doc!(
        &doc2,
        map! {
            "foo" => { "bar" },
            "hello" => { "world" },
        }
    );
    assert_eq!(realize(doc1.document()), realize(doc2.document()));
}

#[test]
fn add_concurrent_increments_of_same_property() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    doc1.put(&automerge::ROOT, "counter", mk_counter(0))
        .unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc1.increment(&automerge::ROOT, "counter", 1).unwrap();
    doc2.increment(&automerge::ROOT, "counter", 2).unwrap();
    doc1.merge(&mut doc2).unwrap();
    assert_doc!(
        &doc1,
        map! {
            "counter" => {
                mk_counter(3)
            }
        }
    );
}

#[test]
fn add_increments_only_to_preceeded_values() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();

    doc1.put(&automerge::ROOT, "counter", mk_counter(0))
        .unwrap();
    doc1.increment(&automerge::ROOT, "counter", 1).unwrap();

    // create a counter in doc2
    doc2.put(&automerge::ROOT, "counter", mk_counter(0))
        .unwrap();
    doc2.increment(&automerge::ROOT, "counter", 3).unwrap();

    // The two values should be conflicting rather than added
    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "counter" => {
                mk_counter(1),
                mk_counter(3),
            }
        }
    );
}

#[test]
fn concurrent_updates_of_same_field() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    doc1.put(&automerge::ROOT, "field", "one").unwrap();
    doc2.put(&automerge::ROOT, "field", "two").unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "field" => {
                 "one",
                 "two",
            }
        }
    );
}

#[test]
fn concurrent_updates_of_same_list_element() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    let list_id = doc1
        .put_object(&automerge::ROOT, "birds", ObjType::List)
        .unwrap();
    doc1.insert(&list_id, 0, "finch").unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc1.put(&list_id, 0, "greenfinch").unwrap();
    doc2.put(&list_id, 0, "goldfinch").unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "birds" => {
                 list![{
                    "greenfinch",
                    "goldfinch",
                }]
            }
        }
    );
}

#[test]
fn assignment_conflicts_of_different_types() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    let mut doc3 = new_doc();
    doc1.put(&automerge::ROOT, "field", "string").unwrap();
    doc2.put_object(&automerge::ROOT, "field", ObjType::List)
        .unwrap();
    doc3.put_object(&automerge::ROOT, "field", ObjType::Map)
        .unwrap();
    doc1.merge(&mut doc2).unwrap();
    doc1.merge(&mut doc3).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "field" => {
                "string",
                list!{},
                 map!{},
            }
        }
    );
}

#[test]
fn changes_within_conflicting_map_field() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    doc1.put(&automerge::ROOT, "field", "string").unwrap();
    let map_id = doc2
        .put_object(&automerge::ROOT, "field", ObjType::Map)
        .unwrap();
    doc2.put(&map_id, "innerKey", 42).unwrap();
    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "field" => {
                "string",
                map!{
                    "innerKey" => {
                        42,
                    }
                }
            }
        }
    );
}

#[test]
fn changes_within_conflicting_list_element() {
    let (actor1, actor2) = sorted_actors();
    let mut doc1 = new_doc_with_actor(actor1);
    let mut doc2 = new_doc_with_actor(actor2);
    let list_id = doc1
        .put_object(&automerge::ROOT, "list", ObjType::List)
        .unwrap();
    doc1.insert(&list_id, 0, "hello").unwrap();
    doc2.merge(&mut doc1).unwrap();

    let map_in_doc1 = doc1.put_object(&list_id, 0, ObjType::Map).unwrap();
    doc1.put(&map_in_doc1, "map1", true).unwrap();
    doc1.put(&map_in_doc1, "key", 1).unwrap();

    let map_in_doc2 = doc2.put_object(&list_id, 0, ObjType::Map).unwrap();
    doc1.merge(&mut doc2).unwrap();
    doc2.put(&map_in_doc2, "map2", true).unwrap();
    doc2.put(&map_in_doc2, "key", 2).unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "list" => {
                list![
                    {
                        map!{
                            "map2" => { true },
                            "key" => { 2 },
                        },
                        map!{
                            "key" => { 1 },
                            "map1" => { true },
                        }
                    }
                ]
            }
        }
    );
}

#[test]
fn concurrently_assigned_nested_maps_should_not_merge() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();

    let doc1_map_id = doc1
        .put_object(&automerge::ROOT, "config", ObjType::Map)
        .unwrap();
    doc1.put(&doc1_map_id, "background", "blue").unwrap();

    let doc2_map_id = doc2
        .put_object(&automerge::ROOT, "config", ObjType::Map)
        .unwrap();
    doc2.put(&doc2_map_id, "logo_url", "logo.png").unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "config" => {
                map!{
                    "background" => {"blue"}
                },
                map!{
                    "logo_url" => {"logo.png"}
                }
            }
        }
    );
}

#[test]
fn concurrent_insertions_at_different_list_positions() {
    let (actor1, actor2) = sorted_actors();
    let mut doc1 = new_doc_with_actor(actor1);
    let mut doc2 = new_doc_with_actor(actor2);
    assert!(doc1.get_actor() < doc2.get_actor());

    let list_id = doc1
        .put_object(&automerge::ROOT, "list", ObjType::List)
        .unwrap();

    doc1.insert(&list_id, 0, "one").unwrap();
    doc1.insert(&list_id, 1, "three").unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc1.splice(&list_id, 1, 0, vec![ScalarValue::from("two")])
        .unwrap();
    doc2.insert(&list_id, 2, "four").unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "list" => {
                list![
                    {"one"},
                    {"two"},
                    {"three"},
                    {"four"},
                ]
            }
        }
    );
}

#[test]
fn concurrent_insertions_at_same_list_position() {
    let (actor1, actor2) = sorted_actors();
    let mut doc1 = new_doc_with_actor(actor1);
    let mut doc2 = new_doc_with_actor(actor2);
    assert!(doc1.get_actor() < doc2.get_actor());

    let list_id = doc1
        .put_object(&automerge::ROOT, "birds", ObjType::List)
        .unwrap();
    doc1.insert(&list_id, 0, "parakeet").unwrap();

    doc2.merge(&mut doc1).unwrap();
    doc1.insert(&list_id, 1, "starling").unwrap();
    doc2.insert(&list_id, 1, "chaffinch").unwrap();
    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "birds" => {
                 list![
                    {
                        "parakeet",
                    },
                    {
                        "chaffinch",
                    },
                    {
                        "starling",
                    },
                ]
            },
        }
    );
}

#[test]
fn concurrent_assignment_and_deletion_of_a_map_entry() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    doc1.put(&automerge::ROOT, "bestBird", "robin").unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc1.delete(&automerge::ROOT, "bestBird").unwrap();
    doc2.put(&automerge::ROOT, "bestBird", "magpie").unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "bestBird" => {
                "magpie",
            }
        }
    );
}

#[test]
fn concurrent_assignment_and_deletion_of_list_entry() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    let list_id = doc1
        .put_object(&automerge::ROOT, "birds", ObjType::List)
        .unwrap();
    doc1.insert(&list_id, 0, "blackbird").unwrap();
    doc1.insert(&list_id, 1, "thrush").unwrap();
    doc1.insert(&list_id, 2, "goldfinch").unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc1.put(&list_id, 1, "starling").unwrap();
    doc2.delete(&list_id, 1).unwrap();

    assert_doc!(
        &doc2,
        map! {
            "birds" => {list![
                {"blackbird"},
                {"goldfinch"},
            ]}
        }
    );

    assert_doc!(
        &doc1,
        map! {
            "birds" => {list![
                { "blackbird" },
                { "starling" },
                { "goldfinch" },
            ]}
        }
    );

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "birds" => {list![
                { "blackbird" },
                { "starling" },
                { "goldfinch" },
            ]}
        }
    );
}

#[test]
fn insertion_after_a_deleted_list_element() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    let list_id = doc1
        .put_object(&automerge::ROOT, "birds", ObjType::List)
        .unwrap();

    doc1.insert(&list_id, 0, "blackbird").unwrap();
    doc1.insert(&list_id, 1, "thrush").unwrap();
    doc1.insert(&list_id, 2, "goldfinch").unwrap();

    doc2.merge(&mut doc1).unwrap();

    doc1.splice(&list_id, 1, 2, Vec::<ScalarValue>::new())
        .unwrap();

    doc2.splice(&list_id, 2, 0, vec![ScalarValue::from("starling")])
        .unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "birds" => {list![
                { "blackbird" },
                { "starling" }
            ]}
        }
    );

    doc2.merge(&mut doc1).unwrap();
    assert_doc!(
        &doc2,
        map! {
            "birds" => {list![
                { "blackbird" },
                { "starling" }
            ]}
        }
    );
}

#[test]
fn concurrent_deletion_of_same_list_element() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();
    let list_id = doc1
        .put_object(&automerge::ROOT, "birds", ObjType::List)
        .unwrap();

    doc1.insert(&list_id, 0, "albatross").unwrap();
    doc1.insert(&list_id, 1, "buzzard").unwrap();
    doc1.insert(&list_id, 2, "cormorant").unwrap();

    doc2.merge(&mut doc1).unwrap();

    doc1.delete(&list_id, 1).unwrap();

    doc2.delete(&list_id, 1).unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "birds" => {list![
                { "albatross" },
                { "cormorant" }
            ]}
        }
    );

    doc2.merge(&mut doc1).unwrap();
    assert_doc!(
        &doc2,
        map! {
            "birds" => {list![
                { "albatross" },
                { "cormorant" }
            ]}
        }
    );
}

#[test]
fn concurrent_updates_at_different_levels() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();

    let animals = doc1
        .put_object(&automerge::ROOT, "animals", ObjType::Map)
        .unwrap();
    let birds = doc1.put_object(&animals, "birds", ObjType::Map).unwrap();
    doc1.put(&birds, "pink", "flamingo").unwrap();
    doc1.put(&birds, "black", "starling").unwrap();

    let mammals = doc1.put_object(&animals, "mammals", ObjType::List).unwrap();
    doc1.insert(&mammals, 0, "badger").unwrap();

    doc2.merge(&mut doc1).unwrap();

    doc1.put(&birds, "brown", "sparrow").unwrap();

    doc2.delete(&animals, "birds").unwrap();
    doc1.merge(&mut doc2).unwrap();

    assert_obj!(
        &doc1,
        &automerge::ROOT,
        "animals",
        map! {
            "mammals" => {
                list![{ "badger" }],
            }
        }
    );

    assert_obj!(
        doc2.document(),
        &automerge::ROOT,
        "animals",
        map! {
            "mammals" => {
                list![{ "badger" }],
            }
        }
    );
}

#[test]
fn concurrent_updates_of_concurrently_deleted_objects() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();

    let birds = doc1
        .put_object(&automerge::ROOT, "birds", ObjType::Map)
        .unwrap();
    let blackbird = doc1.put_object(&birds, "blackbird", ObjType::Map).unwrap();
    doc1.put(&blackbird, "feathers", "black").unwrap();

    doc2.merge(&mut doc1).unwrap();

    doc1.delete(&birds, "blackbird").unwrap();

    doc2.put(&blackbird, "beak", "orange").unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "birds" => {
                map!{},
            }
        }
    );
}

#[test]
fn does_not_interleave_sequence_insertions_at_same_position() {
    let (actor1, actor2) = sorted_actors();
    let mut doc1 = new_doc_with_actor(actor1);
    let mut doc2 = new_doc_with_actor(actor2);

    let wisdom = doc1
        .put_object(&automerge::ROOT, "wisdom", ObjType::List)
        .unwrap();
    doc2.merge(&mut doc1).unwrap();

    doc1.splice(
        &wisdom,
        0,
        0,
        vec![
            ScalarValue::from("to"),
            ScalarValue::from("be"),
            ScalarValue::from("is"),
            ScalarValue::from("to"),
            ScalarValue::from("do"),
        ],
    )
    .unwrap();

    doc2.splice(
        &wisdom,
        0,
        0,
        vec![
            ScalarValue::from("to"),
            ScalarValue::from("do"),
            ScalarValue::from("is"),
            ScalarValue::from("to"),
            ScalarValue::from("be"),
        ],
    )
    .unwrap();

    doc1.merge(&mut doc2).unwrap();

    assert_doc!(
        &doc1,
        map! {
            "wisdom" => {list![
                {"to"},
                {"do"},
                {"is"},
                {"to"},
                {"be"},
                {"to"},
                {"be"},
                {"is"},
                {"to"},
                {"do"},
            ]}
        }
    );
}

#[test]
fn mutliple_insertions_at_same_list_position_with_insertion_by_greater_actor_id() {
    let (actor1, actor2) = sorted_actors();
    assert!(actor2 > actor1);
    let mut doc1 = new_doc_with_actor(actor1);
    let mut doc2 = new_doc_with_actor(actor2);

    let list = doc1
        .put_object(&automerge::ROOT, "list", ObjType::List)
        .unwrap();
    doc1.insert(&list, 0, "two").unwrap();
    doc2.merge(&mut doc1).unwrap();

    doc2.insert(&list, 0, "one").unwrap();
    assert_doc!(
        &doc2,
        map! {
            "list" => { list![
                { "one" },
                { "two" },
            ]}
        }
    );
}

#[test]
fn mutliple_insertions_at_same_list_position_with_insertion_by_lesser_actor_id() {
    let (actor2, actor1) = sorted_actors();
    assert!(actor2 < actor1);
    let mut doc1 = new_doc_with_actor(actor1);
    let mut doc2 = new_doc_with_actor(actor2);

    let list = doc1
        .put_object(&automerge::ROOT, "list", ObjType::List)
        .unwrap();
    doc1.insert(&list, 0, "two").unwrap();
    doc2.merge(&mut doc1).unwrap();

    doc2.insert(&list, 0, "one").unwrap();
    assert_doc!(
        &doc2,
        map! {
            "list" => { list![
                { "one" },
                { "two" },
            ]}
        }
    );
}

#[test]
fn insertion_consistent_with_causality() {
    let mut doc1 = new_doc();
    let mut doc2 = new_doc();

    let list = doc1
        .put_object(&automerge::ROOT, "list", ObjType::List)
        .unwrap();
    doc1.insert(&list, 0, "four").unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc2.insert(&list, 0, "three").unwrap();
    doc1.merge(&mut doc2).unwrap();
    doc1.insert(&list, 0, "two").unwrap();
    doc2.merge(&mut doc1).unwrap();
    doc2.insert(&list, 0, "one").unwrap();

    assert_doc!(
        &doc2,
        map! {
            "list" => { list![
                {"one"},
                {"two"},
                {"three" },
                {"four"},
            ]}
        }
    );
}

#[test]
fn save_and_restore_empty() {
    let mut doc = new_doc();
    let loaded = Automerge::load(&doc.save()).unwrap();

    assert_doc!(&loaded, map! {});
}

#[test]
fn save_restore_complex1() {
    let mut doc1 = new_doc();
    let todos = doc1
        .put_object(&automerge::ROOT, "todos", ObjType::List)
        .unwrap();

    let first_todo = doc1.insert_object(&todos, 0, ObjType::Map).unwrap();
    doc1.put(&first_todo, "title", "water plants").unwrap();
    doc1.put(&first_todo, "done", false).unwrap();

    let mut doc2 = new_doc();
    doc2.merge(&mut doc1).unwrap();
    doc2.put(&first_todo, "title", "weed plants").unwrap();

    doc1.put(&first_todo, "title", "kill plants").unwrap();
    doc1.merge(&mut doc2).unwrap();

    let reloaded = Automerge::load(&doc1.save()).unwrap();

    assert_doc!(
        &reloaded,
        map! {
            "todos" => {list![
                {map!{
                    "title" => {
                        "weed plants",
                        "kill plants",
                    },
                    "done" => {false},
                }}
            ]}
        }
    );
}

#[test]
fn handle_repeated_out_of_order_changes() -> Result<(), automerge::AutomergeError> {
    let mut doc1 = new_doc();
    let list = doc1.put_object(ROOT, "list", ObjType::List)?;
    doc1.insert(&list, 0, "a")?;
    let mut doc2 = doc1.fork();
    doc1.insert(&list, 1, "b")?;
    doc1.commit();
    doc1.insert(&list, 2, "c")?;
    doc1.commit();
    doc1.insert(&list, 3, "d")?;
    doc1.commit();
    let changes = doc1.get_changes(&[]).into_iter().collect::<Vec<_>>();
    doc2.apply_changes(changes[2..].to_vec())?;
    doc2.apply_changes(changes[2..].to_vec())?;
    doc2.apply_changes(changes)?;
    assert_eq!(doc1.save(), doc2.save());
    Ok(())
}

#[test]
fn save_restore_complex_transactional() {
    let mut doc1 = Automerge::new();
    let first_todo = doc1
        .transact::<_, _, automerge::AutomergeError>(|d| {
            let todos = d.put_object(&automerge::ROOT, "todos", ObjType::List)?;
            let first_todo = d.insert_object(&todos, 0, ObjType::Map)?;
            d.put(&first_todo, "title", "water plants")?;
            d.put(&first_todo, "done", false)?;
            Ok(first_todo)
        })
        .unwrap()
        .result;

    let mut doc2 = Automerge::new();
    doc2.merge(&mut doc1).unwrap();
    doc2.transact::<_, _, automerge::AutomergeError>(|tx| {
        tx.put(&first_todo, "title", "weed plants")?;
        Ok(())
    })
    .unwrap();

    doc1.transact::<_, _, automerge::AutomergeError>(|tx| {
        tx.put(&first_todo, "title", "kill plants")?;
        Ok(())
    })
    .unwrap();
    doc1.merge(&mut doc2).unwrap();

    let reloaded = Automerge::load(&doc1.save()).unwrap();

    assert_doc!(
        &reloaded,
        map! {
            "todos" => {list![
                {map!{
                    "title" => {
                        "weed plants",
                        "kill plants",
                    },
                    "done" => {false},
                }}
            ]}
        }
    );
}

#[test]
#[allow(deprecated)]
fn list_counter_del() -> Result<(), automerge::AutomergeError> {
    let mut v = [ActorId::random(), ActorId::random(), ActorId::random()];
    v.sort();
    let actor1 = v[0].clone();
    let actor2 = v[1].clone();
    let actor3 = v[2].clone();

    let mut doc1 = new_doc_with_actor(actor1);

    let list = doc1.put_object(ROOT, "list", ObjType::List)?;
    doc1.insert(&list, 0, "a")?;
    doc1.insert(&list, 1, "b")?;
    doc1.insert(&list, 2, "c")?;

    let mut doc2 = AutoCommit::load(&doc1.save())?;
    doc2.set_actor(actor2).unwrap();

    let mut doc3 = AutoCommit::load(&doc1.save())?;
    doc3.set_actor(actor3).unwrap();

    doc1.put(&list, 1, ScalarValue::counter(0))?;
    doc2.put(&list, 1, ScalarValue::counter(10))?;
    doc3.put(&list, 1, ScalarValue::counter(100))?;

    doc1.put(&list, 2, ScalarValue::counter(0))?;
    doc2.put(&list, 2, ScalarValue::counter(10))?;
    doc3.put(&list, 2, 100)?;

    doc1.increment(&list, 1, 1)?;
    doc1.increment(&list, 2, 1)?;

    doc1.merge(&mut doc2).unwrap();
    doc1.merge(&mut doc3).unwrap();

    assert_obj!(
        doc1.document(),
        &automerge::ROOT,
        "list",
        list![
            {
                "a",
            },
            {
                ScalarValue::counter(1),
                ScalarValue::counter(10),
                ScalarValue::counter(100)
            },
            {
                ScalarValue::Int(100),
                ScalarValue::counter(1),
                ScalarValue::counter(10),
            }
        ]
    );

    doc1.increment(&list, 1, 1)?;
    doc1.increment(&list, 2, 1)?;

    assert_obj!(
        doc1.document(),
        &automerge::ROOT,
        "list",
        list![
            {
                "a",
            },
            {
                ScalarValue::counter(2),
                ScalarValue::counter(11),
                ScalarValue::counter(101)
            },
            {
                ScalarValue::counter(2),
                ScalarValue::counter(11),
            }
        ]
    );

    doc1.delete(&list, 2)?;

    assert_eq!(doc1.length(&list), 2);

    let doc4 = AutoCommit::load(&doc1.save())?;

    assert_eq!(doc4.length(&list), 2);

    doc1.delete(&list, 1)?;

    assert_eq!(doc1.length(&list), 1);

    doc1.dump();
    let doc5 = AutoCommit::load(&doc1.save())?;

    assert_eq!(doc5.length(&list), 1);

    Ok(())
}

/// Merge three concurrent values for one register into `base`, in ascending
/// op ID order, so that the last one wins.
fn put_concurrently(base: &mut AutoCommit, obj: &ObjId, prop: Prop, values: [ScalarValue; 3]) {
    let mut forks = vec![];
    for (i, value) in values.into_iter().enumerate() {
        let actor = ActorId::from([i as u8 + 1]);
        let mut fork = base.fork().with_actor(actor).unwrap();
        fork.put(obj, prop.clone(), value).unwrap();
        forks.push(fork);
    }
    for fork in &mut forks {
        base.merge(fork).unwrap();
    }
}

#[test]
fn incrementing_conflicted_counters_keeps_later_list_edits_on_the_right_element() {
    // The increment removes "x", which sits between the two counters. The
    // element must still be counted once when later edits look up an index.
    let mut doc = AutoCommit::new().with_actor(ActorId::from([0])).unwrap();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    for (i, value) in ["a", "b", "c", "d"].into_iter().enumerate() {
        doc.insert(&list, i, value).unwrap();
    }
    let values = [ScalarValue::counter(0), "x".into(), ScalarValue::counter(0)];
    put_concurrently(&mut doc, &list, Prop::Seq(0), values);

    doc.increment(&list, 0, 1).unwrap();
    assert_eq!(doc.length(&list), 4);
    assert_eq!(doc.get(&list, 2).unwrap().unwrap().0, "c".into());

    doc.delete(&list, 2).unwrap();
    let expected = vec![ScalarValue::counter(1), "b".into(), "d".into()];
    let items = |doc: &AutoCommit| -> Vec<ScalarValue> {
        doc.list_range(&list, ..)
            .map(|item| item.value.into_value().into_scalar().unwrap())
            .collect()
    };
    assert_eq!(items(&doc), expected);
    let loaded = AutoCommit::load(&doc.save()).unwrap();
    assert_eq!(items(&loaded), expected);
}

#[test]
fn incrementing_conflicted_counters_lists_a_map_key_once() {
    let mut doc = AutoCommit::new().with_actor(ActorId::from([0])).unwrap();
    let values = [ScalarValue::counter(0), "x".into(), ScalarValue::counter(0)];
    put_concurrently(&mut doc, &ROOT, "key".into(), values);

    doc.increment(ROOT, "key", 1).unwrap();
    assert_eq!(doc.keys(ROOT).collect::<Vec<_>>(), ["key"]);
}

#[test]
fn observe_counter_change_application() {
    let mut doc = AutoCommit::new();
    doc.put(ROOT, "counter", ScalarValue::counter(1)).unwrap();
    doc.increment(ROOT, "counter", 2).unwrap();
    doc.increment(ROOT, "counter", 5).unwrap();
    let changes = doc.get_changes(&[]).into_iter();

    let mut doc = AutoCommit::new();
    doc.apply_changes(changes).unwrap();
}

#[test]
#[allow(deprecated)]
fn increment_non_counter_map() {
    let mut doc = AutoCommit::new();
    // can't increment nothing
    assert!(matches!(
        doc.increment(ROOT, "nothing", 2),
        Err(AutomergeError::MissingCounter)
    ));

    // can't increment a non-counter
    doc.put(ROOT, "non-counter", "mystring").unwrap();
    assert!(matches!(
        doc.increment(ROOT, "non-counter", 2),
        Err(AutomergeError::MissingCounter)
    ));

    // can increment a counter still
    doc.put(ROOT, "counter", ScalarValue::counter(1)).unwrap();
    assert!(matches!(doc.increment(ROOT, "counter", 2), Ok(())));

    // can increment a counter that is part of a conflict
    let mut doc1 = AutoCommit::new();
    doc1.set_actor(ActorId::from([1])).unwrap();
    let mut doc2 = AutoCommit::new();
    doc2.set_actor(ActorId::from([2])).unwrap();

    doc1.put(ROOT, "key", ScalarValue::counter(1)).unwrap();
    doc2.put(ROOT, "key", "mystring").unwrap();
    doc1.merge(&mut doc2).unwrap();

    assert!(matches!(doc1.increment(ROOT, "key", 2), Ok(())));
}

#[test]
#[allow(deprecated)]
fn increment_non_counter_list() {
    let mut doc = AutoCommit::new();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();

    // can't increment a non-counter
    doc.insert(&list, 0, "mystring").unwrap();
    assert!(matches!(
        doc.increment(&list, 0, 2),
        Err(AutomergeError::MissingCounter)
    ));

    // can increment a counter
    doc.insert(&list, 0, ScalarValue::counter(1)).unwrap();
    assert!(matches!(doc.increment(&list, 0, 2), Ok(())));

    // can increment a counter that is part of a conflict
    let mut doc1 = AutoCommit::new();
    doc1.set_actor(ActorId::from([1])).unwrap();
    let list = doc1.put_object(ROOT, "list", ObjType::List).unwrap();
    doc1.insert(&list, 0, ()).unwrap();
    let mut doc2 = doc1.fork();
    doc2.set_actor(ActorId::from([2])).unwrap();

    doc1.put(&list, 0, ScalarValue::counter(1)).unwrap();
    doc2.put(&list, 0, "mystring").unwrap();
    doc1.merge(&mut doc2).unwrap();

    assert!(matches!(doc1.increment(&list, 0, 2), Ok(())));
}

#[test]
#[allow(deprecated)]
fn test_local_inc_in_map() {
    let mut v = [ActorId::random(), ActorId::random(), ActorId::random()];
    v.sort();
    let actor1 = v[0].clone();
    let actor2 = v[1].clone();
    let actor3 = v[2].clone();

    let mut doc1 = new_doc_with_actor(actor1);
    doc1.put(&automerge::ROOT, "hello", "world").unwrap();

    let mut doc2 = AutoCommit::load(&doc1.save()).unwrap();
    doc2.set_actor(actor2).unwrap();

    let mut doc3 = AutoCommit::load(&doc1.save()).unwrap();
    doc3.set_actor(actor3).unwrap();

    doc1.put(ROOT, "cnt", 20_u64).unwrap();
    doc2.put(ROOT, "cnt", ScalarValue::counter(0)).unwrap();
    doc3.put(ROOT, "cnt", ScalarValue::counter(10)).unwrap();
    doc1.merge(&mut doc2).unwrap();
    doc1.merge(&mut doc3).unwrap();

    assert_doc! {doc1.document(), map!{
        "cnt" => {
            20_u64,
            ScalarValue::counter(0),
            ScalarValue::counter(10),
        },
        "hello" => {"world"},
    }};

    doc1.increment(ROOT, "cnt", 5).unwrap();

    assert_doc! {doc1.document(), map!{
        "cnt" => {
            ScalarValue::counter(5),
            ScalarValue::counter(15),
        },
        "hello" => {"world"},
    }};
    let mut doc4 = AutoCommit::load(&doc1.save()).unwrap();
    assert_eq!(doc4.save(), doc1.save());
}

#[test]
#[allow(deprecated)]
fn test_merging_test_conflicts_then_saving_and_loading() {
    let (actor1, actor2) = sorted_actors();

    let mut doc1 = new_doc_with_actor(actor1);
    let text = doc1.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc1.splice_text(&text, 0, 0, "hello").unwrap();

    let mut doc2 = AutoCommit::load(&doc1.save()).unwrap();
    doc2.set_actor(actor2).unwrap();

    assert_doc! {&doc2, map!{
        "text" => { list![{"h"}, {"e"}, {"l"}, {"l"}, {"o"}]},
    }};

    doc2.splice_text(&text, 4, 1, "").unwrap();
    doc2.splice_text(&text, 4, 0, "!").unwrap();
    doc2.splice_text(&text, 5, 0, " ").unwrap();
    doc2.splice_text(&text, 6, 0, "world").unwrap();

    assert_doc!(
        &doc2,
        map! {
            "text" => { list![{"h"}, {"e"}, {"l"}, {"l"}, {"!"}, {" "}, {"w"} , {"o"}, {"r"}, {"l"}, {"d"}]}
        }
    );

    let doc3 = AutoCommit::load(&doc2.save()).unwrap();

    assert_doc!(
        &doc3,
        map! {
            "text" => { list![{"h"}, {"e"}, {"l"}, {"l"}, {"!"}, {" "}, {"w"} , {"o"}, {"r"}, {"l"}, {"d"}]}
        }
    );
}

/// Surfaces an error which occurs when loading a document with a change which only contains a
/// delete operation. In this case the delete operation doesn't appear in the encoded document
/// operations except as a succ, so the max_op was calculated incorectly.
#[test]
fn delete_only_change() {
    let actor = automerge::ActorId::random();
    let mut doc1 = automerge::Automerge::new()
        .with_actor(actor.clone())
        .unwrap();
    let list = doc1
        .transact::<_, _, automerge::AutomergeError>(|d| {
            let l = d.put_object(&automerge::ROOT, "list", ObjType::List)?;
            d.insert(&l, 0, 'a')?;
            Ok(l)
        })
        .unwrap()
        .result;

    let mut doc2 = automerge::Automerge::load(&doc1.save())
        .unwrap()
        .with_actor(actor.clone())
        .unwrap();
    doc2.transact::<_, _, automerge::AutomergeError>(|d| d.delete(&list, 0))
        .unwrap();

    let mut doc3 = automerge::Automerge::load(&doc2.save())
        .unwrap()
        .with_actor(actor.clone())
        .unwrap();
    doc3.transact(|d| d.insert(&list, 0, "b")).unwrap();

    let doc4 = automerge::Automerge::load(&doc3.save())
        .unwrap()
        .with_actor(actor)
        .unwrap();

    let changes = doc4.get_changes(&[]);
    assert_eq!(changes.len(), 3);
    let c = &changes[2];
    assert_eq!(c.start_op().get(), 4);
}

/// Expose an error where a document which contained a create operation without any subsequent
/// operations targeting the created object did not load the object correctly.
#[test]
fn save_and_reload_create_object() {
    let actor = automerge::ActorId::random();
    let mut doc = automerge::Automerge::new().with_actor(actor).unwrap();

    // Create a change containing an object but no other operations
    let list = doc
        .transact::<_, _, automerge::AutomergeError>(|d| {
            d.put_object(&automerge::ROOT, "foo", ObjType::List)
        })
        .unwrap()
        .result;

    // Save and load the change
    let mut doc2 = automerge::Automerge::load(&doc.save()).unwrap();
    doc2.transact::<_, _, automerge::AutomergeError>(|d| {
        d.insert(&list, 0, 1_u64)?;
        Ok(())
    })
    .unwrap();

    assert_doc!(&doc2, map! {"foo" => { list! [{1_u64}]}});

    let _doc3 = automerge::Automerge::load(&doc2.save()).unwrap();
}

#[test]
fn test_compressed_changes() {
    let mut doc = new_doc();
    // crate::storage::DEFLATE_MIN_SIZE is 250, so this should trigger compression
    doc.put(ROOT, "bytes", ScalarValue::Bytes(vec![10; 300]))
        .unwrap();
    let mut change = doc.get_last_local_change().unwrap().clone();
    let uncompressed = change.raw_bytes().to_vec();
    assert!(uncompressed.len() > 256);
    let compressed = change.bytes().to_vec();
    assert!(compressed.len() < uncompressed.len());

    let reloaded = automerge::Change::try_from(&compressed[..]).unwrap();
    assert_eq!(change.raw_bytes(), reloaded.raw_bytes());
}

#[test]
fn test_compressed_doc_cols() {
    // In this test, the keyCtr column is long enough for deflate compression to kick in, but the
    // keyStr column is short. Thus, the deflate bit gets set for keyCtr but not for keyStr.
    // When checking whether the columns appear in ascending order, we must ignore the deflate bit.
    let mut doc = new_doc();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    let mut expected = Vec::new();
    for i in 0..200 {
        doc.insert(&list, i, i as u64).unwrap();
        expected.push(i as u64);
    }
    let uncompressed = doc.save_nocompress();
    let compressed = doc.save();
    assert!(compressed.len() < uncompressed.len());
    let loaded = automerge::Automerge::load(&compressed).unwrap();
    assert_doc!(
        &loaded,
        map! {
            "list" => { expected}
        }
    );
}

#[test]
fn test_change_encoding_expanded_change_round_trip() {
    let change_bytes: Vec<u8> = vec![
        0x85, 0x6f, 0x4a, 0x83, // magic bytes
        0xb2, 0x98, 0x9e, 0xa9, // checksum
        1, 61, 0, 2, 0x12, 0x34, // chunkType: change, length, deps, actor '1234'
        1, 1, 252, 250, 220, 255, 5, // seq, startOp, time
        14, 73, 110, 105, 116, 105, 97, 108, 105, 122, 97, 116, 105, 111,
        110, // message: 'Initialization'
        0, 6, // actor list, column count
        0x15, 3, 0x34, 1, 0x42, 2, // keyStr, insert, action
        0x56, 2, 0x57, 1, 0x70, 2, // valLen, valRaw, predNum
        0x7f, 1, 0x78, // keyStr: 'x'
        1,    // insert: false
        0x7f, 1, // action: set
        0x7f, 19, // valLen: 1 byte of type uint
        1,  // valRaw: 1
        0x7f, 0, // predNum: 0
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, // 10 trailing bytes
    ];
    let change = automerge::Change::try_from(&change_bytes[..]).unwrap();
    assert_eq!(change.raw_bytes(), change_bytes);
    let expanded = automerge::ExpandedChange::from(&change);
    let unexpanded: automerge::Change = expanded.into();
    assert_eq!(unexpanded.raw_bytes(), change_bytes);
}

#[test]
fn save_and_load_incremented_counter() {
    let mut doc = AutoCommit::new();
    doc.put(ROOT, "counter", ScalarValue::counter(1)).unwrap();
    doc.commit();
    doc.increment(ROOT, "counter", 1).unwrap();
    doc.commit();
    let changes1: Vec<Change> = doc.get_changes(&[]).into_iter().collect();
    let json: Vec<_> = changes1
        .iter()
        .map(|c| serde_json::to_string(&c.decode()).unwrap())
        .collect();
    let changes2: Vec<Change> = json
        .iter()
        .map(|j| serde_json::from_str::<ExpandedChange>(j).unwrap().into())
        .collect();

    assert_eq!(changes1, changes2);
}

#[test]
fn load_incremental_with_corrupted_tail() {
    let mut doc = AutoCommit::new();
    doc.put(ROOT, "key", ScalarValue::Str("value".into()))
        .unwrap();
    doc.commit();
    let mut bytes = doc.save();
    bytes.extend_from_slice(&[1, 2, 3, 4]);
    let mut loaded = Automerge::new();
    let loaded_len = loaded.load_incremental(&bytes).unwrap();
    assert_eq!(loaded_len, 1);
    assert_doc!(
        &loaded,
        map! {
            "key" => { "value" },
        }
    );
}

#[test]
fn load_doc_with_deleted_objects() {
    // Reproduces an issue where a document with deleted objects failed to load
    let mut doc = AutoCommit::new();
    doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.put_object(ROOT, "map", ObjType::Map).unwrap();
    doc.put_object(ROOT, "table", ObjType::Table).unwrap();
    doc.delete(&ROOT, "list").unwrap();
    doc.delete(&ROOT, "text").unwrap();
    doc.delete(&ROOT, "map").unwrap();
    doc.delete(&ROOT, "table").unwrap();
    let saved = doc.save();
    Automerge::load(&saved).unwrap();
}

#[test]
fn insert_after_many_deletes() {
    let mut doc = AutoCommit::new();
    let obj = doc.put_object(&ROOT, "object", ObjType::Map).unwrap();
    for i in 0..100 {
        doc.put(&obj, i.to_string(), i).unwrap();
        doc.delete(&obj, i.to_string()).unwrap();
    }
}

#[test]
fn simple_bad_saveload() {
    let mut doc = Automerge::new();
    doc.transact::<_, _, AutomergeError>(|d| {
        d.put(ROOT, "count", 0)?;
        Ok(())
    })
    .unwrap();

    doc.transact::<_, _, AutomergeError>(|_d| Ok(())).unwrap();

    doc.transact::<_, _, AutomergeError>(|d| {
        d.put(ROOT, "count", 0)?;
        Ok(())
    })
    .unwrap();

    let bytes = doc.save();
    Automerge::load(&bytes).unwrap();
}

#[test]
fn ops_on_wrong_objets() -> Result<(), AutomergeError> {
    let mut doc = AutoCommit::new();
    let list = doc.put_object(&automerge::ROOT, "list", ObjType::List)?;
    doc.insert(&list, 0, "a")?;
    doc.insert(&list, 1, "b")?;
    let e1 = doc.put(&list, "a", "AAA");
    assert_eq!(e1, Err(AutomergeError::InvalidOp(ObjType::List)));
    let e2 = doc.splice_text(&list, 0, 0, "hello world");
    assert_eq!(e2, Err(AutomergeError::InvalidOp(ObjType::List)));
    let map = doc.put_object(&automerge::ROOT, "map", ObjType::Map)?;
    doc.put(&map, "a", "AAA")?;
    doc.put(&map, "b", "BBB")?;
    let e3 = doc.insert(&map, 0, "b");
    assert_eq!(e3, Err(AutomergeError::InvalidOp(ObjType::Map)));
    let e4 = doc.splice_text(&map, 0, 0, "hello world");
    assert_eq!(e4, Err(AutomergeError::InvalidOp(ObjType::Map)));
    let text = doc.put_object(&automerge::ROOT, "text", ObjType::Text)?;
    doc.splice_text(&text, 0, 0, "hello world")?;
    let e5 = doc.put(&text, "a", "AAA");
    assert_eq!(e5, Err(AutomergeError::InvalidOp(ObjType::Text)));
    //let e6 = doc.insert(&text, 0, "b");
    //assert_eq!(e6, Err(AutomergeError::InvalidOp(ObjType::Text)));
    Ok(())
}

#[test]
fn fuzz_crashers() {
    let paths = fs::read_dir("./tests/fuzz-crashers").unwrap();

    for path in paths {
        // uncomment this line to figure out which fixture is crashing:
        println!("{:?}", path.as_ref().unwrap().path().display());
        let bytes = fs::read(path.as_ref().unwrap().path());
        let res = Automerge::load(&bytes.unwrap());
        assert!(res.is_err());
    }
}

fn fixture(name: &str) -> Vec<u8> {
    fs::read("./tests/fixtures/".to_owned() + name).unwrap()
}

#[test]
fn overlong_leb() {
    // the value metadata says "2", but the LEB is only 1-byte long and there's an extra 0
    assert!(Automerge::load(&fixture("counter_value_has_incorrect_meta.automerge")).is_err());
    // the LEB is overlong (using 2 bytes where one would have sufficed)
    assert!(Automerge::load(&fixture("counter_value_is_overlong.automerge")).is_err());
    // the LEB is correct
    assert!(Automerge::load(&fixture("counter_value_is_ok.automerge")).is_ok());
}

#[test]
fn load() {
    fn check_fixture(name: &str) {
        let doc = Automerge::load(&fixture(name)).unwrap();
        let map_id = doc.get(ROOT, "a").unwrap().unwrap().1;
        assert_eq!(doc.get(map_id, "a").unwrap().unwrap().0, "b".into());
    }

    check_fixture("two_change_chunks.automerge");
    check_fixture("two_change_chunks_compressed.automerge");
    check_fixture("two_change_chunks_out_of_order.automerge");
}

#[test]
fn negative_64() {
    let mut doc = Automerge::new();
    assert!(doc.transact(|d| { d.put(ROOT, "a", -64_i64) }).is_ok())
}

#[test]
fn obj_id_64bits() {
    // this change has an opId of 2**42, which when cast to a 32-bit int gives 0.
    // The file should either fail to load (a limit of ~4 billion ops per doc seems reasonable), or be handled correctly.
    if let Ok(doc) = Automerge::load(&fixture("64bit_obj_id_change.automerge")) {
        let map_id = doc.get(ROOT, "a").unwrap().unwrap().1;
        assert!(map_id != ROOT)
    }

    // this fixture is the same as the above, but as a document chunk.
    if let Ok(doc) = Automerge::load(&fixture("64bit_obj_id_doc.automerge")) {
        let map_id = doc.get(ROOT, "a").unwrap().unwrap().1;
        assert!(map_id != ROOT)
    }
}

#[test]
fn bad_change_on_optree_node_boundary() {
    let mut doc = Automerge::new();
    doc.transact::<_, _, AutomergeError>(|d| {
        d.put(ROOT, "a", "z")?;
        d.put(ROOT, "b", 0)?;
        d.put(ROOT, "c", 0)?;
        Ok(())
    })
    .unwrap();
    let iterations = 15_u64;
    for i in 0_u64..iterations {
        doc.transact::<_, _, AutomergeError>(|d| {
            let s = "a".repeat(i as usize);
            d.put(ROOT, "a", s)?;
            d.put(ROOT, "b", i + 1)?;
            d.put(ROOT, "c", i + 1)?;
            Ok(())
        })
        .unwrap();
    }
    let mut doc2 = Automerge::load(doc.save().as_slice()).unwrap();
    doc.transact::<_, _, AutomergeError>(|d| {
        let i = iterations + 2;
        let s = "a".repeat(i as usize);
        d.put(ROOT, "a", s)?;
        d.put(ROOT, "b", i)?;
        d.put(ROOT, "c", i)?;
        Ok(())
    })
    .unwrap();
    let change = doc.get_changes(&doc2.get_heads());
    doc2.apply_changes(change.into_iter().collect::<Vec<_>>())
        .unwrap();
    Automerge::load(doc2.save().as_slice()).unwrap();
}

#[test]
fn regression_nth_miscount() {
    let mut doc = Automerge::new();
    doc.transact::<_, _, AutomergeError>(|d| {
        let list_id = d.put_object(ROOT, "listval", ObjType::List).unwrap();
        for i in 0..30 {
            d.insert(&list_id, i, ScalarValue::Null).unwrap();
            let map = d.put_object(&list_id, i, ObjType::Map).unwrap();
            d.put(map, "test", ScalarValue::Int(i.try_into().unwrap()))
                .unwrap();
        }
        Ok(())
    })
    .unwrap();
    for i in 0..30 {
        let (obj_type, list_id) = doc.get(ROOT, "listval").unwrap().unwrap();
        assert_eq!(obj_type, Value::Object(ObjType::List));
        let (obj_type, map_id) = doc.get(&list_id, i).unwrap().unwrap();
        assert_eq!(obj_type, Value::Object(ObjType::Map));
        let (obj_type, _) = doc.get(map_id, "test").unwrap().unwrap();
        assert_eq!(
            obj_type,
            Value::Scalar(std::borrow::Cow::Borrowed(&ScalarValue::Int(
                i.try_into().unwrap()
            )))
        )
    }
}

#[test]
fn regression_nth_miscount_smaller() {
    let mut doc = Automerge::new();
    doc.transact::<_, _, AutomergeError>(|d| {
        let list_id = d.put_object(ROOT, "listval", ObjType::List).unwrap();
        for i in 0..B * 4 {
            d.insert(&list_id, i, ScalarValue::Null).unwrap();
            d.put(&list_id, i, ScalarValue::Int(i.try_into().unwrap()))
                .unwrap();
        }
        Ok(())
    })
    .unwrap();
    for i in 0..B * 4 {
        let (obj_type, list_id) = doc.get(ROOT, "listval").unwrap().unwrap();
        assert_eq!(obj_type, Value::Object(ObjType::List));
        let (obj_type, _) = doc.get(list_id, i).unwrap().unwrap();
        assert_eq!(
            obj_type,
            Value::Scalar(std::borrow::Cow::Borrowed(&ScalarValue::Int(
                i.try_into().unwrap()
            )))
        )
    }
}

#[test]
fn regression_insert_opid() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let list_id = tx
        .put_object(&automerge::ROOT, "list", ObjType::List)
        .unwrap();
    tx.commit();

    let change1 = doc.get_last_local_change().unwrap().clone();
    let mut tx = doc.transaction();

    const N: usize = 30;
    for i in 0..=N {
        tx.insert(&list_id, i, ScalarValue::Null).unwrap();
        tx.put(&list_id, i, ScalarValue::Int(i as i64)).unwrap();
    }
    tx.commit();

    let change2 = doc.get_last_local_change().unwrap().clone();
    let mut new_doc = Automerge::new();
    let mut patch_log = PatchLog::active();
    new_doc
        .apply_changes_log_patches(vec![change1], &mut patch_log)
        .unwrap();
    new_doc
        .apply_changes_log_patches(vec![change2], &mut patch_log)
        .unwrap();

    for i in 0..=N {
        let (doc_val, _) = doc.get(&list_id, i).unwrap().unwrap();
        let (new_doc_val, _) = new_doc.get(&list_id, i).unwrap().unwrap();

        assert_eq!(
            doc_val,
            Value::Scalar(std::borrow::Cow::Owned(ScalarValue::Int(i as i64)))
        );
        assert_eq!(
            new_doc_val,
            Value::Scalar(std::borrow::Cow::Owned(ScalarValue::Int(i as i64)))
        );
    }

    let patches = new_doc.make_patches(&mut patch_log);
    let mut values = SequenceTree::new();
    for i in 0..=N {
        values.push((
            Value::Scalar(std::borrow::Cow::Owned(ScalarValue::Int(i as i64))),
            ObjId::Id((2 * (i + 1) + 1) as u64, doc.get_actor().clone(), 0),
            false,
        ));
    }
    let expected_patches = vec![
        Patch {
            obj: ROOT,
            path: vec![],
            action: PatchAction::PutMap {
                key: "list".to_string(),
                value: (
                    Value::Object(ObjType::List),
                    ObjId::Id(1, doc.get_actor().clone(), 0),
                ),
                conflict: false,
            },
        },
        Patch {
            obj: ObjId::Id(1, doc.get_actor().clone(), 0),
            path: vec![(ROOT, Prop::Map("list".into()))],
            action: PatchAction::Insert { index: 0, values },
        },
    ];
    assert_eq!(patches, expected_patches);
}

#[test]
fn big_list() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let list_id = tx.put_object(&ROOT, "list", ObjType::List).unwrap();
    tx.commit();

    let change1 = doc.get_last_local_change().unwrap().clone();
    let mut tx = doc.transaction();

    const N: usize = B;
    for i in 0..=N {
        tx.insert(&list_id, i, ScalarValue::Null).unwrap();
    }
    for i in 0..=N {
        tx.put_object(&list_id, i, ObjType::Map).unwrap();
    }
    tx.commit();

    let change2 = doc.get_last_local_change().unwrap().clone();
    let mut new_doc = Automerge::new();
    let mut patch_log = PatchLog::active();
    new_doc
        .apply_changes_log_patches(vec![change1], &mut patch_log)
        .unwrap();
    new_doc
        .apply_changes_log_patches(vec![change2], &mut patch_log)
        .unwrap();

    let patches = new_doc.make_patches(&mut patch_log);
    println!("PATCH = {:?}", patches.last());
    let matches = match &patches.last().unwrap().action {
        PatchAction::PutSeq { index: N, .. } => true,
        PatchAction::Insert { index: 0, values } if values.len() == N + 1 => true,
        _ => false,
    };
    assert!(matches);
}

#[test]
fn marks() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();

    let text_id = tx.put_object(&ROOT, "text", ObjType::Text).unwrap();

    tx.splice_text(&text_id, 0, 0, "hello world").unwrap();

    let mark = Mark::new("bold".to_string(), true, 0, "hello".len());
    tx.mark(&text_id, mark, ExpandMark::Both).unwrap();

    // add " cool" (it will be bold because ExpandMark::Both)
    tx.splice_text(&text_id, "hello".len(), 0, " cool").unwrap();

    // unbold "hello"
    tx.unmark(&text_id, "bold", 0, "hello".len(), ExpandMark::Before)
        .unwrap();

    // insert "why " before hello.
    tx.splice_text(&text_id, 0, 0, "why ").unwrap();

    let marks = tx.marks(&text_id).unwrap();

    assert_eq!(marks[0].start, 9);
    assert_eq!(marks[0].end, 14);
    assert_eq!(marks[0].name(), "bold");
    assert_eq!(marks[0].value(), &ScalarValue::from(true));
}

#[test]
fn can_transaction_at() -> Result<(), AutomergeError> {
    let mut doc1 = Automerge::new();
    let mut tx = doc1.transaction();
    let txt = tx.put_object(&ROOT, "text", ObjType::Text).unwrap();
    tx.put(&ROOT, "size", 100).unwrap();
    tx.splice_text(&txt, 0, 0, "aaabbbccc")?;
    tx.commit();
    let heads1 = doc1.get_heads();
    let mut tx = doc1.transaction();
    assert_eq!(tx.text(&txt).unwrap(), "aaabbbccc");
    assert_eq!(tx.get(&ROOT, "size").unwrap().unwrap().0, Value::int(100));
    tx.splice_text(&txt, 3, 3, "QQQ")?;
    tx.put(&ROOT, "size", 200)?;
    assert_eq!(tx.text(&txt).unwrap(), "aaaQQQccc");
    assert_eq!(tx.get(&ROOT, "size").unwrap().unwrap().0, Value::int(200));
    tx.commit();

    let mut tx = doc1.transaction_at(PatchLog::null(), &heads1)?;
    assert_eq!(tx.text(&txt).unwrap(), "aaabbbccc");
    assert_eq!(tx.get(&ROOT, "size").unwrap().unwrap().0, Value::int(100));
    tx.splice_text(&txt, 3, 3, "ZZZ")?;
    tx.put(&ROOT, "size", 300)?;
    assert_eq!(tx.text(&txt).unwrap(), "aaaZZZccc");
    assert_eq!(tx.get(&ROOT, "size").unwrap().unwrap().0, Value::int(300));
    tx.commit();
    assert_eq!(doc1.text(&txt).unwrap(), "aaaZZZQQQccc");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(300));

    let mut tx = doc1.transaction_at(PatchLog::null(), &heads1)?;
    assert_eq!(tx.text(&txt).unwrap(), "aaabbbccc");
    assert_eq!(tx.get(&ROOT, "size").unwrap().unwrap().0, Value::int(100));
    tx.splice_text(&txt, 3, 3, "TTT")?;
    tx.put(&ROOT, "size", 400)?;
    assert_eq!(tx.text(&txt).unwrap(), "aaaTTTccc");
    assert_eq!(tx.get(&ROOT, "size").unwrap().unwrap().0, Value::int(400));
    tx.commit();
    assert_eq!(doc1.text(&txt).unwrap(), "aaaTTTZZZQQQccc");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(400));
    Ok(())
}

#[test]
fn can_isolate() -> Result<(), AutomergeError> {
    let mut doc1 = AutoCommit::new();
    let txt = doc1.put_object(&ROOT, "text", ObjType::Text).unwrap();
    doc1.put(&ROOT, "size", 100).unwrap();
    doc1.splice_text(&txt, 0, 0, "aaabbbccc")?;
    let heads1 = doc1.get_heads();
    doc1.put(&ROOT, "size", 150)?;

    doc1.isolate(&heads1);

    let mut doc2 = doc1.fork();
    doc2.put(&ROOT, "other", 999)?;
    doc2.splice_text(&txt, 9, 0, "111")?;

    assert_eq!(doc1.text(&txt).unwrap(), "aaabbbccc");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(100));
    doc1.splice_text(&txt, 3, 3, "QQQ")?;
    println!("---- A ");
    doc1.put(&ROOT, "size", 200)?;
    println!("---- N ");
    assert_eq!(doc1.text(&txt).unwrap(), "aaaQQQccc");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(200));

    let heads2 = doc1.get_heads();
    assert_eq!(doc1.text(&txt).unwrap(), "aaaQQQccc");

    doc1.merge(&mut doc2)?;
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(200));
    assert_eq!(doc1.get(&ROOT, "other").unwrap(), None);

    doc1.isolate(&heads1);

    assert_ne!(heads1, heads2);

    assert_eq!(doc1.text(&txt).unwrap(), "aaabbbccc");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(100));
    doc1.splice_text(&txt, 3, 3, "ZZZ")?;
    doc1.put(&ROOT, "size", 300)?;
    assert_eq!(doc1.text(&txt).unwrap(), "aaaZZZccc");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(300));

    let _heads3 = doc1.get_heads(); // commit
    assert_eq!(doc1.text(&txt).unwrap(), "aaaZZZccc");

    doc1.integrate();
    assert_eq!(doc1.text(&txt).unwrap(), "aaaZZZQQQccc111");
    assert_eq!(
        doc1.get(&ROOT, "other").unwrap().unwrap().0,
        Value::int(999)
    );

    doc1.isolate(&heads1);

    assert_eq!(doc1.text(&txt).unwrap(), "aaabbbccc");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(100));
    doc1.splice_text(&txt, 3, 3, "TTT")?;
    doc1.put(&ROOT, "size", 400)?;
    assert_eq!(doc1.text(&txt).unwrap(), "aaaTTTccc");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(400));

    let _heads4 = doc1.get_heads(); // commit
    assert_eq!(doc1.text(&txt).unwrap(), "aaaTTTccc");
    doc1.integrate();

    assert_eq!(doc1.text(&txt).unwrap(), "aaaTTTZZZQQQccc111");
    assert_eq!(doc1.get(&ROOT, "size").unwrap().unwrap().0, Value::int(400));
    Ok(())
}

// Regression test for issue #1270:
// When fork() + isolate() is used with a new actor ID that is lexicographically
// smaller than the existing actor, the diff_incremental patches contain stale
// actor indices, causing incorrect patches (e.g. duplicate splices).
#[test]
fn isolate_diff_incremental_patches_are_correct() -> Result<(), AutomergeError> {
    let actor1 = ActorId::from(&b"2222"[..]);
    let mut doc1 = AutoCommit::new().with_actor(actor1)?;
    let txt = doc1.put_object(&ROOT, "text", ObjType::Text)?;
    let heads = doc1.get_heads();
    doc1.splice_text(&txt, 0, 0, "def")?;

    let actor2 = ActorId::from(&b"1111"[..]);
    let mut doc2 = doc1.fork().with_actor(actor2)?;

    // Activate patch log — this is what the JS binding does after clone()
    doc2.update_diff_cursor();

    doc2.isolate(&heads);
    doc2.splice_text(&txt, 0, 0, "abc")?;
    doc2.integrate();

    let patches = doc2.diff_incremental();

    // Apply patches to "def" (the state at the diff cursor) — should give "abcdef"
    let mut text = String::from("def");
    for patch in &patches {
        match &patch.action {
            PatchAction::SpliceText { index, value, .. } => {
                let s = value.make_string();
                text.replace_range(*index..*index, &s);
            }
            PatchAction::DeleteSeq { index, length } => {
                text.replace_range(*index..(*index + *length), "");
            }
            _ => {}
        }
    }

    assert_eq!(
        text, "abcdef",
        "Applying diff_incremental patches to 'def' should give 'abcdef', got '{}'",
        text
    );
    Ok(())
}

#[test]
fn inserting_text_near_deleted_marks() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let text_id = tx.put_object(&ROOT, "text", ObjType::Text).unwrap();
    tx.splice_text(&text_id, 0, 0, "hello world").unwrap();
    let mark = Mark::new("bold".to_string(), true, 2, 8);
    tx.mark(&text_id, mark, ExpandMark::After).unwrap();
    let mark = Mark::new("link".to_string(), true, 3, 6);
    tx.mark(&text_id, mark, ExpandMark::None).unwrap();

    tx.splice_text(&text_id, 1, 10, "").unwrap(); // 'h'
    dbg!(tx.text(&text_id).unwrap(), tx.marks(&text_id).unwrap());
    tx.splice_text(&text_id, 0, 0, "a").unwrap(); // 'ah'
    dbg!(tx.text(&text_id).unwrap(), tx.marks(&text_id).unwrap());
    tx.splice_text(&text_id, 2, 0, "a").unwrap(); // 'ah<bold>a</bold>'
    dbg!(tx.text(&text_id).unwrap(), tx.marks(&text_id).unwrap());
}

#[test]
fn test_load_incremental_partial_load() {
    let mut doc = Automerge::new();

    let mut tx = doc.transaction();
    tx.put(&ROOT, "a", 1).unwrap();
    tx.commit();

    let start_heads = doc.get_heads();
    let mut tx = doc.transaction();
    tx.put(&ROOT, "b", 2).unwrap();
    tx.commit();

    let changes = doc.get_changes(&start_heads);

    let encoded = changes.into_iter().fold(Vec::new(), |mut acc, mut change| {
        acc.extend_from_slice(change.bytes().as_ref());
        acc
    });

    let mut doc2 = Automerge::new();
    doc2.load_incremental(&encoded).unwrap();
}

#[test]
fn test_get_change_meta() {
    let mut doc = Automerge::new();

    let mut tx = doc.transaction();
    tx.put(&ROOT, "a", 1).unwrap();
    tx.commit();

    let start_heads = doc.get_heads();
    let mut tx = doc.transaction();
    tx.put(&ROOT, "b", 2).unwrap();
    tx.commit();

    let changes = doc.get_changes_meta(&start_heads);

    assert_eq!(changes.len(), 1);
    assert_eq!(*changes[0].actor, *doc.get_actor());
    assert_eq!(changes[0].seq, 2);
}

#[test]
fn get_marks_at_heads() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    let text_id = tx.put_object(&ROOT, "text", ObjType::Text).unwrap();
    tx.splice_text(&text_id, 0, 0, "hello world").unwrap();
    let mark = Mark::new("bold".to_string(), true, 0, 10);
    tx.mark(&text_id, mark, ExpandMark::After).unwrap();
    tx.commit();

    let heads = doc.get_heads();

    let mut tx = doc.transaction();
    tx.mark(
        &text_id,
        Mark::new("bold".to_string(), ScalarValue::Null, 0, 10),
        ExpandMark::None,
    )
    .unwrap();
    let mark_map = tx
        .get_marks(&text_id, 1, Some(ViewPoint::from(&heads)))
        .unwrap();
    assert_eq!(mark_map.len(), 1);
    let (mark_name, mark_value) = mark_map.iter().next().unwrap();
    assert_eq!(mark_name, "bold");
    assert_eq!(mark_value, &ScalarValue::Boolean(true));

    tx.commit();

    let mark_map = doc
        .get_marks(&text_id, 1, Some(ViewPoint::from(&heads)))
        .unwrap();
    assert_eq!(mark_map.len(), 1);
    let (mark_name, mark_value) = mark_map.iter().next().unwrap();
    assert_eq!(mark_name, "bold");
    assert_eq!(mark_value, &ScalarValue::Boolean(true));
}

/*
#[test]
fn conflicting_unicode_text_with_different_widths() -> Result<(), AutomergeError> {
    let mut doc1 = AutoCommit::new();
    let txt = doc1.put_object(&ROOT, "text", ObjType::Text).unwrap();
    doc1.splice_text(&txt, 0, 0, "abc")?;

    let mut doc2 = doc1.fork();

    doc1.put(&txt, 1, "B")?;
    doc2.put(&txt, 1, "🐻")?;

    assert_eq!(doc1.length(&txt), 3);
    assert_eq!(doc2.length(&txt), 4);

    doc1.merge(&mut doc2)?;
    doc2.merge(&mut doc1)?;

    let length = doc1.length(&txt);
    let last_value = doc1.get(&txt, length - 1)?;
    for n in 0..length {
        assert_eq!(doc1.get(&txt, n), doc2.get(&txt, n));
    }
    assert_eq!(last_value.unwrap().0, Value::from("c"));

    println!("list.len() == {:?}", length);
    assert_eq!(doc1.length(&txt), doc2.length(&txt));
    Ok(())
}
*/

#[test]
fn rollback_with_no_ops() {
    let mut doc = Automerge::new();

    doc.transact::<_, _, AutomergeError>(|tx| {
        tx.put(ROOT, "a", 1)?;
        Ok::<_, AutomergeError>(())
    })
    .unwrap();

    let mut doc2 = doc.fork();

    let tx = doc2.transaction();
    tx.commit();

    let mut doc3 = doc.fork();
    doc3.transact::<_, _, AutomergeError>(|tx| {
        tx.put(ROOT, "b", 2)?;
        Ok::<_, AutomergeError>(())
    })
    .unwrap();

    doc2.merge(&mut doc3).unwrap();

    let tx = doc2.transaction();
    tx.rollback();
}

#[test]
fn rollback_with_several_actors() {
    let mut doc1 = AutoCommit::new()
        .with_actor("aaaaaa".try_into().unwrap())
        .unwrap();
    let text = doc1.put_object(&ROOT, "text", ObjType::Text).unwrap();
    doc1.splice_text(&text, 0, 0, "the sly fox jumped over the lazy dog")
        .unwrap();
    let map_a = doc1.put_object(&ROOT, "map_a", ObjType::Map).unwrap();
    doc1.put(&map_a, "key1", "value1a").unwrap();
    doc1.put(&map_a, "key2", "value2a").unwrap();

    let mut doc2 = doc1
        .fork()
        .with_actor("cccccc".try_into().unwrap())
        .unwrap();
    doc2.splice_text(&text, 8, 3, "monkey").unwrap();
    doc2.splice_text(&text, 36, 3, "pig").unwrap();
    let map_c = doc2.put_object(&ROOT, "map_c", ObjType::Map).unwrap();
    doc2.put(&map_a, "key2", "value2c").unwrap();
    doc2.put(&map_a, "key3", "value3c").unwrap();
    doc2.put(&map_c, "key1", "value").unwrap();

    let mut doc3 = doc2
        .fork()
        .with_actor("bbbbbb".try_into().unwrap())
        .unwrap();
    doc3.splice_text(&text, 8, 5, "zebra").unwrap();
    let map_b = doc3.put_object(&ROOT, "map_b", ObjType::Map).unwrap();
    doc3.put(&map_a, "key1", "value3b").unwrap();
    doc3.put(&map_a, "key3", "value3b").unwrap();
    doc3.put(&map_b, "key1", "value").unwrap();
    doc3.rollback();

    assert_eq!(doc3.save(), doc2.save());
}

#[test]
fn save_with_ops_which_reference_actors_only_via_delete() {
    let mut doc = Automerge::new();

    doc.transact::<_, _, AutomergeError>(|tx| {
        tx.put(ROOT, "a", 1)?;
        Ok::<_, AutomergeError>(())
    })
    .unwrap();

    let mut forked = doc.fork();
    forked
        .transact::<_, _, AutomergeError>(|tx| {
            tx.delete(ROOT, "a")?;
            Ok::<_, AutomergeError>(())
        })
        .unwrap();

    doc.merge(&mut forked).unwrap();

    // `doc` now contains a delete op which uses the actor of the fork. Delete
    // ops don't exist explicitly in the document ops, they are referenced in
    // the "successors" of the encoded ops. This means that when we're encoding
    // actor IDs into the document we need to check that any actor IDs which
    // are referenced in the `successors` of an op are encoded as well.

    let saved = doc.save();
    // This will panic if we failed to encode the referenced actor ID
    let _ = Automerge::load(&saved).unwrap();
}

#[test]
fn save_with_empty_commits() {
    let mut doc = Automerge::new();

    doc.transact::<_, _, AutomergeError>(|tx| {
        tx.put(ROOT, "a", 1)?;
        Ok::<_, AutomergeError>(())
    })
    .unwrap();

    let mut forked = doc.fork();
    forked.empty_commit(CommitOptions::default());

    doc.merge(&mut forked).unwrap();

    let saved = doc.save();
    // This will panic if we failed to encode the referenced actor ID
    let _ = Automerge::load(&saved).unwrap();
}

#[test]
fn large_patches_in_lists_are_correct() {
    // Reproduces a bug caused by an incorrect use of ListEncoding in Automerge::live_obj_paths.
    // This is a function which precalculates the path of every visible object in the document.
    // The problem was that when calculating the index into a sequence it was using
    // ListEncoding::List to determine the index, which meant that when a string was inserted into
    // a list then the index of elements following the list was based on the number of elements in
    // the string, when it should just increase the index by one for the whole string.
    //
    // This bug was a little tricky to track down because it was only triggered by an optimization
    // which kicks in when there are > 100 patches to render.

    let mut doc = Automerge::new();
    let heads_before = doc.get_heads();
    let list = doc
        .transact::<_, _, AutomergeError>(|tx| {
            let list = tx.put_object(ROOT, "list", ObjType::List)?;
            // This should just count as one
            tx.insert(&list, 0, "123456")?;
            for i in 1..501 {
                let inner = tx.insert_object(&list, i, ObjType::Map)?;
                tx.put(&inner, "a", i as i64)?;
            }
            Ok(list)
        })
        .unwrap()
        .result;
    let heads_after = doc.get_heads();
    let patches = doc.diff(&heads_before, &heads_after);
    let final_patch = patches.last().unwrap();
    assert_eq!(
        final_patch.path,
        vec![
            (ROOT, Prop::Map("list".into())),
            (list, Prop::Seq(500)) // In the buggy code this was incorrectly coming out as 505 due to
                                   // the counting of "123456" as 6 elements rather than 1
        ]
    );
    let PatchAction::PutMap { .. } = &final_patch.action else {
        panic!("Expected PutMap, got {:?}", final_patch.action);
    };
}

#[test]
fn diff_should_reverse_deletion_of_object_in_list_correctly() {
    let mut doc = AutoCommit::new();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, "a").unwrap();
    let text = doc
        .insert_object(&list, 1, automerge::ObjType::Text)
        .unwrap();
    doc.splice_text(&text, 0, 0, "b").unwrap();
    doc.insert(&list, 2, "c").unwrap();

    let heads_before = doc.get_heads();
    doc.delete(&list, 1).unwrap();
    let heads_after = doc.get_heads();

    doc.update_diff_cursor();
    let patches = doc.diff(&heads_after, &heads_before);

    assert_eq!(patches.len(), 2);
    let patch = patches[0].clone();
    let PatchAction::Insert { index, values } = &patch.action else {
        panic!("Expected Insert, got {:?}", patch.action);
    };
    assert_eq!(*index, 1);
    assert_eq!(values.len(), 1);
    let (value, _, _) = values.into_iter().next().unwrap();
    assert_eq!(value, &Value::Object(ObjType::Text));

    let patch = patches[1].clone();
    let PatchAction::SpliceText { index, value, .. } = patch.action else {
        panic!("Expected SpliceText, got {:?}", patch.action);
    };
    assert_eq!(index, 0);
    assert_eq!(value.make_string(), "b");
}

#[test]
fn diff_should_reverse_deletion_of_object_in_map_correctly() {
    let mut doc = AutoCommit::new();

    let map = doc.put_object(ROOT, "map", ObjType::Map).unwrap();
    doc.put_object(&map, "text", ObjType::Text).unwrap();

    doc.put(&map, "a", "a").unwrap();
    let text = doc.put_object(&map, "b", automerge::ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "b").unwrap();
    doc.put(&map, "c", "c").unwrap();

    let heads_before = doc.get_heads();
    doc.delete(&map, "b").unwrap();
    let heads_after = doc.get_heads();

    doc.update_diff_cursor();
    let patches = doc.diff(&heads_after, &heads_before);

    assert_eq!(patches.len(), 2);
    let patch = patches[0].clone();
    let PatchAction::PutMap { key, value, .. } = &patch.action else {
        panic!("Expected putmap, got {:?}", patch.action);
    };
    assert_eq!(key, "b");
    assert_eq!(value.0, Value::Object(ObjType::Text));

    let patch = patches[1].clone();
    let PatchAction::SpliceText { index, value, .. } = patch.action else {
        panic!("Expected SpliceText, got {:?}", patch.action);
    };
    assert_eq!(index, 0);
    assert_eq!(value.make_string(), "b");
}

#[test]
fn diff_should_reverse_deletion_of_block_in_text_correctly() {
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "a").unwrap();
    let block = doc.split_block(&text, 1).unwrap();
    doc.splice_text(&text, 2, 0, "b").unwrap();
    doc.put(&block, "key", "value").unwrap();

    let heads_before = doc.get_heads();
    doc.delete(&text, 1).unwrap();
    let heads_after = doc.get_heads();

    doc.update_diff_cursor();
    let patches = doc.diff(&heads_after, &heads_before);

    assert_eq!(patches.len(), 2);
    let patch = patches[0].clone();
    let PatchAction::Insert { index, values } = &patch.action else {
        panic!("Expected Insert, got {:?}", patch.action);
    };
    assert_eq!(*index, 1);
    assert_eq!(values.len(), 1);
    let (value, _, _) = values.into_iter().next().unwrap();
    assert_eq!(value, &Value::Object(ObjType::Map));

    let patch = patches[1].clone();
    let PatchAction::PutMap { key, value, .. } = patch.action else {
        panic!("Expected PutMap, got {:?}", patch.action);
    };
    assert_eq!(key, "key");
    let Value::Scalar(s) = value.0 else {
        panic!("Expected Scalar, got {:?}", value.0);
    };
    assert_eq!(s.as_ref(), &ScalarValue::Str("value".into()));
}

#[test]
fn missing_actors_when_docs_are_forked() {
    // Reproduces https://github.com/automerge/automerge/issues/897
    //
    // The problem was a result of these things interacting:
    //
    // 1. When we create a transaction we add the actor ID of the document
    //    creating the transaction to the IndexedCache of actor IDs that
    //    document stores
    // 2. When we fork a document we copy the IndexedCache from the source
    //    document to the forked document
    // 3. When we save a document we must encode all the actor IDs in the saved
    //    document in lexicographic order. To do this we first enumerate all
    //    the actor IDs in the change graph and then encode this in the
    //    document
    // 4. We assume that the IndexedCache of actor IDs on the document only
    //    contains actor IDs which are in the change graph
    //
    // What can happen is that we create a new actor ID somehow (by forking or
    // loading). Then we create a transaction with the new actor ID but never
    // actually make any changes. Then, we create another actor ID in the
    // same document - by forking it typically. This means that this last
    // document has an IndexedCache with an actor ID in it which will never
    // be saved to the document, but which is followed by an actor ID which
    // will be saved. This in turn means that the indexes we save to the
    // document are off by one and so we get load errors.
    //
    // The solution was to create the lookup table from actor index to actor
    // ID directly from the actor IDs in the change graph rather than from the
    // IndexedCache.
    let actor0 = ActorId::from(&[0]);
    let actor1 = ActorId::from(&[1]);
    let actor2 = ActorId::from(&[2]);

    let mut doc0 = AutoCommit::new().with_actor(actor0).unwrap();
    doc0.put(ROOT, "a", 1).unwrap();

    // swap these actors and no error occurs
    let mut doc1 = doc0.fork().with_actor(actor2).unwrap();
    let mut doc2 = doc0.fork().with_actor(actor1).unwrap();

    doc1.put(ROOT, "b", 2).unwrap();
    doc2.merge(&mut doc1).unwrap();

    let s1 = doc2.save();

    // This call creates a transaction which doesn't do anything (because the
    // "c" key doesn't exist) and so the actor ID (actor1) gets added to the
    // IndexedCache of doc2
    doc2.delete(ROOT, "c").unwrap();

    // error occurs here
    let s2 = doc2.save_and_verify().unwrap();

    assert_eq!(s1, s2);
}

#[test]
fn allows_empty_keys_in_mappings() {
    let mut doc = AutoCommit::new();
    doc.put(&automerge::ROOT, "", 1).unwrap();
    assert_doc!(
        &doc,
        map! {
            "" => { 1 },
        }
    );
}

#[test]
fn has_our_changes() {
    let mut left = AutoCommit::new();
    left.put(&automerge::ROOT, "a", 1).unwrap();

    let mut right = AutoCommit::new();
    right.put(&automerge::ROOT, "b", 2).unwrap();

    let mut left_to_right = automerge::sync::State::new();
    let mut right_to_left = automerge::sync::State::new();

    assert!(!left.has_our_changes(&left_to_right));
    assert!(!right.has_our_changes(&right_to_left));

    while !left.has_our_changes(&left_to_right) || !right.has_our_changes(&right_to_left) {
        let mut quiet = true;
        if let Some(msg) = left
            .sync()
            .unwrap()
            .generate_sync_message(&mut left_to_right)
        {
            quiet = false;
            right
                .sync()
                .unwrap()
                .receive_sync_message(&mut right_to_left, msg)
                .unwrap();
        }
        if let Some(msg) = right
            .sync()
            .unwrap()
            .generate_sync_message(&mut right_to_left)
        {
            quiet = false;
            left.sync()
                .unwrap()
                .receive_sync_message(&mut left_to_right, msg)
                .unwrap();
        }
        if quiet {
            panic!("no messages sent but the sync state says we're not in sync");
        }
    }
    assert!(right.has_our_changes(&right_to_left));
}

#[test]
fn stats_smoke_test() {
    let mut doc = AutoCommit::new();
    doc.put(&automerge::ROOT, "a", 1).unwrap();
    doc.commit();
    doc.put(&automerge::ROOT, "b", 2).unwrap();
    doc.commit();
    let stats = doc.stats();
    assert_eq!(stats.num_changes, 2);
    assert_eq!(stats.num_ops, 2);
}

#[test]
fn invalid_index() {
    let mut doc = AutoCommit::new();
    let obj = doc
        .put_object(&automerge::ROOT, "a", ObjType::List)
        .unwrap();
    doc.insert(&obj, 0, 1).unwrap();
    doc.put(&obj, 0, 2).unwrap();
    assert_eq!(doc.get(&obj, 0).unwrap().unwrap().0, 2.into());
    assert_eq!(doc.insert(&obj, 2, 1), Err(AutomergeError::InvalidIndex(2)));
    assert_eq!(doc.put(&obj, 2, 2), Err(AutomergeError::InvalidIndex(2)));
    assert_eq!(
        doc.insert(&obj, 100, 1),
        Err(AutomergeError::InvalidIndex(100))
    );
    assert_eq!(
        doc.put(&obj, 100, 2),
        Err(AutomergeError::InvalidIndex(100))
    );
}

#[test]
fn zero_length_data() {
    let mut doc = AutoCommit::new();
    doc.put(&ROOT, "string", "").unwrap();
    doc.put(&ROOT, "bytes", vec![]).unwrap();
    doc.commit();
    assert_eq!(
        doc.get(&ROOT, "string").unwrap().unwrap().0,
        Value::from("")
    );
    assert_eq!(
        doc.get(&ROOT, "bytes").unwrap().unwrap().0,
        Value::from(vec![])
    );
}

#[test]
fn make_sure_load_incremental_doesnt_skip_a_load_with_a_common_head() {
    let mut doc1 = AutoCommit::new();
    doc1.put(&ROOT, "string", "hello").unwrap();
    let mut doc2 = doc1.fork();
    let mut doc3 = doc1.fork();

    assert!(doc1.get_heads().len() == 1);

    doc1.put(&ROOT, "concurrent1", "123").unwrap();
    assert!(doc1.get_heads().len() == 1);
    let hash_b = doc1.get_heads()[0];

    doc3.load_incremental(&doc1.save()).unwrap();
    assert!(doc3.get_heads().len() == 1);
    let hash_c = doc3.get_heads()[0];

    assert_eq!(hash_b, hash_c);

    doc2.put(&ROOT, "concurrent2", "abc").unwrap();
    assert!(doc2.get_heads().len() == 1);
    let hash_d = doc2.get_heads()[0];

    doc2.merge(&mut doc1).unwrap();
    let heads = doc2.get_heads();

    assert!(heads.len() == 2);
    assert!(heads.contains(&hash_d));
    assert!(heads.contains(&hash_b));

    doc3.load_incremental(&doc2.save()).unwrap();

    assert!(doc3.get_heads() == doc2.get_heads());
}

#[test]
fn test_get_last_local_change_generation() {
    let mut doc = AutoCommit::new();
    let text = doc.put_object(&ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "hello world").unwrap();
    confirm_last_change(&mut doc);
    doc.splice_text(&text, 5, 1, "X").unwrap();
    confirm_last_change(&mut doc);
    doc.splice_text(&text, 6, 1, "").unwrap();
    confirm_last_change(&mut doc);
    doc.splice_text(&text, 0, 0, "ten thousand and five hundred")
        .unwrap();
    confirm_last_change(&mut doc);
}

fn confirm_last_change(doc: &mut AutoCommit) {
    let heads = doc.get_heads();
    let change = doc.get_last_local_change().unwrap();
    assert_eq!(vec![change.hash()], heads);
}

#[test]
fn test_overwriting_a_conflict() {
    let mut doc1 = AutoCommit::new();
    let mut doc2 = doc1.fork();

    // put the same values
    doc1.put(&ROOT, "key", "value").unwrap();
    doc2.put(&ROOT, "key", "value").unwrap();
    doc1.merge(&mut doc2).unwrap();
    doc2.merge(&mut doc1).unwrap();

    assert_eq!(doc1.get_all(&ROOT, "key").unwrap().len(), 2);
    assert_eq!(doc2.get_all(&ROOT, "key").unwrap().len(), 2);

    doc1.put(&ROOT, "key", "value").unwrap();
    doc2.put(&ROOT, "key", "value").unwrap();
    doc1.merge(&mut doc2).unwrap();
    doc2.merge(&mut doc1).unwrap();

    assert_eq!(doc1.get_all(&ROOT, "key").unwrap().len(), 1);
    assert_eq!(doc2.get_all(&ROOT, "key").unwrap().len(), 1);
}

#[test]
fn get_changes_with_hash_of_empty_change_produces_correct_result() {
    // This test reproduces an issue where if you create an empty change, then
    // call Automerge::get_changes(&[hash_of_empty_change]) the result would
    // include the hash of the change just created but it should be empty. The
    // reason this happend was that `get_changes` works by walking the change
    // graph and combining all the (actor, seq) pairs to form a vector clock
    // which represents the ancestors which should be filtered out. The logic
    // which performed this walking combined clocks by comparing the `max_op` of
    // two changes, but in the case of an empty change the `max_op` didn't
    // change and this meant that the clock was not updated with the sequence
    // number of the empty change. This meant that the clock did not include the
    // empty change seq and so the empty change was not filtered out.
    let mut doc = AutoCommit::new();
    let head = doc.empty_change(CommitOptions::default());
    let changes = doc.get_changes(&[head]);
    assert!(changes.is_empty());
}

#[test]
fn reproduce_clock_cache_bug() {
    // This test exercises an issue with clock caching. The problem manifested
    // as two documents which have common history returning different results
    // for `Automerge::get_changes(&common_heads)` where `common_heads` is a
    // set of change hashes which are in both documents.
    // `Automerge::get_changes(&heads)` returns everything in a document which
    // is _not_ an ancestor of the heads specified. In two documents which
    // contain `heads`, `get_changes(&heads)` should therefore return the same
    // thing.
    //
    // In order to compute the ancestors of the common heads, automerge converts
    // the heads to a vector clock. Every commit in an Automerge document has an
    // (actor ID, sequence number) pair (a lamport timestamp) which identifies
    // the commit. We can walk the commit graph accumulating these pairs to form
    // a vector clock. This vector clock can then be used to determine if any
    // given commit is an ancestor of the given heads.
    //
    // E.g. imagine this graph where I denote the lamport timestamp as (actor
    // ID, sequence number):
    //
    //                       * (a, 1)
    //                       |
    //                       * (a, 2)
    //                     /   \
    //                    /      \
    //                   * (b, 1) * (c, 1)
    //                    \      /
    //                     \   /
    //                       * (d, 1)
    //
    // Then say we have the heads for (b, 1), we can walk from (b,1) to the root
    // and we will end up with a vector clock of [(a, 2), (b, 1)]. We can then
    // use this vector clock to determine that (b,1) is an ancestor of (a,1)
    // because the clock for (b,1) contains (a,2), which is greater than (a,1)
    //
    // Creating these clocks for large documents is expensive, so we cache
    // clocks for every 16 commits in the document. The problem this test
    // exposes is that the logic for the clock caching was incorrect. When
    // walking the graph, the cache logic could accidentally omit some
    // commits from the cached clock.
    //
    // The caching logic was expressed by starting with the end node and then
    // walking backwards in a depth first search until the cache limit is
    // reached, it looked something like this:
    //
    // let limit = CACHE_STEP * 2
    // let clock = new_clock()
    // let to_visit = [start node]
    // let visited = []
    // while let Some(node) = to_visit.pop() {
    //     // Process node
    //     if let Some(cached) = get_cache(node) {
    //         merge(cached, clock)
    //     } else if visited.len() <= limit {
    //         to_visit.extend(parents_of(node))
    //     } else {
    //         break;
    //     }
    // }
    //
    // The logic would then restart from the remaining nodes in the to_visit queue.
    //
    // The bug is that in some scenarios we would not add the parents of the
    // node which causes us to reach the cache limit to the to_visit queue.
    //
    // The easiest way to observe this bug is to create a document where there
    // is a commit which has a large number of parents (i.e. a merge commit
    // from many branches). E.g imagine a document like this:
    //
    //                     A
    //                     |
    //         .--.--.--.--.--.--.--.--.
    //         B  C  D  E  F  G  H  I  J
    //         |  |  |  |  |  |  |  |  |
    //         K  L  M  N  O  P  Q  R  S
    //         '--'--'--'--'--'--'--'--'
    //                    |
    //                    T
    //                    |
    //                    U
    //
    // Now, let's say our CACHE_STEP is 3. Then every third change which is
    // applied is cached. U is the 21st change and so it will be cached. The
    // cache logic will now step backwards through the graph until 6 (CACHE_STEP
    // * 2) nodes have been visited, and then it will stop. In this case that
    // would mean that we add T to the list of nodes to visit, then pop it and
    // process it, adding all of T's parents to the list of nodes to visit.
    // Then we continue processing until we reach O so the final order is
    // T, K, L, M, N, O. Here's where the bug is, the cache logic now returns
    // and says "now keep going with the rest of the to_visit list", but it
    // didn't add the parents of O to the list and so F never gets processed.
    //
    // This is only a problem if F is a commit with a different actor ID then
    // O, otherwise the (actor_id, seq) if O covers F.
    //
    // So, to reproduce this error, we create a lot of branches, and on each
    // branch make a lot of commits - each commit with a different actor.
    // Then we merge the branches together and observe that `get_changes(&heads)`
    // returns empty. If the caching logic is incorrect the heads will be
    // converted into a clock which doesn't cover commits like F and then
    // `get_changes(&heads)` will be non empty.

    let mut base = AutoCommit::new();

    // Add some number of initial commits
    for i in 0..100 {
        base.put(ROOT, format!("initial_commit_{}", i), true)
            .unwrap();
        base.commit();
    }

    const NUM_BRANCHES: usize = 20;
    const COMMITS_PER_BRANCH: usize = 2;

    let mut branches = (0..NUM_BRANCHES - 1)
        .map(|_| base.fork())
        .collect::<Vec<_>>();
    branches.push(base);

    for (branch_no, branch) in branches.iter_mut().enumerate() {
        for commit_no in 0..COMMITS_PER_BRANCH {
            branch
                .put(ROOT, format!("branch_{}-{}", branch_no, commit_no), true)
                .unwrap();
            branch.commit();
            // Make a new actor for the next commit
            *branch = branch.fork();
        }
    }

    let mut base = branches.pop().unwrap();

    for branch in &mut branches {
        base.merge(branch).unwrap();
    }

    // Create a bunch of commits after the merge to ensure a clock is cached
    // between the document heads and the branches
    for i in 0..100 {
        base.put(ROOT, format!("after-merge-{}", i), true).unwrap();
        base.commit();
    }
    let heads = base.get_heads();

    assert!(base.get_changes(&heads).is_empty());
}
#[test]
fn merge_panic_after_putting_value_equal_to_initial_value() {
    // Regression test for https://github.com/automerge/automerge/issues/1390
    //
    // Putting a value equal to the existing value is a no-op, so the transaction produces no ops
    // and the actor that was speculatively added when the transaction was opened is removed again
    // on commit. This used to leave the AutoCommit's internal patch log with an actor that the
    // document no longer had, causing a panic (later a `PatchLogMismatch`) on the next merge.
    let mut base = AutoCommit::new()
        .with_actor(ActorId::from(b"base".as_slice()))
        .unwrap();
    base.put(ROOT, "a", 1i64).unwrap();

    let mut left = base
        .fork()
        .with_actor(ActorId::from(b"left".as_slice()))
        .unwrap();
    let mut right = base
        .fork()
        .with_actor(ActorId::from(b"right".as_slice()))
        .unwrap();

    // Equal to the initial value -> no-op
    left.put(ROOT, "a", 1i64).unwrap();
    right.put(ROOT, "a", 0i64).unwrap();

    left.merge(&mut right).unwrap();

    // "right" wins the conflict (higher actor id), so "a" should be 0.
    assert_eq!(left.get(ROOT, "a").unwrap().unwrap().0, Value::int(0));

    // Diffing produces a consistent set of patches without panicking and the document state
    // matches a freshly loaded copy.
    left.diff_incremental();
    let reloaded = AutoCommit::load(&left.save()).unwrap();
    assert_eq!(reloaded.get(ROOT, "a").unwrap().unwrap().0, Value::int(0));
}

#[test]
fn merge_after_noop_then_real_put() {
    // A no-op transaction followed by a real transaction must leave the patch log's actor list
    // consistent with the document so that a subsequent merge does not error.
    // Related to https://github.com/automerge/automerge/issues/1390
    let mut base = AutoCommit::new()
        .with_actor(ActorId::from(b"base".as_slice()))
        .unwrap();
    base.put(ROOT, "a", 1i64).unwrap();

    let mut left = base
        .fork()
        .with_actor(ActorId::from(b"left".as_slice()))
        .unwrap();
    let mut right = base
        .fork()
        .with_actor(ActorId::from(b"right".as_slice()))
        .unwrap();

    // No-op (equal value) then a real change in a separate commit on the same actor.
    left.put(ROOT, "a", 1i64).unwrap();
    left.commit();
    left.put(ROOT, "b", "hello").unwrap();
    left.commit();

    right.put(ROOT, "a", 0i64).unwrap();

    left.merge(&mut right).unwrap();
    left.diff_incremental();

    assert_eq!(left.get(ROOT, "a").unwrap().unwrap().0, Value::int(0));
    assert_eq!(left.get(ROOT, "b").unwrap().unwrap().0, Value::str("hello"));
}

#[test]
fn authorship() {
    let author1 = Author::from(vec![1, 1, 1]);
    let author2 = Author::from(vec![2, 2, 2]);
    let mut doc1 = AutoCommit::new();
    doc1.put(ROOT, "key", "value1").unwrap();
    let change = doc1.get_last_local_change().unwrap();
    assert_eq!(change.seq(), 1);
    assert_eq!(change.author(), None);
    assert!(change.extra_bytes().is_empty());

    let mut doc2 = doc1.fork();

    doc1 = doc1.fork_with_author(Some(author1.clone())).unwrap();
    doc2 = doc2.fork_with_author(Some(author2.clone())).unwrap();

    doc1.put(ROOT, "key", "value2").unwrap();
    let change = doc1.get_last_local_change().unwrap();
    assert_eq!(change.seq(), 1);
    assert_eq!(change.author(), Some(author1.clone()));
    assert_eq!(change.extra_bytes(), &[1, 3, 1, 1, 1]);

    doc1.put(ROOT, "key", "value3").unwrap();
    let change = doc1.get_last_local_change().unwrap();
    assert_eq!(change.seq(), 2);
    assert_eq!(change.author(), None);
    assert!(change.extra_bytes().is_empty());

    doc2.put(ROOT, "key", "value4").unwrap();
    let change = doc2.get_last_local_change().unwrap();
    assert_eq!(change.seq(), 1);
    assert_eq!(change.author(), Some(author2.clone()));
    assert_eq!(change.extra_bytes(), &[1, 3, 2, 2, 2]);

    doc1.merge(&mut doc2).unwrap();

    let authors = doc1.get_authors();
    assert_eq!(authors, vec![author1.clone(), author2.clone()]);
    let actors1 = doc1.get_actors_for_author(&author1);
    let actors2 = doc1.get_actors_for_author(&author2);
    assert_eq!(actors1.len(), 1);
    assert_eq!(actors2.len(), 1);
    assert_eq!(
        doc1.get_author_for_actor(&actors1[0]),
        Some(author1.as_borrowed())
    );
    assert_eq!(
        doc1.get_author_for_actor(&actors2[0]),
        Some(author2.as_borrowed())
    );

    let doc3 = AutoCommit::load(&doc1.save()).unwrap();

    let authors = doc3.get_authors();
    assert_eq!(authors, vec![author1.clone(), author2.clone()]);
    let actors1 = doc3.get_actors_for_author(&author1);
    let actors2 = doc3.get_actors_for_author(&author2);
    assert_eq!(actors1.len(), 1);
    assert_eq!(actors2.len(), 1);
    assert_eq!(
        doc3.get_author_for_actor(&actors1[0]),
        Some(author1.as_borrowed())
    );
    assert_eq!(
        doc3.get_author_for_actor(&actors2[0]),
        Some(author2.as_borrowed())
    );
}
#[test]
#[allow(deprecated)]
fn failed_merge_with_duplicate_sequence_number_does_not_corrupt_save_load() {
    // Minimized from a fuzz crash. The merge returns DuplicateSeqNumber, but it
    // has already partially applied one remote change. The in-memory indexes
    // and saved document then disagree.
    let mut left = AutoCommit::new()
        .with_actor(ActorId::from(vec![0]))
        .unwrap();
    let mut right = left.fork().with_actor(ActorId::from(vec![1])).unwrap();

    right.put_object(ROOT, "k", ObjType::Map).unwrap();
    right.commit();
    right.set_actor(ActorId::from(vec![0])).unwrap();
    right.put_object(ROOT, "k", ObjType::Map).unwrap();
    right.commit();

    left.put(ROOT, "k", "a").unwrap();
    left.commit();

    let result = left.merge(&mut right);
    assert!(matches!(
        result,
        Err(AutomergeError::DuplicateSeqNumber(1, _))
    ));

    let before = left.hydrate(&ROOT, None).unwrap();
    let loaded = AutoCommit::load(&left.save()).unwrap();
    let after = loaded.hydrate(&ROOT, None).unwrap();

    assert_eq!(before, after);
}

#[test]
fn duplicate_seq_number_in_batch_change_aborts_whole_batch() {
    let mut base = AutoCommit::new();
    base.put(&ROOT, "foo", "bar").unwrap();

    let mut middle = base.fork();
    middle.put(&ROOT, "foo", "baz").unwrap();
    let change1 = middle
        .get_changes(&base.get_heads())
        .pop()
        .expect("should be at least one change");

    let mut left = base
        .fork()
        .with_actor("aaaaaa".try_into().unwrap())
        .unwrap();
    left.put(&ROOT, "foo", "qux").unwrap();
    let change2 = left
        .get_changes(&base.get_heads())
        .pop()
        .expect("should be at least one change");

    let mut right = middle
        .fork()
        .with_actor("aaaaaa".try_into().unwrap())
        .unwrap();
    right.put(&ROOT, "foo", "boz").unwrap();
    let change3 = right
        .get_changes(&middle.get_heads())
        .pop()
        .expect("should be at least one change");

    // First apply the left change.
    base.apply_changes_batch([change2]).unwrap();

    // Now apply a causally ready change together with a change whose actor/seq
    // conflicts with the already-applied left change. This should throw a
    // duplicate seq number error before applying the ready change.
    let Err(AutomergeError::DuplicateSeqNumber(_, _)) =
        base.apply_changes_batch([change1.clone(), change3])
    else {
        panic!("expected duplicate seq number error");
    };
    // Because the batch apply failed the document should not have change1 applied.
    assert!(base.get_change_by_hash(&change1.hash()).is_none());
}

#[test]
fn duplicate_seq_number_within_incoming_batch_is_rejected() {
    let mut base = AutoCommit::new();
    base.put(&ROOT, "foo", "bar").unwrap();
    let base_heads = base.get_heads();

    let actor = ActorId::try_from("aaaaaa").unwrap();
    let mut left = base.fork().with_actor(actor.clone()).unwrap();
    left.put(&ROOT, "left", 1).unwrap();
    let change1 = left
        .get_changes(&base_heads)
        .pop()
        .expect("should be at least one change");

    let mut right = base.fork().with_actor(actor.clone()).unwrap();
    right.put(&ROOT, "right", 2).unwrap();
    let change2 = right
        .get_changes(&base_heads)
        .pop()
        .expect("should be at least one change");

    assert_ne!(change1.hash(), change2.hash());
    let Err(AutomergeError::DuplicateSeqNumber(1, duplicate_actor)) =
        base.apply_changes_batch([change1.clone(), change2.clone()])
    else {
        panic!("expected duplicate seq number error");
    };
    assert_eq!(duplicate_actor, actor);

    assert!(base.get_change_by_hash(&change1.hash()).is_none());
    assert!(base.get_change_by_hash(&change2.hash()).is_none());
    assert!(base.get(ROOT, "left").unwrap().is_none());
    assert!(base.get(ROOT, "right").unwrap().is_none());
}

#[test]
fn duplicate_seq_number_changes_are_rejected() {
    let mut base = AutoCommit::new();
    base.put(&ROOT, "foo", "bar").unwrap();

    let mut left = base
        .fork()
        .with_actor("aaaaaa".try_into().unwrap())
        .unwrap();
    left.put(&ROOT, "foo", "qux").unwrap();
    let change1 = left
        .get_changes(&base.get_heads())
        .pop()
        .expect("should be at least one change");

    let mut right = base
        .fork()
        .with_actor("aaaaaa".try_into().unwrap())
        .unwrap();
    right.put(&ROOT, "foo", "boz").unwrap();
    let change2 = right
        .get_changes(&base.get_heads())
        .pop()
        .expect("should be at least one change");

    // First apply the left change.
    base.apply_changes_batch([change1]).unwrap();

    // Applying another change with the same actor/seq should throw a duplicate
    // seq number error.
    let Err(AutomergeError::DuplicateSeqNumber(_, _)) = base.apply_changes_batch([change2]) else {
        panic!("expected duplicate seq number error");
    };
}

#[test]
fn queued_orphan_with_conflicting_actor_seq_rejects_incoming_batch() {
    let base_actor = ActorId::try_from("aaaaaaaa").unwrap();
    let branch_actor = ActorId::try_from("bbbbbbbb").unwrap();

    let mut base_doc = AutoCommit::new().with_actor(base_actor.clone()).unwrap();
    base_doc.put(ROOT, "base", ScalarValue::Uint(0)).unwrap();
    base_doc.commit();
    let base_heads = base_doc.get_heads();
    let base = base_doc.save();

    let mut receiver = AutoCommit::load(&base)
        .unwrap()
        .with_actor(base_actor)
        .unwrap();

    let mut stale_branch = AutoCommit::load(&base)
        .unwrap()
        .with_actor(branch_actor.clone())
        .unwrap();
    stale_branch
        .put(ROOT, "stale_missing", ScalarValue::Uint(1))
        .unwrap();
    stale_branch.commit();
    let stale_missing = stale_branch.get_heads()[0];
    stale_branch
        .put(ROOT, "stale_orphan", ScalarValue::Uint(2))
        .unwrap();
    stale_branch.commit();
    let stale_orphan = stale_branch.get_changes(&[stale_missing]);
    assert_eq!(stale_orphan.len(), 1);

    receiver.apply_changes_batch(stale_orphan).unwrap();
    assert_eq!(receiver.get_missing_deps(&[]), vec![stale_missing]);

    let mut live_branch = AutoCommit::load(&base)
        .unwrap()
        .with_actor(branch_actor.clone())
        .unwrap();
    live_branch
        .put(ROOT, "live_1", ScalarValue::Uint(3))
        .unwrap();
    live_branch.commit();
    live_branch
        .put(ROOT, "live_2", ScalarValue::Uint(4))
        .unwrap();
    live_branch.commit();
    let live_changes = live_branch.get_changes(&base_heads);

    let Err(AutomergeError::DuplicateSeqNumber(2, actor)) =
        receiver.apply_changes_batch(live_changes)
    else {
        panic!("expected duplicate seq number error");
    };
    assert_eq!(actor, branch_actor);

    assert_eq!(receiver.get_heads(), base_heads);
    assert!(receiver.get(ROOT, "live_1").unwrap().is_none());
    assert!(receiver.get(ROOT, "live_2").unwrap().is_none());
    assert!(receiver.get(ROOT, "stale_orphan").unwrap().is_none());
    assert_eq!(receiver.get_missing_deps(&[]), vec![stale_missing]);
}

#[test]
fn queued_orphan_need_does_not_block_unrelated_sync_response() {
    let mut left = AutoCommit::new()
        .with_actor(ActorId::from(vec![0]))
        .unwrap();
    left.put(ROOT, "base", ScalarValue::Uint(0)).unwrap();
    left.commit();
    let base = left.save();

    let mut orphan_source = left.fork().with_actor(ActorId::from(vec![1])).unwrap();
    orphan_source
        .put(ROOT, "missing", ScalarValue::Uint(1))
        .unwrap();
    orphan_source.commit();
    let missing = orphan_source.get_heads()[0];

    orphan_source
        .put(ROOT, "orphan", ScalarValue::Uint(2))
        .unwrap();
    orphan_source.commit();
    let orphan_head = orphan_source.get_heads()[0];
    let orphan_change = orphan_source.get_changes(&[missing]);
    assert_eq!(orphan_change.len(), 1);

    // Queue a change whose dependency is not present in `left`. This is a
    // valid intermediate sync state: the receiver advertises the missing
    // dependency in its next `need` message.
    let orphan_message = Message {
        heads: vec![orphan_head],
        need: vec![],
        have: vec![],
        changes: orphan_change
            .into_iter()
            .map(|change| change.raw_bytes().to_vec())
            .collect::<Vec<_>>()
            .into(),
        flags: None,
        version: MessageVersion::V1,
    };
    left.sync()
        .unwrap()
        .receive_sync_message(&mut State::new(), orphan_message)
        .unwrap();
    assert_eq!(left.get_missing_deps(&[]), vec![missing]);

    let mut right = AutoCommit::load(&base)
        .unwrap()
        .with_actor(ActorId::from(vec![2]))
        .unwrap();
    right.put(ROOT, "right", ScalarValue::Uint(3)).unwrap();
    right.commit();

    let mut right_state = State::new();
    right_state.their_heads = Some(left.get_heads());
    right_state.their_need = Some(vec![missing]);
    right_state.their_have = Some(vec![]);

    let message = right
        .sync()
        .unwrap()
        .generate_sync_message(&mut right_state);
    assert_eq!(
        message.map(|message| message.heads),
        Some(right.get_heads()),
        "right should still advertise its heads even though it cannot satisfy the orphan dep"
    );
}

#[test]
fn round_trip_change_with_extra_bytes() {
    // extra_bytes are stored in a raw arena addressed by prefix-sum byte
    // ranges in the change graph.  With empty extra bytes all ranges are
    // zero-length, which masked an inclusive-vs-exclusive offset bug in
    // change_graph.rs — so this test insists on non-empty, distinct blobs
    // across adjacent changes.
    let mut doc = AutoCommit::new();
    doc.put(ROOT, "a", 1).unwrap();
    doc.commit();
    let actor = doc.get_actor().clone();
    let h1 = doc.get_heads();

    let make = |seq: u64, key: &str, deps: Vec<automerge::ChangeHash>, extra: Vec<u8>| {
        automerge::Change::from(automerge::ExpandedChange {
            operations: vec![automerge::legacy::Op {
                action: automerge::legacy::OpType::Put(format!("v{seq}").as_str().into()),
                obj: automerge::legacy::ObjectId::Root,
                key: automerge::legacy::Key::Map(key.into()),
                pred: automerge::legacy::SortedVec::new(),
                insert: false,
            }],
            actor_id: actor.clone(),
            author: None,
            hash: None,
            seq,
            start_op: std::num::NonZero::new(seq).unwrap(),
            time: 0,
            message: None,
            deps,
            extra_bytes: extra,
        })
    };

    let c2 = make(2, "b", h1, vec![0xCA, 0xFE]);
    let h2 = c2.hash();
    let c3 = make(3, "c", vec![h2], vec![0xBA, 0xBE, 0x01]);
    doc.apply_changes(vec![c2, c3]).unwrap();

    let check = |changes: Vec<automerge::Change>| {
        let mut got: Vec<(u64, Vec<u8>)> = changes
            .iter()
            .filter(|c| c.actor_id() == &actor)
            .map(|c| (c.seq(), c.extra_bytes().to_vec()))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                (1, vec![]),
                (2, vec![0xCA, 0xFE]),
                (3, vec![0xBA, 0xBE, 0x01]),
            ]
        );
    };

    // In-memory graph.
    check(doc.get_changes(&[]));

    // After a save/load round-trip (rebuilds the change graph and reads
    // the extra-bytes arena through the prefix-sum meta column).
    let saved = doc.save();
    let doc2 = Automerge::load(&saved).unwrap();
    check(doc2.get_changes(&[]));
}

#[test]
#[allow(deprecated)]
fn fork_at_current_heads_after_interleaved_actor_changes() {
    // Three linear changes on one document. The first and third are by the
    // same actor, interrupted by a different actor. `fork_at` at the
    // document's own current heads then panics with
    // `called Result::unwrap() on an Err value: MissingOps` in
    // `ChangeCollector::from_build_meta_inner` (op_set2/change/collector.rs),
    // via `get_changes_by_hashes`.
    //
    // Sensitive to the actor ids involved: [2,0,2], [0,1,0], and [2,1,2]
    // panic, while [1,0,1] and [0,2,0] do not.
    let mut doc = AutoCommit::new();
    doc.set_actor(ActorId::from(vec![2])).unwrap();
    doc.put_object(ROOT, "a", ObjType::Map).unwrap();
    doc.commit();
    doc.set_actor(ActorId::from(vec![0])).unwrap();
    doc.put(ROOT, "b", false).unwrap();
    doc.commit();
    doc.set_actor(ActorId::from(vec![2])).unwrap();
    doc.put(ROOT, "c", -7_i64).unwrap();
    doc.commit();

    let heads = doc.get_heads();
    let forked = doc.fork_at(&heads).expect("fork_at at current heads");
    drop(forked);
}

#[test]
fn fork_at_foreign_heads_errors_instead_of_panicking() {
    let mut a = AutoCommit::new();
    a.put(ROOT, "k", 1).unwrap();
    a.commit();
    let heads_a = a.get_heads();

    let mut b = AutoCommit::new();
    b.put(ROOT, "x", 2).unwrap();
    b.commit();
    assert!(b.fork_at(&heads_a).is_err());
}

#[test]
#[allow(deprecated)]
fn increment_patch_clears_resolved_map_conflict() {
    let encoding = TextEncoding::UnicodeCodePoint;

    let mut doc = AutoCommit::new_with_encoding(encoding);
    doc.set_actor(ActorId::try_from("01").unwrap()).unwrap();
    doc.put(ROOT, "key", ScalarValue::Null).unwrap();
    doc.commit();

    let mut concurrent = AutoCommit::new_with_encoding(encoding);
    concurrent
        .set_actor(ActorId::try_from("02").unwrap())
        .unwrap();
    concurrent
        .put(ROOT, "key", ScalarValue::counter(-1000))
        .unwrap();
    concurrent.commit();
    doc.merge(&mut concurrent).unwrap();

    // Incrementing the visible counter resolves the concurrent null value as
    // well as changing the counter. The patch must therefore replace the
    // conflicted register entry, not merely apply an Increment action to it.
    let mut plain = doc.document().clone();
    plain.set_actor(ActorId::try_from("03").unwrap()).unwrap();
    let before = plain.hydrate(None);
    let mut tx = plain.transaction_log_patches(PatchLog::active()).unwrap();
    tx.increment(ROOT, "key", 28).unwrap();
    let (_, mut patch_log) = tx.commit();
    let expected = plain.hydrate(None);
    let patches = plain.make_patches(&mut patch_log);
    let mut actual = before;
    actual.apply_patches(encoding, patches).unwrap();
    assert_eq!(actual, expected);
}

#[test]
#[allow(deprecated)]
fn diff_from_integrated_to_isolated_heads_reconstructs_target() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    doc.set_actor(ActorId::try_from("7f").unwrap()).unwrap();
    doc.put_object(ROOT, "k8", ObjType::Map).unwrap();
    doc.commit();

    doc.isolate(&[]);
    doc.put(ROOT, "k8", ScalarValue::Int(1000)).unwrap();
    doc.commit();
    let isolated_heads = doc.get_heads();

    doc.integrate();
    let integrated_heads = doc.get_heads();
    let mut actual = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&integrated_heads)))
        .unwrap();
    let expected = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&isolated_heads)))
        .unwrap();
    let patches = doc.diff(&integrated_heads, &isolated_heads);
    actual.apply_patches(encoding, patches).unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn inactive_incremental_diff_starts_from_empty_at_isolated_heads() {
    let mut doc = AutoCommit::new();
    doc.put(ROOT, "x", 1).unwrap();
    let heads = doc.get_heads();
    doc.put(ROOT, "y", 2).unwrap();
    doc.commit();
    doc.isolate(&heads);

    // Initial and reset cursors must report only the isolated historical view.
    let expected = doc.diff([], &heads);
    assert_eq!(expected.len(), 1);
    assert_eq!(doc.diff_incremental(), expected);
    assert!(doc.diff_incremental().is_empty());
    doc.reset_diff_cursor();
    assert_eq!(doc.diff_incremental(), expected);
    assert!(doc.diff_incremental().is_empty());
}

#[test]
fn incremental_diff_reports_deletion_when_isolating_at_empty_heads() {
    let mut doc = AutoCommit::new();
    doc.put(ROOT, "x", 1).unwrap();
    doc.update_diff_cursor();

    // Moving an already observed view to empty heads must report its deletion.
    doc.isolate(&[]);
    let patches = doc.diff_incremental();
    assert_eq!(patches.len(), 1);
    assert!(matches!(&patches[0].action, PatchAction::DeleteMap { key } if key == "x"));
    assert!(doc.diff_cursor().heads().is_empty());
    assert!(doc.diff_incremental().is_empty());
}

#[test]
fn incremental_diff_consolidates_puts_after_cursor_reaches_empty_heads() {
    let mut doc = AutoCommit::new();
    doc.put(ROOT, "x", 1).unwrap();
    doc.update_diff_cursor();
    doc.isolate(&[]);
    let _ = doc.diff_incremental();
    assert!(doc.diff_cursor().heads().is_empty());

    // An empty cursor uses a historical diff, not raw per-operation events.
    doc.put(ROOT, "key1", 1).unwrap();
    doc.put(ROOT, "key1", 2).unwrap();
    doc.put(ROOT, "key2", 3).unwrap();
    let patches = doc.diff_incremental();
    assert_eq!(
        patches.len(),
        2,
        "expected consolidated patches: {patches:?}"
    );
    for (expected_key, expected_value) in [("key1", 2), ("key2", 3)] {
        assert!(patches.iter().any(|patch| matches!(
            &patch.action,
            PatchAction::PutMap { key, value, .. }
                if key == expected_key && value.0 == Value::int(expected_value)
        )));
    }
    assert!(doc.diff_incremental().is_empty());
}

#[test]
#[allow(deprecated)]
fn diff_cursor_view_survives_earlier_actor_insertion() {
    // A stored cursor must remain bound to the same actor identities when a
    // local commit inserts a lexically earlier actor into the actor table.
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut seed = AutoCommit::new_with_encoding(encoding)
        .with_actor(ActorId::from(&[0xffu8][..]))
        .unwrap();
    seed.put(ROOT, "x", 1).unwrap();
    seed.commit();

    let mut doc = seed.fork();
    doc.set_actor(ActorId::from(&[0u8][..])).unwrap();
    doc.update_diff_cursor();
    doc.put(ROOT, "y", 2).unwrap();
    doc.commit();
    let patches = doc.diff_incremental();

    // Hydration alone would not detect an unnecessary replay of x's old put.
    assert_eq!(patches.len(), 1, "expected only the new put: {patches:?}");
    assert!(matches!(
        &patches[0].action,
        PatchAction::PutMap { key, value, .. }
            if key == "y" && value.0 == Value::int(2) && value.1.to_string() == "2@00"
    ));
    let mut model = seed.document().hydrate(None);
    model.apply_patches(encoding, patches).unwrap();
    assert_eq!(model, doc.document().hydrate(None));
    assert!(doc.diff_incremental().is_empty());
}

#[test]
#[allow(deprecated)]
fn incremental_diff_survives_isolate_integrate_roundtrip() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    doc.set_actor(ActorId::try_from("7f").unwrap()).unwrap();
    let list = doc.put_object(ROOT, "k6", ObjType::List).unwrap();
    doc.commit();

    let _ = doc.diff_incremental();

    doc.splice(
        &list,
        0,
        0,
        [ScalarValue::Boolean(false), ScalarValue::Int(1000)],
    )
    .unwrap();
    doc.commit();

    doc.isolate(&[]);
    doc.integrate();

    let before = doc.diff_cursor();
    let after = doc.get_heads();
    let mut actual = doc.hydrate(&ROOT, Some(ViewPoint::from(&before))).unwrap();
    let expected = doc.hydrate(&ROOT, Some(ViewPoint::from(&after))).unwrap();
    let patches = doc.diff_incremental();
    actual.apply_patches(encoding, patches).unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn incremental_text_diff_survives_isolate_integrate_roundtrip() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.commit();

    let _ = doc.diff_incremental();

    doc.splice_text(&text, 0, 0, "hello").unwrap();
    doc.commit();

    doc.isolate(&[]);
    doc.integrate();

    let before = doc.diff_cursor();
    let after = doc.get_heads();
    let mut actual = doc.hydrate(&ROOT, Some(ViewPoint::from(&before))).unwrap();
    let expected = doc.hydrate(&ROOT, Some(ViewPoint::from(&after))).unwrap();
    let patches = doc.diff_incremental();
    actual.apply_patches(encoding, patches).unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn incremental_diff_discards_edits_inside_deleted_map() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    let map = doc.put_object(ROOT, "container", ObjType::Map).unwrap();
    let text = doc.put_object(&map, "text", ObjType::Text).unwrap();
    doc.commit();

    let _ = doc.diff_incremental();

    doc.splice_text(&text, 0, 0, "hello").unwrap();
    doc.commit();
    let before_delete = doc.get_heads();

    doc.delete(ROOT, "container").unwrap();
    doc.commit();

    // Move behind the object's creation, then forward to the state immediately
    // before its deletion. The second transition exposes the map and text from
    // a view whose clock did not yet cover either object.
    doc.isolate(&[]);
    doc.isolate(&before_delete);

    let before = doc.diff_cursor();
    let after = doc.get_heads();
    let mut actual = doc.hydrate(&ROOT, Some(ViewPoint::from(&before))).unwrap();
    let expected = doc.hydrate(&ROOT, Some(ViewPoint::from(&after))).unwrap();
    let patches = doc.diff_incremental();
    actual.apply_patches(encoding, patches).unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn incremental_counter_diff_survives_isolate_integrate_roundtrip() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    let map = doc.put_object(ROOT, "container", ObjType::Map).unwrap();
    doc.put(&map, "count", ScalarValue::counter(0)).unwrap();
    doc.commit();

    let _ = doc.diff_incremental();

    doc.increment(&map, "count", 1).unwrap();
    doc.commit();
    doc.isolate(&[]);
    doc.integrate();

    let before = doc.diff_cursor();
    let after = doc.get_heads();
    let mut actual = doc.hydrate(&ROOT, Some(ViewPoint::from(&before))).unwrap();
    let expected = doc.hydrate(&ROOT, Some(ViewPoint::from(&after))).unwrap();
    actual
        .apply_patches(encoding, doc.diff_incremental())
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn incremental_deep_text_diff_survives_isolate_integrate_roundtrip() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    let outer = doc.put_object(ROOT, "outer", ObjType::Map).unwrap();
    let inner = doc.put_object(&outer, "inner", ObjType::Map).unwrap();
    let text = doc.put_object(&inner, "text", ObjType::Text).unwrap();
    doc.commit();

    let _ = doc.diff_incremental();

    doc.splice_text(&text, 0, 0, "deep").unwrap();
    doc.commit();
    doc.isolate(&[]);
    doc.integrate();

    let before = doc.diff_cursor();
    let after = doc.get_heads();
    let mut actual = doc.hydrate(&ROOT, Some(ViewPoint::from(&before))).unwrap();
    let expected = doc.hydrate(&ROOT, Some(ViewPoint::from(&after))).unwrap();
    actual
        .apply_patches(encoding, doc.diff_incremental())
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn incremental_sibling_text_diffs_survive_isolate_integrate_roundtrip() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    let left = doc.put_object(ROOT, "left", ObjType::Text).unwrap();
    let right = doc.put_object(ROOT, "right", ObjType::Text).unwrap();
    doc.commit();

    let _ = doc.diff_incremental();

    doc.splice_text(&left, 0, 0, "L").unwrap();
    doc.splice_text(&right, 0, 0, "R").unwrap();
    doc.commit();
    doc.isolate(&[]);
    doc.integrate();

    let before = doc.diff_cursor();
    let after = doc.get_heads();
    let mut actual = doc.hydrate(&ROOT, Some(ViewPoint::from(&before))).unwrap();
    let expected = doc.hydrate(&ROOT, Some(ViewPoint::from(&after))).unwrap();
    actual
        .apply_patches(encoding, doc.diff_incremental())
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn incremental_patches_survive_nested_edit_and_list_shift_across_isolation() {
    let mut doc = AutoCommit::new();
    let items = doc.put_object(ROOT, "items", ObjType::List).unwrap();
    let a = doc.insert_object(&items, 0, ObjType::Map).unwrap();
    doc.put(&a, "id", "a").unwrap();
    doc.put(&a, "n", 1).unwrap();
    let b = doc.insert_object(&items, 1, ObjType::Map).unwrap();
    doc.put(&b, "id", "b").unwrap();
    doc.put(&b, "n", 2).unwrap();
    doc.commit();
    let beginning = doc.get_heads();

    let z = doc.insert_object(&items, 0, ObjType::Map).unwrap();
    doc.put(&z, "id", "z").unwrap();
    doc.put(&z, "n", 0).unwrap();
    doc.commit();
    doc.update_diff_cursor();
    let mut actual = doc.hydrate(&ROOT, None).unwrap();

    doc.isolate(&beginning);
    doc.put(&a, "n", 99).unwrap();
    doc.commit();
    doc.integrate();

    let patches = doc.diff_incremental();
    actual.apply_patches(doc.text_encoding(), patches).unwrap();
    assert_eq!(actual, doc.hydrate(&ROOT, None).unwrap());
}

#[test]
fn incremental_load_preserves_text_encoding_for_all_change_chunk_types() {
    let encoding = TextEncoding::Utf16CodeUnit;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    // Make the change large enough for Change::bytes() to compress it.
    doc.put(ROOT, "padding", ScalarValue::Bytes(vec![0; 300]))
        .unwrap();
    doc.commit();

    let expected_heads = doc.get_heads();
    let expected = doc.hydrate(&ROOT, None).unwrap();
    let mut change = doc.get_last_local_change().unwrap().clone();
    let uncompressed_change = change.raw_bytes().to_vec();
    let compressed_change = change.bytes().to_vec();
    assert_ne!(compressed_change, uncompressed_change);
    let bundle = doc.bundle(expected_heads.clone()).unwrap().bytes().to_vec();

    for (chunk_type, bytes) in [
        ("change", uncompressed_change),
        ("compressed change", compressed_change),
        ("bundle", bundle),
    ] {
        let mut reconstructed = AutoCommit::new_with_encoding(encoding);
        reconstructed.load_incremental(&bytes).unwrap();

        assert_eq!(
            reconstructed.text_encoding(),
            encoding,
            "loading a {chunk_type} changed the text encoding"
        );
        assert_eq!(reconstructed.get_heads(), expected_heads);
        assert_eq!(reconstructed.hydrate(&ROOT, None).unwrap(), expected);
    }
}

#[test]
fn incremental_list_conflict_survives_isolate_integrate_roundtrip() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, "base").unwrap();
    doc.commit();
    let beginning = doc.get_heads();

    let first = doc.put_object(&list, 0, ObjType::Text).unwrap();
    doc.splice_text(&first, 0, 0, "first").unwrap();
    doc.commit();
    let _ = doc.diff_incremental();
    let mut actual = doc.hydrate(&ROOT, None).unwrap();

    doc.isolate(&beginning);
    let second = doc.put_object(&list, 0, ObjType::Text).unwrap();
    doc.splice_text(&second, 0, 0, "second").unwrap();
    doc.commit();
    doc.integrate();

    let patches = doc.diff_incremental();
    assert!(patches
        .iter()
        .any(|patch| matches!(patch.action, PatchAction::Conflict { prop: Prop::Seq(0) })));
    actual.apply_patches(encoding, patches).unwrap();

    assert_eq!(actual, doc.hydrate(&ROOT, None).unwrap());
}
#[test]
#[allow(deprecated)]
fn diff_to_isolated_batch_created_text_applies_to_hydrated_value_from_fuzz_trace() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let actor = ActorId::try_from("7f").unwrap();
    let mut doc = AutoCommit::new_with_encoding(encoding)
        .with_actor(actor.clone())
        .unwrap();
    let mut peer = doc
        .fork()
        .with_actor(ActorId::try_from("7f00000000000000").unwrap())
        .unwrap();
    peer.set_actor(actor).unwrap();
    peer.put_object(ROOT, "k4", ObjType::Text).unwrap();
    peer.commit();

    let mut local_sync = State::new();
    let mut peer_sync = State::new();
    for _ in 0..7 {
        if let Some(message) = doc.sync().unwrap().generate_sync_message(&mut local_sync) {
            peer.sync()
                .unwrap()
                .receive_sync_message(&mut peer_sync, message)
                .unwrap();
        }
        if let Some(message) = peer.sync().unwrap().generate_sync_message(&mut peer_sync) {
            doc.sync()
                .unwrap()
                .receive_sync_message(&mut local_sync, message)
                .unwrap();
        }
    }

    doc.isolate(&[]);
    doc.set_actor(ActorId::try_from("ff0000").unwrap()).unwrap();
    let value = automerge::hydrate::Value::text(encoding, "hello world");
    doc.batch_create_object(ROOT, "k4", &value, false).unwrap();
    doc.commit();
    let isolated = doc.get_heads();
    doc.integrate();

    let integrated = doc.get_heads();
    let mut actual = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&integrated)))
        .unwrap();
    let expected = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&isolated)))
        .unwrap();
    let patches = doc.diff(&integrated, &isolated);
    actual.apply_patches(encoding, patches).unwrap();

    assert_eq!(actual, expected);
}

#[test]
#[allow(deprecated)]
fn diff_exposes_list_object_when_conflict_winner_is_removed() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let mut doc = AutoCommit::new_with_encoding(encoding)
        .with_actor(ActorId::try_from("7f").unwrap())
        .unwrap();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, "base").unwrap();
    doc.commit();
    let base = doc.get_heads();

    let mut peer = doc
        .fork()
        .with_actor(ActorId::try_from("7f00000000000000").unwrap())
        .unwrap();
    peer.put_object(&list, 0, ObjType::Text).unwrap();
    peer.commit();
    doc.merge(&mut peer).unwrap();

    doc.isolate(&base);
    doc.set_actor(ActorId::try_from("ff0000").unwrap()).unwrap();
    let value = automerge::hydrate::Value::text(encoding, "hello world");
    doc.batch_create_object(&list, 0, &value, false).unwrap();
    doc.commit();
    let isolated = doc.get_heads();
    doc.integrate();

    let integrated = doc.get_heads();
    let mut actual = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&integrated)))
        .unwrap();
    let expected = doc
        .hydrate(&ROOT, Some(ViewPoint::from(&isolated)))
        .unwrap();
    let patches = doc.diff(&integrated, &isolated);
    actual.apply_patches(encoding, patches).unwrap();

    assert_eq!(actual, expected);
}

#[test]
#[allow(deprecated)]
fn transaction_patches_insert_hidden_scalar_into_utf8_text_from_fuzz_trace() {
    let encoding = TextEncoding::Utf8CodeUnit;
    let mut doc = AutoCommit::new_with_encoding(encoding);
    doc.set_actor(ActorId::try_from("fe004faf").unwrap())
        .unwrap();
    let text = doc
        .batch_create_object(
            ROOT,
            "k31",
            &automerge::hydrate::Value::text(encoding, "👩🏿‍🚒"),
            false,
        )
        .unwrap();
    doc.commit();

    let mut plain = doc.document().clone();
    let mut actual = plain.hydrate(None);
    let mut tx = plain.transaction_log_patches(PatchLog::active()).unwrap();
    let index = 195 % (tx.length(&text) + 1);
    tx.insert(&text, index, ScalarValue::Uint(150)).unwrap();
    let (_, mut patch_log) = tx.commit();

    let expected = plain.hydrate(None);
    let patches = plain.make_patches(&mut patch_log);
    actual.apply_patches(encoding, patches).unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn transaction_patches_split_block_at_normalized_utf8_index() {
    let encoding = TextEncoding::Utf8CodeUnit;
    let mut source = AutoCommit::new_with_encoding(encoding);
    let text = source.put_object(ROOT, "text", ObjType::Text).unwrap();
    source.splice_text(&text, 0, 0, "👩🏿‍🚒").unwrap();
    source.commit();
    let mut doc = source.document().clone();

    let mut actual = doc.hydrate(None);
    let mut tx = doc.transaction_log_patches(PatchLog::active()).unwrap();
    tx.split_block(&text, 3).unwrap();
    let (_, mut patch_log) = tx.commit();
    let expected = doc.hydrate(None);
    actual
        .apply_patches(encoding, doc.make_patches(&mut patch_log))
        .unwrap();

    assert_eq!(actual, expected);
}

#[test]
fn transaction_patches_mark_at_normalized_utf8_indexes() {
    let encoding = TextEncoding::Utf8CodeUnit;
    let mut source = AutoCommit::new_with_encoding(encoding);
    let text = source.put_object(ROOT, "text", ObjType::Text).unwrap();
    source.splice_text(&text, 0, 0, "👩🏿‍🚒").unwrap();
    source.commit();
    let mut doc = source.document().clone();

    let mut tx = doc.transaction_log_patches(PatchLog::active()).unwrap();
    tx.mark(
        &text,
        Mark::new("bold".into(), ScalarValue::Boolean(true), 3, 5),
        ExpandMark::None,
    )
    .unwrap();
    let (_, mut patch_log) = tx.commit();
    let patches = doc.make_patches(&mut patch_log);
    let PatchAction::Mark { marks } = &patches[0].action else {
        panic!("expected a mark patch, got {:?}", patches[0]);
    };

    assert_eq!((marks[0].start, marks[0].end), (4, 8));
}

#[test]
#[allow(deprecated)]
fn queued_change_does_not_collide_with_later_local_change() {
    let actor = ActorId::try_from("7f00000000000000").unwrap();
    let mut local = AutoCommit::new().with_actor(actor.clone()).unwrap();
    local.put(ROOT, "base", 0).unwrap();
    local.commit();
    let base = local.get_heads();

    let mut remote = local.fork().with_actor(actor.clone()).unwrap();

    // Both branches independently create sequence number 2 for the same actor.
    local.put(ROOT, "local-2", 2).unwrap();
    local.commit();
    remote.put(ROOT, "remote-2", 2).unwrap();
    remote.commit();
    remote.put(ROOT, "remote-3", 3).unwrap();
    remote.commit();
    remote.set_actor(ActorId::try_from("03").unwrap()).unwrap();
    remote.put(ROOT, "dependent", 4).unwrap();
    remote.commit();

    let remote_changes = remote.get_changes(&base);
    let remote_2 = remote_changes[0].clone();
    let remote_3 = remote_changes[1].clone();
    let dependent = remote_changes[2].clone();

    // Sequence 3 and a change which transitively depends on it are queued
    // because the remote sequence-2 dependency is absent.
    local.apply_changes([remote_3, dependent]).unwrap();
    // Sequence 2 conflicts with the local sequence 2. The queued sequence 3
    // belongs to that rejected branch and can never become valid.
    assert!(matches!(
        local.apply_changes([remote_2]),
        Err(AutomergeError::DuplicateSeqNumber(2, _))
    ));
    assert!(local.get_missing_deps(&[]).is_empty());

    // The next local change also receives sequence 3. If the incompatible
    // queued change was retained, saving includes both sequence-3 changes.
    local.put(ROOT, "local-3", 3).unwrap();
    local.commit();

    AutoCommit::load(&local.save()).unwrap();
}

#[test]
fn patches_expose_surviving_conflict_after_deleting_other_branch_from_fuzz_trace() {
    let encoding = TextEncoding::UnicodeCodePoint;
    let actor1 = ActorId::try_from("7f0000000000008027").unwrap();
    let actor2 = ActorId::try_from("fe004faf").unwrap();
    let mut target = AutoCommit::new_with_encoding(encoding)
        .with_actor(actor1)
        .unwrap();
    let object = target
        .batch_create_object(
            ROOT,
            "value",
            &automerge::hydrate::Value::text(encoding, "a"),
            false,
        )
        .unwrap();
    target.commit();

    let mut left = target.fork();
    left.put(&object, 0, "🦊🐻").unwrap();
    left.commit();

    let mut right = target.fork().with_actor(actor2).unwrap();
    right
        .put(&object, 0, ScalarValue::Bytes(vec![0; 32]))
        .unwrap();
    right.commit();

    target.merge(&mut left).unwrap();
    target.merge(&mut right).unwrap();
    right.delete(&object, 0).unwrap();
    right.commit();

    let mut logged_target = target.document().clone();
    let mut logged_right = right.document().clone();
    let mut actual = logged_target.hydrate(None);
    let mut patch_log = PatchLog::active();
    logged_target
        .merge_and_log_patches(&mut logged_right, &mut patch_log)
        .unwrap();
    let expected = logged_target.hydrate(None);
    actual
        .apply_patches(encoding, logged_target.make_patches(&mut patch_log))
        .unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn rejects_change_with_author_footer_at_non_initial_seq() {
    // Encode an author footer the same way the encoder does in
    // transaction/inner.rs::extra_bytes — Footer::Author (=1) is pub(crate)
    // so we hard-code its discriminant here. Both the discriminant and the
    // length are LEB128 values that fit in a single byte.
    fn author_footer(author_bytes: &[u8]) -> Vec<u8> {
        assert!(author_bytes.len() < 128);
        let mut buf = vec![1, author_bytes.len() as u8];
        buf.extend_from_slice(author_bytes);
        buf
    }

    let author = Author::try_from("ffff").unwrap();

    // Build a real, well-formed seq=2 change from a single actor.
    let mut doc = AutoCommit::new();
    doc.put(automerge::ROOT, "k1", "v1").unwrap();
    doc.commit();
    doc.put(automerge::ROOT, "k2", "v2").unwrap();
    doc.commit();

    let changes = doc.get_changes(&[]);
    let seq2 = changes
        .iter()
        .find(|c| c.seq() == 2)
        .expect("expected a seq=2 change");
    assert!(seq2.author().is_none(), "test setup: seq=2 should be clean");

    // Forge: re-encode the seq=2 change with an author footer in
    // extra_bytes. The hash will recompute, so the resulting Change is
    // structurally valid in every other respect.
    let mut expanded: ExpandedChange = seq2.into();
    expanded.extra_bytes = author_footer(author.as_bytes());
    expanded.hash = None;
    let forged: Change = expanded.into();
    assert_eq!(forged.seq(), 2);
    assert!(forged.author().is_some());

    // The seq=1 change is needed first so the seq=2 forgery isn't
    // rejected as an orphan.
    let seq1 = changes
        .iter()
        .find(|c| c.seq() == 1)
        .expect("expected a seq=1 change")
        .clone();

    let mut victim = AutoCommit::new();
    let result = victim.apply_changes([seq1, forged]);
    assert!(
        result.is_err(),
        "apply_changes should reject author footer at seq != 1, got Ok"
    );
    let err = result.unwrap_err();
    assert!(
        matches!(err, AutomergeError::AuthorOnNonInitialSeq(2, _)),
        "expected AuthorOnNonInitialSeq(2, _), got {:?}",
        err
    );
}

#[test]
fn cursor_from_another_object_is_invalid() {
    let mut doc = AutoCommit::new();
    let a = doc.put_object(ROOT, "a", ObjType::Text).unwrap();
    let b = doc.put_object(ROOT, "b", ObjType::Text).unwrap();
    doc.splice_text(&a, 0, 0, "a").unwrap();
    doc.splice_text(&b, 0, 0, "b").unwrap();
    let cursor = doc.get_cursor(&a, 0, None).unwrap();
    assert_eq!(doc.get_cursor_position(&a, &cursor, None), Ok(0));
    assert_eq!(
        doc.get_cursor_position(&b, &cursor, None),
        Err(AutomergeError::InvalidCursor(cursor))
    );

    let la = doc.put_object(ROOT, "la", ObjType::List).unwrap();
    let lb = doc.put_object(ROOT, "lb", ObjType::List).unwrap();
    doc.insert(&la, 0, 1).unwrap();
    doc.insert(&lb, 0, 2).unwrap();
    let cursor = doc.get_cursor(&la, 0, None).unwrap();
    assert_eq!(
        doc.get_cursor_position(&lb, &cursor, None),
        Err(AutomergeError::InvalidCursor(cursor))
    );
}

#[test]
fn historical_cursor_on_trailing_deleted_element() {
    // With no visible element after the cursor's element, the position is the
    // sequence length, both at current and at historical heads.
    let mut doc = AutoCommit::new();
    let list = doc.put_object(ROOT, "items", ObjType::List).unwrap();
    doc.insert(&list, 0, "a").unwrap();
    doc.insert(&list, 1, "b").unwrap();
    doc.commit();
    let after = doc.get_cursor(&list, 1, None).unwrap();
    let before = doc
        .get_cursor_moving(&list, 1, None, automerge::MoveCursor::Before)
        .unwrap();
    doc.delete(&list, 1).unwrap();
    doc.commit();
    let heads = doc.get_heads();
    // Make `heads` historical rather than current.
    doc.put(ROOT, "unrelated", 1).unwrap();
    doc.commit();

    for at in [None, Some(ViewPoint::from(&heads))] {
        assert_eq!(doc.get_cursor_position(&list, &after, at.clone()), Ok(1));
        assert_eq!(doc.get_cursor_position(&list, &before, at), Ok(0));
    }
}
