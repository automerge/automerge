//! Grouped input shares the ordinary import preflight and causal application.

use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};

use crate::staging::StagedGroup;
use crate::storage::{ChunkType, Header};
use crate::transaction::{CommitOptions, Transactable};
use crate::types::MAX_TIMESTAMP;
use crate::{ActorId, Automerge, AutomergeError, Change, Fragment, PatchLog, ReadDoc, ROOT};

fn at_level(doc: &mut Automerge, value: i64, level: usize) -> Change {
    for time in 0..10_000 {
        let mut next = doc.clone();
        let mut tx = next.transaction();
        tx.put(ROOT, "value", value).unwrap();
        let (hash, _) = tx.commit_with(CommitOptions::default().with_time(time));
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
    let mut grouped_log = PatchLog::active();
    let mut raw_log = PatchLog::active();

    // Repeat the original delivery: even fully applied descriptors are checked,
    // but must not leave grouping behind or emit duplicate patches.
    for _ in 0..2 {
        grouped
            .apply_changes_with_fragments_log_patches(
                incoming.clone(),
                vec![fragment.clone()],
                &mut grouped_log,
            )
            .unwrap();
        raw.apply_changes_batch_log_patches(incoming.clone(), &mut raw_log)
            .unwrap();
        assert_eq!(grouped.get_heads(), source.get_heads());
        assert_eq!(grouped.get_heads(), raw.get_heads());
        assert_eq!(grouped.hydrate(None), raw.hydrate(None));
        assert_eq!(grouped.save_nocompress(), raw.save_nocompress());
        assert_eq!(
            grouped.make_patches(&mut grouped_log),
            raw.make_patches(&mut raw_log)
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
        .apply_changes_with_fragments_log_patches(
            [changes[2].clone(), ready.clone(), changes[1].clone()],
            vec![loose, fragment.clone()],
            &mut PatchLog::inactive(),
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
            .apply_changes_with_fragments_log_patches(
                delivery,
                vec![fragment.clone()],
                &mut PatchLog::inactive(),
            )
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
fn grouped_import_rejects_a_foreign_patch_log_before_mutating_staging() {
    let (source, changes) = history(&[0, 0, 1]);
    let fragment = source.get_fragment(changes[2].hash()).unwrap();
    let mut receiver = Automerge::new();
    receiver.apply_changes([changes[2].clone()]).unwrap();
    let before = receiver.save_nocompress();

    let mut foreign = Automerge::new().with_actor(ActorId::from([99])).unwrap();
    let mut log = PatchLog::active();
    let mut tx = foreign.transaction_log_patches(log).unwrap();
    tx.put(ROOT, "foreign", 9).unwrap();
    let (_, returned_log) = tx.commit();
    log = returned_log;
    let expected_patches = foreign.make_patches(&mut log.clone());
    assert!(!expected_patches.is_empty());

    let error = receiver
        .apply_changes_with_fragments_log_patches(changes[..2].to_vec(), vec![fragment], &mut log)
        .unwrap_err();
    assert!(matches!(error, AutomergeError::PatchLogMismatch(_)));
    assert_eq!(receiver.save_nocompress(), before);
    assert!(receiver.get_heads().is_empty());
    assert_eq!(receiver.staged.iter().collect::<Vec<_>>(), [&changes[2]]);
    assert!(receiver.staged.groups().is_empty());
    assert_eq!(foreign.make_patches(&mut log), expected_patches);

    receiver.apply_changes(changes[..2].to_vec()).unwrap();
    assert_eq!(receiver.get_heads(), source.get_heads());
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
    let mut log = PatchLog::active();

    let failure = catch_unwind(AssertUnwindSafe(|| {
        receiver
            .apply_changes_with_fragments_log_patches(
                changes[..2].to_vec(),
                vec![fragment.clone(), inconsistent],
                &mut log,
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
    assert!(receiver.make_patches(&mut log).is_empty());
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
    let mut log = PatchLog::active();

    let error = receiver
        .apply_changes_with_fragments_log_patches(
            [prefix[0].clone(), alternative.clone()],
            vec![fragment],
            &mut log,
        )
        .unwrap_err();
    assert!(
        matches!(error, AutomergeError::DuplicateSeqNumber(seq, actor)
        if seq == alternative.seq() && &actor == alternative.actor_id())
    );
    assert_eq!(receiver.save_nocompress(), before);
    assert!(receiver.get_heads().is_empty());
    assert_eq!(receiver.staged.iter().collect::<Vec<_>>(), [&pending]);
    assert!(receiver.staged.groups().is_empty());
    assert!(receiver.make_patches(&mut log).is_empty());
}

/// A log bound to a strict prefix of the document's actors must survive every
/// mutation phase of `apply_prepared_changes`: new actor insertion (which shifts
/// actor indices), and a write-frontier visibility transition
/// resolved by the batch. Mismatch is decided before any mutation; later
/// migrations onto a superset of actors are infallible.
#[test]
fn compatible_log_survives_actor_insertion_and_visibility_transition() {
    use crate::Author;

    let author_a = Author::from(vec![0xaa]);
    let author_b = Author::from(vec![0xbb]);
    let mut source =
        Automerge::from_config(crate::Config::default().author(Some(author_a.clone())))
            .with_actor(ActorId::from([1]))
            .unwrap();
    let a1 = at_level(&mut source, 1, 0);

    // Receiver has only actor 1 applied; its log was bound before actor 2 existed.
    let mut receiver = Automerge::new();
    receiver.apply_changes([a1.clone()]).unwrap();
    let mut log = PatchLog::active();
    receiver.log_current_state(crate::types::ObjMeta::root(), &mut log, true);

    // Pending boundary: masking author_b from `a1` before author_b's first
    // change exists makes the incoming batch resolve the boundary.
    receiver
        .mask_author(author_b.clone(), &[a1.hash()], &mut log)
        .unwrap();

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

    // An empty batch is a no-op with a compatible log.
    receiver
        .apply_changes_batch_log_patches(Vec::<Change>::new(), &mut log)
        .unwrap();
    receiver
        .apply_changes_batch_log_patches([b1, a2], &mut log)
        .unwrap();
    assert_eq!(receiver.get_heads(), source.get_heads());
    assert_eq!(receiver.actors().len(), 2);
    receiver.assert_no_unused_actors(true);
    let patches = receiver.make_patches(&mut log);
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
