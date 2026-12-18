//! Regression tests for the class of bug behind issue #1270.
//!
//! The root problem is not specific to `fork()` + `isolate()`. A `PatchLog`
//! must not buffer events without recording the actor table those events were
//! indexed against. Any path which logs events into a *persistent* patch log
//! without an actor baseline corrupts its patches when a
//! lexicographically-smaller actor is later inserted.
//!
//! This test exercises a different public entry point from the `isolate`
//! regression in `test.rs`: `Automerge::load_incremental_log_patches` on an
//! empty document, which logs the current state into the caller's patch log,
//! followed by `transaction_log_patches` with a smaller actor.
#![allow(deprecated)]

use automerge::{
    transaction::Transactable, ActorId, AutoCommit, Automerge, ObjType, PatchAction, PatchLog,
    ReadDoc, ROOT,
};

/// Apply SpliceText/DeleteSeq patches for the "text" object to a string,
/// mimicking how a materialized view (e.g. the JS wrapper) consumes patches.
fn apply_text_patches(initial: &str, patches: &[automerge::Patch]) -> String {
    let mut text = String::from(initial);
    for patch in patches {
        match &patch.action {
            PatchAction::SpliceText { index, value, .. } => {
                let s = value.make_string();
                let byte_idx = text
                    .char_indices()
                    .nth(*index)
                    .map(|(i, _)| i)
                    .unwrap_or(text.len());
                text.insert_str(byte_idx, &s);
            }
            PatchAction::DeleteSeq { index, length } => {
                let start = text.char_indices().nth(*index).map(|(i, _)| i).unwrap();
                let end = text
                    .char_indices()
                    .nth(index + length)
                    .map(|(i, _)| i)
                    .unwrap_or(text.len());
                text.replace_range(start..end, "");
            }
            // Object creation (PutMap for "text") etc. — irrelevant to the text content.
            _ => {}
        }
    }
    text
}

#[test]
fn load_incremental_then_transact_with_smaller_actor() {
    // A saved document authored by actor "2222" containing "def".
    let mut doc1 = AutoCommit::new()
        .with_actor(ActorId::from(&b"2222"[..]))
        .unwrap();
    let txt = doc1.put_object(&ROOT, "text", ObjType::Text).unwrap();
    doc1.splice_text(&txt, 0, 0, "def").unwrap();
    let saved = doc1.save();

    // An empty document with a persistent, caller-held patch log — the
    // documented usage pattern for PatchLog.
    let mut doc2 = Automerge::new()
        .with_actor(ActorId::from(&b"1111"[..]))
        .unwrap();
    let mut log = PatchLog::active();

    // Empty-doc fast path: fills `log` with events indexed against the loaded
    // actor table ["2222"]. The log must record that table alongside them.
    doc2.load_incremental_log_patches(&saved, &mut log).unwrap();

    // A transaction by actor "1111" (sorts before "2222"): the actor table
    // becomes ["1111", "2222"], shifting "2222" to index 1. The buffered
    // events must be re-indexed, which needs the baseline recorded above.
    let mut tx = doc2.transaction_log_patches(log).unwrap();
    let txt2 = tx.get(&ROOT, "text").unwrap().unwrap().1;
    tx.splice_text(&txt2, 0, 0, "abc").unwrap();
    let (_, mut log) = tx.commit();

    // The document itself is correct...
    assert_eq!(doc2.text(&txt).unwrap(), "abcdef", "document state wrong");

    // ...but are the patches?
    let patches = doc2.make_patches(&mut log);
    let text = apply_text_patches("", &patches);
    assert_eq!(
        text, "abcdef",
        "patches produced wrong result; patches were: {:#?}",
        patches
    );
}
