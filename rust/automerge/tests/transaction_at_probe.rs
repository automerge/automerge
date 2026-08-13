//! Regression test (found by `tests/patch_log/properties/caller_held.rs`):
//! [`Automerge::transaction_at`] with a caller-held patch log must produce
//! patches for a single, coherent view.
//!
//! Besides the actor baseline, the patch log has a second invariant: all
//! buffered events must be relative to the same document view, and crossing
//! views requires finalizing the current view first. `transaction_at` once
//! sorted and coalesced its isolation-relative events together with
//! current-view-relative events, producing a view that matched no heads of
//! the document ("aXaseed").
//!
//! A caller-held log ends a `transaction_at` at the isolated heads, i.e. the
//! new change, so the patches must reproduce the document at those heads.
//!
//! All actors here are strictly ascending (0x10, 0x20, 0x30), so the actor
//! table never shifts and actor migration plays no part.

use automerge::{
    transaction::Transactable, ActorId, AutoCommit, Automerge, ObjType, PatchAction, PatchLog,
    ReadDoc, ROOT,
};

#[test]
#[allow(deprecated)]
fn transaction_at_probe_ascending_actors() {
    let mut origin = AutoCommit::new()
        .with_actor(ActorId::from(&[0x10][..]))
        .unwrap();
    let txt = origin.put_object(&ROOT, "text", ObjType::Text).unwrap();
    origin.splice_text(&txt, 0, 0, "seed").unwrap();
    let saved = origin.save();

    let mut doc = Automerge::new();
    let mut log = PatchLog::active();
    doc.load_incremental_log_patches(&saved, &mut log).unwrap();
    let heads0 = doc.get_heads();

    // Regular transaction: prepend "aa" (actor 0x20, sorts after 0x10).
    doc.set_actor(ActorId::from(&[0x20][..])).unwrap();
    let mut tx = doc.transaction_log_patches(log).unwrap();
    tx.splice_text(&txt, 0, 0, "aa").unwrap();
    let (_, l) = tx.commit();
    log = l;

    // Isolated transaction at the pre-"aa" heads: insert "X" at index 1 of
    // "seed" (actor 0x30, sorts after everything).
    doc.set_actor(ActorId::from(&[0x30][..])).unwrap();
    let mut tx = doc.transaction_at(log, &heads0).unwrap();
    tx.splice_text(&txt, 1, 0, "X").unwrap();
    let (hash, l) = tx.commit();
    log = l;

    let isolated = [hash.expect("the isolated transaction made a change")];
    let actual = doc.text_at(&txt, &isolated[..]).unwrap();
    assert_eq!(actual, "sXeed");

    let patches = doc.make_patches(&mut log);
    let mut model = String::new();
    for patch in &patches {
        match &patch.action {
            PatchAction::PutMap { key, .. } if key == "text" => model.clear(),
            PatchAction::SpliceText { index, value, .. } => {
                let at = model
                    .char_indices()
                    .nth(*index)
                    .map(|(i, _)| i)
                    .unwrap_or(model.len());
                model.insert_str(at, &value.make_string());
            }
            PatchAction::DeleteSeq { index, length } => {
                let start = model.char_indices().nth(*index).map(|(i, _)| i).unwrap();
                let end = model
                    .char_indices()
                    .nth(index + length)
                    .map(|(i, _)| i)
                    .unwrap_or(model.len());
                model.replace_range(start..end, "");
            }
            _ => {}
        }
    }

    assert_eq!(
        model, actual,
        "patch-built view diverged from document; patches: {:#?}",
        patches
    );
}
