//! How a [`ViewPoint`] resolves against an audited document.

use super::{id_view_point, Automerge};
use crate::automerge::view::VisibleClock;
use crate::transaction::Transactable;
use crate::types::OpId;
use crate::{Author, ChangeHash, Config, ViewPoint, WriteFrontier, ROOT};

/// Whether `at` reads under the document's own mask, keeping the indexed paths.
fn follows_document(doc: &Automerge, at: &ViewPoint) -> bool {
    id_view_point(&doc.0, at).write_frontier().is_none()
}

fn visible_at(doc: &Automerge, at: &ViewPoint) -> VisibleClock {
    doc.0
        .visible_for_viewpoint(&id_view_point(&doc.0, at).into())
        .unwrap()
}

fn visible(doc: &Automerge, heads: &[ChangeHash]) -> VisibleClock {
    visible_at(doc, &ViewPoint::from(heads))
}

fn author(tag: &str) -> Author<'static> {
    Author::try_from(tag).unwrap()
}

/// A document where `alice` has an early change (`epoch`) and a later one, so
/// masking her at `epoch` genuinely hides something.
fn doc_with_history() -> (Automerge, Author<'static>, Vec<ChangeHash>) {
    let alice = author("aaaa");
    let mut doc = Automerge::from_config(Config::default().author(Some(alice.clone())));
    let mut tx = doc.transaction();
    tx.put(ROOT, "x", 1).unwrap();
    tx.commit();
    let epoch = doc.get_heads();
    let mut tx = doc.transaction();
    tx.put(ROOT, "y", 2).unwrap();
    tx.commit();
    (doc, alice, epoch)
}

fn frontier(entries: &[(Author<'static>, Vec<ChangeHash>)]) -> WriteFrontier {
    let mut wf = WriteFrontier::new();
    for (a, heads) in entries {
        wf.mask_author(a.clone(), heads.clone());
    }
    wf
}

#[test]
fn the_default_view_point_is_the_empty_document() {
    let (doc, _alice, _epoch) = doc_with_history();
    let at = ViewPoint::default();
    assert!(follows_document(&doc, &at));
    assert!(
        !visible_at(&doc, &at).covers_something(),
        "the empty document observes no ops"
    );
}

#[test]
fn following_resolves_to_the_document() {
    let (doc, _alice, _epoch) = doc_with_history();
    let at = ViewPoint::from(doc.get_heads());
    assert!(follows_document(&doc, &at));
}

#[test]
fn following_is_visible_at_its_heads() {
    let (doc, alice, epoch) = doc_with_history();
    let heads = doc.get_heads();
    let at = ViewPoint::from(&heads);
    assert_eq!(visible_at(&doc, &at), visible(&doc, &heads));

    // Adding a write-frontier does not change the visible equality
    let mut doc = doc;
    doc.mask_author(alice, &epoch);
    assert_eq!(visible_at(&doc, &at), visible(&doc, &heads));
}

#[test]
fn an_equal_write_frontier_resolves_to_the_document() {
    let (mut doc, alice, epoch) = doc_with_history();
    doc.mask_author(alice, &epoch);
    let at = doc.view_point();
    assert!(follows_document(&doc, &at));
    assert_eq!(visible_at(&doc, &at), visible(&doc, at.heads()));
}

#[test]
fn an_equal_write_frontier_is_order_independent() {
    // `WriteFrontier` normalises each author's heads, so a view point built with the
    // heads in a different order must still compare equal and avoid deriving.
    let alice = author("aaaa");
    let mut doc = Automerge::from_config(Config::default().author(Some(alice.clone())));
    let mut tx = doc.transaction();
    tx.put(ROOT, "x", 1).unwrap();
    tx.commit();
    let mut tx = doc.transaction();
    tx.put(ROOT, "y", 2).unwrap();
    tx.commit();
    let mut two = doc.get_heads();
    let mut tx = doc.transaction();
    tx.put(ROOT, "z", 3).unwrap();
    tx.commit();
    two.push(doc.get_heads()[0]);

    doc.mask_author(alice.clone(), &two);
    let mut reversed = two.clone();
    reversed.reverse();
    let at = ViewPoint::new(doc.get_heads()).with_write_frontier(frontier(&[(alice, reversed)]));
    assert!(follows_document(&doc, &at));
}

#[test]
fn a_different_write_frontier_derives() {
    let (doc, alice, epoch) = doc_with_history();
    let at = ViewPoint::new(doc.get_heads()).with_write_frontier(frontier(&[(alice, epoch)]));
    assert!(!follows_document(&doc, &at));
}

#[test]
fn an_empty_write_frontier_against_a_masked_document_hides_nothing() {
    let (mut doc, alice, epoch) = doc_with_history();
    let view = doc.view_point();
    assert!(view.write_frontier().is_some_and(|wf| wf.is_empty()));
    let unmasked = visible_at(&doc, &view);

    doc.mask_author(alice, &epoch);
    assert!(doc.0.mask().is_some());

    assert!(!follows_document(&doc, &view));
    assert_eq!(visible_at(&doc, &view), unmasked);
}

#[test]
fn a_different_write_frontier_hides_ops_the_document_shows() {
    let (doc, alice, epoch) = doc_with_history();
    let heads = doc.get_heads();
    let at = ViewPoint::new(heads.clone()).with_write_frontier(frontier(&[(alice, epoch)]));
    assert_ne!(visible_at(&doc, &at), visible(&doc, &heads));
}

#[test]
fn different_policy_with_an_equal_mask_reads_as_the_document() {
    let (mut doc, alice, epoch) = doc_with_history();
    doc.mask_author(alice.clone(), &epoch);
    // `carol` has no actor and no changes in this document, so adding her to
    // the policy cannot restrict anything: the derived mask equals the
    // document's even though the policies differ.
    let carol = author("cccc");
    let at = ViewPoint::new(doc.get_heads())
        .with_write_frontier(frontier(&[(alice, epoch), (carol, doc.get_heads())]));
    assert_eq!(visible_at(&doc, &at), visible(&doc, at.heads()));
}

/// A write-frontier that masks only authors with no changes, against a
/// document with no write-frontier at all, is still resolved on its own.
#[test]
fn a_write_frontier_that_hides_nothing_derives() {
    let (doc, _alice, _epoch) = doc_with_history();
    assert!(doc.0.mask().is_none(), "precondition: no write-frontier");
    let carol = author("cccc");
    let at =
        ViewPoint::new(doc.get_heads()).with_write_frontier(frontier(&[(carol, doc.get_heads())]));
    assert!(!follows_document(&doc, &at));
    assert_eq!(visible_at(&doc, &at), visible(&doc, at.heads()));
}

/// A view point's write-frontier may name heads the document has never
/// seen. The clock traversal ignores them, so the author's bound falls to 0
/// and they are hidden entirely, exactly as the document's own derivation
/// treats a pending boundary.
#[test]
fn unknown_write_frontier_heads_hide_the_author_entirely() {
    let (doc, alice, _epoch) = doc_with_history();
    let unknown = ChangeHash([0xab; 32]);
    let at = ViewPoint::new(doc.get_heads())
        .with_write_frontier(frontier(&[(alice.clone(), vec![unknown])]));

    assert!(!follows_document(&doc, &at));
    let clock = visible_at(&doc, &at);
    for actor in doc.get_actors_for_author(&alice) {
        let actor = doc.0.ops().lookup_actor(&actor).unwrap();
        assert!(
            !clock.covers(&OpId::new(1, actor)),
            "an unwitnessed boundary must hide the author's first op"
        );
    }
}
