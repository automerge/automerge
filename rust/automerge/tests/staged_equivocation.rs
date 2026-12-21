//! A staged change whose `(actor, seq)` a bundle fills differently can never
//! apply, so the document ends the same whichever arrives first.

#![allow(deprecated)]

use automerge::transaction::Transactable;
use automerge::{
    ActorId, Author, AutoCommit, Automerge, Change, ForkOptions, Fragment, ReadDoc, ROOT,
};

struct Inputs {
    /// `staged`'s missing dependency
    dep: Change,
    /// the actor's first change, which cannot apply until `dep` has
    staged: Change,
    /// a different first change by the same actor
    fragments: Vec<Fragment>,
}

fn inputs(staged_author: Option<u8>) -> Inputs {
    let actor = ActorId::from([0xaa]);
    let mut base = AutoCommit::new();
    base.put(ROOT, "x", 1).unwrap();
    let dep = base.get_last_local_change().unwrap().clone();

    let mut staged_doc = base
        .fork_with_options(
            ForkOptions::default()
                .author(staged_author.map(|a| Author::from(vec![a])))
                .actor(actor.clone()),
        )
        .unwrap();
    staged_doc.put(ROOT, "c", 1).unwrap();
    let staged = staged_doc.get_last_local_change().unwrap().clone();
    assert_eq!((staged.actor_id(), staged.seq()), (&actor, 1));

    let mut other = AutoCommit::new().with_actor(actor).unwrap();
    other.put(ROOT, "d", 1).unwrap();
    other.commit();
    Inputs {
        dep,
        staged,
        fragments: other.fragments(..),
    }
}

fn staged_first(i: &Inputs) -> Automerge {
    let mut doc = Automerge::new();
    doc.apply_changes([i.staged.clone()]).unwrap();
    doc.apply_fragments(&i.fragments).unwrap();
    doc.apply_changes([i.dep.clone()]).unwrap();
    doc
}

fn bundle_first(i: &Inputs) -> Automerge {
    let mut doc = Automerge::new();
    doc.apply_fragments(&i.fragments).unwrap();
    let r = doc.apply_changes([i.staged.clone()]);
    assert!(
        matches!(r, Err(automerge::AutomergeError::DuplicateSeqNumber(1, _))),
        "{r:?}"
    );
    doc.apply_changes([i.dep.clone()]).unwrap();
    doc
}

fn check(staged_author: Option<u8>) {
    let i = inputs(staged_author);
    let a = staged_first(&i);
    let b = bundle_first(&i);
    assert_eq!(a.get_heads(), b.get_heads());
    assert!(a.get(ROOT, "c").unwrap().is_none());
    assert!(a.get(ROOT, "d").unwrap().is_some());
    assert!(a.get(ROOT, "x").unwrap().is_some());
    assert_eq!(a.save(), b.save());
    Automerge::load(&a.save()).unwrap();
}

#[test]
fn anonymous_bundle_evicts_a_staged_named_change() {
    check(Some(1));
}

#[test]
fn bundle_evicts_a_staged_equivocating_change() {
    check(None);
}
