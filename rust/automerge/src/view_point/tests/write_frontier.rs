use crate::WriteFrontier;

use super::super::ViewPoint;
use super::{frontier, hash};

#[test]
fn from_heads_follows_the_document() {
    assert!(ViewPoint::from(vec![hash(1)]).write_frontier().is_none());
    assert!(ViewPoint::new(vec![hash(1)]).write_frontier().is_none());
    assert!(ViewPoint::default().write_frontier().is_none());
}

#[test]
fn with_write_frontier_sets_the_write_frontier() {
    let wf = frontier(&[(1, &[1])]);
    let vp = ViewPoint::new(vec![hash(1)]).with_write_frontier(wf.clone());
    assert_eq!(vp.write_frontier(), Some(&wf));
    assert_eq!(vp.heads(), &[hash(1)]);
}

#[test]
fn with_write_frontier_replaces() {
    let a = frontier(&[(1, &[1])]);
    let b = frontier(&[(2, &[2])]);
    let vp = ViewPoint::default()
        .with_write_frontier(a)
        .with_write_frontier(b.clone());
    assert_eq!(vp.write_frontier(), Some(&b));
}

#[test]
fn an_empty_write_frontier_does_not_follow_the_document() {
    // "Nobody masked" is distinct from "follows the document".
    let vp = ViewPoint::default().with_write_frontier(WriteFrontier::new());
    assert_eq!(vp.write_frontier(), Some(&WriteFrontier::new()));
    assert_ne!(vp, ViewPoint::default());
}

#[test]
fn following_is_never_equal_to_a_write_frontier() {
    let heads = vec![hash(1)];
    let following = ViewPoint::new(heads.clone());
    let empty = ViewPoint::new(heads.clone()).with_write_frontier(WriteFrontier::new());
    let masked = ViewPoint::new(heads).with_write_frontier(frontier(&[(1, &[1])]));
    assert_ne!(following, empty);
    assert_ne!(following, masked);
    assert_ne!(empty, masked);
}
