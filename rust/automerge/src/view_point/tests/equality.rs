use std::cell::Cell;

use crate::WriteFrontier;

use super::super::ViewPoint;
use super::{frontier, hash, never};

#[test]
fn is_order_independent() {
    let a = ViewPoint::new(vec![hash(1), hash(2)]);
    let b = ViewPoint::new(vec![hash(2), hash(1)]);
    assert_eq!(a, b);
    assert_ne!(a, ViewPoint::new(vec![hash(1)]));
}

#[test]
fn is_structural() {
    let heads = vec![hash(1)];
    let a = ViewPoint::new(heads.clone()).with_write_frontier(frontier(&[(1, &[1, 2])]));
    let b = ViewPoint::new(heads.clone()).with_write_frontier(frontier(&[(1, &[2, 1])]));
    let c = ViewPoint::new(heads).with_write_frontier(frontier(&[(1, &[1])]));
    // same policy, heads for the author given in a different order
    assert_eq!(a, b);
    assert_ne!(a, c);
}

#[test]
fn both_following_compares_heads_only() {
    let a = ViewPoint::new(vec![hash(1)]);
    let b = ViewPoint::new(vec![hash(1)]);
    let c = ViewPoint::new(vec![hash(2)]);
    assert!(a.eq_under(&b, never));
    assert!(!a.eq_under(&c, never));
}

#[test]
fn both_with_a_write_frontier_compare_structurally() {
    let wf = frontier(&[(1, &[1])]);
    let other = frontier(&[(2, &[2])]);
    let a = ViewPoint::new(vec![hash(1)]).with_write_frontier(wf.clone());
    let b = ViewPoint::new(vec![hash(1)]).with_write_frontier(wf);
    let c = ViewPoint::new(vec![hash(1)]).with_write_frontier(other);
    assert!(a.eq_under(&b, never));
    assert!(!a.eq_under(&c, never));
}

#[test]
fn resolves_the_following_side() {
    let wf = frontier(&[(1, &[1])]);
    let other = frontier(&[(2, &[2])]);
    let following = ViewPoint::new(vec![hash(1)]);
    let with_frontier = ViewPoint::new(vec![hash(1)]).with_write_frontier(wf.clone());

    // equal when the document's frontier matches the view point's, in
    // either argument order
    assert!(following.eq_under(&with_frontier, || wf.clone()));
    assert!(with_frontier.eq_under(&following, || wf.clone()));
    // and not otherwise
    assert!(!following.eq_under(&with_frontier, || other.clone()));
    assert!(!with_frontier.eq_under(&following, || other.clone()));
}

#[test]
fn short_circuits_on_heads() {
    let following = ViewPoint::new(vec![hash(1)]);
    let with_frontier = ViewPoint::new(vec![hash(2)]).with_write_frontier(frontier(&[(1, &[1])]));
    // mixed sides, but heads differ, so `default` must not be needed
    assert!(!following.eq_under(&with_frontier, never));
}

#[test]
fn invokes_default_at_most_once() {
    let calls = Cell::new(0);
    let following = ViewPoint::new(vec![hash(1)]);
    let with_frontier = ViewPoint::new(vec![hash(1)]).with_write_frontier(WriteFrontier::new());
    let _ = following.eq_under(&with_frontier, || {
        calls.set(calls.get() + 1);
        WriteFrontier::new()
    });
    assert_eq!(calls.get(), 1);
}

#[test]
fn agrees_with_eq_when_no_following_side() {
    let wf = frontier(&[(1, &[1])]);
    let a = ViewPoint::new(vec![hash(1)]).with_write_frontier(wf.clone());
    let b = ViewPoint::new(vec![hash(1)]).with_write_frontier(wf);
    let c = ViewPoint::new(vec![hash(1)]);
    let d = ViewPoint::new(vec![hash(1)]);
    assert_eq!(a == b, a.eq_under(&b, never));
    assert_eq!(c == d, c.eq_under(&d, never));
}
