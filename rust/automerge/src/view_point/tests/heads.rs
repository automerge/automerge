use super::super::ViewPoint;
use super::hash;

#[test]
fn heads_are_sorted() {
    let vp = ViewPoint::new(vec![hash(3), hash(1), hash(2)]);
    assert_eq!(vp.heads(), &[hash(1), hash(2), hash(3)]);
}

#[test]
fn heads_are_deduplicated() {
    let vp = ViewPoint::new(vec![hash(1), hash(2), hash(1)]);
    assert_eq!(vp.heads(), &[hash(1), hash(2)]);
}
#[test]
fn empty_heads_is_the_empty_document() {
    let vp = ViewPoint::new(Vec::new());
    assert!(vp.heads().is_empty());
    assert_eq!(vp, ViewPoint::from(&[][..]));
    assert_eq!(vp, ViewPoint::default());
}

#[test]
fn into_heads_round_trips() {
    let vp = ViewPoint::new(vec![hash(2), hash(1)]);
    assert_eq!(vp.clone().into_heads(), vp.heads().to_vec());
}

#[test]
fn from_impls_agree() {
    let heads = vec![hash(2), hash(1)];
    let expected = ViewPoint::new(heads.clone());
    assert_eq!(ViewPoint::from(heads.clone()), expected);
    assert_eq!(ViewPoint::from(heads.as_slice()), expected);
    assert_eq!(ViewPoint::from(&heads), expected);
    assert_eq!(ViewPoint::from([hash(2), hash(1)]), expected);
    assert_eq!(ViewPoint::from(&[hash(2), hash(1)]), expected);
    assert_eq!(ViewPoint::from(&expected), expected);
}
