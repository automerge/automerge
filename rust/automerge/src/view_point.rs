//! A [`ViewPoint`] identifies a position from which an [`Automerge`] document
//! is read.
//!
//! For convenience, and compatibility, `ViewPoint` has conversion
//! implementations for `Vec<ChangeHash>`, `[ChangeHash]`, and `[ChangeHash; N]`
//! (including borrowed data). This allows read-position methods to accept `impl
//! Into<ViewPoint>`.
//!
//! [`Automerge`]: crate::Automerge

use crate::ChangeHash;

/// A position from which a document is read.
///
/// # Heads
///
/// The heads of a [`ViewPoint`] are a set of `ChangeHash` values that are
/// unique and sorted.
///
/// They allow read operations to scope the change graph to causally dependent
/// changes of the provided `ChangeHash` values.
///
/// The [`Default`] view point has no heads, i.e. it is the empty document.
///
/// # Equality
///
/// Two [`ViewPoint`]s are equal when they denote the same heads, independent of
/// the order in which the heads were supplied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ViewPoint {
    /// Sorted and deduplicated.
    heads: Vec<ChangeHash>,
}

impl ViewPoint {
    /// Construct a [`ViewPoint`] at the given `heads`.
    ///
    /// The heads are sorted and deduplicated so that equality is
    /// order-independent and matches [`Automerge::get_heads`].
    ///
    /// [`Automerge::get_heads`]: crate::Automerge::get_heads
    pub fn new(mut heads: Vec<ChangeHash>) -> Self {
        heads.sort_unstable();
        heads.dedup();
        Self { heads }
    }

    /// The heads of this [`ViewPoint`].
    pub fn heads(&self) -> &[ChangeHash] {
        &self.heads
    }

    /// Consume this [`ViewPoint`], returning its heads.
    pub fn into_heads(self) -> Vec<ChangeHash> {
        self.heads
    }
}

impl From<Vec<ChangeHash>> for ViewPoint {
    fn from(heads: Vec<ChangeHash>) -> Self {
        Self::new(heads)
    }
}

impl From<&[ChangeHash]> for ViewPoint {
    fn from(heads: &[ChangeHash]) -> Self {
        Self::new(heads.to_vec())
    }
}

impl From<&Vec<ChangeHash>> for ViewPoint {
    fn from(heads: &Vec<ChangeHash>) -> Self {
        Self::new(heads.clone())
    }
}

impl<const N: usize> From<[ChangeHash; N]> for ViewPoint {
    fn from(heads: [ChangeHash; N]) -> Self {
        Self::new(heads.to_vec())
    }
}

impl<const N: usize> From<&[ChangeHash; N]> for ViewPoint {
    fn from(heads: &[ChangeHash; N]) -> Self {
        Self::new(heads.to_vec())
    }
}

impl From<&ViewPoint> for ViewPoint {
    fn from(vp: &ViewPoint) -> Self {
        vp.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(b: u8) -> ChangeHash {
        ChangeHash([b; 32])
    }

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
    fn equality_is_order_independent() {
        let a = ViewPoint::new(vec![hash(1), hash(2)]);
        let b = ViewPoint::new(vec![hash(2), hash(1)]);
        assert_eq!(a, b);
        assert_ne!(a, ViewPoint::new(vec![hash(1)]));
    }

    #[test]
    fn empty_heads_is_the_empty_document() {
        let vp = ViewPoint::new(Vec::new());
        assert!(vp.heads().is_empty());
        assert_eq!(vp, ViewPoint::from(&[][..]));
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

    #[test]
    fn into_heads_round_trips() {
        let vp = ViewPoint::new(vec![hash(2), hash(1)]);
        assert_eq!(vp.clone().into_heads(), vp.heads().to_vec());
    }
}
