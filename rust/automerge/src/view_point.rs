//! A [`ViewPoint`] identifies a position from which an [`Automerge`] document
//! is read.
//!
//! For convenience, and compatibility, `ViewPoint` has conversion
//! implementations for `Vec<ChangeHash>`, `[ChangeHash]`, and `[ChangeHash; N]`
//! (including borrowed data). This allows read-position methods to accept `impl
//! Into<ViewPoint>`.
//!
//! [`Automerge`]: crate::Automerge

use crate::write_frontier::WriteFrontier;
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
/// # Write-frontier
///
/// A [`ViewPoint`] may also carry a [`WriteFrontier`], the policy that hides
/// changes beyond each masked author's frontier. A view point built from bare
/// heads, for example via [`From<Vec<ChangeHash>>`], does not carry one and
/// *follows the document*: it reads under whatever write-frontier the document
/// has at the time of the read. A view point from [`Automerge::view_point`] or
/// [`Automerge::view_at`] *pins* the document's write-frontier at the time it
/// was taken, so it continues to describe the same view even if the document's
/// write-frontier later changes.
///
/// # Equality
///
/// Two [`ViewPoint`]s are equal when they denote the same heads, independent of
/// the order in which the heads were supplied, and the same write-frontier. A
/// view point that follows the document is never equal to one that pins a
/// write-frontier, even if that is the document's current write-frontier. To
/// compare two view points with respect to a particular document, pin both
/// with [`Automerge::view_at`] first.
///
/// [`Automerge::view_point`]: crate::Automerge::view_point
/// [`Automerge::view_at`]: crate::Automerge::view_at
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ViewPoint {
    /// Sorted and deduplicated.
    heads: Vec<ChangeHash>,
    frontier: Frontier,
}

/// The write-frontier a [`ViewPoint`] reads under.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Frontier {
    /// Follow the document's write-frontier at the time of the read.
    #[default]
    Current,
    /// Read under this write-frontier regardless of the document's.
    Fixed(WriteFrontier),
}

impl ViewPoint {
    /// Construct a [`ViewPoint`] at the given `heads` that follows the
    /// document's write-frontier.
    ///
    /// The heads are sorted and deduplicated so that equality is
    /// order-independent and matches [`Automerge::get_heads`].
    ///
    /// [`Automerge::get_heads`]: crate::Automerge::get_heads
    pub fn new(mut heads: Vec<ChangeHash>) -> Self {
        heads.sort_unstable();
        heads.dedup();
        Self {
            heads,
            frontier: Frontier::Current,
        }
    }

    /// The heads of this [`ViewPoint`].
    pub fn heads(&self) -> &[ChangeHash] {
        &self.heads
    }

    /// Consume this [`ViewPoint`], returning its heads.
    pub fn into_heads(self) -> Vec<ChangeHash> {
        self.heads
    }

    /// The pinned write-frontier, or `None` if this view point follows the
    /// document's write-frontier.
    pub fn write_frontier(&self) -> Option<&WriteFrontier> {
        match &self.frontier {
            Frontier::Current => None,
            Frontier::Fixed(frontier) => Some(frontier),
        }
    }

    /// Pin `write_frontier` to this [`ViewPoint`], replacing any existing one.
    pub fn with_write_frontier(mut self, write_frontier: WriteFrontier) -> Self {
        self.frontier = Frontier::Fixed(write_frontier);
        self
    }

    /// Set the [`WriteFrontier`] of the [`ViewPoint`] when its frontier is set
    /// to [`Frontier::Current`].
    pub(crate) fn or_write_frontier(self, f: impl FnOnce() -> WriteFrontier) -> Self {
        if let Frontier::Current = self.frontier {
            self.with_write_frontier(f())
        } else {
            self
        }
    }

    /// Compare two view points under `default`, the write-frontier that a view
    /// point following the document would read under.
    ///
    /// Heads are compared first. `default` is only invoked when exactly one
    /// side follows the document, so comparing two following or two pinned
    /// view points never computes it.
    pub(crate) fn eq_under(&self, other: &Self, default: impl FnOnce() -> WriteFrontier) -> bool {
        if self.heads == other.heads {
            match (&self.frontier, &other.frontier) {
                (Frontier::Current, Frontier::Current) => true,
                (Frontier::Current, Frontier::Fixed(frontier)) => default() == *frontier,
                (Frontier::Fixed(frontier), Frontier::Current) => *frontier == default(),
                (Frontier::Fixed(left), Frontier::Fixed(right)) => left == right,
            }
        } else {
            false
        }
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
    use crate::Author;

    fn hash(b: u8) -> ChangeHash {
        ChangeHash([b; 32])
    }

    fn author(b: u8) -> Author<'static> {
        Author::from(vec![b; 4])
    }

    fn frontier(entries: &[(u8, &[u8])]) -> WriteFrontier {
        let mut wf = WriteFrontier::new();
        for (a, heads) in entries {
            wf.mask_author(author(*a), heads.iter().copied().map(hash).collect());
        }
        wf
    }

    /// A `default` that must not be called.
    fn never() -> WriteFrontier {
        panic!("default write-frontier should not be computed")
    }

    mod equality;
    mod heads;
    mod write_frontier;
}
