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

mod frontier;

pub use frontier::WriteFrontier;

/// A position from which a document is read.
///
/// A [`ViewPoint`] can be used as a snapshot of a document to perform
/// historical reads or see the difference between two snapshots.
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
/// A [`ViewPoint`], by default, will follow any document's [`WriteFrontier`].
///
/// A [`ViewPoint`] can have a write-frontier through a few ways:
///   1. By using [`ViewPoint::with_write_frontier`],
///   2. By getting a [`ViewPoint`] from [`Automerge::view_point`], which
///      returns the view point with the document's current write-frontier, and
///   3. By supplying a view point to [`Automerge::view_at`], which will modify
///      the view point if it is defaulting to follow the document's
///      write-frontier.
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
    /// Use the supplied [`WriteFrontier`] while reading from the document.
    Fixed(WriteFrontier),
}

impl ViewPoint {
    /// Construct a [`ViewPoint`] at the given `heads`.
    ///
    /// Any reads from this [`ViewPoint`] will use the document's
    /// write-frontier. Use [`ViewPoint::with_write_frontier`] to supply a
    /// different write-frontier.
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

    /// The view point's write-frontier, or `None` if it follows the
    /// document's write-frontier.
    pub fn write_frontier(&self) -> Option<&WriteFrontier> {
        match &self.frontier {
            Frontier::Current => None,
            Frontier::Fixed(frontier) => Some(frontier),
        }
    }

    /// Give this [`ViewPoint`] `write_frontier` as its write-frontier, replacing
    /// any existing one.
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
    /// side follows the document, so comparing two following view points, or
    /// two with a write-frontier, never computes it.
    #[cfg(test)]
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
