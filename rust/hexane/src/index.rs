//! `ColumnIndex` abstracts the slab-index backing of a `Column`.
//!
//! Two concrete implementations:
//!
//! * [`BitIndex<W>`] — Fenwick BIT over a parallel `Vec<W>` of per-slab
//!   weights.  Fast, cache-tight; requires `W: SlabWeight` (AddAssign +
//!   SubAssign for incremental updates).
//! * `crate::btree::SlabBTree<W>` — B-tree over per-slab weights.
//!   Slightly slower for plain positional lookups but supports
//!   non-invertible aggregates (min/max) that Fenwick can't handle, and
//!   typically wins on compound prefix-sum queries.
//!
//! `Column<T, WF, Idx>` is parameterised over `Idx: ColumnIndex<WF::Weight>`
//! so you can swap indices with a type parameter change.

use crate::sealed::Sealed;
use std::ops::Range;

use crate::btree::{SlabAggregate, SlabBTree};
use crate::column::{bit_point_update, find_slab_bit, rebuild_bit, SlabWeight};

/// Abstraction over the per-slab weight index a `Column` maintains.
///
/// Implementors store one weight per slab plus whatever aggregation
/// structure they need (Fenwick array, B-tree, etc.) and answer
/// positional queries in O(log n).
pub trait ColumnIndex<W>: Sealed + Default {
    /// Construct from an iterator of per-slab weights in slab order.
    fn from_weights<I: IntoIterator<Item = W>>(iter: I) -> Self;

    /// Number of slabs indexed.
    fn len(&self) -> usize;

    /// `true` if no slabs are indexed.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Locate the slab containing the item at absolute position `index`
    /// within the column.  Returns `(slab_idx, offset_within_slab)`.
    /// If `index >= total_items`, returns `(len(), 0)` — past-end sentinel,
    /// matching the behaviour of `find_slab_bit`.
    fn find_slab(&self, index: usize) -> (usize, usize);

    /// Number of items in slabs `0..slab_idx` — the inverse of
    /// [`find_slab`](Self::find_slab).  O(log n) for both implementations.
    /// `slab_idx` may equal `len()`, in which case the total item count
    /// is returned.
    fn items_before(&self, slab_idx: usize) -> usize;

    /// Replace slab `slab_idx`'s weight with `new_weight`.  O(log n) for
    /// both implementations.
    fn update_slab(&mut self, slab_idx: usize, new_weight: W);

    /// Splice a range of slab weights — remove entries in `range`,
    /// insert `new_weights` in their place.  Used for structural
    /// changes (overflow, cross-slab drain, merges).
    fn splice<I: IntoIterator<Item = W>>(&mut self, range: Range<usize>, new_weights: I);

    /// Slab `slab_idx`'s weight. Panics if `slab_idx` is not below
    /// [`len`](Self::len), as slice indexing does.
    fn weight(&self, slab_idx: usize) -> W;

    /// Every slab's weight, merged.
    fn total(&self) -> W;
}

// ── BitIndex: Fenwick-backed ───────────────────────────────────────────────

/// Fenwick-BIT-backed `ColumnIndex`.  Holds a parallel cache of
/// per-slab weights alongside the BIT so point updates can read the
/// old weight.
#[derive(Debug, Clone)]
pub struct BitIndex<W: SlabWeight> {
    weights: Vec<W>,
    bit: Vec<W>,
}

impl<W: SlabWeight> Default for BitIndex<W> {
    fn default() -> Self {
        Self {
            weights: Vec::new(),
            bit: vec![W::default()],
        }
    }
}

impl<W: SlabWeight> Sealed for BitIndex<W> {}

impl<W: SlabWeight> ColumnIndex<W> for BitIndex<W> {
    fn from_weights<I: IntoIterator<Item = W>>(iter: I) -> Self {
        let weights: Vec<W> = iter.into_iter().collect();
        let bit = rebuild_bit(&weights, |w| w.clone());
        Self { weights, bit }
    }

    fn len(&self) -> usize {
        self.weights.len()
    }

    fn find_slab(&self, index: usize) -> (usize, usize) {
        find_slab_bit(&self.bit, index, self.weights.len())
    }

    fn items_before(&self, slab_idx: usize) -> usize {
        // Standard BIT prefix query: sum of weights[0..slab_idx].
        debug_assert!(slab_idx <= self.weights.len());
        let mut acc = 0;
        let mut i = slab_idx; // 1-indexed BIT: query(i) covers first i weights
        while i > 0 {
            acc += self.bit[i].len();
            i -= i & i.wrapping_neg();
        }
        acc
    }

    fn update_slab(&mut self, slab_idx: usize, new_weight: W) {
        let old = self.weights[slab_idx].clone();
        self.weights[slab_idx] = new_weight.clone();
        bit_point_update(&mut self.bit, slab_idx, old, new_weight);
    }

    fn splice<I: IntoIterator<Item = W>>(&mut self, range: Range<usize>, new_weights: I) {
        self.weights.splice(range, new_weights);
        self.bit = rebuild_bit(&self.weights, |w| w.clone());
    }

    fn weight(&self, slab_idx: usize) -> W {
        self.weights[slab_idx].clone()
    }

    fn total(&self) -> W {
        // BIT prefix query over every weight
        let mut acc = W::default();
        let mut i = self.weights.len();
        while i > 0 {
            acc += self.bit[i].clone();
            i -= i & i.wrapping_neg();
        }
        acc
    }
}

// ── SlabBTree: B-tree-backed ───────────────────────────────────────────────

impl<A: SlabAggregate> Sealed for SlabBTree<A> {}

impl<A: SlabAggregate> ColumnIndex<A> for SlabBTree<A> {
    fn from_weights<I: IntoIterator<Item = A>>(iter: I) -> Self {
        SlabBTree::from_iter(iter)
    }

    fn len(&self) -> usize {
        SlabBTree::len(self)
    }

    fn find_slab(&self, index: usize) -> (usize, usize) {
        match self.find_by_prefix(index) {
            Some((si, items_before)) => (si, index - items_before),
            None => (SlabBTree::len(self), 0),
        }
    }

    fn items_before(&self, slab_idx: usize) -> usize {
        self.items_before_slab(slab_idx)
    }

    fn update_slab(&mut self, slab_idx: usize, new_weight: A) {
        SlabBTree::update_slab(self, slab_idx, new_weight);
    }

    fn splice<I: IntoIterator<Item = A>>(&mut self, range: Range<usize>, new_weights: I) {
        SlabBTree::splice(self, range, new_weights);
    }

    fn weight(&self, slab_idx: usize) -> A {
        self.slab_agg(slab_idx)
            .expect("weight: slab out of bounds")
            .clone()
    }

    fn total(&self) -> A {
        self.root_agg()
    }
}
