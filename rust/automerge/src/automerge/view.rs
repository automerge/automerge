//! Clocks and clock ranges produced by [`Automerge`] documents, which allow
//! callers to check the visibility of operations.
//!
//! [`Automerge`]: super::Automerge

use crate::actor::{ActorRemoval, ActorShift, ActorTable};
use crate::change_graph::FreshActor;
use crate::clock::Clock;
use crate::types::OpId;

use std::borrow::Cow;

/// A [`Clock`] that is used for reads.
///
/// It consists of the causal clock, taken at some heads of the change graph,
/// and can optionally be intersected with a visibility [`Mask`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VisibleClock(Clock);

impl VisibleClock {
    /// Construct a new [`VisibleClock`] using the `causal` clock and the optional `mask`.
    ///
    /// If the mask is supplied then the two clocks are intersected to get the
    /// final [`Clock`].
    pub(super) fn new(mut causal: Clock, mask: Option<&Mask>) -> Self {
        if let Some(mask) = mask {
            causal.intersect(&mask.0);
        }
        Self(causal)
    }

    /// Return a reference to the underlying [`Clock`].
    pub(crate) fn clock(&self) -> &Clock {
        &self.0
    }

    /// Returns `true` if the clock covers [`OpId`] (see [`Clock::covers`]).
    pub(crate) fn covers(&self, id: &OpId) -> bool {
        self.0.covers(id)
    }

    /// Isolate the given `actor` by setting their counter to the max value.
    pub(crate) fn isolate(&mut self, actor: usize) {
        self.0.isolate(actor)
    }

    /// Add the clock slot for an actor just inserted into the actor table.
    pub(crate) fn insert_actor(&mut self, shift: &ActorShift) {
        self.0.insert_actor(shift, 0)
    }

    /// Drop the clock slot for an actor just removed from the actor table.
    pub(crate) fn remove_actor(&mut self, removal: &ActorRemoval) {
        self.0.remove_actor(removal);
    }

    /// Create new, empty [`Clock`] which is the same size as this clock.
    pub(crate) fn empty_like(&self) -> Clock {
        self.0.empty_like()
    }

    /// Returns `true` if any operation is covered.
    pub(crate) fn covers_something(&self) -> bool {
        self.0.covers_something()
    }

    /// Number of actor columns in this clock.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
}

/// A [`VisibleClock`] together with the actors behind its columns, so it
/// keeps its meaning while the document's actor table changes.
#[derive(Debug, Clone)]
pub(crate) struct ActorBoundClock {
    visible: VisibleClock,
    /// The clock before the write-frontier mask.
    causal: Clock,
    actors: ActorTable,
}

impl ActorBoundClock {
    pub(crate) fn new(visible: VisibleClock, causal: Clock, actors: &ActorTable) -> Self {
        Self {
            visible,
            causal,
            actors: actors.clone(),
        }
    }

    /// The visible and causal clocks with one column per actor in `actors`.
    /// An actor these clocks never saw covers nothing.
    pub(crate) fn for_actors(&self, actors: &ActorTable) -> (VisibleClock, Clock) {
        if &self.actors == actors {
            return (self.visible.clone(), self.causal.clone());
        }
        let remap = |clock: &Clock| {
            let counters: Vec<u32> = clock.counters().collect();
            Clock::from_actor_fn(actors, |index| {
                actors
                    .get(index)
                    .and_then(|actor| self.actors.lookup(actor))
                    .map_or(0, |old| counters[old])
            })
        };
        (VisibleClock(remap(&self.visible.0)), remap(&self.causal))
    }
}

/// A [`Clock`] that restricts an actors operations from being visible.
///
/// A `u32::MAX` means the actor is unrestricted.
///
/// See [`VisibleClock::new`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Mask(Clock);

impl Mask {
    /// Construct a new [`Mask`].
    pub(super) fn new(clock: Clock) -> Self {
        Self(clock)
    }

    /// Return a reference to the underlying [`Clock`].
    pub(crate) fn clock(&self) -> &Clock {
        &self.0
    }

    /// Returns `true` is the mask hides the given [`OpId`].
    ///
    /// This is the inverse of [`Clock::covers`].
    pub(crate) fn hides(&self, id: &OpId) -> bool {
        !self.0.covers(id)
    }

    /// Whether going from mask `before` to `after` hides or reveals `id`.
    pub(crate) fn toggles(before: Option<&Mask>, after: Option<&Mask>, id: &OpId) -> bool {
        let hides = |mask: Option<&Mask>| mask.is_some_and(|m| m.hides(id));
        hides(before) != hides(after)
    }

    /// Add an unrestricted slot for an actor just inserted into the actor table.
    pub(crate) fn insert_actor(&mut self, shift: &ActorShift) {
        self.0.insert_actor(shift, u32::MAX)
    }

    /// Drop the mask slot for an actor just removed from the actor table.
    pub(crate) fn remove_actor(&mut self, removal: &ActorRemoval) {
        self.0.remove_actor(removal);
    }

    /// If there is a [`Mask`], then set the `actor`'s underlying [`Clock`]
    /// entry to `0`, hiding all operations for the actor.
    ///
    /// The use of [`FreshActor`] ensures that the actor has no existing
    /// changes, and so it is safe to set the entry to `0`.
    pub(crate) fn set_fresh_bound_masked(&mut self, actor: &FreshActor) {
        debug_assert!(
            self.0.len() > actor.actor_index(),
            "Mask is missing actor {actor:?}"
        );
        self.0.zero_out_actor(actor.actor_index())
    }
}

/// The snapshot of a clock for a given document, either current or historical.
///
/// A `Current` read is constructed only from `&Automerge` and borrows its
/// mask, so it cannot outlive a mutation; it means "indexes authoritative".
/// An `At` read never consults indexes, so its lifetime is unconstrained.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ReadAt<'a>(Inner<'a>);

#[derive(Debug, Clone, PartialEq)]
enum Inner<'a> {
    /// The snapshot is given for the current heads, and thus no causal clock is
    /// required. However, a [`Mask`] may be provided to hide operations.
    Current { mask: Option<Cow<'a, Mask>> },
    /// The snapshot is historical for some given heads, and it may be combined
    /// with a [`Mask`] to also hide operations (see [`VisibleClock::new`]).
    At(Cow<'a, VisibleClock>),
}

impl<'a> ReadAt<'a> {
    /// A current read carrying the document's write-frontier `mask`, if any.
    pub(super) fn current(mask: Option<Cow<'a, Mask>>) -> Self {
        Self(Inner::Current { mask })
    }

    /// Construct a historical snapshot.
    pub(super) fn at(v: Cow<'a, VisibleClock>) -> Self {
        Self(Inner::At(v))
    }

    /// Return a historical clock, if this snapshot is configured to do so.
    ///
    /// `None` implies that indexes are authoritative, and is used for the fast path.
    pub(crate) fn historical(&self) -> Option<&Clock> {
        match &self.0 {
            Inner::At(v) => Some(v.clock()),
            Inner::Current { .. } => None,
        }
    }

    /// Return the [`Clock`] for op comparison on slow paths.
    ///
    /// `None` implies that there is no filtering required.
    pub(crate) fn historical_slow(&self) -> Option<&Clock> {
        match &self.0 {
            Inner::At(v) => Some(v.clock()),
            Inner::Current { mask } => mask.as_deref().map(Mask::clock),
        }
    }

    /// Wrap this read position into a single-endpoint [`ClockRange`].
    ///
    /// Stays `pub(crate)` for the same reason as [`ClockRange::between`]:
    /// re-wrapping an already-legitimate read manufactures nothing.
    pub(crate) fn into_range(self) -> ClockRange<'a> {
        ClockRange(RangeInner::To(self))
    }

    /// Return a borrowed reference of this [`ReadAt`].
    pub(crate) fn borrow(&self) -> ReadAt<'_> {
        match &self.0 {
            Inner::Current { mask } => ReadAt(Inner::Current {
                mask: mask.as_deref().map(Cow::Borrowed),
            }),
            Inner::At(v) => ReadAt(Inner::At(Cow::Borrowed(v.as_ref()))),
        }
    }
}

/// The clocks a diff or range read runs under: a single read position, or a
/// pair of endpoints to diff between.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ClockRange<'a>(RangeInner<'a>);

#[derive(Debug, Clone, PartialEq)]
enum RangeInner<'a> {
    To(ReadAt<'a>),
    /// `after` may be a current read, which diffs against the indexes.
    Between(VisibleClock, ReadAt<'a>, Before),
}

/// What is known about the `before` endpoint of a [`ClockRange`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Before {
    /// Only the clock describes it.
    Clock,
    /// It is the view the op set's dirty bits were last cleared at, so the
    /// visibility index of every clean row also describes it. `causal` is
    /// its clock before the write-frontier mask: an op it covers existed
    /// there, if hidden.
    DirtyCleared { causal: Clock },
}

/// A borrowed view of a [`ClockRange`].
#[derive(Debug)]
pub(crate) enum RangeView<'r, 'a> {
    To(&'r ReadAt<'a>),
    Between {
        before: &'r VisibleClock,
        after: &'r ReadAt<'a>,
        basis: &'r Before,
    },
}

impl<'a> ClockRange<'a> {
    /// A range between two [`VisibleClock`] points.
    pub(crate) fn between(before: VisibleClock, after: VisibleClock) -> Self {
        Self(RangeInner::Between(
            before,
            ReadAt::at(Cow::Owned(after)),
            Before::Clock,
        ))
    }

    pub(crate) fn since_dirty_cleared(
        before: &ActorBoundClock,
        current: ReadAt<'a>,
        actors: &ActorTable,
    ) -> Self {
        let (visible, causal) = before.for_actors(actors);
        Self(RangeInner::Between(
            visible,
            current,
            Before::DirtyCleared { causal },
        ))
    }

    /// A range from the start of the document up to this point.
    pub(super) fn to(read: ReadAt<'a>) -> Self {
        Self(RangeInner::To(read))
    }

    /// Borrow the range's endpoints.
    pub(crate) fn view(&self) -> RangeView<'_, 'a> {
        match &self.0 {
            RangeInner::To(read) => RangeView::To(read),
            RangeInner::Between(before, after, basis) => RangeView::Between {
                before,
                after,
                basis,
            },
        }
    }

    /// The read position at this range's `after` endpoint.
    pub(crate) fn read_after(&self) -> ReadAt<'_> {
        match &self.0 {
            RangeInner::To(read) => read.borrow(),
            RangeInner::Between(_, after, _) => after.borrow(),
        }
    }

    pub(crate) fn visible_after(&self, id: &OpId) -> bool {
        match &self.0 {
            RangeInner::Between(_, after, _) | RangeInner::To(after) => {
                after.historical_slow().is_none_or(|c| c.covers(id))
            }
        }
    }

    pub(crate) fn visible_before(&self, id: &OpId) -> bool {
        match &self.0 {
            RangeInner::Between(before, _, _) => before.covers(id),
            RangeInner::To(_) => false,
        }
    }

    pub(crate) fn predates(&self, id: &OpId) -> bool {
        match &self.0 {
            RangeInner::Between(_, _, Before::DirtyCleared { causal }) => causal.covers(id),
            RangeInner::Between(before, _, Before::Clock) => before.covers(id),
            RangeInner::To(_) => false,
        }
    }

    /// The range for children of the object created by `parent`. `None`
    /// when the children can keep the parent's range.
    ///
    /// When diffing, an object whose creation op is absent from `before` was
    /// not visible in the before view, so its children must all emit as
    /// inserts: they are walked with an empty `before`.
    ///
    /// Without a write-frontier, the visible set is causally closed: covering a
    /// child operation implies covering the object's creation operation.
    /// Emptying `before` does not change the resulting child diff.
    /// A write-frontier can hide the creation operation without hiding its
    /// children, making this adjustment necessary.
    ///
    /// `after` never needs narrowing: [`DiffIter::process_item`]'s `make_obj`
    /// only queues objects that are visible in `after`, so a parent absent
    /// from `after` is never descended into.
    ///
    /// [`DiffIter::process_item`]: crate::iter::DiffIter
    pub(crate) fn descend(&self, parent: &OpId) -> Option<ClockRange<'a>> {
        match &self.0 {
            // An already-empty `before` cannot be narrowed further, so keep
            // the cheap shifting path for diffs from the empty document.
            RangeInner::Between(before, after, _)
                if before.covers_something() && !before.covers(parent) =>
            {
                Some(Self(RangeInner::Between(
                    VisibleClock::new(before.empty_like(), None),
                    after.clone(),
                    Before::Clock,
                )))
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::op_set2::op_set::tests::{with_test_ops, TestOp};
    use crate::op_set2::types::{Action, ScalarValue};
    use crate::op_set2::{KeyRef, OpQuery};
    use crate::types::{ElemId, ObjId};

    #[test]
    fn visible_clock_actor_migration() {
        let mut v = VisibleClock::new(Clock::from_counters([Some(5), Some(7)]), None);
        v.insert_actor(&ActorShift::for_test(1));
        assert_eq!(v.clock(), &Clock::from_counters([Some(5), None, Some(7)]));
        v.remove_actor(&ActorRemoval::for_test(0));
        assert_eq!(v.clock(), &Clock::from_counters([None, Some(7)]));
        let mut m = Mask::new(Clock::from_counters([Some(3)]));
        m.insert_actor(&ActorShift::for_test(0));
        assert_eq!(m.clock(), &Clock::from_counters([Some(u32::MAX), Some(3)]));
        assert!(m.hides(&OpId::new(4, 1)));
        assert!(!m.hides(&OpId::new(3, 1)));
    }

    /// Setting one actor's bound leaves every other actor's untouched.
    #[test]
    fn set_fresh_bound_leaves_other_actors_untouched() {
        use crate::change_graph::FreshActor;

        let counters = [Some(3), Some(u32::MAX), Some(0), Some(9)];
        let mut m = Mask::new(Clock::from_counters(counters));
        m.set_fresh_bound_masked(&FreshActor::for_test(1));
        assert_eq!(
            m.clock(),
            &Clock::from_counters([Some(3), Some(0), Some(0), Some(9)])
        );
    }

    #[test]
    fn descend_narrows_before_only_when_nonempty_before_lacks_parent() {
        let before = VisibleClock::new(Clock::from_counters([Some(2), Some(5)]), None);
        let after = VisibleClock::new(Clock::from_counters([Some(9), Some(9)]), None);
        let range = ClockRange::between(before.clone(), after.clone());
        // parent covered by before: identity
        assert!(range.descend(&OpId::new(2, 0)).is_none());
        // parent not covered by before: the children's before empties out
        // (everything emits as an insert) while after stays untouched
        let narrowed = range.descend(&OpId::new(3, 0)).unwrap();
        assert!(!narrowed.predates(&OpId::new(1, 1)));
        assert!(narrowed.visible_after(&OpId::new(9, 1)));
        assert!(!narrowed.visible_after(&OpId::new(10, 1)));
        // an already-empty before cannot be narrowed further
        let empty = ClockRange::between(
            VisibleClock::new(Clock::from_counters([None, None]), None),
            after,
        );
        assert!(empty.descend(&OpId::new(3, 0)).is_none());
        // Current never narrows. A parent absent from `after` needs no case
        // of its own: DiffIter::process_item's make_obj never descends into
        // it (its diff item is a delete), so descend never sees one.
        let current = ClockRange::to(ReadAt::current(None));
        assert!(current.descend(&OpId::new(3, 0)).is_none());
    }

    #[test]
    fn column_data_op_iterators() {
        let mut actors = vec![crate::ActorId::random(), crate::ActorId::random()];
        actors.sort();

        let test_ops = vec![
            TestOp {
                id: OpId::new(1, 1),
                obj: ObjId::root(),
                action: Action::MakeMap,
                value: ScalarValue::Null,
                key: KeyRef::Map("map".into()),
                insert: false,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(2, 1),
                obj: ObjId::root(),
                action: Action::MakeMap,
                value: ScalarValue::Null,
                key: KeyRef::Map("list".into()),
                insert: false,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(3, 1),
                obj: ObjId(OpId::new(1, 1)),
                action: Action::Set,
                value: ScalarValue::str("value1"),
                key: KeyRef::Map("key1".into()),
                insert: false,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(4, 1),
                obj: ObjId(OpId::new(1, 1)),
                action: Action::Set,
                value: ScalarValue::str("value2a"),
                key: KeyRef::Map("key2".into()),
                insert: false,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(4, 2),
                obj: ObjId(OpId::new(1, 1)),
                action: Action::Set,
                value: ScalarValue::str("value2b"),
                key: KeyRef::Map("key2".into()),
                insert: false,
                succs: vec![OpId::new(5, 2)],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(5, 2),
                obj: ObjId(OpId::new(1, 1)),
                action: Action::Set,
                value: ScalarValue::str("value2c"),
                key: KeyRef::Map("key2".into()),
                insert: false,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(6, 1),
                obj: ObjId(OpId::new(1, 1)),
                action: Action::Set,
                value: ScalarValue::str("value3a"),
                key: KeyRef::Map("key3".into()),
                insert: false,
                succs: vec![OpId::new(7, 2)],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(7, 2),
                obj: ObjId(OpId::new(1, 1)),
                action: Action::Set,
                value: ScalarValue::str("value3b"),
                key: KeyRef::Map("key3".into()),
                insert: false,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(8, 1),
                obj: ObjId(OpId::new(2, 1)),
                action: Action::Set,
                value: ScalarValue::str("a"),
                key: KeyRef::Seq(ElemId::head()),
                insert: true,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
            TestOp {
                id: OpId::new(9, 1),
                obj: ObjId(OpId::new(2, 1)),
                action: Action::Set,
                value: ScalarValue::str("b"),
                key: KeyRef::Seq(ElemId(OpId::new(8, 1))),
                insert: true,
                succs: vec![],
                expand: false,
                mark_name: None,
            },
        ];

        with_test_ops(actors, &test_ops, |opset| {
            let iter = opset.iter_obj(&ObjId(OpId::new(1, 1)));
            let ops = iter.collect::<Vec<_>>();
            assert_eq!(&test_ops[2..8], ops.as_slice());

            let range = opset.prop_range(&ObjId(OpId::new(1, 1)), "key2");
            let iter = opset.iter_range(&range);
            let ops = iter.collect::<Vec<_>>();
            assert_eq!(&test_ops[3..6], ops.as_slice());

            let clock = Clock::from_counters([None, Some(9), Some(9)]);
            let read = ReadAt::at(Cow::Owned(VisibleClock::new(clock.clone(), None)));
            let ops = opset
                .top_ops(&ObjId(OpId::new(1, 1)), read.borrow())
                .collect::<Vec<_>>();
            assert_eq!(&test_ops[2], &ops[0]);
            assert_eq!(&test_ops[5], &ops[1]);
            assert_eq!(&test_ops[7], &ops[2]);
            assert_eq!(3, ops.len());

            let iter = opset.iter_obj(&ObjId(OpId::new(1, 1)));
            let ops = iter
                .key_ops()
                .map(|n| n.collect::<Vec<_>>())
                .collect::<Vec<_>>();
            let key1 = ops.first().unwrap().as_slice();
            let key2 = ops.get(1).unwrap().as_slice();
            let key3 = ops.get(2).unwrap().as_slice();
            let key4 = ops.get(3);
            assert_eq!(&test_ops[2..3], key1);
            assert_eq!(&test_ops[3..6], key2);
            assert_eq!(&test_ops[6..8], key3);
            assert!(key4.is_none());

            let iter = opset.iter_obj(&ObjId(OpId::new(1, 1)));
            let ops = iter
                .visible_slow(None)
                .key_ops()
                .map(|n| n.collect::<Vec<_>>())
                .collect::<Vec<_>>();
            let key1 = ops.first().unwrap().as_slice();
            let key2 = ops.get(1).unwrap().as_slice();
            let key3 = ops.get(2).unwrap().as_slice();
            let key4 = ops.get(3);
            let key2test = vec![test_ops[3].clone(), test_ops[5].clone()];
            assert_eq!(&test_ops[2..3], key1);
            assert_eq!(&key2test, key2);
            assert_eq!(&test_ops[7..8], key3);
            assert!(key4.is_none());

            let ops = opset
                .top_ops(&ObjId(OpId::new(1, 1)), read)
                .collect::<Vec<_>>();
            assert_eq!(&test_ops[2], &ops[0]);
            assert_eq!(&test_ops[5], &ops[1]);
            assert_eq!(&test_ops[7], &ops[2]);
            assert_eq!(3, ops.len());
        });
    }
}
