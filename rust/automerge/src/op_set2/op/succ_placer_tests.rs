use super::{SuccCursors, SuccInsert, SuccPlacer};
use crate::op_set2::op_set::MappedIter;
use crate::op_set2::types::ActorIdx;
use crate::types::OpId;
use proptest::prelude::*;

const POS: usize = 7;

/// Columns holding one op's existing successors.
struct Fixture {
    actors: hexane::Column<ActorIdx>,
    counters: hexane::DeltaColumn<u32>,
    incs: hexane::Column<Option<i64>>,
    len: usize,
}

impl Fixture {
    fn new(succs: &[OpId]) -> Self {
        Self {
            actors: hexane::Column::from_values(succs.iter().map(|s| s.actoridx()).collect()),
            counters: hexane::DeltaColumn::from_values(
                succs.iter().map(|s| s.counter() as u32).collect(),
            ),
            incs: hexane::Column::fill(succs.len(), None),
            len: succs.len(),
        }
    }

    fn cursors(&self) -> SuccCursors<'_> {
        SuccCursors {
            len: self.len,
            succ_actor: MappedIter::raw(self.actors.iter()),
            succ_counter: self.counters.iter(),
            inc_values: self.incs.iter(),
        }
    }

    fn placed(&self, incoming: &[Incoming]) -> Vec<SuccInsert> {
        let mut placer = SuccPlacer::new(POS, self.cursors());
        incoming
            .iter()
            .map(|&(id, inc, masked)| placer.place(id, inc, masked))
            .collect()
    }

    fn one_by_one(&self, incoming: &[Incoming]) -> Vec<SuccInsert> {
        incoming
            .iter()
            .map(|&(id, inc, masked)| self.cursors().add_succ(POS, id, inc, masked))
            .collect()
    }
}

type Incoming = (OpId, Option<i64>, bool);

fn ids(pairs: &[(u64, usize)]) -> Vec<OpId> {
    pairs.iter().map(|&(c, a)| OpId::new(c, a)).collect()
}

fn increments(ids: &[OpId]) -> Vec<Incoming> {
    ids.iter().map(|&id| (id, Some(1), false)).collect()
}

fn sub_positions(inserts: &[SuccInsert]) -> Vec<usize> {
    inserts.iter().map(|i| i.sub_pos).collect()
}

#[test]
fn interleaved_incoming_lands_between_existing() {
    let fx = Fixture::new(&ids(&[(1, 0), (3, 0), (5, 0)]));
    let incoming = increments(&ids(&[(0, 1), (2, 1), (4, 1), (6, 1)]));

    let got = fx.placed(&incoming);

    assert_eq!(sub_positions(&got), vec![0, 1, 2, 3]);
    assert_eq!(got, fx.one_by_one(&incoming));
}

#[test]
fn incoming_after_all_existing_appends() {
    let fx = Fixture::new(&ids(&[(1, 0), (3, 0), (5, 0)]));
    let incoming = increments(&ids(&[(6, 0), (7, 0), (8, 1)]));

    let got = fx.placed(&incoming);

    assert_eq!(sub_positions(&got), vec![3, 3, 3]);
    assert!(got.iter().all(|i| i.len == 3 && i.pos == POS));
    assert_eq!(got, fx.one_by_one(&incoming));
}

#[test]
fn empty_existing_puts_everything_at_zero() {
    let fx = Fixture::new(&[]);
    let incoming = increments(&ids(&[(2, 0), (4, 0)]));

    let got = fx.placed(&incoming);

    assert_eq!(sub_positions(&got), vec![0, 0]);
    assert!(got.iter().all(|i| i.len == 0));
    assert_eq!(got, fx.one_by_one(&incoming));
}

#[test]
fn same_counter_orders_by_actor() {
    let fx = Fixture::new(&ids(&[(4, 1)]));
    let incoming = increments(&ids(&[(4, 0), (4, 2)]));

    let got = fx.placed(&incoming);

    assert_eq!(sub_positions(&got), vec![0, 1]);
    assert_eq!(got, fx.one_by_one(&incoming));
}

#[test]
fn increments_and_mask_flags_pass_through() {
    let fx = Fixture::new(&ids(&[(1, 0)]));
    let incoming = vec![
        (OpId::new(2, 0), Some(5), false),
        (OpId::new(3, 0), None, false),
        (OpId::new(4, 0), Some(7), true),
    ];

    let got = fx.placed(&incoming);

    let flags: Vec<_> = got.iter().map(|i| (i.id, i.inc, i.masked)).collect();
    assert_eq!(flags, incoming);
    assert_eq!(got, fx.one_by_one(&incoming));
}

/// Strictly ascending ids from a small space, so collisions with and
/// interleavings among existing successors are common.
fn sorted_ids() -> impl Strategy<Value = Vec<OpId>> {
    proptest::collection::btree_set((0u64..40, 0usize..3), 0..24)
        .prop_map(|set| set.into_iter().map(|(c, a)| OpId::new(c, a)).collect())
}

proptest! {
    #[test]
    fn placer_matches_add_succ_per_item(existing in sorted_ids(), new in sorted_ids()) {
        // incoming ids are new ops, so never existing successors
        let new: Vec<OpId> = new.into_iter().filter(|i| !existing.contains(i)).collect();
        let fx = Fixture::new(&existing);
        let incoming: Vec<Incoming> = new
            .iter()
            .enumerate()
            .map(|(i, &id)| (id, (i % 3 != 0).then_some(i as i64), i % 4 == 0))
            .collect();

        prop_assert_eq!(fx.placed(&incoming), fx.one_by_one(&incoming));
    }
}
