//! Leaving out the ops of a bundle that a document already has.

use std::collections::BTreeMap;

use crate::actor::ActorTable;
use crate::op_set2::op::Op;
use crate::op_set2::types::{ActorIdx, KeyRef};
use crate::op_set2::OpSet;
use crate::types::{ObjId, OpId};
use crate::{ActorId, TextEncoding};

use super::ops::{ActorMap, OpWriter, UsedActors};
use super::{wire, BundleNext, OpColumns, ParseError};

impl BundleNext {
    /// Whether `ops`, which are this bundle's, are `known`, those of the same
    /// changes in a document.
    pub(crate) fn has_ops(&self, ops: &OpColumns, known: &(Vec<ActorId>, OpColumns)) -> bool {
        self.actors == known.0 && ops.is_like(&known.1)
    }

    /// `ops`, which are this bundle's, less those that `is_held`. What
    /// succeeded those has them as predecessors instead. `None` if the held
    /// ones are not `known`, those of the same changes in a document.
    pub(crate) fn without_held(
        &self,
        ops: &OpColumns,
        is_held: impl Fn(OpId) -> bool,
        known: &(Vec<ActorId>, OpColumns),
    ) -> Result<Option<OpColumns>, ParseError> {
        let actors = ActorTable::from_sorted(self.actors.clone())?;
        let mut held_actors = UsedActors::new(actors.len());
        for actor in &known.0 {
            match actors.lookup(actor) {
                Some(actor) => held_actors.include(ActorIdx::from(actor)),
                None => return Ok(None),
            }
        }
        let mut used = UsedActors::new(actors.len());
        (0..actors.len()).for_each(|actor| used.include(ActorIdx::from(actor)));
        let op_set =
            OpSet::from_columns(ops.cols.clone(), actors, TextEncoding::platform_default());
        let mut held = OpWriter::default();
        let mut kept = Kept {
            ops: OpWriter::default(),
            used,
            register: None,
            orphans: BTreeMap::new(),
        };

        let mut hints = Vec::new();
        let mut old_hints = ops.hints();
        let mut old_preds = ops.preds();
        let mut iter = op_set.iter();
        while let Some(op) = iter.try_next()? {
            let hint = old_hints.next().flatten();
            let mut preds = old_preds.next().ok_or(super::read::OPS_MISMATCH)??;
            kept.enter(op.obj, op.elemid_or_key());
            let (held_succ, new_succ): (Vec<_>, Vec<_>) = op.succ().partition(|s| is_held(*s));
            if is_held(op.id) {
                for succ in new_succ {
                    kept.orphans.entry(succ).or_default().push(op.id);
                }
                held.add(op, &preds, &held_succ, &mut held_actors);
                continue;
            }
            preds.extend(kept.orphans.remove(&op.id).into_iter().flatten());
            preds.sort_unstable();
            hints.extend(hint.map(|hint| (kept.ops.rows, hint as u64)));
            kept.ops.add(op, &preds, &new_succ, &mut kept.used);
        }
        kept.leave();

        let held_actors = held_actors.number();
        let held = self.load_ops(held, &held_actors, std::iter::empty())?;
        if held_actors.table.len() != known.0.len() || !held.is_like(&known.1) {
            return Ok(None);
        }
        let new = self.load_ops(kept.ops, &kept.used.number(), hints.into_iter())?;
        Ok(Some(new))
    }

    fn load_ops(
        &self,
        ops: OpWriter<'_>,
        actors: &ActorMap,
        hints: impl Iterator<Item = (usize, u64)>,
    ) -> Result<OpColumns, ParseError> {
        let rows = ops.rows;
        let section = wire::write_section(&wire::OP_COLS, rows, &ops.finish(actors, hints));
        OpColumns::load(rows, section, self.actors.len())
    }
}

struct Kept<'a> {
    ops: OpWriter<'a>,
    used: UsedActors,
    register: Option<(ObjId, KeyRef<'a>)>,
    /// Ops yet to come, each with those left out that it succeeds.
    orphans: BTreeMap<OpId, Vec<OpId>>,
}

impl<'a> Kept<'a> {
    fn enter(&mut self, obj: ObjId, key: KeyRef<'a>) {
        if !matches!(&self.register, Some((o, k)) if *o == obj && *k == key) {
            self.leave();
            self.register = Some((obj, key));
        }
    }

    /// Ops that did not come among those with the same key are deletes, which
    /// have no row until they have a predecessor outside the bundle.
    fn leave(&mut self) {
        let Some((obj, key)) = self.register.take() else {
            return;
        };
        for (id, preds) in std::mem::take(&mut self.orphans) {
            let delete = Op::del(id, obj, key.clone());
            self.ops.add(delete, &preds, &[], &mut self.used);
        }
    }
}
