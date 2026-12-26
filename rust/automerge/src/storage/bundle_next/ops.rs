//! A bundle's op columns.

use crate::op_set2::meta::ValueMeta;
use crate::op_set2::op::Op;
use crate::op_set2::types::{Action, ActorIdx};
use crate::types::OpId;

use super::write::column;

#[derive(Default)]
pub(crate) struct OpWriter<'a> {
    pub(crate) rows: usize,
    pub(crate) pred_count: hexane::Encoder<'a, u32>,
    pub(crate) pred_actor: hexane::Encoder<'a, ActorIdx>,
    pub(crate) pred_ctr: hexane::DeltaEncoder<'a, i64>,
    pub(crate) obj_actor: hexane::Encoder<'a, Option<ActorIdx>>,
    pub(crate) obj_ctr: hexane::Encoder<'a, Option<u64>>,
    pub(crate) key_str: hexane::Encoder<'a, Option<String>>,
    pub(crate) id_actor: hexane::Encoder<'a, ActorIdx>,
    pub(crate) id_ctr: hexane::DeltaEncoder<'a, Option<i64>>,
    pub(crate) insert: hexane::Encoder<'a, bool>,
    pub(crate) action: hexane::Encoder<'a, Action>,
    pub(crate) value_meta: hexane::Encoder<'a, ValueMeta>,
    pub(crate) value: Vec<u8>,
    pub(crate) key_actor: hexane::Encoder<'a, Option<ActorIdx>>,
    pub(crate) key_ctr: hexane::DeltaEncoder<'a, Option<i64>>,
    pub(crate) succ_count: hexane::Encoder<'a, u32>,
    pub(crate) succ_actor: hexane::Encoder<'a, ActorIdx>,
    pub(crate) succ_ctr: hexane::DeltaEncoder<'a, i64>,
    pub(crate) expand: hexane::Encoder<'a, bool>,
    pub(crate) mark_name: hexane::Encoder<'a, Option<String>>,
}

impl<'a> OpWriter<'a> {
    /// `preds` and `succ` are ascending, `preds` not members and `succ` all
    /// members.
    pub(super) fn add(
        &mut self,
        op: Op<'a>,
        preds: &[OpId],
        succ: &[OpId],
        actors: &mut UsedActors,
    ) {
        let mut used = |a: ActorIdx| {
            actors.include(a);
            a
        };
        self.rows += 1;
        self.pred_count.append(preds.len() as u32);
        for p in preds {
            self.pred_actor.append(used(p.actoridx()));
            self.pred_ctr.append(p.icounter());
        }
        self.succ_count.append(succ.len() as u32);
        for s in succ {
            self.succ_actor.append(s.actoridx());
            self.succ_ctr.append(s.icounter());
        }
        self.obj_actor.append(op.obj.actor().map(&mut used));
        self.obj_ctr.append(op.obj.counter());
        self.key_str
            .append_owned(op.key.key_str().map(|s| s.into_owned()));
        self.id_actor.append(op.id.actoridx());
        self.id_ctr.append(Some(op.id.icounter()));
        self.insert.append(op.insert);
        self.action.append(op.action);
        self.value_meta.append(op.value.meta());
        if let Some(bytes) = op.value.to_raw() {
            self.value.extend_from_slice(&bytes);
        }
        self.key_actor.append(op.key.actor().map(used));
        self.key_ctr.append(op.key.icounter());
        self.expand.append(op.expand);
        self.mark_name.append(op.mark_name);
    }

    /// In the order of [`super::wire::OP_COLS`]. `hints` are of ascending rows.
    pub(super) fn finish(
        self,
        actors: &ActorMap,
        hints: impl Iterator<Item = (usize, u64)>,
    ) -> Vec<Vec<u8>> {
        let actor = |a| actors.get(a);
        let opt_actor = |a: Option<ActorIdx>| a.map(actor);
        let mut hint = hexane::DeltaEncoder::<Option<i64>>::default();
        let mut next = 0;
        for (row, value) in hints {
            if row > next {
                hint.append_n(None, row - next);
            }
            hint.append(Some(value as i64));
            next = row + 1;
        }
        if self.rows > next {
            hint.append_n(None, self.rows - next);
        }
        vec![
            column(|out| self.obj_actor.save_to_and_remap(out, opt_actor)),
            column(|out| self.obj_ctr.save_to(out)),
            column(|out| self.key_str.save_to(out)),
            column(|out| self.id_actor.save_to_and_remap(out, actor)),
            column(|out| self.id_ctr.save_to(out)),
            column(|out| self.insert.save_to(out)),
            column(|out| self.action.save_to(out)),
            column(|out| self.value_meta.save_to(out)),
            self.value,
            column(|out| self.pred_count.save_to(out)),
            column(|out| self.pred_actor.save_to_and_remap(out, actor)),
            column(|out| self.pred_ctr.save_to(out)),
            column(|out| self.key_actor.save_to_and_remap(out, opt_actor)),
            column(|out| self.key_ctr.save_to(out)),
            column(|out| hint.save_to(out)),
            column(|out| self.succ_count.save_to(out)),
            column(|out| self.succ_actor.save_to_and_remap(out, actor)),
            column(|out| self.succ_ctr.save_to(out)),
            column(|out| self.expand.save_to(out)),
            column(|out| self.mark_name.save_to(out)),
        ]
    }
}

/// The actors a bundle refers to, by the document's indexes.
pub(crate) struct UsedActors(Vec<bool>);

impl UsedActors {
    pub(super) fn new(num_actors: usize) -> Self {
        UsedActors(vec![false; num_actors])
    }

    pub(crate) fn include(&mut self, actor: ActorIdx) {
        self.0[usize::from(actor)] = true;
    }

    pub(super) fn is_every(&self) -> bool {
        !self.0.contains(&false)
    }

    /// Numbers them in the document's order.
    pub(super) fn number(self) -> ActorMap {
        let mut map = ActorMap {
            table: Vec::new(),
            index: Vec::with_capacity(self.0.len()),
        };
        for (actor, used) in self.0.into_iter().enumerate() {
            map.index.push(ActorIdx::from(map.table.len()));
            if used {
                map.table.push(actor);
            }
        }
        map
    }
}

pub(super) struct ActorMap {
    /// The document's index of each.
    pub(super) table: Vec<usize>,
    index: Vec<ActorIdx>,
}

impl ActorMap {
    /// The bundle's index of the document's `actor`.
    pub(super) fn get(&self, actor: ActorIdx) -> ActorIdx {
        self.index[usize::from(actor)]
    }
}
