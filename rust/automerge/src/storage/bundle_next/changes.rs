//! A bundle's change columns.

use crate::op_set2::meta::ValueMeta;
use crate::op_set2::types::ActorIdx;

use super::ops::ActorMap;
use super::write::column;

#[derive(Default)]
pub(crate) struct ChangeWriter<'a> {
    pub(crate) actor: RunEncoder<'a, ActorIdx>,
    pub(crate) seq: DeltaRunEncoder<'a>,
    pub(crate) max_op: DeltaRunEncoder<'a>,
    pub(crate) num_ops: RunEncoder<'a, u64>,
    pub(crate) timestamp: DeltaRunEncoder<'a>,
    pub(crate) dep_count: RunEncoder<'a, u32>,
    pub(crate) deps: DeltaRunEncoder<'a>,
    pub(crate) message: RunEncoder<'a, Option<String>>,
    pub(crate) extra_meta: RunEncoder<'a, ValueMeta>,
    pub(crate) extra: Vec<u8>,
}

impl ChangeWriter<'_> {
    /// In the order of [`super::wire::CHANGE_COLS`].
    pub(super) fn finish(self, actors: &ActorMap) -> Vec<Vec<u8>> {
        let actor = self.actor.finish();
        vec![
            column(|out| actor.save_to_and_remap(out, |a| actors.get(a))),
            column(|out| self.seq.finish().save_to(out)),
            column(|out| self.max_op.finish().save_to(out)),
            column(|out| self.num_ops.finish().save_to(out)),
            column(|out| self.timestamp.finish().save_to(out)),
            column(|out| self.dep_count.finish().save_to(out)),
            column(|out| self.deps.finish().save_to(out)),
            column(|out| self.message.finish().save_to(out)),
            column(|out| self.extra_meta.finish().save_to(out)),
            self.extra,
        ]
    }
}

/// Gathers runs, since encoders take a run much faster than its values one by one.
pub(crate) struct RunEncoder<'a, T: hexane::RleValue> {
    encoder: hexane::encoder::RleEncoder<'a, T, hexane::Leb128>,
    run: Option<(T::Get<'a>, usize)>,
}

impl<T: hexane::RleValue> Default for RunEncoder<'_, T> {
    fn default() -> Self {
        RunEncoder {
            encoder: hexane::encoder::RleEncoder::new(),
            run: None,
        }
    }
}

impl<'a, T: hexane::RleValue> RunEncoder<'a, T> {
    pub(crate) fn append(&mut self, value: T::Get<'a>) {
        self.append_n(value, 1);
    }

    pub(crate) fn append_n(&mut self, value: T::Get<'a>, n: usize) {
        match &mut self.run {
            Some((v, count)) if *v == value => *count += n,
            run => {
                if let Some((v, count)) = run.replace((value, n)) {
                    self.encoder.append_n(v, count);
                }
            }
        }
    }

    fn finish(mut self) -> hexane::encoder::RleEncoder<'a, T, hexane::Leb128> {
        if let Some((v, count)) = self.run {
            self.encoder.append_n(v, count);
        }
        self.encoder
    }
}

#[derive(Default)]
pub(crate) struct DeltaRunEncoder<'a> {
    encoder: hexane::DeltaEncoder<'a, i64>,
    last: Option<i64>,
    run: Option<hexane::DeltaRun>,
}

impl<'a> DeltaRunEncoder<'a> {
    pub(crate) fn append(&mut self, value: i64) {
        let Some(last) = self.last.replace(value) else {
            return self.encoder.append(value);
        };
        let delta = Some(value - last);
        match &mut self.run {
            Some(run) if run.delta == delta => run.count += 1,
            run => {
                let new = hexane::DeltaRun {
                    prefix: last,
                    delta,
                    count: 1,
                };
                if let Some(done) = run.replace(new) {
                    self.encoder.append_run(done);
                }
            }
        }
    }

    fn finish(mut self) -> hexane::DeltaEncoder<'a, i64> {
        if let Some(run) = self.run {
            self.encoder.append_run(run);
        }
        self.encoder
    }
}
