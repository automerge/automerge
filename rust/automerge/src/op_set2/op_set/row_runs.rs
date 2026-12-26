use std::ops::Range;

use super::run_head::{Rle, RunHead};
use super::{MappedIter, OpSet, ReadOpError};
use crate::op_set2::types::ActorIdx;
use crate::types::{ObjId, OpId};

/// `actor` with counters `first, first + step, …`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Steps {
    pub(crate) actor: usize,
    pub(crate) first: u64,
    pub(crate) step: i64,
}

impl Steps {
    pub(crate) fn nth(&self, i: usize) -> OpId {
        let ctr = self.first as i64 + self.step * i as i64;
        OpId::new(ctr as u64, self.actor)
    }

    /// The first counter must be in `low..=high`.
    pub(crate) fn within(&self, low: u64, high: u64, max: usize) -> usize {
        let room = match self.step {
            0 => return max,
            1 => high - self.first,
            step if step > 0 => (high - self.first) / step as u64,
            step => (self.first - low) / step.unsigned_abs(),
        };
        max.min(room.saturating_add(1) as usize)
    }
}

/// Consecutive rows of one object sharing an id actor, a key element
/// actor, an insert flag and a successor count, whose id and key element
/// counters each step evenly.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RowRun {
    pub(crate) count: usize,
    pub(crate) obj: ObjId,
    pub(crate) insert: bool,
    pub(crate) id: Steps,
    /// `None` for a map key or the list head
    pub(crate) key: Option<Steps>,
    pub(crate) succ: u32,
}

type ActorHead<'a, T> = RunHead<Rle<'a, T, MappedIter<'a, T>>>;

pub(crate) struct RowRuns<'a> {
    obj_actor: ActorHead<'a, Option<ActorIdx>>,
    obj_ctr: RunHead<Rle<'a, Option<u32>, hexane::Iter<'a, Option<u32>>>>,
    insert: RunHead<Rle<'a, bool, hexane::Iter<'a, bool>>>,
    id_actor: ActorHead<'a, ActorIdx>,
    id_ctr: RunHead<hexane::DeltaIter<'a, u32>>,
    key_actor: ActorHead<'a, Option<ActorIdx>>,
    key_ctr: RunHead<hexane::DeltaIter<'a, Option<u32>>>,
    succ_count: RunHead<Rle<'a, u32, hexane::Iter<'a, u32>>>,
    succ: SuccRuns<'a>,
}

#[derive(Clone)]
pub(crate) struct SuccRuns<'a> {
    actor: ActorHead<'a, ActorIdx>,
    ctr: RunHead<hexane::DeltaIter<'a, u32>>,
}

impl OpSet {
    pub(crate) fn row_runs(&self, start: usize) -> RowRuns<'_> {
        let c = &self.cols;
        let rows = start..self.len();
        let entries = c.succ_count.get_prefix(start) as usize..c.succ_actor.len();
        RowRuns {
            obj_actor: RunHead::rle(c.obj_actor.iter_range(rows.clone()), "obj_actor"),
            obj_ctr: RunHead::rle(c.obj_ctr.iter_range(rows.clone()), "obj_ctr"),
            insert: RunHead::rle(c.insert.values().iter_range(rows.clone()), "insert"),
            id_actor: RunHead::rle(c.id_actor.iter_range(rows.clone()), "id_actor"),
            id_ctr: RunHead::new(c.id_ctr.iter_range(rows.clone()), "id_ctr"),
            key_actor: RunHead::rle(c.key_actor.iter_range(rows.clone()), "key_actor"),
            key_ctr: RunHead::new(c.key_ctr.iter_range(rows.clone()), "key_ctr"),
            succ_count: RunHead::rle(c.succ_count.values().iter_range(rows), "succ_count"),
            succ: SuccRuns {
                actor: RunHead::rle(c.succ_actor.iter_range(entries.clone()), "succ_actor"),
                ctr: RunHead::new(c.succ_ctr.iter_range(entries), "succ_ctr"),
            },
        }
    }
}

fn first_of(run: &hexane::DeltaRun, name: &'static str) -> Result<(u64, i64), ReadOpError> {
    let step = run.delta.ok_or(ReadOpError::MissingValue(name))?;
    let first = run.prefix + step;
    if first < 0 {
        return Err(ReadOpError::InvalidOpId("negative counter".to_string()));
    }
    Ok((first as u64, step))
}

impl<'a> RowRuns<'a> {
    pub(crate) fn peek(&mut self, max: usize) -> Result<Option<RowRun>, ReadOpError> {
        let Some(id_actor) = self.id_actor.peek()? else {
            return Ok(None);
        };
        let id_ctr = self.id_ctr.peek_some()?;
        let key_actor = self.key_actor.peek_some()?;
        let key_ctr = self.key_ctr.peek_some()?;
        let succ = self.succ_count.peek_some()?;
        let obj_actor = self.obj_actor.peek_some()?;
        let obj_ctr = self.obj_ctr.peek_some()?;
        let insert = self.insert.peek_some()?;
        let obj = ObjId::load(obj_ctr.value.map(u64::from), obj_actor.value)
            .ok_or(ReadOpError::MissingValue("obj"))?;
        let count = max
            .min(obj_actor.count)
            .min(obj_ctr.count)
            .min(insert.count)
            .min(id_actor.count)
            .min(id_ctr.count)
            .min(key_actor.count)
            .min(key_ctr.count)
            .min(succ.count);
        let (first, step) = first_of(&id_ctr, "id_ctr")?;
        let id = Steps {
            actor: usize::from(id_actor.value),
            first,
            step,
        };
        let key = match key_actor.value {
            Some(actor) => {
                let (first, step) = first_of(&key_ctr, "key_ctr")?;
                Some(Steps {
                    actor: usize::from(actor),
                    first,
                    step,
                })
            }
            None => None,
        };
        Ok(Some(RowRun {
            count,
            obj,
            insert: insert.value,
            id,
            key,
            succ: succ.value,
        }))
    }

    pub(crate) fn consume(&mut self, run: &RowRun, n: usize) -> Result<(), ReadOpError> {
        self.obj_actor.consume(n);
        self.obj_ctr.consume(n);
        self.insert.consume(n);
        self.id_actor.consume(n);
        self.id_ctr.consume(n);
        self.key_actor.consume(n);
        self.key_ctr.consume(n);
        self.succ_count.consume(n);
        self.succ.skip(n * run.succ as usize)
    }

    pub(crate) fn succ(&self) -> SuccRuns<'a> {
        self.succ.clone()
    }
}

impl SuccRuns<'_> {
    pub(crate) fn next_run(&mut self, max: usize) -> Result<(Steps, usize), ReadOpError> {
        let actor = self.actor.peek_some()?;
        let ctr = self.ctr.peek_some()?;
        let count = max.min(actor.count).min(ctr.count);
        let (first, step) = first_of(&ctr, "succ_ctr")?;
        self.actor.consume(count);
        self.ctr.consume(count);
        let steps = Steps {
            actor: usize::from(actor.value),
            first,
            step,
        };
        Ok((steps, count))
    }

    fn skip(&mut self, n: usize) -> Result<(), ReadOpError> {
        self.actor.skip(n)?;
        self.ctr.skip(n)
    }
}

/// Rows `row..row + count` whose ids step evenly.
#[derive(Clone, Copy, Debug)]
pub(crate) struct IdRun {
    pub(crate) row: usize,
    pub(crate) count: usize,
    id: Steps,
}

impl IdRun {
    pub(crate) fn actor(&self) -> usize {
        self.id.actor
    }

    /// The counter of the first id, and whether none after it is lower.
    pub(crate) fn first(&self) -> (u64, bool) {
        (self.id.first, self.id.step >= 0)
    }

    pub(crate) fn covered(&self, n: usize, limit: u32) -> usize {
        count_at_most(self.id.first, self.id.step, n, u64::from(limit))
    }
}

impl OpSet {
    pub(crate) fn id_runs(&self, rows: Range<usize>) -> Result<Vec<IdRun>, ReadOpError> {
        let mut actor = RunHead::rle(self.cols.id_actor.iter_range(rows.clone()), "id_actor");
        let mut ctr = RunHead::new(self.cols.id_ctr.iter_range(rows.clone()), "id_ctr");
        let mut runs = Vec::new();
        let mut row = rows.start;
        while row < rows.end {
            let a = actor.peek_some()?;
            let c = ctr.peek_some()?;
            let count = (rows.end - row).min(a.count).min(c.count);
            let (first, step) = first_of(&c, "id_ctr")?;
            runs.push(IdRun {
                row,
                count,
                id: Steps {
                    actor: usize::from(a.value),
                    first,
                    step,
                },
            });
            actor.consume(count);
            ctr.consume(count);
            row += count;
        }
        Ok(runs)
    }
}

fn count_at_most(first: u64, step: i64, n: usize, limit: u64) -> usize {
    match step {
        _ if first > limit && step >= 0 => 0,
        0 => n,
        1 => n.min((limit - first) as usize + 1),
        s if s > 0 => n.min(((limit - first) / s as u64) as usize + 1),
        _ if first <= limit => n,
        s => {
            let over = (first - limit).div_ceil(s.unsigned_abs());
            n.saturating_sub(over as usize)
        }
    }
}
