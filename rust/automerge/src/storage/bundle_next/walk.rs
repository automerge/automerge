//! Sorting a document's ops into bundles.

use std::collections::HashMap;
use std::ops::Range;

use crate::change_graph::Members;
use crate::hash_retention::HashRetention;
use crate::op_set2::op::Op;
use crate::op_set2::op_set::{OpIter, RowCopier, RowRun, RowRuns, Steps};
use crate::op_set2::types::KeyRef;
use crate::op_set2::{OpSet, ReadOpError};
use crate::types::{ElemId, ObjId, OpId};

use super::hint::{Rows, Target};
use super::ops::{OpWriter, UsedActors};

/// Rows this close to ones that matter are read through, not sought past.
const GAP: usize = 64;
/// Fewer rows than this are quicker to read whole than column by column.
const MIN_COPY: usize = 8;

pub(super) struct BundleOps<'a> {
    pub(super) actors: UsedActors,
    pub(super) ops: OpWriter<'a>,
    /// The elements outside the bundle that its ops are placed by.
    pub(super) targets: Vec<Target>,
    /// Where the document has the members' ops.
    pub(super) rows: Rows,
    group: Option<KeyGroup<'a>>,
    /// The non-members in `group` that each member yet to come succeeds.
    preds: HashMap<OpId, Vec<OpId>>,
}

/// The ops a delete's preds are among.
struct KeyGroup<'a> {
    obj: ObjId,
    key: KeyRef<'a>,
    /// The first of the preds.
    row: usize,
}

impl<'a> BundleOps<'a> {
    pub(super) fn new(actors: UsedActors) -> Self {
        BundleOps {
            actors,
            ops: OpWriter::default(),
            targets: Vec::new(),
            rows: Rows::default(),
            group: None,
            preds: HashMap::new(),
        }
    }

    fn add(&mut self, op: Op<'a>, preds: &[OpId], succ: &[OpId]) {
        self.ops.add(op, preds, succ, &mut self.actors);
    }
}

struct Owners {
    by_actor: Vec<Vec<Span>>,
}

/// The ops of one actor from `first` to `last` are all in `bundle`.
struct Span {
    first: u64,
    last: u64,
    bundle: usize,
}

impl Owners {
    /// No two of `sets` may share a member.
    fn new<H: HashRetention>(sets: &[&Members<'_, H>], num_actors: usize) -> Self {
        let mut changes: Vec<Vec<_>> = (0..num_actors).map(|_| Vec::new()).collect();
        for (bundle, members) in sets.iter().enumerate() {
            for (actor, seq, first, last) in members.op_spans() {
                changes[actor].push((seq, first, last, bundle));
            }
        }
        let join = |mut changes: Vec<(u64, u64, u64, usize)>| {
            changes.sort_unstable();
            let mut spans: Vec<Span> = Vec::new();
            let mut last_seq = 0;
            for (seq, first, last, bundle) in changes {
                match spans.last_mut() {
                    Some(span) if span.bundle == bundle && last_seq + 1 == seq => span.last = last,
                    _ => spans.push(Span {
                        first,
                        last,
                        bundle,
                    }),
                }
                last_seq = seq;
            }
            spans
        };
        Owners {
            by_actor: changes.into_iter().map(join).collect(),
        }
    }

    fn find(&self, id: OpId) -> Option<usize> {
        let spans = &self.by_actor[id.actor()];
        let i = spans.partition_point(|s| s.last < id.counter());
        let span = spans.get(i).filter(|s| s.first <= id.counter())?;
        Some(span.bundle)
    }

    /// Where the first of `ids` goes, and how many of the first `max` go
    /// there too.
    fn find_run(&self, ids: &Steps, max: usize) -> (Option<usize>, usize) {
        let spans = &self.by_actor[ids.actor];
        let i = spans.partition_point(|s| s.last < ids.first);
        match spans.get(i) {
            Some(s) if s.first <= ids.first => (Some(s.bundle), ids.within(s.first, s.last, max)),
            next => {
                let low = i.checked_sub(1).map_or(0, |i| spans[i].last + 1);
                let high = next.map_or(u64::MAX, |s| s.first - 1);
                (None, ids.within(low, high, max))
            }
        }
    }

    fn counters(&self) -> Range<usize> {
        let spans = || self.by_actor.iter().flatten();
        let first = spans().map(|s| s.first).min().unwrap_or(0);
        let last = spans().map(|s| s.last).max().unwrap_or(0);
        first as usize..last as usize + 1
    }
}

/// Gives each of `bundles` the ops of its set, and the ops they succeed. No
/// two of `sets` may share a member.
pub(super) fn write_ops<'a, H: HashRetention>(
    op_set: &'a OpSet,
    sets: &[&Members<'_, H>],
    bundles: &mut [BundleOps<'a>],
) {
    let owners = Owners::new(sets, op_set.actors.len());
    let rows = op_set.ctr_ranges(owners.counters(), GAP);
    let mut walk = Walk {
        ops: op_set.iter(),
        copier: RowCopier::new(op_set),
        owners,
        bundles,
        to_copy: None,
        member_succ: Vec::new(),
    };
    walk.walk(op_set, rows)
        .expect("the document's own columns decode");
}

struct Walk<'a, 'b> {
    ops: OpIter<'a>,
    copier: RowCopier<'a>,
    owners: Owners,
    bundles: &'b mut [BundleOps<'a>],
    /// Rows of one bundle that are not written yet.
    to_copy: Option<(usize, Range<usize>)>,
    member_succ: Vec<OpId>,
}

impl<'a> Walk<'a, '_> {
    fn walk(&mut self, op_set: &'a OpSet, ranges: Vec<Range<usize>>) -> Result<(), ReadOpError> {
        for rows in ranges {
            let mut runs = op_set.row_runs(rows.start);
            let mut row = rows.start;
            while row < rows.end {
                let run = runs
                    .peek(rows.end - row)?
                    .ok_or(ReadOpError::MissingValue("id_actor"))?;
                let n = self.write_some(row, &run, &runs)?;
                runs.consume(&run, n)?;
                row += n;
            }
        }
        for bundle in 0..self.bundles.len() {
            self.end_group(bundle)?;
        }
        self.copy_waiting()
    }

    /// Writes the first rows of `run`, returning how many.
    fn write_some(
        &mut self,
        row: usize,
        run: &RowRun,
        runs: &RowRuns<'a>,
    ) -> Result<usize, ReadOpError> {
        let (owner, n) = self.owners.find_run(&run.id, run.count);
        let Some(bundle) = owner else {
            let unrelated = self.rows_with_succ(run, runs, n, |succ| succ.is_none())?;
            if unrelated == 0 {
                self.write_pred(row, run, runs)?;
            }
            return Ok(unrelated.max(1));
        };
        if !self.bundles[bundle].preds.is_empty() {
            self.write_row(row)?;
            return Ok(1);
        }
        let (key_owner, n) = match &run.key {
            Some(key) => self.owners.find_run(key, n),
            None => (owner, n),
        };
        if key_owner != owner {
            for row in row..row + n {
                self.write_row(row)?;
            }
            return Ok(n);
        }
        let whole = self.rows_with_succ(run, runs, n, |succ| succ == owner)?;
        if whole > 0 {
            self.copy_later(bundle, row..row + whole)?;
            return Ok(whole);
        }
        let n = self.rows_with_succ(run, runs, n, |succ| succ.is_none() || succ == owner)?;
        if n < MIN_COPY {
            self.write_row(row)?;
            return Ok(1);
        }
        self.copy_waiting()?;
        let Self {
            copier,
            owners,
            bundles,
            ..
        } = self;
        let to = &mut bundles[bundle];
        to.rows.push(row..row + n);
        copier.copy_keeping(row..row + n, &mut to.ops, &mut to.actors, |id| {
            owners.find(id) == owner
        });
        Ok(n)
    }

    /// How many of the first `n` rows of `run` have only successors whose
    /// owner `is_right`.
    fn rows_with_succ(
        &self,
        run: &RowRun,
        runs: &RowRuns<'a>,
        n: usize,
        is_right: impl Fn(Option<usize>) -> bool,
    ) -> Result<usize, ReadOpError> {
        let per_row = run.succ as usize;
        if per_row == 0 {
            return Ok(n);
        }
        let mut succ = runs.succ();
        let mut right = 0;
        while right < n * per_row {
            let (ids, count) = succ.next_run(n * per_row - right)?;
            let (owner, same) = self.owners.find_run(&ids, count);
            if !is_right(owner) {
                break;
            }
            right += same;
            if same < count {
                break;
            }
        }
        Ok(right / per_row)
    }

    fn copy_later(&mut self, bundle: usize, rows: Range<usize>) -> Result<(), ReadOpError> {
        match &mut self.to_copy {
            Some((to, waiting)) if *to == bundle && waiting.end == rows.start => {
                waiting.end = rows.end;
            }
            _ => {
                self.copy_waiting()?;
                self.to_copy = Some((bundle, rows));
            }
        }
        Ok(())
    }

    fn copy_waiting(&mut self) -> Result<(), ReadOpError> {
        let Some((bundle, rows)) = self.to_copy.take() else {
            return Ok(());
        };
        let to = &mut self.bundles[bundle];
        to.rows.push(rows.clone());
        if rows.len() < MIN_COPY && rows.start >= self.ops.pos() {
            for row in rows {
                let op = read(&mut self.ops, row)?;
                self.member_succ.clear();
                self.member_succ.extend(op.succ());
                to.add(op, &[], &self.member_succ);
            }
        } else {
            self.copier.copy(rows, &mut to.ops, &mut to.actors);
        }
        Ok(())
    }

    /// Ends the wait of rows that come before what `bundle` is given next.
    fn copy_waiting_for(&mut self, bundle: usize) -> Result<(), ReadOpError> {
        match &self.to_copy {
            Some((to, _)) if *to == bundle => self.copy_waiting(),
            _ => Ok(()),
        }
    }

    /// The first row of `run`, which no bundle has but some member succeeds.
    fn write_pred(
        &mut self,
        row: usize,
        run: &RowRun,
        runs: &RowRuns<'a>,
    ) -> Result<(), ReadOpError> {
        let key = match &run.key {
            _ if run.insert => ElemId(run.id.nth(0)),
            Some(key) => ElemId(key.nth(0)),
            // a map key, or an element of the wrong kind of object
            None => return self.write_row(row),
        };
        let mut succ = runs.succ();
        let mut left = run.succ as usize;
        while left > 0 {
            let (ids, count) = succ.next_run(left)?;
            for i in 0..count {
                self.add_pred(row, run.obj, KeyRef::Seq(key), run.id.nth(0), ids.nth(i))?;
            }
            left -= count;
        }
        Ok(())
    }

    fn write_row(&mut self, row: usize) -> Result<(), ReadOpError> {
        self.copy_waiting()?;
        let op = read(&mut self.ops, row)?;
        let owner = self.owners.find(op.id);
        let mut member_succ = std::mem::take(&mut self.member_succ);
        member_succ.clear();
        for succ in op.succ() {
            match self.owners.find(succ) {
                None => {}
                bundle if bundle == owner => member_succ.push(succ),
                Some(_) => self.add_pred(row, op.obj, op.elemid_or_key(), op.id, succ)?,
            }
        }
        if let Some(bundle) = owner {
            let mut preds = Vec::new();
            if !self.bundles[bundle].preds.is_empty() {
                self.enter_group(bundle, row, op.obj, op.elemid_or_key())?;
                preds = self.bundles[bundle]
                    .preds
                    .remove(&op.id)
                    .unwrap_or_default();
            }
            self.note_target(bundle, op.obj, &op.key, row);
            let to = &mut self.bundles[bundle];
            to.rows.push(row..row + 1);
            to.add(op, &preds, &member_succ);
        }
        self.member_succ = member_succ;
        Ok(())
    }

    /// Notes that `succ`, if it is a member of a bundle, succeeds `pred`,
    /// which is not in it.
    fn add_pred(
        &mut self,
        row: usize,
        obj: ObjId,
        key: KeyRef<'a>,
        pred: OpId,
        succ: OpId,
    ) -> Result<(), ReadOpError> {
        let Some(bundle) = self.owners.find(succ) else {
            return Ok(());
        };
        self.enter_group(bundle, row, obj, key)?;
        let preds = &mut self.bundles[bundle].preds;
        preds.entry(succ).or_default().push(pred);
        Ok(())
    }

    fn enter_group(
        &mut self,
        bundle: usize,
        row: usize,
        obj: ObjId,
        key: KeyRef<'a>,
    ) -> Result<(), ReadOpError> {
        let group = &self.bundles[bundle].group;
        if !group.as_ref().is_some_and(|g| g.obj == obj && g.key == key) {
            self.end_group(bundle)?;
            self.bundles[bundle].group = Some(KeyGroup { obj, key, row });
        }
        Ok(())
    }

    /// A member that succeeds a non-member but was not among the ops is a
    /// delete.
    fn end_group(&mut self, bundle: usize) -> Result<(), ReadOpError> {
        let Some(group) = self.bundles[bundle].group.take() else {
            return Ok(());
        };
        if self.bundles[bundle].preds.is_empty() {
            return Ok(());
        }
        self.copy_waiting_for(bundle)?;
        // Draining would take as long as for the most there ever were.
        let mut deletes: Vec<_> = std::mem::take(&mut self.bundles[bundle].preds)
            .into_iter()
            .collect();
        deletes.sort_unstable();
        for (id, preds) in deletes {
            self.note_target(bundle, group.obj, &group.key, group.row + 1);
            let delete = Op::del(id, group.obj, group.key.clone());
            self.bundles[bundle].add(delete, &preds, &[]);
        }
        Ok(())
    }

    /// To be called before the op that `key` places is added. `before` is a
    /// row after the element's.
    fn note_target(&mut self, bundle: usize, obj: ObjId, key: &KeyRef<'_>, before: usize) {
        if let KeyRef::Seq(elem) = key {
            if !elem.is_head() && self.owners.find(elem.0) != Some(bundle) {
                let to = &mut self.bundles[bundle];
                to.targets.push(Target {
                    row: to.ops.rows,
                    obj,
                    elem: elem.0,
                    before,
                });
            }
        }
    }
}

fn read<'a>(ops: &mut OpIter<'a>, row: usize) -> Result<Op<'a>, ReadOpError> {
    ops.try_nth(row - ops.pos())?
        .ok_or(ReadOpError::MissingValue("op"))
}
