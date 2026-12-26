//! Lower bounds on where a bundle's ops go, which spare who applies it the
//! search for the elements they are placed by.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use rustc_hash::FxHashMap;

use crate::clock::Clock;
use crate::op_set2::op_set::IdRun;
use crate::op_set2::OpSet;
use crate::types::{ObjId, OpId};

/// Row ranges, ascending.
#[derive(Default)]
pub(super) struct Rows {
    /// Each with how many rows the ones before it hold.
    ranges: Vec<(Range<usize>, usize)>,
}

impl Rows {
    pub(super) fn push(&mut self, rows: Range<usize>) {
        let held = match self.ranges.last_mut() {
            Some((last, _)) if last.end == rows.start => {
                last.end = rows.end;
                return;
            }
            Some((last, before)) => *before + last.len(),
            None => 0,
        };
        self.ranges.push((rows, held));
    }

    fn count_before(&self, row: usize) -> usize {
        let i = self.ranges.partition_point(|(rows, _)| rows.start < row);
        match i.checked_sub(1).map(|i| &self.ranges[i]) {
            Some((rows, before)) => before + rows.end.min(row) - rows.start,
            None => 0,
        }
    }
}

/// An element outside a bundle that places one of its ops.
pub(super) struct Target {
    /// The op's row in the bundle.
    pub(super) row: usize,
    pub(super) obj: ObjId,
    pub(super) elem: OpId,
    /// A document row after the element's.
    pub(super) before: usize,
}

pub(super) struct Request<'a> {
    pub(super) targets: &'a [Target],
    pub(super) rows: &'a Rows,
    /// The members and all they build on; `None` if that is every op the
    /// document has.
    pub(super) history: Option<Clock>,
}

/// For each target of each request, how many ops of its object come before the
/// element in any document that has what the members build on.
pub(super) fn hints(op_set: &OpSet, requests: &[Request<'_>]) -> Vec<Vec<u64>> {
    let mut starts: BTreeMap<ObjId, usize> = requests
        .iter()
        .flat_map(|r| r.targets.iter().map(|t| (t.obj, 0)))
        .collect();
    let mut objects = op_set.obj_id_iter();
    for (obj, start) in starts.iter_mut() {
        *start = objects.seek_to_value(*obj).start;
    }
    let element_rows = element_rows(op_set, requests, &starts);

    // Each object's targets as (element row, request, target), ascending.
    let mut by_object: BTreeMap<ObjId, Vec<(usize, usize, usize)>> = BTreeMap::new();
    for (r, request) in requests.iter().enumerate() {
        for (t, target) in request.targets.iter().enumerate() {
            let targets = by_object.entry(target.obj).or_default();
            targets.push((element_rows[&target.elem], r, t));
        }
    }
    let mut hints: Vec<_> = requests.iter().map(|r| vec![0; r.targets.len()]).collect();
    for (obj, mut targets) in by_object {
        let start = starts[&obj];
        targets.sort_unstable();
        let mut partial = targets
            .iter()
            .filter(|(_, r, _)| requests[*r].history.is_some());
        let runs = match partial.next_back() {
            Some((end, ..)) => op_set
                .id_runs(start..*end)
                .expect("the document's own columns decode"),
            None => Vec::new(),
        };
        let mut counts = Counts::new(&runs, requests, &targets);
        for (row, r, t) in targets {
            let Request { rows, history, .. } = &requests[r];
            let before = match history {
                None => row - start,
                Some(history) => counts.covered_before(row, r, history),
            };
            let members = rows.count_before(row) - rows.count_before(start);
            hints[r][t] = (before - members) as u64;
        }
    }
    hints
}

/// Counts the ops that each request's history covers, whichever way takes
/// fewer steps. Rows must be asked for in ascending order.
enum Counts<'a> {
    Apart(&'a [IdRun], Vec<Progress>),
    Together(Sweep<'a>),
}

#[derive(Clone, Copy, Default)]
struct Progress {
    next: usize,
    covered: usize,
}

/// Reads an object's ids once for every request.
struct Sweep<'a> {
    runs: &'a [IdRun],
    /// How much of the first of `runs` was read.
    read: usize,
    /// By actor, the counters that some history ends at, ascending, each with
    /// how many ops read so far are at most that but above the one before.
    ends: Vec<Vec<(u32, usize)>>,
}

impl<'a> Counts<'a> {
    fn new(runs: &'a [IdRun], requests: &[Request<'_>], targets: &[(usize, usize, usize)]) -> Self {
        let mut asking = vec![false; requests.len()];
        for (_, r, _) in targets {
            asking[*r] = requests[*r].history.is_some();
        }
        let asking = std::iter::zip(requests, asking).filter(|(_, asks)| *asks);
        let histories: Vec<_> = asking.filter_map(|(r, _)| r.history.as_ref()).collect();
        let num_actors = histories.first().map_or(0, |h| h.len());
        let ends: Vec<Vec<_>> = (0..num_actors)
            .map(|actor| {
                let ends: BTreeSet<_> = histories.iter().map(|h| h.counter_of(actor)).collect();
                ends.into_iter().map(|end| (end, 0)).collect()
            })
            .collect();
        let num_ends: usize = ends.iter().map(Vec::len).sum();
        match targets.len() * num_ends < histories.len() * runs.len() {
            true => Counts::Together(Sweep {
                runs,
                read: 0,
                ends,
            }),
            false => Counts::Apart(runs, vec![Progress::default(); requests.len()]),
        }
    }

    fn covered_before(&mut self, row: usize, request: usize, history: &Clock) -> usize {
        match self {
            Counts::Apart(runs, progress) => {
                let limit = |run: &IdRun| history.counter_of(run.actor());
                let Progress { next, covered } = &mut progress[request];
                while let Some(run) = runs.get(*next).filter(|r| r.row + r.count <= row) {
                    *covered += run.covered(run.count, limit(run));
                    *next += 1;
                }
                let rest = runs.get(*next).map(|r| r.covered(row - r.row, limit(r)));
                *covered + rest.unwrap_or(0)
            }
            Counts::Together(sweep) => {
                sweep.read_to(row);
                let ends = sweep.ends.iter().enumerate();
                ends.map(|(actor, ends)| {
                    let last = history.counter_of(actor);
                    let within = ends.iter().take_while(|(end, _)| *end <= last);
                    within.map(|(_, count)| count).sum::<usize>()
                })
                .sum()
            }
        }
    }
}

impl Sweep<'_> {
    fn read_to(&mut self, row: usize) {
        while let Some(run) = self.runs.first().filter(|run| run.row < row) {
            let to = run.count.min(row - run.row);
            let ends = &mut self.ends[run.actor()];
            let from = match run.first() {
                (first, true) => ends.partition_point(|(end, _)| u64::from(*end) < first),
                (_, false) => 0,
            };
            let mut counted = 0;
            for (end, count) in &mut ends[from..] {
                let covered = run.covered(to, *end) - run.covered(self.read, *end);
                *count += covered - counted;
                counted = covered;
                if covered == to - self.read {
                    break;
                }
            }
            if to < run.count {
                self.read = to;
                break;
            }
            self.read = 0;
            self.runs = &self.runs[1..];
        }
    }
}

/// The row of each target element. It almost always comes just before the op
/// that it places, so the rows there are read first and the rest sought.
fn element_rows(
    op_set: &OpSet,
    requests: &[Request<'_>],
    starts: &BTreeMap<ObjId, usize>,
) -> FxHashMap<OpId, usize> {
    let mut found = FxHashMap::default();
    let mut wanted: FxHashMap<OpId, (usize, usize)> = FxHashMap::default();
    for target in requests.iter().flat_map(|r| r.targets) {
        let near = wanted
            .entry(target.elem)
            .or_insert((starts[&target.obj], target.before));
        near.1 = near.1.min(target.before);
    }
    for (skip, back) in [(0, 32), (32, 1024)] {
        let mut windows: Vec<_> = wanted
            .values()
            .map(|(start, before)| {
                let end = before.saturating_sub(skip).max(*start);
                before.saturating_sub(back).max(*start)..end
            })
            .collect();
        windows.sort_unstable_by_key(|w| w.start);
        let mut ids = op_set.id_iter();
        let mut next = 0;
        for window in windows {
            let from = window.start.max(next);
            if from >= window.end {
                continue;
            }
            if from > ids.pos() {
                ids.nth(from - ids.pos() - 1);
            }
            for row in from..window.end {
                let id = ids.next().expect("a row of the document");
                if wanted.remove(&id).is_some() {
                    found.insert(id, row);
                }
            }
            next = window.end;
        }
    }
    for elem in wanted.into_keys() {
        let row = op_set.get_op_id_pos(elem);
        found.insert(elem, row.expect("an op's element is in the document"));
    }
    found
}
