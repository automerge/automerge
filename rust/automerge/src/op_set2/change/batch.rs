use crate::automerge::AuditMode;
use crate::automerge::Automerge;
use crate::change_graph::ApplyLookup;
use crate::op_set2::types::{Action, KeyRef, ScalarValue as OpScalarValue};
use crate::staging::{ChangeBatch, StagedChanges};
use crate::types::{ActorId, Clock, ElemId, ObjId, OpId, SmallHashMap, Timestamp};
use crate::{AutomergeError, Change, ObjType};

use super::super::op::{follows_its_target, ChangeOp, OpBuilder};
use super::super::op_set::{ObjIdIter, OpSet};

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::ops::Range;

#[derive(Debug, Clone, Default)]
struct BatchApply<'a> {
    ops: Vec<ChangeOp>,
    /// Each actor's changes in `ops`, ascending.
    runs: SmallHashMap<usize, Vec<ChangeRun>>,
    changes: Vec<&'a Change>,
}

/// A change's ops, whose ids are consecutive.
#[derive(Debug, Clone, Copy)]
struct ChangeRun {
    first: u64,
    max: u64,
    index: usize,
}

/// Document order for map ops; sequence ops still need untangling.
fn doc_order_cmp(a: &ChangeOp, b: &ChangeOp) -> Ordering {
    a.bld
        .obj
        .cmp(&b.bld.obj)
        .then_with(|| a.elemid_or_key().cmp(&b.elemid_or_key()))
        .then_with(|| a.bld.id.cmp(&b.bld.id))
}

/// Fewer targets than this are found by seeking to each one's row; more
/// are found by scanning the object, since each seek costs a column search.
const SEEK_TARGETS: usize = 16;

/// Orders `idxs`, the batch's ops in the sequence `obj_range` holds, and
/// records in `hints` the rank in the object of each document element they
/// insert after or update.
fn untangle_order_idx(
    ops: &[ChangeOp],
    idxs: &mut [u32],
    op_set: &OpSet,
    obj_range: Range<usize>,
    hints: &mut HashMap<OpId, u64>,
) -> bool {
    let mut ut = UntangleLiteIdx::new(ops, idxs);
    let mut targets: Vec<OpId> = ut
        .entry
        .keys()
        .copied()
        .chain(ut.updates.keys().map(|e| e.0))
        .collect();
    targets.sort_unstable();
    targets.dedup();
    let mut pending = targets.len();
    let seek_rows = (pending <= SEEK_TARGETS).then(|| {
        let mut rows: Vec<usize> = targets
            .iter()
            .filter_map(|id| op_set.get_op_id_pos(*id))
            .filter(|row| obj_range.contains(row))
            .collect();
        rows.sort_unstable();
        rows
    });
    let mut next_seek = 0;
    let mut ids = op_set.id_iter_range(&obj_range);
    let mut inserts = op_set.insert().values().iter_range(obj_range.clone());
    let mut row = obj_range.start;
    loop {
        // with nothing stacked, a row that is no target changes nothing
        if ut.stack.is_empty() && ut.updates_stack.is_empty() {
            if pending == 0 {
                break;
            }
            if let Some(rows) = &seek_rows {
                while rows.get(next_seek).is_some_and(|r| *r < row) {
                    next_seek += 1;
                }
                let Some(&target_row) = rows.get(next_seek) else {
                    break;
                };
                if target_row > row {
                    ids.nth(target_row - row - 1);
                    inserts.nth(target_row - row - 1);
                    row = target_row;
                }
            }
        }
        let Some(id) = ids.next() else {
            break;
        };
        let insert = inserts.next().expect("insert column length matches ids");
        if ut.entry.contains_key(&id) || ut.updates.contains_key(&ElemId(id)) {
            hints.insert(id, (row - obj_range.start) as u64);
            pending -= 1;
        }
        row += 1;
        ut.element_update(insert, id);
        if insert {
            ut.untangle_inserts(id);
        }
    }
    ut.finish()
}

struct UntangleLiteIdx<'a> {
    ops: &'a [ChangeOp],
    idxs: &'a mut [u32],
    order: Vec<u32>,
    count: u32,
    entry: SmallHashMap<OpId, Vec<usize>>,
    stack: Vec<usize>,
    gosub: SmallHashMap<usize, Vec<usize>>,
    updates: SmallHashMap<ElemId, Vec<usize>>,
    updates_stack: Vec<usize>,
}

impl<'a> UntangleLiteIdx<'a> {
    fn op(&self, pos: usize) -> &ChangeOp {
        &self.ops[self.idxs[pos] as usize]
    }

    fn new(ops: &'a [ChangeOp], idxs: &'a mut [u32]) -> Self {
        let mut e_to_i = SmallHashMap::default();
        let mut gosub: SmallHashMap<usize, Vec<usize>> = HashMap::default();
        let mut entry: SmallHashMap<OpId, Vec<usize>> = HashMap::default();
        let mut stack: Vec<usize> = Vec::with_capacity(idxs.len());
        let mut updates: SmallHashMap<ElemId, Vec<usize>> = HashMap::default();
        let mut last_e = None;
        for (i, &ix) in idxs.iter().enumerate() {
            let op = &ops[ix as usize];
            if let KeyRef::Seq(e) = op.key() {
                if op.insert() {
                    if let Some(j) = e_to_i.get(e) {
                        gosub.entry(*j).or_default().push(i);
                    } else if e.is_head() {
                        stack.push(i);
                    } else {
                        entry.entry(e.0).or_default().push(i);
                    }
                    let this_e = ElemId(op.id());
                    e_to_i.insert(this_e, i);
                    last_e = Some(this_e);
                } else if last_e != Some(*e) {
                    updates.entry(*e).or_default().push(i);
                }
            }
        }
        let order = vec![u32::MAX; idxs.len()];
        Self {
            ops,
            idxs,
            order,
            count: 0,
            entry,
            stack,
            gosub,
            updates,
            updates_stack: vec![],
        }
    }

    fn emit(&mut self, i: usize) {
        debug_assert_eq!(self.order[i], u32::MAX);
        self.order[i] = self.count;
        self.count += 1;
    }

    fn element_update(&mut self, doc_insert: bool, doc_id: OpId) {
        while let Some(last) = self.updates_stack.last().copied() {
            if doc_insert || doc_id > self.op(last).id() {
                self.updates_stack.pop();
                self.emit(last);
            } else {
                break;
            }
        }
    }

    fn untangle_inserts(&mut self, id: OpId) {
        if let Err(n) = self.stack.binary_search_by(|n| self.op(*n).id().cmp(&id)) {
            while self.stack.len() > n {
                self.untangle_inner();
            }
        }
        if let Some(v) = self.entry.remove(&id) {
            self.stack.extend(v);
        }
        if let Some(u) = self.updates.get(&ElemId(id)) {
            self.updates_stack.extend(u.iter().rev());
        }
    }

    fn untangle_inner(&mut self) -> Option<()> {
        let pos = self.stack.pop()?;
        let key = KeyRef::Seq(ElemId(self.op(pos).id()));
        self.emit(pos);
        if let Some(v) = self.gosub.remove(&pos) {
            self.stack.extend(v);
        }
        // the op's own updates follow it contiguously in sorted order
        for i in (pos + 1)..self.idxs.len() {
            if self.op(i).insert() || self.op(i).key() != &key {
                break;
            }
            self.emit(i);
        }
        Some(())
    }

    /// False if an op is anchored on an element neither the object nor
    /// the batch has, leaving the order unchanged.
    fn finish(mut self) -> bool {
        for i in std::mem::take(&mut self.updates_stack).into_iter().rev() {
            self.emit(i);
        }
        while !self.stack.is_empty() {
            self.untangle_inner();
        }
        if self.order.contains(&u32::MAX) {
            return false;
        }
        permute_in_place(self.idxs, std::mem::take(&mut self.order));
        true
    }
}

fn permute_in_place(items: &mut [u32], mut order: Vec<u32>) {
    for i in 0..order.len() {
        while order[i] as usize != i {
            let j = order[i] as usize;
            items.swap(i, j);
            order.swap(i, j);
        }
    }
}

/// The successors each op of a batch has in the batch.
#[derive(Default)]
struct InBatchSuccs {
    /// where each op's successors start in `succs`; empty if there are none
    starts: Vec<u32>,
    succs: Vec<u32>,
}

impl InBatchSuccs {
    /// `links` are pairs of an op and its successor.
    fn new(ops: &[ChangeOp], links: &[(u32, u32)]) -> Self {
        if links.is_empty() {
            return Self::default();
        }
        // a counting sort; each start is off by one op until the fill moves it
        let mut starts = vec![0; ops.len() + 2];
        for (op, _) in links {
            starts[*op as usize + 2] += 1;
        }
        for i in 2..starts.len() {
            starts[i] += starts[i - 1];
        }
        let mut succs = vec![0; links.len()];
        for (op, succ) in links {
            let next = &mut starts[*op as usize + 1];
            succs[*next as usize] = *succ;
            *next += 1;
        }
        Self { starts, succs }
    }

    fn get(&self, op: u32) -> &[u32] {
        match self.starts.get(op as usize..op as usize + 2) {
            Some(range) => &self.succs[range[0] as usize..range[1] as usize],
            None => &[],
        }
    }
}

const WRONG_PRED: AutomergeError =
    AutomergeError::InvalidChange("an op's pred is not in the document under the same key");

impl<'a> BatchApply<'a> {
    fn new(changes: Vec<&'a Change>) -> Self {
        Self {
            ops: Vec::default(),
            runs: Default::default(),
            changes,
        }
    }

    /// Returns the actors that were new to the document.
    fn insert_new_actors<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        &mut self,
        doc: &mut Automerge<H, S>,
    ) -> Vec<crate::ActorId> {
        let actors: Vec<crate::ActorId> = self
            .changes
            .iter()
            .filter(|c| c.seq() == 1) // only a first change can introduce an actor
            .map(|c| c.actor_id().clone())
            .collect();
        doc.put_actor_refs(&actors)
    }

    /// Apply the batch, or nothing at all.
    pub(crate) fn apply<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        &mut self,
        doc: &mut Automerge<H, S>,
    ) -> Result<(), AutomergeError> {
        doc.check_actor_seqs(&self.changes)?;
        let added = self.insert_new_actors(doc);
        let result = self.apply_as_bundle(doc);
        if result.is_err() {
            doc.undo_actor_refs(&added);
        }
        result
    }

    /// Removes the preds that `clock` does not cover, returning the links
    /// they make between the batch's ops.
    fn take_in_batch_preds(&mut self, clock: &Clock) -> Result<InBatchSuccs, AutomergeError> {
        let Self { ops, runs, .. } = self;
        let find = |id: &OpId| {
            let runs = runs.get(&id.actor())?;
            let run = match runs.last()? {
                last if last.first <= id.counter() => last,
                _ => {
                    &runs[runs
                        .partition_point(|r| r.first <= id.counter())
                        .checked_sub(1)?]
                }
            };
            (id.counter() <= run.max).then(|| run.index as u64 + id.counter() - run.first)
        };
        let mut links = Vec::new();
        let mut missing = false;
        for (i, op) in ops.iter_mut().enumerate() {
            op.bld.pred.retain(|p| {
                if clock.covers(p) {
                    return true;
                }
                match find(p) {
                    Some(target) => links.push((target as u32, i as u32)),
                    None => missing = true,
                }
                false
            });
        }
        if missing {
            return Err(WRONG_PRED);
        }
        Ok(InBatchSuccs::new(ops, &links))
    }

    fn apply_as_bundle<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        &mut self,
        doc: &mut Automerge<H, S>,
    ) -> Result<(), AutomergeError> {
        let clock_before_batch = doc.change_graph.current_clock();
        self.import_ops(doc, &clock_before_batch)?;
        let succs = self.take_in_batch_preds(&clock_before_batch)?;

        let (idxs, hints) = self.doc_ordered_indexes(doc)?;
        let (raw, data) = encode_bundle_ops(&self.ops, &idxs, succs, doc.ops(), &hints)?;

        let first_authors: Vec<_> = self
            .changes
            .iter()
            .filter(|c| c.seq() == 1)
            .filter_map(|c| {
                let actor = doc.ops().lookup_actor(c.actor_id())?;
                Some((actor, c.author()?.into_owned()))
            })
            .collect();
        doc.register_incoming_authors(first_authors);
        let mask = doc.mask_hiding(
            self.changes
                .iter()
                .filter_map(|c| Some((doc.ops().lookup_actor(c.actor_id())?, c.max_op()))),
        );
        let actor_map: Vec<usize> = (0..doc.ops().actors.len()).collect();
        let frag = super::bundle::BundleApply::from_parts(
            clock_before_batch,
            actor_map,
            super::bundle::BundleSrc::Owned { raw, data },
            doc.ops(),
            mask,
        )?;
        // the last fallible step; nothing below can fail
        let r = frag.resolve(doc).map_err(AutomergeError::InvalidChange)?;

        doc.pin_incoming_boundaries(&self.changes);
        doc.update_history_batch(&self.changes);
        frag.commit(doc, r);
        doc.debug_assert_mask_indexes();
        doc.republish_if_pending();
        Ok(())
    }

    fn import_ops<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        &mut self,
        doc: &mut Automerge<H, S>,
        clock_before: &Clock,
    ) -> Result<(), AutomergeError> {
        self.ops.reserve(self.changes.iter().map(|c| c.len()).sum());
        for change in &self.changes {
            if change.max_op() >= u32::MAX as u64 {
                return Err(AutomergeError::InvalidChange("an op id is out of range"));
            }
            let index = self.ops.len();
            // where a change with no ops would have started counts too
            let first = doc.import_ops(change, &mut self.ops)?;
            let runs = self.runs.entry(first.actor()).or_default();
            let follows = runs.last().is_none_or(|run| first.counter() > run.max);
            if clock_before.covers(&first) || !follows {
                return Err(AutomergeError::InvalidChange(
                    "its op ids do not follow its actor's last change",
                ));
            }
            runs.push(ChangeRun {
                first: first.counter(),
                max: change.max_op(),
                index,
            });
        }
        Ok(())
    }

    /// The batch's ops in document order, and the hints
    /// [`untangle_order_idx`] found for them.
    fn doc_ordered_indexes<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        &self,
        doc: &Automerge<H, S>,
    ) -> Result<(Vec<u32>, HashMap<OpId, u64>), AutomergeError> {
        // sort indexes rather than the much larger ChangeOps
        let mut idxs: Vec<u32> = (0..self.ops.len() as u32)
            .filter(|&i| {
                let op = &self.ops[i as usize];
                !(op.bld.is_delete() && op.bld.pred.is_empty())
            })
            .collect();
        idxs.sort_unstable_by(|&a, &b| doc_order_cmp(&self.ops[a as usize], &self.ops[b as usize]));

        let mut new_objs = crate::op_set2::op_set::ObjIndex::default();
        for &i in &idxs {
            let op = &self.ops[i as usize];
            if let Some(info) = op.obj_info() {
                new_objs.insert(op.id(), info);
            }
        }
        let mut walker = ObjWalker::new(doc.ops());
        let mut hints = HashMap::new();
        let mut start = 0;
        while start < idxs.len() {
            let obj = self.ops[idxs[start] as usize].bld.obj;
            let mut end = start + 1;
            while end < idxs.len() && self.ops[idxs[end] as usize].bld.obj == obj {
                end += 1;
            }
            let obj_type = new_objs
                .object_type(&obj)
                .or_else(|| doc.ops().obj_info.object_type(&obj))
                .ok_or(AutomergeError::InvalidChange(
                    "an op's object is not in the document",
                ))?;
            let seq = obj_type.is_sequence();
            let misplaced = |i: &u32| {
                let op = &self.ops[*i as usize].bld;
                matches!(op.key, KeyRef::Seq(_)) != seq
                    || (op.insert && !seq)
                    || (op.action == Action::Mark && !(op.insert && obj_type == ObjType::Text))
            };
            if idxs[start..end].iter().any(misplaced) {
                return Err(AutomergeError::InvalidOp(obj_type));
            }
            if seq {
                let obj_range = walker.seek_to_obj(obj);
                let placed = untangle_order_idx(
                    &self.ops,
                    &mut idxs[start..end],
                    doc.ops(),
                    obj_range,
                    &mut hints,
                );
                if !placed {
                    return Err(AutomergeError::InvalidChange(
                        "an op's list element is not in the document",
                    ));
                }
            }
            start = end;
        }
        Ok((idxs, hints))
    }
}

#[derive(Debug, Clone)]
struct ObjWalker<'a> {
    iter: ObjIdIter<'a>,
}

impl<'a> ObjWalker<'a> {
    fn new(ops: &'a OpSet) -> Self {
        let iter = ops.obj_id_iter();
        Self { iter }
    }

    fn seek_to_obj(&mut self, obj: ObjId) -> Range<usize> {
        self.iter.seek_to_value(obj)
    }
}

/// Encode `ops`, in the document order `idxs` gives, as bundle op columns,
/// keeping the document's actor indexes. Fails if an op and its successor
/// have different keys.
fn encode_bundle_ops(
    ops: &[ChangeOp],
    idxs: &[u32],
    succs: InBatchSuccs,
    op_set: &OpSet,
    hints: &HashMap<OpId, u64>,
) -> Result<
    (
        crate::storage::RawColumns<crate::storage::columns::compression::Uncompressed>,
        Vec<u8>,
    ),
    AutomergeError,
> {
    let actors_len = op_set.actors.len();
    let mut mapper = crate::op_set2::change::ActorMapper::new(&op_set.actors);
    let mut writer = crate::storage::bundle::BundleOpWriter::default();
    let mut succ = Vec::new();
    let mut linked = 0;
    for &i in idxs {
        let op = &ops[i as usize];
        succ.clear();
        // read here, once, because the ops of a register are adjacent and
        // too large to stay cached
        for s in succs.get(i) {
            let s = &ops[*s as usize];
            if op.bld.is_delete() || !op.same_register(s) {
                return Err(WRONG_PRED);
            }
            succ.push(s.id());
        }
        succ.sort_unstable();
        linked += succ.len();
        let target = match &op.bld.key {
            KeyRef::Seq(e) if hints.contains_key(&e.0) => Some(e.0),
            _ => None,
        };
        writer.add(&op.bld, &succ, &mut mapper, target);
    }
    // the rest succeed deletes, which are not written
    if linked != succs.succs.len() {
        return Err(WRONG_PRED);
    }
    mapper.mapping = (0..actors_len)
        .map(|i| Some(crate::op_set2::types::ActorIdx::from(i)))
        .collect();
    let mut data = Vec::new();
    let cols = writer.finish(&mapper, &mut data, hints);
    Ok((cols.raw_columns(), data))
}

impl<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing> Automerge<H, S> {
    pub fn apply_changes_batch<I: IntoIterator<Item = Change>>(
        &mut self,
        changes: I,
    ) -> Result<(), AutomergeError> {
        // bare changes carry no proof
        self.attestation.when_attested(|| {
            Err(crate::signature::error::AttestationError::UnauthenticatedChanges)
        })?;
        self.apply_changes_batch_with(changes, false)?;
        self.apply_ready_staged_bundles()
    }

    /// Outside audit mode nothing is queued: changes that are not ready
    /// fail the whole batch, or with `drop_unready` are discarded.
    pub(crate) fn apply_changes_batch_with<I: IntoIterator<Item = Change>>(
        &mut self,
        changes: I,
        drop_unready: bool,
    ) -> Result<(), AutomergeError> {
        let mut batch = ChangeBatch::new();
        let mut actors_with_author: HashSet<ActorId> = self
            .staged
            .iter()
            .filter(|c| c.author().is_some())
            .map(|c| c.actor_id().clone())
            .collect();
        for c in changes {
            let hash = c.hash();
            let lookup =
                self.change_graph
                    .lookup_change_for_apply(&hash, &c.id(), &self.ops.actors);
            if lookup == ApplyLookup::Present {
                continue;
            }
            if self.staged.has_hash(&hash) || batch.has_hash(&hash) {
                continue;
            }
            if lookup == ApplyLookup::Equivocation {
                self.staged
                    .remove_actor_branch_from(c.actor_id(), c.seq().saturating_add(1));
                return Err(AutomergeError::duplicate_seq(&c));
            }
            if self.staged.has_actor_seq(&c) {
                return Err(AutomergeError::duplicate_seq(&c));
            }
            if c.author().is_some() && c.seq() != 1 {
                return Err(AutomergeError::author_on_non_initial_seq(&c));
            }
            Timestamp::checked(c.timestamp())?;
            if c.author().is_some()
                && (self.get_author_for_actor(c.actor_id()).is_some()
                    || !actors_with_author.insert(c.actor_id().clone()))
            {
                return Err(AutomergeError::duplicate_author(&c));
            }
            batch.push(c)?;
        }

        self.staged.extend(batch);

        if self.staged.is_empty() {
            return Ok(());
        }

        // out of the document while the batch borrows it
        let staged = std::mem::take(&mut self.staged);
        let prepared = staged.prepare(&self.change_graph);
        let ready = prepared.changes();
        if H::AUDIT == AuditMode::Disabled {
            // nothing stays staged outside audit mode
            if ready.len() < staged.len() && !drop_unready {
                return Err(self.unready_error(&staged));
            }
            return BatchApply::new(ready.to_vec()).apply(self);
        }
        let result = BatchApply::new(ready.to_vec()).apply(self);
        // A batch that fails is dropped rather than kept to fail every
        // later apply and be saved as an orphan.
        // TODO: design better error handling for changes that fail to
        // apply: the whole ready batch is dropped, valid changes in it
        // included, and the caller is not told which change failed.
        let attempted: HashSet<crate::ChangeHash> = ready.iter().map(|c| c.hash()).collect();
        debug_assert!(self.staged.is_empty(), "applying a batch stages nothing");
        self.staged = staged;
        self.staged.remove_completed(&attempted);
        result
    }

    /// A dep hash this document may have freed cannot be told from a missing one.
    fn unready_error(&self, unready: &StagedChanges) -> AutomergeError {
        let undecidable = unready
            .iter()
            .flat_map(|c| c.deps())
            .any(|dep| !unready.has_hash(dep) && self.change_graph.has_change(dep).is_err());
        if undecidable {
            AutomergeError::AuditModeRequired
        } else {
            AutomergeError::MissingDeps
        }
    }

    /// Each change must be its actor's next.
    fn check_actor_seqs(&self, changes: &[&Change]) -> Result<(), AutomergeError> {
        let mut last_seqs: HashMap<&ActorId, u64> = HashMap::new();
        for change in changes {
            let last = last_seqs
                .entry(change.actor_id())
                .or_insert_with(|| self.seq_for_actor_id(change.actor_id()));
            if change.seq() != *last + 1 {
                return Err(AutomergeError::InvalidSeq(change.seq()));
            }
            *last += 1;
        }
        Ok(())
    }

    /// Appends the change's ops to `ops`, returning the id its first has.
    fn import_ops(&self, change: &Change, ops: &mut Vec<ChangeOp>) -> Result<OpId, AutomergeError> {
        // a ready change naming an unknown actor is malformed, untrusted input
        let actors: Vec<_> = change
            .actors()
            .map(|a| {
                self.ops
                    .lookup_actor(a)
                    .ok_or_else(|| AutomergeError::InvalidActorId(a.to_string()))
            })
            .collect::<Result<_, _>>()?;

        // the object of the last op, if it began a mark
        let mut mark_begun = None;
        for (i, c) in change.iter_ops().enumerate() {
            let id = OpId::new(change.start_op().get() + i as u64, 0).map(&actors)?;
            let key = c.key.map(&actors)?;
            let obj = c.obj.map(&actors)?;
            let pred = c
                .pred
                .into_iter()
                .map(|id| id.map(&actors))
                .collect::<Result<Vec<_>, _>>()?;
            let bld = OpBuilder {
                id,
                obj,
                key,
                action: c.action.try_into().map_err(AutomergeError::encoding)?,
                value: c.val.into_ref(),
                mark_name: c.mark_name.map(String::from).map(Cow::Owned),
                expand: c.expand,
                insert: c.insert,
                pred,
            };
            if bld.pred.iter().any(|p| p.counter() >= id.counter()) {
                return Err(AutomergeError::InvalidChange(
                    "an op does not come after its pred",
                ));
            }
            if !follows_its_target(id, bld.obj, &bld.key) {
                return Err(AutomergeError::InvalidChange(
                    "an op does not come after its object or list element",
                ));
            }
            if bld.insert
                && (!bld.pred.is_empty()
                    || matches!(bld.action, Action::Delete | Action::Increment))
            {
                return Err(AutomergeError::InvalidChange(
                    "an insert has preds or creates no element",
                ));
            }
            // a delete is stored only as a successor of its preds
            if bld.is_delete() && (bld.pred.is_empty() || bld.value != OpScalarValue::Null) {
                return Err(AutomergeError::InvalidChange(
                    "a delete needs preds and no value",
                ));
            }
            if bld.action == Action::Increment
                && !matches!(bld.value, OpScalarValue::Int(_) | OpScalarValue::Uint(_))
            {
                return Err(AutomergeError::InvalidChange(
                    "an increment by a non-number",
                ));
            }
            if bld.action != Action::Mark && bld.mark_name.is_some() {
                return Err(AutomergeError::InvalidChange("an op with a mark's name"));
            }
            // the op after a mark's begin is its end, by which it is known
            let ends_mark = bld.action == Action::Mark && bld.mark_name.is_none();
            if ends_mark && mark_begun != Some(obj) {
                return Err(AutomergeError::InvalidChange(
                    "a mark ends without beginning",
                ));
            }
            mark_begun = (bld.action == Action::Mark && !ends_mark).then_some(obj);
            ops.push(ChangeOp { bld });
        }
        OpId::new(change.start_op().get(), 0).map(&actors)
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;
    use crate::autocommit::AutoCommit;
    use crate::marks::{ExpandMark, Mark};
    use crate::read::ReadDoc;
    use crate::tx::Transactable;
    use crate::types;
    use crate::types::{ObjType, ScalarValue};
    use crate::{make_rng, ActorId, ROOT};
    use rand::prelude::*;

    /// InsertQuery::resolve had a bug where an increment op before a trailing
    /// insert made the insert resolve to the wrong position. That corrupted the
    /// op grouping so that reconstructing the change via get_changes wrote two
    /// ops into the same column slot.
    #[test]
    fn increment_plus_trailing_insert_keeps_group_order() {
        let mut doc = AutoCommit::new()
            .with_actor("aa".try_into().unwrap())
            .unwrap();
        let list = doc.put_object(&ROOT, "list", crate::ObjType::List).unwrap();
        doc.insert(&list, 0, crate::ScalarValue::counter(5))
            .unwrap();
        let heads = doc.get_heads();

        let mut f = doc.fork().with_actor("bb".try_into().unwrap()).unwrap();
        f.increment(&list, 0, 1).unwrap();
        f.insert(&list, 1, "x").unwrap();

        doc.merge(&mut f).unwrap();

        assert_eq!(doc.length(&list), 2);
        assert_eq!(
            doc.get(&list, 0).unwrap().map(|(v, _)| v),
            Some(crate::Value::counter(6))
        );
        assert_eq!(doc.get(&list, 1).unwrap().map(|(v, _)| v), Some("x".into()));

        let changes = doc.doc.get_changes(&heads).unwrap();
        let mut replayed = doc.fork_at(&heads).unwrap();
        replayed.apply_changes(changes).unwrap();
        replayed.doc.debug_cmp(&doc.doc);
    }

    impl<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing> AutoCommit<H, S> {
        fn apply_changes_iter(
            &mut self,
            changes: impl IntoIterator<Item = Change> + Clone,
        ) -> Result<(), AutomergeError> {
            let changes = changes.into_iter().collect::<Vec<_>>();
            for c in changes {
                self.apply_changes([c])?;
            }
            self.validate_top_index();
            Ok(())
        }
    }

    #[test]
    fn v1_increment_plus_child_insert_layout() {
        // a same-batch increment and insert-after on one element must not interleave
        let mut doc = AutoCommit::new()
            .with_actor("aa".try_into().unwrap())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list = doc.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc.insert(&list, 0, ScalarValue::counter(5)).unwrap();
        let heads = doc.get_heads();

        let mut f = doc.fork().with_actor("bb".try_into().unwrap()).unwrap();
        f.increment(&list, 0, 1).unwrap();
        f.insert(&list, 1, "x").unwrap();

        doc.merge(&mut f).unwrap();
        // must not panic re-walking the merged layout
        let _ = doc.doc.get_changes(&heads).unwrap();
    }

    #[test]
    fn batch_apply_per_merge_validates() {
        let mut rng = make_rng();
        for _ in 0..10 {
            let mut base = AutoCommit::new()
                .with_actor(rng.random())
                .unwrap()
                .enable_audit_mode()
                .unwrap();
            let list = base.put_object(&ROOT, "list", ObjType::List).unwrap();
            let map = base.put_object(&ROOT, "map", ObjType::Map).unwrap();
            base.put(&map, "c", ScalarValue::counter(0)).unwrap();
            for i in 0..5 {
                base.insert(&list, i, i as i64).unwrap();
            }
            base.put(&list, 1, "u1").unwrap();

            let heads = base.get_heads();
            let mut src = base.fork().with_actor(rng.random()).unwrap();
            for _ in 0..6 {
                let mut f = base.fork().with_actor(rng.random()).unwrap();
                for _ in 0..rng.random_range(1..8u32) {
                    let len = f.length(&list);
                    match rng.random_range(0..7u32) {
                        0 => {
                            let at = rng.random_range(0..=len as u32) as usize;
                            f.insert(&list, at, rng.random_range(0..100i64)).unwrap();
                        }
                        1 => {
                            let k = format!("k{}", rng.random_range(0..6u32));
                            f.put(&map, k, rng.random_range(0..100i64)).unwrap();
                        }
                        2 => {
                            let k = format!("k{}", rng.random_range(0..6u32));
                            let _ = f.delete(&map, k);
                        }
                        3 => {
                            f.increment(&map, "c", rng.random_range(1..10i64)).unwrap();
                        }
                        4 if len > 0 => {
                            let at = rng.random_range(0..len as u32) as usize;
                            f.put(&list, at, "x").unwrap();
                        }
                        5 if len > 1 => {
                            let at = rng.random_range(0..len as u32) as usize;
                            f.delete(&list, at).unwrap();
                        }
                        _ => {
                            f.commit();
                        }
                    }
                }
                let changes = changes_since(&mut f, &heads);

                src.doc.apply_changes_batch(changes).unwrap();
                src.doc.validate_document();
            }
        }
    }

    #[test]
    fn batch_apply_fuzz_validates() {
        let mut rng = make_rng();
        for _ in 0..20 {
            let mut base = AutoCommit::new()
                .with_actor(rng.random())
                .unwrap()
                .enable_audit_mode()
                .unwrap();
            let list = base.put_object(&ROOT, "list", ObjType::List).unwrap();
            let map = base.put_object(&ROOT, "map", ObjType::Map).unwrap();
            base.put(&map, "c", ScalarValue::counter(0)).unwrap();
            for i in 0..5 {
                base.insert(&list, i, i as i64).unwrap();
            }
            base.put(&list, 1, "u1").unwrap();
            let heads = base.get_heads();

            let mut src = base.fork().with_actor(rng.random()).unwrap();
            for _ in 0..6 {
                let mut f = base.fork().with_actor(rng.random()).unwrap();
                for _ in 0..rng.random_range(1..8u32) {
                    let len = f.length(&list);
                    match rng.random_range(0..7u32) {
                        0 => {
                            let at = rng.random_range(0..=len as u32) as usize;
                            f.insert(&list, at, rng.random_range(0..100i64)).unwrap();
                        }
                        1 => {
                            let k = format!("k{}", rng.random_range(0..6u32));
                            f.put(&map, k, rng.random_range(0..100i64)).unwrap();
                        }
                        2 => {
                            let k = format!("k{}", rng.random_range(0..6u32));
                            let _ = f.delete(&map, k);
                        }
                        3 => {
                            f.increment(&map, "c", rng.random_range(1..10i64)).unwrap();
                        }
                        4 if len > 0 => {
                            let at = rng.random_range(0..len as u32) as usize;
                            f.put(&list, at, "x").unwrap();
                        }
                        5 if len > 1 => {
                            let at = rng.random_range(0..len as u32) as usize;
                            f.delete(&list, at).unwrap();
                        }
                        _ => {
                            f.commit();
                            let at = rng.random_range(0..=len as u32) as usize;
                            f.insert(&list, at, rng.random_range(0..100i64)).unwrap();
                        }
                    }
                }
                src.merge(&mut f).unwrap();
            }
            let changes = changes_since(&mut src, &heads);

            let mut doc = base.fork();
            doc.doc.apply_changes_batch(changes).unwrap();
            doc.doc.validate_document();
        }
    }

    fn changes_since<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        src: &mut AutoCommit<H, S>,
        heads: &[crate::ChangeId],
    ) -> Vec<Change> {
        src.get_changes(heads).unwrap()
    }

    #[test]
    fn map_batch_apply() {
        let actor3 = ActorId::try_from("aaaaaa").unwrap();
        let actor2 = ActorId::try_from("bbbbbb").unwrap();
        let actor1 = ActorId::try_from("cccccc").unwrap();

        let mut doc1 = AutoCommit::new()
            .with_actor(actor1)
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let map1 = doc1.put_object(&ROOT, "map", ObjType::Map).unwrap();
        doc1.put(&map1, "key1", "val1").unwrap();
        doc1.put(&map1, "key2", "val2").unwrap();

        let heads1 = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(actor2).unwrap();
        doc2.put(&map1, "key1", "val3a").unwrap();
        doc2.put(&map1, "key1", "val3a.1").unwrap();
        doc2.put(&map1, "key1", "val3a.2").unwrap();
        doc2.delete(&map1, "key2").unwrap();
        doc2.put(&map1, "key3", "val4a").unwrap();
        let map2 = doc2.put_object(&map1, "map2", ObjType::Map).unwrap();
        doc2.put(&map2, "key1", "val5a").unwrap();

        let map3 = doc1.put_object(&map1, "map3", ObjType::Map).unwrap();
        doc1.put(&map1, "key1", "val6a").unwrap();
        doc1.put(&map3, "key1", "val7a").unwrap();

        let mut doc3 = doc1.fork().with_actor(actor3).unwrap();
        doc3.put(&map1, "key1", "val3b").unwrap();
        doc3.put(&map1, "key3", "val4b").unwrap();

        let mut doc1_test = doc1.fork();
        let mut changes2 = doc2.get_changes(&heads1).unwrap();

        let changes3 = doc3.get_changes(&heads1).unwrap();
        changes2.extend(changes3);

        doc1.apply_changes_iter(changes2.clone()).unwrap();
        doc1_test.doc.apply_changes_batch(changes2.clone()).unwrap();
        doc1_test.validate_top_index();

        doc1.dump();
        doc1_test.dump();
        doc1.doc.debug_cmp(&doc1_test.doc);
    }

    #[test]
    fn list_batch_apply() {
        let actor3 = ActorId::try_from("aaaaaa").unwrap();
        let actor2 = ActorId::try_from("bbbbbb").unwrap();
        let actor1 = ActorId::try_from("cccccc").unwrap();

        let mut doc1 = AutoCommit::new()
            .with_actor(actor1)
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "val1").unwrap();
        doc1.insert(&list, 1, "val2").unwrap();
        doc1.insert(&list, 2, "val3").unwrap();

        let heads1 = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(actor2).unwrap();
        doc2.insert(&list, 1, "val4a").unwrap();
        doc2.insert(&list, 1, "val4b").unwrap();
        doc2.insert(&list, 2, "val4c").unwrap();
        doc2.insert(&list, 0, "val4d").unwrap();
        doc2.insert(&list, 0, "val4e").unwrap();
        doc2.insert(&list, 0, "val4f").unwrap();

        let mut doc3 = doc1.fork().with_actor(actor3).unwrap();
        doc3.insert(&list, 1, "val5a").unwrap();
        doc3.insert(&list, 1, "val5b").unwrap();
        doc3.insert(&list, 2, "val5c").unwrap();
        doc3.insert(&list, 3, "val5d").unwrap();
        doc3.insert(&list, 1, "val5e").unwrap();
        doc3.insert(&list, 1, "val5f").unwrap();
        doc3.insert(&list, 0, "val5g").unwrap();
        doc3.insert(&list, 0, "val5h").unwrap();

        let mut doc1_test = doc1.fork();
        let mut changes2 = doc2.get_changes(&heads1).unwrap();
        let changes3 = doc3.get_changes(&heads1).unwrap();
        changes2.extend(changes3);

        doc1.apply_changes_iter(changes2.clone()).unwrap();
        doc1_test.doc.apply_changes_batch(changes2.clone()).unwrap();
        doc1_test.validate_top_index();

        doc1.dump();
        doc1_test.dump();

        doc1.doc.debug_cmp(&doc1_test.doc);
    }

    #[test]
    fn text_batch_apply() {
        let actor3 = ActorId::try_from("aaaaaa").unwrap();
        let actor2 = ActorId::try_from("bbbbbb").unwrap();
        let actor1 = ActorId::try_from("cccccc").unwrap();

        let mut doc1 = AutoCommit::new()
            .with_actor(actor1)
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let text = doc1.put_object(&ROOT, "text", ObjType::Text).unwrap();
        doc1.splice_text(&text, 0, 0, "the quick fox jumped over the lazy dog")
            .unwrap();

        let heads1 = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(actor2).unwrap();
        doc2.splice_text(&text, 0, 0, "abc").unwrap();

        let mut doc3 = doc1.fork().with_actor(actor3).unwrap();
        doc3.splice_text(&text, 3, 1, "aalks").unwrap();

        let mut doc1_test = doc1.fork();
        let mut changes2 = doc2.get_changes(&heads1).unwrap();
        let changes3 = doc3.get_changes(&heads1).unwrap();
        changes2.extend(changes3);

        doc1.apply_changes_iter(changes2.clone()).unwrap();
        doc1_test.apply_changes_batch(changes2.clone()).unwrap();
        doc1_test.validate_top_index();

        doc1.dump();
        doc1_test.dump();

        doc1.doc.debug_cmp(&doc1_test.doc);
        //assert_eq!(doc1.save(), doc1_test.save());
    }

    #[test]
    fn multi_put_batch_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let heads = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        for i in 0..10 {
            let mut tmp = doc1.fork().with_actor(rng.random()).unwrap();
            tmp.put(&list, 0, i).unwrap();
            doc2.merge(&mut tmp).unwrap();
        }
        let changes = doc2.get_changes(&heads).unwrap();
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn multi_insert_batch_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let heads = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for i in 0..10 {
            let mut tmp = doc1.fork().with_actor(rng.random()).unwrap();
            tmp.insert(&list, 1, i).unwrap();
            doc2.merge(&mut tmp).unwrap();
        }

        let changes = doc2.get_changes(&heads).unwrap();
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn multi_update_batch_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let heads = doc1.get_heads();

        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for i in 0..3 {
            let mut tmp = doc1.fork().with_actor(rng.random()).unwrap();
            tmp.put(&list, 2, i).unwrap();
            doc2.merge(&mut tmp).unwrap();
        }

        let changes = doc2.get_changes(&heads).unwrap();
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    #[cfg_attr(
        not(feature = "deep_fuzz"),
        ignore = "deep fuzz: run with --features deep_fuzz"
    )]
    fn fuzz_batch_list_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut doc1_tmp = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for _ in 0..3 {
            for _ in 0..30 {
                let mut tmp = doc1_tmp.fork().with_actor(rng.random()).unwrap();
                let num_inserts = rng.random::<u32>() % 10 + 1;
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_inserts {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.insert(&list, pos as usize, val()).unwrap();
                }
                for _ in 0..num_updates {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.put(&list, pos as usize, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.delete(&list, pos as usize).unwrap();
                }
                doc2.merge(&mut tmp).unwrap();
            }
            doc1_tmp.merge(&mut doc2).unwrap();
        }

        let changes = doc2.get_changes(&heads).unwrap();
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn fuzz_batch_map1_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let map1 = doc1.put_object(&ROOT, "map1", ObjType::Map).unwrap();
        let map2 = doc1.put_object(&map1, "map2", ObjType::Map).unwrap();
        let map3 = doc1.put_object(&map2, "map3", ObjType::Map).unwrap();
        let maps = [map1, map2, map3];
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut doc1_tmp = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for _ in 0..3 {
            for _ in 0..30 {
                let mut tmp = doc1_tmp.fork().with_actor(rng.random()).unwrap();
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_updates {
                    let key = format!("key{}", rng.random::<u32>() % 20);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.put(&maps[map as usize], key, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let key = format!("key{}", rng.random::<u32>() % 20);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.delete(&maps[map as usize], key).unwrap();
                }
                doc2.merge(&mut tmp).unwrap();
            }
            doc1_tmp.merge(&mut doc2).unwrap();
        }

        let changes = doc2.get_changes(&heads).unwrap();
        doc1.apply_changes_batch(changes).unwrap();
        doc1.validate_top_index();
        assert_eq!(doc1.save(), doc2.save());
    }

    #[test]
    fn fuzz_batch_map2_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let map1 = doc1.put_object(&ROOT, "map1", ObjType::Map).unwrap();
        let map2 = doc1.put_object(&map1, "map2", ObjType::Map).unwrap();
        let map3 = doc1.put_object(&map2, "map3", ObjType::Map).unwrap();
        let maps = [map1, map2, map3];
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut doc1_tmp = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for _ in 0..3 {
            for _ in 0..30 {
                let mut tmp = doc1_tmp.fork().with_actor(rng.random()).unwrap();
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_updates {
                    let key = format!("key{}", rng.random::<u32>() % 1000);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.put(&maps[map as usize], key, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let key = format!("key{}", rng.random::<u32>() % 1000);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.delete(&maps[map as usize], key).unwrap();
                }
                doc2.merge(&mut tmp).unwrap();
            }
            doc1_tmp.merge(&mut doc2).unwrap();
        }

        let changes = doc2.get_changes(&heads).unwrap();

        let mut doc_a = doc1;
        let mut doc_b = doc_a.clone();

        doc_a.update_diff_cursor();
        doc_a.apply_changes_batch(changes.clone()).unwrap();
        doc_a.validate_top_index();
        doc_b.apply_changes_iter(changes).unwrap();

        let final_heads = doc_a.get_heads();

        assert_eq!(doc_a.save(), doc_b.save());

        let pa = doc_a.diff_incremental();
        let pb = doc_b.diff(&heads, &final_heads).unwrap();

        let len = std::cmp::max(pa.len(), pb.len());

        for i in 0..len {
            if pa.get(i) != pb.get(i) {
                log!(" i={} ", i);
                log!(" pa={:?}", pa.get(i));
                log!(" pb={:?}", pb.get(i));
            }
        }

        if pa != pb {
            panic!()
        }
    }

    #[test]
    #[cfg_attr(
        not(feature = "deep_fuzz"),
        ignore = "deep fuzz: run with --features deep_fuzz"
    )]
    fn fuzz_batch_map_counter_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let map1 = doc1.put_object(&ROOT, "map1", ObjType::Map).unwrap();
        doc1.put(&map1, "key1", ScalarValue::counter(10)).unwrap();
        doc1.increment(&map1, "key1", 15).unwrap();
        doc1.increment(&map1, "key1", 10).unwrap();
        let map2 = doc1.put_object(&map1, "map2", ObjType::Map).unwrap();
        doc1.put(&map2, "key1", ScalarValue::counter(100)).unwrap();
        doc1.increment(&map2, "key1", 20).unwrap();
        doc1.increment(&map2, "key1", 1).unwrap();
        doc1.delete(&map2, "key1").unwrap();
        doc1.put(&map2, "key1", ScalarValue::counter(101)).unwrap();
        doc1.increment(&map2, "key1", 1).unwrap();
        let map3 = doc1.put_object(&map2, "map3", ObjType::Map).unwrap();
        doc1.put(&map3, "key1", ScalarValue::counter(1000)).unwrap();
        doc1.increment(&map3, "key1", 30).unwrap();
        let maps = [map1, map2, map3];
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut doc1_tmp = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();

        for _ in 0..4 {
            for _ in 0..30 {
                let mut tmp = doc1_tmp.fork().with_actor(rng.random()).unwrap();
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_updates {
                    let key = format!("key{}", rng.random::<u32>() % 30);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    if let Ok(Some((
                        types::Value::Scalar(Cow::Owned(ScalarValue::Counter(_))),
                        _,
                    ))) = tmp.get(&maps[map as usize], &key)
                    {
                        tmp.increment(&maps[map as usize], key, val()).unwrap();
                    } else {
                        tmp.put(&maps[map as usize], key, ScalarValue::counter(val()))
                            .unwrap();
                    }
                }
                for _ in 0..num_deletes {
                    let key = format!("key{}", rng.random::<u32>() % 30);
                    let map = rng.random::<u32>() % (maps.len() as u32);
                    tmp.delete(&maps[map as usize], key).unwrap();
                }
                doc2.merge(&mut tmp).unwrap();
            }
            doc1_tmp.merge(&mut doc2).unwrap();
        }

        let changes = doc2.get_changes(&heads).unwrap();

        let mut doc_a = doc1;
        let mut doc_b = doc_a.clone();

        doc_a.update_diff_cursor();
        doc_a.apply_changes_batch(changes.clone()).unwrap();
        doc_a.validate_top_index();

        doc_b.apply_changes_iter(changes).unwrap();

        let final_heads = doc_a.get_heads();

        assert_eq!(doc_a.save(), doc_b.save());

        let pa = doc_a.diff_incremental();
        let pb = doc_b.diff(&heads, &final_heads).unwrap();

        let len = std::cmp::max(pa.len(), pb.len());

        for i in 0..len {
            if pa.get(i) != pb.get(i) {
                log!(" i={} ", i);
                log!(" pa={:?}", pa.get(i));
                log!(" pb={:?}", pb.get(i));
            }
        }

        if pa != pb {
            panic!()
        }
    }

    #[test]
    fn batch_counter_list_patch() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list1 = doc1.put_object(&ROOT, "list1", ObjType::List).unwrap();
        doc1.insert(&list1, 0, ScalarValue::counter(val())).unwrap();
        doc1.insert(&list1, 1, ScalarValue::counter(val())).unwrap();
        doc1.insert(&list1, 2, ScalarValue::counter(val())).unwrap();

        let mut doc1_copy = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2_copy = doc1.fork().with_actor(rng.random()).unwrap();

        let mut changes = vec![];
        //for _ in 0..3 {
        for _ in 0..2 {
            //for _ in 0..10 {
            for _ in 0..2 {
                let mut tmp = doc2.fork().with_actor(rng.random()).unwrap();
                //let num_updates = rng.gen::<usize>() % 10 + 1;
                let num_updates = 2;
                //let num_inserts = rng.gen::<usize>() % 10 + 1;
                let num_inserts = 2;
                //let num_deletes = rng.gen::<usize>() % 2;
                let num_deletes = 1;
                for _ in 0..num_updates {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.increment(&list1, index as usize, val()).unwrap();
                }
                for _ in 0..num_inserts {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.insert(&list1, index as usize, ScalarValue::counter(val()))
                        .unwrap();
                }
                for _ in 0..num_deletes {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.delete(&list1, index as usize).unwrap();
                }
                let change = tmp.get_last_local_change_legacy().unwrap().unwrap();
                changes.push(change);
            }
            merge_and_diff(&mut doc2, &mut doc2_copy, &changes);
        }
        merge_and_diff(&mut doc1, &mut doc1_copy, &changes);
    }

    #[test]
    fn batch_list_patch() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list1 = doc1.put_object(&ROOT, "list1", ObjType::List).unwrap();
        doc1.insert(&list1, 0, val()).unwrap();
        doc1.insert(&list1, 1, val()).unwrap();
        doc1.insert(&list1, 2, val()).unwrap();

        let mut doc1_copy = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2_copy = doc1.fork().with_actor(rng.random()).unwrap();

        let mut changes = vec![];
        for _ in 0..3 {
            for _ in 0..30 {
                let mut tmp = doc2.fork().with_actor(rng.random()).unwrap();
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_inserts = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_updates {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.put(&list1, index as usize, val()).unwrap();
                }
                for _ in 0..num_inserts {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.insert(&list1, index as usize, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let len = tmp.length(&list1);
                    let index = rng.random::<u32>() % (len as u32);
                    tmp.delete(&list1, index as usize).unwrap();
                }
                let change = tmp.get_last_local_change_legacy().unwrap().unwrap();
                changes.push(change);
            }
            merge_and_diff(&mut doc2, &mut doc2_copy, &changes);
        }
        merge_and_diff(&mut doc1, &mut doc1_copy, &changes);
    }

    #[test]
    fn batch_text_patch() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let text1 = doc1.put_object(&ROOT, "text1", ObjType::Text).unwrap();
        doc1.splice_text(&text1, 0, 0, "--------").unwrap();

        let mut doc1_copy = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2_copy = doc1.fork().with_actor(rng.random()).unwrap();

        let mut changes = vec![];
        for _ in 0..10 {
            for _ in 0..5 {
                let mut tmp = doc2.fork().with_actor(rng.random()).unwrap();
                let num_splices = rng.random::<u32>() % 10 + 1;
                for _ in 0..num_splices {
                    let len = tmp.length(&text1) as u32;
                    let index = rng.random::<u32>() % len;
                    let del = std::cmp::min(rng.random::<u32>() % 2, len - index);
                    tmp.splice_text(
                        &text1,
                        index as usize,
                        del as isize,
                        &format!("[{}]", val()),
                    )
                    .unwrap();
                }
                let change = tmp.get_last_local_change_legacy().unwrap().unwrap();
                changes.push(change);
            }
            merge_and_diff(&mut doc2, &mut doc2_copy, &changes);
        }
        merge_and_diff(&mut doc1, &mut doc1_copy, &changes);
    }

    #[test]
    fn batch_marks_patch() {
        let mut rng = make_rng();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let mut doc1 = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let text1 = doc1.put_object(&ROOT, "text1", ObjType::Text).unwrap();
        doc1.splice_text(&text1, 0, 0, "---------------------")
            .unwrap();

        let mut doc1_copy = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2 = doc1.fork().with_actor(rng.random()).unwrap();
        let mut doc2_copy = doc1.fork().with_actor(rng.random()).unwrap();

        let mut changes = vec![];
        for _ in 0..5 {
            for _ in 0..10 {
                let mut tmp = doc2.fork().with_actor(rng.random()).unwrap();
                let num_splices = rng.random::<u32>() % 10 + 1;
                for _ in 0..num_splices {
                    let len = tmp.length(&text1) as u32;
                    let index = rng.random::<u32>() % len;
                    let del = std::cmp::min(rng.random::<u32>() % 2, len - index);
                    tmp.splice_text(
                        &text1,
                        index as usize,
                        del as isize,
                        &format!("[{}]", val()),
                    )
                    .unwrap();
                }
                let num_marks = rng.random::<u32>() % 3 + 1;
                for _ in 0..num_marks {
                    let len = tmp.length(&text1) as u32;
                    let a = rng.random::<u32>() % len;
                    let b = rng.random::<u32>() % len;
                    if a == b {
                        continue;
                    }
                    let start = std::cmp::min(a, b);
                    let end = std::cmp::max(a, b);
                    let name = "bold".into();
                    let value = ScalarValue::from(val());
                    let mark = Mark {
                        start: start as usize,
                        end: end as usize,
                        name,
                        value,
                    };
                    tmp.mark(&text1, mark, ExpandMark::After).unwrap();
                }
                let change = tmp.get_last_local_change_legacy().unwrap().unwrap();
                changes.push(change);
            }
            merge_and_diff(&mut doc2, &mut doc2_copy, &changes);
        }
        merge_and_diff(&mut doc1, &mut doc1_copy, &changes);
    }

    fn merge_and_diff<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        a: &mut AutoCommit<H, S>,
        a_copy: &mut AutoCommit<H, S>,
        changes: &[Change],
    ) {
        let heads = a.get_heads();

        a.update_diff_cursor();
        a.apply_changes_batch(changes.to_owned()).unwrap();
        a.validate_top_index();
        let pa = a.diff_incremental();
        let final_heads = a.get_heads();

        a_copy.apply_changes_iter(changes.to_owned()).unwrap();
        let pb = a_copy.diff(&heads, &final_heads).unwrap();

        let len = std::cmp::max(pa.len(), pb.len());

        assert_eq!(a.get_heads(), a_copy.get_heads());

        for i in 0..len {
            if pa.get(i) != pb.get(i) {
                log!(" i={} ", i);
                log!(" pa={:?}", pa.get(i));
                log!(" pb={:?}", pb.get(i));
            }
        }

        if pa != pb {
            panic!()
        }
    }

    #[test]
    fn map_key_conflict() {
        let mut rng = make_rng();
        let mut doc = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();

        doc.put(&ROOT, "key1", "value1").unwrap();

        const CYCLES: u32 = 10;
        const DOCS: u32 = 5;
        const KEYS: u32 = 4;

        let mut docs = vec![];

        for _ in 0..DOCS {
            docs.push(doc.fork().with_actor(rng.random()).unwrap());
        }

        for _ in 0..CYCLES {
            for d in &mut docs {
                for _ in 0..10 {
                    let k = rng.random::<u32>() % KEYS;
                    let val = rng.random::<u32>();
                    d.put(&ROOT, format!("key{}", k), format!("value{}", val))
                        .unwrap();
                }
                let k = rng.random::<u32>() % KEYS;
                let _ = d.delete(&ROOT, format!("key{}", k));
            }

            let changes: Vec<_> = docs
                .iter_mut()
                .map(|d| d.get_last_local_change_legacy().unwrap().unwrap())
                .collect();

            doc.apply_changes(changes).unwrap();

            doc.validate_top_index();
        }
    }

    #[test]
    fn list_element_conflict() {
        let mut rng = make_rng();
        let mut doc = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();

        let list = doc.put_object(&ROOT, "list", ObjType::List).unwrap();

        const CYCLES: u32 = 5;
        const DOCS: u32 = 6;
        const KEYS: u32 = 3;

        for i in 0..KEYS {
            doc.insert(&list, i as usize, "_").unwrap();
        }

        let mut docs = vec![];

        for _ in 0..DOCS {
            docs.push(doc.fork().with_actor(rng.random()).unwrap());
        }

        for _ in 0..CYCLES {
            for d in &mut docs {
                for _ in 0..3 {
                    let k = rng.random::<u32>() % KEYS;
                    let val = rng.random::<u32>();
                    d.put(&list, k as usize, format!("value{}", val)).unwrap();
                }
            }

            let changes: Vec<_> = docs
                .iter_mut()
                .map(|d| d.get_last_local_change_legacy().unwrap().unwrap())
                .collect();

            doc.apply_changes(changes).unwrap();
            doc.validate_top_index();
        }
    }

    #[test]
    fn conflicts_with_isolate() {
        let mut rng = make_rng();
        let mut doc = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();

        let list = doc.put_object(&ROOT, "list", ObjType::List).unwrap();
        let map = doc.put_object(&ROOT, "map", ObjType::Map).unwrap();
        doc.insert(&list, 0, "_").unwrap();
        doc.put(&map, "key", "_").unwrap();

        const CYCLES: u32 = 5;
        const DOCS: u32 = 6;

        let mut docs = vec![];
        let mut heads = vec![doc.get_heads()];

        for _ in 0..DOCS {
            docs.push(doc.fork().with_actor(rng.random()).unwrap());
        }

        for _ in 0..CYCLES {
            for d in &mut docs {
                // isolating needs the central doc's historical heads
                d.merge(&mut doc).unwrap();
                let head = rng.random::<u32>() % (heads.len() as u32);
                d.isolate(&heads[head as usize]).unwrap();
                for _ in 0..3 {
                    let del = rng.random::<u32>() % 5;
                    let val = rng.random::<u32>();
                    let len = d.length(&list);
                    let val = format!("value{}", val);
                    if del == 0 {
                        if len > 0 {
                            d.delete(&list, 0).unwrap();
                        }
                        d.delete(&map, "key").unwrap();
                    } else {
                        if len > 0 {
                            d.put(&list, 0, &val).unwrap();
                        } else {
                            d.insert(&list, 0, &val).unwrap();
                        }
                        d.put(&map, "key", &val).unwrap();
                    }
                }
                d.integrate();
                d.validate_top_index();
            }

            let changes: Vec<_> = docs
                .iter_mut()
                .map(|d| d.get_last_local_change_legacy().unwrap().unwrap())
                .collect();

            doc.apply_changes(changes).unwrap();

            heads.push(doc.get_heads());

            doc.validate_top_index();
        }
    }

    /// An edit to a list of counters, its index taken modulo the list's
    /// length (one more for an insert).
    #[derive(Clone, Debug)]
    enum ListEdit {
        Insert(usize),
        Delete(usize),
        Increment(usize),
        Put(usize),
    }

    fn list_edit() -> impl proptest::strategy::Strategy<Value = ListEdit> {
        use proptest::strategy::Strategy;
        proptest::prop_oneof![
            (0usize..4).prop_map(ListEdit::Insert),
            (0usize..4).prop_map(ListEdit::Delete),
            (0usize..4).prop_map(ListEdit::Increment),
            (0usize..4).prop_map(ListEdit::Put),
        ]
    }

    /// Make `edits` to `list` in `doc` and commit them, `next` numbering
    /// the counters inserted or put so that each is told apart.
    fn edit_list(doc: &mut AutoCommit, list: &crate::ObjId, edits: &[ListEdit], next: &mut i64) {
        for edit in edits {
            let len = doc.length(list);
            *next += 1;
            let counter = crate::ScalarValue::counter(*next);
            match *edit {
                ListEdit::Insert(i) => doc.insert(list, i % (len + 1), counter).unwrap(),
                ListEdit::Delete(i) if len > 0 => doc.delete(list, i % len).unwrap(),
                ListEdit::Increment(i) if len > 0 => doc.increment(list, i % len, 1).unwrap(),
                ListEdit::Put(i) if len > 0 => doc.put(list, i % len, counter).unwrap(),
                _ => {}
            }
        }
        doc.commit();
    }

    // Applying a batch, an update to a list's last element (an increment,
    // or one the write frontier hides) that left it visible lost the
    // element's width, so the patch of an insert after it in the same
    // batch had the element's index rather than the next.

    proptest::proptest! {
        /// Two peers, one whose author may be masked partway, edit a list
        /// of counters, and their changes reach the document in batches.
        /// Each batch's patches, replayed onto the list as it was, give the
        /// list as it now is.
        #[test]
        fn list_patches_replay_to_the_document(
            initial in 0usize..3,
            a_edits in proptest::collection::vec(list_edit(), 0..3),
            b_edits in proptest::collection::vec(list_edit(), 0..3),
            mask in proptest::prelude::any::<bool>(),
            b_sees_a in proptest::prelude::any::<bool>(),
            b_later in proptest::collection::vec(list_edit(), 0..3),
        ) {
            use crate::Author;
            let bob = Author::try_from("bbbb").unwrap();
            let mut main = AutoCommit::new()
                .with_actor(ActorId::from(vec![0x01]))
                .unwrap();
            let list = main.put_object(ROOT, "list", crate::ObjType::List).unwrap();
            for i in 0..initial {
                main.insert(&list, i, crate::ScalarValue::counter(0)).unwrap();
            }
            main.commit();
            let mut a = main.fork().with_actor(ActorId::from(vec![0xA0])).unwrap();
            let mut b = main
                .fork_with_author(Some(bob.clone()))
                .unwrap()
                .with_actor(ActorId::from(vec![0xB0]))
                .unwrap();

            let encoding = main.text_encoding();
            let mut model = main.hydrate(&ROOT, None).unwrap();
            main.update_diff_cursor();
            let mut check = |main: &mut AutoCommit| -> Result<(), proptest::test_runner::TestCaseError> {
                model.apply_patches(encoding, main.diff_incremental()).unwrap();
                proptest::prop_assert_eq!(&model, &main.hydrate(&ROOT, None).unwrap());
                Ok(())
            };

            let mut next = 0;
            edit_list(&mut a, &list, &a_edits, &mut next);
            edit_list(&mut b, &list, &b_edits, &mut next);
            if mask {
                // hide bob's later changes
                main.merge(&mut b).unwrap();
                check(&mut main)?;
                main.mask_author(bob, &b.get_heads());
                check(&mut main)?;
            }
            if b_sees_a {
                b.merge(&mut a).unwrap();
            }
            edit_list(&mut b, &list, &b_later, &mut next);
            // the rest in one batch
            b.merge(&mut a).unwrap();
            main.merge(&mut b).unwrap();
            check(&mut main)?;
        }
    }
}
