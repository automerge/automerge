use std::borrow::Cow;
use std::collections::HashSet;
use std::marker::PhantomData;
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::OnceLock;

use crate::actor::ActorTable;
use crate::op_set2::change::ChangeCollector;
use crate::op_set2::columns::BundleOpColumns;
use crate::op_set2::op::follows_its_target;
use crate::op_set2::types::{Action, ActorIdx, KeyRef, ScalarValue};
use crate::op_set2::{Op, OpSet};
use crate::storage::change::{OpReadState, Unverified, Verified};

use crate::types::{ActorId, ChangeHash, ObjId, OpId};
use crate::Change;

use super::builder::{change, start_op, ChangeColumns, ExternalPreds};
use super::wire::{self, Section};
use super::{BundleChange, BundleChangeCols, BundleChangeIterUnverified, ParseError};

#[derive(Clone, Debug)]
pub(crate) struct BundleStorage<'a, OpReadState> {
    /// Uncompressed in-memory form. Iterators index into this.
    pub(crate) bytes: Cow<'a, [u8]>,
    pub(crate) compressed: Compressed<'a>,
    pub(crate) deps: Vec<ChangeHash>,
    pub(crate) actors: Vec<ActorId>,
    pub(crate) ops_meta: Section,
    pub(crate) ops_data: Range<usize>,
    pub(crate) changes_meta: Section,
    pub(crate) changes_data: Range<usize>,
    /// Loaded at parse time; on demand if built locally.
    pub(crate) change_columns: OnceLock<ChangeColumns>,
    /// Decoded on demand; allocates per member, so the apply path reads
    /// [`Self::change_cols`] instead.
    pub(crate) changes: OnceLock<Vec<BundleChange<'static>>>,
    /// The op columns in bundle actor space, loaded at parse time.
    /// Empty once taken, or if built locally; reloaded from `bytes` then.
    pub(crate) bundle_ops: OnceLock<OpSet>,
    pub(crate) _phantom: PhantomData<OpReadState>,
}

/// The column sections a bundle is written with.
#[derive(Clone, Debug)]
pub(crate) enum Compressed<'a> {
    /// As received, with a section DEFLATE-compressed.
    Stored(Cow<'a, [u8]>),
    /// Received uncompressed: written as received.
    AsIs,
    /// Built here: large columns are compressed when written.
    Lazy,
}

impl<O: OpReadState> BundleStorage<'_, O> {
    /// Appends the change and op sections; with `deflate`, large ones
    /// compressed, unless they arrived uncompressed.
    pub(crate) fn write_sections(&self, deflate: bool, out: &mut Vec<u8>) {
        match &self.compressed {
            Compressed::Stored(c) if deflate => out.extend_from_slice(c),
            compressed => {
                let deflate = deflate && matches!(compressed, Compressed::Lazy);
                for (section, range) in [
                    (&self.changes_meta, &self.changes_data),
                    (&self.ops_meta, &self.ops_data),
                ] {
                    let wire = &self.bytes[range.start..range.start + section.wire_len];
                    wire::encode_section(section.rows, wire, deflate, out);
                }
            }
        }
    }

    pub(crate) fn into_owned(self) -> BundleStorage<'static, O> {
        BundleStorage {
            bytes: Cow::Owned(self.bytes.into_owned()),
            compressed: match self.compressed {
                Compressed::Stored(c) => Compressed::Stored(Cow::Owned(c.into_owned())),
                Compressed::AsIs => Compressed::AsIs,
                Compressed::Lazy => Compressed::Lazy,
            },
            deps: self.deps,
            actors: self.actors,
            ops_meta: self.ops_meta,
            ops_data: self.ops_data,
            changes_meta: self.changes_meta,
            changes_data: self.changes_data,
            change_columns: self.change_columns,
            changes: self.changes,
            bundle_ops: self.bundle_ops,
            _phantom: self._phantom,
        }
    }

    pub(crate) fn change_cols(&self) -> Result<BundleChangeCols<'_>, ParseError> {
        let data = &self.bytes[self.changes_data.clone()];
        let extra = self
            .changes_meta
            .columns
            .iter()
            .find(|c| c.spec() == change::EXTRA)
            .map_or(&[][..], |c| &data[c.data()]);
        Ok(BundleChangeCols {
            columns: self.change_columns()?,
            extra,
        })
    }

    fn change_columns(&self) -> Result<&ChangeColumns, ParseError> {
        if let Some(columns) = self.change_columns.get() {
            return Ok(columns);
        }
        let mut columns = ChangeColumns::default();
        let wire = self.changes_data.start..self.changes_data.start + self.changes_meta.wire_len;
        wire::load_section(
            &wire::CHANGE_COLS,
            self.changes_meta.rows,
            &self.bytes[wire],
            &mut columns,
        )?;
        // a racing caller may have won; either is equivalent
        let _ = self.change_columns.set(columns);
        Ok(self
            .change_columns
            .get()
            .expect("the change columns were just loaded"))
    }

    /// Each member's actor and seq, checking that actors are in range and
    /// seqs non-zero; the members no other member depends on, ascending; and
    /// how many external deps the members name.
    pub(crate) fn member_ids(&self) -> Result<MemberIds, ParseError> {
        let bad = ParseError::InvalidChangeMetadata;
        let cols = self.change_cols()?;
        let num_actors = self.actors.len();
        let actors: Vec<ActorIdx> = cols.actors().collect();
        let len = actors.len();
        if actors.iter().any(|a| usize::from(*a) >= num_actors) {
            return Err(bad("bad member actor index"));
        }
        let mut seqs = Vec::with_capacity(len);
        for s in cols.seqs() {
            let s = u64::try_from(s)
                .ok()
                .and_then(NonZeroU64::new)
                .ok_or(bad("change sequence number is zero"))?;
            seqs.push(s);
        }
        let mut depended_on = vec![false; len];
        let mut num_deps = 0;
        for d in cols.dep_values() {
            let Ok(d) = usize::try_from(d) else { continue };
            match depended_on.get_mut(d) {
                Some(d) => *d = true,
                None => num_deps = num_deps.max(d - len + 1),
            }
        }
        let heads = (0..len).filter(|i| !depended_on[*i]).collect();
        Ok(MemberIds {
            actors,
            seqs,
            heads,
            num_deps,
        })
    }

    /// Each member's metadata, decoded afresh rather than cached.
    pub(crate) fn iter_change_meta(&self) -> Result<BundleChangeIterUnverified<'_>, ParseError> {
        Ok(BundleChangeIterUnverified::new(self.change_cols()?))
    }

    fn collector<'c>(&'c self, actors: &'c ActorTable) -> Result<ChangeCollector<'c>, ParseError> {
        let meta = self
            .iter_change_meta()?
            .map(|c| c.map(Into::into))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ChangeCollector::from_change_meta(meta, actors))
    }

    pub(crate) fn changes(&self) -> Result<&[BundleChange<'static>], ParseError> {
        if self.changes.get().is_none() {
            let decoded = self
                .iter_change_meta()?
                .map(|c| c.map(BundleChange::into_owned))
                .collect::<Result<_, _>>()?;
            // a racing caller may have won; either vector is equivalent
            let _ = self.changes.set(decoded);
        }
        Ok(self
            .changes
            .get()
            .expect("change metadata was just decoded"))
    }

    /// Reloads from `bytes` if the op columns were already taken.
    pub(crate) fn take_bundle_ops(&mut self) -> Result<OpSet, ParseError> {
        if let Some(ops) = self.bundle_ops.take() {
            return Ok(ops);
        }
        self.load_bundle_ops()
    }

    fn load_bundle_ops(&self) -> Result<OpSet, ParseError> {
        OpSet::load_bundle_cols(
            &self.ops_meta.columns,
            &self.bytes[self.ops_data.clone()],
            self.actors.len(),
        )
        .map_err(|e| ParseError::InvalidColumns(Box::new(e)))
    }
}

impl<'a> BundleStorage<'a, Unverified> {
    /// The change and op sections: each one's rows and inflated columns.
    /// `stored` is the encoded sections, kept when one was compressed.
    pub(crate) fn from_sections(
        actors: Vec<ActorId>,
        (change_rows, change_wire): (usize, &[u8]),
        (op_rows, op_wire): (usize, &[u8]),
        stored: Option<Vec<u8>>,
    ) -> Result<BundleStorage<'static, Unverified>, ParseError> {
        let mut bytes = Vec::with_capacity(change_wire.len() + op_wire.len());
        let mut change_columns = ChangeColumns::default();
        let changes_meta = wire::read_section(
            &wire::CHANGE_COLS,
            change_rows,
            change_wire,
            &mut bytes,
            &mut change_columns,
        )?;
        let changes_end = bytes.len();
        // run lengths claim rows for free, so load none that the members
        // don't account for
        let num_ops = change_columns.num_ops.iter().runs().fold(0u64, |sum, run| {
            sum.saturating_add(run.value.saturating_mul(run.count as u64))
        });
        if op_rows as u64 > num_ops {
            return Err(ParseError::InvalidChangeMetadata(
                "the ops are not those of the members",
            ));
        }
        let mut op_columns = BundleOpColumns::default();
        let ops_meta = wire::read_section(
            &wire::OP_COLS,
            op_rows,
            op_wire,
            &mut bytes,
            &mut op_columns,
        )?;
        let ops_data = changes_end..bytes.len();
        let bundle_ops = OpSet::from_bundle_columns(op_columns, actors.len())
            .map_err(|e| ParseError::InvalidColumns(Box::new(e)))?;

        Ok(BundleStorage {
            bytes: Cow::Owned(bytes),
            compressed: stored.map_or(Compressed::AsIs, |s| Compressed::Stored(Cow::Owned(s))),
            deps: Vec::new(),
            actors,
            ops_meta,
            ops_data,
            changes_meta,
            changes_data: 0..changes_end,
            change_columns: OnceLock::from(change_columns),
            changes: OnceLock::new(),
            bundle_ops: OnceLock::from(bundle_ops),
            _phantom: PhantomData,
        })
    }

    /// Parsing has already validated the columns. Rows malformed in ways a
    /// column decode cannot see (a map op with a null key, say) are only
    /// caught by [`Self::to_changes`].
    pub(crate) fn verify(self) -> Result<BundleStorage<'a, Verified>, ParseError> {
        let cols = self.change_cols()?;
        for (max_op, num_ops) in cols.max_ops().zip(cols.num_ops()) {
            start_op(max_op as u64, num_ops)?;
        }
        Ok(BundleStorage {
            bytes: self.bytes,
            compressed: self.compressed,
            deps: self.deps,
            actors: self.actors,
            ops_meta: self.ops_meta,
            ops_data: self.ops_data,
            changes_meta: self.changes_meta,
            changes_data: self.changes_data,
            change_columns: self.change_columns,
            changes: self.changes,
            bundle_ops: self.bundle_ops,
            _phantom: PhantomData,
        })
    }
}

impl BundleStorage<'_, Verified> {
    /// Rebuilds the member [`Change`]s, including the deletes that have no
    /// row of their own.
    pub(crate) fn to_changes(&self) -> Result<Vec<Change>, ParseError> {
        let actors = ActorTable::from_sorted(self.actors.clone())?;
        let ops = self.ops()?;
        let mut collector = self.collector(&actors)?;
        self.feed(&ops, &mut collector)?;
        collector
            .decode_bundle(&actors, &self.deps)
            .map_err(|e| ParseError::DecodeBundle(Box::new(e)))
    }

    /// Every member's hash, hashing each as soon as its ops are in, as a
    /// document load does.
    pub(crate) fn hash_members(&self) -> Result<Vec<ChangeHash>, ParseError> {
        let actors = ActorTable::from_sorted(self.actors.clone())?;
        let ops = self.ops()?;
        let mut collector = self.collector(&actors)?.hashing_bundle(&self.deps);
        self.feed(&ops, &mut collector)?;
        let collected = collector
            .collect_hashes()
            .map_err(|e| ParseError::DecodeBundle(Box::new(e)))?;
        Ok(collected.hashes)
    }

    fn ops(&self) -> Result<Cow<'_, OpSet>, ParseError> {
        match self.bundle_ops.get() {
            Some(ops) => Ok(Cow::Borrowed(ops)),
            None => self.load_bundle_ops().map(Cow::Owned),
        }
    }

    fn feed<'c>(
        &self,
        ops: &'c OpSet,
        collector: &mut ChangeCollector<'c>,
    ) -> Result<(), ParseError> {
        let mut preds =
            ExternalPreds::new(&self.ops_meta.columns, &self.bytes[self.ops_data.clone()]);
        let mut rows = RowCheck::new(self.deps.is_empty());
        collector.process_all_ops_with(ops, |op, out| {
            preds.next_row(out)?;
            rows.check(op, out)
        })?;
        rows.finish()?;
        if !collector.has_every_op() {
            return Err(ParseError::InvalidOp("not as many as the changes have"));
        }
        Ok(())
    }

    pub(crate) fn deps(&self) -> &[ChangeHash] {
        &self.deps
    }
}

/// Checks the rows of a bundle one at a time: that a change could have made
/// each, and, if `whole`, that they are in document order. Without the
/// document, only a bundle with no external deps can show that.
struct RowCheck<'a> {
    whole: bool,
    /// the last row's object, and whether its keys make it a sequence: only a
    /// document can tell whether that is right
    object: Option<(ObjId, bool)>,
    key: KeyRef<'a>,
    id: OpId,
    /// the last element of the object, under those it was inserted after
    elements: Vec<OpId>,
    mark_begins: HashSet<(ObjId, OpId)>,
    mark_ends: Vec<(ObjId, OpId)>,
}

impl<'a> RowCheck<'a> {
    fn new(whole: bool) -> Self {
        RowCheck {
            whole,
            object: None,
            key: KeyRef::Map(Cow::Borrowed("")),
            id: OpId::default(),
            elements: Vec::new(),
            mark_begins: HashSet::new(),
            mark_ends: Vec::new(),
        }
    }

    /// Fails if a mark ends that never began.
    fn finish(self) -> Result<(), ParseError> {
        let began = |(obj, end): &(ObjId, OpId)| self.mark_begins.contains(&(*obj, end.prev()));
        if self.mark_ends.iter().all(began) {
            Ok(())
        } else {
            Err(ParseError::InvalidOp("a mark ends without beginning"))
        }
    }

    fn check(&mut self, op: &Op<'a>, external_preds: &[OpId]) -> Result<(), ParseError> {
        let seq = matches!(op.key, KeyRef::Seq(_));
        let last_object = self.object.replace((op.obj, seq));
        let same_object = last_object.is_some_and(|(obj, _)| obj == op.obj);
        if (same_object && last_object != self.object) || (op.insert && !seq) {
            return Err(ParseError::InvalidOp("the wrong kind of key"));
        }
        if self.whole {
            let after_object = last_object.is_none_or(|(obj, _)| obj <= op.obj);
            if !after_object || !self.in_order(op, same_object) {
                return Err(ParseError::InvalidOp("it is out of order"));
            }
            self.key = op.key.clone();
            self.id = op.id;
        }
        let mut last_succ = op.id;
        for succ in op.succ() {
            if succ.counter() <= op.id.counter() || succ < last_succ {
                return Err(ParseError::InvalidOp("its successors are out of order"));
            }
            last_succ = succ;
        }
        if external_preds
            .iter()
            .any(|p| p.counter() >= op.id.counter())
            || !follows_its_target(op.id, op.obj, &op.key)
        {
            return Err(ParseError::InvalidOp("it does not come after its target"));
        }
        if op.insert
            && (!external_preds.is_empty()
                || matches!(op.action, Action::Delete | Action::Increment))
        {
            return Err(ParseError::InvalidOp("an insert that creates no element"));
        }
        match op.action {
            Action::Mark if !op.insert => Err(ParseError::InvalidOp("a mark that is not inserted")),
            Action::Mark => {
                if op.mark_name.is_some() {
                    self.mark_begins.insert((op.obj, op.id));
                } else {
                    self.mark_ends.push((op.obj, op.id));
                }
                Ok(())
            }
            _ if op.mark_name.is_some() => {
                Err(ParseError::InvalidOp("a mark's name on another op"))
            }
            Action::Increment
                if !matches!(op.value, ScalarValue::Int(_) | ScalarValue::Uint(_)) =>
            {
                Err(ParseError::InvalidOp("an increment by a non-number"))
            }
            // a delete is stored only as a successor of its preds
            Action::Delete
                if external_preds.is_empty()
                    || op.value != ScalarValue::Null
                    || op.succ().next().is_some() =>
            {
                Err(ParseError::InvalidOp("a delete needs preds and no value"))
            }
            _ => Ok(()),
        }
    }

    fn in_order(&mut self, op: &Op<'a>, same_object: bool) -> bool {
        if !same_object {
            self.elements.clear();
        }
        match &op.key {
            KeyRef::Map(_) if !same_object => true,
            KeyRef::Map(key) => match &self.key {
                KeyRef::Map(last) => key > last || (key == last && op.id > self.id),
                KeyRef::Seq(_) => false,
            },
            KeyRef::Seq(e) if op.insert => {
                let mut sibling = None;
                while self.elements.last().is_some_and(|last| *last != e.0) {
                    sibling = self.elements.pop();
                }
                let anchored = e.is_head() || !self.elements.is_empty();
                self.elements.push(op.id);
                anchored && sibling.is_none_or(|sibling| sibling > op.id)
            }
            KeyRef::Seq(e) => self.elements.last() == Some(&e.0) && op.id > self.id,
        }
    }
}

pub(crate) struct MemberIds {
    pub(crate) actors: Vec<ActorIdx>,
    pub(crate) seqs: Vec<NonZeroU64>,
    pub(crate) heads: Vec<usize>,
    pub(crate) num_deps: usize,
}
