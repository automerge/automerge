//! Adding a type-5 bundle to a document that has every change it builds on,
//! without turning it into changes.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::Automerge;
use crate::change::decode_author_footer;
use crate::change_graph::{is_rehashable, NodeIdx};
use crate::hash_retention::{HashRetention, Retained};
use crate::op_set2::change::BuildChangeMetadata;
use crate::staging::StagedChanges;
use crate::storage::bundle_next::{self, OpColumns};
use crate::storage::load::{ChunkGroupReader, Error as LoadError, MarkOrderValidation};
use crate::storage::{parse, BundleNext};
use crate::types::{is_valid_timestamp, OpId};
use crate::{ActorId, Author, AutomergeError, Change, ChangeHash, LoadOptions, OnPartialLoad};

enum Arrival {
    Changes(Vec<Change>),
    Bundle(Box<BundleNext>),
}

struct Place<'a> {
    /// Their deps are places among them or, from their end on, in `external`.
    members: Vec<BuildChangeMetadata<'a>>,
    named: Vec<(usize, ChangeHash)>,
    external: Vec<NodeIdx>,
    /// The bundle's actors the document lacks, with their authors.
    new_actors: Vec<(ActorId, Option<Author<'static>>)>,
    /// The members the document has, which seem to be the same changes there.
    held: Vec<NodeIdx>,
}

struct Before {
    num_changes: usize,
    staged: StagedChanges,
}

impl Automerge<Retained> {
    /// Add saved changes to a document that has some. What comes before a part
    /// that cannot be read is still added.
    pub(crate) fn load_onto(&mut self, data: &[u8]) -> Result<(), AutomergeError> {
        let is_known = |hash: &ChangeHash| self.change_graph.has_change(hash);
        let reader = ChunkGroupReader::skipping(parse::Input::new(data), &is_known);
        let (arrivals, unread) = self.read_groups(reader);
        // Signed content is a deliberate rejection, not a damaged tail to
        // recover from: nothing in the delivery is applied.
        if let Some(error @ LoadError::SignedContent) = unread {
            return Err(error.into());
        }
        if let Some(error) = self.apply_arrivals(arrivals)?.or(unread) {
            tracing::warn!(err=?error, "partial load");
        }
        Ok(())
    }

    /// Add what follows the history a load began with, or none of it if a
    /// part cannot be read and `on_partial_load` allows that.
    pub(super) fn load_following(
        &mut self,
        reader: ChunkGroupReader<'_>,
        on_partial_load: OnPartialLoad,
    ) -> Result<(), AutomergeError> {
        let (arrivals, unread) = self.read_groups(reader);
        let result = match unread {
            Some(error @ LoadError::SignedContent) => return Err(error.into()),
            Some(error) => Err(error.into()),
            None => self.apply_all_or_nothing(arrivals),
        };
        match (result, on_partial_load) {
            (Err(AutomergeError::Load(_)), OnPartialLoad::Ignore) => Ok(()),
            (result, _) => result,
        }
    }

    pub(crate) fn add_all_or_nothing(&mut self, data: &[u8]) -> Result<(), AutomergeError> {
        if self.is_empty() {
            let options = LoadOptions::new()
                .text_encoding(self.text_encoding())
                .on_partial_load(OnPartialLoad::Error);
            if let Some(loaded) = Self::load_unchecked(data, &options)? {
                return self.fill_with(loaded);
            }
        }
        let is_known = |hash: &ChangeHash| self.change_graph.has_change(hash);
        let reader = ChunkGroupReader::skipping(parse::Input::new(data), &is_known);
        match self.read_groups(reader) {
            (_, Some(error)) => Err(error.into()),
            (arrivals, None) => self.apply_all_or_nothing(arrivals),
        }
    }

    fn read_groups(&self, reader: ChunkGroupReader<'_>) -> (Vec<Arrival>, Option<LoadError>) {
        let mut arrivals = Vec::new();
        for group in reader {
            let group = match group {
                Ok(group) => group,
                Err(error) => return (arrivals, Some(error.error)),
            };
            let changes = match group.into_bundle() {
                Ok(bundle) => {
                    arrivals.push(Arrival::Bundle(bundle));
                    continue;
                }
                Err(group) => group.into_changes(
                    self.text_encoding(),
                    &self.change_graph,
                    MarkOrderValidation::Validate,
                ),
            };
            match changes {
                Ok(changes) => arrivals.push(Arrival::Changes(changes)),
                Err(error) => return (arrivals, Some(error)),
            }
        }
        (arrivals, None)
    }

    /// Returns what is wrong with the first part that cannot be read, having
    /// added those before it. Adds nothing if it fails.
    fn apply_arrivals(
        &mut self,
        arrivals: Vec<Arrival>,
    ) -> Result<Option<LoadError>, AutomergeError> {
        let mut before = None;
        let result = self.apply_in_passes(arrivals, &mut before);
        if let (Err(_), Some(before)) = (&result, before) {
            self.restore(before);
        }
        result
    }

    fn apply_all_or_nothing(&mut self, arrivals: Vec<Arrival>) -> Result<(), AutomergeError> {
        let mut before = None;
        let error = match self.apply_in_passes(arrivals, &mut before) {
            Ok(None) => return Ok(()),
            Ok(Some(error)) => error.into(),
            Err(error) => error,
        };
        if let Some(before) = before {
            self.restore(before);
        }
        Err(error)
    }

    /// Go back to `before`, less the changes that waited then and have failed.
    fn restore(&mut self, mut before: Before) {
        let waiting: HashSet<_> = self.staged.iter().map(Change::hash).collect();
        let was_added = |change: &Change| {
            let actor = self.ops.lookup_actor(change.actor_id());
            let node = actor.and_then(|actor| self.change_graph.node_at(actor, change.seq()));
            node.is_some_and(|node| node.0 as usize >= before.num_changes)
        };
        let failed = before
            .staged
            .iter()
            .filter(|change| !waiting.contains(&change.hash()) && !was_added(change))
            .map(Change::hash)
            .collect();
        before.staged.discard(&failed);
        if self.change_graph.len() > before.num_changes {
            let nodes = (0..before.num_changes as u32).map(NodeIdx);
            let mut document = Self::new_with_encoding(self.text_encoding());
            if !matches!(
                document.copy_changes(self, nodes.clone().collect()),
                Ok(true)
            ) {
                let changes = self.changes_at(&nodes.collect());
                let applied = document.apply_changes(changes);
                applied.expect("they were applied before");
            }
            let filled = self.fill_with(document);
            filled.expect("the actor had this author before");
            // which rows changed since the diff cursor is lost
            self.ops.mark_all_dirty();
        }
        self.staged = before.staged;
    }

    fn remember_state(&self, before: &mut Option<Before>) {
        before.get_or_insert_with(|| Before {
            num_changes: self.change_graph.len(),
            staged: self.staged.clone(),
        });
    }

    /// Sets `before` ahead of any change that might have to be undone.
    fn apply_in_passes(
        &mut self,
        arrivals: Vec<Arrival>,
        before: &mut Option<Before>,
    ) -> Result<Option<LoadError>, AutomergeError> {
        let is_only = arrivals.len() == 1;
        let can_fail_midway = !is_only || !self.staged.is_empty();
        let mut changes = Vec::new();
        let mut coming = HashMap::new();
        let mut unread = None;
        for arrival in arrivals {
            let bundle = match arrival {
                Arrival::Changes(more) => {
                    changes.extend(more);
                    continue;
                }
                Arrival::Bundle(bundle) => bundle,
            };
            if can_fail_midway {
                self.remember_state(before);
            }
            if let Some(missing) = self.first_missing(&bundle, &coming) {
                self.staged.add_bundle(Arc::new(*bundle), missing);
                continue;
            }
            let more = match !is_only && is_quicker_as_changes(&bundle) {
                true => bundle.to_changes(),
                false => {
                    if !changes.is_empty() {
                        self.apply_only(std::mem::take(&mut changes))?;
                    }
                    self.add_bundle(*bundle)?
                        .map_or(Ok(Vec::new()), |b| b.to_changes())
                }
            };
            match more {
                Ok(more) => {
                    let ids = more.iter().map(|c| (c.actor_id().clone(), c.seq()));
                    coming.extend(ids);
                    changes.extend(more);
                }
                Err(error) => {
                    unread = Some(LoadError::InvalidBundleChange(Box::new(error)));
                    break;
                }
            }
        }
        if !changes.is_empty() {
            if unread.is_some() || can_fail_midway {
                self.remember_state(before);
            }
            self.apply_only(changes)?;
        }
        self.apply_ready_bundles()?;
        Ok(unread)
    }
}

impl<H: HashRetention> Automerge<H> {
    /// Add the changes at `nodes` in `other`, parents first, or return false,
    /// having changed nothing, if they have to be added as changes.
    ///
    /// `other` must have every hash its changes' are made from right, which it
    /// has unless its bytes were trusted.
    pub(crate) fn copy_changes(
        &mut self,
        other: &Self,
        nodes: Vec<NodeIdx>,
    ) -> Result<bool, AutomergeError> {
        if !self.staged.loose_changes().is_empty() {
            return Ok(false);
        }
        if nodes.is_empty() {
            return Ok(true);
        }
        let graph = &other.change_graph;
        let members = graph.members_in_order(nodes);
        let named = match graph.keeps_every_hash() {
            true => members.order().iter().copied().enumerate().collect(),
            false => members.named(false),
        };
        let hashed = named.iter().map(|(_, n)| n).chain(members.external());
        let freed = hashed
            .copied()
            .filter(|n| graph.index_to_hash(n.0 as usize).is_none());
        let rebuilt = other.rebuild_hashes(&freed.collect());
        let hash = |n| graph.hash_or(n, &rebuilt);
        let gathered = bundle_next::gather(&other.ops, graph, &members, &named, &hash);
        let Ok(mut bundle) = gathered else {
            return Ok(false);
        };
        if self.is_empty() && bundle.is_closed() {
            return Ok(match bundle.open_unchecked(self.text_encoding()) {
                Ok(Some(copy)) => self.fill_with(copy).is_ok(),
                _ => false,
            });
        }
        let Ok(mut ops) = bundle.take_ops() else {
            return Ok(false);
        };
        // the changes give the caller the error, if they fail too
        Ok(self.apply_bundle(&bundle, &mut ops).unwrap_or(false))
    }

    /// `coming` gives the last sequence number of each actor.
    fn first_missing(
        &self,
        bundle: &BundleNext,
        coming: &HashMap<ActorId, u64>,
    ) -> Option<(ActorId, u64)> {
        let previous = bundle.first_seqs().map(|(actor, seq)| (actor, seq - 1));
        let deps = bundle.dep_ids().map(|(actor, seq, _)| (actor, seq));
        let mut needed = deps.chain(previous);
        let missing = needed.find(|(actor, seq)| {
            let has = coming.get(actor).copied().unwrap_or(0);
            has.max(self.seq_for_actor(actor)) < *seq
        });
        missing.map(|(actor, seq)| (actor.clone(), seq))
    }

    /// [`Self::apply_ready_bundles`] after what the caller gave has been added,
    /// so that a bundle from an earlier call cannot make this one fail.
    pub(crate) fn apply_waiting_bundles(&mut self) {
        if let Err(error) = self.apply_ready_bundles() {
            tracing::warn!(err=?error, "dropped a bundle that waited");
        }
    }

    /// Add the staged bundles that no longer wait for anything. One that fails
    /// is dropped and the rest are still added.
    fn apply_ready_bundles(&mut self) -> Result<(), AutomergeError> {
        let mut result = Ok(());
        loop {
            let mut staged = std::mem::take(&mut self.staged);
            let ready = staged.take_ready_bundles(|actor| self.seq_for_actor(actor));
            self.staged = staged;
            if ready.is_empty() {
                return result;
            }
            for bundle in ready {
                if let Some(missing) = self.first_missing(&bundle, &HashMap::new()) {
                    self.staged.add_bundle(bundle, missing);
                    continue;
                }
                let added = self.add_bundle(Arc::unwrap_or_clone(bundle));
                let added = added.and_then(|bundle| match bundle.map(|b| b.to_changes()) {
                    None => Ok(()),
                    Some(Ok(changes)) => self.apply_only(changes),
                    Some(Err(error)) => Err(LoadError::InvalidBundleChange(Box::new(error)).into()),
                });
                result = result.and(added);
            }
        }
    }

    /// Changes nothing if it gives the bundle back.
    fn add_bundle(&mut self, mut bundle: BundleNext) -> Result<Option<BundleNext>, AutomergeError> {
        let has_loose = !self.staged.loose_changes().is_empty();
        if self.change_graph.is_empty() && bundle.is_closed() && !has_loose {
            let opened = bundle.clone().open_unchecked(self.text_encoding());
            let Ok(Some(document)) = opened else {
                return Ok(Some(bundle));
            };
            let staged = std::mem::take(&mut self.staged);
            let filled = self.fill_with(document);
            self.staged = staged;
            return filled.map(|()| None);
        }
        let Ok(mut ops) = bundle.take_ops() else {
            return Ok(Some(bundle));
        };
        if self.apply_bundle(&bundle, &mut ops)? {
            return Ok(None);
        }
        bundle.put_ops(ops);
        Ok(Some(bundle))
    }

    /// Changes nothing if it returns false.
    #[inline(never)]
    fn apply_bundle(
        &mut self,
        bundle: &BundleNext,
        ops: &mut OpColumns,
    ) -> Result<bool, AutomergeError> {
        let Some(mut place) = self.place_bundle(bundle) else {
            return Ok(false);
        };
        if !place.held.is_empty() {
            let held = std::mem::take(&mut place.held);
            let held = self.change_graph.members_in_order(held);
            let gathered = bundle_next::gather_ops(&self.ops, &held);
            let Ok(gathered) = gathered else {
                return Ok(false);
            };
            if place.members.is_empty() {
                return Ok(bundle.has_ops(ops, &gathered));
            }
            let clock_before = self.change_graph.current_clock();
            let known: Vec<_> = bundle
                .actors()
                .iter()
                .map(|actor| self.ops.lookup_actor(actor))
                .collect();
            let is_held = |id: OpId| {
                known[id.actor()]
                    .is_some_and(|actor| clock_before.covers(&OpId::new(id.counter(), actor)))
            };
            match bundle.without_held(ops, is_held, &gathered) {
                Ok(Some(new)) => *ops = new,
                Ok(None) | Err(_) => return Ok(false),
            }
        }

        let new_actors = self.enter_actors(std::mem::take(&mut place.new_actors));
        let lookup = |actor| self.ops.lookup_actor(actor).expect("entered above");
        let actors: Vec<usize> = bundle.actors().iter().map(lookup).collect();

        self.assert_mask_derived();
        let clock_before = self.change_graph.current_clock();
        let last_op = |m: &BuildChangeMetadata<'_>| OpId::new(m.max_op, actors[m.actor]);
        let mask = self
            .mask()
            .filter(|mask| place.members.iter().any(|m| mask.hides(&last_op(m))));
        let mask = mask.map(|mask| mask.clock().clone());
        let ops = std::mem::take(ops);
        let batch = match ops.place(&actors, &self.ops, &clock_before, mask.as_ref()) {
            Ok(batch) => batch,
            Err(error) => {
                self.remove_actors(&new_actors);
                return Err(error);
            }
        };

        self.change_graph.add_unhashed(
            &place.members,
            &actors,
            &place.external,
            &place.named,
            &mut self.authors,
        );
        let resolved = self
            .visibility
            .pending()
            .any(|name| H::find(&self.change_graph, &self.ops.actors, name).is_some());
        self.commit_batch(batch, resolved);
        self.update_kept_hashes();
        Ok(true)
    }

    /// `None` if they have to be added as changes.
    fn place_bundle<'b>(&mut self, bundle: &'b BundleNext) -> Option<Place<'b>> {
        let mut members = bundle.members().ok()?;
        let known: Vec<_> = bundle
            .actors()
            .iter()
            .map(|actor| self.ops.lookup_actor(actor))
            .collect();
        let held = self.held_members(bundle, &members, &known)?;
        let has_new = held.contains(&None);
        if has_new && (!self.staged.loose_changes().is_empty() || self.ops.len() == 0) {
            return None;
        }
        let deps = bundle
            .dep_ids()
            .map(|(actor, seq, hash)| {
                let actor = self.ops.lookup_actor(actor)?;
                Some((self.change_graph.node_at(actor, seq)?, hash))
            })
            .collect::<Option<Vec<_>>>()?;
        if has_new && deps.is_empty() && is_rehashable(bundle.num_changes(), bundle.num_ops()) {
            return None;
        }
        // With nothing to add, the ones kept are enough: rebuilding is slow.
        if has_new {
            self.restore_hashes(deps.iter().map(|(node, _)| *node).collect());
        }
        let kept = |n: &NodeIdx| self.change_graph.index_to_hash(n.0 as usize);
        if deps
            .iter()
            .any(|(n, hash)| kept(n).is_some_and(|kept| kept != *hash))
        {
            return None;
        }
        let mut external: Vec<_> = deps.into_iter().map(|(node, _)| node).collect();
        let mut named = bundle.named().to_vec();
        if held.iter().any(Option::is_some) {
            remove_held(&held, &mut members, &mut named, &mut external);
        }

        let mut last: Vec<_> = known
            .iter()
            .map(|actor| {
                actor.map_or((0, 0), |actor| {
                    let graph = &self.change_graph;
                    (graph.seq_for_actor(actor), graph.max_op_for_actor(actor))
                })
            })
            .collect();
        let mut first_changes = HashMap::new();
        for member in &members {
            let (seq, max_op) = &mut last[member.actor];
            let author = decode_author_footer(&member.extra);
            if member.seq != *seq + 1
                || member.start_op <= *max_op
                || !is_valid_timestamp(member.timestamp)
                || (member.seq > 1 && author.is_some())
            {
                return None;
            }
            (*seq, *max_op) = (member.seq, member.max_op);
            if member.seq == 1 {
                first_changes.insert(member.actor, author.map(Author::into_owned));
            }
        }
        // an op may name an actor with no change in either
        let is_unknown = |i: &usize| known[*i].is_none() && !first_changes.contains_key(i);
        if (0..known.len()).any(|i| is_unknown(&i)) {
            return None;
        }
        let new_actors = first_changes
            .into_iter()
            .map(|(i, author)| (bundle.actors()[i].clone(), author))
            .collect();
        Some(Place {
            members,
            named,
            external,
            new_actors,
            held: held.into_iter().flatten().collect(),
        })
    }

    /// `None` if it has another change in the place of one.
    fn held_members(
        &self,
        bundle: &BundleNext,
        members: &[BuildChangeMetadata<'_>],
        known: &[Option<usize>],
    ) -> Option<Vec<Option<NodeIdx>>> {
        let graph = &self.change_graph;
        let node = |m: &BuildChangeMetadata<'_>| graph.node_at(known[m.actor]?, m.seq);
        let held: Vec<_> = members.iter().map(node).collect();
        let external = bundle.dep_ids().map(|(actor, seq, _)| {
            let actor = self.ops.lookup_actor(actor)?;
            graph.node_at(actor, seq)
        });
        let nodes: Vec<_> = held.iter().copied().chain(external).collect();
        // Most hashes are freed, and rebuilding one can take its whole history.
        let is_same = |(node, member): (&Option<NodeIdx>, _)| {
            node.is_none_or(|node| graph.is_like(node, member, &nodes))
        };
        let has_hash = |(place, hash): &(usize, ChangeHash)| {
            let kept = held[*place].and_then(|node| graph.index_to_hash(node.0 as usize));
            kept.is_none_or(|kept| kept == *hash)
        };
        let is_same = held.iter().zip(members).all(is_same) && bundle.named().iter().all(has_hash);
        is_same.then_some(held)
    }
}

fn remove_held(
    held: &[Option<NodeIdx>],
    members: &mut Vec<BuildChangeMetadata<'_>>,
    named: &mut Vec<(usize, ChangeHash)>,
    external: &mut Vec<NodeIdx>,
) {
    let mut num_kept = 0;
    let places: Vec<_> = held
        .iter()
        .map(|node| match node {
            Some(node) => Err(*node),
            None => {
                num_kept += 1;
                Ok(num_kept - 1)
            }
        })
        .collect();
    let mut is_held = held.iter().map(Option::is_some);
    members.retain(|_| !is_held.next().expect("one for each member"));
    for dep in members.iter_mut().flat_map(|m| &mut m.deps) {
        let place = match places.get(*dep as usize) {
            Some(Ok(place)) => *place,
            Some(Err(node)) => {
                external.push(*node);
                num_kept + external.len() - 1
            }
            None => *dep as usize - held.len() + num_kept,
        };
        *dep = place as u64;
    }
    named.retain_mut(|(place, _)| match places[*place] {
        Ok(new) => {
            *place = new;
            true
        }
        Err(_) => false,
    });
}

/// Changes share one pass over the document, where each bundle takes its own.
fn is_quicker_as_changes(bundle: &BundleNext) -> bool {
    bundle.num_changes() <= 4 && bundle.num_ops() <= 64
}

#[cfg(test)]
mod tests {
    use crate::next::transaction::Transactable as _;
    use crate::next::{AutoCommit, Automerge, ReadDoc as _};
    use crate::storage::{parse::Input, BundleNext, Chunk};
    use crate::transaction::CommitOptions;
    use crate::types::small_fragments::SmallFragments;
    use crate::{Author, AutomergeError, ChangeId, Config, ObjType, SaveFormat, SaveOptions, ROOT};

    fn author(n: u8) -> Author<'static> {
        Author::from(vec![n; 4])
    }

    /// Documents of two authors that take turns editing a text and a counter,
    /// each turn starting from all of the other's changes.
    fn take_turns(turns: usize) -> (AutoCommit, Vec<ChangeId>) {
        let new = |n| AutoCommit::from_config(Config::default().author(Some(author(n))));
        let mut docs = [new(1), new(2)];
        let text = docs[0].put_object(ROOT, "text", ObjType::Text).unwrap();
        docs[0].splice_text(&text, 0, 0, "some text").unwrap();
        docs[0]
            .put(ROOT, "count", crate::ScalarValue::counter(0))
            .unwrap();
        let mut ids = Vec::new();
        for turn in 0..turns {
            let [a, b] = &mut docs;
            for change in 0..3 {
                let len = a.length(&text);
                let at = (turn * 7 + change * 3) % (len - 1);
                a.splice_text(&text, at, (turn % 2) as isize, "ab").unwrap();
                a.increment(ROOT, "count", 1).unwrap();
                a.put(ROOT, "turn", turn as i64).unwrap();
                ids.extend(a.commit_with(CommitOptions::default().with_time(0)));
            }
            b.merge(a).unwrap();
            docs.reverse();
        }
        let [_, doc] = docs;
        (doc, ids)
    }

    fn bundle(bytes: &[u8]) -> Box<BundleNext> {
        match Chunk::parse(Input::new(bytes)).unwrap() {
            (rest, Chunk::BundleNext(bundle)) if rest.is_empty() => bundle,
            _ => panic!("expected a bundle"),
        }
    }

    impl Automerge {
        fn apply_alone(&mut self, bundle: &BundleNext) -> Result<bool, AutomergeError> {
            self.apply_bundle(bundle, &mut bundle.clone().take_ops().unwrap())
        }
    }

    fn document_save(doc: &Automerge) -> Vec<u8> {
        doc.save_with_options(SaveOptions {
            format: SaveFormat::Document,
            ..Default::default()
        })
    }

    #[test]
    fn a_bundle_added_by_column_leaves_the_document_its_changes_would() {
        let _small = SmallFragments::new(3);
        let (mut doc, ids) = take_turns(20);
        for boundary in [None, Some(4), Some(31), Some(40)] {
            let mut by_column = doc.fork_at(&ids[5..6]).unwrap();
            if let Some(i) = boundary {
                by_column.mask_author(author(1), &ids[i..=i]);
                by_column.mask_author(author(2), &ids[i..=i]);
            }
            by_column.update_diff_cursor();
            let mut by_change = by_column.clone();
            for (from, to) in [(5, 6), (6, 30), (30, 59)] {
                let bytes = doc.fork_at(&ids[to..=to]).unwrap();
                let bytes = bytes.doc.save_after(&ids[from..=from]).unwrap();
                let bundle = bundle(&bytes);
                assert!(by_column.doc.apply_alone(&bundle).unwrap());
                by_change
                    .apply_changes(bundle.to_changes().unwrap())
                    .unwrap();

                assert_eq!(by_column.get_heads(), ids[to..=to]);
                assert_eq!(by_column.diff_incremental(), by_change.diff_incremental());
                assert_eq!(document_save(&by_column.doc), document_save(&by_change.doc));
                // adding it again changes nothing
                assert!(by_column.doc.apply_alone(&bundle).unwrap());
                assert_eq!(document_save(&by_column.doc), document_save(&by_change.doc));
            }
            by_column.doc.into_audit().unwrap().validate_document();
        }
    }

    #[test]
    fn a_bundle_may_overlap_the_document_or_come_before_what_it_needs() {
        let _small = SmallFragments::new(3);
        let (mut doc, ids) = take_turns(20);
        let at = |doc: &mut AutoCommit, i: usize| doc.fork_at(&ids[i..=i]).unwrap();
        let mut early = at(&mut doc, 9);
        let middle = at(&mut doc, 29).save_after(&ids[9..=9]).unwrap();
        let late = doc.save_after(&ids[29..=29]).unwrap();
        let overlapping = doc.save_after(&ids[..1]).unwrap();

        let mut overlapped = early.clone();
        assert!(overlapped.doc.apply_alone(&bundle(&overlapping)).unwrap());
        assert_eq!(overlapped.save(), doc.save());

        assert!(!early.doc.apply_alone(&bundle(&late)).unwrap());
        early.load_incremental(&late).unwrap();
        assert_eq!(early.get_heads(), ids[9..=9]);
        early.load_incremental(&middle).unwrap();
        assert_eq!(early.save(), doc.save());
    }

    #[test]
    fn a_bundle_from_another_history_of_an_actor_is_an_error() {
        let _small = SmallFragments::new(3);
        let mut doc = AutoCommit::new();
        let commit = |doc: &mut AutoCommit, n: i64| {
            doc.put(ROOT, "n", n).unwrap();
            doc.commit().unwrap()
        };
        commit(&mut doc, 0);
        let known = doc.get_heads();
        #[allow(deprecated)]
        let mut forked = doc.fork().with_actor(doc.get_actor().clone()).unwrap();
        (31..40).for_each(|n| drop(commit(&mut forked, n)));
        let bytes = forked.save_after(&known).unwrap();

        // the changes they share a place with are alike in all but their ops
        for num_changes in [1, 5, 30] {
            let mut doc = doc.clone();
            (1..=num_changes).for_each(|n| drop(commit(&mut doc, n)));
            let before = document_save(&doc.doc);
            let error = doc.load_incremental(&bytes).unwrap_err();
            let is_expected = matches!(error, AutomergeError::DuplicateSeqNumber(..));
            assert!(is_expected, "{error}");
            assert_eq!(document_save(&doc.doc), before);
        }
    }

    #[test]
    fn a_small_history_can_join_an_unrelated_one() {
        let commit = |doc: &mut AutoCommit, key: &str, n: i64| {
            for n in 0..n {
                doc.put(ROOT, key, n).unwrap();
                doc.commit();
            }
        };
        let mut theirs = AutoCommit::new();
        commit(&mut theirs, "theirs", 5);
        for ours in [1, 600] {
            let mut doc = AutoCommit::new();
            commit(&mut doc, "ours", ours);
            doc.load_incremental(&theirs.save()).unwrap();
            assert_eq!(doc.get_heads().len(), 2);
            doc.fragments(..);
            let saved = doc.save();
            assert_eq!(AutoCommit::load(&saved).unwrap().save(), saved);
        }
    }

    #[test]
    fn a_dep_from_another_history_of_an_actor_is_missing_even_if_its_hash_was_freed() {
        let _small = SmallFragments::new(3);
        let commit = |doc: &mut AutoCommit, n: i64| {
            doc.put(ROOT, "n", n).unwrap();
            doc.commit().unwrap()
        };
        let mut doc = AutoCommit::new();
        commit(&mut doc, 0);
        #[allow(deprecated)]
        let mut forked = doc.fork().with_actor(doc.get_actor().clone()).unwrap();
        (1..500).for_each(|n| drop(commit(&mut doc, n)));
        let freed: std::collections::BTreeSet<_> = doc.doc.change_graph.unhashed_nodes().collect();
        let actor = doc.doc.ops.lookup_actor(doc.get_actor()).unwrap();

        let mut tested = 0;
        for n in 1..100 {
            commit(&mut forked, -n);
            let node = doc.doc.change_graph.node_at(actor, n as u64 + 1).unwrap();
            if !freed.contains(&node) {
                continue;
            }
            let known = forked.get_heads();
            let mut other = forked.fork();
            commit(&mut other, n);
            let mut doc = doc.clone();
            let before = doc.get_heads();
            doc.load_incremental(&other.save_after(&known).unwrap())
                .unwrap();
            assert_eq!(doc.get_heads(), before);
            tested += 1;
        }
        assert!(tested > 0);
    }

    #[test]
    fn bundles_can_come_one_by_one_or_together() {
        let _small = SmallFragments::new(3);
        let (mut doc, ids) = take_turns(20);
        let base = doc.fork_at(&ids[5..6]).unwrap();
        let ends = [6, 7, 8, 30, 31, 50, 58, 59];
        let mut from = 5;
        let parts = ends.map(|to| {
            let mut at = doc.fork_at(&ids[to..=to]).unwrap();
            let part = at.save_after(&ids[from..=from]).unwrap();
            from = to;
            part
        });
        let mut one_by_one = base.clone();
        for part in &parts {
            one_by_one.load_incremental(part).unwrap();
        }
        let mut together = base;
        together.load_incremental(&parts.concat()).unwrap();
        for loaded in [&one_by_one, &together] {
            assert_eq!(document_save(&loaded.doc), document_save(&doc.doc));
        }
    }

    #[test]
    fn a_load_that_fails_midway_changes_nothing() {
        let list = |actor: u8, n: i64| {
            #[allow(deprecated)]
            let mut doc = AutoCommit::new()
                .with_actor(crate::ActorId::from([actor]))
                .unwrap();
            let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
            (0..n).for_each(|i| doc.insert(&list, 0, i).unwrap());
            doc.commit();
            doc
        };
        let base = list(1, 100);
        let saves = [list(2, 6000), list(1, 6001)].map(|mut doc| doc.save());

        let mut doc = base.clone();
        let before = doc.save();
        let error = doc.load_incremental(&saves.concat()).unwrap_err();
        let is_expected = matches!(error, AutomergeError::DuplicateSeqNumber(..));
        assert!(is_expected, "{error}");
        assert_eq!(doc.save(), before);
        assert!(doc.apply_fragments(&saves).is_err());
        assert_eq!(doc.save(), before);
        doc.load_incremental(&saves[0]).unwrap();
        assert_eq!(doc.get_heads().len(), 2);
    }

    #[test]
    fn a_bundle_whose_ops_do_not_fit_changes_nothing() {
        let _small = SmallFragments::new(3);
        let mut base = AutoCommit::new();
        let list = base.put_object(ROOT, "list", ObjType::List).unwrap();
        base.insert(&list, 0, 1).unwrap();
        base.commit();
        let mut peer = base.fork();
        let known = base.get_heads();
        peer.put(&list, 0, 2).unwrap();
        peer.commit();
        let mut bundle = bundle(&peer.save_after(&known).unwrap());
        let mut ops = bundle.take_ops().unwrap();
        ops.shift_preds_for_test();
        bundle.put_ops(ops);

        let before = document_save(&base.doc);
        let actors = base.doc.ops.actors.len();
        assert!(base.doc.apply_alone(&bundle).is_err());
        assert_eq!(base.doc.ops.actors.len(), actors);
        assert_eq!(document_save(&base.doc), before);
    }

    #[test]
    fn a_merge_is_the_same_by_column_as_by_change() {
        for seed in 0..30 {
            let (mut peers, heads) = crate::storage::bundle_next::tests::random_peers(seed);
            for (a, b) in [(0, 1), (1, 2), (2, 0)] {
                let from = peers[b].document().clone();
                let into = peers[a].document();
                for mut into in [into.clone(), crate::Automerge::new()] {
                    let mut by_change = into.clone();
                    let added = by_change.nodes_added(&from);
                    by_change.merge_changes(&from, added.clone()).unwrap();

                    let order = from.change_graph.in_ready_order(added);
                    let is_small = order.len() < 2;
                    assert!(into.copy_changes(&from, order).unwrap() || is_small);
                    if !is_small {
                        assert_eq!(into.save(), by_change.save());
                        into.ops.debug_cmp(&by_change.ops);
                    }
                }
            }
            let doc = peers[0].document();
            for heads in &heads {
                let fork = doc.fork_at(heads).unwrap();
                let nodes = doc.history_nodes(heads).unwrap().into_iter();
                let hashes = nodes.map(|n| doc.change_graph.hash(n));
                let mut by_change = crate::Automerge::new();
                by_change
                    .apply_changes(doc.get_changes_by_hashes(hashes).unwrap())
                    .unwrap();
                assert_eq!(fork.save(), by_change.save());
                fork.ops.debug_cmp(&by_change.ops);
            }
        }
    }

    #[test]
    fn bundles_may_come_in_any_order_and_overlap() {
        use rand::prelude::*;
        for seed in 0..40 {
            let mut rng = rand::rngs::SmallRng::seed_from_u64(seed);
            let (mut peers, heads) = crate::storage::bundle_next::tests::random_peers(seed);
            let audited = peers[0].document().clone();
            let id = |hash| audited.id_of(hash).unwrap();
            let mut ids: Vec<Vec<_>> = heads.iter().map(|h| h.iter().map(id).collect()).collect();
            ids.push(audited.get_heads().iter().map(id).collect());
            let doc = audited.into_next().unwrap();

            let mut spans: Vec<_> = (1..ids.len()).map(|i| (i - 1, i)).collect();
            for _ in 0..5 {
                let i = rng.random_range(1..ids.len());
                spans.push((rng.random_range(0..i), i));
            }
            let part = |(from, to): (usize, usize)| {
                let until = doc.fork_at(&ids[to][..]).unwrap();
                until.save_after(&ids[from]).unwrap()
            };
            let mut parts: Vec<_> = spans.into_iter().map(part).collect();
            let start = doc.fork_at(&ids[0][..]).unwrap();
            let first = start.save_after(&[]).unwrap();
            for with_start in [true, false] {
                let mut into = [start.clone(), start.clone(), Automerge::new()];
                if !with_start {
                    parts.push(first.clone());
                    into[0] = Automerge::new();
                    into[1] = Automerge::new();
                }
                parts.shuffle(&mut rng);
                for part in &parts {
                    into[0].load_incremental(part).unwrap();
                }
                into[1].load_incremental(&parts.concat()).unwrap();
                into[2].load_incremental(&first).unwrap();
                into[2].apply_fragments(&parts).unwrap();
                for mut into in into {
                    assert!(into.staged.is_empty());
                    let mut heads = [into.get_heads(), doc.get_heads()];
                    heads.iter_mut().for_each(|heads| heads.sort());
                    assert_eq!(heads[0], heads[1]);
                    into.ops.debug_cmp(&doc.ops);
                    into.merge(&mut doc.clone()).unwrap();
                    let audited = into.into_audit().unwrap();
                    assert_eq!(audited.get_changes(&[]).len(), doc.change_graph.len());
                }
            }
        }
    }

    #[test]
    fn a_failed_delivery_is_undone() {
        let (mut peers, heads) = crate::storage::bundle_next::tests::random_peers(1);
        let audited = peers[0].document().clone();
        let start = audited.fork_at(&heads[2]).unwrap();
        let mut parts = Vec::new();
        for i in 3..heads.len() {
            let since: Vec<_> = heads[i - 1]
                .iter()
                .map(|h| audited.id_of(h).unwrap())
                .collect();
            let until = audited.fork_at(&heads[i]).unwrap().into_next().unwrap();
            parts.push(until.save_after(&since).unwrap());
        }
        let mut into = start.into_next().unwrap();
        // it waits, and is still there afterwards
        into.load_incremental(&parts[4]).unwrap();
        let before = [into.save(), document_save(&into)];
        let broken = parts[1].len() - 1;
        parts[1][broken] ^= 1;
        into.apply_fragments(&parts[..2]).unwrap_err();
        assert_eq!([into.save(), document_save(&into)], before);
        let actor = into.get_actor().clone();
        parts[1][broken] ^= 1;
        into.apply_fragments(&parts).unwrap();
        assert!(into.staged.is_empty());
        assert_eq!(into.get_actor(), &actor);
    }

    /// A document of 200 changes to each of `keys` in turn, and those as saves.
    fn chain(actor: u8, keys: &[&str]) -> (AutoCommit, Vec<Vec<u8>>) {
        #[allow(deprecated)]
        let mut doc = AutoCommit::new()
            .with_actor(crate::ActorId::from([actor]))
            .unwrap();
        let parts = keys.iter().map(|key| {
            let from = doc.get_heads();
            for n in 0..200 {
                doc.put(ROOT, *key, n).unwrap();
                doc.commit_with(CommitOptions::default().with_time(0));
            }
            doc.save_after(&from).unwrap()
        });
        let parts = parts.collect();
        (doc, parts)
    }

    #[test]
    fn a_change_that_waits_joins_the_history_that_fills_an_empty_document() {
        let (mut doc, _) = chain(1, &["a"; 30]);
        let history = doc.save();
        let known = doc.get_heads();
        doc.put(ROOT, "last", 1).unwrap();
        doc.commit();
        let last = doc.get_changes(&known).unwrap();
        for deliver in [
            |doc: &mut AutoCommit, bytes: &[u8]| doc.load_incremental(bytes).map(drop),
            |doc: &mut AutoCommit, bytes: &[u8]| doc.apply_fragments([bytes]),
        ] {
            let mut into = AutoCommit::new();
            into.apply_changes(last.clone()).unwrap();
            deliver(&mut into, &history).unwrap();
            assert!(into.doc.staged.is_empty());
            assert_eq!(into.get_heads(), doc.get_heads());
        }
    }

    #[test]
    fn a_failed_delivery_leaves_the_incremental_diff_right() {
        let (mut base, _) = chain(1, &["a", "b"]);
        let (_, good) = chain(2, &["c"]);
        let (_, bad) = chain(1, &["d"]);
        let mut twin = base.clone();
        for doc in [&mut base, &mut twin] {
            doc.update_diff_cursor();
            doc.delete(ROOT, "a").unwrap();
            doc.commit_with(CommitOptions::default().with_time(0));
        }
        base.load_incremental(&[&good[0][..], &bad[0]].concat())
            .unwrap_err();
        assert_eq!(base.get_heads(), twin.get_heads());
        let patches = twin.diff_incremental();
        assert_eq!(patches.len(), 1);
        assert_eq!(base.diff_incremental(), patches);
    }

    #[test]
    fn a_bundle_that_waited_and_does_not_fit_fails_the_delivery_whole() {
        let (_, needed) = chain(1, &["a"]);
        let (ours, _) = chain(2, &["b"]);
        #[allow(deprecated)]
        let mut other = AutoCommit::new()
            .with_actor(crate::ActorId::from([2]))
            .unwrap();
        other.load_incremental(&needed[0]).unwrap();
        let from = other.get_heads();
        for n in 0..200 {
            other.put(ROOT, "d", n).unwrap();
            other.commit();
        }
        let late = other.save_after(&from).unwrap();

        let mut into = ours;
        into.load_incremental(&late).unwrap();
        let before = into.get_heads();
        let mut by_change = into.clone();
        into.apply_fragments(&needed).unwrap_err();
        assert_eq!(into.get_heads(), before);
        into.apply_fragments(&needed).unwrap();
        assert_eq!(into.get_heads().len(), 2);

        let changes = bundle(&needed[0]).to_changes().unwrap();
        by_change.apply_changes(changes).unwrap();
        assert_eq!(by_change.get_heads(), into.get_heads());
    }

    #[test]
    fn a_failed_delivery_keeps_the_changes_that_waited_and_did_not_fail() {
        let (mut doc, parts) = chain(1, &["a", "b", "c"]);
        let (mut into, _) = chain(2, &["d"]);
        let (_, conflicting) = chain(2, &["e"]);
        into.load_incremental(&parts[0]).unwrap();
        let waiting = bundle(&parts[2]).to_changes().unwrap();
        into.apply_changes(waiting).unwrap();
        into.apply_fragments([&parts[1], &conflicting[0]])
            .unwrap_err();
        into.apply_fragments([&parts[1]]).unwrap();
        assert!(into.get_heads().contains(&doc.get_heads()[0]));
    }

    #[test]
    fn a_document_converts_while_a_bundle_waits() {
        let (mut doc, parts) = chain(1, &["a", "b", "c"]);
        let mut into = AutoCommit::new();
        into.load_incremental(&parts[0]).unwrap();
        into.load_incremental(&parts[2]).unwrap();
        let mut into = into.doc.into_audit().unwrap();
        let all = doc.get_changes(&[]).unwrap();
        into.apply_changes(all[200..400].to_vec()).unwrap();
        assert_eq!(into.get_heads().len(), 1);
        assert_eq!(into.get_changes(&[]).len(), 600);
        into.validate_document();
    }

    #[test]
    fn dropping_a_waiting_branch_drops_the_bundles_and_changes_on_it() {
        #[allow(deprecated)]
        let new = |actor: u8| {
            let doc = AutoCommit::new();
            doc.with_actor(crate::ActorId::from([actor])).unwrap()
        };
        // each actor adds one change on top of the one before
        let mut parts = Vec::new();
        let mut last = new(1);
        for actor in 1..=6 {
            let mut doc = new(actor);
            doc.merge(&mut last).unwrap();
            let from = doc.get_heads();
            doc.put(ROOT, "key", i64::from(actor)).unwrap();
            doc.commit();
            parts.push(doc.save_after(&from).unwrap());
            last = doc;
        }
        for bundled in [[true, false, true, false], [false, true, false, true]] {
            let mut into = new(2);
            for (part, bundled) in std::iter::zip(&parts[2..], bundled) {
                if bundled {
                    into.load_incremental(part).unwrap();
                } else {
                    let changes = bundle(part).to_changes().unwrap();
                    into.apply_changes(changes).unwrap();
                }
            }
            let second = bundle(&parts[1]).to_changes().unwrap();
            into.apply_changes(second).unwrap();
            assert!(!into.doc.staged.is_empty());
            into.put(ROOT, "key", "ours").unwrap();
            into.commit();
            assert!(into.doc.staged.is_empty());
        }
    }
}
