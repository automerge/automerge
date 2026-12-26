//! Coordinate incoming change validation and application.
//!
//! [`Automerge::apply_changes_batch`] stages validated changes and
//! applies causally ready history. Operation conversion and application are
//! handled by [`BatchApply`].

use crate::hash_retention::HashRetention;
use std::collections::{HashMap, HashSet};

use crate::op_set2::change::batch::{BatchApply, ResolvedBatch};
use crate::signature::error::AttestationError;
use crate::staging::{ChangeBatch, StagedChanges};
use crate::types::is_valid_timestamp;
use crate::{ActorId, Author, AutomergeError, Change, Fragment};

use super::view::Mask;
use super::{ActorMaintenance, AuthorRegistration, Automerge, History, HistoryUpdate};

#[cfg(test)]
#[allow(deprecated)]
mod tests;

/// Grouping knowledge supplied separately from the ordered change contents.
///
/// Known descriptors come from an internal producer and may cover only part of
/// the input. Neither raw changes nor generic bundles establish this knowledge.
enum Grouping {
    Unclassified,
    Known(Vec<Fragment>),
}

impl<H: HashRetention> Automerge<H> {
    pub fn apply_changes_batch<I>(&mut self, changes: I) -> Result<(), AutomergeError>
    where
        I: IntoIterator,
        I::Item: TryInto<crate::LoadedGroup>,
        AutomergeError: From<<I::Item as TryInto<crate::LoadedGroup>>::Error>,
    {
        use crate::storage::load::LoadedGroupBody;

        let groups: Vec<crate::LoadedGroup> = changes
            .into_iter()
            .map(|item| item.try_into().map_err(AutomergeError::from))
            .collect::<Result<_, _>>()?;
        if self.attestation.is_attested() {
            if groups.iter().any(|group| group.signatures.is_none()) {
                return Err(AttestationError::UnauthenticatedChanges.into());
            }
            let groups = self.expand_signed_snapshots(groups)?;
            self.admit_loaded_groups(groups)
        } else {
            // Unattested documents never strips a proof: decoded, parsed and encoded
            // inputs alike are rejected whole before any member is applied.
            if groups.iter().any(|group| group.signatures.is_some()) {
                return Err(crate::storage::load::Error::SignedContent.into());
            }
            let changes = groups.into_iter().flat_map(|group| match group.body {
                LoadedGroupBody::Changes(changes) | LoadedGroupBody::History(changes) => changes,
                LoadedGroupBody::Document(_) => {
                    unreachable!("apply_changes inputs exclude snapshots")
                }
            });
            self.apply_only(changes)?;
            self.apply_waiting_bundles();
            Ok(())
        }
    }

    /// Leaves the staged bundles that this makes ready where they are.
    pub(super) fn apply_only(
        &mut self,
        changes: impl IntoIterator<Item = Change>,
    ) -> Result<(), AutomergeError> {
        self.apply_changes_with_grouping(changes, Grouping::Unclassified)
    }

    /// Import ordered changes with grouping supplied by an internal producer.
    ///
    /// Descriptors keep their full membership, including already-applied or
    /// staged members. Content validation and causal application are shared with
    /// [`Self::apply_changes_batch`]. Descriptor preconditions and
    /// invariant assertions are those of
    /// [`crate::staging::StagedChanges::extend_with_fragments`].
    pub(super) fn apply_changes_with_fragments(
        &mut self,
        changes: impl IntoIterator<Item = Change>,
        fragments: Vec<Fragment>,
    ) -> Result<(), AutomergeError> {
        self.apply_changes_with_grouping(changes, Grouping::Known(fragments))
    }

    #[inline(never)]
    fn apply_changes_with_grouping(
        &mut self,
        changes: impl IntoIterator<Item = Change>,
        grouping: Grouping,
    ) -> Result<(), AutomergeError> {
        // Unclassified or bundle-grouped contents carry no proofs, so required
        // mode rejects them outright; unattested documents skips the check.
        self.attestation
            .when_attested(|| Err(AttestationError::UnauthenticatedChanges))?;

        let changes: Vec<Change> = changes.into_iter().collect();
        self.restore_hashes_named_by(&changes);

        let mut actors_with_author: HashSet<ActorId> = self
            .staged
            .loose_changes()
            .iter()
            .filter(|change| change.author().is_some())
            .map(|change| change.actor_id().clone())
            .collect();
        let mut incoming = ChangeBatch::new();
        for change in changes {
            let hash = change.hash();
            if self.change_graph.has_change(&hash)
                || self.staged.has_hash(&hash)
                || incoming.has_hash(&hash)
            {
                continue;
            }
            if self.has_actor_seq(&change) {
                self.staged
                    .remove_actor_branch_from(change.actor_id(), change.seq().saturating_add(1));
                return Err(AutomergeError::duplicate_seq(&change));
            }
            if self.staged.has_actor_seq(&change) || incoming.has_actor_seq(&change) {
                return Err(AutomergeError::duplicate_seq(&change));
            }
            // TODO(finto): Refactor with BatchBuilder pattern
            if change.author().is_some()
                && (self.get_author_for_actor(change.actor_id()).is_some()
                    || !actors_with_author.insert(change.actor_id().clone()))
            {
                return Err(AutomergeError::duplicate_author(&change));
            }
            if change.author().is_some() && change.seq() != 1 {
                return Err(AutomergeError::author_on_non_initial_seq(&change));
            }
            if !is_valid_timestamp(change.timestamp()) {
                return Err(AutomergeError::InvalidTimestamp(change.timestamp()));
            }
            incoming.push(change)?;
        }

        match grouping {
            Grouping::Unclassified => self.staged.extend(incoming),
            Grouping::Known(fragments) => {
                self.staged
                    .extend_with_fragments(incoming, fragments, &self.change_graph);
            }
        }
        self.apply_ready()
    }

    /// Rebuild the freed hashes that `changes` may refer to: those of their
    /// deps, and of changes with the same actor and sequence number.
    fn restore_hashes_named_by(&mut self, changes: &[Change]) {
        if self.change_graph.keeps_every_hash() {
            return;
        }
        let same_seq = changes.iter().filter_map(|change| {
            let actor = self.ops.lookup_actor(change.actor_id())?;
            self.change_graph.node_at(actor, change.seq())
        });
        self.restore_hashes(same_seq.collect());

        let arriving: HashSet<_> = changes
            .iter()
            .chain(self.staged.loose_changes())
            .map(Change::hash)
            .collect();
        let has_unknown_dep = changes
            .iter()
            .filter(|change| !self.change_graph.has_change(&change.hash()))
            .flat_map(Change::deps)
            .any(|dep| !self.change_graph.has_change(dep) && !arriving.contains(dep));
        if has_unknown_dep {
            self.restore_every_hash();
        }
    }

    /// A batch that fails is dropped, rather than kept to fail every later
    /// apply and be saved as an orphan.
    #[inline(never)]
    fn apply_ready(&mut self) -> Result<(), AutomergeError> {
        let mut staged = std::mem::replace(&mut self.staged, StagedChanges::new());
        let prepared = staged.prepare(&self.change_graph);
        let changes = prepared.changes().to_vec();
        let attempted = changes.iter().map(|c| c.hash()).collect::<HashSet<_>>();
        let result = self.apply_prepared_changes(changes);
        match result {
            Ok(()) => staged.remove_completed(&attempted, &self.change_graph),
            Err(_) => staged.discard_loose(&attempted),
        }
        self.staged = staged;
        self.update_kept_hashes();
        result
    }

    fn check_actor_seqs(&self, changes: &[&Change]) -> Result<(), AutomergeError> {
        let mut last_seqs: HashMap<&ActorId, u64> = HashMap::new();
        for change in changes {
            let last = last_seqs.entry(change.actor_id()).or_insert_with(|| {
                self.ops
                    .lookup_actor(change.actor_id())
                    .map_or(0, |actor| self.change_graph.seq_for_actor(actor))
            });
            if change.seq() != *last + 1 {
                return Err(AutomergeError::InvalidSeq(change.seq()));
            }
            *last += 1;
        }
        Ok(())
    }

    /// Apply causally ordered, validated changes to actors, authors, history,
    /// operations and visibility, or fail and leave them all as they were.
    #[inline(never)]
    pub(super) fn apply_prepared_changes(
        &mut self,
        changes: Vec<&Change>,
    ) -> Result<(), AutomergeError> {
        self.check_actor_seqs(&changes)?;
        let mut batch = BatchApply::new(changes);
        let first_changes = batch.changes().iter().filter(|change| change.seq() == 1);
        let new_actors = self.enter_actors(
            first_changes
                .map(|c| (c.actor_id().clone(), c.author().map(Author::into_owned)))
                .collect(),
        );

        self.assert_mask_derived();
        let mask0 = self.mask().cloned();
        let clock_before = self.change_graph.current_clock();

        let batch_ops = match batch.resolve(&self.ops, &clock_before, mask0.as_ref()) {
            Ok(batch_ops) => batch_ops,
            Err(error) => {
                self.remove_actors(&new_actors);
                return Err(error);
            }
        };

        // Mark whether a pending boundary has been resolved by any of the
        // incoming changes. If resolved is true, the mask is published after
        // the op set is consistent again.
        let history = History::new(
            &mut self.change_graph,
            &mut self.authors,
            &self.ops.actors,
            &self.visibility,
            &mut self.attestation,
        )
        .update(batch.changes());
        let resolved = matches!(history, HistoryUpdate::BoundaryResolved);

        self.commit_batch(batch_ops, resolved);
        Ok(())
    }

    /// Returns those that were not there yet.
    pub(super) fn enter_actors(
        &mut self,
        actors: Vec<(ActorId, Option<Author<'static>>)>,
    ) -> Vec<ActorId> {
        let new_actors = actors
            .iter()
            .map(|(actor, _)| actor.clone())
            .filter(|actor| self.ops.lookup_actor(actor).is_none())
            .collect();

        ActorMaintenance::new(
            &mut self.ops,
            &mut self.change_graph,
            &mut self.actor,
            &mut self.authors,
            &mut self.visibility,
            &mut self.attestation,
        )
        .insert(actors.iter().map(|(actor, _)| actor.clone()));
        let pairs: Vec<_> = actors
            .into_iter()
            .filter_map(|(actor, author)| {
                let actor = self
                    .ops
                    .lookup_actor(&actor)
                    .expect("batch actor was inserted before author registration");
                Some((author?, actor))
            })
            .collect();
        AuthorRegistration::new(
            &mut self.authors,
            &mut self.visibility,
            &self.change_graph,
            &self.write_frontier,
        )
        .register(pairs);
        new_actors
    }

    pub(super) fn remove_actors(&mut self, actors: &[ActorId]) {
        for actor in actors {
            let index = self.ops.lookup_actor(actor).expect("a known actor");
            self.remove_actor(index);
        }
    }

    /// Write the ops of changes just added to the graph, `resolved` being
    /// whether one of them is a pending write-frontier boundary.
    pub(super) fn commit_batch(&mut self, batch_ops: Option<ResolvedBatch>, resolved: bool) {
        let into_empty = self.ops.len() == 0;
        if let Some(batch_ops) = batch_ops {
            batch_ops.commit(&mut self.ops);
        }
        let mut rebuilt = false;

        // If the batch witnessed a pending write-frontier boundary, publish the
        // mask change once, between two internally consistent op-set states.
        if resolved {
            let before = self.mask().cloned();
            let changed = self.visibility.refresh(
                &self.write_frontier,
                &self.change_graph,
                &self.authors,
                &self.ops.actors,
            );

            if changed {
                let after = self.visible_current();
                let now = self.mask().cloned();
                self.ops.recompute_indexes(after.clock(), |id| {
                    Mask::toggles(before.as_ref(), now.as_ref(), id)
                });
                rebuilt = true;
            }
        }

        // as after a load, the indexes show every op
        if into_empty && !rebuilt && self.mask_hides_existing_ops() {
            self.ops
                .recompute_indexes(self.visible_current().clock(), |_| false);
            rebuilt = true;
        }
        if into_empty && rebuilt {
            self.ops.mark_all_visible_dirty();
        }

        self.remove_unused_actors(true);
        debug_assert!(self.ops.validate_op_order());
        #[cfg(feature = "slow_path_assertions")]
        self.ops
            .assert_counter_index_matches(self.mask().map(crate::automerge::view::Mask::clock));
    }
}
