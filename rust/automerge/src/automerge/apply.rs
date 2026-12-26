//! Coordinate incoming change validation and application.
//!
//! [`Automerge::apply_changes_batch`] stages validated changes and
//! applies causally ready history. Operation conversion, walking, and installation
//! are handled by [`BatchApply`].

use std::collections::{HashMap, HashSet};

use crate::op_set2::change::batch::BatchApply;
use crate::signature::error::AttestationError;
use crate::staging::{ChangeBatch, StagedChanges};
use crate::types::is_valid_timestamp;
use crate::{ActorId, AutomergeError, Change, ChangeHash, Fragment};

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

impl Automerge {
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
            self.admit_loaded_groups(groups)
        } else {
            // Unattested documents never strips a proof: decoded, parsed and encoded
            // inputs alike are rejected whole before any member is applied.
            if groups.iter().any(|group| group.signatures.is_some()) {
                return Err(crate::storage::load::Error::SignedContent.into());
            }
            let changes = groups.into_iter().flat_map(|group| match group.body {
                LoadedGroupBody::Changes(changes) => changes,
                LoadedGroupBody::Document(_) => {
                    unreachable!("apply_changes inputs exclude snapshots")
                }
            });
            self.apply_changes_with_grouping(changes, Grouping::Unclassified)
        }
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

    fn apply_changes_with_grouping(
        &mut self,
        changes: impl IntoIterator<Item = Change>,
        grouping: Grouping,
    ) -> Result<(), AutomergeError> {
        // Unclassified or bundle-grouped contents carry no proofs, so required
        // mode rejects them outright; unattested documents skips the check.
        self.attestation
            .when_attested(|| Err(AttestationError::UnauthenticatedChanges))?;

        let mut seen: HashSet<ChangeHash> = self.staged.iter().map(Change::hash).collect();
        let mut actor_seqs: HashMap<ActorId, HashSet<u64>> = HashMap::new();
        let mut actor_author: HashSet<ActorId> = HashSet::new();

        for change in self.staged.iter() {
            actor_seqs
                .entry(change.actor_id().clone())
                .or_default()
                .insert(change.seq());
            if change.author().is_some() {
                actor_author.insert(change.actor_id().clone());
            }
        }

        let mut incoming = ChangeBatch::new();
        for change in changes {
            let hash = change.hash();
            if self.change_graph.has_change(&hash) || seen.contains(&hash) {
                continue;
            }
            if self.has_actor_seq(&change) {
                self.staged
                    .remove_actor_branch_from(change.actor_id(), change.seq().saturating_add(1));
                return Err(AutomergeError::duplicate_seq(&change));
            }
            if actor_seqs
                .get(change.actor_id())
                .is_some_and(|seqs| seqs.contains(&change.seq()))
            {
                return Err(AutomergeError::duplicate_seq(&change));
            }
            // TODO(finto): Refactor with BatchBuilder pattern
            if change.author().is_some()
                && (self.get_author_for_actor(change.actor_id()).is_some()
                    || actor_author.contains(change.actor_id()))
            {
                return Err(AutomergeError::duplicate_author(&change));
            }
            if change.author().is_some() && change.seq() != 1 {
                return Err(AutomergeError::author_on_non_initial_seq(&change));
            }
            if !is_valid_timestamp(change.timestamp()) {
                return Err(AutomergeError::InvalidTimestamp(change.timestamp()));
            }

            seen.insert(hash);
            actor_seqs
                .entry(change.actor_id().clone())
                .or_default()
                .insert(change.seq());
            if change.author().is_some() {
                actor_author.insert(change.actor_id().clone());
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
        self.apply_ready();
        Ok(())
    }

    fn apply_ready(&mut self) {
        let mut staged = std::mem::replace(&mut self.staged, StagedChanges::new());
        let prepared = staged.prepare(&self.change_graph);
        let changes = prepared.changes().to_vec();
        let completed = changes.iter().map(|c| c.hash()).collect::<HashSet<_>>();
        self.apply_prepared_changes(changes);
        staged.remove_completed(&completed, &self.change_graph);
        self.staged = staged;
    }

    /// Apply causally ordered, validated changes to actors, authors, history,
    /// operations and visibility.
    pub(super) fn apply_prepared_changes(&mut self, changes: Vec<&Change>) {
        let mut batch = BatchApply::new(changes);

        {
            let changes: &[&Change] = batch.changes();
            let mut actors = ActorMaintenance::new(
                &mut self.ops,
                &mut self.change_graph,
                &mut self.actor,
                &mut self.authors,
                &mut self.visibility,
                &mut self.attestation,
            );
            // Insert every new actor first: a later insertion would shift the
            // indices collected for the earlier ones. The second pass is pure
            // lookup.
            for change in changes.iter().filter(|change| change.seq() == 1) {
                actors.insert(change.actor_id().clone());
            }
            let pairs: Vec<_> = changes
                .iter()
                .filter(|change| change.seq() == 1)
                .filter_map(|change| {
                    let author = change.author()?.into_owned();
                    let actor = self
                        .ops
                        .lookup_actor(change.actor_id())
                        .expect("batch actor was inserted before author registration");
                    Some((author, actor))
                })
                .collect();
            AuthorRegistration::new(
                &mut self.authors,
                &mut self.visibility,
                &self.change_graph,
                &self.write_frontier,
            )
            .register(pairs);
        }

        self.assert_mask_derived();
        let mask0 = self.mask().cloned();

        // Mark whether a pending boundary has been resolved by any of the
        // incoming changes. If resolved is true, the mask is published after
        // the op set is consistent again.
        let resolved = {
            let mut history = History::new(
                &mut self.change_graph,
                &mut self.deps,
                &mut self.authors,
                &self.ops.actors,
                &self.visibility,
                &mut self.attestation,
            );
            let mut resolved = false;
            for change in batch.changes() {
                resolved |= matches!(history.update(change), HistoryUpdate::BoundaryResolved);
            }
            resolved
        };

        let actors_before = self.ops().actors.len();
        batch.import_ops(self.actors(), mask0.as_ref());

        self.assert_no_unused_actors(cfg!(debug_assertions));
        ActorMaintenance::new(
            &mut self.ops,
            &mut self.change_graph,
            &mut self.actor,
            &mut self.authors,
            &mut self.visibility,
            &mut self.attestation,
        )
        .remove_unused();

        // The mask snapshot and the imported ops use the actor indices established
        // above. Every inserted actor now has a graph entry, so cleanup must not
        // renumber actors between import and the operation walk.
        debug_assert_eq!(
            self.ops().actors.len(),
            actors_before,
            "no actor renumbering between the mask snapshot and the walk"
        );

        let updates = batch.walk(self, mask0.as_ref());
        batch.install(&mut self.ops, updates);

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
            }
        }

        debug_assert!(self.ops.validate_op_order());
        #[cfg(feature = "slow_path_assertions")]
        self.ops
            .assert_counter_index_matches(self.mask().map(crate::automerge::view::Mask::clock));
    }
}
