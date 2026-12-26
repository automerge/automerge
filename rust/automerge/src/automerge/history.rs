//! Update the change graph, heads, and author associations together.
//!
//! Borrow the matching document fields with [`History::new`], then record
//! changes through [`History::update`]. The returned [`HistoryUpdate`] tells the
//! caller whether it must publish a resolved write-frontier boundary.

use crate::hash_retention::HashRetention;
use std::collections::HashSet;

use crate::actor::ActorTable;
use crate::author::Authors;
use crate::change_graph::ChangeGraph;
use crate::{Change, ChangeHash};

use super::attestation::AttestationState;
use super::visibility::FrontierVisibility;
use super::HistoryUpdate;

/// Record changes in a document's history without applying their operations.
///
/// The actor and dependencies must already be present. Visibility is inspected
/// but not changed. Callers publish a resolved boundary once operations are in
/// a consistent state.
pub(super) struct History<'a, H: HashRetention> {
    graph: &'a mut ChangeGraph<H>,
    heads: &'a mut HashSet<ChangeHash>,
    authors: &'a mut Authors,
    actors: &'a ActorTable,
    visibility: &'a FrontierVisibility,
    attestation: &'a mut AttestationState,
}

impl<'a, H: HashRetention> History<'a, H> {
    /// Borrow the matching history fields of one document.
    pub(super) fn new(
        graph: &'a mut ChangeGraph<H>,
        heads: &'a mut HashSet<ChangeHash>,
        authors: &'a mut Authors,
        actors: &'a ActorTable,
        visibility: &'a FrontierVisibility,
        attestation: &'a mut AttestationState,
    ) -> Self {
        Self {
            graph,
            heads,
            authors,
            actors,
            visibility,
            attestation,
        }
    }

    /// Record `changes` and report whether one resolves a pending boundary.
    ///
    /// Their actors must exist and their dependencies come before them.
    pub(super) fn update(&mut self, changes: &[&Change]) -> HistoryUpdate {
        let with_actors: Vec<_> = changes
            .iter()
            .map(|change| {
                let actor = self.actors.lookup(change.actor_id());
                (
                    *change,
                    actor.expect("the change's actor is in the document"),
                )
            })
            .collect();
        self.graph.add_changes(&with_actors, self.authors);

        for change in changes {
            self.update_heads(change);
            self.attestation
                .change_added(self.graph, self.authors, &change.hash());
        }

        // Report the boundary without publishing visibility before operations
        // have reached a consistent state.
        let resolves = |change: &&Change| self.visibility.is_pending(&change.hash());
        match changes.iter().any(resolves) {
            true => HistoryUpdate::BoundaryResolved,
            false => HistoryUpdate::Unchanged,
        }
    }

    fn update_heads(&mut self, change: &Change) {
        for dependency in change.deps() {
            self.heads.remove(dependency);
        }
        self.heads.insert(change.hash());
    }
}
