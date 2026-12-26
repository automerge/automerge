//! Register masked authors for new actors and register them in the visibility
//! mask.
//!
//! Borrow matching document fields with [`AuthorRegistration::new`], then use
//! [`AuthorRegistration::register`] before the actors record operations.

use crate::author::Authors;
use crate::change_graph::ChangeGraph;
use crate::hash_retention::HashRetention;
use crate::write_frontier::WriteFrontier;
use crate::Author;

use super::visibility::FrontierVisibility;

/// Associate new actors with masked authors under the existing write-frontier
/// policy.
///
/// Actors must already be in the actor table and have no recorded operations.
/// Such an actor has no changes at any boundary, so a masked author's new
/// actor is bounded at `0`, and no visibility re-derivation, operation-index
/// rebuild or patch emission is needed.
pub(super) struct AuthorRegistration<'a, H: HashRetention> {
    authors: &'a mut Authors,
    visibility: &'a mut FrontierVisibility<H::Name>,
    graph: &'a ChangeGraph<H>,
    policy: &'a WriteFrontier<H::Name>,
}

impl<'a, H: HashRetention> AuthorRegistration<'a, H> {
    /// Borrow the matching registration fields of one document.
    pub(super) fn new(
        authors: &'a mut Authors,
        visibility: &'a mut FrontierVisibility<H::Name>,
        graph: &'a ChangeGraph<H>,
        policy: &'a WriteFrontier<H::Name>,
    ) -> Self {
        Self {
            authors,
            visibility,
            graph,
            policy,
        }
    }

    /// For each pair whose `author` is masked, assign the `actor` to the
    /// `author` and hide all of the `actor`'s operations in the mask.
    ///
    /// Pairs of unmasked authors are skipped: the actor's mask entry is
    /// already unrestricted, and the author is bound when the actor's first
    /// change enters the change graph.
    ///
    /// # Panics
    ///
    /// If a masked author's `actor` already has changes, or is already bound
    /// to a different identity.
    pub(super) fn register(&mut self, pairs: impl IntoIterator<Item = (Author<'static>, usize)>) {
        for (author, actor) in pairs
            .into_iter()
            .filter(|(author, _)| self.policy.is_author_masked(author))
        {
            let actor = self
                .graph
                .fresh_actor(actor)
                .unwrap_or_else(|| panic!("masked author's actor {actor} should have no changes"));
            self.authors
                .assign_author(author, actor.actor_index())
                .expect("new actor must have a compatible author association");
            self.visibility.bound_masked_actor(&actor);
        }
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use crate::transaction::Transactable;
    use crate::{ActorId, Author, Automerge, ROOT};

    #[test]
    fn anonymous_initial_change_binds_identity_in_live_and_loaded_documents() {
        let actor = ActorId::from([1]);
        let mut doc = Automerge::new().with_actor(actor.clone()).unwrap();
        let mut tx = doc.transaction();
        tx.put(ROOT, "v", 1).unwrap();
        tx.commit();
        let mut loaded = Automerge::load(&doc.save()).unwrap();
        for document in [&mut doc, &mut loaded] {
            let index = document.ops.actors.lookup(&actor).unwrap();
            assert!(document.authors.is_bound(index));
            assert!(document
                .authors
                .assign_author(Author::from(vec![7]), index)
                .is_err());
            assert!(document.get_authors().is_empty());
        }
    }
}
