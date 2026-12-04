//! A full fork's author and actor are checked before the source changes.

use automerge::transaction::Transactable;
use automerge::{ActorId, Author, AutoCommit, Automerge, Config, ForkOptions, ROOT};

fn author(seed: u8) -> Author<'static> {
    Author::from(vec![seed])
}

#[test]
#[allow(deprecated)]
fn rejected_fork_options_keep_the_source_transaction_open() {
    let mut source = AutoCommit::from_config(Config::default().author(Some(author(1))));
    source.set_actor(ActorId::from([1])).unwrap();
    source.put(ROOT, "v", 1).unwrap();
    source.commit();
    source.put(ROOT, "pending", 1).unwrap();
    let options = ForkOptions::default()
        .author(Some(author(2)))
        .actor(ActorId::from([1]));
    assert!(source.fork_with_options(options).is_err());
    assert_eq!(source.pending_ops(), 1);
    assert_eq!(source.get_actor(), &ActorId::from([1]));
}

#[test]
fn changed_author_cannot_take_the_actor_of_pending_source_edits() {
    let mut source = AutoCommit::from_config(Config::default().author(Some(author(1))));
    let actor = source.get_actor().clone();
    source.put(ROOT, "pending", 1).unwrap();
    assert!(source
        .fork_with_options(ForkOptions::default().author(Some(author(2))).actor(actor))
        .is_err());
    assert_eq!(source.pending_ops(), 1);
}

#[test]
#[allow(deprecated)]
fn changed_author_cannot_take_isolated_pending_actor() {
    let mut source = AutoCommit::from_config(Config::default().author(Some(author(1))));
    source.set_actor(ActorId::from([1])).unwrap();
    source.put(ROOT, "v", 1).unwrap();
    let first = source.commit().unwrap();
    source.put(ROOT, "v", 2).unwrap();
    source.commit();
    // Discover the deterministic isolation actor through an independent probe.
    let mut probe = source.clone();
    probe.isolate(&[first]);
    probe.put(ROOT, "branch", 1).unwrap();
    let isolated = probe.commit().unwrap();
    let actor = probe
        .get_change_by_hash(&isolated)
        .unwrap()
        .actor_id()
        .clone();
    source.isolate(&[first]);
    source.put(ROOT, "pending", 1).unwrap();
    assert!(source
        .fork_with_options(ForkOptions::default().author(Some(author(2))).actor(actor))
        .is_err());
    assert_eq!(source.pending_ops(), 1);
}

#[test]
fn same_author_may_continue_a_chosen_actor_with_history() {
    let mut source = AutoCommit::from_config(Config::default().author(Some(author(1))));
    let actor = source.get_actor().clone();
    source.put(ROOT, "v", 1).unwrap();
    source.commit();
    let mut fork = source
        .fork_with_options(ForkOptions::default().actor(actor.clone()))
        .unwrap();
    assert_eq!(fork.get_actor(), &actor);
    fork.put(ROOT, "v", 2).unwrap();
    fork.commit();
    let last = fork.get_last_local_change().unwrap();
    assert_eq!((last.actor_id(), last.seq()), (&actor, 2));
}

#[test]
fn default_fork_options_inherit_the_author_with_a_fresh_actor() {
    let source = Automerge::from_config(Config::default().author(Some(author(1))));
    let inherited = source.fork_with_options(ForkOptions::default()).unwrap();
    assert_eq!(source.get_author(), inherited.get_author());
    assert_ne!(source.get_actor(), inherited.get_actor());
}

#[test]
fn fork_options_can_explicitly_drop_the_author() {
    let source = Automerge::from_config(Config::default().author(Some(author(1))));
    let anonymous = source
        .fork_with_options(ForkOptions::default().author(None))
        .unwrap();
    assert!(anonymous.get_author().is_none());
    assert!(source.get_author().is_some());
}
