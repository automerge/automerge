//! A full fork's author and actor are checked before the source changes.

use automerge::transaction::Transactable;
use automerge::{ActorId, Author, AutoCommit, Automerge, Config, ForkOptions, ROOT};
use ed25519_dalek::SigningKey;

fn author(seed: u8) -> Author<'static> {
    Author::from(
        SigningKey::from_bytes(&[seed; 32])
            .verifying_key()
            .to_bytes()
            .to_vec(),
    )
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
fn changed_author_fork_after_empty_transaction_keeps_actor_indices_aligned() {
    let mut peer = AutoCommit::from_config(Config::default().author(Some(author(1))));
    peer.set_actor(ActorId::from([0xff; 16])).unwrap();
    peer.put(ROOT, "peer", 1).unwrap();
    let bytes = peer.save();
    let mut source = AutoCommit::from_config(Config::default().author(Some(author(2))));
    // sorts before the peer's actor, so dropping it shifts the peer's index
    source.set_actor(ActorId::from([0; 16])).unwrap();
    source.load_incremental(&bytes).unwrap();
    let _ = source.delete(ROOT, "missing");
    assert_eq!(source.pending_ops(), 0);
    let mut fork = source
        .fork_with_options(ForkOptions::default().author(Some(author(3))))
        .unwrap();
    assert_eq!(
        fork.get_author_for_actor(&ActorId::from([0xff; 16])),
        Some(author(1))
    );
    fork.put(ROOT, "fork", 1).unwrap();
    fork.commit();
    let mut loaded = AutoCommit::load(&fork.save()).unwrap();
    assert_eq!(loaded.get_changes(&[]).len(), 2);
    assert_eq!(
        loaded.get_author_for_actor(&ActorId::from([0xff; 16])),
        Some(author(1))
    );
    assert_eq!(
        loaded.get_author_for_actor(fork.get_actor()),
        Some(author(3))
    );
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

#[test]
#[allow(deprecated)]
fn isolation_skips_a_derived_actor_bound_to_another_author() {
    let mut source = AutoCommit::from_config(Config::default().author(Some(author(1))));
    source.put(ROOT, "v", 1).unwrap();
    let first = source.commit().unwrap();
    let first_bytes = source.save();
    source.put(ROOT, "v", 2).unwrap();
    source.commit();

    let mut probe = source.clone();
    probe.isolate(&[first]);
    probe.put(ROOT, "probe", 1).unwrap();
    let probed = probe.commit().unwrap();
    let derived = probe
        .get_change_by_hash(&probed)
        .unwrap()
        .actor_id()
        .clone();

    // another author takes the derived actor for a change on `first`
    let mut other = AutoCommit::from_config(Config::default().author(Some(author(2))));
    other.load_incremental(&first_bytes).unwrap();
    other.set_actor(derived.clone()).unwrap();
    other.put(ROOT, "other", 1).unwrap();
    let theirs = other.commit().unwrap();
    source.merge(&mut other).unwrap();

    source.isolate(&[theirs]);
    source.put(ROOT, "isolated", 1).unwrap();
    let ours = source.commit().unwrap();
    let actor = source.get_change_by_hash(&ours).unwrap().actor_id().clone();
    assert_ne!(actor, derived);
    assert_eq!(source.get_author_for_actor(&actor), Some(author(1)));
}

#[test]
#[allow(deprecated)]
fn changed_author_fork_after_empty_transaction_keeps_aligned_publication() {
    use automerge::signature::ed25519;
    use automerge::LoadOptions;
    use ed25519_dalek::Signer;
    let key = SigningKey::from_bytes(&[1; 32]);
    let mut peer = AutoCommit::from_config(Config::default().attested(author(1)).unwrap());
    peer.set_actor(ActorId::from([0xff; 16])).unwrap();
    peer.put(ROOT, "peer", 1).unwrap();
    let requests = peer.signing_requests().unwrap();
    peer.insert_signatures(requests.iter().map(|r| {
        (
            r.hash(),
            ed25519::Signature::from_bytes(key.sign(r.message()).to_bytes()),
        )
    }));
    let bytes = peer.save();
    let mut source = AutoCommit::from_config(Config::default().attested(author(2)).unwrap());
    source.set_actor(ActorId::from([0; 16])).unwrap();
    source.load_incremental(&bytes).unwrap();
    let _ = source.delete(ROOT, "missing");
    assert_eq!(source.pending_ops(), 0);
    let mut fork = source
        .fork_with_options(ForkOptions::default().author(Some(author(3))))
        .unwrap();
    let loaded = Automerge::load_with_options(
        &fork.save(),
        LoadOptions::new().attested(author(4)).unwrap(),
    )
    .unwrap();
    assert_eq!(
        loaded.get_changes(&[]).len(),
        1,
        "publication clock stays aligned after actor removal"
    );
    assert!(!fork.has_unpublished_changes());
}

#[test]
fn changed_unsigned_author_cannot_take_the_actor_of_pending_source_edits() {
    let mut source = AutoCommit::from_config(Config::default().author(Some(author(1))));
    let actor = source.get_actor().clone();
    source.put(ROOT, "pending", 1).unwrap();
    assert!(source
        .fork_with_options(ForkOptions::default().author(Some(author(2))).actor(actor))
        .is_err());
    assert_eq!(source.pending_ops(), 1);
}

#[test]
fn same_author_pending_fork_keeps_newly_committed_draft_state() {
    let local = author(1);
    let mut source = AutoCommit::from_config(Config::default().attested(local.clone()).unwrap());
    source.put(ROOT, "pending", 1).unwrap();
    let mut fork = source
        .fork_with_options(ForkOptions::default().author(Some(local)))
        .unwrap();
    assert_eq!(source.pending_ops(), 0);
    assert_eq!(
        source.signing_requests().unwrap(),
        fork.signing_requests().unwrap()
    );
    assert_eq!(fork.signing_requests().unwrap().len(), 1);
    assert!(fork.has_unpublished_changes());
}
