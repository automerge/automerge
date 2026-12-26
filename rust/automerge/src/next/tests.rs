use std::collections::{BTreeSet, HashMap};

use super::{transaction::Transactable as _, AutoCommit, Automerge, ChangeId, ReadDoc as _};
use crate::marks::{ExpandMark, Mark};
use crate::transaction::CommitOptions;
use crate::types::small_fragments::SmallFragments;
use crate::{
    ActorId, Author, AutomergeError, Change, ChangeHash, Config, LoadOptions, ObjId, ObjType,
    OnPartialLoad, Patch, SaveFormat, SaveOptions, Value, ROOT,
};

mod cluster;

fn actor(n: usize) -> ActorId {
    ActorId::from(vec![n as u8 + 1; 4])
}

fn untimed() -> CommitOptions {
    CommitOptions::default().with_time(0)
}

#[allow(deprecated)]
fn doc(n: usize) -> AutoCommit {
    AutoCommit::new().with_actor(actor(n)).unwrap()
}

const LONG: usize = 200;

/// `n` more changes, returning the id of each.
fn commit(doc: &mut AutoCommit, n: usize) -> Vec<ChangeId> {
    let commit = |_| {
        let n = doc.document().change_graph.len();
        doc.put(ROOT, "n", n as i64).unwrap();
        doc.commit_with(untimed()).unwrap()
    };
    (0..n).map(commit).collect()
}

fn freed(doc: &mut AutoCommit) -> usize {
    doc.document().change_graph.unhashed_nodes().count()
}

fn unknown_id() -> ChangeId {
    ChangeId::from_parts(actor(100), 7.try_into().unwrap())
}

macro_rules! assert_invalid_id {
    ($($call:expr),* $(,)?) => {
        $(assert!(
            matches!($call, Err(AutomergeError::InvalidChangeId(id)) if id == unknown_id()),
            stringify!($call)
        );)*
    };
}

#[test]
fn a_change_the_document_lacks_is_an_error() {
    let mut doc = doc(0);
    let known = commit(&mut doc, 3);
    let at = [known[1].clone(), unknown_id()];

    assert_invalid_id!(
        doc.keys_at(ROOT, &at).map(|_| ()),
        doc.values_at(ROOT, &at).map(|_| ()),
        doc.iter_at(ROOT, Some((&at).into())).map(|_| ()),
        doc.map_range_at(ROOT, .., &at).map(|_| ()),
        doc.list_range_at(ROOT, .., &at).map(|_| ()),
        doc.length_at(ROOT, &at),
        doc.get_at(ROOT, "n", &at).map(|_| ()),
        doc.get_all_at(ROOT, "n", &at).map(|_| ()),
        doc.parents_at(ROOT, &at).map(|_| ()),
        doc.hydrate(ROOT, Some((&at).into())),
        doc.get_missing_deps(&at),
        doc.get_changes(&at),
        doc.save_after(&at),
        doc.fork_at(&at).map(|_| ()),
        doc.isolate(&at),
        doc.diff(&at, &known),
        doc.diff(&known, &at),
        doc.diff_obj(&ROOT, &at, &known, true),
        doc.change_ids_to_hashes(&at),
        doc.doc.transaction_at(&at).map(|_| ()),
    );
    assert!(!doc.has_change_id(&unknown_id()));
    assert_eq!(doc.get_change_by_id(&unknown_id()), None);
    assert_eq!(doc.change_id_to_hash(&unknown_id()), None);
    assert_eq!(doc.hash_to_change_id(&ChangeHash([7; 32])), None);
    assert_eq!(doc.get_heads(), known[2..]);
}

#[test]
fn a_failed_owned_transaction_returns_the_document() {
    let mut doc = doc(0);
    commit(&mut doc, 3);
    let heads = doc.get_heads();
    let error = doc.doc.into_transaction(Some(&[unknown_id()])).unwrap_err();
    assert!(matches!(error.error(), AutomergeError::InvalidChangeId(_)));
    assert_eq!(error.into_document().get_heads(), heads);
}

#[test]
fn history_is_still_readable_once_its_hashes_are_freed() {
    let _small = SmallFragments::new(3);
    let mut next = doc(0);
    let ids = commit(&mut next, LONG);
    assert!(freed(&mut next) > LONG / 2);

    let audit = next.clone().into_audit().unwrap();
    let changes = audit.doc.get_changes(&[]);
    let metas = audit.doc.get_changes_meta(&[]);
    assert_eq!(next.get_changes_meta(&[]).unwrap(), metas);
    for (i, (id, change)) in ids.iter().zip(&changes).enumerate() {
        let (value, _) = next.get_at(ROOT, "n", [id.clone()]).unwrap().unwrap();
        assert_eq!(value.as_i64(), Some(i as i64));
        assert_eq!(next.get_change_by_id(id).as_ref(), Some(change));
        assert_eq!(next.change_id_to_hash(id), Some(change.hash()));
        assert_eq!(next.get_change_meta_by_id(id).as_ref(), Some(&metas[i]));
        assert_eq!(next.hash_to_change_id(&change.hash()).as_ref(), Some(id));
        assert_eq!(
            next.get_change_by_hash(&change.hash()).as_ref(),
            Some(change)
        );
    }
    let hashes: Vec<_> = changes.iter().map(Change::hash).collect();
    assert_eq!(next.change_ids_to_hashes(&ids).unwrap(), hashes);
    assert_eq!(next.hashes_to_change_ids(&hashes).unwrap(), ids);
    assert_eq!(next.get_changes(&ids[49..50]).unwrap(), changes[50..]);
    assert_eq!(next.get_last_local_change().as_ref(), changes.last());
}

#[test]
fn hashes_freed_after_one_was_looked_up_are_found() {
    let _small = SmallFragments::new(3);
    let mut next = doc(0);
    for _ in 0..3 {
        commit(&mut next, LONG);
        assert_eq!(next.hash_to_change_id(&ChangeHash([7; 32])), None);
        let ids = next.get_changes_meta(&[]).unwrap();
        let ids: Vec<_> = ids.iter().map(|c| (c.hash, c.seq)).collect();
        for (hash, seq) in ids {
            assert_eq!(next.hash_to_change_id(&hash).map(|id| id.seq()), Some(seq));
        }
    }
}

#[test]
fn converting_keeps_the_cursors_isolation_and_write_frontier() {
    let _small = SmallFragments::new(3);
    let author = crate::Author::from(vec![9; 4]);
    let mut next = doc(0);
    let ids = commit(&mut next, LONG);
    next.save();
    next.update_diff_cursor();
    commit(&mut next, 3);
    next.mask_author(author.clone(), &ids[40..41]);
    next.isolate(&ids[20..21]).unwrap();

    let mut audit = next.clone().into_audit().unwrap();
    assert!(audit.doc.change_graph.keeps_every_hash());
    let isolated = audit.get_heads();
    assert_eq!(isolated, next.change_ids_to_hashes(&ids[20..21]).unwrap());

    let mut again = audit.clone().into_next().unwrap();
    assert!(freed(&mut again) > LONG / 2);
    assert_eq!(again.get_heads(), ids[20..21]);
    assert_eq!(again.diff_cursor(), next.diff_cursor());
    assert_eq!(
        again.doc.get_write_frontier()[&author],
        ids[40..41].to_vec()
    );
    let patches = next.diff_incremental();
    assert_eq!(audit.diff_incremental(), patches);
    assert_eq!(again.diff_incremental(), patches);
    let saved = next.save_incremental();
    assert_eq!(again.save_incremental(), saved);
    let mut base = next.fork_at(&ids).unwrap();
    base.load_incremental(&saved).unwrap();
    assert_eq!(base.get_heads(), next.doc.get_heads());
    let mut base = base.fork_at(&ids).unwrap();
    base.load_incremental(&audit.save_incremental()).unwrap();
    assert_eq!(base.get_heads(), next.doc.get_heads());
}

#[test]
fn changes_after_any_point_are_one_bundle() {
    let _small = SmallFragments::new(3);
    let mut next = doc(0);
    let ids = commit(&mut next, LONG);
    assert!(freed(&mut next) > LONG / 2);
    for known in [1, 7, 50, 121, LONG] {
        let bytes = next.save_after(&ids[known - 1..known]).unwrap();
        assert_eq!(bytes.is_empty(), known == LONG);
        let mut peer = next.fork_at(&ids[known - 1..known]).unwrap();
        peer.load_incremental(&bytes).unwrap();
        assert_eq!(peer.get_heads(), next.get_heads());
        assert_eq!(peer.save(), next.save());
    }
}

#[test]
fn fragments_since_a_point_bring_a_peer_at_it_up_to_date() {
    let _small = SmallFragments::new(3);
    let mut next = doc(0);
    let ids = commit(&mut next, LONG);
    let all = next.fragments(..);
    assert!(all.len() < LONG / 4);
    assert_eq!(next.fragments_since(&[], ..).unwrap(), all);
    let largest = all.iter().map(|f| f.meta.level).max().unwrap();
    let mut by_level = Vec::new();
    for level in 0..=largest {
        by_level.extend(next.fragments(level..=level));
    }
    assert_eq!(by_level.len(), all.len());

    for known in [1, 7, 50, 121, LONG] {
        let known = &ids[known - 1..known];
        let fragments = next.fragments_since(known, ..).unwrap();
        let metas: Vec<_> = fragments.iter().map(|f| f.meta.clone()).collect();
        assert_eq!(next.fragments_since_meta(known, ..).unwrap(), metas);
        let mut peer = next.fork_at(known).unwrap();
        for fragment in &fragments {
            peer.load_incremental(&fragment.bytes).unwrap();
        }
        assert_eq!(peer.get_heads(), next.get_heads());
    }
    assert_invalid_id!(next.fragments_since(&[unknown_id()], ..));
    assert_eq!(next.get_fragment(ChangeHash([7; 32])), None);
}

#[test]
fn converting_with_a_boundary_the_document_lacks_returns_the_document() {
    let author = crate::Author::from(vec![9; 4]);
    let mut next = doc(0);
    commit(&mut next, 3);
    let mut audit = next.clone().into_audit().unwrap();

    audit.mask_author(author.clone(), &[ChangeHash([7; 32])]);
    let error = audit.clone().into_next().unwrap_err();
    assert!(matches!(error.error(), AutomergeError::InvalidHash(_)));
    let mut returned = error.into_document();
    assert_eq!(returned.get_heads(), audit.get_heads());
    assert!(returned.is_author_masked(&author));

    next.mask_author(author, &[unknown_id()]);
    let error = next.clone().into_audit().unwrap_err();
    assert!(matches!(error.error(), AutomergeError::InvalidChangeId(_)));
    assert_eq!(error.into_document().get_heads(), next.get_heads());
}

#[test]
fn merging_two_histories_of_one_actor_is_an_error() {
    let _small = SmallFragments::new(3);
    let mut base = doc(0);
    commit(&mut base, LONG);
    for (ours, theirs) in [(1, 1), (1, 60), (60, 1), (60, 60)] {
        let mut a = base.clone();
        let mut b = base.clone();
        a.put(ROOT, "from", "a").unwrap();
        a.commit_with(untimed());
        commit(&mut a, ours);
        b.put(ROOT, "from", "b").unwrap();
        b.commit_with(untimed());
        commit(&mut b, theirs);
        // Something for `a` to fetch whose history includes `b`'s change.
        b.set_actor_for_test(actor(1));
        commit(&mut b, 1);
        let heads = a.get_heads();
        let error = a.merge(&mut b).unwrap_err();
        assert!(
            matches!(&error, AutomergeError::DuplicateSeqNumber(_, id) if *id == actor(0)),
            "{ours} {theirs}: {error:?}"
        );
        assert_eq!(a.get_heads(), heads);
    }
}

/// `b` stopped at the change both made, so none of its other changes names it.
#[test]
fn merging_a_shorter_history_of_one_actor_is_an_error() {
    let _small = SmallFragments::new(3);
    let mut a = doc(0);
    commit(&mut a, LONG);
    let mut b = a.clone();
    for (doc, from) in [(&mut a, "a"), (&mut b, "b")] {
        doc.put(ROOT, "from", from).unwrap();
        doc.commit_with(untimed());
    }
    commit(&mut a, 60);
    let error = a.merge(&mut b).unwrap_err();
    assert!(matches!(error, AutomergeError::DuplicateSeqNumber(201, _)));
}

#[test]
fn a_dep_that_never_comes_rebuilds_the_hashes_once() {
    let _small = SmallFragments::new(3);
    let mut a = doc(0);
    commit(&mut a, LONG);
    let mut b = a.fork().with_actor_for_test(actor(1));
    let ids = commit(&mut b, 6);
    let changes: Vec<_> = ids
        .iter()
        .map(|id| b.get_change_by_id(id).unwrap())
        .collect();
    assert!(freed(&mut a) > 0);
    for change in changes[1..].iter().rev() {
        a.apply_changes([change.clone()]).unwrap();
        assert_eq!(freed(&mut a), 0);
    }
    a.apply_changes([changes[0].clone()]).unwrap();
    assert_eq!(a.get_heads(), b.get_heads());
    commit(&mut a, 20);
    assert!(freed(&mut a) > 0);

    // one it has already needs no lookup of its deps
    let old = b.get_changes(&[]).unwrap().remove(50);
    let before = freed(&mut a);
    a.apply_changes([old]).unwrap();
    assert!(freed(&mut a) + 1 >= before);
}

impl AutoCommit {
    fn with_actor_for_test(mut self, actor: ActorId) -> Self {
        self.set_actor_for_test(actor);
        self
    }

    #[allow(deprecated)]
    fn set_actor_for_test(&mut self, actor: ActorId) {
        self.set_actor(actor).unwrap();
    }
}

#[test]
fn an_attested_document_keeps_every_hash() {
    let _small = SmallFragments::new(3);
    let mut next = AutoCommit::from_config(attested().0);
    commit(&mut next, LONG);
    assert_eq!(freed(&mut next), 0);
    let audit = next.clone().into_audit().unwrap();
    assert_eq!(freed(&mut audit.into_next().unwrap()), 0);
}

#[test]
fn fragments_apply_in_any_order_or_not_at_all() {
    let _small = SmallFragments::new(3);
    let mut next = doc(0);
    commit(&mut next, LONG);
    let mut fragments = next.fragments(..);
    let damaged = fragments[0].bytes[1..].to_vec();
    for reversed in [false, true] {
        let bytes = || fragments.iter().map(|f| &f.bytes);
        let mut some = doc(1);
        commit(&mut some, 1);
        for mut peer in [doc(2), some] {
            let (us, before) = (peer.get_actor().clone(), peer.get_heads());
            let last_damaged = bytes().map(|b| &b[..]).skip(1).chain([&damaged[..]]);
            assert!(peer.apply_fragments(last_damaged).is_err());
            assert_eq!(peer.get_heads(), before);
            peer.apply_fragments(bytes()).unwrap();
            assert_eq!(*peer.get_actor(), us);
            assert_eq!(peer.get_heads().len(), before.len() + 1);
            assert!(peer.has_change_id(&next.get_heads()[0]));
            peer.into_audit().unwrap();
        }

        let parsed = fragments.iter().map(|f| f.parse().unwrap());
        let mut audit = crate::AutoCommit::new();
        audit.apply_changes(parsed).unwrap();
        assert_eq!(audit.get_heads(), next.get_head_hashes());
        if !reversed {
            fragments.reverse();
        }
    }
}

#[test]
#[allow(deprecated)]
fn reading_fragments_leaves_an_open_transaction_alone() {
    let _small = SmallFragments::new(3);
    let mut next = doc(5);
    let list = next.put_object(ROOT, "list", ObjType::List).unwrap();
    commit(&mut next, LONG);
    let head = next.get_head_hashes()[0];
    let read = |doc: &AutoCommit| {
        let heads: Vec<_> = doc.fragments_meta(..).iter().map(|f| f.head).collect();
        let one = (doc.get_fragment(head), doc.get_fragment_meta(head));
        (doc.fragments(..), doc.get_fragments(&heads), one)
    };
    let before = read(&next);
    // One actor sorts before the other's, the other after.
    for n in [1, 9] {
        let mut next = next.clone();
        next.set_actor(actor(n)).unwrap();
        next.put(ROOT, "n", "other").unwrap();
        next.insert(&list, 0, 1).unwrap();
        next.delete(ROOT, "list").unwrap();
        assert_eq!(read(&next), before);
        assert_eq!(next.pending_ops(), 3);
        next.commit().unwrap();
        next.into_audit().unwrap();
    }
}

#[test]
fn a_fragment_with_wrong_metadata_does_not_parse() {
    let _small = SmallFragments::new(3);
    let mut next = doc(0);
    commit(&mut next, LONG);
    let fragments = next.fragments(1..);
    let good = &fragments[1];
    good.parse().unwrap();
    let mut reordered = good.clone();
    reordered.meta.members.reverse();
    reordered.parse().unwrap();
    let break_with = |f: &dyn Fn(&mut super::FragmentMeta)| {
        let mut bad = good.clone();
        f(&mut bad.meta);
        assert!(bad.parse().is_err(), "{:?}", bad.meta);
    };
    break_with(&|meta| meta.level += 1);
    break_with(&|meta| meta.head = ChangeHash([7; 32]));
    break_with(&|meta| meta.boundary.clear());
    break_with(&|meta| drop(meta.members.pop()));
    break_with(&|meta| meta.members.push(unknown_id()));
}

#[test]
fn changes_added_are_those_of_the_other_document() {
    let _small = SmallFragments::new(3);
    let mut base = doc(0);
    commit(&mut base, 50);
    let mut ours = base.fork();
    commit(&mut ours, 20);
    let mut theirs = base.fork();
    let ids = commit(&mut theirs, 30);
    let added = ours.get_changes_added(&mut theirs).unwrap();
    let id = |c: &Change| ChangeId::from_doc_seq(c.seq(), c.actor_id().clone(), 0);
    assert_eq!(added.iter().map(id).collect::<Vec<_>>(), ids);
    assert_eq!(theirs.get_changes_added(&mut base).unwrap(), []);

    commit(&mut base, 1);
    let mut again = doc(0);
    again.put(ROOT, "other", 1).unwrap();
    commit(&mut again, 60);
    let error = again.get_changes_added(&mut base).unwrap_err();
    assert!(
        matches!(error, AutomergeError::DuplicateSeqNumber(..)),
        "{error}"
    );
}

#[test]
fn only_listed_fragments_are_found_by_head() {
    let _small = SmallFragments::new(3);
    let mut other = doc(1);
    commit(&mut other, 40);
    let mut next = doc(0);
    next.merge(&mut other).unwrap();
    commit(&mut next, LONG);

    let mut listed = next.fragments(..);
    let mut heads: Vec<_> = next.get_changes(&[]).unwrap();
    let mut found = next.get_fragments(&heads.iter().map(Change::hash).collect::<Vec<_>>());
    listed.sort_by_key(|f| f.meta.head);
    found.sort_by_key(|f| f.meta.head);
    assert_eq!(found, listed);
    heads.retain(|c| listed.iter().all(|f| f.meta.head != c.hash()));
    assert!(!heads.is_empty());
    for change in heads {
        assert_eq!(next.get_fragment_meta(change.hash()), None);
    }
}

fn attested() -> (Config, ed25519_dalek::SigningKey) {
    let key = ed25519_dalek::SigningKey::from_bytes(&[7; 32]);
    let author = crate::Author::from(key.verifying_key().to_bytes().to_vec());
    (Config::default().attested(author).unwrap(), key)
}

fn sign(doc: &mut AutoCommit, key: &ed25519_dalek::SigningKey, except: &[ChangeHash]) {
    use ed25519_dalek::Signer;
    let requests = doc.signing_requests().unwrap();
    let signed = requests
        .iter()
        .filter(|r| !except.contains(&r.hash()))
        .map(|request| {
            let message = crate::signature::signing_message(&request.hash());
            let signature = key.sign(&message).to_bytes();
            let signature = crate::signature::ed25519::Signature::from_bytes(signature);
            (request.hash(), signature)
        });
    let signed: Vec<_> = signed.collect();
    doc.insert_signatures(signed);
}

#[test]
fn signed_changes_are_not_shared_before_they_are_published() {
    // Signing the end of a larger fragment would publish all of it.
    let _all_loose = SmallFragments::new(64);
    let (config, key) = attested();
    let mut next = AutoCommit::from_config(config);
    let first = commit(&mut next, 1).remove(0);
    commit(&mut next, 9);
    let first = next.change_id_to_hash(&first).unwrap();
    sign(&mut next, &key, &[first]);
    assert_eq!(next.published_heads(), []);
    assert_eq!(next.fragments(..), []);
    assert_eq!(next.fragments_since(&[], ..).unwrap(), []);
    let head = next.get_head_hashes()[0];
    assert_eq!(next.get_fragment(head), None);

    sign(&mut next, &key, &[]);
    assert_eq!(next.published_heads(), next.get_heads());
    assert!(next.get_fragment(head).is_some());
}

#[test]
fn an_attested_document_shares_only_signed_fragments() {
    let _small = SmallFragments::new(3);
    let (config, key) = attested();
    let mut next = AutoCommit::from_config(config.clone());
    let ids = commit(&mut next, 60);
    assert_eq!(next.fragments(..), []);

    sign(&mut next, &key, &[]);
    let fragments = next.fragments(..);
    commit(&mut next, 1);
    assert_eq!(next.fragments(..), fragments);
    assert!(next.fragments_since(&ids[59..], ..).unwrap().is_empty());

    let mut peer = AutoCommit::from_config(config);
    for fragment in &fragments {
        assert_eq!(
            next.get_fragment(fragment.meta.head).as_ref(),
            Some(fragment)
        );
        peer.load_incremental(&fragment.bytes).unwrap();
    }
    assert_eq!(peer.get_heads(), ids[59..]);
}

#[test]
fn an_empty_document_saves_and_loads() {
    let saved = AutoCommit::new().save();
    assert!(Automerge::load(&saved).unwrap().is_empty());
}

#[test]
fn a_pending_boundary_resolves_when_its_change_arrives() {
    let _small = SmallFragments::new(3);
    let author = crate::Author::from(vec![9; 4]);
    let mut source = AutoCommit::from_config(Config::default().author(Some(author.clone())));
    let ids = commit(&mut source, 60);

    let mut masked = AutoCommit::new();
    masked.mask_author(author, &ids[29..30]);
    masked.merge(&mut source).unwrap();
    let (value, _) = masked.get(ROOT, "n").unwrap().unwrap();
    assert_eq!(value.as_i64(), Some(29));
}

/// Past the size below which every load is checked.
#[test]
fn a_trusted_load_takes_the_same_options_and_data_as_a_checked_one() {
    let author = |n: u8| Author::from(vec![n; 4]);
    let config = Config::default().author(Some(author(1)));
    let mut doc = AutoCommit::from_config(config);
    let ids = commit(&mut doc, 600);
    let mut bytes = doc.save();
    commit(&mut doc, 3);
    bytes.extend(doc.save_incremental());

    // a head's hash is kept, the other's is not
    for at in [400, 599] {
        let hash = doc.change_id_to_hash(&ids[at]).unwrap();
        let options = || {
            LoadOptions::default()
                .author(author(2))
                .write_frontier([(author(1), vec![hash])].into())
        };
        let mut trusted = AutoCommit::load_with_options(&bytes, options()).unwrap();
        let checked = crate::AutoCommit::load_with_options(&bytes, options()).unwrap();
        assert_eq!(trusted.get_author(), Some(&author(2)));
        assert_eq!(trusted.get_head_hashes(), doc.get_head_hashes());
        let visible = crate::ReadDoc::get(&checked, ROOT, "n")
            .unwrap()
            .map(|(n, _)| n);
        assert_eq!(visible, Some((at as i64).into()));
        assert_eq!(trusted.get(ROOT, "n").unwrap().map(|(n, _)| n), visible);
        let mut checked = checked.into_next().unwrap();
        assert_eq!(trusted.save(), checked.save());
    }

    let unknown = [(author(1), vec![ChangeHash([7; 32])])].into();
    let options = LoadOptions::default().write_frontier(unknown);
    assert!(matches!(
        Automerge::load_with_options(&bytes, options),
        Err(AutomergeError::InvalidHash(_))
    ));
    bytes.push(0);
    assert!(Automerge::load(&bytes).is_err());
    let ignoring = LoadOptions::default().on_partial_load(OnPartialLoad::Ignore);
    assert!(Automerge::load_with_options(&bytes, ignoring).is_ok());
}
