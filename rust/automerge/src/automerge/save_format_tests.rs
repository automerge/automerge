//! A small save leaves out the hashes of its tiny changes and the load
//! rehashes them; nothing else is ever left out.

use super::{Automerge, LoadOptions, NameHashes, SaveOptions};
use crate::autocommit::AutoCommit;
use crate::hash_retention::Retained;
use crate::storage::bundle::{REHASHABLE_CHANGES, REHASHABLE_OPS};
use crate::tx::{CommitOptions, Transactable};
use crate::{ActorId, ChangeHash, ROOT};

/// One change per entry of `sizes`, with that many ops.
fn build(sizes: &[usize]) -> AutoCommit {
    let mut doc = AutoCommit::new()
        .with_actor(ActorId::from(&b"save"[..]))
        .unwrap();
    for (c, n) in sizes.iter().enumerate() {
        for o in 0..*n {
            doc.put(&ROOT, format!("k{}", o % 64), (c * 100_000 + o) as i64)
                .unwrap();
        }
        doc.commit_with(CommitOptions::default().with_time(0));
    }
    doc
}

fn reload(bytes: &[u8]) -> Automerge<Retained> {
    Automerge::load_with_options(bytes, LoadOptions::new().with_manual_gc()).unwrap()
}

#[test]
fn a_small_save_leaves_out_tiny_hashes_and_the_load_puts_them_back() {
    let mut doc = build(&[1; 200]);
    // collects garbage, as the loads below do before comparing
    let small = doc.save();
    let doc = doc.document();
    let full = doc.save_with(SaveOptions::default(), NameHashes::All);
    // hashes a checkpoint lets the load rebuild go unnamed in both
    let named = doc.bundle_document_with(NameHashes::All).unwrap().retained;
    let untagged = doc.bundle_document_with(NameHashes::UntagTiny).unwrap();
    assert!(untagged.retained.is_empty());
    assert!(
        small.len() + named.len().saturating_sub(10) * 32 < full.len(),
        "{} vs {}",
        small.len(),
        full.len()
    );
    let held = doc.change_graph.held_hashes();
    let mut loaded = reload(&small);
    loaded.gc();
    assert_eq!(loaded.change_graph.held_hashes(), held);

    let mut other = Automerge::<Retained>::new().with_manual_gc();
    other.load_incremental(&small).unwrap();
    other.gc();
    assert_eq!(other.change_graph.held_hashes(), held);
}

#[test]
fn a_big_change_keeps_its_hash() {
    let mut sizes = vec![1; 100];
    sizes.push(1000);
    sizes.extend([1; 100]);
    let mut doc = build(&sizes);
    let doc = doc.document();
    let big = doc.change_graph.all_nodes()[100];
    let big_hash = doc.change_graph.hash_for_node(big).unwrap();
    let bundle = doc.bundle_document_with(NameHashes::UntagTiny).unwrap();
    let named = doc.bundle_document_with(NameHashes::All).unwrap().retained;
    let names = |r: &[(usize, ChangeHash)]| r.iter().any(|(_, h)| *h == big_hash);
    assert_eq!(names(&bundle.retained), names(&named));
    assert!(bundle.retained.len() < 10, "tiny hashes left out");
    assert_eq!(
        reload(&doc.save()).change_graph.held_hashes(),
        doc.change_graph.held_hashes()
    );
}

#[test]
fn a_save_over_either_limit_names_every_hash() {
    let mut too_many_ops = vec![1; 10];
    too_many_ops.push(REHASHABLE_OPS as usize - 9);
    for sizes in [vec![1; REHASHABLE_CHANGES + 1], too_many_ops] {
        let mut doc = build(&sizes);
        let doc = doc.document();
        assert_eq!(
            doc.save(),
            doc.save_with(SaveOptions::default(), NameHashes::All)
        );
    }
}

#[test]
fn a_save_at_the_limits_leaves_out_tiny_hashes() {
    let mut sizes = vec![1; REHASHABLE_CHANGES - 1];
    sizes.push(REHASHABLE_OPS as usize - (REHASHABLE_CHANGES - 1));
    let mut doc = build(&sizes);
    let doc = doc.document();
    let small = doc.save();
    assert!(small.len() < doc.save_with(SaveOptions::default(), NameHashes::All).len());
    assert_eq!(
        reload(&small).change_graph.held_hashes(),
        doc.change_graph.held_hashes()
    );
}

#[test]
fn a_small_bundle_missing_any_hash_is_rehashed() {
    let mut sizes = vec![1; 50];
    sizes.push(1000);
    let mut doc = build(&sizes);
    let doc = doc.document();
    let mut bundle = doc.bundle_document_with(NameHashes::All).unwrap();
    bundle.retained.clear();
    let mut other = Automerge::<Retained>::new().with_manual_gc();
    other.apply_bundle(bundle).unwrap();
    assert_eq!(
        other.change_graph.held_hashes(),
        doc.change_graph.held_hashes()
    );
}

fn big_bundle_missing_hashes() -> (Automerge<Retained>, crate::storage::Bundle) {
    let mut doc = build(&[1; REHASHABLE_CHANGES + 100]);
    let mut doc = doc.document().clone();
    doc.gc();
    let mut bundle = doc.bundle_document_with(NameHashes::All).unwrap();
    assert!(!bundle.retained.is_empty());
    bundle.retained.clear();
    (doc, bundle)
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "must retain")]
fn a_bundle_missing_retained_hashes_panics_in_debug() {
    let (_, bundle) = big_bundle_missing_hashes();
    let _ = Automerge::<Retained>::new().apply_bundle(bundle);
}

#[test]
#[cfg(not(debug_assertions))]
fn a_bundle_missing_retained_hashes_is_rebuilt_in_release() {
    let (doc, bundle) = big_bundle_missing_hashes();
    let mut other = Automerge::<Retained>::new();
    other.apply_bundle(bundle).unwrap();
    assert_eq!(
        other.change_graph.held_hashes(),
        doc.change_graph.held_hashes()
    );
}

#[test]
fn a_lone_fragment_head_bundle_names_only_its_deps() {
    let mut doc = AutoCommit::new()
        .with_actor(ActorId::from(&b"save"[..]))
        .unwrap();
    let mut other = AutoCommit::new()
        .with_actor(ActorId::from(&b"other"[..]))
        .unwrap();
    let mut i = 0i64;
    let parents = loop {
        i += 1;
        other.put(&ROOT, "o", i).unwrap();
        other.commit_with(CommitOptions::default().with_time(0));
        doc.merge(&mut other).unwrap();
        let parents = doc.get_heads();
        doc.put(&ROOT, "k", i).unwrap();
        let id = doc
            .commit_with(CommitOptions::default().with_time(0))
            .unwrap();
        let hash = doc.document().change_id_to_hash(&id).unwrap().unwrap();
        if hash.fragment_level() > 0 && id.seq() > 20 {
            break parents;
        }
    };
    let doc = doc.document();
    let bundle = crate::Bundle::try_from(&doc.save_after(&parents).unwrap()[..]).unwrap();
    assert_eq!(bundle.heads().count(), 1);
    let mut boundary: Vec<_> = bundle.boundary.iter().map(|(h, _)| *h).collect();
    let mut deps = bundle.deps().to_vec();
    boundary.sort_unstable();
    deps.sort_unstable();
    assert_eq!(boundary, deps);
}

/// Loading a save and then fragments it already holds skips those
/// fragments, in two calls or in one with the save as the opening bytes.
/// Fragments a stale save lacks still apply.
#[test]
fn load_incremental_skips_fragments_the_save_already_holds() {
    use crate::next;

    let mut doc = next::AutoCommit::new()
        .with_actor(ActorId::from(&b"skip"[..]))
        .unwrap();
    let mut stale_save = vec![];
    for i in 0..600 {
        doc.put(&ROOT, "k", i as i64).unwrap();
        doc.commit_with(CommitOptions::default().with_time(0));
        if i == 299 {
            stale_save = doc.save();
        }
    }
    let heads = doc.get_heads();
    let save = doc.save();
    let fragments = doc.fragments_after(&[], false).unwrap();
    assert!(fragments.len() > 1);
    let blobs: Vec<u8> = fragments.iter().flat_map(|f| f.bytes.clone()).collect();

    let mut two_calls = next::Automerge::load(&save).unwrap();
    two_calls.load_incremental(&blobs).unwrap();

    let mut one_call = next::Automerge::new();
    one_call
        .load_incremental(&[save.clone(), blobs.clone()].concat())
        .unwrap();

    let mut from_stale = next::Automerge::new();
    from_stale
        .load_incremental(&[stale_save, blobs].concat())
        .unwrap();

    for loaded in [&two_calls, &one_call, &from_stale] {
        assert_eq!(loaded.get_heads(), heads);
        assert_eq!(loaded.num_changes(), 600);
        assert_eq!(loaded.save(), save);
    }
}
