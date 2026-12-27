//! Ports of origin/main's src/change_graph.rs fragment unit tests to the public
//! API. Adapted: Fragment fields are read via `.meta`; main's arbitrary
//! `bundle()` calls use the fragment's own bytes (`Bundle::try_from`).
#![allow(deprecated)]
use automerge::transaction::Transactable;
use automerge::{ActorId, Automerge, Change, ExpandedChange, Fragment, ROOT};

fn fragment_fork_changes() -> [Change; 3] {
    [
        "856f4a8300779194010a0001aa0101b002000000",
        "856f4a8300619aad012a01007791944ed174f20cb0268401fab1528d20835916d604b0a0fe591eb690ad2201cc0101fd02000000",
        "856f4a8300001334012b01007791944ed174f20cb0268401fab1528d20835916d604b0a0fe591eb690ad2201bb0101de8a01000000",
    ]
    .map(|bytes| Change::from_bytes(hex::decode(bytes).unwrap()).unwrap())
}

fn fragment_snapshot(doc: &Automerge) -> Vec<Fragment> {
    let mut fragments = doc.fragments(..);
    fragments.sort_by_key(|f| f.meta.head);
    fragments
}

fn change_at_level(mut change: ExpandedChange, level: usize) -> Change {
    for time in 0..1_000_000 {
        change.time = time;
        let candidate = Change::from(change.clone());
        if candidate.hash().fragment_level() == level {
            return candidate;
        }
    }
    panic!("could not find a change at level {level}");
}

#[test]
#[cfg(not(feature = "small_fragments"))]
fn fragment_boundaries_ignore_concurrent_coalescing() {
    let [f, h, k] = fragment_fork_changes();
    assert_eq!(f.hash().fragment_level(), 1);
    assert_eq!(h.hash().fragment_level(), 1);
    assert_eq!(k.hash().fragment_level(), 2);

    let mut expected = Automerge::new();
    expected
        .apply_changes([f.clone(), h.clone(), k.clone()])
        .unwrap();
    let expected_h = expected.get_fragment(h.hash()).unwrap().meta;
    assert_eq!(expected_h.head, h.hash());
    assert_eq!(expected_h.level, 1);
    assert_eq!(expected_h.boundary, vec![f.hash()]);
    assert!(expected_h.checkpoints.is_empty());
    assert_eq!(expected_h.members, vec![h.hash()]);
    let snapshot = fragment_snapshot(&expected);

    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let changes = [&f, &h, &k];
        let mut doc = Automerge::new();
        for i in order {
            doc.apply_changes([changes[i].clone()]).unwrap();
        }
        assert_eq!(
            doc.get_fragment(h.hash()).map(|x| x.meta),
            Some(expected_h.clone())
        );
        assert_eq!(fragment_snapshot(&doc), snapshot, "order {order:?}");
        assert_eq!(
            fragment_snapshot(&Automerge::load(&doc.save()).unwrap()),
            snapshot
        );
        let h_frag = doc.get_fragment(h.hash()).unwrap();
        if h_frag.meta.level > 0 {
            let bundle = automerge::Bundle::try_from(h_frag.bytes.as_slice()).unwrap();
            assert_eq!(bundle.deps(), &[f.hash()]);
        }

        let mut loaded = Automerge::new();
        for frag in &snapshot {
            loaded.load_incremental(&frag.bytes).unwrap();
        }
        assert_eq!(loaded.get_heads(), doc.get_heads());
        assert_eq!(fragment_snapshot(&loaded), snapshot);
    }

    let mut left = Automerge::new();
    left.apply_changes([f.clone(), h]).unwrap();
    let before = fragment_snapshot(&left);
    let mut right = Automerge::new();
    right.apply_changes([f, k]).unwrap();
    let right_before = fragment_snapshot(&right);
    let mut merged = left.clone();
    merged.merge(&mut right).unwrap();
    assert_eq!(fragment_snapshot(&merged), snapshot);
    assert_eq!(
        fragment_snapshot(&left),
        before,
        "merging a clone changed its source"
    );
    assert_eq!(fragment_snapshot(&right), right_before);
    right.merge(&mut left).unwrap();
    assert_eq!(fragment_snapshot(&right), snapshot);
}

#[test]
fn fragment_merge_bundles_ignore_arrival_order() {
    let [f, _, _] = fragment_fork_changes();
    let mut base = Automerge::new();
    base.apply_changes([f.clone()]).unwrap();
    let branches: Vec<_> = [1u8, 2]
        .into_iter()
        .map(|actor| {
            let mut branch = base.clone();
            branch.set_actor(ActorId::from(&[actor][..])).unwrap();
            let mut tx = branch.transaction();
            tx.put(ROOT, "value", actor as i64).unwrap();
            tx.put(ROOT, format!("branch{actor}"), true).unwrap();
            tx.commit();
            let change = branch.get_changes(&[f.hash()]).pop().unwrap();
            change_at_level((&change).into(), 0)
        })
        .collect();
    let mut merge: ExpandedChange = (&f).into();
    merge.actor_id = ActorId::from(&[3][..]);
    merge.start_op = std::num::NonZeroU64::new(3).unwrap();
    merge.deps = branches.iter().map(Change::hash).collect();
    merge.deps.sort();
    let merge = change_at_level(merge, 1);

    let mut expected = None;
    for order in [[0, 1], [1, 0]] {
        let mut doc = base.clone();
        for i in order {
            doc.apply_changes([branches[i].clone()]).unwrap();
        }
        doc.apply_changes([merge.clone()]).unwrap();
        let fragment = doc.get_fragment(merge.hash()).unwrap().meta;
        assert_eq!(fragment.boundary, vec![f.hash()]);
        assert!(fragment.checkpoints.is_empty());
        assert_eq!(fragment.members.len(), 3);
        let snapshot = fragment_snapshot(&doc);
        if let Some(expected) = &expected {
            assert_eq!(&snapshot, expected, "order {order:?}");
        } else {
            expected = Some(snapshot.clone());
        }
        assert_eq!(
            fragment_snapshot(&Automerge::load(&doc.save()).unwrap()),
            snapshot
        );
        let mut loaded = Automerge::new();
        for frag in &snapshot {
            loaded.load_incremental(&frag.bytes).unwrap();
        }
        assert_eq!(loaded.get_heads(), doc.get_heads());
        assert_eq!(loaded.hydrate(None), doc.hydrate(None));
        assert_eq!(fragment_snapshot(&loaded), snapshot);
    }
}

#[test]
fn fragment_boundary_stops_at_nearest_ancestor() {
    let [f, h, _] = fragment_fork_changes();
    let mut child: ExpandedChange = (&f).into();
    child.actor_id = ActorId::from(&[5][..]);
    child.deps = vec![h.hash()];
    let child = change_at_level(child, 1);
    let mut doc = Automerge::new();
    doc.apply_changes([f, h.clone(), child.clone()]).unwrap();
    let fragment = doc.get_fragment(child.hash()).unwrap().meta;
    assert_eq!(fragment.boundary, vec![h.hash()]);
    assert_eq!(fragment.members, vec![child.hash()]);
    assert!(fragment.checkpoints.is_empty());
}

#[test]
#[cfg(not(feature = "small_fragments"))]
fn fragment_merge_boundary_is_a_causal_cut() {
    let [f, h, k] = fragment_fork_changes();
    let mut merge: ExpandedChange = (&f).into();
    merge.actor_id = ActorId::from(&[4][..]);
    merge.deps = vec![h.hash(), k.hash()];
    merge.deps.sort();
    let merge = change_at_level(merge, 2);
    let mut expected = None;
    for branches in [[h.clone(), k.clone()], [k.clone(), h.clone()]] {
        let mut doc = Automerge::new();
        doc.apply_changes([f.clone()]).unwrap();
        doc.apply_changes(branches).unwrap();
        doc.apply_changes([merge.clone()]).unwrap();
        let fragment = doc.get_fragment(merge.hash()).unwrap();
        assert_eq!(fragment.meta.boundary, vec![k.hash()]);
        assert_eq!(fragment.meta.checkpoints, vec![h.hash()]);
        assert_eq!(fragment.meta.members, vec![merge.hash(), h.hash()]);
        let bundle = automerge::Bundle::try_from(fragment.bytes.as_slice()).unwrap();
        assert_eq!(
            bundle
                .deps()
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from([f.hash(), k.hash()])
        );
        let mut loaded = Automerge::new();
        loaded.apply_changes([f.clone(), k.clone()]).unwrap();
        loaded.load_incremental(&fragment.bytes).unwrap();
        assert_eq!(loaded.get_heads(), doc.get_heads());
        let snapshot = fragment_snapshot(&doc);
        assert_eq!(fragment_snapshot(&loaded), snapshot);
        if let Some(expected) = &expected {
            assert_eq!(&snapshot, expected);
        } else {
            expected = Some(snapshot);
        }
    }
}
