//! Fragments derived from the graph by hash, as signing names them, agree
//! with the fragment cache wherever it holds them.

use std::collections::BTreeSet;

use crate::change_graph::NodeIdx;

use super::*;

fn concurrent_history() -> crate::AutoCommit {
    let mut a = crate::AutoCommit::new()
        .with_actor(ActorId::from([1]))
        .unwrap();
    let mut b = a.fork().with_actor(ActorId::from([2])).unwrap();
    // fixed actors and timestamps keep the hashes, and so the levels, stable
    for i in 0..2000 {
        a.put(ROOT, "a", i).unwrap();
        a.commit_with(CommitOptions::default().with_time(0));
        b.put(ROOT, "b", i).unwrap();
        b.commit_with(CommitOptions::default().with_time(0));
        if i % 97 == 0 {
            a.merge(&mut b).unwrap();
            b.merge(&mut a).unwrap();
        }
    }
    a.merge(&mut b).unwrap();
    a
}

#[test]
fn hash_fragments_match_the_cached_ones() {
    let mut doc = concurrent_history();
    let doc = &doc.document().0;
    let graph = &doc.change_graph;
    let cached = doc.fragments_meta(..);
    assert!(
        cached.iter().any(|f| f.level > 0),
        "the history has fragments"
    );
    for meta in cached {
        let fragment = graph.hash_fragment(meta.head).unwrap();
        let members: BTreeSet<_> = fragment
            .members
            .iter()
            .map(|h| {
                let (actor, seq) = graph.actor_seq_for_hash(h).unwrap();
                (doc.ops.actors[actor].clone(), u64::from(seq))
            })
            .collect();
        let expected: BTreeSet<_> = meta
            .members
            .iter()
            .map(|id| (id.actor().clone(), id.seq()))
            .collect();
        assert_eq!(members, expected, "members of {}", meta.head);
        if meta.is_whole() {
            let boundary: BTreeSet<_> = fragment.boundary.iter().collect();
            assert_eq!(
                boundary,
                meta.boundary.iter().collect(),
                "boundary of {}",
                meta.head
            );
        }
        if meta.level > 0 {
            let head = doc.change_graph.node_by_hash(&meta.head).unwrap();
            let canonical = doc.change_graph.node_fragment(head);
            assert_eq!(doc.node_fragment_meta(&canonical), meta);
        }
    }
}

#[test]
fn superseded_fragments_stay_derivable_with_per_actor_requirements() {
    let mut doc = concurrent_history();
    let doc = &doc.document().0;
    let graph = &doc.change_graph;
    let hard: Vec<ChangeHash> = (0..graph.len() as u32)
        .filter_map(|n| graph.hash_for_node(NodeIdx(n)))
        .filter(|h| h.fragment_level() > 0)
        .collect();
    assert!(
        hard.len() > doc.fragments_meta(1..).len(),
        "some are superseded"
    );
    for head in hard {
        let fragment = graph.hash_fragment(head).unwrap();
        let level = head.fragment_level();
        assert!(fragment
            .boundary
            .iter()
            .all(|b| b.fragment_level() >= level));
        assert!(fragment
            .members
            .iter()
            .all(|m| *m == head || m.fragment_level() < level));
        let requirements = graph.fragment_requirements(head).unwrap();
        let mut actors = BTreeSet::new();
        for hash in requirements.hashes() {
            let (actor, seq) = graph.actor_seq_for_hash(hash).unwrap();
            assert!(actors.insert(actor), "one requirement per actor");
            assert!(fragment.members.iter().all(|m| {
                let (a, s) = graph.actor_seq_for_hash(m).unwrap();
                a != actor || s <= seq
            }));
        }
    }
}

#[test]
fn heads_at_a_full_clock_are_the_graph_heads() {
    let mut doc = concurrent_history();
    let doc = &doc.document().0;
    let graph = &doc.change_graph;
    let clock = graph.seq_clock_for_heads(&doc.get_head_hashes()).unwrap();
    let mut heads = graph.heads_at_clock(&clock);
    heads.sort();
    let mut expected = doc.get_head_hashes();
    expected.sort();
    assert_eq!(heads, expected);
}
