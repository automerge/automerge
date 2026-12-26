use super::reopen_unchecked;
use crate::marks::{ExpandMark, Mark};
use crate::storage::load::Error as LoadError;
use crate::storage::parse::Input;
use crate::storage::{Chunk, ChunkType, Header};
use crate::transaction::{CommitOptions, Transactable};
use crate::{
    ActorId, Automerge, AutomergeError, Change, LoadOptions, ObjType, OnPartialLoad, ReadDoc,
    SaveFormat, SaveOptions, ScalarValue, ROOT,
};

fn save(doc: &Automerge) -> Vec<u8> {
    save_with(doc, true)
}

fn save_with(doc: &Automerge, deflate: bool) -> Vec<u8> {
    doc.save_with_options(SaveOptions {
        format: SaveFormat::BundleNext,
        deflate,
        ..Default::default()
    })
}

fn chunk_type(bytes: &[u8]) -> ChunkType {
    ChunkType::try_from(bytes[8]).unwrap()
}

fn actor(byte: u8) -> ActorId {
    ActorId::from(vec![byte])
}

/// Three actors' concurrent edits, touching every op column: nested objects,
/// marks, counters, conflicts, overwrites, deletes and empty changes.
#[allow(deprecated)]
fn busy_doc() -> Automerge {
    let mut doc = Automerge::new();
    doc.set_actor(actor(9)).unwrap();
    let mut tx = doc.transaction();
    let text = tx.put_object(ROOT, "text", ObjType::Text).unwrap();
    tx.splice_text(&text, 0, 0, "hello wörld £5").unwrap();
    let list = tx.put_object(ROOT, "list", ObjType::List).unwrap();
    for i in 0..5 {
        tx.insert(&list, i, i as i64).unwrap();
    }
    tx.put(ROOT, "count", ScalarValue::counter(1)).unwrap();
    tx.put(ROOT, "gone", vec![0u8; 40]).unwrap();
    tx.commit_with(CommitOptions::default().with_message("first").with_time(77));

    let mut forks: Vec<Automerge> = [3, 5]
        .into_iter()
        .map(|a| {
            let mut fork = doc.fork();
            fork.set_actor(actor(a)).unwrap();
            fork
        })
        .collect();
    for (i, fork) in forks.iter_mut().enumerate() {
        for round in 0..6 {
            let mut tx = fork.transaction();
            tx.put(ROOT, "conflict", (i * 10 + round) as i64).unwrap();
            tx.increment(ROOT, "count", 2).unwrap();
            tx.splice_text(&text, round, 1, "xy").unwrap();
            match round {
                0 => {
                    let mark = Mark::new("bold".into(), true, 2, 9);
                    tx.mark(&text, mark, ExpandMark::Both).unwrap();
                }
                1 => tx.delete(ROOT, "gone").unwrap(),
                2 => tx.delete(&list, i).unwrap(),
                3 => tx.put(&list, 0, "").unwrap(),
                4 => {
                    let map = tx.insert_object(&list, 1, ObjType::Map).unwrap();
                    tx.put(&map, "deep", 1.5).unwrap();
                }
                _ => {}
            }
            tx.commit();
        }
        fork.empty_commit(CommitOptions::default().with_time(5));
    }
    for fork in &mut forks {
        doc.merge(fork).unwrap();
    }
    doc
}

fn assert_same(a: &Automerge, b: &Automerge) {
    assert_eq!(a.get_heads(), b.get_heads());
    assert_eq!(a.hydrate(None), b.hydrate(None));
    a.validate_document();
}

#[test]
fn a_bundle_save_loads_as_the_same_document() {
    let doc = busy_doc();
    for deflate in [true, false] {
        let bytes = save_with(&doc, deflate);
        assert_eq!(chunk_type(&bytes), ChunkType::BundleNext);
        assert_same(&Automerge::load(&bytes).unwrap(), &doc);
    }
}

#[test]
fn a_bundle_loads_as_the_document_its_changes_make() {
    let doc = busy_doc();
    let bytes = save(&doc);
    let (_, Chunk::BundleNext(bundle)) = Chunk::parse(Input::new(&bytes)).unwrap() else {
        panic!("expected a bundle");
    };
    let mut applied = Automerge::new();
    applied.apply_changes(bundle.to_changes().unwrap()).unwrap();
    let loaded = Automerge::load(&bytes).unwrap();
    assert_same(&loaded, &applied);
    assert_eq!(save(&loaded), save(&applied));
    loaded.ops().debug_cmp(applied.ops());
}

#[test]
fn the_default_save_is_still_a_document_chunk() {
    assert_eq!(chunk_type(&busy_doc().save()), ChunkType::Document);
}

#[test]
fn a_bundle_save_loads_into_documents_with_none_some_or_all_of_its_changes() {
    let doc = busy_doc();
    let bytes = save(&doc);
    let changes = doc.get_changes(&[]);
    for known in [0, 1, 7, changes.len()] {
        let mut receiver = Automerge::new();
        receiver
            .apply_changes(changes[..known].iter().cloned())
            .unwrap();
        receiver.load_incremental(&bytes).unwrap();
        assert_same(&receiver, &doc);
    }
    let mut unrelated = Automerge::new();
    let mut tx = unrelated.transaction();
    tx.put(ROOT, "mine", 1).unwrap();
    tx.commit();
    unrelated.load_incremental(&bytes).unwrap();
    assert_eq!(unrelated.get(ROOT, "mine").unwrap().unwrap().0, 1.into());
    assert_eq!(unrelated.get_changes(&[]).len(), changes.len() + 1);
    unrelated.validate_document();
}

#[test]
fn equal_histories_save_to_equal_bytes_whatever_order_they_arrived_in() {
    let doc = busy_doc();
    let mut changes = doc.get_changes(&[]);
    changes.reverse();
    let mut reversed = Automerge::new();
    reversed.apply_changes(changes).unwrap();
    assert_eq!(save(&doc), save(&reversed));
    assert_eq!(save(&doc), save(&Automerge::load(&save(&doc)).unwrap()));
}

#[test]
fn an_empty_document_and_one_of_empty_changes_survive_a_bundle_save() {
    let doc = Automerge::new();
    assert!(Automerge::load(&save(&doc)).unwrap().get_heads().is_empty());

    let mut doc = Automerge::new();
    doc.empty_commit(CommitOptions::default());
    assert_same(&Automerge::load(&save(&doc)).unwrap(), &doc);
}

#[test]
fn a_bundle_save_keeps_orphans() {
    let mut source = Automerge::new();
    let hashes: Vec<_> = (0..3)
        .map(|i| {
            let mut tx = source.transaction();
            tx.put(ROOT, "n", i).unwrap();
            tx.commit().unwrap()
        })
        .collect();
    let change = |i: usize| source.get_change_by_hash(&hashes[i]).unwrap();

    let mut doc = Automerge::new();
    doc.apply_changes([change(0), change(2)]).unwrap();
    assert_eq!(doc.get_heads(), vec![hashes[0]]);
    let mut loaded = Automerge::load(&save(&doc)).unwrap();
    assert_eq!(loaded.get_heads(), vec![hashes[0]]);
    loaded.apply_changes([change(1)]).unwrap();
    assert_eq!(loaded.get_heads(), vec![hashes[2]]);
}

fn reframed(body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    Header::new(ChunkType::BundleNext, body).write(&mut bytes);
    bytes.extend_from_slice(body);
    bytes
}

/// Each damaged body gets a valid checksum, so only the parser stands in its
/// way. The heads' hashes cover all that makes up the changes.
#[test]
fn a_damaged_bundle_is_an_error_and_never_a_panic() {
    let whole = include_bytes!("../../../tests/fixtures/bundle_next_whole.automerge");
    let part = include_bytes!("../../../tests/fixtures/bundle_next_part.automerge");
    let try_load = |body: &[u8]| match Chunk::parse(Input::new(&reframed(body))) {
        Ok((_, Chunk::BundleNext(bundle))) => bundle.to_changes().ok(),
        _ => None,
    };
    for bytes in [&whole[..], &part[..]] {
        let header = Header::parse::<crate::storage::chunk::error::Header>(Input::new(bytes));
        let body = &bytes[header.unwrap().1.len()..];
        let expected = try_load(body).unwrap();
        for end in (0..body.len()).step_by(11) {
            if let Some(changes) = try_load(&body[..end]) {
                assert_eq!(changes, expected, "truncated to {end}");
            }
        }
        for at in (0..body.len()).step_by(3) {
            let mut damaged = body.to_vec();
            damaged[at] ^= 1 << (at % 8);
            if let Some(changes) = try_load(&damaged) {
                assert_eq!(changes, expected, "bit {} of byte {at}", at % 8);
            }
        }
    }
}

/// Hashes don't cover the order of rows or the actors nothing uses.
#[test]
fn a_damaged_whole_history_loads_as_the_same_document_or_not_at_all() {
    let whole = include_bytes!("../../../tests/fixtures/bundle_next_whole.automerge");
    let header = Header::parse::<crate::storage::chunk::error::Header>(Input::new(whole));
    let body = &whole[header.unwrap().1.len()..];
    let expected = Automerge::load(whole).unwrap();
    for at in 0..body.len() {
        let mut damaged = body.to_vec();
        damaged[at] ^= 1 << (at % 8);
        if let Ok(loaded) = Automerge::load(&reframed(&damaged)) {
            assert_same(&loaded, &expected);
        }
    }
}

#[test]
fn a_bad_checksum_is_rejected() {
    let mut bytes = save(&busy_doc());
    *bytes.last_mut().unwrap() ^= 1;
    assert!(matches!(
        Automerge::load(&bytes),
        Err(AutomergeError::Load(
            LoadError::BadChecksum | LoadError::Parse(_)
        ))
    ));
}

#[test]
fn a_damaged_tail_after_a_bundle_save_follows_the_partial_load_policy() {
    let doc = busy_doc();
    let bytes = [save(&doc).as_slice(), &[1, 2, 3, 4]].concat();
    let load =
        |policy| Automerge::load_with_options(&bytes, LoadOptions::new().on_partial_load(policy));
    assert!(load(OnPartialLoad::Error).is_err());
    assert_same(&load(OnPartialLoad::Ignore).unwrap(), &doc);
}

#[test]
fn more_members_than_heads_and_deps_is_an_error() {
    // the larger counts are refused by the columns
    for (rows, message) in [
        ((1u64 << 31) - 1, "the heads are not all named"),
        (1 << 40, ""),
        (1 << 61, ""),
    ] {
        let mut columns = Vec::new();
        // actor, seq, max op, op count, timestamp
        for value in [0, 1, 1, 1, 0] {
            leb128::write::signed(&mut columns, rows as i64).unwrap();
            columns.push(value);
        }
        // one actor, and one named hash
        let mut body = vec![1, 1, 9, 1, 127, 0];
        body.extend_from_slice(&[7u8; 32]);
        leb128::write::unsigned(&mut body, rows).unwrap();
        leb128::write::unsigned(&mut body, (columns.len() as u64) << 1).unwrap();
        body.extend_from_slice(&columns);
        body.extend_from_slice(&[0, 0]);
        let error = Automerge::load(&reframed(&body)).unwrap_err().to_string();
        assert!(error.contains(message), "{error}");
    }
}

#[test]
fn an_op_count_beyond_the_members_ops_is_an_error() {
    let rows = (1u64 << 31) - 1;
    let mut columns = Vec::new();
    // no object, then a key, an id, no insert, and an action
    for _ in ["actor", "counter"] {
        columns.push(0);
        leb128::write::unsigned(&mut columns, rows).unwrap();
    }
    for value in [&[1, b'a'][..], &[0], &[1]] {
        leb128::write::signed(&mut columns, rows as i64).unwrap();
        columns.extend_from_slice(value);
    }
    leb128::write::unsigned(&mut columns, rows).unwrap();
    leb128::write::signed(&mut columns, rows as i64).unwrap();
    columns.push(1);

    // one actor, one named hash, and one change of one op
    let mut body = vec![1, 1, 9, 1, 127, 0];
    body.extend_from_slice(&[0u8; 32]);
    body.extend_from_slice(&[1, 20, 127, 0, 127, 1, 127, 1, 127, 1, 127, 0]);
    leb128::write::unsigned(&mut body, rows).unwrap();
    leb128::write::unsigned(&mut body, (columns.len() as u64) << 1).unwrap();
    body.extend_from_slice(&columns);

    let bytes = reframed(&body);
    let (_, Chunk::BundleNext(bundle)) = Chunk::parse(Input::new(&bytes)).unwrap() else {
        panic!("expected a bundle");
    };
    assert_eq!(
        bundle.to_changes().unwrap_err().to_string(),
        "the ops are not those of the members"
    );
}

/// One change, of one op that puts to `a` in the root.
fn one_put(object: [u8; 4], max_op: &[u8]) -> Vec<u8> {
    let mut changes = vec![127, 0, 127, 1, 127];
    changes.extend_from_slice(max_op);
    changes.extend_from_slice(&[127, 1, 127, 0]);
    let mut ops = object.to_vec();
    ops.extend_from_slice(&[127, 1, b'a', 127, 0, 127, 1, 1, 127, 1]);

    // one actor, and one named hash
    let mut body = vec![1, 1, 9, 1, 127, 0];
    body.extend_from_slice(&[0; 32]);
    for section in [changes, ops] {
        body.extend_from_slice(&[1, (section.len() as u8) << 1]);
        body.extend_from_slice(&section);
    }
    reframed(&body)
}

#[test]
fn an_id_for_the_root_or_an_op_id_out_of_range_is_an_error() {
    let error = |bytes: &[u8]| format!("{:?}", Automerge::load(bytes).unwrap_err());
    let no_object = [0, 1, 0, 1];
    let honest = error(&one_put(no_object, &[1]));
    assert!(honest.contains("a named hash"), "{honest}");
    let root = error(&one_put([127, 0, 127, 0], &[1]));
    assert!(root.contains("the root object has an id"), "{root}");
    let out_of_range = error(&one_put(no_object, &[255, 255, 255, 255, 15]));
    assert!(out_of_range.contains("bad max op"), "{out_of_range}");
}

#[test]
fn an_increment_by_a_non_number_is_an_error() {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    tx.put(ROOT, "count", ScalarValue::counter(1000)).unwrap();
    tx.increment(ROOT, "count", 5).unwrap();
    tx.commit();
    let bytes = save_with(&doc, false);
    let header = Header::parse::<crate::storage::chunk::error::Header>(Input::new(&bytes));
    let body = &bytes[header.unwrap().1.len()..];

    // the type and length of a one-byte integer, and those of a string
    let (int, string) = (0x14, 0x16);
    let errors = body.iter().enumerate().filter(|(_, b)| **b == int);
    let errors: Vec<_> = errors
        .filter_map(|(at, _)| {
            let mut changed = body.to_vec();
            changed[at] = string;
            Automerge::load(&reframed(&changed)).err()
        })
        .map(|e| format!("{e:?}"))
        .collect();
    assert!(
        errors.iter().any(|e| e.contains("non-number")),
        "{errors:?}"
    );
}

/// Written by the implementation that drops hashes: the whole of a history,
/// and the part of it after one change, which depends on changes and
/// overwrites ops that it does not carry.
#[test]
fn bundles_from_a_document_without_every_hash_load() {
    let whole = include_bytes!("../../../tests/fixtures/bundle_next_whole.automerge");
    let part = include_bytes!("../../../tests/fixtures/bundle_next_part.automerge");
    let doc = Automerge::load(whole).unwrap();
    assert_eq!(save_with(&doc, false), whole);

    let (_, Chunk::BundleNext(bundle)) = Chunk::parse(Input::new(part)).unwrap() else {
        panic!("expected a bundle");
    };
    assert!(!bundle.is_closed());
    let changes = bundle.to_changes().unwrap();
    for change in &changes {
        assert_eq!(
            doc.get_change_by_hash(&change.hash()).as_ref(),
            Some(change)
        );
    }
    assert!(matches!(
        Automerge::load(part),
        Err(AutomergeError::MissingDeps)
    ));

    let carried: Vec<_> = changes.iter().map(Change::hash).collect();
    let mut rest = doc.get_changes(&[]);
    rest.retain(|c| !carried.contains(&c.hash()));
    assert!(!rest.is_empty());
    let mut receiver = Automerge::new();
    receiver.load_incremental(part).unwrap();
    assert!(receiver.get_heads().is_empty());
    receiver.apply_changes(rest).unwrap();
    assert_same(&receiver, &doc);
}

#[test]
fn a_document_opened_unchecked_is_the_one_a_checked_load_gives() {
    let whole = include_bytes!("../../../tests/fixtures/bundle_next_whole.automerge");
    for doc in [Automerge::load(whole).unwrap(), busy_doc()] {
        let opened = reopen_unchecked(&doc.clone().into_next().unwrap());
        assert_eq!(opened.save(), save(&doc));
        let opened = opened.into_audit().unwrap();
        assert_same(&opened, &doc);
        assert_eq!(opened.save(), Automerge::load(&save(&doc)).unwrap().save());
        assert_eq!(opened.get_changes(&[]).len(), doc.get_changes(&[]).len());
    }
}

/// Peers that edit a text, a list, a map and a counter at random and now
/// and then merge, with the heads one of them had along the way.
pub(crate) fn random_peers(seed: u64) -> (Vec<crate::AutoCommit>, Vec<Vec<crate::ChangeHash>>) {
    use rand::prelude::*;
    let mut rng = rand::rngs::SmallRng::seed_from_u64(seed);
    let config =
        |n| crate::Config::default().author((n % 2 == 0).then(|| crate::Author::from(vec![n; 4])));
    let mut base = crate::AutoCommit::from_config(config(0));
    let text = base.put_object(ROOT, "text", ObjType::Text).unwrap();
    let list = base.put_object(ROOT, "list", ObjType::List).unwrap();
    base.put(ROOT, "count", crate::ScalarValue::counter(0))
        .unwrap();
    base.splice_text(&text, 0, 0, "some text").unwrap();
    base.commit();
    let mut peers: Vec<_> = (1..4)
        .map(|n| {
            let mut peer = crate::AutoCommit::from_config(config(n));
            peer.merge(&mut base).unwrap();
            peer
        })
        .collect();
    let mut heads = vec![base.get_heads()];
    for _ in 0..60 {
        let i = rng.random_range(0..peers.len());
        let peer = &mut peers[i];
        for _ in 0..rng.random_range(1..4) {
            let len = peer.length(&text);
            let at = rng.random_range(0..=len);
            match rng.random_range(0..8) {
                0 | 1 => peer.splice_text(&text, at, 0, "abc").unwrap(),
                2 => peer
                    .splice_text(&text, at, (len - at).min(2) as isize, "")
                    .unwrap(),
                3 => peer.increment(ROOT, "count", 1).unwrap(),
                4 => peer.put(ROOT, format!("k{}", at % 3), at as i64).unwrap(),
                5 if at + 1 < len => {
                    let mark = Mark::new("bold".into(), true, at, at + 1);
                    peer.mark(&text, mark, ExpandMark::Both).unwrap()
                }
                6 if peer.length(&list) > 2 => peer.delete(&list, 1).unwrap(),
                _ => {
                    let at = at % (peer.length(&list) + 1);
                    let map = peer.insert_object(&list, at, ObjType::Map).unwrap();
                    peer.put(&map, "at", at as i64).unwrap();
                }
            }
        }
        peer.commit();
        if i == 0 {
            heads.push(peer.get_heads());
        }
        if rng.random_bool(0.3) {
            let mut other = peers[rng.random_range(0..3)].clone();
            peers[i].merge(&mut other).unwrap();
        }
    }
    (peers, heads)
}

#[test]
fn hints_count_the_ops_before_each_element_that_the_receiver_must_have() {
    use crate::op_set2::types::KeyRef;
    use crate::op_set2::OpSet;
    let mut num_hints = 0;
    for seed in 0..20 {
        let (mut peers, heads) = random_peers(seed);
        let doc = peers[0].document();
        let graph = &doc.change_graph;
        for (i, since) in heads.iter().enumerate() {
            let Some(until) = heads.get(i + 1 + i % 4).filter(|until| *until != since) else {
                continue;
            };
            let known = doc.fork_at(since).unwrap();
            let all = doc.fork_at(until).unwrap();
            let is_member = |hash: &crate::ChangeHash| !known.has_change(hash);
            let hashes = all.get_changes(&[]);
            let hashes = hashes.iter().map(Change::hash).filter(is_member);
            let mut nodes: Vec<_> = hashes.map(|h| graph.node_for_hash(&h).unwrap()).collect();
            nodes.sort();
            let members = graph.members(nodes);
            let hash = |n| graph.hash(n);
            let bytes = super::encode_each(&doc.ops, graph, &[members], &hash, false);
            let (_, Chunk::BundleNext(bundle)) = Chunk::parse(Input::new(&bytes[0])).unwrap()
            else {
                panic!("expected a bundle");
            };

            let rows: Vec<_> = all.ops.iter().map(|op| (op.obj, op.id)).collect();
            let actors: Vec<_> = bundle
                .actors()
                .iter()
                .map(|actor| all.ops.lookup_actor(actor).unwrap())
                .collect();
            let to_doc =
                |id: crate::types::OpId| crate::types::OpId::new(id.counter(), actors[id.actor()]);
            let is_new = |id| is_member(&all.change_graph.opid_to_hash(id).unwrap());
            let table = crate::actor::ActorTable::from_actors(bundle.actors().to_vec());
            let ops = OpSet::from_columns(bundle.ops.cols.clone(), table, doc.text_encoding());
            for (op, hint) in ops
                .iter()
                .zip(bundle.ops.hints().chain(std::iter::repeat(None)))
            {
                let expected = match op.key {
                    KeyRef::Seq(elem) if !elem.is_head() && !is_new(to_doc(elem.0)) => {
                        let elem = to_doc(elem.0);
                        let at = rows.iter().position(|(_, id)| *id == elem).unwrap();
                        let obj = rows[at].0;
                        let before = rows[..at].iter();
                        let before = before.filter(|(o, id)| *o == obj && !is_new(*id)).count();
                        num_hints += 1;
                        Some(before as i64)
                    }
                    _ => None,
                };
                assert_eq!(hint, expected);
            }
        }
    }
    assert!(num_hints > 100);
}
