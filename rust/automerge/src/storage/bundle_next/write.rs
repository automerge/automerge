use std::collections::{HashMap, HashSet};

use crate::change_graph::{ChangeGraph, Members, NodeIdx};
use crate::clock::SeqClock;
use crate::hash_retention::HashRetention;
use crate::op_set2::change::length_prefixed_bytes;
use crate::op_set2::OpSet;
use crate::signature::Signature;
use crate::storage::signatures::encode_signature;
use crate::storage::{ChunkType, Header};
use crate::{ActorId, ChangeHash};

use super::changes::ChangeWriter;
use super::ops::{ActorMap, UsedActors};
use super::read::ChangeColumns;
use super::walk::{write_ops, BundleOps};
use super::{hint, wire, BundleNext, OpColumns, ParseError};

pub(super) fn column(save: impl FnOnce(&mut Vec<u8>) -> std::ops::Range<usize>) -> Vec<u8> {
    let mut out = Vec::new();
    save(&mut out);
    out
}

/// The changes `clock` covers as one bundle chunk, carrying `signatures`, at
/// most one for each hash.
///
/// Panics if `clock` covers no change, or covers a change but not its deps,
/// or if a signature is for a change it does not cover.
#[inline(never)]
pub(crate) fn encode_history<H: HashRetention>(
    op_set: &OpSet,
    graph: &ChangeGraph<H>,
    clock: &SeqClock,
    signatures: Vec<(ChangeHash, Signature)>,
    deflate: bool,
) -> Vec<u8> {
    let members = graph.members(graph.nodes_within(clock));
    assert!(members.external().is_empty(), "a history has every dep");
    let parts = parts_of_one(op_set, graph, &members);
    encode(
        op_set,
        graph,
        parts,
        &|n| graph.hash(n),
        signatures,
        deflate,
    )
}

fn parts_of_one<'a, 'g, H: HashRetention>(
    op_set: &OpSet,
    graph: &ChangeGraph<H>,
    members: &'a Members<'g, H>,
) -> Parts<'a, 'g, H> {
    if members.len() == graph.len() {
        let mut actors = UsedActors::new(op_set.actors.len());
        let changes = members.write_changes(&mut actors);
        if actors.is_every() {
            return Parts {
                members,
                actors: actors.number(),
                changes,
                rows: op_set.len(),
                ops: op_set.save_as_bundle(),
            };
        }
    }
    let mut parts = parts_of_each(op_set, graph, &[members]);
    parts.pop().expect("one for each set")
}

/// `members` as a bundle, without writing it out. `hash` must give the hash of
/// each of `named` and of what the members depend on.
pub(crate) fn gather<H: HashRetention>(
    op_set: &OpSet,
    graph: &ChangeGraph<H>,
    members: &Members<'_, H>,
    named: &[(usize, NodeIdx)],
    hash: &dyn Fn(NodeIdx) -> ChangeHash,
) -> Result<BundleNext, ParseError> {
    let parts = parts_of_one(op_set, graph, members);
    let actor = |i: usize| op_set.actors[i].clone();
    let actors: Vec<_> = parts.actors.table.iter().map(|i| actor(*i)).collect();
    let changes = parts.changes.finish(&parts.actors);
    let changes = wire::write_section(&wire::CHANGE_COLS, members.len(), &changes);
    let ops = wire::write_section(&wire::OP_COLS, parts.rows, &parts.ops);
    let external = members.external().iter();
    let ids = external.clone().map(|n| graph.actor_seq(*n));
    Ok(BundleNext {
        checksum_valid: true,
        named: named.iter().map(|(i, n)| (*i, hash(*n))).collect(),
        changes: ChangeColumns::load(members.len(), &changes, actors.len())?,
        ops: OpColumns::load(parts.rows, ops, actors.len())?,
        actors,
        deps: external.map(|n| hash(*n)).collect(),
        dep_ids: ids.map(|(i, seq)| (actor(i), seq)).collect(),
        signatures: None,
    })
}

/// The ops of `members` as [`gather`] has them, but without hints, and the
/// actors they refer to.
pub(crate) fn gather_ops<H: HashRetention>(
    op_set: &OpSet,
    members: &Members<'_, H>,
) -> Result<(Vec<ActorId>, OpColumns), ParseError> {
    let mut actors = UsedActors::new(op_set.actors.len());
    members.write_changes(&mut actors);
    let mut bundle = [BundleOps::new(actors)];
    write_ops(op_set, &[members], &mut bundle);
    let [BundleOps { ops, actors, .. }] = bundle;
    let actors = actors.number();
    let rows = ops.rows;
    let ops = ops.finish(&actors, std::iter::empty());
    let ops = wire::write_section(&wire::OP_COLS, rows, &ops);
    let ops = OpColumns::load(rows, ops, actors.table.len())?;
    let actors = actors.table.iter().map(|i| op_set.actors[*i].clone());
    Ok((actors.collect(), ops))
}

/// Each of `sets` as a bundle chunk. `hash` must give the hash of any of their
/// [`hashes_to_name`]. The ops are read only once however many there are,
/// unless they share members.
///
/// Panics if one is empty.
#[inline(never)]
pub(crate) fn encode_each<H: HashRetention>(
    op_set: &OpSet,
    graph: &ChangeGraph<H>,
    sets: &[Members<'_, H>],
    hash: &dyn Fn(NodeIdx) -> ChangeHash,
    deflate: bool,
) -> Vec<Vec<u8>> {
    let mut chunks = vec![Vec::new(); sets.len()];
    for pass in disjoint_groups(sets) {
        let members: Vec<_> = pass.iter().map(|i| &sets[*i]).collect();
        for (i, parts) in pass.into_iter().zip(parts_of_each(op_set, graph, &members)) {
            chunks[i] = encode(op_set, graph, parts, hash, Vec::new(), deflate);
        }
    }
    chunks
}

/// No two of `sets` may share a member.
fn parts_of_each<'a, 'g, H: HashRetention>(
    op_set: &OpSet,
    graph: &ChangeGraph<H>,
    sets: &[&'a Members<'g, H>],
) -> Vec<Parts<'a, 'g, H>> {
    let (changes, mut bundles): (Vec<_>, Vec<_>) = sets
        .iter()
        .map(|members| {
            let mut actors = UsedActors::new(op_set.actors.len());
            let changes = members.write_changes(&mut actors);
            (changes, BundleOps::new(actors))
        })
        .unzip();
    write_ops(op_set, sets, &mut bundles);
    let requests: Vec<_> = std::iter::zip(sets, &bundles)
        .map(|(members, bundle)| hint::Request {
            targets: &bundle.targets,
            rows: &bundle.rows,
            history: match bundle.targets.is_empty() {
                true => None,
                false => graph.history_of(members.nodes()),
            },
        })
        .collect();
    let hints = hint::hints(op_set, &requests);
    let sets = sets.iter().zip(changes).zip(bundles).zip(hints);
    sets.map(|(((members, changes), bundle), hints)| {
        let actors = bundle.actors.number();
        let hints = bundle.targets.iter().map(|t| t.row).zip(hints);
        Parts {
            members,
            rows: bundle.ops.rows,
            ops: bundle.ops.finish(&actors, hints),
            actors,
            changes,
        }
    })
    .collect()
}

/// The changes whose hashes [`encode_each`] writes for `members`.
pub(crate) fn hashes_to_name<'a, H: HashRetention>(
    members: &'a Members<'_, H>,
) -> impl Iterator<Item = NodeIdx> + 'a {
    let named = members.named(true).into_iter().map(|(_, n)| n);
    named.chain(members.external().iter().copied())
}

fn disjoint_groups<H: HashRetention>(sets: &[Members<'_, H>]) -> Vec<Vec<usize>> {
    let mut groups: Vec<(Vec<usize>, HashSet<NodeIdx>)> = Vec::new();
    for (i, members) in sets.iter().enumerate() {
        let is_free = |seen: &HashSet<_>| !members.nodes().iter().any(|n| seen.contains(n));
        let at = match groups.iter().position(|(_, seen)| is_free(seen)) {
            Some(at) => at,
            None => {
                groups.push(Default::default());
                groups.len() - 1
            }
        };
        groups[at].0.push(i);
        groups[at].1.extend(members.nodes());
    }
    groups.into_iter().map(|(indexes, _)| indexes).collect()
}

struct Parts<'a, 'g, H: HashRetention> {
    members: &'a Members<'g, H>,
    actors: ActorMap,
    changes: ChangeWriter<'g>,
    rows: usize,
    /// In the order of [`wire::OP_COLS`].
    ops: Vec<Vec<u8>>,
}

fn encode<H: HashRetention>(
    op_set: &OpSet,
    graph: &ChangeGraph<H>,
    parts: Parts<'_, '_, H>,
    hash: &dyn Fn(NodeIdx) -> ChangeHash,
    signatures: Vec<(ChangeHash, Signature)>,
    deflate: bool,
) -> Vec<u8> {
    let Parts {
        members,
        actors,
        changes,
        rows,
        ops,
    } = parts;
    assert!(members.len() > 0, "a bundle needs a head");
    let mut signatures: HashMap<ChangeHash, Signature> = signatures.into_iter().collect();
    let mut named: Vec<_> = members
        .named(signatures.is_empty())
        .into_iter()
        .map(|(i, n)| (i, hash(n)))
        .collect();
    if !signatures.is_empty() {
        for (i, n) in members.order().iter().enumerate() {
            let kept = graph.index_to_hash(n.0 as usize);
            named.extend(kept.filter(|h| signatures.contains_key(h)).map(|h| (i, h)));
        }
    }
    named.sort_unstable_by_key(|(i, h)| (!signatures.contains_key(h), *i));
    named.dedup();

    let mut data = Vec::new();
    leb128::write::unsigned(&mut data, actors.table.len() as u64).unwrap();
    for actor in &actors.table {
        length_prefixed_bytes(&op_set.actors[*actor], &mut data);
    }
    leb128::write::unsigned(&mut data, named.len() as u64).unwrap();
    wire::put_deltas(named.iter().map(|(i, _)| *i as i64), &mut data);
    for (_, hash) in &named {
        data.extend_from_slice(hash.as_bytes());
    }
    let changes = changes.finish(&actors);
    let changes = wire::write_section(&wire::CHANGE_COLS, members.len(), &changes);
    wire::encode_section(members.len(), &changes, deflate, &mut data);
    let ops = wire::write_section(&wire::OP_COLS, rows, &ops);
    wire::encode_section(rows, &ops, deflate, &mut data);
    let external = members.external();
    if !external.is_empty() {
        put_external(op_set, graph, external, &actors.table, hash, &mut data);
    } else if !signatures.is_empty() {
        leb128::write::unsigned(&mut data, 0).unwrap();
    }
    for (_, hash) in &named {
        if let Some(signature) = signatures.remove(hash) {
            encode_signature(&signature, &mut data);
        }
    }
    assert!(
        signatures.is_empty(),
        "a signed change is not in the bundle"
    );

    let header = Header::new(ChunkType::BundleNext, &data);
    let mut out = Vec::with_capacity(header.len() + data.len());
    header.write(&mut out);
    out.extend(data);
    out
}

/// `table` holds the document's index of each of the bundle's actors.
fn put_external<H: HashRetention>(
    op_set: &OpSet,
    graph: &ChangeGraph<H>,
    external: &[NodeIdx],
    table: &[usize],
    hash: &dyn Fn(NodeIdx) -> ChangeHash,
    data: &mut Vec<u8>,
) {
    let ids: Vec<_> = external.iter().map(|n| graph.actor_seq(*n)).collect();
    let mut missing: Vec<_> = ids.iter().map(|(actor, _)| *actor).collect();
    missing.retain(|actor| table.binary_search(actor).is_err());
    missing.sort_unstable();
    missing.dedup();
    let index = |actor: &usize| match table.binary_search(actor) {
        Ok(i) => i as u64,
        Err(_) => (table.len() + missing.binary_search(actor).unwrap()) as u64,
    };

    leb128::write::unsigned(data, external.len() as u64).unwrap();
    leb128::write::unsigned(data, missing.len() as u64).unwrap();
    for actor in &missing {
        length_prefixed_bytes(&op_set.actors[*actor], data);
    }
    wire::put_uints(ids.iter().map(|(actor, _)| index(actor)), data);
    wire::put_deltas(ids.iter().map(|(_, seq)| *seq as i64), data);
    for n in external {
        data.extend_from_slice(hash(*n).as_bytes());
    }
}
