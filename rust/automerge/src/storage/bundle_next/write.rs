use crate::hash_retention::HashRetention;
use std::collections::HashMap;

use crate::change_graph::ChangeGraph;
use crate::clock::{Clock, SeqClock};
use crate::op_set2::change::length_prefixed_bytes;
use crate::op_set2::OpSet;
use crate::signature::Signature;
use crate::storage::signatures::encode_signature;
use crate::storage::{ChunkType, Header};
use crate::ChangeHash;

use super::ops::{OpWriter, UsedActors};
use super::wire;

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
pub(crate) fn encode_history<H: HashRetention>(
    op_set: &OpSet,
    graph: &ChangeGraph<H>,
    clock: &SeqClock,
    signatures: Vec<(ChangeHash, Signature)>,
    deflate: bool,
) -> Vec<u8> {
    let members = graph.members(graph.nodes_within(clock));
    assert!(members.len() > 0, "a bundle needs a head");
    let mut actors = UsedActors::new(op_set.actors.len());
    let changes = members.write_changes(&mut actors);
    let is_whole = members.len() == graph.len() && actors.is_every();
    let (rows, actors, ops) = match is_whole {
        true => (op_set.len(), actors.number(), op_set.save_as_bundle()),
        false => {
            let covered = graph.clock_from_seq_clock(clock);
            let ops = write_ops(op_set, &covered, &mut actors);
            let actors = actors.number();
            let rows = ops.rows;
            let ops = ops.finish(&actors);
            (rows, actors, ops)
        }
    };

    let mut signatures: HashMap<ChangeHash, Signature> = signatures.into_iter().collect();
    let mut named: Vec<_> = members
        .named(signatures.is_empty())
        .into_iter()
        .map(|(i, n)| (i, graph.hash(n)))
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
    let changes = wire::write_section(&wire::CHANGE_COLS, members.len(), &changes.finish(&actors));
    wire::encode_section(members.len(), &changes, deflate, &mut data);
    let ops = wire::write_section(&wire::OP_COLS, rows, &ops);
    wire::encode_section(rows, &ops, deflate, &mut data);
    if !signatures.is_empty() {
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

fn write_ops<'a>(op_set: &'a OpSet, covered: &Clock, actors: &mut UsedActors) -> OpWriter<'a> {
    let mut ops = OpWriter::default();
    let mut succ = Vec::new();
    for op in op_set.iter().filter(|op| covered.covers(&op.id)) {
        succ.clear();
        succ.extend(op.succ().filter(|id| covered.covers(id)));
        ops.add(op, &succ, actors);
    }
    ops
}
