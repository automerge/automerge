//! Loading a document ran hexane's streaming decoders over its change
//! columns without checking them first, and those decoders panic (or loop
//! forever) on malformed bytes. These tests replace one change column of a
//! valid document with malformed bytes, fix up the checksum, and expect an
//! error.

use crate::transaction::Transactable;
use crate::{AutoCommit, Automerge, ScalarValue, ROOT};
use proptest::prelude::*;
use sha2::{Digest, Sha256};

/// Read the unsigned LEB128 number at `*pos` in `b`, and move `pos` past
/// it.
fn uleb(b: &[u8], pos: &mut usize) -> u64 {
    let (mut v, mut shift) = (0u64, 0);
    loop {
        let byte = b[*pos];
        *pos += 1;
        v |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return v;
        }
        shift += 7;
    }
}

/// Append `v` to `out` as an unsigned LEB128 number.
fn write_uleb(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

/// Move `pos` past a list at `*pos` in `b`: a count, then that many
/// items, each skipped by `item`.
fn skip_list(b: &[u8], pos: &mut usize, item: impl Fn(&[u8], &mut usize)) {
    for _ in 0..uleb(b, pos) {
        item(b, pos);
    }
}

/// Move `pos` past a change hash, 32 bytes: an `item` for [`skip_list`].
fn skip_hash(_: &[u8], pos: &mut usize) {
    *pos += 32;
}

/// Move `pos` past an actor ID, its length and then its bytes: an `item`
/// for [`skip_list`].
fn skip_actor(b: &[u8], pos: &mut usize) {
    let len = uleb(b, pos) as usize;
    *pos += len;
}

/// Read the column metadata at `*pos` in `b`, a count and then (spec,
/// data length) pairs, and move `pos` past it.
fn columns(b: &[u8], pos: &mut usize) -> Vec<(u64, usize)> {
    let n = uleb(b, pos);
    (0..n)
        .map(|_| (uleb(b, pos), uleb(b, pos) as usize))
        .collect()
}

/// Append column metadata `cols`, as [`columns`] reads it.
fn write_columns(out: &mut Vec<u8>, cols: &[(u64, usize)]) {
    write_uleb(out, cols.len() as u64);
    for &(spec, len) in cols {
        write_uleb(out, spec);
        write_uleb(out, len as u64);
    }
}

/// The column data `data`, laid out by `cols`, with the data of column
/// `spec` replaced by `new` of it, and whether `cols` has that column.
/// Its length in `cols` becomes the new data's.
fn split(
    data: &[u8],
    cols: &mut [(u64, usize)],
    spec: u64,
    new: &dyn Fn(&[u8]) -> Vec<u8>,
) -> (Vec<u8>, bool) {
    let (mut out, mut found, mut at) = (vec![], false, 0);
    for (s, len) in cols.iter_mut() {
        let old = &data[at..at + *len];
        at += *len;
        if *s == spec {
            let new = new(old);
            *len = new.len();
            out.extend(new);
            found = true;
        } else {
            out.extend_from_slice(old);
        }
    }
    assert_eq!(at, data.len());
    (out, found)
}

/// `chunk` (a document, uncompressed), with the data of its change
/// column (`ops == false`) or op column (`ops == true`) `spec` replaced
/// by `new` of it, and its checksum fixed up. Panics if `chunk` has no
/// such column.
fn replace_column(chunk: &[u8], ops: bool, spec: u64, new: &dyn Fn(&[u8]) -> Vec<u8>) -> Vec<u8> {
    let chunk_type = chunk[8];
    let mut pos = 9;
    let len = uleb(chunk, &mut pos) as usize;
    let body = &chunk[pos..pos + len];
    assert_eq!(pos + len, chunk.len(), "one chunk");
    let mut p = 0;
    let mut out = vec![];
    let found = match chunk_type {
        // document: actors, heads, change meta, op meta, change data, op data, rest
        0 => {
            skip_list(body, &mut p, skip_actor);
            skip_list(body, &mut p, skip_hash);
            out.extend_from_slice(&body[..p]);
            let mut ch = columns(body, &mut p);
            let mut op = columns(body, &mut p);
            let ch_len: usize = ch.iter().map(|c| c.1).sum();
            let op_len: usize = op.iter().map(|c| c.1).sum();
            let ch_data = &body[p..p + ch_len];
            let op_data = &body[p + ch_len..p + ch_len + op_len];
            let rest = &body[p + ch_len + op_len..];
            let (ch_data, f1) = split(ch_data, &mut ch, if ops { u64::MAX } else { spec }, new);
            let (op_data, f2) = split(op_data, &mut op, if ops { spec } else { u64::MAX }, new);
            write_columns(&mut out, &ch);
            write_columns(&mut out, &op);
            out.extend(ch_data);
            out.extend(op_data);
            out.extend_from_slice(rest);
            f1 || f2
        }
        t => panic!("chunk type {t}"),
    };
    assert!(found, "no column {spec:#x}");
    let mut header = vec![chunk_type];
    write_uleb(&mut header, out.len() as u64);
    let mut hasher = Sha256::new();
    hasher.update(&header);
    hasher.update(&out);
    let hash = hasher.finalize();
    let mut chunk = chunk[..4].to_vec();
    chunk.extend_from_slice(&hash[..4]);
    chunk.extend(header);
    chunk.extend(out);
    chunk
}

/// A document of `commits`, each of a counter and map puts at keys `k0`
/// to `k2`.
fn doc(commits: &[Vec<(u8, ScalarValue)>]) -> AutoCommit {
    let mut doc = AutoCommit::new();
    for (i, puts) in commits.iter().enumerate() {
        // a new value each time, so every commit is a change
        doc.put(ROOT, "n", i as i64).unwrap();
        for (key, value) in puts {
            doc.put(ROOT, format!("k{key}"), value.clone()).unwrap();
        }
        doc.commit();
    }
    doc
}

/// Two to four commits of one to three puts, so that every column below
/// has data (the second commit has deps).
fn commits() -> impl Strategy<Value = Vec<Vec<(u8, ScalarValue)>>> {
    let value = prop_oneof![
        any::<i64>().prop_map(ScalarValue::Int),
        "[a-z]{0,4}".prop_map(ScalarValue::from),
    ];
    prop::collection::vec(prop::collection::vec((0u8..3, value), 1..4), 2..5)
}

/// The smallest malformed encodings: a run with no value, a count cut off
/// by the end, a literal header with no values, or with too few.
const MALFORMED: &[&[u8]] = &[&[0x05], &[0x02, 0xff], &[0x7f], &[0x7e, 0x05]];

/// Document change columns: actor, seq, max_op, deps count, deps.
const DOC_CHANGE_COLUMNS: [u64; 5] = [0x01, 0x03, 0x13, 0x40, 0x43];

proptest! {
    /// For any document, rewriting a column with its own bytes changes
    /// nothing, and the document loads.
    #[test]
    fn the_unchanged_chunks_load(commits in commits()) {
        let mut d = doc(&commits);
        let saved = d.save_nocompress();
        let same = |old: &[u8]| old.to_vec();
        for spec in DOC_CHANGE_COLUMNS {
            prop_assert_eq!(&replace_column(&saved, false, spec, &same), &saved);
        }
        let loaded = Automerge::load(&saved).unwrap();
        prop_assert_eq!(loaded.get_heads(), d.get_heads());
    }

    /// For any document, replacing one change column with malformed bytes
    /// makes loading it an error.
    #[test]
    fn malformed_columns_are_an_error(
        commits in commits(),
        bad in prop::sample::select(MALFORMED),
        which in any::<prop::sample::Index>(),
    ) {
        let mut d = doc(&commits);
        let saved = d.save_nocompress();
        let spec = *which.get(&DOC_CHANGE_COLUMNS);
        let bytes = replace_column(&saved, false, spec, &|_| bad.to_vec());
        prop_assert!(Automerge::load(&bytes).is_err(), "change column {:#x} = {:x?}", spec, bad);
    }
}
