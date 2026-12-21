//! Loading a document or a bundle ran hexane's streaming decoders over
//! some of its columns without checking them first, and those decoders
//! panic (or loop forever) on malformed bytes. These tests replace one
//! column of a valid chunk with malformed bytes, fix up the checksum, and
//! expect an error. A bundle's columns are found by their place in its
//! fixed column layout.

use crate::marks::{ExpandMark, Mark};
use crate::storage::bundle::replace_bundle_column;
use crate::transaction::CommitOptions;
use crate::transaction::Transactable;
use crate::{AutoCommit, Automerge, Bundle, ObjType, ScalarValue, ROOT};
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
/// `spec` replaced by `new` of it, and whether `cols` had that column.
/// Without it, the column is added to `cols` in spec order, holding
/// `new(&[])`. Its length in `cols` becomes the new data's.
fn split(
    data: &[u8],
    cols: &mut Vec<(u64, usize)>,
    spec: u64,
    new: &dyn Fn(&[u8]) -> Vec<u8>,
) -> (Vec<u8>, bool) {
    let had = cols.iter().any(|&(s, _)| s == spec);
    if !had {
        cols.insert(cols.partition_point(|&(s, _)| s < spec), (spec, 0));
    }
    let (mut out, mut at) = (vec![], 0);
    for (s, len) in cols.iter_mut() {
        let old = &data[at..at + *len];
        at += *len;
        if *s == spec {
            let new = new(old);
            *len = new.len();
            out.extend(new);
        } else {
            out.extend_from_slice(old);
        }
    }
    assert_eq!(at, data.len());
    (out, had)
}

/// `chunk` (a document or a bundle, uncompressed), with the data of its
/// change column (`ops == false`) or op column (`ops == true`) `spec`
/// replaced by `new` of it, and its checksum fixed up. Panics if `chunk`
/// has no such column.
fn replace_column(chunk: &[u8], ops: bool, spec: u64, new: &dyn Fn(&[u8]) -> Vec<u8>) -> Vec<u8> {
    let (chunk, had) = put_column(chunk, ops, spec, new);
    assert!(had, "no column {spec:#x}");
    chunk
}

/// [`replace_column`], but adding the column, holding `new(&[])`, if
/// `chunk` has none; and whether it had one.
fn put_column(
    chunk: &[u8],
    ops: bool,
    spec: u64,
    new: &dyn Fn(&[u8]) -> Vec<u8>,
) -> (Vec<u8>, bool) {
    let chunk_type = chunk[8];
    let mut pos = 9;
    let len = uleb(chunk, &mut pos) as usize;
    let body = &chunk[pos..pos + len];
    assert_eq!(pos + len, chunk.len(), "one chunk");
    let mut p = 0;
    let mut out = vec![];
    let had = match chunk_type {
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
            let (ch_data, op_data, had) = if ops {
                let (op_data, had) = split(op_data, &mut op, spec, new);
                (ch_data.to_vec(), op_data, had)
            } else {
                let (ch_data, had) = split(ch_data, &mut ch, spec, new);
                (ch_data, op_data.to_vec(), had)
            };
            write_columns(&mut out, &ch);
            write_columns(&mut out, &op);
            out.extend(ch_data);
            out.extend(op_data);
            out.extend_from_slice(rest);
            had
        }
        // bundle: deps, actors, change meta, change data, op meta, op data, rest
        3 => {
            skip_list(body, &mut p, skip_hash);
            skip_list(body, &mut p, skip_actor);
            out.extend_from_slice(&body[..p]);
            let mut ch = columns(body, &mut p);
            let ch_len: usize = ch.iter().map(|c| c.1).sum();
            let ch_data = &body[p..p + ch_len];
            p += ch_len;
            let mut op = columns(body, &mut p);
            let op_len: usize = op.iter().map(|c| c.1).sum();
            let op_data = &body[p..p + op_len];
            let rest = &body[p + op_len..];
            let (ch_data, op_data, had) = if ops {
                let (op_data, had) = split(op_data, &mut op, spec, new);
                (ch_data.to_vec(), op_data, had)
            } else {
                let (ch_data, had) = split(ch_data, &mut ch, spec, new);
                (ch_data, op_data.to_vec(), had)
            };
            write_columns(&mut out, &ch);
            out.extend(ch_data);
            write_columns(&mut out, &op);
            out.extend(op_data);
            out.extend_from_slice(rest);
            had
        }
        t => panic!("chunk type {t}"),
    };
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
    (chunk, had)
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
/// The most columns a bundle section's layout has.
const LAYOUT_COLUMNS: usize = 20;

/// The bundle a `next` document saves `doc` as.
fn bundle_of(doc: &mut AutoCommit) -> Vec<u8> {
    let mut next = crate::next::AutoCommit::load(&doc.save()).unwrap();
    let bundle = next.save_nocompress();
    assert_eq!(bundle[8], u8::from(crate::storage::ChunkType::Bundle));
    bundle
}

/// Parse `bytes` as a bundle and decode its changes and ops.
fn read_bundle(bytes: &[u8]) -> Result<Vec<crate::Change>, String> {
    let b = Bundle::try_from(bytes).map_err(|e| e.to_string())?;
    b.iter_changes().map_err(|e| e.to_string())?.for_each(drop);
    b.to_changes().map_err(|e| e.to_string())
}

/// A bundle with data in every change and op column: two commits by two
/// actors, with messages and times, the second depending on the first.
/// Their ops make nested objects, insert into a list and text, update and
/// delete earlier ops, increment a counter, and mark text.
fn bundle_of_every_column() -> Vec<u8> {
    let mut d = AutoCommit::new();
    d.put(ROOT, "n", ScalarValue::counter(0)).unwrap();
    let list = d.put_object(ROOT, "list", ObjType::List).unwrap();
    d.insert(&list, 0, "a").unwrap();
    d.insert(&list, 1, "b").unwrap();
    let text = d.put_object(ROOT, "text", ObjType::Text).unwrap();
    d.splice_text(&text, 0, 0, "hello").unwrap();
    d.commit_with(CommitOptions::default().with_message("one").with_time(1));
    let mut d = d.fork();
    d.put(ROOT, "k", "v").unwrap();
    d.put(ROOT, "k", "w").unwrap();
    d.delete(&list, 0).unwrap();
    d.increment(ROOT, "n", 1).unwrap();
    let bold = Mark::new("bold".to_string(), true, 0, 3);
    d.mark(&text, bold, ExpandMark::Both).unwrap();
    d.commit_with(CommitOptions::default().with_message("two").with_time(2));
    bundle_of(&mut d)
}

/// Bytes malformed in every column encoding, bools' included: a number cut
/// off by the end. (Some of [`MALFORMED`] are runs of `false`.)
const MALFORMED_IN_EVERY_ENCODING: &[&[u8]] = &[&[0x80], &[0x02, 0xff]];

/// The layout positions of the columns `bundle`'s change (`ops == false`)
/// or op section holds, with whether each is a bool column, leaving out the
/// raw value column: it is sliced by the value metadata, not decoded.
fn decoded_columns(bundle: &[u8], ops: bool) -> Vec<(usize, bool)> {
    (0..LAYOUT_COLUMNS)
        .filter_map(|at| {
            let (_, col) = replace_bundle_column(bundle, ops, at, &|old| old.to_vec())?;
            (!col.is_raw()).then_some((at, col.is_bool()))
        })
        .collect()
}

/// Malformed bytes in any column a bundle's change or op section holds
/// make reading it an error or a different bundle, never a panic. The
/// columns are back to back with no lengths, so bytes cut off in one can
/// run on into the next; in a section's last column they cannot, and bytes
/// malformed in every encoding are an error.
#[test]
fn every_decoded_bundle_column_is_checked() {
    let bundle = bundle_of_every_column();
    let (mut panics, mut accepted) = (vec![], vec![]);
    for ops in [false, true] {
        let columns = decoded_columns(&bundle, ops);
        let last = columns.last().unwrap().0;
        for (at, _) in columns {
            for bad in MALFORMED.iter().chain(MALFORMED_IN_EVERY_ENCODING) {
                let (bytes, _) =
                    replace_bundle_column(&bundle, ops, at, &|_| bad.to_vec()).unwrap();
                let section = if ops { "op" } else { "change" };
                let case = format!("{section} column {at} = {bad:x?}");
                match std::panic::catch_unwind(|| read_bundle(&bytes)) {
                    Err(_) => panics.push(case),
                    Ok(Ok(_)) if at == last && MALFORMED_IN_EVERY_ENCODING.contains(bad) => {
                        accepted.push(case)
                    }
                    Ok(_) => {}
                }
            }
        }
    }
    assert!(panics.is_empty(), "reading panicked on {panics:#?}");
    assert!(accepted.is_empty(), "reading accepted {accepted:#?}");
}

proptest! {
    /// For any document, rewriting a column with its own bytes changes
    /// nothing, and the document and its bundle load.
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
        let bundle = bundle_of(&mut d);
        let changes = read_bundle(&bundle).unwrap();
        for ops in [false, true] {
            for at in 0..LAYOUT_COLUMNS {
                if let Some((bytes, _)) = replace_bundle_column(&bundle, ops, at, &same) {
                    prop_assert_eq!(&read_bundle(&bytes).unwrap(), &changes);
                }
            }
        }
    }

    /// For any document, replacing one change column with malformed bytes
    /// makes loading it an error, and so does replacing one of its
    /// bundle's change or op columns.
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

        let bundle = bundle_of(&mut d);
        for ops in [false, true] {
            let columns = decoded_columns(&bundle, ops);
            let (at, is_bool) = *which.get(&columns);
            let last = columns.last().unwrap().0;
            let (bytes, _) = replace_bundle_column(&bundle, ops, at, &|_| bad.to_vec()).unwrap();
            let read = std::panic::catch_unwind(|| read_bundle(&bytes));
            let section = if ops { "op" } else { "change" };
            prop_assert!(read.is_ok(), "bundle {} column {} = {:x?} panicked", section, at, bad);
            if at == last && !is_bool {
                prop_assert!(
                    Bundle::try_from(&bytes[..]).is_err(),
                    "bundle {} column {} = {:x?}",
                    section,
                    at,
                    bad
                );
            }
        }
    }
}
