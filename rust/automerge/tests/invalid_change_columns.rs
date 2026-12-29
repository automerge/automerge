//! Tests around applying changes whose operation columns we can't store (see
//! <https://github.com/automerge/automerge/issues/1844>).
//!
//! The hash of a change covers all of its columns, but a document stores only
//! the columns it knows, and each of them once. Accepting any other column
//! would produce a document which saves, but which fails to load again with
//! "mismatching heads".

use automerge::{transaction::Transactable, Automerge, Change, ReadDoc, ROOT};
use sha2::{Digest, Sha256};

/// Everything in the body of a change which sets `x` to `true`, up to and
/// including the length of the message: no dependencies, the actor `aa`,
/// sequence number 1, start op 1, time 0 and no message, then no other actors.
const CHANGE_META: &[u8] = &[0, 1, 0xaa, 1, 1, 0, 0, 0];

/// The operation columns of that change, as (specification, data)
const CHANGE_OPS: &[(u8, &[u8])] = &[
    (0x15, &[0x7f, 1, b'x']), // key: "x"
    (0x34, &[1]),             // insert: false
    (0x42, &[0x7f, 1]),       // action: put
    (0x56, &[0x7f, 2]),       // value metadata: true
    (0x70, &[0x7f, 0]),       // predecessors: none
];

/// Encode a change with the given operation columns, and a valid checksum
fn encode_change(columns: &[(u8, &[u8])]) -> Vec<u8> {
    let mut body = CHANGE_META.to_vec();
    body.push(columns.len() as u8);
    for (spec, data) in columns {
        leb128::write::unsigned(&mut body, *spec as u64).unwrap();
        body.push(data.len() as u8);
    }
    for (_, data) in columns {
        body.extend_from_slice(data);
    }

    let mut chunk = vec![1, body.len() as u8]; // 1 is the type of a change chunk
    chunk.extend(body);
    let mut result = vec![0x85, 0x6f, 0x4a, 0x83];
    result.extend_from_slice(&Sha256::digest(&chunk)[..4]);
    result.extend(chunk);
    result
}

fn doc() -> Automerge {
    let mut doc = Automerge::new();
    let mut tx = doc.transaction();
    tx.put(ROOT, "mine", "important").unwrap();
    tx.commit();
    doc
}

/// Assert that `bytes` is rejected with an error containing `expected`, and
/// that `load_incremental`, which skips what it can't parse, doesn't apply it
fn assert_rejected(bytes: &[u8], expected: &str) {
    let err = Change::from_bytes(bytes.to_vec()).unwrap_err();
    assert!(
        err.to_string().contains(expected),
        "expected '{}' error, got: {}",
        expected,
        err
    );

    let mut doc = doc();
    let heads = doc.get_heads();
    doc.load_incremental(bytes).unwrap();
    assert_eq!(doc.get_heads(), heads);
    Automerge::load(&doc.save()).unwrap();
}

#[test]
fn change_with_known_columns_is_accepted() {
    // Check that `encode_change` works, so that the tests below fail only for
    // the reason they mean to
    let change = Change::from_bytes(encode_change(CHANGE_OPS)).unwrap();
    let mut doc = doc();
    doc.apply_changes([change]).unwrap();
    let loaded = Automerge::load(&doc.save()).unwrap();
    assert_eq!(
        loaded.get(ROOT, "x").unwrap().unwrap().0.as_bool(),
        Some(true)
    );
}

#[test]
fn change_with_unknown_column_is_rejected() {
    let mut columns = CHANGE_OPS.to_vec();
    columns.push((0xb2, &[0x7f, 5])); // column ID 11, an integer
    assert_rejected(&encode_change(&columns), "unknown column");
}

#[test]
fn change_with_empty_unknown_column_is_rejected() {
    // The specification of an empty column is part of the hash too
    let mut columns = CHANGE_OPS.to_vec();
    columns.push((0xb2, &[]));
    assert_rejected(&encode_change(&columns), "unknown column");
}

#[test]
fn change_with_known_column_id_of_wrong_type_is_rejected() {
    let mut columns = CHANGE_OPS.to_vec();
    columns.insert(3, (0x44, &[1])); // the ID of the action column, but a boolean
    assert_rejected(&encode_change(&columns), "unknown column");
}

#[test]
fn change_with_duplicate_column_is_rejected() {
    let mut columns = CHANGE_OPS.to_vec();
    columns.insert(2, CHANGE_OPS[2]);
    assert_rejected(&encode_change(&columns), "duplicate column");
}

#[test]
fn change_with_duplicate_group_or_value_column_is_rejected() {
    for index in [3, 4] {
        let mut columns = CHANGE_OPS.to_vec();
        columns.insert(index, CHANGE_OPS[index]);
        assert_rejected(&encode_change(&columns), "duplicate column");
    }
}
