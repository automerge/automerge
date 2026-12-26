#![allow(clippy::single_range_in_vec_init)]

use crate::column::{Slab, DEFAULT_MAX_SEG};
use crate::rle::{compute_rle_tail, rle_validate_encoding, RleDecoder, RleEncoding, RleTail};
use crate::{Column, ColumnValueRef, DeltaColumn, LoadOpts, PrefixColumn};
use proptest::prelude::*;

// ── Helpers ─────────────────────────────────────────────────────────────────

/// Build a column by appending values left-to-right.
fn v1_build(values: &[u64]) -> Column<u64> {
    let mut col = Column::<u64>::new();
    for (i, &v) in values.iter().enumerate() {
        col.insert(i, v);
    }
    col
}

/// Helper trait to bridge comparison between `T::Get<'a>` and `T`.
trait GetEq<T> {
    fn get_eq(&self, other: &T) -> bool;
}

// For types where Get = Self (u64, i64, bool, Option<u64>, Option<i64>).
impl GetEq<u64> for u64 {
    fn get_eq(&self, other: &u64) -> bool {
        self == other
    }
}
impl GetEq<Option<u64>> for Option<u64> {
    fn get_eq(&self, other: &Option<u64>) -> bool {
        self == other
    }
}
impl GetEq<i64> for i64 {
    fn get_eq(&self, other: &i64) -> bool {
        self == other
    }
}
impl GetEq<Option<i64>> for Option<i64> {
    fn get_eq(&self, other: &Option<i64>) -> bool {
        self == other
    }
}
impl GetEq<bool> for bool {
    fn get_eq(&self, other: &bool) -> bool {
        self == other
    }
}
// For ref types.
impl GetEq<String> for &str {
    fn get_eq(&self, other: &String) -> bool {
        *self == other.as_str()
    }
}
impl GetEq<Option<String>> for Option<&str> {
    fn get_eq(&self, other: &Option<String>) -> bool {
        match (self, other) {
            (Some(a), Some(b)) => *a == b.as_str(),
            (None, None) => true,
            _ => false,
        }
    }
}
impl GetEq<Vec<u8>> for &[u8] {
    fn get_eq(&self, other: &Vec<u8>) -> bool {
        *self == other.as_slice()
    }
}
impl GetEq<Option<Vec<u8>>> for Option<&[u8]> {
    fn get_eq(&self, other: &Option<Vec<u8>>) -> bool {
        match (self, other) {
            (Some(a), Some(b)) => *a == b.as_slice(),
            (None, None) => true,
            _ => false,
        }
    }
}

/// Assert column contents match `expected`, and encoding is canonical.
fn assert_col<T>(col: &Column<T>, expected: &[T])
where
    T: ColumnValueRef + std::fmt::Debug,
    for<'a> T::Get<'a>: GetEq<T> + std::fmt::Debug,
{
    assert_eq!(col.len(), expected.len(), "length mismatch");
    for (i, v) in expected.iter().enumerate() {
        match col.get(i) {
            Some(g) => assert!(g.get_eq(v), "mismatch at {i}: got {g:?}, expected {v:?}"),
            None => panic!("mismatch at {i}: got None, expected {v:?}"),
        }
    }
    col.validate_encoding().unwrap();
}

/// Build a nullable column from (value, index) pairs, assert at end.
fn build_and_check(steps: &[(Option<u64>, usize)]) {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror: Vec<Option<u64>> = vec![];
    for &(v, idx) in steps {
        col.insert(idx, v);
        mirror.insert(idx, v);
    }
    assert_col(&col, &mirror);
}

// ── Basic construction ──────────────────────────────────────────────────────

#[test]
fn build_sequential_values() {
    let vals = [1u64, 2, 3, 4, 5];
    assert_col(&v1_build(&vals), &vals);
}

#[test]
fn build_with_repeats() {
    let vals = [1u64, 2, 3, 3, 3, 4, 5];
    assert_col(&v1_build(&vals), &vals);
}

#[test]
fn build_all_same() {
    let vals = [7u64; 10];
    assert_col(&v1_build(&vals), &vals);
}

// ── get ──────────────────────────────────────────────────────────────────────

#[test]
fn get_in_bounds() {
    let col = v1_build(&[10, 20, 30]);
    assert_eq!(col.get(0), Some(10));
    assert_eq!(col.get(1), Some(20));
    assert_eq!(col.get(2), Some(30));
}

#[test]
fn get_out_of_bounds() {
    let col = v1_build(&[10, 20]);
    assert_eq!(col.get(2), None);
    assert_eq!(col.get(100), None);
}

// ── insert ──────────────────────────────────────────────────────────────────

#[test]
fn insert_at_beginning() {
    let mut col = v1_build(&[2, 3]);
    col.insert(0, 1);
    assert_col(&col, &[1, 2, 3]);
}

#[test]
fn insert_at_end() {
    let mut col = v1_build(&[1, 2]);
    col.insert(2, 3);
    assert_col(&col, &[1, 2, 3]);
}

#[test]
fn insert_in_middle() {
    let mut col = v1_build(&[1, 3]);
    col.insert(1, 2);
    assert_col(&col, &[1, 2, 3]);
}

// ── remove ──────────────────────────────────────────────────────────────────

#[test]
fn remove_first() {
    let mut col = v1_build(&[1, 2, 3]);
    col.remove(0);
    assert_col(&col, &[2, 3]);
}

#[test]
fn remove_last() {
    let mut col = v1_build(&[1, 2, 3]);
    col.remove(2);
    assert_col(&col, &[1, 2]);
}

#[test]
fn remove_middle() {
    let mut col = v1_build(&[1, 2, 3]);
    col.remove(1);
    assert_col(&col, &[1, 3]);
}

// ── Nullable columns ────────────────────────────────────────────────────────

#[test]
fn nullable_basic() {
    let mut col = Column::<Option<u64>>::new();
    col.insert(0, Some(1));
    col.insert(1, None);
    col.insert(2, Some(2));
    assert_col(&col, &[Some(1), None, Some(2)]);
}

#[test]
fn nullable_all_null() {
    let mut col = Column::<Option<u64>>::new();
    for i in 0..5 {
        col.insert(i, None);
    }
    assert_col(&col, &[None, None, None, None, None]);
}

// ── Boolean columns ─────────────────────────────────────────────────────────

#[test]
fn bool_basic() {
    let mut col = Column::<bool>::new();
    col.insert(0, true);
    col.insert(1, false);
    col.insert(2, true);
    assert_col(&col, &[true, false, true]);
}

#[test]
fn bool_all_same() {
    let mut col = Column::<bool>::new();
    for i in 0..10 {
        col.insert(i, true);
    }
    assert_col(&col, &[true; 10]);
}

// ── String columns ──────────────────────────────────────────────────────────

#[test]
fn string_basic() {
    let mut col = Column::<String>::new();
    col.insert(0, "hello".to_string());
    col.insert(1, "world".to_string());
    assert_col(&col, &["hello".to_string(), "world".to_string()]);
}

/// A literal run of one value (header -1) whose length header is `len`,
/// followed by `payload`.
fn one_literal(len: u64, payload: &[u8]) -> Vec<u8> {
    use crate::codec::Codec;
    let mut data = Vec::new();
    data.extend_from_slice(&crate::Leb128::encode_signed(-1));
    data.extend_from_slice(&crate::Leb128::encode_unsigned(len));
    data.extend_from_slice(payload);
    data
}

proptest! {
    /// A string's or byte string's length is a `u64` on the wire. Where
    /// `usize` is narrower (wasm32), a length past `usize::MAX` can't be
    /// the length of anything in the data, so loading must reject it, as
    /// it rejects any length past the data's end, rather than truncate it:
    /// truncated, `n + k * 2^32` reads as `n`, a second encoding of the
    /// value loads as that value, and the encoding is no longer canonical.
    #[test]
    fn a_length_past_usize_is_rejected(
        s in "[a-z]{0,16}",
        k in 1u64..=u32::MAX as u64,
    ) {
        let payload = s.as_bytes();
        let canonical = one_literal(payload.len() as u64, payload);
        let col = Column::<String>::load(&canonical).unwrap();
        prop_assert_eq!(col.iter().collect::<Vec<_>>(), vec![s.as_str()]);
        let col = Column::<Vec<u8>>::load(&canonical).unwrap();
        prop_assert_eq!(col.iter().collect::<Vec<_>>(), vec![payload]);

        let long = one_literal(payload.len() as u64 + (k << 32), payload);
        prop_assert!(Column::<String>::load(&long).is_err());
        prop_assert!(Column::<Option<String>>::load(&long).is_err());
        prop_assert!(Column::<Vec<u8>>::load(&long).is_err());
        prop_assert!(Column::<Option<Vec<u8>>>::load(&long).is_err());
    }
}

// ── Multi-slab operations ───────────────────────────────────────────────────

#[test]
fn slab_splitting() {
    let mut col = Column::<u64>::with_max_segments(4);
    for i in 0..20 {
        col.insert(i, i as u64);
    }
    assert!(col.slab_count() > 1, "should split into multiple slabs");
    let expected: Vec<u64> = (0..20).collect();
    assert_col(&col, &expected);
}

#[test]
fn slab_merging_after_removes() {
    let mut col = Column::<u64>::with_max_segments(4);
    let mut expected: Vec<u64> = vec![];
    for i in 0..20 {
        col.insert(i, i as u64);
        expected.push(i as u64);
    }
    for _ in 0..15 {
        col.remove(0);
        expected.remove(0);
    }
    assert_col(&col, &expected);
}

// ── save/load ───────────────────────────────────────────────────────────────

#[test]
fn save_empty() {
    let col = Column::<u64>::new();
    assert!(col.save().is_empty());
}

#[test]
fn save_single_slab() {
    let col = v1_build(&[1, 2, 3]);
    let bytes = col.save();
    assert!(!bytes.is_empty());
}

// ── Op-based test infrastructure ────────────────────────────────────────────

enum Op<T> {
    Insert(T),
    Delete,
}

fn apply_ops<T>(ops: &[Op<T>], positions: &[usize], col: &mut Column<T>, mirror: &mut Vec<T>)
where
    T: ColumnValueRef + Clone + std::fmt::Debug,
    for<'a> T::Get<'a>: GetEq<T> + std::fmt::Debug,
{
    for (op, &raw_pos) in ops.iter().zip(positions.iter()) {
        match op {
            Op::Insert(v) => {
                let idx = if mirror.is_empty() {
                    0
                } else {
                    raw_pos % (mirror.len() + 1)
                };
                col.insert(idx, v.clone());
                mirror.insert(idx, v.clone());
            }
            Op::Delete => {
                if mirror.is_empty() {
                    continue;
                }
                let idx = raw_pos % mirror.len();
                col.remove(idx);
                mirror.remove(idx);
            }
        }
    }
}

// ── AsColumnRef (borrowed insert/splice) ────────────────────────────────

#[test]
fn insert_str_into_string_column() {
    let mut col = Column::<String>::new();
    col.insert(0, "hello");
    col.insert(1, "world");
    assert_eq!(col.get(0), Some("hello"));
    assert_eq!(col.get(1), Some("world"));
    // Owned still works.
    col.insert(2, String::from("owned"));
    assert_eq!(col.get(2), Some("owned"));
}

#[test]
fn insert_option_str_into_nullable_string_column() {
    let mut col = Column::<Option<String>>::new();
    col.insert(0, Some("hello"));
    col.insert(1, None::<&str>);
    col.insert(2, "bare_str"); // &str → Some(String)
    assert_eq!(col.get(0), Some(Some("hello")));
    assert_eq!(col.get(1), Some(None));
    assert_eq!(col.get(2), Some(Some("bare_str")));
    // Owned still works.
    col.insert(3, Some(String::from("owned")));
    assert_eq!(col.get(3), Some(Some("owned")));
}

#[test]
fn insert_slice_into_bytes_column() {
    let mut col = Column::<Vec<u8>>::new();
    col.insert(0, b"hello".as_slice());
    col.insert(1, vec![1, 2, 3]);
    assert_eq!(col.get(0), Some(b"hello".as_slice()));
    assert_eq!(col.get(1), Some([1, 2, 3].as_slice()));
}

#[test]
fn insert_option_slice_into_nullable_bytes_column() {
    let mut col = Column::<Option<Vec<u8>>>::new();
    col.insert(0, Some(b"hello".as_slice()));
    col.insert(1, None::<&[u8]>);
    col.insert(2, b"bare".as_slice()); // &[u8] → Some(Vec<u8>)
    assert_eq!(col.get(0), Some(Some(b"hello".as_slice())));
    assert_eq!(col.get(1), Some(None));
    assert_eq!(col.get(2), Some(Some(b"bare".as_slice())));
}

#[test]
fn splice_str_items() {
    let mut col = Column::<String>::from_values(vec![
        "a".into(),
        "b".into(),
        "c".into(),
        "d".into(),
        "e".into(),
    ]);
    col.splice(1, 2, ["x", "y", "z"]);
    assert_eq!(col.len(), 6);
    assert_eq!(col.get(0), Some("a"));
    assert_eq!(col.get(1), Some("x"));
    assert_eq!(col.get(2), Some("y"));
    assert_eq!(col.get(3), Some("z"));
    assert_eq!(col.get(4), Some("d"));
    assert_eq!(col.get(5), Some("e"));
}

#[test]
fn splice_option_str_items() {
    let mut col = Column::<Option<String>>::new();
    for i in 0..5 {
        col.insert(i, Some("x"));
    }
    col.splice(1, 2, [Some("new"), None]);
    assert_eq!(col.get(0), Some(Some("x")));
    assert_eq!(col.get(1), Some(Some("new")));
    assert_eq!(col.get(2), Some(None));
    assert_eq!(col.get(3), Some(Some("x")));
}

#[test]
fn insert_string_ref_via_deref() {
    let mut col = Column::<String>::new();
    let owned = String::from("hello");
    col.insert(0, &*owned); // &String derefs to &str
    assert_eq!(col.get(0), Some("hello"));
}

// ── FromIterator ────────────────────────────────────────────────────────────

#[test]
fn column_from_iterator() {
    let col: Column<u64> = vec![10, 20, 30, 40, 50].into_iter().collect();
    assert_eq!(col.len(), 5);
    for (i, &v) in [10, 20, 30, 40, 50].iter().enumerate() {
        assert_eq!(col.get(i), Some(v));
    }
}

#[test]
fn column_bool_from_iterator() {
    let col: Column<bool> = vec![true, false, true, true].into_iter().collect();
    assert_eq!(col.len(), 4);
    assert_eq!(col.get(0), Some(true));
    assert_eq!(col.get(1), Some(false));
}

#[test]
fn column_nullable_from_iterator() {
    let col: Column<Option<u64>> = vec![Some(1), None, Some(3)].into_iter().collect();
    assert_eq!(col.len(), 3);
    assert_eq!(col.get(0), Some(Some(1)));
    assert_eq!(col.get(1), Some(None));
    assert_eq!(col.get(2), Some(Some(3)));
}

#[test]
fn column_string_from_iterator() {
    let col: Column<String> = vec!["hello".to_string(), "world".to_string()]
        .into_iter()
        .collect();
    assert_eq!(col.len(), 2);
    assert_eq!(col.get(0), Some("hello"));
    assert_eq!(col.get(1), Some("world"));
}

#[test]
fn prefix_column_from_iterator() {
    let col: PrefixColumn<u64> = vec![3, 1, 4, 1, 5].into_iter().collect();
    assert_eq!(col.len(), 5);
    assert_eq!(col.get_prefix(3), 8); // 3+1+4
}

#[test]
fn delta_column_from_iterator() {
    let col: DeltaColumn<u64> = vec![10, 20, 30, 40].into_iter().collect();
    assert_eq!(col.len(), 4);
    assert_eq!(col.get(0), Some(10));
    assert_eq!(col.get(3), Some(40));
}

#[test]
fn column_from_empty_iterator() {
    let col: Column<u64> = std::iter::empty().collect();
    assert_eq!(col.len(), 0);
    assert!(col.is_empty());
}

// ── pos() and shift_next() ───────────────────────────────────────────────────

#[test]
fn iter_pos_tracks_position() {
    let col = Column::<u64>::from_values(vec![10, 20, 30, 40, 50]);
    let mut iter = col.iter();
    assert_eq!(iter.pos(), 0);
    iter.next();
    assert_eq!(iter.pos(), 1);
    iter.next();
    assert_eq!(iter.pos(), 2);
    iter.nth(1); // skip 30, land on 40
    assert_eq!(iter.pos(), 4);
    iter.next(); // 50
    assert_eq!(iter.pos(), 5);
    assert_eq!(iter.next(), None);
    assert_eq!(iter.pos(), 5);
}

#[test]
fn iter_range_pos_starts_at_range_start() {
    let col = Column::<u64>::from_values(vec![10, 20, 30, 40, 50]);
    let mut iter = col.iter_range(2..4);
    assert_eq!(iter.pos(), 2);
    assert_eq!(iter.next(), Some(30));
    assert_eq!(iter.pos(), 3);
    assert_eq!(iter.next(), Some(40));
    assert_eq!(iter.pos(), 4);
    assert_eq!(iter.next(), None);
    assert_eq!(iter.pos(), 4);
}

#[test]
fn scan_to_value_on_rle_columns() {
    // bool: scan_to_value(true/false) is "scan to next"
    let mut vals = vec![false; 4];
    vals.extend([true; 3]);
    vals.extend([false; 2]);
    vals.push(true);
    let col: Column<bool> = Column::from_values(vals);

    let mut it = col.iter();
    assert_eq!(it.scan_to_value(true), Some(4));
    // inside the run: each call takes the next true, no pending state
    assert_eq!(it.scan_to_value(true), Some(5));
    assert_eq!(it.scan_to_value(true), Some(6));
    assert_eq!(it.scan_to_value(true), Some(9));
    assert_eq!(it.scan_to_value(true), None);
    assert_eq!(it.next(), None, "miss parks at the window end");

    let mut it = col.iter();
    it.shift(5..9);
    assert_eq!(it.scan_to_value(false), Some(7));

    // strings work too
    let col: Column<Option<String>> = Column::from_values(vec![
        Some("a".to_owned()),
        Some("a".to_owned()),
        None,
        Some("b".to_owned()),
    ]);
    let mut it = col.iter();
    assert_eq!(it.scan_to_value(Some("b")), Some(3));
    let mut it = col.iter();
    assert_eq!(it.scan_to_value(None), Some(2));
    assert_eq!(it.scan_to_value(Some("a")), None);
}

#[test]
fn scan_to_consumes_through() {
    use crate::Shiftable;
    let col = Column::<u64>::from_values((0..100).collect());
    let mut it = col.iter();
    assert_eq!(it.seek_to(10), Some(10));
    assert_eq!(it.next(), Some(11));
    assert_eq!(it.seek_to(50), Some(50));

    let col = DeltaColumn::<u64>::from_values((0..100).collect());
    let mut it = col.iter();
    assert_eq!(it.seek_to(7), Some(7));
    assert_eq!(it.next(), Some(8));

    let col = PrefixColumn::<u64>::from_values((0..100).collect());
    let mut it = col.iter();
    assert_eq!(it.seek_to(5).map(|pv| pv.value), Some(5));
}

#[test]
fn shift_next_matches_v0() {
    // Reproduce exact v0 test case from columndata.rs::shift_next
    let col = Column::<u64>::from_values(vec![
        0, 0, 0, 1, 1, 1, 6, 6, 6, 7, 7, 7, 8, 8, 8, 9, 9, 9, 10, 10, 10,
    ]);
    let mut iter = col.iter_range(1..4);
    assert_eq!(iter.next(), Some(0));
    assert_eq!(iter.next(), Some(0));
    assert_eq!(iter.next(), Some(1));
    assert_eq!(iter.next(), None);

    let next = iter.shift_next(5..7);
    assert_eq!(next, Some(1));
    assert_eq!(iter.next(), Some(6));
    assert_eq!(iter.next(), None);

    let next = iter.shift_next(8..10);
    assert_eq!(next, Some(6));
    assert_eq!(iter.next(), Some(7));
    assert_eq!(iter.next(), None);
}

#[test]
fn shift_next_bool_column() {
    let col = Column::<bool>::from_values(vec![
        true, false, true, true, false, false, true, false, true, true,
    ]);
    let mut iter = col.iter_range(0..3);
    assert_eq!(iter.next(), Some(true));
    assert_eq!(iter.pos(), 1);

    let next = iter.shift_next(4..7);
    assert_eq!(next, Some(false));
    assert_eq!(iter.pos(), 5);
    assert_eq!(iter.next(), Some(false));
    assert_eq!(iter.next(), Some(true));
    assert_eq!(iter.next(), None);
}

#[test]
fn shift_next_nullable_column() {
    let col = Column::<Option<u64>>::from_values(vec![
        Some(1),
        None,
        Some(3),
        None,
        Some(5),
        None,
        Some(7),
    ]);
    let mut iter = col.iter_range(0..2);
    assert_eq!(iter.next(), Some(Some(1)));
    assert_eq!(iter.next(), Some(None));
    assert_eq!(iter.next(), None);

    let next = iter.shift_next(3..5);
    assert_eq!(next, Some(None));
    assert_eq!(iter.next(), Some(Some(5)));
    assert_eq!(iter.next(), None);
}

#[test]
fn shift_next_at_current_pos() {
    let col = Column::<u64>::from_values(vec![10, 20, 30, 40, 50]);
    let mut iter = col.iter_range(0..2);
    assert_eq!(iter.next(), Some(10));
    assert_eq!(iter.next(), Some(20));
    assert_eq!(iter.next(), None);
    // shift_next starting exactly at current pos
    let next = iter.shift_next(2..5);
    assert_eq!(next, Some(30));
    assert_eq!(iter.pos(), 3);
}

#[test]
fn shift_next_reference_model() {
    // shift_next windows + pos tracking against direct slice indexing.
    let data: Vec<u64> = (0..50).map(|i| i / 3).collect();
    let v1 = Column::<u64>::from_values(data.clone());

    let mut iter = v1.iter_range(0..10);
    for expected in data.iter().take(5) {
        assert_eq!(iter.next(), Some(*expected));
    }
    assert_eq!(iter.pos(), 5);

    // shift_next to a later range lands on its first item
    assert_eq!(iter.shift_next(15..20), Some(data[15]));
    assert_eq!(iter.pos(), 16);

    // and the remaining window is exactly data[16..20]
    let rest: Vec<u64> = iter.collect();
    assert_eq!(rest, data[16..20].to_vec());
}

#[test]
fn prefix_iter_pos_and_shift_next() {
    let col: PrefixColumn<u64> = PrefixColumn::from_values(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    let mut iter = col.iter_range(0..4);
    assert_eq!(iter.pos(), 0);

    let pv = iter.next().unwrap();
    assert_eq!(pv.value, 1);
    assert_eq!(pv.total(), 1); // inclusive: through item 0
    assert_eq!(pv.prefix(), 0); // exclusive: before item 0
    assert_eq!(iter.pos(), 1);

    // shift_next to 5..8
    let pv = iter.shift_next(5..8).unwrap();
    assert_eq!(pv.value, 6);
    assert_eq!(pv.total(), 1 + 2 + 3 + 4 + 5 + 6); // through item 5
    assert_eq!(pv.prefix(), 1 + 2 + 3 + 4 + 5); // before item 5
    assert_eq!(iter.pos(), 6);

    let pv = iter.next().unwrap();
    assert_eq!(pv.value, 7);
    assert_eq!(pv.total(), 1 + 2 + 3 + 4 + 5 + 6 + 7);

    let pv = iter.next().unwrap();
    assert_eq!(pv.value, 8);
    assert_eq!(pv.total(), 1 + 2 + 3 + 4 + 5 + 6 + 7 + 8);

    assert!(iter.next().is_none());
}

// ── fill / save_to_unless ────────────────────────────────────────────────────

#[test]
fn fill_creates_all_null_column() {
    let col = Column::<Option<u64>>::fill(100, None);
    assert_eq!(col.len(), 100);
    for i in 0..100 {
        assert_eq!(col.get(i), Some(None));
    }
}

#[test]
fn fill_zero_length() {
    let col = Column::<Option<u64>>::fill(0, None);
    assert_eq!(col.len(), 0);
    assert!(col.is_empty());
}

#[test]
fn save_to_unless_skips_all_null() {
    let col = Column::<Option<u64>>::from_values(vec![None, None, None, None, None]);
    let mut out = vec![];
    let range = col.save_to_unless(&mut out, None);
    assert!(range.is_empty());
}

#[test]
fn save_to_unless_writes_non_null() {
    let col = Column::<Option<u64>>::from_values(vec![Some(1), Some(2), None, Some(3)]);
    let mut out = vec![];
    let range = col.save_to_unless(&mut out, None);
    assert!(!range.is_empty());
}

#[test]
fn save_to_unless_writes_mixed_null() {
    let col = Column::<Option<u64>>::from_values(vec![None, None, Some(0), None]);
    let mut out = vec![];
    let range = col.save_to_unless(&mut out, None);
    assert!(!range.is_empty());
}

#[test]
fn fill_nullable_types() {
    let col = Column::<Option<i64>>::fill(50, None);
    assert_eq!(col.get(0), Some(None));

    let col = Column::<Option<String>>::fill(10, Option::<&str>::None);
    assert_eq!(col.get(0), Some(None));

    let col = Column::<Option<Vec<u8>>>::fill(10, Option::<&[u8]>::None);
    assert_eq!(col.get(0), Some(None));
}

#[test]
fn fill_null_roundtrips_through_save_load() {
    let col = Column::<Option<u64>>::fill(1000, None);
    let bytes = col.save();
    let loaded = Column::<Option<u64>>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), 1000);
}

#[test]
fn save_to_unless_after_insert() {
    let mut col = Column::<Option<u64>>::fill(10, None);
    let mut out = vec![];
    assert!(col.save_to_unless(&mut out, None).is_empty());
    col.insert(5, Some(42));
    assert!(!col.save_to_unless(&mut out, None).is_empty());
}

#[test]
fn fill_creates_all_false_column() {
    let col = Column::<bool>::fill(100, false);
    assert_eq!(col.len(), 100);
    for i in 0..100 {
        assert_eq!(col.get(i), Some(false));
    }
}

#[test]
fn fill_bool_zero_length() {
    let col = Column::<bool>::fill(0, false);
    assert_eq!(col.len(), 0);
    assert!(col.is_empty());
}

#[test]
fn save_to_unless_skips_all_false() {
    let col = Column::<bool>::from_values(vec![false, false, false, false]);
    let mut out = vec![];
    assert!(col.save_to_unless(&mut out, false).is_empty());
}

#[test]
fn save_to_unless_writes_mixed_bool() {
    let col = Column::<bool>::from_values(vec![false, false, true, false]);
    let mut out = vec![];
    assert!(!col.save_to_unless(&mut out, false).is_empty());
}

#[test]
fn save_to_unless_skips_all_true() {
    let col = Column::<bool>::from_values(vec![true, true, true]);
    let mut out = vec![];
    assert!(col.save_to_unless(&mut out, true).is_empty());
    assert!(!col.save_to_unless(&mut out, false).is_empty());
}

#[test]
fn fill_bool_roundtrips_through_save_load() {
    let col = Column::<bool>::fill(1000, false);
    let bytes = col.save();
    let loaded = Column::<bool>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), 1000);
}

#[test]
fn save_to_unless_bool_after_insert() {
    let mut col = Column::<bool>::fill(10, false);
    let mut out = vec![];
    assert!(col.save_to_unless(&mut out, false).is_empty());
    col.insert(5, true);
    assert!(!col.save_to_unless(&mut out, false).is_empty());
}

// ── Proptest ──────────────────────────────────────────────────────────────────

fn nullable_uint_value() -> impl Strategy<Value = Option<u64>> {
    prop_oneof![
        3 => Just(None),
        7 => (0..4u64).prop_map(Some),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]

    /// Random splice operations on a nullable u64 column.
    #[test]
    fn fuzz_splice_ops(
        splice_ops in prop::collection::vec(
            (0..1000usize, 0..10usize,
             prop::collection::vec(nullable_uint_value(), 0..5)),
            1..20,
        ),
    ) {
        let mut col = Column::<Option<u64>>::new();
        let mut mirror: Vec<Option<u64>> = vec![];

        for (pos_raw, del_raw, values) in splice_ops {
            let idx = if mirror.is_empty() { 0 } else { pos_raw % (mirror.len() + 1) };
            let del = std::cmp::min(del_raw, mirror.len() - std::cmp::min(idx, mirror.len()));
            col.splice(idx, del, values.iter().cloned());
            let new_vals: Vec<_> = values.into_iter().collect();
            mirror.splice(idx..idx + del, new_vals);
        }
        assert_col(&col, &mirror);
    }

    /// Sequential inserts then deletes — the hot path for splice-like usage.
    #[test]
    fn fuzz_sequential_splice_uint(
        values in prop::collection::vec(nullable_uint_value(), 1..80),
        start_pos in 0..50usize,
    ) {
        let mut col = Column::<Option<u64>>::new();
        let mut mirror: Vec<Option<u64>> = vec![];

        for (i, v) in values.iter().enumerate() {
            let idx = std::cmp::min(start_pos + i, mirror.len());
            col.insert(idx, *v);
            mirror.insert(idx, *v);
        }
        assert_col(&col, &mirror);

        let del_pos = std::cmp::min(start_pos, mirror.len().saturating_sub(1));
        let del_count = std::cmp::min(values.len() / 2, mirror.len() - del_pos);
        for _ in 0..del_count {
            if mirror.is_empty() { break; }
            let idx = std::cmp::min(del_pos, mirror.len() - 1);
            col.remove(idx);
            mirror.remove(idx);
        }
        assert_col(&col, &mirror);
    }
}

// ── Regression: nullable u64 edge cases ─────────────────────────────────────

/// Inserting a duplicate at position 0 of a literal → should form repeat.
#[test]
fn insert_duplicate_into_literal() {
    build_and_check(&[(None, 0), (Some(1), 0), (Some(1), 0)]);
}

/// Deleting a null between two value runs merges the literals.
#[test]
fn delete_null_merges_adjacent_literals() {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    for (v, idx) in [(Some(2), 0), (None, 1), (Some(1), 2), (Some(3), 3)] {
        col.insert(idx, v);
        mirror.insert(idx, v);
    }
    assert_col(&col, &mirror);

    col.remove(1);
    mirror.remove(1);
    assert_col(&col, &mirror); // [Some(2), Some(1), Some(3)]
}

/// Deleting from repeat-2 → lit-1 should merge with neighbor literals.
#[test]
fn delete_repeat2_merges_into_literal() {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    for (v, idx) in [(Some(2), 0), (Some(5), 1), (Some(1), 2), (Some(3), 3)] {
        col.insert(idx, v);
        mirror.insert(idx, v);
    }
    // Insert dup to create repeat-2 in middle
    col.insert(2, Some(5));
    mirror.insert(2, Some(5));
    assert_col(&col, &mirror);

    // Delete one → repeat-2 becomes lit-1, merges with neighbors
    col.remove(2);
    mirror.remove(2);
    assert_col(&col, &mirror);
}

/// Inserting a value into a null run should merge resulting lit-1 with neighbors.
#[test]
fn insert_into_null_run_merges_literals() {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    for (v, idx) in [(Some(2), 0), (None, 1), (None, 2), (Some(3), 3)] {
        col.insert(idx, v);
        mirror.insert(idx, v);
    }
    assert_col(&col, &mirror);

    // Insert Some(5) into the null run → [Some(2), Some(5), None, None, Some(3)]
    col.insert(1, Some(5));
    mirror.insert(1, Some(5));
    assert_col(&col, &mirror);
}

/// Insert into repeat then null split.
#[test]
fn null_split_no_merge() {
    build_and_check(&[
        (Some(1), 0),
        (Some(1), 0),
        (Some(2), 0),
        (None, 2),
        (None, 0),
    ]);
}

/// Various ways adjacent null runs can be created.
#[test]
fn adjacent_null_various() {
    // Case 1: [Some(3), Some(2), None, None]
    build_and_check(&[(Some(3), 0), (Some(2), 1), (None, 2), (None, 3)]);

    // Case 2: [None, Some(1), None]
    build_and_check(&[(None, 0), (Some(1), 0), (None, 0)]);

    // Case 3: Delete value between two null runs → [None, None]
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    for (v, idx) in [(None, 0), (Some(1), 1), (None, 2)] {
        col.insert(idx, v);
        mirror.insert(idx, v);
    }
    col.remove(1);
    mirror.remove(1);
    assert_col(&col, &mirror);
}

/// Adjacent repeats of same value after a sequence of inserts/deletes.
#[test]
fn adjacent_repeats() {
    let ops: Vec<Op<Option<u64>>> = vec![
        Op::Insert(None),
        Op::Insert(None),
        Op::Insert(Some(1)),
        Op::Insert(Some(1)),
        Op::Insert(None),
        Op::Insert(None),
        Op::Delete,
        Op::Insert(None),
        Op::Insert(None),
        Op::Insert(Some(1)),
        Op::Insert(None),
        Op::Insert(None),
        Op::Insert(None),
        Op::Insert(None),
        Op::Insert(None),
        Op::Delete,
    ];
    let positions = [
        0, 0, 669, 144, 931, 129, 577, 498, 171, 337, 369, 204, 270, 276, 72, 265,
    ];
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    apply_ops(&ops, &positions, &mut col, &mut mirror);
    assert_col(&col, &mirror);
}

/// Literal with 3 repeating values at end should normalize to repeat.
#[test]
fn lit_with_triple_dup() {
    build_and_check(&[
        (Some(2), 0),
        (Some(1), 1),
        (Some(1), 2),
        (Some(1), 3),
        (None, 4),
        (Some(2), 5),
    ]);
}

/// [lit-1: v] adjacent to [repeat-2: v] should be absorbed into [repeat-3: v].
#[test]
fn lit1_adjacent_repeat_same_value() {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    // Build [None, None, Some(2), None, None, None, None, None, None]
    for &(v, idx) in &[(None, 0), (None, 0), (None, 0)] {
        col.insert(idx, v);
        mirror.insert(idx, v);
    }
    // Delete@0 → [None, None]
    col.remove(0);
    mirror.remove(0);
    // More inserts
    for &(v, idx) in &[
        (None, 0),
        (None, 0),
        (None, 0),
        (None, 0),
        (Some(2), 0),
        (None, 0),
        (None, 0),
    ] {
        col.insert(idx, v);
        mirror.insert(idx, v);
    }
    assert_col(&col, &mirror);
}

/// Insert value at position 0 of null run, adjacent to another null.
#[test]
fn insert_value_into_null_adjacent_null() {
    build_and_check(&[(None, 0), (None, 0), (Some(2), 0), (Some(2), 1)]);
}

/// Null runs should coalesce when adjacent.
#[test]
fn null_coalesce() {
    build_and_check(&[(None, 0), (Some(1), 0), (None, 2)]);
}

/// Insert value in the middle of a null run splits it correctly.
#[test]
fn null_split() {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    for i in 0..3 {
        col.insert(i, None);
        mirror.insert(i, None);
    }
    assert_col(&col, &mirror);

    col.insert(1, Some(1));
    mirror.insert(1, Some(1));
    assert_col(&col, &mirror); // [None, Some(1), None, None]
}

/// Insert at position 0 with nulls following.
#[test]
fn adjacent_null_from_value_insert() {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    for (v, idx) in [(None, 0), (None, 0), (Some(1), 0), (None, 3)] {
        col.insert(idx, v);
        mirror.insert(idx, v);
    }
    assert_col(&col, &mirror); // [Some(1), None, None, None]
}

/// Adjacent literals not merged after null-1 deletion.
#[test]
fn adjacent_lits_after_null_delete() {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    let ops: &[(&str, Option<u64>, usize)] = &[
        ("ins", Some(3), 0),
        ("ins", Some(3), 0),
        ("ins", Some(2), 1),
        ("del", None, 2),
        ("ins", Some(2), 1),
        ("ins", Some(2), 2),
        ("ins", None, 2),
        ("ins", Some(1), 1),
        ("del", None, 3),
    ];
    for &(kind, v, idx) in ops {
        if kind == "del" {
            col.remove(idx);
            mirror.remove(idx);
        } else {
            col.insert(idx, v);
            mirror.insert(idx, v);
        }
    }
    assert_col(&col, &mirror); // [Some(3), Some(1), Some(2), Some(2), Some(2)]
}

// ── Splice ──────────────────────────────────────────────────────────────────

/// splice(0, 0, [1,2,3]) on empty column inserts values.
#[test]
fn splice_insert_only() {
    let mut col = Column::<u64>::new();
    col.splice(0, 0, [1, 2, 3]);
    assert_col(&col, &[1, 2, 3]);
}

/// splice(1, 2, []) removes 2 items.
#[test]
fn splice_delete_only() {
    let mut col = v1_build(&[10, 20, 30, 40]);
    col.splice(1, 2, std::iter::empty::<u64>());
    assert_col(&col, &[10, 40]);
}

/// splice(1, 2, [10, 20, 30]) replaces 2 items with 3.
#[test]
fn splice_replace() {
    let mut col = v1_build(&[1, 2, 3, 4, 5]);
    col.splice(1, 2, [10, 20, 30]);
    assert_col(&col, &[1, 10, 20, 30, 4, 5]);
}

/// splice(len, 0, [4, 5]) appends to end.
#[test]
fn splice_at_end() {
    let mut col = v1_build(&[1, 2, 3]);
    let len = col.len();
    col.splice(len, 0, [4, 5]);
    assert_col(&col, &[1, 2, 3, 4, 5]);
}

/// splice with nullable values.
#[test]
fn splice_nullable() {
    let mut col = Column::<Option<u64>>::new();
    col.splice(0, 0, [Some(1), None, Some(2)]);
    assert_col(&col, &[Some(1), None, Some(2)]);
    col.splice(1, 1, [Some(10), Some(20)]);
    assert_col(&col, &[Some(1), Some(10), Some(20), Some(2)]);
}

/// splice_runs consumes another column's `iter_range(..).runs()` directly.
#[test]
fn splice_runs_from_another_columns_iter() {
    let mut col1 = v1_build(&[1, 2, 3]);
    let col2 = v1_build(&[7, 7, 7, 8, 9, 9]);
    // range clips the first run (7 x2 of 3) and takes 8, 9 whole
    col1.splice_runs(1, 0, col2.iter_range(1..5).runs());
    assert_col(&col1, &[1, 7, 7, 8, 9, 2, 3]);
}

/// runs()-based splice is equivalent to per-item splice, including
/// replacement and null runs.
#[test]
fn splice_runs_matches_per_item_splice() {
    let src: Vec<Option<u64>> = vec![None, None, Some(5), Some(5), Some(5), None, Some(9)];
    let base: Vec<Option<u64>> = vec![Some(1), Some(2), Some(3), Some(4)];
    let src_col: Column<Option<u64>> = src.iter().cloned().collect();
    for (at, del) in [(0, 0), (2, 1), (1, 3), (4, 0)] {
        let mut a: Column<Option<u64>> = base.iter().cloned().collect();
        let mut b = a.clone();
        a.splice_runs(at, del, src_col.iter_range(1..6).runs());
        b.splice(at, del, src_col.iter_range(1..6));
        assert_eq!(
            a.iter().collect::<Vec<_>>(),
            b.iter().collect::<Vec<_>>(),
            "at={at} del={del}"
        );
    }
}

/// runs() works for borrowed value types (`&str`) and bool columns.
#[test]
fn splice_runs_str_and_bool() {
    let src: Column<String> = ["a", "a", "b", "b", "b"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let mut dst: Column<String> = ["x", "y"].iter().map(|s| s.to_string()).collect();
    dst.splice_runs(1, 0, src.iter_range(1..4).runs());
    assert_eq!(dst.iter().collect::<Vec<_>>(), ["x", "a", "b", "b", "y"]);

    let src: Column<bool> = [true, true, false, true].iter().copied().collect();
    let mut dst: Column<bool> = [false, false].iter().copied().collect();
    dst.splice_runs(2, 0, src.iter_range(0..3).runs());
    assert_eq!(
        dst.iter().collect::<Vec<_>>(),
        [false, false, true, true, false]
    );
}

/// PrefixIter::runs() drops the prefix accumulation and feeds
/// PrefixColumn::splice_runs.
#[test]
fn prefix_iter_runs_splices() {
    use crate::PrefixColumn;
    let src: PrefixColumn<u64> = [3u64, 3, 3, 10].iter().copied().collect();
    let mut dst: PrefixColumn<u64> = [1u64, 1].iter().copied().collect();
    dst.splice_runs(1, 0, src.iter_range(1..4).runs());
    assert_eq!(dst.values().iter().collect::<Vec<_>>(), [1, 3, 3, 10, 1]);
    // prefix sums reflect the spliced values
    assert_eq!(dst.get_prefix(4), 1 + 3 + 3 + 10);
}

/// ranges() chains windows on value iterators — basic and range-born —
/// skipping empty ranges.
#[test]
fn ranges_chains_windows() {
    use crate::Shiftable;
    let values: Vec<u64> = (0..60).map(|i| i / 7).collect();
    let col: Column<u64> = values.iter().copied().collect();

    let want: Vec<u64> = [2..5, 10..15, 31..50]
        .into_iter()
        .flat_map(|r| values[r].to_vec())
        .collect();
    let got: Vec<u64> = col.iter().ranges([2..5, 7..7, 10..15, 31..50]).collect();
    assert_eq!(got, want);

    // works on an iterator born from iter_range too
    let got: Vec<u64> = col
        .iter_range(1..60)
        .ranges([2..5, 10..15, 31..50])
        .collect();
    assert_eq!(got, want);
}

/// Touching ranges are equivalent to their union: ranges([10..15, 15..20])
/// yields the same items as ranges([10..20]).
#[test]
fn ranges_touching_equals_union() {
    use crate::Shiftable;
    let values: Vec<u64> = (0..30).map(|i| i / 4).collect();
    let col: Column<u64> = values.iter().copied().collect();

    let split: Vec<u64> = col.iter().ranges([10..15, 15..20]).collect();
    let union: Vec<u64> = col.iter().ranges([10..20]).collect();
    assert_eq!(split, union);

    // through runs() + splice_runs the results are identical too — a run
    // clipped at the boundary re-merges in the splice encoder
    let mut a = v1_build(&[100, 200]);
    let mut b = v1_build(&[100, 200]);
    a.splice_runs(1, 0, col.iter().runs().ranges([10..15, 15..20]));
    b.splice_runs(1, 0, col.iter().runs().ranges([10..20]));
    assert_eq!(a.iter().collect::<Vec<_>>(), b.iter().collect::<Vec<_>>());
    assert_eq!(a.save(), b.save());
}

/// The requested pipeline: splice scattered ranges of one column into
/// another via runs().ranges().
#[test]
fn splice_runs_with_ranges() {
    use crate::Shiftable;
    let values: Vec<u64> = (0..60).map(|i| i / 7).collect();
    let col2: Column<u64> = values.iter().copied().collect();
    let mut col1 = v1_build(&[100, 200]);
    col1.splice_runs(1, 0, col2.iter().runs().ranges([2..5, 10..15, 31..50]));

    let mut want = vec![100u64];
    want.extend(
        [2..5, 10..15, 31..50]
            .into_iter()
            .flat_map(|r| values[r].to_vec()),
    );
    want.push(200);
    assert_col(&col1, &want);
}

/// copy_ranges: both strategies produce identical values and identical
/// canonical save() bytes, across positions, deletions, and range
/// shapes (touching, clamped, empty).
#[test]
fn copy_ranges_strategies_agree() {
    use crate::column::{normalize_ranges, CopyStrategy};
    use std::ops::Range;

    let src_vals: Vec<u64> = (0..3000).map(|i| i / 40).collect();
    let dest_vals: Vec<u64> = vec![500, 501, 502, 503];
    let src: Column<u64> = src_vals.iter().copied().collect();

    let cases: Vec<(usize, usize, Vec<Range<usize>>)> = vec![
        (0, 0, vec![0..3000]),
        (2, 0, vec![0..1500, 1500..3000]), // touching
        (4, 0, vec![10..900, 950..2900]),
        (1, 2, vec![0..40, 100..2000, 2500..3000]),
        (2, 2, vec![]),
        (0, 4, vec![5..6]),
        (3, 0, vec![2990..3100]), // clamped past end
    ];

    for (index, del, ranges) in cases {
        let norm = normalize_ranges(ranges.iter().cloned(), src.len());
        let mut direct: Column<u64> = dest_vals.iter().copied().collect();
        let mut invert: Column<u64> = dest_vals.iter().copied().collect();
        direct.copy_ranges_with(index, del, src.clone(), norm.clone(), CopyStrategy::Direct);
        invert.copy_ranges_with(index, del, src.clone(), norm.clone(), CopyStrategy::Invert);

        let mut want = dest_vals[..index].to_vec();
        for r in &norm {
            want.extend_from_slice(&src_vals[r.clone()]);
        }
        want.extend_from_slice(&dest_vals[index + del..]);

        assert_eq!(
            direct.iter().collect::<Vec<_>>(),
            want,
            "direct idx={index} del={del}"
        );
        assert_eq!(
            invert.iter().collect::<Vec<_>>(),
            want,
            "invert idx={index} del={del}"
        );
        assert_eq!(direct.save(), invert.save(), "bytes idx={index} del={del}");
    }
}

/// Multi-point copy_ranges: several splice points — inserts, replaces
/// (delete + insert), pure deletes, and contiguous neighbours that
/// normalize into one — agree across strategies, match a per-item
/// reference interleave, and produce identical save() bytes.
#[test]
fn copy_ranges_multi_point_strategies_agree() {
    use crate::column::{normalize_splices, CopyStrategy};
    use crate::Splice;

    let sp =
        |pos: usize, delete: usize, range: std::ops::Range<usize>| Splice { pos, delete, range };
    let src_vals: Vec<u64> = (0..3000).map(|i| (i * 7) / 40).collect();
    let dest_vals: Vec<u64> = (0..200).map(|i| 9000 + i / 3).collect();
    let src: Column<u64> = src_vals.iter().copied().collect();

    let cases: Vec<Vec<Splice>> = vec![
        vec![sp(0, 0, 0..100), sp(50, 0, 200..300), sp(199, 0, 400..500)],
        // repeated insertion point with a gap between src ranges
        vec![sp(10, 0, 0..40), sp(10, 0, 100..140), sp(90, 0, 200..2900)],
        // append-heavy: everything lands at the end
        vec![sp(200, 0, 0..1500), sp(200, 0, 1500..3000)],
        // single mid-point bulk (the invert sweet spot)
        vec![sp(1, 0, 5..2995)],
        // replaces and pure deletes
        vec![sp(0, 3, 0..3), sp(10, 5, 100..102), sp(60, 20, 300..300)],
        // contiguous replaces that normalize into one splice
        vec![
            sp(5, 1, 0..1),
            sp(6, 1, 1..2),
            sp(7, 1, 2..3),
            sp(30, 2, 50..60),
        ],
        // empty and clamped ranges drop out
        vec![sp(0, 0, 3..3), sp(7, 0, 2990..3100)],
    ];

    for splices in cases {
        let norm = normalize_splices(splices.iter().cloned(), src.len(), dest_vals.len());
        let mut direct: Column<u64> = dest_vals.iter().copied().collect();
        let mut invert: Column<u64> = dest_vals.iter().copied().collect();
        direct.copy_splices_with(src.clone(), &norm, CopyStrategy::Direct);
        invert.copy_splices_with(src.clone(), &norm, CopyStrategy::Invert);

        let mut want = Vec::new();
        let mut prev = 0usize;
        for sp in &norm {
            want.extend_from_slice(&dest_vals[prev..sp.pos]);
            want.extend_from_slice(&src_vals[sp.range.clone()]);
            prev = sp.pos + sp.delete;
        }
        want.extend_from_slice(&dest_vals[prev..]);

        assert_eq!(
            direct.iter().collect::<Vec<_>>(),
            want,
            "direct {splices:?}"
        );
        assert_eq!(
            invert.iter().collect::<Vec<_>>(),
            want,
            "invert {splices:?}"
        );
        assert_eq!(direct.save(), invert.save(), "bytes {splices:?}");

        // the public API (heuristic strategy) matches too
        let mut auto: Column<u64> = dest_vals.iter().copied().collect();
        auto.copy_ranges(src.clone(), splices.iter().cloned());
        assert_eq!(auto.iter().collect::<Vec<_>>(), want, "auto {splices:?}");
    }
}

/// One splice of [`copy_ranges_matches_a_vec`], relative to the previous
/// one: gaps in the destination and the source, rows deleted, rows copied,
/// and how far back a reversed range ends (0 for one that isn't). Copying
/// none (or copying past the source's end, or a reversed range) only
/// deletes.
fn splice_step() -> impl Strategy<Value = (usize, usize, usize, usize, usize)> {
    (
        0..4usize,
        0..4usize,
        0..8usize,
        prop_oneof![Just(0usize), 0..8usize],
        prop_oneof![2 => Just(0usize), 1 => 1..4usize],
    )
}

/// Ascending, non-overlapping splices from `steps`, clamped to `dst_len`.
/// Source ranges aren't clamped: they may run past the source's end. Each
/// starts at or after the furthest end so far, as `normalize_splices`
/// requires: after a reversed range, that can be before its start.
fn build_splices(
    dst_len: usize,
    steps: &[(usize, usize, usize, usize, usize)],
) -> Vec<crate::Splice> {
    let mut dst_pos = 0;
    let mut src_pos = 0;
    steps
        .iter()
        .map(|&(dst_gap, delete, src_gap, copy, back)| {
            let pos = (dst_pos + dst_gap).min(dst_len);
            let delete = delete.min(dst_len - pos);
            let start = src_pos + src_gap;
            let end = if back > 0 {
                start.saturating_sub(back)
            } else {
                start + copy
            };
            dst_pos = pos + delete;
            src_pos = src_pos.max(end);
            crate::Splice {
                pos,
                delete,
                range: start..end,
            }
        })
        .collect()
}

/// What `copy_ranges` must do, on a `Vec`: the splices one by one.
fn copy_ranges_model(dst: &[u64], src: &[u64], splices: &[crate::Splice]) -> Vec<u64> {
    let mut want = Vec::new();
    let mut prev = 0;
    for sp in splices {
        want.extend_from_slice(&dst[prev..sp.pos]);
        let end = sp.range.end.min(src.len());
        let start = sp.range.start.min(end);
        want.extend_from_slice(&src[start..end]);
        prev = sp.pos + sp.delete;
    }
    want.extend_from_slice(&dst[prev..]);
    want
}

proptest! {
    /// `copy_ranges` does what applying its splices one by one to a `Vec`
    /// does, and so does each copy strategy on the normalized splices. A
    /// splice whose source range is empty (reversed, or clamped to empty
    /// past the source's end) only deletes.
    ///
    /// Sources here have many slabs (two segments each), so the cost
    /// estimate that picks a strategy runs: it used to take a slab for the
    /// range's last item, which an empty range doesn't have, and panicked.
    /// Normalizing used to take a reversed range for a non-empty one and
    /// merge it into the splice before, losing that one's source items.
    /// And it kept an empty range that deletes at its own start, which
    /// after a reversed range can lie past the next range: the normalized
    /// ranges didn't ascend, so copying them directly skipped source
    /// items, and inverting deleted out of bounds and panicked.
    #[test]
    fn copy_ranges_matches_a_vec(
        src_len in 0..80usize,
        dst_len in 0..20usize,
        steps in proptest::collection::vec(splice_step(), 1..6),
    ) {
        use crate::column::{normalize_splices, CopyStrategy};

        let src_vals: Vec<u64> = (0..src_len as u64).collect();
        let dst_vals: Vec<u64> = (100..100 + dst_len as u64).collect();
        let splices = build_splices(dst_len, &steps);
        let want = copy_ranges_model(&dst_vals, &src_vals, &splices);

        let src = Column::<u64>::from_values_with_max_segments(src_vals.clone(), 2);
        let dst = Column::<u64>::from_values_with_max_segments(dst_vals.clone(), 2);
        let mut auto = dst.clone();
        auto.copy_ranges(src.clone(), splices.iter().cloned());
        prop_assert_eq!(auto.to_vec(), want.clone(), "column {:?}", splices);

        let norm = normalize_splices(splices.iter().cloned(), src_len, dst_len);
        prop_assert!(
            norm.windows(2).all(|w| w[0].range.end <= w[1].range.start),
            "normalized ranges ascend: {:?}",
            norm
        );
        for strategy in [CopyStrategy::Direct, CopyStrategy::Invert] {
            let mut pinned = dst.clone();
            pinned.copy_splices_with(src.clone(), &norm, strategy);
            prop_assert_eq!(pinned.to_vec(), want.clone(), "{:?} {:?}", strategy, norm);
        }

        let mut src = DeltaColumn::<u64>::with_max_segments(2);
        src.splice(0, 0, src_vals);
        let mut dst = DeltaColumn::<u64>::with_max_segments(2);
        dst.splice(0, 0, dst_vals);
        dst.copy_ranges(src, splices.iter().cloned());
        prop_assert_eq!(dst.to_vec(), want, "delta column {:?}", splices);
    }
}

/// copy_ranges strategy equivalence with null runs in the source.
#[test]
fn copy_ranges_strategies_agree_nullable() {
    use crate::column::{normalize_ranges, CopyStrategy};
    let src_vals: Vec<Option<u64>> = (0..2000)
        .map(|i| if i % 7 == 0 { None } else { Some(i / 30) })
        .collect();
    let src: Column<Option<u64>> = src_vals.iter().cloned().collect();
    let dest_vals: Vec<Option<u64>> = vec![Some(9), None, Some(11)];

    let norm = normalize_ranges([3..1200, 1300..1999], src.len());
    let mut direct: Column<Option<u64>> = dest_vals.iter().cloned().collect();
    let mut invert = direct.clone();
    direct.copy_ranges_with(1, 1, src.clone(), norm.clone(), CopyStrategy::Direct);
    invert.copy_ranges_with(1, 1, src.clone(), norm.clone(), CopyStrategy::Invert);

    let mut want = dest_vals[..1].to_vec();
    for r in &norm {
        want.extend_from_slice(&src_vals[r.clone()]);
    }
    want.extend_from_slice(&dest_vals[2..]);
    assert_eq!(direct.iter().collect::<Vec<_>>(), want);
    assert_eq!(invert.iter().collect::<Vec<_>>(), want);
    assert_eq!(direct.save(), invert.save());
}

#[test]
fn copy_ranges_moves_a_small_source_into_an_empty_column() {
    use crate::column::CopyStrategy;
    let src: Column<u64> = (0..50u64).map(|i| i / 3).collect();
    let whole = [crate::Splice {
        pos: 0,
        delete: 0,
        range: 0..src.len(),
    }];
    let empty: Column<u64> = Column::new();
    assert_eq!(empty.copy_strategy_for(&src, &whole), CopyStrategy::Take);
    let part = [crate::Splice {
        pos: 0,
        delete: 0,
        range: 1..src.len(),
    }];
    assert_eq!(empty.copy_strategy_for(&src, &part), CopyStrategy::Direct);

    let mut dest = empty.clone();
    dest.copy_ranges(src.clone(), whole.clone());
    assert_eq!(dest.to_vec(), src.to_vec());
    dest.splice(10, 2, [7u64]);
    let mut expected = src.to_vec();
    expected.splice(10..12, [7u64]);
    assert_eq!(dest.to_vec(), expected);

    let mut delta: DeltaColumn<u64> = DeltaColumn::new();
    let dsrc = DeltaColumn::<u64>::from_values((0..50u64).map(|i| i * 3).collect::<Vec<_>>());
    delta.copy_ranges(dsrc.clone(), whole);
    assert_eq!(delta.to_vec(), dsrc.to_vec());
}

/// The heuristic inverts for the motivating case (tiny destination,
/// ranges covering nearly all of a large source) and stays direct for
/// small scattered copies and mismatched slab budgets.
#[test]
fn copy_ranges_heuristic() {
    use crate::column::{normalize_ranges, CopyStrategy};
    let src: Column<u64> = (0..100_000u64).map(|i| i / 3).collect();
    let dest: Column<u64> = [1u64, 2].iter().copied().collect();

    let all = normalize_ranges([0..100_000], src.len());
    assert_eq!(dest.copy_strategy(&src, &all, 1), CopyStrategy::Invert);

    let scattered = normalize_ranges([50..60, 1000..1010], src.len());
    assert_eq!(
        dest.copy_strategy(&src, &scattered, 1),
        CopyStrategy::Direct
    );

    // mismatched segment budgets force direct
    let small_budget: Column<u64> = Column::with_max_segments(8);
    assert_eq!(
        small_budget.copy_strategy(&src, &all, 1),
        CopyStrategy::Direct
    );

    // end-to-end through the public API (this picks Invert internally)
    let mut dest2 = dest.clone();
    dest2.copy_ranges(
        src.clone(),
        [crate::Splice {
            pos: 1,
            delete: 0,
            range: 0..100_000,
        }],
    );
    assert_eq!(dest2.len(), 100_002);
    assert_eq!(dest2.get(0), Some(1));
    assert_eq!(dest2.get(1), Some(0));
    assert_eq!(dest2.get(100_001), Some(2));
}

/// Both strategies handle an empty destination.
#[test]
fn copy_ranges_into_empty_column() {
    use crate::column::{normalize_ranges, CopyStrategy};
    let src_vals: Vec<u64> = (0..500).map(|i| i / 9).collect();
    let src: Column<u64> = src_vals.iter().copied().collect();
    let norm = normalize_ranges([5..100, 200..450], src.len());
    let want: Vec<u64> = norm
        .iter()
        .flat_map(|r| src_vals[r.clone()].to_vec())
        .collect();
    for strategy in [CopyStrategy::Direct, CopyStrategy::Invert] {
        let mut dest = Column::<u64>::new();
        dest.copy_ranges_with(0, 0, src.clone(), norm.clone(), strategy);
        assert_eq!(dest.iter().collect::<Vec<_>>(), want, "{strategy:?}");
    }
}

#[test]
#[should_panic(expected = "ascending")]
fn copy_ranges_rejects_overlap() {
    let src: Column<u64> = (0..100u64).collect();
    let mut dest = Column::<u64>::new();
    dest.copy_ranges(
        src,
        [
            crate::Splice {
                pos: 0,
                delete: 0,
                range: 10..30,
            },
            crate::Splice {
                pos: 0,
                delete: 0,
                range: 20..40,
            },
        ],
    );
}

/// PrefixIter::ranges() keeps absolute prefix totals across window jumps.
#[test]
fn prefix_iter_ranges_totals() {
    use crate::Shiftable;
    let col: PrefixColumn<u64> = (1..=20u64).collect();
    let got: Vec<(u64, u128)> = col
        .iter()
        .ranges([2..4, 10..12])
        .map(|pv| (pv.value, pv.total()))
        .collect();
    let want: Vec<(u64, u128)> = [2usize, 3, 10, 11]
        .iter()
        .map(|&i| ((i + 1) as u64, ((i + 1) * (i + 2) / 2) as u128))
        .collect();
    assert_eq!(got, want);
}

/// PrefixColumn::copy_ranges keeps prefix sums correct through the
/// inverted path.
#[test]
fn copy_ranges_prefix_column() {
    let src: PrefixColumn<u64> = (0..50_000u64).map(|i| 1 + i % 3).collect();
    let expected_total: u64 = src.iter().map(|pv| pv.value).sum();
    let mut dest: PrefixColumn<u64> = [7u64, 7].iter().copied().collect();
    dest.copy_ranges(
        src,
        [crate::Splice {
            pos: 1,
            delete: 0,
            range: 0..50_000,
        }],
    );
    assert_eq!(dest.len(), 50_002);
    assert_eq!(dest.get_prefix(50_002), u128::from(14 + expected_total));
}

/// Manual benchmark for the strategy cutoff:
/// `cargo test --release copy_ranges_bench -- --ignored --nocapture`
#[test]
#[ignore]
fn copy_ranges_bench() {
    use crate::column::{normalize_ranges, CopyStrategy};
    use std::time::Instant;
    let n = 1_000_000usize;
    let src: Column<u64> = (0..n as u64).map(|i| i / 5).collect();
    let norm = normalize_ranges([0..n], n);
    for strategy in [CopyStrategy::Direct, CopyStrategy::Invert] {
        let s = src.clone();
        let mut dest: Column<u64> = [1u64, 2].iter().copied().collect();
        let t = Instant::now();
        dest.copy_ranges_with(1, 0, s, norm.clone(), strategy);
        println!(
            "full-copy {strategy:?}: {:?} (len={})",
            t.elapsed(),
            dest.len()
        );
    }
    // scattered: 100 ranges of 1000 rows each
    let scattered: Vec<std::ops::Range<usize>> = (0..100)
        .map(|i| (i * 10_000)..(i * 10_000 + 1000))
        .collect();
    let norm = normalize_ranges(scattered, n);
    for strategy in [CopyStrategy::Direct, CopyStrategy::Invert] {
        let s = src.clone();
        let mut dest: Column<u64> = [1u64, 2].iter().copied().collect();
        let t = Instant::now();
        dest.copy_ranges_with(1, 0, s, norm.clone(), strategy);
        println!(
            "scattered {strategy:?}: {:?} (len={})",
            t.elapsed(),
            dest.len()
        );
    }
}

/// [lit-1: 1][repeat-2: 1] should be [repeat-3: 1].
#[test]
fn lit1_before_repeat_same_value() {
    let mut col = Column::<Option<u64>>::new();
    let mut mirror = vec![];
    let ops: &[(&str, Option<u64>, usize)] = &[
        ("ins", Some(1), 0),
        ("ins", Some(1), 1),
        ("ins", None, 0),
        ("ins", Some(3), 2),
        ("ins", Some(1), 2),
        ("ins", Some(2), 4),
        ("del", None, 4),
        ("ins", Some(1), 0),
        ("del", None, 1),
    ];
    for &(kind, v, idx) in ops {
        if kind == "del" {
            col.remove(idx);
            mirror.remove(idx);
        } else {
            col.insert(idx, v);
            mirror.insert(idx, v);
        }
    }
    assert_col(&col, &mirror); // [Some(1), Some(1), Some(1), Some(3), Some(1)]
}

/// Regression: split_at_item on repeat(2) could produce adjacent literal
/// runs when the resulting lit-1 was next to an existing literal.
#[test]
fn split_repeat2_adjacent_literal_regression() {
    let values: Vec<Option<u64>> = vec![
        None,
        None,
        Some(2),
        None,
        Some(2),
        None,
        Some(2),
        Some(1),
        Some(1),
        Some(1),
        Some(1),
        Some(3),
        Some(2),
        Some(2),
        Some(1),
        Some(2),
        Some(3),
        Some(2),
        Some(2),
        Some(2),
        Some(2),
        Some(1),
        None,
        None,
        Some(3),
        None,
    ];
    let start_pos = 0usize;

    let mut col = Column::<Option<u64>>::new();
    let mut mirror: Vec<Option<u64>> = vec![];

    for (i, v) in values.iter().enumerate() {
        let idx = std::cmp::min(start_pos + i, mirror.len());
        col.insert(idx, *v);
        mirror.insert(idx, *v);
    }
    assert_col(&col, &mirror);

    let del_pos = std::cmp::min(start_pos, mirror.len().saturating_sub(1));
    let del_count = std::cmp::min(values.len() / 2, mirror.len() - del_pos);
    for _ in 0..del_count {
        if mirror.is_empty() {
            break;
        }
        let idx = std::cmp::min(del_pos, mirror.len() - 1);
        col.remove(idx);
        mirror.remove(idx);
    }
    assert_col(&col, &mirror);
}

// ── Load tests ──────────────────────────────────────────────────────────

#[test]
fn load_bool_alternating_slab_boundary() {
    // Regression: alternating booleans exceeding max_segments caused
    // incorrect values after a slab cut in bool_encode_all_slabs.
    let values: Vec<bool> = vec![
        false, true, false, true, false, true, false, true, false, true, false, true, false, true,
        false, true, false, false,
    ];
    let original = Column::<bool>::from_values(values.clone());
    let bytes = original.save();
    let loaded = Column::<bool>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), values.len());
    for (i, &expected) in values.iter().enumerate() {
        assert_eq!(loaded.get(i), Some(expected), "mismatch at index {i}");
        assert_eq!(
            original.get(i),
            Some(expected),
            "original mismatch at index {i}"
        );
    }
}

#[test]
fn load_empty() {
    let col = Column::<u64>::load(&[]).unwrap();
    assert_eq!(col.len(), 0);
    assert!(col.is_empty());
}

#[test]
fn load_roundtrip_u64() {
    let original = Column::<u64>::from_values(vec![10, 20, 20, 30, 40, 40, 40]);
    let bytes = original.save();
    let loaded = Column::<u64>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), original.len());
    for i in 0..original.len() {
        assert_eq!(loaded.get(i), original.get(i));
    }
}

#[test]
fn load_roundtrip_i64() {
    let original = Column::<i64>::from_values(vec![-5, 0, 100, -1, -1]);
    let bytes = original.save();
    let loaded = Column::<i64>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), original.len());
    for i in 0..original.len() {
        assert_eq!(loaded.get(i), original.get(i));
    }
}

#[test]
fn load_roundtrip_nullable() {
    let original = Column::<Option<u64>>::from_values(vec![Some(1), None, None, Some(3), Some(3)]);
    let bytes = original.save();
    let loaded = Column::<Option<u64>>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), original.len());
    for i in 0..original.len() {
        assert_eq!(loaded.get(i), original.get(i));
    }
}

#[test]
fn load_roundtrip_string() {
    let original =
        Column::<String>::from_values(vec!["hello".into(), "world".into(), "foo".into()]);
    let bytes = original.save();
    let loaded = Column::<String>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), original.len());
    for i in 0..original.len() {
        assert_eq!(loaded.get(i), original.get(i));
    }
}

#[test]
fn load_roundtrip_nullable_string() {
    let original = Column::<Option<String>>::from_values(vec![
        Some("hello".into()),
        None,
        Some("world".into()),
    ]);
    let bytes = original.save();
    let loaded = Column::<Option<String>>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), original.len());
    for i in 0..original.len() {
        assert_eq!(loaded.get(i), original.get(i));
    }
}

#[test]
fn load_roundtrip_bytes() {
    let original = Column::<Vec<u8>>::from_values(vec![vec![1, 2, 3], vec![4, 5], vec![6]]);
    let bytes = original.save();
    let loaded = Column::<Vec<u8>>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), original.len());
    for i in 0..original.len() {
        assert_eq!(loaded.get(i), original.get(i));
    }
}

#[test]
fn load_roundtrip_bool() {
    let original = Column::<bool>::from_values(vec![true, true, false, false, true, false]);
    let bytes = original.save();
    let loaded = Column::<bool>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), original.len());
    for i in 0..original.len() {
        assert_eq!(loaded.get(i), original.get(i));
    }
}

#[test]
fn load_roundtrip_bool_all_true() {
    let original = Column::<bool>::from_values(vec![true; 100]);
    let bytes = original.save();
    let loaded = Column::<bool>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), 100);
    for i in 0..100 {
        assert_eq!(loaded.get(i), Some(true));
    }
}

#[test]
fn load_roundtrip_bool_all_false() {
    let original = Column::<bool>::from_values(vec![false; 100]);
    let bytes = original.save();
    let loaded = Column::<bool>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), 100);
    for i in 0..100 {
        assert_eq!(loaded.get(i), Some(false));
    }
}

#[test]
fn load_invalid_utf8_in_string_is_error() {
    // Build a valid bytes column with non-UTF8 data, then try to load as String.
    let col = Column::<Vec<u8>>::from_values(vec![vec![0xFF, 0xFE]]);
    let bytes = col.save();
    let result = Column::<String>::load(&bytes);
    assert!(
        result.is_err(),
        "loading non-UTF8 bytes as Column<String> should fail"
    );
    let err = match result {
        Err(e) => e,
        Ok(_) => panic!("expected error"),
    };
    assert!(
        matches!(err, crate::PackError::InvalidUtf8),
        "expected InvalidUtf8, got: {err:?}"
    );
}

#[test]
fn load_invalid_utf8_in_nullable_string_is_error() {
    let col = Column::<Vec<u8>>::from_values(vec![vec![0xFF, 0xFE]]);
    let bytes = col.save();
    let result = Column::<Option<String>>::load(&bytes);
    assert!(
        result.is_err(),
        "loading non-UTF8 bytes as Column<Option<String>> should fail"
    );
    let err = match result {
        Err(e) => e,
        Ok(_) => panic!("expected error"),
    };
    assert!(
        matches!(err, crate::PackError::InvalidUtf8),
        "expected InvalidUtf8, got: {err:?}"
    );
}

#[test]
fn load_null_in_non_nullable_u64_is_error() {
    let nullable = Column::<Option<u64>>::from_values(vec![Some(1), None, Some(3)]);
    let bytes = nullable.save();
    let result = Column::<u64>::load(&bytes);
    assert!(
        result.is_err(),
        "loading nulls into Column<u64> should fail"
    );
}

#[test]
fn load_null_in_non_nullable_i64_is_error() {
    let nullable = Column::<Option<i64>>::from_values(vec![Some(1), None, Some(3)]);
    let bytes = nullable.save();
    let result = Column::<i64>::load(&bytes);
    assert!(
        result.is_err(),
        "loading nulls into Column<i64> should fail"
    );
}

#[test]
fn load_null_in_non_nullable_string_is_error() {
    let nullable = Column::<Option<String>>::from_values(vec![Some("a".into()), None]);
    let bytes = nullable.save();
    let result = Column::<String>::load(&bytes);
    assert!(
        result.is_err(),
        "loading nulls into Column<String> should fail"
    );
}

#[test]
fn load_null_in_non_nullable_bytes_is_error() {
    let nullable = Column::<Option<Vec<u8>>>::from_values(vec![Some(vec![1]), None]);
    let bytes = nullable.save();
    let result = Column::<Vec<u8>>::load(&bytes);
    assert!(
        result.is_err(),
        "loading nulls into Column<Vec<u8>> should fail"
    );
}

#[test]
fn load_null_in_nullable_is_ok() {
    let nullable = Column::<Option<u64>>::from_values(vec![Some(1), None, Some(3)]);
    let bytes = nullable.save();
    let loaded = Column::<Option<u64>>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), 3);
    assert_eq!(loaded.get(0), Some(Some(1)));
    assert_eq!(loaded.get(1), Some(None));
    assert_eq!(loaded.get(2), Some(Some(3)));
}

#[test]
fn load_truncated_data_is_error() {
    let col = Column::<u64>::from_values(vec![1, 2, 3, 4, 5]);
    let bytes = col.save();
    // Truncate to 1 byte — guaranteed to be mid-value.
    let result = Column::<u64>::load(&bytes[..1]);
    // Should either error or load fewer items — not panic.
    if let Ok(loaded) = &result {
        assert!(loaded.len() < col.len());
    }
}

#[test]
fn load_garbage_data_is_error() {
    let garbage = vec![
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
    ];
    let result = Column::<u64>::load(&garbage);
    assert!(result.is_err());
}

#[test]
fn load_roundtrip_after_mutations() {
    let mut col = Column::<u64>::from_values(vec![10, 20, 30, 40, 50]);
    col.insert(2, 25);
    col.remove(4);
    col.splice(0, 1, [99, 100]);
    let bytes = col.save();
    let loaded = Column::<u64>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), col.len());
    for i in 0..col.len() {
        assert_eq!(loaded.get(i), col.get(i));
    }
}

#[test]
fn load_roundtrip_large() {
    let values: Vec<u64> = (0..10_000).collect();
    let original = Column::<u64>::from_values(values);
    let bytes = original.save();
    let loaded = Column::<u64>::load(&bytes).unwrap();
    assert_eq!(loaded.len(), original.len());
    for i in (0..10_000).step_by(100) {
        assert_eq!(loaded.get(i), original.get(i));
    }
}

proptest! {
    #[test]
    fn load_roundtrip_proptest_u64(values in prop::collection::vec(0u64..1000, 0..500)) {
        let original = Column::<u64>::from_values(values.clone());
        let bytes = original.save();
        let loaded = Column::<u64>::load(&bytes).unwrap();
        prop_assert_eq!(loaded.len(), values.len());
        for (i, v) in values.iter().enumerate() {
            prop_assert_eq!(loaded.get(i), Some(*v));
        }
    }

    #[test]
    fn load_roundtrip_proptest_bool(values in prop::collection::vec(proptest::bool::ANY, 0..500)) {
        let original = Column::<bool>::from_values(values.clone());
        let bytes = original.save();
        let loaded = Column::<bool>::load(&bytes).unwrap();
        prop_assert_eq!(loaded.len(), values.len());
        for (i, v) in values.iter().enumerate() {
            prop_assert_eq!(loaded.get(i), Some(*v));
        }
    }

    #[test]
    fn load_roundtrip_proptest_nullable(
        values in prop::collection::vec(
            prop::option::of(0u64..1000),
            0..500,
        )
    ) {
        let original = Column::<Option<u64>>::from_values(values.clone());
        let bytes = original.save();
        let loaded = Column::<Option<u64>>::load(&bytes).unwrap();
        prop_assert_eq!(loaded.len(), values.len());
        for (i, v) in values.iter().enumerate() {
            prop_assert_eq!(loaded.get(i), Some(*v));
        }
    }
}

// ── Iterator tests ──────────────────────────────────────────────────────────

#[test]
fn iter_empty() {
    let col = Column::<u64>::new();
    assert_eq!(col.iter().count(), 0);
    assert_eq!(col.iter_range(0..0).count(), 0);
    assert_eq!(col.iter_range(0..10).count(), 0);
}

#[test]
fn iter_u64() {
    let vals: Vec<u64> = vec![10, 20, 20, 30, 40, 40, 40, 50];
    let col = Column::<u64>::from_values(vals.clone());
    let got: Vec<u64> = col.iter().collect();
    assert_eq!(got, vals);
}

#[test]
fn iter_bool() {
    let vals = vec![true, true, false, true, false, false, true];
    let col = Column::<bool>::from_values(vals.clone());
    let got: Vec<bool> = col.iter().collect();
    assert_eq!(got, vals);
}

#[test]
fn iter_string() {
    let vals = vec![
        "hello".to_string(),
        "world".to_string(),
        "hello".to_string(),
    ];
    let col = Column::<String>::from_values(vals.clone());
    let got: Vec<&str> = col.iter().collect();
    assert_eq!(got, vec!["hello", "world", "hello"]);
}

#[test]
fn iter_nullable() {
    let vals: Vec<Option<u64>> = vec![Some(1), None, None, Some(2), Some(2), None];
    let col = Column::<Option<u64>>::from_values(vals.clone());
    let got: Vec<Option<u64>> = col.iter().collect();
    assert_eq!(got, vals);
}

#[test]
fn iter_range_basic() {
    let vals: Vec<u64> = (0..100).collect();
    let col = Column::<u64>::from_values(vals.clone());
    let got: Vec<u64> = col.iter_range(10..20).collect();
    assert_eq!(got, (10..20).collect::<Vec<u64>>());
}

#[test]
fn iter_range_full() {
    let vals: Vec<u64> = (0..50).collect();
    let col = Column::<u64>::from_values(vals.clone());
    let got: Vec<u64> = col.iter_range(0..50).collect();
    assert_eq!(got, vals);
}

#[test]
fn iter_range_clamped() {
    let vals: Vec<u64> = (0..10).collect();
    let col = Column::<u64>::from_values(vals.clone());
    let got: Vec<u64> = col.iter_range(5..100).collect();
    assert_eq!(got, (5..10).collect::<Vec<u64>>());
}

#[test]
fn iter_range_empty() {
    let vals: Vec<u64> = (0..10).collect();
    let col = Column::<u64>::from_values(vals);
    assert_eq!(col.iter_range(5..5).count(), 0);
    #[allow(clippy::reversed_empty_ranges)]
    {
        assert_eq!(col.iter_range(7..3).count(), 0);
    }
}

#[test]
fn iter_range_bool() {
    let vals: Vec<bool> = (0..100).map(|i| i % 3 == 0).collect();
    let col = Column::<bool>::from_values(vals.clone());
    let got: Vec<bool> = col.iter_range(20..40).collect();
    assert_eq!(got, vals[20..40]);
}

#[test]
fn iter_exact_size() {
    let col = Column::<u64>::from_values((0..50).collect());
    let iter = col.iter();
    assert_eq!(iter.len(), 50);
    let iter = col.iter_range(10..30);
    assert_eq!(iter.len(), 20);
}

#[test]
fn iter_multi_slab() {
    // Use small max_segments to force multiple slabs
    let vals: Vec<u64> = (0..200).map(|i| i * 7 % 100).collect();
    let col = Column::<u64>::from_values_with_max_segments(vals.clone(), 4);
    assert!(col.slab_count() > 1, "should have multiple slabs");
    let got: Vec<u64> = col.iter().collect();
    assert_eq!(got, vals);
}

#[test]
fn iter_range_multi_slab() {
    let vals: Vec<u64> = (0..200).map(|i| i * 7 % 100).collect();
    let col = Column::<u64>::from_values_with_max_segments(vals.clone(), 4);
    assert!(col.slab_count() > 1);
    let got: Vec<u64> = col.iter_range(50..150).collect();
    assert_eq!(got, vals[50..150]);
}

// ── nth() tests ─────────────────────────────────────────────────────────────

#[test]
fn nth_within_repeat_run() {
    // 10k zeros = one repeat run — nth should skip in O(1)
    let vals: Vec<u64> = vec![42; 10_000];
    let col = Column::<u64>::from_values(vals);
    assert_eq!(col.iter().nth(5_000), Some(42));
    assert_eq!(col.iter().nth(9_999), Some(42));
    assert_eq!(col.iter().nth(10_000), None);
}

#[test]
fn nth_across_runs() {
    // Alternating runs: 100 zeros, 100 ones, 100 twos, ...
    let vals: Vec<u64> = (0..10).flat_map(|v| vec![v; 100]).collect();
    let col = Column::<u64>::from_values(vals.clone());
    assert_eq!(col.iter().next(), Some(0));
    // nth(99) = last zero
    assert_eq!(col.iter().nth(99), Some(0));
    // nth(100) = first one
    assert_eq!(col.iter().nth(100), Some(1));
    // nth(550) = middle of run 5
    assert_eq!(col.iter().nth(550), Some(5));
    // nth(999) = last item
    assert_eq!(col.iter().nth(999), Some(9));
}

#[test]
fn nth_across_slabs() {
    // Force many slabs with small max_segments, use alternating runs
    let vals: Vec<u64> = (0..200).flat_map(|v| vec![v; 50]).collect();
    let col = Column::<u64>::from_values_with_max_segments(vals.clone(), 4);
    assert!(col.slab_count() > 5, "should have many slabs");
    for &n in &[0, 100, 1000, 5000, 9999] {
        assert_eq!(col.iter().nth(n), Some(vals[n]), "mismatch at nth({n})");
    }
}

#[test]
fn nth_from_iter_range() {
    let vals: Vec<u64> = (0..100).flat_map(|v| vec![v; 100]).collect();
    let col = Column::<u64>::from_values(vals.clone());
    // iter_range(2000..).nth(500) = vals[2500]
    assert_eq!(col.iter_range(2000..col.len()).nth(500), Some(vals[2500]));
    // iter_range(2000..).nth(7999) = vals[9999]
    assert_eq!(col.iter_range(2000..col.len()).nth(7999), Some(vals[9999]));
    // iter_range(2000..).nth(8000) = None (out of range)
    assert_eq!(col.iter_range(2000..col.len()).nth(8000), None);
}

#[test]
fn nth_bool() {
    let vals: Vec<bool> = (0..1000).map(|i| i % 100 < 50).collect();
    let col = Column::<bool>::from_values(vals.clone());
    assert_eq!(col.iter().next(), Some(vals[0]));
    assert_eq!(col.iter().nth(49), Some(vals[49]));
    assert_eq!(col.iter().nth(50), Some(vals[50]));
    assert_eq!(col.iter().nth(500), Some(vals[500]));
    assert_eq!(col.iter().nth(999), Some(vals[999]));
}

#[test]
fn nth_nullable() {
    let vals: Vec<Option<u64>> = (0..100)
        .map(|i| if i % 3 == 0 { None } else { Some(i) })
        .collect();
    let col = Column::<Option<u64>>::from_values(vals.clone());
    for &n in &[0, 1, 2, 3, 50, 99] {
        assert_eq!(col.iter().nth(n), Some(vals[n]), "mismatch at nth({n})");
    }
}

#[test]
fn nth_sequential_calls() {
    // nth() should compose: iter.nth(5) then iter.nth(3) = items[5], items[9]
    let vals: Vec<u64> = (0..100).collect();
    let col = Column::<u64>::from_values(vals);
    let mut iter = col.iter();
    assert_eq!(iter.nth(5), Some(5)); // consumes 0..=5, next is 6
    assert_eq!(iter.nth(3), Some(9)); // skips 6,7,8, returns 9
    assert_eq!(iter.next(), Some(10)); // returns 10
    assert_eq!(iter.len(), 89); // 100 - 11 consumed
}

/// Test next_run across a slab boundary where the next slab starts with a
/// different value.  The cross-slab merge in Iter::next_run peeks the first
/// run of the next slab.  If it doesn't match, the decoder must be reset so
/// subsequent next()/next_run() calls read the correct data.
#[test]
fn next_run_cross_slab_mismatch_resets_decoder() {
    // Build a multi-slab column: slab 1 ends with 5s, slab 2 starts with 7s.
    // Use small max_segments to force multiple slabs.
    let mut vals: Vec<u64> = vec![5; 10];
    vals.extend(vec![7; 10]);
    vals.extend(vec![5; 10]);
    let col = Column::<u64>::from_values_with_max_segments(vals.clone(), 2);
    assert!(col.slab_count() > 1, "need multiple slabs for this test");

    // Iterate using next_run and collect values, then compare with next().
    let run_vals: Vec<u64> = {
        let mut iter = col.iter();
        let mut result = Vec::new();
        while let Some(run) = iter.next_run() {
            for _ in 0..run.count {
                result.push(run.value);
            }
        }
        result
    };
    assert_eq!(
        run_vals, vals,
        "next_run should produce same values as direct iteration"
    );

    // Also verify by mixing next() and next_run() calls.
    let mut iter = col.iter();
    // Consume first few with next()
    for (i, val) in vals[..8].iter().enumerate() {
        assert_eq!(iter.next(), Some(*val), "next() at {}", i);
    }
    // Now next_run() should get the rest of the 5s run (2 items),
    // NOT merge into the 7s from the next slab.
    let run = iter.next_run().unwrap();
    assert_eq!(run.value, 5);
    assert_eq!(
        run.count, 2,
        "should get remaining 2 fives, not merge across slab"
    );

    // The next call should yield 7s from the second slab.
    let next_val = iter.next().unwrap();
    assert_eq!(next_val, 7, "after consuming 5s run, next item should be 7");

    // Verify remaining iteration is correct.
    // We consumed 8 via next(), 2 via next_run(), 1 via next(). Items 0..11 gone.
    let remaining: Vec<u64> = iter.collect();
    assert_eq!(
        remaining,
        vals[11..],
        "remaining values after mixed iteration"
    );
}

// ── PrefixIter::nth branch coverage ──────────────────────────────────────────

/// Helper: build a multi-slab PrefixColumn<u64> and collect all (prefix, value)
/// via next() as the ground truth.
fn prefix_ground_truth(vals: &[u64], max_seg: usize) -> (PrefixColumn<u64>, Vec<(u128, u64)>) {
    let mut col = PrefixColumn::<u64>::with_max_segments(max_seg);
    for &v in vals {
        col.push(v);
    }
    // Owned (total, value) tuples — a Vec<PrefixedValue> would borrow `col`.
    let all: Vec<(u128, u64)> = col.iter().map(tv).collect();
    assert_eq!(all.len(), vals.len());
    (col, all)
}

/// `(total, value)` view of a [`PrefixedValue`] for comparison against
/// owned ground-truth tuples.
fn tv(pv: crate::PrefixedValue<'_, u64>) -> (u128, u64) {
    (pv.total(), pv.value)
}

#[allow(clippy::iter_nth_zero)]
/// nth: branch 1 — n >= items_left → returns None, exhausts iterator.
#[test]
fn prefix_nth_past_end() {
    let col = PrefixColumn::<u64>::from_values(vec![1, 2, 3]);
    let mut iter = col.iter();
    assert!(iter.nth(3).is_none(), "nth(3) on 3-item column");
    assert_eq!(iter.items_left(), 0);
    assert!(iter.next().is_none(), "exhausted after nth past end");

    // Also: nth(0) on empty range
    let mut iter = col.iter_range(5..5);
    assert!(iter.nth(0).is_none());
}

#[allow(clippy::iter_nth_zero)]
/// nth: branch 2 — n < slab_remaining → fast path within current slab.
#[test]
fn prefix_nth_fast_path_within_slab() {
    let col = PrefixColumn::<u64>::from_values(vec![1, 2, 3, 4, 5]);
    let all: Vec<_> = col.iter().collect();

    // nth(0) == next()
    let mut iter = col.iter();
    assert_eq!(iter.nth(0).unwrap(), all[0]);
    assert_eq!(iter.next().unwrap(), all[1]);

    // nth(2) skips 2 items
    let mut iter = col.iter();
    assert_eq!(iter.nth(2).unwrap(), all[2]);
    assert_eq!(iter.next().unwrap(), all[3]);

    // nth to last item
    let mut iter = col.iter();
    assert_eq!(iter.nth(4).unwrap(), all[4]);
    assert!(iter.next().is_none());
}

/// nth: branch 2 — fast path after partial consumption (next then nth).
#[test]
fn prefix_nth_fast_path_after_next() {
    let col = PrefixColumn::<u64>::from_values(vec![10, 20, 30, 40, 50]);
    let all: Vec<_> = col.iter().collect();

    let mut iter = col.iter();
    assert_eq!(iter.next().unwrap(), all[0]);
    assert_eq!(iter.nth(1).unwrap(), all[2]); // skip 1, land on [2]
    assert_eq!(iter.next().unwrap(), all[3]);
}

/// nth: branch 3 — n >= slab_remaining → BIT traversal across slabs.
#[test]
fn prefix_nth_bit_traversal() {
    let vals: Vec<u64> = (1..=30).collect();
    let (col, all) = prefix_ground_truth(&vals, 2);
    assert!(col.values().slab_count() > 1, "need multi-slab");

    // nth that crosses slab boundary
    let mut iter = col.iter();
    let mid = all.len() / 2;
    assert_eq!(tv(iter.nth(mid).unwrap()), all[mid]);
    assert_eq!(tv(iter.next().unwrap()), all[mid + 1]);

    // nth to last item via BIT
    let mut iter = col.iter();
    let last = all.len() - 1;
    assert_eq!(tv(iter.nth(last).unwrap()), all[last]);
    assert!(iter.next().is_none());
}

/// nth: branch 3a — BIT traversal finds si >= slabs.len() → None.
#[test]
fn prefix_nth_bit_out_of_bounds() {
    let vals: Vec<u64> = (1..=20).collect();
    let (col, _all) = prefix_ground_truth(&vals, 2);

    // Restrict range then try nth past it
    let mut iter = col.iter_range(0..10);
    assert!(iter.nth(10).is_none());
    assert_eq!(iter.items_left(), 0);
}

/// nth: verify prefix values match next()-based ground truth for every position.
#[test]
fn prefix_nth_exhaustive_vs_next() {
    let vals: Vec<u64> = vec![3, 0, 1, 0, 2, 0, 1, 5, 0, 0, 4, 0, 1, 2, 3];
    let (col, all) = prefix_ground_truth(&vals, 3);

    for (i, expected) in all.iter().enumerate() {
        let result = col.iter().nth(i);
        assert_eq!(tv(result.unwrap()), *expected, "nth({}) mismatch", i);
    }
    assert!(col.iter().nth(vals.len()).is_none());
}

// ── PrefixIter::shift_next branch coverage ───────────────────────────────────

/// shift_next: branch 1 — empty range → None.
#[test]
fn prefix_shift_next_empty_range() {
    let col = PrefixColumn::<u64>::from_values(vec![1, 2, 3]);
    let mut iter = col.iter();
    assert!(iter.shift_next(2..2).is_none());
    // iterator now spent
    assert!(iter.next().is_none());
}

/// shift_next: branch 2 — normal case, from start.
#[test]
fn prefix_shift_next_from_start() {
    let col = PrefixColumn::<u64>::from_values(vec![1, 2, 3, 4, 5]);
    let all: Vec<_> = col.iter().collect();

    let mut iter = col.iter();
    let first = iter.shift_next(0..5).unwrap();
    assert_eq!(first, all[0]);
    assert_eq!(iter.items_left(), 4);
}

/// shift_next: branch 2 — skip forward then shift_next.
#[test]
fn prefix_shift_next_skip_forward() {
    let col = PrefixColumn::<u64>::from_values(vec![1, 2, 3, 4, 5]);
    let all: Vec<_> = col.iter().collect();

    let mut iter = col.iter();
    let _ = iter.next(); // pos=1
    let shifted = iter.shift_next(3..5).unwrap();
    assert_eq!(shifted, all[3], "shift_next(3..5) after consuming 1");
    assert_eq!(iter.items_left(), 1);
    assert_eq!(iter.next().unwrap(), all[4]);
    assert!(iter.next().is_none());
}

/// shift_next: consecutive shift_next calls.
#[test]
fn prefix_shift_next_consecutive() {
    let col = PrefixColumn::<u64>::from_values(vec![1, 2, 3, 4, 5, 6, 7, 8]);
    let all: Vec<_> = col.iter().collect();

    let mut iter = col.iter();
    assert_eq!(iter.shift_next(0..8).unwrap(), all[0]);
    assert_eq!(iter.shift_next(3..8).unwrap(), all[3]);
    assert_eq!(iter.shift_next(6..8).unwrap(), all[6]);
    assert_eq!(iter.next().unwrap(), all[7]);
    assert!(iter.next().is_none());
}

/// shift_next: branch 2a — range is valid but column is empty at that range.
#[test]
fn prefix_shift_next_beyond_data() {
    let col = PrefixColumn::<u64>::from_values(vec![1, 2, 3]);
    let mut iter = col.iter();
    // shift_next to a range that starts at the end of the column
    let result = iter.shift_next(3..5);
    assert!(result.is_none(), "no data at position 3");
}

#[allow(clippy::iter_nth_zero)]
/// shift_next then nth — the original automerge bug scenario.
#[test]
fn prefix_shift_next_then_nth() {
    let col = PrefixColumn::<bool>::from_values(vec![true, false, true, false, true, false]);
    let all: Vec<_> = col.iter().collect();

    // shift_next then nth(0)
    let mut iter = col.iter();
    assert_eq!(iter.shift_next(0..6).unwrap(), all[0]);
    assert_eq!(iter.nth(0).unwrap(), all[1]);

    // shift_next to middle, then nth(0)
    let mut iter = col.iter();
    let _ = iter.next();
    assert_eq!(iter.shift_next(2..6).unwrap(), all[2]);
    assert_eq!(iter.nth(0).unwrap(), all[3]);

    // shift_next then nth(1) — skip one
    let mut iter = col.iter();
    assert_eq!(iter.shift_next(0..6).unwrap(), all[0]);
    assert_eq!(iter.nth(1).unwrap(), all[2]);
}

/// shift_next on multi-slab column — exercises BIT-based prefix recomputation.
#[test]
fn prefix_shift_next_multi_slab() {
    let vals: Vec<u64> = (1..=30).collect();
    let (col, all) = prefix_ground_truth(&vals, 2);
    assert!(col.values().slab_count() > 1);

    let mut iter = col.iter();
    // Jump to middle of a later slab
    let mid = 15;
    let shifted = iter.shift_next(mid..30).unwrap();
    assert_eq!(tv(shifted), all[mid], "shift_next to mid of multi-slab");

    // Verify remaining iteration
    let remaining: Vec<_> = iter.map(tv).collect();
    let expected: Vec<_> = all[mid + 1..].to_vec();
    assert_eq!(remaining, expected);
}

proptest! {
    #[test]
    fn iter_proptest_u64(values in prop::collection::vec(0..1000u64, 0..500)) {
        let col = Column::<u64>::from_values(values.clone());
        let got: Vec<u64> = col.iter().collect();
        prop_assert_eq!(&got, &values);
    }

    #[test]
    fn iter_range_proptest_u64(
        values in prop::collection::vec(0..1000u64, 10..500),
        start in 0..10usize,
        len in 0..10usize,
    ) {
        let n = values.len();
        let s = start.min(n);
        let e = (s + len).min(n);
        let col = Column::<u64>::from_values(values.clone());
        let got: Vec<u64> = col.iter_range(s..e).collect();
        prop_assert_eq!(&got, &values[s..e]);
    }

    #[test]
    fn nth_proptest(
        values in prop::collection::vec(0..100u64, 1..500),
        skip in 0..500usize,
    ) {
        let col = Column::<u64>::from_values(values.clone());
        let expected = values.get(skip).copied();
        prop_assert_eq!(col.iter().nth(skip), expected);
    }

    /// Validate prefix/total iteration against a plain running-sum
    /// reference model on random data.
    #[test]
    fn prefix_iter_proptest(values in prop::collection::vec(0..100u64, 1..200)) {
        let v1 = PrefixColumn::<u64>::from_values(values.clone());

        // 1. iter values match the source
        let inner_vals: Vec<u64> = v1.values().iter().collect();
        let prefix_vals: Vec<u64> = v1.iter().map(|pv| pv.value).collect();
        prop_assert_eq!(&inner_vals, &prefix_vals);
        prop_assert_eq!(&inner_vals, &values);

        // 2. totals/prefixes match a running sum
        let mut running: u128 = 0;
        for (i, pv) in v1.iter().enumerate() {
            prop_assert_eq!(pv.prefix(), running, "prefix at {}", i);
            running += values[i] as u128;
            prop_assert_eq!(pv.total(), running, "total at {}", i);
        }

        // 3. iter_range totals carry the absolute prefix
        let n = values.len();
        for s in [0, n / 4, n / 2, 3 * n / 4] {
            let e = (s + n / 4).min(n);
            let base: u128 = values[..s].iter().map(|&v| v as u128).sum();
            let mut running = base;
            for (j, pv) in v1.iter_range(s..e).enumerate() {
                running += values[s + j] as u128;
                prop_assert_eq!(pv.total(), running, "range total at {}..{} idx {}", s, e, j);
            }
        }

        // 4. nth matches direct indexing
        for skip in [0, 1, n / 2, n.saturating_sub(1)] {
            if skip < n {
                let pv = v1.iter().nth(skip).unwrap();
                prop_assert_eq!(pv.value, values[skip], "nth({}) value", skip);
                let want: u128 = values[..=skip].iter().map(|&v| v as u128).sum();
                prop_assert_eq!(pv.total(), want, "nth({}) total", skip);
            }
        }
    }

}

// ── LoadOpts tests ─────────────────────────────────────────────────────────

#[test]
fn load_with_empty_data_and_fill_gives_filled_bool() {
    let col =
        Column::<bool>::load_with(&[], LoadOpts::new().with_length(5).with_fill(false)).unwrap();
    assert_eq!(col.len(), 5);
    assert!(col.iter().all(|v| !v));
}

#[test]
fn load_with_empty_data_and_fill_gives_filled_nullable() {
    let col = Column::<Option<u64>>::load_with(&[], LoadOpts::new().with_length(3).with_fill(None))
        .unwrap();
    assert_eq!(col.len(), 3);
    assert!(col.iter().all(|v| v.is_none()));
}

#[test]
fn load_with_empty_data_length_without_fill_errors() {
    let err = Column::<bool>::load_with(&[], LoadOpts::new().with_length(5));
    assert!(matches!(err, Err(crate::PackError::InvalidLength(0, 5))));
}

#[test]
fn load_with_empty_data_and_zero_length() {
    let col = Column::<bool>::load_with(&[], LoadOpts::new().with_length(0)).unwrap();
    assert_eq!(col.len(), 0);
}

#[test]
fn load_with_length_mismatch_errors() {
    let col = Column::<Option<u64>>::from_values(vec![Some(1), Some(2)]);
    let data = col.save();
    let err = Column::<Option<u64>>::load_with(&data, LoadOpts::new().with_length(5));
    assert!(matches!(err, Err(crate::PackError::InvalidLength(2, 5))));
}

#[test]
fn load_with_length_match_succeeds() {
    let col = Column::<Option<u64>>::from_values(vec![Some(1), None, Some(3)]);
    let data = col.save();
    let loaded = Column::<Option<u64>>::load_with(&data, LoadOpts::new().with_length(3)).unwrap();
    assert_eq!(loaded.len(), 3);
    assert_eq!(loaded.get(0), Some(Some(1)));
    assert_eq!(loaded.get(1), Some(None));
    assert_eq!(loaded.get(2), Some(Some(3)));
}

#[test]
fn load_with_no_validation_accepts_all() {
    let col = Column::<Option<u64>>::from_values(vec![Some(1), Some(2), None]);
    let data = col.save();
    let loaded = Column::<Option<u64>>::load(&data).unwrap();
    assert_eq!(loaded.len(), 3);
}

#[test]
fn load_with_length() {
    let col = Column::<Option<u64>>::from_values(vec![Some(1), Some(2), Some(3)]);
    let data = col.save();
    let loaded = Column::<Option<u64>>::load_with(&data, LoadOpts::new().with_length(3)).unwrap();
    assert_eq!(loaded.len(), 3);
}

#[test]
fn load_with_opts_is_copy() {
    let opts = LoadOpts::new().with_length(5).with_fill(false);
    let opts2 = opts; // copy
    let _ = opts; // still usable
    let _ = opts2;
}

#[test]
fn prefix_column_load_with_empty_and_fill() {
    let col = PrefixColumn::<bool>::load_with(&[], LoadOpts::new().with_length(4).with_fill(false))
        .unwrap();
    assert_eq!(col.len(), 4);
    assert!(col.values().iter().all(|v| !v));
}

#[test]
fn prefix_column_load_with_roundtrip() {
    let col = PrefixColumn::<bool>::from_values(vec![true, false, true]);
    let data = col.save();
    let loaded = PrefixColumn::<bool>::load_with(&data, LoadOpts::new().with_length(3)).unwrap();
    assert_eq!(loaded.save(), data);
}

#[test]
fn prefix_column_load_with_length_mismatch() {
    let col = PrefixColumn::<bool>::from_values(vec![true, false]);
    let data = col.save();
    let err = PrefixColumn::<bool>::load_with(&data, LoadOpts::new().with_length(10));
    assert!(err.is_err());
}

#[test]
fn delta_column_load_with_roundtrip() {
    let col = DeltaColumn::<Option<u64>>::from_values(vec![Some(10), None, Some(30)]);
    let data = col.save();
    let loaded = DeltaColumn::<Option<u64>>::load_with(&data, LoadOpts::new()).unwrap();
    assert_eq!(loaded.len(), 3);
    assert_eq!(loaded.get(0), Some(Some(10)));
    assert_eq!(loaded.get(1), Some(None));
    assert_eq!(loaded.get(2), Some(Some(30)));
}

#[test]
fn delta_column_load_with_nullable_empty_fill() {
    let col =
        DeltaColumn::<Option<u64>>::load_with(&[], LoadOpts::new().with_length(5).with_fill(None))
            .unwrap();
    assert_eq!(col.len(), 5);
    for i in 0..5 {
        assert_eq!(col.get(i), Some(None));
    }
}

// ── Cross-slab splice tests ────────────────────────────────────────────────

/// Build a multi-slab column with small max_segments.
fn multi_slab_col(vals: &[u64], max_seg: usize) -> Column<u64> {
    Column::<u64>::from_values_with_max_segments(vals.to_vec(), max_seg)
}

#[test]
fn cross_slab_delete_middle() {
    // 10 literal values with max_segments=4 → multiple slabs.
    let vals: Vec<u64> = (0..10).collect();
    let mut col = multi_slab_col(&vals, 4);
    assert!(col.slab_count() > 1, "need multiple slabs");
    // Delete across a slab boundary.
    col.splice(3, 4, std::iter::empty::<u64>());
    let expected: Vec<u64> = vec![0, 1, 2, 7, 8, 9];
    assert_col(&col, &expected);
}

#[test]
fn cross_slab_delete_to_end() {
    let vals: Vec<u64> = (0..10).collect();
    let mut col = multi_slab_col(&vals, 4);
    col.splice(6, 4, std::iter::empty::<u64>());
    let expected: Vec<u64> = (0..6).collect();
    assert_col(&col, &expected);
}

#[test]
fn cross_slab_delete_from_start() {
    let vals: Vec<u64> = (0..10).collect();
    let mut col = multi_slab_col(&vals, 4);
    col.splice(0, 5, std::iter::empty::<u64>());
    let expected: Vec<u64> = (5..10).collect();
    assert_col(&col, &expected);
}

#[test]
fn cross_slab_replace() {
    let vals: Vec<u64> = (0..10).collect();
    let mut col = multi_slab_col(&vals, 4);
    col.splice(3, 4, [99, 88]);
    let expected: Vec<u64> = vec![0, 1, 2, 99, 88, 7, 8, 9];
    assert_col(&col, &expected);
}

#[test]
fn cross_slab_delete_all() {
    let vals: Vec<u64> = (0..10).collect();
    let mut col = multi_slab_col(&vals, 4);
    col.splice(0, 10, std::iter::empty::<u64>());
    assert_eq!(col.len(), 0);
}

#[test]
fn cross_slab_fuzz_regression() {
    // Replay seed 799 from cross_slab_fuzz
    use rand::{RngExt, SeedableRng};
    let mut r = rand::rngs::SmallRng::seed_from_u64(799);

    let n = r.random_range(0u32..20) as usize + 5;
    let vals: Vec<u64> = (0..n).map(|_| r.random_range(0u64..5)).collect();
    let max_seg = r.random_range(0u32..6) as usize + 3;
    let mut col = multi_slab_col(&vals, max_seg);
    let mut mirror = vals.clone();

    for op in 0..10 {
        let len = col.len();
        if len == 0 {
            break;
        }
        let idx = r.random_range(0..len);
        let max_del = (len - idx).min(5);
        let del = r.random_range(0..max_del + 1);
        let ins_count = r.random_range(0u32..4) as usize;
        let new_vals: Vec<u64> = (0..ins_count).map(|_| r.random_range(0u64..5)).collect();

        eprintln!(
            "op={op} len={len} splice({idx}, {del}, {new_vals:?}) slabs={} info={:?}",
            col.slab_count(),
            ()
        );
        col.splice(idx, del, new_vals.iter().copied());
        mirror.splice(idx..idx + del, new_vals);
        assert_eq!(col.to_vec(), mirror, "mismatch at op {op}");
    }
}

#[test]
fn cross_slab_fuzz() {
    use rand::{RngExt, SeedableRng};
    for seed in 0..1000u64 {
        let mut r = rand::rngs::SmallRng::seed_from_u64(seed);
        let round = seed;
        let n = r.random_range(0u32..20) as usize + 5;
        let vals: Vec<u64> = (0..n).map(|_| r.random_range(0u64..5)).collect();
        let max_seg = r.random_range(0u32..6) as usize + 3;
        let mut col = multi_slab_col(&vals, max_seg);
        let mut mirror = vals.clone();

        // Perform 10 random operations.
        for op in 0..10 {
            let len = col.len();
            if len == 0 {
                break;
            }
            let idx = r.random_range(0..len);
            let max_del = (len - idx).min(5);
            let del = r.random_range(0..max_del + 1);
            let ins_count = r.random_range(0u32..4) as usize;
            let new_vals: Vec<u64> = (0..ins_count).map(|_| r.random_range(0u64..5)).collect();

            col.splice(idx, del, new_vals.iter().copied());
            mirror.splice(idx..idx + del, new_vals.clone());
            if col.len() != mirror.len() || col.to_vec() != mirror {
                panic!(
                    "cross_slab_fuzz FAILED round={round} op={op}\n\
                     initial vals={vals:?} max_seg={max_seg}\n\
                     splice(idx={idx}, del={del}, ins={new_vals:?})\n\
                     col={:?} (slabs={} info={:?})\n\
                     mirror={mirror:?}",
                    col.to_vec(),
                    col.slab_count(),
                    (),
                );
            }
        }
    }
}

// ── Aggressive fuzz tests ──────────────────────────────────────────────────
//
// Run splice at every position with insert/delete/replace of 1/10/100 items,
// validating the full column invariants after each operation.
// Marked #[ignore] — run with `cargo test -- --ignored fuzz_`.

use crate::encoding::ColumnEncoding;

/// Validate every invariant on a Column<T>:
/// - total_len matches sum of slab lens
/// - no empty slabs (when column has items)
/// - no slab exceeds max_segments
/// - each slab's encoding is valid (len, segments match wire data)
/// - BIT is correct (matches rebuild from scratch)
fn validate_column<T: crate::ColumnValueRef>(col: &Column<T>)
where
    for<'a> T::Get<'a>: std::fmt::Debug,
{
    let max_segments = col.max_segments;

    let sum_len: usize = col.slabs.iter().map(|s| s.len).sum();
    assert_eq!(
        col.total_len, sum_len,
        "total_len mismatch: stored={} sum={sum_len}",
        col.total_len,
    );

    for (i, slab) in col.slabs.iter().enumerate() {
        assert!(
            slab.segments <= max_segments,
            "slab {i}: segments={} exceeds max_segments={max_segments}",
            slab.segments
        );
        let info = T::Encoding::<crate::Leb128>::validate_encoding(&slab.data)
            .unwrap_or_else(|e| panic!("slab {i} encoding invalid: {e}"));
        assert_eq!(slab.len, info.len, "slab {i}: len mismatch");
        assert_eq!(slab.segments, info.segments, "slab {i}: segments mismatch");
    }

    // BIT correctness check removed — Column no longer uses a Fenwick BIT
    // (replaced by B-tree index).  Equivalent invariant now covered by the
    // index's own invariants checked during splice.
}

fn validate_rle_column<T>(col: &Column<T>)
where
    T: crate::RleValue + crate::ColumnValueRef<Encoding<crate::Leb128> = RleEncoding<T>>,
    for<'a> T::Get<'a>: std::fmt::Debug,
{
    validate_column(col);
    for (i, slab) in col.slabs.iter().enumerate() {
        let expected = compute_rle_tail::<T, crate::Leb128>(&slab.data);
        assert_eq!(
            slab.tail.lit_tail, expected.lit_tail,
            "slab {i}: tail.lit_tail mismatch"
        );
        assert_eq!(
            slab.tail.bytes, expected.bytes,
            "slab {i}: tail.bytes mismatch"
        );
    }
}

fn validate_bool_column(col: &Column<bool>) {
    validate_column(col);
}

#[test]
fn fuzz_bool_splice_exhaustive() {
    use rand::{rng, RngExt};
    let mut r = rng();

    let n = 200;
    let initial: Vec<bool> = (0..n).map(|_| r.random()).collect();

    let ops: &[(usize, usize)] = &[
        (0, 1),
        (0, 10),
        (0, 100),
        (1, 0),
        (10, 0),
        (100, 0),
        (1, 1),
        (10, 10),
        (100, 100),
    ];

    for &(del_count, ins_count) in ops {
        let col = Column::<bool>::from_values_with_max_segments(initial.clone(), 8);
        validate_bool_column(&col);

        let max_pos = if del_count == 0 {
            col.len() + 1
        } else {
            col.len().saturating_sub(del_count) + 1
        };

        for pos in 0..max_pos {
            let mut c = col.clone();
            let new_vals: Vec<bool> = (0..ins_count).map(|_| r.random()).collect();
            let del = del_count.min(c.len() - pos);
            c.splice(pos, del, new_vals.iter().copied());
            validate_bool_column(&c);
            // Self-consistency is not correctness: a slab that duplicated
            // a run is entirely self-consistent. Compare to a model.
            let mut model = initial.clone();
            model.splice(pos..pos + del, new_vals.iter().copied());
            assert_eq!(
                c.len(),
                model.len(),
                "len after splice(pos={pos}, del={del}, ins={})",
                new_vals.len()
            );
            assert_eq!(
                c.iter().collect::<Vec<_>>(),
                model,
                "contents after splice(pos={pos}, del={del}, ins={})",
                new_vals.len()
            );
        }
    }
}

#[test]
fn fuzz_option_u64_splice_exhaustive() {
    use rand::{rng, RngExt};
    let mut r = rng();

    let choices: [Option<u64>; 5] = [None, Some(1), Some(2), Some(3), Some(4)];
    let n = 200;
    let initial: Vec<Option<u64>> = (0..n)
        .map(|_| choices[r.random_range(0..choices.len())])
        .collect();

    let ops: &[(usize, usize)] = &[
        (0, 1),
        (0, 10),
        (0, 100),
        (1, 0),
        (10, 0),
        (100, 0),
        (1, 1),
        (10, 10),
        (100, 100),
    ];

    for &(del_count, ins_count) in ops {
        let col = Column::<Option<u64>>::from_values_with_max_segments(initial.clone(), 8);
        validate_rle_column(&col);

        let max_pos = if del_count == 0 {
            col.len() + 1
        } else {
            col.len().saturating_sub(del_count) + 1
        };

        for pos in 0..max_pos {
            let mut c = col.clone();
            let new_vals: Vec<Option<u64>> = (0..ins_count)
                .map(|_| choices[r.random_range(0..choices.len())])
                .collect();
            let del = del_count.min(c.len() - pos);
            let mut model = initial.clone();
            model.splice(pos..pos + del, new_vals.iter().copied());
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                c.splice(pos, del, new_vals.clone());
                validate_rle_column(&c);
                // Self-consistency is not correctness — compare to a model.
                assert_eq!(c.len(), model.len(), "len");
                assert_eq!(c.iter().collect::<Vec<_>>(), model, "contents");
            }));
            if result.is_err() {
                panic!(
                    "FAILED: del_count={del_count} ins_count={ins_count} pos={pos} del={del}\n  new_vals={new_vals:?}\n  col_len={} slabs={} info={:?}",
                    col.len(), col.slab_count(), ()
                );
            }
        }
    }
}

#[test]
fn save_to_multi_column_concatenation() {
    use rand::{rng, RngExt};
    let mut r = rng();

    // Build columns of different types with random data.
    let n = 1000;

    let u64_col = Column::<u64>::from_values_with_max_segments(
        (0..n).map(|_| r.random_range(0..100u64)).collect(),
        16,
    );
    let opt_col = Column::<Option<u64>>::from_values_with_max_segments(
        (0..n)
            .map(|_| {
                if r.random_range(0..5u32) == 0 {
                    None
                } else {
                    Some(r.random_range(0..5u64))
                }
            })
            .collect(),
        16,
    );
    let bool_col =
        Column::<bool>::from_values_with_max_segments((0..n).map(|_| r.random()).collect(), 16);
    let str_col = Column::<String>::from_values_with_max_segments(
        (0..n)
            .map(|i| ["alpha", "beta", "gamma", "delta"][i % 4].to_string())
            .collect(),
        16,
    );

    // save_to into a shared buffer, collecting ranges.
    let mut buf = Vec::new();
    let r_u64 = u64_col.save_to(&mut buf);
    let r_opt = opt_col.save_to(&mut buf);
    let r_bool = bool_col.save_to(&mut buf);
    let r_str = str_col.save_to(&mut buf);

    // Individual saves.
    let s_u64 = u64_col.save();
    let s_opt = opt_col.save();
    let s_bool = bool_col.save();
    let s_str = str_col.save();

    // Each range matches the individual save.
    assert_eq!(&buf[r_u64.clone()], &s_u64[..], "u64 range mismatch");
    assert_eq!(&buf[r_opt.clone()], &s_opt[..], "opt range mismatch");
    assert_eq!(&buf[r_bool.clone()], &s_bool[..], "bool range mismatch");
    assert_eq!(&buf[r_str.clone()], &s_str[..], "str range mismatch");

    // Concatenation matches.
    let mut expected = Vec::new();
    expected.extend_from_slice(&s_u64);
    expected.extend_from_slice(&s_opt);
    expected.extend_from_slice(&s_bool);
    expected.extend_from_slice(&s_str);
    assert_eq!(buf, expected, "concatenated buffer mismatch");

    // Ranges are contiguous and non-overlapping.
    assert_eq!(r_u64.start, 0);
    assert_eq!(r_u64.end, r_opt.start);
    assert_eq!(r_opt.end, r_bool.start);
    assert_eq!(r_bool.end, r_str.start);
    assert_eq!(r_str.end, buf.len());

    // Roundtrip: load each range back and verify values.
    let loaded_u64 = Column::<u64>::load(&buf[r_u64]).unwrap();
    assert_eq!(loaded_u64.to_vec(), u64_col.to_vec(), "u64 roundtrip");

    let loaded_opt = Column::<Option<u64>>::load(&buf[r_opt]).unwrap();
    assert_eq!(loaded_opt.to_vec(), opt_col.to_vec(), "opt roundtrip");

    let loaded_bool = Column::<bool>::load(&buf[r_bool]).unwrap();
    assert_eq!(loaded_bool.to_vec(), bool_col.to_vec(), "bool roundtrip");

    let loaded_str = Column::<String>::load(&buf[r_str]).unwrap();
    assert_eq!(loaded_str.to_vec(), str_col.to_vec(), "str roundtrip");
}

// ── Edge case: splice at literal/repeat boundaries ──────────────────────────

#[test]
fn splice_at_literal_repeat_boundary() {
    // [1, 2, 3, 3, 3] — literal [1,2] then repeat [3,3,3]
    // Splice at every position with insert, delete, and replace.
    let initial = vec![1u64, 2, 3, 3, 3];
    let col = Column::<u64>::from_values_with_max_segments(initial.clone(), 8);
    validate_rle_column(&col);

    for pos in 0..=initial.len() {
        // Insert at boundary
        let mut c = col.clone();
        c.insert(pos, 99u64);
        validate_rle_column(&c);
        assert_eq!(c.len(), initial.len() + 1);

        // Insert the same value as what's at the boundary
        if pos < initial.len() {
            let mut c = col.clone();
            c.insert(pos, initial[pos]);
            validate_rle_column(&c);
        }
    }

    for pos in 0..initial.len() {
        // Delete at boundary
        let mut c = col.clone();
        c.remove(pos);
        validate_rle_column(&c);
        assert_eq!(c.len(), initial.len() - 1);

        // Replace with same value
        let mut c = col.clone();
        c.splice(pos, 1, [initial[pos]]);
        validate_rle_column(&c);
        assert_eq!(c.to_vec(), initial);

        // Replace with different value
        let mut c = col.clone();
        c.splice(pos, 1, [99u64]);
        validate_rle_column(&c);
    }
}

#[test]
fn splice_at_repeat_then_literal_boundary() {
    // [5, 5, 5, 1, 2, 3] — repeat [5,5,5] then literal [1,2,3]
    let initial = vec![5u64, 5, 5, 1, 2, 3];
    let col = Column::<u64>::from_values_with_max_segments(initial.clone(), 8);
    validate_rle_column(&col);

    for pos in 0..=initial.len() {
        let mut c = col.clone();
        c.insert(pos, 99u64);
        validate_rle_column(&c);

        // Insert the repeat value at the boundary (index 3)
        let mut c = col.clone();
        c.insert(pos, 5u64);
        validate_rle_column(&c);
    }

    for pos in 0..initial.len() {
        let mut c = col.clone();
        c.remove(pos);
        validate_rle_column(&c);
    }
}

#[test]
fn splice_insert_same_value_at_literal_repeat_junction() {
    // Specifically insert the repeat value right at the junction.
    // [1, 2, 3, 3, 3] — insert 3 at index 2 (last literal, same as repeat value)
    let initial = vec![1u64, 2, 3, 3, 3];
    let mut col = Column::<u64>::from_values_with_max_segments(initial, 8);
    col.insert(2, 3u64);
    validate_rle_column(&col);
    assert_eq!(col.to_vec(), vec![1u64, 2, 3, 3, 3, 3]);

    // Insert 2 at index 3 — splits the repeat, value matches last literal
    let initial = vec![1u64, 2, 3, 3, 3];
    let mut col = Column::<u64>::from_values_with_max_segments(initial, 8);
    col.insert(3, 2u64);
    validate_rle_column(&col);
    assert_eq!(col.to_vec(), vec![1u64, 2, 3, 2, 3, 3]);
}

// ── Edge case: try_merge_range with multiple small slabs ────────────────────

#[test]
fn try_merge_range_multiple_merges() {
    // Create a column with very small max_segments to get many slabs,
    // then do a splice that produces overflow, triggering merge.
    let initial: Vec<u64> = (0..50).collect();
    let mut col = Column::<u64>::from_values_with_max_segments(initial.clone(), 4);
    validate_rle_column(&col);
    let slab_count_before = col.slab_count();
    assert!(slab_count_before > 5, "need many slabs for this test");

    // Big insert in the middle — will overflow and trigger merges
    let new_vals: Vec<u64> = (100..120).collect();
    col.splice(25, 0, new_vals.clone());
    validate_rle_column(&col);

    let mut expected = initial.clone();
    expected.splice(25..25, new_vals);
    assert_eq!(col.to_vec(), expected);
}

#[test]
fn try_merge_range_delete_across_slabs() {
    // Delete across multiple slab boundaries, triggering cross-slab delete + merge.
    let initial: Vec<u64> = (0..100).collect();
    let mut col = Column::<u64>::from_values_with_max_segments(initial.clone(), 4);
    validate_rle_column(&col);

    // Delete a large range spanning multiple slabs
    col.splice(10, 30, std::iter::empty::<u64>());
    validate_rle_column(&col);

    let mut expected = initial;
    expected.splice(10..40, []);
    assert_eq!(col.to_vec(), expected);
}

#[test]
fn try_merge_range_replace_across_slabs() {
    // Replace across slab boundaries: delete many, insert many.
    let initial: Vec<u64> = (0..80).map(|i| i % 7).collect();
    let mut col = Column::<u64>::from_values_with_max_segments(initial.clone(), 4);
    validate_rle_column(&col);

    let new_vals: Vec<u64> = (200..215).collect();
    col.splice(20, 25, new_vals.clone());
    validate_rle_column(&col);

    let mut expected = initial;
    expected.splice(20..45, new_vals);
    assert_eq!(col.to_vec(), expected);
}

// ── Edge case: overflow at postfix boundary ─────────────────────────────────

#[test]
fn splice_overflow_at_postfix_boundary() {
    // Insert enough values that overflow happens right when the postfix
    // needs to be attached. Use small max_segments.
    let initial = vec![1u64, 2, 3, 4, 5, 6, 7, 8];
    let col = Column::<u64>::from_values_with_max_segments(initial.clone(), 4);
    validate_rle_column(&col);

    // Insert in the middle of a slab — the postfix needs to go on the overflow slab.
    let new_vals: Vec<u64> = (10..20).collect();
    for pos in 0..=initial.len() {
        let mut c = col.clone();
        c.splice(pos, 0, new_vals.clone());
        validate_rle_column(&c);

        let mut expected = initial.clone();
        expected.splice(pos..pos, new_vals.clone());
        assert_eq!(c.to_vec(), expected);
    }
}

#[test]
fn splice_overflow_with_postfix_in_literal() {
    // Postfix falls inside a literal run during overflow.
    let initial = vec![1u64, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    let mut col = Column::<u64>::from_values_with_max_segments(initial.clone(), 4);
    validate_rle_column(&col);

    // Delete from middle of a literal and insert many
    let new_vals: Vec<u64> = (50..60).collect();
    col.splice(3, 2, new_vals.clone());
    validate_rle_column(&col);

    let mut expected = initial;
    expected.splice(3..5, new_vals);
    assert_eq!(col.to_vec(), expected);
}

// ── Edge case: LonePlusLit postfix ──────────────────────────────────────────

#[test]
fn splice_lone_plus_lit_postfix() {
    // [7, 7, 7, 1, 2, 3] — delete index 1, leaving [7, 7, 1, 2, 3].
    // The postfix after deleting inside the repeat: count=1 of 7, followed by lit [1, 2, 3].
    // This should trigger LonePlusLit if the repeat remainder is 1 and next is literal.
    let initial = vec![7u64, 7, 7, 1, 2, 3];
    let mut col = Column::<u64>::from_values_with_max_segments(initial.clone(), 16);
    validate_rle_column(&col);

    col.splice(1, 1, std::iter::empty::<u64>());
    validate_rle_column(&col);
    assert_eq!(col.to_vec(), vec![7u64, 7, 1, 2, 3]);

    // Delete 2 from middle of repeat, leaving lone 7 + lit
    let initial = vec![7u64, 7, 7, 1, 2, 3];
    let mut col = Column::<u64>::from_values_with_max_segments(initial, 16);
    col.splice(0, 2, std::iter::empty::<u64>());
    validate_rle_column(&col);
    assert_eq!(col.to_vec(), vec![7u64, 1, 2, 3]);
}

#[test]
fn splice_lone_plus_lit_with_insert() {
    // Delete into repeat leaving 1, next is literal, AND insert values.
    let initial = vec![7u64, 7, 7, 1, 2, 3];
    let mut col = Column::<u64>::from_values_with_max_segments(initial, 16);
    col.splice(1, 1, [99u64]);
    validate_rle_column(&col);
    assert_eq!(col.to_vec(), vec![7u64, 99, 7, 1, 2, 3]);
}

#[test]
fn splice_lone_plus_lit_insert_same_as_lone() {
    // Lone 7 + lit [1,2,3] — insert 7, should extend the repeat
    let initial = vec![7u64, 7, 7, 1, 2, 3];
    let mut col = Column::<u64>::from_values_with_max_segments(initial, 16);
    col.splice(0, 2, std::iter::empty::<u64>()); // → [7, 1, 2, 3]
    validate_rle_column(&col);
    col.insert(0, 7u64); // → [7, 7, 1, 2, 3]
    validate_rle_column(&col);
    assert_eq!(col.to_vec(), vec![7u64, 7, 1, 2, 3]);
}

// ── Edge case: string column splice at literal/repeat boundary ──────────────

#[test]
fn string_splice_at_literal_repeat_boundary() {
    // Strings have variable-length values, testing byte offset calculations.
    let initial: Vec<String> = vec![
        "alpha".into(),
        "beta".into(),
        "gamma".into(),
        "gamma".into(),
        "gamma".into(),
        "delta".into(),
    ];
    let col = Column::<String>::from_values_with_max_segments(initial.clone(), 16);
    validate_rle_column(&col);

    // Insert at literal/repeat boundary
    for pos in 0..=initial.len() {
        let mut c = col.clone();
        c.insert(pos, "new".to_string());
        validate_rle_column(&c);
    }

    // Delete at every position
    for pos in 0..initial.len() {
        let mut c = col.clone();
        c.remove(pos);
        validate_rle_column(&c);
    }

    // Replace at the boundary with the repeat value
    let mut c = col.clone();
    c.splice(2, 1, ["gamma".to_string()]); // replace last lit with repeat value
    validate_rle_column(&c);
    assert_eq!(
        c.to_vec(),
        vec!["alpha", "beta", "gamma", "gamma", "gamma", "delta"]
    );

    // Replace repeat value with unique — breaks the run
    let mut c = col.clone();
    c.splice(3, 1, ["epsilon".to_string()]);
    validate_rle_column(&c);
    assert_eq!(
        c.to_vec(),
        vec!["alpha", "beta", "gamma", "epsilon", "gamma", "delta"]
    );
}

#[test]
fn string_splice_variable_length_values() {
    // Mix of short and long strings to stress byte offset tracking.
    let initial: Vec<String> = vec![
        "a".into(),
        "bb".into(),
        "ccc".into(),
        "ccc".into(),
        "dddddddddd".into(),
        "ee".into(),
        "ee".into(),
        "ee".into(),
    ];
    let col = Column::<String>::from_values_with_max_segments(initial.clone(), 8);
    validate_rle_column(&col);

    // Insert a long string in the middle of the literal run
    let mut c = col.clone();
    c.insert(2, "xxxxxxxxxxxxxxxxxx".to_string());
    validate_rle_column(&c);

    // Delete across the literal/repeat boundary
    let mut c = col.clone();
    c.splice(2, 3, std::iter::empty::<String>());
    validate_rle_column(&c);
    assert_eq!(c.to_vec(), vec!["a", "bb", "ee", "ee", "ee"]);
}

// ── Edge case: merge slab ending in literal with same-value start ───────────

#[test]
fn merge_slab_literal_to_same_value_start() {
    use crate::encoding::{ColumnEncoding, EncoderApi};

    let a_vals: &[u64] = &[1, 2, 3, 4, 5];
    let b_vals: &[u64] = &[5, 5, 5, 6, 7];
    let mut a = crate::Encoder::<u64>::encode_slab(a_vals.iter().copied());
    let b = crate::Encoder::<u64>::encode_slab(b_vals.iter().copied());
    validate_rle_column_slab::<u64>(&a);
    validate_rle_column_slab::<u64>(&b);

    RleEncoding::<u64>::merge_slabs(&mut a, b);
    validate_rle_column_slab::<u64>(&a);

    let merged: Vec<u64> = RleDecoder::<u64>::new(&a.data).collect();
    assert_eq!(merged, vec![1, 2, 3, 4, 5, 5, 5, 5, 6, 7]);
}

#[test]
fn merge_slab_repeat_to_literal_same_value() {
    use crate::encoding::{ColumnEncoding, EncoderApi};

    let a_vals: &[u64] = &[1, 2, 3, 3, 3];
    let b_vals: &[u64] = &[3, 4, 5];
    let mut a = crate::Encoder::<u64>::encode_slab(a_vals.iter().copied());
    let b = crate::Encoder::<u64>::encode_slab(b_vals.iter().copied());

    RleEncoding::<u64>::merge_slabs(&mut a, b);
    validate_rle_column_slab::<u64>(&a);

    let merged: Vec<u64> = RleDecoder::<u64>::new(&a.data).collect();
    assert_eq!(merged, vec![1, 2, 3, 3, 3, 3, 4, 5]);
}

#[test]
fn merge_slab_literal_to_literal_same_value() {
    use crate::encoding::{ColumnEncoding, EncoderApi};

    let a_vals: &[u64] = &[1, 2, 5];
    let b_vals: &[u64] = &[5, 3, 4];
    let mut a = crate::Encoder::<u64>::encode_slab(a_vals.iter().copied());
    let b = crate::Encoder::<u64>::encode_slab(b_vals.iter().copied());

    RleEncoding::<u64>::merge_slabs(&mut a, b);
    validate_rle_column_slab::<u64>(&a);

    let merged: Vec<u64> = RleDecoder::<u64>::new(&a.data).collect();
    assert_eq!(merged, vec![1, 2, 5, 5, 3, 4]);
}

#[test]
fn merge_slab_string_literal_boundary() {
    use crate::encoding::{ColumnEncoding, EncoderApi};

    let mut a = crate::Encoder::<String>::encode_slab(["x", "y", "hello"]);
    let b = crate::Encoder::<String>::encode_slab(["hello", "hello", "world"]);

    RleEncoding::<String>::merge_slabs(&mut a, b);
    validate_rle_column_slab::<String>(&a);

    let merged: Vec<&str> = RleDecoder::<String>::new(&a.data).collect();
    assert_eq!(merged, vec!["x", "y", "hello", "hello", "hello", "world"]);
}

/// Validate a single RLE slab (encoding + tail).
fn validate_rle_column_slab<T>(slab: &Slab<RleTail>)
where
    T: crate::RleValue + crate::ColumnValueRef<Encoding<crate::Leb128> = RleEncoding<T>>,
    for<'a> T::Get<'a>: std::fmt::Debug,
{
    let info = rle_validate_encoding::<T, crate::Leb128>(&slab.data)
        .unwrap_or_else(|e| panic!("slab encoding invalid: {e}"));
    assert_eq!(slab.len, info.len, "len mismatch");
    assert_eq!(slab.segments, info.segments, "segments mismatch");
    let expected_tail = compute_rle_tail::<T, crate::Leb128>(&slab.data);
    assert_eq!(slab.tail.bytes, expected_tail.bytes, "tail.bytes mismatch");
    assert_eq!(
        slab.tail.lit_tail, expected_tail.lit_tail,
        "tail.lit_tail mismatch"
    );
}

// ── scope_to_value tests ────────────────────────────────────────────────────

#[test]
fn scope_to_value_basic() {
    // Same data as v0 test: [2,2,2, 3,3,3,3, 4,4,4,4,4,4,4,4, 5,5,5,5, 6,6,6, 8, 9,9]
    let data: Vec<Option<u64>> = vec![
        2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 4, 4, 4, 4, 5, 5, 5, 5, 6, 6, 6, 8, 9, 9,
    ]
    .into_iter()
    .map(Some)
    .collect();
    let col = Column::<Option<u64>>::from_values(data);

    assert_eq!(col.scope_to_value(Some(4u64), ..), 7..15);
    assert_eq!(col.scope_to_value(Some(4u64), ..11), 7..11);
    assert_eq!(col.scope_to_value(Some(4u64), ..8), 7..8);
    assert_eq!(col.scope_to_value(Some(4u64), 0..1), 1..1);
    assert_eq!(col.scope_to_value(Some(4u64), 8..9), 8..9);
    assert_eq!(col.scope_to_value(Some(4u64), 9..), 9..15);
    assert_eq!(col.scope_to_value(Some(4u64), 14..16), 14..15);

    assert_eq!(col.scope_to_value(Some(2u64), ..), 0..3);
    assert_eq!(col.scope_to_value(Some(7u64), ..), 22..22);
    assert_eq!(col.scope_to_value(Some(8u64), ..), 22..23);
    assert_eq!(col.scope_to_value(Some(9u64), ..), 23..25);
}

#[test]
fn scope_to_value_strings() {
    let data: Vec<Option<String>> = ["aaa", "aaa", "bbb", "bbb", "bbb", "ccc"]
        .into_iter()
        .map(|s| Some(s.to_string()))
        .collect();
    let col = Column::<Option<String>>::from_values(data);

    assert_eq!(col.scope_to_value(Some("aaa"), ..), 0..2);
    assert_eq!(col.scope_to_value(Some("bbb"), ..), 2..5);
    assert_eq!(col.scope_to_value(Some("ccc"), ..), 5..6);
    assert_eq!(col.scope_to_value(Some("ddd"), ..), 6..6);
    assert_eq!(col.scope_to_value(Some("aab"), ..), 2..2);
}

#[test]
fn scope_to_value_not_found() {
    let data: Vec<u64> = vec![1, 2, 3, 4, 5];
    let col = Column::<u64>::from_values(data);

    // Value less than all
    assert_eq!(col.scope_to_value(0u64, ..), 0..0);
    // Value greater than all
    assert_eq!(col.scope_to_value(6u64, ..), 5..5);
    // Value in a gap
    assert_eq!(col.scope_to_value(3u64, 0..2), 2..2);
}

#[test]
fn scope_to_value_empty() {
    let col = Column::<u64>::from_values(vec![]);
    assert_eq!(col.scope_to_value(1u64, ..), 0..0);
}

#[test]
fn scope_to_value_single_element() {
    let col = Column::<u64>::from_values(vec![5]);
    assert_eq!(col.scope_to_value(5u64, ..), 0..1);
    assert_eq!(col.scope_to_value(4u64, ..), 0..0);
    assert_eq!(col.scope_to_value(6u64, ..), 1..1);
}

#[test]
fn scope_to_value_range_truncation() {
    // Run extends past the range end — must truncate
    let data: Vec<u64> = vec![1, 1, 1, 2, 2, 2, 2, 2, 3, 3];
    let col = Column::<u64>::from_values(data);

    assert_eq!(col.scope_to_value(2u64, 4..6), 4..6);
    assert_eq!(col.scope_to_value(2u64, 3..5), 3..5);
    assert_eq!(col.scope_to_value(2u64, 3..), 3..8);
    assert_eq!(col.scope_to_value(1u64, ..2), 0..2);
}

#[test]
fn scope_to_value_multi_slab() {
    // Force multiple slabs with small max_segments
    let data: Vec<u64> = (0..100).flat_map(|i| std::iter::repeat_n(i, 3)).collect();
    let col = Column::<u64>::from_values_with_max_segments(data, 4);
    assert!(col.slab_count() > 1);

    assert_eq!(col.scope_to_value(0u64, ..), 0..3);
    assert_eq!(col.scope_to_value(50u64, ..), 150..153);
    assert_eq!(col.scope_to_value(99u64, ..), 297..300);
    // Not present
    assert_eq!(col.scope_to_value(100u64, ..), 300..300);
    // Subrange
    assert_eq!(col.scope_to_value(50u64, 151..152), 151..152);
    // 50 is past all values in 140..145 (which are ~46-48), insertion point at end
    assert_eq!(col.scope_to_value(50u64, 140..145), 145..145);
}

#[test]
fn scope_to_value_fuzz_vs_linear() {
    use rand::{rng, RngExt};
    let mut r = rng();

    const N: u32 = 1000;
    const STEP: u32 = 3;

    // Build sorted data: each value i appears STEP times
    let data: Vec<u64> = (0..N)
        .flat_map(|i| std::iter::repeat_n(i as u64 * 2 + 1, STEP as usize))
        .collect();
    let col = Column::<u64>::from_values_with_max_segments(data.clone(), 8);
    assert!(col.slab_count() > 1);

    for _ in 0..1000 {
        let roll = r.random_range(0..N);
        let target_present = roll * 2 + 1;
        let target_absent = roll * 2;

        let mut a = r.random_range(0..(N * STEP)) as usize;
        let mut b = r.random_range(0..(N * STEP)) as usize;
        if a > b {
            std::mem::swap(&mut a, &mut b);
        }

        // Compute expected result by linear scan
        let expected_present = {
            let first = data[a..b].iter().position(|&v| v == target_present as u64);
            let last = data[a..b].iter().rposition(|&v| v == target_present as u64);
            match (first, last) {
                (Some(f), Some(l)) => (a + f)..(a + l + 1),
                _ => {
                    // insertion point
                    let ip = data[a..b]
                        .iter()
                        .position(|&v| v >= target_present as u64)
                        .map(|p| a + p)
                        .unwrap_or(b);
                    ip..ip
                }
            }
        };

        let expected_absent = {
            let ip = data[a..b]
                .iter()
                .position(|&v| v >= target_absent as u64)
                .map(|p| a + p)
                .unwrap_or(b);
            ip..ip
        };

        let result_present = col.scope_to_value(target_present as u64, a..b);
        let result_absent = col.scope_to_value(target_absent as u64, a..b);

        assert_eq!(
            result_present, expected_present,
            "target={} range={}..{}",
            target_present, a, b
        );
        assert_eq!(
            result_absent, expected_absent,
            "target={} range={}..{}",
            target_absent, a, b
        );
    }
}

// ── Column::remap tests ─────────────────────────────────────────────────────

#[test]
fn remap_u64_basic() {
    let mut col = Column::<u64>::from_values(vec![1, 2, 2, 3, 4, 4, 4, 5]);
    col.remap(|v| v * 10);
    assert_eq!(col.to_vec(), vec![10, 20, 20, 30, 40, 40, 40, 50]);
}

#[test]
fn remap_runs_preserved() {
    // Long runs should still be runs after remap.
    let vals: Vec<u64> = std::iter::repeat_n(7, 100).collect();
    let mut col = Column::<u64>::from_values(vals);
    col.remap(|v| v + 1);
    assert_eq!(col.len(), 100);
    assert!(col.iter().all(|v| v == 8));
    // Run-encoded so the column should be small.
    let bytes = col.save();
    assert!(
        bytes.len() < 10,
        "expected compact run encoding, got {} bytes",
        bytes.len()
    );
}

#[test]
fn remap_multi_slab() {
    let vals: Vec<u64> = (0..200u64).collect();
    let mut col = Column::<u64>::from_values_with_max_segments(vals, 4);
    assert!(col.slab_count() > 1);
    col.remap(|v| v + 1000);
    let expected: Vec<u64> = (0..200u64).map(|v| v + 1000).collect();
    assert_eq!(col.to_vec(), expected);
}

#[test]
fn remap_empty() {
    let mut col = Column::<u64>::from_values(vec![]);
    col.remap(|v| v * 2);
    assert_eq!(col.len(), 0);
}

#[test]
fn save_to_and_remap_matches_remap() {
    let swap = |v: Option<u64>| v.map(|v| if v < 256 { 255 - v } else { v });
    for max_segments in [4, 64] {
        for n in 0..300u64 {
            let vals = (0..n).flat_map(|i| {
                let value = (i % 7 != 3).then_some(i * 37 % 300);
                std::iter::repeat_n(value, 1 + (i % 5 == 0) as usize * 3)
            });
            let mut col = Column::<Option<u64>>::from_values_with_max_segments(
                vals.collect::<Vec<_>>(),
                max_segments,
            );
            let mut out = vec![9];
            assert_eq!(col.save_to_and_remap(&mut out, swap), 1..out.len());
            col.remap(swap);
            assert_eq!(out[1..], col.save());
        }
    }
}

// ── seek_to_value tests ───────────────────────────────────────────────────

#[test]
fn seek_to_value_basic() {
    let data: Vec<u64> = vec![
        0, 0, 0, 1, 1, 1, 6, 6, 6, 7, 7, 7, 8, 8, 8, 9, 9, 9, 10, 10, 10,
    ];
    let col = Column::<u64>::from_values(data);

    let mut iter = col.iter();
    assert_eq!(iter.seek_to_value(0u64, ..), 0..3);
    assert_eq!(iter.seek_to_value(6u64, ..), 6..9);
    assert_eq!(iter.seek_to_value(8u64, ..), 12..15);

    let mut iter = col.iter();
    assert_eq!(iter.seek_to_value(0u64, ..), 0..3);
    assert_eq!(iter.seek_to_value(1u64, ..), 3..6);
    assert_eq!(iter.seek_to_value(6u64, ..), 6..9);
}

#[test]
fn seek_to_value_sequential() {
    let data: Vec<u64> = vec![
        0, 0, 0, 1, 1, 1, 6, 6, 6, 7, 7, 7, 8, 8, 8, 9, 9, 9, 10, 10, 10,
    ];
    let col = Column::<u64>::from_values(data);

    let mut iter = col.iter();
    assert_eq!(iter.seek_to_value(0u64, ..), 0..3);
    assert_eq!(iter.seek_to_value(1u64, ..), 3..6);
    assert_eq!(iter.seek_to_value(6u64, ..), 6..9);
    assert_eq!(iter.seek_to_value(7u64, ..), 9..12);
    assert_eq!(iter.seek_to_value(8u64, ..), 12..15);
    assert_eq!(iter.seek_to_value(9u64, ..), 15..18);
    assert_eq!(iter.seek_to_value(10u64, ..), 18..21);
}

#[test]
fn seek_to_value_missing() {
    let data: Vec<u64> = vec![0, 0, 0, 2, 2, 2, 4, 4, 4];
    let col = Column::<u64>::from_values(data);

    let mut iter = col.iter();
    assert_eq!(iter.seek_to_value(1u64, ..), 3..3);
    assert_eq!(iter.seek_to_value(3u64, ..), 6..6);
    assert_eq!(iter.seek_to_value(5u64, ..), 9..9);
}

#[test]
fn seek_to_value_with_range() {
    let data: Vec<u64> = vec![0, 0, 1, 1, 2, 2, 3, 3];
    let col = Column::<u64>::from_values(data);

    let mut iter = col.iter();
    assert_eq!(iter.seek_to_value(1u64, 2..6), 2..4);
    assert_eq!(iter.seek_to_value(2u64, 4..8), 4..6);
}

#[test]
fn seek_to_value_nullable() {
    let data: Vec<Option<u32>> = vec![
        None,
        None,
        None,
        Some(1),
        Some(1),
        Some(2),
        Some(2),
        Some(3),
    ];
    let col = Column::<Option<u32>>::from_values(data);

    let mut iter = col.iter();
    assert_eq!(iter.seek_to_value(None, ..), 0..3);
    assert_eq!(iter.seek_to_value(Some(1u32), ..), 3..5);
    assert_eq!(iter.seek_to_value(Some(2u32), ..), 5..7);
    assert_eq!(iter.seek_to_value(Some(3u32), ..), 7..8);
}

#[test]
fn seek_to_value_after_reads() {
    let data: Vec<u64> = vec![0, 0, 0, 1, 1, 1, 2, 2, 2];
    let col = Column::<u64>::from_values(data);

    let mut iter = col.iter();
    assert_eq!(iter.next(), Some(0));
    assert_eq!(iter.next(), Some(0));
    assert_eq!(iter.next(), Some(0));
    assert_eq!(iter.seek_to_value(1u64, ..), 3..6);
    assert_eq!(iter.next(), Some(1));
    assert_eq!(iter.next(), Some(1));
    assert_eq!(iter.next(), Some(1));
    assert_eq!(iter.seek_to_value(2u64, ..), 6..9);
}

#[test]
fn scope_to_value_multi_slab_span() {
    // Build a column with sorted groups where the middle group spans 3+ slabs
    // by inserting at random positions (creates many literal RLE segments)
    let mut col = Column::<Option<u32>>::with_max_segments(4);
    // group 0: None
    col.insert(0, None);
    // group 1: Some(1) — insert one at a time at random-ish positions to create many segments
    let mut rng: u64 = 42;
    let group1_start = 1;
    for i in 0..200usize {
        rng ^= rng.wrapping_shl(13);
        rng ^= rng.wrapping_shr(7);
        rng ^= rng.wrapping_shl(17);
        let pos = group1_start + (rng as usize % (i + 1));
        col.insert(pos, Some(1u32));
    }
    let group1_end = 201;
    // group 2: Some(2)
    for i in 0..10 {
        col.insert(group1_end + i, Some(2u32));
    }

    assert_eq!(col.len(), 211);
    if col.slab_count() < 3 {
        eprintln!(
            "WARNING: only {} slabs, test may not trigger multi-slab span bug",
            col.slab_count()
        );
    }
    let result = col.scope_to_value(Some(1u32), ..);
    assert_eq!(
        result,
        1..201,
        "scope_to_value for Some(1) returned {:?}",
        result
    );
    let result2 = col.scope_to_value(None, ..);
    assert_eq!(result2, 0..1);
    let result3 = col.scope_to_value(Some(2u32), ..);
    assert_eq!(result3, 201..211);
}

#[test]
fn scope_to_value_fuzz_multi_slab() {
    for max_seg in [4, 8, 16, 32] {
        for prefix_len in [0, 1, 2, 5] {
            for run_len in [10, 50, 100, 200] {
                for suffix_len in [0, 1, 5, 10] {
                    let mut data: Vec<u64> = vec![0; prefix_len];
                    let expected_start = data.len();
                    data.resize(expected_start + run_len, 1);
                    let expected_end = data.len();
                    data.resize(expected_end + suffix_len, 2);
                    let col = Column::<u64>::from_values_with_max_segments(data, max_seg);
                    let result = col.scope_to_value(1u64, ..);
                    assert_eq!(
                        result,
                        expected_start..expected_end,
                        "max_seg={max_seg} prefix={prefix_len} run={run_len} suffix={suffix_len} slabs={} result={:?}",
                        col.slab_count(), result,
                    );
                }
            }
        }
    }
}
/// Brute-force fuzz: build a sorted column via random inserts, then verify
/// scope_to_value and seek_to_value for every distinct value against a
/// naive linear scan.
#[test]
fn fuzz_scope_and_seek_to_value() {
    let mut rng: u64 = 777;
    let next = |rng: &mut u64| -> u64 {
        *rng ^= rng.wrapping_shl(13);
        *rng ^= rng.wrapping_shr(7);
        *rng ^= rng.wrapping_shl(17);
        *rng
    };

    for trial in 0..500 {
        let max_seg = match trial % 4 {
            0 => 4,
            1 => 8,
            2 => 16,
            _ => 64,
        };
        let mut col = Column::<u64>::with_max_segments(max_seg);
        let n = 50 + (next(&mut rng) as usize % 200);
        let num_distinct = 2 + (next(&mut rng) as usize % 8);

        // Build sorted column via inserts at random positions
        // Values are in range 0..num_distinct, inserted in sorted order
        let mut vals: Vec<u64> = Vec::new();
        for _ in 0..n {
            let v = next(&mut rng) % num_distinct as u64;
            vals.push(v);
        }
        vals.sort();

        // Insert one-by-one (randomizing insertion order within equal-value
        // groups to create varied slab layouts)
        let mut indices: Vec<usize> = (0..n).collect();
        for i in (1..indices.len()).rev() {
            let j = next(&mut rng) as usize % (i + 1);
            indices.swap(i, j);
        }
        let mut sorted_positions: Vec<usize> = vec![0; n];
        let mut current = Vec::new();
        for &orig_idx in &indices {
            let val = vals[orig_idx];
            // Find the correct sorted position among already-inserted values
            let pos = current.partition_point(|&v| v <= val);
            current.insert(pos, val);
            col.insert(pos, val);
            sorted_positions[orig_idx] = pos;
        }

        // Verify column matches expected sorted values
        let col_vals: Vec<u64> = col.iter().collect();
        assert_eq!(
            col_vals, vals,
            "trial={trial}: column values don't match sorted input"
        );

        // Test scope_to_value for every value 0..num_distinct+1
        for target in 0..=(num_distinct as u64) {
            let expected_start = vals.partition_point(|&v| v < target);
            let expected_end = vals.partition_point(|&v| v <= target);
            let expected = expected_start..expected_end;

            let scope_result = col.scope_to_value(target, ..);
            assert_eq!(
                scope_result, expected,
                "trial={trial} target={target} scope_to_value: got {scope_result:?} expected {expected:?} slabs={} segs={:?}",
                col.slab_count(), col.slab_segments(),
            );

            // Test scope_to_value with sub-ranges
            if n > 10 {
                let mid = n / 2;
                let sub_start = vals[..mid].partition_point(|&v| v < target);
                let sub_end = vals[..mid].partition_point(|&v| v <= target);
                let sub_result = col.scope_to_value(target, ..mid);
                assert_eq!(
                    sub_result, sub_start..sub_end,
                    "trial={trial} target={target} scope_to_value(..{mid}): got {sub_result:?} expected {:?}",
                    sub_start..sub_end,
                );
            }
        }

        // Test seek_to_value: sequential seeks (like ObjIdIter does)
        let mut iter = col.iter();
        for target in 0..=(num_distinct as u64) {
            let expected_start = vals.partition_point(|&v| v < target);
            let expected_end = vals.partition_point(|&v| v <= target);
            let expected = expected_start..expected_end;

            let seek_result = iter.seek_to_value(target, ..);
            assert_eq!(
                seek_result, expected,
                "trial={trial} target={target} seek_to_value: got {seek_result:?} expected {expected:?}",
            );
        }

        // Test seek_to_value with skips (seek non-adjacent values)
        let mut iter2 = col.iter();
        for target in (0..=(num_distinct as u64)).step_by(2) {
            let expected_start = vals.partition_point(|&v| v < target);
            let expected_end = vals.partition_point(|&v| v <= target);
            let seek_result = iter2.seek_to_value(target, ..);
            assert_eq!(
                seek_result,
                expected_start..expected_end,
                "trial={trial} target={target} seek_to_value(skip): got {seek_result:?}",
            );
        }

        // Test seek_to_value with sub-range (fresh iter each time since
        // seek_to_value advances the iterator)
        if n > 20 {
            let lo = n / 4;
            let hi = 3 * n / 4;
            let sub = &vals[lo..hi];
            for target in 0..=(num_distinct as u64) {
                let s = sub.partition_point(|&v| v < target) + lo;
                let e = sub.partition_point(|&v| v <= target) + lo;
                let mut iter3 = col.iter();
                let seek_result = iter3.seek_to_value(target, lo..hi);
                assert_eq!(
                    seek_result,
                    s..e,
                    "trial={trial} target={target} seek_to_value({lo}..{hi}): got {seek_result:?}",
                );
            }
        }
    }
}

/// Fuzz nullable columns — scope_to_value with Option<u32>
#[test]
fn fuzz_scope_to_value_nullable() {
    let mut rng: u64 = 42424242;
    let next = |rng: &mut u64| -> u64 {
        *rng ^= rng.wrapping_shl(13);
        *rng ^= rng.wrapping_shr(7);
        *rng ^= rng.wrapping_shl(17);
        *rng
    };

    for trial in 0..200 {
        let max_seg = match trial % 3 {
            0 => 4,
            1 => 8,
            _ => 64,
        };
        let mut col = Column::<Option<u32>>::with_max_segments(max_seg);
        let n = 30 + (next(&mut rng) as usize % 150);
        let num_distinct = 2 + (next(&mut rng) as usize % 5);

        let mut vals: Vec<Option<u32>> = Vec::new();
        for _ in 0..n {
            let r = next(&mut rng);
            if r % 5 == 0 {
                vals.push(None);
            } else {
                vals.push(Some((r % num_distinct as u64) as u32));
            }
        }
        vals.sort();

        // Insert shuffled
        let mut indices: Vec<usize> = (0..n).collect();
        for i in (1..indices.len()).rev() {
            let j = next(&mut rng) as usize % (i + 1);
            indices.swap(i, j);
        }
        let mut current: Vec<Option<u32>> = Vec::new();
        for &orig_idx in &indices {
            let val = vals[orig_idx];
            let pos = current.partition_point(|v| v <= &val);
            current.insert(pos, val);
            col.insert(pos, val);
        }

        let col_vals: Vec<Option<u32>> = col.iter().collect();
        assert_eq!(col_vals, vals, "trial={trial}: nullable column mismatch");

        // Test scope_to_value
        let mut targets: Vec<Option<u32>> = vec![None];
        for v in 0..=(num_distinct as u32) {
            targets.push(Some(v));
        }
        for target in &targets {
            let expected_start = vals.partition_point(|v| v < target);
            let expected_end = vals.partition_point(|v| v <= target);
            let result = col.scope_to_value(*target, ..);
            assert_eq!(
                result,
                expected_start..expected_end,
                "trial={trial} target={target:?} scope_to_value: got {result:?}",
            );
        }

        // Sequential seek_to_value
        let mut iter = col.iter();
        for target in &targets {
            let expected_start = vals.partition_point(|v| v < target);
            let expected_end = vals.partition_point(|v| v <= target);
            let result = iter.seek_to_value(*target, ..);
            assert_eq!(
                result,
                expected_start..expected_end,
                "trial={trial} target={target:?} seek_to_value: got {result:?}",
            );
        }
    }
}

fn check_slab_merge_invariant<T: ColumnValueRef>(col: &Column<T>, context: &str) {
    let segs = col.slab_segments();
    let max = DEFAULT_MAX_SEG;
    let min = max / 4;
    for i in 0..segs.len() {
        if segs[i] < min {
            if i > 0 && segs[i] + segs[i - 1] <= max {
                panic!(
                    "{context}: slab[{i}] has {} segments, left neighbor slab[{}] has {} — \
                     mergeable ({} + {} = {} <= {max}) but wasn't merged. all_segs={segs:?}",
                    segs[i],
                    i - 1,
                    segs[i - 1],
                    segs[i],
                    segs[i - 1],
                    segs[i] + segs[i - 1],
                );
            }
            if i + 1 < segs.len() && segs[i] + segs[i + 1] <= max {
                panic!(
                    "{context}: slab[{i}] has {} segments, right neighbor slab[{}] has {} — \
                     mergeable ({} + {} = {} <= {max}) but wasn't merged. all_segs={segs:?}",
                    segs[i],
                    i + 1,
                    segs[i + 1],
                    segs[i],
                    segs[i + 1],
                    segs[i] + segs[i + 1],
                );
            }
        }
    }
}

#[test]
fn fuzz_slab_merge_invariant() {
    let mut rng: u64 = 98765;
    let next = |rng: &mut u64| -> u64 {
        *rng ^= rng.wrapping_shl(13);
        *rng ^= rng.wrapping_shr(7);
        *rng ^= rng.wrapping_shl(17);
        *rng
    };

    for trial in 0..200 {
        let mut col = Column::<u64>::new();
        for i in 0..500 {
            let len = col.len();
            let r = next(&mut rng);
            if len == 0 || r % 3 != 0 {
                let pos = if len == 0 {
                    0
                } else {
                    (next(&mut rng) as usize) % (len + 1)
                };
                let val = next(&mut rng) % 20;
                col.insert(pos, val);
            } else {
                let pos = (next(&mut rng) as usize) % len;
                col.remove(pos);
            }
            check_slab_merge_invariant(&col, &format!("trial={trial} op={i}"));
        }
    }
}

// ── Comprehensive fuzz tests ──────────────────────────────────────────────

fn xorshift(state: &mut u64) -> u64 {
    *state ^= state.wrapping_shl(13);
    *state ^= state.wrapping_shr(7);
    *state ^= state.wrapping_shl(17);
    *state
}

#[test]
#[cfg_attr(
    not(feature = "deep_fuzz"),
    ignore = "deep fuzz: run with --features deep_fuzz"
)]
fn fuzz_delta_column() {
    let mut rng: u64 = 11111;

    for trial in 0..200 {
        let mut col = DeltaColumn::<u32>::new();
        let mut mirror: Vec<u32> = Vec::new();

        for i in 0..300 {
            let len = col.len();
            let r = xorshift(&mut rng);
            if len == 0 || !r.is_multiple_of(4) {
                let pos = if len == 0 {
                    0
                } else {
                    (xorshift(&mut rng) as usize) % (len + 1)
                };
                let val = (xorshift(&mut rng) % 1000) as u32;
                col.insert(pos, val);
                mirror.insert(pos, val);
            } else if r % 4 == 1 && len > 0 {
                let pos = (xorshift(&mut rng) as usize) % len;
                col.remove(pos);
                mirror.remove(pos);
            } else {
                let pos = (xorshift(&mut rng) as usize) % (len + 1);
                let del = if pos < len {
                    (xorshift(&mut rng) as usize) % (len - pos).min(5)
                } else {
                    0
                };
                let ins_count = (xorshift(&mut rng) as usize) % 4;
                let vals: Vec<u32> = (0..ins_count)
                    .map(|_| (xorshift(&mut rng) % 1000) as u32)
                    .collect();
                col.splice(pos, del, vals.iter().copied());
                mirror.splice(pos..pos + del, vals);
            }

            assert_eq!(
                col.len(),
                mirror.len(),
                "trial={trial} op={i}: len mismatch"
            );
            let col_vals = col.to_vec();
            assert_eq!(col_vals, mirror, "trial={trial} op={i}: values mismatch");

            if len > 0 {
                let idx = (xorshift(&mut rng) as usize) % col.len();
                assert_eq!(
                    col.get(idx),
                    Some(mirror[idx]),
                    "trial={trial} op={i}: get({idx})"
                );
            }
        }

        if !mirror.is_empty() {
            assert_eq!(col.first(), Some(mirror[0]));
            assert_eq!(col.last(), Some(*mirror.last().unwrap()));
        }

        // iter_range
        if col.len() > 10 {
            let lo = (xorshift(&mut rng) as usize) % col.len();
            let hi = lo + (xorshift(&mut rng) as usize) % (col.len() - lo);
            let range_vals: Vec<u32> = col.iter_range(lo..hi).collect();
            assert_eq!(range_vals, mirror[lo..hi], "trial={trial}: iter_range");
        }

        // DeltaIter nth
        if col.len() > 5 {
            let mut iter = col.iter();
            let skip = (xorshift(&mut rng) as usize) % col.len();
            let val = iter.nth(skip);
            assert_eq!(val, Some(mirror[skip]), "trial={trial}: nth({skip})");
        }

        // save/load roundtrip
        let saved = col.save();
        let loaded = DeltaColumn::<u32>::load(&saved).unwrap();
        assert_eq!(saved, loaded.save(), "trial={trial}: save/load roundtrip");
    }
}

#[test]
#[cfg_attr(
    not(feature = "deep_fuzz"),
    ignore = "deep fuzz: run with --features deep_fuzz"
)]
fn fuzz_delta_column_nullable() {
    let mut rng: u64 = 22222;

    for trial in 0..200 {
        let mut col = DeltaColumn::<Option<u32>>::new();
        let mut mirror: Vec<Option<u32>> = Vec::new();

        for i in 0..200 {
            let len = col.len();
            let pos = if len == 0 {
                0
            } else {
                (xorshift(&mut rng) as usize) % (len + 1)
            };
            let val = if xorshift(&mut rng).is_multiple_of(5) {
                None
            } else {
                Some((xorshift(&mut rng) % 500) as u32)
            };
            col.insert(pos, val);
            mirror.insert(pos, val);
            assert_eq!(col.to_vec(), mirror, "trial={trial} op={i}");
        }

        let saved = col.save();
        let loaded = DeltaColumn::<Option<u32>>::load(&saved).unwrap();
        assert_eq!(saved, loaded.save(), "trial={trial}: save/load roundtrip");
    }
}

#[test]
#[cfg_attr(
    not(feature = "deep_fuzz"),
    ignore = "deep fuzz: run with --features deep_fuzz"
)]
fn fuzz_prefix_column() {
    let mut rng: u64 = 33333;

    for trial in 0..200 {
        let mut col = PrefixColumn::<u32>::new();
        let mut mirror: Vec<u32> = Vec::new();

        for i in 0..300 {
            let len = col.len();
            let r = xorshift(&mut rng);
            if len == 0 || !r.is_multiple_of(4) {
                let pos = if len == 0 {
                    0
                } else {
                    (xorshift(&mut rng) as usize) % (len + 1)
                };
                let val = (xorshift(&mut rng) % 20) as u32;
                col.insert(pos, val);
                mirror.insert(pos, val);
            } else if r % 4 == 1 && len > 0 {
                let pos = (xorshift(&mut rng) as usize) % len;
                col.remove(pos);
                mirror.remove(pos);
            } else {
                let pos = (xorshift(&mut rng) as usize) % (len + 1);
                let del = if pos < len {
                    (xorshift(&mut rng) as usize) % (len - pos).min(5)
                } else {
                    0
                };
                let ins_count = (xorshift(&mut rng) as usize) % 4;
                let vals: Vec<u32> = (0..ins_count)
                    .map(|_| (xorshift(&mut rng) % 20) as u32)
                    .collect();
                col.splice(pos, del, vals.iter().copied());
                mirror.splice(pos..pos + del, vals);
            }

            assert_eq!(col.len(), mirror.len(), "trial={trial} op={i}: len");

            // verify prefix sums
            let mut prefix = 0u64;
            for (j, &v) in mirror.iter().enumerate() {
                assert_eq!(
                    col.get_prefix(j),
                    prefix,
                    "trial={trial} op={i}: get_prefix({j})"
                );
                prefix += v as u64;
                assert_eq!(
                    col.get_total(j),
                    prefix,
                    "trial={trial} op={i}: get_total({j})"
                );
            }
            assert_eq!(
                col.get_prefix(mirror.len()),
                prefix,
                "trial={trial} op={i}: get_prefix(len)"
            );

            // sum_range
            if mirror.len() > 2 {
                let lo = (xorshift(&mut rng) as usize) % mirror.len();
                let hi = lo + (xorshift(&mut rng) as usize) % (mirror.len() - lo);
                let expected: u64 = mirror[lo..hi].iter().map(|&v| v as u64).sum();
                assert_eq!(
                    col.sum_range(lo..hi),
                    expected,
                    "trial={trial} op={i}: sum_range({lo}..{hi})"
                );
            }
        }

        // get_index_for_prefix / get_index_for_total
        let total: u64 = mirror.iter().map(|&v| v as u64).sum();
        if total > 0 {
            let target = (xorshift(&mut rng) % total) + 1;
            let idx = col.get_index_for_total(target);
            let actual_total = col.get_total(idx);
            assert!(
                actual_total >= target,
                "trial={trial}: get_index_for_total({target}) -> {idx}, total={actual_total}"
            );
            if idx > 0 {
                assert!(col.get_total(idx - 1) < target, "trial={trial}: off by one");
            }
        }

        // PrefixIter advance_prefix
        if !mirror.is_empty() {
            let target_prefix = xorshift(&mut rng) % (total.max(1));
            let mut iter = col.iter();
            if let Some(seek) = iter.advance_prefix(target_prefix) {
                assert!(
                    seek.pv.total() >= target_prefix,
                    "trial={trial}: advance_prefix undershoot"
                );
            }
        }

        // PrefixIter advance_to
        if col.len() > 5 {
            let target_pos = (xorshift(&mut rng) as usize) % col.len();
            let mut iter = col.iter();
            if let Some(seek) = iter.delta_nth(target_pos) {
                assert_eq!(seek.pos, target_pos, "trial={trial}: advance_to pos");
                assert_eq!(
                    seek.pv.total(),
                    col.get_total(target_pos),
                    "trial={trial}: advance_to prefix"
                );
            }
        }

        // delta (seek with context): pos lands on `to`, delta is the
        // sum over [from, to), pv carries the absolute totals.
        if col.len() > 5 {
            let from = (xorshift(&mut rng) as usize) % (col.len() - 1);
            let to = from + 1 + (xorshift(&mut rng) as usize) % (col.len() - from - 1);
            if let Some(seek) = col.delta(from, to) {
                assert_eq!(seek.pos, to, "trial={trial}: delta pos");
                assert_eq!(
                    seek.pv.total(),
                    col.get_total(to),
                    "trial={trial}: delta total"
                );
                assert_eq!(
                    seek.delta,
                    col.sum_range(from..to),
                    "trial={trial}: delta == sum_range"
                );
            }
        }

        // save/load roundtrip
        let saved = col.save();
        let loaded = PrefixColumn::<u32>::load(&saved).unwrap();
        assert_eq!(saved, loaded.save(), "trial={trial}: save/load roundtrip");
    }
}

#[test]
fn fuzz_prefix_column_bool() {
    let mut rng: u64 = 44444;

    for trial in 0..200 {
        let mut col = PrefixColumn::<bool>::new();
        let mut mirror: Vec<bool> = Vec::new();

        for i in 0..300 {
            let len = col.len();
            let r = xorshift(&mut rng);
            if len == 0 || !r.is_multiple_of(3) {
                let pos = if len == 0 {
                    0
                } else {
                    (xorshift(&mut rng) as usize) % (len + 1)
                };
                let val = xorshift(&mut rng).is_multiple_of(2);
                col.insert(pos, val);
                mirror.insert(pos, val);
            } else {
                let pos = (xorshift(&mut rng) as usize) % len;
                col.remove(pos);
                mirror.remove(pos);
            }

            let true_count: usize = mirror.iter().filter(|&&v| v).count();
            assert_eq!(
                col.get_prefix(mirror.len()),
                true_count,
                "trial={trial} op={i}: prefix mismatch"
            );
        }

        let saved = col.save();
        let loaded = PrefixColumn::<bool>::load(&saved).unwrap();
        assert_eq!(saved, loaded.save(), "trial={trial}: save/load roundtrip");
    }
}

#[test]
fn fuzz_indexed_delta_column() {
    let mut rng: u64 = 55555;

    for trial in 0..200 {
        let mut col = DeltaColumn::<u32>::new();
        let mut mirror: Vec<u32> = Vec::new();

        for _ in 0..200 {
            let len = col.len();
            let pos = if len == 0 {
                0
            } else {
                (xorshift(&mut rng) as usize) % (len + 1)
            };
            let val = (xorshift(&mut rng) % 500) as u32;
            col.insert(pos, val);
            mirror.insert(pos, val);
        }

        assert_eq!(col.to_vec(), mirror, "trial={trial}: values");

        // find_by_value
        for target in [0u32, 1, 50, 100, 250, 499] {
            let expected: Vec<usize> = mirror
                .iter()
                .enumerate()
                .filter(|(_, &v)| v == target)
                .map(|(i, _)| i)
                .collect();
            let found: Vec<usize> = col.find_by_value(target).collect();
            assert_eq!(found, expected, "trial={trial}: find_by_value({target})");
        }

        // find_by_range
        let lo = (xorshift(&mut rng) % 200) as u32;
        let hi = lo + (xorshift(&mut rng) % 100) as u32;
        let expected: Vec<usize> = mirror
            .iter()
            .enumerate()
            .filter(|(_, &v)| v >= lo && v < hi)
            .map(|(i, _)| i)
            .collect();
        let found: Vec<usize> = col.find_by_range(lo..hi).collect();
        assert_eq!(found, expected, "trial={trial}: find_by_range({lo}..{hi})");

        // find_first
        if let Some(&first_val) = mirror.first() {
            let expected_pos = mirror.iter().position(|&v| v == first_val);
            let found_pos = col.find_first(first_val);
            assert_eq!(
                found_pos, expected_pos,
                "trial={trial}: find_first({first_val})"
            );
        }

        // save/load roundtrip
        let saved = col.save();
        let loaded = DeltaColumn::<u32>::load(&saved).unwrap();
        assert_eq!(saved, loaded.save(), "trial={trial}: save/load roundtrip");
    }
}

#[test]
fn fuzz_column_remap() {
    let mut rng: u64 = 66666;

    for trial in 0..100 {
        let mut col = Column::<u64>::new();
        let mut mirror: Vec<u64> = Vec::new();

        for _ in 0..100 {
            let len = col.len();
            let pos = if len == 0 {
                0
            } else {
                (xorshift(&mut rng) as usize) % (len + 1)
            };
            let val = xorshift(&mut rng) % 50;
            col.insert(pos, val);
            mirror.insert(pos, val);
        }

        let f = |v: u64| -> u64 { v.wrapping_mul(3).wrapping_add(7) % 100 };
        col.remap(f);
        let remapped_mirror: Vec<u64> = mirror.iter().map(|&v| f(v)).collect();
        assert_eq!(col.to_vec(), remapped_mirror, "trial={trial}: remap values");

        let saved = col.save();
        let loaded = Column::<u64>::load(&saved).unwrap();
        assert_eq!(
            saved,
            loaded.save(),
            "trial={trial}: save/load roundtrip after remap"
        );
    }
}

#[test]
fn fuzz_column_save_load_after_mutations() {
    let mut rng: u64 = 77777;

    for trial in 0..200 {
        let mut col = Column::<Option<u64>>::new();

        for _ in 0..200 {
            let len = col.len();
            let r = xorshift(&mut rng);
            if len == 0 || !r.is_multiple_of(3) {
                let pos = if len == 0 {
                    0
                } else {
                    (xorshift(&mut rng) as usize) % (len + 1)
                };
                let val = if xorshift(&mut rng).is_multiple_of(5) {
                    None
                } else {
                    Some(xorshift(&mut rng) % 100)
                };
                col.insert(pos, val);
            } else {
                let pos = (xorshift(&mut rng) as usize) % len;
                col.remove(pos);
            }
        }

        let vals_before = col.to_vec();
        let saved = col.save();
        let loaded = Column::<Option<u64>>::load(&saved).unwrap();
        assert_eq!(
            loaded.to_vec(),
            vals_before,
            "trial={trial}: values after reload"
        );
        assert_eq!(saved, loaded.save(), "trial={trial}: save/load roundtrip");
    }
}

// ── Encoder slab-rollover (direct into_column) tests ────────────────────────
//
// With `max_segments` set, the streaming encoders cut completed output into
// slabs and `into_column` hands them to the column directly — no decode
// pass.  These tests pin down that the direct path produces columns
// equivalent to the save-then-load path (values, canonical save bytes, and
// structural validity for later mutation).

#[test]
fn encoder_into_column_direct_matches_load() {
    use crate::encoding::EncoderApi;
    // Mixed runs + literals, enough to force several slab cuts at max=4.
    let vals: Vec<u64> = (0..300u64)
        .map(|i| if i % 7 == 0 { 42 } else { i })
        .collect();

    let plain = crate::Encoder::<u64>::encode(vals.iter().copied());

    let mut enc = crate::Encoder::<u64>::default();
    enc.max_segments(4);
    enc.extend(vals.iter().copied());
    let mut col: Column<u64> = enc.into_column();

    assert!(col.slab_count() > 1, "expected slab cuts");
    assert_eq!(col.to_vec(), vals);
    // Column save merges cut boundaries back into canonical bytes.
    assert_eq!(col.save(), plain);
    // The column must be structurally valid for later mutation.
    col.insert(150, 999u64);
    col.remove(10);
    assert_eq!(col.len(), vals.len());
    col.validate_encoding().unwrap();
}

#[test]
fn encoder_save_after_rollover_matches_plain() {
    use crate::encoding::EncoderApi;
    let vals: Vec<u64> = (0..200u64).map(|i| i % 13).collect();
    let plain = crate::Encoder::<u64>::encode(vals.iter().copied());

    let mut enc = crate::Encoder::<u64>::default();
    enc.max_segments(4);
    enc.extend(vals.iter().copied());
    // save() after cuts must fold the slabs back into canonical bytes.
    assert_eq!(enc.save(), plain);
}

#[test]
fn string_encoder_into_column_direct() {
    use crate::encoding::EncoderApi;
    // Strings stress the literal-run tail metadata (lit_tail) across cuts.
    let vals: Vec<String> = (0..80)
        .map(|i| {
            if i % 5 == 0 {
                "dup".to_string()
            } else {
                format!("s{i}")
            }
        })
        .collect();

    let mut enc = crate::Encoder::<String>::default();
    enc.max_segments(4);
    for s in &vals {
        enc.append(s.as_str());
    }
    let col: Column<String> = enc.into_column();

    assert!(col.slab_count() > 1, "expected slab cuts");
    let got: Vec<&str> = col.iter().collect();
    let expect: Vec<&str> = vals.iter().map(|s| s.as_str()).collect();
    assert_eq!(got, expect);
}

#[test]
fn bool_encoder_into_column_direct_matches_load() {
    use crate::encoding::EncoderApi;
    let vals: Vec<bool> = (0..500).map(|i| (i / 3) % 2 == 0).collect();
    let plain = crate::Encoder::<bool>::encode(vals.iter().copied());

    let mut enc = crate::Encoder::<bool>::default();
    enc.max_segments(4);
    enc.extend(vals.iter().copied());
    let col: Column<bool> = enc.into_column();

    assert!(col.slab_count() > 1, "expected slab cuts");
    assert_eq!(col.to_vec(), vals);
    assert_eq!(col.save(), plain);
}

// ── ColumnIndex::items_before parity ─────────────────────────────────────────

#[test]
fn index_items_before_parity() {
    use crate::column::LenWeight;
    use crate::index::{BitIndex, ColumnIndex};

    let vals: Vec<u64> = (0..500u64).collect();
    let btree = Column::<u64>::from_values_with_max_segments(vals.clone(), 4);
    let bit: Column<u64, crate::Leb128, LenWeight, BitIndex<usize>> =
        Column::from_values_with_max_segments(vals, 4);
    assert!(btree.slab_count() > 1);

    let lens = btree.slab_lens();
    let mut expect = 0;
    for (i, len) in lens.iter().enumerate() {
        assert_eq!(
            btree.index.items_before(i),
            expect,
            "btree items_before({i})"
        );
        expect += len;
    }
    assert_eq!(btree.index.items_before(lens.len()), expect);

    let lens = bit.slab_lens();
    let mut expect = 0;
    for (i, len) in lens.iter().enumerate() {
        assert_eq!(bit.index.items_before(i), expect, "bit items_before({i})");
        expect += len;
    }
    assert_eq!(bit.index.items_before(lens.len()), expect);
}

#[test]
fn bool_into_slab_tail_multibyte_leb() {
    use crate::bool::BoolEncoding;
    use crate::encoding::{ColumnEncoding, EncoderApi};
    use crate::Encoder;
    // 200 false + 200 true: last count = 200 → 2-byte LEB128.
    let mut vals = vec![false; 200];
    vals.extend(vec![true; 200]);
    let slab = Encoder::<bool>::encode_slab(vals);
    let info = BoolEncoding::<crate::Leb128>::validate_encoding(&slab.data).unwrap();
    assert_eq!(slab.tail, info.tail, "into_slab tail vs validated tail");
}

// ── max_segments budget guard ────────────────────────────────────────────────
//
// Budgets below 2 used to produce poisoned columns: the first push
// created a slab whose segment count already exceeded the budget, and the
// next mutation tripped `splice_slab`'s `segments <= max_segments` assert
// (with `1`, the same poison arrived via `load`, which cuts at max/2 = 0
// and so never splits).  Now rejected at construction and load.

#[test]
#[should_panic(expected = "max_segments must be at least 2")]
fn max_segments_zero_rejected() {
    let _ = Column::<u64>::with_max_segments(0);
}

#[test]
#[should_panic(expected = "max_segments must be at least 2")]
fn max_segments_one_rejected() {
    let _ = Column::<u64>::with_max_segments(1);
}

#[test]
#[should_panic(expected = "max_segments must be at least 2")]
fn max_segments_one_rejected_at_load() {
    let bytes = Column::<u64>::from_values((0..50).collect()).save();
    let _ = Column::<u64>::load_with(&bytes, LoadOpts::new().with_max_segments(1));
}

#[test]
fn max_segments_two_full_cycle() {
    // The minimum legal budget must survive build/mutate/save/load/mutate.
    let mut col = Column::<u64>::with_max_segments(2);
    for i in 0..100u64 {
        col.push(i);
    }
    col.remove(50);
    col.insert(10, 999u64);
    let bytes = col.save();
    let mut loaded =
        Column::<u64>::load_with(&bytes, LoadOpts::new().with_max_segments(2)).unwrap();
    loaded.remove(0);
    loaded.push(7);
    assert_eq!(loaded.len(), 100);
    loaded.validate_encoding().unwrap();
}

// ── remove_n ─────────────────────────────────────────────────────────────────

#[test]
fn remove_n_matches_vec_drain() {
    let mut col = Column::<u64>::from_values((0..100).collect());
    let mut mirror: Vec<u64> = (0..100).collect();
    col.remove_n(10, 25);
    mirror.drain(10..35);
    assert_eq!(col.to_vec(), mirror);
    col.remove_n(0, 0); // no-op
    assert_eq!(col.to_vec(), mirror);

    let mut dcol = DeltaColumn::<u64>::from_values((0..50).collect());
    let mut dmirror: Vec<u64> = (0..50).collect();
    dcol.remove_n(5, 40);
    dmirror.drain(5..45);
    assert_eq!(dcol.to_vec(), dmirror);

    let mut pcol = PrefixColumn::<u64>::from_values((1..=30).collect());
    pcol.remove_n(3, 20);
    assert_eq!(pcol.len(), 10);
    assert_eq!(
        pcol.get_prefix(pcol.len()),
        (1..=3).sum::<u64>() as u128 + (24..=30).sum::<u64>() as u128
    );
}

#[test]
#[should_panic(expected = "splice range out of bounds")]
fn remove_n_out_of_bounds_panics() {
    let mut col = Column::<u64>::from_values((0..10).collect());
    col.remove_n(5, 6);
}

// ── Wire-format golden tests ─────────────────────────────────────────────────
//
// Byte-exact fixtures freezing the save() format.  Captured on branch
// `hexane_cleanup` at the point the v0 implementation was removed, while
// the v0<->v1 byte-parity fuzz tests were still present and green — so
// these bytes ARE the v0-compatible automerge column format.
//
// If one of these assertions fails, the wire format changed.  That is a
// compatibility break with every existing automerge document: stop and
// think, don't update the fixture.

fn golden_rle<T>(values: Vec<T>, fixture: &[u8])
where
    T: crate::ColumnValueRef + Clone + PartialEq + std::fmt::Debug + crate::AsColumnRef<T>,
{
    let col = Column::<T>::from_values(values.clone());
    assert_eq!(
        col.save(),
        fixture,
        "save() bytes drifted from the frozen format"
    );
    let loaded = Column::<T>::load(fixture).unwrap();
    assert_eq!(loaded.len(), values.len(), "reload length");
    for (i, v) in values.iter().enumerate() {
        assert!(
            <T as crate::ColumnValueRef>::eq(loaded.get(i).unwrap(), v.as_column_ref()),
            "reload mismatch at {i}"
        );
    }
}

#[test]
fn golden_format_rle_u64() {
    golden_rle::<u64>(
        vec![1, 1, 1, 2, 3, 4, 5, 5, 5, 5],
        &[3, 1, 125, 2, 3, 4, 4, 5],
    );
}

#[test]
fn golden_format_rle_opt_u64() {
    golden_rle::<Option<u64>>(
        vec![None, None, Some(1), Some(1), None, Some(2), Some(300)],
        &[0, 2, 2, 1, 0, 1, 126, 2, 172, 2],
    );
}

#[test]
fn golden_format_rle_str() {
    golden_rle::<String>(
        vec!["a".into(), "a".into(), "bb".into(), "ccc".into()],
        &[2, 1, 97, 126, 2, 98, 98, 3, 99, 99, 99],
    );
}

#[test]
fn golden_format_rle_opt_str() {
    golden_rle::<Option<String>>(
        vec![Some("x".into()), None, None, Some("yz".into())],
        &[127, 1, 120, 0, 2, 127, 2, 121, 122],
    );
}

#[test]
fn golden_format_rle_bytes() {
    golden_rle::<Vec<u8>>(
        vec![vec![1, 2], vec![1, 2], vec![3]],
        &[2, 2, 1, 2, 127, 1, 3],
    );
}

#[test]
fn golden_format_bool() {
    golden_rle::<bool>(vec![false, false, true, true, true, false], &[2, 3, 1]);
    // A column starting true carries the zero-count false pad.
    golden_rle::<bool>(vec![true, true, false], &[0, 2, 1]);
}

#[test]
fn golden_format_delta_i64() {
    let values = vec![10i64, 20, 30, 25, 25, -5];
    let fixture: &[u8] = &[3, 10, 125, 123, 0, 98];
    let col = DeltaColumn::<i64>::from_values(values.clone());
    assert_eq!(
        col.save(),
        fixture,
        "delta save() drifted from the frozen format"
    );
    let loaded = DeltaColumn::<i64>::load(fixture).unwrap();
    assert_eq!(loaded.to_vec(), values);
}

#[test]
fn golden_format_delta_opt_i64() {
    let values = vec![None, Some(0i64), Some(2), Some(3), None, Some(10)];
    let fixture: &[u8] = &[0, 1, 125, 0, 2, 1, 0, 1, 127, 7];
    let col = DeltaColumn::<Option<i64>>::from_values(values.clone());
    assert_eq!(
        col.save(),
        fixture,
        "delta save() drifted from the frozen format"
    );
    let loaded = DeltaColumn::<Option<i64>>::load(fixture).unwrap();
    assert_eq!(loaded.to_vec(), values);
}

#[test]
fn next_run_merges_across_slabs_strings_and_prefix() {
    // Slab cuts land on run boundaries, so adjacent slabs holding equal
    // values arise from edits: here replacing the value just before a slab
    // boundary with the value just after it. next_run must merge the two
    // physical runs — a caller should never observe slab boundaries.
    let vals: Vec<Option<String>> = ["a", "b", "c", "d"]
        .iter()
        .map(|s| Some(s.to_string()))
        .collect();
    let mut col = Column::<Option<String>>::from_values_with_max_segments(vals, 2);
    assert!(col.slab_count() > 1, "need multiple slabs for this test");
    // replace "b" (end of slab 1) with "c" (start of slab 2)
    col.splice(1, 1, vec![Some("c".to_string())]);
    assert!(
        col.slab_count() > 1,
        "edit should not have merged the slabs"
    );
    assert!(
        !col.slab_lens().contains(&0),
        "splices must never leave empty slabs behind"
    );
    let mut iter = col.iter();
    let runs: Vec<(usize, Option<String>)> = std::iter::from_fn(|| {
        iter.next_run()
            .map(|r| (r.count, r.value.map(|s| s.to_string())))
    })
    .collect();
    assert_eq!(
        runs,
        vec![
            (1, Some("a".to_string())),
            (2, Some("c".to_string())),
            (1, Some("d".to_string())),
        ],
        "equal-valued runs must merge across slab boundaries"
    );

    // Same shape for the bool prefix column (the automerge insert column):
    // deleting the `true` at the start of slab 2 leaves false|false at the
    // boundary.
    let mut col = PrefixColumn::<bool>::with_max_segments(2);
    col.splice(0, 0, vec![true, false, true, false]);
    assert!(col.slab_count() > 1, "need multiple slabs for this test");
    col.splice(2, 1, Vec::<bool>::new());
    assert!(
        col.slab_count() > 1,
        "edit should not have merged the slabs"
    );
    assert!(
        !col.values().slab_lens().contains(&0),
        "splices must never leave empty slabs behind"
    );
    let mut iter = col.iter();
    let runs: Vec<(usize, bool)> =
        std::iter::from_fn(|| iter.next_run().map(|r| (r.count, r.value.value))).collect();
    assert_eq!(
        runs,
        vec![(1, true), (2, false)],
        "prefix iter runs must merge across slab boundaries"
    );
}

#[test]
fn next_run_never_yields_adjacent_equal_runs_at_default_config() {
    // ~150 runs at the default max_segments so slabs split naturally, then
    // an edit makes the values on both sides of the first slab boundary
    // equal. The contract: next_run coalesces runs regardless of slab
    // layout, so consecutive runs never carry equal values.
    let vals: Vec<Option<String>> = (0..300).map(|i| Some(format!("k{}", i / 2))).collect();
    let mut col = Column::<Option<String>>::from_values(vals);
    assert!(col.slab_count() > 1, "need multiple slabs");
    let boundary = col.slab_lens()[0];
    let after: Option<String> = col.get(boundary).flatten().map(|v| v.to_string());
    col.splice(boundary - 1, 1, vec![after]);
    assert!(
        col.slab_count() > 1,
        "edit should not have merged the slabs"
    );

    let mut iter = col.iter();
    let mut total = 0;
    let mut prev: Option<Option<String>> = None;
    while let Some(run) = iter.next_run() {
        let value = run.value.map(|s| s.to_string());
        if let Some(prev) = &prev {
            assert_ne!(prev, &value, "adjacent runs must never be equal");
        }
        total += run.count;
        prev = Some(value);
    }
    assert_eq!(total, 300);

    // same contract for the bool prefix column: delete the `true` at (or
    // just before) the first slab boundary, leaving false|false across it
    let vals: Vec<bool> = (0..300).map(|i| i % 2 == 0).collect();
    let mut col = PrefixColumn::<bool>::new();
    col.splice(0, 0, vals);
    assert!(col.slab_count() > 1, "need multiple slabs");
    let boundary = col.values().slab_lens()[0];
    let at_boundary = col.get(boundary).map(|pv| pv.value).unwrap_or(false);
    let del = if at_boundary { boundary } else { boundary - 1 };
    col.splice(del, 1, Vec::<bool>::new());
    assert!(
        col.slab_count() > 1,
        "edit should not have merged the slabs"
    );

    let mut iter = col.iter();
    let mut total = 0;
    let mut prev: Option<bool> = None;
    while let Some(run) = iter.next_run() {
        let value = run.value.value;
        if let Some(prev) = prev {
            assert_ne!(prev, value, "adjacent runs must never be equal");
        }
        total += run.count;
        prev = Some(value);
    }
    assert_eq!(total, 299);
}

// ── streaming load (load_iter-backed load_with) ─────────────────────────────

fn assert_load_roundtrip_bytes<T>(saved: &[u8], expected_len: usize)
where
    T: crate::RleValue
        + crate::ColumnValueRef<Encoding<crate::Leb128> = crate::RleEncoding<T>>
        + for<'a> crate::ColumnValueRef<Get<'a> = T>
        + Clone
        + PartialEq
        + std::fmt::Debug
        + 'static,
{
    for max_seg in [2usize, 4, 8, 64] {
        let col =
            Column::<T>::load_with(saved, LoadOpts::new().with_max_segments(max_seg)).unwrap();
        assert_eq!(col.len(), expected_len, "len, max_seg={max_seg}");
        assert_eq!(col.save(), saved, "save roundtrip, max_seg={max_seg}");
    }
}

#[test]
fn load_roundtrips_across_shapes() {
    // long literal run (forces literal splitting), repeats, mixed
    for vals in [
        (0..300).collect::<Vec<u64>>(),
        (0..300).map(|i| i / 50).collect(),
        (0..300).map(|i| if i % 7 == 0 { i } else { 9 }).collect(),
    ] {
        let saved = Column::<u64>::from_values(vals.clone()).save();
        assert_load_roundtrip_bytes::<u64>(&saved, vals.len());
    }

    let nullable: Vec<Option<u64>> = (0..200)
        .map(|i| if i % 5 == 0 { None } else { Some(i / 3) })
        .collect();
    let saved = Column::<Option<u64>>::from_values(nullable.clone()).save();
    for max_seg in [2usize, 8, 64] {
        let col =
            Column::<Option<u64>>::load_with(&saved, LoadOpts::new().with_max_segments(max_seg))
                .unwrap();
        assert_eq!(col.to_vec(), nullable);
        assert_eq!(col.save(), saved);
    }

    let strings: Vec<String> = (0..100)
        .map(|i| {
            if i % 4 == 0 {
                "repeated".to_string()
            } else {
                format!("item_{i}")
            }
        })
        .collect();
    let saved = Column::<String>::from_values(strings.clone()).save();
    for max_seg in [2usize, 8, 64] {
        let col = Column::<String>::load_with(&saved, LoadOpts::new().with_max_segments(max_seg))
            .unwrap();
        assert_eq!(col.to_vec(), strings);
        assert_eq!(col.save(), saved);
    }

    let bools: Vec<bool> = (0..500).map(|i| (i / 13) % 2 == 0).collect();
    let saved = Column::<bool>::from_values(bools.clone()).save();
    for max_seg in [2usize, 8, 64] {
        let col =
            Column::<bool>::load_with(&saved, LoadOpts::new().with_max_segments(max_seg)).unwrap();
        assert_eq!(col.to_vec(), bools);
        assert_eq!(col.save(), saved);
    }

    // prefix column: weights must come out right for prefix queries
    let counts: Vec<u32> = (0..400).map(|i| (i % 5) as u32).collect();
    let saved = PrefixColumn::<u32>::from_values(counts.clone()).save();
    let col = PrefixColumn::<u32>::load_with(&saved, LoadOpts::new()).unwrap();
    let mut total = 0u64;
    for (pos, c) in counts.iter().enumerate() {
        assert_eq!(col.get_prefix(pos), total, "prefix at {pos}");
        total += *c as u64;
    }
    assert_eq!(col.get_prefix(counts.len()), total);
}

#[test]
fn load_empty_and_fill_and_length() {
    let col =
        Column::<u64>::load_with(&[], LoadOpts::new().with_length(5).with_fill(7u64)).unwrap();
    assert_eq!(col.to_vec(), vec![7u64; 5]);
    assert!(Column::<u64>::load_with(&[], LoadOpts::new().with_length(5)).is_err());

    // length mismatch caught
    let saved = Column::<u64>::from_values((0..10).collect()).save();
    assert!(Column::<u64>::load_with(&saved, LoadOpts::new().with_length(11)).is_err());
}

#[test]
fn load_rejects_non_canonical_input() {
    // Non-canonical run structure — anything a canonical encoder would
    // have merged or never emitted — is a load error, both when draining
    // (`load_with`) and when pulling the run stream.
    let cases: &[&[u8]] = &[
        &[0x01, 0x05],             // repeat with count 1
        &[0x02, 0x05, 0x02, 0x05], // adjacent equal repeats
        &[0x02, 0x05, 0x7f, 0x05], // repeat then equal literal
        &[0x7f, 0x05, 0x7f, 0x05], // adjacent literal runs
        &[0x7e, 0x05, 0x05],       // literal with consecutive equal values
        &[0x7f, 0x05, 0x02, 0x05], // literal then equal repeat
        &[0x00, 0x00],             // null run with count 0 (nullable col below)
    ];
    for bytes in cases {
        assert!(
            Column::<u64>::load_with(bytes, LoadOpts::new()).is_err(),
            "load should reject {bytes:?}"
        );
        let mut it = crate::RleEncoding::<u64>::load_iter(bytes, 64);
        let mut errored = false;
        loop {
            match crate::LoadIterApi::try_next_run(&mut it) {
                Err(_) => {
                    errored = true;
                    break;
                }
                Ok(None) => break,
                Ok(Some(_)) => {}
            }
        }
        assert!(errored, "run stream should reject {bytes:?}");
    }
    // adjacent null runs (needs a nullable column)
    let adjacent_nulls: &[u8] = &[0x00, 0x01, 0x00, 0x01];
    assert!(Column::<Option<u64>>::load_with(adjacent_nulls, LoadOpts::new()).is_err());
    // count-0 null run
    let zero_null: &[u8] = &[0x00, 0x00];
    assert!(Column::<Option<u64>>::load_with(zero_null, LoadOpts::new()).is_err());
}

#[test]
fn load_rejects_bad_contents() {
    // null in non-nullable
    assert!(Column::<u64>::load_with(&[0x00, 0x01], LoadOpts::new()).is_err());
    // truncated value bytes
    assert!(Column::<u64>::load_with(&[0x02], LoadOpts::new()).is_err());
    // invalid utf8 in a string column: repeat count 2, len 1, 0xff
    assert!(Column::<String>::load_with(&[0x02, 0x01, 0xff], LoadOpts::new()).is_err());
}

#[test]
fn load_iter_partial_consume_then_error() {
    use crate::encoding::LoadIterApi;
    // one valid run followed by a malformed tail: the error surfaces when
    // the iterator reaches it, not before
    let mut bytes = Column::<u64>::from_values(vec![5, 5, 5]).save();
    bytes.extend_from_slice(&[0x03]); // repeat header with missing value
    let mut iter = crate::RleEncoding::<u64>::load_iter(&bytes, 64);
    let first = LoadIterApi::try_next_run(&mut iter);
    match first {
        Err(_) => {}
        Ok(_) => assert!(LoadIterApi::try_next_run(&mut iter).is_err()),
    }

    // run iteration over valid bytes
    let good = Column::<u64>::from_values(vec![5, 5, 5]).save();
    let mut it = crate::RleEncoding::<u64>::load_iter(&good, 64);
    let run = LoadIterApi::try_next_run(&mut it).unwrap().unwrap();
    assert_eq!((run.count, run.value), (3, 5));
    assert!(LoadIterApi::try_next_run(&mut it).unwrap().is_none());
}

proptest! {
    #[test]
    fn load_roundtrip_proptest_streaming(
        values in prop::collection::vec(prop::option::of(0u64..50), 0..600),
        max_seg in 2usize..32,
    ) {
        let saved = Column::<Option<u64>>::from_values(values.clone()).save();
        let col = Column::<Option<u64>>::load_with(
            &saved, LoadOpts::new().with_max_segments(max_seg)).unwrap();
        prop_assert_eq!(col.to_vec(), values);
        prop_assert_eq!(col.save(), saved);
    }
}

// ── Incremental weight accumulation during load ─────────────────────────────
//
// `WF::ACCUMULATES` weights (prefix sums, delta aggregates) are built as
// runs stream past the loader instead of a `WF::compute` re-decode at
// `finalize`. Every query below descends the index through the
// accumulated weights, so a mismatch with `compute` semantics fails.

#[test]
fn load_accumulates_prefix_weights() {
    let mut seed = 0x5EEDu64;
    let vals: Vec<u64> = (0..5_000).map(|_| xorshift(&mut seed) % 7).collect();
    let saved = PrefixColumn::<u64>::from_values(vals.clone()).save();
    // small max_segments → many slabs → many boundary attributions
    let col = PrefixColumn::<u64>::load_with(&saved, LoadOpts::new().with_max_segments(4)).unwrap();

    let mut running = 0u128;
    for (i, &v) in vals.iter().enumerate() {
        let pv = col.get(i).unwrap();
        assert_eq!(pv.value, v, "value at {i}");
        assert_eq!(pv.prefix(), running, "prefix at {i}");
        running += v as u128;
        assert_eq!(pv.total(), running, "total at {i}");
    }
}

#[test]
fn load_accumulates_prefix_weights_partial_consume() {
    // consumer pulls some runs before finalize; the weights must come
    // out the same as an untouched load
    let mut seed = 0xACC0u64;
    let vals: Vec<u64> = (0..2_000).map(|_| xorshift(&mut seed) % 5).collect();
    let saved = PrefixColumn::<u64>::from_values(vals.clone()).save();

    let mut iter = PrefixColumn::<u64>::load_iter(&saved, LoadOpts::new().with_max_segments(4));
    for _ in 0..25 {
        iter.try_next_run().unwrap().unwrap();
    }
    let col = iter.finalize().unwrap();

    let mut running = 0u128;
    for (i, &v) in vals.iter().enumerate() {
        let pv = col.get(i).unwrap();
        assert_eq!((pv.value, pv.total()), (v, running + v as u128), "at {i}");
        running += v as u128;
    }
}

#[test]
fn prefix_load_rejects_non_canonical_input() {
    // Adjacent equal repeat runs are a load error for accumulating
    // (prefix/delta) columns too — the canonicality check runs at the
    // wire level, beneath the weight machinery.
    let bytes: Vec<u8> = [0x02, 0x05].repeat(200);
    assert!(PrefixColumn::<u64>::load_with(&bytes, LoadOpts::new().with_max_segments(4)).is_err());
}

#[test]
fn load_accumulates_delta_agg_weights() {
    let mut seed = 0xDE17Au64;
    let vals: Vec<u64> = (0..3_000).map(|_| xorshift(&mut seed) % 100).collect();
    let saved = DeltaColumn::<u64>::from_values(vals.clone()).save();
    let col = DeltaColumn::<u64>::load_with(&saved, LoadOpts::new().with_max_segments(4)).unwrap();

    assert_eq!(col.iter().collect::<Vec<_>>(), vals);
    // find_by_value prunes slabs via the accumulated min/max aggregates
    // and realizes values from the accumulated totals
    for target in 0..100 {
        let got: Vec<usize> = col.find_by_value(target).collect();
        let want: Vec<usize> = vals
            .iter()
            .enumerate()
            .filter(|(_, &v)| v == target)
            .map(|(i, _)| i)
            .collect();
        assert_eq!(got, want, "find_by_value({target})");
    }
}

#[test]
fn load_accumulates_delta_agg_weights_nullable() {
    let mut seed = 0x0511u64;
    let vals: Vec<Option<i64>> = (0..3_000)
        .map(|_| {
            let r = xorshift(&mut seed);
            if r.is_multiple_of(10) {
                None
            } else {
                Some((r % 200) as i64 - 100)
            }
        })
        .collect();
    let saved = DeltaColumn::<Option<i64>>::from_values(vals.clone()).save();
    let col = DeltaColumn::<Option<i64>>::load_with(&saved, LoadOpts::new().with_max_segments(4))
        .unwrap();

    assert_eq!(col.iter().collect::<Vec<_>>(), vals);
    for target in -100i64..100 {
        let got: Vec<usize> = col.find_by_value(Some(target)).collect();
        let want: Vec<usize> = vals
            .iter()
            .enumerate()
            .filter(|(_, &v)| v == Some(target))
            .map(|(i, _)| i)
            .collect();
        assert_eq!(got, want, "find_by_value({target})");
    }
}

/// An iterator born over an empty range must still be *positioned* at
/// its start: windows get re-extended (`set_max`/`shift`) and then
/// advanced, and an unpositioned iterator either yields nothing
/// (`next`) or trips `advance_to_slab`'s `pos >= self.pos` invariant
/// (`nth`) when the start sits mid-slab.
#[test]
fn empty_born_iter_extends_with_next() {
    let mut c: Column<u64> = Column::default();
    for i in 0..40u64 {
        c.push(i);
    }
    let mut it = c.iter_range(5..5);
    assert_eq!(it.pos(), 5);
    assert_eq!(it.next(), None);
    it.set_max(8);
    assert_eq!(it.next(), Some(5), "extended empty-born iter yields at pos");
    assert_eq!(it.next(), Some(6));
    assert_eq!(it.pos(), 7);
}

#[test]
fn empty_born_iter_extends_with_shift() {
    // mirrors automerge's batch apply: a scope narrows to p..p, the
    // next object switch shifts the same iterator forward
    let mut c: Column<u64> = Column::default();
    for i in 0..40u64 {
        c.push(i);
    }
    let mut it = c.iter_range(5..5);
    it.shift(6..6);
    assert_eq!(it.pos(), 6);
    it.set_max(10);
    assert_eq!(it.next(), Some(6));
}

#[test]
fn empty_born_iter_multi_slab_nth() {
    let mut c: Column<u64> = Column::default();
    for i in 0..2000u64 {
        c.push(i);
    }
    assert!(c.slab_count() > 1, "need multiple slabs");
    let mut it = c.iter_range(1000..1000);
    it.set_max(c.len());
    // far nth exercises the slab-jump slow path
    assert_eq!(it.nth(500), Some(1500));
    assert_eq!(it.pos(), 1501);
    // empty-born at/past the data end stays a clean end iterator
    let mut end_it = c.iter_range(2000..2000);
    end_it.set_max(3000);
    assert_eq!(end_it.next(), None);
}

#[test]
fn delta_scope_to_value_basic() {
    // same shape as scope_to_value_basic, delta-encoded
    let data: Vec<u64> = vec![
        2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 4, 4, 4, 4, 5, 5, 5, 5, 6, 6, 6, 8, 9, 9,
    ];
    let col = DeltaColumn::<u64>::from_values(data);

    assert_eq!(col.scope_to_value(4, ..), 7..15);
    assert_eq!(col.scope_to_value(4, ..11), 7..11);
    assert_eq!(col.scope_to_value(4, ..8), 7..8);
    assert_eq!(col.scope_to_value(4, 0..1), 1..1);
    assert_eq!(col.scope_to_value(4, 8..9), 8..9);
    assert_eq!(col.scope_to_value(4, 9..), 9..15);
    assert_eq!(col.scope_to_value(4, 14..16), 14..15);

    assert_eq!(col.scope_to_value(2, ..), 0..3);
    assert_eq!(col.scope_to_value(7, ..), 22..22);
    assert_eq!(col.scope_to_value(8, ..), 22..23);
    assert_eq!(col.scope_to_value(9, ..), 23..25);
    // insertion points at the extremes
    assert_eq!(col.scope_to_value(1, ..), 0..0);
    assert_eq!(col.scope_to_value(10, ..), 25..25);
}

#[test]
fn delta_scope_to_value_nullable() {
    // nulls sort first
    let data: Vec<Option<i64>> = vec![
        None,
        None,
        Some(-5),
        Some(-5),
        Some(0),
        Some(3),
        Some(3),
        Some(3),
        Some(7),
    ];
    let col = DeltaColumn::<Option<i64>>::from_values(data);

    assert_eq!(col.scope_to_value(None, ..), 0..2);
    assert_eq!(col.scope_to_value(Some(-5), ..), 2..4);
    assert_eq!(col.scope_to_value(Some(3), ..), 5..8);
    assert_eq!(col.scope_to_value(Some(1), ..), 5..5);
    assert_eq!(col.scope_to_value(Some(7), 6..), 8..9);
}

#[test]
fn delta_scope_to_value_matches_plain_column() {
    // multi-slab sorted data: the delta version's tree descent must
    // agree with the plain column's scan on every target and window
    use rand::RngExt;
    use rand::SeedableRng;
    let mut rng = rand::rngs::SmallRng::seed_from_u64(31415);
    for _ in 0..20 {
        let mut vals: Vec<u64> = (0..2000).map(|_| rng.random_range(0..300u64)).collect();
        vals.sort();
        let plain = Column::<u64>::from_values(vals.clone());
        let delta = DeltaColumn::<u64>::from_values(vals.clone());
        assert!(delta.slab_count() > 1, "need multiple slabs");
        for _ in 0..200 {
            let target = rng.random_range(0..310u64);
            let a = rng.random_range(0..=vals.len());
            let b = rng.random_range(0..=vals.len());
            let (lo, hi) = (a.min(b), a.max(b));
            assert_eq!(
                delta.scope_to_value(target, lo..hi),
                plain.scope_to_value(target, lo..hi),
                "target {target} window {lo}..{hi}"
            );
        }
    }
}

// ── Alternate-codec plumbing ─────────────────────────────────────────────────
//
// End-to-end proof that the codec parameter reaches every path: a toy
// length-prefixed big-endian codec, wire-incompatible with LEB128, driven
// through column build / splice / save / load / bool / delta / string.
mod alt_codec {
    use crate::codec::{Codec, VarBuf};
    use crate::{Column, DeltaColumn, Leb128, PackError};

    /// Test codec: one length byte (0–8), then that many big-endian bytes
    /// of the value (minimal — no leading zero bytes).  Signed via zigzag.
    /// Deliberately nothing like LEB128, so any path that misses the codec
    /// parameter produces garbage and fails the roundtrip.
    #[derive(Debug)]
    struct BeLen;

    fn zigzag(n: i64) -> u64 {
        ((n << 1) ^ (n >> 63)) as u64
    }
    fn unzigzag(z: u64) -> i64 {
        ((z >> 1) as i64) ^ -((z & 1) as i64)
    }

    impl Codec for BeLen {
        fn encode_unsigned(n: u64) -> VarBuf {
            let mut out = VarBuf::new();
            let len = (8 - n.leading_zeros() as usize / 8).min(8);
            out.push(len as u8);
            for i in (0..len).rev() {
                out.push((n >> (i * 8)) as u8);
            }
            out
        }
        fn encode_signed(n: i64) -> VarBuf {
            Self::encode_unsigned(zigzag(n))
        }
        fn read_unsigned(data: &[u8]) -> Option<(usize, u64)> {
            let len = *data.first()? as usize;
            if len > 8 || data.len() < 1 + len {
                return None;
            }
            let mut v = 0u64;
            for &b in &data[1..1 + len] {
                v = (v << 8) | b as u64;
            }
            Some((1 + len, v))
        }
        fn read_signed(data: &[u8]) -> Option<(usize, i64)> {
            let (n, z) = Self::read_unsigned(data)?;
            Some((n, unzigzag(z)))
        }
        fn try_read_unsigned(data: &[u8]) -> Result<(usize, u64), PackError> {
            Self::read_unsigned(data).ok_or(PackError::BadFormat)
        }
        fn try_read_signed(data: &[u8]) -> Result<(usize, i64), PackError> {
            Self::read_signed(data).ok_or(PackError::BadFormat)
        }
        /// Length from the first byte — no decode, like bijou64.
        fn unsigned_len(data: &[u8]) -> Option<usize> {
            let len = *data.first()? as usize;
            (len <= 8 && data.len() > len).then_some(1 + len)
        }
        fn signed_len(data: &[u8]) -> Option<usize> {
            Self::unsigned_len(data)
        }
    }

    #[test]
    fn prefix_column() {
        use crate::PrefixColumn;
        let values: Vec<u64> = (1..100u64).collect();
        let mut col: PrefixColumn<u64, BeLen> = PrefixColumn::default();
        col.splice(0, 0usize, values.clone());
        assert_eq!(col.values().to_vec(), values);
        // prefix sums: seek to the position where the running total crosses
        let leb: PrefixColumn<u64> = {
            let mut c = PrefixColumn::default();
            c.splice(0, 0usize, values.clone());
            c
        };
        assert_ne!(col.values().save(), leb.values().save());
    }

    #[test]
    fn u64_column_roundtrip_and_wire_divergence() {
        let values: Vec<u64> = (0..500u64).map(|i| i * 37 % 1000).collect();
        let leb: Column<u64> = Column::from_values(values.clone());
        let alt: Column<u64, BeLen> = Column::from_values(values.clone());
        assert_eq!(alt.to_vec(), values);
        assert_ne!(
            leb.save(),
            alt.save(),
            "codecs must produce different bytes"
        );
        // save → load in the same codec
        let loaded = Column::<u64, BeLen>::load(&alt.save()).unwrap();
        assert_eq!(loaded.to_vec(), values);
        // loading alt bytes as LEB128 must not silently succeed with the
        // same values
        let cross = Column::<u64>::load(&alt.save());
        assert!(cross.is_err() || cross.unwrap().to_vec() != values);
    }

    #[test]
    fn splice_and_nullable() {
        let mut col: Column<Option<u64>, BeLen> = Column::new();
        col.splice(0, 0, vec![Some(1u64), None, None, Some(300), Some(300)]);
        col.splice(2, 1, vec![Some(70000u64)]);
        assert_eq!(
            col.to_vec(),
            vec![Some(1), None, Some(70000), Some(300), Some(300)]
        );
        let loaded = Column::<Option<u64>, BeLen>::load(&col.save()).unwrap();
        assert_eq!(loaded.to_vec(), col.to_vec());
    }

    #[test]
    fn string_and_bool_columns() {
        let strings = vec!["alpha", "alpha", "beta", "gamma"];
        let mut scol: Column<String, BeLen> = Column::new();
        scol.splice(0, 0, strings.clone());
        let sloaded = Column::<String, BeLen>::load(&scol.save()).unwrap();
        assert_eq!(sloaded.iter().collect::<Vec<_>>(), strings);

        let bools = vec![true, true, false, true, false, false, false, true];
        let mut bcol: Column<bool, BeLen> = Column::new();
        bcol.splice(0, 0, bools.clone());
        let bloaded = Column::<bool, BeLen>::load(&bcol.save()).unwrap();
        assert_eq!(bloaded.to_vec(), bools);
    }

    #[test]
    fn delta_column() {
        let values: Vec<u64> = (0..200u64).map(|i| i * 3).collect();
        let col: DeltaColumn<u64, BeLen> = values.iter().copied().collect();
        assert_eq!(col.iter().collect::<Vec<_>>(), values);
        let leb_col: DeltaColumn<u64, Leb128> = values.iter().copied().collect();
        assert_ne!(col.save(), leb_col.save());
        let loaded = DeltaColumn::<u64, BeLen>::load(&col.save()).unwrap();
        assert_eq!(loaded.iter().collect::<Vec<_>>(), values);
    }
}

// ── Bijou64 codec (feature-gated) ───────────────────────────────────────────
#[cfg(feature = "bijou64")]
mod bijou64_codec {
    use crate::codec::Codec;
    use crate::{Bijou64, Column, DeltaColumn, Leb128, PrefixColumn};

    /// Tier boundaries from the bijou64 spec, plus extremes.
    const UNSIGNED_EDGES: &[u64] = &[
        0,
        1,
        247,
        248,
        503,
        504,
        66_039,
        66_040,
        16_843_255,
        16_843_256,
        4_311_810_551,
        4_311_810_552,
        u64::MAX - 1,
        u64::MAX,
    ];

    const SIGNED_EDGES: &[i64] = &[0, 1, -1, 123, 124, -124, -125, i64::MAX, i64::MIN];

    #[test]
    fn codec_roundtrip_boundaries() {
        for &v in UNSIGNED_EDGES {
            let enc = Bijou64::encode_unsigned(v);
            assert_eq!(enc.len() as u64, Bijou64::unsigned_size(v), "size {v}");
            assert_eq!(
                Bijou64::unsigned_len(&enc),
                Some(enc.len()),
                "len-from-first-byte {v}"
            );
            assert_eq!(Bijou64::read_unsigned(&enc), Some((enc.len(), v)));
        }
        for &v in SIGNED_EDGES {
            let enc = Bijou64::encode_signed(v);
            assert_eq!(enc.len() as u64, Bijou64::signed_size(v), "size {v}");
            assert_eq!(Bijou64::read_signed(&enc), Some((enc.len(), v)));
        }
        // zigzag keeps small signed values in one byte, wider than LEB128
        assert_eq!(Bijou64::signed_size(123), 1);
        assert_eq!(Bijou64::signed_size(-124), 1);
        assert_eq!(Leb128::signed_size(123), 2);
    }

    #[test]
    fn truncated_input_errors() {
        let enc = Bijou64::encode_unsigned(70_000);
        assert!(enc.len() > 1);
        for cut in 0..enc.len() {
            assert!(Bijou64::read_unsigned(&enc[..cut]).is_none(), "cut {cut}");
            assert!(
                Bijou64::try_read_unsigned(&enc[..cut]).is_err(),
                "cut {cut}"
            );
        }
    }

    /// Tier-8 payloads whose offset+payload exceeds u64::MAX are the one
    /// non-canonical byte pattern the format admits — must be rejected.
    #[test]
    fn tier8_overflow_rejected() {
        let bytes = [0xFFu8; 9]; // offset[8] + (2^64 - 1) overflows
        assert!(Bijou64::read_unsigned(&bytes).is_none());
        assert!(Bijou64::try_read_unsigned(&bytes).is_err());
        // u64::MAX itself decodes fine
        let enc = Bijou64::encode_unsigned(u64::MAX);
        assert_eq!(Bijou64::read_unsigned(&enc), Some((9, u64::MAX)));
    }

    /// Spec wire-format check: exact bytes for the documented tier table,
    /// matching the reference `bijou64` crate.
    #[test]
    fn wire_format_matches_spec() {
        assert_eq!(&*Bijou64::encode_unsigned(0), &[0x00]);
        assert_eq!(&*Bijou64::encode_unsigned(247), &[0xF7]);
        assert_eq!(&*Bijou64::encode_unsigned(248), &[0xF8, 0x00]);
        assert_eq!(&*Bijou64::encode_unsigned(503), &[0xF8, 0xFF]);
        assert_eq!(&*Bijou64::encode_unsigned(504), &[0xF9, 0x00, 0x00]);
        assert_eq!(&*Bijou64::encode_unsigned(66_039), &[0xF9, 0xFF, 0xFF]);
        assert_eq!(
            &*Bijou64::encode_unsigned(66_040),
            &[0xFA, 0x00, 0x00, 0x00]
        );
        // big-endian payload: lexicographic byte order == numeric order
        assert!(
            Bijou64::encode_unsigned(1000).as_bytes() < Bijou64::encode_unsigned(2000).as_bytes()
        );
    }

    #[test]
    fn u64_column_roundtrip_and_wire_divergence() {
        let values: Vec<u64> = (0..500u64)
            .map(|i| i * 37 % 1000)
            .chain(UNSIGNED_EDGES.iter().copied())
            .collect();
        let leb: Column<u64> = Column::from_values(values.clone());
        let alt: Column<u64, Bijou64> = Column::from_values(values.clone());
        assert_eq!(alt.to_vec(), values);
        assert_ne!(
            leb.save(),
            alt.save(),
            "codecs must produce different bytes"
        );
        let loaded = Column::<u64, Bijou64>::load(&alt.save()).unwrap();
        assert_eq!(loaded.to_vec(), values);
    }

    #[test]
    fn splice_and_nullable() {
        let mut col: Column<Option<u64>, Bijou64> = Column::new();
        col.splice(0, 0, vec![Some(1u64), None, None, Some(300), Some(300)]);
        col.splice(2, 1, vec![Some(70000u64)]);
        assert_eq!(
            col.to_vec(),
            vec![Some(1), None, Some(70000), Some(300), Some(300)]
        );
        let loaded = Column::<Option<u64>, Bijou64>::load(&col.save()).unwrap();
        assert_eq!(loaded.to_vec(), col.to_vec());
    }

    #[test]
    fn string_bool_delta_prefix_columns() {
        let strings = vec!["alpha", "alpha", "beta", "gamma"];
        let mut scol: Column<String, Bijou64> = Column::new();
        scol.splice(0, 0, strings.clone());
        let sloaded = Column::<String, Bijou64>::load(&scol.save()).unwrap();
        assert_eq!(sloaded.iter().collect::<Vec<_>>(), strings);

        let bools = vec![true, true, false, true, false, false, false, true];
        let mut bcol: Column<bool, Bijou64> = Column::new();
        bcol.splice(0, 0, bools.clone());
        let bloaded = Column::<bool, Bijou64>::load(&bcol.save()).unwrap();
        assert_eq!(bloaded.to_vec(), bools);

        let values: Vec<u64> = (0..200u64).map(|i| i * 3).collect();
        let dcol: DeltaColumn<u64, Bijou64> = values.iter().copied().collect();
        assert_eq!(dcol.iter().collect::<Vec<_>>(), values);
        let dloaded = DeltaColumn::<u64, Bijou64>::load(&dcol.save()).unwrap();
        assert_eq!(dloaded.iter().collect::<Vec<_>>(), values);

        let mut pcol: PrefixColumn<u64, Bijou64> = PrefixColumn::default();
        pcol.splice(0, 0usize, values.clone());
        assert_eq!(pcol.values().to_vec(), values);
    }

    /// The canonicality argument: bytes that round-trip re-encode to the
    /// same bytes, for every column save.
    #[test]
    fn save_load_save_is_identity() {
        let values: Vec<u64> = (0..2000u64)
            .map(|i| i.wrapping_mul(0x9E37) % 100_000)
            .collect();
        let col: Column<u64, Bijou64> = Column::from_values(values);
        let bytes = col.save();
        let re = Column::<u64, Bijou64>::load(&bytes).unwrap().save();
        assert_eq!(bytes, re);
    }
}

#[cfg(feature = "bijou64")]
mod codec_modules {
    #[test]
    fn module_aliases_pick_the_codec() {
        let vals: Vec<u64> = (0..300u64).collect();

        let leb = {
            use crate::leb128::Column;
            let mut c = Column::<u64>::new();
            c.splice(0, 0, vals.clone());
            c.save()
        };
        let bij = {
            use crate::bijou::Column;
            let mut c = Column::<u64>::new();
            c.splice(0, 0, vals.clone());
            c.save()
        };
        assert_ne!(leb, bij);
        assert_eq!(
            crate::leb128::decoder::<u64>(&leb).collect::<Vec<_>>(),
            vals
        );
        assert_eq!(crate::bijou::decoder::<u64>(&bij).collect::<Vec<_>>(), vals);
        // the alias is the same type as the explicit spelling
        let _: crate::Column<u64, crate::Bijou64> =
            crate::bijou::Column::<u64>::load(&bij).unwrap();
    }
}

/// A write must invalidate suspended iterators. `IterState::try_resume`
/// also compares slab counts, so the case that needs the counter is a
/// splice that leaves the slab count alone.
#[test]
fn splice_invalidates_a_suspended_iter() {
    let mut col = Column::<u64>::from_values((0..100).collect());
    let mut it = col.iter();
    it.next();
    let state = it.suspend();
    assert!(
        state.try_resume(&col).is_ok(),
        "unmutated column should resume"
    );

    let slabs_before = col.slabs.len();
    col.splice(50, 1, std::iter::once(999u64));
    assert_eq!(
        slabs_before,
        col.slabs.len(),
        "test needs a slab-count-preserving splice"
    );

    assert!(
        state.try_resume(&col).is_err(),
        "resume across a write must fail",
    );
}

mod exact_prefix {
    use crate::{Column, ColumnValueRef, DeltaColumn, PackError, PrefixColumn, RawColumn};
    use std::fmt::Debug;

    /// Not a valid start for any encoding (an unterminated varint), so a
    /// read past the column fails loudly.
    const JUNK: &[u8] = &[0xff, 0xff, 0x80];

    fn prefix_len<T: ColumnValueRef>(data: &[u8], n: usize) -> Result<usize, PackError> {
        Column::<T>::load_exactly_n(n, data).map(|(_, len)| len)
    }

    fn delta_len(data: &[u8], n: usize) -> Result<usize, PackError> {
        DeltaColumn::<u64>::load_exactly_n(n, data).map(|(_, len)| len)
    }

    fn round_trip<T: ColumnValueRef + Clone + PartialEq + Debug>(values: Vec<T>) {
        let n = values.len();
        let mut data = Column::<T>::from_values(values.clone()).save();
        let end = data.len();
        data.extend_from_slice(JUNK);
        let (col, len) = Column::<T>::load_exactly_n(n, &data).unwrap();
        let got: Vec<T> = col.iter().map(T::to_owned).collect();
        assert_eq!(got, values);
        assert_eq!(len, end, "{values:?}");
    }

    /// Two columns back to back: the first is found exactly, and the
    /// second loads from the bytes after it.
    fn back_to_back<T: ColumnValueRef + Clone + PartialEq + Debug>(a: Vec<T>, b: Vec<T>) {
        let first = Column::<T>::from_values(a.clone()).save();
        let second = Column::<T>::from_values(b.clone()).save();
        let data = [first.as_slice(), second.as_slice()].concat();
        let (col, len) = Column::<T>::load_exactly_n(a.len(), &data).unwrap();
        assert_eq!(col.iter().map(T::to_owned).collect::<Vec<T>>(), a);
        assert_eq!(len, first.len());
        let (col, len) = Column::<T>::load_exactly_n(b.len(), &data[len..]).unwrap();
        assert_eq!(col.iter().map(T::to_owned).collect::<Vec<T>>(), b);
        assert_eq!(len, second.len());
    }

    fn assert_crosses<T: ColumnValueRef>(data: &[u8], n: usize) {
        assert!(
            matches!(prefix_len::<T>(data, n), Err(PackError::InvalidLength(got, want)) if got > want && want == n),
            "{n} items in {data:?} should cross a run"
        );
    }

    fn assert_short<T: ColumnValueRef>(data: &[u8], n: usize) {
        assert!(
            matches!(prefix_len::<T>(data, n), Err(PackError::InvalidLength(got, want)) if got < want && want == n),
            "{data:?} should hold fewer than {n} items"
        );
    }

    fn assert_zero<T: ColumnValueRef>(data: &[u8]) {
        let (col, len) = Column::<T>::load_exactly_n(0, data).unwrap();
        assert!(col.is_empty());
        assert_eq!(len, 0);
    }

    // ── RLE ─────────────────────────────────────────────────────────────

    #[test]
    fn rle_exact_fit() {
        let data = Column::<u64>::from_values(vec![1, 1, 1, 2, 3, 4, 4]).save();
        assert_eq!(prefix_len::<u64>(&data, 7).unwrap(), data.len());
    }

    #[test]
    fn rle_trailing_column() {
        back_to_back::<u64>(vec![1, 1, 1, 2, 3], vec![3, 3, 9]);
        back_to_back::<u64>(vec![5], vec![5, 5]);
        back_to_back::<String>(vec!["a".into(), "b".into(), "b".into()], vec!["b".into()]);
    }

    #[test]
    fn rle_run_crosses_n() {
        // repeat run of 5
        let data = Column::<u64>::from_values(vec![7; 5]).save();
        assert_crosses::<u64>(&data, 3);
        // a literal run of 4 declares all 4 in its header
        let data = Column::<u64>::from_values(vec![1, 2, 3, 4]).save();
        assert_crosses::<u64>(&data, 2);
        // a literal ending at n followed by a repeat is fine; the repeat
        // crossing is not
        let data = Column::<u64>::from_values(vec![1, 2, 9, 9, 9]).save();
        assert_eq!(prefix_len::<u64>(&data, 2).unwrap(), 3);
        assert_crosses::<u64>(&data, 4);
    }

    #[test]
    fn rle_too_short() {
        let data = Column::<u64>::from_values(vec![1, 1, 2]).save();
        assert_short::<u64>(&data, 4);
        assert_short::<u64>(&[], 1);
        // a literal header promising more values than the bytes hold
        assert!(prefix_len::<u64>(&[0x7d, 0x01, 0x02], 3).is_err());
    }

    #[test]
    fn rle_zero() {
        assert_zero::<u64>(&Column::<u64>::from_values(vec![1, 2]).save());
        assert_zero::<u64>(&[]);
        assert_zero::<u64>(JUNK);
    }

    #[test]
    fn rle_rejects_non_canonical_prefix() {
        // repeat of count 1
        assert!(prefix_len::<u64>(&[0x01, 0x05], 1).is_err());
        // adjacent literal runs
        assert!(prefix_len::<u64>(&[0x7f, 0x01, 0x7f, 0x02], 2).is_err());
        // adjacent repeats of the same value
        assert!(prefix_len::<u64>(&[0x02, 0x05, 0x02, 0x05], 4).is_err());
        // a null in a non-nullable column
        assert!(prefix_len::<u64>(&[0x00, 0x01], 1).is_err());
        // a repeat continuing the literal's last value
        assert!(prefix_len::<u64>(&[0x7f, 0x05, 0x02, 0x05], 3).is_err());
        // non-canonical bytes after the prefix are not read
        assert_eq!(prefix_len::<u64>(&[0x7f, 0x01, 0x7f, 0x02], 1).unwrap(), 2);
    }

    #[test]
    fn rle_round_trip() {
        round_trip::<u64>(vec![]);
        round_trip::<u64>((0..500).map(|i| i / 7 + i % 3).collect());
        round_trip::<i64>((0..300).map(|i| (i % 11) - 5).collect());
        round_trip::<String>((0..200).map(|i| format!("s{}", i / 4)).collect());
        round_trip::<u64>(vec![42; 1000]);
    }

    #[cfg(feature = "bijou64")]
    #[test]
    fn rle_other_codec() {
        use crate::Bijou64;
        let col = Column::<u64, Bijou64>::from_values(vec![1, 1, 2, 3, 3, 3]);
        let mut data = col.save();
        let end = data.len();
        data.extend_from_slice(JUNK);
        let (loaded, len) = Column::<u64, Bijou64>::load_exactly_n(6, &data).unwrap();
        assert_eq!(loaded.to_vec(), col.to_vec());
        assert_eq!(len, end);
    }

    // ── nullable RLE ────────────────────────────────────────────────────

    #[test]
    fn nullable_exact_fit() {
        let data =
            Column::<Option<u64>>::from_values(vec![Some(1), None, None, Some(2), Some(2)]).save();
        assert_eq!(prefix_len::<Option<u64>>(&data, 5).unwrap(), data.len());
    }

    #[test]
    fn nullable_trailing_column() {
        back_to_back::<Option<u64>>(vec![None, None, Some(1)], vec![Some(1), None]);
        back_to_back::<Option<u64>>(vec![None; 4], vec![None]);
        back_to_back::<Option<String>>(vec![Some("x".into()), None], vec![None, Some("y".into())]);
    }

    #[test]
    fn nullable_run_crosses_n() {
        let data = Column::<Option<u64>>::from_values(vec![None; 4]).save();
        assert_crosses::<Option<u64>>(&data, 2);
        let data = Column::<Option<u64>>::from_values(vec![Some(3), None, None, None]).save();
        assert_eq!(prefix_len::<Option<u64>>(&data, 1).unwrap(), 2);
        assert_crosses::<Option<u64>>(&data, 3);
    }

    #[test]
    fn nullable_too_short() {
        let data = Column::<Option<u64>>::from_values(vec![None, Some(1)]).save();
        assert_short::<Option<u64>>(&data, 3);
        // adjacent null runs are rejected, not counted
        assert!(prefix_len::<Option<u64>>(&[0x00, 0x01, 0x00, 0x01], 2).is_err());
    }

    #[test]
    fn nullable_zero() {
        assert_zero::<Option<u64>>(&Column::<Option<u64>>::from_values(vec![None]).save());
    }

    #[test]
    fn nullable_round_trip() {
        round_trip::<Option<u64>>(vec![]);
        round_trip::<Option<u64>>(
            (0..400)
                .map(|i| if (i / 3) % 4 == 0 { None } else { Some(i / 5) })
                .collect(),
        );
        round_trip::<Option<String>>(
            (0..100)
                .map(|i| (i % 3 != 0).then(|| format!("v{}", i / 2)))
                .collect(),
        );
    }

    // ── delta ───────────────────────────────────────────────────────────

    #[test]
    fn delta_exact_fit() {
        let data = DeltaColumn::<u64>::from_values(vec![10, 11, 12, 13, 20]).save();
        assert_eq!(delta_len(&data, 5).unwrap(), data.len());
    }

    #[test]
    fn delta_trailing_column() {
        let a = vec![10u64, 11, 12, 13, 20];
        let b = vec![3u64, 2, 1];
        let first = DeltaColumn::<u64>::from_values(a.clone()).save();
        let second = DeltaColumn::<u64>::from_values(b.clone()).save();
        let data = [first.as_slice(), second.as_slice()].concat();
        let (col, len) = DeltaColumn::<u64>::load_exactly_n(a.len(), &data).unwrap();
        assert_eq!(col.to_vec(), a);
        assert_eq!(len, first.len());
        let (col, len) = DeltaColumn::<u64>::load_exactly_n(b.len(), &data[len..]).unwrap();
        assert_eq!(col.to_vec(), b);
        assert_eq!(len, second.len());
    }

    #[test]
    fn delta_run_crosses_n() {
        // deltas 10 | 1 1 1 | 7: a run of three 1s
        let data = DeltaColumn::<u64>::from_values(vec![10, 11, 12, 13, 20]).save();
        assert_eq!(delta_len(&data, 1).unwrap(), 2);
        assert!(matches!(
            delta_len(&data, 2),
            Err(PackError::InvalidLength(4, 2))
        ));
        assert!(delta_len(&data, 3).is_err());
        assert!(delta_len(&data, 4).is_ok());
    }

    #[test]
    fn delta_too_short() {
        let data = DeltaColumn::<u64>::from_values(vec![1, 2, 3]).save();
        assert!(matches!(
            delta_len(&data, 4),
            Err(PackError::InvalidLength(3, 4))
        ));
    }

    #[test]
    fn delta_zero() {
        let data = DeltaColumn::<u64>::from_values(vec![1, 2, 3]).save();
        let (col, len) = DeltaColumn::<u64>::load_exactly_n(0, &data).unwrap();
        assert!(col.is_empty());
        assert_eq!(len, 0);
    }

    #[test]
    fn delta_round_trip() {
        let values: Vec<u64> = (0..500).map(|i| i * 3 + (i % 7) * 100).collect();
        let mut data = DeltaColumn::<u64>::from_values(values.clone()).save();
        let end = data.len();
        data.extend_from_slice(JUNK);
        let (col, len) = DeltaColumn::<u64>::load_exactly_n(500, &data).unwrap();
        assert_eq!(col.to_vec(), values);
        assert_eq!(len, end);

        let values: Vec<Option<i64>> = (0..300)
            .map(|i| if i % 5 == 0 { None } else { Some(i - 150) })
            .collect();
        let mut data = DeltaColumn::<Option<i64>>::from_values(values.clone()).save();
        let end = data.len();
        data.extend_from_slice(JUNK);
        let (col, len) = DeltaColumn::<Option<i64>>::load_exactly_n(300, &data).unwrap();
        assert_eq!(col.to_vec(), values);
        assert_eq!(len, end);
    }

    #[test]
    fn delta_out_of_domain_fails_the_load() {
        // a lone delta of -1 is structurally fine but not a u64
        let data = DeltaColumn::<i64>::from_values(vec![-1]).save();
        assert!(DeltaColumn::<i64>::load_exactly_n(1, &data).is_ok());
        assert!(delta_len(&data, 1).is_err());
    }

    // ── bool ────────────────────────────────────────────────────────────

    #[test]
    fn bool_exact_fit() {
        let data = Column::<bool>::from_values(vec![false, false, true, true, true, false]).save();
        assert_eq!(prefix_len::<bool>(&data, 6).unwrap(), data.len());
        // n falses are one count; n trues are a zero count then n
        assert_eq!(Column::<bool>::from_values(vec![false; 5]).save(), vec![5]);
        assert_eq!(
            Column::<bool>::from_values(vec![true; 5]).save(),
            vec![0, 5]
        );
        assert_eq!(prefix_len::<bool>(&[5], 5).unwrap(), 1);
        assert_eq!(prefix_len::<bool>(&[0, 5], 5).unwrap(), 2);
    }

    #[test]
    fn bool_trailing_column() {
        back_to_back::<bool>(vec![false, true, true], vec![true, false]);
        back_to_back::<bool>(vec![true; 3], vec![true; 2]);
        back_to_back::<bool>(vec![false; 3], vec![false; 2]);
    }

    #[test]
    fn bool_run_crosses_n() {
        let data = Column::<bool>::from_values(vec![false, false, true, true, true, false]).save();
        assert_eq!(prefix_len::<bool>(&data, 2).unwrap(), 1);
        assert_crosses::<bool>(&data, 4);
        assert_crosses::<bool>(&[0, 5], 3);
    }

    #[test]
    fn bool_too_short() {
        assert_short::<bool>(&[2, 3], 6);
        // a leading zero count and nothing after it
        assert!(prefix_len::<bool>(&[0], 1).is_err());
        assert_short::<bool>(&[], 1);
    }

    #[test]
    fn bool_rejects_non_canonical_prefix() {
        // a zero count after the first run
        assert!(prefix_len::<bool>(&[2, 0, 3], 5).is_err());
        // a malformed count
        assert!(prefix_len::<bool>(&[0x80], 1).is_err());
    }

    #[test]
    fn bool_zero() {
        assert_zero::<bool>(&[3]);
        assert_zero::<bool>(&[0, 3]);
    }

    #[test]
    fn bool_round_trip() {
        round_trip::<bool>(vec![]);
        round_trip::<bool>((0..500).map(|i| (i / 3) % 2 == 0 || i % 7 == 0).collect());
        round_trip::<bool>(vec![true; 300]);
        round_trip::<bool>(vec![false; 300]);
    }

    // ── other column types ──────────────────────────────────────────────

    #[test]
    fn prefix_column_load_exactly_n() {
        let values = vec![1u64, 1, 2, 5, 5, 5];
        let mut data = PrefixColumn::<u64>::from_values(values.clone()).save();
        data.extend_from_slice(JUNK);
        let end = data.len() - JUNK.len();
        let (col, len) = PrefixColumn::<u64>::load_exactly_n(6, &data).unwrap();
        assert_eq!(col.to_vec(), values);
        assert_eq!(len, end);
        assert!(PrefixColumn::<u64>::load_exactly_n(4, &data).is_err());
    }

    #[test]
    fn raw_column_load_exactly_n() {
        let data = [1u8, 2, 3, 4, 5];
        let (col, len) = RawColumn::load_exactly_n(3, &data).unwrap();
        assert_eq!(col.save(), vec![1, 2, 3]);
        assert_eq!(len, 3);
        let (col, len) = RawColumn::load_exactly_n(0, &data).unwrap();
        assert!(col.is_empty());
        assert_eq!(len, 0);
        assert!(RawColumn::load_exactly_n(6, &data).is_err());
    }
}

// ── Checked streaming decoders ─────────────────────────────────────────────
//
// `decoder` and `DeltaDecoder::new` trust their bytes: on malformed ones
// they panic, loop forever, or yield values outside the type. `try_decoder`
// and `DeltaDecoder::try_new` check the bytes first, as `load` does.

/// The checked decoder accepts exactly what `load` accepts, and then
/// decodes the same values.
fn decoder_agrees_with_load<T>(bytes: &[u8]) -> Result<(), TestCaseError>
where
    T: ColumnValueRef + std::fmt::Debug,
    for<'a> T::Get<'a>: PartialEq<T::Get<'a>> + std::fmt::Debug,
{
    let loaded = Column::<T>::load(bytes);
    match (crate::try_decoder::<T>(bytes), &loaded) {
        // (a changed byte can make a valid run of billions)
        (Ok(dec), Ok(col)) => prop_assert!(
            dec.take(1000).eq(col.iter().take(1000)),
            "{} on {:x?}",
            std::any::type_name::<T>(),
            bytes
        ),
        (Err(_), Err(_)) => {}
        (c, l) => prop_assert!(
            false,
            "{} on {:x?}: checked {:?}, load {:?}",
            std::any::type_name::<T>(),
            bytes,
            c.err(),
            l.as_ref().err()
        ),
    }
    Ok(())
}

fn delta_decoder_agrees_with_load<T>(bytes: &[u8]) -> Result<(), TestCaseError>
where
    T: crate::DeltaValue + std::fmt::Debug + PartialEq,
{
    let loaded = DeltaColumn::<T>::load(bytes);
    match (crate::DeltaDecoder::<T>::try_new(bytes), &loaded) {
        (Ok(dec), Ok(col)) => prop_assert!(
            dec.take(1000).eq(col.iter().take(1000)),
            "{} on {:x?}",
            std::any::type_name::<T>(),
            bytes
        ),
        (Err(_), Err(_)) => {}
        // `load` also rejects values spanning 2^63 or more, which a column
        // needs for its edits and a decoder doesn't
        (Ok(_), Err(crate::PackError::InvalidValue(msg))) if msg.contains("span 2^63") => {}
        (c, l) => prop_assert!(
            false,
            "deltas of {} on {:x?}: checked {:?}, load {:?}",
            std::any::type_name::<T>(),
            bytes,
            c.err(),
            l.as_ref().err()
        ),
    }
    Ok(())
}

/// One edit to a valid encoding: a byte changed, dropped or added, or the
/// last number cut off. A changed or added byte ends a number, and the
/// values' numbers are at most three bytes, so a number stays short
/// enough that its counts are far from overflowing.
#[derive(Clone, Debug)]
enum Mutation {
    None,
    Change(prop::sample::Index, u8),
    Drop(prop::sample::Index),
    Add(prop::sample::Index, u8),
    CutOff,
}

impl Mutation {
    fn apply(&self, mut bytes: Vec<u8>) -> Vec<u8> {
        match self {
            Mutation::None => {}
            Mutation::Change(i, b) if !bytes.is_empty() => {
                let i = i.index(bytes.len());
                bytes[i] = b & 0x7f;
            }
            Mutation::Drop(i) if !bytes.is_empty() => {
                bytes.remove(i.index(bytes.len()));
            }
            Mutation::Add(i, b) => bytes.insert(i.index(bytes.len() + 1), b & 0x7f),
            Mutation::CutOff if !bytes.is_empty() => *bytes.last_mut().unwrap() |= 0x80,
            _ => {}
        }
        bytes
    }
}

fn mutation() -> impl Strategy<Value = Mutation> {
    prop_oneof![
        Just(Mutation::None),
        (any::<prop::sample::Index>(), any::<u8>()).prop_map(|(i, b)| Mutation::Change(i, b)),
        any::<prop::sample::Index>().prop_map(Mutation::Drop),
        (any::<prop::sample::Index>(), any::<u8>()).prop_map(|(i, b)| Mutation::Add(i, b)),
        Just(Mutation::CutOff),
    ]
}

proptest! {
    /// On the encodings of plain, nullable, bool, string and delta
    /// columns, with one edit, the checked decoders of every type accept
    /// exactly what `Column::load` and `DeltaColumn::load` accept, and
    /// then decode the same values.
    #[test]
    fn checked_decoders_agree_with_load(
        values in prop_oneof![
            prop::collection::vec(0u64..4, 0..12),
            prop::collection::vec((0u32..20).prop_flat_map(|b| 0u64..(1 << b)), 0..12),
        ],
        kind in 0usize..6,
        edit in mutation(),
    ) {
        let bytes = match kind {
            0 => values.iter().copied().collect::<Column<u64>>().save(),
            1 => values.iter().map(|&v| (v % 3 != 0).then_some(v)).collect::<Column<Option<u64>>>().save(),
            2 => values.iter().map(|&v| v % 2 == 0).collect::<Column<bool>>().save(),
            3 => values.iter().map(|v| v.to_string()).collect::<Column<String>>().save(),
            4 => values.iter().map(|&v| v as i64).collect::<DeltaColumn<i64>>().save(),
            _ => values
                .iter()
                .map(|&v| (v % 3 != 0).then_some(v as i64))
                .collect::<DeltaColumn<Option<i64>>>()
                .save(),
        };
        let bytes = edit.apply(bytes);
        decoder_agrees_with_load::<u64>(&bytes)?;
        decoder_agrees_with_load::<Option<u64>>(&bytes)?;
        decoder_agrees_with_load::<i64>(&bytes)?;
        decoder_agrees_with_load::<bool>(&bytes)?;
        decoder_agrees_with_load::<String>(&bytes)?;
        decoder_agrees_with_load::<Option<String>>(&bytes)?;
        delta_decoder_agrees_with_load::<i64>(&bytes)?;
        delta_decoder_agrees_with_load::<Option<i64>>(&bytes)?;
        delta_decoder_agrees_with_load::<u32>(&bytes)?;
        delta_decoder_agrees_with_load::<Option<u64>>(&bytes)?;
        prop_assert_eq!(crate::leb128::try_decoder::<u64>(&bytes).is_ok(), crate::try_decoder::<u64>(&bytes).is_ok());
    }

    /// `DeltaDecoder::try_new` accepts whatever `DeltaColumn::load` does,
    /// with the same values, and what it accepts decodes to running sums
    /// in the type's domain. Values spanning 2^63 or more, which only
    /// `load` rejects, it may accept. Deltas are runs of values near the
    /// ends of `i64`, as an RLE column of `i64` writes them.
    #[test]
    fn checked_delta_decoders_keep_to_the_domain(
        runs in prop::collection::vec(
            (
                prop_oneof![
                    -3i64..3,
                    Just(i64::MAX),
                    Just(i64::MIN),
                    Just(i64::MAX / 2),
                    Just(u32::MAX as i64),
                ],
                1usize..4,
            ),
            1..5,
        ),
    ) {
        let deltas: Vec<i64> = runs.iter().flat_map(|&(d, n)| std::iter::repeat_n(d, n)).collect();
        let bytes = deltas.iter().copied().collect::<Column<i64>>().save();
        delta_decoder_agrees_with_load::<i64>(&bytes)?;
        delta_decoder_agrees_with_load::<Option<i64>>(&bytes)?;
        delta_decoder_agrees_with_load::<u32>(&bytes)?;
        delta_decoder_agrees_with_load::<u64>(&bytes)?;
        delta_decoder_agrees_with_load::<Option<u64>>(&bytes)?;
        // the model: every running sum in `T`'s domain
        let sums: Option<Vec<i64>> = deltas
            .iter()
            .scan(Some(0i64), |s, &d| {
                *s = s.and_then(|s| s.checked_add(d));
                Some(*s)
            })
            .collect();
        let in_u32 = sums.as_ref().is_some_and(|s| s.iter().all(|&v| (0..=u32::MAX as i64).contains(&v)));
        // what the checked decoders accept, they decode to sums in the domain
        if crate::DeltaDecoder::<u32>::try_new(&bytes).is_ok() {
            prop_assert!(in_u32, "u32 deltas {:?}", deltas);
        }
        if let Ok(dec) = crate::DeltaDecoder::<i64>::try_new(&bytes) {
            prop_assert_eq!(Some(dec.collect::<Vec<_>>()), sums, "i64 deltas");
        }
    }
}

/// The smallest malformed encodings: a run with no value, a count cut off
/// by the end, a literal header with no values, or cut off.
#[test]
fn malformed_bytes_are_an_error() {
    let malformed: &[&[u8]] = &[
        &[0x05],
        &[0x02, 0xff],
        &[0x7f],
        &[0x7e, 0x05],
        &[0x7f, 0x80],
    ];
    for bytes in malformed {
        assert!(crate::try_decoder::<u64>(bytes).is_err(), "{bytes:x?}");
        assert!(
            crate::try_decoder::<Option<String>>(bytes).is_err(),
            "{bytes:x?}"
        );
        assert!(
            crate::DeltaDecoder::<u32>::try_new(bytes).is_err(),
            "{bytes:x?}"
        );
    }
    for bytes in [&[0x02, 0xff][..], &[0x02, 0x80], &[0x05, 0x01, 0x80]] {
        assert!(crate::try_decoder::<bool>(bytes).is_err(), "{bytes:x?}");
    }
    #[cfg(feature = "bijou64")]
    assert!(crate::bijou::try_decoder::<u64>(&[0x05]).is_err());
}

// ── String decoders check their bytes ──────────────────────────────────────
//
// A string decoder hands out `&str`s built without a UTF-8 check, since a
// column's own bytes were checked when loaded or written. Bytes from
// outside weren't: `decoder::<String>` handed out a `&str` that wasn't
// UTF-8.

/// Run `f`, returning its panic's message as `Err`.
fn panic_message<R>(f: impl FnOnce() -> R + std::panic::UnwindSafe) -> Result<R, String> {
    std::panic::catch_unwind(f).map_err(|e| {
        e.downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| e.downcast_ref::<String>().cloned())
            .unwrap_or_default()
    })
}

/// A string decoder panics on exactly the bytes `load` rejects, and
/// otherwise decodes what `load` does.
fn string_decoder_agrees_with_load<T>(
    bytes: &[u8],
    decode: impl Fn(&[u8]) -> Vec<Option<String>>,
    load: impl Fn(&[u8]) -> Result<Vec<Option<String>>, crate::PackError>,
) -> Result<(), TestCaseError> {
    let got = panic_message(std::panic::AssertUnwindSafe(|| decode(bytes)));
    match (got, load(bytes)) {
        (Ok(got), Ok(want)) => prop_assert_eq!(got, want, "{:x?}", bytes),
        (Err(msg), Err(_)) => prop_assert!(msg.contains("not a valid column"), "{}", msg),
        (got, want) => prop_assert!(
            false,
            "{} on {:x?}: decoder {:?}, load {:?}",
            std::any::type_name::<T>(),
            bytes,
            got,
            want
        ),
    }
    Ok(())
}

proptest! {
    /// On string columns with one edit (which can split a character), and
    /// on a literal string of any bytes, `decoder::<String>`,
    /// `decoder::<Option<String>>` and `decoder_in::<String, Leb128>` panic
    /// exactly when `Column::load` rejects the bytes, and otherwise decode
    /// the same strings.
    #[test]
    fn string_decoders_check_their_bytes(
        bytes in prop_oneof![
            (
                prop::collection::vec(prop::option::of("[aé€😀]{0,3}"), 0..6),
                mutation(),
            )
                .prop_map(|(values, edit)| {
                    edit.apply(values.into_iter().collect::<Column<Option<String>>>().save())
                }),
            prop::collection::vec(any::<u8>(), 0..4).prop_map(|s| {
                let mut b = vec![0x7f, s.len() as u8];
                b.extend(s);
                b
            }),
        ],
    ) {
        // An edit can turn an emoji's bytes into a run of 800 million values.
        prop_assume!(Column::<Option<String>>::load(&bytes).map_or(true, |c| c.len() < 1_000));
        string_decoder_agrees_with_load::<String>(
            &bytes,
            |b| crate::decoder::<String>(b).map(|s| Some(s.to_string())).collect(),
            |b| Column::<String>::load(b).map(|c| c.iter().map(|s| Some(s.to_string())).collect()),
        )?;
        string_decoder_agrees_with_load::<Option<String>>(
            &bytes,
            |b| crate::decoder::<Option<String>>(b).map(|s| s.map(str::to_string)).collect(),
            |b| {
                Column::<Option<String>>::load(b)
                    .map(|c| c.iter().map(|s| s.map(str::to_string)).collect())
            },
        )?;
        string_decoder_agrees_with_load::<String>(
            &bytes,
            |b| {
                crate::decoder_in::<String, crate::Leb128>(b)
                    .map(|s| Some(s.to_string()))
                    .collect()
            },
            |b| Column::<String>::load(b).map(|c| c.iter().map(|s| Some(s.to_string())).collect()),
        )?;
    }
}

/// Other value types' decoders don't check their bytes, so they cost what
/// they did: a `u64` decoder reads a run of three 0x7f values, which as a
/// string literal header would be malformed.
#[test]
fn other_decoders_are_not_checked() {
    assert_eq!(
        crate::decoder::<u64>(&[0x03, 0x7f]).collect::<Vec<_>>(),
        vec![0x7f; 3]
    );
}
