use std::borrow::Cow;
use std::io::Read;
use std::ops::Range;

use hexane::RunDecoder;

use crate::op_set2::meta::ValueMeta;
use crate::op_set2::types::ActorIdx;
use crate::storage::change::DEFLATE_MIN_SIZE;
use crate::storage::columns::compression;
use crate::storage::{ColumnSpec, RawColumn, RawColumns};

use super::builder::{change, ops};
use super::ParseError;

#[derive(Clone, Copy)]
enum Kind {
    Actor,
    OptActor,
    U32,
    U64,
    OptU64,
    OptStr,
    Action,
    Meta,
    Bool,
    Delta,
    OptDelta,
    Raw,
}

#[derive(Clone, Copy)]
enum Items {
    Rows,
    /// The sum of the counts, or of the value lengths, in the column at
    /// this position.
    Sum(usize),
}

/// The value a column may be left out for, when every item has it.
#[derive(Clone, Copy)]
enum Fill {
    Never,
    Null,
    Zero,
    False,
    NullValue,
    NoExtra,
}

pub(crate) struct Col {
    pub(crate) spec: ColumnSpec,
    kind: Kind,
    items: Items,
    fill: Fill,
    /// The in-memory readers need the column even when it is all default.
    always: bool,
}

#[cfg(test)]
impl Col {
    pub(crate) fn is_bool(&self) -> bool {
        matches!(self.kind, Kind::Bool)
    }

    /// Sliced by the value metadata's lengths rather than decoded.
    pub(crate) fn is_raw(&self) -> bool {
        matches!(self.kind, Kind::Raw)
    }
}

const fn col(spec: ColumnSpec, kind: Kind, items: Items, fill: Fill, always: bool) -> Col {
    Col {
        spec,
        kind,
        items,
        fill,
        always,
    }
}

#[rustfmt::skip]
pub(crate) const CHANGE_COLS: [Col; 10] = [
    col(change::ACTOR,      Kind::Actor, Items::Rows,   Fill::Never,   true),
    col(change::SEQ,        Kind::Delta, Items::Rows,   Fill::Never,   true),
    col(change::MAX_OP,     Kind::Delta, Items::Rows,   Fill::Never,   true),
    col(change::NUM_OPS,    Kind::U64,   Items::Rows,   Fill::Never,   true),
    col(change::TIMESTAMP,  Kind::Delta, Items::Rows,   Fill::Never,   true),
    col(change::DEP_COUNT,  Kind::U32,   Items::Rows,   Fill::Zero,    true),
    col(change::DEPS,       Kind::Delta, Items::Sum(5), Fill::Never,   true),
    col(change::MESSAGE,    Kind::OptStr, Items::Rows,  Fill::Null,    true),
    col(change::EXTRA_META, Kind::Meta,  Items::Rows,   Fill::NoExtra, true),
    col(change::EXTRA,      Kind::Raw,   Items::Sum(8), Fill::Never,   true),
];

#[rustfmt::skip]
pub(crate) const OP_COLS: [Col; 20] = [
    col(ops::OBJ_ACTOR,  Kind::OptActor, Items::Rows,    Fill::Null,      false),
    col(ops::OBJ_CTR,    Kind::OptU64,   Items::Rows,    Fill::Null,      false),
    col(ops::KEY_STR,    Kind::OptStr,   Items::Rows,    Fill::Null,      false),
    col(ops::ID_ACTOR,   Kind::Actor,    Items::Rows,    Fill::Never,     true),
    col(ops::ID_CTR,     Kind::OptDelta, Items::Rows,    Fill::Never,     true),
    col(ops::INSERT,     Kind::Bool,     Items::Rows,    Fill::False,     true),
    col(ops::ACTION,     Kind::Action,   Items::Rows,    Fill::Never,     true),
    col(ops::VALUE_META, Kind::Meta,     Items::Rows,    Fill::NullValue, true),
    col(ops::VALUE,      Kind::Raw,      Items::Sum(7),  Fill::Never,     true),
    col(ops::PRED_COUNT, Kind::U32,      Items::Rows,    Fill::Zero,      false),
    col(ops::PRED_ACTOR, Kind::Actor,    Items::Sum(9),  Fill::Never,     true),
    col(ops::PRED_CTR,   Kind::Delta,    Items::Sum(9),  Fill::Never,     true),
    col(ops::KEY_ACTOR,  Kind::OptActor, Items::Rows,    Fill::Null,      false),
    col(ops::KEY_CTR,    Kind::OptDelta, Items::Rows,    Fill::Null,      false),
    col(ops::HINT,       Kind::OptDelta, Items::Rows,    Fill::Null,      false),
    col(ops::SUCC_COUNT, Kind::U32,      Items::Rows,    Fill::Zero,      true),
    col(ops::SUCC_ACTOR, Kind::Actor,    Items::Sum(15), Fill::Never,     true),
    col(ops::SUCC_CTR,   Kind::Delta,    Items::Sum(15), Fill::Never,     true),
    col(ops::EXPAND,     Kind::Bool,     Items::Rows,    Fill::False,     false),
    col(ops::MARK_NAME,  Kind::OptStr,   Items::Rows,    Fill::Null,      false),
];

/// A column section as held in memory: the bytes it is written with,
/// then a default for each left-out column the readers need.
#[derive(Clone, Debug)]
pub(crate) struct Section {
    pub(crate) rows: usize,
    pub(crate) columns: RawColumns<compression::Uncompressed>,
    /// Relative to the section's data, which starts with them.
    pub(crate) wire_len: usize,
}

/// A section's columns in memory, loaded one wire column at a time.
pub(crate) trait SectionColumns {
    /// Loads the `n`-item column `spec` from the front of `data`, returning
    /// how many bytes it took.
    fn load(&mut self, spec: ColumnSpec, n: usize, data: &[u8])
        -> Result<usize, hexane::PackError>;

    /// The sum of the counts, or of the value lengths, in the loaded column
    /// `spec`.
    fn total(&self, spec: ColumnSpec) -> usize;
}

/// Stores a column [`SectionColumns::load`] read, returning its length.
pub(crate) fn put<T>(slot: &mut T, (column, len): (T, usize)) -> usize {
    *slot = column;
    len
}

pub(crate) fn saturating_usize(n: impl TryInto<usize>) -> usize {
    n.try_into().unwrap_or(usize::MAX)
}

fn loaded_items(layout: &[Col], at: usize, rows: usize, cols: &impl SectionColumns) -> usize {
    match layout[at].items {
        Items::Rows => rows,
        Items::Sum(of) => cols.total(layout[of].spec),
    }
}

fn sum_runs<D: RunDecoder>(mut decoder: D, f: impl Fn(D::Item) -> usize) -> usize {
    let mut total = 0usize;
    while let Some(run) = decoder.next_run() {
        total = total.saturating_add(run.count.saturating_mul(f(run.value)));
    }
    total
}

fn items<'b>(layout: &[Col], at: usize, rows: usize, column: impl Fn(usize) -> &'b [u8]) -> usize {
    match layout[at].items {
        Items::Rows => rows,
        Items::Sum(of) => {
            let bytes = column(of);
            match layout[of].kind {
                Kind::Meta => sum_runs(hexane::decoder::<ValueMeta>(bytes), |m| m.length()),
                _ => sum_runs(hexane::decoder::<u32>(bytes), |c| c as usize),
            }
        }
    }
}

/// The canonical bytes of `n` copies of the column's fill value; `None` if
/// the column has none.
fn fill_bytes(col: &Col, n: usize) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    if n == 0 {
        return Some(out);
    }
    match (col.fill, col.kind) {
        (Fill::Never, _) => return None,
        (Fill::Null, Kind::OptActor) => {
            let mut e = hexane::Encoder::<Option<ActorIdx>>::default();
            e.append_n(None, n);
            e.save_to(&mut out);
        }
        (Fill::Null, Kind::OptU64) => {
            let mut e = hexane::Encoder::<Option<u64>>::default();
            e.append_n(None, n);
            e.save_to(&mut out);
        }
        (Fill::Null, Kind::OptStr) => {
            let mut e = hexane::Encoder::<Option<String>>::default();
            e.append_n(None::<&str>, n);
            e.save_to(&mut out);
        }
        (Fill::Null, Kind::OptDelta) => {
            let mut e = hexane::DeltaEncoder::<Option<i64>>::default();
            e.append_n(None, n);
            e.save_to(&mut out);
        }
        (Fill::Zero, _) => {
            let mut e = hexane::Encoder::<u32>::default();
            e.append_n(0, n);
            e.save_to(&mut out);
        }
        (Fill::False, _) => {
            let mut e = hexane::Encoder::<bool>::default();
            e.append_n(false, n);
            e.save_to(&mut out);
        }
        (Fill::NullValue, _) => {
            let mut e = hexane::Encoder::<ValueMeta>::default();
            e.append_n(ValueMeta::default(), n);
            e.save_to(&mut out);
        }
        (Fill::NoExtra, _) => {
            let mut e = hexane::Encoder::<ValueMeta>::default();
            e.append_n(ValueMeta::bytes(0), n);
            e.save_to(&mut out);
        }
        (Fill::Null, _) => unreachable!("only nullable columns fill with null"),
    }
    Some(out)
}

/// Appends the section's columns to `out`, in `layout` order, leaving out the
/// trailing ones that hold only their fill value; then the fill of each
/// left-out column the readers need. `column` gives each column's bytes,
/// empty for all-default.
///
/// Panics if a column without a fill value is missing.
pub(crate) fn write_section<'c>(
    layout: &[Col],
    rows: usize,
    column: impl Fn(ColumnSpec) -> &'c [u8],
    out: &mut Vec<u8>,
) -> Section {
    let mut bytes: Vec<Cow<'c, [u8]>> = Vec::with_capacity(layout.len());
    let mut is_fill = Vec::with_capacity(layout.len());
    for (i, col) in layout.iter().enumerate() {
        let fill = fill_bytes(col, items(layout, i, rows, |of| &bytes[of][..]));
        let given = column(col.spec);
        let b = if given.is_empty() {
            Cow::Owned(
                fill.clone()
                    .expect("a column without a fill value is missing"),
            )
        } else {
            Cow::Borrowed(given)
        };
        is_fill.push(fill.as_deref() == Some(&b[..]));
        bytes.push(b);
    }
    let kept = is_fill.iter().rposition(|f| !f).map_or(0, |i| i + 1);
    let start = out.len();
    let mut ranges = Vec::with_capacity(layout.len());
    for b in &bytes[..kept] {
        let at = out.len() - start;
        out.extend_from_slice(b);
        ranges.push(at..at + b.len());
    }
    let wire_len = out.len() - start;
    for (col, b) in layout[kept..].iter().zip(&bytes[kept..]) {
        let at = out.len() - start;
        if col.always {
            out.extend_from_slice(b);
        }
        ranges.push(at..out.len() - start);
    }
    Section {
        rows,
        columns: raw_columns(layout, ranges),
        wire_len,
    }
}

/// Loads each column of a section whose columns are exactly `wire` into
/// `cols`, then the fill of each column left out. Returns the ranges of the
/// columns in `wire`.
pub(crate) fn load_section(
    layout: &[Col],
    rows: usize,
    wire: &[u8],
    cols: &mut impl SectionColumns,
) -> Result<Vec<Range<usize>>, ParseError> {
    let bad = ParseError::InvalidChangeMetadata;
    let mut ranges: Vec<Range<usize>> = Vec::with_capacity(layout.len());
    let mut at = 0;
    let mut last_items = 0;
    for (i, col) in layout.iter().enumerate() {
        if at == wire.len() {
            break;
        }
        let n = loaded_items(layout, i, rows, cols);
        let len = cols.load(col.spec, n, &wire[at..])?;
        ranges.push(at..at + len);
        at += len;
        last_items = n;
    }
    if at != wire.len() {
        return Err(bad("bytes after the last column"));
    }
    if let Some(last) = ranges.last() {
        let col = &layout[ranges.len() - 1];
        if fill_bytes(col, last_items).as_deref() == Some(&wire[last.clone()]) {
            return Err(bad("a trailing column holds only its fill value"));
        }
    }
    for (i, col) in layout.iter().enumerate().skip(ranges.len()) {
        let n = loaded_items(layout, i, rows, cols);
        let fill = fill_bytes(col, n).ok_or(bad("a column with no fill value is missing"))?;
        cols.load(col.spec, n, &fill)?;
    }
    Ok(ranges)
}

/// [`load_section`], appending the section to `out` as [`write_section`]
/// would.
pub(crate) fn read_section(
    layout: &[Col],
    rows: usize,
    wire: &[u8],
    out: &mut Vec<u8>,
    cols: &mut impl SectionColumns,
) -> Result<Section, ParseError> {
    let mut ranges = load_section(layout, rows, wire, cols)?;
    let start = out.len();
    out.extend_from_slice(wire);
    for (i, col) in layout.iter().enumerate().skip(ranges.len()) {
        let at = out.len() - start;
        if col.always {
            let n = loaded_items(layout, i, rows, cols);
            out.extend_from_slice(&fill_bytes(col, n).expect("load_section filled it"));
        }
        ranges.push(at..out.len() - start);
    }
    Ok(Section {
        rows,
        columns: raw_columns(layout, ranges),
        wire_len: wire.len(),
    })
}

fn raw_columns(layout: &[Col], ranges: Vec<Range<usize>>) -> RawColumns<compression::Uncompressed> {
    let mut cols: Vec<_> = layout.iter().zip(ranges).collect();
    cols.sort_by_key(|(c, _)| c.spec);
    cols.into_iter()
        .map(|(c, r)| RawColumn::new(c.spec, r))
        .collect()
}

/// Writes a section's row count and columns, DEFLATE-compressed when that
/// is smaller and `deflate` allows it. The low bit of the length says
/// which.
pub(crate) fn encode_section(rows: usize, wire: &[u8], deflate: bool, out: &mut Vec<u8>) {
    leb128::write::unsigned(out, rows as u64).unwrap();
    if deflate && wire.len() > DEFLATE_MIN_SIZE {
        let mut deflated = Vec::new();
        flate2::bufread::DeflateEncoder::new(wire, flate2::Compression::default())
            .read_to_end(&mut deflated)
            .expect("deflating into memory cannot fail");
        if deflated.len() < wire.len() {
            leb128::write::unsigned(out, ((deflated.len() as u64) << 1) | 1).unwrap();
            out.extend_from_slice(&deflated);
            return;
        }
    }
    leb128::write::unsigned(out, (wire.len() as u64) << 1).unwrap();
    out.extend_from_slice(wire);
}

/// The number of items in an actor column.
pub(crate) fn count_rows(actors: &[u8]) -> usize {
    sum_runs(hexane::decoder::<ActorIdx>(actors), |_| 1)
}

/// The `n` values at the front of `data`, a uleb RLE column, and the rest.
pub(crate) fn take_uints(data: &[u8], n: usize) -> Result<(Vec<u64>, &[u8]), ParseError> {
    let mut values = Vec::with_capacity(n);
    let mut runs = hexane::Column::<u64>::load_iter_exactly_n(n, data);
    while let Some(run) = runs.try_next_run()? {
        values.extend(std::iter::repeat_n(run.value, run.count));
    }
    let (_, len) = runs.finalize_counted()?;
    Ok((values, &data[len..]))
}

/// The `n` values at the front of `data`, a delta column, and the rest.
pub(crate) fn take_deltas(data: &[u8], n: usize) -> Result<(Vec<i64>, &[u8]), ParseError> {
    let overflow = || hexane::PackError::InvalidValue("delta overflows".into());
    let mut values = Vec::with_capacity(n);
    let mut value = 0i64;
    let mut runs = hexane::Column::<i64>::load_iter_exactly_n(n, data);
    while let Some(run) = runs.try_next_run()? {
        for _ in 0..run.count {
            value = value.checked_add(run.value).ok_or_else(overflow)?;
            values.push(value);
        }
    }
    let (_, len) = runs.finalize_counted()?;
    Ok((values, &data[len..]))
}

pub(crate) fn put_uints(values: impl Iterator<Item = u64>, out: &mut Vec<u8>) {
    let mut e = hexane::Encoder::<u64>::default();
    for v in values {
        e.append(v);
    }
    e.save_to(out);
}

pub(crate) fn put_deltas(values: impl Iterator<Item = i64>, out: &mut Vec<u8>) {
    let mut e = hexane::DeltaEncoder::<i64>::default();
    for v in values {
        e.append(v);
    }
    e.save_to(out);
}
