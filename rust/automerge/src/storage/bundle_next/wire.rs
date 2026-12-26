use std::borrow::Cow;
use std::io::Read;
use std::ops::Range;

use hexane::RunDecoder;

use crate::op_set2::meta::ValueMeta;
use crate::op_set2::types::ActorIdx;
use crate::storage::change::DEFLATE_MIN_SIZE;
use crate::storage::ColumnSpec;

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

pub(super) struct Col<C> {
    pub(super) name: C,
    kind: Kind,
    items: Items,
    fill: Fill,
}

const fn col<C: Copy>(name: C, kind: Kind, items: Items, fill: Fill) -> Col<C> {
    Col {
        name,
        kind,
        items,
        fill,
    }
}

/// The change columns, in wire order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ChangeCol {
    Actor,
    Seq,
    MaxOp,
    NumOps,
    Timestamp,
    DepCount,
    Deps,
    Message,
    ExtraMeta,
    Extra,
}

#[rustfmt::skip]
pub(super) const CHANGE_COLS: [Col<ChangeCol>; 10] = [
    col(ChangeCol::Actor,     Kind::Actor,  Items::Rows,   Fill::Never),
    col(ChangeCol::Seq,       Kind::Delta,  Items::Rows,   Fill::Never),
    col(ChangeCol::MaxOp,     Kind::Delta,  Items::Rows,   Fill::Never),
    col(ChangeCol::NumOps,    Kind::U64,    Items::Rows,   Fill::Never),
    col(ChangeCol::Timestamp, Kind::Delta,  Items::Rows,   Fill::Never),
    col(ChangeCol::DepCount,  Kind::U32,    Items::Rows,   Fill::Zero),
    col(ChangeCol::Deps,      Kind::Delta,  Items::Sum(5), Fill::Never),
    col(ChangeCol::Message,   Kind::OptStr, Items::Rows,   Fill::Null),
    col(ChangeCol::ExtraMeta, Kind::Meta,   Items::Rows,   Fill::NoExtra),
    col(ChangeCol::Extra,     Kind::Raw,    Items::Sum(8), Fill::Never),
];

/// The op columns, in wire order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OpCol {
    ObjActor,
    ObjCtr,
    KeyStr,
    IdActor,
    IdCtr,
    Insert,
    Action,
    ValueMeta,
    Value,
    /// Predecessors that are not members; the rest are in the successor
    /// columns.
    PredCount,
    PredActor,
    PredCtr,
    KeyActor,
    KeyCtr,
    /// A lower bound on where the op's key element sits in any document the
    /// bundle applies to, or null for none.
    Hint,
    /// Successors that are members. One with no row is a delete.
    SuccCount,
    SuccActor,
    SuccCtr,
    Expand,
    MarkName,
}

impl OpCol {
    /// How the manifold knows the column.
    pub(super) fn spec(self) -> ColumnSpec {
        use crate::op_set2::change::manifold_ops::specs::*;
        match self {
            Self::ObjActor => OBJ_ACTOR,
            Self::ObjCtr => OBJ_CTR,
            Self::KeyStr => KEY_STR,
            Self::IdActor => ID_ACTOR,
            Self::IdCtr => ID_CTR,
            Self::Insert => INSERT,
            Self::Action => ACTION,
            Self::ValueMeta => VALUE_META,
            Self::Value => VALUE,
            Self::PredCount => PRED_COUNT,
            Self::PredActor => PRED_ACTOR,
            Self::PredCtr => PRED_CTR,
            Self::KeyActor => KEY_ACTOR,
            Self::KeyCtr => KEY_CTR,
            Self::Hint => HINT,
            Self::SuccCount => SUCC_COUNT,
            Self::SuccActor => SUCC_ACTOR,
            Self::SuccCtr => SUCC_CTR,
            Self::Expand => EXPAND,
            Self::MarkName => MARK_NAME,
        }
    }
}

#[rustfmt::skip]
pub(super) const OP_COLS: [Col<OpCol>; 20] = [
    col(OpCol::ObjActor,  Kind::OptActor, Items::Rows,    Fill::Null),
    col(OpCol::ObjCtr,    Kind::OptU64,   Items::Rows,    Fill::Null),
    col(OpCol::KeyStr,    Kind::OptStr,   Items::Rows,    Fill::Null),
    col(OpCol::IdActor,   Kind::Actor,    Items::Rows,    Fill::Never),
    col(OpCol::IdCtr,     Kind::OptDelta, Items::Rows,    Fill::Never),
    col(OpCol::Insert,    Kind::Bool,     Items::Rows,    Fill::False),
    col(OpCol::Action,    Kind::Action,   Items::Rows,    Fill::Never),
    col(OpCol::ValueMeta, Kind::Meta,     Items::Rows,    Fill::NullValue),
    col(OpCol::Value,     Kind::Raw,      Items::Sum(7),  Fill::Never),
    col(OpCol::PredCount, Kind::U32,      Items::Rows,    Fill::Zero),
    col(OpCol::PredActor, Kind::Actor,    Items::Sum(9),  Fill::Never),
    col(OpCol::PredCtr,   Kind::Delta,    Items::Sum(9),  Fill::Never),
    col(OpCol::KeyActor,  Kind::OptActor, Items::Rows,    Fill::Null),
    col(OpCol::KeyCtr,    Kind::OptDelta, Items::Rows,    Fill::Null),
    col(OpCol::Hint,      Kind::OptDelta, Items::Rows,    Fill::Null),
    col(OpCol::SuccCount, Kind::U32,      Items::Rows,    Fill::Zero),
    col(OpCol::SuccActor, Kind::Actor,    Items::Sum(15), Fill::Never),
    col(OpCol::SuccCtr,   Kind::Delta,    Items::Sum(15), Fill::Never),
    col(OpCol::Expand,    Kind::Bool,     Items::Rows,    Fill::False),
    col(OpCol::MarkName,  Kind::OptStr,   Items::Rows,    Fill::Null),
];

pub(super) trait SectionColumns<C> {
    /// Loads the `n`-item column `col` from the front of `data`, returning
    /// how many bytes it took.
    fn load(&mut self, col: C, n: usize, data: &[u8]) -> Result<usize, hexane::PackError>;

    /// The sum of the counts, or of the value lengths, in the loaded column
    /// `col`.
    fn total(&self, col: C) -> usize;
}

pub(super) fn put<T>(slot: &mut T, (column, len): (T, usize)) -> usize {
    *slot = column;
    len
}

pub(super) fn saturating_usize(n: impl TryInto<usize>) -> usize {
    n.try_into().unwrap_or(usize::MAX)
}

fn sum_runs<D: RunDecoder>(mut decoder: D, f: impl Fn(D::Item) -> usize) -> usize {
    let mut total = 0usize;
    while let Some(run) = decoder.next_run() {
        total = total.saturating_add(run.count.saturating_mul(f(run.value)));
    }
    total
}

/// The canonical bytes of `n` copies of the column's fill value; `None` if
/// the column has none.
fn fill_bytes<C>(col: &Col<C>, n: usize) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    if n == 0 {
        return Some(out);
    }
    macro_rules! fill {
        ($encoder:ty, $value:expr) => {{
            let mut e = <$encoder>::default();
            e.append_n($value, n);
            e.save_to(&mut out);
        }};
    }
    match (col.fill, col.kind) {
        (Fill::Never, _) => return None,
        (Fill::Null, Kind::OptActor) => fill!(hexane::Encoder<'_, Option<ActorIdx>>, None),
        (Fill::Null, Kind::OptU64) => fill!(hexane::Encoder<'_, Option<u64>>, None),
        (Fill::Null, Kind::OptStr) => fill!(hexane::Encoder<'_, Option<String>>, None::<&str>),
        (Fill::Null, Kind::OptDelta) => fill!(hexane::DeltaEncoder<'_, Option<i64>>, None),
        (Fill::Null, _) => unreachable!("only nullable columns fill with null"),
        (Fill::Zero, _) => fill!(hexane::Encoder<'_, u32>, 0),
        (Fill::False, _) => fill!(hexane::Encoder<'_, bool>, false),
        (Fill::NullValue, _) => fill!(hexane::Encoder<'_, ValueMeta>, ValueMeta::default()),
        (Fill::NoExtra, _) => fill!(hexane::Encoder<'_, ValueMeta>, ValueMeta::from(&[][..])),
    }
    Some(out)
}

/// Joins `columns`, one per entry of `layout`, leaving out the trailing ones
/// that hold only their fill value.
pub(super) fn write_section<C>(layout: &[Col<C>], rows: usize, columns: &[Vec<u8>]) -> Vec<u8> {
    let items = |at: usize| match layout[at].items {
        Items::Rows => rows,
        Items::Sum(of) => match layout[of].kind {
            Kind::Meta => sum_runs(hexane::decoder::<ValueMeta>(&columns[of]), |m| m.length()),
            _ => sum_runs(hexane::decoder::<u32>(&columns[of]), |c| c as usize),
        },
    };
    let kept = (0..layout.len())
        .rposition(|at| fill_bytes(&layout[at], items(at)).as_ref() != Some(&columns[at]))
        .map_or(0, |last| last + 1);
    columns[..kept].concat()
}

/// Loads each column of a section whose columns are exactly `wire` into
/// `cols`, then the fill of each column left out. Returns where in `wire` each
/// is, with an empty range for those left out.
pub(super) fn load_section<C: Copy>(
    layout: &[Col<C>],
    rows: usize,
    wire: &[u8],
    cols: &mut impl SectionColumns<C>,
) -> Result<Vec<Range<usize>>, ParseError> {
    let mut ranges = Vec::with_capacity(layout.len());
    let mut rest = wire;
    let mut last = None;
    for col in layout {
        let n = match col.items {
            Items::Rows => rows,
            Items::Sum(of) => cols.total(layout[of].name),
        };
        if rest.is_empty() {
            let fill =
                fill_bytes(col, n).ok_or(ParseError::Invalid("a required column is missing"))?;
            cols.load(col.name, n, &fill)?;
            ranges.push(wire.len()..wire.len());
            continue;
        }
        let len = cols.load(col.name, n, rest)?;
        let (bytes, tail) = rest.split_at(len);
        last = Some((col, n, bytes));
        rest = tail;
        let end = wire.len() - rest.len();
        ranges.push(end - len..end);
    }
    if !rest.is_empty() {
        return Err(ParseError::Invalid("bytes after the last column"));
    }
    if last.is_some_and(|(col, n, bytes)| fill_bytes(col, n).as_deref() == Some(bytes)) {
        return Err(ParseError::Invalid(
            "a trailing column holds only its fill value",
        ));
    }
    Ok(ranges)
}

/// Writes a section's row count and columns, DEFLATE-compressed when that is
/// smaller and `deflate` allows it. The low bit of the length says which.
pub(super) fn encode_section(rows: usize, wire: &[u8], deflate: bool, out: &mut Vec<u8>) {
    leb128::write::unsigned(out, rows as u64).unwrap();
    let mut body = Cow::Borrowed(wire);
    if deflate && wire.len() > DEFLATE_MIN_SIZE {
        let mut deflated = Vec::new();
        flate2::bufread::DeflateEncoder::new(wire, flate2::Compression::default())
            .read_to_end(&mut deflated)
            .expect("deflating into memory cannot fail");
        if deflated.len() < wire.len() {
            body = Cow::Owned(deflated);
        }
    }
    let deflated = matches!(body, Cow::Owned(_)) as u64;
    leb128::write::unsigned(out, ((body.len() as u64) << 1) | deflated).unwrap();
    out.extend_from_slice(&body);
}

/// The `n` values at the front of `data`, a uleb RLE column, and the rest.
pub(super) fn take_uints(data: &[u8], n: usize) -> Result<(Vec<u64>, &[u8]), hexane::PackError> {
    let (column, len) = hexane::Column::<u64>::load_exactly_n(n, data)?;
    Ok((column.iter().collect(), &data[len..]))
}

/// The `n` values at the front of `data`, a delta column, and the rest.
pub(super) fn take_deltas(data: &[u8], n: usize) -> Result<(Vec<i64>, &[u8]), hexane::PackError> {
    let (column, len) = hexane::DeltaColumn::<i64>::load_exactly_n(n, data)?;
    Ok((column.iter().collect(), &data[len..]))
}

pub(super) fn put_uints(values: impl Iterator<Item = u64>, out: &mut Vec<u8>) {
    let mut e = hexane::Encoder::<u64>::default();
    for v in values {
        e.append(v);
    }
    e.save_to(out);
}

pub(super) fn put_deltas(values: impl Iterator<Item = i64>, out: &mut Vec<u8>) {
    let mut e = hexane::DeltaEncoder::<i64>::default();
    for v in values {
        e.append(v);
    }
    e.save_to(out);
}
