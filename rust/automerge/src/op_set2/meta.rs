use super::types::ScalarValue;
use hexane::{lebsize, ulebsize, PackError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueType {
    Null,
    False,
    True,
    Uleb,
    Leb,
    Float,
    String,
    Bytes,
    Counter,
    Timestamp,
    Unknown(u8),
}

#[derive(Copy, Clone, Debug, Default, PartialEq, PartialOrd)]
pub(crate) struct ValueMeta(u64);

impl ValueMeta {
    pub(crate) fn type_code(&self) -> ValueType {
        let low_byte = (self.0 as u8) & 0b00001111;
        match low_byte {
            0 => ValueType::Null,
            1 => ValueType::False,
            2 => ValueType::True,
            3 => ValueType::Uleb,
            4 => ValueType::Leb,
            5 => ValueType::Float,
            6 => ValueType::String,
            7 => ValueType::Bytes,
            8 => ValueType::Counter,
            9 => ValueType::Timestamp,
            other => ValueType::Unknown(other),
        }
    }

    pub(crate) fn length(&self) -> usize {
        (self.0 >> 4) as usize
    }

    pub(crate) fn is_integer(&self) -> bool {
        matches!(self.type_code(), ValueType::Leb | ValueType::Uleb)
    }

    /// Metadata for `len` raw bytes.
    pub(crate) const fn bytes(len: usize) -> Self {
        Self(((len as u64) << 4) | 7)
    }
}

impl From<u64> for ValueMeta {
    fn from(raw: u64) -> Self {
        ValueMeta(raw)
    }
}

impl From<&crate::ScalarValue> for ValueMeta {
    fn from(p: &crate::ScalarValue) -> Self {
        match p {
            crate::ScalarValue::Uint(i) => Self((ulebsize(*i) << 4) | 3),
            crate::ScalarValue::Int(i) => Self((lebsize(*i) << 4) | 4),
            crate::ScalarValue::Null => Self(0),
            crate::ScalarValue::Boolean(b) => Self(match b {
                false => 1,
                true => 2,
            }),
            crate::ScalarValue::Timestamp(i) => Self((lebsize(*i) << 4) | 9),
            crate::ScalarValue::F64(_) => Self((8 << 4) | 5),
            crate::ScalarValue::Counter(i) => Self((lebsize(i.start) << 4) | 8),
            crate::ScalarValue::Str(s) => Self(((s.len() as u64) << 4) | 6),
            crate::ScalarValue::Bytes(b) => Self(((b.len() as u64) << 4) | 7),
            crate::ScalarValue::Unknown { type_code, bytes } => {
                Self(((bytes.len() as u64) << 4) | (*type_code as u64))
            }
        }
    }
}

impl<'a> From<&'a ScalarValue<'a>> for ValueMeta {
    fn from(p: &'a ScalarValue<'a>) -> Self {
        match p {
            ScalarValue::Uint(i) => Self((ulebsize(*i) << 4) | 3),
            ScalarValue::Int(i) => Self((lebsize(*i) << 4) | 4),
            ScalarValue::Null => Self(0),
            ScalarValue::Boolean(b) => Self(match b {
                false => 1,
                true => 2,
            }),
            ScalarValue::Timestamp(i) => Self((lebsize(*i) << 4) | 9),
            ScalarValue::F64(_) => Self((8 << 4) | 5),
            ScalarValue::Counter(i) => Self((lebsize(*i) << 4) | 8),
            ScalarValue::Str(s) => Self(((s.len() as u64) << 4) | 6),
            ScalarValue::Bytes(b) => Self(((b.len() as u64) << 4) | 7),
            ScalarValue::Unknown { type_code, bytes } => {
                Self(((bytes.len() as u64) << 4) | (*type_code as u64))
            }
        }
    }
}

impl From<&[u8]> for ValueMeta {
    fn from(b: &[u8]) -> Self {
        Self(((b.len() as u64) << 4) | 7)
    }
}

impl hexane::ColumnValue for ValueMeta {
    type Encoding<C: hexane::Codec> = hexane::RleEncoding<ValueMeta, C>;
}

impl hexane::RleValue for ValueMeta {
    fn try_unpack<C: hexane::Codec>(data: &[u8]) -> Result<(usize, ValueMeta), PackError> {
        let (n, v) = C::try_read_unsigned(data)?;
        if v >> 4 > MAX_LENGTH {
            return Err(PackError::InvalidValue("value length out of range".into()));
        }
        Ok((n, ValueMeta(v)))
    }
    fn pack<C: hexane::Codec>(value: ValueMeta, out: &mut Vec<u8>) -> bool {
        out.extend(C::encode_unsigned(value.0));
        true
    }
}

/// Bounds the values, at 64 GiB each, so that only a column of over 2^28 of
/// them has to check on every edit that its sums fit.
const MAX_LENGTH: u64 = 1 << 36;

impl hexane::PrefixValue for ValueMeta {
    type Prefix = u64;
    fn accumulate(target: &mut u64, val: ValueMeta) {
        *target += val.length() as u64;
    }
    fn accumulate_run(target: &mut u64, run: &hexane::Run<ValueMeta>) {
        *target += run.value.length() as u64 * run.count as u64;
    }
    const MAX_UNCHECKED_LEN: usize = (1 << 28) - 1;
    fn try_accumulate_run(target: &mut u64, run: &hexane::Run<ValueMeta>) -> bool {
        (run.value.length() as u64)
            .checked_mul(run.count as u64)
            .is_some_and(|sum| Self::try_add_prefix(target, &sum))
    }
    fn try_add_prefix(total: &mut u64, part: &u64) -> bool {
        total.checked_add(*part).map(|sum| *total = sum).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hexane::PrefixColumn;

    #[test]
    fn column_data_meta_group() {
        // ValueMeta packs (length << 4) | type_code; lengths sum to a running
        // byte offset into the value blob.  Types 0–3 (Null/False/True/Uleb)
        // have length 0; types 6+ encode an explicit length in the upper bits.
        let data = vec![
            ValueMeta(1),             // length 0
            ValueMeta(6 + (30 << 4)), // length 30
            ValueMeta(6 + (10 << 4)), // length 10
            ValueMeta(3),             // length 0
            ValueMeta(4),             // length 0
        ];
        let col = PrefixColumn::<ValueMeta>::from_values(data);

        // PrefixIter yields PrefixedValues; total() is the running sum of
        // length() up to and including the current item.
        let mut iter = col.iter();

        let pv = iter.next().unwrap();
        assert_eq!(pv.value, ValueMeta(1));
        assert_eq!(pv.total(), 0);

        let pv = iter.next().unwrap();
        assert_eq!(pv.value, ValueMeta(6 + (30 << 4)));
        assert_eq!(pv.total(), 30);

        let pv = iter.next().unwrap();
        assert_eq!(pv.value, ValueMeta(6 + (10 << 4)));
        assert_eq!(pv.total(), 40);

        let pv = iter.next().unwrap();
        assert_eq!(pv.value, ValueMeta(3));
        assert_eq!(pv.total(), 40);

        // nth(3) jumps to index 3 (the fourth item)
        let pv = col.iter().nth(3).unwrap();
        assert_eq!(pv.value, ValueMeta(3));
        assert_eq!(pv.total(), 40);

        // iter_range(3..5) starts at index 3 with the cumulative prefix carried
        let mut iter = col.iter_range(3..5);
        let pv = iter.next().unwrap();
        assert_eq!(pv.value, ValueMeta(3));
        assert_eq!(pv.total(), 40);
    }

    #[test]
    fn lengths_that_cannot_be_summed_do_not_load() {
        let load = |length: u64, count: usize| {
            let mut e = hexane::Encoder::<ValueMeta>::default();
            e.append_n(ValueMeta((length << 4) | 6), count);
            e.append(ValueMeta((length << 4) | 7));
            let mut data = Vec::new();
            e.save_to(&mut data);
            PrefixColumn::<ValueMeta>::load_exactly_n(count + 1, &data)
        };
        let (col, _) = load(MAX_LENGTH, (1 << 28) - 2).unwrap();
        assert_eq!(col.get_prefix(col.len()), MAX_LENGTH * ((1 << 28) - 1));
        assert!(load(MAX_LENGTH, 1 << 28).is_err());
        assert!(load(MAX_LENGTH, (1 << 28) - 1).is_err());
        assert!(load(MAX_LENGTH + 1, 1).is_err());
    }
}
