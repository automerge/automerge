use proptest::prelude::*;

use super::{decode, decode_signed, DecodeError};
use crate::codec::{Codec, Leb128};

fn enc(v: u64) -> Vec<u8> {
    Leb128::encode_unsigned(v).to_vec()
}

fn enc_signed(v: i64) -> Vec<u8> {
    Leb128::encode_signed(v).to_vec()
}

/// What the `leb128` crate reads, as `(value, length)`.
fn reference(buf: &[u8]) -> Option<(u64, usize)> {
    let mut r = buf;
    let v = leb128::read::unsigned(&mut r).ok()?;
    Some((v, buf.len() - r.len()))
}

fn reference_signed(buf: &[u8]) -> Option<(i64, usize)> {
    let mut r = buf;
    let v = leb128::read::signed(&mut r).ok()?;
    Some((v, buf.len() - r.len()))
}

#[test]
fn one_byte_values() {
    assert_eq!(decode(&[0x00]), Ok((0, 1)));
    assert_eq!(decode(&[0x7f]), Ok((127, 1)));
    assert_eq!(decode_signed(&[0x00]), Ok((0, 1)));
    assert_eq!(decode_signed(&[0x3f]), Ok((63, 1)));
    assert_eq!(decode_signed(&[0x40]), Ok((-64, 1)));
    assert_eq!(decode_signed(&[0x7f]), Ok((-1, 1)));
}

#[test]
fn limits() {
    let mut max = vec![0xff; 9];
    max.push(0x01);
    assert_eq!(decode(&max), Ok((u64::MAX, 10)));
    assert_eq!(decode_signed(&enc_signed(i64::MAX)), Ok((i64::MAX, 10)));
    assert_eq!(decode_signed(&enc_signed(i64::MIN)), Ok((i64::MIN, 10)));
}

#[test]
fn truncated() {
    assert_eq!(decode(&[]), Err(DecodeError::Truncated));
    assert_eq!(decode(&[0x80]), Err(DecodeError::Truncated));
    assert_eq!(decode(&[0x80; 9]), Err(DecodeError::Truncated));
    assert_eq!(decode_signed(&[]), Err(DecodeError::Truncated));
    assert_eq!(decode_signed(&[0xff, 0xff]), Err(DecodeError::Truncated));
}

#[test]
fn overlong() {
    // 0 and 127 with a redundant zero group
    assert_eq!(decode(&[0x80, 0x00]), Err(DecodeError::Overlong));
    assert_eq!(decode(&[0xff, 0x00]), Err(DecodeError::Overlong));
    let mut ten = vec![0xff; 9];
    ten.push(0x00);
    assert_eq!(decode(&ten), Err(DecodeError::Overlong));
    // 0 and -1 with a byte that only repeats the sign
    assert_eq!(decode_signed(&[0x80, 0x00]), Err(DecodeError::Overlong));
    assert_eq!(decode_signed(&[0xff, 0x7f]), Err(DecodeError::Overlong));
}

#[test]
fn overflow() {
    let mut big = vec![0xff; 9];
    big.push(0x02);
    assert_eq!(decode(&big), Err(DecodeError::Overflow));
    assert_eq!(decode(&[0x80; 11]), Err(DecodeError::Overflow));
    let mut big_signed = vec![0x80; 9];
    big_signed.push(0x01);
    assert_eq!(decode_signed(&big_signed), Err(DecodeError::Overflow));
}

proptest! {
    #[test]
    fn round_trip(v: u64, rest: Vec<u8>) {
        let mut buf = enc(v);
        let n = buf.len();
        buf.extend(rest);
        prop_assert_eq!(decode(&buf), Ok((v, n)));
    }

    #[test]
    fn round_trip_signed(v: i64, rest: Vec<u8>) {
        let mut buf = enc_signed(v);
        let n = buf.len();
        buf.extend(rest);
        prop_assert_eq!(decode_signed(&buf), Ok((v, n)));
    }

    /// Whatever decodes is what the `leb128` crate reads, and is the
    /// canonical encoding of its value; whatever the crate reads
    /// canonically decodes.
    #[test]
    fn agrees_with_leb128_crate(buf in proptest::collection::vec(any::<u8>(), 0..12)) {
        match decode(&buf) {
            Ok((v, n)) => {
                prop_assert_eq!(reference(&buf), Some((v, n)));
                prop_assert_eq!(&buf[..n], &enc(v)[..]);
            }
            Err(_) => {
                if let Some((v, n)) = reference(&buf) {
                    prop_assert_ne!(&buf[..n], &enc(v)[..]);
                }
            }
        }
    }

    #[test]
    fn agrees_with_leb128_crate_signed(buf in proptest::collection::vec(any::<u8>(), 0..12)) {
        match decode_signed(&buf) {
            Ok((v, n)) => {
                prop_assert_eq!(reference_signed(&buf), Some((v, n)));
                prop_assert_eq!(&buf[..n], &enc_signed(v)[..]);
            }
            Err(_) => {
                if let Some((v, n)) = reference_signed(&buf) {
                    prop_assert_ne!(&buf[..n], &enc_signed(v)[..]);
                }
            }
        }
    }
}
