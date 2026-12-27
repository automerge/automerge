use std::{
    borrow::Cow,
    convert::{TryFrom, TryInto},
    io::Read,
    ops::Range,
};

use sha2::{Digest, Sha256};

use super::bundle_v0::BundleV0Storage;
use super::{
    change::Unverified, parse, signatures::SignaturesChunk, Change, Compressed, Document,
    MAGIC_BYTES,
};
use crate::{columnar::encoding::leb128::ulebsize, ChangeHash};

pub(crate) enum Chunk<'a> {
    Document(Document<'a>),
    Change(Change<'a, Unverified>),
    BundleV0(Box<BundleV0Storage<'a>>),
    Bundle(Box<crate::storage::Bundle>, Header),
    CompressedChange(Change<'static, Unverified>, Compressed<'a>),
    Signatures(SignaturesChunk<'a>),
}

pub(crate) mod error {
    use super::parse;
    use crate::storage::{bundle, change, document, signatures};

    #[derive(thiserror::Error, Debug)]
    pub(crate) enum Chunk {
        #[error("there was data in a chunk leftover after parsing")]
        LeftoverData,
        #[error(transparent)]
        Leb128(#[from] parse::leb128::Error),
        #[error("failed to parse BundleV0: {0}")]
        BundleV0(#[from] bundle::ParseError),
        #[error(transparent)]
        Bundle(crate::storage::bundle::InvalidBundle),
        #[error(transparent)]
        BundleSignatures(crate::storage::bundle::InvalidBundle),
        #[error("failed to parse header: {0}")]
        Header(#[from] Header),
        #[error("bad change chunk: {0}")]
        Change(#[from] change::ParseError),
        #[error("bad document chunk: {0}")]
        Document(#[from] document::ParseError),
        #[error("bad signatures chunk: {0}")]
        Signatures(#[from] signatures::ParseError),
        #[error("unable to decompresse compressed chunk")]
        Deflate,
    }

    impl From<bundle::BodyError> for Chunk {
        fn from(e: bundle::BodyError) -> Self {
            match e {
                bundle::BodyError::Content(e) => Self::Bundle(e),
                bundle::BodyError::Signatures(e) => Self::BundleSignatures(e),
            }
        }
    }

    #[derive(thiserror::Error, Debug)]
    pub(crate) enum Header {
        #[error(transparent)]
        Leb128(#[from] parse::leb128::Error),
        #[error("unknown chunk type: {0}")]
        UnknownChunkType(u8),
        #[error("Invalid magic bytes")]
        InvalidMagicBytes,
        #[error("chunk header is incomplete")]
        Incomplete,
    }
}

impl<'a> Chunk<'a> {
    /// If `input` opens with a bundle chunk whose checksum holds and whose
    /// named hashes all satisfy `known`, the input after that chunk. The
    /// bundle's columns are not parsed: a document that has a bundle's
    /// heads has every change in it, so there is nothing to apply.
    pub(crate) fn skip_known_bundle(
        input: parse::Input<'a>,
        known: impl Fn(&ChangeHash) -> bool,
    ) -> Option<parse::Input<'a>> {
        let (i, raw) = RawHeader::parse::<error::Chunk>(input).ok()?;
        if raw.chunk_type != ChunkType::Bundle {
            return None;
        }
        let (remaining, data) = parse::take_n::<error::Chunk>(raw.data_len, i).ok()?;
        let heads = crate::storage::Bundle::parse_named_hashes(data)?;
        // hashed last: a chunk that is not skipped is hashed when it is parsed
        (!heads.is_empty() && heads.iter().all(known) && raw.hashed(data).checksum_valid())
            .then_some(remaining)
    }

    /// The type of the chunk `input` opens with, read from its magic bytes,
    /// checksum and type alone, so a chunk cut off after them still counts.
    pub(crate) fn peek_type(input: parse::Input<'_>) -> Result<ChunkType, error::Header> {
        match parse_prefix::<error::Header>(input) {
            Ok((_, (_, chunk_type))) => Ok(chunk_type),
            Err(parse::ParseError::Error(e)) => Err(e),
            Err(parse::ParseError::Incomplete(_)) => Err(error::Header::Incomplete),
        }
    }

    /// The length of the chunk `data` opens with, when that chunk is a
    /// save (a document or a bundle) and every chunk after it is a bundle.
    ///
    /// Bundles apply in any order, so such data loads the same whether its
    /// chunks are read together or the first one alone and then the rest.
    pub(crate) fn leading_save_len(data: &[u8]) -> Option<usize> {
        let mut input = parse::Input::new(data);
        let mut first = None;
        while !input.is_empty() {
            let (i, raw) = RawHeader::parse::<error::Chunk>(input).ok()?;
            let is_bundle = raw.chunk_type == ChunkType::Bundle;
            if first.is_none() {
                if !is_bundle && raw.chunk_type != ChunkType::Document {
                    return None;
                }
                first = Some(raw.header_size + raw.data_len);
            } else if !is_bundle {
                return None;
            }
            input = parse::take_n::<error::Chunk>(raw.data_len, i)
                .ok()?
                .0
                .reset();
        }
        first.filter(|len| *len < data.len())
    }

    pub(crate) fn parse(
        input: parse::Input<'a>,
    ) -> parse::ParseResult<'a, Chunk<'a>, error::Chunk> {
        let (i, header) = Header::parse::<error::Chunk>(input)?;
        let parse::Split {
            first: chunk_input,
            remaining,
        } = i.split(header.data_bytes().len());
        tracing::trace!(?header, "parsed chunk header");
        let chunk = match header.chunk_type {
            ChunkType::Change => {
                let (remaining, change) =
                    Change::parse_following_header(chunk_input, header).map_err(|e| e.lift())?;
                if !remaining.is_empty() {
                    return Err(parse::ParseError::Error(error::Chunk::LeftoverData));
                }
                Chunk::Change(change)
            }
            ChunkType::Document => {
                let (remaining, doc) =
                    Document::parse(chunk_input, header).map_err(|e| e.lift())?;
                if !remaining.is_empty() {
                    return Err(parse::ParseError::Error(error::Chunk::LeftoverData));
                }
                Chunk::Document(doc)
            }
            ChunkType::Compressed => {
                let compressed = &input.unconsumed_bytes()[header.data_bytes()];
                let mut decoder = flate2::bufread::DeflateDecoder::new(compressed);
                let mut decompressed = Vec::new();
                decoder
                    .read_to_end(&mut decompressed)
                    .map_err(|_| parse::ParseError::Error(error::Chunk::Deflate))?;
                let inner_header = header.with_data(ChunkType::Change, &decompressed);
                let mut inner_chunk = Vec::with_capacity(inner_header.len() + decompressed.len());
                inner_header.write(&mut inner_chunk);
                inner_chunk.extend(&decompressed);
                let (remaining, change) =
                    Change::parse(parse::Input::new(&inner_chunk)).map_err(|e| e.lift())?;
                if !remaining.is_empty() {
                    return Err(parse::ParseError::Error(error::Chunk::LeftoverData));
                }
                Chunk::CompressedChange(
                    change.into_owned(),
                    Compressed::new(header.checksum, Cow::Borrowed(chunk_input.bytes())),
                )
            }
            ChunkType::BundleV0 => {
                let (remaining, bundle) =
                    BundleV0Storage::parse_following_header(chunk_input, header)
                        .map_err(|e| e.lift())?;
                if !remaining.is_empty() {
                    return Err(parse::ParseError::Error(error::Chunk::LeftoverData));
                }
                Chunk::BundleV0(Box::new(bundle))
            }
            ChunkType::Bundle => {
                let bundle = crate::storage::Bundle::parse_after_header(chunk_input)
                    .map_err(|e| parse::ParseError::Error(e.into()))?;
                Chunk::Bundle(Box::new(bundle), header)
            }
            ChunkType::Signatures => {
                let (remaining, signatures) =
                    SignaturesChunk::parse_following_header(chunk_input, header)
                        .map_err(|e| e.lift())?;
                if !remaining.is_empty() {
                    return Err(parse::ParseError::Error(error::Chunk::LeftoverData));
                }
                Chunk::Signatures(signatures)
            }
        };
        Ok((remaining, chunk))
    }

    pub(crate) fn checksum_valid(&self) -> bool {
        match self {
            Self::Document(d) => d.checksum_valid(),
            Self::Change(c) => c.checksum_valid(),
            Self::CompressedChange(change, compressed) => {
                compressed.checksum() == change.checksum() && change.checksum_valid()
            }
            Self::BundleV0(b) => b.checksum_valid(),
            Self::Bundle(_, header) => header.checksum_valid(),
            Self::Signatures(s) => s.checksum_valid(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ChunkType {
    Document,
    Change,
    Compressed,
    /// BundleV0, a frozen format — see [`super::bundle_v0`].
    BundleV0,
    /// A [`crate::storage::Bundle`].
    Bundle,
    /// Signatures for the content chunk before it.
    Signatures,
}

impl TryFrom<u8> for ChunkType {
    type Error = u8;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Document),
            1 => Ok(Self::Change),
            2 => Ok(Self::Compressed),
            3 => Ok(Self::BundleV0),
            4 => Ok(Self::Signatures),
            5 => Ok(Self::Bundle),
            other => Err(other),
        }
    }
}

impl From<ChunkType> for u8 {
    fn from(ct: ChunkType) -> Self {
        match ct {
            ChunkType::Document => 0,
            ChunkType::Change => 1,
            ChunkType::Compressed => 2,
            ChunkType::BundleV0 => 3,
            ChunkType::Signatures => 4,
            ChunkType::Bundle => 5,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct CheckSum([u8; 4]);

impl CheckSum {
    pub(crate) fn bytes(&self) -> [u8; 4] {
        self.0
    }
}

impl From<[u8; 4]> for CheckSum {
    fn from(raw: [u8; 4]) -> Self {
        CheckSum(raw)
    }
}

impl AsRef<[u8]> for CheckSum {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl From<ChangeHash> for CheckSum {
    fn from(h: ChangeHash) -> Self {
        let bytes = h.as_bytes();
        [bytes[0], bytes[1], bytes[2], bytes[3]].into()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Header {
    checksum: CheckSum,
    chunk_type: ChunkType,
    data_len: usize,
    header_size: usize,
    hash: ChangeHash,
}

impl Header {
    pub(crate) fn new(chunk_type: ChunkType, data: &[u8]) -> Self {
        let hash = hash(chunk_type, data);
        Self {
            hash,
            checksum: hash.checksum().into(),
            data_len: data.len(),
            header_size: MAGIC_BYTES.len()
                + 4 // checksum
                + 1 // chunk type
                + (ulebsize(data.len() as u64) as usize),
            chunk_type,
        }
    }

    /// Returns a header with the same checksum but with a different chunk type and data length.
    /// This is primarily useful when processing compressed chunks, where the checksum is actually
    /// derived from the uncompressed data.
    pub(crate) fn with_data(&self, chunk_type: ChunkType, data: &[u8]) -> Header {
        let hash = hash(chunk_type, data);
        Self {
            hash,
            checksum: self.checksum,
            data_len: data.len(),
            header_size: MAGIC_BYTES.len()
                + 4 // checksum
                + 1 // chunk type
                + (ulebsize(data.len() as u64) as usize),
            chunk_type,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.header_size
    }

    pub(crate) fn chunk_type(&self) -> ChunkType {
        self.chunk_type
    }

    pub(crate) fn write(&self, out: &mut Vec<u8>) {
        out.extend(MAGIC_BYTES);
        out.extend(self.checksum.bytes());
        out.push(u8::from(self.chunk_type));
        leb128::write::unsigned(out, self.data_len as u64).unwrap();
    }

    pub(crate) fn parse<E>(input: parse::Input<'_>) -> parse::ParseResult<'_, Header, E>
    where
        E: From<error::Header>,
    {
        let (i, raw) = RawHeader::parse(input)?;
        let (_, data) = parse::take_n(raw.data_len, i)?;
        Ok((i, raw.hashed(data)))
    }

    /// The range of the input which corresponds to the data specified by this header
    pub(crate) fn data_bytes(&self) -> Range<usize> {
        self.header_size..(self.header_size + self.data_len)
    }

    pub(crate) fn hash(&self) -> ChangeHash {
        self.hash
    }

    pub(crate) fn checksum_valid(&self) -> bool {
        CheckSum(self.hash.checksum()) == self.checksum
    }

    pub(crate) fn checksum(&self) -> CheckSum {
        self.checksum
    }
}

/// A [`Header`] before its chunk's data is hashed: enough to find the
/// chunk's type and extent.
struct RawHeader {
    checksum: CheckSum,
    chunk_type: ChunkType,
    data_len: usize,
    header_size: usize,
}

impl RawHeader {
    fn parse<E>(input: parse::Input<'_>) -> parse::ParseResult<'_, RawHeader, E>
    where
        E: From<error::Header>,
    {
        let (
            i,
            parse::RangeOf {
                range: header,
                value: (checksum_bytes, chunk_type, chunk_len),
            },
        ) = parse::range_of(
            |i| {
                let (i, (checksum_bytes, chunk_type)) = parse_prefix(i)?;
                let (i, chunk_len) = parse::leb128_u64(i).map_err(|e| e.lift())?;
                Ok((i, (checksum_bytes, chunk_type, chunk_len)))
            },
            input,
        )?;
        Ok((
            i,
            RawHeader {
                checksum: checksum_bytes.into(),
                chunk_type,
                data_len: chunk_len as usize,
                header_size: header.len(),
            },
        ))
    }

    /// `data` is the chunk's data.
    fn hashed(self, data: &[u8]) -> Header {
        Header {
            checksum: self.checksum,
            chunk_type: self.chunk_type,
            data_len: data.len(),
            header_size: self.header_size,
            hash: hash(self.chunk_type, data),
        }
    }
}

fn parse_prefix<E>(input: parse::Input<'_>) -> parse::ParseResult<'_, ([u8; 4], ChunkType), E>
where
    E: From<error::Header>,
{
    let (i, magic) = parse::take4(input)?;
    if magic != MAGIC_BYTES {
        return Err(parse::ParseError::Error(E::from(
            error::Header::InvalidMagicBytes,
        )));
    }
    let (i, checksum_bytes) = parse::take4(i)?;
    let (i, raw_chunk_type) = parse::take1(i)?;
    let chunk_type: ChunkType = raw_chunk_type.try_into().map_err(|_| {
        parse::ParseError::Error(E::from(error::Header::UnknownChunkType(raw_chunk_type)))
    })?;
    Ok((i, (checksum_bytes, chunk_type)))
}

fn hash(typ: ChunkType, data: &[u8]) -> ChangeHash {
    hash_parts(typ, &[data])
}

/// The hash of a chunk whose data is `parts` concatenated.
pub(crate) fn hash_parts(typ: ChunkType, parts: &[&[u8]]) -> ChangeHash {
    let len: usize = parts.iter().map(|p| p.len()).sum();
    let mut header = Vec::with_capacity(5);
    header.push(u8::from(typ));
    leb128::write::unsigned(&mut header, len as u64).unwrap();
    let mut hasher = Sha256::new();
    hasher.update(&header);
    for part in parts {
        hasher.update(part);
    }
    let hash_result = hasher.finalize();
    let array: [u8; 32] = hash_result.into();
    ChangeHash(array)
}

#[cfg(test)]
mod tests {
    use super::ChunkType;

    #[test]
    fn chunk_types_keep_their_wire_tags() {
        for (chunk_type, byte) in [
            (ChunkType::Document, 0u8),
            (ChunkType::Change, 1),
            (ChunkType::Compressed, 2),
            (ChunkType::BundleV0, 3),
            (ChunkType::Signatures, 4),
            (ChunkType::Bundle, 5),
        ] {
            assert_eq!(u8::from(chunk_type), byte);
            assert_eq!(ChunkType::try_from(byte), Ok(chunk_type));
        }
        assert_eq!(ChunkType::try_from(6), Err(6));
    }
}
