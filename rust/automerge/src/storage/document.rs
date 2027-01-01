use hexane::PackError;
use std::collections::{BTreeSet, HashMap};
use std::{borrow::Cow, ops::Range};

use super::{parse, shift_range, ChunkType, Header, RawColumns};

use crate::actor::ActorList;
use crate::author::Authors;
use crate::change_graph::{ChangeGraph, ChangeGraphCols};
use crate::op_set2::change::{ChangeCollector, CollectedChanges, OutOfMemory};
use crate::op_set2::op_set::MarkOrderValidator;
use crate::op_set2::{OpSet, ReadOpError};
use crate::storage::columns::compression::Uncompressed;
use crate::storage::ColumnSpec;
use crate::{ActorId, Author, Automerge, Change, ChangeHash, TextEncoding};

mod compression;
#[cfg(test)]
mod projection_tests;

#[allow(dead_code)]
pub(crate) enum CompressConfig {
    None,
    Threshold(usize),
}

#[derive(Debug, Clone)]
pub(crate) struct Document<'a> {
    bytes: Cow<'a, [u8]>,
    #[allow(dead_code)]
    compressed_bytes: Option<Cow<'a, [u8]>>,
    header: Header,
    actors: ActorList,
    heads: Vec<ChangeHash>,
    pub(crate) op_metadata: RawColumns<Uncompressed>,
    op_bytes: Range<usize>,
    change_metadata: RawColumns<Uncompressed>,
    change_bytes: Range<usize>,
}

#[derive(thiserror::Error, Debug)]
pub(crate) enum ParseError {
    #[error(transparent)]
    Leb128(#[from] parse::leb128::Error),
    #[error(transparent)]
    RawColumns(#[from] crate::storage::columns::raw_column::ParseError),
    #[error("bad column layout for {column_type}s: {error}")]
    BadColumnLayout {
        column_type: &'static str,
        error: super::columns::BadColumnLayout,
    },
}

impl<'a> Document<'a> {
    /// Parse a document chunk. Input must be the entire chunk including the header and magic
    /// bytes but the header must already have been parsed. That is to say, this is expected to be
    /// used like so:
    ///
    /// ```rust,ignore
    /// # use automerge::storage::{parse::{ParseResult, Input}, Document, Header};
    /// # fn main() -> ParseResult<(), ()> {
    /// let chunkbytes: &[u8] = todo!();
    /// let input = Input::new(chunkbytes);
    /// let (i, header) = Header::parse(input)?;
    /// let (i, doc) = Document::parse(i, header)?;
    /// # }
    /// ```
    pub(crate) fn parse(
        input: parse::Input<'a>,
        header: Header,
    ) -> parse::ParseResult<'a, Document<'a>, ParseError> {
        let i = input;

        // Because some columns in a document may be compressed we do some funky stuff when
        // parsing. As we're parsing the chunk we split the data into four parts:
        //
        // .----------------.
        // | Prefix         |
        // |.--------------.|
        // || Actors       ||
        // || Heads        ||
        // || Change Meta  ||
        // || Ops Meta     ||
        // |'--------------'|
        // +----------------+
        // | Change data    |
        // +----------------+
        // | Ops data       |
        // +----------------+
        // | Suffix         |
        // |.--------------.|
        // || Head indices ||
        // |'--------------'|
        // '----------------'
        //
        // We record the range of each of these sections using `parse::range_of`. Later, we check
        // if any of the column definitions in change meta or ops meta specify that their columns
        // are compressed. If there are compressed columns then we copy the uncompressed parts of the
        // input data to a new output vec, then decompress the compressed parts. Specifically we do
        // the following:
        //
        // * Copy everything in prefix to the output buffer
        // * If any of change columns are compressed, copy all of change data to the output buffer
        //   decompressing each compressed column
        // * Likewise if any of ops columns are compressed copy the data decompressing as required
        // * Finally copy the suffix
        //
        // The reason for all this work is that we end up keeping all of the data behind the
        // document chunk in a single Vec, which plays nicely with the cache and makes dumping the
        // document to disk or network straightforward.

        // parse everything in the prefix
        let (i, r) = parse::range_of(
            |i| -> parse::ParseResult<'_, _, ParseError> {
                let (i, actors) = parse::length_prefixed(parse::actor_id)(i)?;
                let (i, heads) = parse::length_prefixed(parse::change_hash)(i)?;
                let (i, change_meta) = RawColumns::parse::<ParseError>(i)?;
                let (i, ops_meta) = RawColumns::parse::<ParseError>(i)?;
                Ok((
                    i,
                    (ActorList::from_stored(actors), heads, change_meta, ops_meta),
                ))
            },
            i,
        )?;
        let prefix = r.range.start;
        let (actors, heads, change_meta, ops_meta) = r.value;

        // parse the change data
        let change_len = change_meta.total_column_len();
        let (i, changes) = parse::range_only(|i| parse::take_n(change_len, i), i)?;

        // parse the ops data
        let ops_len = ops_meta.total_column_len();
        let (i, ops) = parse::range_only(|i| parse::take_n(ops_len, i), i)?;

        // parse the suffix, which may be empty if this document was produced by an older version
        // of the JS automerge implementation
        let (i, Range { start: suffix, .. }) = parse::range_only_unless_empty(
            |i| parse::apply_n(heads.len(), parse::leb128_u64::<ParseError>)(i),
            i,
        )?;

        let compression::Decompressed {
            change_bytes,
            op_bytes,
            uncompressed,
            compressed,
            changes,
            ops,
        } = compression::decompress(compression::Args {
            prefix,
            suffix,
            original: Cow::Borrowed(input.bytes()),
            changes: compression::Cols::new(changes, change_meta),
            ops: compression::Cols::new(ops, ops_meta),
            extra_args: (),
        })
        .map_err(|e| parse::ParseError::Error(ParseError::RawColumns(e)))?;

        let op_metadata = OpSet::validate(op_bytes.len(), &ops).map_err(|error| {
            parse::ParseError::Error(ParseError::BadColumnLayout {
                column_type: "ops",
                error,
            })
        })?;

        let change_metadata =
            ChangeGraph::validate(change_bytes.len(), &changes).map_err(|error| {
                parse::ParseError::Error(ParseError::BadColumnLayout {
                    column_type: "changes",
                    error,
                })
            })?;

        Ok((
            i,
            Document {
                bytes: uncompressed,
                compressed_bytes: compressed,
                header,
                actors,
                heads,
                op_metadata,
                op_bytes,
                change_metadata,
                change_bytes,
            },
        ))
    }

    pub(crate) fn change_meta(&self) -> &RawColumns<Uncompressed> {
        &self.change_metadata
    }

    pub(crate) fn change_bytes(&self) -> &[u8] {
        &self.bytes[self.change_bytes.clone()]
    }

    pub(crate) fn new(
        op_set: &OpSet,
        change_graph: &ChangeGraph,
        compress: CompressConfig,
    ) -> Document<'static> {
        let (op_metadata, ops_out_b) = op_set.export();

        let mut change_out = Vec::new();
        let change_metadata = change_graph.encode(&mut change_out);

        Self::from_encoded(
            ActorList::from_stored(op_set.actors.to_vec()),
            change_graph.heads().collect(),
            change_graph.head_indexes().collect(),
            (op_metadata, ops_out_b),
            (change_metadata, change_out),
            compress,
        )
    }

    /// Encode a causal historical projection directly from the stored columns.
    ///
    /// The clock must be dependency-closed and aligned with the current actor
    /// table. Visibility masks do not restrict the encoded historical operations.
    pub(crate) fn at_clock(
        op_set: &OpSet,
        change_graph: &ChangeGraph,
        clock: &crate::clock::SeqClock,
        compress: CompressConfig,
    ) -> Document<'static> {
        let (op_metadata, ops_out_b) =
            op_set.export_at_clock(&change_graph.clock_from_seq_clock(clock));
        let mut change_out = Vec::new();
        let (change_metadata, heads, head_indexes) =
            change_graph.encode_at_clock(clock, &mut change_out);
        Self::from_encoded(
            ActorList::from_stored(op_set.actors.to_vec()),
            heads,
            head_indexes,
            (op_metadata, ops_out_b),
            (change_metadata, change_out),
            compress,
        )
    }

    fn from_encoded(
        actors: ActorList,
        heads: Vec<ChangeHash>,
        head_indices: Vec<u64>,
        ops: (RawColumns<Uncompressed>, Vec<u8>),
        changes: (RawColumns<Uncompressed>, Vec<u8>),
        compress: CompressConfig,
    ) -> Document<'static> {
        let (op_metadata, ops_out_b) = ops;
        let (change_metadata, change_out) = changes;
        let mut data = Vec::with_capacity(ops_out_b.len() + change_out.len());
        leb128::write::unsigned(&mut data, actors.len() as u64).unwrap();
        for actor in actors.iter() {
            leb128::write::unsigned(&mut data, actor.to_bytes().len() as u64).unwrap();
            data.extend(actor.to_bytes());
        }

        leb128::write::unsigned(&mut data, heads.len() as u64).unwrap();
        for head in &heads {
            data.extend(head.as_bytes());
        }
        let prefix_len = data.len();

        change_metadata.write(&mut data);
        op_metadata.write(&mut data);
        let change_start = data.len();
        let change_end = change_start + change_out.len();
        data.extend(change_out);
        let ops_start = data.len();
        let ops_end = ops_start + ops_out_b.len();
        data.extend(ops_out_b);
        let suffix_start = data.len();

        for index in &head_indices {
            leb128::write::unsigned(&mut data, *index).unwrap();
        }

        let header = Header::new(ChunkType::Document, &data);
        let mut bytes = Vec::with_capacity(data.len() + header.len());
        header.write(&mut bytes);
        let header_len = bytes.len();
        bytes.extend(&data);

        let op_bytes = shift_range(ops_start..ops_end, header.len());
        let change_bytes = shift_range(change_start..change_end, header.len());

        let compressed_bytes = if let CompressConfig::Threshold(threshold) = compress {
            let compressed = Cow::Owned(compression::compress(compression::Args {
                prefix: prefix_len + header.len(),
                suffix: suffix_start + header.len(),
                ops: compression::Cols {
                    raw_columns: op_metadata.clone(),
                    data: op_bytes.clone(),
                },
                changes: compression::Cols {
                    raw_columns: change_metadata.clone(),
                    data: change_bytes.clone(),
                },
                original: Cow::Borrowed(&bytes),
                extra_args: compression::CompressArgs {
                    threshold,
                    original_header_len: header_len,
                },
            }));
            Some(compressed)
        } else {
            None
        };

        Document {
            actors,
            bytes: Cow::Owned(bytes),
            compressed_bytes,
            header,
            heads,
            op_metadata,
            op_bytes,
            change_metadata,
            change_bytes,
        }
    }

    pub(crate) fn op_raw_bytes(&self) -> &[u8] {
        &self.bytes[self.op_bytes.clone()]
    }

    pub(crate) fn into_bytes(self) -> Vec<u8> {
        if let Some(compressed) = self.compressed_bytes {
            compressed.into_owned()
        } else {
            self.bytes.into_owned()
        }
    }

    pub(crate) fn checksum_valid(&self) -> bool {
        self.header.checksum_valid()
    }

    /// Detach the parsed snapshot from its input buffer.
    pub(crate) fn into_owned(self) -> Document<'static> {
        Document {
            bytes: Cow::Owned(self.bytes.into_owned()),
            compressed_bytes: self.compressed_bytes.map(|c| Cow::Owned(c.into_owned())),
            header: self.header,
            actors: self.actors,
            heads: self.heads,
            op_metadata: self.op_metadata,
            op_bytes: self.op_bytes,
            change_metadata: self.change_metadata,
            change_bytes: self.change_bytes,
        }
    }

    /// The document's actor list, in the order it was stored.
    pub(crate) fn actors(&self) -> &ActorList {
        &self.actors
    }

    pub(crate) fn heads(&self) -> &[ChangeHash] {
        &self.heads
    }

    fn verify_changes(
        &self,
        cc: &CollectedChanges,
        mode: VerificationMode,
    ) -> Result<(), ReconstructError> {
        if mode == VerificationMode::Check && !self.heads().iter().eq(cc.heads.iter()) {
            let expected_heads: BTreeSet<_> = self.heads().iter().cloned().collect();
            tracing::error!(?expected_heads, ?cc.heads, "mismatching heads");
            Err(ReconstructError::MismatchingHeads(MismatchedHeads {
                changes: cc.changes.clone(),
                expected_heads,
                derived_heads: cc.heads.clone(),
            }))
        } else {
            Ok(())
        }
    }

    pub(crate) fn reconstruct(
        &self,
        mode: VerificationMode,
        text_encoding: TextEncoding,
        write_frontier: HashMap<Author<'static>, Vec<ChangeHash>>,
    ) -> Result<Automerge, ReconstructError> {
        let mut op_set = OpSet::load(self, text_encoding)?;
        let change_cols = ChangeGraphCols::load(self, &op_set.actors)?;

        let mut index = op_set.index_builder();

        let change_collector = ChangeCollector::try_new(&change_cols, &op_set)?;
        let mut change_collector = change_collector.with_index(&mut index);

        change_collector.process_ops(&op_set)?;

        let changes = change_collector.collect(&op_set)?;

        self.verify_changes(&changes, mode)?;

        let (indexes, mut mark_order_validator) = index.finish();
        op_set.set_indexes(indexes);

        let mut authors = Authors::new(&op_set.actors);
        let change_graph = change_cols.finalize(&changes.changes, &mut authors)?;

        debug_assert_eq!(changes.changes.len(), change_graph.len());

        debug_assert!(op_set.validate_top_index());

        let doc = Automerge::from_parts(op_set, change_graph, authors, write_frontier);

        if let Some(err) = mark_order_validator.take_error() {
            Err(ReconstructError::InvalidMarkOrderDoc {
                doc: Box::new(doc),
                error_message: err,
            })
        } else {
            Ok(doc)
        }
    }

    pub(crate) fn reconstruct_changes(
        &self,
        text_encoding: TextEncoding,
    ) -> Result<Vec<Change>, ReconstructError> {
        let op_set = OpSet::load(self, text_encoding)?;
        let change_cols = ChangeGraphCols::load(self, &op_set.actors)?;

        let mut mark_order = MarkOrderValidator::default();
        let mut change_collector = ChangeCollector::try_new(&change_cols, &op_set)?;
        change_collector.process_ops(&op_set, &mut mark_order)?;
        let changes = change_collector.collect(&op_set)?.changes;
        if let Some(err) = mark_order.take_error() {
            return Err(ReconstructError::InvalidMarkOrderChanges {
                changes,
                error_message: err,
            });
        }
        Ok(changes)
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ReconstructError {
    // FIXME - I need to do this check
    //#[error("the document contained ops which were out of order")]
    //OpsOutOfOrder,
    #[error("invalid changes: {0}")]
    InvalidChanges(#[from] crate::storage::load::change_collector::Error),
    #[error("mismatching heads")]
    MismatchingHeads(MismatchedHeads),
    // FIXME - i need to do this check
    //#[error("succ out of order")]
    //SuccOutOfOrder,
    #[error(transparent)]
    InvalidOp(#[from] crate::error::InvalidOpType),
    #[error(transparent)]
    PackErr(#[from] PackError),
    #[error(transparent)]
    UnsortedActors(#[from] crate::actor::UnsortedActors),
    #[error(transparent)]
    ReadOpErr(#[from] ReadOpError),
    #[error("invalid actor id {0}")]
    InvalidActorId(usize),
    #[error("invalid column length {0:?}")]
    InvalidColumnLength(ColumnSpec),
    #[error("max_op is lower than start_op")]
    InvalidMaxOp,
    #[error("author provided for change with non-initial sequence number: {0}")]
    AuthorOnNonInitialSeq(u64, ActorId),
    #[error(transparent)]
    AuthorConflict(#[from] crate::author::AuthorConflict),
    #[error("invalid mark operation order: {error_message}")]
    InvalidMarkOrderDoc {
        doc: Box<Automerge>,
        error_message: String,
    },
    #[error("invalid mark operation order: {error_message}")]
    InvalidMarkOrderChanges {
        changes: Vec<Change>,
        error_message: String,
    },
    #[error(transparent)]
    OutOfMemory(#[from] OutOfMemory),
}

pub(crate) struct MismatchedHeads {
    changes: Vec<Change>,
    expected_heads: BTreeSet<ChangeHash>,
    derived_heads: BTreeSet<ChangeHash>,
}

impl std::fmt::Debug for MismatchedHeads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MismatchedHeads")
            .field("changes", &self.changes.len())
            .field("expected_heads", &self.expected_heads)
            .field("derived_heads", &self.derived_heads)
            .finish()
    }
}

use super::load::VerificationMode;

#[cfg(test)]
mod reconstruction_tests {
    use super::{CompressConfig, Document, ReconstructError};
    use crate::op_set2::{KeyRef, OpSet};
    use crate::storage::load::change_collector::Error;
    use crate::{transaction::Transactable, Automerge, ReadDoc, TextEncoding, ROOT};

    fn single_put() -> Automerge {
        let mut doc = Automerge::new();
        let mut tx = doc.transaction();
        tx.put(ROOT, "x", true).unwrap();
        tx.commit();
        doc
    }

    // Use the original change graph and heads with the later operation columns.
    // The checksum and the reconstructed head hash still match (#1845).
    fn assert_unowned_op_rejected(snapshot: Document<'_>) {
        assert!(matches!(
            snapshot.reconstruct_changes(TextEncoding::UnicodeCodePoint),
            Err(ReconstructError::InvalidChanges(Error::UnownedOp))
        ));
        let bytes = snapshot.into_bytes();
        assert!(Automerge::load(&bytes).is_err());
        assert!(Automerge::load_unverified_heads(&bytes).is_err());

        // Incremental load into a nonempty document skips an invalid chunk.
        let mut receiver = single_put();
        let heads = receiver.get_heads();
        assert_eq!(receiver.load_incremental(&bytes).unwrap(), 0);
        assert_eq!(receiver.get_heads(), heads);
    }

    #[test]
    fn rejects_unowned_put() {
        let mut doc = single_put();
        let graph = doc.change_graph.clone();
        let mut tx = doc.transaction();
        tx.put(ROOT, "y", true).unwrap();
        tx.commit();
        assert_unowned_op_rejected(Document::new(&doc.ops, &graph, CompressConfig::None));
    }

    #[test]
    fn rejects_unowned_delete() {
        let mut doc = single_put();
        let graph = doc.change_graph.clone();
        let mut tx = doc.transaction();
        tx.delete(ROOT, "x").unwrap();
        tx.commit();
        assert_unowned_op_rejected(Document::new(&doc.ops, &graph, CompressConfig::None));
    }

    #[test]
    fn rejects_duplicate_operation_ids() {
        // Exercise both encoders, including the progressive encoder's queue.
        for extra in [0, 1000] {
            let mut doc = Automerge::new();
            let mut tx = doc.transaction();
            tx.put(ROOT, "z", true).unwrap();
            tx.put(ROOT, "b", true).unwrap();
            for i in 0..extra {
                tx.put(ROOT, format!("c{i}"), true).unwrap();
            }
            tx.commit();
            let mut ops: Vec<_> = doc.ops.iter().collect();
            // The second op (b) is queued until the first (z) arrives.
            // Repeat b while queued, or z after it has been encoded.
            for (index, at, key) in [(0, 0, "a"), (ops.len() - 1, ops.len(), "zz")] {
                let mut duplicate = ops[index].clone();
                duplicate.key = KeyRef::Map(key.into());
                ops.insert(at, duplicate);
                let set = OpSet::from_doc_ops(doc.ops.actors.to_vec(), ops.iter().cloned());
                assert_duplicate_rejected(&doc, &set);
                ops.remove(at);
            }
        }
    }

    fn assert_duplicate_rejected(doc: &Automerge, ops: &OpSet) {
        let snapshot = Document::new(ops, &doc.change_graph, CompressConfig::None);
        assert!(matches!(
            snapshot.reconstruct_changes(TextEncoding::UnicodeCodePoint),
            Err(ReconstructError::InvalidChanges(Error::DuplicateOp))
        ));
        let bytes = snapshot.into_bytes();
        assert!(Automerge::load(&bytes).is_err());
        assert!(Automerge::load_unverified_heads(&bytes).is_err());
    }

    #[test]
    fn rejects_delete_reusing_a_put_id() {
        for extra in [0, 1000] {
            let mut doc = Automerge::new();
            let mut tx = doc.transaction();
            tx.put(ROOT, "a", true).unwrap();
            tx.delete(ROOT, "a").unwrap();
            tx.put(ROOT, "b", true).unwrap();
            for i in 0..extra {
                tx.put(ROOT, format!("c{i}"), true).unwrap();
            }
            tx.commit();
            let mut ops: Vec<_> = doc.ops.iter().collect();
            // The delete of a is reconstructed from its successor ID.
            ops[1].id = ops[0].succ().next().unwrap();
            let set = OpSet::from_doc_ops(doc.ops.actors.to_vec(), ops.into_iter());
            assert_duplicate_rejected(&doc, &set);
        }
    }

    #[test]
    fn partial_extraction_skips_unrequested_operations_and_deletes() {
        let mut doc = single_put();
        let put = doc.get_heads()[0];
        let mut tx = doc.transaction();
        tx.delete(ROOT, "x").unwrap();
        let delete = tx.commit().0.unwrap();
        let doc = Automerge::load(&doc.save()).unwrap();
        // Extracting the put encounters its successor, and extracting the
        // delete needs the predecessor even though it belongs to the put.
        assert_eq!(doc.get_change_by_hash(&put).unwrap().hash(), put);
        let changes = doc.get_changes(&[put]);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].hash(), delete);
    }
}
