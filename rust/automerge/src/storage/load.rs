use std::cmp::Reverse;

use tracing::instrument;

use crate::{
    change::Change,
    change_graph::ChangeGraph,
    storage::signatures::HashEntries,
    storage::{self, document::ReconstructError, parse, Bundle, Document},
    types::{ChangeHash, TextEncoding},
    ChangeId,
};

pub(crate) mod change_collector;

/// Whether loading checks that a document is well formed: that its stored
/// head hashes match its changes and its marks are in order.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VerificationMode {
    Check,
    /// Load a corrupt document as far as possible: mismatched heads are
    /// accepted, and a change chunk with misordered marks ends the load,
    /// keeping the changes before it.
    DontCheck,
}

#[derive(Debug, thiserror::Error)]
#[allow(unreachable_pub)]
pub enum Error {
    #[error("unable to parse chunk: {0}")]
    Parse(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("invalid change columns: {0}")]
    InvalidChangeColumns(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("invalid ops columns: {0}")]
    InvalidOpsColumns(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("a chunk contained leftover data")]
    LeftoverData,
    #[error("invalid BundleV0: {0}")]
    InvalidBundleV0(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("error inflating document chunk ops: {0}")]
    InflateDocument(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("bad checksum")]
    BadChecksum,
    #[error("unknown chunk type: {0}")]
    UnknownChunkType(u8),
    #[error("a signatures chunk has no preceding change, bundle, or document")]
    OrphanSignatures,
    #[error("a change, bundle, or document must only have one attached signatures chunk")]
    DuplicateSignatures,
    #[error("a bundle contained an invalid change")]
    InvalidBundleChange(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("a chunk contained invalid signatures")]
    InvalidSignatures(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("attached signatures require loading as an attested document")]
    SignedContent,
    #[error("a bundle carries its signatures; a signatures chunk cannot follow it")]
    SignaturesAfterBundle,
}

/// Content of a decoded chunk group prior to authentication or staging.
///
/// A snapshot keeps its chunk bytes so that signing-mode loading can
/// reconstruct and validate its history before adopting it.
#[derive(Clone, Debug)]
pub(crate) enum LoadedGroupBody {
    Document(Vec<u8>),
    Changes(Vec<Change>),
}

/// A decoded change or bundle chunk together with its own optional trailing
/// signatures chunk.
///
/// Convert a [`Change`] into an unsigned group, or parse one encoded group with
/// [`TryFrom<&[u8]>`] or [`TryFrom<Vec<u8>>`]. Parsing checks framing and
/// checksums; cryptographic proofs are checked when applying to an attested document.
#[derive(Clone, Debug)]
pub struct LoadedGroup {
    pub(crate) body: LoadedGroupBody,
    pub(crate) signatures: Option<HashEntries>,
    /// The changes outside the group that a bundle names its dependencies
    /// by, with their hashes.
    pub(crate) external: Vec<(ChangeHash, ChangeId)>,
    /// The content chunk as it arrived, for a group read from bytes.
    pub(crate) wire: Option<Vec<u8>>,
}

impl LoadedGroup {
    /// Borrow the decoded changes without discarding their attached proof.
    pub fn changes(&self) -> &[Change] {
        match &self.body {
            LoadedGroupBody::Changes(changes) => changes,
            LoadedGroupBody::Document(_) => &[],
        }
    }

    /// Whether a signatures chunk follows the content.
    pub fn is_signed(&self) -> bool {
        self.signatures.is_some()
    }

    pub(crate) fn from_bundle(
        bundle: &Bundle,
        signatures: Option<HashEntries>,
    ) -> Result<Self, Error> {
        let changes = bundle
            .to_changes()
            .map_err(|e| Error::InvalidBundleChange(Box::new(e)))?;
        let external = bundle
            .boundary
            .iter()
            .cloned()
            .chain(
                bundle
                    .deps()
                    .iter()
                    .copied()
                    .zip(bundle.dep_ids.iter().cloned()),
            )
            .collect();
        Ok(Self {
            body: LoadedGroupBody::Changes(changes),
            signatures,
            external,
            wire: None,
        })
    }
}

impl From<Change> for LoadedGroup {
    fn from(change: Change) -> Self {
        Self {
            body: LoadedGroupBody::Changes(vec![change]),
            signatures: None,
            external: Vec::new(),
            wire: None,
        }
    }
}

impl TryFrom<&[u8]> for LoadedGroup {
    type Error = crate::AutomergeError;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        let (rest, group) = parse_group(parse::Input::new(bytes))?;
        if !rest.is_empty() {
            return Err(Error::LeftoverData.into());
        }
        if matches!(group.body, LoadedGroupBody::Document(_)) {
            return Err(crate::LoadChangeError::WrongChunkType.into());
        }
        Ok(group)
    }
}

impl TryFrom<Vec<u8>> for LoadedGroup {
    type Error = crate::AutomergeError;

    fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> {
        Self::try_from(bytes.as_slice())
    }
}

/// Parses the group `data` opens with: one content chunk and the signatures
/// chunk after it, if any.
pub(crate) fn parse_group(
    data: parse::Input<'_>,
) -> Result<(parse::Input<'_>, LoadedGroup), Error> {
    let (remaining, chunk) = parse_checked(data)?;
    let wire = Some(data.bytes()[..data.bytes().len() - remaining.bytes().len()].to_vec());
    let body = match chunk {
        storage::Chunk::Signatures(_) => return Err(Error::OrphanSignatures),
        storage::Chunk::Document(_) => {
            let len = data.bytes().len() - remaining.bytes().len();
            LoadedGroupBody::Document(data.bytes()[..len].to_vec())
        }
        storage::Chunk::Change(change) => {
            LoadedGroupBody::Changes(vec![Change::new_from_unverified(change.into_owned(), None)
                .map_err(|e| Error::InvalidChangeColumns(Box::new(e)))?])
        }
        storage::Chunk::CompressedChange(change, compressed) => {
            LoadedGroupBody::Changes(vec![Change::new_from_unverified(
                change.into_owned(),
                Some(compressed.into_owned()),
            )
            .map_err(|e| Error::InvalidChangeColumns(Box::new(e)))?])
        }
        storage::Chunk::BundleV0(bundle) => LoadedGroupBody::Changes(
            bundle
                .to_changes()
                .map_err(|e| Error::InvalidBundleV0(Box::new(e)))?,
        ),
        storage::Chunk::Bundle(bundle, _) => {
            let remaining = remaining.reset();
            if storage::Chunk::peek_type(remaining)
                .is_ok_and(|t| t == storage::ChunkType::Signatures)
            {
                return Err(Error::SignaturesAfterBundle);
            }
            let signatures = bundle.is_signed().then(|| bundle.signature_entries());
            let group = LoadedGroup::from_bundle(&bundle, signatures)?;
            return Ok((remaining, LoadedGroup { wire, ..group }));
        }
    };
    let remaining = remaining.reset();
    let (remaining, signatures) = match storage::Chunk::peek_type(remaining) {
        Ok(storage::ChunkType::Signatures) => {
            let (rest, chunk) = parse_checked(remaining)?;
            let storage::Chunk::Signatures(signatures) = chunk else {
                unreachable!("peeked a signatures chunk")
            };
            let rest = rest.reset();
            if storage::Chunk::peek_type(rest).is_ok_and(|t| t == storage::ChunkType::Signatures) {
                parse_checked(rest)?;
                return Err(Error::DuplicateSignatures);
            }
            (rest, Some(signatures.into_entries()))
        }
        _ => (remaining, None),
    };
    Ok((
        remaining,
        LoadedGroup {
            body,
            signatures,
            external: Vec::new(),
            wire,
        },
    ))
}

/// Why a signed stream stopped parsing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailureKind {
    /// A signatures chunk was damaged, repeated or had nothing before it.
    Signatures,
    /// Fewer bytes than a chunk's type remained.
    IncompletePrefix,
    UnknownChunkType,
    /// A content chunk was damaged.
    Body,
}

/// Every group in `data` up to the first that fails, and why it failed.
pub(crate) fn parse_groups_signed(data: &[u8]) -> (Vec<LoadedGroup>, Option<(Error, FailureKind)>) {
    let mut data = parse::Input::new(data);
    let mut groups = Vec::new();
    while !data.is_empty() {
        match parse_group(data) {
            Ok((rest, group)) => {
                groups.push(group);
                data = rest.reset();
            }
            Err(e) => {
                let kind = match storage::Chunk::peek_type(data) {
                    Err(storage::chunk::error::Header::Incomplete) => FailureKind::IncompletePrefix,
                    Err(storage::chunk::error::Header::UnknownChunkType(_)) => {
                        FailureKind::UnknownChunkType
                    }
                    Ok(storage::ChunkType::Signatures) => FailureKind::Signatures,
                    _ if matches!(
                        e,
                        Error::DuplicateSignatures
                            | Error::OrphanSignatures
                            | Error::SignaturesAfterBundle
                            | Error::InvalidSignatures(_)
                    ) =>
                    {
                        FailureKind::Signatures
                    }
                    // the content parsed, so its trailing signatures failed
                    Ok(_) if parse_checked(data).is_ok() => FailureKind::Signatures,
                    _ => FailureKind::Body,
                };
                return (groups, Some((e, kind)));
            }
        }
    }
    (groups, None)
}

/// Parses every group in `data`. With `allow_partial`, a group that fails
/// ends the parse, keeping the groups before it, unless it is the first.
pub(crate) fn parse_groups(data: &[u8], allow_partial: bool) -> Result<Vec<LoadedGroup>, Error> {
    let mut data = parse::Input::new(data);
    let mut groups = Vec::new();
    while !data.is_empty() {
        match parse_group(data) {
            Ok((rest, group)) => {
                groups.push(group);
                data = rest.reset();
            }
            Err(e) if groups.is_empty() || !allow_partial => return Err(e),
            Err(e) => {
                tracing::warn!(err=?e, "partial load");
                break;
            }
        }
    }
    Ok(groups)
}

/// Bundles are kept whole: expanding them into changes needs dep hashes
/// a hashless document may not have.
pub(crate) enum LoadedChunk {
    Change(Box<Change>),
    Bundle(Box<crate::storage::Bundle>),
}

pub(crate) enum LoadedChanges<'a> {
    /// All the data was succesfully loaded into a list of changes
    Complete(Vec<LoadedChunk>),
    /// We only managed to load _some_ changes.
    Partial {
        /// The succesfully loaded changes
        loaded: Vec<LoadedChunk>,
        /// The data which we were unable to parse
        #[allow(dead_code)]
        remaining: parse::Input<'a>,
        /// The error encountered whilst trying to parse `remaining`
        error: Error,
    },
}

/// Every chunk of a load, grouped so that the order they arrived in does
/// not matter.
#[derive(Debug)]
pub struct LoadData<'a> {
    /// The largest document, which reconstructs whole.
    pub(crate) doc: Option<Document<'a>>,
    /// Applied as changes unless `doc` already holds them, which is only
    /// known once it has reconstructed.
    pub(crate) other_docs: Vec<Document<'a>>,
    pub(crate) changes: Vec<Change>,
    /// Boxed: moving them by value costs a per-change load 7%.
    #[allow(clippy::vec_box)]
    pub(crate) bundles: Vec<Box<Bundle>>,
}

impl<'a> LoadData<'a> {
    /// Parses every chunk in `data`. With `allow_partial`, a chunk that
    /// fails ends the parse, keeping the chunks before it, unless it is
    /// the first or signed: signed content is a mode mismatch, not a
    /// damaged tail, so nothing around it is kept.
    pub(crate) fn parse(data: &'a [u8], allow_partial: bool) -> Result<Self, Error> {
        let mut data = parse::Input::new(data);
        let mut docs = vec![];
        let mut changes = vec![];
        let mut bundles = vec![];
        let mut first = true;
        while !data.is_empty() {
            match parse_chunk(data, &mut docs, &mut changes, &mut bundles) {
                Ok(rest) => data = rest.reset(),
                Err(e) if first || !allow_partial || matches!(e, Error::SignedContent) => {
                    return Err(e)
                }
                Err(e) => {
                    tracing::warn!(err=?e, "partial load");
                    break;
                }
            }
            first = false;
        }
        docs.sort_by_key(|d: &Document<'_>| Reverse(d.byte_len()));
        let mut docs = docs.into_iter();
        Ok(LoadData {
            doc: docs.next(),
            other_docs: docs.collect(),
            changes,
            bundles,
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.doc.is_none() && self.changes.is_empty() && self.bundles.is_empty()
    }
}

#[allow(clippy::vec_box)]
fn parse_chunk<'a>(
    data: parse::Input<'a>,
    docs: &mut Vec<Document<'a>>,
    changes: &mut Vec<Change>,
    bundles: &mut Vec<Box<Bundle>>,
) -> Result<parse::Input<'a>, Error> {
    let (remaining, chunk) = parse_unsigned(data)?;
    match chunk {
        storage::Chunk::Document(d) => docs.push(d),
        storage::Chunk::Change(change) => changes.push(
            Change::new_from_unverified(change.into_owned(), None)
                .map_err(|e| Error::InvalidChangeColumns(Box::new(e)))?,
        ),
        storage::Chunk::CompressedChange(change, compressed) => changes.push(
            Change::new_from_unverified(change.into_owned(), Some(compressed.into_owned()))
                .map_err(|e| Error::InvalidChangeColumns(Box::new(e)))?,
        ),
        storage::Chunk::BundleV0(bundle) => changes.extend(
            bundle
                .to_changes()
                .map_err(|e| Error::InvalidBundleV0(Box::new(e)))?,
        ),
        storage::Chunk::Bundle(bundle, _) => bundles.push(bundle),
        storage::Chunk::Signatures(_) => unreachable!("parse_unsigned rejects signatures"),
    }
    Ok(remaining)
}

/// Parses the chunk `data` opens with, for a load without signing, failing
/// as [`reject_signatures`] does when signatures follow it.
fn parse_unsigned(data: parse::Input<'_>) -> Result<(parse::Input<'_>, storage::Chunk<'_>), Error> {
    let (remaining, chunk) = parse_checked(data)?;
    match &chunk {
        storage::Chunk::Signatures(_) => return Err(Error::OrphanSignatures),
        storage::Chunk::Bundle(bundle, _) if bundle.is_signed() => {
            return Err(Error::SignedContent)
        }
        _ => {}
    }
    reject_signatures(remaining)?;
    Ok((remaining, chunk))
}

/// A signed whole-document bundle `data` opens with, its signatures, and
/// its length; `None` when `data` opens any other way.
pub(crate) fn parse_signed_document_bundle(
    data: &[u8],
) -> Option<(storage::Bundle, HashEntries, usize)> {
    let input = parse::Input::new(data);
    let Ok((rest, storage::Chunk::Bundle(bundle, _))) = parse_checked(input) else {
        return None;
    };
    if !bundle.deps().is_empty() || !bundle.boundary.is_empty() || !bundle.is_signed() {
        return None;
    }
    let signatures = bundle.signature_entries();
    Some((*bundle, signatures, data.len() - rest.bytes().len()))
}

fn parse_checked(data: parse::Input<'_>) -> Result<(parse::Input<'_>, storage::Chunk<'_>), Error> {
    let (remaining, chunk) =
        storage::Chunk::parse(data).map_err(|e| match storage::Chunk::peek_type(data) {
            Err(storage::chunk::error::Header::UnknownChunkType(tag)) => {
                Error::UnknownChunkType(tag)
            }
            _ => match e {
                // damage to the whole chunk says nothing about its proof
                parse::ParseError::Error(e @ storage::chunk::error::Chunk::BundleSignatures(_))
                    if storage::Header::parse::<storage::chunk::error::Header>(data)
                        .is_ok_and(|(_, header)| header.checksum_valid()) =>
                {
                    Error::InvalidSignatures(Box::new(e))
                }
                e => Error::Parse(Box::new(e)),
            },
        })?;
    if !chunk.checksum_valid() {
        return Err(Error::BadChecksum);
    }
    Ok((remaining, chunk))
}

/// Fails when `after`, the data after a content chunk, opens with a
/// signatures chunk: that content is signed, and a load without signing
/// must not strip its proof. A chunk whose first nine bytes say it is
/// signatures counts however damaged the rest, and the damage is the error.
fn reject_signatures(after: parse::Input<'_>) -> Result<(), Error> {
    let opens_with_signatures =
        |i| storage::Chunk::peek_type(i).is_ok_and(|t| t == storage::ChunkType::Signatures);
    if !opens_with_signatures(after) {
        return Ok(());
    }
    let (rest, _) = parse_checked(after.reset())?;
    let rest = rest.reset();
    if opens_with_signatures(rest) {
        parse_checked(rest)?;
        return Err(Error::DuplicateSignatures);
    }
    Err(Error::SignedContent)
}

/// Attempt to Load all the chunks in `data`.
///
/// # Partial Loads
///
/// Automerge documents are encoded as one or more concatenated chunks. Each chunk containing one
/// or more changes. This means it is possible to partially load corrupted data if the first `n`
/// chunks are valid. This function returns a `LoadedChanges` which you can examine to determine if
/// this is the case.
#[instrument(skip(data))]
pub(crate) fn load_changes<'a, H: crate::hash_retention::HashRetention>(
    mut data: parse::Input<'a>,
    text_encoding: TextEncoding,
    current: &ChangeGraph<H>,
    verification: VerificationMode,
) -> LoadedChanges<'a> {
    let mut changes: Vec<LoadedChunk> = Vec::new();
    while !data.is_empty() {
        let remaining =
            match load_next_change(data, &mut changes, text_encoding, current, verification) {
                Ok(d) => d,
                Err(e) => {
                    return LoadedChanges::Partial {
                        loaded: changes,
                        remaining: data,
                        error: e,
                    };
                }
            };
        data = remaining.reset();
    }
    LoadedChanges::Complete(changes)
}

fn load_next_change<'a, H: crate::hash_retention::HashRetention>(
    data: parse::Input<'a>,
    changes: &mut Vec<LoadedChunk>,
    text_encoding: TextEncoding,
    current: &ChangeGraph<H>,
    verification: VerificationMode,
) -> Result<parse::Input<'a>, Error> {
    // A bundle the document already holds is skipped before its columns are
    // parsed, which is most of the cost of reading one. An unknown answer
    // parses; the apply path deduplicates.
    if let Some(remaining) =
        storage::Chunk::skip_known_bundle(data, |h| current.has_change(h).unwrap_or(false))
    {
        reject_signatures(remaining)?;
        tracing::trace!("skipping bundle chunk already in the document");
        return Ok(remaining);
    }
    let (remaining, chunk) = parse_unsigned(data)?;
    match chunk {
        storage::Chunk::Document(d) => {
            tracing::trace!("loading document chunk");
            // an unknown answer reconstructs; the apply path deduplicates
            if !d
                .heads()
                .iter()
                .all(|h| current.has_change(h).unwrap_or(false))
            {
                let new_changes = match d.reconstruct_changes(text_encoding) {
                    Ok(c) => c,
                    Err(ReconstructError::InvalidMarkOrderChanges {
                        changes,
                        error_message: _,
                    }) if verification == VerificationMode::DontCheck => changes,
                    Err(e) => return Err(Error::InflateDocument(Box::new(e))),
                };
                changes.extend(
                    new_changes
                        .into_iter()
                        .map(|c| LoadedChunk::Change(Box::new(c))),
                );
            }
        }
        storage::Chunk::Change(change) => {
            tracing::trace!("loading change chunk");
            let change = Change::new_from_unverified(change.into_owned(), None)
                .map_err(|e| Error::InvalidChangeColumns(Box::new(e)))?;
            #[cfg(feature = "slow_path_assertions")]
            {
                let loaded_ops = change.iter_ops().collect::<Vec<_>>();
                tracing::trace!(actor=?change.actor_id(), num_ops=change.len(), ops=?loaded_ops, "loaded change");
            }
            #[cfg(not(feature = "slow_path_assertions"))]
            tracing::trace!(actor=?change.actor_id(), num_ops=change.len(), "loaded change");
            changes.push(LoadedChunk::Change(Box::new(change)));
        }
        storage::Chunk::BundleV0(bundle) => {
            tracing::trace!("loading a BundleV0 chunk");
            let bundle_changes = bundle
                .to_changes()
                .map_err(|e| Error::InvalidBundleV0(Box::new(e)))?;
            changes.extend(
                bundle_changes
                    .into_iter()
                    .map(|c| LoadedChunk::Change(Box::new(c))),
            );
        }
        storage::Chunk::Bundle(bundle, _) => {
            tracing::trace!("loading bundle columns chunk");
            changes.push(LoadedChunk::Bundle(bundle));
        }
        storage::Chunk::CompressedChange(change, compressed) => {
            tracing::trace!("loading compressed change chunk");
            let change =
                Change::new_from_unverified(change.into_owned(), Some(compressed.into_owned()))
                    .map_err(|e| Error::InvalidChangeColumns(Box::new(e)))?;
            changes.push(LoadedChunk::Change(Box::new(change)));
        }
        storage::Chunk::Signatures(_) => unreachable!("parse_unsigned rejects signatures"),
    };
    Ok(remaining)
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::Error;
    use crate::storage::signatures::{HashEntries, SignaturesChunk};
    use crate::transaction::Transactable;
    use crate::{
        AutoCommit, AutomergeError, ChangeHash, LoadOptions, OnPartialLoad, Signature,
        SignatureBytes, SignatureTag, ROOT,
    };

    fn signatures() -> Vec<u8> {
        let signature = Signature::new(
            SignatureTag::new(200),
            SignatureBytes::new(vec![1, 2, 3]).unwrap(),
        );
        let entries = HashEntries::canonicalize([(ChangeHash([1; 32]), signature)]).unwrap();
        SignaturesChunk::encode(entries).bytes().to_vec()
    }

    fn two_changes() -> (Vec<u8>, Vec<u8>) {
        let mut doc = AutoCommit::new();
        doc.put(ROOT, "n", 1).unwrap();
        let first = doc.get_last_local_change().unwrap().raw_bytes().to_vec();
        doc.put(ROOT, "n", 2).unwrap();
        let second = doc.get_last_local_change().unwrap().raw_bytes().to_vec();
        (first, second)
    }

    fn load_error(result: Result<impl Sized, AutomergeError>) -> Error {
        match result {
            Err(AutomergeError::Load(e)) => e,
            Err(e) => panic!("expected a load error, got {e}"),
            Ok(_) => panic!("expected a load error"),
        }
    }

    #[test]
    fn a_signed_document_does_not_load() {
        let mut doc = AutoCommit::new();
        doc.put(ROOT, "n", 1).unwrap();
        let data = [doc.save(), signatures()].concat();
        for partial in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
            let options = LoadOptions::new().on_partial_load(partial);
            let e = load_error(AutoCommit::load_with_options(&data, options));
            assert!(matches!(e, Error::SignedContent), "{e}");
        }
        let e = load_error(crate::next::AutoCommit::load(&data));
        assert!(matches!(e, Error::SignedContent), "{e}");
    }

    #[test]
    fn a_partial_load_keeps_nothing_around_a_signed_group() {
        let (first, second) = two_changes();
        let data = [first, second, signatures()].concat();
        for partial in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
            let options = LoadOptions::new().on_partial_load(partial);
            let e = load_error(AutoCommit::load_with_options(&data, options));
            assert!(matches!(e, Error::SignedContent), "{e}");
        }
    }

    #[test]
    fn signatures_without_content_are_orphans() {
        let (first, _) = two_changes();
        for partial in [OnPartialLoad::Error, OnPartialLoad::Ignore] {
            for data in [signatures(), [signatures(), first.clone()].concat()] {
                let options = LoadOptions::new().on_partial_load(partial);
                let e = load_error(AutoCommit::load_with_options(&data, options));
                assert!(matches!(e, Error::OrphanSignatures), "{e}");
            }
        }
    }

    /// `signatures()` with its last byte cut off, and with a corrupt checksum.
    fn damaged_signatures() -> [Vec<u8>; 2] {
        let whole = signatures();
        let mut corrupt = whole.clone();
        corrupt[4] ^= 1;
        [whole[..whole.len() - 1].to_vec(), corrupt]
    }

    #[test]
    fn a_second_signatures_chunk_is_a_duplicate() {
        let (first, second) = two_changes();
        let data = [first.clone(), signatures(), signatures()].concat();
        let e = load_error(AutoCommit::load(&data));
        assert!(matches!(e, Error::DuplicateSignatures), "{e}");

        // a damaged group is not signed content, so the unsigned prefix is kept
        let data = [first.clone(), second, signatures(), signatures()].concat();
        let options = LoadOptions::new().on_partial_load(OnPartialLoad::Ignore);
        let mut doc = AutoCommit::load_with_options(&data, options).unwrap();
        assert_eq!(
            doc.get_heads(),
            AutoCommit::load(&first).unwrap().get_heads()
        );
    }

    #[test]
    fn damaged_signatures_drop_the_content_they_follow() {
        let (first, second) = two_changes();
        for damaged in damaged_signatures() {
            let data = [first.clone(), second.clone(), damaged.clone()].concat();
            let e = load_error(AutoCommit::load(&data));
            assert!(matches!(e, Error::Parse(_) | Error::BadChecksum), "{e}");
            let options = LoadOptions::new().on_partial_load(OnPartialLoad::Ignore);
            let mut doc = AutoCommit::load_with_options(&data, options).unwrap();
            assert_eq!(
                doc.get_heads(),
                AutoCommit::load(&first).unwrap().get_heads()
            );

            let mut doc = AutoCommit::load(&first).unwrap();
            let heads = doc.get_heads();
            let data = [second.clone(), damaged].concat();
            assert_eq!(doc.load_incremental(&data).unwrap(), 0);
            assert_eq!(doc.get_heads(), heads);
        }
    }

    #[test]
    fn an_unknown_chunk_type_is_named() {
        let (first, _) = two_changes();
        let mut unknown = signatures();
        unknown[8] = 200;
        let data = [first, unknown].concat();
        let e = load_error(AutoCommit::load(&data));
        assert!(matches!(e, Error::UnknownChunkType(200)), "{e}");
    }

    #[test]
    fn rescue_refuses_signed_data() {
        let mut doc = AutoCommit::new();
        doc.put(ROOT, "n", 1).unwrap();
        let data = [doc.save(), signatures()].concat();
        assert!(matches!(
            crate::Automerge::rescue(&data),
            Err(AutomergeError::Signing(
                crate::signature::error::AttestationError::RescueNotSupported
            ))
        ));
    }

    #[test]
    fn load_incremental_applies_nothing_of_a_signed_delivery() {
        let (first, second) = two_changes();
        let mut doc = AutoCommit::load(&first).unwrap();
        let heads = doc.get_heads();
        let e = load_error(doc.load_incremental(&[second.clone(), signatures()].concat()));
        assert!(matches!(e, Error::SignedContent), "{e}");
        assert_eq!(doc.get_heads(), heads);

        let mut empty = AutoCommit::new();
        let e = load_error(empty.load_incremental(&[first, second, signatures()].concat()));
        assert!(matches!(e, Error::SignedContent), "{e}");
        assert!(empty.get_heads().is_empty());
    }

    #[test]
    fn a_known_bundle_is_not_skipped_past_its_signatures() {
        use crate::next::transaction::Transactable;

        let mut source = crate::next::AutoCommit::new();
        source.put(ROOT, "n", 1).unwrap();
        let save = source.save();
        let mut doc = crate::next::AutoCommit::load(&save).unwrap();
        let e = load_error(doc.load_incremental(&[save, signatures()].concat()));
        assert!(matches!(e, Error::SignedContent), "{e}");
    }
}
