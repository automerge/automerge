use crate::op_set2::ReadOpError;
use crate::storage::signatures::{parse_signature, HashEntries};
use crate::storage::{parse, Header};
use crate::types::{ActorId, ChangeHash};

mod changes;
mod hint;
mod ops;
mod read;
#[cfg(test)]
mod row_tests;
mod rows;
#[cfg(test)]
mod tests;
mod walk;
mod wire;
mod write;

pub(crate) use changes::ChangeWriter;
pub(crate) use ops::{OpWriter, UsedActors};
#[cfg(test)]
pub(crate) use read::reopen_unchecked;
pub(crate) use write::{encode_each, encode_history, hashes_to_name};

const HASH: usize = 32;

/// A type-5 chunk: a set of changes in columnar form, for documents that do
/// not keep every change's hash.
///
/// The layout after the chunk header is:
///
/// ```text
/// actors      uleb count, then length-prefixed actor ids, ascending
/// hashes      uleb count, a delta column of member indexes, then that many
///             32-byte hashes: the signed ones first, each part ascending
/// changes     uleb rows, uleb (byte length << 1 | deflated), then the change
///             metadata columns in a fixed order, with no specs or lengths
/// ops         the same for the op columns
/// external    optional: uleb count; then, if not 0, uleb count and
///             length-prefixed ids of actors missing from the table, a uleb
///             column of actor indexes, a delta column of seqs, and the
///             hashes: the members' deps first, then others that documents
///             without every hash need and this one does not
/// signatures  optional, to the end: scheme tag byte, uleb length, bytes;
///             signature i covers the i-th hash
/// ```
#[derive(Clone, Debug)]
pub(crate) struct BundleNext {
    checksum_valid: bool,
    actors: Vec<ActorId>,
    /// `(member index, hash)`, the signed ones first.
    named: Vec<(usize, ChangeHash)>,
    changes: read::ChangeColumns,
    ops: read::OpColumns,
    deps: Vec<ChangeHash>,
    signatures: Option<HashEntries>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ParseError {
    #[error("{0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Leb128(#[from] parse::leb128::Error),
    #[error("not enough data")]
    Incomplete,
    #[error(transparent)]
    Column(#[from] hexane::PackError),
    #[error(transparent)]
    ReadOp(#[from] ReadOpError),
    #[error("unable to inflate: {0}")]
    Inflate(#[from] std::io::Error),
    #[error("bad signature: {0}")]
    Signature(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error("unable to rebuild the changes: {0}")]
    Rebuild(Box<dyn std::error::Error + Send + Sync + 'static>),
    #[error(transparent)]
    UnsortedActors(#[from] crate::actor::UnsortedActors),
}

impl ParseError {
    pub(crate) fn is_in_signatures(&self) -> bool {
        matches!(self, Self::Signature(_))
    }
}

impl BundleNext {
    pub(crate) fn parse_following_header(
        input: parse::Input<'_>,
        header: Header,
    ) -> Result<Self, ParseError> {
        let mut c = Cursor(input.unconsumed_bytes());
        let actors = c.actors()?;
        if actors.windows(2).any(|w| w[0] >= w[1]) {
            return Err(ParseError::Invalid("actors are not ascending"));
        }
        let named = c.named()?;
        let (rows, wire) = c.section()?;
        let changes = read::ChangeColumns::load(rows, &wire, actors.len())?;
        let (rows, wire) = c.section()?;
        let ops = read::OpColumns::load(rows, &wire, actors.len())?;
        let mut deps = match c.0.is_empty() {
            true => Vec::new(),
            false => {
                let external = c.external(&actors)?;
                if external.is_empty() && c.0.is_empty() {
                    return Err(ParseError::Invalid("an empty external section"));
                }
                external
            }
        };
        let mut signatures = Vec::new();
        while !c.0.is_empty() {
            let (rest, signature) =
                parse_signature(parse::Input::new(c.0)).map_err(|e| match e {
                    parse::ParseError::Error(e) => ParseError::Signature(Box::new(e)),
                    parse::ParseError::Incomplete(_) => {
                        ParseError::Signature("not enough data".into())
                    }
                })?;
            c.0 = rest.unconsumed_bytes();
            signatures.push(signature);
        }

        let (num_deps, is_head) = changes.deps_and_heads(named.len())?;
        if num_deps > deps.len() {
            return Err(ParseError::Invalid("dep index out of range"));
        }
        deps.truncate(num_deps);
        check_named(&named, signatures.len(), is_head)?;
        let signatures = (!signatures.is_empty())
            .then(|| HashEntries::canonicalize(named.iter().map(|(_, h)| *h).zip(signatures)))
            .transpose()
            .map_err(|e| ParseError::Signature(Box::new(e)))?;
        Ok(BundleNext {
            checksum_valid: header.checksum_valid(),
            actors,
            named,
            changes,
            ops,
            deps,
            signatures,
        })
    }

    /// Whether the bundle whose content is `data` depends on nothing outside
    /// it. False if `data` is damaged.
    pub(crate) fn lists_no_deps(data: &[u8]) -> bool {
        let mut c = Cursor(data);
        let mut skip_members = || {
            c.actors()?;
            c.named()?;
            c.skip_section()?;
            c.skip_section()?;
            Ok::<_, ParseError>(c.0.is_empty())
        };
        skip_members().unwrap_or(false)
    }

    pub(crate) fn checksum_valid(&self) -> bool {
        self.checksum_valid
    }

    /// The hashes the members depend on but the bundle does not carry.
    pub(crate) fn deps(&self) -> &[ChangeHash] {
        &self.deps
    }

    /// The hashes the bundle names, which include those of all its heads.
    pub(crate) fn named_hashes(&self) -> impl Iterator<Item = ChangeHash> + '_ {
        self.named.iter().map(|(_, h)| *h)
    }

    /// Whether the members depend on nothing outside the bundle.
    pub(crate) fn is_closed(&self) -> bool {
        self.deps.is_empty()
    }

    pub(crate) fn take_signatures(&mut self) -> Option<HashEntries> {
        self.signatures.take()
    }
}

fn check_named(
    named: &[(usize, ChangeHash)],
    num_signed: usize,
    mut unnamed_heads: Vec<bool>,
) -> Result<(), ParseError> {
    if num_signed > named.len() {
        return Err(ParseError::Signature("more signatures than hashes".into()));
    }
    let (signed, unsigned) = named.split_at(num_signed);
    for part in [signed, unsigned] {
        if part.windows(2).any(|w| w[0].0 >= w[1].0) {
            return Err(ParseError::Invalid("named hashes are not ascending"));
        }
    }
    let mut seen = vec![false; unnamed_heads.len()];
    for (i, _) in named {
        match seen.get_mut(*i) {
            None => return Err(ParseError::Invalid("named hash index out of range")),
            Some(true) => return Err(ParseError::Invalid("a member is named twice")),
            Some(seen) => *seen = true,
        }
        unnamed_heads[*i] = false;
    }
    if unnamed_heads.is_empty() || unnamed_heads.contains(&true) {
        return Err(ParseError::Invalid("the heads are not all named"));
    }
    Ok(())
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn uleb(&mut self) -> Result<u64, ParseError> {
        let (rest, value) = parse::leb128_u64::<parse::leb128::Error>(parse::Input::new(self.0))
            .map_err(|e| match e {
                parse::ParseError::Error(e) => ParseError::Leb128(e),
                parse::ParseError::Incomplete(_) => ParseError::Incomplete,
            })?;
        self.0 = rest.unconsumed_bytes();
        Ok(value)
    }

    fn take(&mut self, n: u64) -> Result<&'a [u8], ParseError> {
        let n = usize::try_from(n).ok().filter(|n| *n <= self.0.len());
        let (head, rest) = self.0.split_at(n.ok_or(ParseError::Incomplete)?);
        self.0 = rest;
        Ok(head)
    }

    /// A count of at most what the remaining input could hold.
    fn count(&mut self, min_entry_bytes: usize) -> Result<usize, ParseError> {
        usize::try_from(self.uleb()?)
            .ok()
            .filter(|n| n.saturating_mul(min_entry_bytes) <= self.0.len())
            .ok_or(ParseError::Incomplete)
    }

    fn actors(&mut self) -> Result<Vec<ActorId>, ParseError> {
        let n = self.count(1)?;
        (0..n)
            .map(|_| {
                let len = self.uleb()?;
                Ok(ActorId::from(self.take(len)?))
            })
            .collect()
    }

    fn hashes(&mut self, n: usize) -> Result<Vec<ChangeHash>, ParseError> {
        let bytes = self.take(n.saturating_mul(HASH) as u64)?;
        Ok(bytes
            .chunks_exact(HASH)
            .map(|h| ChangeHash(h.try_into().unwrap()))
            .collect())
    }

    fn named(&mut self) -> Result<Vec<(usize, ChangeHash)>, ParseError> {
        let n = self.count(HASH)?;
        let (indexes, rest) = wire::take_deltas(self.0, n)?;
        self.0 = rest;
        indexes
            .into_iter()
            .zip(self.hashes(n)?)
            .map(|(i, h)| match usize::try_from(i) {
                Ok(i) => Ok((i, h)),
                Err(_) => Err(ParseError::Invalid("named hash index out of range")),
            })
            .collect()
    }

    fn skip_section(&mut self) -> Result<(), ParseError> {
        self.uleb()?;
        let len = self.uleb()?;
        self.take(len >> 1).map(drop)
    }

    fn section(&mut self) -> Result<(usize, std::borrow::Cow<'a, [u8]>), ParseError> {
        let rows = u32::try_from(self.uleb()?)
            .map_err(|_| ParseError::Invalid("more rows than op counters"))?
            as usize;
        let len = self.uleb()?;
        let bytes = self.take(len >> 1)?;
        if len & 1 == 0 {
            return Ok((rows, bytes.into()));
        }
        let mut inflated = Vec::new();
        std::io::Read::read_to_end(
            &mut flate2::bufread::DeflateDecoder::new(bytes),
            &mut inflated,
        )?;
        Ok((rows, inflated.into()))
    }

    /// The external hashes. The change ids that come with them are for
    /// documents that lack hashes, and only checked for form.
    fn external(&mut self, actors: &[ActorId]) -> Result<Vec<ChangeHash>, ParseError> {
        let n = self.count(HASH)?;
        if n == 0 {
            return Ok(Vec::new());
        }
        let missing = self.actors()?;
        let (actor_indexes, rest) = wire::take_uints(self.0, n)?;
        let (seqs, rest) = wire::take_deltas(rest, n)?;
        self.0 = rest;
        let num_actors = (actors.len() + missing.len()) as u64;
        if actor_indexes.iter().any(|a| *a >= num_actors) || seqs.iter().any(|s| *s <= 0) {
            return Err(ParseError::Invalid("bad external change id"));
        }
        self.hashes(n)
    }
}
