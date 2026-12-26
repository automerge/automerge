//! Loading a type-5 bundle without checking it against its hashes.

use std::collections::HashMap;

use super::{Automerge, DocumentAuthor, LoadOptions, StringMigration};
use crate::automerge::attestation::AttestationState;
use crate::hash_retention::Retained;
use crate::storage::load::{ChunkGroupReader, MarkOrderValidation};
use crate::storage::{parse, BundleNext, ChunkType};
use crate::AutomergeError;

impl Automerge<Retained> {
    /// `data` is checked in full unless it starts with a whole history in a
    /// bundle that names every hash the document and `options` need.
    pub(crate) fn load_trusted(data: &[u8], options: LoadOptions) -> Result<Self, AutomergeError> {
        match Self::load_unchecked(data, &options)? {
            Some(document) => Ok(document),
            None => Ok(crate::Automerge::load_with_options(data, options)?.into_next()?),
        }
    }

    fn load_unchecked(data: &[u8], options: &LoadOptions) -> Result<Option<Self>, AutomergeError> {
        if !options.allow_trust() {
            return Ok(None);
        }
        let Some((bundle, reader)) = leading_history(data) else {
            return Ok(None);
        };
        let Some(mut document) = bundle.open_unchecked(options.text_encoding)? else {
            return Ok(None);
        };
        document.load_rest(
            reader,
            Vec::new(),
            options.on_partial_load,
            MarkOrderValidation::Validate,
        )?;
        // Finding a change by a hash that isn't kept rebuilds the history,
        // which costs more than the checked load.
        let mut boundaries = options.write_frontier.values().flatten();
        if !boundaries.all(|hash| document.has_change(hash)) {
            return Ok(None);
        }
        let author = match &options.author {
            DocumentAuthor::Set(author) => Some(author.clone()),
            _ => None,
        };
        document.attestation = AttestationState::Unattested { author };
        if !options.write_frontier.is_empty() {
            let write_frontier = options
                .write_frontier
                .iter()
                .map(|(author, hashes)| {
                    Ok((author.clone(), document.hashes_to_change_ids(hashes)?))
                })
                .collect::<Result<HashMap<_, _>, AutomergeError>>()?;
            document.set_write_frontier(write_frontier);
        }
        Ok(Some(document))
    }
}

impl LoadOptions {
    fn allow_trust(&self) -> bool {
        !matches!(self.author, DocumentAuthor::Verifier(_))
            && matches!(self.string_migration, StringMigration::NoMigration)
    }
}

fn leading_history(data: &[u8]) -> Option<(Box<BundleNext>, ChunkGroupReader<'_>)> {
    if ChunkType::peek(data) != Some(ChunkType::BundleNext) {
        return None;
    }
    let mut reader = ChunkGroupReader::new(parse::Input::new(data));
    let bundle = reader.next()?.ok()?.into_whole_history()?;
    Some((bundle, reader))
}
