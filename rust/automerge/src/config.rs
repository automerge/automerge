//! Options for creating a document, independent of loading policy.

#[cfg(test)]
mod tests;

use crate::error::AttestationAuthorErrorInner;
use crate::signature::ed25519::VerifyingAuthor;
use crate::{ActorId, AttestationAuthorError, Author, TextEncoding};

/// Construction-time local identity and attestation intent.
#[derive(Clone, Debug, Default)]
pub(crate) enum DocumentAuthor<'a> {
    #[default]
    Unset,
    Set(Author<'a>),
    Verifier(VerifyingAuthor<'a>),
}

impl<'a> From<Option<Author<'a>>> for DocumentAuthor<'a> {
    fn from(author: Option<Author<'a>>) -> Self {
        match author {
            Some(author) => Self::Set(author),
            None => Self::Unset,
        }
    }
}

pub(crate) fn verifying_author(
    author: Author<'_>,
) -> Result<VerifyingAuthor<'_>, AttestationAuthorError> {
    VerifyingAuthor::new(author)
        .map_err(|error| AttestationAuthorError(AttestationAuthorErrorInner::InvalidKey(error)))
}

impl<'a> DocumentAuthor<'a> {
    pub(crate) fn attested(author: Author<'a>) -> Result<Self, AttestationAuthorError> {
        verifying_author(author).map(Self::Verifier)
    }

    pub(crate) fn author(&self) -> Option<&Author<'a>> {
        match self {
            Self::Unset => None,
            Self::Set(author) => Some(author),
            Self::Verifier(verifier) => Some(verifier.author()),
        }
    }

    pub(crate) fn is_attested(&self) -> bool {
        matches!(self, Self::Verifier(_))
    }
}

/// Configure a new document before passing it to `from_config`.
///
/// The default is unattested, with no local author and the platform's text
/// encoding. [`Self::author`] chooses an ordinary unattested author;
/// [`Self::attested`] prepares a usable Ed25519 public key and selects
/// an attested document. Either replaces the previous identity choice. No
/// private attested key is retained. The author is fixed for the document's
/// lifetime: to write as someone else, fork with another author.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) text_encoding: TextEncoding,
    pub(crate) author: DocumentAuthor<'static>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            text_encoding: TextEncoding::platform_default(),
            author: DocumentAuthor::Unset,
        }
    }
}

impl Config {
    /// Select how text positions are measured.
    pub fn text_encoding(self, text_encoding: TextEncoding) -> Self {
        Self {
            text_encoding,
            ..self
        }
    }

    /// Select an unattested document with this optional local author.
    ///
    /// Author bytes are arbitrary; key-shaped bytes do not enable attestation.
    pub fn author(self, author: Option<Author<'static>>) -> Self {
        Self {
            author: author.into(),
            ..self
        }
    }

    /// Select an attested document and retain the author's prepared verifier.
    ///
    /// The default document types and [`crate::next::SignedAutomerge`]
    /// support signing; the other [`next`](crate::next) types reject an
    /// attested configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AttestationAuthorError`] for malformed or weak Ed25519 keys.
    pub fn attested(self, author: Author<'static>) -> Result<Self, AttestationAuthorError> {
        Ok(Self {
            author: DocumentAuthor::attested(author)?,
            ..self
        })
    }
}

/// Choices for a full writable fork. Omitted values inherit the local author
/// and generate a fresh actor; explicit `author(None)` chooses anonymous
/// identity.
#[derive(Clone, Debug, Default)]
pub struct ForkOptions {
    pub(crate) author: Option<Option<Author<'static>>>,
    pub(crate) actor: Option<ActorId>,
}

impl ForkOptions {
    /// Replace the fork's local author without rewriting historical bindings.
    pub fn author(self, author: Option<Author<'static>>) -> Self {
        Self {
            author: Some(author),
            ..self
        }
    }

    /// Choose an actor compatible with the fork's local author.
    pub fn actor(self, actor: ActorId) -> Self {
        Self {
            actor: Some(actor),
            ..self
        }
    }
}
