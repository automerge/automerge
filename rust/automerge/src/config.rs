//! Options for creating a document, independent of loading policy.

use crate::{Author, TextEncoding};

/// Configure a new document before passing it to `from_config`.
///
/// The default has no local author and the platform's text encoding. The
/// author is fixed for the document's lifetime: to write as someone else,
/// fork with another author.
#[derive(Clone, Debug)]
pub struct Config {
    pub(crate) text_encoding: TextEncoding,
    pub(crate) author: Option<Author<'static>>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            text_encoding: TextEncoding::platform_default(),
            author: None,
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

    /// Select the document's local author, or none.
    pub fn author(self, author: Option<Author<'static>>) -> Self {
        Self { author, ..self }
    }
}
