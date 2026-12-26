use crate::AutomergeError;

/// Why a method that consumes a document failed, with the document.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct ConsumeError<D: std::fmt::Debug> {
    document: Box<D>,
    #[source]
    error: Box<AutomergeError>,
}

impl<D: std::fmt::Debug> ConsumeError<D> {
    pub(crate) fn new(document: D, error: AutomergeError) -> Self {
        Self {
            document: Box::new(document),
            error: Box::new(error),
        }
    }

    pub(crate) fn map<E: std::fmt::Debug>(self, f: impl FnOnce(D) -> E) -> ConsumeError<E> {
        ConsumeError::new(f(*self.document), *self.error)
    }

    /// Why the method failed.
    pub fn error(&self) -> &AutomergeError {
        &self.error
    }

    /// The document, as it was before the call.
    pub fn into_document(self) -> D {
        *self.document
    }

    /// [`Self::into_document`] and [`Self::error`].
    pub fn into_parts(self) -> (D, AutomergeError) {
        (*self.document, *self.error)
    }
}

impl<D: std::fmt::Debug> From<ConsumeError<D>> for AutomergeError {
    fn from(error: ConsumeError<D>) -> Self {
        *error.error
    }
}
