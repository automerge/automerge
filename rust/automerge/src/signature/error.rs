//! Structural errors for change signatures and signing messages.

/// A signature length exceeding the maximum of 1024 bytes.
#[derive(Debug, thiserror::Error)]
pub enum SignatureBytes {
    #[error("the signature size, '{actual}' bytes, exceeds the maximum")]
    ExceededSize {
        /// Length of the rejected signature bytes.
        actual: u64,
    },
}

/// A malformed domain-separated signing message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SigningMessage {
    #[error("signing message does not begin with the automerge-change-signature-v1 domain prefix")]
    InvalidPrefix,
    #[error("signing message hash suffix must be 32 bytes, found {actual}")]
    InvalidHashLength { actual: usize },
}

/// Failure to handle signed history outside signing mode.
#[derive(Debug, thiserror::Error)]
pub enum SigningError {
    #[error("rescue cannot evaluate signed data; load it in signing mode instead")]
    RescueNotSupported,
}
