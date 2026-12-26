use crate::ChangeHash;

/// The result of a successful, and committed, transaction.
#[derive(Debug)]
pub struct Success<O, N = ChangeHash> {
    /// The result of the transaction.
    pub result: O,
    /// What names the change; `None` if the transaction made no operations.
    pub hash: Option<N>,
}

/// The result of a failed, and rolled back, transaction.
#[derive(Debug)]
pub struct Failure<E> {
    /// The error returned from the transaction.
    pub error: E,
    /// The number of operations cancelled.
    pub cancelled: usize,
}
