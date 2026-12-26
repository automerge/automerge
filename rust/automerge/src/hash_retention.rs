use crate::change_graph::NodeIdx;
use crate::ChangeHash;

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::Full {}
}

/// Which change hashes a document keeps.
// Large functions generic over this are `#[inline(never)]`: rustc then links
// this crate's copy into dependent crates instead of compiling another, which
// would add over 10% to the wasm.
//
// The methods name private types, which never leak: the trait is sealed and
// they are hidden.
#[allow(private_interfaces)]
pub trait HashRetention:
    sealed::Sealed + std::fmt::Debug + Clone + Default + Send + Sync + 'static
{
    /// `None` if the hash was not kept.
    #[doc(hidden)]
    fn get(&self, node: NodeIdx) -> Option<ChangeHash>;

    #[doc(hidden)]
    fn push(&mut self, hash: ChangeHash);
}

/// Every change hash is kept.
#[derive(Debug, Clone, Default)]
pub struct Full(pub(crate) Vec<ChangeHash>);

#[allow(private_interfaces)]
impl HashRetention for Full {
    fn get(&self, node: NodeIdx) -> Option<ChangeHash> {
        self.0.get(node.0 as usize).copied()
    }

    fn push(&mut self, hash: ChangeHash) {
        self.0.push(hash);
    }
}
