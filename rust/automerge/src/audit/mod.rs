//! The audited document API re-exported from the crate root: every change
//! hash is kept and history is named by hash.

mod autocommit;
mod automerge;
mod read;
mod transactable;
pub mod transaction;
mod wrapper;

#[cfg(test)]
mod view_point_tests;

pub use self::autocommit::AutoCommit;
pub use self::automerge::{Automerge, Fragment, FragmentMeta, LoadOptions, SaveOptions};
pub use read::ReadDoc;
pub use transactable::Transactable;
pub(crate) use wrapper::AuditWrapper;

use crate::hash_retention::Full;
use crate::write_frontier::FrontierHead;
use crate::{ChangeHash, ChangeId, ViewPoint, WriteFrontier};

/// `at` with its changes named by id. Hashes the document does not have are
/// dropped, from the heads and from the write-frontier, where a boundary the
/// document lacks bounds nothing. A write-frontier equal to the document's
/// own reads as the document's, which keeps the indexed paths.
pub(crate) fn id_view_point(
    doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
    at: &ViewPoint,
) -> crate::next::ViewPoint {
    let view = crate::next::ViewPoint::from(known_ids(doc, at.heads()));
    match at.write_frontier() {
        Some(frontier) if *frontier != hash_frontier(doc, doc.frontier_policy()) => {
            let ids = frontier
                .get_write_frontier()
                .iter()
                .map(|(author, hashes)| (author.clone(), known_ids(doc, hashes)))
                .collect::<std::collections::HashMap<_, _>>();
            view.with_write_frontier(ids.into())
        }
        _ => view,
    }
}

/// `frontier` with its boundaries named by hash, including ones `doc` has
/// not received yet.
pub(crate) fn hash_frontier(
    doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
    frontier: &crate::write_frontier::WriteFrontier,
) -> WriteFrontier {
    frontier
        .iter()
        .map(|(author, heads)| {
            let hashes = heads
                .iter()
                .filter_map(|boundary| match boundary {
                    FrontierHead::Hash(hash) => Some(*hash),
                    FrontierHead::Id(id) => doc.change_id_to_hash(id).ok().flatten(),
                })
                .collect();
            (author.clone(), hashes)
        })
        .collect::<std::collections::HashMap<_, Vec<ChangeHash>>>()
        .into()
}

/// Drops unknown hashes: audited reads use the subset of `heads` the document knows.
pub(crate) fn known_ids(
    doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
    heads: &[ChangeHash],
) -> Vec<ChangeId> {
    heads
        .iter()
        .filter_map(|h| doc.hash_to_change_id(h).ok().flatten())
        .collect()
}

pub(crate) fn strict_ids(
    doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
    heads: &[ChangeHash],
) -> ::std::result::Result<Vec<ChangeId>, crate::AutomergeError> {
    heads
        .iter()
        .map(|h| {
            doc.hash_to_change_id(h)
                .ok()
                .flatten()
                .ok_or(crate::AutomergeError::InvalidHash(*h))
        })
        .collect()
}

pub(crate) fn hashes_of(
    doc: &crate::automerge::Automerge<Full, crate::signing::Runtime>,
    ids: &[ChangeId],
) -> Vec<ChangeHash> {
    ids.iter()
        .map(|id| doc.hash_of_id(id).expect("ids come from the same document"))
        .collect()
}
