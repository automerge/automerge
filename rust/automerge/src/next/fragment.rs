use std::collections::HashMap;
use std::ops::RangeBounds;

use super::{AutoCommit, Automerge, ChangeId};
use crate::change_graph::{FragmentBytes, NodeFragment, NodeIdx};
use crate::storage::bundle_next;
use crate::{AutomergeError, Change, ChangeHash, InvalidFragmentBytes, LoadedGroup};

/// EXPERIMENTAL: a part of a document's history, named by the hash of its
/// last change.
///
/// Documents with the same changes divide them into the same fragments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentMeta {
    pub head: ChangeHash,
    /// How many zero bytes `head` starts with. The more there are, the more
    /// changes a fragment tends to have. At level 0 it has one.
    pub level: usize,
    /// The changes the fragment follows on from, sorted.
    pub boundary: Vec<ChangeHash>,
    /// The members other than `head` which are above level 0, sorted.
    pub checkpoints: Vec<ChangeHash>,
    /// The changes in the fragment, sorted.
    pub members: Vec<ChangeId>,
}

/// EXPERIMENTAL: a [`FragmentMeta`] and its changes, in the form
/// [`Automerge::load_incremental`] takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fragment {
    pub meta: FragmentMeta,
    pub bytes: Vec<u8>,
}

impl Fragment {
    /// EXPERIMENTAL: The fragment's changes, in the form
    /// [`crate::Automerge::apply_changes`] takes.
    ///
    /// # Errors
    ///
    /// If `bytes` cannot be read or do not hold what `meta` says.
    pub fn parse(&self) -> Result<LoadedGroup, InvalidFragmentBytes> {
        let read = FragmentBytes::read(&self.bytes)?;
        let id = |c: &Change| ChangeId::from_doc_seq(c.seq(), c.actor_id().clone(), 0);
        let mut members: Vec<_> = read.changes.iter().map(id).collect();
        members.sort_unstable();
        let mut named = self.meta.members.clone();
        named.sort_unstable();
        if members != named {
            return Err(InvalidFragmentBytes::MembersMismatch);
        }
        crate::Fragment {
            head: self.meta.head,
            level: self.meta.level,
            boundary: self.meta.boundary.clone(),
            checkpoints: self.meta.checkpoints.clone(),
            members: read.changes.iter().map(Change::hash).collect(),
        }
        .check(&read)?;
        Ok(read.into())
    }
}

impl Automerge {
    /// EXPERIMENTAL: The fragments at `levels` that make up this document's
    /// history, oldest first. Listing all of them costs about as much as
    /// saving the document.
    ///
    /// An attested document only has fragments of published changes, whose
    /// bytes include their signatures.
    pub fn fragments<R: RangeBounds<usize>>(&self, levels: R) -> Vec<Fragment> {
        self.encode_fragments(self.list_fragments(None, levels))
    }

    /// [`Self::fragments`] without their bytes.
    pub fn fragments_meta<R: RangeBounds<usize>>(&self, levels: R) -> Vec<FragmentMeta> {
        self.fragment_metas(&self.list_fragments(None, levels))
    }

    /// EXPERIMENTAL: The [`fragments`](Self::fragments) at `levels` whose
    /// last change is not in the history of `heads`. They can have other
    /// changes which are.
    pub fn fragments_since<R: RangeBounds<usize>>(
        &self,
        heads: &[ChangeId],
        levels: R,
    ) -> Result<Vec<Fragment>, AutomergeError> {
        self.check_ids(heads)?;
        Ok(self.encode_fragments(self.list_fragments(Some(heads), levels)))
    }

    /// [`Self::fragments_since`] without their bytes.
    pub fn fragments_since_meta<R: RangeBounds<usize>>(
        &self,
        heads: &[ChangeId],
        levels: R,
    ) -> Result<Vec<FragmentMeta>, AutomergeError> {
        self.check_ids(heads)?;
        Ok(self.fragment_metas(&self.list_fragments(Some(heads), levels)))
    }

    /// EXPERIMENTAL: The fragment whose last change is `head`. `None` if there
    /// is none, or if a larger fragment has replaced it.
    pub fn get_fragment(&self, head: ChangeHash) -> Option<Fragment> {
        self.get_fragments(&[head]).pop()
    }

    /// EXPERIMENTAL: [`Self::get_fragment`] for each of `heads` that has one,
    /// in order. Faster than getting them one at a time.
    pub fn get_fragments(&self, heads: &[ChangeHash]) -> Vec<Fragment> {
        self.encode_fragments(self.fragments_at(heads))
    }

    /// [`Self::get_fragment`] without its bytes.
    pub fn get_fragment_meta(&self, head: ChangeHash) -> Option<FragmentMeta> {
        self.fragment_metas(&self.fragments_at(&[head])).pop()
    }

    /// EXPERIMENTAL: Add the changes in the `bytes` of fragments from another
    /// document, in any order. Changes whose dependencies have not come wait
    /// for them. Adds none of them if any cannot be read.
    ///
    /// Unless this document is attested, the bytes must come from a source
    /// you trust, as for [`Self::load_incremental`].
    pub fn apply_fragments<B: AsRef<[u8]>>(
        &mut self,
        bytes: impl IntoIterator<Item = B>,
    ) -> Result<(), AutomergeError> {
        let mut data = Vec::new();
        for bytes in bytes {
            data.extend_from_slice(bytes.as_ref());
        }
        if self.attestation.is_attested() {
            return self.load_incremental(&data).map(drop);
        }
        self.add_all_or_nothing(&data)
    }

    fn fragments_at(&self, heads: &[ChangeHash]) -> Vec<NodeFragment> {
        let graph = &self.change_graph;
        if self.attestation.is_attested() {
            let listed = self.list_fragments(None, ..);
            let by_head: HashMap<_, _> = listed.iter().map(|f| (graph.hash(f.head), f)).collect();
            let found = heads.iter().filter_map(|head| by_head.get(head));
            return found.map(|f| (*f).clone()).collect();
        }
        let node = |head| graph.node_for_hash(head);
        let nodes = heads.iter().filter_map(node);
        nodes.filter_map(|n| graph.listed_fragment(n)).collect()
    }

    fn list_fragments<R: RangeBounds<usize>>(
        &self,
        since: Option<&[ChangeId]>,
        levels: R,
    ) -> Vec<NodeFragment> {
        let graph = &self.change_graph;
        let known = graph.calculate_clock(self.nodes_named(since.unwrap_or_default()));
        let is_new = |head: NodeIdx| !graph.is_covered(head, &known);
        let mut fragments: Vec<_> = if self.attestation.is_attested() {
            let published = self
                .attestation
                .fragments_since(graph, &self.authors, &[], levels);
            let published = published.iter().map(|f| self.with_nodes(f));
            published.filter(|f| is_new(f.head)).collect()
        } else {
            let bounds = (levels.start_bound().cloned(), levels.end_bound().cloned());
            graph.node_fragments(bounds, is_new).collect()
        };
        fragments.reverse();
        fragments
    }

    /// Only for an attested document, which keeps every hash.
    fn with_nodes(&self, fragment: &crate::Fragment) -> NodeFragment {
        let node = |hash: &ChangeHash| {
            let node = self.change_graph.node_for_hash(hash);
            node.expect("an attested document keeps its hashes")
        };
        NodeFragment {
            head: node(&fragment.head),
            boundary: fragment.boundary.iter().map(node).collect(),
            members: fragment.members.iter().map(node).collect(),
        }
    }

    fn fragment_metas(&self, fragments: &[NodeFragment]) -> Vec<FragmentMeta> {
        let graph = &self.change_graph;
        let sorted = |mut hashes: Vec<ChangeHash>| {
            hashes.sort_unstable();
            hashes
        };
        let describe = |fragment: &NodeFragment| {
            let head = graph.hash(fragment.head);
            let members = fragment.members.iter();
            let checkpoints = members
                .filter(|n| **n != fragment.head)
                .filter_map(|n| graph.index_to_hash(n.0 as usize))
                .filter(|h| h.fragment_level() > 0);
            let boundary = fragment.boundary.iter().map(|n| graph.hash(*n));
            let mut members: Vec<_> = fragment.members.iter().map(|n| self.id_at(*n)).collect();
            members.sort_unstable();
            FragmentMeta {
                head,
                level: head.fragment_level(),
                boundary: sorted(boundary.collect()),
                checkpoints: sorted(checkpoints.collect()),
                members,
            }
        };
        fragments.iter().map(describe).collect()
    }

    fn encode_fragments(&self, fragments: Vec<NodeFragment>) -> Vec<Fragment> {
        let metas = self.fragment_metas(&fragments);
        let bytes = if self.attestation.is_attested() {
            let signed = fragments.iter().map(|f| {
                let fragment = self.change_graph.describe(f);
                self.encode_with_proof(fragment)
                    .expect("a listed fragment has its proof")
            });
            signed.collect()
        } else {
            self.bundle_each(fragments.into_iter().map(|f| f.members))
        };
        metas
            .into_iter()
            .zip(bytes)
            .map(|(meta, bytes)| Fragment { meta, bytes })
            .collect()
    }

    pub(super) fn bundle_each(&self, sets: impl IntoIterator<Item = Vec<NodeIdx>>) -> Vec<Vec<u8>> {
        // The writers of a pass are all in memory at once.
        const PASS: usize = 4096;
        let graph = &self.change_graph;
        let mut sets = sets.into_iter().peekable();
        let mut bundles = Vec::new();
        while sets.peek().is_some() {
            let members: Vec<_> = sets
                .by_ref()
                .take(PASS)
                .map(|mut nodes| {
                    nodes.sort_unstable();
                    graph.members(nodes)
                })
                .collect();
            let freed = members
                .iter()
                .flat_map(|m| bundle_next::hashes_to_name(m))
                .filter(|n| graph.index_to_hash(n.0 as usize).is_none())
                .collect();
            let rebuilt: HashMap<_, _> = self.rebuild_hashes(&freed);
            let hash = |n: NodeIdx| graph.hash_or(n, &rebuilt);
            bundles.extend(bundle_next::encode_each(
                &self.ops, graph, &members, &hash, true,
            ));
        }
        bundles
    }
}

impl AutoCommit {
    /// See [`Automerge::fragments`]. Pending edits are left out.
    pub fn fragments<R: RangeBounds<usize>>(&self, levels: R) -> Vec<Fragment> {
        self.doc.fragments(levels)
    }

    /// See [`Automerge::fragments_meta`]. Pending edits are left out.
    pub fn fragments_meta<R: RangeBounds<usize>>(&self, levels: R) -> Vec<FragmentMeta> {
        self.doc.fragments_meta(levels)
    }

    /// See [`Automerge::fragments_since`]. Commits pending edits first.
    pub fn fragments_since<R: RangeBounds<usize>>(
        &mut self,
        heads: &[ChangeId],
        levels: R,
    ) -> Result<Vec<Fragment>, AutomergeError> {
        self.document().fragments_since(heads, levels)
    }

    /// See [`Automerge::fragments_since_meta`]. Commits pending edits first.
    pub fn fragments_since_meta<R: RangeBounds<usize>>(
        &mut self,
        heads: &[ChangeId],
        levels: R,
    ) -> Result<Vec<FragmentMeta>, AutomergeError> {
        self.document().fragments_since_meta(heads, levels)
    }

    /// See [`Automerge::get_fragment`]. Pending edits are left out.
    pub fn get_fragment(&self, head: ChangeHash) -> Option<Fragment> {
        self.doc.get_fragment(head)
    }

    /// See [`Automerge::get_fragments`]. Pending edits are left out.
    pub fn get_fragments(&self, heads: &[ChangeHash]) -> Vec<Fragment> {
        self.doc.get_fragments(heads)
    }

    /// See [`Automerge::get_fragment_meta`]. Pending edits are left out.
    pub fn get_fragment_meta(&self, head: ChangeHash) -> Option<FragmentMeta> {
        self.doc.get_fragment_meta(head)
    }

    /// See [`Automerge::apply_fragments`].
    pub fn apply_fragments<B: AsRef<[u8]>>(
        &mut self,
        bytes: impl IntoIterator<Item = B>,
    ) -> Result<(), AutomergeError> {
        self.ensure_transaction_closed();
        self.doc.apply_fragments(bytes)
    }
}
