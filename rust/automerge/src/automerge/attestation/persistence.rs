//! Published-only persistence for attested documents.
//!
//! Saving an attested document emits only *published* history, each canonical
//! group of a selected published cover followed by its own proof. Local
//! drafts and speculative pending groups stay in the live document. Nothing
//! about the published clock or attestation itself is serialized; a loader
//! re-derives publication from the groups and their attached proofs.
//!
//! Incremental output and merge send the complete canonical fragments of
//! the published cover, each encoded with its own proof and independently
//! verifiable.

use std::collections::HashSet;

use crate::admission::{select_fragments, HashFragment, NodeFragment, PublishedHistory};
use crate::author::Authors;
use crate::change_graph::ChangeGraph;
use crate::hash_retention::HashRetention;
use crate::signature::error::{AttestationError, InvalidFragment, ProofError};
use crate::signature::{FragmentRequirements, Signature, SignatureStore};
use crate::storage::load::{LoadedGroup, LoadedGroupBody};
use crate::storage::signatures::HashEntries;
use crate::{Author, AutomergeError, ChangeHash, VerificationMode};

use super::{has_signature, AttestedState};

/// Select the published proof cover through the same readiness machinery used
/// by fragment export and reclamation, filtering before cover selection.
///
/// # Panics
/// Published history must retain a complete proved cover. An internal violation
/// is rejected in every build rather than emitting unverifiable bytes.
pub(super) fn published_cover<H: HashRetention>(
    graph: &ChangeGraph<H>,
    authors: &Authors,
    attested: &AttestedState,
) -> Vec<NodeFragment> {
    let cover = super::readiness::OutgoingSelection::new(graph, &attested.fragment_readiness)
        .collect_from(
            graph.head_nodes_at_clock(&attested.published.clock),
            |node| attested.published.contains_node(graph, node),
            |node| has_signature(graph, authors, &attested.signatures, node),
        );
    let represented: HashSet<_> = cover
        .iter()
        .flat_map(|f| f.members.iter().copied())
        .collect();
    let expected: usize = graph
        .all_actor_ids()
        .map(|actor| {
            attested
                .published
                .clock
                .get_for_actor(&actor)
                .map_or(0, |seq| seq.get() as usize)
        })
        .sum();
    assert_eq!(
        represented.len(),
        expected,
        "published history must retain complete proof coverage"
    );
    cover
}

/// A snapshot whose history and attached proof have been validated, ready for
/// admission as independent canonical groups.
pub(crate) struct VerifiedSnapshot {
    pub(crate) groups: Vec<LoadedGroup>,
}

/// A validated snapshot as reconstructed: the scratch document and each
/// selected fragment with its verified proof, in admission order.
pub(crate) struct VerifiedHistory {
    scratch: Scratch,
    proved: Vec<(HashFragment, SignatureStore)>,
}

type Scratch = crate::automerge::Automerge<crate::hash_retention::Full, crate::signing::Runtime>;

/// Validate a signed snapshot without touching the receiving document.
///
/// Reconstructs the snapshot into a scratch document (checking heads, actor
/// chains and author placement through the ordinary reconstruction rules),
/// derives canonical candidates from that history, keeps those whose complete
/// frontier proof is present and valid in `signatures`, and requires causal
/// selection from an empty clock to publish every change. Bad surplus
/// signatures are ignored; a missing or invalid required signature fails.
pub(crate) fn verify_snapshot_history(
    document: &[u8],
    signatures: &HashEntries,
    text_encoding: crate::TextEncoding,
) -> Result<VerifiedHistory, AutomergeError> {
    // Head verification is never relaxed for signed snapshots: the proof is
    // checked against reconstructed hashes.
    let scratch = Scratch::load_as(
        document,
        crate::automerge::LoadOptions::new()
            .text_encoding(text_encoding)
            .verification_mode(VerificationMode::Check),
    )?;
    verify_history(scratch, signatures)
}

/// [`verify_snapshot_history`] for a whole-document bundle, every member
/// hashed and every hash the bundle names checked.
pub(crate) fn verify_bundle_history(
    bundle: crate::storage::Bundle,
    signatures: &HashEntries,
    text_encoding: crate::TextEncoding,
) -> Result<VerifiedHistory, AutomergeError> {
    let mut scratch = Scratch::empty(text_encoding);
    scratch.apply_bundle_verified(bundle)?;
    verify_history(scratch, signatures)
}

fn verify_history(
    scratch: Scratch,
    signatures: &HashEntries,
) -> Result<VerifiedHistory, AutomergeError> {
    let graph = &scratch.change_graph;
    let all = graph.applied_hash_set();
    if all.is_empty() {
        return Ok(VerifiedHistory {
            scratch,
            proved: Vec::new(),
        });
    }
    // Every snapshot change must have a contiguous actor chain; reconstruction
    // keeps hashes exact so a tampered body changes hashes and fails heads.
    for hash in &all {
        let (actor, seq) = graph.actor_seq_for_hash(hash).unwrap();
        if seq > 1 {
            let deps = graph.dep_hashes(hash);
            if !graph.has_actor_predecessor(&deps, actor, u64::from(seq) - 1) {
                return Err(
                    AttestationError::from(InvalidFragment::BrokenActorChain(*hash)).into(),
                );
            }
        }
    }

    let author_for = |hash: &ChangeHash| -> Option<Author<'static>> {
        let (actor, _) = graph.actor_seq_for_hash(hash)?;
        scratch
            .authors
            .get_author_for_actor(actor)
            .map(Author::into_owned)
    };

    let mut verified: Vec<(HashFragment, SignatureStore)> = Vec::new();
    let mut first_failure: Option<ProofError> = None;
    for fragment in published_candidates(graph, &all) {
        let requirements = graph
            .fragment_requirements(fragment.head)
            .expect("candidate head is applied in the scratch graph");
        match requirements.verify_entries(signatures, author_for) {
            Ok(proof) => verified.push((fragment, proof)),
            Err(error) => {
                first_failure.get_or_insert(error);
            }
        }
    }
    let fragments: Vec<HashFragment> = verified.iter().map(|(f, _)| f.clone()).collect();
    let empty = HashSet::new();
    let selection = select_fragments(&PublishedSet(&empty), &fragments);
    let published: HashSet<ChangeHash> = selection
        .selected()
        .flat_map(|fragment| fragment.members.iter().copied())
        .collect();
    if let Some(missing) = all.iter().find(|hash| !published.contains(hash)) {
        let error = first_failure.unwrap_or(ProofError::MissingSignature(*missing));
        return Err(AttestationError::from(error).into());
    }

    let selected: Vec<usize> = selection.selected_indices().collect();
    let mut verified: Vec<Option<(HashFragment, SignatureStore)>> =
        verified.into_iter().map(Some).collect();
    let proved = selected
        .into_iter()
        .map(|index| verified[index].take().expect("selected once"))
        .collect();
    Ok(VerifiedHistory { scratch, proved })
}

/// [`verify_snapshot_history`], as groups to admit.
pub(super) fn verify_snapshot(
    document: &[u8],
    signatures: &HashEntries,
    text_encoding: crate::TextEncoding,
) -> Result<VerifiedSnapshot, AutomergeError> {
    Ok(verify_snapshot_history(document, signatures, text_encoding)?.into_snapshot())
}

impl VerifiedHistory {
    pub(crate) fn into_parts(self) -> (Scratch, Vec<SignatureStore>) {
        let proofs = self.proved.into_iter().map(|(_, proof)| proof).collect();
        (self.scratch, proofs)
    }

    /// The proved fragments as groups to admit, each with its proof.
    pub(crate) fn into_snapshot(self) -> VerifiedSnapshot {
        let VerifiedHistory { scratch, proved } = self;
        let groups = proved
            .iter()
            .map(|(fragment, proof)| {
                let changes = scratch
                    .get_changes_by_hashes(fragment.members.iter().copied())
                    .expect("members are applied in the scratch graph");
                let entries = FragmentRequirements::for_members(
                    changes.iter().map(|c| (c.actor_id(), c.seq(), c.hash())),
                )
                .hashes()
                .map(|hash| {
                    let (_, signature) = proof
                        .ed25519_entries(hash)
                        .next()
                        .expect("verified proof holds every frontier");
                    (*hash, Signature::ed25519(*signature))
                })
                .collect::<Vec<_>>();
                LoadedGroup {
                    body: LoadedGroupBody::Changes(changes),
                    signatures: Some(
                        HashEntries::canonicalize(entries).expect("one signature per frontier"),
                    ),
                    external: Vec::new(),
                    wire: None,
                }
            })
            .collect();
        VerifiedSnapshot { groups }
    }
}

struct PublishedSet<'a>(&'a HashSet<ChangeHash>);

impl PublishedHistory for PublishedSet<'_> {
    fn contains(&self, hash: &ChangeHash) -> bool {
        self.0.contains(hash)
    }
}

/// Canonical candidates (leveled fragments and loose changes) whose members
/// all lie in `published`, most recently applied head first.
fn published_candidates<H: HashRetention>(
    graph: &ChangeGraph<H>,
    published: &HashSet<ChangeHash>,
) -> Vec<HashFragment> {
    let mut heads: Vec<ChangeHash> = published.iter().copied().collect();
    heads.sort_unstable_by_key(|head| std::cmp::Reverse(graph.node_rank(head).unwrap()));
    heads
        .into_iter()
        .filter_map(|head| graph.hash_fragment(head))
        .filter(|fragment| fragment.members.iter().all(|m| published.contains(m)))
        .collect()
}

impl<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>
    crate::automerge::Automerge<H, S>
{
    /// Expand snapshot groups in a signed delivery into verified canonical
    /// groups, leaving change groups untouched. Bare snapshots are rejected.
    pub(crate) fn expand_signed_snapshots(
        &self,
        groups: Vec<LoadedGroup>,
    ) -> Result<Vec<LoadedGroup>, AutomergeError> {
        let mut expanded = Vec::with_capacity(groups.len());
        for group in groups {
            match group.body {
                LoadedGroupBody::Document(document) => {
                    let Some(signatures) = &group.signatures else {
                        return Err(AttestationError::UnauthenticatedChanges.into());
                    };
                    let snapshot = verify_snapshot(&document, signatures, self.text_encoding())?;
                    expanded.extend(snapshot.groups);
                }
                LoadedGroupBody::Changes(_) => expanded.push(group),
            }
        }
        Ok(expanded)
    }
}
