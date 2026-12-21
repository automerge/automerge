//! Alternate native entry points cannot bypass attested admission, and
//! unsigned entry points never swallow signed content.

use crate::signature::error::AttestationError;
use crate::{AutoCommit, AutomergeError, Change, LoadOptions, LoadedGroup, ReadDoc, Signature};

use super::*;

fn signed_group(doc: &Automerge, hash: ChangeHash, key: &SigningKey) -> Vec<u8> {
    attach(
        doc.get_change_by_hash(&hash).unwrap().raw_bytes(),
        [(hash, Signature::ed25519(sig(key, &hash)))],
    )
}

/// `doc`'s whole history as a document chunk followed by `entries`.
fn signed_snapshot(
    doc: &Automerge,
    entries: impl IntoIterator<Item = (ChangeHash, Signature)>,
) -> Vec<u8> {
    let document = crate::storage::Document::new(
        &doc.0.ops,
        &doc.0.change_graph,
        crate::storage::document::CompressConfig::None,
    );
    attach(&document.into_bytes(), entries)
}

/// Signed level-0 group for a single change, with the raw change and its
/// decoded form. Author key 1, actor `[1]`.
fn fixture() -> (ChangeHash, Change, Vec<u8>, LoadedGroup) {
    let k = key(1);
    let mut source = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut source, None, 1, 0);
    sign_doc(&mut source, a, &k);
    let raw = source.get_change_by_hash(&a).unwrap();
    let signed = signed_group(&source, a, &k);
    let group = LoadedGroup::try_from(signed.as_slice()).unwrap();
    (a, raw, signed, group)
}

fn receiver() -> Automerge {
    Automerge::from_config(crate::Config::default().attested(author(&key(2))).unwrap())
}

#[test]
fn apply_changes_rejects_unproved_content_in_an_attested_document() {
    let (_a, raw, _signed, _group) = fixture();
    let mut required = receiver();
    let mut auto_required =
        AutoCommit::from_config(crate::Config::default().attested(author(&key(2))).unwrap());
    let bare_group = LoadedGroup::from(raw.clone());
    for result in [
        required.apply_changes([raw.clone()]),
        required.apply_changes_batch([raw.clone()]),
        required.apply_changes([raw.raw_bytes().to_vec()]),
        required.apply_changes([bare_group.clone()]),
        auto_required.apply_changes([raw.clone()]),
        auto_required.apply_changes_batch([bare_group]),
    ] {
        assert!(matches!(
            result,
            Err(AutomergeError::Signing(
                AttestationError::UnauthenticatedChanges
            ))
        ));
    }
    assert!(required.get_heads().is_empty());
    assert!(auto_required.get_heads().is_empty());
}

#[test]
fn apply_changes_admits_proved_content_in_every_input_form() {
    let (a, _raw, signed, group) = fixture();
    let mut by_bytes = receiver();
    by_bytes.apply_changes([signed.clone()]).unwrap();
    let mut by_slice = receiver();
    by_slice.apply_changes([signed.as_slice()]).unwrap();
    let mut by_group = receiver();
    by_group.apply_changes_batch([group]).unwrap();
    for doc in [&mut by_bytes, &mut by_slice, &mut by_group] {
        assert_eq!(doc.get_heads(), [a]);
        assert!(is_published(doc, &a));
    }
}

#[test]
fn apply_changes_rejects_signed_content_in_an_unattested_document() {
    let (_a, _raw, signed, group) = fixture();
    let mut unsigned = Automerge::new();
    let mut auto_unsigned = AutoCommit::new();
    for result in [
        unsigned.apply_changes([signed.clone()]),
        unsigned.apply_changes([signed.as_slice()]),
        unsigned.apply_changes_batch([group.clone()]),
        auto_unsigned.apply_changes([signed.clone()]),
        auto_unsigned.apply_changes_batch([group]),
    ] {
        assert!(matches!(
            result,
            Err(AutomergeError::Load(
                crate::storage::load::Error::SignedContent
            ))
        ));
    }
    assert!(unsigned.get_heads().is_empty());
    assert!(auto_unsigned.get_heads().is_empty());
}

#[test]
fn load_rejects_signed_content_in_an_unattested_document() {
    let (_a, _raw, signed, _group) = fixture();
    let mut unsigned = Automerge::new();
    let mut auto_unsigned = AutoCommit::new();
    for result in [
        unsigned.load_incremental(&signed).map(drop),
        auto_unsigned.load_incremental(&signed).map(drop),
    ] {
        assert!(matches!(
            result,
            Err(AutomergeError::Load(
                crate::storage::load::Error::SignedContent
            ))
        ));
    }
    assert!(matches!(
        Automerge::load(&signed),
        Err(AutomergeError::Load(
            crate::storage::load::Error::SignedContent
        ))
    ));
    assert!(unsigned.get_heads().is_empty());
    assert!(auto_unsigned.get_heads().is_empty());
}

#[test]
fn apply_changes_still_admits_raw_changes_in_an_unattested_document() {
    let (a, raw, _signed, _group) = fixture();
    let mut unsigned = Automerge::new();
    unsigned.apply_changes([raw]).unwrap();
    assert_eq!(unsigned.get_heads(), [a]);
}

#[test]
fn rescue_refuses_signed_bytes_rather_than_dropping_their_guarantees() {
    let k = key(1);
    let mut source = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut source, None, 1, 0);
    sign_doc(&mut source, a, &k);
    let signed_save = source.save();
    let signed_document = signed_snapshot(&source, [(a, Signature::ed25519(sig(&k, &a)))]);
    let b = append_at_level(&mut source, None, 2, 0);
    sign_doc(&mut source, b, &k);
    let signed_group = source.save_after(&[a]);

    for bytes in [
        signed_save.as_slice(),
        signed_document.as_slice(),
        signed_group.as_slice(),
    ] {
        assert!(matches!(
            Automerge::rescue(bytes),
            Err(AutomergeError::Signing(
                AttestationError::RescueNotSupported
            ))
        ));
    }
    // Unsigned snapshots still rescue.
    let mut unsigned = Automerge::new().with_actor(ActorId::from([2])).unwrap();
    append_at_level(&mut unsigned, None, 7, 0);
    let value = Automerge::rescue(&unsigned.save()).unwrap();
    assert_eq!(value, unsigned.hydrate(None));
}

/// The meta of a bundle holding exactly `hashes`, whether or not it is a
/// canonical fragment.
pub(super) fn arbitrary_meta(doc: &Automerge, hashes: &[ChangeHash]) -> crate::FragmentMeta {
    let head = *hashes
        .iter()
        .find(|h| {
            hashes
                .iter()
                .all(|other| !doc.0.change_graph.dep_hashes(other).contains(h))
        })
        .unwrap();
    let boundary = hashes
        .iter()
        .flat_map(|h| doc.0.change_graph.dep_hashes(h))
        .filter(|d| !hashes.contains(d))
        .collect();
    crate::FragmentMeta {
        head,
        level: head.fragment_level(),
        boundary,
        checkpoints: hashes
            .iter()
            .copied()
            .filter(|h| *h != head && h.fragment_level() > 0)
            .collect(),
        members: hashes.to_vec(),
    }
}

#[test]
fn bundle_of_arbitrary_hashes_is_unsupported_in_an_attested_document() {
    let k = key(1);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    let b = append_at_level(&mut doc, None, 2, 1);
    for hashes in [vec![a], vec![b], vec![a, b]] {
        assert!(matches!(
            doc.fragments_from_meta([arbitrary_meta(&doc, &hashes)]),
            Err(AutomergeError::Signing(
                AttestationError::BundleNotSupported
            ))
        ));
    }
    // Still unsupported once the history is published, unless canonical.
    sign_doc(&mut doc, b, &k);
    for hashes in [vec![a], vec![b]] {
        assert!(matches!(
            doc.fragments_from_meta([arbitrary_meta(&doc, &hashes)]),
            Err(AutomergeError::Signing(
                AttestationError::BundleNotSupported
            ))
        ));
    }
    assert_eq!(
        doc.fragments_from_meta([arbitrary_meta(&doc, &[a, b])])
            .unwrap()
            .len(),
        1
    );

    // The same history bundles freely for an unsigned copy.
    let mut unsigned = Automerge::new();
    unsigned.apply_changes(doc.get_changes(&[])).unwrap();
    let fragments = unsigned
        .fragments_from_meta([arbitrary_meta(&unsigned, &[b])])
        .unwrap();
    assert_eq!(fragments[0].len(), 1);
    let mut target = Automerge::new();
    target
        .apply_changes(doc.get_changes(&[]).into_iter().take(1))
        .unwrap();
    target.apply_fragments(&fragments).unwrap();
    assert_eq!(target.get_heads(), unsigned.get_heads());
}

/// The next API's bundle builders refuse an attested document's history, as
/// main's `bundle` does.
#[test]
fn next_api_bundles_are_unsupported_in_signing_mode() {
    let k = key(1);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    let id = doc.0.hash_to_change_id(&a).unwrap().unwrap();
    for result in [
        doc.0.make_bundle(&[id], &[]).map(drop),
        doc.0.bundle_document().map(drop),
    ] {
        assert!(matches!(
            result,
            Err(AutomergeError::Signing(
                AttestationError::BundleNotSupported
            ))
        ));
    }
}

/// A peer naming a draft as the head of a partial fragment must not get the
/// draft back without proof.
#[test]
fn sync_fragments_never_returns_an_unproved_draft() {
    let k = key(1);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut doc, None, 1, 0);
    let d = append_at_level(&mut doc, None, 2, 1);
    let partial = crate::Fragment {
        meta: crate::FragmentMeta {
            head: d,
            level: 1,
            boundary: vec![a],
            checkpoints: vec![],
            members: vec![d],
        },
        bytes: vec![],
    };
    let out = doc.sync_fragments(&[partial], &[]).unwrap();
    assert!(out.iter().all(|f| f.meta.head != d));
    assert!(out.iter().all(|f| LoadedGroup::try_from(f.bytes.as_slice())
        .unwrap()
        .is_signed()));
}

#[test]
fn fragments_still_export_in_signing_mode() {
    let k = key(1);
    let mut doc = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    append_at_level(&mut doc, None, 1, 0);
    let b = append_at_level(&mut doc, None, 2, 1);
    sign_doc(&mut doc, b, &k);

    let mut peer = receiver();
    peer.apply_fragments(&doc.fragments(..)).unwrap();
    assert_eq!(peer.get_heads(), doc.get_heads());
    assert!(!peer.has_unpublished_changes());
}

/// A reaches H via both B and loose X; independent C also reaches H.
/// B dominates A but neither B nor C dominates the other.
fn fork_merge_history() -> (Automerge, [ChangeHash; 5]) {
    let k = key(1);
    let mut source = signing_doc(&k, 1);
    let a = append_at_level(&mut source, None, 1, 1);
    let b = append_at_level(&mut source, None, 2, 1);
    source = source.with_actor(ActorId::from([2])).unwrap();
    let x = append_at_level(&mut source, Some(&[a]), 3, 0);
    source = source.with_actor(ActorId::from([3])).unwrap();
    let c = append_at_level(&mut source, Some(&[]), 4, 1);
    let h = append_at_level(&mut source, Some(&[b, c, x]), 5, 1);
    for hash in [a, b, x, c, h] {
        sign_doc(&mut source, hash, &k);
    }
    (source, [a, b, x, c, h])
}

#[test]
fn fragment_roundtrip_distinguishes_causal_frontier_from_external_edges() {
    let (source, [a, b, _x, c, h]) = fork_merge_history();
    let fragment = source.get_fragment(h).unwrap();
    assert_eq!(fragment.meta.boundary, sorted(&[b, c]));
    assert_eq!(fragment.meta.members.len(), 2);
    assert!(fragment.meta.checkpoints.is_empty());

    let mut unsigned = Automerge::new();
    unsigned.apply_changes(source.get_changes(&[])).unwrap();
    let bare = unsigned.get_fragment(h).unwrap();
    assert_eq!(bare.meta, fragment.meta);
    let bundle = crate::Bundle::try_from(bare.bytes.as_slice()).unwrap();
    assert_eq!(sorted(bundle.deps()), sorted(&[a, b, c]));
    let ancestors = || -> Vec<_> {
        let all = source.fragments(..).into_iter();
        all.filter(|f| f.meta.head != h).collect()
    };

    // A signed orphan keeps its claim until external history arrives.
    let mut peer = receiver();
    peer.apply_fragments(std::slice::from_ref(&fragment))
        .unwrap();
    assert!(peer.get_heads().is_empty());
    peer.apply_fragments(&ancestors()).unwrap();
    assert_eq!(peer.get_heads(), [h]);
    assert_eq!(peer.get_fragment(h).unwrap().meta, fragment.meta);

    // All graphs in the same call, including a shuffled batch, must agree.
    let mut peer = receiver();
    let mut input = vec![fragment.clone()];
    input.extend(ancestors().into_iter().rev());
    peer.apply_fragments(&input).unwrap();
    assert_eq!(peer.get_heads(), [h]);

    let parents = || [a, b, c].map(|hash| unsigned.get_change_by_hash(&hash).unwrap());

    // No ordering requirement on ancestry supplied in the same unsigned call.
    let mut mixed = Automerge::new();
    mixed
        .apply_changes(
            std::iter::once(LoadedGroup::try_from(bare.bytes.as_slice()).unwrap())
                .chain(parents().into_iter().rev().map(LoadedGroup::from)),
        )
        .unwrap();
    assert_eq!(mixed.get_heads(), [h]);
    // A boundary claim is advisory: a first-hit descriptor names every
    // qualifying dependency, a subset omits one. Receivers take either and
    // rebuild the canonical boundary from their own graph.
    for boundary in [vec![a, b, c], vec![b]] {
        let mut legacy = bare.clone();
        legacy.meta.boundary = boundary.clone();
        let mut legacy_peer = Automerge::new();
        legacy_peer.apply_changes(parents()).unwrap();
        legacy_peer.apply_fragments(&[legacy]).unwrap();
        assert_eq!(legacy_peer.get_heads(), [h]);
        assert_eq!(legacy_peer.get_fragment(h).unwrap().meta, fragment.meta);
        let mut legacy = fragment.clone();
        legacy.meta.boundary = boundary;
        peer.apply_fragments(&[legacy]).unwrap();
        assert_eq!(peer.get_fragment(h).unwrap().meta, fragment.meta);
    }

    let mut unsigned_peer = Automerge::new();
    unsigned_peer.apply_changes(parents()).unwrap();
    unsigned_peer
        .apply_fragments(std::slice::from_ref(&bare))
        .unwrap();
    assert_eq!(unsigned_peer.get_fragment(h).unwrap().meta, fragment.meta);
    let reloaded = Automerge::load(&unsigned_peer.save()).unwrap();
    assert_eq!(reloaded.get_fragment(h).unwrap().meta, fragment.meta);
}

#[test]
fn unsigned_fragment_members_are_admitted_as_plain_changes() {
    let (source, [a, b, _x, c, h]) = fork_merge_history();
    let mut unsigned = Automerge::new();
    unsigned.apply_changes(source.get_changes(&[])).unwrap();
    let fragment = unsigned.get_fragment(h).unwrap();
    let change = |hash| unsigned.get_change_by_hash(&hash).unwrap();

    // The members stage exactly as a raw bundle of the same bytes would:
    // retained as orphans and applied once ancestry arrives, after which
    // the canonical fragment is rebuilt from the graph.
    let mut peer = Automerge::new();
    peer.apply_fragments(std::slice::from_ref(&fragment))
        .unwrap();
    assert!(peer.get_heads().is_empty());
    peer.apply_changes([change(a)]).unwrap();
    assert_eq!(peer.get_missing_deps(&[]), sorted(&[b, c]));
    let mut reloaded = Automerge::load(&peer.save()).unwrap();
    reloaded.apply_changes([change(b), change(c)]).unwrap();
    assert_eq!(reloaded.get_heads(), [h]);
    assert_eq!(reloaded.get_fragment(h).unwrap().meta, fragment.meta);
}

/// Signed published `a` plus a live unsigned draft `d` on top of it.
fn published_with_draft() -> (Automerge, ChangeHash, ChangeHash) {
    let k = key(1);
    let mut source = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut source, None, 1, 0);
    sign_doc(&mut source, a, &k);
    let d = append_at_level(&mut source, None, 2, 0);
    (source, a, d)
}

#[test]
fn inspectors_expose_applied_drafts() {
    let (source, _a, d) = published_with_draft();
    assert_eq!(source.get_changes(&[]).len(), 2);
    assert!(source.get_change_by_hash(&d).is_some());
}

#[test]
fn transfers_omit_applied_drafts() {
    let (mut source, a, d) = published_with_draft();
    let mut peer = receiver();
    peer.merge(&mut source).unwrap();
    assert_eq!(peer.get_heads(), [a]);
    let loaded = Automerge::load_with_options(
        &source.save(),
        LoadOptions::new().attested(author(&key(3))).unwrap(),
    )
    .unwrap();
    assert_eq!(loaded.get_heads(), [a]);
    assert!(source.save_after(&[a]).is_empty());
    // Signature-ready export may expose blocked-but-proved groups, but a
    // bare draft is not ready and is never exported.
    assert!(source.get_fragment(d).is_none());
    assert_eq!(source.fragments(..).len(), 1);
    assert!(source.fragments_after(&[], false).unwrap().len() == 1);
    assert!(source.fragments_after(&[a], true).unwrap().is_empty());
}

#[test]
fn anonymize_yields_a_new_unattested_diagnostic_history_without_proofs_or_drafts() {
    let k = key(1);
    let mut source = Automerge::from_config(crate::Config::default().attested(author(&k)).unwrap())
        .with_actor(ActorId::from([1]))
        .unwrap();
    let a = append_at_level(&mut source, None, 1, 0);
    sign_doc(&mut source, a, &k);
    let d = append_at_level(&mut source, None, 2, 0);
    let before = source.save();

    // Fixed seed: anonymized hashes are otherwise random, and about 1 in 256
    // runs the rewritten head lands at fragment level >= 1, merging both
    // changes into a single fragment.
    let mut anonymous = source.anonymize_with_seed([1; 32]).unwrap();
    // Diagnostic copy: rewritten hashes, unattested documents, no author identity,
    // no signatures, no local drafts. Structural shape (two changes) kept.
    assert!(!anonymous.0.attestation.is_attested());
    assert_eq!(anonymous.get_changes(&[]).len(), 2);
    assert!(anonymous.get_change_by_hash(&a).is_none());
    assert!(anonymous.get_change_by_hash(&d).is_none());
    assert!(anonymous.get_authors().is_empty());
    assert!(anonymous.get_author().is_none());
    assert!(!anonymous.has_unpublished_changes());
    assert!(anonymous.signing_requests().is_err());
    // Exports carry no proof: each is a bare content chunk, and an unsigned
    // load of the whole save succeeds (it would reject any attached
    // signatures chunk).
    let exports = anonymous.fragments(..);
    assert_eq!(exports.len(), 2);
    for fragment in &exports {
        let (rest, chunk) =
            crate::storage::Chunk::parse(crate::storage::parse::Input::new(&fragment.bytes))
                .expect("valid chunk");
        assert!(
            !matches!(chunk, crate::storage::Chunk::Signatures(_)) && rest.is_empty(),
            "single bare chunk without a trailing signatures chunk"
        );
    }
    assert!(Automerge::load(&anonymous.save()).is_ok());
    // It cannot flow back into attested documents, and the source is
    // unchanged (still signed, draft still live).
    assert!(matches!(
        source.merge(&mut anonymous),
        Err(AutomergeError::Signing(AttestationError::MergeModeMismatch))
    ));
    assert!(Automerge::load_with_options(
        &anonymous.save(),
        LoadOptions::new().attested(author(&key(3))).unwrap(),
    )
    .is_err());
    assert_eq!(source.save(), before);
    assert_eq!(source.get_heads(), [d]);
    assert!(source.has_unpublished_changes());
}
