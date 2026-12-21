//! Authors are chosen at construction; forking is how a document changes hands.

use automerge::next::transaction::Transactable as _;
use automerge::next::ReadDoc as _;
use automerge::transaction::Transactable;
use automerge::{
    next, Author, AutoCommit, Automerge, Config, LoadOptions, ReadDoc, StringMigration,
    TextEncoding, ROOT,
};
use ed25519_dalek::SigningKey;

#[test]
fn from_config_sets_author_and_encoding_for_every_document_type() {
    let default = Automerge::from_config(Config::default());
    assert!(default.get_author().is_none());
    assert_eq!(default.text_encoding(), TextEncoding::platform_default());
    for identity in [None, Some(Author::from(vec![1, 2, 3]))] {
        let config = Config::default()
            .author(identity.clone())
            .text_encoding(TextEncoding::Utf16CodeUnit);

        let mut doc = Automerge::from_config(config.clone());
        assert_eq!(doc.get_author(), identity.as_ref());
        assert_eq!(doc.text_encoding(), TextEncoding::Utf16CodeUnit);
        let mut tx = doc.transaction();
        tx.put(ROOT, "value", 1).unwrap();
        let hash = tx.commit().unwrap();
        assert_eq!(doc.get_change_by_hash(&hash).unwrap().author(), identity);

        let mut auto = AutoCommit::from_config(config.clone());
        auto.put(ROOT, "value", 1).unwrap();
        assert_eq!(auto.get_changes(&[])[0].author(), identity);

        let mut next_auto = next::AutoCommit::from_config(config.clone()).unwrap();
        assert_eq!(next_auto.text_encoding(), TextEncoding::Utf16CodeUnit);
        next_auto.put(ROOT, "value", 1).unwrap();
        assert_eq!(next_auto.get_author(), identity.as_ref());

        let next_doc = next::Automerge::from_config(config).unwrap();
        assert_eq!(next_doc.get_author(), identity.as_ref());
    }
}

#[test]
fn fork_with_author_keeps_history_and_writes_as_the_new_author() {
    let alice = Author::from(vec![1]);
    let bob = Author::from(vec![2]);
    let mut source = AutoCommit::from_config(Config::default().author(Some(alice.clone())));
    source.put(ROOT, "a", 1).unwrap();
    // pending edits are committed before forking
    let mut fork = source.fork_with_author(Some(bob.clone())).unwrap();
    assert_eq!(source.get_author(), Some(&alice));
    assert_eq!(fork.get_author(), Some(&bob));
    assert_ne!(fork.get_actor(), source.get_actor());
    assert_eq!(fork.get_heads(), source.get_heads());
    fork.put(ROOT, "b", 2).unwrap();
    fork.commit();
    let last = fork.get_last_local_change().unwrap();
    assert_eq!(last.author(), Some(bob.clone()));
    assert_eq!(fork.get_author_for_actor(fork.get_actor()), Some(bob));

    let anonymous = fork.fork_with_author(None).unwrap();
    assert!(anonymous.get_author().is_none());
}

#[test]
#[allow(deprecated)]
fn a_loaded_documents_author_writes_its_string_migration() {
    let mut source = AutoCommit::new();
    source.put(ROOT, "s", "text").unwrap();
    let bytes = source.save();
    let author = Author::from(vec![7]);
    let mut doc = AutoCommit::load_with_options(
        &bytes,
        LoadOptions::new()
            .author(author.clone())
            .migrate_strings(StringMigration::ConvertToText),
    )
    .unwrap();
    assert_eq!(doc.get_author(), Some(&author));
    let migration = doc.get_last_local_change().unwrap();
    assert_eq!(migration.author(), Some(author));
}

#[test]
fn load_incremental_into_an_empty_document_keeps_its_author() {
    let mut source = AutoCommit::new();
    source.put(ROOT, "a", 1).unwrap();
    let author = Author::from(vec![7]);
    let mut doc = AutoCommit::from_config(Config::default().author(Some(author.clone())));
    doc.load_incremental(&source.save()).unwrap();
    assert_eq!(doc.get_author(), Some(&author));
    doc.put(ROOT, "b", 2).unwrap();
    doc.commit();
    assert_eq!(doc.get_last_local_change().unwrap().author(), Some(author));
}

fn author() -> Author<'static> {
    Author::from(
        SigningKey::from_bytes(&[7; 32])
            .verifying_key()
            .to_bytes()
            .to_vec(),
    )
}

#[test]
fn defaults_are_unattested_and_use_platform_encoding() {
    let mut doc = Automerge::from_config(Config::default());
    assert!(doc.get_author().is_none());
    assert_eq!(doc.text_encoding(), TextEncoding::platform_default());
    assert!(doc.signing_requests().is_err());
    assert!(!doc.has_unpublished_changes());
    assert!(Automerge::new_with_encoding(TextEncoding::Utf8CodeUnit)
        .get_author()
        .is_none());
    assert!(AutoCommit::new_with_encoding(TextEncoding::Utf8CodeUnit)
        .get_author()
        .is_none());
}

#[test]
fn unattested_author_configuration_does_not_infer_attestation_from_key_bytes() {
    for author in [None, Some(Author::from(vec![1, 2, 3])), Some(author())] {
        let mut doc = Automerge::from_config(
            Config::default()
                .author(author.clone())
                .text_encoding(TextEncoding::Utf16CodeUnit),
        );
        assert_eq!(doc.get_author(), author.as_ref());
        assert_eq!(doc.text_encoding(), TextEncoding::Utf16CodeUnit);
        assert!(doc.signing_requests().is_err());
        let mut tx = doc.transaction();
        tx.put(ROOT, "value", 1).unwrap();
        let hash = tx.commit().unwrap();
        assert_eq!(doc.get_change_by_hash(&hash).unwrap().author(), author);
    }
}

#[test]
fn attested_configuration_validates_once_and_constructs_without_an_error_channel() {
    let author = author();
    let config = Config::default().attested(author.clone()).unwrap();
    let mut doc: Automerge = Automerge::from_config(config);
    assert_eq!(doc.get_author(), Some(&author));
    assert!(doc.signing_requests().unwrap().is_empty());
    assert!(doc.get_heads().is_empty());

    let mut auto = AutoCommit::from_config(
        Config::default()
            .text_encoding(TextEncoding::Utf8CodeUnit)
            .attested(author.clone())
            .unwrap(),
    );
    assert_eq!(auto.get_author(), Some(&author));
    assert_eq!(auto.text_encoding(), TextEncoding::Utf8CodeUnit);
    auto.put(ROOT, "value", 1).unwrap();
    assert_eq!(auto.signing_requests().unwrap().len(), 1);
}

#[test]
fn load_options_establish_attestation_without_a_separate_flag() {
    let local = author();
    let mut doc =
        Automerge::load_with_options(&[], LoadOptions::default().attested(local.clone()).unwrap())
            .unwrap();
    assert_eq!(doc.get_author(), Some(&local));
    assert!(doc.signing_requests().unwrap().is_empty());
    assert!(LoadOptions::default()
        .attested(Author::from(vec![1, 2, 3]))
        .is_err());

    let mut unsigned = Automerge::load_with_options(
        &[],
        LoadOptions::default()
            .attested(local.clone())
            .unwrap()
            .author(local.clone()),
    )
    .unwrap();
    assert_eq!(unsigned.get_author(), Some(&local));
    assert!(unsigned.signing_requests().is_err());
}

#[test]
#[allow(deprecated)]
fn unattested_load_migration_uses_the_configured_identity_before_creating_history() {
    let mut source = AutoCommit::new();
    source.put(ROOT, "legacy", "text").unwrap();
    let bytes = source.save();
    let source_actor = source.get_actor().clone();
    let original = source.get_changes(&[])[0].clone();
    let author = Author::from(vec![1, 2, 3]);
    let mut loaded = AutoCommit::load_with_options(
        &bytes,
        LoadOptions::default()
            .author(author.clone())
            .migrate_strings(automerge::StringMigration::ConvertToText),
    )
    .unwrap();
    assert_eq!(loaded.get_author_for_actor(&source_actor), None);
    assert_eq!(
        loaded
            .get_change_by_hash(&original.hash())
            .unwrap()
            .raw_bytes(),
        original.raw_bytes()
    );
    let migration = loaded.get_last_local_change().unwrap();
    assert_eq!(migration.author(), Some(author.clone()));
    let actor = migration.actor_id().clone();
    loaded.put(ROOT, "next", 2).unwrap();
    loaded.commit();
    assert_eq!(loaded.get_author_for_actor(&actor), Some(author));
    assert_eq!(source.save(), bytes);
}

#[test]
fn author_builders_replace_configuration_intent() {
    let mut unsigned =
        Automerge::from_config(Config::default().attested(author()).unwrap().author(None));
    assert!(unsigned.get_author().is_none());
    assert!(unsigned.signing_requests().is_err());

    let author = author();
    let mut signed = Automerge::from_config(
        Config::default()
            .author(Some(Author::from(vec![1])))
            .attested(author.clone())
            .unwrap(),
    );
    assert_eq!(signed.get_author(), Some(&author));
    assert!(signed.signing_requests().is_ok());
}
