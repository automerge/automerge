//! Authors are chosen at construction; forking is how a document changes hands.

use automerge::next::transaction::Transactable as _;
use automerge::next::ReadDoc as _;
use automerge::transaction::Transactable;
use automerge::{
    next, Author, AutoCommit, Automerge, Config, LoadOptions, ReadDoc, StringMigration,
    TextEncoding, ROOT,
};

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

        let mut next_auto = next::AutoCommit::from_config(config.clone());
        assert_eq!(next_auto.text_encoding(), TextEncoding::Utf16CodeUnit);
        next_auto.put(ROOT, "value", 1).unwrap();
        assert_eq!(next_auto.get_author(), identity.as_ref());

        let next_doc = next::Automerge::from_config(config);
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
