//! Property test for a viewer that follows a document by heads it holds
//! itself: each sync applies `diff(last synced view, new view)` to a
//! materialized view, which must then equal the document at the new view.
//!
//! The document is a plain [`Automerge`] driven through `load_incremental`
//! into an empty document, `transaction` and `transaction_at`, with actors
//! that sort anywhere, so held views must survive actor-table shifts. It runs
//! against both the audit [`Automerge`] (hash heads) and
//! [`automerge::next::Automerge`] (change-id heads).
//!
//! Operations are generated with raw values and clamped/interpreted at
//! execution time so that every generated sequence is valid (this also gives
//! good shrinking behaviour).

use automerge::next::transaction::Transactable as _;
use automerge::next::ReadDoc as _;
use automerge::transaction::Transactable as _;
use automerge::{
    ActorId, AutoCommit, Automerge, ChangeHash, ChangeId, ObjType, Patch, ReadDoc as _, ROOT,
};
use proptest::prelude::*;

use crate::properties::{actor, apply_patches, gen_text};

/// The document operations the viewer is exercised through.
trait Doc {
    type Head: Clone + std::fmt::Debug;

    fn empty() -> Self;
    fn load_incremental(&mut self, bytes: &[u8]);
    fn set_actor(&mut self, actor: ActorId);
    fn heads(&self) -> Vec<Self::Head>;
    /// Insert `text` into the text at `pos` (clamped), in a transaction at
    /// `at`, or at the current state for `None`; returns the new change.
    fn splice(&mut self, at: Option<&[Self::Head]>, pos: usize, text: &str) -> Self::Head;
    /// The text at `view`, or `""` where it does not exist yet.
    fn text_at(&self, view: &[Self::Head]) -> String;
    fn diff(&mut self, before: &[Self::Head], after: &[Self::Head]) -> Vec<Patch>;
}

impl Doc for Automerge {
    type Head = ChangeHash;

    fn empty() -> Self {
        Automerge::new()
    }

    fn load_incremental(&mut self, bytes: &[u8]) {
        Automerge::load_incremental(self, bytes).unwrap();
    }

    #[allow(deprecated)]
    fn set_actor(&mut self, actor: ActorId) {
        Automerge::set_actor(self, actor).unwrap();
    }

    fn heads(&self) -> Vec<ChangeHash> {
        self.get_heads()
    }

    fn splice(&mut self, at: Option<&[ChangeHash]>, pos: usize, text: &str) -> ChangeHash {
        let mut tx = match at {
            Some(heads) => self.transaction_at(heads).unwrap(),
            None => self.transaction(),
        };
        let (_, txt) = tx.get(ROOT, "text").unwrap().unwrap();
        let len = tx.text(&txt).unwrap().chars().count();
        tx.splice_text(&txt, pos % (len + 1), 0, text).unwrap();
        tx.commit().expect("a splice makes a change")
    }

    fn text_at(&self, view: &[ChangeHash]) -> String {
        match self.get_at(ROOT, "text", view).unwrap() {
            Some((_, txt)) => automerge::ReadDoc::text_at(self, &txt, view).unwrap(),
            None => String::new(),
        }
    }

    fn diff(&mut self, before: &[ChangeHash], after: &[ChangeHash]) -> Vec<Patch> {
        Automerge::diff(self, before, after)
    }
}

impl Doc for automerge::next::Automerge {
    type Head = ChangeId;

    fn empty() -> Self {
        automerge::next::Automerge::new()
    }

    fn load_incremental(&mut self, bytes: &[u8]) {
        automerge::next::Automerge::load_incremental(self, bytes).unwrap();
    }

    #[allow(deprecated)]
    fn set_actor(&mut self, actor: ActorId) {
        automerge::next::Automerge::set_actor(self, actor).unwrap();
    }

    fn heads(&self) -> Vec<ChangeId> {
        self.get_heads()
    }

    fn splice(&mut self, at: Option<&[ChangeId]>, pos: usize, text: &str) -> ChangeId {
        let mut tx = match at {
            Some(heads) => self.transaction_at(heads).unwrap(),
            None => self.transaction(),
        };
        let (_, txt) = tx.get(ROOT, "text").unwrap().unwrap();
        let len = tx.text(&txt).unwrap().chars().count();
        tx.splice_text(&txt, pos % (len + 1), 0, text).unwrap();
        tx.commit().expect("a splice makes a change")
    }

    fn text_at(&self, view: &[ChangeId]) -> String {
        match self.get_at(ROOT, "text", view).unwrap() {
            Some((_, txt)) => automerge::next::ReadDoc::text_at(self, &txt, view).unwrap(),
            None => String::new(),
        }
    }

    fn diff(&mut self, before: &[ChangeId], after: &[ChangeId]) -> Vec<Patch> {
        automerge::next::Automerge::diff(self, before, after).unwrap()
    }
}

/// A saved document holding the text `content`, written by `actor`.
fn saved_text(actor: ActorId, content: &str) -> Vec<u8> {
    let mut origin = AutoCommit::new().with_actor(actor).unwrap();
    let txt = origin.put_object(ROOT, "text", ObjType::Text).unwrap();
    origin.splice_text(&txt, 0, 0, content).unwrap();
    origin.save()
}

/// Follows a document by applying the diff between successive views.
struct Viewer<H> {
    synced: Vec<H>,
    model: String,
}

impl<H: Clone + std::fmt::Debug> Viewer<H> {
    fn new() -> Self {
        Self {
            synced: Vec::new(),
            model: String::new(),
        }
    }

    fn sync<D: Doc<Head = H>>(&mut self, doc: &mut D, view: &[H]) -> Result<(), TestCaseError> {
        let patches = doc.diff(&self.synced, view);
        apply_patches(&mut self.model, &patches);
        let actual = doc.text_at(view);
        prop_assert_eq!(
            &self.model,
            &actual,
            "view {:?} diverged from the document after {:?}: {:#?}",
            view,
            self.synced,
            patches
        );
        self.synced = view.to_vec();
        Ok(())
    }
}

#[derive(Debug, Clone)]
enum Op {
    /// A transaction with a fresh actor.
    Transact {
        sort_byte: u8,
        pos: usize,
        text: String,
    },
    /// An isolated transaction at earlier heads with a fresh actor; the view
    /// moves to the new isolated change, not the document's heads.
    TransactAt {
        sort_byte: u8,
        heads_idx: usize,
        pos: usize,
        text: String,
    },
    /// Diff from the last synced view and check against the document.
    Sync,
}

fn gen_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (any::<u8>(), any::<usize>(), gen_text())
            .prop_map(|(sort_byte, pos, text)| Op::Transact { sort_byte, pos, text }),
        2 => (any::<u8>(), any::<usize>(), any::<usize>(), gen_text()).prop_map(
            |(sort_byte, heads_idx, pos, text)| Op::TransactAt {
                sort_byte,
                heads_idx,
                pos,
                text,
            }
        ),
        2 => Just(Op::Sync),
    ]
}

fn run<D: Doc>(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let mut uniq = 0u32;
    let saved = saved_text(actor(128, &mut uniq), "seed");

    let mut doc = D::empty();
    doc.load_incremental(&saved);
    let mut viewer = Viewer::new();
    let mut view = doc.heads();
    let mut history = vec![view.clone()];

    for op in ops {
        match op {
            Op::Transact {
                sort_byte,
                pos,
                text,
            } => {
                doc.set_actor(actor(sort_byte, &mut uniq));
                doc.splice(None, pos, &text);
                view = doc.heads();
                history.push(view.clone());
            }
            Op::TransactAt {
                sort_byte,
                heads_idx,
                pos,
                text,
            } => {
                doc.set_actor(actor(sort_byte, &mut uniq));
                let heads = history[heads_idx % history.len()].clone();
                view = vec![doc.splice(Some(&heads), pos, &text)];
                history.push(doc.heads());
            }
            Op::Sync => viewer.sync(&mut doc, &view)?,
        }
    }
    viewer.sync(&mut doc, &view)
}

/// Issue #1270's shape: views held across a load into an empty document and
/// a transaction by an actor that sorts before every loaded one.
fn load_incremental_then_transact_with_smaller_actor<D: Doc>() -> Result<(), TestCaseError> {
    let saved = saved_text(ActorId::from(&b"2222"[..]), "def");
    let mut doc = D::empty();
    doc.load_incremental(&saved);
    let loaded = doc.heads();
    let mut viewer = Viewer::new();
    viewer.sync(&mut doc, &loaded)?;

    doc.set_actor(ActorId::from(&b"1111"[..]));
    doc.splice(None, 0, "abc");
    let now = doc.heads();
    viewer.sync(&mut doc, &now)?;
    prop_assert_eq!(&viewer.model, "abcdef");

    let mut fresh = Viewer::new();
    fresh.sync(&mut doc, &now)?;
    let mut back = Viewer::new();
    back.sync(&mut doc, &loaded)?;
    prop_assert_eq!(&back.model, "def");
    Ok(())
}

/// A view at an isolated change diverges from the document's heads, and the
/// diff to it must reproduce the document at that change alone.
fn transaction_at_view<D: Doc>() -> Result<(), TestCaseError> {
    let saved = saved_text(ActorId::from(&[0x10][..]), "seed");
    let mut doc = D::empty();
    doc.load_incremental(&saved);
    let seeded = doc.heads();
    let mut viewer = Viewer::new();
    viewer.sync(&mut doc, &seeded)?;

    doc.set_actor(ActorId::from(&[0x20][..]));
    doc.splice(None, 0, "aa");
    let now = doc.heads();
    viewer.sync(&mut doc, &now)?;

    doc.set_actor(ActorId::from(&[0x30][..]));
    let isolated = vec![doc.splice(Some(&seeded), 1, "X")];
    viewer.sync(&mut doc, &isolated)?;
    prop_assert_eq!(&viewer.model, "sXeed");
    Ok(())
}

#[test]
fn audit_load_incremental_then_transact_with_smaller_actor() {
    load_incremental_then_transact_with_smaller_actor::<Automerge>().unwrap();
}

#[test]
fn next_load_incremental_then_transact_with_smaller_actor() {
    load_incremental_then_transact_with_smaller_actor::<automerge::next::Automerge>().unwrap();
}

#[test]
fn audit_transaction_at_view() {
    transaction_at_view::<Automerge>().unwrap();
}

#[test]
fn next_transaction_at_view() {
    transaction_at_view::<automerge::next::Automerge>().unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn audit_held_view_matches_document(ops in proptest::collection::vec(gen_op(), 1..30)) {
        run::<Automerge>(ops)?;
    }

    #[test]
    fn next_held_view_matches_document(ops in proptest::collection::vec(gen_op(), 1..30)) {
        run::<automerge::next::Automerge>(ops)?;
    }
}
