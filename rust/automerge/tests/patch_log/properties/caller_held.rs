//! Property test for a viewer that follows a document by heads it holds
//! itself: each sync applies `diff(last synced view, new view)` to a
//! materialized view, which must then equal the document at the new view.
//!
//! The document is a plain [`Automerge`] driven through `load_incremental`
//! into an empty document, `transaction` and `transaction_at`, with actors
//! that sort anywhere, so held views must survive actor-table shifts.
//!
//! Operations are generated with raw values and clamped/interpreted at
//! execution time so that every generated sequence is valid (this also gives
//! good shrinking behaviour).

use automerge::transaction::Transactable as _;
use automerge::{ActorId, AutoCommit, Automerge, ChangeHash, ObjType, ReadDoc as _, ROOT};
use proptest::prelude::*;

use crate::properties::{actor, apply_patches, gen_text};

#[allow(deprecated)]
fn set_actor(doc: &mut Automerge, actor: ActorId) {
    doc.set_actor(actor).unwrap();
}

/// Insert `text` into the text at `pos` (clamped), in a transaction at `at`,
/// or at the current state for `None`; returns the new change.
fn splice(doc: &mut Automerge, at: Option<&[ChangeHash]>, pos: usize, text: &str) -> ChangeHash {
    let mut tx = match at {
        Some(heads) => doc.transaction_at(heads),
        None => doc.transaction(),
    };
    let (_, txt) = tx.get(ROOT, "text").unwrap().unwrap();
    let len = tx.text(&txt).unwrap().chars().count();
    tx.splice_text(&txt, pos % (len + 1), 0, text).unwrap();
    tx.commit().expect("a splice makes a change")
}

/// The text at `view`, or `""` where it does not exist yet.
fn text_at(doc: &Automerge, view: &[ChangeHash]) -> String {
    match doc.get_at(ROOT, "text", view).unwrap() {
        Some((_, txt)) => doc.text_at(&txt, view).unwrap(),
        None => String::new(),
    }
}

/// A saved document holding the text `content`, written by `actor`.
#[allow(deprecated)]
fn saved_text(actor: ActorId, content: &str) -> Vec<u8> {
    let mut origin = AutoCommit::new().with_actor(actor).unwrap();
    let txt = origin.put_object(ROOT, "text", ObjType::Text).unwrap();
    origin.splice_text(&txt, 0, 0, content).unwrap();
    origin.save()
}

/// Follows a document by applying the diff between successive views.
struct Viewer {
    synced: Vec<ChangeHash>,
    model: String,
}

impl Viewer {
    fn new() -> Self {
        Self {
            synced: Vec::new(),
            model: String::new(),
        }
    }

    fn sync(&mut self, doc: &Automerge, view: &[ChangeHash]) -> Result<(), TestCaseError> {
        let patches = doc.diff(&self.synced, view);
        apply_patches(&mut self.model, &patches);
        let actual = text_at(doc, view);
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

fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let mut uniq = 0u32;
    let saved = saved_text(actor(128, &mut uniq), "seed");

    let mut doc = Automerge::new();
    doc.load_incremental(&saved).unwrap();
    let mut viewer = Viewer::new();
    let mut view = doc.get_heads();
    let mut history = vec![view.clone()];

    for op in ops {
        match op {
            Op::Transact {
                sort_byte,
                pos,
                text,
            } => {
                set_actor(&mut doc, actor(sort_byte, &mut uniq));
                splice(&mut doc, None, pos, &text);
                view = doc.get_heads();
                history.push(view.clone());
            }
            Op::TransactAt {
                sort_byte,
                heads_idx,
                pos,
                text,
            } => {
                set_actor(&mut doc, actor(sort_byte, &mut uniq));
                let heads = history[heads_idx % history.len()].clone();
                view = vec![splice(&mut doc, Some(&heads), pos, &text)];
                history.push(doc.get_heads());
            }
            Op::Sync => viewer.sync(&doc, &view)?,
        }
    }
    viewer.sync(&doc, &view)
}

/// Issue #1270's shape: views held across a load into an empty document and
/// a transaction by an actor that sorts before every loaded one.
#[test]
fn load_incremental_then_transact_with_smaller_actor() {
    let saved = saved_text(ActorId::from(&b"2222"[..]), "def");
    let mut doc = Automerge::new();
    doc.load_incremental(&saved).unwrap();
    let loaded = doc.get_heads();
    let mut viewer = Viewer::new();
    viewer.sync(&doc, &loaded).unwrap();

    set_actor(&mut doc, ActorId::from(&b"1111"[..]));
    splice(&mut doc, None, 0, "abc");
    let now = doc.get_heads();
    viewer.sync(&doc, &now).unwrap();
    assert_eq!(&viewer.model, "abcdef");

    let mut fresh = Viewer::new();
    fresh.sync(&doc, &now).unwrap();
    let mut back = Viewer::new();
    back.sync(&doc, &loaded).unwrap();
    assert_eq!(&back.model, "def");
}

/// A view at an isolated change diverges from the document's heads, and the
/// diff to it must reproduce the document at that change alone.
#[test]
fn transaction_at_view() {
    let saved = saved_text(ActorId::from(&[0x10][..]), "seed");
    let mut doc = Automerge::new();
    doc.load_incremental(&saved).unwrap();
    let seeded = doc.get_heads();
    let mut viewer = Viewer::new();
    viewer.sync(&doc, &seeded).unwrap();

    set_actor(&mut doc, ActorId::from(&[0x20][..]));
    splice(&mut doc, None, 0, "aa");
    let now = doc.get_heads();
    viewer.sync(&doc, &now).unwrap();

    set_actor(&mut doc, ActorId::from(&[0x30][..]));
    let isolated = vec![splice(&mut doc, Some(&seeded), 1, "X")];
    viewer.sync(&doc, &isolated).unwrap();
    assert_eq!(&viewer.model, "sXeed");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn held_view_matches_document(ops in proptest::collection::vec(gen_op(), 1..30)) {
        run(ops)?;
    }
}
