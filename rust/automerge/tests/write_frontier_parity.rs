//! Patch/hydrate parity under write-frontier.
//!
//! Two peers (forked from a shared init commit that creates a text and a
//! list object) commit map/scalar/counter/list/text/mark/block operations;
//! the main document merges them under generated interleavings of mask_author
//! (including pending, unseen boundaries), reveal_author, isolate, integrate,
//! batch delivery, bulk policy replacement and save/load round trips. A
//! model maintained ONLY from `diff_incremental()` patches must always
//! equal the hydrated document at the currently observed heads, and after
//! every op the document must agree with a fresh reload under the same
//! policy (oracle 2) and with a forced slow walk (oracle 3). Text is
//! additionally compared through the rich-text model (oracle 4), because
//! `hydrate::Value` cannot hold marks.
#![allow(deprecated)]

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};

use automerge::ViewPoint;
use automerge::{
    hydrate,
    marks::{ExpandMark, Mark as TextMark},
    transaction::Transactable,
    ActorId, Author, AutoCommit, Automerge, ChangeHash, LoadOptions, ObjId, ObjType, Patch,
    PatchAction, ReadDoc, ScalarValue, TextEncoding, Value, ROOT,
};
use proptest::prelude::*;
use proptest::test_runner::{TestCaseError, TestRunner};

#[path = "support/rich_model.rs"]
mod rich_model;
use rich_model::RichText;

const ENCODING: TextEncoding = TextEncoding::UnicodeCodePoint;

#[derive(Debug, Clone)]
enum Op {
    PeerPut {
        peer: usize,
        key: u8,
        val: i64,
    },
    PeerNested {
        peer: usize,
        key: u8,
        child: u8,
        val: i64,
    },
    PeerCounter {
        peer: usize,
        key: u8,
        delta: i64,
    },
    PeerDelete {
        peer: usize,
        key: u8,
    },
    /// Insert into the shared list object.
    InsertList {
        peer: usize,
        pos: usize,
        val: i64,
    },
    /// Delete from the shared list object.
    DeleteList {
        peer: usize,
        pos: usize,
    },
    /// Splice the shared text object.
    SpliceText {
        peer: usize,
        pos: usize,
        del: usize,
        text: String,
    },
    /// Mark a range of the shared text object.
    Mark {
        peer: usize,
        start: usize,
        len: usize,
        name: u8,
        val: u8,
        expand: u8,
    },
    /// Insert a block marker into the shared text object.
    SplitBlock {
        peer: usize,
        pos: usize,
    },
    Merge {
        peer: usize,
    },
    /// Real change exchange between documents other than into main
    /// (main-bound delivery is [`Op::Merge`]): peer↔peer and main→peer.
    SyncChanges {
        pair: u8,
    },
    /// A boundary change plus the author's pre/post changes delivered as
    /// one `apply_changes` call, in generated order: the peer commits a
    /// pre-boundary change, the write-frontier is registered at the heads
    /// between the two commits (pending), and both changes arrive together.
    BatchBoundary {
        peer: usize,
        key: u8,
        val: i64,
        swap: bool,
    },
    /// `at_history % (history.len() + 1) == history.len()` selects an unseen
    /// head: the peer commits a change the main doc has not merged and the
    /// write-frontier is registered at that hash (pending until a later merge).
    MaskAuthor {
        peer: usize,
        at_history: usize,
    },
    RevealAuthor {
        peer: usize,
    },
    /// Replace the whole write-frontier policy at once. Verified against a twin
    /// document driven through `set_write_frontier` (the view diff across the
    /// transition replays to hydrate) and a fresh load under the new policy;
    /// the main doc is then moved to the same policy through individual
    /// mask_author/reveal_author transitions, which must land on the same view.
    BulkReplacePolicy {
        alice_at: Option<usize>,
        bob_at: Option<usize>,
        carol_at: Option<usize>,
    },
    Isolate {
        at_history: usize,
    },
    Integrate,
    /// Drain accumulated patches into the model and check oracles 1 and 4.
    Drain,
    /// A local edit by the main doc's own author. Generated regardless of
    /// whether that author is masked: when it is, the write is recorded
    /// but masked (no patches, no view change); when it is not, it is an
    /// ordinary visible edit.
    LocalEdit {
        key: u8,
        val: i64,
    },
    /// Nested-map variant of [`Op::LocalEdit`].
    LocalNested {
        key: u8,
        child: u8,
        val: i64,
    },
    /// A local text splice by the main doc's own author; positions refer to
    /// the visible document, so when the author is masked this exercises
    /// the masked positional-edit path.
    LocalMaskedSplice {
        pos: usize,
        del: usize,
        text: String,
    },
    /// A local edit committed while isolated, without integrating first:
    /// covers `isolate_actor`, including its masked branch when the local
    /// author is masked. Isolates first when not already isolated.
    EditDuringIsolation {
        key: u8,
        val: i64,
        at_history: usize,
    },
    /// Replace the main doc with a fresh load of its saved bytes under the
    /// same policy (the document-chunk `LoadOptions::write_frontier` arm).
    SaveLoadRoundTrip,
    /// Mask the main doc's own author at a previously held head set.
    MaskAuthorLocal {
        at_history: usize,
    },
    RevealAuthorLocal,
}

impl Op {
    fn name(&self) -> &'static str {
        match self {
            Op::PeerPut { .. } => "PeerPut",
            Op::PeerNested { .. } => "PeerNested",
            Op::PeerCounter { .. } => "PeerCounter",
            Op::PeerDelete { .. } => "PeerDelete",
            Op::InsertList { .. } => "InsertList",
            Op::DeleteList { .. } => "DeleteList",
            Op::SpliceText { .. } => "SpliceText",
            Op::Mark { .. } => "Mark",
            Op::SplitBlock { .. } => "SplitBlock",
            Op::Merge { .. } => "Merge",
            Op::SyncChanges { .. } => "SyncChanges",
            Op::BatchBoundary { .. } => "BatchBoundary",
            Op::MaskAuthor { .. } => "MaskAuthor",
            Op::RevealAuthor { .. } => "RevealAuthor",
            Op::BulkReplacePolicy { .. } => "BulkReplacePolicy",
            Op::Isolate { .. } => "Isolate",
            Op::Integrate => "Integrate",
            Op::Drain => "Drain",
            Op::LocalEdit { .. } => "LocalEdit",
            Op::LocalNested { .. } => "LocalNested",
            Op::LocalMaskedSplice { .. } => "LocalMaskedSplice",
            Op::EditDuringIsolation { .. } => "EditDuringIsolation",
            Op::SaveLoadRoundTrip => "SaveLoadRoundTrip",
            Op::MaskAuthorLocal { .. } => "MaskAuthorLocal",
            Op::RevealAuthorLocal => "RevealAuthorLocal",
        }
    }
}

/// Every counter that must be exercised over a whole proptest run. Ops that
/// reduce to a no-op against the live state (e.g. `DeleteList` on an empty
/// list) are not counted, so a `> 0` count proves the scenario was reached.
const COVERAGE: &[&str] = &[
    "PeerPut",
    "PeerNested",
    "PeerCounter",
    "PeerDelete",
    "InsertList",
    "DeleteList",
    "SpliceText",
    "Mark",
    "SplitBlock",
    "Merge",
    "SyncChanges",
    "BatchBoundary",
    "MaskAuthor",
    "RevealAuthor",
    "BulkReplacePolicy",
    "Isolate",
    "Integrate",
    "Drain",
    "LocalEdit",
    "LocalNested",
    "LocalMaskedSplice",
    "LocalMaskedSplice(masked)",
    "EditDuringIsolation",
    "EditDuringIsolation(masked)",
    "SaveLoadRoundTrip",
    "MaskAuthorLocal",
    "RevealAuthorLocal",
];

fn gen_text() -> impl Strategy<Value = String> {
    proptest::collection::vec(proptest::char::range('a', 'z'), 0..4)
        .prop_map(|chars| chars.into_iter().collect())
}

fn gen_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0..2usize, any::<u8>(), any::<i64>())
            .prop_map(|(peer, key, val)| Op::PeerPut { peer, key, val }),
        2 => (0..2usize, any::<u8>(), any::<u8>(), any::<i64>())
            .prop_map(|(peer, key, child, val)| Op::PeerNested { peer, key, child, val }),
        2 => (0..2usize, any::<u8>(), -100..100i64)
            .prop_map(|(peer, key, delta)| Op::PeerCounter { peer, key, delta }),
        2 => (0..2usize, any::<u8>())
            .prop_map(|(peer, key)| Op::PeerDelete { peer, key }),
        2 => (0..2usize, any::<usize>(), any::<i64>())
            .prop_map(|(peer, pos, val)| Op::InsertList { peer, pos, val }),
        2 => (0..2usize, any::<usize>())
            .prop_map(|(peer, pos)| Op::DeleteList { peer, pos }),
        3 => (0..2usize, any::<usize>(), any::<usize>(), gen_text())
            .prop_map(|(peer, pos, del, text)| Op::SpliceText { peer, pos, del, text }),
        2 => (0..2usize, any::<usize>(), any::<usize>(), any::<u8>(), any::<u8>(), any::<u8>())
            .prop_map(|(peer, start, len, name, val, expand)| Op::Mark {
                peer, start, len, name, val, expand
            }),
        1 => (0..2usize, any::<usize>())
            .prop_map(|(peer, pos)| Op::SplitBlock { peer, pos }),
        3 => (0..2usize).prop_map(|peer| Op::Merge { peer }),
        2 => any::<u8>().prop_map(|pair| Op::SyncChanges { pair }),
        2 => (0..2usize, any::<u8>(), any::<i64>(), any::<bool>())
            .prop_map(|(peer, key, val, swap)| Op::BatchBoundary { peer, key, val, swap }),
        2 => (0..2usize, any::<usize>())
            .prop_map(|(peer, at_history)| Op::MaskAuthor { peer, at_history }),
        1 => (0..2usize).prop_map(|peer| Op::RevealAuthor { peer }),
        1 => (
            proptest::option::of(any::<usize>()),
            proptest::option::of(any::<usize>()),
            proptest::option::of(any::<usize>()),
        )
            .prop_map(|(alice_at, bob_at, carol_at)| Op::BulkReplacePolicy {
                alice_at, bob_at, carol_at
            }),
        1 => any::<usize>().prop_map(|at_history| Op::Isolate { at_history }),
        1 => Just(Op::Integrate),
        3 => Just(Op::Drain),
        2 => (any::<u8>(), any::<i64>())
            .prop_map(|(key, val)| Op::LocalEdit { key, val }),
        1 => (any::<u8>(), any::<u8>(), any::<i64>())
            .prop_map(|(key, child, val)| Op::LocalNested { key, child, val }),
        2 => (any::<usize>(), any::<usize>(), gen_text())
            .prop_map(|(pos, del, text)| Op::LocalMaskedSplice { pos, del, text }),
        2 => (any::<u8>(), any::<i64>(), any::<usize>())
            .prop_map(|(key, val, at_history)| Op::EditDuringIsolation { key, val, at_history }),
        1 => Just(Op::SaveLoadRoundTrip),
        2 => any::<usize>().prop_map(|at_history| Op::MaskAuthorLocal { at_history }),
        1 => Just(Op::RevealAuthorLocal),
    ]
}

/// A small key space so that generated operations collide across peers.
fn key_name(key: u8) -> String {
    format!("k{}", key % 5)
}

fn child_name(child: u8) -> String {
    format!("c{}", child % 3)
}

fn mark_name(name: u8) -> &'static str {
    if name.is_multiple_of(2) {
        "bold"
    } else {
        "em"
    }
}

fn expand_mark(expand: u8) -> ExpandMark {
    match expand % 4 {
        0 => ExpandMark::None,
        1 => ExpandMark::Before,
        2 => ExpandMark::After,
        _ => ExpandMark::Both,
    }
}

struct Runner {
    main: AutoCommit,
    peers: [AutoCommit; 2],
    authors: [Author<'static>; 2],
    /// The main doc's own author, target of `MaskAuthorLocal`/`LocalEdit`.
    local_author: Author<'static>,
    /// The shared text object, created by the init commit.
    text: ObjId,
    /// The shared list object, created by the init commit.
    list: ObjId,
    /// Peer head snapshots, recorded after every peer commit. Entries may be
    /// unseen by the main doc, so masking at them exercises pending
    /// boundaries resolved by later merges.
    history: Vec<Vec<ChangeHash>>,
    /// Head snapshots the main doc has actually held; isolation targets.
    main_history: Vec<Vec<ChangeHash>>,
    /// Heads the document currently observes, if isolated. Local commits
    /// made during isolation extend this set (their deps are the isolation
    /// heads), keeping `hydrate(Some(..))` applicable as the oracle.
    isolated: Option<Vec<ChangeHash>>,
    /// Whether `isolated` has been rewritten to isolated commit hashes.
    isolated_edits: bool,
    /// Model updated only from `diff_incremental()` patches.
    model: hydrate::Value,
    /// Rich-text model of the shared text object, updated from the same
    /// patches; unlike `hydrate::Value` it holds marks and block markers.
    rich: RichText,
    pending: u32,
    /// Per-scenario coverage counts, merged across cases by the harness.
    cov: BTreeMap<&'static str, u64>,
}

impl Runner {
    fn new() -> Self {
        let alice = Author::try_from("aaaa").unwrap();
        let bob = Author::try_from("bbbb").unwrap();
        let carol = Author::try_from("cccc").unwrap();
        let mut main = AutoCommit::from_config(
            automerge::Config::default()
                .text_encoding(ENCODING)
                .author(Some(carol.clone())),
        )
        .with_actor(ActorId::from(vec![0x01]))
        .unwrap();
        // A shared init commit creates the sequence objects, so peer and
        // local write-frontier boundaries (all at or after these heads) never
        // hide the containers themselves — only their contents.
        let text = main.put_object(ROOT, "text", ObjType::Text).unwrap();
        let list = main.put_object(ROOT, "list", ObjType::List).unwrap();
        main.commit();
        let init_heads = main.get_heads();
        let peer = |main: &mut AutoCommit, author: &Author<'static>, actor: u8| {
            main.fork_with_author(Some(author.clone()))
                .unwrap()
                .with_actor(ActorId::from(vec![actor]))
                .unwrap()
        };
        let peers = [peer(&mut main, &alice, 0xA0), peer(&mut main, &bob, 0xB0)];
        let model = main.hydrate(ROOT, None).unwrap();
        let rich = RichText::from_doc(main.document(), &text);
        main.update_diff_cursor();
        Runner {
            main,
            peers,
            authors: [alice, bob],
            local_author: carol,
            text,
            list,
            history: vec![init_heads.clone()],
            main_history: vec![init_heads],
            isolated: None,
            isolated_edits: false,
            model,
            rich,
            pending: 0,
            cov: BTreeMap::new(),
        }
    }

    fn hit(&mut self, name: &'static str) {
        *self.cov.entry(name).or_insert(0) += 1;
    }

    fn record_peer_heads(&mut self, peer: usize) {
        let heads = self.peers[peer].get_heads();
        self.history.push(heads);
    }

    fn step(&mut self, op: Op) -> Result<(), TestCaseError> {
        let name = op.name();
        match op {
            Op::PeerPut { peer, key, val } => {
                self.peers[peer].put(ROOT, key_name(key), val).unwrap();
                self.peers[peer].commit();
                self.record_peer_heads(peer);
            }
            Op::PeerNested {
                peer,
                key,
                child,
                val,
            } => {
                let doc = &mut self.peers[peer];
                let key = key_name(key);
                let obj = match doc.get(ROOT, &key).unwrap() {
                    Some((Value::Object(ObjType::Map), id)) => id,
                    _ => doc.put_object(ROOT, &key, ObjType::Map).unwrap(),
                };
                doc.put(&obj, child_name(child), val).unwrap();
                doc.commit();
                self.record_peer_heads(peer);
            }
            Op::PeerCounter { peer, key, delta } => {
                let doc = &mut self.peers[peer];
                let key = key_name(key);
                let counter = matches!(
                    doc.get(ROOT, &key).unwrap(),
                    Some((Value::Scalar(ref s), _)) if matches!(s.as_ref(), ScalarValue::Counter(_))
                );
                if counter {
                    doc.increment(ROOT, &key, delta).unwrap();
                } else {
                    doc.put(ROOT, &key, ScalarValue::counter(delta)).unwrap();
                }
                doc.commit();
                self.record_peer_heads(peer);
            }
            Op::PeerDelete { peer, key } => {
                let doc = &mut self.peers[peer];
                let key = key_name(key);
                if doc.get(ROOT, &key).unwrap().is_none() {
                    return Ok(());
                }
                doc.delete(ROOT, &key).unwrap();
                doc.commit();
                self.record_peer_heads(peer);
            }
            Op::InsertList { peer, pos, val } => {
                let list = self.list.clone();
                let doc = &mut self.peers[peer];
                let pos = pos % (doc.length(&list) + 1);
                doc.insert(&list, pos, val).unwrap();
                doc.commit();
                self.record_peer_heads(peer);
            }
            Op::DeleteList { peer, pos } => {
                let list = self.list.clone();
                let doc = &mut self.peers[peer];
                let len = doc.length(&list);
                if len == 0 {
                    return Ok(());
                }
                doc.delete(&list, pos % len).unwrap();
                doc.commit();
                self.record_peer_heads(peer);
            }
            Op::SpliceText {
                peer,
                pos,
                del,
                text,
            } => {
                let obj = self.text.clone();
                let doc = &mut self.peers[peer];
                let len = doc.length(&obj);
                let pos = pos % (len + 1);
                let del = del % (len - pos + 1);
                if del == 0 && text.is_empty() {
                    return Ok(());
                }
                doc.splice_text(&obj, pos, del as isize, &text).unwrap();
                doc.commit();
                self.record_peer_heads(peer);
            }
            Op::Mark {
                peer,
                start,
                len,
                name: mark,
                val,
                expand,
            } => {
                let obj = self.text.clone();
                let doc = &mut self.peers[peer];
                let text_len = doc.length(&obj);
                if text_len == 0 {
                    return Ok(());
                }
                let start = start % text_len;
                let end = start + 1 + len % (text_len - start);
                let value = (val % 3) as i64;
                doc.mark(
                    &obj,
                    TextMark::new(mark_name(mark).into(), value, start, end),
                    expand_mark(expand),
                )
                .unwrap();
                doc.commit();
                self.record_peer_heads(peer);
            }
            Op::SplitBlock { peer, pos } => {
                let obj = self.text.clone();
                let doc = &mut self.peers[peer];
                let pos = pos % (doc.length(&obj) + 1);
                doc.split_block(&obj, pos).unwrap();
                doc.commit();
                self.record_peer_heads(peer);
            }
            Op::Merge { peer } => {
                self.main.merge(&mut self.peers[peer]).unwrap();
                let heads = self.main.document().get_heads();
                self.main_history.push(heads);
            }
            Op::SyncChanges { pair } => {
                match pair % 4 {
                    0 => {
                        let [p0, p1] = &mut self.peers;
                        p0.merge(p1).unwrap();
                        self.record_peer_heads(0);
                    }
                    1 => {
                        let [p0, p1] = &mut self.peers;
                        p1.merge(p0).unwrap();
                        self.record_peer_heads(1);
                    }
                    n => {
                        let target = (n - 2) as usize;
                        self.peers[target].merge(&mut self.main).unwrap();
                        self.record_peer_heads(target);
                    }
                };
            }
            Op::BatchBoundary {
                peer,
                key,
                val,
                swap,
            } => {
                let doc = &mut self.peers[peer];
                doc.put(ROOT, key_name(key), val).unwrap();
                // Writing an equal value resolves to no op and commits to
                // nothing; the batch needs a real boundary, so skip.
                let Some(pre) = doc.commit() else {
                    return Ok(());
                };
                let boundary = doc.get_heads();
                doc.put(ROOT, key_name(key), val.wrapping_add(1)).unwrap();
                let post = doc.commit().expect("post-boundary put changes the value");
                let pre = doc.get_change_by_hash(&pre).unwrap();
                let post = doc.get_change_by_hash(&post).unwrap();
                self.history.push(boundary.clone());
                self.record_peer_heads(peer);
                // Pending until the batch below delivers the boundary hash.
                self.main.mask_author(self.authors[peer].clone(), &boundary);
                let batch = if swap {
                    vec![post, pre]
                } else {
                    vec![pre, post]
                };
                self.main.apply_changes(batch).unwrap();
                let heads = self.main.document().get_heads();
                self.main_history.push(heads);
            }
            Op::MaskAuthor { peer, at_history } => {
                let idx = at_history % (self.history.len() + 1);
                let heads = if idx == self.history.len() {
                    // Unseen boundary: the peer commits a change the main doc
                    // has not merged; the write-frontier stays pending until a
                    // later merge imports this hash.
                    self.pending += 1;
                    let marker = format!("pending{}", self.pending);
                    self.peers[peer].put(ROOT, marker, true).unwrap();
                    self.peers[peer].commit();
                    self.record_peer_heads(peer);
                    self.history.last().unwrap().clone()
                } else {
                    self.history[idx].clone()
                };
                self.main.mask_author(self.authors[peer].clone(), &heads);
            }
            Op::RevealAuthor { peer } => {
                let author = self.authors[peer].clone();
                self.main.reveal_author(&author);
            }
            Op::BulkReplacePolicy {
                alice_at,
                bob_at,
                carol_at,
            } => {
                let mut new_policy = HashMap::new();
                for (peer, at) in [alice_at, bob_at].into_iter().enumerate() {
                    if let Some(at) = at {
                        let heads = self.history[at % self.history.len()].clone();
                        new_policy.insert(self.authors[peer].clone(), heads);
                    }
                }
                if let Some(at) = carol_at {
                    let heads = self.main_history[at % self.main_history.len()].clone();
                    new_policy.insert(self.local_author.clone(), heads);
                }
                self.bulk_replace_policy(new_policy)?;
            }
            Op::Isolate { at_history } => {
                let idx = at_history % self.main_history.len();
                let heads = self.main_history[idx].clone();
                self.main.isolate(&heads);
                self.isolated = Some(heads);
                self.isolated_edits = false;
            }
            Op::Integrate => {
                self.main.integrate();
                self.isolated = None;
                self.isolated_edits = false;
            }
            Op::Drain => self.drain()?,
            Op::LocalEdit { key, val } => {
                self.end_isolation();
                self.main.put(ROOT, key_name(key), val).unwrap();
                self.record_main_heads();
            }
            Op::LocalNested { key, child, val } => {
                self.end_isolation();
                let key = key_name(key);
                let obj = match self.main.get(ROOT, &key).unwrap() {
                    Some((Value::Object(ObjType::Map), id)) => id,
                    _ => self.main.put_object(ROOT, &key, ObjType::Map).unwrap(),
                };
                self.main.put(&obj, child_name(child), val).unwrap();
                self.record_main_heads();
            }
            Op::LocalMaskedSplice { pos, del, text } => {
                self.end_isolation();
                let obj = self.text.clone();
                // Positions refer to the visible document, also for a
                // masked (masked) local author.
                let len = self.main.length(&obj);
                let pos = pos % (len + 1);
                let del = del % (len - pos + 1);
                if del == 0 && text.is_empty() {
                    return Ok(());
                }
                if self.main.is_author_masked(&self.local_author) {
                    self.hit("LocalMaskedSplice(masked)");
                }
                self.main
                    .splice_text(&obj, pos, del as isize, &text)
                    .unwrap();
                self.record_main_heads();
            }
            Op::EditDuringIsolation {
                key,
                val,
                at_history,
            } => {
                if self.isolated.is_none() {
                    let idx = at_history % self.main_history.len();
                    let heads = self.main_history[idx].clone();
                    self.main.isolate(&heads);
                    self.isolated = Some(heads);
                    self.isolated_edits = false;
                }
                if self.main.is_author_masked(&self.local_author) {
                    self.hit("EditDuringIsolation(masked)");
                }
                self.main.put(ROOT, key_name(key), val).unwrap();
                // Writing an equal value resolves to no op; nothing commits
                // and the observed view is unchanged.
                let Some(hash) = self.main.commit() else {
                    return Ok(());
                };
                // The commit's deps are the isolation heads, so the observed
                // view moves to the isolated commit hashes.
                if self.isolated_edits {
                    self.isolated.as_mut().expect("isolated").push(hash);
                } else {
                    self.isolated = Some(vec![hash]);
                    self.isolated_edits = true;
                }
                self.record_main_heads();
            }
            Op::SaveLoadRoundTrip => {
                self.end_isolation();
                self.drain()?;
                self.save_load_round_trip()?;
            }
            Op::MaskAuthorLocal { at_history } => {
                let idx = at_history % self.main_history.len();
                let heads = self.main_history[idx].clone();
                self.main.mask_author(self.local_author.clone(), &heads);
            }
            Op::RevealAuthorLocal => {
                let author = self.local_author.clone();
                self.main.reveal_author(&author);
            }
        }
        self.hit(name);
        Ok(())
    }

    /// Verify a whole-policy replacement three ways: the view diff across
    /// `set_write_frontier` on a twin replays to hydrate; a fresh load under
    /// the new policy hydrates identically; and moving the main doc through
    /// individual mask_author/reveal_author transitions lands on the same view.
    fn bulk_replace_policy(
        &mut self,
        new_policy: HashMap<Author<'static>, Vec<ChangeHash>>,
    ) -> Result<(), TestCaseError> {
        let old_policy = self.main.document().get_write_frontier();
        let bytes = self.main.save();
        let mut twin =
            Automerge::load_with_options(&bytes, LoadOptions::new().text_encoding(ENCODING))
                .expect("saved document reloads")
                .with_write_frontier(old_policy.clone());
        let mut view = twin.hydrate(None);
        let before = twin.view_point();
        twin.set_write_frontier(new_policy.clone());
        let patches = twin.diff(&before, twin.view_point());
        // `hydrate::Value` cannot replay text `Mark` patches; both sides of
        // the comparison leave marks out of the hydrated text value.
        let replayable = patches
            .iter()
            .filter(|p| !(p.obj == self.text && matches!(p.action, PatchAction::Mark { .. })))
            .cloned();
        view.apply_patches(ENCODING, replayable).map_err(|e| {
            TestCaseError::fail(format!("twin rejected policy patches: {e} ({patches:?})"))
        })?;
        prop_assert_eq!(
            &view,
            &twin.hydrate(None),
            "one logged policy replacement does not replay to hydrate"
        );
        let fresh = Automerge::load_with_options(
            &bytes,
            LoadOptions::new()
                .text_encoding(ENCODING)
                .write_frontier(new_policy.clone()),
        )
        .expect("saved document reloads");
        prop_assert_eq!(
            &twin.hydrate(None),
            &fresh.hydrate(None),
            "replacing the write-frontier differs from a fresh load with the new policy"
        );
        // Move the main doc to the same policy through individual
        // transitions; the model picks them up at the next drain.
        for author in old_policy.keys() {
            if !new_policy.contains_key(author) {
                self.main.reveal_author(author);
            }
        }
        for (author, heads) in &new_policy {
            self.main.mask_author(author.clone(), heads);
        }
        prop_assert_eq!(
            &self.main.document().hydrate(None),
            &twin.hydrate(None),
            "individual transitions to the same policy disagree with the bulk replacement"
        );
        Ok(())
    }

    /// Replace the main doc with a fresh load of its saved bytes under the
    /// same policy. Requires a drained diff cursor (the old cursor dies with
    /// the old document).
    fn save_load_round_trip(&mut self) -> Result<(), TestCaseError> {
        let policy = self.main.document().get_write_frontier();
        let before = self.main.document().hydrate(None);
        let bytes = self.main.save();
        let mut doc = AutoCommit::load_with_options(
            &bytes,
            LoadOptions::new()
                .text_encoding(ENCODING)
                .author(self.local_author.clone())
                .write_frontier(policy),
        )
        .expect("saved document reloads")
        // Same actor as before: this is the same session continuing, and a
        // fixed actor keeps generated runs deterministic.
        .with_actor(ActorId::from(vec![0x01]))
        .unwrap();
        prop_assert_eq!(
            &before,
            &doc.document().hydrate(None),
            "save/load round trip changed the view"
        );
        doc.update_diff_cursor();
        self.main = doc;
        Ok(())
    }

    /// Local edits during isolation are visible inside the isolation scope
    /// (the session's own actor), which `hydrate(Some(heads))` cannot
    /// express; integrate first so the model's oracle stays applicable.
    /// ([`Op::EditDuringIsolation`] instead extends the observed head set
    /// with its commit hashes, which `hydrate(Some(heads))` can express.)
    fn end_isolation(&mut self) {
        if self.isolated.take().is_some() {
            self.main.integrate();
            self.isolated_edits = false;
        }
    }

    /// Record the main doc's heads after a local commit; isolation targets.
    fn record_main_heads(&mut self) {
        let heads = self.main.get_heads();
        self.main_history.push(heads);
    }

    fn drain(&mut self) -> Result<(), TestCaseError> {
        let patches = self.main.diff_incremental();
        // Oracle 1: the model, maintained only from patches, equals hydrate
        // at the observed heads. Text patches also feed the rich-text model
        // (oracle 4); `hydrate::Value` cannot replay `Mark` patches, and
        // hydrated text values carry no marks on either side.
        for patch in patches.iter().filter(|p| p.obj == self.text) {
            self.rich.apply(patch);
        }
        let replayable: Vec<Patch> = patches
            .iter()
            .filter(|p| !(p.obj == self.text && matches!(p.action, PatchAction::Mark { .. })))
            .cloned()
            .collect();
        self.model
            .apply_patches(ENCODING, replayable)
            .map_err(|e| {
                TestCaseError::fail(format!("model rejected patches: {e} ({patches:?})"))
            })?;
        let expected = match &self.isolated {
            Some(heads) => self
                .main
                .hydrate(ROOT, Some(ViewPoint::from(heads)))
                .unwrap(),
            None => self.main.hydrate(ROOT, None).unwrap(),
        };
        prop_assert_eq!(&self.model, &expected, "patches: {:?}", patches);
        if self.isolated.is_none() {
            // Oracle 4: `spans()` (text runs, marks and block markers)
            // agrees with the patch-replayed rich-text model. `spans()`
            // reads the current document, so this only applies outside
            // isolation; the model catches up at integration.
            let spans = RichText::from_doc(self.main.document(), &self.text);
            prop_assert_eq!(
                &self.rich,
                &spans,
                "rich-text model disagrees with spans(); patches: {:?}",
                patches
            );
        }
        Ok(())
    }

    /// Oracles 2 and 3, checked after every op: the document agrees with a
    /// fresh `Automerge::load` of its saved bytes under the same write_frontier
    /// policy (an independent materialisation through `from_parts` + index
    /// recomputation), and the indexed builder agrees with a forced slow
    /// walk at the same resolved clock. Whole-result fast/slow comparisons
    /// inside the op set additionally run under
    /// `--features slow_path_assertions` (CI: `scripts/ci/build-test`).
    fn check_doc_oracles(&mut self) -> Result<(), TestCaseError> {
        let doc = self.main.document();
        let fast = doc.hydrate(None);
        let slow = doc.read_forced_slow_hydrate();
        prop_assert_eq!(
            &fast,
            &slow,
            "indexed hydrate disagrees with forced slow walk"
        );
        let policy = doc.get_write_frontier();
        let live_marks = doc.marks(&self.text).unwrap();
        let live_spans = RichText::from_doc(doc, &self.text);
        let bytes = self.main.save();
        let reload = Automerge::load_with_options(
            &bytes,
            LoadOptions::new()
                .text_encoding(ENCODING)
                .write_frontier(policy),
        )
        .expect("saved document reloads");
        prop_assert_eq!(
            &fast,
            &reload.hydrate(None),
            "live doc disagrees with reload oracle"
        );
        prop_assert_eq!(
            &live_marks,
            &reload.marks(&self.text).unwrap(),
            "marks() disagrees with reload oracle"
        );
        prop_assert_eq!(
            &live_spans,
            &RichText::from_doc(&reload, &self.text),
            "spans() disagrees with reload oracle"
        );
        let heads = self.main.get_heads();
        self.check_view_point_parity(&heads)
    }

    /// Oracle 5: at `heads`, a view point whose write-frontier agrees with the
    /// document's reads exactly like bare heads, which follow the document.
    /// Two such view points are checked:
    ///
    /// * `view_at(heads)` has the document's own write-frontier, so it resolves
    ///   through the policy-equality gate, and
    /// * a policy that additionally masks an author with no changes differs
    ///   from the document's but derives the same view, so it resolves through
    ///   the derivation (collapsing back to the document's mask when the
    ///   document has one).
    fn check_view_point_parity(&mut self, heads: &[ChangeHash]) -> Result<(), TestCaseError> {
        let doc = self.main.document();
        let bare = ViewPoint::from(heads);
        let expected = read_view(doc, &self.text, &bare)?;

        let equal = doc.view_at(heads);
        prop_assert_eq!(
            &read_view(doc, &self.text, &equal)?,
            &expected,
            "a view point with the document's write-frontier disagrees with bare heads {:?}",
            heads
        );

        let mut policy = doc.write_frontier();
        policy.mask_author(Author::try_from("dddd").unwrap(), doc.get_heads());
        let equivalent = ViewPoint::from(heads).with_write_frontier(policy);
        prop_assert_eq!(
            &read_view(doc, &self.text, &equivalent)?,
            &expected,
            "a view point deriving the document's view disagrees with bare heads {:?}",
            heads
        );
        Ok(())
    }
}

fn run(ops: Vec<Op>, coverage: &RefCell<BTreeMap<&'static str, u64>>) -> Result<(), TestCaseError> {
    let mut runner = Runner::new();
    for op in ops {
        runner.step(op)?;
        runner.check_doc_oracles()?;
    }
    // View point parity at every head set the main document has held; per op, the
    // oracles only check the current heads.
    for heads in runner.main_history.clone() {
        runner.check_view_point_parity(&heads)?;
    }
    runner.drain()?;
    let mut coverage = coverage.borrow_mut();
    for (name, count) in runner.cov {
        *coverage.entry(name).or_insert(0) += count;
    }
    Ok(())
}

/// Shrunk from `patches_replay_to_hydrate`: bob overwrites his own `k3` put,
/// and is then masked (pending) at the heads between the two writes. The
/// overwrite is masked, so the earlier put stays visible and conflicts with
/// alice's concurrent `k3` map. The batch walk used the raw successor list to
/// judge doc-op visibility, dropping bob's put from both candidate summaries
/// and emitting alice's winning patch with `conflict: false`.
#[test]
fn regression_masked_overwrite_keeps_doc_op_a_conflict_candidate() {
    let alice = Author::try_from("aaaa").unwrap();
    let bob = Author::try_from("bbbb").unwrap();
    let mut a = AutoCommit::from_config(
        automerge::Config::default()
            .text_encoding(ENCODING)
            .author(Some(alice)),
    )
    .with_actor(ActorId::from(vec![0xA0]))
    .unwrap();
    let child = a.put_object(ROOT, "k3", ObjType::Map).unwrap();
    a.put(&child, "c0", 0).unwrap();
    a.commit();
    let mut b = AutoCommit::from_config(
        automerge::Config::default()
            .text_encoding(ENCODING)
            .author(Some(bob.clone())),
    )
    .with_actor(ActorId::from(vec![0xB0]))
    .unwrap();
    b.put(ROOT, "k3", 0).unwrap();
    b.commit();
    let boundary = b.get_heads();
    b.put(ROOT, "k3", 1).unwrap();
    b.commit();

    let mut main = AutoCommit::new_with_encoding(ENCODING)
        .with_actor(ActorId::from(vec![0x01]))
        .unwrap();
    main.mask_author(bob, &boundary); // pending until bob's changes arrive
    let mut model = main.hydrate(ROOT, None).unwrap();
    main.update_diff_cursor();
    main.merge(&mut b).unwrap();
    model
        .apply_patches(ENCODING, main.diff_incremental())
        .unwrap();
    assert_eq!(model, main.hydrate(ROOT, None).unwrap());
    main.merge(&mut a).unwrap();
    model
        .apply_patches(ENCODING, main.diff_incremental())
        .unwrap();
    assert_eq!(model, main.hydrate(ROOT, None).unwrap());
}

#[test]
fn regression_counter_conflict_after_masking() {
    use Op::*;
    // Minimal replay of the persisted counter/conflict failure. Both writes
    // target k3; main's scalar and the peer's counter are initially concurrent.
    // Keep the patches accumulated across merge and the mask transition.
    run(
        vec![
            LocalEdit { key: 3, val: 0 },
            PeerCounter {
                peer: 0,
                key: 3,
                delta: 0,
            },
            SyncChanges { pair: 2 },
            PeerCounter {
                peer: 0,
                key: 3,
                delta: -1,
            },
            Merge { peer: 0 },
            MaskAuthor {
                peer: 0,
                at_history: 1,
            },
        ],
        &RefCell::new(BTreeMap::new()),
    )
    .unwrap();
}

#[test]
fn patches_replay_to_hydrate() {
    // An explicit `TestRunner` (rather than the `proptest!` macro) so the
    // per-scenario coverage counters can be asserted over the whole run:
    // an op variant that never reaches its scenario fails loudly instead of
    // silently testing nothing. Cases come from `PROPTEST_CASES` (default
    // 256), persistence from `write_frontier_parity.proptest-regressions`.
    let config = ProptestConfig {
        source_file: Some(file!()),
        ..Default::default()
    };
    let mut runner = TestRunner::new(config);
    let coverage = RefCell::new(BTreeMap::new());
    let result = runner.run(&proptest::collection::vec(gen_op(), 0..40), |ops| {
        run(ops, &coverage)
    });
    if let Err(e) = result {
        panic!("{}\n{}", e, runner);
    }
    let coverage = coverage.borrow();
    eprintln!("scenario coverage: {coverage:?}");
    for name in COVERAGE {
        let count = coverage.get(name).copied().unwrap_or(0);
        assert!(
            count > 0,
            "scenario {name:?} was never reached: {coverage:?}"
        );
    }
}

proptest! {
    /// The mask-vs-clock pin (spec W3, "endpoint = clock, not clock + mask"):
    /// patches recorded under policy A and materialised after switching to a
    /// policy B with the same visible clock are identical to the ones policy
    /// A would have produced. Here B mask_authors alice at heads she has no ops
    /// after, so the mask stays empty and `visible_current()` is unchanged.
    #[test]
    fn mask_change_with_equal_visible_clock_keeps_patches_identical(
        alice_vals in proptest::collection::vec(any::<i64>(), 1..5),
        bob_vals in proptest::collection::vec(any::<i64>(), 1..5),
    ) {
        let alice = Author::try_from("aaaa").unwrap();
        let bob = Author::try_from("bbbb").unwrap();
        let mut a = AutoCommit::from_config(automerge::Config::default().text_encoding(ENCODING).author(Some(alice.clone())))
            .with_actor(ActorId::from(vec![0xA0])).unwrap();
        for (i, val) in alice_vals.iter().enumerate() {
            a.put(ROOT, key_name(i as u8), *val).unwrap();
            a.commit();
        }
        // Alice's last change: she has no ops after this boundary.
        let boundary = a.get_heads();
        let mut b = a
            .fork_with_author(Some(bob)).unwrap()
            .with_actor(ActorId::from(vec![0xB0])).unwrap();
        for (i, val) in bob_vals.iter().enumerate() {
            b.put(ROOT, key_name(i as u8), *val).unwrap();
            b.commit();
        }
        a.merge(&mut b).unwrap();
        let bytes = a.save();

        // Record patches under policy A (no write-frontier)...
        let mut doc = Automerge::load_with_options(
            &bytes,
            LoadOptions::new().text_encoding(ENCODING),
        )
        .expect("saved document reloads");
        let under_a = doc.diff([], doc.get_heads());
        // ...switch to policy B with the same visible clock...
        let view_a = doc.hydrate(None);
        doc.set_write_frontier(HashMap::from([(alice, boundary)]));
        prop_assert_eq!(&view_a, &doc.hydrate(None), "policies A and B must be observationally equal");
        // ...and materialise the same recorded events under B.
        let under_b = doc.diff([], doc.get_heads());
        prop_assert_eq!(under_a, under_b);
    }
}
/// Shrunk from `patches_replay_to_hydrate` (seed `beecc57c…`), preserved
/// verbatim: the policy churn (mask_author carol, bulk-replace, drain at the
/// save/load round trip) revealed carol's text under alice's still-visible
/// mark with `marks: None`; see
/// [`regression_reveal_under_visible_mark_carries_the_mark`] for the
/// distilled cause.
#[test]
fn regression_shrunk_reveal_sequence_replays() {
    let ops = vec![
        Op::PeerPut {
            peer: 0,
            key: 0,
            val: 0,
        },
        Op::LocalMaskedSplice {
            pos: 0,
            del: 0,
            text: "aaa".into(),
        },
        Op::SyncChanges { pair: 246 },
        Op::Merge { peer: 0 },
        Op::LocalEdit { key: 0, val: 0 },
        Op::LocalEdit { key: 0, val: 0 },
        Op::Mark {
            peer: 0,
            start: 2607799235206070065,
            len: 0,
            name: 0,
            val: 0,
            expand: 0,
        },
        Op::Merge { peer: 0 },
        Op::MaskAuthorLocal {
            at_history: 1157280109772358564,
        },
        Op::BatchBoundary {
            peer: 0,
            key: 0,
            val: 0,
            swap: false,
        },
        Op::SyncChanges { pair: 10 },
        Op::BulkReplacePolicy {
            alice_at: None,
            bob_at: Some(4601837744069311024),
            carol_at: Some(8043579550870084571),
        },
        Op::SaveLoadRoundTrip,
    ];
    run(ops, &RefCell::new(BTreeMap::new())).unwrap();
}

/// Distilled from `regression_shrunk_reveal_sequence_replays`: masked text
/// revealed under a mark that stays visible across the transition must
/// carry that mark in its `SpliceText` patch. The spans-diff state machine
/// compared active marks by their before/after *delta* when deciding
/// whether a new text run starts, so an unchanged mark (empty delta) merged
/// newly visible marked text into the surrounding unmarked run. This clock
/// shape — a mark visible while the text it covers is hidden — only arises
/// under masks; causally a mark always follows the text it marks.
#[test]
fn regression_reveal_under_visible_mark_carries_the_mark() {
    let alice = Author::try_from("aaaa").unwrap();
    let carol = Author::try_from("cccc").unwrap();
    let mut main = AutoCommit::from_config(
        automerge::Config::default()
            .text_encoding(ENCODING)
            .author(Some(carol.clone())),
    )
    .with_actor(ActorId::from(vec![0x01]))
    .unwrap();
    let text = main.put_object(ROOT, "text", ObjType::Text).unwrap();
    main.commit();
    let boundary = main.get_heads();
    main.splice_text(&text, 0, 0, "aaa").unwrap();
    main.commit();
    // alice marks the middle character; her mark is never masked.
    let mut peer = main
        .fork_with_author(Some(alice.clone()))
        .unwrap()
        .with_actor(ActorId::from(vec![0xA0]))
        .unwrap();
    peer.mark(
        &text,
        TextMark::new("bold".into(), 0i64, 1, 2),
        ExpandMark::None,
    )
    .unwrap();
    peer.commit();
    main.merge(&mut peer).unwrap();
    // Mask carol's text; the mark stays visible over hidden chars.
    main.mask_author(carol.clone(), &boundary);
    assert_eq!(main.text(&text).unwrap(), "");
    main.update_diff_cursor();
    let mut rich = RichText::from_doc(main.document(), &text);
    main.reveal_author(&carol);
    for patch in main.diff_incremental() {
        assert_eq!(patch.obj, text, "only the text object changes");
        rich.apply(&patch);
    }
    assert_eq!(
        rich,
        RichText::from_doc(main.document(), &text),
        "patch-replayed rich text disagrees with spans() after the reveal"
    );
}

/// Shrunk from `patches_replay_to_hydrate`: masking the local author hides a
/// delete it made, restoring the deleted text. A delete has no row of its
/// own, so the incremental diff only sees the restoration if the target is
/// marked dirty.
#[test]
fn regression_masking_a_delete_restores_its_target() {
    let ops = vec![
        Op::LocalMaskedSplice {
            pos: 0,
            del: 0,
            text: "a".into(),
        },
        Op::LocalEdit { key: 0, val: 0 },
        Op::Merge { peer: 0 },
        Op::LocalMaskedSplice {
            pos: 350340731212537646,
            del: 4341317184634499833,
            text: "".into(),
        },
        Op::BatchBoundary {
            peer: 0,
            key: 0,
            val: 0,
            swap: false,
        },
        Op::LocalEdit { key: 0, val: 0 },
        Op::Drain,
        Op::LocalEdit { key: 0, val: 0 },
        Op::BatchBoundary {
            peer: 0,
            key: 0,
            val: 2,
            swap: false,
        },
        Op::BulkReplacePolicy {
            alice_at: None,
            bob_at: None,
            carol_at: Some(1461082592729446183),
        },
    ];
    let mut runner = Runner::new();
    for op in ops {
        runner.step(op).unwrap();
        runner.check_doc_oracles().unwrap();
    }
    runner.drain().unwrap();
}

/// Shrunk from `patches_replay_to_hydrate`: an incremental diff taken while
/// isolated reads the isolated view under the boundaries resolved at the time,
/// not as pending relative to the isolated heads.
#[test]
fn regression_isolated_view_keeps_resolved_boundaries() {
    let ops = vec![
        Op::BatchBoundary {
            peer: 0,
            key: 0,
            val: 0,
            swap: false,
        },
        Op::SpliceText {
            peer: 0,
            pos: 0,
            del: 393877660259198,
            text: "bh".into(),
        },
        Op::Merge { peer: 1 },
        Op::LocalMaskedSplice {
            pos: 10169069255943407342,
            del: 506345507072112964,
            text: "x".into(),
        },
        Op::LocalEdit {
            key: 119,
            val: 7368442221219951118,
        },
        Op::Merge { peer: 0 },
        Op::BatchBoundary {
            peer: 0,
            key: 253,
            val: -6749247707124256236,
            swap: false,
        },
        Op::LocalNested {
            key: 10,
            child: 80,
            val: 283354405265841743,
        },
        Op::BulkReplacePolicy {
            alice_at: None,
            bob_at: Some(4601837744069311024),
            carol_at: Some(8043579550870084571),
        },
        Op::BatchBoundary {
            peer: 0,
            key: 84,
            val: -6602820708787838047,
            swap: true,
        },
        Op::EditDuringIsolation {
            key: 71,
            val: -2701749776008830845,
            at_history: 13696995772983865118,
        },
    ];
    let mut runner = Runner::new();
    for op in ops {
        runner.step(op).unwrap();
        runner.check_doc_oracles().unwrap();
    }
    runner.drain().unwrap();
}

/// A merge under a mask carries a delete row for a target outside the
/// bundle; the merge drops that row, so it must not take the key's `top`.
#[test]
fn masked_merge_with_an_external_delete_keeps_the_new_value_on_top() {
    let ops = vec![
        Op::PeerNested {
            peer: 1,
            key: 105,
            child: 0,
            val: 0,
        },
        Op::Merge { peer: 1 },
        Op::SpliceText {
            peer: 0,
            pos: 0,
            del: 0,
            text: "a".into(),
        },
        Op::SyncChanges { pair: 101 },
        Op::BulkReplacePolicy {
            alice_at: Some(0),
            bob_at: None,
            carol_at: None,
        },
        Op::PeerDelete { peer: 1, key: 5 },
        Op::PeerPut {
            peer: 1,
            key: 15,
            val: 0,
        },
        Op::Merge { peer: 1 },
    ];
    run(ops, &RefCell::new(BTreeMap::new())).unwrap();
}

/// The ops a view must be stable across: changes to the main
/// document's write-frontier, and merges of peer changes, which may add actors
/// and so shift the actor table that masks are indexed by. (`MaskAuthor` at an
/// unseen boundary, `PeerPut` and `SpliceText` commit on a *peer*, so they
/// only reach the main document through a later merge.)
///
/// A view whose write-frontier has a pending boundary changes what it shows
/// once a merge delivers that boundary, so merges are skipped for such views.
fn gen_view_point_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        2 => (0..2usize).prop_map(|peer| Op::Merge { peer }),
        1 => (0..2usize, any::<u8>(), any::<i64>())
            .prop_map(|(peer, key, val)| Op::PeerPut { peer, key, val }),
        1 => (0..2usize, any::<usize>(), any::<usize>(), gen_text())
            .prop_map(|(peer, pos, del, text)| Op::SpliceText { peer, pos, del, text }),
        2 => (0..2usize, any::<usize>())
            .prop_map(|(peer, at_history)| Op::MaskAuthor { peer, at_history }),
        1 => (0..2usize).prop_map(|peer| Op::RevealAuthor { peer }),
        1 => (
            proptest::option::of(any::<usize>()),
            proptest::option::of(any::<usize>()),
            proptest::option::of(any::<usize>()),
        )
            .prop_map(|(alice_at, bob_at, carol_at)| Op::BulkReplacePolicy {
                alice_at, bob_at, carol_at
            }),
        2 => any::<usize>().prop_map(|at_history| Op::MaskAuthorLocal { at_history }),
        1 => Just(Op::RevealAuthorLocal),
    ]
}

/// Read the [`Automerge`] document at the given [`ViewPoint`].
///
/// The `text` object is used to gather the marks for the object.
///
/// The `diff` between the empty document and `at` is replayed, and the body
/// asserts that the hydrated document is equivalent to the replayed document.
fn read_view(
    doc: &Automerge,
    text: &ObjId,
    at: &ViewPoint,
) -> Result<(hydrate::Value, Vec<TextMark>), TestCaseError> {
    assert_diff_replays(doc, &ViewPoint::default(), at)?;
    Ok((
        doc.hydrate(Some(at.clone())),
        doc.marks_at(text, at).unwrap(),
    ))
}

/// The patches [`hydrate::Value`] can replay.
///
/// Note that it cannot apply `Mark` patches, since these are currently marked
/// as `todo!()`. Hydrated values carry no marks, so dropping them loses nothing
/// from comparisons.
///
/// See <https://github.com/automerge/automerge/issues/1794>.
fn replayable(patches: &[Patch]) -> impl Iterator<Item = Patch> + '_ {
    patches
        .iter()
        .filter(|p| !matches!(p.action, PatchAction::Mark { .. }))
        .cloned()
}

/// Assert that `diff(from, to)`, replayed over the view at `from`, reaches the
/// view at `to`. The two view points may differ in heads, write-frontier, or
/// both, so each end of the diff can be read under a different mask.
fn assert_diff_replays(
    doc: &Automerge,
    from: &ViewPoint,
    to: &ViewPoint,
) -> Result<(), TestCaseError> {
    let mut replayed = doc.hydrate(Some(from.clone()));
    let patches = doc.diff(from, to);
    replayed
        .apply_patches(ENCODING, replayable(&patches))
        .map_err(|e| TestCaseError::fail(format!("diff did not replay: {e} ({patches:?})")))?;
    prop_assert_eq!(
        &replayed,
        &doc.hydrate(Some(to.clone())),
        "diff from {:?} to {:?} does not replay, patches: {:?}",
        from,
        to,
        patches
    );
    Ok(())
}

/// What [`a_view_is_stable_across_write_frontier_changes`] must
/// reach in some case. The first four are ways the document can move away
/// from a view:
///
/// * `current heads` — a view at the current heads with a different
///   write-frontier must not be answered from the op-set indexes,
/// * `historical heads` — the view's heads, not the current ones, must be read,
/// * `document write-frontier empty` — the document has no mask while the view
///   does,
/// * `view write-frontier empty` — the view has no mask while the document
///   does, and
/// * `merge` is a merge that changed the document under a view.
const VIEW_COVERAGE: &[&str] = &[
    "current heads",
    "historical heads",
    "document write-frontier empty",
    "view write-frontier empty",
    "merge",
];

/// View stability: a view at a [`ViewPoint`] taken from `view_point()` or
/// `view_at()` keeps reading identically however the document's write-frontier
/// changes afterwards, and across merges that do not deliver a boundary the
/// view's write-frontier is waiting for.
///
/// A generated prefix builds the document, a view point is taken at the current
/// or at a historical head set, and each subsequent [`gen_view_point_op`] must
/// leave every read of the view unchanged. When the view point is taken it must
/// read exactly like bare heads, so the stable view is also the correct one.
/// After each op, `diff` from the view point, and from the previous op's view
/// point, to the document's current view point must replay: these are diffs
/// across differing write-frontiers.
///
/// Every [`VIEW_COVERAGE`] entry must be reached in some case, so the property
/// cannot pass vacuously.
#[test]
fn a_view_is_stable_across_write_frontier_changes() {
    let config = ProptestConfig {
        source_file: Some(file!()),
        ..Default::default()
    };
    let mut runner = TestRunner::new(config);
    let coverage = RefCell::new(BTreeMap::<&'static str, u64>::new());
    let strategy = (
        proptest::collection::vec(gen_op(), 0..30),
        proptest::option::of(any::<usize>()),
        proptest::collection::vec(gen_view_point_op(), 1..8),
    );
    let result = runner.run(&strategy, |(setup, view_at, changes)| {
        let mut r = Runner::new();
        for op in setup {
            r.step(op)?;
        }
        let view_point = {
            let history = &r.main_history;
            let at = view_at.map(|i| history[i % history.len()].clone());
            let doc = r.main.document();
            match at {
                None => doc.view_point(),
                Some(heads) => doc.view_at(heads),
            }
        };
        let expected = read_view(r.main.document(), &r.text, &view_point)?;
        prop_assert_eq!(
            &read_view(
                r.main.document(),
                &r.text,
                &ViewPoint::from(view_point.heads())
            )?,
            &expected,
            "a view of the document's write-frontier disagrees with bare heads"
        );
        let view_write_frontier = view_point
            .write_frontier()
            .expect("view_point and view_at have a write frontier");
        let view_write_frontier_empty = view_write_frontier.is_empty();
        let view_write_frontier_pending = {
            let doc = r.main.document();
            view_write_frontier
                .get_write_frontier()
                .values()
                .flatten()
                .any(|hash| doc.get_change_by_hash(hash).is_none())
        };
        let mut reached = std::collections::BTreeSet::new();
        let mut previous = r.main.document().view_point();
        for op in changes {
            let merge = matches!(op, Op::Merge { .. });
            if merge && view_write_frontier_pending {
                continue;
            }
            let name = op.name();
            let heads_before = r.main.get_heads();
            r.step(op)?;
            if merge && r.main.get_heads() != heads_before {
                reached.insert("merge");
            }
            let doc = r.main.document();
            prop_assert_eq!(
                &read_view(doc, &r.text, &view_point)?,
                &expected,
                "read of the view changed after {}",
                name
            );
            let now = doc.view_point();
            assert_diff_replays(doc, &view_point, &now)?;
            assert_diff_replays(doc, &previous, &now)?;
            previous = now;
            if read_view(doc, &r.text, &ViewPoint::from(view_point.heads()))? != expected {
                reached.insert(if view_at.is_none() {
                    "current heads"
                } else {
                    "historical heads"
                });
                if doc.write_frontier().is_empty() {
                    reached.insert("document write-frontier empty");
                }
                if view_write_frontier_empty {
                    reached.insert("view write-frontier empty");
                }
            }
        }
        let mut coverage = coverage.borrow_mut();
        for category in reached {
            *coverage.entry(category).or_insert(0) += 1;
        }
        Ok(())
    });
    if let Err(e) = result {
        panic!("{}\n{}", e, runner);
    }
    let coverage = coverage.into_inner();
    eprintln!("view coverage (cases): {coverage:?}");
    for category in VIEW_COVERAGE {
        let count = coverage.get(category).copied().unwrap_or(0);
        assert!(count > 0, "no case reached {category:?}: {coverage:?}");
    }
}

/// Shrunk from `patches_replay_to_hydrate` (seed `eb795bde…`): a merge
/// delivered under a *pending* mask resolves the mask and reveals bob's
/// losing counter put and his increment in one transition. The revealed
/// increment must carry the conflict flag that the losing put introduces,
/// so the patch-replayed model agrees with `hydrate()`.
///
/// Every ingredient is load-bearing — the test fails to reach the unchanged-winner
/// counter transition if any is removed:
/// - a shared init commit that both peers fork from;
/// - alice's extra `k0` put, which gives her concurrent `k1` counter put
///   the higher opid so *she* wins the conflict;
/// - bob merging alice before incrementing, so his increment lands on the
///   conflicted counter;
/// - the mask being registered at heads main has not yet seen (pending),
///   even though the boundary is bob's *latest* heads, so once resolved
///   the mask hides nothing at all.
#[test]
fn regression_pending_empty_mask_drops_counter_conflict() {
    let alice = Author::try_from("aaaa").unwrap();
    let bob = Author::try_from("bbbb").unwrap();
    let mut main = AutoCommit::new_with_encoding(ENCODING)
        .with_actor(ActorId::from(vec![0x01]))
        .unwrap();
    main.put(ROOT, "init", 0).unwrap();
    main.commit();
    let mut a = main
        .fork_with_author(Some(alice))
        .unwrap()
        .with_actor(ActorId::from(vec![0xA0]))
        .unwrap();
    let mut b = main
        .fork_with_author(Some(bob.clone()))
        .unwrap()
        .with_actor(ActorId::from(vec![0xB0]))
        .unwrap();
    b.put(ROOT, "k1", ScalarValue::counter(0)).unwrap();
    b.commit();
    // The extra op gives alice's k1 put the higher opid: she wins.
    a.put(ROOT, "k0", 0).unwrap();
    a.commit();
    a.put(ROOT, "k1", ScalarValue::counter(0)).unwrap();
    a.commit();
    b.merge(&mut a).unwrap();
    b.increment(ROOT, "k1", -1).unwrap();
    b.commit();
    let boundary = b.get_heads();

    // Pending until the merge below imports the boundary hash; bob has no
    // ops after it, so the resolved mask hides nothing.
    main.mask_author(bob, &boundary);
    let mut model = main.hydrate(ROOT, None).unwrap();
    main.update_diff_cursor();
    main.merge(&mut b).unwrap();
    let patches = main.diff_incremental();
    model.apply_patches(ENCODING, patches.clone()).unwrap();
    assert_eq!(
        model,
        main.hydrate(ROOT, None).unwrap(),
        "patches: {patches:?}"
    );
}
