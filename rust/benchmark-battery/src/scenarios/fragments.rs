//! Matched unattested and attested benchmarks over identical fragment
//! histories.
//!
//! Both modes use the same actors, author keys, operations and commit times,
//! so every change hash and fragment boundary matches between them. Ed25519
//! signing is done during setup, so timed loops measure only Automerge's own
//! verification, publication and admission work.

use std::collections::HashSet;
use std::hint::black_box;

use benchmark_battery::automerge::signature::ed25519;
use benchmark_battery::automerge::transaction::{CommitOptions, Transactable};
use benchmark_battery::automerge::{
    ActorId, Author, Automerge, ChangeHash, Config, Fragment, FragmentMeta, LoadOptions, ObjId,
    ObjType, SignatureBatchOutcome, ROOT,
};
use ed25519_dalek::{Signer, SigningKey};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::{Benchmark, MemoryBenchmark, SampledBenchmark, SeriesBenchmark};

const BUILD_COMMITS: u64 = 2_000;
const DEEP_HISTORY_COMMITS: u64 = 5_000;
const MULTI_ACTOR_COMMITS: usize = 2_000;
const ACTOR_SWEEP: [usize; 3] = [10, 100, 1_000];

const INC_BASE_CHARS: usize = 5_000;
const INC_STEPS: usize = 100;
const INC_EDITS_PER_STEP: usize = 50;

pub fn benchmarks() -> Vec<Benchmark> {
    let mut benchmarks: Vec<Benchmark> = vec![
        SampledBenchmark::no_setup(
            "fragments",
            "fragments/build/deep_history_2000/unsigned",
            || {
                let (_, author) = credentials(0);
                Box::new(move || {
                    black_box(deep_history(unsigned_doc(&author), BUILD_COMMITS));
                })
            },
        )
        .into(),
        SampledBenchmark::no_setup(
            "fragments",
            "fragments/build/deep_history_2000/signing_unpublished",
            || {
                let (_, author) = credentials(0);
                Box::new(move || {
                    black_box(deep_history(signing_doc(&author), BUILD_COMMITS));
                })
            },
        )
        .into(),
        SampledBenchmark::no_setup(
            "fragments",
            "fragments/build/deep_history_2000/signing_verified",
            || {
                let (key, author) = credentials(0);
                let mut reference = deep_history(signing_doc(&author), BUILD_COMMITS);
                let signatures = sign_requested(&mut reference, &key);
                Box::new(move || {
                    let mut doc = deep_history(signing_doc(&author), BUILD_COMMITS);
                    insert_all(&mut doc, signatures.iter().copied());
                    black_box(doc);
                })
            },
        )
        .into(),
    ];

    let histories = std::iter::once(History::Deep).chain(ACTOR_SWEEP.map(History::Actors));
    for history in histories.clone() {
        for signed in [false, true] {
            let mode = if signed { "signed" } else { "unsigned" };
            benchmarks.push(
                SampledBenchmark::no_setup(
                    "fragments",
                    leaked(format!("fragments/export/{}/{mode}", history.label())),
                    move || {
                        let doc = history.doc(signed);
                        Box::new(move || {
                            black_box(doc.fragments(..));
                        })
                    },
                )
                .into(),
            );
        }
    }

    benchmarks.push(
        SampledBenchmark::no_setup(
            "fragments",
            "fragments/load/deep_history_5000/snapshot",
            || {
                let snapshot = History::Deep.doc(false).save();
                Box::new(move || {
                    black_box(Automerge::load(&snapshot).unwrap());
                })
            },
        )
        .into(),
    );
    for history in histories {
        for stream in [
            Stream::Unsigned,
            Stream::SignedInOrder,
            Stream::SignedReversed,
        ] {
            benchmarks.push(
                SampledBenchmark::no_setup(
                    "fragments",
                    leaked(format!(
                        "fragments/load/{}/{}",
                        history.label(),
                        stream.label()
                    )),
                    move || {
                        let bytes = stream.bytes(history);
                        Box::new(move || {
                            black_box(stream.load(&bytes));
                        })
                    },
                )
                .into(),
            );
        }
    }

    benchmarks.push(
        SeriesBenchmark {
            group: "fragments",
            name: "fragments/incremental_load_50_edits/unsigned",
            steps: INC_STEPS,
            setup: || incremental_series(false),
        }
        .into(),
    );
    benchmarks.push(
        SeriesBenchmark {
            group: "fragments",
            name: "fragments/incremental_load_50_edits/signed",
            steps: INC_STEPS,
            setup: || incremental_series(true),
        }
        .into(),
    );

    benchmarks.extend(memory_benchmarks().into_iter().map(Into::into));
    benchmarks
}

fn memory_benchmarks() -> Vec<MemoryBenchmark> {
    let mut benchmarks = Vec::new();
    for history in [History::Deep, History::Actors(100), History::Actors(1_000)] {
        for (mode, stream) in [
            ("unsigned", Stream::Unsigned),
            ("signed", Stream::SignedInOrder),
        ] {
            let name = leaked(format!("memory/fragments_load/{}/{mode}", history.label()));
            #[cfg(feature = "memory")]
            benchmarks.push(MemoryBenchmark::new("memory", name, move || {
                let bytes = stream.bytes(history);
                Box::new(move || crate::memory::measure(|| stream.load(&bytes)))
            }));
            #[cfg(not(feature = "memory"))]
            {
                let _ = stream;
                benchmarks.push(MemoryBenchmark::unavailable("memory", name));
            }
        }
    }
    benchmarks
}

#[derive(Clone, Copy)]
enum History {
    Deep,
    Actors(usize),
}

impl History {
    fn label(self) -> String {
        match self {
            Self::Deep => format!("deep_history_{DEEP_HISTORY_COMMITS}"),
            Self::Actors(count) => format!("actors_{count}"),
        }
    }

    fn doc(self, signed: bool) -> Automerge {
        let (unsigned, signed_doc) = self.pair();
        if signed {
            signed_doc
        } else {
            unsigned
        }
    }

    /// The same history written unsigned and signed, every signed change
    /// published.
    fn pair(self) -> (Automerge, Automerge) {
        let build = |doc| match self {
            Self::Deep => deep_history(doc, DEEP_HISTORY_COMMITS),
            Self::Actors(count) => multi_actor_history(doc, count, MULTI_ACTOR_COMMITS),
        };
        let (key, author) = credentials(0);
        let unsigned = build(unsigned_doc(&author));
        let mut signed = build(signing_doc(&author));
        let signatures = sign_requested(&mut signed, &key);
        insert_all(&mut signed, signatures);
        assert!(!signed.has_unpublished_changes());
        assert_eq!(unsigned.get_heads(), signed.get_heads());
        assert_eq!(fragment_heads(&unsigned), fragment_heads(&signed));
        (unsigned, signed)
    }
}

#[derive(Clone, Copy)]
enum Stream {
    Unsigned,
    SignedInOrder,
    SignedReversed,
}

impl Stream {
    fn label(self) -> &'static str {
        match self {
            Self::Unsigned => "unsigned",
            Self::SignedInOrder => "signed_in_order",
            Self::SignedReversed => "signed_reversed",
        }
    }

    fn bytes(self, history: History) -> Vec<u8> {
        let mut fragments = history.doc(!matches!(self, Self::Unsigned)).fragments(..);
        if matches!(self, Self::SignedReversed) {
            fragments.reverse();
        }
        wire(fragments)
    }

    fn load(self, bytes: &[u8]) -> Automerge {
        load(!matches!(self, Self::Unsigned), bytes)
    }
}

fn load(signed: bool, bytes: &[u8]) -> Automerge {
    if signed {
        Automerge::load_with_options(bytes, attested_load()).unwrap()
    } else {
        Automerge::load(bytes).unwrap()
    }
}

fn wire(fragments: Vec<Fragment>) -> Vec<u8> {
    fragments.into_iter().flat_map(|f| f.bytes).collect()
}

fn fragment_heads(doc: &Automerge) -> HashSet<ChangeHash> {
    doc.fragments_meta(..).iter().map(|f| f.head).collect()
}

fn leaked(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
}

fn actor_id(index: usize) -> ActorId {
    ActorId::from(&(index as u64 + 1).to_be_bytes()[..])
}

fn credentials(index: u64) -> (SigningKey, Author<'static>) {
    let mut seed = [0u8; 32];
    seed[..8].copy_from_slice(&(index + 1).to_le_bytes());
    seed[8..16].copy_from_slice(&0x9e37_79b9_7f4a_7c15u64.to_le_bytes());
    let key = SigningKey::from_bytes(&seed);
    let author = Author::from(key.verifying_key().to_bytes().to_vec());
    (key, author)
}

fn unsigned_doc(author: &Author<'static>) -> Automerge {
    Automerge::from_config(Config::default().author(Some(author.clone())))
}

fn signing_doc(author: &Author<'static>) -> Automerge {
    Automerge::from_config(Config::default().attested(author.clone()).unwrap())
}

/// Receiving replicas take a key of their own that never signs.
fn attested_load() -> LoadOptions {
    LoadOptions::new()
        .attested(credentials(u64::MAX / 2).1)
        .unwrap()
}

fn sign_requested(doc: &mut Automerge, key: &SigningKey) -> Vec<(ChangeHash, ed25519::Signature)> {
    doc.signing_requests()
        .unwrap()
        .iter()
        .map(|request| {
            let signature = key.sign(request.message()).to_bytes();
            (request.hash(), ed25519::Signature::from_bytes(signature))
        })
        .collect()
}

fn insert_all(
    doc: &mut Automerge,
    signatures: impl IntoIterator<Item = (ChangeHash, ed25519::Signature)>,
) {
    match doc.insert_signatures(signatures) {
        SignatureBatchOutcome::Completed { insertions } => {
            for insertion in insertions {
                insertion.result.unwrap();
            }
        }
        other => panic!("signature batch did not complete: {other:?}"),
    }
}

#[allow(deprecated)]
fn deep_history(doc: Automerge, commits: u64) -> Automerge {
    let mut doc = doc.with_actor(actor_id(0)).unwrap();
    for step in 0..commits {
        let mut tx = doc.transaction();
        tx.put(ROOT, "x", step as i64).unwrap();
        tx.put(ROOT, "y", (step * 3) as i64).unwrap();
        tx.commit_with(CommitOptions::default().with_time(step as i64));
    }
    doc
}

#[allow(deprecated)]
fn multi_actor_history(mut doc: Automerge, actor_count: usize, commits: usize) -> Automerge {
    for step in 0..commits {
        doc = doc.with_actor(actor_id(step % actor_count)).unwrap();
        let mut tx = doc.transaction();
        tx.put(ROOT, format!("k{}", step % 32), step as i64)
            .unwrap();
        tx.commit_with(CommitOptions::default().with_time(step as i64));
    }
    doc
}

struct TextEdits {
    base: Vec<usize>,
    steps: Vec<Vec<(usize, i64)>>,
}

impl TextEdits {
    fn new() -> Self {
        let mut rng = StdRng::seed_from_u64(2026);
        let base = (0..INC_BASE_CHARS)
            .map(|len| rng.random_range(0..=len))
            .collect();
        let mut len = INC_BASE_CHARS;
        let mut time = INC_BASE_CHARS as i64;
        let steps = (0..INC_STEPS)
            .map(|_| {
                (0..INC_EDITS_PER_STEP)
                    .map(|_| {
                        let pos = rng.random_range(0..=len);
                        len += 1;
                        time += 1;
                        (pos, time)
                    })
                    .collect()
            })
            .collect();
        Self { base, steps }
    }

    #[allow(deprecated)]
    fn write_base(&self, doc: Automerge) -> (Automerge, ObjId) {
        let mut doc = doc.with_actor(actor_id(0)).unwrap();
        let mut tx = doc.transaction();
        let text = tx.put_object(ROOT, "content", ObjType::Text).unwrap();
        tx.commit_with(CommitOptions::default().with_time(0));
        for (index, &pos) in self.base.iter().enumerate() {
            let mut tx = doc.transaction();
            tx.splice_text(&text, pos, 0, "a").unwrap();
            tx.commit_with(CommitOptions::default().with_time(index as i64 + 1));
        }
        (doc, text)
    }

    fn write_step(&self, doc: &mut Automerge, text: &ObjId, step: usize) {
        for &(pos, time) in &self.steps[step] {
            let mut tx = doc.transaction();
            tx.splice_text(text, pos, 0, ".").unwrap();
            tx.commit_with(CommitOptions::default().with_time(time));
        }
    }
}

fn incremental_series(signed: bool) -> Box<dyn FnMut(usize)> {
    let (key, author) = credentials(0);
    let edits = TextEdits::new();
    let (mut sender, text) = edits.write_base(if signed {
        signing_doc(&author)
    } else {
        unsigned_doc(&author)
    });

    let mut step_signatures = Vec::new();
    if signed {
        let signatures = sign_requested(&mut sender, &key);
        insert_all(&mut sender, signatures);
        let mut rehearsal = sender.clone();
        for step in 0..INC_STEPS {
            edits.write_step(&mut rehearsal, &text, step);
            let signatures = sign_requested(&mut rehearsal, &key);
            insert_all(&mut rehearsal, signatures.iter().copied());
            step_signatures.push(signatures);
        }
    }

    let base = sender.fragments(..);
    let mut delivered: HashSet<ChangeHash> = base
        .iter()
        .flat_map(|f| f.meta.members.iter().copied())
        .collect();
    let mut receiver = load(signed, &wire(base));
    assert_eq!(sender.get_heads(), receiver.get_heads());

    Box::new(move |step| {
        edits.write_step(&mut sender, &text, step);
        if signed {
            insert_all(&mut sender, step_signatures[step].iter().copied());
        }
        let delta: Vec<FragmentMeta> = sender
            .fragments_meta(..)
            .into_iter()
            .filter(|f| f.members.iter().any(|m| !delivered.contains(m)))
            .collect();
        delivered.extend(delta.iter().flat_map(|f| f.members.iter().copied()));
        let fragments = sender.fragments_from_meta(delta).unwrap();
        receiver.apply_fragments(&fragments).unwrap();
        assert_eq!(sender.get_heads(), receiver.get_heads());
    })
}
