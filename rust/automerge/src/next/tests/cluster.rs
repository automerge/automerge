//! The same random edits and deliveries, made to a cluster of root documents
//! and one of `next` documents, must have the same results.
//!
//! `AUTOMERGE_FUZZ_STEPS` sets the length of a run, and `AUTOMERGE_FUZZ_SEED`
//! the seed.

use super::*;

const ACTORS: usize = 4;

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn percent(&mut self, p: usize) -> bool {
        self.below(100) < p
    }
}

fn env(name: &str) -> Option<u64> {
    let value = std::env::var(name).ok()?;
    Some(value.parse().expect(name))
}

#[derive(Clone, Copy, Debug)]
enum Delivery {
    Merge,
    MissingChanges,
    OutOfOrder(u64),
    Fragments,
    WholeSave,
}

/// One side of the comparison, named by hash whatever its documents use.
trait Side: Sized {
    fn new(n: usize) -> Self;
    fn setup(&mut self);
    fn edit(&mut self, seed: u64);
    fn head_hashes(&mut self) -> Vec<ChangeHash>;
    fn merge(&mut self, other: &mut Self);
    fn save_after(&mut self, hashes: &[ChangeHash]) -> Vec<u8>;
    fn fragments_after(&mut self, hashes: &[ChangeHash]) -> Vec<Vec<u8>>;
    fn changes(&mut self, have: &[ChangeHash]) -> Vec<Change>;
    fn apply(&mut self, change: Change);
    fn load_incremental(&mut self, data: &[u8]);
    fn save_as(&mut self, format: SaveFormat) -> Vec<u8>;
    fn has(&mut self, hash: &ChangeHash) -> bool;
    fn isolate_to(&mut self, hashes: &[ChangeHash]);
    fn end_isolation(&mut self);
    fn fork_save(&mut self, hashes: &[ChangeHash]) -> Vec<u8>;
    fn patches(&mut self) -> Vec<Patch>;
    fn diff_from(&mut self, hashes: &[ChangeHash]) -> Vec<Patch>;
    fn old_text(&mut self, hashes: &[ChangeHash]) -> String;
    fn missing(&mut self) -> Vec<ChangeHash>;
}

macro_rules! side {
    ($doc:ty, $read:path, $transact:path, $names:expr, $ok:expr, $fragments:expr) => {
        impl Side for $doc {
            #[allow(deprecated)]
            fn new(n: usize) -> Self {
                Self::new().with_actor(actor(n)).unwrap()
            }

            fn setup(&mut self) {
                use $transact as _;
                self.put_object(ROOT, "map", ObjType::Map).unwrap();
                self.put_object(ROOT, "list", ObjType::List).unwrap();
                self.put_object(ROOT, "text", ObjType::Text).unwrap();
                let counter = crate::ScalarValue::counter(0);
                self.put(ROOT, "counter", counter).unwrap();
                self.commit_with(untimed());
            }

            fn edit(&mut self, seed: u64) {
                use {$read as _, $transact as _};
                let mut rng = Rng(seed | 1);
                let obj = |doc: &Self, key: &str| match doc.get(ROOT, key).unwrap() {
                    Some((Value::Object(_), id)) => id,
                    other => panic!("{key}: {other:?}"),
                };
                let map: ObjId = obj(self, "map");
                let list = obj(self, "list");
                let text = obj(self, "text");
                for _ in 0..1 + rng.below(3) {
                    let key = format!("k{}", rng.below(8));
                    let n = rng.next() as i64;
                    let len = self.length(&list);
                    let width = self.length(&text);
                    match rng.below(10) {
                        0 => self.put(&map, key, n).unwrap(),
                        1 if self.get(&map, &key).unwrap().is_some() => {
                            self.delete(&map, key).unwrap()
                        }
                        2 => self.insert(&list, rng.below(len + 1), n).unwrap(),
                        3 if len > 0 => self.delete(&list, rng.below(len)).unwrap(),
                        4 if len > 0 => self.put(&list, rng.below(len), n).unwrap(),
                        5 | 6 => {
                            let del = rng.below(width.min(3) + 1);
                            let at = rng.below(width + 1 - del);
                            self.splice_text(&text, at, del as isize, "ab").unwrap()
                        }
                        7 if width >= 2 => {
                            let start = rng.below(width - 1);
                            let end = start + 1 + rng.below(width - start - 1);
                            let mark = Mark::new("bold".into(), rng.percent(70), start, end);
                            self.mark(&text, mark, ExpandMark::Both).unwrap();
                        }
                        8 => self.increment(ROOT, "counter", n % 10).unwrap(),
                        _ => {
                            let inner = self.put_object(&map, key, ObjType::Map).unwrap();
                            self.put(&inner, "x", n).unwrap();
                        }
                    }
                }
                self.commit_with(untimed());
            }

            fn head_hashes(&mut self) -> Vec<ChangeHash> {
                self.document().head_hashes()
            }

            fn merge(&mut self, other: &mut Self) {
                self.merge(other).unwrap();
            }

            fn save_after(&mut self, hashes: &[ChangeHash]) -> Vec<u8> {
                let names = $names(self, hashes);
                $ok(self.save_after(&names))
            }

            fn fragments_after(&mut self, hashes: &[ChangeHash]) -> Vec<Vec<u8>> {
                let names = $names(self, hashes);
                $fragments(self, &names)
            }

            fn changes(&mut self, have: &[ChangeHash]) -> Vec<Change> {
                let names = $names(self, have);
                $ok(self.get_changes(&names))
            }

            fn apply(&mut self, change: Change) {
                self.apply_changes([change]).unwrap();
            }

            fn load_incremental(&mut self, data: &[u8]) {
                self.load_incremental(data).unwrap();
            }

            fn save_as(&mut self, format: SaveFormat) -> Vec<u8> {
                self.document().save_with_options(SaveOptions {
                    format,
                    retain_orphans: false,
                    ..Default::default()
                })
            }

            fn has(&mut self, hash: &ChangeHash) -> bool {
                use $read as _;
                (&*self).get_change_by_hash(hash).is_some()
            }

            fn isolate_to(&mut self, hashes: &[ChangeHash]) {
                let names = $names(self, hashes);
                $ok(self.isolate(&names));
            }

            fn end_isolation(&mut self) {
                self.integrate();
            }

            fn fork_save(&mut self, hashes: &[ChangeHash]) -> Vec<u8> {
                let names = $names(self, hashes);
                self.fork_at(names).unwrap().save_as(SaveFormat::BundleNext)
            }

            fn patches(&mut self) -> Vec<Patch> {
                self.diff_incremental()
            }

            fn diff_from(&mut self, hashes: &[ChangeHash]) -> Vec<Patch> {
                let names = $names(self, hashes);
                let heads = self.get_heads();
                $ok(self.diff(names, heads))
            }

            fn old_text(&mut self, hashes: &[ChangeHash]) -> String {
                use $read as _;
                let names = $names(self, hashes);
                match self.get(ROOT, "text").unwrap() {
                    Some((_, text)) => (&*self).text_at(&text, names).unwrap(),
                    None => String::new(),
                }
            }

            fn missing(&mut self) -> Vec<ChangeHash> {
                use $read as _;
                self.document();
                $ok((&*self).get_missing_deps(&[]))
            }
        }
    };
}

side!(
    crate::AutoCommit,
    crate::ReadDoc,
    crate::transaction::Transactable,
    |_: &mut crate::AutoCommit, hashes: &[ChangeHash]| hashes.to_vec(),
    std::convert::identity,
    |doc: &mut crate::AutoCommit, heads: &[ChangeHash]| {
        let fragments = doc.fragments_since(heads, ..);
        doc.bundle_fragments(fragments)
    }
);
side!(
    AutoCommit,
    crate::next::ReadDoc,
    crate::next::transaction::Transactable,
    |doc: &mut AutoCommit, hashes: &[ChangeHash]| doc.hashes_to_change_ids(hashes).unwrap(),
    |result: Result<_, AutomergeError>| result.unwrap(),
    |doc: &mut AutoCommit, heads: &[ChangeId]| {
        let fragments = doc.fragments_since(heads, ..).unwrap();
        fragments.into_iter().map(|f| f.bytes).collect::<Vec<_>>()
    }
);

fn deliver<D: Side>(docs: &mut [D], from: usize, to: usize, how: Delivery) {
    let [a, b] = docs.get_disjoint_mut([from, to]).unwrap();
    let mut known = b.head_hashes();
    if !matches!(how, Delivery::Merge | Delivery::WholeSave) {
        known.retain(|hash| a.has(hash));
    }
    match how {
        Delivery::Merge => b.merge(a),
        Delivery::MissingChanges => b.load_incremental(&a.save_after(&known)),
        Delivery::OutOfOrder(seed) => {
            let mut rng = Rng(seed | 1);
            // By hash, as the two sides may list concurrent changes differently.
            let mut changes = a.changes(&known);
            changes.sort_by_key(Change::hash);
            while !changes.is_empty() {
                b.apply(changes.swap_remove(rng.below(changes.len())));
            }
        }
        Delivery::Fragments => {
            for bytes in a.fragments_after(&known) {
                b.load_incremental(&bytes);
            }
        }
        Delivery::WholeSave => b.load_incremental(&a.save_as(SaveFormat::BundleNext)),
    }
}

fn cluster<D: Side>() -> Vec<D> {
    let mut docs: Vec<D> = (0..ACTORS).map(D::new).collect();
    docs[0].setup();
    for to in 1..ACTORS {
        deliver(&mut docs, 0, to, Delivery::Merge);
    }
    docs
}

/// `doc` saved, and loaded without checking its hashes.
fn reload_unchecked(doc: &mut AutoCommit) -> AutoCommit {
    let actor = doc.get_actor().clone();
    let loaded = crate::storage::bundle_next::reopen_unchecked(doc.document());
    loaded.clone().into_audit().unwrap().validate_document();
    #[allow(deprecated)]
    let mut loaded = AutoCommit::from_document(loaded).with_actor(actor).unwrap();
    loaded.update_diff_cursor();
    loaded
}

fn check(root: &mut crate::AutoCommit, next: &mut AutoCommit, at: &str) {
    let ids = |doc: &crate::Automerge| -> HashMap<(ActorId, u64), ChangeHash> {
        let changes = doc.get_changes(&[]);
        changes
            .iter()
            .map(|c| ((c.actor_id().clone(), c.seq()), c.hash()))
            .collect()
    };
    let hashes = ids(root.document());
    let doc = next.document();
    let graph = &doc.change_graph;
    for (i, rebuilt) in doc.every_hash().into_iter().enumerate() {
        let (actor, seq) = graph.actor_seq(crate::change_graph::NodeIdx(i as u32));
        let id = (doc.ops.actors[actor].clone(), seq);
        assert_eq!(hashes[&id], rebuilt, "{at}: hash of {id:?}");
    }

    let same_save = root.save_as(SaveFormat::BundleNext) == next.save_as(SaveFormat::BundleNext);
    assert!(same_save, "{at}: saves differ");

    let sorted = |doc: &crate::Automerge| {
        let mut fragments = doc.fragments(..);
        for f in &mut fragments {
            f.members.sort();
            f.checkpoints.sort();
            f.boundary.sort();
        }
        fragments.sort_by_key(|f| f.head);
        fragments
    };
    let audit = next.document().clone().into_audit().unwrap();
    audit.validate_document();
    let fragments = sorted(root.document());
    assert_eq!(fragments, sorted(&audit), "{at}: fragments");
    check_fragments(&fragments, next, at);
    check_bundles(next, at);

    let document = next.save_as(SaveFormat::Document);
    let reloaded = crate::Automerge::load(&document).unwrap();
    assert_eq!(ids(&reloaded), hashes, "{at}: document save");
    let mut reloaded = AutoCommit::load(&next.save()).unwrap();
    assert_eq!(reloaded.head_hashes(), next.head_hashes(), "{at}: reload");
    reloaded.edit(1);
}

fn check_fragments(expected: &[crate::Fragment], next: &mut AutoCommit, at: &str) {
    let fragments = next.fragments(..);
    assert_eq!(fragments.len(), expected.len(), "{at}: fragments");
    assert_eq!(
        fragments.iter().map(|f| f.meta.clone()).collect::<Vec<_>>(),
        next.fragments_meta(..)
    );
    for fragment in fragments {
        let meta = &fragment.meta;
        let i = expected.binary_search_by_key(&meta.head, |f| f.head);
        let expected = &expected[i.expect("a fragment the root has")];
        assert_eq!(meta.level, expected.level, "{at}");
        assert_eq!(meta.boundary, expected.boundary, "{at}");
        assert_eq!(meta.checkpoints, expected.checkpoints, "{at}");
        let mut members = next.change_ids_to_hashes(&meta.members).unwrap();
        members.sort();
        assert_eq!(members, expected.members, "{at}");
        expected.parse_with_signatures(&fragment.bytes).unwrap();
        assert_eq!(next.get_fragment(meta.head).as_ref(), Some(&fragment));
    }
}

/// Any changes at all, bundled, are the same changes when read back.
fn check_bundles(next: &mut AutoCommit, at: &str) {
    use crate::change_graph::NodeIdx;
    use crate::storage::{parse::Input, Chunk};

    let doc = next.document();
    let mut rng = Rng(doc.change_graph.len() as u64);
    let sets: Vec<Vec<_>> = [2, 10, 50, 90]
        .into_iter()
        .map(|percent| {
            let nodes = (0..doc.change_graph.len() as u32).map(NodeIdx);
            nodes.filter(|_| rng.percent(percent)).collect()
        })
        .filter(|set: &Vec<_>| !set.is_empty())
        .collect();
    let bundles = doc.bundle_each(sets.clone());
    for (set, bytes) in sets.iter().zip(bundles) {
        let (_, Chunk::BundleNext(bundle)) = Chunk::parse(Input::new(&bytes)).unwrap() else {
            panic!("expected a bundle");
        };
        let mut read = bundle.to_changes().unwrap();
        let mut expected = doc.changes_at(&set.iter().copied().collect());
        read.sort_by_key(Change::hash);
        expected.sort_by_key(Change::hash);
        assert_eq!(read, expected, "{at}: bundled changes");
    }
}

fn run(seed: u64, steps: usize) {
    let _small = SmallFragments::new(2 + (seed % 3) as usize);
    let mut rng = Rng(seed);
    let mut root: Vec<crate::AutoCommit> = cluster();
    let mut next: Vec<AutoCommit> = cluster();
    let mut past: Vec<Vec<ChangeHash>> = vec![root[0].head_hashes()];
    let mut most_freed = 0;

    for step in 0..steps {
        let i = rng.below(ACTORS);
        let seed = rng.next();
        let at = format!("step {step}, document {i}");
        let old = past[rng.below(past.len())].clone();
        match rng.below(100) {
            0..=64 => {
                root[i].edit(seed);
                next[i].edit(seed);
            }
            65..=68 if old.iter().all(|h| root[i].has(h)) => {
                root[i].isolate_to(&old);
                next[i].isolate_to(&old);
                root[i].edit(seed);
                next[i].edit(seed);
                root[i].end_isolation();
                next[i].end_isolation();
            }
            69..=70 if old.iter().all(|h| root[i].has(h)) => {
                assert_eq!(root[i].old_text(&old), next[i].old_text(&old), "{at}");
                assert_eq!(root[i].diff_from(&old), next[i].diff_from(&old), "{at}");
                assert_eq!(root[i].fork_save(&old), next[i].fork_save(&old), "{at}");
            }
            _ => {
                let from = (i + 1 + rng.below(ACTORS - 1)) % ACTORS;
                let how = match rng.below(20) {
                    0..=9 => Delivery::Merge,
                    10..=14 => Delivery::MissingChanges,
                    15..=16 => Delivery::OutOfOrder(seed),
                    17..=18 => Delivery::Fragments,
                    _ => Delivery::WholeSave,
                };
                deliver(&mut root, from, i, how);
                deliver(&mut next, from, i, how);
                assert_eq!(next[i].missing(), [], "{at}: {how:?}");
            }
        }
        let heads = root[i].head_hashes();
        assert_eq!(heads, next[i].head_hashes(), "{at}: heads");
        assert_eq!(root[i].patches(), next[i].patches(), "{at}: patches");
        past.push(heads);
        most_freed = most_freed.max(freed(&mut next[i]));
        if step % 40 == 39 {
            next[i] = reload_unchecked(&mut next[i]);
        }
        if step % 100 == 99 {
            check(&mut root[i], &mut next[i], &at);
        }
    }
    for (i, (root, next)) in root.iter_mut().zip(&mut next).enumerate() {
        check(root, next, &format!("the end, document {i}"));
    }
    assert!(most_freed > steps / 4, "{most_freed} freed");
}

#[test]
fn root_and_next_clusters_agree() {
    let steps = env("AUTOMERGE_FUZZ_STEPS").unwrap_or(500) as usize;
    match env("AUTOMERGE_FUZZ_SEED") {
        Some(seed) => run(seed, steps),
        None => (1..=3).for_each(|n| run(0x5eed_1234_abcd_0000 + n, steps)),
    }
}

#[test]
fn a_document_keeps_the_hashes_a_fresh_load_keeps() {
    let _small = SmallFragments::new(3);
    let mut docs: Vec<AutoCommit> = cluster();
    let mut rng = Rng(0x1dea);
    for _ in 0..400 {
        let i = rng.below(ACTORS);
        docs[i].edit(rng.next());
        if rng.percent(20) {
            deliver(&mut docs, i, (i + 1) % ACTORS, Delivery::Merge);
        }
    }
    for doc in &mut docs {
        let mut loaded = AutoCommit::load(&doc.save()).unwrap();
        let kept = |doc: &mut AutoCommit| -> BTreeSet<ChangeHash> {
            let graph = &doc.document().change_graph;
            (0..graph.len())
                .filter_map(|i| graph.index_to_hash(i))
                .collect()
        };
        let extra = kept(doc).len() - kept(&mut loaded).len();
        assert!(kept(&mut loaded).is_subset(&kept(doc)));
        assert!(extra <= 8.max(doc.document().change_graph.len() / 8));
    }
}
