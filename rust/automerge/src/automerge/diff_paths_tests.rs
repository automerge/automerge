//! A diff reads indexes, dirty bits or clocks depending on its endpoints;
//! whichever it reads, the patches are the same.
#![allow(deprecated)]

use std::borrow::Cow;

use super::view::{ClockRange, ReadAt};
use crate::marks::{ExpandMark, Mark};
use crate::transaction::Transactable;
use crate::types::ObjMeta;
use crate::{
    ActorId, Author, AutoCommit, ChangeHash, Config, ObjId, ObjType, Patch, ReadDoc, ScalarValue,
    Value, ROOT,
};

struct Rand(u64);

impl Rand {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 33) as usize % n
    }
}

/// The diff from `before` to `after`, reading only clocks.
fn scanned(doc: &AutoCommit, before: &[ChangeHash], after: &[ChangeHash]) -> Vec<Patch> {
    let doc = &doc.doc;
    let after = ReadAt::at(Cow::Owned(doc.visible(after)));
    let clock = ClockRange::between(doc.visible(before), after);
    doc.diff_range(ObjMeta::root(), clock, true)
}

fn objects(doc: &AutoCommit) -> Vec<(ObjId, ObjType)> {
    let mut found = vec![(ROOT, ObjType::Map)];
    let mut next = 0;
    while let Some((obj, typ)) = found.get(next).cloned() {
        next += 1;
        let values: Vec<_> = match typ {
            ObjType::Map | ObjType::Table => doc
                .map_range(&obj, ..)
                .map(|i| (i.value.to_value(), i.id()))
                .collect(),
            ObjType::List => doc
                .list_range(&obj, ..)
                .map(|i| (i.value.to_value(), i.id()))
                .collect(),
            ObjType::Text => vec![],
        };
        found.extend(values.into_iter().filter_map(|(value, id)| match value {
            Value::Object(typ) => Some((id, typ)),
            _ => None,
        }));
    }
    found
}

fn edit(doc: &mut AutoCommit, rand: &mut Rand) {
    let objects = objects(doc);
    let (obj, typ) = &objects[rand.below(objects.len())];
    let len = doc.length(obj);
    let word = ["a", "bc", "é", "👨‍👩‍👧", "wxyz"][rand.below(5)];
    let new_type = [ObjType::Map, ObjType::List, ObjType::Text][rand.below(3)];
    match typ {
        ObjType::Map | ObjType::Table => {
            let key = ["k1", "k2", "k3", "k4"][rand.below(4)];
            match rand.below(8) {
                0 => drop(doc.put_object(obj, key, new_type).unwrap()),
                1 => doc.delete(obj, key).unwrap(),
                2 => doc.put(obj, key, ScalarValue::counter(5)).unwrap(),
                3 | 4 => drop(doc.increment(obj, key, rand.below(3) as i64)),
                _ => doc.put(obj, key, word).unwrap(),
            }
        }
        ObjType::List => match rand.below(8) {
            0 => drop(
                doc.insert_object(obj, rand.below(len + 1), new_type)
                    .unwrap(),
            ),
            1 if len > 0 => doc.delete(obj, rand.below(len)).unwrap(),
            2 => doc
                .insert(obj, rand.below(len + 1), ScalarValue::counter(1))
                .unwrap(),
            3 | 4 if len > 0 => drop(doc.increment(obj, rand.below(len), 2)),
            5 if len > 0 => doc.put(obj, rand.below(len), word).unwrap(),
            _ => doc.insert(obj, rand.below(len + 1), word).unwrap(),
        },
        ObjType::Text => match rand.below(8) {
            0 => drop(doc.split_block(obj, rand.below(len + 1)).unwrap()),
            1 | 2 if len > 2 => {
                let start = rand.below(len - 1);
                let end = start + 1 + rand.below(len - start);
                let name = ["bold", "link"][rand.below(2)].to_string();
                let value = [ScalarValue::Null, true.into(), "x".into()][rand.below(3)].clone();
                let expand = [ExpandMark::None, ExpandMark::Both][rand.below(2)];
                doc.mark(obj, Mark::new(name, value, start, end), expand)
                    .unwrap()
            }
            3 if len > 0 => {
                let at = rand.below(len);
                doc.splice_text(obj, at, rand.below(len - at + 1).min(3) as isize, "")
                    .unwrap()
            }
            4 if len > 0 => doc.put(obj, rand.below(len), "Q").unwrap(),
            _ => doc.splice_text(obj, rand.below(len + 1), 0, word).unwrap(),
        },
    }
}

fn replica(n: u8) -> AutoCommit {
    let mut doc = AutoCommit::from_config(Config::default().author(Some(Author::from(vec![n]))));
    doc.set_actor(ActorId::from([n; 4])).unwrap();
    doc
}

#[test]
fn every_diff_path_gives_the_same_patches() {
    let mut dirty_diffs = 0;
    for seed in 0..40 {
        let mut rand = Rand(seed);
        let mut docs = [replica(3), replica(1), replica(2)];
        let mut seen: Vec<Vec<ChangeHash>> = vec![vec![]];
        for round in 0..6 {
            for doc in &mut docs {
                for _ in 0..rand.below(8) {
                    edit(doc, &mut rand);
                }
                doc.commit();
            }
            let [main, rest @ ..] = &mut docs;
            for other in rest {
                if rand.below(3) > 0 {
                    main.merge(other).unwrap();
                }
                if rand.below(3) > 0 {
                    other.merge(main).unwrap();
                }
            }
            let mask_changed = round > 1 && rand.below(5) == 0;
            if mask_changed {
                let author = Author::from(vec![1 + rand.below(3) as u8]);
                if main.is_author_masked(&author) {
                    main.reveal_author(&author);
                } else {
                    let at = seen[rand.below(seen.len())].clone();
                    main.mask_author(author, &at);
                }
            }

            let after = main.get_heads();
            for before in &seen {
                let full = scanned(main, before, &after);
                let context = format!("seed {seed} round {round} from {before:?}");
                assert_eq!(main.diff(before, &after), full, "{context}");
                assert_eq!(main.doc.diff(before, &after), full, "{context}");
            }
            let cursor = main.diff_cursor();
            if !mask_changed {
                let full = scanned(main, cursor.heads(), &after);
                assert_eq!(main.diff_incremental(), full, "seed {seed} round {round}");
                dirty_diffs += usize::from(!full.is_empty() && !cursor.heads().is_empty());
            } else {
                main.update_diff_cursor();
            }
            seen.push(after);
        }
    }
    assert!(dirty_diffs > 80, "only {dirty_diffs} diffs read dirty bits");
}

#[test]
fn diff_from_the_cursor_reads_the_dirty_bits_and_keeps_them() {
    let mut doc = replica(1);
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, "a").unwrap();
    doc.update_diff_cursor();
    let before = doc.diff_cursor();
    doc.put(&list, 0, "A").unwrap();
    let heads = doc.get_heads();

    let patches = doc.diff(before.clone(), &heads);
    assert_eq!(patches.len(), 1);
    assert_eq!(doc.diff_incremental(), patches);

    // With no row dirty, only a diff which reads the clocks sees the edit.
    let after = doc.diff_cursor();
    doc.put(&list, 0, "B").unwrap();
    doc.commit();
    doc.doc.ops_mut().clear_dirty();
    let now = doc.view_point();
    assert!(doc.diff(after, now.clone()).is_empty());
    assert_eq!(doc.diff(before, now).len(), 1);
}

#[test]
fn a_repeated_diff_follows_the_document() {
    let mut doc = replica(2);
    doc.put(ROOT, "a", 1).unwrap();
    let before = doc.get_heads();
    let mut other = doc.fork_with_author(Some(Author::from(vec![9]))).unwrap();
    other.put(ROOT, "b", 2).unwrap();
    doc.merge(&mut other).unwrap();
    doc.put(ROOT, "c", 3).unwrap();
    let after = doc.get_heads();
    let check = |doc: &mut AutoCommit, patches: usize| {
        for _ in 0..2 {
            let diff = doc.diff(&before, &after);
            assert_eq!(diff, scanned(doc, &before, &after));
            assert_eq!(diff.len(), patches);
        }
    };
    check(&mut doc, 2);
    doc.mask_author(Author::from(vec![9]), &before);
    check(&mut doc, 1);
    doc.reveal_author(&Author::from(vec![9]));
    check(&mut doc, 2);
    // a boundary which is unknown until `later` arrives
    let mut later = other.fork();
    later.put(ROOT, "d", 4).unwrap();
    doc.mask_author(Author::from(vec![9]), &later.get_heads());
    check(&mut doc, 1);
    doc.merge(&mut later).unwrap();
    check(&mut doc, 2);
}
