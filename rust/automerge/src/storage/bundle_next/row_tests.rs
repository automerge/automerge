//! Bundles whose rows are not the ones their changes make are refused, though
//! every hash they name is right.

use std::borrow::Cow;

use super::BundleNext;
use crate::marks::{ExpandMark, Mark};
use crate::op_set2::columns::Columns;
use crate::op_set2::types::{Action, KeyRef};
use crate::op_set2::{OpBuilder, OpSet, ScalarValue};
use crate::storage::parse::Input;
use crate::storage::Chunk;
use crate::transaction::Transactable;
use crate::types::{ElemId, ObjId, OpId};
use crate::{ActorId, AutoCommit, Automerge, ObjType, SaveFormat, SaveOptions, TextEncoding, ROOT};

type Row = (OpBuilder<'static>, Vec<OpId>);

fn bundle_of(doc: &Automerge) -> BundleNext {
    let bytes = doc.save_with_options(SaveOptions {
        format: SaveFormat::BundleNext,
        ..Default::default()
    });
    match Chunk::parse(Input::new(&bytes)).unwrap() {
        (_, Chunk::BundleNext(bundle)) => *bundle,
        _ => panic!("expected a bundle"),
    }
}

fn rows_of(ops: &OpSet) -> Vec<Row> {
    ops.iter()
        .map(|op| {
            let succ = op.succ().collect();
            let key = match &op.key {
                KeyRef::Map(s) => KeyRef::Map(Cow::Owned(s.to_string())),
                KeyRef::Seq(e) => KeyRef::Seq(*e),
            };
            let row = OpBuilder {
                id: op.id,
                obj: op.obj,
                action: op.action,
                key,
                value: op.value.clone().into_owned(),
                insert: op.insert,
                expand: op.expand,
                mark_name: op.mark_name.map(|s| Cow::Owned(s.to_string())),
                pred: vec![],
            };
            (row, succ)
        })
        .collect()
}

fn columns(rows: &[Row]) -> Columns {
    let ops = || rows.iter().map(|(op, _)| op);
    let succ = || rows.iter().flat_map(|(_, succ)| succ);
    let value: Vec<u8> = ops()
        .filter_map(|op| op.value.to_raw())
        .flat_map(|raw| raw.to_vec())
        .collect();
    let mut cols = Columns::default();
    cols.id_actor = ops().map(|op| op.id.actoridx()).collect();
    cols.id_ctr = ops().map(|op| op.id.counter() as u32).collect();
    cols.obj_actor = ops().map(|op| op.obj.actor()).collect();
    cols.obj_ctr = ops().map(|op| op.obj.counter().map(|c| c as u32)).collect();
    cols.key_actor = ops().map(|op| op.key.actor()).collect();
    cols.key_ctr = ops()
        .map(|op| op.key.icounter().map(|c| c as u32))
        .collect();
    cols.key_str = ops()
        .map(|op| op.key.key_str().map(|s| s.into_owned()))
        .collect();
    cols.succ_count = rows.iter().map(|(_, succ)| succ.len() as u32).collect();
    cols.succ_actor = succ().map(|id| id.actoridx()).collect();
    cols.succ_ctr = succ().map(|id| id.counter() as u32).collect();
    cols.insert = ops().map(|op| op.insert).collect();
    cols.action = ops().map(|op| op.action).collect();
    cols.value_meta = ops().map(|op| op.value.meta()).collect();
    cols.value = hexane::RawColumn::load(&value).unwrap();
    cols.mark_name = ops()
        .map(|op| op.mark_name.as_ref().map(|s| s.to_string()))
        .collect();
    cols.expand = ops().map(|op| op.expand).collect();
    cols
}

/// `good` with its op rows replaced, naming the hashes `rows` give its
/// members, if they give any.
fn with_rows(good: &BundleNext, rows: &[Row]) -> BundleNext {
    let mut bundle = good.clone();
    bundle.ops.cols = columns(rows);
    let mut named = std::mem::take(&mut bundle.named);
    if let Ok(changes) = bundle.to_changes() {
        for (i, hash) in &mut named {
            *hash = changes[*i].hash();
        }
    }
    bundle.named = named;
    bundle
}

fn reconstruct(bundle: BundleNext) -> Result<Automerge, String> {
    bundle
        .reconstruct(TextEncoding::platform_default(), Default::default())
        .map_err(|e| e.to_string())
}

/// Ops 1: a = 1, 2: list, 3: list[0] = "x", 4: list[1] = "y"; 5: a = 2,
/// 6: delete list[1], 7: text, 8 and 9: "hi", 10 and 11: a mark.
#[allow(deprecated)]
fn example() -> Automerge {
    let mut doc = AutoCommit::new().with_actor(ActorId::from([1])).unwrap();
    doc.put(ROOT, "a", 1).unwrap();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
    doc.insert(&list, 0, "x").unwrap();
    doc.insert(&list, 1, "y").unwrap();
    doc.commit();
    doc.put(ROOT, "a", 2).unwrap();
    doc.delete(&list, 1).unwrap();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.splice_text(&text, 0, 0, "hi").unwrap();
    let mark = Mark::new("bold".to_string(), true, 0, 2);
    doc.mark(&text, mark, ExpandMark::Both).unwrap();
    doc.commit();
    doc.document().clone()
}

#[test]
fn rows_the_changes_would_not_make_are_refused() {
    let doc = example();
    let good = bundle_of(&doc);
    let rows = rows_of(doc.ops());
    let same = reconstruct(with_rows(&good, &rows)).unwrap();
    assert_eq!(same.save(), doc.save());

    let id = |counter| OpId::new(counter, 0);
    let at = |rows: &[Row], counter| {
        let found = rows.iter().position(|(op, _)| op.id == id(counter));
        found.unwrap()
    };
    let elem = |counter| KeyRef::Seq(ElemId(id(counter)));
    type Edit<'a> = &'a dyn Fn(&mut Vec<Row>);
    let out_of_order = "ops are out of order";
    let mismatch = "the ops are not those of the members";
    let cases: &[(&str, &str, Edit<'_>)] = &[
        ("map rows out of order", out_of_order, &|r| {
            let (i, j) = (at(r, 2), at(r, 7));
            r.swap(i, j);
        }),
        ("list rows out of order", out_of_order, &|r| {
            let (i, j) = (at(r, 3), at(r, 4));
            r.swap(i, j);
        }),
        ("objects out of order", "objects are out of order", &|r| {
            let i = at(r, 3);
            let list: Vec<_> = r.drain(i..i + 2).collect();
            r.extend(list);
        }),
        ("a row twice", out_of_order, &|r| {
            let row = r[at(r, 1)].clone();
            r.insert(at(r, 1), row);
        }),
        (
            "a row twice, in place of a change's first",
            mismatch,
            &|r| {
                let (first, i) = (at(r, 1), at(r, 5));
                r[first].1.clear();
                r[i].0.id = id(8);
                r[i].0.key = KeyRef::Map("b".into());
            },
        ),
        ("a succ no change has", mismatch, &|r| {
            let i = at(r, 5);
            r[i].1.push(id(90));
        }),
        ("a succ under another key", mismatch, &|r| {
            let i = at(r, 1);
            r[i].1.push(id(7));
        }),
        ("succs out of order", "successors are out of order", &|r| {
            let i = at(r, 1);
            r[i].1.insert(0, id(6));
        }),
        (
            "an insert after a later element",
            "precedes its target",
            &|r| {
                let i = at(r, 3);
                r[i].0.key = elem(9);
            },
        ),
        (
            "an insert after another object's element",
            out_of_order,
            &|r| {
                let i = at(r, 8);
                r[i].0.key = elem(4);
            },
        ),
        (
            "an update of another object's element",
            out_of_order,
            &|r| {
                let i = at(r, 9);
                r[i].0.key = elem(4);
                r[i].0.insert = false;
            },
        ),
        ("a list's key in a map", "the wrong kind of key", &|r| {
            let i = at(r, 5);
            r[i].0.key = elem(4);
        }),
        ("an insert in a map", "the wrong kind of key", &|r| {
            let i = at(r, 5);
            r[i].0.insert = true;
        }),
        ("an op in a value", "an object nothing makes", &|r| {
            let i = at(r, 5);
            let mut row = r.remove(i);
            row.0.obj = ObjId(id(4));
            let i = at(r, 1);
            r[i].1.clear();
            let i = at(r, 10);
            r.insert(i, row);
        }),
        ("an op older than its object", "precedes its target", &|r| {
            let i = at(r, 1);
            let mut row = r.remove(i);
            row.0.obj = ObjId(id(2));
            let i = at(r, 3);
            r.insert(i, row);
        }),
        ("a row for a delete", "a delete with a row", &|r| {
            let i = at(r, 5);
            r[i].0.action = Action::Delete;
            r[i].0.value = ScalarValue::Null;
        }),
        ("a mark in a list", "not in text", &|r| {
            let i = at(r, 4);
            r[i].0.action = Action::Mark;
        }),
        (
            "a mark ending without beginning",
            "a mark ends without beginning",
            &|r| {
                let i = at(r, 10);
                r[i].0.mark_name = None;
            },
        ),
        (
            "a mark's name on a put",
            "a mark's name on another op",
            &|r| {
                let i = at(r, 5);
                r[i].0.mark_name = Some("bold".into());
            },
        ),
        ("an increment by a string", "non-number", &|r| {
            let i = at(r, 5);
            r[i].0.action = Action::Increment;
            r[i].0.value = "1".into();
        }),
    ];
    for (name, expected, edit) in cases {
        let mut rows = rows.clone();
        edit(&mut rows);
        match reconstruct(with_rows(&good, &rows)) {
            Ok(_) => panic!("{name} was accepted"),
            Err(e) => assert!(e.contains(expected), "{name}: {e}"),
        }
    }
}
