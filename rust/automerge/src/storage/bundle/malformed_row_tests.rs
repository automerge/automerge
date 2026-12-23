//! Bundles whose rows are not the ones their changes make fail the audit,
//! though every hash they name is right.

use super::*;
use crate::autocommit::AutoCommit;
use crate::hash_retention::Full;
use crate::marks::{ExpandMark, Mark};
use crate::op_set2::types::{ActorIdx, KeyRef};
use crate::op_set2::OpBuilder;
use crate::signing::Runtime;
use crate::tx::Transactable;
use crate::types::{ElemId, OpId};
use crate::{ActorId, ObjType, ROOT};

type Row = (OpBuilder<'static>, Vec<OpId>);

fn rows_of(bundle: &Bundle) -> Vec<Row> {
    let ops = bundle.clone().take_bundle_ops().unwrap();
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

fn audited() -> AutoCommit<Full, Runtime> {
    AutoCommit::new()
        .with_actor(ActorId::from([1]))
        .unwrap()
        .enable_audit_mode()
        .unwrap()
}

/// `good` with its op rows replaced, naming the hashes `rows` give its
/// members.
fn with_rows(good: &Bundle, rows: &[Row]) -> Bundle {
    let actors = crate::actor::ActorTable::from_sorted(good.actors().to_vec()).unwrap();
    let mut mapper = crate::op_set2::change::ActorMapper::new(&actors);
    let mut writer = BundleOpWriter::default();
    for (op, succ) in rows {
        writer.add(op, succ, &mut mapper, None);
    }
    mapper.mapping = (0..actors.len()).map(|i| Some(ActorIdx::from(i))).collect();
    let mut data = Vec::new();
    let raw = writer
        .finish(&mapper, &mut data, &Default::default())
        .raw_columns();

    let mut bundle = good.clone();
    let storage = &mut bundle.storage;
    let mut bytes = storage.bytes[storage.changes_data.clone()].to_vec();
    storage.changes_data = 0..bytes.len();
    let column = |spec| {
        raw.iter()
            .find(|c| c.spec() == spec)
            .map_or(&[][..], |c| &data[c.data()])
    };
    storage.ops_meta = wire::write_section(&wire::OP_COLS, rows.len(), column, &mut bytes);
    storage.ops_data = storage.changes_data.end..bytes.len();
    storage.bytes = bytes.into();
    storage.compressed = Compressed::AsIs;
    storage.bundle_ops = Default::default();
    if let Ok(changes) = bundle.to_changes() {
        for (hash, i) in &mut bundle.heads {
            *hash = changes[*i].hash();
        }
        for (i, hash) in bundle.checkpoints.iter_mut().chain(&mut bundle.retained) {
            *hash = changes[*i].hash();
        }
    }
    bundle
}

#[test]
fn rows_the_changes_would_not_make_fail_the_audit() {
    let mut doc = audited();
    doc.put(ROOT, "a", 1).unwrap(); // 1
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap(); // 2
    doc.insert(&list, 0, "x").unwrap(); // 3
    doc.insert(&list, 1, "y").unwrap(); // 4
    doc.commit();
    doc.put(ROOT, "a", 2).unwrap(); // 5
    doc.delete(&list, 1).unwrap(); // 6
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap(); // 7
    doc.splice_text(&text, 0, 0, "hi").unwrap(); // 8, 9
    let mark = Mark::new("bold".to_string(), true, 0, 2);
    doc.mark(&text, mark, ExpandMark::Both).unwrap(); // 10, 11
    doc.commit();
    let good = doc.doc.bundle_document().unwrap();
    let rows = rows_of(&good);

    let id = |counter| OpId::new(counter, 0);
    let at = |rows: &[Row], counter| {
        let found = rows.iter().position(|(op, _)| op.id == id(counter));
        found.unwrap()
    };
    type Edit<'a> = &'a dyn Fn(&mut Vec<Row>);
    let cases: &[(&str, Edit<'_>)] = &[
        ("map rows out of order", &|r| {
            let (i, j) = (at(r, 2), at(r, 7));
            r.swap(i, j);
        }),
        ("list rows out of order", &|r| {
            let (i, j) = (at(r, 3), at(r, 4));
            r.swap(i, j);
        }),
        ("a row twice", &|r| {
            let row = r[at(r, 3)].clone();
            r.insert(at(r, 3), row);
        }),
        ("a row twice, in place of a change's first", &|r| {
            let (first, i) = (at(r, 1), at(r, 5));
            r[first].1.clear();
            r[i].0.id = id(8);
            r[i].0.key = KeyRef::Map("b".into());
        }),
        ("a succ no change has", &|r| {
            let i = at(r, 5);
            r[i].1.push(id(90));
        }),
        ("a succ under another key", &|r| {
            let i = at(r, 1);
            r[i].1.push(id(7));
        }),
        ("succs out of order", &|r| {
            let i = at(r, 1);
            r[i].1.insert(0, id(6));
        }),
        ("an insert after a later element", &|r| {
            let i = at(r, 3);
            r[i].0.key = KeyRef::Seq(ElemId(id(9)));
        }),
        ("an insert after another object's element", &|r| {
            let i = at(r, 8);
            r[i].0.key = KeyRef::Seq(ElemId(id(4)));
        }),
        ("an update of another object's element", &|r| {
            let i = at(r, 9);
            r[i].0.key = KeyRef::Seq(ElemId(id(4)));
            r[i].0.insert = false;
        }),
        ("a mark ending without beginning", &|r| {
            let i = at(r, 10);
            r[i].0.mark_name = None;
        }),
        ("a mark's name on a put", &|r| {
            let i = at(r, 5);
            r[i].0.mark_name = Some("bold".into());
        }),
    ];

    with_rows(&good, &rows).audit::<ChangeHash>().unwrap();
    for (name, edit) in cases {
        let mut rows = rows.clone();
        edit(&mut rows);
        let bytes = with_rows(&good, &rows).bytes();
        let bad = Bundle::try_from(&bytes[..]).expect(name);
        bad.audit::<ChangeHash>().expect_err(name);
        bad.audit::<Change>().expect_err(name);
        crate::Automerge::load(&bytes).expect_err(name);
        let mut doc = audited().doc;
        doc.apply_bundle(bad).expect_err(name);
        assert!(doc.is_empty(), "{name}");
        doc.apply_bundle(good.clone()).expect(name);
    }
}

/// The rows of a bundle with deps have their places in a document it does
/// not show, so an audit takes only its changes from it.
#[test]
fn an_audited_bundle_with_deps_puts_misplaced_rows_right() {
    let mut doc = audited();
    let list = doc.put_object(ROOT, "list", ObjType::List).unwrap(); // 1
    doc.insert(&list, 0, "x").unwrap(); // 2
    doc.insert(&list, 1, "y").unwrap(); // 3
    doc.commit();
    let heads = doc.get_heads();
    let base = doc.doc.clone();
    doc.insert(&list, 1, "after x").unwrap(); // 4
    doc.insert(&list, 3, "after y").unwrap(); // 5
    doc.commit();
    let good = doc.doc.single_bundle_after(&heads).unwrap().unwrap();
    let mut rows = rows_of(&good);
    rows.swap(0, 1);
    let bad = with_rows(&good, &rows);

    let mut audited = base;
    audited.apply_bundle(bad).unwrap();
    assert_eq!(audited.hydrate(None), doc.doc.hydrate(None));
    assert_eq!(audited.get_heads(), doc.get_heads());
}
