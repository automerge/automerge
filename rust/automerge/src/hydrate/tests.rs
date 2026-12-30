use text_value::ConcreteTextValue;

use crate::exid::ExId;
use crate::transaction::Transactable;
use crate::*;

#[test]
fn simple_hydrate() -> Result<(), AutomergeError> {
    let mut doc = AutoCommit::default();
    let list = doc.put_object(&ObjId::Root, "list", ObjType::List)?;
    doc.insert(&list, 0, 5)?;
    doc.insert(&list, 1, 6)?;
    doc.insert(&list, 2, 7)?;
    doc.insert(&list, 3, "hello")?;
    doc.insert(&list, 4, ScalarValue::counter(100))?;
    doc.insert_object(&list, 5, ObjType::Map)?;
    doc.insert_object(&list, 6, ObjType::List)?;
    let text = doc.put_object(&ObjId::Root, "text", ObjType::Text)?;
    doc.splice_text(&text, 0, 0, "hello world")?;
    let mut hydrated = doc.hydrate(ExId::Root, None)?;
    assert_eq!(
        hydrated,
        hydrate_map!(
            "list" => hydrate_list!(5,6,7,"hello", ScalarValue::counter(100), hydrate_map!(), hydrate_list![]),
            "text" => ConcreteTextValue::new("hello world", TextEncoding::platform_default()),
        ).into()
    );
    doc.splice_text(&text, 6, 0, "big bad ")?;
    assert_eq!(doc.text(&text)?, "hello big bad world".to_owned());
    let heads = doc.get_heads();
    let cursor = doc.diff_cursor();
    let patches = doc.diff(cursor, &heads);
    doc.update_diff_cursor();
    hydrated.apply_patches(TextEncoding::platform_default(), patches)?;
    let hydrate::Value::Text(val) = &hydrated.as_map().unwrap().get("text").unwrap() else {
        panic!("expected text");
    };
    assert_eq!(String::from(val), "hello big bad world".to_string(),);
    Ok(())
}

/// Marking and then unmarking a text gives `Mark` patches, which leave the
/// hydrated value equal to a freshly hydrated one.
#[test]
fn apply_mark_patches_to_text() -> Result<(), AutomergeError> {
    let encoding = TextEncoding::platform_default();
    let mut doc = AutoCommit::default();
    let text = doc.put_object(&ObjId::Root, "text", ObjType::Text)?;
    doc.splice_text(&text, 0, 0, "hello world")?;
    doc.update_diff_cursor();
    let mut hydrated = doc.hydrate(ExId::Root, None)?;

    for value in [ScalarValue::from(true), ScalarValue::Null] {
        let mark = marks::Mark::new("bold".to_string(), value, 1, 4);
        doc.mark(&text, mark, marks::ExpandMark::None)?;
        let patches = doc.diff_incremental();
        assert!(
            patches
                .iter()
                .any(|p| matches!(p.action, PatchAction::Mark { .. })),
            "expected a mark patch, got {patches:?}"
        );
        hydrated.apply_patches(encoding, patches)?;
        assert_eq!(hydrated, doc.hydrate(ExId::Root, None)?);
    }
    Ok(())
}

/// `Transactable::mark` only accepts text, so the patch is built by hand.
#[test]
fn apply_mark_patch_to_list() -> Result<(), AutomergeError> {
    let mut doc = AutoCommit::default();
    let list = doc.put_object(&ObjId::Root, "list", ObjType::List)?;
    for i in 0..5 {
        doc.insert(&list, i, i as i64)?;
    }
    let before = doc.hydrate(ExId::Root, None)?;

    let mut hydrated = before.clone();
    let mark = marks::Mark::new("bold".to_string(), true, 1, 4);
    let patch = Patch {
        obj: list,
        path: vec![(ObjId::Root, Prop::from("list"))],
        action: PatchAction::Mark { marks: vec![mark] },
    };
    hydrated.apply_patches(TextEncoding::platform_default(), [patch])?;
    assert_eq!(hydrated, before);
    Ok(())
}
