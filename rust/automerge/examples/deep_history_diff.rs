use automerge::next::{transaction::Transactable, AutoCommit};
use automerge::{ObjId, ObjType, Prop, ScalarValue, ROOT};
use std::time::Instant;

fn timed<T>(f: impl FnOnce() -> T) -> (T, f64) {
    let start = Instant::now();
    let out = f();
    (out, start.elapsed().as_secs_f64() * 1e6)
}

#[derive(Clone, Copy)]
enum Target {
    MapKey,
    ListElement,
}

/// A document holding the register to update, and the register's location.
fn base(target: Target) -> (AutoCommit, ObjId, Prop) {
    let mut doc = AutoCommit::new();
    let at = match target {
        Target::MapKey => {
            doc.put(ROOT, "k", -1).unwrap();
            (ROOT, Prop::from("k"))
        }
        Target::ListElement => {
            let list = doc.put_object(ROOT, "list", ObjType::List).unwrap();
            doc.insert(&list, 0, -1).unwrap();
            (list, Prop::from(0))
        }
    };
    doc.commit();
    (doc, at.0, at.1)
}

fn set(doc: &mut AutoCommit, obj: &ObjId, prop: &Prop, value: impl Into<ScalarValue>) {
    doc.put(obj, prop.clone(), value.into()).unwrap();
}

fn overwrite(doc: &mut AutoCommit, obj: &ObjId, prop: &Prop, n: usize) {
    for i in 0..n {
        set(doc, obj, prop, i as i64);
        doc.commit();
    }
}

fn steady_state(target: Target, n: usize, iterations: usize) {
    let (mut a, obj, prop) = base(target);
    let mut b = a.fork();
    overwrite(&mut a, &obj, &prop, n);
    overwrite(&mut b, &obj, &prop, n);
    a.merge(&mut b).unwrap();
    a.update_diff_cursor();
    let start = Instant::now();
    for i in 0..iterations {
        set(&mut a, &obj, &prop, i as i64);
        a.diff_incremental();
    }
    let per = start.elapsed().as_secs_f64() * 1e6 / iterations as f64;
    println!("n={n}: {per:.0}us per put + diff_incremental");
}

fn scenario(target: Target, n: usize) {
    let (mut a, obj, prop) = base(target);
    let mut b = a.fork();
    a.update_diff_cursor();

    set(&mut a, &obj, &prop, 0);
    let (_, one) = timed(|| a.diff_incremental());

    overwrite(&mut a, &obj, &prop, n);
    let (_, many) = timed(|| a.diff_incremental());

    overwrite(&mut b, &obj, &prop, n);
    a.merge(&mut b).unwrap();
    let (p, merge) = timed(|| a.diff_incremental());
    assert!(!p.is_empty());

    set(&mut a, &obj, &prop, "resolved");
    let (p, resolve) = timed(|| a.diff_incremental());
    assert!(!p.is_empty());

    set(&mut a, &obj, &prop, "again");
    let (_, again) = timed(|| a.diff_incremental());

    println!(
        "{:>8} {:>10.0}us {:>10.0}us {:>10.0}us {:>10.0}us {:>10.0}us",
        n, one, many, merge, resolve, again
    );
}

fn main() {
    let mut args = std::env::args().skip(1).peekable();
    let target = match args.peek().map(String::as_str) {
        Some("list") => {
            args.next();
            Target::ListElement
        }
        Some("map") => {
            args.next();
            Target::MapKey
        }
        _ => Target::MapKey,
    };
    if args.peek().map(String::as_str) == Some("loop") {
        steady_state(target, 50_000, 2_000);
        return;
    }
    let sizes: Vec<usize> = args.map(|s| s.parse().unwrap()).collect();
    let sizes = if sizes.is_empty() {
        vec![10, 1_000, 10_000, 50_000]
    } else {
        sizes
    };
    println!(
        "{:>8} {:>12} {:>12} {:>12} {:>12} {:>12}",
        "n", "1 put", "n puts", "merge", "resolve", "1 put after"
    );
    for n in sizes {
        scenario(target, n);
    }
}
