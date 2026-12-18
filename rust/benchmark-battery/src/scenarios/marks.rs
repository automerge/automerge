use super::SampledBenchmark;
use benchmark_battery::automerge::iter::Span;
use benchmark_battery::automerge::marks::{ExpandMark, Mark, MarkSet, UpdateSpansConfig};
use benchmark_battery::automerge::transaction::Transactable;
use benchmark_battery::automerge::{
    AutoCommit, Automerge, ObjId, ObjType, ReadDoc, ScalarValue, ROOT,
};
use benchmark_battery::{hidden, masked, rand, text_splice_100};
use std::cmp::{max, min};
use std::hint::black_box;
use std::sync::Arc;

const N: u64 = 100_000;

pub fn benchmarks() -> Vec<SampledBenchmark> {
    vec![
        SampledBenchmark::no_setup("marks", "marks/add_mark", add_mark),
        SampledBenchmark::no_setup("marks", "marks/get_marks_at_end", || {
            get_marks_at_end(masked)
        }),
        // Half the text is hidden; the marks are the local user's and are not.
        SampledBenchmark::no_setup("marks", "marks/get_marks_at_end_hidden", || {
            get_marks_at_end(hidden)
        }),
        splice_with_marks(),
        splice_without_marks(),
        update_spans_existing(1_000),
        update_spans_fresh(1_000),
        update_spans_shared_marks(500),
    ]
}

/// `runs` text spans alternating bold and a link with a distinct href, so the
/// text holds about `runs` marks.
fn marked_spans(runs: usize) -> Vec<Span> {
    (0..runs)
        .map(|i| {
            let marks: MarkSet = if i % 2 == 0 {
                [("bold".to_string(), ScalarValue::from(true))]
                    .into_iter()
                    .collect()
            } else {
                [(
                    "link".to_string(),
                    ScalarValue::from(format!("https://example.org/{i}")),
                )]
                .into_iter()
                .collect()
            };
            Span::Text {
                text: format!("run {i} "),
                marks: Some(Arc::new(marks)),
            }
        })
        .collect()
}

fn marked_text(runs: usize) -> (AutoCommit, ObjId) {
    let mut doc = AutoCommit::new();
    let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
    doc.update_spans(&text, UpdateSpansConfig::default(), marked_spans(runs))
        .unwrap();
    doc.commit();
    (doc, text)
}

/// Rewrites a marked text with one unmarked run appended: most marks are
/// unchanged, as when an editor writes back a document it read.
fn update_spans_existing(runs: usize) -> SampledBenchmark {
    SampledBenchmark::batched(
        "marks",
        "marks/update_spans_existing",
        move || {
            let (doc, text) = marked_text(runs);
            let mut edited = marked_spans(runs);
            edited.push(Span::Text {
                text: "appended".into(),
                marks: None,
            });
            (doc, text, edited)
        },
        |(mut doc, text, edited)| {
            doc.update_spans(&text, UpdateSpansConfig::default(), edited)
                .unwrap();
            (doc, text)
        },
    )
}

/// Writes marked spans into an empty text.
fn update_spans_fresh(runs: usize) -> SampledBenchmark {
    SampledBenchmark::batched(
        "marks",
        "marks/update_spans_fresh",
        move || {
            let mut doc = AutoCommit::new();
            let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
            (doc, text, marked_spans(runs))
        },
        |(mut doc, text, spans)| {
            doc.update_spans(&text, UpdateSpansConfig::default(), spans)
                .unwrap();
            (doc, text)
        },
    )
}

/// Pairs of adjacent runs where `bold` spans both runs and the second adds
/// `code`, separated by unmarked text. Exercises coalescing marks across runs
/// on repeated `update_spans` calls.
fn shared_mark_spans(pairs: usize) -> Vec<Span> {
    let bold: Arc<MarkSet> = Arc::new(
        [("bold".to_string(), ScalarValue::from(true))]
            .into_iter()
            .collect(),
    );
    let bold_code: Arc<MarkSet> = Arc::new(
        [
            ("bold".to_string(), ScalarValue::from(true)),
            ("code".to_string(), ScalarValue::from(true)),
        ]
        .into_iter()
        .collect(),
    );
    let mut spans = Vec::with_capacity(pairs * 3);
    for i in 0..pairs {
        spans.push(Span::Text {
            text: format!("step {i}: "),
            marks: Some(Arc::clone(&bold)),
        });
        spans.push(Span::Text {
            text: format!("svc-{i}"),
            marks: Some(Arc::clone(&bold_code)),
        });
        spans.push(Span::Text {
            text: " ok ".into(),
            marks: None,
        });
    }
    spans
}

/// Repeatedly rewrites a document whose marks span adjacent runs. Without
/// coalescing adjacent same-value marks, every write unmarks and re-marks
/// every shared mark, growing the op set and slowing down monotonically.
fn update_spans_shared_marks(pairs: usize) -> SampledBenchmark {
    SampledBenchmark::batched(
        "marks",
        "marks/update_spans_shared_marks",
        move || {
            let mut doc = AutoCommit::new();
            let text = doc.put_object(ROOT, "text", ObjType::Text).unwrap();
            let spans = shared_mark_spans(pairs);
            doc.update_spans(&text, UpdateSpansConfig::default(), spans.clone())
                .unwrap();
            doc.commit();
            (doc, text, spans)
        },
        |(mut doc, text, spans)| {
            for _ in 0..5 {
                doc.update_spans(&text, UpdateSpansConfig::default(), spans.clone())
                    .unwrap();
                doc.commit();
            }
            (doc, text)
        },
    )
}

fn get_marks_at_end(regime: fn(Automerge) -> Automerge) -> Box<dyn FnMut()> {
    let (doc, text) = doc_and_text_under(10, regime);
    let index = doc.length(&text) - 1;
    Box::new(move || {
        black_box(doc.get_marks(&text, index, None).unwrap());
    })
}

fn add_mark() -> Box<dyn FnMut()> {
    let mut doc = masked(text_splice_100(N));
    Box::new(move || {
        add_random_marks(&mut doc, 1);
    })
}

fn add_random_marks(d: &mut Automerge, num: usize) {
    let (_, text) = d.get(ROOT, "content").unwrap().unwrap();
    let mut tx = d.transaction();
    let len = tx.length(&text);
    for i in 0..num {
        let a = rand() % len;
        let b = rand() % len;
        let mark = Mark::new(format!("mark{}", i), true, min(a, b), max(a, b));
        tx.mark(&text, mark, ExpandMark::Both).unwrap();
    }
    tx.commit();
}

fn splice_with_marks() -> SampledBenchmark {
    SampledBenchmark::batched(
        "marks",
        "marks/splice_with_marks",
        || doc_and_text(1_000),
        |(mut doc, text)| {
            for _ in 0..1000 {
                let mut tx = doc.transaction();
                let pos = rand() % tx.length(&text);
                tx.splice_text(&text, pos, 0, "XXX").unwrap();
                tx.commit();
            }
            (doc, text)
        },
    )
}

fn splice_without_marks() -> SampledBenchmark {
    SampledBenchmark::batched(
        "marks",
        "marks/splice_without_marks",
        || doc_and_text(0),
        |(mut doc, text)| {
            for _ in 0..1000 {
                let mut tx = doc.transaction();
                let pos = rand() % tx.length(&text);
                tx.splice_text(&text, pos, 1, "XXX").unwrap();
                tx.commit();
            }
            (doc, text)
        },
    )
}

fn doc_and_text(marks: usize) -> (Automerge, ObjId) {
    doc_and_text_under(marks, masked)
}

fn doc_and_text_under(marks: usize, regime: fn(Automerge) -> Automerge) -> (Automerge, ObjId) {
    let mut doc = regime(text_splice_100(N));
    add_random_marks(&mut doc, marks);
    let (_, text) = doc.get(ROOT, "content").unwrap().unwrap();
    (doc, text)
}
