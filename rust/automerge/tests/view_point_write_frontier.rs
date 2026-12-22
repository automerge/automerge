//! A `ViewPoint` with a write-frontier keeps describing the same view
//! after the document's write-frontier changes.

use automerge::{
    hydrate, transaction::Transactable, Author, AutoCommit, Automerge, ChangeHash, Config, ObjType,
    PatchLog, ReadDoc, ScalarValue, ViewPoint, ROOT,
};

fn author(tag: &str) -> Author<'static> {
    Author::try_from(tag).unwrap()
}

struct Fixture {
    doc: Automerge,
    alice: Author<'static>,
    /// Before Alice's second batch, so masking her here hides `alice_late`.
    epoch: Vec<ChangeHash>,
    /// After Alice's second batch but before Bob's change. A view here is
    /// historical *and* sensitive to a mask at `epoch`.
    alice_tip: Vec<ChangeHash>,
}

fn fixture() -> Fixture {
    let alice = author("aaaa");
    let bob = author("bbbb");
    let mut a = AutoCommit::from_config(Config::default().author(Some(alice.clone())));
    let text = a.put_object(ROOT, "text", ObjType::Text).unwrap();
    a.splice_text(&text, 0, 0, "early").unwrap();
    a.put(ROOT, "alice_early", 1).unwrap();
    a.put(ROOT, "counter", ScalarValue::counter(1)).unwrap();
    let items = a.put_object(ROOT, "items", ObjType::List).unwrap();
    let elem = a.insert_object(&items, 0, ObjType::Map).unwrap();
    a.put(&elem, "v", 1).unwrap();
    a.commit();
    let epoch = a.get_heads();

    a.splice_text(&text, 5, 0, "-late").unwrap();
    a.put(ROOT, "alice_late", 2).unwrap();
    a.increment(ROOT, "counter", 5).unwrap();
    // For the diff tests, the late batch must be sensitive to the view its
    // patches are resolved against: inserting at the front of `items` moves
    // the edited map from index 0 to 1, so its path depends on whether the
    // insert is visible; and `late_map`'s contents only resolve in a view
    // where `late_map` exists.
    a.insert(&items, 0, "x").unwrap();
    a.put(&elem, "v", 2).unwrap();
    let late = a.put_object(ROOT, "late_map", ObjType::Map).unwrap();
    a.put(&late, "k", 1).unwrap();
    a.commit();
    let alice_tip = a.get_heads();

    let mut b = a.fork_with_author(Some(bob)).unwrap();
    b.put(ROOT, "bob", 3).unwrap();
    b.commit();
    a.merge(&mut b).unwrap();

    // The write-frontier is process-local, so applying the policy to a
    // reloaded document exercises the same state as the original.
    let doc = Automerge::load(&a.save()).unwrap();
    Fixture {
        doc,
        alice,
        epoch,
        alice_tip,
    }
}

/// A deterministic, structurally comparable snapshot of the `*_at` read
/// surface. Each entry reaches `read_at` through a different `*_for` helper.
///
/// `hydrate` is kept as a `hydrate::Value` rather than a debug string: its
/// `Map` is a `HashMap`, so formatting is order-nondeterministic and would
/// make comparisons flaky.
#[derive(Debug, PartialEq)]
struct Surface {
    scalars: Vec<String>,
    text: String,
    length: usize,
    keys: Vec<String>,
    hydrated: hydrate::Value,
}

fn read_surface(doc: &Automerge, at: &ViewPoint) -> Surface {
    let text_obj = doc.get(ROOT, "text").unwrap().unwrap().1;
    Surface {
        scalars: ["alice_early", "alice_late", "bob", "counter"]
            .into_iter()
            .map(|k| format!("{:?}", doc.get_at(ROOT, k, at).unwrap()))
            .collect(),
        text: doc.text_at(&text_obj, at).unwrap(),
        length: doc.length_at(&text_obj, at),
        keys: doc.keys_at(ROOT, at).collect(),
        hydrated: doc.hydrate(Some(at.clone())),
    }
}

/// Masking an author after taking a view point must not change what the view
/// shows.
#[test]
fn view_survives_a_later_mask_and_reveal() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    let view = doc.view_point();
    let before = read_surface(&doc, &view);

    doc.mask_author(alice.clone(), &epoch, &mut PatchLog::inactive())
        .unwrap();

    assert_eq!(
        read_surface(&doc, &view),
        before,
        "a view must not follow a later mask_author"
    );

    let before = read_surface(&doc, &view);
    doc.reveal_author(&alice, &mut PatchLog::inactive())
        .unwrap();

    assert_eq!(
        read_surface(&doc, &view),
        before,
        "a view must not follow a later reveal_author"
    );
}

/// A view at *historical* heads is stable too, so the fix cannot be
/// special-cased to the current heads.
///
/// The view is at `alice_tip` while the mask lands at the earlier `epoch`, so
/// the mask genuinely changes the view at those heads — masking an author at
/// the very heads being read would be vacuous.
#[test]
fn view_at_historical_heads_survives_a_later_mask() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        alice_tip,
    } = fixture();
    let view = doc.view_at(&alice_tip);
    let before = read_surface(&doc, &view);
    assert!(
        before.scalars[1] != "None",
        "precondition: alice_late is visible at alice_tip"
    );

    doc.mask_author(alice, &epoch, &mut PatchLog::inactive())
        .unwrap();

    assert_eq!(
        read_surface(&doc, &view),
        before,
        "a view at historical heads must not follow a later mask_author"
    );
}

/// Bare heads deliberately have *no* write-frontier: they follow the document. This is
/// what keeps every existing caller unaffected.
#[test]
fn bare_heads_follow_the_document() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    let heads = doc.get_heads();
    let before = read_surface(&doc, &ViewPoint::from(&heads));

    doc.mask_author(alice, &epoch, &mut PatchLog::inactive())
        .unwrap();

    assert_ne!(
        read_surface(&doc, &ViewPoint::from(&heads)),
        before,
        "bare heads must follow the document's write-frontier"
    );
    assert_eq!(
        read_surface(&doc, &ViewPoint::from(&heads)),
        read_surface(&doc, &doc.view_point()),
        "and agree with the document's own view point"
    );
}

/// Test a different write-frontier at the current heads.
///
/// `ReadAt::Current` claims the op-set indexes are authoritative, and those
/// indexes are rebuilt under the document's mask by `republish_mask`. A
/// view whose write-frontier differs must not be answered from them. Asserted through behaviour
/// rather than by inspecting `ReadAt`.
#[test]
fn index_soundness() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    doc.mask_author(alice.clone(), &epoch, &mut PatchLog::inactive())
        .unwrap();
    let masked_view = doc.view_point();
    assert!(
        doc.get_at(ROOT, "alice_late", &masked_view)
            .unwrap()
            .is_none(),
        "precondition: alice's late edit is hidden in the view"
    );

    // The document now shows alice again and its indexes are rebuilt to match,
    // but the view is still at the current heads.
    doc.reveal_author(&alice, &mut PatchLog::inactive())
        .unwrap();
    assert_eq!(doc.get_heads(), masked_view.heads().to_vec());
    assert!(
        doc.get(ROOT, "alice_late").unwrap().is_some(),
        "precondition: the document reveals alice's late edit"
    );

    assert!(
        doc.get_at(ROOT, "alice_late", &masked_view)
            .unwrap()
            .is_none(),
        "a different write frontier at the current heads must not be answered from the indexes"
    );
}

/// The mirror: take the view point while revealed, then mask.
#[test]
fn index_soundness_mirrored() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    let revealed_view = doc.view_point();
    doc.mask_author(alice, &epoch, &mut PatchLog::inactive())
        .unwrap();

    assert_eq!(doc.get_heads(), revealed_view.heads().to_vec());
    assert!(
        doc.get(ROOT, "alice_late").unwrap().is_none(),
        "precondition: the document hides alice's late edit"
    );
    assert!(
        doc.get_at(ROOT, "alice_late", &revealed_view)
            .unwrap()
            .is_some(),
        "a view taken while revealed must keep showing the op"
    );
}

/// A view point with the document's write-frontier must be indistinguishable
/// from bare heads. This shows that the change is invisible to existing callers.
#[test]
fn an_equal_write_frontier_matches_bare_heads() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        alice_tip,
    } = fixture();
    for masked in [false, true] {
        if masked {
            doc.mask_author(alice.clone(), &epoch, &mut PatchLog::inactive())
                .unwrap();
        }
        for heads in [
            doc.get_heads(),
            alice_tip.clone(),
            epoch.clone(),
            Vec::new(),
        ] {
            assert_eq!(
                read_surface(&doc, &ViewPoint::from(&heads)),
                read_surface(&doc, &doc.view_at(&heads)),
                "masked={masked} heads={heads:?}"
            );
        }
    }
}

#[test]
fn view_at_is_idempotent() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    let view = doc.view_point();
    doc.mask_author(alice, &epoch, &mut PatchLog::inactive())
        .unwrap();

    let again = doc.view_at(view.clone());
    assert_eq!(view, again);
    assert_eq!(read_surface(&doc, &view), read_surface(&doc, &again));
}

#[test]
fn diff_across_write_frontiers_at_equal_heads() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    let revealed = doc.view_point();
    doc.mask_author(alice, &epoch, &mut PatchLog::inactive())
        .unwrap();
    let masked = doc.view_point();

    assert_eq!(
        revealed.heads(),
        masked.heads(),
        "same heads by construction"
    );
    assert_ne!(revealed, masked);

    let patches = doc.diff(revealed, masked);
    assert!(
        !patches.is_empty(),
        "a write-frontier change must be reported as patches"
    );
}

#[test]
fn diff_short_circuits_for_equal_view_points() {
    let Fixture { doc, .. } = fixture();
    let heads = doc.get_heads();
    assert!(doc.diff(&heads, &heads).is_empty());
    assert!(doc.diff(doc.view_point(), doc.view_point()).is_empty());
    assert!(doc.diff(&heads, doc.view_at(&heads)).is_empty());
    assert!(doc.diff(doc.view_at(&heads), &heads).is_empty());
}

/// `diff(a, b)` between two view points with write-frontiers describes the difference
/// between two fixed views, so it must not depend on the document's own
/// write-frontier at the time of the call.
///
/// Fails while `diff` resolves the patch log's observed view with
/// `visible(after.heads())` instead of `visible_at(&after)`: whichever
/// direction ends at the view the document does *not* currently hold
/// resolves its paths against the wrong one.
#[test]
fn diff_does_not_depend_on_the_documents_write_frontier() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    let revealed = doc.view_point();
    doc.mask_author(alice.clone(), &epoch, &mut PatchLog::inactive())
        .unwrap();
    let masked = doc.view_point();

    let reveal_while_masked = doc.diff(&masked, &revealed);
    let mask_while_masked = doc.diff(&revealed, &masked);

    doc.reveal_author(&alice, &mut PatchLog::inactive())
        .unwrap();
    let reveal_while_revealed = doc.diff(&masked, &revealed);
    let mask_while_revealed = doc.diff(&revealed, &masked);

    assert_eq!(
        reveal_while_masked, reveal_while_revealed,
        "diff(masked -> revealed) must not depend on the document's frontier"
    );
    assert_eq!(
        mask_while_masked, mask_while_revealed,
        "diff(revealed -> masked) must not depend on the document's frontier"
    );
}

#[test]
fn diff_obj_does_not_depend_on_the_documents_write_frontier() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    let items = doc.get(ROOT, "items").unwrap().unwrap().1;
    let revealed = doc.view_point();
    doc.mask_author(alice.clone(), &epoch, &mut PatchLog::inactive())
        .unwrap();
    let masked = doc.view_point();

    let while_masked = (
        doc.diff_obj(&items, &masked, &revealed, true).unwrap(),
        doc.diff_obj(&items, &revealed, &masked, true).unwrap(),
    );
    doc.reveal_author(&alice, &mut PatchLog::inactive())
        .unwrap();
    let while_revealed = (
        doc.diff_obj(&items, &masked, &revealed, true).unwrap(),
        doc.diff_obj(&items, &revealed, &masked, true).unwrap(),
    );

    assert_eq!(while_masked, while_revealed);
}

#[test]
fn autocommit_diff_does_not_depend_on_the_documents_write_frontier() {
    let Fixture {
        doc, alice, epoch, ..
    } = fixture();
    let mut doc = AutoCommit::load(&doc.save()).unwrap();
    let revealed = doc.view_point();
    doc.mask_author(alice.clone(), &epoch);
    let masked = doc.view_point();

    let while_masked = (doc.diff(&masked, &revealed), doc.diff(&revealed, &masked));
    doc.reveal_author(&alice);
    let while_revealed = (doc.diff(&masked, &revealed), doc.diff(&revealed, &masked));

    assert_eq!(while_masked, while_revealed);
}

/// With a transaction in flight `AutoCommit::get_scope` bypasses `read_at` and
/// reads through `read_scoped`, which must still honour a view point's
/// differing write-frontier.
#[test]
fn autocommit_read_in_a_transaction_honours_a_different_write_frontier() {
    let Fixture {
        doc, alice, epoch, ..
    } = fixture();
    let mut doc = AutoCommit::load(&doc.save()).unwrap();
    doc.mask_author(alice.clone(), &epoch);
    let masked = doc.view_point();
    doc.reveal_author(&alice);

    // Opens a transaction.
    doc.put(ROOT, "pending", 1).unwrap();
    assert!(
        doc.get(ROOT, "alice_late").unwrap().is_some(),
        "precondition: the document reveals alice's late edit"
    );

    assert!(
        doc.get_at(ROOT, "alice_late", &masked).unwrap().is_none(),
        "a different write frontier must hide alice's late edit while a transaction is open"
    );
}

#[test]
fn transaction_read_honours_a_different_write_frontier() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    doc.mask_author(alice.clone(), &epoch, &mut PatchLog::inactive())
        .unwrap();
    let masked = doc.view_point();
    doc.reveal_author(&alice, &mut PatchLog::inactive())
        .unwrap();

    let mut tx = doc.transaction();
    tx.put(ROOT, "pending", 1).unwrap();
    assert!(
        tx.get(ROOT, "alice_late").unwrap().is_some(),
        "precondition: the transaction reveals alice's late edit"
    );
    assert!(
        tx.get_at(ROOT, "alice_late", &masked).unwrap().is_none(),
        "a different write frontier must hide alice's late edit inside a transaction"
    );
}

/// A view point that masks the *local* author keeps that author's pending ops
/// hidden: they have op ids above the author's bound, the same rule as
/// committed ops.
#[test]
fn a_view_masking_the_local_author_hides_pending_ops() {
    let alice = author("aaaa");
    let mut doc = AutoCommit::from_config(Config::default().author(Some(alice.clone())));
    doc.put(ROOT, "committed", 1).unwrap();
    doc.commit();
    let heads = doc.get_heads();
    doc.mask_author(alice.clone(), &heads);
    let masked = doc.view_point();
    doc.reveal_author(&alice);

    doc.put(ROOT, "pending", 2).unwrap();
    assert!(
        doc.get_at(ROOT, "pending", &masked).unwrap().is_none(),
        "pending ops of a masked local author stay hidden in the view"
    );
    assert!(
        doc.get_at(ROOT, "committed", &masked).unwrap().is_some(),
        "ops at or below the boundary stay visible"
    );
}

/// Assert `diffed` and `logged` describe the same visibility delta from
/// `before` to `after`: identical patches, and replaying them over the view at
/// `before` reaches the view at `after`.
fn assert_equivalent_deltas(
    doc: &Automerge,
    before: &ViewPoint,
    after: &ViewPoint,
    diffed: Vec<automerge::Patch>,
    logged: Vec<automerge::Patch>,
) {
    assert!(
        !logged.is_empty(),
        "precondition: the change hides or reveals ops"
    );
    assert_eq!(diffed, logged, "diff and the logged transition must agree");

    let mut replayed = doc.hydrate(Some(before.clone()));
    replayed.apply_patches(doc.text_encoding(), diffed).unwrap();
    assert_eq!(
        replayed,
        doc.hydrate(Some(after.clone())),
        "replaying the delta over `before` must reach `after`"
    );
}

/// `diff(revealed, masked)` at equal heads produces the patches `mask_author`
/// logs through `republish_mask`.
#[test]
fn diff_across_a_mask_matches_the_logged_transition() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    let revealed = doc.view_point();
    let mut log = PatchLog::active();
    doc.mask_author(alice, &epoch, &mut log).unwrap();
    let logged = doc.make_patches(&mut log);
    let masked = doc.view_point();

    let diffed = doc.diff(&revealed, &masked);
    assert_equivalent_deltas(&doc, &revealed, &masked, diffed, logged);
}

/// The mirror: `diff(masked, revealed)` produces the patches `reveal_author`
/// logs.
#[test]
fn diff_across_a_reveal_matches_the_logged_transition() {
    let Fixture {
        mut doc,
        alice,
        epoch,
        ..
    } = fixture();
    doc.mask_author(alice.clone(), &epoch, &mut PatchLog::inactive())
        .unwrap();
    let masked = doc.view_point();
    let mut log = PatchLog::active();
    doc.reveal_author(&alice, &mut log).unwrap();
    let logged = doc.make_patches(&mut log);
    let revealed = doc.view_point();

    let diffed = doc.diff(&masked, &revealed);
    assert_equivalent_deltas(&doc, &masked, &revealed, diffed, logged);
}

/// Through `AutoCommit`: `diff` between view points agrees with what
/// `diff_incremental` reports for the same write-frontier change.
#[test]
fn autocommit_diff_across_a_mask_matches_diff_incremental() {
    let Fixture {
        doc, alice, epoch, ..
    } = fixture();
    let mut doc = AutoCommit::load(&doc.save()).unwrap();
    doc.update_diff_cursor();
    let revealed = doc.view_point();
    doc.mask_author(alice, &epoch);
    let logged = doc.diff_incremental();
    let masked = doc.view_point();

    let diffed = doc.diff(&revealed, &masked);
    assert!(!logged.is_empty(), "precondition: the mask hides ops");
    assert_eq!(diffed, logged);
}
