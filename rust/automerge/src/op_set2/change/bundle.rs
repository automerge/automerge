use crate::automerge::Automerge;
use crate::clock::Clock;
use crate::op_set2::op_set::manifold::{ApplyManifold, ManifoldResult};
use crate::op_set2::op_set::OpSet;
use crate::storage::Bundle;
use crate::{AutomergeError, MalformedBundle, ObjType};

#[derive(Debug)]
pub(crate) enum BundleSrc<'a> {
    Bundle(&'a Bundle),
    Owned {
        raw: crate::storage::RawColumns<crate::storage::columns::compression::Uncompressed>,
        data: Vec<u8>,
    },
}

impl BundleSrc<'_> {
    fn parts(
        &self,
    ) -> (
        &crate::storage::RawColumns<crate::storage::columns::compression::Uncompressed>,
        &[u8],
    ) {
        match self {
            BundleSrc::Bundle(b) => (
                &b.storage.ops_meta.columns,
                &b.storage.bytes[b.storage.ops_data.clone()],
            ),
            BundleSrc::Owned { raw, data } => (raw, data),
        }
    }
}

#[derive(Debug)]
pub(crate) struct BundleApply<'a> {
    clock_before: Clock,
    /// bundle actor index -> doc actor index
    actor_map: Vec<usize>,
    src: BundleSrc<'a>,
    /// excludes the pred columns: they feed the manifold, not the op set
    frag: OpSet,
    /// the write-frontier mask, when it hides some of the incoming ops
    mask: Option<Clock>,
}

impl<'a> BundleApply<'a> {
    pub(crate) fn from_parts(
        clock: Clock,
        actor_map: Vec<usize>,
        src: BundleSrc<'a>,
        doc_ops: &OpSet,
        mask: Option<Clock>,
    ) -> Result<Self, AutomergeError> {
        let (raw, data) = src.parts();
        let ops = OpSet::load_bundle_cols(raw, data, actor_map.len()).map_err(invalid)?;
        Self::indexed(clock, actor_map, src, ops, true, doc_ops, mask)
    }

    /// Fails on malformed op columns. Every bundle actor must be in
    /// `actor_map`; `overlap` marks a bundle the document partly has.
    pub(crate) fn new(
        bundle: &'a Bundle,
        actor_map: Vec<usize>,
        clock: &Clock,
        overlap: bool,
        doc_ops: &OpSet,
        mut bundle_ops: OpSet,
        mask: Option<Clock>,
    ) -> Result<Self, AutomergeError> {
        let (src, has_deps) = if overlap {
            // covered rows are dropped, so the manifold must read re-encoded columns
            let preds = bundle_ops.drop_covered(
                &bundle.storage.ops_meta.columns,
                &bundle.storage.bytes[bundle.storage.ops_data.clone()],
                clock,
                &actor_map,
            );
            let (raw, data) = bundle_ops.export_bundle(preds);
            // a filtered bundle may name elements it no longer contains
            (BundleSrc::Owned { raw, data }, true)
        } else {
            (BundleSrc::Bundle(bundle), !bundle.storage.deps.is_empty())
        };
        let clock = clock.clone();
        Self::indexed(clock, actor_map, src, bundle_ops, has_deps, doc_ops, mask)
    }

    fn indexed(
        clock_before: Clock,
        actor_map: Vec<usize>,
        src: BundleSrc<'a>,
        ops: OpSet,
        has_deps: bool,
        doc_ops: &OpSet,
        mask: Option<Clock>,
    ) -> Result<Self, AutomergeError> {
        let frag = ops
            .index_bundle(&actor_map, doc_ops, has_deps, mask.as_ref())
            .map_err(invalid)?;
        Ok(Self {
            clock_before,
            actor_map,
            src,
            frag,
            mask,
        })
    }
}

fn invalid(_: crate::op_set2::ReadOpError) -> AutomergeError {
    MalformedBundle::Invalid("invalid bundle op columns").into()
}

impl<'a> BundleApply<'a> {
    /// Fails on ops that do not suit their object's type, going by the first
    /// op of each: an audited bundle's ops on one object all have the same
    /// kind of key.
    pub(crate) fn check_objects(&self, doc_ops: &OpSet) -> Result<(), AutomergeError> {
        let mut keys = self.frag.key_str_iter();
        let mut marks = self.frag.mark_rows().peekable();
        let mut pos = 0;
        for (obj, rows) in self.frag.iter_obj_ids() {
            let obj_type = self
                .frag
                .obj_info
                .object_type(&obj)
                .or_else(|| doc_ops.obj_info.object_type(&obj))
                .ok_or(AutomergeError::InvalidChange(
                    "an op's object is not in the document",
                ))?;
            let key = keys.nth(rows.start - pos).flatten();
            pos = rows.start + 1;
            let marked = marks.peek().is_some_and(|m| m.start < rows.end);
            while marks.next_if(|m| m.end <= rows.end).is_some() {}
            if key.is_none() != obj_type.is_sequence() || (marked && obj_type != ObjType::Text) {
                return Err(AutomergeError::InvalidOp(obj_type));
            }
        }
        Ok(())
    }

    /// Everything that can reject the bundle happens here, without
    /// writing, so [`Self::commit`] cannot fail. The error says why.
    pub(crate) fn resolve<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        &self,
        doc: &Automerge<H, S>,
    ) -> Result<ManifoldResult, &'static str> {
        let (raw, data) = self.src.parts();
        let len = self.frag.len();
        let mask = self.mask.as_ref();
        let mut fs = crate::storage::bundle::ManifoldOps::new(
            raw,
            data,
            len,
            &self.actor_map,
            self.frag.succ_entries(),
            self.frag.value_bytes(),
            self.frag.inc_index(),
        )
        .with_mask(mask);
        let m = ApplyManifold::new(doc.ops(), self.clock_before.clone(), mask);
        m.apply_bundle_ops(&mut fs)
    }

    /// Write what [`Self::resolve`] decided.
    pub(crate) fn commit<H: crate::hash_retention::Supports<S>, S: crate::signing::Signing>(
        self,
        doc: &mut Automerge<H, S>,
        mut r: ManifoldResult,
    ) {
        // must precede the merge (pre-merge positions) and write_tops (reads visibility)
        doc.ops.add_succ(std::mem::take(&mut r.doc_succ));

        // each side's top/text bits are written in its own coordinates before merging
        let mut frag = self.frag;
        doc.ops.write_tops(&r.doc_tops, true);
        // every merged row is marked dirty by the merge itself
        frag.write_tops(&r.batch_tops, false);

        doc.ops.merge(frag, &r.insert_runs);

        debug_assert!(doc.ops.validate_op_order());
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use crate::autocommit::AutoCommit;
    use crate::automerge::AuditMode;
    use crate::automerge::Automerge;
    use crate::marks::{ExpandMark, Mark};
    use crate::read::ReadDoc;
    use crate::tx::Transactable;
    use crate::types::ChangeHash;
    use crate::{
        change_graph::FragmentMeta, make_rng, Bundle, Change, ChangeId, ObjType, ScalarValue, ROOT,
    };
    use rand::prelude::*;
    use std::collections::HashSet;

    /// `changes` must be causally closed, topologically ordered, with one head.
    fn fragment_for(changes: &[Change]) -> FragmentMeta {
        let in_set: HashSet<ChangeHash> = changes.iter().map(|c| c.hash()).collect();
        let mut has_child: HashSet<ChangeHash> = HashSet::new();
        for c in changes {
            for d in c.deps() {
                has_child.insert(*d);
            }
        }
        let heads: Vec<&Change> = changes
            .iter()
            .filter(|c| !has_child.contains(&c.hash()))
            .collect();
        assert_eq!(heads.len(), 1, "test fragments must have a single head");
        let head = heads[0];
        let id = |c: &Change| ChangeId::from_doc_seq(c.seq(), c.actor_id().clone(), 0);
        // members lead with the head, matching Fragment::export
        let mut members = vec![id(head)];
        members.extend(changes.iter().filter(|c| c.hash() != head.hash()).map(&id));
        let boundary = changes
            .iter()
            .flat_map(|c| c.deps().iter())
            .filter(|d| !in_set.contains(*d))
            .copied()
            .collect();
        FragmentMeta {
            head: head.hash(),
            level: head.hash().fragment_level(),
            boundary,
            checkpoints: vec![],
            members,
        }
    }

    /// Applying as a bundle and as a batch must produce the same document.
    fn apply_and_compare(
        src: &mut AutoCommit<crate::hash_retention::Full, crate::signing::Runtime>,
        dst: &mut AutoCommit,
        heads: &[crate::ChangeId],
    ) {
        let changes = src.get_changes(heads).unwrap();
        let frag = fragment_for(&changes);
        let bundle = src.doc.bundle_for_fragment(&frag).unwrap();

        let mut dst_ref = dst.fork();
        dst_ref.doc.apply_changes_batch(changes).unwrap();
        dst_ref.validate_top_index();

        dst.doc.apply_bundle(bundle.clone()).unwrap();
        dst.validate_top_index();

        assert_eq!(dst.doc.audit_mode(), AuditMode::Disabled);
        assert_eq!(dst.get_heads(), dst_ref.get_heads());

        dst.doc.debug_cmp(&dst_ref.doc);

        // hashing every member verifies the head hash taken on trust
        let audited = dst.doc.clone().enable_audit_mode().unwrap();
        assert_eq!(audited.audit_mode(), AuditMode::Enabled);
        assert_eq!(audited.save(), dst_ref.doc.save());
    }

    #[test]
    fn bundle_tail_insert_overwritten_then_deleted() {
        for (n, update, delete) in [
            (1, true, true),
            (3, true, true),
            (3, true, false),
            (1, true, false),
        ] {
            let mut doc1 = AutoCommit::new()
                .with_actor(crate::ActorId::from(vec![1]))
                .unwrap();
            let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
            doc1.insert(&list, 0, "base").unwrap();
            doc1.commit();
            let heads = doc1.get_heads();
            let mut src = doc1
                .fork()
                .with_actor(crate::ActorId::from(vec![2]))
                .unwrap()
                .enable_audit_mode()
                .unwrap();
            for i in 0..n {
                src.insert(&list, 1 + i, format!("x{i}")).unwrap();
            }
            src.commit();
            if update {
                src.put(&list, n, "y").unwrap();
                src.commit();
            }
            if delete {
                src.delete(&list, n).unwrap();
                src.commit();
            }
            apply_and_compare(&mut src, &mut doc1, &heads);
        }
    }

    #[test]
    fn bundle_map_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let map1 = doc1.put_object(&ROOT, "map", ObjType::Map).unwrap();
        doc1.put(&map1, "key1", "val1").unwrap();
        doc1.put(&map1, "key2", "val2").unwrap();
        let heads = doc1.get_heads();

        let mut src = doc1
            .fork()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        for i in 0..5 {
            let tmp = doc1.fork().with_actor(rng.random()).unwrap();
            // merging from tmp needs its hashes
            let mut tmp = tmp.enable_audit_mode().unwrap();
            tmp.put(&map1, "key1", format!("conflict{}", i)).unwrap();
            tmp.delete(&map1, "key2").unwrap();
            let m = tmp
                .put_object(&map1, format!("map{}", i), ObjType::Map)
                .unwrap();
            tmp.put(&m, "inner", i).unwrap();
            src.merge(&mut tmp).unwrap();
        }
        // unify the concurrent branches under a single head
        src.put(&map1, "done", true).unwrap();

        apply_and_compare(&mut src, &mut doc1, &heads);
    }

    #[test]
    fn bundle_fuzz_list_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let list = doc1.put_object(&ROOT, "list", ObjType::List).unwrap();
        doc1.insert(&list, 0, "a").unwrap();
        doc1.insert(&list, 1, "b").unwrap();
        doc1.insert(&list, 2, "c").unwrap();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut src = doc1
            .fork()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();

        for _ in 0..3 {
            for _ in 0..20 {
                let mut tmp = src.fork().with_actor(rng.random()).unwrap();
                let num_inserts = rng.random::<u32>() % 10 + 1;
                let num_updates = rng.random::<u32>() % 10 + 1;
                let num_deletes = rng.random::<u32>() % 2;
                for _ in 0..num_inserts {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.insert(&list, pos as usize, val()).unwrap();
                }
                for _ in 0..num_updates {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.put(&list, pos as usize, val()).unwrap();
                }
                for _ in 0..num_deletes {
                    let len = tmp.length(&list) as u32;
                    let pos = rng.random::<u32>() % len;
                    tmp.delete(&list, pos as usize).unwrap();
                }
                src.merge(&mut tmp).unwrap();
            }
        }
        // unify the concurrent branches under a single head
        src.put(&ROOT, "done", true).unwrap();

        apply_and_compare(&mut src, &mut doc1, &heads);
    }

    #[test]
    fn bundle_fuzz_text_marks_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let text1 = doc1.put_object(&ROOT, "text1", ObjType::Text).unwrap();
        doc1.splice_text(&text1, 0, 0, "---------------------")
            .unwrap();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut src = doc1
            .fork()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();

        for _ in 0..5 {
            for _ in 0..10 {
                let mut tmp = src.fork().with_actor(rng.random()).unwrap();
                let num_splices = rng.random::<u32>() % 10 + 1;
                for _ in 0..num_splices {
                    let len = tmp.length(&text1) as u32;
                    let index = rng.random::<u32>() % len;
                    let del = std::cmp::min(rng.random::<u32>() % 2, len - index);
                    tmp.splice_text(
                        &text1,
                        index as usize,
                        del as isize,
                        &format!("[{}]", val()),
                    )
                    .unwrap();
                }
                let num_marks = rng.random::<u32>() % 3;
                for _ in 0..num_marks {
                    let len = tmp.length(&text1) as u32;
                    let a = rng.random::<u32>() % len;
                    let b = rng.random::<u32>() % len;
                    if a == b {
                        continue;
                    }
                    let mark = Mark {
                        start: std::cmp::min(a, b) as usize,
                        end: std::cmp::max(a, b) as usize,
                        name: "bold".into(),
                        value: ScalarValue::from(val()),
                    };
                    tmp.mark(&text1, mark, ExpandMark::After).unwrap();
                }
                src.merge(&mut tmp).unwrap();
            }
        }
        // unify the concurrent branches under a single head
        src.splice_text(&text1, 0, 0, "!").unwrap();

        apply_and_compare(&mut src, &mut doc1, &heads);
    }

    #[test]
    fn bundle_fuzz_map_counter_apply() {
        let mut rng = make_rng();
        let mut doc1 = AutoCommit::new().with_actor(rng.random()).unwrap();
        let map1 = doc1.put_object(&ROOT, "map1", ObjType::Map).unwrap();
        doc1.put(&map1, "key1", ScalarValue::counter(10)).unwrap();
        doc1.increment(&map1, "key1", 15).unwrap();
        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        let heads = doc1.get_heads();

        let mut src = doc1
            .fork()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();

        for _ in 0..30 {
            let mut tmp = src.fork().with_actor(rng.random()).unwrap();
            let num_updates = rng.random::<u32>() % 5 + 1;
            for _ in 0..num_updates {
                let key = format!("key{}", rng.random::<u32>() % 8);
                match rng.random::<u32>() % 3 {
                    0 => {
                        tmp.put(&map1, key, ScalarValue::counter(val())).unwrap();
                    }
                    1 => {
                        if tmp.get(&map1, &key).unwrap().is_some() {
                            let _ = tmp.increment(&map1, key, val());
                        }
                    }
                    _ => {
                        let _ = tmp.delete(&map1, key);
                    }
                }
            }
            src.merge(&mut tmp).unwrap();
        }
        // unify the concurrent branches under a single head
        src.put(&map1, "done", true).unwrap();

        apply_and_compare(&mut src, &mut doc1, &heads);
    }

    #[test]
    fn bundle_sequential() {
        let mut rng = make_rng();
        let mut src = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let text = src.put_object(&ROOT, "text", ObjType::Text).unwrap();
        for i in 0..40 {
            let len = src.length(&text);
            let pos = if len == 0 {
                0
            } else {
                rng.random::<u32>() as usize % len
            };
            src.splice_text(&text, pos, 0, &format!("{}!", i)).unwrap();
            src.commit();
        }

        // each boundary dep's hash is known only from the previous fragment's metadata
        let changes = src.get_changes(&[]).unwrap();
        let mut dst = Automerge::new();
        for chunk in changes.chunks(7) {
            let frag = fragment_for(chunk);
            let bytes = src.doc.bundle_for_fragment(&frag).unwrap().bytes();
            let bundle = Bundle::try_from(&bytes[..]).unwrap();
            dst.apply_bundle(bundle.clone()).unwrap();
        }

        assert_eq!(dst.get_heads(), src.get_heads());
        dst.debug_cmp(&src.doc);

        let dst = dst.enable_audit_mode().unwrap();
        assert_eq!(dst.audit_mode(), AuditMode::Enabled);
        assert_eq!(dst.save(), src.doc.save());
    }

    #[test]
    fn bundle_apply_out_of_order() {
        let mut rng = make_rng();
        let mut src = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        for i in 0..9 {
            src.put(&ROOT, "key", i).unwrap();
            src.commit();
        }

        let changes = src.get_changes(&[]).unwrap();
        let chunks: Vec<_> = changes.chunks(3).collect();
        let bundles: Vec<_> = chunks
            .iter()
            .map(|c| src.doc.bundle_for_fragment(&fragment_for(c)).unwrap())
            .collect();

        let mut dst = Automerge::new();

        // out of order: queued until its dep arrives
        dst.apply_bundle(bundles[1].clone()).unwrap();
        assert!(dst.get_heads().is_empty());

        dst.apply_bundle(bundles[0].clone()).unwrap();
        assert!(dst.staged_bundles.is_empty());

        let heads = dst.get_heads();
        dst.apply_bundle(bundles[0].clone()).unwrap();
        dst.apply_bundle(bundles[1].clone()).unwrap();
        assert_eq!(dst.get_heads(), heads);

        dst.apply_bundle(bundles[2].clone()).unwrap();

        assert_eq!(dst.get_heads(), src.get_heads());
        let dst = dst.enable_audit_mode().unwrap();
        assert_eq!(dst.save(), src.doc.save());
    }

    fn bundles_of_three(
        src: &AutoCommit<crate::hash_retention::Full, crate::signing::Runtime>,
    ) -> Vec<Bundle> {
        let changes = src.doc.get_changes(&[]).unwrap();
        changes
            .chunks(3)
            .map(|c| src.doc.bundle_for_fragment(&fragment_for(c)).unwrap())
            .collect()
    }

    fn audited_src(
        rng: &mut impl Rng,
        n: usize,
    ) -> AutoCommit<crate::hash_retention::Full, crate::signing::Runtime> {
        let mut src = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        for i in 0..n as i64 {
            src.put(&ROOT, "key", i).unwrap();
            src.commit();
        }
        src
    }

    #[test]
    fn shuffled_bundles_load_into_a_nonempty_doc() {
        let mut rng = make_rng();
        let src = audited_src(&mut rng, 12);
        let bytes: Vec<u8> = bundles_of_three(&src)
            .iter()
            .rev()
            .flat_map(|b| b.bytes())
            .collect();

        let mut dst = AutoCommit::new().with_actor(rng.random()).unwrap();
        dst.put(&ROOT, "seed", 0).unwrap();
        dst.commit();
        dst.load_incremental(&bytes).unwrap();
        assert!(dst.doc.staged_bundles.is_empty());
        assert_eq!(dst.get(&ROOT, "key").unwrap().unwrap().0, 11.into());

        let mut audit = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        audit.put(&ROOT, "seed", 0).unwrap();
        audit.commit();
        audit.load_incremental(&bytes).unwrap();
        assert!(audit.doc.staged_bundles.is_empty());
        assert_eq!(audit.get(&ROOT, "key").unwrap().unwrap().0, 11.into());
    }

    #[test]
    fn queued_bundle_applies_once_a_change_fills_its_dep() {
        let mut rng = make_rng();
        let src = audited_src(&mut rng, 6);
        let changes = src.doc.get_changes(&[]).unwrap();
        let bundles = bundles_of_three(&src);

        let mut dst = Automerge::new();
        dst.apply_bundle(bundles[1].clone()).unwrap();
        assert!(dst.get_heads().is_empty());
        dst.apply_changes(changes[..3].to_vec()).unwrap();
        assert!(dst.staged_bundles.is_empty());
        assert_eq!(dst.get_heads(), src.doc.get_heads());
    }

    #[test]
    fn queued_bundle_survives_save_and_load() {
        let mut rng = make_rng();
        let src = audited_src(&mut rng, 9);
        let bundles = bundles_of_three(&src);

        let mut dst = Automerge::new();
        dst.apply_bundle(bundles[0].clone()).unwrap();
        dst.apply_bundle(bundles[2].clone()).unwrap();
        let mut dst = Automerge::load(&dst.save()).unwrap();
        assert!(!dst.staged_bundles.is_empty());

        dst.apply_bundle(bundles[1].clone()).unwrap();
        assert!(dst.staged_bundles.is_empty());
        assert_eq!(dst.get_heads(), src.doc.get_heads());
    }

    #[test]
    fn missing_deps_include_those_of_queued_bundles() {
        let mut rng = make_rng();
        let src = audited_src(&mut rng, 9);
        let bundles = bundles_of_three(&src);
        let sorted_deps = |b: &Bundle| {
            let mut deps = b.deps().to_vec();
            deps.sort();
            deps
        };

        let mut dst = Automerge::new().enable_audit_mode().unwrap();
        dst.apply_bundle(bundles[2].clone()).unwrap();
        assert_eq!(dst.get_missing_deps(&[]).unwrap(), sorted_deps(&bundles[2]));
        // through a queued bundle to what it lacks
        dst.apply_bundle(bundles[1].clone()).unwrap();
        assert_eq!(dst.get_missing_deps(&[]).unwrap(), sorted_deps(&bundles[1]));
        dst.apply_bundle(bundles[0].clone()).unwrap();
        assert!(dst.get_missing_deps(&[]).unwrap().is_empty());
    }

    #[test]
    fn legacy_save_writes_queued_bundles_as_changes() {
        use crate::automerge::{SaveFormat, SaveOptions};
        use crate::storage::{parse::Input, Chunk};

        let mut rng = make_rng();
        let src = audited_src(&mut rng, 9);
        let bundles = bundles_of_three(&src);
        let legacy = || SaveOptions {
            format: SaveFormat::Legacy,
            ..SaveOptions::default()
        };

        let mut audited = Automerge::new().enable_audit_mode().unwrap();
        let mut next = Automerge::new();
        for doc_bundles in [&bundles[0], &bundles[2]] {
            audited.apply_bundle(doc_bundles.clone()).unwrap();
            next.apply_bundle(doc_bundles.clone()).unwrap();
        }
        for saved in [
            audited.save_with_options(legacy()),
            next.save_with_options(legacy()),
        ] {
            // no chunk a release before bundles cannot read
            let mut input = Input::new(&saved);
            while !input.is_empty() {
                let (rest, chunk) = Chunk::parse(input).unwrap();
                assert!(!matches!(chunk, Chunk::Bundle(..)));
                input = rest.reset();
            }
            // read as an older release would: in audit mode, which stages
            // the changes until the missing ones arrive
            let mut loaded =
                Automerge::<crate::hash_retention::Full, crate::signing::Runtime>::load_as(
                    &saved,
                    Default::default(),
                )
                .unwrap();
            loaded.apply_bundle(bundles[1].clone()).unwrap();
            assert_eq!(loaded.get_heads(), src.doc.get_heads());
        }
    }

    #[test]
    fn a_failing_staged_bundle_is_dropped_and_the_rest_apply() {
        let mut rng = make_rng();
        let src = audited_src(&mut rng, 9);
        let bundles = bundles_of_three(&src);
        // audit mode rehashes the members, so a forged head fails to apply
        let mut forged = bundles[1].clone();
        forged.heads[0].0 = ChangeHash([7; 32]);

        let mut dst = Automerge::new().enable_audit_mode().unwrap();
        dst.apply_bundle(forged).unwrap();
        dst.apply_bundle(bundles[1].clone()).unwrap();
        dst.apply_bundle(bundles[2].clone()).unwrap();
        assert!(dst.get_heads().is_empty());

        assert!(dst.apply_bundle(bundles[0].clone()).is_err());
        assert_eq!(dst.get_heads(), src.doc.get_heads());
        assert!(dst.staged_bundles.is_empty());
        // dropped, so later applies do not fail on it
        dst.apply_changes(vec![]).unwrap();
        Automerge::load(&dst.save()).unwrap();
    }

    #[test]
    fn local_commit_drops_queued_bundles_on_its_seq() {
        let mut rng = make_rng();
        let src = audited_src(&mut rng, 6);
        let bundles = bundles_of_three(&src);

        // the same actor, so the queued bundle's seqs are about to be reused
        let mut dst = AutoCommit::new()
            .with_actor(src.get_actor().clone())
            .unwrap();
        dst.doc.apply_bundle(bundles[1].clone()).unwrap();
        assert!(!dst.doc.staged_bundles.is_empty());
        dst.put(&ROOT, "mine", 1).unwrap();
        dst.commit();
        assert!(dst.doc.staged_bundles.is_empty());
        Automerge::load(&dst.save()).unwrap();
    }

    #[test]
    fn bundle_apply_overlap() {
        let mut rng = make_rng();
        let mut src = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let text = src.put_object(&ROOT, "text", ObjType::Text).unwrap();
        for i in 0..9 {
            src.splice_text(&text, 0, 0, &format!("{}", i)).unwrap();
            src.commit();
        }

        let changes = src.get_changes(&[]).unwrap();
        let make = |cs: &[Change]| src.doc.bundle_for_fragment(&fragment_for(cs)).unwrap();
        let first = make(&changes[..6]);
        let overlapping = make(&changes[3..]); // 3 present, 3 new

        let mut dst = Automerge::new();
        dst.apply_bundle(first.clone()).unwrap();
        dst.apply_bundle(overlapping.clone()).unwrap();

        assert_eq!(dst.get_heads(), src.get_heads());
        dst.debug_cmp(&src.doc);
        let dst = dst.enable_audit_mode().unwrap();
        assert_eq!(dst.save(), src.doc.save());
    }

    #[test]
    fn bundle_fuzz_overlap_apply() {
        let mut rng = make_rng();
        let mut src = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        let list = src.put_object(&ROOT, "list", ObjType::List).unwrap();
        let text = src.put_object(&ROOT, "text", ObjType::Text).unwrap();
        let map = src.put_object(&ROOT, "map", ObjType::Map).unwrap();
        src.insert(&list, 0, "seed").unwrap();
        src.splice_text(&text, 0, 0, "seed").unwrap();
        src.put(&map, "counter", ScalarValue::counter(1)).unwrap();
        src.commit();

        let mut value = 0;
        let mut val = move || {
            value += 1;
            value
        };
        // change counts at single-head points, where a fragment can start or end
        let mut cuts = vec![src.get_changes(&[]).unwrap().len()];
        for round in 0..8 {
            for _ in 0..3 {
                let mut tmp = src.fork().with_actor(rng.random()).unwrap();
                for _ in 0..(rng.random::<u32>() % 6 + 1) {
                    let key = format!("key{}", rng.random::<u32>() % 5);
                    match rng.random::<u32>() % 8 {
                        0 => {
                            let len = tmp.length(&list);
                            tmp.insert(&list, rng.random::<u32>() as usize % len, val())
                                .unwrap();
                        }
                        1 => {
                            let len = tmp.length(&list);
                            tmp.put(&list, rng.random::<u32>() as usize % len, val())
                                .unwrap();
                        }
                        2 => {
                            let len = tmp.length(&list);
                            if len > 1 {
                                tmp.delete(&list, rng.random::<u32>() as usize % len)
                                    .unwrap();
                            }
                        }
                        3 => {
                            let len = tmp.length(&text);
                            let at = rng.random::<u32>() as usize % len;
                            tmp.splice_text(&text, at, 0, &format!("[{}]", val()))
                                .unwrap();
                        }
                        4 => {
                            let len = tmp.length(&text);
                            let at = rng.random::<u32>() as usize % len;
                            let end = std::cmp::min(at + 3, len);
                            if at < end {
                                let mark = Mark {
                                    start: at,
                                    end,
                                    name: "bold".into(),
                                    value: ScalarValue::from(val()),
                                };
                                tmp.mark(&text, mark, ExpandMark::After).unwrap();
                            }
                        }
                        5 => {
                            tmp.put(&map, key, ScalarValue::counter(val())).unwrap();
                        }
                        6 => {
                            if tmp.get(&map, &key).unwrap().is_some() {
                                let _ = tmp.increment(&map, key, val());
                            }
                        }
                        _ => {
                            let _ = tmp.delete(&map, key);
                        }
                    }
                }
                src.merge(&mut tmp).unwrap();
            }
            // unify the concurrent branches, opening a cut
            src.put(&ROOT, "round", round).unwrap();
            src.commit();
            cuts.push(src.get_changes(&[]).unwrap().len());
        }

        let changes = src.get_changes(&[]).unwrap();
        let heads = src.get_heads();
        let saved = src.doc.save();
        let make = |cs: &[Change]| src.doc.bundle_for_fragment(&fragment_for(cs)).unwrap();
        for (i, &first) in cuts.iter().enumerate() {
            for &start in &cuts[..i] {
                let mut dst = Automerge::new();
                dst.apply_bundle(make(&changes[..first])).unwrap();
                dst.apply_bundle(make(&changes[start..])).unwrap();

                assert_eq!(dst.get_heads(), heads, "cut {}..{}", start, first);
                dst.debug_cmp(&src.doc);
                let dst = dst.enable_audit_mode().unwrap();
                assert_eq!(dst.save(), saved, "cut {}..{}", start, first);
            }
        }
    }

    /// A new op over a fully present conflict carries two preds, whether or
    /// not it has a row of its own.
    #[test]
    fn bundle_apply_overlap_succeeds_conflict() {
        for delete in [true, false] {
            let mut rng = make_rng();
            let mut src = AutoCommit::new()
                .with_actor(rng.random())
                .unwrap()
                .enable_audit_mode()
                .unwrap();
            src.put(&ROOT, "seed", 0).unwrap();
            src.commit();

            let mut tmp = src.fork().with_actor(rng.random()).unwrap();
            tmp.put(&ROOT, "x", 2).unwrap();
            tmp.commit();
            src.put(&ROOT, "x", 1).unwrap();
            src.commit();
            src.merge(&mut tmp).unwrap();
            // unify the two writers, leaving x conflicted
            src.put(&ROOT, "unify", true).unwrap();
            src.commit();

            let present = src.get_changes(&[]).unwrap().len();
            if delete {
                src.delete(&ROOT, "x").unwrap();
            } else {
                src.put(&ROOT, "x", 3).unwrap();
            }
            src.commit();

            let changes = src.get_changes(&[]).unwrap();
            let make = |cs: &[Change]| src.doc.bundle_for_fragment(&fragment_for(cs)).unwrap();
            let first = make(&changes[..present]);
            let overlapping = make(&changes);

            let mut dst = Automerge::new();
            dst.apply_bundle(first).unwrap();
            dst.apply_bundle(overlapping).unwrap();

            assert_eq!(dst.get(&ROOT, "x").unwrap().is_none(), delete);
            assert_eq!(dst.get_heads(), src.get_heads());
            dst.debug_cmp(&src.doc);
            let dst = dst.enable_audit_mode().unwrap();
            assert_eq!(dst.save(), src.doc.save());
        }
    }

    #[test]
    fn bundle_apply_overlap_delete_of_skipped_op() {
        // the kept delete has no row of its own: it rides the skipped row's succ
        let mut rng = make_rng();
        let mut src = AutoCommit::new()
            .with_actor(rng.random())
            .unwrap()
            .enable_audit_mode()
            .unwrap();
        src.put(&ROOT, "x", 1).unwrap();
        src.commit();
        src.put(&ROOT, "y", 2).unwrap();
        src.commit();
        src.delete(&ROOT, "x").unwrap();
        src.commit();

        let changes = src.get_changes(&[]).unwrap();
        let make = |cs: &[Change]| src.doc.bundle_for_fragment(&fragment_for(cs)).unwrap();
        let first = make(&changes[..2]);
        let overlapping = make(&changes); // 2 present, 1 new

        let mut dst = Automerge::new();
        dst.apply_bundle(first).unwrap();
        dst.apply_bundle(overlapping).unwrap();

        assert_eq!(dst.get_heads(), src.get_heads());
        dst.debug_cmp(&src.doc);
        let dst = dst.enable_audit_mode().unwrap();
        assert_eq!(dst.save(), src.doc.save());
    }
}
