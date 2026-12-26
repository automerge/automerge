use automerge as am;
use automerge::marks::{Mark, MarkSet};
use automerge::next::transaction::Transactable as _;
use automerge::next::{ChangeId, ReadDoc as _};
use automerge::transaction::{CommitOptions, Transactable as _};
use automerge::{
    AutomergeError, Change, ChangeHash, ChangeMetadata, Cursor, CursorPosition, MoveCursor, ObjId,
    Patch, Prop, ReadDoc as _, Value,
};
use js_sys::{Array, Object, Uint8Array};
use std::ops::RangeBounds;
use wasm_bindgen::{JsCast, JsValue};

use crate::error::{AddCommits, AddFragments, Anonymize, BundleFragments, NeedsAuditMode};
use crate::interop::error::{
    BadChangeHash, BadChangeHashes, BadViewPoint, BadWriteFrontier, Export,
};
use crate::interop::{js_get, js_set, JS};
use crate::{Commit, FragmentInput, FragmentMeta};

macro_rules! with_doc {
    ($doc:expr, $d:ident => $body:expr) => {
        match $doc {
            Doc::Audit($d) => $body,
            Doc::Next($d) => $body,
        }
    };
}

/// `$now` without a view, else `$then`.
macro_rules! read {
    ($doc:expr, $at:expr, $d:ident => $now:expr, $v:ident => $then:expr) => {
        match ($doc, $at) {
            (Doc::Audit($d), None) => $now,
            (Doc::Next($d), None) => $now,
            (Doc::Audit($d), Some(View::Audit($v))) => $then,
            (Doc::Next($d), Some(View::Next($v))) => $then,
            _ => unreachable!("{MODE_MISMATCH}"),
        }
    };
}

/// A document which names history by hash, or by change id if it is a
/// [`next`](am::next) one.
#[derive(Debug, Clone)]
pub(crate) enum Doc {
    Audit(am::AutoCommit),
    Next(am::next::AutoCommit),
}

/// Heads and views come from [`Doc::parse_heads`] and [`Doc::parse_view`], so
/// they are the kind their document takes.
const MODE_MISMATCH: &str = "history is named as the document names it";

pub(crate) enum Heads {
    Hashes(Vec<ChangeHash>),
    Ids(Vec<ChangeId>),
}

impl Heads {
    fn hashes(&self) -> &[ChangeHash] {
        match self {
            Heads::Hashes(h) => h,
            Heads::Ids(_) => unreachable!("{MODE_MISMATCH}"),
        }
    }

    fn ids(&self) -> &[ChangeId] {
        match self {
            Heads::Ids(h) => h,
            Heads::Hashes(_) => unreachable!("{MODE_MISMATCH}"),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum View {
    Audit(am::ViewPoint),
    Next(am::next::ViewPoint),
}

impl View {
    fn audit(self) -> am::ViewPoint {
        match self {
            View::Audit(v) => v,
            View::Next(_) => unreachable!("{MODE_MISMATCH}"),
        }
    }

    fn next(self) -> am::next::ViewPoint {
        match self {
            View::Next(v) => v,
            View::Audit(_) => unreachable!("{MODE_MISMATCH}"),
        }
    }
}

fn strings<T: ToString>(names: &[T]) -> Array {
    names
        .iter()
        .map(|name| JsValue::from_str(&name.to_string()))
        .collect()
}

fn change_ids(ids: &Array) -> Result<Vec<ChangeId>, BadChangeHashes> {
    let parse = |(i, id): (usize, JsValue)| {
        id.as_string()
            .and_then(|id| id.parse().ok())
            .ok_or(BadChangeHashes::NotChangeId(i))
    };
    ids.iter().enumerate().map(parse).collect()
}

/// `None` unless `value` is an array of strings in the form of change ids.
pub(crate) fn as_change_ids(value: &JsValue) -> Option<Result<Vec<ChangeId>, BadChangeHashes>> {
    let ids: &Array = value.dyn_ref()?;
    ids.get(0)
        .as_string()?
        .contains('@')
        .then(|| change_ids(ids))
}

fn export_view<N: ToString + Clone + Ord>(
    heads: &[N],
    frontier: Option<Vec<(String, Array)>>,
) -> Result<JsValue, Export> {
    let result = Object::new();
    js_set(&result, "heads", strings(heads))?;
    if let Some(frontier) = frontier {
        let by_author = Object::new();
        for (author, heads) in frontier {
            js_set(&by_author, author, heads)?;
        }
        js_set(&result, "writeFrontier", by_author)?;
    }
    Ok(result.into())
}

/// A copy with nothing masked and no cursors, any of which could name a change
/// the document lacks, and so could not be converted. Commits `$doc` first.
macro_rules! full_copy {
    ($doc:expr) => {{
        $doc.document();
        let mut copy = $doc.clone();
        copy.integrate();
        copy.reset_diff_cursor();
        let view = copy.view_point();
        if let Some(frontier) = view.write_frontier() {
            for author in frontier.get_write_frontier().keys() {
                copy.reveal_author(author);
            }
        }
        copy
    }};
}

macro_rules! export_view {
    ($view:expr) => {{
        let view = $view;
        let frontier = view.write_frontier().map(|frontier| {
            let by_author = frontier.get_write_frontier();
            by_author
                .iter()
                .map(|(author, heads)| (author.to_string(), strings(heads)))
                .collect()
        });
        export_view(view.heads(), frontier)
    }};
}

fn find_id(
    doc: &mut am::next::AutoCommit,
    name: JsValue,
) -> Result<Option<ChangeId>, BadChangeHash> {
    Ok(match name.as_string().and_then(|name| name.parse().ok()) {
        Some(id) => Some(id),
        None => doc.hash_to_change_id(&JS(name).try_into()?),
    })
}

fn next_fragment_to_js(fragment: &am::next::FragmentMeta) -> JsValue {
    crate::fragment_fields_to_js(
        &fragment.head,
        fragment.level,
        &fragment.boundary,
        &fragment.checkpoints,
        strings(&fragment.members),
    )
}

impl From<Heads> for View {
    fn from(heads: Heads) -> Self {
        match heads {
            Heads::Hashes(heads) => View::Audit(heads.into()),
            Heads::Ids(heads) => View::Next(heads.into()),
        }
    }
}

impl Doc {
    pub(crate) fn new(config: am::Config, audit: bool) -> Self {
        if audit {
            Doc::Audit(am::AutoCommit::from_config(config))
        } else {
            Doc::Next(am::next::AutoCommit::from_config(config))
        }
    }

    pub(crate) fn load(
        data: &[u8],
        options: am::LoadOptions,
        audit: bool,
    ) -> Result<Self, AutomergeError> {
        Ok(if audit {
            Doc::Audit(am::AutoCommit::load_with_options(data, options)?)
        } else {
            Doc::Next(am::next::AutoCommit::load_with_options(data, options)?)
        })
    }

    pub(crate) fn is_audit(&self) -> bool {
        matches!(self, Doc::Audit(_))
    }

    pub(crate) fn set_audit(&mut self, audit: bool) -> Result<(), AutomergeError> {
        if audit == self.is_audit() {
            return Ok(());
        }
        let blank = Doc::Audit(am::AutoCommit::new());
        let (doc, result) = match std::mem::replace(self, blank) {
            Doc::Audit(doc) => match doc.into_next() {
                Ok(doc) => (Doc::Next(doc), Ok(())),
                Err(e) => {
                    let (doc, error) = e.into_parts();
                    (Doc::Audit(doc), Err(error))
                }
            },
            Doc::Next(doc) => match doc.into_audit() {
                Ok(doc) => (Doc::Audit(doc), Ok(())),
                Err(e) => {
                    let (doc, error) = e.into_parts();
                    (Doc::Next(doc), Err(error))
                }
            },
        };
        *self = doc;
        result
    }

    pub(crate) fn audit(&mut self) -> Result<&mut am::AutoCommit, NeedsAuditMode> {
        match self {
            Doc::Audit(d) => Ok(d),
            Doc::Next(_) => Err(NeedsAuditMode),
        }
    }

    /// `None` for `undefined` or `null`.
    pub(crate) fn parse_heads(&self, heads: JsValue) -> Result<Option<Heads>, BadChangeHashes> {
        if heads.is_undefined() || heads.is_null() {
            return Ok(None);
        }
        let Ok(heads) = heads.dyn_into::<Array>() else {
            return Err(BadChangeHashes::NotArray);
        };
        Ok(Some(match self {
            Doc::Audit(_) => Heads::Hashes(JS(heads.into()).try_into()?),
            Doc::Next(_) => Heads::Ids(change_ids(&heads)?),
        }))
    }

    /// Accepts `undefined` or `null` (no view), a `Heads` array (a view which
    /// follows the document's write-frontier), or an object
    /// `{ heads: Heads, writeFrontier?: Record<Author, Heads> }`. When
    /// `writeFrontier` is present it is the view's write-frontier, otherwise
    /// the view follows the document.
    pub(crate) fn parse_view(&self, value: JsValue) -> Result<Option<View>, BadViewPoint> {
        if value.is_undefined() || value.is_null() {
            return Ok(None);
        }
        let (heads, frontier) = if value.is_array() {
            (value, JsValue::UNDEFINED)
        } else {
            let Some(obj) = value.dyn_ref::<Object>() else {
                return Err(BadViewPoint::NotHeadsOrObject);
            };
            (js_get(obj, "heads")?.0, js_get(obj, "writeFrontier")?.0)
        };
        let heads = self.parse_heads(heads)?.ok_or(BadViewPoint::MissingHeads)?;
        let frontier = if frontier.is_undefined() || frontier.is_null() {
            None
        } else {
            Some(self.parse_write_frontier(frontier)?)
        };
        Ok(Some(match heads {
            Heads::Hashes(heads) => {
                let view = am::ViewPoint::from(heads);
                View::Audit(match frontier {
                    None => view,
                    Some(frontier) => {
                        let mut bounds = am::WriteFrontier::new();
                        for (author, heads) in frontier {
                            bounds.mask_author(author, heads.hashes().to_vec());
                        }
                        view.with_write_frontier(bounds)
                    }
                })
            }
            Heads::Ids(heads) => {
                let view = am::next::ViewPoint::from(heads);
                View::Next(match frontier {
                    None => view,
                    Some(frontier) => {
                        let mut bounds = am::next::WriteFrontier::new();
                        for (author, heads) in frontier {
                            bounds.mask_author(author, heads.ids().to_vec());
                        }
                        view.with_write_frontier(bounds)
                    }
                })
            }
        }))
    }

    fn parse_write_frontier(
        &self,
        value: JsValue,
    ) -> Result<Vec<(am::Author<'static>, Heads)>, BadWriteFrontier> {
        let Some(obj) = value.dyn_ref::<Object>() else {
            return Err(BadWriteFrontier::NotObject);
        };
        let parse = |key: JsValue| {
            let author = key.as_string().ok_or(BadWriteFrontier::KeyNotString)?;
            let heads = self
                .parse_heads(js_get(obj, key)?.0)
                .map_err(|e| BadWriteFrontier::BadHeads(author.clone(), e))?
                .ok_or_else(|| BadWriteFrontier::MissingHeads(author.clone()))?;
            let author = am::Author::try_from(author.clone())
                .map_err(|e| BadWriteFrontier::BadAuthor(author, e))?;
            Ok((author, heads))
        };
        Object::keys(obj).iter().map(parse).collect()
    }

    pub(crate) fn view_point(&mut self) -> Result<JsValue, Export> {
        with_doc!(self, d => export_view!(d.view_point()))
    }

    pub(crate) fn view_at(&mut self, at: View) -> Result<JsValue, Export> {
        match self {
            Doc::Audit(d) => export_view!(d.view_at(at.audit())),
            Doc::Next(d) => export_view!(d.view_at(at.next())),
        }
    }

    pub(crate) fn heads(&mut self) -> Array {
        with_doc!(self, d => strings(&d.get_heads()))
    }

    pub(crate) fn published_heads(&mut self) -> Array {
        with_doc!(self, d => strings(&d.published_heads()))
    }

    pub(crate) fn commit_with(&mut self, options: CommitOptions) -> JsValue {
        let name = with_doc!(self, d => d.commit_with(options).map(|name| name.to_string()));
        name.map_or(JsValue::NULL, JsValue::from)
    }

    pub(crate) fn empty_change(&mut self, options: CommitOptions) -> JsValue {
        with_doc!(self, d => d.empty_change(options).to_string()).into()
    }

    /// A document in the other mode is merged through a saved copy.
    pub(crate) fn merge(&mut self, other: &mut Doc) -> Result<Array, AutomergeError> {
        match (&mut *self, other) {
            (Doc::Audit(d), Doc::Audit(o)) => Ok(strings(&d.merge(o)?)),
            (Doc::Next(d), Doc::Next(o)) => Ok(strings(&d.merge(o)?)),
            (_, other) => {
                let format = if other.is_audit() {
                    am::SaveFormat::Document
                } else {
                    am::SaveFormat::BundleNext
                };
                let options = am::SaveOptions {
                    format,
                    retain_orphans: false,
                    ..Default::default()
                };
                // Saving `other` itself would make its next incremental save
                // leave out what is in this one.
                let bytes = with_doc!(other, o => {
                    o.document();
                    o.clone().save_with_options(options)
                });
                self.load_incremental(&bytes)?;
                Ok(self.heads())
            }
        }
    }

    pub(crate) fn fork_at(&mut self, at: View) -> Result<Doc, AutomergeError> {
        Ok(match self {
            Doc::Audit(d) => Doc::Audit(d.fork_at(at.audit())?),
            Doc::Next(d) => Doc::Next(d.fork_at(at.next())?),
        })
    }

    pub(crate) fn fork_with_options(
        &mut self,
        options: am::ForkOptions,
    ) -> Result<Doc, AutomergeError> {
        Ok(match self {
            Doc::Audit(d) => Doc::Audit(d.fork_with_options(options)?),
            Doc::Next(d) => Doc::Next(d.fork_with_options(options)?),
        })
    }

    pub(crate) fn anonymize(&mut self) -> Result<Doc, Anonymize> {
        Ok(match self {
            Doc::Audit(d) => Doc::Audit(d.anonymize()?),
            Doc::Next(d) => {
                let copy = full_copy!(d).into_audit();
                let mut copy = copy.map_err(AutomergeError::from)?;
                let anonymous = copy.anonymize()?.into_next();
                Doc::Next(anonymous.map_err(AutomergeError::from)?)
            }
        })
    }

    pub(crate) fn keys(&self, obj: &ObjId, at: Option<View>) -> Result<Array, AutomergeError> {
        let keys = match (self, at) {
            (Doc::Audit(d), None) => d.keys(obj),
            (Doc::Next(d), None) => d.keys(obj),
            (Doc::Audit(d), Some(at)) => d.keys_at(obj, at.audit()),
            (Doc::Next(d), Some(at)) => d.keys_at(obj, at.next())?,
        };
        Ok(keys.map(|key| JsValue::from_str(&key)).collect())
    }

    pub(crate) fn text(&self, obj: &ObjId, at: Option<View>) -> Result<String, AutomergeError> {
        read!(self, at, d => d.text(obj), at => d.text_at(obj, at))
    }

    pub(crate) fn spans(
        &self,
        obj: &ObjId,
        at: Option<View>,
    ) -> Result<am::iter::Spans<'_>, AutomergeError> {
        read!(self, at, d => d.spans(obj), at => d.spans_at(obj, at))
    }

    pub(crate) fn get(
        &self,
        obj: &ObjId,
        prop: impl Into<Prop>,
        at: Option<&View>,
    ) -> Result<Option<(Value<'_>, ObjId)>, AutomergeError> {
        read!(self, at, d => d.get(obj, prop), at => d.get_at(obj, prop, at))
    }

    pub(crate) fn get_all(
        &self,
        obj: &ObjId,
        prop: Prop,
        at: Option<View>,
    ) -> Result<Vec<(Value<'_>, ObjId)>, AutomergeError> {
        read!(self, at, d => d.get_all(obj, prop), at => d.get_all_at(obj, prop, at))
    }

    pub(crate) fn parents(
        &self,
        obj: &ObjId,
        at: Option<View>,
    ) -> Result<am::Parents<'_>, AutomergeError> {
        read!(self, at, d => d.parents(obj), at => d.parents_at(obj, at))
    }

    pub(crate) fn length(&self, obj: &ObjId) -> usize {
        with_doc!(self, d => d.length(obj))
    }

    pub(crate) fn length_at(&self, obj: &ObjId, at: Option<View>) -> Result<usize, AutomergeError> {
        match (self, at) {
            (_, None) => Ok(self.length(obj)),
            (Doc::Audit(d), Some(at)) => Ok(d.length_at(obj, at.audit())),
            (Doc::Next(d), Some(at)) => d.length_at(obj, at.next()),
        }
    }

    pub(crate) fn iter_at(
        &self,
        obj: &ObjId,
        at: Option<View>,
    ) -> Result<am::iter::DocIter<'_>, AutomergeError> {
        match self {
            Doc::Audit(d) => Ok(d.iter_at(obj, at.map(View::audit))),
            Doc::Next(d) => d.iter_at(obj, at.map(View::next)),
        }
    }

    pub(crate) fn hydrate(
        &self,
        obj: &ObjId,
        at: Option<View>,
    ) -> Result<am::hydrate::Value, AutomergeError> {
        match self {
            Doc::Audit(d) => d.hydrate(obj, at.map(View::audit)),
            Doc::Next(d) => d.hydrate(obj, at.map(View::next)),
        }
    }

    pub(crate) fn marks(&self, obj: &ObjId, at: Option<View>) -> Result<Vec<Mark>, AutomergeError> {
        read!(self, at, d => d.marks(obj), at => d.marks_at(obj, at))
    }

    pub(crate) fn get_marks(
        &self,
        obj: &ObjId,
        index: usize,
        at: Option<View>,
    ) -> Result<MarkSet, AutomergeError> {
        match self {
            Doc::Audit(d) => d.get_marks(obj, index, at.map(View::audit)),
            Doc::Next(d) => d.get_marks(obj, index, at.map(View::next)),
        }
    }

    pub(crate) fn get_cursor(
        &self,
        obj: &ObjId,
        position: CursorPosition,
        at: Option<View>,
        move_cursor: MoveCursor,
    ) -> Result<Cursor, AutomergeError> {
        match self {
            Doc::Audit(d) => d.get_cursor_moving(obj, position, at.map(View::audit), move_cursor),
            Doc::Next(d) => d.get_cursor_moving(obj, position, at.map(View::next), move_cursor),
        }
    }

    pub(crate) fn get_cursor_position(
        &self,
        obj: &ObjId,
        cursor: &Cursor,
        at: Option<View>,
    ) -> Result<usize, AutomergeError> {
        match self {
            Doc::Audit(d) => d.get_cursor_position(obj, cursor, at.map(View::audit)),
            Doc::Next(d) => d.get_cursor_position(obj, cursor, at.map(View::next)),
        }
    }

    pub(crate) fn diff(&mut self, before: View, after: View) -> Result<Vec<Patch>, AutomergeError> {
        match self {
            Doc::Audit(d) => Ok(d.diff(before.audit(), after.audit())),
            Doc::Next(d) => d.diff(before.next(), after.next()),
        }
    }

    pub(crate) fn diff_obj(
        &mut self,
        obj: &ObjId,
        before: View,
        after: View,
        recursive: bool,
    ) -> Result<Vec<Patch>, AutomergeError> {
        match self {
            Doc::Audit(d) => d.diff_obj(obj, before.audit(), after.audit(), recursive),
            Doc::Next(d) => d.diff_obj(obj, before.next(), after.next(), recursive),
        }
    }

    pub(crate) fn isolate(&mut self, heads: &Heads) -> Result<(), AutomergeError> {
        match self {
            Doc::Audit(d) => {
                d.isolate(heads.hashes());
                Ok(())
            }
            Doc::Next(d) => d.isolate(heads.ids()),
        }
    }

    pub(crate) fn mask_author(&mut self, author: am::Author<'static>, heads: Option<&Heads>) {
        match self {
            Doc::Audit(d) => d.mask_author(author, heads.map_or(&[], Heads::hashes)),
            Doc::Next(d) => d.mask_author(author, heads.map_or(&[], Heads::ids)),
        }
    }

    pub(crate) fn save_after(&mut self, heads: Option<&Heads>) -> Result<Vec<u8>, AutomergeError> {
        match self {
            Doc::Audit(d) => Ok(d.save_after(heads.map_or(&[], Heads::hashes))),
            Doc::Next(d) => d.save_after(heads.map_or(&[], Heads::ids)),
        }
    }

    pub(crate) fn save_and_verify(&mut self) -> Result<Vec<u8>, AutomergeError> {
        match self {
            Doc::Audit(d) => d.save_and_verify(),
            Doc::Next(d) => {
                let bytes = d.save();
                am::Automerge::load(&bytes)?;
                Ok(bytes)
            }
        }
    }

    pub(crate) fn load_incremental(&mut self, data: &[u8]) -> Result<usize, AutomergeError> {
        with_doc!(self, d => d.load_incremental(data))
    }

    pub(crate) fn get_changes(&mut self, have_deps: &Heads) -> Result<Vec<Change>, AutomergeError> {
        match self {
            Doc::Audit(d) => Ok(d.get_changes(have_deps.hashes())),
            Doc::Next(d) => d.get_changes(have_deps.ids()),
        }
    }

    pub(crate) fn get_changes_meta(&mut self, have_deps: &Heads) -> Result<Array, AutomergeError> {
        Ok(match self {
            Doc::Audit(d) => {
                let metas = d.get_changes_meta(have_deps.hashes());
                metas.iter().map(JS::from).collect()
            }
            Doc::Next(d) => {
                let metas = d.get_changes_meta(have_deps.ids())?;
                metas.iter().map(JS::from).collect()
            }
        })
    }

    pub(crate) fn get_changes_added(
        &mut self,
        other: &mut Doc,
    ) -> Result<Vec<Change>, AutomergeError> {
        match (self, other) {
            (Doc::Audit(d), Doc::Audit(o)) => Ok(d.get_changes_added(o)),
            (Doc::Next(d), Doc::Next(o)) => d.get_changes_added(o),
            (Doc::Audit(d), Doc::Next(o)) => {
                let other = full_copy!(o).into_audit();
                let mut other = other.map_err(AutomergeError::from)?;
                Ok(d.get_changes_added(&mut other))
            }
            (Doc::Next(d), Doc::Audit(o)) => {
                let other = full_copy!(o).into_next();
                let mut other = other.map_err(AutomergeError::from)?;
                d.get_changes_added(&mut other)
            }
        }
    }

    pub(crate) fn find_change(&mut self, name: JsValue) -> Result<Option<Change>, BadChangeHash> {
        Ok(match self {
            Doc::Audit(d) => d.get_change_by_hash(&JS(name).try_into()?),
            Doc::Next(d) => find_id(d, name)?.and_then(|id| d.get_change_by_id(&id)),
        })
    }

    pub(crate) fn find_change_meta(
        &mut self,
        name: JsValue,
    ) -> Result<Option<JsValue>, BadChangeHash> {
        Ok(match self {
            Doc::Audit(d) => {
                let meta = d.get_change_meta_by_hash(&JS(name).try_into()?);
                meta.map(|meta| JS::from(&meta).0)
            }
            Doc::Next(d) => {
                let meta = find_id(d, name)?.and_then(|id| d.get_change_meta_by_id(&id));
                meta.map(|meta| JS::from(&meta).0)
            }
        })
    }

    pub(crate) fn has_heads(&mut self, heads: &Heads) -> bool {
        match self {
            Doc::Audit(d) => {
                let mut heads = heads.hashes().iter();
                heads.all(|hash| d.get_change_meta_by_hash(hash).is_some())
            }
            Doc::Next(d) => heads.ids().iter().all(|id| d.has_change_id(id)),
        }
    }

    pub(crate) fn change_names_in_order(&mut self) -> Result<Array, AutomergeError> {
        let names: Vec<_> = match self {
            Doc::Audit(d) => {
                let changes = d.get_changes_meta(&[]);
                changes.iter().map(|c| c.hash.to_string()).collect()
            }
            Doc::Next(d) => {
                let changes = d.get_changes_meta(&[])?;
                let name = |c: &ChangeMetadata<'_>| format!("{}@{}", c.seq, c.actor);
                changes.iter().map(name).collect()
            }
        };
        Ok(strings(&names))
    }

    pub(crate) fn get_missing_deps(
        &mut self,
        heads: Option<&Heads>,
    ) -> Result<Vec<ChangeHash>, AutomergeError> {
        match self {
            Doc::Audit(d) => Ok(d.get_missing_deps(heads.map_or(&[], Heads::hashes))),
            Doc::Next(d) => d.get_missing_deps(heads.map_or(&[], Heads::ids)),
        }
    }

    pub(crate) fn fragments_meta<R: RangeBounds<usize>>(&mut self, levels: R) -> Array {
        match self {
            Doc::Audit(d) => to_array(&d.fragments(levels), crate::fragment_to_js),
            Doc::Next(d) => to_array(&d.fragments_meta(levels), next_fragment_to_js),
        }
    }

    pub(crate) fn fragments_since_meta<R: RangeBounds<usize>>(
        &mut self,
        heads: &Heads,
        levels: R,
    ) -> Result<Array, AutomergeError> {
        Ok(match self {
            Doc::Audit(d) => {
                let fragments = d.fragments_since(heads.hashes(), levels);
                to_array(&fragments, crate::fragment_to_js)
            }
            Doc::Next(d) => {
                let fragments = d.fragments_since_meta(heads.ids(), levels)?;
                to_array(&fragments, next_fragment_to_js)
            }
        })
    }

    pub(crate) fn get_fragment_meta(&mut self, head: ChangeHash) -> Option<JsValue> {
        match self {
            Doc::Audit(d) => Some(crate::fragment_to_js(&d.get_fragment(head)?)),
            Doc::Next(d) => Some(next_fragment_to_js(&d.get_fragment_meta(head)?)),
        }
    }

    pub(crate) fn add_commits(&mut self, commits: Vec<Commit>) -> Result<(), AddCommits> {
        match self {
            Doc::Audit(d) => {
                let groups = commits
                    .into_iter()
                    .map(Commit::into_loaded_group)
                    .collect::<Result<Vec<_>, _>>()?;
                d.apply_changes(groups)?;
            }
            Doc::Next(d) => d.apply_fragments(commits.iter().map(|c| &c.bytes))?,
        }
        Ok(())
    }

    pub(crate) fn add_fragments(
        &mut self,
        fragments: Vec<FragmentInput>,
    ) -> Result<(), AddFragments> {
        match self {
            Doc::Audit(d) => {
                let parse = |FragmentInput { meta, bytes }| match meta {
                    FragmentMeta::Audit(meta) => meta.parse_with_signatures(&bytes),
                    FragmentMeta::Next(meta) => am::next::Fragment { meta, bytes }.parse(),
                };
                let groups: Result<Vec<_>, _> = fragments.into_iter().map(parse).collect();
                d.apply_changes(groups?)?;
            }
            Doc::Next(d) => d.apply_fragments(fragments.iter().map(|f| &f.bytes))?,
        }
        Ok(())
    }

    pub(crate) fn bundle_fragments(
        &mut self,
        fragments: Vec<FragmentMeta>,
    ) -> Result<Array, BundleFragments> {
        let bytes: Vec<_> = match self {
            Doc::Audit(d) => {
                let hashed = |meta| match meta {
                    FragmentMeta::Audit(meta) => Ok(meta),
                    FragmentMeta::Next(_) => Err(BundleFragments::MembersNotHashes),
                };
                let fragments: Result<Vec<_>, _> = fragments.into_iter().map(hashed).collect();
                d.bundle_fragments(fragments?)
            }
            Doc::Next(d) => {
                let head = |meta: &FragmentMeta| match meta {
                    FragmentMeta::Audit(meta) => meta.head,
                    FragmentMeta::Next(meta) => meta.head,
                };
                let heads: Vec<_> = fragments.iter().map(head).collect();
                let found = d.get_fragments(&heads);
                let mut found = found.into_iter().peekable();
                let mut take = |head| {
                    let fragment = found.next_if(|f| f.meta.head == head);
                    fragment
                        .map(|f| f.bytes)
                        .ok_or(BundleFragments::NoSuchFragment(head))
                };
                heads.into_iter().map(&mut take).collect::<Result<_, _>>()?
            }
        };
        Ok(bytes.iter().map(|b| Uint8Array::from(&b[..])).collect())
    }
}

impl Doc {
    pub(crate) fn pending_ops(&self) -> usize {
        with_doc!(self, d => d.pending_ops())
    }

    pub(crate) fn init_root_from_hydrate(
        &mut self,
        value: &am::hydrate::Map,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.init_root_from_hydrate(value))
    }

    pub(crate) fn put(
        &mut self,
        obj: &ObjId,
        prop: impl Into<Prop>,
        value: impl Into<am::ScalarValue>,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.put(obj, prop, value))
    }

    pub(crate) fn put_object(
        &mut self,
        obj: &ObjId,
        prop: impl Into<Prop>,
        kind: am::ObjType,
    ) -> Result<ObjId, AutomergeError> {
        with_doc!(self, d => d.put_object(obj, prop, kind))
    }

    pub(crate) fn insert(
        &mut self,
        obj: &ObjId,
        index: usize,
        value: impl Into<am::ScalarValue>,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.insert(obj, index, value))
    }

    pub(crate) fn insert_object(
        &mut self,
        obj: &ObjId,
        index: usize,
        kind: am::ObjType,
    ) -> Result<ObjId, AutomergeError> {
        with_doc!(self, d => d.insert_object(obj, index, kind))
    }

    pub(crate) fn batch_create_object(
        &mut self,
        obj: &ObjId,
        prop: impl Into<Prop>,
        value: &am::hydrate::Value,
        insert: bool,
    ) -> Result<ObjId, AutomergeError> {
        with_doc!(self, d => d.batch_create_object(obj, prop, value, insert))
    }

    pub(crate) fn increment(
        &mut self,
        obj: &ObjId,
        prop: impl Into<Prop>,
        value: i64,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.increment(obj, prop, value))
    }

    pub(crate) fn delete(
        &mut self,
        obj: &ObjId,
        prop: impl Into<Prop>,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.delete(obj, prop))
    }

    pub(crate) fn splice(
        &mut self,
        obj: &ObjId,
        pos: usize,
        del: isize,
        values: impl IntoIterator<Item = impl Into<am::hydrate::Value>>,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.splice(obj, pos, del, values))
    }

    pub(crate) fn splice_text(
        &mut self,
        obj: &ObjId,
        pos: usize,
        del: isize,
        text: &str,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.splice_text(obj, pos, del, text))
    }

    pub(crate) fn update_text(
        &mut self,
        obj: &ObjId,
        text: impl AsRef<str>,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.update_text(obj, text))
    }

    pub(crate) fn update_spans(
        &mut self,
        obj: &ObjId,
        config: am::marks::UpdateSpansConfig,
        spans: impl IntoIterator<Item = am::iter::Span>,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.update_spans(obj, config, spans))
    }

    pub(crate) fn update_object(
        &mut self,
        obj: &ObjId,
        value: &am::hydrate::Value,
    ) -> Result<(), am::error::UpdateObjectError> {
        with_doc!(self, d => d.update_object(obj, value))
    }

    pub(crate) fn mark(
        &mut self,
        obj: &ObjId,
        mark: Mark,
        expand: am::marks::ExpandMark,
    ) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.mark(obj, mark, expand))
    }

    pub(crate) fn split_block(
        &mut self,
        obj: &ObjId,
        index: usize,
    ) -> Result<ObjId, AutomergeError> {
        with_doc!(self, d => d.split_block(obj, index))
    }

    pub(crate) fn join_block(&mut self, obj: &ObjId, index: usize) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.join_block(obj, index))
    }

    pub(crate) fn replace_block(
        &mut self,
        obj: &ObjId,
        index: usize,
    ) -> Result<ObjId, AutomergeError> {
        with_doc!(self, d => d.replace_block(obj, index))
    }

    pub(crate) fn rollback(&mut self) -> usize {
        with_doc!(self, d => d.rollback())
    }

    pub(crate) fn object_type(&self, obj: &ObjId) -> Result<am::ObjType, AutomergeError> {
        with_doc!(self, d => d.object_type(obj))
    }

    pub(crate) fn import(&self, id: &str) -> Result<(ObjId, am::ObjType), AutomergeError> {
        with_doc!(self, d => d.import(id))
    }

    pub(crate) fn get_actor(&self) -> &am::ActorId {
        with_doc!(self, d => d.get_actor())
    }

    pub(crate) fn check_actor_binding(&self, actor: &am::ActorId) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.check_actor_binding(actor))
    }

    pub(crate) fn get_author(&self) -> Option<&am::Author<'static>> {
        with_doc!(self, d => d.get_author())
    }

    pub(crate) fn get_authors(&self) -> &[am::Author<'static>] {
        with_doc!(self, d => d.get_authors())
    }

    pub(crate) fn get_author_for_actor(&self, actor: &am::ActorId) -> Option<am::Author<'_>> {
        with_doc!(self, d => d.get_author_for_actor(actor))
    }

    pub(crate) fn get_actors_for_author(&self, author: &am::Author<'_>) -> Vec<am::ActorId> {
        with_doc!(self, d => d.get_actors_for_author(author))
    }

    pub(crate) fn reveal_author(&mut self, author: &am::Author<'static>) {
        with_doc!(self, d => d.reveal_author(author))
    }

    pub(crate) fn is_author_masked(&self, author: &am::Author<'_>) -> bool {
        with_doc!(self, d => d.is_author_masked(author))
    }

    pub(crate) fn diff_incremental(&mut self) -> Vec<Patch> {
        with_doc!(self, d => d.diff_incremental())
    }

    pub(crate) fn update_diff_cursor(&mut self) {
        with_doc!(self, d => d.update_diff_cursor())
    }

    pub(crate) fn reset_diff_cursor(&mut self) {
        with_doc!(self, d => d.reset_diff_cursor())
    }

    pub(crate) fn integrate(&mut self) {
        with_doc!(self, d => d.integrate())
    }

    pub(crate) fn save(&mut self) -> Vec<u8> {
        with_doc!(self, d => d.save())
    }

    pub(crate) fn save_incremental(&mut self) -> Vec<u8> {
        with_doc!(self, d => d.save_incremental())
    }

    pub(crate) fn save_nocompress(&mut self) -> Vec<u8> {
        with_doc!(self, d => d.save_nocompress())
    }

    pub(crate) fn apply_changes(&mut self, changes: Vec<Change>) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.apply_changes(changes))
    }

    pub(crate) fn get_last_local_change(&mut self) -> Option<Change> {
        with_doc!(self, d => d.get_last_local_change())
    }

    pub(crate) fn insert_signatures(
        &mut self,
        signatures: impl IntoIterator<Item = (ChangeHash, am::signature::ed25519::Signature)>,
    ) -> am::SignatureBatchOutcome {
        with_doc!(self, d => d.insert_signatures(signatures))
    }

    pub(crate) fn signing_requests(
        &mut self,
    ) -> Result<am::SigningRequests, am::attestation::error::NotAttested> {
        with_doc!(self, d => d.signing_requests())
    }

    pub(crate) fn has_unpublished_changes(&self) -> bool {
        with_doc!(self, d => d.has_unpublished_changes())
    }

    pub(crate) fn dump(&mut self) {
        with_doc!(self, d => d.dump())
    }

    pub(crate) fn stats(&self) -> am::Stats {
        with_doc!(self, d => d.stats())
    }

    #[allow(deprecated)]
    pub(crate) fn set_actor(&mut self, actor: am::ActorId) -> Result<(), AutomergeError> {
        with_doc!(self, d => d.set_actor(actor).map(|_| ()))
    }

    pub(crate) fn diff_cursor_is_empty(&self) -> bool {
        with_doc!(self, d => d.diff_cursor().heads().is_empty())
    }
}

fn to_array<T>(items: &[T], to_js: fn(&T) -> JsValue) -> Array {
    items.iter().map(to_js).collect()
}
