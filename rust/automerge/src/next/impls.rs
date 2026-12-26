// `Reader` and `Writer` can't be named outside the crate, so neither can what
// they mention.
#![allow(private_interfaces, private_bounds)]

use crate::automerge::view::ReadAt;
use crate::cursor::{CursorPosition, MoveCursor};
use crate::error::UpdateObjectError;
use crate::exid::ExId;
use crate::hydrate;
use crate::iter::{DocIter, Keys, ListRange, MapRange, Span, Spans, Values};
use crate::marks::{ExpandMark, Mark, MarkSet, UpdateSpansConfig};
use crate::op_set2::Parents;
use crate::text_diff::{myers_block_diff, myers_diff};
use crate::transaction::TransactionInner;
use crate::{
    AutomergeError, Change, ChangeHash, Cursor, ObjType, Prop, ScalarValue, TextEncoding, Value,
};

use super::transaction::{OwnedTransaction, Transaction};
use super::{AutoCommit, Automerge, ChangeId, ReadDoc, Stats, Transactable, ViewPoint};

pub trait Reader {
    fn doc(&self) -> &Automerge;

    fn scope(&self) -> ReadAt<'_> {
        self.scope_known(None)
    }

    /// The heads of `at` must be in the document.
    fn scope_known(&self, at: Option<&ViewPoint>) -> ReadAt<'_>;

    fn scope_at(&self, at: Option<&ViewPoint>) -> Result<ReadAt<'_>, AutomergeError> {
        if let Some(at) = at {
            self.doc().check_ids(at.heads())?;
        }
        Ok(self.scope_known(at))
    }
}

pub trait Writer: Reader {
    fn open_transaction(&self) -> Option<&TransactionInner>;

    fn heads_for_new_transaction(&self) -> Vec<ChangeId> {
        self.doc().get_heads()
    }

    fn do_tx<F, O>(&mut self, f: F) -> O
    where
        F: FnOnce(&mut TransactionInner, &mut Automerge) -> O;
}

impl Reader for Automerge {
    fn doc(&self) -> &Automerge {
        self
    }

    fn scope_known(&self, at: Option<&ViewPoint>) -> ReadAt<'_> {
        self.read_at(at)
    }
}

impl Reader for AutoCommit {
    fn doc(&self) -> &Automerge {
        &self.doc
    }

    fn scope_known(&self, at: Option<&ViewPoint>) -> ReadAt<'_> {
        self.get_scope(at)
    }
}

impl Writer for AutoCommit {
    fn open_transaction(&self) -> Option<&TransactionInner> {
        self.transaction.as_ref()
    }

    fn heads_for_new_transaction(&self) -> Vec<ChangeId> {
        match &self.isolation {
            Some(heads) => heads.clone(),
            None => self.doc.get_heads(),
        }
    }

    fn do_tx<F, O>(&mut self, f: F) -> O
    where
        F: FnOnce(&mut TransactionInner, &mut Automerge) -> O,
    {
        self.ensure_transaction_open();
        let tx = self.transaction.as_mut().expect("opened above");
        f(tx, &mut self.doc)
    }
}

impl Reader for Transaction<'_> {
    fn doc(&self) -> &Automerge {
        self.doc
    }

    fn scope_known(&self, at: Option<&ViewPoint>) -> ReadAt<'_> {
        self.get_scope(at)
    }
}

impl Writer for Transaction<'_> {
    fn open_transaction(&self) -> Option<&TransactionInner> {
        self.inner.as_ref()
    }

    fn do_tx<F, O>(&mut self, f: F) -> O
    where
        F: FnOnce(&mut TransactionInner, &mut Automerge) -> O,
    {
        self.do_tx(f)
    }
}

impl Reader for OwnedTransaction {
    fn doc(&self) -> &Automerge {
        &self.doc
    }

    fn scope_known(&self, at: Option<&ViewPoint>) -> ReadAt<'_> {
        self.get_scope(at)
    }
}

impl Writer for OwnedTransaction {
    fn open_transaction(&self) -> Option<&TransactionInner> {
        self.inner.as_ref()
    }

    fn do_tx<F, O>(&mut self, f: F) -> O
    where
        F: FnOnce(&mut TransactionInner, &mut Automerge) -> O,
    {
        self.do_tx(f)
    }
}

impl<T: Reader> ReadDoc for T {
    fn keys<O: AsRef<ExId>>(&self, obj: O) -> Keys<'_> {
        self.doc().keys_for(obj.as_ref(), self.scope())
    }

    fn keys_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Keys<'_>, AutomergeError> {
        Ok(self
            .doc()
            .keys_for(obj.as_ref(), self.scope_at(Some(&at.into()))?))
    }

    fn iter_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: Option<ViewPoint>,
    ) -> Result<DocIter<'_>, AutomergeError> {
        Ok(self
            .doc()
            .iter_for(obj.as_ref(), self.scope_at(at.as_ref())?))
    }

    fn map_range<'b, O: AsRef<ExId>, R: std::ops::RangeBounds<String> + 'b>(
        &'b self,
        obj: O,
        range: R,
    ) -> MapRange<'b> {
        self.doc().map_range_for(obj.as_ref(), range, self.scope())
    }

    fn map_range_at<'b, O: AsRef<ExId>, R: std::ops::RangeBounds<String> + 'b>(
        &'b self,
        obj: O,
        range: R,
        at: impl Into<ViewPoint>,
    ) -> Result<MapRange<'b>, AutomergeError> {
        Ok(self
            .doc()
            .map_range_for(obj.as_ref(), range, self.scope_at(Some(&at.into()))?))
    }

    fn list_range<O: AsRef<ExId>, R: std::ops::RangeBounds<usize>>(
        &self,
        obj: O,
        range: R,
    ) -> ListRange<'_> {
        self.doc().list_range_for(obj.as_ref(), range, self.scope())
    }

    fn list_range_at<O: AsRef<ExId>, R: std::ops::RangeBounds<usize>>(
        &self,
        obj: O,
        range: R,
        at: impl Into<ViewPoint>,
    ) -> Result<ListRange<'_>, AutomergeError> {
        Ok(self
            .doc()
            .list_range_for(obj.as_ref(), range, self.scope_at(Some(&at.into()))?))
    }

    fn values<O: AsRef<ExId>>(&self, obj: O) -> Values<'_> {
        self.doc().values_for(obj.as_ref(), self.scope())
    }

    fn values_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Values<'_>, AutomergeError> {
        Ok(self
            .doc()
            .values_for(obj.as_ref(), self.scope_at(Some(&at.into()))?))
    }

    fn length<O: AsRef<ExId>>(&self, obj: O) -> usize {
        self.doc().length_for(obj.as_ref(), self.scope())
    }

    fn length_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<usize, AutomergeError> {
        Ok(self
            .doc()
            .length_for(obj.as_ref(), self.scope_at(Some(&at.into()))?))
    }

    fn object_type<O: AsRef<ExId>>(&self, obj: O) -> Result<ObjType, AutomergeError> {
        self.doc().object_type_for(obj.as_ref())
    }

    fn text<O: AsRef<ExId>>(&self, obj: O) -> Result<String, AutomergeError> {
        self.doc().text_for(obj.as_ref(), self.scope())
    }

    fn text_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<String, AutomergeError> {
        self.doc()
            .text_for(obj.as_ref(), self.scope_at(Some(&at.into()))?)
    }

    fn spans<O: AsRef<ExId>>(&self, obj: O) -> Result<Spans<'_>, AutomergeError> {
        self.doc().spans_for(obj.as_ref(), self.scope())
    }

    fn spans_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Spans<'_>, AutomergeError> {
        self.doc()
            .spans_for(obj.as_ref(), self.scope_at(Some(&at.into()))?)
    }

    fn get_cursor<O: AsRef<ExId>, I: Into<CursorPosition>>(
        &self,
        obj: O,
        position: I,
        at: Option<ViewPoint>,
    ) -> Result<Cursor, AutomergeError> {
        self.doc().get_cursor_for(
            obj.as_ref(),
            position.into(),
            self.scope_at(at.as_ref())?,
            MoveCursor::After,
        )
    }

    fn get_cursor_moving<O: AsRef<ExId>, I: Into<CursorPosition>>(
        &self,
        obj: O,
        position: I,
        at: Option<ViewPoint>,
        move_cursor: MoveCursor,
    ) -> Result<Cursor, AutomergeError> {
        self.doc().get_cursor_for(
            obj.as_ref(),
            position.into(),
            self.scope_at(at.as_ref())?,
            move_cursor,
        )
    }

    fn get_cursor_position<O: AsRef<ExId>>(
        &self,
        obj: O,
        address: &Cursor,
        at: Option<ViewPoint>,
    ) -> Result<usize, AutomergeError> {
        self.doc()
            .get_cursor_position_for(obj.as_ref(), address, self.scope_at(at.as_ref())?)
    }

    fn marks<O: AsRef<ExId>>(&self, obj: O) -> Result<Vec<Mark>, AutomergeError> {
        self.doc().marks_for(obj.as_ref(), self.scope())
    }

    fn marks_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Vec<Mark>, AutomergeError> {
        self.doc()
            .marks_for(obj.as_ref(), self.scope_at(Some(&at.into()))?)
    }

    fn hydrate<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: Option<ViewPoint>,
    ) -> Result<hydrate::Value, AutomergeError> {
        self.doc()
            .hydrate_obj_for(obj.as_ref(), self.scope_at(at.as_ref())?)
    }

    fn get_marks<O: AsRef<ExId>>(
        &self,
        obj: O,
        index: usize,
        at: Option<ViewPoint>,
    ) -> Result<MarkSet, AutomergeError> {
        self.doc()
            .get_marks_for(obj.as_ref(), index, self.scope_at(at.as_ref())?)
    }

    fn get<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
    ) -> Result<Option<(Value<'_>, ExId)>, AutomergeError> {
        self.doc().get_for(obj.as_ref(), prop.into(), self.scope())
    }

    fn get_at<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
        at: impl Into<ViewPoint>,
    ) -> Result<Option<(Value<'_>, ExId)>, AutomergeError> {
        self.doc()
            .get_for(obj.as_ref(), prop.into(), self.scope_at(Some(&at.into()))?)
    }

    fn get_all<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
    ) -> Result<Vec<(Value<'_>, ExId)>, AutomergeError> {
        self.doc()
            .get_all_for(obj.as_ref(), prop.into(), self.scope())
    }

    fn get_all_at<O: AsRef<ExId>, P: Into<Prop>>(
        &self,
        obj: O,
        prop: P,
        at: impl Into<ViewPoint>,
    ) -> Result<Vec<(Value<'_>, ExId)>, AutomergeError> {
        self.doc()
            .get_all_for(obj.as_ref(), prop.into(), self.scope_at(Some(&at.into()))?)
    }

    fn parents<O: AsRef<ExId>>(&self, obj: O) -> Result<Parents<'_>, AutomergeError> {
        self.doc().parents_for(obj.as_ref(), self.scope())
    }

    fn parents_at<O: AsRef<ExId>>(
        &self,
        obj: O,
        at: impl Into<ViewPoint>,
    ) -> Result<Parents<'_>, AutomergeError> {
        self.doc()
            .parents_for(obj.as_ref(), self.scope_at(Some(&at.into()))?)
    }

    fn get_missing_deps(&self, heads: &[ChangeId]) -> Result<Vec<ChangeHash>, AutomergeError> {
        self.doc().missing_deps_of(heads)
    }

    fn get_change_by_hash(&self, hash: &ChangeHash) -> Option<Change> {
        self.doc().change_with_hash(hash)
    }

    fn stats(&self) -> Stats {
        self.doc().current_stats()
    }

    fn text_encoding(&self) -> TextEncoding {
        self.doc().text_encoding()
    }
}

impl<T: Writer> Transactable for T {
    fn pending_ops(&self) -> usize {
        self.open_transaction().map_or(0, |tx| tx.pending_ops())
    }

    fn put<O: AsRef<ExId>, P: Into<Prop>, V: Into<ScalarValue>>(
        &mut self,
        obj: O,
        prop: P,
        value: V,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| tx.put(doc, obj.as_ref(), prop, value))
    }

    fn put_object<O: AsRef<ExId>, P: Into<Prop>>(
        &mut self,
        obj: O,
        prop: P,
        value: ObjType,
    ) -> Result<ExId, AutomergeError> {
        self.do_tx(|tx, doc| tx.put_object(doc, obj.as_ref(), prop, value))
    }

    fn insert<O: AsRef<ExId>, V: Into<ScalarValue>>(
        &mut self,
        obj: O,
        index: usize,
        value: V,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| tx.insert(doc, obj.as_ref(), index, value))
    }

    fn insert_object<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        index: usize,
        value: ObjType,
    ) -> Result<ExId, AutomergeError> {
        self.do_tx(|tx, doc| tx.insert_object(doc, obj.as_ref(), index, value))
    }

    fn increment<O: AsRef<ExId>, P: Into<Prop>>(
        &mut self,
        obj: O,
        prop: P,
        value: i64,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| tx.increment(doc, obj.as_ref(), prop, value))
    }

    fn delete<O: AsRef<ExId>, P: Into<Prop>>(
        &mut self,
        obj: O,
        prop: P,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| tx.delete(doc, obj.as_ref(), prop))
    }

    fn splice<O: AsRef<ExId>, V: Into<hydrate::Value>, I: IntoIterator<Item = V>>(
        &mut self,
        obj: O,
        pos: usize,
        del: isize,
        vals: I,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| tx.splice(doc, obj.as_ref(), pos, del, vals))?;
        Ok(())
    }

    fn splice_text<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        pos: usize,
        del: isize,
        text: &str,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| tx.splice_text(doc, obj.as_ref(), pos, del, text))?;
        Ok(())
    }

    fn mark<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        mark: Mark,
        expand: ExpandMark,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| tx.mark(doc, obj.as_ref(), mark, expand))
    }

    fn unmark<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        name: &str,
        start: usize,
        end: usize,
        expand: ExpandMark,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| tx.unmark(doc, obj.as_ref(), name, start, end, expand))
    }

    fn split_block<O>(&mut self, obj: O, index: usize) -> Result<ExId, AutomergeError>
    where
        O: AsRef<ExId>,
    {
        self.do_tx(|tx, doc| tx.split_block(doc, obj.as_ref(), index))
    }

    fn join_block<O>(&mut self, text: O, index: usize) -> Result<(), AutomergeError>
    where
        O: AsRef<ExId>,
    {
        self.do_tx(|tx, doc| tx.join_block(doc, text.as_ref(), index))
    }

    fn replace_block<O>(&mut self, text: O, index: usize) -> Result<ExId, AutomergeError>
    where
        O: AsRef<ExId>,
    {
        self.do_tx(|tx, doc| tx.replace_block(doc, text.as_ref(), index))
    }

    fn base_heads(&self) -> Vec<ChangeId> {
        match self.open_transaction() {
            Some(tx) => tx
                .get_deps()
                .iter()
                .map(|h| self.doc().name_of(h))
                .collect(),
            None => self.heads_for_new_transaction(),
        }
    }

    fn update_text<S: AsRef<str>>(
        &mut self,
        obj: &ExId,
        new_text: S,
    ) -> Result<(), AutomergeError> {
        self.do_tx(|tx, doc| myers_diff(doc, tx, obj, new_text))
    }

    fn update_spans<O: AsRef<ExId>, I: IntoIterator<Item = Span>>(
        &mut self,
        text: O,
        config: UpdateSpansConfig,
        new_text: I,
    ) -> Result<(), AutomergeError> {
        self.do_tx(move |tx, doc| myers_block_diff(doc, tx, text.as_ref(), new_text, &config))
    }

    fn update_object<O: AsRef<ExId>>(
        &mut self,
        obj: O,
        new_value: &hydrate::Value,
    ) -> Result<(), UpdateObjectError> {
        self.do_tx(move |tx, doc| tx.update_object(doc, obj.as_ref(), new_value))
    }

    fn batch_create_object<O: AsRef<ExId>, P: Into<Prop>>(
        &mut self,
        obj: O,
        prop: P,
        value: &hydrate::Value,
        insert: bool,
    ) -> Result<ExId, AutomergeError> {
        let prop = prop.into();
        self.do_tx(move |tx, doc| tx.batch_create_object(doc, obj.as_ref(), prop, value, insert))
    }

    fn init_root_from_hydrate(&mut self, value: &hydrate::Map) -> Result<(), AutomergeError> {
        self.do_tx(move |tx, doc| tx.batch_init_root_map(doc, value))?;
        Ok(())
    }
}
