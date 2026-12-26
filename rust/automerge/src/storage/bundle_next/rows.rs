use std::borrow::Cow;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::op_set2::op::Op;
use crate::op_set2::types::{Action, KeyRef};
use crate::types::{ObjId, ObjType, OpId};

use super::ParseError;

/// Checks, a row at a time, that the ops of a bundle that depends on nothing
/// are as a document would hold them. Hashes cover what changes say, but not
/// the order of these rows.
pub(super) struct RowCheck<'a> {
    objects: FxHashMap<ObjId, ObjType>,
    obj: ObjId,
    obj_type: ObjType,
    key: KeyRef<'a>,
    id: OpId,
    /// the last element, on top of those it was inserted after
    elements: Vec<OpId>,
    mark_begins: FxHashSet<(ObjId, OpId)>,
    mark_ends: Vec<(ObjId, OpId)>,
}

impl<'a> RowCheck<'a> {
    pub(super) fn new() -> Self {
        RowCheck {
            objects: FxHashMap::default(),
            obj: ObjId::root(),
            obj_type: ObjType::Map,
            key: KeyRef::Map(Cow::Borrowed("")),
            id: OpId::default(),
            elements: Vec::new(),
            mark_begins: FxHashSet::default(),
            mark_ends: Vec::new(),
        }
    }

    pub(super) fn check(&mut self, op: &Op<'a>) -> Result<(), ParseError> {
        let same_obj = op.obj == self.obj;
        if !same_obj {
            if op.obj < self.obj {
                return Err(ParseError::Invalid("objects are out of order"));
            }
            self.obj = op.obj;
            self.obj_type = *self
                .objects
                .get(&op.obj)
                .ok_or(ParseError::Invalid("an op in an object nothing makes"))?;
            self.elements.clear();
        }
        if !self.is_next(op, same_obj)? {
            return Err(ParseError::Invalid("ops are out of order"));
        }
        self.key = op.key.clone();
        self.id = op.id;

        let mut last_succ = op.id;
        for succ in op.succ() {
            if succ.counter() <= op.id.counter() || succ < last_succ {
                return Err(ParseError::Invalid("successors are out of order"));
            }
            last_succ = succ;
        }
        if let Ok(obj_type) = ObjType::try_from(op.action) {
            self.objects.insert(ObjId(op.id), obj_type);
        }
        match op.action {
            Action::Mark if !op.insert || self.obj_type != ObjType::Text => {
                return Err(ParseError::Invalid("a mark that is not in text"));
            }
            Action::Mark if op.mark_name.is_some() => {
                self.mark_begins.insert((op.obj, op.id));
            }
            Action::Mark => self.mark_ends.push((op.obj, op.id)),
            _ if op.mark_name.is_some() => {
                return Err(ParseError::Invalid("a mark's name on another op"));
            }
            Action::Increment if op.insert => {
                return Err(ParseError::Invalid("an insert that creates no element"));
            }
            Action::Delete => {
                return Err(ParseError::Invalid("a delete with a row"));
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<(), ParseError> {
        let begins = self.mark_begins;
        let began = |(obj, end): &(ObjId, OpId)| begins.contains(&(*obj, end.prev()));
        match self.mark_ends.iter().all(began) {
            true => Ok(()),
            false => Err(ParseError::Invalid("a mark ends without beginning")),
        }
    }

    fn is_next(&mut self, op: &Op<'a>, same_obj: bool) -> Result<bool, ParseError> {
        const PRECEDES: ParseError = ParseError::Invalid("an op that precedes its target");
        if op.obj.0.counter() >= op.id.counter() {
            return Err(PRECEDES);
        }
        let elem = match &op.key {
            KeyRef::Map(key) if !self.obj_type.is_sequence() && !op.insert => {
                return Ok(match &self.key {
                    KeyRef::Map(last) if same_obj => key > last || (key == last && op.id > self.id),
                    _ => true,
                });
            }
            KeyRef::Seq(elem) if self.obj_type.is_sequence() => elem,
            _ => return Err(ParseError::Invalid("the wrong kind of key")),
        };
        if elem.0.counter() >= op.id.counter() {
            return Err(PRECEDES);
        }
        if !op.insert {
            return Ok(self.elements.last() == Some(&elem.0) && op.id > self.id);
        }
        let mut sibling = None;
        while self.elements.last().is_some_and(|last| *last != elem.0) {
            sibling = self.elements.pop();
        }
        let is_anchored = elem.is_head() || !self.elements.is_empty();
        self.elements.push(op.id);
        Ok(is_anchored && sibling.is_none_or(|sibling| sibling > op.id))
    }
}
