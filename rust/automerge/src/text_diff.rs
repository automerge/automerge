use std::borrow::Cow;
use std::cmp::Ordering;

use unicode_segmentation::UnicodeSegmentation;

use crate::automerge::Automerge;
use crate::iter::tools::Shiftable;
use crate::iter::Span;
use crate::marks::{Mark, MarkAccumulator};
use crate::op_set2::op_set::ActionValueIter;
use crate::op_set2::types::{Action, ScalarValue as OpScalarValue};
use crate::{
    automerge::view::ReadAt, patches::Events, transaction::TransactionInner, ObjId as ExId,
    ReadDoc, TextEncoding,
};
mod myers;
mod replace;
mod utils;

pub(crate) fn myers_diff<'a, S: AsRef<str>>(
    doc: &'a mut Automerge,
    tx: &'a mut TransactionInner,
    patch_log: &mut Events<'_>,
    text_obj: &ExId,
    new: S,
) -> Result<(), crate::AutomergeError> {
    let old = doc.text_for(text_obj, tx.read_at(doc))?;
    let new = new.as_ref();
    if old == new {
        return Ok(());
    }
    let text_encoding = doc.text_encoding();
    let (prefix_bytes, old_mid, new_mid) = trim_common_grapheme_affixes(&old, new);
    let idx = text_encoding.width(&old[..prefix_bytes]);
    let old_graphemes = old_mid.graphemes(true).collect::<Vec<&str>>();
    let new_graphemes = new_mid.graphemes(true).collect::<Vec<&str>>();
    let mut hook = TxHook {
        tx,
        doc,
        patch_log,
        obj: text_obj,
        idx,
        old: &old_graphemes,
        new: &new_graphemes,
        text_encoding,
    };
    myers::diff(
        &mut hook,
        &old_graphemes,
        0..old_graphemes.len(),
        &new_graphemes,
        0..new_graphemes.len(),
    )
}

struct TxHook<'a, 'e> {
    doc: &'a mut Automerge,
    tx: &'a mut TransactionInner,
    patch_log: &'a mut Events<'e>,
    old: &'a [&'a str],
    new: &'a [&'a str],
    obj: &'a ExId,
    idx: usize,
    text_encoding: TextEncoding,
}

impl myers::DiffHook for TxHook<'_, '_> {
    type Error = crate::AutomergeError;

    fn equal(
        &mut self,
        old_index: usize,
        _new_index: usize,
        len: usize,
    ) -> Result<(), Self::Error> {
        self.idx += self.old[old_index..old_index + len]
            .iter()
            .map(|c| self.text_encoding.width(c))
            .sum::<usize>();
        Ok(())
    }

    fn replace(
        &mut self,
        old_index: usize,
        old_len: usize,
        new_index: usize,
        new_len: usize,
    ) -> Result<(), Self::Error> {
        let new_chars = self.new[new_index..new_index + new_len].concat();
        let deleted = self.old[old_index..old_index + old_len]
            .iter()
            .map(|s| self.text_encoding.width(s))
            .sum::<usize>();
        self.tx.splice_text(
            self.doc,
            self.patch_log,
            self.obj,
            self.idx,
            deleted as isize,
            &new_chars,
        )?;
        self.idx += self.text_encoding.width(&new_chars);
        Ok(())
    }

    fn finish(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }

    fn delete(
        &mut self,
        old_index: usize,
        old_len: usize,
        _new_index: usize,
    ) -> Result<(), Self::Error> {
        let deleted_len: usize = self.old[old_index..old_index + old_len]
            .iter()
            .map(|s| self.text_encoding.width(s))
            .sum();
        self.tx.splice_text(
            self.doc,
            self.patch_log,
            self.obj,
            self.idx,
            deleted_len as isize,
            "",
        )?;
        Ok(())
    }

    fn insert(
        &mut self,
        _old_index: usize,
        new_index: usize,
        new_len: usize,
    ) -> Result<(), Self::Error> {
        let new_chars = self.new[new_index..new_index + new_len].concat();
        self.tx
            .splice_text(self.doc, self.patch_log, self.obj, self.idx, 0, &new_chars)?;
        self.idx += self.text_encoding.width(&new_chars);
        Ok(())
    }
}

pub(crate) fn myers_block_diff<'a, I: IntoIterator<Item = Span>>(
    doc: &'a mut Automerge,
    tx: &'a mut TransactionInner,
    patch_log: &mut Events<'_>,
    text_obj: &crate::ObjId,
    new: I,
    config: &crate::marks::UpdateSpansConfig,
) -> Result<(), crate::AutomergeError> {
    let text_obj_meta = doc.exid_to_obj(text_obj)?;
    let old_segments = read_old_segments(doc, &text_obj_meta.id, doc.read_current());
    let new_spans: Vec<Span> = new.into_iter().collect();
    let new_segments = normalize_new_spans(&new_spans);

    // Trim matching leading and trailing segments at block boundaries before
    // running grapheme segmentation and Myers' diff. Adjacent text runs are
    // already coalesced on both sides, so segment boundaries always lie at
    // block markers or document ends and cannot split a grapheme cluster.
    let encoding = doc.text_encoding();
    let mut prefix = 0;
    let mut start_idx = 0;
    while prefix < old_segments.len()
        && prefix < new_segments.len()
        && segments_eq(&old_segments[prefix], &new_segments[prefix])
    {
        start_idx += match &old_segments[prefix] {
            OldSegment::Text(t) => encoding.width(t),
            OldSegment::Block(_) => 1,
        };
        prefix += 1;
    }

    if prefix < old_segments.len() || prefix < new_segments.len() {
        let mut old_end = old_segments.len();
        let mut new_end = new_segments.len();
        while old_end > prefix
            && new_end > prefix
            && segments_eq(&old_segments[old_end - 1], &new_segments[new_end - 1])
        {
            old_end -= 1;
            new_end -= 1;
        }

        let old_slice = &old_segments[prefix..old_end];
        let new_slice = &new_segments[prefix..new_end];

        // When only a single text segment differs on both sides (all-text docs
        // or single-paragraph edits), trim common prefix/suffix at guaranteed
        // grapheme boundaries before running Unicode grapheme segmentation.
        if let ([OldSegment::Text(old_str)], [NewSegment::Text(new_str)]) = (old_slice, new_slice) {
            let (prefix_bytes, old_mid, new_mid) =
                trim_common_grapheme_affixes(old_str, new_str.as_ref());
            start_idx += encoding.width(&old_str[..prefix_bytes]);
            if old_mid.is_empty() {
                if !new_mid.is_empty() {
                    tx.splice_text(doc, patch_log, text_obj, start_idx, 0, new_mid)?;
                }
            } else {
                let old: Vec<BlockOrGrapheme<'_>> = old_mid
                    .graphemes(true)
                    .map(BlockOrGrapheme::Grapheme)
                    .collect();
                let new: Vec<BlockOrGrapheme<'_>> = new_mid
                    .graphemes(true)
                    .map(BlockOrGrapheme::Grapheme)
                    .collect();
                let mut hook = replace::Replace::new(BlockDiffHook {
                    tx,
                    doc,
                    patch_log,
                    obj: text_obj,
                    idx: start_idx,
                    old: &old,
                    new: &new,
                });
                myers::diff(&mut hook, &old, 0..old.len(), &new, 0..new.len())?;
            }
        } else {
            let old = old_segments_as_graphemes(old_slice);
            let new = new_segments_as_graphemes(new_slice);

            // First pass: Update text and block structure
            let mut hook = replace::Replace::new(BlockDiffHook {
                tx,
                doc,
                patch_log,
                obj: text_obj,
                idx: start_idx,
                old: &old,
                new: &new,
            });
            myers::diff(&mut hook, &old, 0..old.len(), &new, 0..new.len())?;
        }
    }

    // Second pass: Apply marks
    apply_marks_diff(doc, tx, patch_log, text_obj, &new_spans, config)
}

fn apply_marks_diff(
    doc: &mut Automerge,
    tx: &mut TransactionInner,
    patch_log: &mut Events<'_>,
    text_obj: &crate::ObjId,
    new_spans: &[Span],
    config: &crate::marks::UpdateSpansConfig,
) -> Result<(), crate::AutomergeError> {
    // Collect all marks that should exist after the update using MarkAccumulator
    // so adjacent text spans sharing the same mark and value coalesce into one
    // range, matching the canonical form `marks_for` produces.
    let mut acc = MarkAccumulator::default();
    let mut idx = 0;
    let encoding = doc.text_encoding();
    for span in new_spans {
        match span {
            Span::Block(_) => {
                idx += 1; // Blocks take up one position
            }
            Span::Text { text, marks } => {
                let text_width = encoding.width(text);
                if let Some(mark_set) = marks {
                    acc.add(idx, text_width, mark_set);
                }
                idx += text_width;
            }
        }
    }
    let new_marks: Vec<Mark> = acc.into_iter().collect();

    // Read the current marks once. Both `current_marks` and `new_marks` come
    // from `MarkAccumulator`, so both are sorted by `(name, start, end)` and
    // can be diffed in a single linear merge without auxiliary hash maps.
    let current_marks = doc.marks_for(text_obj, doc.read_current())?;
    debug_assert!(current_marks
        .windows(2)
        .all(|w| (&w[0].name, w[0].start, w[0].end) <= (&w[1].name, w[1].start, w[1].end)));
    debug_assert!(new_marks
        .windows(2)
        .all(|w| (&w[0].name, w[0].start, w[0].end) <= (&w[1].name, w[1].start, w[1].end)));

    let mut marks_to_remove = Vec::new();
    let mut marks_to_add = Vec::new();
    let mut cur_iter = current_marks.into_iter().peekable();
    let mut new_iter = new_marks.into_iter().peekable();

    while let (Some(cur), Some(new)) = (cur_iter.peek(), new_iter.peek()) {
        match (&cur.name, cur.start, cur.end).cmp(&(&new.name, new.start, new.end)) {
            Ordering::Less => marks_to_remove.push(cur_iter.next().unwrap()),
            Ordering::Greater => marks_to_add.push(new_iter.next().unwrap()),
            Ordering::Equal => {
                let cur = cur_iter.next().unwrap();
                let new = new_iter.next().unwrap();
                if cur.value != new.value {
                    marks_to_remove.push(cur);
                    marks_to_add.push(new);
                }
            }
        }
    }
    marks_to_remove.extend(cur_iter);
    marks_to_add.extend(new_iter);

    // Remove marks that are no longer needed
    for mark in marks_to_remove {
        let expand = config
            .per_mark_expands
            .get(mark.name.as_str())
            .copied()
            .unwrap_or(config.default_expand);

        tx.unmark(
            doc, patch_log, text_obj, &mark.name, mark.start, mark.end, expand,
        )?;
    }

    // Add new marks that aren't already present. Resolved marks of one name
    // never overlap, so removing a mark above can't change a kept one.
    for mark in marks_to_add {
        let expand = config
            .per_mark_expands
            .get(mark.name.as_str())
            .copied()
            .unwrap_or(config.default_expand);

        tx.mark(doc, patch_log, text_obj, mark, expand)?;
    }

    Ok(())
}

struct BlockDiffHook<'a, 'b, 'e> {
    doc: &'a mut Automerge,
    tx: &'a mut TransactionInner,
    patch_log: &'a mut Events<'e>,
    old: &'b [BlockOrGrapheme<'b>],
    new: &'b [BlockOrGrapheme<'b>],
    obj: &'a ExId,
    idx: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum BlockOrGrapheme<'a> {
    Block(&'a crate::hydrate::Map),
    Grapheme(&'a str),
}

impl BlockOrGrapheme<'_> {
    fn width(&self, encoding: TextEncoding) -> usize {
        match self {
            BlockOrGrapheme::Block(_) => 1,
            BlockOrGrapheme::Grapheme(g) => encoding.width(g),
        }
    }
}

impl myers::DiffHook for BlockDiffHook<'_, '_, '_> {
    type Error = crate::AutomergeError;

    fn equal(
        &mut self,
        old_index: usize,
        _new_index: usize,
        len: usize,
    ) -> Result<(), Self::Error> {
        for i in 0..len {
            self.idx += self.old[old_index + i].width(self.doc.text_encoding());
        }
        Ok(())
    }

    fn delete(
        &mut self,
        old_index: usize,
        old_len: usize,
        _new_index: usize,
    ) -> Result<(), Self::Error> {
        for i in old_index..old_index + old_len {
            match &self.old[i] {
                BlockOrGrapheme::Block(_) => {
                    self.tx
                        .join_block(self.doc, self.patch_log, self.obj, self.idx)?;
                }
                BlockOrGrapheme::Grapheme(_) => {
                    self.tx
                        .delete(self.doc, self.patch_log, self.obj, self.idx)?;
                }
            }
        }
        Ok(())
    }

    fn insert(
        &mut self,
        _old_index: usize,
        new_index: usize,
        new_len: usize,
    ) -> Result<(), Self::Error> {
        //accumulate runs of text and insert them. Insert blocks immediately
        let mut run = String::new();
        for i in new_index..new_index + new_len {
            match &self.new[i] {
                BlockOrGrapheme::Block(b) => {
                    if !run.is_empty() {
                        self.tx.splice_text(
                            self.doc,
                            self.patch_log,
                            self.obj,
                            self.idx,
                            0,
                            &run,
                        )?;
                        self.idx += self.doc.text_encoding().width(&run);
                        run.clear();
                    }
                    split_block(self.doc, self.tx, self.patch_log, self.obj, self.idx, b)?;
                    self.idx += 1;
                }
                BlockOrGrapheme::Grapheme(g) => {
                    run.push_str(g);
                }
            }
        }
        if !run.is_empty() {
            self.tx
                .splice_text(self.doc, self.patch_log, self.obj, self.idx, 0, &run)?;
            self.idx += self.doc.text_encoding().width(&run);
        }
        Ok(())
    }

    fn replace(
        &mut self,
        old_index: usize,
        old_len: usize,
        new_index: usize,
        new_len: usize,
    ) -> Result<(), Self::Error> {
        // iterate through the old and new indices, if we're replacing a block with a block, update
        // the block. Otherwise, delete the old and insert the new
        let mut old_idx = old_index;
        let mut new_idx = new_index;
        while old_idx < old_index + old_len || new_idx < new_index + new_len {
            let old = if old_idx < old_index + old_len {
                self.old.get(old_idx)
            } else {
                None
            };
            let new = if new_idx < new_index + new_len {
                self.new.get(new_idx)
            } else {
                None
            };
            match (old, new) {
                (None, None) => {}
                (None, Some(val)) => match val {
                    BlockOrGrapheme::Block(b) => {
                        split_block(self.doc, self.tx, self.patch_log, self.obj, self.idx, b)?;
                        self.idx += 1;
                        new_idx += 1;
                    }
                    BlockOrGrapheme::Grapheme(g) => {
                        self.tx
                            .splice_text(self.doc, self.patch_log, self.obj, self.idx, 0, g)?;
                        self.idx += self.doc.text_encoding().width(g);
                        new_idx += 1;
                    }
                },
                (Some(val), None) => match val {
                    BlockOrGrapheme::Block(_) => {
                        self.tx
                            .join_block(self.doc, self.patch_log, self.obj, self.idx)?;
                        old_idx += 1;
                    }
                    BlockOrGrapheme::Grapheme(_) => {
                        self.tx
                            .delete(self.doc, self.patch_log, self.obj, self.idx)?;
                        old_idx += 1;
                    }
                },
                (Some(old), Some(new)) => match (old, new) {
                    (BlockOrGrapheme::Block(b1), BlockOrGrapheme::Block(b2)) => {
                        if b1 != b2 {
                            update_block(self.doc, self.tx, self.patch_log, self.obj, self.idx, b2)?
                        }
                        self.idx += 1;
                        old_idx += 1;
                        new_idx += 1;
                    }
                    (BlockOrGrapheme::Grapheme(_g1), BlockOrGrapheme::Grapheme(g2)) => {
                        self.tx
                            .delete(self.doc, self.patch_log, self.obj, self.idx)?;
                        self.tx
                            .splice_text(self.doc, self.patch_log, self.obj, self.idx, 0, g2)?;
                        self.idx += self.doc.text_encoding().width(g2);
                        old_idx += 1;
                        new_idx += 1;
                    }
                    (BlockOrGrapheme::Block(_), BlockOrGrapheme::Grapheme(g2)) => {
                        self.tx
                            .join_block(self.doc, self.patch_log, self.obj, self.idx)?;
                        self.tx
                            .splice_text(self.doc, self.patch_log, self.obj, self.idx, 0, g2)?;
                        self.idx += self.doc.text_encoding().width(g2);
                        old_idx += 1;
                        new_idx += 1;
                    }
                    (BlockOrGrapheme::Grapheme(_g1), BlockOrGrapheme::Block(b2)) => {
                        self.tx
                            .delete(self.doc, self.patch_log, self.obj, self.idx)?;
                        split_block(self.doc, self.tx, self.patch_log, self.obj, self.idx, b2)?;
                        self.idx += 1;
                        old_idx += 1;
                        new_idx += 1;
                    }
                },
            }
        }

        Ok(())
    }

    fn finish(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// Returns `(prefix_bytes, old_mid, new_mid)` where `old[..prefix_bytes] == new[..prefix_bytes]`
/// and both the prefix cut and suffix cut are guaranteed UAX #29 extended grapheme cluster
/// boundaries in both strings: two adjacent ASCII bytes always have a boundary between them
/// except `\r\n`.
fn trim_common_grapheme_affixes<'a, 'b>(old: &'a str, new: &'b str) -> (usize, &'a str, &'b str) {
    let ob = old.as_bytes();
    let nb = new.as_bytes();

    let mut prefix = ob.iter().zip(nb.iter()).take_while(|(a, b)| a == b).count();

    while prefix > 0 {
        let prev = ob[prefix - 1];
        let next_old = ob.get(prefix).copied();
        let next_new = nb.get(prefix).copied();
        let ok_old = next_old.is_none_or(|b| b < 0x80 && !(prev == b'\r' && b == b'\n'));
        let ok_new = next_new.is_none_or(|b| b < 0x80 && !(prev == b'\r' && b == b'\n'));
        if prev < 0x80 && ok_old && ok_new {
            break;
        }
        prefix -= 1;
    }

    let ob_rem = &ob[prefix..];
    let nb_rem = &nb[prefix..];

    let mut suffix = ob_rem
        .iter()
        .rev()
        .zip(nb_rem.iter().rev())
        .take_while(|(a, b)| a == b)
        .count();

    while suffix > 0 {
        let o_cut = ob.len() - suffix;
        let n_cut = nb.len() - suffix;
        let first = ob[o_cut];
        let prev_old = o_cut.checked_sub(1).map(|i| ob[i]);
        let prev_new = n_cut.checked_sub(1).map(|i| nb[i]);
        let ok_old = prev_old.is_none_or(|b| b < 0x80 && !(b == b'\r' && first == b'\n'));
        let ok_new = prev_new.is_none_or(|b| b < 0x80 && !(b == b'\r' && first == b'\n'));
        if first < 0x80 && ok_old && ok_new {
            break;
        }
        suffix -= 1;
    }

    (
        prefix,
        &old[prefix..old.len() - suffix],
        &new[prefix..new.len() - suffix],
    )
}

enum OldSegment {
    Text(String),
    Block(crate::hydrate::Map),
}

enum NewSegment<'a> {
    Text(Cow<'a, str>),
    Block(&'a crate::hydrate::Map),
}

fn segments_eq(old: &OldSegment, new: &NewSegment<'_>) -> bool {
    match (old, new) {
        (OldSegment::Text(a), NewSegment::Text(b)) => a.as_str() == b.as_ref(),
        (OldSegment::Block(a), NewSegment::Block(b)) => a == *b,
        _ => false,
    }
}

fn read_old_segments(
    doc: &Automerge,
    text: &crate::types::ObjId,
    read: ReadAt<'_>,
) -> Vec<OldSegment> {
    const PLACEHOLDER: &str = "\u{fffc}";

    let op_set = doc.ops();
    let range = op_set.scope_to_obj(text);
    let end = range.end;
    let mut id_iter = op_set.id_iter_range(&range);
    let mut segments = Vec::new();
    let mut text_buf = String::new();

    let mut process = |action: Action, value: OpScalarValue<'_>, pos: usize| match (action, value) {
        (Action::Set, OpScalarValue::Str(s)) => text_buf.push_str(&s),
        (Action::MakeMap, _) => {
            if !text_buf.is_empty() {
                segments.push(OldSegment::Text(std::mem::take(&mut text_buf)));
            }
            let Some(id) = id_iter.shift_next(pos..end) else {
                return;
            };
            let crate::hydrate::Value::Map(map) = doc.hydrate_map(&id.into(), &read) else {
                tracing::warn!("unexpected non map object in text");
                segments.push(OldSegment::Block(crate::hydrate::Map::new()));
                return;
            };
            segments.push(OldSegment::Block(map));
        }
        (Action::Mark, _) | (Action::Delete, _) | (Action::Increment, _) => {}
        _ => text_buf.push_str(PLACEHOLDER),
    };

    if read.historical().is_none() && op_set.all_of_range_is_top(&range) {
        let iter = ActionValueIter::new(
            op_set.action_iter_range(&range),
            op_set.value_iter_range(&range),
        );
        for (action, value, pos) in iter {
            process(action, value, pos);
        }
    } else {
        for (action, value, pos) in op_set.action_value_top_iter(range, read.historical().cloned())
        {
            process(action, value, pos);
        }
    }

    if !text_buf.is_empty() {
        segments.push(OldSegment::Text(text_buf));
    }
    segments
}

fn normalize_new_spans(spans: &[Span]) -> Vec<NewSegment<'_>> {
    let mut segments: Vec<NewSegment<'_>> = Vec::new();
    for span in spans {
        match span {
            Span::Block(b) => segments.push(NewSegment::Block(b)),
            Span::Text { text, .. } if !text.is_empty() => {
                if let Some(NewSegment::Text(prev)) = segments.last_mut() {
                    prev.to_mut().push_str(text);
                } else {
                    segments.push(NewSegment::Text(Cow::Borrowed(text)));
                }
            }
            Span::Text { .. } => {}
        }
    }
    segments
}

fn old_segments_as_graphemes(segments: &[OldSegment]) -> Vec<BlockOrGrapheme<'_>> {
    let cap = segments
        .iter()
        .map(|s| match s {
            OldSegment::Text(t) => t.len(),
            OldSegment::Block(_) => 1,
        })
        .sum();
    let mut result = Vec::with_capacity(cap);
    for seg in segments {
        match seg {
            OldSegment::Block(b) => result.push(BlockOrGrapheme::Block(b)),
            OldSegment::Text(t) => {
                for g in t.graphemes(true) {
                    result.push(BlockOrGrapheme::Grapheme(g));
                }
            }
        }
    }
    result
}

fn new_segments_as_graphemes<'a>(segments: &'a [NewSegment<'a>]) -> Vec<BlockOrGrapheme<'a>> {
    let cap = segments
        .iter()
        .map(|s| match s {
            NewSegment::Text(t) => t.len(),
            NewSegment::Block(_) => 1,
        })
        .sum();
    let mut result = Vec::with_capacity(cap);
    for seg in segments {
        match seg {
            NewSegment::Block(b) => result.push(BlockOrGrapheme::Block(b)),
            NewSegment::Text(t) => {
                for g in t.graphemes(true) {
                    result.push(BlockOrGrapheme::Grapheme(g));
                }
            }
        }
    }
    result
}

fn split_block(
    doc: &mut Automerge,
    tx: &mut TransactionInner,
    patch_log: &mut Events<'_>,
    obj: &crate::ObjId,
    index: usize,
    block: &crate::hydrate::Map,
) -> Result<(), crate::error::AutomergeError> {
    let new_block = tx.split_block(doc, patch_log, obj, index)?;
    tx.update_map(doc, patch_log, &new_block, block)
}

fn update_block(
    doc: &mut Automerge,
    tx: &mut TransactionInner,
    patch_log: &mut Events<'_>,
    obj: &crate::ObjId,
    index: usize,
    new_block: &crate::hydrate::Map,
) -> Result<(), crate::error::AutomergeError> {
    let Some((crate::Value::Object(crate::ObjType::Map), block_id)) = doc.get(obj, index)? else {
        return Err(crate::error::AutomergeError::InvalidIndex(index));
    };

    tx.update_map(doc, patch_log, &block_id, new_block)
}

#[cfg(test)]
mod tests {
    use super::trim_common_grapheme_affixes;
    use unicode_segmentation::UnicodeSegmentation;

    fn assert_preserves_graphemes(old: &str, new: &str) {
        let (prefix_bytes, old_mid, new_mid) = trim_common_grapheme_affixes(old, new);
        let old_suffix_start = prefix_bytes + old_mid.len();
        let new_suffix_start = prefix_bytes + new_mid.len();
        assert_eq!(&old[..prefix_bytes], &new[..prefix_bytes]);
        assert_eq!(&old[old_suffix_start..], &new[new_suffix_start..]);

        // Reassembling graphemes from the three pieces must match segmenting the whole string.
        let rebuilt_old: Vec<&str> = old[..prefix_bytes]
            .graphemes(true)
            .chain(old_mid.graphemes(true))
            .chain(old[old_suffix_start..].graphemes(true))
            .collect();
        let rebuilt_new: Vec<&str> = new[..prefix_bytes]
            .graphemes(true)
            .chain(new_mid.graphemes(true))
            .chain(new[new_suffix_start..].graphemes(true))
            .collect();
        assert_eq!(rebuilt_old, old.graphemes(true).collect::<Vec<_>>());
        assert_eq!(rebuilt_new, new.graphemes(true).collect::<Vec<_>>());
    }

    #[test]
    fn trim_common_grapheme_affixes_respects_unicode_and_crlf() {
        let cases = [
            ("", ""),
            ("abc", "abc"),
            ("hello ", "hello world"),
            (" world", "hello world"),
            ("abc def ghi", "abc XYZ ghi"),
            ("\r\n", "\rx\n"),
            ("a\r", "a\r\n"),
            ("a\r\n", "a\n"),
            ("a\r\nb", "a\r\ncb"),
            ("hello e\u{0301}x", "hello e\u{0301}y"),
            ("e\u{0301}", "e"),
            ("a👨‍👩‍👧‍👦b", "a👨‍👩‍👧b"),
            ("prefix 👨‍👩‍👧‍👦 suffix", "prefix 👩 suffix"),
            ("café latte", "café mocha"),
        ];
        for (old, new) in cases {
            assert_preserves_graphemes(old, new);
            assert_preserves_graphemes(new, old);
        }
    }
}
