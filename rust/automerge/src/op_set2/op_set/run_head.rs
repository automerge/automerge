use std::marker::PhantomData;

use crate::op_set2::ReadOpError;

/// A column's runs, consumable in part, so that columns whose runs end at
/// different rows can be walked together.
pub(crate) struct RunHead<'a, T: hexane::ColumnValueRef, S> {
    src: S,
    head: Option<hexane::Run<T::Get<'a>>>,
    name: &'static str,
    _value: PhantomData<&'a T>,
}

impl<'a, T, S> RunHead<'a, T, S>
where
    T: hexane::ColumnValueRef,
    T::Get<'a>: Copy,
    S: hexane::RunSrc<'a, T>,
{
    pub(crate) fn new(src: S, name: &'static str) -> Self {
        Self {
            src,
            head: None,
            name,
            _value: PhantomData,
        }
    }

    #[inline]
    pub(crate) fn peek(&mut self) -> Result<Option<hexane::Run<T::Get<'a>>>, ReadOpError> {
        if self.head.is_none() {
            self.head = self.src.try_next_run()?;
        }
        Ok(self.head)
    }

    /// [`Self::peek`], where running out is malformed input.
    #[inline]
    pub(crate) fn peek_some(&mut self) -> Result<hexane::Run<T::Get<'a>>, ReadOpError> {
        self.peek()?.ok_or(ReadOpError::MissingValue(self.name))
    }

    #[inline]
    pub(crate) fn consume(&mut self, n: usize) {
        let head = self.head.as_mut().expect("consume follows peek");
        debug_assert!(n <= head.count);
        head.count -= n;
        if head.count == 0 {
            self.head = None;
        }
    }

    pub(crate) fn skip(&mut self, mut n: usize) -> Result<(), ReadOpError> {
        while n > 0 {
            let take = self.peek_some()?.count.min(n);
            self.consume(take);
            n -= take;
        }
        Ok(())
    }
}
