## 1.0.0-alpha.7

### Breaking

* `ColumnEncoding` has a required `load_iter_exactly_n`, and `LoadIterApi`
  a required `finalize_counted` (`finalize` is now provided). Only custom
  encodings are affected.

### Added

* `load_exactly_n` on `Column`, `PrefixColumn`, `DeltaColumn` and `RawColumn`,
  and `load_iter_exactly_n` on `Column` and `PrefixColumn`, load the column of
  exactly `n` items at the front of a buffer and return the bytes it took,
  for columns written back to back with no lengths between them.
  `finalize_counted` on the load iterators returns the same count.

* `DeltaEncoder::append_run` and `DeltaEncoderState::append_run` append a
  whole `DeltaRun` in constant time, however long it is.
* `Column::save_to_and_remap` saves the column with each value mapped.
* `RawColumn::extend_range_to` appends a byte range of the column to a buffer.
* `RawColumnIter::try_take` and `try_skip`, which fail rather than panic when
  a read would run past the end of the column.
* `FindByRange::next_range` yields matching rows a run at a time.
* A `debug` feature: `debug_slabs()` and `debug_index()` on `Column`,
  `PrefixColumn` and `DeltaColumn`.

### Changed

* The slab index B-tree branches 32 ways instead of 64.
* Splices allocate less: an empty column allocates no B-tree, and
  `copy_ranges` into an empty column moves a small source in whole.
* `seek_to_value` on a sorted window of a delta column binary-searches the
  window's slabs when the column-wide descent misses.
* `DeltaDecoder` wraps its running sum, so malformed bytes give wrong values
  rather than an overflow panic. Check untrusted bytes with
  `DeltaDecoder::try_new`.

### Fixed

* The `log!` macro no longer needs `__log` in scope at the call site.
* A splice adding more than B³ slabs at once no longer leaves a root with more
  than B children.

## 1.0.0-alpha.6

### Breaking

* Columns of nested options, such as `Column<Option<Option<u64>>>`, no longer
  compile. A column has one null, so it cannot tell `None` from `Some(None)`.
* `UnsignedPrefix` has a required `checked_add` method.
* `DeltaEdit::finish` takes `self`, so the cursor can't be used after it.
  Edits made after `finish` used to land past the next value.
* Encoders' `with_max_segments` panics on a budget below two, as
  `Column::with_max_segments` does, instead of failing later in `into_column`.
* `Unshift::shift` requires the new `ItemPerValue` trait, for iterators that
  give one item per value: `Iter`, `PrefixIter` and `DeltaIter`. Shifting an
  `Unshift` over `Runs` or `DeltaRuns` gave wrong results and no longer
  compiles. An outside `Shiftable` that gives an item per value can implement
  `ItemPerValue`.

### Changed

* Edits and builds that would overflow a column now panic, in debug and release
  builds, rather than saving bytes that `load` rejects. This covers prefix sums
  that overflow their type, delta values spanning 2^63 or more, runs longer
  than `i64::MAX` or of 4 GiB, and encoders given `usize::MAX` values.

### Added

* `try_decoder`, `try_decoder_in` and `DeltaDecoder::try_new` check column
  bytes before decoding them, and return an error for malformed bytes. Use them
  for bytes from outside the program. `decoder`, `decoder_in` and
  `DeltaDecoder::new` trust their bytes, and may panic or never finish on
  malformed ones.

### Fixed

* `PrefixColumn::load_iter` loads with the column's own codec rather than
  always `Leb128`. Its iterator, `PrefixColumnLoadIter`, now takes the codec as
  a type parameter.
* `DeltaIter::shift` and `advance_to` move only forwards, as documented, rather
  than panicking on a target behind the iterator.
* Loading malformed data returns an error rather than panicking or building a
  column that doesn't match its bytes. This covers lengths and run counts that
  don't fit a `usize`, string runs of 4 GiB or more, delta values spanning
  2^63, prefix sums that overflow, and filled loads too long for one run.
  `load_iter` now stops at its first error.
* Searching delta and prefix columns near the ends of their types no longer
  overflows. This covers `seek_to_value`, `scan_to_range`, `find_by_value` and
  `find_by_range` on delta columns, and `get_total`, `advance_prefix` and
  prefix lookups on prefix columns.
* Iterators handle their edge cases: `nth` past the end stops there,
  `size_hint` counts only the items left, `seek_to_value` past the end doesn't
  panic, and a suspended iterator checks that its column hasn't changed
  (including by `remap`) before resuming. Reversed `iter_range`, excluded start
  bounds, and `Unshift::shift` over its lookahead also return the right items.
* `copy_ranges` handles delete-only splices and reversed or empty ranges.
  `DeltaEncoder::encode_to` writes in the encoder's codec. Appending after
  `BoolEncoderState::finish` keeps the earlier values.


## 1.0.0-alpha.5 - 12th August 2026

### Added

* Edit cursors: `edit` and `edit_at` return an `Edit` (or `DeltaEdit`) that can
  `seek`, `insert`, `insert_run`, `delete` and `replace` several values in one
  pass. Every write to a column now goes through this cursor.
* `copy_ranges` on every column type.
* `Bijou64` supports `i64` values.

### Fixed

* Bool columns could be corrupted by some edits.
* Loading rejects data it could not have written: wrapped bool lengths and
  counts, fill lengths that cannot be encoded, delta runs that overflow, and
  segment budgets below two.
* `Unshift::nth` returns item n rather than the item it holds.
  `Iter::advance_by` saturates rather than overflowing. `get_index_for_prefix`
  on an empty column returns the past-the-end index.


## 1.0.0-alpha.4 - 23rd July 2026

### Breaking

* Columns, iterators and encoders take a `Codec` type parameter, which
  defaults to `Leb128`. The `bijou64` feature adds the `Bijou64` codec.
* `load_with` takes `LoadOpts` in place of `TypedLoadOpts`.
* The minimum supported Rust version is 1.90.

### Added

* `load_iter` loads a column run by run, through `try_next_run` and `finalize`.
* `decoder` and `decoder_in` decode column bytes without building a column.
* `copy_ranges` builds a column from ranges of another.
* The `Shiftable` trait and `Unshift` adapter, and `scan_to_value`,
  `scan_to_range` and `scope_to_value` for searching by value.

### Fixed

* A delta column scan returned wrong results.
* Deleting from a raw column could leave an empty slab behind, so later reads
  panicked.
* `text()` is faster.


## 1.0.0-alpha.2 - 7th July 2026

### Breaking

* The 0.2-era cursor API (`ColumnData<C>`, `UIntCursor`, `DeltaCursor`,
  `BooleanCursor`, `Slab`/`SpanTree`, `Packable`, …) has been **removed**
* The v1 API is promoted to the crate root: `hexane::v1::Column` is now
  `hexane::Column`, and the `v1` module is gone
* `PrefixColumn`/`PrefixIter` yield `PrefixedValue` (`.value`, `.prefix()`,
  `.total()`) instead of `(prefix, value)` tuples; `PrefixSeek` is now
  `{ pos, delta, pv }`
* Removed `PrefixColumn::{seek, get_delta, get_value, value_iter}`
  (use `delta`, `values().get()`, `values().iter()`);
  `prefix_delta` is renamed `sum_range`
* `DeltaColumn::save_to_unless` takes `T` and compares realized values
* `Column::with_max_segments` (and `load`) reject budgets below 2

### Added

* `remove_n(index, n)` on all column types
* `DeltaValue::try_to_i64`; out-of-domain `find_by_value` targets return
  an empty iterator instead of panicking
* Golden wire-format tests freezing the (v0-compatible) byte format
* B-tree deletion underflow handling (empty-node removal, root collapse,
  leaf sibling merging) with a structural invariant checker in the fuzzers

### Fixed

* Silent B-tree corruption on deletes exactly covering an internal node's
  span, and O(N) full rebuilds on whole-leaf deletes (quadratic under
  sequential deletion)
* `BoolEncoder::into_slab` tail metadata for runs longer than 127
* Delta columns: load-time validation of realized values for
  `u64`/`usize`/`i32` (including running-sum overflow from hostile input),
  and a documented 2^63 value-domain contract
* Major performance work: memcpy-based slab splice, O(log S) `slab_start`,
  index descents without root-aggregate merges, and direct
  encoder-to-column slab handoff (`remap` 15-20% faster, seeks ~2x)


## 0.2.1 - 25th March 2026

### Added

* Adding the `slow_path_assertions` feature so that slow path assertions can
  be disabled by default


## 0.2.0 - 6th March 2026

### Added

* Lots of documentation
* `ColumnCursor::encode_unless_empty` which replaces the use of the `force`
  parameter of `ColumnCursor::encode`
* `ColGroupIter::shift_acc`
* Re-export `HasMinMax` and `RunIter`

### Fixed

* `ColumnCursor::splice` correctly handles deletions around slab boundaries


### Breaking

* `ColumnCursor::encode` no longer takes a boolean `force` parameter and the
  generic bounds are now
  `<M: MaybePackable<'a, Self::Item>, I: IntoIterator<Item = M>>` (more or less
  a generalization of the previous bounds)
* Removed `Encoder::finish`, use `into_column_data` or `save_to`
* `ColGroupIter::nth` now advances by item count rather than accumulator count,
  use `ColGroupIter::shift_acc` to advance by accumulator count
* `ColumnCursor::encode_unless_empty` is a new required method on
  `ColumnCursor`
