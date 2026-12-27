# Splitting `hashless` into stages

The work on `hashless` is split into 13 stages, each its own PR. Each builds on the one before and passes the full test suite by itself, and none makes the benchmark suite slower overall.

- **The root API stays as it is**, apart from the breaking changes listed under stage 2. The main thing users should notice is speed.
- **New features are reached through `next::`**, or `auditMode: false` in JavaScript.
- **Merge in order.** CI only runs on PRs into `main`, so open each PR against `main` once the one before it has landed.

| Stage | Branch | What it does | Lines | Time vs `main` | wasm |
|---|---|---|---|---|---|
| [0](#stage-0-small-fixes) | `hashless-merge-0` | Small fixes | +954 −102 | 0.99 | 4.44 MB |
| [1](#stage-1-hexane-100-alpha7) | `hashless-merge-1` | Hexane 1.0.0-alpha.7 | +1534 −155 | 0.97 | 4.53 MB |
| [2](#stage-2-incremental-diffs-from-dirty-registers-patchlog-removed) | `hashless-merge-2` | Incremental diffs from dirty registers; `PatchLog` removed | +4180 −6974 | 0.91 | 4.45 MB |
| [3](#stage-3-apply-changes-through-the-manifold) | `hashless-merge-3` | Apply changes through the manifold | +6190 −1620 | 0.71 | 4.74 MB |
| [4](#stage-4-type-5-bundles) | `hashless-merge-4` | Type-5 bundles | +2568 −73 | 0.72 | 4.96 MB |
| [5](#stage-5-load-whole-bundles-from-their-columns) | `hashless-merge-5` | Load whole bundles from their columns | +1526 −605 | 0.70 | 4.99 MB |
| [6](#stage-6-a-flatter-change-graph) | `hashless-merge-6` | A flatter change graph | +361 −503 | 0.67 | 4.97 MB |
| [7](#stage-7-hash-retention-parameter) | `hashless-merge-7` | Hash retention parameter | +799 −588 | 0.68 | 5.06 MB |
| [8](#stage-8-nextautomerge) | `hashless-merge-8` | `next::Automerge` | +4098 −513 | 0.67 | 5.14 MB |
| [9](#stage-9-trusted-loads-on-next) | `hashless-merge-9` | Trusted loads on `next` | +421 −68 | – | 5.15 MB |
| [10](#stage-10-type-5-fragments-on-next) | `hashless-merge-10` | Type-5 fragments on `next` | +2399 −238 | 0.69 | 5.29 MB |
| [10b](#stage-10b-bundles-merge-and-fork-by-column) | `hashless-merge-10b` | Bundles, merge and fork by column | +2296 −253 | 0.67 | 5.74 MB |
| [12](#stage-12-auditmode-in-javascript) | `hashless-merge-12` | `auditMode` in JavaScript | +2356 −455 | 0.67 | 6.82 MB |

There is no stage 11: signing on `next` became part of stage 10.

**Reading the numbers.** "Time vs `main`" is the geometric mean over 194 benchmarks of the root API, so 0.67 means a third less time. Differences of 0.01 to 0.02 are noise. Stages 0, 4, 7 and 10 were measured shortly before the final review, the others after it, and stage 9 was not measured because it only affects `next`. Lines include tests.

## Highlights: `main` against the whole stack

These are for the root `Automerge`, with no change to the calling code.

| Benchmark | `main` | Stack | Faster | Mostly from |
|---|---|---|---|---|
| Merge one typed character into a large text (`single_char_merge`) | 18.1 ms | 0.035 ms | 520x | 2, 3, 10b |
| Sync one edit to a 100k-character text (`sync/tiny_text`) | 21.4 ms | 0.071 ms | 300x | 2, 3 |
| Apply a one-character change to a large text (`single_char_apply_change`) | 18.4 ms | 0.34 ms | 54x | 2, 3 |
| 1,000 inserts into text with marks (`splice_with_marks`) | 182 ms | 18.8 ms | 9.7x | 2 |
| Apply 10,000 increments of a counter (`repeated_increment`) | 11.2 ms | 2.6 ms | 4.4x | 3 |
| Sync after each of 10,000 changes (`every_change`) | 8.0 s | 2.0 s | 3.9x | 2, 3 |
| Clone a paper trace (`clone/C2`) | 2.12 ms | 0.81 ms | 2.6x | 5, 6 |
| Load a paper trace (`load/S3`) | 787 ms | 434 ms | 1.8x | 0, 1, 3 |
| Diff two states (`diff`) | 49.8 ms | 27.6 ms | 1.8x | 2 |

**Slower than `main`:** `save_big_random` by about 9%, `iter/godot-thread` by 2 to 8%, and saving a map with 100 puts by about 0.2 µs. Saves overall are level.

---

## Stage 0: small fixes

Suggested title: *Small fixes and faster loads*

Six independent commits:

- **Build and save changes faster.** Loading the S3 trace goes from 785 to 581 ms. Peak memory for that load was measured at 626 MB before and 382 MB after. Saving a fully published signed document copies its columns rather than encoding every op again.
- **Wrong patches fixed:**
  - Overwriting the winner of a conflicted list element reported the losing value.
  - Marks added to two text objects in a row were all reported on the first.
  - Deleting text under grapheme encoding could report too short a length.
  - After a rollback or an empty commit, reading marked text could panic or find the wrong mark.
- **Timestamps are limited to ±(2^62 − 1).** A change with an extreme timestamp could crash a document. Such changes and documents are now errors, and commits clamp to the limit.
- **wasm is built at opt-level 2.** Opt-level 3 is 9% larger with no consistent speed gain.
- **Benchmarks time each sample over at least 10 ms**, so microsecond results can be trusted.
- **Bugs already on `main` are recorded as 23 ignored tests** (21 in Rust, 2 in JavaScript), to keep later diffs small. Stage 2 fixes 3 and stage 3 fixes 5; the other 15 are left for later PRs. A flaky JavaScript test is fixed too.

## Stage 1: Hexane 1.0.0-alpha.7

Suggested title: *rust/hexane: Prepare Hexane 1.0.0-alpha.7*

The column features and speedups that later stages build on.

- **Faster:** saving a typing history 3.0 → 2.0 ms, building a big paste 17.9 → 14.8 ms, and another 10% or so off loads. The slab index branches 32 ways instead of 64, and splices allocate less.
- **New:** loading a column of exactly *n* items from the front of a buffer, appending runs to delta columns, and copying ranges between columns.
- **Safer:** delta decoding wraps rather than panicking on overflow, and the delta encoder refuses values too far apart to store.
- **Breaking, for custom encodings only:** `ColumnEncoding` and `LoadIterApi` gain required methods.

## Stage 2: incremental diffs from dirty registers; `PatchLog` removed

Suggested title: *Incremental diffs walk only what changed; remove PatchLog*

Two commits, best reviewed one at a time. **This is the stage with the breaking API changes, so it needs 0.14.**

- **`diff_incremental` no longer replays a log.** The op set marks which registers may have changed since the diff cursor, and only those are compared.
- **`PatchLog` is gone**, and a net 2,800 lines with it. Nothing has to be recorded while a document changes.
- **Faster:**
  - Applying, merging or syncing a one-character edit takes half the time (18.7 → 8.6 ms).
  - `diff` goes from 47 to 30 ms.
  - Inserts into text with marks go from 180 to 18 ms, because each insert looked up marks that nothing used.

**Breaking:**

- `PatchLog`, `make_patches`, the `*_log_patches` methods and `LoadOptions::patch_log` are removed. Take the view point or heads before an operation and call `diff(&before, &after)` instead.
- `Transaction::commit` returns only the hash, and `OwnedTransaction::commit` the document and the hash.
- The deprecated `Automerge::load_with` is removed; use `load_with_options`.
- Patches describe the net change between two states, so their order and grouping can differ from before. Applying them gives the same result.

## Stage 3: apply changes through the manifold

Suggested title: *Apply change batches in a single pass*

The largest speedup in the stack. A batch of changes is put in document order and merged into the document in one pass, rather than spliced in run by run.

- **Small edits to large documents:** 8.6 → 0.35 ms to apply one character, and 9.3 → 0.07 ms to sync one.
- **Counters:** applying 10,000 increments goes from 10.8 to 2.6 ms.
- **Loads:** another 10 to 20% on most traces, because indexes are built a run at a time.
- **New actors no longer renumber the op columns.** The renumbering waits until a save.

**Behaviour change:** a batch is checked in full before the document changes. Malformed changes now return an error and leave the document as it was. Most used to be accepted, giving a document that could not be saved and loaded again, and some panicked.

## Stage 4: type-5 bundles

Suggested title: *Read and write type-5 bundles*

A new storage format that names only the hashes a document needs, rather than one for every change.

- `load` and `load_incremental` accept type-5 bundles, holding a whole history or part of one, signed or not. Every hash a bundle names is checked.
- `SaveOptions::format` with `SaveFormat::BundleNext` writes one.
- **The default save format does not change.** Earlier releases cannot read type-5 bundles.
- Type-3 bundles are unchanged.
- No effect on the speed of existing calls. `SaveOptions` gains a field, so code that lists every field needs `..Default::default()`.

## Stage 5: load whole bundles from their columns

Suggested title: *Load type-5 bundles as fast as documents*

- **Type-5 bundles:** a whole history loads as a document chunk does, keeping its columns instead of rebuilding and applying every change. A 180k-op trace goes from 178 to 62 ms, against 59 ms for its document chunk.
- **Ordinary documents gain too:** each change is hashed as soon as its last op is read, and only the hash is kept. The C2 trace loads in 217 ms rather than 290, and clones in 1.5 ms rather than 2.0.
- Every row's order is checked against the one before, because the hashes don't cover it.

## Stage 6: a flatter change graph

Suggested title: *Store graph parents flat and find fragment boundaries by actor*

A small PR that removes more than it adds.

- A change's parents are a slice of one array rather than a linked list. Fragment boundaries come from a list for each actor rather than a table for each level.
- **Faster:** clone C2 1.5 → 0.8 ms, applying a fragment to a clone up to 5.5x, loading fragments about 1.3x, loading a masked document of 1,000 actors 9.9 → 7.7 ms.
- **Fragments and saved bytes are the same** for every history this library writes. A change from another implementation that leaves out its actor's previous change can get a different fragment boundary.
- A document naming a dependency it doesn't contain is now an error rather than a panic.

## Stage 7: hash retention parameter

Suggested title: *Give the document a hash retention parameter*

Mostly signatures, and no change in behaviour or speed. `Automerge`, `AutoCommit` and their transactions take a type that says which change hashes a document keeps. The only one so far is `Full`, which keeps them all, and the public names are aliases that use it.

## Stage 8: `next::Automerge`

Suggested title: *Add next::Automerge, which frees change hashes*

- `next::{Automerge, AutoCommit}` name changes by `ChangeId` (an actor and a sequence number) instead of by hash. They keep only the hashes needed to extend, save and share the document. A freed hash that is asked for is rebuilt from the ops.
- **Unknown changes are errors.** The root types still ignore them.
- They save as type-5 bundles by default.
- `into_next` and `into_audit` convert between the two kinds.
- The root types behave as before. The new ones are marked experimental.
- Sync is not offered on `next`. Fragments and bundles come in stages 10 and 10b.

## Stage 9: trusted loads on `next`

Suggested title: *next::Automerge loads its own saves without rehashing them*

- **A 180k-op document loads in 2.2 ms rather than 65.** Rebuilding every change to check its hash is most of the time a load takes, and `next` skips it for a bundle of a whole history.
- **Those bytes must come from a trusted source**, as the docs of `load` say. The root types still check everything, and so does `next` for any other data and for small bundles.

## Stage 10: type-5 fragments on `next`

Suggested title: *Add type-5 fragments to next::Automerge*

- Adds `fragments`, `fragments_since`, `get_fragment` and `get_fragments`, plus forms that return only metadata. The ops are read once however many fragments are written.
- `save_after` and `save_incremental` write one bundle rather than a chunk for each change. The last 1,000 changes of the trace take 26 kB, against 142 kB on the root type. A bundle of only a few tiny changes is slightly larger than the changes.
- Signing works on `next` through the options the root already has. Attested documents list only published fragments.

## Stage 10b: bundles, merge and fork by column

Suggested title: *Add type-5 bundles, merge and fork by column*

- **`next` adds a bundle's ops straight to the document**, without turning them back into changes. The last 1,000 changes of the trace take 4.6 ms rather than 19.9, and the second half of a 1M-op text 95 ms rather than 597.
- **`merge` and `fork_at` are faster on both types**, because they copy columns without encoding or hashing changes. Merging one character on the root type goes from 0.36 to 0.034 ms.
- Bundles that arrive early wait as they are, and changes the document already has are left out.
- A load that fails part way leaves the document as it was.
- **The root type still checks every bundle it receives as bytes**, by turning it into changes. `next` trusts them, as in stage 9.

## Stage 12: `auditMode` in JavaScript

Suggested title: *automerge-wasm, javascript: Add documents that are not in audit mode*

- `init`, `from`, `load` and `clone` take `auditMode`. **It is on by default, and then nothing changes.**
- With `auditMode: false` the document is a `next::Automerge`, with its faster loads and lower memory use:
  - Heads are change ids (`"seq@actor"`), and unknown ones are errors.
  - `save` writes a type-5 bundle, which earlier releases cannot read.
  - The sync functions and `saveBundle` throw, because they work with hashes.
- Documents of both kinds can merge and exchange fragments and commits. `isAuditMode` tells them apart, and `clone` converts.
- `saveAndVerify` checks the bytes it returns in both modes.
- **wasm grows from 5.74 to 6.82 MB**, because it now holds both kinds of document. Chrome's limit for compiling synchronously is 8 MiB (8.39 MB).

---

Figures for `next` (stages 9, 10 and 10b), the bundle load in stage 5 and the peak memory in stage 0 were measured while those stages were being built. The rest are from the benchmark suite in `rust/benchmark-battery`.
