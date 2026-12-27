# Changelog

## Unreleased

### Changed

* Patches describe the net change between two states of the document. Their
  order and grouping can differ from before (for example several splices
  arrive in final-position order, and a conflict may arrive as a put marked
  `conflict: true`), but applying them still takes the old state to the new.
* The experimental fragment getters are now `getFragments(doc, query)` and
  `getFragment(doc, head, opts)`. `query` takes `levels`, `after` or both, or
  `after` and `partial`, and `bytes: false` returns metadata only. They replace
  `getFragmentMetadata`, `getFragmentMeta`, `getFragmentMetadataAfter`,
  `getFragmentsAfter` and `getCommits`: loose commits are level-0
  fragments, and `getFragments` lists every level unless `levels` is given.
* The experimental `getFragmentMetadataSince`, `getFragmentsSince` and
  `getCommitsSince` added in 3.6.0 are replaced by
  `getFragments(doc, { after: heads, levels })`, since `levels` may now be
  combined with `after` (but not with `partial`). `getPublishedHeads` is
  unchanged.
* `addFragments` is renamed `applyFragments`, and the experimental
  `syncFragments(doc, fragments)` exchanges fragments with a peer, returning
  the new document and the fragments to send back.
* `load`, `loadIncremental` and `applyFragments` queue bundles whose
  dependencies are missing until they arrive, rather than failing, and
  `save` keeps them; in audit mode it writes them as their changes, which
  older versions can read.
* A change or bundle that fails to apply throws, and is dropped rather than
  kept to fail every later apply.
* `getChangesAdded` throws for two documents in different audit modes, and a
  malformed hash passed to `hasHeads` throws an `Error` rather than a
  `RangeError`.
* In `@automerge/automerge-wasm`, `npm run build` builds only the Node target;
  `npm run build-all-targets` builds the rest.

### Added

* Experimental attestation (`init`/`load` with `{ attested: true, author }`)
  works with `auditMode: false` too. Fragment exports of an attested document
  list only proved fragments.
* The `auditMode` option to `init`, `from`, `load` and `clone`, and
  `isAuditMode(doc)`. It defaults to `true`, which behaves as before. With
  `false` a document does not keep change hashes: its heads are change IDs
  (`"seq@actor"`, the new `ChangeId` type), `save` and `saveIncremental` write
  the bundle format, and the sync functions throw. `Heads` is now
  `(Hash | ChangeId)[]`, and `inspectChange` also takes a change ID.

### Removed

* The experimental `addCommits` function and `Commit` type: loose commits
  are level-0 fragments, which `applyFragments` takes.

* The experimental `saveBundle` function. `readBundle` remains but reads only
  the bundles `bundleFragmentMetadata` produces, not the BundleV0 format
  `saveBundle` wrote in 3.2 to 3.5; `load` and `loadIncremental` still load
  those.

## 3.6.0

Changes since 3.5.0.

### Changed

* New changes no longer add a dependency on the previous change by the same
  actor if it is already reachable through the transaction heads. Attested
  documents accept either history shape; existing hashes are unchanged.
* Experimental fragment APIs (`getFragments`, `getFragmentMetadata`, etc.) are
  now deterministic regardless of the order in which changes arrive, and a
  fragment's boundary holds only its causally maximal ancestors. Fragments can
  differ from those 3.5.0 produced.
* The local author is fixed at creation or load. Use an authored `clone` to
  write with another identity; historical author metadata is preserved.
* `view` throws a `RangeError` when given neither heads nor a view point,
  rather than returning a view of the latest document.

### Added

* Experimental attestation (`init`/`load` with
  `{ attested: true, author }`): `signingRequests` returns owned
  `{ hash, message }` entries for every unsigned local draft, even while causal
  publication is blocked. The application routes messages to the fixed author’s
  signer. `insertSignatures(doc, inputOrArray, opts?)`
  returns `{ doc, outcome }` where `outcome` is a `rejected` /
  `completed` / `publicationFailed` union with an owned result per entry, and
  `hasUnpublishedChanges` reports publication status. `save` writes only
  published history with its proofs; `merge` between attested documents moves
  published history only and merging an attested document with an unattested
  one throws. Attested documents reject
  `generateSyncMessage`/`receiveSyncMessage` and historical clones. A document
  never writes through an actor bound to another identity, attested or not:
  `load`/`clone` reject conflicting actor choices. If later imports
  bind a manually selected actor to another identity, a subsequent local change
  raises an invariant panic rather than continuing that identity’s chain.
  Signature insertion and merge reject active change callbacks, including
  captured outer documents and either merge handle. `anonymize` of an attested
  document is a new unattested diagnostic copy with no proofs, drafts or
  publication state.
  Malformed `insertSignatures` entries are rejected by length before their
  bytes are copied.
* Author masking: `maskAuthor(doc, author, heads, opts?)` hides an author's
  changes after the given heads in the local view, `revealAuthor(doc, author,
  opts?)` restores them, and `isAuthorMasked(doc, author)` reports whether an
  author is currently masked. Masked changes are still stored and synced.
* `ViewPoint`, `{ heads, writeFrontier? }`, identifies the view from which a
  document is read. `view`, `diff` and `diffPath` accept `Heads | ViewPoint`.
  Bare heads, or a view point without a write-frontier, read under the
  write-frontier of the document they are passed with: for a view or a
  superseded document, the one it reads under, not the latest document's.
  `getViewPoint(doc)` returns the document's view point, and
  `viewAt(doc, at)` combines heads described in `at` with the document's
  write-frontier. A view, and every read through it (`toJS`, `spans`,
  `getCursor`, `getCursorPosition`), keeps showing the same document after a
  later `maskAuthor` or `revealAuthor`.
  Take a fresh view point to read under the new write-frontier. `diff` between
  view points with different write-frontiers reports what the difference hides
  or reveals, even at the same heads.
* A view point's write-frontier may name a boundary the document has not
  received yet. That author is hidden entirely until a merge delivers the
  boundary, after which the view shows their changes up to it.
* `clone` of a view or a superseded document reads under the write-frontier
  that document reads under. A boundary in that write-frontier after the
  clone's heads is not in the clone, so, as above, the clone hides that
  author entirely, even where the document shows their changes. The
  low-level `fork` accepts a view point, and throws for malformed heads
  rather than forking the whole document.
* `anonymize` ignores write-frontiers: the copy has no authors, so it holds
  every change up to the document's heads, including those of masked authors.
* `equalsViewPoint(a, b)` compares two view points. A view point without a
  write-frontier never equals one with a write-frontier, so pass both through
  `viewAt` to compare them with respect to a document.
* Experimental incremental fragment export helpers: `getPublishedHeads(doc)`
  returns the frontier heads of published history (excluding unpublished local
  drafts in attested documents), and `getFragmentMetadataSince`,
  `getCommitsSince`, and `getFragmentsSince` return published fragments or
  commits covering changes since a given set of heads.
* Public TypeScript types from the WASM layer are now re-exported from the
  package entry point and documented with TSDoc comments.

### Fixed

* The `SyncState` type now matches the object at runtime. `theirHeed` is
  `theirNeed`, `sentHashes` is an object keyed by hash rather than an array,
  `theirHeads`, `theirNeed` and `theirHave` are `null` when unknown, and
  `inFlight`, `haveResponded` and `theirCapabilities` are declared. Only
  TypeScript code that relied on the old, incorrect type is affected.
* A sync state keeps the peer's sync-reset capability between sync calls.
  It was dropped each time the state was passed back in, so a peer that
  supports sync reset was treated as one that does not.
* `marks`, `marksAt`, `block`, `getConflicts` and `getObjectId` read a view,
  or a document a later operation superseded, at its view point rather than
  the latest document. So do the values `getConflicts` returns, and a cursor
  passed to `block`. The low-level
  `get`, `getAll`, `getWithType`, `keys`, `text`, `length`, `marks`,
  `marksAt` and `getBlock` accept a view point as well as heads, and
  `getBlock` finds the block at those heads.
* Reads through a nested object of a document that is not a view are at the
  latest document. Unchanged nested objects are shared with later versions of
  a document, so they no longer read at a version a later change superseded.
* `changeAt` leaves the document it is given at its own heads, rather than
  moving it to the heads the change was made at, where it read differently
  from its own properties. The new document's cached `diff` patches start
  from those heads, as the patches themselves do.
* `diff` reuses the patches of the most recent `merge`, `loadIncremental` or
  `receiveSyncMessage`, as it already did after `change` and
  `applyChanges`, instead of always recomputing them.
* In a patch callback, `info.before` is the document as it was before the
  operation. Previously, for `merge`, `loadIncremental`, `receiveSyncMessage`,
  `maskAuthor` and `revealAuthor`, it already showed the operation's changes.
* If a patch callback throws, the document the operation was given stays as it
  was and can no longer be changed. The operation's changes are kept, and
  `load(save(doc))` recovers them. Previously, a throwing callback of `change`
  left the document writable at the new heads, and a later change to it
  dropped the first change from its properties.
* `marks`, `marksAt`, `block`, `spans`, `getCursor` and `getCursorPosition`
  follow a path through a view, or a superseded document, as it was at that
  view point. Before, they followed it in the latest document, so they read
  the wrong object, or threw, if it had since been replaced or deleted.
* `diffPath` follows its path at `after`, or at `before` if the path names
  nothing at `after`. It throws if the path names nothing at either, even if
  it names an object in the latest document.
* The low-level reads that take a view point, and `objInfo` given heads,
  follow their path there, and throw if it names nothing. `materialize`,
  `getCursor` and `getCursorPosition` used to read the root in that case,
  and still do without a view point.
* Applying a batch of changes that updates the last element of a list (such as
  a counter increment or a masked author's delete) alongside a subsequent
  insert now computes the insert's patch index correctly instead of dropping
  the last element from the count.
* Loading a document or parsing a bundle now validates change and operation
  columns before decoding them, returning an error on malformed bytes rather
  than panicking.
* Assigning the floating-point value `0.9999999999999999` is no longer
  truncated to the integer `0`.
* `updateSpans` now removes trailing elements when shortening a list,
  preserving the updated prefix.
* `clone` followed by `changeAt` with a splice no longer duplicates text.
* `getCursorPosition` now throws an error instead of panicking when passed a
  cursor belonging to a different object.
* `marks` / `marksAt` and counters with many increments are significantly
  faster.

## 3.5.0

Changes since 3.4.1.

### Added

* It is now possible to add metadata to a change which identifies the "author"
  of the change. This is an opaque (from Automerge's perspective) hex string.
  The author is recorded in the change metadata and can be retrieved from
  the change history using `getAuthor` and `getAuthors`.

### Changed

* Assigning a `__proto__` key now throws a `RangeError`, including in nested
  objects passed to batch insertion. Batch validation only traverses own
  enumerable properties, not inherited ones.

### Fixed

* Large list insertions no longer fail with "Maximum call stack size exceeded"
  when applying consolidated patches. The WASM bindings apply insertions in
  bounded chunks rather than passing every element to a single `splice` call.
* `applyPatch` and `applyPatches` support inserting and updating embedded
  rich-text blocks. When applied to plain JavaScript strings, blocks are
  represented by object replacement characters and updates to their contents
  are ignored. When applied inside an Automerge `change` callback, block data
  is preserved.
* Patches that expose an existing text object include its marks, embedded
  blocks, and block contents. This fixes diffs that restore deleted rich text.
* Fixed a performance regression in large changes caused by repeatedly scanning
  pending operations to check object visibility.
* Fixed list insertion positioning when a counter increment precedes a trailing
  insert during change application, which could corrupt operation grouping and
  break subsequent change reconstruction.
* Experimental `getFragments` and fragment metadata APIs no longer include the
  fragment's head in `checkpoints`. Checkpoints exclude both the head and
  boundary hashes; the head remains in `members`.
* Corrected documentation examples to use `clone` instead of the nonexistent
  `fork` API and fixed TypeScript example formatting.
