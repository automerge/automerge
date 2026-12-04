## Unreleased

### Breaking Changes

* `PatchLog` is gone, along with `make_patches`, the `*_log_patches` methods,
  `transaction_log_patches`, `transact_and_log_patches(_with)`,
  `LoadOptions::patch_log`, `Success::patch_log` and `PatchLogMismatch`. To see
  what an operation changed, take the heads before it and call
  `diff(&before, &after)` afterwards. `Transaction::commit` now returns just the
  change hash, `OwnedTransaction::commit` the document and the hash,
  `Automerge::transaction_at` and `into_transaction` no longer take a patch log,
  and `LoadOptions` no longer has a lifetime parameter.
* Patches describe the net change between two states of the document. Their
  order and grouping can differ from the operation-by-operation patches the
  patch log produced (for example a conflict may arrive as a put marked
  `conflict: true`), but applying them still takes the old state to the new.
* The sync protocol has moved to the `automerge-sync` crate. Its types and
  `SyncDoc` trait are unchanged apart from `receive_sync_message_log_patches`:
  change `automerge::sync::…` imports to `automerge_sync::…`, and import
  `automerge_sync::AutoCommitSync` for `AutoCommit::sync()` and
  `has_our_changes()`.
* The experimental bundle API (`bundle`, `bundle_fragments`,
  `BundleChangeIter` and `AutomergeError::Unbundle`) is gone, and `Bundle` and
  `BundleChange` now name the new bundle format (see Added). Bundles that API
  saved in 0.8 to 0.12 (chunk type 3, now called BundleV0) still load.
* `AutomergeError` has new variants (`ActorAuthorMismatch`,
  `AuditModeRequired`, `InvalidChangeId`, `DecodeBundle`, `InvalidFragment`,
  `MalformedBundle`, `Signing`, `SigningAuthor`, `UnretainedHashes`).
  The payloads `automerge::error::MissingDep` and
  `automerge::error::UnretainedHashes` can now be named.
* `Automerge::load_with` (deprecated since 0.5.2) is removed; use
  `load_with_options`. `AutoCommit::load_with` remains.
* `transaction_at` and `into_transaction` return `AutomergeError` rather than
  `PatchLogMismatch`.
* `has_our_changes` is now a method of `automerge_sync::SyncDoc` rather than
  of `Automerge`, so implementors of `SyncDoc` must provide it.
* `diff` and `diff_obj` take `impl HeadsOrViewpoint`: pass `&[ChangeHash]`,
  `&Vec<ChangeHash>`, an array reference or a `Viewpoint`. A `&&[ChangeHash]`
  no longer coerces.
* `automerge-c` is 0.3.0, needs Rust 1.90 and links against `automerge-sync`.
  Its C API is unchanged.
* `set_author` and `with_author` are removed. A document's author is fixed at
  construction with `Config` and `from_config`, or chosen for a copy with
  `fork_with_options` or `fork_with_author`. In wasm and JS, `create` and
  `load` take an `author` option and `forkWithAuthor` replaces `setAuthor`.
* An actor's first author association is permanent, including an anonymous
  one: a change, bundle or document naming a different author for a bound
  actor is rejected.
* `set_actor` and `with_actor` return `Result` and are deprecated, so that
  callers stop managing `ActorId`s themselves. They fail, leaving the selected
  actor unchanged, when the actor is bound to a different author than the
  document's (`AutomergeError::ActorAuthorMismatch`).
* `apply_changes` and `apply_changes_batch` on the default types take anything
  convertible into a `LoadedGroup`, so a `Change` still works but inference
  over `.into()` may need a type annotation.
* `automerge::Automerge` no longer implements `automerge_sync::SyncDoc`:
  acquire sync access with `AutomergeSync::sync()`, and `AutoCommitSync::sync()`
  now returns a `Result`. Both fail with `SigningError::SyncNotSupported` for
  signing documents.
* Loading without signing rejects signed input rather than discarding its
  signatures: a change, bundle or document followed by a signatures chunk
  fails with `SignedContent`, and nothing of it is applied. A damaged or
  repeated signatures chunk fails the content it follows, and `rescue` refuses
  signed data with `SigningError::RescueNotSupported`. An unknown chunk type is
  reported as `UnknownChunkType`.

### Deprecated

* `LoadOptions::migrate_strings` is deprecated. Applications should migrate
  legacy scalar strings explicitly. The option still performs the same
  conversion; in signing mode that local migration remains an unpublished
  draft until proved and published.

### Added

* `automerge::next`: `Automerge` and `AutoCommit` types which keep only the
  change hashes a document needs rather than the hash of every change in its
  history, which makes them smaller and faster to load. They name history by
  `ChangeId` (an actor and sequence number), return errors where an operation
  needs history the document has not kept, and save in a compact bundle
  format by default (`SaveFormat::Legacy` writes the document format older
  versions read). The default types convert with `into_next()`, and next
  documents back with `into_audit()`, which recomputes every hash.
* `ChangeId`, `Bundle` and the bundle loader: every type loads bundles
  (chunk type 5) as well as everything earlier versions saved.
* `Config` and `from_config` construct documents with a text encoding and an
  author. `ForkOptions` and `fork_with_options` choose a fork's author and
  actor, and are checked before the source's pending edits commit.
* `automerge::signature`: signature domain types (`Signature`, `SignatureTag`,
  `SignatureBytes`, `signing_message`, `verify_signature`) and the signatures
  chunk (type 4).
* Required signing mode, for the default document types (the `next` types
  keep too few hashes to sign: their `from_config` returns
  `SigningError::AuditModeRequired` for a signing configuration, and
  `into_next` of a signing document returns it unchanged inside a
  `DisableAuditModeError`):
  `Config::signing(author)` and `LoadOptions::signing(author)` take an Ed25519
  public key as the author. Local commits are unpublished drafts until
  signed: `signing_requests` lists the messages to sign outside Automerge,
  `insert_signatures` verifies and stores signatures and publishes the
  history they prove (`SignatureBatchOutcome`), and `has_unpublished_changes`
  reports drafts still waiting. A signing document saves, exports and merges
  only published history, each canonical fragment followed by its proof, and
  admits only signed groups with complete proof (`apply_changes` takes
  `LoadedGroup`s, including the bytes of one encoded group). It refuses
  `fork_at`, the sync protocol, bare changes and bundles, merging with an
  unsigned document, and changing author while drafts are unpublished.
  `anonymize` of a signing document returns an unsigned diagnostic copy.
  Documents created without signing keep working as before but cannot be
  upgraded to signing: that would need authors and signatures for their
  existing changes.
* Write-frontiers: `mask_author(author, heads)` hides an author's changes
  outside the history of `heads` from every read, diff and patch, without
  removing them from the history; `reveal_author`, `set_write_frontier`,
  `get_write_frontier`, `is_author_masked` and `LoadOptions::write_frontier`
  manage the policy, which is local to the document instance. The `next` types
  name the heads by `ChangeId`.
* `Viewpoint`: `viewpoint()` snapshots a document's heads together with its
  write-frontier. `diff` and `diff_obj` take heads or a viewpoint on either
  side; a viewpoint is read under its own write-frontier, so masking and
  revealing authors, which leave the heads unchanged, show up in the patches.
  `diff_incremental` reports these changes too.

### Changed

* A change that fails to apply (a malformed actor or op data) returns an
  error rather than panicking. The batch of ready changes it arrived in, or
  the queued bundle, is dropped, so later applies and saves are unaffected.
* Bundles whose dependencies are missing are queued by `load`,
  `load_incremental` and `apply_fragments` until the dependencies arrive,
  rather than failing; `save` keeps them, and `get_missing_deps` reports
  what they lack. `load` tolerates missing dependencies whenever the data
  holds a document chunk or a bundle, not only when it starts with a document.
* A legacy-format save writes queued bundles as their changes, so versions
  which predate bundles can read it.
* `load_incremental` skips a bundle whose heads the document already has
  without decoding it.
* Every new change depends directly on its actor's previous change, including
  one made with `transaction_at` on older heads. `transaction_at` reuses the
  document's actor only when the heads cover all of that actor's changes,
  and otherwise commits under a derived actor.
* `VerificationMode::DontCheck`, and so `load_unverified_heads` and `rescue`,
  loads documents with misordered marks. `rescue` no longer verifies heads.
* `save` no longer panics on unused actors in release builds.

### Fixed

* `ReadDoc::get_marks` is now much faster (a benchmark on a 100,000 character
  text went from 9ms to 1.6us).
* `ReadDoc::get_marks` uses the same units as `length`, `marks`, and `get`
  rather than disagreeing under some text encodings.
* `ReadDoc::list_range` on a text no longer yields marks as elements.

## 0.12.0

### Breaking Changes

* Removed the obsolete `optree-visualisation` Cargo feature and its optional
  `dot` dependency. The visualization API was already removed in 0.7.0.
* `ChangeMetadata` and `ExpandedChange` have a new `author` field. Code that
  constructs these structs or exhaustively destructures them must be updated.
* `AutomergeError` has a new `DuplicateAuthor` variant for attempts to assign
  an author to an actor more than once. Exhaustive matches must handle this
  variant.

### Added

* Author IDs identify authors independently of actor IDs. The new `Author` type
  holds opaque bytes and supports hexadecimal parsing, formatting, and serde
  serialization. `Automerge` and `AutoCommit` now provide `with_author`,
  `set_author`, `get_author`, `get_authors`, `get_actors_for_author`, and
  `get_author_for_actor`; `LoadOptions::author` sets the author for subsequent
  edits when loading a document. Changing the author generates a fresh actor ID.
* Author assignments are stored in the extra bytes of an actor's first change
  and preserved through merging and saving/loading. `Change::author` reads an
  assignment from an individual change; subsequent changes from the same actor
  need not contain one. The `author` field returned by `get_changes_meta` and
  `get_change_meta_by_hash` resolves authorship through the actor-to-author
  mapping. Expanded changes also expose the author assignment.
* `Value::as_scalar` and `Value::as_objtype`, plus `as_bytes`, `as_str`, `as_i64`,
  `as_u64`, `as_f64`, and `as_bool` on both `Value` and `ScalarValue`, provide
  accessors named consistently with Rust conventions.

### Changed

* Reworked batch change application to deduplicate incoming changes and check
  for duplicate actor sequence numbers against queued and incoming changes in
  an upfront validation pass. It also rejects duplicate author assignments.

### Deprecated

* `Value::to_scalar` and the `to_bytes`, `to_str`, `to_i64`, `to_u64`, `to_f64`,
  and `to_bool` methods on `Value` and `ScalarValue` are deprecated in favor of
  their `as_*` counterparts. Their behavior is unchanged.

### Fixed

* Fixed a performance regression in large transactions: checking whether an
  object was created in the current transaction now takes constant time rather
  than scanning all pending operations for every edit.
* Patches that expose an existing text object now include rich-text marks,
  embedded blocks, and the blocks' contents instead of flattening the object to
  plain text. This also fixes diffs that restore a deleted rich-text object.
* Fixed list insertion positioning when a counter increment precedes a trailing
  insert during change application. This could corrupt operation grouping and
  cause subsequent change reconstruction via `get_changes` to fail.
* Experimental fragment metadata no longer includes the fragment's own head in
  `checkpoints`. Checkpoints exclude both the head and boundary hashes, while
  the head remains in `members`.
* Loading empty input with `load_with_options` now respects the requested text
  encoding instead of using the platform default.

## 0.11.0

### Breaking Changes

* The minimum supported Rust version is now 1.90.
* `Change::message` now returns `Option<&str>` instead of `Option<&String>`.
* Loading now rejects documents whose rich-text mark end operations precede
  their corresponding mark starts. Such documents could be produced by bugs in
  earlier releases; use `Automerge::rescue` to recover their current value.
* Batch object creation now rejects map-key operations inside text objects, and
  `Transactable::splice` on a text object now accepts only string scalar values.
  These operations previously used invalid list semantics and could corrupt the
  in-memory document.

### Added

* `Automerge::anonymize`, `AutoCommit::anonymize`, and
  `automerge::anonymize::anonymize` create a copy of a document with actor IDs,
  keys, values, and change metadata randomized while preserving its history and
  operation shape for debugging. This is best-effort anonymization, not
  cryptographic protection.
* `Automerge::rescue` returns the current hydrated value of a document even when
  its mark ordering fails strict validation. It is intended for recovering
  documents produced by bugs in earlier releases.
* Experimental, documentation-hidden `fragments`, `get_fragment`, and
  `bundle_fragments` methods on `Automerge` and `AutoCommit` for partitioning
  document history and encoding fragments as changes or bundles.

### Changed

* Text, span, and mark reads are substantially faster, particularly for large
  documents. Several large-document text benchmarks improved by 69–94%.
* DEFLATE compression now uses the pure-Rust `zlib-rs` backend, improving load
  performance on native and WebAssembly targets.

### Fixed

* Fixed rich-text mark creation for zero-width ranges and ranges ending inside
  multi-unit text elements. Also fixed insertion indexes around conflicted text,
  empty text scalars, and removed marks, and made spans return only the winning
  value of conflicted text elements.
* Preserved non-default text encodings in `fork_at`, incremental loading into an
  empty document, and loads whose first chunk is a change or bundle rather than
  a document.
* Fixed patch generation and hydrated patch application for embedded text
  blocks, text element replacements, multi-unit text values, counter increments
  which resolve conflicts, and deletion or exposure of conflicted values.
* Fixed incremental and historical patches across isolation/integration
  transitions, including event ordering, object paths, conflict metadata, and
  exposure of surviving nested objects.
* Historical and isolated transactions now scope patches to the transaction's
  branch and reject edits to objects outside that branch.
* Applying changes now handles diamond-shaped dependency graphs and rejects a
  batch atomically when it contains duplicate actor sequence numbers. Queued
  changes on incompatible actor branches are also discarded before they can
  corrupt a later save.
* Sync no longer stalls by requesting dependencies of unrelated queued orphan
  changes or advertising requests for changes the sender does not have.
* Fixed bundle encoding for marked text and preserved exact change operation
  counts after loading, including changes created from isolated history.


## 0.10.0

### Breaking Changes

* `Automerge::transaction_log_patches`, `Automerge::transaction_at`, and
  `Automerge::into_transaction` now fail (return `Result<_, PatchLogMismatch>`)
  when supplied with a patch log from another document.

### Fixed

* Return `PatchLogMismatch` instead of panicking when batch change application or
  transaction creation is given a patch log from another document.

## 0.9.0

### Added

* Read-only sync mode. `sync::State::new_read_only()` creates a sync state that
  ignores incoming changes while still sending local changes to the peer. This is
  useful for publish-only peers that share their data but don't accept writes.
* `sync::State::set_read_only()` to toggle read-only mode on an existing sync
  state. Switching from read-only to read-write sends a `SyncReset` flag that
  tells the remote peer to resend previously ignored changes.
* `sync::State::is_peer_read_only()` to check whether the remote peer has
  advertised that it is in read-only mode. When the peer is read-only,
  `generate_sync_message` automatically skips sending changes to save bandwidth.
* `sync::MessageFlag` enum for per-message wire flags including capability
  advertisements (`MessageV1`, `MessageV2`) and transient signals (`SyncReset`,
  `ReadOnly`).

### Breaking Changes

* `sync::Capability` has been split into `sync::MessageFlag` (per-message wire
  flags) and a smaller `sync::Capability` (persistent peer capabilities:
  `MessageV1`, `MessageV2` only). The `Unknown`, `SyncReset`, and `ReadOnly`
  variants now live on `MessageFlag`.
* `sync::Message::supported_capabilities` has been renamed to
  `sync::Message::flags` and its type changed from `Option<Vec<Capability>>` to
  `Option<Vec<MessageFlag>>`.
* `sync::State` has new public fields: `read_only`, `peer_read_only`, and
  `needs_reset`.

## 0.8.0

## Added

* `Transactable::batch_create_object` which takes a `hydrate::Value` and creates
  an object in one go rather than requiring many individual calls to create each
  nested object in the value. This is much faster for large objects.
* `Transactable::init_root_from_hydrate` allows initializing all the keys of the
  root object from a map. As above this is much more efficient for large initial
  values.

## Breaking Changes

* `Transactable::splice` now takes an iterator of `Into<hydrate::Value>` rather
  than an `IntoIterator<ScalarValue>`. This allows batch splicing of large
  objects

## Fixed

* Fixed an n^2 performance slowdown in `{Automerge, AutoCommit}::load_incremental` 
* There were a number of very slow assertions in `debug` builds of `automerge`
  which are now behind a feature flag so downstream crates should not be as slow
  in `debug` builds

# 0.7.4

* Fix a bug which caused patches in documents containing rich text to be 
  malformed

# 0.7.3

* Fix a bug in sync where peers which have lost their sync state would revert to
  v1 sync which would result in very slow sync for large document histories.
* Add `{Automerge, AutoCommit}::diff_obj` to get the patches for a specific
  object rather than the entire document state

# 0.7.2

* Fix a bug which could cause sync messages to take a long time to process
  (#1218)
* Reduce peak memory usage when loading (#1184)

# 0.7.1

* Fix a bug which could cause sync loops (and other misbehviours, see #3df5fb63)
* Update minimum supported Rust version to 1.89. We actually already required
  this due to `smol` requiring it, but `smol` didn't document this fact until
  `0.3.4` (see
  https://github.com/rust-analyzer/smol_str/commit/02336c59bed57d292997c0b5a69e436785aa3be3)

# 0.7.0

This is a big change since the last rust release. The major addition is that
we now use the same columnar compression at runtime as we do on disk. This
means that steady state memory usage for automerge documents is typically
100x lower than it was and much more predictable from the on disk size. This
change doesn't affect the API at all. There have been othe API changes though.
Here's an exhaustive list:

## Added

* `ReadDoc::iter` and `ReadDoc::iter_at` for iterating over the whole document
* `{AutoCommit,  Automerge}::apply_changes_batch` which efficiently applies a batch of changes at once.
* `{AutoCommit, Automerge}::bundle` which compacts a set of changes in a similar
  manner to `Automerge::save` but without needing to include _every_ change.
  This is an experimental API that may change in the future.
* `{AutoCommit}::is_empty()` to determine if there are any commits at all in a document
* `{Automerge, AutoCommit}::{get_changes_meta, get_change_meta_by_hash}` to
  return just the metadata for a change by hash. This is useful because we no
  longer store the raw bytes of every change in the document and instead
  decompress changes on demand. This means that if all you need is the metadata
  it's more efficient to use `get_changes_meta` and `get_change_meta_by_hash`
  than the corresponding `get_changes` and `get_change_by_hash` methods.
* `Transactable::update_spans` now takes an `UpdateSpansConfig` which allows you
  to specify how new marks which are created during the diff should have their
  "expand" config set
* `Change::actors` which returns the actor IDs in a change
* `MarkSet::non_deleted_marks` returns a wrapper type which can be used to
  compare two `MarkSet`s without reference to any deleted marks
* `Stats::{num_actors, cargo_package_name, cargo_package_version, rustc_version}`

## Changed

* `Automerge::{get_last_local_change, get_change, get_change_by_hash}` returns a
  `Change` not an `&Change`. As noted above, this is because we don't store the
  changes in the document any more and instead decompress them on demand.
* `hydrate::Text::new` and `hydrate::Value::text` now take a `TextEncoding`
  argument rather than a `TextRepresentation` argument
* `hydrate::Value::{apply_patches, apply}` now takes a `TextEncoding` argument
  rather then a `TextRepresentation` argument
* The `MapRangeItem::key` field is now a `Cow<'a, str>` not a `&'a str`
* `ListRangeItem` and `MapRangeItem` no longer have a `R: RangeBound`
  parameter.
* The `{ListRangeItem, MapRangeItem}::value` field is now a `ValueRef` not a
  `Value`
* `Span::Text` now has named fields rather than being a tuple variant
* `Mark` no longer has a lifetime type parameter and there is no longer a `Mark::into_owned` method
* `Mark::data` has become `Mark::{name, value}`
* `MarkData` has been removed to `OldMarkData` and should generally not be used,
  use the `Mark::{name, value}` fields directly instead

## Removed

* `{AutoCommit, Automerge}::visualise_optree` - the internal storage of the
  document is no longer a b-tree so we don't need this debug feature any more
* The `{ListRangeItem, MapRangeItem}::id` field is gone
* The `TextRepresentation` type no longer exists.
  * `AutoCommit::{get_text_rep, set_text_rep, with_text_rep}` have been removed
  * `Automerge::{transact_and_log_patches, transact_and_log_patches_with, current_state, diff}` no longer take a `TextRepresentation` argument
  * `PatchLog::new` no longer takes a `TextRepresentation` argument

## Fixed

* Many small bugs with the spans and updateSpans methods and patch
  generation

# 0.6.1

* Fix a bug where `{Automerge, AutoCommit}::get_marks` would return removed marks
  as mark with value `ScalarValue::Null` rather than not returning them at all.

# 0.6.0

* Add the ability to set the text encoding used when calculating the indices
  into text objects via the Automerge::new_with_encoding constructor.
* Update the cursor API to allow creating cursors which point at the beginning
  or end of the text and to allow configuring how the cursor position is
  resolved when the original character which the cursor referenced has been
  deleted.

# 0.5.12

* Allow empty keys in maps
* Add `SyncState::has_our_changes` to indicate whether we think the other end
  has everything we have.
* Add `ReadDoc::stats` to obtain basic statistics about a document (number of
  operations and changes)
* Allow configuring the character widths used for the wasm32 target by
  introducing the utf-16 indexing feature flag

# 0.5.11

* Fixed a bug where actor IDs were written incorrectly to the save document
  format rendering it impossible to load the document

# 0.5.10

The primary feature of this release is a set of methods for managing block
markers in rich text. These methods are:

* ReadDoc::{spans, spans_at} which return spans of text grouped by marks and
  separated by block markers
* Transactable::{split_block, join_block, update_block} which allow you to
  create, remove, and update block markers in a text sequence
* Transactable::update_spans, which allows you to update all the block markers
  and text in a text sequence in one go. Analogous to update_text for block
  structure

These methods are not well documented as they have primarily been written to
support the JS implementation. Documentation and examples will follow in future
releases

Other changes:

* Fix a bug where marks which were set to not expand at the end still produced
  splice patches containing the mark when inserting at the end of the mark
* Fix a bug where splicing into the end of a mark which was set to expand did
  not produce patches containing the marks when receiving the change from a
  remote
* Fix a bug where "undeleted" objects were not emitted in patches when patching
  in "reverse" - i.e. when the before heads were topoligically after the after
  heads when calling `diff`

# 0.5.9

* Fix a bug introduced in 0.5.8 which caused an error when loading a saved
  document which contained empty commits
* Improve performance when diffing documents which contain a large number of
  objects

# 0.5.8

* Fix a bug where the logic to rollback a transaction on error could panic
* Fix a bug where marks were calculated incorrectly when viewing a document at
  a particular set of heads (i.e. not the "current" heads)
* Update the `LoadOptions::migrate_strings` logic to no-op if there are no
  strings to convert

# 0.5.7

* Update itertools dependency to 0.12.0
* Fix a bug in `Read::get_marks` which caused it to ignore any heads passed to
  it and always return the latest marks (only relevant if you ever passed
  `Some(_)` as the heads argument of `Read::get_marks(objid, index, heads)`)

# 0.5.6

* Add `Transactable::update_text`, which calculates a diff between the current
  value of a text field and a new value and converts that diff into a set of
  splice operations

# 0.5.5

* Fix a sync protocol backwards compatibility gotcha which caused 0.5.4 peers
  to emit messages which older peers could not understand in some circumstances.

# 0.5.4

* more performance improvements when loading documents with large numbers
  of objects
* modify the sync protocol to send the entire document in the first message if
  the other end has nothing. This dramatically improves the speed of initial
  sync. This is a backwards compatible change.

# 0.5.3

* numerous performance improvements
* Add `ReadDoc::get_marks` to get the marks active at a particular index in a
  sequence
* make `generate_sync_message` always return at least one sync message so that
  even if you are already if the other end has no changes to send you, they
  still tell you that.

# 0.5.2

* Fix a bug where sync messages were not generated even though sync was not
  complete
* Fix a bug where adding a mark to the last character in a text string failed
  to produce a patch
* Add `Automerge::load_with_options` and `AutoCommit::load_with_options` and
  deprecate `Automerge::load_with` and `AutoCommit::load_with`. Add an option
  to convert `ScalarValue::Str` values to `ObjType::Text` on load
* Expose `VerficationMode`

# 0.5.1

* Make `AutoCommit` and `PatchLog` `Send`
* Make `Automerge::load_incremental_log_patches` `pub`

# 0.5.0

* Added `Cursor` for managing references to positions in sequences and text
* Remove `OpObserver` and instead expose a patch based API. Anywhere you
  previously used an `OpObserver` there will now be a method name
  `<method>_log_patches` which accepts a `PatchLog` to add patches to. The
  `PatchLog` can then be turned into a `Vec<Patch>` with
  `Automerge::make_patches`. Also add `AutoCommit::{diff, diff_incremental}`
  for managing the common case of an incrementally updated materialized view.
* Add `Transactable::change_at` for creating a transaction which operates on
  the document as at some heads. Also add `Autocommig::{isolate,integrate}`
  which uses this functionality.
