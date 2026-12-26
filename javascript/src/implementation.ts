import {
  isImmutableString,
  rootProxy,
  validateForBatchInsert,
} from "./proxies.js"
export { isImmutableString, isCounter } from "./proxies.js"
import { STATE } from "./constants.js"

import {
  type AutomergeValue,
  Counter,
  type Cursor,
  type CursorPosition,
  type Mark,
  type MarkSet,
  type MarkRange,
  type MarkValue,
  type MoveCursor,
  type Doc,
  type PatchCallback,
  type Patch,
  type PatchSource,
} from "./types.js"
export {
  type AutomergeValue,
  type Cursor,
  Counter,
  type Doc,
  Int,
  Uint,
  Float64,
  type Mark,
  type MarkSet,
  type MarkRange,
  type MarkValue,
  type MoveCursor,
  type Patch,
  type PatchCallback,
  type ScalarValue,
  type PatchInfo,
  type PatchSource,
} from "./types.js"

import type {
  Automerge,
  API as WasmAPI,
  Actor as ActorId,
  Author,
  Prop,
  ObjID,
  Change,
  ChangeMetadata,
  FragmentMeta,
  Commit,
  Fragment,
  FragmentLevelRange,
  DecodedChange,
  DiffOptions,
  Heads,
  ChangeId,
  ViewPoint,
  WriteFrontier,
  MaterializeValue,
  JsSyncState,
  SyncMessage,
  Span,
  DecodedSyncMessage,
  UpdateSpansConfig,
  SigningRequest,
  SignatureInput,
  SignatureBatchOutcome,
} from "./wasm_types.js"
export type {
  ChangeMetadata,
  FragmentMeta,
  Commit,
  Fragment,
  FragmentLevelRange,
  SigningRequest,
  SignatureInput,
  SignatureInsert,
  SignatureInsertion,
  SignatureBatchOutcome,
  PutPatch,
  DelPatch,
  DiffOptions,
  SpliceTextPatch,
  InsertPatch,
  IncPatch,
  Span,
  SyncMessage,
  UpdateSpansConfig,
  Hash,
  Op,
  SyncHave,
  PatchValue,
  Value,
  CursorPosition,
  MarkPatch,
  UnmarkPatch,
  ConflictPatch,
} from "./wasm_types.js"

/**
 * The low-level interface implemented by the WebAssembly module, as passed to
 * {@link use}.
 *
 * @hidden
 **/
type API = WasmAPI

const _SyncStateSymbol = Symbol("_syncstate")

/**
 * An opaque type tracking the state of sync with a remote peer
 */
type SyncState = JsSyncState & {
  /** @hidden */
  _opaque: typeof _SyncStateSymbol
}

import { ApiHandler, type ChangeToEncode, UseApi } from "./low_level.js"
import { JS_GIT_HEAD } from "./generated/release-info.js"
export {
  initializeWasm,
  initializeBase64Wasm,
  wasmInitialized,
  isWasmInitialized,
} from "./low_level.js"

import { ImmutableString } from "./immutable_string.js"
export { ImmutableString } from "./immutable_string.js"

import {
  type InternalState,
  _state,
  _is_proxy,
  _clear_cache,
  _trace,
  _obj,
  _isOutdated,
  _pinnedAt,
} from "./internal_state.js"

export { applyPatch, applyPatches } from "./apply_patches.js"

import { conflictAt } from "./conflicts.js"

/** Options passed to {@link change}, and {@link emptyChange}
 * @typeParam T - The type of value contained in the document
 */
export type ChangeOptions<T> = {
  /** A message which describes the changes */
  message?: string
  /**
   * The unix timestamp (in seconds) of the change (purely advisory, not used in conflict resolution).
   * When omitted it defaults to the current timestamp. When set to `undefined` no timestamp is used.
   */
  time?: number | undefined
  /** A callback which will be called to notify the caller of any changes to the document */
  patchCallback?: PatchCallback<T>
}

/** Options passed to {@link loadIncremental}, {@link applyChanges}, and {@link receiveSyncMessage}
 * @typeParam T - The type of value contained in the document
 */
export type ApplyOptions<T> = { patchCallback?: PatchCallback<T> }

/**
 * A List is an extended Array that adds the two helper methods `deleteAt` and `insertAt`.
 */
export interface List<T> extends Array<T> {
  /**
   * Insert `args` into the list at `index`, inside a {@link change} callback.
   * Returns the list. See also {@link insertAt}.
   */
  insertAt(index: number, ...args: T[]): List<T>
  /**
   * Delete `numDelete` values, defaulting to 1, starting at `index`, inside a
   * {@link change} callback. Returns the list. See also {@link deleteAt}.
   */
  deleteAt(index: number, numDelete?: number): List<T>
}

/**
 * Function for use in {@link change} which inserts values into a list at a given index
 * @param list - The list to insert into
 * @param index - The index to insert at
 * @param values - The values to insert
 */
export function insertAt<T>(list: T[], index: number, ...values: T[]) {
  if (!_is_proxy(list)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  ;(list as List<T>).insertAt(index, ...values)
}

/**
 * Function for use in {@link change} which deletes values from a list at a given index
 * @param list - The list to delete from
 * @param index - The index of the first value to delete
 * @param numDelete - The number of values to delete, defaults to 1
 */
export function deleteAt<T>(list: T[], index: number, numDelete?: number) {
  if (!_is_proxy(list)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }

  ;(list as List<T>).deleteAt(index, numDelete)
}

/**
 * Function which is called by {@link change} when making changes to a `Doc<T>`
 * @typeParam T - The type of value contained in the document
 *
 * This function may mutate `doc`
 */
export type ChangeFn<T> = (doc: T) => void

/**
 * One entry of the history returned by {@link getHistory}.
 *
 * @hidden
 **/
export interface State<T> {
  /** The change at this point in the history, decoded. */
  change: DecodedChange
  /**
   * The document's value after applying every change up to and including
   * this one. It is computed, by replaying those changes into a new
   * document, each time it is read.
   */
  snapshot: T
}

/**
 * Set the low-level WebAssembly interface that the library calls into.
 *
 * @remarks
 * The library's entry points do this when they load the WebAssembly module
 * (with the `/slim` entry point, {@link initializeWasm} does it), so
 * applications do not normally call it.
 *
 * @hidden
 **/
export function use(api: API) {
  UseApi(api)
}

/**
 * Options to be passed to {@link init} or {@link load}
 * @typeParam T - The type of the value the document contains
 */
export type InitOptions<T> = {
  /**
   * The actor ID to use for this document, a random one will be generated if
   * `null` is passed. In an attested document an actor already bound to a different
   * author than `author` is rejected with a `RangeError` (on `load` and
   * `clone`); an attested document only writes through actors its fixed author
   * owns.
   */
  actor?: ActorId
  /** The author for this document. Required when `attested` is enabled. */
  author?: Author
  /**
   * Require valid attached Ed25519 proofs on incoming history and sign
   * outgoing fragments. An attested document always has a current `author`,
   * whose bytes must form a usable Ed25519 public key.
   */
  attested?: boolean
  freeze?: boolean
  /** A callback which will be called with the initial patch once the document has finished loading */
  patchCallback?: PatchCallback<T>
  /** @hidden */
  unchecked?: boolean
  /** Allow loading a document with missing changes */
  allowMissingChanges?: boolean
  /**
   * @hidden
   * @deprecated Migrate legacy scalar strings explicitly in application code.
   */
  convertImmutableStringsToText?: boolean
  /**
   * Whether the document keeps the hash of every change and names its history
   * by them. Defaults to `true`, or for {@link clone} to the mode of the
   * original.
   *
   * With `false`:
   *
   * - The document loads faster and takes less memory.
   * - Heads are change ids of the form `"seq@actor"`, and heads the document
   *   does not have are an error.
   * - Not everything loaded is checked against its hashes, so data must come
   *   from a source you trust.
   * - {@link save} writes a newer format, which this version and later can
   *   load.
   * - The sync functions and {@link saveBundle} throw.
   *
   * {@link clone} cannot change the mode of a document that masks an author
   * from a change it does not have, and throws.
   *
   * @experimental
   */
  auditMode?: boolean
}

/**
 * Get the low-level WebAssembly document that backs `doc`.
 *
 * @remarks
 * Mutating the returned object bypasses this library's bookkeeping, so the
 * functions in this package may no longer see a consistent document.
 *
 * @hidden
 */
export function getBackend<T>(doc: Doc<T>): Automerge {
  return _state(doc).handle
}

function importOpts<T>(_actor?: ActorId | InitOptions<T>): InitOptions<T> {
  if (typeof _actor === "object") {
    return _actor
  } else {
    return { actor: _actor }
  }
}

/**
 * Get the changes in `state` which are not in the history of `heads`, encoded
 * as binary changes.
 *
 * @remarks
 * Pass an empty array of heads to get every change. The result can be
 * applied to another document with {@link applyChanges}.
 *
 * @param state - The document to get changes from
 * @param heads - The heads the recipient already has
 */
export function getChangesSince<T>(state: Doc<T>, heads: Heads): Change[] {
  const n = _state(state)
  return n.handle.getChanges(heads)
}

/**
 * Like {@link getChangesSince}, but returns the metadata of each change (its
 * hash, actor, dependencies, message, time and so on) rather than the encoded
 * change.
 *
 * @param state - The document to get changes from
 * @param heads - The heads to get changes since
 */
export function getChangesMetaSince<T>(
  state: Doc<T>,
  heads: Heads,
): ChangeMetadata[] {
  const n = _state(state)
  return n.handle.getChangesMeta(heads)
}

/**
 * The view point to read `doc` at, which may be a nested object. Every object
 * of a view reads at the view's view point. A nested object of any other
 * document may be shared with later versions of it, so it reads the latest
 * document rather than where its state was superseded.
 */
function readViewPoint<T>(
  doc: Doc<T>,
  state: InternalState<T>,
): ViewPoint | undefined {
  return _obj(doc) === "_root" ? _pinnedAt(state) : state.viewedAt
}

function cursorToIndex<T>(
  state: InternalState<T>,
  value: string,
  index: number | Cursor,
  at?: ViewPoint,
): number {
  if (typeof index == "string") {
    if (/^-?[0-9]+@[0-9a-zA-Z]+$|^[se]$/.test(index)) {
      return state.handle.getCursorPosition(value, index, at)
    } else {
      throw new RangeError("index must be a number or cursor")
    }
  } else {
    return index
  }
}

/**
 * Create a new automerge document
 *
 * @typeParam T - The type of value contained in the document. This will be the
 *     type that is passed to the change closure in {@link change}
 * @param _opts - Either an actorId or an {@link InitOptions} (which may
 *     contain an actorId). If this is null the document will be initialised with a
 *     random actor ID
 */
export function init<T>(_opts?: ActorId | InitOptions<T>): Doc<T> {
  const opts = importOpts(_opts)
  const freeze = !!opts.freeze
  const patchCallback = opts.patchCallback
  const actor = opts.actor
  // The author is fixed at construction in both modes.
  const handle = ApiHandler.create({
    actor,
    auditMode: opts.auditMode,
    attested: opts.attested,
    author: opts.author,
  })
  handle.enableFreeze(!!opts.freeze)
  registerDatatypes(handle)
  const doc = handle.materialize("/", undefined, {
    handle,
    viewedAt: undefined,
    freeze,
    patchCallback,
  }) as Doc<T>
  return doc
}

/**
 * Make an immutable view of an automerge document as at `heads`
 *
 * @remarks
 * The document returned from this function cannot be passed to {@link change}.
 * This is because it shares the same underlying memory as `doc`, but it is
 * consequently a very cheap copy.
 *
 * Note that this function will throw an error if any of the hashes in `heads`
 * are not in the document.
 *
 * Every read through the view (including {@link toJS}, {@link spans},
 * {@link marks}, {@link marksAt}, {@link block}, {@link getConflicts},
 * {@link getObjectId}, {@link getCursor} and {@link getCursorPosition}) is at
 * `at`, and keeps showing the same document after a later {@link maskAuthor}
 * or {@link revealAuthor}.
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document to create a view of
 * @param at - The heads, or {@link ViewPoint}, to create a view at. Bare
 *   heads, or a view point without a write-frontier, read under the
 *   write-frontier of `doc`.
 */
export function view<T>(doc: Doc<T>, at: Heads | ViewPoint): Doc<T> {
  const state = _state(doc)
  const handle = state.handle
  const viewPoint = resolveViewPoint(state, at)
  // The patches cached for `diff` were computed under the write-frontier of
  // `doc`, so they only hold for a view that shares it.
  const docViewPoint = _pinnedAt(state) ?? handle.getViewPoint()
  const mostRecentPatch = equalsWriteFrontier(
    viewPoint.writeFrontier ?? {},
    docViewPoint.writeFrontier ?? {},
  )
    ? state.mostRecentPatch
    : { before: undefined, after: undefined, patches: [] }
  return state.handle.materialize("/", viewPoint, {
    ...state,
    handle,
    viewedAt: viewPoint,
    supersededAt: undefined,
    mostRecentPatch,
  }) as Doc<T>
}

/**
 * Make a full writable copy of an automerge document
 *
 * @remarks
 * Unlike {@link view} this function makes a full copy of the memory backing
 * the document and can thus be passed to {@link change}. It also generates a
 * new actor ID so that changes made in the new document do not create duplicate
 * sequence numbers with respect to the old document. If you need control over
 * the actor ID which is generated you can pass the actor ID as the second
 * argument
 *
 * The local author is fixed per document and the requested
 * actor is checked against it: an actor whose history was recorded under a
 * different named or anonymous identity is rejected with a `RangeError` before the copy is made,
 * so one author can never continue another author's chain. Actors already
 * owned by the same author, and brand-new actors, are accepted as before.
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document to clone
 * @param _opts - Either an actor ID to use for the new doc or an {@link InitOptions}
 */
export function clone<T>(
  doc: Doc<T>,
  _opts?: ActorId | InitOptions<T>,
): Doc<T> {
  const state = _state(doc)
  // A view or a superseded document is copied at its whole view point, so
  // the clone reads under the same write-frontier.
  const at = _pinnedAt(state)
  const opts = importOpts(_opts)
  if (opts.attested !== undefined) {
    throw new RangeError(
      "Attestation is fixed when a document is created and inherited by clones",
    )
  }
  if (opts.auditMode !== undefined && typeof opts.auditMode !== "boolean") {
    throw new RangeError("auditMode option must be a boolean")
  }
  // A clone inherits the author unless one is requested. A new author goes
  // through the guarded full fork: in an attested document a different author is
  // permitted only when no local change is unpublished, and a signed
  // historical view cannot be cloned at all (historical forks are
  // unsupported there). Unattested historical views keep their semantics: fork
  // the view first, then take the authored full fork of that copy.
  let handle
  if (typeof opts.author == "string") {
    if (at !== undefined) {
      const historical = state.handle.fork(undefined, at)
      try {
        handle = historical.forkWithAuthor(opts.author, opts.actor)
      } finally {
        historical.free()
      }
    } else {
      handle = state.handle.forkWithAuthor(opts.author, opts.actor)
    }
  } else {
    handle = state.handle.fork(opts.actor, at)
  }
  if (opts.auditMode !== undefined) {
    try {
      handle.enableAuditMode(opts.auditMode)
    } catch (e) {
      handle.free()
      throw e
    }
  }
  handle.updateDiffCursor()

  // A clone has its own handle and is writable, even when cloned from a view.
  // Writes such as `change` reject an outdated state, so leave out where the
  // source was viewed or superseded.
  const { viewedAt: _viewedAt, supersededAt: _supersededAt, ...current } = state
  current.patchCallback = opts.patchCallback
  return handle.applyPatches(doc, { ...current, viewedAt: undefined, handle })
}

/**
 * Return a copy of an Automerge document with its private data anonymized.
 *
 * The complete change history is retained, but actor IDs, map keys, mark names,
 * scalar values, change metadata, and extra bytes are replaced. The resulting
 * document still exposes structural information including its change graph,
 * object and value types, collection sizes, string lengths, and whitespace.
 * Review the result before publishing it.
 *
 * Write-frontiers do not apply: the copy has no authors to mask, so it holds
 * every change up to the heads of `doc`, including those of masked authors.
 *
 * The returned document has an unknown schema because its map keys and values
 * no longer correspond to those of the input document.
 *
 * This is a diagnostic transformation, not a mode conversion. The copy is
 * always a new **unattested** document: its change hashes are rewritten, and it
 * carries no authors, signatures, publication state or signing requests, even
 * when `doc` is an attested document. It therefore has no signature or
 * publication guarantee and cannot be merged or loaded into an attested
 * document. `doc` itself is unchanged, unpublished drafts included.
 */
export function anonymize<T>(doc: Doc<T>): Doc<Record<string, unknown>> {
  const state = _state(doc)
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.anonymize cannot be nested")
  }
  let source = state.handle
  let temporarySource = false
  const at = _pinnedAt(state)
  if (at !== undefined) {
    source = state.handle.fork(undefined, at.heads)
    temporarySource = true
  }

  let handle: Automerge
  try {
    handle = source.anonymize()
  } finally {
    if (temporarySource) {
      source.free()
    }
  }

  handle.enableFreeze(state.freeze)
  return handle.materialize("/", undefined, {
    handle,
    viewedAt: undefined,
    freeze: state.freeze,
  }) as Doc<Record<string, unknown>>
}

/** Explicity free the memory backing a document. Note that this is note
 * necessary in environments which support
 * [`FinalizationRegistry`](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/FinalizationRegistry)
 */
export function free<T>(doc: Doc<T>) {
  return _state(doc).handle.free()
}

/**
 * Create an automerge document from a POJO
 *
 * @param initialState - The initial state which will be copied into the document
 * @typeParam T - The type of the value passed to `from` _and_ the type the resulting document will contain
 * @typeParam actor - The actor ID of the resulting document, if this is null a random actor ID will be used
 *
 * @example
 * ```
 * const doc = automerge.from({
 *     tasks: [
 *         {description: "feed dogs", done: false}
 *     ]
 * })
 * ```
 */
export function from<T extends Record<string, unknown>>(
  initialState: T | Doc<T>,
  _opts?: ActorId | InitOptions<T>,
): Doc<T> {
  if (typeof initialState !== "object" || Array.isArray(initialState)) {
    initialState = Object.assign({}, initialState)
  }

  validateForBatchInsert(initialState, null, [])

  const doc = init<T>(_opts)
  return _change(doc, "from", {}, d => {
    _state(doc).handle.initRootFromHydrate(initialState)
    return d
  }).newDoc
}

/**
 * Update the contents of an automerge document
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document to update
 * @param options - Either a message, an {@link ChangeOptions}, or a {@link ChangeFn}
 * @param callback - A `ChangeFn` to be used if `options` was a `string`
 *
 * Note that if the second argument is a function it will be used as the `ChangeFn` regardless of what the third argument is.
 *
 * @example A simple change
 * ```
 * let doc1 = automerge.init()
 * doc1 = automerge.change(doc1, d => {
 *     d.key = "value"
 * })
 * assert.equal(doc1.key, "value")
 * ```
 *
 * @example A change with a message
 *
 * ```
 * doc1 = automerge.change(doc1, "add another value", d => {
 *     d.key2 = "value2"
 * })
 * ```
 *
 * @example A change with a message and a timestamp
 *
 * ```
 * doc1 = automerge.change(doc1, {message: "add another value", time: 1640995200}, d => {
 *     d.key2 = "value2"
 * })
 * ```
 *
 * @example responding to a patch callback
 * ```
 * let patchedPath
 * let patchCallback = patch => {
 *    patchedPath = patch.path
 * }
 * doc1 = automerge.change(doc1, {message: "add another value", time: 1640995200, patchCallback}, d => {
 *     d.key2 = "value2"
 * })
 * assert.equal(patchedPath, ["key2"])
 * ```
 */
export function change<T>(
  doc: Doc<T>,
  options: string | ChangeOptions<T> | ChangeFn<T>,
  callback?: ChangeFn<T>,
): Doc<T> {
  if (typeof options === "function") {
    return _change(doc, "change", {}, options).newDoc
  } else if (typeof callback === "function") {
    if (typeof options === "string") {
      options = { message: options }
    }
    return _change(doc, "change", options, callback).newDoc
  } else {
    throw RangeError("Invalid args for change")
  }
}

/**
 * The type returned from {@link changeAt}
 */
export type ChangeAtResult<T> = {
  /** The updated document **/
  newDoc: Doc<T>
  /**
   * The heads resulting from the change
   *
   * @remarks
   * Note that this is _not_ the same as the heads of `newDoc`. The newly created
   * change will be added to the history of `newDoc` as if it was _concurrent_
   * with whatever the heads of the document were at the time of the change.
   * This means that `newHeads` will be the same as the heads of a fork of
   * `newDoc` at the given heads to which the change was applied.
   *
   * This field will be `null` if no change was made
   */
  newHeads: Heads | null
}

/**
 * Make a change to the document as it was at a particular point in history
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document to update
 * @param scope - The heads representing the point in history to make the change
 * @param options - Either a message or a {@link ChangeOptions} for the new change
 * @param callback - A `ChangeFn` to be used if `options` was a `string`
 *
 * @remarks
 * This function is similar to {@link change} but allows you to make changes to
 * the document as if it were at a particular point in time. To understand this
 * imagine a document created with the following history:
 *
 * ```ts
 * let doc = automerge.from({..})
 * doc = automerge.change(doc, () => {...})
 *
 * const heads = automerge.getHeads(doc)
 *
 * // fork the document make a change
 * let fork = automerge.clone(doc)
 * fork = automerge.change(fork, () => {...})
 * const headsOnFork = automerge.getHeads(fork)
 *
 * // make a change on the original doc
 * doc = automerge.change(doc, () => {...})
 * const headsOnOriginal = automerge.getHeads(doc)
 *
 * // now merge the changes back to the original document
 * doc = automerge.merge(doc, fork)
 *
 * // The heads of the document will now be (headsOnFork, headsOnOriginal)
 * ```
 *
 * {@link changeAt} produces an equivalent history, but without having to
 * create a fork of the document. In particular the `newHeads` field of the
 * returned {@link ChangeAtResult} will be the same as `headsOnFork`.
 *
 * Why would you want this? It's typically used in conjunction with {@link diff}
 * to reconcile state which is managed concurrently with the document. For
 * example, if you have a text editor component which the user is modifying
 * and you can't send the changes to the document synchronously you might follow
 * a workflow like this:
 *
 * * On initialization save the current heads of the document in the text editor state
 * * Every time the user makes a change record the change in the text editor state
 *
 * Now from time to time reconcile the editor state and the document
 * * Load the last saved heads from the text editor state, call them `oldHeads`
 * * Apply all the unreconciled changes to the document using `changeAt(doc, oldHeads, ...)`
 * * Get the diff from the resulting document to the current document using {@link diff}
 *   passing the {@link ChangeAtResult.newHeads} as the `before` argument and the
 *   heads of the entire document as the `after` argument.
 * * Apply the diff to the text editor state
 * * Save the current heads of the document in the text editor state
 */
export function changeAt<T>(
  doc: Doc<T>,
  scope: Heads,
  options: string | ChangeOptions<T> | ChangeFn<T>,
  callback?: ChangeFn<T>,
): ChangeAtResult<T> {
  if (typeof options === "function") {
    return _change(doc, "changeAt", {}, options, scope)
  } else if (typeof callback === "function") {
    if (typeof options === "string") {
      options = { message: options }
    }
    return _change(doc, "changeAt", options, callback, scope)
  } else {
    throw RangeError("Invalid args for changeAt")
  }
}

function progressDocument<T>(
  doc: Doc<T>,
  source: PatchSource,
  viewPoint: ViewPoint | null,
  callback?: PatchCallback<T>,
): Doc<T> {
  if (viewPoint == null) {
    return doc
  }
  const state = _state(doc)
  const nextState = { ...state, supersededAt: undefined }
  // Freeze the superseded document at its whole view point, before the patch
  // callback reads it as `before`. With only its heads it would read under the
  // latest document's write-frontier.
  state.supersededAt = viewPoint

  const { value: nextDoc, patches } = state.handle.applyAndReturnPatches(
    doc,
    nextState,
  )

  if (patches.length > 0) {
    if (callback != null) {
      callback(patches, { before: doc, after: nextDoc, source })
    }

    const newState = _state(nextDoc)

    newState.mostRecentPatch = {
      // The patches start where `doc` is left, which is `viewPoint`.
      before: viewPoint.heads,
      after: newState.handle.getHeads(),
      patches,
    }
  }

  return nextDoc
}

// Track active change callbacks by handle so captured roots and aliases cannot
// bypass the proxy checks on document-level operations.
const activeChanges = new WeakSet<Automerge>()

function _change<T>(
  doc: Doc<T>,
  source: PatchSource,
  options: ChangeOptions<T>,
  callback: ChangeFn<T>,
  scope?: Heads,
): { newDoc: Doc<T>; newHeads: Heads | null } {
  if (typeof callback !== "function") {
    throw new RangeError("invalid change function")
  }

  const state = _state(doc)

  if (doc === undefined || state === undefined) {
    throw new RangeError("must be the document root")
  }
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an outdated document.  Use Automerge.clone() if you wish to make a writable copy.",
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }
  // `doc` stays at its own view point, even when the change is at `scope`.
  const before = state.handle.getViewPoint()
  if (scope && headsEqual(scope, before.heads)) {
    scope = undefined
  }
  if (scope) {
    state.handle.isolate(scope)
  }
  if (!("time" in options)) {
    options.time = Math.floor(Date.now() / 1000)
  }
  let newHead: string | null
  try {
    state.supersededAt = before
    const root: T = rootProxy(state.handle)
    activeChanges.add(state.handle)
    try {
      callback(root)
    } finally {
      activeChanges.delete(state.handle)
    }
    if (state.handle.pendingOps() === 0) {
      state.supersededAt = undefined
      if (scope) {
        state.handle.integrate()
      }
      return {
        newDoc: doc,
        newHeads: null,
      }
    }
    newHead = state.handle.commit(options.message, options.time)
    state.handle.integrate()
  } catch (e) {
    state.supersededAt = undefined
    state.handle.rollback()
    throw e
  }
  // The change is committed, so `doc` stays superseded even if the patch
  // callback throws.
  return {
    newDoc: progressDocument(
      doc,
      source,
      before,
      options.patchCallback || state.patchCallback,
    ),
    newHeads: newHead != null ? [newHead] : null,
  }
}

/**
 * Make a change to a document which does not modify the document
 *
 * @param doc - The doc to add the empty change to
 * @param options - Either a message or a {@link ChangeOptions} for the new change
 *
 * Why would you want to do this? One reason might be that you have merged
 * changes from some other peers and you want to generate a change which
 * depends on those merged changes so that you can sign the new change with all
 * of the merged changes as part of the new change.
 */
export function emptyChange<T>(
  doc: Doc<T>,
  options: string | ChangeOptions<T> | void,
) {
  if (options === undefined) {
    options = {}
  }
  if (typeof options === "string") {
    options = { message: options }
  }
  if (!("time" in options)) {
    options.time = Math.floor(Date.now() / 1000)
  }

  const state = _state(doc)

  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an outdated document.  Use Automerge.clone() if you wish to make a writable copy.",
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }

  const before = state.handle.getViewPoint()
  state.handle.emptyChange(options.message, options.time)
  return progressDocument(doc, "emptyChange", before)
}

/**
 * Load an automerge document from a compressed document produce by {@link save}
 *
 * @typeParam T - The type of the value which is contained in the document.
 *                Note that no validation is done to make sure this type is in
 *                fact the type of the contained value so be a bit careful
 * @param data  - The compressed document
 * @param _opts - Either an actor ID or some {@link InitOptions}, if the actor
 *                ID is null a random actor ID will be created
 *
 * Note that `load` will throw an error if passed incomplete content (for
 * example if you are receiving content over the network and don't know if you
 * have the complete document yet). If you need to handle incomplete content use
 * {@link init} followed by {@link loadIncremental}.
 */
export function load<T>(
  data: Uint8Array,
  _opts?: ActorId | InitOptions<T>,
): Doc<T> {
  const opts = importOpts(_opts)
  if (opts.patchCallback) {
    return loadIncremental(init(opts), data)
  }
  const actor = opts.actor
  const patchCallback = opts.patchCallback
  const unchecked = opts.unchecked || false
  const allowMissingDeps = opts.allowMissingChanges || false
  const convertImmutableStringsToText =
    opts.convertImmutableStringsToText || false
  const handle = ApiHandler.load(data, {
    actor,
    unchecked,
    allowMissingDeps,
    convertImmutableStringsToText,
    auditMode: opts.auditMode,
    attested: opts.attested,
    author: opts.author,
  })
  handle.enableFreeze(!!opts.freeze)
  registerDatatypes(handle)
  const doc = handle.materialize("/", undefined, {
    handle,
    viewedAt: undefined,
    patchCallback,
  }) as Doc<T>
  return doc
}

/**
 * Load changes produced by {@link saveIncremental}, or partial changes
 *
 * @typeParam T - The type of the value which is contained in the document.
 *                Note that no validation is done to make sure this type is in
 *                fact the type of the contained value so be a bit careful
 * @param data  - The compressedchanges
 * @param opts  - an {@link ApplyOptions}
 *
 * This function is useful when staying up to date with a connected peer.
 * Perhaps the other end sent you a full compresed document which you loaded
 * with {@link load} and they're sending you the result of
 * {@link getLastLocalChange} every time they make a change.
 *
 * Note that this function will succesfully load the results of {@link save} as
 * well as {@link getLastLocalChange} or any other incremental change.
 */
export function loadIncremental<T>(
  doc: Doc<T>,
  data: Uint8Array,
  opts?: ApplyOptions<T>,
): Doc<T> {
  if (!opts) {
    opts = {}
  }
  const state = _state(doc)
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an out of date document - set at: " + _trace(doc),
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }
  const before = state.handle.getViewPoint()
  state.handle.loadIncremental(data)
  return progressDocument(
    doc,
    "loadIncremental",
    before,
    opts.patchCallback || state.patchCallback,
  )
}

/**
 * Create binary save data to be appended to a save file or fed into {@link loadIncremental}
 *
 * @typeParam T - The type of the value which is contained in the document.
 *                Note that no validation is done to make sure this type is in
 *                fact the type of the contained value so be a bit careful
 *
 * This function is useful for incrementally saving state.  The data can be appended to a
 * automerge save file, or passed to a document replicating its state.
 *
 */
export function saveIncremental<T>(doc: Doc<T>): Uint8Array {
  const state = _state(doc)
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an out of date document - set at: " + _trace(doc),
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }
  return state.handle.saveIncremental()
}

/**
 * Export the contents of a document to a compressed format
 *
 * @param doc - The doc to save
 *
 * The returned bytes can be passed to {@link load} or {@link loadIncremental}
 */
export function save<T>(doc: Doc<T>): Uint8Array {
  return _state(doc).handle.save()
}

/**
 * Options passed to {@link maskAuthor} and {@link revealAuthor}.
 *
 * @remarks
 * `patchCallback` is called with the patches describing how the document's
 * view changed. If it is not given, the document's own patch callback, if
 * any, is used.
 *
 * @typeParam T - The type of value contained in the document
 */
export type WriteFrontierOptions<T> = { patchCallback?: PatchCallback<T> }

/** Mask all changes by `author` after `heads` from the document view. */
export function maskAuthor<T>(
  doc: Doc<T>,
  author: string,
  heads: Heads,
  opts: WriteFrontierOptions<T> = {},
): Doc<T> {
  return applyVisibilityMutation(doc, "maskAuthor", opts, handle =>
    handle.maskAuthor(author, heads),
  )
}

/**
 * Whether `author` is currently masked in this document's view, e.g. so an
 * application can disable editing for a masked local author.
 */
export function isAuthorMasked<T>(doc: Doc<T>, author: string): boolean {
  return _state(doc).handle.isAuthorMasked(author)
}

/** Remove a view-local write-frontier for `author`. */
export function revealAuthor<T>(
  doc: Doc<T>,
  author: string,
  opts: WriteFrontierOptions<T> = {},
): Doc<T> {
  return applyVisibilityMutation(doc, "revealAuthor", opts, handle =>
    handle.revealAuthor(author),
  )
}

function applyVisibilityMutation<T>(
  doc: Doc<T>,
  source: "maskAuthor" | "revealAuthor",
  opts: WriteFrontierOptions<T>,
  mutate: (handle: Automerge) => void,
): Doc<T> {
  const state = _state(doc)
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an outdated document.  Use Automerge.clone() if you wish to make a writable copy.",
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError(
      "Calls to Automerge.maskAuthor/revealAuthor cannot be nested inside a change callback",
    )
  }

  const before = state.handle.getViewPoint()
  mutate(state.handle)
  const next = progressDocument(
    doc,
    source,
    before,
    opts.patchCallback || state.patchCallback,
  )
  // A write-frontier changes the visibility of historical states without moving
  // the heads, so any cached historical diff is now invalid.
  _state(next).mostRecentPatch = {
    before: undefined,
    after: undefined,
    patches: [],
  }
  return next
}

/**
 * Merge `remote` into `local`
 * @typeParam T - The type of values contained in each document
 * @param local - The document to merge changes into
 * @param remote - The document to merge changes from
 *
 * @returns - The merged document
 *
 * Often when you are merging documents you will also need to clone them. Both
 * arguments to `merge` are frozen after the call so you can no longer call
 * mutating methods (such as {@link change}) on them. The symtom of this will be
 * an error which says "Attempting to change an out of date document". To
 * overcome this call {@link clone} on the argument before passing it to {@link
 * merge}.
 *
 * Between two attested documents only `remote`'s *published* history (with its
 * complete proofs) is merged; `remote`'s unpublished drafts are left out and
 * `local`'s own drafts are kept. Merging an attested document with an unattested
 * one throws in either direction before anything is changed.
 */
export function merge<T>(local: Doc<T>, remote: Doc<T>): Doc<T> {
  const localState = _state(local)
  const remoteState = _state(remote)
  if (
    _is_proxy(local) ||
    _is_proxy(remote) ||
    activeChanges.has(localState.handle) ||
    activeChanges.has(remoteState.handle)
  ) {
    throw new RangeError("Merge cannot run inside an active change callback")
  }

  if (_isOutdated(localState)) {
    throw new RangeError(
      "Attempting to change an out of date document - set at: " + _trace(local),
    )
  }
  const before = localState.handle.getViewPoint()
  localState.handle.merge(remoteState.handle)
  return progressDocument(local, "merge", before, localState.patchCallback)
}

/**
 * Get the actor ID associated with the document
 */
export function getActorId<T>(doc: Doc<T>): ActorId {
  const state = _state(doc)
  return state.handle.getActorId()
}

/**
 * Get the author of this document, which is attributed with the changes it
 * makes, or `null` if it has none.
 *
 * @remarks
 * The author is set with the `author` option of {@link init}, {@link from},
 * {@link load} or {@link clone}, and does not change for the lifetime of the
 * document.
 */
export function getAuthor<T>(doc: Doc<T>): Author | null {
  const state = _state(doc)
  return state.handle.getAuthor()
}

/**
 * Get every author known to this document, including authors of changes
 * merged in from other documents.
 */
export function getAuthors<T>(doc: Doc<T>): Author[] {
  const state = _state(doc)
  return state.handle.getAuthors()
}

/**
 * Get the author that `actor` belongs to, or `null` if the actor has no
 * author in this document.
 *
 * @param doc - The document
 * @param actor - The actor ID, as returned by {@link getActorId}
 */
export function getAuthorForActor<T>(
  doc: Doc<T>,
  actor: ActorId,
): Author | null {
  const state = _state(doc)
  return state.handle.getAuthorForActor(actor)
}

/**
 * Get the actor IDs this document has seen for `author`.
 *
 * @param doc - The document
 * @param author - The author to look up
 */
export function getActorsForAuthor<T>(doc: Doc<T>, author: Author): ActorId[] {
  const state = _state(doc)
  return state.handle.getActorsForAuthor(author)
}

/**
 * The type of conflicts for particular key or index
 *
 * Maps and sequences in automerge can contain conflicting values for a
 * particular key or index. In this case {@link getConflicts} can be used to
 * obtain a `Conflicts` representing the multiple values present for the property
 *
 * A `Conflicts` is a map from a unique (per property or index) key to one of
 * the possible conflicting values for the given property.
 */
type Conflicts = { [key: string]: AutomergeValue }

/**
 * Get the conflicts associated with a property
 *
 * The values of properties in a map in automerge can be conflicted if there
 * are concurrent "put" operations to the same key. Automerge chooses one value
 * arbitrarily (but deterministically, any two nodes who have the same set of
 * changes will choose the same value) from the set of conflicting values to
 * present as the value of the key.
 *
 * Sometimes you may want to examine these conflicts, in this case you can use
 * {@link getConflicts} to get the conflicts for the key.
 *
 * @example
 * ```
 * import * as automerge from "@automerge/automerge"
 *
 * type Profile = {
 *     pets: Array<{name: string, type: string}>
 * }
 *
 * let doc1 = automerge.init<Profile>("aaaa")
 * doc1 = automerge.change(doc1, d => {
 *     d.pets = [{name: "Lassie", type: "dog"}]
 * })
 * let doc2 = automerge.init<Profile>("bbbb")
 * doc2 = automerge.merge(doc2, automerge.clone(doc1))
 *
 * doc2 = automerge.change(doc2, d => {
 *     d.pets[0].name = "Beethoven"
 * })
 *
 * doc1 = automerge.change(doc1, d => {
 *     d.pets[0].name = "Babe"
 * })
 *
 * const doc3 = automerge.merge(doc1, doc2)
 *
 * // Note that here we pass `doc3.pets`, not `doc3`
 * let conflicts = automerge.getConflicts(doc3.pets[0], "name")
 *
 * // The two conflicting values are the keys of the conflicts object
 * assert.deepEqual(Object.values(conflicts), ["Babe", Beethoven"])
 * ```
 */
export function getConflicts<T>(
  doc: Doc<T>,
  prop: Prop,
): Conflicts | undefined {
  const state = _state(doc, false)
  const objectId = _obj(doc)
  if (objectId != null) {
    const withinChangeCallback = _is_proxy(doc)
    return conflictAt(
      state.handle,
      objectId,
      prop,
      withinChangeCallback,
      readViewPoint(doc, state),
    )
  } else {
    return undefined
  }
}

/**
 * Get the binary representation of the last change which was made to this doc
 *
 * This is most useful when staying in sync with other peers, every time you
 * make a change locally via {@link change} you immediately call {@link
 * getLastLocalChange} and send the result over the network to other peers.
 */
export function getLastLocalChange<T>(doc: Doc<T>): Change | undefined {
  const state = _state(doc)
  return state.handle.getLastLocalChange() || undefined
}

/**
 * Return the object ID of an arbitrary javascript value
 *
 * This is useful to determine if something is actually an automerge document,
 * if `doc` is not an automerge document this will return null.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export function getObjectId(doc: any, prop?: Prop): ObjID | null {
  if (prop) {
    const state = _state(doc, false)
    const objectId = _obj(doc)
    if (!state || !objectId) {
      return null
    }
    return state.handle.get(objectId, prop, readViewPoint(doc, state)) as ObjID
  } else {
    return _obj(doc)
  }
}

/**
 * Get the changes which are in `newState` but not in `oldState`. The returned
 * changes can be loaded in `oldState` via {@link applyChanges}.
 *
 * Note that this will crash if there are changes in `oldState` which are not in `newState`.
 */
export function getChanges<T>(oldState: Doc<T>, newState: Doc<T>): Change[] {
  const n = _state(newState)
  return n.handle.getChanges(getHeads(oldState))
}

/**
 * Get all the changes in a document
 *
 * This is different to {@link save} because the output is an array of changes
 * which can be individually applied via {@link applyChanges}
 *
 */
export function getAllChanges<T>(doc: Doc<T>): Change[] {
  const state = _state(doc)
  return state.handle.getChanges([])
}

/**
 * Apply changes received from another document
 *
 * `doc` will be updated to reflect the `changes`. If there are changes which
 * we do not have dependencies for yet those will be stored in the document and
 * applied when the depended on changes arrive.
 *
 * You can use the {@link ApplyOptions} to pass a patchcallback which will be
 * informed of any changes which occur as a result of applying the changes
 *
 */
export function applyChanges<T>(
  doc: Doc<T>,
  changes: Change[],
  opts?: ApplyOptions<T>,
): [Doc<T>] {
  const state = _state(doc)
  if (!opts) {
    opts = {}
  }
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an outdated document.  Use Automerge.clone() if you wish to make a writable copy.",
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }
  const before = state.handle.getViewPoint()
  state.handle.applyChanges(changes)
  return [
    progressDocument(
      doc,
      "applyChanges",
      before,
      opts.patchCallback || state.patchCallback,
    ),
  ]
}

/**
 * Get the history of `doc` as a list of states, one per change, in the order
 * of {@link getAllChanges}.
 *
 * @remarks
 * Each state's `snapshot` replays the history into a new document when it is
 * read, so reading many snapshots of a long history is slow.
 *
 * @hidden
 */
export function getHistory<T>(doc: Doc<T>): State<T>[] {
  const history = getAllChanges(doc)
  return history.map((change, index) => ({
    get change() {
      return decodeChange(change)
    },
    get snapshot() {
      const [state] = applyChanges(init(), history.slice(0, index + 1))
      return <T>state
    },
  }))
}

/**
 * Create a set of patches representing the change from one view point to another.
 *
 * Each of `before` and `after` may be bare heads or a {@link ViewPoint}.
 * Bare heads, or a view point without a write-frontier, read under the
 * write-frontier of `doc`. A view point with a write-frontier can read the
 * document under a different one.
 *
 * To get a snapshot of a document's view point, along with its write-frontier,
 * use {@link getViewPoint} or {@link viewAt}.
 *
 * If either of the heads are missing from the document the returned set of patches will be empty
 */
export function diff(
  doc: Doc<unknown>,
  before: Heads | ViewPoint,
  after: Heads | ViewPoint,
): Patch[] {
  checkViewPoint(before, "before")
  checkViewPoint(after, "after")
  const state = _state(doc)
  if (
    state.mostRecentPatch &&
    Array.isArray(before) &&
    Array.isArray(after) &&
    equals(state.mostRecentPatch.before, before) &&
    equals(state.mostRecentPatch.after, after)
  ) {
    return state.mostRecentPatch.patches
  }
  return state.handle.diff(
    resolveViewPoint(state, before, "before"),
    resolveViewPoint(state, after, "after"),
  )
}

/**
 * Create a set of patches representing the change from one set of heads to another at a given path
 * @experimental
 * @param doc - The document to update
 * @param path - path of the object to diff, followed at `after`, or at `before`
 *               if it names nothing at `after`
 * @param before - before Heads for the diff
 * @param after - after Heads for the diff
 * @param opts - Options is `{ recursive: bool }` to diff sub objects as well. Default is true
 *
 * This is an experimental API
 */
export function diffPath(
  doc: Doc<unknown>,
  path: Prop[],
  before: Heads | ViewPoint,
  after: Heads | ViewPoint,
  opts?: DiffOptions,
): Patch[] {
  checkViewPoint(before, "before")
  checkViewPoint(after, "after")
  const state = _state(doc)
  const objPath = absoluteObjPath(doc, path, "diff")
  return state.handle.diffPath(
    objPath,
    resolveViewPoint(state, before, "before"),
    resolveViewPoint(state, after, "after"),
    opts,
  )
}

function headsEqual(heads1: Heads, heads2: Heads): boolean {
  if (heads1.length !== heads2.length) {
    return false
  }
  for (let i = 0; i < heads1.length; i++) {
    if (heads1[i] !== heads2[i]) {
      return false
    }
  }
  return true
}

function checkViewPoint(at: Heads | ViewPoint, fieldname: string) {
  if (Array.isArray(at)) return
  if (!isObject(at) || !Array.isArray((at as ViewPoint).heads)) {
    throw new Error(
      `invalid ${fieldname}: must be an array of heads or a view point`,
    )
  }
}

/** The heads of a {@link ViewPoint}, or of bare heads. */
function viewPointHeads(at: Heads | ViewPoint): Heads {
  return Array.isArray(at) ? at : at.heads
}

/**
 * Compare two values for deep equality: objects are equal when they have the
 * same keys with equal values, and anything else is compared with `===`.
 *
 * @hidden
 */
// FIXME : no tests
// FIXME can we just use deep equals now?
export function equals(val1: unknown, val2: unknown): boolean {
  if (!isObject(val1) || !isObject(val2)) return val1 === val2
  const keys1 = Object.keys(val1).sort(),
    keys2 = Object.keys(val2).sort()
  if (keys1.length !== keys2.length) return false
  for (let i = 0; i < keys1.length; i++) {
    if (keys1[i] !== keys2[i]) return false
    if (!equals(val1[keys1[i]], val2[keys2[i]])) return false
  }
  return true
}

/**
 * encode a {@link SyncState} into binary to send over the network
 *
 * @group sync
 * */
export function encodeSyncState(state: SyncState): Uint8Array {
  const sync = ApiHandler.importSyncState(state)
  const result = ApiHandler.encodeSyncState(sync)
  sync.free()
  return result
}

/**
 * Decode some binary data into a {@link SyncState}
 *
 * @group sync
 */
export function decodeSyncState(state: Uint8Array): SyncState {
  const sync = ApiHandler.decodeSyncState(state)
  const result = ApiHandler.exportSyncState(sync)
  sync.free()
  return result as SyncState
}

/**
 * Generate a sync message to send to the peer represented by `inState`
 * @param doc - The doc to generate messages about
 * @param inState - The {@link SyncState} representing the peer we are talking to
 *
 * @group sync
 *
 * @returns An array of `[newSyncState, syncMessage | null]` where
 * `newSyncState` should replace `inState` and `syncMessage` should be sent to
 * the peer if it is not null. If `syncMessage` is null then we are up to date.
 */
export function generateSyncMessage<T>(
  doc: Doc<T>,
  inState: SyncState,
): [SyncState, SyncMessage | null] {
  const state = _state(doc)
  const syncState = ApiHandler.importSyncState(inState)
  const message = state.handle.generateSyncMessage(syncState)
  const outState = ApiHandler.exportSyncState(syncState) as SyncState
  return [outState, message]
}

/**
 * Update a document and our sync state on receiving a sync message
 *
 * @group sync
 *
 * @param doc     - The doc the sync message is about
 * @param inState - The {@link SyncState} for the peer we are communicating with
 * @param message - The message which was received
 * @param opts    - Any {@link ApplyOptions}, used for passing a
 *                  {@link PatchCallback} which will be informed of any changes
 *                  in `doc` which occur because of the received sync message.
 *
 * @returns An array of `[newDoc, newSyncState, null]` where
 * `newDoc` is the updated state of `doc`, `newSyncState` should replace
 * `inState`.
 *
 * @remarks Note that this function has three return values for legacy reasons.
 * The third value used to be a sync message to send back but this is now
 * always null and you should instead call `generateSyncMessage` after calling
 * `receiveSyncMessage` to see if there are new messages to send.
 */
export function receiveSyncMessage<T>(
  doc: Doc<T>,
  inState: SyncState,
  message: SyncMessage,
  opts?: ApplyOptions<T>,
): [Doc<T>, SyncState, null] {
  const syncState = ApiHandler.importSyncState(inState)
  if (!opts) {
    opts = {}
  }
  const state = _state(doc)
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an outdated document.  Use Automerge.clone() if you wish to make a writable copy.",
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }
  const before = state.handle.getViewPoint()
  state.handle.receiveSyncMessage(syncState, message)
  const outSyncState = ApiHandler.exportSyncState(syncState) as SyncState
  return [
    progressDocument(
      doc,
      "receiveSyncMessage",
      before,
      opts.patchCallback || state.patchCallback,
    ),
    outSyncState,
    null,
  ]
}

/**
 * Check whether the replica represented by `remoteState` has all our changes
 *
 * @param doc - The doc to check whether the remote has changes for
 * @param remoteState - The {@link SyncState} representing the peer we are talking to
 *
 * @group sync
 *
 * @returns true if the remote has all of our changes
 */
export function hasOurChanges<T>(doc: Doc<T>, remoteState: SyncState): boolean {
  const state = _state(doc)
  const syncState = ApiHandler.importSyncState(remoteState)
  return state.handle.hasOurChanges(syncState)
}

/**
 * Create a new, blank {@link SyncState}
 *
 * When communicating with a peer for the first time use this to generate a new
 * {@link SyncState} for them
 *
 * @param options - Optional configuration for the sync state. If `readOnly` is
 *   true, incoming changes from the peer will not be applied to the document.
 *   Our changes are still sent to the peer.
 *
 * @group sync
 */
export function initSyncState(options?: { readOnly?: boolean }): SyncState {
  if (options?.readOnly) {
    const syncState = ApiHandler.initSyncState()
    syncState.readOnly = true
    const result = ApiHandler.exportSyncState(syncState) as SyncState
    syncState.free()
    return result
  }
  return ApiHandler.exportSyncState(ApiHandler.initSyncState()) as SyncState
}

/**
 * Encode a change described as a plain object into the binary change format.
 * This is the inverse of {@link decodeChange}.
 *
 * @hidden
 */
export function encodeChange(change: ChangeToEncode): Change {
  return ApiHandler.encodeChange(change)
}

/**
 * Decode a binary change, such as one returned by {@link getAllChanges}, into
 * a plain object describing its metadata and operations.
 *
 * @hidden
 */
export function decodeChange(data: Change): DecodedChange {
  return ApiHandler.decodeChange(data)
}

/**
 * Encode a sync message described as a plain object into the binary format
 * sent between peers. This is the inverse of {@link decodeSyncMessage}.
 *
 * @hidden
 */
export function encodeSyncMessage(message: DecodedSyncMessage): SyncMessage {
  return ApiHandler.encodeSyncMessage(message)
}

/**
 * Decode a binary sync message, such as one returned by
 * {@link generateSyncMessage}, into a plain object, for example to inspect it
 * while debugging.
 *
 * @hidden
 */
export function decodeSyncMessage(message: SyncMessage): DecodedSyncMessage {
  return ApiHandler.decodeSyncMessage(message)
}

/**
 * Get any changes in `doc` which are not dependencies of `heads`
 */
export function getMissingDeps<T>(doc: Doc<T>, heads: Heads): Heads {
  const state = _state(doc)
  return state.handle.getMissingDeps(heads)
}

/**
 * Get the hashes of the heads of this document, or their change ids if it is
 * not in audit mode (see {@link InitOptions.auditMode})
 */
export function getHeads<T>(doc: Doc<T>): Heads {
  const state = _state(doc)
  return _pinnedAt(state)?.heads ?? state.handle.getHeads()
}

/**
 * Get the {@link ViewPoint} of this document: its heads together with its
 * write-frontier. For a {@link view}, this is the view point it was made at.
 * A document that has been superseded, for instance by a {@link change} or
 * {@link maskAuthor}, keeps the view point it had.
 *
 * Unlike bare heads, a view point keeps describing the same view of the
 * document after the write-frontier changes, so it is the right thing to
 * store if you intend to {@link diff} against it later.
 */
export function getViewPoint<T>(doc: Doc<T>): ViewPoint {
  const state = _state(doc)
  const at = _pinnedAt(state)
  if (at) {
    return state.handle.viewAt(at)
  }
  return state.handle.getViewPoint()
}

/**
 * If `at` is {@link Heads} or a {@link ViewPoint} that does not specify a
 * write-frontier, then a {@link ViewPoint} is returned that specifies the
 * write-frontier of `doc`: for a {@link view} or a superseded document, the
 * one it reads under, not the latest document's.
 *
 * If the {@link ViewPoint} already specifies a write-frontier, then it is
 * returned unchanged.
 */
export function viewAt<T>(doc: Doc<T>, at: Heads | ViewPoint): ViewPoint {
  checkViewPoint(at, "at")
  return resolveViewPoint(_state(doc), at)
}

/**
 * `at` as a whole view point. Bare heads, or a view point without a
 * write-frontier, take the write-frontier the document reads under.
 *
 * If `fieldname` is given, an invalid `at` is reported under that name.
 */
function resolveViewPoint<T>(
  state: InternalState<T>,
  at: Heads | ViewPoint,
  fieldname?: string,
): ViewPoint {
  const own = _pinnedAt(state)?.writeFrontier
  try {
    const resolved =
      own === undefined || (!Array.isArray(at) && at.writeFrontier)
        ? at
        : { heads: viewPointHeads(at), writeFrontier: own }
    return state.handle.viewAt(resolved)
  } catch (e) {
    const message = e instanceof Error ? e.message : String(e)
    throw new RangeError(
      fieldname === undefined
        ? `bad view point: ${message}`
        : `invalid ${fieldname}: ${message}`,
      { cause: e },
    )
  }
}

/**
 * Whether two view points describe the same view.
 *
 * Heads are compared as sets. A view point with a write-frontier is never
 * equal to one without, even if that is the document's current
 * write-frontier. Use {@link viewAt} on both first to compare them with
 * respect to a document.
 */
export function equalsViewPoint(
  a: Heads | ViewPoint,
  b: Heads | ViewPoint,
): boolean {
  const headsA = viewPointHeads(a)
  const headsB = viewPointHeads(b)
  if (!equalsHeads(headsA, headsB)) return false
  const frontierA = Array.isArray(a) ? undefined : a.writeFrontier
  const frontierB = Array.isArray(b) ? undefined : b.writeFrontier
  if (frontierA === undefined || frontierB === undefined) {
    return frontierA === frontierB
  }
  return equalsWriteFrontier(frontierA, frontierB)
}

function equalsHeads(a: Heads, b: Heads): boolean {
  return headsEqual([...a].sort(), [...b].sort())
}

function equalsWriteFrontier(a: WriteFrontier, b: WriteFrontier): boolean {
  const authorsA = Object.keys(a).sort()
  const authorsB = Object.keys(b).sort()
  if (!equalsHeads(authorsA, authorsB)) return false
  return authorsA.every(author => equalsHeads(a[author], b[author]))
}

/**
 * Log the internal operations of `doc`, for debugging the library itself. The
 * output is unspecified and may change.
 *
 * @hidden
 */
export function dump<T>(doc: Doc<T>) {
  const state = _state(doc)
  state.handle.dump()
}

/**
 * Copy the value of `doc` into a plain JavaScript object.
 *
 * @remarks
 * The result is not frozen, even if the document is, and is not an Automerge
 * document: changing it does not affect `doc`. It has the same value as
 * `doc`, including when `doc` is a view of an earlier point in history.
 *
 * @hidden
 */
export function toJS<T>(doc: Doc<T>): T {
  const state = _state(doc)
  const enabled = state.handle.enableFreeze(false)
  const result = state.handle.materialize("/", _pinnedAt(state))
  state.handle.enableFreeze(enabled)
  return result as T
}

/**
 * Check whether `doc` is an Automerge document.
 *
 * @remarks
 * Returns `false` for objects nested inside a document, and for plain
 * objects such as the result of {@link toJS}.
 */
export function isAutomerge(doc: unknown): boolean {
  if (typeof doc == "object" && doc !== null) {
    return getObjectId(doc) === "_root" && !!Reflect.get(doc, STATE)
  } else {
    return false
  }
}

function isObject(obj: unknown): obj is Record<string, unknown> {
  return typeof obj === "object" && obj !== null
}

/**
 * Save the changes in `doc` which are not in the history of `heads`.
 *
 * @remarks
 * Like {@link saveIncremental}, the result is a series of individual changes
 * rather than a compacted document, and can be passed to
 * {@link loadIncremental}. Unlike `saveIncremental`, the caller chooses the
 * starting point: saving since the heads of the last `saveIncremental` gives
 * the same bytes as calling `saveIncremental` again.
 *
 * @param doc - The document to save
 * @param heads - The heads the recipient already has
 */
export function saveSince(doc: Doc<unknown>, heads: Heads): Uint8Array {
  const state = _state(doc)
  const result = state.handle.saveSince(heads)
  return result
}

/**
 * Returns true if the document has all of the given heads somewhere in its history
 */
export function hasHeads(doc: Doc<unknown>, heads: Heads): boolean {
  return _state(doc).handle.hasHeads(heads)
}

/**
 * Whether the document keeps the hash of every change and names its history by
 * them. See {@link InitOptions.auditMode}.
 *
 * @experimental
 */
export function isAuditMode(doc: Doc<unknown>): boolean {
  return _state(doc).handle.isAuditMode()
}

export type {
  API,
  SyncState,
  JsSyncState,
  ChangeToEncode,
  ActorId,
  Author,
  Conflicts,
  Prop,
  Change,
  ObjID,
  DecodedChange,
  DecodedSyncMessage,
  Heads,
  ChangeId,
  ViewPoint,
  WriteFrontier,
  MaterializeValue,
}

function registerDatatypes(handle: Automerge) {
  handle.registerDatatype(
    "counter",
    (n: number) => new Counter(n),
    n => {
      if (n instanceof Counter) {
        return n.value
      }
    },
  )
  handle.registerDatatype(
    "str",
    (n: string) => {
      return new ImmutableString(n)
    },
    s => {
      if (isImmutableString(s)) {
        return s.val
      }
    },
  )
}

/**
 * Get the hashes of every change in `doc`, or their change ids if it is not in
 * audit mode, in a topological order: each change comes after all of its
 * dependencies.
 *
 * @hidden
 */
export function topoHistoryTraversal(doc: Doc<unknown>): string[] {
  const state = _state(doc)
  return state.handle.topoHistoryTraversal()
}

/**
 * Decode a change hash into the details of this change. If `doc` is not in
 * audit mode this can be a change id.
 *
 * This should be considered a semi-stable API. We try not to change the
 * encoding in backwards incompatible ways but we won't bump a major version if
 * we do have to change it
 */
export function inspectChange(
  doc: Doc<unknown>,
  changeHash: string,
): DecodedChange | null {
  const state = _state(doc)
  return state.handle.getDecodedChangeByHash(changeHash)
}

/**
 * Return some internal statistics about the document
 */
export function stats(doc: Doc<unknown>): {
  numChanges: number
  numOps: number
  numActors: number
  /** @deprecated Use `releaseInfo().wasm.cargoPackageName` instead */
  cargoPackageName: string
  /** @deprecated Use `releaseInfo().wasm.cargoPackageVersion` instead */
  cargoPackageVersion: string
  /** @deprecated Use `releaseInfo().wasm.rustcVersion` instead */
  rustcVersion: string
} {
  const state = _state(doc)
  const wasmStats = state.handle.stats()
  const release = releaseInfo()

  return {
    ...wasmStats,
    cargoPackageName: release.wasm?.cargoPackageName ?? "unknown",
    cargoPackageVersion: release.wasm?.cargoPackageVersion ?? "unknown",
    rustcVersion: release.wasm?.rustcVersion ?? "unknown",
  }
}

/**
 * Release information about the JavaScript part of the library, part of
 * {@link ReleaseInfo}. `gitHead` is the git commit it was built from.
 */
export type JsReleaseInfo = {
  gitHead: string
}

/**
 * Release information about the WebAssembly module, part of
 * {@link ReleaseInfo}: the git commit it was built from, the name and version
 * of the Rust crate, and the version of the Rust compiler used.
 */
export type WasmReleaseInfo = {
  gitHead: string
  cargoPackageName: string
  cargoPackageVersion: string
  rustcVersion: string
}

/**
 * Release information about the library, as returned by {@link releaseInfo}.
 * `wasm` is `null` if the WebAssembly module has not been initialized.
 */
export type ReleaseInfo = {
  js: JsReleaseInfo
  wasm: WasmReleaseInfo | null
}

/**
 * Get release information about the automerge library.
 *
 * Returns metadata about both the JavaScript wrapper and the WebAssembly
 * module, including git commit hashes. If js.gitHead !== wasm.gitHead,
 * the JS and WASM were built from different commits.
 *
 * If the WASM module has not been initialized, wasm will be null.
 */
export function releaseInfo(): ReleaseInfo {
  let wasm: WasmReleaseInfo | null = null
  try {
    wasm = ApiHandler.wasmReleaseInfo()
  } catch {
    // WASM not initialized - leave as null
  }

  return {
    js: {
      gitHead: JS_GIT_HEAD,
    },
    wasm,
  }
}

/**
 * Modify a string
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document to modify
 * @param path - The path to the string to modify
 * @param index - The position (as a {@link Cursor} or index) to edit.
 *   If a cursor is used then the edit happens such that the cursor will
 *   now point to the end of the newText, so you can continue to reuse
 *   the same cursor for multiple calls to splice.
 * @param del - The number of code units to delete, a positive number
 *   deletes N characters after the cursor, a negative number deletes
 *   N characters before the cursor.
 * @param newText - The string to insert (if any).
 */
export function splice<T>(
  doc: Doc<T>,
  path: Prop[],
  index: number | Cursor,
  del: number,
  newText?: string,
) {
  const objPath = absoluteObjPath(doc, path, "splice")
  if (!_is_proxy(doc)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  const state = _state(doc, false)
  _clear_cache(doc)

  index = cursorToIndex(state, objPath, index)

  try {
    return state.handle.splice(objPath, index, del, newText)
  } catch (e) {
    throw new RangeError(`Cannot splice: ${e}`, { cause: e })
  }
}

/**
 * Update the value of a string
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document to modify
 * @param path - The path to the string to modify
 * @param newText - The new text to update the value to
 *
 * @remarks
 * This will calculate a diff between the current value and the new value and
 * then convert that diff into calls to {@link splice}. This will produce results
 * which don't merge as well as directly capturing the user input actions, but
 * sometimes it's not possible to capture user input and this is the best you
 * can do.
 *
 * This is an experimental API and may change in the future.
 *
 * @beta
 */
export function updateText(doc: Doc<unknown>, path: Prop[], newText: string) {
  const objPath = absoluteObjPath(doc, path, "updateText")
  if (!_is_proxy(doc)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  const state = _state(doc, false)
  _clear_cache(doc)

  try {
    return state.handle.updateText(objPath, newText)
  } catch (e) {
    throw new RangeError(`Cannot updateText: ${e}`, { cause: e })
  }
}

/**
 * Return the text + block markers at a given path
 *
 * @remarks
 * Rich text in automerge is represented as a sequence of characters with block
 * markers appearing inline with the text, and inline formatting spans overlaid
 * on the whole sequence. Block markers are normal automerge maps, but they are
 * only visible via either the {@link block} function or the {@link spans}
 * function. This function returns the current state of the spans
 */
export function spans<T>(doc: Doc<T>, path: Prop[]): Span[] {
  const state = _state(doc, false)
  const objPath = absoluteObjPath(doc, path, "spans")

  try {
    return state.handle.spans(objPath, readViewPoint(doc, state))
  } catch (e) {
    throw new RangeError(`Cannot splice: ${e}`, { cause: e })
  }
}

/**
 * Get the block marker at the given index
 */
export function block<T>(doc: Doc<T>, path: Prop[], index: number | Cursor) {
  const objPath = absoluteObjPath(doc, path, "splitBlock")
  const state = _state(doc, false)
  const at = readViewPoint(doc, state)

  index = cursorToIndex(state, objPath, index, at)

  try {
    return state.handle.getBlock(objPath, index, at)
  } catch (e) {
    throw new RangeError(`Cannot get block: ${e}`, { cause: e })
  }
}

/**
 * Insert a new block marker at the given index
 */
export function splitBlock<T>(
  doc: Doc<T>,
  path: Prop[],
  index: number | Cursor,
  block: { [key: string]: MaterializeValue },
) {
  if (!_is_proxy(doc)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  const objPath = absoluteObjPath(doc, path, "splitBlock")
  const state = _state(doc, false)
  _clear_cache(doc)

  index = cursorToIndex(state, objPath, index)

  try {
    state.handle.splitBlock(objPath, index, block)
  } catch (e) {
    throw new RangeError(`Cannot splice: ${e}`, { cause: e })
  }
}

/**
 * Delete the block marker at the given index
 */
export function joinBlock<T>(
  doc: Doc<T>,
  path: Prop[],
  index: number | Cursor,
) {
  if (!_is_proxy(doc)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  const objPath = absoluteObjPath(doc, path, "joinBlock")
  const state = _state(doc, false)
  _clear_cache(doc)

  index = cursorToIndex(state, objPath, index)

  try {
    state.handle.joinBlock(objPath, index)
  } catch (e) {
    throw new RangeError(`Cannot joinBlock: ${e}`, { cause: e })
  }
}

/**
 * Update the block marker at the given index
 */
export function updateBlock<T>(
  doc: Doc<T>,
  path: Prop[],
  index: number | Cursor,
  block: { [key: string]: MaterializeValue },
) {
  if (!_is_proxy(doc)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  const objPath = absoluteObjPath(doc, path, "updateBlock")
  const state = _state(doc, false)
  _clear_cache(doc)

  index = cursorToIndex(state, objPath, index)

  try {
    state.handle.updateBlock(objPath, index, block)
  } catch (e) {
    throw new RangeError(`Cannot updateBlock: ${e}`, { cause: e })
  }
}

/**
 * Update the spans at the given path
 *
 * @remarks
 * Like {@link updateText} this will diff `newSpans` against the current state
 * of the text at `path` and perform a reasonably minimal number of operations
 * required to update the spans to the new state.
 *
 * When updating spans, we need to know what to set the "expand" behavior of
 * newly created marks to. By default we set it to "both", meaning that the
 * spans will expand on either, but this can be overridden by passing
 * `{ defaultExpand: "<expand>"}` as the final `config` parameter. You
 * can also pass `{perMarkExpand: {"<markname>": "<expand config>"}` to
 * set the expand configuration for specific marks where it should be
 * different from the default.
 */
export function updateSpans<T>(
  doc: Doc<T>,
  path: Prop[],
  newSpans: Span[],
  config?: UpdateSpansConfig,
) {
  if (!_is_proxy(doc)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  const objPath = absoluteObjPath(doc, path, "updateSpans")
  const state = _state(doc, false)
  _clear_cache(doc)

  try {
    state.handle.updateSpans(objPath, newSpans, config)
  } catch (e) {
    throw new RangeError(`Cannot updateSpans: ${e}`, { cause: e })
  }
}

/**
 * Returns a cursor for the given position in a string.
 *
 * @remarks
 * A cursor represents a relative position, "before character X",
 * rather than an absolute position. As the document is edited, the
 * cursor remains stable relative to its context, just as you'd expect
 * from a cursor in a concurrent text editor.
 *
 * The string representation is shareable, and so you can use this both
 * to edit the document yourself (using {@link splice}) or to share multiple
 * collaborator's current cursor positions over the network.
 *
 * The cursor's `position` can be an index in the string, `'start'` or `'end'`.
 * - `'start'` ensures this cursor always resolves to `0`
 * - `'end'` ensures this cursor always resolves to `string.length`
 *
 * Start cursors can be created by passing any negative number in `position`.
 *
 * End cursors can be created by passing a number `>= string.length` in `position`.
 *
 * `move` determines the position the cursor resolves to if the character at
 * `index` is removed:
 * - `'after'` causes the cursor to resolve towards `string.length`
 * - `'before'` causes the cursor to resolve towards `0`
 *
 * `move` is `'after'` by default.
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document
 * @param path - The path to the string
 * @param position - The position of the cursor, either an index, `'start'` or `'end'`
 * @param move - The direction the cursor should resolve to, defaults to 'after'
 */
export function getCursor<T>(
  doc: Doc<T>,
  path: Prop[],
  position: CursorPosition,
  move?: MoveCursor,
): Cursor {
  const objPath = absoluteObjPath(doc, path, "getCursor")
  const state = _state(doc, false)

  try {
    return state.handle.getCursor(
      objPath,
      position,
      readViewPoint(doc, state),
      move,
    )
  } catch (e) {
    throw new RangeError(`Cannot getCursor: ${e}`, { cause: e })
  }
}

/**
 * Returns the current index of the cursor.
 *
 * @typeParam T - The type of the value contained in the document
 *
 * @param doc - The document
 * @param path - The path to the string
 * @param index - The cursor
 */
export function getCursorPosition<T>(
  doc: Doc<T>,
  path: Prop[],
  cursor: Cursor,
): number {
  const objPath = absoluteObjPath(doc, path, "getCursorPosition")
  const state = _state(doc, false)

  try {
    return state.handle.getCursorPosition(
      objPath,
      cursor,
      readViewPoint(doc, state),
    )
  } catch (e) {
    throw new RangeError(`Cannot getCursorPosition: ${e}`, { cause: e })
  }
}

/**
 * Add a mark, a named formatting span such as bold or a link, to a range of a
 * string.
 *
 * @remarks
 * Marks can only be added inside a {@link change} callback. A mark covers
 * the characters from `range.start` up to but not including `range.end`.
 * `range.expand` says whether text inserted at the start or end of the range
 * later is covered by the mark too: `"before"`, `"after"` (the default),
 * `"both"` or `"none"`.
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document to modify
 * @param path - The path to the string
 * @param range - The range of characters to mark
 * @param name - The name of the mark
 * @param value - The value of the mark
 */
export function mark<T>(
  doc: Doc<T>,
  path: Prop[],
  range: MarkRange,
  name: string,
  value: MarkValue,
) {
  const objPath = absoluteObjPath(doc, path, "mark")
  if (!_is_proxy(doc)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  const state = _state(doc, false)

  try {
    return state.handle.mark(objPath, range, name, value)
  } catch (e) {
    throw new RangeError(`Cannot mark: ${e}`, { cause: e })
  }
}

/**
 * Remove the mark called `name` from a range of a string, as added by
 * {@link mark}. Parts of the mark outside `range` are kept.
 *
 * @remarks
 * Marks can only be removed inside a {@link change} callback.
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document to modify
 * @param path - The path to the string
 * @param range - The range of characters to remove the mark from
 * @param name - The name of the mark to remove
 */
export function unmark<T>(
  doc: Doc<T>,
  path: Prop[],
  range: MarkRange,
  name: string,
) {
  const objPath = absoluteObjPath(doc, path, "unmark")
  if (!_is_proxy(doc)) {
    throw new RangeError("object cannot be modified outside of a change block")
  }
  const state = _state(doc, false)

  try {
    return state.handle.unmark(objPath, range, name)
  } catch (e) {
    throw new RangeError(`Cannot unmark: ${e}`, { cause: e })
  }
}

/**
 * Get the marks on a string, each with its name, value and the range of
 * characters it covers.
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document
 * @param path - The path to the string
 */
export function marks<T>(doc: Doc<T>, path: Prop[]): Mark[] {
  const objPath = absoluteObjPath(doc, path, "marks")
  const state = _state(doc, false)

  try {
    return state.handle.marks(objPath, readViewPoint(doc, state))
  } catch (e) {
    throw new RangeError(`Cannot call marks(): ${e}`, { cause: e })
  }
}

/**
 * Get the marks which apply to the character at `index` of a string, as an
 * object mapping each mark's name to its value.
 *
 * @typeParam T - The type of the value contained in the document
 * @param doc - The document
 * @param path - The path to the string
 * @param index - The index of the character
 */
export function marksAt<T>(doc: Doc<T>, path: Prop[], index: number): MarkSet {
  const objPath = absoluteObjPath(doc, path, "marksAt")
  const state = _state(doc, false)
  try {
    return state.handle.marksAt(objPath, index, readViewPoint(doc, state))
  } catch (e) {
    throw new RangeError(`Cannot call marksAt(): ${e}`, { cause: e })
  }
}

function absoluteObjPath(
  doc: Doc<unknown>,
  path: Prop[],
  functionName: string,
): string {
  path = path.slice()
  const objectId = _obj(doc)
  if (!objectId) {
    throw new RangeError(`invalid object for ${functionName}`)
  }
  path.unshift(objectId)
  return path.join("/")
}

/**
 * The former name of {@link isImmutableString}.
 *
 * @deprecated This method has been renamed to {@link isImmutableString}
 */
export const isRawString = isImmutableString
/**
 * The former name of {@link ImmutableString}.
 *
 * @deprecated This type has been renamed to {@link ImmutableString}
 */
export const RawString = ImmutableString

/**
 * EXPERIMENTAL: save a bundle of changes from a document to an encoded form
 * @experimental
 * @param doc - The document containing the changes to save
 * @param hashes - The hashes of the changes to save to a bundle
 * @returns
 */
export function saveBundle(doc: Doc<unknown>, hashes: string[]): Uint8Array {
  const state = _state(doc, false)
  return state.handle.saveBundle(hashes)
}

/**
 * EXPERIMENTAL: Return the Automerge fragments currently covering the document
 * history.
 *
 * Fragments are ordered oldest-to-newest. Passing a number returns only that
 * fragment level. Passing `{ start, end }` returns levels in the half-open range
 * `[start, end)`. Omitting `levels` returns all levels, including loose commits
 * at level 0.
 *
 * @experimental
 * @hidden
 */
export function getFragmentMetadata(
  doc: Doc<unknown>,
  levels?: FragmentLevelRange,
): FragmentMeta[] {
  const state = _state(doc, false)
  return state.handle.getFragmentMetadata(levels)
}

/**
 * EXPERIMENTAL: Return the fragments covering changes published since `heads`
 * at the given levels, ordered oldest-to-newest.
 *
 * In an attested document this selects from the published cover only (excluding
 * unpublished drafts and ready-but-unpublished fragments); pass heads obtained
 * from {@link getPublishedHeads}. A covering fragment is included whole
 * whenever any of its members lies outside the causal past of `heads`. In an
 * unattested document all applied changes are treated as published.
 *
 * Passing a number returns only that fragment level. Passing `{ start, end }`
 * returns levels in the half-open range `[start, end)`. Omitting `levels`
 * returns all levels, including loose commits at level 0.
 *
 * @experimental
 * @hidden
 */
export function getFragmentMetadataSince(
  doc: Doc<unknown>,
  heads: Heads,
  levels?: FragmentLevelRange,
): FragmentMeta[] {
  const state = _state(doc, false)
  return state.handle.getFragmentMetadataSince(heads, levels)
}

/**
 * EXPERIMENTAL: Return a fragment by its head hash, or `null` if the hash is
 * unknown or does not identify an available fragment.
 *
 * @experimental
 * @hidden
 */
export function getFragmentMeta(
  doc: Doc<unknown>,
  head: string,
): FragmentMeta | null {
  const state = _state(doc, false)
  return state.handle.getFragmentMeta(head)
}

/**
 * EXPERIMENTAL: Encode fragments as the blob bytes expected by Subduction's
 * `addFragments` path. Level-0 fragments are encoded as individual Automerge
 * changes; higher level fragments are encoded as Automerge bundles.
 *
 * @experimental
 * @hidden
 */
export function bundleFragmentMetadata(
  doc: Doc<unknown>,
  fragments: FragmentMeta[],
): Uint8Array[] {
  const state = _state(doc, false)
  return state.handle.bundleFragmentMetadata(fragments)
}

/**
 * EXPERIMENTAL: Return level-0 fragments in the object shape expected by
 * Subduction's `addCommits` path.
 *
 * @experimental
 * @hidden
 */
export function getCommits(doc: Doc<unknown>): Commit[] {
  const state = _state(doc, false)
  const commits = state.handle.getFragmentMetadata(0)
  const bytes = state.handle.bundleFragmentMetadata(commits)
  return commits.map((fragment, index) => ({
    head: fragment.head,
    parents: fragment.boundary,
    bytes: bytes[index],
  }))
}

/**
 * EXPERIMENTAL: Return level-0 commits published since `heads` in the object
 * shape expected by Subduction's `addCommits` path.
 *
 * @experimental
 * @hidden
 */
export function getCommitsSince(doc: Doc<unknown>, heads: Heads): Commit[] {
  const state = _state(doc, false)
  const commits = state.handle.getFragmentMetadataSince(heads, 0)
  const bytes = state.handle.bundleFragmentMetadata(commits)
  return commits.map((fragment, index) => ({
    head: fragment.head,
    parents: fragment.boundary,
    bytes: bytes[index],
  }))
}

/**
 * EXPERIMENTAL: Return bundled Automerge fragments in the object shape
 * expected by Subduction's `addFragments` path. By default this excludes
 * level-0 loose commits; use {@link getCommits} for those.
 *
 * @experimental
 * @hidden
 */
export function getFragments(
  doc: Doc<unknown>,
  levels?: FragmentLevelRange,
): Fragment[] {
  const state = _state(doc, false)
  const fragmentMetadata = state.handle.getFragmentMetadata(
    levels ?? { start: 1 },
  )
  const bytes = state.handle.bundleFragmentMetadata(fragmentMetadata)
  return fragmentMetadata.map((fragment, index) => ({
    ...fragment,
    bytes: bytes[index],
  }))
}

/**
 * EXPERIMENTAL: Return bundled Automerge fragments published since `heads` in
 * the object shape expected by Subduction's `addFragments` path. By default
 * this excludes level-0 loose commits; use {@link getCommitsSince} for those.
 *
 * @experimental
 * @hidden
 */
export function getFragmentsSince(
  doc: Doc<unknown>,
  heads: Heads,
  levels?: FragmentLevelRange,
): Fragment[] {
  const state = _state(doc, false)
  const fragmentMetadata = state.handle.getFragmentMetadataSince(
    heads,
    levels ?? { start: 1 },
  )
  const bytes = state.handle.bundleFragmentMetadata(fragmentMetadata)
  return fragmentMetadata.map((fragment, index) => ({
    ...fragment,
    bytes: bytes[index],
  }))
}

/**
 * EXPERIMENTAL: Add commit-shaped Automerge changes to a document.
 *
 * This mirrors Subduction's `addCommits` shape: each input carries the commit
 * head, its parents, and the encoded change bytes. The encoded bytes are
 * authoritative and, in audit mode, are checked against the supplied metadata.
 *
 * @experimental
 * @hidden
 */
export function addCommits<T>(
  doc: Doc<T>,
  commits: Commit[],
  opts?: ApplyOptions<T>,
): Doc<T> {
  const state = _state(doc)
  if (!opts) {
    opts = {}
  }
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an outdated document.  Use Automerge.clone() if you wish to make a writable copy.",
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }
  const before = state.handle.getViewPoint()
  state.handle.addCommits(commits)
  return progressDocument(
    doc,
    "addCommits",
    before,
    opts.patchCallback || state.patchCallback,
  )
}

/**
 * EXPERIMENTAL: Add fragment-shaped Automerge bundles to a document.
 *
 * This mirrors Subduction's `addFragments` shape: each input contains fragment
 * metadata plus encoded bytes from {@link bundleFragmentMetadata}. Fragment bytes are
 * loaded incrementally, so this can ingest bundles and loose level-0 changes.
 *
 * @experimental
 * @hidden
 */
export function addFragments<T>(
  doc: Doc<T>,
  fragments: Fragment[],
  opts?: ApplyOptions<T>,
): Doc<T> {
  const state = _state(doc)
  if (!opts) {
    opts = {}
  }
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an outdated document.  Use Automerge.clone() if you wish to make a writable copy.",
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }
  const before = state.handle.getViewPoint()
  state.handle.addFragments(fragments)
  return progressDocument(
    doc,
    "addFragments",
    before,
    opts.patchCallback || state.patchCallback,
  )
}

/**
 * EXPERIMENTAL: Load a bundle of changes to examine them
 * @experimental
 * @param bundle - The encoded bundle to read
 */
export function readBundle(bundle: Uint8Array): {
  changes: DecodedChange[]
  deps: Heads
} {
  return ApiHandler.readBundle(bundle)
}

/**
 * EXPERIMENTAL: The signatures this document's fixed author should produce
 * next, as an owned snapshot.
 *
 * Each {@link SigningRequest} carries the local change `hash` and exact
 * `message` bytes to sign. The application supplies the document's signer. Sign
 * `message` externally (the private key never enters Automerge) and hand the
 * results to {@link insertSignatures}. The snapshot stays valid for its exact
 * hashes after the document moves on, so late or duplicate responses are
 * harmless. An empty result does not mean everything is published; see
 * {@link hasUnpublishedChanges}.
 *
 * Throws if `doc` is not an attested document.
 *
 * @example
 * ```ts
 * // Signing happens outside Automerge, e.g. in a worker holding the key.
 * const requests = Automerge.signingRequests(doc)
 * const inputs = await Promise.all(
 *   requests.map(async r => ({ message: r.message, signature: await sign(r.message) })),
 * )
 * ;({ doc } = Automerge.insertSignatures(doc, inputs))
 * ```
 *
 * @experimental
 */
export function signingRequests<T>(doc: Doc<T>): SigningRequest[] {
  const state = _state(doc, false)
  return state.handle.signingRequests()
}

/**
 * EXPERIMENTAL: Verify and attach a batch of signatures, then complete
 * publication once. Accepts one input or an array; both return an array of
 * insertion results. Cannot run inside an active change callback.
 *
 * The whole batch is parsed before anything changes: if any entry is
 * malformed, or `doc` is not an attested document, the outcome is `rejected`
 * (with the offending index in `reason`), nothing is processed and the
 * original `doc` is returned unchanged and still usable. Otherwise every
 * entry, duplicates included, gets an owned {@link SignatureInsertion} in
 * input order; a signature that fails verification or names an unknown
 * change fails individually while later entries continue.
 *
 * `completed` means the batch was processed and publication settled, not that
 * every change is published (missing dependencies or proof are normal waiting
 * states). `publicationFailed` means inserted evidence and local publication
 * were kept but applying newly enabled incoming history hit a recoverable
 * conflict. In both cases the returned `doc` supersedes the input one and any
 * incoming history applied by completion is reported through the patch
 * callback with source `"insertSignatures"`.
 *
 * @example Shutdown: stop editing, finish signing, then wait with your own
 * timeout before saving. {@link save} only returns bytes; durability is the
 * application's job. The saved bytes contain published history only:
 * unpublished drafts stay in the live document and are still editable and
 * signable afterwards, but they are not recoverable from the bytes once the
 * process exits. So a save while {@link hasUnpublishedChanges} is `true` is
 * fine as a checkpoint, and only exiting afterwards loses the drafts.
 * No requests plus unpublished history means publication is blocked on
 * peers (for example a dependency they still have to sign), which only
 * external progress can unblock: wait for it within the deadline, and
 * decide explicitly what to do if the deadline passes. The application
 * owns the signer's timeout as well: Automerge never waits, so a signer
 * that ignores `remaining` can block the shutdown past the deadline.
 * ```ts
 * const deadline = Date.now() + 5_000
 * while (Automerge.hasUnpublishedChanges(doc)) {
 *   const remaining = deadline - Date.now()
 *   if (remaining <= 0) {
 *     // Still unpublished: exiting now would drop the drafts. Abort the
 *     // shutdown (or deliberately accept the loss) instead of exiting.
 *     throw new Error("shutdown timed out with unpublished changes")
 *   }
 *   const requests = Automerge.signingRequests(doc)
 *   if (requests.length > 0) {
 *     // External signer, bounded by the application's own deadline.
 *     const inputs = await signAll(requests, { timeoutMs: remaining })
 *     ;({ doc } = Automerge.insertSignatures(doc, inputs))
 *   } else {
 *     // Blocked on peers: let the network deliver their signatures, then
 *     // re-check, bounded by what is left of the deadline.
 *     doc = await waitForPeerProgress(doc, Math.min(remaining, 250))
 *   }
 * }
 * await storage.write(Automerge.save(doc)) // complete: nothing unpublished
 * ```
 *
 * @experimental
 */
export function insertSignatures<T>(
  doc: Doc<T>,
  inputs: SignatureInput | SignatureInput[],
  opts?: ApplyOptions<T>,
): { doc: Doc<T>; outcome: SignatureBatchOutcome } {
  const state = _state(doc)
  if (_isOutdated(state)) {
    throw new RangeError(
      "Attempting to change an outdated document.  Use Automerge.clone() if you wish to make a writable copy.",
    )
  }
  if (_is_proxy(doc)) {
    throw new RangeError("Calls to Automerge.change cannot be nested")
  }
  if (activeChanges.has(state.handle)) {
    throw new RangeError(
      "Signature insertion cannot run inside an active change callback",
    )
  }
  const before = state.handle.getViewPoint()
  const outcome = state.handle.insertSignatures(
    Array.isArray(inputs) ? inputs : [inputs],
  )
  if (outcome.status === "rejected") {
    // Nothing was processed or mutated: the input document stays current.
    return { doc, outcome }
  }
  const next = progressDocument(
    doc,
    "insertSignatures",
    before,
    opts?.patchCallback || state.patchCallback,
  )
  return { doc: next, outcome }
}

/**
 * EXPERIMENTAL: Whether any locally committed draft awaits publication.
 * Always `false` for unattested documents; excludes unapplied incoming groups.
 *
 * Read-only: it never commits or triggers publication, and it is not the
 * same as having signing requests. History blocked on missing proof from
 * other authors is unpublished with nothing to request.
 *
 * @experimental
 */
export function hasUnpublishedChanges<T>(doc: Doc<T>): boolean {
  return _state(doc, false).handle.hasUnpublishedChanges()
}

/**
 * EXPERIMENTAL: Get the frontier heads of the published history of this
 * document.
 *
 * In an attested document these exclude unpublished local drafts and unapplied
 * pending groups; pass them to {@link getFragmentMetadataSince},
 * {@link getFragmentsSince}, {@link getCommitsSince}, or {@link saveSince} to
 * retrieve everything published since that point. In an unattested document
 * this returns the document's current heads.
 *
 * @experimental
 */
export function getPublishedHeads<T>(doc: Doc<T>): Heads {
  const state = _state(doc, false)
  return state.handle.getPublishedHeads()
}
