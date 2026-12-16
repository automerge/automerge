export { Counter } from "./counter.js"
export { Int, Uint, Float64 } from "./numbers.js"

import { Counter } from "./counter.js"
import type { Patch } from "./wasm_types.js"
export type {
  ConflictPatch,
  Cursor,
  CursorPosition,
  MoveCursor,
  MapObjType,
  MarkSet,
  Mark,
  MarkRange,
  MarkPatch,
  MarkValue,
  Patch,
  UnmarkPatch,
} from "./wasm_types.js"

/**
 * An automerge document.
 * @typeParam T - The type of the value contained in this document
 *
 * Note that this provides read only access to the fields of the value. To
 * modify the value use {@link change}
 */
export type Doc<T> = { readonly [P in keyof T]: T[P] }

/**
 * The name of the operation which produced a set of patches, passed to a
 * {@link PatchCallback} as {@link PatchInfo}'s `source`. Each value is the name
 * of the library function that was called, such as `"change"` for
 * {@link change} or `"receiveSyncMessage"` for {@link receiveSyncMessage}.
 */
export type PatchSource =
  | "from"
  | "emptyChange"
  | "change"
  | "changeAt"
  | "merge"
  | "loadIncremental"
  | "applyChanges"
  | "maskAuthor"
  | "revealAuthor"
  | "applyFragments"
  | "syncFragments"
  | "insertSignatures"
  | "receiveSyncMessage"
/**
 * Information passed to a {@link PatchCallback} alongside the patches.
 *
 * @remarks
 * `before` is the document before the operation and `after` the document
 * after it. The patches describe how to get from one to the other. `source`
 * names the operation that produced them.
 *
 * @typeParam T - The type of the value contained in the document
 */
export type PatchInfo<T> = {
  before: Doc<T>
  after: Doc<T>
  source: PatchSource
}

/**
 * Callback which is called by various methods in this library to notify the
 * user of what changes have been made.
 * @param patch - A description of the changes made
 * @param info - An object that has the "before" and "after" document state, and the "from" and "to" heads
 */
export type PatchCallback<T> = (
  patches: Array<Patch>,
  info: PatchInfo<T>,
) => void

import { ImmutableString } from "./immutable_string.js"
export { ImmutableString } from "./immutable_string.js"

/**
 * Any value that can be stored in a document: a {@link ScalarValue}, or a map
 * or list of such values.
 */
export type AutomergeValue =
  ScalarValue | { [key: string]: AutomergeValue } | Array<AutomergeValue>
export type MapValue = { [key: string]: AutomergeValue }
export type ListValue = Array<AutomergeValue>
/**
 * A value that can be stored in a document and is not a map or list.
 *
 * @remarks
 * A `string` is stored as collaborative text. Wrap it in an
 * {@link ImmutableString} to store it as a single value instead. Numbers can
 * be wrapped in {@link Int}, {@link Uint} or {@link Float64} to choose how they
 * are stored.
 */
export type ScalarValue =
  | string
  | number
  | null
  | boolean
  | Date
  | Counter
  | Uint8Array
  | ImmutableString
