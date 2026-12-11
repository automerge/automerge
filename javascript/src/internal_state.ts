import type { Automerge, Heads, ObjID, Patch, ViewPoint } from "./wasm_types.js"

import { CLEAR_CACHE, IS_PROXY, OBJECT_ID, STATE, TRACE } from "./constants.js"

import { Doc, PatchCallback } from "./types.js"

export interface InternalState<T> {
  handle: Automerge
  /** For a view, the whole view point (heads and write-frontier) it was made
   *  at. Set when the state is made and never changed, so every object of the
   *  view reads at it.
   */
  viewedAt: ViewPoint | undefined
  /** For a document that a later operation has superseded, or whose change
   *  callback is running, the view point it stays at. It is written into a
   *  state that nested objects share with later versions of the document, so
   *  only the document's root reads at it.
   */
  supersededAt?: ViewPoint
  freeze: boolean
  mostRecentPatch: {
    before: Heads | undefined
    after: Heads | undefined
    patches: Patch[]
  }
  patchCallback?: PatchCallback<T>
}

/** Whether a document can no longer be changed: it is a view, or a later
 *  operation has superseded it. */
export function _isOutdated<T>(state: InternalState<T>): boolean {
  return state.viewedAt !== undefined || state.supersededAt !== undefined
}

/** The view point a document's root reads at, or `undefined` for the current
 *  document. */
export function _pinnedAt<T>(state: InternalState<T>): ViewPoint | undefined {
  return state.viewedAt ?? state.supersededAt
}

export function _state<T>(doc: Doc<T>, checkroot = true): InternalState<T> {
  if (typeof doc !== "object") {
    throw new RangeError("must be the document root")
  }
  const state = Reflect.get(doc, STATE) as InternalState<T>
  if (
    state === undefined ||
    state == null ||
    (checkroot && _obj(doc) !== "_root")
  ) {
    throw new RangeError("must be the document root")
  }
  return state
}

export function _clear_cache<T>(doc: Doc<T>): void {
  Reflect.set(doc, CLEAR_CACHE, true)
}

export function _trace<T>(doc: Doc<T>): string | undefined {
  return Reflect.get(doc, TRACE) as string
}

export function _obj<T>(doc: Doc<T>): ObjID | null {
  if (!(typeof doc === "object") || doc === null) {
    return null
  }
  return Reflect.get(doc, OBJECT_ID) as ObjID
}

export function _is_proxy<T>(doc: Doc<T>): boolean {
  return !!Reflect.get(doc, IS_PROXY)
}
