import {
  block,
  Doc,
  isAutomerge,
  isCounter,
  mark,
  splice,
  splitBlock,
  unmark,
  updateBlock,
} from "./implementation.js"
import {
  DelPatch,
  IncPatch,
  InsertPatch,
  MarkPatch,
  MaterializeValue,
  Patch,
  Prop,
  PutPatch,
  SpliceTextPatch,
  UnmarkPatch,
} from "./wasm_types.js"

/**
 * Apply a single {@link Patch} to `doc`, mutating it in place.
 *
 * @remarks
 * `doc` may be a plain JavaScript object, such as a copy of a document's
 * value kept by an application, or an Automerge document inside a
 * {@link change} callback. The patch's path is resolved from `doc`, so `doc`
 * must have the same shape as the document the patch was produced for.
 * Patches with action `"conflict"` are ignored.
 *
 * A value returned by {@link block} is detached from the document: after
 * applying a patch to it, write it back with {@link updateBlock}.
 *
 * @param doc - The object or document to modify
 * @param patch - The patch to apply, as passed to a {@link PatchCallback}
 */
export function applyPatch(doc: unknown, patch: Patch) {
  const embeddedBlock = resolveEmbeddedBlock(doc, patch.path)
  if (embeddedBlock === "ignore") {
    return
  }
  if (embeddedBlock) {
    // If embeddedBlock exists then embeddedBlock.value is a plain JS object
    // representing the value of the block marker _before_ applying the patch.
    // Furthermore, if embeddedBlock is non-null then we assume we are inside
    // an Automerge document.This means we need to use Automerge.updateBlock to
    // update the block marker. (If we aren't inside a change() callback then
    // updateBlock will throw here and that's intended, it's not valid to
    // modify an automerge value outside of a change()). The `updateBlock`
    // function replaces the existing value with a new value. Thus, we need to
    // first apply the patch to the embedded block value, then pass this
    // updated value to updateBlock.
    applyPatch(embeddedBlock.value, {
      ...patch,
      path: embeddedBlock.relativePath,
    } as Patch)
    updateBlock(
      doc as Doc<unknown>,
      embeddedBlock.textPath,
      embeddedBlock.index,
      embeddedBlock.value,
    )
    return
  }

  const path = resolvePath(doc, patch.path)
  if (patch.action === "put") {
    applyPutPatch(doc, path, patch)
  } else if (patch.action === "insert") {
    applyInsertPatch(doc, path, patch)
  } else if (patch.action === "del") {
    applyDelPatch(doc, path, patch)
  } else if (patch.action === "splice") {
    applySplicePatch(doc, path, patch)
  } else if (patch.action === "inc") {
    applyIncPatch(doc, path, patch)
  } else if (patch.action === "mark") {
    applyMarkPatch(doc, path, patch)
  } else if (patch.action === "unmark") {
    applyUnmarkPatch(doc, path, patch)
  } else if (patch.action === "conflict") {
    // Ignore conflict patches
  } else {
    throw new RangeError(`unsupported patch: ${patch}`)
  }
}

function applyPutPatch(
  doc: unknown,
  path: ResolvedPathElem[],
  patch: PutPatch,
) {
  const { obj: parent, prop } = pathElemAt(path, -1)
  parent[prop] = patch.value
}

function applyInsertPatch(
  doc: unknown,
  path: ResolvedPathElem[],
  patch: InsertPatch,
) {
  const { obj: parent, prop, parentPath } = pathElemAt(path, -1)

  if (!(typeof prop === "number")) {
    throw new RangeError(`index is not a number for patch`)
  }
  if (Array.isArray(parent)) {
    parent.splice(prop, 0, ...patch.values)
  } else if (typeof parent === "string") {
    if (isAutomerge(doc)) {
      let index = prop
      for (const value of patch.values) {
        if (
          value == null ||
          typeof value !== "object" ||
          Array.isArray(value)
        ) {
          throw new RangeError(`block marker is not an object`)
        }
        splitBlock(
          doc as Doc<unknown>,
          parentPath,
          index,
          value as { [key: string]: MaterializeValue },
        )
        index += 1
      }
    } else {
      const { obj: grandParent, prop: grandParentProp } = pathElemAt(path, -2)
      const replacement = "\ufffc".repeat(patch.values.length)
      grandParent[grandParentProp] =
        parent.slice(0, prop) + replacement + parent.slice(prop)
    }
  } else {
    throw new RangeError(`target is not an array or string for patch`)
  }
}

function applyDelPatch(
  doc: unknown,
  path: ResolvedPathElem[],
  patch: DelPatch,
) {
  const { obj: parent, prop, parentPath } = pathElemAt(path, -1)

  if (typeof parent === "object" && parent !== null && !Array.isArray(parent)) {
    delete parent[prop]
    return
  }
  if (typeof prop !== "number") {
    throw new RangeError(`index is not a number for patch`)
  }
  if (Array.isArray(parent)) {
    parent.splice(prop, patch.length || 1)
  } else if (typeof parent === "string") {
    if (isAutomerge(doc)) {
      splice(doc as Doc<unknown>, parentPath, prop, patch.length || 1)
    } else {
      const { obj: grandParent, prop: grandParentProp } = pathElemAt(path, -2)
      const target = grandParent[grandParentProp]
      if (target == null || typeof target !== "string") {
        throw new RangeError(`target is not a string for patch`)
      }
      const newString =
        target.slice(0, prop) + target.slice(prop + (patch.length || 1))
      grandParent[grandParentProp] = newString
    }
  } else {
    throw new RangeError(`target is not an array, string, or object for patch`)
  }
}

function applySplicePatch(
  doc: unknown,
  path: ResolvedPathElem[],
  patch: SpliceTextPatch,
) {
  if (isAutomerge(doc)) {
    const { prop, parentPath } = pathElemAt(path, -1)
    if (!(typeof prop === "number")) {
      throw new RangeError(`index is not a number for patch`)
    }
    splice(doc as Doc<unknown>, parentPath, prop, 0, patch.value)
  } else {
    const { prop } = pathElemAt(path, -1)
    const { obj: grandParent, prop: grandParentProp } = pathElemAt(path, -2)
    if (typeof prop !== "number") {
      throw new RangeError(`index is not a number for patch`)
    }
    const target = grandParent[grandParentProp]
    if (target == null || typeof target !== "string") {
      throw new RangeError(`target is not a string for patch`)
    }
    const newString = target.slice(0, prop) + patch.value + target.slice(prop)
    grandParent[grandParentProp] = newString
  }
}

function applyIncPatch(
  doc: unknown,
  path: ResolvedPathElem[],
  patch: IncPatch,
) {
  const { obj: parent, prop } = pathElemAt(path, -1)
  const counter = parent[prop]
  if (isAutomerge(doc)) {
    if (!isCounter(counter)) {
      throw new RangeError(`target is not a counter for patch`)
    }
    counter.increment(patch.value)
  } else {
    if (!(typeof counter === "number")) {
      throw new RangeError(`target is not a number for patch`)
    }
    parent[prop] = counter + patch.value
  }
}

function applyMarkPatch(
  doc: unknown,
  path: ResolvedPathElem[],
  patch: MarkPatch,
) {
  // Throws if the path does not resolve
  pathElemAt(path, -1)
  if (!isAutomerge(doc)) {
    return
  }
  for (const markSpec of patch.marks) {
    mark(
      doc as Doc<unknown>,
      patch.path,
      // TODO: add mark expansion to patches. This will require emitting
      // the expand values in patches.
      { start: markSpec.start, end: markSpec.end, expand: "none" },
      markSpec.name,
      markSpec.value,
    )
  }
}

function applyUnmarkPatch(
  doc: unknown,
  path: ResolvedPathElem[],
  patch: UnmarkPatch,
) {
  if (!isAutomerge(doc)) {
    return
  }
  unmark(
    doc as Doc<unknown>,
    patch.path,
    { start: patch.start, end: patch.end, expand: "none" },
    patch.name,
  )
}

/**
 * Apply each of `patches` to `doc` in order, as with {@link applyPatch}.
 *
 * @remarks
 * This can be used to keep a plain JavaScript copy of a document up to date
 * from the patches passed to a {@link PatchCallback}, or to replay patches
 * inside a {@link change} callback.
 *
 * @param doc - The object or document to modify
 * @param patches - The patches to apply, in the order they were produced
 */
export function applyPatches(doc: unknown, patches: Patch[]) {
  for (const patch of patches) {
    applyPatch(doc, patch)
  }
}

type EmbeddedBlock = {
  textPath: Prop[]
  index: number
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- patches walk arbitrary objects
  value: { [key: string]: any }
  relativePath: Prop[]
}

/**
 * Find a possible target for a patch which updates a block marker in text
 *
 * In Automerge text can contain embedded block markers, which are maps that
 * appear at some index in the text. When we're applying patches we have to
 * decide what to do with these patches. What we do depends on what kind of
 * object we are applying patches _to_
 *
 * - A plain JS string - ignore this patch. The block marker is rendered as a
 *   unicode object replacement character. Updating it changes nothing
 * - An object (e.g. a marker stored in an array instead of text) - No special
 *   handling is required, whether it is plain JS or a change proxy. Return
 *   `null` so the caller resolves the path and mutates the object directly.
 * - A string _but one that is inside an automerge document_ - in this scenario
 *   we are applying the patch to a plain string in a change() callback. This
 *   means we can use Automerge.updateBlock to update the block marker. In
 *   this case we return a detached copy of the block and the remaining path.
 */
function resolveEmbeddedBlock(
  doc: unknown,
  path: Prop[],
): EmbeddedBlock | "ignore" | null {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- patches walk arbitrary objects
  let current: any = doc
  const currentPath: Prop[] = []

  for (const [pathIndex, prop] of path.entries()) {
    if (
      typeof current === "string" &&
      typeof prop === "number" &&
      pathIndex !== path.length - 1
    ) {
      if (!isAutomerge(doc)) {
        // We're trying to apply an update to a block marker but the target
        // is a plain string. Ignore the patch
        return "ignore"
      }
      const value = block(doc as Doc<unknown>, currentPath, prop)
      if (value == null) {
        throw new Error(`Invalid block path: ${path}`)
      }
      return {
        textPath: currentPath,
        index: prop,
        value,
        relativePath: path.slice(pathIndex + 1),
      }
    }

    if (pathIndex !== path.length - 1) {
      if (current == null || typeof current !== "object") {
        return null
      }
      current = current[prop]
      currentPath.push(prop)
    }
  }

  return null
}

type ResolvedPathElem = {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- patches walk arbitrary objects
  obj: any
  prop: Prop
  parentPath: Prop[]
}

/**
 * Walk through a path with an object and for each element in the path return a resolved path element.
 *
 * A resolved path element looks like this:
 *
 * ```typescript
 * {
 *   obj: any,           // The object that this element in the path is a property of
 *   prop: Prop,         // The property within `obj` that this path element points at
 *   parentPath: Prop[]  // The path to `obj` within the original `doc` passed to `resolvePath`
 * }
 * ````
 *
 * For example, given an object like this:
 *
 * ```typescript
 * {
 *      todos: [{ task: "remember the milk"}]
 * }
 * ```
 *
 * Then `resolvePath(doc, ["todos", 0, "task"])` would return:
 *
 * ```typescript
 * [
 *   { obj: { todos: [{ task: "remember the milk"}] }, prop: "todos", parentPath: [] },
 *   { obj: [{ task: "remember the milk"}], prop: 0, parentPath: ["todos"] },
 *   { obj: { task: "remember the milk" }, prop: "task", parentPath: ["todos", 0] }
 * ]
 * ```
 */
function resolvePath(doc: unknown, path: Prop[]): ResolvedPathElem[] {
  const result: ResolvedPathElem[] = []
  let current = doc
  const currentPath: Prop[] = []

  for (const [index, prop] of path.entries()) {
    result.push({ obj: current, prop, parentPath: currentPath.slice() })
    currentPath.push(prop)
    if (index !== path.length - 1) {
      if (current == null || typeof current != "object") {
        // If we're not the last item in the path then we need the current
        // object to be an object so we can access it in the next iteration
        throw new Error(`Invalid path: ${path}`)
      }
      current = current[prop]
    } else {
      break
    }
  }

  return result
}

/**
 * Get an element from a resolved path, throwing an exception if the element does not exist
 *
 * @param resolved - The path to lookup in
 * @param index    - The index of the element to lookup, negative indices search backwards
 */
function pathElemAt(
  resolved: ResolvedPathElem[],
  index: number,
): ResolvedPathElem {
  const result = resolved.at(index)
  if (result == undefined) {
    throw new Error("invalid path")
  }
  return result
}
