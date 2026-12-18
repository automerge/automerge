import { default as assert } from "assert"
import * as Automerge from "../src/entrypoints/fullfat_node.js"

// Test `ViewPoint` APIs, ensuring that functions accept both `Heads` and
// `ViewPoint`.
describe("view point", () => {
  const author = "07".repeat(32)

  type Doc = { x?: number; y?: number }

  function twoChanges(): { doc: Automerge.Doc<Doc>; before: Automerge.Heads } {
    let doc = Automerge.init<Doc>({ author })
    doc = Automerge.change(doc, d => {
      d.x = 1
    })
    const before = Automerge.getHeads(doc)
    doc = Automerge.change(doc, d => {
      d.y = 2
    })
    return { doc, before }
  }

  describe("getViewPoint", () => {
    it("has the document heads and an empty write-frontier", () => {
      const { doc } = twoChanges()
      const vp = Automerge.getViewPoint(doc)
      assert.deepEqual(vp.heads, Automerge.getHeads(doc))
      assert.deepEqual(vp.writeFrontier, {})
    })

    it("has the masked authors in its write-frontier", () => {
      let { doc, before } = twoChanges()
      doc = Automerge.maskAuthor(doc, author, before)
      const vp = Automerge.getViewPoint(doc)
      assert.deepEqual(vp.writeFrontier, { [author]: before })
    })

    it("is stable across later write-frontier changes", () => {
      let { doc } = twoChanges()
      const taken = Automerge.getViewPoint(doc)
      doc = Automerge.maskAuthor(doc, author, [])
      assert.deepEqual(taken.writeFrontier, {})
      assert.deepEqual(Automerge.getViewPoint(doc).writeFrontier, {
        [author]: [],
      })
    })

    it("on a superseded document is unchanged by a later maskAuthor", () => {
      const { doc: before, before: firstHeads } = twoChanges()
      const heads = Automerge.getHeads(before)
      const after = Automerge.maskAuthor(before, author, firstHeads)
      assert.deepEqual(Automerge.getViewPoint(before), {
        heads,
        writeFrontier: {},
      })
      assert.deepEqual(Automerge.getViewPoint(after), {
        heads,
        writeFrontier: { [author]: firstHeads },
      })
    })

    it("on a superseded document is unchanged by a later revealAuthor", () => {
      const { doc, before: firstHeads } = twoChanges()
      const heads = Automerge.getHeads(doc)
      const before = Automerge.maskAuthor(doc, author, firstHeads)
      const after = Automerge.revealAuthor(before, author)
      assert.deepEqual(Automerge.getViewPoint(before), {
        heads,
        writeFrontier: { [author]: firstHeads },
      })
      assert.deepEqual(Automerge.getViewPoint(after), {
        heads,
        writeFrontier: {},
      })
    })

    it("on a superseded document is unchanged by a later change", () => {
      const { doc, before: firstHeads } = twoChanges()
      const heads = Automerge.getHeads(doc)
      const before = Automerge.maskAuthor(doc, author, firstHeads)
      const after = Automerge.change(before, d => {
        d.x = 3
      })
      assert.deepEqual(Automerge.getViewPoint(before), {
        heads,
        writeFrontier: { [author]: firstHeads },
      })
      const afterHeads = Automerge.getHeads(after)
      assert.notDeepEqual(afterHeads, heads)
      assert.deepEqual(Automerge.getViewPoint(after), {
        heads: afterHeads,
        writeFrontier: { [author]: firstHeads },
      })
    })

    it("on a superseded document reads under its own write-frontier", () => {
      const { doc: before, before: firstHeads } = twoChanges()
      const after = Automerge.maskAuthor(before, author, firstHeads)
      assert.deepEqual(Automerge.toJS(before), { x: 1, y: 2 })
      assert.deepEqual(Automerge.toJS(after), { x: 1 })
    })

    it("on a view is at the view heads", () => {
      const { doc, before } = twoChanges()
      const view = Automerge.view(doc, before)
      const vp = Automerge.getViewPoint(view)
      assert.deepEqual(vp.heads, before)
      assert.deepEqual(vp.writeFrontier, {})
    })
  })

  describe("viewAt", () => {
    it("gives bare heads the document's write-frontier", () => {
      let { doc, before } = twoChanges()
      doc = Automerge.maskAuthor(doc, author, before)
      const vp = Automerge.viewAt(doc, before)
      assert.deepEqual(vp, {
        heads: before,
        writeFrontier: { [author]: before },
      })
    })

    it("equals getViewPoint at the current heads", () => {
      const { doc } = twoChanges()
      const heads = Automerge.getHeads(doc)
      assert.deepEqual(
        Automerge.viewAt(doc, heads),
        Automerge.getViewPoint(doc),
      )
    })

    it("leaves a view point with a write-frontier unchanged", () => {
      let { doc, before } = twoChanges()
      const withFrontier = { heads: before, writeFrontier: {} }
      doc = Automerge.maskAuthor(doc, author, [])
      assert.deepEqual(Automerge.viewAt(doc, withFrontier), withFrontier)
    })

    it("sorts and deduplicates heads", () => {
      let doc = Automerge.init<Doc>({ author })
      doc = Automerge.change(doc, d => {
        d.x = 1
      })
      let other = Automerge.clone(doc)
      other = Automerge.change(other, d => {
        d.y = 2
      })
      doc = Automerge.change(doc, d => {
        d.x = 3
      })
      doc = Automerge.merge(doc, other)
      const heads = Automerge.getHeads(doc)
      assert.equal(heads.length, 2)
      const scrambled = [heads[1], heads[0], heads[1]]
      assert.deepEqual(Automerge.viewAt(doc, scrambled).heads, heads)
    })

    it("rejects malformed input", () => {
      const { doc } = twoChanges()
      assert.throws(() => Automerge.viewAt(doc, {} as any), /invalid at/)
      assert.throws(() => Automerge.viewAt(doc, "nope" as any), /invalid at/)
      assert.throws(
        () => Automerge.viewAt(doc, { heads: ["zz"] } as any),
        /could not decode hash/,
      )
      assert.throws(
        () =>
          Automerge.viewAt(doc, {
            heads: [],
            writeFrontier: { [author]: "nope" },
          } as any),
        /writeFrontier/,
      )
    })
  })

  describe("equalsViewPoint", () => {
    const h1 = "01".repeat(32)
    const h2 = "02".repeat(32)

    it("compares heads as a set", () => {
      assert.ok(Automerge.equalsViewPoint([h1, h2], [h2, h1]))
      assert.ok(
        Automerge.equalsViewPoint(
          { heads: [h1, h2], writeFrontier: {} },
          { heads: [h2, h1], writeFrontier: {} },
        ),
      )
      assert.ok(!Automerge.equalsViewPoint([h1], [h2]))
    })

    it("treats bare heads and a view point without a write-frontier alike", () => {
      assert.ok(Automerge.equalsViewPoint([h1], { heads: [h1] }))
    })

    it("never equates following and a write-frontier", () => {
      assert.ok(
        !Automerge.equalsViewPoint([h1], { heads: [h1], writeFrontier: {} }),
      )
      assert.ok(
        !Automerge.equalsViewPoint(
          { heads: [h1] },
          { heads: [h1], writeFrontier: {} },
        ),
      )
    })

    it("compares write-frontiers structurally and order-independently", () => {
      const a = { heads: [h1], writeFrontier: { [author]: [h1, h2] } }
      const b = { heads: [h1], writeFrontier: { [author]: [h2, h1] } }
      const c = { heads: [h1], writeFrontier: { [author]: [h1] } }
      const d = { heads: [h1], writeFrontier: {} }
      assert.ok(Automerge.equalsViewPoint(a, b))
      assert.ok(!Automerge.equalsViewPoint(a, c))
      assert.ok(!Automerge.equalsViewPoint(a, d))
    })

    it("agrees with viewAt on both sides", () => {
      let { doc, before } = twoChanges()
      doc = Automerge.maskAuthor(doc, author, [])
      const heads = Automerge.getHeads(doc)
      assert.ok(!Automerge.equalsViewPoint(heads, Automerge.getViewPoint(doc)))
      assert.ok(
        Automerge.equalsViewPoint(
          Automerge.viewAt(doc, heads),
          Automerge.getViewPoint(doc),
        ),
      )
      assert.ok(
        !Automerge.equalsViewPoint(
          Automerge.viewAt(doc, before),
          Automerge.getViewPoint(doc),
        ),
      )
    })
  })

  describe("Heads | ViewPoint parameters", () => {
    it("view accepts both forms and reads the same", () => {
      const { doc, before } = twoChanges()
      const fromHeads = Automerge.view(doc, before)
      const fromViewPoint = Automerge.view(doc, Automerge.viewAt(doc, before))
      assert.deepEqual(fromViewPoint, fromHeads)
      assert.deepEqual(fromViewPoint, { x: 1 })
      assert.deepEqual(Automerge.getHeads(fromViewPoint), before)
    })

    it("diff accepts both forms and reads the same", () => {
      const { doc, before } = twoChanges()
      const after = Automerge.getHeads(doc)
      const fromHeads = Automerge.diff(doc, before, after)
      const fromViewPoints = Automerge.diff(
        doc,
        Automerge.viewAt(doc, before),
        Automerge.getViewPoint(doc),
      )
      const mixed = Automerge.diff(doc, before, Automerge.getViewPoint(doc))
      assert.deepEqual(fromViewPoints, fromHeads)
      assert.deepEqual(mixed, fromHeads)
      assert.deepEqual(fromHeads, [{ action: "put", path: ["y"], value: 2 }])
    })

    it("diff between equal view points is empty", () => {
      const { doc } = twoChanges()
      const vp = Automerge.getViewPoint(doc)
      assert.deepEqual(Automerge.diff(doc, vp, vp), [])
      const heads = Automerge.getHeads(doc)
      assert.deepEqual(Automerge.diff(doc, heads, vp), [])
    })

    it("diffPath accepts both forms", () => {
      const { doc, before } = twoChanges()
      const after = Automerge.getHeads(doc)
      assert.deepEqual(
        Automerge.diffPath(
          doc,
          [],
          Automerge.viewAt(doc, before),
          Automerge.viewAt(doc, after),
        ),
        Automerge.diffPath(doc, [], before, after),
      )
    })

    it("diff rejects malformed view points", () => {
      const { doc, before } = twoChanges()
      assert.throws(
        () => Automerge.diff(doc, {} as any, before),
        /invalid before/,
      )
      assert.throws(
        () => Automerge.diff(doc, before, "nope" as any),
        /invalid after/,
      )
    })
  })

  describe("diff across write-frontiers", () => {
    it("reports the visibility change between view points at the same heads", () => {
      let { doc, before } = twoChanges()
      const revealed = Automerge.getViewPoint(doc)
      doc = Automerge.maskAuthor(doc, author, before)
      const masked = Automerge.getViewPoint(doc)
      assert.deepEqual(revealed.heads, masked.heads)

      assert.deepEqual(Automerge.diff(doc, revealed, masked), [
        { action: "del", path: ["y"] },
      ])
      assert.deepEqual(Automerge.diff(doc, masked, revealed), [
        { action: "put", path: ["y"], value: 2 },
      ])
    })

    it("does not depend on the document's write-frontier", () => {
      let { doc, before } = twoChanges()
      const revealed = Automerge.getViewPoint(doc)
      doc = Automerge.maskAuthor(doc, author, before)
      const masked = Automerge.getViewPoint(doc)
      const whileMasked = Automerge.diff(doc, masked, revealed)
      doc = Automerge.revealAuthor(doc, author)
      assert.deepEqual(Automerge.diff(doc, masked, revealed), whileMasked)
    })
  })

  // A view keeps the view point it was made at, so every read through it,
  // not only the first materialisation, honours the view's write-frontier.
  describe("view with a malformed view point", () => {
    const malformed: unknown[] = [
      undefined,
      ["nothex"],
      { heads: 5 },
      { heads: [], writeFrontier: 5 },
    ]

    it("throws a RangeError", () => {
      const { doc } = twoChanges()
      for (const at of malformed) {
        assert.throws(
          () => Automerge.view(doc, at as Automerge.Heads),
          (e: unknown) =>
            e instanceof RangeError && /bad view point/.test(e.message),
          JSON.stringify(at),
        )
      }
    })

    it("throws a RangeError on a document with a write-frontier", () => {
      const { doc, before } = twoChanges()
      const masked = Automerge.maskAuthor(doc, author, before)
      for (const at of malformed) {
        assert.throws(
          () => Automerge.view(masked, at as Automerge.Heads),
          (e: unknown) =>
            e instanceof RangeError && /bad view point/.test(e.message),
          JSON.stringify(at),
        )
      }
    })
  })

  describe("view with a write-frontier", () => {
    type TextDoc = { text?: string; y?: number }

    /** `author` writes "early", then appends "-late" and puts `y`. */
    function textChanges(): {
      doc: Automerge.Doc<TextDoc>
      before: Automerge.Heads
    } {
      let doc = Automerge.init<TextDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.text = "early"
      })
      const before = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        Automerge.splice(d, ["text"], 5, 0, "-late")
        d.y = 2
      })
      return { doc, before }
    }

    /** Every read through a view that must agree with its view point. */
    function reads(view: Automerge.Doc<TextDoc>) {
      // Index 7 only exists when "-late" is visible; otherwise the cursor
      // resolves to the end of "early".
      const cursor = Automerge.getCursor(view, ["text"], 7)
      return {
        materialized: { ...view },
        toJS: Automerge.toJS(view),
        spans: Automerge.spans(view, ["text"]),
        cursorPosition: Automerge.getCursorPosition(view, ["text"], cursor),
      }
    }

    const revealedReads = {
      materialized: { text: "early-late", y: 2 },
      toJS: { text: "early-late", y: 2 },
      spans: [{ type: "text", value: "early-late" }],
      cursorPosition: 7,
    }

    const maskedReads = {
      materialized: { text: "early" },
      toJS: { text: "early" },
      spans: [{ type: "text", value: "early" }],
      cursorPosition: 5,
    }

    it("reads a different write-frontier throughout", () => {
      let { doc, before } = textChanges()
      const revealed = Automerge.getViewPoint(doc)
      doc = Automerge.maskAuthor(doc, author, before)
      const view = Automerge.view(doc, revealed)
      assert.deepEqual(reads(view), revealedReads)
      assert.ok(
        Automerge.equalsViewPoint(Automerge.getViewPoint(view), revealed),
      )
      assert.deepEqual(Automerge.getHeads(view), revealed.heads)
    })

    it("reads a different masked write-frontier throughout", () => {
      let { doc, before } = textChanges()
      doc = Automerge.maskAuthor(doc, author, before)
      const masked = Automerge.getViewPoint(doc)
      doc = Automerge.revealAuthor(doc, author)
      assert.deepEqual(reads(Automerge.view(doc, masked)), maskedReads)
    })

    it("keeps the document's view point after a later maskAuthor", () => {
      let { doc, before } = textChanges()
      const view = Automerge.view(doc, Automerge.getViewPoint(doc))
      doc = Automerge.maskAuthor(doc, author, before)
      assert.deepEqual(reads(view), revealedReads)
    })

    it("keeps the document's view point after a later revealAuthor", () => {
      let { doc, before } = textChanges()
      doc = Automerge.maskAuthor(doc, author, before)
      const view = Automerge.view(doc, Automerge.getViewPoint(doc))
      doc = Automerge.revealAuthor(doc, author)
      assert.deepEqual(reads(view), maskedReads)
    })

    it("reads a different write-frontier at historical heads", () => {
      let { doc, before } = textChanges()
      const at = Automerge.viewAt(doc, before)
      doc = Automerge.maskAuthor(doc, author, [])
      const view = Automerge.view(doc, at)
      assert.deepEqual(view, { text: "early" })
      assert.deepEqual(Automerge.toJS(view), { text: "early" })
      assert.deepEqual(Automerge.getHeads(view), before)
    })

    it("accepts an equal write-frontier constructed independently", () => {
      let { doc, before } = twoChanges()
      doc = Automerge.maskAuthor(doc, author, before)
      const view = Automerge.view(doc, {
        heads: Automerge.getHeads(doc),
        writeFrontier: { [author]: [...before] },
      })
      assert.deepEqual(view, { x: 1 })
    })

    it("accepts a view point without a write-frontier", () => {
      let { doc, before } = twoChanges()
      doc = Automerge.maskAuthor(doc, author, before)
      const view = Automerge.view(doc, { heads: Automerge.getHeads(doc) })
      assert.deepEqual(view, { x: 1 })
    })

    it("pins a view at bare heads to the document's write-frontier", () => {
      let { doc, before } = textChanges()
      const heads = Automerge.getHeads(doc)
      const view = Automerge.view(doc, heads)
      doc = Automerge.maskAuthor(doc, author, before)
      assert.deepEqual(reads(view), revealedReads)
      assert.deepEqual(Automerge.getViewPoint(view), {
        heads,
        writeFrontier: {},
      })
    })

    it("pins a view point without a write-frontier to the document's", () => {
      let { doc, before } = textChanges()
      const heads = Automerge.getHeads(doc)
      doc = Automerge.maskAuthor(doc, author, before)
      const view = Automerge.view(doc, { heads })
      doc = Automerge.revealAuthor(doc, author)
      assert.deepEqual(reads(view), maskedReads)
      assert.deepEqual(Automerge.getViewPoint(view), {
        heads,
        writeFrontier: { [author]: before },
      })
    })

    it("gives a view of a view at bare heads the outer view's write-frontier", () => {
      let { doc, before } = textChanges()
      const revealed = Automerge.getViewPoint(doc)
      doc = Automerge.maskAuthor(doc, author, before)
      const outer = Automerge.view(doc, revealed)
      const inner = Automerge.view(outer, Automerge.getHeads(outer))
      assert.deepEqual(reads(inner), revealedReads)
      assert.deepEqual(Automerge.getViewPoint(inner), revealed)
    })
  })

  // Bare heads, and view points without a write-frontier, take the
  // write-frontier of the document they are passed with: a superseded
  // document or a view keeps its own, whatever the live document does later.
  describe("bare heads with a document's write-frontier", () => {
    /** `author` puts `x` then `y`; heads after each. */
    function puts(): {
      doc: Automerge.Doc<Doc>
      first: Automerge.Heads
      second: Automerge.Heads
    } {
      let doc = Automerge.init<Doc>({ author })
      doc = Automerge.change(doc, d => {
        d.x = 1
      })
      const first = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.y = 2
      })
      return { doc, first, second: Automerge.getHeads(doc) }
    }

    const putY = [{ action: "put", path: ["y"], value: 2 }]

    it("viewAt uses a superseded document's write-frontier", () => {
      const { doc: before, first } = puts()
      const after = Automerge.maskAuthor(before, author, first)
      assert.deepEqual(Automerge.viewAt(before, first), {
        heads: first,
        writeFrontier: {},
      })
      assert.deepEqual(Automerge.viewAt(after, first), {
        heads: first,
        writeFrontier: { [author]: first },
      })
    })

    it("viewAt uses a view's write-frontier", () => {
      const { doc, first, second } = puts()
      const view = Automerge.view(doc, {
        heads: second,
        writeFrontier: { [author]: first },
      })
      assert.deepEqual(Automerge.viewAt(view, first), {
        heads: first,
        writeFrontier: { [author]: first },
      })
      assert.deepEqual(Automerge.viewAt(view, { heads: first }), {
        heads: first,
        writeFrontier: { [author]: first },
      })
    })

    it("diff uses a superseded document's write-frontier", () => {
      const { doc: before, first, second } = puts()
      Automerge.maskAuthor(before, author, first)
      assert.deepEqual(Automerge.diff(before, first, second), putY)
      assert.deepEqual(
        Automerge.diff(before, { heads: first }, { heads: second }),
        putY,
      )
      assert.deepEqual(
        Automerge.diff(
          before,
          Automerge.viewAt(before, first),
          Automerge.viewAt(before, second),
        ),
        putY,
      )
    })

    it("diff uses a view's write-frontier, not its document's", () => {
      const { doc, first, second } = puts()
      assert.deepEqual(Automerge.diff(doc, first, second), putY)
      const view = Automerge.view(doc, {
        heads: second,
        writeFrontier: { [author]: first },
      })
      assert.deepEqual(Automerge.diff(view, first, second), [])
      assert.deepEqual(
        Automerge.diff(view, { heads: first }, { heads: second }),
        [],
      )
    })

    // `diff` caches the patches of a document's most recent change. A
    // cache hit returns the very same array.
    it("a view sharing its document's write-frontier keeps the diff cache", () => {
      const { doc, first, second } = puts()
      const cached = Automerge.diff(doc, first, second)
      assert.strictEqual(Automerge.diff(doc, first, second), cached)
      const atHeads = Automerge.view(doc, first)
      assert.strictEqual(Automerge.diff(atHeads, first, second), cached)
      const atViewPoint = Automerge.view(doc, {
        heads: second,
        writeFrontier: {},
      })
      assert.strictEqual(Automerge.diff(atViewPoint, first, second), cached)
    })

    it("diffPath uses a superseded document's write-frontier", () => {
      const { doc: before, first, second } = puts()
      Automerge.maskAuthor(before, author, first)
      assert.deepEqual(Automerge.diffPath(before, [], first, second), putY)
    })
  })

  describe("copies of a document", () => {
    const other = "08".repeat(32)

    /** `author` puts `x` then `y`; heads after each. */
    function puts(): {
      doc: Automerge.Doc<Doc>
      first: Automerge.Heads
      second: Automerge.Heads
    } {
      let doc = Automerge.init<Doc>({ author })
      doc = Automerge.change(doc, d => {
        d.x = 1
      })
      const first = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.y = 2
      })
      return { doc, first, second: Automerge.getHeads(doc) }
    }

    it("clone of a superseded document keeps its write-frontier", () => {
      const { doc: before, first, second } = puts()
      const after = Automerge.maskAuthor(before, author, first)
      const copy = Automerge.clone(before)
      assert.deepEqual(Automerge.toJS(copy), { x: 1, y: 2 })
      assert.deepEqual(Automerge.getViewPoint(copy), {
        heads: second,
        writeFrontier: {},
      })
      assert.deepEqual(Automerge.toJS(Automerge.clone(after)), { x: 1 })
    })

    it("clone of a view keeps the view's write-frontier", () => {
      const { doc, first, second } = puts()
      const at = { heads: second, writeFrontier: { [author]: first } }
      const copy = Automerge.clone(Automerge.view(doc, at))
      assert.deepEqual(Automerge.toJS(copy), { x: 1 })
      assert.ok(Automerge.isAuthorMasked(copy, author))
      assert.deepEqual(Automerge.getViewPoint(copy), at)
    })

    it("clone hides an author whose mask boundary is after the cloned heads", () => {
      const { doc, first, second } = puts()
      const at = { heads: first, writeFrontier: { [author]: second } }
      const view = Automerge.view(doc, at)
      assert.equal(view.x, 1)

      // Only the source has the boundary. In the clone it is pending.
      const copy = Automerge.clone(view)
      assert.deepEqual(Automerge.getViewPoint(copy), at)
      assert.deepEqual(Automerge.toJS(copy), {})
      assert.equal(copy.x, undefined)
    })

    it("clone of a view with another author keeps the view's write-frontier", () => {
      const { doc, first, second } = puts()
      const at = { heads: second, writeFrontier: { [author]: first } }
      const copy = Automerge.clone(Automerge.view(doc, at), { author: other })
      assert.deepEqual(Automerge.toJS(copy), { x: 1 })
      assert.deepEqual(Automerge.getViewPoint(copy), at)
    })

    // An anonymized copy has no authors, so no write-frontier: it holds the
    // whole history up to the document's heads, masked or not.
    it("anonymize ignores write-frontiers", () => {
      const { doc, first, second } = puts()
      const masked = Automerge.maskAuthor(doc, author, first)
      const view = Automerge.view(doc, {
        heads: second,
        writeFrontier: { [author]: first },
      })
      for (const source of [masked, view]) {
        const copy = Automerge.anonymize(source)
        assert.equal(Object.keys(Automerge.toJS(copy)).length, 2)
        assert.deepEqual(Automerge.getViewPoint(copy).writeFrontier, {})
      }
    })
  })

  // Reads beyond `toJS`, `spans` and cursors must also be at the view's
  // view point rather than the latest document.
  describe("reads through a view", () => {
    const other = "08".repeat(32)
    type RichDoc = { text?: string; m?: { a?: number }; x?: number }
    const bold = { start: 0, end: 5, expand: "none" } as const
    const block = { parents: [], type: "p", attrs: {} }

    it("marks and marksAt are at the view's heads", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.text = "hello"
      })
      const before = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        Automerge.mark(d, ["text"], bold, "bold", true)
      })
      const view = Automerge.view(doc, before)
      assert.deepEqual(Automerge.marks(view, ["text"]), [])
      assert.deepEqual(Automerge.marksAt(view, ["text"], 1), {})
      assert.deepEqual(Automerge.marks(doc, ["text"]), [
        { name: "bold", value: true, start: 0, end: 5 },
      ])
    })

    it("marks are under the view's write-frontier", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.text = "hello"
      })
      const before = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        Automerge.mark(d, ["text"], bold, "bold", true)
      })
      const view = Automerge.view(doc, {
        heads: Automerge.getHeads(doc),
        writeFrontier: { [author]: before },
      })
      assert.deepEqual(Automerge.marks(view, ["text"]), [])
      assert.deepEqual(Automerge.marksAt(view, ["text"], 1), {})
    })

    it("block is at the view's heads", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.text = "hello"
      })
      const before = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        Automerge.splitBlock(d, ["text"], 0, block)
      })
      assert.deepEqual(Automerge.block(doc, ["text"], 0), block)
      assert.equal(
        Automerge.block(Automerge.view(doc, before), ["text"], 0),
        null,
      )
    })

    it("block resolves a cursor at the view's heads", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.text = ""
        Automerge.splitBlock(d, ["text"], 0, block)
      })
      const before = Automerge.getHeads(doc)
      const cursor = Automerge.getCursor(doc, ["text"], 0)
      // Once the block is deleted the cursor finds nothing at the latest
      // document, so only resolving it at the view's heads finds the block.
      doc = Automerge.change(doc, d => {
        Automerge.splice(d, ["text"], 0, 1)
      })
      assert.equal(Automerge.block(doc, ["text"], cursor), null)
      const view = Automerge.view(doc, before)
      assert.deepEqual(Automerge.block(view, ["text"], cursor), block)
    })

    it("getConflicts is at the view's heads", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.x = 1
      })
      const before = Automerge.getHeads(doc)
      let theirs = Automerge.clone(doc, { author: other })
      doc = Automerge.change(doc, d => {
        d.x = 2
      })
      theirs = Automerge.change(theirs, d => {
        d.x = 3
      })
      doc = Automerge.merge(doc, theirs)
      assert.equal(
        Object.keys(Automerge.getConflicts(doc, "x") ?? {}).length,
        2,
      )
      assert.equal(
        Automerge.getConflicts(Automerge.view(doc, before), "x"),
        undefined,
      )
    })

    it("getConflicts reads conflicting objects at the view's heads", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.x = 1
      })
      let theirs = Automerge.clone(doc, { author: other })
      doc = Automerge.change(doc, d => {
        d.m = { a: 1 }
      })
      theirs = Automerge.change(theirs, d => {
        d.m = { a: 2 }
      })
      doc = Automerge.merge(doc, theirs)
      const before = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.m!.a = 5
      })
      const values = (conflicts: Automerge.Conflicts | undefined) =>
        Object.values(conflicts ?? {})
          .map(v => (v as { a: number }).a)
          .sort()
      assert.deepEqual(
        values(Automerge.getConflicts(Automerge.view(doc, before), "m")),
        [1, 2],
      )
      assert.notDeepEqual(values(Automerge.getConflicts(doc, "m")), [1, 2])
    })

    // Unchanged nested objects are shared with later versions of a document,
    // but a view materialises its own, so they read at the view point too.
    it("getConflicts on a nested object of a view is at the view's heads", () => {
      type ListDoc = { users: { name: string }[] }
      let doc = Automerge.from<ListDoc>(
        { users: [{ name: "ignored" }] },
        { author },
      )
      const before = Automerge.getHeads(doc)
      let theirs = Automerge.clone(doc, { author: other })
      doc = Automerge.change(doc, d => {
        d.users[0] = { name: "bob" }
      })
      theirs = Automerge.change(theirs, d => {
        d.users[0] = { name: "alice" }
      })
      doc = Automerge.merge(doc, theirs)
      assert.equal(
        Object.keys(Automerge.getConflicts(doc.users, 0) ?? {}).length,
        2,
      )
      const view = Automerge.view(doc, before)
      assert.equal(Automerge.getConflicts(view.users, 0), undefined)
    })

    // "bob" has the greatest actor, so it wins both merges. The first flags the
    // conflict; the second only adds to it, without a patch, so `copy.users`
    // stays shared with the version that merge superseded.
    it("a clone of a view reads nested objects at its latest version", () => {
      type ListDoc = { users: { name: string }[] }
      const doc = Automerge.from<ListDoc>(
        { users: [{ name: "ignored" }] },
        {
          author,
        },
      )
      const view = Automerge.view(doc, Automerge.getHeads(doc))
      let copy = Automerge.clone(view, { actor: "ee".repeat(16) })
      const set = (by: string, actor: string, name: string) =>
        Automerge.change(Automerge.clone(copy, { author: by, actor }), d => {
          d.users[0] = { name }
        })
      const alice = set(other, "dd".repeat(16), "alice")
      const charlie = set("09".repeat(32), "11".repeat(16), "charlie")
      copy = Automerge.change(copy, d => {
        d.users[0] = { name: "bob" }
      })
      copy = Automerge.merge(copy, alice)
      const superseded = copy
      copy = Automerge.merge(copy, charlie)
      assert.strictEqual(copy.users, superseded.users)
      assert.equal(
        Object.keys(Automerge.getConflicts(copy.users, 0) ?? {}).length,
        3,
      )
    })

    // While a change callback runs, the document being changed is marked
    // superseded. Only its root reads at that mark: its nested objects read
    // the latest document, including the callback's edits so far, as does
    // the proxy.
    it("nested reads during a change callback are at the latest document", () => {
      type NoteDoc = { note: { text: string } }
      const doc = Automerge.from<NoteDoc>(
        { note: { text: "hello" } },
        {
          author,
        },
      )
      const marked = [{ name: "bold", value: true, start: 0, end: 5 }]
      Automerge.change(doc, d => {
        Automerge.mark(d, ["note", "text"], bold, "bold", true)
        assert.deepEqual(Automerge.marks(d.note, ["text"]), marked)
        assert.deepEqual(Automerge.marks(doc.note, ["text"]), marked)
        assert.deepEqual(Automerge.marks(doc, ["note", "text"]), [])
      })
    })

    it("getConflicts reads conflicting lists and text at the view's heads", () => {
      type Values = { l?: number[]; t?: string; x?: number }
      let doc = Automerge.init<Values>({ author })
      doc = Automerge.change(doc, d => {
        d.x = 1
      })
      let theirs = Automerge.clone(doc, { author: other })
      doc = Automerge.change(doc, d => {
        d.l = [1]
        d.t = "a"
      })
      theirs = Automerge.change(theirs, d => {
        d.l = [2]
        d.t = "b"
      })
      const ours = doc
      doc = Automerge.merge(doc, theirs)
      const before = Automerge.getHeads(doc)
      // Each side edits its own value, so both the winner and the value that
      // lost change after `before`. `ours` is superseded by the merge, so
      // its clone is at its own heads and holds only its own value.
      const edit = (side: Automerge.Doc<Values>) =>
        Automerge.change(Automerge.clone(side), d => {
          d.l!.push(3)
          Automerge.splice(d, ["t"], 1, 0, "c")
        })
      doc = Automerge.merge(Automerge.merge(doc, edit(ours)), edit(theirs))
      const values = (key: "l" | "t", at: Automerge.Doc<Values>) =>
        Object.values(Automerge.getConflicts(at, key) ?? {})
          .map(v => JSON.stringify(v))
          .sort()
      assert.deepEqual(values("l", doc), ["[1,3]", "[2,3]"])
      assert.deepEqual(values("t", doc), ['"ac"', '"bc"'])
      const view = Automerge.view(doc, before)
      assert.deepEqual(values("l", view), ["[1]", "[2]"])
      assert.deepEqual(values("t", view), ['"a"', '"b"'])
    })

    // A document superseded by a later change reads at its own view point,
    // like a view, through its root.
    it("reads a superseded document at its own view point", () => {
      let before = Automerge.init<RichDoc>({ author })
      before = Automerge.change(before, d => {
        d.text = "hello"
        d.x = 1
      })
      let theirs = Automerge.clone(before, { author: other })
      theirs = Automerge.change(theirs, d => {
        d.x = 3
      })
      const after = Automerge.merge(
        Automerge.change(before, d => {
          Automerge.mark(d, ["text"], bold, "bold", true)
          Automerge.splitBlock(d, ["text"], 0, block)
          d.m = {}
          d.x = 2
        }),
        theirs,
      )
      assert.notEqual(Automerge.marks(after, ["text"]).length, 0)
      assert.deepEqual(Automerge.marks(before, ["text"]), [])
      assert.deepEqual(Automerge.marksAt(before, ["text"], 1), {})
      assert.deepEqual(Automerge.block(after, ["text"], 0), block)
      assert.equal(Automerge.block(before, ["text"], 0), null)
      assert.notEqual(Automerge.getObjectId(after, "m"), null)
      assert.equal(Automerge.getObjectId(before, "m"), null)
      assert.notEqual(Automerge.getConflicts(after, "x"), undefined)
      assert.equal(Automerge.getConflicts(before, "x"), undefined)
    })

    // A path is followed at the view's heads, so it names the object it
    // named there even after the document replaced it.
    it("follows a path at the view's heads", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.text = "hello"
        Automerge.splitBlock(d, ["text"], 0, block)
        Automerge.mark(d, ["text"], { ...bold, start: 1, end: 6 }, "bold", true)
      })
      const before = Automerge.getHeads(doc)
      const cursor = Automerge.getCursor(doc, ["text"], 1)
      doc = Automerge.change(doc, d => {
        d.text = "other"
      })
      const view = Automerge.view(doc, before)
      assert.equal(view.text, "\ufffchello")
      assert.deepEqual(Automerge.marks(view, ["text"]), [
        { name: "bold", value: true, start: 1, end: 6 },
      ])
      assert.deepEqual(Automerge.marksAt(view, ["text"], 1), { bold: true })
      assert.equal(Automerge.spans(view, ["text"]).length, 2)
      assert.deepEqual(Automerge.block(view, ["text"], 0), block)
      assert.equal(Automerge.getCursorPosition(view, ["text"], cursor), 1)
      assert.equal(Automerge.getCursor(view, ["text"], 1), cursor)
    })

    it("diffPath follows its path at after", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.m = {}
      })
      const before = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.m!.a = 1
      })
      const after = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.m = { a: 2 }
      })
      assert.deepEqual(Automerge.diffPath(doc, ["m"], before, after), [
        { action: "put", path: ["m", "a"], value: 1 },
      ])
    })

    it("getObjectId is at the view's heads", () => {
      let doc = Automerge.init<RichDoc>({ author })
      doc = Automerge.change(doc, d => {
        d.x = 1
      })
      const before = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.m = {}
      })
      assert.notEqual(Automerge.getObjectId(doc, "m"), null)
      assert.equal(
        Automerge.getObjectId(Automerge.view(doc, before), "m"),
        null,
      )
    })
  })
})
