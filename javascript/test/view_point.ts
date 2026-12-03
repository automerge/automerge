import { default as assert } from "assert"
import * as Automerge from "../src/entrypoints/fullfat_node.js"

// `ViewPoint` at the JS boundary: the shape, the constructors, equality, and
// that the `Heads | ViewPoint` APIs accept both forms. Reads do not consult
// the write-frontier carried by a view point yet, so every read here produces
// the same result whichever form is passed.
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
    it("has the document heads and pins an empty write-frontier", () => {
      const { doc } = twoChanges()
      const vp = Automerge.getViewPoint(doc)
      assert.deepEqual(vp.heads, Automerge.getHeads(doc))
      assert.deepEqual(vp.writeFrontier, {})
    })

    it("pins the masked authors", () => {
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

    it("on a view is at the view heads", () => {
      const { doc, before } = twoChanges()
      const view = Automerge.view(doc, before)
      const vp = Automerge.getViewPoint(view)
      assert.deepEqual(vp.heads, before)
      assert.deepEqual(vp.writeFrontier, {})
    })
  })

  describe("viewAt", () => {
    it("pins the current write-frontier onto bare heads", () => {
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

    it("leaves an already pinned view point unchanged", () => {
      let { doc, before } = twoChanges()
      const pinned = { heads: before, writeFrontier: {} }
      doc = Automerge.maskAuthor(doc, author, [])
      assert.deepEqual(Automerge.viewAt(doc, pinned), pinned)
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

    it("never equates following and pinned", () => {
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
})
