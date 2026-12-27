import * as assert from "assert"
import * as Automerge from "../src/index.js"

describe("Automerge", () => {
  describe("changeAt", () => {
    it("should be able to change a doc at a prior state", () => {
      let doc1 = Automerge.init<{ text: string }>()
      doc1 = Automerge.change(doc1, d => (d.text = "aaabbbccc"))
      const heads1 = Automerge.getHeads(doc1)
      doc1 = Automerge.change(doc1, d => {
        Automerge.splice(d, ["text"], 3, 3, "BBB")
      })
      assert.deepEqual(doc1.text, "aaaBBBccc")
      doc1 = Automerge.changeAt(doc1, heads1, d => {
        assert.deepEqual(d.text, "aaabbbccc")
        Automerge.splice(d, ["text"], 2, 3, "XXX")
        assert.deepEqual(d.text, "aaXXXbccc")
      }).newDoc
      assert.deepEqual(doc1.text, "aaXXXBBBccc")
    })

    it("should leave multiple heads intact on empty changes", () => {
      let doc1 = Automerge.init<{ text: string; [key: string]: string }>()
      doc1 = Automerge.change(doc1, d => (d.text = "aaabbbccc"))
      const headsBeforeFork = Automerge.getHeads(doc1)

      // Create a fork
      let doc2 = Automerge.clone(doc1)
      doc2 = Automerge.change(doc2, d => (d.doc2 = "doc2"))

      doc1 = Automerge.change(doc1, d => (d.doc1 = "doc1"))

      // Merge the fork back in
      doc1 = Automerge.merge(doc1, doc2)

      // We have a forked history
      assert.equal(Automerge.getHeads(doc1).length, 2)

      // now make an empty changeAt
      // eslint-disable-next-line @typescript-eslint/no-empty-function
      doc1 = Automerge.changeAt(doc1, headsBeforeFork, _d => {}).newDoc

      // We didn't do anything, heads shouldn't have changed
      assert.equal(Automerge.getHeads(doc1).length, 2)
    })

    it("should return the heads of the change document from changeAt", () => {
      let doc1 = Automerge.init<{ text: string; [key: string]: string }>()
      doc1 = Automerge.change(doc1, d => (d.text = "aaabbbccc"))

      // Create a fork
      let doc2 = Automerge.clone(doc1)
      doc2 = Automerge.change(doc2, d => (d.doc2 = "doc2"))
      const headsOnFork = Automerge.getHeads(doc2)

      doc1 = Automerge.change(doc1, d => (d.doc1 = "doc1"))
      const doc1Heads = Automerge.getHeads(doc1)

      // Merge the fork back in
      doc1 = Automerge.merge(doc1, doc2)

      // We now have a forked history, we want to changeAt on the first head
      const { newDoc, newHeads } = Automerge.changeAt(doc1, doc1Heads, d => {
        d.text = "changed"
      })
      doc1 = newDoc

      // The heads of the document should now be the heads returned from changeAt,
      // plus the heads of the unchanged fork
      const expectedHeads = new Set([...headsOnFork, ...newHeads!])
      const actualHeads = new Set(Automerge.getHeads(doc1))
      assert.deepEqual(actualHeads, expectedHeads)
    })

    describe("the document it is given", () => {
      type Doc = { x?: number; y?: number; z?: number }

      /** Puts `x` then `y`; the heads after `x` and after `y`. */
      function puts() {
        let doc = Automerge.init<Doc>()
        doc = Automerge.change(doc, d => {
          d.x = 1
        })
        const first = Automerge.getHeads(doc)
        doc = Automerge.change(doc, d => {
          d.y = 2
        })
        return { doc, first, heads: Automerge.getHeads(doc) }
      }

      it("stays at its own heads", () => {
        const { doc, first, heads } = puts()
        Automerge.changeAt(doc, first, d => {
          d.z = 3
        })
        assert.deepEqual(Automerge.getHeads(doc), heads)
        assert.deepEqual(Automerge.getViewPoint(doc), {
          heads,
          writeFrontier: {},
        })
        assert.deepEqual(Automerge.toJS(doc), { x: 1, y: 2 })
      })

      for (const outcome of ["throws", "makes no edits"]) {
        it(`leaves the next change intact when changeAt ${outcome}`, () => {
          const { doc, first, heads } = puts()
          if (outcome === "throws") {
            assert.throws(() => {
              Automerge.changeAt(doc, first, d => {
                d.x = 42
                throw new Error("cancel")
              })
            }, /cancel/)
          } else {
            Automerge.changeAt(doc, first, () => undefined)
          }

          assert.deepStrictEqual(Automerge.getHeads(doc), heads)
          const patches: Automerge.Patch[] = []
          const next = Automerge.change(
            doc,
            { patchCallback: p => patches.push(...p) },
            d => {
              d.z = d.y
            },
          )
          assert.deepStrictEqual(Automerge.toJS(next), { x: 1, y: 2, z: 2 })
          assert.deepStrictEqual(patches, [
            { action: "put", path: ["z"], value: 2 },
          ])
        })
      }

      // The cached patches come from isolating at the scope and integrating
      // again, so they need not be minimal; but they take the given document
      // to the new one.
      it("is where the new document's cached patches start", () => {
        const { doc, first, heads } = puts()
        const { newDoc } = Automerge.changeAt(doc, first, d => {
          d.z = 3
        })
        const after = Automerge.getHeads(newDoc)
        const cached = Automerge.diff(newDoc, heads, after)
        // A cache hit returns the very same array.
        assert.strictEqual(Automerge.diff(newDoc, heads, after), cached)
        // Replay the root-level map patches onto the given document.
        const replayed: Record<string, unknown> = Automerge.toJS(doc)
        for (const patch of cached) {
          const key = patch.path[0] as string
          if (patch.action === "put") replayed[key] = patch.value
          else if (patch.action === "del") delete replayed[key]
          else assert.fail(`unexpected ${patch.action} patch`)
        }
        assert.deepEqual(replayed, Automerge.toJS(newDoc))
        assert.deepEqual(replayed, { x: 1, y: 2, z: 3 })
      })
    })

    describe("materialization", () => {
      it("materializes a historical nested edit after a concurrent list insertion", () => {
        let doc = Automerge.from({
          items: [
            { id: "a", n: 1 },
            { id: "b", n: 2 },
          ],
        })

        const oldHeads = Automerge.getHeads(doc)

        // Shift "a" from index 0 to index 1 in the live document.
        doc = Automerge.change(doc, d => {
          d.items.unshift({ id: "z", n: 0 })
        })

        // Make a concurrent change based on the historical state, where "a"
        // was still at index 0.
        const result = Automerge.changeAt(doc, oldHeads, d => {
          d.items[0].n = 99
        })

        // The CRDT history contains the correct merged value.
        const rematerialized = Automerge.view(
          result.newDoc,
          Automerge.getHeads(result.newDoc),
        )

        assert.deepStrictEqual(rematerialized.items, [
          { id: "z", n: 0 },
          { id: "a", n: 99 },
          { id: "b", n: 2 },
        ])

        // The snapshot returned by changeAt should contain the same value.
        assert.deepStrictEqual(result.newDoc.items, [
          { id: "z", n: 0 },
          { id: "a", n: 99 },
          { id: "b", n: 2 },
        ])
      })
    })

    // Regression test for issue #1270:
    // clone() + changeAt() with a splice should not produce duplicate content
    it("should not duplicate splice results with clone + changeAt", () => {
      let doc = Automerge.change(
        Automerge.init<{ text: string }>(),
        doc => {
          doc.text = ""
        },
      )
      const heads = Automerge.getHeads(doc)
      doc = Automerge.change(doc, doc =>
        Automerge.splice(doc, ["text"], 0, 0, "def"),
      )

      const result = Automerge.changeAt(
        Automerge.clone(doc),
        heads,
        doc => {
          Automerge.splice(doc, ["text"], 0, 0, "abc")
        },
      )

      assert.strictEqual(
        result.newDoc.text,
        "abcdef",
        `Expected "abcdef" but got "${result.newDoc.text}"`,
      )
    })
  })
})
