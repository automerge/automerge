import * as assert from "assert"
import * as Automerge from "../src/index.js"
import { Patch, type List } from "../src/index.js"

describe("patches", () => {
  describe("the patchCallback", () => {
    // `info.before` is the document the operation superseded, so it reads at
    // its own view point, as it does once the operation returns.
    describe("its before document", () => {
      type Doc = { x?: number; y?: number }
      const author = "07".repeat(32)

      /** `ours` has `x`, `theirs` also `y`. */
      function diverged(patchCallback?: Automerge.PatchCallback<Doc>) {
        const ours = Automerge.from<Doc>({ x: 1 }, { author, patchCallback })
        const theirs = Automerge.change(Automerge.clone(ours), d => {
          d.y = 2
        })
        return { ours, theirs }
      }

      /** A callback that records what `info.before` reads. */
      function recorder() {
        const seen: { heads?: Automerge.Heads; value?: Doc } = {}
        const callback: Automerge.PatchCallback<Doc> = (_, info) => {
          seen.heads = Automerge.getHeads(info.before)
          seen.value = Automerge.toJS(info.before)
        }
        return { seen, callback }
      }

      it("is at its own heads during merge", () => {
        const { seen, callback } = recorder()
        const { ours, theirs } = diverged(callback)
        Automerge.merge(ours, theirs)
        assert.deepEqual(seen.heads, Automerge.getHeads(ours))
        assert.deepEqual(seen.value, { x: 1 })
      })

      it("is at its own heads during loadIncremental", () => {
        const { seen, callback } = recorder()
        const { ours, theirs } = diverged()
        const bytes = Automerge.saveSince(theirs, Automerge.getHeads(ours))
        Automerge.loadIncremental(ours, bytes, { patchCallback: callback })
        assert.deepEqual(seen.heads, Automerge.getHeads(ours))
        assert.deepEqual(seen.value, { x: 1 })
      })

      it("is at its own heads during receiveSyncMessage", () => {
        const { seen, callback } = recorder()
        let { ours, theirs } = diverged()
        let ourSync = Automerge.initSyncState()
        let theirSync = Automerge.initSyncState()
        for (let round = 0; round < 10 && !seen.heads; round++) {
          let message: Automerge.SyncMessage | null
          ;[ourSync, message] = Automerge.generateSyncMessage(ours, ourSync)
          if (message) {
            ;[theirs, theirSync] = Automerge.receiveSyncMessage(
              theirs,
              theirSync,
              message,
            )
          }
          ;[theirSync, message] = Automerge.generateSyncMessage(
            theirs,
            theirSync,
          )
          if (message) {
            const before = ours
            ;[ours, ourSync] = Automerge.receiveSyncMessage(
              ours,
              ourSync,
              message,
              { patchCallback: callback },
            )
            if (seen.heads) {
              assert.deepEqual(seen.heads, Automerge.getHeads(before))
              assert.deepEqual(seen.value, { x: 1 })
            }
          }
        }
        assert.ok(seen.heads, "sync never delivered the change")
      })

      it("is under its own write-frontier during maskAuthor", () => {
        const { seen, callback } = recorder()
        let doc = Automerge.from<Doc>({ x: 1 }, { author })
        const first = Automerge.getHeads(doc)
        doc = Automerge.change(doc, d => {
          d.y = 2
        })
        Automerge.maskAuthor(doc, author, first, { patchCallback: callback })
        assert.deepEqual(seen.value, { x: 1, y: 2 })
      })

      it("is under its own write-frontier during revealAuthor", () => {
        const { seen, callback } = recorder()
        let doc = Automerge.from<Doc>({ x: 1 }, { author })
        const first = Automerge.getHeads(doc)
        doc = Automerge.change(doc, d => {
          d.y = 2
        })
        doc = Automerge.maskAuthor(doc, author, first)
        Automerge.revealAuthor(doc, author, { patchCallback: callback })
        assert.deepEqual(seen.value, { x: 1 })
      })

      // The change is committed before the callback runs, so `doc` is
      // superseded even though `change` throws.
      it("stays at its own heads when the callback of change throws", () => {
        const doc = Automerge.from<Doc>(
          { x: 1 },
          {
            patchCallback: (_, info) => {
              if (info.source === "change") throw new Error("callback failed")
            },
          },
        )
        const heads = Automerge.getHeads(doc)
        assert.throws(
          () =>
            Automerge.change(doc, d => {
              d.y = 2
            }),
          /callback failed/,
        )
        assert.deepEqual(Automerge.getHeads(doc), heads)
        assert.deepEqual(Automerge.toJS(doc), { x: 1 })
        assert.throws(
          () =>
            Automerge.change(doc, d => {
              d.y = 3
            }),
          /outdated document/,
        )
        // The committed change is still saved with the document.
        const recovered = Automerge.load<Doc>(Automerge.save(doc))
        assert.deepEqual(Automerge.toJS(recovered), { x: 1, y: 2 })
      })

      it("stays at its own heads when the callback of changeAt throws", () => {
        let doc = Automerge.from<Doc>(
          { x: 1 },
          {
            patchCallback: (_, info) => {
              if (info.source === "changeAt") {
                throw new Error("callback failed")
              }
            },
          },
        )
        const first = Automerge.getHeads(doc)
        doc = Automerge.change(doc, d => {
          d.y = 2
        })
        const heads = Automerge.getHeads(doc)
        assert.throws(
          () =>
            Automerge.changeAt(doc, first, d => {
              d.x = 3
            }),
          /callback failed/,
        )
        assert.deepEqual(Automerge.getHeads(doc), heads)
        assert.deepEqual(Automerge.toJS(doc), { x: 1, y: 2 })
        assert.throws(
          () =>
            Automerge.change(doc, d => {
              d.y = 3
            }),
          /outdated document/,
        )
      })

      it("stays at its own heads when the callback throws", () => {
        const { ours, theirs } = diverged((_, info) => {
          if (info.source === "merge") throw new Error("callback failed")
        })
        const heads = Automerge.getHeads(ours)
        assert.throws(() => Automerge.merge(ours, theirs), /callback failed/)
        assert.deepEqual(Automerge.getHeads(ours), heads)
        assert.deepEqual(Automerge.toJS(ours), { x: 1 })
      })
    })

    it("should provide access to before and after states", () => {
      const doc = Automerge.init<{ count: number }>()
      const headsBefore = Automerge.getHeads(doc)
      let headsAfter

      const newDoc = Automerge.change(
        doc,
        {
          patchCallback: (_, patchInfo) => {
            assert.deepEqual(Automerge.getHeads(patchInfo.before), headsBefore)
            headsAfter = Automerge.getHeads(patchInfo.after) // => error: recursive use of an object detected which would lead to unsafe aliasing in rust
          },
        },
        doc => {
          doc.count = 1
        },
      )
      assert.deepEqual(headsAfter, Automerge.getHeads(newDoc))
    })

    it("should provide correct before and after states when an array has a value deleted", () => {
      const doc = Automerge.from<{ list: string[] }>({ list: ["a", "b", "c"] })

      const newDoc = Automerge.change(
        doc,
        {
          patchCallback: (_, patchInfo) => {
            assert.deepEqual(
              patchInfo.before.list,
              ["a", "b", "c"],
              "before should be the original list",
            )
            assert.deepEqual(patchInfo.after.list, ["a", "c"])
          },
        },
        doc => {
          Automerge.deleteAt(doc.list, 1)
        },
      )
      assert.deepEqual(newDoc, { list: ["a", "c"] })
    })

    it("should provide correct before and after states when an object property has been removed", () => {
      const doc = Automerge.from<{ obj: { a: string; b?: string } }>({
        obj: { a: "a", b: "b" },
      })

      const newDoc = Automerge.change(
        doc,
        {
          patchCallback: (_, patchInfo) => {
            assert.deepEqual(
              patchInfo.before.obj,
              { a: "a", b: "b" },
              "before should be the original object",
            )
            assert.deepEqual(patchInfo.after.obj, { a: "a" })
          },
        },
        doc => {
          delete doc.obj.b
        },
      )

      assert.deepEqual(newDoc, { obj: { a: "a" } })
    })
  })

  describe("the diff function", () => {
    // `diff` caches the patches of the operation that made a document. A
    // cache hit returns the very same array.
    describe("cache of the most recent patches", () => {
      type Doc = { x?: number; y?: number }

      /** `ours` has `x`, `theirs` also `y`. */
      function diverged() {
        const ours = Automerge.from<Doc>({ x: 1 })
        const theirs = Automerge.change(Automerge.clone(ours), d => {
          d.y = 2
        })
        return { ours, theirs }
      }

      function assertCached(
        before: Automerge.Doc<Doc>,
        after: Automerge.Doc<Doc>,
      ) {
        const from = Automerge.getHeads(before)
        const to = Automerge.getHeads(after)
        const patches = Automerge.diff(after, from, to)
        assert.deepEqual(patches, [{ action: "put", path: ["y"], value: 2 }])
        assert.strictEqual(Automerge.diff(after, from, to), patches)
      }

      it("holds after change", () => {
        const { ours } = diverged()
        const after = Automerge.change(ours, d => {
          d.y = 2
        })
        assertCached(ours, after)
      })

      it("holds after merge", () => {
        const { ours, theirs } = diverged()
        assertCached(ours, Automerge.merge(ours, theirs))
      })

      it("holds after loadIncremental", () => {
        const { ours, theirs } = diverged()
        const bytes = Automerge.saveSince(theirs, Automerge.getHeads(ours))
        assertCached(ours, Automerge.loadIncremental(ours, bytes))
      })

      it("holds after receiveSyncMessage", () => {
        let { ours, theirs } = diverged()
        let ourSync = Automerge.initSyncState()
        let theirSync = Automerge.initSyncState()
        for (let round = 0; round < 10; round++) {
          let message: Automerge.SyncMessage | null
          ;[ourSync, message] = Automerge.generateSyncMessage(ours, ourSync)
          if (message) {
            ;[theirs, theirSync] = Automerge.receiveSyncMessage(
              theirs,
              theirSync,
              message,
            )
          }
          ;[theirSync, message] = Automerge.generateSyncMessage(
            theirs,
            theirSync,
          )
          if (message) {
            const before = ours
            ;[ours, ourSync] = Automerge.receiveSyncMessage(
              ours,
              ourSync,
              message,
            )
            if (
              !Automerge.equals(
                Automerge.getHeads(before),
                Automerge.getHeads(ours),
              )
            ) {
              assertCached(before, ours)
              return
            }
          }
        }
        assert.fail("sync never delivered the change")
      })
    })

    it("should return a set of patches", () => {
      const doc = Automerge.from<{ birds: string[]; fish?: string[] }>({
        birds: ["goldfinch"],
      })
      const before = Automerge.getHeads(doc)
      const newDoc = Automerge.change(doc, doc => {
        doc.birds.push("greenfinch")
        doc.fish = ["cod"] as unknown as List<string>
      })
      const after = Automerge.getHeads(newDoc)
      const patches = Automerge.diff(newDoc, before, after)
      assert.deepEqual(patches, [
        { action: "put", path: ["fish"], value: [] },
        { action: "insert", path: ["birds", 1], values: [""] },
        { action: "splice", path: ["birds", 1, 0], value: "greenfinch" },
        { action: "insert", path: ["fish", 0], values: [""] },
        { action: "splice", path: ["fish", 0, 0], value: "cod" },
      ])
    })

    it("should throw a nice exception if before or after are not an array", () => {
      let doc = Automerge.from({ text: "hello world" })
      const goodBefore = Automerge.getHeads(doc)

      doc = Automerge.change(doc, d => {
        Automerge.splice(d, ["text"], 0, 0, "hello ")
      })

      const goodAfter = Automerge.getHeads(doc)

      let invalidInputs = [null, "", "ab", ["ab"]]

      for (const invalidInput of invalidInputs) {
        assert.throws(
          () => Automerge.diff(doc, invalidInput as any, goodAfter),
          /invalid before/,
        )
        assert.throws(
          () => Automerge.diff(doc, goodBefore, invalidInput as any),
          /invalid after/,
        )
      }
    })

    it("should allow diffing a sub-object", () => {
      let doc = Automerge.from({
        a: 1,
        foo: { b: 1, bar: { c: 1, baz: { d: 1 } } },
      })
      const h1 = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.a = 2
        d.foo.b = 2
        d.foo.bar.c = 2
        d.foo.bar.baz.d = 2
      })
      const h2 = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.foo.bar.baz.d = 3
      })
      const h3 = Automerge.getHeads(doc)
      doc = Automerge.change(doc, d => {
        d.a = 4
        d.foo.b = 4
        d.foo.bar.c = 4
        d.foo.bar.baz = { d: 4 }
      })
      const h4 = Automerge.getHeads(doc)
      const patches1 = Automerge.diff(doc, h1, h4)
      assert.deepEqual(patches1, [
        { action: "put", path: ["a"], value: 4 },
        { action: "put", path: ["foo", "b"], value: 4 },
        { action: "put", path: ["foo", "bar", "baz"], value: {} },
        { action: "put", path: ["foo", "bar", "c"], value: 4 },
        { action: "put", path: ["foo", "bar", "baz", "d"], value: 4 },
      ])
      const patches2 = Automerge.diffPath(doc, ["foo", "bar"], h1, h4)
      assert.deepEqual(patches2, [
        { action: "put", path: ["foo", "bar", "baz"], value: {} },
        { action: "put", path: ["foo", "bar", "c"], value: 4 },
        { action: "put", path: ["foo", "bar", "baz", "d"], value: 4 },
      ])
      const patches2_shallow = Automerge.diffPath(doc, ["foo", "bar"], h1, h4, {
        recursive: false,
      })
      assert.deepEqual(patches2_shallow, [
        { action: "put", path: ["foo", "bar", "baz"], value: {} },
        { action: "put", path: ["foo", "bar", "c"], value: 4 },
      ])
      const patches3 = Automerge.diffPath(doc, ["foo", "bar", "baz"], h1, h4)
      assert.deepEqual(patches3, [
        { action: "put", path: ["foo", "bar", "baz", "d"], value: 4 },
      ])
      const patches4 = Automerge.diffPath(doc, ["foo", "bar"], h2, h3)
      assert.deepEqual(patches4, [
        { action: "put", path: ["foo", "bar", "baz", "d"], value: 3 },
      ])
      const patches5 = Automerge.diffPath(doc, ["foo", "bar"], h3, h2)
      assert.deepEqual(patches5, [
        { action: "put", path: ["foo", "bar", "baz", "d"], value: 2 },
      ])
      const patches5_repeat = Automerge.diffPath(doc, ["foo", "bar"], h3, h2)
      assert.deepEqual(patches5_repeat, [
        { action: "put", path: ["foo", "bar", "baz", "d"], value: 2 },
      ])
      const patches6 = Automerge.diffPath(doc, ["foo", "bar"], [], h4)
      assert.deepEqual(patches6, [
        { action: "put", path: ["foo", "bar", "baz"], value: {} },
        { action: "put", path: ["foo", "bar", "c"], value: 4 },
        { action: "put", path: ["foo", "bar", "baz", "d"], value: 4 },
      ])
      const patches6_shallow = Automerge.diffPath(doc, ["foo", "bar"], [], h4, {
        recursive: false,
      })
      assert.deepEqual(patches6_shallow, [
        { action: "put", path: ["foo", "bar", "baz"], value: {} },
        { action: "put", path: ["foo", "bar", "c"], value: 4 },
      ])
      const patches7 = Automerge.diffPath(doc, ["foo", "bar"], h3, h4)
      assert.deepEqual(patches7, [
        { action: "put", path: ["foo", "bar", "baz"], value: {} },
        { action: "put", path: ["foo", "bar", "c"], value: 4 },
        { action: "put", path: ["foo", "bar", "baz", "d"], value: 4 },
      ])
      const patches7_shallow = Automerge.diffPath(doc, ["foo", "bar"], h3, h4, {
        recursive: false,
      })
      assert.deepEqual(patches7_shallow, [
        { action: "put", path: ["foo", "bar", "baz"], value: {} },
        { action: "put", path: ["foo", "bar", "c"], value: 4 },
      ])
    })
  })

  it("should correctly diff the reverse of deleting a string value on next", () => {
    const doc = Automerge.from<{ list: string[] }>({ list: ["a", "b", "c"] })

    Automerge.change(
      doc,
      {
        patchCallback: (_, patchInfo) => {
          const reverse = Automerge.diff(
            patchInfo.after,
            Automerge.getHeads(patchInfo.after),
            Automerge.getHeads(patchInfo.before),
          )
          assert.deepEqual(reverse, [
            { action: "insert", path: ["list", 1], values: [""] },
            { action: "splice", path: ["list", 1, 0], value: "b" },
          ])
        },
      },
      doc => {
        Automerge.deleteAt(doc.list, 1)
      },
    )
  })

  it("should produce correct patches during changeAt", () => {
    // This test exercises the bug reported in https://github.com/automerge/automerge/issues/951
    //
    // The problem was that the patches emitted by changeAt erroenously included
    // patches for objects that are not visible in the final state of the document
    // which cause garbled content. This was especially difficult to track down
    // because it was only triggered by larger patches

    let doc = Automerge.init<{ name?: string; color?: string }>()

    let beginning = Automerge.getHeads(doc)

    doc = Automerge.change(doc, (d: any) => {
      d.name = "a".repeat(100) // Bug is triggered by more than 100 patches
    })

    doc = Automerge.changeAt(doc, beginning, (d: any) => {
      d.color = "red"
    }).newDoc

    doc = Automerge.changeAt(doc, beginning, (d: any) => {
      d.color = "unset"
    }).newDoc
    // The bug manifested as `doc.color` being "usetred" rather than the expected "unset"
    assert.deepStrictEqual(doc.color, "unset")
  })

  describe("the applyPatches function", () => {
    describe("block marker patches", () => {
      const textPath = ["content", 0, "text"]
      const initialBlock = () => ({
        type: "paragraph",
        parents: ["blockquote", "aside"],
        attrs: { level: 1, label: "old", keep: true },
      })
      const untouchedBlock = { type: "paragraph", parents: [], attrs: {} }

      function sourceDoc() {
        const doc = Automerge.from({ content: [{ text: "Hi!" }] })
        return Automerge.change(doc, d => {
          Automerge.splitBlock(d, textPath, 2, initialBlock())
          Automerge.splitBlock(d, textPath, 4, untouchedBlock)
        })
      }

      for (const inDocument of [false, true]) {
        for (const asText of [false, true]) {
          describe(`on ${asText ? "text" : "an array of marker objects"} ${inDocument ? "inside change()" : "in plain JS"}`, () => {
            function targetDoc() {
              if (inDocument && asText) return sourceDoc()
              // This array uses text offsets: one entry per character/marker.
              // It is not spans(), whose text runs and {type, value} wrappers
              // do not match the paths in raw patches.
              const text = asText
                ? "Hi\ufffc!\ufffc"
                : ["H", "i", initialBlock(), "!", untouchedBlock]
              const value = { content: [{ text }] }
              return inDocument ? Automerge.from(value) : value
            }

            function apply(
              doc: ReturnType<typeof targetDoc>,
              patches: Patch[],
            ) {
              if (inDocument) {
                return Automerge.change(doc, d =>
                  Automerge.applyPatches(d, patches),
                )
              }
              Automerge.applyPatches(doc, patches)
              return doc
            }

            function assertResult(
              doc: ReturnType<typeof targetDoc>,
              expected: ReturnType<typeof initialBlock>,
            ) {
              if (asText) {
                assert.strictEqual(doc.content[0].text, "Hi\ufffc!\ufffc")
                if (inDocument) {
                  assert.deepStrictEqual(Automerge.spans(doc, textPath), [
                    { type: "text", value: "Hi" },
                    { type: "block", value: expected },
                    { type: "text", value: "!" },
                    { type: "block", value: untouchedBlock },
                  ])
                }
              } else {
                assert.deepStrictEqual(doc.content[0].text, [
                  "H",
                  "i",
                  expected,
                  "!",
                  untouchedBlock,
                ])
              }
            }

            it("should replay patches emitted by updateBlock", () => {
              const before = sourceDoc()
              const expected = {
                type: "heading",
                parents: ["section"],
                attrs: { level: 2, label: "new", keep: true },
              }
              const after = Automerge.change(before, d => {
                Automerge.updateBlock(d, textPath, 2, expected)
              })
              const patches = Automerge.diff(
                after,
                Automerge.getHeads(before),
                Automerge.getHeads(after),
              )
              // Check that this exercises updates below the marker, not just
              // the deletion/insertion which replaces the marker itself.
              assert.ok(patches.some(p => p.path.length > textPath.length + 1))
              const doc = apply(targetDoc(), patches)
              assertResult(doc, expected)
            })

            it("should apply nested edits without replacing unrelated fields or markers", () => {
              const blockPath = [...textPath, 2]
              const patches: Patch[] = [
                {
                  action: "put",
                  path: [...blockPath, "attrs", "level"],
                  value: 3,
                },
                { action: "del", path: [...blockPath, "parents", 0] },
                {
                  action: "insert",
                  path: [...blockPath, "parents", 1],
                  values: ["section"],
                },
                {
                  action: "del",
                  path: [...blockPath, "attrs", "label", 0],
                  length: 3,
                },
                {
                  action: "splice",
                  path: [...blockPath, "attrs", "label", 0],
                  value: "new",
                },
              ]
              const doc = apply(targetDoc(), patches)
              assertResult(doc, {
                type: "paragraph",
                parents: ["aside", "section"],
                attrs: { level: 3, label: "new", keep: true },
              })
            })
          })
        }
      }

      it("should return a detached block which must be written back explicitly", () => {
        const before = sourceDoc()
        const after = Automerge.change(before, d => {
          const value = Automerge.block(d, textPath, 2)!
          assert.strictEqual(Automerge.isAutomerge(value), false)
          Automerge.applyPatch(value, {
            action: "put",
            path: ["attrs", "level"],
            value: 3,
          })
          assert.deepStrictEqual(
            Automerge.block(d, textPath, 2),
            initialBlock(),
          )
          Automerge.updateBlock(d, textPath, 2, value)
        })
        assert.deepStrictEqual(Automerge.block(after, textPath, 2), {
          ...initialBlock(),
          attrs: { ...initialBlock().attrs, level: 3 },
        })
        assert.deepStrictEqual(Automerge.spans(before, textPath), [
          { type: "text", value: "Hi" },
          { type: "block", value: initialBlock() },
          { type: "text", value: "!" },
          { type: "block", value: untouchedBlock },
        ])
      })

      it("should reject a path through text which does not point to a block", () => {
        assert.throws(
          () =>
            Automerge.change(sourceDoc(), d => {
              Automerge.applyPatch(d, {
                action: "put",
                path: [...textPath, 1, "type"],
                value: "heading",
              })
            }),
          /Invalid block path/,
        )
      })

      for (const text of [null, 123]) {
        it(`should reject a block update path through ${text}`, () => {
          const patch: Patch = {
            action: "put",
            path: ["text", 0, "type"],
            value: "heading",
          }
          assert.throws(
            () => Automerge.applyPatch({ text }, patch),
            /Invalid path/,
          )
          assert.throws(
            () =>
              Automerge.change(Automerge.from({ text }), d => {
                Automerge.applyPatch(d, patch)
              }),
            /Invalid path/,
          )
        })
      }

      it("should insert multiple adjacent markers in text in order", () => {
        const values = [initialBlock(), untouchedBlock]
        const patch: Patch = { action: "insert", path: ["text", 1], values }
        let doc = Automerge.from({ text: "ab" })
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(Automerge.spans(doc, ["text"]), [
          { type: "text", value: "a" },
          ...values.map(value => ({ type: "block", value })),
          { type: "text", value: "b" },
        ])
        const plain = { text: "ab" }
        Automerge.applyPatches(plain, [patch])
        assert.strictEqual(plain.text, "a\ufffc\ufffcb")
      })

      for (const value of [null, 1, "not a marker", []]) {
        it(`should reject inserting ${JSON.stringify(value)} as a block marker in a document`, () => {
          assert.throws(
            () =>
              Automerge.change(Automerge.from({ text: "" }), d => {
                Automerge.applyPatch(d, {
                  action: "insert",
                  path: ["text", 0],
                  values: [value],
                })
              }),
            /block marker is not an object/,
          )
        })
      }

      it("should reject inserting into a target which is neither an array nor text", () => {
        const patch: Patch = {
          action: "insert",
          path: ["text", 0],
          values: [{}],
        }
        assert.throws(
          () => Automerge.applyPatch({ text: 123 }, patch),
          /target is not an array or string/,
        )
        assert.throws(
          () =>
            Automerge.change(Automerge.from({ text: 123 }), d => {
              Automerge.applyPatch(d, patch)
            }),
          /target is not an array or string/,
        )
      })
    })

    describe("when applying to an automerge document", () => {
      it("should apply a map update", () => {
        let doc = Automerge.from<{ foo: { bar: string } }>({
          foo: { bar: "baz" },
        })
        const patch: Patch = {
          action: "put",
          path: ["foo", "bar"],
          value: "qux",
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo.bar, "qux")
      })

      it("should apply a map deletion patch", () => {
        let doc = Automerge.from<{ foo: { bar?: string } }>({
          foo: { bar: "baz" },
        })
        const patch: Patch = {
          action: "del",
          path: ["foo", "bar"],
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo.bar, undefined)
      })

      it("should apply a map deletion patch with numeric key", () => {
        let doc = Automerge.from<{ foo: { 1?: string } }>({
          foo: { 1: "baz" },
        })
        const patch: Patch = {
          action: "del",
          path: ["foo", "1"],
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo[1], undefined)
      })

      it("should apply a list update patch", () => {
        let doc = Automerge.from<{ foo: string[] }>({ foo: ["bar"] })
        const patch: Patch = {
          action: "put",
          path: ["foo", 0],
          value: "baz",
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo[0], "baz")
      })

      it("should apply a list insertion patch", () => {
        let doc = Automerge.from<{ foo: string[] }>({ foo: ["bar"] })
        const patch: Patch = {
          action: "insert",
          path: ["foo", 1],
          values: ["baz", "qux"],
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo, ["bar", "baz", "qux"])
      })

      it("should apply a list deletion patch without length", () => {
        let doc = Automerge.from<{ foo: string[] }>({
          foo: ["bar", "baz", "qux"],
        })
        const patch: Patch = {
          action: "del",
          path: ["foo", 1],
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo, ["bar", "qux"])
      })

      it("should apply a list deletion patch with length", () => {
        let doc = Automerge.from<{ foo: string[] }>({
          foo: ["bar", "baz", "qux"],
        })
        const patch: Patch = {
          action: "del",
          path: ["foo", 0],
          length: 2,
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo, ["qux"])
      })

      it("should apply a text splice patch", () => {
        let doc = Automerge.from<{ foo: string }>({ foo: "bar" })
        const patch: Patch = {
          action: "splice",
          path: ["foo", 3],
          value: "baz",
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo, "barbaz")
      })

      it("should apply a text deletion patch without length", () => {
        let doc = Automerge.from<{ foo: string }>({ foo: "bar" })
        const patch: Patch = {
          action: "del",
          path: ["foo", 0],
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo, "ar")
      })

      it("should apply a text deletion patch with length", () => {
        let doc = Automerge.from<{ foo: string }>({ foo: "bar" })
        const patch: Patch = {
          action: "del",
          path: ["foo", 0],
          length: 2,
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo, "r")
      })

      it("should apply an increment patch", () => {
        let doc = Automerge.from<{ foo: Automerge.Counter }>({
          foo: new Automerge.Counter(1),
        })
        const patch: Patch = {
          action: "inc",
          path: ["foo"],
          value: 2,
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo.value, 3)
      })

      it("should apply a mark patch", () => {
        let doc = Automerge.from<{ foo: string }>({ foo: "bar" })
        const patch: Patch = {
          action: "mark",
          path: ["foo"],
          marks: [
            {
              name: "bold",
              value: true,
              start: 0,
              end: 2,
            },
          ],
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        const marks = Automerge.marks(doc, ["foo"])
        assert.deepStrictEqual(marks, [
          { name: "bold", value: true, start: 0, end: 2 },
        ])
      })

      it("should apply an unmark patch", () => {
        let doc = Automerge.from<{ foo: string }>({ foo: "bar" })
        doc = Automerge.change(doc, d => {
          Automerge.mark(
            d,
            ["foo"],
            { start: 0, end: 2, expand: "none" },
            "bold",
            true,
          )
        })
        const patch: Patch = {
          action: "unmark",
          path: ["foo"],
          name: "bold",
          start: 0,
          end: 2,
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        const marks = Automerge.marks(doc, ["foo"])
        assert.deepStrictEqual(marks, [])
      })

      it("should apply patches which insert a block marker", () => {
        // Block markers are emitted as an `insert` of an object into the text
        // followed by patches for the marker's attributes
        let doc = Automerge.from<{ text: string }>({ text: "" })
        doc = Automerge.change(doc, d => {
          Automerge.splitBlock(d, ["text"], 0, {
            type: "paragraph",
            parents: [],
            attrs: {},
          })
          Automerge.splice(d, ["text"], 1, 0, "Hello")
          Automerge.splitBlock(d, ["text"], 6, {
            type: "heading",
            parents: ["blockquote"],
            attrs: { level: 2 },
          })
          Automerge.splice(d, ["text"], 7, 0, "World")
        })
        const twoBlocks = Automerge.spans(doc, ["text"])

        // Delete the second block and its text
        const before = Automerge.getHeads(doc)
        doc = Automerge.change(doc, d => Automerge.splice(d, ["text"], 6, 6))
        const after = Automerge.getHeads(doc)
        assert.deepStrictEqual(Automerge.spans(doc, ["text"]), [
          {
            type: "block",
            value: { type: "paragraph", parents: [], attrs: {} },
          },
          { type: "text", value: "Hello" },
        ])

        // Revert the deletion by applying the inverse diff
        const inverse = Automerge.diff(doc, after, before)
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, inverse))
        assert.deepStrictEqual(Automerge.spans(doc, ["text"]), twoBlocks)
      })

      it("should apply patches which update a block marker", () => {
        let doc = Automerge.from<{ text: string }>({ text: "" })
        doc = Automerge.change(doc, d => {
          Automerge.splitBlock(d, ["text"], 0, {
            type: "paragraph",
            parents: [],
            attrs: {},
          })
          Automerge.splice(d, ["text"], 1, 0, "Hello")
        })
        const before = Automerge.getHeads(doc)
        doc = Automerge.change(doc, d => {
          Automerge.updateBlock(d, ["text"], 0, {
            type: "heading",
            parents: ["blockquote"],
            attrs: { level: 2 },
          })
        })
        const after = Automerge.getHeads(doc)

        let other = Automerge.from<{ text: string }>({ text: "" })
        other = Automerge.change(other, d => {
          Automerge.splitBlock(d, ["text"], 0, {
            type: "paragraph",
            parents: [],
            attrs: {},
          })
          Automerge.splice(d, ["text"], 1, 0, "Hello")
        })
        const patches = Automerge.diff(doc, before, after)
        other = Automerge.change(other, d => Automerge.applyPatches(d, patches))
        assert.deepStrictEqual(
          Automerge.spans(other, ["text"]),
          Automerge.spans(doc, ["text"]),
        )
      })
    })

    describe("when applying to a vanilla javascript object", () => {
      it("should apply a map update to a nested map", () => {
        let doc = { foo: { bar: "baz" } }
        const patch: Patch = {
          action: "put",
          path: ["foo", "bar"],
          value: "qux",
        }
        Automerge.applyPatches(doc, [patch])
        assert.deepStrictEqual(doc.foo.bar, "qux")
      })

      it("replays a diff deleting a numeric-looking key on a plain map", () => {
        const doc = Automerge.from<{ "0"?: number; keep: number }>({
          "0": 1,
          keep: 2,
        })
        const before = Automerge.getHeads(doc)
        const changed = Automerge.change(doc, d => {
          delete d["0"]
        })
        const patches = Automerge.diff(
          changed,
          before,
          Automerge.getHeads(changed),
        )
        const copy = { "0": 1, keep: 2 }
        Automerge.applyPatches(copy, patches)
        assert.deepStrictEqual(copy, { keep: 2 })
      })

      it("rejects string indexes when deleting from a list or text", () => {
        for (const foo of [["bar"], "bar"]) {
          assert.throws(
            () =>
              Automerge.applyPatch(
                { foo },
                { action: "del", path: ["foo", "0"] },
              ),
            /index is not a number/,
          )
        }
      })

      it("should apply a list update patch", () => {
        let doc = { foo: ["bar"] }
        const patch: Patch = {
          action: "put",
          path: ["foo", 0],
          value: "baz",
        }
        Automerge.applyPatches(doc, [patch])
        assert.deepStrictEqual(doc.foo[0], "baz")
      })

      it("should apply a list insertion patch", () => {
        let doc = { foo: ["bar"] }
        const patch: Patch = {
          action: "insert",
          path: ["foo", 1],
          values: ["baz", "qux"],
        }
        Automerge.applyPatches(doc, [patch])
        assert.deepStrictEqual(doc.foo, ["bar", "baz", "qux"])
      })

      it("should apply a list deletion patch without length", () => {
        let doc = {
          foo: ["bar", "baz", "qux"],
        }
        const patch: Patch = {
          action: "del",
          path: ["foo", 1],
        }
        Automerge.applyPatches(doc, [patch])
        assert.deepStrictEqual(doc.foo, ["bar", "qux"])
      })

      it("should apply a list deletion patch with length", () => {
        let doc = {
          foo: ["bar", "baz", "qux"],
        }
        const patch: Patch = {
          action: "del",
          path: ["foo", 0],
          length: 2,
        }
        Automerge.applyPatches(doc, [patch])
        assert.deepStrictEqual(doc.foo, ["qux"])
      })

      it("should apply a text splice patch", () => {
        let doc = { foo: "bar" }
        const patch: Patch = {
          action: "splice",
          path: ["foo", 3],
          value: "baz",
        }
        Automerge.applyPatches(doc, [patch])
        assert.deepStrictEqual(doc.foo, "barbaz")
      })

      it("should apply a text deletion patch without length", () => {
        let doc = { foo: "bar" }
        const patch: Patch = {
          action: "del",
          path: ["foo", 0],
        }
        Automerge.applyPatches(doc, [patch])
        assert.deepStrictEqual(doc.foo, "ar")
      })

      it("should apply a text deletion patch with length", () => {
        let doc = Automerge.from<{ foo: string }>({ foo: "bar" })
        const patch: Patch = {
          action: "del",
          path: ["foo", 0],
          length: 2,
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo, "r")
      })

      it("should apply an increment patch", () => {
        let doc = { foo: 1 }
        const patch: Patch = {
          action: "inc",
          path: ["foo"],
          value: 2,
        }
        Automerge.applyPatches(doc, [patch])
        assert.deepStrictEqual(doc.foo, 3)
      })

      it("should ignore a mark patch", () => {
        let doc = { foo: "bar" }
        const patch: Patch = {
          action: "mark",
          path: ["foo"],
          marks: [
            {
              name: "bold",
              value: true,
              start: 0,
              end: 2,
            },
          ],
        }
        Automerge.applyPatches(doc, [patch])
      })

      it("should ignore an unmark patch", () => {
        let doc = { foo: "bar" }
        const patch: Patch = {
          action: "unmark",
          path: ["foo"],
          name: "bold",
          start: 0,
          end: 2,
        }
        Automerge.applyPatches(doc, [patch])
      })

      it("should apply a map update to a map in a list in a map in a list", () => {
        let doc = Automerge.from<{ foo: { bar: { foo: string }[] }[] }>({
          foo: [{ bar: [{ foo: "hehe" }] }],
        })
        const patch: Patch = {
          action: "put",
          path: ["foo", 0, "bar", 0, "foo"],
          value: "qux",
        }
        doc = Automerge.change(doc, d => Automerge.applyPatches(d, [patch]))
        assert.deepStrictEqual(doc.foo[0].bar[0].foo, "qux")
      })

      it("should apply patches which insert a block marker", () => {
        // A materialized document represents each block marker as a single
        // object replacement character in the text, so applying the patches
        // from `diff` to a vanilla object should reproduce the materialized
        // string
        let doc = Automerge.from<{ text: string }>({ text: "" })
        doc = Automerge.change(doc, d => {
          Automerge.splitBlock(d, ["text"], 0, {
            type: "paragraph",
            parents: [],
            attrs: {},
          })
          Automerge.splice(d, ["text"], 1, 0, "Hello")
          Automerge.splitBlock(d, ["text"], 6, {
            type: "heading",
            parents: ["blockquote"],
            attrs: { level: 2 },
          })
          Automerge.splice(d, ["text"], 7, 0, "World")
        })
        assert.deepStrictEqual(doc.text, "\ufffcHello\ufffcWorld")

        const vanilla = {}
        const patches = Automerge.diff(doc, [], Automerge.getHeads(doc))
        Automerge.applyPatches(vanilla, patches)
        assert.deepStrictEqual(vanilla, { text: doc.text })
      })
    })
  })
})
