import { default as assert } from "assert"
import * as Automerge from "../src/entrypoints/fullfat_node.js"

type CounterDoc = { counter: number }

// Fixed timestamps keep the change hashes, and so the fragment levels, the
// same on every run. With 1,500 updates this one gives a level-0 head,
// nonempty boundaries and actual checkpoints, which these tests need.
const FIXED_TIME = 1700000013

function makeDoc(
  numChanges = 1500,
  auditMode = true,
): Automerge.Doc<CounterDoc> {
  let doc = Automerge.init<CounterDoc>({ actor: "0123456789abcdef", auditMode })
  for (let i = 0; i <= numChanges; i++) {
    doc = Automerge.change(doc, { time: FIXED_TIME }, d => {
      d.counter = i
    })
  }
  return doc
}

describe("the fragments API", () => {
  it("keeps fragment metadata and bytes independent of concurrent arrival order", () => {
    // These are hardcoded changes that reproduce a structure like this:
    //
    //
    //           F  (level 1)
    //          / \
    //         H   K
    //  (level 1) (level 2)
    //
    // F = emptyChange(init({ actor: "aa" }), { time: 304 })
    // H = emptyChange(clone(F, { actor: "cc" }), { time: 381 })
    // K = emptyChange(clone(F, { actor: "bb" }), { time: 17758 })
    // Each hex string is that document's own change (not its ancestors).
    // Keeping the mined bytes avoids searching for a level-2 hash at runtime.
    const [f, h, k] = [
      "856f4a8300779194010a0001aa0101b002000000",
      "856f4a8300619aad012a01007791944ed174f20cb0268401fab1528d20835916d604b0a0fe591eb690ad2201cc0101fd02000000",
      "856f4a8300001334012b01007791944ed174f20cb0268401fab1528d20835916d604b0a0fe591eb690ad2201bb0101de8a01000000",
    ].map(bytes => new Uint8Array(Buffer.from(bytes, "hex")))
    const headF = Automerge.decodeChange(f).hash!
    const headH = Automerge.decodeChange(h).hash!

    function snapshot(order: Uint8Array[]) {
      let doc = Automerge.init({ auditMode: true })
      for (const change of order) {
        ;[doc] = Automerge.applyChanges(doc, [change])
      }
      const metadata = Automerge.getFragments(doc, { bytes: false }).sort(
        (a, b) => a.head.localeCompare(b.head),
      )
      const fragment = Automerge.getFragment(doc, headH, { bytes: false })
      assert.deepStrictEqual(fragment, {
        head: headH,
        level: 1,
        boundary: [headF],
        checkpoints: [],
        members: [headH],
      })
      const [bytes] = Automerge.bundleFragmentMetadata(doc, [fragment!])
      const bundle = Automerge.readBundle(bytes)
      assert.deepStrictEqual(bundle.deps, [headF])
      assert.deepStrictEqual(
        bundle.changes.map(change => change.hash),
        [headH],
      )
      return {
        metadata,
        bundles: Automerge.bundleFragmentMetadata(doc, metadata),
      }
    }

    assert.deepStrictEqual(snapshot([f, h, k]), snapshot([f, k, h]))
  })

  it("accepts fragments delivered out of causal order", () => {
    // F → B → tip and F → X → tip. X is loose; B covers F.
    const f = Automerge.emptyChange(Automerge.init({ actor: "aa" }), {
      time: 304,
    })
    const b = Automerge.emptyChange(Automerge.clone(f, "cc"), { time: 381 })
    const x = Automerge.emptyChange(Automerge.clone(f, "dd"), { time: 0 })
    const [headF] = Automerge.getHeads(f)
    const [headB] = Automerge.getHeads(b)
    const [headX] = Automerge.getHeads(x)
    const tip = Automerge.emptyChange(
      Automerge.clone(Automerge.merge(b, x), "ee"),
      { time: 49 },
    )
    const fragments = Automerge.getFragments(tip)
    const [head] = Automerge.getHeads(tip)
    assert.deepEqual(
      [headF, headB, headX, head].map(leadingZeroBytes),
      [1, 1, 0, 1],
    )
    assert.deepEqual(Automerge.inspectChange(tip, headB)?.deps, [headF])
    assert.deepEqual(Automerge.inspectChange(tip, headX)?.deps, [headF])
    assert.deepEqual(
      Automerge.inspectChange(tip, head)?.deps.sort(),
      [headB, headX].sort(),
    )

    const merge = fragments.find(f => f.head === head)!
    assert.deepEqual([...merge.members].sort(), [headX, head].sort())
    assert.deepEqual(
      Automerge.readBundle(merge.bytes).deps.sort(),
      [headF, headB].sort(),
    )
    assert.deepEqual(merge.boundary, [headB])
    const receiver = Automerge.applyFragments(Automerge.init(), [merge])
    assert.deepEqual(Automerge.getHeads(receiver), [])
    const loaded = Automerge.applyFragments(
      receiver,
      fragments.filter(f => f.head !== head),
    )
    assert.deepEqual(Automerge.getHeads(loaded), [head])
    assert.deepEqual(
      Automerge.getFragment(loaded, head, { bytes: false })!.boundary,
      [headB],
    )
  })

  it("returns fragment metadata with level filtering and lookup", () => {
    const doc = makeDoc()

    const allFragments = Automerge.getFragments(doc, { bytes: false })
    const commits = Automerge.getFragments(doc, { levels: 0, bytes: false })
    const bundledFragments = Automerge.getFragments(doc, {
      levels: { start: 1 },
      bytes: false,
    })

    assert.ok(allFragments.length > 0)
    assert.ok(commits.length > 0)
    assert.ok(bundledFragments.length > 0)
    assert.equal(allFragments.length, commits.length + bundledFragments.length)
    assert.ok(commits.every(fragment => fragment.level === 0))
    assert.ok(bundledFragments.every(fragment => fragment.level > 0))

    for (const fragment of allFragments) {
      assert.equal(fragment.head.length, 64)
      assert.equal(fragment.level, leadingZeroBytes(fragment.head))
      assert.ok(fragment.members.includes(fragment.head))
      assert.deepEqual(
        Automerge.getFragment(doc, fragment.head, { bytes: false }),
        fragment,
      )
    }

    assert.equal(Automerge.getFragment(doc, "ff".repeat(32)), null)
  })

  it("exports fragments with matching bytes", () => {
    const doc = makeDoc()

    const fragmentMetadata = Automerge.getFragments(doc, { bytes: false })
    const fragments = Automerge.getFragments(doc)

    assert.equal(fragments.length, fragmentMetadata.length)
    assert.ok(fragments.some(fragment => fragment.level === 0))
    assert.ok(fragments.some(fragment => fragment.level > 0))

    for (let i = 0; i < fragments.length; i++) {
      const { bytes, ...metadata } = fragments[i]
      assert.deepEqual(metadata, fragmentMetadata[i])
      assert.deepEqual(
        bytes,
        Automerge.getBackend(doc).bundleFragmentMetadata([
          fragmentMetadata[i],
        ])[0],
      )
      assert.deepEqual(Automerge.getFragment(doc, fragments[i].head), {
        ...metadata,
        bytes,
      })
    }
  })

  it("excludes fragment heads and boundaries from checkpoints", () => {
    const doc = makeDoc()
    const fragments = Automerge.getFragments(doc, { levels: { start: 1 } })

    assert.ok(fragments.length > 0)
    assert.ok(fragments.some(fragment => fragment.boundary.length > 0))
    assert.ok(fragments.some(fragment => fragment.checkpoints.length > 0))
    for (const fragment of fragments) {
      assert.ok(fragment.members.includes(fragment.head))
      assert.ok(!fragment.checkpoints.includes(fragment.head))
      for (const checkpoint of fragment.checkpoints) {
        const level = leadingZeroBytes(checkpoint)
        assert.ok(level > 0 && level < fragment.level)
      }
      for (const boundary of fragment.boundary) {
        assert.ok(!fragment.checkpoints.includes(boundary))
      }
      assert.deepEqual(
        Automerge.getFragment(doc, fragment.head)?.checkpoints,
        fragment.checkpoints,
      )
    }
  })

  it("can reconstruct a document from its fragments", () => {
    const doc = makeDoc()

    const loaded = Automerge.applyFragments(
      Automerge.init<CounterDoc>(),
      Automerge.getFragments(doc),
    )

    assert.deepEqual(
      Automerge.getHeads(loaded).sort(),
      Automerge.getHeads(doc).sort(),
    )
    assert.equal(loaded.counter, 1500)
  })

  for (const auditMode of [true, false]) {
    it(`brings a document up to date from the fragments after its heads (audit mode ${auditMode})`, () => {
      const doc = makeDoc(1500, auditMode)
      assert.equal(Automerge.isAuditMode(doc), auditMode)
      let behind = Automerge.clone(doc, { actor: "fedcba9876543210" })
      const heads = Automerge.getHeads(behind)
      let ahead = doc
      for (let i = 0; i < 300; i++) {
        ahead = Automerge.change(ahead, { time: 0 }, d => {
          d.counter = 2000 + i
        })
      }
      behind = Automerge.change(behind, { time: 0 }, d => {
        d.counter = -1
      })

      assert.deepEqual(
        Automerge.getFragments(ahead, { after: Automerge.getHeads(ahead) }),
        [],
      )
      const fragments = Automerge.getFragments(ahead, { after: heads })
      assert.ok(fragments.length > 0)
      const { bytes: _bytes, ...first } = fragments[0]
      assert.deepEqual(
        Automerge.getFragments(ahead, { after: heads, bytes: false })[0],
        first,
      )

      behind = Automerge.applyFragments(behind, fragments)
      const merged = Automerge.merge(
        Automerge.clone(ahead),
        Automerge.clone(behind),
      )
      assert.deepEqual(
        Automerge.getHeads(behind).sort(),
        Automerge.getHeads(merged).sort(),
      )
    })
  }

  it("lists every fragment after empty heads", () => {
    const doc = makeDoc()
    assert.deepEqual(
      Automerge.getFragments(doc, { after: [], bytes: false })
        .map(f => f.head)
        .sort(),
      Automerge.getFragments(doc, { bytes: false })
        .map(f => f.head)
        .sort(),
    )
  })

  for (const auditMode of [true, false]) {
    it(`lists each change after heads once when partial (auditMode: ${auditMode})`, () => {
      let doc = makeDoc(700, auditMode)
      const heads = Automerge.getHeads(doc)
      const behind = Automerge.clone(doc)
      for (let i = 0; i < 800; i++) {
        doc = Automerge.change(doc, { time: FIXED_TIME }, d => {
          d.counter = 1000 + i
        })
      }
      const members = (partial: boolean) =>
        Automerge.getFragments(doc, {
          after: heads,
          partial,
          bytes: false,
        }).flatMap(f => f.members)
      const once = members(true)
      assert.equal(once.length, 800)
      assert.equal(new Set(once).size, once.length)
      assert.ok(members(false).length > 800, "a fragment straddles heads")

      const fragments = Automerge.getFragments(doc, {
        after: heads,
        partial: true,
      })
      assert.deepEqual(
        fragments.flatMap(f => f.members),
        once,
      )
      const caughtUp = Automerge.applyFragments(behind, fragments)
      assert.deepEqual(Automerge.getHeads(caughtUp), Automerge.getHeads(doc))
    })
  }

  it("rejects levels combined with partial", () => {
    const doc = makeDoc(10)
    assert.throws(
      () =>
        // @ts-expect-error levels and partial are exclusive
        Automerge.getFragments(doc, { levels: 0, after: [], partial: true }),
      /levels cannot be combined/,
    )
  })

  for (const auditMode of [true, false]) {
    it(`converges two peers through syncFragments (auditMode: ${auditMode})`, () => {
      let a = makeDoc(700, auditMode)
      let b = Automerge.clone(a, { actor: "fedcba9876543210" })
      for (let i = 0; i < 600; i++) {
        a = Automerge.change(a, { time: 0 }, d => {
          d.counter = 2000 + i
        })
        b = Automerge.change(b, { time: 0 }, d => {
          d.counter = 3000 + i
        })
      }
      const sources: Automerge.PatchSource[] = []
      const patchCallback = (
        _: unknown,
        info: Automerge.PatchInfo<CounterDoc>,
      ) => sources.push(info.source)

      let toB: Automerge.Fragment[], toA: Automerge.Fragment[]
      ;[a, toB] = Automerge.syncFragments(a, [])
      ;[b, toA] = Automerge.syncFragments(b, toB, { patchCallback })
      ;[a, toB] = Automerge.syncFragments(a, toA, { patchCallback })
      ;[b, toA] = Automerge.syncFragments(b, toB)

      assert.deepEqual(
        Automerge.getHeads(a).sort(),
        Automerge.getHeads(b).sort(),
      )
      assert.equal(a.counter, b.counter)
      assert.deepEqual(toA, [])
      assert.deepEqual(sources, ["syncFragments", "syncFragments"])
    })
  }

  it("reports applyFragments as the patch source", () => {
    const doc = makeDoc()
    const sources: Automerge.PatchSource[] = []

    const loaded = Automerge.applyFragments(
      Automerge.init<CounterDoc>(),
      Automerge.getFragments(doc),
      { patchCallback: (_patches, info) => sources.push(info.source) },
    )

    assert.deepEqual(sources, ["applyFragments"])
    assert.equal(loaded.counter, 1500)
  })

  it("syncs unattested documents incrementally with getPublishedHeads and getFragments since heads", () => {
    let sender = Automerge.init<CounterDoc>({ actor: "0123456789abcdef" })
    let receiver = Automerge.init<CounterDoc>()

    assert.deepEqual(Automerge.getPublishedHeads(sender), [])
    assert.deepEqual(Automerge.getFragments(sender, { after: [], bytes: false }), [])

    let step = 0
    const syncRound = (before: Automerge.Heads) => {
      const after = Automerge.getPublishedHeads(sender)
      assert.deepEqual(after, Automerge.getHeads(sender))
      const newMeta = Automerge.getFragments(sender, { after: before, bytes: false })
      const newCommits = Automerge.getFragments(sender, { after: before, levels: 0 })
      const newFragments = Automerge.getFragments(sender, { after: before, levels: { start: 1 } })
      assert.equal(newCommits.length + newFragments.length, newMeta.length)
      assert.deepEqual(Automerge.getFragments(sender, { after: after, bytes: false }), [])

      if (newFragments.length > 0) {
        receiver = Automerge.applyFragments(receiver, newFragments)
      }
      if (newCommits.length > 0) {
        receiver = Automerge.applyFragments(receiver, newCommits)
      }
      assert.deepEqual(Automerge.getHeads(receiver), after)
      assert.equal(receiver.counter, step)
      return { after, newFragments }
    }

    const before1 = Automerge.getPublishedHeads(sender)
    step += 1
    sender = Automerge.change(sender, { time: FIXED_TIME }, d => {
      d.counter = step
    })
    const { after: before2 } = syncRound(before1)

    for (;;) {
      step += 1
      sender = Automerge.change(sender, { time: FIXED_TIME }, d => {
        d.counter = step
      })
      if (Automerge.getHeads(sender)[0].startsWith("00")) {
        break
      }
    }
    const { after: before3, newFragments } = syncRound(before2)
    assert.ok(newFragments.length > 0)

    step += 1
    sender = Automerge.change(sender, { time: FIXED_TIME }, d => {
      d.counter = step
    })
    syncRound(before3)
  })
})

function leadingZeroBytes(hash: string): number {
  let level = 0
  for (let i = 0; i < hash.length; i += 2) {
    if (hash.slice(i, i + 2) !== "00") {
      break
    }
    level++
  }
  return level
}
