import { default as assert } from "assert"
import * as Automerge from "../src/entrypoints/fullfat_node.js"

type CounterDoc = { counter: number }

// Timestamps affect change hashes and thus fragment levels. For 1,500 updates,
// this timestamp gives us both nonempty boundaries and actual checkpoints.
const FIXED_TIME = 1700000013

function makeDoc(numChanges = 1500): Automerge.Doc<CounterDoc> {
  // Use change rather than from so the initial commit also gets a fixed time.
  let doc = Automerge.change(
    Automerge.init<CounterDoc>({ actor: "0123456789abcdef" }),
    { time: FIXED_TIME },
    d => {
      d.counter = 0
    },
  )
  for (let i = 1; i <= numChanges; i++) {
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
      let doc = Automerge.init()
      for (const change of order) {
        ;[doc] = Automerge.applyChanges(doc, [change])
      }
      const metadata = Automerge.getFragmentMetadata(doc).sort((a, b) =>
        a.head.localeCompare(b.head),
      )
      const fragment = Automerge.getFragmentMeta(doc, headH)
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
    const receiver = Automerge.addFragments(Automerge.init(), [merge])
    assert.deepEqual(Automerge.getHeads(receiver), [])
    const loaded = Automerge.addFragments(
      receiver,
      fragments.filter(f => f.head !== head),
    )
    assert.deepEqual(Automerge.getHeads(loaded), [head])
    assert.deepEqual(Automerge.getFragmentMeta(loaded, head)!.boundary, [headB])
  })

  it("returns fragment metadata with level filtering and lookup", () => {
    const doc = makeDoc()

    const allFragments = Automerge.getFragmentMetadata(doc)
    const commits = Automerge.getFragmentMetadata(doc, 0)
    const bundledFragments = Automerge.getFragmentMetadata(doc, { start: 1 })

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
      assert.deepEqual(Automerge.getFragmentMeta(doc, fragment.head), fragment)
    }

    assert.equal(Automerge.getFragmentMeta(doc, "ff".repeat(32)), null)
  })

  it("exports commit and fragment inputs with matching bytes", () => {
    const doc = makeDoc()

    const commitFragments = Automerge.getFragmentMetadata(doc, 0)
    const commits = Automerge.getCommits(doc)
    const fragmentMetadata = Automerge.getFragmentMetadata(doc, { start: 1 })
    const fragments = Automerge.getFragments(doc)

    assert.equal(commits.length, commitFragments.length)
    assert.equal(fragments.length, fragmentMetadata.length)
    assert.ok(fragments.length > 0)

    for (let i = 0; i < commits.length; i++) {
      assert.equal(commits[i].head, commitFragments[i].head)
      assert.deepEqual(commits[i].parents, commitFragments[i].boundary)
      assert.deepEqual(
        commits[i].bytes,
        Automerge.getBackend(doc).bundleFragmentMetadata([
          commitFragments[i],
        ])[0],
      )
    }

    for (let i = 0; i < fragments.length; i++) {
      const { bytes, ...metadata } = fragments[i]
      assert.deepEqual(metadata, fragmentMetadata[i])
      assert.deepEqual(
        bytes,
        Automerge.getBackend(doc).bundleFragmentMetadata([
          fragmentMetadata[i],
        ])[0],
      )
    }
  })

  it("excludes fragment heads and boundaries from checkpoints", () => {
    const doc = makeDoc()
    const fragments = Automerge.getFragments(doc)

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
        Automerge.getFragmentMeta(doc, fragment.head)?.checkpoints,
        fragment.checkpoints,
      )
    }
  })

  it("can reconstruct a document from fragments and commits", () => {
    const doc = makeDoc()
    const commits = Automerge.getCommits(doc)
    const fragments = Automerge.getFragments(doc)

    let loaded = Automerge.init<CounterDoc>()
    loaded = Automerge.addFragments(loaded, fragments)
    loaded = Automerge.addCommits(loaded, commits)

    assert.deepEqual(
      Automerge.getHeads(loaded).sort(),
      Automerge.getHeads(doc).sort(),
    )
    assert.equal(loaded.counter, 1500)
  })

  it("reports addCommits and addFragments patch sources", () => {
    const doc = makeDoc()
    const commits = Automerge.getCommits(doc)
    const fragments = Automerge.getFragments(doc)
    const sources: Automerge.PatchSource[] = []

    let loaded = Automerge.init<CounterDoc>()
    loaded = Automerge.addFragments(loaded, fragments, {
      patchCallback: (_patches, info) => sources.push(info.source),
    })
    loaded = Automerge.addCommits(loaded, commits, {
      patchCallback: (_patches, info) => sources.push(info.source),
    })

    assert.ok(sources.includes("addFragments"))
    assert.ok(sources.includes("addCommits"))
    assert.equal(loaded.counter, 1500)
  })

  it("syncs unattested documents incrementally with getPublishedHeads and *Since helpers", () => {
    let sender = Automerge.init<CounterDoc>({ actor: "0123456789abcdef" })
    let receiver = Automerge.init<CounterDoc>()

    assert.deepEqual(Automerge.getPublishedHeads(sender), [])
    assert.deepEqual(Automerge.getFragmentMetadataSince(sender, []), [])

    let step = 0
    const syncRound = (before: Automerge.Heads) => {
      const after = Automerge.getPublishedHeads(sender)
      assert.deepEqual(after, Automerge.getHeads(sender))
      const newMeta = Automerge.getFragmentMetadataSince(sender, before)
      const newCommits = Automerge.getCommitsSince(sender, before)
      const newFragments = Automerge.getFragmentsSince(sender, before)
      assert.equal(newCommits.length + newFragments.length, newMeta.length)
      assert.deepEqual(Automerge.getFragmentMetadataSince(sender, after), [])

      if (newFragments.length > 0) {
        receiver = Automerge.addFragments(receiver, newFragments)
      }
      if (newCommits.length > 0) {
        receiver = Automerge.addCommits(receiver, newCommits)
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
