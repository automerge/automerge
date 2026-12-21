import { default as assert } from "assert"
import { webcrypto } from "node:crypto"
import * as Automerge from "../src/entrypoints/fullfat_node.js"

const subtle = webcrypto.subtle

type CounterDoc = {
  counter?: number
  title?: string
  bob?: string
}

const SIGNING_PREFIX = "automerge-change-signature-v1"

async function makeSigner() {
  const keys = (await subtle.generateKey("Ed25519", true, [
    "sign",
    "verify",
  ])) as CryptoKeyPair
  const rawPub = new Uint8Array(await subtle.exportKey("raw", keys.publicKey))
  const author = Buffer.from(rawPub).toString("hex")
  async function sign(data: Uint8Array): Promise<Uint8Array> {
    const sig = await subtle.sign("Ed25519", keys.privateKey, Buffer.from(data))
    return new Uint8Array(sig)
  }
  return { author, sign }
}

// A fixed author for receiving replicas that never sign anything: the
// compressed Ed25519 base point, a valid non-weak public key.
const RECEIVER_AUTHOR = "58" + "66".repeat(31)
const RECEIVER = { attested: true as const, author: RECEIVER_AUTHOR }

async function signRequests(
  requests: Automerge.SigningRequest[],
  sign: (data: Uint8Array) => Promise<Uint8Array>,
): Promise<Automerge.SignatureInput[]> {
  const inputs: Automerge.SignatureInput[] = []
  for (const request of requests) {
    inputs.push({
      message: request.message,
      signature: await sign(request.message),
    })
  }
  return inputs
}

/** Sign every outstanding request and insert the batch, expecting completion. */
async function publishAll<T>(
  doc: Automerge.Doc<T>,
  sign: (data: Uint8Array) => Promise<Uint8Array>,
  opts?: Automerge.ApplyOptions<T>,
): Promise<Automerge.Doc<T>> {
  const requests = Automerge.signingRequests(doc)
  const inputs = await signRequests(requests, sign)
  const { doc: next, outcome } = Automerge.insertSignatures(doc, inputs, opts)
  assert.equal(outcome.status, "completed", JSON.stringify(outcome))
  return next
}

function completed(
  outcome: Automerge.SignatureBatchOutcome,
): Automerge.SignatureInsertion[] {
  assert.equal(outcome.status, "completed", JSON.stringify(outcome))
  if (outcome.status !== "completed") throw new Error("unreachable")
  return outcome.insertions
}

function messageFor(hash: string): Uint8Array {
  return new Uint8Array(
    Buffer.concat([
      Buffer.from(SIGNING_PREFIX, "utf8"),
      Buffer.from(hash, "hex"),
    ]),
  )
}

function concatBytes(chunks: Uint8Array[]): Uint8Array {
  const total = chunks.reduce((sum, c) => sum + c.length, 0)
  const out = new Uint8Array(total)
  let offset = 0
  for (const chunk of chunks) {
    out.set(chunk, offset)
    offset += chunk.length
  }
  return out
}

/** The published history of `doc` as a single loadable byte string. */
function wireOf<T>(doc: Automerge.Doc<T>): Uint8Array {
  return concatBytes(Automerge.getFragments(doc).map(f => f.bytes))
}

/** One attested document with a single unsigned draft. */
async function draftDoc() {
  const alice = await makeSigner()
  let doc = Automerge.init<CounterDoc>({
    author: alice.author,
    attested: true,
    actor: "01",
  })
  doc = Automerge.change(doc, d => {
    d.title = "v1"
  })
  return { alice, doc }
}

/** `draftDoc` plus the signature for its one outstanding request. */
async function draftWithInputs() {
  const { alice, doc } = await draftDoc()
  const requests = Automerge.signingRequests(doc)
  return {
    alice,
    doc,
    requests,
    inputs: await signRequests(requests, alice.sign),
  }
}

/**
 * An attested document whose own draft `a` is unpublished and which already
 * holds a verified peer commit depending on `a`. Publishing `a` applies that
 * peer commit, which is what makes `insertSignatures` emit patches.
 */
async function pendingDependent() {
  const alice = await makeSigner()
  const bob = await makeSigner()
  let aliceDoc = Automerge.init<CounterDoc>({
    author: alice.author,
    attested: true,
    actor: "01",
  })
  aliceDoc = Automerge.change(aliceDoc, d => {
    d.counter = 1
  })
  const [a] = Automerge.getHeads(aliceDoc)
  const laggard = Automerge.clone(aliceDoc)
  aliceDoc = await publishAll(aliceDoc, alice.sign)

  let bobDoc = Automerge.load<CounterDoc>(wireOf(aliceDoc), {
    attested: true,
    author: bob.author,
    actor: "02",
  })
  bobDoc = Automerge.change(bobDoc, d => {
    d.bob = "dependent"
  })
  bobDoc = await publishAll(bobDoc, bob.sign)
  const bobFragments = Automerge.getFragments(bobDoc, { after: [a] })
  assert.equal(bobFragments.length, 1)

  const doc = Automerge.applyFragments(laggard, bobFragments)
  assert.deepEqual(Automerge.getHeads(doc), [a])
  const inputs = await signRequests(Automerge.signingRequests(doc), alice.sign)
  return { doc, inputs }
}

describe("fragment signing API", () => {
  describe("options", () => {
    it("fixes the author when init is given attested and an author", async () => {
      const alice = await makeSigner()
      const doc = Automerge.init<CounterDoc>({
        author: alice.author,
        attested: true,
      })
      assert.equal(Automerge.getAuthor(doc), alice.author)
    })

    it("rejects init of an attested document without an author", () => {
      assert.throws(
        () => Automerge.init<CounterDoc>({ attested: true }),
        RangeError,
      )
    })

    it("rejects init of an attested document with a non-key author", () => {
      assert.throws(
        () => Automerge.init<CounterDoc>({ attested: true, author: "010203" }),
        RangeError,
      )
    })

    it("inits an attested document outside audit mode", () => {
      const doc = Automerge.init<CounterDoc>({ ...RECEIVER, auditMode: false })
      assert.equal(Automerge.isAuditMode(doc), false)
      assert.equal(Automerge.getAuthor(doc), RECEIVER_AUTHOR)
    })

    it("clones an attested document out of audit mode with its drafts", async () => {
      const { doc } = await draftDoc()
      const copy = Automerge.clone(doc, { auditMode: false })
      assert.equal(Automerge.isAuditMode(copy), false)
      assert.deepEqual(copy.title, "v1")
      assert.equal(Automerge.hasUnpublishedChanges(copy), true)
    })

    it("rejects load of an attested document without an author", () => {
      assert.throws(
        () => Automerge.load<CounterDoc>(new Uint8Array(0), { attested: true }),
        RangeError,
      )
    })

    it("rejects load of signed history without signing options", async () => {
      const { alice, doc } = await draftDoc()
      const published = await publishAll(doc, alice.sign)
      assert.throws(() => Automerge.load(Automerge.save(published)), RangeError)
    })

    it("does not export setAuthor", () => {
      assert.equal(
        (Automerge as unknown as { setAuthor?: unknown }).setAuthor,
        undefined,
      )
    })
  })

  describe("signingRequests", () => {
    it("returns one request per unsigned local commit", async () => {
      const alice = await makeSigner()
      let doc = Automerge.init<CounterDoc>({
        author: alice.author,
        attested: true,
      })
      doc = Automerge.change(doc, d => {
        d.title = "v1"
      })
      doc = Automerge.change(doc, d => {
        d.title = "v2"
      })
      assert.equal(Automerge.signingRequests(doc).length, 2)
    })

    it("yields the signing prefix followed by the raw change hash", async () => {
      const { doc } = await draftDoc()
      const [request] = Automerge.signingRequests(doc)
      assert.equal(request.hash, Automerge.getHeads(doc)[0])
      assert.deepEqual(request.message, messageFor(request.hash))
    })

    it("returns nothing once every local commit is published", async () => {
      const { alice, doc } = await draftDoc()
      const published = await publishAll(doc, alice.sign)
      assert.deepEqual(Automerge.signingRequests(published), [])
    })

    it("throws for an unattested document", () => {
      const doc = Automerge.change(Automerge.init<CounterDoc>(), d => {
        d.counter = 1
      })
      assert.throws(() => Automerge.signingRequests(doc), RangeError)
    })

    it("is exposed on the next namespace", async () => {
      const { doc } = await draftDoc()
      assert.deepEqual(
        Automerge.next.signingRequests(doc),
        Automerge.signingRequests(doc),
      )
    })
  })

  describe("insertSignatures handoff", () => {
    it("supersedes the input document on completion", async () => {
      const { doc, inputs } = await draftWithInputs()
      const { doc: published } = Automerge.insertSignatures(doc, inputs)
      assert.notStrictEqual(published, doc)
      assert.throws(() => Automerge.change(doc, () => {}), RangeError)
      assert.equal(published.title, "v1")
    })

    it("returns the very same document object on rejection", async () => {
      const { doc } = await draftDoc()
      const result = Automerge.insertSignatures(doc, [
        7,
      ] as unknown as Automerge.SignatureInput[])
      assert.equal(result.outcome.status, "rejected")
      assert.strictEqual(result.doc, doc)
    })

    it("leaves the input document writable after rejection", async () => {
      const { doc } = await draftDoc()
      Automerge.insertSignatures(doc, [
        7,
      ] as unknown as Automerge.SignatureInput[])
      const next = Automerge.change(doc, d => {
        d.title = "v2"
      })
      assert.equal(next.title, "v2")
      assert.equal(Automerge.signingRequests(next).length, 2)
    })

    it("rejects a batch submitted to an unattested document", async () => {
      const { inputs } = await draftWithInputs()
      let unsigned = Automerge.init<CounterDoc>({ actor: "09" })
      unsigned = Automerge.change(unsigned, d => {
        d.counter = 42
      })
      const result = Automerge.insertSignatures(unsigned, inputs)
      assert.equal(result.outcome.status, "rejected")
      assert.strictEqual(result.doc, unsigned)
    })

    // The `publicationFailed` arm needs two equivocating pending groups to
    // trigger; that scenario is pinned in Rust, not here.
  })

  describe("insertSignatures guards", () => {
    it("throws for an outdated document", async () => {
      const { doc, inputs } = await draftWithInputs()
      Automerge.change(doc, d => {
        d.title = "v2"
      })
      assert.throws(() => Automerge.insertSignatures(doc, inputs), RangeError)
    })

    it("throws for a historical view", async () => {
      const { doc, inputs } = await draftWithInputs()
      const [h1] = Automerge.getHeads(doc)
      const next = Automerge.change(doc, d => {
        d.title = "v2"
      })
      const historical = Automerge.view(next, [h1])
      assert.throws(
        () => Automerge.insertSignatures(historical, inputs),
        RangeError,
      )
    })

    it("throws when nested inside a change callback", async () => {
      const { doc, inputs } = await draftWithInputs()
      Automerge.change(doc, d => {
        assert.throws(
          () =>
            Automerge.insertSignatures(d as Automerge.Doc<CounterDoc>, inputs),
          RangeError,
        )
      })
    })

    it("throws for the outer document while its change callback is active", async () => {
      const { doc, inputs } = await draftWithInputs()
      const [input] = inputs
      Automerge.change(doc, () => {
        assert.throws(() => Automerge.insertSignatures(doc, input), RangeError)
      })
    })

    it("rejects merge in either direction while a change callback is active", async () => {
      const { doc } = await draftDoc()
      const target = Automerge.clone(doc)
      Automerge.change(doc, () => {
        assert.throws(() => Automerge.merge(target, doc), RangeError)
        assert.throws(() => Automerge.merge(doc, target), RangeError)
      })
    })

    it("leaves the document usable after a callback that threw", async () => {
      const { doc, inputs } = await draftWithInputs()
      const [input] = inputs
      const target = Automerge.clone(doc)
      const aborted = new Error("abort callback")
      assert.throws(
        () =>
          Automerge.change(doc, proxy => {
            proxy.title = "rolled back"
            assert.throws(() => Automerge.merge(target, doc), RangeError)
            throw aborted
          }),
        error => error === aborted,
      )
      assert.equal(doc.title, "v1")
      const result = Automerge.insertSignatures(doc, input)
      assert.equal(result.outcome.status, "completed")
      assert.equal(Automerge.hasUnpublishedChanges(result.doc), false)
    })
  })

  describe("insertSignatures outcome shape", () => {
    it("echoes hash, message and signature with a stored result", async () => {
      const { doc, requests, inputs } = await draftWithInputs()
      const [request] = requests
      const [input] = inputs
      const { outcome } = Automerge.insertSignatures(doc, [input])
      const [insertion] = completed(outcome)
      assert.equal(insertion.hash, request.hash)
      assert.deepEqual(insertion.message, input.message)
      assert.deepEqual(insertion.signature, input.signature)
      assert.deepEqual(insertion.result, { ok: true, insert: "stored" })
    })

    it("reports a repeated entry as a duplicate", async () => {
      const { doc, inputs } = await draftWithInputs()
      const [input] = inputs
      const { outcome } = Automerge.insertSignatures(doc, [input, input])
      assert.deepEqual(
        completed(outcome).map(i => i.result),
        [
          { ok: true, insert: "stored" },
          { ok: true, insert: "duplicate" },
        ],
      )
    })

    it("fails an unverifiable entry without failing the batch", async () => {
      const { doc, requests, inputs } = await draftWithInputs()
      const mallory = await makeSigner()
      const [request] = requests
      const { outcome } = Automerge.insertSignatures(doc, [
        {
          message: request.message,
          signature: await mallory.sign(request.message),
        },
        ...inputs,
      ])
      const insertions = completed(outcome)
      assert.equal(insertions[0].result.ok, false)
      assert.match(
        (insertions[0].result as { error: string }).error,
        /verification/,
      )
      assert.deepEqual(insertions[1].result, { ok: true, insert: "stored" })
    })

    it("fails an entry naming an unknown change", async () => {
      const { alice, doc } = await draftDoc()
      const unknown = messageFor("ee".repeat(32))
      const { outcome } = Automerge.insertSignatures(doc, [
        { message: unknown, signature: await alice.sign(unknown) },
      ])
      const [insertion] = completed(outcome)
      assert.equal(insertion.hash, "ee".repeat(32))
      assert.equal(insertion.result.ok, false)
    })

    it("names the offending index when an entry is malformed", async () => {
      const { doc, inputs } = await draftWithInputs()
      const [good] = inputs
      const { outcome } = Automerge.insertSignatures(doc, [
        good,
        { message: "text", signature: good.signature },
      ] as unknown as Automerge.SignatureInput[])
      assert.equal(outcome.status, "rejected")
      if (outcome.status !== "rejected") throw new Error("unreachable")
      assert.match(outcome.reason, /index 1/)
    })

    it("accepts a single input as a one-entry batch", async () => {
      const { doc, inputs } = await draftWithInputs()
      const [input] = inputs
      const target = Automerge.clone(doc)
      const single = Automerge.insertSignatures(doc, input)
      const batch = Automerge.insertSignatures(target, [input])
      assert.deepEqual(single.outcome, batch.outcome)
      assert.equal(completed(single.outcome).length, 1)
      assert.equal(Automerge.hasUnpublishedChanges(single.doc), false)
    })

    it("reports a malformed single input at index 0", async () => {
      const { doc } = await draftDoc()
      const { outcome } = Automerge.insertSignatures(
        doc,
        "not an input" as unknown as Automerge.SignatureInput,
      )
      assert.equal(outcome.status, "rejected")
      if (outcome.status !== "rejected") throw new Error("unreachable")
      assert.match(outcome.reason, /index 0/)
    })

    it("completes an empty batch with no insertions", async () => {
      const { doc } = await draftDoc()
      const { outcome } = Automerge.insertSignatures(doc, [])
      assert.deepEqual(outcome, { status: "completed", insertions: [] })
    })
  })

  describe("patch callbacks", () => {
    it("labels completion patches with the insertSignatures source", async () => {
      const { doc, inputs } = await pendingDependent()
      const infos: Automerge.PatchInfo<CounterDoc>[] = []
      const { doc: next, outcome } = Automerge.insertSignatures(doc, inputs, {
        patchCallback: (patches, info) => {
          assert.ok(patches.length > 0)
          infos.push(info)
        },
      })
      completed(outcome)
      assert.deepEqual(
        infos.map(i => i.source),
        ["insertSignatures"],
      )
      assert.equal(infos[0].after.bob, "dependent")
      assert.equal(next.bob, "dependent")
    })

    it("falls back to the document's own patch callback", async () => {
      const { doc, inputs } = await pendingDependent()
      const sources: Automerge.PatchSource[] = []
      const watched = Automerge.clone(doc, {
        patchCallback: (_p, info) => sources.push(info.source),
      })
      const { outcome } = Automerge.insertSignatures(watched, inputs)
      completed(outcome)
      assert.deepEqual(sources, ["insertSignatures"])
    })

    it("emits no patches when publication applies nothing", async () => {
      const { alice, doc } = await draftDoc()
      const sources: Automerge.PatchSource[] = []
      await publishAll(doc, alice.sign, {
        patchCallback: (_p, info) => sources.push(info.source),
      })
      assert.deepEqual(sources, [])
    })
  })

  describe("clone and author binding", () => {
    it("rejects a clone that restates attestation", async () => {
      const { doc } = await draftDoc()
      assert.throws(() => Automerge.clone(doc, { attested: false }), RangeError)
    })

    it("allows a clone keeping the same author", async () => {
      const { alice, doc } = await draftDoc()
      const same = Automerge.clone(doc, { author: alice.author })
      assert.equal(Automerge.getAuthor(same), alice.author)
      assert.deepEqual(
        Automerge.signingRequests(same).map(r => r.hash),
        Automerge.getHeads(doc),
      )
    })

    it("rejects a clone for a different author while a draft is unpublished", async () => {
      const { doc } = await draftDoc()
      const bob = await makeSigner()
      assert.throws(
        () => Automerge.clone(doc, { author: bob.author }),
        RangeError,
      )
      assert.equal(doc.title, "v1")
    })

    it("rejects adopting an actor bound to another author", async () => {
      const { alice, doc } = await draftDoc()
      const bob = await makeSigner()
      const published = await publishAll(doc, alice.sign)
      assert.throws(
        () => Automerge.clone(published, { author: bob.author, actor: "01" }),
        /associated with a different author identity/,
      )
      assert.equal(Automerge.getAuthor(published), alice.author)
    })
  })

  describe("hasUnpublishedChanges", () => {
    it("is false for an unattested document", () => {
      const doc = Automerge.change(Automerge.init<CounterDoc>(), d => {
        d.counter = 42
      })
      assert.equal(Automerge.hasUnpublishedChanges(doc), false)
    })

    it("does not itself publish or commit anything", async () => {
      const { doc } = await draftDoc()
      assert.equal(Automerge.hasUnpublishedChanges(doc), true)
      assert.equal(Automerge.hasUnpublishedChanges(doc), true)
      assert.deepEqual(
        Automerge.signingRequests(doc).map(r => r.hash),
        Automerge.getHeads(doc),
      )
    })
  })

  describe("merge", () => {
    it("progresses the local document with the remote's published history", async () => {
      const { alice, doc } = await draftDoc()
      const source = await publishAll(doc, alice.sign)
      const bob = await makeSigner()
      const sources: Automerge.PatchSource[] = []
      const receiver = Automerge.merge(
        Automerge.init<CounterDoc>({
          author: bob.author,
          attested: true,
          patchCallback: (_p, info) => sources.push(info.source),
        }),
        source,
      )
      assert.deepEqual(sources, ["merge"])
      assert.deepEqual(Automerge.getHeads(receiver), Automerge.getHeads(source))
      assert.equal(receiver.title, "v1")
    })

    it("leaves out the remote's unpublished drafts", async () => {
      const { alice, doc } = await draftDoc()
      let source = await publishAll(doc, alice.sign)
      const published = Automerge.getHeads(source)
      source = Automerge.change(source, d => {
        d.title = "draft"
      })
      const receiver = Automerge.merge(
        Automerge.init<CounterDoc>(RECEIVER),
        source,
      )
      assert.deepEqual(Automerge.getHeads(receiver), published)
      assert.equal(receiver.title, "v1")
    })

    it("throws in either direction between signing and unsigned documents", async () => {
      const { alice, doc } = await draftDoc()
      const signed = await publishAll(doc, alice.sign)
      const unsigned = Automerge.change(Automerge.init<CounterDoc>(), d => {
        d.counter = 1
      })
      assert.throws(() => Automerge.merge(signed, unsigned), RangeError)
      assert.throws(() => Automerge.merge(unsigned, signed), RangeError)
      assert.equal(signed.title, "v1")
      assert.equal(unsigned.counter, 1)
    })
  })

  describe("sync", () => {
    it("rejects the sync protocol for an attested document", async () => {
      const { doc } = await draftDoc()
      assert.throws(
        () => Automerge.generateSyncMessage(doc, Automerge.initSyncState()),
        RangeError,
      )
    })
  })

  describe("end to end", () => {
    it("round-trips a signed merge with more external deps than boundary heads", async () => {
      // RFC 8032 test vector 1: fixed author and actors make levels reproducible.
      const xKey = "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"
      const key = await subtle.importKey(
        "jwk",
        {
          kty: "OKP",
          crv: "Ed25519",
          x: xKey,
          d: "nWGxne_9WmC6hEr0kuwsxERJxWl7MmkZcDusAxyuf2A",
        },
        "Ed25519",
        false,
        ["sign"],
      )
      const sign = async (msg: Uint8Array) =>
        new Uint8Array(await subtle.sign("Ed25519", key, Buffer.from(msg)))
      const root = Automerge.init<CounterDoc>({
        author: Buffer.from(xKey, "base64url").toString("hex"),
        attested: true,
        actor: "01",
      })
      // A → B → tip and A → X → tip. Only X has level zero.
      const a = await publishAll(
        Automerge.emptyChange(root, { time: 829 }),
        sign,
      )
      const [older] = Automerge.getHeads(a)
      const fork = Automerge.clone(a, "02")
      const b = await publishAll(Automerge.emptyChange(a, { time: 891 }), sign)
      const [boundary] = Automerge.getHeads(b)
      const x = await publishAll(Automerge.emptyChange(fork, { time: 0 }), sign)
      const tip = await publishAll(
        Automerge.emptyChange(Automerge.merge(b, x), { time: 10 }),
        sign,
      )
      const [head] = Automerge.getHeads(tip)
      const [loose] = Automerge.getHeads(x)
      const fragments = Automerge.getFragments(tip)
      // The fixed key, actors and times pick hash levels that make A, B and
      // the tip hard while X stays loose: A qualifies for the tip's boundary
      // but B dominates it. Assert that structure so an encoding change that
      // shifts the levels fails here rather than inscrutably below.
      const byHead = (l: { head: string }, r: { head: string }) =>
        l.head.localeCompare(r.head)
      assert.deepEqual(
        fragments
          .map(f => ({
            head: f.head,
            level: f.level,
            members: [...f.members].sort(),
          }))
          .sort(byHead),
        [
          { head: older, level: 1, members: [older] },
          { head: boundary, level: 1, members: [boundary] },
          { head, level: 1, members: [loose, head].sort() },
        ].sort(byHead),
      )
      const merge = fragments.find(f => f.head === head)!
      assert.deepEqual(merge.boundary, [boundary])
      // The loose fork member still depends directly on the older hard change.
      assert.ok(merge.members.includes(loose))
      const loaded = Automerge.applyFragments(
        Automerge.init(RECEIVER),
        [...fragments].reverse(),
      )
      assert.deepEqual(Automerge.getHeads(loaded), [head])
      // A boundary claim is advisory: a legacy peer names the dominated older
      // dependency too. The receiver accepts the fragment and keeps the
      // canonical boundary it derives itself.
      const legacy = Automerge.applyFragments(Automerge.init(RECEIVER), [
        ...fragments.filter(f => f.head !== head),
        { ...merge, boundary: [boundary, older] },
      ])
      assert.deepEqual(Automerge.getHeads(legacy), [head])
      assert.deepEqual(
        Automerge.getFragment(legacy, head, { bytes: false })!.boundary,
        [boundary],
      )
    })

    it("publishes local changes and replicates them to a receiver", async () => {
      const alice = await makeSigner()
      let doc = Automerge.init<CounterDoc>({
        author: alice.author,
        attested: true,
        actor: "01",
      })
      for (let i = 1; i <= 3; i++) {
        doc = Automerge.change(doc, { time: i }, d => {
          d.counter = i
        })
      }
      // Nothing is exportable until the local author has signed.
      assert.equal(Automerge.getFragments(doc, { bytes: false }).length, 0)
      assert.equal(Automerge.hasUnpublishedChanges(doc), true)

      const requests = Automerge.signingRequests(doc)
      assert.equal(requests.length, 3)
      doc = await publishAll(doc, alice.sign)
      assert.equal(Automerge.hasUnpublishedChanges(doc), false)
      assert.equal(doc.counter, 3)

      const fragments = Automerge.getFragments(doc)
      assert.ok(fragments.length > 0)

      const fragmentSources: Automerge.PatchSource[] = []
      const viaFragments = Automerge.applyFragments(
        Automerge.init<CounterDoc>(RECEIVER),
        fragments,
        { patchCallback: (_p, info) => fragmentSources.push(info.source) },
      )
      assert.deepEqual(fragmentSources, ["applyFragments"])
      assert.deepEqual(
        Automerge.getHeads(viaFragments),
        Automerge.getHeads(doc),
      )
      assert.equal(viaFragments.counter, 3)
      // Imported history is never signing work for the receiver.
      assert.deepEqual(Automerge.signingRequests(viaFragments), [])
      assert.equal(Automerge.hasUnpublishedChanges(viaFragments), false)

      const viaAfter = Automerge.applyFragments(
        Automerge.init<CounterDoc>(RECEIVER),
        Automerge.getFragments(doc, { after: [] }),
      )
      assert.equal(viaAfter.counter, 3)

      const incrementalSources: Automerge.PatchSource[] = []
      let viaIncremental = Automerge.init<CounterDoc>(RECEIVER)
      for (const fragment of fragments) {
        viaIncremental = Automerge.loadIncremental(
          viaIncremental,
          fragment.bytes,
          {
            patchCallback: (_p, info) => incrementalSources.push(info.source),
          },
        )
      }
      assert.ok(incrementalSources.length > 0)
      assert.ok(incrementalSources.every(s => s === "loadIncremental"))
      assert.equal(viaIncremental.counter, 3)

      const loaded = Automerge.load<CounterDoc>(wireOf(doc), RECEIVER)
      assert.deepEqual(Automerge.getHeads(loaded), Automerge.getHeads(doc))
      assert.equal(loaded.counter, 3)

      const saved = Automerge.load<CounterDoc>(Automerge.save(doc), RECEIVER)
      assert.deepEqual(Automerge.getHeads(saved), Automerge.getHeads(doc))
      assert.equal(saved.counter, 3)
    })

    it("loads signed history with a patch callback", async () => {
      const { alice, doc } = await draftDoc()
      const published = await publishAll(doc, alice.sign)
      const sources: Automerge.PatchSource[] = []
      const loaded = Automerge.load<CounterDoc>(Automerge.save(published), {
        ...RECEIVER,
        patchCallback: (_p, info) => sources.push(info.source),
      })
      assert.equal(loaded.title, "v1")
      assert.deepEqual(Automerge.getHeads(loaded), Automerge.getHeads(doc))
      assert.ok(sources.length > 0)
    })

    it("saves only published history", async () => {
      const { alice, doc } = await draftDoc()
      const published = await publishAll(doc, alice.sign)
      const drafted = Automerge.change(published, d => {
        d.title = "draft"
      })
      const loaded = Automerge.load<CounterDoc>(Automerge.save(drafted), {
        attested: true,
        author: alice.author,
      })
      assert.deepEqual(
        Automerge.getHeads(loaded),
        Automerge.getHeads(published),
      )
      assert.equal(loaded.title, "v1")
      assert.equal(Automerge.hasUnpublishedChanges(drafted), true)
    })

    it("converges two signing peers through syncFragments", async () => {
      const alice = await makeSigner()
      const bob = await makeSigner()
      let a = Automerge.change(
        Automerge.init<CounterDoc>({ attested: true, author: alice.author }),
        d => {
          d.title = "alice"
        },
      )
      let b = Automerge.change(
        Automerge.init<CounterDoc>({ attested: true, author: bob.author }),
        d => {
          d.bob = "bob"
        },
      )
      a = await publishAll(a, alice.sign)
      b = await publishAll(b, bob.sign)
      const sources: Automerge.PatchSource[] = []
      const patchCallback: Automerge.PatchCallback<CounterDoc> = (_p, info) =>
        sources.push(info.source)
      let toA: Automerge.Fragment[]
      let toB: Automerge.Fragment[]
      ;[a, toB] = Automerge.syncFragments(a, [])
      ;[b, toA] = Automerge.syncFragments(b, toB, { patchCallback })
      ;[a, toB] = Automerge.syncFragments(a, toA, { patchCallback })
      ;[b] = Automerge.syncFragments(b, toB)
      assert.deepEqual(
        Automerge.getHeads(a).sort(),
        Automerge.getHeads(b).sort(),
      )
      assert.equal(a.bob, "bob")
      assert.equal(b.title, "alice")
      assert.deepEqual(sources, ["syncFragments", "syncFragments"])
    })

    it("supports an incremental sync loop with getPublishedHeads and getFragments since heads", async () => {
      const alice = await makeSigner()
      let doc = Automerge.init<CounterDoc>({
        author: alice.author,
        attested: true,
        actor: "01",
      })
      let receiver = Automerge.init<CounterDoc>(RECEIVER)

      assert.deepEqual(Automerge.getPublishedHeads(doc), [])
      assert.deepEqual(Automerge.getFragments(doc, { after: [], bytes: false }), [])
      assert.deepEqual(Automerge.getFragments(doc, { after: [], levels: 0 }), [])
      assert.deepEqual(Automerge.getFragments(doc, { after: [], levels: { start: 1 } }), [])

      let step = 0
      const syncOnce = async (before: Automerge.Heads) => {
        // Unpublished drafts do not move published heads or emit fragments.
        assert.deepEqual(Automerge.getPublishedHeads(doc), before)
        assert.deepEqual(Automerge.getFragments(doc, { after: before, bytes: false }), [])

        doc = await publishAll(doc, alice.sign)
        const after = Automerge.getPublishedHeads(doc)
        assert.deepEqual(after, Automerge.getHeads(doc))
        assert.notDeepEqual(after, before)

        const newCommits = Automerge.getFragments(doc, { after: before, levels: 0 })
        const newFragments = Automerge.getFragments(doc, { after: before, levels: { start: 1 } })
        const allNewMeta = Automerge.getFragments(doc, { after: before, bytes: false })
        assert.equal(newCommits.length + newFragments.length, allNewMeta.length)
        assert.deepEqual(Automerge.getFragments(doc, { after: after, bytes: false }), [])

        if (newFragments.length > 0) {
          receiver = Automerge.applyFragments(receiver, newFragments)
        }
        if (newCommits.length > 0) {
          receiver = Automerge.applyFragments(receiver, newCommits)
        }
        assert.deepEqual(Automerge.getPublishedHeads(receiver), after)
        assert.equal(receiver.counter, step)
        return { after, newCommits, newFragments }
      }

      // Round 1: initial local commits.
      const before1 = Automerge.getPublishedHeads(doc)
      step += 1
      doc = Automerge.change(doc, { time: step }, d => {
        d.counter = step
      })
      const r1 = await syncOnce(before1)

      // Round 2: commit until we produce a level >= 1 fragment covering earlier history.
      const before2 = r1.after
      for (;;) {
        step += 1
        doc = Automerge.change(doc, { time: step }, d => {
          d.counter = step
        })
        if (Automerge.getHeads(doc)[0].startsWith("00")) {
          break
        }
      }
      const r2 = await syncOnce(before2)
      assert.ok(r2.newFragments.length > 0)

      // Round 3: a further edit on top of the cover.
      const before3 = r2.after
      step += 1
      doc = Automerge.change(doc, { time: step }, d => {
        d.counter = step
      })
      await syncOnce(before3)
    })

    it("withholds ready-but-unpublished fragments from getFragments since heads", async () => {
      const alice = await makeSigner()
      let doc = Automerge.init<CounterDoc>({
        author: alice.author,
        attested: true,
        actor: "01",
      })
      doc = Automerge.change(doc, { time: 1 }, d => {
        d.counter = 1
      })
      const [a] = Automerge.getHeads(doc)
      doc = Automerge.change(doc, { time: 2 }, d => {
        d.counter = 2
      })
      const [b] = Automerge.getHeads(doc)

      const requests = Automerge.signingRequests(doc)
      const reqA = requests.find(r => r.hash === a)!
      const reqB = requests.find(r => r.hash === b)!

      // Sign only `b` (whose parent `a` is unsigned).
      const before = Automerge.getPublishedHeads(doc)
      ;({ doc } = Automerge.insertSignatures(doc, {
        message: reqB.message,
        signature: await alice.sign(reqB.message),
      }))
      assert.deepEqual(Automerge.getPublishedHeads(doc), before)
      assert.deepEqual(Automerge.getFragments(doc, { after: before, bytes: false }), [])

      // Now sign `a`: both publish and appear since `before`.
      ;({ doc } = Automerge.insertSignatures(doc, {
        message: reqA.message,
        signature: await alice.sign(reqA.message),
      }))
      assert.deepEqual(Automerge.getPublishedHeads(doc), [b])
      const allNew = Automerge.getFragments(doc, { after: before, levels: { start: 0 } })
      assert.ok(allNew.length > 0)
      assert.deepEqual(Automerge.getFragments(doc, { after: [b], bytes: false }), [])

      const receiver = Automerge.applyFragments(
        Automerge.init<CounterDoc>(RECEIVER),
        allNew,
      )
      assert.deepEqual(Automerge.getPublishedHeads(receiver), [b])
      assert.equal(receiver.counter, 2)
    })

    it("surfaces unblocked pending peer commits through getPublishedHeads and getFragments", async () => {
      const { doc: initial, inputs } = await pendingDependent()
      const before = Automerge.getPublishedHeads(initial)
      assert.deepEqual(before, [])
      assert.deepEqual(Automerge.getFragments(initial, { after: before, bytes: false }), [])

      const { doc: published, outcome } = Automerge.insertSignatures(
        initial,
        inputs,
      )
      completed(outcome)

      const after = Automerge.getPublishedHeads(published)
      assert.deepEqual(after, Automerge.getHeads(published))
      const newFragments = Automerge.getFragments(published, {
        after: before,
        levels: { start: 0 },
      })
      assert.ok(newFragments.length > 0)

      const observer = Automerge.applyFragments(
        Automerge.init<CounterDoc>(RECEIVER),
        newFragments,
      )
      assert.deepEqual(Automerge.getPublishedHeads(observer), after)
      assert.equal(observer.counter, 1)
      assert.equal(observer.bob, "dependent")
    })
  })
})
