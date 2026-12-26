import * as assert from "assert"
import { webcrypto } from "node:crypto"
import * as Automerge from "../src/index.js"

const CHANGE_ID = /^\d+@[0-9a-f]+$/
const HASH = /^[0-9a-f]{64}$/

describe("Automerge", () => {
  describe("auditMode", () => {
    it("is on by default", () => {
      const doc = Automerge.change(Automerge.init<any>(), d => (d.a = 1))
      assert.strictEqual(Automerge.isAuditMode(doc), true)
      assert.match(Automerge.getHeads(doc)[0], HASH)
    })

    it("names heads by change id when created without it", () => {
      let doc = Automerge.init<any>({ actor: "aaaa", auditMode: false })
      assert.strictEqual(Automerge.isAuditMode(doc), false)
      doc = Automerge.change(doc, d => (d.a = 1))
      doc = Automerge.change(doc, d => (d.b = 2))
      assert.deepStrictEqual(Automerge.getHeads(doc), ["2@aaaa"])
      assert.strictEqual(Automerge.hasHeads(doc, ["1@aaaa"]), true)
      assert.strictEqual(Automerge.hasHeads(doc, ["3@aaaa"]), false)
      assert.deepStrictEqual(Automerge.view(doc, ["1@aaaa"]), { a: 1 })
    })

    it("applies to from", () => {
      const doc = Automerge.from({ a: 1 }, { auditMode: false })
      assert.strictEqual(Automerge.isAuditMode(doc), false)
      assert.match(Automerge.getHeads(doc)[0], CHANGE_ID)
    })

    it("loads without hashes and round trips through save", () => {
      const audited = Automerge.from({ a: 1 })
      const doc = Automerge.load<any>(Automerge.save(audited), {
        auditMode: false,
      })
      assert.strictEqual(Automerge.isAuditMode(doc), false)
      assert.deepStrictEqual(doc, { a: 1 })

      const next = Automerge.change<any>(doc, d => (d.b = 2))
      const reloaded = Automerge.load<any>(Automerge.save(next))
      assert.strictEqual(Automerge.isAuditMode(reloaded), true)
      assert.deepStrictEqual(reloaded, { a: 1, b: 2 })
    })

    it("loads without hashes with a patch callback", () => {
      const bytes = Automerge.save(Automerge.from({ a: 1 }))
      let patched = false
      const doc = Automerge.load<any>(bytes, {
        auditMode: false,
        patchCallback: () => (patched = true),
      })
      assert.strictEqual(Automerge.isAuditMode(doc), false)
      assert.deepStrictEqual(doc, { a: 1 })
      assert.strictEqual(patched, true)
    })

    it("switches mode with clone and leaves the original alone", () => {
      const doc = Automerge.from({ a: 1 })
      const heads = Automerge.getHeads(doc)
      const old = Automerge.view(doc, heads)

      const next = Automerge.clone(doc, { auditMode: false })
      assert.strictEqual(Automerge.isAuditMode(next), false)
      assert.match(Automerge.getHeads(next)[0], CHANGE_ID)
      assert.deepStrictEqual(old, { a: 1 })
      assert.deepStrictEqual(Automerge.getHeads(doc), heads)

      const sameMode = Automerge.clone(next)
      assert.strictEqual(Automerge.isAuditMode(sameMode), false)

      const back = Automerge.clone(next, { auditMode: true })
      assert.deepStrictEqual(Automerge.getHeads(back), heads)
    })

    it("refuses to sync without hashes", () => {
      const doc = Automerge.from({ a: 1 }, { auditMode: false })
      assert.throws(
        () => Automerge.generateSyncMessage(doc, Automerge.initSyncState()),
        /audit mode/,
      )
      assert.throws(
        () => Automerge.saveBundle(doc, Automerge.getHeads(doc)),
        /hash|audit mode/,
      )
    })

    it("reads its history by change id", () => {
      let doc = Automerge.from<any>(
        { a: 1 },
        { actor: "aaaa", auditMode: false },
      )
      doc = Automerge.change(doc, d => (d.a = 2))
      assert.deepStrictEqual(Automerge.topoHistoryTraversal(doc), [
        "1@aaaa",
        "2@aaaa",
      ])
      const change = Automerge.inspectChange(doc, "2@aaaa")
      assert.strictEqual(change?.seq, 2)
      assert.deepStrictEqual(
        Automerge.inspectChange(doc, change!.hash!),
        change,
      )
      const metas = Automerge.getChangesMetaSince(doc, ["1@aaaa"])
      assert.deepStrictEqual(
        metas.map(m => m.hash),
        [change!.hash],
      )
      assert.deepStrictEqual(
        Automerge.getHistory(doc).map(state => state.snapshot),
        [{ a: 1 }, { a: 2 }],
      )
      assert.deepStrictEqual(
        Automerge.diff(doc, ["1@aaaa"], ["2@aaaa"]).map(p => p.path),
        [["a"]],
      )
      const { newDoc } = Automerge.changeAt(doc, ["1@aaaa"], d => (d.b = 1))
      assert.deepStrictEqual(newDoc, { a: 2, b: 1 })
      assert.strictEqual(Automerge.getHeads(newDoc).length, 2)
    })

    it("gives the author of every change", () => {
      const author = "ab".repeat(32)
      const options = { actor: "aaaa", author, auditMode: false }
      let doc = Automerge.from<any>({ a: 1 }, options)
      doc = Automerge.change(doc, d => (d.a = 2))
      const metas = Automerge.getChangesMetaSince(doc, [])
      assert.deepStrictEqual(
        metas.map(m => m.author),
        [author, author],
      )
    })

    it("treats heads it does not have as an error", () => {
      const doc = Automerge.from({ a: 1 }, { auditMode: false })
      assert.throws(() => Automerge.view(doc, ["9@aaaa"]))
      assert.throws(() => Automerge.saveSince(doc, ["9@aaaa"]))
    })

    it("exchanges fragments and commits with a document in either mode", () => {
      const docs = [true, false].map(auditMode => {
        // Which changes start a fragment depends on their hashes.
        let doc = Automerge.init<any>({ actor: "aaaa", auditMode })
        for (let i = 0; i < 600; i++) {
          doc = Automerge.change(doc, { time: 0 }, d => (d.n = i))
        }
        return doc
      })
      assert.ok(docs.every(doc => Automerge.getFragments(doc).length > 0))
      for (const doc of docs) {
        const fragments = Automerge.getFragments(doc)
        const commits = Automerge.getCommits(doc)
        for (const fragment of fragments) {
          assert.strictEqual(
            Automerge.getFragmentMeta(doc, fragment.head)?.level,
            fragment.level,
          )
        }
        for (const auditMode of [true, false]) {
          let peer = Automerge.init<any>({ auditMode })
          peer = Automerge.addCommits(peer, commits)
          assert.deepStrictEqual(peer, {})
          peer = Automerge.addFragments(peer, fragments)
          assert.deepStrictEqual(peer, { n: 599 })

          peer = Automerge.init<any>({ auditMode })
          peer = Automerge.addFragments(peer, fragments)
          peer = Automerge.addCommits(peer, commits)
          assert.deepStrictEqual(peer, { n: 599 })
          const heads = Automerge.getHeads(Automerge.clone(doc, { auditMode }))
          assert.deepStrictEqual(Automerge.getHeads(peer), heads)

          const damaged = fragments.map(f => ({
            ...f,
            bytes: f.bytes.slice(0, -1),
          }))
          const empty = Automerge.init<any>({ auditMode })
          assert.throws(() => Automerge.addFragments(empty, damaged))
        }
      }
    })

    it("merges documents in different modes", () => {
      const audited = Automerge.from<any>({ a: 1 })
      let next = Automerge.clone(audited, { auditMode: false })
      next = Automerge.change(next, d => (d.b = 2))
      const merged = Automerge.merge(Automerge.clone(audited), next)
      assert.deepStrictEqual(merged, { a: 1, b: 2 })
      assert.match(Automerge.getHeads(merged)[0], HASH)
      const other = Automerge.clone(audited, { auditMode: false })
      assert.deepStrictEqual(Automerge.merge(other, merged), merged)
    })

    it("merges documents in different modes without marking them saved", () => {
      for (const auditMode of [true, false]) {
        let doc = Automerge.from<any>({ a: 1 }, { auditMode })
        const saved = Automerge.save(doc)
        doc = Automerge.change(doc, d => (d.b = 2))
        const other = Automerge.init<any>({ auditMode: !auditMode })
        assert.deepStrictEqual(Automerge.merge(other, doc), { a: 1, b: 2 })
        const rest = Automerge.saveIncremental(doc)
        const loaded = Automerge.load<any>(saved)
        assert.deepStrictEqual(Automerge.loadIncremental(loaded, rest), {
          a: 1,
          b: 2,
        })
      }
    })

    it("leaves waiting changes out of a merge", () => {
      for (const auditMode of [true, false]) {
        let source = Automerge.init<any>()
        for (const key of ["a", "b", "c"]) {
          source = Automerge.change(source, d => (d[key] = 1))
        }
        const [a, b, c] = Automerge.getAllChanges(source)
        const load = (changes: Automerge.Change[], auditMode: boolean) =>
          Automerge.applyChanges(Automerge.init<any>({ auditMode }), changes)[0]
        const merged = Automerge.merge(
          load([a, b], auditMode),
          load([a, c], !auditMode),
        )
        assert.deepStrictEqual(merged, { a: 1, b: 1 })
      }
    })

    it("can read fragments inside a change", () => {
      for (const auditMode of [true, false]) {
        const doc = Automerge.change(
          Automerge.init<any>({ auditMode }),
          { message: "both" },
          d => {
            d.a = 1
            Automerge.getFragments(d)
            Automerge.getCommits(d)
            d.b = 1
          },
        )
        assert.deepStrictEqual(doc, { a: 1, b: 1 })
        const history = Automerge.getHistory(doc)
        assert.deepStrictEqual(
          history.map(state => state.change.message),
          ["both"],
        )
      }
    })

    it("adds all commits or none", () => {
      const commit = (actor: string) => {
        const doc = Automerge.from<any>(
          { [actor]: Array.from({ length: 6000 }, (_, i) => i) },
          { actor, auditMode: false },
        )
        return Automerge.getCommits(doc)[0]
      }
      const doc = Automerge.from<any>(
        { mine: 1 },
        { actor: "aaaa", auditMode: false },
      )
      const heads = Automerge.getHeads(doc)
      const commits = [commit("eeee"), commit("aaaa")]
      assert.throws(() => Automerge.addCommits(doc, commits))
      assert.deepStrictEqual(Automerge.getHeads(doc), heads)
    })

    it("copies a document that masks an author at a change it lacks", () => {
      let doc = Automerge.from<any>(
        { a: 1, b: 1 },
        { author: "ab", auditMode: false },
      )
      doc = Automerge.maskAuthor(doc, "ab", ["9@aaaa"])
      assert.strictEqual(Object.keys(Automerge.anonymize(doc)).length, 2)
      assert.throws(() => Automerge.clone(doc, { auditMode: true }))
    })

    it("must be a boolean", () => {
      const doc = Automerge.init()
      const notBoolean: any = null
      assert.throws(
        () => Automerge.clone(doc, { auditMode: notBoolean }),
        /auditMode option must be a boolean/,
      )
      const auditMode = "no" as unknown as boolean
      assert.throws(() => Automerge.init({ auditMode }), /boolean/)
    })

    it("signs changes in either mode", async () => {
      const { subtle } = webcrypto
      const keys = (await subtle.generateKey("Ed25519", true, [
        "sign",
        "verify",
      ])) as CryptoKeyPair
      const key = await subtle.exportKey("raw", keys.publicKey)
      const author = Buffer.from(key).toString("hex")
      const options = { attested: true, author, auditMode: false }
      let doc = Automerge.from<any>({ a: 1 }, options)
      assert.deepStrictEqual(Automerge.getPublishedHeads(doc), [])

      const [{ message }] = Automerge.signingRequests(doc)
      const signature = new Uint8Array(
        await subtle.sign("Ed25519", keys.privateKey, Buffer.from(message)),
      )
      doc = Automerge.insertSignatures(doc, [{ message, signature }]).doc
      assert.deepStrictEqual(
        Automerge.getPublishedHeads(doc),
        Automerge.getHeads(doc),
      )
      for (const auditMode of [true, false]) {
        const saved = Automerge.save(doc)
        const loaded = Automerge.load(saved, { ...options, auditMode })
        assert.deepStrictEqual(loaded, { a: 1 })
        assert.strictEqual(Automerge.hasUnpublishedChanges(loaded), false)
      }
    })
  })
})
