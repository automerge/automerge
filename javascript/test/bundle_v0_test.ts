import { default as assert } from "assert"
import * as Automerge from "../src/entrypoints/fullfat_node.js"

// rust/automerge/tests/fixtures/bundle_v0_automerge_3_3_2.bin: a BundleV0
// chunk written by automerge 3.3.2. Bundles like it are in circulation and
// must keep loading; if this fails, fix the reader, not the test.
const BUNDLE_3_3_2 = new Uint8Array(
  Buffer.from(
    "hW9Kg4H6HPMDvgIAAQQBAgMECQECAwITBiMGMwJFAlAEUwRgAgUABQECAX0EDA17AQQMDQMFAAAFfwAEAX8AAwEFAA4BBAMKEQgTGxUfIQI0DUIWVhpXInAVcQJzBrMBGgAHGgAAB38CAgB/BBYAAAgCAAABFgAAB3sAAwF8BwQBfwcEAXR1AQABAAEAAQABAAECB2NvdW50ZXJ/BGxpc3QCAW5+BG5hbWUEdGV4dAAaIQAHDwEBAQEBAQEBAQEBeQEFAgEDAQQPAXUDAQMBAwEDAQMBA3kYFAAUAHYAAhR/VgwWdQAWABYAFgAWABYABwUqZml4dHVyZQECdGhyZWVoZWxsbyB0aGVyZSB3b3JsZH4AAQIAfwERAHUBAAEAAQABAAEAAQgAfSB+bgUBfQV9BQIBfn0EBAF/BwUCf3AFAQYCfGMBfAE=",
    "base64",
  ),
)

describe("BundleV0 compatibility", () => {
  it("loads a bundle written by automerge 3.3.2 through loadIncremental", () => {
    const doc = Automerge.loadIncremental(Automerge.init<any>(), BUNDLE_3_3_2)
    assert.equal(doc.name, "fixture")
    // a scalar string in a list reads back as an ImmutableString
    assert.deepStrictEqual(doc.list.map(String), ["1", "2", "three"])
    assert.equal(doc.text, "hello there")
    assert.equal(doc.n, undefined)
    assert.equal(Number(doc.counter), 12)
    assert.deepStrictEqual(Automerge.getHeads(doc), [
      "9bfe6212a03b1a679680f7ceae96dc4b2a2dcda76ef729f9e4359f2f4d697138",
    ])
  })
})
