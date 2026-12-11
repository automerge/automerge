import { describe, it } from "mocha";
import assert from "assert";
import { create } from "../nodejs/automerge_wasm.cjs";

// The low-level reads accept a view point as well as heads. A view point with
// a write-frontier reads under it, whatever the document's own write-frontier.
describe("reads at a view point", () => {
  const author = "07".repeat(32);

  /**
   * `author` writes `x`, a list `[1]` and text `"a"`, then (after `first`)
   * `y`, a second list element, more text and a block.
   */
  function twoChanges() {
    const doc = create({ author });
    doc.put("_root", "x", 1);
    const list = doc.putObject("_root", "list", [1]);
    const text = doc.putObject("_root", "text", "a");
    doc.commit();
    const first = doc.getHeads();
    doc.put("_root", "y", 2);
    doc.insert(list, 1, 2);
    doc.splice(text, 1, 0, "b");
    doc.splitBlock(text, 2, { type: "p", parents: [], attrs: {} });
    doc.commit();
    const heads = doc.getHeads();
    const masked = { heads, writeFrontier: { [author]: first } };
    return { doc, list, text, heads, masked };
  }

  it("get, getWithType and getAll", () => {
    const { doc, heads, masked } = twoChanges();
    assert.equal(doc.get("_root", "y", heads), 2);
    assert.equal(doc.get("_root", "y", masked), undefined);
    assert.equal(doc.getWithType("_root", "y", masked), null);
    assert.deepEqual(doc.getAll("_root", "y", masked), []);
    assert.equal(doc.get("_root", "x", masked), 1);
  });

  it("keys, length and text", () => {
    const { doc, list, text, heads, masked } = twoChanges();
    assert.deepEqual(doc.keys("_root", heads), ["list", "text", "x", "y"]);
    assert.deepEqual(doc.keys("_root", masked), ["list", "text", "x"]);
    assert.equal(doc.length(list, heads), 2);
    assert.equal(doc.length(list, masked), 1);
    assert.equal(doc.text(text, masked), "a");
  });

  it("getBlock", () => {
    const { doc, text, heads, masked } = twoChanges();
    assert.deepEqual(doc.getBlock(text, 2, heads), {
      type: "p",
      parents: [],
      attrs: {},
    });
    assert.equal(doc.getBlock(text, 2, masked), null);
  });

  it("rejects a malformed view point", () => {
    const { doc } = twoChanges();
    assert.throws(() => doc.get("_root", "x", { heads: "nope" } as any));
    assert.throws(() => doc.keys("_root", { nope: [] } as any));
  });
});
