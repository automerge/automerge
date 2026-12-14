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

// A path is resolved at the view point too, so it names the object it named
// there, even if the path now leads to another object or nowhere.
describe("paths at a view point", () => {
  /**
   * At `first`, `/text` is bold "hello" starting with a block and `/list/1`
   * is `{ a: 1 }`. Then `/text` is replaced and `/list` gains a new first
   * element, so `/list/1` is `{ b: 2 }`, and `/gone` is deleted.
   */
  function replaced() {
    const doc = create({ actor: "aabbcc" });
    const text = doc.putObject("_root", "text", "hello");
    doc.splitBlock(text, 0, { type: "p", parents: [], attrs: {} });
    doc.mark(text, { start: 1, end: 6, expand: "none" }, "bold", true);
    const list = doc.putObject("_root", "list", []);
    doc.insertObject(list, 0, { b: 2 });
    doc.insertObject(list, 1, { a: 1 });
    doc.putObject("_root", "gone", { c: 3 });
    doc.commit();
    const first = doc.getHeads();
    const cursor = doc.getCursor("/text", 1);
    doc.putObject("_root", "text", "other");
    doc.delete(list, 0);
    doc.delete("_root", "gone");
    doc.commit();
    return { doc, first, cursor };
  }

  it("text, spans, marks, marksAt and getBlock", () => {
    const { doc, first } = replaced();
    assert.equal(doc.text("/text"), "other");
    assert.equal(doc.text("/text", first), "￼hello");
    assert.equal(doc.spans("/text", first).length, 2);
    assert.deepEqual(
      doc.marks("/text", first).map((m) => m.name),
      ["bold"],
    );
    assert.deepEqual(doc.marksAt("/text", 1, first), { bold: true });
    assert.deepEqual(doc.getBlock("/text", 0, first), {
      type: "p",
      parents: [],
      attrs: {},
    });
  });

  it("get, keys, length and materialize", () => {
    const { doc, first } = replaced();
    assert.equal(doc.get("/list/1", "a", first), 1);
    assert.deepEqual(doc.keys("/list/1", first), ["a"]);
    assert.equal(doc.length("/list", first), 2);
    assert.deepEqual(doc.keys("/gone", first), ["c"]);
    assert.deepEqual(doc.materialize("/gone", first), { c: 3 });
    assert.deepEqual(doc.objInfo("/gone", first), {
      id: doc.get("_root", "gone", first),
      type: "map",
      path: ["gone"],
    });
  });

  it("getCursor and getCursorPosition", () => {
    const { doc, first, cursor } = replaced();
    assert.equal(doc.getCursorPosition("/text", cursor, first), 1);
    assert.equal(doc.getCursor("/text", 1, first), cursor);
  });

  it("diffPath follows its path at after", () => {
    const doc = create({ actor: "aabbcc" });
    const m = doc.putObject("_root", "m", {});
    doc.commit();
    const before = doc.getHeads();
    doc.put(m, "a", 1);
    doc.commit();
    const after = doc.getHeads();
    doc.putObject("_root", "m", { b: 2 });
    doc.commit();
    assert.deepEqual(doc.diffPath("/m", before, after), [
      { action: "put", path: ["m", "a"], value: 1 },
    ]);
  });

  // A path that names nothing at `after` is followed at `before`.
  it("diffPath follows its path at before if it names nothing at after", () => {
    const doc = create({ actor: "aabbcc" });
    doc.commit();
    const empty = doc.getHeads();
    const m = doc.putObject("_root", "m", {});
    doc.put(m, "a", 1);
    doc.commit();
    const full = doc.getHeads();
    doc.delete("_root", "m");
    doc.commit();
    const deleted = doc.getHeads();
    assert.deepEqual(doc.diffPath("/m", full, empty), doc.diffPath(m, full, empty));
    assert.deepEqual(
      doc.diffPath("/m", full, deleted),
      doc.diffPath(m, full, deleted),
    );
    assert.throws(() => doc.diffPath("/m", empty, deleted), /invalid path/);
  });

  it("materialize reads the root at the view point when given no object", () => {
    const doc = create({ actor: "aabbcc" });
    doc.put("_root", "x", 1);
    doc.commit();
    const first = doc.getHeads();
    doc.put("_root", "y", 2);
    doc.commit();
    assert.deepEqual(doc.materialize(undefined, first), { x: 1 });
    assert.deepEqual(doc.materialize(null as any, first), { x: 1 });
  });

  it("throws for a path that names nothing at the view point", () => {
    const doc = create({ actor: "aabbcc" });
    doc.commit();
    const empty = doc.getHeads();
    doc.putObject("_root", "text", "hello");
    doc.commit();
    assert.throws(() => doc.materialize("/text", empty), /invalid path/);
    assert.throws(() => doc.getCursor("/text", 0, empty), /invalid path/);
    assert.throws(
      () => doc.getCursorPosition("/text", "1@aabbcc", empty),
      /invalid path/,
    );
  });

  it("is resolved at the latest document without a view point", () => {
    const { doc } = replaced();
    assert.throws(() => doc.keys("/gone"));
    assert.equal(doc.get("/list/0", "a"), 1);
    // materialize and the cursor functions read the root instead.
    assert.deepEqual(doc.materialize("/gone"), doc.materialize("/"));
    assert.throws(() => doc.getCursor("/gone", 0), /only valid on text/);
  });
});
