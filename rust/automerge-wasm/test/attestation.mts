import { describe, it, before } from "mocha";
import assert from "assert";
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  sign as signWith,
  webcrypto,
} from "node:crypto";
import { create, load, initSyncState } from "../nodejs/automerge_wasm.cjs";
import type {
  Automerge,
  Fragment,
  SignatureBatchOutcome,
  SignatureInsertion,
  SigningRequest,
} from "../nodejs/automerge_wasm.cjs";

const subtle = webcrypto.subtle;

const SIGNING_PREFIX = "automerge-change-signature-v1";

const CHUNK_MAGIC = [0x85, 0x6f, 0x4a, 0x83];
const CHUNK_DOCUMENT = 0;
const CHUNK_SIGNATURES = 4;
const CHUNK_BUNDLE = 5;

type Signer = {
  author: string;
  sign: (data: Uint8Array) => Promise<Uint8Array>;
};

async function makeSigner(): Promise<Signer> {
  const keys = (await subtle.generateKey("Ed25519", true, [
    "sign",
    "verify",
  ])) as CryptoKeyPair;
  const rawPub = new Uint8Array(await subtle.exportKey("raw", keys.publicKey));
  return signerFor(keys.privateKey, rawPub);
}

/** PKCS #8 encoding of an Ed25519 private key, up to its 32-byte seed. */
const ED25519_PKCS8_PREFIX = Buffer.from(
  "302e020100300506032b657004220420",
  "hex",
);

/**
 * A signer whose key is derived from `seed`, so the hashes of the changes it
 * authors are the same on every run.
 */
async function seededSigner(seed: number): Promise<Signer> {
  const pkcs8 = Buffer.concat([ED25519_PKCS8_PREFIX, Buffer.alloc(32, seed)]);
  const privateKey = await subtle.importKey("pkcs8", pkcs8, "Ed25519", true, [
    "sign",
  ]);
  const { x } = await subtle.exportKey("jwk", privateKey);
  if (!x) throw new Error("an Ed25519 JWK has a public key");
  return signerFor(privateKey, Buffer.from(x, "base64url"));
}

function signerFor(privateKey: CryptoKey, rawPub: Uint8Array): Signer {
  return {
    author: Buffer.from(rawPub).toString("hex"),
    sign: async (data) =>
      new Uint8Array(
        await subtle.sign("Ed25519", privateKey, Buffer.from(data)),
      ),
  };
}

/** A signer whose key, and so whose change hashes, never vary. */
function fixedSigner(seed: number): Signer {
  const der = Buffer.from(
    ED25519_PKCS8_PREFIX.toString("hex") + seed.toString(16).padStart(2, "0").repeat(32),
    "hex",
  );
  const key = createPrivateKey({ key: der, format: "der", type: "pkcs8" });
  const { x } = createPublicKey(key).export({ format: "jwk" });
  return {
    author: Buffer.from(x as string, "base64url").toString("hex"),
    sign: async (data) => new Uint8Array(signWith(null, data, key)),
  };
}

async function signAll(requests: SigningRequest[], signer: Signer) {
  const inputs = [];
  for (const { message } of requests) {
    inputs.push({ message, signature: await signer.sign(message) });
  }
  return inputs;
}

function completed(outcome: SignatureBatchOutcome): SignatureInsertion[] {
  assert.equal(outcome.status, "completed", JSON.stringify(outcome));
  if (outcome.status !== "completed") throw new Error("unreachable");
  return outcome.insertions;
}

function messageFor(hash: string): Uint8Array {
  const prefix = Buffer.from(SIGNING_PREFIX, "utf8");
  return new Uint8Array(Buffer.concat([prefix, Buffer.from(hash, "hex")]));
}

type Chunk = { type: number; start: number; end: number };

/** The top-level chunks of `bytes`, by type and byte range. */
function chunks(bytes: Uint8Array): Chunk[] {
  const out: Chunk[] = [];
  let pos = 0;
  while (pos < bytes.length) {
    assert.deepEqual([...bytes.subarray(pos, pos + 4)], CHUNK_MAGIC);
    const type = bytes[pos + 8];
    let len = 0;
    let shift = 0;
    let at = pos + 9;
    for (;;) {
      const byte = bytes[at++];
      len += (byte & 0x7f) * 2 ** shift;
      shift += 7;
      if (byte < 0x80) break;
    }
    out.push({ type, start: pos, end: at + len });
    pos = at + len;
  }
  return out;
}

/** The checksum a chunk header carries for the rest of `chunk`. */
function checksum(bytes: Uint8Array, chunk: Chunk): Uint8Array {
  const digest = createHash("sha256")
    .update(bytes.subarray(chunk.start + 8, chunk.end))
    .digest();
  return new Uint8Array(digest.subarray(0, 4));
}

/** `fragment`'s bytes with its last signature byte, the bundle's last
 * byte, flipped and the checksum recomputed, so only verification can fail. */
function forged(fragment: Fragment): Uint8Array {
  const bytes = fragment.bytes.slice();
  const [bundle] = chunks(bytes);
  const header = bytes.subarray(bundle.start + 4, bundle.start + 8);
  assert.deepEqual(header, checksum(bytes, bundle));
  bytes[bundle.end - 1] ^= 0xff;
  header.set(checksum(bytes, bundle));
  return bytes;
}

/**
 * An attested document with `values.length` committed, unsigned local changes.
 *
 * The commit messages and times are fixed, so with a fixed `actor` and a
 * {@link seededSigner} the change hashes are the same on every run.
 */
async function draftingDoc(values: number[], actor?: string, signer?: Signer) {
  signer ??= await makeSigner();
  const doc = create({ attested: true, author: signer.author, actor });
  const heads: string[] = [];
  for (const value of values) {
    doc.put("/", `k${value}`, value);
    const head = doc.commit(`commit ${value}`, value);
    assert.ok(head);
    heads.push(head);
  }
  return { signer, doc, heads };
}

/** Sign and insert every outstanding request, asserting a completed batch. */
async function publish(doc: Automerge, signer: Signer) {
  completed(doc.insertSignatures(await signAll(doc.signingRequests(), signer)));
}

/** A one-commit attested document plus a valid signature input for it. */
async function docWithOneInput() {
  const { signer, doc, heads } = await draftingDoc([1]);
  const [good] = await signAll(doc.signingRequests(), signer);
  return { doc, good, head: heads[0] };
}

/**
 * A fully published attested document with one commit, whose hash is the same
 * on every run (see {@link seededSigner}).
 */
async function publishedDoc(): Promise<Automerge> {
  const { signer, doc } = await draftingDoc([1], "01", await seededSigner(1));
  await publish(doc, signer);
  return doc;
}

/** An empty attested receiver with a fresh author. */
async function receiverDoc(): Promise<Automerge> {
  return create({ attested: true, author: (await makeSigner()).author });
}

/** Every listed fragment with its bytes. */
function exportFragments(doc: Automerge): Fragment[] {
  const meta = doc.getFragmentMetadata();
  const bytes = doc.bundleFragmentMetadata(meta);
  return meta.map((m, i) => ({ ...m, bytes: bytes[i] }));
}

describe("attested option plumbing", () => {
  it("create rejects attestation without an author", () => {
    assert.throws(() => create({ attested: true }), RangeError);
  });

  it("create rejects an author that is not a usable key", () => {
    assert.throws(
      () => create({ attested: true, author: "010203" }),
      RangeError,
    );
  });

  it("create accepts a usable author and fixes it on the document", async () => {
    const { author } = await makeSigner();
    assert.equal(create({ attested: true, author }).getAuthor(), author);
  });

  it("create rejects a non-boolean attested option", () => {
    assert.throws(
      () => create({ attested: "yes" as unknown as boolean }),
      RangeError,
    );
  });

  it("create accepts attestation outside audit mode", async () => {
    const { author } = await makeSigner();
    const doc = create({ attested: true, author, auditMode: false });
    assert.equal(doc.isAuditMode(), false);
    assert.equal(doc.getAuthor(), author);
  });

  it("load rejects attestation without an author", () => {
    assert.throws(() => load(new Uint8Array(0), { attested: true }), RangeError);
  });

  it("load accepts attestation outside audit mode", async () => {
    const { author } = await makeSigner();
    const doc = load(new Uint8Array(0), {
      attested: true,
      author,
      auditMode: false,
    });
    assert.equal(doc.isAuditMode(), false);
    assert.equal(doc.getAuthor(), author);
  });

  it("load accepts a usable author and fixes it on the document", async () => {
    const { author } = await makeSigner();
    const doc = load(new Uint8Array(0), { attested: true, author });
    assert.equal(doc.getAuthor(), author);
  });
});

describe("signingRequests()", () => {
  it("returns one {hash, message} entry per unsigned local commit", async () => {
    const { doc, heads } = await draftingDoc([1, 2]);
    const requests = doc.signingRequests();
    assert.deepEqual(requests.map((r) => r.hash).sort(), [...heads].sort());
    for (const request of requests) {
      assert.ok(request.message instanceof Uint8Array);
      assert.equal(request.message.length, 61);
    }
  });

  it("builds each message as the signing prefix followed by the hash bytes", async () => {
    const { doc } = await draftingDoc([1]);
    const [request] = doc.signingRequests();
    assert.deepEqual(request.message, messageFor(request.hash));
  });

  it("returns an owned snapshot unaffected by later commits", async () => {
    const { doc } = await draftingDoc([1]);
    const requests = doc.signingRequests();
    const snapshotHashes = requests.map((r) => r.hash);
    doc.put("/", "extra", true);
    doc.commit("extra", 5);
    assert.deepEqual(
      requests.map((r) => r.hash),
      snapshotHashes,
    );
    assert.equal(doc.signingRequests().length, 2);
  });

  it("commits a pending transaction before listing requests", async () => {
    const { doc } = await draftingDoc([]);
    doc.put("/", "pending", 1);
    assert.equal(doc.pendingOps(), 1);
    const requests = doc.signingRequests();
    assert.equal(doc.pendingOps(), 0);
    assert.deepEqual(
      requests.map((r) => r.hash),
      doc.getHeads(),
    );
  });

  it("throws on an unattested document without closing the pending transaction", () => {
    const unattested = create({ actor: "09" });
    unattested.put("/", "u", 99);
    assert.throws(() => unattested.signingRequests(), RangeError);
    assert.equal(unattested.pendingOps(), 1);
  });
});

describe("insertSignatures()", () => {
  it("returns a completed outcome with one insertion per input", async () => {
    const { signer, doc } = await draftingDoc([1, 2]);
    const requests = doc.signingRequests();
    const inputs = await signAll(requests, signer);
    const insertions = completed(doc.insertSignatures(inputs));
    assert.equal(insertions.length, 2);
    for (const [i, insertion] of insertions.entries()) {
      assert.equal(insertion.hash, requests[i].hash);
      assert.deepEqual(insertion.message, inputs[i].message);
      assert.deepEqual(insertion.signature, inputs[i].signature);
      assert.deepEqual(insertion.result, { ok: true, insert: "stored" });
    }
  });

  it("returns insertion bytes as copies of the caller's buffers", async () => {
    const { doc, good } = await docWithOneInput();
    const [insertion] = completed(doc.insertSignatures([good]));
    assert.notStrictEqual(insertion.message, good.message);
    assert.notStrictEqual(insertion.signature, good.signature);
  });

  it("reports a repeated entry within one batch as a duplicate", async () => {
    const { signer, doc } = await draftingDoc([1]);
    const inputs = await signAll(doc.signingRequests(), signer);
    const insertions = completed(doc.insertSignatures([inputs[0], inputs[0]]));
    assert.deepEqual(insertions[0].result, { ok: true, insert: "stored" });
    assert.deepEqual(insertions[1].result, { ok: true, insert: "duplicate" });
  });

  it("reports a per-entry verification error and still processes later entries", async () => {
    const { signer, doc } = await draftingDoc([1, 2]);
    const mallory = await makeSigner();
    const [r1, r2] = doc.signingRequests();
    const insertions = completed(
      doc.insertSignatures([
        { message: r1.message, signature: await mallory.sign(r1.message) },
        { message: r2.message, signature: await signer.sign(r2.message) },
      ]),
    );
    assert.equal(insertions[0].result.ok, false);
    assert.match(
      (insertions[0].result as { error: string }).error,
      /verification/,
    );
    assert.deepEqual(insertions[1].result, { ok: true, insert: "stored" });
  });

  it("echoes the hash of an entry whose change is not applied", async () => {
    const { signer, doc } = await draftingDoc([1]);
    const unknown = messageFor("ee".repeat(32));
    const [insertion] = completed(
      doc.insertSignatures([
        { message: unknown, signature: await signer.sign(unknown) },
      ]),
    );
    assert.equal(insertion.hash, "ee".repeat(32));
    assert.equal(insertion.result.ok, false);
    assert.match((insertion.result as { error: string }).error, /not applied/);
  });

  it("reports an empty batch as completed", async () => {
    const { doc } = await draftingDoc([]);
    assert.deepEqual(doc.insertSignatures([]), {
      status: "completed",
      insertions: [],
    });
  });

  it("rejects a malformed entry without processing the batch or closing the transaction", async () => {
    const { doc, good, head } = await docWithOneInput();
    doc.put("/", "b", 2);
    assert.equal(doc.pendingOps(), 1);
    const malformed: unknown[] = [
      [good, { message: new Uint8Array(61), signature: good.signature }],
      [
        good,
        { message: good.message.subarray(0, 40), signature: good.signature },
      ],
      [good, { message: good.message, signature: new Uint8Array(63) }],
      [good, { message: "nope", signature: good.signature }],
      [good, null],
    ];
    for (const inputs of malformed) {
      const outcome = doc.insertSignatures(inputs as never);
      assert.equal(outcome.status, "rejected", JSON.stringify(outcome));
      if (outcome.status === "rejected")
        assert.match(outcome.reason, /index 1/);
      assert.equal(doc.pendingOps(), 1);
    }
    // The good entry at index 0 was never processed.
    const outstanding = doc.signingRequests().map((r) => r.hash);
    assert.equal(outstanding.length, 2);
    assert.ok(outstanding.includes(head));
  });

  it("rejects an input that is not an array", async () => {
    const { doc } = await draftingDoc([1]);
    const outcome = doc.insertSignatures("not an array" as never);
    assert.equal(outcome.status, "rejected");
    if (outcome.status === "rejected") assert.match(outcome.reason, /array/);
  });

  it("rejects an oversized buffer by its reported length", async () => {
    const { doc, good } = await docWithOneInput();
    // Over-length buffers are rejected by their reported length before any
    // copy is made; a small buffer is enough to exercise that path.
    const huge = new Uint8Array(4096);
    const prefix = good.message.length - 32;
    for (const [bad, found] of [
      // The message error reports the hash-suffix length past the prefix.
      [{ message: huge, signature: good.signature }, 4096 - prefix],
      [{ message: good.message, signature: huge }, 4096],
    ] as const) {
      const outcome = doc.insertSignatures([good, bad]);
      assert.equal(outcome.status, "rejected");
      if (outcome.status === "rejected")
        assert.match(outcome.reason, new RegExp(`index 1.*found ${found}$`));
    }
    assert.equal(doc.hasUnpublishedChanges(), true);
  });

  it("rejects a batch on an unattested document without closing the transaction", async () => {
    const { good } = await docWithOneInput();
    const unattested = create({ actor: "09" });
    unattested.put("/", "u", 99);
    assert.equal(unattested.insertSignatures([good]).status, "rejected");
    assert.equal(unattested.pendingOps(), 1);
    assert.equal(unattested.hasUnpublishedChanges(), false);
  });

  // The `publicationFailed` arm needs two equivocating pending groups to
  // trigger; that scenario is pinned in Rust, not here.
});

describe("hasUnpublishedChanges()", () => {
  it("never commits a pending transaction", async () => {
    const { doc } = await draftingDoc([]);
    assert.equal(doc.hasUnpublishedChanges(), false);
    doc.put("/", "pending", 1);
    doc.hasUnpublishedChanges();
    assert.equal(doc.pendingOps(), 1);
    doc.commit();
    assert.equal(doc.hasUnpublishedChanges(), true);
  });
});

describe("entry points on an attested document", () => {
  let doc: Automerge;
  let head: string;
  let unattestedPeer: Automerge;

  before(async () => {
    const drafting = await draftingDoc([1]);
    doc = drafting.doc;
    head = drafting.heads[0];
    await publish(doc, drafting.signer);
    unattestedPeer = create({ actor: "09" });
    unattestedPeer.applyChanges(doc.getChanges([]));
  });

  it("applyChanges rejects a bare change", () => {
    const raw = doc.getChangeByHash(head);
    assert.ok(raw);
    assert.throws(() => doc.applyChanges([raw]), RangeError);
  });

  it("loadIncremental rejects a bare change chunk", () => {
    const raw = doc.getChangeByHash(head);
    assert.ok(raw);
    assert.throws(() => doc.loadIncremental(raw), RangeError);
  });

  it("merge rejects an unattested document", () => {
    assert.throws(() => doc.merge(unattestedPeer), RangeError);
  });

  it("an unattested document rejects merging an attested one", () => {
    const heads = unattestedPeer.getHeads();
    assert.throws(() => unattestedPeer.merge(doc), RangeError);
    assert.deepEqual(unattestedPeer.getHeads(), heads);
  });

  it("merge accepts another attested document and returns the new heads", async () => {
    const { signer, doc: peer } = await draftingDoc([7], "02");
    await publish(peer, signer);
    const merged = peer.merge(doc);
    assert.deepEqual(merged.sort(), peer.getHeads().sort());
    assert.ok(merged.includes(head));
  });

  it("merge leaves out the other document's unpublished drafts", async () => {
    const { signer, doc: source } = await draftingDoc([1], "03");
    await publish(source, signer);
    const published = source.getHeads();
    source.put("/", "draft", true);
    source.commit("draft", 2);
    const target = await receiverDoc();
    target.merge(source);
    assert.deepEqual(target.getHeads(), published);
    assert.equal(target.get("/", "draft"), undefined);
    assert.equal(target.get("/", "k1"), 1);
  });

  it("generateSyncMessage rejects an attested document", () => {
    assert.throws(() => doc.generateSyncMessage(initSyncState()), RangeError);
  });

  it("receiveSyncMessage rejects an attested document", () => {
    const msg = unattestedPeer.generateSyncMessage(initSyncState());
    assert.ok(msg != null);
    assert.throws(
      () => doc.receiveSyncMessage(initSyncState(), msg),
      RangeError,
    );
  });

  it("fork rejects explicit heads", () => {
    assert.throws(() => doc.fork(undefined, [head]), RangeError);
  });

  it("fork at current heads inherits attestation", () => {
    assert.deepEqual(doc.fork("02").signingRequests(), []);
  });

  it("load rejects a signed snapshot without attested options", () => {
    assert.throws(() => load(doc.save()), RangeError);
  });

  it("an unattested document rejects signed fragments", () => {
    const fresh = create({ actor: "0a" });
    assert.throws(() => fresh.applyFragments(exportFragments(doc)), RangeError);
    assert.deepEqual(fresh.getHeads(), []);
  });
});

describe("fragments on an attested document", () => {
  it("lists nothing until the local author has signed", async () => {
    const { signer, doc } = await draftingDoc([1, 2]);
    assert.deepEqual(doc.getFragmentMetadata(), []);
    assert.deepEqual(doc.getFragmentsAfter([]), []);
    await publish(doc, signer);
    assert.ok(doc.getFragmentMetadata().length > 0);
  });

  it("lists only published history after a further draft", async () => {
    const { signer, doc } = await draftingDoc([1]);
    await publish(doc, signer);
    const published = doc.getHeads();
    doc.put("/", "draft", true);
    doc.commit("draft", 2);
    const target = await receiverDoc();
    target.applyFragments(doc.getFragmentsAfter([]));
    assert.deepEqual(target.getHeads(), published);
    assert.equal(target.get("/", "draft"), undefined);
  });

  it("encodes each fragment as one bundle carrying its signatures", async () => {
    const { signer, doc } = await draftingDoc([1, 2, 3]);
    await publish(doc, signer);
    for (const fragment of exportFragments(doc)) {
      assert.deepEqual(
        chunks(fragment.bytes).map((c) => c.type),
        [CHUNK_BUNDLE],
      );
    }
  });

  it("getFragmentsAfter sends a partly covered fragment whole even when partial", async () => {
    const signer = fixedSigner(1);
    const doc = create({
      attested: true,
      author: signer.author,
      actor: "0123456789abcdef",
    });
    for (let i = 0; i < 300; i++) {
      doc.put("/", "n", i);
      doc.commit(null, 1700000013);
    }
    await publish(doc, signer);
    const fragment = doc
      .getFragmentMetadata({ start: 1 })
      .find((m) => m.members.length > 2);
    assert.ok(fragment, "fixed inputs produce a multi-change fragment");
    const [whole] = doc.bundleFragmentMetadata([fragment]);
    const covered = fragment.members.find(
      (m) => m !== fragment.head && !fragment.boundary.includes(m),
    );
    assert.ok(covered);
    for (const partial of [false, true]) {
      const after = doc.getFragmentsAfter([covered], partial);
      const sent = after.find((f) => f.head === fragment.head);
      assert.ok(sent, `partial: ${partial}`);
      assert.deepEqual(sent.bytes, whole);
      for (const f of after) {
        assert.deepEqual(
          chunks(f.bytes).map((c) => c.type),
          [CHUNK_BUNDLE],
        );
      }
    }
  });

  it("bundleFragmentMetadata throws for a meta it cannot prove", async () => {
    const doc = await publishedDoc();
    const [meta] = doc.getFragmentMetadata();
    assert.throws(
      () => doc.bundleFragmentMetadata([{ ...meta, head: "ff".repeat(32) }]),
      RangeError,
    );
  });

  it("getFragmentMeta finds a listed fragment by its head", async () => {
    const doc = await publishedDoc();
    for (const meta of doc.getFragmentMetadata()) {
      assert.deepEqual(doc.getFragmentMeta(meta.head), meta);
    }
  });

  it("applyFragments rejects a fragment without its signatures", async () => {
    const doc = await publishedDoc();
    const unattested = create({ actor: "09" });
    unattested.applyChanges(doc.getChanges([]));
    const [fragment] = exportFragments(unattested);
    assert.equal(fragment.head, exportFragments(doc)[0].head);
    const target = await receiverDoc();
    assert.throws(() => target.applyFragments([fragment]), RangeError);
    assert.deepEqual(target.getHeads(), []);
  });

  it("applyFragments rejects a fragment whose signature does not verify", async () => {
    const [fragment] = exportFragments(await publishedDoc());
    const target = await receiverDoc();
    assert.throws(
      () => target.applyFragments([{ ...fragment, bytes: forged(fragment) }]),
      RangeError,
    );
    assert.deepEqual(target.getHeads(), []);
  });

  it("applyFragments applies nothing from a batch holding one forged fragment", async () => {
    const { signer, doc } = await draftingDoc([1, 2, 3], "01", await seededSigner(1));
    await publish(doc, signer);
    const [first, second, last] = doc.getFragmentsAfter([]);
    const target = await receiverDoc();
    assert.throws(
      () =>
        target.applyFragments([
          first,
          second,
          { ...last, bytes: forged(last) },
        ]),
      RangeError,
    );
    assert.deepEqual(target.getHeads(), []);
  });

  it("drops a forged fragment held for its ancestry once the ancestry arrives", async () => {
    const { signer, doc, heads } = await draftingDoc([1, 2, 3], "01", await seededSigner(1));
    await publish(doc, signer);
    const [first, second, last] = doc.getFragmentsAfter([]);
    const target = await receiverDoc();
    // Its author is unknown until the ancestry arrives, so it cannot be
    // disproved yet and waits instead.
    target.applyFragments([{ ...last, bytes: forged(last) }]);
    assert.deepEqual(target.getHeads(), []);
    target.applyFragments([first, second]);
    assert.deepEqual(target.getHeads(), [heads[1]]);
    assert.deepEqual(target.materialize("/"), { k1: 1, k2: 2 });
    target.applyFragments([last]);
    assert.deepEqual(target.getHeads(), doc.getHeads());
  });

  it("applyFragments trusts the bytes over mislabelled metadata", async () => {
    const doc = await publishedDoc();
    const [fragment] = exportFragments(doc);
    for (const mislabelled of [
      { ...fragment, head: "ff".repeat(32) },
      { ...fragment, boundary: ["ff".repeat(32)] },
    ]) {
      const target = await receiverDoc();
      target.applyFragments([mislabelled]);
      assert.deepEqual(target.getHeads(), doc.getHeads());
    }
  });

  it("syncFragments converges two signing peers on published history", async () => {
    const a = await draftingDoc([1], "0a");
    const b = await draftingDoc([2], "0b");
    await publish(a.doc, a.signer);
    await publish(b.doc, b.signer);
    let toB = a.doc.syncFragments([]);
    let toA = b.doc.syncFragments(toB);
    toB = a.doc.syncFragments(toA);
    b.doc.syncFragments(toB);
    assert.deepEqual(a.doc.getHeads().sort(), b.doc.getHeads().sort());
    assert.deepEqual(a.doc.materialize("/"), { k1: 1, k2: 2 });
    assert.deepEqual(b.doc.materialize("/"), { k1: 1, k2: 2 });
  });
});

describe("end to end", () => {
  it("signs, publishes and transfers history to peers", async () => {
    const { signer, doc } = await draftingDoc(
      [1, 2],
      "01",
      await seededSigner(1),
    );
    assert.equal(doc.hasUnpublishedChanges(), true);
    await publish(doc, signer);
    assert.deepEqual(doc.signingRequests(), []);
    assert.equal(doc.hasUnpublishedChanges(), false);
    const content = { k1: 1, k2: 2 };

    const viaFragments = await receiverDoc();
    viaFragments.applyFragments(exportFragments(doc));
    assert.deepEqual(viaFragments.getHeads(), doc.getHeads());
    assert.deepEqual(viaFragments.materialize("/"), content);
    assert.deepEqual(viaFragments.signingRequests(), []);
    assert.equal(viaFragments.hasUnpublishedChanges(), false);

    const viaAfter = await receiverDoc();
    viaAfter.applyFragments(doc.getFragmentsAfter([]));
    assert.deepEqual(viaAfter.getHeads(), doc.getHeads());
    assert.deepEqual(viaAfter.materialize("/"), content);

    const viaIncremental = await receiverDoc();
    for (const fragment of exportFragments(doc)) {
      viaIncremental.loadIncremental(fragment.bytes);
    }
    assert.deepEqual(viaIncremental.getHeads(), doc.getHeads());
    assert.deepEqual(viaIncremental.materialize("/"), content);

    const wire = Buffer.concat(exportFragments(doc).map((f) => f.bytes));
    const loaded = load(wire, { attested: true, author: signer.author });
    assert.deepEqual(loaded.getHeads(), doc.getHeads());
    assert.deepEqual(loaded.materialize("/"), content);
  });

  it("saves published history as a snapshot and one signatures chunk a signing load accepts", async () => {
    const { signer, doc } = await draftingDoc([1, 2, 3]);
    await publish(doc, signer);
    const saved = doc.save();
    assert.deepEqual(
      chunks(saved).map((c) => c.type),
      [CHUNK_DOCUMENT, CHUNK_SIGNATURES],
    );
    const loaded = load(saved, {
      attested: true,
      author: (await makeSigner()).author,
    });
    assert.deepEqual(loaded.getHeads(), doc.getHeads());
    assert.deepEqual(loaded.materialize("/"), { k1: 1, k2: 2, k3: 3 });
    assert.equal(loaded.hasUnpublishedChanges(), false);
  });

  it("save leaves out unpublished drafts", async () => {
    const { signer, doc } = await draftingDoc([1]);
    await publish(doc, signer);
    const published = doc.getHeads();
    doc.put("/", "draft", true);
    doc.commit("draft", 2);
    const loaded = load(doc.save(), { attested: true, author: signer.author });
    assert.deepEqual(loaded.getHeads(), published);
    assert.equal(loaded.get("/", "draft"), undefined);
    // The live document keeps its draft.
    assert.equal(doc.hasUnpublishedChanges(), true);
    assert.equal(doc.get("/", "draft"), true);
  });
});

describe("attested documents outside audit mode", () => {
  /** A next-mode attested document with `values.length` published changes. */
  async function publishedNext(values: number[], actor: string) {
    const signer = await makeSigner();
    const doc = create({
      attested: true,
      author: signer.author,
      actor,
      auditMode: false,
    });
    for (const value of values) {
      doc.put("/", `k${value}`, value);
      doc.commit(`commit ${value}`, value);
    }
    assert.equal(doc.hasUnpublishedChanges(), true);
    await publish(doc, signer);
    assert.equal(doc.hasUnpublishedChanges(), false);
    return { signer, doc };
  }

  it("saves published history as one signed bundle a signing load accepts", async () => {
    const { doc } = await publishedNext([1, 2, 3], "01");
    const saved = doc.save();
    assert.deepEqual(
      chunks(saved).map((c) => c.type),
      [CHUNK_BUNDLE],
    );
    const loaded = load(saved, {
      attested: true,
      author: (await makeSigner()).author,
      auditMode: false,
    });
    assert.deepEqual(loaded.getHeads(), doc.getHeads());
    assert.deepEqual(loaded.materialize("/"), { k1: 1, k2: 2, k3: 3 });
    assert.equal(loaded.hasUnpublishedChanges(), false);
  });

  it("loads into an audit-mode signing document", async () => {
    const { doc } = await publishedNext([1, 2], "01");
    const audit = load(doc.save(), {
      attested: true,
      author: (await makeSigner()).author,
    });
    assert.deepEqual(audit.materialize("/"), { k1: 1, k2: 2 });
    const back = load(audit.save(), {
      attested: true,
      author: (await makeSigner()).author,
      auditMode: false,
    });
    assert.deepEqual(back.getHeads(), doc.getHeads());
  });

  it("refuses unsigned history", async () => {
    const plain = create({ actor: "02", auditMode: false });
    plain.put("/", "x", 1);
    plain.commit("unsigned", 1);
    const { doc } = await publishedNext([1], "01");
    assert.throws(() => doc.loadIncremental(plain.save()), RangeError);
    const { author } = await makeSigner();
    assert.throws(
      () => load(plain.save(), { attested: true, author, auditMode: false }),
      RangeError,
    );
  });

  it("syncFragments converges two signing peers on published history", async () => {
    const a = await publishedNext([1], "0a");
    const b = await publishedNext([2], "0b");
    let toB = a.doc.syncFragments([]);
    let toA = b.doc.syncFragments(toB);
    toB = a.doc.syncFragments(toA);
    b.doc.syncFragments(toB);
    assert.deepEqual(a.doc.getHeads().sort(), b.doc.getHeads().sort());
    assert.deepEqual(a.doc.materialize("/"), { k1: 1, k2: 2 });
    assert.deepEqual(b.doc.materialize("/"), { k1: 1, k2: 2 });
  });

  it("stays attested across a switch into audit mode and back", async () => {
    const { signer, doc } = await publishedNext([1], "01");
    doc.enableAuditMode(true);
    assert.equal(doc.isAuditMode(), true);
    doc.put("/", "k2", 2);
    doc.commit("commit 2", 2);
    assert.equal(doc.signingRequests().length, 1);
    doc.enableAuditMode(false);
    assert.equal(doc.isAuditMode(), false);
    await publish(doc, signer);
    assert.equal(doc.hasUnpublishedChanges(), false);
    const loaded = load(doc.save(), {
      attested: true,
      author: (await makeSigner()).author,
      auditMode: false,
    });
    assert.deepEqual(loaded.getHeads(), doc.getHeads());
    assert.deepEqual(loaded.materialize("/"), { k1: 1, k2: 2 });
  });

  it("getPublishedHeads and getFragmentMetadataSince support an incremental sync loop", async () => {
    const signer = await seededSigner(7);
    const doc = create({ attested: true, author: signer.author, actor: "01" });
    const target = await receiverDoc();

    assert.deepEqual(doc.getPublishedHeads(), []);
    assert.deepEqual(doc.getFragmentMetadataSince([]), []);

    // Draft before signing does not advance published heads.
    const before1 = doc.getPublishedHeads();
    doc.put("/", "k", 1);
    const h1 = doc.commit("c1", 1);
    assert.ok(h1);
    assert.deepEqual(doc.getHeads(), [h1]);
    assert.deepEqual(doc.getPublishedHeads(), before1);
    assert.deepEqual(doc.getFragmentMetadataSince(before1), []);

    // Sign and publish: published heads advance and new metadata is returned.
    await publish(doc, signer);
    const after1 = doc.getPublishedHeads();
    assert.deepEqual(after1, [h1]);
    const meta1 = doc.getFragmentMetadataSince(before1);
    assert.equal(meta1.length, 1);
    assert.equal(meta1[0].head, h1);
    assert.deepEqual(doc.getFragmentMetadataSince(after1), []);

    const bytes1 = doc.bundleFragmentMetadata(meta1);
    target.applyFragments(meta1.map((m, i) => ({ ...m, bytes: bytes1[i] })));
    assert.deepEqual(target.getPublishedHeads(), after1);

    // Second round: only newly published fragments are returned.
    doc.put("/", "k", 2);
    const h2 = doc.commit("c2", 2);
    assert.ok(h2);
    assert.deepEqual(doc.getPublishedHeads(), after1);
    assert.deepEqual(doc.getFragmentMetadataSince(after1), []);

    await publish(doc, signer);
    const after2 = doc.getPublishedHeads();
    assert.deepEqual(after2, [h2]);
    const meta2 = doc.getFragmentMetadataSince(after1);
    assert.ok(meta2.length >= 1);
    assert.ok(meta2.every((m) => m.head !== h1));
    assert.deepEqual(doc.getFragmentMetadataSince(after2), []);

    const bytes2 = doc.bundleFragmentMetadata(meta2);
    target.applyFragments(meta2.map((m, i) => ({ ...m, bytes: bytes2[i] })));
    assert.deepEqual(target.getPublishedHeads(), after2);
    assert.deepEqual(target.materialize("/"), { k: 2 });

    // Rejects invalid heads or levels with RangeError.
    assert.throws(
      () => doc.getFragmentMetadataSince("not-an-array" as unknown as string[]),
      RangeError,
    );
    assert.throws(
      () => doc.getFragmentMetadataSince(["not-a-hash"]),
      RangeError,
    );
    assert.throws(
      () => doc.getFragmentMetadataSince([], -1),
      RangeError,
    );

    // Unattested documents report applied heads as published heads.
    const unsigned = create({ actor: "09" });
    unsigned.put("/", "x", 42);
    const uHead = unsigned.commit();
    assert.ok(uHead);
    assert.deepEqual(unsigned.getPublishedHeads(), [uHead]);
    assert.equal(unsigned.getFragmentMetadataSince([]).length, 1);
    assert.deepEqual(unsigned.getFragmentMetadataSince([uHead]), []);
  });
});
