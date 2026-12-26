/** The hex-encoded ID of an actor, the identity that creates changes in a document. */
export type Actor = string;
/** The hex-encoded ID of an author, the identity that changes are written as and, in an attested document, signed by. */
export type Author = string;
/** The ID of an object in a document: `"_root"` for the root map, otherwise a string such as `"1@abc123"`. */
export type ObjID = string;
/** A single change in its binary encoding. */
export type Change = Uint8Array;
/** A sync protocol message in its binary encoding, as exchanged between peers. */
export type SyncMessage = Uint8Array;
/**
 * The fragment levels to select. A number selects that one level, `{ start, end }`
 * selects the half-open range `[start, end)` (a missing `start` is 0 and a
 * missing `end` is unbounded), and `null` or `undefined` selects every level.
 */
export type FragmentLevelRange = number | { start?: number; end?: number } | null | undefined;
/** A property in an object: a key in a map, or an index in a list or text. */
export type Prop = string | number;
/** The hex-encoded hash of a change, which identifies the change. */
export type Hash = string;
/** `"seq@actor"`: the `seq`th change by an actor. This names a change in a document outside audit mode. */
export type ChangeId = string;
/** A set of change hashes, or of change ids outside audit mode, identifying a point in a document's history: the state containing those changes and all of their dependencies. */
export type Heads = (Hash | ChangeId)[];
/**
 * Per-author bounds on what a document shows: for each author, only that
 * author's changes up to and including the given heads are visible, and their
 * later changes are hidden.
 */
export type WriteFrontier = { [author: Author]: Heads };
/**
 * A position from which a document is read: its `heads`, together with the
 * `writeFrontier` that applies there. Without a `writeFrontier` the view point
 * uses the write-frontier of the document it is read from.
 */
export type ViewPoint = { heads: Heads; writeFrontier?: WriteFrontier };
/** The value a mark can carry on a range of text. */
export type MarkValue = string | number | boolean | null | Date | Uint8Array;
/** A value that can be stored in a document. An `object` stands for a nested map or list. */
export type Value = string | number | boolean | null | Date | Uint8Array | object;
/** A document value as plain JavaScript data, with nested objects materialized as objects and arrays. */
export type MaterializeValue =
  | { [key: string]: MaterializeValue }
  | Array<MaterializeValue>
  | Value;
export type MapObjType = { [key: string]: ObjType | Value };
export type ObjInfo = { id: ObjID; type: ObjTypeName; path?: Prop[] };
/**
 * A segment of a text object: either a run of text with the marks that apply
 * to it, or a block marker together with the block's properties.
 */
export type Span =
  | { type: "text"; value: string; marks?: MarkSet }
  | { type: "block"; value: { [key: string]: MaterializeValue } };
export type ListObjType = Array<ObjType | Value>;
export type ObjType = string | ListObjType | MapObjType;
export type FullValue =
  | ["str", string]
  | ["int", number]
  | ["uint", number]
  | ["f64", number]
  | ["boolean", boolean]
  | ["timestamp", Date]
  | ["counter", number]
  | ["bytes", Uint8Array]
  | ["null", null]
  | ["map", ObjID]
  | ["list", ObjID]
  | ["text", ObjID]
  | ["table", ObjID];

/** A stable reference to a position in a text or list, which keeps tracking that position as the sequence is edited. */
export type Cursor = string;
/** Where to place a cursor: an index into the sequence, or `"start"` or `"end"` to always resolve to the start or end. */
export type CursorPosition = number | "start" | "end";
/**
 * Where a cursor resolves to once the item it points at is deleted: `"before"`
 * moves it towards the start, `"after"` (the default) towards the end.
 */
export type MoveCursor = "before" | "after";

export type FullValueWithId =
  | ["str", string, ObjID]
  | ["int", number, ObjID]
  | ["uint", number, ObjID]
  | ["f64", number, ObjID]
  | ["boolean", boolean, ObjID]
  | ["timestamp", Date, ObjID]
  | ["counter", number, ObjID]
  | ["bytes", Uint8Array, ObjID]
  | ["null", null, ObjID]
  | ["map", ObjID]
  | ["list", ObjID]
  | ["text", ObjID]
  | ["table", ObjID];

export enum ObjTypeName {
  list = "list",
  map = "map",
  table = "table",
  text = "text",
}

export type Datatype =
  | "boolean"
  | "str"
  | "int"
  | "uint"
  | "f64"
  | "null"
  | "timestamp"
  | "counter"
  | "bytes"
  | "map"
  | "text"
  | "list";

/** A summary of the changes a peer has: the heads at its last sync with us, and a Bloom filter of the changes it has added since. */
export type SyncHave = {
  lastSync: Heads;
  bloom: Uint8Array;
};

/**
 * A sync message decoded into its parts: the sender's `heads`, the change
 * hashes it `need`s, `have`s as the summaries of what it already has, and the
 * encoded `changes` it is sending.
 */
export type DecodedSyncMessage = {
  heads: Heads;
  need: Heads;
  have: SyncHave[];
  changes: Change[];
};

/** A change decoded into its metadata and the operations it contains. */
export type DecodedChange = {
  actor: Actor;
  author: Author | null;
  seq: number;
  startOp: number;
  time: number;
  message: string | null;
  deps: Heads;
  hash: Hash;
  ops: Op[];
};

/** The metadata of a change, without its operations. */
export type ChangeMetadata = {
  actor: Actor;
  author: Author | null;
  seq: number;
  startOp: number;
  maxOp: number;
  time: number;
  message: string | null;
  deps: Heads;
  hash: Hash;
  extraBytes: string | null;
};

/**
 * EXPERIMENTAL: Describes a fragment, a group of changes that together form a
 * contiguous part of a document's history.
 *
 * `head` is the newest change of the fragment and `level` the level of its
 * hash (0 for a loose change). `boundary` lists the ancestors where the
 * fragment stops, `checkpoints` the members of a non-zero level below the
 * fragment's level, and `members` every change it contains.
 *
 * Only `members` are named by change id if it comes from a document outside
 * audit mode.
 */
export type FragmentMeta = {
  head: Hash;
  level: number;
  boundary: Heads;
  checkpoints: Heads;
  members: Heads;
};

/**
 * EXPERIMENTAL: A single encoded change (`bytes`) with its hash (`head`) and
 * dependencies (`parents`), in the shape used to add commits to a document.
 * The bytes must match the given hash and parents.
 */
export type Commit = {
  head: Hash;
  parents: Heads;
  bytes: Uint8Array;
};

/** EXPERIMENTAL: A fragment's description together with its encoded `bytes`, in the shape used to add fragments to a document. */
export type Fragment = FragmentMeta & {
  bytes: Uint8Array;
};

/**
 * One signature the document's local author should produce. `message` is the
 * exact byte string to sign with Ed25519 and `hash` is the change it covers.
 */
export type SigningRequest = {
  hash: Hash;
  message: Uint8Array;
};

/** A signed message to attach to a document: the signing request's `message` and its Ed25519 `signature`. */
export type SignatureInput = {
  message: Uint8Array;
  signature: Uint8Array;
};

/**
 * What happened to a verified signature: `"stored"` if it was kept,
 * `"duplicate"` if it was already kept, or `"droppedOverflow"` if the change
 * already had as many signatures as are kept, leaving the existing ones
 * unchanged.
 */
export type SignatureInsert =
  | "stored"
  | "duplicate"
  | "droppedOverflow";

/**
 * The result for one entry of a signature batch: the change it covers, the
 * message and signature given, and either how the signature was kept or why
 * it was refused.
 */
export type SignatureInsertion = {
  hash: Hash;
  message: Uint8Array;
  signature: Uint8Array;
  result: { ok: true; insert: SignatureInsert } | { ok: false; error: string };
};

/**
 * The outcome of inserting a batch of signatures.
 *
 * - `rejected`: nothing was processed and nothing changed, because the
 *   document is not attested or the batch is malformed. `reason`
 *   says why, naming the offending index.
 *
 * - `completed`: every entry has a result in `insertions`, in input order,
 *   and publication has settled. This does not mean every change is
 *   published.
 *
 * - `publicationFailed`: every entry was processed and local publication
 *   kept, but applying incoming changes that became applicable hit a
 *   recoverable conflict, described by `error`.
 */
export type SignatureBatchOutcome =
  | { status: "rejected"; reason: string }
  | { status: "completed"; insertions: SignatureInsertion[] }
  | {
      status: "publicationFailed";
      insertions: SignatureInsertion[];
      error: string;
    };

/** A decoded change to encode into binary. Its `hash` is optional because encoding computes it. */
export type ChangeToEncode = Omit<DecodedChange, "hash"> & { hash?: Hash };

/** A single operation within a decoded change. */
export type Op = {
  action: string;
  obj: ObjID;
  key: string;
  value?: string | number | boolean;
  datatype?: string;
  pred: string[];
};

/** The value carried by a patch. `{}` and `[]` stand for a newly created, empty map or list. */
export type PatchValue =
  | string
  | number
  | boolean
  | null
  | Date
  | Uint8Array
  | {}
  | [];
/**
 * A description of one change to a document, located by its `path` from the
 * root. Its `action` tells which kind it is:
 *
 * - `put`: a value was set at a map key or list index.
 *
 * - `del`: a map key was removed, or list items were deleted.
 *
 * - `splice`: text was inserted into a text object.
 *
 * - `inc`: a counter was incremented.
 *
 * - `insert`: values were inserted into a list.
 *
 * - `mark`: marks were added to a text object.
 *
 * - `unmark`: a mark was removed from a range of text.
 *
 * - `conflict`: a property gained a conflict.
 */
export type Patch =
  | PutPatch
  | DelPatch
  | SpliceTextPatch
  | IncPatch
  | InsertPatch
  | MarkPatch
  | UnmarkPatch
  | ConflictPatch;

/** A patch setting `value` at `path`. `conflict` is set when the property has conflicting values. */
export type PutPatch = {
  action: "put";
  path: Prop[];
  value: PatchValue;
  conflict?: boolean;
};

/** The marks that apply at a position in text, by mark name. */
export interface MarkSet {
  /** The value of the mark with this name. */
  [name: string]: MarkValue;
}

/** A patch adding `marks` to the text object at `path`. */
export type MarkPatch = {
  action: "mark";
  path: Prop[];
  marks: Mark[];
};

/**
 * The range of text to mark, from `start` to `end`. `expand` says whether text
 * inserted at the start or end of the range takes on the mark too.
 */
export type MarkRange = {
  expand?: "before" | "after" | "both" | "none";
  start: number;
  end: number;
};

/** A patch removing the mark `name` from `start` to `end` in the text object at `path`. */
export type UnmarkPatch = {
  action: "unmark";
  path: Prop[];
  name: string;
  start: number;
  end: number;
};

/** A patch incrementing the counter at `path` by `value`, which may be negative. */
export type IncPatch = {
  action: "inc";
  path: Prop[];
  value: number;
};

/** A patch deleting the map key at `path`, or `length` list items (1 if absent) starting at the index at `path`. */
export type DelPatch = {
  action: "del";
  path: Prop[];
  length?: number;
};

/** A patch inserting the text `value` at the index at `path`, with the `marks` that apply to it. */
export type SpliceTextPatch = {
  action: "splice";
  path: Prop[];
  value: string;
  marks?: MarkSet;
};

/**
 * A patch inserting `values` into a list starting at the index at `path`.
 * `conflicts`, if present, flags each inserted value that has conflicts.
 */
export type InsertPatch = {
  action: "insert";
  path: Prop[];
  values: PatchValue[];
  marks?: MarkSet;
  conflicts?: boolean[];
};

/** A patch signalling that the property at `path` now has conflicting values. */
export type ConflictPatch = {
  action: "conflict";
  path: Prop[];
};

/** A mark: a named value applied to the range from `start` to `end` of a text object. */
export type Mark = {
  name: string;
  value: MarkValue;
  start: number;
  end: number;
};

// Some definitions can't be typed using the wasm_bindgen annotations
// (specifically optional function parameters) so we do that work here
// and merge this definition with the `class Automerge` definition
// which follows
interface Automerge {

    fork(actor?: string, at?: Heads | ViewPoint): Automerge;
    // Full fork writing as `author` (null removes the author in unattested
    // documents). In an attested document a different author is permitted
    // only once every local draft is published.
    forkWithAuthor(author: string | null, actor?: string): Automerge;

    put(obj: ObjID, prop: Prop, value: Value, datatype?: Datatype): void;
    get(obj: ObjID, prop: Prop, at?: Heads | ViewPoint): Value | undefined;
    getWithType(obj: ObjID, prop: Prop, at?: Heads | ViewPoint): FullValue | null;
    getAll(obj: ObjID, arg: Prop, at?: Heads | ViewPoint): FullValueWithId[];

    keys(obj: ObjID, at?: Heads | ViewPoint): string[];
    text(obj: ObjID, at?: Heads | ViewPoint): string;
    spans(obj: ObjID, at?: Heads | ViewPoint): Span[];
    marks(obj: ObjID, at?: Heads | ViewPoint): Mark[];
    marksAt(obj: ObjID, index: number, at?: Heads | ViewPoint): MarkSet;
    length(obj: ObjID, at?: Heads | ViewPoint): number;

    objInfo(obj: ObjID, heads?: Heads): ObjInfo;

    materialize(obj?: ObjID, at?: Heads | ViewPoint, metadata?: unknown): MaterializeValue;

    push(obj: ObjID, value: Value, datatype?: Datatype): void;

    insert(obj: ObjID, index: number, value: Value, datatype?: Datatype): void;

    splice(
      obj: ObjID,
      start: number,
      delete_count: number,
      text?: string | Array<Value>,
    ): void;

    mark(
      obj: ObjID,
      range: MarkRange,
      name: string,
      value: Value,
      datatype?: Datatype,
    ): void;

    getCursor(
      obj: ObjID,
      position: CursorPosition,
      at?: Heads | ViewPoint,
      move?: MoveCursor,
    ): Cursor;

    applyPatches<Doc>(obj: Doc, meta?: unknown): Doc;

    applyAndReturnPatches<Doc>(
      obj: Doc,
      meta?: unknown,
    ): { value: Doc; patches: Patch[] };

    getFragmentMetadata(levels?: FragmentLevelRange): FragmentMeta[];
    getFragmentMetadataSince(heads: Heads, levels?: FragmentLevelRange): FragmentMeta[];
    getFragmentMeta(head: Hash): FragmentMeta | null;
    bundleFragmentMetadata(fragments: FragmentMeta[]): Uint8Array[];
    addCommits(commits: Commit[]): void;
    addFragments(fragments: Fragment[]): void;

    // Owned snapshot of the signatures the fixed author should produce next.
    // Commits any pending transaction first (after the attestation check).
    signingRequests(): SigningRequest[];
    // Verify and attach signatures, then complete publication once. The whole
    // batch is parsed before anything is committed or mutated.
    insertSignatures(inputs: SignatureInput[]): SignatureBatchOutcome;
    // Whether any applied history is still unpublished (always false when
    // unattested). Read-only: never commits a pending transaction.
    hasUnpublishedChanges(): boolean;
    // Frontier heads of the published history (same as `getHeads` when
    // unattested). Commits any pending transaction first.
    getPublishedHeads(): Heads;

    getBlock(obj: ObjID, index: number, at?: Heads | ViewPoint): { [key: string]: MaterializeValue } | null;

    getMissingDeps(heads?: Heads): Heads;

    getCursorPosition(obj: ObjID, cursor: Cursor, at?: Heads | ViewPoint): number;

    diffPath(path: Prop[] | string, before: Heads | ViewPoint, after: Heads | ViewPoint, options?: DiffOptions): Patch[];
}


export type LoadOptions = {
  actor?: Actor;
  unchecked?: boolean;
  allowMissingDeps?: boolean;
  /** @deprecated Migrate legacy scalar strings explicitly in application code. */
  convertImmutableStringsToText?: boolean;
  // Load as an attested document. Requires `author`.
  attested?: boolean;
  // The fixed local author of the loaded document.
  author?: Author;
  // Whether the document keeps every change hash and names its history by
  // them. Defaults to `true`. If `false`, `data` must come from a trusted
  // source: its hashes are not all checked.
  auditMode?: boolean;
};

/** Options for a diff. Set `recursive` to `false` to leave out changes to child objects. It defaults to `true`. */
export type DiffOptions = {
  recursive?: boolean;
};

export type InitOptions = {
  actor?: Actor;
  // Create an attested document. Requires `author`.
  attested?: boolean;
  // The fixed local author of the new document.
  author?: Author;
  // Whether the document keeps every change hash and names its history by
  // them. Defaults to `true`.
  auditMode?: boolean;
};

export function create(options?: InitOptions): Automerge;
export function load(data: Uint8Array, options?: LoadOptions): Automerge;

/** The state of sync with a peer as plain data, for inspecting or rebuilding a sync state. */
export interface JsSyncState {
  /** The heads that both we and the peer are known to have. */
  sharedHeads: Heads;
  /** The heads we last sent to the peer. */
  lastSentHeads: Heads;
  /** The heads the peer last told us it has, or `null` before it has told us. */
  theirHeads: Heads | null;
  /** The change hashes the peer last asked us for, or `null` before it has asked. */
  theirNeed: Heads | null;
  /** The summaries of the changes the peer last told us it has, or `null` before it has told us. */
  theirHave: SyncHave[] | null;
  /** The hashes of the changes we have sent to the peer in this session, as an object keyed by hash. */
  sentHashes: { [hash: Hash]: true };
  /** Whether changes we sent are still unacknowledged, so the next sync message is held back. */
  inFlight: boolean;
  /** Whether we have sent the peer at least one sync message, so it knows our heads. */
  haveResponded: boolean;
  /** The sync protocol capabilities the peer has advertised, if any. */
  theirCapabilities?: Array<"message-v1" | "message-v2" | "sync-reset">;
  /** Whether we do not apply changes received from the peer, while still sending it ours. */
  readOnly: boolean;
  /** Whether the peer said it is read-only, so does not apply changes we send it. */
  peerReadOnly: boolean;
}

export interface DecodedBundle {
  changes: DecodedChange[];
  deps: Heads;
}

export interface API {
  create(options?: InitOptions): Automerge;
  load(data: Uint8Array, options?: LoadOptions): Automerge;
  encodeChange(change: ChangeToEncode): Change;
  decodeChange(change: Change): DecodedChange;
  initSyncState(): SyncState;
  encodeSyncMessage(message: DecodedSyncMessage): SyncMessage;
  decodeSyncMessage(msg: SyncMessage): DecodedSyncMessage;
  encodeSyncState(state: SyncState): Uint8Array;
  decodeSyncState(data: Uint8Array): SyncState;
  exportSyncState(state: SyncState): JsSyncState;
  importSyncState(state: JsSyncState): SyncState;
  readBundle(data: Uint8Array): DecodedBundle;
  wasmReleaseInfo(): WasmReleaseInfo;
}

export interface Stats {
  numChanges: number;
  numOps: number;
  numActors: number;
}

export interface WasmReleaseInfo {
  gitHead: string;
  cargoPackageName: string;
  cargoPackageVersion: string;
  rustcVersion: string;
}

/**
 * How marks created when updating spans expand: `defaultExpand` for every mark
 * (default `"after"`), or `perMarkExpand` for marks by name.
 */
export type UpdateSpansConfig = {
    defaultExpand?: "before" | "after" | "both" | "none";
    perMarkExpand?: {[key: string]: "before" | "after" | "both" | "none" }
}
