export type Actor = string;
export type Author = string;
export type ObjID = string;
export type Change = Uint8Array;
export type SyncMessage = Uint8Array;
export type FragmentLevelRange = number | { start?: number; end?: number } | null | undefined;
export type Prop = string | number;
export type Hash = string;
export type Heads = Hash[];
export type WriteFrontier = { [author: Author]: Heads };
export type ViewPoint = { heads: Heads; writeFrontier?: WriteFrontier };
export type MarkValue = string | number | boolean | null | Date | Uint8Array;
export type Value = string | number | boolean | null | Date | Uint8Array | object;
export type MaterializeValue =
  | { [key: string]: MaterializeValue }
  | Array<MaterializeValue>
  | Value;
export type MapObjType = { [key: string]: ObjType | Value };
export type ObjInfo = { id: ObjID; type: ObjTypeName; path?: Prop[] };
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

export type Cursor = string;
export type CursorPosition = number | "start" | "end";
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

export type SyncHave = {
  lastSync: Heads;
  bloom: Uint8Array;
};

export type DecodedSyncMessage = {
  heads: Heads;
  need: Heads;
  have: SyncHave[];
  changes: Change[];
};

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

export type FragmentMeta = {
  head: Hash;
  level: number;
  boundary: Heads;
  checkpoints: Heads;
  members: Heads;
};

export type Commit = {
  head: Hash;
  parents: Heads;
  bytes: Uint8Array;
};

export type Fragment = FragmentMeta & {
  bytes: Uint8Array;
};

// One signature the fixed local author should produce. `message` is the
// exact domain-separated byte string to sign with Ed25519; `hash` is the
// applied change it covers and `author` the key expected to sign it.
export type SigningRequest = {
  hash: Hash;
  message: Uint8Array;
};

// One `{message, signature}` entry for `insertSignatures`.
export type SignatureInput = {
  message: Uint8Array;
  signature: Uint8Array;
};

// How a verified signature was retained.
export type SignatureInsert =
  | "stored"
  | "duplicate"
  | "droppedOverflow";

// Owned result for one batch entry (duplicates included), in input order.
export type SignatureInsertion = {
  hash: Hash;
  message: Uint8Array;
  signature: Uint8Array;
  result: { ok: true; insert: SignatureInsert } | { ok: false; error: string };
};

// `rejected`: nothing was processed and nothing changed (wrong mode or a
// malformed batch; `reason` names the offending index). `completed`: every
// entry has a result and publication settled; this does not mean every
// change is published. `publicationFailed`: entries were processed and local
// publication kept, but applying causally enabled incoming groups hit a
// recoverable conflict described by `error`.
export type SignatureBatchOutcome =
  | { status: "rejected"; reason: string }
  | { status: "completed"; insertions: SignatureInsertion[] }
  | {
      status: "publicationFailed";
      insertions: SignatureInsertion[];
      error: string;
    };

export type ChangeToEncode = Omit<DecodedChange, "hash"> & { hash?: Hash };

export type Op = {
  action: string;
  obj: ObjID;
  key: string;
  value?: string | number | boolean;
  datatype?: string;
  pred: string[];
};

export type PatchValue =
  | string
  | number
  | boolean
  | null
  | Date
  | Uint8Array
  | {}
  | [];
export type Patch =
  | PutPatch
  | DelPatch
  | SpliceTextPatch
  | IncPatch
  | InsertPatch
  | MarkPatch
  | UnmarkPatch
  | ConflictPatch;

export type PutPatch = {
  action: "put";
  path: Prop[];
  value: PatchValue;
  conflict?: boolean;
};

export interface MarkSet {
  [name: string]: MarkValue;
}

export type MarkPatch = {
  action: "mark";
  path: Prop[];
  marks: Mark[];
};

export type MarkRange = {
  expand?: "before" | "after" | "both" | "none";
  start: number;
  end: number;
};

export type UnmarkPatch = {
  action: "unmark";
  path: Prop[];
  name: string;
  start: number;
  end: number;
};

export type IncPatch = {
  action: "inc";
  path: Prop[];
  value: number;
};

export type DelPatch = {
  action: "del";
  path: Prop[];
  length?: number;
};

export type SpliceTextPatch = {
  action: "splice";
  path: Prop[];
  value: string;
  marks?: MarkSet;
};

export type InsertPatch = {
  action: "insert";
  path: Prop[];
  values: PatchValue[];
  marks?: MarkSet;
  conflicts?: boolean[];
};

export type ConflictPatch = {
  action: "conflict";
  path: Prop[];
};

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
};

// if recursive is false do not diff child objects
export type DiffOptions = {
  recursive?: boolean;
};

export type InitOptions = {
  actor?: Actor;
  // Create an attested document. Requires `author`.
  attested?: boolean;
  // The fixed local author of the new document.
  author?: Author;
};

export function create(options?: InitOptions): Automerge;
export function load(data: Uint8Array, options?: LoadOptions): Automerge;

export interface JsSyncState {
  sharedHeads: Heads;
  lastSentHeads: Heads;
  theirHeads: Heads | undefined;
  theirHeed: Heads | undefined;
  theirHave: SyncHave[] | undefined;
  sentHashes: Heads;
  readOnly: boolean;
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

export type UpdateSpansConfig = {
    defaultExpand?: "before" | "after" | "both" | "none";
    perMarkExpand?: {[key: string]: "before" | "after" | "both" | "none" }
}
