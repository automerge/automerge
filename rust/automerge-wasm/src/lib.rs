#![doc(
    html_logo_url = "https://raw.githubusercontent.com/automerge/automerge/main/img/brandmark.svg",
    html_favicon_url = "https:///raw.githubusercontent.com/automerge/automerge/main/img/favicon.ico"
)]
#![warn(
    missing_debug_implementations,
    // missing_docs, // TODO: add documentation!
    rust_2021_compatibility,
    rust_2018_idioms,
    unreachable_pub,
    bad_style,
    dead_code,
    improper_ctypes,
    non_shorthand_field_patterns,
    no_mangle_generic_items,
    overflowing_literals,
    path_statements,
    patterns_in_fns_without_body,
    unconditional_recursion,
    unused,
    unused_allocation,
    unused_comparisons,
    unused_parens,
    while_true
)]
use am::marks::Mark;
use am::transaction::CommitOptions;
use am::transaction::Transactable;
use am::Author;
use am::CursorPosition;
use am::OnPartialLoad;
use am::ScalarValue;
use am::StringMigration;
use am::VerificationMode;
use automerge as am;
use automerge::TextEncoding;
use automerge::{sync::SyncDoc, AutoCommit, Change, Prop, ReadDoc, Value, ROOT};
use interop::import_scalar;
use js_sys::Reflect;
use js_sys::{Array, Function, Object, Uint8Array};
use serde::ser::Serialize;
use std::borrow::Cow;
use std::collections::HashMap;
use std::convert::TryInto;
use std::ops::{Bound, RangeBounds};
use wasm_bindgen::prelude::*;
use wasm_bindgen::JsCast;

mod attestation;
mod export_cache;
mod interop;
mod sync;
mod value;

use interop::{
    alloc, get_heads, get_view_point, import_obj, js_get, js_set, to_js_err, to_prop, AR, JS,
};
use sync::SyncState;
use value::Datatype;

use crate::interop::SubValIter;

#[wasm_bindgen(typescript_custom_section)]
const TS: &'static str = r#"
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
export type ScalarValue = string | number | boolean | null | Date | Uint8Array;
export type Value = ScalarValue | object;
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

type PartialBy<T, K extends keyof T> = Omit<T, K> & Partial<Pick<T, K>>;
export type ChangeToEncode = PartialBy<DecodedChange, "hash">;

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
  [name: string]: ScalarValue;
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
  value: ScalarValue;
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
"#;

#[allow(unused_macros)]
macro_rules! log {
    ( $( $t:tt )* ) => {
          web_sys::console::log_1(&format!( $( $t )* ).into());
    };
}

#[wasm_bindgen]
#[derive(Debug)]
pub struct Automerge {
    doc: AutoCommit,
    freeze: bool,
    external_types: HashMap<Datatype, interop::ExternalTypeConstructor>,
}

#[wasm_bindgen]
impl Automerge {
    pub fn new(actor: Option<String>) -> Result<Automerge, error::Create> {
        Self::new_with_author(actor, DocumentAuthor::Unattested(None))
    }

    /// Create a document with the given fixed author and attestation.
    #[allow(deprecated)]
    fn new_with_author(
        actor: Option<String>,
        author: DocumentAuthor,
    ) -> Result<Automerge, error::Create> {
        let config = am::Config::default().text_encoding(TextEncoding::Utf16CodeUnit);
        let config = match author {
            DocumentAuthor::Attested(author) => config.attested(author)?,
            DocumentAuthor::Unattested(author) => config.author(author),
        };
        let mut doc = AutoCommit::from_config(config);
        if let Some(a) = actor {
            let a =
                automerge::ActorId::from(hex::decode(a).map_err(error::BadActorId::from)?.to_vec());
            doc.set_actor(a)?;
        }
        Ok(Automerge {
            doc,
            freeze: false,
            external_types: HashMap::default(),
        })
    }

    /// Initialize the root object of an empty document from a JS object.
    /// This is much faster than setting keys one at a time for large initial states.
    #[wasm_bindgen(js_name = initRootFromHydrate)]
    pub fn init_root_from_hydrate(
        self: &mut Automerge,
        value: JsValue,
    ) -> Result<(), error::InitFromHydrate> {
        let hydrate_value = interop::js_val_to_hydrate(self, value)?;
        let map = match hydrate_value {
            am::hydrate::Value::Map(m) => m,
            _ => return Err(error::InitFromHydrate::NotAMap),
        };
        self.doc.init_root_from_hydrate(&map)?;
        Ok(())
    }

    /// Return a copy of this document with its data anonymized while retaining its history and
    /// structural shape.
    pub fn anonymize(&mut self) -> Result<Automerge, error::Anonymize> {
        Ok(Automerge {
            doc: self.doc.anonymize()?,
            freeze: self.freeze,
            external_types: self.external_types.clone(),
        })
    }

    #[allow(clippy::should_implement_trait)]
    #[allow(deprecated)]
    pub fn clone(&mut self, actor: Option<String>) -> Result<Automerge, error::Fork> {
        // Parse and check the actor before cloning: in an attested document an actor
        // bound to another author is rejected without touching the source.
        let actor = actor
            .map(|s| hex::decode(s).map(automerge::ActorId::from))
            .transpose()
            .map_err(error::BadActorId::from)?;
        let mut automerge = Automerge {
            doc: self.doc.clone(),
            freeze: self.freeze,
            external_types: self.external_types.clone(),
        };
        if let Some(actor) = actor {
            automerge.doc.set_actor(actor)?;
        }
        Ok(automerge)
    }

    // We skip typescript here because the function is defined in the `interface Automerge`
    // definition at the top of this file
    #[wasm_bindgen(skip_typescript)]
    #[allow(deprecated)]
    pub fn fork(&mut self, actor: Option<String>, at: JsValue) -> Result<Automerge, error::Fork> {
        let actor = actor
            .map(|s| hex::decode(s).map(automerge::ActorId::from))
            .transpose()
            .map_err(error::BadActorId::from)?;
        let doc = if let Some(at) = get_view_point(at)? {
            // Historical forking retains its existing unattested-only contract.
            if let Some(actor) = &actor {
                self.doc.check_actor_binding(actor)?;
            }
            let mut doc = self.doc.fork_at(at)?;
            if let Some(actor) = actor {
                doc.set_actor(actor)?;
            }
            doc
        } else {
            let mut options = am::ForkOptions::default();
            if let Some(actor) = actor {
                options = options.actor(actor);
            }
            self.doc.fork_with_options(options)?
        };
        Ok(Automerge {
            doc,
            freeze: self.freeze,
            external_types: self.external_types.clone(),
        })
    }

    // Typed in the `interface Automerge` custom section above.
    #[wasm_bindgen(js_name = forkWithAuthor, skip_typescript)]
    pub fn fork_with_author(
        &mut self,
        author: Option<String>,
        actor: Option<String>,
    ) -> Result<Automerge, error::Fork> {
        // Parse both inputs before forking: the native fork commits the
        // source's pending transaction, so a malformed actor must fail first.
        let author = author
            .map(Author::try_from)
            .transpose()
            .map_err(error::BadAuthor::from)?;
        let actor = actor
            .map(|s| hex::decode(s).map(automerge::ActorId::from))
            .transpose()
            .map_err(error::BadActorId::from)?;
        let mut options = am::ForkOptions::default().author(author);
        if let Some(actor) = actor {
            options = options.actor(actor);
        }
        Ok(Automerge {
            doc: self.doc.fork_with_options(options)?,
            freeze: self.freeze,
            external_types: self.external_types.clone(),
        })
    }

    #[wasm_bindgen(js_name = pendingOps, unchecked_return_type="number")]
    pub fn pending_ops(&self) -> JsValue {
        (self.doc.pending_ops() as u32).into()
    }

    #[wasm_bindgen(unchecked_return_type = "Hash | null")]
    pub fn commit(&mut self, message: Option<String>, time: Option<f64>) -> JsValue {
        let mut commit_opts = CommitOptions::default();
        if let Some(message) = message {
            commit_opts.set_message(message);
        }
        if let Some(time) = time {
            commit_opts.set_time(time as i64);
        }
        let hash = self.doc.commit_with(commit_opts);
        match hash {
            Some(h) => JsValue::from_str(&hex::encode(h.0)),
            None => JsValue::NULL,
        }
    }

    #[wasm_bindgen(unchecked_return_type = "Heads")]
    pub fn merge(&mut self, other: &mut Automerge) -> Result<Array, error::Merge> {
        let heads = self.doc.merge(&mut other.doc)?;
        let heads: Array = heads
            .iter()
            .map(|h| JsValue::from_str(&hex::encode(h.0)))
            .collect();
        Ok(heads)
    }

    pub fn rollback(&mut self) -> f64 {
        self.doc.rollback() as f64
    }

    // skip_typescript as the optional view point parameter can't be typed
    #[wasm_bindgen(skip_typescript)]
    pub fn keys(&self, obj: JsValue, at: JsValue) -> Result<Array, error::Get> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        let result = if let Some(at) = at {
            self.doc
                .keys_at(&obj, at)
                .map(|s| JsValue::from_str(&s))
                .collect()
        } else {
            self.doc.keys(&obj).map(|s| JsValue::from_str(&s)).collect()
        };
        Ok(result)
    }

    // skip_typescript as the optional view point parameter can't be typed
    #[wasm_bindgen(skip_typescript)]
    pub fn text(&self, obj: JsValue, at: JsValue) -> Result<String, error::Get> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        Ok(self.text_at(&obj, at)?)
    }

    // skip_typescript as the optional view point parameter can't be typed
    #[wasm_bindgen(skip_typescript)]
    pub fn spans(&self, obj: JsValue, at: JsValue) -> Result<Array, error::GetSpans> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        let spans = if let Some(at) = at {
            self.doc.spans_at(&obj, at)?
        } else {
            self.doc.spans(&obj)?
        };
        let cache = interop::ExportCache::new(self)?;
        Ok(interop::export_spans(self, cache, spans)?)
    }

    // skip_typescript as the text argument is optional which can only be typed
    // in the typescript custom section
    #[wasm_bindgen(skip_typescript)]
    pub fn splice(
        &mut self,
        obj: JsValue,
        start: f64,
        delete_count: f64,
        text: JsValue,
    ) -> Result<(), error::Splice> {
        let (obj, obj_type) = self.import(obj)?;
        let start = start as usize;
        let delete_count = delete_count as isize;
        let vals = if let Some(t) = text.as_string() {
            if obj_type == am::ObjType::Text {
                self.doc.splice_text(&obj, start, delete_count, &t)?;
                return Ok(());
            } else {
                t.chars()
                    .map(|c| ScalarValue::Str(c.to_string().into()))
                    .collect::<Vec<_>>()
            }
        } else {
            let mut vals = vec![];
            if let Ok(array) = text.dyn_into::<Array>() {
                for i in array.iter() {
                    let value = import_scalar(&i, None)?;
                    vals.push(value);
                }
            }
            vals
        };
        if !vals.is_empty() {
            self.doc.splice(&obj, start, delete_count, vals)?;
        } else {
            // no vals given but we still need to call the text vs splice
            // bc utf16
            match obj_type {
                am::ObjType::List => {
                    self.doc.splice(&obj, start, delete_count, vals)?;
                }
                am::ObjType::Text => {
                    self.doc.splice_text(&obj, start, delete_count, "")?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    #[wasm_bindgen(js_name = updateText)]
    pub fn update_text(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        #[wasm_bindgen(unchecked_param_type = "string")] new_text: JsValue,
    ) -> Result<(), error::UpdateText> {
        let (obj, obj_type) = self.import(obj)?;
        if !matches!(obj_type, am::ObjType::Text) {
            return Err(error::UpdateText::ObjectNotText);
        }
        if let Some(t) = new_text.as_string() {
            self.doc.update_text(&obj, t)?;
            Ok(())
        } else {
            Err(error::UpdateText::ValueNotString)
        }
    }

    #[wasm_bindgen(js_name = updateSpans)]
    pub fn update_spans(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Span[]")] args: JsValue,
        #[wasm_bindgen(unchecked_param_type = "UpdateSpansConfig | undefined | null")]
        config: JsValue,
    ) -> Result<(), error::UpdateSpans> {
        let (obj, obj_type) = self.import(obj)?;
        if !matches!(obj_type, am::ObjType::Text) {
            return Err(error::UpdateSpans::ObjectNotText);
        }
        let args = interop::import_update_spans_args(self, JS(args))?;
        let config = interop::import_update_spans_config(config)?;
        self.doc.update_spans(&obj, config, args.0)?;
        Ok(())
    }

    // skip_typescript as the datatype argument is optional which can only be
    // typed in the typescript custom section
    #[wasm_bindgen(skip_typescript)]
    pub fn push(
        &mut self,
        obj: JsValue,
        value: JsValue,
        datatype: JsValue,
    ) -> Result<(), error::Insert> {
        let (obj, _) = self.import(obj)?;
        let datatype = JS(datatype).try_into()?;
        let value = import_scalar(&value, datatype)?;
        let index = self.doc.length(&obj);
        self.doc.insert(&obj, index, value)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = pushObject, unchecked_return_type="ObjID")]
    pub fn push_object(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        #[wasm_bindgen(unchecked_param_type = "ObjType")] value: JsValue,
    ) -> Result<String, error::InsertObject> {
        let (obj, _) = self.import(obj)?;
        let imported_obj = import_obj(&value, None)?;
        let index = self.doc.length(&obj);
        let opid = self
            .doc
            .insert_object(&obj, index, imported_obj.objtype())?;
        if let Some(s) = imported_obj.text() {
            self.doc.splice_text(&opid, 0, 0, s)?;
        } else {
            self.subset::<error::InsertObject, _>(&opid, imported_obj.subvals())?;
        }
        Ok(opid.to_string())
    }

    // skip_typescript as the datatype argument is optional which can only be
    // typed in the typescript custom section
    #[wasm_bindgen(skip_typescript)]
    pub fn insert(
        &mut self,
        obj: JsValue,
        index: f64,
        value: JsValue,
        datatype: JsValue,
    ) -> Result<(), error::Insert> {
        let (obj, _) = self.import(obj)?;
        let datatype = JS(datatype).try_into()?;
        let value = import_scalar(&value, datatype)?;
        self.doc.insert(&obj, index as usize, value)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = splitBlock)]
    pub fn split_block(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        index: f64,
        #[wasm_bindgen(unchecked_param_type = "{[key: string]: MaterializeValue}")] block: JsValue,
    ) -> Result<(), error::SplitBlock> {
        let (obj, _) = self.import(obj)?;
        let block_id = self.doc.split_block(&obj, index as usize)?;
        let hydrate = match interop::js_val_to_hydrate(self, block) {
            Ok(val @ am::hydrate::Value::Map(_)) => val,
            _ => return Err(error::SplitBlock::InvalidArgs),
        };

        self.doc.update_object(&block_id, &hydrate)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = joinBlock)]
    pub fn join_block(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        index: usize,
    ) -> Result<(), error::Block> {
        let (text, _) = self.import(obj)?;
        self.doc.join_block(&text, index)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = updateBlock)]
    pub fn update_block(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        index: usize,
        #[wasm_bindgen(unchecked_param_type = "{[key: string]: MaterializeValue}")] block: JsValue,
    ) -> Result<(), error::UpdateBlock> {
        let (text, _) = self.import(obj)?;
        let new_block = self.doc.replace_block(&text, index)?;
        let new_value = interop::js_val_to_hydrate(self, block)?;
        if !matches!(new_value, am::hydrate::Value::Map(_)) {
            return Err(error::UpdateBlock::InvalidArgs);
        }
        self.doc.update_object(&new_block, &new_value)?;
        Ok(())
    }

    // skip_typescript as the optional view point parameter can't be typed here
    #[wasm_bindgen(js_name = getBlock, skip_typescript)]
    pub fn get_block(
        &mut self,
        text: JsValue,
        index: usize,
        at: JsValue,
    ) -> Result<JsValue, error::GetBlock> {
        let at = get_view_point(at)?;
        let (text, _) = self.import_at(text, at.as_ref())?;
        let block = match &at {
            Some(at) => self.doc.get_at(&text, index, at)?,
            None => self.doc.get(&text, index)?,
        };
        let Some((Value::Object(am::ObjType::Map), id)) = block else {
            return Ok(JsValue::null());
        };

        let hydrated = self.doc.hydrate(&id, at)?;

        Ok(interop::export_hydrate(
            self,
            &interop::ExportCache::new(self).unwrap(),
            hydrated,
        ))
    }

    #[wasm_bindgen(js_name = insertObject, unchecked_return_type="ObjID")]
    pub fn insert_object(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        index: f64,
        #[wasm_bindgen(unchecked_param_type = "ObjType")] value: JsValue,
    ) -> Result<String, error::InsertObject> {
        let (obj, _) = self.import(obj)?;
        let imported_obj = import_obj(&value, None)?;
        let opid = self
            .doc
            .insert_object(&obj, index as usize, imported_obj.objtype())?;
        if let Some(s) = imported_obj.text() {
            self.doc.splice_text(&opid, 0, 0, s)?;
        } else {
            self.subset::<error::InsertObject, _>(&opid, imported_obj.subvals())?;
        }
        Ok(opid.to_string())
    }

    // skip_typescript as the datatype argument is optional which can only be
    // typed in the custom section
    #[wasm_bindgen(skip_typescript)]
    pub fn put(
        &mut self,
        obj: JsValue,
        prop: JsValue,
        value: JsValue,
        datatype: JsValue,
    ) -> Result<(), error::Insert> {
        let (obj, _) = self.import(obj)?;
        let prop = self.import_prop(prop)?;
        let datatype = JS(datatype).try_into()?;
        let value = import_scalar(&value, datatype)?;
        self.doc.put(&obj, prop, value)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = putObject, unchecked_return_type="ObjID")]
    pub fn put_object(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Prop")] prop: JsValue,
        #[wasm_bindgen(unchecked_param_type = "ObjType")] value: JsValue,
    ) -> Result<JsValue, error::InsertObject> {
        let (obj, _) = self.import(obj)?;
        let prop = self.import_prop(prop)?;
        let imported_obj = import_obj(&value, None)?;
        let opid = self.doc.put_object(&obj, prop, imported_obj.objtype())?;
        if let Some(s) = imported_obj.text() {
            self.doc.splice_text(&opid, 0, 0, s)?;
        } else {
            self.subset::<error::InsertObject, _>(&opid, imported_obj.subvals())?;
        }
        Ok(opid.to_string().into())
    }

    /// Put a nested JavaScript value as a new object tree using batch insertion.
    /// This is much faster than putObject for large nested objects.
    /// For map keys this overwrites any existing value. For list indices this
    /// overwrites the element at that index.
    #[wasm_bindgen(js_name = putObjectFromHydrate, unchecked_return_type = "ObjID")]
    pub fn put_object_from_hydrate(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Prop")] prop: JsValue,
        value: JsValue,
    ) -> Result<JsValue, error::BatchCreateObject> {
        let (obj, _) = self.import(obj)?;
        let prop = self.import_prop(prop)?;
        let hydrate_value = interop::js_val_to_hydrate(self, value)?;
        let opid = self
            .doc
            .batch_create_object(&obj, prop, &hydrate_value, false)?;
        Ok(opid.to_string().into())
    }

    /// Insert a nested JavaScript value into a list using batch insertion.
    /// This is much faster than insertObject for large nested objects.
    /// The value is inserted at the given index, shifting subsequent elements.
    #[wasm_bindgen(js_name = insertObjectFromHydrate, unchecked_return_type = "ObjID")]
    pub fn insert_object_from_hydrate(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        index: f64,
        value: JsValue,
    ) -> Result<JsValue, error::BatchCreateObject> {
        let (obj, _) = self.import(obj)?;
        let hydrate_value = interop::js_val_to_hydrate(self, value)?;
        let opid = self.doc.batch_create_object(
            &obj,
            am::Prop::Seq(index as usize),
            &hydrate_value,
            true,
        )?;
        Ok(opid.to_string().into())
    }

    /// Splice values into a list using batch insertion.
    /// This is much faster than individual insert calls for multiple values.
    #[wasm_bindgen(js_name = spliceFromHydrate)]
    pub fn splice_from_hydrate(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        index: f64,
        del: f64,
        values: JsValue,
    ) -> Result<(), error::SpliceHydrate> {
        let (obj, _) = self.import(obj)?;
        let js_array: js_sys::Array = values
            .dyn_into()
            .map_err(|_| error::SpliceHydrate::ValuesNotArray)?;
        let hydrate_values: Vec<am::hydrate::Value> = js_array
            .iter()
            .map(|v| interop::js_val_to_hydrate(self, v))
            .collect::<Result<_, _>>()?;
        self.doc
            .splice(&obj, index as usize, del as i64 as isize, hydrate_values)?;
        Ok(())
    }

    fn subset<'a, E, I>(&mut self, obj: &am::ObjId, vals: I) -> Result<(), E>
    where
        I: IntoIterator<Item = (Cow<'a, am::Prop>, JsValue)>,
        E: From<automerge::AutomergeError>
            + From<interop::error::ImportObj>
            + From<interop::error::InvalidValue>,
    {
        for (p, v) in vals {
            let (value, subvals) = self.import_value(&v, None)?;
            //let opid = self.0.set(id, p, value)?;
            let opid = match (p.as_ref(), value) {
                (Prop::Map(s), Value::Object(objtype)) => {
                    Some(self.doc.put_object(obj, s, objtype)?)
                }
                (Prop::Map(s), Value::Scalar(scalar)) => {
                    self.doc.put(obj, s, scalar.into_owned())?;
                    None
                }
                (Prop::Seq(i), Value::Object(objtype)) => {
                    Some(self.doc.insert_object(obj, *i, objtype)?)
                }
                (Prop::Seq(i), Value::Scalar(scalar)) => {
                    self.doc.insert(obj, *i, scalar.into_owned())?;
                    None
                }
            };
            if let Some(opid) = opid {
                self.subset::<E, _>(&opid, SubValIter::Slice(subvals.as_slice().iter()))?;
            }
        }
        Ok(())
    }

    pub fn increment(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Prop")] prop: JsValue,
        #[wasm_bindgen(unchecked_param_type = "number")] value: JsValue,
    ) -> Result<(), error::Increment> {
        let (obj, _) = self.import(obj)?;
        let prop = self.import_prop(prop)?;
        let value: f64 = value.as_f64().ok_or(error::Increment::ValueNotNumeric)?;
        self.doc.increment(&obj, prop, value as i64)?;
        Ok(())
    }

    // skip_typescript as the optional view point parameter can't be typed here
    #[wasm_bindgen(js_name = get, skip_typescript)]
    pub fn get(&self, obj: JsValue, prop: JsValue, at: JsValue) -> Result<JsValue, error::Get> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        let prop = to_prop(prop);
        if let Ok(prop) = prop {
            let value = if let Some(at) = at {
                self.doc.get_at(&obj, prop, at)?
            } else {
                self.doc.get(&obj, prop)?
            };
            if let Some((value, id)) = value {
                match alloc(&value) {
                    (datatype, js_value) if datatype.is_scalar() => Ok(js_value),
                    _ => Ok(id.to_string().into()),
                }
            } else {
                Ok(JsValue::undefined())
            }
        } else {
            Ok(JsValue::undefined())
        }
    }

    // skip_typescript as the optional view point parameter can't be typed
    #[wasm_bindgen(js_name = getWithType, skip_typescript)]
    pub fn get_with_type(
        &self,
        obj: JsValue,
        prop: JsValue,
        at: JsValue,
    ) -> Result<JsValue, error::Get> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        let prop = to_prop(prop);
        if let Ok(prop) = prop {
            let value = if let Some(at) = at {
                self.doc.get_at(&obj, prop, at)?
            } else {
                self.doc.get(&obj, prop)?
            };
            if let Some(value) = value {
                match &value {
                    (Value::Object(obj_type), obj_id) => {
                        let result = Array::new();
                        result.push(&obj_type.to_string().into());
                        result.push(&obj_id.to_string().into());
                        Ok(result.into())
                    }
                    (Value::Scalar(_), _) => {
                        let result = Array::new();
                        let (datatype, value) = alloc(&value.0);
                        result.push(&datatype.into());
                        result.push(&value);
                        Ok(result.into())
                    }
                }
            } else {
                Ok(JsValue::null())
            }
        } else {
            Ok(JsValue::null())
        }
    }

    // skip_typescript as we can't type the optional heads parameter
    #[wasm_bindgen(js_name = objInfo, skip_typescript)]
    pub fn obj_info(&self, obj: JsValue, heads: JsValue) -> Result<Object, error::Get> {
        let heads = get_heads(heads)?;
        let at = heads.as_ref().map(am::ViewPoint::from);
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        let typ = self.doc.object_type(&obj)?;
        let result = Object::new();
        let parents = if let Some(heads) = heads {
            self.doc.parents_at(&obj, &heads)
        } else {
            self.doc.parents(&obj)
        }?;
        js_set(&result, "id", obj.to_string())?;
        js_set(&result, "type", typ.to_string())?;
        if let Some(path) = parents.visible_path() {
            let path = interop::export_just_path(&path);
            js_set(&result, "path", &path)?;
        }
        Ok(result)
    }

    // skip_typescript as the optional view point parameter can't be typed here
    #[wasm_bindgen(js_name = getAll, skip_typescript)]
    pub fn get_all(&self, obj: JsValue, arg: JsValue, at: JsValue) -> Result<Array, error::Get> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        let result = Array::new();
        let prop = to_prop(arg);
        if let Ok(prop) = prop {
            let values = if let Some(at) = at {
                self.doc.get_all_at(&obj, prop, at)
            } else {
                self.doc.get_all(&obj, prop)
            }?;
            for (value, id) in values {
                let sub = Array::new();
                let (datatype, js_value) = alloc(&value);
                sub.push(&datatype.into());
                if value.is_scalar() {
                    sub.push(&js_value);
                }
                sub.push(&id.to_string().into());
                result.push(&JsValue::from(&sub));
            }
        }
        Ok(result)
    }

    #[wasm_bindgen(js_name = enableFreeze)]
    pub fn enable_freeze(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "boolean")] enable: JsValue,
    ) -> Result<bool, JsValue> {
        let enable = enable
            .as_bool()
            .ok_or_else(|| to_js_err("must pass a bool to enableFreeze"))?;
        let old_freeze = self.freeze;
        self.freeze = enable;
        Ok(old_freeze)
    }

    #[wasm_bindgen(js_name=registerDatatype)]
    pub fn register_datatype(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "string")] datatype: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Function", js_name = "construct")]
        export_function: JsValue,
        #[wasm_bindgen(
            unchecked_param_type = "(arg: any) => any | undefined",
            js_name = "deconstruct"
        )]
        import_function: JsValue,
    ) -> Result<(), value::InvalidDatatype> {
        let datatype = Datatype::try_from(datatype)?;
        let Ok(export_function) = export_function.dyn_into::<Function>() else {
            self.external_types.remove(&datatype);
            return Ok(());
        };
        let Ok(import_function) = import_function.dyn_into::<Function>() else {
            self.external_types.remove(&datatype);
            return Ok(());
        };
        self.external_types.insert(
            datatype,
            interop::ExternalTypeConstructor::new(export_function, import_function),
        );
        Ok(())
    }

    // skip_typescript as the function can only by typed in the custom section
    #[wasm_bindgen(js_name = applyPatches, skip_typescript)]
    pub fn apply_patches(&mut self, object: JsValue, meta: JsValue) -> Result<JsValue, JsValue> {
        let (value, _patches) = self.apply_patches_impl(object, meta)?;
        Ok(value)
    }

    // skip_typescript as the function can only by typed in the custom section
    #[wasm_bindgen(js_name = applyAndReturnPatches, skip_typescript)]
    pub fn apply_and_return_patches(
        &mut self,
        object: JsValue,
        meta: JsValue,
    ) -> Result<JsValue, JsValue> {
        let (value, patches) = self.apply_patches_impl(object, meta)?;

        let patches = interop::export_patches(&self.external_types, patches)?;

        let result = Object::new();
        js_set(&result, "value", value)?;
        js_set(&result, "patches", patches)?;
        Ok(result.into())
    }

    fn apply_patches_impl(
        &mut self,
        object: JsValue,
        meta: JsValue,
    ) -> Result<(JsValue, Vec<automerge::Patch>), JsValue> {
        let mut object = object
            .dyn_into::<Object>()
            .map_err(|_| error::ApplyPatch::NotObjectd)?;

        let shortcut = self.doc.diff_cursor().heads().is_empty();
        let patches = self.doc.diff_incremental();

        let mut cache = interop::ExportCache::new(self)?;

        if shortcut {
            let value = cache.materialize(ROOT, Datatype::Map, None, &meta)?;
            return Ok((value, patches));
        }

        // even if there are no patches we may need to update the meta object
        // which requires that we update the object too
        if !meta.is_undefined() {
            let (_, cached_obj) = self.unwrap_object(&object, &mut cache, &meta)?;
            object = cached_obj.inner;
        }

        for p in &patches {
            object = self.apply_patch(object, p, &meta, &mut cache)?;
        }

        if self.freeze {
            Object::freeze(&object);
        }

        Ok((object.into(), patches))
    }

    #[wasm_bindgen(js_name = diffIncremental, unchecked_return_type="Patch[]")]
    pub fn diff_incremental(&mut self) -> Result<Array, error::PopPatches> {
        // transactions send out observer updates as they occur, not waiting for them to be
        // committed.
        // If we pop the patches then we won't be able to revert them.

        let patches = self.doc.diff_incremental();
        let result = interop::export_patches(&self.external_types, patches)?;
        Ok(result)
    }

    #[wasm_bindgen(js_name = updateDiffCursor)]
    pub fn update_diff_cursor(&mut self) {
        self.doc.update_diff_cursor();
    }

    #[wasm_bindgen(js_name = resetDiffCursor)]
    pub fn reset_diff_cursor(&mut self) {
        self.doc.reset_diff_cursor();
    }

    #[wasm_bindgen(unchecked_return_type = "Patch[]")]
    pub fn diff(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Heads | ViewPoint")] before: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Heads | ViewPoint")] after: JsValue,
    ) -> Result<Array, error::Diff> {
        let before = get_view_point(before)
            .map_err(error::Diff::InvalidBefore)?
            .ok_or(error::Diff::MissingBefore)?;
        let after = get_view_point(after)
            .map_err(error::Diff::InvalidAfter)?
            .ok_or(error::Diff::MissingAfter)?;

        let patches = self.doc.diff(before, after);

        Ok(interop::export_patches(&self.external_types, patches)?)
    }

    #[wasm_bindgen(js_name = diffPath, skip_typescript)]
    pub fn diff_path(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Prop[] | string")] path: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Heads | ViewPoint")] before: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Heads | ViewPoint")] after: JsValue,
        options: JsValue,
    ) -> Result<Array, error::Diff> {
        let recursive = js_get(&options, "recursive")
            .ok()
            .and_then(|a| a.as_bool())
            .unwrap_or(true);

        let before = get_view_point(before)
            .map_err(error::Diff::InvalidBefore)?
            .ok_or(error::Diff::MissingBefore)?;
        let after = get_view_point(after)
            .map_err(error::Diff::InvalidAfter)?
            .ok_or(error::Diff::MissingAfter)?;
        // The path names the object as it is at `after`, or at `before` if it
        // names nothing at `after`.
        let obj = match self.import_at(path.clone(), Some(&after)) {
            Ok((obj, _)) => obj,
            Err(_) => self.import_at(path, Some(&before))?.0,
        };

        let patches = self.doc.diff_obj(&obj, before, after, recursive)?;

        Ok(interop::export_patches(&self.external_types, patches)?)
    }

    pub fn isolate(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Heads")] heads: JsValue,
    ) -> Result<(), error::Isolate> {
        let Some(heads) = get_heads(heads)? else {
            return Err(error::Isolate::NoHeads);
        };

        self.doc.isolate(&heads);
        Ok(())
    }

    pub fn integrate(&mut self) {
        self.doc.integrate()
    }

    // skip_typescript as the optional view point parameter can't be typed
    #[wasm_bindgen(skip_typescript)]
    pub fn length(&self, obj: JsValue, at: JsValue) -> Result<f64, error::Get> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        if let Some(at) = at {
            Ok(self.doc.length_at(&obj, at) as f64)
        } else {
            Ok(self.doc.length(&obj) as f64)
        }
    }

    pub fn delete(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        #[wasm_bindgen(unchecked_param_type = "Prop")] prop: JsValue,
    ) -> Result<(), error::Get> {
        let (obj, _) = self.import(obj)?;
        let prop = to_prop(prop)?;
        self.doc.delete(&obj, prop)?;
        Ok(())
    }

    pub fn save(&mut self) -> Uint8Array {
        Uint8Array::from(self.doc.save().as_slice())
    }

    #[wasm_bindgen(js_name = saveIncremental)]
    pub fn save_incremental(&mut self) -> Uint8Array {
        let bytes = self.doc.save_incremental();
        Uint8Array::from(bytes.as_slice())
    }

    #[wasm_bindgen(js_name=saveSince)]
    pub fn save_since(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Heads")] heads: JsValue,
    ) -> Result<Uint8Array, interop::error::BadChangeHashes> {
        let heads = get_heads(heads)?.unwrap_or(Vec::new());
        let bytes = self.doc.save_after(&heads);
        Ok(Uint8Array::from(bytes.as_slice()))
    }

    #[wasm_bindgen(js_name = saveNoCompress)]
    pub fn save_nocompress(&mut self) -> Uint8Array {
        let bytes = self.doc.save_nocompress();
        Uint8Array::from(bytes.as_slice())
    }

    #[wasm_bindgen(js_name = saveAndVerify)]
    pub fn save_and_verify(&mut self) -> Result<Uint8Array, error::Load> {
        let bytes = self.doc.save_and_verify()?;
        Ok(Uint8Array::from(bytes.as_slice()))
    }

    #[wasm_bindgen(js_name = loadIncremental)]
    pub fn load_incremental(&mut self, data: Uint8Array) -> Result<f64, error::Load> {
        let data = data.to_vec();
        let len = self.doc.load_incremental(&data)?;
        Ok(len as f64)
    }

    #[wasm_bindgen(js_name = applyChanges)]
    pub fn apply_changes(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Change[]")] changes: JsValue,
    ) -> Result<(), error::ApplyChangesError> {
        let changes: Vec<Change> = JS(changes).try_into()?;

        //for c in &changes {
        //am::log!("apply change: {:?}", c.raw_bytes());
        //}
        self.doc.apply_changes(changes)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = getChanges, unchecked_return_type="Change[]")]
    pub fn get_changes(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Heads")] have_deps: JsValue,
    ) -> Result<Array, error::Get> {
        let deps: Vec<_> = JS(have_deps).try_into()?;
        let changes = self.doc.get_changes(&deps);
        let changes: Array = changes
            .iter()
            .map(|c| Uint8Array::from(c.raw_bytes()))
            .collect();
        Ok(changes)
    }

    #[wasm_bindgen(js_name = getChangesMeta, unchecked_return_type="ChangeMetadata[]")]
    pub fn get_changes_meta(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Heads")] have_deps: JsValue,
    ) -> Result<Array, error::Get> {
        let deps: Vec<_> = JS(have_deps).try_into()?;
        let changes = self.doc.get_changes_meta(&deps);
        let changes: Array = changes.iter().map(JS::from).collect();
        Ok(changes)
    }

    #[wasm_bindgen(js_name = getChangeByHash, unchecked_return_type="Change | null")]
    pub fn get_change_by_hash(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Hash")] hash: JsValue,
    ) -> Result<JsValue, interop::error::BadChangeHash> {
        let hash = JS(hash).try_into()?;
        let change = self.doc.get_change_by_hash(&hash);
        if let Some(c) = change {
            Ok(Uint8Array::from(c.raw_bytes()).into())
        } else {
            Ok(JsValue::null())
        }
    }

    #[wasm_bindgen(js_name = getChangeMetaByHash, unchecked_return_type="ChangeMetadata | null")]
    pub fn get_change_meta_by_hash(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Hash")] hash: JsValue,
    ) -> Result<JsValue, interop::error::BadChangeHash> {
        let hash = JS(hash).try_into()?;
        let change_meta = self.doc.get_change_meta_by_hash(&hash);
        if let Some(c) = change_meta {
            Ok(JS::from(&c).0)
        } else {
            Ok(JsValue::null())
        }
    }

    #[wasm_bindgen(js_name = getDecodedChangeByHash, unchecked_return_type="DecodedChange | null")]
    pub fn get_decoded_change_by_hash(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Hash")] hash: JsValue,
    ) -> Result<JsValue, error::GetDecodedChangeByHash> {
        let hash = JS(hash).try_into()?;
        let change = self.doc.get_change_by_hash(&hash);
        if let Some(c) = change {
            let change: am::ExpandedChange = c.decode();
            let serializer = serde_wasm_bindgen::Serializer::json_compatible();
            Ok(change.serialize(&serializer)?)
        } else {
            Ok(JsValue::null())
        }
    }

    #[wasm_bindgen(js_name = getChangesAdded, unchecked_return_type="Change[]")]
    pub fn get_changes_added(&mut self, other: &mut Automerge) -> Array {
        let changes = self.doc.get_changes_added(&mut other.doc);
        let changes: Array = changes
            .iter()
            .map(|c| Uint8Array::from(c.raw_bytes()))
            .collect();
        changes
    }

    #[wasm_bindgen(js_name = getFragmentMetadata, unchecked_return_type = "FragmentMeta[]")]
    pub fn get_fragment_metadata(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "FragmentLevelRange")] levels: JsValue,
    ) -> Result<Array, error::Fragments> {
        let levels = JsFragmentLevelRange::try_from(levels)?;
        Ok(self
            .doc
            .fragments(levels)
            .iter()
            .map(fragment_to_js)
            .collect())
    }

    #[wasm_bindgen(js_name = getFragmentMeta, unchecked_return_type = "FragmentMeta | null")]
    pub fn get_fragment_meta(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Hash")] head: JsValue,
    ) -> Result<JsValue, interop::error::BadChangeHash> {
        let head = JS(head).try_into()?;
        Ok(self
            .doc
            .get_fragment(head)
            .map(|f| fragment_to_js(&f))
            .unwrap_or(JsValue::null()))
    }

    #[wasm_bindgen(js_name = bundleFragmentMetadata, unchecked_return_type = "Uint8Array[]")]
    pub fn bundle_fragment_metadata(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "FragmentMeta[]")] fragments: JsValue,
    ) -> Result<Array, error::BadJSFragments> {
        let fragments = Vec::<am::Fragment>::try_from(JS(fragments))?;
        Ok(self
            .doc
            .bundle_fragments(fragments)
            .iter()
            .map(|bytes| Uint8Array::from(bytes.as_slice()))
            .collect())
    }

    /// Owned snapshot of the signatures the fixed local author should
    /// produce next. Typed in the `interface Automerge` custom section.
    ///
    /// The attestation check runs before the pending transaction is
    /// committed, so an unattested document keeps its open transaction.
    #[wasm_bindgen(js_name = signingRequests, skip_typescript)]
    pub fn signing_requests(&mut self) -> Result<Array, error::NotAttested> {
        let requests = self.doc.signing_requests()?;
        Ok(requests.iter().map(attestation::request_to_js).collect())
    }

    /// Verify and attach a batch of `{message, signature}` entries, then run
    /// one completion pass. Typed in the `interface Automerge` custom section.
    ///
    /// The entire batch is parsed first; any malformed entry yields a
    /// `rejected` outcome before the pending transaction is committed and
    /// before any entry is processed. Wrong mode is likewise `rejected`
    /// without closing the transaction.
    #[wasm_bindgen(js_name = insertSignatures, skip_typescript)]
    pub fn insert_signatures(&mut self, inputs: JsValue) -> JsValue {
        let inputs = match attestation::parse_batch(&inputs) {
            Ok(inputs) => inputs,
            Err(error) => return attestation::rejected_to_js(&error),
        };
        let outcome = self
            .doc
            .insert_signatures(inputs.iter().map(|input| input.pair()));
        attestation::outcome_to_js(outcome)
    }

    /// Whether any applied history is still unpublished. Read-only: never
    /// commits a pending transaction. Always `false` when unattested.
    #[wasm_bindgen(js_name = hasUnpublishedChanges, skip_typescript)]
    pub fn has_unpublished_changes(&self) -> bool {
        self.doc.has_unpublished_changes()
    }

    #[wasm_bindgen(js_name = addCommits)]
    pub fn add_commits(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Commit[]")] commits: JsValue,
    ) -> Result<(), error::AddCommits> {
        let commits = Vec::<Commit>::try_from(JS(commits))?;
        let groups = commits
            .into_iter()
            .map(Commit::into_loaded_group)
            .collect::<Result<Vec<_>, _>>()?;
        self.doc.apply_changes(groups)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = addFragments)]
    pub fn add_fragments(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Fragment[]")] fragments: JsValue,
    ) -> Result<(), error::AddFragments> {
        let fragments = Vec::<FragmentInput>::try_from(JS(fragments))?;
        let groups = fragments
            .into_iter()
            .map(|fragment| fragment.fragment.parse_with_signatures(&fragment.bytes))
            .collect::<Result<Vec<_>, _>>()?;
        self.doc.apply_changes(groups)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = getHeads, unchecked_return_type="Heads")]
    pub fn get_heads(&mut self) -> Array {
        let heads = self.doc.get_heads();
        AR::from(heads).into()
    }

    /// The view point of the current state of the document, with the current
    /// write-frontier.
    #[wasm_bindgen(js_name = getViewPoint, unchecked_return_type = "ViewPoint")]
    pub fn get_view_point(&mut self) -> Result<JsValue, interop::error::Export> {
        let view_point = self.doc.view_point();
        interop::export_view_point(&view_point)
    }

    /// The view point at `at`, with the document's current write-frontier
    /// unless it already has one.
    #[wasm_bindgen(js_name = viewAt, unchecked_return_type = "ViewPoint")]
    pub fn view_at(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "Heads | ViewPoint")] at: JsValue,
    ) -> Result<JsValue, error::ViewAt> {
        let at = get_view_point(at)?.ok_or(error::ViewAt::Missing)?;
        let view_point = self.doc.view_at(at);
        Ok(interop::export_view_point(&view_point)?)
    }

    #[wasm_bindgen(js_name = getActorId, unchecked_return_type="Actor")]
    pub fn get_actor_id(&self) -> String {
        self.doc.get_actor().to_string()
    }

    #[wasm_bindgen(js_name = getAuthor, unchecked_return_type="Author | null")]
    pub fn get_author(&self) -> Option<String> {
        Some(self.doc.get_author()?.to_string())
    }

    #[wasm_bindgen(js_name = maskAuthor)]
    pub fn mask_author(&mut self, author: String, heads: JsValue) -> Result<(), JsValue> {
        let heads = get_heads(heads)?.unwrap_or_default();
        let author = am::Author::try_from(author).map_err(error::BadAuthor::from)?;
        self.doc.mask_author(author, &heads);
        Ok(())
    }

    #[wasm_bindgen(js_name = revealAuthor)]
    pub fn reveal_author(&mut self, author: String) -> Result<(), JsValue> {
        let author = am::Author::try_from(author).map_err(error::BadAuthor::from)?;
        self.doc.reveal_author(&author);
        Ok(())
    }

    #[wasm_bindgen(js_name = isAuthorMasked)]
    pub fn is_author_masked(&self, author: String) -> Result<bool, JsValue> {
        let author = am::Author::try_from(author).map_err(error::BadAuthor::from)?;
        Ok(self.doc.is_author_masked(&author))
    }

    #[wasm_bindgen(js_name = getAuthors, unchecked_return_type="Author[]")]
    pub fn get_authors(&self) -> Array {
        self.doc
            .get_authors()
            .iter()
            .map(|a| JsValue::from_str(&a.to_string()))
            .collect()
    }

    #[wasm_bindgen(js_name = getAuthorForActor, unchecked_return_type="Author | null")]
    pub fn get_author_for_actor(&self, actor: String) -> Result<Option<String>, JsValue> {
        let actor = am::ActorId::from(hex::decode(actor).map_err(error::BadActorId::from)?);
        Ok(self.doc.get_author_for_actor(&actor).map(|a| a.to_string()))
    }

    #[wasm_bindgen(js_name = getActorsForAuthor, unchecked_return_type="Actor[]")]
    pub fn get_actors_for_author(&self, author: String) -> Result<Array, JsValue> {
        let author = am::Author::try_from(author).map_err(error::BadAuthor::from)?;
        Ok(self
            .doc
            .get_actors_for_author(&author)
            .iter()
            .map(|a| JsValue::from(a.to_string()))
            .collect())
    }

    #[wasm_bindgen(js_name = getLastLocalChange, unchecked_return_type="Change | null")]
    pub fn get_last_local_change(&mut self) -> JsValue {
        if let Some(change) = self.doc.get_last_local_change() {
            Uint8Array::from(change.raw_bytes()).into()
        } else {
            JsValue::null()
        }
    }

    pub fn dump(&mut self) {
        self.doc.dump()
    }

    // skip_typescript as the optional heads parameter can't be typed
    #[wasm_bindgen(js_name = getMissingDeps, skip_typescript)]
    pub fn get_missing_deps(&mut self, heads: JsValue) -> Result<Array, error::Get> {
        let heads = get_heads(heads)?.unwrap_or_default();
        let deps = self.doc.get_missing_deps(&heads);
        let deps: Array = deps
            .iter()
            .map(|h| JsValue::from_str(&hex::encode(h.0)))
            .collect();
        Ok(deps)
    }

    #[wasm_bindgen(js_name = receiveSyncMessage)]
    pub fn receive_sync_message(
        &mut self,
        state: &mut SyncState,
        #[wasm_bindgen(unchecked_param_type = "SyncMessage")] message: Uint8Array,
    ) -> Result<(), error::ReceiveSyncMessage> {
        let message = message.to_vec();
        //am::log!("receive sync message: {:?}", message.as_slice());
        let message = am::sync::Message::decode(message.as_slice())?;
        self.doc
            .sync()?
            .receive_sync_message(&mut state.0, message)?;
        Ok(())
    }

    #[wasm_bindgen(js_name = generateSyncMessage, unchecked_return_type = "SyncMessage | null")]
    pub fn generate_sync_message(
        &mut self,
        state: &mut SyncState,
    ) -> Result<JsValue, error::GenerateSyncMessage> {
        if let Some(message) = self.doc.sync()?.generate_sync_message(&mut state.0) {
            let message = message.encode();
            //am::log!("generate sync message: {:?}", message.as_slice());
            Ok(Uint8Array::from(message.as_slice()).into())
        } else {
            Ok(JsValue::null())
        }
    }

    #[wasm_bindgen(js_name = toJS, unchecked_return_type="MaterializeValue")]
    pub fn to_js(&mut self, meta: JsValue) -> Result<JsValue, interop::error::Export> {
        let mut cache = interop::ExportCache::new(self)?;
        cache.materialize(ROOT, Datatype::Map, None, &meta)
    }

    // Skip typescript as the arguments are all optional which can only be typed
    // in the typescript custom section
    #[wasm_bindgen(skip_typescript)]
    pub fn materialize(
        &mut self,
        obj: JsValue,
        heads: JsValue,
        meta: JsValue,
    ) -> Result<JsValue, error::Materialize> {
        let at = get_view_point(heads)?;
        let (obj, obj_type) = self.import_or_root(obj, at.as_ref())?;
        self.doc.update_diff_cursor();
        let mut cache = interop::ExportCache::new(self)?;
        Ok(cache.materialize(obj, obj_type.into(), at, &meta)?)
    }

    // skip_typescript as the view point and move_cursor arguments are optional
    // which can only be typed in the typescript custom section
    #[wasm_bindgen(js_name = getCursor, skip_typescript)]
    pub fn get_cursor(
        &mut self,
        obj: JsValue,
        position: JsValue,
        at: JsValue,
        move_cursor: JsValue,
    ) -> Result<String, error::Cursor> {
        let at = get_view_point(at)?;
        let (obj, obj_type) = self.import_or_root(obj, at.as_ref())?;
        if obj_type != am::ObjType::Text {
            return Err(error::Cursor::InvalidObjType(obj_type));
        }

        let position: CursorPosition = JS(position)
            .try_into()
            .map_err(|_| error::Cursor::InvalidCursorPosition)?;

        // TODO do we want this?

        // convert positions >= string.length into `CursorPosition::End`
        // note: negative indices are converted to `CursorPosition::Start` in
        // `impl TryFrom<JS> for CursorPosition`
        let len = match at {
            Some(ref at) => self.doc.length_at(&obj, at),
            None => self.doc.length(&obj),
        };

        let position = match position {
            CursorPosition::Index(i) if i >= len => CursorPosition::End,
            _ => position,
        };

        let cursor = if move_cursor.is_undefined() {
            self.doc.get_cursor(obj, position, at)?
        } else {
            let move_cursor = JS(move_cursor)
                .try_into()
                .map_err(|_| error::Cursor::InvalidMoveCursor)?;

            self.doc.get_cursor_moving(obj, position, at, move_cursor)?
        };

        Ok(cursor.to_string())
    }

    // skip_typescript as the optional view point parameter can't be typed
    #[wasm_bindgen(js_name = getCursorPosition, skip_typescript)]
    pub fn get_cursor_position(
        &mut self,
        obj: JsValue,
        cursor: JsValue,
        at: JsValue,
    ) -> Result<f64, error::Cursor> {
        let at = get_view_point(at)?;
        let (obj, obj_type) = self.import_or_root(obj, at.as_ref())?;
        if obj_type != am::ObjType::Text {
            return Err(error::Cursor::InvalidObjType(obj_type));
        }
        let cursor = cursor.as_string().ok_or(error::Cursor::InvalidCursor)?;
        let cursor = am::Cursor::try_from(cursor)?;
        let position = self.doc.get_cursor_position(obj, &cursor, at)?;
        Ok(position as f64)
    }

    #[wasm_bindgen(js_name = emptyChange, unchecked_return_type="Hash")]
    pub fn empty_change(&mut self, message: Option<String>, time: Option<f64>) -> JsValue {
        let time = time.map(|f| f as i64);
        let options = CommitOptions { message, time };
        let hash = self.doc.empty_change(options);
        JsValue::from_str(&hex::encode(hash))
    }

    // skip_typescript because the datatype argument is optional which can only
    // be typed in the typescript custom section
    #[wasm_bindgen(skip_typescript)]
    pub fn mark(
        &mut self,
        obj: JsValue,
        range: JsValue,
        name: JsValue,
        value: JsValue,
        datatype: JsValue,
    ) -> Result<(), error::Mark> {
        let (obj, _) = self.import(obj)?;

        let range = range
            .dyn_into::<Object>()
            .map_err(|_| error::Mark::InvalidRange)?;

        let start = js_get(&range, "start").map_err(|_| error::Mark::InvalidStart)?;
        let start = start.try_into().map_err(|_| error::Mark::InvalidStart)?;

        let end = js_get(&range, "end").map_err(|_| error::Mark::InvalidEnd)?;
        let end = end.try_into().map_err(|_| error::Mark::InvalidEnd)?;

        let expand = js_get(&range, "expand").ok();
        let expand = expand.map(|s| s.try_into()).transpose()?;
        let expand = expand.unwrap_or_default();

        let name = name.as_string().ok_or(error::Mark::InvalidName)?;

        let datatype = JS(datatype).try_into()?;
        let value = import_scalar(&value, datatype)?;

        self.doc
            .mark(&obj, Mark::new(name, value, start, end), expand)?;
        Ok(())
    }

    pub fn unmark(
        &mut self,
        #[wasm_bindgen(unchecked_param_type = "ObjID")] obj: JsValue,
        #[wasm_bindgen(unchecked_param_type = "MarkRange")] range: JsValue,
        #[wasm_bindgen(unchecked_param_type = "string")] name: JsValue,
    ) -> Result<(), error::Mark> {
        self.mark(obj, range, name, JsValue::NULL, JsValue::from_str("null"))
    }

    // skip_typescript as we can't type the optional view point paramater
    #[wasm_bindgen(skip_typescript)]
    pub fn marks(&mut self, obj: JsValue, at: JsValue) -> Result<JsValue, JsValue> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        let marks = if let Some(at) = at {
            self.doc.marks_at(obj, at).map_err(to_js_err)?
        } else {
            self.doc.marks(obj).map_err(to_js_err)?
        };
        let result = Array::new();
        for m in marks {
            let mark = Object::new();
            let (_datatype, value) = alloc(&m.value().clone().into());
            js_set(&mark, "name", m.name())?;
            js_set(&mark, "value", value)?;
            js_set(&mark, "start", m.start as i32)?;
            js_set(&mark, "end", m.end as i32)?;
            result.push(&mark.into());
        }
        Ok(result.into())
    }

    // skip_typescript as we can't type the optional view point paramater
    #[wasm_bindgen(js_name = marksAt, skip_typescript)]
    pub fn marks_at(&mut self, obj: JsValue, index: f64, at: JsValue) -> Result<Object, JsValue> {
        let at = get_view_point(at)?;
        let (obj, _) = self.import_at(obj, at.as_ref())?;
        let marks = self
            .doc
            .get_marks(obj, index as usize, at)
            .map_err(to_js_err)?;
        let result = Object::new();
        for (mark, value) in marks.iter() {
            let (_datatype, value) = alloc(&value.into());
            js_set(&result, mark, value)?;
        }
        Ok(result)
    }

    pub(crate) fn text_at(
        &self,
        obj: &am::ObjId,
        at: Option<am::ViewPoint>,
    ) -> Result<String, am::AutomergeError> {
        if let Some(at) = at {
            Ok(self.doc.text_at(obj, at)?)
        } else {
            Ok(self.doc.text(obj)?)
        }
    }

    #[wasm_bindgen(js_name = hasOurChanges)]
    pub fn has_our_changes(&mut self, state: &mut SyncState) -> bool {
        self.doc.has_our_changes(&state.0)
    }

    #[wasm_bindgen(js_name = topoHistoryTraversal, unchecked_return_type="Hash[]")]
    pub fn topo_history_traversal(&mut self) -> JsValue {
        let hashes = self
            .doc
            .get_changes(&[])
            .into_iter()
            .map(|c| c.hash())
            .collect::<Vec<_>>();
        AR::from(hashes).into()
    }

    #[wasm_bindgen(js_name = stats, unchecked_return_type="Stats")]
    pub fn stats(&mut self) -> JsValue {
        let stats = self.doc.stats();
        let result = Object::new();
        js_set(
            &result,
            "numChanges",
            JsValue::from(stats.num_changes as usize),
        )
        .unwrap();
        js_set(&result, "numOps", JsValue::from(stats.num_ops as usize)).unwrap();
        js_set(
            &result,
            "numActors",
            JsValue::from(stats.num_actors as usize),
        )
        .unwrap();
        result.into()
    }

    #[wasm_bindgen(js_name = "saveBundle")]
    pub fn save_bundle(&mut self, hashes: JsValue) -> Result<Uint8Array, error::SaveBundle> {
        let hashes: Vec<automerge::ChangeHash> = JS(hashes).try_into()?;
        let bundle = self
            .doc
            .bundle(hashes.into_iter())
            .map_err(error::SaveBundle::DoBundle)?;
        Ok(Uint8Array::from(bundle.bytes()))
    }
}

// Runs once at module instantiation (wasm-bindgen's `start` function). We
// install a console-logging hook for hard aborts (instance termination) so
// that even when wasm traps and the module is permanently torn down, the
// failure is visible in the console rather than just surfacing as the
// generic "Module terminated" error on every subsequent export call.
//
// Recoverable Rust panics surface as `PanicError` exceptions at the JS
// boundary thanks to the `panic=unwind` build, so we don't install
// `console_error_panic_hook`: the panic info already reaches the caller as
// a thrown exception and there's no need to additionally log it.
#[wasm_bindgen(start)]
fn on_start() {
    fn log_abort() {
        web_sys::console::error_1(
            &"automerge-wasm: WASM instance aborted; subsequent calls will throw \"Module terminated\""
                .into(),
        );
    }
    let _ = wasm_bindgen::__rt::set_on_abort(log_abort);
}

fn attested_option(options: &JsValue) -> Result<bool, error::BadAttestedOption> {
    if options.is_null() || options.is_undefined() {
        return Ok(false);
    }
    let Ok(value) = js_get(options, "attested") else {
        return Ok(false);
    };
    if value.0.is_undefined() {
        return Ok(false);
    }
    value.0.as_bool().ok_or(error::BadAttestedOption)
}

/// The fixed author and attestation requested by `create`/`load` options.
enum DocumentAuthor {
    Unattested(Option<Author<'static>>),
    Attested(Author<'static>),
}

/// Resolve the author a document is created or loaded with.
///
/// Unattested documents take any `author` option, or none. An attested document
/// requires an `author` option, and the author's bytes must form a usable
/// Ed25519 key.
fn document_author(options: &JsValue) -> Result<DocumentAuthor, error::AttestedAuthor> {
    let attested = attested_option(options)?;
    let author = js_get(options, "author")
        .ok()
        .and_then(|a| a.as_string())
        .map(Author::try_from)
        .transpose()
        .map_err(error::BadAuthor::from)?;
    if !attested {
        return Ok(DocumentAuthor::Unattested(author));
    }
    Ok(DocumentAuthor::Attested(
        author.ok_or(error::AttestedAuthor::Missing)?,
    ))
}

// skip_typescript as the definition requires an optional argument so we define
// the function in the typescript custom section at the top of the file
#[wasm_bindgen(js_name = create, skip_typescript)]
pub fn init(options: JsValue) -> Result<Automerge, error::Create> {
    let actor = js_get(&options, "actor").ok().and_then(|a| a.as_string());
    let author = document_author(&options)?;
    Automerge::new_with_author(actor, author)
}

// skip_typescript as the options argument is optional which can only be typed
// in the typescript custom section
#[wasm_bindgen(js_name = load, skip_typescript)]
#[allow(deprecated)]
pub fn load(data: Uint8Array, options: JsValue) -> Result<Automerge, error::Load> {
    let data = data.to_vec();
    let actor = js_get(&options, "actor").ok().and_then(|a| a.as_string());
    let author = document_author(&options)?;
    let unchecked = js_get(&options, "unchecked")
        .ok()
        .and_then(|v1| v1.as_bool())
        .unwrap_or(false);
    let verification_mode = if unchecked {
        VerificationMode::DontCheck
    } else {
        VerificationMode::Check
    };
    let allow_missing_deps = js_get(&options, "allowMissingDeps")
        .ok()
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let on_partial_load = if allow_missing_deps {
        OnPartialLoad::Ignore
    } else {
        OnPartialLoad::Error
    };
    let string_migration = if js_get(&options, "convertImmutableStringsToText")
        .ok()
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        StringMigration::ConvertToText
    } else {
        StringMigration::NoMigration
    };
    let mut load_options = am::LoadOptions::new()
        .on_partial_load(on_partial_load)
        .verification_mode(verification_mode)
        .migrate_strings(string_migration)
        .text_encoding(TextEncoding::Utf16CodeUnit);
    load_options = match author {
        DocumentAuthor::Attested(author) => load_options
            .attested(author)
            .map_err(error::AttestedAuthor::from)?,
        DocumentAuthor::Unattested(Some(author)) => load_options.author(author),
        DocumentAuthor::Unattested(None) => load_options,
    };
    let mut doc = am::AutoCommit::load_with_options(&data, load_options)?;
    if let Some(s) = actor {
        let actor =
            automerge::ActorId::from(hex::decode(s).map_err(error::BadActorId::from)?.to_vec());
        doc.set_actor(actor)?;
    }
    Ok(Automerge {
        doc,
        freeze: false,
        external_types: HashMap::default(),
    })
}

#[wasm_bindgen(js_name = wasmReleaseInfo, unchecked_return_type = "WasmReleaseInfo")]
pub fn wasm_release_info() -> JsValue {
    let result = Object::new();
    js_set(
        &result,
        "gitHead",
        JsValue::from_str(option_env!("GIT_HEAD").unwrap_or("unknown")),
    )
    .unwrap();
    js_set(
        &result,
        "cargoPackageName",
        JsValue::from_str(env!("CARGO_PKG_NAME")),
    )
    .unwrap();
    js_set(
        &result,
        "cargoPackageVersion",
        JsValue::from_str(env!("CARGO_PKG_VERSION")),
    )
    .unwrap();
    js_set(
        &result,
        "rustcVersion",
        JsValue::from_str(env!("CARGO_PKG_RUST_VERSION")),
    )
    .unwrap();
    result.into()
}

#[wasm_bindgen(js_name = encodeChange)]
pub fn encode_change(change: JsValue) -> Result<Uint8Array, error::EncodeChange> {
    // Alex: Technically we should be using serde_wasm_bindgen::from_value instead of into_serde.
    // Unfortunately serde_wasm_bindgen::from_value fails for some inscrutable reason, so instead
    // we use into_serde (sorry to future me).
    #[allow(deprecated)]
    let change: am::ExpandedChange = change.into_serde()?;
    let change: Change = change.into();
    Ok(Uint8Array::from(change.raw_bytes()))
}

#[wasm_bindgen(js_name = decodeChange, unchecked_return_type="DecodedChange")]
pub fn decode_change(change: Uint8Array) -> Result<JsValue, error::DecodeChange> {
    let change = Change::from_bytes(change.to_vec())?;
    let change: am::ExpandedChange = change.decode();
    let serializer = serde_wasm_bindgen::Serializer::json_compatible();
    Ok(change.serialize(&serializer)?)
}

#[wasm_bindgen(js_name = initSyncState, unchecked_return_type="SyncState")]
pub fn init_sync_state() -> SyncState {
    SyncState(am::sync::State::new())
}

// this is needed to be compatible with the automerge-js api
#[wasm_bindgen(js_name = importSyncState)]
pub fn import_sync_state(state: JsValue) -> Result<SyncState, interop::error::BadSyncState> {
    Ok(SyncState(JS(state).try_into()?))
}

// this is needed to be compatible with the automerge-js api
#[wasm_bindgen(js_name = exportSyncState, unchecked_return_type="JsSyncState")]
pub fn export_sync_state(state: &SyncState) -> JsValue {
    JS::from(state.0.clone()).into()
}

#[wasm_bindgen(js_name = encodeSyncMessage, unchecked_return_type="SyncMessage")]
pub fn encode_sync_message(message: JsValue) -> Result<Uint8Array, interop::error::BadSyncMessage> {
    let message: am::sync::Message = JS(message).try_into()?;
    Ok(Uint8Array::from(message.encode().as_slice()))
}

#[wasm_bindgen(js_name = decodeSyncMessage, unchecked_return_type="DecodedSyncMessage")]
pub fn decode_sync_message(msg: Uint8Array) -> Result<JsValue, error::BadSyncMessage> {
    let data = msg.to_vec();
    let msg = am::sync::Message::decode(&data)?;
    let heads = AR::from(msg.heads.as_slice());
    let need = AR::from(msg.need.as_slice());
    let changes = AR::from(&msg.changes);
    let have = AR::from(msg.have.as_slice());
    let obj = Object::new().into();
    // SAFETY: we just created this object
    js_set(&obj, "heads", heads).unwrap();
    js_set(&obj, "need", need).unwrap();
    js_set(&obj, "have", have).unwrap();
    js_set(&obj, "changes", changes).unwrap();

    match msg.version {
        am::sync::MessageVersion::V1 => {
            js_set(&obj, "type", JsValue::from_str("v1")).unwrap();
        }
        am::sync::MessageVersion::V2 => {
            js_set(&obj, "type", JsValue::from_str("v2")).unwrap();
        }
    };

    if let Some(flags) = msg.flags {
        let flags = AR::from(flags);
        js_set(&obj, "supportedCapabilities", flags).unwrap();
    }

    Ok(obj)
}

#[wasm_bindgen(js_name = encodeSyncState)]
pub fn encode_sync_state(state: &SyncState) -> Uint8Array {
    Uint8Array::from(state.0.encode().as_slice())
}

#[wasm_bindgen(js_name = decodeSyncState, unchecked_return_type="SyncState")]
pub fn decode_sync_state(data: Uint8Array) -> Result<SyncState, sync::DecodeSyncStateErr> {
    SyncState::decode(data)
}

struct UpdateSpansArgs(Vec<am::iter::Span>);

struct JsFragmentLevelRange {
    start: usize,
    end: Option<usize>,
}

impl RangeBounds<usize> for JsFragmentLevelRange {
    fn start_bound(&self) -> Bound<&usize> {
        Bound::Included(&self.start)
    }

    fn end_bound(&self) -> Bound<&usize> {
        match &self.end {
            Some(end) => Bound::Excluded(end),
            None => Bound::Unbounded,
        }
    }
}

impl TryFrom<JsValue> for JsFragmentLevelRange {
    type Error = error::BadFragmentLevelRange;

    fn try_from(value: JsValue) -> Result<Self, Self::Error> {
        if value.is_undefined() || value.is_null() {
            return Ok(Self {
                start: 0,
                end: None,
            });
        }
        if let Some(level) = value.as_f64() {
            let level = js_usize(level).ok_or(error::BadFragmentLevelRange::InvalidNumber)?;
            return Ok(Self {
                start: level,
                end: Some(level + 1),
            });
        }

        let start = match js_get(&value, "start")?.0.as_f64() {
            Some(start) => js_usize(start).ok_or(error::BadFragmentLevelRange::InvalidStart)?,
            None => 0,
        };
        let end = match js_get(&value, "end")?.0.as_f64() {
            Some(end) => Some(js_usize(end).ok_or(error::BadFragmentLevelRange::InvalidEnd)?),
            None => None,
        };
        Ok(Self { start, end })
    }
}

fn js_usize(n: f64) -> Option<usize> {
    if n.is_finite() && n >= 0.0 && n.fract() == 0.0 {
        Some(n as usize)
    } else {
        None
    }
}

fn fragment_to_js(fragment: &am::Fragment) -> JsValue {
    let obj: JsValue = Object::new().into();
    js_set(&obj, "head", fragment.head.to_string()).unwrap();
    js_set(&obj, "level", fragment.level as f64).unwrap();
    js_set(&obj, "boundary", AR::from(fragment.boundary.as_slice())).unwrap();
    js_set(
        &obj,
        "checkpoints",
        AR::from(fragment.checkpoints.as_slice()),
    )
    .unwrap();
    js_set(&obj, "members", AR::from(fragment.members.as_slice())).unwrap();
    obj
}

struct Commit {
    head: am::ChangeHash,
    parents: Vec<am::ChangeHash>,
    bytes: Vec<u8>,
}

impl Commit {
    fn into_loaded_group(self) -> Result<am::LoadedGroup, error::BadCommitBytes> {
        let parsed = Change::parse_with_signatures(&self.bytes)?;
        let change = parsed.change();
        // Validate that JS metadata lines up with the supplied bytes. This keeps
        // Automerge's API shaped like Subduction's addCommits input while still
        // treating the encoded change as authoritative.
        if change.hash() != self.head {
            return Err(error::BadCommitBytes::HeadMismatch {
                expected: self.head.to_string(),
                actual: change.hash().to_string(),
            });
        }
        if change.deps() != self.parents.as_slice() {
            return Err(error::BadCommitBytes::ParentsMismatch);
        }
        Ok(am::LoadedGroup::from(parsed))
    }
}

impl TryFrom<JS> for Commit {
    type Error = error::BadJSCommit;

    fn try_from(value: JS) -> Result<Self, Self::Error> {
        let head = js_get(&value.0, "head")?
            .try_into()
            .map_err(error::BadJSCommit::BadHead)?;
        let parents = js_get(&value.0, "parents")?
            .try_into()
            .map_err(error::BadJSCommit::BadParents)?;
        let bytes = js_get(&value.0, "bytes")?
            .try_into()
            .map_err(error::BadJSCommit::BadBytes)?;
        Ok(Self {
            head,
            parents,
            bytes,
        })
    }
}

impl TryFrom<JS> for Vec<Commit> {
    type Error = error::BadJSCommits;

    fn try_from(value: JS) -> Result<Self, Self::Error> {
        let value = value
            .0
            .dyn_into::<Array>()
            .map_err(|_| error::BadJSCommits::NotArray)?;
        value
            .iter()
            .enumerate()
            .map(|(i, v)| Commit::try_from(JS(v)).map_err(|e| error::BadJSCommits::BadElem(i, e)))
            .collect()
    }
}

struct FragmentInput {
    fragment: am::Fragment,
    bytes: Vec<u8>,
}

impl TryFrom<JS> for FragmentInput {
    type Error = error::BadJSFragmentInput;

    fn try_from(value: JS) -> Result<Self, Self::Error> {
        let fragment = am::Fragment::try_from(JS(value.0.clone()))?;
        let bytes = js_get(&value.0, "bytes")?
            .try_into()
            .map_err(error::BadJSFragmentInput::BadBytes)?;
        Ok(Self { fragment, bytes })
    }
}

impl TryFrom<JS> for Vec<FragmentInput> {
    type Error = error::BadJSFragmentInputs;

    fn try_from(value: JS) -> Result<Self, Self::Error> {
        let value = value
            .0
            .dyn_into::<Array>()
            .map_err(|_| error::BadJSFragmentInputs::NotArray)?;
        value
            .iter()
            .enumerate()
            .map(|(i, v)| {
                FragmentInput::try_from(JS(v))
                    .map_err(|e| error::BadJSFragmentInputs::BadElem(i, e))
            })
            .collect()
    }
}

impl TryFrom<JS> for am::Fragment {
    type Error = error::BadJSFragmentInput;

    fn try_from(value: JS) -> Result<Self, Self::Error> {
        let head: am::ChangeHash = js_get(&value.0, "head")?
            .try_into()
            .map_err(error::BadJSFragmentInput::BadHead)?;
        let level = match js_get(&value.0, "level")?.0.as_f64() {
            Some(level) => js_usize(level).ok_or(error::BadJSFragmentInput::BadLevel)?,
            None => return Err(error::BadJSFragmentInput::BadLevel),
        };
        let boundary = js_get(&value.0, "boundary")?
            .try_into()
            .map_err(error::BadJSFragmentInput::BadBoundary)?;
        let checkpoints = js_get(&value.0, "checkpoints")?
            .try_into()
            .map_err(error::BadJSFragmentInput::BadCheckpoints)?;
        let members = js_get(&value.0, "members")?
            .try_into()
            .map_err(error::BadJSFragmentInput::BadMembers)?;
        Ok(Self {
            head,
            level,
            boundary,
            checkpoints,
            members,
        })
    }
}

impl TryFrom<JS> for Vec<am::Fragment> {
    type Error = error::BadJSFragments;

    fn try_from(value: JS) -> Result<Self, Self::Error> {
        let value = value
            .0
            .dyn_into::<Array>()
            .map_err(|_| error::BadJSFragments::NotArray)?;
        value
            .iter()
            .enumerate()
            .map(|(i, v)| {
                am::Fragment::try_from(JS(v)).map_err(|e| error::BadJSFragments::BadElem(i, e))
            })
            .collect()
    }
}

#[wasm_bindgen(js_name = "readBundle")]
pub fn read_bundle(bundle: Uint8Array) -> Result<JsValue, error::ReadBundle> {
    let bundle_bytes = bundle.to_vec();
    let bundle = automerge::Bundle::try_from(bundle_bytes.as_slice())
        .map_err(|e| error::ReadBundle(e.to_string()))?;
    let changes = bundle
        .to_changes()
        .map_err(|e| error::ReadBundle(e.to_string()))?;
    let js_changes = changes
        .iter()
        .map(|c| {
            let legacy_change = automerge::ExpandedChange::from(c);
            let serializer = serde_wasm_bindgen::Serializer::json_compatible();
            legacy_change
                .serialize(&serializer)
                .map_err(|e| error::ReadBundle(e.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let result = js_sys::Object::new();
    Reflect::set(
        &result,
        &("changes").into(),
        &js_sys::Array::from_iter(js_changes.iter()).into(),
    )
    .unwrap();

    let deps = bundle.deps().to_vec();
    Reflect::set(&result, &("deps").into(), &JS::from(deps).0).unwrap();
    Ok(result.into())
}

pub mod error {
    use automerge::{AnonymizeError, AutomergeError, ObjType};
    use js_sys::RangeError;
    use wasm_bindgen::JsValue;

    use crate::interop::{
        self,
        error::{BadChangeHash, BadChangeHashes, BadJSChanges, BadUint8Array, GetProp},
    };

    #[derive(Debug, thiserror::Error)]
    #[error(transparent)]
    pub struct Anonymize(#[from] AnonymizeError);

    impl From<Anonymize> for JsValue {
        fn from(error: Anonymize) -> Self {
            RangeError::new(&error.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("could not parse Actor ID as a hex string: {0}")]
    pub struct BadActorId(#[from] hex::FromHexError);

    impl From<BadActorId> for JsValue {
        fn from(s: BadActorId) -> Self {
            RangeError::new(&s.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("could not parse Actor ID as a hex string: {0}")]
    pub struct BadAuthor(#[from] automerge::error::InvalidAuthor);

    impl From<BadAuthor> for JsValue {
        fn from(s: BadAuthor) -> Self {
            RangeError::new(&s.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum ApplyChangesError {
        #[error(transparent)]
        DecodeChanges(#[from] BadJSChanges),
        #[error("error applying changes: {0}")]
        Apply(#[from] AutomergeError),
    }

    impl From<ApplyChangesError> for JsValue {
        fn from(e: ApplyChangesError) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BadFragmentLevelRange {
        #[error("bad fragment level range property: {0}")]
        Prop(#[from] GetProp),
        #[error("fragment level must be a non-negative integer")]
        InvalidNumber,
        #[error("fragment level range start must be a non-negative integer")]
        InvalidStart,
        #[error("fragment level range end must be a non-negative integer")]
        InvalidEnd,
    }

    impl From<BadFragmentLevelRange> for JsValue {
        fn from(e: BadFragmentLevelRange) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Fragments {
        #[error(transparent)]
        BadLevelRange(#[from] BadFragmentLevelRange),
    }

    impl From<Fragments> for JsValue {
        fn from(e: Fragments) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BadJSCommit {
        #[error("bad commit input property: {0}")]
        Prop(#[from] GetProp),
        #[error("bad commit head: {0}")]
        BadHead(BadChangeHash),
        #[error("bad commit parents: {0}")]
        BadParents(BadChangeHashes),
        #[error("bad commit bytes: {0}")]
        BadBytes(BadUint8Array),
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BadJSCommits {
        #[error("commit inputs must be an array")]
        NotArray,
        #[error("bad commit input at index {0}: {1}")]
        BadElem(usize, BadJSCommit),
    }

    #[derive(Debug, thiserror::Error)]
    #[error("attested option must be a boolean")]
    pub struct BadAttestedOption;

    /// An attested document was created, loaded, or updated without a usable author.
    #[derive(Debug, thiserror::Error)]
    pub enum AttestedAuthor {
        #[error(transparent)]
        BadAttested(#[from] BadAttestedOption),
        #[error(transparent)]
        BadAuthor(#[from] BadAuthor),
        #[error("attested documents require an author option")]
        Missing,
        #[error(transparent)]
        Invalid(#[from] automerge::AttestationAuthorError),
    }

    impl From<AttestedAuthor> for JsValue {
        fn from(e: AttestedAuthor) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    impl From<BadAttestedOption> for JsValue {
        fn from(e: BadAttestedOption) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Create {
        #[error(transparent)]
        BadActor(#[from] BadActorId),
        #[error(transparent)]
        AttestedAuthor(#[from] AttestedAuthor),
        /// The configured actor is bound to another author in an attested document.
        #[error(transparent)]
        Actor(#[from] AutomergeError),
    }

    impl From<automerge::AttestationAuthorError> for Create {
        fn from(e: automerge::AttestationAuthorError) -> Self {
            Self::AttestedAuthor(AttestedAuthor::Invalid(e))
        }
    }

    impl From<Create> for JsValue {
        fn from(e: Create) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error(transparent)]
    pub struct NotAttested(#[from] automerge::attestation::error::NotAttested);

    impl From<NotAttested> for JsValue {
        fn from(e: NotAttested) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BadCommitBytes {
        #[error("bad commit bytes: {0}")]
        Load(#[from] automerge::LoadChangeError),
        #[error("commit input head mismatch: expected {expected}, actual {actual}")]
        HeadMismatch { expected: String, actual: String },
        #[error("commit input parents do not match encoded change dependencies")]
        ParentsMismatch,
    }

    #[derive(Debug, thiserror::Error)]
    pub enum AddCommits {
        #[error(transparent)]
        BadInputs(#[from] BadJSCommits),
        #[error(transparent)]
        BadBytes(#[from] BadCommitBytes),
        #[error("error applying commits: {0}")]
        Apply(#[from] AutomergeError),
    }

    impl From<AddCommits> for JsValue {
        fn from(e: AddCommits) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BadJSFragmentInput {
        #[error("bad fragment input property: {0}")]
        Prop(#[from] GetProp),
        #[error("bad fragment head: {0}")]
        BadHead(BadChangeHash),
        #[error("bad fragment level")]
        BadLevel,
        #[error("bad fragment boundary: {0}")]
        BadBoundary(BadChangeHashes),
        #[error("bad fragment checkpoints: {0}")]
        BadCheckpoints(BadChangeHashes),
        #[error("bad fragment members: {0}")]
        BadMembers(BadChangeHashes),
        #[error("bad fragment bytes: {0}")]
        BadBytes(BadUint8Array),
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BadJSFragmentInputs {
        #[error("fragment inputs must be an array")]
        NotArray,
        #[error("bad fragment input at index {0}: {1}")]
        BadElem(usize, BadJSFragmentInput),
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BadJSFragments {
        #[error("fragments must be an array")]
        NotArray,
        #[error("bad fragment at index {0}: {1}")]
        BadElem(usize, BadJSFragmentInput),
    }

    impl From<BadJSFragments> for JsValue {
        fn from(e: BadJSFragments) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum AddFragments {
        #[error(transparent)]
        BadInputs(#[from] BadJSFragmentInputs),
        #[error(transparent)]
        BadBytes(#[from] automerge::InvalidFragmentBytes),
        #[error("error loading fragment bundles: {0}")]
        Load(#[from] AutomergeError),
    }

    impl From<AddFragments> for JsValue {
        fn from(e: AddFragments) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Fork {
        #[error(transparent)]
        BadActor(#[from] BadActorId),
        #[error(transparent)]
        BadAuthor(#[from] BadAuthor),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        BadChangeHashes(#[from] BadChangeHashes),
        #[error(transparent)]
        BadViewPoint(#[from] interop::error::BadViewPoint),
    }

    impl From<Fork> for JsValue {
        fn from(f: Fork) -> Self {
            RangeError::new(&f.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error(transparent)]
    pub struct Merge(#[from] AutomergeError);

    impl From<Merge> for JsValue {
        fn from(e: Merge) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Get {
        #[error("invalid object ID: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error("object not visible")]
        NotVisible,
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error("bad heads: {0}")]
        BadHeads(#[from] interop::error::BadChangeHashes),
        #[error(transparent)]
        BadViewPoint(#[from] interop::error::BadViewPoint),
        #[error(transparent)]
        InvalidProp(#[from] interop::error::InvalidProp),
        #[error(transparent)]
        ExportError(#[from] interop::error::SetProp),
    }

    impl From<Get> for JsValue {
        fn from(e: Get) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Splice {
        #[error("invalid object ID: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        InvalidImport(#[from] interop::error::ImportValue),
        #[error("value at {0} in values to insert was not a primitive")]
        ValueNotPrimitive(usize),
    }

    impl From<Splice> for JsValue {
        fn from(e: Splice) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum UpdateText {
        #[error("invalid object ID: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error("object was not a text object")]
        ObjectNotText,
        #[error("update_text is only availalbe for the string representation of text objects")]
        TextRepNotString,
        #[error("value passed to update_text was not a string")]
        ValueNotString,
    }

    impl From<UpdateText> for JsValue {
        fn from(e: UpdateText) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum UpdateSpans {
        #[error("invalid object ID: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error("object was not a text object")]
        ObjectNotText,
        #[error(transparent)]
        InvalidArgs(#[from] interop::error::InvalidUpdateSpansArgs),
        #[error("update_text is only availalbe for the string representation of text objects")]
        TextRepNotString,
        #[error("invalid config: {0}")]
        BadConfig(#[from] interop::error::ImportUpdateSpansConfig),
    }

    impl From<UpdateSpans> for JsValue {
        fn from(e: UpdateSpans) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Insert {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        InvalidProp(#[from] interop::error::InvalidProp),
        #[error(transparent)]
        InvalidImport(#[from] interop::error::ImportValue),
        #[error(transparent)]
        InvalidValue(#[from] interop::error::InvalidValue),
        #[error(transparent)]
        InvalidDatatype(#[from] crate::value::InvalidDatatype),
    }

    impl From<Insert> for JsValue {
        fn from(e: Insert) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Block {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error("block name must be a string")]
        InvalidName,
        #[error("block parents must be an array of strings")]
        InvalidParents,
        #[error("invalid cursor")]
        InvalidCursor,
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
    }

    impl From<Block> for JsValue {
        fn from(e: Block) -> Self {
            JsValue::from(e.to_string())
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum InsertObject {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error("the value to insert must be an object")]
        ValueNotObject,
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        InvalidProp(#[from] interop::error::InvalidProp),
        #[error(transparent)]
        InvalidValue(#[from] interop::error::InvalidValue),
    }

    impl From<InsertObject> for JsValue {
        fn from(e: InsertObject) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BatchCreateObject {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        InvalidProp(#[from] interop::error::InvalidProp),
        #[error("invalid value")]
        InvalidValue(#[from] interop::error::JsValToHydrate),
    }

    impl From<BatchCreateObject> for JsValue {
        fn from(e: BatchCreateObject) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum InitFromHydrate {
        #[error("value must be a map/object")]
        NotAMap,
        #[error("invalid actor id")]
        BadActorId,
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        InvalidValue(#[from] interop::error::JsValToHydrate),
    }

    impl From<InitFromHydrate> for JsValue {
        fn from(e: InitFromHydrate) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum SpliceHydrate {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error("values must be an array")]
        ValuesNotArray,
        #[error(transparent)]
        InvalidValue(#[from] interop::error::JsValToHydrate),
    }

    impl From<SpliceHydrate> for JsValue {
        fn from(e: SpliceHydrate) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Increment {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        InvalidProp(#[from] interop::error::InvalidProp),
        #[error("value was not numeric")]
        ValueNotNumeric,
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
    }

    impl From<Increment> for JsValue {
        fn from(e: Increment) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum BadSyncMessage {
        #[error("could not decode sync message: {0}")]
        ReadMessage(#[from] automerge::sync::ReadMessageError),
    }

    impl From<BadSyncMessage> for JsValue {
        fn from(e: BadSyncMessage) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum ApplyPatch {
        #[error(transparent)]
        Interop(#[from] interop::error::ApplyPatch),
        #[error(transparent)]
        Export(#[from] interop::error::Export),
        #[error("patch was not an object")]
        NotObjectd,
        #[error("error calling patch callback: {0:?}")]
        PatchCallback(JsValue),
    }

    impl From<ApplyPatch> for JsValue {
        fn from(e: ApplyPatch) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("unable to build patches: {0}")]
    pub struct PopPatches(#[from] interop::error::Export);

    impl From<PopPatches> for JsValue {
        fn from(e: PopPatches) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Diff {
        #[error(transparent)]
        Import(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Export(#[from] interop::error::Export),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error("invalid before view point: {0}")]
        InvalidBefore(interop::error::BadViewPoint),
        #[error("before view point was null or undefined")]
        MissingBefore,
        #[error("invalid after view point: {0}")]
        InvalidAfter(interop::error::BadViewPoint),
        #[error("after view point was null or undefined")]
        MissingAfter,
    }

    impl From<Diff> for JsValue {
        fn from(e: Diff) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Isolate {
        #[error("bad heads: {0}")]
        Heads(#[from] interop::error::BadChangeHashes),
        #[error("no heads specified")]
        NoHeads,
    }

    impl From<Isolate> for JsValue {
        fn from(e: Isolate) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum ViewAt {
        #[error(transparent)]
        Export(#[from] interop::error::Export),
        #[error(transparent)]
        Invalid(#[from] interop::error::BadViewPoint),
        #[error("view point was null or undefined")]
        Missing,
    }

    impl From<ViewAt> for JsValue {
        fn from(e: ViewAt) -> Self {
            JsValue::from(e.to_string())
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Materialize {
        #[error(transparent)]
        Export(#[from] interop::error::Export),
        #[error("invalid object ID: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error("bad view point: {0}")]
        ViewPoint(#[from] interop::error::BadViewPoint),
    }

    impl From<Materialize> for JsValue {
        fn from(e: Materialize) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Cursor {
        //#[error(transparent)]
        //Export(#[from] interop::error::Export),
        #[error("invalid cursor")]
        InvalidCursor,
        #[error("invalid position - must be an index, 'start' or 'end'")]
        InvalidCursorPosition,
        #[error("invalid move - must be 'before' or 'after'")]
        InvalidMoveCursor,
        #[error("cursors only valid on text - obj type: {0}")]
        InvalidObjType(ObjType),
        #[error("invalid object ID: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error("bad view point: {0}")]
        ViewPoint(#[from] interop::error::BadViewPoint),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
    }

    impl From<Cursor> for JsValue {
        fn from(e: Cursor) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error(transparent)]
    pub struct GenerateSyncMessage(#[from] AutomergeError);

    impl From<GenerateSyncMessage> for JsValue {
        fn from(e: GenerateSyncMessage) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum ReceiveSyncMessage {
        #[error(transparent)]
        Decode(#[from] automerge::sync::ReadMessageError),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
    }

    impl From<ReceiveSyncMessage> for JsValue {
        fn from(e: ReceiveSyncMessage) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Load {
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        BadActor(#[from] BadActorId),
        #[error(transparent)]
        AttestedAuthor(#[from] AttestedAuthor),
    }

    impl From<Load> for JsValue {
        fn from(e: Load) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("Unable to read JS change: {0}")]
    pub struct EncodeChange(#[from] serde_json::Error);

    impl From<EncodeChange> for JsValue {
        fn from(e: EncodeChange) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum DecodeChange {
        #[error(transparent)]
        Load(#[from] automerge::LoadChangeError),
        #[error(transparent)]
        Serialize(#[from] serde_wasm_bindgen::Error),
    }

    impl From<DecodeChange> for JsValue {
        fn from(e: DecodeChange) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum Mark {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        Expand(#[from] interop::error::BadExpand),
        #[error("Invalid mark name")]
        InvalidName,
        #[error("Invalid mark value: {0}")]
        ImportValue(#[from] interop::error::ImportValue),
        #[error("start must be a number")]
        InvalidStart,
        #[error("end must be a number")]
        InvalidEnd,
        #[error("range must be an object")]
        InvalidRange,
        #[error(transparent)]
        InvalidDatatype(#[from] crate::value::InvalidDatatype),
    }

    impl From<Mark> for JsValue {
        fn from(e: Mark) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum SplitBlock {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error("the block value must be a map")]
        InvalidArgs,
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        UpdateObject(#[from] automerge::error::UpdateObjectError),
    }

    impl From<SplitBlock> for JsValue {
        fn from(e: SplitBlock) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum UpdateBlock {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error("the updated block args must be a map")]
        InvalidArgs,
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        Update(#[from] automerge::error::UpdateObjectError),
        #[error("invalid value")]
        InvalidValue(#[from] interop::error::JsValToHydrate),
    }

    impl From<UpdateBlock> for JsValue {
        fn from(e: UpdateBlock) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum GetBlock {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        Set(#[from] interop::error::SetProp),
        #[error(transparent)]
        Export(#[from] interop::error::Export),
        #[error(transparent)]
        BadViewPoint(#[from] interop::error::BadViewPoint),
    }

    impl From<GetBlock> for JsValue {
        fn from(e: GetBlock) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum GetSpans {
        #[error("invalid object id: {0}")]
        ImportObj(#[from] interop::error::ImportObj),
        #[error(transparent)]
        BadViewPoint(#[from] interop::error::BadViewPoint),
        #[error(transparent)]
        Export(#[from] interop::error::Export),
        #[error(transparent)]
        Automerge(#[from] AutomergeError),
        #[error(transparent)]
        Set(#[from] interop::error::SetProp),
    }

    impl From<GetSpans> for JsValue {
        fn from(e: GetSpans) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum GetDecodedChangeByHash {
        #[error(transparent)]
        BadChangeHash(#[from] super::interop::error::BadChangeHash),
        #[error(transparent)]
        SerdeWasm(#[from] serde_wasm_bindgen::Error),
    }

    impl From<GetDecodedChangeByHash> for JsValue {
        fn from(e: GetDecodedChangeByHash) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    pub enum SaveBundle {
        #[error(transparent)]
        BadChangeHashes(#[from] interop::error::BadChangeHashes),
        #[error("error creating bundle: {0}")]
        DoBundle(automerge::AutomergeError),
    }

    impl From<SaveBundle> for JsValue {
        fn from(e: SaveBundle) -> Self {
            RangeError::new(&e.to_string()).into()
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("error parsing bundle: {}", 0)]
    pub struct ReadBundle(pub(super) String);

    impl From<ReadBundle> for JsValue {
        fn from(e: ReadBundle) -> Self {
            RangeError::new(&e.0).into()
        }
    }
}
