# Verifying hexane with Verus

hexane can be checked with [Verus](https://github.com/verus-lang/verus),
and is written so that it need not be. Verification is the `verus`
feature, off by default: without it, hexane is plain Rust that builds on
stable with no Verus dependency. With it, `cargo verus verify` proves what
the parts that have opted in promise.

```text
nix develop .#verus
cargo verus verify -p hexane --features verus   # from rust/
nix run .#ci-verus                               # the same, plus the plain builds
```

`ci-verus` also checks that the crate tests without the feature and builds
with it under plain rustc, where Verus's macros erase all ghost code.

## Layout

All ghost code (specifications, theorems, lemmas) lives under `src/spec`,
which only `cargo verus` compiles (`#[cfg(all(feature = "verus", verus_only))]`).
It is split four ways, each with one module per part of the crate, so a
part's model, theorems, lemmas and bridge sit at the same path in each:

| Module | Contents | Read it to… |
|---|---|---|
| `spec::model` | the formats and data as mathematics: `spec fn` definitions, each citing the specification it transcribes, and the contracts of the exec functions | review what is promised |
| `spec::property` | the theorems we care about, e.g. that an encoding is unique | review what is proved of the model |
| `spec::lemma` | supporting facts about the model | (not needed for review) |
| `spec::exec` | lemmas that serve the Rust functions: machine integers, slices and shifts as arithmetic | (not needed for review) |
| `spec::trusted` | what is assumed rather than proved | review it whole |

A reviewer reads `model` and `property` (and `trusted`). The Rust stays in
`src` where it was, with its contracts beside it.

## Writing verified code

Exec code is plain Rust. A verified function carries:

* its contract in an attribute, which is erased without the feature:

  ```rust
  #[cfg_attr(feature = "verus", verus_spec(r =>
      requires ...,
      ensures decode_ok(buf@, r),
  ))]
  pub(crate) fn decode(buf: &[u8]) -> Result<(u64, usize), DecodeError> {
  ```

* its proof hints in `proof! { ... }` blocks. Without the feature,
  `proof!` is a no-op macro (`src/verus_stubs.rs`); with it, it is
  Verus's. Ghost variables are declared inside the block that uses them.
  Keep each block to a line or two that calls a named lemma: a
  multi-line `assert forall ... by { ... }` between statements buries
  the code. State the fact the branch relies on as a lemma in
  `spec::exec::<part>`, over the inputs and the loop's position, named
  for the decision it justifies (`lemma_truncated`, `lemma_overlong`,
  `lemma_tenth_one` for the LEB128 decoders), so that the code reads
  as code and a reader can look up why each return is right;

* loop invariants on the loop, gated on `verus_only`, not on the feature:

  ```rust
  #[cfg_attr(verus_only, verus_spec(
      invariant i <= buf.len(), ...,
      decreases 10 - i,
  ))]
  loop { ... }
  ```

  rustc rejects attributes on statements and expressions on stable
  ("custom attributes cannot be applied to statements"), so under plain
  rustc with the feature on the attribute must already be gone. Only
  `cargo verus` sets `verus_only`, and under it the crate enables
  `proc_macro_hygiene` (`#![cfg_attr(verus_only, feature(proc_macro_hygiene))]`
  in `src/lib.rs`; Verus enables `stmt_expr_attributes` itself, and
  naming it again is an error). The same gate goes for `verifier::*`
  attributes (`#[cfg_attr(verus_only, verifier::spinoff_prover)]`);

* a type Verus must know, such as an error type named in a contract,
  carries `#[cfg_attr(feature = "verus", verus_verify)]`.

The `spec` modules are ordinary `verus! { }` files. Exec code imports
from them under the same gate:

```rust
#[cfg(all(feature = "verus", verus_only))]
use crate::spec::{exec::leb128::*, lemma::leb128::*, model::leb128::*, property::leb128::*};
```

## Opting a module in

Code without a contract is not verified: Verus treats it as external.
So new code can be written, reviewed and merged as plain Rust, and
verified later:

1. Write the code and its tests (`cargo test -p hexane`).
2. State what it should do in `spec::model::<part>`, citing the format
   specification where there is one.
3. Add the contract attribute to the function, and run
   `cargo verus verify -p hexane --features verus`.
4. Add the `proof!` hints, invariants and `spec::exec`/`spec::lemma`
   lemmas it needs until it verifies. Theorems worth stating on their
   own go in `spec::property`.

A part can also be modelled before its code is tied to the model:
`spec::model::rle` and `spec::property::rle` prove the RLE format's
uniqueness while `src/rle`'s exec code carries no contracts yet.

## What is verified

| Part | Model | Properties | Exec |
|---|---|---|---|
| LEB128 (`src/leb128_codec.rs`) | `model::leb128` | unique decoding; at most ten bytes | `decode`, `decode_signed` prove `decode_ok` / `decode_signed_ok`. The encoders (`Leb128::encode_*` in `src/codec.rs`) are not yet verified |
| RLE format | `model::rle` | groups are determined by their bytes; canonical groups by their values, so a canonical slab is determined by its values; LEB128 `u64` meets the format's requirements | none yet |

## Roadmap

The `verified-api-only` branch verified all of hexane at once: its exec
code is written in Verus's `verus! { }` syntax throughout, with about
5,000 lines of `requires`/`ensures`, 2,100 `proof { }` blocks, 1,300
`let ghost` bindings and 40 structs with ghost fields, and it changed the
public API where Verus needed it. That branch is the guide for bringing
the rest of hexane in, one reviewable change at a time, each of which:

* moves main's module towards the branch's version only where the proof
  needs the branch's rewrite;
* adds the module's contracts and `proof!` hints;
* adds its `spec` files, sorted into model / property / lemma / exec.

Suggested order, each depending on the ones before:

1. **LEB128 encoders** (`Leb128::encode_*`, `ulebsize`, `lebsize`): the
   branch's `encode`, `encode_signed`, `encoded_len*` in
   `src/leb128_codec.rs`, and its `lemma_bit_width`/`lemma_shl_*` in
   `exec::leb128`. Then automerge's own uses of the `leb128` crate
   (`automerge/src/decoding.rs`, `change.rs`) could share this decoder.
2. **bijou64** (`src/bijou64.rs` on the branch; bijou's own `verus-all`
   proofs are the same model).
3. **RLE exec**: `rle/{dec,enc,writer,read,cut,state,postfix,lift,merge}.rs`.
   Tie the decoder to `model::rle::parses` (the branch's `rle/dec.rs`,
   `valid_slab`, `slab_groups`, `lemma_slab`), then the slab-level
   `lemma_slab_unique` and `lemma_slab_size` (`rle/size.rs`) become
   properties. The branch's `RleOps` trait mixes spec and exec methods;
   keep the exec trait plain and put its spec half in `model::rle`, as
   `RleEncoding` is now.
4. **Bool columns**: `bool_wire.rs`, `bool_enc.rs`, `bool_edit.rs`,
   `bool_unique.rs` (a property: `lemma_bool_slab_unique`).
5. **Indexes**: `fenwick.rs`, `index.rs`, `weights.rs`, `btree.rs`.
   `btree.rs` is the largest (122 proof functions on the branch), and should
   be split.
6. **Cursor and iterators**: `cursor.rs`, `iter_core.rs`, `window.rs`
   (`window`, `past` are model).
7. **Columns and edits**: `column_core.rs`, `edit_core.rs`, `copy.rs`,
   `splices.rs` (mostly model and lemmas), `load_core.rs`, `remap.rs`.
8. **Delta columns**: `delta/*`.
9. **Prefix and accumulator columns**: `prefix_core.rs`,
   `prefix_search.rs`, `verified/sums.rs`, `verified/acc*.rs`.
10. **The public API's contracts**: the branch's `src/verified/*.rs`, whose
    contracts are the API's specification. Its API changes (`Newtype`,
    `Amount`, `AccColumn` split from `PrefixColumn`, the `Codec`,
    `RleValue` and `Shiftable` rewrites, the `V*` traits) are adopted only
    as a step's proof needs them, each argued in its own change. Its
    `client_proof.rs` and `verus-client/` become the acceptance suite of
    the API's specification, and `tests/verified_api.rs` with
    `tests/golden/` come with any API change.

### Things the branch needs that attribute mode handles differently

* **Ghost struct fields** (`Ghost<T>` on about 40 structs, two of them
  public). Prefer a `spec fn` view computed from the exec fields. Where
  ghost state cannot be recomputed, the field is a
  `#[cfg(feature = "verus")]` `Ghost<T>`, set in `proof!`.
* **Traits with spec and proof members** (`RleOps`, `Codec`, `Shiftable`,
  `Slabs`, about 40 in all). Keep the exec trait plain; state its
  obligations in a spec-side trait in `spec::model` (as `RleEncoding`), with
  an impl per type in `spec::property` or `spec::exec`.
* **Ghost parameters** (about 140 exec functions take `Ghost<_>`).
  `verus_spec(... with Ghost(x): Ghost<T>)` is accepted on the callee,
  but with Verus 0.2026.11.02 a call through `proof_with! { Ghost(..) }`
  fails ("in the compiled program, `f` here resolves to `f`, not to `f`
  (declared with `#[verus_spec(with ...)]`)"). Until that works, state
  contracts in terms of the exec arguments, recomputing the ghost value
  with a `spec fn`.
* **Type invariants** (`#[verifier::type_invariant]`, 21 on the branch).
  State them in an `impl` in `spec::model` (an inherent impl may be in any
  module of the crate), as `pub(crate) open spec fn`: a `closed` one is
  opaque to the exec code in other modules, and a `pub open` one may not
  read private fields. The fields it reads must be `pub(crate)`. Exec
  code uses it with `proof! { use_type_invariant(self); }`.
* **`hide(f)` in exec bodies** (the branch uses it to keep Z3's context
  small). In attribute mode it fails, in `proof!` or `proof_decl!` ("this
  Verus builtin header should go at the beginning of the function
  body"). The LEB128 decoders verify without it. Where a proof needs it,
  move that reasoning into a `spec::exec` lemma, which is ordinary
  `verus!` code where `hide` works.
* **Proofs are brittle across Verus releases.** The branch was checked
  with `vstd` 0.0.0-2026-10-25 and this crate pins 2026-11-01. Four of
  the branch's LEB128 lemmas needed an extra assertion each (a product
  with `pow128(0)`, and the bound on a tenth byte). Pin the Verus release
  (flake.nix) and the `vstd` version together, and expect small proof
  repairs when moving either.
* **`trusted.rs`** moves to `spec::trusted`, with exec wrappers marked
  `#[cfg_attr(verus_only, verifier::external_body)]`.

### File-to-layer map of the branch

| Layer | Branch files (`rust/hexane/src`) |
|---|---|
| model | `rle/model.rs` (groups, `canonical`, `parses`), spec fns of `leb128_codec.rs`, `bijou64.rs`, `bool_wire.rs`, `fenwick.rs`, `weights.rs`, `splices.rs`, `window.rs`, `iter_core.rs` (`window`, `past`, `vals_of`), `rle/writer.rs` (`concat`, `slab_bytes`), `rle/lift.rs`, `rle/size.rs` (`heads_bound`), `verified/sums.rs`, `verified/delta/diffs.rs`, and the contracts and open spec fns of `verified/*.rs` |
| property | `rle/unique.rs`, `rle/model.rs::lemma_groups_unique`, `bool_unique.rs`, `leb128_codec.rs::lemma_unique*`, `rle/size.rs::lemma_slab_size`, and the client lemmas of `verified/mod.rs` and `verified/delta.rs` (`lemma_save_unique`, `lemma_encoding`, `lemma_after_edits`, …) |
| lemma | the general lemmas of `rle/model.rs`, `rle/lift.rs`, `rle/postfix.rs`, `iter_core.rs`, `splices.rs`, `fenwick.rs`, `weights.rs`, `verified/sums.rs`, `leb128_codec.rs` |
| exec | the proofs in `btree.rs`, `rle/{dec,cut,state,read,edit,enc,writer,merge}.rs`, `bool_{edit,enc,wire}.rs`, `cursor.rs`, `column_core.rs`, `edit_core.rs`, `copy.rs`, `index.rs`, `load_core.rs`, `merge_walk.rs`, `prefix_core.rs`, `prefix_search.rs`, `delta/*.rs`, `raw/imp.rs`, `verified/**/imp.rs`, `verified/model.rs` |
| trusted | `trusted.rs` |
