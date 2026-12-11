//! The Verus specification of hexane, and its proofs.
//!
//! This is ghost code. It is erased from the compiled output and checked
//! by `cargo verus verify -p hexane --features verus`. Exec code is plain
//! Rust: a function that is verified carries its contract in a
//! `#[cfg_attr(feature = "verus", verus_spec(...))]` attribute and its
//! proof hints in `proof! { ... }` blocks, which are empty without the
//! feature. A module that is not yet verified carries neither, and
//! Verus does not look at it. VERIFICATION.md says how to bring one in.
//!
//! # Layout
//!
//! | Module | Contents |
//! |---|---|
//! | [`model`] | the formats and data, as mathematics: `spec fn` definitions, each citing the specification it transcribes |
//! | [`property`] | the theorems about the model that we care about, e.g. that an encoding is unique |
//! | [`lemma`] | facts about the model that the properties and the exec proofs use |
//! | [`exec`] | lemmas that serve the Rust functions: they bridge machine integers and slices to the model |
//! | [`trusted`] | everything that is assumed rather than proved, to be read whole |
//!
//! Each of these has one submodule per part of the crate (`leb128`, `rle`,
//! ...), so a part's model, theorems, lemmas and exec bridge sit at the
//! same path in each.
//!
//! # What is proved
//!
//! See each [`property`] module.
//!
//! # What is trusted
//!
//! Verus, Z3, `vstd`'s specifications of the standard library, and
//! [`trusted`].
#![allow(missing_docs, unreachable_pub, dead_code, clippy::all, clippy::pedantic)]

pub mod exec;
pub mod lemma;
pub mod model;
pub mod property;
pub mod trusted;
