mod patch;
mod patch_accumulator;
mod patch_builder;
pub(crate) mod winner_unchanged;

pub(crate) use patch_accumulator::{Event, PatchAccumulator};
pub(crate) use patch_builder::PatchBuilder;

pub use patch::{Patch, PatchAction};
