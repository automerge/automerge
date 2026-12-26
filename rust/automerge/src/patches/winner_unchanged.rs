//! Encode a winner that is *unchanged* across a transition into patch
//! events.
//!
//! A map property or list element has an unchanged winner when the same
//! op wins on both sides of a transition. Only the winner's identity is fixed: its visible counter
//! total and its conflict state may each have moved, and they may move
//! together. Callers describe what they observed as [`Facts`] and call
//! [`Facts::emit_map`] or [`Facts::emit_list`]; this module decides
//! which events the patch vocabulary needs and writes them. (The private
//! `Encoding::Unchanged` is the narrower case where nothing observable moved
//! at all.)
//!
//! Both diff paths (`iter::map_range`, `iter::list_range`) route unchanged
//! winners here, so the encodings cannot drift apart.

use crate::hydrate::Value;
use crate::types::{ObjId, OpId};

use super::PatchAccumulator;

/// What a caller observed about an unchanged winner at the two endpoints of a
/// transition.
///
/// Only the facts the encoding depends on: whether the register (property
/// or element) held more than one visible candidate at each endpoint, and
/// how the winner's visible counter total moved. The values themselves are
/// supplied at emission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Facts {
    /// Whether the register held more than one visible candidate at each
    /// endpoint.
    pub(crate) conflict: Conflict,
    /// Movement of the winner's visible counter total.
    pub(crate) counter_delta: CounterDelta,
}

/// Whether the register was conflicted before and after the transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Conflict {
    /// There was no conflict before, nor after.
    None,
    /// There was a conflict before, but not after.
    Before,
    /// There was a conflict after, but not before.
    After,
    /// There was a conflict before and after.
    Both,
}

impl Conflict {
    /// Construct a new [`Conflict`] given a `before` and `after` side.
    pub(crate) fn new(before: bool, after: bool) -> Self {
        match (before, after) {
            (true, true) => Self::Both,
            (true, false) => Self::Before,
            (false, true) => Self::After,
            (false, false) => Self::None,
        }
    }

    /// Record the after-side conflict state, replacing what was observed before.
    pub(crate) fn with_after(self, after: bool) -> Self {
        Self::new(matches!(self, Self::Before | Self::Both), after)
    }

    /// Returns `true` if there is an after conflict.
    pub(crate) fn after_conflicted(&self) -> bool {
        matches!(self, Self::After | Self::Both)
    }
}

/// How an unchanged counter winner's visible total moved across a transition.
///
/// A zero delta produces no increment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CounterDelta(Option<i64>);

impl CounterDelta {
    pub(crate) fn new(value: i64) -> Self {
        Self((value != 0).then_some(value))
    }

    fn get(self) -> Option<i64> {
        self.0
    }
}

impl Facts {
    /// `value` must include the counter total.
    pub(crate) fn emit_map(
        self,
        obj: ObjId,
        key: &str,
        id: OpId,
        value: impl FnOnce() -> Value,
        log: &mut PatchAccumulator,
    ) {
        Encoding::new(self).emit_map(obj, key, id, value, log);
    }

    /// `value` must include the counter total.
    pub(crate) fn emit_list(
        self,
        obj: ObjId,
        index: usize,
        id: OpId,
        value: impl FnOnce() -> Value,
        log: &mut PatchAccumulator,
    ) {
        Encoding::new(self).emit_list(obj, index, id, value, log);
    }
}

/// The patch events that express an unchanged winner's transition.
///
/// The vocabulary has no way to clear a conflict flag except by re-putting
/// the value, so a clearing conflict is always `Put` — even for a counter
/// with a nonzero delta, whose final total the put then carries.
#[derive(Debug, PartialEq, Eq)]
enum Encoding {
    /// Nothing observable changed.
    Unchanged,
    /// The conflict cleared: re-put the after-value.
    Put,
    /// The counter total moved and no conflict cleared.
    Increment { delta: i64, conflict_appeared: bool },
    /// Only a conflict appeared.
    ConflictAppeared,
}

impl Encoding {
    /// Resolve facts to an encoding. First match wins:
    ///
    /// | before | after | delta | encoding                                 |
    /// |--------|-------|-------|------------------------------------------|
    /// | yes    | no    | any   | `Put`                                    |
    /// | any    | any   | ≠ 0   | `Increment { delta, conflict_appeared }` |
    /// | no     | yes   | 0     | `ConflictAppeared`                       |
    /// |        |       |       | `Unchanged`                              |
    fn new(
        Facts {
            conflict,
            counter_delta,
        }: Facts,
    ) -> Self {
        match (conflict, counter_delta.get()) {
            (Conflict::None, None) => Encoding::Unchanged,
            (Conflict::None, Some(delta)) => Encoding::Increment {
                delta,
                conflict_appeared: false,
            },
            (Conflict::Before, _) => Encoding::Put,
            (Conflict::After, None) => Encoding::ConflictAppeared,
            (Conflict::After, Some(delta)) => Encoding::Increment {
                delta,
                conflict_appeared: true,
            },
            (Conflict::Both, None) => Encoding::Unchanged,
            (Conflict::Both, Some(delta)) => Encoding::Increment {
                delta,
                conflict_appeared: false,
            },
        }
    }

    fn emit_map(
        self,
        obj: ObjId,
        key: &str,
        id: OpId,
        value: impl FnOnce() -> Value,
        log: &mut PatchAccumulator,
    ) {
        match self {
            Self::Unchanged => {}
            Self::Put => {
                // The conflict cleared, and an unchanged winner already
                // existed, so expose: an object winner's unchanged children
                // emit nothing of their own. `put_map` ignores `expose` for
                // scalars.
                log.put_map(obj, key, value(), id, false, true);
            }
            Self::Increment {
                delta,
                conflict_appeared,
            } => {
                log.increment_map(obj, key, delta, id);
                if conflict_appeared {
                    log.flag_conflict_map(obj, key);
                }
            }
            Self::ConflictAppeared => log.flag_conflict_map(obj, key),
        }
    }

    fn emit_list(
        self,
        obj: ObjId,
        index: usize,
        id: OpId,
        value: impl FnOnce() -> Value,
        log: &mut PatchAccumulator,
    ) {
        match self {
            Self::Unchanged => {}
            Self::Put => {
                // As for the map put: the conflict cleared; expose so an
                // object winner re-emits its children.
                log.put_seq(obj, index, value(), id, false, true);
            }
            Self::Increment {
                delta,
                conflict_appeared,
            } => {
                log.increment_seq(obj, index, delta, id);
                if conflict_appeared {
                    log.flag_conflict_seq(obj, index);
                }
            }
            Self::ConflictAppeared => log.flag_conflict_seq(obj, index),
        }
    }
}

#[cfg(test)]
mod tests;
