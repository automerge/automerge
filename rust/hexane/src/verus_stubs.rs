//! Shims so that Verus proof hints can sit in exec function bodies when
//! the `verus` feature is off.
//!
//! With the feature on, the real macros come from `vstd::prelude`.
//! Without it, these expand to nothing, which is what Verus's own ghost
//! erasure does, so the compiled output is the same either way.

/// No-op stand-in for Verus's `proof!` block.
#[cfg(not(feature = "verus"))]
#[doc(hidden)]
#[allow(unused_macros)]
macro_rules! proof {
    ($($tt:tt)*) => {};
}
