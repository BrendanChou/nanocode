//! Portable turn-log type definitions shared across the tool and log stacks.
//!
//! These types live here (a leaf crate) so that both `nanocode-turnlog` and
//! `nanocode-tool-host` can reach them without creating a circular dependency.

mod effect;
mod hold;
mod wake;

pub use effect::EffectClass;
pub use hold::{Answer, Answered, HoldError, Resumption};
pub use wake::{ArmedWake, Trigger, Unfit, Wake};
