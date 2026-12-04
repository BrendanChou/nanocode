use serde::{Deserialize, Serialize};

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EffectClass {
    #[default]
    External,
    Idempotent,
    None,
}

impl EffectClass {
    #[must_use]
    pub const fn mcp(read_only: bool, resumable: bool) -> Self {
        match (read_only, resumable) {
            (true, _) => Self::None,
            (false, true) => Self::Idempotent,
            (false, false) => Self::External,
        }
    }

    #[must_use]
    pub const fn needs_row(self) -> bool {
        matches!(self, Self::External)
    }
}
