use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    Approved,
    Edited { input: Box<RawValue> },
    Denied { reason: Option<String> },
    Replied { message: String },
    Expired,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Answered {
    Approved,
    Edited,
    Denied,
    Replied,
    Expired,
}

impl Answered {
    #[must_use]
    pub const fn runs(self) -> bool {
        matches!(self, Self::Approved | Self::Edited)
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Approved => "approved",
            Self::Edited => "edited",
            Self::Denied => "denied",
            Self::Replied => "replied",
            Self::Expired => "expired",
        }
    }
}

impl Answer {
    #[must_use]
    pub const fn answered(&self) -> Answered {
        match self {
            Self::Approved => Answered::Approved,
            Self::Edited { .. } => Answered::Edited,
            Self::Denied { .. } => Answered::Denied,
            Self::Replied { .. } => Answered::Replied,
            Self::Expired => Answered::Expired,
        }
    }
}

#[derive(Clone, Debug)]
pub enum Resumption {
    Run {
        call_id: String,
        input: Box<RawValue>,
        tool: String,
    },
    Answered {
        answer: Answer,
        call_id: String,
        tool: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HoldError {
    Unknown { key: String },
    Answered { key: String, answered: Answered },
    Taken { key: String, call_id: String },
    NotRunning { key: String },
}

impl std::fmt::Display for HoldError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unknown { key } => write!(formatter, "no call is held under `{key}`"),
            Self::Answered { key, answered } => write!(
                formatter,
                "the call held under `{key}` was already answered: {}",
                answered.as_str()
            ),
            Self::Taken { key, call_id } => {
                write!(formatter, "`{key}` already holds call {call_id}")
            }
            Self::NotRunning { key } => {
                write!(formatter, "the call held under `{key}` is not running")
            }
        }
    }
}

impl std::error::Error for HoldError {}
