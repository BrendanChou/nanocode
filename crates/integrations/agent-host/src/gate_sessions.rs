use std::sync::Arc;

use nanocode_durability::StoreError;
use nanocode_gatelog::{AtRisk, Codec, Session, ThinkingRetention};
use nanocode_gates::{Extract, GateConfig, GateFacts, GateStateStore, Policy, SharedGates, Window};
use nanocode_turnlog::{EffectClass, Effects};

pub const SESSIONS: &str = "NANOCODE_SESSIONS";

const RESENT_TURNS: u64 = 1;

pub(crate) const POLICY: Policy = Policy {
    codec: Codec::Plain,
    at_risk: AtRisk { max: None },
    seen: Window::Turns(RESENT_TURNS),
    thinking: ThinkingRetention::Session,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Sessions {
    #[default]
    Journal,
    Gates,
    GatesSqlite,
}

impl Sessions {
    #[must_use]
    pub const fn gates(self) -> bool {
        matches!(self, Self::Gates | Self::GatesSqlite)
    }

    pub fn from_env() -> Result<Self, String> {
        let Some(value) = std::env::var_os(SESSIONS) else {
            return Ok(Self::Journal);
        };
        match value.to_str().map(str::trim) {
            Some("jsonl") => Ok(Self::Journal),
            Some("gates") => Ok(Self::Gates),
            Some("gates-sqlite") => Ok(Self::GatesSqlite),
            _ => Err(format!(
                "{SESSIONS} must be jsonl, gates or gates-sqlite, not {value:?}"
            )),
        }
    }
}

pub fn unserved(what: &str) -> String {
    format!(
        "{what} needs the JSONL journal, and {SESSIONS}=gates sessions keep only their gate log"
    )
}

pub(crate) struct Builtin(pub(crate) Effects);

impl nanocode_gates::Tools for Builtin {
    fn effect(&self, tool: &str) -> EffectClass {
        self.0.of(tool)
    }
}

#[derive(Clone)]
pub struct GateLogs {
    gates: SharedGates,
    facts: Arc<GateFacts>,
}

impl GateLogs {
    pub async fn holds(&self, session_id: &str) -> Result<bool, StoreError> {
        Ok(self.gates.tip(&Session::new(session_id)).await?.is_some())
    }

    #[must_use]
    pub const fn facts(&self) -> &Arc<GateFacts> {
        &self.facts
    }
}

pub fn gate_sessions(gates: SharedGates, extract: Arc<dyn Extract>) -> (GateStateStore, GateLogs) {
    let facts = Arc::new(GateFacts::new(GateConfig {
        store: Arc::clone(&gates),
        policy: POLICY,
        extract,
        tools: Arc::new(Builtin(Effects::builtin())),
        workspace: None,
    }));
    (
        GateStateStore::new(Arc::clone(&facts)),
        GateLogs { gates, facts },
    )
}
