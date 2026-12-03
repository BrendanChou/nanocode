use std::sync::Arc;

use nanocode_durability::StoreError;
use nanocode_gatelog::{AtRisk, Codec, Session, ThinkingRetention};
use nanocode_gates::{Extract, GateConfig, GateFacts, GateStateStore, Policy, SharedGates, Window};
use nanocode_turnlog::{EffectClass, Effects};

pub const SESSIONS: &str = "NANOCODE_SESSIONS";

pub const GATES: &str = "gates";

pub const MIGRATED: &str = "gates.migrated";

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
    Gates,
    GatesSqlite,
}

impl Sessions {
    pub fn from_env() -> Result<Self, String> {
        let Some(value) = std::env::var_os(SESSIONS) else {
            return Ok(Self::Gates);
        };
        match value.to_str().map(str::trim) {
            Some("gates") => Ok(Self::Gates),
            Some("gates-sqlite") => Ok(Self::GatesSqlite),
            Some("jsonl") => Err(format!(
                "{SESSIONS}=jsonl is gone: sessions live in the local gate file, and the first open moves a JSONL journal's sessions into it; unset {SESSIONS} or set gates or gates-sqlite"
            )),
            _ => Err(format!(
                "{SESSIONS} must be gates or gates-sqlite, not {value:?}"
            )),
        }
    }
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
