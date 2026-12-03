use std::path::Path;
use std::sync::Arc;

use nanocode_agent::{GateLog, Submission, Submitted, TurnLog, TurnState};
use nanocode_agent_core::input::Prompt;
use nanocode_durability::StoreError;
use nanocode_gatelog::{AtRisk, Codec, GateStore, Session, ThinkingRetention};
use nanocode_gates::{Extract, GateConfig, GateFacts, GateStateStore, Policy, SharedGates, Window};
use nanocode_store_jsonl::LocalGates;
use nanocode_turnlog::{EffectClass, Effects};

pub const SESSIONS: &str = "NANOCODE_SESSIONS";

const GATES: &str = "gates";

const RESENT_TURNS: u64 = 1;

const POLICY: Policy = Policy {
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
}

impl Sessions {
    pub fn from_env() -> Result<Self, String> {
        let Some(value) = std::env::var_os(SESSIONS) else {
            return Ok(Self::Journal);
        };
        match value.to_str().map(str::trim) {
            Some("jsonl") => Ok(Self::Journal),
            Some("gates") => Ok(Self::Gates),
            _ => Err(format!("{SESSIONS} must be jsonl or gates, not {value:?}")),
        }
    }
}

pub fn unserved(what: &str) -> String {
    format!(
        "{what} needs the JSONL journal, and {SESSIONS}=gates sessions keep only their gate log"
    )
}

struct Builtin(Effects);

impl nanocode_gates::Tools for Builtin {
    fn effect(&self, tool: &str) -> EffectClass {
        self.0.of(tool)
    }
}

#[derive(Clone)]
pub struct GateLogs {
    gates: Arc<LocalGates>,
    facts: Arc<GateFacts>,
}

impl GateLogs {
    pub async fn holds(&self, session_id: &str) -> Result<bool, StoreError> {
        Ok(self.gates.tip(&Session::new(session_id)).await?.is_some())
    }

    pub async fn turns(&self, session_id: &str) -> Result<GateLog, StoreError> {
        GateLog::open(self.facts.log(session_id), session_id).await
    }
}

pub async fn begin_turn(turns: &GateLog, prompt: &str) -> Result<String, StoreError> {
    let id = nanocode_platform::uuid_v7().to_string();
    let submission = Submission {
        request_id: id.clone(),
        prompt: Prompt::new(prompt),
        hand: None,
        metadata: serde_json::value::to_raw_value(&serde_json::Map::new())
            .map_err(|error| StoreError::NotCommitted(error.to_string()))?,
    };
    match turns.submit(&submission).await? {
        Submitted::Accepted { .. } => {}
        answer => {
            return Err(StoreError::NotCommitted(format!(
                "the gate log refused turn {id}: {answer:?}"
            )));
        }
    }
    match TurnLog::start(turns, &id).await? {
        Some(_) => Ok(id),
        None => Err(StoreError::NotCommitted(format!(
            "the gate log did not start turn {id}"
        ))),
    }
}

pub async fn finish_turn(turns: &GateLog, id: &str, state: TurnState) -> Result<(), StoreError> {
    match TurnLog::finish(turns, id, state, &serde_json::Map::new()).await? {
        Some(_) => Ok(()),
        None => Err(StoreError::NotCommitted(format!(
            "the gate log did not finish turn {id}"
        ))),
    }
}

pub fn gate_sessions(
    home: &Path,
    extract: Arc<dyn Extract>,
) -> Result<(GateStateStore, GateLogs), StoreError> {
    let gates = Arc::new(LocalGates::open(&home.join(GATES))?);
    let facts = Arc::new(GateFacts::new(GateConfig {
        store: Arc::clone(&gates) as SharedGates,
        policy: POLICY,
        extract,
        tools: Arc::new(Builtin(Effects::builtin())),
        workspace: None,
    }));
    Ok((
        GateStateStore::new(Arc::clone(&facts)),
        GateLogs { gates, facts },
    ))
}
