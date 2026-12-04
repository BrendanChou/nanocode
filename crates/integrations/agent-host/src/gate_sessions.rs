use std::{path::Path, sync::Arc, time::Duration};

use nanocode_durability::StoreError;
use nanocode_gatelog::{AtRisk, Codec, Dictionary, LEVEL_MIN, Level, Session, ThinkingRetention};
use nanocode_gates::{Extract, GateConfig, GateFacts, GateStateStore, Policy, SharedGates, Window};
use nanocode_turnlog::{EffectClass, Effects};

pub const GATES: &str = "gates.sqlite";

pub const MIGRATED: &str = "gates.sqlite.migrated";

const BUSY: Duration = Duration::from_secs(10);

const RESENT_TURNS: u64 = 1;

const LEVEL: Level = match Level::new(LEVEL_MIN) {
    Some(level) => level,
    None => panic!("the minimum zstd level is a level"),
};

pub(crate) const POLICY: Policy = Policy {
    codec: Codec::Zstd {
        level: LEVEL,
        dictionary: Dictionary::GATELOG_V1,
    },
    at_risk: AtRisk { max: None },
    seen: Window::Turns(RESENT_TURNS),
    thinking: ThinkingRetention::Session,
};

pub async fn home_gates(home: &Path) -> Result<SharedGates, StoreError> {
    std::fs::create_dir_all(home).map_err(|error| StoreError::Backend(error.to_string()))?;
    let host = nanocode_store_sqlite::Sqlite::waiting(
        &home.join(GATES),
        nanocode_store_sqlite::Synchronous::Full,
        BUSY,
    )?;
    Ok(Arc::new(
        nanocode_gatelog::SqlGates::sole(Arc::new(host))
            .await?
            .with_snapshots(),
    ))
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
