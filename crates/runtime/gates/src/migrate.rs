use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nanocode_durability_core::{
    Digest, Fact, FactLog, Input, InputKind, Intent, Marker, Outcome, OwnedFact, Sql, StateSummary,
    StoreError, StoreFuture, StoredFact, TurnStatus, Value,
};
use nanocode_gatelog::{
    AtRisk, Codec, GateStore, LegacyMigrator, Session, SqlGates, ThinkingRetention,
};
use nanocode_tool_host::effects::EffectClass;
use nanocode_turnlog::SqlLog;
use serde_json::value::RawValue;

use crate::extract::Messages;
use crate::{Extract, Extracted, GateConfig, GateFactLog, Intended, Policy, Tools, Window};

struct MigrationExtract(Messages);

impl Extract for MigrationExtract {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        self.0.blocks(response)
    }

    fn response(&self, blocks: &[nanocode_gatelog::Block]) -> Result<Box<RawValue>, String> {
        self.0.response(blocks)
    }

    fn intended(&self, blocks: &[nanocode_gatelog::Block], block: usize) -> Option<Intended> {
        self.0.intended(blocks, block)
    }
}

pub struct Migrated {
    pub facts: u64,
    pub gates: u64,
}

pub fn tool_names(facts: &[(u64, StoredFact)]) -> Vec<String> {
    let mut names = BTreeSet::new();
    for (_, fact) in facts {
        if let Fact::Intent(Intent { tool, .. }) = fact {
            names.insert(tool.clone());
        }
    }
    names.into_iter().collect()
}

pub async fn migrate_facts(
    facts: Vec<(u64, StoredFact)>,
    blobs: BTreeMap<Digest, Box<RawValue>>,
    store: Arc<dyn GateStore + Send + Sync>,
    session_id: &str,
    tools: Arc<dyn Tools>,
) -> Result<Migrated, StoreError> {
    let tools_list = tool_names(&facts);
    let extract: Arc<dyn Extract> = Arc::new(MigrationExtract(Messages::new(tools_list)));

    let config = GateConfig {
        store,
        policy: Policy {
            codec: Codec::Plain,
            seen: Window::Turns(8),
            at_risk: AtRisk { max: None },
            thinking: ThinkingRetention::default(),
        },
        extract,
        tools,
        workspace: None,
    };
    write_facts(Arc::new(config), session_id, facts, blobs).await
}

pub async fn write_facts(
    config: Arc<GateConfig>,
    session_id: &str,
    facts: Vec<(u64, StoredFact)>,
    blobs: BTreeMap<Digest, Box<RawValue>>,
) -> Result<Migrated, StoreError> {
    let session = Session::new(session_id);
    let log = GateFactLog::new(Arc::clone(&config), session.clone());
    let fact_count = facts.len() as u64;
    log.append(
        0,
        Box::new(move |_unseen, sink| {
            for (digest, blob) in &blobs {
                sink.put_blob(digest, blob)?;
            }
            let mut last = 0;
            for (_, fact) in facts {
                last = sink.append(fact)?;
            }
            Ok(last)
        }),
    )
    .await?;
    let committed = log.ack().await.map_err(|e| match e {
        crate::GatesError::Store(e) => e,
        e => StoreError::Backend(e.to_string()),
    })?;
    let gates = match committed {
        Some(c) => c.head.last,
        None if crate::sim::mutated(crate::sim::Mutation::MigrateGatesFromAck) => 0,
        None => config
            .store
            .tip(&session)
            .await?
            .map_or(0, |tip| tip.head.last),
    };
    Ok(Migrated {
        facts: fact_count,
        gates,
    })
}

pub const SEED_TURN: &str = "nanocode-migrated";

pub struct Seed {
    pub session_id: String,
    pub summary: StateSummary,
    pub turn: String,
    pub facts: Vec<OwnedFact<Box<RawValue>>>,
    pub prompted: Vec<OwnedFact<Box<RawValue>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seeded {
    Written,
    Recorded,
}

fn invalid(what: &str, error: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(format!("{what}: {error}"))
}

fn stored(fact: &OwnedFact<Box<RawValue>>) -> StoredFact {
    let mapped: Result<StoredFact, std::convert::Infallible> = fact.try_map(
        |value| Ok(Value::Inline(value.clone())),
        |decision| Ok(decision.clone()),
    );
    match mapped {
        Ok(fact) => fact,
        Err(never) => match never {},
    }
}

fn seed_turn(seed: &Seed) -> Result<Vec<(u64, StoredFact)>, StoreError> {
    let mut turn: Vec<StoredFact> = seed
        .prompted
        .iter()
        .filter(|_| !crate::sim::mutated(crate::sim::Mutation::MigrateTurnsDropped))
        .map(stored)
        .collect();
    if let Some(closing) = turn.pop() {
        turn.extend(seed.facts.iter().map(stored));
        turn.push(closing);
        return Ok((1..).zip(turn).collect());
    }
    let result = serde_json::value::to_raw_value(&serde_json::json!({
        "type": "result",
        "request_id": seed.turn,
        "status": "completed",
    }))
    .map_err(|error| invalid("a seeded turn's result", error))?;
    turn.push(Fact::Marker(Marker::Status {
        turn: seed.turn.clone(),
        status: TurnStatus::Running,
    }));
    turn.extend(seed.facts.iter().map(stored));
    let last = turn.len() as u64;
    turn.push(Fact::Marker(Marker::Status {
        turn: seed.turn.clone(),
        status: TurnStatus::Finished {
            last,
            outcome: Outcome::Completed,
            result,
        },
    }));
    assert!(turn.len() >= 2, "a seeded turn opens and closes");
    Ok((1..).zip(turn).collect())
}

fn seeded(fact: &StoredFact) -> Option<&str> {
    match fact {
        Fact::Input(Input {
            kind: InputKind::Harness,
            value: Value::Inline(value),
            ..
        }) => Some(value.get()),
        Fact::Decision(nanocode_durability_core::Decision::Backend(decision)) => {
            Some(decision.get())
        }
        Fact::ModelOut(nanocode_durability_core::ModelOut {
            response: Value::Inline(response),
            content: None,
            ..
        }) => Some(response.get()),
        _ => None,
    }
}

async fn verified(
    config: &Arc<GateConfig>,
    session_id: &str,
    facts: &[OwnedFact<Box<RawValue>>],
) -> Result<(), StoreError> {
    let log = GateFactLog::new(Arc::clone(config), Session::new(session_id));
    let replay = log.replay().await?;
    let read: Vec<&str> = replay
        .facts
        .iter()
        .filter_map(|(_, fact)| seeded(fact))
        .collect();
    let expected: Vec<StoredFact> = facts.iter().map(stored).collect();
    let wanted: Vec<&str> = expected.iter().filter_map(seeded).collect();
    assert_eq!(
        wanted.len(),
        expected.len(),
        "a seed holds harness inputs, backend decisions and model outputs"
    );
    if read != wanted {
        return Err(StoreError::Backend(format!(
            "session {session_id}'s gate log reads {} seeded inputs back, not the {} it was seeded with",
            read.len(),
            wanted.len()
        )));
    }
    Ok(())
}

pub async fn seed_session(config: Arc<GateConfig>, seed: Seed) -> Result<Seeded, StoreError> {
    let session = Session::new(&seed.session_id);
    let body = serde_json::to_vec(&Some(&seed.summary))
        .map_err(|error| invalid("a migrated session record", error))?;
    if crate::sim::mutated(crate::sim::Mutation::MigrateRecordFirst) {
        config.store.put_record(&session, &body).await?;
    }
    let unwritten = config
        .store
        .tip(&session)
        .await?
        .is_none_or(|tip| tip.head.last == 0);
    let written = !(seed.facts.is_empty() && seed.prompted.is_empty())
        && (unwritten || crate::sim::mutated(crate::sim::Mutation::MigrateReseeded));
    if written {
        write_facts(
            Arc::clone(&config),
            &seed.session_id,
            seed_turn(&seed)?,
            BTreeMap::new(),
        )
        .await?;
    }
    verified(&config, &seed.session_id, &seed.facts).await?;
    config.store.put_record(&session, &body).await?;
    Ok(if written {
        Seeded::Written
    } else {
        Seeded::Recorded
    })
}

struct MigrationTools;

impl Tools for MigrationTools {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::External
    }
}

pub struct PgLegacyMigrator<H: Sql + Send + Sync + ?Sized> {
    host: Arc<H>,
}

impl<H: Sql + Send + Sync + ?Sized> PgLegacyMigrator<H> {
    pub fn new(host: Arc<H>) -> Self {
        Self { host }
    }
}

impl<H: Sql + Send + Sync + ?Sized + 'static> LegacyMigrator for PgLegacyMigrator<H> {
    fn migrate_turn_log<'a>(
        &'a self,
        session_id: &'a str,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let migrated = SqlLog::check(&*self.host).await?;
            let log_host: Arc<dyn nanocode_turnlog::LogHost> =
                Arc::new(SqlLog::new(Arc::clone(&self.host), &migrated));
            let (facts, blobs) =
                nanocode_turnlog::legacy::migration_facts(log_host, session_id).await?;
            if facts.is_empty() {
                return Ok(());
            }
            let source_turns = facts
                .iter()
                .filter(|(_, f)| matches!(f, Fact::Marker(Marker::Status { .. })))
                .count() as u64;
            let source_inputs = facts
                .iter()
                .filter(|(_, f)| matches!(f, Fact::Input(_)))
                .count() as u64;
            let store: Arc<dyn GateStore + Send + Sync> =
                Arc::new(SqlGates::log(Arc::clone(&self.host)).await?);
            let tools: Arc<dyn Tools> = Arc::new(MigrationTools);
            let result = migrate_facts(facts, blobs, store, session_id, tools).await?;
            if result.gates == 0 {
                return Err(StoreError::Backend(format!(
                    "legacy migration of session {session_id} wrote 0 gate records from {} facts ({source_turns} turns, {source_inputs} inputs)",
                    result.facts
                )));
            }
            Ok(())
        })
    }
}
