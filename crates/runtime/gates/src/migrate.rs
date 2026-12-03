use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nanocode_durability_core::{
    Digest, Fact, FactLog, Intent, Sql, StoreError, StoreFuture, StoredFact,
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
    let session = Session::new(session_id);
    let log = GateFactLog::new(Arc::new(config), session);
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
    let gates = committed.map_or(0, |c| c.head.last);
    Ok(Migrated {
        facts: fact_count,
        gates,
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
            let turn_log = nanocode_turnlog::legacy::open(log_host, session_id).await?;
            let (facts, digests) = turn_log
                .facts_from(
                    0,
                    (Vec::<(u64, StoredFact)>::new(), Vec::<Digest>::new()),
                    |(facts, digests), seq, _state, fact| {
                        facts.push((seq, fact.clone()));
                        for d in nanocode_durability_core::referenced(std::iter::once(fact)) {
                            digests.push(d);
                        }
                    },
                )
                .await?;
            if facts.is_empty() {
                return Ok(());
            }
            let source_turns = facts
                .iter()
                .filter(|(_, f)| matches!(f, Fact::Marker(nanocode_durability_core::Marker::Status { .. })))
                .count() as u64;
            let source_inputs = facts
                .iter()
                .filter(|(_, f)| matches!(f, Fact::Input(_)))
                .count() as u64;
            let blobs = if digests.is_empty() {
                BTreeMap::new()
            } else {
                turn_log
                    .write(move |writing| {
                        Box::pin(async move { writing.blobs(&digests).await })
                    })
                    .await?
            };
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
