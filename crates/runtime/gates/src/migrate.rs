use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nanocode_durability_core::{
    BlockRef, Digest, Fact, FactLog, Input, InputKind, Intent, IntentTarget, Marker, Outcome,
    OwnedFact, Sql, StateSummary, StoreError, StoreFuture, StoredFact, TurnStatus, Value,
};
use nanocode_gatelog::{
    AtRisk, Codec, GateStore, LegacyMigrator, Session, SqlGates, ThinkingRetention,
};
use nanocode_tool_host::effects::EffectClass;
use nanocode_turnlog::legacy_read::SqlLog;
use serde_json::value::RawValue;

use crate::extract::Messages;
use crate::{Extract, Extracted, GateConfig, GateFactLog, Intended, Policy, Tools, Used, Window};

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

    fn native(&self, blocks: &[nanocode_gatelog::Block], block: usize) -> Option<Used> {
        self.0.native(blocks, block)
    }

    fn tools(&self) -> Option<&[String]> {
        self.0.tools()
    }

    fn unlisted(
        &self,
        id: &str,
        tool: &str,
        input: &[u8],
    ) -> Result<nanocode_gatelog::Block, String> {
        self.0.unlisted(id, tool, input)
    }

    fn unlisted_arguments(&self, native: &[u8]) -> Result<Vec<u8>, String> {
        self.0.unlisted_arguments(native)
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
    let tabled = nanocode_gatelog::formats::writable() >= nanocode_gatelog::formats::VERSION
        || crate::sim::mutated(crate::sim::Mutation::MigrateToolsIndexed);
    let tools_list = if tabled {
        tool_names(&facts)
    } else {
        Vec::new()
    };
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
    let log = GateFactLog::new(config, session.clone());
    appended(
        &log,
        &session,
        0,
        facts.into_iter().map(|(_, fact)| fact).collect(),
        blobs,
    )
    .await
}

async fn appended(
    log: &GateFactLog,
    session: &Session,
    after: u64,
    facts: Vec<StoredFact>,
    blobs: BTreeMap<Digest, Box<RawValue>>,
) -> Result<Migrated, StoreError> {
    let fact_count = facts.len() as u64;
    log.append(
        after,
        Box::new(move |_unseen, sink| {
            for (digest, blob) in &blobs {
                sink.put_blob(digest, blob)?;
            }
            let mut last = after;
            for fact in facts {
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
        None => log
            .config
            .store
            .tip(session)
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
    pub unfinished: Vec<OwnedFact<Box<RawValue>>>,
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

fn rebased(fact: &OwnedFact<Box<RawValue>>, offset: u64) -> StoredFact {
    match stored(fact) {
        Fact::Intent(Intent {
            turn,
            call_id,
            tool,
            target: IntentTarget::ToolUse(BlockRef { model_out, block }),
        }) => Fact::Intent(Intent {
            turn,
            call_id,
            tool,
            target: IntentTarget::ToolUse(BlockRef {
                model_out: model_out + offset,
                block,
            }),
        }),
        fact => fact,
    }
}

fn unfinished_turn(seed: &Seed, offset: u64) -> Result<Vec<StoredFact>, StoreError> {
    if crate::sim::mutated(crate::sim::Mutation::MigrateUnfinishedDropped) {
        return Ok(Vec::new());
    }
    let mut turn: Vec<StoredFact> = seed
        .unfinished
        .iter()
        .map(|fact| rebased(fact, offset))
        .collect();
    if let Some(open) = unfinished_id(seed)
        && crate::sim::mutated(crate::sim::Mutation::MigrateUnfinishedSettled)
    {
        let result = serde_json::value::to_raw_value(&serde_json::json!({
            "type": "result",
            "request_id": open,
            "status": "completed",
        }))
        .map_err(|error| invalid("a seeded turn's result", error))?;
        turn.push(Fact::Marker(Marker::Status {
            turn: open.to_owned(),
            status: TurnStatus::Finished {
                last: offset + turn.len() as u64,
                outcome: Outcome::Completed,
                cost_usd: None,
                result,
            },
        }));
    }
    Ok(turn)
}

fn unfinished_id(seed: &Seed) -> Option<&str> {
    match seed.unfinished.first() {
        Some(Fact::Marker(Marker::Status { turn, .. })) => Some(turn),
        _ => None,
    }
}

fn same(held: &StoredFact, written: &StoredFact) -> bool {
    match (held, written) {
        (Fact::ModelOut(held), Fact::ModelOut(written)) => held.turn == written.turn,
        (Fact::Intent(held), Fact::Intent(written)) => held.call_id == written.call_id,
        (Fact::EffectResult(held), Fact::EffectResult(written)) => held.call_id == written.call_id,
        (Fact::Input(held), Fact::Input(written)) if written.kind != InputKind::Harness => {
            held.turn == written.turn && held.kind == written.kind
        }
        (held, written) => seeded(held).is_some() && seeded(held) == seeded(written),
    }
}

fn synthetic(held: &StoredFact, written: &[(u64, StoredFact)]) -> bool {
    let Fact::EffectResult(held) = held else {
        return false;
    };
    !written.iter().any(
        |(_, fact)| matches!(fact, Fact::EffectResult(result) if result.call_id == held.call_id),
    )
}

fn remapped(fact: &StoredFact, seqs: &BTreeMap<u64, u64>) -> Result<StoredFact, StoreError> {
    let Fact::Intent(Intent {
        turn,
        call_id,
        tool,
        target: IntentTarget::ToolUse(BlockRef { model_out, block }),
    }) = fact
    else {
        return Ok(fact.clone());
    };
    let model_out = *seqs.get(model_out).ok_or_else(|| {
        StoreError::Backend(format!(
            "a resumed unfinished turn's call {call_id} names a model output the log does not hold"
        ))
    })?;
    Ok(Fact::Intent(Intent {
        turn: turn.clone(),
        call_id: call_id.clone(),
        tool: tool.clone(),
        target: IntentTarget::ToolUse(BlockRef {
            model_out,
            block: *block,
        }),
    }))
}

async fn resumed(config: &Arc<GateConfig>, seed: &Seed) -> Result<bool, StoreError> {
    let Some(open) = unfinished_id(seed) else {
        return Ok(false);
    };
    let session = Session::new(&seed.session_id);
    let log = GateFactLog::new(Arc::clone(config), session.clone());
    let replay = log.replay().await?;
    let prompted = replay.facts.iter().position(|(_, fact)| {
        matches!(fact, Fact::Input(Input { turn, kind: InputKind::Prompt, .. }) if turn == open)
    });
    let last = log.last();
    if prompted.is_some() && crate::sim::mutated(crate::sim::Mutation::MigratePartialUnresumed) {
        return Ok(false);
    }
    let Some(prompted) = prompted else {
        let mut turn = unfinished_turn(seed, last)?;
        if turn.is_empty() {
            return Ok(false);
        }
        let rest = turn.split_off(opening(&turn));
        let after = last + turn.len() as u64;
        appended(&log, &session, last, turn, BTreeMap::new()).await?;
        if !rest.is_empty() {
            appended(&log, &session, after, rest, BTreeMap::new()).await?;
        }
        return Ok(true);
    };
    let written: Vec<(u64, StoredFact)> = (1..)
        .zip(unfinished_turn(seed, 0)?)
        .filter(|(_, fact)| !matches!(fact, Fact::Marker(Marker::Status { .. })))
        .collect();
    let held = &replay.facts[prompted..];
    let mut seqs = BTreeMap::new();
    let mut at = 0;
    let mut kept = 0;
    for (written_at, fact) in &written {
        while held
            .get(at)
            .is_some_and(|(_, held)| !same(held, fact) && synthetic(held, &written[kept..]))
        {
            at += 1;
        }
        let Some((seq, _)) = held.get(at).filter(|(_, held)| same(held, fact)) else {
            break;
        };
        seqs.insert(*written_at, *seq);
        at += 1;
        kept += 1;
    }
    if kept == written.len() {
        return Ok(false);
    }
    let mut next = last + 1;
    for (written_at, _) in &written[kept..] {
        seqs.insert(*written_at, next);
        next += 1;
    }
    let rest = written[kept..]
        .iter()
        .map(|(_, fact)| remapped(fact, &seqs))
        .collect::<Result<Vec<_>, _>>()?;
    appended(&log, &session, last, rest, BTreeMap::new()).await?;
    Ok(true)
}

fn opening(turn: &[StoredFact]) -> usize {
    turn.iter()
        .take_while(|fact| {
            matches!(
                fact,
                Fact::Marker(Marker::Status { .. })
                    | Fact::Input(Input {
                        kind: InputKind::Prompt,
                        ..
                    })
            )
        })
        .count()
}

fn settled_turn(seed: &Seed) -> Result<Vec<StoredFact>, StoreError> {
    let mut turn: Vec<StoredFact> = seed
        .prompted
        .iter()
        .filter(|_| !crate::sim::mutated(crate::sim::Mutation::MigrateTurnsDropped))
        .map(stored)
        .collect();
    if let Some(closing) = turn.pop() {
        turn.extend(seed.facts.iter().map(stored));
        turn.push(closing);
        return Ok(turn);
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
            cost_usd: None,
            result,
        },
    }));
    assert!(turn.len() >= 2, "a seeded turn opens and closes");
    Ok(turn)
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

fn kept(
    extract: &dyn Extract,
    fact: &OwnedFact<Box<RawValue>>,
) -> Result<OwnedFact<Box<RawValue>>, StoreError> {
    let Fact::ModelOut(out) = fact else {
        return Ok(fact.clone());
    };
    let blocks = extract
        .blocks(&out.response)
        .map_err(|error| invalid("a seeded model output", error))?
        .blocks;
    Ok(Fact::ModelOut(nanocode_durability_core::ModelOut {
        turn: out.turn.clone(),
        response: extract
            .response(&blocks)
            .map_err(|error| invalid("a seeded model output", error))?,
        content: out.content.clone(),
        duration_ns: None,
        attempt: None,
        time_to_first_event_ns: None,
        time_to_first_output_ns: None,
        replayed: false,
    }))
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
    let written =
        !(seed.facts.is_empty() && seed.prompted.is_empty() && seed.unfinished.is_empty())
            && (unwritten || crate::sim::mutated(crate::sim::Mutation::MigrateReseeded));
    if written {
        let mut turns = settled_turn(&seed)?;
        let offset = turns.len() as u64;
        let unfinished = unfinished_turn(&seed, offset)?;
        turns.extend_from_slice(&unfinished[..opening(&unfinished)]);
        let log = GateFactLog::new(Arc::clone(&config), session.clone());
        appended(&log, &session, 0, turns, BTreeMap::new()).await?;
    }
    let resumed = resumed(&config, &seed).await?;
    let written = written || resumed;
    let seeded = seed
        .facts
        .iter()
        .chain(&seed.unfinished)
        .filter(|fact| seeded(&stored(fact)).is_some())
        .map(|fact| kept(&*config.extract, fact))
        .collect::<Result<Vec<_>, _>>()?;
    verified(&config, &seed.session_id, &seeded).await?;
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
            let log_host: Arc<dyn nanocode_turnlog::legacy_read::LogHost> =
                Arc::new(SqlLog::new(Arc::clone(&self.host), &migrated));
            let (facts, blobs) =
                nanocode_turnlog::legacy_read::migration_facts(log_host, session_id).await?;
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
