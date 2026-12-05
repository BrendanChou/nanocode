use std::sync::Arc;

use nanocode::turnlog::{Policy, thread_scope_sim};
use nanocode_digest::blake3;
use nanocode_durability_core::{Decision, Fact, StateStore};
use nanocode_sync::Budget;
use nanocode_turnlog::{
    Formats, Layout, LogHost, MemoryLog, Release, StoredCheckpoint, sim as log_sim,
};
use serde_json::{Value, json};

use super::{Family, run};
use crate::memory::{self, Model, Reopen};

pub(super) const FAMILY: Family = Family {
    name: "claude_state",
    versions,
    write,
    read,
};

/// The turn log layout model_out_refs, which only a Claude writer adds: model outputs that name
/// their response record instead of carrying it, written by the newest Claude format into an
/// indexed fold. The layout family leaves it to this one.
pub(super) const REFS: Family = Family {
    name: "claude_model_out_refs",
    versions: refs_versions,
    write: refs_write,
    read: refs_read,
};

const THREAD: &str = "golden-claude";
const TURNS: u64 = 6;
const REOPEN_AT: u64 = 3;
const ROUNDS: u64 = 2;
const BLOB_BYTES: (usize, usize) = (64, 512);
const SEED: u64 = 7;
const BUDGET_BYTES: u64 = 64 << 20;
/// Tight enough that the writer indexes its fold, which a model output by reference needs.
const REFS_BUDGET_BYTES: u64 = 1 << 20;
const REFS_VERSION: &str = "1";
const SCOPES: &str = "scopes";
const CHECKPOINTS: &str = "checkpoints";
const TEMP: &str = "$TMPDIR";
const READER_REQUESTS: u64 = 1 << 20;
const INSTRUCTIONS_UPDATED: &str = "A section of your instructions was updated:";

pub(super) fn versions() -> Vec<String> {
    nanocode::claude::formats::releases()
        .into_iter()
        .filter(|(_, release)| release.is_some())
        .map(|(format, _)| format.to_string())
        .collect()
}

fn failed(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// How the writer runs to write a version: 1 is the default writer; 2 releases the newer
/// formats (code call pages); 3 adds a memory budget, under which the writer indexes its fold.
/// The mock model calls a direct tool, never Code Mode, so 2 writes no code call pages and its
/// fixture holds the same bytes as 1.
pub(super) fn writer(version: &str) -> Result<(bool, bool), String> {
    match version {
        "1" => Ok((false, false)),
        "2" => Ok((true, false)),
        "3" => Ok((true, true)),
        other => Err(format!("no writer writes claude_state {other}")),
    }
}

fn model() -> Model {
    Model::sized(
        &memory::BACKENDS[0],
        ROUNDS,
        BLOB_BYTES.0,
        BLOB_BYTES.1,
        SEED,
    )
}

pub(super) async fn opened(host: Arc<MemoryLog>) -> Result<Arc<nanocode::turnlog::OneLog>, String> {
    let host: Arc<dyn LogHost> = host;
    thread_scope_sim::open(host, THREAD, Policy::default())
        .await
        .map_err(|error| format!("the log does not open: {error}"))
}

pub(super) async fn flushed(log: Arc<nanocode::turnlog::OneLog>) -> Result<(), String> {
    let mut store = log.store();
    store
        .flush()
        .await
        .map_err(|error| format!("the log does not flush: {error}"))
}

async fn written(budget: Option<u64>) -> Result<Vec<u8>, String> {
    let host = Arc::new(MemoryLog::new());
    let log = opened(Arc::clone(&host)).await?;
    let model = Arc::new(model());
    let store = nanocode::session_store(log.store()).map_err(failed)?;
    let store = match budget {
        Some(bytes) => store.with_memory_budget(Budget::bounded(bytes)),
        None => store,
    };
    let runtime = memory::claude_runtime(&model, Some(store), memory::tools())?;
    let mut agent = Some(memory::claude_spawn(&runtime, true).await?);
    for turn in 0..TURNS {
        if turn == REOPEN_AT {
            memory::close(agent.take()).await;
            agent = Some(memory::reopen(&runtime, None, Reopen::Open).await?);
        }
        model.begin(turn);
        memory::prompt(agent.as_ref().ok_or("no agent")?, turn).await?;
    }
    memory::close(agent.take()).await;
    drop(runtime.shutdown().await);
    flushed(log).await?;
    image_bytes(&host)
}

/// A log's rows and checkpoints, as a golden fixture holds them.
pub(super) fn image_bytes(host: &MemoryLog) -> Result<Vec<u8>, String> {
    let (scopes, checkpoints) = host.image();
    let checkpoints: Vec<Value> = checkpoints
        .into_iter()
        .map(|(scope, saved)| json!([scope, saved.seq, saved.version, saved.body]))
        .collect();
    let mut bytes = serde_json::to_vec_pretty(&json!({SCOPES: scopes, CHECKPOINTS: checkpoints}))
        .map_err(failed)?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn write(version: &str) -> Result<Vec<u8>, String> {
    let (released, budgeted) = writer(version)?;
    nanocode::claude::sim::release_formats(released);
    let fixture = run(
        "golden claude_state write",
        written(budgeted.then_some(BUDGET_BYTES)),
    );
    nanocode::claude::sim::release_formats(false);
    fixture
}

pub(super) fn imaged(bytes: &[u8]) -> Result<MemoryLog, String> {
    let stored: Value = serde_json::from_slice(bytes).map_err(failed)?;
    let scopes: Vec<(String, Vec<(u64, String)>)> =
        serde_json::from_value(stored[SCOPES].clone()).map_err(failed)?;
    let checkpoints: Vec<(String, u64, String, String)> =
        serde_json::from_value(stored[CHECKPOINTS].clone()).map_err(failed)?;
    let checkpoints = checkpoints
        .into_iter()
        .map(|(scope, seq, version, body)| (scope, StoredCheckpoint { seq, version, body }))
        .collect();
    Ok(MemoryLog::imaged(scopes, checkpoints))
}

pub(super) fn unupdated(mut messages: Value) -> Value {
    if let Value::Array(listed) = &mut messages {
        listed.retain(|message| !message.to_string().contains(INSTRUCTIONS_UPDATED));
    }
    messages
}

fn digest(bytes: &[u8]) -> String {
    blake3(bytes).to_hex().as_str().to_owned()
}

pub(super) fn decision_tag(fact: &nanocode_durability_core::StoredFact) -> Option<String> {
    let Fact::Decision(Decision::Backend(decision)) = fact else {
        return None;
    };
    let value: Value = serde_json::from_str(decision.get()).ok()?;
    match value {
        Value::String(tag) => Some(tag),
        Value::Object(fields) => fields.keys().next().cloned(),
        _ => None,
    }
}

pub(super) fn block_types(message: &Value) -> String {
    match &message["content"] {
        Value::String(_) => "text".to_owned(),
        Value::Array(blocks) => blocks
            .iter()
            .map(|block| block["type"].as_str().unwrap_or("?").to_owned())
            .collect::<Vec<_>>()
            .join(","),
        _ => "?".to_owned(),
    }
}

async fn seen(bytes: &[u8]) -> Result<String, String> {
    let host = Arc::new(imaged(bytes)?);
    let log = opened(host).await?;
    let (facts, mut decisions) = log
        .read(|fold| {
            let mut count = 0_u64;
            let mut tags = Vec::new();
            for (_, fact) in fold.facts() {
                count += 1;
                tags.extend(decision_tag(fact));
            }
            (count, tags)
        })
        .await;
    decisions.sort();
    decisions.dedup();
    let model = Arc::new(model().keeping().numbered_from(READER_REQUESTS));
    let store = nanocode::session_store(log.store()).map_err(failed)?;
    let runtime = memory::claude_runtime(&model, Some(store), memory::tools())?;
    let agent = memory::reopen(&runtime, None, Reopen::Open).await?;
    model.begin(TURNS);
    memory::prompt(&agent, TURNS).await?;
    memory::close(Some(agent)).await;
    drop(runtime.shutdown().await);
    drop(log);
    let bodies = model.kept();
    let first = bodies.first().ok_or("the reopened agent sent no request")?;
    let temp = std::env::temp_dir().display().to_string();
    let text = String::from_utf8_lossy(first).replace(&temp, TEMP);
    let body: Value = serde_json::from_str(&text).map_err(failed)?;
    let messages = unupdated(crate::claudefacts::normalized(body["messages"].clone()));
    let listed = messages.as_array().ok_or("the request has no messages")?;
    let mut lines = vec![
        format!("facts {facts}"),
        format!("decisions {}", decisions.join(" ")),
        format!("requests {}", bodies.len()),
    ];
    for (at, message) in listed.iter().enumerate() {
        lines.push(format!(
            "message {at} {} {}",
            message["role"].as_str().unwrap_or("?"),
            block_types(message)
        ));
    }
    lines.push(format!(
        "messages {} {}",
        listed.len(),
        digest(serde_json::to_string(&messages).map_err(failed)?.as_bytes())
    ));
    Ok(lines.join("\n") + "\n")
}

fn read(_version: &str, bytes: &[u8]) -> Result<String, String> {
    run("golden claude_state migrate", migrated(bytes))?;
    run("golden claude_state read", seen(bytes))
}

fn refs_versions() -> Vec<String> {
    Formats::layouts()
        .into_iter()
        .filter(|(layout, release)| {
            *layout == Layout::ModelOutRefs && *release != Release::Unreleased
        })
        .map(|_| REFS_VERSION.to_owned())
        .collect()
}

/// How many model outputs in a fixture's fold name their content instead of carrying it.
async fn referenced(bytes: &[u8]) -> Result<u64, String> {
    let log = opened(Arc::new(imaged(bytes)?)).await?;
    let count = log
        .read(|fold| {
            fold.facts()
                .filter(|(_, fact)| matches!(fact, Fact::ModelOut(out) if out.content.is_some()))
                .count() as u64
        })
        .await;
    drop(log);
    Ok(count)
}

fn refs_write(version: &str) -> Result<Vec<u8>, String> {
    if version != REFS_VERSION {
        return Err(format!("no writer writes claude_model_out_refs {version}"));
    }
    nanocode::claude::sim::release_formats(true);
    log_sim::release_model_out_refs(true);
    let fixture = run(
        "golden claude_model_out_refs write",
        written(Some(REFS_BUDGET_BYTES)),
    );
    log_sim::release_model_out_refs(false);
    nanocode::claude::sim::release_formats(false);
    let fixture = fixture?;
    let count = run("golden claude_model_out_refs count", referenced(&fixture))?;
    if count == 0 {
        return Err("the writer named no model output by reference".to_owned());
    }
    Ok(fixture)
}

fn refs_read(_version: &str, bytes: &[u8]) -> Result<String, String> {
    run("golden claude_model_out_refs migrate", migrated(bytes))?;
    let count = run("golden claude_model_out_refs count", referenced(bytes))?;
    let seen = run("golden claude_model_out_refs read", seen(bytes))?;
    Ok(format!("referenced {count}\n{seen}"))
}

struct MigrationTools;

impl nanocode_gates::Tools for MigrationTools {
    fn effect(&self, _tool: &str) -> nanocode_tool_host::effects::EffectClass {
        nanocode_tool_host::effects::EffectClass::External
    }
}

async fn gate_records(
    facts: Vec<(u64, nanocode_durability_core::StoredFact)>,
    blobs: std::collections::BTreeMap<
        nanocode_durability_core::Digest,
        Box<serde_json::value::RawValue>,
    >,
) -> Result<u64, String> {
    gate_records_in(Arc::new(nanocode_gatelog::MemoryGates::new()), facts, blobs).await
}

async fn gate_records_in(
    store: Arc<dyn nanocode_gatelog::GateStore + Send + Sync>,
    facts: Vec<(u64, nanocode_durability_core::StoredFact)>,
    blobs: std::collections::BTreeMap<
        nanocode_durability_core::Digest,
        Box<serde_json::value::RawValue>,
    >,
) -> Result<u64, String> {
    nanocode_gates::migrate::migrate_facts(facts, blobs, store, THREAD, Arc::new(MigrationTools))
        .await
        .map(|migrated| migrated.gates)
        .map_err(failed)
}

async fn migrated_tools(
    store: Arc<dyn nanocode_gatelog::GateStore + Send + Sync>,
    listed: Vec<String>,
) -> Result<Vec<String>, String> {
    let extract = nanocode::claude::durability::ClaudeExtract::new(listed);
    let mut gates = nanocode_gates::GateSession::read(
        store,
        nanocode_gatelog::Session::new(THREAD),
        nanocode_gates::Policy {
            codec: nanocode_gatelog::Codec::Plain,
            at_risk: nanocode_gatelog::AtRisk { max: None },
            seen: nanocode_gates::Window::Turns(1),
            thinking: nanocode_gatelog::ThinkingRetention::Session,
        },
    )
    .await
    .map_err(failed)?;
    gates.tool_table(&extract).map_err(failed)?;
    let live = gates.live().map_err(failed)?;
    let mut named = Vec::new();
    for entry in live.entries() {
        if let nanocode_gatelog::Entry::Output { blocks, .. } = &entry.entry {
            for at in 0..blocks.len() {
                if let Some(used) = nanocode_gates::used(&extract, blocks, at) {
                    named.push(used.tool);
                }
            }
        }
    }
    Ok(named)
}

/// Turns that each end on a finished status, the last fact gating on its own: PgLegacyMigrator's
/// post-migration check reads the gate count, so it must count the gates append committed.
fn finished_turns(turns: u64) -> Vec<(u64, nanocode_durability_core::StoredFact)> {
    use nanocode_durability_core::{
        Input, InputKind, Marker, Outcome, TurnStatus, Value as Stored,
    };
    let raw = |json: &str| {
        serde_json::value::RawValue::from_string(json.to_owned()).expect("a JSON literal parses")
    };
    let mut facts = Vec::new();
    for turn in 0..turns {
        let id = format!("turn-{turn}");
        let seq = 2 * turn;
        facts.push((
            seq + 1,
            Fact::Input(Input {
                turn: id.clone(),
                kind: InputKind::Prompt,
                value: Stored::Inline(raw("\"hello\"")),
                metadata: Stored::Inline(raw("{}")),
                hand: None,
                first: None,
                session_id: None,
                item_id: None,
            }),
        ));
        facts.push((
            seq + 2,
            Fact::Marker(Marker::Status {
                turn: id,
                status: TurnStatus::Finished {
                    last: seq + 2,
                    outcome: Outcome::Completed,
                    result: raw("null"),
                    cost_usd: None,
                },
            }),
        ));
    }
    facts
}

fn turn_log_only(fact: &nanocode_durability_core::StoredFact) -> Option<&'static str> {
    match fact {
        Fact::ModelOut(out) if out.content.is_some() => Some("a model output by reference"),
        fact if decision_tag(fact).as_deref() == Some("indexed") => Some("an indexed fold decision"),
        _ => None,
    }
}

/// Migrates the fixture's legacy session into a gate log as PgLegacyMigrator does, and sessions
/// whose turns all finish, and fails when either writes no gate records, which PgLegacyMigrator
/// reports as a failed migration.
async fn migrated(bytes: &[u8]) -> Result<(), String> {
    let host: Arc<dyn LogHost> = Arc::new(imaged(bytes)?);
    let (facts, blobs) = nanocode_turnlog::legacy_read::migration_facts(host, THREAD)
        .await
        .map_err(failed)?;
    let count = facts.len();
    if let Some(kept) = facts.iter().find_map(|(seq, fact)| turn_log_only(fact).map(|kind| (seq, kind))) {
        return Err(format!(
            "the legacy claude session migrates fact {} as {}, which only a turn log reads",
            kept.0, kept.1
        ));
    }
    let intents: Vec<String> = facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Intent(intent) => Some(intent.tool.clone()),
            _ => None,
        })
        .collect();
    let mut listed = nanocode_gates::migrate::tool_names(&facts);
    listed.reverse();
    listed.insert(0, "UnlistedByTheMigration".to_owned());
    let mut gates = 0;
    for released in [false, true] {
        nanocode_gatelog::sim::release_formats(released);
        let store: Arc<dyn nanocode_gatelog::GateStore + Send + Sync> =
            Arc::new(nanocode_gatelog::MemoryGates::new());
        let written = gate_records_in(Arc::clone(&store), facts.clone(), blobs.clone()).await;
        let read = crate::gatetable::tabled(store.as_ref(), THREAD).await;
        let named = migrated_tools(store, listed.clone()).await;
        nanocode_gatelog::sim::release_formats(false);
        gates = written?;
        let (_, tabled) = read?;
        let named = named?;
        if named != intents {
            return Err(format!(
                "the migrated claude session reads its tool uses as {named:?} under a reordered tool list, not {intents:?}, at gate record version {}",
                if released {
                    nanocode_gatelog::formats::VERSION
                } else {
                    nanocode_gatelog::formats::DEFAULT_VERSION
                }
            ));
        }
        if released != (tabled > 0) {
            return Err(format!(
                "migrating the legacy claude session wrote {tabled} gates at gate record version {} with gatelog {} as the default",
                nanocode_gatelog::formats::VERSION,
                if released {
                    nanocode_gatelog::formats::VERSION
                } else {
                    nanocode_gatelog::formats::DEFAULT_VERSION
                }
            ));
        }
    }
    if gates == 0 {
        return Err(format!(
            "migrating the legacy claude session wrote 0 gate records from {count} facts"
        ));
    }
    for turns in [1, 3] {
        let gates = gate_records(finished_turns(turns), std::collections::BTreeMap::new()).await?;
        if gates < turns {
            return Err(format!(
                "migrating {turns} finished turns counts {gates} gate records, fewer than its turns"
            ));
        }
    }
    Ok(())
}
