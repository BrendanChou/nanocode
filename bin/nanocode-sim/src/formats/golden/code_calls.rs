use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use nanocode::{
    ClaudeClient, CodeModeExecutors, Nanocode, PromptRequest, Tools,
    claude::{
        durability::ClaudeCheckpointFormat,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::SessionStore,
    turnlog::OneLog,
};
use nanocode_code_mode::code_mode::LocalCells;
use nanocode_digest::blake3;
use nanocode_durability::{CheckpointFormat, DurableSession, PayloadReader};
use nanocode_sync::Budget;
use serde_json::{Value, json};

use super::{
    Family,
    claude::{block_types, decision_tag, flushed, image_bytes, imaged, opened, writer},
    run,
};
use crate::memory;

pub(super) const FAMILY: Family = Family {
    name: "claude_code_calls",
    versions: super::claude::versions,
    write,
    read,
};

/// The same session, reopened with `open_session` before turn `REOPEN_AT`: the code rounds of the
/// turns after the reopen are retained beside the earlier ones.
pub(super) const REOPENED: Family = Family {
    name: "claude_code_calls_reopened",
    versions: super::claude::versions,
    write: write_reopened,
    read,
};

const REOPEN_AT: u64 = 2;
const TOOL: &str = "lookup";
const EXECUTOR: &str = "local";
const TURNS: u64 = 5;
const CELL_CALLS: u64 = 3;
const BUDGET_BYTES: u64 = 64 << 20;
const TEMP: &str = "$TMPDIR";
const FAILED_TOOL: &str = "<tool_use_error>";
const TOOL_ADDITION: &str = "\"type\":\"tool_addition\"";
const TOOL_REMOVAL: &str = "\"type\":\"tool_removal\"";

/// A Claude mock that answers each turn with one Code Mode cell, which calls a host tool
/// `CELL_CALLS` times, and then a closing text: every turn leaves a code call round.
/// `FAMILY` runs every turn on one agent; `REOPENED` reopens it once (242b20d61 keeps a
/// reopened Code Mode session's exec and wait handlers).
struct Wire {
    turn: AtomicU64,
    round: AtomicU64,
    bodies: Mutex<Vec<String>>,
}

impl Wire {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            turn: AtomicU64::new(0),
            round: AtomicU64::new(0),
            bodies: Mutex::new(Vec::new()),
        })
    }

    fn begin(&self, at: u64) {
        self.turn.store(at, Ordering::Release);
        self.round.store(0, Ordering::Release);
    }

    fn bodies(&self) -> Vec<String> {
        self.bodies
            .lock()
            .expect("the kept bodies are never poisoned")
            .clone()
    }
}

struct Wired(Arc<Wire>);

impl HttpTransport for Wired {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let body = request.body.to_string();
            drop(request);
            assert!(
                !body.contains(memory::COMPACT_MARK),
                "the golden cell turns never fill the context"
            );
            self.0
                .bodies
                .lock()
                .expect("the kept bodies are never poisoned")
                .push(body);
            let at = self.0.turn.load(Ordering::Acquire);
            let round = self.0.round.fetch_add(1, Ordering::AcqRel);
            let id = format!("golden{at}r{round}");
            let (block, delta, stop) = if round == 0 {
                let code = format!(
                    "for (let j = 0; j < {CELL_CALLS}; j++) await tools.{TOOL}({{ key: 't{at}k' + j }}); text('cell {at}')"
                );
                (
                    json!({"type": "tool_use", "id": format!("toolu_{id}"), "name": "exec", "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": json!({"code": code}).to_string()}),
                    "tool_use",
                )
            } else {
                (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": format!("turn {at} done")}),
                    "end_turn",
                )
            };
            let sse = crate::server::events_after(
                memory::CLAUDE_MODEL,
                &id,
                (&block, Some(delta)),
                stop,
                1,
            );
            Ok(memory::sse_response(sse))
        })
    }
}

struct Lookup;

impl nanocode::FunctionHandler for Lookup {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        Box::pin(async move { Ok(json!({"key": input.get("key"), "value": 1})) })
    }
}

async fn runtime(
    wire: &Arc<Wire>,
    log: &Arc<OneLog>,
    store: SessionStore,
) -> Result<Nanocode, String> {
    let journals = log
        .journals()
        .await
        .map_err(|error| format!("the cell journals do not open: {error}"))?;
    let executors = CodeModeExecutors::new();
    executors.insert(EXECUTOR, Arc::new(LocalCells::new().journals(journals)));
    executors.set_default(Some(Arc::from(EXECUTOR)));
    let tools = Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            TOOL,
            "Look up a key.",
            json!({"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]}),
            Arc::new(Lookup),
        ))
        .code_mode_host(executors)
        .build()
        .map_err(|error| format!("the cell tools build: {error}"))?;
    let client = ClaudeClient::messages_api(
        memory::BASE_URL,
        "sk-sim",
        memory::CONNECT_TIMEOUT,
        memory::IDLE_TIMEOUT,
    )
    .map_err(|error| format!("claude client: {error}"))?
    .with_transport(Wired(Arc::clone(wire)));
    Nanocode::builder()
        .tools(tools)
        .runner_management(false)
        .workspace(std::env::temp_dir())
        .durability(store)
        .claude(nanocode::ClaudeHarness::new(client))
        .build()
        .map_err(|error| format!("runtime build: {error}"))
}

async fn cell_turn(agent: &nanocode::Agent, wire: &Wire, at: u64) -> Result<(), String> {
    wire.begin(at);
    let running = agent
        .prompt(
            PromptRequest::new(format!("turn {at}: run a cell"))
                .request_id(format!("golden-cells-{at}")),
        )
        .await
        .map_err(|error| format!("turn {at}: {error}"))?;
    running
        .result()
        .await
        .map_err(|error| format!("turn {at} result: {error}"))?;
    if wire.round.load(Ordering::Acquire) < 2 {
        return Err(format!("turn {at} ran no cell"));
    }
    Ok(())
}

async fn written(budgeted: bool, reopen: Option<u64>) -> Result<Vec<u8>, String> {
    let host = Arc::new(nanocode_turnlog::MemoryLog::new());
    let log = opened(Arc::clone(&host)).await?;
    let wire = Wire::new();
    let store = nanocode::session_store(log.store()).map_err(|error| error.to_string())?;
    let store = if budgeted {
        store.with_memory_budget(Budget::bounded(BUDGET_BYTES))
    } else {
        store
    };
    let runtime = runtime(&wire, &log, store).await?;
    let mut agent = Some(memory::claude_spawn(&runtime, true).await?);
    for at in 0..TURNS {
        if reopen == Some(at) {
            memory::close(agent.take()).await;
            agent = Some(memory::reopen(&runtime, None, memory::Reopen::Open).await?);
        }
        cell_turn(agent.as_ref().ok_or("no agent")?, &wire, at).await?;
        let bodies = wire.bodies();
        let answered = bodies.last().ok_or("the agent sent no request")?;
        if answered.contains(FAILED_TOOL) {
            return Err(format!("turn {at}'s cell did not run"));
        }
    }
    memory::close(agent.take()).await;
    drop(runtime.shutdown().await);
    flushed(log).await?;
    image_bytes(&host)
}

fn write(version: &str) -> Result<Vec<u8>, String> {
    let (released, budgeted) = writer(version)?;
    nanocode::claude::sim::release_formats(released);
    let fixture = run("golden claude_code_calls write", written(budgeted, None));
    nanocode::claude::sim::release_formats(false);
    fixture
}

fn write_reopened(version: &str) -> Result<Vec<u8>, String> {
    let (released, budgeted) = writer(version)?;
    nanocode::claude::sim::release_formats(released);
    let fixture = run(
        "golden claude_code_calls_reopened write",
        written(budgeted, Some(REOPEN_AT)),
    );
    nanocode::claude::sim::release_formats(false);
    fixture
}

fn digest(text: &str) -> String {
    blake3(text.as_bytes()).to_hex().as_str().to_owned()
}

fn found<'v>(value: &'v Value, key: &str) -> Option<&'v Value> {
    match value {
        Value::Object(fields) => fields
            .get(key)
            .or_else(|| fields.values().find_map(|value| found(value, key))),
        Value::Array(items) => items.iter().find_map(|value| found(value, key)),
        _ => None,
    }
}

/// The code call rounds the stored Claude checkpoint holds, read whole as a fork reads them.
async fn code_rounds(log: &Arc<OneLog>) -> Result<Vec<String>, String> {
    let session = DurableSession::open(log.store(), memory::SESSION)
        .await
        .map_err(|error| format!("the session does not open: {error}"))?;
    let latest = session
        .latest_checkpoint()
        .await
        .map_err(|error| format!("the latest checkpoint: {error}"))?
        .ok_or("the session holds no checkpoint")?;
    let reader = PayloadReader::from(&session);
    let head: Value = reader
        .load_payload(latest)
        .await
        .and_then(|payload| payload.decode())
        .map_err(|error| format!("the checkpoint head: {error}"))?;
    if !ClaudeCheckpointFormat.owns(&head) {
        return Err("the Claude format does not own the checkpoint".to_owned());
    }
    let hydrated = ClaudeCheckpointFormat
        .hydrate(reader, head)
        .await
        .map_err(|error| format!("the checkpoint does not hydrate: {error}"))?;
    let rounds = found(&hydrated, "code_calls")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut lines = Vec::with_capacity(rounds.len() + 1);
    for round in &rounds {
        lines.push(format!(
            "code round {} calls {} {}",
            round["tool_use_id"].as_str().unwrap_or("?"),
            round["calls"].as_array().map_or(0, Vec::len),
            digest(&round.to_string())
        ));
    }
    lines.push(format!(
        "code rounds {} {}",
        rounds.len(),
        digest(&Value::Array(rounds).to_string())
    ));
    Ok(lines)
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
    let mut lines = vec![
        format!("facts {facts}"),
        format!("decisions {}", decisions.join(" ")),
    ];
    lines.extend(code_rounds(&log).await?);
    let bodies = resumed(&log).await?;
    drop(log);
    let first = bodies.first().ok_or("the reopened agent sent no request")?;
    let temp = std::env::temp_dir().display().to_string();
    let body: Value =
        serde_json::from_str(&first.replace(&temp, TEMP)).map_err(|error| error.to_string())?;
    let messages = super::claude::unupdated(crate::claudefacts::normalized(unchurned(&body)));
    let listed = messages.as_array().ok_or("the request has no messages")?;
    lines.push(format!("requests {}", bodies.len()));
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
        digest(&serde_json::to_string(&messages).map_err(|error| error.to_string())?)
    ));
    Ok(lines.join("\n") + "\n")
}

async fn resumed(log: &Arc<OneLog>) -> Result<Vec<String>, String> {
    let wire = Wire::new();
    let store = nanocode::session_store(log.store()).map_err(|error| error.to_string())?;
    let runtime = runtime(&wire, log, store).await?;
    let agent = memory::reopen(&runtime, None, memory::Reopen::Open).await?;
    cell_turn(&agent, &wire, TURNS).await?;
    memory::close(Some(agent)).await;
    drop(runtime.shutdown().await);
    Ok(wire.bodies())
}

pub(super) fn same_build() -> Result<(), String> {
    run("golden claude_code_calls same build", async {
        let host = Arc::new(imaged(&written(false, None).await?)?);
        let log = opened(host).await?;
        let bodies = resumed(&log).await?;
        drop(log);
        match bodies
            .iter()
            .position(|body| body.contains(TOOL_ADDITION) || body.contains(TOOL_REMOVAL))
        {
            Some(at) => Err(format!(
                "formats: a session this build wrote announces a tool change in request {at} after it reopens, though the build offers every tool it kept"
            )),
            None => Ok(()),
        }
    })
}

fn unchurned(body: &Value) -> Value {
    let sent = body["tools"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let churned = |block: &Value| {
        let definition = &block["tool"]["definition"];
        block["type"] == "tool_addition"
            && !sent.iter().any(|tool| {
                tool["name"] == definition["name"]
                    && tool["description"] == definition["description"]
                    && tool["input_schema"] == definition["input_schema"]
            })
    };
    let messages = body["messages"].as_array().cloned().unwrap_or_default();
    Value::Array(
        messages
            .into_iter()
            .filter_map(|mut message| {
                if message["role"] != "system" {
                    return Some(message);
                }
                let Some(content) = message["content"].as_array_mut() else {
                    return Some(message);
                };
                let before = content.len();
                content.retain(|block| !churned(block));
                (content.len() == before || !content.is_empty()).then_some(message)
            })
            .collect(),
    )
}

fn read(_version: &str, bytes: &[u8]) -> Result<String, String> {
    run("golden claude_code_calls read", seen(bytes))
}
