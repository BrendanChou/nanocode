use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    Agent, Claude, ClaudeClient, DurableAgentExt, PromptRequest,
    claude::{
        ClaudeToolReply, ClaudeTools, Escalation, EscalationTrigger, ToolDefinition,
        ToolResultContent,
        durability::{ClaudeExtract, ClaudeFold, Resumed, resumed, spliced},
        tools::tasks::ClaudeTasks,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::DurableSession,
    session_host::{Submission, TurnState},
};
use nanocode_agent::{GateLog, TurnLog};
use nanocode_agent_core::input::Prompt;
use nanocode_durability_core::{
    DurableFold, Fact, FactLog, Input, InputKind, Marker, Outcome, TurnStatus, Value as FactValue,
    commit_fact, fold_facts,
};
use nanocode_gatelog::{
    AtRisk, Codec, Dictionary, GateStore, LEVEL_MIN, Level, MemoryGates, Meter, Reads, Session,
    Status, ThinkingRetention,
};
use nanocode_gates::{
    Extract, GateConfig, GateFacts, GateStateStore, Policy, Tools, Window, Workspace,
};
use nanocode_sync::Atom;
use nanocode_tool_host::{
    ToolOutput,
    effects::{EffectClass, Recovered},
    embedded::HostFuture,
};
use nanocode_workspace_fs::{Batch, Blob, Digest, Entry, Failure, Manifest, PARENT_MODE, Store};
use serde_json::{Map, Value, json, value::to_raw_value};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::{FNV_OFFSET, Rng, fnv},
};

mod kept;
mod pages;

const SCOPE: &str = "backend-facts-gates";
const TASKS_SCOPE: &str = "backend-facts-gates-tasks";
const UPSTREAM_SCOPE: &str = "backend-facts-gates-upstream";
const BOUNDED_SCOPE: &str = "backend-facts-gates-bounded";
const BULK_SCOPE: &str = "backend-facts-gates-bulk";
const RETARGET_SCOPE: &str = "backend-facts-gates-retarget";
const BULK_BYTES: usize = 2 * 1024;
const LETTERS: u64 = 26;
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e03";
const OPERATION: &str = "gated-turn";
const NEXT_OPERATION: &str = "gated-turn-next";
const MODEL: &str = "claude-haiku-5-5";
const ESCALATED: &str = "claude-opus-4-6";
const ROUTED: &str = "claude-opus-5-5";
const TOOL: &str = "exec";
const LOOK: &str = "look";
const PROMPT: &str = "run the gated tool rounds";
const NEXT_PROMPT: &str = "continue after the gated rounds";
const TASK_CREATE: &str = "TaskCreate";
const TASK: &str = "a task the gated tool made";
const DONE: &str = "done";
const SUMMARIZED: &str = "rounds-summarized-";
const COMPACTION_PROMPT: &str = "CRITICAL: Respond with TEXT ONLY.";
const CONTINUED: &str = "This session is being continued from a previous conversation";
const HOST_CRASHED: &str = "interrupted by a host crash";
const DIRECTORY: &str = "src";
const VIEWED: &str = "src/look.rs";
const VIEWED_FILE: &str = "fn look() {}\n\tlet seen = 1;\n";
const FILE_MODE: u32 = 0o644;
const VERSION: u64 = 1;
const MAX_ROUNDS: u64 = 4;
const COMPACT_ODDS: u64 = 4;
const COMPACTED_GATE: usize = 2;
const COMPACTED_ROUNDS: u64 = 2;
const COMPACTED_MAX_ROUNDS: u64 = 8;
const THOUGHT: &str = "weighing the next gated round and its tool_reference";
const SIGNATURE: &str = "sig-gated-round";
const SEEN_TURNS: u64 = 1;
const PLAIN_TOKENS: u64 = 1;
const COMPACT_LIMIT: u64 = 2_048;
const COMPACT_TOKENS: u64 = 2 * COMPACT_LIMIT;
const CRASH_AFTER: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const TURN_COST: f64 = 0.125;

struct Shared {
    rounds: u64,
    reads: bool,
    compact: bool,
    receipts: bool,
    escalate: bool,
    escalated: &'static str,
    at_risk: bool,
    between: bool,
    close_compact: bool,
    code_calls: bool,
    shutdown: bool,
    snapshot: bool,
    snapshots: AtomicU64,
    snapshot_reads: AtomicU64,
    turn_reads: AtomicU64,
    tasks: bool,
    upstream: bool,
    bulk: bool,
    bounded: bool,
    turns: AtomicU64,
    board: Atom<Option<Value>>,
    bodies: Atom<Vec<String>>,
    ran: Atom<Vec<String>>,
    runs: AtomicU64,
    looks: AtomicU64,
}

impl Shared {
    fn new(draws: Draws) -> Arc<Self> {
        let Draws {
            rounds,
            reads,
            compact,
            receipts,
            escalate,
            escalated,
            at_risk,
            between,
            tasks,
            upstream,
            bulk,
            bounded,
        } = draws;
        Arc::new(Self {
            rounds,
            reads,
            compact,
            receipts,
            escalate,
            escalated,
            at_risk,
            between,
            close_compact: false,
            code_calls: false,
            shutdown: false,
            snapshot: false,
            snapshots: AtomicU64::new(0),
            snapshot_reads: AtomicU64::new(0),
            turn_reads: AtomicU64::new(0),
            tasks,
            upstream,
            bulk,
            bounded,
            turns: AtomicU64::new(0),
            board: Atom::default(),
            bodies: Atom::default(),
            ran: Atom::default(),
            runs: AtomicU64::new(0),
            looks: AtomicU64::new(0),
        })
    }
}

struct Wire {
    shared: Arc<Shared>,
    epoch: u64,
    hold: Option<usize>,
}

fn texts(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(text) => out.push(text.clone()),
        Value::Array(items) => items.iter().for_each(|item| texts(item, out)),
        Value::Object(fields) => fields.values().for_each(|field| texts(field, out)),
        _ => {}
    }
}

fn summarized(body: &Value) -> u64 {
    let mut found = Vec::new();
    texts(&body["messages"], &mut found);
    found
        .iter()
        .filter_map(|text| {
            let at = text.rfind(SUMMARIZED)? + SUMMARIZED.len();
            let digits: String = text[at..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse::<u64>().ok()
        })
        .max()
        .unwrap_or_default()
}

fn results(body: &Value) -> u64 {
    body["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .count() as u64
}

fn compacting(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .is_ok_and(|body| body.get("compaction").is_some() || compaction(&body))
}

fn compaction(body: &Value) -> bool {
    body["messages"]
        .as_array()
        .and_then(|messages| messages.last())
        .is_some_and(|last| {
            let mut found = Vec::new();
            texts(&last["content"], &mut found);
            found.iter().any(|text| text.contains(COMPACTION_PROMPT))
        })
}

fn sse(id: &str, blocks: &[(Value, Vec<Value>)], stop: &str, input_tokens: u64) -> String {
    let mut list = vec![(
        "message_start",
        json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant","model":MODEL,"content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":input_tokens,"output_tokens":0}}}),
    )];
    for (index, (block, deltas)) in blocks.iter().enumerate() {
        list.push((
            "content_block_start",
            json!({"type":"content_block_start","index":index,"content_block":block}),
        ));
        for delta in deltas {
            list.push((
                "content_block_delta",
                json!({"type":"content_block_delta","index":index,"delta":delta}),
            ));
        }
        list.push((
            "content_block_stop",
            json!({"type":"content_block_stop","index":index}),
        ));
    }
    list.push((
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":{"output_tokens":1}}),
    ));
    list.push(("message_stop", json!({"type":"message_stop"})));
    list.into_iter()
        .map(|(name, event)| format!("event: {name}\ndata: {event}\n\n"))
        .collect()
}

fn text_block(text: &str) -> (Value, Vec<Value>) {
    (
        json!({"type": "text", "text": ""}),
        vec![json!({"type": "text_delta", "text": text})],
    )
}

fn thinking_block(answered: u64) -> (Value, Vec<Value>) {
    (
        json!({"type": "thinking", "thinking": "", "signature": ""}),
        vec![
            json!({"type": "thinking_delta", "thinking": format!("{THOUGHT} {answered}")}),
            json!({"type": "signature_delta", "signature": SIGNATURE}),
        ],
    )
}

fn tool_block(id: String, name: &str) -> (Value, Vec<Value>) {
    (
        json!({"type": "tool_use", "id": id, "name": name, "input": {}}),
        vec![json!({"type": "input_json_delta", "partial_json": "{}"})],
    )
}

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let text = String::from_utf8_lossy(request.body.as_bytes()).into_owned();
            let body: Value = serde_json::from_str(&text).expect("Claude sends a JSON request");
            let index = self.shared.bodies.update(|bodies| {
                bodies.push(text.clone());
                bodies.len() - 1
            });
            if self.hold == Some(index) {
                return std::future::pending().await;
            }
            let per_round = if self.shared.reads { 2 } else { 1 };
            let answered = summarized(&body) + results(&body) / per_round;
            let message = format!("msg_{}_{answered}_{}", self.epoch, results(&body));
            let tokens = if self.shared.compact {
                if self.shared.code_calls && answered != 2 {
                    PLAIN_TOKENS
                } else {
                    COMPACT_TOKENS
                }
            } else {
                PLAIN_TOKENS
            };
            let sse = if body.get("compaction").is_some() {
                sse(&message, &[text_block(DONE)], "end_turn", tokens)
            } else if compaction(&body) {
                sse(
                    &message,
                    &[text_block(&format!("{SUMMARIZED}{answered}"))],
                    "end_turn",
                    tokens,
                )
            } else if answered < self.shared.rounds {
                let mut blocks = vec![
                    thinking_block(answered),
                    tool_block(format!("toolu_gate_{answered}"), TOOL),
                ];
                if self.shared.reads {
                    blocks.push(tool_block(format!("toolu_look_{answered}"), LOOK));
                }
                sse(&message, &blocks, "tool_use", tokens)
            } else {
                sse(&message, &[text_block(DONE)], "end_turn", tokens)
            };
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                super::stream::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

struct Classes {
    shared: Arc<Shared>,
}

impl Tools for Classes {
    fn effect(&self, tool: &str) -> EffectClass {
        if tool == LOOK {
            EffectClass::None
        } else {
            EffectClass::External
        }
    }

    fn reads(&self, tool: &str) -> bool {
        tool == LOOK
    }

    fn viewed(&self, tool: &str, _input: &[u8]) -> Option<String> {
        (tool == LOOK).then(|| VIEWED.to_owned())
    }

    fn recover<'a>(
        &'a self,
        _tool: &'a str,
        _key: &'a nanocode_gatelog::Key,
    ) -> HostFuture<'a, Result<Recovered, String>> {
        let receipt = self
            .shared
            .ran
            .read(|ran| ran.last().cloned())
            .filter(|_| self.shared.receipts);
        Box::pin(async move {
            Ok(receipt.map_or(Recovered::Unknown, |text| {
                Recovered::Output(ToolOutput::text(text))
            }))
        })
    }
}

struct Files {
    manifest: Manifest,
    blob: Blob,
}

impl Files {
    fn new() -> Self {
        let blob = Blob::new(nanocode_bytes::Bytes::from(VIEWED_FILE.as_bytes().to_vec()));
        let mut entries = std::collections::BTreeMap::new();
        entries.insert(
            DIRECTORY.to_owned(),
            Entry::Dir {
                mode: PARENT_MODE,
                mtime_ns: 0,
            },
        );
        entries.insert(
            VIEWED.to_owned(),
            Entry::File {
                digest: *blob.digest(),
                size: blob.bytes().len() as u64,
                mode: FILE_MODE,
                mtime_ns: 0,
                link: None,
            },
        );
        Self {
            manifest: Manifest::from_entries(VERSION, entries)
                .expect("the viewed workspace is valid"),
            blob,
        }
    }
}

impl Store for Files {
    fn load<'a>(
        &'a self,
        _workspace: &'a str,
    ) -> nanocode_durability_core::StoreFuture<'a, Result<Manifest, Failure>> {
        Box::pin(std::future::ready(Ok(self.manifest.clone())))
    }

    fn commit<'a>(
        &'a self,
        _workspace: &'a str,
        _batch: &'a Batch,
    ) -> nanocode_durability_core::StoreFuture<'a, Result<u64, Failure>> {
        Box::pin(std::future::ready(Ok(self.manifest.version())))
    }

    fn blob<'a>(
        &'a self,
        _digest: &'a Digest,
    ) -> nanocode_durability_core::StoreFuture<'a, Result<Blob, Failure>> {
        Box::pin(std::future::ready(Ok(self.blob.clone())))
    }
}

impl Workspace for Files {
    fn manifest(&self) -> Manifest {
        self.manifest.clone()
    }

    fn store(&self) -> &dyn Store {
        self
    }
}

fn numbered(file: &str) -> String {
    file.split('\n')
        .enumerate()
        .map(|(index, line)| format!("{}\t{line}", index + 1))
        .collect::<Vec<_>>()
        .join("\n")
}

fn gates_for(shared: &Shared) -> Arc<MemoryGates> {
    Arc::new(match shared.bounded {
        true => MemoryGates::without_snapshots(),
        false => MemoryGates::new(),
    })
}

fn config(gates: Arc<MemoryGates>, shared: Arc<Shared>) -> GateConfig {
    GateConfig {
        store: gates,
        policy: Policy {
            codec: codec(shared.bulk),
            at_risk: AtRisk {
                max: shared.at_risk.then_some(0),
            },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(ClaudeExtract::new(vec![TOOL.to_owned(), LOOK.to_owned()])),
        tools: Arc::new(Classes { shared }),
        workspace: Some(Arc::new(Files::new())),
    }
}

fn definition(name: &str, description: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: description.into(),
        input_schema: nanocode::tool_contract::json_schema!({"type": "object", "properties": {}}),
        strict: None,
        defer_loading: false,
        cache_control: None,
    }
}

fn catalog(shared: Arc<Shared>, board: Option<Arc<ClaudeTasks>>) -> ClaudeTools {
    let looked = Arc::clone(&shared);
    ClaudeTools::new()
        .tool_with_context(definition(TOOL, "a side-effecting tool"), move |_, _| {
            let shared = Arc::clone(&shared);
            let board = board.clone();
            async move {
                let run = shared.runs.fetch_add(1, Ordering::AcqRel);
                let text = if shared.bulk {
                    format!("ran {run}\n{}", bulk())
                } else {
                    format!("ran {run}")
                };
                if let Some(board) = board {
                    board
                        .execute(TASK_CREATE, json!({"subject": text, "description": TASK}))
                        .await
                        .expect("the sim task board takes every task");
                }
                shared.ran.update(|ran| ran.push(text.clone()));
                let mut reply = ClaudeToolReply::success(ToolResultContent::Text(text));
                if shared.code_calls {
                    reply.metadata = Some(json!({
                        "_nanocode_code": {
                            "calls": [{
                                "call_id": format!("code-{run}"),
                                "name": "bash",
                                "success": true,
                                "duration_ns": 1
                            }]
                        }
                    }));
                }
                Ok(reply)
            }
        })
        .tool_with_context(definition(LOOK, "a read-only tool"), move |_, _| {
            let shared = Arc::clone(&looked);
            async move {
                shared.looks.fetch_add(1, Ordering::AcqRel);
                Ok(ClaudeToolReply::success(ToolResultContent::Text(numbered(
                    VIEWED_FILE,
                ))))
            }
        })
}

struct Refolded {
    request: Option<Vec<u8>>,
    reads: Reads,
    meter: Meter,
}

async fn refolded(gates: &MemoryGates, shared: Arc<Shared>) -> Result<Refolded, String> {
    let copy = Arc::new(gates.copied());
    let session = Session::new(SESSION);
    let stored = async || {
        copy.tip(&session)
            .await
            .map(|tip| (tip, copy.meter()))
            .map_err(|error| format!("read the gate log's tip: {error}"))
    };
    let before = stored().await?;
    let facts = GateFacts::new(config(Arc::clone(&copy), shared));
    let log = facts.log(SESSION);
    let folded = fold_facts::<ClaudeFold>(&*log)
        .await
        .map_err(|error| format!("refold the gate log: {error}"))?;
    let after = stored().await?;
    if after != before {
        return Err(format!(
            "claude_gates_read_writes: refolding the gate log moved the store from {before:?} to {after:?}"
        ));
    }
    let request = if folded.seq() == 0 {
        None
    } else {
        Some(
            folded
                .state()
                .request()
                .map_err(|error| format!("render the refolded gate log: {error}"))?,
        )
    };
    Ok(Refolded {
        request,
        reads: copy.reads(),
        meter: copy.meter(),
    })
}

async fn turn(gates: Arc<MemoryGates>, wire: Wire) -> Result<String, String> {
    let shared = Arc::clone(&wire.shared);
    let tooled = Arc::clone(&shared);
    let compact = shared.compact;
    let escalate = shared.escalate;
    let board = shared.tasks.then(|| Arc::new(ClaudeTasks::new()));
    let boarded = board.clone();
    let facts = Arc::new(GateFacts::new(config(
        Arc::clone(&gates),
        Arc::clone(&shared),
    )));
    let log = facts.log(SESSION);
    let store = nanocode::session_store(GateStateStore::new(facts))
        .map_err(|error| format!("session store: {error}"))?;
    let store = match shared.bounded {
        true => store.with_memory_budget(nanocode_sync::Budget::bounded(
            u64::try_from(nanocode_sync::Semaphore::MAX_PERMITS)
                .expect("the largest budget fits u64"),
        )),
        false => store,
    };
    let state = DurableSession::open_shared(store.shared_store(), SESSION.to_owned(), None)
        .await
        .map_err(|error| error.to_string())?;
    let client = ClaudeClient::messages_api(
        "http://model.sim/v1",
        "sk-sim",
        RESPONSE_TIMEOUT,
        RESPONSE_TIMEOUT,
    )
    .map_err(|error| error.to_string())?
    .with_transport(wire);
    let builder = Claude::builder(client, MODEL).session_id(SESSION);
    let builder = match escalate {
        true => builder.escalate(Escalation {
            model: shared.escalated.to_owned(),
            trigger: EscalationTrigger::ContextTokens(std::num::NonZeroU64::MIN),
        }),
        false => builder,
    };
    let builder = match &board {
        Some(board) => builder.tasks(Arc::clone(board)),
        None => builder,
    };
    let builder = match shared.upstream {
        true => builder.upstream_context(),
        false => builder,
    };
    let scratches = nanocode::claude::sim::scratch_opened();
    nanocode::claude::sim::verify_word_summaries(true);
    let (agent, _): (Agent, _) = builder
        .tools_factory(move |_| Ok(catalog(Arc::clone(&tooled), boarded.clone())))
        .durability(state)
        .await
        .map_err(|error| error.to_string())?
        .build()
        .map_err(|error| error.to_string())?;
    if nanocode::claude::sim::scratch_opened() != scratches {
        return Err(
            "claude_gates_scratch_eager: a facts-only session opened its scratch journal before its first turn"
                .to_owned(),
        );
    }
    let turns: &[(&str, &str)] = match shared.between {
        true => &[(OPERATION, PROMPT), (NEXT_OPERATION, NEXT_PROMPT)],
        false => &[(OPERATION, PROMPT)],
    };
    let mut text = String::new();
    let read = |reads: nanocode_gatelog::Reads| reads.gates + reads.chunks + reads.tips;
    let started = read(gates.reads());
    let mut snapshot_reads = 0;
    for (index, (operation, prompt)) in turns.iter().enumerate() {
        if (index as u64) < shared.turns.load(Ordering::Acquire) {
            continue;
        }
        if compact && (!shared.between || index > 0) && !shared.close_compact {
            agent
                .set_auto_compact_token_limit(Some(COMPACT_LIMIT))
                .await
                .map_err(|error| error.to_string())?;
        }
        text = agent
            .prompt(PromptRequest::new(*prompt).request_id(*operation))
            .await
            .map_err(|error| error.to_string())?
            .result()
            .await
            .map(|result| result.final_message().to_owned())
            .map_err(|error| error.to_string())?;
        let folded = fold_facts::<ClaudeFold>(&*log)
            .await
            .map_err(|error| format!("fold the finished turn: {error}"))?;
        let finished = Fact::Marker(Marker::Status {
            turn: (*operation).to_owned(),
            status: TurnStatus::Finished {
                last: folded.seq(),
                outcome: Outcome::Completed,
                result: serde_json::value::to_raw_value(&Value::Null)
                    .map_err(|error| error.to_string())?,
                cost_usd: Some(TURN_COST),
            },
        });
        commit_fact(&*log, folded, finished)
            .await
            .map_err(|error| format!("claude_gates_close_failed: {error}"))?;
        shared.turns.fetch_add(1, Ordering::AcqRel);
        let before = read(gates.reads());
        if shared.snapshot
            && agent
                .snapshot(0, 0)
                .await
                .map_err(|error| format!("claude_gates_snapshot_now: {error}"))?
        {
            shared.snapshots.fetch_add(1, Ordering::AcqRel);
        }
        snapshot_reads += read(gates.reads()) - before;
        if shared.close_compact && index == 0 {
            agent
                .set_auto_compact_token_limit(Some(COMPACT_LIMIT))
                .await
                .map_err(|error| error.to_string())?;
            agent.compact().await.map_err(|error| error.to_string())?;
            agent
                .set_auto_compact_token_limit(None)
                .await
                .map_err(|error| error.to_string())?;
        }
    }
    shared
        .snapshot_reads
        .fetch_add(snapshot_reads, Ordering::AcqRel);
    shared.turn_reads.fetch_add(
        read(gates.reads()) - started - snapshot_reads,
        Ordering::AcqRel,
    );
    let misses = nanocode::claude::sim::word_summary_misses();
    if misses > 0 {
        return Err(format!(
            "claude_gates_word_summary_missed: the history's word summary skipped {misses} scans for a word a message holds"
        ));
    }
    if shared.shutdown {
        agent.shutdown().await.map_err(|error| error.to_string())?;
    }
    if let Some(board) = &board {
        let snapshot = board.snapshot()?;
        shared.board.update(|kept| *kept = Some(snapshot.clone()));
    }
    Ok(text)
}

fn epoch(
    seed: u64,
    clock: &Arc<Clock>,
    gates: &Arc<MemoryGates>,
    wire: Wire,
    limit: Duration,
) -> (Ended, Option<Result<String, String>>) {
    let result = RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let gates = Arc::clone(gates);
    let task: Task<'_> = Box::pin(async {
        result.replace(Some(turn(gates, wire).await));
    });
    let ended = executor.run(
        vec![task],
        Some(clock.now_ns() + u64::try_from(limit.as_nanos()).expect("the deadline fits in u64")),
    );
    while !crate::host::spawned().is_empty() {}
    (ended, result.into_inner())
}

type Rendered = (Option<Vec<u8>>, Option<Vec<u8>>);

fn body(resumed: Resumed) -> Option<String> {
    match resumed {
        Resumed::Declined(_) => None,
        Resumed::Rendered { body, .. } => Some(body),
    }
}

async fn rendered(gates: &MemoryGates, shared: Arc<Shared>) -> Result<Rendered, String> {
    let config = config(Arc::new(gates.copied()), Arc::clone(&shared));
    let prompt = nanocode::backend::Prompt::from(NEXT_PROMPT.to_owned());
    let names = vec![TOOL.to_owned(), LOOK.to_owned()];
    let resumed = resumed(
        config.store,
        Session::new(SESSION),
        config.policy,
        config.workspace,
        &*config.tools,
        names.clone(),
        NEXT_OPERATION,
        &prompt,
    )
    .await
    .map_err(|error| format!("render the resumed request: {error}"))?;
    let config = self::config(Arc::new(gates.copied()), shared);
    let spliced = spliced(
        config.store,
        Session::new(SESSION),
        config.policy,
        names,
        NEXT_OPERATION,
        &prompt,
    )
    .await
    .map_err(|error| format!("splice the resumed request: {error}"))?;
    Ok((
        body(resumed).map(String::into_bytes),
        body(spliced).map(String::into_bytes),
    ))
}

fn render(
    seed: u64,
    clock: &Arc<Clock>,
    gates: &MemoryGates,
    shared: &Arc<Shared>,
) -> Result<Rendered, String> {
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let shared = Arc::clone(shared);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(rendered(gates, shared).await));
    });
    executor.run(vec![task], None);
    out.into_inner().ok_or("the resume render never finished")?
}

fn refold(
    seed: u64,
    clock: &Arc<Clock>,
    gates: &MemoryGates,
    shared: &Arc<Shared>,
) -> Result<Refolded, String> {
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let shared = Arc::clone(shared);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(refolded(gates, shared).await));
    });
    executor.run(vec![task], None);
    out.into_inner().ok_or("the refold never finished")?
}

fn first_difference(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

fn open_round(request: &[u8]) -> bool {
    serde_json::from_slice::<Value>(request).is_ok_and(|body| {
        body["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .is_some_and(|last| last["role"] == "assistant" || round_results(last))
    })
}

fn round_results(message: &Value) -> bool {
    message["role"] == "user"
        && message["content"].as_array().is_some_and(|blocks| {
            !blocks.is_empty() && blocks.iter().all(|block| block["type"] == "tool_result")
        })
}

fn admits(refolded: &[u8], resent: &str) -> bool {
    resent.contains(NEXT_PROMPT)
        && std::str::from_utf8(refolded).is_ok_and(|refolded| !refolded.contains(NEXT_PROMPT))
}

fn compacted(request: &[u8]) -> bool {
    serde_json::from_slice::<Value>(request).is_ok_and(|body| {
        let mut found = Vec::new();
        texts(&body["messages"][0], &mut found);
        found.iter().any(|text| text.contains(CONTINUED))
    })
}

fn model(request: &[u8]) -> Option<String> {
    serde_json::from_slice::<Value>(request)
        .ok()
        .and_then(|body| body["model"].as_str().map(str::to_owned))
}

fn crashed_looks(body: &Value) -> usize {
    body["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| {
            block["type"] == "tool_result"
                && block["tool_use_id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("toolu_look_"))
                && block["content"].to_string().contains(HOST_CRASHED)
        })
        .count()
}

fn viewed_round_trip() -> Result<(), String> {
    let extract = ClaudeExtract::new(vec![LOOK.to_owned()]);
    let wire = nanocode_tool_host::ToolOutput::text(numbered(VIEWED_FILE))
        .into_wire()
        .map_err(|error| error.to_string())?;
    let output = serde_json::value::to_raw_value(&wire).map_err(|error| error.to_string())?;
    match extract.content(&output) {
        Some((Status::Ok, bytes)) if bytes == VIEWED_FILE.as_bytes() => {}
        other => {
            return Err(format!(
                "claude_view_content: a whole-file Read result does not give back its file: {other:?}"
            ));
        }
    }
    let rebuilt = extract.contained(Status::Ok, VIEWED_FILE.as_bytes())?;
    if rebuilt.get() != output.get() {
        return Err(format!(
            "claude_view_contained: a file view rebuilds {} instead of {}",
            rebuilt.get(),
            output.get()
        ));
    }
    Ok(())
}

fn reference(
    seed: u64,
    clock: &Arc<Clock>,
    shared: &Arc<Shared>,
) -> Result<(Vec<String>, Option<Value>), String> {
    let gates = gates_for(&shared);
    let wire = Wire {
        shared: Arc::clone(shared),
        epoch: 0,
        hold: None,
    };
    match epoch(seed, clock, &gates, wire, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(text))) if text == DONE => {}
        outcome => return Err(format!("the uncrashed gated Claude turn: {outcome:?}")),
    }
    spliced_closed(seed, clock, &gates, shared)?;
    Ok((
        shared.bodies.read(Clone::clone),
        shared.board.read(Clone::clone),
    ))
}

fn spliced_closed(
    seed: u64,
    clock: &Arc<Clock>,
    gates: &MemoryGates,
    shared: &Arc<Shared>,
) -> Result<(), String> {
    let (resumed, spliced) = render(seed, clock, gates, shared)?;
    let Some(resumed) = resumed.filter(|_| !shared.reads) else {
        return Ok(());
    };
    let Some(spliced) = spliced else {
        return Err(format!(
            "claude_gates_spliced_closed: the spliced renderer declines a closed session (upstream {}, compact {}, tasks {}, bounded {}) that the resume renderer renders in {} bytes",
            shared.upstream,
            shared.compact,
            shared.tasks,
            shared.bounded,
            resumed.len()
        ));
    };
    if spliced != resumed {
        let at = first_difference(&spliced, &resumed);
        return Err(format!(
            "claude_gates_spliced_closed: the spliced renderer's request for a closed session differs from the resume renderer's at byte {at}: spliced {:?} resumed {:?}",
            String::from_utf8_lossy(
                &spliced[at.saturating_sub(120)..(at + 120).min(spliced.len())]
            ),
            String::from_utf8_lossy(
                &resumed[at.saturating_sub(120)..(at + 120).min(resumed.len())]
            )
        ));
    }
    Ok(())
}

fn resumed_matches(
    shape: &str,
    live: &[String],
    resumed: &[String],
    (crash, compact): (usize, bool),
) -> Result<(), String> {
    let Some(from) = live
        .len()
        .checked_sub(resumed.len())
        .filter(|from| *from == crash || (compact && *from < crash))
    else {
        return Err(format!(
            "claude_gates_resumed_requests: the resumed turn ({shape}) sent {} requests where the uncrashed turn sent {} from the crash on",
            resumed.len(),
            live.len() - crash
        ));
    };
    if let Some((index, (live, resumed))) = live[from..]
        .iter()
        .zip(resumed)
        .enumerate()
        .find(|(_, (live, resumed))| live != resumed)
    {
        let at = first_difference(live.as_bytes(), resumed.as_bytes());
        return Err(format!(
            "claude_gates_resumed_requests: resumed request {index} ({shape}) differs from the uncrashed turn's request {} at byte {at}: live {:?} resumed {:?}",
            from + index,
            &live[at.saturating_sub(120)..(at + 120).min(live.len())],
            &resumed[at.saturating_sub(120)..(at + 120).min(resumed.len())]
        ));
    }
    Ok(())
}

const fn codec(bulk: bool) -> Codec {
    if bulk {
        Codec::Zstd {
            level: Level::new(LEVEL_MIN).expect("the lowest gate codec level is a level"),
            dictionary: Dictionary::NONE,
        }
    } else {
        Codec::Plain
    }
}

fn bulk() -> String {
    let mut rng = Rng::derive(0, BULK_SCOPE);
    (0..BULK_BYTES)
        .map(|_| char::from(b'a' + rng.below(LETTERS) as u8))
        .collect()
}

#[derive(Clone, Copy)]
struct Draws {
    rounds: u64,
    reads: bool,
    compact: bool,
    receipts: bool,
    escalate: bool,
    escalated: &'static str,
    at_risk: bool,
    between: bool,
    tasks: bool,
    upstream: bool,
    bulk: bool,
    bounded: bool,
}

async fn close_checked(gates: &MemoryGates, shared: Arc<Shared>) -> Result<(), String> {
    let copy = Arc::new(gates.copied());
    let facts = GateFacts::new(config(Arc::clone(&copy), shared));
    let log = facts.log(SESSION);
    let replay = log
        .replay()
        .await
        .map_err(|error| format!("close replay: {error}"))?;
    let close_count = replay
        .facts
        .iter()
        .filter(|(_, fact)| {
            matches!(
                fact,
                Fact::Marker(Marker::Status {
                    status: TurnStatus::Finished { .. },
                    ..
                })
            )
        })
        .count();
    if close_count < 2 {
        return Err(
            "claude_gates_close_carried: a between-turns compaction at Turn::Open dropped the              Close entry: TurnStatus::Finished is missing for the first turn in the rebuilt facts"
                .to_owned(),
        );
    }
    Ok(())
}

async fn costs_checked(gates: &MemoryGates, shared: Arc<Shared>) -> Result<(), String> {
    let copy = Arc::new(gates.copied());
    let facts = GateFacts::new(config(Arc::clone(&copy), shared));
    let log = facts.log(SESSION);
    let replay = log
        .replay()
        .await
        .map_err(|error| format!("turn cost replay: {error}"))?;
    let costs = replay
        .facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Marker(Marker::Status {
                status: TurnStatus::Finished { cost_usd, .. },
                ..
            }) => Some(*cost_usd),
            _ => None,
        })
        .collect::<Vec<_>>();
    if costs.is_empty() {
        return Err("claude_gates_turn_cost: the reopened gate log finished no turn".to_owned());
    }
    match costs
        .iter()
        .find(|cost| cost.map(f64::to_bits) != Some(TURN_COST.to_bits()))
    {
        None => Ok(()),
        Some(cost) => Err(format!(
            "claude_gates_turn_cost_lost: a finished turn's cost read back from the gate log as {cost:?}, not {TURN_COST}"
        )),
    }
}

fn turn_cost(seed: u64, clock: &Arc<Clock>, draws: Draws) -> Result<(), String> {
    let draws = Draws {
        rounds: draws.rounds.min(MAX_ROUNDS),
        compact: false,
        between: true,
        ..draws
    };
    let shared = Shared::new(draws);
    let gates = gates_for(&shared);
    let wire = Wire {
        shared,
        epoch: 0,
        hold: None,
    };
    match epoch(seed, clock, &gates, wire, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(text))) if text == DONE => {}
        outcome => {
            return Err(format!(
                "claude_gates_turn_cost: the two-turn reference: {outcome:?}"
            ));
        }
    }
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(costs_checked(&gates, Shared::new(draws)).await));
    });
    executor.run(vec![task], None);
    out.into_inner()
        .ok_or("the turn cost check never finished")?
}

async fn reply_when_open_checked(shared: Arc<Shared>) -> Result<(), String> {
    let gates = Arc::new(MemoryGates::without_snapshots());
    let facts = GateFacts::new(config(Arc::clone(&gates), Arc::clone(&shared)));
    let log = facts.log(SESSION);
    let turns = GateLog::open(Arc::clone(&log), SESSION)
        .await
        .map_err(|error| format!("reply_when_open open: {error}"))?;
    let host_turn = "host-turn-1";
    let pass_turn = "pass-turn-1";
    let empty_meta = to_raw_value(&json!({})).map_err(|error| error.to_string())?;
    let submission = Submission {
        request_id: host_turn.to_owned(),
        prompt: Prompt::new("first host turn"),
        hand: None,
        metadata: empty_meta.clone(),
    };
    let _ = turns
        .submit(&submission)
        .await
        .map_err(|error| format!("reply_when_open submit: {error}"))?;
    let _ = turns
        .start(host_turn)
        .await
        .map_err(|error| format!("reply_when_open start: {error}"))?;
    let harness_val = to_raw_value(&json!({})).map_err(|error| error.to_string())?;
    let finished_val =
        to_raw_value(&json!({"status": "completed"})).map_err(|error| error.to_string())?;
    let harness_meta = empty_meta.clone();
    let _ = log
        .append_at_tip(Box::new(move |_, sink| {
            sink.append(Fact::Input(Input {
                turn: pass_turn.to_owned(),
                kind: InputKind::Harness,
                value: FactValue::Inline(harness_val),
                metadata: FactValue::Inline(harness_meta),
                hand: None,
                first: None,
                session_id: None,
                item_id: None,
            }))
        }))
        .await
        .map_err(|error| format!("reply_when_open harness: {error}"))?;
    let pass_finished_val = finished_val.clone();
    let _ = log
        .append_at_tip(Box::new(move |_, sink| {
            sink.append(Fact::Marker(Marker::Status {
                turn: pass_turn.to_owned(),
                status: TurnStatus::Finished {
                    last: 0,
                    outcome: Outcome::Completed,
                    result: pass_finished_val,
                    cost_usd: None,
                },
            }))
        }))
        .await
        .map_err(|error| format!("reply_when_open pass finish: {error}"))?;
    let after_pass = gates.meter();
    turns
        .finish(host_turn, TurnState::Completed, &Map::new())
        .await
        .map_err(|error| format!("reply_when_open host finish: {error}"))?;
    if gates.meter() != after_pass {
        return Err(format!(
            "reply_when_open_extra_gate: finishing an already-replied host turn wrote gates ({:?} -> {:?})",
            after_pass,
            gates.meter()
        ));
    }
    let copy = Arc::new(gates.copied());
    let reopened_facts = GateFacts::new(config(Arc::clone(&copy), shared));
    let reopened_log = reopened_facts.log(SESSION);
    let reopened_turns = GateLog::open(Arc::clone(&reopened_log), SESSION)
        .await
        .map_err(|error| format!("reply_when_open reopen: {error}"))?;
    let pending = reopened_turns
        .pending()
        .await
        .map_err(|error| format!("reply_when_open pending: {error}"))?;
    if !pending.is_empty() {
        return Err(format!(
            "reply_when_open_pending: reopened gate log still reports pending turns {pending:?}"
        ));
    }
    let before_dup = copy.meter();
    let _ = reopened_log
        .append_at_tip(Box::new(move |_, sink| {
            sink.append(Fact::Marker(Marker::Status {
                turn: host_turn.to_owned(),
                status: TurnStatus::Finished {
                    last: 0,
                    outcome: Outcome::Failed,
                    result: finished_val,
                    cost_usd: Some(TURN_COST),
                },
            }))
        }))
        .await
        .map_err(|error| format!("reply_when_open duplicate finish after reopen: {error}"))?;
    if copy.meter() != before_dup {
        return Err(format!(
            "reply_when_open_orphan_gate: duplicate finish after reopen wrote gates ({:?} -> {:?})",
            before_dup,
            copy.meter()
        ));
    }
    let next_turn = "host-turn-2";
    let next_submission = Submission {
        request_id: next_turn.to_owned(),
        prompt: Prompt::new("second host turn"),
        hand: None,
        metadata: empty_meta,
    };
    let _ = reopened_turns
        .submit(&next_submission)
        .await
        .map_err(|error| format!("reply_when_open next submit: {error}"))?;
    let _ = reopened_turns
        .start(next_turn)
        .await
        .map_err(|error| format!("reply_when_open next start: {error}"))?;
    reopened_turns
        .finish(next_turn, TurnState::Completed, &Map::new())
        .await
        .map_err(|error| format!("reply_when_open next finish: {error}"))?;
    let remaining = reopened_turns
        .pending()
        .await
        .map_err(|error| format!("reply_when_open final pending: {error}"))?;
    if !remaining.is_empty() {
        return Err(format!(
            "reply_when_open_remaining: second host turn stayed pending: {remaining:?}"
        ));
    }
    Ok(())
}

fn reply_when_open(seed: u64, clock: &Arc<Clock>, draws: Draws) -> Result<(), String> {
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(reply_when_open_checked(Shared::new(draws)).await));
    });
    executor.run(vec![task], None);
    out.into_inner()
        .ok_or("the reply_when_open check never finished")?
}

fn close_carried(seed: u64, clock: &Arc<Clock>, draws: Draws) -> Result<(), String> {
    let shared = {
        let mut s = Shared::new(Draws {
            escalate: true,
            between: true,
            ..draws
        });
        Arc::get_mut(&mut s)
            .expect("one reference to the shared state")
            .close_compact = true;
        s
    };
    let gates = gates_for(&shared);
    let wire = Wire {
        shared: Arc::clone(&shared),
        epoch: 0,
        hold: None,
    };
    match epoch(seed, clock, &gates, wire, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(text))) if text == DONE => {}
        outcome => {
            return Err(format!(
                "claude_gates_close_carried: the between-turns compact reference: {outcome:?}"
            ));
        }
    }
    let check_shared = Shared::new(Draws {
        escalate: true,
        between: true,
        ..draws
    });
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(close_checked(&gates, check_shared).await));
    });
    executor.run(vec![task], None);
    out.into_inner()
        .ok_or("the close_carried check never finished")?
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    viewed_round_trip()?;
    let clock = Clock::new();
    let mut rng = Rng::derive(seed, SCOPE);
    let compact = rng.below(COMPACT_ODDS) != 0;
    let (fewest, most) = if compact {
        (COMPACTED_ROUNDS, COMPACTED_MAX_ROUNDS)
    } else {
        (1, MAX_ROUNDS)
    };
    let draws = Draws {
        rounds: fewest + rng.below(most + 1 - fewest),
        reads: rng.below(2) == 1,
        compact,
        receipts: !compact || rng.below(COMPACT_ODDS) != 0,
        escalate: rng.below(COMPACT_ODDS) != 0,
        escalated: match Rng::derive(seed, RETARGET_SCOPE).below(2) {
            0 => ESCALATED,
            _ => ROUTED,
        },
        at_risk: rng.below(2) == 1,
        between: false,
        tasks: Rng::derive(seed, TASKS_SCOPE).below(2) == 1,
        upstream: !compact && Rng::derive(seed, UPSTREAM_SCOPE).below(2) == 1,
        bulk: false,
        bounded: Rng::derive(seed, BOUNDED_SCOPE).below(2) == 1,
    };
    let escalated = (compact && !draws.escalate).then_some(Draws {
        escalate: true,
        ..draws
    });
    let between = compact.then_some(Draws {
        escalate: true,
        between: true,
        ..draws
    });
    crate::host::entered(seed, &clock, || {
        let swept = std::iter::once(draws)
            .chain(escalated)
            .chain(between)
            .try_fold(FNV_OFFSET, |digest, draws| {
                sweep(seed, &clock, &mut rng, draws).map(|swept| fnv(digest, &swept.to_le_bytes()))
            })?;
        if compact {
            close_carried(seed, &clock, draws)?;
        }
        code_calls_compacted(seed, &clock)?;
        turn_cost(seed, &clock, draws)?;
        reply_when_open(seed, &clock, draws)?;
        kept::check(seed, &clock, draws)?;
        pages::check(seed, &clock, draws)?;
        Ok(swept)
    })
}

fn code_calls_compacted(seed: u64, clock: &Arc<Clock>) -> Result<(), String> {
    let draws = Draws {
        rounds: 12,
        reads: false,
        compact: true,
        receipts: true,
        escalate: false,
        escalated: ESCALATED,
        at_risk: false,
        between: false,
        tasks: false,
        upstream: false,
        bulk: false,
        bounded: false,
    };
    let mut ref_shared = Shared::new(draws);
    Arc::get_mut(&mut ref_shared).expect("unique").code_calls = true;
    let ref_gates = gates_for(&ref_shared);
    let ref_wire = Wire {
        shared: Arc::clone(&ref_shared),
        epoch: 0,
        hold: None,
    };
    match epoch(seed, clock, &ref_gates, ref_wire, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(text))) if text == DONE => {}
        outcome => return Err(format!("code_calls reference turn failed: {outcome:?}")),
    }
    let live = ref_shared.bodies.read(Clone::clone);
    let crash = summarized_at(&live).ok_or("code_calls reference turn never compacted")?;
    let mut shared = Shared::new(draws);
    Arc::get_mut(&mut shared).expect("unique").code_calls = true;
    let gates = gates_for(&shared);
    let held = Wire {
        shared: Arc::clone(&shared),
        epoch: 0,
        hold: Some(crash + 1),
    };
    let first = epoch(seed, clock, &gates, held, CRASH_AFTER);
    if first != (Ended::Crashed, None) {
        return Err(format!(
            "code_calls turn never crashed at {crash}: {first:?}"
        ));
    }
    let resumed = Wire {
        shared: Arc::clone(&shared),
        epoch: 1,
        hold: None,
    };
    match epoch(seed, clock, &gates, resumed, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(text))) if text == DONE => {}
        outcome => return Err(format!("code_calls resumed turn failed: {outcome:?}")),
    }
    let _ = refold(seed, clock, &gates, &shared)?;
    Ok(())
}

fn summarized_at(live: &[String]) -> Option<usize> {
    let at = live.iter().position(|body| compacting(body))?;
    live.iter()
        .enumerate()
        .skip(at)
        .find(|(_, body)| !compacting(body))
        .map(|(at, _)| at)
}

fn sweep(seed: u64, clock: &Arc<Clock>, rng: &mut Rng, draws: Draws) -> Result<u64, String> {
    let (live, board) = reference(seed, clock, &Shared::new(draws))?;
    let compacted_at = live.iter().position(|body| compacting(body));
    let settled = compacted_at.map_or(0, |at| at + COMPACTED_GATE);
    let mut crashes =
        vec![usize::try_from(rng.below(live.len() as u64)).expect("a request index fits usize")];
    crashes.extend(
        live.len()
            .checked_sub(settled)
            .filter(|after| *after > 0 && settled > 0)
            .map(|after| {
                settled
                    + usize::try_from(rng.below(after as u64)).expect("a request index fits usize")
            }),
    );
    crashes.extend(
        compacted_at
            .map(|at| at + 1)
            .filter(|after| *after < live.len()),
    );
    crashes.extend(summarized_at(&live));
    crashes.extend(live.iter().position(|body| body.contains(draws.escalated)));
    crashes.extend(live.len().checked_sub(1));
    crashes.sort_unstable();
    crashes.dedup();
    crashes.into_iter().try_fold(FNV_OFFSET, |digest, crash| {
        crash_and_resume(seed, clock, (&live, board.as_ref()), crash, draws)
            .map(|sent| fnv(digest, &sent.to_le_bytes()))
    })
}

fn crash_and_resume(
    seed: u64,
    clock: &Arc<Clock>,
    (live, board): (&[String], Option<&Value>),
    crash: usize,
    draws: Draws,
) -> Result<u64, String> {
    let Draws {
        rounds,
        reads,
        compact,
        receipts,
        escalate,
        escalated,
        at_risk,
        between,
        tasks,
        upstream,
        bulk: _,
        bounded,
    } = draws;
    let shape = format!(
        "rounds {rounds}, crash at request {crash} of {}, reads {reads}, compact {compact}, receipts {receipts}, escalate {escalate} to {escalated}, at risk {at_risk}, between turns {between}, tasks {tasks}, upstream {upstream}, bounded {bounded}",
        live.len()
    );
    let shared = Shared::new(draws);
    let gates = gates_for(&shared);
    let held = Wire {
        shared: Arc::clone(&shared),
        epoch: 0,
        hold: Some(crash),
    };
    let indexed = nanocode::claude::sim::indexed_mid_turn();
    let first = epoch(seed, clock, &gates, held, CRASH_AFTER);
    if first != (Ended::Crashed, None) {
        return Err(format!(
            "the gated Claude turn never crashed ({shape}): {first:?}"
        ));
    }
    let sent = shared.bodies.read(Vec::len);
    let expected = refold(seed, clock, &gates, &shared)?.request;
    let (speculated, spliced) = render(seed, clock, &gates, &shared)?;
    let resumed = Wire {
        shared: Arc::clone(&shared),
        epoch: 1,
        hold: None,
    };
    match epoch(seed, clock, &gates, resumed, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(text))) if text == DONE => {}
        outcome => {
            return Err(format!(
                "the resumed gated Claude turn ({shape}): {outcome:?}"
            ));
        }
    }
    let indexed = nanocode::claude::sim::indexed_mid_turn() - indexed;
    if indexed > 0 {
        return Err(format!(
            "claude_gates_indexed_mid_turn: a facts-only session ({shape}) indexed its fold {indexed} times while a turn was open, dropping the messages the turn's next round reads"
        ));
    }
    let bodies = shared.bodies.read(Clone::clone);
    let resent = bodies
        .get(sent)
        .ok_or("the resumed turn sent no model request")?;
    if let Some(expected) = expected.as_deref().filter(|expected| compacted(expected))
        && model(expected) != model(resent.as_bytes())
    {
        return Err(format!(
            "claude_gates_resume_route: a compacted gate log ({shape}) renders model {:?} where the resumed turn sends {:?}",
            model(expected),
            model(resent.as_bytes())
        ));
    }
    if let Some(expected) = expected
        .as_ref()
        .filter(|expected| !open_round(expected) && !admits(expected, resent))
        && expected.as_slice() != resent.as_bytes()
    {
        let at = first_difference(expected, resent.as_bytes());
        return Err(format!(
            "claude_gates_resume_render: the first request after a crash ({shape}) differs from the refolded gate log at byte {at}: refolded {:?} sent {:?}",
            String::from_utf8_lossy(
                &expected[at.saturating_sub(120)..(at + 120).min(expected.len())]
            ),
            &resent[at.saturating_sub(120)..(at + 120).min(resent.len())]
        ));
    }
    if let Some(expected) = expected
        .as_deref()
        .filter(|expected| admits(expected, resent))
    {
        match speculated.as_deref() {
            Some(speculated) if speculated == resent.as_bytes() => {}
            Some(speculated) => {
                let at = first_difference(speculated, resent.as_bytes());
                return Err(format!(
                    "claude_gates_resume_speculated: the resume renderer's request ({shape}) differs from the resumed turn's first request at byte {at}: rendered {:?} sent {:?}",
                    String::from_utf8_lossy(
                        &speculated[at.saturating_sub(120)..(at + 120).min(speculated.len())]
                    ),
                    &resent[at.saturating_sub(120)..(at + 120).min(resent.len())]
                ));
            }
            None => {
                return Err(format!(
                    "claude_gates_resume_speculated: the resume renderer declines a session closed between turns ({shape}) whose refolded request has {} bytes",
                    expected.len()
                ));
            }
        }
        if let Some(spliced) = spliced.as_deref()
            && spliced != resent.as_bytes()
        {
            let at = first_difference(spliced, resent.as_bytes());
            return Err(format!(
                "claude_gates_resume_spliced: the spliced renderer's request ({shape}) differs from the resumed turn's first request at byte {at}: spliced {:?} sent {:?}",
                String::from_utf8_lossy(
                    &spliced[at.saturating_sub(120)..(at + 120).min(spliced.len())]
                ),
                &resent[at.saturating_sub(120)..(at + 120).min(resent.len())]
            ));
        }
    }
    if !bodies[sent..]
        .iter()
        .any(|body| body.contains(HOST_CRASHED))
    {
        resumed_matches(&shape, live, &bodies[sent..], (crash, compact))?;
    }
    let resent: Value = serde_json::from_str(resent).map_err(|error| error.to_string())?;
    let crashed = crashed_looks(&resent);
    if crashed > 0 {
        return Err(format!(
            "claude_gates_read_rerun: the first request after a crash ({shape}) reports {crashed} read-only calls as interrupted instead of running them again"
        ));
    }
    let last = bodies.last().ok_or("no model request")?;
    let prompts = last.matches(PROMPT).count();
    if prompts != 1 && !last.contains(CONTINUED) {
        return Err(format!(
            "claude_gates_prompt_once: the last request ({shape}) holds the prompt {prompts} times"
        ));
    }
    if summarized_at(live) == Some(crash) && expected.as_deref().is_some_and(compacted) {
        let resumed = shared.board.read(Clone::clone);
        if resumed.as_ref() != board {
            return Err(format!(
                "claude_gates_tasks_carried: a session resumed after a compaction ({shape}) ends with task board {resumed:?} where the uncrashed turn ends with {board:?}"
            ));
        }
    }
    let runs = shared.runs.load(Ordering::Acquire);
    if runs > rounds {
        return Err(format!(
            "claude_gates_effect_once: {runs} tool runs for {rounds} tool calls ({shape})"
        ));
    }
    let ended = refold(seed, clock, &gates, &shared)?;
    if ended.request.as_deref().is_some_and(compacted) && ended.reads.gates >= ended.meter.appends {
        return Err(format!(
            "claude_gates_compaction_root: a compacted session ({shape}) reopens by reading {} of its {} gates",
            ended.reads.gates, ended.meter.appends
        ));
    }
    Ok(bodies
        .iter()
        .fold(FNV_OFFSET, |digest, body| fnv(digest, body.as_bytes())))
}
