use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    io::{BufRead as _, BufReader, Write as _},
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::antigravity::GoogleBuilder as _;
use nanocode::{
    ClaudeClient, Nanocode, PromptRequest, Tools,
    backend::Prompt,
    claude::transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    durability::SessionStore,
};
use nanocode_agent_host::Migrated;
use nanocode_durability_core::{RowStore, StoreError, StoreFuture};
use nanocode_gatelog::{
    ChunkKey, ChunkSink, Encoded, GateError, GateStore, Hash, Head, LiveSink, Opened, Session, Tip,
};
use nanocode_gates::SharedGates;
use nanocode_sync::{Atom, future};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Invariant, Run, workload::Workload};
use crate::rng::Rng;

pub const COVERAGE: &[&str] = &[
    "migrate_claude",
    "migrate_codex",
    "migrate_antigravity",
    "migrate_forked",
    "migrate_jsonl",
    "migrate_rows",
    "migrate_into_sqlite",
    "migrate_into_file",
    "migrate_tool_rounds",
    "migrate_steered",
    "migrate_compacted",
    "migrate_interrupted",
    "migrate_interrupted_dispatched",
    "migrate_interrupted_undispatched",
    "migrate_interrupted_resumed",
    "migrate_interrupted_resent",
    "migrate_interrupted_rounds",
    "migrate_interrupted_steer_consumed",
    "migrate_interrupted_steer_pending",
    "migrate_interrupted_compacted",
    "migrate_code",
    "migrate_interrupted_code",
    "migrate_crash_before",
    "migrate_crash_after",
    "migrate_resumed_seeded",
    "migrate_resumed_recorded",
    "migrate_idempotent",
    "migrate_listed",
    "migrate_transcripts",
    "migrate_requests",
    "migrate_resent",
    "migrate_old_kept",
    "migrate_marker_skipped",
    "migrate_marker_rescanned",
    "migrate_diverged",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    RecordFirst,
    Reseeded,
    CacheKeyUnrestored,
    CountersDropped,
    TurnsDropped,
    UnfinishedDropped,
    UnfinishedSettled,
    RoundsKept,
    SteersKept,
    SteersDropped,
    PartialUnresumed,
    ContextUnreinjected,
    CellsUnreplayed,
    CellsRedispatched,
    CellsDropped,
    MarkerTrusted,
}

pub const ALL: [Mutation; 16] = [
    Mutation::RecordFirst,
    Mutation::Reseeded,
    Mutation::CacheKeyUnrestored,
    Mutation::CountersDropped,
    Mutation::TurnsDropped,
    Mutation::UnfinishedDropped,
    Mutation::UnfinishedSettled,
    Mutation::RoundsKept,
    Mutation::SteersKept,
    Mutation::SteersDropped,
    Mutation::PartialUnresumed,
    Mutation::ContextUnreinjected,
    Mutation::CellsUnreplayed,
    Mutation::CellsRedispatched,
    Mutation::CellsDropped,
    Mutation::MarkerTrusted,
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::RecordFirst => nanocode_gates::sim::Mutation::MigrateRecordFirst.name(),
            Self::Reseeded => nanocode_gates::sim::Mutation::MigrateReseeded.name(),
            Self::CacheKeyUnrestored => "migrate_cache_key_unrestored",
            Self::CountersDropped => "migrate_counters_dropped",
            Self::TurnsDropped => nanocode_gates::sim::Mutation::MigrateTurnsDropped.name(),
            Self::UnfinishedDropped => {
                nanocode_gates::sim::Mutation::MigrateUnfinishedDropped.name()
            }
            Self::UnfinishedSettled => {
                nanocode_gates::sim::Mutation::MigrateUnfinishedSettled.name()
            }
            Self::RoundsKept => "migrate_rounds_kept",
            Self::SteersKept => "migrate_steers_kept",
            Self::SteersDropped => "migrate_steers_dropped",
            Self::PartialUnresumed => nanocode_gates::sim::Mutation::MigratePartialUnresumed.name(),
            Self::ContextUnreinjected => "migrate_context_unreinjected",
            Self::CellsUnreplayed => nanocode_gates::sim::Mutation::CellsUnreplayed.name(),
            Self::CellsRedispatched => nanocode_gates::sim::Mutation::CellsRedispatched.name(),
            Self::CellsDropped => nanocode_gates::sim::Mutation::MigrateCellsDropped.name(),
            Self::MarkerTrusted => nanocode_agent_host::sim::Mutation::MigrateMarkerTrusted.name(),
        }
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::RecordFirst
            | Self::Reseeded
            | Self::CacheKeyUnrestored
            | Self::CountersDropped
            | Self::TurnsDropped
            | Self::UnfinishedDropped
            | Self::UnfinishedSettled
            | Self::RoundsKept
            | Self::SteersKept
            | Self::SteersDropped
            | Self::PartialUnresumed
            | Self::ContextUnreinjected
            | Self::CellsUnreplayed
            | Self::CellsRedispatched
            | Self::CellsDropped
            | Self::MarkerTrusted => Invariant::D1,
        }
    }

    fn install(self) {
        match self {
            Self::RecordFirst => {
                nanocode_gates::sim::mutate(nanocode_gates::sim::Mutation::MigrateRecordFirst);
            }
            Self::Reseeded => {
                nanocode_gates::sim::mutate(nanocode_gates::sim::Mutation::MigrateReseeded);
            }
            Self::CacheKeyUnrestored => nanocode_backend_codex::sim::mutate(
                nanocode_backend_codex::sim::Mutation::FactsCacheKeyUnrestored,
            ),
            Self::CountersDropped => nanocode_backend_antigravity::sim::mutate(
                nanocode_backend_antigravity::sim::Mutation::MigrateCountersDropped,
            ),
            Self::TurnsDropped => {
                nanocode_gates::sim::mutate(nanocode_gates::sim::Mutation::MigrateTurnsDropped);
            }
            Self::UnfinishedDropped => {
                nanocode_gates::sim::mutate(
                    nanocode_gates::sim::Mutation::MigrateUnfinishedDropped,
                );
            }
            Self::UnfinishedSettled => {
                nanocode_gates::sim::mutate(
                    nanocode_gates::sim::Mutation::MigrateUnfinishedSettled,
                );
            }
            Self::RoundsKept => {
                nanocode_durability::sim::mutate(
                    nanocode_durability::sim::Mutation::MigrateRoundsKept,
                );
            }
            Self::SteersKept => {
                nanocode_durability::sim::mutate(
                    nanocode_durability::sim::Mutation::MigrateSteersKept,
                );
            }
            Self::SteersDropped => {
                nanocode_durability::sim::mutate(
                    nanocode_durability::sim::Mutation::MigrateSteersDropped,
                );
            }
            Self::PartialUnresumed => {
                nanocode_gates::sim::mutate(nanocode_gates::sim::Mutation::MigratePartialUnresumed);
            }
            Self::ContextUnreinjected => nanocode_backend_codex::sim::mutate(
                nanocode_backend_codex::sim::Mutation::FactsContextUnreinjected,
            ),
            Self::CellsUnreplayed => {
                nanocode_gates::sim::mutate(nanocode_gates::sim::Mutation::CellsUnreplayed);
            }
            Self::CellsRedispatched => {
                nanocode_gates::sim::mutate(nanocode_gates::sim::Mutation::CellsRedispatched);
            }
            Self::CellsDropped => {
                nanocode_gates::sim::mutate(nanocode_gates::sim::Mutation::MigrateCellsDropped);
            }
            Self::MarkerTrusted => nanocode_agent_host::sim::mutate(
                nanocode_agent_host::sim::Mutation::MigrateMarkerTrusted,
            ),
        }
    }
}

const TOOL: &str = "effect";
const CLAUDE_MODEL: &str = "claude-haiku-5-5";
const GEMINI_MODEL: &str = "gemini-4-neon";
const CODEX_COMPACTION: &str = "\"type\":\"compaction_trigger\"";
const GEMINI_COMPACTION: &str = "Write a continuation summary";
const TIME: &str = "The current local time is: ";
const EXECUTION: &str = "\"last_execution_id\":\"";
const GENERATED: &str = "This summary was generated at ";
const WALL: &str = "Wall time ";
const SECONDS: &str = " seconds";
const BASE_URL: &str = "http://model.sim/v1";
const POLL: Duration = Duration::from_millis(1);
const JOURNAL: &str = "journal";
const ROWS: &str = "rows.sqlite";
const GATES: &str = "gates.sqlite";
const GATE_FILE: &str = "gates";
const MARKER: &str = "gates.migrated";
const OLDER: usize = 100;
const SESSIONS_MAX: u64 = 3;
const TURNS_MAX: u64 = 3;
const ROUNDS_MAX: u64 = 2;
const CRASHES_MAX: u64 = 2;
const EPOCHS_MAX: u64 = 8;
const PLAN_SCOPE: &str = "write_set_migrate_plan";
const INTERRUPT_SCOPE: &str = "write_set_migrate_interrupt";
const CODE_SCOPE: &str = "write_set_migrate_code";
const INTO_SCOPE: &str = "write_set_migrate_into";
const EXEC: &str = "exec";
const EFFECT_CODE: &str = "text(JSON.stringify(await tools.effect({})));";
const CHILD_FLAG: &str = "--write-set-migrate-child";
const CRASHED: u8 = 9;
const SAID: &str = "MIGRATE ";
const BUSY: Duration = Duration::from_secs(10);
const LISTED: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Backend {
    Claude,
    Codex,
    Antigravity,
}

const BACKENDS: [Backend; 3] = [Backend::Claude, Backend::Codex, Backend::Antigravity];

impl Backend {
    const fn covered(self) -> &'static str {
        match self {
            Self::Claude => "migrate_claude",
            Self::Codex => "migrate_codex",
            Self::Antigravity => "migrate_antigravity",
        }
    }

    pub(crate) fn extract(self) -> Arc<dyn nanocode_gates::Extract> {
        match self {
            Self::Claude => Arc::new(nanocode::claude::durability::ClaudeExtract::new(Vec::new())),
            Self::Codex => Arc::new(nanocode_backend_codex::durability::CodexExtract::new(
                false,
                Vec::new(),
            )),
            Self::Antigravity => Arc::new(nanocode_backend_antigravity::AntigravityExtract::new(
                Vec::new(),
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Old {
    Jsonl,
    Rows,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dest {
    Sqlite,
    File,
}

impl Dest {
    fn draw(seed: u64) -> Self {
        if Rng::derive(seed, INTO_SCOPE).below(2) == 0 {
            Self::Sqlite
        } else {
            Self::File
        }
    }

    const fn covered(self) -> &'static str {
        match self {
            Self::Sqlite => "migrate_into_sqlite",
            Self::File => "migrate_into_file",
        }
    }
}

pub(crate) struct TurnShape {
    pub(crate) rounds: u64,
    pub(crate) steer: bool,
    pub(crate) compact: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Interrupt {
    Dispatched,
    Undispatched,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Steered {
    Consumed,
    Pending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Interrupted {
    pub(crate) kind: Interrupt,
    pub(crate) rounds: u64,
    pub(crate) steer: Option<Steered>,
}

pub(crate) struct SessionShape {
    pub(crate) backend: Backend,
    pub(crate) turns: Vec<TurnShape>,
    pub(crate) forked: bool,
    pub(crate) code: bool,
    pub(crate) interrupted: Option<Interrupted>,
    pub(crate) resent: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Crash {
    pub(crate) op: u64,
    pub(crate) after: bool,
}

pub(crate) struct Plan {
    pub(crate) old: Old,
    pub(crate) sessions: Vec<SessionShape>,
    pub(crate) crashes: Vec<Crash>,
}

impl Plan {
    fn draw(seed: u64) -> Self {
        let rng = &mut Rng::derive(seed, PLAN_SCOPE);
        let kinds = &mut Rng::derive(seed, INTERRUPT_SCOPE);
        let codes = &mut Rng::derive(seed, CODE_SCOPE);
        let old = if rng.below(2) == 0 {
            Old::Jsonl
        } else {
            Old::Rows
        };
        let mut sessions: Vec<SessionShape> = (0..=rng.below(SESSIONS_MAX))
            .map(|_| {
                let backend = BACKENDS[rng.below(BACKENDS.len() as u64) as usize];
                let code = codes.below(3) == 0;
                SessionShape {
                    backend,
                    forked: rng.below(3) == 0,
                    turns: (0..=rng.below(TURNS_MAX))
                        .map(|_| {
                            let rounds = rng.below(ROUNDS_MAX + 1);
                            TurnShape {
                                rounds,
                                steer: rounds > 0 && rng.below(2) == 0,
                                compact: rng.below(4) == 0,
                            }
                        })
                        .collect(),
                    code,
                    interrupted: (rng.below(4) == 0).then(|| {
                        let kind = if kinds.below(2) == 0 {
                            Interrupt::Dispatched
                        } else {
                            Interrupt::Undispatched
                        };
                        let rounds = kinds.below(ROUNDS_MAX + 1);
                        let steer = match kinds.below(3) {
                            0 if rounds > 0 => Some(Steered::Consumed),
                            1 if backend != Backend::Antigravity
                                || kind == Interrupt::Dispatched =>
                            {
                                Some(Steered::Pending)
                            }
                            _ => None,
                        };
                        Interrupted {
                            kind,
                            rounds,
                            steer,
                        }
                    }),
                    resent: kinds.below(2) == 0,
                }
            })
            .collect();
        // Ensure at least one non-code session is interrupted with rounds and steers,
        // so the migrate_steers_*, migrate_rounds_kept and migrate_partial_unresumed
        // canaries catch on most seeds.
        let has_steered_interrupt = sessions.iter().any(|s| {
            !s.code
                && s.interrupted
                    .is_some_and(|i| i.rounds > 0 && i.steer.is_some())
        });
        if !has_steered_interrupt {
            if let Some(target) = sessions.iter_mut().rev().find(|s| !s.code) {
                target.interrupted = Some(Interrupted {
                    kind: Interrupt::Dispatched,
                    rounds: 1,
                    steer: Some(Steered::Pending),
                });
            }
        }

        let code_crashed = sessions.iter().any(|s| {
            s.code
                && s.interrupted
                    .is_some_and(|i| i.kind == Interrupt::Dispatched)
        });
        if !code_crashed && let Some(target) = sessions.iter_mut().find(|s| s.code) {
            target.interrupted = Some(Interrupted {
                kind: Interrupt::Dispatched,
                rounds: 0,
                steer: None,
            });
        }

        let span = 2 * sessions.len() as u64;
        let crashes = (0..=rng.below(CRASHES_MAX))
            .map(|_| Crash {
                op: if rng.below(2) == 0 {
                    rng.below(2)
                } else {
                    rng.below(span)
                },
                after: rng.below(2) == 0,
            })
            .collect();
        Self {
            old,
            sessions,
            crashes,
        }
    }
}

pub(crate) fn session_id(session: usize) -> String {
    format!("0190f5a2-7c1e-7000-8000-00{session:010x}")
}

fn fork_id(session: usize) -> String {
    format!("0190f5a2-7c1e-7000-9000-00{session:010x}")
}

fn prompt_text(session: usize, turn: usize) -> String {
    format!("MIGRATEPROMPT-s{session}-t{turn}-END")
}

fn steer_text(session: usize, turn: usize) -> String {
    format!("MIGRATESTEER-s{session}-t{turn}-END")
}

fn interrupted_id(session: usize) -> String {
    format!("s{session}-interrupted")
}

fn next_text(session: usize) -> String {
    format!("MIGRATENEXT-s{session}-END")
}

struct Wire {
    session: usize,
    code: bool,
    bodies: Atom<Vec<String>>,
    script: Atom<VecDeque<bool>>,
    calls: AtomicU64,
    effects: AtomicU64,
    hold: AtomicBool,
    hang_at: AtomicU64,
    stall_at: AtomicU64,
    crashed: AtomicBool,
    entered: AtomicBool,
    released: AtomicBool,
}

impl Wire {
    fn new(session: usize, code: bool) -> Arc<Self> {
        Arc::new(Self {
            session,
            code,
            bodies: Atom::new(Vec::new()),
            script: Atom::new(VecDeque::new()),
            calls: AtomicU64::new(0),
            effects: AtomicU64::new(0),
            hold: AtomicBool::new(false),
            hang_at: AtomicU64::new(u64::MAX),
            stall_at: AtomicU64::new(u64::MAX),
            crashed: AtomicBool::new(false),
            entered: AtomicBool::new(false),
            released: AtomicBool::new(false),
        })
    }

    fn tool(&self) -> (&'static str, Value) {
        if self.code {
            (EXEC, json!({ "code": EFFECT_CODE }))
        } else {
            (TOOL, json!({}))
        }
    }

    fn reply(&self, body: &[u8]) -> (bool, u64) {
        let body = String::from_utf8_lossy(body).into_owned();
        self.bodies.update(|bodies| bodies.push(body.clone()));
        let number = self.calls.fetch_add(1, Ordering::AcqRel);
        (
            self.script.update(VecDeque::pop_front).unwrap_or(false),
            number,
        )
    }

    fn plan(&self, rounds: u64, hold: bool) {
        self.script
            .set((0..rounds).map(|_| true).chain([false]).collect());
        self.hold.store(hold, Ordering::Release);
        self.entered.store(false, Ordering::Release);
        self.released.store(false, Ordering::Release);
    }

    async fn stalled(&self, number: u64) {
        if number >= self.stall_at.load(Ordering::Acquire) {
            self.crashed.store(true, Ordering::Release);
            std::future::pending::<()>().await;
        }
    }

    fn sent(&self) -> Vec<String> {
        self.bodies.read(Clone::clone)
    }
}

struct ClaudeWire(Arc<Wire>);

impl HttpTransport for ClaudeWire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let (tool, number) = self.0.reply(request.body.as_bytes());
            drop(request);
            self.0.stalled(number).await;
            let tag = format!("s{}n{number}", self.0.session);
            let (block, delta, stop) = if tool {
                let (name, input) = self.0.tool();
                (
                    json!({"type": "tool_use", "id": format!("toolu_migrate_{tag}"), "name": name, "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": input.to_string()}),
                    "tool_use",
                )
            } else {
                (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": format!("MIGRATEANSWER-{tag}-END")}),
                    "end_turn",
                )
            };
            let sse = crate::server::events(
                CLAUDE_MODEL,
                &format!("migrate{tag}"),
                &block,
                Some(delta),
                stop,
            );
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                crate::steercarry::event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

struct CodexWire(Arc<Wire>);

impl nanocode::http::Layer for CodexWire {
    fn send<'a>(
        &'a self,
        request: nanocode::http::Request,
        _next: nanocode::http::Next<'a>,
    ) -> nanocode::http::BoxFuture<'a, Result<nanocode::http::Response, nanocode::http::Error>>
    {
        Box::pin(async move {
            let body = request.body.collect().await?;
            drop(request);
            let compacting = String::from_utf8_lossy(&body).contains(CODEX_COMPACTION);
            let (tool, number) = self.0.reply(&body);
            self.0.stalled(number).await;
            let tag = format!("s{}n{number}", self.0.session);
            let id = format!("resp_migrate_{tag}");
            let item = if compacting {
                json!({
                    "type": "compaction",
                    "id": format!("cmp_migrate_{tag}"),
                    "encrypted_content": format!("MIGRATECOMPACTED-{tag}-END"),
                })
            } else if tool && self.0.code {
                json!({
                    "type": "custom_tool_call",
                    "id": format!("ctc_migrate_{tag}"),
                    "call_id": format!("call_migrate_{tag}"),
                    "name": EXEC,
                    "input": EFFECT_CODE,
                })
            } else if tool {
                let (name, input) = self.0.tool();
                json!({
                    "type": "function_call",
                    "id": format!("fc_migrate_{tag}"),
                    "call_id": format!("call_migrate_{tag}"),
                    "name": name,
                    "arguments": input.to_string(),
                })
            } else {
                json!({
                    "type": "message",
                    "id": format!("msg_migrate_{tag}"),
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": format!("MIGRATEANSWER-{tag}-END")}],
                })
            };
            let events = [
                json!({"type": "response.created", "response": {"id": id}}),
                json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
                json!({"type": "response.completed", "response": {"id": id, "status": "completed", "output": [], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}}),
            ];
            let sse: String = events
                .iter()
                .map(|event| {
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap_or_default()
                    )
                })
                .collect();
            Ok(nanocode::http::Response::new(
                nanocode_http::types::StatusCode::OK,
                crate::steercarry::event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

struct GeminiWire(Arc<Wire>);

impl nanocode::http::Sender for GeminiWire {
    fn send(
        &self,
        request: nanocode::http::Request,
    ) -> nanocode::http::BoxFuture<'_, Result<nanocode::http::Response, nanocode::http::Error>>
    {
        Box::pin(async move {
            let url = request.url.clone();
            let body = request.body.collect().await?;
            drop(request);
            let text = format!("{url}\n{}", String::from_utf8_lossy(&body));
            let compacting = text.contains(GEMINI_COMPACTION);
            let (tool, number) = self.0.reply(text.as_bytes());
            self.0.stalled(number).await;
            let tag = format!("s{}n{number}", self.0.session);
            let part = if compacting {
                json!({"text": format!("MIGRATESUMMARY-{tag}-END")})
            } else if tool {
                let (name, input) = self.0.tool();
                json!({"functionCall": {"name": name, "args": input}})
            } else {
                json!({"text": format!("MIGRATEANSWER-{tag}-END")})
            };
            let chunk = json!({
                "candidates": [{"content": {"role": "model", "parts": [part]}, "finishReason": "STOP"}],
                "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 1, "totalTokenCount": 2},
                "modelVersion": GEMINI_MODEL,
            });
            let sse = format!("data: {chunk}\n\n");
            Ok(nanocode::http::Response::new(
                nanocode_http::types::StatusCode::OK,
                crate::memory::event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

fn unwalled(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(WALL) {
        let start = at + WALL.len();
        out.push_str(&rest[..start]);
        rest = &rest[start..];
        let timed = rest
            .find(SECONDS)
            .filter(|end| rest[..*end].chars().all(|c| c.is_ascii_digit() || c == '.'));
        if let Some(end) = timed {
            out.push('T');
            rest = &rest[end..];
        }
    }
    out.push_str(rest);
    out
}

fn untimed(body: &str) -> String {
    let body = unwalled(body);
    let body = body.as_str();
    let mut out = String::with_capacity(body.len());
    let mut rest = body;
    loop {
        let found = [TIME, EXECUTION, GENERATED]
            .into_iter()
            .filter_map(|mark| rest.find(mark).map(|at| (at, mark)))
            .min();
        let Some((at, mark)) = found else {
            break;
        };
        let start = at + mark.len();
        out.push_str(&rest[..start]);
        let end = rest[start..]
            .find(['.', '"'])
            .map_or(rest.len(), |end| start + end);
        rest = &rest[end..];
    }
    out.push_str(rest);
    let mut stamped = out.as_str();
    let mut masked = String::with_capacity(out.len());
    while let Some(at) = stamped.find("\"msg_") {
        let start = at + "\"msg_".len();
        masked.push_str(&stamped[..start]);
        let id = stamped.get(start..start + 36).unwrap_or_default();
        let v7 = id.len() == 36 && id.as_bytes()[8] == b'-' && id.as_bytes()[14] == b'7';
        if v7 {
            masked.push_str("v7");
            stamped = &stamped[start + 36..];
        } else {
            stamped = &stamped[start..];
        }
    }
    masked.push_str(stamped);
    masked
}

fn recovered(body: &str, prompt: &str) -> String {
    let held = format!(r#"","role":"user","content":[{{"type":"input_text","text":"{prompt}"}}]"#);
    let Some(end) = body.find(&held) else {
        return body.to_owned();
    };
    let Some(start) = body[..end].rfind("\"msg_").map(|at| at + "\"msg_".len()) else {
        return body.to_owned();
    };
    format!("{}recovered{}", &body[..start], &body[end..])
}

struct Effect(Arc<Wire>);

impl nanocode::FunctionHandler for Effect {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _input: Value,
        context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        let call = context.call_id().to_owned();
        Box::pin(async move {
            let wire = &self.0;
            let number = wire.effects.fetch_add(1, Ordering::AcqRel);
            wire.entered.store(true, Ordering::Release);
            if number >= wire.hang_at.load(Ordering::Acquire) {
                wire.crashed.store(true, Ordering::Release);
                std::future::pending::<()>().await;
            }
            while wire.hold.load(Ordering::Acquire) && !wire.released.load(Ordering::Acquire) {
                nanocode_platform::sleep(POLL).await;
            }
            Ok(Value::String(format!("MIGRATEEFFECT-{call}-END")))
        })
    }
}

fn runtime(
    backend: Backend,
    code: bool,
    wire: &Arc<Wire>,
    store: SessionStore,
    gates: Option<&nanocode_agent_host::GateLogs>,
    dir: &Path,
) -> Result<Nanocode, String> {
    let tools = Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            TOOL,
            "Run an external effect",
            json!({"type": "object", "properties": {}}),
            Arc::new(Effect(Arc::clone(wire))),
        ))
        .build()
        .map_err(|error| format!("tools: {error}"))?;
    let builder = Nanocode::builder()
        .tools(tools)
        .runner_management(false)
        .workspace(dir.to_owned())
        .durability(store);
    let builder = match gates {
        Some(gates) => builder.gate_turns(Arc::clone(gates.facts())),
        None => builder,
    };
    match backend {
        Backend::Claude => {
            let client = ClaudeClient::messages_api(
                BASE_URL,
                "sk-sim",
                Duration::from_secs(10),
                Duration::from_secs(600),
            )
            .map_err(|error| format!("claude client: {error}"))?
            .with_transport(ClaudeWire(Arc::clone(wire)));
            let harness = nanocode::ClaudeHarness::new(client);
            builder.claude(if code {
                harness
            } else {
                harness.direct_tools_for(|_| true)
            })
        }
        Backend::Codex => {
            let openai = nanocode::OpenAi::builder(nanocode::codex::OpenAiAuth::api_key("sk-sim"))
                .api_base_url(BASE_URL)
                .transport(nanocode::codex::transport::ResponsesTransport::Https)
                .http_layer(CodexWire(Arc::clone(wire)))
                .model(nanocode::codex::Model::Luna)
                .store(false)
                .build()
                .map_err(|error| format!("openai client: {error}"))?;
            let harness = nanocode::CodexHarness::new(openai);
            builder.openai(if code {
                harness
            } else {
                harness.direct_tools_for(|_| true)
            })
        }
        Backend::Antigravity => builder.google({
            let harness = nanocode::antigravity::AntigravityHarness::new();
            if code {
                harness
            } else {
                harness.direct_tools_for(|_| true)
            }
            .endpoint(nanocode::antigravity::Endpoint {
                base_url: "http://model.sim".to_owned(),
                auth: nanocode::antigravity::Auth::ApiKey("sim".to_owned()),
                user_agent: "sim".to_owned(),
                route: nanocode::antigravity::Route::GeminiApi,
                notice: None,
            })
            .sender(Arc::new(GeminiWire(Arc::clone(wire))))
            .app_data(dir.join("antigravity"))
        }),
    }
    .build()
    .map_err(|error| format!("runtime build: {error}"))
}

async fn spawn(
    runtime: &Nanocode,
    backend: Backend,
    id: &str,
) -> nanocode_agent::configuration::AgentResult {
    let spawn = runtime.spawn().session_id(id);
    match backend {
        Backend::Claude => {
            spawn
                .backend::<nanocode::Claude>()
                .model(nanocode::ClaudeModel::Haiku55)
                .build()
                .await
        }
        Backend::Codex => {
            spawn
                .backend::<nanocode::Codex>()
                .model(nanocode::codex::Model::Luna)
                .build()
                .await
        }
        Backend::Antigravity => {
            spawn
                .backend::<crate::antigravitydurable::Gemini>()
                .model(GEMINI_MODEL)
                .build()
                .await
        }
    }
}

fn process<T>(work: impl Future<Output = Result<T, String>>) -> Result<T, String> {
    let runtime = nanocode_executor::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("a process runtime: {error}"))?;
    let result = runtime.block_on(work);
    drop(runtime);
    result
}

async fn old_store(dir: &Path, old: Old) -> Result<SessionStore, String> {
    match old {
        Old::Jsonl => {
            let store = nanocode::JsonlStore::open_home_in_background_with(
                &dir.join(JOURNAL),
                nanocode::JsonlSync::Flush,
            )
            .map_err(|error| format!("open the journal: {error}"))?;
            nanocode::session_store(store).map_err(|error| format!("journal store: {error}"))
        }
        Old::Rows => {
            let mut rows = RowStore::shared(Arc::new(sqlite(&dir.join(ROWS))?));
            rows.migrate()
                .await
                .map_err(|error| format!("migrate the row store: {error}"))?;
            nanocode::session_store(rows).map_err(|error| format!("row store: {error}"))
        }
    }
}

async fn turn(
    agent: &nanocode::Agent,
    wire: &Arc<Wire>,
    session: usize,
    at: usize,
    shape: &TurnShape,
) -> Result<(), String> {
    let request = format!("s{session}-t{at}");
    wire.plan(shape.rounds, shape.steer);
    let started = agent
        .prompt(PromptRequest::new(prompt_text(session, at)).request_id(&request))
        .await
        .map_err(|error| format!("{request} prompt: {error}"))?;
    let control = started.control();
    let over = AtomicBool::new(false);
    let result = async {
        let result = started.result().await;
        over.store(true, Ordering::Release);
        result
    };
    let steerer = async {
        if !shape.steer {
            return Ok(());
        }
        loop {
            if over.load(Ordering::Acquire) {
                wire.released.store(true, Ordering::Release);
                return Ok(());
            }
            if wire.entered.load(Ordering::Acquire) {
                break;
            }
            nanocode_platform::sleep(POLL).await;
        }
        let id = format!("steer-s{session}-t{at}");
        let steered = control
            .steer_with_id(id.clone(), Prompt::new(steer_text(session, at)))
            .await
            .map_err(|error| format!("{id} steer: {error}"));
        wire.released.store(true, Ordering::Release);
        steered
    };
    let (result, steered) = future::join(result, steerer).await;
    steered?;
    let text = result
        .map_err(|error| format!("{request} result: {error}"))?
        .final_message()
        .to_owned();
    if !text.starts_with("MIGRATEANSWER-") {
        return Err(format!("{request} answered {text:?}"));
    }
    if shape.compact {
        wire.plan(0, false);
        agent
            .compact()
            .await
            .map_err(|error| format!("{request} compact: {error}"))?;
    }
    Ok(())
}

async fn interrupt(
    agent: &nanocode::Agent,
    wire: &Arc<Wire>,
    session: usize,
    shape: Interrupted,
) -> Result<(), String> {
    let request = interrupted_id(session);
    let consumed = shape.steer == Some(Steered::Consumed);
    wire.plan(shape.rounds + 1, consumed);
    match shape.kind {
        Interrupt::Dispatched => wire.hang_at.store(
            wire.effects.load(Ordering::Acquire) + shape.rounds,
            Ordering::Release,
        ),
        Interrupt::Undispatched => wire.stall_at.store(
            wire.calls.load(Ordering::Acquire) + shape.rounds,
            Ordering::Release,
        ),
    }
    let started = agent
        .prompt(PromptRequest::new(prompt_text(session, usize::MAX)).request_id(&request))
        .await
        .map_err(|error| format!("{request} prompt: {error}"))?;
    let control = started.control();
    let id = format!("steer-{request}");
    if consumed {
        while !wire.entered.load(Ordering::Acquire) {
            nanocode_platform::sleep(POLL).await;
        }
        control
            .steer_with_id(id.clone(), Prompt::new(steer_text(session, usize::MAX)))
            .await
            .map_err(|error| format!("{id} steer: {error}"))?;
        wire.released.store(true, Ordering::Release);
    }
    while !wire.crashed.load(Ordering::Acquire) {
        nanocode_platform::sleep(POLL).await;
    }
    if shape.steer == Some(Steered::Pending) {
        control
            .steer_with_id(id.clone(), Prompt::new(steer_text(session, usize::MAX)))
            .await
            .map_err(|error| format!("{id} steer: {error}"))?;
    }
    drop(started);
    Ok(())
}

async fn generate(dir: &Path, plan: &Plan) -> Result<(), String> {
    generated(old_store(dir, plan.old).await?, dir, plan).await
}

pub(crate) async fn generated(store: SessionStore, dir: &Path, plan: &Plan) -> Result<(), String> {
    let mut held = Vec::new();
    for (session, shape) in plan.sessions.iter().enumerate() {
        let wire = Wire::new(session, shape.code);
        let runtime = runtime(shape.backend, shape.code, &wire, store.clone(), None, dir)?;
        if shape.code {
            say("cover migrate_code");
        }
        let (agent, events) = spawn(&runtime, shape.backend, &session_id(session))
            .await
            .map_err(|error| format!("spawn session {session}: {error}"))?;
        drop(events);
        for (at, turned) in shape.turns.iter().enumerate() {
            turn(&agent, &wire, session, at, turned).await?;
            if turned.rounds > 0 {
                say("cover migrate_tool_rounds");
            }
            if turned.steer {
                say("cover migrate_steered");
            }
            if turned.compact {
                say("cover migrate_compacted");
            }
        }
        agent
            .flush()
            .await
            .map_err(|error| format!("flush session {session}: {error}"))?;
        if shape.forked {
            let (fork, events) = agent
                .fork(nanocode::ForkRequest::latest().session_id(fork_id(session)))
                .await
                .map_err(|error| format!("fork session {session}: {error}"))?;
            drop(events);
            let shaped = TurnShape {
                rounds: 1,
                steer: false,
                compact: false,
            };
            turn(&fork, &wire, session, shape.turns.len(), &shaped).await?;
            fork.flush()
                .await
                .map_err(|error| format!("flush the fork of session {session}: {error}"))?;
            held.push((None, fork, Arc::clone(&wire)));
        }
        if let Some(interrupted) = shape.interrupted {
            interrupt(&agent, &wire, session, interrupted).await?;
            say("cover migrate_interrupted");
            if shape.code {
                say("cover migrate_interrupted_code");
            }
            say(match interrupted.kind {
                Interrupt::Dispatched => "cover migrate_interrupted_dispatched",
                Interrupt::Undispatched => "cover migrate_interrupted_undispatched",
            });
            if interrupted.rounds > 0 {
                say("cover migrate_interrupted_rounds");
            }
            match interrupted.steer {
                Some(Steered::Consumed) => say("cover migrate_interrupted_steer_consumed"),
                Some(Steered::Pending) => say("cover migrate_interrupted_steer_pending"),
                None => {}
            }
            if shape.turns.last().is_some_and(|turn| turn.compact) {
                say("cover migrate_interrupted_compacted");
            }
        }
        held.push((Some(runtime), agent, wire));
    }
    store
        .flush()
        .await
        .map_err(|error| format!("flush the old store: {error}"))?;
    drop(held);
    Ok(())
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Seen {
    pub(crate) briefs: Vec<(String, Option<String>, u64)>,
    pub(crate) lineage: BTreeMap<String, String>,
    pub(crate) resends: BTreeMap<String, String>,
    pub(crate) transcripts: BTreeMap<String, Vec<String>>,
    pub(crate) requests: BTreeMap<String, Vec<String>>,
}

pub(crate) struct Observed {
    pub(crate) id: String,
    number: usize,
    pub(crate) backend: Backend,
    code: bool,
    resend: Option<(String, String)>,
}

pub(crate) async fn observe(
    stores: &dyn Fn(
        Backend,
    ) -> Result<(SessionStore, Option<nanocode_agent_host::GateLogs>), String>,
    dir: &Path,
    sessions: &[Observed],
) -> Result<Seen, String> {
    let (listing, _) = stores(Backend::Claude)?;
    let listed = listing
        .brief_page(Some(dir), LISTED, |_| true)
        .await
        .map_err(|error| format!("list sessions: {error}"))?;
    let mut briefs: Vec<(String, Option<String>, u64)> = listed
        .into_iter()
        .map(|brief| (brief.session_id, brief.preview, brief.updated_at_ms))
        .collect();
    briefs.sort_by(|left, right| right.2.cmp(&left.2).then_with(|| left.0.cmp(&right.0)));
    let mut lineage = BTreeMap::new();
    let mut resends = BTreeMap::new();
    let mut transcripts = BTreeMap::new();
    let mut requests = BTreeMap::new();
    let mut held = Vec::new();
    for observed in sessions {
        let id = &observed.id;
        let (store, gates) = stores(observed.backend)?;
        let loaded = store
            .load(id)
            .await
            .map_err(|error| format!("load session {id}: {error}"))?;
        let record = &loaded.summary.record.lineage;
        lineage.insert(
            id.clone(),
            format!(
                "root {} parent {:?} origin {:?} depth {}",
                record.root_session_id, record.parent_session_id, record.origin, record.depth
            ),
        );
        drop(loaded);
        let wire = Wire::new(observed.number, observed.code);
        let runtime = runtime(
            observed.backend,
            observed.code,
            &wire,
            store,
            gates.as_ref(),
            dir,
        )?;
        let (agent, events) = runtime
            .open_session(id)
            .await
            .map_err(|error| format!("open session {id}: {error}"))?;
        drop(events);
        wire.plan(0, false);
        if let Some((request, prompt)) = &observed.resend {
            let resent = match agent
                .prompt(PromptRequest::new(prompt.clone()).request_id(request.clone()))
                .await
            {
                Err(error) => format!("refused {error}"),
                Ok(started) => match started.result().await {
                    Ok(result) => format!("finished {:?}", result.final_message()),
                    Err(error) => format!("failed {error}"),
                },
            };
            let calls = wire.calls.load(Ordering::Acquire);
            let finished =
                format!("refused invalid task request: request ID `{request}` already finished");
            let kept = resent.starts_with("finished ") || resent.starts_with(&finished);
            resends.insert(
                format!("{:?} {id}", observed.backend),
                match (calls, kept) {
                    (0, true) => "kept".to_owned(),
                    _ => format!("{resent} after {calls} model calls"),
                },
            );
        }
        wire.plan(0, false);
        agent
            .prompt(PromptRequest::new(next_text(observed.number)).request_id(format!("{id}-next")))
            .await
            .map_err(|error| format!("session {id} next prompt: {error}"))?
            .result()
            .await
            .map_err(|error| format!("session {id} next result: {error}"))?;
        let transcript = agent
            .transcript()
            .await
            .map_err(|error| format!("session {id} transcript: {error}"))?
            .into_iter()
            .map(|message| unwalled(&format!("{:?} {}", message.role(), message.content())))
            .collect();
        transcripts.insert(id.clone(), transcript);
        let prompt = prompt_text(observed.number, usize::MAX);
        requests.insert(
            id.clone(),
            wire.sent()
                .iter()
                .map(|body| recovered(&untimed(body), &prompt))
                .collect(),
        );
        held.push((runtime, agent));
    }
    drop(held);
    Ok(Seen {
        briefs,
        lineage,
        resends,
        transcripts,
        requests,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    Never,
    At(Crash),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Crashes {
    Exit,
    Fail,
}

const CRASHED_WRITE: &str = "the migration crashed at this write";

struct CrashGates {
    inner: SharedGates,
    fault: Fault,
    crashes: Crashes,
    writes: Arc<AtomicU64>,
    dead: AtomicBool,
}

fn crash() -> ! {
    say("crashed");
    std::process::exit(i32::from(CRASHED))
}

impl CrashGates {
    async fn write<T>(&self, write: impl Future<Output = T>, crashed: impl FnOnce() -> T) -> T {
        if self.dead.load(Ordering::Acquire) {
            return crashed();
        }
        let op = self.writes.fetch_add(1, Ordering::AcqRel);
        match self.fault {
            Fault::At(crash) if crash.op == op => {
                if crash.after {
                    drop(write.await);
                }
                match self.crashes {
                    Crashes::Exit => self::crash(),
                    Crashes::Fail => {
                        self.dead.store(true, Ordering::Release);
                        crashed()
                    }
                }
            }
            Fault::Never | Fault::At(_) => write.await,
        }
    }
}

impl GateStore for CrashGates {
    fn keeps_records(&self) -> bool {
        self.inner.keeps_records()
    }

    fn put_record<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.write(self.inner.put_record(session, body), stored_crash))
    }

    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        self.inner.records()
    }

    fn keeps_cells(&self) -> bool {
        self.inner.keeps_cells()
    }

    fn put_cells<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.write(self.inner.put_cells(session, body), stored_crash))
    }

    fn cells<'a>(
        &'a self,
        session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        self.inner.cells(session)
    }

    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.claim(session)
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        self.inner.tip(session)
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(self.write(self.inner.append(session, head, gate), gate_crash))
    }

    fn append_templated<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
        templates: &'a [Hash],
        uploads: &'a [(Hash, &'a [u8])],
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(
            self.write(
                self.inner
                    .append_templated(session, head, gate, templates, uploads),
                gate_crash,
            ),
        )
    }

    fn open<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Opened, StoreError>> {
        self.inner.open(session, sink)
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.live(session, sink)
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.chunks(session, keys, sink)
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        self.inner.template(digest)
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.write(self.inner.put_template(digest, body), stored_crash))
    }
}

fn stored_crash() -> Result<(), StoreError> {
    Err(StoreError::Backend(CRASHED_WRITE.to_owned()))
}

fn gate_crash() -> Result<Head, GateError> {
    Err(GateError::Backend(StoreError::Backend(
        CRASHED_WRITE.to_owned(),
    )))
}

fn sqlite(path: &Path) -> Result<nanocode_store_sqlite::Sqlite, String> {
    nanocode_store_sqlite::Sqlite::waiting(path, nanocode_store_sqlite::Synchronous::Full, BUSY)
        .map_err(|error| format!("open {}: {error}", path.display()))
}

async fn gates(dir: &Path, into: Dest) -> Result<SharedGates, String> {
    Ok(match into {
        Dest::Sqlite => Arc::new(
            nanocode_gatelog::SqlGates::sole(Arc::new(sqlite(&dir.join(GATES))?))
                .await
                .map_err(|error| format!("open the gate log: {error}"))?,
        ),
        Dest::File => Arc::new(
            nanocode_store_jsonl::LocalGates::open(&dir.join(GATE_FILE))
                .map_err(|error| format!("open the gate file: {error}"))?,
        ),
    })
}

fn extract(family: &nanocode::HarnessFamily) -> Option<Arc<dyn nanocode_gates::Extract>> {
    BACKENDS
        .into_iter()
        .find(|backend| match backend {
            Backend::Claude => *family == nanocode::HarnessFamily::Claude,
            Backend::Codex => *family == nanocode::HarnessFamily::Codex,
            Backend::Antigravity => family.as_str() == nanocode::antigravity::FAMILY,
        })
        .map(Backend::extract)
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Outcome {
    Seeded,
    Recorded,
    Done,
    Diverged,
    Unsupported,
}

impl From<&Migrated> for Outcome {
    fn from(migrated: &Migrated) -> Self {
        match migrated {
            Migrated::Seeded => Self::Seeded,
            Migrated::Recorded => Self::Recorded,
            Migrated::Done => Self::Done,
            Migrated::Diverged => Self::Diverged,
            Migrated::Unsupported(_) => Self::Unsupported,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct Migration {
    pub(crate) sessions: Vec<(String, Outcome)>,
    pub(crate) writes: u64,
}

async fn migrate(dir: &Path, old: Old, into: Dest, fault: Fault) -> Result<Migration, String> {
    let inner = gates(dir, into).await?;
    match old {
        Old::Jsonl => {
            let (gates, writes) = crashing(inner, fault, Crashes::Exit);
            let migrated = nanocode_agent_host::migrate_journal(
                &dir.join(JOURNAL),
                &gates,
                &dir.join(MARKER),
                &extract,
                &<nanocode::Defaults as nanocode::CheckpointFormats>::register_formats,
            )
            .await
            .map_err(|error| format!("migrate: {error}"))?;
            Ok(migration(&migrated, &writes))
        }
        Old::Rows => {
            let store = old_store(dir, old).await?;
            migrated_into(&store, inner, fault, Crashes::Exit).await
        }
    }
}

fn crashing(inner: SharedGates, fault: Fault, crashes: Crashes) -> (SharedGates, Arc<AtomicU64>) {
    let writes = Arc::new(AtomicU64::new(0));
    let gates: SharedGates = Arc::new(CrashGates {
        inner,
        fault,
        crashes,
        writes: Arc::clone(&writes),
        dead: AtomicBool::new(false),
    });
    (gates, writes)
}

pub(crate) async fn migrated_into(
    store: &SessionStore,
    inner: SharedGates,
    fault: Fault,
    crashes: Crashes,
) -> Result<Migration, String> {
    let (gates, writes) = crashing(inner, fault, crashes);
    let migrated = nanocode_agent_host::migrate_sessions(store, &gates, &extract)
        .await
        .map_err(|error| format!("migrate: {error}"))?;
    Ok(migration(&migrated, &writes))
}

fn migration(migrated: &[(String, Migrated)], writes: &AtomicU64) -> Migration {
    Migration {
        sessions: migrated
            .iter()
            .map(|(session, migrated)| (session.clone(), Outcome::from(migrated)))
            .collect(),
        writes: writes.load(Ordering::Acquire),
    }
}

fn continued(plan: &Plan) -> Option<usize> {
    plan.sessions.iter().position(|shape| {
        shape.interrupted.is_none() && !shape.code && shape.backend == Backend::Claude
    })
}

async fn older(dir: &Path, plan: &Plan) -> Result<(), String> {
    let store = old_store(dir, plan.old).await?;
    let shape = TurnShape {
        rounds: 1,
        steer: false,
        compact: false,
    };
    let number = OLDER + plan.sessions.len();
    let wire = Wire::new(number, false);
    let first = runtime(Backend::Claude, false, &wire, store.clone(), None, dir)?;
    let (agent, events) = spawn(&first, Backend::Claude, &session_id(number))
        .await
        .map_err(|error| format!("spawn the older release's session: {error}"))?;
    drop(events);
    turn(&agent, &wire, number, 0, &shape).await?;
    let mut held = vec![(first, agent)];
    if let Some(at) = continued(plan) {
        let wire = Wire::new(OLDER + at, false);
        let reopened = runtime(Backend::Claude, false, &wire, store.clone(), None, dir)?;
        let (agent, events) = reopened
            .open_session(&session_id(at))
            .await
            .map_err(|error| format!("reopen session {at} in the older release: {error}"))?;
        drop(events);
        turn(&agent, &wire, OLDER + at, 0, &shape).await?;
        held.push((reopened, agent));
    }
    for (_, agent) in &held {
        agent
            .flush()
            .await
            .map_err(|error| format!("flush the older release's session: {error}"))?;
    }
    store
        .flush()
        .await
        .map_err(|error| format!("flush the older release's journal: {error}"))?;
    drop(held);
    Ok(())
}

fn rescanned(
    run: &mut Run,
    root: &Path,
    plan: &Plan,
    mutation: Option<Mutation>,
) -> Result<Vec<String>, String> {
    let mut wrong = Vec::new();
    let untouched: Migration = answer(
        child(run, root, "migrate", Fault::Never, mutation)?,
        "migrated",
    )?;
    if untouched.sessions.is_empty() && untouched.writes == 0 {
        run.cover("migrate_marker_skipped");
    } else {
        wrong.push(format!(
            "a migration of an unchanged journal wrote {} times and answered {:?}",
            untouched.writes, untouched.sessions
        ));
    }
    child(run, root, "older", Fault::Never, mutation)?;
    let after: Migration = answer(
        child(run, root, "migrate", Fault::Never, mutation)?,
        "migrated",
    )?;
    let outcome = |id: &str| {
        after
            .sessions
            .iter()
            .find(|(session, _)| session == id)
            .map(|(_, outcome)| outcome)
    };
    let added = session_id(OLDER + plan.sessions.len());
    if outcome(&added) == Some(&Outcome::Seeded) {
        run.cover("migrate_marker_rescanned");
    } else {
        wrong.push(format!(
            "a session an older release wrote after the marker migrated as {:?}",
            outcome(&added)
        ));
    }
    if let Some(at) = continued(plan) {
        if outcome(&session_id(at)) == Some(&Outcome::Diverged) {
            run.cover("migrate_diverged");
        } else {
            wrong.push(format!(
                "session {at}, continued by an older release after it migrated, answered {:?}",
                outcome(&session_id(at))
            ));
        }
    }
    Ok(wrong)
}

async fn migrated_seen(dir: &Path, into: Dest, sessions: &[Observed]) -> Result<Seen, String> {
    let gates = gates(dir, into).await?;
    let stores = |backend: Backend| {
        let (store, logs) =
            nanocode_agent_host::gate_sessions(Arc::clone(&gates), backend.extract());
        let store =
            nanocode::session_store(store).map_err(|error| format!("gate store: {error}"))?;
        Ok((store, Some(logs)))
    };
    let seen = observe(&stores, dir, sessions).await?;
    for observed in sessions {
        let (written, tabled) = crate::gatetable::tabled(gates.as_ref(), &observed.id).await?;
        if tabled > 0 {
            return Err(format!(
                "session {} wrote {tabled} of its {written} gates at gate record version {} while gatelog {} is the default",
                observed.id,
                nanocode_gatelog::formats::VERSION,
                nanocode_gatelog::formats::writable()
            ));
        }
    }
    Ok(seen)
}

fn copy_dir(from: &Path, to: &Path) -> Result<(), String> {
    let mut pending = vec![(from.to_owned(), to.to_owned())];
    while let Some((from, to)) = pending.pop() {
        std::fs::create_dir_all(&to)
            .map_err(|error| format!("create {}: {error}", to.display()))?;
        let entries = std::fs::read_dir(&from)
            .map_err(|error| format!("read {}: {error}", from.display()))?;
        for entry in entries {
            let entry = entry.map_err(|error| format!("read an entry: {error}"))?;
            let path = entry.path();
            let target = to.join(entry.file_name());
            if path.is_dir() {
                pending.push((path, target));
            } else {
                std::fs::copy(&path, &target)
                    .map_err(|error| format!("copy {}: {error}", path.display()))?;
            }
        }
    }
    Ok(())
}

fn diverged(left: &[String], right: &[String]) -> String {
    let Some((at, (left, right))) = left
        .iter()
        .zip(right)
        .enumerate()
        .find(|(_, (left, right))| left != right)
    else {
        return format!("migrated sent {} requests, old {}", left.len(), right.len());
    };
    format!("request {at} differs, {}", parted(left, right))
}

fn parted(left: &str, right: &str) -> String {
    let at = left
        .char_indices()
        .zip(right.chars())
        .find(|((_, mine), theirs)| mine != theirs)
        .map_or(left.len().min(right.len()), |((at, _), _)| at);
    let from = left[..at]
        .char_indices()
        .rev()
        .nth(200)
        .map_or(0, |(at, _)| at);
    let tail = |text: &str| text[from..].chars().take(600).collect::<String>();
    format!(
        "they part at byte {at}:\nmigrated ...{}\nold      ...{}",
        tail(left),
        tail(right)
    )
}

fn scratch(seed: u64) -> Result<PathBuf, String> {
    let dir = std::env::temp_dir().join(format!(
        "nanocode-sim-migrate-{}-{seed}",
        std::process::id()
    ));
    if dir.exists() {
        std::fs::remove_dir_all(&dir)
            .map_err(|error| format!("clear {}: {error}", dir.display()))?;
    }
    std::fs::create_dir_all(&dir).map_err(|error| format!("create {}: {error}", dir.display()))?;
    Ok(dir)
}

fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    drop(writeln!(out, "{SAID}{line}"));
    drop(out.flush());
}

impl Observed {
    pub(crate) fn of(plan: &Plan) -> Vec<Self> {
        let mut moved = Vec::new();
        for (number, shape) in plan.sessions.iter().enumerate() {
            let last = shape.turns.len() - 1;
            moved.push(Self {
                id: session_id(number),
                number,
                backend: shape.backend,
                code: shape.code,
                resend: match shape.interrupted {
                    Some(_) => shape
                        .resent
                        .then(|| (interrupted_id(number), prompt_text(number, usize::MAX))),
                    None => Some((format!("s{number}-t{last}"), prompt_text(number, last))),
                },
            });
            if shape.forked {
                moved.push(Self {
                    id: fork_id(number),
                    number,
                    backend: shape.backend,
                    code: shape.code,
                    resend: Some((
                        format!("s{number}-t{}", shape.turns.len()),
                        prompt_text(number, shape.turns.len()),
                    )),
                });
            }
        }
        moved
    }
}

fn phase(root: &Path, seed: u64, phase: &str, fault: Fault) -> Result<(), String> {
    let plan = Plan::draw(seed);
    let into = Dest::draw(seed);
    let sessions = Observed::of(&plan);
    let old = root.join("old");
    let baseline = root.join("baseline");
    match phase {
        "generate" => process(generate(&old, &plan)),
        "observe-old" => {
            let seen = process(async {
                let store = old_store(&baseline, plan.old).await?;
                let stores = |_| Ok((store.clone(), None));
                observe(&stores, &old, &sessions).await
            })?;
            let seen = serde_json::to_string(&seen).map_err(|error| error.to_string())?;
            say(&format!("seen {seen}"));
            Ok(())
        }
        "observe-new" => {
            let seen = process(migrated_seen(&old, into, &sessions))?;
            let seen = serde_json::to_string(&seen).map_err(|error| error.to_string())?;
            say(&format!("seen {seen}"));
            Ok(())
        }
        "older" => process(older(&old, &plan)),
        "migrate" => {
            let migrated = process(migrate(&old, plan.old, into, fault))?;
            let migrated = serde_json::to_string(&migrated).map_err(|error| error.to_string())?;
            say(&format!("migrated {migrated}"));
            Ok(())
        }
        other => Err(format!("no migrate phase {other}")),
    }
}

pub fn child_main(args: &[String]) -> ExitCode {
    let parsed = (|| {
        let root = PathBuf::from(args.first()?);
        let seed = args.get(1)?.parse::<u64>().ok()?;
        let phase = args.get(2)?.clone();
        let fault = match (args.get(3)?.as_str(), args.get(4)?.as_str()) {
            ("-", _) => Fault::Never,
            (op, after) => Fault::At(Crash {
                op: op.parse().ok()?,
                after: after == "after",
            }),
        };
        let mutation = match args.get(5)?.as_str() {
            "none" => None,
            name => Some(ALL.into_iter().find(|mutation| mutation.name() == name)?),
        };
        Some((root, seed, phase, fault, mutation))
    })();
    let Some((root, seed, name, fault, mutation)) = parsed else {
        say("error the child's arguments do not parse");
        return ExitCode::FAILURE;
    };
    if let Some(mutation) = mutation {
        mutation.install();
    }
    match phase(&root, seed, &name, fault) {
        Ok(()) => {
            say("done");
            ExitCode::SUCCESS
        }
        Err(error) => {
            say(&format!("error {}", error.replace('\n', " ")));
            ExitCode::FAILURE
        }
    }
}

enum Ended {
    Done(Vec<(String, String)>),
    Crashed,
}

fn child(
    run: &mut Run,
    root: &Path,
    name: &str,
    fault: Fault,
    mutation: Option<Mutation>,
) -> Result<Ended, String> {
    let executable =
        std::env::current_exe().map_err(|error| format!("the simulator's executable: {error}"))?;
    let (op, after) = match fault {
        Fault::Never => ("-".to_owned(), "-"),
        Fault::At(crash) => (
            crash.op.to_string(),
            if crash.after { "after" } else { "before" },
        ),
    };
    let mut spawned = Command::new(executable)
        .arg(CHILD_FLAG)
        .arg(root)
        .arg(run.seed.to_string())
        .arg(name)
        .arg(op)
        .arg(after)
        .arg(mutation.map_or("none", Mutation::name))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|error| format!("spawn the {name} child: {error}"))?;
    let stdout = spawned
        .stdout
        .take()
        .ok_or_else(|| format!("the {name} child has no stdout"))?;
    let mut said = Vec::new();
    for line in BufReader::new(stdout).lines() {
        let line = line.map_err(|error| format!("read the {name} child: {error}"))?;
        let Some(rest) = line.strip_prefix(SAID) else {
            continue;
        };
        let (word, rest) = rest.split_once(' ').unwrap_or((rest, ""));
        match word {
            "cover" => {
                if let Some(point) = COVERAGE.iter().find(|point| **point == rest) {
                    run.cover(point);
                }
            }
            "error" => return Err(format!("the {name} child: {rest}")),
            _ => said.push((word.to_owned(), rest.to_owned())),
        }
    }
    let status = spawned
        .wait()
        .map_err(|error| format!("wait for the {name} child: {error}"))?;
    match status.code() {
        Some(0) => Ok(Ended::Done(said)),
        Some(code) if code == i32::from(CRASHED) && fault != Fault::Never => Ok(Ended::Crashed),
        code => Err(format!("the {name} child exited {code:?}")),
    }
}

fn answer<T: serde::de::DeserializeOwned>(ended: Ended, word: &str) -> Result<T, String> {
    let Ended::Done(said) = ended else {
        return Err(format!("a child crashed before it said {word}"));
    };
    let (_, json) = said
        .into_iter()
        .find(|(said, _)| said == word)
        .ok_or_else(|| format!("a child never said {word}"))?;
    serde_json::from_str(&json).map_err(|error| format!("a child's {word}: {error}"))
}

fn scenario(run: &mut Run, root: &Path, mutation: Option<Mutation>) -> Result<(), String> {
    let plan = Plan::draw(run.seed);
    run.cover(match plan.old {
        Old::Jsonl => "migrate_jsonl",
        Old::Rows => "migrate_rows",
    });
    run.cover(Dest::draw(run.seed).covered());
    for shape in &plan.sessions {
        run.cover(shape.backend.covered());
        if shape.forked {
            run.cover("migrate_forked");
        }
    }
    let old = root.join("old");
    let baseline = root.join("baseline");
    std::fs::create_dir_all(&old).map_err(|error| format!("create the old home: {error}"))?;
    child(run, root, "generate", Fault::Never, mutation)?;
    copy_dir(&old, &baseline)?;
    let sessions = Observed::of(&plan);
    let expected: Seen = answer(
        child(run, root, "observe-old", Fault::Never, mutation)?,
        "seen",
    )?;
    let mut faults: VecDeque<Crash> = plan.crashes.iter().copied().collect();
    let mut epochs = 0;
    let first: Migration = loop {
        epochs += 1;
        if epochs > EPOCHS_MAX {
            return Err(format!(
                "the migration did not finish in {EPOCHS_MAX} processes"
            ));
        }
        let fault = faults.pop_front().map_or(Fault::Never, Fault::At);
        match child(run, root, "migrate", fault, mutation)? {
            Ended::Crashed => run.cover(match fault {
                Fault::At(crash) if crash.after => "migrate_crash_after",
                Fault::At(_) | Fault::Never => "migrate_crash_before",
            }),
            done @ Ended::Done(_) => break answer(done, "migrated")?,
        }
    };
    run.checked(Invariant::D1);
    let mut wrong = Vec::new();
    for (session, outcome) in &first.sessions {
        match outcome {
            Outcome::Unsupported | Outcome::Diverged => {
                wrong.push(format!("session {session} was kept: {outcome:?}"));
            }
            Outcome::Seeded => {}
            Outcome::Recorded => run.cover("migrate_resumed_seeded"),
            Outcome::Done => run.cover("migrate_resumed_recorded"),
        }
    }
    let planned = plan.sessions.len() + plan.sessions.iter().filter(|shape| shape.forked).count();
    if first.sessions.len() != planned {
        wrong.push(format!(
            "the migration answered {} sessions, not {planned}",
            first.sessions.len(),
        ));
    }
    let again: Migration = answer(
        child(run, root, "migrate", Fault::Never, mutation)?,
        "migrated",
    )?;
    let settled = again
        .sessions
        .iter()
        .all(|(_, outcome)| *outcome == Outcome::Done);
    if again.writes == 0 && settled {
        run.cover("migrate_idempotent");
    } else {
        wrong.push(format!(
            "a second migration wrote {} times and answered {:?}",
            again.writes, again.sessions
        ));
    }
    let present = match plan.old {
        Old::Jsonl => old.join(JOURNAL).is_dir(),
        Old::Rows => old.join(ROWS).is_file(),
    };
    if present {
        run.cover("migrate_old_kept");
    } else {
        wrong.push("the migration removed the old files".to_owned());
    }
    let seen: Seen = answer(
        child(run, root, "observe-new", Fault::Never, mutation)?,
        "seen",
    )?;
    if seen.briefs == expected.briefs {
        run.cover("migrate_listed");
    } else {
        wrong.push(format!(
            "migrated sessions list {:?}, the old store lists {:?}",
            seen.briefs, expected.briefs
        ));
    }
    if seen.lineage != expected.lineage {
        wrong.push(format!(
            "migrated sessions descend {:?}, the old store's {:?}",
            seen.lineage, expected.lineage
        ));
    }
    if seen.resends == expected.resends {
        run.cover("migrate_resent");
    } else {
        wrong.push(format!(
            "migrated sessions answer a resent request {:?}, the old store's {:?}",
            seen.resends, expected.resends
        ));
    }
    if seen.transcripts == expected.transcripts {
        run.cover("migrate_transcripts");
    } else {
        wrong.push(format!(
            "migrated transcripts {:?}, the old store's {:?}",
            seen.transcripts, expected.transcripts
        ));
    }
    let mut equal = true;
    for session in &sessions {
        let (left, right) = (
            seen.requests
                .get(&session.id)
                .map_or(&[][..], Vec::as_slice),
            expected
                .requests
                .get(&session.id)
                .map_or(&[][..], Vec::as_slice),
        );
        if left != right || right.is_empty() {
            equal = false;
            wrong.push(format!(
                "{:?} session {}'s requests after migration differ: {}",
                session.backend,
                session.id,
                diverged(left, right)
            ));
        } else if plan.sessions[session.number].interrupted.is_some()
            && session.id == session_id(session.number)
        {
            run.cover(match session.resend {
                Some(_) => "migrate_interrupted_resent",
                None => "migrate_interrupted_resumed",
            });
        }
    }
    if equal {
        run.cover("migrate_requests");
    }
    for (session, preview, _) in &expected.briefs {
        run.mix(format!("{session} {preview:?}").as_bytes());
    }
    run.mix(format!("{:?}", first.sessions).as_bytes());
    if plan.old == Old::Jsonl {
        wrong.extend(rescanned(run, root, &plan, mutation)?);
    }
    if let Some(first) = wrong.first() {
        run.fail(Invariant::D1, format!("migrate: {first}"));
    }
    Ok(())
}

pub fn drive(run: &mut Run, _workload: &Workload) {
    let mutation = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::Migrate(*mutation)));
    let outcome = scratch(run.seed).and_then(|dir| {
        let outcome = scenario(run, &dir, mutation);
        drop(std::fs::remove_dir_all(&dir));
        outcome
    });
    if let Err(error) = outcome {
        run.fail(Invariant::D1, format!("migrate: {error}"));
    }
}
