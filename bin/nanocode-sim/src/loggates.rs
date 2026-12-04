use std::{sync::Arc, time::Duration};

use nanocode::{
    ClaudeClient, Nanocode, PromptRequest, Tools,
    claude::transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
};
use nanocode_gatelog::{GateStore, INLINE_MAX, MemoryGates, WHOLE_MAX};
use nanocode_log_query::{PrefixClassifier, QueryBounds, ReadOnlySql, ScopeMeta, SessionSetup};
use nanocode_log_query_runtime::{GateLogIndex, GateSessions};
use nanocode_sync::{Atom, block_on};
use nanocode_tool_host::effects::EffectClass;
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended},
    rng::{FNV_OFFSET, Rng, fnv},
    steercarry::{epoch, event_stream},
};

const BASE_URL: &str = "http://model.sim/v1";
const MODEL: &str = "claude-haiku-5-5";
const TOOLS: [&str; 5] = [
    "ledger_scan",
    "ledger_write",
    "ledger_read",
    "ledger_blob",
    "ledger_page",
];
const PROMPT: &str = "LQPROMPT";
const REPLY: &str = "LQREPLY";
const ROW: &str = "LQROW";
const SESSIONS: [(&str, &str, bool); 3] = [
    ("0190f5a2-7c1e-7000-8000-00000010a001", "acme", false),
    ("0190f5a2-7c1e-7000-8000-00000010a002", "globex", false),
    ("0190f5a2-7c1e-7000-8000-00000010a003", "acme", true),
];

type Store = Arc<dyn GateStore + Send + Sync>;

#[derive(Clone, Copy, Debug)]
enum Backend {
    Memory,
    Shard,
    Log,
}

impl Backend {
    const ALL: [Self; 3] = [Self::Memory, Self::Shard, Self::Log];

    const fn name(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Shard => "do_shard",
            Self::Log => "pg_log",
        }
    }
}

async fn open(backend: Backend) -> Result<Store, String> {
    Ok(match backend {
        Backend::Memory => Arc::new(MemoryGates::new()),
        Backend::Shard => crate::formats::shard_gates().await?,
        Backend::Log => crate::formats::log_gates().await?,
    })
}

struct Wire {
    calls: Atom<u64>,
    tool: usize,
    reply: String,
}

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            drop(request);
            let call = self.calls.update(|calls| {
                *calls += 1;
                *calls
            });
            let (block, delta, stop) = if call % 2 == 1 {
                (
                    json!({"type": "tool_use", "id": format!("toolu_lq{call}"), "name": TOOLS[self.tool], "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": "{}"}),
                    "tool_use",
                )
            } else {
                (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": format!("{} {}", self.reply, call / 2)}),
                    "end_turn",
                )
            };
            let sse = crate::server::events(MODEL, "lq", &block, Some(delta), stop);
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

struct Ledger;

impl nanocode::FunctionHandler for Ledger {
    fn call<'a>(
        &'a self,
        name: &'a str,
        _input: Value,
        context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        let row = match name {
            "ledger_blob" => format!("{ROW} {name} {}", "b".repeat(2 * INLINE_MAX)),
            "ledger_page" => format!("{ROW} {name} {}", "p".repeat(WHOLE_MAX + INLINE_MAX)),
            _ => format!("{ROW} {name} {}", context.call_id()),
        };
        Box::pin(async move { Ok(Value::String(row)) })
    }
}

struct Effects(EffectClass);

impl nanocode_gates::Tools for Effects {
    fn effect(&self, _tool: &str) -> EffectClass {
        self.0
    }
}

fn runtime(
    store: &Store,
    wire: Arc<Wire>,
    effect: EffectClass,
) -> Result<(Nanocode, Arc<nanocode_gates::GateFacts>), String> {
    let facts = Arc::new(nanocode_gates::GateFacts::new(nanocode_gates::GateConfig {
        store: Arc::clone(store),
        policy: nanocode_gates::Policy {
            codec: nanocode_gatelog::Codec::Plain,
            at_risk: nanocode_gatelog::AtRisk { max: None },
            seen: nanocode_gates::Window::Turns(1),
            thinking: nanocode_gatelog::ThinkingRetention::Session,
        },
        extract: Arc::new(nanocode::claude::durability::ClaudeExtract::new(Vec::new())),
        tools: Arc::new(Effects(effect)),
        workspace: None,
    }));
    let claude = ClaudeClient::messages_api(
        BASE_URL,
        "sk-sim",
        Duration::from_secs(10),
        Duration::from_secs(600),
    )
    .map_err(|error| format!("claude client: {error}"))?
    .with_transport(SharedWire(wire));
    let mut tools = Tools::builder().without_defaults();
    for name in TOOLS {
        tools = tools.tool(nanocode::FunctionTool::new(
            name,
            "Read one ledger row",
            json!({"type": "object", "properties": {}}),
            Arc::new(Ledger),
        ));
    }
    Nanocode::builder()
        .runner_management(false)
        .tools(tools.build().map_err(|error| format!("tools: {error}"))?)
        .gates(Arc::clone(&facts))
        .claude(nanocode::ClaudeHarness::new(claude).direct_tools_for(|_| true))
        .build()
        .map(|runtime| (runtime, facts))
        .map_err(|error| format!("runtime build: {error}"))
}

#[derive(Default)]
struct Bound(Atom<std::collections::BTreeMap<String, Arc<nanocode_gates::GateFacts>>>);

impl nanocode_log_query_runtime::GateExtracts for Bound {
    fn extract(&self, session: &str) -> Option<Arc<dyn nanocode_gates::Extract>> {
        self.0
            .read(|bound| bound.get(session).and_then(|facts| facts.bound(session)))
    }
}

struct SharedWire(Arc<Wire>);

impl HttpTransport for SharedWire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        self.0.post(request)
    }
}

fn prompt(seed: u64, session: usize, turn: u64) -> String {
    format!("{PROMPT}{seed}x{session}x{turn} look at the ledger")
}

fn reply(seed: u64, session: usize) -> String {
    format!("{REPLY}{seed}x{session}")
}

async fn turns(
    store: &Store,
    seed: u64,
    effect: EffectClass,
    plan: &[(usize, u64)],
    wires: &[Arc<Wire>],
    bound: &Bound,
) -> Result<(), String> {
    for &(session, count) in plan {
        let (runtime, facts) = runtime(store, Arc::clone(&wires[session]), effect)?;
        bound
            .0
            .update(|bound| bound.insert(SESSIONS[session].0.to_owned(), Arc::clone(&facts)));
        let (agent, events) = runtime
            .spawn()
            .session_id(SESSIONS[session].0)
            .backend::<nanocode::Claude>()
            .model(nanocode::ClaudeModel::Haiku55)
            .build()
            .await
            .map_err(|error| format!("spawn: {error}"))?;
        drop(events);
        let done = *wires[session].calls.get() / 2;
        for turn in done..done + count {
            agent
                .prompt(
                    PromptRequest::new(prompt(seed, session, turn))
                        .request_id(format!("lq-{session}-{turn}")),
                )
                .await
                .map_err(|error| format!("prompt {session}/{turn}: {error}"))?
                .result()
                .await
                .map_err(|error| format!("turn {session}/{turn}: {error}"))?;
        }
    }
    Ok(())
}

struct Expected {
    turns: Vec<u64>,
}

fn classifier() -> PrefixClassifier {
    let mut classifier = PrefixClassifier::new(ScopeMeta::included("acme", "thread"));
    for (id, tenant, excluded) in SESSIONS {
        let meta = if excluded {
            ScopeMeta::excluded(tenant, "assistant")
        } else {
            ScopeMeta::included(tenant, "thread")
        };
        classifier = classifier.rule(id, meta);
    }
    classifier
}

async fn query(
    index: &dyn ReadOnlySql,
    setup: &SessionSetup,
    sql: &str,
) -> Result<Vec<Vec<String>>, String> {
    let result = index
        .query(setup, QueryBounds::default(), sql, &[])
        .await
        .map_err(|error| format!("{sql}: {error}"))?;
    Ok(result
        .rows
        .into_iter()
        .map(|row| row.into_iter().map(Option::unwrap_or_default).collect())
        .collect())
}

async fn judged(
    index: &dyn ReadOnlySql,
    tools: &[usize],
    seed: u64,
    expected: &Expected,
    digest: &mut u64,
) -> Result<(), String> {
    let all = SessionSetup::default();
    let rows = query(
        index,
        &all,
        "SELECT scope, turn_id, prompt, response, status, outcome FROM nanocode_log_turns",
    )
    .await?;
    for (session, (id, _, excluded)) in SESSIONS.iter().enumerate() {
        let mine: Vec<&Vec<String>> = rows.iter().filter(|row| row[0] == *id).collect();
        if *excluded {
            if !mine.is_empty() {
                return Err(format!("excluded session {id} shows {} turns", mine.len()));
            }
            continue;
        }
        let want = expected.turns[session];
        if mine.len() as u64 != want {
            return Err(format!(
                "session {id} shows {} turns, not {want}",
                mine.len()
            ));
        }
        for turn in 0..want {
            let text = prompt(seed, session, turn);
            let Some(row) = mine.iter().find(|row| row[2] == text) else {
                let events = query(
                    index,
                    &all,
                    "SELECT kind, status, text, payload FROM nanocode_log_events",
                )
                .await?;
                return Err(format!(
                    "session {id} has no turn prompted {text:?} in {mine:?} events {events:?}"
                ));
            };
            if !row[3].contains(&reply(seed, session))
                || row[4] != "finished"
                || row[5] != "completed"
            {
                return Err(format!("session {id} turn {turn} folded as {row:?}"));
            }
        }
        for row in &mine {
            *digest = fnv(*digest, row.join("|").as_bytes());
        }
    }
    let visible: u64 = SESSIONS
        .iter()
        .zip(&expected.turns)
        .filter(|((_, _, excluded), _)| !excluded)
        .map(|(_, turns)| *turns)
        .sum();
    let calls = query(
        index,
        &all,
        "SELECT scope, tool, call_id FROM nanocode_log_events WHERE kind = 'tool_call'",
    )
    .await?;
    let results = query(
        index,
        &all,
        "SELECT scope, call_id, text FROM nanocode_log_events WHERE kind = 'tool_result'",
    )
    .await?;
    if calls.len() as u64 != visible || results.len() as u64 != visible {
        return Err(format!(
            "{} tool calls and {} results for {visible} visible turns",
            calls.len(),
            results.len()
        ));
    }
    for call in &calls {
        let session = SESSIONS
            .iter()
            .position(|(id, _, _)| *id == call[0])
            .unwrap_or(0);
        if call[1] != TOOLS[tools[session]] {
            return Err(format!("a tool call folded with tool {:?}", call[1]));
        }
        let Some(result) = results
            .iter()
            .find(|result| result[0] == call[0] && result[1] == call[2])
        else {
            return Err(format!("tool call {} has no result", call[2]));
        };
        let row = match call[1].as_str() {
            "ledger_blob" | "ledger_page" => format!("{ROW} {} ", call[1]),
            _ => format!("{ROW} {} {}", call[1], call[2]),
        };
        if !result[2].contains(&row) {
            return Err(format!("tool result {:?} misses its row", result));
        }
    }
    let found = query(
        index,
        &all,
        &format!(
            "SELECT scope, kind, snippet FROM nanocode_log_search_events('{ROW}', '', '', 200)"
        ),
    )
    .await?;
    if found.iter().filter(|row| row[1] == "tool_result").count() as u64 != visible {
        return Err(format!("search for {ROW} found {} results", found.len()));
    }
    let grep = query(
        index,
        &all,
        &format!(
            "SELECT scope, kind, snippet FROM nanocode_log_grep_events('{}', '', '', 200)",
            reply(seed, 1)
        ),
    )
    .await?;
    if grep.is_empty() && expected.turns[1] > 0 {
        return Err("grep found no globex reply".to_owned());
    }
    let globex = SessionSetup::default().with_setting("nanocode.tenant", "globex");
    let scoped = query(index, &globex, "SELECT scope FROM nanocode_log_turns").await?;
    if scoped.iter().any(|row| row[0] != SESSIONS[1].0) || scoped.len() as u64 != expected.turns[1]
    {
        return Err(format!("the globex tenant sees {scoped:?}"));
    }
    let counted = query(
        index,
        &all,
        "SELECT COUNT(*) FROM nanocode_log_events WHERE kind = 'tool_result'",
    )
    .await?;
    if counted != [vec![visible.to_string()]] {
        return Err(format!("COUNT(*) of tool results is {counted:?}, not {visible}"));
    }
    let sessions = query(index, &all, "SELECT scope, turn_count FROM nanocode_log_sessions").await?;
    let scopes = query(index, &all, "SELECT scope FROM nanocode_log_scopes").await?;
    let shown = SESSIONS.iter().filter(|(_, _, excluded)| !excluded).count();
    if sessions.len() != shown || scopes.len() != shown {
        return Err(format!("{} session rows and {} scope rows for {shown} visible sessions", sessions.len(), scopes.len()));
    }
    for row in &sessions {
        let session = SESSIONS.iter().position(|(id, _, _)| *id == row[0]).unwrap_or(0);
        if row[1] != expected.turns[session].to_string() {
            return Err(format!("session row {row:?} counts other than {} turns", expected.turns[session]));
        }
    }
    let latest = query(
        index,
        &all,
        "SELECT turn_id, started_at_ms FROM nanocode_log_turns ORDER BY started_at_ms DESC LIMIT 1",
    )
    .await?;
    if latest.len() != 1 {
        return Err(format!("ORDER BY with LIMIT 1 answered {latest:?}"));
    }
    *digest = fnv(*digest, &(calls.len() as u64).to_le_bytes());
    Ok(())
}

fn phase(
    seed: u64,
    clock: &Arc<Clock>,
    label: &str,
    work: impl Future<Output = Result<(), String>>,
) -> Result<(), String> {
    match epoch(seed, clock, label, work) {
        (Ended::Finished, Some(result)) => result.map_err(|error| format!("{label}: {error}")),
        (ended, _) => Err(format!("{label}: the runtime ended {ended:?}")),
    }
}

pub fn check(seed: u64) -> Result<u64, String> {
    let mut rng = Rng::derive(seed, "log_query_gates");
    let backend = Backend::ALL[usize::try_from(rng.below(Backend::ALL.len() as u64)).unwrap_or(0)];
    let effect = if rng.below(2) == 0 {
        EffectClass::External
    } else {
        EffectClass::None
    };
    let label = format!("log_query over {} gates ({effect:?})", backend.name());
    let failed = |error: String| format!("{label}: {error}");
    let store = block_on(open(backend)).map_err(failed)?;
    let wires: Vec<Arc<Wire>> = (0..SESSIONS.len())
        .map(|session| {
            Arc::new(Wire {
                calls: Atom::new(0),
                tool: usize::try_from(rng.below(TOOLS.len() as u64)).unwrap_or(0),
                reply: reply(seed, session),
            })
        })
        .collect();
    let tools: Vec<usize> = wires.iter().map(|wire| wire.tool).collect();
    let mut expected = Expected {
        turns: vec![0; SESSIONS.len()],
    };
    let mut plan = Vec::new();
    for (session, turns) in expected.turns.iter_mut().enumerate() {
        let count = rng.range(1, 3);
        *turns = count;
        plan.push((session, count));
    }
    let bound = Arc::new(Bound::default());
    let ids: Vec<String> = SESSIONS.iter().map(|(id, _, _)| (*id).to_owned()).collect();
    let sessions: Arc<dyn GateSessions> = Arc::new(ids);
    let index = GateLogIndex::new(Arc::clone(&store), sessions)
        .with_classifier(Arc::new(classifier()))
        .with_extracts(Arc::clone(&bound) as Arc<dyn nanocode_log_query_runtime::GateExtracts>);
    let clock = &Clock::new();
    crate::host::enter(seed, clock);
    let mut digest = FNV_OFFSET;
    phase(
        seed,
        clock,
        &label,
        turns(&store, seed, effect, &plan, &wires, &bound),
    )?;
    block_on(judged(&index, &tools, seed, &expected, &mut digest))
        .map_err(|error| failed(format!("first: {error}")))?;
    phase(
        seed,
        clock,
        &label,
        turns(&store, seed, effect, &[(0, 1)], &wires, &bound),
    )?;
    expected.turns[0] += 1;
    block_on(judged(&index, &tools, seed, &expected, &mut digest))
        .map_err(|error| failed(format!("after another turn: {error}")))?;
    Ok(digest)
}
