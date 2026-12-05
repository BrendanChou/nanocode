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
        ClaudeToolReply, ClaudeTools, ToolDefinition, ToolResultContent,
        durability::ClaudeExtract,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::DurableSession,
};
use nanocode_gatelog::{AtRisk, Codec, MemoryGates, ThinkingRetention};
use nanocode_gates::{GateConfig, GateFacts, GateStateStore, Policy, Tools, Window};
use nanocode_sync::Atom;
use nanocode_tool_host::effects::EffectClass;
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::{FNV_OFFSET, Rng, fnv},
};

const SCOPE: &str = "backend-facts-floors";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e06";
const OPERATION: &str = "floored-turn";
const MODEL: &str = "claude-haiku-5-5";
const TOOL: &str = "exec";
const PROMPT: &str = "run the floored tool rounds";
const DONE: &str = "done";
const MIN_TURNS: u64 = 24;
const MORE_TURNS: u64 = 16;
const RESUMED_TURNS: u64 = 3;
const KEEP_RESULTS: usize = 2;
const CLEAR_AT_LEAST_TOKENS: u64 = 200;
const SCANNED_PER_REQUEST: u64 = 8;
const OUTPUT_BYTES: usize = 1_200;
const WORDS: [&str; 8] = [
    "ledger",
    "settlement",
    "payout",
    "invoice",
    "batch",
    "transfer",
    "account",
    "routing",
];
const SEEN_TURNS: u64 = 1;
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const DEADLINE: Duration = Duration::from_secs(3_600);

struct Shared {
    bodies: Atom<Vec<String>>,
    runs: AtomicU64,
}

struct Wire {
    shared: Arc<Shared>,
}

fn answered(body: &Value) -> bool {
    body["messages"]
        .as_array()
        .and_then(|messages| messages.last())
        .and_then(|message| message["content"].as_array())
        .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_result"))
}

fn output(run: u64) -> String {
    let mut text = format!("ran {run}:");
    for word in WORDS.iter().cycle() {
        if text.len() >= OUTPUT_BYTES {
            break;
        }
        text.push(' ');
        text.push_str(word);
    }
    text
}

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let text = String::from_utf8_lossy(request.body.as_bytes()).into_owned();
            let body: Value = serde_json::from_str(&text).expect("Claude sends a JSON request");
            let sent = self.shared.bodies.update(|bodies| {
                bodies.push(text.clone());
                bodies.len()
            });
            let message = format!("msg_floored_{sent}");
            let sse = if !answered(&body) {
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "tool_use", "id": format!("toolu_floored_{sent}"), "name": TOOL, "input": {}}),
                    Some(json!({"type": "input_json_delta", "partial_json": "{}"})),
                    "tool_use",
                )
            } else {
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "text", "text": ""}),
                    Some(json!({"type": "text_delta", "text": DONE})),
                    "end_turn",
                )
            };
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                super::stream::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

struct External;

impl Tools for External {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::External
    }
}

fn config(gates: Arc<MemoryGates>) -> GateConfig {
    GateConfig {
        store: gates,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(ClaudeExtract::new(vec![TOOL.to_owned()])),
        tools: Arc::new(External),
        workspace: None,
    }
}

fn catalog(shared: Arc<Shared>) -> ClaudeTools {
    let definition = ToolDefinition {
        name: TOOL.into(),
        description: "a side-effecting tool".into(),
        input_schema: json!({"type": "object"}).into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    };
    ClaudeTools::new().tool_with_context(definition, move |_, _| {
        let shared = Arc::clone(&shared);
        async move {
            let run = shared.runs.fetch_add(1, Ordering::AcqRel);
            Ok(ClaudeToolReply::success(ToolResultContent::Text(output(
                run,
            ))))
        }
    })
}

async fn turns(
    shared: Arc<Shared>,
    gates: Arc<MemoryGates>,
    first: u64,
    turns: u64,
) -> Result<String, String> {
    let facts = Arc::new(GateFacts::new(config(gates)));
    let state = DurableSession::open(GateStateStore::new(facts), SESSION)
        .await
        .map_err(|error| error.to_string())?;
    let client = ClaudeClient::messages_api(
        "http://model.sim/v1",
        "sk-sim",
        RESPONSE_TIMEOUT,
        RESPONSE_TIMEOUT,
    )
    .map_err(|error| error.to_string())?
    .with_transport(Wire {
        shared: Arc::clone(&shared),
    });
    let tools = Arc::clone(&shared);
    let (agent, _): (Agent, _) = Claude::builder(client, MODEL)
        .session_id(SESSION)
        .tools_factory(move |_| Ok(catalog(Arc::clone(&tools))))
        .tool_result_clearing(KEEP_RESULTS, CLEAR_AT_LEAST_TOKENS)
        .durability(state)
        .await
        .map_err(|error| error.to_string())?
        .build()
        .map_err(|error| error.to_string())?;
    let mut last = String::new();
    for turn in first..first + turns {
        last = agent
            .prompt(PromptRequest::new(PROMPT).request_id(format!("{OPERATION}-{turn}")))
            .await
            .map_err(|error| error.to_string())?
            .result()
            .await
            .map(|result| result.final_message().to_owned())
            .map_err(|error| error.to_string())?;
    }
    agent.shutdown().await.map_err(|error| error.to_string())?;
    Ok(last)
}

fn in_seed<T>(
    seed: u64,
    clock: &Arc<Clock>,
    work: impl std::future::Future<Output = T>,
) -> Result<T, String> {
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(work.await));
    });
    let ended = executor.run(
        vec![task],
        Some(
            clock.now_ns() + u64::try_from(DEADLINE.as_nanos()).expect("the deadline fits in u64"),
        ),
    );
    while !crate::host::spawned().is_empty() {}
    match (ended, out.into_inner()) {
        (Ended::Finished, Some(out)) => Ok(out),
        (ended, _) => Err(format!(
            "the floored Claude session did not finish: {ended:?}"
        )),
    }
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    if nanocode_gatelog::sim::written_snapshot_unread() {
        return Ok(FNV_OFFSET);
    }
    let clock = Clock::new();
    let mut rng = Rng::derive(seed, SCOPE);
    let first = MIN_TURNS + rng.below(MORE_TURNS);
    let shared = Arc::new(Shared {
        bodies: Atom::default(),
        runs: AtomicU64::new(0),
    });
    crate::host::entered(seed, &clock, || {
        let gates = Arc::new(MemoryGates::new());
        let text = in_seed(
            seed,
            &clock,
            turns(Arc::clone(&shared), Arc::clone(&gates), 0, first),
        )??;
        if text != DONE {
            return Err(format!(
                "the first floored epoch ({first} turns) answered {text:?}"
            ));
        }
        let sent = shared.bodies.read(Vec::len);
        let scanned = nanocode::claude::sim::floor_scanned_messages();
        let text = in_seed(
            seed,
            &clock,
            turns(Arc::clone(&shared), gates, first, RESUMED_TURNS),
        )??;
        if text != DONE {
            return Err(format!("the resumed floored epoch answered {text:?}"));
        }
        let scanned = nanocode::claude::sim::floor_scanned_messages() - scanned;
        let bodies = shared.bodies.read(Clone::clone);
        let requests = u64::try_from(bodies.len() - sent).expect("the request count fits in u64");
        let floored = bodies[sent..]
            .iter()
            .filter(|body| body.matches("cache_control").count() > 1)
            .count();
        if floored == 0 {
            return Err(format!(
                "claude_facts_floor_unplaced: none of {requests} requests after reopening {first} turns placed a clearing floor"
            ));
        }
        if scanned > requests * SCANNED_PER_REQUEST {
            return Err(format!(
                "claude_facts_floor_scan: {requests} requests after reopening {first} turns walked {scanned} messages to load their floors, past {SCANNED_PER_REQUEST} a request"
            ));
        }
        Ok(bodies
            .iter()
            .fold(FNV_OFFSET, |digest, body| fnv(digest, body.as_bytes())))
    })
}
