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

const SCOPE: &str = "backend-facts-media-compact";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e05";
const OPERATION: &str = "media-turn";
const MODEL: &str = "claude-haiku-5-5";
const TOOL: &str = "exec";
const PROMPT: &str = "look at the screenshot";
const COMPACTION_PROMPT: &str = "CRITICAL: Respond with TEXT ONLY.";
const SUMMARY: &str = "the screenshot was read";
const DONE: &str = "done";
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
const MAX_IMAGES: u64 = 3;
const SEEN_TURNS: u64 = 1;
const COMPACT_LIMIT: u64 = 2_048;
const COMPACT_TOKENS: u64 = 2 * COMPACT_LIMIT;
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const DEADLINE: Duration = Duration::from_secs(3_600);

struct Shared {
    images: u64,
    bodies: Atom<Vec<String>>,
    runs: AtomicU64,
}

struct Wire {
    shared: Arc<Shared>,
}

fn texts(content: &Value, found: &mut Vec<String>) {
    match content {
        Value::String(text) => found.push(text.clone()),
        Value::Array(blocks) => blocks.iter().for_each(|block| texts(block, found)),
        Value::Object(block) => block.values().for_each(|value| texts(value, found)),
        _ => {}
    }
}

fn summarizing(body: &Value) -> bool {
    body["messages"]
        .as_array()
        .and_then(|messages| messages.last())
        .is_some_and(|last| {
            let mut found = Vec::new();
            texts(&last["content"], &mut found);
            found.iter().any(|text| text.contains(COMPACTION_PROMPT))
        })
}

fn summarized(body: &Value) -> bool {
    let mut found = Vec::new();
    texts(&body["messages"], &mut found);
    found.iter().any(|text| text.contains(SUMMARY))
}

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let text = String::from_utf8_lossy(request.body.as_bytes()).into_owned();
            let body: Value = serde_json::from_str(&text).expect("Claude sends a JSON request");
            let index = self.shared.bodies.update(|bodies| {
                bodies.push(text.clone());
                bodies.len()
            });
            let message = format!("media_{index}");
            let text_reply = |text: &str| {
                crate::server::events_after(
                    MODEL,
                    &message,
                    (
                        &json!({"type": "text", "text": ""}),
                        Some(json!({"type": "text_delta", "text": text})),
                    ),
                    "end_turn",
                    COMPACT_TOKENS,
                )
            };
            let sse = if body.get("compaction").is_some() {
                text_reply(DONE)
            } else if summarizing(&body) {
                text_reply(SUMMARY)
            } else if !summarized(&body) && self.shared.runs.load(Ordering::Acquire) == 0 {
                crate::server::events_after(
                    MODEL,
                    &message,
                    (
                        &json!({"type": "tool_use", "id": "toolu_media", "name": TOOL, "input": {}}),
                        Some(json!({"type": "input_json_delta", "partial_json": "{}"})),
                    ),
                    "tool_use",
                    COMPACT_TOKENS,
                )
            } else {
                text_reply(DONE)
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
        description: "a tool that returns screenshots".into(),
        input_schema: json!({"type": "object"}).into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    };
    ClaudeTools::new().tool_with_context(definition, move |_, _| {
        let shared = Arc::clone(&shared);
        async move {
            shared.runs.fetch_add(1, Ordering::AcqRel);
            Ok(ClaudeToolReply::success(ToolResultContent::Blocks(
                (0..shared.images)
                    .map(|_| {
                        json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": PNG}})
                    })
                    .collect(),
            )))
        }
    })
}

async fn compacted(shared: Arc<Shared>) -> Result<String, String> {
    let gates = Arc::new(MemoryGates::new());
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
        .durability(state)
        .await
        .map_err(|error| error.to_string())?
        .build()
        .map_err(|error| error.to_string())?;
    agent
        .set_auto_compact_token_limit(Some(COMPACT_LIMIT))
        .await
        .map_err(|error| error.to_string())?;
    agent
        .prompt(PromptRequest::new(PROMPT).request_id(OPERATION))
        .await
        .map_err(|error| error.to_string())?
        .result()
        .await
        .map(|result| result.final_message().to_owned())
        .map_err(|error| error.to_string())
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    let clock = Clock::new();
    let images = 1 + Rng::derive(seed, SCOPE).below(MAX_IMAGES);
    let shared = Arc::new(Shared {
        images,
        bodies: Atom::default(),
        runs: AtomicU64::new(0),
    });
    crate::host::entered(seed, &clock, || {
        let result = RefCell::new(None);
        let mut executor = Executor::new(Arc::clone(&clock), Rng::derive(seed, SCOPE));
        let task: Task<'_> = Box::pin(async {
            result.replace(Some(compacted(Arc::clone(&shared)).await));
        });
        let ended = executor.run(
            vec![task],
            Some(
                clock.now_ns()
                    + u64::try_from(DEADLINE.as_nanos()).expect("the deadline fits in u64"),
            ),
        );
        while !crate::host::spawned().is_empty() {}
        match (ended, result.into_inner()) {
            (Ended::Finished, Some(Ok(text))) if text == DONE => {}
            outcome => {
                return Err(format!(
                    "claude_media_compaction: a turn auto-compacting after a tool round of {images} images did not finish: {outcome:?}"
                ));
            }
        }
        let bodies = shared.bodies.read(Clone::clone);
        if !bodies
            .iter()
            .any(|body| serde_json::from_str::<Value>(body).is_ok_and(|body| summarizing(&body)))
        {
            return Err(
                "claude_media_compaction: the turn never compacted after its image tool round"
                    .to_owned(),
            );
        }
        Ok(bodies
            .iter()
            .fold(FNV_OFFSET, |digest, body| fnv(digest, body.as_bytes())))
    })
}
