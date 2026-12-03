use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    ClaudeClient, Nanocode, PromptRequest, Tools,
    claude::transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
};
use nanocode_durability_core::KeyValueStore;
use nanocode_sync::Atom;
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended},
    faults::{Durability, Profile},
    rng::Rng,
    steercarry::{epoch, event_stream},
    store::{Mutation as StoreMutation, SimKv},
};

const SESSION_VALID: &str = "0190f5a2-7c1e-7000-8000-0000007a4201";
const SESSION_SPLIT: &str = "0190f5a2-7c1e-7000-8000-0000007a4202";
const PROBE: &str = "probe";
const CONTEXT: &str = "Context";
const CLAUDE_MODEL: &str = "claude-opus-5-5";
const BASE_URL: &str = "http://model.sim/v1";
const PAYLOAD: &str = "PROBE_PAYLOAD";
const NOTE: &str = "the first probe returned its payload";
const FIRST_PROMPT: &str = "probe";
const PROBE_ROUNDS: u64 = 2;
const LIST_REQUEST: u64 = PROBE_ROUNDS + 1;
const EDIT_REQUEST: u64 = PROBE_ROUNDS + 2;
const TURN_REQUESTS: u64 = PROBE_ROUNDS + 3;

#[derive(Clone, Copy, Debug)]
enum Variant {
    Replace,
    Drop,
    Result,
    Split,
}

impl Variant {
    const fn expect(self) -> Expect {
        match self {
            Self::Replace | Self::Result => Expect {
                first_kept: false,
                noted: true,
                applied: true,
            },
            Self::Drop => Expect {
                first_kept: false,
                noted: false,
                applied: true,
            },
            Self::Split => Expect {
                first_kept: true,
                noted: false,
                applied: false,
            },
        }
    }
}

struct Expect {
    first_kept: bool,
    noted: bool,
    applied: bool,
}

struct Wire {
    variant: Variant,
    calls: AtomicU64,
    bodies: Atom<Vec<String>>,
}

struct Probe(AtomicU64);

impl nanocode::FunctionHandler for Probe {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        let number = self.0.fetch_add(1, Ordering::AcqRel) + 1;
        Box::pin(async move { Ok(Value::String(format!("{PAYLOAD}-{number}"))) })
    }
}

struct ClaudeWire(Arc<Wire>);

fn tool_use(number: u64, name: &str, input: &Value) -> String {
    crate::server::events(
        CLAUDE_MODEL,
        &format!("ce{number}"),
        &json!({"type": "tool_use", "id": format!("toolu_ce{number}"), "name": name, "input": {}}),
        Some(json!({"type": "input_json_delta", "partial_json": input.to_string()})),
        "tool_use",
    )
}

impl HttpTransport for ClaudeWire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let number = self.0.calls.fetch_add(1, Ordering::AcqRel) + 1;
            let body = request.body.clone();
            self.0.bodies.update(|bodies| bodies.push(body.clone()));
            drop(request);
            let sse = match number {
                number if number <= PROBE_ROUNDS => tool_use(number, PROBE, &json!({})),
                LIST_REQUEST => tool_use(LIST_REQUEST, CONTEXT, &json!({})),
                EDIT_REQUEST => tool_use(EDIT_REQUEST, CONTEXT, &edit(self.0.variant, &body)),
                number => crate::server::events(
                    CLAUDE_MODEL,
                    &format!("ce{number}"),
                    &json!({"type": "text", "text": ""}),
                    Some(json!({"type": "text_delta", "text": "done"})),
                    "end_turn",
                ),
            };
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

fn messages(body: &str) -> Result<Vec<Value>, String> {
    let parsed: Value =
        serde_json::from_str(body).map_err(|error| format!("invalid json: {error}"))?;
    parsed
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| "missing messages".to_owned())
}

fn blocks(message: &Value) -> Vec<Value> {
    match message.get("content") {
        Some(Value::Array(blocks)) => blocks.clone(),
        Some(Value::String(text)) => vec![json!({"type": "text", "text": text})],
        _ => Vec::new(),
    }
}

fn listed(body: &str) -> Option<String> {
    let id = format!("toolu_ce{LIST_REQUEST}");
    messages(body)
        .ok()?
        .iter()
        .flat_map(blocks)
        .find_map(|block| {
            if block["type"] != "tool_result" || block["tool_use_id"] != id.as_str() {
                return None;
            }
            match &block["content"] {
                Value::String(text) => Some(text.clone()),
                Value::Array(parts) => parts
                    .iter()
                    .find_map(|part| part["text"].as_str().map(str::to_owned)),
                _ => None,
            }
        })
}

fn entry(listing: &str, needle: &str) -> Option<u64> {
    listing.lines().find_map(|line| {
        let (entry, rest) = line.split_once(' ')?;
        if rest.contains(needle) {
            entry.parse().ok()
        } else {
            None
        }
    })
}

fn edit(variant: Variant, body: &str) -> Value {
    let listing = listed(body).unwrap_or_default();
    let (Some(call), Some(result)) = (
        entry(&listing, "tool_use probe toolu_ce1"),
        entry(&listing, "tool_result toolu_ce1"),
    ) else {
        return json!({"edits": [{"from": 0}]});
    };
    match variant {
        Variant::Replace => json!({"edits": [{"from": call, "to": result, "text": NOTE}]}),
        Variant::Drop => json!({"edits": [{"from": call, "to": result}]}),
        Variant::Result => json!({"edits": [{"tool_use_id": "toolu_ce1", "text": NOTE}]}),
        Variant::Split => json!({"edits": [{"from": result, "to": result + 1, "text": NOTE}]}),
    }
}

fn runtime(wire: &Arc<Wire>, kv: SimKv) -> Result<Nanocode, String> {
    let tools = Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            PROBE,
            "Return probe status",
            json!({"type": "object", "properties": {}}),
            Arc::new(Probe(AtomicU64::new(0))),
        ))
        .build()
        .map_err(|error| format!("tools: {error}"))?;
    let client = ClaudeClient::messages_api(
        BASE_URL,
        "sk-sim",
        Duration::from_secs(10),
        Duration::from_secs(600),
    )
    .map_err(|error| format!("claude client: {error}"))?
    .with_transport(ClaudeWire(Arc::clone(wire)));
    let store = nanocode::session_store(KeyValueStore::new(kv))
        .map_err(|error| format!("session store: {error}"))?;
    Nanocode::builder()
        .tools(tools)
        .runner_management(false)
        .workspace(std::env::temp_dir())
        .durability(store)
        .claude(
            nanocode::ClaudeHarness::new(client)
                .direct_tools_for(|_| true)
                .configure(|claude| Ok(claude.context_edits(true))),
        )
        .build()
        .map_err(|error| format!("runtime: {error}"))
}

async fn run_turn(
    wire: &Arc<Wire>,
    kv: SimKv,
    session: &str,
    prompt: &str,
) -> Result<String, String> {
    let nanocode = runtime(wire, kv)?;
    let opened = if prompt == FIRST_PROMPT {
        nanocode
            .spawn()
            .session_id(session)
            .backend::<nanocode::Claude>()
            .model(nanocode::ClaudeModel::Opus55)
            .build()
            .await
    } else {
        nanocode.open_session(session).await
    };
    let (agent, _events) = opened.map_err(|error| format!("open: {error}"))?;
    let turn = agent
        .prompt(PromptRequest::new(prompt).request_id(format!("turn-{prompt}")))
        .await
        .map_err(|error| format!("turn: {error}"))?;
    turn.result()
        .await
        .map(|reply| reply.final_message)
        .map_err(|error| error.to_string())
}

async fn run_session(
    wire: &Arc<Wire>,
    kv: &SimKv,
    session: &str,
    resume: bool,
) -> Result<(), String> {
    let prompts: &[&str] = if resume {
        &[FIRST_PROMPT, "again"]
    } else {
        &[FIRST_PROMPT]
    };
    for prompt in prompts {
        let reply = run_turn(wire, kv.clone(), session, prompt).await?;
        if reply != "done" {
            return Err(format!("turn {prompt} replied {reply:?}, not \"done\""));
        }
    }
    Ok(())
}

fn paired(messages: &[Value]) -> Option<String> {
    let mut used = BTreeSet::new();
    let mut open: Vec<String> = Vec::new();
    for (position, message) in messages.iter().enumerate() {
        let blocks = blocks(message);
        let mut answered = Vec::new();
        for block in &blocks {
            let id = |field: &str| block[field].as_str().map(str::to_owned);
            match block["type"].as_str() {
                Some("tool_use") => used.extend(id("id")),
                Some("tool_result") => {
                    let Some(id) = id("tool_use_id") else {
                        return Some(format!("tool_result without id at {position}"));
                    };
                    if !used.contains(&id) {
                        return Some(format!(
                            "tool_result {id} without its tool_use at {position}"
                        ));
                    }
                    answered.push(id);
                }
                _ => {}
            }
        }
        if let Some(id) = open.iter().find(|id| !answered.contains(id)) {
            return Some(format!("tool_use {id} unanswered at {position}"));
        }
        open = blocks
            .iter()
            .filter(|block| block["type"] == "tool_use")
            .filter_map(|block| block["id"].as_str().map(str::to_owned))
            .collect();
    }
    None
}

fn noted(messages: &[Value]) -> bool {
    messages
        .iter()
        .flat_map(blocks)
        .any(|block| match block["type"].as_str() {
            Some("text") => block["text"] == NOTE,
            Some("tool_result") => block["content"] == NOTE,
            _ => false,
        })
}

fn context_failed(messages: &[Value]) -> bool {
    let id = format!("toolu_ce{EDIT_REQUEST}");
    messages.iter().flat_map(blocks).any(|block| {
        block["type"] == "tool_result"
            && block["tool_use_id"] == id.as_str()
            && block["is_error"] == true
    })
}

fn check_bodies(label: &str, bodies: &[String], expect: &Expect) -> Vec<String> {
    let mut wrong = Vec::new();
    let edited_from = usize::try_from(EDIT_REQUEST).expect("a request index fits usize");
    let first = format!("\"{PAYLOAD}-1\"");
    for (index, body) in bodies.iter().enumerate() {
        let messages = match messages(body) {
            Ok(messages) => messages,
            Err(error) => {
                wrong.push(format!("{label} request {index}: {error}"));
                continue;
            }
        };
        if let Some(error) = paired(&messages) {
            wrong.push(format!("{label} request {index}: {error}"));
        }
        if index < edited_from {
            continue;
        }
        let kept = body.contains(&first);
        if kept != expect.first_kept {
            wrong.push(format!(
                "{label} request {index} holds the first probe result: {kept}"
            ));
        }
        let note = noted(&messages);
        if note != expect.noted {
            wrong.push(format!("{label} request {index} holds the note: {note}"));
        }
        if context_failed(&messages) == expect.applied {
            wrong.push(format!(
                "{label} request {index}: the {CONTEXT} edit was applied: {}",
                !expect.applied
            ));
        }
    }
    wrong
}

fn clean_kv(seed: u64, clock: &Arc<Clock>) -> SimKv {
    let mut profile = Profile::of(seed);
    profile.before_ppm = 0;
    profile.after_ppm = 0;
    profile.torn_ppm = 0;
    profile.read_ppm = 0;
    profile.durability = Durability::OnAck;
    SimKv::new(seed, profile, StoreMutation::None, false, Arc::clone(clock))
}

fn session(seed: u64, clock: &Arc<Clock>, variant: Variant, session: &str) -> (u64, Vec<String>) {
    let wire = Arc::new(Wire {
        variant,
        calls: AtomicU64::new(0),
        bodies: Atom::new(Vec::new()),
    });
    let resume = !matches!(variant, Variant::Split);
    let kv = clean_kv(seed, clock);
    let label = format!("context_edits {variant:?}");
    let mut wrong = Vec::new();
    match epoch(
        seed,
        clock,
        &label,
        run_session(&wire, &kv, session, resume),
    ) {
        (Ended::Finished, Some(Ok(()))) => {}
        (Ended::Finished, Some(Err(error))) => wrong.push(format!("{label}: {error}")),
        (ended, _) => wrong.push(format!("{label} ended {ended:?} without a result")),
    }
    let calls = wire.calls.load(Ordering::Acquire);
    let expected = TURN_REQUESTS + u64::from(resume);
    if calls != expected {
        wrong.push(format!("{label} made {calls} model calls, not {expected}"));
    }
    wrong.extend(check_bodies(&label, &wire.bodies.get(), &variant.expect()));
    (calls, wrong)
}

pub fn check(seed: u64, clock: &Arc<Clock>) -> Result<u64, String> {
    let mut rng = Rng::derive(seed, "context_edits");
    let variant = match rng.pick(3) {
        0 => Variant::Replace,
        1 => Variant::Drop,
        _ => Variant::Result,
    };
    let (valid, mut wrong) = session(seed, clock, variant, SESSION_VALID);
    let (split, split_wrong) = session(seed.wrapping_add(1), clock, Variant::Split, SESSION_SPLIT);
    wrong.extend(split_wrong);
    if wrong.is_empty() {
        Ok(valid + split)
    } else {
        Err(wrong.join("; "))
    }
}
