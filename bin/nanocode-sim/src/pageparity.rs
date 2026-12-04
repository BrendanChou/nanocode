use std::{
    future::Future,
    ops::Range,
    pin::pin,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::Poll,
    time::Duration,
};

use nanocode::{
    ClaudeClient, HarnessFamily, HostFuture, ModelSelection, Nanocode, Thinking, Tools,
    backend::Prompt,
    claude::transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    durability::{SessionRecord, SessionStore},
    session_host::{
        Delivery, Driven, InboxHost, LogPage, LoggedEvent, Next, PassEnd, Submission, TurnInbox,
        TurnLog,
    },
    turnlog::OneLog,
};
use nanocode_agent::GateLog;
use nanocode_gatelog::{Codec, MemoryGates};
use nanocode_gates::{GateConfig, GateEffects, GateFacts, GateStateStore, SharedGates, Window};
use serde_json::{Value, json};

use crate::{
    disk::Disk,
    executor::{Clock, Ended},
    rng::{FNV_OFFSET, Rng, fnv},
    steercarry::{epoch, event_stream},
    turnlog::SimHost,
};

const SCOPE: &str = "page_parity";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000000a6e01";
const MODEL: &str = "claude-haiku-5-5";
const BASE_URL: &str = "http://model.sim/v1";
const TOOL: &str = "lookup";
const TURNS: Range<u64> = 2..6;
const ROUNDS_MAX: u64 = 3;
const STEER_ODDS: u64 = 2;
const POLL: Duration = Duration::from_millis(5);
const WINDOW: Duration = Duration::from_millis(5);
const DRIVES_MAX: u64 = 400;
const DRIVE_PAUSE: Duration = Duration::from_millis(20);
const LIMITS: [usize; 5] = [1, 2, 3, 7, 10_000];
const MAX_BYTES: [Option<usize>; 3] = [None, Some(1), Some(600)];
const ARCHIVE_WINDOW: u64 = 1;
const UNKNOWN: &str = "parity-turn-unknown";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageParityMutation {
    None,
    ResultsUnattributed,
    ArchivedTurnUnread,
}

impl PageParityMutation {
    const ALL: [Self; 3] = [
        Self::None,
        Self::ResultsUnattributed,
        Self::ArchivedTurnUnread,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|mutation| mutation.name() == name)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ResultsUnattributed => "results_unattributed",
            Self::ArchivedTurnUnread => "archived_turn_unread",
        }
    }

    const fn gate_log(self) -> nanocode_agent::gate_log_sim::Mutation {
        match self {
            Self::None => nanocode_agent::gate_log_sim::Mutation::None,
            Self::ResultsUnattributed => {
                nanocode_agent::gate_log_sim::Mutation::ResultsUnattributed
            }
            Self::ArchivedTurnUnread => nanocode_agent::gate_log_sim::Mutation::ArchivedTurnUnread,
        }
    }

    pub fn names() -> String {
        Self::ALL
            .iter()
            .map(|mutation| mutation.name())
            .collect::<Vec<_>>()
            .join("|")
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PageParityStats {
    pub seeds: u64,
    pub turns: u64,
    pub events: u64,
    pub pages: u64,
    pub model_calls: u64,
}

impl PageParityStats {
    pub const fn add(&mut self, other: &Self) {
        self.seeds += other.seeds;
        self.turns += other.turns;
        self.events += other.events;
        self.pages += other.pages;
        self.model_calls += other.model_calls;
    }
}

#[derive(Clone, Debug)]
struct Plan {
    rounds: Vec<u64>,
    steers: Vec<bool>,
}

impl Plan {
    fn draw(seed: u64) -> Self {
        let mut rng = Rng::derive(seed, SCOPE);
        let turns = rng.range(TURNS.start, TURNS.end);
        let rounds = (0..turns).map(|_| rng.below(ROUNDS_MAX)).collect();
        let steers = (0..turns).map(|_| rng.below(STEER_ODDS) == 0).collect();
        Self { rounds, steers }
    }

    fn turns(&self) -> u64 {
        self.rounds.len() as u64
    }
}

fn request_id(turn: u64) -> String {
    format!("parity-turn-{turn}")
}

fn steer_id(turn: u64) -> String {
    format!("parity-steer-{turn}")
}

#[derive(Default)]
struct Wire {
    calls: AtomicU64,
    turn: AtomicU64,
    round: AtomicU64,
    rounds: AtomicU64,
    hold: AtomicBool,
    entered: AtomicBool,
    released: AtomicBool,
}

impl Wire {
    fn begin(&self, turn: u64, rounds: u64, hold: bool) {
        self.turn.store(turn, Ordering::Release);
        self.round.store(0, Ordering::Release);
        self.rounds.store(rounds, Ordering::Release);
        self.entered.store(false, Ordering::Release);
        self.released.store(false, Ordering::Release);
        self.hold.store(hold, Ordering::Release);
    }
}

struct ClaudeWire(Arc<Wire>);

impl HttpTransport for ClaudeWire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            drop(request);
            let call = self.0.calls.fetch_add(1, Ordering::AcqRel) + 1;
            let round = self.0.round.fetch_add(1, Ordering::AcqRel);
            if round == 0 && self.0.hold.load(Ordering::Acquire) {
                self.0.entered.store(true, Ordering::Release);
                while !self.0.released.load(Ordering::Acquire) {
                    nanocode_platform::sleep(POLL).await;
                }
            }
            let turn = self.0.turn.load(Ordering::Acquire);
            let (block, delta, stop) = if round < self.0.rounds.load(Ordering::Acquire) {
                (
                    json!({"type": "tool_use", "id": format!("toolu_parity_{turn}_{round}"), "name": TOOL, "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": json!({"query": format!("turn {turn} round {round}")}).to_string()}),
                    "tool_use",
                )
            } else {
                (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": format!("turn {turn} answered after round {round}")}),
                    "end_turn",
                )
            };
            let sse = crate::server::events_after(
                MODEL,
                &format!("parity{call}"),
                (&block, Some(delta)),
                stop,
                10 + call,
            );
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

struct Lookup;

impl nanocode::FunctionHandler for Lookup {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            let query = input.get("query").cloned().unwrap_or(Value::Null);
            Ok(json!({"found": query}))
        })
    }
}

fn tools() -> nanocode::ToolsBuilder {
    Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            TOOL,
            "Look up a value",
            json!({"type": "object", "properties": {"query": {"type": "string"}}}),
            Arc::new(Lookup),
        ))
}

fn client(wire: &Arc<Wire>) -> Result<ClaudeClient, String> {
    Ok(ClaudeClient::messages_api(
        BASE_URL,
        "sk-sim",
        Duration::from_secs(10),
        Duration::from_secs(600),
    )
    .map_err(|error| format!("claude client: {error}"))?
    .with_transport(ClaudeWire(Arc::clone(wire))))
}

struct Host;

impl InboxHost for Host {
    fn publish(&self, _events: Vec<LoggedEvent>) -> HostFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn next<'a>(
        &'a self,
        _request_id: &'a str,
        _end: PassEnd,
        _delivery: &'a Delivery,
    ) -> HostFuture<'a, Next> {
        Box::pin(async { Next::Done })
    }
}

async fn both<A, B>(left: impl Future<Output = A>, right: impl Future<Output = B>) -> (A, B) {
    let mut left = pin!(left);
    let mut right = pin!(right);
    let mut left_done = None;
    let mut right_done = None;
    std::future::poll_fn(|context| {
        if left_done.is_none()
            && let Poll::Ready(value) = left.as_mut().poll(context)
        {
            left_done = Some(value);
        }
        if right_done.is_none()
            && let Poll::Ready(value) = right.as_mut().poll(context)
        {
            right_done = Some(value);
        }
        match (left_done.take(), right_done.take()) {
            (Some(left), Some(right)) => Poll::Ready((left, right)),
            (left, right) => {
                left_done = left;
                right_done = right;
                Poll::Pending
            }
        }
    })
    .await
}

fn submission(turn: u64) -> Submission {
    Submission {
        request_id: request_id(turn),
        prompt: Prompt::new(format!("look up what turn {turn} needs")),
        hand: None,
        metadata: serde_json::value::to_raw_value(&json!({})).expect("an empty object encodes"),
    }
}

async fn settled<L: TurnLog + ?Sized>(
    inbox: &TurnInbox<L>,
    runtime: &Nanocode,
) -> Result<(), String> {
    for _ in 0..DRIVES_MAX {
        match inbox.drive(None).await {
            Ok(Driven::Idle) => {
                let settled = runtime
                    .settle(SESSION)
                    .await
                    .map_err(|error| format!("settle: {error}"))?;
                if settled && inbox.agent().turn_controls().is_empty() {
                    return Ok(());
                }
            }
            Ok(_) => {}
            Err(error) => return Err(format!("drive: {error}")),
        }
        nanocode_platform::sleep(DRIVE_PAUSE).await;
    }
    Err(format!(
        "the inbox did not settle after {DRIVES_MAX} drives"
    ))
}

async fn steered<L: TurnLog + ?Sized>(
    inbox: &TurnInbox<L>,
    wire: &Wire,
    turn: u64,
) -> Result<(), String> {
    while !wire.entered.load(Ordering::Acquire) {
        nanocode_platform::sleep(POLL).await;
    }
    let id = request_id(turn);
    let steer = inbox
        .steer(
            Some(&id),
            &steer_id(turn),
            Prompt::new(format!("steer turn {turn} to the second ledger")),
        )
        .await
        .map_err(|error| format!("steer turn {turn}: {error}"));
    wire.released.store(true, Ordering::Release);
    steer.map(drop)
}

trait Paged {
    fn submitted<'a>(&'a self, submission: &'a Submission) -> HostFuture<'a, Result<(), String>>;

    fn paged<'a>(
        &'a self,
        wanted: Option<&'a str>,
        after: u64,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> HostFuture<'a, Result<LogPage, String>>;
}

impl Paged for OneLog {
    fn submitted<'a>(&'a self, submission: &'a Submission) -> HostFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.submit(submission)
                .await
                .map(drop)
                .map_err(|error| format!("submit: {error}"))
        })
    }

    fn paged<'a>(
        &'a self,
        wanted: Option<&'a str>,
        after: u64,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> HostFuture<'a, Result<LogPage, String>> {
        Box::pin(async move {
            match (wanted, max_bytes) {
                (None, None) => self.page(after, limit).await,
                (None, Some(max)) => self.page_bounded(after, limit, max).await,
                (Some(id), None) => self.turn_page(id, after, limit).await,
                (Some(id), Some(max)) => self.turn_page_bounded(id, after, limit, max).await,
            }
            .map_err(|error| format!("turn log page after {after}: {error}"))
        })
    }
}

impl Paged for GateLog {
    fn submitted<'a>(&'a self, submission: &'a Submission) -> HostFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.submit(submission)
                .await
                .map(drop)
                .map_err(|error| format!("submit: {error}"))
        })
    }

    fn paged<'a>(
        &'a self,
        wanted: Option<&'a str>,
        after: u64,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> HostFuture<'a, Result<LogPage, String>> {
        Box::pin(async move {
            match (wanted, max_bytes) {
                (None, None) => self.page(after, limit).await,
                (None, Some(max)) => self.page_bounded(after, limit, max).await,
                (Some(id), None) => self.turn_page(id, after, limit).await,
                (Some(id), Some(max)) => self.turn_page_bounded(id, after, limit, max).await,
            }
            .map_err(|error| format!("gate log page after {after}: {error}"))
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    TurnLog,
    GateLog,
}

const TURN_LOG_ONLY: [&str; 3] = ["assistant.delta", "context.notice", "run.steered"];
const GATE_LOG_ONLY: [&str; 1] = ["model.call.completed"];
const STEER: &str = "steer";
const USAGE: &str = "model.call.completed";

#[derive(Clone, Debug, PartialEq)]
struct Seen {
    kind: String,
    request: Option<String>,
    payload: Value,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Stream {
    events: Vec<Seen>,
    steers: Vec<Seen>,
    tokens: Vec<(Option<String>, u64)>,
}

fn text_of(value: Option<&Value>) -> Value {
    value.cloned().unwrap_or(Value::Null)
}

fn compared(side: Side, kind: &str, payload: &Value) -> Value {
    let field = |name: &str| text_of(payload.get(name));
    match kind {
        "input.accepted" => json!({
            "kind": field("kind"),
            "request_id": field("request_id"),
            "input": field("input"),
        }),
        "tool.call" => json!({
            "call_id": field("call_id"),
            "tool": field("tool"),
            "arguments": field("arguments"),
        }),
        "tool.result" => json!({
            "call_id": field("call_id"),
            "tool": field("tool"),
            "status": field("status"),
            "text": text_of(payload.get("result").and_then(|result| match side {
                Side::TurnLog => result.get("text"),
                Side::GateLog => result.get("output"),
            })),
        }),
        "assistant.message" => json!({"text": field("text")}),
        "run.completed" | "run.failed" => json!({"status": field("status")}),
        _ => Value::Null,
    }
}

fn streamed(side: Side, events: &[LoggedEvent]) -> Result<Stream, String> {
    let mut stream = Stream::default();
    for event in events {
        let body: Value = serde_json::from_str(event.event.get()).map_err(|error| {
            format!("page_parity_body: event {} is not JSON: {error}", event.seq)
        })?;
        if side == Side::TurnLog && body.get("type").and_then(Value::as_str) == Some("result") {
            let total = body
                .pointer("/ok/usage/total_tokens")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    format!(
                        "page_parity_usage: the turn log result at {} has no total tokens",
                        event.seq
                    )
                })?;
            stream.tokens.push((event.request_id.clone(), total));
            continue;
        }
        if body.get("source").and_then(Value::as_str) != Some("agent") {
            continue;
        }
        let Some(inner) = body.get("event") else {
            continue;
        };
        let Some(kind) = inner.get("type").and_then(Value::as_str) else {
            continue;
        };
        let payload = inner.get("payload").cloned().unwrap_or(Value::Null);
        let only = match side {
            Side::TurnLog => TURN_LOG_ONLY.as_slice(),
            Side::GateLog => GATE_LOG_ONLY.as_slice(),
        };
        if side == Side::GateLog && kind == USAGE {
            let total = payload
                .pointer("/usage/total_tokens")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    format!(
                        "page_parity_usage: the gate log model call at {} has no total tokens",
                        event.seq
                    )
                })?;
            match stream.tokens.last_mut() {
                Some((request, sum)) if *request == event.request_id => *sum += total,
                _ => stream.tokens.push((event.request_id.clone(), total)),
            }
        }
        if only.contains(&kind) {
            continue;
        }
        let seen = Seen {
            kind: kind.to_owned(),
            request: event.request_id.clone(),
            payload: compared(side, kind, &payload),
        };
        if kind == "input.accepted" && payload.get("kind").and_then(Value::as_str) == Some(STEER) {
            stream.steers.push(seen);
        } else {
            stream.events.push(seen);
        }
    }
    Ok(stream)
}

async fn walked<L: Paged + ?Sized>(
    log: &L,
    wanted: Option<&str>,
    limit: usize,
    max_bytes: Option<usize>,
    pages: &mut u64,
) -> Result<Vec<LoggedEvent>, String> {
    let mut all = Vec::new();
    let mut after = 0;
    loop {
        let page = log.paged(wanted, after, limit, max_bytes).await?;
        *pages += 1;
        if page.events.len() > limit {
            return Err(format!(
                "page_parity_limit: a page of {wanted:?} after {after} holds {} events over its limit {limit}",
                page.events.len()
            ));
        }
        all.extend(page.events);
        if !page.has_more {
            return Ok(all);
        }
        if page.next_cursor <= after {
            return Err(format!(
                "page_parity_cursor: pages of {wanted:?} stop advancing at cursor {after}"
            ));
        }
        after = page.next_cursor;
    }
}

fn same(left: &[LoggedEvent], right: &[LoggedEvent]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(left, right)| {
            left.seq == right.seq
                && left.request_id == right.request_id
                && left.event.get() == right.event.get()
        })
}

async fn streams<L: Paged + ?Sized>(
    log: &L,
    side: Side,
    plan: &Plan,
    pages: &mut u64,
) -> Result<Vec<(Option<String>, Stream)>, String> {
    let mut wanted: Vec<Option<String>> = vec![None];
    wanted.extend((0..plan.turns()).map(|turn| Some(request_id(turn))));
    let mut out = Vec::new();
    let mut session = Vec::new();
    for wanted in wanted {
        let full = walked(log, wanted.as_deref(), usize::MAX, None, pages).await?;
        for limit in LIMITS {
            for max_bytes in MAX_BYTES {
                let paged = walked(log, wanted.as_deref(), limit, max_bytes, pages).await?;
                if !same(&paged, &full) {
                    return Err(format!(
                        "page_parity_paged: the {side:?} pages of {wanted:?} by {limit} (max bytes {max_bytes:?}) yield {} events where one page holds {}",
                        paged.len(),
                        full.len()
                    ));
                }
            }
        }
        match &wanted {
            None => session.clone_from(&full),
            Some(id) => {
                let filtered: Vec<LoggedEvent> = session
                    .iter()
                    .filter(|event| event.request_id.as_deref() == Some(id.as_str()))
                    .cloned()
                    .collect();
                if !same(&filtered, &full) {
                    return Err(format!(
                        "page_parity_turn_page: the {side:?} turn page of {id} holds {} events where the session pages hold {} for it",
                        full.len(),
                        filtered.len()
                    ));
                }
            }
        }
        out.push((wanted, streamed(side, &full)?));
    }
    Ok(out)
}

async fn session<L: TurnLog + Paged + ?Sized>(
    runtime: Nanocode,
    store: SessionStore,
    log: Arc<L>,
    wire: &Arc<Wire>,
    plan: &Plan,
) -> Result<(), String> {
    let record = SessionRecord::root(
        SESSION,
        ModelSelection::new(HarnessFamily::Claude, MODEL),
        None,
    );
    let host: Arc<dyn InboxHost> = Arc::new(Host);
    let (inbox, mut pump) = TurnInbox::open(
        (*runtime).clone(),
        &store,
        record,
        Arc::clone(&log),
        host,
        WINDOW,
    )
    .await
    .map_err(|error| format!("open inbox: {error}"))?;
    let work = async {
        for turn in 0..plan.turns() {
            let steer = plan.steers[turn as usize];
            wire.begin(turn, plan.rounds[turn as usize], steer);
            log.submitted(&submission(turn)).await?;
            if steer {
                let (driven, steered) =
                    both(settled(&inbox, &runtime), steered(&inbox, wire, turn)).await;
                driven?;
                steered?;
            } else {
                settled(&inbox, &runtime).await?;
            }
        }
        inbox
            .shutdown()
            .await
            .map_err(|error| format!("shutdown: {error}"))
    };
    let mut work = pin!(work);
    let mut pumping = true;
    std::future::poll_fn(|context| {
        if pumping && pump.as_mut().poll(context).is_ready() {
            pumping = false;
        }
        work.as_mut().poll(context)
    })
    .await
}

fn policy() -> nanocode::turnlog::Policy {
    nanocode::turnlog::Policy {
        chain_bytes_max: None,
        effects: nanocode::turnlog::Effects::default(),
        host_call_bound: None,
        max_row_bytes: None,
        max_tail_bytes: None,
        max_tail_rows: None,
        snapshot_cost_ratio: None,
        restarts: u64::MAX,
        retain_finished: None,
        retired_max: None,
        snapshot_ratio: 2,
        snapshot_rows: None,
        wakes_max: None,
    }
}

async fn turn_log(
    disk: &Arc<Disk>,
    wire: &Arc<Wire>,
    plan: &Plan,
    pages: &mut u64,
) -> Result<Vec<(Option<String>, Stream)>, String> {
    let host: Arc<dyn nanocode::turnlog::LogHost> = Arc::new(SimHost::new(Arc::clone(disk)));
    let parts = crate::onelog::parts(host, SCOPE, policy())
        .await
        .map_err(|error| format!("turn log: {error}"))?;
    parts.log.settle_durably();
    let tools = tools()
        .effect_gate(Arc::clone(&parts.gate))
        .cell_journals(parts.journals.clone())
        .build()
        .map_err(|error| format!("tools: {error}"))?;
    let runtime = Nanocode::builder()
        .claude(
            nanocode::ClaudeHarness::new(client(wire)?)
                .tools(tools)
                .direct_tools_for(|_| true),
        )
        .runner_management(false)
        .thinking(Thinking::Low)
        .workspace(std::env::temp_dir())
        .durability(parts.store.clone())
        .build()
        .map_err(|error| format!("runtime build: {error}"))?;
    session(
        runtime,
        parts.store.clone(),
        Arc::clone(&parts.log),
        wire,
        plan,
    )
    .await?;
    streams(&*parts.log, Side::TurnLog, plan, pages).await
}

struct Effects;

impl nanocode_gates::Tools for Effects {
    fn effect(&self, _tool: &str) -> nanocode_turnlog::EffectClass {
        nanocode_turnlog::EffectClass::External
    }
}

fn gate_facts(gates: &SharedGates, window: u64) -> Arc<GateFacts> {
    Arc::new(
        GateFacts::new(GateConfig {
            store: Arc::clone(gates),
            policy: nanocode_gates::Policy {
                codec: Codec::Plain,
                at_risk: nanocode_gatelog::AtRisk { max: None },
                seen: Window::Turns(window),
                thinking: nanocode_gatelog::ThinkingRetention::Session,
            },
            extract: Arc::new(nanocode::claude::durability::ClaudeExtract::new(vec![
                TOOL.to_owned(),
            ])),
            tools: Arc::new(Effects),
            workspace: None,
        })
        .pin_model_boundaries(),
    )
}

async fn reopened(gates: &SharedGates, window: u64) -> Result<GateLog, String> {
    GateLog::open(gate_facts(gates, window).log(SESSION), SESSION)
        .await
        .map_err(|error| format!("reopen the gate log with a window of {window}: {error}"))
}

fn read(record: Option<&nanocode::session_host::TurnRecord>) -> Result<String, String> {
    record.map_or_else(
        || Ok("none".to_owned()),
        |record| {
            let report = record
                .report()
                .map_err(|error| format!("report {}: {error}", record.request_id))?;
            Ok(format!(
                "{} {:?} {} {:?} {:?} {} {:?} {} {report:?}",
                record.request_id,
                record.state,
                record.digest,
                record.prompt,
                record.hand,
                record.metadata.get(),
                record.note,
                record.first_seq,
            ))
        },
    )
}

async fn records(gates: &SharedGates, plan: &Plan) -> Result<(), String> {
    let held = reopened(gates, plan.turns()).await?;
    let archived = reopened(gates, ARCHIVE_WINDOW).await?;
    let mut ids: Vec<String> = (0..plan.turns()).map(request_id).collect();
    ids.push(UNKNOWN.to_owned());
    for id in ids {
        let within = held
            .turn(&id)
            .await
            .map_err(|error| format!("turn {id} within the window: {error}"))?;
        let past = archived
            .turn(&id)
            .await
            .map_err(|error| format!("turn {id} past the window: {error}"))?;
        if within.is_some() != (id != UNKNOWN) {
            return Err(format!(
                "page_parity_archived: the gate log holding every turn reads {id} as {within:?}"
            ));
        }
        let (within, past) = (read(within.as_ref())?, read(past.as_ref())?);
        if within != past {
            return Err(format!(
                "page_parity_archived: {id} reads {within} holding every turn and {past} holding {ARCHIVE_WINDOW}"
            ));
        }
    }
    Ok(())
}

async fn gate_log(
    gates: &SharedGates,
    wire: &Arc<Wire>,
    plan: &Plan,
    pages: &mut u64,
) -> Result<Vec<(Option<String>, Stream)>, String> {
    let facts = gate_facts(gates, plan.turns());
    let store = nanocode::session_store(GateStateStore::new(Arc::clone(&facts)))
        .map_err(|error| format!("session store: {error}"))?;
    let facts_log = facts.log(SESSION);
    let log = Arc::new(
        GateLog::open(Arc::clone(&facts_log), SESSION)
            .await
            .map_err(|error| format!("gate log: {error}"))?,
    );
    let tools = tools()
        .effect_gate(Arc::new(GateEffects::new(facts_log)))
        .build()
        .map_err(|error| format!("tools: {error}"))?;
    let runtime = Nanocode::builder()
        .claude(
            nanocode::ClaudeHarness::new(client(wire)?)
                .tools(tools)
                .direct_tools_for(|_| true),
        )
        .runner_management(false)
        .thinking(Thinking::Low)
        .workspace(std::env::temp_dir())
        .durability(store.clone())
        .build()
        .map_err(|error| format!("runtime build: {error}"))?;
    session(runtime, store, Arc::clone(&log), wire, plan).await?;
    let streamed = streams(&*log, Side::GateLog, plan, pages).await?;
    records(gates, plan).await?;
    Ok(streamed)
}

fn ran<T>(
    seed: u64,
    clock: &Arc<Clock>,
    label: &str,
    work: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    match epoch(seed, clock, label, work) {
        (Ended::Finished, Some(result)) => result.map_err(|error| format!("{label}: {error}")),
        (Ended::Finished, None) => Err(format!("{label}: ended without a result")),
        (Ended::Crashed | Ended::Stuck, _) => Err(format!("{label}: never finished")),
    }
}

fn differences(
    turn: &[(Option<String>, Stream)],
    gate: &[(Option<String>, Stream)],
) -> Vec<String> {
    let mut wrong = Vec::new();
    for ((wanted, left), (_, right)) in turn.iter().zip(gate) {
        let kinds = |events: &[Seen]| {
            events
                .iter()
                .map(|event| event.kind.clone())
                .collect::<Vec<_>>()
        };
        if kinds(&left.events) != kinds(&right.events) {
            wrong.push(format!(
                "page_parity_kinds: {wanted:?} turn log {:?} gate log {:?}",
                kinds(&left.events),
                kinds(&right.events)
            ));
            continue;
        }
        for (index, (left, right)) in left.events.iter().zip(&right.events).enumerate() {
            if left != right {
                wrong.push(format!(
                    "page_parity_event: {wanted:?} event {index} turn log {left:?} gate log {right:?}"
                ));
            }
        }
        if left.steers != right.steers {
            wrong.push(format!(
                "page_parity_steers: {wanted:?} turn log {:?} gate log {:?}",
                left.steers, right.steers
            ));
        }
        if left.tokens != right.tokens {
            wrong.push(format!(
                "page_parity_usage: {wanted:?} turn log totals {:?} gate log totals {:?}",
                left.tokens, right.tokens
            ));
        }
    }
    wrong
}

struct Checked {
    digest: u64,
    stats: PageParityStats,
}

fn simulate(seed: u64, mutation: PageParityMutation) -> Result<Checked, String> {
    nanocode_agent::gate_log_sim::mutate(mutation.gate_log());
    let checked = simulated(seed);
    nanocode_agent::gate_log_sim::mutate(nanocode_agent::gate_log_sim::Mutation::None);
    checked
}

fn simulated(seed: u64) -> Result<Checked, String> {
    let plan = Plan::draw(seed);
    let mut stats = PageParityStats {
        seeds: 1,
        turns: plan.turns(),
        ..PageParityStats::default()
    };
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let disk = Disk::new();
    let turn_wire = Arc::new(Wire::default());
    let mut pages = 0;
    let turn = ran(
        seed,
        &clock,
        "page_parity turn log",
        turn_log(&disk, &turn_wire, &plan, &mut pages),
    )?;
    let gates: SharedGates = Arc::new(MemoryGates::new());
    let gate_wire = Arc::new(Wire::default());
    let gate = ran(
        seed,
        &clock,
        "page_parity gate log",
        gate_log(&gates, &gate_wire, &plan, &mut pages),
    )?;
    stats.pages = pages;
    stats.model_calls =
        turn_wire.calls.load(Ordering::Acquire) + gate_wire.calls.load(Ordering::Acquire);
    stats.events = gate
        .first()
        .map_or(0, |(_, stream)| stream.events.len() as u64);
    let wrong = differences(&turn, &gate);
    if !wrong.is_empty() {
        return Err(format!("{plan:?}: {}", wrong.join(" | ")));
    }
    let mut digest = FNV_OFFSET;
    for (_, stream) in &gate {
        for event in stream.events.iter().chain(&stream.steers) {
            digest = fnv(digest, event.payload.to_string().as_bytes());
        }
    }
    Ok(Checked { digest, stats })
}

pub fn judge(
    seed: u64,
    mutation: PageParityMutation,
    twice: bool,
    verbose: bool,
    totals: &mut PageParityStats,
) -> Option<String> {
    let first = match simulate(seed, mutation) {
        Ok(first) => first,
        Err(error) => return Some(error),
    };
    totals.add(&first.stats);
    if verbose {
        println!("seed {seed} digest {:016x} {:?}", first.digest, first.stats);
    }
    if !twice {
        return None;
    }
    match simulate(seed, mutation) {
        Ok(second) if second.digest == first.digest => None,
        Ok(second) => Some(format!(
            "nondeterminism: digest {:016x} then {:016x}",
            first.digest, second.digest
        )),
        Err(error) => Some(error),
    }
}

pub fn replay(seed: u64, mutation: PageParityMutation) -> String {
    let mut command = format!("nanocode-sim --scenario page_parity --seed {seed}");
    if mutation != PageParityMutation::None {
        command.push_str(" --mutation ");
        command.push_str(mutation.name());
    }
    command
}

pub fn report(
    seeds: &Range<u64>,
    passed: u64,
    failed: u64,
    twice: bool,
    mutation: PageParityMutation,
    totals: &PageParityStats,
) -> ExitCode {
    println!(
        "RESULT seeds={}..{} scenario=page_parity mutation={} passed={passed} failed={failed} twice={twice} stats={totals:?}",
        seeds.start,
        seeds.end,
        mutation.name()
    );
    match mutation {
        PageParityMutation::None if failed == 0 => ExitCode::SUCCESS,
        PageParityMutation::None => ExitCode::FAILURE,
        _ if failed > 0 => {
            println!("MUTATION {} caught by {failed} seeds", mutation.name());
            ExitCode::SUCCESS
        }
        _ => {
            println!("MUTATION {} NOT caught", mutation.name());
            ExitCode::FAILURE
        }
    }
}
