use std::{
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    ClaudeClient, CodeModeExecutors, HarnessFamily, HostFuture, ModelSelection, Nanocode,
    PromptRequest, Tools,
    claude::transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    durability::{SessionRecord, SessionStore},
    session_host::{Delivery, Driven, InboxHost, LoggedEvent, Next, PassEnd, TurnInbox, TurnState},
    turnlog::OneLog,
};
use nanocode_code_mode::code_mode::{CellJournalSink, CellJournals, LocalCells};
use nanocode_durability_core::StateStore;
use nanocode_gatelog::{GateStore, MemoryGates};
use nanocode_gates::cells::GateCells;
use nanocode_turnlog::Fold;
use serde_json::{Map, Value, json};

use super::{Cost, Host, Loaded, Reopen, Shape, opened, queued, row_bytes_max, submitted};
use crate::{memory, rng::Rng};

const TOOL: &str = "lookup";
const EXECUTOR: &str = "local";
const CELL_CALLS: u64 = 3;
const STORED_KEYS: u64 = 20;
const STORED_BYTES: Range<u64> = 256..4_097;
const SOURCE_BYTES: Range<u64> = 128..1_025;
const TEXT_BYTES: Range<u64> = 128..1_025;

#[derive(Clone, Copy)]
struct Sizes {
    stored: u64,
    source: u64,
    text: u64,
}

struct Wire {
    sizes: Sizes,
    compact_turns: u64,
    turn: AtomicU64,
    round: AtomicU64,
    calls: AtomicU64,
    last: Mutex<String>,
}

impl Wire {
    fn code(&self, at: u64) -> String {
        let sizes = self.sizes;
        format!(
            "const big = '{}'; for (let j = 0; j < {CELL_CALLS}; j++) await tools.{TOOL}({{ key: 'k' + j }}); \
             store('s' + ({at} % {STORED_KEYS}), 'x'.repeat({}) + {at}); text('r'.repeat({}) + big.length)",
            "L".repeat(usize::try_from(sizes.source).expect("a source length fits")),
            sizes.stored,
            sizes.text
        )
    }

    fn begin(&self, at: u64) {
        self.turn.store(at, Ordering::Release);
        self.round.store(0, Ordering::Release);
        self.calls.store(0, Ordering::Release);
    }

    fn ran(&self) -> bool {
        self.round.load(Ordering::Acquire) >= 2
            && self.calls.load(Ordering::Acquire) == CELL_CALLS
    }
}

struct Wired(Arc<Wire>);

impl HttpTransport for Wired {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let compacting = request.body.contains(memory::COMPACT_MARK);
            let at = self.0.turn.load(Ordering::Acquire);
            let answered = request
                .body
                .contains(&format!("\"tool_use_id\":\"toolu_cells{at}r"));
            if !compacting {
                *self.0.last.lock().expect("the last request body") = request.body.to_string();
            }
            drop(request);
            if compacting {
                let id = format!("cells{at}c");
                let block = json!({"type": "text", "text": ""});
                let delta =
                    json!({"type": "text_delta", "text": format!("summary before turn {at}")});
                let sse = crate::server::events(
                    memory::CLAUDE_MODEL,
                    &id,
                    &block,
                    Some(delta),
                    "end_turn",
                );
                return Ok(memory::sse_response(sse));
            }
            let round = self.0.round.fetch_add(1, Ordering::AcqRel);
            let id = format!("cells{at}r{round}");
            let full = answered && (at + 1) % self.0.compact_turns == 0;
            let input_tokens = if full {
                nanocode::claude::default_context_window_tokens(memory::CLAUDE_MODEL)
            } else {
                1
            };
            let (block, delta, stop) = if !answered {
                (
                    json!({"type": "tool_use", "id": format!("toolu_{id}"), "name": "exec", "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": json!({"code": self.0.code(at)}).to_string()}),
                    "tool_use",
                )
            } else {
                (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": "ok"}),
                    "end_turn",
                )
            };
            let sse = crate::server::events_after(
                memory::CLAUDE_MODEL,
                &id,
                (&block, Some(delta)),
                stop,
                input_tokens,
            );
            Ok(memory::sse_response(sse))
        })
    }
}

struct Quiet;

impl InboxHost for Quiet {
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

struct Lookup(Arc<Wire>);

impl nanocode::FunctionHandler for Lookup {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        self.0.calls.fetch_add(1, Ordering::AcqRel);
        Box::pin(async move { Ok(json!({"key": input.get("key"), "value": 1})) })
    }
}

async fn journals(log: &Arc<OneLog>) -> Result<CellJournals, String> {
    log.journals()
        .await
        .map_err(|error| format!("the cell journals do not open: {error}"))
}

async fn runtime(
    wire: &Arc<Wire>,
    store: SessionStore,
    journals: CellJournals,
) -> Result<Nanocode, String> {
    let executors = CodeModeExecutors::new();
    executors.insert(EXECUTOR, Arc::new(LocalCells::new().journals(journals)));
    executors.set_default(Some(Arc::from(EXECUTOR)));
    let tools = Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            TOOL,
            "Look up a key.",
            json!({"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]}),
            Arc::new(Lookup(Arc::clone(wire))),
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

fn session_store(log: &Arc<OneLog>) -> Result<SessionStore, String> {
    nanocode::session_store(log.store()).map_err(|error| error.to_string())
}

async fn cell_turn(
    log: &OneLog,
    agent: &nanocode::Agent,
    wire: &Wire,
    rng: &mut Rng,
    at: u64,
) -> Result<(), String> {
    let request = submitted(log, rng, at).await?;
    wire.begin(at);
    let running = agent
        .prompt(
            PromptRequest::new(format!("turn {at}: run a cell")).request_id(format!("cells-{at}")),
        )
        .await
        .map_err(|error| format!("turn {at}: {error}"))?;
    running
        .result()
        .await
        .map_err(|error| format!("turn {at} result: {error}"))?;
    if !wire.ran() {
        return Err(format!("turn {at} ran no cell"));
    }
    let result = Map::from_iter([("text".to_owned(), Value::String(format!("answer {at}")))]);
    match log.finish(&request, TurnState::Completed, &result).await {
        Ok(Some(_)) => Ok(()),
        answer => Err(format!("turn {at} finishes as {answer:?}")),
    }
}

async fn written(
    host: &Host,
    rng: &mut Rng,
    shape: Shape,
    wire: &Arc<Wire>,
) -> Result<usize, String> {
    let log = opened(host, shape).await?;
    let runtime = runtime(wire, session_store(&log)?, journals(&log).await?).await?;
    let agent = memory::claude_spawn(&runtime, true).await?;
    for at in 0..shape.turns {
        cell_turn(&log, &agent, wire, rng, at).await?;
    }
    memory::close(Some(agent)).await;
    drop(runtime.shutdown().await);
    let mut store = log.store();
    store
        .flush()
        .await
        .map_err(|error| format!("the log does not flush: {error}"))?;
    Ok(log.read(nanocode_turnlog::sim::owner_sections_max).await)
}

pub(super) struct Idle {
    pub(super) opened: usize,
    pub(super) opened_heap: usize,
    pub(super) journals: usize,
    pub(super) store: usize,
    pub(super) heap: usize,
}

pub(super) async fn reopen(seed: u64, shape: Shape) -> Result<(Reopen, u64), String> {
    reopen_idle(seed, shape)
        .await
        .map(|(reopen, rows, _)| (reopen, rows))
}

pub(super) async fn reopen_idle(seed: u64, shape: Shape) -> Result<(Reopen, u64, Idle), String> {
    let host = Host::new();
    let mut rng = Rng::derive(seed, "warm-cells");
    let wire = Arc::new(Wire {
        sizes: Sizes {
            stored: rng.range(STORED_BYTES.start, STORED_BYTES.end),
            source: rng.range(SOURCE_BYTES.start, SOURCE_BYTES.end),
            text: rng.range(TEXT_BYTES.start, TEXT_BYTES.end),
        },
        compact_turns: shape.compact,
        turn: AtomicU64::new(0),
        round: AtomicU64::new(0),
        calls: AtomicU64::new(0),
        last: Mutex::default(),
    });
    let sections = written(&host, &mut rng, shape, &wire).await?;
    if sections > 1 {
        return Err(format!(
            "a cell session written warm lists {sections} sections after {} turns, where each warm write snapshots it whole",
            shape.turns
        ));
    }
    let baseline = memory::Heap::count().live;
    let before = host.meter.cost();
    let log = opened(&host, shape).await?;
    let open = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    let before = host.meter.cost();
    let store = session_store(&log)?;
    let journals = journals(&log).await?;
    let runtime = runtime(&wire, store.clone(), journals.clone()).await?;
    let record = SessionRecord::root(
        memory::SESSION,
        ModelSelection::new(HarnessFamily::Claude, memory::CLAUDE_MODEL),
        None,
    );
    let (inbox, mut pump) = TurnInbox::open(
        (*runtime).clone(),
        &store,
        record,
        Arc::clone(&log),
        Arc::new(Quiet),
        Duration::ZERO,
    )
    .await
    .map_err(|error| format!("the inbox does not open: {error}"))?;
    let restore = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    let opened = journals.held_bytes() + store.held_bytes();
    let opened_heap = memory::Heap::count().live.saturating_sub(baseline);
    let request = queued(&log, &mut rng, shape.turns).await?;
    wire.begin(shape.turns);
    let before = host.meter.cost();
    let live = memory::Heap::reset_peak();
    let pages = nanocode_durability::sim::hydrated_receipt_pages();
    let loaded = nanocode::claude::sim::conversation_loaded();
    let driven = crate::inboxstress::pumped(&mut pump, inbox.drive(Some(&request)))
        .await
        .map_err(|error| format!("the first turn after the reopen: {error}"))?;
    let conversation = Loaded::since(loaded);
    let heap = memory::Heap::count().peak.saturating_sub(live) as u64;
    let receipts = nanocode_durability::sim::hydrated_receipt_pages() - pages;
    let first = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    if !matches!(driven, Driven::Finished(_)) || !wire.ran() {
        return Err(format!("the first turn after the reopen ran as {driven:?}"));
    }
    let idle = Idle {
        opened,
        opened_heap,
        journals: journals.held_bytes(),
        store: store.held_bytes(),
        heap: memory::Heap::count().live.saturating_sub(baseline),
    };
    drop(inbox);
    drop(pump);
    drop(runtime.shutdown().await);
    let reopen = Reopen {
        records_reread: 0,
        root: super::root_bytes(&host).await?,
        open,
        restore,
        read_all: restore.resident,
        first,
        heap,
        receipts,
        conversation,
        load: super::Fetched::default(),
    };
    Ok((reopen, row_bytes_max(&host).await?, idle))
}

pub(super) async fn gate_reopen(seed: u64, shape: Shape) -> Result<(), String> {
    let host = Host::new();
    let mut rng = Rng::derive(seed, "warm-gate-cells");
    let wire = Arc::new(Wire {
        sizes: Sizes {
            stored: rng.range(STORED_BYTES.start, STORED_BYTES.end),
            source: rng.range(SOURCE_BYTES.start, SOURCE_BYTES.end),
            text: rng.range(TEXT_BYTES.start, TEXT_BYTES.end),
        },
        compact_turns: shape.turns + 2,
        turn: AtomicU64::new(0),
        round: AtomicU64::new(0),
        calls: AtomicU64::new(0),
        last: Mutex::default(),
    });
    let gates = Arc::new(MemoryGates::new());
    let cells = || {
        CellJournals::with_sink(GateCells::new_sync(
            Arc::clone(&gates) as Arc<dyn GateStore + Send + Sync>
        ) as Arc<dyn CellJournalSink>)
    };
    let log = opened(&host, shape).await?;
    let crashed = runtime(&wire, session_store(&log)?, cells()).await?;
    let agent = memory::claude_spawn(&crashed, true).await?;
    for at in 0..shape.turns {
        cell_turn(&log, &agent, &wire, &mut rng, at).await?;
    }
    memory::close(Some(agent)).await;
    let mut flushed = log.store();
    flushed
        .flush()
        .await
        .map_err(|error| format!("the log does not flush: {error}"))?;
    drop(crashed);
    drop(log);
    let log = opened(&host, shape).await?;
    let store = session_store(&log)?;
    let runtime = runtime(&wire, store.clone(), cells()).await?;
    let record = SessionRecord::root(
        memory::SESSION,
        ModelSelection::new(HarnessFamily::Claude, memory::CLAUDE_MODEL),
        None,
    );
    let (inbox, mut pump) = TurnInbox::open(
        (*runtime).clone(),
        &store,
        record,
        Arc::clone(&log),
        Arc::new(Quiet),
        Duration::ZERO,
    )
    .await
    .map_err(|error| format!("the inbox does not open after a crash: {error}"))?;
    let at = shape.turns;
    let request = queued(&log, &mut rng, at).await?;
    wire.begin(at);
    let driven = crate::inboxstress::pumped(&mut pump, inbox.drive(Some(&request)))
        .await
        .map_err(|error| format!("the first turn after a crash: {error}"))?;
    let rounds = wire.round.load(Ordering::Acquire);
    let calls = wire.calls.load(Ordering::Acquire);
    let last = wire.last.lock().expect("the last request body").clone();
    drop(inbox);
    drop(pump);
    drop(runtime.shutdown().await);
    if !matches!(driven, Driven::Finished(_)) || rounds != 2 || calls != CELL_CALLS {
        return Err(format!(
            "the first turn after a crash over gate cells ran as {driven:?} with {rounds} model calls and {calls} lookups"
        ));
    }
    for turn in 0..=at {
        let results = last
            .matches(&format!("\"tool_use_id\":\"toolu_cells{turn}r0\""))
            .count();
        if results != 1 {
            return Err(format!(
                "after a crash over gate cells the model saw turn {turn}'s cell result {results} times"
            ));
        }
    }
    Ok(())
}

pub(super) struct Turned {
    pub(super) cost: Cost,
    pub(super) receipts: u64,
    pub(super) snapshots: u64,
}

pub(super) async fn live(seed: u64, shape: Shape) -> Result<(Vec<Turned>, u64), String> {
    let host = Host::new();
    let mut rng = Rng::derive(seed, "warm-live");
    let wire = Arc::new(Wire {
        sizes: Sizes {
            stored: rng.range(STORED_BYTES.start, STORED_BYTES.end),
            source: rng.range(SOURCE_BYTES.start, SOURCE_BYTES.end),
            text: rng.range(TEXT_BYTES.start, TEXT_BYTES.end),
        },
        compact_turns: shape.compact,
        turn: AtomicU64::new(0),
        round: AtomicU64::new(0),
        calls: AtomicU64::new(0),
        last: Mutex::default(),
    });
    let log = opened(&host, shape).await?;
    let store = session_store(&log)?;
    let journals = journals(&log).await?;
    let runtime = runtime(&wire, store.clone(), journals.clone()).await?;
    let record = SessionRecord::root(
        memory::SESSION,
        ModelSelection::new(HarnessFamily::Claude, memory::CLAUDE_MODEL),
        None,
    );
    let (inbox, mut pump) = TurnInbox::open(
        (*runtime).clone(),
        &store,
        record,
        Arc::clone(&log),
        Arc::new(Quiet),
        Duration::ZERO,
    )
    .await
    .map_err(|error| format!("the live inbox does not open: {error}"))?;
    let mut turns = Vec::new();
    for at in 0..shape.turns {
        let snapshots = log.stats().await.snapshots;
        let before = host.meter.cost();
        let pages = nanocode_durability::sim::hydrated_receipt_pages();
        let request = queued(&log, &mut rng, at).await?;
        wire.begin(at);
        let driven = crate::inboxstress::pumped(&mut pump, inbox.drive(Some(&request)))
            .await
            .map_err(|error| format!("live turn {at}: {error}"))?;
        if !matches!(driven, Driven::Finished(_)) || !wire.ran() {
            return Err(format!("live turn {at} ran as {driven:?}"));
        }
        let cost = host.meter.cost().since(before, 0);
        turns.push(Turned {
            cost,
            receipts: nanocode_durability::sim::hydrated_receipt_pages() - pages,
            snapshots: log.stats().await.snapshots - snapshots,
        });
    }
    drop(inbox);
    drop(pump);
    drop(runtime.shutdown().await);
    Ok((turns, row_bytes_max(&host).await?))
}
