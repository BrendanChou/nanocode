use std::{
    cell::RefCell,
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use nanocode::{
    Agent, Claude, ClaudeClient, DurableAgentExt, PromptRequest,
    claude::{
        durability::ClaudeFold,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::DurableSession,
};
use nanocode_agent::{GateLog, LogPage};
use nanocode_durability_core::{
    Fact, Marker, Outcome, StoredFact, TurnStatus, commit_fact, fold_facts,
};
use nanocode_gatelog::MemoryGates;
use nanocode_gates::{GateFactLog, GateFacts, GateStateStore};
use serde_json::Value;

use super::{
    COMPACT_LIMIT, DONE, Draws, LOOK, MODEL, PLAIN_TOKENS, RESPONSE_TIMEOUT, SESSION, SUMMARIZED,
    Shared, TOOL, catalog, compaction, config, sse, text_block, thinking_block, tool_block,
};
use crate::executor::{Clock, Executor, Task};
use crate::rng::Rng;

const SCOPE: &str = "backend-facts-gates-pages";
const TURNS_MIN: u64 = 3;
const TURNS_MAX: u64 = 8;
const TOOL_ODDS: u64 = 3;
const STEER_ODDS: u64 = 2;
const COMPACT_ODDS: u64 = 2;
const WAYPOINTS: u64 = 2;
const LIMITS: [usize; 5] = [1, 2, 3, 7, 50];
const MAX_BYTES: [Option<usize>; 3] = [None, Some(1), Some(400)];

struct Pager {
    seed: u64,
    reads: bool,
    calls: AtomicU64,
}

impl HttpTransport for Pager {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(request.body.as_bytes())
                .expect("Claude sends a JSON request");
            let call = self.calls.fetch_add(1, Ordering::AcqRel);
            let message = format!("msg_page_{call}");
            let sse = if body.get("compaction").is_some() {
                sse(&message, &[text_block(DONE)], "end_turn", PLAIN_TOKENS)
            } else if compaction(&body) {
                sse(
                    &message,
                    &[text_block(&format!("{SUMMARIZED}{call}"))],
                    "end_turn",
                    PLAIN_TOKENS,
                )
            } else if Rng::derive(self.seed.wrapping_add(call), SCOPE).below(TOOL_ODDS) != 0 {
                let mut blocks = vec![
                    thinking_block(call),
                    tool_block(format!("toolu_page_{call}"), TOOL),
                ];
                if self.reads {
                    blocks.push(tool_block(format!("toolu_page_look_{call}"), LOOK));
                }
                sse(&message, &blocks, "tool_use", PLAIN_TOKENS)
            } else {
                sse(
                    &message,
                    &[text_block(&format!("{DONE} after call {call}"))],
                    "end_turn",
                    PLAIN_TOKENS,
                )
            };
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                super::super::stream::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

struct Plan {
    seed: u64,
    turns: u64,
    steers: Vec<bool>,
    compact_after: Option<u64>,
}

impl Plan {
    fn draw(seed: u64) -> Self {
        let mut rng = Rng::derive(seed, SCOPE);
        let turns = TURNS_MIN + rng.below(TURNS_MAX + 1 - TURNS_MIN);
        let steers = (0..turns).map(|_| rng.below(STEER_ODDS) == 0).collect();
        let compact_after = (rng.below(COMPACT_ODDS) == 0).then(|| rng.below(turns / 2));
        Self {
            seed,
            turns,
            steers,
            compact_after,
        }
    }
}

fn request_id(turn: u64) -> String {
    format!("page-turn-{turn}")
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Seen {
    seq: u64,
    request: Option<String>,
    body: String,
}

fn seen(page: &LogPage) -> Vec<Seen> {
    page.events
        .iter()
        .map(|event| Seen {
            seq: event.seq,
            request: event.request_id.clone(),
            body: event.event.get().to_owned(),
        })
        .collect()
}

fn expected(
    all: &[Seen],
    wanted: Option<&str>,
    after: u64,
    limit: usize,
    max_bytes: Option<usize>,
) -> (Vec<Seen>, u64, bool) {
    let mut events: Vec<Seen> = Vec::new();
    let mut bytes = 0;
    let mut more = false;
    for event in all
        .iter()
        .filter(|event| event.seq > after)
        .filter(|event| wanted.is_none_or(|wanted| event.request.as_deref() == Some(wanted)))
    {
        let size = event.body.len();
        if events.len() == limit
            || max_bytes.is_some_and(|max| !events.is_empty() && bytes + size > max)
        {
            more = true;
            break;
        }
        bytes += size;
        events.push(event.clone());
    }
    let next = events.last().map_or(after, |event| event.seq);
    (events, next, more)
}

async fn page(
    log: &GateLog,
    wanted: Option<&str>,
    after: u64,
    limit: usize,
    max_bytes: Option<usize>,
) -> Result<LogPage, String> {
    match (wanted, max_bytes) {
        (None, None) => log.page(after, limit).await,
        (None, Some(max)) => log.page_bounded(after, limit, max).await,
        (Some(id), None) => log.turn_page(id, after, limit).await,
        (Some(id), Some(max)) => log.turn_page_bounded(id, after, limit, max).await,
    }
    .map_err(|error| format!("page after {after}: {error}"))
}

fn encoded(fact: &StoredFact) -> String {
    serde_json::to_string(fact).expect("a stored fact encodes as JSON")
}

async fn paged(facts: &Arc<GateFactLog>, turns: u64, shape: &str) -> Result<u64, String> {
    let full: Vec<(u64, String)> = facts
        .visit_sequenced(|facts| facts.map(|(seq, fact)| (seq, encoded(fact))).collect())
        .await
        .map_err(|error| format!("visit the whole gate log: {error}"))?;
    let walked = facts
        .visit_from(
            0,
            None,
            Vec::new(),
            |walked: &mut Vec<(u64, String)>, seq, fact| {
                walked.push((seq, encoded(fact)));
                ControlFlow::Continue(())
            },
        )
        .await
        .map_err(|error| format!("walk the gate log: {error}"))?;
    if walked != full {
        let at = walked
            .iter()
            .zip(&full)
            .take_while(|(walked, full)| walked == full)
            .count();
        return Err(format!(
            "gates_pages_walk: walking the {shape} gate log from its start makes {} facts where a full visit makes {}, first differing at fact {at}: walked {:?} full {:?}",
            walked.len(),
            full.len(),
            walked.get(at),
            full.get(at)
        ));
    }
    let log = GateLog::open(Arc::clone(facts), SESSION)
        .await
        .map_err(|error| format!("open the gate log: {error}"))?;
    let all = seen(&page(&log, None, 0, usize::MAX, None).await?);
    let mut wanted: Vec<Option<String>> = vec![None];
    wanted.extend((0..turns).map(|turn| Some(request_id(turn))));
    let mut pages = 0;
    for wanted in &wanted {
        let wanted = wanted.as_deref();
        for limit in LIMITS {
            for max_bytes in MAX_BYTES {
                let mut after = 0;
                loop {
                    let got = page(&log, wanted, after, limit, max_bytes).await?;
                    let (events, next, more) = expected(&all, wanted, after, limit, max_bytes);
                    let shown = seen(&got);
                    if shown != events || got.next_cursor != next || got.has_more != more {
                        return Err(format!(
                            "gates_pages_parity: the {shape} gate log's page of {wanted:?} after {after} (limit {limit}, max bytes {max_bytes:?}) holds {shown:?} next {} more {} where the full iteration holds {events:?} next {next} more {more}",
                            got.next_cursor, got.has_more
                        ));
                    }
                    pages += 1;
                    if !more {
                        break;
                    }
                    if next <= after {
                        return Err(format!(
                            "gates_pages_cursor: the {shape} gate log's pages of {wanted:?} stop advancing at cursor {after}"
                        ));
                    }
                    after = next;
                }
            }
        }
    }
    Ok(pages)
}

async fn finished(facts: &GateFactLog, id: &str) -> Result<(), String> {
    let folded = fold_facts::<ClaudeFold>(facts)
        .await
        .map_err(|error| format!("gates_pages_session: fold turn {id} to close it: {error}"))?;
    let finished = Fact::Marker(Marker::Status {
        turn: id.to_owned(),
        status: TurnStatus::Finished {
            last: folded.seq(),
            outcome: Outcome::Completed,
            result: serde_json::value::to_raw_value(&Value::Null)
                .map_err(|error| error.to_string())?,
            cost_usd: None,
        },
    });
    commit_fact(facts, folded, finished)
        .await
        .map(drop)
        .map_err(|error| format!("close turn {id}: {error}"))
}

async fn session(gates: Arc<MemoryGates>, shared: Arc<Shared>, plan: &Plan) -> Result<(), String> {
    let tooled = Arc::clone(&shared);
    let facts = Arc::new(GateFacts::new(config(gates, Arc::clone(&shared))));
    let log = facts.log(SESSION);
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
    .with_transport(Pager {
        seed: plan.seed,
        reads: shared.reads,
        calls: AtomicU64::new(0),
    });
    let (agent, _): (Agent, _) = Claude::builder(client, MODEL)
        .session_id(SESSION)
        .tools_factory(move |_| Ok(catalog(Arc::clone(&tooled), None)))
        .durability(state)
        .await
        .map_err(|error| error.to_string())?
        .build()
        .map_err(|error| error.to_string())?;
    for turn in 0..plan.turns {
        let id = request_id(turn);
        let running = agent
            .prompt(PromptRequest::new(format!("page through turn {turn}")).request_id(&id))
            .await
            .map_err(|error| format!("prompt turn {turn}: {error}"))?;
        if plan.steers.get(turn as usize).copied().unwrap_or_default() {
            drop(running.steer(format!("steer turn {turn} elsewhere")).await);
        }
        running
            .result()
            .await
            .map_err(|error| format!("turn {turn} result: {error}"))?;
        finished(&log, &id).await?;
        if plan.compact_after == Some(turn) {
            agent
                .set_auto_compact_token_limit(Some(COMPACT_LIMIT))
                .await
                .map_err(|error| error.to_string())?;
            agent
                .compact()
                .await
                .map_err(|error| format!("compact after turn {turn}: {error}"))?;
            agent
                .set_auto_compact_token_limit(None)
                .await
                .map_err(|error| error.to_string())?;
        }
    }
    paged(&log, plan.turns, "live").await?;
    agent.shutdown().await.map_err(|error| error.to_string())
}

async fn checked(gates: Arc<MemoryGates>, shared: Arc<Shared>, plan: Plan) -> Result<(), String> {
    session(Arc::clone(&gates), Arc::clone(&shared), &plan).await?;
    let held = GateFacts::new(config(Arc::new(gates.copied()), Arc::clone(&shared)));
    paged(&held.log(SESSION), plan.turns, "held").await?;
    let fresh = GateFacts::new(config(Arc::new(gates.copied()), shared));
    let log = fresh.log(SESSION);
    fold_facts::<ClaudeFold>(&*log)
        .await
        .map_err(|error| format!("fold the gate log: {error}"))?;
    let before = nanocode_gates::sim::released_walks();
    paged(&log, plan.turns, "released").await?;
    // A log folded from its fold snapshot holds no prefix to release.
    let snapshotted =
        nanocode_gatelog::GateStore::snapshot(&*gates, &nanocode_gatelog::Session::new(SESSION))
            .await
            .map_err(|error| error.to_string())?
            .is_some_and(|body| nanocode_gatelog::sections::sectioned(&body));
    if !snapshotted && nanocode_gates::sim::released_walks() == before {
        return Err(
            "gates_pages_unreleased: a folded settled gate log paged without releasing its prefix"
                .to_owned(),
        );
    }
    Ok(())
}

pub(super) fn check(seed: u64, clock: &Arc<Clock>, draws: Draws) -> Result<(), String> {
    let shared = Shared::new(Draws {
        compact: false,
        escalate: false,
        between: false,
        tasks: false,
        upstream: false,
        bulk: false,
        ..draws
    });
    let plan = Plan::draw(seed);
    let gates = Arc::new(MemoryGates::new());
    nanocode_gates::sim::cap_waypoints(WAYPOINTS);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(checked(gates, shared, plan).await));
    });
    executor.run(vec![task], None);
    nanocode_gates::sim::cap_waypoints(nanocode_gates::sim::WAYPOINTS);
    out.into_inner()
        .ok_or_else(|| "the page parity check never finished".to_owned())?
}
