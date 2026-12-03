use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use nanocode::{
    backend::Prompt,
    codex::transport::host::{
        ConnectedHost, HostConnectRequest, HostError, HostFuture, HostHttpResponse, HostTransport,
        send_http,
    },
    durability::{SessionRecord, SessionStore},
    http::{BoxFuture, Error, Request, Response, Sender},
    session_host::{Submission, TurnInbox, TurnRecord, TurnState},
};
use nanocode_sync::Atom;
use serde_json::{Value, json};

use super::{
    Backend, Inbox, Process, Reply, TOOL, assembled, claude_events, codex_events, final_message,
    finished, gemini_events, log_policy,
};
use crate::{
    disk::Disk,
    executor::{Clock, Ended},
    requestclose::pumped,
    rng::{FNV_OFFSET, Rng, fnv},
    steercarry::{epoch, event_stream},
    turnlog::SimHost,
};

pub(super) const BACKENDS: [Backend; 2] = [Backend::Claude, Backend::Gemini];
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000000057a4";
pub(super) const EARLIER: &str = "EARLIER say hello";
const EARLIER_ANSWER: &str = "hello";
pub(super) const MAIN: &str = "DELIVERED look the value up until done";
pub(super) const MAIN_ID: &str = "delivered-main";
const ANSWER: &str = "done after the delivered response";
pub(super) const NEXT: &str = "AFTERWARDS say what the lookups found";
pub(super) const NEXT_ID: &str = "delivered-next";
const NEXT_ANSWER: &str = "the lookups found the value";
const FOUND: &str = "delivered-found";
const EARLIER_MAX: u64 = 2;
const ROUNDS_MAX: u64 = 3;
const HOLDS_MAX: u64 = 2;
pub(super) const LIVES_MAX: u64 = HOLDS_MAX + 1;
const EARLIER_NUMBER: usize = 50;
const NEXT_NUMBER: usize = 90;
const CONTEXT_BYTES: usize = 120;
const REFRESH: &str = "\"max_tokens\":0,";

#[derive(Clone, Debug)]
pub(super) struct Plan {
    pub(super) backend: Backend,
    pub(super) earlier: u64,
    pub(super) rounds: u64,
    pub(super) holds: BTreeSet<u64>,
}

impl Plan {
    pub(super) fn of(seed: u64, backend: Backend) -> Self {
        let mut rng = Rng::derive(seed, &format!("host_interrupt delivered {backend:?}"));
        let earlier = rng.range(0, EARLIER_MAX);
        let rounds = rng.range(0, ROUNDS_MAX);
        let wanted = rng.range(1, HOLDS_MAX.min(rounds + 1));
        let mut holds = BTreeSet::new();
        while (holds.len() as u64) < wanted {
            holds.insert(rng.range(0, rounds));
        }
        assert!(
            !holds.is_empty(),
            "a delivered case holds at least one model call"
        );
        assert!(
            holds.iter().all(|hold| *hold <= rounds),
            "a hold names a model call the turn makes"
        );
        Self {
            backend,
            earlier,
            rounds,
            holds,
        }
    }
}

#[derive(Clone)]
pub(super) struct Held {
    digest: u64,
    bytes: Vec<u8>,
    pub(super) body: String,
    pub(super) round: u64,
    events: String,
}

#[derive(Clone, Default)]
pub(super) struct Ledger {
    pub(super) holds: BTreeSet<u64>,
    pub(super) delivered: Vec<Held>,
    pub(super) held: u64,
    pub(super) claimed: u64,
    pub(super) provided: Vec<(u64, String)>,
    pub(super) differs: Vec<String>,
    pub(super) refreshes: u64,
    pub(super) runs: BTreeMap<String, u64>,
}

enum Served {
    Claimed(String),
    Held,
    Provided(String),
}

pub(super) struct Model {
    pub(super) backend: Backend,
    pub(super) rounds: u64,
    pub(super) ledger: Atom<Ledger>,
    pub(super) store: Atom<Option<SessionStore>>,
}

impl Model {
    fn answered(&self, body: &str) -> Option<u64> {
        if body.contains(NEXT) || !body.contains(MAIN) {
            return None;
        }
        let marker = match self.backend {
            Backend::Claude => "\"type\":\"tool_result\"",
            Backend::Codex => "\"type\":\"function_call_output\"",
            Backend::Gemini => "\"functionResponse\"",
        };
        let results = self
            .backend
            .conversation(body)
            .iter()
            .map(|item| item.to_string().matches(marker).count() as u64)
            .sum();
        Some(results)
    }

    fn events(&self, body: &str, answered: Option<u64>) -> String {
        let (number, reply) = match answered {
            _ if body.contains(NEXT) => (NEXT_NUMBER, Reply::Text(NEXT_ANSWER)),
            Some(results) if results < self.rounds => {
                (round_number(results), Reply::Tool(TOOL, json!({})))
            }
            Some(results) => (round_number(results), Reply::Text(ANSWER)),
            None => (
                EARLIER_NUMBER + body.matches(EARLIER).count(),
                Reply::Text(EARLIER_ANSWER),
            ),
        };
        match self.backend {
            Backend::Claude => claude_events(number, &reply),
            Backend::Codex => codex_events(number, &reply),
            Backend::Gemini => gemini_events(&reply),
        }
    }

    fn served(
        &self,
        digest: u64,
        bytes: Vec<u8>,
        events: String,
        answered: Option<u64>,
        conversation: &str,
        body: &str,
    ) -> Served {
        self.ledger.update(|ledger| {
            if let Some(at) = ledger
                .delivered
                .iter()
                .position(|held| held.digest == digest)
            {
                let claimed = ledger.delivered.remove(at);
                ledger.claimed += 1;
                return Served::Claimed(claimed.events);
            }
            if let Some(waiting) = ledger.delivered.first() {
                let differs = difference(&waiting.bytes, &bytes);
                ledger.differs.push(differs);
            }
            ledger.provided.push((digest, conversation.to_owned()));
            if answered.is_some_and(|results| ledger.holds.remove(&results)) {
                ledger.held += 1;
                ledger.delivered.push(Held {
                    digest,
                    bytes: bytes.clone(),
                    body: body.to_owned(),
                    round: answered.unwrap_or_default(),
                    events: events.clone(),
                });
                return Served::Held;
            }
            Served::Provided(events.clone())
        })
    }
}

fn round_number(results: u64) -> usize {
    usize::try_from(results + 1).expect("a round number fits in usize")
}

pub(super) fn difference(held: &[u8], sent: &[u8]) -> String {
    let at = held
        .iter()
        .zip(sent)
        .take_while(|(held, sent)| held == sent)
        .count();
    let shown = |bytes: &[u8]| {
        String::from_utf8_lossy(
            &bytes[at.saturating_sub(CONTEXT_BYTES)..(at + CONTEXT_BYTES).min(bytes.len())],
        )
        .into_owned()
    };
    format!(
        "model_delivery_request_differs: the first request of the new host life differs from the one in flight when the last life ended at byte {at} of {} / {}: in flight {:?} resent {:?}",
        held.len(),
        sent.len(),
        shown(held),
        shown(sent)
    )
}

fn streamed(events: String) -> Response {
    Response::new(
        nanocode_http::types::StatusCode::OK,
        event_stream(),
        Box::pin(nanocode_sync::stream::once(async move {
            Ok(events.into_bytes())
        })),
    )
}

#[derive(Clone)]
pub(super) struct Wire(pub(super) Arc<Model>);

impl Sender for Wire {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, Error>> {
        Box::pin(async move {
            nanocode_platform::sleep(Duration::from_millis(10)).await;
            let mut bytes = request.url.clone().into_bytes();
            bytes.push(b'\n');
            for (name, value) in &request.headers {
                bytes.extend_from_slice(name.as_str().as_bytes());
                bytes.push(b':');
                bytes.extend_from_slice(value.as_bytes());
                bytes.push(b'\n');
            }
            let body = request.body.collect().await?;
            bytes.extend_from_slice(&body);
            let text = String::from_utf8_lossy(&body).into_owned();
            let answered = self.0.answered(&text);
            let events = self.0.events(&text, answered);
            if text.contains(REFRESH) {
                self.0.ledger.update(|ledger| ledger.refreshes += 1);
                return Ok(streamed(events));
            }
            let digest = fnv(FNV_OFFSET, &bytes);
            let conversation = Value::Array(self.0.backend.conversation(&text)).to_string();
            match self
                .0
                .served(digest, bytes, events, answered, &conversation, &text)
            {
                Served::Claimed(events) | Served::Provided(events) => Ok(streamed(events)),
                Served::Held => {
                    let store = self.0.store.read(Clone::clone);
                    if let Some(store) = store {
                        store
                            .flush()
                            .await
                            .map_err(|error| Error::new(format!("handoff flush: {error}")))?;
                    }
                    std::future::pending().await
                }
            }
        })
    }
}

impl HostTransport for Wire {
    fn connect<'a>(
        &'a self,
        _request: HostConnectRequest<'a>,
    ) -> HostFuture<'a, Result<ConnectedHost, HostError>> {
        Box::pin(async { Err(HostError::new("the simulated host serves HTTPS only")) })
    }

    fn http<'a>(
        &'a self,
        request: HostConnectRequest<'a>,
        body: &'a str,
    ) -> HostFuture<'a, Result<HostHttpResponse, HostError>> {
        Box::pin(send_http(self, request, body))
    }

    fn sleep<'a>(&'a self, _session_id: &'a str, duration: Duration) -> HostFuture<'a, ()> {
        Box::pin(nanocode_platform::sleep(duration))
    }
}

pub(super) struct Lookup(pub(super) Arc<Model>);

impl nanocode::FunctionHandler for Lookup {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _input: Value,
        context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        let id = context.call_id().to_owned();
        Box::pin(async move {
            self.0.ledger.update(|ledger| {
                *ledger.runs.entry(id.clone()).or_default() += 1;
            });
            Ok(Value::String(FOUND.to_owned()))
        })
    }
}

async fn open(disk: &Arc<Disk>, model: &Arc<Model>) -> Result<Process, String> {
    let host: Arc<dyn nanocode::turnlog::LogHost> = Arc::new(SimHost::new(Arc::clone(disk)));
    let parts = crate::onelog::parts(host, "sim", log_policy())
        .await
        .map_err(|error| format!("turn log: {error}"))?;
    parts.log.settle_durably();
    let runtime = assembled(
        model.backend,
        false,
        Wire(Arc::clone(model)),
        Arc::new(Lookup(Arc::clone(model))),
        &parts,
    )?;
    model
        .store
        .update(|store| *store = Some(parts.store.clone()));
    let record = SessionRecord::root(SESSION, model.backend.selection(), None);
    let (inbox, pump) = TurnInbox::open(
        (*runtime).clone(),
        &parts.store,
        record,
        Arc::clone(&parts.log),
        Arc::new(Inbox),
        Duration::from_millis(5),
    )
    .await
    .map_err(|error| format!("open inbox: {error}"))?;
    Ok(Process {
        inbox,
        pump,
        store: parts.store.clone(),
        facts: None,
    })
}

async fn submit(process: &Process, request_id: &str, prompt: &str) -> Result<(), String> {
    process
        .inbox
        .log()
        .submit(&Submission {
            request_id: request_id.to_owned(),
            prompt: Prompt::new(prompt),
            hand: None,
            metadata: serde_json::value::to_raw_value(&json!({})).expect("an empty object encodes"),
        })
        .await
        .map(drop)
        .map_err(|error| format!("submit {request_id}: {error}"))
}

fn request_ids(plan: &Plan) -> Vec<String> {
    (0..plan.earlier)
        .map(|turn| format!("delivered-earlier-{turn}"))
        .chain([MAIN_ID.to_owned(), NEXT_ID.to_owned()])
        .collect()
}

async fn life(process: &Process, plan: &Plan, number: u64) -> Result<Vec<TurnRecord>, String> {
    if number == 0 {
        for turn in 0..plan.earlier {
            submit(process, &format!("delivered-earlier-{turn}"), EARLIER).await?;
            finished(process).await?;
        }
        submit(process, MAIN_ID, MAIN).await?;
    }
    finished(process).await?;
    submit(process, NEXT_ID, NEXT).await?;
    finished(process).await?;
    let mut records = Vec::new();
    for id in request_ids(plan) {
        let record = process
            .inbox
            .log()
            .turn(&id)
            .await
            .map_err(|error| format!("turn {id}: {error}"))?
            .ok_or_else(|| format!("the log holds no turn {id}"))?;
        records.push(record);
    }
    Ok(records)
}

pub(super) struct Lived {
    pub(super) ledger: Ledger,
    pub(super) answers: Vec<(TurnState, String)>,
    pub(super) lives: u64,
}

fn lived(seed: u64, plan: &Plan, holds: BTreeSet<u64>) -> Result<Lived, String> {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let disk = Disk::new();
    let model = Arc::new(Model {
        backend: plan.backend,
        rounds: plan.rounds,
        ledger: Atom::new(Ledger {
            holds,
            ..Ledger::default()
        }),
        store: Atom::new(None),
    });
    for number in 0..LIVES_MAX {
        let held = model.ledger.read(|ledger| ledger.held);
        let (ended, result) = epoch(
            seed,
            &clock,
            &format!("host_interrupt delivered {plan:?} {number}"),
            async {
                let mut process = open(&disk, &model).await?;
                let mut pump = std::mem::replace(&mut process.pump, Box::pin(async {}));
                pumped(&mut pump, life(&process, plan, number)).await
            },
        );
        match (ended, result) {
            (Ended::Finished, Some(Ok(records))) => {
                return Ok(Lived {
                    ledger: model.ledger.read(Clone::clone),
                    answers: records
                        .iter()
                        .map(|record| (record.state, final_message(record).unwrap_or_default()))
                        .collect(),
                    lives: number + 1,
                });
            }
            (_, Some(Err(error))) => return Err(format!("host life {number}: {error}")),
            (ended, None) if model.ledger.read(|ledger| ledger.held) > held => {
                assert!(
                    ended != Ended::Finished,
                    "a life with a held model call never finishes"
                );
            }
            (ended, _) => {
                return Err(format!(
                    "host life {number} ended {ended:?} with no model call in flight"
                ));
            }
        }
    }
    Err(format!(
        "the turn was still open after {LIVES_MAX} host lives"
    ))
}

fn answers(plan: &Plan, got: &[(TurnState, String)]) -> Vec<String> {
    let wanted: Vec<(TurnState, String)> = (0..plan.earlier)
        .map(|_| EARLIER_ANSWER)
        .chain([ANSWER, NEXT_ANSWER])
        .map(|answer| (TurnState::Completed, answer.to_owned()))
        .collect();
    if got == wanted.as_slice() {
        return Vec::new();
    }
    vec![format!("the turns ended {got:?} instead of {wanted:?}")]
}

pub(super) fn simulate_case(seed: u64, plan: &Plan) -> (Vec<String>, u64, u64) {
    let reference = match lived(seed, plan, BTreeSet::new()) {
        Ok(reference) => reference,
        Err(error) => {
            return (
                vec![format!("the uninterrupted run: {error}")],
                0,
                FNV_OFFSET,
            );
        }
    };
    let delivered = match lived(seed, plan, plan.holds.clone()) {
        Ok(delivered) => delivered,
        Err(error) => return (vec![format!("the delivered run: {error}")], 0, FNV_OFFSET),
    };
    judged(plan, &reference, &delivered)
}

pub(super) fn judged(plan: &Plan, reference: &Lived, delivered: &Lived) -> (Vec<String>, u64, u64) {
    let calls = delivered.ledger.provided.len() as u64;
    let digest =
        delivered
            .ledger
            .provided
            .iter()
            .fold(FNV_OFFSET, |digest, (sent, conversation)| {
                fnv(fnv(digest, &sent.to_le_bytes()), conversation.as_bytes())
            });
    let mut wrong = answers(plan, &reference.answers);
    wrong.extend(answers(plan, &delivered.answers));
    wrong.extend(delivered.ledger.differs.iter().cloned());
    let holds = plan.holds.len() as u64;
    if delivered.lives != holds + 1 {
        wrong.push(format!(
            "the delivered run took {} host lives for {holds} held model calls",
            delivered.lives
        ));
    }
    if delivered.ledger.held != holds || delivered.ledger.claimed != holds {
        wrong.push(format!(
            "model_delivery_claimed_once: {holds} held model calls were held {} times and their delivered responses claimed {} times",
            delivered.ledger.held, delivered.ledger.claimed
        ));
    }
    if !delivered.ledger.delivered.is_empty() {
        wrong.push(format!(
            "model_delivery_claimed_once: {} delivered responses were never claimed",
            delivered.ledger.delivered.len()
        ));
    }
    let once = delivered.ledger.runs.values().all(|runs| *runs == 1);
    if !once || delivered.ledger.runs.len() as u64 != plan.rounds {
        wrong.push(format!(
            "model_delivery_tools_once: {} tool rounds ran the host tool as {:?}",
            plan.rounds, delivered.ledger.runs
        ));
    }
    if reference.ledger.runs.len() != delivered.ledger.runs.len() {
        wrong.push(format!(
            "model_delivery_tools_once: the uninterrupted run ran {} host tool calls and the delivered run {}",
            reference.ledger.runs.len(),
            delivered.ledger.runs.len()
        ));
    }
    let conversations = |requests: &[(u64, String)]| {
        requests
            .iter()
            .map(|(_, sent)| sent.clone())
            .collect::<Vec<_>>()
    };
    let (sent, expected) = (
        conversations(&delivered.ledger.provided),
        conversations(&reference.ledger.provided),
    );
    if let Some(at) =
        (0..sent.len().max(expected.len())).find(|at| sent.get(*at) != expected.get(*at))
    {
        let shown = match (sent.get(at), expected.get(at)) {
            (Some(sent), Some(expected)) => difference(expected.as_bytes(), sent.as_bytes()),
            _ => String::new(),
        };
        wrong.push(format!(
            "model_delivery_same_log: the conversation of the delivered run's model request {at} of {} differs from the uninterrupted run's of {}: {shown}",
            sent.len(),
            expected.len()
        ));
    }
    (wrong, calls, digest)
}
