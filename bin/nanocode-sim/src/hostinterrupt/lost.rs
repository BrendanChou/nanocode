use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    ClaudeClient, Nanocode, Thinking, Tools,
    backend::Prompt,
    claude::transport::SenderTransport,
    durability::SessionRecord,
    http::{BoxFuture, Error, Request, Response, Sender},
    session_host::{Driven, Submission, TurnInbox, TurnLog, TurnRecord, TurnState},
    turnlog::{OneLog, Parts},
};
use serde_json::{Value, json};

use super::{ANSWER, BASE_URL, Backend, DRIVES_MAX, Inbox, Reply, claude_events};
use crate::{
    disk::Disk,
    executor::{Clock, Ended},
    requestclose::pumped,
    steercarry::{epoch, event_stream},
    turnlog::SimHost,
};

const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000000057a4";
const REQUEST: &str = "state-lost";
const PROMPT: &str = "LOSTSTATE look the value up and answer";
const TOOL: &str = "lookup";
const FOUND: &str = "found-value";
const MISSING: &str = "durable state is missing";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lost {
    BeforeAdmission,
    AfterDispatch,
}

pub(super) const LOSSES: [Lost; 2] = [Lost::BeforeAdmission, Lost::AfterDispatch];

struct Wire {
    paused: AtomicBool,
    calls: AtomicU64,
    lookups: AtomicU64,
}

impl Wire {
    fn reply(&self, body: &str) -> Result<Reply, Error> {
        let answered = Backend::Claude
            .conversation(body)
            .iter()
            .any(|message| message.to_string().contains(FOUND));
        if !answered {
            return Ok(Reply::Tool(TOOL, json!({})));
        }
        if self.paused.swap(true, Ordering::AcqRel) {
            return Ok(Reply::Text(ANSWER));
        }
        Err(Error::new("the host is pausing this run").interrupted(true))
    }
}

#[derive(Clone)]
struct Model(Arc<Wire>);

impl Sender for Model {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, Error>> {
        Box::pin(async move {
            nanocode_platform::sleep(Duration::from_millis(10)).await;
            let body = String::from_utf8_lossy(&request.body.collect().await?).into_owned();
            let number = self.0.calls.fetch_add(1, Ordering::AcqRel) + 1;
            let number = usize::try_from(number).unwrap_or(usize::MAX);
            let body = claude_events(number, &self.0.reply(&body)?);
            Ok(Response::new(
                nanocode_http::types::StatusCode::OK,
                event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(body.into_bytes()) },
                )),
            ))
        })
    }
}

struct Lookup(Arc<Wire>);

impl nanocode::FunctionHandler for Lookup {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            self.0.lookups.fetch_add(1, Ordering::AcqRel);
            Ok(Value::String(FOUND.to_owned()))
        })
    }
}

async fn parts(disk: &Arc<Disk>) -> Result<Parts, String> {
    let host: Arc<dyn nanocode::turnlog::LogHost> = Arc::new(SimHost::new(Arc::clone(disk)));
    let parts = crate::onelog::parts(host, "sim", super::log_policy())
        .await
        .map_err(|error| format!("turn log: {error}"))?;
    parts.log.settle_durably();
    Ok(parts)
}

async fn open(
    log: &Parts,
    state: &Arc<Disk>,
    wire: &Arc<Wire>,
) -> Result<(TurnInbox<OneLog>, nanocode::HostFuture<'static, ()>), String> {
    let durable = parts(state).await?;
    let tools = Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            TOOL,
            "Look the value up",
            json!({"type": "object", "properties": {}}),
            Arc::new(Lookup(Arc::clone(wire))),
        ))
        .effect_gate(Arc::clone(&durable.gate))
        .cell_journals(durable.journals.clone())
        .build()
        .map_err(|error| format!("tools: {error}"))?;
    let client = ClaudeClient::messages_api(
        BASE_URL,
        "sk-sim",
        Duration::from_secs(10),
        Duration::from_secs(600),
    )
    .map_err(|error| format!("claude client: {error}"))?
    .with_transport(SenderTransport(Model(Arc::clone(wire))));
    let runtime = Nanocode::builder()
        .tools(tools)
        .runner_management(false)
        .thinking(Thinking::Low)
        .workspace(std::env::temp_dir())
        .durability(durable.store.clone())
        .claude(nanocode::ClaudeHarness::new(client).direct_tools_for(|_| true))
        .build()
        .map_err(|error| format!("runtime build: {error}"))?;
    let record = SessionRecord::root(SESSION, Backend::Claude.selection(), None);
    TurnInbox::open(
        (*runtime).clone(),
        &durable.store,
        record,
        Arc::clone(&log.log),
        Arc::new(Inbox),
        Duration::from_millis(5),
    )
    .await
    .map_err(|error| format!("open inbox: {error}"))
}

async fn started(inbox: &TurnInbox<OneLog>, lost: Lost) -> Result<(), String> {
    let log = inbox.log();
    log.submit(&Submission {
        request_id: REQUEST.to_owned(),
        prompt: Prompt::new(PROMPT),
        hand: None,
        metadata: serde_json::value::to_raw_value(&json!({})).expect("an empty object encodes"),
    })
    .await
    .map_err(|error| format!("submit: {error}"))?;
    match lost {
        Lost::BeforeAdmission => {
            TurnLog::start(log.as_ref(), REQUEST)
                .await
                .map_err(|error| format!("start: {error}"))?;
        }
        Lost::AfterDispatch => match inbox
            .drive(None)
            .await
            .map_err(|error| format!("drive: {error}"))?
        {
            Driven::Interrupted(id) if id == REQUEST => {}
            driven => return Err(format!("the paused drive returned {driven:?}")),
        },
    }
    let state = TurnLog::turn(log.as_ref(), REQUEST)
        .await
        .map_err(|error| format!("turn: {error}"))?
        .map(|record| record.state);
    if state == Some(TurnState::Running) {
        Ok(())
    } else {
        Err(format!("the request is {state:?} before the restart"))
    }
}

async fn finished(inbox: &TurnInbox<OneLog>) -> Result<TurnRecord, String> {
    for _ in 0..DRIVES_MAX {
        match inbox
            .drive(None)
            .await
            .map_err(|error| format!("drive: {error}"))?
        {
            Driven::Finished(record) => return Ok(record),
            Driven::Interrupted(id) => {
                return Err(format!("the restarted drive interrupted {id}"));
            }
            Driven::Idle | Driven::Busy | Driven::Resumed(_) | Driven::Waiting(_) => {
                nanocode_platform::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    Err(format!("the request did not finish in {DRIVES_MAX} drives"))
}

async fn restarted(lost: Lost, wire: &Arc<Wire>) -> Result<TurnRecord, String> {
    let log = parts(&Disk::new()).await?;
    {
        let (inbox, mut pump) = open(&log, &Disk::new(), wire).await?;
        pumped(&mut pump, started(&inbox, lost)).await?;
    }
    let (inbox, mut pump) = open(&log, &Disk::new(), wire).await?;
    pumped(&mut pump, finished(&inbox)).await
}

fn checked(lost: Lost, record: &TurnRecord, lookups: u64) -> Vec<String> {
    let mut wrong = Vec::new();
    if lookups != 1 {
        wrong.push(format!(
            "the lookup ran {lookups} times across a restart that lost the request's durable state"
        ));
    }
    let report = record.report().unwrap_or_default();
    let error = report
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or_default();
    match lost {
        Lost::BeforeAdmission if record.state != TurnState::Completed => wrong.push(format!(
            "a request that crashed before the agent admitted it ended {:?}: {error}",
            record.state
        )),
        Lost::AfterDispatch if record.state != TurnState::Failed || !error.contains(MISSING) => {
            wrong.push(format!(
                "a request whose durable state went missing after its lookup ended {:?}: {error:?}",
                record.state
            ));
        }
        Lost::BeforeAdmission | Lost::AfterDispatch => {}
    }
    wrong
}

/// The gatelog store unifies the turn log and durable state in one gate history.
/// When gates are lost, both are lost together and the session starts fresh: there
/// is no state where the log says "running" but the state is gone, so this scenario
/// (which tests exactly that split) does not apply to gatelog.
pub(super) fn simulate_case_gatelog(_seed: u64, _lost: Lost) -> (Vec<String>, u64) {
    (Vec::new(), 0)
}

pub(super) fn simulate_case(seed: u64, lost: Lost) -> (Vec<String>, u64) {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let wire = Arc::new(Wire {
        paused: AtomicBool::new(lost == Lost::BeforeAdmission),
        calls: AtomicU64::new(0),
        lookups: AtomicU64::new(0),
    });
    let (ended, result) = epoch(
        seed,
        &clock,
        &format!("host_interrupt lost state {lost:?}"),
        restarted(lost, &wire),
    );
    let wrong = match (ended, result) {
        (Ended::Finished, Some(Ok(record))) => {
            checked(lost, &record, wire.lookups.load(Ordering::Acquire))
        }
        (Ended::Finished, Some(Err(error))) => vec![error],
        (ended, _) => vec![format!("ended {ended:?} without a result")],
    };
    (wrong, wire.calls.load(Ordering::Acquire))
}
