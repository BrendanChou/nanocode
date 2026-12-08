use super::*;
use nanocode_agent_core::events::{
    AgentEvent, AgentEventData, AgentEventKind, EventPayload, ModelCallTiming, ModelEvent,
    ModelRetries, Retry,
};
use nanocode_http::layer::{self, Response};
use nanocode_http::types::{HeaderMap, StatusCode};
use nanocode_sync::future::{Either, select};
use std::pin::pin;

#[derive(Clone, Copy)]
struct Fault {
    status: StatusCode,
    body: &'static str,
    error: &'static str,
}

#[derive(Clone, Copy)]
struct RetryExpect {
    class: &'static str,
    cause: &'static str,
    error: &'static str,
    delay_ns: u64,
}

#[derive(Clone, Copy)]
struct ExhaustSpec {
    faults: &'static [Fault],
    class: &'static str,
    cause: &'static str,
    delays_ns: &'static [u64],
    retryable: bool,
    hint: &'static str,
}

#[derive(Clone, Copy)]
enum ReusedExpect {
    Success,
    BadRequest,
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    Recover,
    RateLimited,
    ServiceDisabled,
    CancelledSuccess,
    CancelledFailure,
}

const SEND_MS: u64 = 50;
const SEND_NS: u64 = SEND_MS * 1_000_000;
const RATE_LIMIT: Fault = Fault {
    status: StatusCode::TOO_MANY_REQUESTS,
    body: r#"{"error":{"message":"rate limit"}}"#,
    error: "Gemini API returned 429: rate limit",
};
const UNAVAILABLE: Fault = Fault {
    status: StatusCode::SERVICE_UNAVAILABLE,
    body: concat!(
        r#"{"error":{"message":"unavailable","status":"UNAVAILABLE","details":["#,
        r#"{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"OTHER"},"#,
        r#"{"@type":"type.googleapis.com/google.rpc.LocalizedMessage","#,
        r#""reason":"MODEL_CAPACITY_EXHAUSTED"}]}}"#,
    ),
    error: "Gemini API returned 503: unavailable",
};
const OVERLOADED: Fault = Fault {
    status: StatusCode::SERVICE_UNAVAILABLE,
    body: concat!(
        r#"{"error":{"message":"capacity exhausted","status":"UNAVAILABLE","details":["#,
        r#"{"@type":"type.googleapis.com/google.rpc.LocalizedMessage","#,
        r#""reason":"OTHER","message":"busy"},"#,
        r#"{"@type":"type.googleapis.com/google.rpc.ErrorInfo","#,
        r#""reason":"MODEL_CAPACITY_EXHAUSTED"}]}}"#,
    ),
    error: "Gemini API returned 503: capacity exhausted",
};
const SERVICE_DISABLED: Fault = Fault {
    status: StatusCode::FORBIDDEN,
    body: r#"{"error":{"message":"service disabled","details":[{"reason":"SERVICE_DISABLED"}]}}"#,
    error: "Gemini API returned 403: service disabled",
};
const BAD_REQUEST: Fault = Fault {
    status: StatusCode::BAD_REQUEST,
    body: r#"{"error":{"message":"bad request"}}"#,
    error: "Gemini API returned 400: bad request",
};
const RATE_LIMIT_HINT: &str = "after nanocode's retries";
const SERVICE_DISABLED_HINT: &str = "generativelanguage.googleapis.com";
const RETRY_DELAYS_NS: [u64; 4] = [1_000_000_000, 2_000_000_000, 4_000_000_000, 8_000_000_000];
const SERVICE_DISABLED_DELAYS_NS: [u64; 2] = [5_000_000_000, 15_000_000_000];
const RECOVER_EXPECT: [RetryExpect; 3] = [
    RetryExpect {
        class: "http_rate_limit",
        cause: "rate_limit",
        error: RATE_LIMIT.error,
        delay_ns: RETRY_DELAYS_NS[0],
    },
    RetryExpect {
        class: "http_server",
        cause: "server",
        error: UNAVAILABLE.error,
        delay_ns: RETRY_DELAYS_NS[1],
    },
    RetryExpect {
        class: "http_overloaded",
        cause: "overloaded",
        error: OVERLOADED.error,
        delay_ns: RETRY_DELAYS_NS[2],
    },
];

struct RetrySender {
    lead_ok: usize,
    faults: &'static [Fault],
    clock: Arc<Clock>,
    sends: Atom<Vec<u64>>,
}

impl RetrySender {
    fn new(faults: &'static [Fault], clock: &Arc<Clock>) -> Arc<Self> {
        Self::with_lead_ok(0, faults, clock)
    }

    fn with_lead_ok(lead_ok: usize, faults: &'static [Fault], clock: &Arc<Clock>) -> Arc<Self> {
        Arc::new(Self {
            lead_ok,
            faults,
            clock: Arc::clone(clock),
            sends: Atom::new(Vec::new()),
        })
    }

    fn count(&self) -> usize {
        self.sends.read(Vec::len)
    }
}

impl layer::Sender for RetrySender {
    fn send(
        &self,
        _request: layer::Request,
    ) -> layer::BoxFuture<'_, Result<Response, layer::Error>> {
        Box::pin(async move {
            let index = self.sends.update(|sends| {
                let index = sends.len();
                sends.push(self.clock.now_ns());
                index
            });
            nanocode_platform::sleep(Duration::from_millis(SEND_MS)).await;
            match index
                .checked_sub(self.lead_ok)
                .and_then(|offset| self.faults.get(offset).copied())
            {
                Some(fault) => Ok(Response::new(
                    fault.status,
                    HeaderMap::new(),
                    Box::pin(nanocode_sync::stream::once(async move {
                        Ok(fault.body.as_bytes().to_vec())
                    })),
                )),
                None => Ok(model_response(vec![json!({"text": DONE})], true)),
            }
        })
    }
}

#[derive(Debug, Eq, PartialEq)]
enum CallStep {
    Started(u32),
    Retrying,
    Completed { index: u32, attempt: u32 },
    Failed { index: u32, error: String },
}

struct ObservedRetry {
    payload: EventPayload,
    cause: &'static str,
    observed_ns: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SettledRetry {
    cause: &'static str,
    retries: u32,
    recovered: bool,
}

#[derive(Default)]
struct TurnTrace {
    steps: Vec<CallStep>,
    retrying: Vec<ObservedRetry>,
    settled: Vec<SettledRetry>,
    timing: Option<ModelCallTiming>,
}

impl TurnTrace {
    fn record(
        &mut self,
        event: AgentEvent,
        now_ns: u64,
        retries: &mut ModelRetries,
    ) -> Result<(), String> {
        if !matches!(
            event.kind,
            AgentEventKind::ModelCallStarted
                | AgentEventKind::ModelCallCompleted
                | AgentEventKind::ModelCallFailed
                | AgentEventKind::ModelAttemptRetrying
        ) {
            return Ok(());
        }
        let data = event
            .data()
            .map_err(|error| format!("decode {:?}: {error}", event.kind))?;
        if event.kind == AgentEventKind::ModelCallCompleted {
            self.timing = event
                .model_call_timing()
                .map_err(|error| format!("decode timing: {error}"))?;
        }
        if event.kind == AgentEventKind::ModelAttemptRetrying {
            self.steps.push(CallStep::Retrying);
        }
        match retries.observe(&data) {
            Some(Retry::Attempt { cause }) => self.retrying.push(ObservedRetry {
                payload: event.payload,
                cause,
                observed_ns: now_ns,
            }),
            Some(Retry::Settled {
                model,
                cause,
                retries,
                recovered,
            }) => {
                if model != MODEL {
                    return Err(format!("expected settled model {MODEL:?}, got {model:?}"));
                }
                self.settled.push(SettledRetry {
                    cause,
                    retries,
                    recovered,
                });
            }
            None => {}
        }
        match data {
            AgentEventData::Model(ModelEvent::CallStarted(call)) => {
                self.steps.push(CallStep::Started(call.call_index));
            }
            AgentEventData::Model(ModelEvent::CallCompleted(call)) => {
                self.steps.push(CallStep::Completed {
                    index: call.call_index,
                    attempt: call.attempt,
                });
            }
            AgentEventData::Model(ModelEvent::CallFailed(call)) => {
                self.steps.push(CallStep::Failed {
                    index: call.call_index,
                    error: call.error,
                });
            }
            _ => {}
        }
        Ok(())
    }
}

async fn open_agent(
    media: &Media,
    sender: &Arc<RetrySender>,
) -> Result<(nanocode::Agent, nanocode::AgentEvents), String> {
    let (store, _facts) = media.open(Store::Kv).await?;
    let tools = Tools::builder()
        .without_defaults()
        .build()
        .map_err(|error| error.to_string())?;
    let runtime = runtime(
        Arc::clone(sender) as Arc<dyn layer::Sender>,
        store,
        None,
        tools,
        false,
    )?;
    runtime
        .spawn()
        .session_id(SESSION)
        .build()
        .await
        .map_err(|error| format!("open: {error}"))
}

async fn run_turn(
    agent: &nanocode::Agent,
    events: &mut nanocode::AgentEvents,
    clock: &Clock,
    request_id: &str,
    retries: &mut ModelRetries,
) -> Result<(nanocode_agent_core::Result<nanocode::TurnResult>, TurnTrace), String> {
    let handle = agent
        .prompt(PromptRequest::new(PROMPT).request_id(request_id))
        .await
        .map_err(|error| format!("admit {request_id}: {error}"))?;
    let mut trace = TurnTrace::default();
    let mut result_fut = pin!(handle.result());
    let outcome = loop {
        let mut recv_fut = pin!(events.recv());
        match select(result_fut.as_mut(), recv_fut.as_mut()).await {
            Either::Left((done, _)) => break done,
            Either::Right((Some(event), _)) => trace.record(event, clock.now_ns(), retries)?,
            Either::Right((None, _)) => break result_fut.await,
        }
    };
    while let Some(event) = events.try_recv() {
        trace.record(event, clock.now_ns(), retries)?;
    }
    Ok((outcome, trace))
}

fn check_retry_event(
    index: usize,
    observed: &ObservedRetry,
    expect: RetryExpect,
    prev_send: u64,
    next_send: u64,
) -> Result<(), String> {
    if observed.cause != expect.cause {
        return Err(format!(
            "retry {index}: expected cause {}, got {}",
            expect.cause, observed.cause
        ));
    }
    if next_send < observed.observed_ns.saturating_add(expect.delay_ns) {
        return Err(format!(
            "retry {index}: next send at {next_send}ns did not wait {}ns after {}ns",
            expect.delay_ns, observed.observed_ns
        ));
    }
    let expected_interval = SEND_NS.saturating_add(expect.delay_ns);
    let actual_interval = next_send.saturating_sub(prev_send);
    if actual_interval != expected_interval {
        return Err(format!(
            "retry {index}: send interval {actual_interval}ns != expected {expected_interval}ns"
        ));
    }
    let value: Value = serde_json::from_str(observed.payload.get())
        .map_err(|error| format!("retry {index}: parse payload: {error}"))?;
    if value["error_class"].as_str() != Some(expect.class) {
        return Err(format!("retry {index}: wrong error_class {value}"));
    }
    if value["delay_ns"].as_u64() != Some(expect.delay_ns) {
        return Err(format!("retry {index}: wrong delay_ns {value}"));
    }
    if value["error"].as_str() != Some(expect.error) {
        return Err(format!(
            "retry {index}: expected error {:?}, got {:?}",
            expect.error, value["error"]
        ));
    }
    Ok(())
}

fn check_retry_events(
    expected: impl ExactSizeIterator<Item = RetryExpect>,
    retrying: &[ObservedRetry],
    sends: &[u64],
) -> Result<(), String> {
    let count = expected.len();
    if retrying.len() != count {
        return Err(format!(
            "antigravity_retry_event_missing: expected {count} retry events, got {}",
            retrying.len()
        ));
    }
    let [_, retry_sends @ ..] = sends else {
        return Err(format!("expected {} sends, got 0", count + 1));
    };
    if retry_sends.len() != count {
        return Err(format!("expected {} sends, got {}", count + 1, sends.len()));
    }
    for (index, ((expect, observed), pair)) in
        expected.zip(retrying).zip(sends.windows(2)).enumerate()
    {
        let [prev_send, next_send] = *pair else {
            return Err(format!("retry {index}: missing send pair"));
        };
        check_retry_event(index, observed, expect, prev_send, next_send)?;
    }
    Ok(())
}

fn check_recover_timing(
    timing: Option<&ModelCallTiming>,
    total_delay_ns: u64,
) -> Result<(), String> {
    let timing =
        timing.ok_or("antigravity_timing_dropped: missing timing on model.call.completed")?;
    let attempt_started = timing
        .attempt_started_ns
        .ok_or("missing attempt_started_ns")?;
    let send_ns = timing.send_ns.ok_or("missing send_ns")?;
    let headers_ns = timing
        .response_headers_ns
        .ok_or("missing response_headers_ns")?;
    let completed_ns = timing
        .response_completed_ns
        .ok_or("missing response_completed_ns")?;
    if attempt_started < total_delay_ns {
        return Err(format!(
            "attempt_started_ns too small after retries: {attempt_started}"
        ));
    }
    if send_ns == 0 || headers_ns < attempt_started + send_ns || completed_ns < headers_ns {
        return Err(format!(
            "inconsistent timing: attempt_started={attempt_started} send={send_ns} \
             headers={headers_ns} completed={completed_ns}"
        ));
    }
    Ok(())
}

fn check_recover(
    sends: &[u64],
    outcome: nanocode_agent_core::Result<nanocode::TurnResult>,
    trace: &TurnTrace,
    retries: &ModelRetries,
) -> Result<(), String> {
    let done = outcome.map_err(|error| format!("result: {error}"))?;
    if done.final_message != DONE {
        return Err(format!("expected {DONE:?}, got {:?}", done.final_message));
    }
    check_retry_events(RECOVER_EXPECT.into_iter(), &trace.retrying, sends)?;
    let expected_steps = [
        CallStep::Started(0),
        CallStep::Retrying,
        CallStep::Retrying,
        CallStep::Retrying,
        CallStep::Completed {
            index: 0,
            attempt: 4,
        },
    ];
    if trace.steps != expected_steps {
        return Err(format!(
            "expected steps {expected_steps:?}, got {:?}",
            trace.steps
        ));
    }
    let settled = SettledRetry {
        cause: "overloaded",
        retries: 3,
        recovered: true,
    };
    if trace.settled != [settled] || retries.exhausted().is_some() {
        return Err(format!(
            "unexpected recovery settlement={:?} exhausted={:?}",
            trace.settled,
            retries.exhausted()
        ));
    }
    check_recover_timing(
        trace.timing.as_ref(),
        RETRY_DELAYS_NS[0] + RETRY_DELAYS_NS[1] + RETRY_DELAYS_NS[2],
    )
}

async fn recover(clock: Arc<Clock>, media: &Media) -> Result<u64, String> {
    let faults: &'static [Fault] = &[RATE_LIMIT, UNAVAILABLE, OVERLOADED];
    let sender = RetrySender::new(faults, &clock);
    let (agent, mut events) = open_agent(media, &sender).await?;
    let mut retries = ModelRetries::default();
    let (outcome, trace) = run_turn(
        &agent,
        &mut events,
        &clock,
        "antigravity-retry",
        &mut retries,
    )
    .await?;
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    let sends = sender.sends.read(Clone::clone);
    check_recover(&sends, outcome, &trace, &retries)?;
    Ok(4)
}

fn check_exhausted(
    spec: ExhaustSpec,
    sends: &[u64],
    outcome: nanocode_agent_core::Result<nanocode::TurnResult>,
    trace: &TurnTrace,
    retries: &ModelRetries,
) -> Result<(), String> {
    let [fault, ..] = spec.faults else {
        return Err("empty exhaustion fault list".to_owned());
    };
    let error = match outcome {
        Err(nanocode::NanocodeError::Response(error)) if error.retryable() == spec.retryable => {
            error.to_string()
        }
        other => return Err(format!("unexpected exhausted outcome: {other:?}")),
    };
    if !error.contains(fault.error) || !error.contains(spec.hint) {
        return Err(format!(
            "exhausted error lost diagnostic or hint: {error:?}"
        ));
    }
    if sends.len() != spec.faults.len() {
        return Err(format!(
            "expected {} sends, got {}",
            spec.faults.len(),
            sends.len()
        ));
    }
    let expected = spec.delays_ns.iter().map(|&delay_ns| RetryExpect {
        class: spec.class,
        cause: spec.cause,
        error: fault.error,
        delay_ns,
    });
    check_retry_events(expected, &trace.retrying, sends)?;
    let expected_retries = u32::try_from(spec.delays_ns.len())
        .map_err(|error| format!("retry count overflow: {error}"))?;
    let settled = SettledRetry {
        cause: spec.cause,
        retries: expected_retries,
        recovered: false,
    };
    if trace.settled != [settled] || retries.exhausted() != Some(spec.cause) {
        return Err(format!(
            "unexpected exhaustion state: settled={:?} exhausted={:?}",
            trace.settled,
            retries.exhausted()
        ));
    }
    match trace.steps.as_slice() {
        [
            CallStep::Started(0),
            middle @ ..,
            CallStep::Failed {
                index: 0,
                error: failed,
            },
        ] if middle.len() == spec.delays_ns.len()
            && middle.iter().all(|step| *step == CallStep::Retrying)
            && failed == &error =>
        {
            Ok(())
        }
        other => Err(format!("unexpected exhausted steps: {other:?}")),
    }
}

async fn exhaust(clock: Arc<Clock>, media: &Media, spec: ExhaustSpec) -> Result<u64, String> {
    let sender = RetrySender::new(spec.faults, &clock);
    let (agent, mut events) = open_agent(media, &sender).await?;
    let mut retries = ModelRetries::default();
    let (outcome, trace) = run_turn(
        &agent,
        &mut events,
        &clock,
        "antigravity-retry-exhausted",
        &mut retries,
    )
    .await?;
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    let sends = sender.sends.read(Clone::clone);
    check_exhausted(spec, &sends, outcome, &trace, &retries)?;
    u64::try_from(spec.faults.len()).map_err(|error| format!("send count overflow: {error}"))
}

async fn warmup_call(
    agent: &nanocode::Agent,
    events: &mut nanocode::AgentEvents,
    clock: &Clock,
    retries: &mut ModelRetries,
) -> Result<(), String> {
    let (outcome, trace) =
        run_turn(agent, events, clock, "antigravity-retry-warmup", retries).await?;
    let done = outcome.map_err(|error| format!("warmup result: {error}"))?;
    if done.final_message != DONE {
        return Err(format!(
            "warmup expected {DONE:?}, got {:?}",
            done.final_message
        ));
    }
    let expected = [
        CallStep::Started(0),
        CallStep::Completed {
            index: 0,
            attempt: 1,
        },
    ];
    if trace.steps != expected || !trace.retrying.is_empty() || !trace.settled.is_empty() {
        return Err(format!("unexpected warmup trace: steps={:?}", trace.steps));
    }
    Ok(())
}

async fn cancel_during_backoff(
    agent: &nanocode::Agent,
    events: &mut nanocode::AgentEvents,
    clock: &Clock,
    sender: &RetrySender,
    retries: &mut ModelRetries,
) -> Result<u32, String> {
    let sends_before = sender.count();
    let handle = agent
        .prompt(PromptRequest::new(PROMPT).request_id("antigravity-retry-cancel"))
        .await
        .map_err(|error| format!("admit: {error}"))?;
    let control = handle.control();
    let mut result_fut = pin!(handle.result());
    let mut trace = TurnTrace::default();
    loop {
        let mut recv_fut = pin!(events.recv());
        let event = match select(result_fut.as_mut(), recv_fut.as_mut()).await {
            Either::Left((done, _)) => return Err(format!("turn ended before backoff: {done:?}")),
            Either::Right((Some(event), _)) => event,
            Either::Right((None, _)) => return Err("event stream closed before backoff".to_owned()),
        };
        trace.record(event, clock.now_ns(), retries)?;
        if !trace.settled.is_empty() {
            return Err(format!("retry settled before cancel: {:?}", trace.settled));
        }
        if trace.retrying.len() == 1 {
            break;
        }
    }
    control
        .cancel()
        .await
        .map_err(|error| format!("cancel: {error}"))?;
    match result_fut.await {
        Err(nanocode::NanocodeError::TurnCancelled) => {}
        other => return Err(format!("cancelled retry turn ended with {other:?}")),
    }
    while let Some(event) = events.try_recv() {
        trace.record(event, clock.now_ns(), retries)?;
    }
    if trace.retrying.len() != 1 || !trace.settled.is_empty() {
        return Err(format!(
            "cancelled retry saw unexpected events: retrying={} settled={:?}",
            trace.retrying.len(),
            trace.settled
        ));
    }
    if sender.count() != sends_before + 1 {
        return Err(format!(
            "cancel did not land in backoff: sends={}",
            sender.count()
        ));
    }
    match trace.steps.as_slice() {
        [CallStep::Started(index), CallStep::Retrying] => Ok(*index),
        other => Err(format!("unexpected cancelled turn steps: {other:?}")),
    }
}

fn check_reused(
    expect: ReusedExpect,
    first_index: u32,
    outcome: nanocode_agent_core::Result<nanocode::TurnResult>,
    trace: &TurnTrace,
    retries: &ModelRetries,
) -> Result<(), String> {
    let expected_terminal = match (expect, outcome) {
        (ReusedExpect::Success, Ok(done)) if done.final_message == DONE => CallStep::Completed {
            index: first_index,
            attempt: 1,
        },
        (ReusedExpect::BadRequest, Err(nanocode::NanocodeError::Response(error)))
            if !error.retryable() && error.to_string() == BAD_REQUEST.error =>
        {
            CallStep::Failed {
                index: first_index,
                error: BAD_REQUEST.error.to_owned(),
            }
        }
        (_, other) => return Err(format!("reused call ended unexpectedly: {other:?}")),
    };
    let expected_steps = [CallStep::Started(first_index), expected_terminal];
    if trace.steps != expected_steps {
        return Err(format!(
            "expected reused steps {expected_steps:?}, got {:?}",
            trace.steps
        ));
    }
    if !trace.retrying.is_empty() || !trace.settled.is_empty() || retries.exhausted().is_some() {
        return Err(format!(
            "antigravity_model_retries_keeps_stale: reused call inherited stale retry state \
             retrying={} settled={:?} exhausted={:?}",
            trace.retrying.len(),
            trace.settled,
            retries.exhausted()
        ));
    }
    Ok(())
}

async fn cancelled_then_reused(
    clock: Arc<Clock>,
    media: &Media,
    expect: ReusedExpect,
) -> Result<u64, String> {
    let (expected_index, faults): (u32, &'static [Fault]) = match expect {
        ReusedExpect::Success => (0, &[RATE_LIMIT]),
        ReusedExpect::BadRequest => (1, &[RATE_LIMIT, BAD_REQUEST]),
    };
    let lead_ok = usize::try_from(expected_index).map_err(|error| error.to_string())?;
    let sender = RetrySender::with_lead_ok(lead_ok, faults, &clock);
    let (agent, mut events) = open_agent(media, &sender).await?;
    let mut retries = ModelRetries::default();
    if lead_ok > 0 {
        warmup_call(&agent, &mut events, &clock, &mut retries).await?;
    }
    let first_index =
        cancel_during_backoff(&agent, &mut events, &clock, &sender, &mut retries).await?;
    if first_index != expected_index {
        return Err(format!(
            "expected cancelled call_index {expected_index}, got {first_index}"
        ));
    }
    let (outcome, trace) = run_turn(
        &agent,
        &mut events,
        &clock,
        "antigravity-retry-reused",
        &mut retries,
    )
    .await?;
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    let expected_sends = lead_ok + 2;
    if sender.count() != expected_sends {
        return Err(format!(
            "expected {expected_sends} total sends, got {}",
            sender.count()
        ));
    }
    check_reused(expect, first_index, outcome, &trace, &retries)?;
    u64::try_from(expected_sends).map_err(|error| format!("send count overflow: {error}"))
}

async fn run(shape: Shape, clock: Arc<Clock>, media: &Media) -> Result<u64, String> {
    match shape {
        Shape::Recover => recover(clock, media).await,
        Shape::RateLimited => {
            exhaust(
                clock,
                media,
                ExhaustSpec {
                    faults: &[RATE_LIMIT; 5],
                    class: "http_rate_limit",
                    cause: "rate_limit",
                    delays_ns: &RETRY_DELAYS_NS,
                    retryable: true,
                    hint: RATE_LIMIT_HINT,
                },
            )
            .await
        }
        Shape::ServiceDisabled => {
            exhaust(
                clock,
                media,
                ExhaustSpec {
                    faults: &[SERVICE_DISABLED; 3],
                    class: "http",
                    cause: "other",
                    delays_ns: &SERVICE_DISABLED_DELAYS_NS,
                    retryable: false,
                    hint: SERVICE_DISABLED_HINT,
                },
            )
            .await
        }
        Shape::CancelledSuccess => cancelled_then_reused(clock, media, ReusedExpect::Success).await,
        Shape::CancelledFailure => {
            cancelled_then_reused(clock, media, ReusedExpect::BadRequest).await
        }
    }
}

pub(super) fn simulate(seed: u64) -> (u64, Vec<String>) {
    let mut calls = 0;
    let mut wrong = Vec::new();
    for shape in [
        Shape::Recover,
        Shape::RateLimited,
        Shape::ServiceDisabled,
        Shape::CancelledSuccess,
        Shape::CancelledFailure,
    ] {
        let clock = Clock::new();
        crate::host::enter(seed, &clock);
        let media = media(seed, &clock);
        let label = format!("antigravity retry {shape:?}");
        match epoch(seed, &clock, &label, run(shape, Arc::clone(&clock), &media)) {
            (Ended::Finished, Some(Ok(count))) => calls += count,
            (Ended::Finished, Some(Err(error))) => wrong.push(format!("{shape:?}: {error}")),
            (ended, _) => wrong.push(format!("{shape:?}: ended {ended:?} without a result")),
        }
    }
    (calls, wrong)
}
