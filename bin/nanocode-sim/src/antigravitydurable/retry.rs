use super::*;
use nanocode_agent_core::events::{
    AgentEvent, AgentEventData, AgentEventKind, EventPayload, ModelCallCompleted, ModelCallFailed,
    ModelCallStarted, ModelCallTiming, ModelEvent, ModelRetries, Retry, TransportEvent,
};
use nanocode_backend_antigravity_client::{
    BodyFacts, Client, ClientError, ContentsBody, Endpoint, RetryPolicy, StreamEvent,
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

const SEND_MS: u64 = 50;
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
const RETRY_DELAYS_NS: [u64; 3] = [1_000_000_000, 2_000_000_000, 4_000_000_000];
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

struct ScriptSender {
    script: Vec<Option<Fault>>,
    clock: Arc<Clock>,
    delay_ms: u64,
    sends: Atom<Vec<u64>>,
}

impl ScriptSender {
    fn new(script: impl Into<Vec<Option<Fault>>>, clock: &Arc<Clock>, delay_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            script: script.into(),
            clock: Arc::clone(clock),
            delay_ms,
            sends: Atom::new(Vec::new()),
        })
    }

    fn count(&self) -> usize {
        self.sends.read(Vec::len)
    }
}

impl layer::Sender for ScriptSender {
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
            if self.delay_ms > 0 {
                nanocode_platform::sleep(Duration::from_millis(self.delay_ms)).await;
            }
            match self.script.get(index).copied().flatten() {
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
    Retrying(Option<u32>),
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
            let value: Value = serde_json::from_str(event.payload.get())
                .map_err(|error| format!("decode retry payload: {error}"))?;
            let call_index = value["model_call_index"]
                .as_u64()
                .and_then(|value| u32::try_from(value).ok());
            self.steps.push(CallStep::Retrying(call_index));
        }
        match retries.observe(&data) {
            Some(Retry::Attempt { cause }) => self.retrying.push(ObservedRetry {
                payload: event.payload,
                cause,
                observed_ns: now_ns,
            }),
            Some(Retry::Settled {
                cause,
                retries,
                recovered,
                ..
            }) => self.settled.push(SettledRetry {
                cause,
                retries,
                recovered,
            }),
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
    sender: &Arc<ScriptSender>,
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
    next_send: u64,
) -> Result<(), String> {
    if observed.cause != expect.cause {
        return Err(format!(
            "retry {index}: expected cause {}, got {}",
            expect.cause, observed.cause
        ));
    }
    if observed.observed_ns >= next_send {
        return Err(format!(
            "retry {index}: arrived at {}ns, not before next send {next_send}ns",
            observed.observed_ns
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
    if trace.retrying.len() != RECOVER_EXPECT.len() {
        return Err(format!(
            "antigravity_retry_event_missing: expected {} retry events, got {}",
            RECOVER_EXPECT.len(),
            trace.retrying.len()
        ));
    }
    let [_, next_1, next_2, next_3] = sends else {
        return Err(format!("expected 4 recovery sends, got {}", sends.len()));
    };
    let checks = RECOVER_EXPECT
        .into_iter()
        .zip(&trace.retrying)
        .zip([*next_1, *next_2, *next_3]);
    for (index, ((expect, observed), next_send)) in checks.enumerate() {
        check_retry_event(index, observed, expect, next_send)?;
    }
    let expected_steps = [
        CallStep::Started(0),
        CallStep::Retrying(Some(0)),
        CallStep::Retrying(Some(0)),
        CallStep::Retrying(Some(0)),
        CallStep::Completed {
            index: 0,
            attempt: 4,
        },
    ];
    if trace.steps != expected_steps {
        return Err(format!(
            "expected recovery steps {expected_steps:?}, got {:?}",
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
    check_recover_timing(trace.timing.as_ref(), RETRY_DELAYS_NS.iter().sum())
}

async fn cancel_during_backoff(
    agent: &nanocode::Agent,
    events: &mut nanocode::AgentEvents,
    clock: &Clock,
    sender: &ScriptSender,
    retries: &mut ModelRetries,
) -> Result<u32, String> {
    let sends_before = sender.count();
    let handle = agent
        .prompt(PromptRequest::new(PROMPT).request_id("antigravity-retry-cancel"))
        .await
        .map_err(|error| format!("admit cancel: {error}"))?;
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
        [
            CallStep::Started(index),
            CallStep::Retrying(Some(retry_index)),
        ] if retry_index == index => Ok(*index),
        other => Err(format!("unexpected cancelled turn steps: {other:?}")),
    }
}

fn check_reused_failure(
    index: u32,
    outcome: nanocode_agent_core::Result<nanocode::TurnResult>,
    trace: &TurnTrace,
    retries: &ModelRetries,
) -> Result<(), String> {
    match outcome {
        Err(nanocode::NanocodeError::Response(error))
            if !error.retryable() && error.to_string() == BAD_REQUEST.error => {}
        other => return Err(format!("reused call ended unexpectedly: {other:?}")),
    }
    let expected_steps = [
        CallStep::Started(index),
        CallStep::Failed {
            index,
            error: BAD_REQUEST.error.to_owned(),
        },
    ];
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

async fn check_client_hints(clock: &Arc<Clock>) -> Result<u64, String> {
    let endpoint = Endpoint::from_env(|name| (name == "GEMINI_API_KEY").then(|| "sim".to_owned()))
        .ok_or("missing Gemini API endpoint")?;
    let policy = RetryPolicy {
        max_retries: 1,
        initial: Duration::ZERO,
        multiplier: 1,
        service_disabled: &[Duration::ZERO],
    };
    let cases = [
        (RATE_LIMIT, RATE_LIMIT_HINT),
        (SERVICE_DISABLED, SERVICE_DISABLED_HINT),
    ];
    for (fault, expected_hint) in cases {
        let sender = ScriptSender::new([Some(fault), Some(fault)], clock, 0);
        let client = Client::new(
            endpoint.clone(),
            Arc::clone(&sender) as Arc<dyn layer::Sender>,
        )
        .with_retry(policy);
        let body = ContentsBody::new(Arc::new(Vec::new()), None, "]}".to_owned());
        let mut retry_errors = Vec::new();
        let outcome = client
            .stream_contents_events(MODEL, body, &BodyFacts::default(), &mut |event| {
                if let StreamEvent::Retrying { error, .. } = event {
                    let has_hint = matches!(error, ClientError::Status { hint: Some(_), .. });
                    retry_errors.push((has_hint, error.to_string()));
                }
            })
            .await;
        if sender.count() != 2 || retry_errors != [(false, fault.error.to_owned())] {
            return Err(format!(
                "client retry hint check failed for {}: sends={} retries={retry_errors:?}",
                fault.status,
                sender.count()
            ));
        }
        match outcome {
            Err(ClientError::Status {
                hint: Some(hint), ..
            }) if hint.contains(expected_hint) => {}
            other => {
                return Err(format!(
                    "terminal {} error lost hint {expected_hint:?}: {other:?}",
                    fault.status
                ));
            }
        }
    }
    Ok(4)
}

fn started_event(call_index: u32) -> AgentEventData {
    AgentEventData::Model(ModelEvent::CallStarted(ModelCallStarted {
        call_index,
        model: MODEL.to_owned(),
        reasoning_mode: "standard".to_owned(),
        effort: "medium".to_owned(),
        previous_response_id: None,
        prompt_cache_key: None,
        cache_ttl: None,
    }))
}

fn completed_event(call_index: u32) -> AgentEventData {
    AgentEventData::Model(ModelEvent::CallCompleted(ModelCallCompleted {
        call_index,
        model: MODEL.to_owned(),
        attempt: 1,
        connection_generation: 0,
        status: "completed".to_owned(),
        duration_ns: 1,
        time_to_first_event_ns: 1,
        time_to_first_output_ns: Some(1),
        tool_calls: 0,
        usage: None,
    }))
}

fn failed_event(call_index: u32) -> AgentEventData {
    AgentEventData::Model(ModelEvent::CallFailed(ModelCallFailed {
        call_index,
        model: MODEL.to_owned(),
        duration_ns: 1,
        error: BAD_REQUEST.error.to_owned(),
    }))
}

fn retrying_event(call_index: u32, error_class: &str) -> Result<AgentEventData, String> {
    let payload = EventPayload::encode(&json!({
        "model_call_index": call_index,
        "error_class": error_class,
    }))
    .map_err(|error| format!("encode retry payload: {error}"))?;
    Ok(AgentEventData::Transport(TransportEvent::new(
        AgentEventKind::ModelAttemptRetrying,
        payload,
    )))
}

fn check_model_retries() -> Result<(), String> {
    let mut retries = ModelRetries::default();
    let r0 = retrying_event(0, "http_rate_limit")?;
    let r1 = retrying_event(1, "http_overloaded")?;
    let r2 = retrying_event(2, "http_server")?;
    if retries.observe(&started_event(0)).is_some()
        || retries.observe(&r0)
            != Some(Retry::Attempt {
                cause: "rate_limit",
            })
        || retries.observe(&failed_event(0))
            != Some(Retry::Settled {
                model: MODEL,
                cause: "rate_limit",
                retries: 1,
                recovered: false,
            })
        || retries.exhausted() != Some("rate_limit")
    {
        return Err(format!(
            "ModelRetries failed to latch exhaustion: exhausted={:?}",
            retries.exhausted()
        ));
    }
    if retries.observe(&r1)
        != Some(Retry::Attempt {
            cause: "overloaded",
        })
        || retries.observe(&r2) != Some(Retry::Attempt { cause: "server" })
    {
        return Err("ModelRetries failed to track concurrent pending call indices".to_owned());
    }
    if retries.observe(&started_event(1)).is_some() || retries.exhausted() != Some("rate_limit") {
        return Err(format!(
            "CallStarted(1) failed to preserve exhausted latch: {:?}",
            retries.exhausted()
        ));
    }
    if let Some(settled) = retries.observe(&completed_event(1)) {
        return Err(format!(
            "antigravity_model_retries_keeps_stale: CallCompleted(1) settled {settled:?}"
        ));
    }
    let expected = Some(Retry::Settled {
        model: MODEL,
        cause: "server",
        retries: 1,
        recovered: true,
    });
    let completed_2 = completed_event(2);
    let actual = retries.observe(&completed_2);
    if actual != expected {
        return Err(format!(
            "CallStarted(1) cleared sibling index 2: expected {expected:?}, got {actual:?}"
        ));
    }
    Ok(())
}

async fn run(clock: Arc<Clock>, media: &Media) -> Result<u64, String> {
    let script = [
        Some(RATE_LIMIT),
        Some(UNAVAILABLE),
        Some(OVERLOADED),
        None,
        Some(RATE_LIMIT),
        Some(BAD_REQUEST),
    ];
    let sender = ScriptSender::new(script, &clock, SEND_MS);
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
    let recover_sends = sender.sends.read(Clone::clone);
    check_recover(&recover_sends, outcome, &trace, &retries)?;
    let cancelled_index =
        cancel_during_backoff(&agent, &mut events, &clock, &sender, &mut retries).await?;
    if cancelled_index != 1 {
        return Err(format!(
            "expected cancelled call_index 1, got {cancelled_index}"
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
    if sender.count() != 6 {
        return Err(format!("expected 6 agent sends, got {}", sender.count()));
    }
    check_reused_failure(cancelled_index, outcome, &trace, &retries)?;
    let client_calls = check_client_hints(&clock).await?;
    Ok(6 + client_calls)
}

pub(super) fn simulate(seed: u64) -> (u64, Vec<String>) {
    let mut wrong = Vec::new();
    if let Err(error) = check_model_retries() {
        wrong.push(error);
    }
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    match epoch(
        seed,
        &clock,
        "antigravity retry",
        run(Arc::clone(&clock), &media),
    ) {
        (Ended::Finished, Some(Ok(calls))) => (calls, wrong),
        (Ended::Finished, Some(Err(error))) => {
            wrong.push(error);
            (0, wrong)
        }
        (ended, _) => {
            wrong.push(format!(
                "antigravity retry ended {ended:?} without a result"
            ));
            (0, wrong)
        }
    }
}
