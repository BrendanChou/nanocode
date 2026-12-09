use super::*;
use nanocode_agent_core::events::{
    AgentEventData, AgentEventKind, EventPayload, ModelCallFailed, ModelCallStarted,
    ModelCallTiming, ModelEvent, ModelRetries, Retry, TransportEvent,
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
const SERVER_503: Fault = Fault {
    status: StatusCode::SERVICE_UNAVAILABLE,
    body: r#"{"error":{"message":"unavailable"}}"#,
    error: "Gemini API returned 503: unavailable",
};
const SERVICE_DISABLED: Fault = Fault {
    status: StatusCode::FORBIDDEN,
    body: r#"{"error":{"message":"service disabled","details":[{"reason":"SERVICE_DISABLED"}]}}"#,
    error: "Gemini API returned 403: service disabled",
};
const RATE_LIMIT_HINT: &str = "after nanocode's retries";
const SERVICE_DISABLED_HINT: &str = "generativelanguage.googleapis.com";
const RETRY_DELAYS_NS: [u64; 2] = [1_000_000_000, 2_000_000_000];
const RECOVER_EXPECT: [RetryExpect; 2] = [
    RetryExpect {
        class: "http_rate_limit",
        cause: "rate_limit",
        error: RATE_LIMIT.error,
        delay_ns: RETRY_DELAYS_NS[0],
    },
    RetryExpect {
        class: "http_server",
        cause: "server",
        error: SERVER_503.error,
        delay_ns: RETRY_DELAYS_NS[1],
    },
];

struct RetrySender {
    faults: Vec<Fault>,
    clock: Arc<Clock>,
    sends: Atom<Vec<u64>>,
}

impl RetrySender {
    fn new(faults: impl Into<Vec<Fault>>, clock: &Arc<Clock>) -> Arc<Self> {
        Arc::new(Self {
            faults: faults.into(),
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
            match self.faults.get(index).copied() {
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
struct RecoverTrace {
    retrying: Vec<ObservedRetry>,
    settled: Vec<SettledRetry>,
    completed_attempt: Option<u32>,
    timing: Option<ModelCallTiming>,
}

impl RecoverTrace {
    fn record(
        &mut self,
        event: nanocode_agent_core::events::AgentEvent,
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
        if let AgentEventData::Model(ModelEvent::CallCompleted(call)) = data {
            self.completed_attempt = Some(call.attempt);
        }
        Ok(())
    }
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
    trace: &RecoverTrace,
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
    let [_, next_1, next_2] = sends else {
        return Err(format!("expected 3 recovery sends, got {}", sends.len()));
    };
    let checks = RECOVER_EXPECT
        .into_iter()
        .zip(&trace.retrying)
        .zip([*next_1, *next_2]);
    for (index, ((expect, observed), next_send)) in checks.enumerate() {
        check_retry_event(index, observed, expect, next_send)?;
    }
    if trace.completed_attempt != Some(3) {
        return Err(format!(
            "antigravity_retry_attempt_lost: expected attempt 3, got {:?}",
            trace.completed_attempt
        ));
    }
    let settled = SettledRetry {
        cause: "server",
        retries: 2,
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

async fn run_recover(clock: &Arc<Clock>, media: &Media) -> Result<u64, String> {
    let sender = RetrySender::new([RATE_LIMIT, SERVER_503], clock);
    let (store, _facts) = media.open(Store::Kv).await?;
    let tools = Tools::builder()
        .without_defaults()
        .build()
        .map_err(|error| error.to_string())?;
    let runtime = runtime(
        Arc::clone(&sender) as Arc<dyn layer::Sender>,
        store,
        None,
        tools,
        false,
    )?;
    let (agent, mut events) = runtime
        .spawn()
        .session_id(SESSION)
        .build()
        .await
        .map_err(|error| format!("open: {error}"))?;
    let handle = agent
        .prompt(PromptRequest::new(PROMPT).request_id("antigravity-retry"))
        .await
        .map_err(|error| format!("admit: {error}"))?;
    let mut retries = ModelRetries::default();
    let mut trace = RecoverTrace::default();
    let mut result_fut = pin!(handle.result());
    let outcome = loop {
        let mut recv_fut = pin!(events.recv());
        match select(result_fut.as_mut(), recv_fut.as_mut()).await {
            Either::Left((done, _)) => break done,
            Either::Right((Some(event), _)) => trace.record(event, clock.now_ns(), &mut retries)?,
            Either::Right((None, _)) => break result_fut.await,
        }
    };
    while let Some(event) = events.try_recv() {
        trace.record(event, clock.now_ns(), &mut retries)?;
    }
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    let sends = sender.sends.read(Clone::clone);
    check_recover(&sends, outcome, &trace, &retries)?;
    Ok(3)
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
    for (fault, expected_hint) in [
        (RATE_LIMIT, RATE_LIMIT_HINT),
        (SERVICE_DISABLED, SERVICE_DISABLED_HINT),
    ] {
        let sender = RetrySender::new([fault, fault], clock);
        let client = Client::new(
            endpoint.clone(),
            Arc::clone(&sender) as Arc<dyn layer::Sender>,
        )
        .with_retry(policy);
        let body = ContentsBody::new(Arc::new(Vec::new()), None, "]}".to_owned());
        let mut retrying = Vec::new();
        let outcome = client
            .stream_contents_events(MODEL, body, &BodyFacts::default(), &mut |event| {
                if let StreamEvent::Retrying { error, .. } = event {
                    retrying.push(matches!(error, ClientError::Status { hint: None, .. }));
                }
            })
            .await;
        if sender.count() != 2 || retrying != [true] {
            return Err(format!(
                "antigravity_retry_hint_kept: {} sends={} retrying={retrying:?}",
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

fn failed_event(call_index: u32) -> AgentEventData {
    AgentEventData::Model(ModelEvent::CallFailed(ModelCallFailed {
        call_index,
        model: MODEL.to_owned(),
        duration_ns: 1,
        error: "Gemini API returned 400: bad request".to_owned(),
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
    let retry_1 = retrying_event(1, "http_rate_limit")?;
    let retry_2 = retrying_event(2, "http_server")?;
    if retries.observe(&retry_1)
        != Some(Retry::Attempt {
            cause: "rate_limit",
        })
        || retries.observe(&retry_2) != Some(Retry::Attempt { cause: "server" })
    {
        return Err("ModelRetries failed to record pending retry attempts".to_owned());
    }
    if retries.observe(&started_event(1)).is_some() {
        return Err("CallStarted(1) unexpectedly settled a retry".to_owned());
    }
    let failed_1 = failed_event(1);
    if let Some(settled) = retries.observe(&failed_1) {
        return Err(format!(
            "antigravity_model_retries_keeps_stale: CallFailed(1) settled {settled:?}"
        ));
    }
    if retries.exhausted().is_some() {
        return Err(format!(
            "antigravity_model_retries_keeps_stale: CallFailed(1) latched {:?}",
            retries.exhausted()
        ));
    }
    let failed_2 = failed_event(2);
    let expected = Some(Retry::Settled {
        model: MODEL,
        cause: "server",
        retries: 1,
        recovered: false,
    });
    let actual = retries.observe(&failed_2);
    if actual != expected || retries.exhausted() != Some("server") {
        return Err(format!(
            "CallStarted(1) disturbed sibling index 2: settled={actual:?} exhausted={:?}",
            retries.exhausted()
        ));
    }
    if retries.observe(&started_event(2)).is_some() || retries.exhausted() != Some("server") {
        return Err(format!(
            "CallStarted(2) cleared exhausted latch: {:?}",
            retries.exhausted()
        ));
    }
    Ok(())
}

async fn run(clock: Arc<Clock>, media: &Media) -> Result<u64, String> {
    let recover_calls = run_recover(&clock, media).await?;
    let client_calls = check_client_hints(&clock).await?;
    Ok(recover_calls + client_calls)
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
