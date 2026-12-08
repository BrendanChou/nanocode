use super::*;
use nanocode_agent_core::events::{
    AgentEvent, AgentEventData, AgentEventKind, ModelEvent, ModelRetries, Retry,
};
use nanocode_http::layer::{self, Response};
use nanocode_http::types::{HeaderMap, StatusCode};
use nanocode_sync::future::{Either, select};
use std::pin::pin;

#[derive(Clone, Copy)]
struct Fault {
    status: StatusCode,
    body: &'static str,
    class: &'static str,
    cause: &'static str,
    error: &'static str,
    delay_ns: u64,
    send_ms: u64,
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    Recover,
    Exhausted,
    ServiceDisabled,
    CancelledSuccess,
    CancelledFailure,
}

const RATE_LIMIT: Fault = Fault {
    status: StatusCode::TOO_MANY_REQUESTS,
    body: r#"{"error":{"message":"rate limit"}}"#,
    class: "http_rate_limit",
    cause: "rate_limit",
    error: "Gemini API returned 429: rate limit",
    delay_ns: 1_000_000_000,
    send_ms: 40,
};
const SERVER_503: Fault = Fault {
    status: StatusCode::SERVICE_UNAVAILABLE,
    body: r#"{"error":{"message":"unavailable"}}"#,
    class: "http_overloaded",
    cause: "overloaded",
    error: "Gemini API returned 503: unavailable",
    delay_ns: 2_000_000_000,
    send_ms: 60,
};
const SERVICE_DISABLED: Fault = Fault {
    status: StatusCode::FORBIDDEN,
    body: r#"{"error":{"message":"service disabled","details":[{"reason":"SERVICE_DISABLED"}]}}"#,
    class: "http",
    cause: "other",
    error: "Gemini API returned 403: service disabled",
    delay_ns: 5_000_000_000,
    send_ms: 30,
};
const BAD_REQUEST: Fault = Fault {
    status: StatusCode::BAD_REQUEST,
    body: r#"{"error":{"message":"bad request"}}"#,
    class: "http",
    cause: "other",
    error: "Gemini API returned 400: bad request",
    delay_ns: 0,
    send_ms: 20,
};
const RATE_LIMIT_HINT: &str = "after nanocode's retries";
const SERVICE_DISABLED_HINT: &str = "generativelanguage.googleapis.com";

struct RetrySender {
    faults: &'static [Fault],
    clock: Arc<Clock>,
    sends: Atom<Vec<u64>>,
}

impl RetrySender {
    fn new(faults: &'static [Fault], clock: &Arc<Clock>) -> Arc<Self> {
        Arc::new(Self {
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
            let delay_ms = self.faults.get(index).map_or(50, |fault| fault.send_ms);
            nanocode_platform::sleep(Duration::from_millis(delay_ms)).await;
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

async fn open_agent(
    media: &Media,
    sender: Arc<RetrySender>,
) -> Result<(nanocode::Agent, nanocode::AgentEvents), String> {
    let (store, _facts) = media.open(Store::Kv).await?;
    let tools = Tools::builder()
        .without_defaults()
        .build()
        .map_err(|error| error.to_string())?;
    let runtime = runtime(sender as Arc<dyn layer::Sender>, store, None, tools, false)?;
    runtime
        .spawn()
        .session_id(SESSION)
        .build()
        .await
        .map_err(|error| format!("open: {error}"))
}

fn decode_model_event(event: &AgentEvent) -> Result<Option<AgentEventData>, String> {
    if !matches!(
        event.kind,
        AgentEventKind::ModelCallStarted
            | AgentEventKind::ModelCallCompleted
            | AgentEventKind::ModelCallFailed
            | AgentEventKind::ModelAttemptRetrying
    ) {
        return Ok(None);
    }
    event
        .data()
        .map(Some)
        .map_err(|error| format!("decode {:?}: {error}", event.kind))
}

async fn pump_turn(
    handle: nanocode_agent_core::Turn,
    events: &mut nanocode::AgentEvents,
    observe: &mut impl FnMut(AgentEvent) -> Result<(), String>,
) -> Result<nanocode_agent_core::Result<nanocode::TurnResult>, String> {
    let mut result_fut = pin!(handle.result());
    let outcome = loop {
        let mut recv_fut = pin!(events.recv());
        match select(result_fut.as_mut(), recv_fut.as_mut()).await {
            Either::Left((done, _)) => break done,
            Either::Right((Some(event), _)) => observe(event)?,
            Either::Right((None, _)) => break result_fut.await,
        }
    };
    while let Some(event) = events.try_recv() {
        observe(event)?;
    }
    Ok(outcome)
}

fn check_retry_error(index: usize, value: &Value, expected: &str) -> Result<(), String> {
    let error = value["error"]
        .as_str()
        .ok_or_else(|| format!("retry {index}: missing error string in {value}"))?;
    if error.contains("\nhint:") || error.contains(RATE_LIMIT_HINT) {
        return Err(format!(
            "antigravity_retry_hint_kept: retry {index} kept a terminal hint: {error:?}"
        ));
    }
    if error != expected {
        return Err(format!(
            "retry {index}: expected error {expected:?}, got {error:?}"
        ));
    }
    Ok(())
}

fn check_recover_events(
    faults: &[Fault],
    sends: &[u64],
    retrying: &[(String, &'static str, u64)],
) -> Result<(), String> {
    if retrying.len() != faults.len() {
        return Err(format!(
            "antigravity_retry_event_missing: expected {} retry events, got {}",
            faults.len(),
            retrying.len()
        ));
    }
    for (index, fault) in faults.iter().enumerate() {
        let (payload, cause, observed_ns) = &retrying[index];
        if *cause != fault.cause {
            return Err(format!(
                "antigravity_overload_as_server: retry {index} expected cause {}, got {cause}",
                fault.cause
            ));
        }
        let next_send = sends
            .get(index + 1)
            .copied()
            .ok_or_else(|| format!("retry {index}: missing next send timestamp"))?;
        if *observed_ns >= next_send {
            return Err(format!(
                "retry {index}: arrived at {observed_ns}ns, not before next send {next_send}ns"
            ));
        }
        let value: Value = serde_json::from_str(payload).map_err(|error| error.to_string())?;
        if value["error_class"].as_str() != Some(fault.class) {
            return Err(format!(
                "antigravity_overload_as_server: retry {index} wrong error_class {value}"
            ));
        }
        if value["delay_ns"].as_u64() != Some(fault.delay_ns) {
            return Err(format!("retry {index}: wrong delay_ns {value}"));
        }
        check_retry_error(index, &value, fault.error)?;
    }
    Ok(())
}

fn check_recover_timing(
    timing: Option<nanocode_agent_core::events::ModelCallTiming>,
) -> Result<(), String> {
    let Some(timing) = timing else {
        return Err(
            "antigravity_timing_dropped: missing timing on model.call.completed".to_owned(),
        );
    };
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
    if attempt_started < RATE_LIMIT.delay_ns + SERVER_503.delay_ns {
        return Err(format!(
            "attempt_started_ns too small after retries: {attempt_started}"
        ));
    }
    if send_ns == 0 || headers_ns < attempt_started + send_ns || completed_ns < headers_ns {
        return Err(format!(
            concat!(
                "inconsistent timing: start={} send={} ",
                "headers={} completed={}",
            ),
            attempt_started, send_ns, headers_ns, completed_ns,
        ));
    }
    Ok(())
}

async fn recover(clock: Arc<Clock>, media: &Media) -> Result<u64, String> {
    let faults: &'static [Fault] = &[RATE_LIMIT, SERVER_503];
    let sender = RetrySender::new(faults, &clock);
    let (agent, mut events) = open_agent(media, Arc::clone(&sender)).await?;
    let handle = agent
        .prompt(PromptRequest::new(PROMPT).request_id("antigravity-retry"))
        .await
        .map_err(|error| format!("admit: {error}"))?;
    let mut retries = ModelRetries::default();
    let mut retrying = Vec::new();
    let mut completed_attempt = None;
    let mut completed_timing = None;
    let mut settled = None;
    let done = pump_turn(handle, &mut events, &mut |event| {
        let Some(data) = decode_model_event(&event)? else {
            return Ok(());
        };
        if let Some(observed) = retries.observe(&data) {
            match observed {
                Retry::Attempt { cause } => {
                    retrying.push((event.payload.get().to_owned(), cause, clock.now_ns()));
                }
                Retry::Settled {
                    cause,
                    retries,
                    recovered,
                    ..
                } => {
                    settled = Some((cause, retries, recovered));
                }
            }
        }
        if let AgentEventData::Model(ModelEvent::CallCompleted(call)) = &data {
            completed_attempt = Some(call.attempt);
            completed_timing = event
                .model_call_timing()
                .map_err(|error| format!("decode timing: {error}"))?;
        }
        Ok(())
    })
    .await?
    .map_err(|error| format!("result: {error}"))?;
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    if done.final_message != DONE {
        return Err(format!("expected {DONE:?}, got {:?}", done.final_message));
    }
    let sends = sender.sends.read(Clone::clone);
    check_recover_events(faults, &sends, &retrying)?;
    let expected_attempt = u32::try_from(faults.len() + 1).unwrap_or(u32::MAX);
    if completed_attempt != Some(expected_attempt) {
        return Err(format!(
            concat!(
                "antigravity_retry_attempt_lost: expected attempt {}, ",
                "got {:?}",
            ),
            expected_attempt, completed_attempt,
        ));
    }
    if settled != Some((SERVER_503.cause, 2, true)) {
        return Err(format!("unexpected retry settlement: {settled:?}"));
    }
    check_recover_timing(completed_timing)?;
    Ok(u64::try_from(sends.len()).unwrap_or(0))
}

fn check_exhausted(
    faults: &[Fault],
    sends: usize,
    expected_hint: &str,
    outcome: nanocode_agent_core::Result<nanocode::TurnResult>,
    payloads: &[String],
    settled: &[(&'static str, u32, bool)],
    retries: &ModelRetries,
) -> Result<(), String> {
    let fault = faults[0];
    let expected_retries = faults.len() - 1;
    let error = match outcome {
        Err(error) => error.to_string(),
        Ok(done) => {
            return Err(format!(
                "exhausted turn succeeded with {:?}",
                done.final_message
            ));
        }
    };
    if !error.contains(fault.error) || !error.contains(expected_hint) {
        return Err(format!(
            "exhausted error lost diagnostic or terminal hint: {error:?}"
        ));
    }
    if sends != faults.len() {
        return Err(format!("expected {} sends, got {sends}", faults.len()));
    }
    if payloads.len() != expected_retries {
        return Err(format!(
            "expected {expected_retries} retry events, got {}",
            payloads.len()
        ));
    }
    for (index, payload) in payloads.iter().enumerate() {
        let value: Value = serde_json::from_str(payload).map_err(|error| error.to_string())?;
        check_retry_error(index, &value, fault.error)?;
    }
    let expected_count = u32::try_from(expected_retries).unwrap_or(u32::MAX);
    if settled != [(fault.cause, expected_count, false)] || retries.exhausted() != Some(fault.cause)
    {
        return Err(format!(
            "unexpected exhaustion state: settled={settled:?} exhausted={:?}",
            retries.exhausted()
        ));
    }
    Ok(())
}

async fn exhausted_case(
    clock: Arc<Clock>,
    media: &Media,
    faults: &'static [Fault],
    expected_hint: &str,
) -> Result<u64, String> {
    let sender = RetrySender::new(faults, &clock);
    let (agent, mut events) = open_agent(media, Arc::clone(&sender)).await?;
    let handle = agent
        .prompt(PromptRequest::new(PROMPT).request_id("antigravity-retry-exhausted"))
        .await
        .map_err(|error| format!("admit: {error}"))?;
    let mut retries = ModelRetries::default();
    let mut payloads = Vec::new();
    let mut settled = Vec::new();
    let outcome = pump_turn(handle, &mut events, &mut |event| {
        let Some(data) = decode_model_event(&event)? else {
            return Ok(());
        };
        if let Some(observed) = retries.observe(&data) {
            match observed {
                Retry::Attempt { .. } => payloads.push(event.payload.get().to_owned()),
                Retry::Settled {
                    cause,
                    retries,
                    recovered,
                    ..
                } => {
                    settled.push((cause, retries, recovered));
                }
            }
        }
        Ok(())
    })
    .await?;
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    check_exhausted(
        faults,
        sender.count(),
        expected_hint,
        outcome,
        &payloads,
        &settled,
        &retries,
    )?;
    Ok(u64::try_from(sender.count()).unwrap_or(0))
}

async fn cancel_during_backoff(
    agent: &nanocode::Agent,
    events: &mut nanocode::AgentEvents,
    sender: &RetrySender,
    retries: &mut ModelRetries,
) -> Result<u32, String> {
    let handle = agent
        .prompt(PromptRequest::new(PROMPT).request_id("antigravity-retry-cancel"))
        .await
        .map_err(|error| format!("admit: {error}"))?;
    let control = handle.control();
    let mut result_fut = pin!(handle.result());
    let mut first_index = None;
    let mut saw_retry = false;
    while !saw_retry {
        let mut recv_fut = pin!(events.recv());
        let event = match select(result_fut.as_mut(), recv_fut.as_mut()).await {
            Either::Left((done, _)) => return Err(format!("turn ended before backoff: {done:?}")),
            Either::Right((Some(event), _)) => event,
            Either::Right((None, _)) => return Err("event stream closed before backoff".to_owned()),
        };
        let Some(data) = decode_model_event(&event)? else {
            continue;
        };
        if let AgentEventData::Model(ModelEvent::CallStarted(call)) = &data {
            first_index = Some(call.call_index);
        }
        match retries.observe(&data) {
            Some(Retry::Attempt {
                cause: "rate_limit",
            }) => saw_retry = true,
            Some(other) => return Err(format!("unexpected retry before cancel: {other:?}")),
            None => {}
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
        let Some(data) = decode_model_event(&event)? else {
            continue;
        };
        if let Some(Retry::Settled { .. }) = retries.observe(&data) {
            return Err("cancelled retry unexpectedly settled".to_owned());
        }
    }
    if retries.exhausted().is_some() {
        return Err(format!(
            "cancelled retry latched exhausted={:?}",
            retries.exhausted()
        ));
    }
    if sender.count() != 1 {
        return Err(format!(
            "cancel did not land in backoff: sends={}",
            sender.count()
        ));
    }
    first_index.ok_or_else(|| "cancelled turn emitted no ModelCallStarted".to_owned())
}

struct ReusedTrace {
    started: Vec<u32>,
    completed: Vec<(u32, u32)>,
    failed: Vec<(u32, String)>,
    attempts: usize,
    settled: Vec<(&'static str, u32, bool)>,
}

fn check_reused_trace(
    first_index: u32,
    expect_success: bool,
    outcome: nanocode_agent_core::Result<nanocode::TurnResult>,
    trace: &ReusedTrace,
    retries: &ModelRetries,
) -> Result<(), String> {
    match (expect_success, outcome) {
        (true, Ok(done)) if done.final_message == DONE => {}
        (false, Err(nanocode::NanocodeError::Response(error)))
            if !error.retryable()
                && error.to_string().contains(BAD_REQUEST.error)
                && !error.to_string().contains("\nhint:") => {}
        (_, other) => {
            return Err(format!(
                "reused call (success={expect_success}) ended with {other:?}"
            ));
        }
    }
    if trace.started != vec![first_index] {
        return Err(format!(
            "expected reused call_index [{first_index}], got {:?}",
            trace.started
        ));
    }
    if expect_success && (trace.completed != vec![(first_index, 1)] || !trace.failed.is_empty()) {
        return Err(format!(
            "expected attempt-1 completion on {first_index}, got completed={:?} failed={:?}",
            trace.completed, trace.failed
        ));
    }
    if !expect_success {
        let ok = trace.completed.is_empty()
            && trace.failed.len() == 1
            && trace.failed[0].0 == first_index
            && trace.failed[0].1 == BAD_REQUEST.error;
        if !ok {
            return Err(format!(
                "expected 400 failure on {first_index}, got completed={:?} failed={:?}",
                trace.completed, trace.failed
            ));
        }
    }
    if trace.attempts != 0 || !trace.settled.is_empty() || retries.exhausted().is_some() {
        return Err(format!(
            concat!(
                "antigravity_model_retries_keeps_stale: reused call inherited stale retry state ",
                "attempts={} settled={:?} exhausted={:?}",
            ),
            trace.attempts,
            trace.settled,
            retries.exhausted()
        ));
    }
    Ok(())
}

async fn cancelled_then_reused(
    clock: Arc<Clock>,
    media: &Media,
    expect_success: bool,
) -> Result<u64, String> {
    let faults: &'static [Fault] = match expect_success {
        true => &[RATE_LIMIT],
        false => &[RATE_LIMIT, BAD_REQUEST],
    };
    let sender = RetrySender::new(faults, &clock);
    let (agent, mut events) = open_agent(media, Arc::clone(&sender)).await?;
    let mut retries = ModelRetries::default();
    let first_index = cancel_during_backoff(&agent, &mut events, &sender, &mut retries).await?;
    let handle = agent
        .prompt(PromptRequest::new(PROMPT).request_id("antigravity-retry-reused"))
        .await
        .map_err(|error| format!("admit reused: {error}"))?;
    let mut trace = ReusedTrace {
        started: Vec::new(),
        completed: Vec::new(),
        failed: Vec::new(),
        attempts: 0,
        settled: Vec::new(),
    };
    let outcome = pump_turn(handle, &mut events, &mut |event| {
        let Some(data) = decode_model_event(&event)? else {
            return Ok(());
        };
        if let Some(observed) = retries.observe(&data) {
            match observed {
                Retry::Attempt { .. } => trace.attempts += 1,
                Retry::Settled {
                    cause,
                    retries,
                    recovered,
                    ..
                } => {
                    trace.settled.push((cause, retries, recovered));
                }
            }
        }
        match &data {
            AgentEventData::Model(ModelEvent::CallStarted(call)) => {
                trace.started.push(call.call_index);
            }
            AgentEventData::Model(ModelEvent::CallCompleted(call)) => {
                trace.completed.push((call.call_index, call.attempt));
            }
            AgentEventData::Model(ModelEvent::CallFailed(call)) => {
                trace.failed.push((call.call_index, call.error.clone()));
            }
            _ => {}
        }
        Ok(())
    })
    .await?;
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    if sender.count() != 2 {
        return Err(format!(
            "expected 2 total sends across cancel + reuse, got {}",
            sender.count()
        ));
    }
    check_reused_trace(first_index, expect_success, outcome, &trace, &retries)?;
    Ok(u64::try_from(sender.count()).unwrap_or(0))
}

async fn run(shape: Shape, clock: Arc<Clock>, media: &Media) -> Result<u64, String> {
    match shape {
        Shape::Recover => recover(clock, media).await,
        Shape::Exhausted => exhausted_case(clock, media, &[RATE_LIMIT; 5], RATE_LIMIT_HINT).await,
        Shape::ServiceDisabled => {
            exhausted_case(clock, media, &[SERVICE_DISABLED; 3], SERVICE_DISABLED_HINT).await
        }
        Shape::CancelledSuccess => cancelled_then_reused(clock, media, true).await,
        Shape::CancelledFailure => cancelled_then_reused(clock, media, false).await,
    }
}

pub(super) fn simulate(seed: u64) -> (u64, Vec<String>) {
    let mut calls = 0;
    let mut wrong = Vec::new();
    for shape in [
        Shape::Recover,
        Shape::Exhausted,
        Shape::ServiceDisabled,
        Shape::CancelledSuccess,
        Shape::CancelledFailure,
    ] {
        let clock = Arc::new(Clock::new());
        crate::host::enter(seed, &clock);
        let media = media(seed, &clock);
        let label = format!("antigravity retry {shape:?}");
        match epoch(seed, &clock, &label, run(shape, Arc::clone(&clock), &media)) {
            (_, Some(Ok(count))) => calls += count,
            (_, Some(Err(error))) => wrong.push(format!("{shape:?}: {error}")),
            (ended, None) => wrong.push(format!("{shape:?}: ended {ended:?} without a result")),
        }
    }
    (calls, wrong)
}
