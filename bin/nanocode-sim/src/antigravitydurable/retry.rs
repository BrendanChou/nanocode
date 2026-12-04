use super::*;
use nanocode_agent_core::NanocodeError;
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
    budget: u32,
    delay_ns: u64,
}

const RATE_LIMIT: Fault = Fault {
    status: StatusCode::TOO_MANY_REQUESTS,
    body: r#"{"error":{"message":"rate limit"}}"#,
    class: "http_rate_limit",
    cause: "rate_limit",
    budget: 4,
    delay_ns: 1_000_000_000,
};
const TIMEOUT_408: Fault = Fault {
    status: StatusCode::REQUEST_TIMEOUT,
    body: r#"{"error":{"message":"request timeout"}}"#,
    class: "http_timeout",
    cause: "timeout",
    ..RATE_LIMIT
};
const DISABLED: Fault = Fault {
    status: StatusCode::FORBIDDEN,
    body: r#"{"error":{"message":"service disabled","details":[{"reason":"SERVICE_DISABLED"}]}}"#,
    class: "http",
    cause: "other",
    budget: 2,
    delay_ns: 5_000_000_000,
};
const EXHAUSTION: Scenario = Scenario {
    retries: &[
        RATE_LIMIT,
        Fault {
            budget: 3,
            delay_ns: 2_000_000_000,
            ..RATE_LIMIT
        },
        Fault {
            budget: 2,
            delay_ns: 4_000_000_000,
            ..RATE_LIMIT
        },
        Fault {
            budget: 1,
            delay_ns: 8_000_000_000,
            ..RATE_LIMIT
        },
    ],
    final_fault: Some(RATE_LIMIT),
};
const BAD_REQUEST: Fault = Fault {
    status: StatusCode::BAD_REQUEST,
    body: r#"{"error":{"message":"bad request"}}"#,
    class: "http",
    cause: "other",
    budget: 0,
    delay_ns: 0,
};
const CANCEL_SUCCESS: Scenario = Scenario {
    retries: &[RATE_LIMIT],
    final_fault: None,
};
const CANCEL_FAILURE: Scenario = Scenario {
    retries: &[RATE_LIMIT, BAD_REQUEST],
    final_fault: None,
};
const CANCELLED: &str = "antigravity-retry-cancelled";
const NEXT: &str = "antigravity-retry-next";

#[derive(Clone, Copy)]
struct Scenario {
    retries: &'static [Fault],
    final_fault: Option<Fault>,
}

#[derive(Clone, Copy)]
enum Mode {
    Settle,
    Cancel { withhold: bool },
}

struct RetrySender {
    scenario: Scenario,
    clock: Arc<Clock>,
    sends: Atom<Vec<u64>>,
}

impl layer::Sender for RetrySender {
    fn send(
        &self,
        _request: layer::Request,
    ) -> layer::BoxFuture<'_, Result<Response, layer::Error>> {
        Box::pin(async move {
            let sent_ns = self.clock.now_ns();
            let index = self.sends.update(|sends| {
                let index = sends.len();
                sends.push(sent_ns);
                index
            });
            let fault = self
                .scenario
                .retries
                .get(index)
                .copied()
                .or(self.scenario.final_fault);
            match fault {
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

fn check_retry(event: &AgentEvent, call: u32, attempt: u32, fault: &Fault) -> Result<(), String> {
    let payload = event
        .decode_payload::<Value>()
        .map_err(|error| error.to_string())?;
    if payload["model_call_index"].as_u64() != Some(u64::from(call))
        || payload["attempt"].as_u64() != Some(u64::from(attempt))
        || payload["next_attempt"].as_u64() != Some(u64::from(attempt + 1))
        || payload["max_attempts"].as_u64() != Some(u64::from(attempt + fault.budget))
        || payload["delay_ns"].as_u64() != Some(fault.delay_ns)
        || payload["error_class"].as_str() != Some(fault.class)
    {
        return Err(format!(
            "unexpected retry payload for attempt {attempt}: {payload}"
        ));
    }
    let Some(error) = payload["error"].as_str() else {
        return Err(format!("retry {attempt} reported no error: {payload}"));
    };
    let status = format!("Gemini API returned {}: ", fault.status.as_u16());
    if !error.starts_with(&status) || error.contains("\nhint:") {
        return Err(format!("retry {attempt} reported error {error:?}"));
    }
    Ok(())
}

fn model_event(event: &AgentEvent) -> bool {
    matches!(
        event.kind,
        AgentEventKind::ModelCallStarted
            | AgentEventKind::ModelAttemptRetrying
            | AgentEventKind::ModelCallCompleted
            | AgentEventKind::ModelCallFailed
    )
}

fn check_delay(
    received_ns: u64,
    failed_ns: u64,
    next_ns: u64,
    delay_ns: u64,
) -> Result<(), String> {
    if received_ns != failed_ns {
        return Err(format!(
            "retry notice arrived at {received_ns} ns for send at {failed_ns} ns"
        ));
    }
    if next_ns < received_ns + delay_ns {
        return Err(format!(
            "next send at {next_ns} ns preceded the full {delay_ns} ns retry delay"
        ));
    }
    Ok(())
}

fn check(events: &[(u64, AgentEvent)], sends: &[u64], scenario: Scenario) -> Result<(), String> {
    let retry_count = u32::try_from(scenario.retries.len()).map_err(|error| error.to_string())?;
    let expected_attempt = retry_count + 1;
    if sends.len() != scenario.retries.len() + 1 {
        return Err(format!(
            "expected {expected_attempt} sends, saw {}",
            sends.len()
        ));
    }
    let mut events = events.iter().filter(|(_, event)| model_event(event));
    let (_, start) = events.next().ok_or("missing model call start")?;
    let data = start.data().map_err(|error| error.to_string())?;
    let AgentEventData::Model(ModelEvent::CallStarted(call)) = data else {
        return Err(format!("expected model call start, saw {:?}", start.kind));
    };
    let send_pairs = sends.iter().zip(sends.iter().skip(1));
    let mut observer = ModelRetries::default();
    for ((fault, (&failed_ns, &next_ns)), attempt) in
        scenario.retries.iter().zip(send_pairs).zip(1..=retry_count)
    {
        let (received_ns, event) = events.next().ok_or("missing retry notice")?;
        if event.kind != AgentEventKind::ModelAttemptRetrying {
            return Err(format!("expected retry {attempt}, saw {:?}", event.kind));
        }
        check_retry(event, call.call_index, attempt, fault)?;
        check_delay(*received_ns, failed_ns, next_ns, fault.delay_ns)?;
        let data = event.data().map_err(|error| error.to_string())?;
        let observed = observer.observe(&data);
        if observed != Some(Retry::Attempt { cause: fault.cause }) {
            return Err(format!("the retry observer reported {observed:?}"));
        }
    }
    let (received_ns, terminal) = events.next().ok_or("missing terminal model event")?;
    if let Some((_, extra)) = events.next() {
        return Err(format!(
            "unexpected event after settlement: {:?}",
            extra.kind
        ));
    }
    if sends.last().is_none_or(|sent_ns| received_ns < sent_ns) {
        return Err("terminal model event preceded the final send".to_owned());
    }
    let data = terminal.data().map_err(|error| error.to_string())?;
    let recovered = scenario.final_fault.is_none();
    check_terminal(&data, call.call_index, expected_attempt, recovered)?;
    let last_fault = scenario.retries.last().ok_or("no retry was expected")?;
    let settled = Retry::Settled {
        model: MODEL,
        cause: last_fault.cause,
        retries: retry_count,
        recovered,
    };
    let observed = observer.observe(&data);
    if observed != Some(settled) {
        return Err(format!("unexpected settlement {observed:?}"));
    }
    let exhausted = observer.exhausted();
    if exhausted != scenario.final_fault.map(|fault| fault.cause) {
        return Err(format!("unexpected exhausted retry cause {exhausted:?}"));
    }
    Ok(())
}

fn check_terminal(
    data: &AgentEventData,
    call_index: u32,
    expected_attempt: u32,
    recovered: bool,
) -> Result<(), String> {
    let terminal_call = match data {
        AgentEventData::Model(ModelEvent::CallCompleted(call))
            if recovered && call.attempt == expected_attempt =>
        {
            call.call_index
        }
        AgentEventData::Model(ModelEvent::CallFailed(call))
            if !recovered && call.error.contains("\nhint: ") =>
        {
            call.call_index
        }
        _ => return Err(format!("unexpected terminal model event: {data:?}")),
    };
    if terminal_call != call_index {
        return Err(format!(
            "terminal event for call {terminal_call}, expected {call_index}"
        ));
    }
    Ok(())
}

async fn run(sender: Arc<RetrySender>, media: &Media) -> Result<(), String> {
    let (store, _) = media.open(Store::Kv).await?;
    let http = Arc::clone(&sender);
    let runtime = runtime(http, store, agy_tools(), true)?;
    let (agent, mut events) = runtime
        .spawn()
        .session_id(SESSION)
        .build()
        .await
        .map_err(|error| format!("open: {error}"))?;
    let turn = agent
        .prompt(PromptRequest::new(PROMPT).request_id(TURN))
        .await
        .map_err(|error| format!("admit: {error}"))?;
    let mut result = pin!(turn.result());
    let mut seen = Vec::new();
    let result = loop {
        let recv = pin!(events.recv());
        match select(recv, result.as_mut()).await {
            Either::Left((Some(event), _)) => seen.push((sender.clock.now_ns(), event)),
            Either::Left((None, result)) => break result.await,
            Either::Right((result, _)) => break result,
        }
    };
    while let Some(event) = events.try_recv() {
        seen.push((sender.clock.now_ns(), event));
    }
    check(&seen, &sender.sends.get(), sender.scenario)?;
    match (sender.scenario.final_fault, result) {
        (None, Ok(result)) if result.final_message == DONE => Ok(()),
        (Some(_), Err(NanocodeError::Response(_))) => Ok(()),
        (_, Ok(result)) => Err(format!(
            "unexpected final message {:?}",
            result.final_message
        )),
        (_, Err(error)) => Err(format!("turn: {error}")),
    }
}

async fn cancel_first(
    agent: &nanocode::Agent,
    events: &mut nanocode::AgentEvents,
    seen: &mut Vec<AgentEvent>,
) -> Result<(), String> {
    let turn = agent
        .prompt(PromptRequest::new(PROMPT).request_id(CANCELLED))
        .await
        .map_err(|error| format!("admit: {error}"))?;
    let control = turn.control();
    let mut result = pin!(turn.result());
    loop {
        let recv = pin!(events.recv());
        match select(recv, result.as_mut()).await {
            Either::Left((Some(event), _)) => {
                let retrying = event.kind == AgentEventKind::ModelAttemptRetrying;
                seen.push(event);
                if retrying {
                    break;
                }
            }
            Either::Left((None, _)) => return Err("the events ended before the retry".to_owned()),
            Either::Right(_) => return Err("the first turn ended before its retry".to_owned()),
        }
    }
    control
        .cancel()
        .await
        .map_err(|error| format!("cancel: {error}"))?;
    match result.await {
        Err(NanocodeError::TurnCancelled) => Ok(()),
        Err(error) => Err(format!("the cancelled turn ended with {error}")),
        Ok(done) => Err(format!(
            "the cancelled turn finished with {:?}",
            done.final_message
        )),
    }
}

fn check_cancelled(
    events: &[AgentEvent],
    fault: &Fault,
    expect_failure: bool,
    withhold: bool,
) -> Result<(), String> {
    let mut observer = ModelRetries::default();
    let mut starts = Vec::new();
    let mut attempts = 0_u32;
    let mut completed = None;
    let mut failed = None;
    for event in events.iter().filter(|event| model_event(event)) {
        let data = event.data().map_err(|error| error.to_string())?;
        match &data {
            AgentEventData::Model(ModelEvent::CallStarted(call)) => {
                starts.push(call.call_index);
                if withhold && starts.len() == 2 {
                    continue;
                }
            }
            AgentEventData::Model(ModelEvent::CallCompleted(call)) => {
                completed = Some((call.call_index, call.attempt));
            }
            AgentEventData::Model(ModelEvent::CallFailed(call)) => {
                failed = Some(call.call_index);
            }
            _ => {}
        }
        if event.kind == AgentEventKind::ModelAttemptRetrying {
            let call = starts.first().copied().ok_or("a retry preceded its call")?;
            check_retry(event, call, 1, fault)?;
        }
        match observer.observe(&data) {
            Some(Retry::Attempt { .. }) => attempts += 1,
            Some(settled) => return Err(format!("the cancelled retry settled as {settled:?}")),
            None => {}
        }
    }
    let [first, second] = starts.as_slice() else {
        return Err(format!("expected two model calls, saw {starts:?}"));
    };
    if first != second {
        return Err(format!("the next call used index {second}, not {first}"));
    }
    if attempts != 1 {
        return Err(format!("expected one retry notice, saw {attempts}"));
    }
    match (expect_failure, completed, failed) {
        (false, Some((call, 1)), None) if call == *first => {}
        (true, None, Some(call)) if call == *first => {}
        _ => {
            return Err(format!(
                "unexpected second call terminal: completed={completed:?} failed={failed:?}"
            ));
        }
    }
    if let Some(cause) = observer.exhausted() {
        return Err(format!("a cancelled retry left exhausted cause {cause}"));
    }
    Ok(())
}

async fn run_cancel(sender: Arc<RetrySender>, media: &Media, withhold: bool) -> Result<(), String> {
    let (store, _) = media.open(Store::Kv).await?;
    let http = Arc::clone(&sender);
    let runtime = runtime(http, store, agy_tools(), true)?;
    let (agent, mut events) = runtime
        .spawn()
        .session_id(SESSION)
        .build()
        .await
        .map_err(|error| format!("open: {error}"))?;
    let mut seen = Vec::new();
    cancel_first(&agent, &mut events, &mut seen).await?;
    let next = agent
        .prompt(PromptRequest::new(PROMPT).request_id(NEXT))
        .await
        .map_err(|error| format!("admit the next turn: {error}"))?
        .result()
        .await;
    while let Some(event) = events.try_recv() {
        seen.push(event);
    }
    let sends = sender.sends.read(Vec::len);
    if sends != 2 {
        return Err(format!("expected 2 sends, saw {sends}"));
    }
    let scenario = sender.scenario;
    let fault = scenario.retries.first().ok_or("no retry was expected")?;
    check_cancelled(&seen, fault, scenario.retries.get(1).is_some(), withhold)?;
    match (scenario.retries.get(1), next) {
        (None, Ok(result)) if result.final_message == DONE => Ok(()),
        (Some(_), Err(NanocodeError::Response(_))) => Ok(()),
        (_, Ok(result)) => Err(format!(
            "unexpected next message {:?}",
            result.final_message
        )),
        (_, Err(error)) => Err(format!("the next turn: {error}")),
    }
}

fn simulate_case(seed: u64, label: &str, scenario: Scenario, mode: Mode) -> (u64, Vec<String>) {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let sender = Arc::new(RetrySender {
        scenario,
        clock: Arc::clone(&clock),
        sends: Atom::default(),
    });
    let work = async {
        match mode {
            Mode::Settle => run(Arc::clone(&sender), &media).await,
            Mode::Cancel { withhold } => run_cancel(Arc::clone(&sender), &media, withhold).await,
        }
    };
    let (ended, result) = epoch(seed, &clock, label, work);
    let errors = match (ended, result) {
        (Ended::Finished, Some(Ok(()))) => Vec::new(),
        (Ended::Finished, Some(Err(error))) => vec![format!("{label}: {error}")],
        (ended, _) => vec![format!("{label} ended {ended:?}")],
    };
    (sender.sends.read(Vec::len) as u64, errors)
}

pub(super) fn simulate(
    seed: u64,
    mutation: AntigravityMutation,
    stats: &mut AntigravityStats,
    digest: &mut u64,
) -> Vec<String> {
    let timeout = &[TIMEOUT_408, DISABLED];
    let retries: &'static [Fault] = match seed % 3 {
        0 => &[RATE_LIMIT],
        1 => timeout,
        _ => &[RATE_LIMIT, DISABLED],
    };
    let recovery = Scenario {
        retries,
        final_fault: None,
    };
    let mut scenarios = vec![
        ("antigravity retry recovery", recovery),
        ("antigravity retry exhaustion", EXHAUSTION),
    ];
    if seed % 3 != 1 {
        scenarios.push((
            "antigravity HTTP timeout recovery",
            Scenario {
                retries: timeout,
                final_fault: None,
            },
        ));
    }
    let cancel = Mode::Cancel {
        withhold: mutation == AntigravityMutation::RetryStartWithheld,
    };
    let cancels = [
        ("antigravity retry cancel then success", CANCEL_SUCCESS),
        ("antigravity retry cancel then failure", CANCEL_FAILURE),
    ];
    let mut wrong = Vec::new();
    let mut record = |(calls, errors): (u64, Vec<String>)| {
        stats.cases += 1;
        stats.epochs += 1;
        stats.model_calls += calls;
        *digest = fnv(*digest, &calls.to_le_bytes());
        wrong.extend(errors);
    };
    for (label, scenario) in scenarios {
        record(simulate_case(seed, label, scenario, Mode::Settle));
    }
    for (label, scenario) in cancels {
        record(simulate_case(seed, label, scenario, cancel));
    }
    wrong
}
