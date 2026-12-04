use super::*;
use nanocode_agent_core::events::{AgentEventData, ModelEvent, ModelRetries, Retry};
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
    delay_ns: u64,
    send_ms: u64,
}

const RATE_LIMIT: Fault = Fault {
    status: StatusCode::TOO_MANY_REQUESTS,
    body: r#"{"error":{"message":"rate limit"}}"#,
    class: "http_rate_limit",
    cause: "rate_limit",
    delay_ns: 1_000_000_000,
    send_ms: 40,
};
const SERVER_503: Fault = Fault {
    status: StatusCode::SERVICE_UNAVAILABLE,
    body: r#"{"error":{"message":"unavailable"}}"#,
    class: "http_server",
    cause: "server",
    delay_ns: 2_000_000_000,
    send_ms: 60,
};

struct RetrySender {
    faults: &'static [Fault],
    clock: Arc<Clock>,
    sends: Atom<Vec<u64>>,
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

async fn run(clock: Arc<Clock>, media: &Media) -> Result<u64, String> {
    let faults: &'static [Fault] = &[RATE_LIMIT, SERVER_503];
    let sender = Arc::new(RetrySender {
        faults,
        clock: Arc::clone(&clock),
        sends: Atom::new(Vec::new()),
    });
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
    let mut retrying_events = Vec::new();
    let mut completed_attempt = None;
    let mut completed_timing = None;
    let mut settled = None;
    let mut observe = |event: nanocode_agent_core::events::AgentEvent| -> Result<(), String> {
        let Ok(data) = event.data() else {
            return Ok(());
        };
        if let Some(observed) = retries.observe(&data) {
            match observed {
                Retry::Attempt { cause } => {
                    retrying_events.push((event.payload.get().to_owned(), cause, clock.now_ns()));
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
    };
    let mut result_fut = pin!(handle.result());
    let done = loop {
        let mut recv_fut = pin!(events.recv());
        match select(result_fut.as_mut(), recv_fut.as_mut()).await {
            Either::Left((done, _)) => break done.map_err(|error| format!("result: {error}"))?,
            Either::Right((Some(event), _)) => observe(event)?,
            Either::Right((None, _)) => {
                break result_fut
                    .await
                    .map_err(|error| format!("result: {error}"))?;
            }
        }
    };
    while let Some(event) = events.try_recv() {
        observe(event)?;
    }
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))?;
    if done.final_message != DONE {
        return Err(format!("expected {DONE:?}, got {:?}", done.final_message));
    }
    if retrying_events.len() != faults.len() {
        return Err(format!(
            "antigravity_retry_event_missing: expected {} retry events, got {}",
            faults.len(),
            retrying_events.len()
        ));
    }
    let sends = sender.sends.read(Clone::clone);
    for (index, fault) in faults.iter().enumerate() {
        let (payload, cause, observed_ns) = &retrying_events[index];
        if *cause != fault.cause {
            return Err(format!(
                "retry {index}: expected cause {}, got {cause}",
                fault.cause
            ));
        }
        let next_send = sends
            .get(index + 1)
            .copied()
            .ok_or_else(|| format!("retry {index}: missing next send timestamp"))?;
        if *observed_ns >= next_send {
            return Err(format!(
                "retry {index}: event arrived at {observed_ns}ns, not before next send at {next_send}ns"
            ));
        }
        let value: Value = serde_json::from_str(payload).map_err(|error| error.to_string())?;
        if value["error_class"].as_str() != Some(fault.class) {
            return Err(format!("retry {index}: wrong error_class {value}"));
        }
        if value["delay_ns"].as_u64() != Some(fault.delay_ns) {
            return Err(format!("retry {index}: wrong delay_ns {value}"));
        }
    }
    let expected_attempt = u32::try_from(faults.len() + 1).unwrap_or(u32::MAX);
    if completed_attempt != Some(expected_attempt) {
        return Err(format!(
            "antigravity_retry_attempt_lost: expected attempt {expected_attempt}, got {completed_attempt:?}"
        ));
    }
    if settled != Some((SERVER_503.cause, 2, true)) {
        return Err(format!("unexpected retry settlement: {settled:?}"));
    }
    let Some(timing) = completed_timing else {
        return Err(
            "antigravity_timing_dropped: missing timing on model.call.completed".to_owned(),
        );
    };
    let attempt_started = timing
        .attempt_started_ns
        .ok_or_else(|| "missing attempt_started_ns".to_owned())?;
    let send_ns = timing.send_ns.ok_or_else(|| "missing send_ns".to_owned())?;
    let headers_ns = timing
        .response_headers_ns
        .ok_or_else(|| "missing response_headers_ns".to_owned())?;
    let completed_ns = timing
        .response_completed_ns
        .ok_or_else(|| "missing response_completed_ns".to_owned())?;
    if attempt_started < RATE_LIMIT.delay_ns + SERVER_503.delay_ns {
        return Err(format!(
            "attempt_started_ns too small after retries: {attempt_started}"
        ));
    }
    if send_ns == 0 || headers_ns < attempt_started + send_ns || completed_ns < headers_ns {
        return Err(format!(
            "inconsistent timing: attempt_started={attempt_started} send={send_ns} headers={headers_ns} completed={completed_ns}"
        ));
    }
    Ok(u64::try_from(sender.sends.read(Vec::len)).unwrap_or(0))
}

pub(super) fn simulate(seed: u64) -> (u64, Vec<String>) {
    let clock = Arc::new(Clock::new());
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let mut wrong = Vec::new();
    let calls = match epoch(
        seed,
        &clock,
        "antigravity retry",
        run(Arc::clone(&clock), &media),
    ) {
        (_, Some(Ok(calls))) => calls,
        (_, Some(Err(error))) => {
            wrong.push(error);
            0
        }
        (ended, None) => {
            wrong.push(format!(
                "antigravity retry ended {ended:?} without a result"
            ));
            0
        }
    };
    (calls, wrong)
}
