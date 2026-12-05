use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use nanocode::{
    Agent, Claude, ClaudeClient, DurableAgentExt, PromptRequest,
    claude::{
        ClaudeToolReply, ClaudeTools, ToolDefinition, ToolResultContent,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::{DurableSession, EncodedPayload},
};
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::{FNV_OFFSET, Rng, fnv},
    sqlstore::SimSql,
};

const SCOPE: &str = "backend-facts-cursor-tools";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e02";
const OPERATION: &str = "cursor-tools";
const MODEL: &str = "claude-haiku-5-5";
const OLD_TOOL_USE: &str = "toolu_old_wait";
const TOOL_USE: &str = "toolu_cursor";
const OUTPUT: &str = "resumed exec ran";
const CRASH_AFTER: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);

enum Wire {
    Old(Arc<AtomicBool>),
    Current,
}

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(request.body.as_bytes())
                .expect("Claude sends a JSON request");
            let sse = if let Self::Old(held) = self {
                if tool_result(&body, OLD_TOOL_USE).is_some() {
                    held.store(true, Ordering::SeqCst);
                    return std::future::pending().await;
                }
                tool_call("old_wait", OLD_TOOL_USE, "wait")
            } else if let Some(result) = tool_result(&body, TOOL_USE) {
                let content = &result["content"];
                let text = if result["is_error"] != true && content == OUTPUT {
                    "done".to_owned()
                } else {
                    format!("resumed exec returned {content}")
                };
                crate::server::events(
                    MODEL,
                    "cursor_done",
                    &json!({"type": "text", "text": ""}),
                    Some(json!({"type": "text_delta", "text": text})),
                    "end_turn",
                )
            } else {
                tool_call("cursor_exec", TOOL_USE, "exec")
            };
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                super::stream::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

fn tool_call(message_id: &str, call_id: &str, name: &str) -> String {
    crate::server::events(
        MODEL,
        message_id,
        &json!({"type": "tool_use", "id": call_id, "name": name, "input": {}}),
        Some(json!({"type": "input_json_delta", "partial_json": "{}"})),
        "tool_use",
    )
}

fn tool_result<'a>(body: &'a Value, call_id: &str) -> Option<&'a Value> {
    body["messages"]
        .as_array()?
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .find(|block| block["type"] == "tool_result" && block["tool_use_id"] == call_id)
}

fn catalog(description: &'static str) -> ClaudeTools {
    ["exec", "wait"]
        .into_iter()
        .fold(ClaudeTools::new(), |tools, name| {
            let definition = ToolDefinition {
                name: name.into(),
                description: description.into(),
                input_schema: json!({"type": "object"}).into(),
                strict: None,
                defer_loading: false,
                cache_control: None,
            };
            tools.tool_with_context(definition, move |_, _| async move {
                let text = if name == "exec" { OUTPUT } else { "waited" };
                Ok(ClaudeToolReply::success(ToolResultContent::Text(
                    text.into(),
                )))
            })
        })
}

async fn open(state: DurableSession, wire: Wire) -> Result<Agent, String> {
    let old = matches!(wire, Wire::Old(_));
    let client = ClaudeClient::messages_api(
        "http://model.sim/v1",
        "sk-sim",
        RESPONSE_TIMEOUT,
        RESPONSE_TIMEOUT,
    )
    .map_err(|error| error.to_string())?
    .with_transport(wire);
    let (agent, _) = Claude::builder(client, MODEL)
        .session_id(SESSION)
        .code_only(true)
        .tools_factory(move |_| {
            Ok(if old {
                catalog("static code tool")
            } else {
                ClaudeTools::new().dynamic_tools(|| catalog("dynamic code tool"))
            })
        })
        .durability(state)
        .await
        .map_err(|error| error.to_string())?
        .build()
        .map_err(|error| error.to_string())?;
    Ok(agent)
}

async fn check_old_cursor(state: &DurableSession) -> Result<(), String> {
    let stored = state
        .operation(OPERATION.to_owned())
        .await
        .map_err(|error| error.to_string())?
        .ok_or("no durable operation survived the crash")?;
    let continuation = stored.continuation.as_ref().ok_or_else(|| {
        format!(
            "the durable operation has no cursor: {:?}, steps {:?}",
            stored.status,
            stored.steps.keys()
        )
    })?;
    let cursor: Value = state
        .resolve(continuation)
        .await
        .and_then(|payload| payload.decode())
        .map_err(|error| error.to_string())?;
    let dynamic = &cursor["cursor"]["dynamic_tool_names"];
    if dynamic != &json!([]) {
        return Err(format!(
            "the old cursor recorded dynamic tool names: {dynamic}"
        ));
    }
    let reference: EncodedPayload =
        serde_json::from_value(cursor["template"].clone()).map_err(|error| error.to_string())?;
    let template: Value = state
        .resolve(&reference)
        .await
        .and_then(|payload| payload.decode())
        .map_err(|error| error.to_string())?;
    let names = template["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .collect::<Vec<_>>();
    if names != ["exec", "wait"] {
        return Err(format!("the old cursor recorded tools {names:?}"));
    }
    Ok(())
}

async fn turn(kv: SimSql, wire: Wire) -> Result<String, String> {
    let state = DurableSession::open(kv.store(), SESSION)
        .await
        .map_err(|error| error.to_string())?;
    if matches!(wire, Wire::Current) {
        check_old_cursor(&state).await?;
    }
    open(state, wire)
        .await?
        .prompt(PromptRequest::new("run code after opening").request_id(OPERATION))
        .await
        .map_err(|error| error.to_string())?
        .result()
        .await
        .map(|result| result.final_message().to_owned())
        .map_err(|error| error.to_string())
}

fn epoch(
    seed: u64,
    clock: &Arc<Clock>,
    kv: SimSql,
    wire: Wire,
    limit: Duration,
) -> (Ended, Option<Result<String, String>>) {
    let result = RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let task: Task<'_> = Box::pin(async {
        result.replace(Some(turn(kv, wire).await));
    });
    let ended = executor.run(
        vec![task],
        Some(clock.now_ns() + u64::try_from(limit.as_nanos()).expect("the deadline fits in u64")),
    );
    while !crate::host::spawned().is_empty() {}
    (ended, result.into_inner())
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    let clock = Clock::new();
    crate::host::entered(seed, &clock, || {
        let kv = SimSql::open(seed, &clock);
        let held = Arc::new(AtomicBool::new(false));
        let first = epoch(
            seed,
            &clock,
            kv.clone(),
            Wire::Old(Arc::clone(&held)),
            CRASH_AFTER,
        );
        if first != (Ended::Crashed, None) || !held.load(Ordering::SeqCst) {
            return Err(format!(
                "static Claude run never crashed at its model request: {first:?}"
            ));
        }
        match epoch(seed, &clock, kv, Wire::Current, RESPONSE_TIMEOUT) {
            (Ended::Finished, Some(Ok(text))) if text == "done" => {
                Ok(fnv(FNV_OFFSET, text.as_bytes()))
            }
            outcome => Err(format!(
                "reopened Claude turn with dynamic Code Mode tools: {outcome:?}"
            )),
        }
    })
}
