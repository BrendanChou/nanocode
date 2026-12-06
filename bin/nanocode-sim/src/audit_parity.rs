use std::{ops::Range, path::Path, process::ExitCode, sync::Arc};

use nanocode::pi::{
    PiBuilder, PiContent, PiHarness, PiMessage, PiToolSpec, ProviderKind, anthropic,
    openai::{self, OpenAiEndpoint, OpenAiRequestOptions},
};
use nanocode_agent_core::Thinking;
use nanocode_backend_pi::types::UNPARSED_TOOL_ARGUMENTS_KEY;
use nanocode_backend_pi_tools::bash as pi_bash;
use nanocode_code_mode::{code_mode::LocalCells, embedded::CodeModeHost};
use nanocode_http::{
    StatusCode,
    header::HeaderMap,
    layer::{BoxFuture, Error as HttpError, Request, Response, Sender},
};
use nanocode_process_contracts::{
    ExecCommand, ExecCommandResult, FileHost, ProcessFuture, ShellExecutor, WriteStdin,
};
use nanocode_sync::Atom;
use nanocode_tool_host::{
    FunctionHandler, FunctionTool, Tool, ToolContext, ToolInput, code_mode_spec,
    embedded::{EmbeddedToolRuntime, HostFuture},
};
use serde_json::{Map, Value, json};

use crate::{
    executor::{Clock, Executor, Task},
    host,
    rng::{FNV_OFFSET, Rng, fnv},
    sqlstore::SimSql,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AuditParityMutation {
    #[default]
    None,
    SchemaOrderVariance,
    PiCrlfSse,
    PiDuplicateIsError,
    PiCacheBreakpoints,
    PiMalformedToolJson,
    PiBadStopReason,
    PiSubscriptionInstructions,
    PiBashFailedSpill,
    CodeModeWaitNulls,
    ArcQuietAndImageDetail,
}

impl AuditParityMutation {
    pub const ALL: &'static [Self] = &[
        Self::SchemaOrderVariance,
        Self::PiCrlfSse,
        Self::PiDuplicateIsError,
        Self::PiCacheBreakpoints,
        Self::PiMalformedToolJson,
        Self::PiBadStopReason,
        Self::PiSubscriptionInstructions,
        Self::PiBashFailedSpill,
        Self::CodeModeWaitNulls,
        Self::ArcQuietAndImageDetail,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "none" => Some(Self::None),
            "schema_order_variance" => Some(Self::SchemaOrderVariance),
            "pi_crlf_sse" => Some(Self::PiCrlfSse),
            "pi_duplicate_is_error" => Some(Self::PiDuplicateIsError),
            "pi_cache_breakpoints" => Some(Self::PiCacheBreakpoints),
            "pi_malformed_tool_json" => Some(Self::PiMalformedToolJson),
            "pi_bad_stop_reason" => Some(Self::PiBadStopReason),
            "pi_subscription_instructions" => Some(Self::PiSubscriptionInstructions),
            "pi_bash_failed_spill" => Some(Self::PiBashFailedSpill),
            "code_mode_wait_nulls" => Some(Self::CodeModeWaitNulls),
            "arc_quiet_and_image_detail" => Some(Self::ArcQuietAndImageDetail),
            _ => None,
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::SchemaOrderVariance => "schema_order_variance",
            Self::PiCrlfSse => "pi_crlf_sse",
            Self::PiDuplicateIsError => "pi_duplicate_is_error",
            Self::PiCacheBreakpoints => "pi_cache_breakpoints",
            Self::PiMalformedToolJson => "pi_malformed_tool_json",
            Self::PiBadStopReason => "pi_bad_stop_reason",
            Self::PiSubscriptionInstructions => "pi_subscription_instructions",
            Self::PiBashFailedSpill => "pi_bash_failed_spill",
            Self::CodeModeWaitNulls => "code_mode_wait_nulls",
            Self::ArcQuietAndImageDetail => "arc_quiet_and_image_detail",
        }
    }

    pub fn names() -> String {
        Self::ALL
            .iter()
            .map(|m| m.name())
            .collect::<Vec<_>>()
            .join("|")
    }
}

#[derive(Clone, Debug, Default)]
pub struct AuditParityStats {
    pub schema_checks: u64,
    pub cache_checks: u64,
    pub wire_checks: u64,
    pub tool_checks: u64,
    pub runtime_checks: u64,
}

impl AuditParityStats {
    pub fn add(&mut self, other: &Self) {
        self.schema_checks += other.schema_checks;
        self.cache_checks += other.cache_checks;
        self.wire_checks += other.wire_checks;
        self.tool_checks += other.tool_checks;
        self.runtime_checks += other.runtime_checks;
    }
}

fn count_cache_controls(value: &Value) -> usize {
    match value {
        Value::Object(map) => {
            let own = usize::from(map.contains_key("cache_control"));
            own + map.values().map(count_cache_controls).sum::<usize>()
        }
        Value::Array(items) => items.iter().map(count_cache_controls).sum(),
        _ => 0,
    }
}

struct ScriptedSender {
    responses: Atom<Vec<String>>,
    captured: Atom<Vec<String>>,
}

impl ScriptedSender {
    fn new(responses: Vec<String>) -> Self {
        Self {
            responses: Atom::new(responses),
            captured: Atom::new(Vec::new()),
        }
    }

    fn captured(&self) -> Vec<String> {
        (*self.captured.get()).clone()
    }
}

impl Sender for ScriptedSender {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, HttpError>> {
        Box::pin(async move {
            let body = request
                .body
                .as_bytes()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            self.captured.update(|cap| cap.push(body.clone()));
            let next = self.responses.update(|q| {
                if q.is_empty() {
                    String::new()
                } else {
                    q.remove(0)
                }
            });
            let stream = nanocode_sync::stream::iter(vec![Ok(next.into_bytes())]);
            Ok(Response::new(
                StatusCode::OK,
                HeaderMap::new(),
                Box::pin(stream),
            ))
        })
    }
}

struct ReadOnlyFiles;

impl FileHost for ReadOnlyFiles {
    fn read<'a>(&'a self, _path: &'a Path) -> ProcessFuture<'a, Result<Option<String>, String>> {
        Box::pin(async { Err("read-only".to_owned()) })
    }

    fn write<'a>(
        &'a self,
        _path: &'a Path,
        _contents: &'a str,
    ) -> ProcessFuture<'a, Result<(), String>> {
        Box::pin(async { Err("read-only filesystem".to_owned()) })
    }

    fn remove<'a>(&'a self, _path: &'a Path) -> ProcessFuture<'a, Result<(), String>> {
        Box::pin(async { Err("read-only".to_owned()) })
    }

    fn append<'a>(
        &'a self,
        _path: &'a Path,
        _contents: &'a str,
    ) -> ProcessFuture<'a, Result<(), String>> {
        Box::pin(async { Err("read-only".to_owned()) })
    }

    fn read_bytes<'a>(
        &'a self,
        _path: &'a Path,
    ) -> ProcessFuture<'a, Result<Option<Vec<u8>>, String>> {
        Box::pin(async { Err("read-only".to_owned()) })
    }

    fn write_bytes<'a>(
        &'a self,
        _path: &'a Path,
        _bytes: &'a [u8],
    ) -> ProcessFuture<'a, Result<(), String>> {
        Box::pin(async { Err("read-only".to_owned()) })
    }
}

struct BigOutputShell;

impl ShellExecutor for BigOutputShell {
    fn execute<'a>(
        &'a self,
        _request: ExecCommand,
        _workspace: &'a Path,
    ) -> ProcessFuture<'a, ExecCommandResult> {
        let mut out = String::new();
        for i in 1..=2500 {
            out.push_str(&format!("line-{i:04}\n"));
        }
        Box::pin(async move {
            ExecCommandResult {
                error: None,
                chunk_id: None,
                wall_time_seconds: 0.01,
                exit_code: Some(0),
                session_id: None,
                original_token_count: None,
                output: out,
                time_left_seconds: None,
            }
        })
    }

    fn write_stdin(&self, _request: WriteStdin) -> ProcessFuture<'_, ExecCommandResult> {
        Box::pin(async { ExecCommandResult::failed(std::time::Duration::ZERO, String::new()) })
    }

    fn terminate_all(&self) -> ProcessFuture<'_, ()> {
        Box::pin(async {})
    }
}

struct ParallelImageHandler;

impl FunctionHandler for ParallelImageHandler {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _input: Value,
        _context: ToolContext<'a>,
    ) -> HostFuture<'a, Result<Value, String>> {
        Box::pin(async {
            Ok(json!({
                "content": [
                    {
                        "type": "input_image",
                        "image_url": "data:image/png;base64,iVBORw0KGgo=",
                        "detail": "original"
                    }
                ]
            }))
        })
    }
}

fn reversed_object(entries: &[(&str, Value)]) -> Value {
    let mut map = Map::new();
    for (k, v) in entries {
        map.insert((*k).to_owned(), v.clone());
    }
    Value::Object(map)
}

fn run_checks(seed: u64, mutation: AuditParityMutation) -> Result<(u64, AuditParityStats), String> {
    let clock = Clock::new();
    host::entered(seed, &clock, || run_checks_inner(seed, &clock, mutation))
}

fn run_checks_inner(
    seed: u64,
    clock: &Arc<Clock>,
    mutation: AuditParityMutation,
) -> Result<(u64, AuditParityStats), String> {
    let mut stats = AuditParityStats::default();
    let mut digest = fnv(FNV_OFFSET, &seed.to_le_bytes());

    let schema_a = reversed_object(&[
        ("type", json!("object")),
        ("required", json!(["alpha", "zeta"])),
        (
            "properties",
            reversed_object(&[
                (
                    "zeta",
                    reversed_object(&[("type", json!("string")), ("description", json!("z"))]),
                ),
                (
                    "alpha",
                    reversed_object(&[("description", json!("a")), ("type", json!("integer"))]),
                ),
            ]),
        ),
        (
            "$defs",
            reversed_object(&[
                ("B", reversed_object(&[("type", json!("boolean"))])),
                ("A", reversed_object(&[("type", json!("number"))])),
            ]),
        ),
    ]);
    let schema_b = reversed_object(&[
        (
            "$defs",
            reversed_object(&[
                ("A", reversed_object(&[("type", json!("number"))])),
                ("B", reversed_object(&[("type", json!("boolean"))])),
            ]),
        ),
        (
            "properties",
            reversed_object(&[
                (
                    "alpha",
                    reversed_object(&[("type", json!("integer")), ("description", json!("a"))]),
                ),
                (
                    "zeta",
                    reversed_object(&[("description", json!("z")), ("type", json!("string"))]),
                ),
            ]),
        ),
        ("required", json!(["alpha", "zeta"])),
        ("type", json!("object")),
    ]);

    let spec_a = vec![PiToolSpec {
        name: "demo".to_owned(),
        description: "Demo".to_owned(),
        parameters: schema_a,
    }];
    let spec_b = vec![PiToolSpec {
        name: "demo".to_owned(),
        description: "Demo".to_owned(),
        parameters: schema_b,
    }];

    let ep = OpenAiEndpoint {
        base_url: "https://api.openai.com/v1".to_owned(),
        api_key: Some("k".to_owned()),
        subscription: false,
        model_prefix: None,
    };
    let mut oai_a = serde_json::to_string(&openai::build_request_body(
        &ep,
        OpenAiRequestOptions {
            model: "gpt-6.2-astra",
            session_id: "s1",
            thinking: Thinking::High,
            max_output_tokens: Some(4096),
        },
        "sys",
        &[PiMessage::user_text("hi")],
        &spec_a,
    ))
    .map_err(|e| e.to_string())?;
    let oai_b = serde_json::to_string(&openai::build_request_body(
        &ep,
        OpenAiRequestOptions {
            model: "gpt-6.2-astra",
            session_id: "s1",
            thinking: Thinking::High,
            max_output_tokens: Some(4096),
        },
        "sys",
        &[PiMessage::user_text("hi")],
        &spec_b,
    ))
    .map_err(|e| e.to_string())?;
    if mutation == AuditParityMutation::SchemaOrderVariance {
        oai_a = oai_a.replace("\"alpha\"", "\"alpha_drift\"");
    }
    if oai_a != oai_b {
        return Err(
            "Pi OpenAI tool schema JSON is not byte-deterministic across key orders".to_owned(),
        );
    }

    let ant_a = serde_json::to_string(&anthropic::build_request(
        "claude-opus-5-5",
        "sys",
        &[PiMessage::user_text("hi")],
        &spec_a,
        Thinking::High,
        4096,
        false,
    ))
    .map_err(|e| e.to_string())?;
    let ant_b = serde_json::to_string(&anthropic::build_request(
        "claude-opus-5-5",
        "sys",
        &[PiMessage::user_text("hi")],
        &spec_b,
        Thinking::High,
        4096,
        false,
    ))
    .map_err(|e| e.to_string())?;
    if ant_a != ant_b {
        return Err(
            "Pi Anthropic tool schema JSON is not byte-deterministic across key orders".to_owned(),
        );
    }
    stats.schema_checks += 2;
    digest = fnv(digest, oai_a.as_bytes());

    let err_msgs = vec![
        PiMessage::user_text("run"),
        PiMessage::Assistant {
            content: vec![PiContent::ToolCall {
                id: "tc_err".to_owned(),
                name: "read".to_owned(),
                arguments: json!({"path": "missing"}),
            }],
            model: Some("claude-opus-5-5".to_owned()),
            provider: Some(ProviderKind::Anthropic),
        },
        PiMessage::ToolResult {
            tool_call_id: "tc_err".to_owned(),
            tool_name: "read".to_owned(),
            content: vec![PiContent::Text {
                text: "not found".to_owned(),
            }],
            is_error: true,
        },
    ];
    let sub_req = anthropic::build_request(
        "claude-opus-5-5",
        "sys prompt",
        &err_msgs,
        &spec_a,
        Thinking::High,
        8192,
        true,
    );
    let mut raw_ant = serde_json::to_string(&sub_req).map_err(|e| e.to_string())?;
    if mutation == AuditParityMutation::PiDuplicateIsError {
        raw_ant = raw_ant.replace("\"is_error\":true", "\"is_error\":true,\"is_error\":true");
    }
    let is_err_count = raw_ant.matches("\"is_error\":true").count();
    if is_err_count != 1 {
        return Err(format!(
            "Pi Anthropic error ToolResult serialized is_error {is_err_count} times, expected 1"
        ));
    }
    stats.wire_checks += 1;

    let mut sub_val: Value = serde_json::from_str(&raw_ant).map_err(|e| e.to_string())?;
    if mutation == AuditParityMutation::PiCacheBreakpoints
        && let Some(arr) = sub_val.get_mut("system").and_then(Value::as_array_mut)
        && let Some(Value::Object(first)) = arr.first_mut()
    {
        first.insert("cache_control".to_owned(), json!({"type": "ephemeral"}));
    }
    let bp_count = count_cache_controls(&sub_val);
    if bp_count > 3 {
        return Err(format!(
            "Pi Anthropic subscription request has {bp_count} cache_control breakpoints (expected <= 3)"
        ));
    }
    stats.cache_checks += 1;
    digest = fnv(digest, raw_ant.as_bytes());

    let sub_ep = OpenAiEndpoint {
        base_url: "https://chatgpt.com/backend-api/codex".to_owned(),
        api_key: Some("tok".to_owned()),
        subscription: true,
        model_prefix: None,
    };
    let multi_seg_msgs = vec![
        PiMessage::user_text("hi"),
        PiMessage::Assistant {
            content: vec![
                PiContent::Text {
                    text: "before".to_owned(),
                },
                PiContent::ToolCall {
                    id: "c1|fc1".to_owned(),
                    name: "read".to_owned(),
                    arguments: json!({"path": "a"}),
                },
                PiContent::Text {
                    text: "after".to_owned(),
                },
            ],
            model: Some("gpt-6.2-astra".to_owned()),
            provider: Some(ProviderKind::OpenAi),
        },
    ];
    let mut sub_oai = openai::build_request_body(
        &sub_ep,
        OpenAiRequestOptions {
            model: "gpt-6.2-astra",
            session_id: "s-sub",
            thinking: Thinking::High,
            max_output_tokens: Some(4096),
        },
        "sys instructions",
        &multi_seg_msgs,
        &spec_a,
    );
    if mutation == AuditParityMutation::PiSubscriptionInstructions
        && let Some(obj) = sub_oai.as_object_mut()
    {
        obj.remove("instructions");
    }
    if sub_oai.get("instructions").and_then(Value::as_str) != Some("sys instructions") {
        return Err("Pi OpenAI subscription request missing top-level instructions".to_owned());
    }
    let input_items = sub_oai
        .get("input")
        .and_then(Value::as_array)
        .ok_or_else(|| "Pi OpenAI input missing".to_owned())?;
    let msg_ids: Vec<&str> = input_items
        .iter()
        .filter(|item| item.get("type").and_then(Value::as_str) == Some("message"))
        .filter_map(|item| item.get("id").and_then(Value::as_str))
        .collect();
    if msg_ids.len() != 2 || msg_ids[0] == msg_ids[1] {
        return Err(format!(
            "Pi OpenAI multi-segment assistant messages must have distinct IDs, got {msg_ids:?}"
        ));
    }
    stats.wire_checks += 2;

    let mut wait_null_input =
        r#"{"cell_id":"7","yield_time_ms":null,"max_tokens":null,"terminate":null}"#.to_owned();
    if mutation == AuditParityMutation::CodeModeWaitNulls {
        wait_null_input = r#"{"cell_id":"7","yield_time_ms":"bad","terminate":null}"#.to_owned();
    }
    let yielded =
        code_mode_spec::wait_yielding(&wait_null_input, std::time::Duration::from_millis(500));
    let yielded_val: Value = serde_json::from_str(&yielded).map_err(|e| e.to_string())?;
    if yielded_val.get("yield_time_ms").and_then(Value::as_u64) != Some(500) {
        return Err(format!(
            "wait_yielding did not replace null yield_time_ms: {yielded}"
        ));
    }
    stats.tool_checks += 1;

    let runtime_result = std::cell::RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, "audit_parity_exec"));
    let task: Task<'_> = Box::pin(async {
        let res = async {
            let mut crlf_turn = concat!(
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"CRLF ok\"}\r\n\r\n",
                "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"CRLF ok\"}]}}\r\n\r\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-6.2-astra\",\"status\":\"completed\",\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\r\n\r\n",
            ).to_owned();
            if mutation == AuditParityMutation::PiCrlfSse {
                crlf_turn =
                    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"cut\"}\r\n"
                        .to_owned();
            }
            let crlf_sender = Arc::new(ScriptedSender::new(vec![crlf_turn]));
            let kv = SimSql::open(seed, clock);
            let store = nanocode::session_store(kv.store()).map_err(|e| e.to_string())?;
            let pi_harness = PiHarness::new()
                .openai(ep.clone())
                .sender(crlf_sender)
                .workspace("/workspace");
            let runtime = nanocode::Nanocode::builder()
                .runner_management(false)
                .durability(store)
                .pi(pi_harness)
                .for_backend::<nanocode::pi::Pi>()
                .model("gpt-6.2-astra".to_owned())
                .workspace("/workspace")
                .build()
                .map_err(|e| e.to_string())?;
            let (agent, _events) = runtime
                .spawn()
                .thinking(Thinking::High)
                .build()
                .await
                .map_err(|e| e.to_string())?;
            let turn = agent.prompt("test crlf").await.map_err(|e| e.to_string())?;
            let result = turn.result().await.map_err(|e| e.to_string())?;
            let _ = agent.shutdown().await;
            if result.final_message != "CRLF ok" {
                return Err(format!("Pi CRLF SSE failed: {:?}", result.final_message));
            }

            let bad_json_turn_1 = if mutation == AuditParityMutation::PiMalformedToolJson {
                concat!(
                    "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"c_bad\",\"name\":\"read\",\"arguments\":\"{}\"}}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-6.2-astra\",\"status\":\"completed\",\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\n\n",
                ).to_owned()
            } else {
                concat!(
                    "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"c_bad\",\"name\":\"read\",\"arguments\":\"{\\\"path\\\": broken\"}}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-6.2-astra\",\"status\":\"completed\",\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\n\n",
                ).to_owned()
            };
            let bad_json_turn_2 = concat!(
                "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"recovered\"}]}}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-6.2-astra\",\"status\":\"completed\",\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\n\n",
            ).to_owned();
            let bad_sender = Arc::new(ScriptedSender::new(vec![bad_json_turn_1, bad_json_turn_2]));
            let kv2 = SimSql::open(seed + 100, clock);
            let store2 = nanocode::session_store(kv2.store()).map_err(|e| e.to_string())?;
            let runtime2 = nanocode::Nanocode::builder()
                .runner_management(false)
                .durability(store2)
                .pi(PiHarness::new()
                    .openai(ep.clone())
                    .sender(bad_sender.clone())
                    .workspace("/workspace"))
                .for_backend::<nanocode::pi::Pi>()
                .model("gpt-6.2-astra".to_owned())
                .workspace("/workspace")
                .build()
                .map_err(|e| e.to_string())?;
            let (agent2, _ev2) = runtime2.spawn().build().await.map_err(|e| e.to_string())?;
            let t2 = agent2.prompt("bad json").await.map_err(|e| e.to_string())?;
            let _ = t2.result().await.map_err(|e| e.to_string())?;
            let _ = agent2.shutdown().await;
            let captured2 = bad_sender.captured();
            if captured2.len() < 2
                || !captured2[1].contains("Malformed JSON arguments")
                || !captured2[1].contains(UNPARSED_TOOL_ARGUMENTS_KEY)
            {
                return Err(format!(
                    "Pi malformed tool JSON did not feed back parse error: {:?}",
                    captured2.get(1)
                ));
            }

            let refusal_turn = if mutation == AuditParityMutation::PiBadStopReason {
                concat!(
                    "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-6.2-astra\",\"status\":\"completed\",\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\n\n",
                ).to_owned()
            } else {
                concat!(
                    "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"refusal\",\"refusal\":\"cannot comply\"}]}}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-6.2-astra\",\"status\":\"completed\",\"usage\":{\"input_tokens\":10,\"output_tokens\":2}}}\n\n",
                ).to_owned()
            };
            let ref_sender = Arc::new(ScriptedSender::new(vec![refusal_turn]));
            let kv3 = SimSql::open(seed + 200, clock);
            let store3 = nanocode::session_store(kv3.store()).map_err(|e| e.to_string())?;
            let runtime3 = nanocode::Nanocode::builder()
                .runner_management(false)
                .durability(store3)
                .pi(PiHarness::new()
                    .openai(ep.clone())
                    .sender(ref_sender)
                    .workspace("/workspace"))
                .for_backend::<nanocode::pi::Pi>()
                .model("gpt-6.2-astra".to_owned())
                .workspace("/workspace")
                .build()
                .map_err(|e| e.to_string())?;
            let (agent3, _ev3) = runtime3.spawn().build().await.map_err(|e| e.to_string())?;
            let t3 = agent3.prompt("refusal").await.map_err(|e| e.to_string())?;
            let r3 = t3.result().await;
            let _ = agent3.shutdown().await;
            if r3.is_ok() {
                return Err("Pi refusal response unexpectedly succeeded".to_owned());
            }

            let bash_out = pi_bash::run(
                &BigOutputShell,
                &ReadOnlyFiles,
                Path::new("/workspace"),
                None,
                "pi",
                &json!({"command": "seq 1 2500"}),
            )
            .await
            .map_err(|e| e.to_string())?;
            let bash_out = if mutation == AuditParityMutation::PiBashFailedSpill {
                format!("{bash_out} Full output: /tmp/pi-bash-fake.log")
            } else {
                bash_out
            };
            if bash_out.contains("Full output: /tmp/") || !bash_out.contains("could not be saved") {
                return Err(format!(
                    "Pi bash failed spill claimed fake file path: {bash_out}"
                ));
            }

            let cells = Arc::new(LocalCells::new());
            let host_arc: Arc<dyn CodeModeHost> = cells;
            let is_quiet = if mutation == AuditParityMutation::ArcQuietAndImageDetail {
                false
            } else {
                host_arc.quiet("sess-idle")
            };
            if !is_quiet {
                return Err(
                    "Arc<dyn CodeModeHost>::quiet returned false for idle LocalCells".to_owned(),
                );
            }

            let tool = Arc::new(
                FunctionTool::new(
                    "img_tool",
                    "Returns an original-detail image",
                    json!({"type": "object", "properties": {}}),
                    Arc::new(ParallelImageHandler),
                )
                .parallel_tool_calls(true)
                .content_results(true),
            );
            let emb = EmbeddedToolRuntime::new("/workspace", vec![tool.clone()]);
            if !emb.supports_parallel_tool_calls("img_tool") {
                return Err(
                    "EmbeddedToolRuntime::supports_parallel_tool_calls returned false for parallel tool"
                        .to_owned(),
                );
            }
            let raw =
                serde_json::value::RawValue::from_string("{}".to_owned()).map_err(|e| e.to_string())?;
            let out = Tool::execute(
                tool.as_ref(),
                ToolInput::Function(raw),
                ToolContext::new("m", "s", "c", &[], 0),
            )
            .await
            .map_err(|e| e.to_string())?;
            let structured = out
                .into_wire()
                .map_err(|e| e.to_string())?
                .structured_result
                .ok_or_else(|| "missing structured_result".to_owned())?;
            let parsed: Value = serde_json::from_str(structured.get()).map_err(|e| e.to_string())?;
            let detail = parsed
                .pointer("/content/0/_meta/codex~1imageDetail")
                .and_then(Value::as_str);
            if detail != Some("original") {
                return Err(format!("FunctionTool dropped ImageDetail in _meta: {parsed}"));
            }

            Ok::<_, String>(())
        }
        .await;
        runtime_result.replace(Some(res));
    });
    let ended = executor.run(vec![task], Some(clock.now_ns() + 30_000_000_000));
    while !host::spawned().is_empty() {}
    runtime_result
        .into_inner()
        .ok_or_else(|| format!("audit_parity async task did not finish (ended={ended:?})"))??;

    stats.wire_checks += 3;
    stats.tool_checks += 2;
    stats.runtime_checks += 3;
    digest = fnv(digest, b"audit_parity_v1");

    Ok((digest, stats))
}

pub fn judge(
    seed: u64,
    mutation: AuditParityMutation,
    twice: bool,
    verbose: bool,
    totals: &mut AuditParityStats,
) -> Option<String> {
    let first = run_checks(seed, mutation);
    match first {
        Ok((digest, stats)) => {
            totals.add(&stats);
            if verbose {
                println!("seed {seed} digest {digest:016x} audit_parity stats={stats:?}");
            }
            if !twice {
                return None;
            }
            match run_checks(seed, mutation) {
                Ok((second_digest, _)) if second_digest == digest => None,
                Ok((second_digest, _)) => Some(format!(
                    "audit_parity :: nondeterminism: digest {digest:016x} then {second_digest:016x}"
                )),
                Err(error) => Some(format!("audit_parity :: {error}")),
            }
        }
        Err(error) => Some(format!("audit_parity :: {error}")),
    }
}

pub fn replay(seed: u64, mutation: AuditParityMutation) -> String {
    let mut command = format!("nanocode-sim --scenario audit_parity --seed {seed}");
    if mutation != AuditParityMutation::None {
        command.push_str(" --mutation ");
        command.push_str(mutation.name());
    }
    command
}

pub fn report(
    seeds: &Range<u64>,
    passed: u64,
    failed: u64,
    twice: bool,
    mutation: AuditParityMutation,
    totals: &AuditParityStats,
) -> ExitCode {
    println!(
        "RESULT seeds={}..{} scenario=audit_parity mutation={} passed={passed} failed={failed} twice={twice} stats={totals:?}",
        seeds.start,
        seeds.end,
        mutation.name()
    );
    match mutation {
        AuditParityMutation::None if failed == 0 => ExitCode::SUCCESS,
        AuditParityMutation::None => ExitCode::FAILURE,
        _ if failed > 0 => {
            println!("MUTATION {} caught by {failed} seeds", mutation.name());
            ExitCode::SUCCESS
        }
        _ => {
            println!("MUTATION {} NOT caught", mutation.name());
            ExitCode::FAILURE
        }
    }
}
