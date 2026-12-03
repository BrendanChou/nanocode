use nanocode_agent_core::events::{AgentEventKind, AgentEventPublisher};
use nanocode_backend_antigravity_client::Json;
use nanocode_backend_antigravity_tools::READ_FILE_CLAUDE;
use nanocode_tool_host::contract::{ToolOutputBody, ToolOutputContent};
use nanocode_tool_host::embedded::{
    CodeModeExecution, CodeModeObserver, CodeModeUpdate, OwnedToolContext,
};
use nanocode_tool_host::runtime::ToolRuntime;
use nanocode_tool_host::{CodeModeToolPolicy, ToolContext, ToolDefinition, ToolInput, Tools};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

const HAND_RETRY: Duration = Duration::from_secs(2);

pub struct NanoTools {
    runtime: ToolRuntime,
    session: String,
    routes: BTreeMap<String, Route>,
    builtins: BTreeSet<String>,
    policies: Vec<Arc<dyn CodeModeToolPolicy>>,
    hold: Duration,
    pub declarations: Vec<String>,
}

pub struct Notices {
    pub notices: Vec<String>,
    pub busy: bool,
    pub unavailable: bool,
}

pub(crate) struct Called {
    pub(crate) result: std::result::Result<String, String>,
    pub(crate) load: u8,
}

pub(crate) const BATCHED: u8 = 2;

pub(crate) fn passive_tool(name: &str, args: &Value) -> bool {
    match name {
        "schedule" => true,
        "manage_task" => args.get("Action").and_then(Value::as_str) != Some("list"),
        _ => false,
    }
}

fn counted(name: &str, args: &Value) -> bool {
    !passive_tool(name, args)
        || crate::sim::mutated(crate::sim::Mutation::CodeModeNestedPassiveCounted)
}

fn completed(execution: Option<&CodeModeExecution>) -> (u32, u32) {
    let calls = execution.map_or(&[][..], |execution| execution.nested_calls.as_slice());
    calls.iter().fold((0_u32, 0_u32), |(total, active), call| {
        (
            total.saturating_add(1),
            active.saturating_add(u32::from(counted(&call.name, &call.input))),
        )
    })
}

fn cell_load(
    waited: bool,
    execution: Option<&CodeModeExecution>,
    observed: Option<(u32, u32)>,
) -> u8 {
    if crate::sim::mutated(crate::sim::Mutation::CodeModeStreakIgnored) {
        return 0;
    }
    let running = execution
        .and_then(|execution| execution.cell.as_ref())
        .is_some_and(|cell| cell.running);
    let (total, active) = observed.unwrap_or_else(|| completed(execution));
    let pending =
        (waited || running) && !crate::sim::mutated(crate::sim::Mutation::CodeModeWaitCounted);
    if pending {
        return match active >= u32::from(BATCHED) {
            true => BATCHED,
            false => 0,
        };
    }
    if total == 0 || crate::sim::mutated(crate::sim::Mutation::CodeModeBatchUncounted) {
        return 1;
    }
    u8::try_from(active.min(u32::from(BATCHED))).unwrap_or(BATCHED)
}

#[derive(Clone)]
enum Route {
    Function(String),
    Exec,
    Wait,
}

struct Observer<'a> {
    events: &'a AgentEventPublisher,
    parent_call_id: &'a str,
    model_call_index: u64,
    total: u32,
    active: u32,
}

impl<'a> Observer<'a> {
    fn parent<'b>(&self, call_id: &'b str) -> &'b str
    where
        'a: 'b,
    {
        call_id
            .rsplit_once("/code-")
            .map_or(self.parent_call_id, |(parent, _)| parent)
    }
}

impl CodeModeObserver for Observer<'_> {
    fn update(&mut self, update: CodeModeUpdate<'_>) {
        match update {
            CodeModeUpdate::NestedCallStarted {
                call_id,
                name,
                input,
            } => {
                self.total = self.total.saturating_add(1);
                if counted(name, input) {
                    self.active = self.active.saturating_add(1);
                }
                let parent = self.parent(call_id);
                crate::driver::emit(
                    self.events,
                    AgentEventKind::ToolCall,
                    json!({
                        "call_id": call_id,
                        "parent_call_id": parent,
                        "tool": name,
                        "arguments": input,
                        "model_call_index": self.model_call_index,
                    }),
                );
            }
            CodeModeUpdate::NestedCallCompleted(call) => {
                let mut payload = json!({
                    "call_id": call.call_id,
                    "tool": call.name,
                    "status": if call.success { "completed" } else { "failed" },
                    "duration_ns": call.duration_ns,
                    "started_after_ns": call.started_after_ns,
                    "result": call.output,
                });
                if !crate::sim::mutated(crate::sim::Mutation::NestedResultUnparented) {
                    payload["parent_call_id"] = json!(self.parent(&call.call_id));
                }
                if !call.structured_result.is_null() {
                    payload["structured_result"] = call.structured_result.clone();
                }
                crate::driver::emit(self.events, AgentEventKind::ToolResult, payload);
            }
            CodeModeUpdate::Notification(notification) => {
                crate::driver::emit(
                    self.events,
                    AgentEventKind::ToolNotification,
                    json!({
                        "call_id": notification.call_id,
                        "text": notification.text,
                    }),
                );
            }
        }
    }
}

enum Builtin {
    Pinned(&'static str),
    Wrapped,
}

fn builtin(
    name: &str,
    description: &str,
    parameters: &Value,
    claude_read_file: bool,
) -> Option<Builtin> {
    let pinned = nanocode_backend_antigravity_tools::declaration(name)?;
    let parsed: Value = serde_json::from_str(pinned).ok()?;
    if parsed["description"].as_str() != Some(description) {
        return None;
    }
    if crate::tools::normalize_schema(parsed["parameters"].clone()) != *parameters {
        return Some(Builtin::Wrapped);
    }
    Some(Builtin::Pinned(
        match name == "read_file" && claude_read_file {
            true => READ_FILE_CLAUDE.trim_end(),
            false => pinned,
        },
    ))
}

fn declaration(name: &str, description: &str, schema: Value) -> String {
    Json::object([
        ("name", Json::str(name)),
        ("description", Json::str(description)),
        ("parametersJsonSchema", Json::sorted(&schema)),
    ])
    .encode()
}

fn exec_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "code": {"type": "string", "description": "JavaScript source to evaluate."},
            "yield_time_ms": {"type": "number", "description": "How long to wait before a script that is still running yields."},
            "max_output_tokens": {"type": "number", "description": "Token budget for this call's direct results."}
        },
        "required": ["code"]
    })
}

impl NanoTools {
    pub fn new(runtime: ToolRuntime, tools: &Tools, session: &str, claude_read_file: bool) -> Self {
        let mut routes = BTreeMap::new();
        let mut builtins = BTreeSet::new();
        let mut declarations = Vec::new();
        let mut add = |name: String, declared: String, route: Route| {
            if routes.contains_key(&name) {
                return;
            }
            declarations.push(declared);
            routes.insert(name, route);
        };
        for definition in flatten(runtime.model_specs(session)) {
            match definition {
                ToolDefinition::Function {
                    name,
                    description,
                    parameters,
                    ..
                } => {
                    let schema =
                        serde_json::to_value(&parameters).unwrap_or(json!({"type": "object"}));
                    let found = builtin(&name, &description, &schema, claude_read_file);
                    if found.is_some() {
                        builtins.insert(name.to_string());
                    }
                    let declared = match found {
                        Some(Builtin::Pinned(pinned)) => pinned.to_owned(),
                        Some(Builtin::Wrapped) | None => declaration(&name, &description, schema),
                    };
                    let route = match &*name {
                        "wait" => Route::Wait,
                        _ => Route::Function(name.to_string()),
                    };
                    add(name.to_string(), declared, route);
                }
                ToolDefinition::Custom {
                    name, description, ..
                } => {
                    let declared = declaration(&name, &description, exec_schema());
                    add(name.to_string(), declared, Route::Exec);
                }
                _ => {}
            }
        }
        Self {
            runtime,
            session: session.to_owned(),
            routes,
            builtins,
            policies: tools.code_mode_policies(),
            hold: tools
                .cell_yield()
                .filter(|hold| !hold.is_zero())
                .unwrap_or(nanocode_tool_host::code_mode_spec::DEFAULT_YIELD),
            declarations,
        }
    }

    pub fn handles(&self, name: &str) -> bool {
        self.routes.contains_key(name)
    }

    pub fn is_code_mode(&self, name: &str) -> bool {
        matches!(self.routes.get(name), Some(Route::Exec | Route::Wait))
    }

    pub(crate) fn is_wait(&self, name: &str) -> bool {
        matches!(self.routes.get(name), Some(Route::Wait))
    }

    pub(crate) async fn call(
        &self,
        name: &str,
        args: &Value,
        context: ToolContext<'_>,
        events: &AgentEventPublisher,
        model_call_index: u64,
    ) -> Called {
        let mut observer = Observer {
            events,
            parent_call_id: context.call_id(),
            model_call_index,
            total: 0,
            active: 0,
        };
        let direct = u8::from(!passive_tool(name, args));
        let Some(route) = self.routes.get(name) else {
            return Called {
                result: Err(format!("unknown tool {name:?}")),
                load: direct,
            };
        };
        let execution = match route {
            Route::Function(target) => {
                return Called {
                    result: self.function(target, args, context).await,
                    load: direct,
                };
            }
            Route::Exec => self.exec(args, context, &mut observer).await,
            Route::Wait => self
                .runtime
                .wait_for_code_with_updates(&args.to_string(), context, &mut observer)
                .await
                .map_err(|error| error.to_string()),
        };
        let observed = Some((observer.total, observer.active));
        let load = cell_load(
            matches!(route, Route::Wait),
            execution.as_ref().ok(),
            observed,
        );
        Called {
            result: execution.and_then(rendered),
            load,
        }
    }

    async fn exec(
        &self,
        args: &Value,
        context: ToolContext<'_>,
        observer: &mut Observer<'_>,
    ) -> std::result::Result<CodeModeExecution, String> {
        let source = args.get("code").and_then(Value::as_str).unwrap_or_default();
        let code = nanocode_tool_host::code_mode::source_with_options(
            source,
            args.get("yield_time_ms"),
            args.get("max_output_tokens"),
        )?;
        self.runtime
            .execute_code_owned_with_updates(
                &code,
                OwnedToolContext::from_context(context),
                observer,
            )
            .await
            .map_err(|error| error.to_string())
    }

    async fn function(
        &self,
        target: &str,
        args: &Value,
        context: ToolContext<'_>,
    ) -> std::result::Result<String, String> {
        let raw = serde_json::value::to_raw_value(args).map_err(|error| error.to_string())?;
        let output = self
            .runtime
            .execute_tool(target, ToolInput::Function(raw), context)
            .await
            .map_err(|error| error.to_string())?;
        let text = body_text(&output.output);
        match output.success {
            true => Ok(text),
            false => Err(text),
        }
    }
}

impl NanoTools {
    pub fn begin_turn(&self) {
        self.runtime.control().begin_turn();
    }

    pub async fn cancel_turn(&self) {
        self.runtime.control().cancel_turn().await;
    }

    pub async fn shutdown(&self) {
        self.runtime.control().cancel().await;
        if !crate::sim::mutated(crate::sim::Mutation::CloseSkipped) {
            self.runtime.close_session(&self.session).await;
        }
    }

    pub fn is_builtin(&self, name: &str) -> bool {
        self.builtins.contains(name)
    }

    pub async fn notices(&self, wait: bool) -> Notices {
        let (mut notices, mut busy) = self.local();
        if wait && notices.is_empty() && busy {
            let waits = self
                .policies
                .iter()
                .map(|policy| policy.session_notice(&self.session))
                .collect::<Vec<_>>();
            nanocode_sync::select! {
                _ = nanocode_sync::future::select_all(waits) => {}
                () = nanocode_platform::sleep(self.hold) => {}
            }
            (notices, busy) = self.local();
        }
        let hold = match wait && notices.is_empty() && !busy {
            true => self.hold,
            false => Duration::ZERO,
        };
        let unavailable = match self.runtime.hand_notices(&self.session, hold).await {
            Ok(hand) => {
                notices.extend(hand.notices);
                busy |= hand.busy;
                false
            }
            Err(_) => {
                if wait {
                    nanocode_platform::sleep(self.hold.min(HAND_RETRY)).await;
                }
                true
            }
        };
        Notices {
            notices,
            busy: busy && !crate::sim::mutated(crate::sim::Mutation::BusyIgnored),
            unavailable,
        }
    }

    fn local(&self) -> (Vec<String>, bool) {
        let notices = self
            .policies
            .iter()
            .flat_map(|policy| policy.session_notices(&self.session))
            .collect();
        let busy = self
            .policies
            .iter()
            .any(|policy| policy.session_busy(&self.session));
        (notices, busy)
    }

    pub async fn abandon(
        &self,
        call_id: &str,
    ) -> std::result::Result<Option<nanocode_tool_host::ToolOutput>, String> {
        self.runtime.abandon(call_id).await
    }

    pub(crate) async fn recover(
        &self,
        name: &str,
        args: &Value,
        context: ToolContext<'_>,
    ) -> Option<Called> {
        let route = self.routes.get(name)?;
        match route {
            Route::Exec | Route::Wait => {
                let execution = self.runtime.recover_code(context).await.ok()??;
                let load = cell_load(matches!(route, Route::Wait), Some(&execution), None);
                Some(Called {
                    result: rendered(execution),
                    load,
                })
            }
            Route::Function(target) => {
                let output = self.runtime.recover_tool(target, context).await?;
                let text = body_text(&output.output);
                Some(Called {
                    result: match output.success {
                        true => Ok(text),
                        false => Err(text),
                    },
                    load: u8::from(!passive_tool(name, args)),
                })
            }
        }
    }
}

fn flatten(definitions: Vec<ToolDefinition>) -> Vec<ToolDefinition> {
    let mut flat = Vec::new();
    for definition in definitions {
        match definition {
            ToolDefinition::Namespace {
                name: namespace,
                tools,
                ..
            } => {
                for mut tool in tools {
                    match &mut tool {
                        ToolDefinition::Function { name, .. }
                        | ToolDefinition::Custom { name, .. } => {
                            *name = format!("{namespace}__{name}").into();
                        }
                        _ => continue,
                    }
                    flat.push(tool);
                }
            }
            definition => flat.push(definition),
        }
    }
    flat
}

fn rendered(execution: CodeModeExecution) -> std::result::Result<String, String> {
    let text = std::iter::once(body_text(&execution.output))
        .chain(
            execution
                .notifications
                .into_iter()
                .map(|notification| notification.text),
        )
        .collect::<Vec<_>>()
        .join("\n\n");
    match execution.success {
        true => Ok(text),
        false => Err(text),
    }
}

pub(crate) fn body_text(body: &ToolOutputBody) -> String {
    match body {
        ToolOutputBody::Text(text) => text.clone(),
        ToolOutputBody::Content(items) => items
            .iter()
            .filter_map(|item| match item {
                ToolOutputContent::InputText { text } => Some(text.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}
