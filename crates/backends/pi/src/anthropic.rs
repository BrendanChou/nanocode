use crate::types::{PiContent, PiMessage, PiModelResponse, PiToolSpec, PiUsage};
use nanocode_agent_core::events::{AgentEventKind, AgentEventPublisher};
use nanocode_agent_core::{NanocodeError, Result, Thinking};
use nanocode_backend_claude_client::{
    CacheControl, ClaudeClient, ClaudeToolSpec, ContentBlock, ContentDelta, Effort, Message,
    MessagesRequest, OutputConfig, RawInput, Role, StreamEvent, ToolDefinition, ToolResultContent,
};
use nanocode_sync::StreamExt;
use nanocode_types::events::EventPayload;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

const CLAUDE_CODE_IDENTITY: &str = "You are Claude Code, Anthropic's official CLI for Claude.";

#[must_use]
pub fn to_claude_code_name(name: &str) -> String {
    match name.to_ascii_lowercase().as_str() {
        "read" => "Read".to_owned(),
        "write" => "Write".to_owned(),
        "edit" => "Edit".to_owned(),
        "bash" => "Bash".to_owned(),
        "grep" => "Grep".to_owned(),
        "glob" => "Glob".to_owned(),
        "askuserquestion" => "AskUserQuestion".to_owned(),
        "webfetch" => "WebFetch".to_owned(),
        "websearch" => "WebSearch".to_owned(),
        _ => name.to_owned(),
    }
}

#[must_use]
pub fn from_claude_code_name(name: &str, tools: &[PiToolSpec]) -> String {
    let lower = name.to_ascii_lowercase();
    if let Some(found) = tools
        .iter()
        .find(|tool| tool.name.to_ascii_lowercase() == lower)
    {
        return found.name.clone();
    }
    name.to_owned()
}

fn normalize_tool_call_id(id: &str) -> String {
    let sanitized: String = id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    if sanitized.is_empty() {
        "tool_call".to_owned()
    } else {
        sanitized
    }
}

const fn map_effort(thinking: Thinking) -> Option<Effort> {
    match thinking {
        Thinking::None => None,
        Thinking::Low => Some(Effort::Low),
        Thinking::Medium => Some(Effort::Medium),
        Thinking::High => Some(Effort::High),
        Thinking::Xhigh => Some(Effort::Xhigh),
        Thinking::Max | Thinking::Ultra => Some(Effort::Max),
    }
}

#[must_use]
pub fn build_request(
    model: &str,
    system_prompt: &str,
    messages: &[PiMessage],
    tools: &[PiToolSpec],
    thinking: Thinking,
    max_tokens: u32,
    is_subscription: bool,
) -> MessagesRequest {
    let mut system_blocks: Vec<Value> = Vec::new();
    if is_subscription {
        system_blocks.push(json!({
            "type": "text",
            "text": CLAUDE_CODE_IDENTITY,
            "cache_control": { "type": "ephemeral" }
        }));
    }
    if !system_prompt.is_empty() {
        system_blocks.push(json!({
            "type": "text",
            "text": system_prompt,
            "cache_control": { "type": "ephemeral" }
        }));
    }

    let mut api_tools: Vec<ClaudeToolSpec> = Vec::with_capacity(tools.len());
    for (index, tool) in tools.iter().enumerate() {
        let wire_name = if is_subscription {
            to_claude_code_name(&tool.name)
        } else {
            tool.name.clone()
        };
        let input_schema = serde_json::from_value(tool.parameters.clone())
            .unwrap_or_else(|_| nanocode_types::responses::JsonSchema::from(json!({ "type": "object", "properties": {} })));
        let cache_control = if index + 1 == tools.len() {
            Some(CacheControl::ephemeral())
        } else {
            None
        };
        api_tools.push(ClaudeToolSpec::Client(ToolDefinition {
            name: wire_name,
            description: Arc::from(tool.description.as_str()),
            input_schema,
            cache_control,
            strict: None,
            defer_loading: false,
        }));
    }

    let mut wire_messages: Vec<Message> = Vec::new();
    let mut idx = 0usize;
    while idx < messages.len() {
        match &messages[idx] {
            PiMessage::User { content } => {
                let blocks = convert_user_blocks(content);
                if !blocks.is_empty() {
                    if let Some(last) = wire_messages.last_mut()
                        && matches!(last.role, Role::User)
                    {
                        last.content.extend(blocks);
                    } else {
                        wire_messages.push(Message {
                            role: Role::User,
                            content: blocks,
                            output_config: None,
                        });
                    }
                }
                idx += 1;
            }
            PiMessage::Assistant { content, .. } => {
                let blocks = convert_assistant_blocks(content, is_subscription);
                if !blocks.is_empty() {
                    wire_messages.push(Message {
                        role: Role::Assistant,
                        content: blocks,
                        output_config: None,
                    });
                }
                idx += 1;
            }
            PiMessage::ToolResult { .. } => {
                let mut result_blocks: Vec<ContentBlock> = Vec::new();
                while idx < messages.len() {
                    let PiMessage::ToolResult {
                        tool_call_id,
                        content,
                        is_error,
                        ..
                    } = &messages[idx]
                    else {
                        break;
                    };
                    let inner = convert_tool_result_content(content);
                    let mut extra = BTreeMap::new();
                    if *is_error {
                        extra.insert("is_error".to_owned(), Value::Bool(true));
                    }
                    result_blocks.push(ContentBlock::ToolResult {
                        tool_use_id: normalize_tool_call_id(tool_call_id),
                        content: inner,
                        is_error: Some(*is_error),
                        extra,
                    });
                    idx += 1;
                }
                if !result_blocks.is_empty() {
                    if let Some(last) = wire_messages.last_mut()
                        && matches!(last.role, Role::User)
                    {
                        last.content.extend(result_blocks);
                    } else {
                        wire_messages.push(Message::tool_results(result_blocks));
                    }
                }
            }
        }
    }

    if let Some(last_user) = wire_messages
        .iter_mut()
        .rev()
        .find(|msg| matches!(msg.role, Role::User))
        && let Some(last_block) = last_user.content.last_mut()
    {
        attach_ephemeral_cache(last_block);
    }

    let (thinking_param, output_config) = match map_effort(thinking) {
        Some(effort) => (
            Some(json!({ "type": "adaptive", "display": "summarized" })),
            Some(OutputConfig {
                effort: Some(effort),
                format: None,
            }),
        ),
        None => (Some(json!({ "type": "disabled" })), None),
    };

    MessagesRequest {
        model: model.to_owned(),
        max_tokens,
        cache_control: None,
        output_config,
        speed: None,
        tool_choice: None,
        thinking: thinking_param,
        context_management: None,
        compaction: None,
        diagnostics: None,
        system: (!system_blocks.is_empty()).then(|| Arc::new(Value::Array(system_blocks))),
        messages: wire_messages,
        container: None,
        tools: api_tools,
        effort_updates: false,
    }
}

fn attach_ephemeral_cache(block: &mut ContentBlock) {
    let marker = json!({ "type": "ephemeral" });
    match block {
        ContentBlock::Text { extra, .. }
        | ContentBlock::Image { extra, .. }
        | ContentBlock::ToolResult { extra, .. } => {
            extra.insert("cache_control".to_owned(), marker);
        }
        _ => {}
    }
}

fn convert_user_blocks(content: &[PiContent]) -> Vec<ContentBlock> {
    let mut blocks = Vec::new();
    for item in content {
        match item {
            PiContent::Text { text } => {
                if !text.is_empty() {
                    blocks.push(ContentBlock::text(text.clone()));
                }
            }
            PiContent::Image { mime_type, data } => {
                blocks.push(ContentBlock::Image {
                    source: json!({
                        "type": "base64",
                        "media_type": mime_type,
                        "data": data,
                    }),
                    extra: BTreeMap::new(),
                });
            }
            _ => {}
        }
    }
    blocks
}

fn convert_assistant_blocks(content: &[PiContent], is_subscription: bool) -> Vec<ContentBlock> {
    let mut blocks = Vec::new();
    for item in content {
        match item {
            PiContent::Text { text } => {
                if !text.is_empty() {
                    blocks.push(ContentBlock::text(text.clone()));
                }
            }
            PiContent::Thinking {
                thinking,
                signature,
            } => {
                if let Some(sig) = signature.as_deref().filter(|s| !s.is_empty()) {
                    blocks.push(ContentBlock::Thinking {
                        thinking: thinking.clone(),
                        signature: sig.to_owned(),
                        extra: BTreeMap::new(),
                    });
                } else if !thinking.is_empty() {
                    blocks.push(ContentBlock::text(thinking.clone()));
                }
            }
            PiContent::RedactedThinking { data } => {
                blocks.push(ContentBlock::RedactedThinking {
                    data: data.clone(),
                    extra: BTreeMap::new(),
                });
            }
            PiContent::ToolCall {
                id,
                name,
                arguments,
            } => {
                let wire_name = if is_subscription {
                    to_claude_code_name(name)
                } else {
                    name.clone()
                };
                let raw = RawInput::from_value(arguments);
                blocks.push(ContentBlock::ToolUse {
                    id: normalize_tool_call_id(id),
                    name: wire_name,
                    input: raw,
                    extra: BTreeMap::new(),
                });
            }
            _ => {}
        }
    }
    blocks
}

fn convert_tool_result_content(content: &[PiContent]) -> ToolResultContent {
    let has_image = content.iter().any(|c| matches!(c, PiContent::Image { .. }));
    if !has_image {
        let joined = content
            .iter()
            .filter_map(|c| match c {
                PiContent::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        return ToolResultContent::Text(joined);
    }
    let blocks: Vec<Value> = content
        .iter()
        .filter_map(|c| match c {
            PiContent::Text { text } => Some(json!({ "type": "text", "text": text })),
            PiContent::Image { mime_type, data } => Some(json!({
                "type": "image",
                "source": {
                    "type": "base64",
                    "media_type": mime_type,
                    "data": data,
                }
            })),
            _ => None,
        })
        .collect();
    ToolResultContent::Blocks(blocks)
}

enum InFlightBlock {
    Text(String),
    Thinking { text: String, signature: String },
    RedactedThinking(String),
    ToolUse {
        id: String,
        name: String,
        partial_json: String,
        initial: Value,
    },
    Other,
}

fn publish_json(events: &AgentEventPublisher, kind: AgentEventKind, payload: Value) {
    if let Ok(encoded) = EventPayload::encode(&payload) {
        let _ = events.publish_next(kind, encoded);
    }
}

pub async fn run_stream(
    client: &ClaudeClient,
    request: &MessagesRequest,
    tools: &[PiToolSpec],
    is_subscription: bool,
    events: &AgentEventPublisher,
) -> Result<PiModelResponse> {
    let mut stream = client
        .stream(request)
        .await
        .map_err(|error| NanocodeError::InvalidRequest(format!("Pi Anthropic request failed: {error}")))?;

    let mut blocks: BTreeMap<usize, InFlightBlock> = BTreeMap::new();
    let mut usage = PiUsage::default();
    let mut stop_reason: Option<String> = None;
    let mut reported_model: Option<String> = None;

    while let Some(item) = stream.next().await {
        let event = item
            .map_err(|error| NanocodeError::InvalidRequest(format!("Pi Anthropic stream failed: {error}")))?;
        match event {
            StreamEvent::MessageStart { message } => {
                reported_model = Some(message.model);
                usage.input_tokens = message.usage.input_tokens;
                usage.cached_input_tokens = message.usage.cache_read_input_tokens;
                usage.cache_write_input_tokens = message.usage.cache_creation_input_tokens;
                usage.output_tokens = message.usage.output_tokens;
            }
            StreamEvent::ContentBlockStart {
                index,
                content_block,
            } => {
                let slot = match content_block {
                    ContentBlock::Text { text, .. } => {
                        if !text.is_empty() {
                            publish_json(events, AgentEventKind::AssistantDelta, json!({ "delta": text }));
                        }
                        InFlightBlock::Text(text)
                    }
                    ContentBlock::Thinking {
                        thinking,
                        signature,
                        ..
                    } => {
                        if !thinking.is_empty() {
                            publish_json(
                                events,
                                AgentEventKind::ReasoningSummaryDelta,
                                json!({ "delta": thinking }),
                            );
                        }
                        InFlightBlock::Thinking {
                            text: thinking,
                            signature,
                        }
                    }
                    ContentBlock::RedactedThinking { data, .. } => {
                        InFlightBlock::RedactedThinking(data)
                    }
                    ContentBlock::ToolUse {
                        id, name, input, ..
                    } => {
                        let resolved_name = if is_subscription {
                            from_claude_code_name(&name, tools)
                        } else {
                            name
                        };
                        let initial = input.to_value();
                        InFlightBlock::ToolUse {
                            id,
                            name: resolved_name,
                            partial_json: String::new(),
                            initial,
                        }
                    }
                    _ => InFlightBlock::Other,
                };
                blocks.insert(index, slot);
            }
            StreamEvent::ContentBlockDelta { index, delta } => {
                if let Some(slot) = blocks.get_mut(&index) {
                    match (slot, delta) {
                        (InFlightBlock::Text(buf), ContentDelta::TextDelta { text }) => {
                            if !text.is_empty() {
                                publish_json(
                                    events,
                                    AgentEventKind::AssistantDelta,
                                    json!({ "delta": text }),
                                );
                            }
                            buf.push_str(&text);
                        }
                        (
                            InFlightBlock::Thinking { text, .. },
                            ContentDelta::ThinkingDelta { thinking },
                        ) => {
                            if !thinking.is_empty() {
                                publish_json(
                                    events,
                                    AgentEventKind::ReasoningSummaryDelta,
                                    json!({ "delta": thinking }),
                                );
                            }
                            text.push_str(&thinking);
                        }
                        (
                            InFlightBlock::Thinking { signature, .. },
                            ContentDelta::SignatureDelta { signature: sig },
                        ) => {
                            signature.push_str(&sig);
                        }
                        (
                            InFlightBlock::ToolUse { partial_json, .. },
                            ContentDelta::InputJsonDelta { partial_json: chunk },
                        ) => {
                            partial_json.push_str(&chunk);
                        }
                        _ => {}
                    }
                }
            }
            StreamEvent::MessageDelta { delta, usage: u } => {
                if let Some(reason) = delta.stop_reason {
                    stop_reason = Some(format!("{reason:?}"));
                }
                if let Some(v) = u.input_tokens {
                    usage.input_tokens = v;
                }
                if let Some(v) = u.cache_read_input_tokens {
                    usage.cached_input_tokens = v;
                }
                if let Some(v) = u.cache_creation_input_tokens {
                    usage.cache_write_input_tokens = v;
                }
                if let Some(v) = u.output_tokens {
                    usage.output_tokens = v;
                }
            }
            StreamEvent::Error { error } => {
                return Err(NanocodeError::InvalidRequest(format!(
                    "Pi Anthropic stream error ({}): {}",
                    error.kind, error.message
                )));
            }
            StreamEvent::ContentBlockStop { .. }
            | StreamEvent::MessageStop
            | StreamEvent::Ping
            | StreamEvent::Other => {}
        }
    }

    let mut content = Vec::with_capacity(blocks.len());
    for (_, slot) in blocks {
        match slot {
            InFlightBlock::Text(text) => {
                content.push(PiContent::Text { text });
            }
            InFlightBlock::Thinking { text, signature } => {
                content.push(PiContent::Thinking {
                    thinking: text,
                    signature: (!signature.is_empty()).then_some(signature),
                });
            }
            InFlightBlock::RedactedThinking(data) => {
                content.push(PiContent::RedactedThinking { data });
            }
            InFlightBlock::ToolUse {
                id,
                name,
                partial_json,
                initial,
            } => {
                let arguments = if partial_json.trim().is_empty() {
                    initial
                } else {
                    serde_json::from_str::<Value>(&partial_json).unwrap_or(initial)
                };
                content.push(PiContent::ToolCall {
                    id,
                    name,
                    arguments,
                });
            }
            InFlightBlock::Other => {}
        }
    }

    Ok(PiModelResponse {
        content,
        usage,
        stop_reason,
        reported_model,
    })
}
