use std::collections::BTreeMap;

use nanocode_gatelog::{Block, Status};
use nanocode_gates::{Decided, Extract, Extracted, Intended, Messages, Summarized, Used};
use nanocode_tool_host::{ToolOutput, contract::ToolOutputWire};
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::value::RawValue;

use crate::ToolResultContent;

const SESSION: [&str; 2] = ["template", "rendering"];
const COMPACTION: [&str; 2] = ["compacting", "compacted"];
const NUMBERED: char = '\t';
const LINE: char = '\n';

pub struct ClaudeExtract {
    messages: Messages,
}

impl ClaudeExtract {
    #[must_use]
    pub const fn new(tools: Vec<String>) -> Self {
        Self {
            messages: Messages::new(tools),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Tagged {
    Unit(String),
    Variant(BTreeMap<String, IgnoredAny>),
}

#[derive(Deserialize)]
struct StatusOnly {
    success: bool,
}

fn decided_tag(tag: &str) -> Decided {
    if SESSION.contains(&tag) {
        Decided::Template
    } else if COMPACTION.contains(&tag) {
        Decided::Compaction
    } else {
        Decided::Turn
    }
}

fn result_status(raw: &str) -> Result<Status, String> {
    if raw.ends_with(r#","success":true}"#) || raw == r#"{"success":true}"# {
        return Ok(Status::Ok);
    }
    if raw.ends_with(r#","success":false}"#) || raw == r#"{"success":false}"# {
        return Ok(Status::Error);
    }
    let wire: StatusOnly = serde_json::from_str(raw).map_err(|error| error.to_string())?;
    Ok(if wire.success {
        Status::Ok
    } else {
        Status::Error
    })
}

fn written(output: ToolOutput) -> Result<Box<RawValue>, String> {
    let reply = crate::claude_tools::tool_reply(output)?;
    let wire = super::tool_output(&reply.content, reply.is_error, reply.metadata.as_ref())
        .map_err(|error| error.to_string())?;
    serde_json::value::to_raw_value(&wire).map_err(|error| error.to_string())
}

fn numbered(file: &str) -> String {
    file.split(LINE)
        .enumerate()
        .map(|(index, line)| format!("{}{NUMBERED}{line}", index + 1))
        .collect::<Vec<_>>()
        .join("\n")
}

fn unnumbered(text: &str) -> Option<String> {
    let lines = text
        .split(LINE)
        .enumerate()
        .map(|(index, line)| {
            let (number, line) = line.split_once(NUMBERED)?;
            (number.parse::<usize>().ok()? == index + 1).then_some(line)
        })
        .collect::<Option<Vec<_>>>()?;
    Some(lines.join("\n"))
}

fn viewed(status: Status, file: &str) -> Result<Box<RawValue>, String> {
    let wire = super::tool_output(
        &ToolResultContent::Text(numbered(file)),
        status == Status::Error,
        None,
    )
    .map_err(|error| error.to_string())?;
    serde_json::value::to_raw_value(&wire).map_err(|error| error.to_string())
}

impl Extract for ClaudeExtract {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        self.messages.blocks(response)
    }

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String> {
        self.messages.response(blocks)
    }

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended> {
        self.messages.intended(blocks, block)
    }

    fn native(&self, blocks: &[Block], block: usize) -> Option<Used> {
        self.messages.native(blocks, block)
    }

    fn tools(&self) -> Option<&[String]> {
        self.messages.tools()
    }

    fn unlisted(&self, id: &str, tool: &str, input: &[u8]) -> Result<Block, String> {
        self.messages.unlisted(id, tool, input)
    }

    fn unlisted_arguments(&self, native: &[u8]) -> Result<Vec<u8>, String> {
        self.messages.unlisted_arguments(native)
    }

    fn result(&self, output: &RawValue) -> Result<(Status, Vec<u8>), String> {
        let status = result_status(output.get())?;
        Ok((status, output.get().as_bytes().to_vec()))
    }

    fn result_bytes<'a>(
        &self,
        output: &'a RawValue,
    ) -> Result<(Status, std::borrow::Cow<'a, [u8]>), String> {
        let status = result_status(output.get())?;
        Ok((status, std::borrow::Cow::Borrowed(output.get().as_bytes())))
    }

    fn content(&self, output: &RawValue) -> Option<(Status, Vec<u8>)> {
        let raw = output.get();
        if raw.starts_with(r#"{"output":""#) {
            if !raw.starts_with(r#"{"output":"1\t"#) {
                return None;
            }
        } else if !raw.contains(r#""output":"1\t"#) {
            return None;
        }
        let wire: ToolOutputWire = serde_json::from_str(output.get()).ok()?;
        let status = if wire.success {
            Status::Ok
        } else {
            Status::Error
        };
        let reply = crate::claude_tools::tool_reply(ToolOutput::from_wire(wire).ok()?).ok()?;
        let ToolResultContent::Text(text) = &reply.content else {
            return None;
        };
        let file = unnumbered(text)?;
        let rebuilt = viewed(status, &file).ok()?;
        (rebuilt.get() == output.get()).then(|| (status, file.into_bytes()))
    }

    fn contained(&self, status: Status, bytes: &[u8]) -> Result<Box<RawValue>, String> {
        let file = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
        viewed(status, file)
    }

    fn recovered(&self, output: &ToolOutput) -> Option<Box<RawValue>> {
        let structured = serde_json::value::to_raw_value(&output.structured_result()).ok()?;
        let owned = ToolOutput::from_wire(ToolOutputWire {
            output: output.output.clone(),
            success: output.success,
            structured_result: Some(structured),
            metadata: output.metadata.clone(),
            process_trace: output.process_trace().copied().map(Into::into),
        })
        .ok()?;
        written(owned).ok()
    }

    fn failed(&self, text: &str) -> Result<Box<RawValue>, String> {
        written(ToolOutput::error(text))
    }

    fn decided(&self, decision: &RawValue) -> Decided {
        let raw = decision.get().trim_start();
        if let Some(rest) = raw.strip_prefix('"')
            && let Some(end) = rest.find('"')
            && !rest.as_bytes()[..end].contains(&b'\\')
            && rest[end + 1..].trim().is_empty()
        {
            return decided_tag(&rest[..end]);
        }
        if let Some(rest) = raw.strip_prefix('{') {
            let rest = rest.trim_start();
            if let Some(key_rest) = rest.strip_prefix('"')
                && let Some(end) = key_rest.find('"')
                && !key_rest.as_bytes()[..end].contains(&b'\\')
                && key_rest[end + 1..].trim_start().starts_with(':')
            {
                let tag = &key_rest[..end];
                if SESSION.contains(&tag) || COMPACTION.contains(&tag) {
                    if let Ok(Tagged::Variant(variant)) = serde_json::from_str::<Tagged>(raw) {
                        if variant.len() != 1 {
                            return Decided::Template;
                        }
                    } else {
                        return Decided::Template;
                    }
                    return decided_tag(tag);
                }
            }
        }
        let tag = match serde_json::from_str::<Tagged>(raw) {
            Ok(Tagged::Unit(tag)) => tag,
            Ok(Tagged::Variant(variant)) if variant.len() == 1 => {
                variant.into_keys().next().unwrap_or_default()
            }
            Ok(Tagged::Variant(_)) | Err(_) => return Decided::Template,
        };
        decided_tag(&tag)
    }

    fn settled_call(&self, decision: &RawValue) -> Option<String> {
        self.messages.settled_call(decision)
    }

    fn compaction(&self, decision: &RawValue, response: &RawValue) -> Result<Vec<u8>, String> {
        self.messages.compaction(decision, response)
    }

    fn summary(&self, bytes: &[u8]) -> Result<Summarized, String> {
        self.messages.summary(bytes)
    }

    fn spliced(&self, decision: &serde_json::value::RawValue) -> Vec<serde_json::Value> {
        #[derive(Deserialize)]
        struct Splice {
            from: u32,
            to: u32,
            messages: Vec<serde_json::Value>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum Decision {
            Splice(Splice),
            #[serde(other)]
            Other,
        }
        let Ok(Decision::Splice(splice)) = serde_json::from_str::<Decision>(decision.get()) else {
            return Vec::new();
        };
        if splice.from != 0 || splice.to != 0 {
            return Vec::new();
        }
        let mut items = Vec::new();
        for message in &splice.messages {
            let Some(role) = message.get("role").and_then(|r| r.as_str()) else {
                continue;
            };
            let kind = match role {
                "user" => "user",
                "assistant" => "assistant",
                _ => continue,
            };
            let Some(content) = message.get("content") else {
                continue;
            };
            match content {
                serde_json::Value::String(s) => {
                    items.push(serde_json::json!({"kind": kind, "text": s}));
                }
                serde_json::Value::Array(blocks) => {
                    for block in blocks {
                        let block_type = block.get("type").and_then(|t| t.as_str());
                        match block_type {
                            Some("text") => {
                                if let Some(text) = block.get("text").and_then(|t| t.as_str()) {
                                    items.push(serde_json::json!({"kind": kind, "text": text}));
                                }
                            }
                            Some("thinking") => {
                                if let Some(text) = block.get("thinking").and_then(|t| t.as_str()) {
                                    if !text.is_empty() {
                                        items.push(
                                            serde_json::json!({"kind": "reasoning", "text": text}),
                                        );
                                    }
                                }
                            }
                            Some("tool_use") => {
                                let id = block.get("id").and_then(|v| v.as_str()).unwrap_or("");
                                let name = block.get("name").and_then(|v| v.as_str()).unwrap_or("");
                                let input = block
                                    .get("input")
                                    .map(|v| v.to_string())
                                    .unwrap_or_default();
                                items.push(serde_json::json!({
                                    "kind": "tool",
                                    "call_id": id,
                                    "name": name,
                                    "arguments": input,
                                }));
                            }
                            Some("tool_result") => {
                                let call_id = block
                                    .get("tool_use_id")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("");
                                let output = match block.get("content") {
                                    Some(serde_json::Value::String(s)) => s.clone(),
                                    Some(other) => other.to_string(),
                                    None => String::new(),
                                };
                                let is_error = block
                                    .get("is_error")
                                    .and_then(|v| v.as_bool())
                                    .unwrap_or(false);
                                items.push(serde_json::json!({
                                    "kind": "tool_result",
                                    "call_id": call_id,
                                    "output": output,
                                    "outcome": if is_error { "failed" } else { "completed" },
                                }));
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        items
    }
}
