use nanocode_gatelog::{Block, Status};
use nanocode_gates::{Decided, Extract, Extracted, Intended, Summarized, Used};
use nanocode_tool_host::{
    ToolOutput,
    contract::{ToolOutputBody, ToolOutputWire},
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::client::responses::ResponseItem;

const TOOL_SEARCH: &str = "tool_search";
const COMPACTING: &str = "compacting";

pub struct CodexExtract {
    stored: bool,
    tools: Vec<String>,
}

impl CodexExtract {
    #[must_use]
    pub const fn new(stored: bool, tools: Vec<String>) -> Self {
        Self { stored, tools }
    }

    fn tool(&self, name: &str) -> Option<u64> {
        self.tools
            .iter()
            .position(|known| known == name)
            .and_then(|index| u64::try_from(index).ok())
    }
}

#[derive(Deserialize)]
struct Read {
    id: String,
    output: Vec<Box<RawValue>>,
}

#[derive(Serialize)]
struct Written<'a> {
    id: &'a str,
    output: Vec<&'a RawValue>,
}

fn item(raw: &[u8]) -> Result<ResponseItem, String> {
    serde_json::from_slice(raw)
        .map_err(|error| format!("a Codex output item does not decode: {error}"))
}

fn called(item: &ResponseItem) -> Option<(&str, String)> {
    match item {
        ResponseItem::FunctionCall {
            name,
            namespace,
            call_id,
            ..
        }
        | ResponseItem::CustomToolCall {
            name,
            namespace,
            call_id,
            ..
        } => Some((
            call_id,
            crate::client::tower::qualified_tool_name(name, namespace.as_deref()),
        )),
        ResponseItem::ToolSearchCall {
            call_id: Some(call_id),
            execution,
            ..
        } if &**execution == "client" => Some((
            call_id,
            crate::client::tower::qualified_tool_name(TOOL_SEARCH, None),
        )),
        _ => None,
    }
}

fn wire(output: ToolOutputBody, success: bool) -> Result<Box<RawValue>, String> {
    serde_json::value::to_raw_value(&ToolOutputWire {
        output,
        success,
        structured_result: None,
        metadata: None,
        process_trace: None,
    })
    .map_err(|error| error.to_string())
}

const fn status(success: bool) -> Status {
    if success { Status::Ok } else { Status::Error }
}

fn raw(bytes: &[u8]) -> Result<&RawValue, String> {
    std::str::from_utf8(bytes)
        .map_err(|error| error.to_string())
        .and_then(|text| serde_json::from_str::<&RawValue>(text).map_err(|error| error.to_string()))
}

impl Extract for CodexExtract {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        let read: Read = serde_json::from_str(response.get())
            .map_err(|error| format!("a Codex response does not decode: {error}"))?;
        let mut cost = 0_u64;
        let mut blocks = Vec::with_capacity(read.output.len() + 1);
        blocks.push(Block::Retrieve(read.id.into_bytes()));
        for output in read.output {
            let bytes = output.get().as_bytes();
            let decoded = item(bytes)?;
            cost = cost.saturating_add(crate::client::session::estimate_item_tokens(&decoded));
            blocks.push(
                match called(&decoded).and_then(|(id, name)| Some((id, self.tool(&name)?))) {
                    Some((id, tool)) => Block::ToolUse {
                        id: id.to_owned(),
                        tool,
                        input: bytes.to_vec(),
                    },
                    None => Block::Native(bytes.to_vec()),
                },
            );
        }
        Ok(Extracted {
            blocks,
            cost,
            retrievable: self.stored,
        })
    }

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String> {
        let Some((Block::Retrieve(id), output)) = blocks.split_first() else {
            return Err("a Codex response starts with its response id".to_owned());
        };
        let id = std::str::from_utf8(id).map_err(|error| error.to_string())?;
        let output = output
            .iter()
            .map(|block| match block {
                Block::Native(bytes) | Block::ToolUse { input: bytes, .. } => raw(bytes),
                _ => Err("a Codex response holds only output items".to_owned()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        serde_json::value::to_raw_value(&Written { id, output }).map_err(|error| error.to_string())
    }

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended> {
        let Block::ToolUse { tool, .. } = blocks.get(block)? else {
            return None;
        };
        let provider = if crate::sim::mutated(crate::sim::Mutation::ExtractUnshifted) {
            block
        } else {
            block.checked_sub(1)?
        };
        Some(Intended {
            tool: self.tools.get(usize::try_from(*tool).ok()?)?.clone(),
            block: u32::try_from(provider).ok()?,
        })
    }

    fn tools(&self) -> Option<&[String]> {
        Some(&self.tools)
    }

    fn unlisted(&self, _id: &str, _tool: &str, input: &[u8]) -> Result<Block, String> {
        Ok(Block::Native(input.to_vec()))
    }

    fn arguments(&self, input: &[u8]) -> Result<Vec<u8>, String> {
        let called: serde_json::Value = serde_json::from_slice(input)
            .map_err(|error| format!("a Codex function call does not decode: {error}"))?;
        called["arguments"]
            .as_str()
            .or_else(|| called["input"].as_str())
            .map(|arguments| arguments.as_bytes().to_vec())
            .ok_or_else(|| "a Codex tool call holds neither arguments nor input".to_owned())
    }

    fn native(&self, blocks: &[Block], block: usize) -> Option<Used> {
        let Block::Native(bytes) = blocks.get(block)? else {
            return None;
        };
        let decoded = item(bytes).ok()?;
        let (id, tool) = called(&decoded)?;
        Some(Used {
            id: id.to_owned(),
            tool,
            block: u32::try_from(block.checked_sub(1)?).ok()?,
        })
    }

    fn result(&self, output: &RawValue) -> Result<(Status, Vec<u8>), String> {
        let read: ToolOutputWire =
            serde_json::from_str(output.get()).map_err(|error| error.to_string())?;
        Ok((status(read.success), output.get().as_bytes().to_vec()))
    }

    fn content(&self, output: &RawValue) -> Option<(Status, Vec<u8>)> {
        let read: ToolOutputWire = serde_json::from_str(output.get()).ok()?;
        let ToolOutputBody::Text(text) = read.output else {
            return None;
        };
        let held = status(read.success);
        let again = self.contained(held, text.as_bytes()).ok()?;
        (again.get() == output.get()).then(|| (held, text.into_bytes()))
    }

    fn contained(&self, status: Status, bytes: &[u8]) -> Result<Box<RawValue>, String> {
        let text = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
        wire(
            ToolOutputBody::Text(text.to_owned()),
            status != Status::Error,
        )
    }

    fn recovered(&self, output: &ToolOutput) -> Option<Box<RawValue>> {
        serde_json::value::to_raw_value(&ToolOutputWire {
            output: output.output.clone(),
            success: output.success,
            structured_result: None,
            metadata: output.metadata.clone(),
            process_trace: None,
        })
        .ok()
    }

    fn failed(&self, text: &str) -> Result<Box<RawValue>, String> {
        wire(ToolOutputBody::Text(text.to_owned()), false)
    }

    fn decided(&self, decision: &RawValue) -> Decided {
        match serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(decision.get()) {
            Ok(tagged)
                if tagged.len() == 1
                    && tagged.contains_key(COMPACTING)
                    && !crate::sim::mutated(crate::sim::Mutation::CompactionUnclassified) =>
            {
                Decided::Compaction
            }
            _ => Decided::Template,
        }
    }

    fn compaction(&self, decision: &RawValue, response: &RawValue) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&(decision, response)).map_err(|error| error.to_string())
    }

    fn summary(&self, bytes: &[u8]) -> Result<Summarized, String> {
        let (decision, response): (Box<RawValue>, Box<RawValue>) =
            serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        Ok(Summarized { decision, response })
    }
}
