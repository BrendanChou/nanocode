use std::borrow::Cow;

use nanocode_gatelog::{Block, Status};
use nanocode_gates::{Decided, Extract, Extracted, Intended, Summarized, Used};
use nanocode_tool_host::{
    contract::{ToolOutputBody, ToolOutputWire},
    ToolOutput,
};
use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde::ser::{SerializeMap, Serializer};
use serde::Serialize;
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

struct Fields<'a>(Vec<(Cow<'a, str>, &'a RawValue)>);

impl<'de> Deserialize<'de> for Fields<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldsVisitor;
        impl<'de> Visitor<'de> for FieldsVisitor {
            type Value = Fields<'de>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut fields = Vec::new();
                while let Some((name, value)) = map.next_entry::<Cow<'de, str>, &'de RawValue>()? {
                    fields.push((name, value));
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(FieldsVisitor)
    }
}

struct Envelope<'a>(&'a [(Cow<'a, str>, &'a RawValue)]);

impl Serialize for Envelope<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, value) in self.0 {
            map.serialize_entry(name.as_ref(), value)?;
        }
        map.end()
    }
}

struct WrittenEnvelope<'a> {
    envelope: Fields<'a>,
    output: Vec<&'a RawValue>,
}

impl Serialize for WrittenEnvelope<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.envelope.0.len() + 1))?;
        for (name, value) in &self.envelope.0 {
            if name.as_ref() != "output" {
                map.serialize_entry(name.as_ref(), value)?;
            }
        }
        map.serialize_entry("output", &self.output)?;
        map.end()
    }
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
    if success {
        Status::Ok
    } else {
        Status::Error
    }
}

fn raw(bytes: &[u8]) -> Result<&RawValue, String> {
    std::str::from_utf8(bytes)
        .map_err(|error| error.to_string())
        .and_then(|text| serde_json::from_str::<&RawValue>(text).map_err(|error| error.to_string()))
}

impl Extract for CodexExtract {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        let fields: Fields<'_> = serde_json::from_str(response.get())
            .map_err(|error| format!("a Codex response does not decode: {error}"))?;
        let mut id_raw: Option<&RawValue> = None;
        let mut output_raw: Option<&RawValue> = None;
        let mut envelope = Vec::with_capacity(fields.0.len());
        for (name, value) in fields.0 {
            match name.as_ref() {
                "output" => output_raw = Some(value),
                "id" => {
                    id_raw = Some(value);
                    envelope.push((name, value));
                }
                _ => envelope.push((name, value)),
            }
        }
        let id_raw = id_raw
            .ok_or_else(|| "a Codex response does not decode: missing field `id`".to_owned())?;
        let _: Cow<'_, str> = serde_json::from_str(id_raw.get())
            .map_err(|error| format!("a Codex response does not decode: {error}"))?;
        let output_raw = output_raw
            .ok_or_else(|| "a Codex response does not decode: missing field `output`".to_owned())?;
        let outputs: Vec<&RawValue> = serde_json::from_str(output_raw.get())
            .map_err(|error| format!("a Codex response does not decode: {error}"))?;
        let mut cost = 0_u64;
        let mut blocks = Vec::with_capacity(outputs.len() + 1);
        blocks.push(Block::Retrieve(
            serde_json::to_vec(&Envelope(&envelope)).map_err(|error| error.to_string())?,
        ));
        for output in outputs {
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
        let Some((Block::Retrieve(head), output)) = blocks.split_first() else {
            return Err("a Codex response starts with its response id".to_owned());
        };
        let output = output
            .iter()
            .map(|block| match block {
                Block::Native(bytes) | Block::ToolUse { input: bytes, .. } => raw(bytes),
                _ => Err("a Codex response holds only output items".to_owned()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if head.first() == Some(&b'{') {
            let envelope: Fields<'_> =
                serde_json::from_slice(head).map_err(|error| error.to_string())?;
            return serde_json::value::to_raw_value(&WrittenEnvelope { envelope, output })
                .map_err(|error| error.to_string());
        }
        let id = std::str::from_utf8(head).map_err(|error| error.to_string())?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_preserves_usage_model_and_status() {
        let extract = CodexExtract::new(false, vec!["exec".to_owned()]);
        let input = serde_json::json!({
            "id": "resp_123",
            "model": "gpt-5.4",
            "status": "completed",
            "usage": {
                "input_tokens": 1200,
                "output_tokens": 85,
                "total_tokens": 1285,
                "input_tokens_details": { "cached_tokens": 400 },
                "output_tokens_details": { "reasoning_tokens": 20 }
            },
            "output": [
                {
                    "type": "function_call",
                    "call_id": "call_1",
                    "name": "exec",
                    "arguments": r#"{"code":"1+1"}"#
                }
            ]
        });
        let raw_in = serde_json::value::to_raw_value(&input).expect("raw json");
        let extracted = extract.blocks(&raw_in).expect("blocks");
        assert_eq!(extracted.blocks.len(), 2);
        let intended = extract.intended(&extracted.blocks, 1).expect("intended");
        assert_eq!(intended.tool, "exec");
        assert_eq!(intended.block, 0);

        let rebuilt = extract.response(&extracted.blocks).expect("response");
        let parsed: serde_json::Value = serde_json::from_str(rebuilt.get()).expect("json");
        assert_eq!(parsed["id"], "resp_123");
        assert_eq!(parsed["model"], "gpt-5.4");
        assert_eq!(parsed["status"], "completed");
        assert_eq!(parsed["usage"]["input_tokens"], 1200);
        assert_eq!(parsed["usage"]["output_tokens"], 85);
        assert_eq!(
            parsed["usage"]["input_tokens_details"]["cached_tokens"],
            400
        );
        assert_eq!(
            parsed["usage"]["output_tokens_details"]["reasoning_tokens"],
            20
        );
        assert_eq!(parsed["output"][0]["call_id"], "call_1");
    }

    #[test]
    fn legacy_plain_id_retrieve_block_still_decodes() {
        let extract = CodexExtract::new(false, vec![]);
        let item_bytes = br#"{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi"}]}"#.to_vec();
        let blocks = vec![
            Block::Retrieve(b"resp_legacy".to_vec()),
            Block::Native(item_bytes),
        ];
        let rebuilt = extract.response(&blocks).expect("legacy response");
        let parsed: serde_json::Value = serde_json::from_str(rebuilt.get()).expect("json");
        assert_eq!(parsed["id"], "resp_legacy");
        assert_eq!(parsed["output"][0]["role"], "assistant");
    }
}
