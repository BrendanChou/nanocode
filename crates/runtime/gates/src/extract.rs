use std::borrow::Cow;

use nanocode_gatelog::{Block, Status};
use nanocode_tool_contracts::ToolOutput;
use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};
use serde_json::value::RawValue;
use serde_json::{Value, json};

pub struct Extracted {
    pub blocks: Vec<Block>,
    pub cost: u64,
    pub retrievable: bool,
}

pub struct Intended {
    pub tool: String,
    pub block: u32,
}

pub struct Used {
    pub id: String,
    pub tool: String,
    pub block: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decided {
    Template,
    Compaction,
    Turn,
}

pub struct Summarized {
    pub decision: Box<RawValue>,
    pub response: Box<RawValue>,
}

pub trait Extract: Send + Sync {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String>;

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String>;

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended>;

    fn native(&self, _blocks: &[Block], _block: usize) -> Option<Used> {
        None
    }

    fn tools(&self) -> Option<&[String]> {
        None
    }

    fn unlisted(&self, _id: &str, _tool: &str, _input: &[u8]) -> Result<Block, String> {
        Err("this backend keeps no tool use outside its tool list".to_owned())
    }

    fn result(&self, output: &RawValue) -> Result<(Status, Vec<u8>), String> {
        Ok((Status::Ok, output.get().as_bytes().to_vec()))
    }

    fn output(&self, _status: Status, bytes: &[u8]) -> Result<Box<RawValue>, String> {
        let text = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
        RawValue::from_string(text.to_owned()).map_err(|error| error.to_string())
    }

    fn content(&self, _output: &RawValue) -> Option<(Status, Vec<u8>)> {
        None
    }

    fn contained(&self, _status: Status, _bytes: &[u8]) -> Result<Box<RawValue>, String> {
        Err("this backend rebuilds no tool result from its content".to_owned())
    }

    fn recovered(&self, _output: &ToolOutput) -> Option<Box<RawValue>> {
        None
    }

    fn failed(&self, text: &str) -> Result<Box<RawValue>, String> {
        serde_json::value::to_raw_value(text).map_err(|error| error.to_string())
    }

    fn decided(&self, _decision: &RawValue) -> Decided {
        Decided::Template
    }

    /// Transcript items from a spliced harness decision (migration seed).
    fn spliced(&self, _decision: &RawValue) -> Vec<serde_json::Value> {
        Vec::new()
    }

    fn compaction(&self, _decision: &RawValue, _response: &RawValue) -> Result<Vec<u8>, String> {
        Err("this backend writes no compaction summary to a gate log".to_owned())
    }

    fn summary(&self, _bytes: &[u8]) -> Result<Summarized, String> {
        Err("this backend rebuilds no compaction summary from a gate log".to_owned())
    }
}

const CONTENT: &str = "content";
const USAGE: &str = "usage";
const OUTPUT_TOKENS: &str = "output_tokens";
const INPUT_TOKENS: &str = "input_tokens";
const CONTEXT_TOKENS: [&str; 4] = [
    INPUT_TOKENS,
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
    OUTPUT_TOKENS,
];
const KIND: &str = "type";
const TEXT_FIELDS: usize = 2;
const COMPACTING: &str = "compacting";
const RESULT_CONTENT: &str = "content";
const RESULT_ERROR: &str = "is_error";
const RESULT_FIELDS: usize = 2;
const TURN_DECISIONS: [&str; 6] = [
    "message", "admitted", "rendered", "splice", "carried", "indexed",
];

pub struct Messages {
    tools: Vec<String>,
}

#[must_use]
pub fn used(extract: &dyn Extract, blocks: &[Block], at: usize) -> Option<Used> {
    match blocks.get(at)? {
        Block::ToolUse { id, .. } => extract.intended(blocks, at).map(|intended| Used {
            id: id.clone(),
            tool: intended.tool,
            block: intended.block,
        }),
        Block::Native(_) => extract.native(blocks, at),
        _ => None,
    }
}

impl Messages {
    #[must_use]
    pub const fn new(tools: Vec<String>) -> Self {
        Self { tools }
    }

    fn tool(&self, name: &str) -> Option<u64> {
        self.tools
            .iter()
            .position(|known| known == name)
            .map(|index| index as u64)
    }

    fn native(block: &Value) -> Result<Block, String> {
        serde_json::to_vec(block)
            .map(Block::Native)
            .map_err(|error| error.to_string())
    }

    fn block(&self, block: &Value) -> Result<Block, String> {
        let text = |field: &str| block.get(field).and_then(Value::as_str).map(str::to_owned);
        let plain = block
            .as_object()
            .is_some_and(|object| object.len() == TEXT_FIELDS);
        match block.get(KIND).and_then(Value::as_str) {
            Some("text") if plain => text("text")
                .map(Block::Text)
                .ok_or_else(|| "a text block has no text".to_owned()),
            Some("tool_use") => {
                match (text("id"), text("name").and_then(|name| self.tool(&name))) {
                    (Some(id), Some(tool)) => Ok(Block::ToolUse {
                        id,
                        tool,
                        input: serde_json::to_vec(block.get("input").unwrap_or(&Value::Null))
                            .map_err(|error| error.to_string())?,
                    }),
                    _ => Self::native(block),
                }
            }
            Some("thinking") => Ok(Block::Thinking {
                text: text("thinking").unwrap_or_default(),
                signature: text("signature").unwrap_or_default().into_bytes(),
            }),
            Some("redacted_thinking") => Ok(Block::Redacted(
                text("data").unwrap_or_default().into_bytes(),
            )),
            _ => Self::native(block),
        }
    }
}

#[derive(serde::Deserialize)]
struct NativeUse<'a> {
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    #[serde(default, borrow)]
    id: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    name: Option<Cow<'a, str>>,
}

struct Key<'a>(Cow<'a, str>);

impl<'de> Deserialize<'de> for Key<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> Visitor<'de> for Visit {
            type Value = Key<'de>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an object key")
            }

            fn visit_borrowed_str<E: serde::de::Error>(self, value: &'de str) -> Result<Key<'de>, E> {
                Ok(Key(Cow::Borrowed(value)))
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Key<'de>, E> {
                Ok(Key(Cow::Owned(value.to_owned())))
            }
        }
        deserializer.deserialize_str(Visit)
    }
}

struct Fields<'a>(Vec<(Cow<'a, str>, &'a RawValue)>);

impl<'de> Deserialize<'de> for Fields<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> Visitor<'de> for Visit {
            type Value = Fields<'de>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a response envelope object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut fields = Vec::new();
                while let Some((Key(field), value)) =
                    map.next_entry::<Key<'de>, &'de RawValue>()?
                {
                    fields.push((field, value));
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(Visit)
    }
}

struct Response<'a> {
    tools: &'a [String],
    envelope: Fields<'a>,
    content: &'a [Block],
}

impl Serialize for Response<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry(
            CONTENT,
            &Rendered {
                tools: self.tools,
                content: self.content,
            },
        )?;
        let mut usage = false;
        for (field, value) in &self.envelope.0 {
            if field == CONTENT {
                continue;
            }
            usage |= field == USAGE;
            map.serialize_entry(field, value)?;
        }
        if !usage {
            map.serialize_entry(USAGE, &Untokened)?;
        }
        map.end()
    }
}

struct Untokened;

impl Serialize for Untokened {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry(INPUT_TOKENS, &0_u64)?;
        map.serialize_entry(OUTPUT_TOKENS, &0_u64)?;
        map.end()
    }
}

struct Rendered<'a> {
    tools: &'a [String],
    content: &'a [Block],
}

impl Serialize for Rendered<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.content.len()))?;
        for block in self.content {
            seq.serialize_element(&RenderedBlock {
                tools: self.tools,
                block,
            })?;
        }
        seq.end()
    }
}

struct RenderedBlock<'a> {
    tools: &'a [String],
    block: &'a Block,
}

fn raw<E: serde::ser::Error>(bytes: &[u8]) -> Result<&RawValue, E> {
    serde_json::from_slice(bytes).map_err(E::custom)
}

impl Serialize for RenderedBlock<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.block {
            Block::Text(text) => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry(KIND, "text")?;
                map.serialize_entry("text", text)?;
                map.end()
            }
            Block::ToolUse { id, tool, input } => {
                let name = usize::try_from(*tool)
                    .ok()
                    .and_then(|tool| self.tools.get(tool))
                    .ok_or_else(|| {
                        serde::ser::Error::custom("a tool_use block names a tool outside the table")
                    })?;
                let input = raw::<S::Error>(input)?;
                let mut map = serializer.serialize_map(Some(4))?;
                map.serialize_entry(KIND, "tool_use")?;
                map.serialize_entry("id", id)?;
                map.serialize_entry("name", name)?;
                map.serialize_entry("input", input)?;
                map.end()
            }
            Block::Thinking { text, signature } => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry(KIND, "thinking")?;
                map.serialize_entry("thinking", text)?;
                map.serialize_entry("signature", &String::from_utf8_lossy(signature))?;
                map.end()
            }
            Block::Redacted(data) => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry(KIND, "redacted_thinking")?;
                map.serialize_entry("data", &String::from_utf8_lossy(data))?;
                map.end()
            }
            Block::Native(native) | Block::Retrieve(native) => {
                raw::<S::Error>(native)?.serialize(serializer)
            }
        }
    }
}

impl Extract for Messages {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        let Value::Object(mut envelope) =
            serde_json::from_str(response.get()).map_err(|error| error.to_string())?
        else {
            return Err("a model response is not an object".to_owned());
        };
        let Some(Value::Array(content)) = envelope.remove(CONTENT) else {
            return Err("a model response has no content array".to_owned());
        };
        let usage = envelope.remove(USAGE);
        let field = |name: &str| {
            usage
                .as_ref()
                .and_then(|usage| usage.get(name).and_then(Value::as_u64))
                .unwrap_or_default()
        };
        let cost = field(OUTPUT_TOKENS);
        let context = CONTEXT_TOKENS
            .iter()
            .map(|name| field(name))
            .fold(0_u64, u64::saturating_add);
        if context > 0 {
            envelope.insert(USAGE.to_owned(), json!({INPUT_TOKENS: context}));
        }
        let mut blocks = Vec::with_capacity(content.len() + 1);
        blocks.push(Self::native(&Value::Object(envelope))?);
        for block in &content {
            blocks.push(self.block(block)?);
        }
        Ok(Extracted {
            blocks,
            cost,
            retrievable: false,
        })
    }

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String> {
        let Some((Block::Native(envelope), content)) = blocks.split_first() else {
            return Err("a model output starts with no response envelope".to_owned());
        };
        let envelope: Fields<'_> =
            serde_json::from_slice(envelope).map_err(|error| error.to_string())?;
        serde_json::value::to_raw_value(&Response {
            tools: &self.tools,
            envelope,
            content,
        })
        .map_err(|error| error.to_string())
    }

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended> {
        let Block::ToolUse { tool, .. } = blocks.get(block)? else {
            return None;
        };
        let tool = self.tools.get(usize::try_from(*tool).ok()?)?.clone();
        let block = u32::try_from(block.checked_sub(1)?).ok()?;
        Some(Intended { tool, block })
    }

    fn tools(&self) -> Option<&[String]> {
        Some(&self.tools)
    }

    fn unlisted(&self, id: &str, tool: &str, input: &[u8]) -> Result<Block, String> {
        let named = [tool.to_owned()];
        serde_json::to_vec(&RenderedBlock {
            tools: &named,
            block: &Block::ToolUse {
                id: id.to_owned(),
                tool: 0,
                input: input.to_vec(),
            },
        })
        .map(Block::Native)
        .map_err(|error| error.to_string())
    }

    fn native(&self, blocks: &[Block], block: usize) -> Option<Used> {
        let Block::Native(bytes) = blocks.get(block)? else {
            return None;
        };
        let block = u32::try_from(block.checked_sub(1)?).ok()?;
        let native: NativeUse<'_> = serde_json::from_slice(bytes).ok()?;
        if native.kind != "tool_use" {
            return None;
        }
        Some(Used {
            id: native.id?.into_owned(),
            tool: native.name?.into_owned(),
            block,
        })
    }

    fn decided(&self, decision: &RawValue) -> Decided {
        let tag = match serde_json::from_str::<Value>(decision.get()) {
            Ok(Value::String(tag)) => tag,
            Ok(Value::Object(tagged)) if tagged.len() == 1 => tagged
                .into_iter()
                .next()
                .map(|(tag, _)| tag)
                .unwrap_or_default(),
            _ => return Decided::Template,
        };
        if tag == COMPACTING {
            Decided::Compaction
        } else if TURN_DECISIONS.contains(&tag.as_str()) {
            Decided::Turn
        } else {
            Decided::Template
        }
    }

    fn content(&self, output: &RawValue) -> Option<(Status, Vec<u8>)> {
        let Ok(Value::Object(fields)) = serde_json::from_str::<Value>(output.get()) else {
            return None;
        };
        if fields.len() != RESULT_FIELDS {
            return None;
        }
        match (fields.get(RESULT_CONTENT), fields.get(RESULT_ERROR)) {
            (Some(Value::String(content)), Some(Value::Bool(error))) => Some((
                if *error { Status::Error } else { Status::Ok },
                content.clone().into_bytes(),
            )),
            _ => None,
        }
    }

    fn contained(&self, status: Status, bytes: &[u8]) -> Result<Box<RawValue>, String> {
        let content = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
        serde_json::value::to_raw_value(
            &json!({RESULT_CONTENT: content, RESULT_ERROR: status == Status::Error}),
        )
        .map_err(|error| error.to_string())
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
