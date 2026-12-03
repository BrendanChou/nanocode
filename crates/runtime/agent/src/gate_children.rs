use std::sync::Arc;

use nanocode_durability::{StoreError, StoreFuture};
use nanocode_gatelog::Block;
use nanocode_gates::{Extract, GateFacts};
use nanocode_subagents::facts::{Calls, Host, Probe, Use};
use serde_json::{Value, value::RawValue};

struct Extracted(Arc<dyn Extract>);

impl Calls for Extracted {
    fn uses(&self, response: &RawValue) -> Result<Vec<Use>, String> {
        let blocks = self.0.blocks(response)?.blocks;
        (0..blocks.len())
            .filter_map(|at| {
                let Block::ToolUse { id, input, .. } = &blocks[at] else {
                    return None;
                };
                let intended = self.0.intended(&blocks, at)?;
                Some(self.0.arguments(input).map(|input| Use {
                    id: id.clone(),
                    tool: intended.tool,
                    input,
                }))
            })
            .collect()
    }

    fn bytes(&self, output: &RawValue) -> Result<Vec<u8>, String> {
        let wire: Value = serde_json::from_str(output.get()).map_err(|error| error.to_string())?;
        match &wire["output"] {
            Value::String(text) => Ok(text.clone().into_bytes()),
            Value::Array(content) => Ok(content
                .iter()
                .filter_map(|item| item["text"].as_str())
                .collect::<String>()
                .into_bytes()),
            other => Err(format!("a tool output holds no text: {other}")),
        }
    }
}

struct Tips(Arc<GateFacts>);

impl Probe for Tips {
    fn holds<'a>(&'a self, state: &'a str) -> StoreFuture<'a, Result<bool, StoreError>> {
        Box::pin(self.0.holds(state))
    }
}

#[must_use]
pub fn gate_children(facts: &Arc<GateFacts>) -> Host {
    Host {
        logs: Arc::clone(facts) as Arc<dyn nanocode_durability::facts::FactLogs>,
        calls: Arc::new(Extracted(facts.extract())),
        probe: Some(Arc::new(Tips(Arc::clone(facts)))),
    }
}
