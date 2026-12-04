use serde_json::{Value, json};

const EXEC: &str = "exec";

pub(super) fn codex_exec(number: usize, code: &str) -> String {
    let id = format!("resp_identified{number}");
    let item = json!({
        "type": "custom_tool_call",
        "id": format!("ctc_identified{number}"),
        "call_id": format!("call_identified{number}"),
        "name": EXEC,
        "input": code,
    });
    [
        json!({"type": "response.created", "response": {"id": id}}),
        json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
        json!({"type": "response.completed", "response": {"id": id, "status": "completed", "output": [], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}}),
    ]
    .iter()
    .map(|event| {
        format!(
            "event: {}
data: {event}

",
            event
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default()
        )
    })
    .collect()
}

