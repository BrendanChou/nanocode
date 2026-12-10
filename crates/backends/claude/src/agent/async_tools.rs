use super::*;
use nanocode_backend_claude_client::{ASYNC_WAIT_TOOL_NAME, ToolResultStatus};
use nanocode_code_mode::code_mode_spec::{RUNNING_STATUS, unchanged_yield};
use std::collections::BTreeMap;

pub(super) type Cells = Arc<Atom<BTreeMap<String, u64>>>;

const ARRIVED: &str = "A result arrived.";
const NOTHING_RUNNING: &str = "No call is running.";
const LATE: &str = "_nanocode_late";
const CALL: &str = "_nanocode_async_call";
const WAITED: &str = "_nanocode_async_waited";
const CODE_EXEC: &str = "exec";
const CODE_WAIT: &str = "wait";
const MILLIS_PER_SECOND: u64 = 1000;
const HOLD_SLICE_SECONDS: u64 = 30;

pub(super) enum Held {
    Late(ContentBlock),
    Quiet,
}

pub(super) fn is_wait(state: &State, name: &str) -> bool {
    state.async_cells.is_some() && name == ASYNC_WAIT_TOOL_NAME
}

pub(super) fn install(
    definitions: &mut Vec<ToolDefinition>,
    handlers: &mut HashMap<String, Handler>,
    dynamic: &mut Vec<DynamicToolsFactory>,
    hooks: &[Arc<dyn crate::ClaudeToolHooks>],
    code_cells: &mut HashSet<String>,
) -> Option<Cells> {
    let inner = Arc::new(Atom::new(None::<Handler>));
    if handlers.contains_key(CODE_EXEC) {
        inner.set(Some(handlers.remove(CODE_WAIT)?));
        definitions.retain(|definition| definition.name != CODE_WAIT);
    } else if dynamic.is_empty() {
        return None;
    } else {
        *dynamic = std::mem::take(dynamic)
            .into_iter()
            .map(|factory| {
                let inner = inner.clone();
                let hooks = hooks.to_vec();
                Arc::new(move || {
                    let mut catalog = factory();
                    if catalog.tools.iter().any(|(tool, _)| tool.name == CODE_EXEC)
                        && let Some(at) =
                            catalog.tools.iter().position(|(tool, _)| tool.name == CODE_WAIT)
                    {
                        let (_, mut handler) = catalog.tools.remove(at);
                        for hook in hooks.iter().rev() {
                            handler = hooked_handler(CODE_WAIT.into(), handler, hook.clone());
                        }
                        inner.set(Some(handler));
                    }
                    catalog
                }) as DynamicToolsFactory
            })
            .collect();
        code_cells.insert(ASYNC_WAIT_TOOL_NAME.into());
    }
    let cells = Cells::default();
    handlers.insert(
        ASYNC_WAIT_TOOL_NAME.into(),
        wait_handler(inner, cells.clone()),
    );
    Some(cells)
}

fn oldest(cells: &Cells) -> Option<(String, u64)> {
    cells.read(|cells| {
        cells
            .iter()
            .min_by_key(|(_, cell)| **cell)
            .map(|(call, cell)| (call.clone(), *cell))
    })
}

fn named(cells: &Cells, input: &Value) -> Option<(String, u64)> {
    let wanted = match input.get("cell_id")? {
        Value::String(text) => text.parse().ok()?,
        other => other.as_u64()?,
    };
    cells.read(|cells| {
        cells
            .iter()
            .find(|(_, cell)| **cell == wanted)
            .map(|(call, cell)| (call.clone(), *cell))
    })
}

fn wait_handler(inner: Arc<Atom<Option<Handler>>>, cells: Cells) -> Handler {
    Arc::new(move |input, invocation| {
        let inner = inner.get();
        let cells = cells.clone();
        Box::pin(async move {
            let (Some(inner), Some((call, cell))) = (
                inner.as_ref().clone(),
                named(&cells, &input).or_else(|| oldest(&cells)),
            ) else {
                return Ok(ClaudeToolReply::success(ToolResultContent::Text(
                    NOTHING_RUNNING.into(),
                )));
            };
            let mut arguments = json!({ "cell_id": cell.to_string() });
            if let Some(seconds) = input.get("timeout_seconds").and_then(Value::as_u64) {
                arguments["yield_time_ms"] = json!(seconds.saturating_mul(MILLIS_PER_SECOND));
            }
            let began = nanocode_platform::now();
            let mut reply = inner(arguments, invocation).await?;
            let waited = nanocode_platform::elapsed(began).as_secs();
            let metadata = reply.metadata.get_or_insert_with(|| json!({}));
            if let Some(fields) = metadata.as_object_mut() {
                fields.insert(CALL.into(), Value::from(call));
                fields.insert(WAITED.into(), Value::from(waited));
            }
            Ok(reply)
        })
    })
}

fn leading_text(content: &ToolResultContent) -> Option<&str> {
    match content {
        ToolResultContent::Text(text) => Some(text),
        ToolResultContent::Blocks(blocks) => blocks
            .iter()
            .find_map(|block| block.get("text").and_then(Value::as_str)),
    }
}

fn running_cell(content: &ToolResultContent) -> Option<u64> {
    leading_text(content)?
        .strip_prefix(RUNNING_STATUS)?
        .lines()
        .next()?
        .trim()
        .parse()
        .ok()
}

pub(super) fn result(
    cells: &Cells,
    id: &str,
    name: &str,
    content: ToolResultContent,
    is_error: bool,
    metadata: Option<&Value>,
) -> std::result::Result<ContentBlock, ToolResultContent> {
    if name == CODE_EXEC && !is_error {
        let Some(cell) = running_cell(&content) else {
            return Err(content);
        };
        cells.update(|cells| cells.insert(id.to_owned(), cell));
        return Ok(ContentBlock::tool_result_with_status(
            id,
            content,
            ToolResultStatus::Running,
        ));
    }
    let Some(call) = metadata
        .filter(|_| name == ASYNC_WAIT_TOOL_NAME)
        .and_then(|metadata| metadata.get(CALL))
        .and_then(Value::as_str)
    else {
        return Err(content);
    };
    let running = running_cell(&content).is_some();
    if running && leading_text(&content).is_some_and(|text| unchanged_yield(text, None)) {
        let waited = metadata
            .and_then(|metadata| metadata.get(WAITED))
            .and_then(Value::as_u64)
            .unwrap_or_default();
        return Ok(ContentBlock::tool_result(
            id,
            format!("No news. The wait ended after {waited} seconds."),
            false,
        ));
    }
    if !running {
        cells.update(|cells| cells.remove(call));
    }
    let status = if running {
        ToolResultStatus::Running
    } else if is_error {
        ToolResultStatus::Failed
    } else {
        ToolResultStatus::Completed
    };
    let late = ContentBlock::tool_result_with_status(call, content, status);
    let mut answer = ContentBlock::tool_result(id, ARRIVED, false);
    if let ContentBlock::ToolResult { extra, .. } = &mut answer {
        extra.insert(
            LATE.into(),
            serde_json::to_value(&late).expect("content blocks serialize"),
        );
    }
    Ok(answer)
}

fn take_late(block: &mut ContentBlock) -> Option<ContentBlock> {
    let ContentBlock::ToolResult { extra, .. } = block else {
        return None;
    };
    extra
        .remove(LATE)
        .and_then(|value| serde_json::from_value(value).ok())
}

pub(super) fn expand(results: &mut Vec<ContentBlock>) {
    let mut late = Vec::<ContentBlock>::new();
    for result in results.iter_mut() {
        let Some(block) = take_late(result) else {
            continue;
        };
        if let ContentBlock::ToolResult { tool_use_id, .. } = &block {
            late.retain(|earlier| {
                !matches!(earlier, ContentBlock::ToolResult { tool_use_id: other, .. } if other == tool_use_id)
            });
        }
        late.push(block);
    }
    results.extend(late);
}

pub(super) async fn hold(
    state: &State,
    cursor: &Cursor,
    events: &AgentEventPublisher,
    cancel: &Cancellation,
) -> Option<Held> {
    let cells = state.async_cells.as_ref()?;
    let handler = state.handlers.get(ASYNC_WAIT_TOOL_NAME)?;
    let (call, _) = oldest(cells)?;
    let (sender, mut updates) = nanocode_sync::mpsc::unbounded_channel();
    let mut invocation = state.invocation(&call, events, cursor);
    invocation.progress = Some(ClaudeToolProgress(sender));
    let mut live = LiveNestedCalls {
        state,
        events,
        model_call_index: cursor.index,
        fallback_parent: &call,
        open: Vec::new(),
        completed: HashSet::new(),
        unknown: Vec::new(),
    };
    let mut waiting = handler(json!({ "timeout_seconds": HOLD_SLICE_SECONDS }), invocation);
    let outcome = loop {
        nanocode_sync::select! {
            Some(update) = updates.recv() => live.publish(update),
            outcome = &mut waiting => break Some(outcome),
            () = cancel.cancelled() => break None,
        }
    };
    while let Ok(update) = updates.try_recv() {
        live.publish(update);
    }
    let reply = match outcome? {
        Ok(reply) => reply,
        Err(_) => {
            cells.update(|cells| cells.remove(&call));
            return Some(Held::Quiet);
        }
    };
    let mut block = result(
        cells,
        &call,
        ASYNC_WAIT_TOOL_NAME,
        reply.content,
        reply.is_error,
        reply.metadata.as_ref(),
    )
    .ok()?;
    Some(take_late(&mut block).map_or(Held::Quiet, Held::Late))
}
