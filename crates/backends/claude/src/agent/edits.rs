use std::{collections::BTreeSet, fmt, fmt::Write as _, sync::Arc};

use serde::Deserialize;
use serde_json::{Value, json};

use super::{
    Handler, State, estimate_text_tokens,
    history::{HistoryMessage, ToolInput},
    is_output_limit_continuation,
};
use crate::{ClaudeToolReply, ContentBlock, Message, Role, ToolDefinition, ToolResultContent};

pub(super) const TOOL: &str = "Context";
const DESCRIPTION: &str = include_str!("../../prompts/context.md");

pub(super) fn definition() -> ToolDefinition {
    let entry = json!({"type": "integer", "minimum": 0});
    ToolDefinition {
        name: TOOL.into(),
        description: DESCRIPTION.trim_end().into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "edits": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "from": entry,
                            "to": entry,
                            "tool_use_id": {"type": "string"},
                            "text": {"type": "string"}
                        },
                        "additionalProperties": false
                    }
                }
            },
            "additionalProperties": false
        })
        .into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    #[serde(default)]
    edits: Vec<Edit>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edit {
    from: Option<u32>,
    to: Option<u32>,
    tool_use_id: Option<String>,
    text: Option<String>,
}

#[derive(Debug)]
pub(super) enum EditError {
    Input(serde_json::Error),
    Again,
    Shape {
        edit: usize,
    },
    Reversed {
        edit: usize,
    },
    Latest {
        edit: usize,
        editable: usize,
    },
    Overlaps {
        edit: usize,
    },
    Splits {
        edit: usize,
        id: String,
    },
    Kept {
        edit: usize,
        entry: usize,
        kind: &'static str,
    },
    NoResult {
        edit: usize,
        id: String,
    },
    Paged {
        edit: usize,
        entry: usize,
    },
    EmptyText {
        edit: usize,
    },
    Opens,
    Joins {
        entry: usize,
    },
    Encode(serde_json::Error),
}

impl fmt::Display for EditError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input(error) => write!(f, "the {TOOL} input does not parse: {error}"),
            Self::Again => write!(
                f,
                "an earlier {TOOL} call in this response already edits the context: edit again \
                 in a later response"
            ),
            Self::Shape { edit } => write!(
                f,
                "edit {edit} names neither a range (from and to) nor a tool result (tool_use_id \
                 and text)"
            ),
            Self::Reversed { edit } => write!(f, "edit {edit} ends before it starts"),
            Self::Latest { edit, editable } => write!(
                f,
                "edit {edit} reaches entry {editable} or later, the latest exchange, which stays \
                 as it is"
            ),
            Self::Overlaps { edit } => write!(f, "edit {edit} overlaps another edit"),
            Self::Splits { edit, id } => write!(
                f,
                "edit {edit} separates tool_use {id} from its tool_result: cover both or neither"
            ),
            Self::Kept { edit, entry, kind } => {
                write!(f, "edit {edit} covers entry {entry}, {kind}, which stays")
            }
            Self::NoResult { edit, id } => write!(
                f,
                "edit {edit} names tool_use_id {id}, which has no editable tool_result"
            ),
            Self::Paged { edit, entry } => write!(
                f,
                "edit {edit} names a tool result in entry {entry}, whose results were cleared: \
                 replace the entry's range instead"
            ),
            Self::EmptyText { edit } => write!(f, "edit {edit} has empty text"),
            Self::Opens => write!(
                f,
                "the edits leave the context starting with an assistant entry"
            ),
            Self::Joins { entry } => write!(
                f,
                "the edits leave two assistant entries next to each other at entry {entry}"
            ),
            Self::Encode(error) => write!(f, "an entry does not encode: {error}"),
        }
    }
}

enum Change {
    Range {
        from: usize,
        to: usize,
        text: Option<String>,
    },
    Result {
        entry: usize,
        block: usize,
        text: String,
    },
}

impl Change {
    const fn start(&self) -> usize {
        match self {
            Self::Range { from, .. } => *from,
            Self::Result { entry, .. } => *entry,
        }
    }

    const fn end(&self) -> usize {
        match self {
            Self::Range { to, .. } => *to,
            Self::Result { entry, .. } => *entry,
        }
    }
}

pub(super) struct Plan {
    changes: Vec<Change>,
    before: usize,
    freed: u64,
}

impl Plan {
    pub(super) const fn freed(&self) -> u64 {
        self.freed
    }

    pub(super) fn apply(&self, messages: &mut Vec<HistoryMessage>) {
        assert_eq!(
            messages.len(),
            self.before,
            "a context edit applies to the history it was planned on"
        );
        let (edited, seams) = edited(messages, &self.changes);
        assert!(
            seam_error(&edited, &seams).is_none(),
            "a planned context edit leaves no invalid seam"
        );
        assert!(
            crate::sim::mutated(crate::sim::Mutation::ContextEditSplitsPair) || paired(&edited),
            "a context edit keeps each tool_result after its tool_use"
        );
        *messages = edited;
    }
}

pub(super) struct Outcome {
    pub(super) handler: Handler,
    pub(super) plan: Option<Plan>,
}

pub(super) fn editable(messages: &[HistoryMessage]) -> usize {
    let mut end = messages.len();
    while end >= 2
        && messages[end - 2].role() == Role::Assistant
        && is_output_limit_continuation(&messages[end - 1].view())
    {
        end -= 2;
    }
    assert!(
        end <= messages.len(),
        "the latest exchange lies inside the history"
    );
    end.saturating_sub(1)
}

fn edit(messages: &[HistoryMessage], input: &Value, edited_before: bool) -> Outcome {
    let editable = editable(messages);
    let (reply, plan) = match planned(messages, editable, input) {
        Ok(None) => (listing(messages, editable), None),
        Ok(Some(_)) if edited_before => (Err(EditError::Again), None),
        Ok(Some(plan)) => {
            let (edited, _) = edited(messages, &plan.changes);
            let shift = plan.before - edited.len();
            let reply = listing(&edited, editable - shift).map(|listing| {
                format!(
                    "Applied {} edits, about {} tokens freed. The context from the next request \
                     on:\n{listing}",
                    plan.changes.len(),
                    plan.freed
                )
            });
            let plan = reply.is_ok().then_some(plan);
            (reply, plan)
        }
        Err(error) => (Err(error), None),
    };
    Outcome {
        handler: handler(reply.map_err(|error| error.to_string())),
        plan,
    }
}

type Call<'a> = (&'a String, &'a String, (), Option<&'a Handler>);

impl State {
    pub(super) async fn context_edits(
        &self,
        pending: &[HistoryMessage],
        calls: &[Call<'_>],
        inputs: &[Option<ToolInput>],
    ) -> nanocode_agent_core::Result<Vec<(usize, Outcome)>> {
        if !self.context_edits || !calls.iter().any(|call| call.1 == TOOL) {
            return Ok(Vec::new());
        }
        self.load_all(&[pending]).await?;
        let mut outcomes: Vec<(usize, Outcome)> = Vec::new();
        for (position, call) in calls.iter().enumerate() {
            if call.1 != TOOL {
                continue;
            }
            let input = inputs
                .get(position)
                .and_then(Option::as_ref)
                .expect("every tool call has its input");
            let edited = outcomes.iter().any(|(_, outcome)| outcome.plan.is_some());
            outcomes.push((position, edit(pending, &input.value.to_value(), edited)));
        }
        assert!(!outcomes.is_empty(), "a context call has its outcome");
        Ok(outcomes)
    }
}

pub(super) fn applied(
    edits: &[(usize, Outcome)],
    results: &[Option<ContentBlock>],
    pending: &mut Vec<HistoryMessage>,
) -> u64 {
    let mut freed = 0;
    for (position, outcome) in edits {
        let Some(plan) = &outcome.plan else {
            continue;
        };
        if matches!(
            results.get(*position),
            Some(Some(ContentBlock::ToolResult {
                is_error: None | Some(false),
                ..
            }))
        ) {
            plan.apply(pending);
            freed += plan.freed();
        }
    }
    freed
}

fn handler(reply: Result<String, String>) -> Handler {
    Arc::new(move |_, _| {
        let reply = reply.clone();
        Box::pin(async move {
            reply.map(|text| ClaudeToolReply::success(ToolResultContent::Text(text)))
        })
    })
}

fn planned(
    messages: &[HistoryMessage],
    editable: usize,
    input: &Value,
) -> Result<Option<Plan>, EditError> {
    let request = Request::deserialize(input).map_err(EditError::Input)?;
    if request.edits.is_empty() {
        return Ok(None);
    }
    let mut changes = Vec::with_capacity(request.edits.len());
    for (edit, request) in request.edits.into_iter().enumerate() {
        changes.push((edit, change(messages, editable, edit, request)?));
    }
    changes.sort_by_key(|(_, change)| change.start());
    for pair in changes.windows(2) {
        if let [(_, earlier), (edit, later)] = pair
            && later.start() <= earlier.end()
        {
            return Err(EditError::Overlaps { edit: *edit });
        }
    }
    let changes = changes
        .into_iter()
        .map(|(_, change)| change)
        .collect::<Vec<_>>();
    let (edited, seams) = edited(messages, &changes);
    if let Some(error) = seam_error(&edited, &seams) {
        return Err(error);
    }
    assert!(
        edited.len() <= messages.len(),
        "a context edit never adds entries"
    );
    let freed = tokens(messages)?.saturating_sub(tokens(&edited)?);
    Ok(Some(Plan {
        changes,
        before: messages.len(),
        freed,
    }))
}

fn change(
    messages: &[HistoryMessage],
    editable: usize,
    edit: usize,
    request: Edit,
) -> Result<Change, EditError> {
    if request
        .text
        .as_deref()
        .is_some_and(|text| text.trim().is_empty())
    {
        return Err(EditError::EmptyText { edit });
    }
    match request {
        Edit {
            from: Some(from),
            to: Some(to),
            tool_use_id: None,
            text,
        } => {
            let from = usize::try_from(from).expect("u32 fits usize");
            let to = usize::try_from(to).expect("u32 fits usize");
            if from > to {
                return Err(EditError::Reversed { edit });
            }
            if to >= editable {
                return Err(EditError::Latest { edit, editable });
            }
            covered(&messages[from..=to], from, edit)?;
            Ok(Change::Range { from, to, text })
        }
        Edit {
            from: None,
            to: None,
            tool_use_id: Some(id),
            text: Some(text),
        } => {
            let Some((entry, block)) = result_block(&messages[..editable], &id) else {
                return Err(EditError::NoResult { edit, id });
            };
            if messages[entry].paged_original().is_some() {
                return Err(EditError::Paged { edit, entry });
            }
            Ok(Change::Result { entry, block, text })
        }
        Edit { .. } => Err(EditError::Shape { edit }),
    }
}

fn result_block(messages: &[HistoryMessage], id: &str) -> Option<(usize, usize)> {
    messages.iter().enumerate().find_map(|(entry, message)| {
        message
            .view()
            .content
            .iter()
            .position(|block| {
                matches!(block, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == id)
            })
            .map(|block| (entry, block))
    })
}

fn covered(messages: &[HistoryMessage], from: usize, edit: usize) -> Result<(), EditError> {
    let mut uses = BTreeSet::new();
    let mut results = BTreeSet::new();
    for (offset, message) in messages.iter().enumerate() {
        let entry = from + offset;
        if message.is_effort_update() {
            return Err(EditError::Kept {
                edit,
                entry,
                kind: "an effort update",
            });
        }
        for block in &message.view().content {
            let kind = match block {
                ContentBlock::ToolUse { id, .. } => {
                    uses.insert(id.clone());
                    continue;
                }
                ContentBlock::ToolResult { tool_use_id, .. } => {
                    results.insert(tool_use_id.clone());
                    continue;
                }
                ContentBlock::Compaction { .. } => "a compaction block",
                ContentBlock::ToolAddition { .. } | ContentBlock::ToolRemoval { .. } => {
                    "a tool change"
                }
                ContentBlock::McpToolListing { .. } => "an MCP tool listing",
                _ => continue,
            };
            return Err(EditError::Kept { edit, entry, kind });
        }
    }
    if crate::sim::mutated(crate::sim::Mutation::ContextEditSplitsPair) {
        return Ok(());
    }
    match uses.symmetric_difference(&results).next() {
        Some(id) => Err(EditError::Splits {
            edit,
            id: id.clone(),
        }),
        None => Ok(()),
    }
}

fn edited(messages: &[HistoryMessage], changes: &[Change]) -> (Vec<HistoryMessage>, Vec<usize>) {
    let mut edited = Vec::with_capacity(messages.len());
    let mut seams = Vec::new();
    let mut at = 0;
    for change in changes {
        assert!(change.start() >= at, "context edits apply in order");
        edited.extend(messages[at..change.start()].iter().cloned());
        match change {
            Change::Range {
                text: Some(text), ..
            } => {
                edited.push(HistoryMessage::from(Message::text(
                    Role::User,
                    text.clone(),
                )));
            }
            Change::Range { text: None, .. } => seams.push(edited.len()),
            Change::Result { entry, block, text } => {
                let mut message = messages[*entry].clone();
                if let Some(ContentBlock::ToolResult { content, .. }) =
                    message.make_mut().content.get_mut(*block)
                {
                    *content = ToolResultContent::Text(text.clone());
                }
                edited.push(message);
            }
        }
        at = change.end() + 1;
    }
    edited.extend(messages[at..].iter().cloned());
    assert!(
        edited.len() <= messages.len(),
        "an edit never grows the history"
    );
    (edited, seams)
}

fn seam_error(messages: &[HistoryMessage], seams: &[usize]) -> Option<EditError> {
    let assistant = |entry: usize| {
        messages
            .get(entry)
            .is_some_and(|message| message.role() == Role::Assistant)
    };
    seams.iter().find_map(|&seam| {
        if !assistant(seam) {
            return None;
        }
        match seam.checked_sub(1) {
            None => Some(EditError::Opens),
            Some(previous) if assistant(previous) => Some(EditError::Joins { entry: seam }),
            Some(_) => None,
        }
    })
}

fn paired(messages: &[HistoryMessage]) -> bool {
    let mut uses = BTreeSet::new();
    messages.iter().all(|message| {
        message.view().content.iter().all(|block| match block {
            ContentBlock::ToolUse { id, .. } => {
                uses.insert(id.clone());
                true
            }
            ContentBlock::ToolResult { tool_use_id, .. } => uses.contains(tool_use_id),
            _ => true,
        })
    })
}

fn tokens(messages: &[HistoryMessage]) -> Result<u64, EditError> {
    messages.iter().try_fold(0, |total, message| {
        message
            .with_json(estimate_text_tokens)
            .map(|tokens| total + tokens)
            .map_err(EditError::Encode)
    })
}

fn listing(messages: &[HistoryMessage], editable: usize) -> Result<String, EditError> {
    let mut listing = String::new();
    let mut total = 0;
    for (entry, message) in messages.iter().enumerate() {
        let tokens = message
            .with_json(estimate_text_tokens)
            .map_err(EditError::Encode)?;
        total += tokens;
        let role = match message.role() {
            Role::User => "user",
            Role::Assistant => "assistant",
            Role::System => "harness",
        };
        let blocks = match message.is_effort_update() {
            true => "effort update".to_owned(),
            false => message
                .view()
                .content
                .iter()
                .map(described)
                .collect::<Vec<_>>()
                .join(", "),
        };
        writeln!(listing, "{entry} {role}: {blocks} (~{tokens} tokens)")
            .expect("writing to a String succeeds");
    }
    write!(
        listing,
        "{} entries, about {total} tokens. Entries {editable} on are the latest exchange and \
         stay as they are.",
        messages.len()
    )
    .expect("writing to a String succeeds");
    Ok(listing)
}

fn described(block: &ContentBlock) -> String {
    match block {
        ContentBlock::Text { .. } => "text".into(),
        ContentBlock::Image { .. } => "image".into(),
        ContentBlock::Document { .. } => "document".into(),
        ContentBlock::ToolUse { id, name, .. } => format!("tool_use {name} {id}"),
        ContentBlock::ToolResult {
            tool_use_id,
            is_error: Some(true),
            ..
        } => format!("tool_result {tool_use_id} error"),
        ContentBlock::ToolResult { tool_use_id, .. } => format!("tool_result {tool_use_id}"),
        ContentBlock::Thinking { .. } | ContentBlock::RedactedThinking { .. } => "thinking".into(),
        ContentBlock::ServerToolUse { name, .. } | ContentBlock::McpToolUse { name, .. } => {
            format!("server_tool_use {name}")
        }
        ContentBlock::WebSearchToolResult { .. }
        | ContentBlock::WebFetchToolResult { .. }
        | ContentBlock::ToolSearchToolResult { .. }
        | ContentBlock::CodeExecutionToolResult { .. }
        | ContentBlock::BashCodeExecutionToolResult { .. }
        | ContentBlock::TextEditorCodeExecutionToolResult { .. }
        | ContentBlock::McpToolResult { .. } => "server_tool_result".into(),
        ContentBlock::McpToolListing { .. } => "mcp_tool_listing".into(),
        ContentBlock::Compaction { .. } => "compaction".into(),
        ContentBlock::ToolAddition { .. } | ContentBlock::ToolRemoval { .. } => {
            "tool_change".into()
        }
    }
}
