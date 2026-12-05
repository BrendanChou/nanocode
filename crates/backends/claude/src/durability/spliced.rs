use std::{ops::Range, sync::Arc};

use nanocode_agent_core::input::{Prompt, PromptInput};
use nanocode_gatelog::{Block, Content, Entry, GateStore, InputClass, Outcome, Session, ValueKind};
use nanocode_gates::{GateSession, Policy, prompt_id, unframed_slices};
use nanocode_http::types::header::{CONTENT_TYPE, HeaderMap, HeaderValue};

use super::Resumed;
use crate::agent::clearing::{CLEARED, cleared_through, text_result_tokens};
use crate::{
    ANTHROPIC_VERSION, PreparedWire, SplicedWire, SubscriptionIdentity, ToolResultContent,
    messages_headers,
};

const SHAPE: &str = "the spliced renderer does not render this session";
const EPHEMERAL: &[u8] = br#"{"type":"ephemeral"}"#;
const REQUEST_FIELDS: [&str; 11] = [
    "model",
    "max_tokens",
    "cache_control",
    "output_config",
    "tool_choice",
    "thinking",
    "context_management",
    "system",
    "messages",
    "tools",
    "effort_updates",
];
const TOOL_FIELDS: [&str; 4] = ["name", "description", "input_schema", "strict"];
const IGNORED_DECISIONS: [&str; 3] = ["course", "tasks", "code_calls"];
const CACHE_BREAKPOINTS: usize = 4;

type Fields<'a> = Vec<(&'a [u8], Range<usize>)>;

fn end(bytes: &[u8], at: usize) -> Option<usize> {
    match *bytes.get(at)? {
        b'"' => {
            let mut index = at + 1;
            loop {
                index += memchr::memchr2(b'"', b'\\', bytes.get(index..)?)?;
                if bytes[index] == b'"' {
                    return Some(index + 1);
                }
                index += 2;
            }
        }
        open @ (b'{' | b'[') => {
            let close = if open == b'{' { b'}' } else { b']' };
            let mut depth = 0_usize;
            let mut index = at;
            loop {
                index += memchr::memchr3(b'"', open, close, bytes.get(index..)?)?;
                match bytes[index] {
                    b'"' => {
                        index = end(bytes, index)?;
                        continue;
                    }
                    byte if byte == open => depth += 1,
                    _ => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(index + 1);
                        }
                    }
                }
                index += 1;
            }
        }
        _ => {
            let mut index = at;
            while bytes
                .get(index)
                .is_some_and(|byte| byte.is_ascii_alphanumeric() || b"+-.".contains(byte))
            {
                index += 1;
            }
            (index > at).then_some(index)
        }
    }
}

fn fields(bytes: &[u8], range: Range<usize>) -> Option<Fields<'_>> {
    let mut out = Vec::new();
    if bytes.get(range.start) != Some(&b'{') {
        return None;
    }
    let mut at = range.start + 1;
    if bytes.get(at) == Some(&b'}') {
        return (at + 1 == range.end).then_some(out);
    }
    loop {
        if bytes.get(at) != Some(&b'"') {
            return None;
        }
        let key = end(bytes, at)?;
        let name = &bytes[at + 1..key - 1];
        if name.contains(&b'\\') || bytes.get(key) != Some(&b':') {
            return None;
        }
        let value = end(bytes, key + 1)?;
        out.push((name, key + 1..value));
        match bytes.get(value)? {
            b',' => at = value + 1,
            b'}' => return (value + 1 == range.end).then_some(out),
            _ => return None,
        }
    }
}

fn elements(bytes: &[u8], range: Range<usize>) -> Option<Vec<Range<usize>>> {
    let mut out = Vec::new();
    if bytes.get(range.start) != Some(&b'[') {
        return None;
    }
    let mut at = range.start + 1;
    if bytes.get(at) == Some(&b']') {
        return (at + 1 == range.end).then_some(out);
    }
    loop {
        let value = end(bytes, at)?;
        out.push(at..value);
        match bytes.get(value)? {
            b',' => at = value + 1,
            b']' => return (value + 1 == range.end).then_some(out),
            _ => return None,
        }
    }
}

fn field(fields: &Fields<'_>, name: &str) -> Option<Range<usize>> {
    fields
        .iter()
        .find(|(key, _)| *key == name.as_bytes())
        .map(|(_, value)| value.clone())
}

fn present(bytes: &[u8], fields: &Fields<'_>, name: &str) -> bool {
    field(fields, name).is_some_and(|value| &bytes[value] != b"null")
}

fn text(bytes: &[u8], range: Range<usize>) -> Option<String> {
    (bytes.get(range.start) == Some(&b'"'))
        .then(|| serde_json::from_slice::<String>(&bytes[range]).ok())
        .flatten()
}

fn keys<'a>(fields: &'a Fields<'a>) -> impl Iterator<Item = &'a [u8]> {
    fields.iter().map(|(key, _)| *key)
}

fn quoted(out: &mut Vec<u8>, text: &str) -> Option<()> {
    serde_json::to_writer(&mut *out, text).ok()
}

struct Template<'a> {
    agent: bool,
    cache_control: Option<&'a [u8]>,
    clearing: bool,
    clearing_floors: bool,
    clearing_policy: Option<(usize, u64)>,
    context_management: bool,
    effort_updates: bool,
    head: &'a [u8],
    model: Range<usize>,
    raw_tools: Option<&'a [u8]>,
    thinking_kept: bool,
    install: Option<String>,
    account: Option<String>,
    profile_session: String,
    structured_outputs: bool,
    system: Option<&'a [u8]>,
    system_markers: usize,
    thinking: bool,
    thinking_binding: bool,
    thinking_updates: bool,
    tool_names: Vec<String>,
    tool_result_tokens: u64,
    tools: Option<Vec<u8>>,
}

fn template(body: &[u8]) -> Option<Template<'_>> {
    let top = fields(body, 0..body.len())?;
    let [(b"rendering", rendering)] = top.as_slice() else {
        return None;
    };
    let rendering = fields(body, rendering.clone())?;
    let request_range = field(&rendering, "request")?;
    let request = fields(body, request_range.clone())?;
    if keys(&request).any(|key| !REQUEST_FIELDS.iter().any(|known| known.as_bytes() == key)) {
        return None;
    }
    if &body[field(&request, "messages")?] != b"[]" {
        return None;
    }
    let automatic = field(&request, "cache_control")
        .map(|control| &body[control])
        .filter(|control| *control != b"null");
    if automatic.is_some_and(|control| control != EPHEMERAL) {
        return None;
    }
    let after = if field(&request, "system").is_some() {
        "system"
    } else {
        "messages"
    };
    let at = request
        .iter()
        .find(|(key, _)| *key == after.as_bytes())
        .map(|(key, _)| key.as_ptr() as usize - body.as_ptr() as usize)?;
    let head = &body[request_range.start..at.checked_sub(2)?];
    let system = field(&request, "system").map(|system| &body[system]);
    let mut markers = 0;
    if let Some(system) = system {
        let blocks = elements(system, 0..system.len())?;
        for block in blocks {
            let block = fields(system, block)?;
            if let Some(control) = field(&block, "cache_control") {
                if &system[control] != EPHEMERAL {
                    return None;
                }
                markers += 1;
            }
        }
        if automatic.is_some() && markers == 0 {
            return None;
        }
    }
    let mut tool_names = Vec::new();
    let raw_tools = field(&request, "tools").map(|range| &body[range]);
    let tools = match field(&request, "tools") {
        None => None,
        Some(range) => {
            let raw = &body[range.clone()];
            let tools = elements(body, range.clone())?;
            let mut last = None;
            for tool in &tools {
                let tool = fields(body, tool.clone())?;
                if keys(&tool).any(|key| !TOOL_FIELDS.iter().any(|known| known.as_bytes() == key)) {
                    return None;
                }
                tool_names.push(text(body, field(&tool, "name")?)?);
                last = Some(tool);
            }
            match (automatic, last) {
                (Some(control), Some(_)) => {
                    if markers + 2 > CACHE_BREAKPOINTS {
                        return None;
                    }
                    let close = tools.last()?.end - range.start - 1;
                    let mut out = Vec::with_capacity(raw.len() + control.len() + 17);
                    out.extend_from_slice(&raw[..close]);
                    out.extend_from_slice(b",\"cache_control\":");
                    out.extend_from_slice(control);
                    out.extend_from_slice(&raw[close..]);
                    Some(out)
                }
                _ => Some(raw.to_vec()),
            }
        }
    };
    let thinking = field(&request, "thinking")
        .filter(|thinking| &body[thinking.clone()] != b"null")
        .map(|thinking| fields(body, thinking))
        .map_or(Some(None), |thinking| thinking.map(Some))?;
    let output = field(&request, "output_config")
        .filter(|output| &body[output.clone()] != b"null")
        .map(|output| fields(body, output))
        .map_or(Some(None), |output| output.map(Some))?;
    let effort_updates = match field(&request, "effort_updates").map(|value| &body[value]) {
        None | Some(b"false") => false,
        Some(b"true") => true,
        Some(_) => return None,
    };
    let policy = fields(body, field(&rendering, "policy")?)?;
    let clearing_range = field(&policy, "clearing")?;
    let clearing_policy = if &body[clearing_range.clone()] == b"null" {
        None
    } else {
        let pair = elements(body, clearing_range)?;
        let [keep, at_least] = pair.as_slice() else {
            return None;
        };
        let keep = std::str::from_utf8(&body[keep.clone()])
            .ok()?
            .parse()
            .ok()?;
        let at_least = std::str::from_utf8(&body[at_least.clone()])
            .ok()?
            .parse()
            .ok()?;
        Some((keep, at_least))
    };
    let flag = |name: &str| -> Option<bool> {
        match &body[field(&policy, name)?] {
            b"true" => Some(true),
            b"false" => Some(false),
            _ => None,
        }
    };
    let clearing = flag("clears")?;
    let thinking_kept = &body[field(&policy, "thinking")?] == b"\"session\""
        && !flag("omit_custom_model_thinking")?;
    let clearing_floors = flag("clearing_cache_floors")?;
    let profile = fields(body, field(&rendering, "wire_profile")?)?;
    if &body[field(&profile, "enabled")?] != b"false" {
        return None;
    }
    let identity = fields(body, field(&profile, "identity")?)?;
    let optional = |name: &str| -> Option<Option<String>> {
        match field(&identity, name) {
            None => Some(None),
            Some(value) if &body[value.clone()] == b"null" => Some(None),
            Some(value) => text(body, value).map(Some),
        }
    };
    let tool_result_tokens = std::str::from_utf8(&body[field(&rendering, "tool_result_tokens")?])
        .ok()?
        .parse()
        .ok()?;
    Some(Template {
        agent: !tool_names.is_empty() || thinking.is_some(),
        cache_control: automatic,
        clearing,
        clearing_floors,
        clearing_policy,
        context_management: present(body, &request, "context_management"),
        effort_updates,
        head,
        model: {
            let model = field(&request, "model")?;
            model.start - request_range.start..model.end - request_range.start
        },
        raw_tools,
        thinking_kept,
        install: optional("installId")?,
        account: optional("accountUuid")?,
        profile_session: text(body, field(&profile, "session")?)?,
        structured_outputs: output
            .as_ref()
            .is_some_and(|output| present(body, output, "format")),
        system,
        system_markers: markers,
        thinking: thinking.is_some(),
        thinking_binding: thinking
            .as_ref()
            .is_some_and(|thinking| field(thinking, "block_binding").is_some()),
        thinking_updates: thinking.as_ref().is_some_and(|thinking| {
            field(thinking, "display").is_some_and(|display| &body[display] == b"\"updates\"")
        }),
        tool_names,
        tool_result_tokens,
        tools,
    })
}

type Results = Vec<(Range<usize>, u64)>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Speaker {
    User,
    Assistant,
    System,
}

fn wire_order(speakers: &[Speaker]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..speakers.len()).collect();
    for index in (0..order.len().saturating_sub(1)).rev() {
        let mut at = index;
        while at + 1 < order.len()
            && speakers[order[at]] == Speaker::System
            && speakers[order[at + 1]] == Speaker::User
        {
            order.swap(at, at + 1);
            at += 1;
        }
    }
    assert_eq!(
        order.len(),
        speakers.len(),
        "a wire order places every message"
    );
    order
}

fn message(
    bytes: &[u8],
    range: Range<usize>,
    results: &mut Results,
    thinking: &mut bool,
) -> Option<Speaker> {
    let message = fields(bytes, range)?;
    let [(b"role", role), (b"content", content)] = message.as_slice() else {
        return None;
    };
    let speaker = match &bytes[role.clone()] {
        b"\"user\"" => Speaker::User,
        b"\"assistant\"" => Speaker::Assistant,
        b"\"system\"" => Speaker::System,
        _ => return None,
    };
    for block in elements(bytes, content.clone())? {
        let block = fields(bytes, block)?;
        match block.as_slice() {
            [(b"type", kind), (b"text", value)] if &bytes[kind.clone()] == b"\"text\"" => {
                text(bytes, value.clone())?;
            }
            [(b"type", kind), (b"id", _), (b"name", _), (b"input", _)]
                if &bytes[kind.clone()] == b"\"tool_use\"" => {}
            [(b"type", kind), (b"thinking", _), (b"signature", _)]
                if &bytes[kind.clone()] == b"\"thinking\"" =>
            {
                *thinking = true;
            }
            [(b"type", kind), (b"data", _)] if &bytes[kind.clone()] == b"\"redacted_thinking\"" => {
                *thinking = true;
            }
            [
                (b"type", kind),
                (b"tool_use_id", _),
                (b"content", value),
                rest @ ..,
            ] if &bytes[kind.clone()] == b"\"tool_result\""
                && matches!(rest, [] | [(b"is_error", _)]) =>
            {
                if let Some(tokens) = text_result_tokens(&text(bytes, value.clone())?) {
                    results.push((value.clone(), tokens));
                }
            }
            _ => return None,
        }
    }
    Some(speaker)
}

fn container_free(bytes: &[u8], fields: &Fields<'_>) -> bool {
    !present(bytes, fields, "container")
}

struct Call {
    block: u64,
    id: String,
    name: String,
    result: Option<Vec<u8>>,
}

enum Phase {
    Ready,
    Tools { call: u64, calls: Vec<Call> },
}

struct Queued {
    block: Option<Vec<u8>>,
    turn: String,
}

struct Log<'a> {
    arena: Vec<u8>,
    clearing: bool,
    messages: Vec<Range<usize>>,
    speakers: Vec<Speaker>,
    names: &'a [String],
    open: Option<String>,
    phase: Phase,
    queued: Vec<Queued>,
    results: Vec<(usize, Range<usize>, u64)>,
    route: Option<String>,
    settled: bool,
    summary: Option<Vec<Vec<u8>>>,
    thinking: bool,
    tool_result_tokens: u64,
}

fn prompted(bytes: &[u8]) -> Option<Option<Vec<u8>>> {
    let prompt = fields(bytes, 0..bytes.len())?;
    if keys(&prompt).any(|key| !matches!(key, b"instruction" | b"instruction_revision")) {
        return None;
    }
    let range = field(&prompt, "instruction")?;
    if bytes.get(range.start) != Some(&b'"') {
        return Some(None);
    }
    let raw = &bytes[range];
    let mut out = Vec::with_capacity(raw.len() + 24);
    out.extend_from_slice(br#"{"type":"text","text":"#);
    out.extend_from_slice(raw);
    out.push(b'}');
    Some(Some(out))
}

fn user_message<'a>(blocks: impl Iterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut out = Vec::new();
    write_user_message(&mut out, blocks);
    out
}

fn write_user_message<'a>(out: &mut Vec<u8>, blocks: impl Iterator<Item = &'a [u8]>) {
    out.extend_from_slice(br#"{"role":"user","content":["#);
    for (index, block) in blocks.enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(block);
    }
    out.extend_from_slice(b"]}");
}

impl Log<'_> {
    fn push_known(&mut self, range: Range<usize>, speaker: Speaker, thinking: bool) {
        if thinking {
            self.thinking = true;
        }
        self.messages.push(range);
        self.speakers.push(speaker);
    }

    fn push(&mut self, message: &[u8]) -> Option<()> {
        let mut results = Vec::new();
        let speaker = self::message(message, 0..message.len(), &mut results, &mut self.thinking)?;
        let at = self.messages.len();
        if self.clearing {
            self.results.extend(
                results
                    .into_iter()
                    .map(|(range, tokens)| (at, range, tokens)),
            );
        }
        let start = self.arena.len();
        self.arena.extend_from_slice(message);
        self.messages.push(start..self.arena.len());
        self.speakers.push(speaker);
        assert_eq!(
            self.messages.len(),
            self.speakers.len(),
            "every message has its speaker"
        );
        Some(())
    }

    fn prompt(&mut self, turn: String, value: &[u8]) -> Option<()> {
        let block = prompted(value)?;
        self.open = Some(turn.clone());
        self.queued.push(Queued { block, turn });
        Some(())
    }

    fn close(&mut self) {
        if let Some(turn) = self.open.take() {
            self.queued.retain(|queued| queued.turn != turn);
        }
    }

    fn harness(&mut self, value: &[u8]) -> Option<()> {
        let decision = fields(value, 0..value.len())?;
        let [(tag, inner)] = decision.as_slice() else {
            return None;
        };
        match *tag {
            b"message" if matches!(self.phase, Phase::Ready) => {
                self.push(&value[inner.clone()])?;
            }
            b"admitted" if matches!(self.phase, Phase::Ready) => {
                let admitted = fields(value, inner.clone())?;
                let [(b"input", input)] = admitted.as_slice() else {
                    return None;
                };
                let input: usize = std::str::from_utf8(&value[input.clone()])
                    .ok()?
                    .parse()
                    .ok()?;
                if input >= self.queued.len() {
                    return None;
                }
                let block = self.queued.remove(input).block?;
                let start = self.arena.len();
                write_user_message(&mut self.arena, std::iter::once(block.as_slice()));
                self.push_known(start..self.arena.len(), Speaker::User, false);
            }
            b"admit" if matches!(self.phase, Phase::Ready) => self.admit(value, inner.clone())?,
            b"splice" if matches!(self.phase, Phase::Ready) && self.queued.is_empty() => {
                self.splice(value, inner.clone())?;
            }
            b"carried" => {
                let carried = fields(value, inner.clone())?;
                if !container_free(value, &carried) {
                    return None;
                }
            }
            tag if IGNORED_DECISIONS
                .iter()
                .any(|known| known.as_bytes() == tag)
                && !crate::sim::mutated(crate::sim::Mutation::SplicedHarnessDeclined) => {}
            _ => return None,
        }
        Some(())
    }

    /// Replaces messages `from..to` with the decision's messages, as the
    /// fold does, keeping each later message and its clearable results.
    fn splice(&mut self, value: &[u8], inner: Range<usize>) -> Option<()> {
        let splice = fields(value, inner)?;
        if keys(&splice).any(|key| !matches!(key, b"from" | b"to" | b"messages")) {
            return None;
        }
        let number = |name| -> Option<usize> {
            std::str::from_utf8(&value[field(&splice, name)?])
                .ok()?
                .parse()
                .ok()
        };
        let (from, to) = (number("from")?, number("to")?);
        if from > to || to > self.messages.len() {
            return None;
        }
        let messages = elements(value, field(&splice, "messages")?)?;
        let tail = self.messages.split_off(to);
        let speakers = self.speakers.split_off(to);
        self.messages.truncate(from);
        self.speakers.truncate(from);
        let mut later = Vec::new();
        self.results.retain(|(at, range, tokens)| {
            if *at >= to {
                later.push((*at - to, range.clone(), *tokens));
            }
            *at < from
        });
        for range in messages {
            self.push(&value[range])?;
        }
        let at = self.messages.len();
        self.messages.extend(tail);
        self.speakers.extend(speakers);
        self.results.extend(
            later
                .into_iter()
                .map(|(offset, range, tokens)| (at + offset, range, tokens)),
        );
        Some(())
    }

    fn admit(&mut self, value: &[u8], inner: Range<usize>) -> Option<()> {
        let admit = fields(value, inner)?;
        let [(b"input", input), (b"before", before), (b"after", after)] = admit.as_slice() else {
            return None;
        };
        let input: usize = std::str::from_utf8(&value[input.clone()])
            .ok()?
            .parse()
            .ok()?;
        if input >= self.queued.len() {
            return None;
        }
        let before = elements(value, before.clone())?;
        let after = elements(value, after.clone())?;
        let block = self.queued.remove(input).block?;
        let blocks = before
            .into_iter()
            .map(|range| &value[range])
            .chain(std::iter::once(block.as_slice()))
            .chain(after.into_iter().map(|range| &value[range]));
        self.push(&user_message(blocks))
    }

    fn summary(&mut self, bytes: &[u8]) -> Option<()> {
        let pair = elements(bytes, 0..bytes.len())?;
        let [decision, response] = pair.as_slice() else {
            return None;
        };
        let response = fields(bytes, response.clone())?;
        let decision = fields(bytes, decision.clone())?;
        let [(b"compacted", compacted)] = decision.as_slice() else {
            return None;
        };
        let compacted = fields(bytes, compacted.clone())?;
        if !container_free(bytes, &compacted) || !container_free(bytes, &response) {
            return None;
        }
        let mut messages = Vec::new();
        for range in elements(bytes, field(&compacted, "messages")?)? {
            messages.push(bytes[range].to_vec());
        }
        self.summary = Some(messages);
        Some(())
    }

    fn summarize(&mut self) -> Option<()> {
        let Some(messages) = self.summary.take() else {
            return Some(());
        };
        if !matches!(self.phase, Phase::Ready) {
            return None;
        }
        self.results.clear();
        self.messages.clear();
        self.speakers.clear();
        for message in messages {
            self.push(&message)?;
        }
        Some(())
    }

    fn output(&mut self, call: u64, blocks: &[Block]) -> Option<()> {
        if !matches!(self.phase, Phase::Ready) {
            return None;
        }
        let (Block::Native(envelope), content) = blocks.split_first()? else {
            return None;
        };
        let envelope = fields(envelope, 0..envelope.len()).and_then(|fields| {
            (field(&fields, "role").map(|role| &envelope[role]) == Some(&b"\"assistant\""[..])
                && container_free(envelope, &fields))
            .then_some(())
        })?;
        let () = envelope;
        if content.is_empty() {
            return None;
        }
        let start = self.arena.len();
        self.arena
            .extend_from_slice(br#"{"role":"assistant","content":["#);
        let mut calls = Vec::new();
        let mut has_thinking = false;
        for (index, block) in content.iter().enumerate() {
            if index > 0 {
                self.arena.push(b',');
            }
            match block {
                Block::Text(text) => {
                    self.arena.extend_from_slice(br#"{"type":"text","text":"#);
                    quoted(&mut self.arena, text)?;
                }
                Block::ToolUse { id, tool, input } => {
                    let name = self.names.get(usize::try_from(*tool).ok()?)?;
                    self.arena.extend_from_slice(br#"{"type":"tool_use","id":"#);
                    quoted(&mut self.arena, id)?;
                    self.arena.extend_from_slice(br#","name":"#);
                    quoted(&mut self.arena, name)?;
                    self.arena.extend_from_slice(br#","input":"#);
                    self.arena.extend_from_slice(input);
                    calls.push(Call {
                        block: index as u64 + 1,
                        id: id.clone(),
                        name: name.clone(),
                        result: None,
                    });
                }
                Block::Thinking { text, signature } => {
                    has_thinking = true;
                    self.arena
                        .extend_from_slice(br#"{"type":"thinking","thinking":"#);
                    quoted(&mut self.arena, text)?;
                    self.arena.extend_from_slice(br#","signature":"#);
                    quoted(&mut self.arena, &String::from_utf8_lossy(signature))?;
                }
                Block::Redacted(data) => {
                    has_thinking = true;
                    self.arena
                        .extend_from_slice(br#"{"type":"redacted_thinking","data":"#);
                    quoted(&mut self.arena, &String::from_utf8_lossy(data))?;
                }
                Block::Native(_) | Block::Retrieve(_) => return None,
            }
            self.arena.push(b'}');
        }
        self.arena.extend_from_slice(b"]}");
        self.push_known(start..self.arena.len(), Speaker::Assistant, has_thinking);
        if !calls.is_empty() {
            self.phase = Phase::Tools { call, calls };
        }
        Some(())
    }

    fn result(&mut self, call: u64, block: u64, bytes: &[u8]) -> Option<()> {
        let Phase::Tools { call: open, calls } = &mut self.phase else {
            return None;
        };
        if *open != call {
            return None;
        }
        let target = calls.iter_mut().find(|known| known.block == block)?;
        if target.result.is_some() {
            return None;
        }
        let wire = fields(bytes, 0..bytes.len())?;
        if keys(&wire).any(|key| {
            !matches!(
                key,
                b"output" | b"success" | b"structured_result" | b"metadata" | b"process_trace"
            )
        }) {
            return None;
        }
        let output_range = field(&wire, "output")?;
        if bytes.get(output_range.start) != Some(&b'"') {
            return None;
        }
        let error = match &bytes[field(&wire, "success")?] {
            b"true" => false,
            b"false" => true,
            _ => return None,
        };
        let limit = match target.name.as_str() {
            "Read" => None,
            "exec" | "wait" => Some(self.tool_result_tokens),
            _ => Some(crate::agent::DIRECT_TOOL_RESULT_TOKEN_LIMIT),
        };
        let raw_output = &bytes[output_range.clone()];
        let fits_raw = !self.clearing
            && limit.is_none_or(|limit| {
                (raw_output.len().saturating_sub(2) as u64) <= limit.saturating_mul(4)
            });
        let mut out = Vec::with_capacity(raw_output.len() + target.id.len() + 64);
        out.extend_from_slice(br#"{"type":"tool_result","tool_use_id":"#);
        quoted(&mut out, &target.id)?;
        out.extend_from_slice(br#","content":"#);
        if fits_raw {
            out.extend_from_slice(raw_output);
        } else {
            let output = text(bytes, output_range)?;
            let content = match limit {
                None => output,
                Some(limit) => {
                    match crate::agent::bound_tool_result(ToolResultContent::Text(output), limit).0
                    {
                        ToolResultContent::Text(text) => text,
                        ToolResultContent::Blocks(_) => return None,
                    }
                }
            };
            quoted(&mut out, &content)?;
        }
        if error || target.name == "Bash" {
            out.extend_from_slice(if error {
                br#","is_error":true"#
            } else {
                br#","is_error":false"#
            });
        }
        out.push(b'}');
        target.result = Some(out);
        if calls.iter().any(|call| call.result.is_none()) {
            return Some(());
        }
        let Phase::Tools { calls, .. } = std::mem::replace(&mut self.phase, Phase::Ready) else {
            return None;
        };
        let start = self.arena.len();
        self.arena
            .extend_from_slice(br#"{"role":"user","content":["#);
        for (index, call) in calls.into_iter().enumerate() {
            if index > 0 {
                self.arena.push(b',');
            }
            self.arena.extend_from_slice(&call.result?);
        }
        self.arena.extend_from_slice(b"]}");
        let range = start..self.arena.len();
        if self.clearing {
            let msg = self.arena[range.clone()].to_vec();
            self.arena.truncate(start);
            self.push(&msg)
        } else {
            self.push_known(range, Speaker::User, false);
            Some(())
        }
    }

    fn cleared(&mut self, cleared: usize) -> Option<()> {
        let mut at = 0;
        while at < cleared {
            let message = self.results[at].0;
            let end = at
                + self.results[at..cleared]
                    .iter()
                    .take_while(|result| result.0 == message)
                    .count();
            let old_range = self.messages[message].clone();
            let new_start = self.arena.len();
            let mut from = 0;
            for (_, range, _) in &self.results[at..end] {
                let seg_start = old_range.start + from;
                let seg_end = old_range.start + range.start;
                self.arena.extend_from_within(seg_start..seg_end);
                quoted(&mut self.arena, CLEARED)?;
                from = range.end;
            }
            self.arena
                .extend_from_within(old_range.start + from..old_range.end);
            self.messages[message] = new_start..self.arena.len();
            at = end;
        }
        Some(())
    }

    fn floor_blocks(&self, floors: [Option<usize>; 2]) -> Vec<(usize, usize)> {
        let mut blocks = Vec::new();
        for floor in floors.into_iter().flatten() {
            let limit = floor.min(self.messages.len());
            let found = (0..limit).rev().find_map(|msg_idx| {
                let raw = &self.arena[self.messages[msg_idx].clone()];
                let msg_fields = fields(raw, 0..raw.len())?;
                let content = field(&msg_fields, "content")?;
                let items = elements(raw, content)?;
                items.into_iter().rev().find_map(|item| {
                    let block = fields(raw, item.clone())?;
                    let kind = &raw[field(&block, "type")?];
                    if kind == b"\"thinking\"" || kind == b"\"redacted_thinking\"" {
                        return None;
                    }
                    if kind == b"\"text\""
                        && field(&block, "text").is_some_and(|value| &raw[value] == b"\"\"")
                    {
                        return None;
                    }
                    if field(&block, "cache_control").is_some() {
                        return None;
                    }
                    Some((msg_idx, item.end.checked_sub(1)?))
                })
            });
            if let Some(at) = found
                && !blocks.contains(&at)
            {
                blocks.push(at);
            }
        }
        blocks
    }

    fn apply_floor_blocks(&mut self, blocks: &[(usize, usize)], control: &[u8]) {
        for &(msg_idx, close) in blocks {
            let old = self.messages[msg_idx].clone();
            let new_start = self.arena.len();
            self.arena.extend_from_within(old.start..old.start + close);
            self.arena.extend_from_slice(b",\"cache_control\":");
            self.arena.extend_from_slice(control);
            self.arena.extend_from_within(old.start + close..old.end);
            self.messages[msg_idx] = new_start..self.arena.len();
        }
    }
}

fn release_system_marker(system: &[u8]) -> Option<Vec<u8>> {
    let mut parsed: serde_json::Value = serde_json::from_slice(system).ok()?;
    let blocks = parsed.as_array_mut()?;
    let marked = blocks
        .iter()
        .filter(|block| block.get("cache_control").is_some())
        .count();
    let block = if marked >= 2 {
        blocks
            .iter_mut()
            .filter_map(serde_json::Value::as_object_mut)
            .find(|block| block.contains_key("cache_control"))?
    } else {
        blocks
            .iter_mut()
            .rev()
            .filter_map(serde_json::Value::as_object_mut)
            .find(|block| block.contains_key("cache_control"))?
    };
    block.remove("cache_control");
    serde_json::to_vec(&parsed).ok()
}

#[expect(clippy::too_many_lines, reason = "one pass over the live entries")]
async fn walk(
    gates: &GateSession,
    digest: nanocode_gatelog::Hash,
    log: &mut Log<'_>,
) -> Result<Option<()>, String> {
    let live = gates.live().map_err(|error| format!("{error:?}"))?;
    for live in live.iter() {
        let entry = &live.entry;
        if log.summary.is_some() {
            match entry {
                Entry::Seen(_) => {
                    if log.summarize().is_none() {
                        return Ok(None);
                    }
                    continue;
                }
                Entry::Value { .. } | Entry::Close(_) => {}
                Entry::Input { class, .. } if !matches!(class, InputClass::Harness) => {}
                _ => continue,
            }
        }
        if matches!(
            entry,
            Entry::Input { .. } | Entry::Output { .. } | Entry::Result { .. }
        ) {
            log.settled = false;
        }
        let applied = match entry {
            Entry::Template(found) => (*found == digest).then(|| log.route = None),
            Entry::Input { class, content, .. } => {
                if matches!(content, Content::Workspace { .. }) {
                    return Ok(None);
                }
                let bytes = gates
                    .bytes(content)
                    .await
                    .map_err(|error| format!("{error:?}"))?;
                let (turn, value) = unframed_slices(*class, &bytes)?;
                match class {
                    InputClass::Prompt => log.prompt(turn.to_owned(), value),
                    InputClass::Harness => log.harness(value),
                    _ => None,
                }
            }
            Entry::Output { call, blocks } => log.output(*call, blocks),
            Entry::Result {
                call,
                block,
                content,
                ..
            } => {
                if matches!(content, Content::Workspace { .. }) {
                    return Ok(None);
                }
                let bytes = gates
                    .bytes(content)
                    .await
                    .map_err(|error| format!("{error:?}"))?;
                log.result(*call, *block, &bytes)
            }
            Entry::Value { what, bytes } => match what {
                ValueKind::Route => String::from_utf8(bytes.clone()).ok().map(|model| {
                    log.route = Some(model);
                }),
                ValueKind::Time | ValueKind::Id | ValueKind::ContextNotice | ValueKind::TurnCost => Some(()),
            },
            Entry::Summary(content) => {
                let bytes = gates
                    .bytes(content)
                    .await
                    .map_err(|error| format!("{error:?}"))?;
                log.summary(&bytes)
            }
            Entry::Seen(_) | Entry::Tools(_) => Some(()),
            Entry::Close(outcome) => (!matches!(outcome, Outcome::Interrupted)).then(|| {
                log.close();
                log.settled = true;
            }),
        };
        if applied.is_none() {
            return Ok(None);
        }
    }
    Ok(log.summarize())
}

pub async fn spliced_session(
    gates: GateSession,
    names: Vec<String>,
    turn: &str,
    prompt: &Prompt,
) -> Result<Resumed, String> {
    spliced_inner(gates, names, turn, prompt)
        .await
        .map(|(resumed, _)| resumed)
}

pub async fn spliced_resumable(
    gates: GateSession,
    names: Vec<String>,
    turn: &str,
    prompt: &Prompt,
) -> Result<(Resumed, GateSession), String> {
    spliced_inner(gates, names, turn, prompt).await
}

pub async fn spliced(
    store: Arc<dyn GateStore>,
    session: Session,
    policy: Policy,
    names: Vec<String>,
    turn: &str,
    prompt: &Prompt,
) -> Result<Resumed, String> {
    let gates = GateSession::read(Arc::clone(&store), session, policy)
        .await
        .map_err(|error| format!("{error:?}"))?;
    spliced_inner(gates, names, turn, prompt)
        .await
        .map(|(resumed, _)| resumed)
}

async fn spliced_inner(
    mut gates: GateSession,
    mut names: Vec<String>,
    turn: &str,
    prompt: &Prompt,
) -> Result<(Resumed, GateSession), String> {
    let session_id = gates.session().id().to_owned();
    let store = Arc::clone(gates.store());
    let live = gates.live().map_err(|error| format!("{error:?}"))?;
    if live.seen(&prompt_id(turn)) {
        return Ok((
            Resumed::Declined("the log already holds this prompt"),
            gates,
        ));
    }
    let Some(digest) = live.template() else {
        return Ok((
            Resumed::Declined("the live context holds no template"),
            gates,
        ));
    };
    if !gates
        .unresolved()
        .map_err(|error| format!("{error:?}"))?
        .is_empty()
    {
        return Ok((
            Resumed::Declined("the live context holds open effects"),
            gates,
        ));
    }
    let PromptInput::Text(instruction) = &prompt.instruction else {
        return Ok((Resumed::Declined(SHAPE), gates));
    };
    if !prompt.transcript().is_empty() {
        return Ok((Resumed::Declined(SHAPE), gates));
    }
    let body = store
        .template(&digest)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the live template is missing")?;
    let Some(template) = template(&body) else {
        return Ok((Resumed::Declined(SHAPE), gates));
    };
    for name in &template.tool_names {
        if !names.contains(name) {
            names.push(name.clone());
        }
    }
    if !template.clearing
        && !crate::sim::mutated(crate::sim::Mutation::SplicedPromptDropped)
        && let Some((snapshot, route_bytes)) = gates.held_exact_fold(
            <crate::durability::ClaudeFold as nanocode_durability_core::DurableFold>::FAMILY,
            <crate::durability::ClaudeFold as nanocode_durability_core::DurableFold>::FORMAT,
            digest,
        )
        && let Ok((folded, _)) =
            nanocode_durability_core::Folded::<crate::durability::ClaudeFold>::open(
                Some(snapshot),
                Vec::new(),
                |_| {
                    Err(nanocode_durability_core::FoldError::Decode {
                        seq: 0,
                        reason: String::new(),
                    })
                },
            )
    {
        let mut rendered = Vec::new();
        if folded
            .state()
            .render_spliced(template.thinking_kept, &mut rendered)
        {
            let route = route_bytes
                .as_deref()
                .and_then(|bytes| std::str::from_utf8(bytes).ok());
            let identity = SubscriptionIdentity {
                install_id: template.install.clone(),
                account_uuid: template.account.clone(),
                ..SubscriptionIdentity::default()
            };
            let user_id = identity
                .api_user_id(&template.profile_session)
                .map_err(|error| error.to_string())?;
            let size = template.head.len()
                + template.system.map_or(0, <[u8]>::len)
                + template.tools.as_ref().map_or(0, Vec::len)
                + rendered.len()
                + instruction.len()
                + user_id.len()
                + 256;
            let mut out = Vec::with_capacity(size);
            match route {
                None => out.extend_from_slice(template.head),
                Some(model) => {
                    out.extend_from_slice(&template.head[..template.model.start]);
                    quoted(&mut out, model).ok_or("the routed model does not encode")?;
                    out.extend_from_slice(&template.head[template.model.end..]);
                }
            }
            if let Some(system) = template.system {
                out.extend_from_slice(b",\"system\":");
                out.extend_from_slice(system);
            }
            out.extend_from_slice(b",\"messages\":[");
            out.extend_from_slice(&rendered);
            out.extend_from_slice(br#",{"role":"user","content":[{"type":"text","text":"#);
            quoted(&mut out, instruction).ok_or("the prompt does not encode")?;
            out.extend_from_slice(b"}]}],");
            if let Some(tools) = &template.tools {
                out.extend_from_slice(b"\"tools\":");
                out.extend_from_slice(tools);
                out.push(b',');
            }
            out.extend_from_slice(b"\"metadata\":{\"user_id\":");
            quoted(&mut out, &user_id).ok_or("the metadata does not encode")?;
            out.extend_from_slice(b"},\"stream\":true}");
            let body = String::from_utf8(out).map_err(|error| error.to_string())?;
            let wire = PreparedWire::spliced(
                String::new(),
                SplicedWire {
                    agent: template.agent,
                    context_management: template.context_management,
                    effort_updates: template.effort_updates,
                    mid_conversation_system: false,
                    structured_outputs: template.structured_outputs,
                    thinking: template.thinking,
                    thinking_binding: template.thinking_binding,
                    thinking_updates: template.thinking_updates,
                },
            );
            let mut headers = messages_headers(HeaderMap::new(), &wire, None, &session_id, false)
                .map_err(|error| error.to_string())?;
            headers
                .entry("anthropic-version")
                .or_insert(HeaderValue::from_static(ANTHROPIC_VERSION));
            headers.append(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            return Ok((Resumed::Rendered { body, headers }, gates));
        }
    }
    gates
        .tool_table(&crate::durability::ClaudeExtract::new(names.clone()))
        .map_err(|error| format!("{error:?}"))?;
    let entries = gates.live().map_err(|error| format!("{error:?}"))?.len();
    let mut log = Log {
        arena: Vec::with_capacity(entries.saturating_mul(256)),
        clearing: template.clearing,
        messages: Vec::with_capacity(entries / 2 + 4),
        speakers: Vec::with_capacity(entries / 2 + 4),
        names: &names,
        open: None,
        phase: Phase::Ready,
        queued: Vec::new(),
        results: Vec::new(),
        route: None,
        settled: true,
        summary: None,
        thinking: false,
        tool_result_tokens: template.tool_result_tokens,
    };
    if walk(&gates, digest, &mut log).await?.is_none()
        || log.open.is_some()
        || !log.settled
        || !log.queued.is_empty()
        || !matches!(log.phase, Phase::Ready)
        || log.messages.is_empty()
    {
        return Ok((Resumed::Declined(SHAPE), gates));
    }
    if log.thinking && !template.thinking_kept {
        return Ok((Resumed::Declined(SHAPE), gates));
    }
    let mut system_owned = None;
    let mut system_markers = template.system_markers;
    let mut placed_floors = 0usize;
    if template.clearing {
        let tokens = log
            .results
            .iter()
            .map(|result| result.2)
            .collect::<Vec<_>>();
        let (previous, cleared) = cleared_through(&tokens, template.clearing_policy);
        let floors = if cleared > 0 && template.clearing_floors && template.cache_control.is_some()
        {
            if log.speakers.contains(&Speaker::System) {
                return Ok((Resumed::Declined(SHAPE), gates));
            }
            [
                previous.and_then(|at| log.results.get(at).map(|result| result.0)),
                log.results.get(cleared).map(|result| result.0),
            ]
        } else {
            [None; 2]
        };
        log.cleared(cleared)
            .ok_or("a cleared tool result does not encode")?;
        if let Some(control) = template.cache_control
            && floors.iter().any(Option::is_some)
        {
            let blocks = log.floor_blocks(floors);
            let mut spare = CACHE_BREAKPOINTS.saturating_sub(system_markers + 1);
            if blocks.len() > spare
                && system_markers > 0
                && let Some(system) = template.system
                && let Some(updated) = release_system_marker(system)
            {
                system_owned = Some(updated);
                system_markers -= 1;
                spare += 1;
            }
            placed_floors = blocks.len().min(spare);
            log.apply_floor_blocks(&blocks[..placed_floors], control);
        }
    }
    let system_bytes = system_owned.as_deref().or(template.system);
    let tools_bytes = if template.cache_control.is_some()
        && system_markers + placed_floors + 2 > CACHE_BREAKPOINTS
    {
        template.raw_tools
    } else {
        template.tools.as_deref()
    };
    let identity = SubscriptionIdentity {
        install_id: template.install.clone(),
        account_uuid: template.account.clone(),
        ..SubscriptionIdentity::default()
    };
    let user_id = identity
        .api_user_id(&template.profile_session)
        .map_err(|error| error.to_string())?;
    let size = template.head.len()
        + system_bytes.map_or(0, <[u8]>::len)
        + tools_bytes.map_or(0, <[u8]>::len)
        + log
            .messages
            .iter()
            .map(|message| message.len() + 1)
            .sum::<usize>()
        + instruction.len()
        + user_id.len()
        + 256;
    let mut out = Vec::with_capacity(size);
    match &log.route {
        None => out.extend_from_slice(template.head),
        Some(model) => {
            out.extend_from_slice(&template.head[..template.model.start]);
            quoted(&mut out, model).ok_or("the routed model does not encode")?;
            out.extend_from_slice(&template.head[template.model.end..]);
        }
    }
    if let Some(system) = system_bytes {
        out.extend_from_slice(b",\"system\":");
        out.extend_from_slice(system);
    }
    if !crate::sim::mutated(crate::sim::Mutation::SplicedPromptDropped) {
        let start = log.arena.len();
        log.arena
            .extend_from_slice(br#"{"role":"user","content":[{"type":"text","text":"#);
        quoted(&mut log.arena, instruction).ok_or("the prompt does not encode")?;
        log.arena.extend_from_slice(b"}]}");
        log.push_known(start..log.arena.len(), Speaker::User, false);
    }
    out.extend_from_slice(b",\"messages\":[");
    for (index, at) in wire_order(&log.speakers).into_iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(&log.arena[log.messages[at].clone()]);
    }
    out.extend_from_slice(b"],");
    if let Some(tools) = tools_bytes {
        out.extend_from_slice(b"\"tools\":");
        out.extend_from_slice(tools);
        out.push(b',');
    }
    out.extend_from_slice(b"\"metadata\":{\"user_id\":");
    quoted(&mut out, &user_id).ok_or("the metadata does not encode")?;
    out.extend_from_slice(b"},\"stream\":true}");
    let body = String::from_utf8(out).map_err(|error| error.to_string())?;
    let wire = PreparedWire::spliced(
        String::new(),
        SplicedWire {
            agent: template.agent,
            context_management: template.context_management,
            effort_updates: template.effort_updates,
            mid_conversation_system: log.speakers.contains(&Speaker::System),
            structured_outputs: template.structured_outputs,
            thinking: template.thinking,
            thinking_binding: template.thinking_binding,
            thinking_updates: template.thinking_updates,
        },
    );
    let mut headers = messages_headers(HeaderMap::new(), &wire, None, &session_id, false)
        .map_err(|error| error.to_string())?;
    headers
        .entry("anthropic-version")
        .or_insert(HeaderValue::from_static(ANTHROPIC_VERSION));
    headers.append(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Ok((Resumed::Rendered { body, headers }, gates))
}

#[doc(hidden)]
pub fn check_spliced_clearing_floors(
    results: usize,
    bytes_per_result: usize,
    keep: usize,
    at_least: u64,
) -> Result<(usize, usize), String> {
    let mut log = Log {
        arena: Vec::new(),
        clearing: true,
        messages: Vec::new(),
        speakers: Vec::new(),
        names: &[],
        open: None,
        phase: Phase::Ready,
        queued: Vec::new(),
        results: Vec::new(),
        route: None,
        settled: false,
        summary: None,
        thinking: true,
        tool_result_tokens: 20_000,
    };
    let payload = "x".repeat(bytes_per_result);
    for idx in 0..results {
        let user = format!(
            "{{\"role\":\"user\",\"content\":[{{\"type\":\"text\",\"text\":\"turn {idx}\"}}]}}"
        );
        log.push(user.as_bytes()).ok_or("push user failed")?;
        let asst = format!(
            "{{\"role\":\"assistant\",\"content\":[{{\"type\":\"tool_use\",\"id\":\"tu_{idx}\",\"name\":\"Read\",\"input\":{{\"path\":\"f{idx}\"}}}}]}}"
        );
        log.push(asst.as_bytes()).ok_or("push assistant failed")?;
        let res = format!(
            "{{\"role\":\"user\",\"content\":[{{\"type\":\"tool_result\",\"tool_use_id\":\"tu_{idx}\",\"content\":\"{payload}\"}}]}}"
        );
        log.push(res.as_bytes()).ok_or("push tool_result failed")?;
    }
    let tokens = log
        .results
        .iter()
        .map(|result| result.2)
        .collect::<Vec<_>>();
    let (previous, cleared) = cleared_through(&tokens, Some((keep, at_least)));
    if cleared == 0 {
        return Err("expected clearing to trigger".to_owned());
    }
    let floors = [
        previous.and_then(|at| log.results.get(at).map(|result| result.0)),
        log.results.get(cleared).map(|result| result.0),
    ];
    log.cleared(cleared).ok_or("log.cleared failed")?;
    let blocks = log.floor_blocks(floors);
    let control = br#"{"type":"ephemeral"}"#;
    let placed = blocks.len().min(CACHE_BREAKPOINTS.saturating_sub(2));
    log.apply_floor_blocks(&blocks[..placed], control);
    for msg in &log.messages {
        let raw = &log.arena[msg.clone()];
        let parsed: serde_json::Value =
            serde_json::from_slice(raw).map_err(|error| format!("invalid spliced msg: {error}"))?;
        if !parsed.is_object() {
            return Err("spliced message is not a JSON object".to_owned());
        }
    }
    Ok((cleared, placed))
}
