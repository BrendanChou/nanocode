use crate::{ContentBlock, ToolResultContent, WireMessage};

use super::history::HistoryMessage;

pub(crate) const CLEARED: &str = "[Old tool result content cleared]";
const CLEAR_AT_LEAST_TOKENS: u64 = 20_000;
const KEEP_TOOL_RESULTS: usize = 12;
const MIN_CLEARABLE_CHARS: usize = 64;

pub(super) fn result_tokens(block: &ContentBlock) -> Option<u64> {
    let ContentBlock::ToolResult { content, .. } = block else {
        return None;
    };
    let (chars, tokens) = match content {
        ToolResultContent::Text(text) => return text_result_tokens(text),
        ToolResultContent::Blocks(blocks) => {
            if blocks.iter().any(|block| block["type"] != "text") {
                return None;
            }
            blocks.iter().fold((0, 0), |(chars, tokens), block| {
                let text = block["text"].as_str().unwrap_or_default();
                (
                    chars + text.chars().count(),
                    tokens + super::estimate_text_tokens(text),
                )
            })
        }
    };
    (chars >= MIN_CLEARABLE_CHARS).then_some(tokens)
}

pub(crate) fn cleared_through(tokens: &[u64], policy: Option<(usize, u64)>) -> (Option<usize>, usize) {
    let (keep, at_least_tokens) = policy.unwrap_or((KEEP_TOOL_RESULTS, CLEAR_AT_LEAST_TOKENS));
    let mut cleared = 0;
    let mut previous = None;
    let mut pending = 0;
    for seen in keep + 1..=tokens.len() {
        pending += tokens[seen - keep - 1];
        if pending >= at_least_tokens {
            previous = Some(cleared);
            cleared = seen - keep;
            pending = 0;
        }
    }
    (previous, cleared)
}

pub(crate) fn text_result_tokens(text: &str) -> Option<u64> {
    (text.chars().count() >= MIN_CLEARABLE_CHARS).then(|| super::estimate_text_tokens(text))
}

fn scan_results(messages: &[HistoryMessage]) -> Vec<(usize, usize, u64)> {
    messages
        .iter()
        .enumerate()
        .flat_map(|(message, entry)| {
            entry
                .result_tokens(result_tokens)
                .iter()
                .map(move |&(block, tokens)| (message, block, tokens))
                .collect::<Vec<_>>()
        })
        .collect()
}

pub(super) fn clear_tool_results_cached(
    messages: &mut [HistoryMessage],
    policy: Option<(usize, u64)>,
    cache: Option<&crate::WireCache>,
) -> [Option<usize>; 2] {
    let mut cached = cache.and_then(crate::WireCache::clearing);
    let known = cached.as_ref().map_or(0, |c| c.known(messages));

    let mut results: Vec<(usize, usize, u64)> = if let Some(ref mut c) = cached {
        c.truncate(known);
        c.entries().to_vec()
    } else {
        Vec::new()
    };

    for (message, entry) in messages.iter().enumerate().skip(if cached.is_some() { known } else { 0 }) {
        let new_entries: Vec<(usize, usize, u64)> = entry
            .result_tokens(result_tokens)
            .iter()
            .map(|&(block, tokens)| (message, block, tokens))
            .collect();
        if let Some(ref mut c) = cached {
            c.push(entry.wire_id(), &new_entries);
        }
        results.extend(new_entries);
    }

    debug_assert_eq!(results, scan_results(messages), "clearing cache diverged");

    let tokens: Vec<u64> = results.iter().map(|r| r.2).collect();
    let (previous, cleared) = cleared_through(&tokens, policy);

    let mut at = 0;
    while at < cleared {
        let message = results[at].0;
        let end = at
            + results[at..cleared]
                .iter()
                .take_while(|result| result.0 == message)
                .count();
        let blocks = &results[at..end];
        if end - at == messages[message].result_tokens(result_tokens).len() {
            messages[message] = messages[message].cleared();
        } else {
            clear(&mut messages[message].make_mut().content, blocks);
        }
        at = end;
    }

    if let Some(c) = cached {
        if let Some(w) = cache {
            w.keep_clearing(c);
        }
    }

    [
        previous.map(|at| results[at].0),
        results.get(cleared).map(|result| result.0),
    ]
}

fn clear(content: &mut [ContentBlock], blocks: &[(usize, usize, u64)]) {
    for &(_, block, _) in blocks {
        if let ContentBlock::ToolResult { content, .. } = &mut content[block] {
            *content = ToolResultContent::Text(CLEARED.to_owned());
        }
    }
}
