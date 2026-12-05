use crate::{ContentBlock, ToolResultContent, WireMessage};

use super::history::{History, HistoryMessage};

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

pub(crate) fn cleared_through(
    tokens: &[u64],
    policy: Option<(usize, u64)>,
) -> (Option<usize>, usize) {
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
    let mut out = Vec::new();
    for (message, entry) in messages.iter().enumerate() {
        entry.push_result_tokens(message, result_tokens, &mut out);
    }
    out
}

pub(super) fn clear_tool_results_cached(
    messages: &mut History,
    policy: Option<(usize, u64)>,
    cache: Option<&crate::WireCache>,
    already_cleared: usize,
) -> ([Option<usize>; 2], usize) {
    let mut cached = cache
        .and_then(crate::WireCache::clearing)
        .unwrap_or_default();
    cached.ensure_policy(policy, KEEP_TOOL_RESULTS, CLEAR_AT_LEAST_TOKENS);
    let known = cached.known_stamped(messages, Some(messages.wire_stamp()));
    cached.truncate(known);
    let known = cached.len();
    let mut fresh = Vec::new();
    for (message, entry) in messages.iter().enumerate().skip(known) {
        fresh.clear();
        entry.push_result_tokens(message, result_tokens, &mut fresh);
        cached.push(entry.wire_id(), &fresh);
    }
    debug_assert_eq!(
        cached.entries(),
        &scan_results(messages)[cached.pruned()..],
        "clearing cache diverged"
    );
    let (previous, cleared) =
        cached.cleared_through(policy, KEEP_TOOL_RESULTS, CLEAR_AT_LEAST_TOKENS);
    let base = cached.pruned();
    let results = cached.entries();
    let mut at = if crate::sim::mutated(crate::sim::Mutation::WireStampStale) {
        cleared
    } else {
        already_cleared.min(cleared)
    };
    let mut settled = at;
    let mut updated_ids: Vec<(usize, Option<u64>)> = Vec::new();
    if at < base {
        let pruned = cached.pruned_entries();
        let mut p = at;
        while p < base.min(cleared) {
            let message = pruned[p].0;
            let whole = pruned[p..]
                .iter()
                .take_while(|result| result.0 == message)
                .count();
            let end = p + whole.min(base.min(cleared) - p);
            if end - p == whole {
                if messages.clear_wire_at(message) {
                    updated_ids.push((message, messages[message].wire_id()));
                }
                settled = end;
            } else {
                let slice: Vec<(usize, usize, u64)> =
                    pruned[p..end].iter().map(|&(m, b)| (m, b, 0)).collect();
                clear(&mut messages[message].make_mut().content, &slice);
                updated_ids.push((message, messages[message].wire_id()));
            }
            p = end;
        }
        at = base.min(cleared);
    }
    while at < cleared {
        let message = results[at - base].0;
        let whole = results[at - base..]
            .iter()
            .take_while(|result| result.0 == message)
            .count();
        let end = at + whole.min(cleared - at);
        if end - at == whole {
            if messages.clear_wire_at(message) {
                updated_ids.push((message, messages[message].wire_id()));
            }
            settled = end;
        } else {
            clear(
                &mut messages[message].make_mut().content,
                &results[at - base..end - base],
            );
            updated_ids.push((message, messages[message].wire_id()));
        }
        at = end;
    }
    let floors = if cleared == 0 {
        [None; 2]
    } else {
        [
            previous.map(|at| results[at - base].0),
            results.get(cleared - base).map(|result| result.0),
        ]
    };
    if let Some(prev) = previous {
        cached.prune_before(prev.min(settled));
    }
    for (message, id) in updated_ids {
        cached.set_id(message, id);
    }
    cached.set_stamp(Some(messages.wire_stamp()));
    if let Some(cache) = cache {
        cache.keep_clearing(cached);
    }
    (floors, settled)
}

fn clear(content: &mut [ContentBlock], blocks: &[(usize, usize, u64)]) {
    for &(_, block, _) in blocks {
        if let ContentBlock::ToolResult { content, .. } = &mut content[block] {
            *content = ToolResultContent::Text(CLEARED.to_owned());
        }
    }
}
