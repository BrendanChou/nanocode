use std::collections::HashMap;

use crate::{
    ContentBlock, ToolResultContent, WireMessage,
    prompt::{IMAGE_UNPROCESSABLE, IMAGE_URL_UNSUPPORTED, ImageResolution, prepare_base64},
};
use nanocode_agent_core::NanocodeError;
use nanocode_durability::{BlobUrl, agent_store_error, base64_data_url};
use nanocode_tool_host::image::{ImageHistory, ImageWindow};
use serde_json::{Value, json};

use super::history::{History, HistoryMessage};

pub(super) async fn prepare_tool_images(
    content: &mut ToolResultContent,
    resolution: ImageResolution,
    images: &ImageHistory,
) -> Result<(), NanocodeError> {
    let ToolResultContent::Blocks(blocks) = content else {
        return Ok(());
    };
    for block in blocks.iter_mut().filter(|block| block["type"] == "image") {
        match block["source"]["type"].as_str() {
            Some("url") if is_blob(&block["source"]) => {
                if images.is_inlined() {
                    let url = block["source"]["url"].as_str().unwrap_or_default();
                    let inlined = images.inline(url).await.map_err(agent_store_error)?;
                    match inlined.as_deref().and_then(base64_data_url) {
                        Some((media_type, data)) => {
                            block["source"] = json!({
                                "type": "base64",
                                "media_type": media_type,
                                "data": data,
                            });
                        }
                        None => {
                            let mut text = json!({"type": "text", "text": IMAGE_UNPROCESSABLE});
                            if let Some(control) = block.get("cache_control") {
                                text["cache_control"] = control.clone();
                            }
                            *block = text;
                        }
                    }
                }
            }
            Some("url") => *block = json!({"type": "text", "text": IMAGE_URL_UNSUPPORTED}),
            Some("base64") => {
                let data = match block["source"]["data"].take() {
                    Value::String(data) => data,
                    _ => String::new(),
                };
                match prepare_base64(&data, resolution).await {
                    Ok((data, media_type)) => {
                        let url = format!("data:{media_type};base64,{data}");
                        block["source"] = match images
                            .store(&url)
                            .await
                            .map_err(agent_store_error)?
                        {
                            Some(blob) => json!({"type": "url", "url": blob}),
                            None => {
                                json!({"type": "base64", "media_type": media_type, "data": data})
                            }
                        };
                    }
                    Err(omission) => *block = json!({"type": "text", "text": omission}),
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn is_blob(source: &Value) -> bool {
    source["url"].as_str().is_some_and(BlobUrl::is_blob_url)
}

fn reference(source: &Value) -> String {
    match source["type"].as_str() {
        Some("base64") => format!("data:{}", source["media_type"].as_str().unwrap_or("image")),
        Some("url") => source["url"].as_str().unwrap_or_default().to_owned(),
        Some("file") => source["file_id"].as_str().unwrap_or_default().to_owned(),
        _ => source.to_string(),
    }
}

pub(super) fn message_images(message: &crate::Message) -> usize {
    image_sources(message).count()
}

fn image_total(message: &HistoryMessage) -> usize {
    if !message.mentions("image") {
        return 0;
    }
    image_sources(&message.view()).count()
}

fn image_sources(message: &crate::Message) -> impl Iterator<Item = &Value> {
    message.content.iter().flat_map(|block| match block {
        ContentBlock::Image { source, .. } => vec![source],
        ContentBlock::ToolResult {
            content: ToolResultContent::Blocks(blocks),
            ..
        } => blocks
            .iter()
            .filter(|block| block["type"] == "image")
            .map(|block| &block["source"])
            .collect(),
        _ => Vec::new(),
    })
}

#[derive(Clone)]
enum Rewrite {
    Omit(String),
    Inline(Value),
}

fn rewrite(message: &mut HistoryMessage, mut replace: impl FnMut(&Value) -> Option<Rewrite>) {
    let view = message.view();
    let replacements: Vec<_> = image_sources(&view).map(&mut replace).collect();
    drop(view);
    if replacements.iter().all(Option::is_none) {
        return;
    }
    let mut replacements = replacements.into_iter();
    for block in &mut message.make_mut().content {
        match block {
            ContentBlock::Image { source, extra } => match replacements.next().flatten() {
                Some(Rewrite::Omit(text)) => {
                    *block = ContentBlock::Text {
                        text,
                        extra: std::mem::take(extra),
                    };
                }
                Some(Rewrite::Inline(inline)) => *source = inline,
                None => {}
            },
            ContentBlock::ToolResult {
                content: ToolResultContent::Blocks(blocks),
                ..
            } => {
                for block in blocks.iter_mut().filter(|block| block["type"] == "image") {
                    match replacements.next().flatten() {
                        Some(Rewrite::Omit(text)) => {
                            let mut text = json!({"type": "text", "text": text});
                            if let Some(control) = block.get("cache_control") {
                                text["cache_control"] = control.clone();
                            }
                            *block = text;
                        }
                        Some(Rewrite::Inline(inline)) => block["source"] = inline,
                        None => {}
                    }
                }
            }
            _ => {}
        }
    }
}

pub(super) fn omit_images(messages: &mut [HistoryMessage]) -> bool {
    let mut omitted = false;
    for message in messages {
        rewrite(message, |_| {
            omitted = true;
            Some(Rewrite::Omit(
                "[image omitted after the provider rejected its data]".to_owned(),
            ))
        });
    }
    omitted
}

pub(super) fn omit_documents(messages: &mut [HistoryMessage]) -> bool {
    let mut omitted = false;
    for message in messages {
        let has_document = message.mentions("document")
            && message.any_block(|block| match block {
                ContentBlock::Document { .. } => true,
                ContentBlock::ToolResult {
                    content: ToolResultContent::Blocks(blocks),
                    ..
                } => blocks.iter().any(|block| block["type"] == "document"),
                _ => false,
            });
        if !has_document {
            continue;
        }
        omitted = true;
        for block in &mut message.make_mut().content {
            match block {
                ContentBlock::Document { extra, .. } => {
                    *block = ContentBlock::Text {
                        text: DOCUMENT_OMITTED.to_owned(),
                        extra: std::mem::take(extra),
                    };
                }
                ContentBlock::ToolResult {
                    content: ToolResultContent::Blocks(blocks),
                    ..
                } => {
                    for block in blocks
                        .iter_mut()
                        .filter(|block| block["type"] == "document")
                    {
                        let mut text = json!({"type": "text", "text": DOCUMENT_OMITTED});
                        if let Some(control) = block.get("cache_control") {
                            text["cache_control"] = control.clone();
                        }
                        *block = text;
                    }
                }
                _ => {}
            }
        }
    }
    omitted
}

const DOCUMENT_OMITTED: &str = "[document omitted after the provider returned an empty reply]";

#[doc(hidden)]
pub fn evict_images_for_sim(
    messages: Vec<nanocode_backend_claude_client::Message>,
) -> ([Option<usize>; 2], usize) {
    let history: History = messages.into_iter().map(HistoryMessage::from).collect();
    let (_, kept, total, _) = evict_images_cached(ImageWindow::WORKERS_AI, history, None);
    (kept, total)
}

#[doc(hidden)]
pub fn evict_images_counts_for_sim(
    messages: Vec<nanocode_backend_claude_client::Message>,
) -> ([Option<usize>; 2], usize, usize) {
    let history: History = messages.into_iter().map(HistoryMessage::from).collect();
    let (_, kept, total, evicted) = evict_images_cached(ImageWindow::WORKERS_AI, history, None);
    (kept, total, evicted)
}

pub(super) fn evict_images_cached(
    window: ImageWindow,
    mut messages: History,
    cache: Option<&crate::WireCache>,
) -> (History, [Option<usize>; 2], usize, usize) {
    let mut counted = cache
        .and_then(crate::WireCache::images_cache)
        .unwrap_or_default();
    let known = counted.known_stamped(&messages, Some(messages.wire_stamp()));
    counted.truncate(known);
    for message in &messages[known..] {
        counted.push(message.wire_id(), message.image_count(image_total));
    }
    debug_assert!(
        messages
            .iter()
            .enumerate()
            .all(|(index, message)| counted.count_at(index) == message.image_count(image_total)),
        "image cache diverged"
    );
    let total = counted.total();
    if total == 0 {
        counted.set_stamp(Some(messages.wire_stamp()));
        if let Some(cache) = cache {
            cache.keep_images(counted);
        }
        return (messages, [None, None], 0, 0);
    }
    let evicted = window.evicted(total);
    let earlier = window.evicted(total - counted.last_non_zero());
    let kept = [
        (earlier < evicted)
            .then(|| counted.holder(earlier))
            .flatten(),
        (evicted > 0).then(|| counted.holder(evicted)).flatten(),
    ];
    if evicted > 0 {
        let mut ordinal = 0;
        for message in &mut *messages {
            if ordinal >= evicted {
                break;
            }
            rewrite(message, |source| {
                ordinal += 1;
                (ordinal <= evicted).then(|| Rewrite::Omit(window.omitted(&reference(source))))
            });
        }
        counted.set_stamp(None);
    } else {
        counted.set_stamp(Some(messages.wire_stamp()));
    }

    if let Some(cache) = cache {
        cache.keep_images(counted);
    }
    (messages, kept, total, evicted)
}

pub(super) async fn inline_images(
    images: &ImageHistory,
    messages: &[HistoryMessage],
) -> Result<Option<Vec<HistoryMessage>>, NanocodeError> {
    let mut loaded = HashMap::new();
    let views = messages
        .iter()
        .filter(|message| message.image_count(image_total) > 0)
        .map(HistoryMessage::view)
        .collect::<Vec<_>>();
    let sources = views
        .iter()
        .flat_map(|message| image_sources(message))
        .cloned()
        .collect::<Vec<_>>();
    drop(views);
    for source in &sources {
        let Some(url) = source["url"].as_str().filter(|_| is_blob(source)) else {
            continue;
        };
        if loaded.contains_key(url) {
            continue;
        }
        let inlined = images.inline(url).await.map_err(agent_store_error)?;
        let replacement = match inlined.as_deref().and_then(base64_data_url) {
            Some((media_type, data)) => Rewrite::Inline(json!({
                "type": "base64",
                "media_type": media_type,
                "data": data,
            })),
            None => Rewrite::Omit(IMAGE_UNPROCESSABLE.to_owned()),
        };
        loaded.insert(url.to_owned(), replacement);
    }
    if loaded.is_empty() {
        return Ok(None);
    }
    let mut messages = messages.to_vec();
    for message in &mut messages {
        rewrite(message, |source| {
            source["url"]
                .as_str()
                .and_then(|url| loaded.get(url))
                .cloned()
        });
    }
    Ok(Some(messages))
}

#[doc(hidden)]
pub async fn check_missing_blob_for_sim() -> std::result::Result<(), String> {
    let images = ImageHistory::default().inlined();
    let missing = "nanocode-blob://missing-blob-id";
    let mut tool_content = ToolResultContent::Blocks(vec![json!({
        "type": "image",
        "source": {"type": "url", "url": missing}
    })]);
    prepare_tool_images(
        &mut tool_content,
        ImageResolution::of("claude-sonnet-4-6"),
        &images,
    )
    .await
    .map_err(|error| format!("prepare_tool_images failed: {error}"))?;
    let ToolResultContent::Blocks(blocks) = &tool_content else {
        return Err("expected tool result blocks".to_owned());
    };
    let block = blocks.first().ok_or("missing tool result block")?;
    if block["type"] != "text" || block["text"] != IMAGE_UNPROCESSABLE {
        return Err(format!(
            "expected IMAGE_UNPROCESSABLE text block, got {block}"
        ));
    }
    let message = HistoryMessage::folded(
        crate::Message::tool_results(vec![ContentBlock::Image {
            source: json!({"type": "url", "url": missing}),
            extra: Default::default(),
        }]),
        None,
    );
    let rewritten = inline_images(&images, &[message])
        .await
        .map_err(|error| format!("inline_images failed: {error}"))?
        .ok_or_else(|| "inline_images returned None for missing blob".to_owned())?;
    let view = rewritten[0].view();
    let message = view.message();
    let Some(ContentBlock::Text { text, .. }) = message.content.first() else {
        return Err("expected inline_images to emit Text block for missing blob".to_owned());
    };
    if text != IMAGE_UNPROCESSABLE {
        return Err(format!("expected IMAGE_UNPROCESSABLE, got {text}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Message, Role};

    #[test]
    fn omit_documents_replaces_document_blocks_once() {
        let mut message = Message::text(Role::User, "read this");
        message.content.push(ContentBlock::Document {
            source: json!({"type": "base64", "media_type": "application/pdf", "data": "JVBERi0="}),
            extra: Default::default(),
        });
        message.content.push(ContentBlock::ToolResult {
            tool_use_id: "toolu_1".to_owned(),
            content: ToolResultContent::Blocks(vec![
                json!({"type": "text", "text": "pdf"}),
                json!({"type": "document", "source": {"type": "url", "url": "data:application/pdf;base64,JVBERi0="}, "cache_control": {"type": "ephemeral"}}),
            ]),
            is_error: None,
            extra: Default::default(),
        });
        let mut messages = vec![HistoryMessage::from(message)];
        assert!(omit_documents(&mut messages));
        let text = serde_json::to_string(&messages[0]).unwrap();
        assert!(!text.contains("\"document\""), "{text}");
        assert_eq!(text.matches(DOCUMENT_OMITTED).count(), 2);
        assert!(text.contains("ephemeral"));
        assert!(!omit_documents(&mut messages));
    }
}
