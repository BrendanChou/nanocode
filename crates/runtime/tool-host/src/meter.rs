use nanocode_types_core::pricing::UsdAmount;
use std::time::Duration;

pub const NOTE: &str = "After each tool round this session appends one line that starts with [meter]. It states where the current turn stands: the model calls made so far, the context size of the last request in tokens (cached input included), the input tokens the turn has used (with the share read from the prompt cache) and its output tokens, its cost in US dollars when the price is known, and the minutes since the turn started. The line reports facts only and asks for nothing.";

const PREFIX: &str = "[meter] turn ";
const SEPARATOR: &str = " | ";
const SECONDS_PER_MINUTE: f64 = 60.0;

#[derive(Clone, Copy, Debug)]
pub struct Reading {
    pub model_calls: u32,
    pub context_tokens: Option<u64>,
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub output_tokens: u64,
    pub cost: Option<UsdAmount>,
    pub elapsed: Duration,
}

#[must_use]
pub fn line(reading: &Reading) -> String {
    assert!(reading.model_calls > 0, "a meter line follows a model call");
    let mut parts = vec![format!("{PREFIX}{}", reading.model_calls)];
    parts.extend(
        reading
            .context_tokens
            .map(|tokens| format!("context {tokens} tokens")),
    );
    parts.push(format!(
        "in {} (cached {}) out {}",
        reading.input_tokens, reading.cached_input_tokens, reading.output_tokens
    ));
    parts.extend(reading.cost.map(|cost| format!("${:.2}", cost.as_f64())));
    parts.push(format!(
        "{:.1} min",
        reading.elapsed.as_secs_f64() / SECONDS_PER_MINUTE
    ));
    let line = parts.join(SEPARATOR);
    assert!(is_line(&line), "a meter line starts with its prefix");
    assert!(!line.contains('\n'), "a meter line is one line");
    line
}

#[must_use]
pub fn is_line(text: &str) -> bool {
    text.starts_with(PREFIX)
}
