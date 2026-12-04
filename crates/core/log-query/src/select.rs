use crate::{LogQueryError, QueryBounds, QueryResult, SessionSetup, validate_readonly_sql};
use nanocode_durability_core::StoreFuture;
use nanocode_platform::{MaybeSend, MaybeSync};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogTable {
    Scopes,
    Sessions,
    Turns,
    Events,
}

const SCOPES: &[&str] = &["scope", "tenant", "kind", "excluded", "updated_at_ms"];
const SESSIONS: &[&str] = &[
    "scope",
    "tenant",
    "kind",
    "excluded",
    "parent_scope",
    "title",
    "harness",
    "model",
    "turn_count",
    "event_count",
    "first_at_ms",
    "updated_at_ms",
];
const TURNS: &[&str] = &[
    "scope",
    "turn_id",
    "tenant",
    "seq",
    "status",
    "outcome",
    "actor",
    "prompt",
    "response",
    "started_at_ms",
    "ended_at_ms",
];
const EVENTS: &[&str] = &[
    "scope", "seq", "ordinal", "tenant", "turn_id", "kind", "tool", "call_id", "status", "text",
    "payload", "at_ms",
];

impl LogTable {
    #[must_use]
    pub const fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Scopes => SCOPES,
            Self::Sessions => SESSIONS,
            Self::Turns => TURNS,
            Self::Events => EVENTS,
        }
    }

    const fn texts(self) -> &'static [&'static str] {
        match self {
            Self::Turns => &["prompt", "response"],
            Self::Events => &["text", "payload"],
            Self::Scopes | Self::Sessions => &[],
        }
    }

    fn named(name: &str) -> Option<Self> {
        match name {
            "nanocode_log_scopes" => Some(Self::Scopes),
            "nanocode_log_sessions" => Some(Self::Sessions),
            "nanocode_log_turns" => Some(Self::Turns),
            "nanocode_log_events" => Some(Self::Events),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scan {
    pub table: LogTable,
    pub text: bool,
}

pub trait RowSink: MaybeSend {
    fn row(&mut self, cells: &[Option<&str>]) -> bool;
}

pub trait LogSource: MaybeSend + MaybeSync {
    fn scan<'a>(
        &'a self,
        setup: &'a SessionSetup,
        scan: Scan,
        sink: &'a mut dyn RowSink,
    ) -> StoreFuture<'a, Result<(), LogQueryError>>;
}

pub struct Visibility<'a> {
    tenant: Option<&'a str>,
    kinds: Vec<&'a str>,
}

impl<'a> Visibility<'a> {
    #[must_use]
    pub fn of(setup: &'a SessionSetup) -> Self {
        Self {
            tenant: setting_value(setup, "nanocode.tenant"),
            kinds: setting_value(setup, "nanocode.exclude_kinds")
                .map(|raw| raw.split(',').filter(|kind| !kind.is_empty()).collect())
                .unwrap_or_default(),
        }
    }

    #[must_use]
    pub fn allows(&self, tenant: &str, kind: &str, excluded: bool) -> bool {
        !excluded
            && self
                .tenant
                .is_none_or(|wanted| wanted.is_empty() || tenant == wanted)
            && !self.kinds.contains(&kind)
    }
}

pub(crate) fn setting_value<'a>(setup: &'a SessionSetup, key: &str) -> Option<&'a str> {
    setup
        .settings
        .iter()
        .rev()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
}

pub async fn select(
    source: &dyn LogSource,
    setup: &SessionSetup,
    bounds: QueryBounds,
    sql: &str,
    params: &[&str],
) -> Result<QueryResult, LogQueryError> {
    setup.validate()?;
    bounds.validate()?;
    validate_readonly_sql(sql)?;
    let parsed = parse_simple_select(sql)?;
    let predicates = match &parsed.where_clause {
        Some(clause) => parse_predicates(clause, params)?,
        None => Vec::new(),
    };
    if let Some((name, args)) = parse_table_function(&parsed.table, params)? {
        let (columns, rows) = function(source, setup, &name, &args).await?;
        let mut selecting = Selecting::new(columns, &parsed, &predicates, bounds)?;
        for row in &rows {
            let cells: Vec<Option<&str>> = row.iter().map(Option::as_deref).collect();
            if !selecting.row(&cells) {
                break;
            }
        }
        return Ok(selecting.finish());
    }
    let table = LogTable::named(&parsed.table).ok_or_else(|| {
        LogQueryError::Rejected(format!("unknown table in memory engine: {}", parsed.table))
    })?;
    let text = parsed.mentions(table.texts(), &predicates);
    let mut selecting = Selecting::new(table.columns(), &parsed, &predicates, bounds)?;
    source
        .scan(setup, Scan { table, text }, &mut selecting)
        .await?;
    Ok(selecting.finish())
}

type Owned = Vec<Option<String>>;

struct Selecting {
    predicates: Vec<(Option<usize>, PredicateOp, String)>,
    names: Vec<String>,
    indices: Vec<usize>,
    order: Option<(usize, bool)>,
    count_only: bool,
    cap: usize,
    max_bytes: usize,
    matched: usize,
    bytes: usize,
    full: bool,
    rows: Vec<(Option<String>, Owned)>,
}

impl Selecting {
    fn new(
        columns: &[&str],
        parsed: &ParsedSelect,
        predicates: &[Predicate],
        bounds: QueryBounds,
    ) -> Result<Self, LogQueryError> {
        let position = |name: &str| columns.iter().position(|col| col.eq_ignore_ascii_case(name));
        let (names, indices) = if parsed.count_only {
            (Vec::new(), Vec::new())
        } else {
            select_projection(columns, &parsed.columns)?
        };
        let max_rows = usize::try_from(bounds.max_rows).unwrap_or(usize::MAX);
        Ok(Self {
            predicates: predicates
                .iter()
                .map(|pred| (position(&pred.column), pred.op, pred.value.clone()))
                .collect(),
            names,
            indices,
            order: parsed
                .order_by
                .as_ref()
                .and_then(|(col, desc)| Some((position(col)?, *desc))),
            count_only: parsed.count_only,
            cap: parsed.limit.map_or(max_rows, |limit| limit.min(max_rows)),
            max_bytes: usize::try_from(bounds.max_bytes).unwrap_or(usize::MAX),
            matched: 0,
            bytes: 0,
            full: false,
            rows: Vec::new(),
        })
    }

    fn trim(&mut self) {
        if let Some((_, desc)) = self.order {
            self.rows.sort_by(|left, right| {
                let ordering = compare_values(
                    left.0.as_deref().unwrap_or_default(),
                    right.0.as_deref().unwrap_or_default(),
                );
                if desc { ordering.reverse() } else { ordering }
            });
        }
        self.rows.truncate(self.cap);
    }

    fn finish(mut self) -> QueryResult {
        if self.count_only {
            return QueryResult {
                columns: vec!["count".to_owned()],
                rows: vec![vec![Some(self.matched.to_string())]],
                truncated: false,
            };
        }
        self.trim();
        let mut truncated = self.full || self.matched > self.rows.len();
        let mut rows = Vec::with_capacity(self.rows.len());
        let mut total = 0usize;
        for (_, row) in self.rows {
            let bytes: usize = row.iter().map(|cell| cell.as_ref().map_or(4, String::len)).sum();
            if !rows.is_empty() && total.saturating_add(bytes) > self.max_bytes {
                truncated = true;
                break;
            }
            total = total.saturating_add(bytes);
            rows.push(row);
        }
        QueryResult {
            columns: self.names,
            rows,
            truncated,
        }
    }
}

impl RowSink for Selecting {
    fn row(&mut self, cells: &[Option<&str>]) -> bool {
        for (index, op, value) in &self.predicates {
            let Some(index) = index else {
                return true;
            };
            let cell = cells.get(*index).copied().flatten().unwrap_or_default();
            if !matches_value(*op, cell, value) {
                return true;
            }
        }
        self.matched += 1;
        if self.count_only {
            return true;
        }
        let projected: Owned = self
            .indices
            .iter()
            .map(|&index| cells.get(index).copied().flatten().map(str::to_owned))
            .collect();
        match self.order {
            None => {
                if self.rows.len() >= self.cap {
                    return false;
                }
                let bytes: usize = projected
                    .iter()
                    .map(|cell| cell.as_ref().map_or(4, String::len))
                    .sum();
                if !self.rows.is_empty() && self.bytes.saturating_add(bytes) > self.max_bytes {
                    self.full = true;
                    return false;
                }
                self.bytes = self.bytes.saturating_add(bytes);
                self.rows.push((None, projected));
            }
            Some((index, _)) => {
                if self.cap == 0 {
                    return true;
                }
                let key = cells.get(index).copied().flatten().map(str::to_owned);
                self.rows.push((key, projected));
                if self.rows.len() > self.cap.saturating_mul(2) {
                    self.trim();
                }
            }
        }
        true
    }
}

const SEARCH_EVENTS: &[&str] = &[
    "scope", "turn_id", "seq", "kind", "tool", "snippet", "at_ms", "rank",
];
const SEARCH_TURNS: &[&str] = &[
    "scope",
    "turn_id",
    "seq",
    "status",
    "outcome",
    "actor",
    "prompt",
    "snippet",
    "started_at_ms",
    "rank",
];
const GREP_EVENTS: &[&str] = &["scope", "turn_id", "seq", "kind", "tool", "snippet", "at_ms"];

struct Ranked<F> {
    cap: usize,
    rank: F,
    kept: Vec<(f32, i64, Owned)>,
}

impl<F> Ranked<F> {
    fn trim(&mut self) {
        self.kept.sort_by(|left, right| {
            right
                .0
                .total_cmp(&left.0)
                .then_with(|| right.1.cmp(&left.1))
        });
        self.kept.truncate(self.cap);
    }
}

impl<F: FnMut(&[Option<&str>]) -> Option<(f32, i64, Owned)> + MaybeSend> RowSink for Ranked<F> {
    fn row(&mut self, cells: &[Option<&str>]) -> bool {
        if let Some(entry) = (self.rank)(cells) {
            self.kept.push(entry);
            if self.kept.len() > self.cap.saturating_mul(2) {
                self.trim();
            }
        }
        true
    }
}

fn cell<'c>(cells: &[Option<&'c str>], index: usize) -> &'c str {
    cells.get(index).copied().flatten().unwrap_or_default()
}

fn owned(cells: &[Option<&str>], index: usize) -> Option<String> {
    cells.get(index).copied().flatten().map(str::to_owned)
}

fn function_cap(args: &[String], at: usize) -> usize {
    args.get(at)
        .and_then(|val| val.parse::<usize>().ok())
        .unwrap_or(20)
        .clamp(1, 500)
}

async fn function(
    source: &dyn LogSource,
    setup: &SessionSetup,
    name: &str,
    args: &[String],
) -> Result<(&'static [&'static str], Vec<Owned>), LogQueryError> {
    let arg = |at: usize| args.get(at).map_or("", String::as_str);
    if name.eq_ignore_ascii_case("nanocode_log_search_events") {
        let parsed = parse_websearch_query(arg(0));
        let (scope_filter, tool_filter) = (arg(1), arg(2));
        let mut ranked = Ranked {
            cap: function_cap(args, 3),
            kept: Vec::new(),
            rank: |cells: &[Option<&str>]| {
                let (scope, tool, kind, text) =
                    (cell(cells, 0), cell(cells, 6), cell(cells, 5), cell(cells, 9));
                if (!scope_filter.is_empty() && scope != scope_filter)
                    || (!tool_filter.is_empty() && tool != tool_filter)
                {
                    return None;
                }
                let primary = format!("{tool} {kind}").to_ascii_lowercase();
                let score = score_weighted(&parsed, &primary, &text.to_ascii_lowercase(), "");
                if score <= 0.0 {
                    return None;
                }
                let at = cell(cells, 11).parse::<i64>().unwrap_or(0);
                Some((
                    score,
                    at,
                    vec![
                        owned(cells, 0),
                        owned(cells, 4),
                        owned(cells, 1),
                        owned(cells, 5),
                        owned(cells, 6),
                        Some(make_snippet(text, &parsed.highlights)),
                        owned(cells, 11),
                        Some(format!("{score:.3}")),
                    ],
                ))
            },
        };
        let scan = Scan {
            table: LogTable::Events,
            text: true,
        };
        source.scan(setup, scan, &mut ranked).await?;
        ranked.trim();
        return Ok((SEARCH_EVENTS, ranked.kept.into_iter().map(|entry| entry.2).collect()));
    }
    if name.eq_ignore_ascii_case("nanocode_log_search_turns") {
        let parsed = parse_websearch_query(arg(0));
        let scope_filter = arg(1);
        let mut ranked = Ranked {
            cap: function_cap(args, 2),
            kept: Vec::new(),
            rank: |cells: &[Option<&str>]| {
                let scope = cell(cells, 0);
                if !scope_filter.is_empty() && scope != scope_filter {
                    return None;
                }
                let (prompt, response) = (cell(cells, 7), cell(cells, 8));
                let tertiary = format!("{} {} {}", cell(cells, 6), cell(cells, 4), cell(cells, 5))
                    .to_ascii_lowercase();
                let score = score_weighted(
                    &parsed,
                    &prompt.to_ascii_lowercase(),
                    &response.to_ascii_lowercase(),
                    &tertiary,
                );
                if score <= 0.0 {
                    return None;
                }
                let body = if response.is_empty() { prompt } else { response };
                let at = cell(cells, 9).parse::<i64>().unwrap_or(0);
                Some((
                    score,
                    at,
                    vec![
                        owned(cells, 0),
                        owned(cells, 1),
                        owned(cells, 3),
                        owned(cells, 4),
                        owned(cells, 5),
                        owned(cells, 6),
                        owned(cells, 7),
                        Some(make_snippet(body, &parsed.highlights)),
                        owned(cells, 9),
                        Some(format!("{score:.3}")),
                    ],
                ))
            },
        };
        let scan = Scan {
            table: LogTable::Turns,
            text: true,
        };
        source.scan(setup, scan, &mut ranked).await?;
        ranked.trim();
        return Ok((SEARCH_TURNS, ranked.kept.into_iter().map(|entry| entry.2).collect()));
    }
    if name.eq_ignore_ascii_case("nanocode_log_grep_events") {
        let needle = arg(0).to_ascii_lowercase();
        if needle.is_empty() {
            return Ok((GREP_EVENTS, Vec::new()));
        }
        let needles = [needle.clone()];
        let (scope_filter, tool_filter) = (arg(1), arg(2));
        let mut ranked = Ranked {
            cap: function_cap(args, 3),
            kept: Vec::new(),
            rank: |cells: &[Option<&str>]| {
                let (scope, tool, text) = (cell(cells, 0), cell(cells, 6), cell(cells, 9));
                if (!scope_filter.is_empty() && scope != scope_filter)
                    || (!tool_filter.is_empty() && tool != tool_filter)
                    || !text.to_ascii_lowercase().contains(needle.as_str())
                {
                    return None;
                }
                let at = cell(cells, 11).parse::<i64>().unwrap_or(0);
                Some((
                    0.0,
                    at,
                    vec![
                        owned(cells, 0),
                        owned(cells, 4),
                        owned(cells, 1),
                        owned(cells, 5),
                        owned(cells, 6),
                        Some(make_snippet(text, &needles)),
                        owned(cells, 11),
                    ],
                ))
            },
        };
        let scan = Scan {
            table: LogTable::Events,
            text: true,
        };
        source.scan(setup, scan, &mut ranked).await?;
        ranked.trim();
        return Ok((GREP_EVENTS, ranked.kept.into_iter().map(|entry| entry.2).collect()));
    }
    Err(LogQueryError::Rejected(format!(
        "unsupported table function in memory engine: {name}"
    )))
}

impl ParsedSelect {
    fn mentions(&self, texts: &[&str], predicates: &[Predicate]) -> bool {
        let named = |name: &str| texts.iter().any(|text| text.eq_ignore_ascii_case(name));
        let projected = !self.count_only
            && self.columns.iter().any(|item| {
                let base = item.split_whitespace().next().unwrap_or_default();
                base == "*" || named(base)
            });
        projected
            || predicates.iter().any(|pred| named(&pred.column))
            || self.order_by.as_ref().is_some_and(|(col, _)| named(col))
    }
}

fn matches_value(op: PredicateOp, cell: &str, value: &str) -> bool {
    match op {
        PredicateOp::Eq => cell == value,
        PredicateOp::Ne => cell != value,
        PredicateOp::Gt => compare_values(cell, value).is_gt(),
        PredicateOp::Ge => compare_values(cell, value).is_ge(),
        PredicateOp::Lt => compare_values(cell, value).is_lt(),
        PredicateOp::Le => compare_values(cell, value).is_le(),
        PredicateOp::Like => like_match(&cell.to_ascii_lowercase(), &value.to_ascii_lowercase()),
    }
}

pub(crate) struct ParsedQuery {
    phrases: Vec<String>,
    groups: Vec<Vec<String>>,
    excludes: Vec<String>,
    highlights: Vec<String>,
}

pub(crate) fn parse_websearch_query(query: &str) -> ParsedQuery {
    let mut phrases = Vec::new();
    let mut groups: Vec<Vec<String>> = Vec::new();
    let mut excludes = Vec::new();
    let mut highlights = Vec::new();
    let mut chars = query.chars().peekable();
    let mut pending_or = false;
    while let Some(&ch) = chars.peek() {
        if ch.is_whitespace() {
            let _ = chars.next();
            continue;
        }
        let negated = ch == '-';
        if negated {
            let _ = chars.next();
            if chars.peek().is_none_or(|next| next.is_whitespace()) {
                continue;
            }
        }
        if chars.peek() == Some(&'"') {
            let _ = chars.next();
            let phrase = read_quoted_phrase(&mut chars);
            push_query_piece(
                phrase,
                negated,
                true,
                &mut pending_or,
                &mut phrases,
                &mut groups,
                &mut excludes,
                &mut highlights,
            );
            continue;
        }
        let token = read_plain_token(&mut chars);
        if !negated && token == "OR" && !groups.is_empty() {
            pending_or = true;
            continue;
        }
        push_query_piece(
            token.to_ascii_lowercase(),
            negated,
            false,
            &mut pending_or,
            &mut phrases,
            &mut groups,
            &mut excludes,
            &mut highlights,
        );
    }
    ParsedQuery {
        phrases,
        groups,
        excludes,
        highlights,
    }
}

pub(crate) fn read_quoted_phrase(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> String {
    let mut phrase = String::new();
    for next in chars.by_ref() {
        if next == '"' {
            break;
        }
        phrase.push(next);
    }
    phrase.trim().to_ascii_lowercase()
}

pub(crate) fn read_plain_token(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> String {
    let mut token = String::new();
    while let Some(&next) = chars.peek() {
        if next.is_whitespace() || next == '"' {
            break;
        }
        token.push(next);
        let _ = chars.next();
    }
    token
        .trim_matches(|ch: char| !ch.is_alphanumeric() && ch != '_')
        .to_owned()
}

#[expect(
    clippy::too_many_arguments,
    reason = "websearch parser accumulator state"
)]
pub(crate) fn push_query_piece(
    piece: String,
    negated: bool,
    is_phrase: bool,
    pending_or: &mut bool,
    phrases: &mut Vec<String>,
    groups: &mut Vec<Vec<String>>,
    excludes: &mut Vec<String>,
    highlights: &mut Vec<String>,
) {
    if piece.is_empty() {
        *pending_or = false;
        return;
    }
    if negated {
        excludes.push(piece);
        *pending_or = false;
        return;
    }
    highlights.push(piece.clone());
    if is_phrase {
        if *pending_or && let Some(last) = groups.last_mut() {
            last.push(piece);
        } else {
            phrases.push(piece);
        }
    } else if *pending_or && let Some(last) = groups.last_mut() {
        last.push(piece);
    } else {
        groups.push(vec![piece]);
    }
    *pending_or = false;
}

pub(crate) fn score_weighted(parsed: &ParsedQuery, primary: &str, secondary: &str, tertiary: &str) -> f32 {
    if parsed.phrases.is_empty() && parsed.groups.is_empty() {
        return 0.0;
    }
    for banned in &parsed.excludes {
        if primary.contains(banned.as_str())
            || secondary.contains(banned.as_str())
            || tertiary.contains(banned.as_str())
        {
            return 0.0;
        }
    }
    let mut total = 0.0f32;
    for phrase in &parsed.phrases {
        let hit = term_weight(phrase, primary, secondary, tertiary);
        if hit <= 0.0 {
            return 0.0;
        }
        total += hit;
    }
    for group in &parsed.groups {
        let mut best = 0.0f32;
        for term in group {
            best = best.max(term_weight(term, primary, secondary, tertiary));
        }
        if best <= 0.0 {
            return 0.0;
        }
        total += best;
    }
    total
}

pub(crate) fn term_weight(term: &str, primary: &str, secondary: &str, tertiary: &str) -> f32 {
    let mut score = 0.0f32;
    let p_count = primary.matches(term).count().min(4);
    let s_count = secondary.matches(term).count().min(4);
    let t_count = tertiary.matches(term).count().min(4);
    if p_count > 0 {
        score += 2.0 + 0.25 * (p_count.saturating_sub(1) as f32);
    }
    if s_count > 0 {
        score += 1.0 + 0.25 * (s_count.saturating_sub(1) as f32);
    }
    if t_count > 0 {
        score += 0.5 + 0.1 * (t_count.saturating_sub(1) as f32);
    }
    score
}

pub(crate) fn make_snippet(text: &str, needles: &[String]) -> String {
    const WINDOW_CHARS: usize = 240;
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    if chars.len() <= WINDOW_CHARS {
        return text.to_owned();
    }
    let lower = text.to_ascii_lowercase();
    let mut match_byte: Option<usize> = None;
    for needle in needles {
        if !needle.is_empty()
            && let Some(pos) = lower.find(needle.as_str())
        {
            match_byte = Some(match_byte.map_or(pos, |best| best.min(pos)));
        }
    }
    let anchor_char = match_byte
        .map(|byte| chars.partition_point(|&(idx, _)| idx < byte))
        .unwrap_or(0);
    let start_char = anchor_char.saturating_sub(60);
    let end_char = (start_char + WINDOW_CHARS).min(chars.len());
    let start_byte = chars.get(start_char).map_or(0, |&(idx, _)| idx);
    let end_byte = chars.get(end_char).map_or(text.len(), |&(idx, _)| idx);
    let slice = text.get(start_byte..end_byte).unwrap_or(text);
    let mut out = String::with_capacity(slice.len() + 6);
    if start_char > 0 {
        out.push_str("...");
    }
    out.push_str(slice);
    if end_char < chars.len() {
        out.push_str("...");
    }
    out
}

pub(crate) struct ParsedSelect {
    columns: Vec<String>,
    table: String,
    where_clause: Option<String>,
    order_by: Option<(String, bool)>,
    limit: Option<usize>,
    count_only: bool,
}

pub(crate) fn parse_table_function(
    source: &str,
    params: &[&str],
) -> Result<Option<(String, Vec<String>)>, LogQueryError> {
    let Some(open) = source.find('(') else {
        return Ok(None);
    };
    let close = source
        .rfind(')')
        .ok_or_else(|| LogQueryError::Rejected("unclosed table function call".to_owned()))?;
    let name = source.get(..open).unwrap_or_default().trim().to_owned();
    let inner = source.get(open + 1..close).unwrap_or_default();
    let mut args = Vec::new();
    let mut current = String::new();
    let mut in_single = false;
    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if in_single {
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    let _ = chars.next();
                    current.push('\'');
                } else {
                    in_single = false;
                }
            } else {
                current.push(ch);
            }
            continue;
        }
        match ch {
            '\'' => in_single = true,
            ',' => {
                args.push(resolve_fn_arg(&current, params)?);
                current.clear();
            }
            _ => current.push(ch),
        }
    }
    if !current.trim().is_empty() || !args.is_empty() {
        args.push(resolve_fn_arg(&current, params)?);
    }
    Ok(Some((name, args)))
}

pub(crate) fn resolve_fn_arg(raw: &str, params: &[&str]) -> Result<String, LogQueryError> {
    let trimmed = raw.trim();
    let base = trimmed.split("::").next().unwrap_or(trimmed).trim();
    if let Some(rest) = base.strip_prefix('$').or_else(|| base.strip_prefix('?'))
        && let Ok(index) = rest.parse::<usize>()
        && index >= 1
    {
        return params
            .get(index - 1)
            .map(|value| (*value).to_owned())
            .ok_or_else(|| LogQueryError::Rejected(format!("missing parameter {base}")));
    }
    Ok(base.to_owned())
}

pub(crate) fn parse_simple_select(sql: &str) -> Result<ParsedSelect, LogQueryError> {
    let cleaned = sql.trim().trim_end_matches(';').trim();
    let upper = cleaned.to_ascii_uppercase();
    let Some(after_select) = upper.strip_prefix("SELECT") else {
        return Err(LogQueryError::Rejected(
            "memory engine supports SELECT statements only".to_owned(),
        ));
    };
    let select_len = "SELECT".len();
    let from_pos = find_keyword(after_select, "FROM")
        .ok_or_else(|| LogQueryError::Rejected("SELECT statement missing FROM".to_owned()))?;
    let cols_raw = cleaned
        .get(select_len..select_len + from_pos)
        .unwrap_or_default()
        .trim();
    let rest_start = select_len + from_pos + "FROM".len();
    let rest = cleaned.get(rest_start..).unwrap_or_default().trim();
    let rest_upper = rest.to_ascii_uppercase();

    let where_pos = find_keyword(&rest_upper, "WHERE");
    let order_pos = find_keyword(&rest_upper, "ORDER BY");
    let limit_pos = find_keyword(&rest_upper, "LIMIT");

    let table_end = [where_pos, order_pos, limit_pos]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(rest.len());
    let table_raw = rest.get(..table_end).unwrap_or_default().trim();
    let table = if table_raw.contains('(') {
        table_raw.to_owned()
    } else {
        table_raw
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase()
    };

    let where_clause = where_pos.map(|pos| {
        let end = [order_pos, limit_pos]
            .into_iter()
            .flatten()
            .filter(|&other| other > pos)
            .min()
            .unwrap_or(rest.len());
        rest.get(pos + "WHERE".len()..end)
            .unwrap_or_default()
            .trim()
            .to_owned()
    });

    let order_by = order_pos.and_then(|pos| {
        let end = limit_pos.filter(|&other| other > pos).unwrap_or(rest.len());
        let clause = rest
            .get(pos + "ORDER BY".len()..end)
            .unwrap_or_default()
            .trim();
        let mut parts = clause.split_whitespace();
        let col = parts.next()?.trim_end_matches(',').to_owned();
        let desc = parts
            .next()
            .is_some_and(|dir| dir.eq_ignore_ascii_case("DESC"));
        Some((col, desc))
    });

    let limit = limit_pos
        .and_then(|pos| rest.get(pos + "LIMIT".len()..))
        .and_then(|tail| tail.split_whitespace().next())
        .and_then(|num| num.parse::<usize>().ok());

    let count_only = cols_raw.eq_ignore_ascii_case("COUNT(*)")
        || cols_raw.to_ascii_uppercase().starts_with("COUNT(*) ");
    let columns = cols_raw
        .split(',')
        .map(|part| part.trim().to_owned())
        .filter(|part| !part.is_empty())
        .collect();

    Ok(ParsedSelect {
        columns,
        table,
        where_clause,
        order_by,
        limit,
        count_only,
    })
}

pub(crate) fn find_keyword(upper: &str, keyword: &str) -> Option<usize> {
    let bytes = upper.as_bytes();
    let target = keyword.as_bytes();
    let mut index = 0usize;
    let mut in_single = false;
    let mut depth = 0usize;
    while index + target.len() <= bytes.len() {
        if bytes.get(index) == Some(&b'\'') {
            in_single = !in_single;
            index += 1;
            continue;
        }
        if !in_single {
            if bytes.get(index) == Some(&b'(') {
                depth = depth.saturating_add(1);
                index += 1;
                continue;
            }
            if bytes.get(index) == Some(&b')') {
                depth = depth.saturating_sub(1);
                index += 1;
                continue;
            }
        }
        if !in_single && depth == 0 && bytes.get(index..index + target.len()) == Some(target) {
            let before_ok = index == 0
                || bytes
                    .get(index - 1)
                    .is_some_and(|ch| !ch.is_ascii_alphanumeric() && *ch != b'_');
            let after_ok = index + target.len() == bytes.len()
                || bytes
                    .get(index + target.len())
                    .is_some_and(|ch| !ch.is_ascii_alphanumeric() && *ch != b'_');
            if before_ok && after_ok {
                return Some(index);
            }
        }
        index += 1;
    }
    None
}

#[derive(Clone, Copy)]
pub(crate) enum PredicateOp {
    Eq,
    Ne,
    Ge,
    Le,
    Gt,
    Lt,
    Like,
}

pub(crate) struct Predicate {
    column: String,
    op: PredicateOp,
    value: String,
}

pub(crate) fn parse_predicates(clause: &str, params: &[&str]) -> Result<Vec<Predicate>, LogQueryError> {
    let mut predicates = Vec::new();
    for raw in split_and(clause) {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let (col, op, rhs) = split_predicate(trimmed)?;
        let value = resolve_value(rhs, params)?;
        predicates.push(Predicate {
            column: col.to_owned(),
            op,
            value,
        });
    }
    Ok(predicates)
}

pub(crate) fn split_and(clause: &str) -> Vec<&str> {
    let upper = clause.to_ascii_uppercase();
    let mut parts = Vec::new();
    let mut start = 0usize;
    while let Some(offset) = upper
        .get(start..)
        .and_then(|tail| find_keyword(tail, "AND"))
    {
        let cut = start + offset;
        if let Some(piece) = clause.get(start..cut) {
            parts.push(piece);
        }
        start = cut + "AND".len();
    }
    if let Some(tail) = clause.get(start..) {
        parts.push(tail);
    }
    parts
}

pub(crate) fn split_predicate(expr: &str) -> Result<(&str, PredicateOp, &str), LogQueryError> {
    let upper = expr.to_ascii_uppercase();
    if let Some(pos) = find_keyword(&upper, "ILIKE").or_else(|| find_keyword(&upper, "LIKE")) {
        let kw_len = if upper.get(pos..pos + 5) == Some("ILIKE") {
            5
        } else {
            4
        };
        let col = expr.get(..pos).unwrap_or_default().trim();
        let rhs = expr.get(pos + kw_len..).unwrap_or_default().trim();
        return Ok((col, PredicateOp::Like, rhs));
    }
    for (symbol, op) in [
        (">=", PredicateOp::Ge),
        ("<=", PredicateOp::Le),
        ("<>", PredicateOp::Ne),
        ("!=", PredicateOp::Ne),
        ("=", PredicateOp::Eq),
        (">", PredicateOp::Gt),
        ("<", PredicateOp::Lt),
    ] {
        if let Some((col, rhs)) = expr.split_once(symbol) {
            return Ok((col.trim(), op, rhs.trim()));
        }
    }
    Err(LogQueryError::Rejected(format!(
        "unsupported WHERE predicate in memory engine: {expr}"
    )))
}

pub(crate) fn resolve_value(rhs: &str, params: &[&str]) -> Result<String, LogQueryError> {
    if let Some(stripped) = rhs
        .strip_prefix('\'')
        .and_then(|rest| rest.strip_suffix('\''))
    {
        return Ok(stripped.replace("''", "'"));
    }
    if let Some(num) = rhs.strip_prefix('?').or_else(|| rhs.strip_prefix('$'))
        && let Ok(index) = num.parse::<usize>()
        && index > 0
        && let Some(&param) = params.get(index - 1)
    {
        return Ok(param.to_owned());
    }
    Ok(rhs.to_owned())
}

pub(crate) fn compare_values(left: &str, right: &str) -> std::cmp::Ordering {
    if let (Ok(l), Ok(r)) = (left.parse::<i64>(), right.parse::<i64>()) {
        return l.cmp(&r);
    }
    if let (Ok(l), Ok(r)) = (left.parse::<f64>(), right.parse::<f64>()) {
        return l.total_cmp(&r);
    }
    left.cmp(right)
}

pub(crate) fn like_match(text: &str, pattern: &str) -> bool {
    let inner = pattern.trim_matches('%');
    if pattern.starts_with('%') && pattern.ends_with('%') {
        text.contains(inner)
    } else if pattern.starts_with('%') {
        text.ends_with(inner)
    } else if pattern.ends_with('%') {
        text.starts_with(inner)
    } else {
        text == pattern
    }
}

pub(crate) fn select_projection(
    all_columns: &[&str],
    requested: &[String],
) -> Result<(Vec<String>, Vec<usize>), LogQueryError> {
    if requested.len() == 1 && requested.first().map(String::as_str) == Some("*") {
        return Ok((
            all_columns.iter().map(|col| (*col).to_owned()).collect(),
            (0..all_columns.len()).collect(),
        ));
    }
    let mut names = Vec::with_capacity(requested.len());
    let mut indices = Vec::with_capacity(requested.len());
    for item in requested {
        let base = item.split_whitespace().next().unwrap_or_default();
        let idx = all_columns
            .iter()
            .position(|col| col.eq_ignore_ascii_case(base))
            .ok_or_else(|| LogQueryError::Rejected(format!("unknown column: {base}")))?;
        names.push(base.to_owned());
        indices.push(idx);
    }
    Ok((names, indices))
}
