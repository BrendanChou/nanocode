use crate::{
    EventRow, LogQueryError, ProjectedBatch, QueryBounds, QueryResult, ReadOnlySql, ScopeMeta,
    ScopeRow, SessionDelta, SessionSetup, TurnDelta, validate_readonly_sql,
};
use nanocode_durability_core::{SqlDialect, StoreFuture};
use nanocode_sync::Atom;
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Clone, Default)]
struct Scoped {
    session: Option<SessionDelta>,
    turns: BTreeMap<String, TurnDelta>,
    events: BTreeMap<(i64, i32), EventRow>,
}

#[derive(Clone, Default)]
struct Snapshot {
    scopes: BTreeMap<String, ScopeRow>,
    data: BTreeMap<String, Arc<Scoped>>,
}

impl Snapshot {
    fn sessions(&self) -> impl Iterator<Item = &SessionDelta> {
        self.data.values().filter_map(|scoped| scoped.session.as_ref())
    }

    fn turns(&self) -> impl Iterator<Item = &TurnDelta> {
        self.data.values().flat_map(|scoped| scoped.turns.values())
    }

    fn events(&self) -> impl Iterator<Item = &EventRow> {
        self.data.values().flat_map(|scoped| scoped.events.values())
    }

    fn scoped(&mut self, scope: &str) -> &mut Scoped {
        Arc::make_mut(self.data.entry(scope.to_owned()).or_default())
    }
}

fn grouped(batch: ProjectedBatch) -> BTreeMap<String, Arc<Scoped>> {
    let mut groups: BTreeMap<String, Scoped> = BTreeMap::new();
    for (scope, session) in batch.sessions {
        groups.entry(scope).or_default().session = Some(session);
    }
    for ((scope, turn_id), turn) in batch.turns {
        groups.entry(scope).or_default().turns.insert(turn_id, turn);
    }
    for event in batch.events {
        let scoped = groups.entry(event.scope.clone()).or_default();
        scoped.events.entry((event.seq, event.ordinal)).or_insert(event);
    }
    groups
        .into_iter()
        .map(|(scope, scoped)| (scope, Arc::new(scoped)))
        .collect()
}

#[derive(Clone, Default)]
pub struct MemoryLogIndex {
    state: Arc<Atom<Snapshot>>,
}

impl MemoryLogIndex {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&self, batch: &ProjectedBatch) {
        if batch.is_empty() {
            return;
        }
        self.state.update(|snapshot| merge(snapshot, batch));
    }

    pub fn replace(&self, scopes: &BTreeSet<String>, mut batch: ProjectedBatch) {
        if scopes.is_empty() && batch.is_empty() {
            return;
        }
        let rows = std::mem::take(&mut batch.scopes);
        let data = grouped(batch);
        self.state.update(|snapshot| {
            snapshot.scopes.retain(|scope, _| !scopes.contains(scope));
            snapshot.data.retain(|scope, _| !scopes.contains(scope));
            for (scope, row) in &rows {
                snapshot.scopes.insert(scope.clone(), row.clone());
            }
            for (scope, scoped) in &data {
                snapshot.data.insert(scope.clone(), Arc::clone(scoped));
            }
        });
    }

    pub fn set_scope_meta(&self, scope: &str, meta: ScopeMeta, updated_at_ms: i64) {
        self.state.update(|snapshot| {
            let row = snapshot
                .scopes
                .entry(scope.to_owned())
                .or_insert_with(|| ScopeRow {
                    scope: scope.to_owned(),
                    ..ScopeRow::default()
                });
            row.tenant.clone_from(&meta.tenant);
            row.kind.clone_from(&meta.kind);
            row.excluded = meta.excluded;
            if updated_at_ms > row.updated_at_ms {
                row.updated_at_ms = updated_at_ms;
            }
            if let Some(session) = snapshot
                .data
                .contains_key(scope)
                .then(|| snapshot.scoped(scope))
                .and_then(|scoped| scoped.session.as_mut())
            {
                session.tenant.clone_from(&meta.tenant);
                session.kind.clone_from(&meta.kind);
                session.excluded = meta.excluded;
            }
        });
    }

    #[must_use]
    pub fn search(
        &self,
        setup: &SessionSetup,
        query: &str,
        scope_filter: Option<&str>,
        tool_filter: Option<&str>,
        limit: u32,
    ) -> QueryResult {
        let parsed = parse_websearch_query(query);
        let snapshot = self.state.get();
        let allowed = visible_scopes(&snapshot, setup);
        let mut scored: Vec<(f32, i64, Vec<Option<String>>)> = Vec::new();
        for event in snapshot.events() {
            if !allowed.contains(&event.scope) {
                continue;
            }
            if let Some(target) = scope_filter
                && event.scope != target
            {
                continue;
            }
            if let Some(target) = tool_filter
                && event.tool != target
            {
                continue;
            }
            let primary = format!("{} {}", event.tool, event.kind).to_ascii_lowercase();
            let secondary = event.text.to_ascii_lowercase();
            let score = score_weighted(&parsed, &primary, &secondary, "");
            if score <= 0.0 {
                continue;
            }
            scored.push((
                score,
                event.at_ms,
                vec![
                    Some(event.scope.clone()),
                    Some(event.turn_id.clone()),
                    Some(event.seq.to_string()),
                    Some(event.kind.clone()),
                    Some(event.tool.clone()),
                    Some(event.text.clone()),
                    Some(event.at_ms.to_string()),
                ],
            ));
        }
        scored.sort_by(|left, right| {
            right
                .0
                .total_cmp(&left.0)
                .then_with(|| right.1.cmp(&left.1))
        });
        let cap = usize::try_from(limit).unwrap_or(usize::MAX);
        let truncated = scored.len() > cap;
        let rows = scored.into_iter().take(cap).map(|entry| entry.2).collect();
        QueryResult {
            columns: vec![
                "scope".to_owned(),
                "turn_id".to_owned(),
                "seq".to_owned(),
                "kind".to_owned(),
                "tool".to_owned(),
                "text".to_owned(),
                "at_ms".to_owned(),
            ],
            rows,
            truncated,
        }
    }
}

impl ReadOnlySql for MemoryLogIndex {
    fn dialect(&self) -> SqlDialect {
        SqlDialect::Sqlite
    }

    fn query<'a>(
        &'a self,
        setup: &'a SessionSetup,
        bounds: QueryBounds,
        sql: &'a str,
        params: &'a [&'a str],
    ) -> StoreFuture<'a, Result<QueryResult, LogQueryError>> {
        Box::pin(async move {
            setup.validate()?;
            bounds.validate()?;
            validate_readonly_sql(sql)?;
            let snapshot = self.state.get();
            execute_memory_sql(&snapshot, setup, bounds, sql, params)
        })
    }
}

fn merge(snapshot: &mut Snapshot, batch: &ProjectedBatch) {
    for (scope, row) in &batch.scopes {
        snapshot
            .scopes
            .entry(scope.clone())
            .and_modify(|existing| {
                if row.updated_at_ms > existing.updated_at_ms {
                    existing.updated_at_ms = row.updated_at_ms;
                }
            })
            .or_insert_with(|| row.clone());
    }
    for (scope, delta) in &batch.sessions {
        let scoped = snapshot.scoped(scope);
        match &mut scoped.session {
            Some(existing) => merge_session(existing, delta),
            None => scoped.session = Some(delta.clone()),
        }
    }
    for ((scope, turn_id), delta) in &batch.turns {
        snapshot
            .scoped(scope)
            .turns
            .entry(turn_id.clone())
            .and_modify(|existing| merge_turn(existing, delta))
            .or_insert_with(|| delta.clone());
    }
    for event in &batch.events {
        snapshot
            .scoped(&event.scope)
            .events
            .entry((event.seq, event.ordinal))
            .or_insert_with(|| event.clone());
    }
}

fn merge_session(existing: &mut SessionDelta, delta: &SessionDelta) {
    if !delta.tenant.is_empty() {
        existing.tenant.clone_from(&delta.tenant);
    }
    if !delta.kind.is_empty() {
        existing.kind.clone_from(&delta.kind);
    }
    if delta.excluded {
        existing.excluded = true;
    }
    if delta.parent_scope.is_some() {
        existing.parent_scope.clone_from(&delta.parent_scope);
    }
    if !delta.title.is_empty() {
        existing.title.clone_from(&delta.title);
    }
    if !delta.harness.is_empty() {
        existing.harness.clone_from(&delta.harness);
    }
    if !delta.model.is_empty() {
        existing.model.clone_from(&delta.model);
    }
    existing.turn_count += delta.turn_count;
    existing.event_count += delta.event_count;
    if existing.first_at_ms == 0
        || (delta.first_at_ms > 0 && delta.first_at_ms < existing.first_at_ms)
    {
        existing.first_at_ms = delta.first_at_ms;
    }
    if delta.updated_at_ms > existing.updated_at_ms {
        existing.updated_at_ms = delta.updated_at_ms;
    }
}

fn merge_turn(existing: &mut TurnDelta, delta: &TurnDelta) {
    if existing.seq == 0 {
        existing.seq = delta.seq;
    }
    if !delta.status.is_empty() {
        existing.status.clone_from(&delta.status);
    }
    if !delta.outcome.is_empty() {
        existing.outcome.clone_from(&delta.outcome);
    }
    if !delta.actor.is_empty() {
        existing.actor.clone_from(&delta.actor);
    }
    if !delta.prompt.is_empty() {
        existing.prompt.clone_from(&delta.prompt);
    }
    if !delta.response.is_empty() {
        existing.response.push_str(&delta.response);
    }
    if existing.started_at_ms == 0 {
        existing.started_at_ms = delta.started_at_ms;
    }
    if delta.ended_at_ms > existing.ended_at_ms {
        existing.ended_at_ms = delta.ended_at_ms;
    }
}

fn visible_scopes(snapshot: &Snapshot, setup: &SessionSetup) -> BTreeSet<String> {
    let tenant = setting_value(setup, "nanocode.tenant");
    let excluded_kinds: BTreeSet<&str> = setting_value(setup, "nanocode.exclude_kinds")
        .map(|raw| raw.split(',').filter(|kind| !kind.is_empty()).collect())
        .unwrap_or_default();
    snapshot
        .scopes
        .values()
        .filter(|row| {
            !row.excluded
                && tenant.is_none_or(|wanted| wanted.is_empty() || row.tenant == wanted)
                && !excluded_kinds.contains(row.kind.as_str())
        })
        .map(|row| row.scope.clone())
        .collect()
}

fn setting_value<'a>(setup: &'a SessionSetup, key: &str) -> Option<&'a str> {
    setup
        .settings
        .iter()
        .rev()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
}

struct ParsedQuery {
    phrases: Vec<String>,
    groups: Vec<Vec<String>>,
    excludes: Vec<String>,
    highlights: Vec<String>,
}

fn parse_websearch_query(query: &str) -> ParsedQuery {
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

fn read_quoted_phrase(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> String {
    let mut phrase = String::new();
    for next in chars.by_ref() {
        if next == '"' {
            break;
        }
        phrase.push(next);
    }
    phrase.trim().to_ascii_lowercase()
}

fn read_plain_token(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> String {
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
fn push_query_piece(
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

fn score_weighted(parsed: &ParsedQuery, primary: &str, secondary: &str, tertiary: &str) -> f32 {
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

fn term_weight(term: &str, primary: &str, secondary: &str, tertiary: &str) -> f32 {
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

fn make_snippet(text: &str, needles: &[String]) -> String {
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

struct ParsedSelect {
    columns: Vec<String>,
    table: String,
    where_clause: Option<String>,
    order_by: Option<(String, bool)>,
    limit: Option<usize>,
    count_only: bool,
}

fn execute_memory_sql(
    snapshot: &Snapshot,
    setup: &SessionSetup,
    bounds: QueryBounds,
    sql: &str,
    params: &[&str],
) -> Result<QueryResult, LogQueryError> {
    let parsed = parse_simple_select(sql)?;
    let allowed = visible_scopes(snapshot, setup);
    let (all_columns, mut table_rows) =
        materialize_source(snapshot, &allowed, &parsed.table, params)?;
    if let Some(where_clause) = &parsed.where_clause {
        let predicates = parse_predicates(where_clause, params)?;
        table_rows.retain(|row| matches_predicates(&all_columns, row, &predicates));
    }
    if parsed.count_only {
        return Ok(QueryResult {
            columns: vec!["count".to_owned()],
            rows: vec![vec![Some(table_rows.len().to_string())]],
            truncated: false,
        });
    }
    if let Some((col, desc)) = &parsed.order_by
        && let Some(idx) = all_columns
            .iter()
            .position(|name| name.eq_ignore_ascii_case(col))
    {
        table_rows.sort_by(|left, right| {
            let ordering = compare_cells(left.get(idx), right.get(idx));
            if *desc { ordering.reverse() } else { ordering }
        });
    }
    let (out_cols, indices) = select_projection(&all_columns, &parsed.columns)?;
    let max_rows = usize::try_from(bounds.max_rows).unwrap_or(usize::MAX);
    let cap = parsed.limit.map_or(max_rows, |limit| limit.min(max_rows));
    let mut out_rows = Vec::new();
    let mut total_bytes = 0usize;
    let max_bytes = usize::try_from(bounds.max_bytes).unwrap_or(usize::MAX);
    let mut truncated = false;
    for row in table_rows {
        if out_rows.len() >= cap {
            truncated = true;
            break;
        }
        let projected: Vec<Option<String>> = indices
            .iter()
            .map(|&idx| row.get(idx).cloned().flatten().map(Cow::into_owned))
            .collect();
        let row_bytes: usize = projected
            .iter()
            .map(|cell| cell.as_ref().map_or(4, String::len))
            .sum();
        if !out_rows.is_empty() && total_bytes.saturating_add(row_bytes) > max_bytes {
            truncated = true;
            break;
        }
        total_bytes = total_bytes.saturating_add(row_bytes);
        out_rows.push(projected);
    }
    Ok(QueryResult {
        columns: out_cols,
        rows: out_rows,
        truncated,
    })
}

type Row<'a> = Vec<Option<Cow<'a, str>>>;

type TabularRows<'a> = (Vec<String>, Vec<Row<'a>>);

fn materialize_source<'a>(
    snapshot: &'a Snapshot,
    allowed: &BTreeSet<String>,
    source: &str,
    params: &[&str],
) -> Result<TabularRows<'a>, LogQueryError> {
    if let Some((func_name, args)) = parse_table_function(source, params)? {
        if func_name.eq_ignore_ascii_case("nanocode_log_search_events") {
            return Ok(materialize_search_events(snapshot, allowed, &args));
        }
        if func_name.eq_ignore_ascii_case("nanocode_log_search_turns") {
            return Ok(materialize_search_turns(snapshot, allowed, &args));
        }
        if func_name.eq_ignore_ascii_case("nanocode_log_grep_events") {
            return Ok(materialize_grep_events(snapshot, allowed, &args));
        }
        return Err(LogQueryError::Rejected(format!(
            "unsupported table function in memory engine: {func_name}"
        )));
    }
    materialize_table(snapshot, allowed, source)
}

fn parse_table_function(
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

fn resolve_fn_arg(raw: &str, params: &[&str]) -> Result<String, LogQueryError> {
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

fn materialize_search_events<'a>(
    snapshot: &'a Snapshot,
    allowed: &BTreeSet<String>,
    args: &[String],
) -> TabularRows<'a> {
    let query = args.first().map_or("", String::as_str);
    let scope_filter = args.get(1).map_or("", String::as_str);
    let tool_filter = args.get(2).map_or("", String::as_str);
    let cap = args
        .get(3)
        .and_then(|val| val.parse::<usize>().ok())
        .unwrap_or(20)
        .clamp(1, 500);
    let parsed = parse_websearch_query(query);
    let mut scored: Vec<(f32, i64, Row<'a>)> = Vec::new();
    for event in snapshot.events() {
        if !allowed.contains(&event.scope)
            || (!scope_filter.is_empty() && event.scope != scope_filter)
            || (!tool_filter.is_empty() && event.tool != tool_filter)
        {
            continue;
        }
        let primary = format!("{} {}", event.tool, event.kind).to_ascii_lowercase();
        let score = score_weighted(&parsed, &primary, &event.text.to_ascii_lowercase(), "");
        if score <= 0.0 {
            continue;
        }
        scored.push((
            score,
            event.at_ms,
            vec![
                Some(Cow::Borrowed(event.scope.as_str())),
                Some(Cow::Borrowed(event.turn_id.as_str())),
                Some(Cow::Owned(event.seq.to_string())),
                Some(Cow::Borrowed(event.kind.as_str())),
                Some(Cow::Borrowed(event.tool.as_str())),
                Some(Cow::Owned(make_snippet(&event.text, &parsed.highlights))),
                Some(Cow::Owned(event.at_ms.to_string())),
                Some(Cow::Owned(format!("{score:.3}"))),
            ],
        ));
    }
    scored.sort_by(|left, right| {
        right
            .0
            .total_cmp(&left.0)
            .then_with(|| right.1.cmp(&left.1))
    });
    let rows = scored.into_iter().take(cap).map(|entry| entry.2).collect();
    let cols = [
        "scope", "turn_id", "seq", "kind", "tool", "snippet", "at_ms", "rank",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    (cols, rows)
}

fn materialize_search_turns<'a>(
    snapshot: &'a Snapshot,
    allowed: &BTreeSet<String>,
    args: &[String],
) -> TabularRows<'a> {
    let query = args.first().map_or("", String::as_str);
    let scope_filter = args.get(1).map_or("", String::as_str);
    let cap = args
        .get(2)
        .and_then(|val| val.parse::<usize>().ok())
        .unwrap_or(20)
        .clamp(1, 500);
    let parsed = parse_websearch_query(query);
    let mut scored: Vec<(f32, i64, Row<'a>)> = Vec::new();
    for turn in snapshot.turns() {
        if !allowed.contains(&turn.scope)
            || (!scope_filter.is_empty() && turn.scope != scope_filter)
        {
            continue;
        }
        let tertiary =
            format!("{} {} {}", turn.actor, turn.status, turn.outcome).to_ascii_lowercase();
        let score = score_weighted(
            &parsed,
            &turn.prompt.to_ascii_lowercase(),
            &turn.response.to_ascii_lowercase(),
            &tertiary,
        );
        if score <= 0.0 {
            continue;
        }
        let body = if turn.response.is_empty() {
            turn.prompt.as_str()
        } else {
            turn.response.as_str()
        };
        scored.push((
            score,
            turn.started_at_ms,
            vec![
                Some(Cow::Borrowed(turn.scope.as_str())),
                Some(Cow::Borrowed(turn.turn_id.as_str())),
                Some(Cow::Owned(turn.seq.to_string())),
                Some(Cow::Borrowed(turn.status.as_str())),
                Some(Cow::Borrowed(turn.outcome.as_str())),
                Some(Cow::Borrowed(turn.actor.as_str())),
                Some(Cow::Borrowed(turn.prompt.as_str())),
                Some(Cow::Owned(make_snippet(body, &parsed.highlights))),
                Some(Cow::Owned(turn.started_at_ms.to_string())),
                Some(Cow::Owned(format!("{score:.3}"))),
            ],
        ));
    }
    scored.sort_by(|left, right| {
        right
            .0
            .total_cmp(&left.0)
            .then_with(|| right.1.cmp(&left.1))
    });
    let rows = scored.into_iter().take(cap).map(|entry| entry.2).collect();
    let cols = [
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
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    (cols, rows)
}

fn materialize_grep_events<'a>(
    snapshot: &'a Snapshot,
    allowed: &BTreeSet<String>,
    args: &[String],
) -> TabularRows<'a> {
    let needle = args.first().map_or("", String::as_str).to_ascii_lowercase();
    let scope_filter = args.get(1).map_or("", String::as_str);
    let tool_filter = args.get(2).map_or("", String::as_str);
    let cap = args
        .get(3)
        .and_then(|val| val.parse::<usize>().ok())
        .unwrap_or(20)
        .clamp(1, 500);
    let mut matched: Vec<(i64, Vec<Option<Cow<'a, str>>>)> = Vec::new();
    if !needle.is_empty() {
        let needles = [needle.clone()];
        for event in snapshot.events() {
            if !allowed.contains(&event.scope)
                || (!scope_filter.is_empty() && event.scope != scope_filter)
                || (!tool_filter.is_empty() && event.tool != tool_filter)
                || !event.text.to_ascii_lowercase().contains(needle.as_str())
            {
                continue;
            }
            matched.push((
                event.at_ms,
                vec![
                    Some(Cow::Borrowed(event.scope.as_str())),
                    Some(Cow::Borrowed(event.turn_id.as_str())),
                    Some(Cow::Owned(event.seq.to_string())),
                    Some(Cow::Borrowed(event.kind.as_str())),
                    Some(Cow::Borrowed(event.tool.as_str())),
                    Some(Cow::Owned(make_snippet(&event.text, &needles))),
                    Some(Cow::Owned(event.at_ms.to_string())),
                ],
            ));
        }
    }
    matched.sort_by_key(|left| std::cmp::Reverse(left.0));
    let rows = matched.into_iter().take(cap).map(|entry| entry.1).collect();
    let cols = [
        "scope", "turn_id", "seq", "kind", "tool", "snippet", "at_ms",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    (cols, rows)
}

fn materialize_table<'a>(
    snapshot: &'a Snapshot,
    allowed: &BTreeSet<String>,
    table: &str,
) -> Result<TabularRows<'a>, LogQueryError> {
    match table {
        "nanocode_log_scopes" => Ok((
            vec![
                "scope".to_owned(),
                "tenant".to_owned(),
                "kind".to_owned(),
                "excluded".to_owned(),
                "updated_at_ms".to_owned(),
            ],
            snapshot
                .scopes
                .values()
                .filter(|row| allowed.contains(&row.scope))
                .map(|row| {
                    vec![
                        Some(Cow::Borrowed(row.scope.as_str())),
                        Some(Cow::Borrowed(row.tenant.as_str())),
                        Some(Cow::Borrowed(row.kind.as_str())),
                        Some(Cow::Owned(row.excluded.to_string())),
                        Some(Cow::Owned(row.updated_at_ms.to_string())),
                    ]
                })
                .collect(),
        )),
        "nanocode_log_sessions" => Ok((
            vec![
                "scope".to_owned(),
                "tenant".to_owned(),
                "kind".to_owned(),
                "excluded".to_owned(),
                "parent_scope".to_owned(),
                "title".to_owned(),
                "harness".to_owned(),
                "model".to_owned(),
                "turn_count".to_owned(),
                "event_count".to_owned(),
                "first_at_ms".to_owned(),
                "updated_at_ms".to_owned(),
            ],
            snapshot
                .sessions()
                .filter(|row| allowed.contains(&row.scope))
                .map(|row| {
                    let meta = snapshot.scopes.get(&row.scope);
                    let tenant = meta.map_or(row.tenant.as_str(), |s| s.tenant.as_str());
                    let kind = meta.map_or(row.kind.as_str(), |s| s.kind.as_str());
                    let excluded = meta.map_or(row.excluded, |s| s.excluded);
                    vec![
                        Some(Cow::Borrowed(row.scope.as_str())),
                        Some(Cow::Borrowed(tenant)),
                        Some(Cow::Borrowed(kind)),
                        Some(Cow::Borrowed(if excluded { "true" } else { "false" })),
                        row.parent_scope.as_deref().map(Cow::Borrowed),
                        Some(Cow::Borrowed(row.title.as_str())),
                        Some(Cow::Borrowed(row.harness.as_str())),
                        Some(Cow::Borrowed(row.model.as_str())),
                        Some(Cow::Owned(row.turn_count.to_string())),
                        Some(Cow::Owned(row.event_count.to_string())),
                        Some(Cow::Owned(row.first_at_ms.to_string())),
                        Some(Cow::Owned(row.updated_at_ms.to_string())),
                    ]
                })
                .collect(),
        )),
        "nanocode_log_turns" => Ok((
            vec![
                "scope".to_owned(),
                "turn_id".to_owned(),
                "tenant".to_owned(),
                "seq".to_owned(),
                "status".to_owned(),
                "outcome".to_owned(),
                "actor".to_owned(),
                "prompt".to_owned(),
                "response".to_owned(),
                "started_at_ms".to_owned(),
                "ended_at_ms".to_owned(),
            ],
            snapshot
                .turns()
                .filter(|row| allowed.contains(&row.scope))
                .map(|row| {
                    let tenant = snapshot
                        .scopes
                        .get(&row.scope)
                        .map_or(row.tenant.as_str(), |s| s.tenant.as_str());
                    vec![
                        Some(Cow::Borrowed(row.scope.as_str())),
                        Some(Cow::Borrowed(row.turn_id.as_str())),
                        Some(Cow::Borrowed(tenant)),
                        Some(Cow::Owned(row.seq.to_string())),
                        Some(Cow::Borrowed(row.status.as_str())),
                        Some(Cow::Borrowed(row.outcome.as_str())),
                        Some(Cow::Borrowed(row.actor.as_str())),
                        Some(Cow::Borrowed(row.prompt.as_str())),
                        Some(Cow::Borrowed(row.response.as_str())),
                        Some(Cow::Owned(row.started_at_ms.to_string())),
                        Some(Cow::Owned(row.ended_at_ms.to_string())),
                    ]
                })
                .collect(),
        )),
        "nanocode_log_events" => Ok((
            vec![
                "scope".to_owned(),
                "seq".to_owned(),
                "ordinal".to_owned(),
                "tenant".to_owned(),
                "turn_id".to_owned(),
                "kind".to_owned(),
                "tool".to_owned(),
                "call_id".to_owned(),
                "status".to_owned(),
                "text".to_owned(),
                "payload".to_owned(),
                "at_ms".to_owned(),
            ],
            snapshot
                .events()
                .filter(|row| allowed.contains(&row.scope))
                .map(|row| {
                    let tenant = snapshot
                        .scopes
                        .get(&row.scope)
                        .map_or(row.tenant.as_str(), |s| s.tenant.as_str());
                    vec![
                        Some(Cow::Borrowed(row.scope.as_str())),
                        Some(Cow::Owned(row.seq.to_string())),
                        Some(Cow::Owned(row.ordinal.to_string())),
                        Some(Cow::Borrowed(tenant)),
                        Some(Cow::Borrowed(row.turn_id.as_str())),
                        Some(Cow::Borrowed(row.kind.as_str())),
                        Some(Cow::Borrowed(row.tool.as_str())),
                        Some(Cow::Borrowed(row.call_id.as_str())),
                        Some(Cow::Borrowed(row.status.as_str())),
                        Some(Cow::Borrowed(row.text.as_str())),
                        Some(Cow::Borrowed(row.payload.as_str())),
                        Some(Cow::Owned(row.at_ms.to_string())),
                    ]
                })
                .collect(),
        )),
        other => Err(LogQueryError::Rejected(format!(
            "unknown table in memory engine: {other}"
        ))),
    }
}

fn parse_simple_select(sql: &str) -> Result<ParsedSelect, LogQueryError> {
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

fn find_keyword(upper: &str, keyword: &str) -> Option<usize> {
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

enum PredicateOp {
    Eq,
    Ne,
    Ge,
    Le,
    Gt,
    Lt,
    Like,
}

struct Predicate {
    column: String,
    op: PredicateOp,
    value: String,
}

fn parse_predicates(clause: &str, params: &[&str]) -> Result<Vec<Predicate>, LogQueryError> {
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

fn split_and(clause: &str) -> Vec<&str> {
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

fn split_predicate(expr: &str) -> Result<(&str, PredicateOp, &str), LogQueryError> {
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

fn resolve_value(rhs: &str, params: &[&str]) -> Result<String, LogQueryError> {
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

fn matches_predicates(
    columns: &[String],
    row: &[Option<Cow<'_, str>>],
    predicates: &[Predicate],
) -> bool {
    for pred in predicates {
        let Some(idx) = columns
            .iter()
            .position(|name| name.eq_ignore_ascii_case(&pred.column))
        else {
            return false;
        };
        let cell = row.get(idx).and_then(Option::as_deref).unwrap_or_default();
        let matched = match pred.op {
            PredicateOp::Eq => cell == pred.value,
            PredicateOp::Ne => cell != pred.value,
            PredicateOp::Gt => compare_values(cell, &pred.value).is_gt(),
            PredicateOp::Ge => compare_values(cell, &pred.value).is_ge(),
            PredicateOp::Lt => compare_values(cell, &pred.value).is_lt(),
            PredicateOp::Le => compare_values(cell, &pred.value).is_le(),
            PredicateOp::Like => {
                like_match(&cell.to_ascii_lowercase(), &pred.value.to_ascii_lowercase())
            }
        };
        if !matched {
            return false;
        }
    }
    true
}

fn compare_values(left: &str, right: &str) -> std::cmp::Ordering {
    if let (Ok(l), Ok(r)) = (left.parse::<i64>(), right.parse::<i64>()) {
        return l.cmp(&r);
    }
    if let (Ok(l), Ok(r)) = (left.parse::<f64>(), right.parse::<f64>()) {
        return l.total_cmp(&r);
    }
    left.cmp(right)
}

fn compare_cells(
    left: Option<&Option<Cow<'_, str>>>,
    right: Option<&Option<Cow<'_, str>>>,
) -> std::cmp::Ordering {
    let l = left.and_then(Option::as_deref).unwrap_or_default();
    let r = right.and_then(Option::as_deref).unwrap_or_default();
    compare_values(l, r)
}

fn like_match(text: &str, pattern: &str) -> bool {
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

fn select_projection(
    all_columns: &[String],
    requested: &[String],
) -> Result<(Vec<String>, Vec<usize>), LogQueryError> {
    if requested.len() == 1 && requested.first().map(String::as_str) == Some("*") {
        return Ok((all_columns.to_vec(), (0..all_columns.len()).collect()));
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
