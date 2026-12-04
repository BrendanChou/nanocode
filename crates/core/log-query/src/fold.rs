use crate::{LogQueryError, sim};
use nanocode_durability_core::{
    Fact, Marker, Outcome as FactOutcome, StoredFact, TurnStatus, Value,
};
use nanocode_turnlog::{Outcome, PartKind, Record, Status};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

pub const MAX_TEXT_BYTES: usize = 65_536;
pub const MAX_PAYLOAD_BYTES: usize = 65_536;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeMeta {
    pub tenant: String,
    pub kind: String,
    pub excluded: bool,
}

impl ScopeMeta {
    #[must_use]
    pub fn excluded(tenant: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            tenant: tenant.into(),
            kind: kind.into(),
            excluded: true,
        }
    }

    #[must_use]
    pub fn included(tenant: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            tenant: tenant.into(),
            kind: kind.into(),
            excluded: false,
        }
    }
}

pub trait ScopeClassifier: Send + Sync {
    fn classify(&self, scope: &str) -> ScopeMeta;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultClassifier;

impl ScopeClassifier for DefaultClassifier {
    fn classify(&self, _scope: &str) -> ScopeMeta {
        ScopeMeta::default()
    }
}

#[derive(Clone, Debug, Default)]
pub struct PrefixClassifier {
    rules: Vec<(String, ScopeMeta)>,
    default_meta: ScopeMeta,
}

impl PrefixClassifier {
    #[must_use]
    pub const fn new(default_meta: ScopeMeta) -> Self {
        Self {
            rules: Vec::new(),
            default_meta,
        }
    }

    #[must_use]
    pub fn rule(mut self, prefix: impl Into<String>, meta: ScopeMeta) -> Self {
        self.rules.push((prefix.into(), meta));
        self
    }

    #[must_use]
    pub fn exclude_prefix(self, prefix: impl Into<String>, kind: impl Into<String>) -> Self {
        let tenant = self.default_meta.tenant.clone();
        self.rule(prefix, ScopeMeta::excluded(tenant, kind))
    }
}

impl ScopeClassifier for PrefixClassifier {
    fn classify(&self, scope: &str) -> ScopeMeta {
        for (prefix, meta) in &self.rules {
            if scope.starts_with(prefix.as_str()) {
                return meta.clone();
            }
        }
        self.default_meta.clone()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeRow {
    pub scope: String,
    pub tenant: String,
    pub kind: String,
    pub excluded: bool,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDelta {
    pub scope: String,
    #[serde(default)]
    pub tenant: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub excluded: bool,
    pub parent_scope: Option<String>,
    pub title: String,
    pub harness: String,
    pub model: String,
    pub turn_count: i64,
    pub event_count: i64,
    pub first_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnDelta {
    pub scope: String,
    pub turn_id: String,
    #[serde(default)]
    pub tenant: String,
    #[serde(default)]
    pub scope_kind: String,
    #[serde(default)]
    pub excluded: bool,
    pub seq: i64,
    pub status: String,
    pub outcome: String,
    pub actor: String,
    pub prompt: String,
    pub response: String,
    pub started_at_ms: i64,
    pub ended_at_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventRow {
    pub scope: String,
    pub seq: i64,
    pub ordinal: i32,
    #[serde(default)]
    pub tenant: String,
    #[serde(default)]
    pub scope_kind: String,
    #[serde(default)]
    pub excluded: bool,
    pub turn_id: String,
    pub kind: String,
    pub tool: String,
    pub call_id: String,
    pub status: String,
    pub text: String,
    pub payload: String,
    pub at_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProjectedBatch {
    pub scopes: BTreeMap<String, ScopeRow>,
    pub sessions: BTreeMap<String, SessionDelta>,
    pub turns: BTreeMap<(String, String), TurnDelta>,
    pub events: Vec<EventRow>,
}

impl ProjectedBatch {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.scopes.is_empty()
            && self.sessions.is_empty()
            && self.turns.is_empty()
            && self.events.is_empty()
    }

    pub fn record_scope(&mut self, scope: &str, meta: ScopeMeta, at_ms: i64) {
        let excluded = if sim::mutated(sim::Mutation::SkipExclusion) {
            false
        } else {
            meta.excluded
        };
        let entry = self
            .scopes
            .entry(scope.to_owned())
            .or_insert_with(|| ScopeRow {
                scope: scope.to_owned(),
                tenant: meta.tenant.clone(),
                kind: meta.kind.clone(),
                excluded,
                updated_at_ms: at_ms,
            });
        if at_ms > entry.updated_at_ms {
            entry.updated_at_ms = at_ms;
        }
        let (tenant, kind, excl) = (entry.tenant.clone(), entry.kind.clone(), entry.excluded);
        if let Some(session) = self.sessions.get_mut(scope) {
            if session.tenant.is_empty() {
                session.tenant = tenant;
            }
            if session.kind.is_empty() {
                session.kind = kind;
            }
            session.excluded = excl;
        }
    }

    fn scope_fields(&self, scope: &str) -> (String, String, bool) {
        self.scopes
            .get(scope)
            .map(|row| (row.tenant.clone(), row.kind.clone(), row.excluded))
            .unwrap_or_default()
    }

    pub fn touch_session(&mut self, scope: &str, at_ms: i64) -> &mut SessionDelta {
        let meta = self
            .scopes
            .get(scope)
            .map(|row| (row.tenant.clone(), row.kind.clone(), row.excluded));
        let session = self.sessions.entry(scope.to_owned()).or_insert_with(|| {
            let (tenant, kind, excluded) = meta.clone().unwrap_or_default();
            SessionDelta {
                scope: scope.to_owned(),
                tenant,
                kind,
                excluded,
                first_at_ms: at_ms,
                updated_at_ms: at_ms,
                ..SessionDelta::default()
            }
        });
        if let Some((tenant, kind, excluded)) = meta {
            if session.tenant.is_empty() {
                session.tenant = tenant;
            }
            if session.kind.is_empty() {
                session.kind = kind;
            }
            session.excluded = excluded;
        }
        if at_ms > 0 && (session.first_at_ms == 0 || at_ms < session.first_at_ms) {
            session.first_at_ms = at_ms;
        }
        if at_ms > session.updated_at_ms {
            session.updated_at_ms = at_ms;
        }
        session
    }

    pub fn touch_turn(
        &mut self,
        scope: &str,
        turn_id: &str,
        seq: i64,
        at_ms: i64,
    ) -> &mut TurnDelta {
        let key = (scope.to_owned(), turn_id.to_owned());
        let (tenant, scope_kind, excluded) = self.scope_fields(scope);
        let is_new = !self.turns.contains_key(&key);
        if is_new {
            let session = self.touch_session(scope, at_ms);
            session.turn_count += 1;
        }
        let turn = self.turns.entry(key).or_insert_with(|| TurnDelta {
            scope: scope.to_owned(),
            turn_id: turn_id.to_owned(),
            tenant: tenant.clone(),
            scope_kind: scope_kind.clone(),
            excluded,
            seq,
            started_at_ms: at_ms,
            ..TurnDelta::default()
        });
        if turn.tenant.is_empty() && !tenant.is_empty() {
            turn.tenant = tenant;
        }
        if turn.scope_kind.is_empty() && !scope_kind.is_empty() {
            turn.scope_kind = scope_kind;
        }
        turn.excluded = turn.excluded || excluded;
        if seq > 0 && (turn.seq == 0 || seq < turn.seq) {
            turn.seq = seq;
        }
        if at_ms > 0 && (turn.started_at_ms == 0 || at_ms < turn.started_at_ms) {
            turn.started_at_ms = at_ms;
        }
        turn
    }

    pub fn push_event(&mut self, mut event: EventRow) {
        if sim::mutated(sim::Mutation::DropEvent) && self.events.len() % 5 == 4 {
            return;
        }
        let (tenant, scope_kind, excluded) = self.scope_fields(&event.scope);
        if event.tenant.is_empty() {
            event.tenant = tenant;
        }
        if event.scope_kind.is_empty() {
            event.scope_kind = scope_kind;
        }
        event.excluded = event.excluded || excluded;
        let session = self.touch_session(&event.scope, event.at_ms);
        session.event_count += 1;
        self.events.push(event);
    }
}

pub fn fold_stored_rows(
    scope: &str,
    stored: &[(u64, String)],
    classifier: &dyn ScopeClassifier,
    batch: &mut ProjectedBatch,
) -> Result<(), LogQueryError> {
    let decoded = nanocode_turnlog::legacy_read::rows(stored)?;
    for row in &decoded {
        let records = row.records()?;
        fold_records(scope, row.seq, &records, classifier, batch);
    }
    Ok(())
}

pub fn fold_records(
    scope: &str,
    seq: u64,
    records: &[Record],
    classifier: &dyn ScopeClassifier,
    batch: &mut ProjectedBatch,
) {
    let seq_i64 = i64::try_from(seq).unwrap_or(i64::MAX);
    let mut ordinal = 0i32;
    let mut latest_at = 0i64;
    for record in records {
        if let Record::Event { at, .. } = record {
            latest_at = latest_at.max(i64::try_from(*at).unwrap_or(i64::MAX));
        }
        if let Record::Fact {
            fact: Fact::Decision(nanocode_durability_core::Decision::Time { unix_millis }),
            ..
        } = record
        {
            latest_at = latest_at.max(i64::try_from(*unix_millis).unwrap_or(i64::MAX));
        }
    }
    batch.record_scope(scope, classifier.classify(scope), latest_at);
    batch.touch_session(scope, latest_at);
    for record in records {
        if fold_one(scope, seq_i64, ordinal, latest_at, record, batch) {
            ordinal = ordinal.saturating_add(1);
        }
    }
}

fn fold_one(
    scope: &str,
    seq: i64,
    ordinal: i32,
    at_ms: i64,
    record: &Record,
    batch: &mut ProjectedBatch,
) -> bool {
    match record {
        Record::Admitted {
            prompt,
            metadata,
            turn,
            ..
        } => {
            let text = extract_text(prompt);
            let actor = extract_field(metadata, "actor");
            let t = batch.touch_turn(scope, turn, seq, at_ms);
            if !text.is_empty() {
                t.prompt = text.clone();
            }
            if !actor.is_empty() {
                t.actor = actor;
            }
            if t.status.is_empty() {
                t.status = "admitted".to_owned();
            }
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id: turn.clone(),
                kind: "admitted".to_owned(),
                text,
                payload: bounded(prompt.get(), MAX_PAYLOAD_BYTES),
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Record::Status { status, turn } => {
            fold_status(scope, seq, ordinal, at_ms, turn, status, batch)
        }
        Record::Call {
            call_id,
            input,
            tool,
            turn,
            ..
        }
        | Record::Intended {
            call_id,
            input,
            tool,
            turn,
            ..
        } => {
            let turn_id = turn.clone().unwrap_or_default();
            if !turn_id.is_empty() {
                batch.touch_turn(scope, &turn_id, seq, at_ms);
            }
            let text = extract_text(input);
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id,
                kind: "tool_call".to_owned(),
                tool: tool.clone(),
                call_id: call_id.clone(),
                text,
                payload: bounded(input.get(), MAX_PAYLOAD_BYTES),
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Record::Result { call_id, output } => {
            let text = extract_text(output);
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                kind: "tool_result".to_owned(),
                call_id: call_id.clone(),
                text,
                payload: bounded(output.get(), MAX_PAYLOAD_BYTES),
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Record::Model { response, turn } => {
            let text = extract_text(response);
            let t = batch.touch_turn(scope, turn, seq, at_ms);
            if !text.is_empty() {
                append_bounded(&mut t.response, &text, MAX_TEXT_BYTES);
            }
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id: turn.clone(),
                kind: "model".to_owned(),
                text,
                payload: bounded(response.get(), MAX_PAYLOAD_BYTES),
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Record::Part {
            kind, text, turn, ..
        } => {
            if matches!(kind, PartKind::Text) && !text.is_empty() {
                let t = batch.touch_turn(scope, turn, seq, at_ms);
                append_bounded(&mut t.response, text, MAX_TEXT_BYTES);
            }
            let kind_label = match kind {
                PartKind::Input => "part_input",
                PartKind::Signature => "part_signature",
                PartKind::Text => "part_text",
                PartKind::Thinking => "part_thinking",
            };
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id: turn.clone(),
                kind: kind_label.to_owned(),
                text: bounded(text, MAX_TEXT_BYTES),
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Record::Event {
            at, event, turn, ..
        } => {
            let event_at = i64::try_from(*at).unwrap_or(i64::MAX);
            let turn_id = turn.clone().unwrap_or_default();
            if !turn_id.is_empty() {
                batch.touch_turn(scope, &turn_id, seq, event_at);
            }
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id,
                kind: "event".to_owned(),
                text: extract_text(event),
                payload: bounded(event.get(), MAX_PAYLOAD_BYTES),
                at_ms: event_at,
                ..EventRow::default()
            });
            true
        }
        Record::Cell { update, .. } => {
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                kind: "cell".to_owned(),
                text: extract_text(update),
                payload: bounded(update.get(), MAX_PAYLOAD_BYTES),
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Record::Fact { fact, .. } => fold_fact(scope, seq, ordinal, at_ms, fact, batch),
        _ => false,
    }
}

fn fold_status(
    scope: &str,
    seq: i64,
    ordinal: i32,
    at_ms: i64,
    turn: &str,
    status: &Status,
    batch: &mut ProjectedBatch,
) -> bool {
    let (label, outcome, text) = match status {
        Status::Running => ("running", "", String::new()),
        Status::Cancelling => ("cancelling", "", String::new()),
        Status::Interrupted { note } => ("interrupted", "", bounded(note, MAX_TEXT_BYTES)),
        Status::Retrying { error, .. } => ("retrying", "", bounded(error, MAX_TEXT_BYTES)),
        Status::Replaced { prompt, .. } => ("replaced", "", extract_text(prompt)),
        Status::Finished {
            outcome, result, ..
        } => {
            let out = match outcome {
                Outcome::Completed => "completed",
                Outcome::Cancelled => "cancelled",
                Outcome::Failed => "failed",
            };
            ("finished", out, extract_text(result))
        }
    };
    let t = batch.touch_turn(scope, turn, seq, at_ms);
    t.status = label.to_owned();
    if !outcome.is_empty() {
        t.outcome = outcome.to_owned();
        if at_ms > 0 {
            t.ended_at_ms = at_ms;
        }
        if !text.is_empty() && t.response.is_empty() {
            t.response = text.clone();
        }
    }
    batch.push_event(EventRow {
        scope: scope.to_owned(),
        seq,
        ordinal,
        turn_id: turn.to_owned(),
        kind: "status".to_owned(),
        status: label.to_owned(),
        text,
        at_ms,
        ..EventRow::default()
    });
    true
}

fn fold_fact(
    scope: &str,
    seq: i64,
    ordinal: i32,
    at_ms: i64,
    fact: &StoredFact,
    batch: &mut ProjectedBatch,
) -> bool {
    match fact {
        Fact::Input(input) => {
            let (text, payload) = value_parts(&input.value);
            let t = batch.touch_turn(scope, &input.turn, seq, at_ms);
            if !text.is_empty() {
                t.prompt = text.clone();
            }
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id: input.turn.clone(),
                kind: "fact_input".to_owned(),
                text,
                payload,
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Fact::ModelOut(out) => {
            let (text, payload) = value_parts(&out.response);
            let t = batch.touch_turn(scope, &out.turn, seq, at_ms);
            if !text.is_empty() {
                append_bounded(&mut t.response, &text, MAX_TEXT_BYTES);
            }
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id: out.turn.clone(),
                kind: "fact_model".to_owned(),
                text,
                payload,
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Fact::Intent(intent) => {
            let turn_id = intent.turn.clone().unwrap_or_default();
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id,
                kind: "tool_call".to_owned(),
                tool: intent.tool.clone(),
                call_id: intent.call_id.clone(),
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Fact::EffectResult(result) => {
            let (text, payload) = value_parts(&result.output);
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                kind: "tool_result".to_owned(),
                call_id: result.call_id.clone(),
                text,
                payload,
                at_ms,
                ..EventRow::default()
            });
            true
        }
        Fact::Decision(nanocode_durability_core::Decision::Route { model }) => {
            let session = batch.touch_session(scope, at_ms);
            session.model = model.clone();
            false
        }
        Fact::Marker(Marker::Status { turn, status }) => {
            let (label, outcome) = match status {
                TurnStatus::Running => ("running", ""),
                TurnStatus::Cancelling => ("cancelling", ""),
                TurnStatus::Interrupted { .. } => ("interrupted", ""),
                TurnStatus::Retrying { .. } => ("retrying", ""),
                TurnStatus::Finished { outcome, .. } => (
                    "finished",
                    match outcome {
                        FactOutcome::Completed => "completed",
                        FactOutcome::Cancelled => "cancelled",
                        FactOutcome::Failed => "failed",
                    },
                ),
            };
            let t = batch.touch_turn(scope, turn, seq, at_ms);
            t.status = label.to_owned();
            if !outcome.is_empty() {
                t.outcome = outcome.to_owned();
                if at_ms > 0 {
                    t.ended_at_ms = at_ms;
                }
            }
            batch.push_event(EventRow {
                scope: scope.to_owned(),
                seq,
                ordinal,
                turn_id: turn.clone(),
                kind: "status".to_owned(),
                status: label.to_owned(),
                at_ms,
                ..EventRow::default()
            });
            true
        }
        _ => false,
    }
}

fn value_parts(value: &Value) -> (String, String) {
    match value {
        Value::Inline(raw) => (extract_text(raw), bounded(raw.get(), MAX_PAYLOAD_BYTES)),
        Value::Blob(_) => (String::new(), String::new()),
    }
}

fn extract_text(raw: &RawValue) -> String {
    text_of(raw.get())
}

const TEXT_KEYS: [&str; 7] = [
    "text",
    "content",
    "prompt",
    "instruction",
    "message",
    "output",
    "result",
];

fn push_text_piece(out: &mut String, text: &str) {
    if text.is_empty() || out.len() >= MAX_TEXT_BYTES {
        return;
    }
    if !out.is_empty() {
        out.push(' ');
    }
    append_bounded(out, text, MAX_TEXT_BYTES);
}

struct TextSeed<'a> {
    out: &'a mut String,
}

impl<'de> serde::de::DeserializeSeed<'de> for TextSeed<'_> {
    type Value = ();

    fn deserialize<D: serde::de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(TextVisitor { out: self.out })
    }
}

struct TextVisitor<'a> {
    out: &'a mut String,
}

impl<'de> serde::de::Visitor<'de> for TextVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("any json value")
    }

    fn visit_bool<E: serde::de::Error>(self, _value: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: serde::de::Error>(self, _value: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: serde::de::Error>(self, _value: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: serde::de::Error>(self, _value: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<(), E> {
        push_text_piece(self.out, value);
        Ok(())
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while let Some(()) = seq.next_element_seed(TextSeed { out: self.out })? {}
        Ok(())
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut slots: [Option<String>; 7] = Default::default();
        while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
            if let Some(pos) = TEXT_KEYS.iter().position(|candidate| *candidate == key.as_ref()) {
                let mut piece = String::new();
                map.next_value_seed(TextSeed { out: &mut piece })?;
                slots[pos] = Some(piece);
            } else {
                let _ = map.next_value::<serde::de::IgnoredAny>()?;
            }
        }
        for piece in slots.into_iter().rev().flatten() {
            push_text_piece(self.out, &piece);
            if self.out.len() >= MAX_TEXT_BYTES {
                break;
            }
        }
        Ok(())
    }
}

#[must_use]
pub fn text_of(json: &str) -> String {
    let trimmed = json.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    let mut deserializer = serde_json::Deserializer::from_str(trimmed);
    if serde::de::DeserializeSeed::deserialize(TextSeed { out: &mut out }, &mut deserializer).is_ok()
        && deserializer.end().is_ok()
    {
        return out;
    }
    bounded(json, MAX_TEXT_BYTES)
}

fn extract_field(raw: &RawValue, field: &str) -> String {
    field_of(raw.get(), field)
}

struct FieldVisitor<'a> {
    field: &'a str,
}

impl<'de> serde::de::Visitor<'de> for FieldVisitor<'_> {
    type Value = String;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a json object")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<String, A::Error> {
        let mut found = String::new();
        while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
            if key.as_ref() == self.field {
                struct StrOrIgnore;
                impl<'de> serde::de::Visitor<'de> for StrOrIgnore {
                    type Value = Option<String>;

                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str("string or ignored")
                    }

                    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Option<String>, E> {
                        Ok(Some(bounded(value, 256)))
                    }

                    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Option<String>, E> {
                        Ok(None)
                    }

                    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Option<String>, E> {
                        Ok(None)
                    }

                    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Option<String>, E> {
                        Ok(None)
                    }

                    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Option<String>, E> {
                        Ok(None)
                    }

                    fn visit_unit<E: serde::de::Error>(self) -> Result<Option<String>, E> {
                        Ok(None)
                    }

                    fn visit_none<E: serde::de::Error>(self) -> Result<Option<String>, E> {
                        Ok(None)
                    }

                    fn visit_seq<S: serde::de::SeqAccess<'de>>(self, mut seq: S) -> Result<Option<String>, S::Error> {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        Ok(None)
                    }

                    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut m: M) -> Result<Option<String>, M::Error> {
                        while m.next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?.is_some() {}
                        Ok(None)
                    }
                }
                struct Seed;
                impl<'de> serde::de::DeserializeSeed<'de> for Seed {
                    type Value = Option<String>;
                    fn deserialize<D: serde::de::Deserializer<'de>>(self, d: D) -> Result<Option<String>, D::Error> {
                        d.deserialize_any(StrOrIgnore)
                    }
                }
                if let Some(val) = map.next_value_seed(Seed)? {
                    found = val;
                }
            } else {
                let _ = map.next_value::<serde::de::IgnoredAny>()?;
            }
        }
        Ok(found)
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<String, E> {
        Ok(String::new())
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<String, E> {
        Ok(String::new())
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<String, E> {
        Ok(String::new())
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<String, E> {
        Ok(String::new())
    }
    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<String, E> {
        Ok(String::new())
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<String, E> {
        Ok(String::new())
    }
    fn visit_none<E: serde::de::Error>(self) -> Result<String, E> {
        Ok(String::new())
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<String, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(String::new())
    }
}

#[must_use]
pub fn field_of(json: &str, field: &str) -> String {
    let trimmed = json.trim();
    if trimmed.is_empty() || trimmed == "{}" || trimmed == "null" || !trimmed.starts_with('{') {
        return String::new();
    }
    if !trimmed.contains(field) {
        return String::new();
    }
    let mut deserializer = serde_json::Deserializer::from_str(trimmed);
    serde::Deserializer::deserialize_any(&mut deserializer, FieldVisitor { field })
        .unwrap_or_default()
}

pub fn append_bounded(target: &mut String, extra: &str, max_bytes: usize) {
    if target.len() >= max_bytes {
        return;
    }
    let remaining = max_bytes - target.len();
    let end = floor_boundary(extra, remaining);
    if let Some(slice) = extra.get(..end) {
        target.push_str(slice);
    }
}

#[must_use]
pub fn bounded(input: &str, max_bytes: usize) -> String {
    let end = floor_boundary(input, max_bytes);
    input.get(..end).unwrap_or_default().to_owned()
}

const fn floor_boundary(input: &str, max_bytes: usize) -> usize {
    if input.len() <= max_bytes {
        return input.len();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    end
}
