use nanocode_durability_core::{SqlDialect, StoreError, StoreFuture};
use nanocode_gatelog::{
    Block, ChunkKey, ChunkRow, ChunkSink, Content, Entry, GateStore, Hash, Head, INLINE_MAX,
    InputClass, LiveSink, Outcome, Session, Status, ValueKind, chunk_body, decode,
};
use nanocode_gates::{Extract, GateFacts};
use nanocode_log_query::{
    DefaultClassifier, LogQueryError, LogSource, LogTable, MAX_PAYLOAD_BYTES, MAX_TEXT_BYTES,
    QueryBounds, QueryResult, ReadOnlySql, RowSink, Scan, ScopeClassifier, ScopeMeta,
    SessionSetup, Visibility, append_bounded, bounded, field_of, select, sim, text_of,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

pub type SharedGateStore = Arc<dyn GateStore + Send + Sync>;

const STOPPED: &str = "the query took every row it needs";

pub trait GateSessions: Send + Sync {
    fn sessions(&self) -> StoreFuture<'_, Result<Vec<String>, LogQueryError>>;
}

impl GateSessions for Vec<String> {
    fn sessions(&self) -> StoreFuture<'_, Result<Vec<String>, LogQueryError>> {
        Box::pin(async move { Ok(self.clone()) })
    }
}

pub struct RecordedSessions(pub SharedGateStore);

impl GateSessions for RecordedSessions {
    fn sessions(&self) -> StoreFuture<'_, Result<Vec<String>, LogQueryError>> {
        Box::pin(async move {
            let records = self.0.records().await?;
            Ok(records.into_iter().map(|(id, _)| id).collect())
        })
    }
}

pub trait GateExtracts: Send + Sync {
    fn extract(&self, session: &str) -> Option<Arc<dyn Extract>>;
}

impl GateExtracts for GateFacts {
    fn extract(&self, session: &str) -> Option<Arc<dyn Extract>> {
        self.bound(session)
    }
}

impl GateExtracts for Arc<dyn Extract> {
    fn extract(&self, _session: &str) -> Option<Arc<dyn Extract>> {
        Some(Arc::clone(self))
    }
}

#[derive(Clone)]
pub struct GateLogIndex<C = DefaultClassifier> {
    store: SharedGateStore,
    sessions: Arc<dyn GateSessions>,
    classifier: Arc<C>,
    extracts: Option<Arc<dyn GateExtracts>>,
}

impl GateLogIndex<DefaultClassifier> {
    #[must_use]
    pub fn new(store: SharedGateStore, sessions: Arc<dyn GateSessions>) -> Self {
        Self {
            store,
            sessions,
            classifier: Arc::new(DefaultClassifier),
            extracts: None,
        }
    }
}

impl<C: ScopeClassifier + 'static> GateLogIndex<C> {
    #[must_use]
    pub fn with_classifier<C2: ScopeClassifier + 'static>(
        self,
        classifier: Arc<C2>,
    ) -> GateLogIndex<C2> {
        GateLogIndex {
            store: self.store,
            sessions: self.sessions,
            classifier,
            extracts: self.extracts,
        }
    }

    #[must_use]
    pub fn with_extracts(mut self, extracts: Arc<dyn GateExtracts>) -> Self {
        self.extracts = Some(extracts);
        self
    }
}

impl<C: ScopeClassifier + 'static> LogSource for GateLogIndex<C> {
    fn scan<'a>(
        &'a self,
        setup: &'a SessionSetup,
        scan: Scan,
        sink: &'a mut dyn RowSink,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async move {
            let visibility = Visibility::of(setup);
            for id in self.sessions.sessions().await? {
                let meta = self.classifier.classify(&id);
                let excluded = meta.excluded && !sim::mutated(sim::Mutation::SkipExclusion);
                if !visibility.allows(&meta.tenant, &meta.kind, excluded) {
                    continue;
                }
                let extract = self
                    .extracts
                    .as_ref()
                    .and_then(|extracts| extracts.extract(&id));
                let session = Session::new(id.as_str());
                if self.store.tip(&session).await?.is_none() {
                    continue;
                }
                let read = Read {
                    store: self.store.as_ref(),
                    session: &session,
                    meta: &meta,
                    excluded,
                    extract: extract.as_deref(),
                    scan,
                };
                if read.rows(sink).await? {
                    break;
                }
            }
            Ok(())
        })
    }
}

impl<C: ScopeClassifier + 'static> ReadOnlySql for GateLogIndex<C> {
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
        Box::pin(select(self, setup, bounds, sql, params))
    }
}

struct Read<'r> {
    store: &'r dyn GateStore,
    session: &'r Session,
    meta: &'r ScopeMeta,
    excluded: bool,
    extract: Option<&'r dyn Extract>,
    scan: Scan,
}

impl Read<'_> {
    async fn rows(&self, sink: &mut dyn RowSink) -> Result<bool, LogQueryError> {
        let mut pass = Pass::new(self, sink);
        let read = self.store.live(self.session, &mut pass).await;
        if let Some(error) = pass.failed.take() {
            return Err(error);
        }
        match read {
            Ok(_) => {}
            Err(_) if pass.stopped => return Ok(true),
            Err(StoreError::NotCommitted(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        }
        pass.close_turn();
        let resolved = self.resolve(&pass.pending, &pass.chunks, &pass.owners).await?;
        pass.flush(&resolved)?;
        pass.closing();
        Ok(pass.stopped)
    }

    async fn resolve(
        &self,
        pending: &[Pend],
        chunks: &HashMap<Hash, ChunkKey>,
        owners: &HashMap<u64, Option<u64>>,
    ) -> Result<Vec<Vec<u8>>, LogQueryError> {
        let mut wanted: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
        let mut keys: Vec<ChunkKey> = Vec::new();
        for pend in pending {
            match &pend.source {
                Source::Same { seq, entry } => {
                    wanted.entry(*seq).or_default().insert(*entry);
                }
                Source::Chunks(hashes) => {
                    for hash in hashes {
                        let key = chunks.get(hash).copied().ok_or_else(|| {
                            LogQueryError::Decode("a chunk is outside the live context".to_owned())
                        })?;
                        if !keys.contains(&key) {
                            keys.push(key);
                        }
                    }
                }
            }
        }
        let mut fetched = Fetch {
            key: self.session.key(),
            last: wanted.keys().next_back().copied().unwrap_or(0),
            wanted,
            got: HashMap::new(),
            failed: None,
        };
        if !fetched.wanted.is_empty() {
            let read = self.store.live(self.session, &mut fetched).await;
            if let Some(error) = fetched.failed.take() {
                return Err(error);
            }
            if let Err(error) = read
                && fetched.got.len() < fetched.wanted.values().map(BTreeSet::len).sum::<usize>()
            {
                return Err(error.into());
            }
        }
        let mut bodies = Bodies(Vec::new());
        if !keys.is_empty() {
            self.store.chunks(self.session, &keys, &mut bodies).await?;
        }
        let mut plain: HashMap<Hash, Vec<u8>> = HashMap::with_capacity(bodies.0.len());
        for (key, body) in bodies.0 {
            let row = ChunkRow {
                hash: key.hash,
                body,
            };
            let compressed = owners.get(&key.seq).copied().flatten();
            plain.insert(key.hash, chunk_body(&row, compressed).map_err(decoded)?);
        }
        pending
            .iter()
            .map(|pend| match &pend.source {
                Source::Same { seq, entry } => fetched.got.get(&(*seq, *entry)).cloned().ok_or_else(|| {
                    LogQueryError::Decode("a repeated content names no inline content".to_owned())
                }),
                Source::Chunks(hashes) => {
                    let mut bytes = Vec::new();
                    for hash in hashes {
                        let body = plain.get(hash).ok_or_else(|| {
                            LogQueryError::Decode("a chunk row is missing".to_owned())
                        })?;
                        bytes.extend_from_slice(body);
                    }
                    Ok(bytes)
                }
            })
            .collect()
    }
}

fn decoded(error: impl std::fmt::Display) -> LogQueryError {
    LogQueryError::Decode(error.to_string())
}

struct Bodies(Vec<(ChunkKey, Vec<u8>)>);

impl ChunkSink for Bodies {
    fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError> {
        self.0.push((key, body.to_vec()));
        Ok(())
    }
}

struct Fetch {
    key: u64,
    last: u64,
    wanted: BTreeMap<u64, BTreeSet<u64>>,
    got: HashMap<(u64, u64), Vec<u8>>,
    failed: Option<LogQueryError>,
}

impl LiveSink for Fetch {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
        if let Some(entries) = self.wanted.get(&seq) {
            let decoded = match decode(self.key, record) {
                Ok(decoded) => decoded,
                Err(error) => {
                    self.failed = Some(decoded(&error));
                    return Err(StoreError::Backend(error.to_string()));
                }
            };
            for at in entries {
                let content = usize::try_from(*at)
                    .ok()
                    .and_then(|at| decoded.entries.get(at))
                    .and_then(Entry::content);
                if let Some(Content::Inline(bytes)) = content {
                    self.got.insert((seq, *at), bytes.clone());
                }
            }
        }
        if seq >= self.last {
            return Err(StoreError::Backend(STOPPED.to_owned()));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Which {
    Input(InputClass),
    Output,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Source {
    Same { seq: u64, entry: u64 },
    Chunks(Vec<Hash>),
}

struct Pend {
    which: Which,
    source: Source,
}

#[derive(Clone, PartialEq, Eq)]
enum TurnRef {
    Known(Arc<str>),
    Input(usize),
}

fn known(turn: impl Into<Arc<str>>) -> TurnRef {
    TurnRef::Known(turn.into())
}

enum Body {
    Empty,
    Ready { text: String, payload: String },
    Held(usize),
}

enum Field {
    Ready(String),
    Held { id: usize, prior: String },
}

struct TurnAcc {
    id: TurnRef,
    seq: i64,
    status: String,
    outcome: String,
    actor: Field,
    prompt: Field,
    response: String,
    started: i64,
    ended: i64,
}

struct Ev {
    seq: i64,
    ordinal: i32,
    at: i64,
    turn: TurnRef,
    kind: &'static str,
    tool: String,
    call_id: String,
    status: &'static str,
    body: Body,
}

enum Held {
    Event(Ev),
    Turn(TurnAcc),
}

enum Derived {
    Input {
        turn: String,
        actor: String,
        text: String,
        payload: String,
    },
    Output {
        text: String,
        payload: String,
    },
}

struct Pass<'p> {
    key: u64,
    scope: &'p str,
    meta: &'p ScopeMeta,
    excluded: &'static str,
    extract: Option<&'p dyn Extract>,
    scan: Scan,
    sink: &'p mut dyn RowSink,
    stopped: bool,
    failed: Option<LogQueryError>,
    seq: i64,
    ordinal: i32,
    at_ms: i64,
    first_at: i64,
    updated_at: i64,
    scoped: bool,
    model: String,
    turn_count: i64,
    event_count: i64,
    tools: Option<Vec<String>>,
    headers: HashMap<u64, TurnRef>,
    current: TurnRef,
    outputs: HashMap<u64, Vec<Option<String>>>,
    chunks: HashMap<Hash, ChunkKey>,
    owners: HashMap<u64, Option<u64>>,
    inputs: HashMap<(u64, u64), Arc<str>>,
    open: Option<TurnAcc>,
    pending: Vec<Pend>,
    pended: HashMap<(Which, Source), usize>,
    held: Vec<Held>,
}

const fn class_name(class: InputClass) -> &'static str {
    match class {
        InputClass::Prompt => "prompt",
        InputClass::Steer => "steer",
        InputClass::Edit => "edit",
        InputClass::Harness => "harness",
        InputClass::AgentMessage => "agent_message",
    }
}

const fn status_name(status: Status) -> &'static str {
    match status {
        Status::Ok => "ok",
        Status::Error => "error",
        Status::Unknown => "unknown",
        Status::NotRun => "not_run",
    }
}

const fn outcome_name(outcome: Outcome) -> (&'static str, &'static str) {
    match outcome {
        Outcome::Completed => ("finished", "completed"),
        Outcome::Failed => ("finished", "failed"),
        Outcome::Cancelled => ("finished", "cancelled"),
        Outcome::Interrupted => ("interrupted", ""),
    }
}

fn json_or_string(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    if serde_json::from_str::<serde::de::IgnoredAny>(&text).is_ok() {
        text.into_owned()
    } else {
        serde_json::Value::String(text.into_owned()).to_string()
    }
}

fn native_use(bytes: &[u8]) -> Option<(String, String, String)> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let kind = value.get("type")?.as_str()?;
    if !kind.ends_with("tool_use") && !kind.ends_with("_call") {
        return None;
    }
    let id = value
        .get("id")
        .or_else(|| value.get("call_id"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let name = value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(kind)
        .to_owned();
    let input = value
        .get("input")
        .or_else(|| value.get("arguments"))
        .map(ToString::to_string)
        .unwrap_or_default();
    Some((id, name, input))
}

fn used(
    blocks: &[Block],
    at: usize,
    tools: Option<&[String]>,
    extract: Option<&dyn Extract>,
) -> Option<(String, String, String)> {
    match blocks.get(at)? {
        Block::ToolUse { id, tool, input } => {
            let name = usize::try_from(*tool)
                .ok()
                .and_then(|index| tools.and_then(|names| names.get(index)).cloned())
                .or_else(|| {
                    extract
                        .and_then(|extract| extract.intended(blocks, at))
                        .map(|intended| intended.tool)
                })
                .unwrap_or_else(|| format!("#{tool}"));
            Some((id.clone(), name, String::from_utf8_lossy(input).into_owned()))
        }
        Block::Native(bytes) => {
            let parsed = native_use(bytes);
            extract
                .and_then(|extract| extract.native(blocks, at))
                .map(|native| {
                    let input = parsed.as_ref().map_or_else(
                        || String::from_utf8_lossy(bytes).into_owned(),
                        |(_, _, input)| input.clone(),
                    );
                    (native.id, native.tool, input)
                })
                .or(parsed)
        }
        _ => None,
    }
}

impl<'p> Pass<'p> {
    fn new(read: &'p Read<'p>, sink: &'p mut dyn RowSink) -> Self {
        Self {
            key: read.session.key(),
            scope: read.session.id(),
            meta: read.meta,
            excluded: if read.excluded { "true" } else { "false" },
            extract: read.extract,
            scan: read.scan,
            sink,
            stopped: false,
            failed: None,
            seq: 0,
            ordinal: 0,
            at_ms: 0,
            first_at: 0,
            updated_at: 0,
            scoped: false,
            model: String::new(),
            turn_count: 0,
            event_count: 0,
            tools: None,
            headers: HashMap::new(),
            current: known(""),
            outputs: HashMap::new(),
            chunks: HashMap::new(),
            owners: HashMap::new(),
            inputs: HashMap::new(),
            open: None,
            pending: Vec::new(),
            pended: HashMap::new(),
            held: Vec::new(),
        }
    }

    const fn texts(&self) -> bool {
        self.scan.text
    }

    fn emit(&mut self, cells: &[Option<&str>]) {
        if !self.stopped && !self.sink.row(cells) {
            self.stopped = true;
        }
    }

    const fn touch_session(&mut self, at: i64) {
        if at > 0 && (self.first_at == 0 || at < self.first_at) {
            self.first_at = at;
        }
        if at > self.updated_at {
            self.updated_at = at;
        }
    }

    fn hold(&mut self, which: Which, source: Source) -> usize {
        if let Some(id) = self.pended.get(&(which, source.clone())) {
            return *id;
        }
        self.pending.push(Pend {
            which,
            source: source.clone(),
        });
        let id = self.pending.len() - 1;
        self.pended.insert((which, source), id);
        id
    }

    fn turn(&mut self, turn: &TurnRef) -> &mut TurnAcc {
        let seq = self.seq;
        let at = self.at_ms;
        if self.open.as_ref().is_some_and(|open| open.id != *turn) {
            self.close_turn();
        }
        if self.open.is_none() {
            self.turn_count += 1;
            self.touch_session(at);
            self.open = Some(TurnAcc {
                id: turn.clone(),
                seq,
                status: String::new(),
                outcome: String::new(),
                actor: Field::Ready(String::new()),
                prompt: Field::Ready(String::new()),
                response: String::new(),
                started: at,
                ended: 0,
            });
        }
        let open = self.open.as_mut().unwrap_or_else(|| unreachable!());
        if seq > 0 && (open.seq == 0 || seq < open.seq) {
            open.seq = seq;
        }
        if at > 0 && (open.started == 0 || at < open.started) {
            open.started = at;
        }
        open
    }

    fn close_turn(&mut self) {
        let Some(acc) = self.open.take() else {
            return;
        };
        if self.scan.table != LogTable::Turns {
            return;
        }
        let held = matches!(acc.id, TurnRef::Input(_))
            || matches!(acc.actor, Field::Held { .. })
            || matches!(acc.prompt, Field::Held { .. });
        if held {
            self.held.push(Held::Turn(acc));
            return;
        }
        self.turn_row(&acc, &[]);
    }

    fn turn_row(&mut self, acc: &TurnAcc, derived: &[Derived]) {
        let scope = self.scope;
        let tenant = self.meta.tenant.clone();
        let id = match &acc.id {
            TurnRef::Known(id) => &**id,
            TurnRef::Input(at) => match derived.get(*at) {
                Some(Derived::Input { turn, .. }) => turn.as_str(),
                _ => "",
            },
        };
        let field = |field: &'_ Field, actor: bool| -> String {
            match field {
                Field::Ready(text) => text.clone(),
                Field::Held { id, prior } => match derived.get(*id) {
                    Some(Derived::Input {
                        actor: found, text, ..
                    }) => {
                        let found = if actor { found } else { text };
                        if found.is_empty() {
                            prior.clone()
                        } else {
                            found.clone()
                        }
                    }
                    _ => prior.clone(),
                },
            }
        };
        let actor = field(&acc.actor, true);
        let texts = self.texts();
        let prompt = texts.then(|| field(&acc.prompt, false));
        let (seq, started, ended) = (acc.seq.to_string(), acc.started.to_string(), acc.ended.to_string());
        let cells = [
            Some(scope),
            Some(id),
            Some(tenant.as_str()),
            Some(seq.as_str()),
            Some(acc.status.as_str()),
            Some(acc.outcome.as_str()),
            Some(actor.as_str()),
            prompt.as_deref(),
            texts.then_some(acc.response.as_str()),
            Some(started.as_str()),
            Some(ended.as_str()),
        ];
        self.emit(&cells);
    }

    fn event(&mut self, turn: TurnRef, kind: &'static str, tool: String, call_id: String, status: &'static str, body: Body) {
        let at = self.at_ms;
        self.event_count += 1;
        self.touch_session(at);
        let ordinal = self.ordinal;
        self.ordinal = self.ordinal.saturating_add(1);
        if self.scan.table != LogTable::Events {
            return;
        }
        let ev = Ev {
            seq: self.seq,
            ordinal,
            at,
            turn,
            kind,
            tool,
            call_id,
            status,
            body,
        };
        if matches!(ev.turn, TurnRef::Input(_)) || matches!(ev.body, Body::Held(_)) {
            self.held.push(Held::Event(ev));
            return;
        }
        self.event_row(&ev, &[]);
    }

    fn event_row(&mut self, ev: &Ev, derived: &[Derived]) {
        let scope = self.scope;
        let tenant = self.meta.tenant.clone();
        let turn = match &ev.turn {
            TurnRef::Known(id) => &**id,
            TurnRef::Input(at) => match derived.get(*at) {
                Some(Derived::Input { turn, .. }) => turn.as_str(),
                _ => "",
            },
        };
        let (text, payload) = match &ev.body {
            Body::Empty => ("", ""),
            Body::Ready { text, payload } => (text.as_str(), payload.as_str()),
            Body::Held(at) => match derived.get(*at) {
                Some(Derived::Input { text, payload, .. } | Derived::Output { text, payload }) => {
                    (text.as_str(), payload.as_str())
                }
                None => ("", ""),
            },
        };
        let (seq, ordinal, at) = (ev.seq.to_string(), ev.ordinal.to_string(), ev.at.to_string());
        let cells = [
            Some(scope),
            Some(seq.as_str()),
            Some(ordinal.as_str()),
            Some(tenant.as_str()),
            Some(turn),
            Some(ev.kind),
            Some(ev.tool.as_str()),
            Some(ev.call_id.as_str()),
            Some(ev.status),
            Some(text),
            Some(payload),
            Some(at.as_str()),
        ];
        self.emit(&cells);
    }

    fn scope_row(&mut self) {
        if self.scoped || self.scan.table != LogTable::Scopes {
            return;
        }
        self.scoped = true;
        let updated = self.updated_at.to_string();
        let (scope, meta, excluded) = (self.scope, self.meta, self.excluded);
        let cells = [
            Some(scope),
            Some(meta.tenant.as_str()),
            Some(meta.kind.as_str()),
            Some(excluded),
            Some(updated.as_str()),
        ];
        self.emit(&cells);
    }

    fn closing(&mut self) {
        self.scope_row();
        if self.scan.table != LogTable::Sessions {
            return;
        }
        let (turns, events) = (self.turn_count.to_string(), self.event_count.to_string());
        let (first, updated) = (self.first_at.to_string(), self.updated_at.to_string());
        let model = std::mem::take(&mut self.model);
        let (scope, meta, excluded) = (self.scope, self.meta, self.excluded);
        let cells = [
            Some(scope),
            Some(meta.tenant.as_str()),
            Some(meta.kind.as_str()),
            Some(excluded),
            None,
            Some(""),
            Some(""),
            Some(model.as_str()),
            Some(turns.as_str()),
            Some(events.as_str()),
            Some(first.as_str()),
            Some(updated.as_str()),
        ];
        self.emit(&cells);
    }

    fn flush(&mut self, resolved: &[Vec<u8>]) -> Result<(), LogQueryError> {
        let texts = self.texts();
        let mut derived = Vec::with_capacity(resolved.len());
        for (pend, bytes) in self.pending.iter().zip(resolved) {
            derived.push(match pend.which {
                Which::Input(class) => {
                    let (input, _) =
                        nanocode_gates::unframed(class, bytes).map_err(LogQueryError::Decode)?;
                    Derived::Input {
                        turn: input.turn,
                        actor: field_of(input.metadata.get(), "actor"),
                        text: if texts { text_of(input.value.get()) } else { String::new() },
                        payload: if texts {
                            bounded(input.value.get(), MAX_PAYLOAD_BYTES)
                        } else {
                            String::new()
                        },
                    }
                }
                Which::Output => {
                    let output = json_or_string(bytes);
                    Derived::Output {
                        text: text_of(&output),
                        payload: bounded(&output, MAX_PAYLOAD_BYTES),
                    }
                }
            });
        }
        let held = std::mem::take(&mut self.held);
        if sim::mutated(sim::Mutation::DeferredDropped) {
            return Ok(());
        }
        for row in &held {
            if self.stopped {
                break;
            }
            match row {
                Held::Event(ev) => self.event_row(ev, &derived),
                Held::Turn(acc) => self.turn_row(acc, &derived),
            }
        }
        Ok(())
    }

    fn content(&mut self, which: Which, content: &Content, needed: bool) -> Result<Option<Vec<u8>>, usize> {
        match content {
            Content::Inline(bytes) => Ok(Some(bytes.clone())),
            Content::Workspace { path, .. } => Ok(Some(path.clone().into_bytes())),
            Content::Same { seq, entry } if needed => Err(self.hold(
                which,
                Source::Same {
                    seq: *seq,
                    entry: *entry,
                },
            )),
            Content::Chunks { chunks, .. } if needed => Err(self.hold(
                which,
                Source::Chunks(chunks.iter().map(|chunk| chunk.hash).collect()),
            )),
            Content::Same { .. } | Content::Chunks { .. } => Ok(None),
        }
    }

    fn input(&mut self, header: u64, at: u64, class: InputClass, content: &Content) -> Result<(), String> {
        let texts = self.texts();
        let turns = self.scan.table == LogTable::Turns;
        let same = match content {
            Content::Same { seq, entry } => self.inputs.get(&(*seq, *entry)).cloned(),
            _ => None,
        };
        let needed = same.is_none() || texts || turns;
        let resolved = self.content(Which::Input(class), content, needed);
        let (turn, actor, text, payload, held) = match resolved {
            Ok(Some(bytes)) if !texts && !turns => {
                let turn: Arc<str> = nanocode_gates::framed_turn(&bytes)?.into();
                if bytes.len() >= INLINE_MAX && matches!(content, Content::Inline(_)) {
                    self.inputs.insert((self.seq_u64(), at), Arc::clone(&turn));
                }
                (TurnRef::Known(turn), String::new(), String::new(), String::new(), None)
            }
            Ok(Some(bytes)) => {
                let (input, _) = nanocode_gates::unframed(class, &bytes)?;
                let turn: Arc<str> = input.turn.into();
                if bytes.len() >= INLINE_MAX && matches!(content, Content::Inline(_)) {
                    self.inputs.insert((self.seq_u64(), at), Arc::clone(&turn));
                }
                let text = if texts || turns { text_of(input.value.get()) } else { String::new() };
                let payload = if texts { bounded(input.value.get(), MAX_PAYLOAD_BYTES) } else { String::new() };
                (
                    TurnRef::Known(turn),
                    field_of(input.metadata.get(), "actor"),
                    text,
                    payload,
                    None,
                )
            }
            Ok(None) => (
                same.map_or_else(|| known(""), TurnRef::Known),
                String::new(),
                String::new(),
                String::new(),
                None,
            ),
            Err(id) => (
                same.map_or(TurnRef::Input(id), TurnRef::Known),
                String::new(),
                String::new(),
                String::new(),
                Some(id),
            ),
        };
        self.current = turn.clone();
        self.headers.insert(header, turn.clone());
        let prompt = class == InputClass::Prompt;
        let acc = self.turn(&turn);
        match held {
            Some(id) => {
                if prompt {
                    let prior = match &acc.actor {
                        Field::Ready(text) | Field::Held { prior: text, .. } => text.clone(),
                    };
                    acc.actor = Field::Held { id, prior };
                    let prior = match &acc.prompt {
                        Field::Ready(text) | Field::Held { prior: text, .. } => text.clone(),
                    };
                    acc.prompt = Field::Held { id, prior };
                }
            }
            None => {
                if prompt && !text.is_empty() {
                    acc.prompt = Field::Ready(text.clone());
                }
                if prompt && !actor.is_empty() {
                    acc.actor = Field::Ready(actor);
                }
            }
        }
        if acc.status.is_empty() {
            "admitted".clone_into(&mut acc.status);
        }
        let body = match held {
            Some(id) if texts => Body::Held(id),
            _ if texts => Body::Ready { text, payload },
            _ => Body::Empty,
        };
        self.event(turn, "fact_input", String::new(), String::new(), class_name(class), body);
        Ok(())
    }

    const fn seq_u64(&self) -> u64 {
        self.seq as u64
    }

    fn apply(&mut self, header_turn: u64, index: u64, entry: &Entry) -> Result<(), String> {
        let turn_id = match self.headers.get(&header_turn) {
            Some(turn) => turn.clone(),
            None if self.current == known("") => {
                known(format!("#{header_turn}"))
            }
            None => self.current.clone(),
        };
        let texts = self.texts();
        let named = |turn: &TurnRef| !matches!(turn, TurnRef::Known(id) if id.is_empty());
        match entry {
            Entry::Input { class, content, .. } => self.input(header_turn, index, *class, content)?,
            Entry::Output { call, blocks } => {
                let mut text = String::new();
                for block in blocks {
                    if let Block::Text(part) = block
                        && !part.is_empty()
                    {
                        if !text.is_empty() {
                            text.push(' ');
                        }
                        append_bounded(&mut text, part, MAX_TEXT_BYTES);
                    }
                }
                if named(&turn_id) {
                    let acc = self.turn(&turn_id);
                    if texts && !text.is_empty() {
                        append_bounded(&mut acc.response, &text, MAX_TEXT_BYTES);
                    }
                }
                let body = if texts {
                    Body::Ready {
                        text,
                        payload: String::new(),
                    }
                } else {
                    Body::Empty
                };
                self.event(turn_id.clone(), "fact_model", String::new(), String::new(), "", body);
                let tools = self.tools.clone();
                let tools = tools.as_deref().or_else(|| self.extract.and_then(|extract| extract.tools()));
                let mut ids = Vec::with_capacity(blocks.len());
                for at in 0..blocks.len() {
                    let found = used(blocks, at, tools, self.extract);
                    ids.push(found.as_ref().map(|(id, _, _)| id.clone()));
                    if let Some((call_id, tool, input)) = found {
                        let body = if texts {
                            Body::Ready {
                                text: text_of(&input),
                                payload: bounded(&input, MAX_PAYLOAD_BYTES),
                            }
                        } else {
                            Body::Empty
                        };
                        self.event(turn_id.clone(), "tool_call", tool, call_id, "", body);
                    }
                }
                self.outputs.insert(*call, ids);
            }
            Entry::Result {
                call,
                block,
                status,
                content,
            } => {
                let call_id = self
                    .outputs
                    .get(call)
                    .and_then(|ids| ids.get(usize::try_from(*block).ok()?).cloned().flatten())
                    .unwrap_or_default();
                let body = match self.content(Which::Output, content, texts) {
                    Ok(Some(bytes)) if texts => {
                        let output = json_or_string(&bytes);
                        Body::Ready {
                            text: text_of(&output),
                            payload: bounded(&output, MAX_PAYLOAD_BYTES),
                        }
                    }
                    Ok(_) => Body::Empty,
                    Err(id) => Body::Held(id),
                };
                self.event(turn_id, "tool_result", String::new(), call_id, status_name(*status), body);
            }
            Entry::Summary(content) => {
                let body = match self.content(Which::Output, content, texts) {
                    Ok(Some(bytes)) if texts => {
                        let summary = json_or_string(&bytes);
                        Body::Ready {
                            text: text_of(&summary),
                            payload: bounded(&summary, MAX_PAYLOAD_BYTES),
                        }
                    }
                    Ok(_) => Body::Empty,
                    Err(id) => Body::Held(id),
                };
                self.event(turn_id, "summary", String::new(), String::new(), "", body);
            }
            Entry::Close(outcome) => {
                let (label, result) = outcome_name(*outcome);
                if named(&turn_id) {
                    let at = self.at_ms;
                    let acc = self.turn(&turn_id);
                    label.clone_into(&mut acc.status);
                    if !result.is_empty() {
                        result.clone_into(&mut acc.outcome);
                        if at > 0 {
                            acc.ended = at;
                        }
                    }
                }
                self.event(turn_id, "status", String::new(), String::new(), label, Body::Empty);
                self.outputs.clear();
                self.current = known("");
            }
            Entry::Value {
                what: ValueKind::Route,
                bytes,
            } => {
                let at = self.at_ms;
                self.touch_session(at);
                self.model = String::from_utf8_lossy(bytes).into_owned();
            }
            Entry::Tools(names) => self.tools = Some(names.clone()),
            Entry::Value { .. } | Entry::Template(_) | Entry::Seen(_) => {}
        }
        Ok(())
    }

    fn gated(&mut self, seq: u64, record: &[u8]) -> Result<(), String> {
        let decoded = decode(self.key, record).map_err(|error| error.to_string())?;
        let mut time: Option<i64> = None;
        for entry in &decoded.entries {
            if let Entry::Value {
                what: ValueKind::Time,
                bytes,
            } = entry
                && let Ok(raw) = <[u8; 8]>::try_from(bytes.as_slice())
            {
                let at = i64::try_from(u64::from_le_bytes(raw)).unwrap_or(i64::MAX);
                time = Some(time.map_or(at, |known| known.max(at)));
            }
        }
        if let Some(at) = time {
            self.at_ms = at;
            if self.first_at == 0 {
                self.touch_session(at);
            }
        }
        self.seq = i64::try_from(seq).unwrap_or(i64::MAX);
        self.ordinal = 0;
        let mut ord = 0_u32;
        for entry in &decoded.entries {
            if let Some(Content::Chunks { chunks, .. }) = entry.content() {
                for chunk in chunks {
                    if let std::collections::hash_map::Entry::Vacant(slot) = self.chunks.entry(chunk.hash) {
                        slot.insert(ChunkKey {
                            seq,
                            ord,
                            hash: chunk.hash,
                        });
                        ord += 1;
                        self.owners.insert(seq, decoded.compressed);
                    }
                }
            }
        }
        for (index, entry) in decoded.entries.iter().enumerate() {
            self.apply(decoded.header.turn, index as u64, entry)?;
            if self.stopped {
                break;
            }
        }
        Ok(())
    }
}

impl LiveSink for Pass<'_> {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
        if self.stopped {
            return Err(StoreError::Backend(STOPPED.to_owned()));
        }
        if let Err(error) = self.gated(seq, record) {
            self.failed = Some(LogQueryError::Decode(error.clone()));
            return Err(StoreError::Backend(error));
        }
        if self.stopped {
            return Err(StoreError::Backend(STOPPED.to_owned()));
        }
        Ok(())
    }
}
