use nanocode_durability_core::{InputKind, SqlDialect, StoreError, StoreFuture};
use nanocode_gatelog::{
    Block, ChunkKey, ChunkRow, ChunkSink, Content, Entry, GateStore, Hash, LiveContext, Outcome,
    Resume, Session, Status, Tip, ValueKind, chunk_body,
};
use nanocode_gates::{Extract, GateFacts};
use nanocode_log_query::{
    DefaultClassifier, EventRow, LogQueryError, MAX_PAYLOAD_BYTES, MAX_TEXT_BYTES, MemoryLogIndex,
    ProjectedBatch, QueryBounds, QueryResult, ReadOnlySql, ScopeClassifier, SessionSetup,
    append_bounded, bounded, field_of, sim, text_of,
};
use nanocode_sync::Atom;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

pub type SharedGateStore = Arc<dyn GateStore + Send + Sync>;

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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GateRefresh {
    pub sessions: u64,
    pub folded: u64,
    pub gates: u64,
    pub read_bytes: u64,
    pub events: u64,
}

impl GateRefresh {
    const fn add(&mut self, read: SessionRead) {
        self.folded += 1;
        self.gates += read.gates;
        self.read_bytes += read.read_bytes;
    }
}

#[derive(Clone)]
pub struct GateLogIndex<C = DefaultClassifier> {
    store: SharedGateStore,
    sessions: Arc<dyn GateSessions>,
    classifier: Arc<C>,
    extracts: Option<Arc<dyn GateExtracts>>,
    index: MemoryLogIndex,
    folded: Arc<Atom<BTreeMap<String, Tip>>>,
}

impl GateLogIndex<DefaultClassifier> {
    #[must_use]
    pub fn new(store: SharedGateStore, sessions: Arc<dyn GateSessions>) -> Self {
        Self {
            store,
            sessions,
            classifier: Arc::new(DefaultClassifier),
            extracts: None,
            index: MemoryLogIndex::new(),
            folded: Arc::new(Atom::default()),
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
            index: MemoryLogIndex::new(),
            folded: Arc::new(Atom::default()),
        }
    }

    #[must_use]
    pub fn with_extracts(mut self, extracts: Arc<dyn GateExtracts>) -> Self {
        self.extracts = Some(extracts);
        self
    }

    #[must_use]
    pub const fn index(&self) -> &MemoryLogIndex {
        &self.index
    }

    pub async fn refresh(&self) -> Result<GateRefresh, LogQueryError> {
        let ids = self.sessions.sessions().await?;
        let mut stats = GateRefresh {
            sessions: ids.len() as u64,
            ..GateRefresh::default()
        };
        let known = self.folded.get();
        let listed: BTreeSet<&str> = ids.iter().map(String::as_str).collect();
        let mut changed: BTreeSet<String> = known
            .keys()
            .filter(|id| !listed.contains(id.as_str()))
            .cloned()
            .collect();
        let mut tips: BTreeMap<String, Tip> = BTreeMap::new();
        let mut batch = ProjectedBatch::default();
        for id in &ids {
            let session = Session::new(id.as_str());
            let tip = self.store.tip(&session).await?;
            let stale = match (tip, known.get(id)) {
                (Some(now), Some(then)) => {
                    (now.head != then.head || now.check != then.check)
                        && !sim::mutated(sim::Mutation::StaleFold)
                }
                (None, None) => false,
                _ => true,
            };
            if !stale {
                continue;
            }
            changed.insert(id.clone());
            if let Some(tip) = tip {
                let extract = self
                    .extracts
                    .as_ref()
                    .and_then(|extracts| extracts.extract(id));
                let read = fold_gate_session(
                    self.store.as_ref(),
                    id,
                    self.classifier.as_ref(),
                    extract.as_deref(),
                    &mut batch,
                )
                .await?;
                stats.add(read);
                tips.insert(id.clone(), tip);
            }
        }
        if changed.is_empty() {
            return Ok(stats);
        }
        stats.events = batch.events.len() as u64;
        self.index.replace(&changed, &batch);
        self.folded.update(|folded| {
            for id in &changed {
                match tips.get(id) {
                    Some(tip) => {
                        folded.insert(id.clone(), *tip);
                    }
                    None => {
                        folded.remove(id);
                    }
                }
            }
        });
        Ok(stats)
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
        Box::pin(async move {
            self.refresh().await?;
            self.index.query(setup, bounds, sql, params).await
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionRead {
    pub gates: u64,
    pub read_bytes: u64,
}

pub async fn fold_gate_session(
    store: &dyn GateStore,
    id: &str,
    classifier: &dyn ScopeClassifier,
    extract: Option<&dyn Extract>,
    batch: &mut ProjectedBatch,
) -> Result<SessionRead, LogQueryError> {
    let session = Session::new(id);
    let mut resume = Resume::new(session.key());
    let head = match store.live(&session, &mut resume).await {
        Ok(head) => head,
        Err(StoreError::NotCommitted(_)) => return Ok(SessionRead::default()),
        Err(error) => return Err(error.into()),
    };
    let read_bytes = resume.read();
    let prefetched = resume.take_chunks();
    let live = resume.finish(head).map_err(decode)?;
    let plain = chunk_bodies(store, &session, &live, prefetched).await?;
    fold_live(id, &live, &plain, classifier, extract, batch)?;
    Ok(SessionRead {
        gates: live.gates().len() as u64,
        read_bytes,
    })
}

struct Bodies(Vec<(ChunkKey, Vec<u8>)>);

impl ChunkSink for Bodies {
    fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError> {
        self.0.push((key, body.to_vec()));
        Ok(())
    }
}

async fn chunk_bodies(
    store: &dyn GateStore,
    session: &Session,
    live: &LiveContext,
    prefetched: Vec<(ChunkKey, Vec<u8>)>,
) -> Result<HashMap<Hash, Vec<u8>>, LogQueryError> {
    let mut keys = Vec::new();
    for entry in live.entries() {
        let Some(Content::Chunks { chunks, .. }) =
            entry.entry.content().map(|content| live.resolve(content))
        else {
            continue;
        };
        for chunk in chunks {
            let key = live.chunk(&chunk.hash).ok_or_else(|| {
                LogQueryError::Decode("a chunk is outside the live context".to_owned())
            })?;
            if !keys.contains(&key) && !prefetched.iter().any(|(known, _)| *known == key) {
                keys.push(key);
            }
        }
    }
    let mut bodies = Bodies(prefetched);
    if !keys.is_empty() {
        store.chunks(session, &keys, &mut bodies).await?;
    }
    let mut plain = HashMap::with_capacity(bodies.0.len());
    for (key, body) in bodies.0 {
        let row = ChunkRow {
            hash: key.hash,
            body,
        };
        let body = chunk_body(&row, live.compressed(key.seq)).map_err(decode)?;
        plain.insert(key.hash, body);
    }
    Ok(plain)
}

fn decode(error: impl std::fmt::Display) -> LogQueryError {
    LogQueryError::Decode(error.to_string())
}

fn content_bytes(
    live: &LiveContext,
    plain: &HashMap<Hash, Vec<u8>>,
    content: &Content,
) -> Result<Vec<u8>, LogQueryError> {
    match live.resolve(content) {
        Content::Inline(bytes) => Ok(bytes.clone()),
        Content::Chunks { chunks, .. } => {
            let mut bytes = Vec::new();
            for chunk in chunks {
                let body = plain
                    .get(&chunk.hash)
                    .ok_or_else(|| LogQueryError::Decode("a chunk row is missing".to_owned()))?;
                bytes.extend_from_slice(body);
            }
            Ok(bytes)
        }
        Content::Workspace { path, .. } => Ok(path.clone().into_bytes()),
        Content::Same { .. } => Err(LogQueryError::Decode(
            "a repeated content names no inline content".to_owned(),
        )),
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

fn gate_times(live: &LiveContext) -> BTreeMap<u64, i64> {
    let mut times = BTreeMap::new();
    for entry in live.entries() {
        if let Entry::Value {
            what: ValueKind::Time,
            bytes,
        } = &entry.entry
            && let Ok(raw) = <[u8; 8]>::try_from(bytes.as_slice())
        {
            let at = i64::try_from(u64::from_le_bytes(raw)).unwrap_or(i64::MAX);
            let slot = times.entry(entry.at.seq).or_insert(at);
            *slot = (*slot).max(at);
        }
    }
    times
}

struct Folding<'a> {
    scope: &'a str,
    batch: &'a mut ProjectedBatch,
    seq: i64,
    ordinal: i32,
    at_ms: i64,
}

impl Folding<'_> {
    fn event(&mut self, event: EventRow) {
        self.batch.push_event(EventRow {
            scope: self.scope.to_owned(),
            seq: self.seq,
            ordinal: self.ordinal,
            at_ms: self.at_ms,
            ..event
        });
        self.ordinal = self.ordinal.saturating_add(1);
    }
}

struct Named<'a> {
    tools: Option<&'a [String]>,
    extract: Option<&'a dyn Extract>,
}

impl Named<'_> {
    fn used(&self, blocks: &[Block], at: usize) -> Option<(String, String, String)> {
        match blocks.get(at)? {
            Block::ToolUse { id, tool, input } => {
                let tool = usize::try_from(*tool)
                    .ok()
                    .and_then(|index| self.tools.and_then(|names| names.get(index)).cloned())
                    .or_else(|| {
                        self.extract
                            .and_then(|extract| extract.intended(blocks, at))
                            .map(|intended| intended.tool)
                    })
                    .unwrap_or_else(|| format!("#{tool}"));
                Some((
                    id.clone(),
                    tool,
                    String::from_utf8_lossy(input).into_owned(),
                ))
            }
            Block::Native(bytes) => self
                .extract
                .and_then(|extract| extract.native(blocks, at))
                .map(|native| {
                    (
                        native.id,
                        native.tool,
                        String::from_utf8_lossy(bytes).into_owned(),
                    )
                })
                .or_else(|| native_use(bytes)),
            _ => None,
        }
    }
}

pub fn fold_live(
    scope: &str,
    live: &LiveContext,
    plain: &HashMap<Hash, Vec<u8>>,
    classifier: &dyn ScopeClassifier,
    extract: Option<&dyn Extract>,
    batch: &mut ProjectedBatch,
) -> Result<(), LogQueryError> {
    let times = gate_times(live);
    let first_at = times.values().next().copied().unwrap_or(0);
    batch.record_scope(scope, classifier.classify(scope), first_at);
    batch.touch_session(scope, first_at);
    let mut tools: Option<&[String]> = None;
    let mut turns: HashMap<u64, String> = HashMap::new();
    let mut current = String::new();
    let mut outputs: HashMap<u64, &[Block]> = HashMap::new();
    let mut at_ms = first_at;
    let mut gate = 0_u64;
    let mut ordinal = 0_i32;
    for entry in live.entries() {
        if entry.at.seq != gate {
            gate = entry.at.seq;
            ordinal = 0;
            if let Some(at) = times.get(&gate) {
                at_ms = *at;
            }
        }
        let turn_id = turns
            .get(&entry.turn)
            .cloned()
            .unwrap_or_else(|| current.clone());
        let mut fold = Folding {
            scope,
            batch: &mut *batch,
            seq: i64::try_from(gate).unwrap_or(i64::MAX),
            ordinal,
            at_ms,
        };
        match &entry.entry {
            Entry::Input { class, content, .. } => {
                let raw = content_bytes(live, plain, content)?;
                let (input, _) =
                    nanocode_gates::unframed(*class, &raw).map_err(LogQueryError::Decode)?;
                current.clone_from(&input.turn);
                turns.insert(entry.turn, input.turn.clone());
                let text = text_of(input.value.get());
                let actor = field_of(input.metadata.get(), "actor");
                let turn = fold.batch.touch_turn(scope, &input.turn, fold.seq, at_ms);
                if input.kind == InputKind::Prompt && !text.is_empty() {
                    turn.prompt.clone_from(&text);
                }
                if !actor.is_empty() {
                    turn.actor = actor;
                }
                if turn.status.is_empty() {
                    "admitted".clone_into(&mut turn.status);
                }
                fold.event(EventRow {
                    turn_id: input.turn.clone(),
                    kind: "fact_input".to_owned(),
                    text,
                    payload: bounded(input.value.get(), MAX_PAYLOAD_BYTES),
                    ..EventRow::default()
                });
            }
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
                if !turn_id.is_empty() {
                    let turn = fold.batch.touch_turn(scope, &turn_id, fold.seq, at_ms);
                    if !text.is_empty() {
                        append_bounded(&mut turn.response, &text, MAX_TEXT_BYTES);
                    }
                }
                fold.event(EventRow {
                    turn_id: turn_id.clone(),
                    kind: "fact_model".to_owned(),
                    text,
                    ..EventRow::default()
                });
                let named = Named {
                    tools: tools
                        .or_else(|| live.tools())
                        .or_else(|| extract.and_then(|extract| extract.tools())),
                    extract,
                };
                for at in 0..blocks.len() {
                    if let Some((call_id, tool, input)) = named.used(blocks, at) {
                        fold.event(EventRow {
                            turn_id: turn_id.clone(),
                            kind: "tool_call".to_owned(),
                            tool,
                            call_id,
                            text: text_of(&input),
                            payload: bounded(&input, MAX_PAYLOAD_BYTES),
                            ..EventRow::default()
                        });
                    }
                }
                outputs.insert(*call, blocks.as_slice());
            }
            Entry::Result {
                call,
                block,
                status,
                content,
            } => {
                let call_id = outputs
                    .get(call)
                    .and_then(|blocks| {
                        Named {
                            tools: None,
                            extract,
                        }
                        .used(blocks, usize::try_from(*block).ok()?)
                    })
                    .map(|(id, _, _)| id)
                    .unwrap_or_default();
                let output = json_or_string(&content_bytes(live, plain, content)?);
                fold.event(EventRow {
                    turn_id,
                    kind: "tool_result".to_owned(),
                    call_id,
                    status: status_name(*status).to_owned(),
                    text: text_of(&output),
                    payload: bounded(&output, MAX_PAYLOAD_BYTES),
                    ..EventRow::default()
                });
            }
            Entry::Summary(content) => {
                let summary = json_or_string(&content_bytes(live, plain, content)?);
                fold.event(EventRow {
                    turn_id,
                    kind: "summary".to_owned(),
                    text: text_of(&summary),
                    payload: bounded(&summary, MAX_PAYLOAD_BYTES),
                    ..EventRow::default()
                });
            }
            Entry::Close(outcome) => {
                let (label, result) = outcome_name(*outcome);
                if !turn_id.is_empty() {
                    let turn = fold.batch.touch_turn(scope, &turn_id, fold.seq, at_ms);
                    label.clone_into(&mut turn.status);
                    if !result.is_empty() {
                        result.clone_into(&mut turn.outcome);
                        if at_ms > 0 {
                            turn.ended_at_ms = at_ms;
                        }
                    }
                }
                fold.event(EventRow {
                    turn_id,
                    kind: "status".to_owned(),
                    status: label.to_owned(),
                    ..EventRow::default()
                });
                outputs.clear();
                current.clear();
            }
            Entry::Value {
                what: ValueKind::Route,
                bytes,
            } => {
                fold.batch.touch_session(scope, at_ms).model =
                    String::from_utf8_lossy(bytes).into_owned();
            }
            Entry::Tools(names) => tools = Some(names.as_slice()),
            Entry::Value { .. } | Entry::Template(_) | Entry::Seen(_) => {}
        }
        ordinal = fold.ordinal;
    }
    Ok(())
}
