use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use nanocode_durability_core::{
    BlockRef, Decision, EffectResult, Fact, InputKind, Intent, IntentTarget, Marker, ModelOut,
    Outcome as FactOutcome, OwnedFact, StoreError, TurnStatus,
};
use nanocode_gatelog::{
    Block, ChunkKey, ChunkRow, ChunkSink, ClientId, Content, Entry, GateStore, Hash, InputClass,
    Key, Kind, LiveContext, Outcome, Session, Status, Turn, ValueKind, chunk_body,
};
use nanocode_sync::AtomMap;
use nanocode_tool_host::effects::Recovered;
use nanocode_workspace_fs::Digest as WorkspaceDigest;
use serde_json::value::RawValue;

use crate::compact::client;
use crate::effects::Tools;
use crate::extract::{Decided, Extract, Summarized, used};
use crate::facts::FactState;
use crate::input::unframed;
use crate::writer::{GateSession, GatesError};

const MILLIS_BYTES: usize = std::mem::size_of::<u64>();

const INTERRUPTED: &str = "the turn was interrupted";

pub const UNKNOWN_OUTCOME: &str = "Tool execution interrupted by a host crash; outcome unknown. Do not assume it did not run or automatically repeat it.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unresolved {
    pub seq: u64,
    pub call: u64,
    pub block: u64,
    pub key: Key,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Recovery {
    Recovered { status: Status, bytes: Vec<u8> },
    NotDispatched,
    Unknown,
}

impl GateSession {
    pub fn unresolved(&self) -> Result<Vec<Unresolved>, GatesError> {
        let writer = self.writer()?;
        let Turn::Reconciling { seq, unresolved } = writer.turn() else {
            return Ok(Vec::new());
        };
        Ok(unresolved
            .iter()
            .filter_map(|(call, block)| {
                writer.recovery_key(*call, *block).map(|key| Unresolved {
                    seq: *seq,
                    call: *call,
                    block: *block,
                    key,
                })
            })
            .collect())
    }

    pub fn recovered(&mut self, open: Unresolved, recovery: Recovery) -> Result<bool, GatesError> {
        let (status, bytes) = match recovery {
            Recovery::Recovered { status, bytes } => (status, bytes),
            Recovery::NotDispatched => return Ok(true),
            Recovery::Unknown => (Status::Unknown, UNKNOWN_OUTCOME.as_bytes().to_vec()),
        };
        self.result(open.call, open.block, status, &bytes)?;
        Ok(false)
    }
}

struct Bodies {
    rows: Vec<(ChunkKey, Vec<u8>)>,
}

impl ChunkSink for Bodies {
    fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError> {
        self.rows.push((key, body.to_vec()));
        Ok(())
    }
}

fn gated(live: &LiveContext) -> HashSet<(u64, u64)> {
    let mut gated = HashSet::new();
    let mut entries = live.iter().peekable();
    let mut last: Option<(u64, u64, u64)> = None;
    for gate in live.gates() {
        while let Some(entry) = entries.next_if(|entry| entry.at.seq <= gate.seq) {
            if matches!(entry.entry, Entry::Output { .. }) {
                last = Some((entry.at.seq, entry.at.entry, entry.turn));
            }
        }
        if gate.kind == Kind::Effect
            && let Some((seq, entry, turn)) = last
            && turn == gate.turn
        {
            gated.insert((seq, entry));
        }
    }
    gated
}

fn closed(turn: String, outcome: Outcome, last: u64) -> OwnedFact<Box<RawValue>> {
    let finished = |outcome| TurnStatus::Finished {
        last,
        outcome,
        result: RawValue::NULL.to_owned(),
        cost_usd: None,
    };
    let status = match outcome {
        Outcome::Completed => finished(FactOutcome::Completed),
        Outcome::Failed => finished(FactOutcome::Failed),
        Outcome::Cancelled => finished(FactOutcome::Cancelled),
        Outcome::Interrupted => TurnStatus::Interrupted {
            note: INTERRUPTED.to_owned(),
        },
    };
    Fact::Marker(Marker::Status { turn, status })
}

fn summarize(facts: &mut Vec<OwnedFact<Box<RawValue>>>, turn: &str, summary: Summarized) {
    facts.push(Fact::Decision(Decision::Backend(summary.decision)));
    facts.push(Fact::ModelOut(ModelOut {
        turn: turn.to_owned(),
        response: summary.response,
        content: None,
        duration_ns: None,
        attempt: None,
        time_to_first_event_ns: None,
        time_to_first_output_ns: None,
        replayed: false,
    }));
}

fn json(bytes: &[u8]) -> Result<Box<RawValue>, GatesError> {
    let text = std::str::from_utf8(bytes).map_err(|error| GatesError::Facts(error.to_string()))?;
    RawValue::from_string(text.to_owned()).map_err(|error| GatesError::Facts(error.to_string()))
}

impl GateSession {
    pub(crate) async fn plain_chunks(&self, hashes: &[Hash]) -> Result<Vec<ChunkRow>, GatesError> {
        let writer = self.writer()?;
        let live = writer.live();
        let pending = writer.pending_chunks();
        let mut out = Vec::with_capacity(hashes.len());
        let mut keys = Vec::new();
        for hash in hashes {
            if let Some(row) = pending.iter().find(|row| row.hash == *hash) {
                out.push(row.clone());
            } else if let Some(key) = live.chunk(hash) {
                keys.push(key);
            } else {
                return Err(GatesError::Facts(
                    "a chunk is outside the live context".to_owned(),
                ));
            }
        }
        if !keys.is_empty() {
            let mut bodies = Bodies { rows: Vec::new() };
            self.chunks(&keys, &mut bodies).await?;
            let live = self.live()?;
            for (key, body) in bodies.rows {
                let row = ChunkRow {
                    hash: key.hash,
                    body,
                };
                let body = chunk_body(&row, live.compressed(key.seq))
                    .map_err(|error| GatesError::Facts(error.to_string()))?;
                out.push(ChunkRow {
                    hash: key.hash,
                    body,
                });
            }
        }
        Ok(out)
    }

    fn inline_bytes<'a>(&'a self, content: &'a Content) -> Result<Option<&'a [u8]>, GatesError> {
        let live = self.live()?;
        match live.resolve(content) {
            std::borrow::Cow::Borrowed(Content::Inline(bytes)) => Ok(Some(bytes.as_slice())),
            _ => Ok(None),
        }
    }

    pub async fn bytes(&self, content: &Content) -> Result<Vec<u8>, GatesError> {
        let live = self.live()?;
        match &*live.resolve(content) {
            Content::Inline(bytes) => Ok(bytes.clone()),
            Content::Chunks { chunks, .. } => {
                let hashes: Vec<Hash> = chunks.iter().map(|chunk| chunk.hash).collect();
                let rows = self.plain_chunks(&hashes).await?;
                let mut bytes = Vec::new();
                for chunk in chunks {
                    let row = rows
                        .iter()
                        .find(|row| row.hash == chunk.hash)
                        .ok_or_else(|| GatesError::Facts("a chunk row is missing".to_owned()))?;
                    bytes.extend_from_slice(&row.body);
                }
                Ok(bytes)
            }
            Content::Same { .. } => Err(GatesError::Facts(
                "a repeated content names no inline content".to_owned(),
            )),
            Content::Workspace {
                hash, len, path, ..
            } => {
                let workspace = self.workspace.as_ref().ok_or_else(|| {
                    GatesError::Facts("a workspace view needs the workspace to rebuild".to_owned())
                })?;
                let digest = crate::sim::viewed(&**workspace, path, WorkspaceDigest(*hash));
                let blob = workspace
                    .store()
                    .blob(&digest)
                    .await
                    .map_err(|failure| GatesError::Facts(failure.to_string()))?;
                let bytes = blob.bytes().to_vec();
                if !crate::sim::mutated(crate::sim::Mutation::ViewUnverified)
                    && (WorkspaceDigest::of(&bytes) != digest || bytes.len() as u64 != *len)
                {
                    return Err(GatesError::Facts(
                        "a workspace view does not match its hash and length".to_owned(),
                    ));
                }
                Ok(bytes)
            }
        }
    }

    fn tool_use(&self, call: u64, block: u64, extract: &dyn Extract) -> Option<(String, String)> {
        let live = self.live().ok()?;
        let turn = live.gates().last()?.turn;
        live.recent()
            .iter()
            .rev()
            .filter(|live| live.turn == turn)
            .find_map(|live| match &live.entry {
                Entry::Output {
                    call: known,
                    blocks,
                } if *known == call => {
                    let used = used(extract, blocks, usize::try_from(block).ok()?)?;
                    Some((used.id, used.tool))
                }
                _ => None,
            })
    }

    async fn reconcile(
        &mut self,
        extract: &dyn Extract,
        tools: &dyn Tools,
        keys: &AtomMap<String, Key>,
    ) -> Result<(), GatesError> {
        let unresolved = self.unresolved()?;
        let replayable = if unresolved.is_empty() {
            std::collections::HashSet::new()
        } else {
            self.replayable().await?
        };
        for open in unresolved {
            let unknown = extract
                .failed(UNKNOWN_OUTCOME)
                .and_then(|json| extract.result(&json))
                .map(|(_, bytes)| Recovery::Recovered {
                    status: Status::Unknown,
                    bytes,
                })
                .map_err(GatesError::Facts)?;
            let Some((id, tool)) = self.tool_use(open.call, open.block, extract) else {
                self.recovered(open, unknown)?;
                continue;
            };
            let recovery = if crate::sim::mutated(crate::sim::Mutation::RecoverSkipped) {
                unknown
            } else if crate::cells::CELL_TOOLS.contains(&tool.as_str())
                && replayable.contains(&id)
                && !crate::sim::mutated(crate::sim::Mutation::CellsUnreplayed)
            {
                Recovery::NotDispatched
            } else if tools.effect(&tool).needs_row() {
                match tools.recover(&tool, &open.key).await {
                    Ok(Recovered::Output(output)) => extract
                        .recovered(&output)
                        .and_then(|json| extract.result(&json).ok())
                        .map_or(unknown, |(status, bytes)| Recovery::Recovered {
                            status,
                            bytes,
                        }),
                    Ok(Recovered::NotDispatched) => Recovery::NotDispatched,
                    Ok(Recovered::Unknown) | Err(_) => unknown,
                }
            } else {
                Recovery::NotDispatched
            };
            let recovery = match recovery {
                Recovery::Recovered {
                    status: Status::Unknown,
                    ..
                } if crate::sim::mutated(crate::sim::Mutation::RedispatchOnResume) => {
                    Recovery::NotDispatched
                }
                recovery => recovery,
            };
            if self.recovered(open, recovery)? {
                keys.insert(id, open.key);
            }
        }
        Ok(())
    }

    pub async fn read_facts(
        &mut self,
        extract: &dyn Extract,
        tools: &dyn Tools,
    ) -> Result<Option<Vec<OwnedFact<Box<RawValue>>>>, GatesError> {
        if !self.unresolved()?.is_empty() {
            return Ok(None);
        }
        self.rebuild(0, extract, tools, &AtomMap::new())
            .await
            .map(Some)
    }

    pub(crate) async fn turn_facts(
        &self,
        entries: usize,
        extract: &dyn Extract,
    ) -> Result<Vec<OwnedFact<Box<RawValue>>>, GatesError> {
        let mut turn = String::new();
        let mut started: Option<String> = None;
        let mut summarized = false;
        let mut facts = Vec::new();
        let held = self.writer()?.live().len();
        if entries > held {
            return Err(GatesError::Facts(format!(
                "a fold snapshot covers {entries} live entries but the live context holds {held}"
            )));
        }
        let mut cursor = nanocode_gatelog::Cursor::default();
        for index in 0..entries {
            let writer = self.writer()?;
            let Some(live) = writer.live().get(index, &mut cursor) else {
                return Err(GatesError::Facts(format!(
                    "a fold snapshot covers {entries} live entries but the live context holds {held}"
                )));
            };
            let entry = &live.entry;
            if summarized
                && !matches!(
                    entry,
                    Entry::Seen(_) | Entry::Value { .. } | Entry::Close(_)
                )
                && !client(entry)
            {
                continue;
            }
            match entry {
                Entry::Input { class, content, .. } => {
                    let bytes = match self.inline_bytes(content)? {
                        Some(bytes) => Cow::Borrowed(bytes),
                        None => Cow::Owned(self.bytes(content).await?),
                    };
                    let (input, _) = unframed(*class, &bytes).map_err(GatesError::Facts)?;
                    turn.clone_from(&input.turn);
                    if input.kind == InputKind::Prompt {
                        started = Some(input.turn.clone());
                    }
                    facts.push(Fact::Input(input));
                }
                Entry::Summary(content) => {
                    let bytes = match self.inline_bytes(content)? {
                        Some(bytes) => Cow::Borrowed(bytes),
                        None => Cow::Owned(self.bytes(content).await?),
                    };
                    extract.summary(&bytes).map_err(GatesError::Facts)?;
                    summarized = true;
                }
                Entry::Close(outcome) => {
                    let closing = started.take().unwrap_or_else(|| std::mem::take(&mut turn));
                    facts.push(closed(closing, *outcome, 0));
                    turn.clear();
                }
                Entry::Seen(_) => summarized = false,
                Entry::Output { .. }
                | Entry::Result { .. }
                | Entry::Template(_)
                | Entry::Value { .. }
                | Entry::Tools(_) => {}
            }
        }
        Ok(facts)
    }

    pub(crate) async fn rebuild(
        &mut self,
        base: u64,
        extract: &dyn Extract,
        tools: &dyn Tools,
        keys: &AtomMap<String, Key>,
    ) -> Result<Vec<OwnedFact<Box<RawValue>>>, GatesError> {
        self.reconcile(extract, tools, keys).await?;
        let writer = self.writer()?;
        let count = writer.live().len() + writer.pending().len();
        let (facts, state) = self.rebuild_entries(base, count, extract, tools).await?;
        self.facts = state;
        Ok(facts)
    }

    pub(crate) async fn rebuild_prefix(
        &mut self,
        base: u64,
        entries: usize,
        extract: &dyn Extract,
        tools: &dyn Tools,
    ) -> Result<Vec<OwnedFact<Box<RawValue>>>, GatesError> {
        let (facts, _) = self.rebuild_entries(base, entries, extract, tools).await?;
        Ok(facts)
    }

    async fn rebuild_entries(
        &mut self,
        base: u64,
        count: usize,
        extract: &dyn Extract,
        tools: &dyn Tools,
    ) -> Result<(Vec<OwnedFact<Box<RawValue>>>, FactState), GatesError> {
        let writer = self.writer()?;
        let gated = gated(writer.live());
        let held = writer.live().len();
        let pending_close = (held..count)
            .rev()
            .find(|&index| matches!(writer.pending()[index - held], Entry::Close(_)));
        let last_close = pending_close.or_else(|| match writer.live().last_close() {
            Some((index, _)) if index < count => Some(index),
            Some(_) => writer
                .live()
                .iter()
                .take(count)
                .enumerate()
                .filter(|(_, live)| matches!(live.entry, Entry::Close(_)))
                .map(|(index, _)| index)
                .last(),
            None => None,
        });
        let mut cursor = nanocode_gatelog::Cursor::default();
        let track_outputs = self.workspace.is_some();
        let mut state = FactState::default();
        let mut started: Option<String> = None;
        let mut ungated: HashMap<(u64, u64), Intent<Box<RawValue>>> = HashMap::new();
        let mut summarized: Option<Summarized> = None;
        let mut facts: Vec<OwnedFact<Box<RawValue>>> = Vec::with_capacity(count);
        for index in 0..count {
            let writer = self.writer()?;
            let held_entry;
            let (at, entry) = match writer.live().get(index, &mut cursor) {
                Some(live) => {
                    held_entry = live;
                    (
                        Some((held_entry.at.seq, held_entry.at.entry)),
                        &held_entry.entry,
                    )
                }
                None => (None, &writer.pending()[index - held]),
            };
            if summarized.is_some()
                && !matches!(
                    entry,
                    Entry::Seen(_) | Entry::Value { .. } | Entry::Close(_)
                )
                && !client(entry)
            {
                continue;
            }
            match entry {
                Entry::Input { class, content, .. } => {
                    let bytes = match self.inline_bytes(content)? {
                        Some(bytes) => Cow::Borrowed(bytes),
                        None => Cow::Owned(self.bytes(content).await?),
                    };
                    let (input, keyed) = unframed(*class, &bytes).map_err(GatesError::Facts)?;
                    state.turn.clone_from(&input.turn);
                    if !keyed {
                        state.unkeyed += 1;
                    }
                    if input.kind == InputKind::Prompt {
                        started = Some(input.turn.clone());
                    }
                    facts.push(Fact::Input(input));
                }
                Entry::Output { call, blocks } => {
                    let call = *call;
                    let response = extract.response(blocks).map_err(GatesError::Facts)?;
                    facts.push(Fact::ModelOut(ModelOut {
                        turn: state.turn.clone(),
                        response,
                        content: None,
                        duration_ns: None,
                        attempt: None,
                        time_to_first_event_ns: None,
                        time_to_first_output_ns: None,
                        replayed: false,
                    }));
                    let model_out = if crate::sim::mutated(crate::sim::Mutation::RebuildUnbased) {
                        facts.len() as u64
                    } else {
                        base + facts.len() as u64
                    };
                    let keep_reads = track_outputs && last_close.is_none_or(|close| index > close);
                    state.output(call, blocks, extract, tools, keep_reads);
                    let effect = at.is_some_and(|at| gated.contains(&at));
                    for index in 0..blocks.len() {
                        let Some(used) = used(extract, blocks, index) else {
                            continue;
                        };
                        let intent = Intent {
                            turn: Some(state.turn.clone()),
                            call_id: used.id,
                            tool: used.tool,
                            target: IntentTarget::ToolUse(BlockRef {
                                model_out,
                                block: used.block,
                            }),
                        };
                        if effect && tools.effect(&intent.tool).needs_row() {
                            facts.push(Fact::Intent(intent));
                        } else {
                            ungated.insert((call, index as u64), intent);
                        }
                    }
                }
                Entry::Result {
                    call,
                    block,
                    status,
                    content,
                } => {
                    let (call, block, status) = (*call, *block, *status);
                    let Some(call_id) = state.id_of(call, block).map(str::to_owned) else {
                        return Err(GatesError::Facts(format!(
                            "a result names call {call} block {block} without a tool use"
                        )));
                    };
                    let bytes = match self.inline_bytes(content)? {
                        Some(bytes) => Cow::Borrowed(bytes),
                        None => Cow::Owned(self.bytes(content).await?),
                    };
                    let output = match content {
                        Content::Workspace { .. } => extract.contained(status, &bytes),
                        _ => extract.output(status, &bytes),
                    }
                    .map_err(GatesError::Facts)?;
                    if let Some(intent) = ungated.remove(&(call, block)) {
                        facts.push(Fact::Intent(intent));
                    }
                    state.resulted.insert((call, block));
                    facts.push(Fact::EffectResult(EffectResult {
                        call_id,
                        output,
                        duration_ns: None,
                        status: None,
                        tool: None,
                        structured_result: None,
                    }));
                }
                Entry::Template(digest) => {
                    let digest = *digest;
                    let body = self.template_body(&digest).await?;
                    let decision = json(&body)?;
                    if extract.decided(&decision) == Decided::Template {
                        state.template = Some(digest);
                        state.route = None;
                    }
                    facts.push(Fact::Decision(Decision::Backend(decision)));
                }
                Entry::Value { what, bytes } => {
                    let (what, bytes) = (*what, bytes.clone());
                    let decision = match what {
                        ValueKind::Time => {
                            let millis: [u8; MILLIS_BYTES] =
                                bytes.as_slice().try_into().map_err(|_| {
                                    GatesError::Facts("a time value is not eight bytes".to_owned())
                                })?;
                            Decision::Time {
                                unix_millis: u64::from_le_bytes(millis),
                            }
                        }
                        ValueKind::Id => Decision::Id {
                            id: String::from_utf8(bytes)
                                .map_err(|error| GatesError::Facts(error.to_string()))?,
                        },
                        ValueKind::Route => {
                            state.route = Some(bytes.clone());
                            Decision::Route {
                                model: String::from_utf8(bytes)
                                    .map_err(|error| GatesError::Facts(error.to_string()))?,
                            }
                        }
                    };
                    facts.push(Fact::Decision(decision));
                }
                Entry::Summary(content) => {
                    let bytes = match self.inline_bytes(content)? {
                        Some(bytes) => Cow::Borrowed(bytes),
                        None => Cow::Owned(self.bytes(content).await?),
                    };
                    summarized = Some(extract.summary(&bytes).map_err(GatesError::Facts)?);
                }
                Entry::Close(outcome) => {
                    let turn = started.take().unwrap_or_else(|| state.turn.clone());
                    facts.push(closed(turn, *outcome, base + facts.len() as u64));
                    state.closed();
                }
                Entry::Seen(_) => {
                    if let Some(summary) = summarized.take() {
                        summarize(&mut facts, &state.turn, summary);
                    }
                }
                Entry::Tools(_) => {}
            }
        }
        if let Some(summary) = summarized.take() {
            summarize(&mut facts, &state.turn, summary);
        }
        Ok((facts, state))
    }
}

const PENDING: &str = "pending";

fn status_name(outcome: Outcome) -> &'static str {
    match outcome {
        Outcome::Completed => "completed",
        Outcome::Failed | Outcome::Interrupted => "failed",
        Outcome::Cancelled => "cancelled",
    }
}

const fn outcome_name(status: Status) -> &'static str {
    match status {
        Status::Ok => "completed",
        Status::Error => "failed",
        Status::Unknown | Status::NotRun => "unknown",
    }
}

fn text_of(value: &serde_json::Value, bytes: &[u8]) -> String {
    nanocode_durability_core::prompt_text(value)
        .unwrap_or_else(|| String::from_utf8_lossy(bytes).into_owned())
}

pub(crate) async fn steer_read(
    store: &dyn GateStore,
    session: &Session,
    steer: ClientId,
) -> Result<Option<bool>, GatesError> {
    let mut resume = nanocode_gatelog::Resume::new(session.key());
    let head = match store.live(session, &mut resume).await {
        Ok(head) => head,
        Err(StoreError::NotCommitted(_)) => return Ok(None),
        Err(error) => return Err(GatesError::Store(error)),
    };
    let live = resume
        .finish(head)
        .map_err(|error| GatesError::Facts(error.to_string()))?;
    let mut held = false;
    for entry in live.iter() {
        match &entry.entry {
            Entry::Input {
                class: InputClass::Steer,
                id,
                ..
            } if *id == steer => held = true,
            Entry::Output { .. } if held => return Ok(Some(true)),
            Entry::Close(outcome) if held => return Ok(Some(*outcome == Outcome::Completed)),
            _ => {}
        }
    }
    Ok((!held).then(|| live.seen(&steer)))
}

pub(crate) async fn history(
    store: &dyn GateStore,
    session: &Session,
    extract: &dyn Extract,
) -> Result<Option<serde_json::Value>, GatesError> {
    let (mut live, prefetched) = if store.keeps_snapshots()
        && let Some((_, _, live, _, prefetched_chunks)) =
            GateSession::kept_live(store, session).await
    {
        (live, prefetched_chunks)
    } else {
        let mut resume = nanocode_gatelog::Resume::new(session.key());
        let head = match store.live(session, &mut resume).await {
            Ok(head) => head,
            Err(StoreError::NotCommitted(_)) => return Ok(None),
            Err(error) => return Err(GatesError::Store(error)),
        };
        let prefetched = resume.take_chunks();
        let live = resume
            .finish(head)
            .map_err(|error| GatesError::Facts(error.to_string()))?;
        (live, prefetched)
    };
    if let Some(names) = extract
        .tools()
        .filter(|_| !crate::sim::mutated(crate::sim::Mutation::ToolTableDropped))
    {
        live.retable(names, |id, tool, input| extract.unlisted(id, tool, input))?;
    }
    let keys: Vec<_> = live
        .chunk_keys()
        .filter(|key| !prefetched.iter().any(|(known, _)| known == key))
        .collect();
    let mut bodies = Bodies { rows: prefetched };
    if !keys.is_empty() {
        store.chunks(session, &keys, &mut bodies).await?;
    }
    let mut plain: HashMap<Hash, Vec<u8>> = HashMap::new();
    for (key, body) in bodies.rows {
        let row = ChunkRow {
            hash: key.hash,
            body,
        };
        let body = chunk_body(&row, live.compressed(key.seq))
            .map_err(|error| GatesError::Facts(error.to_string()))?;
        plain.insert(key.hash, body);
    }
    let bytes =
        |content: &Content| -> Result<Vec<u8>, GatesError> {
            match &*live.resolve(content) {
                Content::Inline(bytes) => Ok(bytes.clone()),
                Content::Chunks { chunks, .. } => {
                    let mut bytes = Vec::new();
                    for chunk in chunks {
                        bytes.extend_from_slice(plain.get(&chunk.hash).ok_or_else(|| {
                            GatesError::Facts("a chunk row is missing".to_owned())
                        })?);
                    }
                    Ok(bytes)
                }
                Content::Workspace { path, .. } => Ok(path.clone().into_bytes()),
                Content::Same { .. } => Err(GatesError::Facts(
                    "a repeated content names no inline content".to_owned(),
                )),
            }
        };
    let mut transcript = Vec::new();
    let mut prompted: Option<usize> = None;
    let mut turns: Vec<serde_json::Value> = Vec::new();
    let mut outputs: HashMap<u64, Vec<Block>> = HashMap::new();
    for entry in live.iter() {
        match &entry.entry {
            Entry::Input { class, content, .. } => {
                let raw = bytes(content)?;
                let (input, _) = unframed(*class, &raw).map_err(GatesError::Facts)?;
                let value: serde_json::Value = serde_json::from_str(input.value.get())
                    .map_err(|error| GatesError::Facts(error.to_string()))?;
                match input.kind {
                    InputKind::Prompt => {
                        let text = text_of(&value, input.value.get().as_bytes());
                        turns.push(serde_json::json!({
                            "id": input.turn,
                            "preview": nanocode_durability_core::preview_text(&text),
                            "status": PENDING,
                            "input": value,
                        }));
                        prompted = Some(transcript.len());
                        transcript.push(serde_json::json!({"kind": "user", "text": text}));
                    }
                    InputKind::Steer { .. }
                    | InputKind::Edit { .. }
                    | InputKind::AgentMessage(_) => {
                        let text = text_of(&value, input.value.get().as_bytes());
                        transcript.push(serde_json::json!({"kind": "user", "text": text}));
                    }
                    InputKind::Harness => {
                        let raw =
                            serde_json::value::RawValue::from_string(input.value.get().to_owned())
                                .ok();
                        if let Some(decision) = &raw {
                            let spliced = extract.spliced(decision);
                            let held = prompted
                                .filter(|at| at + 1 == transcript.len())
                                .is_some_and(|at| {
                                    spliced.iter().any(|item| {
                                        item["kind"] == "user"
                                            && item["text"] == transcript[at]["text"]
                                    })
                                });
                            if held {
                                transcript.pop();
                            }
                            transcript.extend(spliced);
                        }
                    }
                }
            }
            Entry::Output { call, blocks } => {
                for (at, block) in blocks.iter().enumerate() {
                    match block {
                        Block::Text(text) => {
                            if !crate::sim::mutated(crate::sim::Mutation::HistoryRepliesDropped) {
                                transcript
                                    .push(serde_json::json!({"kind": "assistant", "text": text}));
                            }
                        }
                        Block::Thinking { text, .. } if !text.is_empty() => {
                            transcript.push(serde_json::json!({"kind": "reasoning", "text": text}));
                        }
                        Block::ToolUse { id, input, .. } => {
                            let name = extract
                                .intended(blocks, at)
                                .map(|intended| intended.tool)
                                .unwrap_or_default();
                            transcript.push(serde_json::json!({
                                "kind": "tool",
                                "call_id": id,
                                "name": name,
                                "arguments": String::from_utf8_lossy(input),
                            }));
                        }
                        Block::Native(bytes) => {
                            if let Some(native) = extract.native(blocks, at) {
                                transcript.push(serde_json::json!({
                                    "kind": "tool",
                                    "call_id": native.id,
                                    "name": native.tool,
                                    "arguments": String::from_utf8_lossy(bytes),
                                }));
                            }
                        }
                        Block::Thinking { .. } | Block::Redacted(_) | Block::Retrieve(_) => {}
                    }
                }
                outputs.insert(*call, blocks.clone());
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
                        let at = usize::try_from(*block).ok()?;
                        match blocks.get(at)? {
                            Block::ToolUse { id, .. } => Some(id.clone()),
                            Block::Native(_) => extract.native(blocks, at).map(|native| native.id),
                            _ => None,
                        }
                    })
                    .ok_or_else(|| {
                        GatesError::Facts(format!(
                            "a result names call {call} block {block} without a tool use"
                        ))
                    })?;
                transcript.push(serde_json::json!({
                    "kind": "tool_result",
                    "call_id": call_id,
                    "output": String::from_utf8_lossy(&bytes(content)?),
                    "outcome": outcome_name(*status),
                }));
            }
            Entry::Close(outcome) => {
                if let Some(turn) = turns
                    .iter_mut()
                    .rev()
                    .find(|turn| turn["status"] == PENDING)
                {
                    turn["status"] = status_name(*outcome).into();
                }
                outputs.clear();
            }
            Entry::Template(_)
            | Entry::Value { .. }
            | Entry::Summary(_)
            | Entry::Seen(_)
            | Entry::Tools(_) => {}
        }
    }
    Ok(Some(
        serde_json::json!({"turns": turns, "transcript": transcript}),
    ))
}
