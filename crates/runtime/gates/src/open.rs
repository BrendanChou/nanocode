use std::collections::{HashMap, HashSet};

use nanocode_durability_core::{
    BlockRef, Decision, EffectResult, Fact, InputKind, Intent, IntentTarget, Marker, ModelOut,
    Outcome as FactOutcome, OwnedFact, StoreError, TurnStatus,
};
use nanocode_gatelog::{
    Block, ChunkKey, ChunkRow, ChunkSink, Content, Entry, Hash, Key, Kind, LiveContext, Outcome,
    Status, Turn, ValueKind, chunk_body,
};
use nanocode_sync::AtomMap;
use nanocode_tool_host::effects::Recovered;
use nanocode_workspace_fs::Digest as WorkspaceDigest;
use serde_json::value::RawValue;

use crate::compact::client;
use crate::effects::Tools;
use crate::extract::{Decided, Extract, Summarized};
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
    let mut entries = live.entries().iter().peekable();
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

fn closed(
    turn: String,
    outcome: Outcome,
    last: u64,
) -> Result<OwnedFact<Box<RawValue>>, GatesError> {
    let finished = |outcome| {
        serde_json::value::to_raw_value(&serde_json::Value::Null)
            .map(|result| TurnStatus::Finished {
                last,
                outcome,
                result,
            })
            .map_err(|error| GatesError::Facts(error.to_string()))
    };
    let status = match outcome {
        Outcome::Completed => finished(FactOutcome::Completed)?,
        Outcome::Failed => finished(FactOutcome::Failed)?,
        Outcome::Cancelled => finished(FactOutcome::Cancelled)?,
        Outcome::Interrupted => TurnStatus::Interrupted {
            note: INTERRUPTED.to_owned(),
        },
    };
    Ok(Fact::Marker(Marker::Status { turn, status }))
}

fn summarize(facts: &mut Vec<OwnedFact<Box<RawValue>>>, turn: &str, summary: Summarized) {
    facts.push(Fact::Decision(Decision::Backend(summary.decision)));
    facts.push(Fact::ModelOut(ModelOut {
        turn: turn.to_owned(),
        response: summary.response,
        content: None,
    }));
}

fn json(bytes: &[u8]) -> Result<Box<RawValue>, GatesError> {
    let text = std::str::from_utf8(bytes).map_err(|error| GatesError::Facts(error.to_string()))?;
    RawValue::from_string(text.to_owned()).map_err(|error| GatesError::Facts(error.to_string()))
}

impl GateSession {
    pub(crate) async fn plain_chunks(&self, hashes: &[Hash]) -> Result<Vec<ChunkRow>, GatesError> {
        let live = self.live()?;
        let keys = hashes
            .iter()
            .map(|hash| {
                live.chunk(hash).ok_or_else(|| {
                    GatesError::Facts("a chunk is outside the live context".to_owned())
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut bodies = Bodies { rows: Vec::new() };
        self.chunks(&keys, &mut bodies).await?;
        let live = self.live()?;
        bodies
            .rows
            .into_iter()
            .map(|(key, body)| {
                let row = ChunkRow {
                    hash: key.hash,
                    body,
                };
                chunk_body(&row, live.compressed(key.seq))
                    .map(|body| ChunkRow {
                        hash: key.hash,
                        body,
                    })
                    .map_err(|error| GatesError::Facts(error.to_string()))
            })
            .collect()
    }

    pub async fn bytes(&self, content: &Content) -> Result<Vec<u8>, GatesError> {
        let live = self.live()?;
        match live.resolve(content) {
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
        live.entries()
            .iter()
            .rev()
            .filter(|live| live.turn == turn)
            .find_map(|live| match &live.entry {
                Entry::Output {
                    call: known,
                    blocks,
                } if *known == call => {
                    let at = usize::try_from(block).ok()?;
                    let Block::ToolUse { id, .. } = blocks.get(at)? else {
                        return None;
                    };
                    Some((id.clone(), extract.intended(blocks, at)?.tool))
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
        for open in self.unresolved()? {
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

    pub(crate) async fn rebuild(
        &mut self,
        base: u64,
        extract: &dyn Extract,
        tools: &dyn Tools,
        keys: &AtomMap<String, Key>,
    ) -> Result<Vec<OwnedFact<Box<RawValue>>>, GatesError> {
        self.reconcile(extract, tools, keys).await?;
        let writer = self.writer()?;
        let gated = gated(writer.live());
        let held = writer.live().entries().len();
        let count = held + writer.pending().len();
        let mut state = FactState::default();
        let mut started: Option<String> = None;
        let mut ungated: HashMap<(u64, u64), Intent<Box<RawValue>>> = HashMap::new();
        let mut summarized: Option<Summarized> = None;
        let mut facts: Vec<OwnedFact<Box<RawValue>>> = Vec::with_capacity(count);
        for index in 0..count {
            let writer = self.writer()?;
            let (at, entry) = match writer.live().entries().get(index) {
                Some(live) => (Some((live.at.seq, live.at.entry)), &live.entry),
                None => (None, &writer.pending()[index - held]),
            };
            if summarized.is_some()
                && !matches!(entry, Entry::Seen(_) | Entry::Value { .. } | Entry::Close(_))
                && !client(entry)
            {
                continue;
            }
            match entry {
                Entry::Input { class, content, .. } => {
                    let bytes = self.bytes(content).await?;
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
                    }));
                    let model_out = if crate::sim::mutated(crate::sim::Mutation::RebuildUnbased) {
                        facts.len() as u64
                    } else {
                        base + facts.len() as u64
                    };
                    state.output(call, blocks);
                    let effect = at.is_some_and(|at| gated.contains(&at));
                    for (index, block) in blocks.iter().enumerate() {
                        let Block::ToolUse { id, .. } = block else {
                            continue;
                        };
                        let Some(intended) = extract.intended(blocks, index) else {
                            continue;
                        };
                        let intent = Intent {
                            turn: Some(state.turn.clone()),
                            call_id: id.clone(),
                            tool: intended.tool,
                            target: IntentTarget::ToolUse(BlockRef {
                                model_out,
                                block: intended.block,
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
                    let bytes = self.bytes(content).await?;
                    let output = match content {
                        Content::Workspace { .. } => extract.contained(status, &bytes),
                        _ => extract.output(status, &bytes),
                    }
                    .map_err(GatesError::Facts)?;
                    if let Some(intent) = ungated.remove(&(call, block)) {
                        facts.push(Fact::Intent(intent));
                    }
                    state.resulted.insert((call, block));
                    facts.push(Fact::EffectResult(EffectResult { call_id, output }));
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
                    let bytes = self.bytes(content).await?;
                    summarized = Some(extract.summary(&bytes).map_err(GatesError::Facts)?);
                }
                Entry::Close(outcome) => {
                    let turn = started.take().unwrap_or_else(|| state.turn.clone());
                    facts.push(closed(turn, *outcome, base + facts.len() as u64)?);
                    state.closed();
                }
                Entry::Seen(_) => {
                    if let Some(summary) = summarized.take() {
                        summarize(&mut facts, &state.turn, summary);
                    }
                }
            }
        }
        if let Some(summary) = summarized.take() {
            summarize(&mut facts, &state.turn, summary);
        }
        self.prefetched_done();
        self.facts = state;
        Ok(facts)
    }
}
