use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use nanocode_agent_core::usage::{UsdAmount, usd_number};
use nanocode_durability_core::{
    AgentMessageInput, Append, Digest, Fact, FactLog, FactLogs, Input, InputKind, Marker, Outcome,
    Replay, StoreError, StoreFuture, StoredFact, TurnStatus, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::AgentId;
use crate::sim::{Mutation, mutated};

pub const SPAWN: &str = crate::tools::SPAWN_AGENT_TOOL;

pub const SEND: &str = crate::tools::SEND_AGENT_MESSAGE_TOOL;

pub const SUBMIT: &str = crate::tools::SUBMIT_RESULT_TOOL;

pub const SPAWNS: &str = "nanocode-spawns";

pub struct Use {
    pub id: String,
    pub tool: String,
    pub input: Vec<u8>,
}

pub trait Calls: Send + Sync {
    fn uses(&self, response: &RawValue) -> Result<Vec<Use>, String>;

    fn bytes(&self, output: &RawValue) -> Result<Vec<u8>, String>;
}

pub trait Probe: Send + Sync {
    fn holds<'a>(&'a self, state: &'a str) -> StoreFuture<'a, Result<bool, StoreError>>;
}

pub struct Host {
    pub logs: Arc<dyn FactLogs>,
    pub calls: Arc<dyn Calls>,
    pub probe: Option<Arc<dyn Probe>>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChildOf {
    pub agent_id: AgentId,
    pub parent: String,
    pub call: String,
}

#[derive(Deserialize, Serialize)]
struct Sends {
    sends: Vec<(String, String)>,
    ids: Vec<u64>,
}

#[derive(Deserialize)]
struct Report {
    agent_id: AgentId,
}

#[derive(Deserialize)]
struct Receipt {
    accepted: bool,
    #[serde(default)]
    decoded_json_text: bool,
}

#[derive(Deserialize)]
struct Posted {
    message_id: crate::MessageId,
}

#[derive(Deserialize)]
struct Submitted {
    output: serde_json::Value,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Origin {
    Call,
    Spawned { fork: bool },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Spawn {
    pub(crate) call: String,
    pub(crate) agent_id: AgentId,
    pub(crate) role: String,
    pub(crate) task: String,
    pub(crate) output_schema: serde_json::Value,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) fork: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "usd_number")]
    pub(crate) budget_usd: Option<UsdAmount>,
    pub(crate) options: crate::durable::Unstarted,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) nested: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Child {
    pub state: String,
    pub of: ChildOf,
    pub origin: Origin,
    pub input: Vec<u8>,
    pub acknowledged: bool,
    pub started: bool,
    pub turns: u64,
    pub finished: u64,
    pub open: Option<(String, Vec<u8>)>,
    pub output: serde_json::Value,
    pub nested: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Sent {
    pub parent: String,
    pub call: String,
    pub input: Vec<u8>,
    pub acknowledged: bool,
    pub id: Option<crate::MessageId>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Tree {
    pub children: Vec<Child>,
    pub sends: Vec<Sent>,
    pub delivered: BTreeSet<(String, String, String)>,
    pub messages: u64,
}

impl Tree {
    fn holds(&self, from: &str, call: &str) -> bool {
        self.delivered
            .iter()
            .any(|(_, sender, id)| sender == from && id == call)
    }

    pub fn undelivered(&self) -> impl Iterator<Item = &Sent> {
        self.sends
            .iter()
            .filter(|sent| sent.acknowledged && !self.holds(&sent.parent, &sent.call))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Recovered {
    Started(AgentId),
    Delivered,
    NotDispatched,
}

const UUID_VERSION_BYTE: usize = 6;
const UUID_VERSION_MASK: u8 = 0x0f;
const UUID_VERSION_7: u8 = 0x70;
const UUID_VARIANT_BYTE: usize = 8;
const UUID_VARIANT_MASK: u8 = 0x3f;
const UUID_VARIANT_RFC: u8 = 0x80;
const CHILD_NAMESPACE: nanocode_platform::Uuid = nanocode_platform::Uuid::from_u128(0);

#[must_use]
pub fn child_state(parent: &str, call: &str) -> String {
    let key = nanocode_turnlog::child_scope_key(parent, call);
    let named = nanocode_platform::Uuid::new_v5(&CHILD_NAMESPACE, key.as_bytes());
    let mut bytes = *named.as_bytes();
    bytes[UUID_VERSION_BYTE] = (bytes[UUID_VERSION_BYTE] & UUID_VERSION_MASK) | UUID_VERSION_7;
    bytes[UUID_VARIANT_BYTE] = (bytes[UUID_VARIANT_BYTE] & UUID_VARIANT_MASK) | UUID_VARIANT_RFC;
    nanocode_platform::Uuid::from_bytes(bytes).to_string()
}

#[must_use]
pub fn spawns_state(parent: &str) -> String {
    child_state(parent, SPAWNS)
}

#[must_use]
pub fn spawn_call(op: u64, index: u64) -> String {
    format!("{SPAWNS}:{op}:{index}")
}

fn spawn_turn(op: u64) -> String {
    format!("{SPAWNS}:{op}")
}

fn spawn_op(turn: &str) -> Option<u64> {
    turn.strip_prefix(SPAWNS)?.strip_prefix(':')?.parse().ok()
}

pub(crate) struct Ledger {
    log: Arc<dyn FactLog>,
    op: u64,
}

impl Ledger {
    pub(crate) async fn open(logs: &dyn FactLogs, parent: &str) -> Result<(Self, u64), StoreError> {
        let log = logs.scoped(&spawns_state(parent), false);
        let (replay, _) = log.replay_head("", 0).await?;
        let next = replay
            .facts
            .iter()
            .filter_map(|(_, fact)| match fact {
                Fact::Input(input) => spawn_op(&input.turn),
                _ => None,
            })
            .max()
            .map_or(0, |op| op + 1);
        Ok((Self { log, op: next }, next))
    }

    pub(crate) fn at(self, op: u64) -> Self {
        Self { log: self.log, op }
    }

    #[must_use]
    pub(crate) fn call(&self, index: u64) -> String {
        spawn_call(self.op, index)
    }

    #[must_use]
    pub(crate) fn state(&self, parent: &str, index: u64) -> String {
        child_state(parent, &self.call(index))
    }

    pub(crate) async fn record(&self, spawns: &[Spawn]) -> Result<(), StoreError> {
        assert!(
            !spawns.is_empty(),
            "a spawn record names at least one child"
        );
        assert!(
            spawns
                .iter()
                .enumerate()
                .all(|(index, spawn)| spawn.call == self.call(index as u64)),
            "a spawn record names its children by their place in it"
        );
        let turn = spawn_turn(self.op);
        let value = raw(&spawns)?;
        let closed = raw(&())?;
        let (replay, head) = self.log.replay_head("", 0).await?;
        if recorded(&replay, &turn) {
            return Ok(());
        }
        match self
            .log
            .append(head, recording(&turn, value.clone(), closed.clone())?)
            .await
        {
            Ok(_) => Ok(()),
            Err(StoreError::NotCommitted(_)) => {
                let (replay, head) = self.log.replay_head("", 0).await?;
                if recorded(&replay, &turn) {
                    return Ok(());
                }
                self.log
                    .append(head, recording(&turn, value, closed)?)
                    .await
                    .map(drop)
            }
            Err(error) => Err(error),
        }
    }
}

fn recorded(replay: &Replay, turn: &str) -> bool {
    replay
        .facts
        .iter()
        .any(|(_, fact)| matches!(fact, Fact::Input(input) if input.turn == turn))
}

fn recording(
    turn: &str,
    value: Box<RawValue>,
    closed: Box<RawValue>,
) -> Result<Append, StoreError> {
    let input = stored(prompted(turn, value)?);
    let turn = turn.to_owned();
    Ok(Box::new(move |unseen, sink| {
        if recorded(&unseen, &turn) {
            return Ok(sink.next().saturating_sub(1));
        }
        let last = sink.append(input)?;
        sink.append(Fact::Marker(Marker::Status {
            turn,
            status: TurnStatus::Finished {
                last,
                outcome: Outcome::Completed,
                result: closed,
                cost_usd: None,
            },
        }))
    }))
}

fn invalid(what: &str, error: impl std::fmt::Display) -> StoreError {
    StoreError::NotCommitted(format!("a facts-only task tree {what}: {error}"))
}

fn raw<T: Serialize>(value: &T) -> Result<Box<RawValue>, StoreError> {
    serde_json::value::to_raw_value(value).map_err(|error| invalid("does not encode", error))
}

pub fn started(
    of: &ChildOf,
    turn: &str,
    prompt: Box<RawValue>,
) -> Result<Input<Box<RawValue>>, StoreError> {
    Ok(Input {
        turn: turn.to_owned(),
        kind: InputKind::Prompt,
        value: prompt,
        metadata: raw(of)?,
        hand: None,
        first: None,
        session_id: None,
        item_id: None,
    })
}

pub fn delivered(
    sends: &[(String, String)],
    ids: &[crate::MessageId],
    turn: &str,
    prompt: Box<RawValue>,
) -> Result<Input<Box<RawValue>>, StoreError> {
    let Some((from, call)) = sends.first() else {
        return Err(invalid("delivers a message", "with no send"));
    };
    let message_id = (!mutated(Mutation::FactsMessageUnkeyed)).then(|| call.clone());
    Ok(Input {
        turn: turn.to_owned(),
        kind: InputKind::AgentMessage(Box::new(AgentMessageInput {
            from: from.clone(),
            message_id,
        })),
        value: prompt,
        metadata: raw(&Sends {
            sends: sends.to_vec(),
            ids: ids.iter().map(|id| id.value()).collect(),
        })?,
        hand: None,
        first: None,
        session_id: None,
        item_id: None,
    })
}

pub fn prompted(turn: &str, prompt: Box<RawValue>) -> Result<Input<Box<RawValue>>, StoreError> {
    Ok(Input {
        turn: turn.to_owned(),
        kind: InputKind::Prompt,
        value: prompt,
        metadata: raw(&())?,
        hand: None,
        first: None,
        session_id: None,
        item_id: None,
    })
}

pub fn finished(turn: &str, last: u64, outcome: Outcome) -> Result<StoredFact, StoreError> {
    Ok(Fact::Marker(Marker::Status {
        turn: turn.to_owned(),
        status: TurnStatus::Finished {
            last,
            outcome,
            result: raw(&())?,
            cost_usd: None,
        },
    }))
}

#[must_use]
pub fn stored(input: Input<Box<RawValue>>) -> StoredFact {
    Fact::Input(Input {
        turn: input.turn,
        kind: input.kind,
        value: Value::Inline(input.value),
        metadata: Value::Inline(input.metadata),
        hand: input.hand,
        first: input.first,
        session_id: None,
        item_id: None,
    })
}

pub async fn append(log: &dyn FactLog, after: u64, fact: StoredFact) -> Result<u64, StoreError> {
    let retried = fact.clone();
    match log
        .append(after, Box::new(move |_unseen, sink| sink.append(fact)))
        .await
    {
        Ok(seq) => Ok(seq),
        Err(StoreError::NotCommitted(_)) => {
            let (_, head) = log.replay_head("", 0).await?;
            log.append(head, Box::new(move |_unseen, sink| sink.append(retried)))
                .await
        }
        Err(error) => Err(error),
    }
}

struct Values<'a> {
    replay: &'a Replay,
    blobs: Vec<Digest>,
}

impl<'a> Values<'a> {
    fn get(&self, value: &'a Value) -> Result<&'a RawValue, StoreError> {
        match value {
            Value::Inline(json) => Ok(json),
            Value::Blob(blob) => self
                .blobs
                .get(blob.index() as usize)
                .and_then(|digest| self.replay.blobs.get(digest))
                .map(|json| &**json)
                .ok_or_else(|| invalid("names a blob it does not hold", blob.index())),
        }
    }
}

struct Session {
    spawns: Vec<(String, Vec<u8>)>,
    reports: BTreeMap<String, AgentId>,
    sends: Vec<(String, Vec<u8>)>,
    sent: BTreeMap<String, Option<crate::MessageId>>,
    child: Option<ChildOf>,
    turns: BTreeSet<String>,
    finished: u64,
    inputs: Vec<(String, Vec<u8>)>,
    closed: BTreeSet<String>,
    submits: Vec<(String, Vec<u8>)>,
    output: serde_json::Value,
}

fn read(
    replay: &Replay,
    calls: &dyn Calls,
    state: &str,
    delivered: &mut BTreeSet<(String, String, String)>,
    messages: &mut u64,
) -> Result<Session, StoreError> {
    let mut values = Values {
        replay,
        blobs: Vec::new(),
    };
    let mut session = Session::empty();
    for (_, fact) in &replay.facts {
        read_fact(
            fact,
            &mut values,
            calls,
            state,
            &mut session,
            delivered,
            messages,
        )?;
    }
    Ok(session)
}

impl Session {
    const fn empty() -> Self {
        Self {
        spawns: Vec::new(),
        reports: BTreeMap::new(),
        sends: Vec::new(),
        sent: BTreeMap::new(),
        child: None,
        turns: BTreeSet::new(),
        finished: 0,
        inputs: Vec::new(),
        closed: BTreeSet::new(),
        submits: Vec::new(),
        output: serde_json::Value::Null,
        }
    }
}

fn read_fact<'a>(
    fact: &'a StoredFact,
    values: &mut Values<'a>,
    calls: &dyn Calls,
    state: &str,
    session: &mut Session,
    delivered: &mut BTreeSet<(String, String, String)>,
    messages: &mut u64,
) -> Result<(), StoreError> {
    match fact {
        Fact::Marker(Marker::Blob { digest, .. }) => values.blobs.push(*digest),
        Fact::Input(input) => {
            if !matches!(input.kind, InputKind::Harness)
                && session.inputs.iter().all(|(turn, _)| *turn != input.turn)
            {
                session.inputs.push((
                    input.turn.clone(),
                    values.get(&input.value)?.get().as_bytes().to_vec(),
                ));
            }
            session.turns.insert(input.turn.clone());
            match &input.kind {
                InputKind::Prompt if session.child.is_none() => {
                    session.child =
                        serde_json::from_str::<ChildOf>(values.get(&input.metadata)?.get()).ok();
                }
                InputKind::AgentMessage(message) => {
                    if let AgentMessageInput {
                        from,
                        message_id: Some(id),
                    } = &**message
                    {
                        let sends =
                            serde_json::from_str::<Sends>(values.get(&input.metadata)?.get())
                                .map_or_else(
                                    |_| vec![(from.clone(), id.clone())],
                                    |sends| {
                                        *messages =
                                            sends.ids.iter().copied().fold(*messages, u64::max);
                                        sends.sends
                                    },
                                );
                        for (from, call) in sends {
                            delivered.insert((state.to_owned(), from, call));
                        }
                    }
                }
                _ => {}
            }
        }
        Fact::ModelOut(out) => {
            let uses = calls
                .uses(values.get(&out.response)?)
                .map_err(|error| invalid("holds a model output it cannot read", error))?;
            for call in uses {
                match call.tool.as_str() {
                    SPAWN => session.spawns.push((call.id, call.input)),
                    SEND => session.sends.push((call.id, call.input)),
                    SUBMIT => session.submits.push((call.id, call.input)),
                    _ => {}
                }
            }
        }
        Fact::EffectResult(result) if session.sends.iter().any(|(id, _)| *id == result.call_id) => {
            let bytes = calls
                .bytes(values.get(&result.output)?)
                .map_err(|error| invalid("holds a send result it cannot read", error))?;
            let posted = serde_json::from_slice::<Posted>(&bytes)
                .ok()
                .map(|posted| posted.message_id);
            if let Some(id) = posted {
                *messages = (*messages).max(id.value());
            }
            session.sent.insert(result.call_id.clone(), posted);
        }
        Fact::EffectResult(result)
            if session.spawns.iter().any(|(id, _)| *id == result.call_id) =>
        {
            let bytes = calls
                .bytes(values.get(&result.output)?)
                .map_err(|error| invalid("holds a spawn result it cannot read", error))?;
            if let Ok(report) = serde_json::from_slice::<Report>(&bytes) {
                session
                    .reports
                    .insert(result.call_id.clone(), report.agent_id);
            }
        }
        Fact::EffectResult(result)
            if session.submits.iter().any(|(id, _)| *id == result.call_id) =>
        {
            let bytes = calls
                .bytes(values.get(&result.output)?)
                .map_err(|error| invalid("holds a submitted result it cannot read", error))?;
            if let Ok(receipt) = serde_json::from_slice::<Receipt>(&bytes)
                && receipt.accepted
                && !mutated(Mutation::FactsSettledUnsubmitted)
                && let Some((_, input)) = session
                    .submits
                    .iter()
                    .find(|(id, _)| *id == result.call_id)
            {
                let submitted = serde_json::from_slice::<Submitted>(input)
                    .map_err(|error| invalid("holds a submit_result it cannot read", error))?;
                session.output = match (receipt.decoded_json_text, submitted.output) {
                    (true, serde_json::Value::String(text)) => serde_json::from_str(&text)
                        .map_err(|error| invalid("holds a decoded result it cannot read", error))?,
                    (_, output) => output,
                };
            }
        }
        Fact::Marker(Marker::Status {
            turn,
            status: TurnStatus::Finished { .. },
        }) => {
            session.finished += 1;
            session.closed.insert(turn.clone());
        }
        _ => {}
    }
    Ok(())
}

pub async fn rebuild(
    logs: &dyn FactLogs,
    calls: &dyn Calls,
    probe: Option<&dyn Probe>,
    root: &str,
) -> Result<Tree, StoreError> {
    let mut tree = Tree::default();
    let mut parents = vec![root.to_owned()];
    while let Some(parent) = parents.pop() {
        let replay = logs.scoped(&parent, false).replay().await?;
        let session = read(
            &replay,
            calls,
            &parent,
            &mut tree.delivered,
            &mut tree.messages,
        )?;
        for (call, input) in session.sends {
            tree.sends.push(Sent {
                parent: parent.clone(),
                acknowledged: session.sent.contains_key(&call),
                id: session.sent.get(&call).copied().flatten(),
                call,
                input,
            });
        }
        let mut spawns: Vec<(String, Vec<u8>, Option<AgentId>, Origin, Option<String>)> = session
            .spawns
            .into_iter()
            .map(|(call, input)| {
                let reported = session.reports.get(&call).copied();
                (call, input, reported, Origin::Call, None)
            })
            .collect();
        spawns.extend(spawned(logs, calls, probe, &parent, &mut tree).await?);
        for (call, input, reported, origin, nested) in spawns {
            if mutated(Mutation::FactsTreeFromResults) && reported.is_none() {
                continue;
            }
            let state = child_state(&parent, &call);
            let held = match probe.filter(|_| !mutated(Mutation::FactsProbeSkipped)) {
                Some(probe) => probe.holds(&state).await?,
                None => true,
            };
            let child = if held {
                let replay = logs.scoped(&state, false).replay().await?;
                read(
                    &replay,
                    calls,
                    &state,
                    &mut tree.delivered,
                    &mut tree.messages,
                )?
            } else {
                Session::empty()
            };
            let started = child.child.is_some();
            let of = match (child.child, reported) {
                (Some(of), Some(id)) if of.agent_id != id || of.parent != parent => {
                    return Err(invalid(
                        "names a child that is not the one its parent spawned",
                        &state,
                    ));
                }
                (Some(of), _) => of,
                (None, Some(agent_id)) => ChildOf {
                    agent_id,
                    parent: parent.clone(),
                    call: call.clone(),
                },
                (None, None) => continue,
            };
            if started {
                parents.push(state.clone());
            }
            let open = child
                .inputs
                .iter()
                .rev()
                .find(|(turn, _)| !child.closed.contains(turn))
                .cloned();
            tree.children.push(Child {
                state,
                of,
                origin,
                input,
                acknowledged: reported.is_some(),
                started,
                turns: child.turns.len() as u64,
                finished: child.finished,
                open,
                output: child.output,
                nested,
            });
        }
    }
    Ok(tree)
}

async fn spawned(
    logs: &dyn FactLogs,
    calls: &dyn Calls,
    probe: Option<&dyn Probe>,
    parent: &str,
    tree: &mut Tree,
) -> Result<Vec<(String, Vec<u8>, Option<AgentId>, Origin, Option<String>)>, StoreError> {
    let state = spawns_state(parent);
    let held = match probe.filter(|_| !mutated(Mutation::FactsProbeSkipped)) {
        Some(probe) => probe.holds(&state).await?,
        None => true,
    };
    if !held || mutated(Mutation::FactsSpawnsUnread) {
        return Ok(Vec::new());
    }
    let replay = logs.scoped(&state, false).replay().await?;
    let session = read(
        &replay,
        calls,
        &state,
        &mut tree.delivered,
        &mut tree.messages,
    )?;
    let mut spawned = Vec::new();
    for (turn, value) in &session.inputs {
        if !session.closed.contains(turn) {
            continue;
        }
        let recorded: Vec<Spawn> = serde_json::from_slice(value)
            .map_err(|error| invalid("holds a spawn record it cannot read", error))?;
        for spawn in recorded {
            let input = serde_json::to_vec(&spawn)
                .map_err(|error| invalid("does not encode a spawn record", error))?;
            spawned.push((
                spawn.call,
                input,
                Some(spawn.agent_id),
                Origin::Spawned { fork: spawn.fork },
                spawn.nested,
            ));
        }
    }
    Ok(spawned)
}

#[must_use]
pub fn recovered(tree: &Tree, parent: &str, tool: &str, call: &str) -> Option<Recovered> {
    match tool {
        SPAWN => Some(
            tree.children
                .iter()
                .find(|child| child.started && child.of.parent == parent && child.of.call == call)
                .filter(|_| !mutated(Mutation::FactsSpawnUnprobed))
                .map_or(Recovered::NotDispatched, |child| {
                    Recovered::Started(child.of.agent_id)
                }),
        ),
        SEND => Some(if tree.holds(parent, call) {
            Recovered::Delivered
        } else {
            Recovered::NotDispatched
        }),
        _ => None,
    }
}
