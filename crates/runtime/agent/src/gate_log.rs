use std::sync::Arc;

use nanocode_agent_core::NanocodeError;
use nanocode_agent_core::backend::{BackendFuture, DurableTurns, TurnAdmission, TurnEnding};
use nanocode_durability::facts::{
    EffectResult as FactEffectResult, Fact, FactLog, Input, InputKind, Intent as FactIntent,
    IntentTarget, Marker, ModelOut, Outcome as FactOutcome, StoredFact, TurnStatus, Value,
};
use nanocode_gates::{GateFactLog, GatesError, prompt_id};
use nanocode_sync::{Actor, OnceCell, Stopped};
use nanocode_tool_host::embedded::HostFuture;
use serde::Serialize;
use serde_json::{Map, Value as Json, value::RawValue};

use crate::{
    durability::StoreError,
    input::Prompt,
    log_common::{encoded, logged, raw},
    session_log::{
        LogPage, LoggedEvent, Started, Submission, Submitted, TurnRecord, TurnState, now,
        submission_digest,
    },
    turn_log::{EventLog, Logged, Recording, TurnLog},
};

pub mod sim {
    use std::sync::atomic::{AtomicU8, Ordering};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    #[repr(u8)]
    pub enum Mutation {
        None,
        TurnsUnhooked,
        EffectsUngated,
        ExtractUnbound,
        RecoveredTurnsDropped,
        TitleValueStale,
        TurnsUnread,
    }

    static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

    pub fn mutate(mutation: Mutation) {
        MUTATION.store(mutation as u8, Ordering::SeqCst);
    }

    #[must_use]
    pub fn mutated(mutation: Mutation) -> bool {
        MUTATION.load(Ordering::Relaxed) == mutation as u8
    }
}

type Answered = Option<(TurnRecord, Option<LoggedEvent>)>;

#[derive(Serialize)]
struct Lifecycle<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    request_id: &'a str,
}

#[derive(Serialize)]
struct Finished<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    request_id: &'a str,
    status: &'static str,
    #[serde(flatten)]
    fields: &'a Map<String, Json>,
}

struct State {
    facts: Arc<GateFactLog>,
    turns: Vec<TurnRecord>,
    seq: u64,
}

pub struct GateLog {
    state: OnceCell<Actor<State>>,
    facts: Arc<GateFactLog>,
    session_id: Arc<str>,
    resumed: bool,
}

fn refused(error: GatesError) -> StoreError {
    match error {
        GatesError::Store(error) => error,
        GatesError::Fenced(_) => StoreError::Fenced,
        error => StoreError::NotCommitted(error.to_string()),
    }
}

fn stopped(_: Stopped) -> StoreError {
    StoreError::NotCommitted("the session's turn log task stopped".to_owned())
}

fn invalid(what: &str, error: &serde_json::Error) -> StoreError {
    StoreError::NotCommitted(format!("{what}: {error}"))
}

const fn fact_outcome(state: TurnState) -> Option<FactOutcome> {
    match state {
        TurnState::Completed => Some(FactOutcome::Completed),
        TurnState::Failed => Some(FactOutcome::Failed),
        TurnState::Cancelled => Some(FactOutcome::Cancelled),
        TurnState::Queued | TurnState::Running => None,
    }
}

const fn state_of(outcome: &FactOutcome) -> TurnState {
    match outcome {
        FactOutcome::Completed => TurnState::Completed,
        FactOutcome::Failed => TurnState::Failed,
        FactOutcome::Cancelled => TurnState::Cancelled,
    }
}

fn queued(
    request_id: String,
    prompt: Prompt,
    hand: Option<String>,
    metadata: Box<RawValue>,
    seq: u64,
) -> Result<TurnRecord, StoreError> {
    let digest = submission_digest(&prompt, hand.as_deref())?;
    Ok(TurnRecord {
        request_id,
        state: TurnState::Queued,
        digest,
        prompt: Some(prompt),
        hand,
        metadata,
        cancel_requested: false,
        note: None,
        first_seq: seq,
        last_seq: None,
        result: None,
        retry: None,
    })
}

fn result_body(
    record: &TurnRecord,
    state: TurnState,
    fields: &Map<String, Json>,
) -> Result<Box<RawValue>, StoreError> {
    raw(&Finished {
        kind: "result",
        request_id: &record.request_id,
        status: state.as_str(),
        fields,
    })
}

fn close(record: &mut TurnRecord, state: TurnState, body: Box<RawValue>, seq: u64) -> LoggedEvent {
    record.state = state;
    record.prompt = None;
    record.note = None;
    record.retry = None;
    record.last_seq = Some(seq);
    record.result = Some(body.clone());
    logged(seq, Some(&record.request_id), now(), body)
}

async fn put(facts: &GateFactLog, fact: StoredFact) -> Result<u64, StoreError> {
    facts
        .append(
            facts.last(),
            Box::new(move |_unseen, sink| sink.append(fact)),
        )
        .await
}

fn retire<T>(turns: &mut Vec<T>, window: Option<u64>, terminal: impl Fn(&T) -> bool) {
    let Some(window) = window else {
        return;
    };
    let closed = turns.iter().filter(|turn| terminal(turn)).count() as u64;
    let mut retired = closed.saturating_sub(window);
    turns.retain(|turn| {
        let retire = retired > 0 && terminal(turn);
        retired -= u64::from(retire);
        !retire
    });
}

struct Seen<'a> {
    request_id: &'a str,
    prompt: &'a RawValue,
    metadata: &'a RawValue,
    hand: Option<&'a String>,
    first_seq: u64,
    state: TurnState,
    note: Option<&'a String>,
    last_seq: Option<u64>,
}

fn rebuilt(
    facts: &mut dyn Iterator<Item = &StoredFact>,
    window: Option<u64>,
) -> Result<(Vec<TurnRecord>, u64), StoreError> {
    let mut seen: Vec<Seen<'_>> = Vec::new();
    let mut seq = 0;
    for fact in facts {
        match fact {
            Fact::Input(Input {
                turn,
                kind: InputKind::Prompt,
                value: Value::Inline(value),
                metadata: Value::Inline(metadata),
                hand,
                first,
            }) => {
                if seen.iter().any(|held| held.request_id == turn) {
                    continue;
                }
                let first_seq = first.unwrap_or(seq + 1);
                seq = seq.max(first_seq);
                seen.push(Seen {
                    request_id: turn,
                    prompt: value,
                    metadata,
                    hand: hand.as_ref(),
                    first_seq,
                    state: TurnState::Running,
                    note: None,
                    last_seq: None,
                });
            }
            Fact::Marker(Marker::Status { turn, status }) => {
                let Some(held) = seen.iter_mut().find(|held| held.request_id == turn) else {
                    continue;
                };
                match status {
                    TurnStatus::Finished { outcome, .. } => {
                        seq += 1;
                        held.state = state_of(outcome);
                        held.note = None;
                        held.last_seq = Some(seq);
                        retire(&mut seen, window, |held| held.state.is_terminal());
                    }
                    TurnStatus::Interrupted { note } => held.note = Some(note),
                    TurnStatus::Running | TurnStatus::Cancelling | TurnStatus::Retrying { .. } => {}
                }
            }
            Fact::Input(_)
            | Fact::ModelOut(_)
            | Fact::Intent(_)
            | Fact::EffectResult(_)
            | Fact::Decision(_)
            | Fact::Base(_)
            | Fact::Marker(_) => {}
        }
    }
    let turns = seen
        .into_iter()
        .map(|held| {
            let prompt: Prompt = serde_json::from_str(held.prompt.get())
                .map_err(|error| invalid("decode a turn prompt", &error))?;
            let mut record = queued(
                held.request_id.to_owned(),
                prompt,
                held.hand.cloned(),
                held.metadata.to_owned(),
                held.first_seq,
            )?;
            record.state = held.state;
            record.note = held.note.cloned();
            if let Some(last) = held.last_seq {
                let body = result_body(&record, held.state, &Map::new())?;
                record.prompt = None;
                record.last_seq = Some(last);
                record.result = Some(body);
            }
            Ok(record)
        })
        .collect::<Result<_, StoreError>>()?;
    Ok((turns, seq))
}

impl State {
    const fn next(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn retire(&mut self) {
        retire(&mut self.turns, self.facts.resend_turns(), |record| {
            record.state.is_terminal()
        });
    }

    fn position(&self, request_id: &str) -> Option<usize> {
        self.turns
            .iter()
            .position(|record| record.request_id == request_id)
    }

    async fn submitted(&mut self, submission: &Submission) -> Result<Submitted, StoreError> {
        let digest = submission_digest(&submission.prompt, submission.hand.as_deref())?;
        if let Some(index) = self.position(&submission.request_id) {
            let record = self.turns[index].clone();
            return Ok(if record.digest == digest {
                Submitted::Existing(record)
            } else {
                Submitted::Conflict(record)
            });
        }
        let seq = self.next();
        let mut record = queued(
            submission.request_id.clone(),
            submission.prompt.clone(),
            submission.hand.clone(),
            submission.metadata.clone(),
            seq,
        )?;
        let task = self.facts.task().await.map_err(refused)?;
        if task
            .seen(prompt_id(&submission.request_id))
            .await
            .map_err(refused)?
        {
            record.state = TurnState::Completed;
            record.prompt = None;
            return Ok(Submitted::Existing(record));
        }
        let body = raw(&Lifecycle {
            kind: "queued",
            request_id: &record.request_id,
        })?;
        let event = logged(seq, Some(&record.request_id), now(), body);
        self.turns.push(record.clone());
        Ok(Submitted::Accepted { record, event })
    }

    fn adopted(&mut self, request_id: &str) {
        if let Some(index) = self.position(request_id)
            && self.turns[index].state == TurnState::Queued
        {
            self.turns[index].state = TurnState::Running;
        }
    }

    async fn started(&mut self, request_id: &str) -> Result<Option<Started>, StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(None);
        };
        let previous = self.turns[index].state;
        if previous.is_terminal() {
            return Ok(None);
        }
        if previous == TurnState::Queued {
            let record = &self.turns[index];
            let prompt = record.prompt.as_ref().ok_or_else(|| {
                StoreError::NotCommitted("a queued turn has no prompt".to_owned())
            })?;
            let fact = Fact::Input(Input {
                turn: record.request_id.clone(),
                kind: InputKind::Prompt,
                value: Value::Inline(raw(prompt)?),
                metadata: Value::Inline(record.metadata.clone()),
                hand: record.hand.clone(),
                first: Some(record.first_seq),
            });
            put(&self.facts, fact).await?;
        }
        let seq = self.next();
        let record = &mut self.turns[index];
        record.state = TurnState::Running;
        record.note = None;
        record.retry = None;
        let body = raw(&Lifecycle {
            kind: "running",
            request_id,
        })?;
        Ok(Some(Started {
            previous,
            record: record.clone(),
            event: logged(seq, Some(request_id), now(), body),
        }))
    }

    async fn closed(
        &mut self,
        index: usize,
        state: TurnState,
        fields: &Map<String, Json>,
    ) -> Result<(TurnRecord, LoggedEvent), StoreError> {
        let Some(outcome) = fact_outcome(state) else {
            return Err(StoreError::NotCommitted(format!(
                "a turn cannot finish as {}",
                state.as_str()
            )));
        };
        let body = result_body(&self.turns[index], state, fields)?;
        let seq = self.next();
        if self.turns[index].state == TurnState::Running {
            let fact = Fact::Marker(Marker::Status {
                turn: self.turns[index].request_id.clone(),
                status: TurnStatus::Finished {
                    last: seq,
                    outcome,
                    result: body.clone(),
                },
            });
            put(&self.facts, fact).await?;
        }
        let record = &mut self.turns[index];
        let event = close(record, state, body, seq);
        let closed = record.clone();
        self.retire();
        Ok((closed, event))
    }

    async fn finished(
        &mut self,
        request_id: &str,
        state: TurnState,
        fields: &Map<String, Json>,
    ) -> Result<Option<(TurnRecord, LoggedEvent)>, StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(None);
        };
        if self.turns[index].state.is_terminal() {
            return Ok(None);
        }
        self.closed(index, state, fields).await.map(Some)
    }

    async fn cancelled(
        &mut self,
        request_id: &str,
        fields: &Map<String, Json>,
    ) -> Result<Answered, StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(None);
        };
        let record = &mut self.turns[index];
        match record.state {
            TurnState::Queued => {
                let (record, event) = self.closed(index, TurnState::Cancelled, fields).await?;
                Ok(Some((record, Some(event))))
            }
            TurnState::Running => {
                record.cancel_requested = true;
                Ok(Some((record.clone(), None)))
            }
            TurnState::Completed | TurnState::Failed | TurnState::Cancelled => {
                Ok(Some((record.clone(), None)))
            }
        }
    }

    async fn interrupted(&mut self, request_id: &str, note: &str) -> Result<(), StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(());
        };
        if self.turns[index].state != TurnState::Running {
            return Ok(());
        }
        let fact = Fact::Marker(Marker::Status {
            turn: request_id.to_owned(),
            status: TurnStatus::Interrupted {
                note: note.to_owned(),
            },
        });
        put(&self.facts, fact).await?;
        self.turns[index].note = Some(note.to_owned());
        Ok(())
    }

    async fn withdrawn(
        &mut self,
        request_id: &str,
        digest: &str,
    ) -> Result<Option<(TurnRecord, LoggedEvent)>, StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(None);
        };
        let record = &self.turns[index];
        if record.state != TurnState::Queued || record.digest != digest {
            return Ok(None);
        }
        let fields = Map::from_iter([
            ("cancelled".to_owned(), Json::Bool(true)),
            ("steered".to_owned(), Json::Bool(true)),
        ]);
        self.closed(index, TurnState::Cancelled, &fields)
            .await
            .map(Some)
    }
}

impl GateLog {
    pub async fn open(facts: Arc<GateFactLog>, session_id: &str) -> Result<Self, StoreError> {
        Ok(Self {
            state: OnceCell::new(),
            facts,
            session_id: Arc::from(session_id),
            resumed: false,
        })
    }

    pub async fn open_recovered(
        facts: Arc<GateFactLog>,
        session_id: &str,
        resumable: nanocode_gates::Resumable,
    ) -> Result<Self, StoreError> {
        facts
            .task_resumable(resumable)
            .await
            .map_err(|error| StoreError::NotCommitted(error.to_string()))?;
        if sim::mutated(sim::Mutation::RecoveredTurnsDropped) {
            return Self::open_resumed(facts, session_id);
        }
        Self::open(facts, session_id).await
    }

    pub fn open_resumed(facts: Arc<GateFactLog>, session_id: &str) -> Result<Self, StoreError> {
        Ok(Self {
            state: OnceCell::new(),
            facts,
            session_id: Arc::from(session_id),
            resumed: true,
        })
    }

    async fn state(&self) -> Result<&Actor<State>, StoreError> {
        self.state
            .get_or_try_init(|| async {
                let (turns, seq) = if self.resumed {
                    (Vec::new(), 0)
                } else {
                    let window = self.facts.resend_turns();
                    self.facts
                        .visit_turns(move |facts| rebuilt(facts, window))
                        .await??
                };
                let state = State {
                    facts: Arc::clone(&self.facts),
                    turns,
                    seq,
                };
                Actor::spawn(state)
                    .map_err(|error| StoreError::NotCommitted(error.to_string()))
            })
            .await
    }

    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    #[must_use]
    pub const fn facts(&self) -> &Arc<GateFactLog> {
        &self.facts
    }

    pub async fn submit(&self, submission: &Submission) -> Result<Submitted, StoreError> {
        let submission = submission.clone();
        self.state().await?
            .run(move |state| Box::pin(async move { state.submitted(&submission).await }))
            .await
            .map_err(stopped)?
    }

    pub async fn adopt(&self, request_id: &str) -> Result<(), StoreError> {
        let id = request_id.to_owned();
        self.state().await?
            .run(move |state| Box::pin(async move { state.adopted(&id) }))
            .await
            .map_err(stopped)
    }

    pub async fn interrupted(&self, request_id: &str, note: &str) -> Result<(), StoreError> {
        let id = request_id.to_owned();
        let note = note.to_owned();
        self.state().await?
            .run(move |state| Box::pin(async move { state.interrupted(&id, &note).await }))
            .await
            .map_err(stopped)?
    }

    async fn recorded(&self, recording: Recording<'_>) -> Result<Vec<LoggedEvent>, String> {
        let encoded = encoded(&recording)?;
        let at = now();
        let state = self.state().await.map_err(|error| error.to_string())?;
        let (first, encoded) = state
            .run(move |state| {
                Box::pin(async move {
                    let first = state.seq + 1;
                    state.seq += encoded.len() as u64;
                    (first, encoded)
                })
            })
            .await
            .map_err(|error| stopped(error).to_string())?;
        Ok(encoded
            .into_iter()
            .zip(first..)
            .map(|((_, live, request_id), seq)| logged(seq, request_id.as_deref(), at, live))
            .collect())
    }
}

impl EventLog for GateLog {
    fn record<'a>(
        &'a self,
        recording: Recording<'a>,
    ) -> HostFuture<'a, Result<Vec<LoggedEvent>, String>> {
        Box::pin(self.recorded(recording))
    }

    fn flush(&self) -> Logged<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}

// ----- Event page derivation from gate entries -----

#[derive(Serialize)]
struct DerivedEvent<'a> {
    source: &'static str,
    event: DerivedInner<'a>,
}

#[derive(Serialize)]
struct DerivedInner<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    payload: DerivedPayload<'a>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum DerivedPayload<'a> {
    InputAccepted {
        kind: &'static str,
        request_id: &'a str,
    },
    ModelCallCompleted {
        #[serde(flatten)]
        usage: &'a RawValue,
    },
    ToolCall {
        call_id: &'a str,
        tool: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        arguments: Option<&'a RawValue>,
    },
    ToolResult {
        call_id: &'a str,
        result: &'a RawValue,
    },
    RunCompleted {
        request_id: &'a str,
        status: &'static str,
    },
}

fn derive_event(seq: u64, fact: &StoredFact) -> Option<Result<LoggedEvent, StoreError>> {
    let at = now();
    match fact {
        Fact::Input(Input {
            turn,
            kind: InputKind::Prompt,
            first,
            ..
        }) => {
            let event_seq = first.unwrap_or(seq);
            let body = raw(&DerivedEvent {
                source: "agent",
                event: DerivedInner {
                    kind: "input.accepted",
                    payload: DerivedPayload::InputAccepted {
                        kind: "prompt",
                        request_id: turn,
                    },
                },
            });
            Some(body.map(|body| logged(event_seq, Some(turn), at, body)))
        }
        Fact::ModelOut(ModelOut {
            turn, response, ..
        }) => {
            let response_json = match response {
                Value::Inline(v) => v,
                _ => return None,
            };
            let body = raw(&DerivedEvent {
                source: "agent",
                event: DerivedInner {
                    kind: "model.call.completed",
                    payload: DerivedPayload::ModelCallCompleted {
                        usage: response_json,
                    },
                },
            });
            Some(body.map(|body| logged(seq, Some(turn), at, body)))
        }
        Fact::Intent(FactIntent {
            turn,
            call_id,
            tool,
            target,
        }) => {
            let input = match target {
                IntentTarget::Nested { input, .. } => match input {
                    Value::Inline(v) => Some(v.as_ref()),
                    _ => None,
                },
                IntentTarget::ToolUse(_) => None,
            };
            let body = raw(&DerivedEvent {
                source: "agent",
                event: DerivedInner {
                    kind: "tool.call",
                    payload: DerivedPayload::ToolCall {
                        call_id,
                        tool,
                        arguments: input,
                    },
                },
            });
            Some(body.map(|body| logged(seq, turn.as_deref(), at, body)))
        }
        Fact::EffectResult(FactEffectResult { call_id, output }) => {
            let output_value = match output {
                Value::Inline(v) => v,
                _ => return None,
            };
            let body = raw(&DerivedEvent {
                source: "agent",
                event: DerivedInner {
                    kind: "tool.result",
                    payload: DerivedPayload::ToolResult {
                        call_id,
                        result: output_value,
                    },
                },
            });
            Some(body.map(|body| logged(seq, None, at, body)))
        }
        Fact::Marker(Marker::Status {
            turn,
            status: TurnStatus::Finished { last, outcome, .. },
        }) => {
            let status_str = match outcome {
                FactOutcome::Completed => "completed",
                FactOutcome::Failed => "failed",
                FactOutcome::Cancelled => "cancelled",
            };
            let event_seq = *last;
            let body = raw(&DerivedEvent {
                source: "agent",
                event: DerivedInner {
                    kind: "run.completed",
                    payload: DerivedPayload::RunCompleted {
                        request_id: turn,
                        status: status_str,
                    },
                },
            });
            Some(body.map(|body| logged(event_seq, Some(turn), at, body)))
        }
        _ => None,
    }
}

impl GateLog {
    pub async fn page(&self, after: u64, limit: usize) -> Result<LogPage, StoreError> {
        self.paged(None, after, limit, None).await
    }

    pub async fn page_bounded(
        &self,
        after: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<LogPage, StoreError> {
        self.paged(None, after, limit, Some(max_bytes)).await
    }

    pub async fn turn_page(
        &self,
        request_id: &str,
        after: u64,
        limit: usize,
    ) -> Result<LogPage, StoreError> {
        self.paged(Some(request_id), after, limit, None).await
    }

    pub async fn turn_page_bounded(
        &self,
        request_id: &str,
        after: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<LogPage, StoreError> {
        self.paged(Some(request_id), after, limit, Some(max_bytes))
            .await
    }

    async fn paged(
        &self,
        request_id: Option<&str>,
        after: u64,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> Result<LogPage, StoreError> {
        let wanted = request_id.map(str::to_owned);
        self.facts
            .visit_sequenced(move |iter| {
                let mut events = Vec::new();
                let mut bytes = 0usize;
                let mut has_more = false;
                for (seq, fact) in iter {
                    let Some(result) = derive_event(seq, fact) else {
                        continue;
                    };
                    let event = match result {
                        Ok(event) => event,
                        Err(_) => continue,
                    };
                    if event.seq <= after {
                        continue;
                    }
                    if let Some(ref wanted) = wanted {
                        if event.request_id.as_deref() != Some(wanted.as_str()) {
                            continue;
                        }
                    }
                    let size = event.event.get().len();
                    if events.len() == limit
                        || max_bytes
                            .is_some_and(|max| !events.is_empty() && bytes + size > max)
                    {
                        has_more = true;
                        break;
                    }
                    bytes += size;
                    events.push(event);
                }
                let next_cursor = events.last().map_or(after, |e| e.seq);
                LogPage {
                    events,
                    next_cursor,
                    has_more,
                }
            })
            .await
    }
}

impl TurnLog for GateLog {
    fn turn<'a>(&'a self, request_id: &'a str) -> Logged<'a, Option<TurnRecord>> {
        let id = request_id.to_owned();
        Box::pin(async move {
            self.state().await?
                .run(move |state| {
                    Box::pin(
                        async move { state.position(&id).map(|index| state.turns[index].clone()) },
                    )
                })
                .await
                .map_err(stopped)
        })
    }

    fn pending(&self) -> Logged<'_, Vec<TurnRecord>> {
        Box::pin(async move {
            self.state().await?
                .run(|state| {
                    Box::pin(async move {
                        state
                            .turns
                            .iter()
                            .filter(|record| !record.state.is_terminal())
                            .cloned()
                            .collect()
                    })
                })
                .await
                .map_err(stopped)
        })
    }

    fn start<'a>(&'a self, request_id: &'a str) -> Logged<'a, Option<Started>> {
        let id = request_id.to_owned();
        Box::pin(async move {
            self.state().await?
                .run(move |state| Box::pin(async move { state.started(&id).await }))
                .await
                .map_err(stopped)?
        })
    }

    fn finish<'a>(
        &'a self,
        request_id: &'a str,
        state: TurnState,
        fields: &'a Map<String, Json>,
    ) -> Logged<'a, Option<(TurnRecord, LoggedEvent)>> {
        let id = request_id.to_owned();
        let fields = fields.clone();
        Box::pin(async move {
            self.state().await?
                .run(move |held| Box::pin(async move { held.finished(&id, state, &fields).await }))
                .await
                .map_err(stopped)?
        })
    }

    fn cancel<'a>(
        &'a self,
        request_id: &'a str,
        fields: &'a Map<String, Json>,
    ) -> Logged<'a, Answered> {
        let id = request_id.to_owned();
        let fields = fields.clone();
        Box::pin(async move {
            self.state().await?
                .run(move |state| Box::pin(async move { state.cancelled(&id, &fields).await }))
                .await
                .map_err(stopped)?
        })
    }

    fn withdraw_steered<'a>(
        &'a self,
        request_id: &'a str,
        digest: &'a str,
    ) -> Logged<'a, Option<(TurnRecord, LoggedEvent)>> {
        let id = request_id.to_owned();
        let digest = digest.to_owned();
        Box::pin(async move {
            self.state().await?
                .run(move |state| Box::pin(async move { state.withdrawn(&id, &digest).await }))
                .await
                .map_err(stopped)?
        })
    }
}

#[derive(Clone)]
pub struct GateTurns {
    log: Arc<GateLog>,
}

fn turn_error(error: StoreError) -> NanocodeError {
    NanocodeError::Backend {
        backend: "gate log",
        source: Arc::new(error),
    }
}

impl GateTurns {
    pub async fn open(facts: Arc<GateFactLog>, session_id: &str) -> Result<Self, StoreError> {
        Ok(Self {
            log: Arc::new(GateLog::open(facts, session_id).await?),
        })
    }

    #[must_use]
    pub fn log(&self) -> &GateLog {
        &self.log
    }

    pub async fn interrupted(&self) -> Result<Vec<(String, Prompt)>, StoreError> {
        Ok(TurnLog::pending(&*self.log)
            .await?
            .into_iter()
            .filter(|record| record.state == TurnState::Running)
            .filter_map(|record| record.prompt.map(|prompt| (record.request_id, prompt)))
            .collect())
    }
}

async fn admitted(
    log: &GateLog,
    request_id: String,
    prompt: Prompt,
    start: bool,
) -> nanocode_agent_core::Result<TurnAdmission> {
    let submission = Submission {
        request_id,
        prompt,
        hand: None,
        metadata: raw(&Map::new()).map_err(turn_error)?,
    };
    match log.submit(&submission).await.map_err(turn_error)? {
        Submitted::Accepted { .. } => {}
        Submitted::Existing(record) if record.state.is_terminal() => {
            return Ok(TurnAdmission::Finished);
        }
        Submitted::Existing(_) => {}
        Submitted::Conflict(_) => {
            return Err(NanocodeError::InvalidRequest(format!(
                "request ID `{}` was submitted before with a different prompt",
                submission.request_id
            )));
        }
        Submitted::TooLarge { bytes, limit } => {
            return Err(NanocodeError::InvalidRequest(format!(
                "the prompt takes {bytes} bytes, over the session log's {limit}"
            )));
        }
    }
    if start {
        TurnLog::start(log, &submission.request_id)
            .await
            .map_err(turn_error)?;
    }
    Ok(TurnAdmission::Run)
}

impl DurableTurns for GateTurns {
    fn begin(
        &self,
        request_id: String,
        prompt: Prompt,
    ) -> BackendFuture<nanocode_agent_core::Result<TurnAdmission>> {
        let log = Arc::clone(&self.log);
        Box::pin(async move { admitted(&log, request_id, prompt, true).await })
    }

    fn queue(
        &self,
        request_id: String,
        prompt: Prompt,
    ) -> BackendFuture<nanocode_agent_core::Result<TurnAdmission>> {
        let log = Arc::clone(&self.log);
        Box::pin(async move { admitted(&log, request_id, prompt, false).await })
    }

    fn routed(
        &self,
        request_id: String,
        started: bool,
    ) -> BackendFuture<nanocode_agent_core::Result<()>> {
        let log = Arc::clone(&self.log);
        Box::pin(async move {
            if started {
                return log.adopt(&request_id).await.map_err(turn_error);
            }
            let fields = Map::from_iter([("steered".to_owned(), Json::Bool(true))]);
            TurnLog::cancel(&*log, &request_id, &fields)
                .await
                .map(drop)
                .map_err(turn_error)
        })
    }

    fn end(
        &self,
        request_id: String,
        ending: TurnEnding,
    ) -> BackendFuture<nanocode_agent_core::Result<()>> {
        let log = Arc::clone(&self.log);
        Box::pin(async move {
            let (state, fields) = match ending {
                TurnEnding::Completed => (TurnState::Completed, Map::new()),
                TurnEnding::Cancelled => (
                    TurnState::Cancelled,
                    Map::from_iter([("cancelled".to_owned(), Json::Bool(true))]),
                ),
                TurnEnding::Failed(error) => (
                    TurnState::Failed,
                    Map::from_iter([("error".to_owned(), Json::String(error))]),
                ),
            };
            TurnLog::finish(&*log, &request_id, state, &fields)
                .await
                .map(drop)
                .map_err(turn_error)
        })
    }
}
