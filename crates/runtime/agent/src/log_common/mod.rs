#[cfg(feature = "full")]
use nanocode_subagents::{AgentUpdate, ScopedAgentUpdate};
#[cfg(not(nanocode_gates_only))]
use nanocode_tool_host::ToolInput;
#[cfg(not(nanocode_gates_only))]
use nanocode_turnlog::{Outcome, Phase, Turn};
use nanocode_turnlog::Unfit;
use serde::Serialize;
#[cfg(not(nanocode_gates_only))]
use serde_json::{Map, Value};
use serde_json::value::RawValue;

#[cfg(not(nanocode_gates_only))]
use crate::{
    SessionEvent,
    durability::{
        StoreRecord,
        facts::{Decision, Fact, Marker, Outcome as FactOutcome, StoredFact},
    },
    events::AgentEventKind,
    input::Prompt,
    session_log::{TurnRetry, TurnState},
    stored_event::Stored,
};
use crate::{
    durability::StoreError,
    session_log::{LoggedEvent, TurnRecord},
    turn_inbox::Envelope,
    turn_log::Recording,
};

#[cfg(not(nanocode_gates_only))]
pub(crate) mod shared;

#[cfg(not(nanocode_gates_only))]
pub(crate) const TOOLS_MARK: &str = "$nanocode_tools";
#[cfg(not(nanocode_gates_only))]
pub(crate) const STORED_MARK: &str = "$nanocode_stored";

#[cfg(not(nanocode_gates_only))]
#[derive(Serialize)]
pub(crate) struct Lifecycle<'a> {
    #[serde(rename = "type")]
    pub(crate) kind: &'static str,
    pub(crate) request_id: &'a str,
}

#[cfg(not(nanocode_gates_only))]
#[derive(Serialize)]
pub(crate) struct Finished<'a> {
    #[serde(rename = "type")]
    pub(crate) kind: &'static str,
    pub(crate) request_id: &'a str,
    pub(crate) status: &'static str,
    #[serde(flatten)]
    pub(crate) fields: &'a Map<String, Value>,
}

#[cfg(not(nanocode_gates_only))]
#[derive(Serialize)]
pub(crate) struct Retrying<'a> {
    #[serde(rename = "type")]
    pub(crate) tag: &'static str,
    pub(crate) request_id: &'a str,
    pub(crate) error: &'a str,
    pub(crate) kind: &'a str,
    pub(crate) attempts: u64,
    pub(crate) retry_at: u64,
}

fn encoding(error: serde_json::Error) -> StoreError {
    StoreError::NotCommitted(format!("encode turn log record: {error}"))
}

pub(crate) fn raw(value: &impl Serialize) -> Result<Box<RawValue>, StoreError> {
    serde_json::value::to_raw_value(value).map_err(encoding)
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn invalid(detail: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(format!("turn log state is invalid: {detail}"))
}

#[cfg(not(nanocode_gates_only))]
pub(crate) const fn outcome(state: TurnState) -> Option<Outcome> {
    match state {
        TurnState::Cancelled => Some(Outcome::Cancelled),
        TurnState::Completed => Some(Outcome::Completed),
        TurnState::Failed => Some(Outcome::Failed),
        TurnState::Queued | TurnState::Running => None,
    }
}

#[cfg(not(nanocode_gates_only))]
fn telemetry(event: &SessionEvent) -> bool {
    let kind = match event {
        SessionEvent::Agent { event, .. } => event.kind,
        #[cfg(feature = "full")]
        SessionEvent::Subagent(ScopedAgentUpdate {
            update: AgentUpdate::Event { event, .. },
            ..
        }) => event.kind,
        #[cfg(feature = "full")]
        SessionEvent::Subagent(_) => return false,
    };
    matches!(
        kind,
        AgentEventKind::ApiEvent
            | AgentEventKind::ModelAttemptFailed
            | AgentEventKind::ModelAttemptRetrying
            | AgentEventKind::ModelAttemptStarted
            | AgentEventKind::ModelCallCompleted
            | AgentEventKind::ModelCallStarted
            | AgentEventKind::ModelConnectionCompleted
            | AgentEventKind::ModelConnectionFailed
            | AgentEventKind::ModelConnectionStarted
            | AgentEventKind::ModelWarmupCompleted
            | AgentEventKind::ModelWarmupFailed
            | AgentEventKind::ModelWarmupStarted
    )
}

#[cfg(not(nanocode_gates_only))]
fn retry_of(retry: Option<&nanocode_turnlog::Retry>) -> Option<TurnRetry> {
    retry.map(|retry| TurnRetry {
        attempts: retry.attempts,
        error: retry.error.clone(),
        kind: retry.kind.clone(),
        retry_at: retry.retry_at,
    })
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn record_of(turn: &Turn) -> Result<TurnRecord, StoreError> {
    let prompt = || {
        serde_json::from_str::<Prompt>(turn.prompt.get())
            .map(Some)
            .map_err(|error| invalid(format!("prompt of turn {}: {error}", turn.id)))
    };
    let (state, prompt, cancel_requested, note, last_seq, result, retry) = match &turn.phase {
        Phase::Queued { retry } => (
            TurnState::Queued,
            prompt()?,
            false,
            None,
            None,
            None,
            retry_of(retry.as_ref()),
        ),
        Phase::Running {
            cancelling,
            note,
            retry,
        } => (
            TurnState::Running,
            prompt()?,
            *cancelling,
            note.clone(),
            None,
            None,
            retry_of(retry.as_ref()),
        ),
        Phase::Finished {
            last,
            outcome,
            result,
        } => (
            match outcome {
                Outcome::Cancelled => TurnState::Cancelled,
                Outcome::Completed => TurnState::Completed,
                Outcome::Failed => TurnState::Failed,
            },
            None,
            false,
            None,
            Some(*last),
            Some(result.clone()),
            None,
        ),
    };
    Ok(TurnRecord {
        request_id: turn.id.clone(),
        state,
        digest: turn.digest.clone(),
        prompt,
        hand: turn.hand.clone(),
        metadata: turn.metadata.clone(),
        cancel_requested,
        note,
        first_seq: turn.first,
        last_seq,
        result,
        retry,
    })
}

pub(crate) fn logged(
    seq: u64,
    request_id: Option<&str>,
    at: u64,
    event: Box<RawValue>,
) -> LoggedEvent {
    LoggedEvent {
        seq,
        request_id: request_id.map(str::to_owned),
        created_at: at,
        event,
    }
}

#[cfg(not(nanocode_gates_only))]
pub(crate) const fn fact_outcome(outcome: Outcome) -> FactOutcome {
    match outcome {
        Outcome::Cancelled => FactOutcome::Cancelled,
        Outcome::Completed => FactOutcome::Completed,
        Outcome::Failed => FactOutcome::Failed,
    }
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn stored_key(state: &str, key: &str) -> String {
    format!("{state}
{key}")
}

#[cfg(not(nanocode_gates_only))]
pub(crate) type Encoded = Vec<(Option<Box<RawValue>>, Box<RawValue>, Option<String>)>;

#[cfg(not(nanocode_gates_only))]
pub(crate) fn encoded(recording: &Recording<'_>) -> Result<Encoded, String> {
    let mut encoded = Vec::with_capacity(recording.events.len());
    for (event, request_id) in recording.events.iter().zip(recording.request_ids) {
        let stored = if telemetry(event) {
            None
        } else {
            Some(
                serde_json::value::to_raw_value(&Stored {
                    event,
                    compact: None,
                })
                .map_err(|error| format!("encode agent event: {error}"))?,
            )
        };
        let live = serde_json::value::to_raw_value(&Envelope {
            event,
            annotation: recording.annotation,
        })
        .map_err(|error| format!("encode agent event: {error}"))?;
        encoded.push((stored, live, request_id.clone()));
    }
    Ok(encoded)
}

pub(crate) fn encoded_live(
    recording: &Recording<'_>,
) -> Result<Vec<(Box<RawValue>, Option<String>)>, String> {
    let mut encoded = Vec::with_capacity(recording.events.len());
    for (event, request_id) in recording.events.iter().zip(recording.request_ids) {
        let live = serde_json::value::to_raw_value(&Envelope {
            event,
            annotation: recording.annotation,
        })
        .map_err(|error| format!("encode agent event: {error}"))?;
        encoded.push((live, request_id.clone()));
    }
    Ok(encoded)
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn tool_input(input: &ToolInput) -> Result<Box<RawValue>, StoreError> {
    match input {
        ToolInput::Function(input) => Ok(input.clone()),
        ToolInput::SharedFunction(input) => Ok(input.to_raw()),
        ToolInput::Freeform(input) => raw(input),
    }
}

#[cfg(not(nanocode_gates_only))]
pub(crate) const UNKNOWN_OUTCOME: &str = "Tool execution interrupted by a host crash; outcome unknown. Do not assume it did not run or automatically repeat it.";

#[cfg(not(nanocode_gates_only))]
pub(crate) fn unknown_outcome() -> Result<Box<RawValue>, StoreError> {
    use nanocode_tool_host::ToolOutput;
    let wire = ToolOutput::error(UNKNOWN_OUTCOME)
        .into_wire()
        .map_err(|error| StoreError::NotCommitted(format!("encode an unknown outcome: {error}")))?;
    serde_json::value::to_raw_value(&wire)
        .map_err(|error| StoreError::NotCommitted(format!("encode an unknown outcome: {error}")))
}

#[cfg(not(nanocode_gates_only))]
#[derive(Clone)]
pub(crate) struct FactScope {
    pub(crate) state: String,
    pub(crate) turns: bool,
}

#[cfg(not(nanocode_gates_only))]
pub(crate) fn in_scope(scope: &FactScope, held: Option<&str>, fact: &StoredFact) -> bool {
    if crate::one_log::facts_sim::mutated(crate::one_log::facts_sim::Mutation::ScopeLeaks) {
        return true;
    }
    match held {
        Some(state) => state == scope.state,
        None => match fact {
            Fact::Marker(Marker::Blob { .. }) => true,
            Fact::Decision(Decision::Host { .. }) => false,
            _ => scope.turns,
        },
    }
}

#[cfg(not(nanocode_gates_only))]
#[derive(Clone, Copy)]
pub(crate) enum Owners {
    TurnOrNone,
    Turn,
}

#[cfg(not(nanocode_gates_only))]
#[derive(Clone, Debug)]
pub struct Exported {
    pub revision: u64,
    pub payload: String,
    pub records: Vec<StoreRecord>,
}

#[cfg(not(nanocode_gates_only))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Imported {
    Copied,
    Held,
}

#[derive(Debug)]
pub enum WakeError {
    Full { max: usize },
    Store(StoreError),
    Unfit(Unfit),
}

impl std::fmt::Display for WakeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full { max } => write!(
                formatter,
                "this session already holds its {max} wakes: disarm one or raise the policy's wakes_max"
            ),
            Self::Store(error) => error.fmt(formatter),
            Self::Unfit(unfit) => unfit.fmt(formatter),
        }
    }
}

impl std::error::Error for WakeError {}

impl From<StoreError> for WakeError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Heard {
    pub full: Vec<(String, u64)>,
    pub heard: Vec<(String, u64)>,
}

#[derive(Clone, Debug)]
pub enum Fire {
    Fired {
        event: LoggedEvent,
        next: Option<u64>,
        record: TurnRecord,
    },
    NotDue,
    Stale,
    Taken(TurnRecord),
}
