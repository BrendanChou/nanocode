//! The turn records a gate log names, folded once so a resumed session reads them from its fold
//! snapshot instead of decoding every turn's input again.
//!
//! A session host (the agent runtime's gate log) keeps a record of each recent turn: its prompt,
//! hand and metadata while it runs, and how it finished. It used to rebuild them on every open
//! from all the turn facts the live gates hold, which decodes every prompt a session ever took.
//! [TurnIndex] is that rebuild as a fold over the facts, so it can stop and resume: a fold
//! snapshot carries the index through its live gates ([SnapshotTurns]), and a reopened session
//! applies only the gates after it.

use nanocode_durability_core::{
    Fact, Input, InputKind, Marker, Outcome as FactOutcome, StoredFact, TurnStatus, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// One turn a session host keeps a record of.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IndexedTurn {
    pub request_id: String,
    pub prompt: Box<RawValue>,
    pub metadata: Box<RawValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hand: Option<String>,
    pub first_seq: u64,
    /// How the turn finished; none while it runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<FactOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The turns a session host keeps, and the event sequence its turn facts reach.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct TurnIndex {
    pub turns: Vec<IndexedTurn>,
    pub seq: u64,
}

impl TurnIndex {
    /// Folds one fact in. A prompt opens a turn once (a prompt for a turn it holds is ignored); a
    /// finished status closes it and retires the oldest closed turns past window; an interrupted
    /// status notes it. Every other fact leaves the index as it is.
    pub fn apply(&mut self, fact: &StoredFact, window: Option<u64>) {
        match fact {
            Fact::Input(Input {
                turn,
                kind: InputKind::Prompt,
                value: Value::Inline(value),
                metadata: Value::Inline(metadata),
                hand,
                first,
                ..
            }) => {
                if self.turns.iter().any(|held| held.request_id == *turn) {
                    return;
                }
                let first_seq = first.unwrap_or(self.seq + 1);
                self.seq = self.seq.max(first_seq);
                self.turns.push(IndexedTurn {
                    request_id: turn.clone(),
                    prompt: value.clone(),
                    metadata: metadata.clone(),
                    hand: hand.clone(),
                    first_seq,
                    outcome: None,
                    note: None,
                    last_seq: None,
                    error: None,
                });
            }
            Fact::Marker(Marker::Status { turn, status }) => {
                let Some(held) = self.turns.iter_mut().find(|held| held.request_id == *turn) else {
                    return;
                };
                match status {
                    TurnStatus::Finished { outcome, result, .. } => {
                        self.seq += 1;
                        held.outcome = Some(*outcome);
                        held.note = None;
                        held.last_seq = Some(self.seq);
                        held.error = finished_error(result);
                        self.retire(window);
                    }
                    TurnStatus::Interrupted { note } => held.note = Some(note.clone()),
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

    fn retire(&mut self, window: Option<u64>) {
        let Some(window) = window else {
            return;
        };
        let closed = self
            .turns
            .iter()
            .filter(|turn| turn.outcome.is_some())
            .count() as u64;
        let mut retired = closed.saturating_sub(window);
        self.turns.retain(|turn| {
            let retire = retired > 0 && turn.outcome.is_some();
            retired -= u64::from(retire);
            !retire
        });
    }

    /// The index as JSON, so two indexes compare by what they hold.
    #[must_use]
    pub fn digest(&self) -> String {
        serde_json::to_string(self).expect("a turn index serializes")
    }
}

fn finished_error(result: &RawValue) -> Option<String> {
    #[derive(Deserialize)]
    struct ErrorField {
        error: Option<String>,
    }
    serde_json::from_str::<ErrorField>(result.get())
        .ok()
        .and_then(|field| field.error)
        .filter(|error| !error.is_empty())
}

/// Where a walk of the live gates' turn facts stands between two entries: the turn the last
/// input named, the prompt that opened it, and whether a summary skips the entries after it.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct TurnCursor {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) turn: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) started: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) summarized: bool,
}

/// A turn index through the first entries of a live context, as a fold snapshot carries it.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct SnapshotTurns {
    /// The window the index retired closed turns by.
    pub(crate) window: Option<u64>,
    /// The sequence of the live context's first gate: a compaction starts a new one.
    pub(crate) first: u64,
    /// How many live entries the index covers.
    pub(crate) entries: u64,
    /// Where the last covered entry sits (gate sequence and entry index).
    pub(crate) last: Option<(u64, u64)>,
    pub(crate) cursor: TurnCursor,
    pub(crate) index: TurnIndex,
}
