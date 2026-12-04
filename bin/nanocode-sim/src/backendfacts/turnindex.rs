//! Sessions whose fold snapshots carry the turn index (nanocode_gates::TurnIndex): each epoch
//! reopens the session from its last snapshot, reads its turns (which the gates check against a
//! fold of every turn fact, as nanocode-sim's main asks them to), writes more turns and seals a
//! snapshot that walks the index on over them.

use std::sync::Arc;

use nanocode_durability_core::{
    DurableFold, Fact, FactLog, FoldError, Folded, Input, InputKind, Marker, ModelOut, Outcome,
    OwnedFact, Seen, TurnStatus, commit_fact, fold_facts,
};
use nanocode_gatelog::{
    AtRisk, Codec, Dictionary, GateStore, Level, MemoryGates, Session, ThinkingRetention,
};
use nanocode_gates::{GateConfig, GateFacts, Messages, Policy, Tools, Window};
use nanocode_tool_host::effects::EffectClass;
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_json::value::RawValue;

use crate::executor::{Clock, Executor, Task};
use crate::rng::{FNV_OFFSET, Rng, fnv};

const SCOPE: &str = "backend-facts-turn-index";
const SESSION: &str = "turn-index";
const MOST_EPOCHS: u64 = 4;
const FEWEST_TURNS: u64 = 2;
const MOST_TURNS: u64 = 5;
const MOST_WINDOW: u64 = 3;
const PROMPT_BYTES: usize = 3 * 1024;
const WORD_BYTES: usize = 48;
const LETTERS: u64 = 26;

#[derive(Default, Serialize, Deserialize)]
struct Count {
    facts: u64,
}

impl DurableFold for Count {
    const FAMILY: &'static str = "turn-index-count";
    const FORMAT: u32 = 1;
    type Decision = serde_json::Value;

    fn apply(&mut self, _seq: u64, _fact: Seen<'_, Self::Decision>) -> Result<(), FoldError> {
        self.facts += 1;
        Ok(())
    }

    fn request(&self) -> Result<Vec<u8>, FoldError> {
        Ok(self.facts.to_le_bytes().to_vec())
    }
}

struct Plain;

impl Tools for Plain {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::None
    }
}

fn config(store: Arc<MemoryGates>, window: u64) -> GateConfig {
    GateConfig {
        store,
        policy: Policy {
            codec: Codec::Zstd {
                level: Level::new(1).expect("level 1 is a gate codec level"),
                dictionary: Dictionary::NONE,
            },
            at_risk: AtRisk::default(),
            seen: Window::Turns(window),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(Messages::new(Vec::new())),
        tools: Arc::new(Plain),
        workspace: None,
    }
}

fn raw(value: &serde_json::Value) -> Box<RawValue> {
    serde_json::value::to_raw_value(value).expect("a JSON value encodes")
}

fn turn_facts(
    turn: &str,
    text: &str,
    first: Option<u64>,
    outcome: Outcome,
) -> Vec<OwnedFact<serde_json::Value>> {
    let status = |status| {
        Fact::Marker(Marker::Status {
            turn: turn.to_owned(),
            status,
        })
    };
    vec![
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Prompt,
            value: raw(&json!({ "instruction": text })),
            metadata: raw(&json!({ "turn": turn })),
            hand: None,
            first,
            session_id: None,
            item_id: None,
        }),
        status(TurnStatus::Running),
        Fact::ModelOut(ModelOut {
            turn: turn.to_owned(),
            response: raw(
                &json!({"id": format!("msg_{turn}"), "type": "message", "role": "assistant", "model": "m", "stop_reason": "end_turn", "usage": {"input_tokens": 100, "output_tokens": 4}, "content": [{"type": "text", "text": "done"}]}),
            ),
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
        status(TurnStatus::Finished {
            last: 0,
            outcome,
            result: raw(&json!(null)),
            cost_usd: None,
        }),
    ]
}

async fn epoch(
    gates: &Arc<MemoryGates>,
    window: u64,
    turns: &[(String, Option<u64>, Outcome)],
    text: &str,
) -> Result<String, String> {
    let facts = GateFacts::new(config(Arc::clone(gates), window));
    let log = facts.log(SESSION);
    let mut folded: Folded<Count> = fold_facts(&*log)
        .await
        .map_err(|error| format!("fold the turn index session: {error}"))?;
    let index = log
        .turn_index()
        .await
        .map_err(|error| format!("read the turn index session's turns: {error}"))?;
    for (turn, first, outcome) in turns {
        for fact in turn_facts(turn, text, *first, *outcome) {
            folded = commit_fact(&*log, folded, fact)
                .await
                .map_err(|error| format!("write turn {turn}: {error}"))?
                .0;
        }
    }
    let snapshot = folded
        .snapshot()
        .map_err(|error| format!("snapshot the turn index session: {error}"))?;
    log.persist(snapshot)
        .await
        .map_err(|error| format!("seal the turn index session: {error}"))?;
    Ok(index.digest())
}

fn in_seed<T>(
    seed: u64,
    clock: &Arc<Clock>,
    work: impl std::future::Future<Output = T>,
) -> Result<T, String> {
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = std::cell::RefCell::new(None);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(work.await));
    });
    executor.run(vec![task], None);
    out.into_inner()
        .ok_or_else(|| "the turn index session never finished".to_owned())
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    let mut rng = Rng::derive(seed, SCOPE);
    let window = 1 + rng.below(MOST_WINDOW);
    let epochs = 2 + rng.below(MOST_EPOCHS - 1);
    let word: String = (0..WORD_BYTES)
        .map(|_| char::from(b'a' + rng.below(LETTERS) as u8))
        .collect();
    let text = word.repeat(PROMPT_BYTES / WORD_BYTES);
    let clock = Clock::new();
    crate::host::entered(seed, &clock, || {
        let gates = Arc::new(MemoryGates::new());
        let mut digest = FNV_OFFSET;
        let mut read = 0_u64;
        let mut next = 0_u64;
        for _ in 0..epochs {
            let count = FEWEST_TURNS + rng.below(MOST_TURNS + 1 - FEWEST_TURNS);
            let turns: Vec<(String, Option<u64>, Outcome)> = (0..count)
                .map(|_| {
                    let repeat = next > 0 && rng.below(5) == 0;
                    let id = if repeat { rng.below(next) } else { next };
                    next += u64::from(!repeat);
                    let first = (rng.below(3) != 0).then(|| 1 + 3 * id + rng.below(2));
                    let outcome = match rng.below(6) {
                        0 => Outcome::Failed,
                        1 => Outcome::Cancelled,
                        _ => Outcome::Completed,
                    };
                    (format!("turn-{id}"), first, outcome)
                })
                .collect();
            let sealed = in_seed(seed, &clock, async {
                gates
                    .snapshot(&Session::new(SESSION))
                    .await
                    .map_err(|error| error.to_string())
            })??
            .is_some()
                && !nanocode_gatelog::sim::written_snapshot_unread();
            let used = nanocode_gates::sim::turn_index_uses();
            let index = in_seed(seed, &clock, epoch(&gates, window, &turns, &text))??;
            if sealed && nanocode_gates::sim::turn_index_uses() == used {
                return Err(format!(
                    "gates_turn_index_unused: a session reopened from its fold snapshot (window {window}) read its turns without the snapshot's turn index"
                ));
            }
            read += u64::from(sealed);
            digest = fnv(digest, index.as_bytes());
        }
        Ok(fnv(digest, &read.to_le_bytes()))
    })
}
