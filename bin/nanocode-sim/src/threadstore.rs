use std::{collections::BTreeMap, collections::BTreeSet, fmt::Debug, ops::Range, sync::Arc};

use nanocode_agent::gate_log::{GateLog, SyncTurnFacts, TurnFacts};
use nanocode_agent::session_log::{Submission, Submitted, TurnRecord, TurnState};
use nanocode_agent::turn_log::TurnLog;
use nanocode_agent::input::Prompt;
use nanocode_gatelog::{AtRisk, Codec, MemoryGates, Session, ThinkingRetention};
use nanocode_gates::{Extract, Extracted, GateConfig, GateFactLog, Intended, Policy, SharedGates, Tools, Window};
use nanocode_tool_host::effects::EffectClass;
use serde_json::{Map, json, value::RawValue};

use crate::rng::Rng;
use crate::threadscope::{ThreadScopeStats, World, driven, flag};

const OPS: Range<u64> = 40..160;
const TURNS: u64 = 6;
const REOPEN_PPM: u64 = 60_000;

struct MinimalExtract;

impl Extract for MinimalExtract {
    fn blocks(&self, _: &RawValue) -> Result<Extracted, String> {
        Ok(Extracted {
            blocks: Vec::new(),
            cost: 0,
            retrievable: false,
        })
    }
    fn response(&self, _: &[nanocode_gatelog::Block]) -> Result<Box<RawValue>, String> {
        serde_json::value::to_raw_value(&json!({})).map_err(|e| e.to_string())
    }
    fn intended(&self, _: &[nanocode_gatelog::Block], _: usize) -> Option<Intended> {
        None
    }
}

struct MinimalTools;

impl Tools for MinimalTools {
    fn effect(&self, _: &str) -> EffectClass {
        EffectClass::None
    }
}

fn make_config(store: Arc<MemoryGates>) -> Arc<GateConfig> {
    Arc::new(GateConfig {
        store: store as SharedGates,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk::default(),
            seen: Window::Turns(10),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(MinimalExtract),
        tools: Arc::new(MinimalTools),
        workspace: None,
    })
}

fn make_submission(id: &str, rng: &mut Rng) -> Submission {
    Submission {
        request_id: id.to_owned(),
        prompt: Prompt::new(format!("prompt {}", rng.below(3))),
        hand: None,
        metadata: serde_json::value::to_raw_value(&json!(null)).expect("null"),
    }
}

/// In-memory oracle tracking expected per-turn stored values.
/// Models what peek (turn read), records (pending), and commit
/// (finish/cancel) should return for each turn at every point.
#[derive(Clone, Default)]
struct Oracle {
    states: BTreeMap<String, TurnState>,
}

impl Oracle {
    fn submit(&mut self, id: &str) {
        self.states.entry(id.to_owned()).or_insert(TurnState::Queued);
    }

    fn start(&mut self, id: &str) {
        if let Some(s) = self.states.get_mut(id) {
            if !s.is_terminal() {
                *s = TurnState::Running;
            }
        }
    }

    fn finish(&mut self, id: &str, state: TurnState) {
        if let Some(s) = self.states.get_mut(id) {
            if !s.is_terminal() {
                *s = state;
            }
        }
    }

    fn cancel(&mut self, id: &str) {
        if let Some(s) = self.states.get_mut(id) {
            if matches!(s, TurnState::Queued) {
                *s = TurnState::Cancelled;
            }
        }
    }

    fn expected(&self, id: &str) -> Option<TurnState> {
        self.states.get(id).copied()
    }

    fn pending_ids(&self) -> BTreeSet<String> {
        self.states
            .iter()
            .filter(|(_, s)| !s.is_terminal())
            .map(|(id, _)| id.clone())
            .collect()
    }
}

struct Sides {
    log: GateLog,
    store: Arc<MemoryGates>,
    oracle: Oracle,
    _sync: Arc<SyncTurnFacts>,
}

fn open(store: Arc<MemoryGates>) -> Sides {
    let config = make_config(Arc::clone(&store));
    let facts = Arc::new(GateFactLog::new(config, Session::new("store-sim")));
    let sync_store = SyncTurnFacts::new();
    let log = GateLog::new_sync(facts, sync_store.clone() as Arc<dyn TurnFacts>);
    Sides {
        log,
        store,
        oracle: Oracle::default(),
        _sync: sync_store,
    }
}

fn reopened(world: &World, sides: Sides) -> Option<Sides> {
    // Flush: verify pending is consistent before reopen.
    let pending = driven(world, "a pre-reopen pending", sides.log.pending());
    if let Some(Ok(pending)) = &pending {
        let actual: BTreeSet<_> = pending.iter().map(|r| r.request_id.clone()).collect();
        let expected = sides.oracle.pending_ids();
        if actual != expected {
            flag(
                &world.wrong,
                format!(
                    "store: before reopen pending is {actual:?} but oracle says {expected:?}"
                ),
            );
            return None;
        }
    }
    let store = sides.store;
    drop(sides.log);
    drop(sides._sync);
    // A fresh sync GateLog starts with clean state.
    Some(open(store))
}

fn op(
    rng: &mut Rng,
    world: &World,
    sides: &mut Sides,
    step: u64,
) -> Option<()> {
    let turn = format!("t{}", rng.below(TURNS));
    let fields = Map::new();
    match rng.below(8) {
        0 | 1 => {
            let already = sides.oracle.expected(&turn).is_some();
            sides.oracle.submit(&turn);
            let result = driven(world, "a submit", sides.log.submit(&make_submission(&turn, rng)));
            match result {
                Some(Ok(Submitted::Accepted { .. })) if already => {
                    flag(
                        &world.wrong,
                        format!("store: step {step} submit {turn} accepted but already tracked"),
                    );
                    return None;
                }
                Some(Ok(Submitted::Existing(_))) if !already => {
                    flag(
                        &world.wrong,
                        format!("store: step {step} submit {turn} existing but not tracked"),
                    );
                    return None;
                }
                Some(Err(error)) => {
                    flag(
                        &world.wrong,
                        format!("store: step {step} submit {turn} failed: {error}"),
                    );
                    return None;
                }
                _ => {}
            }
        }
        2 | 3 => {
            sides.oracle.start(&turn);
            let _result = driven(world, "a start", sides.log.start(&turn));
        }
        4 => {
            let state = if rng.chance(500_000) {
                TurnState::Completed
            } else {
                TurnState::Failed
            };
            sides.oracle.finish(&turn, state);
            let _result = driven(world, "a finish", sides.log.finish(&turn, state, &fields));
        }
        5 => {
            sides.oracle.cancel(&turn);
            let _result = driven(world, "a cancel", sides.log.cancel(&turn, &fields));
        }
        6 => {
            // Explicit turn read with oracle comparison.
            let record = driven(world, "a turn read", sides.log.turn(&turn));
            let actual_state = record.and_then(|r| r.ok()).flatten().map(|r| r.state);
            let expected = sides.oracle.expected(&turn);
            if actual_state != expected {
                flag(
                    &world.wrong,
                    format!(
                        "store: step {step} turn {turn} has state {actual_state:?} but oracle says {expected:?}"
                    ),
                );
                return None;
            }
        }
        _ => {
            // Pending set comparison.
            let pending = driven(world, "a pending read", sides.log.pending());
            if let Some(Ok(pending)) = &pending {
                let actual: BTreeSet<_> = pending.iter().map(|r| r.request_id.clone()).collect();
                let expected = sides.oracle.pending_ids();
                if actual != expected {
                    flag(
                        &world.wrong,
                        format!(
                            "store: step {step} pending is {actual:?} but oracle says {expected:?}"
                        ),
                    );
                    return None;
                }
                // Verify no terminal turns appear in pending.
                for rec in pending {
                    if rec.state.is_terminal() {
                        flag(
                            &world.wrong,
                            format!(
                                "store: step {step} turn {} is terminal ({:?}) but in pending",
                                rec.request_id, rec.state
                            ),
                        );
                        return None;
                    }
                }
            }
        }
    }
    Some(())
}

/// Full oracle comparison: verify every turn's stored value and the pending set.
fn compared(world: &World, sides: &Sides, step: u64) {
    for idx in 0..TURNS {
        let turn = format!("t{idx}");
        let record = driven(world, "a turn read", sides.log.turn(&turn));
        let actual_state = record.and_then(|r| r.ok()).flatten().map(|r| r.state);
        let expected = sides.oracle.expected(&turn);
        if actual_state != expected {
            flag(
                &world.wrong,
                format!(
                    "store: after step {step} turn {turn} has state {actual_state:?} but oracle says {expected:?}"
                ),
            );
            return;
        }
    }

    let pending = driven(world, "a pending read", sides.log.pending());
    if let Some(Ok(pending)) = &pending {
        let actual: BTreeSet<_> = pending.iter().map(|r| r.request_id.clone()).collect();
        let expected = sides.oracle.pending_ids();
        if actual != expected {
            flag(
                &world.wrong,
                format!(
                    "store: after step {step} pending is {actual:?} but oracle says {expected:?}"
                ),
            );
        }
    }
}

pub(crate) fn run(rng: &mut Rng, world: &World, stats: &mut ThreadScopeStats) {
    let store = Arc::new(MemoryGates::new());
    let mut generation = 0;
    let mut sides = open(store);
    for step in 0..rng.range(OPS.start, OPS.end) {
        if rng.chance(REOPEN_PPM) {
            generation += 1;
            stats.store_reopens += 1;
            let Some(next) = reopened(world, sides) else {
                return;
            };
            sides = next;
            continue;
        }
        stats.store_ops += 1;
        if op(rng, world, &mut sides, step).is_none() {
            return;
        }
        compared(world, &sides, step);
        if world.wrong.read(Option::is_some) {
            return;
        }
    }
}

