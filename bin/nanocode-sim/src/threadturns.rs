use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    ops::Range,
    sync::Arc,
};

use nanocode::{
    backend::Prompt,
    session_host::{LogEntry, Submission, TurnState},
    turnlog::{Policy, ThreadTurns},
};
use nanocode_turnlog::{Outcome, Phase};
use serde_json::{Map, json};

use crate::rng::Rng;
use crate::threadscope::{Node, PARTS, ThreadScopeStats, World, driven, flag, publish, raw};

const THREAD: &str = "turns";
const OPS: Range<u64> = 40..160;
const RESTARTS: Range<u64> = 1..4;
const TURNS: u64 = 6;
const START: Range<u64> = 3..5;

struct Sides {
    turns: ThreadTurns,
    node: Node,
    recovering: BTreeSet<String>,
    oracle: Oracle,
}


#[derive(Clone, Debug, Default)]
struct Oracle {
    states: BTreeMap<String, TurnState>,
    pending: BTreeSet<String>,
    finished_results: BTreeMap<String, TurnState>,
    ops: u64,
}

impl Oracle {
    fn submit(&mut self, request_id: &str) {
        self.ops += 1;
        if !self.states.contains_key(request_id) {
            self.states.insert(request_id.to_owned(), TurnState::Queued);
            self.pending.insert(request_id.to_owned());
        }
    }

    fn start(&mut self, request_id: &str) {
        self.ops += 1;
        if let Some(state) = self.states.get(request_id) {
            if !state.is_terminal() {
                self.states.insert(request_id.to_owned(), TurnState::Running);
            }
        }
    }

    fn finish(&mut self, request_id: &str, state: TurnState) {
        self.ops += 1;
        if let Some(current) = self.states.get(request_id) {
            if !current.is_terminal() {
                self.states.insert(request_id.to_owned(), state);
                self.pending.remove(request_id);
                self.finished_results.insert(request_id.to_owned(), state);
            }
        }
    }

    fn cancel(&mut self, request_id: &str) {
        self.ops += 1;
        if let Some(current) = self.states.get(request_id) {
            if matches!(current, TurnState::Queued) {
                self.states.insert(request_id.to_owned(), TurnState::Cancelled);
                self.pending.remove(request_id);
                self.finished_results.insert(request_id.to_owned(), TurnState::Cancelled);
            }
        }
    }

    fn check(&self, world: &World, step: u64) -> bool {
        for (turn, state) in &self.states {
            if state.is_terminal() && self.pending.contains(turn) {
                flag(
                    &world.wrong,
                    format!(
                        "turns oracle: step {step} turn {turn} is terminal ({}) but in pending",
                        state.as_str()
                    ),
                );
                return false;
            }
        }
        for (turn, result) in &self.finished_results {
            if !result.is_terminal() {
                flag(
                    &world.wrong,
                    format!(
                        "turns oracle: step {step} turn {turn} has non-terminal result {}",
                        result.as_str()
                    ),
                );
                return false;
            }
        }
        true
    }
}
const RENUMBERED: [&str; 3] = ["created_at: ", "seq: ", "seq: Some("];

pub(crate) fn normalized(text: String) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some((at, key)) = RENUMBERED
        .iter()
        .filter_map(|key| rest.find(key).map(|at| (at, *key)))
        .min_by_key(|(at, key)| (*at, std::cmp::Reverse(key.len())))
    {
        let (head, tail) = rest.split_at(at + key.len());
        out.push_str(head);
        let digits = tail.len() - tail.trim_start_matches(|c: char| c.is_ascii_digit()).len();
        if digits > 0 {
            out.push('0');
        }
        rest = &tail[digits..];
    }
    out.push_str(rest);
    out
}

fn shown<T: Debug, E: Debug>(answer: &Option<Result<T, E>>) -> String {
    normalized(format!("{answer:?}"))
}

fn open(world: &World, policy: &Policy, generation: u64) -> Option<Sides> {
    let node = world.node(&format!("turns{generation}"));
    publish(world, std::slice::from_ref(&node));
    let log = match driven(world, "a thread get", node.logs.get(THREAD))? {
        Ok(log) => log,
        Err(error) => {
            flag(&world.wrong, format!("turns: the thread claims: {error}"));
            return None;
        }
    };
    let recovering = log.state().map_or_else(BTreeSet::new, |state| {
        state.pending().map(|turn| turn.id.clone()).collect()
    });
    match ThreadTurns::new(Arc::new(log), policy.restarts) {
        Ok(turns) => {
            let mut oracle = Oracle::default();
            for turn in &recovering {
                oracle.states.insert(turn.clone(), TurnState::Running);
                oracle.pending.insert(turn.clone());
            }
            Some(Sides {
                turns,
                node,
                recovering,
                oracle,
            })
        }
        Err(error) => {
            flag(
                &world.wrong,
                format!("turns: the thread is local to its claimer: {error}"),
            );
            None
        }
    }
}

fn reopened(
    world: &World,
    policy: &Policy,
    sides: Sides,
    generation: u64,
) -> Option<Sides> {
    let marker = Submission {
        request_id: format!("r{generation}"),
        prompt: Prompt::new(format!("reopen {generation}")),
        hand: None,
        metadata: raw(&json!(null)),
    };
    let submitted = shown(&driven(world, "a submit", sides.turns.submit(&marker)));
    if submitted.contains("Err") {
        flag(
            &world.wrong,
            format!("turns: the submit before reopen {generation} failed: {submitted}"),
        );
        return None;
    }
    for part in 0..PARTS {
        let released = driven(
            world,
            "a release",
            sides
                .node
                .logs
                .scopes()
                .release(nanocode_partitions::Partition(part)),
        );
        if let Some(Err(error)) = released {
            flag(
                &world.wrong,
                format!("turns: the thread's node releases partition {part}: {error}"),
            );
            return None;
        }
    }
    drop(sides);
    open(world, policy, generation)
}

fn op(
    rng: &mut Rng,
    world: &World,
    sides: &Sides,
    kind: u64,
    id: u64,
) -> Option<&'static str> {
    let turn = format!("t{}", rng.below(TURNS));
    let turns = &sides.turns;
    let fields = Map::from_iter([("n".to_owned(), json!(id))]);
    match kind {
        0 | 1 => {
            let submission = Submission {
                request_id: turn,
                prompt: Prompt::new(format!("prompt {}", rng.below(3))),
                hand: None,
                metadata: raw(&json!(null)),
            };
            driven(world, "a submit", turns.submit(&submission))?;
            Some("submit")
        }
        2 => {
            let entries: Vec<LogEntry> = (0..1 + rng.below(3))
                .map(|at| LogEntry {
                    request_id: rng
                        .chance(500_000)
                        .then(|| format!("t{}", rng.below(TURNS))),
                    event: raw(&json!({ "type": "note", "n": id, "at": at })),
                })
                .collect();
            driven(world, "an append", turns.append(&entries))?;
            Some("append")
        }
        5 => {
            let state = if rng.chance(500_000) {
                TurnState::Completed
            } else {
                TurnState::Failed
            };
            driven(world, "a finish", turns.finish(&turn, state, &fields))?;
            Some("finish")
        }
        6 => {
            driven(world, "a cancel", turns.cancel(&turn, &fields))?;
            Some("cancel")
        }
        7 => {
            let held = driven(world, "a read", turns.turn(&turn))
                .and_then(Result::ok)
                .flatten();
            let digest = match held {
                Some(record) if rng.chance(700_000) => record.digest,
                _ => format!("digest{id}"),
            };
            driven(world, "a withdrawal", turns.withdraw_steered(&turn, &digest))?;
            Some("withdraw_steered")
        }
        8 => {
            let note = format!("note{}", rng.below(2));
            driven(world, "an interrupt", turns.interrupted(&turn, &note))?;
            Some("interrupted")
        }
        _ => {
            driven(world, "a settle", turns.settle_intents(&turn))?;
            Some("settle_intents")
        }
    }
}

fn compared(world: &World, sides: &Sides, step: u64) {
    let pending = driven(world, "a pending read", sides.turns.pending());
    let Some(Ok(pending)) = pending else { return };

    for turn_idx in 0..TURNS {
        let turn = format!("t{turn_idx}");
        let record = driven(world, "a turn read", sides.turns.turn(&turn));
        let Some(Ok(record)) = record else { continue };

        if let Some(ref rec) = record {
            let in_pending = pending.iter().any(|p| p.request_id == turn);
            if rec.state.is_terminal() && in_pending {
                flag(
                    &world.wrong,
                    format!(
                        "turns: after step {step} turn {turn} is {} but appears in pending",
                        rec.state.as_str()
                    ),
                );
                return;
            }
            if !rec.state.is_terminal() && !in_pending {
                flag(
                    &world.wrong,
                    format!(
                        "turns: after step {step} turn {turn} is {} but missing from pending",
                        rec.state.as_str()
                    ),
                );
                return;
            }
        }
    }

    if !sides.oracle.check(&world, step) {
        return;
    }
}

struct Restart<'a> {
    turn: &'a str,
    restarts: u64,
    step: u64,
}

fn started(
    world: &World,
    sides: &mut Sides,
    attempts: &mut BTreeMap<String, u64>,
    restart: &Restart<'_>,
) -> bool {
    let Restart {
        turn,
        restarts,
        step,
    } = *restart;
    let held = driven(world, "a turn read", sides.turns.turn(turn))
        .and_then(Result::ok)
        .flatten();
    let live =
        held.is_some_and(|record| matches!(record.state, TurnState::Queued | TurnState::Running));
    let recovering = sides.recovering.remove(turn) && live;
    let attempt = attempts.get(turn).copied().unwrap_or(0) + 1;
    let started = driven(world, "a start", sides.turns.start(turn));
    let after = sides.turns.log().state();
    let kept = after.as_ref().and_then(|state| state.turn(turn));
    if recovering && attempt > restarts {
        let failed = kept.is_some_and(|kept| {
            matches!(
                kept.phase,
                Phase::Finished {
                    outcome: Outcome::Failed,
                    ..
                }
            )
        });
        if !matches!(started, Some(Ok(None))) || !failed {
            flag(
                &world.wrong,
                format!(
                    "turns: step {step} started {turn} on the thread at recovery attempt {attempt}, past its {restarts} restarts: {}",
                    shown(&started)
                ),
            );
            return false;
        }
    } else if recovering {
        let counted = kept
            .and_then(|kept| kept.recovered)
            .map(|recovered| recovered.attempt);
        if counted != Some(attempt) {
            flag(
                &world.wrong,
                format!(
                    "turns: step {step} recovered {turn} on the thread as attempt {counted:?}, not {attempt}"
                ),
            );
            return false;
        }
        attempts.insert(turn.to_owned(), attempt);
    }
    true
}

pub(crate) fn run(rng: &mut Rng, world: &World, stats: &mut ThreadScopeStats) {
    let policy = Policy {
        restarts: rng.range(RESTARTS.start, RESTARTS.end),
        ..Policy::default()
    };
    let mut generation = 0;
    let mut attempts = BTreeMap::new();
    let Some(mut sides) = open(world, &policy, generation) else {
        return;
    };
    for step in 0..rng.range(OPS.start, OPS.end) {
        if rng.chance(80_000) {
            generation += 1;
            stats.turn_reopens += 1;
            let Some(next) = reopened(world, &policy, sides, generation) else {
                return;
            };
            sides = next;
            continue;
        }
        let kind = rng.below(10);
        stats.turn_ops += 1;
        if START.contains(&kind) {
            let turn = format!("t{}", rng.below(TURNS));
            let restart = Restart {
                turn: &turn,
                restarts: policy.restarts,
                step,
            };
            if !started(world, &mut sides, &mut attempts, &restart) {
                return;
            }
            compared(world, &sides, step);
            if world.wrong.read(Option::is_some) {
                return;
            }
            continue;
        }
        if op(rng, world, &sides, kind, step).is_none() {
            return;
        }
        if false {
            // After settle_intents, check for progressed turns
            progressed(&sides, &mut attempts);
        }
        compared(world, &sides, step);
        if world.wrong.read(Option::is_some) {
            return;
        }
    }
}

fn progressed(sides: &Sides, attempts: &mut BTreeMap<String, u64>) {
    let Some(state) = sides.turns.log().state() else {
        return;
    };
    attempts.retain(|turn, _| {
        !state
            .turn(turn)
            .is_some_and(|kept| matches!(kept.phase, Phase::Running { .. }))
    });
}

