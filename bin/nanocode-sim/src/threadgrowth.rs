use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    ops::Range,
    sync::Arc,
};

use nanocode::{
    backend::Prompt,
    session_host::{LogEntry, Submission, Submitted, TurnState},
    turnlog::{OneLog, OneLogOver, Policy, ThreadState},
};
use nanocode_durability_core::{
    BlobKey, EncodedPayload, Fact, FactLog, Folded, Input, InputKind, JournalState, OwnedFact,
    OwnerId, OwnerToken, StateStore, StoredFact, Transition, VALUE_INLINE_BYTES, Value,
    commit_fact, fold_facts,
};
use nanocode_turnlog::{CachedAt, Record};
use serde_json::{Map, json};

use nanocode_scope::Resident;

use crate::{
    rng::Rng,
    threadscope::{Node, Tally, World, driven, flag, publish, raw},
};

const THREAD: &str = "growth";
const STATE: &str = "agent";
const SESSION: &str = "growth";
const TURNS: Range<u64> = 12..25;
const GROWTH: u64 = 4;
const WINDOW: u64 = 4;
const STEPS: Range<u64> = 2..6;
const TEXT_BYTES: Range<u64> = 64..1_025;
const GROWTH_MAX: u64 = 2;

struct Plan {
    steps: u64,
    text: usize,
    blob: usize,
}

struct Live {
    over: Arc<OneLogOver>,
    facts: Arc<dyn FactLog>,
    folded: Option<Folded<Tally>>,
    store: Box<dyn StateStore>,
    owner: OwnerToken,
    journal: JournalState,
}

#[derive(Clone, Copy, Debug, Default)]
struct Point {
    written: u64,
    checkpoint: u64,
    open: u64,
    resident: u64,
}

struct Patches {
    seen: u64,
    held: Option<(u64, String)>,
}

fn text(turn: u64, step: u64, bytes: usize) -> String {
    let head = format!("{turn}/{step}:");
    format!("{head}{}", "x".repeat(bytes.saturating_sub(head.len())))
}

fn input(turn: u64, step: u64, bytes: usize) -> OwnedFact<u64> {
    Fact::Input(Input {
        turn: format!("g{turn}"),
        kind: InputKind::Prompt,
        value: raw(&json!(text(turn, step, bytes))),
        metadata: raw(&json!(null)),
        hand: None,
        first: None,
        session_id: None,
        item_id: None,
    })
}

fn live(world: &World, over: Arc<OneLogOver>) -> Option<Result<Live, String>> {
    let states = match driven(world, "the thread's states", over.states())? {
        Ok(states) => states,
        Err(error) => return Some(Err(error.to_string())),
    };
    let Some(logs) = states.facts() else {
        return Some(Err("the thread's store keeps no facts".to_owned()));
    };
    let facts = logs.scoped(SESSION, false);
    let folded = match driven(world, "a session fold", fold_facts::<Tally>(&*facts))? {
        Ok(folded) => folded,
        Err(error) => return Some(Err(format!("the session folds: {error}"))),
    };
    let mut store: Box<dyn StateStore> = Box::new(over.store());
    let owner = match driven(
        world,
        "a durable state acquire",
        store.acquire(STATE, OwnerId::new()),
    )? {
        Ok(owned) => owned.owner,
        Err(error) => return Some(Err(format!("the durable state is acquired: {error}"))),
    };
    Some(Ok(Live {
        over,
        facts,
        folded: Some(folded),
        store,
        owner,
        journal: JournalState::default(),
    }))
}

async fn write(live: &mut Live, transition: Transition) -> Result<(), String> {
    let held = live.journal.revision();
    let revision = held + 1;
    live.journal
        .apply_transition(revision, transition)
        .map_err(|error| format!("a durable transition applies: {error}"))?;
    live.journal
        .seal_receipts()
        .map_err(|error| format!("receipts seal: {error}"))?;
    let records = live.journal.stage_records();
    let payload = live
        .journal
        .checkpoint_payload::<()>(None)
        .map_err(|error| format!("the durable state encodes: {error}"))?;
    let landed = live
        .store
        .replace(STATE, &live.owner, held, &payload, &records)
        .await
        .map_err(|error| format!("the durable state is replaced: {error}"))?;
    if landed != revision {
        return Err(format!("a replace at revision {held} lands at {landed}"));
    }
    Ok(())
}

fn payload(value: &serde_json::Value) -> Result<EncodedPayload, String> {
    EncodedPayload::encode(value).map_err(|error| format!("a payload encodes: {error}"))
}

async fn turn(live: &mut Live, plan: &Plan, turn: u64) -> Result<(), String> {
    let id = format!("g{turn}");
    let submission = Submission {
        request_id: id.clone(),
        prompt: Prompt::new(text(turn, 0, plan.text)),
        hand: None,
        metadata: raw(&json!(null)),
    };
    match live.over.submit(&submission).await {
        Ok(Submitted::Accepted { .. }) => {}
        answer => return Err(format!("turn {id} submits as {answer:?}")),
    }
    live.over
        .start(&id)
        .await
        .map_err(|error| format!("turn {id} starts: {error}"))?;
    let operation_id = format!("op-{id}");
    write(
        live,
        Transition::OperationAccepted {
            operation_id: operation_id.clone(),
            input: payload(&json!({"turn": &id}))?,
        },
    )
    .await?;
    let mut folded = live.folded.take().ok_or("the session fold is in use")?;
    for step in 1..=plan.steps {
        let step_id = format!("model-{step}");
        write(
            live,
            Transition::StepStarted {
                operation_id: operation_id.clone(),
                step_id: step_id.clone(),
                kind: "model_call".to_owned(),
                input: payload(&json!({"i": step}))?,
            },
        )
        .await?;
        let entry = LogEntry {
            request_id: Some(id.clone()),
            event: raw(&json!({"text": text(turn, step, plan.text)})),
        };
        live.over
            .append(&[entry])
            .await
            .map_err(|error| format!("turn {id} appends: {error}"))?;
        (folded, _) = commit_fact(&*live.facts, folded, input(turn, step, plan.text))
            .await
            .map_err(|error| format!("turn {id} commits a fact: {error}"))?;
        write(
            live,
            Transition::StepCompleted {
                operation_id: operation_id.clone(),
                step_id,
                output: payload(&json!({"text": text(turn, step, plan.text)}))?,
            },
        )
        .await?;
        write(
            live,
            Transition::ExecutionAdvanced {
                operation_id: operation_id.clone(),
                continuation: payload(&json!({"step": step}))?,
            },
        )
        .await?;
    }
    (folded, _) = commit_fact(&*live.facts, folded, input(turn, 0, plan.blob))
        .await
        .map_err(|error| format!("turn {id} commits a blob: {error}"))?;
    live.folded = Some(folded);
    write(
        live,
        Transition::OperationCompleted {
            operation_id,
            checkpoint: payload(&json!({"turn": &id}))?,
            output: payload(&json!({"ok": true}))?,
        },
    )
    .await?;
    live.over
        .finish(&id, TurnState::Completed, &Map::new())
        .await
        .map_err(|error| format!("turn {id} finishes: {error}"))?;
    Ok(())
}

fn records(body: &str) -> Vec<Record> {
    let Ok(inner) = nanocode_turnlog::tagged_row(body) else {
        return Vec::new();
    };
    match nanocode_turnlog::standalone_plain(inner) {
        Ok(Some(plain)) => nanocode_turnlog::decode(&plain).unwrap_or_default(),
        _ => nanocode_turnlog::decode(inner).unwrap_or_default(),
    }
}

impl Patches {
    fn check(&mut self, world: &World) {
        let rows = world.rows(THREAD);
        let seen = self.seen;
        for (seq, body) in rows.iter().filter(|(seq, _)| *seq >= seen) {
            for record in records(body) {
                self.take(world, *seq, record);
            }
        }
        self.seen = rows.last().map_or(self.seen, |(seq, _)| seq + 1);
    }

    fn take(&mut self, world: &World, seq: u64, record: Record) {
        match record {
            Record::Checkpoint {
                payload,
                revision,
                state,
            } if state == STATE => {
                if let Some((held, base)) = &self.held
                    && *held + 1 == revision
                    && nanocode_turnlog::diff_patch(base, &payload)
                        .is_ok_and(|edits| edits.is_some())
                {
                    flag(
                        &world.wrong,
                        format!(
                            "growth: row {seq} writes revision {revision} of {state} whole, where a patch from revision {held} is shorter"
                        ),
                    );
                }
                self.held = Some((revision, payload));
            }
            Record::Patched {
                base,
                edits,
                revision,
                state,
            } if state == STATE => {
                let patched = self
                    .held
                    .as_ref()
                    .filter(|(held, _)| *held == base)
                    .and_then(|(_, payload)| nanocode_turnlog::apply_patch(payload, &edits).ok());
                match patched {
                    Some(payload) => self.held = Some((revision, payload)),
                    None => flag(
                        &world.wrong,
                        format!(
                            "growth: row {seq} patches revision {base} of {state}, which no earlier row holds"
                        ),
                    ),
                }
            }
            _ => {}
        }
    }
}

const ASIDE: [&str; 3] = ["stored", "blobs", "checkpoint"];

#[derive(Clone, Copy, Default)]
struct Held {
    resident: u64,
    read: u64,
}

fn names(fact: &StoredFact, state: &ThreadState) -> Vec<String> {
    let mut names = Vec::new();
    let named: Result<_, Infallible> = fact.try_map(
        |value| {
            if let Value::Blob(blob) = value
                && let Some(digest) = state.blob_digest(*blob)
            {
                names.push(digest.key().as_str().to_owned());
            }
            Ok(())
        },
        |_| Ok(()),
    );
    let Ok(_) = named;
    names
}

fn kept(world: &World, state: &ThreadState, held: &mut Held) -> Option<()> {
    let mut last: BTreeMap<String, u64> = BTreeMap::new();
    for (row, body) in world.rows(THREAD) {
        for record in records(&body) {
            if let Record::Fact { fact, .. } = record {
                for name in names(&fact, state) {
                    last.insert(name, row);
                }
            }
        }
    }
    let resident: BTreeSet<String> = state
        .recent_facts()
        .flat_map(|kept| names(&kept.fact, state))
        .collect();
    let cached = state.cached_row(SESSION);
    let cache = state
        .cached_state(SESSION)
        .and_then(|value| serde_json::from_str::<CachedAt>(value.get()).ok())
        .map(|at| at.blob.key().as_str().to_owned());
    for (key, value) in state.stored_values() {
        if BlobKey::parse(key).is_none() {
            continue;
        }
        held.resident += value.len() as u64;
        if resident.contains(key) || cache.as_deref() == Some(key) {
            continue;
        }
        let named = last.get(key).copied();
        if named.is_some_and(|row| cached.is_none_or(|cached| row >= cached)) {
            continue;
        }
        flag(
            &world.wrong,
            format!(
                "growth: the thread keeps the body of blob {key}, last named at row {named:?}, though no resident fact names it and its session's cache at row {cached:?} covers it"
            ),
        );
        return None;
    }
    Some(())
}

fn held(world: &World, node: &Node) -> Option<Held> {
    let log = match driven(world, "a thread get", node.logs.get(THREAD))? {
        Ok(log) => log,
        Err(error) => {
            flag(
                &world.wrong,
                format!("growth: the thread is reached: {error}"),
            );
            return None;
        }
    };
    let state = log.state()?;
    let prefix = format!("{STATE}\n");
    let mut held = Held::default();
    for (key, value) in state.stored_values() {
        if key.starts_with(prefix.as_str()) {
            held.resident += value.len() as u64;
        }
    }
    kept(world, &state, &mut held)?;
    for part in world.fold().encode(&state) {
        let kind = part.name.split('/').next().unwrap_or_default();
        if ASIDE.contains(&kind) {
            let digest = nanocode_scope::digest(&part.body).len();
            held.read += (part.name.len() + 2 * digest + part.body.len()) as u64;
        }
    }
    Some(held)
}

fn turns(
    world: &World,
    live: &mut Live,
    plan: &Plan,
    from: u64,
    to: u64,
    patches: &mut Patches,
) -> Option<()> {
    for at in from..to {
        match driven(world, "a turn", turn(live, plan, at))? {
            Ok(()) => patches.check(world),
            Err(error) => {
                flag(&world.wrong, format!("growth: {error}"));
                return None;
            }
        }
        if world.wrong.read(Option::is_some) {
            return None;
        }
    }
    Some(())
}

fn measured(
    world: &World,
    node: &Node,
    live: &mut Live,
    plan: &Plan,
    through: u64,
    patches: &mut Patches,
) -> Option<Point> {
    let scopes = node.logs.scopes();
    let before = scopes.stats();
    turns(world, live, plan, through - WINDOW, through, patches)?;
    let after = scopes.stats();
    let written = (after.usage.append.bytes - before.usage.append.bytes) / WINDOW;
    let checkpoint = (after.checkpoint_part_bytes + after.checkpoint_listing_bytes
        - before.checkpoint_part_bytes
        - before.checkpoint_listing_bytes)
        / WINDOW;
    match driven(world, "a drain", scopes.drain(THREAD))? {
        Ok(_) => {}
        Err(error) => {
            flag(&world.wrong, format!("growth: a drain answers {error}"));
            return None;
        }
    }
    let before = scopes.stats();
    let held = held(world, node)?;
    let after = scopes.stats();
    patches.held = None;
    let read = after.usage.load.bytes + after.usage.checkpoint.bytes
        - before.usage.load.bytes
        - before.usage.checkpoint.bytes;
    Some(Point {
        written,
        checkpoint,
        open: read.saturating_sub(held.read),
        resident: after.resident_bytes.saturating_sub(held.resident),
    })
}

fn compare(world: &World, at: u64, first: Point, later: Point) {
    let pairs = [
        ("bytes written per turn", first.written, later.written),
        (
            "checkpoint bytes per turn",
            first.checkpoint,
            later.checkpoint,
        ),
        ("bytes a cold claim reads", first.open, later.open),
        ("resident bytes", first.resident, later.resident),
    ];
    for (what, before, after) in pairs {
        if after > before * GROWTH_MAX {
            flag(
                &world.wrong,
                format!(
                    "growth: {what} grow from {before} at {at} turns to {after} at {} turns",
                    at * GROWTH
                ),
            );
            return;
        }
    }
}

pub(crate) fn run(rng: &mut Rng, world: &World) {
    let node = world.node("growth0");
    publish(world, std::slice::from_ref(&node));
    let logs = Arc::new(node.logs.clone());
    let over = match driven(
        world,
        "a thread over",
        OneLog::over(logs, THREAD, &Policy::default()),
    ) {
        Some(Ok(over)) => over,
        Some(Err(error)) => {
            flag(&world.wrong, format!("growth: the thread opens: {error}"));
            return;
        }
        None => return,
    };
    let mut live = match live(world, over) {
        Some(Ok(live)) => live,
        Some(Err(error)) => {
            flag(&world.wrong, format!("growth: {error}"));
            return;
        }
        None => return,
    };
    let plan = Plan {
        steps: rng.range(STEPS.start, STEPS.end),
        text: usize::try_from(rng.range(TEXT_BYTES.start, TEXT_BYTES.end)).expect("a length fits"),
        blob: VALUE_INLINE_BYTES + usize::try_from(rng.below(1_024)).expect("a length fits"),
    };
    let at = rng.range(TURNS.start, TURNS.end);
    let mut patches = Patches {
        seen: 0,
        held: None,
    };
    if turns(world, &mut live, &plan, 0, at - WINDOW, &mut patches).is_none() {
        return;
    }
    let Some(first) = measured(world, &node, &mut live, &plan, at, &mut patches) else {
        return;
    };
    if turns(
        world,
        &mut live,
        &plan,
        at,
        at * GROWTH - WINDOW,
        &mut patches,
    )
    .is_none()
    {
        return;
    }
    let Some(later) = measured(world, &node, &mut live, &plan, at * GROWTH, &mut patches) else {
        return;
    };
    compare(world, at, first, later);
}
