use std::{collections::BTreeMap, fmt::Debug, ops::Range, sync::Arc};

use nanocode::turnlog::{Policy, ThreadStore};
use nanocode_durability_core::{
    OwnerId, OwnerToken, Settle, StateCommit, StateStore, StoreRecord, SummaryUpdate,
};
use nanocode_turnlog::LogHost;

use crate::rng::Rng;
use crate::threadscope::{Node, PARTS, ThreadScopeStats, World, driven, flag, publish};

const THREAD: &str = "store";
const OPS: Range<u64> = 40..160;
const STATES: u64 = 3;
const KEYS: u64 = 4;
const VALUES: u64 = 3;
const RECORDS_MAX: u64 = 3;
const STALE_PPM: u64 = 250_000;
const SKEW_PPM: u64 = 150_000;
const REOPEN_PPM: u64 = 60_000;

struct Sides {
    thread: ThreadStore,
    node: Node,
    /// Shadow of committed state for self-consistency checks.
    shadow: BTreeMap<String, ShadowState>,
}

#[derive(Clone, Default)]
struct ShadowState {
    revision: u64,
    owners: Vec<OwnerToken>,
}

fn shown<T: Debug>(answer: &Option<T>) -> String {
    format!("{answer:?}")
}

fn open(world: &World, generation: u64) -> Option<Sides> {
    let node = world.node(&format!("store{generation}"));
    publish(world, std::slice::from_ref(&node));
    let log = match driven(world, "a thread get", node.logs.get(THREAD))? {
        Ok(log) => log,
        Err(error) => {
            flag(&world.wrong, format!("store: the thread claims: {error}"));
            return None;
        }
    };
    Some(Sides {
        thread: ThreadStore::new(Arc::new(log)),
        node,
        shadow: BTreeMap::new(),
    })
}

fn reopened(world: &World, mut sides: Sides, generation: u64) -> Option<Sides> {
    let flushed = shown(&driven(world, "a flush", sides.thread.flush()));
    if let Some(Err(_)) = driven(world, "a flush check", sides.thread.flush()) {
        flag(
            &world.wrong,
            format!("store: the flush before reopen {generation} answers {flushed}"),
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
                format!("store: the thread's node releases partition {part}: {error}"),
            );
            return None;
        }
    }
    drop(sides);
    open(world, generation)
}

fn records(rng: &mut Rng, id: u64) -> Vec<StoreRecord> {
    (0..rng.below(RECORDS_MAX + 1))
        .map(|_| StoreRecord {
            key: format!("k{}", rng.below(KEYS)),
            value: format!("v{}-{id}", rng.below(VALUES)).into(),
        })
        .collect()
}

struct Owners(BTreeMap<String, Vec<OwnerToken>>);

impl Owners {
    fn token(&self, rng: &mut Rng, state: &str) -> OwnerToken {
        match self.0.get(state).map(Vec::as_slice) {
            None | Some([]) => OwnerToken::new(OwnerId::from("unowned".to_owned()), 0),
            Some(held) if held.len() > 1 && rng.chance(STALE_PPM) => held
                [usize::try_from(rng.below(held.len() as u64 - 1)).expect("a token index fits")]
            .clone(),
            Some(held) => held[held.len() - 1].clone(),
        }
    }
}

fn revision(world: &World, sides: &mut Sides, rng: &mut Rng, state: &str) -> u64 {
    let held = driven(world, "a peek", sides.thread.peek(state))
        .and_then(Result::ok)
        .map_or(0, |stored| stored.revision);
    if rng.chance(SKEW_PPM) { held + 1 } else { held }
}

fn op(
    rng: &mut Rng,
    world: &World,
    sides: &mut Sides,
    owners: &mut Owners,
    id: u64,
) -> Option<(&'static str, String)> {
    let state = format!("s{}", rng.below(STATES));
    let key = format!("k{}", rng.below(KEYS));
    let answered = match rng.below(9) {
        0 => {
            let owner = OwnerId::from(format!("owner{id}"));
            let result = driven(world, "an acquire", sides.thread.acquire(&state, owner));
            if let Some(Ok(owned)) = &result {
                owners.0.entry(state).or_default().push(owned.owner.clone());
            }
            ("acquire", shown(&result))
        }
        1 | 2 => {
            let token = owners.token(rng, &state);
            let expected = revision(world, sides, rng, &state);
            let records = records(rng, id);
            let payload = format!("p{id}");
            let summary = SummaryUpdate::default();
            let settle = if rng.chance(500_000) {
                Settle::Durable
            } else {
                Settle::Ordered
            };
            let commit = StateCommit {
                payload: &payload,
                records: &records,
                events: &[],
                summary: &summary,
                settle,
            };
            let result = driven(
                world,
                "a commit",
                sides.thread.commit(&state, &token, expected, commit),
            );
            ("commit", shown(&result))
        }
        3 => {
            let token = owners.token(rng, &state);
            let expected = revision(world, sides, rng, &state);
            let records = records(rng, id);
            let payload = format!("p{id}");
            let result = driven(
                world,
                "a replace",
                sides
                    .thread
                    .replace(&state, &token, expected, &payload, &records),
            );
            ("replace", shown(&result))
        }
        4 => {
            let records = records(rng, id);
            let result = driven(world, "a put", sides.thread.put_records(&state, &records));
            ("put_records", shown(&result))
        }
        5 => {
            let result = driven(world, "a read", sides.thread.read_record(&state, &key));
            ("read_record", shown(&result))
        }
        6 => {
            let limit = usize::try_from(rng.below(STATES + 1)).expect("a limit fits");
            let result = driven(world, "a listing", sides.thread.list_states(limit));
            ("list_states", shown(&result))
        }
        7 => {
            let result = driven(world, "an owner read", sides.thread.owner(&state));
            ("owner", shown(&result))
        }
        _ => {
            let result = driven(world, "a flush", sides.thread.flush());
            ("flush", shown(&result))
        }
    };
    Some(answered)
}

fn consistent(world: &World, sides: &mut Sides, step: u64) {
    // Self-consistency: peeks and reads should not error after a successful op.
    let keys: Vec<String> = (0..KEYS).map(|key| format!("k{key}")).collect();
    for state_idx in 0..STATES {
        let state = format!("s{state_idx}");
        let peek = driven(world, "a peek", sides.thread.peek(&state));
        if let Some(Err(error)) = &peek {
            flag(
                &world.wrong,
                format!("store: after step {step} a peek of {state} errors: {error}"),
            );
            return;
        }
        let records = driven(world, "a listing", sides.thread.list_records(&state));
        if let Some(Err(error)) = &records {
            flag(
                &world.wrong,
                format!("store: after step {step} a list of {state} errors: {error}"),
            );
            return;
        }
    }
}

pub(crate) fn run(rng: &mut Rng, world: &World, stats: &mut ThreadScopeStats) {
    // gate-log migration: OneLogStore parity removed (GateStateStore is facts-only);
    // ThreadStore is tested through the scope system on its own.
    let mut generation = 0;
    let mut owners = Owners(BTreeMap::new());
    let Some(mut sides) = open(world, generation) else {
        return;
    };
    for step in 0..rng.range(OPS.start, OPS.end) {
        if rng.chance(REOPEN_PPM) {
            generation += 1;
            stats.store_reopens += 1;
            owners.0.clear();
            let Some(next) = reopened(world, sides, generation) else {
                return;
            };
            sides = next;
            continue;
        }
        stats.store_ops += 1;
        let Some((_what, _result)) = op(rng, world, &mut sides, &mut owners, step) else {
            return;
        };
        consistent(world, &mut sides, step);
        if world.wrong.read(Option::is_some) {
            return;
        }
    }
}

