use std::{collections::BTreeMap, ops::Range};

use nanocode::{
    backend::Prompt,
    durability::facts::Fact,
    session_host::{Submission, Submitted, TurnState},
    turnlog::{FinishedFilter, Found, Probes, Probing, ThreadLog, ThreadState, thread_history},
};
use nanocode_durability_core::InputKind;
use nanocode_turnlog::Record;
use serde_json::{Map, json};

use nanocode::turnlog::thread_scope_sim;

use crate::{
    rng::Rng,
    threadscope::{
        Node, ThreadScopeStats, World, driven, finished_turn, flag, publish, raw, reach,
        scope_records,
    },
};

const THREAD: &str = "probes";
const FILTER_BYTES: Range<u64> = 1..9;
const FILTER_HASHES: Range<u64> = 1..4;
const FILTERED_PAGES: Range<u64> = 0..3;
const INDEXED_PAGES: Range<u64> = 2..5;
const FRESH_IDS: u64 = 16;
const RESUBMITS: u64 = 8;

struct Spans {
    starts: BTreeMap<String, u64>,
    ends: BTreeMap<String, u64>,
}

fn spans(world: &World) -> Spans {
    let mut spans = Spans {
        starts: BTreeMap::new(),
        ends: BTreeMap::new(),
    };
    for (seq, body) in world.rows(THREAD) {
        for record in scope_records(&body) {
            match &record {
                Record::Admitted { turn, .. } => {
                    spans.starts.insert(turn.clone(), seq);
                }
                Record::Fact {
                    fact: Fact::Input(input),
                    state: None,
                    ..
                } if matches!(input.kind, InputKind::Prompt) => {
                    spans.starts.insert(input.turn.clone(), seq);
                }
                _ => {}
            }
            if let Some(turn) = finished_turn(&record) {
                spans.ends.insert(turn.to_owned(), seq);
            }
        }
    }
    spans
}

fn submission(id: &str) -> Submission {
    Submission {
        request_id: id.to_owned(),
        prompt: Prompt::new(format!("prompt of {id}")),
        hand: None,
        metadata: raw(&json!({})),
    }
}

fn reached(world: &World, node: &Node) -> Option<ThreadLog> {
    match reach(world, node, THREAD)? {
        Ok(log) if log.state().is_some() => Some(log),
        Ok(_) => {
            flag(
                &world.wrong,
                format!("{THREAD} routes away from its only node"),
            );
            None
        }
        Err(error) => {
            flag(&world.wrong, format!("a get of {THREAD} failed: {error}"));
            None
        }
    }
}

fn turn(world: &World, node: &Node, id: &str) -> bool {
    let Some(log) = reached(world, node) else {
        return false;
    };
    let submitted = driven(world, "a long thread's submit", log.submit(&submission(id)));
    if !matches!(submitted, Some(Ok(Submitted::Accepted { .. }))) {
        flag(
            &world.wrong,
            format!("{THREAD} did not accept new turn {id}: {submitted:?}"),
        );
        return false;
    }
    let started = driven(world, "a long thread's start", log.start(id));
    if !matches!(started, Some(Ok(Some(_)))) {
        flag(
            &world.wrong,
            format!("{THREAD} did not start turn {id}: {started:?}"),
        );
        return false;
    }
    let finished = driven(
        world,
        "a long thread's finish",
        log.finish(id, TurnState::Completed, &Map::new()),
    );
    if !matches!(finished, Some(Ok(Some(_)))) {
        flag(
            &world.wrong,
            format!("{THREAD} did not finish turn {id}: {finished:?}"),
        );
        return false;
    }
    true
}

fn pages(world: &World, state: &ThreadState, stats: &mut ThreadScopeStats) {
    let Some(moved) = state.moved() else {
        return;
    };
    for (at, (turns, capacity)) in moved.pages().enumerate() {
        stats.probe_pages_max = stats.probe_pages_max.max(at as u64 + 1);
        if turns > capacity {
            flag(
                &world.wrong,
                format!(
                    "page {at} of the finished turn filter of {THREAD} holds {turns} turns, past the {capacity} its false-positive target allows"
                ),
            );
        }
    }
}

fn probed(
    world: &World,
    id: &str,
    start: u64,
    end: u64,
    indexed: bool,
    state: &ThreadState,
    stats: &mut ThreadScopeStats,
) {
    let probing = match state.found(id, &Probes::default()) {
        Found::Turn(_) => return,
        Found::Absent => {
            flag(
                &world.wrong,
                format!(
                    "{THREAD} answers turn {id} absent though its rows {start}..={end} admit it"
                ),
            );
            return;
        }
        Found::Probe(probing) => probing,
    };
    let Some(probing) = resolved(world, &probing, stats) else {
        return;
    };
    stats.probe_checks += 1;
    stats.probe_rows_max = stats.probe_rows_max.max(probing.to - probing.from);
    if indexed && (probing.from != start || probing.to != end + 1) {
        flag(
            &world.wrong,
            format!(
                "a probe of turn {id} reads rows {}..{}, not its own rows {start}..={end}",
                probing.from, probing.to
            ),
        );
        return;
    }
    let probe = driven(
        world,
        "a long thread's probe",
        thread_history::probe(&world.host(), THREAD, &probing, world.probe_rows()),
    );
    let found = match probe {
        Some(Ok(probe)) => probe.turn.is_some_and(|turn| turn.id == id),
        _ => false,
    };
    if !found {
        flag(
            &world.wrong,
            format!(
                "a probe of rows {}..{} misses turn {id}",
                probing.from, probing.to
            ),
        );
    }
}

fn resolved(world: &World, probing: &Probing, stats: &mut ThreadScopeStats) -> Option<Probing> {
    if probing.paged.is_some() {
        stats.probe_paged += 1;
    }
    match driven(
        world,
        "a long thread's page read",
        thread_history::resolve(&world.host(), THREAD, probing),
    )? {
        Ok(resolved) => Some(resolved),
        Err(error) => {
            flag(
                &world.wrong,
                format!("a page read for {} answers {error}", probing.request_id),
            );
            None
        }
    }
}

fn checked(world: &World, node: &Node, switch: u64, stats: &mut ThreadScopeStats) -> bool {
    let Some(log) = reached(world, node) else {
        return false;
    };
    let Some(state) = log.state() else {
        return false;
    };
    pages(world, &state, stats);
    let spans = spans(world);
    for (id, start) in &spans.starts {
        let Some(end) = spans.ends.get(id) else {
            flag(
                &world.wrong,
                format!("turn {id} of {THREAD} never finished"),
            );
            return false;
        };
        probed(world, id, *start, *end, *start >= switch, &state, stats);
    }
    let filtered = state.moved().is_some_and(|moved| moved.filtered());
    for at in 0..FRESH_IDS {
        let id = format!("fresh-{at}");
        let Found::Probe(probing) = state.found(&id, &Probes::default()) else {
            continue;
        };
        if filtered {
            continue;
        }
        let Some(resolved) = resolved(world, &probing, stats) else {
            return false;
        };
        if resolved.from < resolved.to || resolved.legacy.is_some() {
            flag(
                &world.wrong,
                format!(
                    "{THREAD} probes rows {}..{} of its history for {id}, which its moved turns do not hold",
                    resolved.from, resolved.to
                ),
            );
        }
    }
    world.wrong.read(Option::is_none)
}

fn resubmitted(rng: &mut Rng, world: &World, node: &Node, ids: u64) {
    for _ in 0..RESUBMITS {
        let id = format!("long-{}", rng.below(ids));
        let Some(log) = reached(world, node) else {
            return;
        };
        let answer = driven(
            world,
            "a long thread's resubmit",
            log.submit(&submission(&id)),
        );
        if matches!(answer, Some(Ok(Submitted::Accepted { .. }))) {
            flag(&world.wrong, format!("{THREAD} accepted {id} twice"));
            return;
        }
    }
}

fn drove(rng: &mut Rng, world: &World, stats: &mut ThreadScopeStats) {
    let page = world.thread_policy().finished_filter.turns_per_page();
    let filtered = page * rng.range(FILTERED_PAGES.start, FILTERED_PAGES.end);
    let indexed = page * rng.range(INDEXED_PAGES.start, INDEXED_PAGES.end) + 1;
    let node = world.node("probes0");
    publish(world, std::slice::from_ref(&node));
    nanocode_turnlog::sim::release_finished_index(false);
    thread_scope_sim::release_indexed(false);
    for at in 0..filtered {
        if !turn(world, &node, &format!("long-{at}")) {
            return;
        }
    }
    let switch = world.rows(THREAD).last().map_or(0, |(seq, _)| seq + 1);
    nanocode_turnlog::sim::release_finished_index(true);
    thread_scope_sim::release_indexed(true);
    for at in filtered..filtered + indexed {
        if !turn(world, &node, &format!("long-{at}")) {
            return;
        }
    }
    if !checked(world, &node, switch, stats) {
        return;
    }
    resubmitted(rng, world, &node, filtered + indexed);
    driven(world, "a long thread's tick", node.logs.scopes().tick());
    drop(node);
    world.expire();
    let claimed = world.node("probes1");
    publish(world, std::slice::from_ref(&claimed));
    if checked(world, &claimed, switch, stats) {
        resubmitted(rng, world, &claimed, filtered + indexed);
    }
}

pub(crate) fn run(
    rng: &mut Rng,
    world: World,
    released: bool,
    stats: &mut ThreadScopeStats,
) -> World {
    let filter = FinishedFilter {
        bytes: usize::try_from(rng.range(FILTER_BYTES.start, FILTER_BYTES.end))
            .expect("a filter bound fits"),
        hashes: u32::try_from(rng.range(FILTER_HASHES.start, FILTER_HASHES.end))
            .expect("a hash count fits"),
    };
    let world = world.filtering(filter);
    drove(rng, &world, stats);
    nanocode_turnlog::sim::release_finished_index(released);
    thread_scope_sim::release_indexed(released);
    world.net_cleared();
    world
}
