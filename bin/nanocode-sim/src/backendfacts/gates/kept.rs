use std::{cell::RefCell, sync::Arc};

use nanocode_agent::{GateLog, TurnLog};
use nanocode_gatelog::{
    CHECK_BYTES, GateStore, MemoryGates, Session, open_snapshot, seal_snapshot,
};
use nanocode_gates::GateFacts;
use serde_json::Value;

use super::{
    COMPACTED_MAX_ROUNDS, Draws, NEXT_OPERATION, OPERATION, RESPONSE_TIMEOUT, SCOPE, SESSION,
    Shared, Wire, codec, config, epoch, first_difference, refolded,
};
use crate::executor::{Clock, Ended, Executor, Task};
use crate::rng::Rng;

mod sectioned;

const TEXT: &str = "\"text\":\"";

struct Lenient(nanocode_gates::sim::Strict);

impl Lenient {
    fn new() -> Self {
        Self(nanocode_gates::sim::strict_snapshots(
            nanocode_gates::sim::Strict::Off,
        ))
    }
}

impl Drop for Lenient {
    fn drop(&mut self) {
        nanocode_gates::sim::strict_snapshots(self.0);
    }
}

fn system_messages(body: &str) -> (usize, usize) {
    let body: Value = serde_json::from_str(body).unwrap_or_default();
    body["messages"].as_array().map_or((0, 0), |messages| {
        let system = |message: &&Value| message["role"] == "system";
        let trailing = messages.iter().rev().take_while(system).count();
        (messages.iter().filter(system).count() - trailing, trailing)
    })
}

struct Read {
    request: Option<Vec<u8>>,
    history: Option<Value>,
    turns: Vec<String>,
}

async fn read(gates: &MemoryGates, shared: Arc<Shared>) -> Result<Read, String> {
    let request = refolded(gates, Arc::clone(&shared)).await?.request;
    let copy = Arc::new(gates.copied());
    let facts = GateFacts::new(config(Arc::clone(&copy), shared));
    let log = facts.log(SESSION);
    nanocode_durability_core::fold_facts::<nanocode::claude::durability::ClaudeFold>(&*log)
        .await
        .map_err(|error| format!("fold the gate log: {error}"))?;

    let listed = GateLog::open(Arc::clone(&log), SESSION)
        .await
        .map_err(|error| error.to_string())?;
    let mut turns = Vec::new();
    for id in [OPERATION, NEXT_OPERATION] {
        let record = listed.turn(id).await.map_err(|error| error.to_string())?;
        turns.push(format!("{record:?}"));
    }
    let history = nanocode_durability_core::FactLogs::history(&facts, SESSION.to_owned())
        .await
        .map_err(|error| error.to_string())?;
    Ok(Read {
        request,
        history,
        turns,
    })
}

fn run_in<T>(
    seed: u64,
    clock: &Arc<Clock>,
    work: impl std::future::Future<Output = T>,
) -> Result<T, String> {
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(work.await));
    });
    executor.run(vec![task], None);
    out.into_inner()
        .ok_or_else(|| "the snapshot check never finished".to_owned())
}

fn stored(seed: u64, clock: &Arc<Clock>, gates: &MemoryGates) -> Result<Option<Vec<u8>>, String> {
    run_in(seed, clock, async {
        let session = Session::new(SESSION);
        let mut assembler = nanocode_gatelog::sections::Assembler::new(session.key());
        gates
            .snapshot_rows(&session, &mut assembler)
            .await
            .map_err(|error| error.to_string())?;
        match assembler.finish() {
            Some(assembled) => Ok(Some(assembled.body)),
            None => gates
                .snapshot(&session)
                .await
                .map_err(|error| error.to_string()),
        }
    })?
}

fn replaced(
    seed: u64,
    clock: &Arc<Clock>,
    gates: &MemoryGates,
    body: Vec<u8>,
) -> Result<MemoryGates, String> {
    let copy = gates.copied();
    run_in(seed, clock, async {
        copy.put_snapshot_rows(
            &Session::new(SESSION),
            nanocode_gatelog::SnapshotRows {
                head: &body,
                rows: &[],
                dropped: &[],
                cleared: true,
            },
        )
        .await
        .map_err(|error| error.to_string())
    })??;
    Ok(copy)
}

fn same(
    seed: u64,
    clock: &Arc<Clock>,
    shared: &Arc<Shared>,
    (kept, plain): (&MemoryGates, &MemoryGates),
    shape: &str,
) -> Result<(), String> {
    let kept = run_in(seed, clock, read(kept, Arc::clone(shared)))??;
    let plain = run_in(seed, clock, read(plain, Arc::clone(shared)))??;
    if kept.request != plain.request {
        let (kept, plain) = (
            kept.request.unwrap_or_default(),
            plain.request.unwrap_or_default(),
        );
        let at = first_difference(&kept, &plain);
        return Err(format!(
            "claude_gates_snapshot_fold: a session resumed from its fold snapshot ({shape}) renders a request that differs from the full fold's at byte {at}: snapshot {:?} fold {:?}",
            String::from_utf8_lossy(&kept[at.saturating_sub(120)..(at + 120).min(kept.len())]),
            String::from_utf8_lossy(&plain[at.saturating_sub(120)..(at + 120).min(plain.len())])
        ));
    }
    if kept.turns != plain.turns {
        return Err(format!(
            "claude_gates_snapshot_turns: a session resumed from its fold snapshot ({shape}) lists turns {:?} where the full fold lists {:?}",
            kept.turns, plain.turns
        ));
    }
    if kept.history != plain.history {
        return Err(format!(
            "claude_gates_snapshot_history: a session resumed from its fold snapshot ({shape}) has a transcript that differs from the full fold's"
        ));
    }
    Ok(())
}

fn closed(draws: Draws, turns: u64) -> Arc<Shared> {
    let mut shared = Shared::new(Draws {
        between: turns > 0,
        ..draws
    });
    let held = Arc::get_mut(&mut shared).expect("one reference to the shared state");
    held.shutdown = true;
    held.turns
        .store(turns, std::sync::atomic::Ordering::Release);
    shared
}

fn finished(
    seed: u64,
    clock: &Arc<Clock>,
    gates: &Arc<MemoryGates>,
    shared: &Arc<Shared>,
    what: &str,
) -> Result<(), String> {
    let wire = Wire {
        shared: Arc::clone(shared),
        epoch: 0,
        hold: None,
    };
    match epoch(seed, clock, gates, wire, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(_))) => Ok(()),
        outcome => Err(format!("claude_gates_snapshot: {what}: {outcome:?}")),
    }
}

fn torn(body: &[u8], draws: Draws, shape: &str) -> Result<Vec<u8>, String> {
    let key = Session::new(SESSION).key();
    let mut payload = open_snapshot(key, body, true).map_err(|error| {
        format!("claude_gates_snapshot_written: the fold snapshot of a closed session ({shape}) does not open: {error}")
    })?;
    let Some(at) = payload
        .windows(TEXT.len())
        .position(|window| window == TEXT.as_bytes())
        .and_then(|text| {
            (text + TEXT.len()..payload.len()).find(|at| payload[*at].is_ascii_lowercase())
        })
    else {
        return Err(format!(
            "claude_gates_snapshot_written: the fold snapshot of a closed session ({shape}) holds no text"
        ));
    };
    payload[at] = if payload[at] == b'x' { b'y' } else { b'x' };
    let resealed = seal_snapshot(key, codec(draws.bulk), &payload)
        .map_err(|error| format!("claude_gates_snapshot: reseal a torn snapshot: {error}"))?;
    let (Some(sealed), Some(check)) = (
        resealed.get(..resealed.len() - CHECK_BYTES),
        body.get(body.len() - CHECK_BYTES..),
    ) else {
        return Err(
            "claude_gates_snapshot: a sealed snapshot is shorter than its check".to_owned(),
        );
    };
    Ok([sealed, check].concat())
}

fn shape(draws: Draws) -> String {
    format!(
        "rounds {}, reads {}, compact {}, escalate {}, at risk {}, tasks {}, upstream {}, bulk {}",
        draws.rounds,
        draws.reads,
        draws.compact,
        draws.escalate,
        draws.at_risk,
        draws.tasks,
        draws.upstream,
        draws.bulk
    )
}

pub(super) fn check(seed: u64, clock: &Arc<Clock>, draws: Draws) -> Result<(), String> {
    unpaid(
        seed,
        clock,
        Draws {
            bulk: false,
            ..draws
        },
    )?;
    let paying = Draws {
        bulk: true,
        rounds: COMPACTED_MAX_ROUNDS,
        ..draws
    };
    paid(seed, clock, paying)?;
    now(seed, clock, paying)
}

fn now(seed: u64, clock: &Arc<Clock>, draws: Draws) -> Result<(), String> {
    let draws = Draws {
        between: true,
        ..draws
    };
    let shape = shape(draws);
    let gates = Arc::new(MemoryGates::new());
    let mut snapped = Shared::new(draws);
    Arc::get_mut(&mut snapped)
        .expect("one reference to the shared state")
        .snapshot = true;
    finished(
        seed,
        clock,
        &gates,
        &snapped,
        "two turns, each followed by a snapshot without a shutdown",
    )?;
    let plain = Shared::new(draws);
    finished(
        seed,
        clock,
        &Arc::new(MemoryGates::new()),
        &plain,
        "two turns without a snapshot",
    )?;
    let (with, without) = (
        snapped.bodies.read(Clone::clone),
        plain.bodies.read(Clone::clone),
    );
    if let Some((index, (with, without))) = with
        .iter()
        .zip(&without)
        .enumerate()
        .find(|(_, (with, without))| with != without)
    {
        let at = first_difference(with.as_bytes(), without.as_bytes());
        return Err(format!(
            "claude_gates_snapshot_now_requests: request {index} of a session that took a snapshot between turns without a shutdown ({shape}) differs from the same session's without it at byte {at}"
        ));
    }
    if with.len() != without.len() {
        return Err(format!(
            "claude_gates_snapshot_now_requests: a session that took a snapshot between turns without a shutdown ({shape}) sent {} requests where the same session without it sent {}",
            with.len(),
            without.len()
        ));
    }
    let compacted = run_in(seed, clock, refolded(&gates, Arc::clone(&snapped)))??
        .request
        .as_deref()
        .is_some_and(super::compacted);
    let written = snapped.snapshots.load(std::sync::atomic::Ordering::Acquire);
    if written == 0 || stored(seed, clock, &gates)?.is_none() {
        if compacted {
            return Ok(());
        }
        return Err(format!(
            "claude_gates_snapshot_now_written: a session that took a snapshot between turns without a shutdown ({shape}) kept none ({written} reported written)"
        ));
    }
    let full = replaced(seed, clock, &gates, Vec::new())?;
    same(
        seed,
        clock,
        &snapped,
        (&gates, &full),
        &format!("{shape}, snapshot without a shutdown"),
    )
}

fn unpaid(seed: u64, clock: &Arc<Clock>, draws: Draws) -> Result<(), String> {
    let shape = shape(draws);
    let gates = Arc::new(MemoryGates::new());
    let first = closed(draws, 0);
    finished(
        seed,
        clock,
        &gates,
        &first,
        "the first small turn closed with a shutdown",
    )?;
    match stored(seed, clock, &gates)? {
        None => Ok(()),
        Some(body) => Err(format!(
            "claude_gates_snapshot_unpaid: a small session shut down between turns ({shape}) kept a {}-byte fold snapshot that outweighs the gates it stands for",
            body.len()
        )),
    }
}

struct Forced;

impl Drop for Forced {
    fn drop(&mut self) {
        nanocode::claude::sim::force_cold_section(false);
    }
}

fn resumed_reuses_wire(
    seed: u64,
    clock: &Arc<Clock>,
    (gates, draws): (&MemoryGates, Draws),
    shape: &str,
) -> Result<(), String> {
    if !nanocode::claude::sim::sections_released() {
        return Ok(());
    }
    let copy = Arc::new(gates.copied());
    let before = nanocode::claude::sim::restored_without_wire_body();
    let refused = nanocode_durability_core::sim::snapshots_refused();
    let wired = nanocode::claude::sim::wired_blocks();
    let paged = nanocode_gatelog::sim::paged_sections();
    let lost = nanocode_gatelog::sim::rows_lost();
    let parts = nanocode_sync::row_parts();
    finished(
        seed,
        clock,
        &copy,
        &closed(draws, 1),
        "the turn after a resume",
    )?;
    if nanocode_durability_core::sim::snapshots_refused() > refused {
        return Err(format!(
            "claude_gates_resume_refused: a session resumed from the fold snapshot its writer stored ({shape}) refused it and folded its gate log"
        ));
    }
    if nanocode_sync::external_store().is_some()
        && nanocode_gatelog::formats::snapshot_writable()
            >= nanocode_gatelog::formats::CHUNKED_SNAPSHOT
        && nanocode_gatelog::sim::paged_sections() == paged
    {
        return Err(format!(
            "claude_gates_sections_resident: a session resumed from a chunked fold snapshot with an external store ({shape}) held its fold sections in memory instead of paging them"
        ));
    }
    if nanocode_gatelog::sim::rows_lost() > lost {
        return Err(format!(
            "claude_gates_rows_unretired: a session resumed from paged snapshot rows ({shape}) still read rows its store had dropped"
        ));
    }
    if nanocode_gatelog::sim::paged_sections() > paged && nanocode_sync::row_parts() == parts {
        return Err(format!(
            "claude_gates_rows_copied: a session resumed from a chunked fold snapshot ({shape}) copied its paged sections out of the store's rows instead of reading them in place"
        ));
    }
    if nanocode::claude::sim::fold_cold_wire_released()
        && nanocode::claude::sim::wired_blocks() == wired
    {
        return Err(format!(
            "claude_gates_fold_wire_unused: a session resumed with its retained request body ({shape}) closed without keeping any fold cold block as request body messages"
        ));
    }
    let missing = nanocode::claude::sim::restored_without_wire_body() - before;
    if missing > 0 {
        return Err(format!(
            "claude_gates_resume_rerenders: a session resumed from its fold snapshot ({shape}) found no retained request body, so its first request renders the cold history again"
        ));
    }
    Ok(())
}

fn paid(seed: u64, clock: &Arc<Clock>, draws: Draws) -> Result<(), String> {
    nanocode::claude::sim::force_cold_section(seed % 2 == 1);
    let _forced = Forced;
    let shape = shape(draws);
    let gates = Arc::new(MemoryGates::new());
    let first = closed(draws, 0);
    finished(
        seed,
        clock,
        &gates,
        &first,
        "the first turn closed with a shutdown",
    )?;
    let compacted = run_in(seed, clock, refolded(&gates, Arc::clone(&first)))??
        .request
        .as_deref()
        .is_some_and(super::compacted);
    let Some(body) = stored(seed, clock, &gates)? else {
        if compacted {
            return Ok(());
        }
        return Err(format!(
            "claude_gates_snapshot_written: a session shut down between turns ({shape}) kept no fold snapshot"
        ));
    };
    let plain = replaced(seed, clock, &gates, Vec::new())?;
    same(
        seed,
        clock,
        &first,
        (&gates, &plain),
        &format!("{shape}, closed"),
    )?;
    resumed_reuses_wire(seed, clock, (&gates, draws), &shape)?;
    let _lenient = Lenient::new();
    for (what, damaged) in sectioned::damaged(&body, Session::new(SESSION).key(), codec(draws.bulk))
    {
        let damaged = replaced(seed, clock, &gates, damaged)?;
        let refused = nanocode_durability_core::sim::snapshots_refused()
            + nanocode_gates::sim::sections_refused();
        let versions = nanocode_gates::sim::versions_refused();
        same(
            seed,
            clock,
            &first,
            (&damaged, &plain),
            &format!("{shape}, {what}"),
        )?;
        if nanocode_durability_core::sim::snapshots_refused()
            + nanocode_gates::sim::sections_refused()
            == refused
        {
            return Err(format!(
                "claude_gates_snapshot_refused: a session resumed from a {what} ({shape}) read it instead of folding its gate log"
            ));
        }
        if [sectioned::FUTURE_GATE_INDEX, sectioned::FUTURE_GATE_COLD].contains(&what)
            && !nanocode_gatelog::sim::written_snapshot_unread()
            && nanocode_gates::sim::versions_refused() == versions
        {
            return Err(format!(
                "claude_gates_future_version_untyped: a session resumed from a {what} ({shape}) refused it as broken, not as a version it does not read"
            ));
        }
        finished(
            seed,
            clock,
            &Arc::new(damaged),
            &closed(draws, 1),
            &format!("the next turn resumed from a {what}"),
        )?;
    }
    if body
        .first()
        .is_some_and(|&version| nanocode_gatelog::formats::snapshot_reads(version))
        && !nanocode_gatelog::sections::sectioned(&body)
    {
        let torn = torn(&body, draws, &shape)?;
        let torn = replaced(seed, clock, &gates, torn)?;
        same(
            seed,
            clock,
            &first,
            (&torn, &plain),
            &format!("{shape}, torn snapshot"),
        )?;
    }
    let cut = replaced(seed, clock, &gates, body[..body.len() / 2].to_vec())?;
    same(
        seed,
        clock,
        &first,
        (&cut, &plain),
        &format!("{shape}, half-written snapshot"),
    )?;
    let next = closed(draws, 1);
    let kept = Arc::new(gates.copied());
    let plain = Arc::new(plain);
    let sent = next.bodies.read(Vec::len);
    finished(
        seed,
        clock,
        &kept,
        &next,
        "the next turn resumed from the snapshot",
    )?;
    let resumed = next.bodies.read(|bodies| bodies[sent..].to_vec());
    let again = closed(draws, 1);
    finished(
        seed,
        clock,
        &plain,
        &again,
        "the next turn resumed from the full fold",
    )?;
    let folded = again.bodies.read(Clone::clone);
    if let Some((index, (kept, plain))) = resumed
        .iter()
        .zip(&folded)
        .enumerate()
        .find(|(_, (kept, plain))| kept != plain)
        .or_else(|| (resumed.len() != folded.len()).then_some((0, (&resumed[0], &folded[0]))))
    {
        let at = first_difference(kept.as_bytes(), plain.as_bytes());
        return Err(format!(
            "claude_gates_snapshot_requests: request {index} after resuming from the fold snapshot ({shape}) differs from the full fold's at byte {at} ({} and {} requests): snapshot {:?} fold {:?}",
            resumed.len(),
            folded.len(),
            &kept[at.saturating_sub(120)..(at + 120).min(kept.len())],
            &plain[at.saturating_sub(120)..(at + 120).min(plain.len())]
        ));
    }
    let (opened, carried) = first.bodies.read(|bodies| {
        (
            bodies.first().map(|body| system_messages(body).1),
            bodies.last().map(|body| {
                let (held, trailing) = system_messages(body);
                held + trailing
            }),
        )
    });
    if let (Some(opened), Some(carried), Some((held, trailing))) = (
        opened,
        carried,
        resumed.first().map(|body| system_messages(body)),
    ) && (held > carried || trailing > opened)
    {
        return Err(format!(
            "claude_gates_snapshot_system: the first request after resuming from the fold snapshot ({shape}) holds {held} system messages before its prompt and {trailing} after it, where the session carried {carried} and its first turn's prompt had {opened} after it"
        ));
    }
    let stripped = replaced(seed, clock, &kept, Vec::new())?;
    same(
        seed,
        clock,
        &again,
        (&kept, &stripped),
        &format!("{shape}, next turn"),
    )?;
    if let Some(next_body) = stored(seed, clock, &kept)? {
        for (what, damaged) in
            sectioned::damaged(&next_body, Session::new(SESSION).key(), codec(draws.bulk))
        {
            let damaged = replaced(seed, clock, &kept, damaged)?;
            same(
                seed,
                clock,
                &again,
                (&damaged, &stripped),
                &format!("{shape}, next turn, {what}"),
            )?;
        }
    }
    let stale = Shared::new(Draws {
        between: true,
        ..draws
    });
    stale.turns.store(1, std::sync::atomic::Ordering::Release);
    let crashed = Arc::new(gates.copied());
    finished(
        seed,
        clock,
        &crashed,
        &stale,
        "the next turn closed without a shutdown",
    )?;
    let stale_body = stored(seed, clock, &crashed)?;
    if stale_body.as_deref() != Some(body.as_slice()) {
        return Err(format!(
            "claude_gates_snapshot_stale: a turn that ended without a shutdown ({shape}) rewrote the fold snapshot"
        ));
    }
    let plain = replaced(seed, clock, &crashed, Vec::new())?;
    same(
        seed,
        clock,
        &stale,
        (&crashed, &plain),
        &format!("{shape}, snapshot older than the log"),
    )
}
