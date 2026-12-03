use std::{
    cell::RefCell,
    collections::BTreeSet,
    future::Future,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use nanocode::{
    Nanocode,
    backend::Prompt,
    session_host::{Submission, Submitted, TurnState},
    turnlog::{
        Compaction, Extension, LogHost, MemoryLog, OneLog, OneLogStore, Policy, Rider, ScopeRows,
        StoredCheckpoint, Write,
    },
};
use nanocode_code_mode::code_mode::{CellJournalSink, CellJournalUpdate};
use nanocode_durability_core::{
    OwnerId, OwnerToken, StateStore, StoreError, StoreFuture, StoreRecord,
};
use nanocode_sync::{Atom, Budget};
use nanocode_turnlog::Fold;
use serde_json::{Map, Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    memory::{self, Model},
    rng::Rng,
    threadscope::{World, driven, flag, raw},
};

mod cells;
mod writeset;

const THREAD: &str = "warm";
const STATE: &str = "agent";
const SESSION: &str = "cells";
const TURNS: Range<u64> = 24..49;
const LONGER: u64 = 4;
const SNAPSHOT_ROWS: Range<u64> = 4..10;
const PAGE_MESSAGES: Range<u64> = 4..10;
const MESSAGE_BYTES: Range<u64> = 128..1_025;
const JOURNAL_BYTES: Range<u64> = 128..1_025;
const RETAIN_FINISHED: usize = 16;
const REPORT_SNAPSHOT_ROWS: u64 = 128;
const REPORT_PAGE_MESSAGES: u64 = 32;
const AGENT_ROUNDS: u64 = 2;
const PAGED_LEVELS: u64 = 2;
const CO_OWNER_ROUNDS: u64 = 1;
const AGENT_TURNS: Range<u64> = 6..13;
const AGENT_BLOB_BYTES: Range<usize> = 200..16_384;
const COMPACT_TURNS: Range<u64> = 2..5;
const REPORT_COMPACT_TURNS: u64 = 32;
const WORDS: [&str; 8] = [
    "the", "agent", "reads", "a", "file", "and", "writes", "output",
];

#[derive(Default)]
struct Meter {
    calls: AtomicU64,
    range_calls: AtomicU64,
    rows: AtomicU64,
    bytes: AtomicU64,
    reread: AtomicU64,
    seen: Atom<BTreeSet<(String, u64)>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cost {
    pub calls: u64,
    pub rows: u64,
    pub bytes: u64,
    pub reread: u64,
    pub resident: u64,
}

impl Meter {
    fn cost(&self) -> Cost {
        Cost {
            calls: self.calls.load(Ordering::Relaxed),
            rows: self.rows.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            reread: self.reread.load(Ordering::Relaxed),
            resident: 0,
        }
    }

    fn forget(&self) {
        self.seen.set(BTreeSet::new());
    }

    fn read<'a>(&self, scope: &str, rows: impl Iterator<Item = &'a (u64, String)>) {
        let (mut count, mut bytes) = (0, 0);
        let mut seqs = Vec::new();
        for (seq, body) in rows {
            count += 1;
            bytes += body.len() as u64;
            seqs.push(*seq);
        }
        let reread = self.seen.update(|seen| {
            seqs.iter()
                .filter(|seq| !seen.insert((scope.to_owned(), **seq)))
                .count() as u64
        });
        self.reread.fetch_add(reread, Ordering::Relaxed);
        assert!(count > 0 || bytes == 0, "a read of no rows reads no bytes");
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.rows.fetch_add(count, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

impl Cost {
    fn since(self, before: Self, resident: usize) -> Self {
        assert!(self.rows >= before.rows, "rows read only grow");
        assert!(self.bytes >= before.bytes, "bytes read only grow");
        Self {
            calls: self.calls - before.calls,
            rows: self.rows - before.rows,
            bytes: self.bytes - before.bytes,
            reread: self.reread - before.reread,
            resident: resident as u64,
        }
    }
}

struct Metered {
    inner: Arc<dyn LogHost>,
    meter: Arc<Meter>,
}

impl LogHost for Metered {
    fn call_bound(&self) -> Option<Duration> {
        self.inner.call_bound()
    }

    fn splits_reads(&self) -> bool {
        self.inner.splits_reads()
    }

    fn read_capacity(&self) -> u32 {
        self.inner.read_capacity()
    }

    fn row_bytes_max(&self) -> Option<u64> {
        self.inner.row_bytes_max()
    }

    fn scan<'a>(
        &'a self,
        scope: &'a str,
        from: u64,
        to: u64,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        Box::pin(async move {
            let rows = self.inner.scan(scope, from, to).await?;
            self.meter.read(scope, rows.iter());
            Ok(rows)
        })
    }

    fn scans<'a>(
        &'a self,
        scans: &'a [(&'a str, u64)],
    ) -> StoreFuture<'a, Result<Vec<ScopeRows>, StoreError>> {
        Box::pin(async move {
            let found = self.inner.scans(scans).await?;
            for ((scope, _), rows) in scans.iter().zip(&found) {
                self.meter.read(scope, rows.iter());
            }
            Ok(found)
        })
    }

    fn scan_ranges<'a>(
        &'a self,
        scope: &'a str,
        ranges: &'a [Range<u64>],
    ) -> StoreFuture<'a, Result<Vec<ScopeRows>, StoreError>> {
        Box::pin(async move {
            let found = self.inner.scan_ranges(scope, ranges).await?;
            self.meter.range_calls.fetch_add(1, Ordering::Relaxed);
            self.meter.read(scope, found.iter().flatten());
            Ok(found)
        })
    }

    fn load<'a>(
        &'a self,
        scope: &'a str,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        Box::pin(async move {
            let rows = self.inner.load(scope).await?;
            self.meter.read(scope, rows.iter());
            Ok(rows)
        })
    }

    fn append<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.append(scope, rows)
    }

    fn append_compacting<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
        compaction: Compaction<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.append_compacting(scope, rows, compaction)
    }

    fn extend<'a>(
        &'a self,
        scope: &'a str,
        extension: Extension<'a>,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        self.inner.extend(scope, extension)
    }

    fn carry<'a>(
        &'a self,
        scope: &'a str,
        write: Write<'a>,
        rider: Rider<'a>,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        self.inner.carry(scope, write, rider)
    }

    fn checkpoint<'a>(
        &'a self,
        scope: &'a str,
    ) -> Option<StoreFuture<'a, Result<Option<StoredCheckpoint>, StoreError>>> {
        self.inner.checkpoint(scope)
    }

    fn save_checkpoint<'a>(
        &'a self,
        scope: &'a str,
        checkpoint: &'a StoredCheckpoint,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        self.inner.save_checkpoint(scope, checkpoint)
    }
}

#[derive(Clone, Copy)]
struct Shape {
    turns: u64,
    snapshot_rows: u64,
    page: u64,
    compact: u64,
}

struct Host {
    log: Arc<dyn LogHost>,
    meter: Arc<Meter>,
}

impl Host {
    fn new() -> Self {
        let meter = Arc::new(Meter::default());
        let log = Arc::new(Metered {
            inner: Arc::new(MemoryLog::new()),
            meter: Arc::clone(&meter),
        });
        Self { log, meter }
    }
}

fn text(rng: &mut Rng, bytes: &Range<u64>) -> String {
    let length = rng.range(bytes.start, bytes.end);
    let mut text = String::with_capacity(usize::try_from(length).unwrap_or(0) + 16);
    while (text.len() as u64) < length {
        let at = usize::try_from(rng.below(WORDS.len() as u64)).expect("a word index fits");
        text.push_str(WORDS[at]);
        text.push_str(&format!(" {} ", rng.below(1 << 20)));
    }
    text
}

fn key(kind: u64, at: u64) -> String {
    format!("b3:{:064x}", (kind << 48) + at)
}

fn page_of(shape: Shape, at: u64) -> Range<u64> {
    let first = at - at % shape.page;
    first..at + 1
}

fn records(rng: &mut Rng, shape: Shape, at: u64) -> Vec<StoreRecord> {
    let messages: Vec<String> = page_of(shape, at).map(|message| key(1, message)).collect();
    let pages: Vec<String> = (0..at / shape.page)
        .map(|sealed| key(2, sealed * shape.page + shape.page - 1))
        .chain(std::iter::once(key(2, at)))
        .collect();
    let message = json!({"role": "assistant", "text": text(rng, &MESSAGE_BYTES)});
    vec![
        StoreRecord {
            key: key(1, at),
            value: Arc::<str>::from(format!("={message}")).into(),
        },
        StoreRecord {
            key: key(2, at),
            value: Arc::<str>::from(format!("={}", json!({"messages": messages}))).into(),
        },
        StoreRecord {
            key: key(3, at),
            value: Arc::<str>::from(format!("={}", json!({"pages": pages}))).into(),
        },
    ]
}

fn journal(rng: &mut Rng, cell: u64) -> Result<CellJournalUpdate, String> {
    serde_json::from_value(json!({
        "session_id": SESSION,
        "cell_id": cell,
        "seq": 1,
        "header": {
            "version": 1,
            "origin_call_id": format!("exec-{cell}"),
            "script": text(rng, &JOURNAL_BYTES),
            "tools": [],
            "yield_time_ms": 10_000
        },
        "entries_from": 0,
        "entries": [],
        "calls": [{
            "id": 1,
            "call_id": format!("nested-{cell}"),
            "name": "Bash",
            "input": {"command": "cargo test"},
            "state": {"state": "completed", "encoded": text(rng, &JOURNAL_BYTES), "success": true}
        }],
        "observer_call_id": null,
        "content_returned": 0,
        "finished": true
    }))
    .map_err(|error| format!("a cell journal update does not decode: {error}"))
}

fn policy(shape: Shape) -> Policy {
    Policy {
        retain_finished: Some(RETAIN_FINISHED),
        snapshot_rows: Some(usize::try_from(shape.snapshot_rows).expect("a row count fits")),
        ..Policy::default()
    }
}

async fn opened(host: &Host, shape: Shape) -> Result<Arc<OneLog>, String> {
    nanocode::turnlog::thread_scope_sim::open(Arc::clone(&host.log), THREAD, policy(shape))
        .await
        .map_err(|error| format!("the log does not open: {error}"))
}

async fn queued(log: &OneLog, rng: &mut Rng, at: u64) -> Result<String, String> {
    let request = format!("turn-{at}");
    let submission = Submission {
        request_id: request.clone(),
        prompt: Prompt::new(text(rng, &MESSAGE_BYTES)),
        hand: None,
        metadata: raw(&json!({ "seq": at })),
    };
    match log.submit(&submission).await {
        Ok(Submitted::Accepted { .. }) => Ok(request),
        answer => Err(format!("turn {at} submits as {answer:?}")),
    }
}

async fn submitted(log: &OneLog, rng: &mut Rng, at: u64) -> Result<String, String> {
    let request = queued(log, rng, at).await?;
    match log.start(&request).await {
        Ok(Some(_)) => Ok(request),
        answer => Err(format!("turn {at} starts as {answer:?}")),
    }
}

async fn finished(
    log: &OneLog,
    sink: &dyn CellJournalSink,
    rng: &mut Rng,
    request: &str,
    at: u64,
) -> Result<(), String> {
    sink.save(journal(rng, at + 1)?)
        .await
        .map_err(|error| format!("turn {at} journal: {error}"))?;
    sink.forget(SESSION, at + 1).await;
    let result = Map::from_iter([("text".to_owned(), Value::String(format!("answer {at}")))]);
    match log.finish(request, TurnState::Completed, &result).await {
        Ok(Some(_)) => Ok(()),
        answer => Err(format!("turn {at} finishes as {answer:?}")),
    }
}

struct Stored {
    log: Arc<OneLog>,
    store: OneLogStore,
    owner: OwnerToken,
    sink: Arc<dyn CellJournalSink>,
}

async fn stored_turn(
    stored: &mut Stored,
    rng: &mut Rng,
    shape: Shape,
    at: u64,
) -> Result<(), String> {
    let request = submitted(&stored.log, rng, at).await?;
    let payload = json!({"turn": at, "history": key(3, at)}).to_string();
    let records = records(rng, shape, at);
    stored
        .store
        .replace(STATE, &stored.owner, at, &payload, &records)
        .await
        .map_err(|error| format!("turn {at} replaces: {error}"))?;
    stored
        .sink
        .save_stored(SESSION, text(rng, &JOURNAL_BYTES))
        .await
        .map_err(|error| format!("turn {at} saves its stored values: {error}"))?;
    finished(&stored.log, &*stored.sink, rng, &request, at).await
}

async fn written(host: &Host, rng: &mut Rng, shape: Shape) -> Result<usize, String> {
    let log = opened(host, shape).await?;
    let mut store = log.store();
    let owner = store
        .acquire(STATE, OwnerId::new())
        .await
        .map_err(|error| format!("the state does not acquire: {error}"))?
        .owner;
    let mut stored = Stored {
        sink: log.sink(),
        log,
        store,
        owner,
    };
    for at in 0..shape.turns {
        stored_turn(&mut stored, rng, shape, at).await?;
    }
    stored
        .store
        .flush()
        .await
        .map_err(|error| format!("the log does not flush: {error}"))?;
    Ok(stored
        .log
        .read(nanocode_turnlog::sim::stored_key_sections_max)
        .await)
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Reopen {
    pub records_reread: u64,
    pub root: u64,
    pub open: Cost,
    pub restore: Cost,
    pub read_all: u64,
    pub first: Cost,
    pub heap: u64,
    pub receipts: u64,
    pub conversation: Loaded,
    pub past_ends: u64,
    pub load: Fetched,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Fetched {
    pub kept: u64,
    pub held: usize,
    pub folded: usize,
    pub cached_rows: usize,
    pub idle_rows: usize,
    pub idle_bytes: usize,
    pub loaded_heap: usize,
    pub idle_heap: usize,
    pub writers: usize,
    pub fetches: u64,
    pub calls: u64,
    pub decodes: u64,
    pub decoded: u64,
    pub statements: u64,
    pub rows: u64,
    pub bytes: u64,
    pub micros: u64,
    pub budgeted: Budgeted,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Budgeted {
    pub bytes_max: u64,
    pub unbudgeted_rows: u64,
    pub rows: u64,
}

const IDLE_WRITERS: usize = 3;
const LOAD_BUDGET_PER_HELD_BYTE: u64 = 4;

static WRITERS: AtomicUsize = AtomicUsize::new(IDLE_WRITERS);

async fn idle_jobs(
    log: &Arc<OneLog>,
    sessions: &nanocode::durability::SessionStore,
    rng: &mut Rng,
    at: u64,
) -> Result<(), String> {
    let request = submitted(log, rng, at).await?;
    finished(log, &*log.sink(), rng, &request, at).await?;
    sessions
        .turns(memory::SESSION)
        .await
        .map_err(|error| format!("the session's turns do not read: {error}"))?;
    Ok(())
}

async fn loaded_rows(host: &Host, shape: Shape, budget: Option<u64>) -> Result<(u64, u64), String> {
    let log = opened(host, shape).await?;
    if let Some(bytes_max) = budget {
        nanocode::durability::MemoryBudgeted::set_memory_budget(&*log, Budget::bounded(bytes_max));
    }
    let sessions = nanocode::session_store(log.store()).map_err(|error| error.to_string())?;
    let before = host.meter.cost();
    let _ = nanocode_turnlog::sim::held_chains_peak();
    sessions
        .load(memory::SESSION)
        .await
        .map_err(|error| format!("the session does not load: {error}"))?;
    let read = host.meter.cost().since(before, 0);
    assert!(read.rows > 0, "a session load reads rows");
    assert!(read.bytes > 0, "a session load reads bytes");
    let held = read.bytes
        + read.rows * size_of::<(u64, String)>() as u64
        + nanocode_turnlog::sim::held_chains_peak();
    Ok((read.rows, held))
}

async fn budgeted_load(host: &Host, shape: Shape) -> Result<Budgeted, String> {
    let (unbudgeted_rows, held) = loaded_rows(host, shape, None).await?;
    let bytes_max = held * LOAD_BUDGET_PER_HELD_BYTE;
    let (rows, _) = loaded_rows(host, shape, Some(bytes_max)).await?;
    assert!(rows > 0, "a budgeted session load reads rows");
    Ok(Budgeted {
        bytes_max,
        unbudgeted_rows,
        rows,
    })
}

async fn session_load(host: &Host, shape: Shape, rng: &mut Rng) -> Result<Fetched, String> {
    let writers = WRITERS.load(Ordering::Relaxed);
    let budgeted = budgeted_load(host, shape).await?;
    let live = memory::Heap::count().live;
    let log = opened(host, shape).await?;
    let sessions = nanocode::session_store(log.store()).map_err(|error| error.to_string())?;
    let (fetches, calls) = (
        nanocode_turnlog::sim::fetches(),
        host.meter.range_calls.load(Ordering::Relaxed),
    );
    let _ = nanocode_turnlog::sim::linked_decodes();
    let before = host.meter.cost();
    let started = std::time::Instant::now();
    sessions
        .load(memory::SESSION)
        .await
        .map_err(|error| format!("the session does not load: {error}"))?;
    let micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    let read = host.meter.cost().since(before, 0);
    let calls = host.meter.range_calls.load(Ordering::Relaxed) - calls;
    let fetches = nanocode_turnlog::sim::fetches() - fetches;
    assert!(calls <= read.calls, "every range call is a host read");
    let (decodes, decoded) = nanocode_turnlog::sim::linked_decodes();
    let mut kept = nanocode::turnlog::thread_scope_sim::kept_plain_bytes(&log);
    let mut loaded_heap = memory::Heap::count().live.saturating_sub(live);
    idle_jobs(&log, &sessions, rng, shape.turns + 1).await?;
    let mut idle = vec![(log, sessions)];
    while idle.len() < writers {
        let log = opened(host, shape).await?;
        let sessions = nanocode::session_store(log.store()).map_err(|error| error.to_string())?;
        let before = memory::Heap::count().live;
        sessions
            .load(memory::SESSION)
            .await
            .map_err(|error| format!("the session does not load: {error}"))?;
        kept += nanocode::turnlog::thread_scope_sim::kept_plain_bytes(&log);
        loaded_heap += memory::Heap::count().live.saturating_sub(before);
        let at = shape.turns + 1 + u64::try_from(idle.len()).expect("a writer count fits");
        idle_jobs(&log, &sessions, rng, at).await?;
        idle.push((log, sessions));
    }
    let (mut idle_rows, mut idle_bytes) = (0, 0);
    for (log, _) in &idle {
        let (rows, bytes) = nanocode::turnlog::thread_scope_sim::kept_rows(log).await;
        idle_rows += rows;
        idle_bytes += bytes;
    }
    let (mut held, mut folded, mut cached_rows) = (0, 0, 0);
    for (log, _) in &idle {
        cached_rows += nanocode::turnlog::thread_scope_sim::cached_rows_bytes(log).await;
        folded += nanocode::turnlog::thread_scope_sim::folded_bytes(log).await;
        held += log.held_bytes().await;
    }
    let idle_heap = memory::Heap::count().live.saturating_sub(live);
    drop(idle);
    Ok(Fetched {
        kept,
        held,
        folded,
        cached_rows,
        idle_rows,
        idle_bytes,
        loaded_heap,
        idle_heap,
        writers,
        fetches,
        calls,
        decodes,
        decoded,
        statements: read.calls,
        rows: read.rows,
        bytes: read.bytes,
        micros,
        budgeted,
    })
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Loaded {
    pub keys: u64,
    pub bytes: u64,
}

impl Loaded {
    fn since(before: nanocode::claude::sim::Loaded) -> Self {
        let after = nanocode::claude::sim::conversation_loaded();
        assert!(after.keys >= before.keys, "loaded keys only grow");
        assert!(after.bytes >= before.bytes, "loaded bytes only grow");
        Self {
            keys: after.keys - before.keys,
            bytes: after.bytes - before.bytes,
        }
    }
}

async fn reopened(host: &Host, shape: Shape, whole: bool) -> Result<Reopen, String> {
    let before = host.meter.cost();
    let log = opened(host, shape).await?;
    let open = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    host.meter.forget();
    let before = host.meter.cost();
    let mut store = log.store();
    store
        .acquire(STATE, OwnerId::new())
        .await
        .map_err(|error| format!("the reopened state does not acquire: {error}"))?;
    let last = shape.turns - 1;
    let wanted: Vec<String> = if whole {
        (0..shape.turns).map(|at| key(1, at)).collect()
    } else {
        page_of(shape, last).map(|at| key(1, at)).collect()
    };
    for key in &wanted {
        store
            .read_record(STATE, key)
            .await
            .map_err(|error| format!("the reopened state reads message {key}: {error}"))?;
    }
    let read = store
        .read_records(STATE, &wanted)
        .await
        .map_err(|error| format!("the reopened state reads its messages: {error}"))?;
    if let Some(at) = read.iter().position(Option::is_none) {
        return Err(format!("the reopened state lost message {}", wanted[at]));
    }
    let kept = log
        .sink()
        .load_stored(SESSION)
        .await
        .map_err(|error| format!("the reopened log loads its stored values: {error}"))?;
    if kept.is_none() {
        return Err("the reopened log lost its stored values".to_owned());
    }
    let restore = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    let every: Vec<String> = (0..shape.turns).map(|at| key(1, at)).collect();
    let read = store
        .read_records(STATE, &every)
        .await
        .map_err(|error| format!("the reopened state reads every message: {error}"))?;
    if let Some(at) = read.iter().position(Option::is_none) {
        return Err(format!("the reopened state lost message {}", every[at]));
    }
    let read_all = log.read(Fold::resident_bytes).await as u64;
    Ok(Reopen {
        records_reread: restore.reread,
        root: root_bytes(host).await?,
        open,
        restore,
        read_all,
        first: Cost::default(),
        heap: 0,
        receipts: 0,
        conversation: Loaded::default(),
        past_ends: 0,
        load: Fetched::default(),
    })
}

async fn root_bytes(host: &Host) -> Result<u64, String> {
    let rows = host
        .log
        .scan(THREAD, 0, nanocode_turnlog::SCAN_END)
        .await
        .map_err(|error| format!("the log scans: {error}"))?;
    Ok(nanocode_turnlog::sim::root_bytes(&rows))
}

async fn row_bytes_max(host: &Host) -> Result<u64, String> {
    let rows = host
        .log
        .scan(THREAD, 0, nanocode_turnlog::SCAN_END)
        .await
        .map_err(|error| format!("the log scans: {error}"))?;
    Ok(rows
        .iter()
        .map(|(_, body)| body.len() as u64)
        .max()
        .unwrap_or(0))
}

async fn measured(rng: &mut Rng, shape: Shape) -> Result<(Reopen, u64), String> {
    let host = Host::new();
    let sections = written(&host, rng, shape).await?;
    if sections > 1 {
        return Err(format!(
            "a stored key lists {sections} sections after {} turns, where each snapshot writes it whole",
            shape.turns
        ));
    }
    let reopen = reopened(&host, shape, false).await?;
    Ok((reopen, row_bytes_max(&host).await?))
}

async fn measured_accumulated(rng: &mut Rng, shape: Shape) -> Result<(Reopen, u64), String> {
    let host = Host::new();
    nanocode_turnlog::sim::accumulate_stored_keys(true);
    let wrote = written(&host, rng, shape).await;
    nanocode_turnlog::sim::accumulate_stored_keys(false);
    wrote?;
    let reopen = reopened(&host, shape, false).await?;
    Ok((reopen, row_bytes_max(&host).await?))
}

fn accumulated_bounded(rng: &mut Rng, world: &World, shape: Shape) {
    let longer = Shape {
        turns: shape.turns * LONGER,
        ..shape
    };
    let mut writes = Rng::derive(rng.below(u64::MAX), "warm-accumulated-short");
    let short = driven(
        world,
        "a short accumulated log",
        measured_accumulated(&mut writes, shape),
    );
    let mut writes = Rng::derive(rng.below(u64::MAX), "warm-accumulated-long");
    let long = driven(
        world,
        "a long accumulated log",
        measured_accumulated(&mut writes, longer),
    );
    match (short, long) {
        (Some(Ok((short, _))), Some(Ok(long))) => bounded(
            world,
            "a reopen of a log whose stored keys list every past section",
            shape,
            short,
            long,
        ),
        (Some(Err(error)), _) | (_, Some(Err(error))) => {
            flag(&world.wrong, format!("warm: {error}"));
        }
        _ => {}
    }
}

fn rooted(world: &World, what: &str, shape: Shape, short: Reopen, long: Reopen) {
    if long.root > 2 * short.root {
        flag(
            &world.wrong,
            format!(
                "warm: {what} after {} turns holds {} bytes in its index root, past twice the {} after {} turns",
                shape.turns * LONGER,
                long.root,
                short.root,
                shape.turns
            ),
        );
    }
}

fn bounded(world: &World, what: &str, shape: Shape, short: Reopen, long: (Reopen, u64)) {
    let (long, row_bytes_max) = long;
    let slack_rows = shape.snapshot_rows + shape.page + 2;
    let reads = |reopen: Reopen| {
        (
            reopen.open.rows + reopen.restore.rows,
            reopen.open.bytes + reopen.restore.bytes,
        )
    };
    let (short_rows, short_bytes) = reads(short);
    let (long_rows, long_bytes) = reads(long);
    let resident = |reopen: Reopen| reopen.open.resident.max(reopen.restore.resident);
    let reread = short.records_reread.max(long.records_reread);
    let wrong = if reread > 0 {
        Some(format!(
            "reads {reread} rows again in its first reads after reopen, which read each row once"
        ))
    } else if long_rows > short_rows + slack_rows {
        Some(format!(
            "reads {long_rows} rows, past the {short_rows} rows after {} turns plus {slack_rows}",
            shape.turns
        ))
    } else if long_bytes > short_bytes + slack_rows * row_bytes_max {
        Some(format!(
            "reads {long_bytes} bytes, past the {short_bytes} bytes after {} turns plus {slack_rows} rows of {row_bytes_max} bytes",
            shape.turns
        ))
    } else if long.read_all > short.read_all + slack_rows * row_bytes_max {
        Some(format!(
            "holds {} resident bytes after reading every message, past the {} after {} turns plus {slack_rows} rows of {row_bytes_max} bytes",
            long.read_all, short.read_all, shape.turns
        ))
    } else if let Some(wrong) =
        first_bounded(shape, short, long, slack_rows, slack_rows * row_bytes_max)
    {
        Some(wrong)
    } else if resident(long) > resident(short) + slack_rows * row_bytes_max {
        Some(format!(
            "holds {} resident bytes, past the {} after {} turns plus {slack_rows} rows of {row_bytes_max} bytes",
            resident(long),
            resident(short),
            shape.turns
        ))
    } else {
        None
    };
    if let Some(wrong) = wrong {
        flag(
            &world.wrong,
            format!(
                "warm: {what} after {} turns (snapshot every {} rows, pages of {}) {wrong}",
                shape.turns * LONGER,
                shape.snapshot_rows,
                shape.page
            ),
        );
    }
}

fn first_bounded(
    shape: Shape,
    short: Reopen,
    long: Reopen,
    slack_keys: u64,
    slack_bytes: u64,
) -> Option<String> {
    let receipts = short.receipts.max(long.receipts);
    let (short_loaded, long_loaded) = (short.conversation, long.conversation);
    let past_ends = short.past_ends.max(long.past_ends);
    if receipts > 0 {
        Some(format!(
            "loads {receipts} sealed receipt pages in its first turn, which needs none"
        ))
    } else if long_loaded.keys > short_loaded.keys + slack_keys {
        Some(format!(
            "loads {} conversation payload keys in its first turn, past the {} after {} turns plus {slack_keys}",
            long_loaded.keys, short_loaded.keys, shape.turns
        ))
    } else if long_loaded.bytes > short_loaded.bytes + slack_bytes {
        Some(format!(
            "loads {} conversation payload bytes in its first turn, past the {} after {} turns plus {slack_bytes}",
            long_loaded.bytes, short_loaded.bytes, shape.turns
        ))
    } else if past_ends > 0 {
        Some(format!(
            "reads {past_ends} rows past its sealed segments' recorded ends in its first turn, which needs none"
        ))
    } else if long.first.resident > short.first.resident + slack_bytes {
        Some(format!(
            "holds {} resident bytes after its first turn, past the {} after {} turns plus {slack_bytes}",
            long.first.resident, short.first.resident, shape.turns
        ))
    } else {
        None
    }
}

pub(crate) fn run(rng: &mut Rng, world: &World) {
    let shape = Shape {
        turns: rng.range(TURNS.start, TURNS.end),
        snapshot_rows: rng.range(SNAPSHOT_ROWS.start, SNAPSHOT_ROWS.end),
        page: rng.range(PAGE_MESSAGES.start, PAGE_MESSAGES.end),
        compact: rng.range(COMPACT_TURNS.start, COMPACT_TURNS.end),
    };
    let longer = Shape {
        turns: shape.turns * LONGER,
        ..shape
    };
    let mut writes = Rng::derive(rng.below(u64::MAX), "warm-short");
    let short = driven(world, "a short log", measured(&mut writes, shape));
    let mut writes = Rng::derive(rng.below(u64::MAX), "warm-long");
    let long = driven(world, "a long log", measured(&mut writes, longer));
    match (short, long) {
        (Some(Ok((short, _))), Some(Ok(long))) => bounded(world, "a reopen", shape, short, long),
        (Some(Err(error)), _) | (_, Some(Err(error))) => {
            flag(&world.wrong, format!("warm: {error}"));
        }
        _ => {}
    }
    if world.wrong.read(Option::is_none) {
        accumulated_bounded(rng, world, shape);
    }
    if world.wrong.read(Option::is_none) {
        live_flat(rng, world, shape);
    }
    if world.wrong.read(Option::is_none) {
        agent_fetched(rng, world, shape);
    }
    nanocode::claude::sim::release_formats(true);
    nanocode_turnlog::sim::release_segment_ends(true);
    nanocode_turnlog::sim::release_paged_root(true);
    if world.wrong.read(Option::is_none) {
        agent_bounded(rng, world, shape);
    }
    if world.wrong.read(Option::is_none) {
        cells_bounded(rng, world, shape);
    }
    nanocode_turnlog::sim::release_segment_ends(false);
    nanocode_turnlog::sim::release_paged_root(false);
    nanocode::claude::sim::release_formats(false);
}

pub(crate) fn run_blob_runs(rng: &mut Rng, world: &World) {
    let shape = Shape {
        turns: rng.range(TURNS.start, TURNS.end),
        snapshot_rows: rng.range(SNAPSHOT_ROWS.start, SNAPSHOT_ROWS.end),
        page: rng.range(PAGE_MESSAGES.start, PAGE_MESSAGES.end),
        compact: rng.range(COMPACT_TURNS.start, COMPACT_TURNS.end),
    };
    nanocode::claude::sim::release_formats(true);
    nanocode_turnlog::sim::release_segment_ends(true);
    nanocode_turnlog::sim::release_paged_root(true);
    nanocode_turnlog::sim::release_blob_runs(true);
    agent_bounded(rng, world, shape);
    if world.wrong.read(Option::is_none) {
        cells_bounded(rng, world, shape);
    }
    nanocode_turnlog::sim::release_blob_runs(false);
    nanocode_turnlog::sim::release_segment_ends(false);
    nanocode_turnlog::sim::release_paged_root(false);
    nanocode::claude::sim::release_formats(false);
}

fn live_flat(rng: &mut Rng, world: &World, shape: Shape) {
    let shape = compacted_turns(rng, shape);
    let longer = Shape {
        turns: shape.turns * LONGER,
        ..shape
    };
    let seed = rng.below(u64::MAX);
    let (turns, row_bytes_max) = match executed(seed, world.clock(), cells::live(seed, longer)) {
        Ok(live) => live,
        Err(error) => {
            flag(&world.wrong, format!("warm: {error}"));
            return;
        }
    };
    let window = usize::try_from(shape.turns).expect("a turn count fits");
    let median = |turns: &[cells::Turned], cost: fn(&Cost) -> u64| {
        let mut costs = turns
            .iter()
            .filter(|turn| turn.snapshots == 0)
            .map(|turn| cost(&turn.cost))
            .collect::<Vec<_>>();
        costs.sort_unstable();
        costs.get(costs.len() / 2).copied()
    };
    let (early, late) = (&turns[..window], &turns[turns.len() - window..]);
    let rows = median(early, |cost| cost.rows).zip(median(late, |cost| cost.rows));
    let bytes = median(early, |cost| cost.bytes).zip(median(late, |cost| cost.bytes));
    let receipts: u64 = turns.iter().map(|turn| turn.receipts).sum();
    let slack_rows = shape.snapshot_rows + shape.page + 2;
    let wrong = if receipts > 0 {
        Some(format!("hydrate {receipts} sealed receipt pages"))
    } else if let Some((early, late)) = rows
        && late > early + slack_rows
    {
        Some(format!(
            "read a median {late} rows in the turns without a snapshot of the last {window}, past the {early} of the first {window} plus {slack_rows}"
        ))
    } else if let Some((early, late)) = bytes
        && late > early + slack_rows * row_bytes_max
    {
        Some(format!(
            "read a median {late} bytes in the turns without a snapshot of the last {window}, past the {early} of the first {window} plus {slack_rows} rows of {row_bytes_max} bytes"
        ))
    } else {
        None
    };
    if let Some(wrong) = wrong {
        flag(
            &world.wrong,
            format!(
                "warm: the {} turns of a live cell session (snapshot every {} rows, pages of {}, compaction every {} turns) {wrong}",
                longer.turns, shape.snapshot_rows, shape.page, shape.compact
            ),
        );
    }
}

fn compacted_turns(rng: &mut Rng, shape: Shape) -> Shape {
    let turns = rng.range(AGENT_TURNS.start, AGENT_TURNS.end);
    Shape {
        turns: turns - turns % shape.compact,
        ..shape
    }
}

fn cells_bounded(rng: &mut Rng, world: &World, shape: Shape) {
    let shape = compacted_turns(rng, shape);
    let longer = Shape {
        turns: shape.turns * LONGER,
        ..shape
    };
    let seed = rng.below(u64::MAX);
    let short = executed(seed, world.clock(), cells::reopen(seed, shape));
    let long = executed(seed, world.clock(), cells::reopen(seed, longer));
    let flat = unpaged(|| executed(seed, world.clock(), cells::reopen(seed, longer)));
    match (short, long, flat) {
        (Ok((short, _)), Ok(long), Ok(flat)) => {
            rooted(world, "a cell session reopen", shape, short, long.0);
            bounded(world, "a cell session reopen", shape, short, long);
            paged_first(world, "a cell session reopen", longer, long, flat);
        }
        (Err(error), _, _) | (_, Err(error), _) | (_, _, Err(error)) => {
            flag(&world.wrong, format!("warm: {error}"));
        }
    }
}

fn agent_bounded(rng: &mut Rng, world: &World, shape: Shape) {
    let shape = compacted_turns(rng, shape);
    let longer = Shape {
        turns: shape.turns * LONGER,
        ..shape
    };
    let seed = rng.below(u64::MAX);
    let short = executed(seed, world.clock(), agent_reopen(seed, shape, false));
    let long = executed(seed, world.clock(), agent_reopen(seed, longer, false));
    let flat = unpaged(|| executed(seed, world.clock(), agent_reopen(seed, longer, false)));
    match (short, long, flat) {
        (Ok((short, _)), Ok(long), Ok(flat)) => {
            rooted(world, "an agent session reopen", shape, short, long.0);
            bounded(world, "an agent session reopen", shape, short, long);
            paged_first(world, "an agent session reopen", longer, long, flat);
        }
        (Err(error), _, _) | (_, Err(error), _) | (_, _, Err(error)) => {
            flag(&world.wrong, format!("warm: {error}"));
        }
    }
}

fn unpaged<T>(work: impl FnOnce() -> T) -> T {
    nanocode_turnlog::sim::release_paged_root(false);
    let done = work();
    nanocode_turnlog::sim::release_paged_root(true);
    done
}

fn paged_first(
    world: &World,
    what: &str,
    shape: Shape,
    (paged, paged_row): (Reopen, u64),
    (flat, flat_row): (Reopen, u64),
) {
    let (paged, flat) = (paged.first, flat.first);
    let reads = PAGED_LEVELS + CO_OWNER_ROUNDS;
    let row_bytes_max = paged_row.max(flat_row);
    if paged.calls > flat.calls + reads || paged.bytes > flat.bytes + reads * row_bytes_max {
        flag(
            &world.wrong,
            format!(
                "warm: {what} after {} turns (snapshot every {} rows, pages of {}) reads {} bytes in {} calls in its first turn with a paged index root, past the {} bytes in {} calls with a flat one plus one read of one row per paged level and one lookup of the co-owners a flat root warms",
                shape.turns,
                shape.snapshot_rows,
                shape.page,
                paged.bytes,
                paged.calls,
                flat.bytes,
                flat.calls
            ),
        );
    }
}

fn agent_fetched(rng: &mut Rng, world: &World, shape: Shape) {
    let wide = Shape {
        turns: shape.turns,
        snapshot_rows: REPORT_SNAPSHOT_ROWS,
        page: REPORT_PAGE_MESSAGES,
        compact: REPORT_COMPACT_TURNS,
    };
    let seed = rng.below(u64::MAX);
    match executed(seed, world.clock(), agent_reopen(seed, wide, true)) {
        Ok((reopen, _)) if reopen.load.calls > reopen.load.fetches => flag(
            &world.wrong,
            format!(
                "warm: a session load after {} turns (snapshot every {} rows) read its sections in {} row range calls over {} fetches, one call each",
                wide.turns, wide.snapshot_rows, reopen.load.calls, reopen.load.fetches
            ),
        ),
        Ok((reopen, _)) if reopen.load.kept > 0 => flag(
            &world.wrong,
            format!(
                "warm: {IDLE_WRITERS} idle writers keep {} bytes of decoded rows after their session loads after {} turns, none",
                reopen.load.kept, wide.turns
            ),
        ),
        Ok((reopen, _)) if reopen.load.idle_rows > 0 => flag(
            &world.wrong,
            format!(
                "warm: {IDLE_WRITERS} idle writers keep {} decoded rows ({} bytes) after a finish that retains {RETAIN_FINISHED} turns and a read of the session's turns outside a load after {} turns, none",
                reopen.load.idle_rows, reopen.load.idle_bytes, wide.turns
            ),
        ),
        Ok((reopen, _)) if reopen.load.held < reopen.load.folded + reopen.load.cached_rows => {
            flag(
                &world.wrong,
                format!(
                    "warm: {IDLE_WRITERS} idle writers report {} held bytes after {} turns, under their folds' {} bytes and cached rows' {} bytes",
                    reopen.load.held, wide.turns, reopen.load.folded, reopen.load.cached_rows
                ),
            );
        }
        Ok((reopen, _)) if reopen.load.budgeted.rows > reopen.load.budgeted.unbudgeted_rows => {
            flag(
                &world.wrong,
                format!(
                    "warm: a session load after {} turns read {} rows under a memory budget of {} bytes, {LOAD_BUDGET_PER_HELD_BYTE}x the rows it reads, past the {} rows it read without a budget",
                    wide.turns,
                    reopen.load.budgeted.rows,
                    reopen.load.budgeted.bytes_max,
                    reopen.load.budgeted.unbudgeted_rows
                ),
            )
        }
        Ok((reopen, _)) if reopen.load.decodes > reopen.load.decoded => flag(
            &world.wrong,
            format!(
                "warm: a session load after {} turns decoded {} linked rows {} times, each once",
                wide.turns, reopen.load.decoded, reopen.load.decodes
            ),
        ),
        Ok(_) => {}
        Err(error) => flag(&world.wrong, format!("warm: {error}")),
    }
}

fn executed<T>(
    seed: u64,
    clock: &Arc<Clock>,
    work: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    let done = RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, "warm-report"));
    let task: Task<'_> = Box::pin(async {
        done.replace(Some(work.await));
    });
    match executor.run(vec![task], None) {
        Ended::Finished => done
            .into_inner()
            .unwrap_or_else(|| Err("the reopen answered nothing".to_owned())),
        ended => Err(format!("the reopen ended {ended:?}")),
    }
}

struct Agent {
    log: Arc<OneLog>,
    runtime: Nanocode,
    agent: Option<nanocode::Agent>,
    sink: Arc<dyn CellJournalSink>,
}

fn claude(log: &Arc<OneLog>, model: &Arc<Model>) -> Result<Nanocode, String> {
    let store = nanocode::session_store(log.store()).map_err(|error| error.to_string())?;
    memory::claude_runtime(model, Some(store), memory::tools())
}

async fn agent_turn(agent: &Agent, model: &Model, rng: &mut Rng, at: u64) -> Result<(), String> {
    let request = submitted(&agent.log, rng, at).await?;
    model.begin(at);
    memory::prompt(agent.agent.as_ref().ok_or("no agent")?, at).await?;
    finished(&agent.log, &*agent.sink, rng, &request, at).await
}

async fn agent_reopen(seed: u64, shape: Shape, loaded: bool) -> Result<(Reopen, u64), String> {
    let host = Host::new();
    let mut rng = Rng::derive(seed, "warm-agent");
    let model = Arc::new(
        Model::sized(
            &memory::BACKENDS[0],
            AGENT_ROUNDS,
            AGENT_BLOB_BYTES.start,
            AGENT_BLOB_BYTES.end,
            seed,
        )
        .compacting(shape.compact),
    );
    let log = opened(&host, shape).await?;
    let runtime = claude(&log, &model)?;
    let spawned = memory::claude_spawn(&runtime, true).await?;
    let agent = Agent {
        sink: log.sink(),
        log,
        runtime,
        agent: Some(spawned),
    };
    for at in 0..shape.turns {
        agent_turn(&agent, &model, &mut rng, at).await?;
    }
    memory::close(agent.agent).await;
    drop(agent.runtime.shutdown().await);
    drop(agent.sink);
    let mut store = agent.log.store();
    store
        .flush()
        .await
        .map_err(|error| format!("the log does not flush: {error}"))?;
    drop(store);
    drop(agent.log);
    let before = host.meter.cost();
    let log = opened(&host, shape).await?;
    let open = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    let before = host.meter.cost();
    let runtime = claude(&log, &model)?;
    let reopened = memory::reopen(&runtime, None, memory::Reopen::Open).await?;
    let restore = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    let agent = Agent {
        sink: log.sink(),
        log,
        runtime,
        agent: Some(reopened),
    };
    let before = host.meter.cost();
    let live = memory::Heap::reset_peak();
    let pages = nanocode_durability::sim::hydrated_receipt_pages();
    let conversed = nanocode::claude::sim::conversation_loaded();
    let scanned = nanocode_turnlog::sim::segment_rows_past_ends();
    agent_turn(&agent, &model, &mut rng, shape.turns).await?;
    let conversation = Loaded::since(conversed);
    let heap = memory::Heap::count().peak.saturating_sub(live) as u64;
    let receipts = nanocode_durability::sim::hydrated_receipt_pages() - pages;
    let past_ends = nanocode_turnlog::sim::segment_rows_past_ends() - scanned;
    let first = host
        .meter
        .cost()
        .since(before, agent.log.read(Fold::resident_bytes).await);
    memory::close(agent.agent).await;
    drop(agent.runtime.shutdown().await);
    let root = root_bytes(&host).await?;
    let row_bytes = row_bytes_max(&host).await?;
    drop(agent.sink);
    let mut store = agent.log.store();
    store
        .flush()
        .await
        .map_err(|error| format!("the log does not flush: {error}"))?;
    drop(store);
    drop(agent.log);
    let load = if loaded {
        session_load(&host, shape, &mut rng).await?
    } else {
        Fetched::default()
    };
    let reopen = Reopen {
        records_reread: 0,
        root,
        open,
        restore,
        read_all: restore.resident,
        first,
        heap,
        receipts,
        conversation,
        past_ends,
        load,
    };
    Ok((reopen, row_bytes))
}

async fn stored_reopen(
    seed: u64,
    shape: Shape,
    accumulated: bool,
) -> Result<(Reopen, u64), String> {
    let host = Host::new();
    let mut rng = Rng::derive(seed, "warm-stored");
    nanocode_turnlog::sim::accumulate_stored_keys(accumulated);
    let wrote = written(&host, &mut rng, shape).await;
    nanocode_turnlog::sim::accumulate_stored_keys(false);
    wrote?;
    let reopen = reopened(&host, shape, true).await?;
    Ok((reopen, row_bytes_max(&host).await?))
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    Stored,
    Accumulated,
    Agent,
    Cells,
}

fn report(seed: u64, mode: Mode, turns: u64, loaded: bool) -> Result<Reopen, String> {
    let shape = Shape {
        turns,
        snapshot_rows: REPORT_SNAPSHOT_ROWS,
        page: REPORT_PAGE_MESSAGES,
        compact: REPORT_COMPACT_TURNS,
    };
    let clock = Clock::new();
    crate::host::entered(seed, &clock, || {
        let measured = match mode {
            Mode::Agent => executed(seed, &clock, agent_reopen(seed, shape, loaded)),
            Mode::Stored => executed(seed, &clock, stored_reopen(seed, shape, false)),
            Mode::Accumulated => executed(seed, &clock, stored_reopen(seed, shape, true)),
            Mode::Cells => executed(seed, &clock, cells::reopen(seed, shape)),
        };
        measured.map(|(reopen, _)| reopen)
    })
}

fn held_report(turns: u64) -> Result<(), String> {
    let shape = Shape {
        turns,
        snapshot_rows: REPORT_SNAPSHOT_ROWS,
        page: REPORT_PAGE_MESSAGES,
        compact: REPORT_COMPACT_TURNS,
    };
    let clock = Clock::new();
    let (_, _, idle) = crate::host::entered(1, &clock, || {
        executed(1, &clock, cells::reopen_idle(1, shape))
    })?;
    let reported = idle.journals + idle.store;
    println!(
        "HELD turns={turns} mode=Cells opened_held={} opened_heap={} journals_held={} store_held={} reported_held={reported} idle_heap={} reported_per_heap={:.4}",
        idle.opened,
        idle.opened_heap,
        idle.journals,
        idle.store,
        idle.heap,
        reported as f64 / idle.heap as f64
    );
    Ok(())
}

fn live_report(args: &[String]) -> std::process::ExitCode {
    let marks = args
        .iter()
        .filter_map(|arg| arg.parse::<u64>().ok())
        .collect::<Vec<_>>();
    let Some(&turns) = marks.iter().max() else {
        return std::process::ExitCode::SUCCESS;
    };
    let shape = Shape {
        turns,
        snapshot_rows: REPORT_SNAPSHOT_ROWS,
        page: REPORT_PAGE_MESSAGES,
        compact: REPORT_COMPACT_TURNS,
    };
    let clock = Clock::new();
    let live = crate::host::entered(1, &clock, || executed(1, &clock, cells::live(1, shape)));
    match live {
        Ok((turned, _)) => {
            let window = usize::try_from(REPORT_COMPACT_TURNS).expect("a turn count fits");
            for mark in marks.into_iter().filter(|mark| *mark > 0) {
                let at = usize::try_from(mark).expect("a turn index fits");
                let turn = &turned[at - 1];
                let recent = &turned[at.saturating_sub(window)..at];
                println!(
                    "LIVE turn={mark} calls={} rows={} bytes={} receipt_pages={} snapshots={} last_{window}_max_rows={} last_{window}_max_bytes={}",
                    turn.cost.calls,
                    turn.cost.rows,
                    turn.cost.bytes,
                    turn.receipts,
                    turn.snapshots,
                    recent.iter().map(|turn| turn.cost.rows).max().unwrap_or(0),
                    recent.iter().map(|turn| turn.cost.bytes).max().unwrap_or(0)
                );
            }
            std::process::ExitCode::SUCCESS
        }
        Err(error) => {
            println!("LIVE failed: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

pub fn main(args: &[String]) -> std::process::ExitCode {
    if args.iter().any(|arg| arg == "--writeset") {
        return writeset::main(args);
    }
    if args.iter().any(|arg| arg == "--live") {
        return live_report(args);
    }
    let mode = if args.iter().any(|arg| arg == "--agent") {
        Mode::Agent
    } else if args.iter().any(|arg| arg == "--cells") {
        Mode::Cells
    } else if args.iter().any(|arg| arg == "--accumulated") {
        Mode::Accumulated
    } else {
        Mode::Stored
    };
    memory::Heap::start();
    let released = args.iter().any(|arg| arg == "--released");
    nanocode::claude::sim::release_formats(released);
    nanocode_turnlog::sim::release_segment_ends(released);
    nanocode_turnlog::sim::release_paged_root(released);
    let loaded = args.iter().any(|arg| arg == "--load");
    if let Some(writers) = args
        .iter()
        .find_map(|arg| arg.strip_prefix("--writers="))
        .and_then(|writers| writers.parse::<usize>().ok())
    {
        WRITERS.store(writers, Ordering::Relaxed);
    }
    for turns in args.iter().filter_map(|arg| arg.parse::<u64>().ok()) {
        match report(1, mode, turns, loaded) {
            Ok(Reopen {
                root,
                open,
                restore,
                first,
                heap,
                receipts,
                conversation,
                past_ends,
                load,
                ..
            }) => {
                if loaded {
                    println!(
                        "LOAD turns={turns} mode={mode:?} load_ms={:.1} statements={} rows={} bytes={} linked_decodes={} range_calls={} budget_bytes={} unbudgeted_rows={} budgeted_rows={} writers={} kept_after_load={} idle_rows={} idle_bytes={} loaded_heap_per_writer={} idle_heap_per_writer={} folded_per_writer={} cached_rows_per_writer={} held_per_writer={} held_of_idle_heap={:.2}",
                        load.micros as f64 / 1000.0,
                        load.statements,
                        load.rows,
                        load.bytes,
                        load.decodes,
                        load.calls,
                        load.budgeted.bytes_max,
                        load.budgeted.unbudgeted_rows,
                        load.budgeted.rows,
                        load.writers,
                        load.kept,
                        load.idle_rows,
                        load.idle_bytes,
                        load.loaded_heap / load.writers,
                        load.idle_heap / load.writers,
                        load.folded / load.writers,
                        load.cached_rows / load.writers,
                        load.held / load.writers,
                        load.held as f64 / load.idle_heap as f64
                    );
                }
                println!(
                    "WARM turns={turns} mode={mode:?} root={root} open_calls={} open_rows={} open_bytes={} open_resident={} restore_calls={} restore_rows={} restore_bytes={} restore_resident={} first_calls={} first_rows={} first_bytes={} first_resident={} first_heap={heap} first_receipt_pages={receipts} first_conversation_keys={} first_conversation_bytes={} first_rows_past_ends={past_ends}",
                    open.calls,
                    open.rows,
                    open.bytes,
                    open.resident,
                    restore.calls,
                    restore.rows,
                    restore.bytes,
                    restore.resident,
                    first.calls,
                    first.rows,
                    first.bytes,
                    first.resident,
                    conversation.keys,
                    conversation.bytes
                );
            }
            Err(error) => {
                println!("WARM turns={turns} mode={mode:?} failed: {error}");
                return std::process::ExitCode::FAILURE;
            }
        }
        if matches!(mode, Mode::Cells)
            && let Err(error) = held_report(turns)
        {
            println!("HELD turns={turns} mode={mode:?} failed: {error}");
            return std::process::ExitCode::FAILURE;
        }
    }
    std::process::ExitCode::SUCCESS
}
