use std::{collections::BTreeMap, fmt::Debug, ops::Range, sync::Arc};

use nanocode_code_mode::code_mode::{
    CELL_JOURNAL_VERSION, CellJournal, CellJournalHeader, CellJournalSink, CellJournalUpdate,
    JournalEntry, JournaledCall, JournaledCallState,
};
use nanocode_gatelog::MemoryGates;
use nanocode_gates::cells::GateCells;
use serde_json::json;

use crate::rng::Rng;
use crate::threadscope::{ThreadScopeStats, World, driven, flag};

const OPS: Range<u64> = 40..160;
const SESSIONS: u64 = 2;
const CELLS: u64 = 3;
const CATALOGS: u64 = 2;
const ENTRIES_MAX: u64 = 3;
const FINISH_PPM: u64 = 200_000;
const REOPEN_PPM: u64 = 60_000;

/// An in-memory oracle that tracks what GateCells should contain.
#[derive(Clone, Default)]
struct Oracle {
    cells: BTreeMap<(String, u64), Vec<CellJournalUpdate>>,
    unwritten: BTreeMap<(String, u64), Vec<CellJournalUpdate>>,
    stored: BTreeMap<String, String>,
}

impl Oracle {
    fn save(&mut self, update: CellJournalUpdate) -> Result<(), String> {
        let key = (update.session_id.clone(), update.cell_id);
        if update.header.is_some() {
            self.written(&key.0);
            self.cells.insert(key, vec![update]);
            return Ok(());
        }
        let Some(updates) = self.cells.get_mut(&key) else {
            return Err(format!(
                "cell {} has no journal to continue",
                update.cell_id
            ));
        };
        updates.push(update);
        self.written(&key.0);
        Ok(())
    }

    fn written(&mut self, session_id: &str) {
        self.unwritten.retain(|(session, _), _| session != session_id);
    }

    fn forget(&mut self, session_id: &str, cell_id: u64) {
        let key = (session_id.to_owned(), cell_id);
        let Some(updates) = self.cells.remove(&key) else {
            return;
        };
        if updates.iter().any(|update| update.finished) {
            self.unwritten.insert(key, updates);
        } else {
            self.written(session_id);
        }
    }

    fn load(&self, session_id: &str) -> Vec<CellJournal> {
        self.cells
            .iter()
            .filter(|((s, _), _)| s == session_id)
            .filter_map(|((_, _), updates)| CellJournal::fold(updates.iter().cloned()))
            .collect()
    }

    fn save_stored(&mut self, session_id: &str, stored: String) {
        self.stored.insert(session_id.to_owned(), stored);
    }

    fn load_stored(&self, session_id: &str) -> Option<String> {
        self.stored.get(session_id).cloned()
    }
}

struct Sides {
    sink: Arc<dyn CellJournalSink>,
    oracle: Oracle,
    store: Arc<MemoryGates>,
}

#[derive(Default)]
struct Writer {
    seq: u64,
    entries: usize,
    open: bool,
    next_id: u64,
}

fn shown<T: Debug>(answer: &Option<T>) -> String {
    format!("{answer:?}")
}

fn open_sides(_world: &World, store: Arc<MemoryGates>, oracle: Oracle) -> Option<Sides> {
    let cells = GateCells::new_sync(Arc::clone(&store) as Arc<dyn nanocode_gatelog::GateStore + Send + Sync>);
    Some(Sides {
        sink: Arc::clone(&cells) as Arc<dyn CellJournalSink>,
        oracle,
        store,
    })
}

fn reopened(world: &World, sides: Sides) -> Option<Sides> {
    // Drop the GateCells and re-create on the same store.
    // The persisted state in MemoryGates should survive.
    let store = sides.store;
    let oracle = sides.oracle;
    drop(sides.sink);
    let mut sides = open_sides(world, store, oracle)?;
    let unwritten = std::mem::take(&mut sides.oracle.unwritten);
    for ((session, cell), updates) in unwritten {
        if let Some(Ok(Some(_))) = driven(world, "a load", sides.sink.load_cell(&session, cell)) {
            sides.oracle.cells.insert((session, cell), updates);
        }
    }
    Some(sides)
}

fn header(rng: &mut Rng, cell: u64) -> CellJournalHeader {
    let catalog = rng.below(CATALOGS);
    CellJournalHeader {
        version: CELL_JOURNAL_VERSION,
        origin_call_id: format!("origin{cell}"),
        script: format!("script {cell}"),
        tools: [json!({ "name": format!("tool{catalog}") })].into(),
        stored: BTreeMap::new(),
        started_at_ms: None,
        prelude: false,
        yield_time_ms: 0,
        max_output_tokens: None,
    }
}

fn entries(rng: &mut Rng, writer: &mut Writer) -> (Vec<JournalEntry>, Vec<JournaledCall>) {
    let mut entries = Vec::new();
    let mut calls = Vec::new();
    for _ in 0..rng.below(ENTRIES_MAX + 1) {
        let id = writer.next_id;
        match rng.below(3) {
            0 => {
                writer.next_id += 1;
                entries.push(JournalEntry::Call {
                    id,
                    name: "deploy".to_owned(),
                    input: json!({ "id": id }),
                    host: false,
                });
                calls.push(JournaledCall {
                    id,
                    call_id: format!("call{id}"),
                    name: "deploy".to_owned(),
                    input: json!({ "id": id }),
                    host: false,
                    state: JournaledCallState::Running,
                });
            }
            1 if id > 0 => entries.push(JournalEntry::Result {
                id: id - 1,
                encoded: format!("result{id}"),
                success: true,
            }),
            _ => entries.push(JournalEntry::Timeout {
                id,
                delay_ms: 10,
                at_ms: id,
            }),
        }
    }
    (entries, calls)
}

fn update(rng: &mut Rng, writers: &mut BTreeMap<(u64, u64), Writer>) -> CellJournalUpdate {
    let (session, cell) = (rng.below(SESSIONS), rng.below(CELLS));
    let writer = writers.entry((session, cell)).or_default();
    let header = (!writer.open).then(|| header(rng, cell));
    if header.is_some() {
        *writer = Writer::default();
        writer.open = true;
    }
    let (entries, calls) = entries(rng, writer);
    let finished = rng.chance(FINISH_PPM);
    let update = CellJournalUpdate {
        session_id: format!("s{session}"),
        cell_id: cell,
        seq: writer.seq,
        header,
        entries_from: writer.entries,
        entries,
        calls: calls.into_iter().map(Arc::new).collect(),
        observer_call_id: None,
        observer_yield_ms: None,
        observer_since_ms: None,
        content_returned: 0,
        finished,
    };
    writer.seq += 1;
    writer.entries += update.entries.len();
    writer.open = !finished;
    update
}

fn op(
    rng: &mut Rng,
    world: &World,
    sides: &mut Sides,
    writers: &mut BTreeMap<(u64, u64), Writer>,
    id: u64,
) -> (&'static str, String, String) {
    let session = format!("s{}", rng.below(SESSIONS));
    let cell = rng.below(CELLS);
    let sink = &sides.sink;
    match rng.below(6) {
        0..=2 => {
            let update = update(rng, writers);
            let ours = shown(&driven(world, "a save", sink.save(update.clone())));
            let theirs = format!("{:?}", Some(sides.oracle.save(update)));
            ("save", ours, theirs)
        }
        3 => {
            writers.remove(&(session[1..].parse().expect("a session index"), cell));
            driven(world, "a forget", sink.forget(&session, cell));
            sides.oracle.forget(&session, cell);
            ("forget", String::new(), String::new())
        }
        4 => {
            let stored = format!("stored{id}");
            let ours = shown(&driven(
                world,
                "a save",
                sink.save_stored(&session, stored.clone()),
            ));
            sides.oracle.save_stored(&session, stored);
            let theirs = format!("{:?}", Some(Ok::<(), String>(())));
            ("save_stored", ours, theirs)
        }
        _ => {
            let ours = shown(&driven(world, "a load", sink.load_cell(&session, cell)));
            let theirs_journal = sides.oracle.load(&session).into_iter().find(|j| j.cell_id == cell);
            let theirs = format!("{:?}", Some(Ok::<Option<CellJournal>, String>(theirs_journal)));
            ("load_cell", ours, theirs)
        }
    }
}

fn compared(world: &World, sides: &mut Sides, step: u64) {
    for session in 0..SESSIONS {
        let session = format!("s{session}");
        let ours = shown(&driven(world, "a load", sides.sink.load(&session)));
        let theirs = format!("{:?}", Some(Ok::<Vec<CellJournal>, String>(sides.oracle.load(&session))));
        if ours != theirs {
            flag(
                &world.wrong,
                format!(
                    "journals: after step {step} GateCells load of {session} is {ours} but oracle says {theirs}"
                ),
            );
            return;
        }
        let ours_stored = shown(&driven(world, "a load", sides.sink.load_stored(&session)));
        let theirs_stored = format!("{:?}", Some(Ok::<Option<String>, String>(sides.oracle.load_stored(&session))));
        if ours_stored != theirs_stored {
            flag(
                &world.wrong,
                format!(
                    "journals: after step {step} GateCells stored of {session} is {ours_stored} but oracle says {theirs_stored}"
                ),
            );
            return;
        }
    }
}

pub(crate) fn run(rng: &mut Rng, world: &World, stats: &mut ThreadScopeStats) {
    let store = Arc::new(MemoryGates::new());
    let mut writers = BTreeMap::new();
    let Some(mut sides) = open_sides(world, store, Oracle::default()) else {
        return;
    };
    let mut _generation = 0_u64;
    for step in 0..rng.range(OPS.start, OPS.end) {
        if rng.chance(REOPEN_PPM) {
            _generation += 1;
            stats.journal_reopens += 1;
            let Some(next) = reopened(world, sides) else {
                return;
            };
            sides = next;
            continue;
        }
        stats.journal_ops += 1;
        let (what, ours, theirs) = op(rng, world, &mut sides, &mut writers, step);
        if ours != theirs {
            flag(
                &world.wrong,
                format!(
                    "journals: step {step} {what} answers {ours} on GateCells but {theirs} on oracle"
                ),
            );
            return;
        }
        compared(world, &mut sides, step);
        if world.wrong.read(Option::is_some) {
            return;
        }
    }
}

