#[cfg(not(nanocode_gates_only))]
use std::collections::{BTreeMap, HashMap, HashSet};
#[cfg(not(nanocode_gates_only))]
use std::sync::Arc;

#[cfg(not(nanocode_gates_only))]
use nanocode_gatelog::formats::CELLS_VERSION;
#[cfg(not(nanocode_gates_only))]
use nanocode_gatelog::{GateStore, Session};
#[cfg(not(nanocode_gates_only))]
use nanocode_sync::{Actor, Atom};
#[cfg(not(nanocode_gates_only))]
use nanocode_tool_host::code_mode::{
    CellJournal, CellJournalHeader, CellJournalSink, CellJournalUpdate,
};
#[cfg(not(nanocode_gates_only))]
use nanocode_tool_host::embedded::HostFuture;
#[cfg(not(nanocode_gates_only))]
use serde::{Deserialize, Serialize};

pub const CELL_TOOLS: [&str; 2] = ["exec", "wait"];

#[must_use]
pub fn replayed(tool: &str) -> bool {
    CELL_TOOLS.contains(&tool) && !crate::sim::mutated(crate::sim::Mutation::CellsRedispatched)
}

#[cfg(not(nanocode_gates_only))]
#[derive(Default, Deserialize, Serialize)]
pub struct Cells {
    cells: BTreeMap<u64, Vec<CellJournalUpdate>>,
    stored: Option<String>,
}

#[cfg(not(nanocode_gates_only))]
impl Cells {
    #[must_use]
    pub fn of(journals: Vec<CellJournal>, stored: Option<String>) -> Self {
        if crate::sim::mutated(crate::sim::Mutation::MigrateCellsDropped) {
            return Self::default();
        }
        let cells = journals
            .into_iter()
            .map(|journal| (journal.cell_id, vec![whole(journal)]))
            .collect();
        Self { cells, stored }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cells.is_empty() && self.stored.is_none()
    }

    pub fn encode(&self) -> Result<Vec<u8>, String> {
        let json = serde_json::to_vec(self).map_err(|error| error.to_string())?;
        let mut body = Vec::with_capacity(1 + json.len());
        body.push(CELLS_VERSION);
        body.extend_from_slice(&json);
        Ok(body)
    }

    pub fn decode(body: &[u8]) -> Result<Self, String> {
        match body.split_first() {
            Some((&CELLS_VERSION, json)) => {
                serde_json::from_slice(json).map_err(|error| error.to_string())
            }
            Some((version, _)) => Err(format!(
                "Code Mode cell journals are version {version}, not {CELLS_VERSION}"
            )),
            None => Err("a Code Mode cell journal body is empty".to_owned()),
        }
    }

    pub(crate) fn calls(&self) -> HashSet<String> {
        self.journals()
            .into_iter()
            .flat_map(|journal| {
                std::iter::once(journal.origin_call_id).chain(journal.observer_call_id)
            })
            .collect()
    }

    fn journals(&self) -> Vec<CellJournal> {
        self.cells
            .values()
            .filter_map(|updates| CellJournal::fold(updates.iter().cloned()))
            .collect()
    }

    fn save(&mut self, update: CellJournalUpdate) -> Result<(), String> {
        if update.header.is_some() {
            self.cells.insert(update.cell_id, vec![update]);
            return Ok(());
        }
        let Some(updates) = self.cells.get_mut(&update.cell_id) else {
            return Err(format!(
                "cell {} has no journal to continue",
                update.cell_id
            ));
        };
        updates.push(update);
        Ok(())
    }
}

#[cfg(not(nanocode_gates_only))]
fn whole(journal: CellJournal) -> CellJournalUpdate {
    CellJournalUpdate {
        session_id: journal.session_id,
        cell_id: journal.cell_id,
        seq: 0,
        header: Some(CellJournalHeader {
            version: journal.version,
            origin_call_id: journal.origin_call_id,
            script: journal.script,
            tools: journal.tools,
            stored: journal.stored,
            started_at_ms: journal.started_at_ms,
            prelude: journal.prelude,
            yield_time_ms: journal.yield_time_ms,
            max_output_tokens: journal.max_output_tokens,
        }),
        entries_from: 0,
        entries: journal.entries,
        calls: journal.calls.into_iter().map(Arc::new).collect(),
        observer_call_id: journal.observer_call_id,
        observer_yield_ms: journal.observer_yield_ms,
        observer_since_ms: journal.observer_since_ms,
        content_returned: journal.content_returned,
        finished: journal.finished,
    }
}

#[cfg(not(nanocode_gates_only))]
#[derive(Default)]
enum Held {
    #[default]
    Unread,
    Read(Cells),
}

#[cfg(not(nanocode_gates_only))]
type Gates = Arc<dyn GateStore + Send + Sync>;

#[cfg(not(nanocode_gates_only))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Async,
    Sync,
}

#[cfg(not(nanocode_gates_only))]
pub struct GateCells {
    store: Gates,
    async_sessions: Arc<Atom<HashMap<String, Actor<Held>>>>,
    sync_sessions: Arc<Atom<HashMap<String, Arc<nanocode_sync::Slot<Held>>>>>,
    mode: Mode,
}

#[cfg(not(nanocode_gates_only))]
impl GateCells {
    /// Create a GateCells that processes jobs on a tokio Actor task.
    #[must_use]
    pub fn new(store: Gates) -> Arc<Self> {
        Arc::new(Self {
            store,
            async_sessions: Arc::default(),
            sync_sessions: Arc::default(),
            mode: Mode::Async,
        })
    }

    /// Create a GateCells that processes jobs synchronously in the calling
    /// future, for sim executors whose drive() cannot pump Actor tasks.
    #[must_use]
    pub fn new_sync(store: Gates) -> Arc<Self> {
        Arc::new(Self {
            store,
            async_sessions: Arc::default(),
            sync_sessions: Arc::default(),
            mode: Mode::Sync,
        })
    }

    fn session_async(&self, session_id: &str) -> Result<Actor<Held>, String> {
        let running = |sessions: &HashMap<String, Actor<Held>>| {
            sessions
                .get(session_id)
                .filter(|session| !session.is_stopped())
                .cloned()
        };
        if let Some(session) = self.async_sessions.read(running) {
            return Ok(session);
        }
        let spawned = Actor::spawn(Held::Unread).map_err(|error| error.to_string())?;
        Ok(self.async_sessions.update(|sessions| {
            running(sessions).unwrap_or_else(|| {
                let actor = spawned.clone();
                sessions.insert(session_id.to_owned(), spawned.clone());
                actor
            })
        }))
    }

    fn session_sync(&self, session_id: &str) -> Arc<nanocode_sync::Slot<Held>> {
        let existing = |sessions: &HashMap<String, Arc<nanocode_sync::Slot<Held>>>| {
            sessions.get(session_id).cloned()
        };
        if let Some(slot) = self.sync_sessions.read(existing) {
            return slot;
        }
        let created = Arc::new(nanocode_sync::Slot::new(Some(Held::Unread)));
        self.sync_sessions.update(|sessions| {
            existing(sessions).unwrap_or_else(|| {
                let slot = Arc::clone(&created);
                sessions.insert(session_id.to_owned(), created.clone());
                slot
            })
        })
    }

    fn with<R: Send + 'static>(
        &self,
        session_id: &str,
        change: impl FnOnce(&mut Cells) -> Result<(R, bool), String> + Send + 'static,
    ) -> HostFuture<'static, Result<R, String>> {
        match self.mode {
            Mode::Async => self.with_async(session_id, change),
            Mode::Sync => self.with_sync(session_id, change),
        }
    }

    fn with_async<R: Send + 'static>(
        &self,
        session_id: &str,
        change: impl FnOnce(&mut Cells) -> Result<(R, bool), String> + Send + 'static,
    ) -> HostFuture<'static, Result<R, String>> {
        let store = Arc::clone(&self.store);
        let session = self.session_async(session_id);
        let id = Session::new(session_id);
        Box::pin(async move {
            let ran = session?.run(move |held| {
                Box::pin(async move {
                    if let Held::Unread = held {
                        let read = store.cells(&id).await.map_err(|error| error.to_string())?;
                        *held = Held::Read(match read {
                            Some(body) => Cells::decode(&body)?,
                            None => Cells::default(),
                        });
                    }
                    let Held::Read(cells) = held else {
                        return Err("Code Mode cell journals were not read".to_owned());
                    };
                    let (answer, changed) = change(cells)?;
                    if changed {
                        let body = cells.encode()?;
                        if let Err(error) = store.put_cells(&id, &body).await {
                            *held = Held::Unread;
                            return Err(error.to_string());
                        }
                    }
                    Ok(answer)
                })
            });
            ran.await.map_err(|stopped| stopped.to_string())?
        })
    }

    fn with_sync<R: Send + 'static>(
        &self,
        session_id: &str,
        change: impl FnOnce(&mut Cells) -> Result<(R, bool), String> + Send + 'static,
    ) -> HostFuture<'static, Result<R, String>> {
        let store = Arc::clone(&self.store);
        let slot = self.session_sync(session_id);
        let id = Session::new(session_id);
        Box::pin(async move {
            let mut held = slot.take().unwrap_or(Held::Unread);
            if let Held::Unread = &held {
                match store.cells(&id).await {
                    Ok(read) => {
                        held = Held::Read(match read {
                            Some(body) => match Cells::decode(&body) {
                                Ok(cells) => cells,
                                Err(error) => { slot.put(Held::Unread); return Err(error); }
                            },
                            None => Cells::default(),
                        });
                    }
                    Err(error) => { slot.put(Held::Unread); return Err(error.to_string()); }
                }
            }
            let Held::Read(ref mut cells) = held else {
                slot.put(held);
                return Err("Code Mode cell journals were not read".to_owned());
            };
            let (answer, changed) = match change(cells) {
                Ok(pair) => pair,
                Err(error) => { slot.put(held); return Err(error); }
            };
            if changed {
                match cells.encode() {
                    Ok(body) => {
                        if let Err(error) = store.put_cells(&id, &body).await {
                            slot.put(Held::Unread);
                            return Err(error.to_string());
                        }
                    }
                    Err(error) => { slot.put(held); return Err(error); }
                }
            }
            slot.put(held);
            Ok(answer)
        })
    }
}

#[cfg(not(nanocode_gates_only))]
impl CellJournalSink for GateCells {
    fn save(&self, update: CellJournalUpdate) -> HostFuture<'static, Result<(), String>> {
        let session_id = update.session_id.clone();
        self.with(&session_id, move |cells| {
            cells.save(update).map(|()| ((), true))
        })
    }

    fn forget(&self, session_id: &str, cell_id: u64) -> HostFuture<'static, ()> {
        let forgotten = self.with(session_id, move |cells| {
            Ok(((), cells.cells.remove(&cell_id).is_some()))
        });
        Box::pin(async move {
            if let Err(error) = forgotten.await {
                nanocode_trace::warn!(cell_id, %error, "a Code Mode cell journal could not be forgotten");
            }
        })
    }

    fn load(&self, session_id: &str) -> HostFuture<'static, Result<Vec<CellJournal>, String>> {
        self.with(session_id, |cells| Ok((cells.journals(), false)))
    }

    fn save_stored(
        &self,
        session_id: &str,
        stored: String,
    ) -> HostFuture<'static, Result<(), String>> {
        self.with(session_id, move |cells| {
            let changed = cells.stored.as_deref() != Some(stored.as_str());
            cells.stored = Some(stored);
            Ok(((), changed))
        })
    }

    fn load_stored(&self, session_id: &str) -> HostFuture<'static, Result<Option<String>, String>> {
        self.with(session_id, |cells| Ok((cells.stored.clone(), false)))
    }
}
