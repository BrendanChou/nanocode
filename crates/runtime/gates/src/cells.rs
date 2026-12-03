#[cfg(not(target_family = "wasm"))]
use std::collections::{BTreeMap, HashMap, HashSet};
#[cfg(not(target_family = "wasm"))]
use std::sync::Arc;

#[cfg(not(target_family = "wasm"))]
use nanocode_gatelog::formats::CELLS_VERSION;
#[cfg(not(target_family = "wasm"))]
use nanocode_gatelog::{GateStore, Session};
#[cfg(not(target_family = "wasm"))]
use nanocode_sync::{Actor, Atom};
#[cfg(not(target_family = "wasm"))]
use nanocode_tool_host::code_mode::{
    CellJournal, CellJournalHeader, CellJournalSink, CellJournalUpdate,
};
#[cfg(not(target_family = "wasm"))]
use nanocode_tool_host::embedded::HostFuture;
#[cfg(not(target_family = "wasm"))]
use serde::{Deserialize, Serialize};

pub const CELL_TOOLS: [&str; 2] = ["exec", "wait"];

#[must_use]
pub fn replayed(tool: &str) -> bool {
    CELL_TOOLS.contains(&tool) && !crate::sim::mutated(crate::sim::Mutation::CellsRedispatched)
}

#[cfg(not(target_family = "wasm"))]
#[derive(Default, Deserialize, Serialize)]
pub struct Cells {
    cells: BTreeMap<u64, Vec<CellJournalUpdate>>,
    stored: Option<String>,
}

#[cfg(not(target_family = "wasm"))]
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

#[cfg(not(target_family = "wasm"))]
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

#[cfg(not(target_family = "wasm"))]
#[derive(Default)]
enum Held {
    #[default]
    Unread,
    Read(Cells),
}

#[cfg(not(target_family = "wasm"))]
type Gates = Arc<dyn GateStore + Send + Sync>;

#[cfg(not(target_family = "wasm"))]
pub struct GateCells {
    store: Gates,
    sessions: Arc<Atom<HashMap<String, Actor<Held>>>>,
}

#[cfg(not(target_family = "wasm"))]
impl GateCells {
    #[must_use]
    pub fn new(store: Gates) -> Arc<Self> {
        Arc::new(Self {
            store,
            sessions: Arc::default(),
        })
    }

    fn session(&self, session_id: &str) -> Result<Actor<Held>, String> {
        let running = |sessions: &HashMap<String, Actor<Held>>| {
            sessions
                .get(session_id)
                .filter(|session| !session.is_stopped())
                .cloned()
        };
        if let Some(session) = self.sessions.read(running) {
            return Ok(session);
        }
        let spawned = Actor::spawn(Held::Unread).map_err(|error| error.to_string())?;
        Ok(self.sessions.update(|sessions| {
            running(sessions).unwrap_or_else(|| {
                sessions.insert(session_id.to_owned(), spawned.clone());
                spawned.clone()
            })
        }))
    }

    fn with<R: Send + 'static>(
        &self,
        session_id: &str,
        change: impl FnOnce(&mut Cells) -> Result<(R, bool), String> + Send + 'static,
    ) -> HostFuture<'static, Result<R, String>> {
        let store = Arc::clone(&self.store);
        let session = self.session(session_id);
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
}

#[cfg(not(target_family = "wasm"))]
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
