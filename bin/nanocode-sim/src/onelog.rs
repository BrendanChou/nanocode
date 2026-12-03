use std::collections::{BTreeMap, BTreeSet};

pub use crate::dlog::*;

use crate::dlog::{LiveSeqs, Log, Point, Protections, RESTART_CAP, RESTART_SEQ_GAP, Record};

#[derive(Default)]
struct Written {
    since_snapshot: u64,
    snapshot: Option<u64>,
}

pub struct OneLog {
    buffered: BTreeMap<String, Vec<Record>>,
    pending: BTreeMap<String, u64>,
    protections: Protections,
    seals: bool,
    unsealed: BTreeSet<String>,
    written: BTreeMap<String, Written>,
}

impl OneLog {
    pub const fn new(protections: Protections, seals: bool) -> Self {
        Self {
            buffered: BTreeMap::new(),
            pending: BTreeMap::new(),
            protections,
            seals,
            unsealed: BTreeSet::new(),
            written: BTreeMap::new(),
        }
    }
}

fn len(body: &str) -> u64 {
    u64::try_from(body.len()).expect("a body length fits in u64")
}

impl TurnDurability for OneLog {
    fn event_id(&mut self, scope: &str, state: &mut ScopeState) -> Option<EventId> {
        if self.protections.live_seqs == LiveSeqs::Temporary {
            return None;
        }
        if self.pending.contains_key(scope) {
            self.unsealed.insert(scope.to_owned());
        }
        let id = (0, state.next_event);
        state.next_event += 1;
        Some(id)
    }

    fn load(&mut self, log: &mut dyn Log, scope: &str) -> ScopeState {
        let scan = log.scan(scope);
        let mut written = Written::default();
        let mut state = scan.snap.as_ref().map_or_else(ScopeState::default, |snap| {
            written.snapshot = Some(len(&snap.body));
            ScopeState::restore(&snap.body)
        });
        for row in &scan.rows {
            written.since_snapshot += len(&row.body);
            state.apply_row(row.seq, &decode(&row.body));
        }
        if matches!(self.protections.live_seqs, LiveSeqs::Floor | LiveSeqs::Gap) {
            state.next_event = state.next_event.max(state.floor) + RESTART_SEQ_GAP;
        }
        if self.protections.live_seqs == LiveSeqs::Floor {
            self.pending.insert(scope.to_owned(), state.next_event);
        }
        self.written.insert(scope.to_owned(), written);
        state
    }

    fn point(
        &mut self,
        log: &mut dyn Log,
        scope: &str,
        point: Point,
        state: &mut ScopeState,
    ) -> Option<Appended> {
        let floor = self.pending.get(scope).copied().filter(|_| self.seals);
        let writes = match point {
            Point::Seal => floor.is_some(),
            _ => self.protections.writes(point, state.restarts > 0),
        };
        let kind = if point != Point::Seal && !self.protections.writes(point, false) {
            Kind::Progress
        } else {
            point.kind()
        };
        if !writes {
            return None;
        }
        let mut records = self.buffered.remove(scope).unwrap_or_default();
        if let Some(seq) = floor {
            records.push(Record::Floor { seq });
            self.pending.remove(scope);
            self.unsealed.remove(scope);
        }
        if records.is_empty() {
            return None;
        }
        let body = encode(&records);
        let body_len = len(&body);
        let seq = log.append(scope, body);
        let mut events = Vec::new();
        let unnumbered = state.events.iter().filter(|(id, _)| id.is_none()).count();
        let mut index = 0;
        for record in &records {
            if let Record::Event { id, text } = record {
                if id.is_none() {
                    events.push(((seq, index), text.clone()));
                }
                index += 1;
            }
        }
        let first = state.events.len() - unnumbered;
        for (slot, (id, _)) in state.events[first..].iter_mut().zip(&events) {
            *slot = (Some(*id), slot.1.clone());
        }
        state.count_row(&records);
        let written = self.written.entry(scope.to_owned()).or_default();
        written.since_snapshot += body_len;
        let mut snapshot = false;
        if self.protections.snapshot {
            let body = state.snapshot();
            let cold = written.snapshot.unwrap_or(0) + written.since_snapshot;
            if cold > 2 * len(&body) {
                written.snapshot = Some(len(&body));
                written.since_snapshot = 0;
                log.snapshot(scope, seq, body);
                snapshot = true;
            }
        }
        Some(Appended {
            events,
            kind,
            parts: 0,
            seq,
            snapshot,
        })
    }

    fn record(&mut self, scope: &str, record: Record) {
        self.buffered
            .entry(scope.to_owned())
            .or_default()
            .push(record);
    }

    fn restart(&mut self, _scope: &str, state: &ScopeState) -> Decision {
        if !self.protections.restart {
            return Decision::Resume(None);
        }
        if state.restarts >= RESTART_CAP {
            return Decision::Fail;
        }
        Decision::Resume(Some(Record::Restart {
            attempt: state.restarts + 1,
            floor: state.next_event,
        }))
    }

    fn unsealed(&mut self) -> Vec<String> {
        std::mem::take(&mut self.unsealed).into_iter().collect()
    }
}

pub(crate) async fn parts(
    host: std::sync::Arc<dyn nanocode::turnlog::LogHost>,
    scope: &str,
    policy: nanocode::turnlog::Policy,
) -> nanocode::durability::Result<nanocode::turnlog::Parts> {
    let log = nanocode::turnlog::thread_scope_sim::open(host, scope, policy).await?;
    let store = nanocode::session_store(log.store())?.with_logged_prompts();
    let journals = log.journals().await?;
    Ok(nanocode::turnlog::Parts {
        gate: log.gate(),
        journals,
        log,
        store,
    })
}
