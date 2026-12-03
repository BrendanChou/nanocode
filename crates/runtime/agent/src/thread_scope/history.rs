use std::{collections::BTreeMap, ops::Range, sync::Arc};

use nanocode_turnlog::{Event, LogHost, Record};

use super::{
    adopt,
    finished::{Key, Moved, PAGE_KEY, Page, Span},
    state::{Legacy, Probe, Probing, ThreadState},
};
use crate::durability::{BlobKey, StoreError, facts::StoredFact};

pub type HeldFact = (u64, Option<String>, StoredFact);

pub type Bodies = BTreeMap<String, String>;

pub struct Paging {
    turn: Option<String>,
    limit: usize,
    bytes_max: Option<usize>,
    bytes: usize,
    pub events: Vec<Event>,
    pub more: bool,
}

impl Paging {
    #[must_use]
    pub const fn new(turn: Option<String>, limit: usize, bytes_max: Option<usize>) -> Self {
        Self {
            turn,
            limit,
            bytes_max,
            bytes: 0,
            events: Vec::new(),
            more: false,
        }
    }

    pub fn take(&mut self, event: &Event) -> bool {
        if self
            .turn
            .as_deref()
            .is_some_and(|id| event.turn.as_deref() != Some(id))
        {
            return true;
        }
        let size = event.event.get().len();
        if self.events.len() == self.limit
            || self
                .bytes_max
                .is_some_and(|max| !self.events.is_empty() && self.bytes + size > max)
        {
            self.more = true;
            return false;
        }
        self.bytes += size;
        self.events.push(event.clone());
        true
    }
}

pub async fn events(
    host: &Arc<dyn LogHost>,
    scope: &str,
    state: &ThreadState,
    after: u64,
    mut paging: Paging,
) -> Result<Paging, StoreError> {
    if after >= state.last_event() {
        return Ok(paging);
    }
    let first = state
        .recent_events()
        .next()
        .map(|kept| (kept.event.seq, kept.row));
    let before = first.map_or(state.last_event() + 1, |(seq, _)| seq);
    if after + 1 < before {
        if let Some(legacy) = state.legacy()
            && after < legacy.last_event
        {
            paging = adopt::legacy_events(host, scope, legacy, after, paging).await?;
            if paging.more {
                return Ok(paging);
            }
        }
        let from = state.event_row(after);
        let to = first.map_or(state.row() + 1, |(_, row)| row);
        let rows = if from < to {
            host.scan(scope, from, to).await?
        } else {
            Vec::new()
        };
        for (row, body) in rows {
            for record in super::state::records(row, &body)? {
                if let Record::Event {
                    at,
                    event,
                    seq,
                    turn,
                } = record
                    && seq > after
                    && seq < before
                    && !paging.take(&Event {
                        at,
                        event,
                        seq,
                        turn,
                    })
                {
                    return Ok(paging);
                }
            }
        }
    }
    for kept in state.recent_events() {
        if kept.event.seq > after && !paging.take(&kept.event) {
            break;
        }
    }
    Ok(paging)
}

pub async fn probe(
    host: &Arc<dyn LogHost>,
    scope: &str,
    probing: &Probing,
    rows_per_call: u64,
) -> Result<Probe, StoreError> {
    assert!(rows_per_call > 0, "a probe reads at least one row per call");
    let through = probing.through();
    let probing = &resolve(host, scope, probing).await?;
    assert!(
        probing.from <= probing.to,
        "a probe reads rows that end after they start"
    );
    let mut traced = ThreadState::default();
    if let Some(legacy) = probing.legacy
        && let Some(turn) = adopt::legacy_turn(host, scope, legacy, &probing.request_id).await?
    {
        traced.seeded(turn);
    }
    let mut from = probing.from;
    while from < probing.to {
        let to = probing.to.min(from.saturating_add(rows_per_call));
        let rows = bounded(host, scope, from, to).await?;
        for (seq, body) in rows {
            if seq < from || seq >= to {
                return Err(StoreError::Backend(format!(
                    "the thread's history answers row {seq} to a probe of rows {from}..{to}"
                )));
            }
            for record in super::state::records(seq, &body)? {
                traced.traced(&record, seq, &probing.request_id)?;
            }
        }
        from = to;
    }
    Ok(Probe {
        through,
        turn: traced.turns.get(probing.request_id.as_str()).cloned(),
    })
}

pub async fn resolve(
    host: &Arc<dyn LogHost>,
    scope: &str,
    probing: &Probing,
) -> Result<Probing, StoreError> {
    let Some(paged) = &probing.paged else {
        return Ok(probing.clone());
    };
    let id = Key::id(&probing.request_id);
    let tag = probing
        .legacy
        .map(|_| Key::Tag(nanocode_turnlog::tag(&probing.request_id)));
    let span = latest(host, scope, &paged.rows, id, tag).await?;
    if let Some(below) = paged.fixed
        && span.is_none_or(|span| span.from() < below)
    {
        return Ok(Probing {
            paged: None,
            ..probing.clone()
        });
    }
    Ok(match span {
        Some(span) => span.probing(&probing.request_id, probing.legacy),
        None => Probing {
            request_id: probing.request_id.clone(),
            from: probing.to,
            to: probing.to,
            legacy: None,
            paged: None,
        },
    })
}

pub(crate) async fn holds(
    host: &Arc<dyn LogHost>,
    scope: &str,
    moved: &Moved,
    legacy: Option<Legacy>,
    id: &str,
) -> Result<bool, StoreError> {
    let Some(probing) = moved.probing(id, legacy) else {
        return Ok(false);
    };
    let Some(paged) = &probing.paged else {
        return Ok(true);
    };
    if paged.fixed.is_some() {
        return Ok(true);
    }
    Ok(latest(host, scope, &paged.rows, Key::id(id), None)
        .await?
        .is_some())
}

async fn latest(
    host: &Arc<dyn LogHost>,
    scope: &str,
    rows: &[u64],
    id: Key,
    tag: Option<Key>,
) -> Result<Option<Span>, StoreError> {
    let ranges: Vec<Range<u64>> = rows.iter().map(|row| *row..row + 1).collect();
    let read = host.scan_ranges(scope, &ranges);
    let read = match host.call_bound() {
        None => read.await?,
        Some(within) => nanocode_platform::timeout(within, read)
            .await
            .unwrap_or_else(|_| {
                Err(StoreError::Backend(format!(
                    "a finished page read of {scope} did not read {} rows within the host's call bound of {} ms",
                    rows.len(),
                    within.as_millis()
                )))
            })?,
    };
    if read.len() != rows.len() {
        return Err(StoreError::Backend(format!(
            "the thread's history answers {} row ranges to a read of {} finished pages",
            read.len(),
            rows.len()
        )));
    }
    let mut found: Option<(u64, Span)> = None;
    for (row, answered) in rows.iter().zip(read) {
        let mut pages = 0_usize;
        for (seq, body) in answered {
            if seq != *row {
                return Err(StoreError::Backend(format!(
                    "the thread's history answers row {seq} to a read of finished page row {row}"
                )));
            }
            for record in super::state::records(seq, &body)? {
                let Record::Host { key, value } = record else {
                    continue;
                };
                if key != PAGE_KEY {
                    continue;
                }
                let page: Page = serde_json::from_str(value.get()).map_err(|error| {
                    super::state::invalid(format!("finished page at row {seq}: {error}"))
                })?;
                pages += 1;
                if let Some((at, span)) = page.latest(id, tag)?
                    && found.is_none_or(|(held, _)| at > held)
                {
                    found = Some((at, span));
                }
            }
        }
        if pages == 0 {
            return Err(StoreError::Backend(format!(
                "row {row} of {scope} holds no finished page the thread's index names"
            )));
        }
    }
    Ok(found.map(|(_, span)| span))
}

async fn bounded(
    host: &Arc<dyn LogHost>,
    scope: &str,
    from: u64,
    to: u64,
) -> Result<Vec<(u64, String)>, StoreError> {
    let scan = host.scan(scope, from, to);
    let Some(within) = host.call_bound() else {
        return scan.await;
    };
    nanocode_platform::timeout(within, scan)
        .await
        .unwrap_or_else(|_| {
            Err(StoreError::Backend(format!(
                "a history probe of {scope} did not read rows {from}..{to} within the host's call bound of {} ms",
                within.as_millis()
            )))
        })
}

pub async fn facts(
    host: &Arc<dyn LogHost>,
    scope: &str,
    state: &ThreadState,
    after: u64,
    from: Option<u64>,
) -> Result<Vec<HeldFact>, StoreError> {
    Ok(facts_with_bodies(host, scope, state, after, from).await?.0)
}

pub async fn facts_with_bodies(
    host: &Arc<dyn LogHost>,
    scope: &str,
    state: &ThreadState,
    after: u64,
    from: Option<u64>,
) -> Result<(Vec<HeldFact>, Bodies), StoreError> {
    let base = state.fact_base();
    let mut facts = Vec::new();
    let mut bodies = Bodies::new();
    if after < base {
        let legacy = state.legacy();
        if let Some(legacy) = legacy
            && after < legacy.last_fact
        {
            facts = adopt::legacy_facts(host, scope, legacy, after).await?;
        }
        let floor = legacy.map_or(0, |legacy| legacy.next);
        let start = from.map_or(floor, |from| from.max(floor));
        let to = state
            .recent_facts()
            .next()
            .map_or(state.row() + 1, |kept| kept.row);
        let skipped = legacy.map_or(after, |legacy| after.max(legacy.last_fact));
        let rows = if start < to {
            host.scan(scope, start, to).await?
        } else {
            Vec::new()
        };
        for (row, body) in rows {
            for record in super::state::records(row, &body)? {
                match record {
                    Record::Fact { fact, seq, state } if seq > skipped && seq <= base => {
                        facts.push((seq, state, fact));
                    }
                    Record::Stored { key, value } if BlobKey::parse(&key).is_some() => {
                        bodies.insert(key, value.to_string());
                    }
                    _ => {}
                }
            }
        }
        if from.is_none() {
            contiguous(&facts, after, base)?;
        }
    }
    facts.extend(
        state
            .facts_after(after)
            .map(|(seq, kept)| (seq, kept.state.clone(), kept.fact.clone())),
    );
    Ok((facts, bodies))
}

fn contiguous(facts: &[HeldFact], after: u64, base: u64) -> Result<(), StoreError> {
    for ((seq, _, _), expected) in facts.iter().zip(after + 1..) {
        if *seq != expected {
            return Err(StoreError::Backend(format!(
                "the thread's history answers fact {seq} where fact {expected} belongs"
            )));
        }
    }
    let read = facts.len() as u64;
    if read != base - after {
        return Err(StoreError::Backend(format!(
            "the thread's history answers {read} facts after fact {after}, not the {} up to fact {base}",
            base - after
        )));
    }
    Ok(())
}
