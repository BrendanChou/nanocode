use std::{collections::BTreeSet, ops::Range, sync::Arc};

use nanocode::{
    backend::Prompt,
    session_host::{Submission, TurnState},
    turnlog::{ChildScope, Policy, child_scope, thread_scope_sim},
};
use nanocode_digest::blake3;
use nanocode_durability_core::{
    Fact, Input, InputKind, OwnerId, StateStore, StoreError, StoreRecord, VALUE_INLINE_BYTES,
};
use nanocode_turnlog::{
    BLOB_PAGE_PREFIX, BLOB_PAGE_ROWS, FLOOR_KEY, Formats, Layout, LogHost, MemoryLog, Point,
    Record, Release, SCAN_END, sim as log_sim,
};
use serde_json::{Map, json, value::RawValue};

use super::{Family, run};
use crate::{executor::Clock, rng::Rng, threadlegacy, threadscope};

pub(super) const FAMILY: Family = Family {
    name: "layout",
    versions,
    write,
    read,
};

const THREAD: &str = "golden-layout";
const SEEDS: Range<u64> = 0..64;
const ROWS: &str = "rows";
const STAMP_SEPARATOR: char = ':';
const SCOPE: &str = "@";
const CHILD: &str = "golden-child";
const CHILD_KEY: &str = "$nanocode_child
";
const FINISHED_KEY: &str = "$thread_finished";
const FINISHED_TURNS: u64 = 32;
const SEALED_STATE: &str = "golden-sealed";
const SEALED_TURNS: u64 = 16;
const SEALED_BLOBS: u64 = 8;
const SEALED_ROWS: usize = 2;
const NODE: &str = "golden0";
const BLOB_FILL: &str = "y";
const SEGMENT_ENDS_KEY: &str = "$turnlog_segment_ends";
const FACT_ROWS_KEY: &str = "$turnlog_fact_rows";

fn versions() -> Vec<String> {
    Formats::layouts()
        .into_iter()
        // Only a Claude writer adds model_out_refs: claude_model_out_refs freezes it.
        .filter(|(layout, release)| {
            *release != Release::Unreleased && *layout != Layout::ModelOutRefs
        })
        .map(|(layout, _)| layout.name().to_owned())
        .collect()
}

fn failed(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn release(layout: Layout, released: bool) {
    match layout {
        Layout::ChildScopes => log_sim::release_layouts(released),
        Layout::Compacted => log_sim::release_compaction(released),
        Layout::SegmentEnds => log_sim::release_segment_ends(released),
        Layout::PagedRoot => log_sim::release_paged_root(released),
        Layout::FinishedIndex => {
            log_sim::release_finished_index(released);
            thread_scope_sim::release_indexed(released);
        }
        Layout::PagedBlobs => log_sim::release_paged_blobs(released),
        Layout::ResponseParts => log_sim::release_response_parts(released),
        Layout::ModelOutRefs => log_sim::release_model_out_refs(released),
        Layout::IndexRuns => log_sim::release_index_runs(released),
        Layout::BlobRuns => log_sim::release_blob_runs(released),
        Layout::FactRows => log_sim::release_fact_rows(released),
    }
}

fn named(version: &str) -> Result<Layout, String> {
    Layout::ALL
        .into_iter()
        .find(|layout| layout.name() == version)
        .ok_or_else(|| format!("no layout is named {version}"))
}

async fn rows(seed: u64) -> Result<Vec<(u64, String)>, String> {
    let host: Arc<dyn LogHost> = Arc::new(MemoryLog::new());
    threadlegacy::write(
        &mut Rng::derive(seed, "golden layout"),
        Arc::clone(&host),
        THREAD,
    )
    .await?;
    host.scan(THREAD, 0, SCAN_END).await.map_err(failed)
}

type Scoped = Vec<(String, Vec<(u64, String)>)>;

fn text(scoped: &Scoped) -> Vec<u8> {
    let mut text = String::new();
    for (scope, rows) in scoped {
        text.push_str(&format!("{SCOPE} {scope}\n"));
        for (seq, body) in rows {
            text.push_str(&format!("{seq} {body}\n"));
        }
    }
    text.into_bytes()
}

fn parsed(text: &str) -> Result<Scoped, String> {
    let mut scoped: Scoped = Vec::new();
    for line in text.lines() {
        if let Some(scope) = line
            .strip_prefix(SCOPE)
            .and_then(|rest| rest.strip_prefix(' '))
        {
            scoped.push((scope.to_owned(), Vec::new()));
            continue;
        }
        let (seq, body) = line
            .split_once(' ')
            .ok_or_else(|| format!("a line of the {ROWS} is not a row"))?;
        let seq = seq.parse().map_err(failed)?;
        scoped
            .last_mut()
            .ok_or("a row comes before its scope")?
            .1
            .push((seq, body.to_owned()));
    }
    Ok(scoped)
}

fn raw(value: &serde_json::Value) -> Result<Box<RawValue>, String> {
    serde_json::value::to_raw_value(value).map_err(failed)
}

async fn blobs() -> Result<Scoped, String> {
    let host: Arc<dyn LogHost> = Arc::new(MemoryLog::new());
    let log = nanocode_turnlog::sim::open(Arc::clone(&host), THREAD)
        .await
        .map_err(failed)?;
    for at in 0..=BLOB_PAGE_ROWS as u64 {
        let id = format!("t{at}");
        let value = raw(&json!(format!(
            "blob {at} {}",
            BLOB_FILL.repeat(VALUE_INLINE_BYTES)
        )))?;
        let metadata = raw(&json!({}))?;
        let queued = raw(&json!({"type": "queued", "request_id": id}))?;
        log.write(move |writing| {
            Box::pin(async move {
                let first = writing.next_event();
                writing
                    .append_owned(
                        None,
                        &Fact::<Box<RawValue>, Box<RawValue>>::Input(Input {
                            turn: id.clone(),
                            kind: InputKind::Prompt,
                            value,
                            metadata,
                            hand: None,
                            first: Some(first),
                        }),
                    )
                    .map_err(|error| StoreError::NotCommitted(error.to_string()))?;
                writing.push(Record::Event {
                    at: first,
                    event: queued,
                    seq: first,
                    turn: Some(id),
                })?;
                writing.commit(Point::Admission).await
            })
        })
        .await
        .map_err(failed)?;
    }
    Ok(vec![(
        THREAD.to_owned(),
        host.scan(THREAD, 0, SCAN_END).await.map_err(failed)?,
    )])
}

async fn sealed() -> Result<Scoped, String> {
    let host: Arc<dyn LogHost> = Arc::new(MemoryLog::new());
    let policy = Policy {
        snapshot_rows: Some(SEALED_ROWS),
        ..Policy::unbounded()
    };
    let log = thread_scope_sim::open(Arc::clone(&host), THREAD, policy)
        .await
        .map_err(failed)?;
    let mut store = log.store();
    let owner = store
        .acquire(SEALED_STATE, OwnerId::from(SEALED_STATE.to_owned()))
        .await
        .map_err(failed)?
        .owner;
    for at in 0..SEALED_TURNS {
        let written = (0..SEALED_BLOBS)
            .map(|blob| StoreRecord {
                key: format!("b3:{:064x}", at * SEALED_BLOBS + blob),
                value: format!("={}", json!(format!("blob {at} {blob}"))).into(),
            })
            .collect::<Vec<_>>();
        let payload = json!({ "turn": at }).to_string();
        store
            .replace(SEALED_STATE, &owner, at, &payload, &written)
            .await
            .map_err(failed)?;
        store.flush().await.map_err(failed)?;
    }
    Ok(vec![(
        THREAD.to_owned(),
        host.scan(THREAD, 0, SCAN_END).await.map_err(failed)?,
    )])
}

async fn children() -> Result<Scoped, String> {
    let host: Arc<dyn LogHost> = Arc::new(MemoryLog::new());
    let log = thread_scope_sim::open(Arc::clone(&host), THREAD, Policy::default())
        .await
        .map_err(failed)?;
    log.set_child_scope(ChildScope::Own).map_err(failed)?;
    let spawns = log
        .store()
        .child_scopes()
        .ok_or("the parent's store places no children")?;
    spawns.spawn(CHILD).await.map_err(failed)?;
    let mut store = log.store();
    let owner = store
        .acquire(CHILD, OwnerId::from(CHILD.to_owned()))
        .await
        .map_err(failed)?
        .owner;
    store
        .replace(CHILD, &owner, 0, "{}", &[])
        .await
        .map_err(failed)?;
    store.flush().await.map_err(failed)?;
    let child = child_scope(THREAD, CHILD);
    Ok(vec![
        (
            THREAD.to_owned(),
            host.scan(THREAD, 0, SCAN_END).await.map_err(failed)?,
        ),
        (
            child.clone(),
            host.scan(&child, 0, SCAN_END).await.map_err(failed)?,
        ),
    ])
}

fn finished() -> Result<Scoped, String> {
    let clock = Clock::new();
    crate::host::entered(0, &clock, || {
        let world = threadscope::world(&mut Rng::derive(0, "golden layout finished"), &clock);
        let node = world.node(NODE);
        threadscope::publish(&world, std::slice::from_ref(&node));
        for at in 0..FINISHED_TURNS {
            let id = format!("turn-{at}");
            let log = threadscope::reach(&world, &node, THREAD)
                .ok_or("the thread is not reached")?
                .map_err(failed)?;
            let submission = Submission {
                request_id: id.clone(),
                prompt: Prompt::new(format!("prompt of {id}")),
                hand: None,
                metadata: threadscope::raw(&json!({})),
            };
            threadscope::driven(&world, "a golden submit", log.submit(&submission));
            threadscope::driven(&world, "a golden start", log.start(&id));
            threadscope::driven(
                &world,
                "a golden finish",
                log.finish(&id, TurnState::Completed, &Map::new()),
            );
        }
        match world.wrong.read(Clone::clone) {
            Some(wrong) => Err(wrong),
            None => Ok(vec![(THREAD.to_owned(), world.rows(THREAD))]),
        }
    })
}

fn scoped_records(_scope: &str, rows: &[(u64, String)]) -> Result<Vec<Record>, String> {
    let mut records = Vec::new();
    for row in nanocode_turnlog::rows(rows).map_err(failed)? {
        records.extend(nanocode_turnlog::decode(&row.plain).map_err(failed)?);
    }
    Ok(records)
}

fn keyed(records: &[Record], wanted: impl Fn(&str) -> bool) -> bool {
    records.iter().any(|record| {
        matches!(record, Record::Host { key, .. } | Record::Stored { key, .. } if wanted(key))
    })
}

fn shows(layout: Layout, scoped: &Scoped) -> Result<bool, String> {
    let mut records = Vec::new();
    for (scope, rows) in scoped {
        records.extend(scoped_records(scope, rows)?);
    }
    Ok(match layout {
        Layout::ChildScopes => {
            keyed(&records, |key| key.starts_with(CHILD_KEY))
                && scoped
                    .iter()
                    .any(|(scope, rows)| scope != THREAD && !rows.is_empty())
        }
        Layout::FinishedIndex => keyed(&records, |key| key == FINISHED_KEY),
        Layout::PagedBlobs => keyed(&records, |key| key.starts_with(BLOB_PAGE_PREFIX)),
        Layout::Compacted => keyed(&records, |key| key == FLOOR_KEY),
        Layout::SegmentEnds => keyed(&records, |key| key == SEGMENT_ENDS_KEY),
        Layout::PagedRoot => records
            .iter()
            .any(|record| matches!(record, Record::Interior { .. })),
        Layout::IndexRuns => records
            .iter()
            .any(|record| matches!(record, Record::Run { .. } | Record::RunChunk { .. })),
        Layout::BlobRuns => records
            .iter()
            .any(|record| matches!(record, Record::Run { blobs: true, .. })),
        Layout::FactRows => {
            keyed(&records, |key| key == FACT_ROWS_KEY)
                && records
                    .iter()
                    .any(|record| matches!(record, Record::Standalone {}))
        }
        Layout::ResponseParts | Layout::ModelOutRefs => false,
    })
}

fn laid(layout: Layout, seed: u64) -> Result<Scoped, String> {
    match layout {
        Layout::ChildScopes => run("golden layout children", children()),
        Layout::FinishedIndex => finished(),
        Layout::PagedBlobs => run("golden layout blobs", blobs()),
        Layout::BlobRuns => run("golden layout sealed", sealed()),
        _ => run("golden layout write", rows(seed)).map(|rows| vec![(THREAD.to_owned(), rows)]),
    }
}

fn write(version: &str) -> Result<Vec<u8>, String> {
    let layout = named(version)?;
    for seed in SEEDS {
        release(layout, true);
        let laid = laid(layout, seed);
        release(layout, false);
        log_sim::forget_fact_rows();
        let laid = laid?;
        if shows(layout, &laid)? {
            return Ok(text(&laid));
        }
    }
    Err(format!(
        "no seed in {SEEDS:?} writes what layout {version} adds"
    ))
}

fn read(_version: &str, bytes: &[u8]) -> Result<String, String> {
    let text = std::str::from_utf8(bytes).map_err(failed)?;
    let mut lines = Vec::new();
    let mut variants = BTreeSet::new();
    for (scope, stored) in parsed(text)? {
        lines.push(format!("{SCOPE} {scope}"));
        for row in nanocode_turnlog::rows(&stored).map_err(failed)? {
            let records = nanocode_turnlog::decode(&row.plain).map_err(failed)?;
            let again = nanocode_turnlog::encode(&records).map_err(failed)?;
            for record in &records {
                let json = serde_json::to_value(record).map_err(failed)?;
                if let Some(name) = json.as_object().and_then(|object| object.keys().next()) {
                    variants.insert(name.clone());
                }
            }
            let stamp = row.stamp.map_or_else(
                || "-".to_owned(),
                |stamp| {
                    format!(
                        "{:x}{STAMP_SEPARATOR}{:x}{STAMP_SEPARATOR}{:x}",
                        stamp.writer(),
                        stamp.epoch(),
                        stamp.op()
                    )
                },
            );
            lines.push(format!(
                "{} {} {} {stamp} records {} plain {} reencoded {}",
                row.seq,
                u8::from(row.boundary),
                u8::from(row.snapshot),
                records.len(),
                blake3(row.plain.as_bytes()).to_hex().as_str(),
                if again == row.plain {
                    "identical"
                } else {
                    "changed"
                }
            ));
        }
    }
    lines.push(format!(
        "variants {}",
        variants.into_iter().collect::<Vec<_>>().join(" ")
    ));
    Ok(lines.join("\n") + "\n")
}
