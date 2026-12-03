use std::sync::Arc;

use nanocode_digest::blake3;
use nanocode_durability_core::{
    OwnerId, OwnerToken, RowStore, StateStore, StoreError, StoreRecord,
};
use nanocode_sync::block_on;
use serde::{Deserialize, Serialize};

use super::{Family, filler};
use crate::{
    durable::rows_tail::{Head, Tables, TailHost},
    tidy_formats::ROW_TAIL_COLUMN,
};

pub(super) const FAMILY: Family = Family {
    name: "row_tail",
    versions,
    write,
    read,
};

const STATE: &str = "golden-rows";
const COMMITS: u64 = 40;
const COMPACT_EVERY: u64 = 16;
const BOUND: usize = 12;
const WIDE_EVERY: u64 = 12;
const WIDE_AT: u64 = 5;
const WIDE_BYTES: usize = 6_000;
const RETRIES: usize = 64;

#[derive(Serialize, Deserialize)]
struct FrozenHead {
    id: String,
    owner: String,
    fence: u64,
    revision: u64,
    payload: Option<String>,
    tail: String,
    pages: u64,
}

#[derive(Serialize, Deserialize)]
struct FrozenPage {
    id: String,
    page: u64,
    keys: String,
    body: String,
}

#[derive(Serialize, Deserialize)]
struct Fixture {
    heads: Vec<FrozenHead>,
    pages: Vec<FrozenPage>,
}

fn versions() -> Vec<String> {
    vec![ROW_TAIL_COLUMN.to_string()]
}

fn failed(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn digest(text: &str) -> String {
    blake3(text.as_bytes()).to_hex().as_str().to_owned()
}

fn retried<T>(what: &str, mut attempt: impl FnMut() -> Result<T, StoreError>) -> Result<T, String> {
    for _ in 0..RETRIES {
        match attempt() {
            Err(StoreError::Busy) => {}
            other => return other.map_err(|error| format!("{what}: {error}")),
        }
    }
    Err(format!("{what} stayed busy"))
}

fn records(number: u64) -> Vec<StoreRecord> {
    (0..number % 3)
        .map(|at| {
            let bytes = if number % WIDE_EVERY == WIDE_AT {
                WIDE_BYTES
            } else {
                24 + 8 * at as usize
            };
            StoreRecord {
                key: format!("key-{number}-{at}"),
                value: filler(number * 3 + at, "golden row_tail", bytes).into(),
            }
        })
        .collect()
}

fn written() -> Result<Fixture, String> {
    let host = TailHost::new(0, "golden row_tail");
    let mut store = RowStore::shared(Arc::clone(&host))
        .migrated()
        .bounded(BOUND);
    let owned = retried("acquire", || {
        block_on(store.acquire(STATE, OwnerId::from("golden-writer".to_owned())))
    })?;
    let owner: OwnerToken = owned.owner;
    let mut revision = owned.state.revision;
    for number in 0..COMMITS {
        let payload = format!("golden row_tail payload {number}");
        let records = records(number);
        revision = retried("replace", || {
            block_on(store.replace(STATE, &owner, revision, &payload, &records))
        })?;
        if (number + 1) % COMPACT_EVERY == 0 {
            let examined = retried("examine", || block_on(store.examine(STATE)))?
                .ok_or("the written state has no head")?;
            retried("compact", || block_on(store.compact(&examined, &owner)))?;
        }
    }
    let tables = host.tables.get();
    Ok(Fixture {
        heads: tables
            .heads
            .iter()
            .map(|(id, head)| FrozenHead {
                id: id.clone(),
                owner: head.owner.clone(),
                fence: head.fence,
                revision: head.revision,
                payload: head.payload.clone(),
                tail: head.tail.clone(),
                pages: head.pages,
            })
            .collect(),
        pages: tables
            .pages
            .iter()
            .map(|((id, page), (keys, body))| FrozenPage {
                id: id.clone(),
                page: *page,
                keys: keys.clone(),
                body: body.clone(),
            })
            .collect(),
    })
}

fn write(version: &str) -> Result<Vec<u8>, String> {
    if version != ROW_TAIL_COLUMN.to_string() {
        return Err(format!("no row tail format {version}"));
    }
    let fixture = written()?;
    let mut bytes = serde_json::to_vec_pretty(&fixture).map_err(failed)?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn read(version: &str, bytes: &[u8]) -> Result<String, String> {
    let fixture: Fixture = serde_json::from_slice(bytes).map_err(failed)?;
    let mut tables = Tables::default();
    for head in fixture.heads {
        tables.heads.insert(
            head.id,
            Head {
                owner: head.owner,
                fence: head.fence,
                revision: head.revision,
                payload: head.payload,
                tail: head.tail,
                pages: head.pages,
            },
        );
    }
    for page in fixture.pages {
        tables
            .pages
            .insert((page.id, page.page), (page.keys, page.body));
    }
    let host = TailHost::new(0, "golden row_tail read");
    host.tables.set(tables);
    let mut store = RowStore::shared(Arc::clone(&host)).migrated();
    let stored = retried("peek", || block_on(store.peek(STATE)))?;
    let payload = stored.payload.ok_or("the frozen state has no head")?;
    let mut keys = retried("list records", || block_on(store.list_records(STATE)))?;
    keys.sort();
    let values = retried("read records", || {
        block_on(store.read_records(STATE, &keys))
    })?;
    let mut lines = vec![
        format!("row_tail {version}"),
        format!("revision {}", stored.revision),
        format!("payload {payload}"),
        format!("records {}", keys.len()),
    ];
    for (key, value) in keys.iter().zip(values) {
        lines.push(match value {
            Some(value) => format!("record {key} {} {}", value.len(), digest(&value)),
            None => format!("record {key} missing"),
        });
    }
    Ok(lines.join("\n") + "\n")
}
