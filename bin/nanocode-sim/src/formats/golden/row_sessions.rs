use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use nanocode::durability::SessionStore;
use nanocode_digest::blake3;
use nanocode_durability_core::{
    FactLog as _, RowStore, Sql, SqlRow, SqlStatement, StoreError, StoreFuture,
};
use nanocode_gatelog::{AtRisk, Codec, MemoryGates, Session, ThinkingRetention};
use nanocode_gates::{GateConfig, GateFactLog, Policy, SharedGates, Window};
use nanocode_sync::Slot;
use rusqlite::{Connection, TransactionBehavior, types::ValueRef};
use serde::{Deserialize, Serialize};

use super::{Family, run};
use crate::{
    tidy_formats::ROW_TAIL_COLUMN,
    writeset::real_migrate::{
        self as migrate, Backend, Crash, Crashes, Fault, Interrupt, Interrupted, Migration,
        Observed, Old, Outcome, Plan, SessionShape, TurnShape,
    },
};

/// Sessions that real Claude, Codex and Antigravity runtimes wrote through the row store
/// (row_tail 1) on SQLite, frozen as the SQLite tables they left. Reading them migrates them
/// into a gate log as migrate_sessions moves a native store, crashed before and after every
/// write the migration makes and then resumed, and reads the migrated sessions back through a
/// runtime: the one-shot migration a build without the row store's writer still runs.
pub(super) const FAMILY: Family = Family {
    name: "row_sessions",
    versions,
    write,
    read,
};

const WORKSPACE: &str = "/tmp/nanocode-golden-row-sessions";
const MASTER: &str = "SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END, name";
const TABLE: &str = "table";

fn versions() -> Vec<String> {
    vec![ROW_TAIL_COLUMN.to_string()]
}

fn failed(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn digest(bytes: &[u8]) -> String {
    blake3(bytes).to_hex().as_str().to_owned()
}

fn backend(error: rusqlite::Error) -> StoreError {
    StoreError::Backend(error.to_string())
}

fn plan() -> Plan {
    let turn = |rounds, steer, compact| TurnShape {
        rounds,
        steer,
        compact,
    };
    Plan {
        old: Old::Rows,
        sessions: vec![
            SessionShape {
                backend: Backend::Claude,
                turns: vec![turn(2, true, false), turn(0, false, true)],
                forked: false,
                code: false,
                interrupted: None,
                resent: false,
            },
            SessionShape {
                backend: Backend::Codex,
                turns: vec![turn(1, false, false)],
                forked: true,
                code: false,
                interrupted: Some(Interrupted {
                    kind: Interrupt::Dispatched,
                    rounds: 1,
                    steer: None,
                }),
                resent: true,
            },
            SessionShape {
                backend: Backend::Antigravity,
                turns: vec![turn(1, true, false), turn(0, false, true)],
                forked: false,
                code: false,
                interrupted: Some(Interrupted {
                    kind: Interrupt::Undispatched,
                    rounds: 0,
                    steer: None,
                }),
                resent: false,
            },
        ],
        crashes: Vec::new(),
    }
}

fn workspace() -> Result<PathBuf, String> {
    let dir = PathBuf::from(WORKSPACE);
    std::fs::create_dir_all(&dir).map_err(|error| format!("{WORKSPACE}: {error}"))?;
    std::fs::canonicalize(&dir).map_err(|error| format!("{WORKSPACE}: {error}"))
}

/// SQLite on this thread, so the simulated executor sees every answer at once.
struct Lite(Slot<Connection>);

impl Lite {
    fn open() -> Result<Self, String> {
        Connection::open_in_memory()
            .map(|connection| Self(Slot::new(Some(connection))))
            .map_err(failed)
    }

    fn with<T>(&self, call: impl FnOnce(&mut Connection) -> T) -> T {
        let mut connection = self
            .0
            .take()
            .expect("the golden SQLite connection is home between calls");
        let answer = call(&mut connection);
        assert!(
            self.0.put(connection).is_none(),
            "the golden SQLite connection has one home"
        );
        answer
    }
}

fn text(cell: ValueRef<'_>) -> Result<Option<String>, StoreError> {
    match cell {
        ValueRef::Null => Ok(None),
        ValueRef::Integer(number) => Ok(Some(number.to_string())),
        ValueRef::Real(number) => Ok(Some(number.to_string())),
        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => std::str::from_utf8(bytes)
            .map(|text| Some(text.to_owned()))
            .map_err(|error| StoreError::Backend(format!("a column is not UTF-8: {error}"))),
    }
}

fn batch(
    connection: &mut Connection,
    statements: &[SqlStatement<'_>],
) -> Result<Vec<Vec<SqlRow>>, StoreError> {
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(backend)?;
    let mut results = Vec::with_capacity(statements.len());
    for statement in statements {
        let mut prepared = transaction.prepare_cached(statement.sql).map_err(backend)?;
        let columns = prepared.column_count();
        let mut rows = prepared
            .query(rusqlite::params_from_iter(statement.params.iter()))
            .map_err(backend)?;
        let mut answered = Vec::new();
        while let Some(row) = rows.next().map_err(backend)? {
            answered.push(
                (0..columns)
                    .map(|column| text(row.get_ref(column).map_err(backend)?))
                    .collect::<Result<SqlRow, _>>()?,
            );
        }
        results.push(answered);
    }
    transaction.commit().map_err(backend)?;
    Ok(results)
}

impl Sql for Lite {
    fn transaction<'a>(
        &'a self,
        _operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        let answer = self.with(|connection| batch(connection, statements));
        Box::pin(async move { answer })
    }

    fn call_bound(&self) -> Option<Duration> {
        None
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
enum Frozen {
    Null,
    Integer(i64),
    Text(String),
    Blob(String),
}

#[derive(Serialize, Deserialize)]
struct Table {
    name: String,
    rows: Vec<Vec<Frozen>>,
}

#[derive(Serialize, Deserialize)]
struct Dump {
    schema: Vec<String>,
    tables: Vec<Table>,
}

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .flat_map(|byte| {
            [
                char::from(HEX_DIGITS[usize::from(byte >> 4)]),
                char::from(HEX_DIGITS[usize::from(byte & 0x0f)]),
            ]
        })
        .collect()
}

fn unhex(text: &str) -> Result<Vec<u8>, String> {
    let nibble = |digit: u8| {
        HEX_DIGITS
            .iter()
            .position(|known| *known == digit)
            .and_then(|at| u8::try_from(at).ok())
            .ok_or_else(|| {
                format!(
                    "a frozen blob holds {:?}, not a hex digit",
                    char::from(digit)
                )
            })
    };
    text.as_bytes()
        .chunks(2)
        .map(|pair| match pair {
            [high, low] => Ok((nibble(*high)? << 4) | nibble(*low)?),
            _ => Err("a frozen blob has an odd number of hex digits".to_owned()),
        })
        .collect()
}

fn frozen(cell: ValueRef<'_>) -> Result<Frozen, String> {
    match cell {
        ValueRef::Null => Ok(Frozen::Null),
        ValueRef::Integer(number) => Ok(Frozen::Integer(number)),
        ValueRef::Text(bytes) => std::str::from_utf8(bytes)
            .map(|text| Frozen::Text(text.to_owned()))
            .map_err(failed),
        ValueRef::Blob(bytes) => Ok(Frozen::Blob(hex(bytes))),
        ValueRef::Real(number) => Err(format!("the row store stored a real number {number}")),
    }
}

fn dumped(connection: &mut Connection) -> Result<Dump, String> {
    let mut master = connection.prepare(MASTER).map_err(failed)?;
    let objects = master
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(failed)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(failed)?;
    drop(master);
    let mut tables = Vec::new();
    for (kind, name, _) in &objects {
        if kind != TABLE {
            continue;
        }
        let mut select = connection
            .prepare(&format!("SELECT * FROM \"{name}\""))
            .map_err(failed)?;
        let columns = select.column_count();
        let mut rows = select.query([]).map_err(failed)?;
        let mut held = Vec::new();
        while let Some(row) = rows.next().map_err(failed)? {
            held.push(
                (0..columns)
                    .map(|column| frozen(row.get_ref(column).map_err(failed)?))
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        held.sort();
        tables.push(Table {
            name: name.clone(),
            rows: held,
        });
    }
    Ok(Dump {
        schema: objects.into_iter().map(|(_, _, sql)| sql).collect(),
        tables,
    })
}

fn loaded(connection: &mut Connection, dump: &Dump) -> Result<(), String> {
    let transaction = connection.transaction().map_err(failed)?;
    for sql in &dump.schema {
        transaction.execute_batch(sql).map_err(failed)?;
    }
    for table in &dump.tables {
        for row in &table.rows {
            let marks = vec!["?"; row.len()].join(", ");
            let values = row
                .iter()
                .map(|cell| match cell {
                    Frozen::Null => Ok(rusqlite::types::Value::Null),
                    Frozen::Integer(number) => Ok(rusqlite::types::Value::Integer(*number)),
                    Frozen::Text(text) => Ok(rusqlite::types::Value::Text(text.clone())),
                    Frozen::Blob(text) => unhex(text).map(rusqlite::types::Value::Blob),
                })
                .collect::<Result<Vec<_>, _>>()?;
            transaction
                .execute(
                    &format!("INSERT INTO \"{}\" VALUES ({marks})", table.name),
                    rusqlite::params_from_iter(values),
                )
                .map_err(failed)?;
        }
    }
    transaction.commit().map_err(failed)
}

fn write(version: &str) -> Result<Vec<u8>, String> {
    if version != ROW_TAIL_COLUMN.to_string() {
        return Err(format!("no row store writes row_tail {version}"));
    }
    let dir = workspace()?;
    let host = Arc::new(Lite::open()?);
    run("golden row_sessions write", async {
        let mut rows = RowStore::shared(Arc::clone(&host));
        rows.migrate().await.map_err(failed)?;
        let store = nanocode::session_store(rows).map_err(failed)?;
        migrate::generated(store, &dir, &plan()).await
    })?;
    let dump = host.with(dumped)?;
    let mut bytes = serde_json::to_vec_pretty(&dump).map_err(failed)?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn source(dump: &Dump) -> Result<SessionStore, String> {
    let host = Arc::new(Lite::open()?);
    host.with(|connection| loaded(connection, dump))?;
    nanocode::session_store(RowStore::shared(host).migrated()).map_err(failed)
}

async fn migrated(dump: &Dump, gates: &SharedGates, fault: Fault) -> Result<Migration, String> {
    migrate::migrated_into(&source(dump)?, Arc::clone(gates), fault, Crashes::Fail).await
}

struct External;

impl nanocode_gates::Tools for External {
    fn effect(&self, _tool: &str) -> nanocode_tool_host::effects::EffectClass {
        nanocode_tool_host::effects::EffectClass::External
    }
}

/// What a migrated gate log holds: every session's record, and the facts every moved session's
/// log replays, with its last gate.
async fn settled(gates: &SharedGates, sessions: &[Observed]) -> Result<Vec<String>, String> {
    let mut records = gates.records().await.map_err(failed)?;
    records.sort();
    let mut lines: Vec<String> = records
        .iter()
        .map(|(session, body)| format!("record {session} {}", digest(body)))
        .collect();
    for observed in sessions {
        let session = Session::new(&observed.id);
        let last = gates
            .tip(&session)
            .await
            .map_err(failed)?
            .map(|tip| tip.head.last);
        let config = Arc::new(GateConfig {
            store: Arc::clone(gates),
            policy: Policy {
                codec: Codec::Plain,
                at_risk: AtRisk { max: None },
                seen: Window::Turns(1),
                thinking: ThinkingRetention::Session,
            },
            extract: observed.backend.extract(),
            tools: Arc::new(External),
            workspace: None,
        });
        let replay = GateFactLog::new(config, session)
            .replay()
            .await
            .map_err(|error| format!("the migrated session {} replays: {error}", observed.id))?;
        let facts = serde_json::to_vec(&replay.facts).map_err(failed)?;
        lines.push(format!(
            "log {} last {last:?} facts {} {}",
            observed.id,
            replay.facts.len(),
            digest(&facts)
        ));
    }
    Ok(lines)
}

async fn reading(version: &str, dump: &Dump, dir: &Path) -> Result<String, String> {
    let plan = plan();
    let sessions = Observed::of(&plan);
    let gates: SharedGates = Arc::new(MemoryGates::new());
    let first = migrated(dump, &gates, Fault::Never).await?;
    if let Some((session, outcome)) = first
        .sessions
        .iter()
        .find(|(_, outcome)| *outcome != Outcome::Seeded)
    {
        return Err(format!(
            "the migration answered session {session} {outcome:?}, not Seeded"
        ));
    }
    if first.sessions.len() != sessions.len() {
        return Err(format!(
            "the migration answered {} sessions, not the {} written",
            first.sessions.len(),
            sessions.len()
        ));
    }
    let again = migrated(dump, &gates, Fault::Never).await?;
    let settles = again
        .sessions
        .iter()
        .all(|(_, outcome)| *outcome == Outcome::Done);
    if again.writes != 0 || !settles {
        return Err(format!(
            "a second migration wrote {} times and answered {:?}",
            again.writes, again.sessions
        ));
    }
    let whole = settled(&gates, &sessions).await?;
    for op in 0..first.writes {
        for after in [false, true] {
            let crashed: SharedGates = Arc::new(MemoryGates::new());
            let when = if after { "after" } else { "before" };
            if migrated(dump, &crashed, Fault::At(Crash { op, after }))
                .await
                .is_ok()
            {
                return Err(format!("the migration crashed {when} write {op} finished"));
            }
            migrated(dump, &crashed, Fault::Never).await?;
            let resumed = settled(&crashed, &sessions).await?;
            if resumed != whole {
                let parted: Vec<String> = resumed
                    .iter()
                    .zip(&whole)
                    .filter(|(left, right)| left != right)
                    .map(|(left, right)| format!("{left} vs {right}"))
                    .collect();
                return Err(format!(
                    "a migration crashed {when} write {op} and resumed holds other gate records than one that never crashed: {parted:?}"
                ));
            }
        }
    }
    let stores = |backend: Backend| {
        let (store, logs) =
            nanocode_agent_host::gate_sessions(Arc::clone(&gates), backend.extract());
        let store = nanocode::session_store(store).map_err(failed)?;
        Ok((store, Some(logs)))
    };
    let seen = migrate::observe(&stores, dir, &sessions).await?;
    let mut lines = vec![format!("row_sessions {version}")];
    for table in &dump.tables {
        lines.push(format!("table {} {}", table.name, table.rows.len()));
    }
    for (session, outcome) in &first.sessions {
        lines.push(format!("migrated {session} {outcome:?}"));
    }
    lines.push(format!("writes {}", first.writes));
    lines.push(format!(
        "crashed and resumed at {} points",
        2 * first.writes
    ));
    lines.extend(whole);
    for (session, preview, updated) in &seen.briefs {
        lines.push(format!("brief {session} {preview:?} {updated}"));
    }
    for (session, lineage) in &seen.lineage {
        lines.push(format!("lineage {session} {lineage}"));
    }
    for (session, resend) in &seen.resends {
        lines.push(format!("resend {session} {resend}"));
    }
    for (session, transcript) in &seen.transcripts {
        lines.push(format!("transcript {session} {}", transcript.len()));
        lines.extend(transcript.iter().map(|message| format!("  {message}")));
    }
    for (session, requests) in &seen.requests {
        lines.push(format!("requests {session} {}", requests.len()));
    }
    Ok(lines.join("\n") + "\n")
}

fn read(version: &str, bytes: &[u8]) -> Result<String, String> {
    let dump: Dump = serde_json::from_slice(bytes).map_err(failed)?;
    let dir = workspace()?;
    run("golden row_sessions read", reading(version, &dump, &dir))
}
