#![cfg(not(target_family = "wasm"))]

use std::{
    cell::Cell,
    ffi::c_int,
    fs::File,
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use nanocode_durability_core::{
    Settle, Sql, SqlAccess, SqlParam, SqlQuery, SqlRow, SqlSink, SqlStatement, StoreError,
    StoreFuture,
};
use nanocode_gatelog::SqlGates;
use nanocode_sync::{StreamExt, block_on, oneshot, unbounded};
use rusqlite::{
    Connection,
    hooks::Wal,
    limits::Limit,
    params_from_iter,
    types::{Value, ValueRef},
};

pub mod sim;

const fn wal_checkpoint(synchronous: Synchronous) -> &'static str {
    match synchronous {
        Synchronous::Full => "PRAGMA wal_autocheckpoint = 512",
        Synchronous::Normal => "PRAGMA wal_autocheckpoint = 0",
    }
}

const PAGE_SIZE: &str = "PRAGMA page_size = 512";

const LARGE_PAGE_SIZE: &str = "PRAGMA page_size = 4096";

const CACHE_LIMIT: &str = "PRAGMA cache_size = -256; PRAGMA mmap_size = 0;";

const EXCLUSIVE_LOCKING: &str = "PRAGMA locking_mode = EXCLUSIVE";

const WAL: &str = "PRAGMA journal_mode = WAL";

const UNSYNCED: &str = "PRAGMA synchronous = OFF";

const SHRINK_MEMORY: &str = "PRAGMA shrink_memory";

const WAL_INDEX_BLOCK_FRAMES: c_int = 4096;

const WAL_INDEX_HEADER_BYTES: c_int = 136;

const WAL_INDEX_FIRST_BLOCK_FRAMES: c_int = WAL_INDEX_BLOCK_FRAMES - WAL_INDEX_HEADER_BYTES / 4;

thread_local! {
    static WAL_FRAMES: Cell<c_int> = const { Cell::new(0) };
}

const BEGIN_READ: &str = "BEGIN DEFERRED";

const BEGIN_WRITE: &str = "BEGIN IMMEDIATE";

const COMMIT: &str = "COMMIT";

const ROLLBACK: &str = "ROLLBACK";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Synchronous {
    Full,
    Normal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Level {
    Full,
    Normal,
    Off,
}

impl Level {
    const fn pragma(self) -> &'static str {
        match self {
            Self::Full => "PRAGMA synchronous = FULL",
            Self::Normal => "PRAGMA synchronous = NORMAL",
            Self::Off => UNSYNCED,
        }
    }
}

impl Synchronous {
    const fn committed(self) -> Level {
        match self {
            Self::Full => Level::Full,
            Self::Normal => Level::Off,
        }
    }
}

fn wal_frames(_wal: &Wal, frames: c_int) -> rusqlite::Result<()> {
    WAL_FRAMES.set(frames);
    Ok(())
}

pub async fn open(path: &Path, synchronous: Synchronous) -> Result<SqlGates<Sqlite>, StoreError> {
    SqlGates::sole(Arc::new(Sqlite::open(path, synchronous)?))
        .await
        .map(SqlGates::with_snapshots)
}

struct Row {
    statement: usize,
    data: Vec<u8>,
    cells: Vec<Option<Range<usize>>>,
}

const STACK_COLUMNS: usize = 8;

impl Row {
    fn visit<T>(&self, call: impl FnOnce(&[Option<&[u8]>]) -> T) -> T {
        if self.cells.len() <= STACK_COLUMNS {
            let mut stack = [None; STACK_COLUMNS];
            for (slot, cell) in stack.iter_mut().zip(&self.cells) {
                *slot = cell.as_ref().map(|range| &self.data[range.clone()]);
            }
            return call(&stack[..self.cells.len()]);
        }
        let columns: Vec<Option<&[u8]>> = self
            .cells
            .iter()
            .map(|cell| cell.as_ref().map(|range| &self.data[range.clone()]))
            .collect();
        call(&columns)
    }
}

enum Answer {
    Row(Row),
    Done(Vec<Row>),
    Failed(StoreError),
}

enum Reply {
    Stream(unbounded::Sender<Answer>),
    Once(oneshot::Sender<Result<Vec<Row>, StoreError>>),
}

enum Receiver {
    Stream(unbounded::Receiver<Answer>),
    Once(oneshot::Receiver<Result<Vec<Row>, StoreError>>),
}

type Statements = Vec<(&'static str, Vec<Value>)>;

struct Job {
    access: SqlAccess,
    settle: Settle,
    statements: Statements,
    reply: Reply,
}

enum Request {
    Run(Job),
    Close(oneshot::Sender<Result<(), StoreError>>),
}

pub struct Sqlite {
    jobs: unbounded::Sender<Request>,
    row_bytes_max: u64,
}

impl Sqlite {
    pub fn open(path: &Path, synchronous: Synchronous) -> Result<Self, StoreError> {
        Self::waiting(path, synchronous, Duration::ZERO)
    }

    pub fn waiting(
        path: &Path,
        synchronous: Synchronous,
        busy: Duration,
    ) -> Result<Self, StoreError> {
        let fresh = !path.try_exists().map_err(io)?;
        let connection = Connection::open(path).map_err(backend)?;
        connection.busy_timeout(busy).map_err(backend)?;
        if !sim::mutated(sim::Mutation::CacheUnbounded) {
            connection.execute_batch(CACHE_LIMIT).map_err(backend)?;
        }
        let initial = if fresh || synchronous == Synchronous::Normal {
            Level::Off
        } else {
            Level::Normal
        };
        connection
            .execute_batch(initial.pragma())
            .map_err(backend)?;
        if busy.is_zero() {
            connection
                .query_row(EXCLUSIVE_LOCKING, [], |_| Ok(()))
                .map_err(backend)?;
        }
        let page_size = if sim::mutated(sim::Mutation::LargePages) {
            LARGE_PAGE_SIZE
        } else {
            PAGE_SIZE
        };
        connection.execute_batch(page_size).map_err(backend)?;
        connection.query_row(WAL, [], |_| Ok(())).map_err(backend)?;
        connection
            .execute_batch(wal_checkpoint(synchronous))
            .map_err(backend)?;
        let mut current = initial;
        if synchronous == Synchronous::Full {
            if !fresh || sim::mutated(sim::Mutation::OrderedSynced) {
                let steady = if sim::mutated(sim::Mutation::OrderedSynced) {
                    Level::Full
                } else {
                    Level::Normal
                };
                settled(&connection, &mut current, steady)?;
            }
        } else {
            connection.wal_hook(Some(wal_frames));
        }
        let length = connection
            .limit(Limit::SQLITE_LIMIT_LENGTH)
            .map_err(backend)?;
        let row_bytes_max = u64::try_from(length).map_err(|error| {
            StoreError::Backend(format!("SQLite length limit {length}: {error}"))
        })?;
        assert!(row_bytes_max > 0);
        let (jobs, receiver) = unbounded::channel();
        let db_path = path.to_path_buf();
        let unsynced_header = fresh && synchronous == Synchronous::Full;
        std::thread::Builder::new()
            .name("nanocode-sqlite".to_owned())
            .spawn(move || serve(connection, db_path, synchronous, current, unsynced_header, receiver))
            .map_err(|error| StoreError::Backend(error.to_string()))?;
        Ok(Self {
            jobs,
            row_bytes_max,
        })
    }

    fn submit(
        &self,
        access: SqlAccess,
        settle: Settle,
        statements: Statements,
    ) -> Result<Receiver, StoreError> {
        let (reply, receiver) = if access == SqlAccess::Read {
            let (tx, rx) = unbounded::channel();
            (Reply::Stream(tx), Receiver::Stream(rx))
        } else {
            let (tx, rx) = oneshot::channel();
            (Reply::Once(tx), Receiver::Once(rx))
        };
        self.jobs
            .send(Request::Run(Job {
                access,
                settle,
                statements,
                reply,
            }))
            .map_err(|_| stopped())?;
        Ok(receiver)
    }

    fn text<'a>(
        &'a self,
        access: SqlAccess,
        settle: Settle,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        let owned = statements
            .iter()
            .map(|statement| {
                let params = statement
                    .params
                    .iter()
                    .map(|&param| Value::Text(param.to_owned()));
                (statement.sql, params.collect())
            })
            .collect();
        let answers = self.submit(access, settle, owned);
        let count = statements.len();
        Box::pin(async move {
            let mut results: Vec<Vec<SqlRow>> = vec![Vec::new(); count];
            drain(answers?, |row| {
                let values = row.visit(|columns| {
                    columns
                        .iter()
                        .map(|column| column.map(text).transpose())
                        .collect::<Result<SqlRow, _>>()
                })?;
                results[row.statement].push(values);
                Ok(())
            })
            .await?;
            Ok(results)
        })
    }

    pub async fn close(&self) -> Result<(), StoreError> {
        let (reply, closed) = oneshot::channel();
        self.jobs
            .send(Request::Close(reply))
            .map_err(|_| stopped())?;
        self.jobs.close();
        closed.await.map_err(|_| stopped())?
    }
}

async fn drain(
    answers: Receiver,
    mut each: impl FnMut(&Row) -> Result<(), StoreError> + Send,
) -> Result<(), StoreError> {
    match answers {
        Receiver::Once(answer) => {
            let held = answer.await.map_err(|_| stopped())??;
            held.iter().try_for_each(&mut each)
        }
        Receiver::Stream(mut answers) => loop {
            match answers.next().await {
                Some(Answer::Row(row)) => each(&row)?,
                Some(Answer::Done(held)) => return held.iter().try_for_each(&mut each),
                Some(Answer::Failed(error)) => return Err(error),
                None => return Err(stopped()),
            }
        },
    }
}

fn settled(connection: &Connection, current: &mut Level, wanted: Level) -> Result<(), StoreError> {
    if *current != wanted {
        connection.execute_batch(wanted.pragma()).map_err(backend)?;
        *current = wanted;
    }
    Ok(())
}

fn passive_checkpoint(
    connection: &Connection,
    current: &mut Level,
    synchronous: Synchronous,
) -> Result<(), StoreError> {
    settled(connection, current, synchronous.committed())?;
    connection
        .execute_batch("PRAGMA wal_checkpoint(PASSIVE)")
        .map_err(backend)?;
    let _ = connection.execute_batch(SHRINK_MEMORY);
    Ok(())
}

fn sync_header(path: &Path) -> Result<(), StoreError> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(io)
}

fn serve(
    connection: Connection,
    path: PathBuf,
    synchronous: Synchronous,
    mut current: Level,
    mut unsynced_header: bool,
    mut requests: unbounded::Receiver<Request>,
) {
    while let Some(request) = block_on(requests.next()) {
        match request {
            Request::Run(job) => {
                let durable_write = synchronous == Synchronous::Full
                    && job.access != SqlAccess::Read
                    && (sim::mutated(sim::Mutation::OrderedSynced)
                        || (job.access != SqlAccess::Schema && job.settle == Settle::Durable));
                let wanted = match (synchronous, durable_write, unsynced_header) {
                    (Synchronous::Full, true, _) => Level::Full,
                    (Synchronous::Full, false, true) => Level::Off,
                    (Synchronous::Full, false, false) => Level::Normal,
                    (Synchronous::Normal, _, _) => Level::Off,
                };
                let pre = if durable_write && unsynced_header {
                    sync_header(&path).map(|()| {
                        unsynced_header = false;
                    })
                } else {
                    Ok(())
                };
                if durable_write {
                    sim::record_synced_write();
                }
                let outcome = pre
                    .and_then(|()| settled(&connection, &mut current, wanted))
                    .and_then(|()| run(&connection, &job));
                match job.reply {
                    Reply::Once(reply) => {
                        let _ = reply.send(outcome);
                    }
                    Reply::Stream(reply) => {
                        let answer = match outcome {
                            Ok(held) => Answer::Done(held),
                            Err(error) => Answer::Failed(error),
                        };
                        let _ = reply.send(answer);
                    }
                }
                if WAL_FRAMES.get() >= WAL_INDEX_FIRST_BLOCK_FRAMES
                    && passive_checkpoint(&connection, &mut current, synchronous).is_ok()
                {
                    WAL_FRAMES.set(0);
                }
            }
            Request::Close(reply) => {
                let closing = match (synchronous, current) {
                    (Synchronous::Full, Level::Off) => Level::Normal,
                    (_, level) => level,
                };
                let closed = settled(&connection, &mut current, closing)
                    .and_then(|()| connection.close().map_err(|(_, error)| backend(error)));
                let _ = reply.send(closed);
                return;
            }
        }
    }
}

fn io(error: std::io::Error) -> StoreError {
    StoreError::Backend(error.to_string())
}

fn deliver(reply: &Reply, row: Row) -> Result<(), StoreError> {
    match reply {
        Reply::Stream(sender) => sender
            .send(Answer::Row(row))
            .map_err(|_| StoreError::Backend("the SQLite caller stopped reading".to_owned())),
        Reply::Once(_) => Err(StoreError::Backend(
            "cannot stream a row on a oneshot SQLite job".to_owned(),
        )),
    }
}

fn run(connection: &Connection, job: &Job) -> Result<Vec<Row>, StoreError> {
    let mut held = Vec::new();
    let streamed = job.access == SqlAccess::Read;
    let begin = match job.access {
        SqlAccess::Read if job.statements.len() == 1 => None,
        SqlAccess::Read => Some(BEGIN_READ),
        SqlAccess::Write if job.statements.len() == 1 => None,
        SqlAccess::Write | SqlAccess::Schema => Some(BEGIN_WRITE),
        SqlAccess::Autocommit => None,
    };
    let mut each = |row| match streamed {
        true => deliver(&job.reply, row),
        false => {
            held.push(row);
            Ok(())
        }
    };
    let Some(begin) = begin else {
        for (at, (sql, params)) in job.statements.iter().enumerate() {
            step(connection, at, sql, params, &mut each)?;
        }
        return Ok(held);
    };
    execute(connection, begin)?;
    let ran = job
        .statements
        .iter()
        .enumerate()
        .try_for_each(|(at, (sql, params))| step(connection, at, sql, params, &mut each))
        .and_then(|()| execute(connection, COMMIT));
    if let Err(error) = ran {
        if !connection.is_autocommit() {
            execute(connection, ROLLBACK)?;
        }
        return Err(error);
    }
    assert!(connection.is_autocommit(), "a job's transaction ends with it");
    Ok(held)
}

fn execute(connection: &Connection, sql: &str) -> Result<(), StoreError> {
    connection
        .prepare_cached(sql)
        .and_then(|mut statement| statement.execute([]))
        .map(drop)
        .map_err(backend)
}

fn push_int(out: &mut Vec<u8>, value: i64) {
    let mut buf = [0u8; 20];
    let mut at = buf.len();
    let negative = value < 0;
    let mut n = value.unsigned_abs();
    loop {
        at -= 1;
        buf[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    if negative {
        at -= 1;
        buf[at] = b'-';
    }
    out.extend_from_slice(&buf[at..]);
}

fn step(
    connection: &Connection,
    at: usize,
    sql: &str,
    params: &[Value],
    each: &mut dyn FnMut(Row) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let mut statement = connection.prepare_cached(sql).map_err(backend)?;
    let columns = statement.column_count();
    if columns == 0 {
        statement
            .execute(params_from_iter(params.iter()))
            .map_err(backend)?;
        return Ok(());
    }
    let mut rows = statement
        .query(params_from_iter(params.iter()))
        .map_err(backend)?;
    while let Some(row) = rows.next().map_err(backend)? {
        let mut data = Vec::new();
        let mut cells = Vec::with_capacity(columns);
        for column in 0..columns {
            let start = data.len();
            match row.get_ref(column).map_err(backend)? {
                ValueRef::Null => {
                    cells.push(None);
                    continue;
                }
                ValueRef::Integer(number) => push_int(&mut data, number),
                ValueRef::Real(number) => data.extend_from_slice(number.to_string().as_bytes()),
                ValueRef::Text(bytes) | ValueRef::Blob(bytes) => data.extend_from_slice(bytes),
            }
            cells.push(Some(start..data.len()));
        }
        each(Row {
            statement: at,
            data,
            cells,
        })?;
    }
    Ok(())
}

fn backend(error: rusqlite::Error) -> StoreError {
    StoreError::Backend(error.to_string())
}

fn stopped() -> StoreError {
    StoreError::Backend("the SQLite thread stopped".to_owned())
}

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

fn hex_array(values: &[&[u8]]) -> String {
    let mut text = String::from("[");
    for (at, bytes) in values.iter().enumerate() {
        if at > 0 {
            text.push(',');
        }
        text.push('"');
        for byte in *bytes {
            text.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
            text.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
        }
        text.push('"');
    }
    text.push(']');
    text
}

fn bound(param: &SqlParam<'_>) -> Value {
    match *param {
        SqlParam::Text(text) => Value::Text(text.to_owned()),
        SqlParam::Int(value) => Value::Integer(value),
        SqlParam::Bytes(bytes) => Value::Blob(bytes.to_vec()),
        SqlParam::BytesArray(values) => Value::Text(hex_array(values)),
    }
}

fn text(bytes: &[u8]) -> Result<String, StoreError> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|error| StoreError::Backend(format!("a SQLite column is not UTF-8 text: {error}")))
}

impl Sql for Sqlite {
    fn transaction<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        self.run(SqlAccess::Write, operation, statements)
    }

    fn call_bound(&self) -> Option<Duration> {
        None
    }

    fn row_bytes_max(&self) -> Option<u64> {
        Some(self.row_bytes_max)
    }

    fn run<'a>(
        &'a self,
        access: SqlAccess,
        _operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        self.text(access, Settle::Durable, statements)
    }

    fn write<'a>(
        &'a self,
        settle: Settle,
        _operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        self.text(SqlAccess::Write, settle, statements)
    }

    fn dialect(&self) -> nanocode_durability_core::SqlDialect {
        nanocode_durability_core::SqlDialect::Sqlite
    }

    fn binary_rows(&self) -> bool {
        true
    }

    fn stream<'a>(
        &'a self,
        access: SqlAccess,
        settle: Settle,
        _operation: &'static str,
        statements: &'a [SqlQuery<'a>],
        sink: &'a mut dyn SqlSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let owned = statements
            .iter()
            .map(|statement| (statement.sql, statement.params.iter().map(bound).collect()))
            .collect();
        let answers = self.submit(access, settle, owned);
        Box::pin(async move {
            drain(answers?, |row| {
                row.visit(|columns| sink.row(row.statement, columns))
            })
            .await
        })
    }
}
