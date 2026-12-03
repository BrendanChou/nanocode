use std::{
    future::poll_fn,
    io::Write as _,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode_durability_core::{
    Settle, Sql, SqlAccess, SqlDialect, SqlParam, SqlQuery, SqlRow, SqlSink, SqlStatement,
    StoreError, StoreFuture,
};
use nanocode_sync::{Atom, Stream, oneshot, unbounded};
use rusqlite::{Connection, limits::Limit, params_from_iter, types::Value as Lite};

type Cells = Vec<Option<Vec<u8>>>;
type Answer = Result<Vec<Vec<Cells>>, StoreError>;

const BUSY: Duration = Duration::from_secs(30);
const WAL_SALT: std::ops::Range<usize> = 16..24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kill {
    Before,
    After,
    Torn,
}

impl Kill {
    pub const ALL: [Self; 3] = [Self::Before, Self::After, Self::Torn];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Before => "before",
            Self::After => "after",
            Self::Torn => "torn",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kill| kill.name() == name)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Point {
    Sql,
    Model,
    Dispatched,
    Effected,
    Finished,
}

impl Point {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Sql => "sql",
            Self::Model => "model",
            Self::Dispatched => "dispatched",
            Self::Effected => "effected",
            Self::Finished => "finished",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Mark {
    wal: u64,
    salt: [u8; 8],
    main: (u64, Option<std::time::SystemTime>),
}

pub struct Killer {
    at: Option<(u64, Kill)>,
    reached: AtomicU64,
    db: PathBuf,
    floor: Atom<Option<Mark>>,
}

impl Killer {
    pub fn new(db: &Path, at: Option<(u64, Kill)>) -> Arc<Self> {
        Arc::new(Self {
            at,
            reached: AtomicU64::new(0),
            db: db.to_owned(),
            floor: Atom::new(None),
        })
    }

    pub fn reached(&self) -> u64 {
        self.reached.load(Ordering::Acquire)
    }

    fn draw(&self) -> Option<Kill> {
        let number = self.reached.fetch_add(1, Ordering::AcqRel);
        self.at
            .and_then(|(at, kill)| (at == number).then_some(kill))
    }

    pub fn point(&self, point: Point) {
        if self.draw().is_some() {
            die(point, None);
        }
    }

    fn mark(&self) -> Mark {
        let (wal, salt) = std::fs::read(wal_path(&self.db)).map_or((0, [0; 8]), |bytes| {
            let mut salt = [0; 8];
            if let Some(read) = bytes.get(WAL_SALT) {
                salt.copy_from_slice(read);
            }
            (bytes.len() as u64, salt)
        });
        let main = std::fs::metadata(&self.db)
            .map_or((0, None), |meta| (meta.len(), meta.modified().ok()));
        Mark { wal, salt, main }
    }

    fn settled(&self) {
        self.floor.set(Some(self.mark()));
    }

    fn torn(&self, before: Mark) -> (u64, u64) {
        let after = self.mark();
        let low = match *self.floor.get() {
            Some(floor) if floor.salt == before.salt => before.wal.max(floor.wal),
            _ => before.wal,
        };
        if after.salt != before.salt || after.main != before.main || after.wal <= low {
            return (0, 0);
        }
        (low, after.wal)
    }
}

pub fn wal_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_owned();
    name.push("-wal");
    PathBuf::from(name)
}

pub fn shm_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_owned();
    name.push("-shm");
    PathBuf::from(name)
}

fn die(point: Point, torn: Option<(u64, u64)>) -> ! {
    let (low, high) = torn.unwrap_or((0, 0));
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "NATIVE kill {} {low} {high}", point.name());
    let _ = out.flush();
    drop(out);
    loop {
        std::thread::park();
    }
}

struct Job {
    write: bool,
    statements: Vec<(&'static str, Vec<Lite>)>,
    reply: oneshot::Sender<Answer>,
}

pub struct NativeSqlite {
    jobs: unbounded::Sender<Job>,
    row_bytes_max: u64,
    killer: Arc<Killer>,
}

fn backend(error: rusqlite::Error) -> StoreError {
    StoreError::Backend(error.to_string())
}

fn stopped() -> StoreError {
    StoreError::Backend("the SQLite thread stopped".to_owned())
}

impl NativeSqlite {
    pub fn open(
        path: &Path,
        synchronous: &str,
        killer: Arc<Killer>,
        lazy_commit: bool,
    ) -> Result<Arc<Self>, StoreError> {
        let connection = Connection::open(path).map_err(backend)?;
        connection.busy_timeout(BUSY).map_err(backend)?;
        connection
            .query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
            .map_err(backend)?;
        connection
            .execute_batch(&format!("PRAGMA synchronous = {synchronous}"))
            .map_err(backend)?;
        let length = connection
            .limit(Limit::SQLITE_LIMIT_LENGTH)
            .map_err(backend)?;
        let row_bytes_max = u64::try_from(length)
            .map_err(|error| StoreError::Backend(format!("SQLite length {length}: {error}")))?;
        let (jobs, receiver) = unbounded::channel();
        std::thread::Builder::new()
            .name("nanocode-sim-native-sqlite".to_owned())
            .spawn(move || serve(connection, receiver, lazy_commit))
            .map_err(|error| StoreError::Backend(error.to_string()))?;
        Ok(Arc::new(Self {
            jobs,
            row_bytes_max,
            killer,
        }))
    }

    async fn submit(&self, write: bool, statements: Vec<(&'static str, Vec<Lite>)>) -> Answer {
        let before = write.then(|| {
            let mark = self.killer.mark();
            (self.killer.draw(), mark)
        });
        if let Some((Some(Kill::Before), _)) = before {
            die(Point::Sql, None);
        }
        let (reply, answer) = oneshot::channel();
        let job = Job {
            write,
            statements,
            reply,
        };
        if self.jobs.send(job).is_err() {
            return Err(stopped());
        }
        let answered = answer.await.map_err(|_| stopped())?;
        match before {
            Some((Some(Kill::After), _)) => die(Point::Sql, None),
            Some((Some(Kill::Torn), mark)) => die(Point::Sql, Some(self.killer.torn(mark))),
            Some(_) => self.killer.settled(),
            None => {}
        }
        answered
    }
}

fn serve(connection: Connection, mut jobs: unbounded::Receiver<Job>, lazy_commit: bool) {
    let mut open = false;
    while let Some(job) =
        nanocode_sync::block_on(poll_fn(|context| Pin::new(&mut jobs).poll_next(context)))
    {
        if open {
            open = false;
            if let Err(error) = connection.execute_batch("COMMIT") {
                let _ = job.reply.send(Err(backend(error)));
                continue;
            }
        }
        let begin = if job.write {
            "BEGIN IMMEDIATE"
        } else {
            "BEGIN DEFERRED"
        };
        let answer = connection
            .execute_batch(begin)
            .map_err(backend)
            .and_then(|()| statements(&connection, &job.statements));
        match answer {
            Ok(rows) if lazy_commit && job.write => {
                open = true;
                let _ = job.reply.send(Ok(rows));
            }
            Ok(rows) => {
                let committed = connection.execute_batch("COMMIT").map_err(backend);
                let _ = job.reply.send(committed.map(|()| rows));
            }
            Err(error) => {
                let _ = connection.execute_batch("ROLLBACK");
                let _ = job.reply.send(Err(error));
            }
        }
    }
    if open {
        let _ = connection.execute_batch("COMMIT");
    }
}

fn statements(
    connection: &Connection,
    statements: &[(&'static str, Vec<Lite>)],
) -> Result<Vec<Vec<Cells>>, StoreError> {
    let mut answered = Vec::with_capacity(statements.len());
    for (sql, params) in statements {
        let mut statement = connection.prepare_cached(sql).map_err(backend)?;
        let columns = statement.column_count();
        let mut rows = statement
            .query(params_from_iter(params.iter()))
            .map_err(backend)?;
        let mut collected = Vec::new();
        while let Some(row) = rows.next().map_err(backend)? {
            let mut cells = Vec::with_capacity(columns);
            for at in 0..columns {
                cells.push(match row.get_ref(at).map_err(backend)? {
                    rusqlite::types::ValueRef::Null => None,
                    rusqlite::types::ValueRef::Integer(number) => {
                        Some(number.to_string().into_bytes())
                    }
                    rusqlite::types::ValueRef::Real(number) => {
                        Some(number.to_string().into_bytes())
                    }
                    rusqlite::types::ValueRef::Text(bytes)
                    | rusqlite::types::ValueRef::Blob(bytes) => Some(bytes.to_vec()),
                });
            }
            collected.push(cells);
        }
        answered.push(collected);
    }
    Ok(answered)
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 15)]));
    }
    out
}

fn text_rows(results: Vec<Vec<Cells>>) -> Vec<Vec<SqlRow>> {
    results
        .into_iter()
        .map(|rows| {
            rows.into_iter()
                .map(|cells| {
                    cells
                        .into_iter()
                        .map(|cell| {
                            cell.map(|bytes| {
                                String::from_utf8(bytes).unwrap_or_else(|error| {
                                    String::from_utf8_lossy(error.as_bytes()).into_owned()
                                })
                            })
                        })
                        .collect()
                })
                .collect()
        })
        .collect()
}

impl Sql for NativeSqlite {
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
        let owned = statements
            .iter()
            .map(|statement| {
                let params = statement
                    .params
                    .iter()
                    .map(|&param| Lite::Text(param.to_owned()));
                (statement.sql, params.collect())
            })
            .collect();
        Box::pin(async move {
            let results = self.submit(access != SqlAccess::Read, owned).await?;
            Ok(text_rows(results))
        })
    }

    fn dialect(&self) -> SqlDialect {
        SqlDialect::Sqlite
    }

    fn binary_rows(&self) -> bool {
        true
    }

    fn stream<'a>(
        &'a self,
        access: SqlAccess,
        _settle: Settle,
        _operation: &'static str,
        statements: &'a [SqlQuery<'a>],
        sink: &'a mut dyn SqlSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let owned = statements
            .iter()
            .map(|statement| {
                let params = statement
                    .params
                    .iter()
                    .map(|param| match *param {
                        SqlParam::Text(text) => Lite::Text(text.to_owned()),
                        SqlParam::Int(value) => Lite::Integer(value),
                        SqlParam::Bytes(bytes) => Lite::Blob(bytes.to_vec()),
                        SqlParam::BytesArray(values) => Lite::Text(format!(
                            "[{}]",
                            values
                                .iter()
                                .map(|value| format!("\"{}\"", hex(value)))
                                .collect::<Vec<_>>()
                                .join(",")
                        )),
                    })
                    .collect();
                (statement.sql, params)
            })
            .collect();
        Box::pin(async move {
            let results = self.submit(access != SqlAccess::Read, owned).await?;
            for (at, rows) in results.iter().enumerate() {
                for cells in rows {
                    let columns: Vec<Option<&[u8]>> = cells.iter().map(Option::as_deref).collect();
                    sink.row(at, &columns)?;
                }
            }
            Ok(())
        })
    }
}
