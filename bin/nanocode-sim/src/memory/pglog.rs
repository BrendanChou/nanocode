//! The memory report's log on a real Postgres (NANOCODE_MEMORY_PG=postgres://...): SqlLog over PgSql,
//! each call run on a scoped thread of its own, whose platform host is the native one, so the
//! simulator's host never sees the connection. Every run opens a fresh database. Measurement only:
//! no gate line uses it.

use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode_durability_core::{
    Settle, Sql, SqlAccess, SqlDialect, SqlRow, SqlStatement, StoreError, StoreFuture,
};
use nanocode_store_sql::{PgOptions, PgPool, PgSql};
use nanocode_turnlog::{LogHost, SqlLog};

use super::reads::Reads;

const ENV: &str = "NANOCODE_MEMORY_PG";
const CONNECTIONS: usize = 2;
const LOAD_OPERATION: &str = "turn_log_load";

static RUNTIME: OnceLock<nanocode_executor::Runtime> = OnceLock::new();
static DATABASES: AtomicU64 = AtomicU64::new(0);

pub fn url() -> Option<String> {
    nanocode_store_sql::sim::buffer_rows(
        std::env::var_os("NANOCODE_MEMORY_PG_ROWS_BUFFERED").is_some(),
    );
    let url = std::env::var(ENV).ok().filter(|url| !url.is_empty())?;
    crate::host::real_outside_seeds();
    Some(url)
}

fn runtime() -> &'static nanocode_executor::Runtime {
    RUNTIME.get_or_init(|| {
        nanocode_executor::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .expect("a Postgres runtime starts")
    })
}

struct Pg {
    sql: PgSql,
    largest: Arc<AtomicU64>,
    reads: Arc<Reads>,
}

impl Pg {
    fn connect(url: &str, (largest, reads): (Arc<AtomicU64>, Arc<Reads>)) -> Result<Self, String> {
        let options = PgOptions::parse(url).map_err(|error| format!("{ENV}: {error}"))?;
        let pool = PgPool::new(options, CONNECTIONS);
        Ok(Self {
            sql: PgSql::reading(pool.clone(), pool),
            largest,
            reads,
        })
    }

    fn wrote(&self, statements: &[SqlStatement<'_>]) {
        let widest = statements
            .iter()
            .map(|statement| {
                statement
                    .params
                    .iter()
                    .map(|param| param.len())
                    .sum::<usize>()
            })
            .max()
            .unwrap_or(0);
        self.largest.fetch_max(widest as u64, Ordering::AcqRel);
        self.reads.wrote(
            statements
                .iter()
                .flat_map(|statement| statement.params.iter())
                .map(|param| param.len() as u64)
                .sum(),
        );
    }

    fn call(
        &self,
        access: SqlAccess,
        settle: Settle,
        operation: &'static str,
        statements: &[SqlStatement<'_>],
    ) -> Result<Vec<Vec<SqlRow>>, StoreError> {
        let loads = operation == LOAD_OPERATION;
        let reads = loads || access != SqlAccess::Write;
        if reads {
            self.reads.called();
        } else {
            self.wrote(statements);
        }
        let results = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    runtime().block_on(async {
                        match access {
                            SqlAccess::Write => self.sql.write(settle, operation, statements).await,
                            _ => self.sql.run(access, operation, statements).await,
                        }
                    })
                })
                .join()
                .unwrap_or_else(|_| Err(StoreError::Backend(format!("{operation} panicked"))))
        })?;
        if reads {
            let rows = results.iter().flatten();
            let bytes = rows
                .clone()
                .flatten()
                .flatten()
                .map(|cell| cell.len() as u64)
                .sum();
            let count = rows.count() as u64;
            self.reads.returned(count, bytes);
            if loads {
                self.reads.loaded(count, bytes);
            }
        }
        Ok(results)
    }
}

impl Sql for Pg {
    fn transaction<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        Box::pin(async move { self.call(SqlAccess::Write, Settle::Durable, operation, statements) })
    }

    fn run<'a>(
        &'a self,
        access: SqlAccess,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        Box::pin(async move { self.call(access, Settle::Durable, operation, statements) })
    }

    fn write<'a>(
        &'a self,
        settle: Settle,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        Box::pin(async move { self.call(SqlAccess::Write, settle, operation, statements) })
    }

    fn call_bound(&self) -> Option<Duration> {
        self.sql.call_bound()
    }

    fn read_capacity(&self) -> u32 {
        1
    }

    fn row_bytes_max(&self) -> Option<u64> {
        self.sql.row_bytes_max()
    }

    fn dialect(&self) -> SqlDialect {
        self.sql.dialect()
    }
}

/// A fresh database on the server url names, and a turn log in it.
pub async fn log(
    url: &str,
    largest: &Arc<AtomicU64>,
    reads: &Arc<Reads>,
) -> Result<(Arc<dyn LogHost>, String), String> {
    let (server, _) = url
        .rsplit_once('/')
        .ok_or_else(|| format!("{ENV}: no database in the URL"))?;
    let name = format!(
        "nc_memory_{}_{}",
        std::process::id(),
        DATABASES.fetch_add(1, Ordering::AcqRel)
    );
    let admin = Pg::connect(
        url,
        (Arc::new(AtomicU64::new(0)), Arc::new(Reads::default())),
    )?;
    let create: &'static str = Box::leak(format!("CREATE DATABASE {name}").into_boxed_str());
    admin
        .call(
            SqlAccess::Autocommit,
            Settle::Durable,
            "memory_database",
            &[SqlStatement {
                sql: create,
                params: Vec::new(),
            }],
        )
        .map_err(|error| format!("{ENV}: create {name}: {error}"))?;
    drop(admin);
    let database = format!("{server}/{name}");
    let host = attach(&database, largest, reads).await?;
    Ok((host, database))
}

pub async fn attach(
    database: &str,
    largest: &Arc<AtomicU64>,
    reads: &Arc<Reads>,
) -> Result<Arc<dyn LogHost>, String> {
    let pg = Arc::new(Pg::connect(
        database,
        (Arc::clone(largest), Arc::clone(reads)),
    )?);
    let migrated = SqlLog::migrate(&*pg)
        .await
        .map_err(|error| format!("{ENV}: migrate: {error}"))?;
    Ok(Arc::new(SqlLog::new(pg, &migrated)))
}
