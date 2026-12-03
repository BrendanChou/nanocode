use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use nanocode_durability_core::{
    Migration, Schema, Settle, Sql, SqlAccess, SqlDialect, SqlParam, SqlQuery, SqlSink,
    StoreError, StoreFuture, migrate_format,
};
use nanocode_sync::AtomMap;

use crate::formats::{FAMILY, LOG_FAMILY};
use crate::log::Retention;
use crate::store::{
    ChunkKey, ChunkSink, GateError, GateStore, Head, LegacyMigrator, LiveSink, Opened, Resolution,
    Session, Tip, cells_key, check, resolve,
};
use crate::wire::{Encoded, HASH_BYTES, Hash, Kind};

const SCHEMA_PG: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS mws_head (session BIGINT PRIMARY KEY, epoch BIGINT NOT NULL, last BIGINT NOT NULL, root BIGINT NOT NULL, root_day INTEGER NOT NULL, checksum BIGINT NOT NULL, id TEXT NOT NULL) WITH (fillfactor = 60)",
    "CREATE TABLE IF NOT EXISTS mws_gate (session BIGINT NOT NULL, seq BIGINT NOT NULL, day INTEGER NOT NULL, body BYTEA NOT NULL, PRIMARY KEY (session, seq, day)) PARTITION BY RANGE (day)",
    "ALTER TABLE mws_gate ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE TABLE IF NOT EXISTS mws_chunk (session BIGINT NOT NULL, seq BIGINT NOT NULL, ord INTEGER NOT NULL, day INTEGER NOT NULL, hash BYTEA NOT NULL, body BYTEA NOT NULL, PRIMARY KEY (session, seq, ord, day)) PARTITION BY RANGE (day)",
    "ALTER TABLE mws_chunk ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE TABLE IF NOT EXISTS mws_template (digest BYTEA PRIMARY KEY, body BYTEA NOT NULL)",
    "ALTER TABLE mws_template ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE OR REPLACE FUNCTION mws_days(first integer, count integer) RETURNS integer LANGUAGE plpgsql AS $days$ BEGIN FOR d IN first..first + count - 1 LOOP EXECUTE format('CREATE TABLE IF NOT EXISTS mws_gate_d%s PARTITION OF mws_gate FOR VALUES FROM (%s) TO (%s)', d, d, d + 1); EXECUTE format('CREATE TABLE IF NOT EXISTS mws_chunk_d%s PARTITION OF mws_chunk FOR VALUES FROM (%s) TO (%s)', d, d, d + 1); END LOOP; RETURN count; END $days$",
    "CREATE OR REPLACE FUNCTION mws_retire(before integer) RETURNS integer LANGUAGE plpgsql AS $retire$ DECLARE dropped integer := 0; part record; BEGIN IF EXISTS (SELECT 1 FROM mws_head WHERE root_day < before) THEN RAISE EXCEPTION 'mws_retire: % sessions still read gates before day %', (SELECT count(*) FROM mws_head WHERE root_day < before), before; END IF; FOR part IN SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent IN ('mws_gate'::regclass, 'mws_chunk'::regclass) AND CAST(substring(c.relname FROM '_d([0-9]+)$') AS integer) < before LOOP EXECUTE format('DROP TABLE %I', part.relname); dropped := dropped + 1; END LOOP; RETURN dropped; END $retire$",
];

const MIGRATIONS: [Migration; 1] = [Migration {
    statements: [crate::sqlite::SCHEMA, SCHEMA_PG],
    adopt: None,
}];

const DAYS: &str = "SELECT CAST(mws_days(CAST(floor(extract(epoch FROM statement_timestamp()) / 86400) AS integer), CAST($1::bigint AS integer)) AS bigint)";

const CLAIM: &str = "INSERT INTO mws_head (session, epoch, last, root, root_day, checksum, id) VALUES ($1::bigint, 1, 0, 0, CAST(floor(extract(epoch FROM statement_timestamp()) / 86400) AS integer), 0, $2::text) ON CONFLICT (session) DO UPDATE SET epoch = mws_head.epoch + 1 WHERE mws_head.id = excluded.id RETURNING epoch, last, root";

const TIP: &str = "SELECT epoch, last, root, checksum FROM mws_head WHERE session = $1::bigint";

const GATE: &str = "WITH d AS (SELECT CAST(floor(extract(epoch FROM statement_timestamp()) / 86400) AS integer) AS day), h AS (UPDATE mws_head SET last = $3::bigint, checksum = $4::bigint, root = CASE WHEN $5::bigint = 1 THEN $3::bigint ELSE mws_head.root END, root_day = CASE WHEN $5::bigint = 1 THEN d.day ELSE mws_head.root_day END FROM d WHERE mws_head.session = $1::bigint AND mws_head.epoch = $2::bigint AND mws_head.last = $3::bigint - 1 RETURNING mws_head.session, d.day), g AS (INSERT INTO mws_gate (session, seq, day, body) SELECT h.session, $3::bigint, h.day, $6::bytea FROM h RETURNING 1), c AS (INSERT INTO mws_chunk (session, seq, ord, day, hash, body) SELECT h.session, $3::bigint, CAST(u.ord AS integer) - 1, h.day, u.hash, u.body FROM h, unnest($7::bytea[], $8::bytea[]) WITH ORDINALITY AS u(hash, body, ord) RETURNING 1) SELECT (SELECT count(*) FROM g), (SELECT count(*) FROM c)";

const LIVE: &str = "SELECT h.epoch, h.last, h.root, g.seq, g.body FROM mws_head h LEFT JOIN LATERAL (SELECT mws_gate.seq, mws_gate.body FROM mws_gate WHERE mws_gate.session = h.session AND mws_gate.seq >= greatest(h.root, 1) AND mws_gate.seq <= h.last AND mws_gate.day >= h.root_day ORDER BY mws_gate.seq) g ON true WHERE h.session = $1::bigint";

const CHUNKS: &str = "SELECT k.at, c.hash, c.body FROM unnest(CAST(string_to_array($2::text, ',') AS BIGINT[]), CAST(string_to_array($3::text, ',') AS INTEGER[])) WITH ORDINALITY AS k(seq, ord, at) JOIN mws_chunk c ON c.session = $1::bigint AND c.seq = k.seq AND c.ord = k.ord AND c.day >= (SELECT root_day FROM mws_head WHERE session = $1::bigint) ORDER BY k.at";

const TEMPLATE: &str = "SELECT body FROM mws_template WHERE digest = $1::bytea";

const PUT_TEMPLATE: &str = "INSERT INTO mws_template (digest, body) VALUES ($1::bytea, $2::bytea) ON CONFLICT (digest) DO NOTHING";

const REBASE: &str =
    "SELECT id FROM mws_head WHERE root_day < CAST($1::bigint AS integer) ORDER BY session";

const RETIRE: &str = "SELECT CAST(mws_retire(CAST($1::bigint AS integer)) AS bigint)";

const FORGET: &str =
    "DELETE FROM mws_head WHERE session = $1::bigint AND id = $2::text RETURNING 1";

const HEX_PREFIX: &[u8] = b"\\x";

fn nibble(digit: u8) -> Result<u8, StoreError> {
    match digit {
        b'0'..=b'9' => Ok(digit - b'0'),
        b'a'..=b'f' => Ok(digit - b'a' + 10),
        b'A'..=b'F' => Ok(digit - b'A' + 10),
        _ => Err(invalid("a bytea column is not hex")),
    }
}

pub(crate) fn unhex(digits: &[u8]) -> Result<Vec<u8>, StoreError> {
    if !digits.len().is_multiple_of(2) {
        return Err(invalid("a bytea column has an odd number of hex digits"));
    }
    digits
        .as_chunks::<2>()
        .0
        .iter()
        .map(|[high, low]| Ok((nibble(*high)? << 4) | nibble(*low)?))
        .collect()
}

pub(crate) fn invalid(message: impl Into<String>) -> StoreError {
    StoreError::Backend(message.into())
}

pub(crate) const fn signed(value: u64) -> i64 {
    i64::from_ne_bytes(value.to_ne_bytes())
}

pub(crate) const fn unsigned(value: i64) -> u64 {
    u64::from_ne_bytes(value.to_ne_bytes())
}

pub(crate) fn present<'c>(columns: &[Option<&'c [u8]>], at: usize) -> Result<&'c [u8], StoreError> {
    columns
        .get(at)
        .ok_or_else(|| invalid(format!("a mws row has no column {at}")))?
        .ok_or_else(|| invalid(format!("a mws row's column {at} is NULL")))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rows {
    Text,
    Binary,
}

impl Rows {
    pub(crate) fn int(self, columns: &[Option<&[u8]>], at: usize) -> Result<i64, StoreError> {
        let bytes = present(columns, at)?;
        match self {
            Self::Binary => <[u8; 8]>::try_from(bytes)
                .map(i64::from_be_bytes)
                .map_err(|_| invalid(format!("a mws row's column {at} is not an int8"))),
            Self::Text => std::str::from_utf8(bytes)
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or_else(|| invalid(format!("a mws row's column {at} is not an integer"))),
        }
    }

    pub(crate) fn bytes<'c>(
        self,
        columns: &[Option<&'c [u8]>],
        at: usize,
    ) -> Result<Cow<'c, [u8]>, StoreError> {
        let bytes = present(columns, at)?;
        match self {
            Self::Binary => Ok(Cow::Borrowed(bytes)),
            Self::Text => bytes
                .strip_prefix(HEX_PREFIX)
                .ok_or_else(|| invalid(format!("a mws row's column {at} is not hex bytea")))
                .and_then(unhex)
                .map(Cow::Owned),
        }
    }

    pub(crate) fn head(self, columns: &[Option<&[u8]>]) -> Result<Head, StoreError> {
        Ok(Head {
            epoch: unsigned(self.int(columns, 0)?),
            last: unsigned(self.int(columns, 1)?),
            root: unsigned(self.int(columns, 2)?),
            deferred_base: 0,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retire {
    pub before_day: u32,
    pub rebase: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Postgres(Rows),
    Log(Rows),
    Sole(Rows),
    Sqlite(Rows),
}

pub struct SqlGates<H: ?Sized> {
    layout: Layout,
    pub(crate) host: Arc<H>,
    pub(crate) slots: AtomMap<u64, i64>,
    pub(crate) checked: AtomicBool,
    pub(crate) retention: Retention,
    pub(crate) legacy: Option<Arc<dyn LegacyMigrator + Send + Sync>>,
}

impl<H: ?Sized> SqlGates<H> {
    pub const SCHEMA: Schema = Schema {
        component: FAMILY,
        migrations: &MIGRATIONS,
    };

    pub const LOG_SCHEMA: Schema = Schema {
        component: LOG_FAMILY,
        migrations: &crate::log::MIGRATIONS,
    };
}

impl<H: Sql + ?Sized> SqlGates<H> {
    pub async fn open(host: Arc<H>, days_ahead: u32) -> Result<Self, StoreError> {
        migrate_format(host.as_ref(), FAMILY, &MIGRATIONS).await?;
        let layout = match host.dialect() {
            SqlDialect::Sqlite if host.binary_rows() => Layout::Sqlite(Rows::Binary),
            SqlDialect::Sqlite => Layout::Sqlite(Rows::Text),
            SqlDialect::Postgres if host.binary_rows() => Layout::Postgres(Rows::Binary),
            SqlDialect::Postgres => Layout::Postgres(Rows::Text),
        };
        let gates = Self {
            layout,
            host,
            slots: AtomMap::new(),
            checked: AtomicBool::new(true),
            retention: Retention::History,
            legacy: None,
        };
        if let Layout::Postgres(_) = layout {
            gates.days(days_ahead).await?;
        }
        Ok(gates)
    }

    pub async fn sole(host: Arc<H>) -> Result<Self, StoreError> {
        if host.dialect() != SqlDialect::Sqlite {
            return Err(invalid("a sole writer's gate layout runs only on SQLite"));
        }
        migrate_format(host.as_ref(), FAMILY, &MIGRATIONS).await?;
        let rows = if host.binary_rows() {
            Rows::Binary
        } else {
            Rows::Text
        };
        Ok(Self {
            layout: Layout::Sole(rows),
            host,
            slots: AtomMap::new(),
            checked: AtomicBool::new(true),
            retention: Retention::History,
            legacy: None,
        })
    }

    pub async fn log(host: Arc<H>) -> Result<Self, StoreError> {
        Self::log_retaining(host, Retention::History).await
    }

    pub async fn log_retaining(host: Arc<H>, retention: Retention) -> Result<Self, StoreError> {
        if host.dialect() != SqlDialect::Postgres {
            return Err(invalid(
                "the append-only gate log layout runs only on Postgres",
            ));
        }
        let rows = if host.binary_rows() {
            Rows::Binary
        } else {
            Rows::Text
        };
        Ok(Self {
            layout: Layout::Log(rows),
            host,
            slots: AtomMap::new(),
            checked: AtomicBool::new(false),
            retention,
            legacy: None,
        })
    }

    pub fn reader(host: Arc<H>) -> Result<Self, StoreError> {
        if host.dialect() != SqlDialect::Sqlite {
            return Err(invalid(
                "a gate log reader without migrations runs only on SQLite",
            ));
        }
        let rows = if host.binary_rows() {
            Rows::Binary
        } else {
            Rows::Text
        };
        Ok(Self {
            layout: Layout::Sqlite(rows),
            host,
            slots: AtomMap::new(),
            checked: AtomicBool::new(true),
            retention: Retention::History,
            legacy: None,
        })
    }

    pub fn with_legacy(mut self, migrator: Arc<dyn LegacyMigrator + Send + Sync>) -> Self {
        self.legacy = Some(migrator);
        self
    }

    pub(crate) fn log_rows(&self) -> Result<Rows, StoreError> {
        match self.layout {
            Layout::Log(rows) => Ok(rows),
            Layout::Postgres(_) | Layout::Sole(_) | Layout::Sqlite(_) => Err(invalid(
                "reclaiming below a base runs only on the append-only gate log layout",
            )),
        }
    }

    pub(crate) const fn sole_writer(&self) -> bool {
        matches!(self.layout, Layout::Sole(_))
    }

    pub(crate) const fn sqlite_rows(&self) -> Rows {
        match self.layout {
            Layout::Postgres(rows)
            | Layout::Log(rows)
            | Layout::Sole(rows)
            | Layout::Sqlite(rows) => rows,
        }
    }

    fn rows(&self) -> Result<Rows, StoreError> {
        match self.layout {
            Layout::Postgres(rows) => Ok(rows),
            Layout::Log(_) | Layout::Sole(_) | Layout::Sqlite(_) => Err(invalid(
                "day partitions and their retirement run only on the partitioned Postgres layout",
            )),
        }
    }

    pub async fn days(&self, ahead: u32) -> Result<(), StoreError> {
        let count = ahead
            .checked_add(1)
            .ok_or_else(|| invalid("a day count past u32"))?;
        self.ints::<1>(
            SqlAccess::Schema,
            "mws_days",
            DAYS,
            vec![SqlParam::Int(i64::from(count))],
        )
        .await
        .map(drop)
    }

    pub async fn rebase_plan(&self, before_day: u32) -> Result<Retire, StoreError> {
        self.rows()?;
        let mut rebase = Vec::new();
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            let id = std::str::from_utf8(present(columns, 0)?)
                .map_err(|_| invalid("a session id is not UTF-8"))?;
            rebase.push(id.to_owned());
            Ok(())
        };
        self.query(
            SqlAccess::Read,
            "mws_rebase",
            REBASE,
            vec![SqlParam::Int(i64::from(before_day))],
            &mut sink,
        )
        .await?;
        Ok(Retire { before_day, rebase })
    }

    pub async fn retire(&self, before_day: u32) -> Result<u64, StoreError> {
        match self
            .ints::<1>(
                SqlAccess::Schema,
                "mws_retire",
                RETIRE,
                vec![SqlParam::Int(i64::from(before_day))],
            )
            .await?
        {
            Some([dropped]) => Ok(unsigned(dropped)),
            None => Err(invalid("mws_retire answered no row")),
        }
    }

    pub async fn forget(&self, session: &Session) -> Result<bool, StoreError> {
        if let Layout::Log(_) = self.layout {
            return self.forget_log(session).await;
        }
        self.ints::<1>(
            SqlAccess::Write,
            "mws_forget",
            FORGET,
            vec![
                SqlParam::Int(signed(session.key())),
                SqlParam::Text(session.id()),
            ],
        )
        .await
        .map(|row| row.is_some())
    }

    async fn query(
        &self,
        access: SqlAccess,
        operation: &'static str,
        sql: &'static str,
        params: Vec<SqlParam<'_>>,
        sink: &mut dyn SqlSink,
    ) -> Result<(), StoreError> {
        let statements = [SqlQuery { sql, params }];
        self.host
            .stream(access, Settle::Durable, operation, &statements, sink)
            .await
    }

    async fn ints<const N: usize>(
        &self,
        access: SqlAccess,
        operation: &'static str,
        sql: &'static str,
        params: Vec<SqlParam<'_>>,
    ) -> Result<Option<[i64; N]>, StoreError> {
        let rows = self.rows()?;
        let mut read = None;
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            if read.is_some() {
                return Err(invalid(format!("{operation} answered more than one row")));
            }
            let mut values = [0; N];
            for (at, value) in values.iter_mut().enumerate() {
                *value = rows.int(columns, at)?;
            }
            read = Some(values);
            Ok(())
        };
        self.query(access, operation, sql, params, &mut sink)
            .await?;
        Ok(read)
    }

    async fn claim_now(&self, session: &Session) -> Result<Head, StoreError> {
        match self
            .ints::<3>(
                SqlAccess::Write,
                "mws_claim",
                CLAIM,
                vec![
                    SqlParam::Int(signed(session.key())),
                    SqlParam::Text(session.id()),
                ],
            )
            .await?
        {
            Some([epoch, last, root]) => Ok(Head {
                epoch: unsigned(epoch),
                last: unsigned(last),
                root: unsigned(root),
                deferred_base: 0,
            }),
            None => Err(StoreError::NotCommitted(format!(
                "session {} shares its key with another session",
                session.id()
            ))),
        }
    }

    async fn tip_now(&self, session: &Session) -> Result<Option<Tip>, StoreError> {
        let Some([epoch, last, root, checksum]) = self
            .ints::<4>(
                SqlAccess::Read,
                "mws_tip",
                TIP,
                vec![SqlParam::Int(signed(session.key()))],
            )
            .await?
        else {
            return Ok(None);
        };
        let head = Head {
            epoch: unsigned(epoch),
            last: unsigned(last),
            root: unsigned(root),
            deferred_base: 0,
        };
        let check = (head.last > 0).then_some(unsigned(checksum));
        Ok(Some(Tip { head, check }))
    }

    async fn append_now(
        &self,
        session: &Session,
        head: Head,
        gate: &Encoded,
    ) -> Result<Head, GateError> {
        let seq = gate.header.seq;
        if crate::sim::mutated(crate::sim::Mutation::SqlGateSplit) {
            self.tip_now(session).await.map_err(GateError::Backend)?;
        }
        if gate.header.epoch != head.epoch || seq != head.next() {
            return Err(self.fenced(session).await);
        }
        let checksum = check(&gate.bytes)
            .ok_or_else(|| GateError::Backend(invalid("a gate shorter than its check")))?;
        let hashes: Vec<&[u8]> = gate.chunks.iter().map(|row| row.hash.as_slice()).collect();
        let bodies: Vec<&[u8]> = gate.chunks.iter().map(|row| row.body.as_slice()).collect();
        let params = vec![
            SqlParam::Int(signed(session.key())),
            SqlParam::Int(signed(head.epoch)),
            SqlParam::Int(signed(seq)),
            SqlParam::Int(signed(checksum)),
            SqlParam::Int(i64::from(gate.header.kind == Kind::Compaction)),
            SqlParam::Bytes(&gate.bytes),
            SqlParam::BytesArray(&hashes),
            SqlParam::BytesArray(&bodies),
        ];
        let rows = self.rows().map_err(GateError::Backend)?;
        let mut answer = None;
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            answer = Some(rows.int(columns, 0).and_then(|gates| {
                rows.int(columns, 1)
                    .map(|chunks| (unsigned(gates), unsigned(chunks)))
            }));
            Ok(())
        };
        match self
            .query(SqlAccess::Write, "mws_gate", GATE, params, &mut sink)
            .await
        {
            Ok(()) => {}
            Err(StoreError::Unadmitted { .. } | StoreError::Queued { .. }) => {
                return Err(GateError::Backend(StoreError::NotCommitted(
                    "the gate was never sent".to_owned(),
                )));
            }
            Err(_) => return Err(GateError::Uncertain),
        }
        let (gates, chunks) = answer
            .ok_or_else(|| invalid("the gate statement answered no row"))
            .flatten()
            .map_err(GateError::Backend)?;
        match gates {
            1 if chunks == gate.chunks.len() as u64 => Ok(head.after(gate.header.kind, seq)),
            1 => Err(GateError::Backend(invalid(format!(
                "gate {seq} landed {chunks} of {} chunk rows",
                gate.chunks.len()
            )))),
            0 if crate::sim::mutated(crate::sim::Mutation::SqlFenceUnchecked) => {
                Ok(head.after(gate.header.kind, seq))
            }
            0 => {
                let tip = self
                    .tip_now(session)
                    .await
                    .map_err(|_| GateError::Uncertain)?
                    .ok_or_else(|| {
                        GateError::Backend(StoreError::NotCommitted(
                            "the session was never claimed".to_owned(),
                        ))
                    })?;
                match resolve(gate, head, tip) {
                    Resolution::Committed(head) => Ok(head),
                    Resolution::Retry | Resolution::Fenced(_) => {
                        Err(GateError::Fenced { head: tip.head })
                    }
                }
            }
            landed => Err(GateError::Backend(invalid(format!(
                "gate {seq} landed {landed} gate rows"
            )))),
        }
    }

    async fn fenced(&self, session: &Session) -> GateError {
        match self.tip_now(session).await {
            Ok(Some(tip)) => GateError::Fenced { head: tip.head },
            Ok(None) => GateError::Backend(StoreError::NotCommitted(
                "the session was never claimed".to_owned(),
            )),
            Err(error) => GateError::Backend(error),
        }
    }

    async fn live_now(
        &self,
        session: &Session,
        sink: &mut dyn LiveSink,
    ) -> Result<Head, StoreError> {
        let rows = self.rows()?;
        let mut read: Option<(Head, u64)> = None;
        let mut gates = |_: usize, columns: &[Option<&[u8]>]| {
            let (_, expected) = match read.as_mut() {
                Some(read) => read,
                None => {
                    let head = rows.head(columns)?;
                    sink.head(head)?;
                    read.insert((head, head.first()))
                }
            };
            if columns.get(3).copied().flatten().is_none() {
                return Ok(());
            }
            let seq = unsigned(rows.int(columns, 3)?);
            if seq != *expected {
                return Err(invalid(format!(
                    "the live gates skip from {expected} to {seq}"
                )));
            }
            sink.gate(seq, &rows.bytes(columns, 4)?)?;
            *expected += 1;
            Ok(())
        };
        self.query(
            SqlAccess::Read,
            "mws_live",
            LIVE,
            vec![SqlParam::Int(signed(session.key()))],
            &mut gates,
        )
        .await?;
        let Some((head, expected)) = read else {
            return Err(StoreError::NotCommitted(
                "the session was never claimed".to_owned(),
            ));
        };
        if expected != head.last + 1 && head.last > 0 {
            return Err(invalid(format!(
                "the live gates end at {} below the head's {}",
                expected - 1,
                head.last
            )));
        }
        Ok(head)
    }

    async fn chunks_now(
        &self,
        session: &Session,
        keys: &[ChunkKey],
        sink: &mut dyn ChunkSink,
    ) -> Result<(), StoreError> {
        if keys.is_empty() {
            return Ok(());
        }
        let seqs = keys
            .iter()
            .map(|chunk| chunk.seq.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let ords = keys
            .iter()
            .map(|chunk| chunk.ord.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let rows = self.rows()?;
        let mut read = 0;
        let mut chunks = |_: usize, columns: &[Option<&[u8]>]| {
            let at = unsigned(rows.int(columns, 0)?);
            let chunk = usize::try_from(at)
                .ok()
                .filter(|&at| at == read + 1)
                .and_then(|at| keys.get(at - 1))
                .ok_or_else(|| StoreError::NotCommitted("a chunk row is missing".to_owned()))?;
            let stored: Hash = rows
                .bytes(columns, 1)?
                .as_ref()
                .try_into()
                .map_err(|_| invalid(format!("a chunk hash is not {HASH_BYTES} bytes")))?;
            if stored != chunk.hash {
                return Err(invalid("a chunk row holds another hash"));
            }
            sink.chunk(*chunk, &rows.bytes(columns, 2)?)?;
            read += 1;
            Ok(())
        };
        self.query(
            SqlAccess::Read,
            "mws_chunks",
            CHUNKS,
            vec![
                SqlParam::Int(signed(session.key())),
                SqlParam::Text(&seqs),
                SqlParam::Text(&ords),
            ],
            &mut chunks,
        )
        .await?;
        if read != keys.len() {
            return Err(StoreError::NotCommitted(format!(
                "{} of {} chunk rows are missing",
                keys.len() - read,
                keys.len()
            )));
        }
        Ok(())
    }

    async fn template_now(&self, digest: &Hash) -> Result<Option<Vec<u8>>, StoreError> {
        let rows = self.rows()?;
        let mut body = None;
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            if body.is_some() {
                return Err(invalid("mws_template answered more than one row"));
            }
            body = Some(rows.bytes(columns, 0)?.into_owned());
            Ok(())
        };
        self.query(
            SqlAccess::Read,
            "mws_template",
            TEMPLATE,
            vec![SqlParam::Bytes(digest)],
            &mut sink,
        )
        .await?;
        Ok(body)
    }

    async fn put_template_now(&self, digest: &Hash, body: &[u8]) -> Result<(), StoreError> {
        let mut sink = |_: usize, _: &[Option<&[u8]>]| Ok(());
        self.query(
            SqlAccess::Write,
            "mws_put_template",
            PUT_TEMPLATE,
            vec![SqlParam::Bytes(digest), SqlParam::Bytes(body)],
            &mut sink,
        )
        .await
    }
}

impl<H: Sql + ?Sized> GateStore for SqlGates<H> {
    fn keeps_records(&self) -> bool {
        matches!(self.layout, Layout::Sole(_))
    }

    fn put_record<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Sole(_) => self.put_record_sqlite(session, body).await,
                Layout::Postgres(_) | Layout::Log(_) | Layout::Sqlite(_) => Err(invalid(
                    "session records live only in the sole writer's gate layout",
                )),
            }
        })
    }

    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Sole(_) => self.records_sqlite().await,
                Layout::Postgres(_) | Layout::Log(_) | Layout::Sqlite(_) => Err(invalid(
                    "session records live only in the sole writer's gate layout",
                )),
            }
        })
    }

    fn keeps_snapshots(&self) -> bool {
        matches!(self.layout, Layout::Sole(_))
    }

    fn put_snapshot<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Sole(_) => self.put_snapshot_sqlite(session, body).await,
                Layout::Postgres(_) | Layout::Log(_) | Layout::Sqlite(_) => Ok(()),
            }
        })
    }

    fn snapshot<'a>(
        &'a self,
        session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Sole(_) => self.snapshot_sqlite(session).await,
                Layout::Postgres(_) | Layout::Log(_) | Layout::Sqlite(_) => Ok(None),
            }
        })
    }

    fn keeps_cells(&self) -> bool {
        matches!(self.layout, Layout::Sole(_))
    }

    fn put_cells<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Sole(_) => {
                    self.put_keyed_sqlite(&cells_key(session), body, "mws_put_cells")
                        .await
                }
                Layout::Postgres(_) | Layout::Log(_) | Layout::Sqlite(_) => Err(invalid(
                    "Code Mode cell journals live only in the sole writer's gate layout",
                )),
            }
        })
    }

    fn cells<'a>(
        &'a self,
        session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Sole(_) => self.keyed_sqlite(&cells_key(session), "mws_cells").await,
                Layout::Postgres(_) | Layout::Log(_) | Layout::Sqlite(_) => Ok(None),
            }
        })
    }

    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Postgres(_) => self.claim_now(session).await,
                Layout::Log(_) => self.claim_log(session).await,
                Layout::Sole(_) | Layout::Sqlite(_) => self.claim_sqlite(session).await,
            }
        })
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Postgres(_) => self.tip_now(session).await,
                Layout::Log(_) => self.tip_log(session).await,
                Layout::Sole(_) | Layout::Sqlite(_) => self.tip_sqlite(session).await,
            }
        })
    }

    fn open<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Opened, StoreError>> {
        Box::pin(async move {
            if let Layout::Log(_) = self.layout {
                return self.open_log(session, sink).await;
            }
            let claimed = self.claim(session).await?;
            let stored = if self.sole_writer() {
                self.live_tip_sqlite(session, sink).await
            } else {
                self.live(session, sink).await
            };
            Ok(Opened { claimed, stored })
        })
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Postgres(_) => self.append_now(session, head, gate).await,
                Layout::Log(_) => self.append_log(session, head, gate, &[], &[]).await,
                Layout::Sole(_) | Layout::Sqlite(_) => {
                    self.append_sqlite(session, head, gate).await
                }
            }
        })
    }

    fn append_templated<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
        templates: &'a [Hash],
        uploads: &'a [(Hash, &'a [u8])],
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(async move {
            if let Layout::Log(_) = self.layout {
                return self
                    .append_log(session, head, gate, templates, uploads)
                    .await;
            }
            for (digest, body) in uploads {
                let stored = self.template(digest).await.map_err(GateError::Backend)?;
                if stored.is_none() {
                    self.put_template(digest, body)
                        .await
                        .map_err(GateError::Backend)?;
                }
            }
            self.append(session, head, gate).await
        })
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Postgres(_) => self.live_now(session, sink).await,
                Layout::Log(_) => self.live_log(session, sink).await,
                Layout::Sole(_) if crate::sim::mutated(crate::sim::Mutation::SoleLiveTip) => {
                    self.live_tip_sqlite(session, sink).await
                }
                Layout::Sole(_) | Layout::Sqlite(_) => self.live_sqlite(session, sink).await,
            }
        })
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Postgres(_) => self.chunks_now(session, keys, sink).await,
                Layout::Log(_) => self.chunks_log(session, keys, sink).await,
                Layout::Sole(_) | Layout::Sqlite(_) => {
                    self.chunks_sqlite(session, keys, sink).await
                }
            }
        })
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Postgres(_) => self.template_now(digest).await,
                Layout::Log(_) => self.template_log(digest).await,
                Layout::Sole(_) | Layout::Sqlite(_) => self.template_sqlite(digest).await,
            }
        })
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            match self.layout {
                Layout::Postgres(_) => self.put_template_now(digest, body).await,
                Layout::Log(_) => self.put_template_log(digest, body).await,
                Layout::Sole(_) | Layout::Sqlite(_) => self.put_template_sqlite(digest, body).await,
            }
        })
    }
}
