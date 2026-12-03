use std::borrow::Cow;

use nanocode_durability_core::{
    Migration, Settle, Sql, SqlAccess, SqlParam, SqlQuery, SqlSink, StoreError, migrate_format,
};

use std::sync::atomic::Ordering;

use crate::formats::{LOG_FAMILY, LOG_VERSION};
use crate::sql::{Rows, SqlGates, invalid, signed, unsigned};
use crate::store::{
    ChunkKey, ChunkSink, GateError, Head, LiveSink, Opened, Resolution, Session, Tip, check,
    resolve,
};
use crate::wire::{CHECK_BYTES, Encoded, HASH_BYTES, Hash, Kind};

const SCHEMA_LOG: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS mws_log_owner (session BIGINT PRIMARY KEY, epoch BIGINT NOT NULL, id TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS mws_log (session BIGINT NOT NULL, seq BIGINT NOT NULL, body BYTEA NOT NULL, templates BYTEA[], PRIMARY KEY (session, seq)) WITH (fillfactor = 100, toast_tuple_target = 8160)",
    "ALTER TABLE mws_log ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE TABLE IF NOT EXISTS mws_log_base (session BIGINT NOT NULL, seq BIGINT NOT NULL, PRIMARY KEY (session, seq)) WITH (fillfactor = 100)",
    "CREATE TABLE IF NOT EXISTS mws_log_chunk (session BIGINT NOT NULL, seq BIGINT NOT NULL, ord INTEGER NOT NULL, hash BYTEA NOT NULL, body BYTEA NOT NULL, PRIMARY KEY (session, seq, ord)) WITH (fillfactor = 100, toast_tuple_target = 8160)",
    "ALTER TABLE mws_log_chunk ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE TABLE IF NOT EXISTS mws_log_template (digest BYTEA PRIMARY KEY, body BYTEA NOT NULL)",
    "ALTER TABLE mws_log_template ALTER COLUMN body SET STORAGE EXTERNAL",
    "CREATE OR REPLACE FUNCTION mws_log_fence(s bigint, e bigint) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $fence$ BEGIN IF current_setting('transaction_isolation') <> 'read committed' THEN RAISE EXCEPTION 'mws_log_fence: a gate fences only under read committed, not %', current_setting('transaction_isolation'); END IF; PERFORM pg_advisory_xact_lock_shared(s); RETURN EXISTS (SELECT 1 FROM mws_log_owner o WHERE o.session = s AND o.epoch = e); END $fence$",
    "CREATE OR REPLACE FUNCTION mws_log_claim(s bigint, who text, f bigint) RETURNS TABLE (claimed bigint, last_seq bigint, root_seq bigint) LANGUAGE plpgsql VOLATILE AS $claim$ BEGIN IF NOT EXISTS (SELECT 1 FROM nanocode_formats n WHERE n.component = 'gatelog_log' AND n.version = f) THEN RAISE EXCEPTION 'mws_log_claim: the gatelog_log format is not %', f; END IF; PERFORM pg_advisory_xact_lock(s); INSERT INTO mws_log_owner AS o (session, epoch, id) VALUES (s, 1, who) ON CONFLICT (session) DO UPDATE SET epoch = o.epoch + 1 WHERE o.id = excluded.id RETURNING o.epoch INTO claimed; IF claimed IS NULL THEN RETURN; END IF; SELECT coalesce(max(l.seq), 0) INTO last_seq FROM mws_log l WHERE l.session = s; SELECT coalesce(max(b.seq), 0) INTO root_seq FROM mws_log_base b WHERE b.session = s; RETURN NEXT; END $claim$",
];

const PART_HEAD: i64 = 0;

const PART_TEMPLATE: i64 = 1;

const PART_CHUNK: i64 = 2;

const PART_GATE: i64 = 3;

pub(crate) const MIGRATIONS: [Migration; 1] = [Migration {
    statements: [&[], SCHEMA_LOG],
    adopt: None,
}];

const CLAIM: &str =
    "SELECT claimed, last_seq, root_seq FROM mws_log_claim($1::bigint, $2::text, $3::bigint)";

const TIP: &str = "SELECT o.epoch, coalesce(l.seq, 0), (SELECT coalesce(max(b.seq), 0) FROM mws_log_base b WHERE b.session = o.session), l.tail FROM mws_log_owner o LEFT JOIN LATERAL (SELECT g.seq, substring(g.body FROM octet_length(g.body) - 7) AS tail FROM mws_log g WHERE g.session = o.session ORDER BY g.seq DESC LIMIT 1) l ON true WHERE o.session = $1::bigint";

const GATE: &str = "WITH f AS (SELECT mws_log_fence($1::bigint, $2::bigint) AS held), g AS (INSERT INTO mws_log (session, seq, body, templates) SELECT $1::bigint, $3::bigint, $5::bytea, CASE WHEN cardinality($8::bytea[]) = 0 THEN NULL ELSE $8::bytea[] END FROM f WHERE f.held AND NOT EXISTS (SELECT 1 FROM mws_log p WHERE p.session = $1::bigint AND p.seq = $3::bigint) AND ($3::bigint = 1 OR EXISTS (SELECT 1 FROM mws_log p WHERE p.session = $1::bigint AND p.seq = $3::bigint - 1)) RETURNING seq), b AS (INSERT INTO mws_log_base (session, seq) SELECT $1::bigint, $4::bigint FROM g WHERE $4::bigint > 0 RETURNING 1), c AS (INSERT INTO mws_log_chunk (session, seq, ord, hash, body) SELECT $1::bigint, g.seq, CAST(u.ord AS integer) - 1, u.hash, u.body FROM g, unnest($6::bytea[], $7::bytea[]) WITH ORDINALITY AS u(hash, body, ord) RETURNING 1), t AS (INSERT INTO mws_log_template (digest, body) SELECT u.digest, u.body FROM g, unnest($9::bytea[], $10::bytea[]) AS u(digest, body) ON CONFLICT (digest) DO NOTHING RETURNING 1) SELECT (SELECT count(*) FROM g), (SELECT count(*) FROM b), (SELECT count(*) FROM c)";

const GATE_LIVE: &str = "WITH f AS (SELECT mws_log_fence($1::bigint, $2::bigint) AS held), g AS (INSERT INTO mws_log (session, seq, body, templates) SELECT $1::bigint, $3::bigint, $5::bytea, CASE WHEN cardinality($8::bytea[]) = 0 THEN NULL ELSE $8::bytea[] END FROM f WHERE f.held AND NOT EXISTS (SELECT 1 FROM mws_log p WHERE p.session = $1::bigint AND p.seq = $3::bigint) AND ($3::bigint = 1 OR EXISTS (SELECT 1 FROM mws_log p WHERE p.session = $1::bigint AND p.seq = $3::bigint - 1)) RETURNING seq), b AS (INSERT INTO mws_log_base (session, seq) SELECT $1::bigint, $4::bigint FROM g WHERE $4::bigint > 0 RETURNING 1), c AS (INSERT INTO mws_log_chunk (session, seq, ord, hash, body) SELECT $1::bigint, g.seq, CAST(u.ord AS integer) - 1, u.hash, u.body FROM g, unnest($6::bytea[], $7::bytea[]) WITH ORDINALITY AS u(hash, body, ord) RETURNING 1), t AS (INSERT INTO mws_log_template (digest, body) SELECT u.digest, u.body FROM g, unnest($9::bytea[], $10::bytea[]) AS u(digest, body) ON CONFLICT (digest) DO NOTHING RETURNING 1), x AS (DELETE FROM mws_log d USING g WHERE $4::bigint > 0 AND d.session = $1::bigint AND d.seq < $4::bigint RETURNING 1), y AS (DELETE FROM mws_log_chunk d USING g WHERE $4::bigint > 0 AND d.session = $1::bigint AND d.seq < $4::bigint RETURNING 1), z AS (DELETE FROM mws_log_base d USING g WHERE $4::bigint > 0 AND d.session = $1::bigint AND d.seq < $4::bigint RETURNING 1) SELECT (SELECT count(*) FROM g), (SELECT count(*) FROM b), (SELECT count(*) FROM c)";

const LIVE: &str = "WITH h AS MATERIALIZED (SELECT o.epoch, (SELECT coalesce(max(g.seq), 0) FROM mws_log g WHERE g.session = o.session) AS last, (SELECT coalesce(max(b.seq), 0) FROM mws_log_base b WHERE b.session = o.session) AS root FROM mws_log_owner o WHERE o.session = $1::bigint) SELECT h.epoch, h.last, h.root, NULL::bigint AS seq, NULL::bytea AS body, NULL::bytea AS hash, 0::bigint AS part, NULL::bigint AS ord FROM h UNION ALL SELECT NULL, NULL, NULL, NULL, t.body, t.digest, 1, NULL FROM mws_log_template t WHERE t.digest IN (SELECT unnest(g.templates) FROM h CROSS JOIN mws_log g WHERE g.session = $1::bigint AND g.seq >= greatest(h.root, 1) AND g.seq <= h.last AND g.templates IS NOT NULL) UNION ALL SELECT NULL, NULL, NULL, c.seq, c.body, c.hash, 2, c.ord FROM h CROSS JOIN mws_log_chunk c WHERE c.session = $1::bigint AND c.seq >= greatest(h.root, 1) AND c.seq <= h.last UNION ALL SELECT NULL, NULL, NULL, g.seq, g.body, NULL, 3, NULL FROM h CROSS JOIN mws_log g WHERE g.session = $1::bigint AND g.seq >= greatest(h.root, 1) AND g.seq <= h.last ORDER BY part, seq, ord";

const CHUNKS: &str = "SELECT k.at, c.hash, c.body FROM unnest(CAST(string_to_array($2::text, ',') AS BIGINT[]), CAST(string_to_array($3::text, ',') AS INTEGER[])) WITH ORDINALITY AS k(seq, ord, at) JOIN mws_log_chunk c ON c.session = $1::bigint AND c.seq = k.seq AND c.ord = k.ord ORDER BY k.at";

const TEMPLATE: &str = "SELECT body FROM mws_log_template WHERE digest = $1::bytea";

const PUT_TEMPLATE: &str = "INSERT INTO mws_log_template (digest, body) VALUES ($1::bytea, $2::bytea) ON CONFLICT (digest) DO NOTHING";

const RECLAIM: &str = "WITH r AS (SELECT coalesce(max(b.seq), 0) AS root FROM mws_log_base b WHERE b.session = $1::bigint), g AS (DELETE FROM mws_log x USING r WHERE x.session = $1::bigint AND x.seq < r.root RETURNING 1), c AS (DELETE FROM mws_log_chunk x USING r WHERE x.session = $1::bigint AND x.seq < r.root RETURNING 1), b AS (DELETE FROM mws_log_base x USING r WHERE x.session = $1::bigint AND x.seq < r.root RETURNING 1) SELECT (SELECT count(*) FROM g), (SELECT count(*) FROM c), (SELECT count(*) FROM b)";

const FORGET: &str = "WITH o AS (DELETE FROM mws_log_owner WHERE session = $1::bigint AND id = $2::text RETURNING session), g AS (DELETE FROM mws_log x USING o WHERE x.session = o.session RETURNING 1), c AS (DELETE FROM mws_log_chunk x USING o WHERE x.session = o.session RETURNING 1), b AS (DELETE FROM mws_log_base x USING o WHERE x.session = o.session RETURNING 1) SELECT (SELECT count(*) FROM o), (SELECT count(*) FROM g), (SELECT count(*) FROM c), (SELECT count(*) FROM b)";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retention {
    History,
    Live,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reclaimed {
    pub gates: u64,
    pub chunks: u64,
    pub bases: u64,
}

impl<H: Sql + ?Sized> SqlGates<H> {
    async fn log_query(
        &self,
        access: SqlAccess,
        settle: Settle,
        operation: &'static str,
        sql: &'static str,
        params: Vec<SqlParam<'_>>,
        sink: &mut dyn SqlSink,
    ) -> Result<(), StoreError> {
        self.ensure_log().await?;
        let statements = [SqlQuery { sql, params }];
        self.host
            .stream(access, settle, operation, &statements, sink)
            .await
    }

    async fn ensure_log(&self) -> Result<(), StoreError> {
        if self.checked.load(Ordering::Acquire) {
            return Ok(());
        }
        migrate_format(self.host.as_ref(), LOG_FAMILY, &MIGRATIONS).await?;
        self.checked.store(true, Ordering::Release);
        Ok(())
    }

    async fn log_ints<const N: usize>(
        &self,
        access: SqlAccess,
        settle: Settle,
        operation: &'static str,
        sql: &'static str,
        params: Vec<SqlParam<'_>>,
    ) -> Result<Option<[i64; N]>, StoreError> {
        let rows = self.log_rows()?;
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
        self.log_query(access, settle, operation, sql, params, &mut sink)
            .await?;
        Ok(read)
    }

    pub async fn reclaim(&self, session: &Session) -> Result<Reclaimed, StoreError> {
        match self
            .log_ints::<3>(
                SqlAccess::Write,
                Settle::Durable,
                "mws_log_reclaim",
                RECLAIM,
                vec![SqlParam::Int(signed(session.key()))],
            )
            .await?
        {
            Some([gates, chunks, bases]) => Ok(Reclaimed {
                gates: unsigned(gates),
                chunks: unsigned(chunks),
                bases: unsigned(bases),
            }),
            None => Err(invalid("mws_log_reclaim answered no row")),
        }
    }

    pub(crate) async fn forget_log(&self, session: &Session) -> Result<bool, StoreError> {
        match self
            .log_ints::<4>(
                SqlAccess::Write,
                Settle::Durable,
                "mws_log_forget",
                FORGET,
                vec![
                    SqlParam::Int(signed(session.key())),
                    SqlParam::Text(session.id()),
                ],
            )
            .await?
        {
            Some([owners, ..]) => Ok(owners == 1),
            None => Err(invalid("mws_log_forget answered no row")),
        }
    }

    pub(crate) async fn claim_log(&self, session: &Session) -> Result<Head, StoreError> {
        match self
            .log_ints::<3>(
                SqlAccess::Write,
                Settle::Ordered,
                "mws_log_claim",
                CLAIM,
                vec![
                    SqlParam::Int(signed(session.key())),
                    SqlParam::Text(session.id()),
                    SqlParam::Int(i64::from(LOG_VERSION)),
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

    pub(crate) async fn tip_log(&self, session: &Session) -> Result<Option<Tip>, StoreError> {
        let rows = self.log_rows()?;
        let mut read: Option<Tip> = None;
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            if read.is_some() {
                return Err(invalid("mws_log_tip answered more than one row"));
            }
            let head = rows.head(columns)?;
            let check = match columns.get(3).copied().flatten() {
                None => None,
                Some(_) => {
                    let tail = rows.bytes(columns, 3)?;
                    if tail.len() != CHECK_BYTES {
                        return Err(invalid(format!(
                            "gate {} is shorter than its check",
                            head.last
                        )));
                    }
                    check(&tail)
                }
            };
            if check.is_none() != (head.last == 0) {
                return Err(invalid("a tip's check and last gate disagree"));
            }
            read = Some(Tip { head, check });
            Ok(())
        };
        self.log_query(
            SqlAccess::Read,
            Settle::Durable,
            "mws_log_tip",
            TIP,
            vec![SqlParam::Int(signed(session.key()))],
            &mut sink,
        )
        .await?;
        Ok(read)
    }

    pub(crate) async fn append_log(
        &self,
        session: &Session,
        head: Head,
        gate: &Encoded,
        templates: &[Hash],
        uploads: &[(Hash, &[u8])],
    ) -> Result<Head, GateError> {
        let seq = gate.header.seq;
        if crate::sim::mutated(crate::sim::Mutation::SqlGateSplit) {
            self.tip_log(session).await.map_err(GateError::Backend)?;
        }
        if gate.header.epoch != head.epoch || seq != head.next() {
            return Err(self.fenced_log(session).await);
        }
        let hashes: Vec<&[u8]> = gate.chunks.iter().map(|row| row.hash.as_slice()).collect();
        let bodies: Vec<&[u8]> = gate.chunks.iter().map(|row| row.body.as_slice()).collect();
        let named: Vec<&[u8]> = templates.iter().map(<[u8; HASH_BYTES]>::as_slice).collect();
        let digests: Vec<&[u8]> = uploads
            .iter()
            .map(|(digest, _)| digest.as_slice())
            .collect();
        let texts: Vec<&[u8]> = uploads.iter().map(|(_, body)| *body).collect();
        let deferred = if gate.header.kind == Kind::Compaction {
            0_i64
        } else {
            signed(head.deferred_base)
        };
        let params = vec![
            SqlParam::Int(signed(session.key())),
            SqlParam::Int(signed(head.epoch)),
            SqlParam::Int(signed(seq)),
            SqlParam::Int(deferred),
            SqlParam::Bytes(&gate.bytes),
            SqlParam::BytesArray(&hashes),
            SqlParam::BytesArray(&bodies),
            SqlParam::BytesArray(&named),
            SqlParam::BytesArray(&digests),
            SqlParam::BytesArray(&texts),
        ];
        let rows = self.log_rows().map_err(GateError::Backend)?;
        let mut answer = None;
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            let mut counts = [0; 3];
            for (at, count) in counts.iter_mut().enumerate() {
                *count = unsigned(rows.int(columns, at)?);
            }
            answer = Some(counts);
            Ok(())
        };
        match self
            .log_query(
                SqlAccess::Write,
                Settle::Durable,
                "mws_log_gate",
                match self.retention {
                    Retention::History => GATE,
                    Retention::Live => GATE_LIVE,
                },
                params,
                &mut sink,
            )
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
        let [gates, bases, chunks] = answer
            .ok_or_else(|| GateError::Backend(invalid("the gate statement answered no row")))?;
        let base = u64::from(deferred > 0);
        match gates {
            1 if chunks == gate.chunks.len() as u64 && bases == base => {
                Ok(head.after_log(gate.header.kind, seq))
            }
            1 => Err(GateError::Backend(invalid(format!(
                "gate {seq} landed {chunks} of {} chunk rows and {bases} of {base} base rows",
                gate.chunks.len()
            )))),
            0 if crate::sim::mutated(crate::sim::Mutation::SqlFenceUnchecked) => {
                Ok(head.after_log(gate.header.kind, seq))
            }
            0 => {
                let tip = self
                    .tip_log(session)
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

    async fn fenced_log(&self, session: &Session) -> GateError {
        match self.tip_log(session).await {
            Ok(Some(tip)) => GateError::Fenced { head: tip.head },
            Ok(None) => GateError::Backend(StoreError::NotCommitted(
                "the session was never claimed".to_owned(),
            )),
            Err(error) => GateError::Backend(error),
        }
    }

    pub(crate) async fn live_log(
        &self,
        session: &Session,
        sink: &mut dyn LiveSink,
    ) -> Result<Head, StoreError> {
        let mut live = LiveRows::new(self.log_rows()?, sink);
        let mut gates = |_: usize, columns: &[Option<&[u8]>]| live.row(columns);
        self.log_query(
            SqlAccess::Read,
            Settle::Durable,
            "mws_log_live",
            LIVE,
            vec![SqlParam::Int(signed(session.key()))],
            &mut gates,
        )
        .await?;
        live.finish()
    }

    pub(crate) async fn open_log(
        &self,
        session: &Session,
        sink: &mut dyn LiveSink,
    ) -> Result<Opened, StoreError> {
        if self.checked.load(Ordering::Acquire) {
            return self.open_log_once(session, sink).await;
        }
        match self.open_log_once(session, sink).await {
            Ok(opened) => {
                self.checked.store(true, Ordering::Release);
                Ok(opened)
            }
            Err(_) => {
                self.ensure_log().await?;
                self.open_log_once(session, sink).await
            }
        }
    }

    async fn open_log_once(
        &self,
        session: &Session,
        sink: &mut dyn LiveSink,
    ) -> Result<Opened, StoreError> {
        let rows = self.log_rows()?;
        let mut claimed: Option<Head> = None;
        let mut live = LiveRows::new(rows, sink);
        let mut answer = |statement: usize, columns: &[Option<&[u8]>]| {
            if statement == 0 {
                if claimed.is_some() {
                    return Err(invalid("mws_log_claim answered more than one row"));
                }
                claimed = Some(rows.head(columns)?);
                return Ok(());
            }
            if claimed.is_none() {
                return Ok(());
            }
            live.row(columns)
        };
        let key = SqlParam::Int(signed(session.key()));
        let statements = [
            SqlQuery {
                sql: CLAIM,
                params: vec![
                    key,
                    SqlParam::Text(session.id()),
                    SqlParam::Int(i64::from(LOG_VERSION)),
                ],
            },
            SqlQuery {
                sql: LIVE,
                params: vec![key],
            },
        ];
        let streamed = self
            .host
            .stream(
                SqlAccess::Write,
                Settle::Ordered,
                "mws_log_open",
                &statements,
                &mut answer,
            )
            .await;
        let Some(claimed) = claimed else {
            streamed?;
            return Err(StoreError::NotCommitted(format!(
                "session {} shares its key with another session",
                session.id()
            )));
        };
        let stored = streamed.and_then(|()| live.finish());
        Ok(Opened { claimed, stored })
    }

    pub(crate) async fn chunks_log(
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
        let rows = self.log_rows()?;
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
        self.log_query(
            SqlAccess::Read,
            Settle::Durable,
            "mws_log_chunks",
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

    pub(crate) async fn template_log(&self, digest: &Hash) -> Result<Option<Vec<u8>>, StoreError> {
        let rows = self.log_rows()?;
        let mut body = None;
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            if body.is_some() {
                return Err(invalid("mws_log_template answered more than one row"));
            }
            body = Some(rows.bytes(columns, 0).map(Cow::into_owned)?);
            Ok(())
        };
        self.log_query(
            SqlAccess::Read,
            Settle::Durable,
            "mws_log_template",
            TEMPLATE,
            vec![SqlParam::Bytes(digest)],
            &mut sink,
        )
        .await?;
        Ok(body)
    }

    pub(crate) async fn put_template_log(
        &self,
        digest: &Hash,
        body: &[u8],
    ) -> Result<(), StoreError> {
        let mut sink = |_: usize, _: &[Option<&[u8]>]| Ok(());
        self.log_query(
            SqlAccess::Write,
            Settle::Durable,
            "mws_log_put_template",
            PUT_TEMPLATE,
            vec![SqlParam::Bytes(digest), SqlParam::Bytes(body)],
            &mut sink,
        )
        .await
    }
}

struct LiveRows<'s> {
    rows: Rows,
    sink: &'s mut dyn LiveSink,
    read: Option<(Head, u64)>,
}

impl<'s> LiveRows<'s> {
    fn new(rows: Rows, sink: &'s mut dyn LiveSink) -> Self {
        Self {
            rows,
            sink,
            read: None,
        }
    }

    fn row(&mut self, columns: &[Option<&[u8]>]) -> Result<(), StoreError> {
        let part = match columns.get(6).copied().flatten() {
            Some(_) => self.rows.int(columns, 6)?,
            None if columns.first().copied().flatten().is_some() => PART_HEAD,
            None => PART_GATE,
        };
        if part == PART_HEAD {
            if self.read.is_some() {
                return Err(invalid("the live read answered two heads"));
            }
            let head = self.rows.head(columns)?;
            self.sink.head(head)?;
            self.read = Some((head, head.first()));
            return Ok(());
        }
        if self.read.is_none() {
            return Err(invalid("the live read answered a row before its head"));
        }
        match part {
            PART_GATE => {}
            PART_TEMPLATE => {
                let digest = self.hash(columns)?;
                return self.sink.template(digest, &self.rows.bytes(columns, 4)?);
            }
            PART_CHUNK => {
                let key = ChunkKey {
                    seq: unsigned(self.rows.int(columns, 3)?),
                    ord: u32::try_from(self.rows.int(columns, 7)?)
                        .map_err(|_| invalid("a chunk ordinal is past u32"))?,
                    hash: self.hash(columns)?,
                };
                return self.sink.chunk(key, &self.rows.bytes(columns, 4)?);
            }
            other => return Err(invalid(format!("the live read answered part {other}"))),
        }
        let seq = unsigned(self.rows.int(columns, 3)?);
        let Some((_, expected)) = self.read.as_mut() else {
            return Err(invalid("the live read answered a gate before its head"));
        };
        if seq != *expected {
            return Err(invalid(format!(
                "the live gates skip from {expected} to {seq}"
            )));
        }
        self.sink.gate(seq, &self.rows.bytes(columns, 4)?)?;
        *expected += 1;
        Ok(())
    }

    fn hash(&self, columns: &[Option<&[u8]>]) -> Result<Hash, StoreError> {
        self.rows
            .bytes(columns, 5)?
            .as_ref()
            .try_into()
            .map_err(|_| invalid(format!("a live hash is not {HASH_BYTES} bytes")))
    }

    fn finish(self) -> Result<Head, StoreError> {
        let Some((head, expected)) = self.read else {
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
}
