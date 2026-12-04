use nanocode_durability_core::{Sql, SqlAccess, SqlDialect, SqlStatement, StoreFuture};
use nanocode_log_query::{
    DefaultClassifier, LogIndexWriter, LogQueryError, MemoryLogIndex, ProjectedBatch,
    ScopeClassifier, fold_stored_rows,
};
use nanocode_partitions::Partition;
use nanocode_platform::{MaybeSend, MaybeSync};
use nanocode_sync::{Atom, Signal};
use nanocode_turnlog::{
    LogHost,
    parted::{Entry, PartStore, PartedLog},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

const DEFAULT_BATCH_SIZE: usize = 512;
const DEFAULT_READER: &str = "nanocode/log_query";
const READ_CURSOR_SQLITE: &str = "SELECT CAST(pos AS TEXT) FROM nanocode_log_cursor WHERE part = CAST(?1 AS INTEGER) AND reader = ?2";
const READ_CURSOR_PG: &str = "SELECT CAST(pos AS TEXT) FROM nanocode_log_cursor WHERE part = CAST($1::text AS INTEGER) AND reader = $2::text";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProjectedStats {
    pub entries: u64,
    pub scopes: u64,
    pub events: u64,
    pub last_pos: u64,
}

pub trait LogSink: MaybeSend + MaybeSync {
    fn cursor<'a>(
        &'a self,
        part: Partition,
        reader: &'a str,
    ) -> StoreFuture<'a, Result<u64, LogQueryError>>;

    fn flush<'a>(&'a self, batch: &'a ProjectedBatch)
    -> StoreFuture<'a, Result<(), LogQueryError>>;

    fn advance<'a>(
        &'a self,
        part: Partition,
        reader: &'a str,
        pos: u64,
    ) -> StoreFuture<'a, Result<(), LogQueryError>>;

    /// Atomically apply `batch` and advance the sink cursor to `pos`, skipping the batch if
    /// the cursor is already at or past `pos`.
    fn commit<'a>(
        &'a self,
        part: Partition,
        reader: &'a str,
        pos: u64,
        batch: &'a ProjectedBatch,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async move {
            self.flush(batch).await?;
            self.advance(part, reader, pos).await
        })
    }
}

pub trait LogCatchUp: Send + Sync {
    fn catch_up<'a>(
        &'a self,
        scope: Option<&'a str>,
    ) -> StoreFuture<'a, Result<(), LogQueryError>>;
}

pub struct SqlLogSink {
    sql: Arc<dyn Sql>,
}

impl SqlLogSink {
    #[must_use]
    pub const fn new(sql: Arc<dyn Sql>) -> Self {
        Self { sql }
    }
}

impl LogSink for SqlLogSink {
    fn cursor<'a>(
        &'a self,
        part: Partition,
        reader: &'a str,
    ) -> StoreFuture<'a, Result<u64, LogQueryError>> {
        Box::pin(async move {
            let part_text = part.0.to_string();
            let query = match self.sql.dialect() {
                SqlDialect::Sqlite => READ_CURSOR_SQLITE,
                SqlDialect::Postgres => READ_CURSOR_PG,
            };
            let statement = SqlStatement {
                sql: query,
                params: vec![part_text.as_str(), reader],
            };
            let rows = self
                .sql
                .run(SqlAccess::Read, "log_query.cursor", &[statement])
                .await?;
            let pos = rows
                .first()
                .and_then(|set| set.first())
                .and_then(|row| row.first())
                .and_then(Option::as_deref)
                .and_then(|text| text.parse::<u64>().ok())
                .unwrap_or(0);
            Ok(pos)
        })
    }

    fn flush<'a>(
        &'a self,
        batch: &'a ProjectedBatch,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async move { LogIndexWriter::flush_batch(self.sql.as_ref(), batch).await })
    }

    fn advance<'a>(
        &'a self,
        _part: Partition,
        _reader: &'a str,
        _pos: u64,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async { Ok(()) })
    }

    fn commit<'a>(
        &'a self,
        part: Partition,
        reader: &'a str,
        pos: u64,
        batch: &'a ProjectedBatch,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async move {
            LogIndexWriter::flush_batch_at(self.sql.as_ref(), batch, part.0, reader, pos).await
        })
    }
}

#[derive(Clone)]
pub struct MemoryLogSink {
    index: MemoryLogIndex,
    cursors: Arc<Atom<BTreeMap<u32, u64>>>,
}

impl MemoryLogSink {
    #[must_use]
    pub fn new(index: MemoryLogIndex) -> Self {
        Self {
            index,
            cursors: Arc::new(Atom::default()),
        }
    }

    #[must_use]
    pub const fn index(&self) -> &MemoryLogIndex {
        &self.index
    }
}

impl LogSink for MemoryLogSink {
    fn cursor<'a>(
        &'a self,
        part: Partition,
        _reader: &'a str,
    ) -> StoreFuture<'a, Result<u64, LogQueryError>> {
        Box::pin(async move {
            Ok(self
                .cursors
                .read(|map| map.get(&part.0).copied().unwrap_or(0)))
        })
    }

    fn flush<'a>(
        &'a self,
        batch: &'a ProjectedBatch,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async move {
            self.index.apply(batch);
            Ok(())
        })
    }

    fn advance<'a>(
        &'a self,
        part: Partition,
        _reader: &'a str,
        pos: u64,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async move {
            self.cursors.update(|map| {
                let entry = map.entry(part.0).or_insert(0);
                if pos > *entry {
                    *entry = pos;
                }
            });
            Ok(())
        })
    }

    fn commit<'a>(
        &'a self,
        part: Partition,
        _reader: &'a str,
        pos: u64,
        batch: &'a ProjectedBatch,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async move {
            let mut should_apply = true;
            let mutate = crate::gate_sim::mutated(crate::gate_sim::GateMutation::ReplayNonIdempotent);
            self.cursors.update(|map| {
                let entry = map.entry(part.0).or_insert(0);
                if pos <= *entry && !mutate {
                    should_apply = false;
                } else if pos > *entry {
                    *entry = pos;
                }
            });
            if should_apply {
                self.index.apply(batch);
            }
            Ok(())
        })
    }
}

pub struct LogProjector<S, K = SqlLogSink, C = DefaultClassifier> {
    log: Arc<PartedLog<S>>,
    sink: Arc<K>,
    classifier: Arc<C>,
    reader: String,
    batch_size: usize,
    persist_cursor_in_log: bool,
}

impl<S: PartStore + 'static> LogProjector<S, SqlLogSink, DefaultClassifier> {
    #[must_use]
    pub fn sql(log: Arc<PartedLog<S>>, sql: Arc<dyn Sql>) -> Self {
        Self {
            log,
            sink: Arc::new(SqlLogSink::new(sql)),
            classifier: Arc::new(DefaultClassifier),
            reader: DEFAULT_READER.to_owned(),
            batch_size: DEFAULT_BATCH_SIZE,
            persist_cursor_in_log: true,
        }
    }
}

impl<S: PartStore + 'static> LogProjector<S, MemoryLogSink, DefaultClassifier> {
    #[must_use]
    pub fn memory(log: Arc<PartedLog<S>>, index: MemoryLogIndex) -> Self {
        Self {
            log,
            sink: Arc::new(MemoryLogSink::new(index)),
            classifier: Arc::new(DefaultClassifier),
            reader: DEFAULT_READER.to_owned(),
            batch_size: DEFAULT_BATCH_SIZE,
            persist_cursor_in_log: false,
        }
    }
}

impl<S, K, C> LogProjector<S, K, C>
where
    S: PartStore + 'static,
    K: LogSink + 'static,
    C: ScopeClassifier + 'static,
{
    #[must_use]
    pub fn with_classifier<C2: ScopeClassifier + 'static>(
        self,
        classifier: Arc<C2>,
    ) -> LogProjector<S, K, C2> {
        LogProjector {
            log: self.log,
            sink: self.sink,
            classifier,
            reader: self.reader,
            batch_size: self.batch_size,
            persist_cursor_in_log: self.persist_cursor_in_log,
        }
    }

    #[must_use]
    pub fn with_reader(mut self, reader: impl Into<String>) -> Self {
        self.reader = reader.into();
        self
    }

    #[must_use]
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub async fn project_partition_once(
        &self,
        part: Partition,
    ) -> Result<ProjectedStats, LogQueryError> {
        let after = self.sink.cursor(part, &self.reader).await?;
        let entries = self.log.follow(part, after, self.batch_size).await?;
        if entries.is_empty() {
            return Ok(ProjectedStats {
                last_pos: after,
                ..ProjectedStats::default()
            });
        }
        let last_pos = entries.iter().map(|entry| entry.pos).max().unwrap_or(after);
        let grouped = group_entries(&entries);
        let mut batch = ProjectedBatch::default();
        for (scope, rows) in &grouped {
            if fold_stored_rows(scope, rows, self.classifier.as_ref(), &mut batch).is_err() {
                let min_seq = rows.iter().map(|(seq, _)| *seq).min().unwrap_or(0);
                let full = self.log.as_ref().load(scope).await?;
                let decoded = nanocode_turnlog::legacy_read::rows(&full)?;
                for row in &decoded {
                    if row.seq >= min_seq {
                        let records = row.records()?;
                        nanocode_log_query::fold_records(
                            scope,
                            row.seq,
                            &records,
                            self.classifier.as_ref(),
                            &mut batch,
                        );
                    }
                }
            }
        }
        let events = u64::try_from(batch.events.len()).unwrap_or(u64::MAX);
        let scopes = u64::try_from(grouped.len()).unwrap_or(u64::MAX);
        self.sink
            .commit(part, &self.reader, last_pos, &batch)
            .await?;
        if self.persist_cursor_in_log {
            self.log.cursor(part, &self.reader, last_pos).await?;
        }
        Ok(ProjectedStats {
            entries: u64::try_from(entries.len()).unwrap_or(u64::MAX),
            scopes,
            events,
            last_pos,
        })
    }

    pub async fn project_all_once(&self) -> Result<ProjectedStats, LogQueryError> {
        let count = self.log.count().get();
        let mut total = ProjectedStats::default();
        for index in 0..count {
            let stats = self.project_partition_once(Partition(index)).await?;
            total.entries = total.entries.saturating_add(stats.entries);
            total.scopes = total.scopes.saturating_add(stats.scopes);
            total.events = total.events.saturating_add(stats.events);
            total.last_pos = total.last_pos.max(stats.last_pos);
        }
        Ok(total)
    }

    pub async fn drain_partition(&self, part: Partition) -> Result<ProjectedStats, LogQueryError> {
        let mut total = ProjectedStats::default();
        loop {
            let stats = self.project_partition_once(part).await?;
            if stats.entries == 0 {
                return Ok(total);
            }
            total.entries = total.entries.saturating_add(stats.entries);
            total.scopes = total.scopes.saturating_add(stats.scopes);
            total.events = total.events.saturating_add(stats.events);
            total.last_pos = total.last_pos.max(stats.last_pos);
        }
    }

    pub async fn catch_up_scope(&self, scope: &str) -> Result<ProjectedStats, LogQueryError> {
        self.drain_partition(self.log.partition(scope)).await
    }

    pub async fn drain_all(&self) -> Result<ProjectedStats, LogQueryError> {
        let mut total = ProjectedStats::default();
        loop {
            let stats = self.project_all_once().await?;
            if stats.entries == 0 {
                return Ok(total);
            }
            total.entries = total.entries.saturating_add(stats.entries);
            total.scopes = total.scopes.saturating_add(stats.scopes);
            total.events = total.events.saturating_add(stats.events);
            total.last_pos = total.last_pos.max(stats.last_pos);
        }
    }

    pub async fn run_until(
        &self,
        poll_interval: Duration,
        stop: Signal,
    ) -> Result<(), LogQueryError> {
        while !stop.is_fired() {
            let stats = self.project_all_once().await?;
            if stats.entries == 0 {
                nanocode_platform::sleep(poll_interval).await;
            }
        }
        Ok(())
    }
}

impl<S, K, C> LogCatchUp for LogProjector<S, K, C>
where
    S: PartStore + Send + Sync + 'static,
    K: LogSink + Send + Sync + 'static,
    C: ScopeClassifier + Send + Sync + 'static,
{
    fn catch_up<'a>(
        &'a self,
        scope: Option<&'a str>,
    ) -> StoreFuture<'a, Result<(), LogQueryError>> {
        Box::pin(async move {
            match scope {
                Some(scope) => self.catch_up_scope(scope).await.map(|_| ()),
                None => self.drain_all().await.map(|_| ()),
            }
        })
    }
}

fn group_entries(entries: &[Entry]) -> BTreeMap<String, Vec<(u64, String)>> {
    let mut grouped: BTreeMap<String, Vec<(u64, String)>> = BTreeMap::new();
    for entry in entries {
        grouped
            .entry(entry.scope.to_string())
            .or_default()
            .push((entry.seq, entry.body.clone()));
    }
    for rows in grouped.values_mut() {
        rows.sort_by_key(|(seq, _)| *seq);
    }
    grouped
}
