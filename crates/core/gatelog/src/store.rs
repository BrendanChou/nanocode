use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_platform::{MaybeSend, MaybeSync};

use crate::wire::{CHECK_BYTES, Encoded, Hash, Kind, session_key};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Session {
    id: String,
    key: u64,
}

impl Session {
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        let id = id.into();
        let key = session_key(&id);
        Self { id, key }
    }

    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    #[must_use]
    pub const fn key(&self) -> u64 {
        self.key
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Head {
    pub epoch: u64,
    pub last: u64,
    pub root: u64,
    pub deferred_base: u64,
}

impl Head {
    #[must_use]
    pub const fn next(self) -> u64 {
        self.last + 1
    }

    #[must_use]
    pub const fn first(self) -> u64 {
        if self.root == 0 { 1 } else { self.root }
    }

    #[must_use]
    pub fn after(self, kind: Kind, seq: u64) -> Self {
        Self {
            epoch: self.epoch,
            last: seq,
            root: if kind == Kind::Compaction {
                seq
            } else {
                self.root
            },
            deferred_base: 0,
        }
    }

    #[must_use]
    pub fn deferring(self, compacted: u64) -> Self {
        if compacted > self.root
            && compacted <= self.last
            && self.deferred_base == 0
            && !crate::sim::mutated(crate::sim::Mutation::SqlLogDeferredBaseDropped)
        {
            Self {
                deferred_base: compacted,
                ..self
            }
        } else {
            self
        }
    }

    #[must_use]
    pub fn after_log(self, kind: Kind, seq: u64) -> Self {
        if kind == Kind::Compaction {
            Self {
                epoch: self.epoch,
                last: seq,
                root: self.root,
                deferred_base: seq,
            }
        } else {
            Self {
                epoch: self.epoch,
                last: seq,
                root: if self.deferred_base > 0 {
                    self.deferred_base
                } else {
                    self.root
                },
                deferred_base: 0,
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tip {
    pub head: Head,
    pub check: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Opened {
    pub claimed: Head,
    pub stored: Result<Head, StoreError>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GateError {
    Fenced { head: Head },
    Uncertain,
    Backend(StoreError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resolution {
    Committed(Head),
    Retry,
    Fenced(Head),
}

#[must_use]
pub fn check(record: &[u8]) -> Option<u64> {
    let at = record.len().checked_sub(CHECK_BYTES)?;
    let mut bytes = [0; CHECK_BYTES];
    bytes.copy_from_slice(&record[at..]);
    Some(u64::from_le_bytes(bytes))
}

#[must_use]
pub fn resolve(sent: &Encoded, before: Head, tip: Tip) -> Resolution {
    let seq = sent.header.seq;
    if tip.head.epoch != before.epoch {
        return Resolution::Fenced(tip.head);
    }
    if tip.head.last == seq && tip.check.is_some() && tip.check == check(&sent.bytes) {
        let kind = sent.header.kind;
        return Resolution::Committed(if kind == Kind::Compaction && tip.head.root == seq {
            before.after(kind, seq)
        } else {
            before.after_log(kind, seq)
        });
    }
    if tip.head.last == before.last && before.next() == seq {
        return Resolution::Retry;
    }
    Resolution::Fenced(tip.head)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChunkKey {
    pub seq: u64,
    pub ord: u32,
    pub hash: Hash,
}

pub trait LiveSink: MaybeSend {
    fn head(&mut self, head: Head) -> Result<(), StoreError>;

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError>;

    fn template(&mut self, _digest: Hash, _body: &[u8]) -> Result<(), StoreError> {
        Ok(())
    }

    fn chunk(&mut self, _key: ChunkKey, _body: &[u8]) -> Result<(), StoreError> {
        Ok(())
    }
}

pub trait ChunkSink: MaybeSend {
    fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError>;
}

pub const RECORD_PREFIX: &[u8] = b"\0nanocode-session\0";

pub(crate) const RECORD_END: &[u8] = b"\0nanocode-session\x01";

pub const SNAPSHOT_PREFIX: &[u8] = b"\0nanocode-snapshot\0";

pub const CELLS_PREFIX: &[u8] = b"\0nanocode-cells\0";

#[must_use]
pub fn cells_key(session: &Session) -> Vec<u8> {
    [CELLS_PREFIX, session.id().as_bytes()].concat()
}

#[must_use]
pub fn snapshot_key(session: &Session) -> Vec<u8> {
    [SNAPSHOT_PREFIX, session.id().as_bytes()].concat()
}

#[must_use]
pub fn record_key(session: &Session) -> Vec<u8> {
    [RECORD_PREFIX, session.id().as_bytes()].concat()
}

pub(crate) fn record_id(key: &[u8]) -> Result<String, StoreError> {
    key.strip_prefix(RECORD_PREFIX)
        .and_then(|id| std::str::from_utf8(id).ok())
        .map(str::to_owned)
        .ok_or_else(|| StoreError::Backend("a session record key names no session".to_owned()))
}

fn unkept() -> StoreError {
    StoreError::Backend("this gate store keeps no session records".to_owned())
}

pub trait GateStore: MaybeSend + MaybeSync {
    fn keeps_records(&self) -> bool {
        false
    }

    fn put_record<'a>(
        &'a self,
        _session: &'a Session,
        _body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async { Err(unkept()) })
    }

    /// Write a session record, rejecting the write if the session's epoch
    /// has advanced past .  Backends that fence gate writes (Postgres
    /// via mws_log_fence, SQLite/DO via sole-writer) override this to verify
    /// the epoch in the same transaction.  The default falls back to the
    /// unfenced put_record for stores whose sole-writer discipline already
    /// prevents cross-process races.
    fn put_record_fenced<'a>(
        &'a self,
        session: &'a Session,
        _epoch: u64,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.put_record(session, body)
    }

    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        Box::pin(async { Err(unkept()) })
    }

    fn keeps_snapshots(&self) -> bool {
        false
    }

    fn reads_snapshots(&self) -> bool {
        self.keeps_snapshots()
    }

    fn put_snapshot<'a>(
        &'a self,
        _session: &'a Session,
        _body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async { Ok(()) })
    }

    fn snapshot<'a>(
        &'a self,
        _session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn keeps_cells(&self) -> bool {
        false
    }

    fn put_cells<'a>(
        &'a self,
        _session: &'a Session,
        _body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async {
            Err(StoreError::Backend(
                "this gate store keeps no Code Mode cell journals".to_owned(),
            ))
        })
    }

    fn cells<'a>(
        &'a self,
        _session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>>;

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>>;

    fn open<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Opened, StoreError>> {
        Box::pin(async move {
            let claimed = self.claim(session).await?;
            let stored = self.live(session, sink).await;
            Ok(Opened { claimed, stored })
        })
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>>;

    fn append_templated<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
        _templates: &'a [Hash],
        uploads: &'a [(Hash, &'a [u8])],
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(async move {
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
    ) -> StoreFuture<'a, Result<Head, StoreError>>;

    fn live_after<'a>(
        &'a self,
        session: &'a Session,
        after: u64,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(async move {
            if after == 0 {
                return self.live(session, sink).await;
            }
            struct After<'s> {
                after: u64,
                sink: &'s mut dyn LiveSink,
            }
            impl LiveSink for After<'_> {
                fn head(&mut self, head: Head) -> Result<(), StoreError> {
                    self.sink.head(head)
                }

                fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
                    if seq > self.after {
                        self.sink.gate(seq, record)?;
                    }
                    Ok(())
                }

                fn template(&mut self, digest: Hash, body: &[u8]) -> Result<(), StoreError> {
                    self.sink.template(digest, body)
                }

                fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError> {
                    if key.seq > self.after {
                        self.sink.chunk(key, body)?;
                    }
                    Ok(())
                }
            }
            let mut filtered = After { after, sink };
            self.live(session, &mut filtered).await
        })
    }

    fn live_range<'a>(
        &'a self,
        session: &'a Session,
        after: u64,
        until: u64,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(async move {
            let mut range = Until {
                until,
                sink,
                head: None,
                past: false,
            };
            let read = self.live_after(session, after, &mut range).await;
            match (read, range.head) {
                (Err(_), Some(head)) if range.past => Ok(head),
                (read, _) => read,
            }
        })
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>>;

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>>;

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>>;
}

struct Until<'s> {
    until: u64,
    sink: &'s mut dyn LiveSink,
    head: Option<Head>,
    past: bool,
}

const PAST_RANGE: &str = "the live read passed the end of its range";

impl LiveSink for Until<'_> {
    fn head(&mut self, head: Head) -> Result<(), StoreError> {
        self.head = Some(head);
        self.sink.head(head)
    }

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
        if seq > self.until {
            self.past = true;
            return Err(StoreError::Backend(PAST_RANGE.to_owned()));
        }
        self.sink.gate(seq, record)
    }

    fn template(&mut self, digest: Hash, body: &[u8]) -> Result<(), StoreError> {
        self.sink.template(digest, body)
    }

    fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError> {
        if key.seq > self.until {
            return Ok(());
        }
        self.sink.chunk(key, body)
    }
}

pub trait LegacyMigrator: MaybeSend + MaybeSync {
    fn migrate_turn_log<'a>(
        &'a self,
        session_id: &'a str,
    ) -> StoreFuture<'a, Result<(), StoreError>>;
}
