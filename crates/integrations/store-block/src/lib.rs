#![cfg(unix)]

use std::{
    fs::{File, OpenOptions},
    hash::{BuildHasher, RandomState},
    io,
    os::unix::fs::{FileExt, MetadataExt},
    path::Path,
};

use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_gatelog::{
    ChunkKey, ChunkSink, Encoded, GateError, GateStore, Hash, Head, Kind, LiveSink, Opened,
    Session, Tip, pack_chunks,
};
use nanocode_sync::{Slot, StreamExt, block_on, oneshot, unbounded};

mod log;
pub mod sim;

use log::{Append, Log, Tag};
pub use log::{Disk, MAGIC, VERSION};

pub const FAMILY: &str = "gatelog_block";

const RELEASES: [(u8, Option<&str>); 1] = [(VERSION, None)];

#[must_use]
pub fn releases() -> Vec<(u8, Option<&'static str>)> {
    RELEASES.to_vec()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Synchronous {
    Full,
    Normal,
}

pub struct FileDisk {
    file: File,
}

impl FileDisk {
    #[must_use]
    pub const fn new(file: File) -> Self {
        Self { file }
    }
}

impl Disk for FileDisk {
    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn read_at(&self, at: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.file.read_exact_at(buffer, at)
    }

    fn write_at(&mut self, at: u64, bytes: &[u8], sync: bool) -> io::Result<()> {
        self.file.write_all_at(bytes, at)?;
        if sync {
            self.file.sync_data()?;
        }
        Ok(())
    }
}

type Job = Box<dyn FnOnce(&mut Log) + Send>;

enum Request {
    Run(Job),
    Close(oneshot::Sender<()>),
}

enum Serving {
    Worker(unbounded::Sender<Request>),
    Inline(Slot<Log>),
}

pub struct BlockGates {
    serving: Serving,
    snapshots: bool,
}

fn stopped() -> StoreError {
    StoreError::Backend("the gate file's worker stopped".to_owned())
}

fn nonce() -> u64 {
    RandomState::new().hash_one((
        std::process::id(),
        std::time::SystemTime::now(),
        std::thread::current().id(),
    ))
}

fn serve(mut log: Log, mut requests: unbounded::Receiver<Request>) {
    while let Some(request) = block_on(requests.next()) {
        match request {
            Request::Run(job) => job(&mut log),
            Request::Close(done) => {
                drop(log);
                let _ = done.send(());
                return;
            }
        }
    }
}

impl BlockGates {
    pub fn open(path: &Path, synchronous: Synchronous) -> Result<Self, StoreError> {
        let failed = |error: io::Error| StoreError::Backend(format!("{}: {error}", path.display()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(failed)?;
        file.try_lock().map_err(|error| {
            StoreError::Backend(format!(
                "{} is open in another process: {error}",
                path.display()
            ))
        })?;
        let block = file.metadata().map_err(failed)?.blksize();
        let (log, fresh) = Log::open(
            Box::new(FileDisk::new(file)),
            block,
            synchronous == Synchronous::Full,
            nonce(),
        )?;
        if fresh && synchronous == Synchronous::Full {
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            File::open(parent)
                .and_then(|directory| directory.sync_all())
                .map_err(failed)?;
        }
        Self::serving(log)
    }

    pub fn over(
        disk: impl Disk,
        block: u64,
        synchronous: Synchronous,
    ) -> Result<Self, StoreError> {
        let (log, _) = Log::open(
            Box::new(disk),
            block,
            synchronous == Synchronous::Full,
            nonce(),
        )?;
        Self::serving(log)
    }

    pub fn inline(
        disk: impl Disk,
        block: u64,
        synchronous: Synchronous,
    ) -> Result<Self, StoreError> {
        let (log, _) = Log::open(
            Box::new(disk),
            block,
            synchronous == Synchronous::Full,
            nonce(),
        )?;
        Ok(Self {
            serving: Serving::Inline(Slot::new(Some(log))),
            snapshots: false,
        })
    }

    fn serving(log: Log) -> Result<Self, StoreError> {
        let (jobs, requests) = unbounded::channel();
        std::thread::Builder::new()
            .name("nanocode-blocks".to_owned())
            .spawn(move || serve(log, requests))
            .map_err(|error| StoreError::Backend(error.to_string()))?;
        Ok(Self {
            serving: Serving::Worker(jobs),
            snapshots: false,
        })
    }

    #[must_use]
    pub const fn with_snapshots(mut self) -> Self {
        self.snapshots = true;
        self
    }

    pub async fn close(&self) -> Result<(), StoreError> {
        match &self.serving {
            Serving::Worker(jobs) => {
                let (done, closed) = oneshot::channel();
                jobs.send(Request::Close(done)).map_err(|_| stopped())?;
                closed.await.map_err(|_| stopped())
            }
            Serving::Inline(log) => log.take().map(drop).ok_or_else(stopped),
        }
    }

    async fn call<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Log) -> T + Send + 'static,
    ) -> Result<T, StoreError> {
        let jobs = match &self.serving {
            Serving::Worker(jobs) => jobs,
            Serving::Inline(held) => {
                let mut log = held.take().ok_or_else(stopped)?;
                let answer = work(&mut log);
                held.put(log);
                return Ok(answer);
            }
        };
        let (reply, answer) = oneshot::channel();
        jobs.send(Request::Run(Box::new(move |log| {
            let _ = reply.send(work(log));
        })))
        .map_err(|_| stopped())?;
        answer.await.map_err(|_| stopped())
    }

    async fn feed(
        &self,
        session: &Session,
        after: u64,
        tip_only: bool,
        sink: &mut dyn LiveSink,
    ) -> Result<Head, StoreError> {
        let key = session.key();
        let id = session.id().to_owned();
        let (head, gates) = self
            .call(move |log| log.live(key, &id, after, tip_only))
            .await??;
        sink.head(head)?;
        for (seq, gate) in &gates {
            sink.gate(*seq, gate)?;
        }
        Ok(if tip_only {
            Head {
                root: head.root,
                ..head
            }
        } else {
            head
        })
    }

    async fn put_keyed(
        &self,
        tag: Tag,
        session: &Session,
        body: &[u8],
        durable: bool,
    ) -> Result<(), StoreError> {
        let id = session.id().to_owned();
        let body = body.to_vec();
        self.call(move |log| log.put_keyed(tag, &id, &body, durable))
            .await?
    }

    async fn keyed(&self, tag: Tag, session: &Session) -> Result<Option<Vec<u8>>, StoreError> {
        let id = session.id().to_owned();
        self.call(move |log| log.keyed(tag, &id)).await?
    }

    async fn append_with(
        &self,
        session: &Session,
        head: Head,
        gate: &Encoded,
        uploads: Vec<(Hash, Vec<u8>)>,
    ) -> Result<Head, GateError> {
        let key = session.key();
        let id = session.id().to_owned();
        let bytes = gate.bytes.clone();
        let chunks = pack_chunks(&gate.chunks);
        let epoch = gate.header.epoch;
        let seq = gate.header.seq;
        let compaction = gate.header.kind == Kind::Compaction;
        match self
            .call(move |log| {
                log.append(&Append {
                    key,
                    id: &id,
                    head,
                    epoch,
                    seq,
                    compaction,
                    gate: &bytes,
                    chunks: &chunks,
                    uploads: &uploads,
                })
            })
            .await
        {
            Ok(answer) => answer,
            Err(_) => Err(GateError::Uncertain),
        }
    }
}

impl GateStore for BlockGates {
    fn keeps_records(&self) -> bool {
        true
    }

    fn put_record<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.put_keyed(Tag::Record, session, body, true))
    }

    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        Box::pin(async move { self.call(|log| log.records()).await? })
    }

    fn keeps_snapshots(&self) -> bool {
        self.snapshots
    }

    fn put_snapshot<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.put_keyed(Tag::Snapshot, session, body, false))
    }

    fn snapshot<'a>(
        &'a self,
        session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(self.keyed(Tag::Snapshot, session))
    }

    fn keeps_cells(&self) -> bool {
        true
    }

    fn put_cells<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.put_keyed(Tag::Cells, session, body, true))
    }

    fn cells<'a>(
        &'a self,
        session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(self.keyed(Tag::Cells, session))
    }

    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(async move {
            let key = session.key();
            let id = session.id().to_owned();
            self.call(move |log| log.claim(key, &id)).await?
        })
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        Box::pin(async move {
            let key = session.key();
            let id = session.id().to_owned();
            self.call(move |log| log.tip(key, &id)).await?
        })
    }

    fn open<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Opened, StoreError>> {
        Box::pin(async move {
            let claimed = self.claim(session).await?;
            let stored = self.feed(session, 0, true, sink).await;
            Ok(Opened { claimed, stored })
        })
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(self.append_with(session, head, gate, Vec::new()))
    }

    fn append_templated<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
        _templates: &'a [Hash],
        uploads: &'a [(Hash, &'a [u8])],
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        let uploads = uploads
            .iter()
            .map(|(digest, body)| (*digest, body.to_vec()))
            .collect();
        Box::pin(self.append_with(session, head, gate, uploads))
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(self.feed(session, 0, false, sink))
    }

    fn live_after<'a>(
        &'a self,
        session: &'a Session,
        after: u64,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(self.feed(session, after, false, sink))
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            if keys.is_empty() {
                return Ok(());
            }
            let key = session.key();
            let id = session.id().to_owned();
            let wanted = keys.to_vec();
            let bodies = self
                .call(move |log| log.chunks(key, &id, &wanted))
                .await??;
            for (chunk, body) in keys.iter().zip(&bodies) {
                sink.chunk(*chunk, body)?;
            }
            Ok(())
        })
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(async move {
            let digest = *digest;
            self.call(move |log| log.template(&digest)).await?
        })
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let digest = *digest;
            let body = body.to_vec();
            self.call(move |log| log.put_template(&digest, &body)).await?
        })
    }
}
