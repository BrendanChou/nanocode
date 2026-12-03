use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::thread::{self, JoinHandle};

use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_gatelog::{
    Answer, ChunkKey, ChunkSink, Chunks, Encoded, FileMeter, Folder, GateError, GateFiles,
    GateStore, Hash, Head, LiveSink, Loaded, Medium, Opened, Session, Tip,
};
use nanocode_sync::{mpsc, oneshot};

pub struct LocalFolder {
    dir: PathBuf,
    locks: BTreeMap<String, File>,
}

impl LocalFolder {
    pub fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            locks: BTreeMap::new(),
        })
    }
}

pub struct LocalFile(File);

impl Folder for LocalFolder {
    type File = LocalFile;

    fn lock(&mut self, name: &str) -> io::Result<()> {
        let path = self.dir.join(name);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!(
                        "{} is held by another process: a session has one writer",
                        path.display()
                    ),
                ));
            }
            Err(TryLockError::Error(error)) => return Err(error),
        }
        self.locks.insert(name.to_owned(), file);
        Ok(())
    }

    fn unlock(&mut self, name: &str) {
        self.locks.remove(name);
    }

    fn open(&mut self, name: &str) -> io::Result<Option<LocalFile>> {
        match OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join(name))
        {
            Ok(file) => Ok(Some(LocalFile(file))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn create(&mut self, name: &str) -> io::Result<LocalFile> {
        OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(self.dir.join(name))
            .map(LocalFile)
    }

    fn replace(&mut self, from: &str, to: &str) -> io::Result<()> {
        std::fs::rename(self.dir.join(from), self.dir.join(to))?;
        self.sync()
    }

    fn names(&mut self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        names.sort();
        Ok(names)
    }

    #[cfg(unix)]
    fn sync(&mut self) -> io::Result<()> {
        File::open(&self.dir)?.sync_all()
    }

    #[cfg(not(unix))]
    fn sync(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Medium for LocalFile {
    fn size(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }

    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        let mut read = 0;
        while let Some(rest) = buffer.get_mut(read..)
            && !rest.is_empty()
        {
            match read_file(&self.0, rest, offset + read as u64) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(count) => read += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let mut written = 0;
        while let Some(rest) = bytes.get(written..)
            && !rest.is_empty()
        {
            match write_file(&self.0, rest, offset + written as u64) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(count) => written += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.0.sync_data()
    }
}

#[cfg(unix)]
fn read_file(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buffer, offset)
}

#[cfg(unix)]
fn write_file(file: &File, bytes: &[u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::write_at(file, bytes, offset)
}

#[cfg(windows)]
fn read_file(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buffer, offset)
}

#[cfg(windows)]
fn write_file(file: &File, bytes: &[u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_write(file, bytes, offset)
}

#[cfg(not(any(unix, windows)))]
fn read_file(_file: &File, _buffer: &mut [u8], _offset: u64) -> io::Result<usize> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(not(any(unix, windows)))]
fn write_file(_file: &File, _bytes: &[u8], _offset: u64) -> io::Result<usize> {
    Err(io::ErrorKind::Unsupported.into())
}

type Reply<T> = oneshot::Sender<T>;

type Opening = Result<(Head, Result<Loaded, StoreError>), StoreError>;

enum Job {
    Claim(Session, Reply<Result<Head, StoreError>>),
    Tip(Session, Reply<Result<Option<Tip>, StoreError>>),
    Open(Session, Reply<Opening>),
    Live(Session, Reply<Result<Loaded, StoreError>>),
    Chunks(Session, Vec<ChunkKey>, Reply<Result<Chunks, StoreError>>),
    Template(Hash, Reply<Option<Vec<u8>>>),
    PutTemplate(Hash, Vec<u8>, Reply<()>),
    Append(Box<Append>),
    Meter(Reply<FileMeter>),
    Close(Session, Reply<()>),
    PutRecord(Session, Vec<u8>, Reply<Result<(), StoreError>>),
    Records(Reply<Result<Vec<(String, Vec<u8>)>, StoreError>>),
    PutCells(Session, Vec<u8>, Reply<Result<(), StoreError>>),
    Cells(Session, Reply<Result<Option<Vec<u8>>, StoreError>>),
}

struct Append {
    session: Session,
    head: Head,
    gate: Encoded,
    templates: Vec<Hash>,
    uploads: Vec<(Hash, Vec<u8>)>,
    reply: Reply<Result<Head, GateError>>,
}

type Waiting = Vec<(u64, u64, Reply<Result<Head, GateError>>)>;

pub struct LocalGates {
    jobs: mpsc::UnboundedSender<Job>,
    worker: Option<JoinHandle<()>>,
}

fn stopped() -> StoreError {
    StoreError::Backend("the gate file worker stopped".to_owned())
}

impl LocalGates {
    pub fn open(dir: &Path) -> Result<Self, StoreError> {
        let folder = LocalFolder::open(dir).map_err(|error| {
            StoreError::Backend(format!("gate folder {}: {error}", dir.display()))
        })?;
        let (jobs, mut receiver) = mpsc::unbounded_channel::<Job>();
        let worker = thread::Builder::new()
            .name("nanocode-gate-files".into())
            .spawn(move || {
                let mut files = GateFiles::new(folder);
                while let Some(job) = receiver.blocking_recv() {
                    let mut waiting = Waiting::new();
                    serve(&mut files, job, &mut waiting);
                    while let Ok(job) = receiver.try_recv() {
                        serve(&mut files, job, &mut waiting);
                    }
                    flush(&mut files, &mut waiting);
                }
                files.close_all();
            })
            .map_err(|error| StoreError::Backend(format!("gate file worker: {error}")))?;
        Ok(Self {
            jobs,
            worker: Some(worker),
        })
    }

    async fn ask<T>(&self, job: impl FnOnce(Reply<T>) -> Job) -> Result<T, StoreError> {
        let (reply, answer) = oneshot::channel();
        self.jobs.send(job(reply)).map_err(|_| stopped())?;
        answer.await.map_err(|_| stopped())
    }

    pub async fn meter(&self) -> Result<FileMeter, StoreError> {
        self.ask(Job::Meter).await
    }

    pub async fn close(&self, session: &Session) -> Result<(), StoreError> {
        let session = session.clone();
        self.ask(|reply| Job::Close(session, reply)).await
    }
}

impl Drop for LocalGates {
    fn drop(&mut self) {
        let (closed, _) = mpsc::unbounded_channel();
        drop(std::mem::replace(&mut self.jobs, closed));
        if let Some(worker) = self.worker.take() {
            drop(worker.join());
        }
    }
}

fn flush(files: &mut GateFiles<LocalFolder>, waiting: &mut Waiting) {
    if waiting.is_empty() {
        return;
    }
    let mut answers: Vec<Answer> = files.flush();
    for (key, seq, reply) in waiting.drain(..) {
        let at = answers
            .iter()
            .position(|(staged, staged_seq, _)| *staged == key && *staged_seq == seq);
        let answer = match at {
            Some(at) => answers.swap_remove(at).2,
            None => Err(GateError::Uncertain),
        };
        drop(reply.send(answer));
    }
}

fn serve(files: &mut GateFiles<LocalFolder>, job: Job, waiting: &mut Waiting) {
    let Job::Append(append) = job else {
        flush(files, waiting);
        answer(files, job);
        return;
    };
    let Append {
        session,
        head,
        gate,
        templates,
        uploads,
        reply,
    } = *append;
    if files.is_staged(&session) {
        flush(files, waiting);
    }
    let uploads: Vec<(Hash, &[u8])> = uploads
        .iter()
        .map(|(digest, body)| (*digest, body.as_slice()))
        .collect();
    match files.stage(&session, head, &gate, &templates, &uploads) {
        Ok(()) => waiting.push((session.key(), gate.header.seq, reply)),
        Err(error) => drop(reply.send(Err(error))),
    }
}

fn answer(files: &mut GateFiles<LocalFolder>, job: Job) {
    match job {
        Job::Claim(session, reply) => drop(reply.send(files.claim(&session))),
        Job::Tip(session, reply) => drop(reply.send(files.tip(&session))),
        Job::Open(session, reply) => drop(reply.send(files.open(&session))),
        Job::Live(session, reply) => drop(reply.send(files.live(&session))),
        Job::Chunks(session, keys, reply) => drop(reply.send(files.chunks(&session, &keys))),
        Job::Template(digest, reply) => drop(reply.send(files.template(&digest))),
        Job::PutTemplate(digest, body, reply) => {
            files.put_template(&digest, &body);
            reply.send(()).unwrap_or_default();
        }
        Job::Meter(reply) => drop(reply.send(files.meter())),
        Job::Close(session, reply) => {
            files.close(&session);
            reply.send(()).unwrap_or_default();
        }
        Job::PutRecord(session, body, reply) => drop(reply.send(files.put_record(&session, &body))),
        Job::Records(reply) => drop(reply.send(files.records())),
        Job::PutCells(session, body, reply) => drop(reply.send(files.put_cells(&session, &body))),
        Job::Cells(session, reply) => drop(reply.send(files.cells(&session))),
        Job::Append(append) => drop(append.reply.send(Err(GateError::Uncertain))),
    }
}

impl GateStore for LocalGates {
    fn keeps_records(&self) -> bool {
        true
    }

    fn put_record<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let session = session.clone();
        let body = body.to_vec();
        Box::pin(async move {
            self.ask(|reply| Job::PutRecord(session, body, reply))
                .await?
        })
    }

    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        Box::pin(async move { self.ask(Job::Records).await? })
    }

    fn keeps_cells(&self) -> bool {
        true
    }

    fn put_cells<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let session = session.clone();
        let body = body.to_vec();
        Box::pin(async move {
            self.ask(|reply| Job::PutCells(session, body, reply))
                .await?
        })
    }

    fn cells<'a>(
        &'a self,
        session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        let session = session.clone();
        Box::pin(async move { self.ask(|reply| Job::Cells(session, reply)).await? })
    }

    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        let session = session.clone();
        Box::pin(async move { self.ask(|reply| Job::Claim(session, reply)).await? })
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        let session = session.clone();
        Box::pin(async move { self.ask(|reply| Job::Tip(session, reply)).await? })
    }

    fn open<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Opened, StoreError>> {
        let owned = session.clone();
        Box::pin(async move {
            let (claimed, loaded) = self.ask(|reply| Job::Open(owned, reply)).await??;
            let stored = loaded.and_then(|loaded| loaded.feed(sink));
            Ok(Opened { claimed, stored })
        })
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        self.append_templated(session, head, gate, &[], &[])
    }

    fn append_templated<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
        templates: &'a [Hash],
        uploads: &'a [(Hash, &'a [u8])],
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        let (reply, answer) = oneshot::channel();
        let job = Job::Append(Box::new(Append {
            session: session.clone(),
            head,
            gate: gate.clone(),
            templates: templates.to_vec(),
            uploads: uploads
                .iter()
                .map(|(digest, body)| (*digest, body.to_vec()))
                .collect(),
            reply,
        }));
        let sent = self.jobs.send(job).is_ok();
        Box::pin(async move {
            if !sent {
                return Err(GateError::Backend(StoreError::NotCommitted(
                    "the gate file worker stopped before the gate was sent".to_owned(),
                )));
            }
            answer.await.map_err(|_| GateError::Uncertain)?
        })
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        let owned = session.clone();
        Box::pin(async move {
            let loaded = self.ask(|reply| Job::Live(owned, reply)).await??;
            loaded.feed(sink)
        })
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let owned = session.clone();
        let keys = keys.to_vec();
        Box::pin(async move {
            let chunks = self.ask(|reply| Job::Chunks(owned, keys, reply)).await??;
            chunks.feed(sink)
        })
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        let digest = *digest;
        Box::pin(async move { self.ask(|reply| Job::Template(digest, reply)).await })
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let digest = *digest;
        let body = body.to_vec();
        Box::pin(async move {
            self.ask(|reply| Job::PutTemplate(digest, body, reply))
                .await
        })
    }
}
