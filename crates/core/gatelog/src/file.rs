use std::collections::BTreeMap;
use std::io;
use std::ops::Range;

use nanocode_digest::xxh64;
use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_platform::MaybeSend;
use nanocode_sync::Mailbox;

use crate::formats::{FILE_MAGIC, FILE_VERSION, SESSIONS_VERSION};
use crate::sim::{self, Mutation};
use crate::store::{
    ChunkKey, ChunkSink, GateError, GateStore, Head, LiveSink, Opened, Session, Tip, check,
};
use crate::wire::{Encoded, HASH_BYTES, Hash, Kind};

pub trait Medium: MaybeSend {
    fn size(&self) -> io::Result<u64>;

    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()>;

    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()>;

    fn truncate(&mut self, len: u64) -> io::Result<()>;

    fn sync(&mut self) -> io::Result<()>;
}

pub trait Folder: MaybeSend {
    type File: Medium;

    fn lock(&mut self, name: &str) -> io::Result<()>;

    fn unlock(&mut self, name: &str);

    fn open(&mut self, name: &str) -> io::Result<Option<Self::File>>;

    fn create(&mut self, name: &str) -> io::Result<Self::File>;

    fn replace(&mut self, from: &str, to: &str) -> io::Result<()>;

    fn names(&mut self) -> io::Result<Vec<String>>;

    fn sync(&mut self) -> io::Result<()>;
}

const TAG_HEADER: u8 = 0;
const TAG_TEMPLATE: u8 = 1;
const TAG_GATE: u8 = 2;
const LEN_BYTES: usize = 4;
const TAG_BYTES: usize = 1;
const SUM_BYTES: usize = 8;
const FRAME_FIXED: usize = LEN_BYTES + TAG_BYTES + SUM_BYTES;
const SEQ_BYTES: usize = 8;
const COUNT_BYTES: usize = 4;
const KIND_BYTES: usize = 1;
const GATE_FIXED: usize = SEQ_BYTES + SEQ_BYTES + KIND_BYTES + COUNT_BYTES + COUNT_BYTES;
const CHUNK_FIXED: usize = HASH_BYTES + COUNT_BYTES;
const PAD_MIN: usize = 64 << 10;
const PAD_MAX: usize = 1 << 20;
pub const DATA: &str = ".gates";
pub const NEXT: &str = ".next";
pub const LOCK: &str = ".lock";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileMeter {
    pub appends: u64,
    pub syncs: u64,
    pub folder_syncs: u64,
    pub written: u64,
    pub read: u64,
    pub rotations: u64,
    pub unrotated: u64,
    pub padded: u64,
    pub torn: u64,
}

#[derive(Clone, Debug)]
struct Placed {
    seq: u64,
    frame: Range<u64>,
}

#[derive(Clone, Copy, Debug)]
struct Stored {
    hash: Hash,
    at: u64,
    len: u32,
}

struct Open<M> {
    id: String,
    file: Option<M>,
    len: u64,
    allocated: u64,
    tip: Tip,
    gates: Vec<Placed>,
    chunks: BTreeMap<(u64, u32), Stored>,
    templates: BTreeMap<Hash, Vec<u8>>,
    appended: bool,
    failed: Option<StoreError>,
    owned: bool,
}

pub struct Loaded {
    pub head: Head,
    pub buffer: Vec<u8>,
    pub templates: Vec<(Hash, Vec<u8>)>,
    pub chunks: Vec<(ChunkKey, Range<usize>)>,
    pub gates: Vec<(u64, Range<usize>)>,
}

impl Loaded {
    pub fn feed(&self, sink: &mut dyn LiveSink) -> Result<Head, StoreError> {
        sink.head(self.head)?;
        for (digest, body) in &self.templates {
            sink.template(*digest, body)?;
        }
        for (key, range) in &self.chunks {
            sink.chunk(*key, slice(&self.buffer, range)?)?;
        }
        for (seq, range) in &self.gates {
            sink.gate(*seq, slice(&self.buffer, range)?)?;
        }
        Ok(self.head)
    }
}

pub struct Chunks {
    pub bodies: Vec<(ChunkKey, Vec<u8>)>,
}

impl Chunks {
    pub fn feed(&self, sink: &mut dyn ChunkSink) -> Result<(), StoreError> {
        for (key, body) in &self.bodies {
            sink.chunk(*key, body)?;
        }
        Ok(())
    }
}

pub type Answer = (u64, u64, Result<Head, GateError>);

struct Staged {
    key: u64,
    seq: u64,
    next: Head,
    check: Option<u64>,
    before: u64,
    allocated: u64,
    written: usize,
    created: bool,
    frames: Vec<u8>,
    gate: Range<u64>,
    chunks: Vec<(u32, Hash, u64, u32)>,
    uploaded: Vec<(Hash, Vec<u8>)>,
    compaction: bool,
}

type Placement<'a> = (
    &'a [Placed],
    &'a BTreeMap<(u64, u32), Stored>,
    &'a BTreeMap<Hash, Vec<u8>>,
);

fn loaded_from(
    key: u64,
    (placed, stored, templates): Placement<'_>,
    head: Head,
    buffer: Vec<u8>,
    base: u64,
) -> Result<Loaded, StoreError> {
    let offset = |at: u64| -> Result<usize, StoreError> {
        at.checked_sub(base)
            .ok_or_else(|| invalid("a gate file offset is before its read"))
            .and_then(usize_of)
    };
    let mut gates = Vec::with_capacity(placed.len());
    for placed in placed {
        let frame = next_frame(&buffer, offset(placed.frame.start)?, key)
            .ok_or_else(|| invalid(format!("gate {} no longer reads back", placed.seq)))?;
        let gate = parse_gate(&frame).ok_or_else(|| invalid("a gate frame is malformed"))?;
        gates.push((placed.seq, gate.gate));
    }
    let mut chunks = Vec::with_capacity(stored.len());
    for (&(seq, ord), stored) in stored {
        let start = offset(stored.at)?;
        chunks.push((
            ChunkKey {
                seq,
                ord,
                hash: stored.hash,
            },
            start..start + usize_of(u64::from(stored.len))?,
        ));
    }
    let templates = templates
        .iter()
        .map(|(digest, body)| (*digest, body.clone()))
        .collect();
    assert_eq!(gates.len(), placed.len());
    Ok(Loaded {
        head,
        buffer,
        templates,
        chunks,
        gates,
    })
}

pub struct GateFiles<F: Folder> {
    folder: F,
    sessions: BTreeMap<u64, Open<F::File>>,
    loose: BTreeMap<Hash, Vec<u8>>,
    staged: Vec<Staged>,
    meter: FileMeter,
}

fn invalid(message: impl Into<String>) -> StoreError {
    StoreError::Backend(message.into())
}

fn failed(what: &str, error: &io::Error) -> StoreError {
    StoreError::Backend(format!("gate file {what}: {error}"))
}

fn never_claimed() -> StoreError {
    StoreError::NotCommitted("the session was never claimed".to_owned())
}

fn shared_key(session: &Session) -> StoreError {
    StoreError::NotCommitted(format!(
        "session {} shares its key with another session",
        session.id()
    ))
}

fn slice<'b>(buffer: &'b [u8], range: &Range<usize>) -> Result<&'b [u8], StoreError> {
    buffer
        .get(range.clone())
        .ok_or_else(|| invalid("a gate file range is past its buffer"))
}

#[must_use]
pub fn file_name(key: u64, suffix: &str) -> String {
    format!("{key:016x}{suffix}")
}

pub const RECORD: &str = ".record";

const SHARED_RECORDS: &str = "sessions.records.lock";

const RECORD_NEXT: &str = ".record.next";

pub const CELLS: &str = ".cells";

const CELLS_NEXT: &str = ".cells.next";

const RECORD_SEED: u64 = 0;

fn encode_record(id: &str, body: &[u8]) -> Result<Vec<u8>, StoreError> {
    let mut out = Vec::with_capacity(FILE_MAGIC.len() + 1 + COUNT_BYTES + id.len() + body.len() + SUM_BYTES);
    out.extend_from_slice(&FILE_MAGIC);
    out.push(SESSIONS_VERSION);
    out.extend_from_slice(&u32_of(id.len())?.to_le_bytes());
    out.extend_from_slice(id.as_bytes());
    out.extend_from_slice(body);
    let sum = xxh64(&out, RECORD_SEED);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
}

fn decode_record(bytes: &[u8]) -> Result<(String, Vec<u8>), StoreError> {
    let torn = || invalid("a session record file does not check");
    let at = bytes.len().checked_sub(SUM_BYTES).ok_or_else(torn)?;
    let (body, sum) = bytes.split_at(at);
    let sum: [u8; SUM_BYTES] = sum.try_into().map_err(|_| torn())?;
    if u64::from_le_bytes(sum) != xxh64(body, RECORD_SEED) {
        return Err(torn());
    }
    let short = || invalid("a session record file ends inside its header");
    let mut reader = Reader { bytes: body, at: 0 };
    if reader.array::<{ FILE_MAGIC.len() }>() != Some(FILE_MAGIC) {
        return Err(invalid("a session record file has no gate file magic"));
    }
    let version = reader.u8().ok_or_else(short)?;
    if version != SESSIONS_VERSION {
        return Err(invalid(format!(
            "a session record file is version {version}, not {SESSIONS_VERSION}"
        )));
    }
    let id_len = reader.u32().ok_or_else(short)?;
    let id = reader.take(usize_of(u64::from(id_len))?).ok_or_else(short)?;
    let id = std::str::from_utf8(id)
        .map_err(|_| invalid("a session record names a session that is not UTF-8"))?
        .to_owned();
    let record = body.get(reader.at..).ok_or_else(short)?;
    Ok((id, record.to_vec()))
}

fn u32_of(len: usize) -> Result<u32, StoreError> {
    u32::try_from(len).map_err(|_| invalid(format!("a gate file field of {len} is past u32")))
}

fn usize_of(len: u64) -> Result<usize, StoreError> {
    usize::try_from(len).map_err(|_| invalid(format!("a gate file length {len} is past usize")))
}

fn frame(out: &mut Vec<u8>, key: u64, tag: u8, body: &[&[u8]]) -> Result<Range<u64>, StoreError> {
    let len: usize = body.iter().map(|part| part.len()).sum();
    let start = out.len();
    out.extend_from_slice(&u32_of(len)?.to_le_bytes());
    out.push(tag);
    for part in body {
        out.extend_from_slice(part);
    }
    let summed = out
        .get(start + LEN_BYTES..)
        .ok_or_else(|| invalid("a gate file frame lost its start"))?;
    let sum = xxh64(summed, key);
    out.extend_from_slice(&sum.to_le_bytes());
    assert_eq!(out.len() - start, FRAME_FIXED + len);
    assert!(out.len() > start);
    Ok(start as u64..out.len() as u64)
}

fn header(out: &mut Vec<u8>, key: u64, id: &str) -> Result<(), StoreError> {
    frame(
        out,
        key,
        TAG_HEADER,
        &[&FILE_MAGIC, &[FILE_VERSION], id.as_bytes()],
    )?;
    Ok(())
}

struct GateBody<'a> {
    seq: u64,
    epoch: u64,
    kind: Kind,
    templates: &'a [Hash],
    gate: &'a [u8],
    chunks: Vec<(Hash, &'a [u8])>,
}

type PlacedChunk = (u32, Hash, u64, u32);

fn gate_frame(
    out: &mut Vec<u8>,
    key: u64,
    body: &GateBody<'_>,
) -> Result<(Range<u64>, Vec<PlacedChunk>), StoreError> {
    let start = out.len() as u64;
    let mut fixed = Vec::with_capacity(GATE_FIXED + body.templates.len() * HASH_BYTES);
    fixed.extend_from_slice(&body.seq.to_le_bytes());
    fixed.extend_from_slice(&body.epoch.to_le_bytes());
    fixed.push(body.kind.byte());
    fixed.extend_from_slice(&u32_of(body.templates.len())?.to_le_bytes());
    for digest in body.templates {
        fixed.extend_from_slice(digest);
    }
    fixed.extend_from_slice(&u32_of(body.gate.len())?.to_le_bytes());
    let count = u32_of(body.chunks.len())?.to_le_bytes();
    let mut heads = Vec::with_capacity(body.chunks.len());
    for (hash, chunk) in &body.chunks {
        let mut head = [0; CHUNK_FIXED];
        let (digest, len) = head.split_at_mut(HASH_BYTES);
        digest.copy_from_slice(hash);
        len.copy_from_slice(&u32_of(chunk.len())?.to_le_bytes());
        heads.push(head);
    }
    let mut parts: Vec<&[u8]> = Vec::with_capacity(3 + 2 * body.chunks.len());
    parts.push(&fixed);
    parts.push(body.gate);
    parts.push(&count);
    for ((_, chunk), head) in body.chunks.iter().zip(&heads) {
        parts.push(head);
        parts.push(chunk);
    }
    let range = frame(out, key, TAG_GATE, &parts)?;
    let mut at =
        start + (LEN_BYTES + TAG_BYTES + fixed.len() + body.gate.len() + COUNT_BYTES) as u64;
    let mut placed = Vec::with_capacity(body.chunks.len());
    for (ord, (hash, chunk)) in body.chunks.iter().enumerate() {
        at += CHUNK_FIXED as u64;
        let len = u32_of(chunk.len())?;
        placed.push((u32_of(ord)?, *hash, at, len));
        at += u64::from(len);
    }
    assert_eq!(range.start, start);
    assert_eq!(at + SUM_BYTES as u64, range.end);
    Ok((range, placed))
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.at.checked_add(len)?;
        let taken = self.bytes.get(self.at..end)?;
        self.at = end;
        Some(taken)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1)?.first().copied()
    }

    fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_le_bytes)
    }
}

struct Frame<'a> {
    tag: u8,
    body: &'a [u8],
    start: usize,
    end: usize,
}

fn next_frame(bytes: &[u8], at: usize, key: u64) -> Option<Frame<'_>> {
    let mut reader = Reader { bytes, at };
    let len = usize::try_from(reader.u32()?).ok()?;
    let summed_at = reader.at;
    let tag = reader.u8()?;
    let body = reader.take(len)?;
    let summed = bytes.get(summed_at..reader.at)?;
    let sum = reader.u64()?;
    if sum != xxh64(summed, key) && !sim::mutated(Mutation::FileTornTrusted) {
        return None;
    }
    Some(Frame {
        tag,
        body,
        start: at,
        end: reader.at,
    })
}

struct ParsedGate {
    seq: u64,
    epoch: u64,
    kind: Kind,
    gate: Range<usize>,
    chunks: Vec<(u32, Hash, Range<usize>)>,
    templates: Vec<Hash>,
}

fn parse_gate(frame: &Frame<'_>) -> Option<ParsedGate> {
    let base = frame.start + LEN_BYTES + TAG_BYTES;
    let mut reader = Reader {
        bytes: frame.body,
        at: 0,
    };
    let seq = reader.u64()?;
    let epoch = reader.u64()?;
    let kind = Kind::from_byte(reader.u8()?)?;
    let named = reader.u32()?;
    let mut templates = Vec::new();
    for _ in 0..named {
        templates.push(reader.array::<HASH_BYTES>()?);
    }
    let gate_len = usize::try_from(reader.u32()?).ok()?;
    let gate_at = reader.at;
    reader.take(gate_len)?;
    let count = reader.u32()?;
    let mut chunks = Vec::new();
    for ord in 0..count {
        let hash = reader.array::<HASH_BYTES>()?;
        let len = usize::try_from(reader.u32()?).ok()?;
        let at = reader.at;
        reader.take(len)?;
        chunks.push((ord, hash, base + at..base + at + len));
    }
    if reader.at != frame.body.len() {
        return None;
    }
    Some(ParsedGate {
        seq,
        epoch,
        kind,
        gate: base + gate_at..base + gate_at + gate_len,
        chunks,
        templates,
    })
}

struct Scanned {
    valid: u64,
    epoch: u64,
    tip: Tip,
    gates: Vec<Placed>,
    chunks: BTreeMap<(u64, u32), Stored>,
    templates: BTreeMap<Hash, Vec<u8>>,
}

fn scan(bytes: &[u8], session: &Session) -> Result<Scanned, StoreError> {
    let key = session.key();
    let mut scanned = Scanned {
        valid: 0,
        epoch: 0,
        tip: Tip {
            head: Head::default(),
            check: None,
        },
        gates: Vec::new(),
        chunks: BTreeMap::new(),
        templates: BTreeMap::new(),
    };
    let Some(first) = next_frame(bytes, 0, key) else {
        return Ok(scanned);
    };
    if first.tag != TAG_HEADER {
        return Err(invalid("a gate file does not start with its header"));
    }
    let mut reader = Reader {
        bytes: first.body,
        at: 0,
    };
    if reader.take(FILE_MAGIC.len()) != Some(FILE_MAGIC.as_slice()) {
        return Err(invalid("a gate file header holds another magic"));
    }
    match reader.u8() {
        Some(FILE_VERSION) => {}
        other => {
            return Err(invalid(format!(
                "a gate file is format {other:?}, not {FILE_VERSION}"
            )));
        }
    }
    if first.body.get(reader.at..) != Some(session.id().as_bytes()) {
        return Err(shared_key(session));
    }
    let mut at = first.end;
    scanned.valid = at as u64;
    while let Some(frame) = next_frame(bytes, at, key) {
        match frame.tag {
            TAG_TEMPLATE => {
                let (digest, body) = frame
                    .body
                    .split_at_checked(HASH_BYTES)
                    .ok_or_else(|| invalid("a gate file template is shorter than its digest"))?;
                let digest: Hash = digest
                    .try_into()
                    .map_err(|_| invalid("a gate file template digest is not 32 bytes"))?;
                scanned.templates.insert(digest, body.to_vec());
            }
            TAG_GATE => {
                let gate =
                    parse_gate(&frame).ok_or_else(|| invalid("a gate frame is malformed"))?;
                place(&mut scanned, &gate, &frame, bytes)?;
            }
            other => return Err(invalid(format!("a gate file holds frame tag {other}"))),
        }
        at = frame.end;
        scanned.valid = at as u64;
    }
    Ok(scanned)
}

fn place(
    scanned: &mut Scanned,
    gate: &ParsedGate,
    frame: &Frame<'_>,
    bytes: &[u8],
) -> Result<(), StoreError> {
    let head = scanned.tip.head;
    let first = scanned.gates.is_empty() && head.last == 0;
    if first && gate.seq != 1 && gate.kind != Kind::Compaction {
        return Err(invalid(format!(
            "a gate file starts at gate {} without a compaction",
            gate.seq
        )));
    }
    if !first && gate.seq != head.next() {
        return Err(invalid(format!(
            "a gate file skips from gate {} to {}",
            head.last, gate.seq
        )));
    }
    if gate.epoch < scanned.epoch {
        return Err(invalid(format!(
            "gate {} is at epoch {} below {}",
            gate.seq, gate.epoch, scanned.epoch
        )));
    }
    for digest in &gate.templates {
        if !scanned.templates.contains_key(digest) {
            return Err(invalid("a gate names a template its file does not hold"));
        }
    }
    scanned.epoch = gate.epoch;
    let record = bytes
        .get(gate.gate.clone())
        .ok_or_else(|| invalid("a gate frame's record is past the file"))?;
    let before = Head {
        epoch: gate.epoch,
        last: gate.seq - 1,
        ..head
    };
    if gate.kind == Kind::Compaction {
        scanned.gates.clear();
        scanned.chunks.clear();
    }
    scanned.tip = Tip {
        head: before.after(gate.kind, gate.seq),
        check: check(record),
    };
    scanned.gates.push(Placed {
        seq: gate.seq,
        frame: frame.start as u64..frame.end as u64,
    });
    for (ord, hash, range) in &gate.chunks {
        scanned.chunks.insert(
            (gate.seq, *ord),
            Stored {
                hash: *hash,
                at: range.start as u64,
                len: u32_of(range.len())?,
            },
        );
    }
    assert_eq!(scanned.tip.head.last, gate.seq);
    Ok(())
}

impl<F: Folder> GateFiles<F> {
    pub const fn new(folder: F) -> Self {
        Self {
            folder,
            sessions: BTreeMap::new(),
            loose: BTreeMap::new(),
            staged: Vec::new(),
            meter: FileMeter {
                appends: 0,
                syncs: 0,
                folder_syncs: 0,
                written: 0,
                read: 0,
                rotations: 0,
                unrotated: 0,
                padded: 0,
                torn: 0,
            },
        }
    }

    #[must_use]
    pub const fn meter(&self) -> FileMeter {
        self.meter
    }

    pub fn records(&mut self) -> Result<Vec<(String, Vec<u8>)>, StoreError> {
        let names = self
            .folder
            .names()
            .map_err(|error| failed("list the session records", &error))?;
        let mut records = Vec::new();
        for name in names.iter().filter(|name| name.ends_with(RECORD)) {
            let Some(file) = self
                .folder
                .open(name)
                .map_err(|error| failed("open a session record", &error))?
            else {
                continue;
            };
            let len = file
                .size()
                .map_err(|error| failed("length of a session record", &error))?;
            let mut buffer = vec![0; usize_of(len)?];
            file.read_at(0, &mut buffer)
                .map_err(|error| failed("read a session record", &error))?;
            self.meter.read += len;
            records.push(decode_record(&buffer)?);
        }
        Ok(records)
    }

    pub fn put_record(&mut self, session: &Session, body: &[u8]) -> Result<(), StoreError> {
        if sim::mutated(Mutation::FileRecordsShared) {
            self.folder
                .lock(SHARED_RECORDS)
                .map_err(|error| failed("lock the session records", &error))?;
        } else {
            self.load(session, true)?;
        }
        let key = session.key();
        let bytes = encode_record(session.id(), body)?;
        let next = file_name(key, RECORD_NEXT);
        let mut file = self
            .folder
            .create(&next)
            .map_err(|error| failed("create the next session record", &error))?;
        file.write_at(0, &bytes)
            .and_then(|()| file.sync())
            .map_err(|error| failed("write the next session record", &error))?;
        self.meter.written += bytes.len() as u64;
        self.meter.syncs += 1;
        self.folder
            .replace(&next, &file_name(key, RECORD))
            .map_err(|error| failed("replace the session record", &error))?;
        self.meter.folder_syncs += 1;
        Ok(())
    }

    pub fn put_cells(&mut self, session: &Session, body: &[u8]) -> Result<(), StoreError> {
        let key = session.key();
        let bytes = encode_record(session.id(), body)?;
        let next = file_name(key, CELLS_NEXT);
        let mut file = self
            .folder
            .create(&next)
            .map_err(|error| failed("create the next cell journals", &error))?;
        file.write_at(0, &bytes)
            .and_then(|()| file.sync())
            .map_err(|error| failed("write the next cell journals", &error))?;
        self.meter.written += bytes.len() as u64;
        self.meter.syncs += 1;
        self.folder
            .replace(&next, &file_name(key, CELLS))
            .map_err(|error| failed("replace the cell journals", &error))?;
        self.meter.folder_syncs += 1;
        Ok(())
    }

    pub fn cells(&mut self, session: &Session) -> Result<Option<Vec<u8>>, StoreError> {
        let Some(file) = self
            .folder
            .open(&file_name(session.key(), CELLS))
            .map_err(|error| failed("open the cell journals", &error))?
        else {
            return Ok(None);
        };
        let len = file
            .size()
            .map_err(|error| failed("length of the cell journals", &error))?;
        let mut buffer = vec![0; usize_of(len)?];
        file.read_at(0, &mut buffer)
            .map_err(|error| failed("read the cell journals", &error))?;
        self.meter.read += len;
        let (id, body) = decode_record(&buffer)?;
        if id != session.id() {
            return Err(invalid(format!(
                "the cell journals of session {} name session {id}",
                session.id()
            )));
        }
        Ok(Some(body))
    }

    pub const fn folder(&mut self) -> &mut F {
        &mut self.folder
    }

    pub fn close(&mut self, session: &Session) {
        assert!(
            !self.is_staged(session),
            "a staged session closes after its flush"
        );
        if let Some(open) = self.sessions.remove(&session.key()) {
            let owned = open.owned;
            Self::trim(open);
            if owned {
                self.folder.unlock(&file_name(session.key(), LOCK));
            }
        }
    }

    pub fn close_all(&mut self) {
        assert!(
            self.staged.is_empty(),
            "the gate files close after their flush"
        );
        let keys: Vec<u64> = self.sessions.keys().copied().collect();
        for key in keys {
            if let Some(open) = self.sessions.remove(&key) {
                let owned = open.owned;
                Self::trim(open);
                if owned {
                    self.folder.unlock(&file_name(key, LOCK));
                }
            }
        }
    }

    fn trim(open: Open<F::File>) {
        if open.allocated > open.len
            && open.failed.is_none()
            && let Some(mut file) = open.file
        {
            drop(file.truncate(open.len));
        }
    }

    fn load(&mut self, session: &Session, own: bool) -> Result<Option<Vec<u8>>, StoreError> {
        let key = session.key();
        if let Some(open) = self.sessions.get(&key) {
            if open.id != session.id() {
                return Err(shared_key(session));
            }
            if let Some(error) = &open.failed {
                return Err(error.clone());
            }
            if open.owned {
                return Ok(None);
            }
            assert!(!self.is_staged(session), "only an owned session stages");
            self.sessions.remove(&key);
        }
        if !own {
            return self.read_new(session, false).map(Some);
        }
        self.folder
            .lock(&file_name(key, LOCK))
            .map_err(|error| failed("lock", &error))?;
        match self.read_new(session, true) {
            Ok(buffer) => Ok(Some(buffer)),
            Err(error) => {
                self.folder.unlock(&file_name(key, LOCK));
                Err(error)
            }
        }
    }

    fn read_new(&mut self, session: &Session, own: bool) -> Result<Vec<u8>, StoreError> {
        let key = session.key();
        let empty = Open {
            id: session.id().to_owned(),
            file: None,
            len: 0,
            allocated: 0,
            tip: Tip {
                head: Head::default(),
                check: None,
            },
            gates: Vec::new(),
            chunks: BTreeMap::new(),
            templates: BTreeMap::new(),
            appended: false,
            failed: None,
            owned: own,
        };
        let file = self
            .folder
            .open(&file_name(key, DATA))
            .map_err(|error| failed("open", &error))?;
        let Some(mut file) = file else {
            self.sessions.insert(key, empty);
            return Ok(Vec::new());
        };
        let len = file.size().map_err(|error| failed("length", &error))?;
        let mut buffer = vec![0; usize_of(len)?];
        file.read_at(0, &mut buffer)
            .map_err(|error| failed("read", &error))?;
        self.meter.read += len;
        let scanned = scan(&buffer, session)?;
        let valid = if scanned.tip.head.last == 0 {
            0
        } else {
            scanned.valid
        };
        if !own {
            buffer.truncate(usize_of(valid)?);
        } else if valid < len {
            self.meter.torn += 1;
            self.meter.syncs += 1;
            file.truncate(valid)
                .and_then(|()| file.sync())
                .map_err(|error| failed("truncate a torn tail", &error))?;
            buffer.truncate(usize_of(valid)?);
        } else if valid > 0 {
            self.meter.syncs += 1;
            file.sync()
                .map_err(|error| failed("sync a reopened file", &error))?;
        }
        if valid == 0 {
            self.sessions.insert(key, empty);
            return Ok(Vec::new());
        }
        if own {
            self.meter.folder_syncs += 1;
            self.folder
                .sync()
                .map_err(|error| failed("sync the folder of a reopened file", &error))?;
        }
        self.sessions.insert(
            key,
            Open {
                file: Some(file),
                len: valid,
                allocated: valid,
                tip: Tip {
                    head: Head {
                        epoch: scanned.epoch,
                        ..scanned.tip.head
                    },
                    check: scanned.tip.check,
                },
                gates: scanned.gates,
                chunks: scanned.chunks,
                templates: scanned.templates,
                ..empty
            },
        );
        Ok(buffer)
    }

    fn open_mut(&mut self, session: &Session) -> Result<&mut Open<F::File>, StoreError> {
        let open = self
            .sessions
            .get_mut(&session.key())
            .ok_or_else(never_claimed)?;
        if let Some(error) = &open.failed {
            return Err(error.clone());
        }
        Ok(open)
    }

    pub fn claim(&mut self, session: &Session) -> Result<Head, StoreError> {
        self.load(session, true)?;
        let open = self.open_mut(session)?;
        open.tip.head.epoch += 1;
        assert!(open.tip.head.epoch > 0);
        Ok(open.tip.head)
    }

    pub fn tip(&mut self, session: &Session) -> Result<Option<Tip>, StoreError> {
        if !self.sessions.contains_key(&session.key()) {
            let stored = self
                .folder
                .open(&file_name(session.key(), DATA))
                .map_err(|error| failed("open", &error))?;
            if stored.is_none() {
                return Ok(None);
            }
        }
        self.load(session, false)?;
        let open = self.open_mut(session)?;
        if open.file.is_none() && open.tip.head.epoch == 0 {
            return Ok(None);
        }
        Ok(Some(open.tip))
    }

    pub fn open(
        &mut self,
        session: &Session,
    ) -> Result<(Head, Result<Loaded, StoreError>), StoreError> {
        let buffer = self.load(session, true)?;
        let claimed = {
            let open = self.open_mut(session)?;
            open.tip.head.epoch += 1;
            open.tip.head
        };
        let loaded = match buffer {
            Some(buffer) => self.loaded(session, buffer, 0),
            None => self.live(session),
        };
        Ok((claimed, loaded))
    }

    pub fn live(&mut self, session: &Session) -> Result<Loaded, StoreError> {
        let key = session.key();
        if sim::mutated(Mutation::FileSnapshotRefused) && !self.sessions.contains_key(&key) {
            let lock = file_name(key, LOCK);
            self.folder
                .lock(&lock)
                .map_err(|error| failed("lock", &error))?;
            self.folder.unlock(&lock);
        }
        if let Some(buffer) = self.load(session, false)? {
            return self.loaded(session, buffer, 0);
        }
        let open = self.open_mut(session)?;
        let Some(from) = open.gates.first().map(|first| first.frame.start) else {
            return Ok(Loaded {
                head: open.tip.head,
                buffer: Vec::new(),
                templates: Vec::new(),
                chunks: Vec::new(),
                gates: Vec::new(),
            });
        };
        let len = open.len - from;
        let mut buffer = vec![0; usize_of(len)?];
        open.file
            .as_ref()
            .ok_or_else(|| invalid("a session with gates has no file"))?
            .read_at(from, &mut buffer)
            .map_err(|error| failed("read", &error))?;
        self.meter.read += len;
        self.loaded(session, buffer, from)
    }

    fn loaded(
        &mut self,
        session: &Session,
        buffer: Vec<u8>,
        base: u64,
    ) -> Result<Loaded, StoreError> {
        let key = session.key();
        let open = self.open_mut(session)?;
        loaded_from(
            key,
            (&open.gates, &open.chunks, &open.templates),
            open.tip.head,
            buffer,
            base,
        )
    }

    pub fn chunks(&mut self, session: &Session, keys: &[ChunkKey]) -> Result<Chunks, StoreError> {
        let open = self.open_mut(session)?;
        let mut bodies = Vec::with_capacity(keys.len());
        let mut read = 0;
        for key in keys {
            let stored = open
                .chunks
                .get(&(key.seq, key.ord))
                .ok_or_else(|| StoreError::NotCommitted("a chunk row is missing".to_owned()))?;
            if stored.hash != key.hash {
                return Err(invalid("a chunk row holds another hash"));
            }
            let mut body = vec![0; usize_of(u64::from(stored.len))?];
            open.file
                .as_ref()
                .ok_or_else(|| invalid("a session with chunks has no file"))?
                .read_at(stored.at, &mut body)
                .map_err(|error| failed("read a chunk", &error))?;
            read += body.len() as u64;
            bodies.push((*key, body));
        }
        self.meter.read += read;
        Ok(Chunks { bodies })
    }

    #[must_use]
    pub fn template(&self, digest: &Hash) -> Option<Vec<u8>> {
        self.loose.get(digest).cloned().or_else(|| {
            self.sessions
                .values()
                .find_map(|open| open.templates.get(digest).cloned())
        })
    }

    pub fn put_template(&mut self, digest: &Hash, body: &[u8]) {
        if self.template(digest).is_none() {
            self.loose.insert(*digest, body.to_vec());
        }
    }

    #[must_use]
    pub fn is_staged(&self, session: &Session) -> bool {
        self.staged.iter().any(|staged| staged.key == session.key())
    }

    fn uploads(
        &self,
        key: u64,
        templates: &[Hash],
        uploads: &[(Hash, &[u8])],
    ) -> Result<Vec<(Hash, Vec<u8>)>, GateError> {
        let mut known = Vec::new();
        for digest in templates {
            let held = self
                .sessions
                .get(&key)
                .is_some_and(|open| open.templates.contains_key(digest));
            if held || known.iter().any(|(named, _)| named == digest) {
                continue;
            }
            let body = uploads
                .iter()
                .find(|(upload, _)| upload == digest)
                .map(|(_, body)| body.to_vec())
                .or_else(|| self.template(digest))
                .ok_or_else(|| {
                    GateError::Backend(StoreError::NotCommitted(
                        "a gate names a template nobody uploaded".to_owned(),
                    ))
                })?;
            known.push((*digest, body));
        }
        Ok(known)
    }

    pub fn stage(
        &mut self,
        session: &Session,
        head: Head,
        gate: &Encoded,
        templates: &[Hash],
        uploads: &[(Hash, &[u8])],
    ) -> Result<(), GateError> {
        assert!(
            !self.is_staged(session),
            "a session stages one gate per flush"
        );
        self.load(session, true).map_err(GateError::Backend)?;
        let key = session.key();
        let uploaded = self.uploads(key, templates, uploads)?;
        let open = self.open_mut(session).map_err(GateError::Backend)?;
        let seq = gate.header.seq;
        let tip = open.tip.head;
        if tip.epoch != head.epoch
            || tip.last != head.last
            || seq != head.next()
            || gate.header.epoch != head.epoch
        {
            return Err(GateError::Fenced { head: tip });
        }
        let created = open.file.is_none();
        let before = open.len;
        let held = open.allocated;
        let mut frames = Vec::with_capacity(gate.bytes.len() + FRAME_FIXED + GATE_FIXED);
        if created {
            header(&mut frames, key, &open.id).map_err(GateError::Backend)?;
        }
        for (digest, body) in &uploaded {
            frame(&mut frames, key, TAG_TEMPLATE, &[digest, body]).map_err(GateError::Backend)?;
        }
        let body = GateBody {
            seq,
            epoch: gate.header.epoch,
            kind: gate.header.kind,
            templates,
            gate: &gate.bytes,
            chunks: gate
                .chunks
                .iter()
                .map(|row| (row.hash, row.body.as_slice()))
                .collect(),
        };
        let (range, chunks) = gate_frame(&mut frames, key, &body).map_err(GateError::Backend)?;
        let written = frames.len();
        let end = before + written as u64;
        let allocated = if end > held && open.appended {
            let padding = usize_of(end)
                .map_err(GateError::Backend)?
                .clamp(PAD_MIN, PAD_MAX);
            frames.resize(written + padding, 0);
            self.meter.padded += padding as u64;
            end + padding as u64
        } else {
            held.max(end)
        };
        let staged = Staged {
            key,
            seq,
            next: head.after(gate.header.kind, seq),
            check: check(&gate.bytes),
            before,
            allocated,
            written,
            created,
            gate: range.start + before..range.end + before,
            chunks: chunks
                .into_iter()
                .map(|(ord, hash, at, len)| (ord, hash, at + before, len))
                .collect(),
            uploaded,
            compaction: gate.header.kind == Kind::Compaction,
            frames,
        };
        if let Err(error) = self.write(key, &staged) {
            return Err(self.rollback(key, before, created, &error));
        }
        self.meter.written += staged.written as u64;
        self.staged.push(staged);
        Ok(())
    }

    fn write(&mut self, key: u64, staged: &Staged) -> io::Result<()> {
        if staged.created {
            let file = self.folder.create(&file_name(key, DATA))?;
            if let Some(open) = self.sessions.get_mut(&key) {
                open.file = Some(file);
            }
        }
        match self
            .sessions
            .get_mut(&key)
            .and_then(|open| open.file.as_mut())
        {
            Some(file) => file.write_at(staged.before, &staged.frames),
            None => Err(io::Error::other("the session file is missing")),
        }
    }

    fn rollback(&mut self, key: u64, before: u64, created: bool, error: &io::Error) -> GateError {
        let Some(open) = self.sessions.get_mut(&key) else {
            return GateError::Backend(failed("write", error));
        };
        self.meter.syncs += 1;
        let undone = match open.file.as_mut() {
            Some(file) => file.truncate(before).and_then(|()| file.sync()),
            None => Ok(()),
        };
        open.allocated = before;
        match undone {
            Ok(()) => {
                if created {
                    open.file = None;
                }
                GateError::Backend(StoreError::NotCommitted(format!(
                    "the gate file write failed and was undone: {error}"
                )))
            }
            Err(undo) => {
                let poisoned = failed(
                    "undo a failed write",
                    &io::Error::other(format!("{error}; then {undo}")),
                );
                open.failed = Some(poisoned.clone());
                GateError::Backend(poisoned)
            }
        }
    }

    pub fn flush(&mut self) -> Vec<Answer> {
        let staged = std::mem::take(&mut self.staged);
        let acked_early = sim::mutated(Mutation::FileAckBeforeSync);
        let mut synced: BTreeMap<u64, Result<(), String>> = BTreeMap::new();
        let mut created = false;
        for staged in &staged {
            if synced.contains_key(&staged.key) {
                continue;
            }
            let result = if acked_early {
                Ok(())
            } else {
                self.meter.syncs += 1;
                match self
                    .sessions
                    .get_mut(&staged.key)
                    .and_then(|open| open.file.as_mut())
                {
                    Some(file) => file.sync().map_err(|error| error.to_string()),
                    None => Err("the session file is missing".to_owned()),
                }
            };
            created |= staged.created && result.is_ok();
            synced.insert(staged.key, result);
        }
        let folder = if created && !acked_early {
            self.meter.folder_syncs += 1;
            self.folder.sync().map_err(|error| error.to_string())
        } else {
            Ok(())
        };
        let mut answers = Vec::with_capacity(staged.len());
        for staged in staged {
            let result = match synced.get(&staged.key) {
                Some(Ok(())) if staged.created => folder.clone(),
                Some(result) => result.clone(),
                None => Err("the session was not synced".to_owned()),
            };
            let answer = match result {
                Ok(()) => Ok(self.commit(&staged)),
                Err(error) => Err(self.rollback(
                    staged.key,
                    staged.before,
                    staged.created,
                    &io::Error::other(error),
                )),
            };
            if answer.is_ok() && staged.compaction {
                self.rotate(&staged);
            }
            answers.push((staged.key, staged.seq, answer));
        }
        assert!(self.staged.is_empty());
        answers
    }

    fn commit(&mut self, staged: &Staged) -> Head {
        self.meter.appends += 1;
        for (digest, _) in &staged.uploaded {
            self.loose.remove(digest);
        }
        let Some(open) = self.sessions.get_mut(&staged.key) else {
            return staged.next;
        };
        open.len = staged.before + staged.written as u64;
        open.allocated = open.allocated.max(staged.allocated);
        open.appended = true;
        open.tip = Tip {
            head: staged.next,
            check: staged.check,
        };
        for (digest, body) in &staged.uploaded {
            open.templates.insert(*digest, body.clone());
        }
        if staged.compaction {
            open.gates.clear();
            open.chunks.clear();
        }
        open.gates.push(Placed {
            seq: staged.seq,
            frame: staged.gate.clone(),
        });
        for (ord, hash, at, len) in &staged.chunks {
            open.chunks.insert(
                (staged.seq, *ord),
                Stored {
                    hash: *hash,
                    at: *at,
                    len: *len,
                },
            );
        }
        assert_eq!(open.tip.head.last, staged.seq);
        open.tip.head
    }

    fn rotated(&self, staged: &Staged) -> Option<(Vec<u8>, u64)> {
        let open = self.sessions.get(&staged.key)?;
        let start = usize::try_from(staged.gate.start - staged.before).ok()?;
        let end = usize::try_from(staged.gate.end - staged.before).ok()?;
        let gate = staged.frames.get(start..end)?;
        let mut bytes = Vec::with_capacity(gate.len() + FRAME_FIXED);
        header(&mut bytes, staged.key, &open.id).ok()?;
        for (digest, body) in &open.templates {
            frame(&mut bytes, staged.key, TAG_TEMPLATE, &[digest, body]).ok()?;
        }
        let at = bytes.len() as u64;
        bytes.extend_from_slice(gate);
        Some((bytes, at))
    }

    fn rotate(&mut self, staged: &Staged) {
        if sim::mutated(Mutation::FileRotationSkipped) {
            return;
        }
        let Some((bytes, at)) = self.rotated(staged) else {
            self.meter.unrotated += 1;
            return;
        };
        let next = file_name(staged.key, NEXT);
        self.meter.syncs += 1;
        let written = self.folder.create(&next).and_then(|mut file| {
            file.write_at(0, &bytes)?;
            file.sync()?;
            Ok(file)
        });
        let Ok(file) = written else {
            self.meter.unrotated += 1;
            return;
        };
        self.meter.written += bytes.len() as u64;
        self.meter.folder_syncs += 1;
        if let Err(error) = self.folder.replace(&next, &file_name(staged.key, DATA)) {
            self.meter.unrotated += 1;
            if let Some(open) = self.sessions.get_mut(&staged.key) {
                open.failed = Some(failed("replace the data file with its rotation", &error));
            }
            return;
        }
        self.meter.rotations += 1;
        let Some(open) = self.sessions.get_mut(&staged.key) else {
            return;
        };
        let moved = |old: u64| old - staged.gate.start + at;
        open.file = Some(file);
        open.len = bytes.len() as u64;
        open.allocated = open.len;
        for placed in &mut open.gates {
            placed.frame = moved(placed.frame.start)..moved(placed.frame.end);
        }
        for stored in open.chunks.values_mut() {
            stored.at = moved(stored.at);
        }
        assert_eq!(
            open.gates.len(),
            1,
            "a rotated gate file holds its compaction alone"
        );
        assert_eq!(
            open.gates.first().map(|placed| placed.frame.end),
            Some(open.len)
        );
    }
}

#[must_use]
pub fn answered(answers: Vec<Answer>, key: u64, seq: u64) -> Result<Head, GateError> {
    answers
        .into_iter()
        .find(|(staged, at, _)| *staged == key && *at == seq)
        .map_or(Err(GateError::Uncertain), |(_, _, answer)| answer)
}

pub struct FileGates<F: Folder> {
    files: Mailbox<GateFiles<F>>,
}

impl<F> FileGates<F>
where
    F: Folder + Send + 'static,
    F::File: Send,
{
    #[must_use]
    pub fn new(folder: F) -> Self {
        Self {
            files: Mailbox::new(GateFiles::new(folder)),
        }
    }

    pub async fn with<R: Send + 'static>(
        &self,
        job: impl FnOnce(&mut GateFiles<F>) -> R + Send + 'static,
    ) -> R {
        self.files.call(job).await
    }
}

impl<F> GateStore for FileGates<F>
where
    F: Folder + Send + 'static,
    F::File: Send,
{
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
        Box::pin(self.files.call(move |files| files.put_record(&session, &body)))
    }

    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        Box::pin(self.files.call(GateFiles::records))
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
        Box::pin(
            self.files
                .call(move |files| files.put_cells(&session, &body)),
        )
    }

    fn cells<'a>(
        &'a self,
        session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        let session = session.clone();
        Box::pin(self.files.call(move |files| files.cells(&session)))
    }

    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        let session = session.clone();
        Box::pin(self.files.call(move |files| files.claim(&session)))
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        let session = session.clone();
        Box::pin(self.files.call(move |files| files.tip(&session)))
    }

    fn open<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Opened, StoreError>> {
        let owned = session.clone();
        Box::pin(async move {
            let (claimed, loaded) = self.files.call(move |files| files.open(&owned)).await?;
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
        let owned = session.clone();
        let gate = gate.clone();
        let templates = templates.to_vec();
        let uploads: Vec<(Hash, Vec<u8>)> = uploads
            .iter()
            .map(|(digest, body)| (*digest, body.to_vec()))
            .collect();
        Box::pin(self.files.call(move |files| {
            let uploads: Vec<(Hash, &[u8])> = uploads
                .iter()
                .map(|(digest, body)| (*digest, body.as_slice()))
                .collect();
            files.stage(&owned, head, &gate, &templates, &uploads)?;
            answered(files.flush(), owned.key(), gate.header.seq)
        }))
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        let owned = session.clone();
        Box::pin(async move {
            let loaded = self.files.call(move |files| files.live(&owned)).await?;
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
            let chunks = self
                .files
                .call(move |files| files.chunks(&owned, &keys))
                .await?;
            chunks.feed(sink)
        })
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        let digest = *digest;
        Box::pin(async move { Ok(self.files.call(move |files| files.template(&digest)).await) })
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let digest = *digest;
        let body = body.to_vec();
        Box::pin(async move {
            self.files
                .call(move |files| files.put_template(&digest, &body))
                .await;
            Ok(())
        })
    }
}
