use std::{
    collections::{BTreeMap, HashMap, btree_map::Entry},
    io,
};

use nanocode_digest::xxh64;
use nanocode_durability_core::StoreError;
use nanocode_gatelog::{ChunkKey, GateError, HASH_BYTES, Hash, Head, Tip, check, unpack_chunks};

use crate::sim::{self, Mutation};

pub trait Disk: Send + 'static {
    fn size(&self) -> io::Result<u64>;

    fn read_at(&self, at: u64, buffer: &mut [u8]) -> io::Result<()>;

    fn write_at(&mut self, at: u64, bytes: &[u8], sync: bool) -> io::Result<()>;
}

pub const MAGIC: &[u8; 16] = b"nanocode-blocks\0";

pub const VERSION: u8 = 1;

const HEADER_BYTES: usize = MAGIC.len() + 1 + 4 + 8 + 8;

const FRAME_HEAD: usize = 4 + 1 + 8;

const FRAME_TAIL: usize = 8;

const GROWTH_MIN_BLOCKS: u64 = 16;

const GROWTH_DIVISOR: u64 = 4;

const READ_RUN_BLOCKS: u64 = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Tag {
    Claim = 1,
    Gate = 2,
    Template = 3,
    Record = 4,
    Snapshot = 5,
    Cells = 6,
}

impl Tag {
    const fn parse(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::Claim),
            2 => Some(Self::Gate),
            3 => Some(Self::Template),
            4 => Some(Self::Record),
            5 => Some(Self::Snapshot),
            6 => Some(Self::Cells),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Span {
    at: u64,
    len: usize,
}

#[derive(Clone, Copy, Debug)]
struct Stored {
    gate: Span,
    chunks: Span,
}

struct Kept {
    id: String,
    tip: Tip,
    gates: BTreeMap<u64, Stored>,
}

#[derive(Default)]
struct Index {
    sessions: HashMap<u64, Kept>,
    templates: HashMap<Hash, Span>,
    records: BTreeMap<String, Span>,
    snapshots: HashMap<String, Span>,
    cells: HashMap<String, Span>,
}

fn invalid(message: impl Into<String>) -> StoreError {
    StoreError::Backend(message.into())
}

fn io(error: &io::Error) -> StoreError {
    StoreError::Backend(format!("the gate file: {error}"))
}

struct Take<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Take<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    fn bytes(&mut self, len: usize) -> Result<&'a [u8], StoreError> {
        let end = self
            .at
            .checked_add(len)
            .filter(|&end| end <= self.bytes.len())
            .ok_or_else(|| invalid("a gate file record ends early"))?;
        let taken = &self.bytes[self.at..end];
        self.at = end;
        Ok(taken)
    }

    fn u8(&mut self) -> Result<u8, StoreError> {
        Ok(self.bytes(1)?[0])
    }

    fn u32(&mut self) -> Result<usize, StoreError> {
        let mut word = [0; 4];
        word.copy_from_slice(self.bytes(4)?);
        usize::try_from(u32::from_le_bytes(word)).map_err(|error| invalid(error.to_string()))
    }

    fn u64(&mut self) -> Result<u64, StoreError> {
        let mut word = [0; 8];
        word.copy_from_slice(self.bytes(8)?);
        Ok(u64::from_le_bytes(word))
    }

    fn hash(&mut self) -> Result<Hash, StoreError> {
        let mut digest = [0; HASH_BYTES];
        digest.copy_from_slice(self.bytes(HASH_BYTES)?);
        Ok(digest)
    }

    fn rest(&mut self) -> &'a [u8] {
        let rest = &self.bytes[self.at..];
        self.at = self.bytes.len();
        rest
    }

    const fn span(&self, base: u64, len: usize) -> Span {
        Span {
            at: base + self.at as u64 - len as u64,
            len,
        }
    }
}

fn length(len: usize) -> Result<[u8; 4], StoreError> {
    u32::try_from(len)
        .map(u32::to_le_bytes)
        .map_err(|_| invalid(format!("a gate file record of {len} bytes is too long")))
}

impl Index {
    fn owned(&self, key: u64, id: &str) -> Result<Option<&Kept>, StoreError> {
        match self.sessions.get(&key) {
            Some(kept) if kept.id != id => Err(StoreError::NotCommitted(format!(
                "session {id} shares its key with another session"
            ))),
            kept => Ok(kept),
        }
    }

    fn apply(&mut self, tag: Tag, body: &[u8], base: u64) -> Result<(), StoreError> {
        let mut take = Take::new(body);
        match tag {
            Tag::Claim => {
                let key = take.u64()?;
                let epoch = take.u64()?;
                let id = std::str::from_utf8(take.rest())
                    .map_err(|_| invalid("a claimed session id is not UTF-8"))?;
                let kept = self.sessions.entry(key).or_insert_with(|| Kept {
                    id: id.to_owned(),
                    tip: Tip {
                        head: Head::default(),
                        check: None,
                    },
                    gates: BTreeMap::new(),
                });
                if kept.id != id || epoch <= kept.tip.head.epoch {
                    return Err(invalid(format!(
                        "claim {epoch} of session {id} does not follow its head"
                    )));
                }
                kept.tip.head.epoch = epoch;
            }
            Tag::Gate => {
                let key = take.u64()?;
                let epoch = take.u64()?;
                let seq = take.u64()?;
                let compaction = take.u8()? != 0;
                let gate_len = take.u32()?;
                let gate = take.bytes(gate_len)?;
                let gate_span = take.span(base, gate_len);
                let chunks_len = take.u32()?;
                take.bytes(chunks_len)?;
                let chunks_span = take.span(base, chunks_len);
                let kept = self
                    .sessions
                    .get_mut(&key)
                    .ok_or_else(|| invalid(format!("gate {seq} names an unclaimed session")))?;
                let head = kept.tip.head;
                if epoch != head.epoch || seq != head.next() {
                    return Err(invalid(format!(
                        "gate {seq} at epoch {epoch} does not follow head {} at epoch {}",
                        head.last, head.epoch
                    )));
                }
                kept.tip = Tip {
                    head: Head {
                        epoch,
                        last: seq,
                        root: if compaction { seq } else { head.root },
                        deferred_base: 0,
                    },
                    check: check(gate),
                };
                if compaction {
                    kept.gates = kept.gates.split_off(&seq);
                }
                kept.gates.insert(
                    seq,
                    Stored {
                        gate: gate_span,
                        chunks: chunks_span,
                    },
                );
                while take.at < body.len() {
                    let digest = take.hash()?;
                    let len = take.u32()?;
                    take.bytes(len)?;
                    let span = take.span(base, len);
                    self.templates.entry(digest).or_insert(span);
                }
            }
            Tag::Template => {
                let digest = take.hash()?;
                let len = body.len() - take.at;
                take.rest();
                let span = take.span(base, len);
                self.templates.entry(digest).or_insert(span);
            }
            Tag::Record | Tag::Snapshot | Tag::Cells => {
                let id_len = take.u32()?;
                let id = std::str::from_utf8(take.bytes(id_len)?)
                    .map_err(|_| invalid("a kept session id is not UTF-8"))?
                    .to_owned();
                let len = body.len() - take.at;
                take.rest();
                let span = take.span(base, len);
                match tag {
                    Tag::Record => {
                        self.records.insert(id, span);
                    }
                    Tag::Snapshot => {
                        self.snapshots.insert(id, span);
                    }
                    _ => {
                        self.cells.insert(id, span);
                    }
                }
            }
        }
        Ok(())
    }
}

struct Window {
    at: u64,
    bytes: Vec<u8>,
}

struct Frame {
    tag: Tag,
    len: u64,
    check: u64,
}

pub(crate) struct Log {
    disk: Box<dyn Disk>,
    block: u64,
    nonce: u64,
    chain: u64,
    end: u64,
    size: u64,
    synced: bool,
    failed: Option<String>,
    index: Index,
}

pub(crate) struct Append<'a> {
    pub key: u64,
    pub id: &'a str,
    pub head: Head,
    pub epoch: u64,
    pub seq: u64,
    pub compaction: bool,
    pub gate: &'a [u8],
    pub chunks: &'a [u8],
    pub uploads: &'a [(Hash, Vec<u8>)],
}

pub(crate) type Gates = Vec<(u64, Vec<u8>)>;

const fn round_up(at: u64, block: u64) -> u64 {
    at.div_ceil(block) * block
}

impl Log {
    pub(crate) fn open(
        disk: Box<dyn Disk>,
        block: u64,
        synced: bool,
        nonce: u64,
    ) -> Result<(Self, bool), StoreError> {
        let size = disk.size().map_err(|error| io(&error))?;
        let mut log = Self {
            disk,
            block,
            nonce,
            chain: 0,
            end: 0,
            size,
            synced,
            failed: None,
            index: Index::default(),
        };
        let fresh = size == 0 || (size <= block && log.header().is_err());
        if fresh {
            log.create()?;
        } else {
            log.header()?;
            log.scan()?;
        }
        Ok((log, fresh))
    }

    fn create(&mut self) -> Result<(), StoreError> {
        let block = usize::try_from(self.block).map_err(|error| invalid(error.to_string()))?;
        if block < HEADER_BYTES {
            return Err(invalid(format!(
                "a {block}-byte block cannot hold the gate file header"
            )));
        }
        let mut header = Vec::with_capacity(block);
        header.extend_from_slice(MAGIC);
        header.push(VERSION);
        header.extend_from_slice(&length(block)?);
        header.extend_from_slice(&self.nonce.to_le_bytes());
        let check = xxh64(&header, 0);
        header.extend_from_slice(&check.to_le_bytes());
        header.resize(block, 0);
        self.disk
            .write_at(0, &header, true)
            .map_err(|error| io(&error))?;
        self.size = self.block;
        self.chain = self.nonce;
        self.end = self.block;
        Ok(())
    }

    fn header(&mut self) -> Result<(), StoreError> {
        let mut header = [0; HEADER_BYTES];
        if self.size < HEADER_BYTES as u64 {
            return Err(invalid("the gate file is shorter than its header"));
        }
        self.disk
            .read_at(0, &mut header)
            .map_err(|error| io(&error))?;
        let mut take = Take::new(&header);
        if take.bytes(MAGIC.len())? != MAGIC {
            return Err(invalid("the file is not a nanocode gate file"));
        }
        let version = take.u8()?;
        if version != VERSION {
            return Err(StoreError::UnsupportedFormat {
                component: crate::FAMILY,
                stored: u64::from(version),
                known: u32::from(VERSION),
            });
        }
        let block = take.u32()? as u64;
        let nonce = take.u64()?;
        let at = take.at;
        if take.u64()? != xxh64(&header[..at], 0) || block == 0 {
            return Err(invalid("the gate file header is damaged"));
        }
        self.block = block;
        self.chain = nonce;
        self.end = block;
        Ok(())
    }

    fn window<'w>(
        &self,
        window: &'w mut Window,
        at: u64,
        len: u64,
    ) -> Result<&'w [u8], StoreError> {
        let end = at + len;
        if at < window.at || end > window.at + window.bytes.len() as u64 {
            let run = len.max(self.block * READ_RUN_BLOCKS).min(self.size - at);
            window.bytes.resize(
                usize::try_from(run).map_err(|error| invalid(error.to_string()))?,
                0,
            );
            self.disk
                .read_at(at, &mut window.bytes)
                .map_err(|error| io(&error))?;
            window.at = at;
        }
        let from = usize::try_from(at - window.at).map_err(|error| invalid(error.to_string()))?;
        let to = usize::try_from(end - window.at).map_err(|error| invalid(error.to_string()))?;
        Ok(&window.bytes[from..to])
    }

    fn frame(&self, window: &mut Window, at: u64) -> Result<Option<Frame>, StoreError> {
        let least = (FRAME_HEAD + FRAME_TAIL) as u64;
        if at + least > self.size {
            return Ok(None);
        }
        let head = self.window(window, at, FRAME_HEAD as u64)?;
        let mut take = Take::new(head);
        let len = take.u32()? as u64;
        let Some(tag) = Tag::parse(take.u8()?) else {
            return Ok(None);
        };
        if len < least || at + len > self.size {
            return Ok(None);
        }
        let bytes = self.window(window, at, len)?;
        let split = bytes.len() - FRAME_TAIL;
        let mut tail = Take::new(&bytes[split..]);
        let check = tail.u64()?;
        if !sim::mutated(Mutation::ChainUnchecked) && xxh64(&bytes[..split], self.chain) != check
        {
            return Ok(None);
        }
        Ok(Some(Frame { tag, len, check }))
    }

    fn scan(&mut self) -> Result<(), StoreError> {
        let mut window = Window {
            at: 0,
            bytes: Vec::new(),
        };
        loop {
            let at = self.end;
            let next = round_up(at, self.block);
            let found = match self.frame(&mut window, at)? {
                Some(frame) => Some((at, frame)),
                None if next != at => self.frame(&mut window, next)?.map(|frame| (next, frame)),
                None => None,
            };
            let Some((start, frame)) = found else {
                return Ok(());
            };
            let base = start + FRAME_HEAD as u64;
            let body = self
                .window(&mut window, base, frame.len - (FRAME_HEAD + FRAME_TAIL) as u64)?
                .to_vec();
            self.index.apply(frame.tag, &body, base)?;
            self.chain = frame.check;
            self.end = start + frame.len;
        }
    }

    fn place(&self, len: u64) -> u64 {
        let offset = self.end % self.block;
        if offset == 0 || sim::mutated(Mutation::PaddingSkipped) {
            return self.end;
        }
        let here = (offset + len).div_ceil(self.block);
        let fresh = len.div_ceil(self.block);
        if fresh < here {
            self.end - offset + self.block
        } else {
            self.end
        }
    }

    fn grow(&mut self, need: u64) -> io::Result<()> {
        if need <= self.size {
            return Ok(());
        }
        let step = (self.size / GROWTH_DIVISOR).max(self.block * GROWTH_MIN_BLOCKS);
        let target = round_up(need.max(self.size + step), self.block);
        let run = usize::try_from((self.block * READ_RUN_BLOCKS).min(target - self.size))
            .map_err(io::Error::other)?;
        let zeros = vec![0; run];
        while self.size < target {
            let len = usize::try_from((target - self.size).min(run as u64))
                .map_err(io::Error::other)?;
            self.disk.write_at(self.size, &zeros[..len], false)?;
            self.size += len as u64;
        }
        Ok(())
    }

    fn usable(&self) -> Result<(), StoreError> {
        match &self.failed {
            Some(error) => Err(invalid(format!(
                "the gate file failed a write ({error}); reopen it"
            ))),
            None => Ok(()),
        }
    }

    fn write(&mut self, tag: Tag, parts: &[&[u8]], durable: bool) -> Result<u64, StoreError> {
        self.usable()?;
        let len = FRAME_HEAD + parts.iter().map(|part| part.len()).sum::<usize>() + FRAME_TAIL;
        let mut frame = Vec::with_capacity(len);
        frame.extend_from_slice(&length(len)?);
        frame.push(tag as u8);
        frame.extend_from_slice(&self.nonce.to_le_bytes());
        for part in parts {
            frame.extend_from_slice(part);
        }
        let check = xxh64(&frame, self.chain);
        frame.extend_from_slice(&check.to_le_bytes());
        let at = self.place(len as u64);
        let sync = durable && self.synced && !sim::mutated(Mutation::AckBeforeSync);
        if sync {
            sim::record_synced_write();
        }
        let written = self
            .grow(at + len as u64)
            .and_then(|()| self.disk.write_at(at, &frame, sync));
        if let Err(error) = written {
            self.failed = Some(error.to_string());
            return Err(io(&error));
        }
        self.chain = check;
        self.end = at + len as u64;
        Ok(at + FRAME_HEAD as u64)
    }

    fn read(&self, span: Span) -> Result<Vec<u8>, StoreError> {
        let mut bytes = vec![0; span.len];
        self.disk
            .read_at(span.at, &mut bytes)
            .map_err(|error| io(&error))?;
        Ok(bytes)
    }

    fn commit(&mut self, tag: Tag, parts: &[&[u8]], durable: bool) -> Result<(), StoreError> {
        let body: Vec<u8> = parts.concat();
        let base = self.write(tag, parts, durable)?;
        self.index.apply(tag, &body, base)
    }

    pub(crate) fn claim(&mut self, key: u64, id: &str) -> Result<Head, StoreError> {
        let head = self
            .index
            .owned(key, id)?
            .map_or_else(Head::default, |kept| kept.tip.head);
        let epoch = head.epoch + 1;
        self.commit(
            Tag::Claim,
            &[&key.to_le_bytes(), &epoch.to_le_bytes(), id.as_bytes()],
            false,
        )?;
        Ok(Head { epoch, ..head })
    }

    pub(crate) fn tip(&self, key: u64, id: &str) -> Result<Option<Tip>, StoreError> {
        Ok(self.index.owned(key, id)?.map(|kept| kept.tip))
    }

    pub(crate) fn append(&mut self, append: &Append<'_>) -> Result<Head, GateError> {
        let tip = self
            .index
            .owned(append.key, append.id)
            .map_err(GateError::Backend)?
            .map(|kept| kept.tip)
            .ok_or_else(|| {
                GateError::Backend(StoreError::NotCommitted(
                    "the session was never claimed".to_owned(),
                ))
            })?;
        let head = append.head;
        let fenced = tip.head.epoch != head.epoch
            || tip.head.last != head.last
            || append.seq != head.next()
            || append.epoch != head.epoch;
        if fenced && !sim::mutated(Mutation::FenceUnchecked) {
            return Err(GateError::Fenced { head: tip.head });
        }
        self.usable().map_err(GateError::Backend)?;
        let gate_len = length(append.gate.len()).map_err(GateError::Backend)?;
        let chunks_len = length(append.chunks.len()).map_err(GateError::Backend)?;
        let key = append.key.to_le_bytes();
        let epoch = tip.head.epoch.to_le_bytes();
        let seq = (tip.head.last + 1).to_le_bytes();
        let compaction = [u8::from(append.compaction)];
        let mut parts: Vec<&[u8]> = vec![
            &key,
            &epoch,
            &seq,
            &compaction,
            &gate_len,
            append.gate,
            &chunks_len,
            append.chunks,
        ];
        let mut fresh: Vec<(&Hash, [u8; 4], &[u8])> = Vec::with_capacity(append.uploads.len());
        for (digest, body) in append.uploads {
            if !self.index.templates.contains_key(digest)
                && !fresh.iter().any(|(seen, _, _)| *seen == digest)
            {
                fresh.push((digest, length(body.len()).map_err(GateError::Backend)?, body));
            }
        }
        for (digest, len, body) in &fresh {
            parts.push(digest.as_slice());
            parts.push(len);
            parts.push(body);
        }
        let body: Vec<u8> = parts.concat();
        let base = self
            .write(Tag::Gate, &parts, true)
            .map_err(|_| GateError::Uncertain)?;
        self.index
            .apply(Tag::Gate, &body, base)
            .map_err(GateError::Backend)?;
        Ok(Head {
            epoch: if fenced { head.epoch } else { tip.head.epoch },
            last: tip.head.last + 1,
            root: if append.compaction {
                tip.head.last + 1
            } else {
                tip.head.root
            },
            deferred_base: 0,
        })
    }

    pub(crate) fn live(
        &self,
        key: u64,
        id: &str,
        after: u64,
        tip_only: bool,
    ) -> Result<(Head, Gates), StoreError> {
        let kept = self
            .index
            .owned(key, id)?
            .ok_or_else(|| StoreError::NotCommitted("the session was never claimed".to_owned()))?;
        let head = kept.tip.head;
        let from = if tip_only {
            head.last.max(1)
        } else {
            head.first().max(after.saturating_add(1))
        };
        let mut gates = Vec::new();
        for seq in from..=head.last {
            let stored = kept.gates.get(&seq).ok_or_else(|| {
                invalid(format!(
                    "the live gates end at {} below the head's {}",
                    seq - 1,
                    head.last
                ))
            })?;
            gates.push((seq, self.read(stored.gate)?));
        }
        let head = if tip_only {
            Head {
                root: if head.last > 0 { head.last } else { head.root },
                ..head
            }
        } else {
            head
        };
        Ok((head, gates))
    }

    pub(crate) fn chunks(
        &self,
        key: u64,
        id: &str,
        keys: &[ChunkKey],
    ) -> Result<Vec<Vec<u8>>, StoreError> {
        let missing = || StoreError::NotCommitted("a chunk row is missing".to_owned());
        let kept = self.index.owned(key, id)?.ok_or_else(missing)?;
        let mut packed: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        for chunk in keys {
            if let Entry::Vacant(entry) = packed.entry(chunk.seq) {
                let stored = kept.gates.get(&chunk.seq).ok_or_else(missing)?;
                entry.insert(self.read(stored.chunks)?);
            }
        }
        let mut framed = BTreeMap::new();
        for (seq, bytes) in &packed {
            framed.insert(
                *seq,
                unpack_chunks(bytes).map_err(|error| invalid(error.to_string()))?,
            );
        }
        keys.iter()
            .map(|chunk| {
                let (hash, body) = framed
                    .get(&chunk.seq)
                    .and_then(|frames| frames.get(usize::try_from(chunk.ord).ok()?))
                    .ok_or_else(missing)?;
                if *hash != chunk.hash {
                    return Err(invalid("a chunk row holds another hash"));
                }
                Ok(body.to_vec())
            })
            .collect()
    }

    pub(crate) fn template(&self, digest: &Hash) -> Result<Option<Vec<u8>>, StoreError> {
        self.index
            .templates
            .get(digest)
            .map(|span| self.read(*span))
            .transpose()
    }

    pub(crate) fn put_template(&mut self, digest: &Hash, body: &[u8]) -> Result<(), StoreError> {
        if self.index.templates.contains_key(digest) {
            return Ok(());
        }
        self.commit(Tag::Template, &[digest.as_slice(), body], false)
    }

    pub(crate) fn put_keyed(
        &mut self,
        tag: Tag,
        id: &str,
        body: &[u8],
        durable: bool,
    ) -> Result<(), StoreError> {
        let id_len = length(id.len())?;
        self.commit(tag, &[&id_len, id.as_bytes(), body], durable)
    }

    pub(crate) fn keyed(&self, tag: Tag, id: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let span = match tag {
            Tag::Record => self.index.records.get(id),
            Tag::Snapshot => self.index.snapshots.get(id),
            _ => self.index.cells.get(id),
        };
        span.map(|span| self.read(*span)).transpose()
    }

    pub(crate) fn records(&self) -> Result<Vec<(String, Vec<u8>)>, StoreError> {
        self.index
            .records
            .iter()
            .map(|(id, span)| Ok((id.clone(), self.read(*span)?)))
            .collect()
    }
}
