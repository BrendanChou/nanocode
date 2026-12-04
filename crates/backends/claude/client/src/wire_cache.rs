use std::{
    ops::Range,
    sync::{
        Arc, LazyLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

use nanocode_sync::{Atom, SharedStr, Slot};
use serde::Serialize;
use serde_json::{Value, value::RawValue};

use crate::{
    ClaudeError, ClaudeToolSpec, MessageDigests, MessageLayout, RecordSource, WireMessage,
};

#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireStamp {
    pub list: u64,
    pub edits: u64,
}

pub(crate) struct Encoded<T> {
    value: T,
    pub(crate) raw: Box<RawValue>,
    pub(crate) digest: nanocode_digest::Hash,
    pub(crate) fingerprint: String,
}

type Entries<T> = Atom<Vec<Weak<Encoded<T>>>>;

#[derive(Clone, Default)]
struct Chain {
    at: usize,
    read: nanocode_digest::Blake3,
    sent: nanocode_digest::Blake3,
}

#[derive(Default)]
pub(crate) struct Hashed {
    hashes_from: usize,
    sent_hashes: Vec<[u8; 32]>,
    read_overrides: Vec<(usize, [u8; 32])>,
    checks: Vec<u64>,
    ids: Vec<u64>,
    stamp: Option<WireStamp>,
    pub(crate) read: nanocode_digest::Blake3,
    pub(crate) sent: nanocode_digest::Blake3,
    marks: Vec<Chain>,
}

const NO_WIRE_ID: u64 = u64::MAX;

const SEED_TAG: u8 = 1;

const CHAIN_MARK_EVERY: usize = 256;

const fn pack_id(id: Option<u64>) -> u64 {
    match id {
        Some(id) if id != NO_WIRE_ID => id,
        _ => NO_WIRE_ID,
    }
}

fn known_packed<M: WireMessage>(ids: &[u64], messages: &[M]) -> usize {
    ids.iter()
        .zip(messages)
        .take_while(|(kept, message)| **kept != NO_WIRE_ID && Some(**kept) == message.wire_id())
        .count()
}

fn fingerprint(checks: &[u64]) -> u64 {
    let mut bytes = Vec::with_capacity(checks.len() * 8);
    for check in checks {
        bytes.extend_from_slice(&check.to_le_bytes());
    }
    nanocode_digest::xxh64(&bytes, 0)
}

struct SeedReader<'a>(&'a [u8]);

impl<'a> SeedReader<'a> {
    fn take(&mut self, count: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(count)?;
        self.0 = rest;
        Some(taken)
    }

    fn word(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn hasher(&mut self) -> Option<nanocode_digest::Blake3> {
        let length = usize::try_from(self.word()?).ok()?;
        nanocode_digest::Blake3::from_state(self.take(length)?)
    }
}

fn put_hasher(seed: &mut Vec<u8>, hasher: &nanocode_digest::Blake3) {
    let state = hasher.state();
    seed.extend_from_slice(&(state.len() as u64).to_le_bytes());
    seed.extend_from_slice(&state);
}

impl Hashed {
    pub(crate) const fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    pub(crate) fn known_stamped<M: WireMessage>(
        &self,
        messages: &[M],
        stamp: Option<WireStamp>,
    ) -> usize {
        if stamp.is_some() && self.stamp == stamp && self.ids.len() <= messages.len() {
            return self.ids.len();
        }
        known_packed(&self.ids, messages)
    }

    pub(crate) fn shared(&self, known: usize, fresh: &[MessageDigests]) -> usize {
        if known < self.hashes_from {
            return known;
        }
        known
            + self.sent_hashes[known - self.hashes_from..]
                .iter()
                .zip(fresh)
                .take_while(|(kept, message)| *kept == message.sent.as_bytes())
                .count()
    }

    fn start(&self, shared: usize) -> usize {
        if self.ids.len() <= shared {
            return self.ids.len();
        }
        self.marks
            .iter()
            .rev()
            .find(|mark| mark.at <= shared)
            .map_or(0, |mark| mark.at)
    }

    pub(crate) fn missing(&self, shared: usize, known: usize) -> std::ops::Range<usize> {
        let start = self.start(shared);
        let end = self.hashes_from.min(known);
        start.min(end)..end
    }

    pub(crate) fn resume(
        self,
        shared: usize,
        known: usize,
        ids: impl Iterator<Item = Option<u64>>,
        filled: Vec<MessageDigests>,
        fresh: Vec<MessageDigests>,
        stamp: Option<WireStamp>,
    ) -> Self {
        let missing = self.missing(shared, known);
        assert_eq!(
            filled.len(),
            missing.len(),
            "a resumed chain is given every digest it lacks"
        );
        let start = if self.ids.len() <= shared {
            Chain {
                at: self.ids.len(),
                read: self.read.clone(),
                sent: self.sent.clone(),
            }
        } else {
            self.marks
                .iter()
                .rev()
                .find(|mark| mark.at <= shared)
                .cloned()
                .unwrap_or_default()
        };
        let Self {
            hashes_from,
            mut sent_hashes,
            mut read_overrides,
            mut checks,
            ids: mut kept,
            marks,
            ..
        } = self;
        let mut hashes_from = hashes_from;
        if hashes_from >= known {
            sent_hashes.clear();
            hashes_from = known;
        } else {
            sent_hashes.truncate(known - hashes_from);
        }
        if !missing.is_empty() {
            assert_eq!(
                missing.end, hashes_from,
                "filled digests end where held ones start"
            );
            let mut prefix = Vec::with_capacity(filled.len() + sent_hashes.len());
            for (offset, digest) in filled.iter().enumerate() {
                prefix.push(*digest.sent.as_bytes());
                if digest.marked() {
                    read_overrides.push((missing.start + offset, *digest.read.as_bytes()));
                }
                assert_eq!(
                    checks.get(missing.start + offset),
                    Some(&digest.check),
                    "a filled digest is the message its check names"
                );
            }
            prefix.extend(sent_hashes);
            sent_hashes = prefix;
            hashes_from = missing.start;
            read_overrides.sort_by_key(|&(index, _)| index);
        }
        let override_cut = read_overrides.partition_point(|&(index, _)| index < known);
        read_overrides.truncate(override_cut);
        checks.truncate(known);
        for (offset, digest) in fresh.into_iter().enumerate() {
            let index = known + offset;
            sent_hashes.push(*digest.sent.as_bytes());
            checks.push(digest.check);
            if digest.marked() {
                read_overrides.push((index, *digest.read.as_bytes()));
            }
        }
        kept.truncate(known);
        kept.extend(ids.map(pack_id));
        assert!(
            start.at >= hashes_from,
            "a chain resumes from a point whose later digests it holds"
        );
        let mut marks = marks
            .into_iter()
            .filter(|mark| mark.at < start.at)
            .collect::<Vec<_>>();
        let Chain {
            at,
            mut read,
            mut sent,
        } = start;
        let mut ov = read_overrides.partition_point(|&(index, _)| index < at);
        for (index, sent_hash) in sent_hashes[at - hashes_from..]
            .iter()
            .enumerate()
            .map(|(offset, hash)| (at + offset, hash))
        {
            let mut marked = false;
            let read_hash = if read_overrides.get(ov).is_some_and(|&(idx, _)| idx == index) {
                let hash = &read_overrides[ov].1;
                ov += 1;
                marked = true;
                hash
            } else {
                sent_hash
            };
            if marked || (index > 0 && index % CHAIN_MARK_EVERY == 0) {
                marks.push(Chain {
                    at: index,
                    read: read.clone(),
                    sent: sent.clone(),
                });
            }
            read.update(read_hash);
            sent.update(sent_hash);
        }
        assert_eq!(
            kept.len(),
            checks.len(),
            "a chain checks every message it hashes"
        );
        Self {
            hashes_from,
            sent_hashes,
            read_overrides,
            checks,
            ids: kept,
            stamp,
            read,
            sent,
            marks,
        }
    }

    pub(crate) fn seed(&self, claims_short: bool) -> Option<Vec<u8>> {
        let count = self.ids.len();
        if count == 0 || self.checks.len() != count {
            return None;
        }
        let latest = self
            .marks
            .iter()
            .rev()
            .find(|mark| mark.at % CHAIN_MARK_EVERY == 0);
        let kept = self
            .marks
            .iter()
            .filter(|mark| {
                self.read_overrides
                    .binary_search_by_key(&mark.at, |&(index, _)| index)
                    .is_ok()
                    || latest.is_some_and(|latest| latest.at == mark.at)
            })
            .collect::<Vec<_>>();
        let mut seed = vec![SEED_TAG];
        let claimed = if claims_short { count - 1 } else { count };
        seed.extend_from_slice(&(claimed as u64).to_le_bytes());
        seed.extend_from_slice(&fingerprint(&self.checks).to_le_bytes());
        put_hasher(&mut seed, &self.read);
        put_hasher(&mut seed, &self.sent);
        seed.extend_from_slice(&(kept.len() as u64).to_le_bytes());
        for mark in kept {
            seed.extend_from_slice(&(mark.at as u64).to_le_bytes());
            put_hasher(&mut seed, &mark.read);
            put_hasher(&mut seed, &mark.sent);
        }
        Some(seed)
    }

    pub(crate) fn seeded<M: WireMessage>(
        seed: &[u8],
        verify: bool,
        messages: &[M],
        body: Option<&CachedBody>,
        encode: &dyn Fn(&crate::Message) -> Result<String, ClaudeError>,
    ) -> Result<Option<Self>, ClaudeError> {
        let mut reader = SeedReader(seed);
        let parsed = (|| {
            let [tag] = <[u8; 1]>::try_from(reader.take(1)?).ok()?;
            if tag != SEED_TAG {
                return None;
            }
            let count = usize::try_from(reader.word()?).ok()?;
            let print = reader.word()?;
            let read = reader.hasher()?;
            let sent = reader.hasher()?;
            let marks_len = usize::try_from(reader.word()?).ok()?;
            let mut marks = Vec::new();
            for _ in 0..marks_len {
                let at = usize::try_from(reader.word()?).ok()?;
                let read = reader.hasher()?;
                let sent = reader.hasher()?;
                if at >= count || marks.last().is_some_and(|last: &Chain| last.at >= at) {
                    return None;
                }
                marks.push(Chain { at, read, sent });
            }
            reader
                .0
                .is_empty()
                .then_some((count, print, read, sent, marks))
        })();
        let Some((count, print, read, sent, marks)) = parsed else {
            return Ok(None);
        };
        if count == 0 || count > messages.len() {
            return Ok(None);
        }
        let known = body.map_or(&[][..], |cached| cached.checks.as_slice());
        let known = &known[..known.len().min(count)];
        let mut slices = body.map(|cached| cached.message_slices().skip(known.len()));
        let mut checks = Vec::with_capacity(count);
        checks.extend_from_slice(known);
        for message in &messages[known.len()..count] {
            checks.push(
                match slices.as_mut().and_then(|slices| slices.next().flatten()) {
                    Some(slice) => crate::message_check(slice),
                    None => message.wire_check(encode)?,
                },
            );
        }
        if verify && fingerprint(&checks) != print {
            return Ok(None);
        }
        Ok(Some(Self {
            hashes_from: count,
            sent_hashes: Vec::new(),
            read_overrides: Vec::new(),
            checks,
            ids: messages[..count]
                .iter()
                .map(|message| pack_id(message.wire_id()))
                .collect(),
            stamp: None,
            read,
            sent,
            marks,
        }))
    }
}

#[derive(Default)]
struct Layouts {
    ids: Vec<u64>,
    prefixes: Vec<MessageLayout>,
    stamp: Option<WireStamp>,
}

const CHUNK_TARGET: usize = 1024 * 1024;
static NEXT_SEALED_ID: AtomicU64 = AtomicU64::new(1);

const WIRE_BODY_VERSION: u8 = 1;
const WIRE_BODY_HEAD: usize = 32;
const WIRE_BODY_CHUNK: usize = 24;
const WIRE_BODY_FRAME_LEVEL: i32 = 1;

fn wire_end(end: usize) -> u32 {
    u32::try_from(end).expect("a sealed chunk fits u32")
}

pub struct WireBodySection {
    head: [u8; WIRE_BODY_HEAD],
    table: Vec<u8>,
    ends: Vec<u8>,
    seed: Vec<u8>,
    frames: Vec<Arc<[u8]>>,
    frames_len: u64,
}

impl WireBodySection {
    #[must_use]
    pub fn len(&self) -> u64 {
        (self.head.len() + self.table.len() + self.ends.len() + self.seed.len()) as u64
            + self.frames_len
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.frames_len == 0
    }

    #[must_use]
    pub fn parts(&self) -> [u64; 4] {
        [
            (self.head.len() + self.table.len()) as u64,
            self.ends.len() as u64,
            self.seed.len() as u64,
            self.frames_len,
        ]
    }

    pub fn write_into<E>(&self, write: &mut dyn FnMut(&[u8]) -> Result<(), E>) -> Result<(), E> {
        write(&self.head)?;
        write(&self.table)?;
        write(&self.ends)?;
        write(&self.seed)?;
        for frame in &self.frames {
            write(frame)?;
        }
        Ok(())
    }
}

fn inflate(frame: &[u8], size: usize) -> Option<Vec<u8>> {
    let mut decoder = nanocode_zstd::StreamingDecoder::new(nanocode_zstd::DecoderOptions {
        max_output_size: Some(size),
        single_frame: true,
        ..nanocode_zstd::DecoderOptions::default()
    });
    decoder.push(frame).ok()?;
    decoder.finish().ok()?;
    let plain = decoder.take_output();
    (plain.len() == size).then_some(plain)
}

fn next_sealed_id() -> u64 {
    NEXT_SEALED_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Default)]
pub(crate) struct CachedBody {
    sealed: Vec<(u64, Arc<str>)>,
    frozen: Option<Arc<[(u64, Arc<str>)]>>,

    sealed_counts: Vec<usize>,
    sealed_ends: Vec<u32>,
    frames: Vec<Option<Arc<[u8]>>>,
    sealed_bytes: usize,
    sealed_messages: usize,
    tail: Arc<String>,
    tail_ranges: Vec<Range<usize>>,
    ids: Vec<u64>,
    checks: Vec<u64>,
    stamp: Option<WireStamp>,
}

impl CachedBody {
    pub(crate) fn known_stamped<M: WireMessage>(
        &self,
        messages: &[M],
        stamp: Option<WireStamp>,
    ) -> usize {
        if stamp.is_some() && self.stamp == stamp && self.ids.len() <= messages.len() {
            return self.ids.len();
        }
        known_packed(&self.ids, messages)
    }

    pub(crate) const fn set_stamp(&mut self, stamp: Option<WireStamp>) {
        self.stamp = stamp;
    }

    fn owned_tail(&mut self, keep: usize) -> &mut String {
        if Arc::get_mut(&mut self.tail).is_none() {
            self.tail = Arc::new(self.tail[..keep].to_owned());
        }
        Arc::get_mut(&mut self.tail).expect("a cached body owns its tail once copied")
    }

    pub(crate) fn truncate(&mut self, at: usize) -> usize {
        self.checks.truncate(at);
        if at >= self.ids.len() {
            return self.ids.len();
        }
        if at >= self.sealed_messages {
            let keep_tail = at - self.sealed_messages;
            let keep_bytes = match keep_tail {
                0 => 0,
                kept => self.tail_ranges[kept - 1].end,
            };
            if keep_bytes < self.tail.len() {
                self.owned_tail(keep_bytes).truncate(keep_bytes);
            }
            self.tail_ranges.truncate(keep_tail);
            self.ids.truncate(at);
            return at;
        }
        if let Some(tail) = Arc::get_mut(&mut self.tail) {
            tail.clear();
        } else if !self.tail.is_empty() {
            self.tail = Arc::new(String::new());
        }
        self.tail_ranges.clear();
        while self.sealed_messages > at {
            let (_, chunk) = self
                .sealed
                .pop()
                .expect("sealed count matches sealed chunks");
            let count = self
                .sealed_counts
                .pop()
                .expect("sealed counts match sealed chunks");
            self.sealed_messages -= count;
            self.sealed_ends
                .truncate(self.sealed_ends.len().saturating_sub(count));
            self.frames.pop();
            self.sealed_bytes -= chunk.len() + usize::from(!self.sealed.is_empty());
            self.frozen = None;
        }
        self.ids.truncate(self.sealed_messages);
        self.checks.truncate(self.sealed_messages);
        self.sealed_messages
    }

    fn planted<M: WireMessage>(bytes: &[u8], seed: &[u8], messages: &[M]) -> Option<Self> {
        let word = |at: usize| -> Option<usize> {
            usize::try_from(u32::from_le_bytes(bytes.get(at..at + 4)?.try_into().ok()?)).ok()
        };
        let wide = |at: usize| -> Option<usize> {
            usize::try_from(u64::from_le_bytes(bytes.get(at..at + 8)?.try_into().ok()?)).ok()
        };
        if bytes.first() != Some(&WIRE_BODY_VERSION) {
            return None;
        }
        let chunks = word(4)?;
        let total = word(8)?;
        let lengths_at = WIRE_BODY_HEAD.checked_add(chunks.checked_mul(WIRE_BODY_CHUNK)?)?;
        let seed_at = lengths_at.checked_add(word(12)?)?;
        let frames_at = seed_at.checked_add(word(16)?)?;
        if frames_at.checked_add(wide(20)?)? != bytes.len()
            || bytes.get(seed_at..frames_at)? != seed
        {
            return None;
        }
        let lengths = inflate(&bytes[lengths_at..seed_at], total.checked_mul(4)?)?;
        let mut body = Self::default();
        for chunk in 0..chunks {
            let entry = WIRE_BODY_HEAD + chunk * WIRE_BODY_CHUNK;
            let first = word(entry + 16)?;
            let count = word(entry + 20)?;
            if first != body.sealed_messages || count == 0 {
                return None;
            }
            if first + count > messages.len() {
                break;
            }
            let frame_at = frames_at.checked_add(wide(entry)?)?;
            let frame = bytes.get(frame_at..frame_at.checked_add(word(entry + 8)?)?)?;
            let plain: Arc<str> =
                Arc::from(String::from_utf8(inflate(frame, word(entry + 12)?)?).ok()?);
            let mut ranges = Vec::with_capacity(count);
            let mut end = 0;
            for length in lengths
                .get(first * 4..(first + count) * 4)?
                .as_chunks::<4>()
                .0
            {
                let start = match ranges.is_empty() {
                    true => 0,
                    false if plain.as_bytes().get(end) == Some(&b',') => end + 1,
                    false => return None,
                };
                end = start.checked_add(usize::try_from(u32::from_le_bytes(*length)).ok()?)?;
                ranges.push(start..end);
            }
            if end != plain.len() {
                return None;
            }
            for range in &ranges {
                body.sealed_ends.push(u32::try_from(range.end).ok()?);
                body.checks
                    .push(crate::message_check(plain.get(range.clone())?));
            }
            for (offset, range) in ranges.into_iter().enumerate() {
                if let Some(slice) = SharedStr::slice(Arc::clone(&plain), range) {
                    messages[first + offset].adopt_wire(slice);
                }
            }
            if !body.sealed.is_empty() {
                body.sealed_bytes += 1;
            }
            body.sealed_bytes += plain.len();
            body.sealed_messages += count;
            body.sealed_counts.push(count);
            body.frames.push(Some(Arc::from(frame)));
            body.ids.extend(
                messages[first..first + count]
                    .iter()
                    .map(|message| pack_id(message.wire_id())),
            );
            body.sealed.push((next_sealed_id(), plain));
        }
        (!body.sealed.is_empty()).then_some(body)
    }

    pub(crate) fn try_adopt_chunk<M: WireMessage>(&mut self, messages: &[M], at: usize) -> usize {
        if !self.tail.is_empty() {
            return 0;
        }
        let Some(first) = messages.get(at).and_then(WireMessage::shared_wire) else {
            return 0;
        };
        if first.range().start != 0 {
            return 0;
        }
        let owner = first.owner();
        if owner.is_empty() {
            return 0;
        }
        let mut end = first.range().end;
        let mut count = 1;
        let mut ends = vec![wire_end(end)];
        while end < owner.len() {
            if owner.as_bytes().get(end) != Some(&b',') {
                return 0;
            }
            let Some(next) = messages.get(at + count).and_then(WireMessage::shared_wire) else {
                return 0;
            };
            if !Arc::ptr_eq(next.owner(), owner) || next.range().start != end + 1 {
                return 0;
            }
            end = next.range().end;
            ends.push(wire_end(end));
            count += 1;
        }
        if end != owner.len() || (count == 1 && owner.len() < CHUNK_TARGET) {
            return 0;
        }
        if !self.sealed.is_empty() {
            self.sealed_bytes += 1;
        }
        self.sealed_bytes += owner.len();
        self.sealed_messages += count;
        self.sealed.push((next_sealed_id(), Arc::clone(owner)));
        self.frozen = None;
        self.sealed_counts.push(count);
        self.sealed_ends.extend(ends);
        self.frames.push(None);
        self.ids.extend(
            messages[at..at + count]
                .iter()
                .map(|m| pack_id(m.wire_id())),
        );
        count
    }

    fn message_slices(&self) -> impl Iterator<Item = Option<&str>> + '_ {
        let mut base = 0;
        self.sealed
            .iter()
            .zip(&self.sealed_counts)
            .flat_map(move |((_, chunk), &count)| {
                let ends = self.sealed_ends.get(base..base + count).unwrap_or_default();
                base += count;
                let mut start = 0;
                ends.iter().map(move |&end| {
                    let end = end as usize;
                    let slice = chunk.get(start..end);
                    start = end + 1;
                    slice
                })
            })
            .chain(
                self.tail_ranges
                    .iter()
                    .map(|range| self.tail.get(range.clone())),
            )
    }

    pub(crate) fn try_adopt_cold_run<M: WireMessage>(
        &mut self,
        messages: &[M],
        at: usize,
    ) -> usize {
        let length = self.tail.len();
        let mut ranges = Vec::new();
        let added = {
            let tail = self.owned_tail(length);
            M::append_cold_run(messages, at, tail, &mut ranges)
        };
        if added == 0 {
            return 0;
        }
        if self.checks.len() == self.ids.len() {
            self.checks.extend(
                ranges
                    .iter()
                    .map(|range| crate::message_check(&self.tail[range.clone()])),
            );
        }
        self.tail_ranges.extend(ranges);
        self.ids.extend(
            messages[at..at + added]
                .iter()
                .map(|m| pack_id(m.wire_id())),
        );
        if self.tail.len() >= CHUNK_TARGET {
            self.seal_tail(messages);
        }
        added
    }

    pub(crate) fn append<M: WireMessage>(&mut self, json: &str, id: Option<u64>, messages: &[M]) {
        let length = self.tail.len();
        let tail = self.owned_tail(length);
        if !tail.is_empty() {
            tail.push(',');
        }
        let start = tail.len();
        tail.push_str(json);
        let end = tail.len();
        self.tail_ranges.push(start..end);
        self.ids.push(pack_id(id));
        if self.tail.len() >= CHUNK_TARGET {
            self.seal_tail(messages);
        }
    }

    fn seal_tail<M: WireMessage>(&mut self, messages: &[M]) {
        let chunk: Arc<str> = if let Some(tail) = Arc::get_mut(&mut self.tail) {
            Arc::from(std::mem::take(tail))
        } else {
            let chunk = Arc::from(self.tail.as_str());
            self.tail = Arc::new(String::new());
            chunk
        };
        let count = self.tail_ranges.len();
        let chunk_start = self.sealed_messages;
        self.sealed_ends
            .extend(self.tail_ranges.iter().map(|range| wire_end(range.end)));
        self.frames.push(None);
        for (offset, range) in self.tail_ranges.drain(..).enumerate() {
            if let Some(slice) = SharedStr::slice(Arc::clone(&chunk), range) {
                messages[chunk_start + offset].adopt_wire(slice);
            }
        }
        if !self.sealed.is_empty() {
            self.sealed_bytes += 1;
        }
        self.sealed_bytes += chunk.len();
        self.sealed_messages += count;
        self.sealed.push((next_sealed_id(), chunk));
        self.frozen = None;
        self.sealed_counts.push(count);
    }

    fn wire_body(&mut self, seed: Vec<u8>) -> Option<WireBodySection> {
        let has_tail = !self.tail.is_empty() && !self.tail_ranges.is_empty();
        if self.sealed.is_empty() && !has_tail {
            return None;
        }
        let chunk_count = self.sealed.len() + usize::from(has_tail);
        let mut table = Vec::with_capacity(chunk_count * WIRE_BODY_CHUNK);
        let mut frames = Vec::with_capacity(chunk_count);
        let mut frames_len: u64 = 0;
        let mut first: u32 = 0;
        for (((_, chunk), held), &count) in self
            .sealed
            .iter()
            .zip(self.frames.iter_mut())
            .zip(&self.sealed_counts)
        {
            let frame = match held {
                Some(frame) => Arc::clone(frame),
                None => {
                    let frame: Arc<[u8]> =
                        nanocode_zstd::compress(chunk.as_bytes(), WIRE_BODY_FRAME_LEVEL)
                            .ok()?
                            .into();
                    *held = Some(Arc::clone(&frame));
                    frame
                }
            };
            let count = u32::try_from(count).ok()?;
            table.extend_from_slice(&frames_len.to_le_bytes());
            table.extend_from_slice(&u32::try_from(frame.len()).ok()?.to_le_bytes());
            table.extend_from_slice(&u32::try_from(chunk.len()).ok()?.to_le_bytes());
            table.extend_from_slice(&first.to_le_bytes());
            table.extend_from_slice(&count.to_le_bytes());
            frames_len += frame.len() as u64;
            first += count;
            frames.push(frame);
        }
        if has_tail {
            let frame: Arc<[u8]> =
                nanocode_zstd::compress(self.tail.as_bytes(), WIRE_BODY_FRAME_LEVEL)
                    .ok()?
                    .into();
            let count = u32::try_from(self.tail_ranges.len()).ok()?;
            table.extend_from_slice(&frames_len.to_le_bytes());
            table.extend_from_slice(&u32::try_from(frame.len()).ok()?.to_le_bytes());
            table.extend_from_slice(&u32::try_from(self.tail.len()).ok()?.to_le_bytes());
            table.extend_from_slice(&first.to_le_bytes());
            table.extend_from_slice(&count.to_le_bytes());
            frames_len += frame.len() as u64;
            first += count;
            frames.push(frame);
        }
        let mut ends = Vec::with_capacity((self.sealed_ends.len() + self.tail_ranges.len()) * 4);
        let mut start = 0;
        let mut chunk_ends = self.sealed_counts.iter().scan(0, |at, &count| {
            *at += count;
            Some(*at)
        });
        let mut chunk_end = chunk_ends.next();
        for (at, &end) in self.sealed_ends.iter().enumerate() {
            ends.extend_from_slice(&(end - start).to_le_bytes());
            start = end + 1;
            if chunk_end == Some(at + 1) {
                start = 0;
                chunk_end = chunk_ends.next();
            }
        }
        if has_tail {
            for range in &self.tail_ranges {
                ends.extend_from_slice(&u32::try_from(range.end - range.start).ok()?.to_le_bytes());
            }
        }
        let ends = nanocode_zstd::compress(&ends, WIRE_BODY_FRAME_LEVEL).ok()?;
        let mut head = [0_u8; WIRE_BODY_HEAD];
        head[0] = WIRE_BODY_VERSION;
        head[4..8].copy_from_slice(&u32::try_from(chunk_count).ok()?.to_le_bytes());
        head[8..12].copy_from_slice(&first.to_le_bytes());
        head[12..16].copy_from_slice(&u32::try_from(ends.len()).ok()?.to_le_bytes());
        head[16..20].copy_from_slice(&u32::try_from(seed.len()).ok()?.to_le_bytes());
        head[20..28].copy_from_slice(&frames_len.to_le_bytes());
        Some(WireBodySection {
            head,
            table,
            ends,
            seed,
            frames,
            frames_len,
        })
    }

    pub(crate) fn len(&self) -> usize {
        match (self.sealed.is_empty(), self.tail.is_empty()) {
            (true, _) => self.tail.len(),
            (false, true) => self.sealed_bytes,
            (false, false) => self.sealed_bytes + 1 + self.tail.len(),
        }
    }

    pub(crate) fn snapshot(&mut self) -> (Arc<[(u64, Arc<str>)]>, Arc<String>, usize) {
        let sealed = self
            .frozen
            .get_or_insert_with(|| Arc::from(self.sealed.as_slice()))
            .clone();
        (sealed, Arc::clone(&self.tail), self.len())
    }

    pub(crate) fn push_into(&self, out: &mut String) {
        for (index, (_, chunk)) in self.sealed.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(chunk);
        }
        if !self.tail.is_empty() {
            if !self.sealed.is_empty() {
                out.push(',');
            }
            out.push_str(&self.tail);
        }
    }
}

#[derive(Default)]
pub struct ClearingCache {
    ids: Vec<u64>,
    entries: Vec<(usize, usize, u64)>,
    tokens: Vec<u64>,
    stamp: Option<WireStamp>,
    policy: Option<(usize, u64)>,
    computed_len: usize,
    previous: Option<usize>,
    cleared: usize,
    pending: u64,
}

impl ClearingCache {
    pub fn known<M: WireMessage>(&self, messages: &[M]) -> usize {
        self.known_stamped(messages, None)
    }

    pub fn known_stamped<M: WireMessage>(&self, messages: &[M], stamp: Option<WireStamp>) -> usize {
        if stamp.is_some() && self.stamp == stamp && self.ids.len() <= messages.len() {
            return self.ids.len();
        }
        known_packed(&self.ids, messages)
    }

    pub const fn set_stamp(&mut self, stamp: Option<WireStamp>) {
        self.stamp = stamp;
    }

    pub fn truncate(&mut self, at: usize) {
        self.ids.truncate(at);
        let kept = self
            .entries
            .partition_point(|&(message, _, _)| message < at);
        self.entries.truncate(kept);
        self.tokens.truncate(kept);
        if kept < self.computed_len {
            self.computed_len = 0;
            self.previous = None;
            self.cleared = 0;
            self.pending = 0;
        }
        assert_eq!(self.entries.len(), self.tokens.len());
    }

    pub fn push(&mut self, id: Option<u64>, new_entries: &[(usize, usize, u64)]) {
        self.ids.push(pack_id(id));
        for &entry in new_entries {
            self.tokens.push(entry.2);
            self.entries.push(entry);
        }
    }

    pub fn set_id(&mut self, index: usize, id: Option<u64>) {
        self.ids[index] = pack_id(id);
    }

    pub fn entries(&self) -> &[(usize, usize, u64)] {
        &self.entries
    }

    pub fn tokens(&self) -> &[u64] {
        &self.tokens
    }

    pub fn cleared_through(
        &mut self,
        policy: Option<(usize, u64)>,
        default_keep: usize,
        default_at_least: u64,
    ) -> (Option<usize>, usize) {
        let effective = Some(policy.unwrap_or((default_keep, default_at_least)));
        if self.policy != effective {
            self.policy = effective;
            self.computed_len = 0;
            self.previous = None;
            self.cleared = 0;
            self.pending = 0;
        }
        let (keep, at_least_tokens) = effective.expect("effective policy is set");
        let start = self.computed_len.max(keep) + 1;
        for seen in start..=self.tokens.len() {
            self.pending += self.tokens[seen - keep - 1];
            if self.pending >= at_least_tokens {
                self.previous = Some(self.cleared);
                self.cleared = seen - keep;
                self.pending = 0;
            }
        }
        self.computed_len = self.tokens.len();
        (self.previous, self.cleared)
    }
}

#[derive(Default)]
pub struct ImageCache {
    ids: Vec<u64>,
    non_zero: Vec<(usize, u32)>,
    total: usize,
    stamp: Option<WireStamp>,
}

impl ImageCache {
    pub fn known<M: WireMessage>(&self, messages: &[M]) -> usize {
        self.known_stamped(messages, None)
    }

    pub fn known_stamped<M: WireMessage>(&self, messages: &[M], stamp: Option<WireStamp>) -> usize {
        if stamp.is_some() && self.stamp == stamp && self.ids.len() <= messages.len() {
            return self.ids.len();
        }
        known_packed(&self.ids, messages)
    }

    pub const fn set_stamp(&mut self, stamp: Option<WireStamp>) {
        self.stamp = stamp;
    }

    pub fn truncate(&mut self, at: usize) {
        let kept = self.non_zero.partition_point(|&(message, _)| message < at);
        let removed: usize = self.non_zero[kept..]
            .iter()
            .map(|&(_, count)| count as usize)
            .sum();
        self.total -= removed;
        self.ids.truncate(at);
        self.non_zero.truncate(kept);
    }

    pub fn push(&mut self, id: Option<u64>, count: usize) {
        let index = self.ids.len();
        self.ids.push(pack_id(id));
        if count > 0 {
            self.non_zero
                .push((index, u32::try_from(count).unwrap_or(u32::MAX)));
            self.total += count;
        }
    }

    pub fn last_non_zero(&self) -> usize {
        self.non_zero.last().map_or(0, |&(_, count)| count as usize)
    }

    pub fn holder(&self, skipped: usize) -> Option<usize> {
        let mut seen = 0;
        self.non_zero.iter().find_map(|&(message, count)| {
            seen += count as usize;
            (seen > skipped).then_some(message)
        })
    }

    pub fn count_at(&self, index: usize) -> usize {
        self.non_zero
            .binary_search_by_key(&index, |&(message, _)| message)
            .map_or(0, |at| self.non_zero[at].1 as usize)
    }

    pub fn total(&self) -> usize {
        self.total
    }
}

#[derive(Default)]
pub struct WireCache {
    tools: Atom<Option<Arc<Encoded<Vec<ClaudeToolSpec>>>>>,
    system: Atom<Option<Arc<Encoded<Arc<Value>>>>>,
    hashed: Slot<Hashed>,
    seed: Slot<(Arc<[u8]>, bool)>,
    planted: Slot<Arc<[u8]>>,
    seeded: Slot<(Arc<[u8]>, usize)>,
    layouts: Slot<Layouts>,
    planning: std::sync::OnceLock<Option<Arc<dyn RecordSource>>>,
    body: Slot<CachedBody>,
    clearing: Slot<ClearingCache>,
    images: Slot<ImageCache>,
}

impl std::fmt::Debug for WireCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("WireCache").finish_non_exhaustive()
    }
}

impl WireCache {
    #[doc(hidden)]
    pub fn plan_bodies(&self, source: Option<Arc<dyn RecordSource>>) {
        let set = self.planning.set(source).is_ok();
        assert!(set, "a wire cache starts planning bodies once");
        assert!(self.plans(), "a planning wire cache plans");
    }

    pub fn fresh_empty(&self) -> Self {
        let fresh = Self::default();
        if let Some(source) = self.planning.get() {
            fresh.plan_bodies(source.clone());
        }
        fresh
    }

    pub(crate) fn plans(&self) -> bool {
        self.planning.get().is_some()
    }

    pub(crate) fn record_source(&self) -> Option<Arc<dyn RecordSource>> {
        self.planning.get().cloned().flatten()
    }

    pub fn layout<M: WireMessage>(&self, messages: &[M]) -> MessageLayout {
        self.layout_stamped(messages, None)
    }

    pub fn layout_stamped<M: WireMessage>(
        &self,
        messages: &[M],
        stamp: Option<WireStamp>,
    ) -> MessageLayout {
        let mut layouts = self.layouts.take().unwrap_or_default();
        let known =
            if stamp.is_some() && layouts.stamp == stamp && layouts.ids.len() <= messages.len() {
                layouts.ids.len()
            } else {
                known_packed(&layouts.ids, messages)
            };
        layouts.ids.truncate(known);
        layouts.prefixes.truncate(known);
        let mut layout = layouts.prefixes.last().copied().unwrap_or_default();
        for message in &messages[known..] {
            layout = layout.then(message.layout());
            layouts.ids.push(pack_id(message.wire_id()));
            layouts.prefixes.push(layout);
        }
        layouts.stamp = stamp;
        self.layouts.put(layouts);
        layout
    }

    /// A digest chain a restored session's last request left, which the first request adopts
    /// once the messages it covers fingerprint the same.
    pub fn plant_seed(&self, seed: Arc<[u8]>, verify: bool) {
        self.seed.put((seed, verify));
    }

    pub fn plant_wire_body(&self, body: Arc<[u8]>) {
        self.planted.put(body);
    }

    pub(crate) fn planted_body<M: WireMessage>(&self, messages: &[M]) -> Option<CachedBody> {
        let body = self.planted.take()?;
        let (seed, count) = self.seeded.take()?;
        CachedBody::planted(&body, &seed, messages.get(..count)?)
    }

    pub fn harvest_wire_body(&self, claims_short: bool) -> Option<WireBodySection> {
        let seed = self.harvest_seed(claims_short)?;
        let mut body = self.body.take()?;
        let section = body.wire_body(seed);
        self.body.put(body);
        section
    }

    pub fn harvest_seed(&self, claims_short: bool) -> Option<Vec<u8>> {
        let hashed = self.hashed.take()?;
        let seed = hashed.seed(claims_short);
        self.hashed.put(hashed);
        seed
    }

    pub(crate) fn planted_body_for_seed<M: WireMessage>(
        &self,
        messages: &[M],
    ) -> Option<CachedBody> {
        let bytes = self.planted.take()?;
        let (seed, verify) = self.seed.take()?;
        let body = if verify {
            CachedBody::planted(&bytes, &seed, messages)
        } else {
            None
        };
        self.seed.put((seed, verify));
        body
    }

    pub(crate) fn seeded_hashed<M: WireMessage>(
        &self,
        messages: &[M],
        encode: &dyn Fn(&crate::Message) -> Result<String, ClaudeError>,
    ) -> Result<Hashed, ClaudeError> {
        self.seeded_hashed_with_body(messages, None, encode)
    }

    pub(crate) fn seeded_hashed_with_body<M: WireMessage>(
        &self,
        messages: &[M],
        body: Option<&CachedBody>,
        encode: &dyn Fn(&crate::Message) -> Result<String, ClaudeError>,
    ) -> Result<Hashed, ClaudeError> {
        let previous = self.hashed.take().unwrap_or_default();
        let Some((seed, verify)) = self.seed.take() else {
            return Ok(previous);
        };
        if !previous.is_empty() {
            return Ok(previous);
        }
        let Some(seeded) = Hashed::seeded(&seed, verify, messages, body, encode)? else {
            return Ok(previous);
        };
        if verify {
            self.seeded.put((seed, seeded.ids.len()));
        }
        Ok(seeded)
    }

    pub(crate) fn keep_hashed(&self, hashed: Hashed) {
        self.hashed.put(hashed);
    }

    pub(crate) fn tools(
        &self,
        tools: &[ClaudeToolSpec],
    ) -> Result<Arc<Encoded<Vec<ClaudeToolSpec>>>, ClaudeError> {
        static LIVE: LazyLock<Entries<Vec<ClaudeToolSpec>>> = LazyLock::new(Atom::default);
        remembered(
            &self.tools,
            &LIVE,
            tools,
            |value| value.as_slice() == tools,
            || tools.to_vec(),
        )
    }

    pub(crate) fn system(
        &self,
        system: &Arc<Value>,
    ) -> Result<Arc<Encoded<Arc<Value>>>, ClaudeError> {
        static LIVE: LazyLock<Entries<Arc<Value>>> = LazyLock::new(Atom::default);
        remembered(
            &self.system,
            &LIVE,
            &**system,
            |value| Arc::ptr_eq(value, system) || value == system,
            || Arc::clone(system),
        )
    }

    pub(crate) fn body(&self) -> Option<CachedBody> {
        self.body.take()
    }

    pub(crate) fn keep_body(&self, body: CachedBody) {
        self.body.put(body);
    }

    pub fn clearing(&self) -> Option<ClearingCache> {
        self.clearing.take()
    }

    pub fn keep_clearing(&self, cache: ClearingCache) {
        self.clearing.put(cache);
    }

    pub fn images_cache(&self) -> Option<ImageCache> {
        self.images.take()
    }

    pub fn keep_images(&self, cache: ImageCache) {
        self.images.put(cache);
    }

    pub fn tools_fingerprint(&self, tools: &[ClaudeToolSpec]) -> Result<String, ClaudeError> {
        Ok(self.tools(tools)?.fingerprint.clone())
    }

    pub fn system_fingerprint(&self, system: Option<&Arc<Value>>) -> Result<String, ClaudeError> {
        match system {
            Some(system) => Ok(self.system(system)?.fingerprint.clone()),
            None => Ok(crate::fingerprint(&None::<&Value>)),
        }
    }
}

fn remembered<T, Q: Serialize + ?Sized>(
    last: &Atom<Option<Arc<Encoded<T>>>>,
    live: &Entries<T>,
    value: &Q,
    equal: impl Fn(&T) -> bool,
    owned: impl FnOnce() -> T,
) -> Result<Arc<Encoded<T>>, ClaudeError> {
    if let Some(entry) = last.read(|last| {
        last.as_ref()
            .filter(|entry| equal(&entry.value))
            .map(Arc::clone)
    }) {
        return Ok(entry);
    }
    let found = live.read(|entries| {
        entries
            .iter()
            .filter_map(Weak::upgrade)
            .find(|entry| equal(&entry.value))
    });
    let entry = match found {
        Some(entry) => entry,
        None => {
            let raw = serde_json::value::to_raw_value(value)?;
            let entry = Arc::new(Encoded {
                digest: nanocode_digest::blake3(raw.get().as_bytes()),
                fingerprint: crate::fingerprint_bytes(raw.get().as_bytes()),
                raw,
                value: owned(),
            });
            let weak = Arc::downgrade(&entry);
            live.update(|entries| {
                entries.retain(|entry| entry.strong_count() > 0);
                entries.push(Weak::clone(&weak));
            });
            entry
        }
    };
    last.update(|last| *last = Some(Arc::clone(&entry)));
    Ok(entry)
}
