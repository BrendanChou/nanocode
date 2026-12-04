//! The live context in a sectioned fold snapshot (version 7): its state (tally, tool table,
//! sizes, the cold gates' metadata and the gates after the last settle) inside the snapshot head,
//! its cold gates as they sit in memory (the segment frames copied, not compressed again), and
//! its indexes (seen client ids, whole-content entries, chunk hashes and keys) as sorted fixed
//! records. A reopen restores all three without decoding a cold gate, and applies only the gates
//! after the last settle.

use std::collections::{HashMap, HashSet};

use super::{Cold, ColdGate, Gates, LiveContext, LiveError, Segment, Tally};
use crate::content::{At, ContentIndex};
use crate::dictionary::{self, Level};
use crate::store::{ChunkKey, Head};
use crate::wire::{
    ClientId, HASH_BYTES, Hash, Header, ID_BYTES, Kind, Outcome, WireError, kept_gates_each,
    put_kept_gate, put_kept_header,
};

const STATE_VERSION: u8 = 1;
const COLD_VERSION: u8 = 1;
const INDEX_VERSION: u8 = 1;
const COLD_HEAD: usize = 24;
const SEGMENT_RECORD: usize = 24;
const GATE_RECORD: usize = 24;
const INDEX_HEAD: usize = 24;
const WHOLE_RECORD: usize = HASH_BYTES + 16;
const KEY_RECORD: usize = HASH_BYTES + 16;

/// The live context's three parts in a sectioned snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LiveSections {
    /// Kept inside the snapshot head's stream, after the fold state.
    pub state: Vec<u8>,
    /// The gate log cold section.
    pub cold: Vec<u8>,
    /// The gate log index section.
    pub index: Vec<u8>,
}

struct Fixed<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Fixed<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], WireError> {
        let end = self.at.checked_add(len).ok_or(WireError::Truncated)?;
        let taken = self.bytes.get(self.at..end).ok_or(WireError::Truncated)?;
        self.at = end;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        let mut array = [0; N];
        array.copy_from_slice(self.take(N)?);
        Ok(array)
    }

    fn u8(&mut self) -> Result<u8, WireError> {
        Ok(self.array::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32, WireError> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64, WireError> {
        self.array().map(u64::from_le_bytes)
    }

    fn count(&mut self, each: usize) -> Result<usize, WireError> {
        let count = self.u32()? as usize;
        if count.saturating_mul(each) > self.rest() {
            return Err(WireError::Truncated);
        }
        Ok(count)
    }

    fn flag(&mut self) -> Result<bool, WireError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            byte => Err(WireError::Tag {
                what: "live state flag",
                byte,
            }),
        }
    }

    fn text(&mut self) -> Result<String, WireError> {
        let len = self.u32()? as usize;
        String::from_utf8(self.take(len)?.to_vec()).map_err(|_| WireError::Utf8)
    }

    fn names(&mut self) -> Result<Vec<String>, WireError> {
        let count = self.count(4)?;
        (0..count).map(|_| self.text()).collect()
    }

    const fn rest(&self) -> usize {
        self.bytes.len() - self.at
    }

    const fn end(&self) -> Result<(), WireError> {
        match self.rest() {
            0 => Ok(()),
            rest => Err(WireError::Trailing(rest)),
        }
    }
}

fn put_u32(out: &mut Vec<u8>, value: usize) {
    out.extend_from_slice(
        &u32::try_from(value)
            .expect("a live snapshot count fits u32")
            .to_le_bytes(),
    );
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    put_u32(out, text.len());
    out.extend_from_slice(text.as_bytes());
}

fn put_names(out: &mut Vec<u8>, names: &[String]) {
    put_u32(out, names.len());
    for name in names {
        put_text(out, name);
    }
}

fn put_runs(out: &mut Vec<u8>, runs: &[(usize, u64)], below: usize) {
    let kept: Vec<_> = runs.iter().filter(|(at, _)| *at < below).collect();
    put_u32(out, kept.len());
    for (at, value) in kept {
        put_u32(out, *at);
        put_u64(out, *value);
    }
}

fn read_runs(fixed: &mut Fixed<'_>, below: usize) -> Result<Vec<(usize, u64)>, WireError> {
    let count = fixed.count(12)?;
    let mut runs: Vec<(usize, u64)> = Vec::with_capacity(count);
    for _ in 0..count {
        let at = fixed.u32()? as usize;
        let value = fixed.u64()?;
        let first = runs.is_empty();
        if (first && at != 0)
            || (!first && runs.last().is_some_and(|(last, _)| *last >= at))
            || at >= below
        {
            return Err(WireError::Tag {
                what: "live gate run",
                byte: 0,
            });
        }
        runs.push((at, value));
    }
    if below > 0 && runs.is_empty() {
        return Err(WireError::Truncated);
    }
    Ok(runs)
}

impl LiveContext {
    /// The live context's parts for a sectioned snapshot, or None when it can't be kept (its
    /// gates logged a tool table other than the one it indexes), as kept_fits decides.
    #[must_use]
    pub fn sections(&self) -> Option<LiveSections> {
        if !self.kept_fits() {
            return None;
        }
        let cold_gates = self.cold.gates.len();
        let mut state = Vec::with_capacity(256);
        state.push(STATE_VERSION);
        let tally = &self.tally;
        put_u64(&mut state, tally.turn_entries as u64);
        put_u64(&mut state, tally.summaries as u64);
        match tally.last_close {
            None => state.push(0),
            Some((at, outcome)) => {
                state.push(1);
                put_u64(&mut state, at as u64);
                state.push(outcome.byte());
            }
        }
        put_u32(&mut state, tally.templates.len());
        for template in &tally.templates {
            state.extend_from_slice(template);
        }
        put_u32(&mut state, tally.logged.len());
        for logged in &tally.logged {
            put_names(&mut state, logged);
        }
        state.push(u8::from(tally.unordered));
        put_u64(&mut state, tally.tool_bound);
        match &self.template {
            None => state.push(0),
            Some(template) => {
                state.push(1);
                state.extend_from_slice(template);
            }
        }
        match &self.tools {
            None => state.push(0),
            Some(tools) => {
                state.push(1);
                put_names(&mut state, tools);
            }
        }
        put_u64(&mut state, self.resident as u64);
        put_u64(&mut state, self.stored);
        let gates = &self.gates;
        put_u64(&mut state, gates.first);
        put_u32(&mut state, cold_gates);
        state.extend(gates.kinds[..cold_gates].iter().map(|kind| kind.byte()));
        put_runs(&mut state, &gates.epochs, cold_gates);
        put_runs(&mut state, &gates.turns, cold_gates);
        let compressed: Vec<_> = gates
            .compressed
            .iter()
            .filter(|(at, _)| *at < cold_gates)
            .collect();
        put_u32(&mut state, compressed.len());
        for (at, value) in compressed {
            put_u32(&mut state, *at);
            match value {
                None => {
                    state.push(0);
                    put_u64(&mut state, 0);
                }
                Some(value) => {
                    state.push(1);
                    put_u64(&mut state, *value);
                }
            }
        }
        match gates
            .compaction
            .filter(|seq| *seq < gates.first + cold_gates as u64)
        {
            None => state.push(0),
            Some(seq) => {
                state.push(1);
                put_u64(&mut state, seq);
            }
        }
        put_u64(&mut state, self.cold.entries as u64);
        put_u64(&mut state, self.cold.bytes as u64);
        let mut kept = Vec::new();
        put_kept_header(&mut kept, self.indexed.as_deref());
        let (mut body, mut scratch) = (Vec::new(), Vec::new());
        let mut rest = self.entries.as_slice();
        for gate in self.gates.iter().skip(cold_gates) {
            let count = rest
                .iter()
                .take_while(|live| live.at.seq == gate.seq)
                .count();
            let (entries, after) = rest.split_at(count);
            rest = after;
            let header = Header {
                kind: gate.kind,
                epoch: gate.epoch,
                seq: gate.seq,
                turn: gate.turn,
            };
            put_kept_gate(
                &mut kept,
                &mut body,
                &mut scratch,
                &header,
                gate.compressed,
                entries.iter().map(|live| &live.entry),
            );
        }
        assert!(rest.is_empty(), "a kept live context writes every entry");
        put_u64(&mut state, kept.len() as u64);
        state.extend_from_slice(&kept);
        Some(LiveSections {
            state,
            cold: self.cold.section(),
            index: self.index_section(),
        })
    }

    fn index_section(&self) -> Vec<u8> {
        let mut seen: Vec<ClientId> = self.seen.iter().copied().collect();
        seen.sort_unstable();
        let whole = self.index.whole_sorted();
        let chunks = self.index.chunks_sorted();
        let mut keys: Vec<ChunkKey> = self.chunks.values().copied().collect();
        keys.sort_unstable_by_key(|key| key.hash);
        let mut out = Vec::with_capacity(
            INDEX_HEAD
                + seen.len() * ID_BYTES
                + whole.len() * WHOLE_RECORD
                + chunks.len() * HASH_BYTES
                + keys.len() * KEY_RECORD,
        );
        out.extend_from_slice(&[INDEX_VERSION, 0, 0, 0]);
        put_u32(&mut out, seen.len());
        put_u32(&mut out, whole.len());
        put_u32(&mut out, chunks.len());
        put_u32(&mut out, keys.len());
        put_u32(&mut out, 0);
        for id in &seen {
            out.extend_from_slice(id);
        }
        for (hash, at) in &whole {
            out.extend_from_slice(hash);
            put_u64(&mut out, at.seq);
            put_u64(&mut out, at.entry);
        }
        for hash in &chunks {
            out.extend_from_slice(hash);
        }
        for key in &keys {
            out.extend_from_slice(&key.hash);
            put_u64(&mut out, key.seq);
            out.extend_from_slice(&key.ord.to_le_bytes());
            put_u32(&mut out, 0);
        }
        out
    }

    /// Restores a live context from a sectioned snapshot's parts: the cold gates and indexes as
    /// they were kept, then the gates after the last settle applied as a reopen applies them. The
    /// head is the one the snapshot was sealed at (a reader replays the gates after it on its
    /// own).
    pub fn from_sections(
        head: Head,
        state: &[u8],
        cold: &[u8],
        index: &[u8],
    ) -> Result<Self, LiveError> {
        let mut fixed = Fixed::new(state);
        if fixed.u8()? != STATE_VERSION {
            return Err(WireError::Tag {
                what: "live state version",
                byte: state[0],
            }
            .into());
        }
        let turn_entries = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
        let summaries = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
        let last_close = match fixed.flag()? {
            false => None,
            true => {
                let at = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
                let byte = fixed.u8()?;
                let outcome = Outcome::from_byte(byte).ok_or(WireError::Tag {
                    what: "live close outcome",
                    byte,
                })?;
                Some((at, outcome))
            }
        };
        let count = fixed.count(HASH_BYTES)?;
        let templates = (0..count)
            .map(|_| fixed.array::<HASH_BYTES>())
            .collect::<Result<Vec<Hash>, _>>()?;
        let count = fixed.count(4)?;
        let logged = (0..count)
            .map(|_| fixed.names())
            .collect::<Result<Vec<_>, _>>()?;
        let unordered = fixed.flag()?;
        let tool_bound = fixed.u64()?;
        let tally = Tally {
            turn_entries,
            summaries,
            last_close,
            templates,
            logged,
            unordered,
            tool_bound,
        };
        let template = match fixed.flag()? {
            false => None,
            true => Some(fixed.array::<HASH_BYTES>()?),
        };
        let tools = match fixed.flag()? {
            false => None,
            true => Some(fixed.names()?),
        };
        let resident = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
        let stored = fixed.u64()?;
        let first = fixed.u64()?;
        let cold_gates = fixed.count(1)?;
        let kinds = fixed
            .take(cold_gates)?
            .iter()
            .map(|&byte| {
                Kind::from_byte(byte).ok_or(WireError::Tag {
                    what: "live gate kind",
                    byte,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let epochs = read_runs(&mut fixed, cold_gates)?;
        let turns = read_runs(&mut fixed, cold_gates)?;
        let count = fixed.count(13)?;
        let mut compressed: Vec<(usize, Option<u64>)> = Vec::with_capacity(count);
        for _ in 0..count {
            let at = fixed.u32()? as usize;
            let some = fixed.flag()?;
            let value = fixed.u64()?;
            let ordered = match compressed.last() {
                None => at == 0,
                Some((last, _)) => *last < at,
            };
            if !ordered || at >= cold_gates {
                return Err(WireError::Tag {
                    what: "live gate codec run",
                    byte: 0,
                }
                .into());
            }
            compressed.push((at, some.then_some(value)));
        }
        if cold_gates > 0 && compressed.is_empty() {
            return Err(WireError::Truncated.into());
        }
        let compaction = match fixed.flag()? {
            false => None,
            true => Some(fixed.u64()?),
        };
        let cold_entries = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
        let cold_bytes = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
        let kept_len = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
        let kept = fixed.take(kept_len)?;
        fixed.end()?;

        let mut live = Self::new(head);
        live.gates = Gates {
            first: if cold_gates == 0 { 0 } else { first },
            kinds,
            epochs,
            turns,
            compressed,
            compaction,
        };
        live.cold = Cold::from_section(cold, cold_gates, cold_entries, cold_bytes)?;
        live.restore_index(index)?;
        live.tally = tally.clone();
        let indexed = kept_gates_each(kept, |decoded| live.apply(decoded))?;
        live.tally = tally;
        live.template = template;
        live.tools = tools;
        live.resident = resident;
        live.stored = stored;
        live.kept_from(head, indexed)
    }

    fn restore_index(&mut self, index: &[u8]) -> Result<(), WireError> {
        let mut fixed = Fixed::new(index);
        let [version, _, _, _] = fixed.array::<4>()?;
        if version != INDEX_VERSION {
            return Err(WireError::Tag {
                what: "live index version",
                byte: version,
            });
        }
        let seen = fixed.u32()? as usize;
        let whole = fixed.u32()? as usize;
        let chunks = fixed.u32()? as usize;
        let keys = fixed.u32()? as usize;
        let _reserved = fixed.u32()?;
        let wanted = seen
            .saturating_mul(ID_BYTES)
            .saturating_add(whole.saturating_mul(WHOLE_RECORD))
            .saturating_add(chunks.saturating_mul(HASH_BYTES))
            .saturating_add(keys.saturating_mul(KEY_RECORD));
        if wanted != fixed.rest() {
            return Err(WireError::Length {
                declared: wanted as u64,
                actual: fixed.rest() as u64,
            });
        }
        let unsorted = |what: &'static str| WireError::Tag { what, byte: 0 };
        let mut ids = HashSet::with_capacity(seen + 64);
        let mut last: Option<ClientId> = None;
        for _ in 0..seen {
            let id = fixed.array::<ID_BYTES>()?;
            if last.is_some_and(|last| last >= id) {
                return Err(unsorted("live seen ids in order"));
            }
            last = Some(id);
            ids.insert(id);
        }
        let mut wholes = HashMap::with_capacity(whole);
        let mut last: Option<Hash> = None;
        for _ in 0..whole {
            let hash = fixed.array::<HASH_BYTES>()?;
            let seq = fixed.u64()?;
            let entry = fixed.u64()?;
            if last.is_some_and(|last| last >= hash) {
                return Err(unsorted("live whole contents in order"));
            }
            last = Some(hash);
            wholes.insert(hash, At { seq, entry });
        }
        let mut hashes = HashSet::with_capacity(chunks);
        let mut last: Option<Hash> = None;
        for _ in 0..chunks {
            let hash = fixed.array::<HASH_BYTES>()?;
            if last.is_some_and(|last| last >= hash) {
                return Err(unsorted("live chunk hashes in order"));
            }
            last = Some(hash);
            hashes.insert(hash);
        }
        let mut placed = HashMap::with_capacity(keys);
        let mut last: Option<Hash> = None;
        for _ in 0..keys {
            let hash = fixed.array::<HASH_BYTES>()?;
            let seq = fixed.u64()?;
            let ord = fixed.u32()?;
            let _reserved = fixed.u32()?;
            if last.is_some_and(|last| last >= hash) {
                return Err(unsorted("live chunk keys in order"));
            }
            last = Some(hash);
            placed.insert(hash, ChunkKey { seq, ord, hash });
        }
        fixed.end()?;
        self.seen = ids;
        self.index = ContentIndex::restored(wholes, hashes);
        self.chunks = placed;
        Ok(())
    }
}

/// A segment as a sectioned snapshot keeps it: its frame and plain length, or its bytes as they
/// are (plain length 0). An open segment is compressed as sealing it would compress it.
fn kept_segment(segment: &Segment) -> (std::borrow::Cow<'_, [u8]>, usize) {
    match segment {
        Segment::Sealed { frame, plain } => (std::borrow::Cow::Borrowed(&frame[..]), *plain),
        Segment::Open(bytes) if bytes.is_empty() => (std::borrow::Cow::Borrowed(&bytes[..]), 0),
        Segment::Open(bytes) => {
            match dictionary::compress(bytes, super::SEGMENT_DICTIONARY, Level::MIN) {
                Ok(frame) if frame.len() < bytes.len() - bytes.len() / 8 => {
                    (std::borrow::Cow::Owned(frame), bytes.len())
                }
                _ => (std::borrow::Cow::Borrowed(&bytes[..]), 0),
            }
        }
    }
}

impl Cold {
    fn section(&self) -> Vec<u8> {
        let kept: Vec<_> = self.segments.iter().map(kept_segment).collect();
        let frames: usize = kept.iter().map(|(frame, _)| frame.len()).sum();
        let mut out = Vec::with_capacity(
            COLD_HEAD
                + self.segments.len() * SEGMENT_RECORD
                + self.gates.len() * GATE_RECORD
                + frames,
        );
        out.extend_from_slice(&[COLD_VERSION, 0, 0, 0]);
        out.extend_from_slice(
            &u32::try_from(super::SEGMENT_DICTIONARY.id())
                .expect("a dictionary id fits u32")
                .to_le_bytes(),
        );
        put_u32(&mut out, self.segments.len());
        put_u32(&mut out, self.gates.len());
        put_u64(&mut out, frames as u64);
        let mut at = 0_u64;
        for (frame, plain) in &kept {
            let (len, plain) = (frame.len(), *plain);
            put_u64(&mut out, at);
            put_u32(&mut out, len);
            put_u32(&mut out, plain);
            put_u64(&mut out, 0);
            at += len as u64;
        }
        for gate in &self.gates {
            out.extend_from_slice(&gate.first.to_le_bytes());
            out.extend_from_slice(&gate.segment.to_le_bytes());
            out.extend_from_slice(&gate.start.to_le_bytes());
            out.extend_from_slice(&gate.end.to_le_bytes());
            put_u64(&mut out, gate.inline);
        }
        for (frame, _) in &kept {
            out.extend_from_slice(frame);
        }
        if crate::sim::sections_verified() {
            Self::refuses_stale(&out, self.gates.len(), self.entries, self.bytes);
        }
        out
    }

    /// For simulators: a copy of the section whose first cold gate runs over the next one's bytes
    /// in their segment must not restore.
    fn refuses_stale(section: &[u8], gates: usize, entries: usize, bytes: usize) {
        let mut stale = section.to_vec();
        let segments = u32::from_le_bytes(stale[8..12].try_into().expect("four bytes")) as usize;
        let base = COLD_HEAD + segments * SEGMENT_RECORD;
        let word = |bytes: &[u8], at: usize| {
            u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
        };
        let Some(gate) = (0..gates.saturating_sub(1)).find(|&gate| {
            let row = base + gate * GATE_RECORD;
            let next = row + GATE_RECORD;
            word(&stale, row + 4) == word(&stale, next + 4)
                && word(&stale, next + 12) > word(&stale, next + 8)
        }) else {
            return;
        };
        let row = base + gate * GATE_RECORD;
        let next = row + GATE_RECORD;
        let end = stale[next + 12..next + 16].to_vec();
        stale[row + 12..row + 16].copy_from_slice(&end);
        assert!(
            Self::from_section(&stale, gates, entries, bytes).is_err(),
            "gates_snapshot_cold_unchecked: a sectioned snapshot's cold gate that runs over the next gate's bytes restores"
        );
    }

    fn from_section(
        section: &[u8],
        gates: usize,
        entries: usize,
        bytes: usize,
    ) -> Result<Self, WireError> {
        let mut fixed = Fixed::new(section);
        let [version, _, _, _] = fixed.array::<4>()?;
        if version != COLD_VERSION {
            return Err(WireError::Tag {
                what: "live cold version",
                byte: version,
            });
        }
        let dictionary = u64::from(fixed.u32()?);
        if dictionary != super::SEGMENT_DICTIONARY.id() {
            return Err(WireError::Dictionary(dictionary));
        }
        let segments = fixed.u32()? as usize;
        let records = fixed.u32()? as usize;
        let frames = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
        let wanted = segments
            .saturating_mul(SEGMENT_RECORD)
            .saturating_add(records.saturating_mul(GATE_RECORD))
            .saturating_add(frames);
        if records != gates || wanted != fixed.rest() {
            return Err(WireError::Length {
                declared: wanted as u64,
                actual: fixed.rest() as u64,
            });
        }
        let checked = !crate::sim::mutated(crate::sim::Mutation::SnapshotColdUnchecked);
        let stale = |what: &'static str| WireError::Tag { what, byte: 0 };
        let mut table = Vec::with_capacity(segments);
        let mut next = 0_usize;
        for _ in 0..segments {
            let at = usize::try_from(fixed.u64()?).map_err(|_| WireError::Truncated)?;
            let len = fixed.u32()? as usize;
            let plain = fixed.u32()? as usize;
            let _reserved = fixed.u64()?;
            if at != next || at.saturating_add(len) > frames {
                return Err(stale("live cold segments in order"));
            }
            next = at + len;
            table.push((at, len, plain));
        }
        if next != frames {
            return Err(stale("live cold segments filling their frames"));
        }
        let mut cold_gates = Vec::with_capacity(gates);
        for _ in 0..gates {
            let first = fixed.u32()?;
            let segment = fixed.u32()?;
            let start = fixed.u32()?;
            let end = fixed.u32()?;
            let inline = fixed.u64()?;
            cold_gates.push(ColdGate {
                first,
                segment,
                start,
                end,
                inline,
            });
        }
        let area = fixed.take(frames)?;
        fixed.end()?;
        let plain_of =
            |(_, len, plain): (usize, usize, usize)| if plain == 0 { len } else { plain };
        if checked {
            let mut previous: Option<&ColdGate> = None;
            for gate in &cold_gates {
                let segment = gate.segment as usize;
                let Some(&row) = table.get(segment) else {
                    return Err(stale("live cold gate in a segment"));
                };
                let follows = match previous {
                    None => segment == 0 && gate.start == 0 && gate.first == 0,
                    Some(before) if before.segment == gate.segment => {
                        gate.start == before.end && gate.first >= before.first
                    }
                    Some(before) => {
                        segment == before.segment as usize + 1
                            && gate.start == 0
                            && before.end as usize == plain_of(table[before.segment as usize])
                            && gate.first >= before.first
                    }
                };
                if !follows || gate.end < gate.start || gate.end as usize > plain_of(row) {
                    return Err(stale("live cold gates tiling their segments"));
                }
                previous = Some(gate);
            }
            let filled = match previous {
                None => segments == 0,
                Some(last) => {
                    last.segment as usize + 1 == segments
                        && last.end as usize == plain_of(table[segments - 1])
                        && (last.first as usize) <= entries
                }
            };
            if !filled {
                return Err(stale("live cold gates filling their segments"));
            }
        }
        let last = table.len().saturating_sub(1);
        let segments = table
            .into_iter()
            .enumerate()
            .map(|(index, (at, len, plain))| {
                let frame = &area[at..at + len];
                match plain {
                    0 => {
                        let mut open = Vec::with_capacity(if index == last {
                            super::SEGMENT.max(len)
                        } else {
                            len
                        });
                        open.extend_from_slice(frame);
                        Segment::Open(open)
                    }
                    plain => Segment::Sealed {
                        frame: frame.into(),
                        plain,
                    },
                }
            })
            .collect();
        Ok(Self {
            segments,
            gates: cold_gates,
            entries,
            bytes,
            last: super::LastRead::default(),
        })
    }
}
