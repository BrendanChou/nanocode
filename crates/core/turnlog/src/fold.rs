use std::{
    borrow::Cow,
    cell::Cell,
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::{Bound, Range},
};

use nanocode_durability_core::{
    BlobRef, DIGEST_BYTES, Decision, Digest, EncodedPayload, Fact, FoldError, Input, InputKind,
    Marker, Outcome as FactOutcome, Snapshot, StoreError, StoredFact, TurnStatus, Value, Values,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::{ArmedWake, EffectClass, Hold, Outcome, PartBlock, PartKind, Record, Status, Wakes};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Checkpoint {
    pub payload: String,
    pub revision: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Event {
    pub at: u64,
    pub event: Box<RawValue>,
    pub seq: u64,
    pub turn: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OpenCall {
    pub effect: EffectClass,
    pub input: Box<RawValue>,
    pub tool: String,
    pub turn: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct Segment {
    pub first: u64,
    pub last: u64,
    pub row: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct Pinned {
    pub end: u64,
    pub segment: Segment,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Floor {
    pub blobs: Vec<Pinned>,
    pub events: u64,
    pub facts: u64,
    pub row: u64,
}

#[derive(Debug)]
pub(crate) struct Compacted {
    pub(crate) events: Vec<Segment>,
    pub(crate) facts: Vec<Segment>,
    pub(crate) floor: Floor,
    pub(crate) pages: SegmentPages,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Run {
    Events,
    Facts,
}

impl Run {
    const fn code(self) -> char {
        match self {
            Self::Events => 'e',
            Self::Facts => 'f',
        }
    }

    const fn of(code: char) -> Option<Self> {
        match code {
            'e' => Some(Self::Events),
            'f' => Some(Self::Facts),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct Span(u64, u64);

impl Span {
    const fn holds(self, other: Self) -> bool {
        self.0 <= other.0 && other.1 <= self.1
    }

    const fn meets(self, from: u64, to: u64) -> bool {
        self.1 >= from && self.0 <= to
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SegmentPages {
    events: Vec<Vec<Span>>,
    facts: Vec<Vec<Span>>,
}

impl SegmentPages {
    fn is_empty(&self) -> bool {
        self.events.iter().chain(&self.facts).all(Vec::is_empty)
    }

    const fn levels(&self, run: Run) -> &Vec<Vec<Span>> {
        match run {
            Run::Events => &self.events,
            Run::Facts => &self.facts,
        }
    }

    const fn levels_mut(&mut self, run: Run) -> &mut Vec<Vec<Span>> {
        match run {
            Run::Events => &mut self.events,
            Run::Facts => &mut self.facts,
        }
    }

    fn last(&self, run: Run) -> Option<u64> {
        self.levels(run).iter().flatten().map(|span| span.1).max()
    }

    fn holds(&self, run: Run, span: Span) -> bool {
        self.levels(run)
            .iter()
            .flatten()
            .any(|held| held.holds(span))
    }

    fn drop_through(&mut self, run: Run, floor: u64) {
        for level in self.levels_mut(run) {
            level.retain(|span| span.1 > floor);
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct Paged(
    u64,
    u64,
    u64,
    u64,
    Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")] Option<Vec<FactRow>>,
);

impl Paged {
    pub(crate) const fn segment(&self) -> Segment {
        Segment {
            first: self.0,
            last: self.1,
            row: self.2,
        }
    }

    pub(crate) const fn end(&self) -> u64 {
        self.3
    }

    pub(crate) const fn recorded(&self) -> Option<u64> {
        self.4
    }

    pub(crate) fn fact_rows(&self) -> Option<&[FactRow]> {
        self.5.as_deref()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct FactRow(u64, u64, u64);

impl FactRow {
    pub(crate) const fn range(self) -> Range<u64> {
        self.0..self.0 + self.1
    }

    pub(crate) const fn first(self) -> u64 {
        self.2
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Indexing {
    Listed(Vec<FactRow>),
    Unlisted,
}

impl Default for Indexing {
    fn default() -> Self {
        Self::Listed(Vec::new())
    }
}

fn listed(rows: &[FactRow], segment: Segment, end: u64) -> bool {
    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
        return false;
    };
    first.first() == segment.first
        && last.first() <= segment.last
        && first.0 >= segment.row
        && last.range().end <= end
        && rows
            .windows(2)
            .all(|pair| pair[0].range().end <= pair[1].0 && pair[0].first() < pair[1].first())
}

const fn digits(value: u64) -> usize {
    match value.checked_ilog10() {
        Some(log) => log as usize + 1,
        None => 1,
    }
}

fn spans_bytes(spans: &[Span]) -> usize {
    if spans.is_empty() {
        return serde_json::to_string(spans).map_or(0, |json| json.len());
    }
    let one = serde_json::to_string(&[Span(0, 0)]).map_or(0, |json| json.len());
    let two = serde_json::to_string(&[Span(0, 0), Span(0, 0)]).map_or(0, |json| json.len());
    let (each, around) = (two - one, 2 * one - two);
    let zero = digits(0) * 2;
    around
        + spans
            .iter()
            .map(|span| each - zero + digits(span.0) + digits(span.1))
            .sum::<usize>()
}

fn segment_page_key(run: Run, level: usize, first: u64) -> String {
    format!("{SEGMENT_PAGE_PREFIX}{}{level:02x}{first:016x}", run.code())
}

fn segment_page_of(key: &str) -> Result<Option<(Run, usize)>, StoreError> {
    let Some(name) = key.strip_prefix(SEGMENT_PAGE_PREFIX) else {
        return Ok(None);
    };
    let mut chars = name.chars();
    let run = chars
        .next()
        .and_then(Run::of)
        .ok_or_else(|| invalid(format!("segment page {name} names no run")))?;
    let level = name
        .get(1..3)
        .and_then(|level| usize::from_str_radix(level, 16).ok())
        .ok_or_else(|| invalid(format!("segment page {name} names no level")))?;
    Ok(Some((run, level)))
}

fn segment_page_span(level: usize, value: &str) -> Result<Span, StoreError> {
    let span = if level == 0 {
        let entries: Vec<Paged> = serde_json::from_str(value).map_err(invalid)?;
        entries
            .first()
            .zip(entries.last())
            .map(|(first, last)| Span(first.0, last.1))
    } else {
        let spans: Vec<Span> = serde_json::from_str(value).map_err(invalid)?;
        spans
            .first()
            .zip(spans.last())
            .map(|(first, last)| Span(first.0, last.1))
    };
    span.ok_or_else(|| invalid("a segment page is empty"))
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct Retry {
    pub attempts: u64,
    pub error: String,
    pub kind: String,
    pub retry_at: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Phase {
    Finished {
        last: u64,
        outcome: Outcome,
        result: Box<RawValue>,
    },
    Queued {
        retry: Option<Retry>,
    },
    Running {
        cancelling: bool,
        note: Option<String>,
        retry: Option<Retry>,
    },
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Section {
    pub(crate) row: u64,
    pub(crate) rows: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Entry {
    pub(crate) checkpoint: bool,
    pub(crate) full: u64,
    pub(crate) legacy: bool,
    pub(crate) sections: Vec<Section>,
    pub(crate) written: u64,
    pub(crate) run: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Indexed {
    Entry(Entry),
    Gone { base: bool },
}

#[derive(Clone, Debug, Default)]
pub(crate) struct IndexRun {
    pub(crate) entries: u64,
    pub(crate) blobs: bool,
    pub(crate) chunks: BTreeMap<String, Page>,
    pub(crate) pages: BTreeMap<String, Page>,
}

enum Resolution {
    Cold,
    Indexed(Entry),
    Absent,
    Base,
}

impl Owner {
    fn held_bytes(&self) -> usize {
        match self {
            Self::Cold { entry, pending } => entry.held_bytes() + pending_bytes(pending),
            Self::Waiting { pending } => pending_bytes(pending),
            Self::Warm { delta, entry } => entry.held_bytes() + delta.held_bytes(),
        }
    }
}

impl Entry {
    const fn held_bytes(&self) -> usize {
        self.sections.len() * size_of::<Section>()
    }
}

fn pending_bytes(pending: &Vec<Record>) -> usize {
    let mut out = Vec::new();
    let records = pending.capacity() * size_of::<Record>();
    records
        + pending
            .iter()
            .map(|record| {
                out.clear();
                crate::record::write(record, &mut out)
                    .expect("a pending record encodes as it did when it was folded");
                out.len()
            })
            .sum::<usize>()
}

#[derive(Clone, Debug, Default)]
struct Delta {
    cells: BTreeMap<u64, bool>,
    checkpoint: bool,
    keys: BTreeSet<String>,
}

impl Delta {
    fn held_bytes(&self) -> usize {
        let keys = self.keys.iter().map(String::len).sum::<usize>();
        keys + self.cells.len() * size_of::<(u64, bool)>()
    }

    fn note(&mut self, record: &Record) {
        match record {
            Record::Cell { cell, .. } => {
                self.cells.entry(*cell).or_insert(false);
            }
            Record::Forget { cell, .. } => {
                self.cells.insert(*cell, true);
            }
            Record::Checkpoint { .. } | Record::Patched { .. } => self.checkpoint = true,
            Record::Stored { key, .. } if !self.keys.contains(key) => {
                self.keys.insert(key.clone());
            }
            _ => {}
        }
    }

    fn is_empty(&self) -> bool {
        self.cells.is_empty() && !self.checkpoint && self.keys.is_empty()
    }
}

#[derive(Clone, Debug)]
enum Owner {
    Cold { entry: Entry, pending: Vec<Record> },
    Waiting { pending: Vec<Record> },
    Warm { delta: Delta, entry: Entry },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Page {
    Cold(Section),
    Loaded(Section),
}

impl Page {
    pub(crate) const fn section(self) -> Section {
        match self {
            Self::Cold(section) | Self::Loaded(section) => section,
        }
    }
}

pub(crate) struct Plan {
    pub(crate) groups: BTreeMap<u64, (u64, u64)>,
    pub(crate) kept: BTreeMap<String, Page>,
    pub(crate) pages: Vec<(String, Vec<Record>)>,
    pub(crate) superseded: Vec<std::ops::Range<u64>>,
}

/// The owners of a placed row a fold keeps cold until its next snapshot, in key order. A key
/// whose tail is an even run of at least 32 lowercase hex digits (a content key, such as
/// c:<64 hex>) keeps its head once per shelf and its tail packed two digits to a byte: a long
/// session places hundreds of such keys a turn, each of them about a hundred bytes as text.
#[derive(Clone, Debug)]
struct Shelf {
    bytes: Box<[u64]>,
    heads: Box<[Box<str>]>,
    head: Box<[u32]>,
    ends: Box<[u32]>,
    tails: Box<[u8]>,
}

const PACKED_TAIL_DIGITS: usize = 32;

fn hex_tail(key: &str) -> usize {
    let digits = key
        .bytes()
        .rev()
        .take_while(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        .count();
    let digits = digits & !1;
    if digits < PACKED_TAIL_DIGITS || crate::sim::mutated(crate::sim::Mutation::ShelvedKeysWhole) {
        0
    } else {
        digits
    }
}

fn nibble(digit: u8) -> u8 {
    match digit {
        b'0'..=b'9' => digit - b'0',
        _ => digit - b'a' + 10,
    }
}

impl Shelf {
    fn new<'a>(owners: impl Iterator<Item = (&'a String, u64)>) -> Self {
        let mut heads: Vec<Box<str>> = Vec::new();
        let (mut head, mut ends, mut tails, mut bytes) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut previous: Option<&str> = None;
        for (owner, full) in owners {
            assert!(
                previous.is_none_or(|previous| previous < owner.as_str()),
                "a shelf takes its owners in key order"
            );
            previous = Some(owner);
            let digits = hex_tail(owner);
            let (kept, tail) = owner.split_at(owner.len() - digits);
            let at = match heads.iter().position(|known| &**known == kept) {
                Some(at) => at,
                None => {
                    heads.push(kept.into());
                    heads.len() - 1
                }
            };
            head.push(u32::try_from(at).expect("a shelf's heads fit in u32"));
            for pair in tail.as_bytes().chunks_exact(2) {
                tails.push(nibble(pair[0]) << 4 | nibble(pair[1]));
            }
            ends.push(u32::try_from(tails.len()).expect("a shelf's tails fit in u32"));
            bytes.push(full);
        }
        Self {
            bytes: bytes.into_boxed_slice(),
            heads: heads.into_boxed_slice(),
            head: head.into_boxed_slice(),
            ends: ends.into_boxed_slice(),
            tails: tails.into_boxed_slice(),
        }
    }

    fn len(&self) -> usize {
        self.ends.len()
    }

    fn key_bytes(&self, index: usize) -> impl Iterator<Item = u8> + '_ {
        let start = index
            .checked_sub(1)
            .map_or(0, |before| self.ends[before] as usize);
        let tail = &self.tails[start..self.ends[index] as usize];
        self.heads[self.head[index] as usize].bytes().chain(
            tail.iter()
                .flat_map(|byte| [byte >> 4, byte & 0x0f])
                .map(|nibble| b"0123456789abcdef"[usize::from(nibble)]),
        )
    }

    fn key(&self, index: usize) -> String {
        let key = String::from_utf8(self.key_bytes(index).collect())
            .expect("a shelved key decodes to the text it was shelved from");
        key
    }

    fn position(&self, owner: &str) -> Result<usize, usize> {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let middle = low + (high - low) / 2;
            match self.key_bytes(middle).cmp(owner.bytes()) {
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
                std::cmp::Ordering::Equal => return Ok(middle),
            }
        }
        Err(low)
    }

    fn holds_state(&self, state: &str) -> bool {
        let prefix = format!(
            "{state}
"
        );
        let at = self.position(&prefix).unwrap_or_else(|at| at);
        at < self.len() && self.key_bytes(at).take(prefix.len()).eq(prefix.bytes())
    }

    fn held_bytes(&self) -> usize {
        size_of::<Self>()
            + size_of_val(&*self.bytes)
            + size_of_val(&*self.head)
            + size_of_val(&*self.ends)
            + self.tails.len()
            + self
                .heads
                .iter()
                .map(|head| size_of::<Box<str>>() + head.len())
                .sum::<usize>()
    }
}

#[derive(Clone, Debug)]
struct Links {
    chunks: Vec<String>,
    references: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Retired {
    pub digest: u128,
    pub first: u64,
    pub hand: Option<Box<str>>,
    pub last: u64,
    pub outcome: Outcome,
}

pub const RETIRED_KEY: &str = "$turnlog_retired";
pub const FOLD_SNAPSHOT_KEY: &str = "$fold_snapshot";
pub const FLOOR_KEY: &str = "$turnlog_floor";
pub const SEGMENT_ENDS_KEY: &str = "$turnlog_segment_ends";
pub const FACT_ROWS_KEY: &str = "$turnlog_fact_rows";
pub const RETIRED_PAGES_KEY: &str = "$turnlog_retired_pages";
pub const RETIRED_PAGE_PREFIX: &str = "$turnlog_retired_page\n";
pub const RETIRED_RUN_KEY: &str = "$turnlog_retired_run";
pub const SEGMENT_PAGES_KEY: &str = "$turnlog_segment_pages";
pub const SEGMENT_PAGE_PREFIX: &str = "$turnlog_segment_page\n";
pub const BLOB_PAGE_PREFIX: &str = "$turnlog_blob_page\n";
const BLOB_ROW: usize = 2 * (DIGEST_BYTES + size_of::<u64>());
pub const BLOB_PAGE_ROWS: usize = crate::codec::WINDOW / BLOB_ROW;

#[derive(Clone, Debug, Default)]
struct ColdBlobs {
    tail: Vec<Digest>,
    seqs: Vec<u64>,
    pending: Vec<(u64, StoredFact)>,
}

fn blob_page_key(page: u32) -> String {
    format!("{BLOB_PAGE_PREFIX}{page:08x}")
}

fn blob_page_of(key: &str) -> Result<Option<u32>, StoreError> {
    let Some(page) = key.strip_prefix(BLOB_PAGE_PREFIX) else {
        return Ok(None);
    };
    u32::from_str_radix(page, 16)
        .map(Some)
        .map_err(|error| invalid(format!("blob page key {key:?} does not decode: {error}")))
}

fn blob_rows(digests: &[Digest], seqs: &[u64]) -> String {
    use std::fmt::Write as _;
    let mut rows = String::with_capacity(digests.len() * BLOB_ROW);
    for (digest, seq) in digests.iter().zip(seqs) {
        for byte in digest.as_bytes() {
            write!(rows, "{byte:02x}").expect("a string takes every write");
        }
        write!(rows, "{seq:016x}").expect("a string takes every write");
    }
    assert_eq!(
        rows.len(),
        digests.len() * BLOB_ROW,
        "blob rows are fixed-width"
    );
    rows
}

fn blob_entries(page: u32, value: &str) -> Result<(Vec<Digest>, Vec<u64>), StoreError> {
    let rows = value.as_bytes();
    if !value.is_ascii() || rows.len() != BLOB_PAGE_ROWS * BLOB_ROW {
        return Err(invalid(format!(
            "blob page {page} holds {} bytes, not {BLOB_PAGE_ROWS} rows of {BLOB_ROW}",
            rows.len()
        )));
    }
    let mut digests = Vec::with_capacity(BLOB_PAGE_ROWS);
    let mut seqs = Vec::with_capacity(BLOB_PAGE_ROWS);
    for row in rows.chunks_exact(BLOB_ROW) {
        let mut bytes = [0_u8; DIGEST_BYTES];
        for (at, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(text(row, 2 * at, 2 * at + 2)?, 16).map_err(invalid)?;
        }
        digests.push(Digest::from_bytes(bytes));
        seqs.push(
            u64::from_str_radix(text(row, 2 * DIGEST_BYTES, BLOB_ROW)?, 16).map_err(invalid)?,
        );
    }
    Ok((digests, seqs))
}
pub const UNPINNED_RECOVERY_ROW: u64 = u64::MAX;
const UNRESOLVED_PROMPT: &str = "null";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Body {
    pub(crate) bytes: u64,
    pub(crate) row: u64,
    pub(crate) rows: u64,
}

impl Body {
    pub(crate) const fn range(self) -> Range<u64> {
        self.row..self.row + self.rows
    }

    pub(crate) fn record(self, key: &str) -> Record {
        Record::Body {
            bytes: self.bytes,
            key: key.to_owned(),
            row: self.row,
            rows: self.rows,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Prompted {
    blob: Digest,
    body: Option<Body>,
}

pub(crate) fn body_value(
    digest: &Digest,
    body: Body,
    rows: Vec<(u64, String)>,
) -> Result<Box<RawValue>, StoreError> {
    let missing = || StoreError::from(FoldError::MissingBlob { digest: *digest });
    let count = u64::try_from(rows.len()).map_err(|_| missing())?;
    let mut rows = rows.into_iter();
    let Some((first, mut joined)) = rows.next() else {
        return Err(missing());
    };
    if first != body.row || count != body.rows {
        return Err(missing());
    }
    for (_, part) in rows {
        let rest = part.strip_prefix(crate::codec::PART).ok_or_else(missing)?;
        joined.push_str(rest);
    }
    let opened = crate::formats::open(first, &joined)?;
    if opened.tag != crate::codec::SECTION {
        return Err(missing());
    }
    let plain = crate::codec::unpack(&joined[opened.body..], &[])?;
    drop(joined);
    let plain = String::from_utf8(plain)
        .map_err(|error| invalid(format!("blob rows at {first} are not UTF-8: {error}")))?;
    let mut records = crate::decode(&plain)?;
    drop(plain);
    let key = digest.key();
    let value = records.drain(..).find_map(|record| match record {
        Record::Stored { key: held, value } if held == key.as_str() => Some(value),
        _ => None,
    });
    let Some(value) = value else {
        return Err(missing());
    };
    if Digest::of(value.as_bytes()) != *digest || value.len() as u64 != body.bytes {
        return Err(FoldError::CorruptBlob { digest: *digest }.into());
    }
    RawValue::from_string(value.to_string())
        .map_err(|_| FoldError::CorruptBlob { digest: *digest }.into())
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CachedAt {
    pub blob: Digest,
    pub bytes: u64,
}

pub enum CachedFold {
    At(CachedAt),
    Inline(Snapshot),
}

fn cached_at(value: &RawValue) -> Option<CachedAt> {
    serde_json::from_str(value.get()).ok()
}

#[must_use]
pub fn tag(text: &str) -> u128 {
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;
    text.bytes().fold(OFFSET, |hash, byte| {
        (hash ^ u128::from(byte)).wrapping_mul(PRIME)
    })
}

const RETIRED_ROW: usize = 97;

fn text(row: &[u8], from: usize, to: usize) -> Result<&str, StoreError> {
    std::str::from_utf8(&row[from..to]).map_err(invalid)
}

const RETIRED_LEAF: usize = crate::codec::WINDOW / RETIRED_ROW;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
struct RetiredRun(u64, u64, u64);

impl RetiredRun {
    fn leaf_key(self, leaf: u64) -> String {
        format!("{RETIRED_PAGE_PREFIX}{:04x}l{leaf:08x}", self.0)
    }

    fn fence_key(self) -> String {
        format!("{RETIRED_PAGE_PREFIX}{:04x}f", self.0)
    }

    fn keys(self) -> impl Iterator<Item = String> {
        (self.2 > 1)
            .then(|| self.fence_key())
            .into_iter()
            .chain((0..self.2).map(move |leaf| self.leaf_key(leaf)))
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RetiredRuns {
    next: u64,
    runs: Vec<RetiredRun>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RetiredChange {
    change: u64,
    merged: bool,
    run: RetiredRun,
}

fn retired_value_of<'a>(
    entries: impl Iterator<Item = (&'a u128, &'a Retired)>,
) -> Result<Box<RawValue>, StoreError> {
    use std::fmt::Write as _;
    let mut rows = String::new();
    let mut hands = BTreeMap::new();
    for (id, entry) in entries {
        write!(
            rows,
            "{id:032x}{:032x}{:016x}{:016x}{}",
            entry.digest,
            entry.first,
            entry.last,
            outcome_code(entry.outcome)
        )
        .map_err(invalid)?;
        if let Some(hand) = &entry.hand {
            hands.insert(format!("{id:032x}"), hand.clone());
        }
    }
    serde_json::value::to_raw_value(&RetiredIndex { hands, rows }).map_err(invalid)
}

fn print_of(tag: u128) -> u64 {
    tag as u64
}

#[derive(Clone, Debug, Default)]
struct RunPrints {
    whole: Option<std::sync::Arc<[u64]>>,
    fences: Option<std::sync::Arc<[u128]>>,
    leaves: Vec<Option<std::sync::Arc<[u64]>>>,
}

impl RunPrints {
    fn whole(mut prints: Vec<u64>) -> Self {
        prints.sort_unstable();
        prints.dedup();
        Self {
            whole: Some(prints.into()),
            ..Self::default()
        }
    }

    fn excludes(&self, leaf: Option<u64>, print: u64) -> bool {
        if crate::sim::mutated(crate::sim::Mutation::RetiredPrintsIgnored) {
            return false;
        }
        let held = match (&self.whole, leaf) {
            (Some(whole), _) => whole,
            (None, Some(leaf)) => match usize::try_from(leaf)
                .ok()
                .and_then(|leaf| self.leaves.get(leaf))
            {
                Some(Some(held)) => held,
                _ => return false,
            },
            (None, None) => return false,
        };
        held.binary_search(&print).is_err()
    }

    fn learned(&mut self, run: RetiredRun) {
        let leaves = usize::try_from(run.2).expect("a run's leaf count fits");
        if self.whole.is_some()
            || self.leaves.len() != leaves
            || self.leaves.iter().any(Option::is_none)
        {
            return;
        }
        let prints = self
            .leaves
            .iter()
            .flatten()
            .flat_map(|held| held.iter().copied())
            .collect::<Vec<_>>();
        if prints.len() as u64 == run.1 {
            *self = Self::whole(prints);
        }
    }
}

fn retired_entries(value: &str) -> Result<Vec<(u128, Retired)>, StoreError> {
    let index: RetiredIndex = serde_json::from_str(value).map_err(invalid)?;
    let rows = index.rows.as_bytes();
    if !index.rows.is_ascii() || rows.len() % RETIRED_ROW != 0 {
        return Err(invalid("retired index rows are malformed"));
    }
    let mut entries = Vec::with_capacity(rows.len() / RETIRED_ROW);
    for row in rows.chunks_exact(RETIRED_ROW) {
        let id = u128::from_str_radix(text(row, 0, 32)?, 16).map_err(invalid)?;
        let digest = u128::from_str_radix(text(row, 32, 64)?, 16).map_err(invalid)?;
        let first = u64::from_str_radix(text(row, 64, 80)?, 16).map_err(invalid)?;
        let last = u64::from_str_radix(text(row, 80, 96)?, 16).map_err(invalid)?;
        let code = text(row, 96, 97)?;
        let outcome =
            outcome_of(code).ok_or_else(|| invalid(format!("retired turn outcome {code}")))?;
        let hand = index.hands.get(text(row, 0, 32)?).cloned();
        entries.push((
            id,
            Retired {
                digest,
                first,
                hand,
                last,
                outcome,
            },
        ));
    }
    Ok(entries)
}

#[derive(serde::Deserialize, serde::Serialize)]
struct RetiredIndex {
    hands: BTreeMap<String, Box<str>>,
    rows: String,
}

const fn outcome_code(outcome: Outcome) -> &'static str {
    match outcome {
        Outcome::Cancelled => "x",
        Outcome::Completed => "c",
        Outcome::Failed => "f",
    }
}

fn outcome_of(code: &str) -> Option<Outcome> {
    match code {
        "x" => Some(Outcome::Cancelled),
        "c" => Some(Outcome::Completed),
        "f" => Some(Outcome::Failed),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct Recovered {
    pub at: Option<u64>,
    pub attempt: u64,
}

impl Recovered {
    #[must_use]
    pub const fn unpinned(self) -> bool {
        matches!(self.at, None | Some(UNPINNED_RECOVERY_ROW))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Turn {
    pub digest: String,
    pub edits: BTreeMap<String, String>,
    pub first: u64,
    pub hand: Option<String>,
    pub id: String,
    pub metadata: Box<RawValue>,
    pub phase: Phase,
    pub prompt: Box<RawValue>,
    pub recovered: Option<Recovered>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Response {
    pub attempt: String,
    pub blocks: Vec<PartBlock>,
    pub first: u64,
    pub last: u64,
}

#[derive(Clone, Debug)]
struct Streaming {
    turn: String,
    blocks: Vec<Streamed>,
}

#[derive(Clone, Copy, Debug)]
struct Streamed {
    block: u32,
    kind: PartKind,
    bytes: u64,
    parts: u32,
    next: u32,
    whole: bool,
}

struct PartRef<'a> {
    attempt: &'a str,
    block: u32,
    kind: PartKind,
    seq: u32,
    bytes: u64,
    turn: &'a str,
}

#[derive(Clone, Debug, Default)]
pub struct Fold {
    calls: BTreeMap<String, OpenCall>,
    chains: BTreeMap<u64, u64>,
    cells: BTreeMap<(String, u64), Vec<Box<RawValue>>>,
    checkpoints: BTreeMap<String, Checkpoint>,
    dead: BTreeMap<String, nanocode_durability_core::Text>,
    ends: u64,
    events: Vec<Event>,
    facts: Vec<StoredFact>,
    fact_states: Vec<Option<u32>>,
    fact_base: u64,
    fact_row: u64,
    fact_segments: Vec<Segment>,
    fact_rows: BTreeMap<u64, Vec<FactRow>>,
    indexing: Indexing,
    alone: Option<u64>,
    floor: Floor,
    folded_through: u64,
    uncached: BTreeMap<String, u64>,
    warmed: Vec<String>,
    blob_seqs: Vec<u64>,
    runs: BTreeMap<u64, IndexRun>,
    run_entries: BTreeMap<u64, BTreeMap<String, Indexed>>,
    base_held: BTreeMap<String, Entry>,
    blob_pages: u32,
    blob_cold: Option<ColdBlobs>,
    unsequenced_blobs: u32,
    state_names: Vec<String>,
    state_index: BTreeMap<String, u32>,
    state_last: Vec<u64>,
    derived_calls: BTreeMap<String, Option<u32>>,
    values: Values,
    filters: BTreeMap<u64, Box<[u64]>>,
    forgets: BTreeSet<String>,
    groups: BTreeMap<u64, (u64, u64)>,
    holds: BTreeMap<String, Hold>,
    hot_bytes: usize,
    hosts: BTreeMap<String, Box<RawValue>>,
    index: BTreeMap<String, usize>,
    interiors: BTreeMap<String, Page>,
    kept: Option<(u64, u64)>,
    leaves: BTreeMap<u64, Page>,
    last_event: u64,
    links: HashMap<String, Links>,
    marks: BTreeMap<String, Vec<String>>,
    models: BTreeMap<String, Vec<Box<RawValue>>>,
    responses: BTreeMap<String, Vec<Response>>,
    streaming: BTreeMap<String, Streaming>,
    owners: BTreeMap<String, Owner>,
    pages: BTreeMap<String, Page>,
    placed: BTreeMap<u64, (u64, u64)>,
    read: BTreeSet<String>,
    root: Option<Page>,
    segment_row: u64,
    segment_ends: BTreeMap<u64, u64>,
    segment_pages: SegmentPages,
    ending: Option<u64>,
    fact_ending: Option<u64>,
    segments: Vec<Segment>,
    shelved: BTreeMap<u64, Shelf>,
    seq: u64,
    stored: BTreeMap<String, nanocode_durability_core::Text>,
    released: BTreeMap<String, u64>,
    released_through: u64,
    released_end: u64,
    bodies: BTreeMap<String, Body>,
    ahead: BTreeMap<String, Body>,
    on_hand: BTreeMap<u64, String>,
    prompted: BTreeMap<String, Prompted>,
    lent: BTreeMap<Digest, Box<RawValue>>,
    unresolved: BTreeMap<String, Digest>,
    lowered: BTreeSet<String>,
    retired: BTreeMap<u128, Retired>,
    retired_runs: RetiredRuns,
    retired_prints: Vec<RunPrints>,
    turns: Vec<Turn>,
    wakes: Wakes,
}

#[derive(serde::Deserialize)]
struct CellHeader {
    origin_call_id: String,
}

#[derive(serde::Deserialize)]
struct CellOrigin {
    header: Option<CellHeader>,
}

fn invalid(detail: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(format!("turn log record is invalid: {detail}"))
}

fn owner_of(record: &Record) -> Option<&str> {
    match record {
        Record::Cell { session, .. } | Record::Forget { session, .. } => Some(session),
        Record::Checkpoint { state, .. } | Record::Patched { state, .. } => Some(state),
        Record::Stored { key, .. } => key.contains('\n').then_some(key.as_str()),
        _ => None,
    }
}

fn legacy_owner_of(record: &Record) -> Option<&str> {
    match record {
        Record::Stored { key, .. } => key.split_once('\n').map(|(state, content)| {
            if content.starts_with("b3:") {
                &key[..=state.len()]
            } else {
                state
            }
        }),
        record => owner_of(record),
    }
}

pub(crate) fn legacy_name(key: &str) -> Option<String> {
    let record = Record::Stored {
        key: key.to_owned(),
        value: "".into(),
    };
    legacy_owner_of(&record)
        .filter(|owner| *owner != key)
        .map(str::to_owned)
}

const SEALED_RUN_ENTRIES: u64 = 8192;

fn run_owner(
    slot: u64,
    first: &str,
    end: Option<&str>,
    record: Record,
) -> Result<(String, Indexed), StoreError> {
    let (owner, indexed) = match record {
        Record::Owner {
            checkpoint,
            full,
            legacy,
            owner,
            sections,
            written,
        } => (
            owner,
            Indexed::Entry(Entry {
                checkpoint,
                full,
                legacy,
                sections: sections
                    .into_iter()
                    .map(|(row, rows)| Section { row, rows })
                    .collect(),
                written,
                run: slot,
            }),
        ),
        Record::Gone { owner, base } => (owner, Indexed::Gone { base }),
        _ => {
            return Err(invalid(format!(
                "run {slot} page {first} holds a record that is not an owner"
            )));
        }
    };
    if owner.as_str() < first || end.is_some_and(|end| owner.as_str() >= end) {
        return Err(invalid(format!(
            "run {slot} page {first} holds owner {owner} outside its range"
        )));
    }
    Ok((owner, indexed))
}

fn key_hash(owner: &str) -> u64 {
    nanocode_digest::xxh64(owner.as_bytes(), 0)
}

pub(crate) fn blob_key(owner: &str) -> bool {
    owner
        .split_once('\n')
        .is_some_and(|(_, content)| content.starts_with("b3:"))
}

pub(crate) fn run_prints<'a>(owners: impl IntoIterator<Item = &'a String>) -> String {
    let mut prints = owners
        .into_iter()
        .map(|owner| key_hash(owner))
        .collect::<Vec<_>>();
    prints.sort_unstable();
    prints.dedup();
    let bytes = prints
        .iter()
        .flat_map(|print| print.to_le_bytes())
        .collect::<Vec<_>>();
    nanocode_sys::base64::URL_SAFE_NO_PAD.encode(&bytes)
}

fn printed(prints: &str) -> Option<Box<[u64]>> {
    let bytes = nanocode_sys::base64::URL_SAFE_NO_PAD.decode(prints).ok()?;
    let (chunks, rest) = bytes.as_chunks::<8>();
    if !rest.is_empty() {
        return None;
    }
    let mut prints = chunks
        .iter()
        .map(|chunk| u64::from_le_bytes(*chunk))
        .collect::<Vec<_>>();
    prints.sort_unstable();
    Some(prints.into_boxed_slice())
}

fn unheld(state: &str, base: u64) -> StoreError {
    invalid(format!(
        "checkpoint {state} patches revision {base}, which the log does not hold"
    ))
}

fn wait(pending: &mut Vec<Record>, record: Record) -> Result<(), StoreError> {
    let record = match record {
        Record::Patched {
            base,
            edits,
            revision,
            state,
        } => {
            let payload = pending
                .iter()
                .rev()
                .find_map(|waiting| match waiting {
                    Record::Checkpoint {
                        payload, revision, ..
                    } => Some((payload, *revision)),
                    _ => None,
                })
                .filter(|(_, held)| *held == base)
                .map(|(payload, _)| crate::patch::apply(payload, &edits))
                .ok_or_else(|| unheld(&state, base))??;
            Record::Checkpoint {
                payload,
                revision,
                state,
            }
        }
        record => record,
    };
    if matches!(record, Record::Checkpoint { .. }) {
        pending.retain(|waiting| !matches!(waiting, Record::Checkpoint { .. }));
    }
    pending.push(record);
    Ok(())
}

impl Fold {
    pub fn load(&mut self, seq: u64, body: &str) -> Result<(), StoreError> {
        if seq <= self.seq {
            return Err(invalid(format!(
                "row {seq} does not follow row {}",
                self.seq
            )));
        }
        crate::record::each(body, |record| {
            let forget = match &record {
                Record::Forget { session, .. } => Some(session.clone()),
                _ => None,
            };
            if let Some(pending) = self.defer(&record) {
                wait(pending, record)?;
                if let Some(session) = forget {
                    self.forgets.insert(session);
                }
                return Ok(());
            }
            self.take(record, Some(seq))
        })?;
        if self.fact_row == seq {
            self.fact_row = self.ahead_floor(seq);
        }
        self.seq = seq;
        Ok(())
    }

    fn take(&mut self, record: Record, row: Option<u64>) -> Result<(), StoreError> {
        match record {
            Record::Stored { key, value } => {
                self.page_segments(&key, &value)?;
                self.page_blobs(&key, &value)?;
                self.dead.remove(&key);
                self.stored.insert(key, value);
                Ok(())
            }
            record => self.fold_in(&record, row),
        }
    }

    fn page_of(&self, owner: &str) -> Option<(&String, &Page)> {
        if self.cold_interior(owner).is_some() {
            return None;
        }
        self.pages
            .range::<str, _>((Bound::Unbounded, Bound::Included(owner)))
            .next_back()
    }

    fn interior_of(&self, owner: &str) -> Option<(&String, &Page)> {
        self.interiors
            .range::<str, _>((Bound::Unbounded, Bound::Included(owner)))
            .next_back()
    }

    fn interior_end(&self, first: &str) -> Option<&String> {
        self.interiors
            .range::<str, _>((Bound::Excluded(first), Bound::Unbounded))
            .next()
            .map(|(next, _)| next)
    }

    fn cold_interior(&self, owner: &str) -> Option<(&String, Section)> {
        match self.interior_of(owner) {
            Some((first, Page::Cold(section))) => Some((first, *section)),
            _ => None,
        }
    }

    pub(crate) fn cold_interiors<'a>(
        &self,
        owners: impl IntoIterator<Item = &'a str>,
    ) -> Vec<(String, Section)> {
        owners
            .into_iter()
            .filter_map(|owner| self.cold_interior(owner))
            .map(|(first, section)| (first.clone(), section))
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .collect()
    }

    pub(crate) fn all_cold_interiors(&self) -> Vec<(String, Section)> {
        self.interiors
            .iter()
            .filter_map(|(first, page)| match page {
                Page::Cold(section) => Some((first.clone(), *section)),
                Page::Loaded(_) => None,
            })
            .collect()
    }

    pub(crate) fn key_interiors(&self, state: &str) -> Vec<(String, Section)> {
        let (low, high) = (format!("{state}\n"), format!("{state}\u{b}"));
        self.interior_of(&low)
            .into_iter()
            .chain(self.interiors.range::<str, _>((
                Bound::Excluded(low.as_str()),
                Bound::Excluded(high.as_str()),
            )))
            .filter_map(|(first, page)| match page {
                Page::Cold(section) => Some((first.clone(), *section)),
                Page::Loaded(_) => None,
            })
            .collect()
    }

    pub(crate) fn record_interiors(&self, records: &[Record]) -> Vec<(String, Section)> {
        if !self.interiors.is_empty() {
            return Vec::new();
        }
        self.cold_interiors(
            records.iter().filter_map(owner_of).filter(|owner| {
                matches!(self.owners.get(*owner), None | Some(Owner::Waiting { .. }))
            }),
        )
    }

    pub(crate) fn unlisted_interiors(&self) -> Vec<(String, Section)> {
        if self.runs_writing()
            && crate::sim::mutated(crate::sim::Mutation::UnindexedInteriorsUnloaded)
        {
            return Vec::new();
        }
        let written = if self.runs_writing() {
            Vec::new()
        } else {
            self.writes()
        };
        self.cold_interiors(
            written
                .into_iter()
                .chain(self.unindexed().map(String::as_str))
                .filter(|owner| !self.routed(owner)),
        )
    }

    fn leaf_of(&self, row: u64) -> Option<(u64, Page)> {
        self.leaves
            .range(..=row)
            .next_back()
            .map(|(first, page)| (*first, *page))
    }

    fn leaf_end(&self, first: u64) -> Option<u64> {
        self.leaves
            .range((Bound::Excluded(first), Bound::Unbounded))
            .next()
            .map(|(next, _)| *next)
    }

    fn cold_leaves(&self, rows: impl IntoIterator<Item = u64>) -> Vec<(u64, Section)> {
        rows.into_iter()
            .filter_map(|row| match self.leaf_of(row) {
                Some((first, Page::Cold(section))) => Some((first, section)),
                _ => None,
            })
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .collect()
    }

    pub(crate) fn section_leaves(&self, sections: &[(String, Section)]) -> Vec<(u64, Section)> {
        if crate::sim::mutated(crate::sim::Mutation::SectionLeavesUnread) {
            return Vec::new();
        }
        self.cold_leaves(sections.iter().map(|(_, section)| section.row))
    }

    pub(crate) fn recounted_leaves(
        &self,
        written: &BTreeMap<String, Option<Entry>>,
    ) -> Vec<(u64, Section)> {
        self.cold_leaves(
            written
                .iter()
                .filter_map(|(owner, entry)| {
                    let old = self.entry(owner)?;
                    (!entry
                        .as_ref()
                        .is_some_and(|entry| entry.sections.starts_with(&old.sections)))
                    .then_some(old)
                })
                .flat_map(|entry| entry.sections.iter().map(|section| section.row)),
        )
    }

    pub(crate) fn compacted_index(&self) -> (Vec<(String, Section)>, Vec<(u64, Section)>) {
        let low = self
            .floor
            .blobs
            .iter()
            .map(|pinned| pinned.segment.row)
            .fold(self.floor.row, u64::min);
        let interiors = self
            .interiors
            .iter()
            .filter_map(|(first, page)| match page {
                Page::Cold(section) if section.row >= low => Some((first.clone(), *section)),
                _ => None,
            })
            .collect();
        let leaves = self
            .leaves
            .iter()
            .filter_map(|(first, page)| match page {
                Page::Cold(section) if section.row >= low => Some((*first, *section)),
                _ => None,
            })
            .collect();
        (interiors, leaves)
    }

    pub(crate) const fn leaves(&self) -> &BTreeMap<u64, Page> {
        &self.leaves
    }

    pub(crate) fn groups_within(&self, first: u64) -> Vec<(u64, (u64, u64))> {
        let end = self.leaf_end(first);
        self.groups
            .range((
                Bound::Included(first),
                end.map_or(Bound::Unbounded, Bound::Excluded),
            ))
            .map(|(row, group)| (*row, *group))
            .collect()
    }

    pub(crate) fn leafed(&mut self, first: u64, records: Vec<Record>) -> Result<(), StoreError> {
        let Some(Page::Cold(section)) = self.leaves.get(&first).copied() else {
            return Ok(());
        };
        let end = self.leaf_end(first);
        let within = |row: u64| row >= first && end.is_none_or(|end| row < end);
        for record in records {
            let Record::Groups { groups, chains } = record else {
                return Err(invalid(
                    "a group leaf holds a record that is not a group list",
                ));
            };
            for (row, rows, count) in groups {
                if !within(row) {
                    return Err(invalid(format!(
                        "group leaf {first} lists row {row} outside its range"
                    )));
                }
                self.groups.insert(row, (rows, count));
            }
            for (row, keyframe) in chains {
                if !within(keyframe) || keyframe > row {
                    return Err(invalid(format!(
                        "group leaf {first} chains row {row} to {keyframe} outside its range"
                    )));
                }
                self.chains.insert(row, keyframe);
            }
        }
        self.leaves.insert(first, Page::Loaded(section));
        Ok(())
    }

    pub(crate) const fn interiors(&self) -> &BTreeMap<String, Page> {
        &self.interiors
    }

    pub(crate) fn pages_within(&self, first: &str) -> Vec<(String, Section)> {
        let end = self.interior_end(first);
        self.pages
            .range::<str, _>((
                Bound::Included(first),
                end.map_or(Bound::Unbounded, |end| Bound::Excluded(end.as_str())),
            ))
            .map(|(first, page)| (first.clone(), page.section()))
            .collect()
    }

    pub(crate) fn interiored(
        &mut self,
        first: &str,
        records: Vec<Record>,
    ) -> Result<(), StoreError> {
        let Some(Page::Cold(section)) = self.interiors.get(first).copied() else {
            return Ok(());
        };
        let end = self.interior_end(first).cloned();
        let mut previous = String::new();
        let mut listed = Vec::with_capacity(records.len());
        for record in records {
            let Record::Index {
                first: rest,
                row,
                rows,
                shared,
            } = record
            else {
                return Err(invalid(
                    "an index interior holds a record that is not an index page",
                ));
            };
            let shared = usize::try_from(shared).map_err(invalid)?;
            let Some(prefix) = previous.get(..shared) else {
                return Err(invalid(format!(
                    "an index interior at row {} shares {shared} bytes of a shorter key",
                    section.row
                )));
            };
            let key = if crate::sim::mutated(crate::sim::Mutation::InteriorUnshared) {
                rest
            } else {
                format!("{prefix}{rest}")
            };
            if listed
                .last()
                .is_some_and(|(last, _): &(String, Section)| *last >= key)
                || end.as_ref().is_some_and(|end| key >= *end)
            {
                return Err(invalid(format!(
                    "index interior {first} lists page {key} out of order or outside its range"
                )));
            }
            previous.clone_from(&key);
            listed.push((key, Section { row, rows }));
        }
        let Some((lowest, _)) = listed.first_mut() else {
            return Err(invalid(format!("index interior {first} lists no page")));
        };
        if lowest.as_str() < first {
            return Err(invalid(format!(
                "index interior {first} lists page {lowest} below its range"
            )));
        }
        first.clone_into(lowest);
        for (key, section) in listed {
            self.pages.insert(key, Page::Cold(section));
        }
        self.interiors
            .insert(first.to_owned(), Page::Loaded(section));
        Ok(())
    }

    fn cold_page(&self, owner: &str) -> Option<(&String, Section)> {
        match self.page_of(owner) {
            Some((first, Page::Cold(section)))
                if self
                    .filters
                    .get(&section.row)
                    .is_none_or(|filter| filter.binary_search(&key_hash(owner)).is_ok()) =>
            {
                Some((first, *section))
            }
            _ => None,
        }
    }

    fn page_end(&self, first: &str) -> Option<&String> {
        let page = self
            .pages
            .range::<str, _>((Bound::Excluded(first), Bound::Unbounded))
            .next()
            .map(|(next, _)| next);
        match (page, self.interior_end(first)) {
            (Some(page), Some(interior)) => Some(page.min(interior)),
            (page, interior) => page.or(interior),
        }
    }

    fn defer(&mut self, record: &Record) -> Option<&mut Vec<Record>> {
        let owner = owner_of(record)?;
        self.unshelve_owner(owner);
        if !self.owners.contains_key(owner) {
            let waiting = Owner::Waiting {
                pending: Vec::new(),
            };
            let fresh = Owner::Warm {
                delta: Delta::default(),
                entry: Entry::default(),
            };
            let state = match self.resolve_runs(owner) {
                Resolution::Cold => waiting,
                Resolution::Indexed(entry) => Owner::Cold {
                    entry,
                    pending: Vec::new(),
                },
                Resolution::Absent => fresh,
                Resolution::Base if self.base_cold(owner) => waiting,
                Resolution::Base => match self.base_held.remove(owner) {
                    Some(entry) => Owner::Cold {
                        entry,
                        pending: Vec::new(),
                    },
                    None => fresh,
                },
            };
            self.owners.insert(owner.to_owned(), state);
        }
        match self.owners.get_mut(owner) {
            Some(Owner::Cold { pending, .. } | Owner::Waiting { pending }) => Some(pending),
            Some(Owner::Warm { delta, .. }) => {
                delta.note(record);
                None
            }
            None => None,
        }
    }

    fn base_cold(&self, owner: &str) -> bool {
        matches!(self.root, Some(Page::Cold(_)))
            || self.cold_interior(owner).is_some()
            || self.cold_page(owner).is_some()
    }

    fn resolve_runs(&self, owner: &str) -> Resolution {
        if (!blob_key(owner) || crate::sim::mutated(crate::sim::Mutation::BlobRunsSkipped))
            && self.blob_runs()
        {
            return Resolution::Base;
        }
        let slots: Vec<u64> = if crate::sim::mutated(crate::sim::Mutation::IndexRunsOldestWins) {
            self.runs.keys().copied().collect()
        } else {
            self.runs.keys().rev().copied().collect()
        };
        for slot in slots {
            let run = &self.runs[&slot];
            if run
                .chunks
                .values()
                .any(|chunk| matches!(chunk, Page::Cold(_)))
            {
                return Resolution::Cold;
            }
            let Some((_, page)) = run
                .pages
                .range::<str, _>((Bound::Unbounded, Bound::Included(owner)))
                .next_back()
            else {
                continue;
            };
            match page {
                Page::Cold(section) => {
                    if self
                        .filters
                        .get(&section.row)
                        .is_none_or(|filter| filter.binary_search(&key_hash(owner)).is_ok())
                    {
                        return Resolution::Cold;
                    }
                }
                Page::Loaded(_) => {
                    match self.run_entries.get(&slot).and_then(|held| held.get(owner)) {
                        Some(Indexed::Entry(entry)) => return Resolution::Indexed(entry.clone()),
                        Some(Indexed::Gone { .. }) => return Resolution::Absent,
                        None => {}
                    }
                }
            }
        }
        Resolution::Base
    }

    fn settle(&mut self, owner: &str) -> Result<(), StoreError> {
        let resolution = self.resolve_runs(owner);
        if matches!(resolution, Resolution::Cold)
            || (matches!(resolution, Resolution::Base) && self.base_cold(owner))
        {
            return Ok(());
        }
        let base = matches!(resolution, Resolution::Base);
        let entry = match resolution {
            Resolution::Indexed(entry) => Some(entry),
            Resolution::Base | Resolution::Absent | Resolution::Cold => None,
        };
        self.settled(owner, entry, base)
    }

    fn settled(&mut self, owner: &str, entry: Option<Entry>, base: bool) -> Result<(), StoreError> {
        if let Some(Owner::Waiting { .. }) = self.owners.get(owner)
            && let Some(Owner::Waiting { pending }) = self.owners.remove(owner)
        {
            for record in &pending {
                self.apply(record, None)?;
            }
        }
        if self.owners.contains_key(owner) {
            return Ok(());
        }
        let entry = if base {
            self.base_held.remove(owner)
        } else {
            entry
        };
        if let Some(entry) = entry {
            self.owners.insert(
                owner.to_owned(),
                Owner::Cold {
                    entry,
                    pending: Vec::new(),
                },
            );
        }
        Ok(())
    }

    fn settle_range(&mut self, first: &str, end: Option<&str>) -> Result<(), StoreError> {
        let range = (
            Bound::Included(first),
            end.map_or(Bound::Unbounded, Bound::Excluded),
        );
        let mut keys = self
            .owners
            .range::<str, _>(range)
            .filter(|(_, state)| matches!(state, Owner::Waiting { .. }))
            .map(|(owner, _)| owner.clone())
            .collect::<BTreeSet<_>>();
        keys.extend(
            self.base_held
                .range::<str, _>(range)
                .map(|(owner, _)| owner.clone()),
        );
        for held in self.run_entries.values() {
            keys.extend(held.range::<str, _>(range).map(|(owner, _)| owner.clone()));
        }
        for owner in keys {
            self.settle(&owner)?;
        }
        Ok(())
    }

    #[must_use]
    pub fn index_runs(&self) -> usize {
        self.runs.len()
    }

    #[must_use]
    pub fn index_run_entries(&self) -> u64 {
        self.runs.values().map(|run| run.entries).sum()
    }

    pub(crate) fn runs_writing(&self) -> bool {
        if self.runs.is_empty() {
            crate::Formats::writes(crate::Layout::IndexRuns)
                && !crate::Formats::writes(crate::Layout::Compacted)
        } else {
            !self.blob_runs()
        }
    }

    pub(crate) fn blob_runs(&self) -> bool {
        if self.runs.is_empty() {
            crate::Formats::writes(crate::Layout::BlobRuns) && !self.runs_writing()
        } else {
            self.runs.values().all(|run| run.blobs)
        }
    }

    pub(crate) fn routed(&self, owner: &str) -> bool {
        self.blob_runs()
            && blob_key(owner)
            && self.entry(owner).is_none_or(|entry| {
                entry.run != 0
                    || entry.sections.is_empty()
                    || matches!(entry.sections.as_slice(), [section] if self.placed.contains_key(&section.row))
            })
    }

    pub(crate) fn run_fresh(
        &self,
        written: &BTreeMap<String, Option<Entry>>,
    ) -> BTreeMap<String, Indexed> {
        let blobs = self.blob_runs();
        let base = !blobs && self.base_indexed();
        let mut fresh = BTreeMap::new();
        for (owner, entry) in written {
            if blobs && !self.routed(owner) {
                continue;
            }
            match entry {
                Some(entry) if Some(entry) == self.entry(owner) => {}
                Some(entry) if entry.sections.is_empty() => {}
                Some(entry) => {
                    fresh.insert(owner.clone(), Indexed::Entry(entry.clone()));
                }
                None => {
                    fresh.insert(owner.clone(), Indexed::Gone { base });
                }
            }
        }
        for (owner, entry) in self.unindexed_entries() {
            if blobs && !self.routed(&owner) {
                continue;
            }
            fresh.entry(owner).or_insert(Indexed::Entry(entry));
        }
        fresh
    }

    pub(crate) const fn index_run_list(&self) -> &BTreeMap<u64, IndexRun> {
        &self.runs
    }

    pub(crate) fn base_indexed(&self) -> bool {
        !self.pages.is_empty() || !self.interiors.is_empty()
    }

    pub(crate) fn unindexed_entries(&self) -> Vec<(String, Entry)> {
        self.owners
            .iter()
            .filter(|(_, state)| self.placed_owner(state))
            .filter_map(|(owner, state)| match state {
                Owner::Cold { entry, .. } | Owner::Warm { entry, .. } => {
                    Some((owner.clone(), entry.clone()))
                }
                Owner::Waiting { .. } => None,
            })
            .collect()
    }

    pub(crate) fn run_merge(&self, fresh: u64) -> Vec<u64> {
        if crate::sim::mutated(crate::sim::Mutation::IndexRunsUnmerged) {
            return Vec::new();
        }
        let whole = crate::sim::mutated(crate::sim::Mutation::IndexRunsWhole);
        let mut newer = fresh;
        let mut merged = Vec::new();
        let sealed = self.blob_runs();
        for (slot, run) in self.runs.iter().rev() {
            if !whole && run.entries > 2 * newer {
                break;
            }
            if sealed && newer + run.entries > SEALED_RUN_ENTRIES {
                break;
            }
            newer += run.entries;
            merged.push(*slot);
        }
        merged
    }

    pub(crate) fn merging_cold(&self, slots: &[u64]) -> (bool, Vec<(u64, String, Section)>) {
        let chunks = slots.iter().any(|slot| {
            self.runs[slot]
                .chunks
                .values()
                .any(|chunk| matches!(chunk, Page::Cold(_)))
        });
        let pages = slots
            .iter()
            .flat_map(|slot| {
                self.runs[slot]
                    .pages
                    .iter()
                    .filter_map(|(first, page)| match page {
                        Page::Cold(section) => Some((*slot, first.clone(), *section)),
                        Page::Loaded(_) => None,
                    })
            })
            .collect();
        (chunks, pages)
    }

    pub(crate) fn run_held(&self, slot: u64) -> Option<&BTreeMap<String, Indexed>> {
        self.run_entries.get(&slot)
    }

    pub(crate) fn runs_indexed(
        &mut self,
        runs: BTreeMap<u64, IndexRun>,
        merged: &[u64],
        written: Option<(u64, BTreeMap<String, Indexed>)>,
    ) {
        for slot in merged {
            self.run_entries.remove(slot);
        }
        self.runs = runs;
        if let Some((slot, held)) = written {
            for (owner, indexed) in &held {
                if let Indexed::Entry(_) = indexed
                    && let Some(Owner::Cold { entry, .. } | Owner::Warm { entry, .. }) =
                        self.owners.get_mut(owner)
                {
                    entry.run = slot;
                }
            }
            if self.blob_runs() && held.len() as u64 >= SEALED_RUN_ENTRIES / 8 {
                self.run_sealed(slot, &held);
            } else {
                self.run_entries.insert(slot, held);
            }
        }
    }

    fn run_sealed(&mut self, slot: u64, held: &BTreeMap<String, Indexed>) {
        let Some(run) = self.runs.get_mut(&slot) else {
            return;
        };
        let firsts = run.pages.keys().cloned().collect::<Vec<_>>();
        for (at, first) in firsts.iter().enumerate() {
            let section = run.pages[first].section();
            let range = (
                Bound::Included(first.as_str()),
                firsts
                    .get(at + 1)
                    .map_or(Bound::Unbounded, |end| Bound::Excluded(end.as_str())),
            );
            let mut prints = held
                .range::<str, _>(range)
                .map(|(owner, _)| key_hash(owner))
                .collect::<Vec<_>>();
            prints.sort_unstable();
            prints.dedup();
            self.filters.insert(section.row, prints.into_boxed_slice());
            run.pages.insert(first.clone(), Page::Cold(section));
        }
    }

    pub(crate) fn cold_run_chunks(&self) -> Vec<(u64, String, Section)> {
        self.runs
            .iter()
            .flat_map(|(slot, run)| {
                run.chunks.iter().filter_map(|(first, page)| match page {
                    Page::Cold(section) => Some((*slot, first.clone(), *section)),
                    Page::Loaded(_) => None,
                })
            })
            .collect()
    }

    pub(crate) fn cold_run_pages<'a>(
        &self,
        owners: impl IntoIterator<Item = &'a str>,
    ) -> Vec<(u64, String, Section)> {
        self.cold_run_sought(owners).into_keys().collect()
    }

    pub(crate) fn cold_run_sought<'a>(
        &self,
        owners: impl IntoIterator<Item = &'a str>,
    ) -> BTreeMap<(u64, String, Section), Vec<String>> {
        let mut cold = BTreeMap::<_, Vec<String>>::new();
        let blobs = self.blob_runs();
        let skipped = crate::sim::mutated(crate::sim::Mutation::BlobRunsSkipped);
        for owner in owners {
            if blobs && (skipped || !blob_key(owner)) {
                continue;
            }
            if matches!(
                self.owners.get(owner),
                Some(Owner::Cold { .. } | Owner::Warm { .. })
            ) {
                continue;
            }
            if let Some((slot, first, section)) = self.run_seek(owner) {
                let sought = cold.entry((slot, first.to_owned(), section)).or_default();
                if !sought.iter().any(|known| known == owner) {
                    sought.push(owner.to_owned());
                }
            }
        }
        cold
    }

    fn run_seek(&self, owner: &str) -> Option<(u64, &str, Section)> {
        for (slot, run) in self.runs.iter().rev() {
            let Some((first, page)) = run
                .pages
                .range::<str, _>((Bound::Unbounded, Bound::Included(owner)))
                .next_back()
            else {
                continue;
            };
            match page {
                Page::Cold(section) => {
                    if self
                        .filters
                        .get(&section.row)
                        .is_none_or(|filter| filter.binary_search(&key_hash(owner)).is_ok())
                    {
                        return Some((*slot, first, *section));
                    }
                }
                Page::Loaded(_) => {
                    let held = self
                        .run_entries
                        .get(slot)
                        .is_some_and(|held| held.contains_key(owner));
                    if held {
                        return None;
                    }
                }
            }
        }
        None
    }

    pub(crate) fn run_sought(
        &mut self,
        slot: u64,
        first: &str,
        records: Vec<Record>,
        sought: &[String],
    ) -> Result<(), StoreError> {
        if !self.blob_runs() {
            return self.run_paged(slot, first, records);
        }
        let Some(run) = self.runs.get(&slot) else {
            return Ok(());
        };
        if !matches!(run.pages.get(first), Some(Page::Cold(_))) {
            return Ok(());
        }
        let end = run
            .pages
            .range::<str, _>((Bound::Excluded(first), Bound::Unbounded))
            .next()
            .map(|(next, _)| next.clone());
        let mut found = Vec::with_capacity(sought.len());
        for record in &records {
            let (Record::Owner { owner, .. } | Record::Gone { owner, .. }) = record else {
                continue;
            };
            if !sought.contains(owner) {
                continue;
            }
            match run_owner(slot, first, end.as_deref(), record.clone())? {
                (owner, Indexed::Entry(entry)) => found.push((owner, entry)),
                (_, Indexed::Gone { .. }) => return self.run_paged(slot, first, records),
            }
        }
        if found.len() < sought.len() {
            return self.run_paged(slot, first, records);
        }
        drop(records);
        for (owner, entry) in found {
            self.settled(&owner, Some(entry), false)?;
        }
        Ok(())
    }

    pub(crate) fn cold_run_range(&self, low: &str, high: &str) -> Vec<(u64, String, Section)> {
        let mut cold = BTreeSet::new();
        if self.blob_runs() {
            return Vec::new();
        }
        for (slot, run) in &self.runs {
            let below = run
                .pages
                .range::<str, _>((Bound::Unbounded, Bound::Included(low)))
                .next_back();
            let within = run
                .pages
                .range::<str, _>((Bound::Excluded(low), Bound::Excluded(high)));
            for (first, page) in below.into_iter().chain(within) {
                if let Page::Cold(section) = page {
                    cold.insert((*slot, first.clone(), *section));
                }
            }
        }
        cold.into_iter().collect()
    }

    pub(crate) fn cold_record_run_pages(&self, records: &[Record]) -> Vec<(u64, String, Section)> {
        if self.runs.is_empty() {
            return Vec::new();
        }
        self.cold_run_pages(
            records.iter().filter_map(owner_of).filter(|owner| {
                matches!(self.owners.get(*owner), None | Some(Owner::Waiting { .. }))
            }),
        )
    }

    pub(crate) fn record_run_owners<'a>(&self, records: &'a [Record]) -> Vec<&'a str> {
        if self.runs.is_empty() {
            return Vec::new();
        }
        records
            .iter()
            .filter_map(owner_of)
            .filter(|owner| matches!(self.owners.get(*owner), None | Some(Owner::Waiting { .. })))
            .collect()
    }

    pub(crate) fn all_cold_run_pages(&self) -> Vec<(u64, String, Section)> {
        self.runs
            .iter()
            .flat_map(|(slot, run)| {
                run.pages.iter().filter_map(|(first, page)| match page {
                    Page::Cold(section) => Some((*slot, first.clone(), *section)),
                    Page::Loaded(_) => None,
                })
            })
            .collect()
    }

    pub(crate) fn run_chunked(
        &mut self,
        slot: u64,
        first: &str,
        records: Vec<Record>,
    ) -> Result<(), StoreError> {
        let Some(run) = self.runs.get_mut(&slot) else {
            return Ok(());
        };
        let Some(Page::Cold(section)) = run.chunks.get(first).copied() else {
            return Ok(());
        };
        let end = run
            .chunks
            .range::<str, _>((Bound::Excluded(first), Bound::Unbounded))
            .next()
            .map(|(next, _)| next.clone());
        let mut filters = Vec::new();
        for record in records {
            let (page, row, rows) = match record {
                Record::Index {
                    first: page,
                    row,
                    rows,
                    shared: 0,
                } => (page, row, rows),
                Record::RunPage {
                    first: page,
                    row,
                    rows,
                    prints,
                } => {
                    let Some(prints) = printed(&prints) else {
                        return Err(invalid(format!(
                            "run {slot} chunk {first} lists page {page} with unreadable prints"
                        )));
                    };
                    filters.push((row, prints));
                    (page, row, rows)
                }
                _ => {
                    return Err(invalid(format!(
                        "run {slot} chunk {first} holds a record that is not an index page"
                    )));
                }
            };
            if page.as_str() < first || end.as_ref().is_some_and(|end| page >= *end) {
                return Err(invalid(format!(
                    "run {slot} chunk {first} lists page {page} outside its range"
                )));
            }
            run.pages.insert(page, Page::Cold(Section { row, rows }));
        }
        run.chunks.insert(first.to_owned(), Page::Loaded(section));
        drop(end);
        self.filters.extend(filters);
        self.settle_range("", None)
    }

    fn base_held_in(&self, first: &str) -> Vec<String> {
        let end = self.page_end(first);
        self.base_held
            .range::<str, _>((
                Bound::Included(first),
                end.map_or(Bound::Unbounded, |end| Bound::Excluded(end.as_str())),
            ))
            .map(|(owner, _)| owner.clone())
            .collect()
    }

    pub(crate) fn run_paged(
        &mut self,
        slot: u64,
        first: &str,
        records: Vec<Record>,
    ) -> Result<(), StoreError> {
        let Some(run) = self.runs.get_mut(&slot) else {
            return Ok(());
        };
        let Some(Page::Cold(section)) = run.pages.get(first).copied() else {
            return Ok(());
        };
        let end = run
            .pages
            .range::<str, _>((Bound::Excluded(first), Bound::Unbounded))
            .next()
            .map(|(next, _)| next.clone());
        run.pages.insert(first.to_owned(), Page::Loaded(section));
        self.filters.remove(&section.row);
        let held = self.run_entries.entry(slot).or_default();
        for record in records {
            let (owner, indexed) = run_owner(slot, first, end.as_deref(), record)?;
            held.insert(owner, indexed);
        }
        self.settle_range(first, end.as_deref())
    }

    pub(crate) fn unpaged(&self, owner: &str) -> Option<(String, Section)> {
        self.cold_page(owner)
            .map(|(first, section)| (first.clone(), section))
    }

    pub(crate) fn group_pages(&self, records: &[Record]) -> Vec<(String, Section)> {
        if !self.interiors.is_empty() {
            return Vec::new();
        }
        let mut pages = BTreeMap::new();
        for owner in records.iter().filter_map(owner_of) {
            if matches!(self.owners.get(owner), None | Some(Owner::Waiting { .. }))
                && let Some((first, section)) = self.cold_page(owner)
            {
                pages.insert(first, section);
            }
        }
        pages
            .into_iter()
            .map(|(first, section)| (first.clone(), section))
            .collect()
    }

    pub(crate) const fn cold_root(&self) -> Option<Section> {
        match self.root {
            Some(Page::Cold(section)) => Some(section),
            Some(Page::Loaded(_)) | None => None,
        }
    }

    pub(crate) fn rooted(&mut self, records: Vec<Record>) -> Result<(), StoreError> {
        let Some(Page::Cold(section)) = self.root else {
            return Ok(());
        };
        let mut slot = None;
        for record in records {
            match record {
                Record::Run {
                    slot: listed,
                    entries,
                    blobs,
                } => {
                    if slot.is_some_and(|last| last >= listed) {
                        return Err(invalid(format!(
                            "an index root lists run {listed} after run {}",
                            slot.unwrap_or_default()
                        )));
                    }
                    slot = Some(listed);
                    self.runs.insert(
                        listed,
                        IndexRun {
                            entries,
                            blobs,
                            ..IndexRun::default()
                        },
                    );
                }
                Record::RunChunk { first, row, rows } => {
                    let Some(run) = slot.and_then(|slot| self.runs.get_mut(&slot)) else {
                        return Err(invalid(format!(
                            "an index root lists run chunk {first} before any run"
                        )));
                    };
                    run.chunks.insert(first, Page::Cold(Section { row, rows }));
                }
                Record::Groups { groups, chains } => {
                    self.groups = groups
                        .into_iter()
                        .map(|(row, rows, count)| (row, (rows, count)))
                        .collect();
                    self.chains.extend(chains);
                }
                Record::Index {
                    first,
                    row,
                    rows,
                    shared: 0,
                } => {
                    self.pages.insert(first, Page::Cold(Section { row, rows }));
                }
                Record::Interior { first, row, rows } => {
                    self.interiors
                        .insert(first, Page::Cold(Section { row, rows }));
                }
                Record::Leaf { first, row, rows } => {
                    self.leaves.insert(first, Page::Cold(Section { row, rows }));
                }
                _ => {
                    return Err(invalid(
                        "an index root holds a record that is not an index page or a group",
                    ));
                }
            }
        }
        self.root = Some(Page::Loaded(section));
        Ok(())
    }

    pub(crate) fn indexed(
        &self,
        interiors: &BTreeMap<String, Page>,
        pages: &BTreeMap<String, Page>,
        (leaves, groups): (&BTreeMap<u64, Page>, &BTreeMap<u64, (u64, u64)>),
    ) -> Option<Section> {
        let Some(Page::Loaded(section)) = self.root else {
            return None;
        };
        let same = |ours: &BTreeMap<String, Page>, theirs: &BTreeMap<String, Page>| {
            ours.len() == theirs.len()
                && ours
                    .iter()
                    .zip(theirs)
                    .all(|((first, page), (other, kept))| {
                        first == other && page.section() == kept.section()
                    })
        };
        (self.groups == *groups
            && self.leaves.len() == leaves.len()
            && self
                .leaves
                .iter()
                .zip(leaves)
                .all(|((first, page), (other, kept))| {
                    first == other && page.section() == kept.section()
                })
            && same(&self.interiors, interiors)
            && (!interiors.is_empty() || same(&self.pages, pages)))
        .then_some(section)
    }

    pub(crate) fn root_section(&self) -> Option<Section> {
        self.root.map(Page::section)
    }

    pub(crate) fn cold_pages(&self) -> Vec<(String, Section)> {
        self.pages
            .iter()
            .filter_map(|(first, page)| match page {
                Page::Cold(section) => Some((first.clone(), *section)),
                Page::Loaded(_) => None,
            })
            .collect()
    }

    pub(crate) fn unlisted(&self) -> Vec<(String, Section)> {
        if self.runs_writing() {
            return Vec::new();
        }
        let mut pages = BTreeMap::new();
        for (owner, state) in &self.owners {
            if matches!(state, Owner::Warm { delta, .. } if !delta.is_empty())
                && !self.routed(owner)
                && let Some((first, Page::Cold(section))) = self.page_of(owner)
            {
                pages.insert(first.clone(), *section);
            }
        }
        for owner in self.unindexed() {
            if !self.routed(owner)
                && let Some((first, Page::Cold(section))) = self.page_of(owner)
            {
                pages.insert(first.clone(), *section);
            }
        }
        pages.into_iter().collect()
    }

    pub(crate) fn paged(&mut self, first: &str, records: Vec<Record>) -> Result<(), StoreError> {
        let Some(page) = self.pages.get_mut(first) else {
            return Ok(());
        };
        let Page::Cold(section) = *page else {
            return Ok(());
        };
        *page = Page::Loaded(section);
        self.filters.remove(&section.row);
        let end = self.page_end(first).cloned();
        for record in records {
            let Record::Owner {
                checkpoint,
                full,
                legacy,
                owner,
                sections,
                written,
            } = record
            else {
                return Err(invalid("an index page holds a record that is not an owner"));
            };
            if owner.as_str() < first || end.as_ref().is_some_and(|end| owner >= *end) {
                return Err(invalid(format!(
                    "index page {first} holds owner {owner} outside its range"
                )));
            }
            let entry = Entry {
                checkpoint,
                full,
                legacy,
                sections: sections
                    .into_iter()
                    .map(|(row, rows)| Section { row, rows })
                    .collect(),
                written,
                run: 0,
            };
            if !self.runs.is_empty() {
                if !matches!(
                    self.owners.get(&owner),
                    Some(Owner::Cold { .. } | Owner::Warm { .. })
                ) {
                    self.base_held.insert(owner, entry);
                }
                continue;
            }
            let pending = match self.owners.remove(&owner) {
                None => Vec::new(),
                Some(Owner::Waiting { pending }) => pending,
                Some(_) => {
                    return Err(invalid(format!(
                        "owner {owner} was loaded before its index page"
                    )));
                }
            };
            self.owners.insert(owner, Owner::Cold { entry, pending });
        }
        if !self.runs.is_empty() {
            return self.settle_range(first, end.as_deref());
        }
        let fresh = self
            .owners
            .range::<str, _>((
                Bound::Included(first),
                end.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
            ))
            .filter(|(_, state)| matches!(state, Owner::Waiting { .. }))
            .map(|(owner, _)| owner.clone())
            .collect::<Vec<_>>();
        for owner in fresh {
            if let Some(Owner::Waiting { pending }) = self.owners.remove(&owner) {
                for record in &pending {
                    self.apply(record, None)?;
                }
            }
        }
        Ok(())
    }

    fn shelf_of(&self, owner: &str) -> Option<u64> {
        self.shelved
            .iter()
            .find(|(_, shelf)| shelf.position(owner).is_ok())
            .map(|(row, _)| *row)
    }

    fn unshelve_row(&mut self, row: u64) {
        let Some(shelf) = self.shelved.remove(&row) else {
            return;
        };
        let Some((rows, count)) = self.placed.get(&row).copied() else {
            panic!("turn log shelved row {row}, which it did not place since the last snapshot");
        };
        assert!(
            count == shelf.len() as u64,
            "turn log shelved {} owners of row {row}, which holds {count}",
            shelf.len()
        );
        let section = Section { row, rows };
        for (index, bytes) in shelf.bytes.iter().enumerate() {
            let owner = shelf.key(index);
            assert!(
                !self.owners.contains_key(&owner),
                "turn log owner {owner} is resident while its row {row} is shelved"
            );
            self.owners.insert(
                owner,
                Owner::Cold {
                    entry: Entry {
                        checkpoint: false,
                        full: *bytes,
                        legacy: false,
                        sections: vec![section],
                        written: *bytes,
                        run: 0,
                    },
                    pending: Vec::new(),
                },
            );
        }
    }

    pub(crate) fn unshelve_owner(&mut self, owner: &str) {
        if owner.contains('\n')
            && !self.owners.contains_key(owner)
            && let Some(row) = self.shelf_of(owner)
        {
            self.unshelve_row(row);
        }
    }

    pub(crate) fn unshelve_state(&mut self, state: &str) {
        let rows = self
            .shelved
            .iter()
            .filter(|(_, shelf)| shelf.holds_state(state))
            .map(|(row, _)| *row)
            .collect::<Vec<_>>();
        for row in rows {
            self.unshelve_row(row);
        }
    }

    pub(crate) fn unshelve_all(&mut self) {
        let rows = self.shelved.keys().copied().collect::<Vec<_>>();
        for row in rows {
            self.unshelve_row(row);
        }
    }

    fn shelve(&mut self) {
        if crate::sim::mutated(crate::sim::Mutation::PlacedStayResident) {
            return;
        }
        let mut rows: BTreeMap<u64, (bool, Vec<(&String, u64)>)> = BTreeMap::new();
        for (owner, state) in &self.owners {
            let (Owner::Cold { entry, .. } | Owner::Warm { entry, .. }) = state else {
                continue;
            };
            let [section] = entry.sections.as_slice() else {
                continue;
            };
            if !self.placed.contains_key(&section.row) {
                continue;
            }
            let clean = matches!(state, Owner::Cold { entry, pending } if pending.is_empty() && !entry.legacy && !entry.checkpoint && entry.full == entry.written);
            let row = rows.entry(section.row).or_insert((true, Vec::new()));
            row.0 &= clean;
            row.1.push((owner, entry.full));
        }
        let mut shelves = Vec::new();
        for (row, (clean, owners)) in rows {
            let placed = self.placed.get(&row).map(|(_, count)| *count);
            if !clean || placed != Some(owners.len() as u64) {
                continue;
            }
            shelves.push((row, Shelf::new(owners.into_iter())));
        }
        for (row, shelf) in shelves {
            for index in 0..shelf.len() {
                self.owners.remove(&shelf.key(index));
            }
            self.shelved.insert(row, shelf);
        }
    }

    #[must_use]
    pub fn resident_owners(&self) -> usize {
        self.owners.len()
    }

    pub(crate) fn cold_owners(&self) -> Vec<String> {
        self.owners
            .iter()
            .filter(|(_, state)| matches!(state, Owner::Cold { .. }))
            .map(|(owner, _)| owner.clone())
            .collect()
    }

    pub(crate) fn cold(&self, owner: &str) -> Option<&[Section]> {
        match self.owners.get(owner) {
            Some(Owner::Cold { entry, .. }) => Some(&entry.sections),
            _ => None,
        }
    }

    pub(crate) fn warm(
        &mut self,
        owner: &str,
        groups: Vec<(Section, Vec<Record>)>,
    ) -> Result<(), StoreError> {
        let mut pendings = Vec::new();
        let Some(Owner::Cold { entry, pending }) = self.owners.remove(owner) else {
            return Ok(());
        };
        pendings.push(pending);
        self.warmed.push(owner.to_owned());
        let legacy = entry.legacy;
        self.owners.insert(
            owner.to_owned(),
            Owner::Warm {
                delta: Delta {
                    checkpoint: legacy,
                    ..Delta::default()
                },
                entry,
            },
        );
        let mut joined: BTreeMap<String, Section> = BTreeMap::new();
        for (section, records) in groups {
            for record in records {
                if legacy {
                    if legacy_owner_of(&record) != Some(owner) {
                        continue;
                    }
                    if let Record::Stored { key, .. } = &record
                        && key != owner
                    {
                        if self.owners.contains_key(key) {
                            continue;
                        }
                        self.owners.insert(
                            key.clone(),
                            Owner::Warm {
                                delta: Delta {
                                    keys: BTreeSet::from([key.clone()]),
                                    ..Delta::default()
                                },
                                entry: Entry::default(),
                            },
                        );
                    }
                    self.take(record, None)?;
                    continue;
                }
                let Some(other) = owner_of(&record) else {
                    continue;
                };
                let take = if other == owner {
                    true
                } else if let Some(at) = joined.get(other) {
                    *at == section
                } else if matches!(self.owners.get(other), Some(Owner::Cold { entry, .. }) if entry.sections.as_slice() == [section] && !entry.legacy)
                {
                    if let Some(Owner::Cold { entry, pending }) = self.owners.remove(other) {
                        pendings.push(pending);
                        self.warmed.push(other.to_owned());
                        self.owners.insert(
                            other.to_owned(),
                            Owner::Warm {
                                delta: Delta::default(),
                                entry,
                            },
                        );
                    }
                    joined.insert(other.to_owned(), section);
                    true
                } else {
                    false
                };
                if take {
                    self.take(record, None)?;
                }
            }
        }
        for pending in pendings {
            for record in &pending {
                self.apply(record, None)?;
            }
        }
        Ok(())
    }

    pub(crate) fn touch(&mut self, state: &str) {
        let known = self
            .owners
            .range::<str, _>((Bound::Included(state), Bound::Unbounded))
            .next()
            .is_some_and(|(owner, _)| {
                owner
                    .strip_prefix(state)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('\n'))
            });
        if known && !self.read.contains(state) {
            self.read.insert(state.to_owned());
        }
        let keys = format!("{state}\n");
        if known && !state.contains('\n') && !self.read.contains(&keys) {
            self.read.insert(keys);
        }
    }

    pub(crate) fn read_owner(&mut self, owner: &str) {
        if self.owners.contains_key(owner) && !self.read.contains(owner) {
            self.read.insert(owner.to_owned());
        }
    }

    pub(crate) fn take_warmed(&mut self) -> Vec<String> {
        std::mem::take(&mut self.warmed)
    }

    pub(crate) fn cool(&mut self, owners: &[String]) {
        for owner in owners {
            let Some(end) = owner.find('\n') else {
                continue;
            };
            let clean = matches!(self.owners.get(owner), Some(Owner::Warm { delta, entry }) if delta.is_empty() && !entry.legacy && !entry.sections.is_empty());
            if !clean || end == 0 {
                continue;
            }
            let Some(Owner::Warm { entry, .. }) = self.owners.remove(owner) else {
                continue;
            };
            self.stored.remove(owner);
            self.dead.remove(owner);
            self.owners.insert(
                owner.clone(),
                Owner::Cold {
                    entry,
                    pending: Vec::new(),
                },
            );
        }
    }

    pub(crate) fn evict(&mut self) {
        self.warmed.clear();
        let read = std::mem::take(&mut self.read);
        let evicted = self
            .owners
            .iter()
            .filter(|(owner, state)| {
                matches!(state, Owner::Warm { delta, entry } if delta.is_empty() && !entry.legacy && !entry.sections.is_empty())
                    // A state owner holding a checkpoint stays warm: every commit reads its
                    // revision, and cooling it would reload the checkpoint on the next one.
                    // Warm, it is always written as a full snapshot, so the
                    // session_reads_last_section canary cools it to reach the cold delta
                    // write that reading only the last section would lose.
                    && (owner.contains('\n')
                        || !self.checkpoints.contains_key(owner.as_str())
                        || crate::sim::mutated(crate::sim::Mutation::SessionReadsLastSection))
                    && !read.contains(owner.as_str())
                    && !owner
                        .find('\n')
                        .is_some_and(|end| read.contains(&owner[..=end]))
            })
            .map(|(owner, _)| owner.clone())
            .collect::<Vec<_>>();
        for owner in evicted {
            let Some(Owner::Warm { entry, .. }) = self.owners.remove(&owner) else {
                continue;
            };
            if owner.contains('\n') {
                self.stored.remove(&owner);
                self.dead.remove(&owner);
            } else {
                if self.checkpoints.remove(&owner).is_some() {
                    self.marks.remove(&owner);
                }
                let cells = self
                    .cells
                    .range((owner.clone(), 0)..=(owner.clone(), u64::MAX))
                    .map(|(cell, _)| cell.clone())
                    .collect::<Vec<_>>();
                for cell in cells {
                    self.cells.remove(&cell);
                }
            }
            self.owners.insert(
                owner,
                Owner::Cold {
                    entry,
                    pending: Vec::new(),
                },
            );
        }
        let idle = self
            .pages
            .iter()
            .filter_map(|(first, page)| match page {
                Page::Loaded(section) => Some((first.clone(), *section)),
                Page::Cold(_) => None,
            })
            .filter(|(first, _)| {
                let end = self.page_end(first);
                let held_clean = self
                    .base_held
                    .range::<str, _>((
                        Bound::Included(first.as_str()),
                        end.map_or(Bound::Unbounded, |end| Bound::Excluded(end.as_str())),
                    ))
                    .all(|(_, entry)| !entry.legacy && !entry.sections.is_empty());
                held_clean
                    && self.page_owners(first).all(|(_, state)| {
                    let listed = !self.placed_owner(state);
                    let pins = crate::sim::mutated(crate::sim::Mutation::UnindexedPinsPages);
                    (!listed && !pins)
                        || (listed
                            && matches!(state, Owner::Cold { entry, pending } if pending.is_empty() && !entry.legacy && !entry.sections.is_empty()))
                })
            })
            .collect::<Vec<_>>();
        for (first, section) in idle {
            let owners = self
                .page_owners(&first)
                .filter(|(_, state)| !self.placed_owner(state))
                .map(|(owner, _)| owner.clone())
                .collect::<Vec<_>>();
            let held = self.base_held_in(&first);
            let mut filter = owners
                .iter()
                .chain(
                    held.iter()
                        .filter(|_| !crate::sim::mutated(crate::sim::Mutation::EvictOmitsBaseHeld)),
                )
                .map(|owner| key_hash(owner))
                .collect::<Vec<_>>();
            filter.sort_unstable();
            filter.dedup();
            for owner in owners {
                self.owners.remove(&owner);
            }
            for owner in held {
                self.base_held.remove(&owner);
            }
            self.filters.insert(section.row, filter.into_boxed_slice());
            self.pages.insert(first, Page::Cold(section));
        }
        self.evict_runs();
        self.evict_leaves();
        self.shelve();
    }

    fn evict_leaves(&mut self) {
        if crate::sim::mutated(crate::sim::Mutation::LeavesResident) {
            return;
        }
        let Some(&last) = self.leaves.keys().next_back() else {
            return;
        };
        let loaded = self
            .leaves
            .iter()
            .filter_map(|(first, page)| match page {
                Page::Loaded(section) if *first != last => Some((*first, *section)),
                _ => None,
            })
            .collect::<Vec<_>>();
        for (first, section) in loaded {
            let end = self
                .leaf_end(first)
                .expect("a group leaf before the last ends at the next");
            let within = first..end;
            let crossed = self
                .chains
                .range(within.clone())
                .any(|(_, keyframe)| !within.contains(keyframe))
                || self
                    .chains
                    .range(end..)
                    .any(|(_, keyframe)| within.contains(keyframe))
                || self.placed.range(within.clone()).next().is_some();
            if crossed {
                continue;
            }
            let rows = self
                .groups
                .range(within.clone())
                .map(|(row, _)| *row)
                .collect::<Vec<_>>();
            for row in rows {
                self.groups.remove(&row);
            }
            let chained = self
                .chains
                .range(within)
                .map(|(row, _)| *row)
                .collect::<Vec<_>>();
            for row in chained {
                self.chains.remove(&row);
            }
            self.leaves.insert(first, Page::Cold(section));
        }
    }

    fn evict_runs(&mut self) {
        if self.blob_runs() {
            let sealed = self
                .owners
                .iter()
                .filter(|(owner, state)| self.sealed_owner(owner, state))
                .map(|(owner, _)| owner.clone())
                .collect::<Vec<_>>();
            for owner in sealed {
                self.owners.remove(&owner);
            }
        }
        let mut idle = Vec::new();
        for (slot, run) in &self.runs {
            let Some(held) = self.run_entries.get(slot) else {
                continue;
            };
            let firsts = run.pages.keys().collect::<Vec<_>>();
            for (at, first) in firsts.iter().enumerate() {
                let Some(Page::Loaded(section)) = run.pages.get(*first).copied() else {
                    continue;
                };
                let end = firsts.get(at + 1).map(|next| next.as_str());
                let keys = held
                    .range::<str, _>((
                        Bound::Included(first.as_str()),
                        end.map_or(Bound::Unbounded, Bound::Excluded),
                    ))
                    .map(|(owner, _)| owner.clone())
                    .collect::<Vec<_>>();
                let quiet = keys.iter().all(|owner| match self.owners.get(owner) {
                    None => true,
                    Some(Owner::Waiting { .. }) => false,
                    Some(Owner::Warm { entry, .. }) => entry.run != *slot,
                    Some(Owner::Cold { entry, pending }) => {
                        entry.run != *slot
                            || (pending.is_empty() && !entry.legacy && !entry.sections.is_empty())
                    }
                });
                if quiet {
                    idle.push((*slot, (*first).clone(), section, keys));
                }
            }
        }
        for (slot, first, section, keys) in idle {
            let mut filter = keys.iter().map(|owner| key_hash(owner)).collect::<Vec<_>>();
            filter.sort_unstable();
            for owner in &keys {
                if matches!(self.owners.get(owner), Some(Owner::Cold { entry, .. }) if entry.run == slot)
                {
                    self.owners.remove(owner);
                }
                if let Some(held) = self.run_entries.get_mut(&slot) {
                    held.remove(owner);
                }
            }
            self.filters.insert(section.row, filter.into_boxed_slice());
            if let Some(run) = self.runs.get_mut(&slot) {
                run.pages.insert(first, Page::Cold(section));
            }
        }
    }

    fn sealed_owner(&self, owner: &str, state: &Owner) -> bool {
        matches!(state, Owner::Cold { entry, pending } if pending.is_empty() && !entry.legacy && !entry.sections.is_empty() && self.run_printed(entry.run, owner))
    }

    fn run_printed(&self, slot: u64, owner: &str) -> bool {
        if slot == 0 || !blob_key(owner) {
            return false;
        }
        let Some(run) = self.runs.get(&slot) else {
            return false;
        };
        let Some((_, Page::Cold(section))) = run
            .pages
            .range::<str, _>((Bound::Unbounded, Bound::Included(owner)))
            .next_back()
        else {
            return false;
        };
        self.filters
            .get(&section.row)
            .is_some_and(|filter| filter.binary_search(&key_hash(owner)).is_ok())
    }

    fn placed_owner(&self, state: &Owner) -> bool {
        matches!(state, Owner::Cold { entry, .. } | Owner::Warm { entry, .. }
            if matches!(entry.sections.as_slice(), [section] if self.placed.contains_key(&section.row)))
    }

    fn unindexed(&self) -> impl Iterator<Item = &String> {
        self.owners
            .iter()
            .filter(|(_, state)| self.placed_owner(state))
            .map(|(owner, _)| owner)
    }

    fn page_owners(&self, first: &str) -> impl Iterator<Item = (&String, &Owner)> {
        let end = self.page_end(first);
        self.owners
            .range::<str, _>((
                Bound::Included(first),
                end.map_or(Bound::Unbounded, |end| Bound::Excluded(end.as_str())),
            ))
            .filter(|(_, state)| {
                !matches!(state, Owner::Cold { entry, .. } | Owner::Warm { entry, .. } if entry.run != 0)
            })
    }

    pub(crate) fn is_legacy(&self, owner: &str) -> bool {
        matches!(self.owners.get(owner), Some(Owner::Cold { entry, .. }) if entry.legacy)
    }

    pub(crate) fn cold_keys(&self, state: &str) -> Vec<String> {
        let (low, high) = (format!("{state}\n"), format!("{state}\u{b}"));
        self.owners
            .range::<str, _>((
                Bound::Included(low.as_str()),
                Bound::Excluded(high.as_str()),
            ))
            .filter(|(_, owner)| !matches!(owner, Owner::Warm { .. }))
            .map(|(key, _)| key.clone())
            .collect()
    }

    pub(crate) fn key_pages(&self, state: &str) -> Vec<(String, Section)> {
        let (low, high) = (format!("{state}\n"), format!("{state}\u{b}"));
        self.page_of(&low)
            .into_iter()
            .chain(self.pages.range::<str, _>((
                Bound::Excluded(low.as_str()),
                Bound::Excluded(high.as_str()),
            )))
            .filter_map(|(first, page)| match page {
                Page::Cold(section) => Some((first.clone(), *section)),
                Page::Loaded(_) => None,
            })
            .collect()
    }

    fn complete(&self, state: &str) -> bool {
        let (low, high) = (format!("{state}\n"), format!("{state}\u{b}"));
        self.shelved.is_empty()
            && self.cold_root().is_none()
            && !matches!(
                self.owners.get(state),
                Some(Owner::Cold { .. } | Owner::Waiting { .. })
            )
            && !self.base_held.contains_key(state)
            && self
                .base_held
                .range::<str, _>((
                    Bound::Included(low.as_str()),
                    Bound::Excluded(high.as_str()),
                ))
                .next()
                .is_none()
            && self.cold_interior(state).is_none()
            && self.cold_page(state).is_none()
            && self.key_interiors(state).is_empty()
            && self.key_pages(state).is_empty()
            && self.cold_run_chunks().is_empty()
            && self.cold_run_pages([state]).is_empty()
            && self.cold_run_range(&low, &high).is_empty()
            && self.cold_keys(state).is_empty()
    }

    pub(crate) fn waiting(&self) -> Vec<String> {
        self.owners
            .iter()
            .filter(|(_, state)| matches!(state, Owner::Waiting { .. }))
            .map(|(owner, _)| owner.clone())
            .collect()
    }

    pub(crate) fn forgetting(&self) -> Vec<String> {
        self.owners
            .iter()
            .filter(|(_, state)| {
                matches!(state, Owner::Cold { pending, .. } | Owner::Waiting { pending } if pending.iter().any(|record| matches!(record, Record::Forget { .. })))
            })
            .map(|(owner, _)| owner.clone())
            .collect()
    }

    pub(crate) fn take_forgets(&mut self) -> BTreeSet<String> {
        std::mem::take(&mut self.forgets)
    }

    pub(crate) fn writes(&self) -> Vec<&str> {
        self.owners
            .iter()
            .filter(|(_, state)| match state {
                Owner::Cold { pending, .. } | Owner::Waiting { pending } => !pending.is_empty(),
                Owner::Warm { delta, .. } => !delta.is_empty(),
            })
            .map(|(owner, _)| owner.as_str())
            .collect()
    }

    pub(crate) fn touched_pages(&self) -> usize {
        let placed = !crate::sim::mutated(crate::sim::Mutation::EstimatePerCommitPages);
        let shelved = self.shelved.values().filter(|_| placed).flat_map(|shelf| {
            (0..shelf.ends.len())
                .filter_map(|index| self.page_of(&shelf.key(index)).map(|(first, _)| first))
        });
        let unindexed = self.unindexed().filter(|_| placed).map(String::as_str);
        let pages = self
            .writes()
            .into_iter()
            .chain(unindexed)
            .filter(|owner| !self.routed(owner))
            .filter_map(|owner| self.page_of(owner).map(|(first, _)| first))
            .chain(shelved)
            .collect::<BTreeSet<_>>();
        assert!(
            pages.len() <= self.pages.len(),
            "owners touched since the snapshot lie in listed pages"
        );
        pages.len()
    }

    pub(crate) fn entry(&self, owner: &str) -> Option<&Entry> {
        match self.owners.get(owner) {
            Some(Owner::Cold { entry, .. } | Owner::Warm { entry, .. }) => Some(entry),
            Some(Owner::Waiting { .. }) | None => None,
        }
    }

    pub(crate) fn delta_whole(&self, owner: &str, base: &Entry) -> bool {
        if crate::sim::mutated(crate::sim::Mutation::StoredKeySectionsAccumulate)
            || crate::sim::accumulated()
        {
            return false;
        }
        owner.contains('\n') && !base.legacy && !self.waits(owner)
    }

    pub(crate) fn newest(&self, owner: &str) -> Option<Vec<Section>> {
        let sections = self.cold(owner)?;
        let whole = !self.is_legacy(owner)
            && if owner.contains('\n') {
                !crate::sim::mutated(crate::sim::Mutation::StoredKeyReadsOldSections)
            } else {
                crate::sim::mutated(crate::sim::Mutation::SessionReadsLastSection)
            };
        let needed = match (whole, sections.last()) {
            (true, Some(last)) => vec![*last],
            _ => sections.to_vec(),
        };
        assert!(
            needed.len() <= sections.len(),
            "an owner reads no section it does not list"
        );
        Some(needed)
    }

    pub(crate) fn stored_key_sections_max(&self) -> usize {
        self.sections_max(true)
    }

    pub(crate) fn owner_sections_max(&self) -> usize {
        self.sections_max(false)
    }

    fn sections_max(&self, stored_keys: bool) -> usize {
        self.owners
            .iter()
            .filter(|(owner, _)| owner.contains('\n') == stored_keys)
            .filter_map(|(_, state)| match state {
                Owner::Cold { entry, .. } | Owner::Warm { entry, .. } if !entry.legacy => {
                    Some(entry.sections.len())
                }
                Owner::Cold { .. } | Owner::Warm { .. } | Owner::Waiting { .. } => None,
            })
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn loaded(&self, owner: &str) -> bool {
        matches!(self.owners.get(owner), Some(Owner::Warm { .. }))
    }

    pub(crate) fn plan(
        &self,
        written: &BTreeMap<String, Option<Entry>>,
        groups: &[(Section, u64)],
    ) -> Result<Plan, StoreError> {
        if let Some(section) = self.cold_root() {
            return Err(invalid(format!(
                "a snapshot rewrites the index before its root at row {} is loaded",
                section.row
            )));
        }
        if let Some((first, _)) = self.recounted_leaves(written).first() {
            return Err(invalid(format!(
                "a snapshot recounts sections of group leaf {first} before it is loaded"
            )));
        }
        let mut refs = self.groups.clone();
        refs.extend(&self.placed);
        for (owner, entry) in written {
            let Some(old) = self.entry(owner) else {
                continue;
            };
            if entry
                .as_ref()
                .is_some_and(|entry| entry.sections.starts_with(&old.sections))
            {
                continue;
            }
            for section in &old.sections {
                let Some((_, count)) = refs.get_mut(&section.row) else {
                    return Err(invalid(format!(
                        "owner {owner} holds section {} that no group counts",
                        section.row
                    )));
                };
                *count = count.checked_sub(1).ok_or_else(|| {
                    invalid(format!("section {} is counted below zero", section.row))
                })?;
            }
        }
        for (section, count) in groups {
            refs.insert(section.row, (section.rows, *count));
        }
        let living: BTreeSet<u64> = refs
            .iter()
            .filter(|(_, (_, count))| *count > 0)
            .filter_map(|(row, _)| self.chains.get(row).copied())
            .collect();
        let alive = |row: &u64| {
            !crate::sim::mutated(crate::sim::Mutation::ChainMemberDropped)
                && self
                    .chains
                    .get(row)
                    .is_some_and(|keyframe| living.contains(keyframe))
        };
        let mut superseded = Vec::new();
        let mut dropped = BTreeSet::new();
        refs.retain(|row, (rows, count)| {
            let kept = *count > 0 || alive(row);
            if !kept {
                superseded.push(*row..*row + *rows);
                dropped.insert(*row);
            }
            kept
        });
        for row in &dropped {
            if let Some(keyframe) = self.chains.get(row) {
                assert!(
                    !living.contains(keyframe),
                    "turn log drops row {row} of the chain from {keyframe} while a member lives"
                );
            }
        }
        for (row, (_, count)) in &refs {
            if let Some(keyframe) = self.chains.get(row)
                && *count == 0
            {
                assert!(
                    living.contains(keyframe),
                    "turn log keeps row {row} of the chain from {keyframe} with no member alive"
                );
            }
        }
        let runs = self.runs_writing();
        let blobs = self.blob_runs();
        let unreached = written
            .keys()
            .filter(|_| !runs)
            .map(String::as_str)
            .chain(self.unindexed().map(String::as_str))
            .filter(|owner| !self.routed(owner))
            .find_map(|owner| self.cold_interior(owner));
        if let Some((first, _)) = unreached {
            return Err(invalid(format!(
                "a snapshot rewrites index interior {first} before it is loaded"
            )));
        }
        let touched = if runs {
            BTreeSet::new()
        } else if self.pages.is_empty() && self.interiors.is_empty() {
            if self.owners.is_empty() && written.is_empty() {
                BTreeSet::new()
            } else {
                BTreeSet::from([String::new()])
            }
        } else {
            written
                .iter()
                .filter(|(owner, entry)| entry.as_ref() != self.entry(owner))
                .map(|(owner, _)| owner)
                .chain(self.unindexed())
                .filter(|owner| !self.routed(owner))
                .filter_map(|owner| self.page_of(owner).map(|(first, _)| first.clone()))
                .collect()
        };
        let mut kept = self.pages.clone();
        let mut pages = Vec::new();
        for first in touched {
            let end = self.page_end(&first).cloned();
            match kept.remove(&first) {
                Some(Page::Cold(_)) => {
                    return Err(invalid(format!(
                        "a snapshot rewrites index page {first} before it is loaded"
                    )));
                }
                Some(Page::Loaded(section)) => {
                    superseded.push(section.row..section.row + section.rows);
                }
                None => {}
            }
            let mut records = Vec::new();
            let range = (
                Bound::Included(first.as_str()),
                end.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
            );
            let mut held = self
                .base_held
                .range::<str, _>(range)
                .filter(|_| blobs)
                .filter(|(owner, _)| !self.owners.contains_key(*owner))
                .peekable();
            let owned = self
                .owners
                .range::<str, _>(range)
                .map(|(owner, state)| (owner, Some(state)));
            let mut listed = Vec::new();
            for (owner, state) in owned {
                while let Some((before, entry)) = held.next_if(|(before, _)| *before < owner) {
                    listed.push((before, None, Some(entry)));
                }
                listed.push((owner, state, None));
            }
            listed.extend(held.map(|(owner, entry)| (owner, None, Some(entry))));
            for (owner, state, held) in listed {
                if state.is_some() && self.routed(owner) && !self.base_held.contains_key(owner) {
                    continue;
                }
                let entry = match (written.get(owner), state, held) {
                    (Some(entry), _, _) => entry.as_ref(),
                    (None, _, Some(entry)) => Some(entry),
                    (None, Some(Owner::Cold { entry, .. } | Owner::Warm { entry, .. }), None) => {
                        Some(entry)
                    }
                    (None, Some(Owner::Waiting { .. }), None) if blobs => {
                        match self.base_held.get(owner) {
                            Some(entry) => Some(entry),
                            None => continue,
                        }
                    }
                    (None, _, None) => {
                        return Err(invalid(format!(
                            "owner {owner} waits for index page {first}, which a snapshot rewrites"
                        )));
                    }
                };
                let Some(entry) = entry.filter(|entry| !entry.sections.is_empty()) else {
                    continue;
                };
                records.push(Record::Owner {
                    checkpoint: entry.checkpoint,
                    full: entry.full,
                    legacy: entry.legacy,
                    owner: owner.clone(),
                    sections: entry
                        .sections
                        .iter()
                        .map(|section| (section.row, section.rows))
                        .collect(),
                    written: entry.written,
                });
            }
            pages.push((first, records));
        }
        superseded.sort_by_key(|range| range.start);
        Ok(Plan {
            groups: refs,
            kept,
            pages,
            superseded,
        })
    }

    pub(crate) fn sectioned(
        &mut self,
        written: BTreeMap<String, Option<Entry>>,
        (interiors, pages): (BTreeMap<String, Page>, BTreeMap<String, Page>),
        (leaves, groups): (BTreeMap<u64, Page>, BTreeMap<u64, (u64, u64)>),
        root: Option<Section>,
    ) {
        self.interiors = interiors;
        self.leaves = leaves;
        for (owner, entry) in written {
            let state = match (self.owners.remove(&owner), entry) {
                (Some(Owner::Warm { .. }), Some(entry)) => Owner::Warm {
                    delta: Delta::default(),
                    entry,
                },
                (Some(Owner::Cold { .. } | Owner::Waiting { .. }), Some(entry)) => Owner::Cold {
                    entry,
                    pending: Vec::new(),
                },
                (_, None) | (None, _) => continue,
            };
            self.owners.insert(owner, state);
        }
        self.pages = pages;
        let runs = self.runs.values().flat_map(|run| run.pages.values());
        let cold = self
            .pages
            .values()
            .chain(runs)
            .filter_map(|page| match page {
                Page::Cold(section) => Some(section.row),
                Page::Loaded(_) => None,
            })
            .collect::<BTreeSet<_>>();
        self.filters.retain(|row, _| cold.contains(row));
        self.groups = groups;
        self.root = root.map(Page::Loaded);
        assert!(
            self.shelved.is_empty(),
            "turn log indexed a snapshot while {} placed sections were shelved",
            self.shelved.len()
        );
        self.placed.clear();
        let groups = &self.groups;
        self.chains.retain(|row, _| groups.contains_key(row));
    }

    pub(crate) fn waits(&self, owner: &str) -> bool {
        matches!(self.owners.get(owner), Some(Owner::Waiting { .. }))
    }

    pub(crate) fn placeable(&self, key: &str) -> bool {
        key.contains('\n')
            && self.stored.contains_key(key)
            && matches!(
                self.owners.get(key),
                Some(Owner::Warm { delta, entry })
                    if entry.sections.is_empty()
                        && !entry.legacy
                        && delta.cells.is_empty()
                        && !delta.checkpoint
                        && delta.keys.len() == 1
                        && delta.keys.contains(key)
            )
    }

    pub(crate) fn place(&mut self, section: Section, owners: &[(String, u64)], chain: Option<u64>) {
        for (owner, bytes) in owners {
            let Some(Owner::Warm { delta, entry }) = self.owners.get_mut(owner) else {
                panic!("turn log placed owner {owner} is not warm");
            };
            assert!(
                entry.sections.is_empty(),
                "turn log placed owner {owner} twice"
            );
            assert!(
                delta.keys.remove(owner),
                "turn log placed owner {owner} had no delta"
            );
            assert!(
                delta.is_empty(),
                "turn log placed owner {owner} holds more than its value"
            );
            *entry = Entry {
                checkpoint: false,
                full: *bytes,
                legacy: false,
                sections: vec![section],
                written: *bytes,
                run: 0,
            };
        }
        self.place_group(section, owners.len() as u64, chain);
    }

    fn place_group(&mut self, section: Section, count: u64, chain: Option<u64>) {
        assert!(
            count > 0,
            "turn log placed an empty section at row {}",
            section.row
        );
        let previous = self.placed.insert(section.row, (section.rows, count));
        assert!(
            previous.is_none(),
            "turn log placed row {} twice",
            section.row
        );
        if let Some(keyframe) = chain {
            assert!(
                keyframe <= section.row,
                "turn log chain at row {} starts after it",
                section.row
            );
            self.chains.insert(section.row, keyframe);
        }
    }

    pub(crate) fn keyframe(&self, row: u64) -> Option<u64> {
        self.chains.get(&row).copied()
    }

    pub(crate) fn chain_links(&self, section: Section) -> Option<Vec<std::ops::Range<u64>>> {
        let keyframe = self.keyframe(section.row)?;
        assert!(
            keyframe <= section.row,
            "turn log chain at row {} starts after it",
            section.row
        );
        let mut links = Vec::new();
        for (&row, &first) in self.chains.range(keyframe..section.row) {
            if first != keyframe {
                continue;
            }
            let (rows, _) = self.groups.get(&row).or_else(|| self.placed.get(&row))?;
            links.push(row..row + rows);
        }
        links.push(section.row..section.row + section.rows);
        assert!(
            links.windows(2).all(|pair| pair[0].end <= pair[1].start),
            "turn log chain links at row {} overlap",
            section.row
        );
        (links.first().map(|link| link.start) == Some(keyframe)).then_some(links)
    }

    pub(crate) fn chains_of(&self, groups: &BTreeMap<u64, (u64, u64)>) -> Vec<(u64, u64)> {
        self.chains
            .iter()
            .filter(|(row, _)| groups.contains_key(row))
            .map(|(&row, &keyframe)| (row, keyframe))
            .collect()
    }

    fn placed_in_tail(
        &mut self,
        owners: &[(String, u64)],
        section: Section,
        chain: Option<u64>,
    ) -> Result<(), StoreError> {
        if chain.is_some_and(|keyframe| keyframe > section.row) {
            return Err(invalid(format!(
                "placed section at row {} links to a chain that starts after it",
                section.row
            )));
        }
        if owners.is_empty() || self.placed.contains_key(&section.row) {
            return Err(invalid(format!(
                "placed section at row {} is empty or listed twice",
                section.row
            )));
        }
        for (owner, bytes) in owners {
            if !owner.contains('\n') || self.owners.contains_key(owner) {
                return Err(invalid(format!(
                    "owner {owner} is placed at row {} but is not a new stored value",
                    section.row
                )));
            }
            self.owners.insert(
                owner.clone(),
                Owner::Cold {
                    entry: Entry {
                        checkpoint: false,
                        full: *bytes,
                        legacy: false,
                        sections: vec![section],
                        written: *bytes,
                        run: 0,
                    },
                    pending: Vec::new(),
                },
            );
        }
        self.place_group(section, owners.len() as u64, chain);
        Ok(())
    }

    pub(crate) fn delta_records(
        &self,
        owner: &str,
        mut take: impl FnMut(Record) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        match self.owners.get(owner) {
            Some(Owner::Cold { pending, .. } | Owner::Waiting { pending }) => {
                let mut last = BTreeMap::new();
                for (position, record) in pending.iter().enumerate() {
                    if let Record::Stored { key, .. } = record {
                        last.insert(key.as_str(), position);
                    }
                }
                let mut checkpoint = false;
                for (position, record) in pending.iter().enumerate() {
                    match record {
                        Record::Stored { key, .. } if last.get(key.as_str()) != Some(&position) => {
                        }
                        record => {
                            checkpoint |= matches!(record, Record::Checkpoint { .. });
                            take(record.clone())?;
                        }
                    }
                }
                Ok(checkpoint)
            }
            Some(Owner::Warm { delta, .. }) => {
                for key in &delta.keys {
                    if let Some(value) = self.stored_shared(key) {
                        take(Record::Stored {
                            key: key.clone(),
                            value: value.clone(),
                        })?;
                    }
                }
                let checkpoint = self.checkpoints.get(owner).filter(|_| delta.checkpoint);
                if let Some(checkpoint) = checkpoint {
                    take(Record::Checkpoint {
                        payload: checkpoint.payload.clone(),
                        revision: checkpoint.revision,
                        state: owner.to_owned(),
                    })?;
                }
                for (cell, forgotten) in &delta.cells {
                    if *forgotten {
                        take(Record::Forget {
                            cell: *cell,
                            session: owner.to_owned(),
                        })?;
                    }
                    let updates = self.cells.get(&(owner.to_owned(), *cell));
                    for (position, update) in updates.into_iter().flatten().enumerate() {
                        take(Record::Cell {
                            cell: *cell,
                            fresh: position == 0,
                            session: owner.to_owned(),
                            update: update.clone(),
                        })?;
                    }
                }
                Ok(checkpoint.is_some())
            }
            None => Ok(false),
        }
    }

    pub(crate) fn owner_records(
        &self,
        owner: &str,
        mut take: impl FnMut(Record) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        if owner.contains('\n') {
            if let Some(value) = self.stored_shared(owner) {
                take(Record::Stored {
                    key: owner.to_owned(),
                    value: value.clone(),
                })?;
            }
            return Ok(false);
        }
        let checkpoint = self.checkpoints.get(owner);
        if let Some(checkpoint) = checkpoint {
            take(Record::Checkpoint {
                payload: checkpoint.payload.clone(),
                revision: checkpoint.revision,
                state: owner.to_owned(),
            })?;
        }
        for ((_, cell), updates) in self
            .cells
            .range((owner.to_owned(), 0)..=(owner.to_owned(), u64::MAX))
        {
            for (position, update) in updates.iter().enumerate() {
                take(Record::Cell {
                    cell: *cell,
                    fresh: position == 0,
                    session: owner.to_owned(),
                    update: update.clone(),
                })?;
            }
        }
        Ok(checkpoint.is_some())
    }

    #[must_use]
    pub fn states(&self) -> Vec<&str> {
        let mut states = self
            .checkpoints
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        for (owner, state) in &self.owners {
            let listed = match state {
                Owner::Cold { entry, pending } => {
                    entry.checkpoint
                        || pending
                            .iter()
                            .any(|record| matches!(record, Record::Checkpoint { .. }))
                }
                Owner::Waiting { pending } => pending
                    .iter()
                    .any(|record| matches!(record, Record::Checkpoint { .. })),
                Owner::Warm { .. } => false,
            };
            if listed {
                states.insert(owner.as_str());
            }
        }
        states.into_iter().collect()
    }

    pub(crate) const fn committed(&mut self, seq: u64) {
        self.seq = seq;
    }

    pub(crate) fn recovered_at(&mut self, turn: &str, seq: u64) {
        if let Some(turn) = self.turn_mut(turn)
            && let Some(recovered) = &mut turn.recovered
        {
            recovered.at = Some(seq);
        }
    }

    pub(crate) const fn reopen(&mut self, gap: u64) {
        self.last_event = self.last_event.saturating_add(gap);
    }

    pub(crate) const fn next_event(&mut self) -> u64 {
        self.last_event += 1;
        self.last_event
    }

    #[must_use]
    pub const fn seq(&self) -> u64 {
        self.seq
    }

    #[must_use]
    pub const fn last_event(&self) -> u64 {
        self.last_event
    }

    #[must_use]
    pub fn turn(&self, id: &str) -> Option<&Turn> {
        self.index.get(id).map(|&position| &self.turns[position])
    }

    #[must_use]
    pub fn retired(&self, id: &str) -> Option<Retired> {
        let tag = tag(id);
        if let Some(retired) = self.retired.get(&tag) {
            return Some(retired.clone());
        }
        self.retired_runs.runs.iter().rev().find_map(|run| {
            self.run_lookup(*run, tag).unwrap_or_else(|key| {
                panic!("retired run page {key} may hold turn {id} but is cold: warm Fold::retired_cold first")
            })
        })
    }

    fn run_leaf(&self, run: RetiredRun, tag: u128) -> Result<u64, String> {
        if run.2 <= 1 {
            return Ok(0);
        }
        let key = run.fence_key();
        let Some(value) = self.stored(&key) else {
            return Err(key);
        };
        let fences: Vec<String> =
            serde_json::from_str(value).expect("a stored retired run fence decodes");
        let at = fences.partition_point(|first| {
            u128::from_str_radix(first, 16).expect("a retired run fence is a tag") <= tag
        });
        Ok(at.saturating_sub(1) as u64)
    }

    fn run_lookup(&self, run: RetiredRun, tag: u128) -> Result<Option<Retired>, String> {
        let prints = usize::try_from(run.0)
            .ok()
            .and_then(|slot| self.retired_prints.get(slot));
        if prints.is_some_and(|prints| prints.excludes(None, print_of(tag))) {
            return Ok(None);
        }
        let leaf = match prints.and_then(|prints| prints.fences.as_ref()) {
            Some(fences) if run.2 > 1 => fences
                .partition_point(|first| *first <= tag)
                .saturating_sub(1) as u64,
            _ => self.run_leaf(run, tag)?,
        };
        if prints.is_some_and(|prints| prints.excludes(Some(leaf), print_of(tag))) {
            return Ok(None);
        }
        let key = run.leaf_key(leaf);
        let Some(value) = self.stored(&key) else {
            return Err(key);
        };
        Ok(retired_entries(value)
            .expect("a stored retired run leaf decodes")
            .into_iter()
            .find_map(|(held, retired)| (held == tag).then_some(retired)))
    }

    fn run_entries(&self, run: RetiredRun) -> Result<Vec<(u128, Retired)>, StoreError> {
        let mut entries = Vec::new();
        for leaf in 0..run.2 {
            let key = run.leaf_key(leaf);
            let value = self
                .stored(&key)
                .ok_or_else(|| invalid(format!("retired run page {key} is cold")))?;
            entries.extend(retired_entries(value)?);
        }
        Ok(entries)
    }

    #[must_use]
    pub fn retired_cold(&self, id: &str) -> Vec<String> {
        let tag = tag(id);
        if self.retired.contains_key(&tag) {
            return Vec::new();
        }
        self.retired_runs
            .runs
            .iter()
            .filter_map(|run| self.run_lookup(*run, tag).err())
            .collect()
    }

    pub(crate) fn learn_retired(&mut self, keys: &[String]) {
        for key in keys {
            let Some(rest) = key.strip_prefix(RETIRED_PAGE_PREFIX) else {
                continue;
            };
            let Some(slot) = rest
                .get(..4)
                .and_then(|slot| usize::from_str_radix(slot, 16).ok())
            else {
                continue;
            };
            let (Some(run), Some(value)) =
                (self.retired_runs.runs.get(slot).copied(), self.stored(key))
            else {
                continue;
            };
            let learned = match rest.get(4..5) {
                Some("f") => serde_json::from_str::<Vec<String>>(value)
                    .ok()
                    .and_then(|fences| {
                        fences
                            .iter()
                            .map(|first| u128::from_str_radix(first, 16).ok())
                            .collect::<Option<Vec<_>>>()
                    })
                    .filter(|fences| fences.len() as u64 == run.2)
                    .map(|fences| (None, Some(std::sync::Arc::from(fences)))),
                Some("l") => rest
                    .get(5..)
                    .and_then(|leaf| u64::from_str_radix(leaf, 16).ok())
                    .filter(|leaf| *leaf < run.2)
                    .zip(retired_entries(value).ok())
                    .map(|(leaf, entries)| {
                        let mut prints = entries
                            .iter()
                            .map(|(tag, _)| print_of(*tag))
                            .collect::<Vec<_>>();
                        prints.sort_unstable();
                        (Some((leaf, std::sync::Arc::from(prints))), None)
                    }),
                _ => None,
            };
            let Some((leaf, fences)) = learned else {
                continue;
            };
            let prints = &mut self.retired_prints[slot];
            if prints.whole.is_some() {
                continue;
            }
            let leaves = usize::try_from(run.2).expect("a run's leaf count fits");
            prints.leaves.resize(leaves, None);
            if let Some(fences) = fences {
                prints.fences = Some(fences);
            }
            if let Some((leaf, held)) = leaf {
                prints.leaves[usize::try_from(leaf).expect("a leaf index fits")] = Some(held);
            }
            prints.learned(run);
        }
    }

    #[must_use]
    pub fn retired_pages_cold(&self) -> Vec<String> {
        self.retired_runs
            .runs
            .iter()
            .flat_map(|run| run.keys())
            .filter(|key| self.stored(key).is_none())
            .collect()
    }

    #[must_use]
    pub fn retired_leaves(&self) -> u64 {
        self.retired_runs.runs.iter().map(|run| run.2).sum()
    }

    #[must_use]
    pub fn retired_pages(&self) -> usize {
        self.retired_runs.runs.len()
    }

    pub(crate) fn paging_due(&self, head: usize) -> bool {
        let resident = self.retired.len() * RETIRED_ROW;
        resident > 0 && resident >= head.saturating_sub(self.pageable())
    }

    fn pageable(&self) -> usize {
        self.pageable_of(&self.tails())
    }

    fn tails(&self) -> [usize; 2] {
        [self.tail_bytes(Run::Events), self.tail_bytes(Run::Facts)]
    }

    fn pageable_of(&self, tails: &[usize; 2]) -> usize {
        let lists = [Run::Events, Run::Facts]
            .into_iter()
            .zip(tails)
            .map(|(run, tail)| {
                let spans = self
                    .segment_pages
                    .levels(run)
                    .iter()
                    .map(|spans| spans_bytes(spans))
                    .sum::<usize>();
                tail + spans
            })
            .sum::<usize>();
        self.retired.len() * RETIRED_ROW + lists
    }

    fn run_records(
        &self,
        entries: &[(u128, Retired)],
        merged: bool,
    ) -> Result<Vec<Record>, StoreError> {
        let slot = self.retired_runs.runs.len() - usize::from(merged) * 2;
        let run = RetiredRun(
            slot as u64,
            entries.len() as u64,
            entries.chunks(RETIRED_LEAF).len() as u64,
        );
        let mut records = Vec::new();
        let mut fences = Vec::new();
        for (leaf, chunk) in (0..).zip(entries.chunks(RETIRED_LEAF)) {
            fences.push(format!("{:032x}", chunk[0].0));
            records.push(Record::Stored {
                key: run.leaf_key(leaf),
                value: nanocode_durability_core::Text::from(
                    retired_value_of(chunk.iter().map(|(id, retired)| (id, retired)))?.get(),
                ),
            });
        }
        if run.2 > 1 {
            records.push(Record::Stored {
                key: run.fence_key(),
                value: serde_json::to_string(&fences).map_err(invalid)?.into(),
            });
        }
        records.push(Record::Host {
            key: RETIRED_RUN_KEY.to_owned(),
            value: serde_json::value::to_raw_value(&RetiredChange {
                change: self.retired_runs.next,
                merged,
                run,
            })
            .map_err(invalid)?,
        });
        Ok(records)
    }

    fn page_blobs(&mut self, key: &str, value: &str) -> Result<(), StoreError> {
        let Some(page) = blob_page_of(key)? else {
            return Ok(());
        };
        if self.blob_cold.is_some() || page < self.blob_pages {
            return Ok(());
        }
        if page != self.blob_pages || self.unsequenced_blobs > 0 {
            return Err(invalid(format!(
                "blob page {page} does not follow the {} sealed pages",
                self.blob_pages
            )));
        }
        let (digests, seqs) = blob_entries(page, value)?;
        let first = page as usize * BLOB_PAGE_ROWS;
        let held = self.values.digests().get(first..first + BLOB_PAGE_ROWS);
        let placed = self.blob_seqs.get(first..first + BLOB_PAGE_ROWS);
        if held != Some(digests.as_slice()) || placed != Some(seqs.as_slice()) {
            return Err(invalid(format!(
                "blob page {page} differs from the blobs the log interned"
            )));
        }
        self.blob_pages += 1;
        Ok(())
    }

    #[must_use]
    pub fn blob_pages_cold(&self) -> Vec<String> {
        if self.blob_cold.is_none() {
            return Vec::new();
        }
        (0..self.blob_pages)
            .map(blob_page_key)
            .filter(|key| self.stored(key).is_none())
            .collect()
    }

    #[must_use]
    pub const fn blob_pages(&self) -> u32 {
        self.blob_pages
    }

    pub fn assemble_blobs(&mut self) -> Result<(), StoreError> {
        let Some(cold) = self.blob_cold.take() else {
            return Ok(());
        };
        let mut digests =
            Vec::with_capacity(self.blob_pages as usize * BLOB_PAGE_ROWS + cold.tail.len());
        let mut seqs = Vec::with_capacity(digests.capacity());
        for page in 0..self.blob_pages {
            let key = blob_page_key(page);
            let value = self
                .stored(&key)
                .ok_or_else(|| invalid(format!("blob page {page} is cold")))?;
            let (paged, placed) = blob_entries(page, value)?;
            digests.extend(paged);
            seqs.extend(placed);
        }
        digests.extend(cold.tail);
        seqs.extend(cold.seqs);
        self.values = Values::of(digests);
        self.blob_seqs = seqs;
        self.unsequenced_blobs = 0;
        for (seq, fact) in &cold.pending {
            self.values
                .observe(*seq, fact)
                .map_err(|error| invalid(error.to_string()))?;
            self.blob_seqs.push(*seq);
        }
        Ok(())
    }

    pub(crate) fn blob_page(&self) -> Option<Record> {
        if self.blob_cold.is_some()
            || self.unsequenced_blobs > 0
            || crate::sim::mutated(crate::sim::Mutation::BlobsUnpaged)
        {
            return None;
        }
        let first = self.blob_pages as usize * BLOB_PAGE_ROWS;
        let end = first + BLOB_PAGE_ROWS;
        if self.values.len() < end {
            return None;
        }
        Some(Record::Stored {
            key: blob_page_key(self.blob_pages),
            value: blob_rows(
                &self.values.digests()[first..end],
                &self.blob_seqs[first..end],
            )
            .into(),
        })
    }

    pub(crate) fn retired_page(&self) -> Result<Option<Vec<Record>>, StoreError> {
        if self.retired.is_empty() {
            return Ok(None);
        }
        let entries = self
            .retired
            .iter()
            .map(|(id, retired)| (*id, retired.clone()))
            .collect::<Vec<_>>();
        let mut records = Vec::new();
        if !crate::sim::mutated(crate::sim::Mutation::RunKeepsTurns) {
            records.push(Record::Host {
                key: RETIRED_KEY.to_owned(),
                value: self.retired_value()?,
            });
        }
        records.extend(self.run_records(&entries, false)?);
        Ok(Some(records))
    }

    pub(crate) fn retired_merge(&self) -> Option<Vec<String>> {
        if crate::sim::mutated(crate::sim::Mutation::RetiredRunsUnmerged) {
            return None;
        }
        let [.., older, newer] = self.retired_runs.runs.as_slice() else {
            return None;
        };
        (older.1 <= 2 * newer.1).then(|| {
            older
                .keys()
                .chain(newer.keys())
                .filter(|key| key.contains('l') && self.stored(key).is_none())
                .collect()
        })
    }

    pub(crate) fn retired_merged(&self) -> Result<Vec<Record>, StoreError> {
        let [.., older, newer] = self.retired_runs.runs.as_slice() else {
            return Err(invalid("a retired merge needs two runs"));
        };
        let mut merged = self
            .run_entries(*older)?
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        merged.extend(self.run_entries(*newer)?);
        if crate::sim::mutated(crate::sim::Mutation::RetiredMergeDrops) {
            merged.pop_last();
        }
        let entries = merged.into_iter().collect::<Vec<_>>();
        self.run_records(&entries, true)
    }

    fn change_runs(&mut self, value: &RawValue) -> Result<(), StoreError> {
        let change: RetiredChange = serde_json::from_str(value.get())
            .map_err(|error| invalid(format!("turn log retired run does not decode: {error}")))?;
        if change.change < self.retired_runs.next {
            return Ok(());
        }
        let runs = &mut self.retired_runs.runs;
        let slot = runs.len() - usize::from(change.merged) * 2;
        if change.change != self.retired_runs.next || change.run.0 != slot as u64 {
            return Err(invalid(format!(
                "retired run change {} at slot {} does not follow change {} over {} runs",
                change.change,
                change.run.0,
                self.retired_runs.next,
                runs.len()
            )));
        }
        assert_eq!(
            self.retired_prints.len(),
            runs.len(),
            "a fold holds one print set per retired run"
        );
        let prints = if change.merged {
            let newer = self.retired_prints.pop().and_then(|prints| prints.whole);
            let older = self.retired_prints.pop().and_then(|prints| prints.whole);
            older.zip(newer).map(|(older, newer)| {
                older
                    .iter()
                    .chain(newer.iter())
                    .copied()
                    .collect::<Vec<_>>()
            })
        } else {
            Some(
                self.retired
                    .keys()
                    .map(|tag| print_of(*tag))
                    .collect::<Vec<_>>(),
            )
        }
        .map(RunPrints::whole)
        .filter(|prints| {
            prints
                .whole
                .as_ref()
                .is_some_and(|whole| whole.len() as u64 == change.run.1)
        })
        .unwrap_or_default();
        if change.merged {
            runs.truncate(slot);
        } else {
            self.retired.clear();
        }
        runs.push(change.run);
        self.retired_prints.push(prints);
        self.retired_runs.next = change.change + 1;
        Ok(())
    }

    #[must_use]
    pub fn loaded_pages(&self) -> usize {
        self.pages
            .values()
            .filter(|page| matches!(page, Page::Loaded(_)))
            .count()
    }

    #[must_use]
    pub fn retired_turns(&self) -> usize {
        let paged = self
            .retired_runs
            .runs
            .iter()
            .map(|run| usize::try_from(run.1).expect("a run count fits in usize"))
            .sum::<usize>();
        self.retired.len() + paged
    }

    pub fn retired_tags(&self) -> impl Iterator<Item = u128> + '_ {
        let paged = self.retired_runs.runs.iter().flat_map(|run| {
            self.run_entries(*run)
                .unwrap_or_else(|error| {
                    panic!(
                        "retired run {} is cold: warm Fold::retired_pages_cold first ({error})",
                        run.0
                    )
                })
                .into_iter()
                .map(|(id, _)| id)
        });
        self.retired.keys().copied().chain(paged)
    }

    pub fn fact_states(&self) -> impl Iterator<Item = &str> {
        self.state_index.keys().map(String::as_str)
    }

    fn retired_value(&self) -> Result<Box<RawValue>, StoreError> {
        retired_value_of(self.retired.iter())
    }

    fn retired_from(&mut self, value: &RawValue) -> Result<(), StoreError> {
        let entries = retired_entries(value.get())?;
        if self.retired.is_empty() {
            self.retired = entries.into_iter().collect();
        } else {
            self.retired.extend(entries);
        }
        Ok(())
    }

    fn turn_mut(&mut self, id: &str) -> Option<&mut Turn> {
        self.index
            .get(id)
            .copied()
            .map(|position| &mut self.turns[position])
    }

    #[must_use]
    pub fn turns(&self) -> &[Turn] {
        &self.turns
    }

    #[must_use]
    pub fn events(&self) -> &[Event] {
        &self.events
    }

    #[must_use]
    pub fn segments(&self) -> &[Segment] {
        &self.segments
    }

    #[must_use]
    pub const fn ends(&self) -> u64 {
        self.ends
    }

    #[must_use]
    pub const fn hot_bytes(&self) -> usize {
        self.hot_bytes
    }

    #[must_use]
    pub fn held_bytes(&self) -> usize {
        let owners = self
            .owners
            .iter()
            .map(|(key, owner)| key.len() + size_of::<Owner>() + owner.held_bytes())
            .sum::<usize>();
        let pages = self
            .pages
            .keys()
            .map(|key| key.len() + size_of::<Page>())
            .sum::<usize>();
        let chains = self.chains.len() * size_of::<(u64, u64)>();
        let groups = self.groups.len() * size_of::<(u64, (u64, u64))>();
        let retired = self.retired.len() * size_of::<(u128, Retired)>();
        let facts = self.facts.capacity() * size_of::<StoredFact>();
        let shelved = self
            .shelved
            .values()
            .map(|shelf| size_of::<u64>() + shelf.held_bytes())
            .sum::<usize>();
        self.resident_bytes() + owners + pages + chains + groups + retired + facts + shelved
    }

    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        let stored = self
            .stored
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>();
        let hosts = self
            .hosts
            .iter()
            .map(|(key, value)| key.len() + value.get().len())
            .sum::<usize>();
        let checkpoints = self
            .checkpoints
            .values()
            .map(|checkpoint| checkpoint.payload.len())
            .sum::<usize>();
        let updates = self
            .cells
            .values()
            .chain(self.models.values())
            .flatten()
            .map(|update| update.get().len())
            .sum::<usize>();
        stored + hosts + checkpoints + updates + self.hot_bytes
    }

    #[must_use]
    pub const fn segment_row(&self) -> u64 {
        self.segment_row
    }

    pub(crate) const fn start_segment(&mut self, row: u64) {
        self.segment_row = row;
        self.fact_row = row;
    }

    const fn run_tail(&self, run: Run) -> &Vec<Segment> {
        match run {
            Run::Events => &self.segments,
            Run::Facts => &self.fact_segments,
        }
    }

    const fn run_floor(&self, run: Run) -> u64 {
        match run {
            Run::Events => self.floor.events,
            Run::Facts => self.floor.facts,
        }
    }

    const fn run_next_row(&self, run: Run) -> u64 {
        match run {
            Run::Events => self.segment_row,
            Run::Facts => self.fact_row,
        }
    }

    fn tail_paged(&self, run: Run) -> Vec<Paged> {
        let tail = self.run_tail(run);
        tail.iter()
            .skip(1)
            .map(|segment| segment.row)
            .chain([self.run_next_row(run)])
            .zip(tail)
            .map(|(next, segment)| {
                Paged(
                    segment.first,
                    segment.last,
                    segment.row,
                    self.scan_end(segment.row, next),
                    self.recorded_end(segment.row),
                    match run {
                        Run::Events => None,
                        Run::Facts => self.fact_rows.get(&segment.row).cloned(),
                    },
                )
            })
            .collect()
    }

    fn fact_rows_bytes(&self, row: u64) -> usize {
        let Some(rows) = self.fact_rows.get(&row) else {
            return 0;
        };
        if !crate::Formats::writes(crate::Layout::FactRows) {
            return 0;
        }
        serde_json::to_string(&(row, rows)).map_or(0, |json| json.len())
    }

    fn tail_bytes(&self, run: Run) -> usize {
        let zero = match run {
            Run::Events => Record::Segment {
                first: 0,
                last: 0,
                row: 0,
            },
            Run::Facts => Record::Facts {
                first: 0,
                last: 0,
                row: 0,
            },
        };
        let line = crate::encode(std::slice::from_ref(&zero)).map_or(0, |line| line.len());
        let fields = digits(0) * 3;
        let pair = format!("[{},{}],", 0, 0).len() - digits(0) * 2;
        self.run_tail(run)
            .iter()
            .map(|segment| {
                let end = self
                    .recorded_end(segment.row)
                    .map_or(0, |end| pair + digits(segment.row) + digits(end));
                let index = match run {
                    Run::Events => 0,
                    Run::Facts => self.fact_rows_bytes(segment.row),
                };
                line - fields
                    + digits(segment.first)
                    + digits(segment.last)
                    + digits(segment.row)
                    + end
                    + index
            })
            .sum()
    }

    pub(crate) fn segment_page(&self, head: usize) -> Result<Option<Record>, StoreError> {
        if head == 0 {
            return Ok(None);
        }
        let tails = self.tails();
        let rest = head.saturating_sub(self.pageable_of(&tails));
        let due = |bytes: usize| bytes >= rest;
        for (run, tail) in [Run::Events, Run::Facts].into_iter().zip(tails) {
            if due(tail)
                && let Some(first) = self.run_tail(run).first()
            {
                let mut paged = self.tail_paged(run);
                if !crate::Formats::writes(crate::Layout::FactRows) {
                    for entry in &mut paged {
                        entry.5 = None;
                    }
                }
                return Ok(Some(Record::Stored {
                    key: segment_page_key(run, 0, first.first),
                    value: serde_json::to_string(&paged).map_err(invalid)?.into(),
                }));
            }
            for (level, spans) in self.segment_pages.levels(run).iter().enumerate() {
                if spans.len() < 2 || !due(spans_bytes(spans)) {
                    continue;
                }
                return Ok(Some(Record::Stored {
                    key: segment_page_key(run, level + 1, spans[0].0),
                    value: serde_json::to_string(spans).map_err(invalid)?.into(),
                }));
            }
        }
        Ok(None)
    }

    fn page_segments(&mut self, key: &str, value: &str) -> Result<(), StoreError> {
        let Some((run, level)) = segment_page_of(key)? else {
            return Ok(());
        };
        let span = segment_page_span(level, value)?;
        if span.1 <= self.run_floor(run) || self.segment_pages.holds(run, span) {
            return Ok(());
        }
        if level == 0 {
            let tail = match run {
                Run::Events => &mut self.segments,
                Run::Facts => &mut self.fact_segments,
            };
            tail.retain(|segment| !span.holds(Span(segment.first, segment.last)));
        }
        let levels = self.segment_pages.levels_mut(run);
        if levels.len() <= level {
            levels.resize_with(level + 1, Vec::new);
        }
        if let Some(below) = level.checked_sub(1) {
            levels[below].retain(|held| !span.holds(*held));
        }
        let at = levels[level].partition_point(|held| held.0 < span.0);
        levels[level].insert(at, span);
        Ok(())
    }

    pub(crate) fn runs(&self, run: Run, from: u64, to: u64) -> Result<Vec<Paged>, Vec<String>> {
        let mut queue = BTreeMap::new();
        for (level, spans) in self.segment_pages.levels(run).iter().enumerate() {
            for span in spans.iter().filter(|span| span.meets(from, to)) {
                queue.insert((span.0, level), *span);
            }
        }
        let mut found = Vec::new();
        let mut cold = Vec::new();
        while let Some(((first, level), _)) = queue.pop_first() {
            let key = segment_page_key(run, level, first);
            let Some(value) = self.stored(&key) else {
                cold.push(key);
                continue;
            };
            if let Some(below) = level.checked_sub(1) {
                let spans: Vec<Span> =
                    serde_json::from_str(value).expect("a stored segment page decodes");
                for span in spans.into_iter().filter(|span| span.meets(from, to)) {
                    queue.insert((span.0, below), span);
                }
            } else {
                let entries: Vec<Paged> =
                    serde_json::from_str(value).expect("a stored segment page decodes");
                found.extend(
                    entries
                        .into_iter()
                        .filter(|entry| Span(entry.0, entry.1).meets(from, to)),
                );
            }
        }
        if !cold.is_empty() {
            return Err(cold);
        }
        found.extend(
            self.tail_paged(run)
                .into_iter()
                .filter(|entry| Span(entry.0, entry.1).meets(from, to)),
        );
        found.sort_by_key(|entry| entry.0);
        Ok(found)
    }

    pub(crate) fn blob_paged(&self, digest: &Digest) -> Result<Option<Paged>, Vec<String>> {
        let Some(seq) = self.blob_seq(digest) else {
            return Ok(None);
        };
        if let Some(paged) = self.released_paged(digest, seq) {
            return Ok(Some(paged));
        }
        if let Some(pinned) = self
            .floor
            .blobs
            .iter()
            .find(|pinned| pinned.segment.first <= seq && seq <= pinned.segment.last)
        {
            let segment = pinned.segment;
            return Ok(Some(Paged(
                segment.first,
                segment.last,
                segment.row,
                pinned.end,
                self.recorded_end(segment.row),
                None,
            )));
        }
        Ok(self.runs(Run::Facts, seq, seq)?.into_iter().next())
    }

    #[must_use]
    pub fn fact_segments(&self) -> &[Segment] {
        &self.fact_segments
    }

    #[must_use]
    pub const fn fact_row(&self) -> u64 {
        self.fact_row
    }

    #[must_use]
    pub const fn sealed_facts(&self) -> u64 {
        self.fact_base
    }

    fn fact_cut(&self, keep: u64) -> u64 {
        if crate::sim::mutated(crate::sim::Mutation::FactsResident) {
            return self.fact_base + 1;
        }
        keep.min(self.next_fact())
    }

    fn sealed_fact_segment(&self, keep: u64) -> Option<Segment> {
        let last = self.fact_cut(keep).checked_sub(1)?;
        (last > self.fact_base).then_some(Segment {
            first: self.fact_base + 1,
            last,
            row: self.fact_row,
        })
    }

    pub(crate) fn seal_facts(&mut self, row: u64, keep: u64, end: Option<u64>) {
        if let Some(end) = end {
            assert!(
                self.fact_row < end,
                "a sealed fact segment ends past its first row"
            );
            assert!(
                end <= row,
                "a sealed fact segment ends at or below its head"
            );
            let held = *self.segment_ends.entry(self.fact_row).or_insert(end);
            assert_eq!(
                held, end,
                "a fact segment ends where its event segment ends"
            );
        }
        let indexing = std::mem::take(&mut self.indexing);
        if let Some(segment) = self.sealed_fact_segment(keep) {
            if let Some(rows) = self.listed_rows(&indexing, segment, row) {
                self.fact_rows.insert(segment.row, rows.to_vec());
            }
            let sealed = usize::try_from(segment.last - self.fact_base)
                .expect("a sealed fact count fits in usize");
            self.facts.drain(..sealed);
            self.fact_states.drain(..sealed);
            self.fact_base = segment.last;
            self.fact_segments.push(segment);
        }
        if !crate::sim::mutated(crate::sim::Mutation::BlobsResident) {
            let cut = self.fact_cut(keep);
            for key in self.blob_keys(|seq| seq < cut) {
                self.stored.remove(&key);
                self.bodies.remove(&key);
                self.released.remove(&key);
            }
        }
        assert!(
            self.released.is_empty(),
            "a snapshot seals every released blob"
        );
        self.fact_row = self.ahead_floor(row);
        self.folded_through = self.next_fact() - 1;
    }

    fn listed_rows<'a>(
        &self,
        indexing: &'a Indexing,
        segment: Segment,
        head: u64,
    ) -> Option<&'a [FactRow]> {
        if !crate::Formats::writes(crate::Layout::FactRows) {
            return None;
        }
        let Indexing::Listed(rows) = indexing else {
            return None;
        };
        let end = self.recorded_end(segment.row).unwrap_or(head);
        assert!(
            listed(rows, segment, end),
            "a fact row index lists each row of its sealed facts in order"
        );
        Some(rows)
    }

    pub(crate) fn fact_row_landed(&mut self, row: u64, rows: u64, first: u64, alone: bool) {
        assert!(rows > 0, "a fact row spans a row");
        assert!(
            first > self.fact_base,
            "a landed fact row holds unsealed facts"
        );
        let alone = alone || crate::sim::mutated(crate::sim::Mutation::FactRowsUnlisted);
        match &mut self.indexing {
            Indexing::Listed(listed) if alone => {
                assert!(
                    listed
                        .last()
                        .is_none_or(|last| last.range().end <= row && last.first() < first),
                    "fact rows land in order"
                );
                listed.push(FactRow(row, rows, first));
            }
            indexing => *indexing = Indexing::Unlisted,
        }
    }

    pub(crate) fn resident_first(&self) -> Option<u64> {
        (!self.facts.is_empty()).then_some(self.fact_base + 1)
    }

    pub(crate) fn alone(&mut self, row: u64) -> bool {
        self.alone.take() == Some(row)
    }

    fn pending_fact_rows(&self, keep: u64) -> Option<(u64, &[FactRow])> {
        let segment = self.sealed_fact_segment(keep)?;
        self.listed_rows(
            &self.indexing,
            segment,
            self.fact_ending.unwrap_or(self.seq + 1),
        )
        .map(|rows| (segment.row, rows))
    }

    fn ahead_floor(&self, head: u64) -> u64 {
        let floor = if crate::sim::mutated(crate::sim::Mutation::AheadLandedEarly) {
            self.bodies
                .values()
                .map(|body| body.row)
                .fold(head, u64::min)
        } else {
            let starts = self
                .bodies
                .values()
                .map(|body| (body.row + body.rows, body.row))
                .collect::<BTreeMap<_, _>>();
            let mut floor = head;
            for _ in 0..starts.len() {
                let Some(start) = starts.get(&floor) else {
                    break;
                };
                floor = *start;
            }
            floor
        };
        assert!(floor <= head, "a fact segment starts at or below its head");
        let pointed = self
            .bodies
            .values()
            .filter(|body| body.row >= floor && body.row < head)
            .map(|body| body.rows.min(head - body.row))
            .sum::<u64>();
        assert!(
            pointed <= head - floor,
            "bodies below a head do not overlap"
        );
        crate::sim::unpointed_rows(head - floor - pointed);
        floor
    }

    fn blob_keys(&self, sealed: impl Fn(u64) -> bool) -> Vec<String> {
        self.blob_seqs
            .iter()
            .zip(self.unsequenced_blobs..)
            .filter(|(seq, _)| sealed(**seq))
            .filter_map(|(_, index)| {
                let digest = self.values.digest(BlobRef::from_index(index))?;
                Some(digest.key().as_str().to_owned())
            })
            .collect()
    }

    #[must_use]
    pub fn sealed_blob(&self, digest: &Digest) -> Option<Segment> {
        let index = self
            .values
            .blob(digest)?
            .index()
            .checked_sub(self.unsequenced_blobs)?;
        let seq = *self.blob_seqs.get(index as usize)?;
        self.fact_segments
            .iter()
            .copied()
            .chain(self.floor.blobs.iter().map(|pinned| pinned.segment))
            .find(|segment| segment.first <= seq && seq <= segment.last)
    }

    #[must_use]
    pub fn blob_seq(&self, digest: &Digest) -> Option<u64> {
        let index = self
            .values
            .blob(digest)?
            .index()
            .checked_sub(self.unsequenced_blobs)?;
        self.blob_seqs.get(index as usize).copied()
    }

    #[must_use]
    pub fn segment_end(&self, segment: Segment) -> u64 {
        if let Some(pinned) = self
            .floor
            .blobs
            .iter()
            .find(|pinned| pinned.segment == segment)
        {
            return pinned.end;
        }
        let end = self
            .fact_segments
            .iter()
            .find(|later| later.row > segment.row)
            .map_or(self.fact_row, |later| later.row);
        self.scan_end(segment.row, end)
    }

    #[must_use]
    pub fn scan_end(&self, row: u64, end: u64) -> u64 {
        if crate::sim::mutated(crate::sim::Mutation::SegmentEndsIgnored) {
            return end;
        }
        self.segment_ends.get(&row).map_or(end, |recorded| {
            assert!(
                row < *recorded,
                "a recorded segment end follows its first row"
            );
            (*recorded).min(end)
        })
    }

    pub(crate) fn recorded_end(&self, row: u64) -> Option<u64> {
        self.segment_ends.get(&row).copied()
    }

    pub(crate) const fn ending(&mut self, end: Option<u64>) {
        self.ending = end;
    }

    pub(crate) const fn ending_facts(&mut self, end: Option<u64>) {
        self.fact_ending = end;
    }

    fn recorded_ends(&self) -> Vec<(u64, u64)> {
        let facts = self
            .fact_ending
            .filter(|_| self.fact_row != self.segment_row)
            .map(|end| (self.fact_row, end));
        let pending = self
            .ending
            .map(|end| (self.segment_row, end))
            .into_iter()
            .chain(facts)
            .collect::<Vec<_>>();
        assert!(
            facts.is_none_or(|(row, end)| row < end),
            "a pending fact segment end follows its first row"
        );
        self.segment_ends
            .range(self.first_segment_row()..)
            .map(|(row, end)| (*row, *end))
            .filter(|(row, _)| pending.iter().all(|(sealing, _)| row != sealing))
            .chain(pending.iter().copied())
            .collect()
    }

    fn first_segment_row(&self) -> u64 {
        self.segments
            .first()
            .into_iter()
            .chain(self.fact_segments.first())
            .map(|segment| segment.row)
            .min()
            .unwrap_or(self.segment_row)
    }

    pub(crate) fn prune_ends(&mut self) {
        let first = self.first_segment_row();
        self.segment_ends = self.segment_ends.split_off(&first);
        self.fact_rows = self.fact_rows.split_off(&self.first_fact_row());
    }

    fn first_fact_row(&self) -> u64 {
        self.fact_segments
            .first()
            .map_or(self.fact_row, |segment| segment.row)
    }

    #[must_use]
    pub const fn floor(&self) -> &Floor {
        &self.floor
    }

    pub fn compacted_states(&self) -> Vec<String> {
        let mut states = self
            .state_names
            .iter()
            .map(String::as_str)
            .chain(self.hosts.keys().filter_map(|key| cached_state_of(key)))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        states.sort_unstable();
        states.dedup();
        states
    }

    pub(crate) fn pinned_rows(&self) -> Vec<std::ops::Range<u64>> {
        let mut rows = self
            .groups
            .iter()
            .map(|(row, (rows, _))| *row..*row + *rows)
            .chain(
                self.placed
                    .iter()
                    .map(|(row, (rows, _))| *row..*row + *rows),
            )
            .chain(
                self.pages
                    .values()
                    .chain(self.interiors.values())
                    .chain(self.leaves.values())
                    .chain(self.root.iter())
                    .chain(
                        self.runs
                            .values()
                            .flat_map(|run| run.chunks.values().chain(run.pages.values())),
                    )
                    .map(|page| page.section())
                    .map(|section| section.row..section.row + section.rows),
            )
            .chain(
                self.chains
                    .values()
                    .map(|keyframe| *keyframe..*keyframe + 1),
            )
            .chain(
                self.responses
                    .values()
                    .flatten()
                    .map(|response| response.first..response.last + 1),
            )
            .collect::<Vec<_>>();
        rows.sort_by_key(|range| range.start);
        rows
    }

    pub(crate) fn compact(&mut self, floor: Floor) -> Compacted {
        if crate::sim::mutated(crate::sim::Mutation::CompactionDropsRetired) {
            self.retired.clear();
        }
        let events = self
            .segments
            .iter()
            .take_while(|segment| segment.last <= floor.events)
            .count();
        let facts = self
            .fact_segments
            .iter()
            .take_while(|segment| segment.last <= floor.facts)
            .count();
        let pages = self.segment_pages.clone();
        self.segment_pages.drop_through(Run::Events, floor.events);
        self.segment_pages.drop_through(Run::Facts, floor.facts);
        Compacted {
            events: self.segments.drain(..events).collect(),
            facts: self.fact_segments.drain(..facts).collect(),
            floor: std::mem::replace(&mut self.floor, floor),
            pages,
        }
    }

    pub(crate) fn uncompact(&mut self, compacted: Compacted) {
        let Compacted {
            mut events,
            mut facts,
            floor,
            pages,
        } = compacted;
        self.segment_pages = pages;
        events.append(&mut self.segments);
        self.segments = events;
        facts.append(&mut self.fact_segments);
        self.fact_segments = facts;
        self.floor = floor;
    }

    #[must_use]
    pub fn blob_resident(&self, digest: &Digest) -> bool {
        self.stored.contains_key(digest.key().as_str())
    }

    #[must_use]
    pub fn blob_released(&self, digest: &Digest) -> bool {
        self.released.contains_key(digest.key().as_str())
    }

    fn released_paged(&self, digest: &Digest, seq: u64) -> Option<Paged> {
        if !self.blob_released(digest) {
            return None;
        }
        assert!(
            seq > self.fact_base,
            "a released blob is folded from the open fact segment"
        );
        assert!(
            self.released_end > self.fact_row,
            "a released blob's rows landed in the open fact segment"
        );
        Some(Paged(
            self.fact_base + 1,
            self.next_fact() - 1,
            self.fact_row,
            self.released_end,
            None,
            None,
        ))
    }

    pub(crate) fn release_blobs(&mut self, end: u64) {
        if crate::sim::mutated(crate::sim::Mutation::BlobsResident)
            || crate::sim::mutated(crate::sim::Mutation::FactsResident)
        {
            return;
        }
        let from = self.released_through.max(self.fact_base);
        let skip = usize::try_from(from - self.fact_base).expect("a fact offset fits in usize");
        let digests = self
            .facts
            .get(skip..)
            .unwrap_or_default()
            .iter()
            .filter_map(|fact| match fact {
                Fact::Marker(Marker::Blob { digest, .. }) => Some(*digest),
                _ => None,
            })
            .collect::<Vec<_>>();
        for digest in digests {
            let key = digest.key();
            if let Some(value) = self.stored.remove(key.as_str()) {
                self.released
                    .insert(key.as_str().to_owned(), value.len() as u64);
            }
        }
        assert!(end >= self.released_end, "landed rows only grow");
        self.released_through = self.next_fact() - 1;
        self.released_end = end;
    }

    pub(crate) fn keep_opened_blobs(&mut self) {
        assert!(
            self.released.is_empty(),
            "an opened fold has released no blob"
        );
        self.released_through = self.next_fact() - 1;
    }

    pub(crate) fn blob_body(&self, digest: &Digest) -> Option<Body> {
        self.bodies.get(digest.key().as_str()).copied()
    }

    pub(crate) fn body_ranges(&self) -> Vec<Range<u64>> {
        self.bodies
            .values()
            .copied()
            .chain(self.prompted.values().filter_map(|prompted| prompted.body))
            .map(Body::range)
            .collect()
    }

    pub(crate) fn point_ahead(&mut self, pointers: BTreeMap<String, Body>) {
        assert!(
            pointers.keys().all(|key| self.stored.contains_key(key)),
            "a blob written ahead is resident until its commit lands"
        );
        self.ahead = pointers;
    }

    pub(crate) fn ahead_body(&self, key: &str) -> Option<Body> {
        self.ahead.get(key).copied()
    }

    pub(crate) fn land_ahead(&mut self) -> BTreeMap<String, Body> {
        let landed = std::mem::take(&mut self.ahead);
        for (key, body) in &landed {
            let removed = self.stored.remove(key);
            assert!(removed.is_some(), "a blob written ahead was resident");
            self.bodies.insert(key.clone(), *body);
        }
        for prompted in self.prompted.values_mut() {
            if prompted.body.is_none() {
                prompted.body = landed.get(prompted.blob.key().as_str()).copied();
            }
        }
        assert!(
            self.ahead.is_empty(),
            "landed rows leave no pointer pending"
        );
        landed
    }

    pub(crate) fn lend(&mut self, digest: Digest, json: Box<RawValue>) {
        assert!(
            self.blob_body(&digest).is_some() || self.blob_released(&digest),
            "a lent blob has a body written ahead or was released"
        );
        assert_eq!(
            Digest::of(json.get().as_bytes()),
            digest,
            "a lent blob is the body its pointer names"
        );
        self.lent.insert(digest, json);
    }

    pub(crate) fn unlend(&mut self) {
        self.lent.clear();
        assert!(
            self.lent.is_empty(),
            "a fact lends its blobs only while it folds"
        );
    }

    pub(crate) fn hand(&mut self, rows: BTreeMap<u64, String>) {
        assert!(self.on_hand.is_empty(), "a fold holds one batch of rows");
        self.on_hand = rows;
    }

    pub(crate) fn unhand(&mut self) -> BTreeMap<u64, String> {
        std::mem::take(&mut self.on_hand)
    }

    #[must_use]
    pub fn unowned_stored(&self) -> usize {
        self.stored.keys().filter(|key| !key.contains('\n')).count()
    }

    pub(crate) fn archived_blobs(&self, keep_fact: u64) -> BTreeSet<String> {
        if self.blob_cold.is_some()
            && !crate::sim::mutated(crate::sim::Mutation::ColdArchiveIndexed)
        {
            return self
                .stored
                .keys()
                .filter(|key| !key.contains('\n'))
                .chain(self.bodies.keys())
                .chain(self.ahead.keys())
                .cloned()
                .collect();
        }
        let cut = self.fact_cut(keep_fact);
        self.blob_keys(|seq| seq >= cut)
            .into_iter()
            .filter(|key| {
                self.stored.contains_key(key)
                    || self.bodies.contains_key(key)
                    || self.ahead.contains_key(key)
            })
            .collect()
    }

    pub(crate) const fn resident_fact_floor(&self) -> u64 {
        self.fact_base + 1
    }

    #[must_use]
    pub fn unsealed(&self) -> Option<Segment> {
        self.kept.map(|(first, last)| Segment {
            first,
            last,
            row: self.segment_row,
        })
    }

    pub(crate) fn release(&mut self) {
        let events = std::mem::take(&mut self.events);
        if let (Some(first), Some(last)) = (events.first(), events.last()) {
            self.kept = Some((self.kept.map_or(first.seq, |(first, _)| first), last.seq));
        }
    }

    fn sealed(&self, keep: u64) -> Option<Segment> {
        let first = self
            .kept
            .map(|(first, _)| first)
            .or_else(|| self.events.first().map(|event| event.seq))?;
        let last = self
            .events
            .iter()
            .take_while(|event| event.seq < keep)
            .last()
            .map(|event| event.seq)
            .or_else(|| self.kept.map(|(_, last)| last))?;
        Some(Segment {
            first,
            last,
            row: self.segment_row,
        })
    }

    fn garbage(
        &self,
        links: &mut HashMap<String, Links>,
        marks: &mut BTreeMap<String, Vec<String>>,
        collectable: impl Fn(&str) -> bool,
    ) -> Option<Vec<bool>> {
        let mut firsts: HashMap<&str, usize> = HashMap::new();
        let mut holders = Vec::new();
        for (position, (key, value)) in self.stored.iter().enumerate() {
            if let Some((state, content)) = key.split_once('\n')
                && content.starts_with("b3:")
                && collectable(state)
            {
                let first = *firsts.entry(content).or_insert(holders.len());
                holders.push((first, position, state, &**value));
            }
        }
        marks.retain(|state, _| self.checkpoints.contains_key(state));
        let mut queue = Vec::new();
        for (state, checkpoint) in self
            .checkpoints
            .iter()
            .filter(|(state, _)| collectable(state))
        {
            let references = marks.entry(state.clone()).or_insert_with(|| {
                EncodedPayload::references(&checkpoint.payload)
                    .map(str::to_owned)
                    .collect()
            });
            queue.extend(
                references
                    .iter()
                    .filter_map(|content| firsts.get_key_value(content.as_str()))
                    .map(|(content, _)| *content),
            );
        }
        if !crate::sim::mutated(crate::sim::Mutation::CellRootsSkipped) {
            let live = self
                .cells
                .iter()
                .filter(|((session, _), _)| collectable(session))
                .flat_map(|(_, updates)| updates);
            for update in live {
                queue.extend(
                    EncodedPayload::references(update.get())
                        .filter_map(|content| firsts.get_key_value(content))
                        .map(|(content, _)| *content),
                );
            }
        }
        let mut visited = vec![false; holders.len()];
        while let Some(content) = queue.pop() {
            let Some(&first) = firsts.get(content) else {
                continue;
            };
            if std::mem::replace(&mut visited[first], true) {
                continue;
            }
            let (_, _, state, value) = holders[first];
            let chunk_key = |chunk: &str| format!("{state}\n{chunk}");
            let known = match links.get(content) {
                Some(known) => {
                    if !known
                        .chunks
                        .iter()
                        .all(|chunk| self.stored.contains_key(&chunk_key(chunk)))
                    {
                        return None;
                    }
                    known
                }
                None => {
                    let requested = Cell::new(Vec::new());
                    let chunk = |chunk: &str| {
                        let mut seen = requested.take();
                        seen.push(chunk.to_owned());
                        requested.set(seen);
                        self.stored.get(&chunk_key(chunk)).map(|value| &**value)
                    };
                    let mut references = Vec::new();
                    EncodedPayload::assembled_references(value, &chunk, &mut |content| {
                        references.push(content.to_owned());
                    })?;
                    links.entry(content.to_owned()).or_insert(Links {
                        chunks: requested.take(),
                        references,
                    })
                }
            };
            queue.extend(
                known
                    .references
                    .iter()
                    .filter_map(|content| firsts.get_key_value(content.as_str()))
                    .map(|(content, _)| *content),
            );
        }
        links.retain(|content, _| firsts.contains_key(content.as_str()));
        let mut garbage = vec![false; self.stored.len()];
        for &(first, position, _, _) in &holders {
            garbage[position] = !visited[first];
        }
        Some(garbage)
    }

    pub(crate) fn collect(&mut self, collectable: &BTreeSet<String>) -> usize {
        let in_collectable = |key: &str| {
            key.split_once('\n')
                .is_some_and(|(state, _)| collectable.contains(state))
        };
        let before = self.dead.len();
        self.dead.retain(|key, _| !in_collectable(key));
        let mut collected = before - self.dead.len();
        let states = self
            .stored
            .keys()
            .filter_map(|key| key.split_once('\n').map(|(state, _)| state))
            .collect::<BTreeSet<_>>();
        let complete = states
            .into_iter()
            .filter(|state| self.complete(state))
            .map(str::to_owned)
            .collect::<BTreeSet<_>>();
        let mut links = std::mem::take(&mut self.links);
        let mut marks = std::mem::take(&mut self.marks);
        let garbage = self.garbage(&mut links, &mut marks, |state| complete.contains(state));
        self.links = links;
        self.marks = marks;
        let Some(garbage) = garbage else {
            return collected;
        };
        let mut garbage = garbage.into_iter();
        let unreached = self
            .stored
            .extract_if(.., |_, _| garbage.next() == Some(true))
            .collect::<Vec<_>>();
        collected += unreached.len();
        self.dead.extend(
            unreached
                .into_iter()
                .filter(|(key, _)| !in_collectable(key)),
        );
        collected
    }

    fn references_of(&self, state: &str, value: &str) -> Option<Vec<String>> {
        let chunk = |chunk: &str| {
            self.stored
                .get(&format!("{state}\n{chunk}"))
                .map(|value| &**value)
        };
        let mut references = Vec::new();
        EncodedPayload::assembled_references(value, &chunk, &mut |content| {
            references.push(format!("{state}\n{content}"));
        })?;
        Some(references)
    }

    fn holds_dead(&self, state: &str) -> bool {
        let prefix = format!("{state}\n");
        self.dead
            .range::<str, _>((Bound::Included(prefix.as_str()), Bound::Unbounded))
            .next()
            .is_some_and(|(key, _)| key.starts_with(&prefix))
    }

    pub(crate) fn revive(&mut self, pushed: &[Record]) -> Vec<Record> {
        if self.dead.is_empty() {
            return Vec::new();
        }
        let mut queue = Vec::new();
        for record in pushed {
            match record {
                Record::Checkpoint { payload, state, .. } if self.holds_dead(state) => queue
                    .extend(
                        EncodedPayload::references(payload)
                            .map(|content| format!("{state}\n{content}")),
                    ),
                Record::Stored { key, value } => {
                    if let Some((state, content)) = key.split_once('\n')
                        && content.starts_with("b3:")
                        && self.holds_dead(state)
                    {
                        queue.extend(self.references_of(state, value).into_iter().flatten());
                    }
                }
                _ => {}
            }
        }
        let mut revived = Vec::new();
        while let Some(key) = queue.pop() {
            let Some((key, value)) = self.dead.remove_entry(&key) else {
                continue;
            };
            if let Some((state, _)) = key.split_once('\n') {
                queue.extend(self.references_of(state, &value).into_iter().flatten());
            }
            let record = Record::Stored {
                key: key.clone(),
                value: value.clone(),
            };
            match self.defer(&record) {
                Some(pending) => pending.push(record.clone()),
                None => {
                    self.stored.insert(key, value);
                }
            }
            revived.push(record);
        }
        revived
    }

    fn drop_turns(&mut self, drop: impl Fn(&Turn) -> bool) {
        let models = &mut self.models;
        let responses = &mut self.responses;
        let streaming = &mut self.streaming;
        let prompted = &mut self.prompted;
        let unresolved = &mut self.unresolved;
        let lowered = &mut self.lowered;
        self.turns.retain(|turn| {
            let gone = drop(turn);
            if gone {
                prompted.remove(&turn.id);
                unresolved.remove(&turn.id);
                lowered.remove(&turn.id);
                models.remove(&turn.id);
                responses.remove(&turn.id);
                streaming.retain(|_, open| open.turn != turn.id);
            }
            !gone
        });
        self.index = self
            .turns
            .iter()
            .enumerate()
            .map(|(position, turn)| (turn.id.clone(), position))
            .collect();
    }

    pub(crate) fn unadmit(&mut self, id: &str, seq: u64) {
        self.drop_turns(|turn| turn.id == id);
        if let Some(position) = self.events.iter().rposition(|event| event.seq == seq) {
            self.hot_bytes -= self.events.remove(position).event.get().len();
        }
    }

    pub(crate) fn retire(&mut self, keep: usize) -> usize {
        let excess = self.retire_turns(keep);
        let index = &self.index;
        self.holds
            .retain(|_, hold| !hold.prunable(|turn| index.contains_key(turn)));
        excess
    }

    fn retire_turns(&mut self, keep: usize) -> usize {
        let mut finished = self
            .turns
            .iter()
            .filter_map(|turn| match turn.phase {
                Phase::Finished { last, .. } => Some(last),
                _ => None,
            })
            .collect::<Vec<_>>();
        let excess = finished.len().saturating_sub(keep);
        if excess == 0 {
            return 0;
        }
        finished.sort_unstable();
        let cutoff = finished[excess - 1];
        for turn in &self.turns {
            if let Phase::Finished { last, outcome, .. } = turn.phase
                && last <= cutoff
            {
                self.retired.insert(
                    tag(&turn.id),
                    Retired {
                        digest: tag(&turn.digest),
                        first: turn.first,
                        hand: turn.hand.as_deref().map(Box::from),
                        last,
                        outcome,
                    },
                );
            }
        }
        self.drop_turns(
            |turn| matches!(turn.phase, Phase::Finished { last, .. } if last <= cutoff),
        );
        excess
    }

    pub(crate) fn seal(&mut self, row: u64, keep: u64) {
        if let Some(end) = self.ending.take() {
            assert!(
                self.segment_row < end && end <= row,
                "a sealed segment ends between its first row and the next snapshot"
            );
            self.segment_ends.insert(self.segment_row, end);
        }
        if let Some(segment) = self.sealed(keep) {
            self.segments.push(segment);
            self.kept = None;
            self.events.retain(|event| event.seq >= keep);
            self.hot_bytes = self
                .events
                .iter()
                .map(|event| event.event.get().len())
                .sum();
        }
        self.segment_row = row;
    }

    #[must_use]
    pub fn checkpoint(&self, state: &str) -> Option<&Checkpoint> {
        self.checkpoints.get(state)
    }

    pub fn checkpoints(&self) -> impl Iterator<Item = (&str, &Checkpoint)> {
        self.checkpoints
            .iter()
            .map(|(state, checkpoint)| (state.as_str(), checkpoint))
    }

    pub fn stored_of<'a>(&'a self, state: &str) -> impl Iterator<Item = (&'a str, &'a str)> {
        let prefix = format!("{state}\n");
        let start = prefix.len();
        self.stored
            .range::<str, _>((Bound::Included(prefix.as_str()), Bound::Unbounded))
            .take_while(move |(key, _)| key.starts_with(&prefix))
            .map(move |(key, value)| (&key[start..], &**value))
    }

    #[must_use]
    pub fn stored_bytes(&self) -> usize {
        self.stored
            .iter()
            .chain(&self.dead)
            .map(|(key, value)| key.len() + value.len())
            .sum()
    }

    #[must_use]
    pub fn contains(&self, key: &str) -> bool {
        self.stored(key).is_some()
            || self.released.contains_key(key)
            || self.shelf_of(key).is_some()
            || matches!(
                self.owners.get(key),
                Some(Owner::Cold { entry, .. }) if !entry.legacy && !entry.sections.is_empty()
            )
    }

    #[must_use]
    pub fn stored(&self, key: &str) -> Option<&str> {
        self.stored_shared(key).map(|value| &**value)
    }

    pub(crate) fn stored_shared(&self, key: &str) -> Option<&nanocode_durability_core::Text> {
        self.stored.get(key).or_else(|| self.dead.get(key))
    }

    #[must_use]
    pub const fn wakes(&self) -> &Wakes {
        &self.wakes
    }

    pub(crate) fn restore_wake(&mut self, key: &str, held: Option<ArmedWake>) {
        self.wakes.restore(key, held);
    }

    #[must_use]
    pub fn host(&self, key: &str) -> Option<&RawValue> {
        self.hosts.get(key).map(AsRef::as_ref)
    }

    pub fn hosts(&self) -> impl Iterator<Item = (&str, &RawValue)> {
        self.hosts
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_ref()))
    }

    pub fn stored_all(&self) -> impl Iterator<Item = (&str, &str)> {
        let dead = self
            .dead
            .iter()
            .filter(|(key, _)| !self.stored.contains_key(*key));
        self.stored
            .iter()
            .chain(dead)
            .map(|(key, value)| (key.as_str(), &**value))
    }

    pub fn models_all(&self) -> impl Iterator<Item = (&str, &[Box<RawValue>])> {
        self.models
            .iter()
            .map(|(turn, responses)| (turn.as_str(), responses.as_slice()))
    }

    pub fn cells(&self) -> impl Iterator<Item = (&str, u64, &[Box<RawValue>])> {
        self.cells
            .iter()
            .map(|((session, cell), updates)| (session.as_str(), *cell, updates.as_slice()))
    }

    pub fn cells_of(
        &self,
        session: Option<&str>,
    ) -> impl Iterator<Item = (&str, u64, &[Box<RawValue>])> {
        let range = match session {
            Some(session) => (
                Bound::Included((session.to_owned(), 0)),
                Bound::Included((session.to_owned(), u64::MAX)),
            ),
            None => (Bound::Unbounded, Bound::Unbounded),
        };
        self.cells
            .range(range)
            .map(|((session, cell), updates)| (session.as_str(), *cell, updates.as_slice()))
    }

    #[must_use]
    pub fn models(&self, turn: &str) -> &[Box<RawValue>] {
        self.models.get(turn).map_or(&[], Vec::as_slice)
    }

    #[must_use]
    pub fn responses(&self, turn: &str) -> &[Response] {
        self.responses.get(turn).map_or(&[], Vec::as_slice)
    }

    fn part(&mut self, part: &PartRef<'_>) -> Result<(), StoreError> {
        if part.attempt.is_empty() {
            return Err(invalid("a response part names no attempt"));
        }
        let Some(next) = part.seq.checked_add(1) else {
            return Err(invalid(format!(
                "response {} streams part {} past the last part a u32 counts",
                part.attempt, part.seq
            )));
        };
        if part.turn.is_empty() {
            return Err(invalid(format!(
                "response part {} names no turn",
                part.attempt
            )));
        }
        let open = self
            .streaming
            .entry(part.attempt.to_owned())
            .or_insert_with(|| Streaming {
                turn: part.turn.to_owned(),
                blocks: Vec::new(),
            });
        if open.turn != part.turn {
            return Err(invalid(format!(
                "response {} streams into turns {} and {}",
                part.attempt, open.turn, part.turn
            )));
        }
        let known = open
            .blocks
            .iter_mut()
            .find(|known| (known.block, known.kind) == (part.block, part.kind));
        let Some(known) = known else {
            open.blocks.push(Streamed {
                block: part.block,
                kind: part.kind,
                bytes: part.bytes,
                parts: 1,
                next,
                whole: part.seq == 0,
            });
            return Ok(());
        };
        if part.seq != known.next {
            return Err(invalid(format!(
                "response {} block {} {:?} streams part {} where part {} is next",
                part.attempt, part.block, part.kind, part.seq, known.next
            )));
        }
        known.bytes += part.bytes;
        known.parts += 1;
        known.next = next;
        Ok(())
    }

    fn verify_seal(&mut self, turn: &str, response: &Response) -> Result<(), StoreError> {
        let Some(open) = self.streaming.remove(&response.attempt) else {
            return Ok(());
        };
        if open.turn != turn {
            return Err(invalid(format!(
                "response {} streamed into turn {} and was sealed in turn {turn}",
                response.attempt, open.turn
            )));
        }
        if crate::sim::mutated(crate::sim::Mutation::SealUnverified) {
            return Ok(());
        }
        for streamed in open.blocks.iter().filter(|streamed| streamed.whole) {
            let sealed = response
                .blocks
                .iter()
                .find(|block| (block.block, block.kind) == (streamed.block, streamed.kind));
            let Some(sealed) = sealed else {
                return Err(invalid(format!(
                    "response {} streamed block {} {:?} that its seal leaves out",
                    response.attempt, streamed.block, streamed.kind
                )));
            };
            if (sealed.bytes, sealed.parts) != (streamed.bytes, streamed.parts) {
                return Err(invalid(format!(
                    "response {} seals block {} {:?} as {} bytes in {} parts, not the {} bytes in {} parts it streamed",
                    response.attempt,
                    streamed.block,
                    streamed.kind,
                    sealed.bytes,
                    sealed.parts,
                    streamed.bytes,
                    streamed.parts
                )));
            }
        }
        Ok(())
    }

    fn responded(&mut self, turn: &str, response: Response) -> Result<(), StoreError> {
        if response.attempt.is_empty() {
            return Err(invalid(format!("turn {turn} responded without an attempt")));
        }
        if response.first > response.last {
            return Err(invalid(format!(
                "response {} names rows {} after {}",
                response.attempt, response.first, response.last
            )));
        }
        if response.first < self.floor.row {
            return Err(invalid(format!(
                "response {} names row {} below the floor row {}",
                response.attempt, response.first, self.floor.row
            )));
        }
        self.verify_seal(turn, &response)?;
        let ordered = response
            .blocks
            .windows(2)
            .all(|pair| (pair[0].block, pair[0].kind) < (pair[1].block, pair[1].kind));
        if !ordered {
            return Err(invalid(format!(
                "response {} lists its blocks out of order",
                response.attempt
            )));
        }
        let held = self.responses.entry(turn.to_owned()).or_default();
        if held.iter().any(|known| known.attempt == response.attempt) {
            return Err(invalid(format!(
                "response {} was sealed twice",
                response.attempt
            )));
        }
        held.push(response);
        Ok(())
    }

    #[must_use]
    pub fn hold(&self, key: &str) -> Option<&Hold> {
        self.holds.get(key)
    }

    pub fn holds(&self) -> impl Iterator<Item = (&str, &Hold)> {
        self.holds.iter().map(|(key, hold)| (key.as_str(), hold))
    }

    #[must_use]
    pub fn running_hold(&self, call_id: &str) -> Option<(&str, &Hold)> {
        self.holds()
            .find(|(_, hold)| matches!(hold, Hold::Running { .. }) && hold.call_id() == call_id)
    }

    pub fn open_calls(&self) -> impl Iterator<Item = (&str, &OpenCall)> {
        self.calls.iter().map(|(id, call)| (id.as_str(), call))
    }

    #[must_use]
    pub fn unknown(&self) -> Vec<String> {
        self.calls
            .iter()
            .filter(|(_, call)| call.effect.needs_row())
            .map(|(id, _)| id.clone())
            .collect()
    }

    #[must_use]
    pub fn recovering(&self) -> bool {
        self.turns.iter().any(|turn| {
            turn.recovered
                .is_some_and(|recovered| recovered.at == Some(self.seq))
        })
    }

    #[must_use]
    pub fn next_attempt(&self, turn: &str) -> u64 {
        match self.turn(turn).and_then(|turn| turn.recovered) {
            Some(Recovered {
                at: Some(at),
                attempt,
            }) if self.seq <= at => attempt + 1,
            Some(Recovered { at: None, attempt }) => attempt + 1,
            _ => 1,
        }
    }

    #[must_use]
    pub fn next_fact(&self) -> u64 {
        self.fact_base + self.facts.len() as u64 + 1
    }

    pub fn facts(&self) -> impl Iterator<Item = (u64, &StoredFact)> {
        (self.fact_base + 1..).zip(&self.facts)
    }

    fn resident_from(&self, after: u64) -> usize {
        assert!(
            after >= self.fact_base,
            "a reader of resident facts starts at or after the sealed ones"
        );
        usize::try_from(after - self.fact_base)
            .map_or(self.facts.len(), |skipped| skipped.min(self.facts.len()))
    }

    #[must_use]
    pub const fn values(&self) -> &Values {
        &self.values
    }

    fn state_id(&mut self, state: &str) -> u32 {
        if let Some(id) = self.state_index.get(state) {
            return *id;
        }
        let id = u32::try_from(self.state_names.len())
            .expect("a log holds fewer states than u32 counts");
        self.state_names.push(state.to_owned());
        self.state_last.push(0);
        self.state_index.insert(state.to_owned(), id);
        id
    }

    pub(crate) fn withdraw_facts(&mut self, from: u64) {
        assert!(
            from > self.fact_base,
            "a withdrawn admission was never sealed"
        );
        let kept =
            usize::try_from(from - 1 - self.fact_base).expect("a fact position fits in usize");
        assert!(
            self.facts[kept..]
                .iter()
                .all(|fact| !matches!(fact, Fact::Marker(Marker::Blob { .. }) | Fact::Intent(_))),
            "a withdrawn admission takes back no blob or intent"
        );
        self.facts.truncate(kept);
        self.fact_states.truncate(kept);
    }

    pub fn resident_facts(
        &self,
        after: u64,
    ) -> impl Iterator<Item = (u64, Option<&str>, &StoredFact)> {
        let skipped = self.resident_from(after.max(self.fact_base));
        (self.fact_base + skipped as u64 + 1..)
            .zip(
                self.facts[skipped..]
                    .iter()
                    .zip(&self.fact_states[skipped..]),
            )
            .map(|(seq, (fact, state))| {
                let state = state.map(|state| self.state_names[state as usize].as_str());
                (seq, state, fact)
            })
    }

    pub fn facts_after(&self, after: u64) -> impl Iterator<Item = (u64, &StoredFact)> {
        let skipped = self.resident_from(after);
        (self.fact_base + skipped as u64 + 1..).zip(&self.facts[skipped..])
    }

    pub fn facts_of<'a>(
        &'a self,
        state: &str,
        turns: bool,
        after: u64,
    ) -> impl Iterator<Item = (u64, &'a StoredFact)> + 'a {
        let own = self.state_index.get(state).copied();
        let skipped = self.resident_from(after);
        (self.fact_base + skipped as u64 + 1..)
            .zip(
                self.facts[skipped..]
                    .iter()
                    .zip(&self.fact_states[skipped..]),
            )
            .filter(move |(_, (fact, held))| match held {
                Some(_) => own.is_some() && **held == own,
                None => turns || matches!(fact, Fact::Marker(Marker::Blob { .. })),
            })
            .map(|(seq, (fact, _))| (seq, fact))
    }

    pub fn intents(&self) -> impl Iterator<Item = (&str, Option<&str>, &OpenCall)> {
        self.derived_calls.iter().filter_map(|(call_id, state)| {
            let state = state.map(|state| self.state_names[state as usize].as_str());
            Some((call_id.as_str(), state, self.calls.get(call_id)?))
        })
    }

    #[must_use]
    pub fn intent(&self, call_id: &str) -> Option<&OpenCall> {
        self.derived_calls
            .contains_key(call_id)
            .then(|| self.calls.get(call_id))
            .flatten()
    }

    fn value<'a>(&'a self, value: &'a Value) -> Result<Cow<'a, RawValue>, StoreError> {
        match value {
            Value::Inline(json) => Ok(Cow::Borrowed(json)),
            Value::Blob(blob) => {
                let digest = self
                    .values
                    .digest(*blob)
                    .ok_or_else(|| invalid(format!("blob {} was never interned", blob.index())))?;
                match (self.blob(digest), self.blob_body(digest)) {
                    (Err(FoldError::MissingBlob { .. }), _)
                        if let Some(json) = self.lent.get(digest) =>
                    {
                        Ok(Cow::Borrowed(&**json))
                    }
                    (Err(FoldError::MissingBlob { .. }), Some(body)) => {
                        let rows = self
                            .on_hand
                            .range(body.range())
                            .map(|(seq, row)| (*seq, row.clone()))
                            .collect::<Vec<_>>();
                        body_value(digest, body, rows).map(Cow::Owned)
                    }
                    (found, _) => found.map(Cow::Borrowed).map_err(StoreError::from),
                }
            }
        }
    }

    fn lower(&mut self, seq: u64, state: Option<u32>, fact: &StoredFact) -> Result<(), StoreError> {
        let runtime =
            state.is_none() || crate::sim::mutated(crate::sim::Mutation::ScopedInputLowered);
        match fact {
            Fact::Input(_) | Fact::Marker(Marker::Status { .. } | Marker::Recovery { .. })
                if !runtime =>
            {
                Ok(())
            }
            Fact::Input(input) => self.lower_input(seq, input),
            Fact::Marker(Marker::Status { turn, status }) => {
                if self.turn(turn).is_none()
                    && (self.retired.contains_key(&tag(turn))
                        || self.retired_runs.runs.iter().any(|run| {
                            self.run_lookup(*run, tag(turn))
                                .map_or(true, |found| found.is_some())
                        }))
                {
                    return Ok(());
                }
                self.status(turn, &lowered(status))
            }
            Fact::Marker(Marker::Recovery { turn, attempt, at }) => self.fold_in(
                &Record::Recovery {
                    at: *at,
                    attempt: *attempt,
                    turn: turn.clone(),
                    unknown: Vec::new(),
                },
                None,
            ),
            Fact::Intent(intent) => {
                let input = serde_json::value::to_raw_value(&intent.target).map_err(invalid)?;
                self.derived_calls.insert(intent.call_id.clone(), state);
                self.calls.insert(
                    intent.call_id.clone(),
                    OpenCall {
                        effect: EffectClass::External,
                        input,
                        tool: intent.tool.clone(),
                        turn: intent.turn.clone(),
                    },
                );
                Ok(())
            }
            Fact::EffectResult(result) => {
                self.derived_calls.remove(&result.call_id);
                self.calls.remove(&result.call_id);
                Ok(())
            }
            Fact::Decision(Decision::Host { key, value }) => {
                if internal_host(key) {
                    return Err(invalid(format!("host field {key} names a turn log key")));
                }
                self.hosts.insert(key.clone(), value.clone());
                Ok(())
            }
            Fact::ModelOut(_) if !crate::sim::mutated(crate::sim::Mutation::ModelOutUncounted) => {
                for turn in &mut self.turns {
                    if matches!(turn.phase, Phase::Running { .. })
                        && turn.recovered.is_some_and(Recovered::unpinned)
                    {
                        turn.recovered = None;
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn admit(&mut self, admitted: Turn) -> Result<(), StoreError> {
        let turn = admitted.id.clone();
        if let Some(existing) = self.turn(&turn) {
            if !matches!(existing.phase, Phase::Finished { .. }) {
                return Err(invalid(format!("turn {turn} was admitted twice")));
            }
            self.drop_turns(|old| old.id == turn);
        }
        assert!(
            !self.prompted.contains_key(&turn),
            "a turn admitted afresh points at no prompt body yet"
        );
        self.retired.remove(&tag(&turn));
        self.index.insert(turn, self.turns.len());
        self.turns.push(admitted);
        Ok(())
    }

    fn held_prompt(&self, blob: Digest, body: Body) -> Result<Option<Box<RawValue>>, StoreError> {
        let held = self
            .on_hand
            .range(body.range())
            .map(|(seq, row)| (*seq, row.clone()))
            .collect::<Vec<_>>();
        if held.len() as u64 != body.rows {
            return Ok(None);
        }
        body_value(&blob, body, held).map(Some)
    }

    pub(crate) fn unresolved_prompts(&self) -> BTreeMap<Digest, Body> {
        self.unresolved
            .iter()
            .filter_map(|(turn, blob)| {
                let body = self.prompted.get(turn).and_then(|prompted| prompted.body)?;
                Some((*blob, body))
            })
            .collect()
    }

    pub(crate) fn resolve_prompts(
        &mut self,
        found: &BTreeMap<Digest, Box<RawValue>>,
    ) -> Result<(), StoreError> {
        for (turn, blob) in std::mem::take(&mut self.unresolved) {
            let prompt = found
                .get(&blob)
                .ok_or(FoldError::MissingBlob { digest: blob })?;
            let lowered = self.lowered.remove(&turn);
            let Some(held) = self.turn_mut(&turn) else {
                continue;
            };
            let digest = input_digest(prompt, held.hand.as_deref());
            if lowered {
                held.digest = digest;
            } else if digest != held.digest {
                return Err(FoldError::CorruptBlob { digest: blob }.into());
            }
            held.prompt.clone_from(prompt);
        }
        assert!(self.unresolved.is_empty(), "every prompt body resolves");
        self.lowered.clear();
        Ok(())
    }

    fn prompt_body(&self, turn: &str) -> Option<(Digest, Body)> {
        if crate::sim::mutated(crate::sim::Mutation::AheadAdmitted) {
            return None;
        }
        let prompted = self.prompted.get(turn)?;
        let key = prompted.blob.key();
        let body = prompted
            .body
            .or_else(|| self.ahead.get(key.as_str()).copied())?;
        Some((prompted.blob, body))
    }

    fn deferred_prompt(&self, input: &Input<Value>) -> Option<Digest> {
        let (InputKind::Prompt | InputKind::Edit { .. }, Value::Blob(blob)) =
            (&input.kind, &input.value)
        else {
            return None;
        };
        let digest = *self.values.digest(*blob)?;
        let body = self.blob_body(&digest)?;
        let held = self.blob_resident(&digest)
            || self.lent.contains_key(&digest)
            || self.on_hand.range(body.range()).count() as u64 == body.rows;
        (!held).then_some(digest)
    }

    fn lower_input(&mut self, seq: u64, input: &Input<Value>) -> Result<(), StoreError> {
        let deferred = self.deferred_prompt(input);
        let prompt = match deferred {
            Some(_) => RawValue::from_string(UNRESOLVED_PROMPT.to_owned()).map_err(|error| {
                invalid(format!("an unresolved prompt does not encode: {error}"))
            })?,
            None => self.value(&input.value)?.into_owned(),
        };
        let metadata = self.value(&input.metadata)?.into_owned();
        let record = match &input.kind {
            InputKind::Prompt => Record::Admitted {
                digest: input_digest(&prompt, input.hand.as_deref()),
                first: input.first.unwrap_or(seq),
                hand: input.hand.clone(),
                metadata,
                prompt,
                turn: input.turn.clone(),
            },
            InputKind::Edit { edit_id } => {
                let hand = self.turn(&input.turn).and_then(|turn| turn.hand.as_deref());
                Record::Status {
                    status: Status::Replaced {
                        digest: input_digest(&prompt, hand),
                        edit: input_digest(&metadata, None),
                        edit_id: edit_id.clone(),
                        prompt,
                    },
                    turn: input.turn.clone(),
                }
            }
            InputKind::Steer { .. } | InputKind::Harness | InputKind::AgentMessage(_) => {
                return Ok(());
            }
        };
        self.fold_in(&record, None)?;
        self.prompted_by(input, deferred);
        Ok(())
    }

    fn prompted_by(&mut self, input: &Input<Value>, deferred: Option<Digest>) {
        let edit = matches!(input.kind, InputKind::Edit { .. });
        if let Some(blob) = deferred {
            self.unresolved.insert(input.turn.clone(), blob);
            self.lowered.insert(input.turn.clone());
        } else if edit {
            self.unresolved.remove(&input.turn);
            self.lowered.remove(&input.turn);
        }
        let blob = match &input.value {
            Value::Blob(blob) => self.values.digest(*blob).copied(),
            Value::Inline(_) => None,
        };
        match blob {
            Some(blob) => {
                let body = self.blob_body(&blob);
                self.prompted
                    .insert(input.turn.clone(), Prompted { blob, body });
            }
            None if edit => {
                self.prompted.remove(&input.turn);
            }
            None => {}
        }
        assert!(
            deferred.is_none() || self.prompted.contains_key(&input.turn),
            "a deferred prompt names the blob it waits on"
        );
        assert!(
            !edit || blob.is_some() == self.prompted.contains_key(&input.turn),
            "an edited turn points at its new prompt's blob or at none"
        );
    }

    #[must_use]
    pub fn knows_state(&self, state: &str) -> bool {
        self.checkpoints.contains_key(state)
            || self.owners.contains_key(state)
            || self.state_index.contains_key(state)
    }

    #[must_use]
    pub fn logs_facts(&self, state: &str) -> bool {
        self.state_index.contains_key(state)
    }

    #[must_use]
    pub fn last_fact(&self, state: &str) -> Option<u64> {
        let id = *self.state_index.get(state)?;
        self.state_last.get(id as usize).copied()
    }

    #[must_use]
    pub fn cache_due(&self, state: &str) -> bool {
        if crate::sim::mutated(crate::sim::Mutation::CacheNeverDue) {
            return false;
        }
        let cached = self.hosts.get(&cache_key(state)).map_or(0, |value| {
            cached_at(value).map_or(value.get().len() as u64, |at| at.bytes)
        });
        let ratio = crate::SNAPSHOT_RATIO as u64;
        self.uncached
            .get(state)
            .is_some_and(|bytes| *bytes > ratio * cached)
    }

    pub(crate) fn replayed_uncached(&mut self, state: &str, bytes: u64) {
        let counted = self.uncached.entry(state.to_owned()).or_default();
        let before = *counted;
        *counted = before.max(bytes);
        assert!(
            *counted >= before,
            "a replay never lowers the bytes a state holds past its cached fold"
        );
        assert!(
            *counted >= bytes,
            "a replay counts every byte it read past the cached fold"
        );
    }

    pub fn cached_state(&self, state: &str) -> Result<Option<CachedFold>, StoreError> {
        let Some(value) = self.hosts.get(&cache_key(state)) else {
            return Ok(None);
        };
        if let Some(at) = cached_at(value) {
            return Ok(Some(CachedFold::At(at)));
        }
        serde_json::from_str(value.get())
            .map(|snapshot| Some(CachedFold::Inline(snapshot)))
            .map_err(|error| invalid(format!("cached fold of {state} does not decode: {error}")))
    }

    fn fact_bytes(&self, fact: &StoredFact) -> u64 {
        let bytes = std::cell::Cell::new(0);
        let measured: Result<_, std::convert::Infallible> = fact.try_map(
            |value| {
                bytes.set(
                    bytes.get()
                        + match value {
                            Value::Inline(json) => json.get().len() as u64,
                            Value::Blob(blob) => self.values.digest(*blob).map_or(0, |digest| {
                                let key = digest.key();
                                self.stored.get(key.as_str()).map_or_else(
                                    || {
                                        self.released.get(key.as_str()).copied().unwrap_or_else(
                                            || {
                                                self.bodies
                                                    .get(key.as_str())
                                                    .map_or(0, |body| body.bytes)
                                            },
                                        )
                                    },
                                    |json| json.len() as u64,
                                )
                            }),
                        },
                );
                Ok(())
            },
            |decision| {
                bytes.set(bytes.get() + decision.get().len() as u64);
                Ok(())
            },
        );
        let Ok(_) = measured;
        bytes.get()
    }

    pub fn cached(&self) -> Result<Option<Snapshot>, StoreError> {
        self.hosts
            .get(FOLD_SNAPSHOT_KEY)
            .map(|value| {
                serde_json::from_str(value.get())
                    .map_err(|error| invalid(format!("cached fold does not decode: {error}")))
            })
            .transpose()
    }

    pub fn blob(&self, digest: &Digest) -> Result<&RawValue, FoldError> {
        let value = self
            .stored
            .get(digest.key().as_str())
            .ok_or(FoldError::MissingBlob { digest: *digest })?;
        if Digest::of(value.as_bytes()) != *digest {
            return Err(FoldError::CorruptBlob { digest: *digest });
        }
        serde_json::from_str(value).map_err(|_| FoldError::CorruptBlob { digest: *digest })
    }

    pub fn apply(&mut self, record: &Record, row: Option<u64>) -> Result<(), StoreError> {
        if let Record::Stored { key, value } = record {
            self.page_segments(key, value)?;
            self.page_blobs(key, value)?;
        }
        if let Some(pending) = self.defer(record) {
            return wait(pending, record.clone());
        }
        self.fold_in(record, row)
    }

    fn fold_in(&mut self, record: &Record, row: Option<u64>) -> Result<(), StoreError> {
        match record {
            Record::Admitted {
                digest,
                first,
                hand,
                metadata,
                prompt,
                turn,
            } => self.admit(Turn {
                digest: digest.clone(),
                edits: BTreeMap::new(),
                first: *first,
                hand: hand.clone(),
                id: turn.clone(),
                metadata: metadata.clone(),
                phase: Phase::Queued { retry: None },
                prompt: prompt.clone(),
                recovered: None,
            })?,
            Record::AdmittedBody {
                blob,
                bytes,
                digest,
                first,
                hand,
                metadata,
                row,
                rows,
                turn,
            } => {
                if *rows == 0 {
                    return Err(invalid(format!(
                        "the prompt of turn {turn} points at no rows"
                    )));
                }
                let body = Body {
                    bytes: *bytes,
                    row: *row,
                    rows: *rows,
                };
                let held = self.held_prompt(*blob, body)?;
                let unresolved = held.is_none();
                let prompt = match held {
                    Some(prompt) => prompt,
                    None => {
                        RawValue::from_string(UNRESOLVED_PROMPT.to_owned()).map_err(|error| {
                            invalid(format!("an unresolved prompt does not encode: {error}"))
                        })?
                    }
                };
                self.admit(Turn {
                    digest: digest.clone(),
                    edits: BTreeMap::new(),
                    first: *first,
                    hand: hand.clone(),
                    id: turn.clone(),
                    metadata: metadata.clone(),
                    phase: Phase::Queued { retry: None },
                    prompt,
                    recovered: None,
                })?;
                if unresolved {
                    self.unresolved.insert(turn.clone(), *blob);
                }
                self.prompted.insert(
                    turn.clone(),
                    Prompted {
                        blob: *blob,
                        body: Some(body),
                    },
                );
            }
            Record::Fact { fact, seq, state } => {
                let next = self.next_fact();
                if *seq != next {
                    return Err(invalid(format!(
                        "fact {seq} does not follow fact {}",
                        next - 1
                    )));
                }
                if let Some(state) = state.as_deref() {
                    let bytes = self.fact_bytes(fact);
                    *self.uncached.entry(state.to_owned()).or_default() += bytes;
                }
                let state = state.as_deref().map(|state| self.state_id(state));
                if let Some(id) = state {
                    self.state_last[id as usize] = *seq;
                }
                if *seq > self.folded_through
                    || crate::sim::mutated(crate::sim::Mutation::SealedRelowered)
                {
                    if let Some(cold) = &mut self.blob_cold {
                        if matches!(fact, Fact::Marker(Marker::Blob { .. })) {
                            cold.pending.push((*seq, fact.clone()));
                        }
                    } else {
                        self.values
                            .observe(*seq, fact)
                            .map_err(|error| invalid(error.to_string()))?;
                        if matches!(fact, Fact::Marker(Marker::Blob { .. })) {
                            self.blob_seqs.push(*seq);
                        }
                    }
                    self.lower(*seq, state, fact)?;
                }
                self.facts.push(fact.clone());
                self.fact_states.push(state);
            }
            Record::Facts { first, last, row } => {
                if !self.facts.is_empty() || *first != self.fact_base + 1 || last < first {
                    return Err(invalid(format!(
                        "sealed facts {first}..={last} do not follow fact {}",
                        self.next_fact() - 1
                    )));
                }
                self.fact_base = *last;
                self.fact_segments.push(Segment {
                    first: *first,
                    last: *last,
                    row: *row,
                });
            }
            Record::Folded {
                through,
                values,
                states,
                blob_seqs,
                pages,
            } => {
                if *pages > 0 && values.len() != blob_seqs.len() {
                    return Err(invalid(format!(
                        "a fold over {pages} blob pages places {} blob facts but holds {} blobs",
                        blob_seqs.len(),
                        values.len()
                    )));
                }
                self.blob_pages = *pages;
                self.blob_cold = (*pages > 0).then(|| ColdBlobs {
                    tail: values.digests().to_vec(),
                    seqs: blob_seqs.clone(),
                    pending: Vec::new(),
                });
                let unsequenced = values.len().checked_sub(blob_seqs.len()).ok_or_else(|| {
                    invalid(format!(
                        "a fold places {} blob facts but holds {} blobs",
                        blob_seqs.len(),
                        values.len()
                    ))
                })?;
                self.unsequenced_blobs = u32::try_from(unsequenced).map_err(|_| {
                    invalid(format!(
                        "a fold holds {unsequenced} blobs placed by no fact"
                    ))
                })?;
                self.blob_seqs.clone_from(blob_seqs);
                for state in states {
                    let id = self.state_id(state) as usize;
                    self.state_last[id] = self.state_last[id].max(*through);
                }
                if *through < self.fact_base {
                    return Err(invalid(format!(
                        "a fold through fact {through} precedes sealed fact {}",
                        self.fact_base
                    )));
                }
                self.folded_through = *through;
                self.values = values.clone();
                self.values.reindex();
                if self.blob_cold.is_some() {
                    self.values = Values::default();
                    self.blob_seqs.clear();
                }
            }
            Record::Intended {
                call_id,
                input,
                state,
                tool,
                turn,
            } => {
                let state = state.as_deref().map(|state| self.state_id(state));
                self.derived_calls.insert(call_id.clone(), state);
                self.calls.insert(
                    call_id.clone(),
                    OpenCall {
                        effect: EffectClass::External,
                        input: input.clone(),
                        tool: tool.clone(),
                        turn: turn.clone(),
                    },
                );
            }
            Record::Call {
                call_id,
                effect,
                input,
                tool,
                turn,
            } => {
                self.calls.insert(
                    call_id.clone(),
                    OpenCall {
                        effect: *effect,
                        input: input.clone(),
                        tool: tool.clone(),
                        turn: turn.clone(),
                    },
                );
            }
            Record::Cell {
                cell,
                fresh,
                session,
                update,
            } => {
                let updates = self.cells.entry((session.clone(), *cell)).or_default();
                if *fresh {
                    updates.clear();
                }
                updates.push(update.clone());
            }
            Record::Patched {
                base,
                edits,
                revision,
                state,
            } => {
                let payload = self
                    .checkpoints
                    .get(state)
                    .filter(|held| held.revision == *base)
                    .map(|held| crate::patch::apply(&held.payload, edits))
                    .ok_or_else(|| unheld(state, *base))??;
                return self.fold_in(
                    &Record::Checkpoint {
                        payload,
                        revision: *revision,
                        state: state.clone(),
                    },
                    row,
                );
            }
            Record::Checkpoint {
                payload,
                revision,
                state,
            } => {
                self.marks.remove(state);
                self.checkpoints.insert(
                    state.clone(),
                    Checkpoint {
                        payload: payload.clone(),
                        revision: *revision,
                    },
                );
            }
            Record::Event {
                at,
                event,
                seq,
                turn,
            } => {
                if let Some(last) = self
                    .events
                    .last()
                    .map(|event| event.seq)
                    .or_else(|| self.kept.map(|(_, last)| last))
                    && *seq <= last
                {
                    return Err(invalid(format!("event {seq} does not follow event {last}")));
                }
                self.last_event = self.last_event.max(*seq);
                self.ends = self.ends.max(*seq);
                self.hot_bytes += event.get().len();
                self.events.push(Event {
                    at: *at,
                    event: event.clone(),
                    seq: *seq,
                    turn: turn.clone(),
                });
            }
            Record::Floor { seq } => {
                self.last_event = self.last_event.max(*seq);
            }
            Record::Forget { cell, session } => {
                let origin = self
                    .cells
                    .remove(&(session.clone(), *cell))
                    .and_then(|updates| updates.into_iter().next())
                    .and_then(|first| {
                        serde_json::from_str::<CellOrigin>(first.get())
                            .ok()
                            .and_then(|update| update.header)
                            .map(|header| format!("{}/", header.origin_call_id))
                    });
                if let Some(origin) = origin {
                    let forgotten = self
                        .calls
                        .range(origin.clone()..)
                        .map(|(id, _)| id)
                        .take_while(|id| id.starts_with(&origin))
                        .cloned()
                        .collect::<Vec<_>>();
                    for id in forgotten {
                        self.calls.remove(&id);
                    }
                }
            }
            Record::Hold { hold, key } => {
                let previous = self.holds.get(key);
                if !hold.follows(previous) {
                    return Err(invalid(format!(
                        "hold {key} moves from {} to {}",
                        previous.map_or("nothing", Hold::phase),
                        hold.phase()
                    )));
                }
                let forgets = crate::sim::mutated(crate::sim::Mutation::HoldForgetsAnswer)
                    && matches!(hold, Hold::Running { .. });
                if !forgets {
                    self.holds.insert(key.clone(), hold.clone());
                }
            }
            Record::Host { key, value } if key == FLOOR_KEY => {
                let floor: Floor = serde_json::from_str(value.get())
                    .map_err(|error| invalid(format!("turn log floor does not decode: {error}")))?;
                if !self.facts.is_empty()
                    || !self.fact_segments.is_empty()
                    || !self.segments.is_empty()
                    || floor.facts < self.fact_base
                {
                    return Err(invalid(format!(
                        "turn log floor at fact {} follows sealed fact {}",
                        floor.facts, self.fact_base
                    )));
                }
                self.fact_base = floor.facts;
                self.folded_through = self.folded_through.max(floor.facts);
                self.floor = floor;
            }
            Record::Host { key, value } if key == RETIRED_PAGES_KEY => {
                if self.retired_runs != RetiredRuns::default() {
                    return Err(invalid("turn log retired runs are listed twice"));
                }
                self.retired_runs = serde_json::from_str(value.get()).map_err(|error| {
                    invalid(format!("turn log retired runs do not decode: {error}"))
                })?;
                self.retired_prints = self
                    .retired_runs
                    .runs
                    .iter()
                    .map(|_| RunPrints::default())
                    .collect();
            }
            Record::Host { key, value } if key == RETIRED_RUN_KEY => self.change_runs(value)?,
            Record::Host { key, value } if key == SEGMENT_PAGES_KEY => {
                if !self.segment_pages.is_empty() {
                    return Err(invalid("turn log segment pages are listed twice"));
                }
                let pages: SegmentPages = serde_json::from_str(value.get()).map_err(|error| {
                    invalid(format!("turn log segment pages do not decode: {error}"))
                })?;
                if let Some(last) = pages.last(Run::Events) {
                    self.ends = self.ends.max(last);
                }
                if let Some(last) = pages.last(Run::Facts) {
                    self.fact_base = self.fact_base.max(last);
                    self.folded_through = self.folded_through.max(last);
                }
                self.segment_pages = pages;
            }
            Record::Host { key, value } if key == FACT_ROWS_KEY => {
                let listed: Vec<(u64, Vec<FactRow>)> =
                    serde_json::from_str(value.get()).map_err(|error| {
                        invalid(format!("turn log fact rows do not decode: {error}"))
                    })?;
                for (row, rows) in listed {
                    if rows.is_empty() || self.fact_rows.insert(row, rows).is_some() {
                        return Err(invalid(format!(
                            "turn log fact rows of the segment at row {row} are listed twice or empty"
                        )));
                    }
                }
            }
            Record::Host { key, value } if key == SEGMENT_ENDS_KEY => {
                let ends: Vec<(u64, u64)> = serde_json::from_str(value.get()).map_err(|error| {
                    invalid(format!("turn log segment ends do not decode: {error}"))
                })?;
                for (row, end) in ends {
                    if end <= row || self.segment_ends.insert(row, end).is_some() {
                        return Err(invalid(format!(
                            "turn log segment at row {row} ends at row {end}"
                        )));
                    }
                }
            }
            Record::Host { key, value } if key == RETIRED_KEY => {
                self.retired_from(value)?;
                let gone: BTreeSet<String> = self
                    .turns
                    .iter()
                    .filter(|turn| self.retired.contains_key(&tag(&turn.id)))
                    .map(|turn| turn.id.clone())
                    .collect();
                self.drop_turns(|turn| gone.contains(&turn.id));
            }
            Record::Host { key, value } => {
                if let Some(state) = cached_state_of(key) {
                    self.uncached.remove(state);
                }
                self.hosts.insert(key.clone(), value.clone());
            }
            Record::Model { response, turn } => {
                self.models
                    .entry(turn.clone())
                    .or_default()
                    .push(response.clone());
            }
            Record::Part {
                attempt,
                block,
                kind,
                seq,
                text,
                turn,
            } => self.part(&PartRef {
                attempt,
                block: *block,
                kind: *kind,
                seq: *seq,
                bytes: text.len() as u64,
                turn,
            })?,
            Record::Responded {
                attempt,
                blocks,
                first,
                last,
                turn,
            } => self.responded(
                turn,
                Response {
                    attempt: attempt.clone(),
                    blocks: blocks.clone(),
                    first: *first,
                    last: *last,
                },
            )?,
            Record::Recovery {
                at,
                attempt,
                turn,
                unknown,
            } => {
                for call_id in unknown {
                    self.calls.remove(call_id);
                }
                let Some(found) = self.turn_mut(turn) else {
                    return Err(invalid(format!("recovery of unknown turn {turn}")));
                };
                found.recovered = Some(Recovered {
                    at: at.or(row),
                    attempt: *attempt,
                });
            }
            Record::Result { call_id, .. } => {
                self.calls.remove(call_id);
            }
            Record::Groups { groups, chains } => {
                self.groups = groups
                    .iter()
                    .map(|&(row, rows, count)| (row, (rows, count)))
                    .collect();
                self.chains.extend(chains.iter().copied());
            }
            Record::Leaf { first, row, rows } => {
                self.leaves.insert(
                    *first,
                    Page::Cold(Section {
                        row: *row,
                        rows: *rows,
                    }),
                );
            }
            Record::Interior { first, row, rows } => {
                self.interiors.insert(
                    first.clone(),
                    Page::Cold(Section {
                        row: *row,
                        rows: *rows,
                    }),
                );
            }
            Record::Index {
                first, row, rows, ..
            } => {
                self.pages.insert(
                    first.clone(),
                    Page::Cold(Section {
                        row: *row,
                        rows: *rows,
                    }),
                );
            }
            Record::Root { row, rows } => {
                self.root = Some(Page::Cold(Section {
                    row: *row,
                    rows: *rows,
                }));
            }
            Record::Owner { owner, .. } | Record::Gone { owner, .. } => {
                return Err(invalid(format!(
                    "owner {owner} is listed outside an index page"
                )));
            }
            Record::Run { slot, .. } => {
                return Err(invalid(format!(
                    "run {slot} is listed outside an index root"
                )));
            }
            Record::RunChunk { first, .. } | Record::RunPage { first, .. } => {
                return Err(invalid(format!(
                    "run chunk {first} is listed outside an index root"
                )));
            }
            Record::Placed {
                chain,
                owners,
                row,
                rows,
            } => self.placed_in_tail(
                owners,
                Section {
                    row: *row,
                    rows: *rows,
                },
                *chain,
            )?,
            Record::Section { owners, row, rows } => {
                let section = Section {
                    row: *row,
                    rows: *rows,
                };
                self.groups.entry(*row).or_insert((*rows, 0)).1 += owners.len() as u64;
                for (owner, checkpoint) in owners {
                    if let Owner::Cold { entry, .. } = self
                        .owners
                        .entry(owner.clone())
                        .or_insert_with(|| Owner::Cold {
                            entry: Entry {
                                legacy: true,
                                ..Entry::default()
                            },
                            pending: Vec::new(),
                        })
                    {
                        entry.checkpoint |= *checkpoint;
                        entry.sections.push(section);
                    }
                }
            }
            Record::Standalone {} => self.alone = row,
            Record::Segment { first, last, row } => {
                self.ends = self.ends.max(*last);
                self.segments.push(Segment {
                    first: *first,
                    last: *last,
                    row: *row,
                });
            }
            Record::Status { status, turn } => self.status(turn, status)?,
            Record::Fired { key, turn, .. } => {
                if self.turn(turn).is_none() {
                    return Err(invalid(format!(
                        "wake {key} fired turn {turn}, which the log did not admit"
                    )));
                }
                self.wakes.apply(record).map_err(invalid)?;
            }
            Record::Armed { .. }
            | Record::Disarmed { .. }
            | Record::Heard { .. }
            | Record::Woken { .. } => self.wakes.apply(record).map_err(invalid)?,
            Record::Stored { key, value } => {
                self.dead.remove(key);
                self.stored.insert(key.clone(), value.clone());
            }
            Record::Body {
                bytes,
                key,
                row,
                rows,
            } => {
                if *rows == 0 {
                    return Err(invalid(format!("blob {key} points at no rows")));
                }
                self.stored.remove(key);
                self.bodies.insert(
                    key.clone(),
                    Body {
                        bytes: *bytes,
                        row: *row,
                        rows: *rows,
                    },
                );
            }
        }
        Ok(())
    }

    fn status(&mut self, id: &str, status: &Status) -> Result<(), StoreError> {
        let Some(turn) = self.turn_mut(id) else {
            return Err(invalid(format!("status of unknown turn {id}")));
        };
        if let Phase::Finished { .. } = turn.phase {
            return Err(invalid(format!("status of finished turn {id}")));
        }
        match status {
            Status::Cancelling => {
                if let Phase::Running { cancelling, .. } = &mut turn.phase {
                    *cancelling = true;
                }
            }
            Status::Finished {
                last,
                outcome,
                result,
            } => {
                turn.phase = Phase::Finished {
                    last: *last,
                    outcome: *outcome,
                    result: result.clone(),
                };
                if !crate::sim::mutated(crate::sim::Mutation::FinishedKeepsPrompt) {
                    turn.prompt = RawValue::NULL.to_owned();
                }
                self.calls
                    .retain(|_, call| call.turn.as_deref() != Some(id));
                self.streaming.retain(|_, open| open.turn != id);
            }
            Status::Interrupted { note: text } => {
                if let Phase::Running { note, .. } = &mut turn.phase {
                    *note = Some(text.clone());
                }
            }
            Status::Replaced {
                digest,
                edit,
                edit_id,
                prompt,
            } => {
                turn.digest.clone_from(digest);
                turn.prompt = prompt.clone();
                turn.edits.insert(edit_id.clone(), edit.clone());
            }
            Status::Edited { edit, edit_id } => {
                turn.edits.insert(edit_id.clone(), edit.clone());
            }
            Status::Retrying {
                attempts,
                error,
                kind,
                retry_at,
            } => {
                let next = Some(Retry {
                    attempts: *attempts,
                    error: error.clone(),
                    kind: kind.clone(),
                    retry_at: *retry_at,
                });
                match &mut turn.phase {
                    Phase::Queued { retry } | Phase::Running { retry, .. } => *retry = next,
                    Phase::Finished { .. } => {}
                }
            }
            Status::Running => {
                turn.phase = Phase::Running {
                    cancelling: false,
                    note: None,
                    retry: None,
                };
            }
        }
        Ok(())
    }

    pub fn snapshot(&self, keep: u64) -> Result<String, StoreError> {
        let mut body = String::new();
        self.snapshot_records(keep, self.fact_base + 1, |record| {
            if !body.is_empty() {
                body.push('\n');
            }
            body.push_str(&crate::encode(std::slice::from_ref(&record))?);
            Ok(())
        })?;
        Ok(body)
    }

    pub(crate) fn snapshot_records(
        &self,
        keep: u64,
        keep_fact: u64,
        take: impl FnMut(Record) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        self.records(keep, keep_fact, true, take)
    }

    pub(crate) fn head_records(
        &self,
        keep: u64,
        keep_fact: u64,
        index: Option<Section>,
        mut take: impl FnMut(Record) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if let Some(section) = index {
            take(Record::Root {
                row: section.row,
                rows: section.rows,
            })?;
        }
        self.records(keep, keep_fact, false, take)
    }

    fn records(
        &self,
        keep: u64,
        keep_fact: u64,
        owned: bool,
        mut take: impl FnMut(Record) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if self.floor != Floor::default() {
            take(Record::Host {
                key: FLOOR_KEY.to_owned(),
                value: serde_json::value::to_raw_value(&self.floor)
                    .map_err(|error| invalid(format!("turn log floor does not encode: {error}")))?,
            })?;
        }
        if !self.segment_pages.is_empty() {
            take(Record::Host {
                key: SEGMENT_PAGES_KEY.to_owned(),
                value: serde_json::value::to_raw_value(&self.segment_pages).map_err(|error| {
                    invalid(format!("turn log segment pages do not encode: {error}"))
                })?,
            })?;
        }
        for segment in self.segments.iter().copied().chain(self.sealed(keep)) {
            take(Record::Segment {
                first: segment.first,
                last: segment.last,
                row: segment.row,
            })?;
        }
        let cut = self.fact_cut(keep_fact);
        let resident_blobs = self
            .blob_keys(|seq| seq >= cut)
            .into_iter()
            .collect::<BTreeSet<_>>();
        let sealed_blobs = if crate::sim::mutated(crate::sim::Mutation::BlobsResident) {
            BTreeSet::new()
        } else {
            self.blob_keys(|seq| seq < cut)
                .into_iter()
                .collect::<BTreeSet<_>>()
        };
        for (key, value) in &self.stored {
            if (!owned && key.contains('\n'))
                || resident_blobs.contains(key)
                || sealed_blobs.contains(key)
            {
                continue;
            }
            take(Record::Stored {
                key: key.clone(),
                value: value.clone(),
            })?;
        }
        for segment in self
            .fact_segments
            .iter()
            .copied()
            .chain(self.sealed_fact_segment(keep_fact))
        {
            take(Record::Facts {
                first: segment.first,
                last: segment.last,
                row: segment.row,
            })?;
        }
        if crate::Formats::writes(crate::Layout::FactRows) {
            let rows = self
                .fact_rows
                .range(self.first_fact_row()..)
                .map(|(row, rows)| (*row, rows.as_slice()))
                .chain(self.pending_fact_rows(keep_fact))
                .collect::<Vec<_>>();
            if !rows.is_empty() {
                take(Record::Host {
                    key: FACT_ROWS_KEY.to_owned(),
                    value: serde_json::value::to_raw_value(&rows).map_err(|error| {
                        invalid(format!("turn log fact rows do not encode: {error}"))
                    })?,
                })?;
            }
        }
        let ends = self.recorded_ends();
        if !ends.is_empty() {
            take(Record::Host {
                key: SEGMENT_ENDS_KEY.to_owned(),
                value: serde_json::value::to_raw_value(&ends).map_err(|error| {
                    invalid(format!("turn log segment ends do not encode: {error}"))
                })?,
            })?;
        }
        assert!(
            self.blob_cold.is_none(),
            "a head is written from a fold whose blob pages are loaded"
        );
        let paged = crate::Formats::writes(crate::Layout::PagedBlobs)
            && self.blob_pages > 0
            && self.unsequenced_blobs == 0;
        let first = if paged {
            self.blob_pages as usize * BLOB_PAGE_ROWS
        } else {
            0
        };
        take(Record::Folded {
            through: self.next_fact() - 1,
            values: if paged {
                Values::of(self.values.digests()[first..].to_vec())
            } else {
                self.values.clone()
            },
            states: self.state_names.clone(),
            blob_seqs: self.blob_seqs[first..].to_vec(),
            pages: if paged { self.blob_pages } else { 0 },
        })?;
        for (state, checkpoint) in self.checkpoints.iter().filter(|_| owned) {
            take(Record::Checkpoint {
                payload: checkpoint.payload.clone(),
                revision: checkpoint.revision,
                state: state.clone(),
            })?;
        }
        if self.retired_runs != RetiredRuns::default() {
            take(Record::Host {
                key: RETIRED_PAGES_KEY.to_owned(),
                value: serde_json::value::to_raw_value(&self.retired_runs).map_err(|error| {
                    invalid(format!("turn log retired runs do not encode: {error}"))
                })?,
            })?;
        }
        if !self.retired.is_empty() {
            take(Record::Host {
                key: RETIRED_KEY.to_owned(),
                value: self.retired_value()?,
            })?;
        }
        for turn in &self.turns {
            let pointed = self.prompt_body(&turn.id);
            take(match pointed {
                Some((blob, body)) => Record::AdmittedBody {
                    blob,
                    bytes: body.bytes,
                    digest: turn.digest.clone(),
                    first: turn.first,
                    hand: turn.hand.clone(),
                    metadata: turn.metadata.clone(),
                    row: body.row,
                    rows: body.rows,
                    turn: turn.id.clone(),
                },
                None => Record::Admitted {
                    digest: turn.digest.clone(),
                    first: turn.first,
                    hand: turn.hand.clone(),
                    metadata: turn.metadata.clone(),
                    prompt: turn.prompt.clone(),
                    turn: turn.id.clone(),
                },
            })?;
            let status = |status| Record::Status {
                status,
                turn: turn.id.clone(),
            };
            let inline =
                pointed.is_none() || crate::sim::mutated(crate::sim::Mutation::AheadEdited);
            for (edit_id, edit) in &turn.edits {
                take(status(if inline {
                    Status::Replaced {
                        digest: turn.digest.clone(),
                        edit: edit.clone(),
                        edit_id: edit_id.clone(),
                        prompt: turn.prompt.clone(),
                    }
                } else {
                    Status::Edited {
                        edit: edit.clone(),
                        edit_id: edit_id.clone(),
                    }
                }))?;
            }
            match &turn.phase {
                Phase::Queued { retry } => {
                    if let Some(retry) = retry {
                        take(status(retrying(retry)))?;
                    }
                }
                Phase::Running {
                    cancelling,
                    note,
                    retry,
                } => {
                    take(status(Status::Running))?;
                    if *cancelling {
                        take(status(Status::Cancelling))?;
                    }
                    if let Some(note) = note {
                        take(status(Status::Interrupted { note: note.clone() }))?;
                    }
                    if let Some(retry) = retry {
                        take(status(retrying(retry)))?;
                    }
                }
                Phase::Finished {
                    last,
                    outcome,
                    result,
                } => take(status(Status::Finished {
                    last: *last,
                    outcome: *outcome,
                    result: result.clone(),
                }))?,
            }
            if let Some(recovered) = turn.recovered {
                let at = match recovered.at {
                    None if !crate::sim::mutated(crate::sim::Mutation::SnapshotResetsRecovery) => {
                        Some(UNPINNED_RECOVERY_ROW)
                    }
                    at => at,
                };
                take(Record::Recovery {
                    at,
                    attempt: recovered.attempt,
                    turn: turn.id.clone(),
                    unknown: Vec::new(),
                })?;
            }
            for response in self.models(&turn.id) {
                take(Record::Model {
                    response: response.clone(),
                    turn: turn.id.clone(),
                })?;
            }
            if crate::sim::mutated(crate::sim::Mutation::RespondedUnsnapshotted) {
                continue;
            }
            for response in self.responses(&turn.id) {
                take(Record::Responded {
                    attempt: response.attempt.clone(),
                    blocks: response.blocks.clone(),
                    first: response.first,
                    last: response.last,
                    turn: turn.id.clone(),
                })?;
            }
        }
        for (call_id, call) in &self.calls {
            if let Some(state) = self.derived_calls.get(call_id) {
                take(Record::Intended {
                    call_id: call_id.clone(),
                    input: call.input.clone(),
                    state: state.map(|state| self.state_names[state as usize].clone()),
                    tool: call.tool.clone(),
                    turn: call.turn.clone(),
                })?;
                continue;
            }
            take(Record::Call {
                call_id: call_id.clone(),
                effect: call.effect,
                input: call.input.clone(),
                tool: call.tool.clone(),
                turn: call.turn.clone(),
            })?;
        }
        for (key, hold) in &self.holds {
            take(Record::Hold {
                hold: hold.clone(),
                key: key.clone(),
            })?;
        }
        for ((session, cell), updates) in self.cells.iter().filter(|_| owned) {
            for (position, update) in updates.iter().enumerate() {
                take(Record::Cell {
                    cell: *cell,
                    fresh: position == 0,
                    session: session.clone(),
                    update: update.clone(),
                })?;
            }
        }
        for (key, value) in &self.hosts {
            take(Record::Host {
                key: key.clone(),
                value: value.clone(),
            })?;
        }
        self.wakes.records(&mut take)?;
        for key in &resident_blobs {
            if let Some(body) = self.ahead.get(key).or_else(|| self.bodies.get(key)) {
                take(body.record(key))?;
            } else if let Some(value) = self.stored.get(key) {
                take(Record::Stored {
                    key: key.clone(),
                    value: value.clone(),
                })?;
            }
        }
        for ((seq, fact), state) in self.facts().zip(&self.fact_states) {
            if seq < cut {
                continue;
            }
            take(Record::Fact {
                fact: fact.clone(),
                seq,
                state: state.map(|state| self.state_names[state as usize].clone()),
            })?;
        }
        for event in self.events.iter().filter(|event| event.seq >= keep) {
            take(Record::Event {
                at: event.at,
                event: event.event.clone(),
                seq: event.seq,
                turn: event.turn.clone(),
            })?;
        }
        take(Record::Floor {
            seq: self.last_event,
        })?;
        Ok(())
    }
}

#[must_use]
pub fn internal_host(key: &str) -> bool {
    key == RETIRED_KEY
        || key == RETIRED_RUN_KEY
        || key == SEGMENT_PAGES_KEY
        || key == FLOOR_KEY
        || key == SEGMENT_ENDS_KEY
        || key == FACT_ROWS_KEY
        || key == RETIRED_PAGES_KEY
        || key == FOLD_SNAPSHOT_KEY
        || cached_state_of(key).is_some()
}

#[must_use]
pub fn cache_key(state: &str) -> String {
    format!("{FOLD_SNAPSHOT_KEY}\n{state}")
}

fn cached_state_of(key: &str) -> Option<&str> {
    key.strip_prefix(FOLD_SNAPSHOT_KEY)?.strip_prefix('\n')
}

#[must_use]
pub fn input_digest(value: &RawValue, hand: Option<&str>) -> String {
    let mut bytes = value.get().as_bytes().to_vec();
    if let Some(hand) = hand {
        bytes.push(0);
        bytes.extend_from_slice(hand.as_bytes());
    }
    Digest::of(&bytes).key().as_str().to_owned()
}

fn lowered(status: &TurnStatus) -> Status {
    match status {
        TurnStatus::Running => Status::Running,
        TurnStatus::Cancelling => Status::Cancelling,
        TurnStatus::Interrupted { note } => Status::Interrupted { note: note.clone() },
        TurnStatus::Retrying {
            attempts,
            error,
            kind,
            retry_at,
        } => Status::Retrying {
            attempts: *attempts,
            error: error.clone(),
            kind: kind.clone(),
            retry_at: *retry_at,
        },
        TurnStatus::Finished {
            last,
            outcome,
            result,
        } => Status::Finished {
            last: *last,
            outcome: match outcome {
                FactOutcome::Cancelled => Outcome::Cancelled,
                FactOutcome::Completed => Outcome::Completed,
                FactOutcome::Failed => Outcome::Failed,
            },
            result: result.clone(),
        },
    }
}

fn retrying(retry: &Retry) -> Status {
    Status::Retrying {
        attempts: retry.attempts,
        error: retry.error.clone(),
        kind: retry.kind.clone(),
        retry_at: retry.retry_at,
    }
}

#[cfg(test)]
mod stored_bytes_tests {
    use super::*;

    #[test]
    fn stored_bytes_counts_every_stored_record_once() {
        let mut fold = Fold::default();
        assert_eq!(fold.stored_bytes(), 0);
        let stored = |key: &str, value: &str| Record::Stored {
            key: key.to_owned(),
            value: value.to_owned(),
        };
        fold.apply(
            &stored(
                "state
b3:a",
                "1234",
            ),
            None,
        )
        .unwrap();
        fold.apply(
            &stored(
                "state
b3:b",
                "12",
            ),
            None,
        )
        .unwrap();
        assert_eq!(
            fold.stored_bytes(),
            2 * "state
b3:a"
                .len()
                + 6
        );
        fold.apply(
            &stored(
                "state
b3:a",
                "1",
            ),
            None,
        )
        .unwrap();
        assert_eq!(
            fold.stored_bytes(),
            2 * "state
b3:a"
                .len()
                + 3
        );
    }
}
