use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Bound,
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
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct Paged(u64, u64, u64, u64, ());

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

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Counts(Vec<(u64, u32, u32)>);

impl Counts {
    fn at(&self, row: u64) -> Result<usize, usize> {
        self.0.binary_search_by_key(&row, |(first, _, _)| *first)
    }

    fn packed(row: u64, (rows, count): (u64, u64)) -> (u64, u32, u32) {
        let narrow = |value: u64, what: &str| {
            u32::try_from(value)
                .unwrap_or_else(|_| panic!("group at row {row} holds {value} {what}, past u32"))
        };
        (row, narrow(rows, "rows"), narrow(count, "owners"))
    }

    const fn unpacked((row, rows, count): (u64, u32, u32)) -> (u64, (u64, u64)) {
        (row, (rows as u64, count as u64))
    }

    pub(crate) fn get(&self, row: &u64) -> Option<(u64, u64)> {
        self.at(*row).ok().map(|at| Self::unpacked(self.0[at]).1)
    }

    pub(crate) fn contains_key(&self, row: &u64) -> bool {
        self.at(*row).is_ok()
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn insert(&mut self, row: u64, group: (u64, u64)) {
        let packed = Self::packed(row, group);
        match self.at(row) {
            Ok(at) => self.0[at] = packed,
            Err(at) => self.0.insert(at, packed),
        }
    }

    pub(crate) fn remove(&mut self, row: &u64) {
        if let Ok(at) = self.at(*row) {
            self.0.remove(at);
        }
    }

    fn counted(&mut self, row: u64, rows: u64, owners: u64) {
        let (rows, count) = self.get(&row).unwrap_or((rows, 0));
        self.insert(row, (rows, count + owners));
    }

    pub(crate) fn range(
        &self,
        range: impl std::ops::RangeBounds<u64>,
    ) -> impl DoubleEndedIterator<Item = (u64, (u64, u64))> + '_ {
        let start = match range.start_bound() {
            Bound::Included(row) => self.0.partition_point(|(first, _, _)| first < row),
            Bound::Excluded(row) => self.0.partition_point(|(first, _, _)| first <= row),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(row) => self.0.partition_point(|(first, _, _)| first <= row),
            Bound::Excluded(row) => self.0.partition_point(|(first, _, _)| first < row),
            Bound::Unbounded => self.0.len(),
        };
        self.0[start..end.max(start)]
            .iter()
            .map(|group| Self::unpacked(*group))
    }
}

impl FromIterator<(u64, (u64, u64))> for Counts {
    fn from_iter<I: IntoIterator<Item = (u64, (u64, u64))>>(groups: I) -> Self {
        let mut packed = groups
            .into_iter()
            .map(|(row, group)| Self::packed(row, group))
            .collect::<Vec<_>>();
        packed.sort_by_key(|(row, _, _)| *row);
        packed.dedup_by(|later, earlier| {
            let same = later.0 == earlier.0;
            if same {
                *earlier = *later;
            }
            same
        });
        Self(packed)
    }
}

#[derive(Debug)]
pub(crate) struct GroupChanges(BTreeMap<u64, Option<(u64, u64)>>);

impl GroupChanges {
    pub(crate) fn within<'a>(
        &'a self,
        base: &'a Counts,
        range: impl std::ops::RangeBounds<u64> + Clone,
    ) -> impl Iterator<Item = (u64, (u64, u64))> + 'a {
        let mut base = base.range(range.clone()).peekable();
        let mut changes = self.0.range(range).peekable();
        std::iter::from_fn(move || {
            loop {
                let next = match (base.peek(), changes.peek()) {
                    (None, None) => return None,
                    (Some(_), None) => base.next().map(|(row, group)| (row, Some(group))),
                    (None, Some(_)) => changes.next().map(|(row, group)| (*row, *group)),
                    (Some((ours, _)), Some((theirs, _))) => {
                        if ours < *theirs {
                            base.next().map(|(row, group)| (row, Some(group)))
                        } else {
                            if ours == *theirs {
                                base.next();
                            }
                            changes.next().map(|(row, group)| (*row, *group))
                        }
                    }
                };
                if let Some((row, Some(group))) = next {
                    return Some((row, group));
                }
            }
        })
    }

    pub(crate) fn unchanged(&self, base: &Counts) -> bool {
        self.0.iter().all(|(row, group)| base.get(row) == *group)
    }

    fn apply(self, base: &mut Counts) {
        for (row, group) in self.0 {
            match group {
                Some(group) => {
                    base.insert(row, group);
                }
                None => {
                    base.remove(&row);
                }
            }
        }
    }
}

pub(crate) struct Plan {
    pub(crate) groups: GroupChanges,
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
pub const RETIRED_PAGES_KEY: &str = "$turnlog_retired_pages";
pub const RETIRED_PAGE_PREFIX: &str = "$turnlog_retired_page\n";
pub const RETIRED_RUN_KEY: &str = "$turnlog_retired_run";
const SEGMENT_PAGES_KEY: &str = "$turnlog_segment_pages";
const SEGMENT_PAGE_PREFIX: &str = "$turnlog_segment_page\n";
/// The entries the newest index runs keep resident across evictions (see Fold::resident_runs).
pub const RESIDENT_RUN_ENTRIES: u64 = 1024;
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
const UNPINNED_RECOVERY_ROW: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CachedAt {
    pub blob: Digest,
    pub bytes: u64,
}

pub(crate) enum CachedFold {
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
    folded_through: u64,
    uncached: BTreeMap<String, u64>,
    warmed: Vec<String>,
    sought: Vec<String>,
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
    groups: Counts,
    holds: BTreeMap<String, Hold>,
    hot_bytes: usize,
    hot_fact_bytes: usize,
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
    segment_pages: SegmentPages,
    segments: Vec<Segment>,
    shelved: BTreeMap<u64, Shelf>,
    seq: u64,
    stored: BTreeMap<String, nanocode_durability_core::Text>,
    released: BTreeMap<String, u64>,
    released_through: u64,
    released_end: u64,
    lent: BTreeMap<Digest, Box<RawValue>>,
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
const SEALED_FAN: usize = 4;
const SEALED_TIER_ENTRIES: u64 = 256;
const SOUGHT_KEPT: usize = 256;

fn sealed_tier(entries: u64) -> u32 {
    let mut tier = 0;
    let mut bound = SEALED_TIER_ENTRIES;
    while entries > bound {
        bound = bound.saturating_mul(SEALED_FAN as u64);
        tier += 1;
    }
    tier
}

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
        if sealed && !whole {
            return self.tiered_merge(fresh);
        }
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

    fn tiered_merge(&self, fresh: u64) -> Vec<u64> {
        let runs = self.runs.iter().rev().collect::<Vec<_>>();
        let mut newer = fresh;
        let mut merged = Vec::new();
        for (slot, run) in &runs {
            if crate::sim::mutated(crate::sim::Mutation::SealedTierKept)
                || sealed_tier(run.entries) > 0
            {
                break;
            }
            newer += run.entries;
            merged.push(**slot);
        }
        loop {
            let tier = sealed_tier(newer);
            let tiered = runs[merged.len()..]
                .iter()
                .take_while(|(_, run)| sealed_tier(run.entries) <= tier)
                .collect::<Vec<_>>();
            let entries = tiered.iter().map(|(_, run)| run.entries).sum::<u64>();
            if tiered.len() + 1 < SEALED_FAN || newer + entries > SEALED_RUN_ENTRIES {
                return merged;
            }
            newer += entries;
            merged.extend(tiered.iter().map(|(slot, _)| **slot));
        }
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
            self.sought.push(owner);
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
            .filter(|owner| match self.owners.get(*owner) {
                Some(Owner::Waiting { .. }) => true,
                None => crate::sim::mutated(crate::sim::Mutation::RecordOwnersSought),
                Some(_) => false,
            })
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
        (leaves, groups): (&BTreeMap<u64, Page>, &GroupChanges),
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
        (groups.unchanged(&self.groups)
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
                .map(|(row, _)| row)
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
            let unkept = self.sought.len().saturating_sub(SOUGHT_KEPT);
            self.sought.drain(..unkept);
            let kept = self
                .sought
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let sealed = self
                .owners
                .iter()
                .filter(|(owner, _)| !kept.contains(owner.as_str()))
                .filter(|(owner, state)| self.sealed_owner(owner, state))
                .map(|(owner, _)| owner.clone())
                .collect::<Vec<_>>();
            for owner in sealed {
                self.owners.remove(&owner);
            }
        }
        let resident = self.resident_runs();
        let mut idle = Vec::new();
        for (slot, run) in &self.runs {
            if resident.contains(slot) {
                continue;
            }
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

    /// The newest index runs, while together they hold at most RESIDENT_RUN_ENTRIES entries. The
    /// next landing's merge reads the newest runs first, so evicting their pages only to read them
    /// back on that merge would cost a read on almost every turn; the cap keeps them a bounded
    /// share of memory whatever the history's length.
    fn resident_runs(&self) -> BTreeSet<u64> {
        if crate::sim::mutated(crate::sim::Mutation::RunsCooledEager) {
            return BTreeSet::new();
        }
        let mut held = 0;
        self.runs
            .iter()
            .rev()
            .take_while(|(_, run)| {
                held += run.entries;
                held <= RESIDENT_RUN_ENTRIES
            })
            .map(|(slot, _)| *slot)
            .collect()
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
        let mut refs = BTreeMap::new();
        refs.extend(self.placed.iter().map(|(row, group)| (*row, Some(*group))));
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
                let counted = refs
                    .entry(section.row)
                    .or_insert_with(|| self.groups.get(&section.row));
                let Some((_, count)) = counted else {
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
            refs.insert(section.row, Some((section.rows, *count)));
        }
        let mut refs = GroupChanges(refs);
        let living: BTreeSet<u64> = refs
            .within(&self.groups, ..)
            .filter(|(_, (_, count))| *count > 0)
            .filter_map(|(row, _)| self.chains.get(&row).copied())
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
        for (row, (rows, count)) in refs.within(&self.groups, ..) {
            if count == 0 && !alive(&row) {
                superseded.push(row..row + rows);
                dropped.insert(row);
            }
        }
        for row in &dropped {
            refs.0.insert(*row, None);
        }
        for row in &dropped {
            if let Some(keyframe) = self.chains.get(row) {
                assert!(
                    !living.contains(keyframe),
                    "turn log drops row {row} of the chain from {keyframe} while a member lives"
                );
            }
        }
        for (row, (_, count)) in refs.within(&self.groups, ..) {
            if let Some(keyframe) = self.chains.get(&row)
                && count == 0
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
            // At most one record per listed owner: sized up front, a large page's records never
            // pass through a doubled buffer.
            let mut records = Vec::with_capacity(listed.len());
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
        (leaves, groups): (BTreeMap<u64, Page>, GroupChanges),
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
        groups.apply(&mut self.groups);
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
            let (rows, _) = self
                .groups
                .get(&row)
                .or_else(|| self.placed.get(&row).copied())?;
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

    pub(crate) fn chains_of(&self, groups: &GroupChanges) -> Vec<(u64, u64)> {
        self.chains
            .iter()
            .filter(|(row, _)| match groups.0.get(row) {
                Some(group) => group.is_some(),
                None => self.groups.contains_key(row),
            })
            .map(|(&row, &keyframe)| (row, keyframe))
            .collect()
    }

    pub(crate) fn planned_groups<'a>(
        &'a self,
        groups: &'a GroupChanges,
        range: impl std::ops::RangeBounds<u64> + Clone + 'a,
    ) -> impl Iterator<Item = (u64, (u64, u64))> + 'a {
        groups.within(&self.groups, range)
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
   