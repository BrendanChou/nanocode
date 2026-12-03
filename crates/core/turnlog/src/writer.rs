use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    ops::{Bound, Range},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use nanocode_durability_core::{
    Digest, Fact, FactSink, FoldError, Input, InputKind, Marker, OwnedFact,
    Snapshot as FoldSnapshot, SqlStatement, StoreError, StoreFuture, StoredFact,
    VALUE_INLINE_BYTES, Value,
};
#[cfg(not(target_family = "wasm"))]
use nanocode_sync::future::Shared;
use nanocode_sync::{
    Budget, FutureExt, Reservation,
    future::{Either, select},
    mpsc, oneshot,
};
use nanocode_trace::Instrument as _;
use serde_json::value::RawValue;

use crate::{
    Checkpoint, Compaction, Event, Extension, Floor, Fold, Layout, LogHost, Pinned, Record, Rider,
    Segment, Write,
    codec::{
        self, ARCHIVE, BOUNDARY, History, LINKED, PART, RECORDS, SEAL, SECTION, SNAPSHOT, Stream,
        WINDOW,
    },
    fold::{
        Body, CachedAt, CachedFold, Entry, FOLD_SNAPSHOT_KEY, FactRow, IndexRun, Indexed, Page,
        Paged, Run, Section, body_value, legacy_name, run_prints,
    },
    formats::{self, Formats, Stamp},
    stamps::{self, Landed, Stamps},
};

pub const EVENT_GAP: u64 = 1 << 14;
pub const SNAPSHOT_RATIO: usize = 2;
pub const FIRST_ROW: u64 = 1;
pub const LEGACY_OPEN_RETRIES: u32 = 8;
pub const APPEND_BYTES_MAX: usize = 8 << 20;
const CLAIM: &str = "writer";
const SETTLE_ROUNDS: usize = 2;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Point {
    Admission,
    Call,
    Cancel,
    Finish,
    Floor,
    Progress,
    Recovery,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Stats {
    pub admissions: u64,
    pub grouped: u64,
    pub boundaries: u64,
    pub calls: u64,
    pub cancels: u64,
    pub collected: u64,
    pub finishes: u64,
    pub floors: u64,
    pub index_loads: u64,
    pub page_rows: u64,
    pub pages: u64,
    pub pages_unheld: u64,
    pub parts: u64,
    pub queue_depth_max: u64,
    pub placed_bytes: u64,
    pub plain_bytes: u64,
    pub progress: u64,
    pub recoveries: u64,
    pub retired: u64,
    pub row_bytes: u64,
    pub run_entries: u64,
    pub run_fresh: u64,
    pub run_bytes: u64,
    pub section_loads: u64,
    pub sections: u64,
    pub snapshot_bytes: u64,
    pub snapshots: u64,
    pub settles: u64,
}

impl Stats {
    const fn landed(&mut self, point: Point) {
        match point {
            Point::Admission => self.admissions += 1,
            Point::Call => self.calls += 1,
            Point::Cancel => self.cancels += 1,
            Point::Finish => self.finishes += 1,
            Point::Floor => self.floors += 1,
            Point::Progress => self.progress += 1,
            Point::Recovery => self.recoveries += 1,
        }
    }

    #[must_use]
    pub const fn rows(&self) -> u64 {
        self.admissions
            + self.calls
            + self.cancels
            + self.finishes
            + self.floors
            + self.parts
            + self.progress
            + self.recoveries
            + self.sections
    }
}

#[derive(Debug)]
pub struct Row {
    pub boundary: bool,
    pub bytes: usize,
    pub plain: String,
    pub seq: u64,
    pub snapshot: bool,
    pub stamp: Option<Stamp>,
}

impl Row {
    pub fn records(&self) -> Result<Vec<Record>, StoreError> {
        crate::decode(&self.plain)
    }
}

struct Snapshot {
    base: usize,
    packed: String,
    plain: usize,
    start: usize,
    tail: Vec<u8>,
}

impl Snapshot {
    fn suffix(&self) -> &[u8] {
        &self.tail[self.start - self.base..]
    }

    const fn trimmed(&self) -> bool {
        self.start > 0
    }
}

struct Partitioned {
    head: Snapshot,
    index: Index,
    rewrite: usize,
    sections: Sections,
    seq: u64,
}

struct Sections {
    bytes: usize,
    entries: BTreeMap<String, Option<Entry>>,
    groups: Vec<(Section, u64)>,
    next: u64,
    plain: u64,
    rewritten: u64,
    rows: Vec<(u64, String)>,
}

struct Index {
    bytes: usize,
    groups: BTreeMap<u64, (u64, u64)>,
    interiors: BTreeMap<String, Page>,
    leaves: BTreeMap<u64, Page>,
    merged: Vec<u64>,
    next: u64,
    page_bytes: usize,
    pages: BTreeMap<String, Page>,
    root: Option<Section>,
    rows: Vec<(u64, String)>,
    run_bytes: usize,
    run_fresh: u64,
    run_written: Option<(u64, BTreeMap<String, Indexed>)>,
    runs: BTreeMap<u64, IndexRun>,
    runs_changed: bool,
    superseded: Vec<Range<u64>>,
}

impl Index {
    fn seal(
        &mut self,
        spare: &mut codec::Spare,
        first: String,
        packer: codec::Packer,
        limit: Option<usize>,
    ) -> Result<(), StoreError> {
        let rows = stored(self.next, packer.finish(SECTION, spare)?.packed, limit)?;
        self.bytes += rows.iter().map(|(_, body)| body.len()).sum::<usize>();
        self.pages.insert(
            first,
            Page::Loaded(Section {
                row: self.next,
                rows: rows.len() as u64,
            }),
        );
        self.next += rows.len() as u64;
        self.rows.extend(rows);
        Ok(())
    }

    fn seal_interior(
        &mut self,
        spare: &mut codec::Spare,
        first: String,
        packer: codec::Packer,
        limit: Option<usize>,
    ) -> Result<(), StoreError> {
        let rows = stored(self.next, packer.finish(SECTION, spare)?.packed, limit)?;
        self.bytes += rows.iter().map(|(_, body)| body.len()).sum::<usize>();
        self.interiors.insert(
            first,
            Page::Loaded(Section {
                row: self.next,
                rows: rows.len() as u64,
            }),
        );
        self.next += rows.len() as u64;
        self.rows.extend(rows);
        Ok(())
    }

    fn interior(
        &mut self,
        spare: &mut codec::Spare,
        (first, end): (&str, Option<&str>),
        level: i32,
        limit: Option<usize>,
    ) -> Result<(), StoreError> {
        let mut listed = self
            .pages
            .range::<str, _>((
                Bound::Included(first),
                end.map_or(Bound::Unbounded, Bound::Excluded),
            ))
            .map(|(key, page)| (key.clone(), *page))
            .collect::<Vec<_>>();
        let Some((lowest, page)) = listed.first_mut() else {
            return Ok(());
        };
        if lowest != first {
            self.pages.remove(lowest.as_str());
            first.clone_into(lowest);
            self.pages.insert(first.to_owned(), *page);
        }
        let shared = |previous: &str, key: &str| {
            previous
                .char_indices()
                .zip(key.chars())
                .take_while(|((_, ours), theirs)| ours == theirs)
                .last()
                .map_or(0, |((at, ours), _)| at + ours.len_utf8())
        };
        let mut lines = Vec::new();
        let mut total = 0;
        let mut previous = "";
        for (key, page) in &listed {
            let at = shared(previous, key);
            let section = page.section();
            lines.clear();
            line(
                &mut lines,
                &Record::Index {
                    first: key[at..].to_owned(),
                    row: section.row,
                    rows: section.rows,
                    shared: at as u64,
                },
            )?;
            total += lines.len() + 1;
            previous = key;
        }
        let target = total.div_ceil(total.div_ceil(WINDOW).max(1));
        let split = crate::sim::interior_pages();
        let mut open: Option<(String, String, codec::Packer)> = None;
        let mut listing = 0;
        for (key, page) in listed {
            let (_, previous, packer) = match &mut open {
                Some(open) => open,
                None => {
                    listing = 0;
                    open.insert((
                        key.clone(),
                        String::new(),
                        codec::Packer::new(spare, level, &[])?,
                    ))
                }
            };
            let at = shared(previous, &key);
            let section = page.section();
            lines.clear();
            line(
                &mut lines,
                &Record::Index {
                    first: key[at..].to_owned(),
                    row: section.row,
                    rows: section.rows,
                    shared: at as u64,
                },
            )?;
            if packer.plain() > 0 {
                packer.write(b"\n")?;
            }
            packer.write(&lines)?;
            previous.clone_from(&key);
            listing += 1;
            if (packer.plain() >= target || split.is_some_and(|pages| listing >= pages))
                && let Some((first, _, packer)) = open.take()
            {
                self.seal_interior(spare, first, packer, limit)?;
            }
        }
        if let Some((first, _, packer)) = open.take() {
            self.seal_interior(spare, first, packer, limit)?;
        }
        Ok(())
    }
}

impl Sections {
    fn seal(
        &mut self,
        spare: &mut codec::Spare,
        packer: codec::Packer,
        owners: Vec<(String, Entry)>,
        limit: Option<usize>,
    ) -> Result<(), StoreError> {
        let rows = stored(self.next, packer.finish(SECTION, spare)?.packed, limit)?;
        self.bytes += rows.iter().map(|(_, body)| body.len()).sum::<usize>();
        let section = Section {
            row: self.next,
            rows: rows.len() as u64,
        };
        self.groups.push((section, owners.len() as u64));
        for (owner, mut entry) in owners {
            entry.sections.push(section);
            self.entries.insert(owner, Some(entry));
        }
        self.next += rows.len() as u64;
        self.rows.extend(rows);
        Ok(())
    }
}

fn line(lines: &mut Vec<u8>, record: &Record) -> Result<(), StoreError> {
    if !lines.is_empty() {
        lines.push(b'\n');
    }
    crate::record::write(record, lines)
}

struct Link {
    keyframe: u64,
    tail: Vec<u8>,
    plain_bytes: usize,
    state: nanocode_compression::xz::LzmaState,
}

struct Placing {
    keys: BTreeSet<String>,
    link: Option<Link>,
    owners: Vec<(String, u64)>,
    rows: Vec<(u64, String)>,
    section: Section,
}

impl Placing {
    fn placed(&self) -> Record {
        Record::Placed {
            chain: self.link.as_ref().map(|link| link.keyframe),
            owners: self.owners.clone(),
            row: self.section.row,
            rows: self.section.rows,
        }
    }

    fn overflows(&self, written_len: usize, limit: Option<usize>) -> bool {
        if self.link.is_none()
            || ahead_limit(None).is_none()
            || crate::sim::mutated(crate::sim::Mutation::AheadLinked)
        {
            return false;
        }
        let linked = self.rows.iter().map(|(_, body)| body.len()).sum::<usize>();
        let parts = limit.map_or(0, |limit| written_len.div_ceil(limit));
        linked + written_len + stamp_bytes() + parts > APPEND_BYTES_MAX
    }
}

fn stamp_bytes() -> usize {
    let probe = RECORDS.to_string();
    let stamped = formats::stamp_row(Stamp::new(u64::MAX, u64::MAX, u64::MAX), &probe);
    assert!(
        stamped.len() > probe.len(),
        "a stamp heads the row it stamps"
    );
    stamped.len() - probe.len()
}

fn placing_apart(
    spare: &mut codec::Spare,
    fold: &Fold,
    buffer: &[Record],
    seq: u64,
    limit: Option<usize>,
) -> Result<Option<Placing>, StoreError> {
    let Some(values) = placeable(fold, buffer) else {
        return Ok(None);
    };
    let mut plain = Vec::new();
    let owners = placed_lines(values, &mut |line| {
        plain.extend_from_slice(line);
        Ok(())
    })?;
    let body = codec::pack(spare, SECTION, &plain, &[])?;
    drop(plain);
    let rows = stored(seq, body, ahead_limit(limit))?;
    assert!(!rows.is_empty(), "a placed section packs into rows");
    let section = Section {
        row: seq,
        rows: rows.len() as u64,
    };
    Ok(Some(Placing {
        keys: owners.iter().map(|(owner, _)| owner.clone()).collect(),
        link: None,
        owners,
        rows,
        section,
    }))
}

fn placing(
    fold: &Fold,
    history: &History,
    buffer: &[Record],
    seq: u64,
    limit: Option<usize>,
    chain_bytes: Option<usize>,
) -> Result<Option<Placing>, StoreError> {
    let Some(values) = placeable(fold, buffer) else {
        return Ok(None);
    };
    let keyframe = match history.keyframe() {
        Some(_) if chain_bytes.is_some_and(|max| history.chain_bytes() >= max) => seq,
        Some(keyframe) => keyframe,
        None => seq,
    };
    let mut linker = codec::Linker::new(history, keyframe, seq - keyframe)?;
    let owners = placed_lines(values, &mut |line| linker.write(line))?;
    let linked = linker.finish()?;
    let rows = stored(seq, linked.body, limit)?;
    let section = Section {
        row: seq,
        rows: rows.len() as u64,
    };
    Ok(Some(Placing {
        keys: owners.iter().map(|(owner, _)| owner.clone()).collect(),
        link: Some(Link {
            keyframe,
            tail: linked.tail,
            plain_bytes: linked.plain_bytes,
            state: linked.state,
        }),
        owners,
        rows,
        section,
    }))
}

fn standalone(mut plain: Vec<u8>, alone: bool) -> Result<Vec<u8>, StoreError> {
    if alone {
        assert!(
            !plain.is_empty(),
            "a standalone row holds the facts it marks"
        );
        plain.push(b'\n');
        crate::record::write(&Record::Standalone {}, &mut plain)?;
    }
    Ok(plain)
}

fn commit_body(
    spare: &mut codec::Spare,
    stream: &mut Stream,
    plain: &[u8],
    framed: Option<&[u8]>,
    alone: bool,
) -> Result<String, StoreError> {
    if alone {
        assert!(framed.is_none(), "a standalone row frames no extension");
        return codec::pack(spare, RECORDS, plain, &[]);
    }
    stream.pack(RECORDS, framed.unwrap_or(plain))
}

fn fact_row_landed(
    scope: &str,
    fold: &mut Fold,
    (row, rows, first): (u64, usize, u64),
    alone: bool,
) {
    let last = fold.next_fact() - 1;
    assert!(first <= last, "a landed fact row holds a fact");
    let rows = rows as u64;
    fold.fact_row_landed(row, rows, first, alone);
    if alone {
        crate::sim::fact_row_written(scope, row..row + rows, first, last);
    }
}

fn merged(kept: Vec<(u64, String)>, read: Vec<(u64, String)>) -> Vec<(u64, String)> {
    let merged = kept
        .into_iter()
        .chain(read)
        .collect::<BTreeMap<_, _>>()
        .into_iter()
        .collect::<Vec<_>>();
    assert!(
        merged.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "merged fact rows hold each row once, in order"
    );
    merged
}

fn row_spans(stored: &[(u64, String)]) -> BTreeMap<u64, u64> {
    let mut spans = BTreeMap::new();
    let mut start = None;
    for (seq, body) in stored {
        if body.starts_with(PART) {
            if let Some(rows) = start.and_then(|start| spans.get_mut(&start)) {
                *rows += 1;
            }
        } else {
            start = Some(*seq);
            spans.insert(*seq, 1_u64);
        }
    }
    spans
}

fn frame_plain(plain: &[u8]) -> Vec<u8> {
    let mut framed = Vec::with_capacity(plain.len() + 1);
    framed.push(b'\n');
    framed.extend_from_slice(plain);
    assert_eq!(
        framed.len(),
        plain.len() + 1,
        "a framed commit leads with one newline"
    );
    framed
}

fn commit_plain(
    writer: &Writer,
    floor: Option<&Record>,
    placing: Option<&Placing>,
) -> Result<Vec<u8>, StoreError> {
    let placed = placing.map(Placing::placed);
    let mut written = Vec::with_capacity(writer.buffer.len());
    for record in &writer.buffer {
        if let Record::Stored { key, .. } = record
            && placing.is_some_and(|placing| placing.keys.contains(key))
            && !crate::sim::mutated(crate::sim::Mutation::PlacedInline)
        {
            continue;
        }
        if let Record::Stored { key, .. } = record
            && let Some(body) = writer.fold.ahead_body(key)
        {
            written.push(Cow::Owned(body.record(key)));
            continue;
        }
        written.push(match record {
            Record::Checkpoint {
                payload,
                revision,
                state,
            } => match writer.bases.get(state) {
                Some(Some(base)) => crate::patch::diff(&base.payload, payload)?.map_or(
                    Cow::Borrowed(record),
                    |edits| {
                        Cow::Owned(Record::Patched {
                            base: base.revision,
                            edits,
                            revision: *revision,
                            state: state.clone(),
                        })
                    },
                ),
                _ => Cow::Borrowed(record),
            },
            record => Cow::Borrowed(record),
        });
    }
    crate::record::encode_all(
        floor
            .into_iter()
            .chain(placed.iter())
            .chain(written.iter().map(|record| &**record)),
    )
}

fn placeable<'a>(fold: &Fold, buffer: &'a [Record]) -> Option<BTreeMap<&'a str, &'a Record>> {
    let mut values = BTreeMap::new();
    for record in buffer {
        if let Record::Stored { key, .. } = record
            && fold.placeable(key)
        {
            values.insert(key.as_str(), record);
        }
    }
    (!values.is_empty()).then_some(values)
}

fn placed_lines(
    values: BTreeMap<&str, &Record>,
    sink: &mut dyn FnMut(&[u8]) -> Result<(), StoreError>,
) -> Result<Vec<(String, u64)>, StoreError> {
    assert!(!values.is_empty(), "a placed body names an owner");
    let mut lines = Vec::new();
    let mut owners = Vec::with_capacity(values.len());
    for (key, record) in values {
        lines.clear();
        if !owners.is_empty() {
            lines.push(b'\n');
        }
        let start = lines.len();
        crate::record::write(record, &mut lines)?;
        owners.push((key.to_owned(), (lines.len() - start) as u64));
        sink(&lines)?;
    }
    assert!(!owners.is_empty(), "a placeable buffer names an owner");
    Ok(owners)
}

fn sections(
    spare: &mut codec::Spare,
    fold: &Fold,
    from: u64,
    level: i32,
    limit: Option<usize>,
    ratio: usize,
) -> Result<Sections, StoreError> {
    let mut sections = Sections {
        bytes: 0,
        entries: BTreeMap::new(),
        groups: Vec::new(),
        next: from,
        plain: 0,
        rewritten: 0,
        rows: Vec::new(),
    };
    let mut open: Option<(codec::Packer, Vec<(String, Entry)>)> = None;
    let mut lines = Vec::new();
    for owner in fold.writes() {
        lines.clear();
        let changed = fold.delta_records(owner, |record| line(&mut lines, &record))?;
        let base = fold.entry(owner).cloned().unwrap_or_default();
        let whole = fold.delta_whole(owner, &base) && !lines.is_empty();
        let full = whole
            || (fold.loaded(owner)
                && (base.sections.is_empty()
                    || base.written + lines.len() as u64 >= ratio as u64 * base.full
                    || (!owner.contains('\n')
                        && !base.legacy
                        && !crate::sim::mutated(crate::sim::Mutation::WarmOwnerWritesDelta))));
        let checkpoint = if whole {
            assert!(!changed, "a stored key's delta holds no checkpoint");
            false
        } else if full {
            lines.clear();
            fold.owner_records(owner, |record| line(&mut lines, &record))?
        } else {
            base.checkpoint || changed
        };
        let bytes = lines.len() as u64;
        sections.plain += bytes;
        if full && !whole && !base.sections.is_empty() {
            sections.rewritten += bytes;
        }
        if lines.is_empty() {
            sections
                .entries
                .insert(owner.to_owned(), (!full).then_some(base));
            continue;
        }
        let entry = if full {
            Entry {
                checkpoint,
                full: bytes,
                legacy: false,
                sections: Vec::new(),
                written: bytes,
                run: base.run,
            }
        } else {
            Entry {
                checkpoint,
                full: base.full,
                legacy: base.legacy,
                sections: base.sections,
                written: base.written + bytes,
                run: base.run,
            }
        };
        let (packer, owners) = match &mut open {
            Some(open) => open,
            None => open.insert((codec::Packer::new(spare, level, &[])?, Vec::new())),
        };
        if packer.plain() > 0 {
            packer.write(b"\n")?;
        }
        packer.write(&lines)?;
        owners.push((owner.to_owned(), entry));
        if packer.plain() >= WINDOW
            && let Some((packer, owners)) = open.take()
        {
            sections.seal(spare, packer, owners, limit)?;
        }
    }
    if let Some((packer, owners)) = open.take() {
        sections.seal(spare, packer, owners, limit)?;
    }
    Ok(sections)
}

fn sealed_rows(
    spare: &mut codec::Spare,
    index: &mut Index,
    packer: codec::Packer,
    limit: Option<usize>,
) -> Result<Section, StoreError> {
    let rows = stored(index.next, packer.finish(SECTION, spare)?.packed, limit)?;
    index.bytes += rows.iter().map(|(_, body)| body.len()).sum::<usize>();
    let section = Section {
        row: index.next,
        rows: rows.len() as u64,
    };
    index.next += rows.len() as u64;
    index.rows.extend(rows);
    Ok(section)
}

fn packed_pages(
    spare: &mut codec::Spare,
    index: &mut Index,
    records: impl IntoIterator<Item = (String, Record)>,
    level: i32,
    limit: Option<usize>,
) -> Result<BTreeMap<String, Page>, StoreError> {
    let mut pages = BTreeMap::new();
    let mut lines = Vec::new();
    let mut open: Option<(String, codec::Packer)> = None;
    for (first, record) in records {
        let (_, packer) = match &mut open {
            Some(open) => open,
            None => open.insert((first, codec::Packer::new(spare, level, &[])?)),
        };
        lines.clear();
        line(&mut lines, &record)?;
        if packer.plain() > 0 {
            packer.write(b"\n")?;
        }
        packer.write(&lines)?;
        if packer.plain() >= WINDOW
            && let Some((first, packer)) = open.take()
        {
            let section = sealed_rows(spare, index, packer, limit)?;
            pages.insert(first, Page::Loaded(section));
        }
    }
    if let Some((first, packer)) = open.take() {
        let section = sealed_rows(spare, index, packer, limit)?;
        pages.insert(first, Page::Loaded(section));
    }
    Ok(pages)
}

fn index_runs(
    spare: &mut codec::Spare,
    fold: &Fold,
    sections: &Sections,
    index: &mut Index,
    limit: Option<usize>,
) -> Result<(), StoreError> {
    if !fold.runs_writing() && !fold.blob_runs() {
        return Ok(());
    }
    let fresh = fold.run_fresh(&sections.entries);
    let merged = fold.run_merge(fresh.len() as u64);
    index.run_fresh = fresh.len() as u64;
    if fresh.is_empty() && merged.is_empty() {
        return Ok(());
    }
    let oldest = fold.index_run_list().keys().next().copied();
    let slot = merged.last().copied().unwrap_or_else(|| {
        fold.index_run_list()
            .keys()
            .next_back()
            .map_or(1, |last| last + 1)
    });
    let mut content = BTreeMap::new();
    for merging in merged.iter().rev() {
        let held = fold.run_held(*merging).ok_or_else(|| {
            StoreError::NotCommitted(format!("index run {merging} merges before it is loaded"))
        })?;
        let run = &index.runs[merging];
        if run
            .pages
            .values()
            .chain(run.chunks.values())
            .any(|page| matches!(page, Page::Cold(_)))
        {
            return Err(StoreError::NotCommitted(format!(
                "index run {merging} merges before its pages are loaded"
            )));
        }
        content.extend(
            held.iter()
                .map(|(owner, indexed)| (owner.clone(), indexed.clone())),
        );
        for page in run.pages.values().chain(run.chunks.values()) {
            let section = page.section();
            index
                .superseded
                .push(section.row..section.row + section.rows);
        }
    }
    content.extend(fresh);
    let bottom = oldest.is_none() || merged.last().copied() == oldest;
    content.retain(|_, indexed| match indexed {
        Indexed::Gone { base } => !bottom || *base,
        Indexed::Entry(_) => true,
    });
    for indexed in content.values_mut() {
        if let Indexed::Entry(entry) = indexed {
            entry.run = slot;
        }
    }
    for merging in &merged {
        index.runs.remove(merging);
    }
    index.merged = merged;
    index.runs_changed = true;
    if content.is_empty() {
        index.superseded.sort_by_key(|range| range.start);
        return Ok(());
    }
    let records = content.iter().map(|(owner, indexed)| {
        let record = match indexed {
            Indexed::Entry(entry) => Record::Owner {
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
            },
            Indexed::Gone { base } => Record::Gone {
                owner: owner.clone(),
                base: *base,
            },
        };
        (owner.clone(), record)
    });
    let before = index.bytes;
    let level = codec::FAST_LEVEL;
    let pages = packed_pages(spare, index, records.collect::<Vec<_>>(), level, limit)?;
    let blobs = fold.blob_runs();
    let firsts = pages.keys().cloned().collect::<Vec<_>>();
    let listing = pages
        .iter()
        .enumerate()
        .map(|(at, (first, page))| {
            let section = page.section();
            let record = if blobs {
                let range = (
                    Bound::Included(first.as_str()),
                    firsts
                        .get(at + 1)
                        .map_or(Bound::Unbounded, |end| Bound::Excluded(end.as_str())),
                );
                Record::RunPage {
                    first: first.clone(),
                    row: section.row,
                    rows: section.rows,
                    prints: run_prints(content.range::<str, _>(range).map(|(owner, _)| owner)),
                }
            } else {
                Record::Index {
                    first: first.clone(),
                    row: section.row,
                    rows: section.rows,
                    shared: 0,
                }
            };
            (first.clone(), record)
        })
        .collect::<Vec<_>>();
    let chunks = packed_pages(spare, index, listing, level, limit)?;
    index.run_bytes = index.bytes - before;
    index.runs.insert(
        slot,
        IndexRun {
            entries: content.len() as u64,
            blobs,
            chunks,
            pages,
        },
    );
    index.run_written = Some((slot, content));
    index.superseded.sort_by_key(|range| range.start);
    Ok(())
}

fn index(
    spare: &mut codec::Spare,
    fold: &Fold,
    sections: &Sections,
    level: i32,
    limit: Option<usize>,
) -> Result<Index, StoreError> {
    let plan = fold.plan(&sections.entries, &sections.groups)?;
    let mut index = Index {
        bytes: 0,
        groups: plan.groups,
        interiors: BTreeMap::new(),
        leaves: BTreeMap::new(),
        merged: Vec::new(),
        next: sections.next,
        page_bytes: 0,
        pages: plan.kept,
        root: None,
        rows: Vec::new(),
        run_bytes: 0,
        run_fresh: 0,
        run_written: None,
        runs: fold.index_run_list().clone(),
        runs_changed: false,
        superseded: plan.superseded,
    };
    let mut lines = Vec::new();
    index_runs(spare, fold, sections, &mut index, limit)?;
    let paged = index.bytes;
    for (first, records) in plan.pages {
        let mut fence = Some(first);
        let mut open: Option<(String, codec::Packer)> = None;
        for record in records {
            let Record::Owner { owner, .. } = &record else {
                continue;
            };
            let (_, packer) = match &mut open {
                Some(open) => open,
                None => open.insert((
                    fence.take().unwrap_or_else(|| owner.clone()),
                    codec::Packer::new(spare, level, &[])?,
                )),
            };
            lines.clear();
            line(&mut lines, &record)?;
            if packer.plain() > 0 {
                packer.write(b"\n")?;
            }
            packer.write(&lines)?;
            if packer.plain() >= WINDOW
                && let Some((first, packer)) = open.take()
            {
                index.seal(spare, first, packer, limit)?;
            }
        }
        if let Some((first, packer)) = open.take() {
            index.seal(spare, first, packer, limit)?;
        }
    }
    index.page_bytes = index.bytes - paged;
    let paging = !fold.interiors().is_empty()
        || (Formats::writes(Layout::PagedRoot)
            && !crate::sim::mutated(crate::sim::Mutation::RootUnpaged));
    let leafing = !fold.leaves().is_empty()
        || (paging && !crate::sim::mutated(crate::sim::Mutation::GroupsUnpaged));
    if paging {
        interiors(spare, fold, &mut index, level, limit)?;
    }
    if leafing {
        group_leaves(spare, fold, &mut index, level, limit)?;
    }
    if !paging
        && let Some((first, _)) = index.pages.first_key_value()
        && !first.is_empty()
        && let Some((_, page)) = index.pages.pop_first()
    {
        index.pages.insert(String::new(), page);
    }
    let unchanged = fold
        .indexed(
            &index.interiors,
            &index.pages,
            (&index.leaves, &index.groups),
        )
        .filter(|_| !index.runs_changed);
    index.root = match unchanged {
        Some(section) => Some(section),
        None => {
            if let Some(old) = fold.root_section() {
                index.superseded.push(old.row..old.row + old.rows);
                index.superseded.sort_by_key(|range| range.start);
            }
            if index.pages.is_empty()
                && index.interiors.is_empty()
                && index.leaves.is_empty()
                && index.groups.is_empty()
                && index.runs.is_empty()
            {
                None
            } else {
                let mut packer = codec::Packer::new(spare, level, &[])?;
                for (first, page) in &index.interiors {
                    let section = page.section();
                    lines.clear();
                    line(
                        &mut lines,
                        &Record::Interior {
                            first: first.clone(),
                            row: section.row,
                            rows: section.rows,
                        },
                    )?;
                    if packer.plain() > 0 {
                        packer.write(b"\n")?;
                    }
                    packer.write(&lines)?;
                }
                for (first, page) in index.pages.iter().filter(|_| !paging) {
                    let section = page.section();
                    lines.clear();
                    line(
                        &mut lines,
                        &Record::Index {
                            first: first.clone(),
                            row: section.row,
                            rows: section.rows,
                            shared: 0,
                        },
                    )?;
                    if packer.plain() > 0 {
                        packer.write(b"\n")?;
                    }
                    packer.write(&lines)?;
                }
                for (slot, run) in &index.runs {
                    lines.clear();
                    line(
                        &mut lines,
                        &Record::Run {
                            slot: *slot,
                            entries: run.entries,
                            blobs: run.blobs,
                        },
                    )?;
                    for (first, chunk) in &run.chunks {
                        let section = chunk.section();
                        line(
                            &mut lines,
                            &Record::RunChunk {
                                first: first.clone(),
                                row: section.row,
                                rows: section.rows,
                            },
                        )?;
                    }
                    if packer.plain() > 0 {
                        packer.write(
                            b"
",
                        )?;
                    }
                    packer.write(&lines)?;
                }
                for (first, page) in &index.leaves {
                    let section = page.section();
                    lines.clear();
                    line(
                        &mut lines,
                        &Record::Leaf {
                            first: *first,
                            row: section.row,
                            rows: section.rows,
                        },
                    )?;
                    if packer.plain() > 0 {
                        packer.write(b"\n")?;
                    }
                    packer.write(&lines)?;
                }
                if !leafing && !index.groups.is_empty() {
                    lines.clear();
                    line(
                        &mut lines,
                        &Record::Groups {
                            groups: index
                                .groups
                                .iter()
                                .map(|(&row, &(rows, count))| (row, rows, count))
                                .collect(),
                            chains: fold.chains_of(&index.groups),
                        },
                    )?;
                    if packer.plain() > 0 {
                        packer.write(b"\n")?;
                    }
                    packer.write(&lines)?;
                }
                let rows = stored(index.next, packer.finish(SECTION, spare)?.packed, limit)?;
                index.bytes += rows.iter().map(|(_, body)| body.len()).sum::<usize>();
                let section = Section {
                    row: index.next,
                    rows: rows.len() as u64,
                };
                index.next += rows.len() as u64;
                index.rows.extend(rows);
                Some(section)
            }
        }
    };
    Ok(index)
}

fn group_leaves(
    spare: &mut codec::Spare,
    fold: &Fold,
    index: &mut Index,
    level: i32,
    limit: Option<usize>,
) -> Result<(), StoreError> {
    let old = fold.leaves();
    let mut ranges = if old.is_empty() {
        vec![(0, None)]
    } else {
        old.iter()
            .map(|(first, page)| (*first, Some(*page)))
            .collect::<Vec<_>>()
    };
    if let Some((last, Some(Page::Cold(_)))) = ranges.last().copied()
        && let Some((&fresh, _)) = index.groups.range(last..).next()
    {
        ranges.push((fresh, None));
    }
    for (at, (first, page)) in ranges.iter().enumerate() {
        let end = ranges.get(at + 1).map(|(next, _)| *next);
        let bounds = (
            Bound::Included(*first),
            end.map_or(Bound::Unbounded, Bound::Excluded),
        );
        let listed = index
            .groups
            .range(bounds)
            .map(|(row, group)| (*row, *group))
            .collect::<Vec<_>>();
        match page {
            Some(Page::Cold(section)) => {
                index.leaves.insert(*first, Page::Cold(*section));
                continue;
            }
            Some(Page::Loaded(section)) if listed == fold.groups_within(*first) => {
                index.leaves.insert(*first, Page::Loaded(*section));
                continue;
            }
            Some(page) => {
                let section = page.section();
                index
                    .superseded
                    .push(section.row..section.row + section.rows);
            }
            None => {}
        }
        let chains = fold.chains_of(&index.groups);
        let chained = chains.iter().copied().collect::<BTreeMap<_, _>>();
        let line_bytes = |row: u64, (rows, count): (u64, u64)| {
            format!("[{row},{rows},{count}],").len()
                + chained
                    .get(&row)
                    .map_or(0, |keyframe| format!("[{row},{keyframe}],").len())
        };
        let total = listed
            .iter()
            .map(|(row, group)| line_bytes(*row, *group))
            .sum::<usize>();
        let target = total.div_ceil(total.div_ceil(WINDOW).max(1));
        let mut cut = Vec::new();
        let mut open: Option<(u64, usize, Vec<(u64, (u64, u64))>)> = None;
        for (row, group) in listed {
            let splits = chained.get(&row).is_none_or(|keyframe| *keyframe == row);
            if let Some((_, bytes, _)) = &open
                && *bytes >= target
                && splits
                && let Some(full) = open.take()
            {
                cut.push(full);
            }
            let (_, bytes, groups) = open
                .get_or_insert_with(|| (if cut.is_empty() { *first } else { row }, 0, Vec::new()));
            *bytes += line_bytes(row, group);
            groups.push((row, group));
        }
        cut.extend(open);
        for (leaf, _, groups) in cut {
            let mut packer = codec::Packer::new(spare, level, &[])?;
            let mut lines = Vec::new();
            line(
                &mut lines,
                &Record::Groups {
                    groups: groups
                        .iter()
                        .map(|&(row, (rows, count))| (row, rows, count))
                        .collect(),
                    chains: groups
                        .iter()
                        .filter_map(|(row, _)| chained.get(row).map(|keyframe| (*row, *keyframe)))
                        .collect(),
                },
            )?;
            packer.write(&lines)?;
            let rows = stored(index.next, packer.finish(SECTION, spare)?.packed, limit)?;
            index.bytes += rows.iter().map(|(_, body)| body.len()).sum::<usize>();
            index.leaves.insert(
                leaf,
                Page::Loaded(Section {
                    row: index.next,
                    rows: rows.len() as u64,
                }),
            );
            index.next += rows.len() as u64;
            index.rows.extend(rows);
        }
    }
    index.superseded.sort_by_key(|range| range.start);
    Ok(())
}

fn interiors(
    spare: &mut codec::Spare,
    fold: &Fold,
    index: &mut Index,
    level: i32,
    limit: Option<usize>,
) -> Result<(), StoreError> {
    let old = fold.interiors();
    let ranges = if old.is_empty() {
        vec![(String::new(), None)]
    } else {
        old.iter()
            .map(|(first, page)| (first.clone(), Some(*page)))
            .collect::<Vec<_>>()
    };
    for (at, (first, page)) in ranges.iter().enumerate() {
        let end = ranges.get(at + 1).map(|(next, _)| next.as_str());
        let unchanged = || {
            let listed = index
                .pages
                .range::<str, _>((
                    Bound::Included(first.as_str()),
                    end.map_or(Bound::Unbounded, Bound::Excluded),
                ))
                .map(|(key, page)| (key.clone(), page.section()));
            listed.eq(fold.pages_within(first))
        };
        match page {
            Some(Page::Cold(section)) => {
                index.interiors.insert(first.clone(), Page::Cold(*section));
            }
            Some(Page::Loaded(section)) if unchanged() => {
                index
                    .interiors
                    .insert(first.clone(), Page::Loaded(*section));
            }
            other => {
                if let Some(page) = other {
                    let section = page.section();
                    index
                        .superseded
                        .push(section.row..section.row + section.rows);
                }
                index.interior(spare, (first, end), level, limit)?;
            }
        }
    }
    index.superseded.sort_by_key(|range| range.start);
    if let Some((lowest, _)) = index.interiors.first_key_value()
        && !lowest.is_empty()
        && let Some((lowest, interior)) = index.interiors.pop_first()
    {
        if let Some(page) = index.pages.remove(&lowest) {
            index.pages.insert(String::new(), page);
        }
        index.interiors.insert(String::new(), interior);
    }
    Ok(())
}

#[derive(Default)]
struct Chains {
    held: BTreeMap<u64, (u64, History)>,
    held_reserved: Option<Reservation>,
    parked: Arc<nanocode_sync::Slot<Reservation>>,
    _parking: Option<Arc<dyn nanocode_sync::Evict>>,
    plains: Plains,
    reads: Reads,
    reads_parked: bool,
    streamed: bool,
    touched: BTreeSet<u64>,
    touched_before: BTreeSet<u64>,
}

struct ParkedReads(Arc<nanocode_sync::Slot<Reservation>>);

impl nanocode_sync::Evict for ParkedReads {
    fn evict(&self) {
        drop(self.0.take());
    }
}

impl Chains {
    fn ended(&mut self) {
        let touched = std::mem::take(&mut self.touched);
        let before = std::mem::replace(&mut self.touched_before, touched);
        self.held.retain(|keyframe, _| {
            self.touched_before.contains(keyframe) || before.contains(keyframe)
        });
        self.reheld();
        assert!(
            self.held.len() <= self.touched_before.len() + before.len(),
            "a bounded job keeps only the chains its job or the one before used"
        );
        assert!(
            self.touched.is_empty(),
            "a job's used chains are counted once"
        );
    }

    fn clear(&mut self, reading: bool) {
        self.streamed = false;
        let per_job = crate::sim::mutated(crate::sim::Mutation::ReadsPerJob);
        if !reading || per_job {
            self.held.clear();
            self.reheld();
            self.touched.clear();
            self.touched_before.clear();
            self.plains.clear();
        }
        if per_job {
            self.reads = Reads::default();
        }
    }

    fn hold(&mut self, keyframe: u64, end: u64, history: History) {
        self.held.insert(keyframe, (end, history));
        self.touched.insert(keyframe);
        crate::sim::chains_held(held_chains_bytes(self.held.len()));
        let budget = self.plains.budget.clone();
        if !budget.is_bounded() || crate::sim::mutated(crate::sim::Mutation::HeldChainsUncounted) {
            return;
        }
        let reserved = self.held_reserved.get_or_insert_with(|| budget.empty());
        while !reserved.try_grow(held_chains_bytes(self.held.len())) {
            let Some(oldest) = self.held.keys().copied().find(|held| *held != keyframe) else {
                self.held.remove(&keyframe);
                break;
            };
            self.held.remove(&oldest);
        }
        self.reheld();
    }

    fn reheld(&mut self) {
        let bytes = held_chains_bytes(self.held.len());
        if let Some(reserved) = &mut self.held_reserved
            && bytes < reserved.bytes()
        {
            reserved.shrink(bytes);
        }
    }

    fn held_chain_bytes(&self) -> usize {
        usize::try_from(held_chains_bytes(self.held.len())).expect("held chain bytes fit usize")
    }

    fn release(&mut self) {
        self.held.clear();
        self.reheld();
        self.touched.clear();
        self.drop_reads();
        self.plains.clear();
    }

    fn pressed(&mut self) {
        self.held.clear();
        self.reheld();
        self.drop_reads();
        self.plains.make_room(self.plains.budget.waiting_bytes());
    }

    fn drop_reads(&mut self) {
        self.reads = Reads::default();
        drop(self.parked.take());
        self.reads_parked = false;
    }

    fn park_reads(&mut self) {
        let held = self
            .reads
            .held
            .take()
            .expect("kept read rows hold a reservation");
        assert!(
            self.parked.put(held).is_none(),
            "a writer parks one job's read rows at a time"
        );
        self.reads_parked = true;
    }

    fn resumed(&mut self) {
        if !std::mem::take(&mut self.reads_parked) {
            return;
        }
        assert!(
            self.reads.held.is_none(),
            "parked read rows hold their reservation in the parking slot"
        );
        match self.parked.take() {
            Some(held) => self.reads.held = Some(held),
            None => self.reads = Reads::default(),
        }
    }

    fn budgeted(&mut self, budget: Budget) {
        self.release();
        let parking: Arc<dyn nanocode_sync::Evict> =
            Arc::new(ParkedReads(Arc::clone(&self.parked)));
        budget.evicts(&parking);
        self._parking = Some(parking);
        self.plains.budget = budget;
    }

    fn idled(&mut self) {
        if std::mem::take(&mut self.streamed) {
            assert!(
                self.plains.budget.is_bounded(),
                "only a budgeted stored read keeps its chains past its job"
            );
            if crate::sim::mutated(crate::sim::Mutation::ReadRowsHeld) {
                return;
            }
            if self.keeps_reads() {
                self.park_reads();
            } else {
                self.reads = Reads::default();
            }
            return;
        }
        self.held.clear();
        self.reheld();
        self.touched.clear();
        self.plains.clear();
        if self.plains.budget.is_bounded()
            && !crate::sim::mutated(crate::sim::Mutation::ReadRowsHeld)
        {
            self.reads = Reads::default();
        }
    }

    fn keeps_reads(&mut self) -> bool {
        if crate::sim::mutated(crate::sim::Mutation::BatchReadsDropped) {
            return false;
        }
        let budget = self.plains.budget.clone();
        self.reads.reserved(&budget)
    }

    fn kept(&self) -> (usize, usize) {
        (self.held.len() + self.plains.rows.len(), self.plains.bytes)
    }

    fn held_bytes(&self) -> usize {
        self.plains.bytes + self.reads.held_bytes() + self.held_chain_bytes()
    }

    fn walked_bytes(&self) -> usize {
        let plains = self
            .plains
            .rows
            .values()
            .map(|(_, plain)| plain.len())
            .sum::<usize>();
        plains + self.reads.rows.values().map(String::len).sum::<usize>()
    }
}

fn held_chains_bytes(chains: usize) -> u64 {
    let mut options =
        nanocode_compression::xz::LzmaOptions::preset(nanocode_compression::xz::PRESET_DEFAULT)
            .expect("the default preset is a valid preset");
    options.dict_size = u32::try_from(codec::WINDOW).expect("the window fits in 32 bits");
    let chain = codec::WINDOW as u64 + nanocode_compression::xz::lzma2_decoder_memusage(&options);
    chains as u64 * chain
}

const SECTIONS_PER_CALL: usize = 64;
const PLAIN_BYTES_MAX: usize = codec::WINDOW * SECTIONS_PER_CALL * SECTIONS_PER_CALL;
const PLAINS_IN_BUDGET: u64 = 4;
const READS_IN_BUDGET: u64 = 2;

#[derive(Default)]
struct Plains {
    budget: Budget,
    bytes: usize,
    counted: Arc<AtomicU64>,
    held: Option<Reservation>,
    kept: VecDeque<u64>,
    rows: BTreeMap<u64, (u64, String)>,
    touched: BTreeSet<u64>,
}

impl Plains {
    fn section(
        &mut self,
        stored: &[(u64, String)],
    ) -> Result<Option<(Vec<Record>, usize)>, StoreError> {
        let mut records = Vec::new();
        let mut bytes = 0;
        for (seq, body) in stored {
            if body.starts_with(PART) {
                continue;
            }
            let Some((_, plain)) = self.rows.get(seq) else {
                return Ok(None);
            };
            self.touched.insert(*seq);
            bytes += plain.len();
            crate::record::each(plain, |record| {
                records.push(record);
                Ok(())
            })?;
        }
        Ok(Some((records, bytes)))
    }

    fn holds(&self, row: u64) -> bool {
        self.rows.contains_key(&row)
    }

    fn clear(&mut self) {
        self.bytes = 0;
        self.held = None;
        self.kept.clear();
        self.rows.clear();
        self.touched.clear();
        self.count();
    }

    fn count(&self) {
        self.counted.store(self.bytes as u64, Ordering::Release);
    }

    fn bytes_max(&self) -> usize {
        match self.budget.bytes_max() {
            Some(bytes_max) if !crate::sim::mutated(crate::sim::Mutation::PlainsUnshared) => {
                usize::try_from(bytes_max / PLAINS_IN_BUDGET).expect("a budget share fits usize")
            }
            Some(bytes_max) => usize::try_from(bytes_max).expect("a budget fits usize"),
            None => PLAIN_BYTES_MAX,
        }
    }

    fn keep(&mut self, seq: u64, keyframe: u64, plain: &str) {
        let bytes_max = self.bytes_max();
        if crate::sim::mutated(crate::sim::Mutation::PlainsUnkept)
            || plain.len() > bytes_max
            || self.rows.contains_key(&seq)
        {
            return;
        }
        if self.budget.is_pressed() {
            self.make_room(self.budget.waiting_bytes());
            return;
        }
        while self.bytes + plain.len() > bytes_max && self.drop_oldest() {}
        if !self.reserve(plain.len()) {
            return;
        }
        self.bytes += plain.len();
        self.kept.push_back(seq);
        self.rows.insert(seq, (keyframe, plain.to_owned()));
        self.touched.insert(seq);
        self.count();
        assert!(
            self.bytes <= bytes_max,
            "kept plain rows stay under their share of the budget"
        );
        assert!(
            self.held.as_ref().map_or(0, Reservation::bytes) == self.bytes as u64,
            "kept plain rows hold a reservation of exactly their bytes"
        );
    }

    fn reserve(&mut self, bytes: usize) -> bool {
        loop {
            let wanted = (self.bytes + bytes) as u64;
            let budget = &self.budget;
            if self
                .held
                .get_or_insert_with(|| budget.empty())
                .try_grow(wanted)
            {
                return true;
            }
            if !self.drop_oldest() {
                return false;
            }
        }
    }

    fn keep_touched(&mut self) {
        let touched = std::mem::take(&mut self.touched);
        assert!(
            touched.len() <= self.rows.len(),
            "only kept plain rows count as touched"
        );
        let mut kept = VecDeque::with_capacity(touched.len());
        for seq in std::mem::take(&mut self.kept) {
            if touched.contains(&seq) {
                kept.push_back(seq);
            } else if let Some((_, dropped)) = self.rows.remove(&seq) {
                self.bytes -= dropped.len();
            }
        }
        self.kept = kept;
        if let Some(held) = &mut self.held {
            held.shrink(self.bytes as u64);
        }
        self.count();
        assert!(
            self.kept.len() == self.rows.len(),
            "kept plain rows list every row"
        );
    }

    fn make_room(&mut self, bytes: u64) {
        let target = (self.bytes as u64).saturating_sub(bytes);
        while self.bytes as u64 > target && self.drop_oldest() {}
        assert!(
            self.bytes as u64 <= target,
            "kept plain rows shrink by the bytes asked for or empty"
        );
    }

    fn drop_oldest(&mut self) -> bool {
        let Some(oldest) = self.kept.pop_front() else {
            return false;
        };
        self.touched.remove(&oldest);
        if let Some((_, dropped)) = self.rows.remove(&oldest) {
            self.bytes -= dropped.len();
            self.count();
        }
        if let Some(held) = &mut self.held {
            held.shrink(self.bytes as u64);
        }
        true
    }
}

#[derive(Default)]
struct Reads {
    bytes: usize,
    covered: BTreeMap<u64, u64>,
    held: Option<Reservation>,
    links: BTreeMap<u64, Vec<Range<u64>>>,
    rows: BTreeMap<u64, String>,
}

impl Reads {
    fn held_bytes(&self) -> usize {
        let links = self.links.values().map(Vec::len).sum::<usize>();
        self.bytes + links * std::mem::size_of::<Range<u64>>()
    }

    fn reserved(&mut self, budget: &Budget) -> bool {
        assert!(
            budget.is_bounded(),
            "only a budgeted read reserves its rows"
        );
        let bytes = self.held_bytes() as u64;
        let held = self.held.get_or_insert_with(|| budget.empty());
        if !held.try_grow(bytes) {
            return false;
        }
        assert!(
            held.bytes() >= bytes,
            "kept read rows hold a reservation of at least their bytes"
        );
        true
    }

    fn chain(&self, row: u64, from: u64) -> Option<Vec<(u64, String)>> {
        let links = self.links.get(&row)?;
        assert!(
            links.last().is_some_and(|link| link.start == row),
            "a chain's links end at the section they lead to"
        );
        let mut rows = Vec::new();
        for link in links.iter().filter(|link| link.start >= from) {
            if !self.holds(link) {
                return None;
            }
            rows.extend(
                self.rows
                    .range(link.clone())
                    .map(|(seq, body)| (*seq, body.clone())),
            );
        }
        assert!(
            rows.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "a chain's rows read in order"
        );
        Some(rows)
    }

    fn holds(&self, range: &Range<u64>) -> bool {
        self.missing(range).is_empty()
    }

    fn missing(&self, range: &Range<u64>) -> Vec<Range<u64>> {
        let mut gaps = Vec::new();
        let mut at = range.start;
        let first = self
            .covered
            .range(..=range.start)
            .next_back()
            .map_or(range.start, |(start, _)| *start);
        for (&start, &end) in self.covered.range(first..range.end) {
            if start > at {
                gaps.push(at..start);
            }
            at = at.max(end);
            if at >= range.end {
                break;
            }
        }
        if at < range.end {
            gaps.push(at..range.end);
        }
        gaps
    }

    fn cover(&mut self, range: &Range<u64>) {
        if range.is_empty() {
            return;
        }
        let (mut start, mut end) = (range.start, range.end);
        let touching = self
            .covered
            .range(..=end)
            .rev()
            .take_while(|(_, held)| **held >= start)
            .map(|(from, _)| *from)
            .collect::<Vec<_>>();
        for from in touching {
            if let Some(to) = self.covered.remove(&from) {
                start = start.min(from);
                end = end.max(to);
            }
        }
        self.covered.insert(start, end);
    }

    async fn fetch(
        &mut self,
        host: &dyn LogHost,
        scope: &str,
        wanted: Vec<Range<u64>>,
    ) -> Result<(), StoreError> {
        if crate::sim::mutated(crate::sim::Mutation::ScansUnbatched) {
            return Ok(());
        }
        let mut wanted = wanted
            .iter()
            .flat_map(|range| self.missing(range))
            .collect::<Vec<_>>();
        wanted.sort_by_key(|range| range.start);
        let mut merged: Vec<Range<u64>> = Vec::with_capacity(wanted.len());
        for range in wanted {
            match merged.last_mut() {
                Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
                _ => merged.push(range),
            }
        }
        if merged.is_empty() {
            return Ok(());
        }
        crate::sim::fetched();
        let batches = if crate::sim::mutated(crate::sim::Mutation::RangesChunked) {
            merged.chunks(SECTIONS_PER_CALL).collect::<Vec<_>>()
        } else {
            vec![merged.as_slice()]
        };
        for batch in batches {
            let answered = host.scan_ranges(scope, batch).await?;
            if answered.len() != batch.len() {
                return Err(StoreError::Backend(format!(
                    "turn log host answered {} of {} row ranges of {scope}",
                    answered.len(),
                    batch.len()
                )));
            }
            for (range, rows) in batch.iter().zip(answered) {
                for (seq, body) in rows {
                    if !range.contains(&seq) {
                        return Err(StoreError::Backend(format!(
                            "turn log host answered row {seq} of {scope} for rows {}..{}",
                            range.start, range.end
                        )));
                    }
                    let added = body.capacity() + size_of::<(u64, String)>();
                    if let Some(replaced) = self.rows.insert(seq, body) {
                        self.bytes -= replaced.capacity() + size_of::<(u64, String)>();
                    }
                    self.bytes += added;
                }
                self.cover(range);
            }
        }
        Ok(())
    }

    async fn chained(
        &mut self,
        host: &dyn LogHost,
        scope: &str,
        row: u64,
        from: u64,
        to: u64,
    ) -> Result<Vec<(u64, String)>, StoreError> {
        if let Some(rows) = self.chain(row, from) {
            return Ok(rows);
        }
        let Some(links) = self.links.get(&row) else {
            return self.scan(host, scope, from, to).await;
        };
        let wanted = links
            .iter()
            .filter(|link| link.start >= from)
            .cloned()
            .collect::<Vec<_>>();
        self.fetch(host, scope, wanted).await?;
        match self.chain(row, from) {
            Some(rows) => Ok(rows),
            None => self.scan(host, scope, from, to).await,
        }
    }

    async fn scan(
        &mut self,
        host: &dyn LogHost,
        scope: &str,
        from: u64,
        to: u64,
    ) -> Result<Vec<(u64, String)>, StoreError> {
        let gaps = self.missing(&(from..to));
        if !gaps.is_empty() {
            if crate::sim::mutated(crate::sim::Mutation::ScansUnbatched) {
                return host.scan(scope, from, to).await;
            }
            self.fetch(host, scope, gaps).await?;
        }
        Ok(self
            .rows
            .range(from..to)
            .map(|(seq, body)| (*seq, body.clone()))
            .collect())
    }
}

fn chained(fold: &Fold, chains: &Chains, section: Section) -> Range<u64> {
    let from = match fold.keyframe(section.row) {
        Some(keyframe) if keyframe < section.row => match chains.held.get(&keyframe) {
            Some((next, _)) if *next <= section.row => *next,
            _ => keyframe,
        },
        _ => section.row,
    };
    from..section.row + section.rows
}

const SOUGHT_PAGES: usize = 16;

async fn read_sections(
    host: &dyn LogHost,
    scope: &str,
    fold: &Fold,
    chains: &mut Chains,
    sections: &[(String, Section)],
) -> Result<Vec<Vec<Record>>, StoreError> {
    let mut read = Vec::with_capacity(sections.len());
    for batch in sections.chunks(SECTIONS_PER_CALL) {
        fetch_sections(host, scope, fold, chains, batch).await?;
        for (owner, section) in batch {
            read.push(section_records(host, scope, owner, *section, chains).await?);
        }
    }
    Ok(read)
}

/// Fetches the rows of up to SECTIONS_PER_CALL sections in one host call, for section_records to
/// decode.
async fn fetch_sections(
    host: &dyn LogHost,
    scope: &str,
    fold: &Fold,
    chains: &mut Chains,
    batch: &[(String, Section)],
) -> Result<(), StoreError> {
    assert!(
        batch.len() <= SECTIONS_PER_CALL,
        "a fetch reads at most SECTIONS_PER_CALL sections"
    );
    {
        let mut wanted = Vec::with_capacity(batch.len());
        for (_, section) in batch {
            let range = chained(fold, chains, *section);
            let held = chains.plains.holds(section.row);
            match fold.chain_links(*section) {
                Some(links) if held => {
                    wanted.push(section.row..section.row + section.rows);
                    chains.reads.links.insert(section.row, links);
                }
                Some(links) => {
                    wanted.extend(
                        links
                            .iter()
                            .filter(|link| link.start >= range.start)
                            .cloned(),
                    );
                    chains.reads.links.insert(section.row, links);
                }
                None => wanted.push(range),
            }
        }
        chains.reads.fetch(host, scope, wanted).await?;
    }
    Ok(())
}

async fn index_pages(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    pages: Vec<(String, Section)>,
) -> Result<(), StoreError> {
    let read = read_sections(host, scope, fold, chains, &pages).await?;
    for ((first, _), records) in pages.iter().zip(read) {
        fold.paged(first, records)?;
        stats.index_loads += 1;
    }
    Ok(())
}

async fn interior_pages(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    interiors: Vec<(String, Section)>,
) -> Result<(), StoreError> {
    if interiors.is_empty() {
        return Ok(());
    }
    let read = read_sections(host, scope, fold, chains, &interiors).await?;
    for ((first, _), records) in interiors.iter().zip(read) {
        fold.interiored(first, records)?;
        stats.index_loads += 1;
    }
    Ok(())
}

async fn run_chunks(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
) -> Result<(), StoreError> {
    let cold = fold.cold_run_chunks();
    if cold.is_empty() {
        return Ok(());
    }
    let labelled = cold
        .iter()
        .map(|(slot, first, section)| (format!("index run {slot} chunk {first}"), *section))
        .collect::<Vec<_>>();
    let read = read_sections(host, scope, fold, chains, &labelled).await?;
    for ((slot, first, _), records) in cold.iter().zip(read) {
        fold.run_chunked(*slot, first, records)?;
        stats.index_loads += 1;
    }
    Ok(())
}

async fn run_pages(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    pages: Vec<(u64, String, Section)>,
) -> Result<(), StoreError> {
    if pages.is_empty() {
        return Ok(());
    }
    let labelled = pages
        .iter()
        .map(|(slot, first, section)| (format!("index run {slot} page {first}"), *section))
        .collect::<Vec<_>>();
    let read = read_sections(host, scope, fold, chains, &labelled).await?;
    for ((slot, first, _), records) in pages.iter().zip(read) {
        fold.run_paged(*slot, first, records)?;
        stats.index_loads += 1;
    }
    Ok(())
}

async fn state_runs(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    state: &str,
) -> Result<(), StoreError> {
    run_chunks(host, scope, fold, stats, chains).await?;
    let (low, high) = (format!("{state}\n"), format!("{state}\u{b}"));
    let pages = fold.cold_run_range(&low, &high);
    run_pages(host, scope, fold, stats, chains, pages).await
}

async fn owner_runs(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owners: &[&str],
) -> Result<(), StoreError> {
    run_chunks(host, scope, fold, stats, chains).await?;
    if fold.blob_runs() {
        return sought_runs(host, scope, fold, stats, chains, owners).await;
    }
    loop {
        let pages = fold.cold_run_pages(owners.iter().copied());
        if pages.is_empty() {
            return Ok(());
        }
        run_pages(host, scope, fold, stats, chains, pages).await?;
    }
}

async fn sought_runs(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owners: &[&str],
) -> Result<(), StoreError> {
    loop {
        let sought = fold.cold_run_sought(owners.iter().copied());
        if sought.is_empty() {
            return Ok(());
        }
        let sought = sought.into_iter().collect::<Vec<_>>();
        for batch in sought.chunks(SOUGHT_PAGES) {
            let labelled = batch
                .iter()
                .map(|((slot, first, section), _)| {
                    (format!("index run {slot} page {first}"), *section)
                })
                .collect::<Vec<_>>();
            let read = read_sections(host, scope, fold, chains, &labelled).await?;
            for (((slot, first, _), wanted), records) in batch.iter().zip(read) {
                fold.run_sought(*slot, first, records, wanted)?;
                stats.index_loads += 1;
            }
        }
    }
}

async fn group_leaves_of(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    leaves: Vec<(u64, Section)>,
) -> Result<(), StoreError> {
    if leaves.is_empty() || crate::sim::mutated(crate::sim::Mutation::GroupLeavesUnread) {
        return Ok(());
    }
    let named = leaves
        .iter()
        .map(|(first, section)| (format!("group leaf {first}"), *section))
        .collect::<Vec<_>>();
    let read = read_sections(host, scope, fold, chains, &named).await?;
    for ((first, _), records) in leaves.iter().zip(read) {
        fold.leafed(*first, records)?;
        stats.index_loads += 1;
    }
    Ok(())
}

async fn section_records(
    host: &dyn LogHost,
    scope: &str,
    owner: &str,
    section: Section,
    chains: &mut Chains,
) -> Result<Vec<Record>, StoreError> {
    Ok(section_records_sized(host, scope, owner, section, chains)
        .await?
        .0)
}

/// A section's records and the plain bytes they decoded from.
async fn section_records_sized(
    host: &dyn LogHost,
    scope: &str,
    owner: &str,
    section: Section,
    chains: &mut Chains,
) -> Result<(Vec<Record>, usize), StoreError> {
    let end = section.row + section.rows;
    let mut stored = chains.reads.scan(host, scope, section.row, end).await?;
    let linked = stored
        .first()
        .is_some_and(|(_, body)| body.starts_with(LINKED));
    if stored.first().map(|(seq, _)| *seq) != Some(section.row)
        || stored.len() as u64 != section.rows
        || !(linked || stored[0].1.starts_with(SECTION))
    {
        return Err(StoreError::Backend(format!(
            "turn log section of {owner} at rows {}..{end} reads {} rows",
            section.row,
            stored.len()
        )));
    }
    let mut history = History::default();
    let mut keyframe = None;
    if linked {
        let (back, _) = codec::linked(&stored[0].1[LINKED.len_utf8()..])?;
        let first = section.row.checked_sub(back).ok_or_else(|| {
            StoreError::Backend(format!(
                "turn log section of {owner} at row {} links back past the log's start",
                section.row
            ))
        })?;
        keyframe = Some(first);
        if let Some(sized) = chains.plains.section(&stored)? {
            return Ok(sized);
        }
        if first < section.row {
            let from = match chains.held.remove(&first) {
                Some((next, held)) if next <= section.row => {
                    history = held;
                    next
                }
                _ => first,
            };
            nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
                monotonic_counter.nc.turnlog.chain_rows_skipped = from - first
            });
            if from < section.row {
                stored = chain_rows(
                    chains
                        .reads
                        .chained(host, scope, section.row, from, end)
                        .await?,
                );
            }
        }
    }
    let mut records = Vec::new();
    let mut bytes = 0;
    each_row_with(stored, &mut history, Some(&mut chains.plains), |row| {
        if row.seq >= section.row {
            bytes += row.plain.len();
            crate::record::each(&row.plain, |record| {
                records.push(record);
                Ok(())
            })?;
        }
        Ok(true)
    })?;
    if let Some(keyframe) = keyframe
        && history.keyframe() == Some(keyframe)
    {
        chains.hold(keyframe, end, history);
    }
    Ok((records, bytes))
}

async fn root(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
) -> Result<(), StoreError> {
    if let Some(section) = fold.cold_root() {
        let records = section_records(host, scope, "the index root", section, chains).await?;
        fold.rooted(records)?;
        stats.index_loads += 1;
    }
    Ok(())
}

async fn page(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owner: &str,
) -> Result<(), StoreError> {
    fold.unshelve_owner(owner);
    root(host, scope, fold, stats, chains).await?;
    let interiors = fold.cold_interiors([owner]);
    interior_pages(host, scope, fold, stats, chains, interiors).await?;
    if let Some(page) = fold.unpaged(owner) {
        index_pages(host, scope, fold, stats, chains, vec![page]).await?;
    }
    owner_runs(host, scope, fold, stats, chains, &[owner]).await
}

enum Written<'a> {
    Appended(&'a [(u64, String)]),
    Extended(Extension<'a>, usize),
}

#[derive(PartialEq, Eq)]
enum Unsettled {
    Appended(Vec<(u64, String)>),
    Extended {
        cut: usize,
        row: u64,
        seq: u64,
        tail: String,
        merged: usize,
    },
}

impl Unsettled {
    fn of(written: &Written<'_>) -> Self {
        match written {
            Written::Appended(rows) => Self::Appended(rows.to_vec()),
            Written::Extended(extension, merged) => Self::Extended {
                cut: extension.cut,
                row: extension.row,
                seq: extension.seq,
                tail: extension.tail.to_owned(),
                merged: *merged,
            },
        }
    }
}

struct Attempt {
    op: u64,
    seq: u64,
    sent: Unsettled,
    carried: usize,
    unlanded: Box<Unlanded>,
}

struct Unlanded {
    fold: Fold,
    landing: Landing,
}

struct Landing {
    seq: u64,
    point: Point,
    rows: usize,
    extensible: bool,
    bytes: usize,
    body_len: usize,
    boundary: bool,
    placing: Option<Placing>,
    sectioned_rows: u64,
    sectioned_bytes: u64,
    tails: Vec<(String, u64)>,
    recovered: Vec<String>,
    plain: Vec<u8>,
    framed: Option<Vec<u8>>,
    records: Option<nanocode_compression::xz::LzmaState>,
    alone: bool,
    keep: u64,
    keep_fact: u64,
    written_len: usize,
    snapshot: Option<Partitioned>,
    ahead_rows: u64,
    ahead_from: Option<u64>,
    orphaned: Option<u64>,
}

struct Sealing {
    seq: u64,
    rows: usize,
    bytes: usize,
    keep: u64,
    keep_fact: u64,
    written_len: usize,
    sectioned_rows: u64,
    ahead_rows: u64,
    orphaned: Option<u64>,
}

impl Attempt {
    fn rows(&self) -> Range<u64> {
        match &self.sent {
            Unsettled::Appended(rows) => match (rows.first(), rows.last()) {
                (Some((first, _)), Some((last, _))) => *first..last + 1,
                _ => self.seq..self.seq,
            },
            Unsettled::Extended { seq, .. } => *seq..seq + 1,
        }
    }
}

enum Settled {
    Absent,
    Attempt(usize),
    Other,
    Unknown,
}

async fn read_back(
    host: &dyn LogHost,
    scope: &str,
    stamps: &Stamps,
    attempts: &[Attempt],
    unknown: bool,
) -> Result<Settled, StoreError> {
    let from = attempts.iter().map(|attempt| attempt.rows().start).min();
    let to = attempts.iter().map(|attempt| attempt.rows().end).max();
    let (Some(from), Some(to)) = (from, to) else {
        return Ok(Settled::Absent);
    };
    if from >= to {
        return Ok(Settled::Absent);
    }
    let found = host.scan(scope, from, to).await?;
    if found.is_empty() {
        return Ok(Settled::Absent);
    }
    for (index, attempt) in attempts.iter().enumerate().rev() {
        let range = attempt.rows();
        let start = found.partition_point(|(seq, _)| *seq < range.start);
        let end = found.partition_point(|(seq, _)| *seq < range.end);
        let unsectioned = without_sections(&found[start..end]);
        let within = unsectioned.as_slice();
        let landed = match &attempt.sent {
            Unsettled::Appended(rows) => stamps.landed(within, &without_sections(rows), unknown)?,
            Unsettled::Extended {
                seq, tail, merged, ..
            } => match within {
                [(at, body)]
                    if at == seq && body.len() == *merged && body.ends_with(tail.as_str()) =>
                {
                    Landed::Sent
                }
                [] => Landed::Absent,
                _ if unknown => Landed::Unknown,
                _ => Landed::Other,
            },
        };
        match landed {
            Landed::Sent => return Ok(Settled::Attempt(index)),
            Landed::Own { op } => {
                return Ok(attempts
                    .iter()
                    .position(|attempt| attempt.op == op)
                    .map_or(Settled::Unknown, Settled::Attempt));
            }
            Landed::Other => return Ok(Settled::Other),
            Landed::Absent | Landed::Unknown => {}
        }
    }
    Ok(if unknown {
        Settled::Unknown
    } else {
        Settled::Other
    })
}

fn without_sections(rows: &[(u64, String)]) -> Vec<(u64, String)> {
    let mut section = false;
    rows.iter()
        .filter(|(_, body)| {
            if !body.starts_with(PART) {
                section = body.starts_with(SECTION);
            }
            !section
        })
        .cloned()
        .collect()
}

fn unsettled(scope: &str, seq: u64) -> StoreError {
    StoreError::Backend(format!(
        "turn log {scope} holds rows at seq {seq} that match no append of this writer whose outcome is unknown, so that append's outcome is still unknown"
    ))
}

async fn warm(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owners: &[String],
) -> Result<(), StoreError> {
    locate(host, scope, fold, stats, chains, owners).await?;
    let mut left = owners.to_vec();
    while !left.is_empty() {
        let warmed = load_many(host, scope, fold, stats, chains, &left).await?;
        left = unwarmed(left, &warmed);
    }
    Ok(())
}

/// The owners a load did not warm, in their order.
fn unwarmed(owners: Vec<String>, warmed: &[usize]) -> Vec<String> {
    assert!(!warmed.is_empty(), "a load warms at least one owner");
    let mut warmed = warmed.iter().copied().peekable();
    owners
        .into_iter()
        .enumerate()
        .filter(|(at, _)| warmed.next_if_eq(at).is_none())
        .map(|(_, owner)| owner)
        .collect()
}

fn batched(fold: &Fold, owners: &[String], batch_bytes: u64) -> (usize, u64) {
    assert!(!owners.is_empty(), "a batch starts at an owner");
    let section_bytes = WINDOW as u64;
    let mut sections = BTreeSet::new();
    let mut taken = 0;
    for owner in owners {
        let rows = fold
            .newest(owner)
            .unwrap_or_default()
            .into_iter()
            .map(|section| section.row)
            .filter(|row| !sections.contains(row))
            .collect::<Vec<_>>();
        let bytes = (sections.len() + rows.len()) as u64 * section_bytes;
        if taken > 0 && bytes > batch_bytes {
            break;
        }
        sections.extend(rows);
        taken += 1;
    }
    assert!(taken > 0, "a batch takes at least one owner");
    assert!(
        taken <= owners.len(),
        "a batch takes only the owners it was given"
    );
    let bytes = (sections.len() as u64 * section_bytes).min(batch_bytes);
    (taken, bytes)
}

async fn locate(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owners: &[String],
) -> Result<(), StoreError> {
    let legacy = owners
        .iter()
        .filter_map(|owner| legacy_name(owner))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if !legacy.is_empty() {
        pages(host, scope, fold, stats, chains, &legacy).await?;
        for name in &legacy {
            if fold.is_legacy(name) {
                load(host, scope, fold, stats, chains, name).await?;
            }
        }
    }
    pages(host, scope, fold, stats, chains, owners).await
}

async fn pages(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owners: &[String],
) -> Result<(), StoreError> {
    for owner in owners {
        fold.unshelve_owner(owner);
    }
    root(host, scope, fold, stats, chains).await?;
    let interiors = fold.cold_interiors(owners.iter().map(String::as_str));
    interior_pages(host, scope, fold, stats, chains, interiors).await?;
    let pages = owners
        .iter()
        .filter_map(|owner| fold.unpaged(owner))
        .collect::<BTreeMap<_, _>>();
    index_pages(
        host,
        scope,
        fold,
        stats,
        chains,
        pages.into_iter().collect(),
    )
    .await?;
    let owners = owners.iter().map(String::as_str).collect::<Vec<_>>();
    owner_runs(host, scope, fold, stats, chains, &owners).await
}

async fn load(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owner: &str,
) -> Result<(), StoreError> {
    page(host, scope, fold, stats, chains, owner).await?;
    if fold.is_legacy(owner) {
        let interiors = fold.key_interiors(owner.trim_end_matches('\n'));
        interior_pages(host, scope, fold, stats, chains, interiors).await?;
        let pages = fold.key_pages(owner.trim_end_matches('\n'));
        index_pages(host, scope, fold, stats, chains, pages).await?;
        state_runs(
            host,
            scope,
            fold,
            stats,
            chains,
            owner.trim_end_matches('\n'),
        )
        .await?;
    }
    let Some(sections) = fold.cold(owner).map(<[Section]>::to_vec) else {
        return Ok(());
    };
    let legacy = fold.is_legacy(owner);
    let mut groups = Vec::with_capacity(sections.len());
    for section in sections {
        let records = section_records(host, scope, owner, section, chains).await?;
        if !legacy {
            let interiors = fold.record_interiors(&records);
            interior_pages(host, scope, fold, stats, chains, interiors).await?;
            let pages = fold.group_pages(&records);
            index_pages(host, scope, fold, stats, chains, pages).await?;
            run_chunks(host, scope, fold, stats, chains).await?;
            if fold.blob_runs() {
                let owners = fold.record_run_owners(&records);
                sought_runs(host, scope, fold, stats, chains, &owners).await?;
            } else {
                let pages = fold.cold_record_run_pages(&records);
                run_pages(host, scope, fold, stats, chains, pages).await?;
            }
        }
        groups.push((section, records));
    }
    stats.section_loads += groups.len() as u64;
    fold.warm(owner, groups)
}

/// The plain bytes of decoded sections a load holds before it warms the owners they belong to.
/// Owners whose sections decode to more (a receipt merge that reads one small record from each
/// of sixteen turns, each in a section that holds its turn's whole response) are warmed in
/// chunks, so a load holds one chunk's records instead of every section's.
const LOAD_DECODED_BYTES_MAX: usize = codec::WINDOW * SECTIONS_PER_CALL;

/// Warms owners whose sections decode to about LOAD_DECODED_BYTES_MAX (at least one owner, and
/// every owner whose sections it decoded) and returns their indices in ascending order, so a
/// caller can read and cool them before it warms the rest.
async fn load_many(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owners: &[String],
) -> Result<Vec<usize>, StoreError> {
    assert!(!owners.is_empty(), "a load warms at least one owner");
    let mut order = Vec::new();
    let mut position = BTreeMap::new();
    let mut newest = Vec::with_capacity(owners.len());
    for owner in owners {
        let sections = match fold.is_legacy(owner) {
            true => None,
            false => Some(fold.newest(owner).unwrap_or_default()),
        };
        for section in sections.iter().flatten() {
            if let std::collections::btree_map::Entry::Vacant(vacant) = position.entry(section.row)
            {
                vacant.insert(order.len());
                order.push((owner.clone(), *section));
            }
        }
        newest.push(sections);
    }
    if !order.is_empty() {
        let leaves = fold.section_leaves(&order);
        group_leaves_of(host, scope, fold, stats, chains, leaves).await?;
    }
    let whole = crate::sim::mutated(crate::sim::Mutation::LoadsDecodedWhole);
    let mut fetched = 0;
    let mut decoded = BTreeMap::new();
    let mut bytes = 0;
    let mut taken = vec![false; owners.len()];
    for (index, owner) in owners.iter().enumerate() {
        if bytes >= LOAD_DECODED_BYTES_MAX && !whole {
            break;
        }
        taken[index] = true;
        let Some(sections) = &newest[index] else {
            load(host, scope, fold, stats, chains, owner).await?;
            continue;
        };
        for section in sections {
            if decoded.contains_key(&section.row) {
                continue;
            }
            if let Some(&at) = position.get(&section.row) {
                while fetched <= at {
                    let end = (fetched + SECTIONS_PER_CALL).min(order.len());
                    fetch_sections(host, scope, fold, chains, &order[fetched..end]).await?;
                    fetched = end;
                }
            }
            let (records, size) = section_records_sized(host, scope, owner, *section, chains).await?;
            bytes += size;
            decoded.insert(section.row, records);
        }
    }
    for (index, sections) in newest.iter().enumerate() {
        if !taken[index]
            && let Some(sections) = sections
            && sections.iter().all(|section| decoded.contains_key(&section.row))
        {
            taken[index] = true;
        }
    }
    let chunk = owners
        .iter()
        .zip(&taken)
        .zip(&newest)
        .filter(|((_, taken), newest)| **taken && newest.is_some())
        .map(|((owner, _), _)| owner)
        .collect::<Vec<_>>();
    if !chunk.is_empty() {
        warm_decoded(host, scope, fold, stats, chains, &chunk, decoded).await?;
    }
    Ok(taken
        .iter()
        .enumerate()
        .filter(|(_, taken)| **taken)
        .map(|(index, _)| index)
        .collect())
}

/// Warms owners from their decoded sections, after loading the index pages those records name.
async fn warm_decoded(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    owners: &[&String],
    mut decoded: BTreeMap<u64, Vec<Record>>,
) -> Result<(), StoreError> {
    let mut uses = BTreeMap::new();
    for owner in owners {
        for section in fold.newest(owner).unwrap_or_default() {
            *uses.entry(section.row).or_insert(0_usize) += 1;
        }
    }
    let mut interiors = BTreeMap::new();
    for records in decoded.values() {
        interiors.extend(fold.record_interiors(records));
    }
    interior_pages(
        host,
        scope,
        fold,
        stats,
        chains,
        interiors.into_iter().collect(),
    )
    .await?;
    let mut listed = BTreeMap::new();
    for records in decoded.values() {
        listed.extend(fold.group_pages(records));
    }
    index_pages(
        host,
        scope,
        fold,
        stats,
        chains,
        listed.into_iter().collect(),
    )
    .await?;
    run_chunks(host, scope, fold, stats, chains).await?;
    if fold.blob_runs() {
        let mut sought = BTreeSet::new();
        for records in decoded.values() {
            sought.extend(fold.record_run_owners(records));
        }
        let sought = sought.into_iter().collect::<Vec<_>>();
        sought_runs(host, scope, fold, stats, chains, &sought).await?;
    } else {
        let mut cold = BTreeSet::new();
        for records in decoded.values() {
            cold.extend(fold.cold_record_run_pages(records));
        }
        run_pages(host, scope, fold, stats, chains, cold.into_iter().collect()).await?;
    }
    for owner in owners {
        let Some(sections) = fold.newest(owner) else {
            continue;
        };
        let mut groups = Vec::with_capacity(sections.len());
        for section in sections {
            let left = uses.get_mut(&section.row).map(|left| {
                *left -= 1;
                *left
            });
            let records = match left {
                Some(0) => decoded.remove(&section.row),
                Some(_) => decoded.get(&section.row).cloned(),
                None => None,
            };
            let records = match records {
                Some(records) => records,
                None => section_records(host, scope, owner, section, chains).await?,
            };
            groups.push((section, records));
        }
        stats.section_loads += groups.len() as u64;
        fold.warm(owner, groups)?;
    }
    Ok(())
}

async fn forgetting(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
) -> Result<Vec<String>, StoreError> {
    if !crate::sim::mutated(crate::sim::Mutation::WarmLoadsHistory) {
        return Ok(fold.forgetting());
    }
    root(host, scope, fold, stats, chains).await?;
    let interiors = fold.all_cold_interiors();
    interior_pages(host, scope, fold, stats, chains, interiors).await?;
    let pages = fold.cold_pages();
    index_pages(host, scope, fold, stats, chains, pages).await?;
    run_chunks(host, scope, fold, stats, chains).await?;
    let pages = fold.all_cold_run_pages();
    run_pages(host, scope, fold, stats, chains, pages).await?;
    fold.unshelve_all();
    Ok(fold.cold_owners())
}

struct Planned {
    dropped: Vec<Range<u64>>,
    floor: Floor,
}

fn subtract(from: Vec<Range<u64>>, kept: &[Range<u64>]) -> Vec<Range<u64>> {
    let mut left = Vec::new();
    for range in from {
        let mut start = range.start;
        for keep in kept {
            if keep.end <= start || keep.start >= range.end {
                continue;
            }
            if keep.start > start {
                left.push(start..keep.start);
            }
            start = start.max(keep.end);
        }
        if start < range.end {
            left.push(start..range.end);
        }
    }
    left
}

async fn runs(
    host: &dyn LogHost,
    scope: &str,
    (fold, stats, chains): (&mut Fold, &mut Stats, &mut Chains),
    (run, from, to): (Run, u64, u64),
) -> Result<Vec<Paged>, StoreError> {
    let mut warmed = Vec::new();
    loop {
        match fold.runs(run, from, to) {
            Ok(found) => return Ok(found),
            Err(cold) => {
                if let Some(missing) = cold.iter().find(|key| warmed.contains(*key)) {
                    return Err(StoreError::Backend(format!(
                        "turn log {scope} lists segment page {missing}, which it does not store"
                    )));
                }
                warm(host, scope, fold, stats, chains, &cold).await?;
                warmed.extend(cold);
            }
        }
    }
}

async fn blob_runs(
    host: &dyn LogHost,
    scope: &str,
    (fold, stats, chains): (&mut Fold, &mut Stats, &mut Chains),
    digests: &[Digest],
) -> Result<BTreeMap<Digest, Paged>, StoreError> {
    let mut found = BTreeMap::new();
    for digest in digests {
        if fold.blob_resident(digest) || fold.blob_body(digest).is_some() {
            continue;
        }
        let mut warmed = Vec::new();
        let paged = loop {
            match fold.blob_paged(digest) {
                Ok(paged) => break paged,
                Err(cold) => {
                    if let Some(missing) = cold.iter().find(|key| warmed.contains(*key)) {
                        return Err(StoreError::Backend(format!(
                            "turn log {scope} lists segment page {missing}, which it does not store"
                        )));
                    }
                    warm(host, scope, fold, stats, chains, &cold).await?;
                    warmed.extend(cold);
                }
            }
        };
        found.insert(
            *digest,
            paged.ok_or(FoldError::MissingBlob { digest: *digest })?,
        );
    }
    Ok(found)
}

async fn cached_seq(
    host: &dyn LogHost,
    scope: &str,
    (fold, stats, chains): (&mut Fold, &mut Stats, &mut Chains),
    state: &str,
) -> Result<(Option<u64>, Option<Digest>), StoreError> {
    match fold.cached_state(state)? {
        None => Ok((None, None)),
        Some(CachedFold::Inline(snapshot)) => Ok((Some(snapshot.seq), None)),
        Some(CachedFold::At(at)) => {
            let found = blobs(
                host,
                scope,
                (fold, stats, chains),
                (&[at.blob], FactBlobs::default(), None),
            )
            .await?;
            let json = found
                .get(&at.blob)
                .ok_or(FoldError::MissingBlob { digest: at.blob })?;
            let snapshot: FoldSnapshot = serde_json::from_str(json.get()).map_err(|error| {
                StoreError::Backend(format!("cached fold of {state} does not decode: {error}"))
            })?;
            Ok((Some(snapshot.seq), Some(at.blob)))
        }
    }
}

async fn planned(
    host: &dyn LogHost,
    scope: &str,
    (fold, stats, chains): (&mut Fold, &mut Stats, &mut Chains),
    previous: Option<Range<u64>>,
) -> Result<Option<Planned>, StoreError> {
    let old = fold.floor().clone();
    let first_event = fold
        .turns()
        .iter()
        .map(|turn| turn.first)
        .min()
        .unwrap_or(fold.last_event() + 1);
    let mut first_fact = fold.next_fact();
    let mut wanted = BTreeSet::new();
    for state in fold.compacted_states() {
        let (seq, blob) =
            cached_seq(host, scope, (&mut *fold, &mut *stats, &mut *chains), &state).await?;
        first_fact = first_fact.min(seq.map_or(1, |seq| seq + 1));
        wanted.extend(blob);
    }
    let event_runs = runs(
        host,
        scope,
        (&mut *fold, &mut *stats, &mut *chains),
        (Run::Events, 0, first_event),
    )
    .await?;
    let fact_runs = runs(
        host,
        scope,
        (&mut *fold, &mut *stats, &mut *chains),
        (Run::Facts, 0, first_fact),
    )
    .await?;
    let events = event_runs
        .iter()
        .map(|paged| paged.segment())
        .take_while(|segment| segment.last < first_event)
        .last()
        .map_or(old.events, |segment| segment.last.max(old.events));
    let facts = fact_runs
        .iter()
        .map(|paged| paged.segment())
        .take_while(|segment| segment.last < first_fact)
        .last()
        .map_or(old.facts, |segment| segment.last.max(old.facts));
    if events == old.events && facts == old.facts {
        return Ok(None);
    }
    let row = event_runs
        .iter()
        .map(|paged| paged.segment())
        .find(|segment| segment.last > events)
        .map_or(fold.segment_row(), |segment| segment.row)
        .min(
            fact_runs
                .iter()
                .map(|paged| paged.segment())
                .find(|segment| segment.last > facts)
                .map_or(fold.fact_row(), |segment| segment.row),
        );
    let mut named = Vec::new();
    facts_from(
        host,
        scope,
        (&mut *fold, &mut *stats, &mut *chains),
        (FactsSite::Load, facts, None),
        |_, _, fact| {
            let found: Result<_, std::convert::Infallible> = fact.try_map(
                |value| {
                    if let Value::Blob(blob) = value {
                        named.push(*blob);
                    }
                    Ok(())
                },
                |_| Ok(()),
            );
            let Ok(_) = found;
        },
    )
    .await?;
    let fold = &*fold;
    wanted.extend(
        named
            .iter()
            .filter_map(|blob| fold.values().digest(*blob))
            .copied(),
    );
    let candidates = fact_runs
        .iter()
        .take_while(|paged| paged.segment().last <= facts)
        .map(|paged| Pinned {
            end: paged.end(),
            segment: paged.segment(),
        })
        .chain(old.blobs.iter().copied())
        .collect::<Vec<_>>();
    let mut blobs = Vec::new();
    for digest in &wanted {
        if fold.blob_resident(digest) {
            continue;
        }
        let Some(seq) = fold.blob_seq(digest).filter(|seq| *seq <= facts) else {
            continue;
        };
        let pinned = candidates
            .iter()
            .find(|pinned| pinned.segment.first <= seq && seq <= pinned.segment.last)
            .ok_or(FoldError::MissingBlob { digest: *digest })?;
        if !blobs.contains(pinned) {
            blobs.push(*pinned);
        }
    }
    blobs.sort_by_key(|pinned| pinned.segment.row);
    let mut kept = fold.pinned_rows();
    kept.extend(fold.body_ranges());
    kept.extend(blobs.iter().map(|pinned| pinned.segment.row..pinned.end));
    kept.extend(previous);
    kept.sort_by_key(|range| range.start);
    let lowest = if old.row == 0 { FIRST_ROW } else { old.row };
    let released = old
        .blobs
        .iter()
        .filter(|pinned| !blobs.contains(pinned))
        .map(|pinned| pinned.segment.row..pinned.end);
    let mut from = std::iter::once(lowest..row.max(lowest))
        .chain(released)
        .filter(|range| !range.is_empty())
        .collect::<Vec<_>>();
    from.sort_by_key(|range| range.start);
    let dropped = if crate::sim::mutated(crate::sim::Mutation::CompactionSkipsDrop) {
        Vec::new()
    } else {
        subtract(from, &kept)
    };
    Ok(Some(Planned {
        dropped,
        floor: Floor {
            blobs,
            events,
            facts,
            row: row.max(lowest),
        },
    }))
}

async fn warm_state(
    host: &dyn LogHost,
    scope: &str,
    fold: &mut Fold,
    stats: &mut Stats,
    chains: &mut Chains,
    state: &str,
) -> Result<(), StoreError> {
    warm(host, scope, fold, stats, chains, &[state.to_owned()]).await?;
    fold.unshelve_state(state);
    let interiors = fold.key_interiors(state);
    interior_pages(host, scope, fold, stats, chains, interiors).await?;
    let pages = fold.key_pages(state);
    index_pages(host, scope, fold, stats, chains, pages).await?;
    state_runs(host, scope, fold, stats, chains, state).await?;
    let keys = fold.cold_keys(state);
    warm(host, scope, fold, stats, chains, &keys).await?;
    fold.touch(state);
    Ok(())
}

fn packed(
    spare: &mut codec::Spare,
    fold: &Fold,
    (keep, keep_fact): (u64, u64),
    level: i32,
    index: Option<Section>,
) -> Result<Snapshot, StoreError> {
    let mut packer = codec::Packer::new(spare, level, &[])?;
    let mut line = Vec::new();
    let mut base = 0;
    let mut starts = VecDeque::new();
    let mut tail = Vec::new();
    let blobs = fold.archived_blobs(keep_fact);
    let mut archived = Archived::default();
    fold.head_records(keep, keep_fact, index, |record| {
        if packer.plain() > 0 {
            line.push(b'\n');
        }
        let start = base + tail.len() + line.len();
        crate::record::write(&record, &mut line)?;
        packer.write(&line)?;
        let kept = sealed(&record, &blobs);
        archived.count(start, base + tail.len() + line.len(), kept);
        tail.extend_from_slice(&line);
        line.clear();
        starts.push_back((start, kept || head_kept()));
        let end = base + tail.len();
        while let (Some(&(_, false)), Some(&(next, _))) = (starts.front(), starts.get(1)) {
            if end - next < WINDOW {
                break;
            }
            starts.pop_front();
        }
        if let Some(&(front, _)) = starts.front()
            && front - base > end - front
        {
            tail.drain(..front - base);
            base = front;
        }
        Ok(())
    })?;
    let start = starts.front().map_or(0, |&(start, _)| start);
    archived.suffixed(start);
    let packed = packer.finish(SNAPSHOT, spare)?;
    Ok(Snapshot {
        base,
        packed: packed.packed,
        plain: packed.plain,
        start,
        tail,
    })
}

fn measured(fold: &Fold, keep: u64, keep_fact: u64) -> Result<usize, StoreError> {
    let mut bytes = 0;
    let mut line = Vec::new();
    fold.head_records(keep, keep_fact, None, |record| {
        crate::record::write(&record, &mut line)?;
        bytes += line.len() + usize::from(bytes > 0);
        line.clear();
        Ok(())
    })?;
    Ok(bytes)
}

pub fn rows(stored: &[(u64, String)]) -> Result<Vec<Row>, StoreError> {
    let mut decoded = Vec::new();
    each_row(stored.to_vec(), &mut History::default(), |row| {
        decoded.push(row);
        Ok(true)
    })?;
    Ok(decoded)
}

struct Logical {
    bytes: usize,
    seq: u64,
    text: String,
}

fn each_row(
    stored: Vec<(u64, String)>,
    history: &mut History,
    take: impl FnMut(Row) -> Result<bool, StoreError>,
) -> Result<bool, StoreError> {
    each_row_with(stored, history, None, take)
}

fn each_row_with(
    stored: Vec<(u64, String)>,
    history: &mut History,
    mut plains: Option<&mut Plains>,
    mut take: impl FnMut(Row) -> Result<bool, StoreError>,
) -> Result<bool, StoreError> {
    let mut pending: Option<Logical> = None;
    for (seq, body) in stored {
        let mut chars = body.chars();
        match chars.next() {
            Some(PART) => match &mut pending {
                Some(logical) => {
                    logical.text.push_str(chars.as_str());
                    logical.bytes += body.len();
                }
                None => {
                    return Err(StoreError::Backend(format!(
                        "turn log row {seq} continues no row"
                    )));
                }
            },
            Some(tag) if formats::starts(tag) => {
                if let Some(logical) = pending.take()
                    && !take(decode_row(logical, history, plains.as_deref_mut())?)?
                {
                    return Ok(false);
                }
                pending = Some(Logical {
                    bytes: body.len(),
                    seq,
                    text: body,
                });
            }
            _ => {
                return Err(StoreError::Backend(format!(
                    "turn log row {seq} has no known tag"
                )));
            }
        }
    }
    match pending {
        Some(logical) => take(decode_row(logical, history, plains.as_deref_mut())?),
        None => Ok(true),
    }
}

fn job_site(site: &std::panic::Location<'_>) -> String {
    let file = site.file();
    let name = file.rsplit(['/', '\\']).next().unwrap_or(file);
    format!("{name}:{}", site.line())
}

fn timed() -> bool {
    nanocode_trace::enabled!(target: "nc_metrics", nanocode_trace::Level::INFO)
}

fn decoded(tag: char, started: nanocode_platform::Instant, bytes: usize) {
    let micros = u64::try_from(
        nanocode_platform::now()
            .saturating_duration_since(started)
            .as_micros(),
    )
    .unwrap_or(u64::MAX);
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    if tag == LINKED {
        nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
            histogram.nc.turnlog.decode_linked_micros = micros,
            monotonic_counter.nc.turnlog.decoded_linked_bytes = bytes
        });
    } else if tag == SECTION {
        nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
            histogram.nc.turnlog.decode_section_micros = micros,
            monotonic_counter.nc.turnlog.decoded_section_bytes = bytes
        });
    } else {
        nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
            histogram.nc.turnlog.decode_records_micros = micros,
            monotonic_counter.nc.turnlog.decoded_records_bytes = bytes
        });
    }
}

fn decode_row(
    logical: Logical,
    history: &mut History,
    plains: Option<&mut Plains>,
) -> Result<Row, StoreError> {
    let Logical { bytes, seq, text } = logical;
    let formats::Opened { stamp, tag, body } = formats::open(seq, &text)?;
    let snapshot = tag == SNAPSHOT;
    let section = tag == SECTION || tag == LINKED;
    let boundary = snapshot || tag == BOUNDARY || tag == ARCHIVE;
    if boundary {
        history.clear();
    }
    let decoding = timed().then(nanocode_platform::now);
    let plain = if tag == LINKED {
        let (back, compressed) = codec::linked(&text[body..])?;
        let keyframe = seq.checked_sub(back).ok_or_else(|| {
            StoreError::Backend(format!(
                "turn log row {seq} links back past the log's start"
            ))
        })?;
        crate::sim::decoded_linked(seq);
        let plain = history.decode_linked(seq, keyframe, &compressed)?;
        if let Some(plains) = plains {
            let text = std::str::from_utf8(&plain).map_err(|error| {
                StoreError::Backend(format!("turn log row {seq} is not UTF-8: {error}"))
            })?;
            plains.keep(seq, keyframe, text);
        }
        plain
    } else if section {
        codec::unpack(&text[body..], &[])?
    } else {
        history.decode_records(seq, &text[body..])?
    };
    if let Some(decoding) = decoding {
        decoded(tag, decoding, plain.len());
    }
    drop(text);
    let plain = String::from_utf8(plain).map_err(|error| {
        StoreError::Backend(format!("turn log row {seq} is not UTF-8: {error}"))
    })?;
    Ok(Row {
        boundary,
        bytes,
        plain,
        seq,
        snapshot,
        stamp,
    })
}

fn stored(
    seq: u64,
    mut body: String,
    limit: Option<usize>,
) -> Result<Vec<(u64, String)>, StoreError> {
    let parts = codec::parts(&body, limit)?;
    let first = parts[0].len();
    let rest = parts[1..]
        .iter()
        .zip(seq + 1..)
        .map(|(part, row)| (row, format!("{PART}{part}")))
        .collect::<Vec<_>>();
    if !rest.is_empty() {
        body.truncate(first);
        body.shrink_to_fit();
    }
    Ok(std::iter::once((seq, body)).chain(rest).collect())
}

async fn scan(
    host: &dyn LogHost,
    scope: &str,
    stats: &mut Stats,
    range: (Segment, u64, Option<u64>),
    after: u64,
    take: &mut impl FnMut(&Event) -> bool,
) -> Result<bool, StoreError> {
    let (segment, end, recorded) = range;
    if segment.last <= after {
        return Ok(true);
    }
    let stored = segment_rows(host.scan(scope, segment.row, end).await?, recorded);
    stats.pages += 1;
    stats.page_rows += stored.len() as u64;
    each_row(stored, &mut History::default(), |row| {
        for record in row.records()? {
            if let Record::Event {
                at,
                event,
                seq,
                turn,
            } = record
                && seq > after
                && seq <= segment.last
                && !take(&Event {
                    at,
                    event,
                    seq,
                    turn,
                })
            {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

fn chain_rows(stored: Vec<(u64, String)>) -> Vec<(u64, String)> {
    let mut linked = false;
    stored
        .into_iter()
        .filter(|(_, body)| {
            if !body.starts_with(PART) {
                linked = body.starts_with(LINKED);
            }
            linked
        })
        .collect()
}

fn unsectioned(stored: Vec<(u64, String)>) -> Vec<(u64, String)> {
    let mut section = false;
    stored
        .into_iter()
        .filter(|(_, body)| {
            if !body.starts_with(PART) {
                section = body.starts_with(SECTION) || body.starts_with(LINKED);
            }
            !section
        })
        .collect()
}

fn segment_rows(stored: Vec<(u64, String)>, recorded: Option<u64>) -> Vec<(u64, String)> {
    let past = stored
        .iter()
        .filter(|(seq, _)| recorded.is_some_and(|end| *seq >= end))
        .count();
    crate::sim::segment_rows_past_end(past as u64);
    unsectioned(stored)
}

fn segment_apart(
    stored: Vec<(u64, String)>,
    recorded: Option<u64>,
) -> (Vec<(u64, String)>, BTreeMap<u64, String>) {
    let past = stored
        .iter()
        .filter(|(seq, _)| recorded.is_some_and(|end| *seq >= end))
        .count();
    crate::sim::segment_rows_past_end(past as u64);
    apart(stored)
}

fn apart(stored: Vec<(u64, String)>) -> (Vec<(u64, String)>, BTreeMap<u64, String>) {
    let mut section = false;
    let mut kept = Vec::with_capacity(stored.len());
    let mut apart = BTreeMap::new();
    let mut linked = false;
    for (seq, body) in stored {
        if !body.starts_with(PART) {
            section = body.starts_with(SECTION);
            linked = body.starts_with(LINKED);
        }
        if section {
            apart.insert(seq, body);
        } else if !linked {
            kept.push((seq, body));
        }
    }
    (kept, apart)
}

async fn bodies(
    host: &dyn LogHost,
    scope: &str,
    (pointed, mut ahead): (BTreeMap<Digest, Body>, BTreeMap<u64, String>),
    found: &mut BTreeMap<Digest, Box<RawValue>>,
) -> Result<(), StoreError> {
    let held = |ahead: &BTreeMap<u64, String>, body: &Body| {
        ahead.range(body.range()).count() as u64 == body.rows
    };
    let mut ranges = pointed
        .values()
        .filter(|body| !held(&ahead, body))
        .map(|body| body.range())
        .collect::<Vec<_>>();
    ranges.sort_by_key(|range| range.start);
    ranges.dedup();
    if !ranges.is_empty() {
        let answered = host.scan_ranges(scope, &ranges).await?;
        if answered.len() != ranges.len() {
            return Err(StoreError::Backend(format!(
                "turn log host answered {} of {} blob row ranges of {scope}",
                answered.len(),
                ranges.len()
            )));
        }
        for (range, rows) in ranges.iter().zip(answered) {
            for (seq, body) in rows {
                if !range.contains(&seq) {
                    return Err(StoreError::Backend(format!(
                        "turn log host answered row {seq} of {scope} for rows {}..{}",
                        range.start, range.end
                    )));
                }
                ahead.insert(seq, body);
            }
        }
    }
    for (digest, body) in pointed {
        let rows = body
            .range()
            .filter_map(|seq| ahead.remove(&seq).map(|row| (seq, row)))
            .collect::<Vec<_>>();
        found.insert(digest, body_value(&digest, body, rows)?);
    }
    Ok(())
}

fn sealed(record: &Record, blobs: &BTreeSet<String>) -> bool {
    match record {
        Record::Event { .. } | Record::Fact { .. } => true,
        Record::Stored { key, .. } | Record::Body { key, .. } => blobs.contains(key),
        _ => false,
    }
}

fn head_kept() -> bool {
    crate::sim::mutated(crate::sim::Mutation::ArchiveKeepsHead)
}

#[derive(Default)]
struct Archived {
    end: usize,
    first_read: Option<usize>,
    starts: VecDeque<usize>,
}

impl Archived {
    fn count(&mut self, start: usize, end: usize, read: bool) {
        assert!(start < end, "a head record holds bytes");
        assert!(start >= self.end, "head records arrive in order");
        self.end = end;
        if read && self.first_read.is_none() {
            self.first_read = Some(start);
        }
        self.starts.push_back(start);
        while self.starts.get(1).is_some_and(|&next| next + WINDOW <= end) {
            self.starts.pop_front();
        }
    }

    fn suffixed(&self, start: usize) {
        let window = self.starts.front().copied().unwrap_or(self.end);
        let needed = self.first_read.map_or(window, |read| read.min(window));
        crate::sim::archived(self.end - start, self.end - needed);
    }
}

fn suffix<'a>(plain: &'a str, events: usize, blobs: &BTreeSet<String>) -> Option<&'a str> {
    let floor = plain.len().saturating_sub(WINDOW);
    if floor == 0 {
        return None;
    }
    let (mut start, mut cut, mut found) = (plain.len(), plain.len(), 0);
    while start > floor || found < events {
        let boundary = plain[..cut].rfind('\n')? + 1;
        if let Ok(records) = crate::decode(&plain[boundary..start]) {
            found += records
                .iter()
                .filter(|record| sealed(record, blobs) || head_kept())
                .count();
            start = boundary;
        }
        cut = boundary - 1;
    }
    Some(&plain[start..])
}

struct Previous {
    bytes: usize,
    parts: usize,
    seq: u64,
    suffix: String,
}

impl Previous {
    fn of(seq: u64, parts: usize, bytes: usize, plain: &str, fold: &Fold) -> Option<Self> {
        let blobs = fold.archived_blobs(fold.resident_fact_floor());
        let events = fold.events().len() + fold.facts().count() + blobs.len();
        suffix(plain, events, &blobs).map(|suffix| Self {
            bytes,
            parts,
            seq,
            suffix: suffix.to_owned(),
        })
    }

    fn archive(
        &self,
        spare: &mut codec::Spare,
        limit: Option<usize>,
    ) -> Result<Option<Vec<(u64, String)>>, StoreError> {
        let body = codec::pack(spare, ARCHIVE, self.suffix.as_bytes(), &[])?;
        let rows = stored(self.seq, body, limit)?;
        let bytes = rows.iter().map(|(_, body)| body.len()).sum::<usize>();
        Ok((bytes < self.bytes && rows.len() <= self.parts).then_some(rows))
    }
}

struct TailRow {
    bytes: usize,
    seq: u64,
}

struct AheadBlob {
    bytes: u64,
    key: String,
    rows: Vec<String>,
}

struct Ahead {
    blobs: Vec<AheadBlob>,
}

fn ahead_limit(limit: Option<usize>) -> Option<usize> {
    if !Formats::writes(Layout::WrittenAhead)
        || crate::sim::mutated(crate::sim::Mutation::AheadInline)
    {
        return limit;
    }
    Some(limit.map_or(APPEND_BYTES_MAX, |limit| limit.min(APPEND_BYTES_MAX)))
}

impl Ahead {
    fn of(
        buffer: &[Record],
        fold: &Fold,
        spare: &mut codec::Spare,
        limit: Option<usize>,
    ) -> Result<Option<Self>, StoreError> {
        if ahead_limit(None).is_none() {
            return Ok(None);
        }
        let limit = ahead_limit(limit);
        let mut blobs: Vec<AheadBlob> = Vec::new();
        for record in buffer {
            let Record::Stored { key, value } = record else {
                continue;
            };
            let digest = Digest::of(value.as_bytes());
            if digest.key().as_str() != key || blobs.iter().any(|blob| blob.key == *key) {
                continue;
            }
            if fold.blob_body(&digest).is_some() {
                crate::sim::body_rewritten();
            }
            let plain = crate::record::encode_all(std::iter::once(record))?;
            let body = codec::pack(spare, SECTION, &plain, &[])?;
            drop(plain);
            let rows = stored(0, body, limit)?
                .into_iter()
                .map(|(_, row)| row)
                .collect::<Vec<_>>();
            assert!(!rows.is_empty(), "a blob body packs into rows");
            blobs.push(AheadBlob {
                bytes: value.len() as u64,
                key: key.clone(),
                rows,
            });
        }
        Ok((!blobs.is_empty()).then_some(Self { blobs }))
    }

    fn rows(&self) -> u64 {
        self.blobs.iter().map(|blob| blob.rows.len() as u64).sum()
    }

    fn pointers(&self, base: u64) -> BTreeMap<String, Body> {
        let mut row = base;
        let mut pointers = BTreeMap::new();
        for blob in &self.blobs {
            let rows = blob.rows.len() as u64;
            pointers.insert(
                blob.key.clone(),
                Body {
                    bytes: blob.bytes,
                    row,
                    rows,
                },
            );
            row += rows;
        }
        assert_eq!(row - base, self.rows(), "pointers cover every row");
        pointers
    }

    fn written(self, base: u64) -> Vec<(u64, String)> {
        let total = self.rows();
        let written = self
            .blobs
            .into_iter()
            .flat_map(|blob| blob.rows)
            .zip(base..)
            .map(|(body, seq)| (seq, body))
            .collect::<Vec<_>>();
        assert_eq!(
            written.len() as u64,
            total,
            "every row written ahead has a seq"
        );
        written
    }
}

fn orphan(writer: &mut Writer, scope: &str, from: u64, past: u64) {
    assert!(from < past, "orphaned rows lie below the next row");
    crate::sim::orphaned(scope, from..past);
    if crate::sim::mutated(crate::sim::Mutation::AheadOrphaned) {
        return;
    }
    let segment = writer.fold.segment_row();
    if segment == 0 || from <= segment {
        writer.fold.start_segment(past);
        return;
    }
    let end = writer.orphans.entry(from).or_insert(past);
    *end = (*end).max(past);
    assert!(
        writer.orphans.keys().all(|start| *start < past),
        "every orphaned run lies below the next row"
    );
}

async fn write_ahead(
    host: &dyn LogHost,
    scope: &str,
    rows: &[(u64, String)],
) -> Result<(), StoreError> {
    let mut start = 0;
    while start < rows.len() {
        let mut end = start;
        let mut bytes = 0;
        while let Some((_, body)) = rows.get(end) {
            if end > start && bytes + body.len() > APPEND_BYTES_MAX {
                break;
            }
            bytes += body.len();
            end += 1;
        }
        assert!(end > start, "an append written ahead carries a row");
        crate::sim::appended(bytes);
        crate::sim::appended_ahead();
        host.append(scope, &rows[start..end]).await?;
        start = end;
    }
    Ok(())
}

const fn snapshot_level(due: bool, bound: bool) -> i32 {
    if due && !bound {
        codec::FAST_LEVEL
    } else {
        codec::DEFAULT_LEVEL
    }
}

pub struct Follower {
    decoded: History,
    first: Option<u64>,
    fold: Fold,
    held: Vec<(u64, String)>,
    history: History,
    host: Arc<dyn LogHost>,
    next: u64,
    on_hand: BTreeMap<u64, String>,
    previous: Option<Previous>,
    raw: Arc<dyn LogHost>,
    scope: Arc<str>,
    snapshot: usize,
    snapshot_row: Option<u64>,
    state: usize,
    stats: Stats,
    tail: usize,
    tail_body_max: usize,
    tail_plain: usize,
    within: Option<Duration>,
    orphaned: Option<u64>,
}

impl Follower {
    async fn loading(
        host: Arc<dyn LogHost>,
        raw: Arc<dyn LogHost>,
        scope: Arc<str>,
        within: Option<Duration>,
    ) -> Result<Self, StoreError> {
        let stored = host.load(&scope).await?;
        let mut follower = Self {
            decoded: History::default(),
            first: None,
            fold: Fold::default(),
            held: Vec::new(),
            history: History::default(),
            host,
            next: FIRST_ROW,
            on_hand: BTreeMap::new(),
            previous: None,
            raw,
            scope,
            snapshot: 0,
            snapshot_row: None,
            state: 0,
            stats: Stats::default(),
            tail: 0,
            tail_body_max: 0,
            tail_plain: 0,
            within,
            orphaned: None,
        };
        follower.take(stored).await?;
        Ok(follower)
    }

    async fn warm_blobs(&mut self) -> Result<(), StoreError> {
        let cold = self.fold.blob_pages_cold();
        if !cold.is_empty() {
            let mut chains = Chains::default();
            warm(
                &*self.host,
                &self.scope,
                &mut self.fold,
                &mut self.stats,
                &mut chains,
                &cold,
            )
            .await?;
        }
        self.fold.assemble_blobs()?;
        self.resolve_prompts().await
    }

    async fn resolve_prompts(&mut self) -> Result<(), StoreError> {
        let pointed = self.fold.unresolved_prompts();
        if pointed.is_empty() {
            return Ok(());
        }
        let mut found = BTreeMap::new();
        bodies(
            &*self.host,
            &self.scope,
            (pointed, BTreeMap::new()),
            &mut found,
        )
        .await?;
        self.fold.resolve_prompts(&found)
    }

    pub async fn advance(&mut self) -> Result<usize, StoreError> {
        let from = self.held.first().map_or(self.next, |(seq, _)| *seq);
        let stored = self
            .host
            .scan(&self.scope, from, i64::MAX.unsigned_abs())
            .await?;
        let taken = self.take(stored).await?;
        let mut chains = Chains::default();
        let forgets = self.fold.take_forgets().into_iter().collect::<Vec<_>>();
        warm(
            &*self.host,
            &self.scope,
            &mut self.fold,
            &mut self.stats,
            &mut chains,
            &forgets,
        )
        .await?;
        Ok(taken)
    }

    pub(crate) async fn claim(mut self) -> Result<TurnLog, StoreError> {
        self.advance().await?;
        let log = self.finish().await?;
        log.write(|writing| Box::pin(writing.claimed())).await?;
        Ok(log)
    }

    #[must_use]
    pub const fn next(&self) -> u64 {
        self.next
    }

    async fn take(&mut self, stored: Vec<(u64, String)>) -> Result<usize, StoreError> {
        let (Some(&(first, _)), Some(&(last, _))) = (stored.first(), stored.last()) else {
            return Ok(0);
        };
        let (mut stored, apart) = apart(stored);
        let landed = if crate::sim::mutated(crate::sim::Mutation::AheadOrphaned) {
            Some(first)
        } else {
            stored.first().map(|(row, _)| *row)
        };
        if self.first.is_none()
            && let Some(row) = landed
        {
            self.first = Some(row);
            self.fold.start_segment(row);
        }
        self.next = last + 1;
        self.orphaned = match stored.last() {
            Some((row, _)) => apart.range(row + 1..).next().map(|(seq, _)| *seq),
            None => self.orphaned.or_else(|| apart.keys().next().copied()),
        };
        self.on_hand.extend(apart);
        if stored.is_empty() {
            self.held = Vec::new();
            return Ok(0);
        }
        let start = stored
            .iter()
            .rposition(|(_, body)| !body.starts_with(PART))
            .ok_or_else(|| {
                StoreError::Backend(format!("turn log row {} continues no row", stored[0].0))
            })?;
        self.held = stored.split_off(start);
        let taken = stored.len();
        let headed = stored
            .iter()
            .rposition(|(_, body)| stamps::tag(body) == Some(SNAPSHOT))
            .map_or(0, |at| {
                at + 1
                    + stored[at + 1..]
                        .iter()
                        .take_while(|(_, body)| body.starts_with(PART))
                        .count()
            });
        let tail = stored.split_off(headed);
        let folded = tail.last().or(stored.last()).map(|(seq, _)| *seq);
        self.fold_rows(stored, None)?;
        self.warm_blobs().await?;
        self.fold_rows(tail, None)?;
        self.resolve_prompts().await?;
        if let Some(folded) = folded {
            self.on_hand = self.on_hand.split_off(&folded);
        }
        if self
            .held
            .first()
            .is_some_and(|(_, body)| stamps::tag(body) == Some(SNAPSHOT))
        {
            self.on_hand.clear();
        }
        Ok(taken)
    }

    fn fold_rows(
        &mut self,
        stored: Vec<(u64, String)>,
        extensible: Option<TailRow>,
    ) -> Result<Option<TailRow>, StoreError> {
        let mut extensible = extensible;
        let mut tail_row = None;
        let mut hand = std::mem::take(&mut self.on_hand);
        let spans = row_spans(&stored);
        let last = stored
            .iter()
            .rposition(|(_, body)| stamps::tag(body) == Some(SNAPSHOT))
            .map(|index| {
                let parts = stored[index + 1..]
                    .iter()
                    .take_while(|(_, body)| body.starts_with(PART))
                    .count();
                (stored[index].0, parts + 1)
            });
        each_row(stored, &mut self.decoded, |row| {
            if row.snapshot {
                self.fold = Fold::default();
                self.fold.start_segment(row.seq);
                self.history.clear();
                self.snapshot = row.bytes;
                self.snapshot_row = Some(row.seq);
                self.state = row.plain.len();
                nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
                    histogram.nc.turnlog.opened_snapshot_plain_bytes = u64::try_from(row.plain.len()).unwrap_or(u64::MAX)
                });
                self.tail = 0;
                self.tail_body_max = 0;
                self.tail_plain = 0;
            } else {
                if row.boundary {
                    let keep = row
                        .records()?
                        .iter()
                        .find_map(|record| match record {
                            Record::Event { seq, .. } => Some(*seq),
                            _ => None,
                        })
                        .unwrap_or(u64::MAX);
                    self.fold.seal(row.seq, keep);
                    self.history.clear();
                }
                self.tail += row.bytes;
                self.tail_body_max = self.tail_body_max.max(row.bytes);
                self.tail_plain += row.plain.len();
            }
            self.fold.hand(std::mem::take(&mut hand));
            let before = self.fold.next_fact();
            let loaded = self.fold.load(row.seq, &row.plain);
            hand = self.fold.unhand();
            loaded?;
            let marked = self.fold.alone(row.seq);
            if !marked
                && extensible
                    .as_ref()
                    .is_some_and(|candidate| candidate.seq == row.seq)
                && !row
                    .records()?
                    .iter()
                    .any(|record| matches!(record, Record::Recovery { .. }))
            {
                tail_row = extensible.take();
            }
            let alone = marked || row.snapshot || row.boundary;
            let first = if row.snapshot {
                self.fold.resident_first()
            } else {
                (self.fold.next_fact() > before).then_some(before)
            };
            if let Some(first) = first {
                let Some(rows) = spans.get(&row.seq).copied() else {
                    return Err(StoreError::Backend(format!(
                        "turn log row {} of {} holds facts but no stored row",
                        row.seq, self.scope
                    )));
                };
                self.fold.fact_row_landed(row.seq, rows, first, alone);
            }
            if let Some((seq, parts)) = last
                && row.seq == seq
            {
                self.previous = Previous::of(seq, parts, row.bytes, &row.plain, &self.fold);
            }
            self.fold.release();
            self.history.extend(row.plain.as_bytes());
            Ok(true)
        })?;
        self.on_hand = hand;
        Ok(tail_row)
    }

    async fn writer(
        &mut self,
        riders: mpsc::UnboundedReceiver<Riding>,
    ) -> Result<Writer, StoreError> {
        let held = std::mem::take(&mut self.held);
        let extensible =
            held.last()
                .filter(|(_, body)| codec::extensible(body))
                .map(|(seq, body)| TailRow {
                    bytes: body.len(),
                    seq: *seq,
                });
        let tail_row = self.fold_rows(held, extensible)?;
        self.on_hand.clear();
        self.warm_blobs().await?;
        let next = self.next;
        let tail_rows = usize::try_from(match (self.snapshot_row, self.first) {
            (Some(row), _) => next - 1 - row,
            (None, first) => first.map_or(0, |first| next - first),
        })
        .map_err(|error| StoreError::Backend(format!("turn log tail row count: {error}")))?;
        let mut fold = std::mem::take(&mut self.fold);
        let mut stats = std::mem::take(&mut self.stats);
        let mut chains = Chains::default();
        let forgetting =
            forgetting(&*self.host, &self.scope, &mut fold, &mut stats, &mut chains).await?;
        warm(
            &*self.host,
            &self.scope,
            &mut fold,
            &mut stats,
            &mut chains,
            &forgetting,
        )
        .await?;
        fold.reopen(EVENT_GAP);
        fold.keep_opened_blobs();
        let floor = Some(fold.last_event());
        let mut writer = Writer {
            bases: BTreeMap::new(),
            buffer: Vec::new(),
            chains: Chains::default(),
            check: self.snapshot,
            collectable: BTreeSet::new(),
            fenced: Arc::new(AtomicBool::new(false)),
            floor,
            fold,
            history: std::mem::take(&mut self.history),
            next,
            previous: self.previous.take(),
            riders,
            snapshot: self.snapshot,
            state: self.state,
            stats,
            tail: self.tail,
            tail_body_max: self.tail_body_max,
            tail_plain: self.tail_plain,
            tail_row,
            tail_rows,
            tails: BTreeMap::new(),
            tried: None,
            remeasured: false,
            measured: None,
            attempts: Vec::new(),
            stamps: Stamps::new(0),
            orphans: BTreeMap::new(),
        };
        if let Some(from) = self.orphaned {
            orphan(&mut writer, &self.scope, from, next);
        }
        Ok(writer)
    }

    async fn finish(mut self) -> Result<TurnLog, StoreError> {
        let (riding, riders) = mpsc::unbounded_channel();
        let writer = self.writer(riders).await?;
        let fenced = Arc::clone(&writer.fenced);
        let Self {
            raw, scope, within, ..
        } = self;
        let queued = Arc::new(AtomicU32::new(0));
        let queue_depth_max = Arc::new(AtomicU32::new(0));
        let finished = Arc::new(AtomicU64::new(0));
        let kept_plain_bytes = Arc::clone(&writer.chains.plains.counted);
        let cached_bytes = Arc::new(AtomicUsize::new(writer.cached_bytes()));
        let host = crate::bound::counted(&raw, within, &finished);
        let loads = Arc::new(AtomicU32::new(0));
        let writing = Writing {
            cached: Arc::clone(&cached_bytes),
            deferred: false,
            loads: Arc::clone(&loads),
            grouped: false,
            host,
            limit: None,
            owing: None,
            queued: Arc::clone(&queued),
            finished: Arc::clone(&finished),
            running: false,
            max_tail: None,
            max_rows: None,
            cost_ratio: None,
            chain_bytes: None,
            ratio: SNAPSHOT_RATIO,
            retain: None,
            rows: None,
            scope: Arc::clone(&scope),
            tail_min: None,
            whole: false,
            writer,
        };
        let (letters, received) = mpsc::unbounded_channel();
        let serving: StoreFuture<'static, ()> = Box::pin(serve(writing, received));
        #[cfg(target_family = "wasm")]
        nanocode_platform::spawn_local(serving);
        Ok(TurnLog {
            cached_bytes,
            fenced,
            kept_plain_bytes,
            letters,
            loads,
            memory_budget: nanocode_sync::Atom::new(None),
            reads_released: AtomicU64::new(0),
            queued,
            queue_depth_max,
            finished,
            posted: AtomicU64::new(0),
            raw,
            riding,
            scope,
            #[cfg(not(target_family = "wasm"))]
            serving: serving.shared(),
            within,
        })
    }
}

#[derive(Clone, Copy)]
struct Measured {
    packed: usize,
    page_bytes: usize,
    pages: usize,
    plain: usize,
    rewrite: usize,
}

impl Measured {
    fn size(self, plain: usize, rewrite: usize) -> usize {
        let scaled = (plain as u128 * self.packed as u128)
            .checked_div(self.plain as u128)
            .map_or(plain, |scaled| {
                usize::try_from(scaled).unwrap_or(usize::MAX)
            });
        scaled.saturating_add(rewrite)
    }

    fn rewrite(self, pages: usize) -> usize {
        assert!(
            self.page_bytes <= self.rewrite,
            "a measured rewrite holds its index pages"
        );
        let scaled = (self.page_bytes as u128 * pages.max(self.pages) as u128)
            .checked_div(self.pages as u128)
            .map_or(self.page_bytes, |scaled| {
                usize::try_from(scaled).unwrap_or(usize::MAX)
            });
        let rewrite = (self.rewrite - self.page_bytes).saturating_add(scaled);
        assert!(
            rewrite >= self.rewrite,
            "a rewrite estimate never falls below its measurement"
        );
        rewrite
    }
}

#[derive(Clone, Copy)]
struct Trial {
    estimated: bool,
    later: usize,
    rewrite: usize,
    size: usize,
}

fn committed_bytes(buffer: &[Record]) -> Result<usize, StoreError> {
    let mut line = Vec::new();
    let mut committed = 0;
    for record in buffer {
        let held = match record {
            Record::Event { .. } | Record::Fact { .. } => true,
            Record::Stored { key, .. } => !key.contains('\n'),
            _ => false,
        };
        if held {
            crate::record::write(record, &mut line)?;
            committed += line.len() + 1;
            line.clear();
        }
    }
    Ok(committed)
}

fn inline_bytes(buffer: &[Record]) -> Result<usize, StoreError> {
    let mut line = Vec::new();
    let mut inline = 0;
    for record in buffer {
        if matches!(record, Record::Event { .. }) {
            crate::record::write(record, &mut line)?;
            inline += line.len() + 1;
            line.clear();
        }
    }
    Ok(inline)
}

impl Writer {
    fn cached_bytes(&self) -> usize {
        let bases = self
            .bases
            .iter()
            .map(|(key, base)| key.len() + base.as_ref().map_or(0, |base| base.payload.len()))
            .sum::<usize>();
        self.chains.held_bytes() + self.previous_bytes() + bases
    }

    fn walked_bytes(&self) -> usize {
        self.chains.walked_bytes() + self.previous_bytes()
    }

    fn previous_bytes(&self) -> usize {
        self.previous
            .as_ref()
            .map_or(0, |previous| previous.suffix.len())
    }

    fn estimate(
        &mut self,
        basis: Measured,
        keep: u64,
        keep_fact: u64,
    ) -> Result<Trial, StoreError> {
        let plain = measured(&self.fold, keep, keep_fact)?;
        let inline = inline_bytes(&self.buffer)?;
        let rewrite = basis.rewrite(self.fold.touched_pages());
        let size = basis.size(plain - inline.min(plain), rewrite);
        assert!(size >= rewrite, "a snapshot's size holds its rewrite");
        let committed = committed_bytes(&self.buffer)?;
        let later = basis.size(plain - committed.min(plain), rewrite);
        assert!(
            later >= rewrite,
            "a later snapshot's size holds its rewrite"
        );
        self.state = plain;
        Ok(Trial {
            estimated: true,
            later,
            rewrite,
            size,
        })
    }

    fn decide(&mut self, (ratio, cost): (usize, Option<usize>), tail: usize, trial: Trial) -> bool {
        let Trial {
            estimated,
            later,
            rewrite,
            size,
        } = trial;
        let cost = cost.filter(|_| !crate::sim::mutated(crate::sim::Mutation::SnapshotCostIgnored));
        let paid = cost.map_or(0, |cost| cost * size);
        let reopened = self.snapshot + self.tail > ratio * size && tail >= paid;
        if reopened && tail >= ratio * rewrite {
            return true;
        }
        if reopened
            && estimated
            && !self.remeasured
            && !crate::sim::mutated(crate::sim::Mutation::EstimatedDeclinesUnmeasured)
        {
            self.remeasured = true;
            assert!(
                tail < ratio * rewrite,
                "a trial measures only an estimated rewrite its tail has not paid"
            );
            return true;
        }
        let size = if crate::sim::mutated(crate::sim::Mutation::DeclineKeepsCommitSize) {
            size
        } else {
            later
        };
        let paid = cost.map_or(0, |cost| cost * size);
        let due = (ratio * size).saturating_sub(self.snapshot);
        let projected = match self.tried {
            Some((before, size_before)) if tail > before && size > size_before => {
                let gap = (tail - before) as u128;
                let grown = (ratio * (size - size_before)) as u128;
                if grown >= gap {
                    ratio * tail
                } else {
                    let reach = gap * due as u128;
                    let rise = grown * tail as u128;
                    usize::try_from(reach.saturating_sub(rise) / (gap - grown))
                        .unwrap_or(usize::MAX)
                }
            }
            _ => due,
        };
        self.tried = Some((tail, size));
        self.check = self
            .snapshot
            .max(due)
            .max(projected)
            .max(ratio * rewrite)
            .max(paid);
        assert!(
            self.check >= self.snapshot,
            "a declined snapshot keeps its check"
        );
        false
    }

    fn snapshotted(&mut self, part: Partitioned, sealing: &Sealing) {
        let Sealing {
            seq,
            rows,
            bytes,
            keep,
            keep_fact,
            written_len,
            sectioned_rows,
            ahead_rows,
            orphaned,
        } = *sealing;
        let packed = part.head;
        let rewritten = part.sections.bytes + part.index.bytes;
        self.fold.sectioned(
            part.sections.entries,
            (part.index.interiors, part.index.pages),
            (part.index.leaves, part.index.groups),
            part.index.root,
        );
        self.stats.run_fresh += part.index.run_fresh;
        self.stats.run_bytes += part.index.run_bytes as u64;
        self.stats.run_entries += part
            .index
            .run_written
            .as_ref()
            .map_or(0, |(_, held)| held.len() as u64);
        self.fold
            .runs_indexed(part.index.runs, &part.index.merged, part.index.run_written);
        self.stats.sections += sectioned_rows;
        self.stats.snapshot_bytes += rewritten as u64;
        self.fold.ending(orphaned.or_else(|| {
            Formats::writes(Layout::SegmentEnds).then_some(seq - sectioned_rows - ahead_rows)
        }));
        self.fold.seal(seq, keep);
        self.fold.seal_facts(seq, keep_fact, orphaned);
        self.fold.prune_ends();
        self.history.clear();
        self.history.extend(packed.suffix());
        self.previous = packed.trimmed().then(|| Previous {
            bytes,
            parts: rows,
            seq,
            suffix: String::from_utf8(packed.suffix().to_vec())
                .expect("turn log records encode as UTF-8"),
        });
        self.snapshot = bytes + part.rewrite;
        self.check = bytes + part.rewrite;
        nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
            histogram.nc.turnlog.snapshot_bytes = u64::try_from(bytes + part.rewrite).unwrap_or(u64::MAX),
            histogram.nc.turnlog.snapshot_plain_bytes = u64::try_from(self.state).unwrap_or(u64::MAX)
        });
        self.tail = 0;
        self.tail_body_max = 0;
        self.tail_plain = 0;
        self.tail_rows = rows - 1;
        self.tried = None;
        self.remeasured = false;
        self.stats.snapshots += 1;
        self.stats.snapshot_bytes += written_len as u64;
    }

    fn live(&self) -> Result<(), StoreError> {
        if self.fenced.load(Ordering::Acquire)
            && !crate::sim::mutated(crate::sim::Mutation::FencedServesReads)
        {
            return Err(StoreError::Fenced);
        }
        Ok(())
    }

    fn retain(&mut self, mut keep: impl FnMut(&Record) -> bool) {
        let mut at = 0;
        let mut removed = Vec::new();
        self.buffer.retain(|record| {
            let kept = keep(record);
            if !kept {
                removed.push(at);
            }
            at += 1;
            kept
        });
        for attempt in &mut self.attempts {
            let below = removed.iter().filter(|at| **at < attempt.carried).count();
            assert!(below <= attempt.carried, "an attempt carried what it lost");
            attempt.carried -= below;
        }
    }
}

struct Riding {
    host: usize,
    statements: Vec<(&'static str, Vec<String>)>,
    rode: oneshot::Sender<bool>,
}

struct Writer {
    bases: BTreeMap<String, Option<Checkpoint>>,
    buffer: Vec<Record>,
    chains: Chains,
    check: usize,
    collectable: BTreeSet<String>,
    fenced: Arc<AtomicBool>,
    floor: Option<u64>,
    fold: Fold,
    history: History,
    next: u64,
    previous: Option<Previous>,
    riders: mpsc::UnboundedReceiver<Riding>,
    snapshot: usize,
    state: usize,
    stats: Stats,
    tail: usize,
    tail_body_max: usize,
    tail_plain: usize,
    tail_row: Option<TailRow>,
    tail_rows: usize,
    tails: BTreeMap<String, u64>,
    tried: Option<(usize, usize)>,
    remeasured: bool,
    measured: Option<Measured>,
    attempts: Vec<Attempt>,
    stamps: Stamps,
    orphans: BTreeMap<u64, u64>,
}

type Job = Box<dyn for<'a> FnOnce(&'a mut Writing) -> StoreFuture<'a, ()> + Send>;

type Replied<R> = std::thread::Result<R>;

type Owed = Box<dyn FnOnce(Result<(), StoreError>) + Send>;

struct Owing {
    point: Point,
    replies: Vec<Owed>,
    closes: u32,
}

enum Kind<R> {
    Plain,
    Read,
    Grouped(fn(Replied<R>, StoreError) -> Replied<R>),
}

struct Posted<R> {
    ahead: u32,
    start: oneshot::Receiver<()>,
    replied: oneshot::Receiver<Replied<R>>,
}

fn refused<T, E: From<StoreError>>(
    answer: Replied<Result<T, E>>,
    error: StoreError,
) -> Replied<Result<T, E>> {
    match answer {
        Ok(Ok(_)) => Ok(Err(E::from(error))),
        answer => answer,
    }
}

async fn serve(mut writing: Writing, mut letters: mpsc::UnboundedReceiver<Job>) {
    while let Some(job) = next_job(&mut writing, &mut letters).await {
        writing.writer.chains.resumed();
        job(&mut writing).await;
        writing.count_cached();
    }
}

async fn next_job(
    writing: &mut Writing,
    letters: &mut mpsc::UnboundedReceiver<Job>,
) -> Option<Job> {
    loop {
        let budget = writing.writer.chains.plains.budget.clone();
        if !budget.is_bounded() {
            return letters.recv().await;
        }
        let pressed = std::pin::pin!(budget.pressure());
        if budget.is_pressed() {
            writing.writer.chains.pressed();
            writing.count_cached();
        }
        match select(std::pin::pin!(letters.recv()), pressed).await {
            Either::Left((job, _)) => return job,
            Either::Right(((), _)) => {
                writing.writer.chains.pressed();
                writing.count_cached();
            }
        }
    }
}

pub struct TurnLog {
    cached_bytes: Arc<AtomicUsize>,
    fenced: Arc<AtomicBool>,
    kept_plain_bytes: Arc<AtomicU64>,
    letters: mpsc::UnboundedSender<Job>,
    loads: Arc<AtomicU32>,
    memory_budget: nanocode_sync::Atom<Option<Budget>>,
    reads_released: AtomicU64,
    queued: Arc<AtomicU32>,
    queue_depth_max: Arc<AtomicU32>,
    finished: Arc<AtomicU64>,
    posted: AtomicU64,
    raw: Arc<dyn LogHost>,
    riding: mpsc::UnboundedSender<Riding>,
    scope: Arc<str>,
    #[cfg(not(target_family = "wasm"))]
    serving: Shared<StoreFuture<'static, ()>>,
    within: Option<Duration>,
}

pub struct Writing {
    cached: Arc<AtomicUsize>,
    deferred: bool,
    loads: Arc<AtomicU32>,
    grouped: bool,
    host: Arc<dyn LogHost>,
    limit: Option<usize>,
    owing: Option<Owing>,
    queued: Arc<AtomicU32>,
    finished: Arc<AtomicU64>,
    running: bool,
    max_tail: Option<usize>,
    max_rows: Option<usize>,
    cost_ratio: Option<usize>,
    chain_bytes: Option<usize>,
    ratio: usize,
    retain: Option<usize>,
    rows: Option<usize>,
    scope: Arc<str>,
    tail_min: Option<usize>,
    whole: bool,
    writer: Writer,
}

enum Reopened {
    Opened(TurnLog),
    Failed(StoreError),
    Moved(StoreError),
}

fn reopens_spent(reopens: u32, waited: Duration, within: Option<Duration>) -> bool {
    if crate::sim::mutated(crate::sim::Mutation::LegacyOpenUnbounded) {
        return false;
    }
    assert!(
        reopens <= LEGACY_OPEN_RETRIES,
        "a legacy open reopens at most {LEGACY_OPEN_RETRIES} times"
    );
    reopens == LEGACY_OPEN_RETRIES || within.is_some_and(|within| waited >= within)
}

fn moved_past(scope: &str, reopens: u32, waited: Duration, error: &StoreError) -> StoreError {
    let waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX);
    let ahead = reopens + 1;
    assert!(
        ahead <= LEGACY_OPEN_RETRIES + 1,
        "a refused open passed at most one snapshot per pass"
    );
    nanocode_trace::warn!(
        scope = %scope,
        ahead,
        waited_ms,
        error = %error,
        "a legacy open passed its reopen bound while the log's snapshot kept moving"
    );
    StoreError::Queued {
        ahead,
        depth: 0,
        waited_ms,
    }
}

impl TurnLog {
    pub(crate) async fn open(
        host: Arc<dyn LogHost>,
        scope: impl Into<Arc<str>>,
    ) -> Result<Self, StoreError> {
        Self::follow(host, scope).await?.finish().await
    }

    pub(crate) async fn reopening(
        host: Arc<dyn LogHost>,
        scope: impl Into<Arc<str>>,
    ) -> Result<Self, StoreError> {
        let scope = scope.into();
        let within = crate::bound::own(&*host);
        let started = nanocode_platform::now();
        let mut reopens = 0;
        loop {
            let error = match Self::reopened(&host, &scope).await? {
                Reopened::Opened(log) => return Ok(log),
                Reopened::Failed(error) => return Err(error),
                Reopened::Moved(error) => error,
            };
            let waited = nanocode_platform::elapsed(started);
            if reopens_spent(reopens, waited, within) {
                return Err(moved_past(&scope, reopens, waited, &error));
            }
            reopens += 1;
        }
    }

    async fn reopened(host: &Arc<dyn LogHost>, scope: &Arc<str>) -> Result<Reopened, StoreError> {
        let follower = Self::follow(Arc::clone(host), Arc::clone(scope)).await?;
        let loaded = follower.snapshot_row;
        let error = match follower.finish().await {
            Ok(log) => return Ok(Reopened::Opened(log)),
            Err(error) => error,
        };
        if crate::sim::mutated(crate::sim::Mutation::LegacyOpenRaceFails) {
            return Ok(Reopened::Failed(error));
        }
        let newest = host.load(scope).await?.first().map(|(seq, _)| *seq);
        if newest <= loaded {
            return Ok(Reopened::Failed(error));
        }
        assert!(
            newest > loaded,
            "a reopen of {scope} follows a snapshot past the one it loaded"
        );
        Ok(Reopened::Moved(error))
    }

    pub(crate) async fn follow(
        host: Arc<dyn LogHost>,
        scope: impl Into<Arc<str>>,
    ) -> Result<Follower, StoreError> {
        let scope = scope.into();
        let within = crate::bound::own(&*host);
        let raw = host;
        let host = crate::bound::bounded(&raw, within);
        Follower::loading(host, raw, scope, within).await
    }

    fn configure(&self, change: impl FnOnce(&mut Writing) + Send + 'static) {
        let job: Job = Box::new(move |writing| {
            change(writing);
            Box::pin(std::future::ready(()))
        });
        assert!(
            self.letters.send(job).is_ok(),
            "a turn log's writer takes letters while the log lives"
        );
    }

    #[must_use]
    pub fn snapshot_ratio(self, ratio: usize) -> Self {
        self.configure(move |writing| writing.ratio = ratio);
        self
    }

    #[must_use]
    pub fn retain_finished(self, keep: Option<usize>) -> Self {
        self.configure(move |writing| writing.retain = keep);
        self
    }

    #[must_use]
    pub fn snapshot_rows(self, rows: Option<usize>) -> Self {
        self.configure(move |writing| writing.rows = rows);
        self
    }

    #[must_use]
    pub fn snapshot_tail_min(self, min: Option<usize>) -> Self {
        assert!(
            min.is_none_or(|min| min > 0),
            "a held first snapshot waits for some tail"
        );
        self.configure(move |writing| writing.tail_min = min);
        self
    }

    #[must_use]
    pub fn max_tail_bytes(self, max: Option<usize>) -> Self {
        self.configure(move |writing| writing.max_tail = max);
        self
    }

    #[must_use]
    pub fn snapshot_cost_ratio(self, ratio: Option<usize>) -> Self {
        assert!(
            ratio.is_none_or(|ratio| ratio > 0),
            "a snapshot cost ratio weighs the tail against a snapshot"
        );
        self.configure(move |writing| writing.cost_ratio = ratio);
        self
    }

    #[must_use]
    pub fn max_tail_rows(self, max: Option<usize>) -> Self {
        assert!(
            max.is_none_or(|max| max > 1),
            "a tail bound in rows leaves room for a row past the snapshot"
        );
        self.configure(move |writing| writing.max_rows = max);
        self
    }

    #[must_use]
    pub fn chain_bytes_max(self, max: Option<usize>) -> Self {
        assert!(
            max.is_none_or(|max| max >= codec::WINDOW),
            "a linked chain restarts no sooner than its window"
        );
        self.configure(move |writing| writing.chain_bytes = max);
        self
    }

    #[must_use]
    pub fn row_limit(self, limit: Option<usize>) -> Self {
        self.configure(move |writing| writing.limit = limit);
        self
    }

    #[must_use]
    pub fn host_calls_within(mut self, within: Option<Duration>) -> Self {
        let within = within.or_else(|| crate::bound::own(&*self.raw));
        let host = crate::bound::counted(&self.raw, within, &self.finished);
        self.configure(move |writing| writing.host = host);
        self.within = within;
        self
    }

    pub fn set_memory_budget(&self, budget: Budget) {
        self.memory_budget.set(Some(budget.clone()));
        self.configure(move |writing| writing.writer.chains.budgeted(budget));
    }

    #[must_use]
    pub fn memory_budget(&self) -> Option<Budget> {
        self.memory_budget.get().as_ref().clone()
    }

    pub async fn release_reads(&self) {
        if crate::sim::mutated(crate::sim::Mutation::PlainsKeptAfterLoad) {
            return;
        }
        self.reads_released.fetch_add(1, Ordering::AcqRel);
        let posted = self.post(Kind::Read, true, |writing| {
            if writing.loads.load(Ordering::Acquire) == 0 {
                writing.writer.chains.release();
            }
            Box::pin(std::future::ready(()))
        });
        answered(self.served(posted.replied).await);
    }

    #[must_use]
    pub fn loading(&self) -> nanocode_durability_core::Loading {
        nanocode_durability_core::Loading::counted(&self.loads)
    }

    #[must_use]
    pub fn reads_released(&self) -> u64 {
        self.reads_released.load(Ordering::Acquire)
    }

    pub async fn kept_rows(&self) -> (usize, usize) {
        let posted = self.post(Kind::Read, true, |writing| {
            Box::pin(std::future::ready(writing.writer.chains.kept()))
        });
        answered(self.served(posted.replied).await)
    }

    #[must_use]
    pub fn kept_plain_bytes(&self) -> u64 {
        self.kept_plain_bytes.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn cached_bytes(&self) -> usize {
        self.cached_bytes.load(Ordering::Acquire)
    }

    pub async fn cached_rows_bytes(&self) -> usize {
        let posted = self.post(Kind::Read, true, |writing| {
            Box::pin(std::future::ready(writing.writer.walked_bytes()))
        });
        answered(self.served(posted.replied).await)
    }

    #[must_use]
    pub fn whole_checkpoints(self, whole: bool) -> Self {
        self.configure(move |writing| writing.whole = whole);
        self
    }

    #[must_use]
    pub fn scope(&self) -> &str {
        &self.scope
    }

    pub fn ride(
        &self,
        host: usize,
        statements: Vec<(&'static str, Vec<String>)>,
    ) -> oneshot::Receiver<bool> {
        let (rode, receiver) = oneshot::channel();
        if let Err(error) = self.riding.send(Riding {
            host,
            statements,
            rode,
        }) {
            let _ = error.0.rode.send(false);
        }
        receiver
    }

    #[must_use]
    pub const fn host_call_bound(&self) -> Option<Duration> {
        self.within
    }

    pub async fn answered_within<T>(
        &self,
        call: &'static str,
        answer: impl std::future::Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        match self.within {
            Some(_) if crate::sim::mutated(crate::sim::Mutation::AnswersUnbounded) => answer.await,
            Some(within) => crate::bound::within(within, call, &self.scope, answer).await,
            None => answer.await,
        }
    }

    #[track_caller]
    pub fn write<R, J>(&self, job: J) -> impl Future<Output = R>
    where
        R: Send + 'static,
        J: for<'a> FnOnce(&'a mut Writing) -> StoreFuture<'a, R> + Send + 'static,
    {
        let posted = self.post(Kind::Plain, false, job);
        async move { answered(self.served(posted.replied).await) }
    }

    #[track_caller]
    pub fn write_within<R, E, J>(&self, job: J) -> impl Future<Output = Result<R, E>>
    where
        R: Send + 'static,
        E: From<StoreError> + Send + 'static,
        J: for<'a> FnOnce(&'a mut Writing) -> StoreFuture<'a, Result<R, E>> + Send + 'static,
    {
        let bounded = self.bounded(Kind::Plain, false, job);
        async move { bounded.await? }
    }

    #[track_caller]
    pub fn append_within<R, E, J>(&self, job: J) -> impl Future<Output = Result<R, E>>
    where
        R: Send + 'static,
        E: From<StoreError> + Send + 'static,
        J: for<'a> FnOnce(&'a mut Writing) -> StoreFuture<'a, Result<R, E>> + Send + 'static,
    {
        let bounded = self.bounded(Kind::Grouped(refused::<R, E>), false, job);
        async move { bounded.await? }
    }

    #[must_use]
    pub fn queued(&self) -> u32 {
        self.queued.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn jobs(&self) -> u64 {
        self.posted.load(Ordering::Acquire)
    }

    #[track_caller]
    fn post<R, J>(&self, kind: Kind<R>, reading: bool, job: J) -> Posted<R>
    where
        R: Send + 'static,
        J: for<'a> FnOnce(&'a mut Writing) -> StoreFuture<'a, R> + Send + 'static,
    {
        let (started, start) = oneshot::channel();
        let (mut reply, replied) = oneshot::channel();
        let caller = nanocode_trace::Span::current();
        let site = std::panic::Location::caller();
        let queued = timed().then(nanocode_platform::now);
        let ahead = self.queued.fetch_add(1, Ordering::AcqRel);
        self.posted.fetch_add(1, Ordering::AcqRel);
        if !crate::sim::mutated(crate::sim::Mutation::QueueDepthUncounted) {
            self.queue_depth_max.fetch_max(ahead + 1, Ordering::AcqRel);
        }
        let letter: Job = Box::new(move |writing| {
            Box::pin(async move {
                writing.taken();
                if reply.is_closed() && !crate::sim::mutated(crate::sim::Mutation::QueueRunsDropped)
                {
                    writing.done().await;
                    writing.idled();
                    return;
                }
                let taken = queued.map(|queued| (queued, nanocode_platform::now()));
                let span = job_span(&caller, site, taken);
                let _ = started.send(());
                if matches!(kind, Kind::Plain) {
                    writing.flush().await;
                }
                writing.writer.chains.clear(reading);
                writing.grouped = matches!(kind, Kind::Grouped(_));
                let work = std::panic::AssertUnwindSafe(async { job(&mut *writing).await });
                let answer = if crate::sim::mutated(crate::sim::Mutation::AbandonRunningJob) {
                    let abandoned = Box::pin(reply.closed());
                    match select(
                        abandoned,
                        Box::pin(work.catch_unwind().instrument(span.clone())),
                    )
                    .await
                    {
                        Either::Left(_) => None,
                        Either::Right((answer, _)) => Some(answer),
                    }
                } else {
                    Some(work.catch_unwind().instrument(span.clone()).await)
                };
                writing.grouped = false;
                if writing.writer.chains.plains.budget.is_bounded() {
                    writing.writer.chains.ended();
                    writing.writer.fold.evict();
                }
                let deferred = std::mem::take(&mut writing.deferred);
                job_ran(&span, taken);
                if let Some(answer) = answer {
                    match kind {
                        Kind::Grouped(refuse) if deferred => {
                            writing.owe(Box::new(move |outcome| {
                                let answer = match outcome {
                                    Ok(()) => answer,
                                    Err(error) => refuse(answer, error),
                                };
                                drop(reply.send(answer));
                            }));
                        }
                        _ => drop(reply.send(answer)),
                    }
                }
                writing.done().await;
                writing.idled();
            })
        });
        assert!(
            self.letters.send(letter).is_ok(),
            "a turn log's writer takes letters while the log lives"
        );
        Posted {
            ahead,
            start,
            replied,
        }
    }

    async fn served<T>(&self, mut receiver: oneshot::Receiver<T>) -> T {
        self.served_mut(&mut receiver).await
    }

    #[cfg(target_family = "wasm")]
    async fn served_mut<T>(&self, receiver: &mut oneshot::Receiver<T>) -> T {
        receiver
            .await
            .unwrap_or_else(|_| panic!("a turn log's writer answers every job it takes"))
    }

    #[cfg(not(target_family = "wasm"))]
    async fn served_mut<T>(&self, receiver: &mut oneshot::Receiver<T>) -> T {
        let mut serving = self.serving.clone();
        let answer = std::future::poll_fn(|context| {
            if let std::task::Poll::Ready(answer) = std::pin::Pin::new(&mut *receiver).poll(context)
            {
                return std::task::Poll::Ready(answer);
            }
            assert!(
                std::pin::Pin::new(&mut serving).poll(context).is_pending(),
                "a turn log's writer serves while the log lives"
            );
            std::pin::Pin::new(&mut *receiver).poll(context)
        })
        .await;
        answer.unwrap_or_else(|_| panic!("a turn log's writer answers every job it takes"))
    }

    #[track_caller]
    fn bounded<R, J>(
        &self,
        kind: Kind<R>,
        reading: bool,
        job: J,
    ) -> impl Future<Output = Result<R, StoreError>>
    where
        R: Send + 'static,
        J: for<'a> FnOnce(&'a mut Writing) -> StoreFuture<'a, R> + Send + 'static,
    {
        let mut posted = self.post(kind, reading, job);
        async move {
            if let Some(within) = self.within {
                let unbounded = crate::sim::mutated(crate::sim::Mutation::HostUnbounded)
                    || (reading && crate::sim::mutated(crate::sim::Mutation::ReadsUnbounded));
                if !unbounded {
                    self.started_within(within, posted.ahead, &mut posted.start)
                        .await?;
                }
            }
            Ok(answered(self.served(posted.replied).await))
        }
    }

    async fn started_within(
        &self,
        within: Duration,
        ahead: u32,
        start: &mut oneshot::Receiver<()>,
    ) -> Result<(), StoreError> {
        let mut waited = Duration::ZERO;
        for _ in 0..=ahead {
            let seen = self.finished.load(Ordering::Acquire);
            if nanocode_platform::timeout(within, self.served_mut(start))
                .await
                .is_ok()
            {
                return Ok(());
            }
            waited += within;
            let stalled = self.finished.load(Ordering::Acquire) == seen;
            if stalled || crate::sim::mutated(crate::sim::Mutation::QueueDeadlineFixed) {
                break;
            }
        }
        Err(self.unstarted(ahead, waited))
    }

    fn unstarted(&self, ahead: u32, waited: Duration) -> StoreError {
        let depth = self.queued.load(Ordering::Acquire);
        let waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX);
        nanocode_trace::warn!(
            scope = %self.scope,
            ahead,
            depth,
            waited_ms,
            "turn log writer queue passed a job's start deadline"
        );
        if crate::sim::mutated(crate::sim::Mutation::QueuedUntyped) {
            return StoreError::Backend(format!(
                "turn log writer of {} stayed held past {waited_ms} ms",
                self.scope
            ));
        }
        StoreError::Queued {
            ahead,
            depth,
            waited_ms,
        }
    }

    pub async fn read<R>(&self, read: impl FnOnce(&Fold) -> R + Send + 'static) -> R
    where
        R: Send + 'static,
    {
        let posted = self.post(Kind::Read, true, move |writing| {
            Box::pin(std::future::ready(read(&writing.writer.fold)))
        });
        answered(self.served(posted.replied).await)
    }

    pub async fn load_owner(&self, owner: &str) -> Result<(), StoreError> {
        let owner = owner.to_owned();
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move { writing.load_owner(&owner).await })
        })
        .await?
    }

    pub async fn load_index(&self) -> Result<(), StoreError> {
        self.bounded(Kind::Plain, true, |writing| Box::pin(writing.load_index()))
            .await?
    }

    pub async fn load_all(&self) -> Result<u64, StoreError> {
        self.bounded(Kind::Plain, true, |writing| Box::pin(writing.load_all()))
            .await?
    }

    pub async fn read_owners<R>(
        &self,
        owners: &[String],
        read: impl FnOnce(&Fold) -> R + Send + 'static,
    ) -> Result<R, StoreError>
    where
        R: Send + 'static,
    {
        let owners = owners.to_vec();
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move {
                drop(writing.writer.fold.take_warmed());
                writing.warm_owners(&owners).await?;
                let value = read(&writing.writer.fold);
                let warmed = writing.writer.fold.take_warmed();
                if !crate::sim::mutated(crate::sim::Mutation::ReadKeepsWarm) {
                    writing.writer.fold.cool(&warmed);
                }
                Ok(value)
            })
        })
        .await?
    }

    pub async fn read_stored(&self, owners: &[String]) -> Result<Vec<Option<String>>, StoreError> {
        let owners = owners.to_vec();
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move { writing.read_stored(&owners).await })
        })
        .await?
    }

    pub async fn read_retired<R>(
        &self,
        read: impl FnOnce(&Fold) -> R + Send + 'static,
    ) -> Result<R, StoreError>
    where
        R: Send + 'static,
    {
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move {
                drop(writing.writer.fold.take_warmed());
                let cold = writing.writer.fold.retired_pages_cold();
                writing.warm_owners(&cold).await?;
                let value = read(&writing.writer.fold);
                let warmed = writing.writer.fold.take_warmed();
                if !crate::sim::mutated(crate::sim::Mutation::ReadKeepsWarm) {
                    writing.writer.fold.cool(&warmed);
                }
                Ok(value)
            })
        })
        .await?
    }

    pub async fn read_owner<R>(
        &self,
        owner: &str,
        read: impl FnOnce(&Fold) -> R + Send + 'static,
    ) -> Result<R, StoreError>
    where
        R: Send + 'static,
    {
        let owner = owner.to_owned();
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move {
                writing.load_owner(&owner).await?;
                Ok(read(&writing.writer.fold))
            })
        })
        .await?
    }

    pub async fn reclaim(&self) -> Result<(), StoreError> {
        self.bounded(Kind::Plain, false, |writing| Box::pin(writing.claimed()))
            .await?
    }

    pub async fn current(&self) -> Result<(), StoreError> {
        self.bounded(Kind::Plain, false, |writing| Box::pin(writing.current()))
            .await?
    }

    #[must_use]
    pub fn fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    pub async fn stats(&self) -> Stats {
        let posted = self.post(Kind::Read, true, |writing| {
            Box::pin(std::future::ready(writing.writer.stats))
        });
        let mut stats = answered(self.served(posted.replied).await);
        stats.queue_depth_max = u64::from(self.queue_depth_max.load(Ordering::Acquire));
        stats
    }

    pub async fn history<S>(
        &self,
        after: u64,
        kept: S,
        mut take: impl FnMut(&mut S, &Event) -> bool + Send + 'static,
    ) -> Result<S, StoreError>
    where
        S: Send + 'static,
    {
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move {
                let mut kept = kept;
                writing
                    .history(after, |event| take(&mut kept, event))
                    .await?;
                Ok(kept)
            })
        })
        .await?
    }

    pub async fn blobs(
        &self,
        digests: &[Digest],
    ) -> Result<BTreeMap<Digest, Box<RawValue>>, StoreError> {
        self.blobs_read(digests, FactBlobs::default()).await
    }

    pub async fn blobs_read(
        &self,
        digests: &[Digest],
        read: FactBlobs,
    ) -> Result<BTreeMap<Digest, Box<RawValue>>, StoreError> {
        let digests = digests.to_vec();
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move {
                writing.writer.live()?;
                writing.blobs_read(&digests, read).await
            })
        })
        .await?
    }

    pub async fn replayed_uncached(
        &self,
        state: &str,
        head: u64,
        bytes: u64,
    ) -> Result<(), StoreError> {
        let state = state.to_owned();
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move {
                writing.writer.live()?;
                let fold = &mut writing.writer.fold;
                if fold.next_fact().checked_sub(1) == Some(head) {
                    fold.replayed_uncached(&state, bytes);
                }
                Ok(())
            })
        })
        .await?
    }

    pub async fn cached_state(&self, state: &str) -> Result<Option<FoldSnapshot>, StoreError> {
        self.cached_of(state, Keep::Blob)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    pub async fn cached_state_read(
        &self,
        state: &str,
    ) -> Result<(Option<FoldSnapshot>, CacheRead), StoreError> {
        self.cached_of(state, Keep::Rows).await
    }

    async fn cached_of(
        &self,
        state: &str,
        keep: Keep,
    ) -> Result<(Option<FoldSnapshot>, CacheRead), StoreError> {
        let wanted = state.to_owned();
        let at = match self.read(move |fold| fold.cached_state(&wanted)).await? {
            None => return Ok((None, CacheRead::default())),
            Some(CachedFold::Inline(snapshot)) => {
                return Ok((Some(snapshot), CacheRead::default()));
            }
            Some(CachedFold::At(at)) => at,
        };
        let (blobs, cache) = self
            .bounded(Kind::Plain, true, move |writing| {
                Box::pin(async move {
                    writing.writer.live()?;
                    let mut cache = CacheRead::default();
                    let kept = matches!(keep, Keep::Rows).then_some(&mut cache);
                    let writer = &mut writing.writer;
                    let blobs = blobs(
                        &*writing.host,
                        &writing.scope,
                        (&mut writer.fold, &mut writer.stats, &mut writer.chains),
                        (&[at.blob], FactBlobs::default(), kept),
                    )
                    .await?;
                    Ok::<_, StoreError>((blobs, cache))
                })
            })
            .await??;
        let json = blobs
            .get(&at.blob)
            .ok_or(FoldError::MissingBlob { digest: at.blob })?;
        let snapshot = serde_json::from_str(json.get()).map_err(|error| {
            StoreError::Backend(format!("cached fold of {state} does not decode: {error}"))
        })?;
        Ok((Some(snapshot), cache))
    }

    pub async fn facts_from<S>(
        &self,
        after: u64,
        kept: S,
        take: impl FnMut(&mut S, u64, Option<&str>, &StoredFact) + Send + 'static,
    ) -> Result<S, StoreError>
    where
        S: Send + 'static,
    {
        self.facts_through(after, kept, take)
            .await
            .map(|(kept, _)| kept)
    }

    pub async fn facts_through<S>(
        &self,
        after: u64,
        kept: S,
        take: impl FnMut(&mut S, u64, Option<&str>, &StoredFact) + Send + 'static,
    ) -> Result<(S, u64), StoreError>
    where
        S: Send + 'static,
    {
        self.facts_read(after, kept, take)
            .await
            .map(|(kept, read)| (kept, read.head))
    }

    pub async fn facts_read<S>(
        &self,
        after: u64,
        kept: S,
        take: impl FnMut(&mut S, u64, Option<&str>, &StoredFact) + Send + 'static,
    ) -> Result<(S, FactsRead), StoreError>
    where
        S: Send + 'static,
    {
        self.facts_read_cached((after, CacheRead::default()), kept, take)
            .await
    }

    pub async fn facts_read_cached<S>(
        &self,
        (after, mut cache): (u64, CacheRead),
        mut kept: S,
        mut take: impl FnMut(&mut S, u64, Option<&str>, &StoredFact) + Send + 'static,
    ) -> Result<(S, FactsRead), StoreError>
    where
        S: Send + 'static,
    {
        let sealed = self.sealed_after(after).await?;
        let sealed_last = sealed.segments.last().map_or(0, |segment| segment.last);
        let mut scanned = Stats::default();
        let mut blobs = FactBlobs::default();
        let (through, plain) = if crate::sim::mutated(crate::sim::Mutation::FactsScanOnWriter) {
            (after, 0)
        } else {
            let host = crate::bound::bounded(&self.raw, self.within);
            sealed_facts(
                &*host,
                &self.scope,
                (&sealed, Some(&mut blobs), &mut cache),
                &mut scanned,
                (FactsSite::Load, after),
                |seq, state, fact| {
                    take(&mut kept, seq, state, fact);
                },
            )
            .await?
        };
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move {
                writing.writer.live()?;
                writing.writer.stats.pages += scanned.pages;
                writing.writer.stats.pages_unheld += scanned.pages;
                writing.writer.stats.page_rows += scanned.page_rows;
                writing
                    .facts_at(
                        (FactsSite::Load, through, Some(&mut blobs)),
                        |seq, state, fact| {
                            take(&mut kept, seq, state, fact);
                        },
                    )
                    .await?;
                let head = writing.writer.fold.next_fact() - 1;
                assert!(
                    head >= sealed_last,
                    "a fold's facts reach past every sealed one"
                );
                Ok((kept, FactsRead { head, blobs, plain }))
            })
        })
        .await?
    }

    async fn sealed_after(&self, after: u64) -> Result<Sealed, StoreError> {
        self.bounded(Kind::Plain, true, move |writing| {
            Box::pin(async move {
                drop(writing.writer.fold.take_warmed());
                let writer = &mut writing.writer;
                let sealed = Sealed::warmed(
                    &*writing.host,
                    &writing.scope,
                    (&mut writer.fold, &mut writer.stats, &mut writer.chains),
                    after,
                )
                .await;
                let warmed = writer.fold.take_warmed();
                if !crate::sim::mutated(crate::sim::Mutation::ReadKeepsWarm) {
                    writer.fold.cool(&warmed);
                }
                sealed
            })
        })
        .await?
    }
}

pub struct FactsRead {
    head: u64,
    blobs: FactBlobs,
    plain: u64,
}

impl FactsRead {
    #[must_use]
    pub const fn head(&self) -> u64 {
        self.head
    }

    #[must_use]
    pub const fn plain(&self) -> u64 {
        self.plain
    }

    #[must_use]
    pub fn into_blobs(self) -> FactBlobs {
        self.blobs
    }
}

#[derive(Clone, Copy)]
enum Keep {
    Blob,
    Rows,
}

#[derive(Default)]
pub struct CacheRead {
    held: Option<HeldSegment>,
}

struct HeldSegment {
    row: u64,
    end: u64,
    rows: Vec<(u64, String)>,
    whole: bool,
}

impl CacheRead {
    fn keep(&mut self, row: u64, end: u64, rows: &[(u64, String)], whole: bool) {
        assert!(
            self.held.is_none(),
            "a cache read keeps the rows of one segment"
        );
        assert!(row <= end, "a kept segment's rows start before its end");
        self.held = Some(HeldSegment {
            row,
            end,
            rows: rows.to_vec(),
            whole,
        });
    }

    fn holds(&self, row: u64, end: u64) -> bool {
        self.held
            .as_ref()
            .is_some_and(|held| held.whole && held.row == row && held.end == end)
    }

    fn holds_row(&self, row: u64, end: u64, seq: u64) -> bool {
        self.held.as_ref().is_some_and(|held| {
            !held.whole
                && held.row == row
                && held.end == end
                && held.rows.iter().any(|(held, _)| *held == seq)
        })
    }

    fn rows_held(&mut self, row: u64, end: u64) -> Vec<(u64, String)> {
        let partial = self
            .held
            .as_ref()
            .is_some_and(|held| !held.whole && held.row == row && held.end == end);
        if !partial || crate::sim::mutated(crate::sim::Mutation::CacheRescanned) {
            return Vec::new();
        }
        self.held.take().map_or_else(Vec::new, |held| held.rows)
    }

    fn rows_of(&mut self, row: u64, end: u64) -> Option<Vec<(u64, String)>> {
        if !self.holds(row, end) || crate::sim::mutated(crate::sim::Mutation::CacheRescanned) {
            return None;
        }
        let held = self.held.take()?;
        assert!(
            held.row == row,
            "a cache read hands back the segment it kept"
        );
        Some(held.rows)
    }
}

fn job_span(
    caller: &nanocode_trace::Span,
    site: &'static std::panic::Location<'static>,
    taken: Option<(nanocode_platform::Instant, nanocode_platform::Instant)>,
) -> nanocode_trace::Span {
    let Some((queued, taken)) = taken else {
        return nanocode_trace::Span::none();
    };
    let waited = taken.saturating_duration_since(queued);
    let job = job_site(site);
    let span = nanocode_trace::info_span!(
        target: "nanocode",
        parent: caller.id(),
        "turnlog.writer.job",
        job = job.as_str(),
        queue.ms = waited.as_secs_f64() * 1_000.0,
    );
    span.in_scope(|| {
        nanocode_trace::event!(
            target: "nc_metrics",
            nanocode_trace::Level::INFO,
            {
                histogram.nc.turnlog.writer_queue_micros =
                    u64::try_from(waited.as_micros()).unwrap_or(u64::MAX)
            }
        );
    });
    span
}

fn job_ran(
    span: &nanocode_trace::Span,
    taken: Option<(nanocode_platform::Instant, nanocode_platform::Instant)>,
) {
    let Some((_, taken)) = taken else {
        return;
    };
    let ran = nanocode_platform::now().saturating_duration_since(taken);
    span.in_scope(|| {
        nanocode_trace::event!(
            target: "nc_metrics",
            nanocode_trace::Level::INFO,
            {
                histogram.nc.turnlog.writer_job_micros =
                    u64::try_from(ran.as_micros()).unwrap_or(u64::MAX)
            }
        );
    });
}

fn answered<R>(answer: Replied<R>) -> R {
    match answer {
        Ok(output) => output,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

impl Writing {
    async fn load_index(&mut self) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        writer.live()?;
        root(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
        )
        .await?;
        let interiors = writer.fold.all_cold_interiors();
        interior_pages(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            interiors,
        )
        .await?;
        let pages = writer.fold.cold_pages();
        index_pages(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            pages,
        )
        .await?;
        run_chunks(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
        )
        .await?;
        let pages = writer.fold.all_cold_run_pages();
        run_pages(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            pages,
        )
        .await?;
        writer.fold.unshelve_all();
        Ok(())
    }

    async fn load_all(&mut self) -> Result<u64, StoreError> {
        self.load_index().await?;
        let mut cold = self.writer.fold.cold_owners();
        while !cold.is_empty() {
            self.warm_owners(&cold).await?;
            let left = self.writer.fold.cold_owners();
            if left == cold {
                return Err(StoreError::Backend(format!(
                    "turn log owners of {} stay cold after their sections load: {}",
                    self.scope,
                    left.join(", ")
                )));
            }
            cold = left;
        }
        Ok(self.writer.next)
    }

    pub async fn retired(&mut self, id: &str) -> Result<Option<crate::Retired>, StoreError> {
        let mut warmed = Vec::new();
        loop {
            let cold = self.writer.fold.retired_cold(id);
            if cold.is_empty() {
                return Ok(self.writer.fold.retired(id));
            }
            if let Some(missing) = cold.iter().find(|key| warmed.contains(*key)) {
                return Err(StoreError::Backend(format!(
                    "turn log {} lists retired run page {missing}, which it does not store",
                    self.scope
                )));
            }
            self.warm_owners(&cold).await?;
            self.writer.fold.learn_retired(&cold);
            warmed.extend(cold);
        }
    }

    async fn read_stored(&mut self, owners: &[String]) -> Result<Vec<Option<String>>, StoreError> {
        drop(self.writer.fold.take_warmed());
        let budget = self.writer.chains.plains.budget.clone();
        let Some(bytes_max) = budget.bytes_max() else {
            return self.stored_batch(owners).await;
        };
        let share = bytes_max / READS_IN_BUDGET;
        assert!(share > 0, "a memory budget holds a read");
        let batch_bytes = self.limit.map_or(share, |limit| share.min(limit as u64));
        let writer = &mut self.writer;
        writer.live()?;
        let located = locate(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            owners,
        )
        .await;
        if let Err(error) = located {
            return Err(self.moved_on(error).await);
        }
        let mut values = Vec::with_capacity(owners.len());
        let mut start = 0;
        while start < owners.len() {
            let batch = &owners[start..];
            let (taken, bytes) = batched(&self.writer.fold, batch, batch_bytes);
            let reserved = match budget.try_reserve(bytes) {
                Some(reserved) => reserved,
                None => self.batch_reserved(&budget, bytes).await,
            };
            values.extend(self.stored_batch(&batch[..taken]).await?);
            drop(reserved);
            if !crate::sim::mutated(crate::sim::Mutation::ReadRowsHeld) && !self.keeps_reads() {
                self.writer.chains.reads = Reads::default();
            }
            start += taken;
        }
        assert!(
            values.len() == owners.len(),
            "a budgeted read returns one value per owner"
        );
        if !crate::sim::mutated(crate::sim::Mutation::PlainsUnshared) {
            self.writer.chains.plains.keep_touched();
        }
        self.writer.chains.streamed = true;
        Ok(values)
    }

    fn keeps_reads(&mut self) -> bool {
        if self.loads.load(Ordering::Acquire) != 0
            && crate::sim::mutated(crate::sim::Mutation::LoadReadsDropped)
        {
            return false;
        }
        self.writer.chains.keeps_reads()
    }

    async fn batch_reserved(&mut self, budget: &Budget, bytes: u64) -> Reservation {
        self.writer.chains.plains.make_room(bytes);
        if let Some(reserved) = budget.try_reserve(bytes) {
            return reserved;
        }
        self.writer.chains.release();
        budget
            .reserve(bytes)
            .await
            .expect("a batch reserves at most the whole budget")
    }

    async fn stored_batch(&mut self, owners: &[String]) -> Result<Vec<Option<String>>, StoreError> {
        self.located(owners).await?;
        let mut values = vec![None; owners.len()];
        let mut left = (0..owners.len()).collect::<Vec<_>>();
        while !left.is_empty() {
            let wanted = left.iter().map(|at| owners[*at].clone()).collect::<Vec<_>>();
            let warmed = self.warm_some(&wanted).await?;
            let read = warmed.iter().map(|at| left[*at]).collect::<Vec<_>>();
            for (at, value) in read.iter().zip(self.stored_warmed(owners, &read)) {
                values[*at] = value;
            }
            let mut warmed = warmed.into_iter().peekable();
            left = left
                .into_iter()
                .enumerate()
                .filter(|(at, _)| warmed.next_if_eq(at).is_none())
                .map(|(_, owner)| owner)
                .collect();
        }
        Ok(values)
    }

    async fn located(&mut self, owners: &[String]) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        writer.live()?;
        let located = locate(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            owners,
        )
        .await;
        match located {
            Ok(()) => Ok(()),
            Err(error) => Err(self.moved_on(error).await),
        }
    }

    /// Warms the first of these located owners whose sections fit one load's decoded bytes, and
    /// returns how many: a batch reads and cools them before it warms the rest, so it holds one
    /// load's sections instead of every section its owners live in.
    async fn warm_some(&mut self, owners: &[String]) -> Result<Vec<usize>, StoreError> {
        let writer = &mut self.writer;
        let loaded = load_many(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            owners,
        )
        .await;
        match loaded {
            Ok(warmed) => Ok(warmed),
            Err(error) => Err(self.moved_on(error).await),
        }
    }

    /// The values of the owners at these ascending indices, which the last load warmed, cooling
    /// what it warmed.
    fn stored_warmed(&mut self, owners: &[String], read: &[usize]) -> Vec<Option<String>> {
        let warmed = self.writer.fold.take_warmed();
        let cooling = !crate::sim::mutated(crate::sim::Mutation::ReadKeepsWarm);
        let last = owners
            .iter()
            .enumerate()
            .map(|(at, owner)| (owner.as_str(), at))
            .collect::<BTreeMap<_, _>>();
        let fresh = warmed.iter().map(String::as_str).collect::<BTreeSet<_>>();
        let fold = &mut self.writer.fold;
        let mut values = Vec::with_capacity(read.len());
        for &at in read {
            let owner = &owners[at];
            values.push(fold.stored(owner).map(str::to_owned));
            if cooling && last.get(owner.as_str()) == Some(&at) && fresh.contains(owner.as_str()) {
                fold.cool(std::slice::from_ref(owner));
            }
        }
        if cooling {
            fold.cool(&warmed);
        }
        values
    }

    async fn warm_owners(&mut self, owners: &[String]) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        writer.live()?;
        let warmed = warm(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            owners,
        )
        .await;
        match warmed {
            Ok(()) => Ok(()),
            Err(error) => Err(self.moved_on(error).await),
        }
    }

    async fn moved_on(&mut self, error: StoreError) -> StoreError {
        if matches!(error, StoreError::Fenced)
            || !self.writer.attempts.is_empty()
            || crate::sim::mutated(crate::sim::Mutation::StaleReadsUnfenced)
        {
            return error;
        }
        let next = self.writer.next;
        match self.host.load(&self.scope).await {
            Ok(rows) if rows.last().is_some_and(|(seq, _)| *seq >= next) => {
                self.writer.fenced.store(true, Ordering::Release);
                StoreError::Fenced
            }
            Ok(_) | Err(_) => error,
        }
    }

    async fn history(
        &mut self,
        after: u64,
        mut take: impl FnMut(&Event) -> bool,
    ) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        writer.live()?;
        let floor = writer.fold.floor().events;
        if after < floor && !crate::sim::mutated(crate::sim::Mutation::CompactedReadsEmpty) {
            return Err(StoreError::Compacted { after, floor });
        }
        let unsealed = writer.fold.unsealed();
        let end = match unsealed {
            Some(_) => writer.next,
            None => writer.fold.segment_row(),
        };
        let mut segments = runs(
            &*self.host,
            &self.scope,
            (&mut writer.fold, &mut writer.stats, &mut writer.chains),
            (Run::Events, after.saturating_add(1), u64::MAX),
        )
        .await?
        .into_iter()
        .map(|paged| (paged.segment(), paged.end(), paged.recorded()))
        .collect::<Vec<_>>();
        segments.extend(unsealed.map(|segment| {
            (
                segment,
                writer.fold.scan_end(segment.row, end),
                writer.fold.recorded_end(segment.row),
            )
        }));
        for (segment, end, recorded) in segments {
            if !scan(
                &*self.host,
                &self.scope,
                &mut writer.stats,
                (segment, end, recorded),
                after,
                &mut take,
            )
            .await?
            {
                return Ok(());
            }
        }
        for event in writer.fold.events() {
            if event.seq > after && !take(event) {
                return Ok(());
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct FactBlobs {
    held: BTreeMap<Digest, Held>,
    taken: BTreeSet<Digest>,
}

#[derive(Clone)]
enum Held {
    Stored(nanocode_durability_core::Text),
    Body(Body),
}

impl FactBlobs {
    fn keep(&mut self, marked: &[Digest], held: &[(String, Held)]) {
        let before = self.taken.len();
        for digest in marked {
            self.taken.insert(*digest);
            if let Some((_, value)) = held.iter().find(|(key, _)| key == digest.key().as_str()) {
                self.held.insert(*digest, value.clone());
            }
        }
        assert!(
            self.taken.len() >= before,
            "a fact scan only adds the blob markers it took"
        );
        assert!(
            self.held.len() <= self.taken.len(),
            "a fact scan keeps a blob only for a marker it took"
        );
    }

    fn reused(
        &mut self,
        digest: &Digest,
        found: &mut BTreeMap<Digest, Box<RawValue>>,
        pointed: &mut BTreeMap<Digest, Body>,
    ) -> Result<bool, StoreError> {
        assert!(
            !found.contains_key(digest),
            "a blob lookup resolves each digest once"
        );
        assert!(
            !pointed.contains_key(digest),
            "a blob lookup points each digest once"
        );
        match self.held.remove(digest) {
            Some(Held::Stored(value)) if Digest::of(value.as_bytes()) == *digest => {
                let json = serde_json::from_str::<Box<RawValue>>(&value)
                    .map_err(|_| FoldError::CorruptBlob { digest: *digest })?;
                found.insert(*digest, json);
                Ok(true)
            }
            Some(Held::Body(body)) => {
                pointed.insert(*digest, body);
                Ok(true)
            }
            Some(Held::Stored(_)) | None => Ok(false),
        }
    }
}

fn marker_rows(paged: &Paged, seqs: &[u64]) -> Option<Vec<Range<u64>>> {
    if crate::sim::mutated(crate::sim::Mutation::FactRowsIgnored) {
        return None;
    }
    let rows = paged.fact_rows()?;
    let segment = paged.segment();
    let mut ranges = Vec::with_capacity(seqs.len());
    for seq in seqs {
        if *seq < segment.first || *seq > segment.last {
            return None;
        }
        let at = rows
            .partition_point(|row| row.first() <= *seq)
            .checked_sub(1)?;
        ranges.push(rows.get(at)?.range());
    }
    ranges.sort_by_key(|range| range.start);
    ranges.dedup();
    (!ranges.is_empty()).then_some(ranges)
}

async fn blob_rows(
    host: &dyn LogHost,
    scope: &str,
    sealed: &BTreeMap<u64, (Paged, Vec<Digest>)>,
    marked: &BTreeMap<u64, Vec<u64>>,
) -> Result<BTreeMap<u64, Vec<(u64, String)>>, StoreError> {
    let mut ranges = Vec::new();
    let mut owners = Vec::new();
    for (row, (paged, wanted)) in sealed {
        let Some(seqs) = marked.get(row).filter(|seqs| seqs.len() == wanted.len()) else {
            continue;
        };
        for range in marker_rows(paged, seqs).into_iter().flatten() {
            ranges.push(range);
            owners.push(*row);
        }
    }
    let mut fetched: BTreeMap<u64, Vec<(u64, String)>> = BTreeMap::new();
    if ranges.is_empty() {
        return Ok(fetched);
    }
    let answered = host.scan_ranges(scope, &ranges).await?;
    if answered.len() != ranges.len() {
        return Err(StoreError::Backend(format!(
            "turn log host answered {} of {} blob fact row ranges of {scope}",
            answered.len(),
            ranges.len()
        )));
    }
    for ((range, row), rows) in ranges.iter().zip(owners).zip(answered) {
        if rows.first().map(|(seq, _)| *seq) != Some(range.start)
            || rows.iter().any(|(seq, _)| !range.contains(seq))
        {
            return Err(StoreError::Backend(format!(
                "turn log host answered {} rows of {scope} for blob fact rows {}..{}",
                rows.len(),
                range.start,
                range.end
            )));
        }
        fetched.entry(row).or_default().extend(rows);
    }
    Ok(fetched)
}

async fn blobs(
    host: &dyn LogHost,
    scope: &str,
    (fold, stats, chains): (&mut Fold, &mut Stats, &mut Chains),
    (digests, mut read, mut kept): (&[Digest], FactBlobs, Option<&mut CacheRead>),
) -> Result<BTreeMap<Digest, Box<RawValue>>, StoreError> {
    assert!(
        kept.is_none() || digests.len() == 1,
        "a blob lookup keeps the rows of one blob's segment"
    );
    if crate::sim::mutated(crate::sim::Mutation::BlobsRescanned) {
        read.held.clear();
    }
    let mut found = BTreeMap::new();
    let mut pointed = BTreeMap::new();
    let mut ahead = BTreeMap::new();
    let mut rest = Vec::new();
    let mut reused = 0_u64;
    for digest in digests {
        if fold.blob_resident(digest) {
            found.insert(*digest, fold.blob(digest)?.to_owned());
        } else if fold.blob_released(digest)
            && crate::sim::mutated(crate::sim::Mutation::ReleasedBlobsEmpty)
        {
            let empty = RawValue::from_string("\"\"".to_owned()).expect("an empty string encodes");
            found.insert(*digest, empty);
        } else if let Some(body) = fold.blob_body(digest) {
            pointed.insert(*digest, body);
        } else if read.reused(digest, &mut found, &mut pointed)? {
            reused += 1;
        } else {
            rest.push(*digest);
        }
    }
    let located = blob_runs(host, scope, (&mut *fold, &mut *stats, &mut *chains), &rest).await?;
    let mut sealed: BTreeMap<u64, (Paged, Vec<Digest>)> = BTreeMap::new();
    for digest in &rest {
        let paged = located
            .get(digest)
            .cloned()
            .ok_or(FoldError::MissingBlob { digest: *digest })?;
        if read.taken.contains(digest) {
            crate::sim::blob_rescanned();
        }
        sealed
            .entry(paged.segment().row)
            .or_insert_with(|| (paged, Vec::new()))
            .1
            .push(*digest);
    }
    let (mut scanned, mut rows, mut plain) = (0_u64, 0_u64, 0_u64);
    let looked = digests.len() as u64;
    let marked = sealed
        .values()
        .map(|(paged, wanted)| {
            let seqs = wanted
                .iter()
                .filter_map(|digest| fold.blob_seq(digest))
                .collect::<Vec<_>>();
            (paged.segment().row, seqs)
        })
        .collect::<BTreeMap<_, _>>();
    let mut fetched = blob_rows(host, scope, &sealed, &marked).await?;
    for (paged, wanted) in sealed.into_values() {
        let segment = paged.segment();
        let end = paged.end();
        let (held, whole) = match fetched.remove(&segment.row) {
            Some(held) => (held, false),
            None => (host.scan(scope, segment.row, end).await?, true),
        };
        crate::sim::scanned(scope, &held);
        if let Some(kept) = kept.as_deref_mut() {
            kept.keep(segment.row, end, &held, whole);
        }
        if paged.fact_rows().is_some()
            && let Some(seqs) = marked.get(&segment.row)
        {
            crate::sim::fact_rows_read(scope, &held, |first, last| {
                seqs.iter().any(|seq| first <= *seq && *seq <= last)
            });
        }
        let (stored, apart) = segment_apart(held, paged.recorded());
        ahead.extend(apart);
        stats.pages += 1;
        stats.page_rows += stored.len() as u64;
        scanned += 1;
        rows += stored.len() as u64;
        let keys = wanted
            .iter()
            .map(|digest| (digest.key().as_str().to_owned(), *digest))
            .collect::<BTreeMap<_, _>>();
        each_row(stored, &mut History::default(), |row| {
            plain += row.plain.len() as u64;
            for record in row.records()? {
                match record {
                    Record::Stored { key, value } => {
                        if let Some(digest) = keys.get(&key)
                            && Digest::of(value.as_bytes()) == *digest
                        {
                            let json = serde_json::from_str::<Box<RawValue>>(&value)
                                .map_err(|_| FoldError::CorruptBlob { digest: *digest })?;
                            found.insert(*digest, json);
                        }
                    }
                    Record::Body {
                        bytes,
                        key,
                        row,
                        rows,
                    } => {
                        if let Some(digest) = keys.get(&key) {
                            pointed.insert(*digest, Body { bytes, row, rows });
                        }
                    }
                    _ => {}
                }
            }
            Ok(true)
        })?;
        if let Some(missing) = wanted
            .iter()
            .find(|digest| !found.contains_key(*digest) && !pointed.contains_key(*digest))
        {
            return Err(FoldError::MissingBlob { digest: *missing }.into());
        }
    }
    bodies(host, scope, (pointed, ahead), &mut found).await?;
    nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
        monotonic_counter.nc.turnlog.blob_lookups = 1_u64,
        monotonic_counter.nc.turnlog.blobs_wanted = looked,
        monotonic_counter.nc.turnlog.blobs_from_facts = reused,
        monotonic_counter.nc.turnlog.blob_segments_scanned = scanned,
        monotonic_counter.nc.turnlog.blob_rows_scanned = rows,
        histogram.nc.turnlog.blob_scan_plain_bytes = plain
    });
    Ok(found)
}

#[derive(Clone, Copy)]
enum FactsSite {
    Load,
    Append,
}

fn facts_scanned(site: FactsSite, scanned: u64, rows: u64, total: u64) {
    assert!(
        scanned <= total,
        "a facts read scans only the fold's segments"
    );
    assert!(
        rows >= scanned,
        "each scanned segment holds a sealed fact row"
    );
    match site {
        FactsSite::Load => {
            nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
                monotonic_counter.nc.turnlog.facts_load_segments_scanned = scanned,
                monotonic_counter.nc.turnlog.facts_load_rows_scanned = rows,
                monotonic_counter.nc.turnlog.facts_load_segments_total = total
            });
        }
        FactsSite::Append => {
            nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
                monotonic_counter.nc.turnlog.facts_append_segments_scanned = scanned,
                monotonic_counter.nc.turnlog.facts_append_rows_scanned = rows,
                monotonic_counter.nc.turnlog.facts_append_segments_total = total
            });
        }
    }
}

struct Sealed {
    segments: Vec<Segment>,
    ends: Vec<u64>,
    recorded: Vec<Option<u64>>,
    rows: Vec<Option<Vec<FactRow>>>,
    floor: u64,
}

impl Sealed {
    fn of(fold: &Fold, paged: &[Paged]) -> Self {
        Self {
            segments: paged.iter().map(Paged::segment).collect(),
            ends: paged.iter().map(Paged::end).collect(),
            recorded: paged.iter().map(Paged::recorded).collect(),
            rows: paged
                .iter()
                .map(|paged| paged.fact_rows().map(<[FactRow]>::to_vec))
                .collect(),
            floor: fold.floor().facts,
        }
    }

    fn wanted(&self, after: u64, cache: &CacheRead) -> (Vec<Range<u64>>, Vec<usize>) {
        let mut ranges = Vec::new();
        let mut owners = Vec::new();
        if crate::sim::mutated(crate::sim::Mutation::FactRowsIgnored) {
            return (ranges, owners);
        }
        let ends = self.ends.iter().copied();
        for (index, ((segment, rows), end)) in
            self.segments.iter().zip(&self.rows).zip(ends).enumerate()
        {
            let Some(rows) = rows
                .as_deref()
                .filter(|_| segment.last > after && !cache.holds(segment.row, end))
            else {
                continue;
            };
            let nexts = rows
                .iter()
                .skip(1)
                .map(|row| row.first())
                .chain([segment.last + 1]);
            for (row, next) in rows.iter().zip(nexts) {
                if next <= after + 1 {
                    continue;
                }
                if cache.holds_row(segment.row, end, row.range().start) {
                    if !crate::sim::mutated(crate::sim::Mutation::CacheRescanned) {
                        continue;
                    }
                    crate::sim::cache_rescanned();
                }
                ranges.push(row.range());
                owners.push(index);
            }
        }
        assert_eq!(
            ranges.len(),
            owners.len(),
            "each wanted fact row names its segment"
        );
        (ranges, owners)
    }

    async fn fact_rows(
        &self,
        host: &dyn LogHost,
        scope: &str,
        after: u64,
        cache: &CacheRead,
    ) -> Result<BTreeMap<usize, Vec<(u64, String)>>, StoreError> {
        let (ranges, owners) = self.wanted(after, cache);
        let mut fetched: BTreeMap<usize, Vec<(u64, String)>> = BTreeMap::new();
        if ranges.is_empty() {
            return Ok(fetched);
        }
        let answered = host.scan_ranges(scope, &ranges).await?;
        if answered.len() != ranges.len() {
            return Err(StoreError::Backend(format!(
                "turn log host answered {} of {} fact row ranges of {scope}",
                answered.len(),
                ranges.len()
            )));
        }
        for ((range, index), rows) in ranges.iter().zip(owners).zip(answered) {
            if rows.first().map(|(seq, _)| *seq) != Some(range.start)
                || rows.iter().any(|(seq, _)| !range.contains(seq))
            {
                return Err(StoreError::Backend(format!(
                    "turn log host answered {} rows of {scope} for fact rows {}..{}",
                    rows.len(),
                    range.start,
                    range.end
                )));
            }
            fetched.entry(index).or_default().extend(rows);
        }
        Ok(fetched)
    }

    async fn warmed(
        host: &dyn LogHost,
        scope: &str,
        (fold, stats, chains): (&mut Fold, &mut Stats, &mut Chains),
        after: u64,
    ) -> Result<Self, StoreError> {
        let from = after.saturating_add(1).max(fold.floor().facts);
        let paged = runs(
            host,
            scope,
            (&mut *fold, stats, chains),
            (Run::Facts, from, u64::MAX),
        )
        .await?;
        Ok(Self::of(fold, &paged))
    }
}

async fn facts_from(
    host: &dyn LogHost,
    scope: &str,
    (fold, stats, chains): (&mut Fold, &mut Stats, &mut Chains),
    (site, after, blobs): (FactsSite, u64, Option<&mut FactBlobs>),
    mut take: impl FnMut(u64, Option<&str>, &StoredFact),
) -> Result<(), StoreError> {
    let sealed =
        Sealed::warmed(host, scope, (&mut *fold, &mut *stats, &mut *chains), after).await?;
    let fold = &*fold;
    sealed_facts(
        host,
        scope,
        (&sealed, blobs, &mut CacheRead::default()),
        stats,
        (site, after),
        &mut take,
    )
    .await?;
    for (seq, state, fact) in fold.resident_facts(after) {
        take(seq, state, fact);
    }
    Ok(())
}

fn row_facts(
    row: &Row,
    (last, next): (u64, &mut u64),
    mut blobs: Option<&mut FactBlobs>,
    take: &mut impl FnMut(u64, Option<&str>, &StoredFact),
) -> Result<(), StoreError> {
    let mut marked = Vec::new();
    let mut held = Vec::new();
    for record in row.records()? {
        match record {
            Record::Fact { fact, seq, state } if seq == *next && seq <= last => {
                if let Fact::Marker(Marker::Blob { digest, .. }) = &fact {
                    marked.push(*digest);
                }
                take(seq, state.as_deref(), &fact);
                *next += 1;
            }
            Record::Stored { key, value } if blobs.is_some() => {
                held.push((key, Held::Stored(value)));
            }
            Record::Body {
                bytes,
                key,
                row,
                rows,
            } if blobs.is_some() => {
                held.push((key, Held::Body(Body { bytes, row, rows })));
            }
            _ => {}
        }
    }
    assert!(*next <= last + 1, "a row's facts stay within their segment");
    assert!(
        blobs.is_some() || held.is_empty(),
        "a fact read holds blobs only for a caller that takes them"
    );
    if let Some(blobs) = blobs.as_deref_mut() {
        blobs.keep(&marked, &held);
    }
    Ok(())
}

async fn sealed_facts(
    host: &dyn LogHost,
    scope: &str,
    (sealed, mut blobs, cache): (&Sealed, Option<&mut FactBlobs>, &mut CacheRead),
    stats: &mut Stats,
    (site, after): (FactsSite, u64),
    mut take: impl FnMut(u64, Option<&str>, &StoredFact),
) -> Result<(u64, u64), StoreError> {
    if after < sealed.floor && !crate::sim::mutated(crate::sim::Mutation::CompactedReadsEmpty) {
        return Err(StoreError::Compacted {
            after,
            floor: sealed.floor,
        });
    }
    let segments = &sealed.segments;
    let ends = sealed
        .ends
        .iter()
        .copied()
        .zip(sealed.recorded.iter().copied());
    let (mut scanned, mut rows, mut plain, mut taken) = (0_u64, 0_u64, 0_u64, 0_u64);
    let mut skipped = 0_u64;
    let mut fetched = sealed.fact_rows(host, scope, after, cache).await?;
    for (index, (segment, (end, recorded))) in segments.iter().zip(ends).enumerate() {
        if segment.last <= after {
            continue;
        }
        let (held, read) = match cache.rows_of(segment.row, end) {
            Some(held) => (held, 0),
            None => {
                let kept = cache.rows_held(segment.row, end);
                let indexed = sealed.rows.get(index).is_some_and(Option::is_some);
                match fetched.remove(&index) {
                    Some(read) => {
                        crate::sim::scanned(scope, &read);
                        crate::sim::fact_rows_read(scope, &read, |_, last| last > after);
                        (merged(kept, read), 1)
                    }
                    None if indexed && !kept.is_empty() => (kept, 0),
                    None => {
                        if cache.holds(segment.row, end) {
                            crate::sim::cache_rescanned();
                        }
                        let held = host.scan(scope, segment.row, end).await?;
                        crate::sim::scanned(scope, &held);
                        if indexed {
                            crate::sim::fact_rows_read(scope, &held, |_, last| last > after);
                        }
                        (held, 1)
                    }
                }
            }
        };
        let stored = segment_rows(held, recorded);
        stats.pages += read;
        stats.page_rows += read * stored.len() as u64;
        scanned += 1;
        rows += stored.len() as u64;
        skipped += after
            .saturating_sub(segment.first.saturating_sub(1))
            .min(segment.last - segment.first + 1);
        let mut next = segment.first.max(after + 1);
        let before = next;
        each_row(stored, &mut History::default(), |row| {
            plain += row.plain.len() as u64;
            row_facts(
                &row,
                (segment.last, &mut next),
                blobs.as_deref_mut(),
                &mut take,
            )?;
            Ok(true)
        })?;
        taken += next - before;
        if next <= segment.last {
            return Err(StoreError::Backend(format!(
                "turn log rows {}..{end} of {scope} hold sealed facts up to {} of {}..={}",
                segment.row,
                next - 1,
                segment.first,
                segment.last
            )));
        }
    }
    nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
        monotonic_counter.nc.turnlog.facts_scans = 1_u64,
        monotonic_counter.nc.turnlog.facts_taken = taken,
        monotonic_counter.nc.turnlog.facts_skipped = skipped,
        histogram.nc.turnlog.facts_scan_plain_bytes = plain
    });
    facts_scanned(site, scanned, rows, segments.len() as u64);
    crate::sim::facts_plain(plain);
    let through = segments
        .last()
        .map_or(after, |segment| segment.last.max(after));
    Ok((through, plain))
}

impl Writing {
    pub async fn blobs(
        &mut self,
        digests: &[Digest],
    ) -> Result<BTreeMap<Digest, Box<RawValue>>, StoreError> {
        self.blobs_read(digests, FactBlobs::default()).await
    }

    pub async fn blobs_read(
        &mut self,
        digests: &[Digest],
        read: FactBlobs,
    ) -> Result<BTreeMap<Digest, Box<RawValue>>, StoreError> {
        let writer = &mut self.writer;
        blobs(
            &*self.host,
            &self.scope,
            (&mut writer.fold, &mut writer.stats, &mut writer.chains),
            (digests, read, None),
        )
        .await
    }

    pub async fn facts_from(
        &mut self,
        after: u64,
        take: impl FnMut(u64, Option<&str>, &StoredFact),
    ) -> Result<(), StoreError> {
        self.facts_at((FactsSite::Append, after, None), take).await
    }

    pub async fn facts_read(
        &mut self,
        after: u64,
        take: impl FnMut(u64, Option<&str>, &StoredFact),
    ) -> Result<FactBlobs, StoreError> {
        let mut blobs = FactBlobs::default();
        self.facts_at((FactsSite::Append, after, Some(&mut blobs)), take)
            .await?;
        Ok(blobs)
    }

    async fn facts_at(
        &mut self,
        (site, after, blobs): (FactsSite, u64, Option<&mut FactBlobs>),
        take: impl FnMut(u64, Option<&str>, &StoredFact),
    ) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        facts_from(
            &*self.host,
            &self.scope,
            (&mut writer.fold, &mut writer.stats, &mut writer.chains),
            (site, after, blobs),
            take,
        )
        .await
    }

    pub fn cache_state(
        &mut self,
        state: &str,
        snapshot: &FoldSnapshot,
    ) -> Result<Vec<(u64, StoredFact)>, StoreError> {
        assert!(
            snapshot.seq < self.writer.fold.next_fact(),
            "a cached fold names a fact the log holds"
        );
        let encode = |error: serde_json::Error| {
            StoreError::NotCommitted(format!("encode the cached fold of {state}: {error}"))
        };
        let value = serde_json::value::to_raw_value(snapshot).map_err(encode)?;
        if crate::sim::mutated(crate::sim::Mutation::CacheInline) {
            self.push(Record::Host {
                key: crate::fold::cache_key(state),
                value,
            })?;
            return Ok(Vec::new());
        }
        let blob = Digest::of(value.get().as_bytes());
        let bytes = value.get().len() as u64;
        let mut appended = Vec::new();
        if self.writer.fold.values().blob(&blob).is_none() {
            self.put_blob(&blob, &value)?;
            let marker: StoredFact = Fact::Marker(Marker::Blob {
                digest: blob,
                bytes,
            });
            appended.push((self.append(marker.clone())?, marker));
        }
        let at = serde_json::value::to_raw_value(&CachedAt { blob, bytes }).map_err(encode)?;
        self.push(Record::Host {
            key: crate::fold::cache_key(state),
            value: at,
        })?;
        Ok(appended)
    }

    pub fn cache(&mut self, snapshot: &FoldSnapshot) -> Result<(), StoreError> {
        assert!(
            snapshot.seq < self.writer.fold.next_fact(),
            "a cached fold names a fact the log holds"
        );
        let value = serde_json::value::to_raw_value(snapshot)
            .map_err(|error| StoreError::NotCommitted(format!("encode a cached fold: {error}")))?;
        self.push(Record::Host {
            key: FOLD_SNAPSHOT_KEY.to_owned(),
            value,
        })
    }
}

impl Writing {
    pub fn append_owned<D: serde::Serialize>(
        &mut self,
        state: Option<&str>,
        fact: &OwnedFact<D>,
    ) -> Result<u64, FoldError> {
        let mut fresh: Vec<(Digest, &RawValue)> = Vec::new();
        let mut sealed: Vec<(Digest, &RawValue)> = Vec::new();
        let mut lent: Vec<(Digest, &RawValue)> = Vec::new();
        let lendable = match fact {
            Fact::Input(Input {
                kind: InputKind::Prompt,
                value,
                metadata,
                ..
            }) if value.get() != metadata.get() => Some(Digest::of(value.get().as_bytes())),
            Fact::Input(Input {
                kind: InputKind::Edit { .. },
                value,
                metadata,
                ..
            }) if value.get() != metadata.get()
                && !crate::sim::mutated(crate::sim::Mutation::AheadEdited) =>
            {
                Some(Digest::of(value.get().as_bytes()))
            }
            _ => None,
        };
        let named: Result<_, FoldError> = fact.try_map(
            |json| {
                if json.get().len() >= VALUE_INLINE_BYTES {
                    let digest = Digest::of(json.get().as_bytes());
                    let fold = &self.writer.fold;
                    let interned = fold.values().blob(&digest).is_some();
                    let known = interned || fresh.iter().any(|(held, _)| *held == digest);
                    if !known {
                        fresh.push((digest, &**json));
                    } else if interned && state.is_none() && !fold.blob_resident(&digest) {
                        if fold.blob_released(&digest)
                            || (lendable == Some(digest)
                                && fold.blob_body(&digest).is_some()
                                && !crate::sim::mutated(crate::sim::Mutation::AheadRewritten))
                        {
                            lent.push((digest, &**json));
                        } else {
                            sealed.push((digest, &**json));
                        }
                    }
                }
                Ok(())
            },
            |_| Ok(()),
        );
        named?;
        for (digest, json) in sealed {
            self.put_blob(&digest, json)?;
        }
        for (digest, json) in fresh {
            self.put_blob(&digest, json)?;
            let bytes = json.get().len() as u64;
            self.append(Fact::Marker(Marker::Blob { digest, bytes }))?;
        }
        let values = self.writer.fold.values();
        let stored: StoredFact = fact.try_map(
            |json| {
                if json.get().len() < VALUE_INLINE_BYTES {
                    return Ok(Value::Inline(json.clone()));
                }
                let digest = Digest::of(json.get().as_bytes());
                let blob = values
                    .blob(&digest)
                    .expect("a value past the inline bound was interned before its fact");
                Ok(Value::Blob(blob))
            },
            |decision| {
                serde_json::value::to_raw_value(decision)
                    .map_err(|error| FoldError::Encode(error.to_string()))
            },
        )?;
        for (digest, json) in lent {
            self.writer.fold.lend(digest, json.to_owned());
        }
        let appended = self.append_in(state, stored);
        self.writer.fold.unlend();
        appended
    }

    pub fn append_in(&mut self, state: Option<&str>, fact: StoredFact) -> Result<u64, FoldError> {
        let seq = self.writer.fold.next_fact();
        self.push(Record::Fact {
            fact,
            seq,
            state: state.map(str::to_owned),
        })
        .map_err(FoldError::Sink)?;
        assert_eq!(
            self.writer.fold.next_fact(),
            seq + 1,
            "an appended fact folds at once"
        );
        Ok(seq)
    }
}

impl FactSink for Writing {
    fn next(&self) -> u64 {
        self.writer.fold.next_fact()
    }

    fn put_blob(&mut self, digest: &Digest, json: &RawValue) -> Result<(), FoldError> {
        assert_eq!(
            Digest::of(json.get().as_bytes()),
            *digest,
            "a blob is put under the digest of its value"
        );
        let key = digest.key().as_str().to_owned();
        let pointed = self.writer.fold.blob_body(digest).is_some()
            && !crate::sim::mutated(crate::sim::Mutation::AheadRewritten)
            && !crate::sim::mutated(crate::sim::Mutation::AheadEdited);
        if self.writer.fold.contains(&key) || pointed {
            return Ok(());
        }
        self.push(Record::Stored {
            key,
            value: json.get().into(),
        })
        .map_err(FoldError::Sink)
    }

    fn append(&mut self, fact: StoredFact) -> Result<u64, FoldError> {
        self.append_in(None, fact)
    }
}

impl Writing {
    pub async fn held(
        &mut self,
        after: u64,
        mut take: impl FnMut(&Event) -> bool,
    ) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        writer.live()?;
        if let Some(segment) = writer.fold.unsealed()
            && !scan(
                &*self.host,
                &self.scope,
                &mut writer.stats,
                (segment, writer.next, None),
                after,
                &mut take,
            )
            .await?
        {
            return Ok(());
        }
        for event in writer.fold.events() {
            if event.seq > after && !take(event) {
                return Ok(());
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn fold(&self) -> &Fold {
        &self.writer.fold
    }

    pub async fn load_owners(&mut self, owners: &[String]) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        writer.live()?;
        warm(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            owners,
        )
        .await?;
        for owner in owners {
            writer.fold.read_owner(owner);
        }
        Ok(())
    }

    pub async fn index_owners(&mut self, owners: &[String]) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        writer.live()?;
        locate(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            owners,
        )
        .await
    }

    pub async fn load_owner(&mut self, owner: &str) -> Result<(), StoreError> {
        let writer = &mut self.writer;
        writer.live()?;
        warm_state(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            owner,
        )
        .await
    }

    #[must_use]
    pub fn buffered(&self) -> usize {
        self.writer.buffer.len()
    }

    pub fn unride(&mut self) {
        while let Ok(riding) = self.writer.riders.try_recv() {
            let _ = riding.rode.send(false);
        }
    }

    pub fn next_event(&mut self) -> u64 {
        self.writer.fold.next_event()
    }

    pub fn retire_finished(&mut self) -> usize {
        let Some(keep) = self.retain else {
            return 0;
        };
        let retired = self.writer.fold.retire(keep);
        self.writer.stats.retired += retired as u64;
        retired
    }

    pub fn collect_unreachable(&mut self, state: &str) {
        if !self.writer.collectable.contains(state) {
            self.writer.collectable.insert(state.to_owned());
        }
    }

    pub fn push(&mut self, record: Record) -> Result<(), StoreError> {
        if matches!(record, Record::Part { .. } | Record::Responded { .. }) {
            crate::Formats::writing(crate::Layout::ResponseParts)
                .map_err(|error| StoreError::NotCommitted(error.to_string()))?;
        }
        if let Record::Fact {
            fact: Fact::ModelOut(out),
            ..
        } = &record
            && out.content.is_some()
            && !crate::sim::mutated(crate::sim::Mutation::ContentRefUngated)
        {
            crate::Formats::writing(crate::Layout::ModelOutRefs)
                .map_err(|error| StoreError::NotCommitted(error.to_string()))?;
        }
        let writer = &mut self.writer;
        if let Record::Checkpoint { state, .. } = &record
            && !self.whole
            && !writer.bases.contains_key(state)
        {
            let base = writer
                .fold
                .checkpoint(state)
                .filter(|held| writer.tails.get(state) == Some(&held.revision))
                .cloned();
            writer.bases.insert(state.clone(), base);
        }
        writer.fold.apply(&record, None)?;
        if let Record::Checkpoint { state, .. } = &record {
            writer.retain(
                |buffered| !matches!(buffered, Record::Checkpoint { state: other, .. } if other == state),
            );
        }
        writer.buffer.push(record);
        Ok(())
    }

    pub fn unadmit(&mut self, turn: &str, seq: u64) {
        let writer = &mut self.writer;
        let withdrawn = writer.buffer.iter().find_map(|record| match record {
            Record::Fact {
                fact: Fact::Input(input),
                seq,
                ..
            } if input.turn == turn && matches!(input.kind, InputKind::Prompt) => Some(*seq),
            _ => None,
        });
        if let Some(from) = withdrawn {
            writer.retain(
                |record| !matches!(record, Record::Fact { seq: fact, .. } if *fact >= from),
            );
            writer.fold.withdraw_facts(from);
        }
        writer.retain(|record| match record {
            Record::Admitted { turn: admitted, .. } => admitted != turn,
            Record::Event { seq: event, .. } => *event != seq,
            _ => true,
        });
        writer.fold.unadmit(turn, seq);
    }

    pub fn unwake(&mut self, key: &str, held: Option<crate::ArmedWake>) {
        let writer = &mut self.writer;
        writer.retain(|record| match record {
            Record::Armed { key: buffered, .. }
            | Record::Disarmed { key: buffered, .. }
            | Record::Fired { key: buffered, .. }
            | Record::Heard { key: buffered, .. } => buffered != key,
            _ => true,
        });
        writer.fold.restore_wake(key, held);
    }

    #[must_use]
    pub fn floor_pending(&self) -> bool {
        self.writer.floor.is_some()
    }

    pub(crate) async fn claimed(&mut self) -> Result<(), StoreError> {
        self.writer.live()?;
        let next = self.writer.next;
        self.push(Record::Host {
            key: CLAIM.to_owned(),
            value: serde_json::value::to_raw_value(&next)
                .map_err(|error| StoreError::Backend(format!("turn log claim: {error}")))?,
        })?;
        let check = std::mem::replace(&mut self.writer.check, usize::MAX);
        let claimed = self.commit(Point::Recovery).await;
        self.writer.check = check;
        claimed.map(drop)
    }

    pub async fn current(&mut self) -> Result<(), StoreError> {
        self.writer.live()?;
        if !self.writer.attempts.is_empty() {
            return Ok(());
        }
        let ahead = self
            .host
            .scan(&self.scope, self.writer.next, crate::SCAN_END)
            .await?;
        if ahead.is_empty() {
            return Ok(());
        }
        self.writer.fenced.store(true, Ordering::Release);
        Err(StoreError::Fenced)
    }

    pub async fn secure(&mut self) -> Result<(), StoreError> {
        if self.writer.floor.is_some() {
            self.commit(Point::Floor).await?;
        }
        Ok(())
    }

    pub async fn commit(&mut self, point: Point) -> Result<u64, StoreError> {
        let answer = self.committed(point, None).await.map(|(seq, _)| seq);
        self.answer_owed(answer.as_ref().map(drop).map_err(Clone::clone));
        answer
    }

    pub async fn commit_carrying(
        &mut self,
        point: Point,
        rider: Rider<'_>,
    ) -> Result<(u64, bool), StoreError> {
        let answer = self.committed(point, Some(rider)).await;
        self.answer_owed(answer.as_ref().map(drop).map_err(Clone::clone));
        answer
    }

    pub async fn commit_grouped(&mut self, point: Point) -> Result<(), StoreError> {
        assert!(
            self.grouped,
            "only a grouped job leaves its commit to its group"
        );
        if !self.due()
            && self.writer.attempts.is_empty()
            && !crate::sim::mutated(crate::sim::Mutation::GroupCommitOff)
        {
            self.deferred = true;
            let closes = self.others();
            let owing = self.owing.get_or_insert_with(|| Owing {
                point,
                replies: Vec::new(),
                closes,
            });
            owing.point = point;
            assert!(owing.closes > 0, "an open group still has jobs to take");
            return Ok(());
        }
        self.commit(point).await.map(drop)
    }

    fn others(&self) -> u32 {
        let queued = self.queued.load(Ordering::Acquire);
        assert!(
            queued >= u32::from(self.running),
            "a running job is counted until it ends"
        );
        queued - u32::from(self.running)
    }

    fn due(&self) -> bool {
        self.others() == 0 || self.owing.as_ref().is_some_and(|owing| owing.closes == 0)
    }

    fn taken(&mut self) {
        assert!(!self.running, "a turn log's writer runs one job at a time");
        self.running = true;
        if let Some(owing) = &mut self.owing {
            assert!(
                owing.closes > 0,
                "an open group closes before it takes a job past it"
            );
            owing.closes -= 1;
        }
    }

    fn count_cached(&self) {
        let cached = if crate::sim::mutated(crate::sim::Mutation::CachesUncounted) {
            0
        } else {
            self.writer.cached_bytes()
        };
        self.cached.store(cached, Ordering::Release);
    }

    fn idled(&mut self) {
        if self.loads.load(Ordering::Acquire) == 0
            && !crate::sim::mutated(crate::sim::Mutation::DecodedKeptIdle)
        {
            self.writer.chains.idled();
        }
    }

    async fn done(&mut self) {
        assert!(self.running, "a job ends only after the writer took it");
        self.running = false;
        let before = self.queued.fetch_sub(1, Ordering::AcqRel);
        assert!(before > 0, "a turn log's writer ends only jobs it counted");
        self.finished.fetch_add(1, Ordering::AcqRel);
        if self.due() {
            self.flush().await;
        }
    }

    fn owe(&mut self, reply: Owed) {
        let owing = self
            .owing
            .as_mut()
            .expect("a deferred job's group stays open until its reply is owed");
        owing.replies.push(reply);
    }

    async fn flush(&mut self) {
        let Some(point) = self.owing.as_ref().map(|owing| owing.point) else {
            return;
        };
        let flushed = self.commit(point).await;
        assert!(
            self.owing.is_none(),
            "a flush answers every reply its group owed"
        );
        drop(flushed);
    }

    fn answer_owed(&mut self, outcome: Result<(), StoreError>) {
        let Some(owing) = self.owing.take() else {
            return;
        };
        for reply in owing.replies {
            self.writer.stats.grouped += 1;
            reply(outcome.clone());
        }
    }

    async fn committed(
        &mut self,
        point: Point,
        rider: Option<Rider<'_>>,
    ) -> Result<(u64, bool), StoreError> {
        for _ in 0..SETTLE_ROUNDS {
            match self.attempted(point, rider).await {
                Ok(Some(answer)) => return Ok(answer),
                Ok(None) => {}
                Err(error) => return Err(self.moved_on(error).await),
            }
        }
        panic!(
            "turn log {} settled an earlier append twice in one commit; a settle leaves no earlier append",
            self.scope
        )
    }

    async fn settle(&mut self, index: usize) -> Result<u64, StoreError> {
        let mut attempts = std::mem::take(&mut self.writer.attempts);
        assert!(
            index < attempts.len(),
            "a settled append is one this writer sent"
        );
        let attempt = attempts.swap_remove(index);
        drop(attempts);
        if crate::sim::mutated(crate::sim::Mutation::SettleReloadsLog) {
            self.reload(attempt.carried).await?;
            return Ok(attempt.seq);
        }
        let Attempt {
            carried,
            sent,
            seq,
            unlanded,
            ..
        } = attempt;
        let Unlanded { fold, landing } = *unlanded;
        self.writer.stats.settles += 1;
        assert_eq!(
            landing.seq, seq,
            "an append lands at the seq it was sent at"
        );
        let extended = match sent {
            Unsettled::Extended { merged, .. } => Some(merged),
            Unsettled::Appended(_) => None,
        };
        let writer = &mut self.writer;
        assert!(
            carried <= writer.buffer.len(),
            "a landed append carried records still buffered"
        );
        let pushed = writer.buffer.split_off(carried);
        let handed = writer.fold.last_event();
        writer.fold = fold;
        let landed = self.land(landing, extended);
        let writer = &mut self.writer;
        writer
            .fold
            .reopen(handed.saturating_sub(writer.fold.last_event()));
        writer.floor = Some(writer.fold.last_event());
        assert!(
            writer.fold.last_event() >= handed,
            "a settled writer hands out no event seq it handed out before"
        );
        for record in pushed {
            self.push(record)?;
        }
        Ok(landed)
    }

    async fn reload(&mut self, carried: usize) -> Result<(), StoreError> {
        let mut follower = Follower::loading(
            Arc::clone(&self.host),
            Arc::clone(&self.host),
            Arc::clone(&self.scope),
            None,
        )
        .await?;
        let (_, riders) = mpsc::unbounded_channel();
        let fresh = follower.writer(riders).await?;
        let mut old = std::mem::replace(&mut self.writer, fresh);
        assert!(
            carried <= old.buffer.len(),
            "a landed append carried records still buffered"
        );
        let writer = &mut self.writer;
        std::mem::swap(&mut writer.riders, &mut old.riders);
        writer.stamps = old.stamps;
        writer.stats = old.stats;
        writer.collectable = std::mem::take(&mut old.collectable);
        writer.fold.reopen(
            old.fold
                .last_event()
                .saturating_sub(writer.fold.last_event()),
        );
        writer.floor = Some(writer.fold.last_event());
        assert!(
            writer.fold.last_event() >= old.fold.last_event(),
            "a settled writer hands out no event seq it handed out before"
        );
        for record in old.buffer.split_off(carried) {
            self.push(record)?;
        }
        Ok(())
    }

    async fn earlier(&mut self) -> Result<Option<(u64, bool)>, StoreError> {
        if self.writer.attempts.is_empty() {
            return Ok(None);
        }
        if crate::sim::mutated(crate::sim::Mutation::RetrySkipsReadBack) {
            self.writer.attempts.clear();
            return Ok(None);
        }
        let attempts = &self.writer.attempts;
        let settled = read_back(
            &*self.host,
            &self.scope,
            &self.writer.stamps,
            attempts,
            true,
        )
        .await?;
        match settled {
            Settled::Absent => Ok(None),
            Settled::Attempt(index) => {
                let seq = self.settle(index).await?;
                assert!(
                    self.writer.attempts.is_empty(),
                    "a settled writer holds no earlier append"
                );
                Ok(self.writer.buffer.is_empty().then_some((seq, false)))
            }
            Settled::Other => {
                self.writer.fenced.store(true, Ordering::Release);
                Err(StoreError::Fenced)
            }
            Settled::Unknown => Err(unsettled(&self.scope, self.writer.next)),
        }
    }

    async fn attempted(
        &mut self,
        point: Point,
        rider: Option<Rider<'_>>,
    ) -> Result<Option<(u64, bool)>, StoreError> {
        self.writer.live()?;
        if let Some(answer) = self.earlier().await? {
            return Ok(Some(answer));
        }
        let writer = &mut self.writer;
        writer.live()?;
        if Formats::writes(Layout::PagedRoot)
            && !crate::sim::mutated(crate::sim::Mutation::RetiredInline)
            && writer.fold.paging_due(writer.state)
            && let Some(pages) = writer.fold.retired_page()?
        {
            for page in pages {
                writer.fold.apply(&page, None)?;
                writer.buffer.push(page);
            }
            while let Some(cold) = writer.fold.retired_merge() {
                if !cold.is_empty() {
                    warm(
                        &*self.host,
                        &self.scope,
                        &mut writer.fold,
                        &mut writer.stats,
                        &mut writer.chains,
                        &cold,
                    )
                    .await?;
                }
                for page in writer.fold.retired_merged()? {
                    writer.fold.apply(&page, None)?;
                    writer.buffer.push(page);
                }
            }
        }
        if Formats::writes(Layout::PagedBlobs) {
            while let Some(page) = writer.fold.blob_page() {
                writer.fold.apply(&page, None)?;
                writer.buffer.push(page);
            }
        }
        if Formats::writes(Layout::PagedRoot) {
            while let Some(page) = writer.fold.segment_page(writer.state)? {
                writer.fold.apply(&page, None)?;
                writer.buffer.push(page);
            }
        }
        let revived = writer.fold.revive(&writer.buffer);
        writer.buffer.extend(revived);
        let seq = writer.next;
        let start = seq;
        let previous = writer.fold.seq();
        let recovered = writer
            .buffer
            .iter()
            .filter_map(|record| match record {
                Record::Recovery { turn, .. } => Some(turn.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let floor = writer.floor.map(|seq| Record::Floor { seq });
        let unpaged = writer
            .buffer
            .iter()
            .filter_map(|record| match record {
                Record::Stored { key, .. } if writer.fold.waits(key) => Some(key.clone()),
                _ => None,
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        pages(
            &*self.host,
            &self.scope,
            &mut writer.fold,
            &mut writer.stats,
            &mut writer.chains,
            &unpaged,
        )
        .await?;
        let mut spare = codec::Spare::default();
        let mut ahead = Ahead::of(&writer.buffer, &writer.fold, &mut spare, self.limit)?;
        let ahead_rows = ahead.as_ref().map_or(0, Ahead::rows);
        writer.fold.point_ahead(
            ahead
                .as_ref()
                .map_or_else(BTreeMap::new, |ahead| ahead.pointers(seq)),
        );
        let mut placing = placing(
            &writer.fold,
            &writer.history,
            &writer.buffer,
            seq + ahead_rows,
            self.limit,
            self.chain_bytes,
        )?;
        let alone = Formats::writes(Layout::FactRows)
            && writer
                .buffer
                .iter()
                .any(|record| matches!(record, Record::Fact { .. }));
        let mut plain = standalone(
            commit_plain(writer, floor.as_ref(), placing.as_ref())?,
            alone,
        )?;
        let mut stream = Stream::new(&writer.history);
        let framing =
            !alone && self.rows.is_some() && recovered.is_empty() && writer.tail_row.is_some();
        let mut framed = framing.then(|| frame_plain(&plain));
        let mut body = commit_body(&mut spare, &mut stream, &plain, framed.as_deref(), alone)?;
        let keep = writer
            .buffer
            .iter()
            .find_map(|record| match record {
                Record::Event { seq, .. } => Some(*seq),
                _ => None,
            })
            .unwrap_or(u64::MAX);
        let keep_fact = writer
            .buffer
            .iter()
            .find_map(|record| match record {
                Record::Fact { seq, .. } => Some(*seq),
                _ => None,
            })
            .unwrap_or(u64::MAX);
        if writer.fold.segment_row() == 0 {
            writer.fold.start_segment(seq);
        }
        let mut snapshot = None;
        let mut dropping = Vec::new();
        let placed_rows = placing
            .as_ref()
            .map_or(0, |placing| placing.section.rows as usize);
        let orphaned = writer.orphans.keys().next().copied();
        let due = orphaned.is_some()
            || self
                .rows
                .is_some_and(|rows| writer.tail_rows + placed_rows >= rows);
        let bound = self
            .max_tail
            .is_some_and(|max| writer.tail_plain + plain.len() >= max)
            || self
                .max_rows
                .is_some_and(|max| writer.tail_rows + placed_rows + 1 >= max);
        let held = self
            .tail_min
            .is_some_and(|min| writer.tail + body.len() < min);
        let tail = writer.tail + body.len();
        let parted = !crate::sim::mutated(crate::sim::Mutation::PartsSnapshotted)
            && writer
                .buffer
                .iter()
                .any(|record| matches!(record, Record::Part { .. }));
        let trial = !parted && (due || bound || (!held && tail >= writer.check));
        let estimate = match writer.measured {
            Some(measured) if trial && !due && !bound => {
                Some(writer.estimate(measured, keep, keep_fact)?)
            }
            _ => None,
        };
        let written = match estimate {
            Some(trial) => writer.decide((self.ratio, self.cost_ratio), tail, trial),
            None => due || bound,
        };
        let declined = estimate.is_some() && !written;
        if trial && (!declined || crate::sim::mutated(crate::sim::Mutation::DeclinedTrialWarms)) {
            let forgetting = writer.fold.forgetting();
            warm(
                &*self.host,
                &self.scope,
                &mut writer.fold,
                &mut writer.stats,
                &mut writer.chains,
                &forgetting,
            )
            .await?;
            writer.fold.unshelve_all();
            let waiting = writer.fold.waiting();
            pages(
                &*self.host,
                &self.scope,
                &mut writer.fold,
                &mut writer.stats,
                &mut writer.chains,
                &waiting,
            )
            .await?;
            root(
                &*self.host,
                &self.scope,
                &mut writer.fold,
                &mut writer.stats,
                &mut writer.chains,
            )
            .await?;
            let interiors = writer.fold.unlisted_interiors();
            interior_pages(
                &*self.host,
                &self.scope,
                &mut writer.fold,
                &mut writer.stats,
                &mut writer.chains,
                interiors,
            )
            .await?;
            let unlisted = writer.fold.unlisted();
            index_pages(
                &*self.host,
                &self.scope,
                &mut writer.fold,
                &mut writer.stats,
                &mut writer.chains,
                unlisted,
            )
            .await?;
            writer.stats.collected += writer.fold.collect(&writer.collectable) as u64;
            let level = snapshot_level(due, bound);
            let limit = ahead_limit(self.limit);
            let sections = sections(&mut spare, &writer.fold, seq, level, limit, self.ratio)?;
            let mut leaves = writer.fold.recounted_leaves(&sections.entries);
            if self.retain.is_some()
                && Formats::writes(Layout::Compacted)
                && !writer.fold.runs_writing()
            {
                let (interiors, compacted) = writer.fold.compacted_index();
                interior_pages(
                    &*self.host,
                    &self.scope,
                    &mut writer.fold,
                    &mut writer.stats,
                    &mut writer.chains,
                    interiors,
                )
                .await?;
                leaves.extend(compacted);
                leaves.sort_by_key(|(first, _)| *first);
                leaves.dedup_by_key(|(first, _)| *first);
            }
            group_leaves_of(
                &*self.host,
                &self.scope,
                &mut writer.fold,
                &mut writer.stats,
                &mut writer.chains,
                leaves,
            )
            .await?;
            if writer.fold.blob_runs() {
                run_chunks(
                    &*self.host,
                    &self.scope,
                    &mut writer.fold,
                    &mut writer.stats,
                    &mut writer.chains,
                )
                .await?;
            }
            if writer.fold.runs_writing() || writer.fold.blob_runs() {
                let fresh = if writer.fold.blob_runs() {
                    writer.fold.run_fresh(&sections.entries).len()
                } else {
                    sections.entries.len() + writer.fold.unindexed_entries().len()
                };
                let merging = writer.fold.run_merge(fresh as u64);
                let (chunks, _) = writer.fold.merging_cold(&merging);
                if chunks {
                    run_chunks(
                        &*self.host,
                        &self.scope,
                        &mut writer.fold,
                        &mut writer.stats,
                        &mut writer.chains,
                    )
                    .await?;
                }
                let (_, pages) = writer.fold.merging_cold(&merging);
                run_pages(
                    &*self.host,
                    &self.scope,
                    &mut writer.fold,
                    &mut writer.stats,
                    &mut writer.chains,
                    pages,
                )
                .await?;
            }
            let index = index(&mut spare, &writer.fold, &sections, level, limit)?;
            let head = index.next + ahead_rows;
            if let Some(ahead) = &ahead {
                writer.fold.point_ahead(ahead.pointers(index.next));
            }
            for turn in &recovered {
                writer.fold.recovered_at(turn, head);
            }
            let planned = match self.retain {
                Some(_) if Formats::writes(Layout::Compacted) && !writer.fold.runs_writing() => {
                    planned(
                        &*self.host,
                        &self.scope,
                        (&mut writer.fold, &mut writer.stats, &mut writer.chains),
                        writer
                            .previous
                            .as_ref()
                            .map(|previous| previous.seq..previous.seq + previous.parts as u64),
                    )
                    .await?
                }
                _ => None,
            };
            let compacted = planned
                .as_ref()
                .map(|planned| writer.fold.compact(planned.floor.clone()));
            writer.fold.committed(head);
            writer
                .fold
                .ending(orphaned.or_else(|| Formats::writes(Layout::SegmentEnds).then_some(seq)));
            writer.fold.ending_facts(orphaned);
            let packed = packed(
                &mut spare,
                &writer.fold,
                (keep, keep_fact),
                level,
                index.root,
            );
            writer.fold.ending(None);
            writer.fold.ending_facts(None);
            writer.fold.committed(previous);
            let packed = match packed {
                Ok(packed) => packed,
                Err(error) => {
                    if let Some(compacted) = compacted {
                        writer.fold.uncompact(compacted);
                    }
                    return Err(error);
                }
            };
            writer.state = packed.plain;
            let rewrite = index.bytes - index.run_bytes
                + usize::try_from(
                    (sections.bytes as u128 * u128::from(sections.rewritten))
                        .checked_div(u128::from(sections.plain))
                        .unwrap_or(0),
                )
                .map_err(|error| {
                    StoreError::NotCommitted(format!("turn log rewrite size: {error}"))
                })?;
            let measured = Measured {
                packed: packed.packed.len(),
                page_bytes: index.page_bytes,
                pages: writer.fold.touched_pages(),
                plain: packed.plain,
                rewrite,
            };
            writer.measured = Some(measured);
            let inline = inline_bytes(&writer.buffer)?;
            let size = measured.size(packed.plain - inline.min(packed.plain), rewrite);
            let unmeasured =
                written && crate::sim::mutated(crate::sim::Mutation::EstimatedTrialWrites);
            let forced = due || bound || unmeasured;
            let write = forced
                || (!declined && {
                    let committed = committed_bytes(&writer.buffer)?;
                    let later = measured.size(packed.plain - committed.min(packed.plain), rewrite);
                    let trial = Trial {
                        estimated: false,
                        later,
                        rewrite,
                        size,
                    };
                    writer.decide((self.ratio, self.cost_ratio), tail, trial)
                });
            if write {
                snapshot = Some(Partitioned {
                    head: packed,
                    index,
                    rewrite,
                    sections,
                    seq: head,
                });
                if let Some(planned) = planned {
                    dropping = planned.dropped;
                }
            } else if let Some(compacted) = compacted {
                writer.fold.uncompact(compacted);
            }
        }
        if snapshot.is_some() {
            placing = None;
        } else if let Some(ahead) = &ahead {
            writer.fold.point_ahead(ahead.pointers(seq));
        }
        let mut boundary = None;
        if snapshot.is_none() && writer.fold.hot_bytes() > writer.state {
            writer.state = measured(&writer.fold, keep, keep_fact)?;
            if writer.fold.hot_bytes() > writer.state {
                boundary = Some(codec::pack(&mut spare, BOUNDARY, &plain, &[])?);
            }
        }
        let commit_len = boundary.as_ref().map_or(body.len(), String::len);
        if snapshot.is_none()
            && placing
                .as_ref()
                .is_some_and(|placing| placing.overflows(commit_len, self.limit))
        {
            placing = placing_apart(
                &mut spare,
                &writer.fold,
                &writer.buffer,
                seq + ahead_rows,
                self.limit,
            )?;
            assert!(
                placing
                    .as_ref()
                    .is_some_and(|placing| placing.link.is_none()),
                "an overflowing placing goes ahead apart from its chain"
            );
            plain = standalone(
                commit_plain(writer, floor.as_ref(), placing.as_ref())?,
                alone,
            )?;
            stream = Stream::new(&writer.history);
            framed = framing.then(|| frame_plain(&plain));
            body = commit_body(&mut spare, &mut stream, &plain, framed.as_deref(), alone)?;
            if boundary.is_some() {
                boundary = Some(codec::pack(&mut spare, BOUNDARY, &plain, &[])?);
            }
        }
        let placed_ahead = placing
            .as_ref()
            .filter(|placing| placing.link.is_none())
            .map_or(0, |placing| placing.section.rows);
        let seq = snapshot.as_ref().map_or_else(
            || seq + ahead_rows + placing.as_ref().map_or(0, |placing| placing.section.rows),
            |part| part.seq,
        );
        let past = if snapshot.is_some() {
            seq
        } else {
            start + ahead_rows + placed_ahead
        };
        let blob_row = if snapshot.is_some() {
            seq - ahead_rows
        } else {
            start
        };
        let body_len = body.len();
        let written = match (&mut snapshot, &mut boundary) {
            (Some(part), _) => std::mem::take(&mut part.head.packed),
            (None, Some(boundary)) => std::mem::take(boundary),
            (None, None) => std::mem::take(&mut body),
        };
        let written_len = written.len();
        let op = writer.stamps.op();
        let written = if snapshot.is_some() {
            written
        } else {
            writer.stamps.row(op, written)
        };
        let buffered = writer.buffer.len();
        let stored = stored(seq, written, self.limit)?;
        let bytes = stored.iter().map(|(_, body)| body.len()).sum::<usize>();
        let archived = match (&snapshot, &writer.previous) {
            (Some(_), Some(previous)) => previous
                .archive(&mut spare, self.limit)?
                .map(|rows| (rows, previous.seq, previous.parts)),
            _ => None,
        };
        let extension = match (&snapshot, &boundary, &writer.tail_row) {
            (None, None, Some(tail))
                if self.rows.is_some()
                    && !alone
                    && placing.is_none()
                    && ahead_rows == 0
                    && recovered.is_empty()
                    && stored.len() == 1
                    && codec::extensible(&stored[0].1)
                    && self
                        .limit
                        .is_none_or(|limit| tail.bytes - SEAL + body_len - 1 <= limit) =>
            {
                Some((
                    Extension {
                        cut: SEAL,
                        row: tail.seq,
                        seq,
                        tail: &stored[0].1[1..],
                    },
                    tail.bytes - SEAL + body_len - 1,
                ))
            }
            _ => None,
        };
        let (extension, merged) = extension.unzip();
        if snapshot.is_some() || extension.is_some() || matches!(point, Point::Finish) {
            writer.chains.release();
        }
        let (sectioned, superseded) = match &mut snapshot {
            Some(part) => {
                let mut rows = std::mem::take(&mut part.sections.rows);
                rows.append(&mut part.index.rows);
                let mut superseded = std::mem::take(&mut part.index.superseded);
                superseded.append(&mut dropping);
                superseded.sort_by_key(|range| range.start);
                (rows, superseded)
            }
            None => (
                placing
                    .as_mut()
                    .map_or_else(Vec::new, |placing| std::mem::take(&mut placing.rows)),
                Vec::new(),
            ),
        };
        let sectioned_rows = sectioned.len() as u64;
        let sectioned_bytes = sectioned
            .iter()
            .map(|(_, body)| body.len() as u64)
            .sum::<u64>();
        let ahead_sections =
            (snapshot.is_some() && ahead_limit(None).is_some()) || placed_ahead > 0;
        let (sectioned, mut written_ahead) = if ahead_sections {
            (Vec::new(), sectioned)
        } else {
            (sectioned, Vec::new())
        };
        if let Some(ahead) = ahead.take() {
            let blobs = ahead.written(blob_row);
            written_ahead = if snapshot.is_some() {
                written_ahead.into_iter().chain(blobs).collect()
            } else {
                blobs.into_iter().chain(written_ahead).collect()
            };
        }
        assert!(
            written_ahead.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "rows written ahead go in seq order"
        );
        let appended = if sectioned.is_empty() {
            Cow::Borrowed(stored.as_slice())
        } else {
            Cow::Owned(
                sectioned
                    .into_iter()
                    .chain(stored.iter().cloned())
                    .collect::<Vec<_>>(),
            )
        };
        let (kept, dropped) = match &archived {
            Some((rows, from, parts)) => (
                rows.as_slice(),
                from + rows.len() as u64..from + *parts as u64,
            ),
            None => (&[][..], 0..0),
        };
        let compaction = Compaction {
            archived: kept,
            dropped,
            superseded: &superseded,
        };
        let landing = Landing {
            seq,
            point,
            rows: stored.len(),
            extensible: !alone
                && recovered.is_empty()
                && stored.len() == 1
                && codec::extensible(&stored[0].1),
            bytes,
            body_len,
            boundary: boundary.is_some(),
            placing,
            sectioned_rows,
            sectioned_bytes,
            tails: writer
                .buffer
                .iter()
                .filter_map(|record| match record {
                    Record::Checkpoint {
                        revision, state, ..
                    } => Some((state.clone(), *revision)),
                    _ => None,
                })
                .collect(),
            recovered,
            plain,
            framed,
            records: (!alone).then(|| stream.state()),
            alone,
            keep,
            keep_fact,
            written_len,
            orphaned: snapshot.as_ref().and(orphaned),
            snapshot,
            ahead_rows,
            ahead_from: written_ahead.first().map(|(row, _)| *row),
        };
        let ahead_from = landing.ahead_from;
        self.written_ahead(&written_ahead, past).await?;
        drop(written_ahead);
        crate::sim::appended(
            appended
                .iter()
                .chain(kept)
                .map(|(_, body)| body.len())
                .sum(),
        );
        let mut riding = Vec::new();
        while let Ok(ride) = self.writer.riders.try_recv() {
            riding.push(ride);
        }
        let host = rider
            .map(|rider| rider.host)
            .or_else(|| riding.first().map(|ride| ride.host));
        let (riding, apart): (Vec<_>, Vec<_>) =
            riding.into_iter().partition(|ride| Some(ride.host) == host);
        for ride in apart {
            let _ = ride.rode.send(false);
        }
        let (held, rodes): (Vec<_>, Vec<_>) = riding
            .into_iter()
            .map(|ride| (ride.statements, ride.rode))
            .unzip();
        let mut statements = rider.map_or_else(Vec::new, |rider| rider.statements.to_vec());
        statements.extend(held.iter().flatten().map(|(sql, params)| SqlStatement {
            sql,
            params: params.iter().map(String::as_str).collect(),
        }));
        let explicit = rider.is_some();
        let rider = host.map(|host| Rider {
            host,
            statements: &statements,
        });
        let answer = |rodes: Vec<oneshot::Sender<bool>>, rode: bool| {
            for sender in rodes {
                let _ = sender.send(rode);
            }
        };
        let host = Arc::clone(&self.host);
        let scope = Arc::clone(&self.scope);
        let (rodes, carried, extended, done) = {
            let carrying = rider.and_then(|rider| {
                let write = match extension {
                    Some(extension) => Write::Extend(extension),
                    None => Write::Append {
                        rows: &appended,
                        compaction: compaction.clone(),
                    },
                };
                host.carry(&scope, write, rider)
            });
            let carried = carrying.is_some();
            let (rodes, extended, done) = match carrying {
                Some(carrying) => (rodes, extension.and(merged), carrying.await),
                None => {
                    answer(rodes, false);
                    let extending = extension.and_then(|extension| host.extend(&scope, extension));
                    let extended = extending.is_some().then_some(merged).flatten();
                    let done = match extending {
                        Some(extending) => extending.await,
                        None if archived.is_some() || !superseded.is_empty() => {
                            host.append_compacting(&scope, &appended, compaction).await
                        }
                        None => host.append(&scope, &appended).await,
                    };
                    (Vec::new(), extended, done)
                }
            };
            let done = done.map_err(|error| {
                let written = match extension.zip(extended) {
                    Some((extension, merged)) => Written::Extended(extension, merged),
                    None => Written::Appended(&appended[..]),
                };
                (Unsettled::of(&written), error)
            });
            (rodes, carried, extended, done)
        };
        drop(appended);
        drop(statements);
        drop(held);
        let (sent, error) = match done {
            Ok(()) => {
                self.writer.attempts.clear();
                answer(rodes, true);
                let seq = self.land(landing, extended);
                return Ok(Some((seq, carried && explicit)));
            }
            Err(unsettled) => unsettled,
        };
        if let Some(from) = ahead_from
            && !crate::sim::mutated(crate::sim::Mutation::AheadUnskipped)
        {
            self.writer.next = past;
            orphan(&mut self.writer, &self.scope, from, past);
        }
        let fold = self.writer.fold.clone();
        self.writer.attempts.push(Attempt {
            op,
            seq,
            sent,
            carried: buffered,
            unlanded: Box::new(Unlanded { fold, landing }),
        });
        let current = self.writer.attempts.len() - 1;
        let landed = self.landed(error).await;
        answer(rodes, matches!(landed, Ok(index) if index == current));
        let index = landed?;
        let seq = self.settle(index).await?;
        Ok(self
            .writer
            .buffer
            .is_empty()
            .then_some((seq, index == current && carried && explicit)))
    }

    async fn written_ahead(&mut self, rows: &[(u64, String)], past: u64) -> Result<(), StoreError> {
        if rows.is_empty() {
            return Ok(());
        }
        assert!(
            rows.last().is_some_and(|(seq, _)| *seq < past),
            "rows written ahead precede the row they lead to"
        );
        self.writer.tail_row = None;
        if let Err(error) = write_ahead(&*self.host, &self.scope, rows).await {
            if !crate::sim::mutated(crate::sim::Mutation::AheadUnskipped) {
                self.writer.next = past;
                orphan(&mut self.writer, &self.scope, rows[0].0, past);
            }
            if matches!(error, StoreError::Fenced) {
                self.writer.fenced.store(true, Ordering::Release);
            }
            return Err(error);
        }
        let writer = &mut self.writer;
        if crate::sim::mutated(crate::sim::Mutation::AheadLandedEarly) {
            let landed = writer.fold.land_ahead();
            for record in &mut writer.buffer {
                if let Record::Stored { key, .. } = record
                    && let Some(body) = landed.get(key)
                {
                    *record = body.record(key);
                }
            }
        }
        writer.tail_rows += rows.len();
        Ok(())
    }

    fn land(&mut self, landing: Landing, extended: Option<usize>) -> u64 {
        let Landing {
            seq,
            point,
            rows,
            extensible,
            bytes,
            body_len,
            boundary,
            placing,
            sectioned_rows,
            sectioned_bytes,
            tails,
            recovered,
            plain,
            framed,
            records,
            alone,
            keep,
            keep_fact,
            written_len,
            snapshot,
            ahead_rows,
            ahead_from,
            orphaned,
        } = landing;
        if let Some(from) = ahead_from {
            crate::sim::unorphaned(&self.scope, from);
        }
        let writer = &mut self.writer;
        if let Some(from) = ahead_from {
            writer.orphans.remove(&from);
        }
        writer.orphans.retain(|start, _| *start > seq);
        let landed = writer.fold.land_ahead();
        assert!(
            landed.is_empty() || !crate::sim::mutated(crate::sim::Mutation::AheadLandedEarly),
            "blobs landed early leave nothing to land with their commit"
        );
        writer.tail_row = match (extended, &snapshot) {
            (Some(merged), _) => Some(TailRow { bytes: merged, seq }),
            (None, None) if !boundary && extensible => Some(TailRow { bytes, seq }),
            _ => None,
        };
        writer.next = seq + rows as u64;
        writer.fold.committed(seq);
        if let Some(placing) = &placing {
            let chain = placing.link.as_ref().map(|link| link.keyframe);
            writer.fold.place(placing.section, &placing.owners, chain);
            if let Some(link) = &placing.link {
                writer
                    .history
                    .link_tail(link.keyframe, &link.tail, link.plain_bytes);
                writer
                    .history
                    .resume_chain(link.keyframe, link.state.clone());
                writer.tail_rows += sectioned_rows as usize;
            }
            writer.stats.sections += sectioned_rows;
            writer.stats.placed_bytes += sectioned_bytes;
        }
        for turn in &recovered {
            writer.fold.recovered_at(turn, seq);
        }
        if snapshot.is_some() {
            writer.tails.clear();
        } else {
            writer.tails.extend(tails);
        }
        writer.bases.clear();
        writer.buffer.clear();
        writer.floor = None;
        if let Some(keep) = self.retain {
            writer.stats.retired += writer.fold.retire(keep) as u64;
        }
        writer.stats.parts += rows as u64 - 1;
        writer.stats.plain_bytes += plain.len() as u64;
        let snapshotted = snapshot.is_some();
        match snapshot {
            Some(part) => {
                let sealing = Sealing {
                    seq,
                    rows,
                    bytes,
                    keep,
                    keep_fact,
                    written_len,
                    sectioned_rows,
                    ahead_rows,
                    orphaned,
                };
                let due = writer.snapshot.max(self.ratio * (bytes + part.rewrite));
                crate::sim::snapshot_ended(writer.tail, due + writer.tail_body_max);
                writer.snapshotted(part, &sealing);
                if let Some(first) = writer.fold.resident_first() {
                    fact_row_landed(&self.scope, &mut writer.fold, (seq, rows, first), true);
                }
            }
            None => {
                let added = if extended.is_some() {
                    body_len - 1 - SEAL
                } else {
                    bytes
                };
                if boundary {
                    writer.fold.seal(seq, keep);
                    writer.history.clear();
                    writer.stats.boundaries += 1;
                    writer.history.extend(&plain);
                } else if let Some(records) = records {
                    writer.history.extend(framed.as_deref().unwrap_or(&plain));
                    writer.history.resume_records(records);
                } else {
                    assert!(alone, "only a standalone row leaves no compressed stream");
                    writer.history.extend(&plain);
                }
                if keep_fact != u64::MAX {
                    let standalone = extended.is_none() && (alone || boundary);
                    fact_row_landed(
                        &self.scope,
                        &mut writer.fold,
                        (seq, rows, keep_fact),
                        standalone,
                    );
                }
                writer.tail += added;
                writer.tail_body_max = writer.tail_body_max.max(added);
                writer.tail_plain += plain.len();
                writer.tail_rows += rows;
                writer.stats.row_bytes += added as u64;
            }
        }
        if snapshotted || !crate::sim::mutated(crate::sim::Mutation::ResidentUntilSnapshot) {
            writer.fold.evict();
            writer.fold.release_blobs(writer.next);
        }
        writer.fold.release();
        writer.stats.landed(point);
        seq
    }

    async fn landed(&mut self, error: StoreError) -> Result<usize, StoreError> {
        let fenced = matches!(error, StoreError::Fenced);
        let unknown = self.writer.attempts.len() > 1;
        let settled = read_back(
            &*self.host,
            &self.scope,
            &self.writer.stamps,
            &self.writer.attempts,
            unknown,
        )
        .await;
        match settled {
            Ok(Settled::Attempt(index)) => Ok(index),
            Ok(Settled::Other) => {
                self.writer.attempts.clear();
                self.writer.fenced.store(true, Ordering::Release);
                Err(StoreError::Fenced)
            }
            Ok(Settled::Absent) if fenced => {
                self.writer.attempts.clear();
                self.writer.fenced.store(true, Ordering::Release);
                Err(error)
            }
            Ok(Settled::Unknown) => Err(unsettled(&self.scope, self.writer.next)),
            Ok(Settled::Absent) | Err(_) => Err(error),
        }
    }
}

#[cfg(test)]
mod level_tests {
    use super::{codec, snapshot_level};

    #[test]
    fn a_snapshot_the_tail_bound_forces_packs_at_the_default_level() {
        assert_eq!(snapshot_level(false, true), codec::DEFAULT_LEVEL);
        assert_eq!(snapshot_level(true, true), codec::DEFAULT_LEVEL);
        assert_eq!(snapshot_level(false, false), codec::DEFAULT_LEVEL);
        assert_eq!(snapshot_level(true, false), codec::FAST_LEVEL);
    }
}
