use std::{collections::BTreeSet, sync::Arc};

use nanocode_sync::{OrdMap, Vector};
use serde::{Deserialize, Serialize};

use super::{
    sim::{self, Mutation},
    state::{FinishedFilter, Legacy, Paged, Probing, invalid},
};
use crate::durability::StoreError;

pub(crate) const PAGE_KEY: &str = "$thread_finished";
const KEY_BYTES: usize = 16;
const ID_PREFIX: char = 'i';
const TAG_PREFIX: char = 't';

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Key {
    Id(u128),
    Tag(u128),
}

impl Key {
    pub(crate) fn id(id: &str) -> Self {
        let digest = nanocode_digest::blake3(id.as_bytes());
        let bytes: [u8; KEY_BYTES] = digest
            .as_bytes()
            .get(..KEY_BYTES)
            .and_then(|head| head.try_into().ok())
            .expect("a digest holds a key's bytes");
        Self::Id(u128::from_le_bytes(bytes))
    }

    const fn value(self) -> u128 {
        match self {
            Self::Id(value) | Self::Tag(value) => value,
        }
    }

    const fn halves(self) -> (u64, u64) {
        let value = self.value();
        (value as u64, (value >> 64) as u64)
    }

    fn named(self) -> String {
        let prefix = match self {
            Self::Id(_) => ID_PREFIX,
            Self::Tag(_) => TAG_PREFIX,
        };
        format!("{prefix}{:032x}", self.value())
    }

    fn parse(name: &str) -> Result<Self, StoreError> {
        let mut chars = name.chars();
        let prefix = chars.next();
        let value = u128::from_str_radix(chars.as_str(), 16)
            .map_err(|error| invalid(format!("moved turn key {name}: {error}")))?;
        match prefix {
            Some(ID_PREFIX) => Ok(Self::Id(value)),
            Some(TAG_PREFIX) => Ok(Self::Tag(value)),
            _ => Err(invalid(format!("moved turn key {name} names no kind"))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    key: Key,
    from: u64,
    to: u64,
}

impl Span {
    pub(crate) fn new(key: Key, from: u64, to: u64) -> Self {
        assert!(from <= to, "a moved turn's rows end after they start");
        assert!(to > 0, "a moved turn lies below a row");
        Self { key, from, to }
    }

    pub(crate) fn probing(self, id: &str, legacy: Option<Legacy>) -> Probing {
        if self.from < self.to {
            return Probing {
                request_id: id.to_owned(),
                from: self.from,
                to: self.to,
                legacy: None,
                paged: None,
            };
        }
        assert!(
            legacy.is_some(),
            "a turn moved inside the old writer's log belongs to an adopted thread"
        );
        Probing {
            request_id: id.to_owned(),
            from: self.from,
            to: self.to,
            legacy,
            paged: None,
        }
    }

    pub(crate) const fn from(self) -> u64 {
        self.from
    }

    pub(crate) fn listed(self) -> (String, u64, u64) {
        (self.key.named(), self.from, self.to)
    }

    pub(crate) fn parsed(listed: &(String, u64, u64)) -> Result<Self, StoreError> {
        let (name, from, to) = listed;
        if from > to || *to == 0 {
            return Err(invalid(format!(
                "moved turn {name} spans rows {from}..{to}"
            )));
        }
        Ok(Self::new(Key::parse(name)?, *from, *to))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Page {
    pub(crate) first: u64,
    pub(crate) spans: Vec<(String, u64, u64)>,
}

impl Page {
    pub(crate) fn latest(
        &self,
        id: Key,
        tag: Option<Key>,
    ) -> Result<Option<(u64, Span)>, StoreError> {
        let mut found = None;
        for (at, listed) in (self.first..).zip(&self.spans) {
            let span = Span::parsed(listed)?;
            if span.key == id || Some(span.key) == tag {
                found = Some((at, span));
            }
        }
        Ok(found)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sealed {
    pub(crate) row: u64,
    pub(crate) first: u64,
}

const GROUP_BITS: u32 = 7;
const MORE: u8 = 1 << GROUP_BITS;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Seals {
    bytes: Vector<u8>,
    count: usize,
    last: Option<Sealed>,
}

impl Seals {
    fn push(&mut self, sealed: Sealed) {
        let before = self.last.unwrap_or(Sealed { row: 0, first: 0 });
        assert!(
            sealed.row >= before.row && sealed.first >= before.first,
            "sealed pages follow one another"
        );
        for mut value in [sealed.row - before.row, sealed.first - before.first] {
            loop {
                let low = (value % u64::from(MORE)) as u8;
                value >>= GROUP_BITS;
                if value == 0 {
                    self.bytes.push_back(low);
                    break;
                }
                self.bytes.push_back(low | MORE);
            }
        }
        self.last = Some(sealed);
        self.count += 1;
    }

    fn value(&self, at: &mut usize) -> u64 {
        let mut value = 0_u64;
        let mut shift = 0;
        loop {
            let byte = *self
                .bytes
                .get(*at)
                .expect("a sealed page's delta lies in the packed bytes");
            *at += 1;
            value |= u64::from(byte & !MORE) << shift;
            if byte & MORE == 0 {
                return value;
            }
            shift += GROUP_BITS;
        }
    }

    fn read(&self, at: usize, before: Sealed) -> Option<(Sealed, usize)> {
        if at >= self.bytes.len() {
            return None;
        }
        let mut next = at;
        let row = before.row + self.value(&mut next);
        let first = before.first + self.value(&mut next);
        Some((Sealed { row, first }, next))
    }

    fn iter(&self) -> impl Iterator<Item = Sealed> + '_ {
        let mut at = 0;
        let mut before = Sealed { row: 0, first: 0 };
        std::iter::from_fn(move || {
            let (sealed, next) = self.read(at, before)?;
            at = next;
            before = sealed;
            Some(sealed)
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Filter {
    hashes: u32,
    turns: u64,
    bits: Arc<Vec<u8>>,
}

impl Filter {
    fn new(geometry: FinishedFilter) -> Self {
        assert!(
            geometry.bytes > 0,
            "a finished turn filter holds at least one byte"
        );
        assert!(
            geometry.hashes > 0,
            "a finished turn filter sets at least one bit per turn"
        );
        Self {
            hashes: geometry.hashes,
            turns: 0,
            bits: Arc::new(vec![0; geometry.bytes]),
        }
    }

    pub(crate) fn of(hashes: u32, turns: u64, bits: Vec<u8>) -> Self {
        assert!(!bits.is_empty(), "a decoded filter holds its bytes");
        assert!(hashes > 0, "a decoded filter sets bits for every turn");
        Self {
            hashes,
            turns,
            bits: Arc::new(bits),
        }
    }

    fn positions(&self, key: Key) -> impl Iterator<Item = (usize, u8)> + use<> {
        let (low, high) = key.halves();
        let high = high | 1;
        let bits = self.bits.len() as u64 * 8;
        (0..u64::from(self.hashes)).map(move |at| {
            let bit = low.wrapping_add(at.wrapping_mul(high)) % bits;
            ((bit / 8) as usize, 1_u8 << (bit % 8))
        })
    }

    fn may_hold(&self, key: Key) -> bool {
        self.positions(key)
            .all(|(byte, mask)| self.bits.get(byte).is_some_and(|held| held & mask != 0))
    }

    fn insert(&mut self, key: Key) {
        let positions: Vec<(usize, u8)> = self.positions(key).collect();
        let bits = Arc::make_mut(&mut self.bits);
        for (byte, mask) in positions {
            let held = bits
                .get_mut(byte)
                .expect("a filter position lies in its bytes");
            *held |= mask;
        }
        self.turns += 1;
        assert!(self.may_hold(key), "a filter holds every turn it took");
    }

    pub(crate) const fn hashes(&self) -> u32 {
        self.hashes
    }

    pub(crate) const fn turns(&self) -> u64 {
        self.turns
    }

    pub(crate) fn bits(&self) -> &[u8] {
        &self.bits
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Fixed {
    filter: Filter,
    below: u64,
}

impl Fixed {
    pub(crate) const fn of(filter: Filter, below: u64) -> Self {
        Self { filter, below }
    }

    pub(crate) const fn filter(&self) -> &Filter {
        &self.filter
    }

    pub(crate) const fn below(&self) -> u64 {
        self.below
    }

    fn holds(&self, id: Key, tag: Option<Key>) -> bool {
        self.filter.may_hold(id) || tag.is_some_and(|tag| self.filter.may_hold(tag))
    }
}

enum Located {
    Open(Span),
    Paged(BTreeSet<u64>),
    Absent,
}

#[derive(Clone, Debug)]
struct Index {
    geometry: FinishedFilter,
    capacity: u64,
    pages: Vector<Filter>,
    sealed: Seals,
    open: Vector<Span>,
    latest: OrdMap<Key, u64>,
    first: u64,
    spilled: u64,
    dropped: usize,
    cursor: usize,
    behind: Sealed,
    below: u64,
}

impl Index {
    fn new(geometry: FinishedFilter) -> Self {
        Self {
            geometry,
            capacity: geometry.turns_per_page(),
            pages: Vector::new(),
            sealed: Seals::default(),
            open: Vector::new(),
            latest: OrdMap::new(),
            first: 0,
            spilled: 0,
            dropped: 0,
            cursor: 0,
            behind: Sealed { row: 0, first: 0 },
            below: 0,
        }
    }

    const fn count(&self) -> u64 {
        self.first + self.open.len() as u64
    }

    fn push(&mut self, span: Span) {
        let fixed = sim::mutated(Mutation::FilterFixedSize) && !self.pages.is_empty();
        let open = self
            .pages
            .back()
            .is_some_and(|page| page.turns < self.capacity);
        if !fixed && !open {
            self.pages.push_back(Filter::new(self.geometry));
        }
        let last = self.pages.len() - 1;
        let page = self
            .pages
            .get_mut(last)
            .expect("an index takes a turn into an open page");
        page.insert(span.key);
        let at = self.count();
        self.open.push_back(span);
        self.latest.insert(span.key, at);
        self.below = self.below.max(span.to);
        assert_eq!(
            self.latest.get(&span.key).copied(),
            Some(at),
            "an index answers a key with its latest span"
        );
    }

    fn spill(&self, rows: usize) -> Vec<Page> {
        assert!(rows > 0, "a finished page holds at least one turn");
        let mut pages = Vec::new();
        let mut taken = (self.spilled - self.first) as usize;
        while self.open.len() - taken >= rows {
            pages.push(Page {
                first: self.first + taken as u64,
                spans: self
                    .open
                    .iter()
                    .skip(taken)
                    .take(rows)
                    .map(|span| span.listed())
                    .collect(),
            });
            taken += rows;
        }
        pages
    }

    fn seal(&mut self, row: u64, page: &Page) -> Result<(), StoreError> {
        let unsealed = self.count() - self.spilled;
        if page.first != self.spilled || page.spans.is_empty() || page.spans.len() as u64 > unsealed
        {
            return Err(invalid(format!(
                "row {row} seals {} moved turns from {}, where the index holds {unsealed} unsealed turns from {}",
                page.spans.len(),
                page.first,
                self.spilled
            )));
        }
        for (at, listed) in (self.spilled..).zip(&page.spans) {
            let span = self
                .open
                .get((at - self.first) as usize)
                .expect("an index holds the turns a page seals");
            if span.listed() != *listed {
                return Err(invalid(format!(
                    "row {row} seals moved turn {} at {at}, where the index holds {}",
                    listed.0,
                    span.listed().0
                )));
            }
        }
        if let Some(last) = self.sealed.last
            && last.row > row
        {
            return Err(invalid(format!(
                "row {row} seals a finished page below the one row {} sealed",
                last.row
            )));
        }
        self.sealed.push(Sealed {
            row,
            first: self.spilled,
        });
        self.spilled += page.spans.len() as u64;
        Ok(())
    }

    fn release(&mut self, seq: u64, recent_rows: usize) {
        while let Some((sealed, after)) = self.sealed.read(self.cursor, self.behind)
            && sealed.row + recent_rows as u64 <= seq
        {
            let end = self
                .sealed
                .read(after, sealed)
                .map_or(self.spilled, |(next, _)| next.first);
            assert_eq!(
                sealed.first, self.first,
                "an index drops sealed pages in order"
            );
            for at in self.first..end {
                let span = self
                    .open
                    .pop_front()
                    .expect("an index holds the sealed turns it drops");
                if self.latest.get(&span.key) == Some(&at) {
                    self.latest.remove(&span.key);
                }
            }
            self.first = end;
            self.dropped += 1;
            self.cursor = after;
            self.behind = sealed;
        }
    }

    fn sealed_rows(&self, from: u64, to: u64, rows: &mut BTreeSet<u64>) {
        let to = to.min(self.first);
        if from >= to {
            return;
        }
        let mut sealed = self.sealed.iter().peekable();
        while let Some(page) = sealed.next() {
            if page.first >= to {
                break;
            }
            let end = sealed.peek().map_or(self.spilled, |next| next.first);
            if end > from {
                rows.insert(page.row);
            }
        }
    }

    fn located(&self, key: Key, rows: &mut BTreeSet<u64>) -> Option<(u64, Span)> {
        let mut from = 0;
        let mut held = false;
        for page in &self.pages {
            if page.may_hold(key) {
                held = true;
                self.sealed_rows(from, from + page.turns, rows);
            }
            from += page.turns;
        }
        if !held {
            return None;
        }
        let at = *self.latest.get(&key)?;
        let span = *self
            .open
            .get((at - self.first) as usize)
            .expect("an index position names one of its open spans");
        assert_eq!(span.key, key, "an index position names its key's span");
        Some((at, span))
    }

    fn locate(&self, id: Key, tag: Option<Key>) -> Located {
        let mut rows = BTreeSet::new();
        let by_id = self.located(id, &mut rows);
        let by_tag = tag.and_then(|tag| self.located(tag, &mut rows));
        match (by_id, by_tag) {
            (Some((at, span)), Some((tag_at, _))) if at > tag_at => Located::Open(span),
            (_, Some((_, span))) | (Some((_, span)), None) => Located::Open(span),
            (None, None) if rows.is_empty() => Located::Absent,
            (None, None) => Located::Paged(rows),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Moved {
    fixed: Option<Fixed>,
    index: Index,
}

impl PartialEq for Moved {
    fn eq(&self, other: &Self) -> bool {
        self.fixed == other.fixed
            && self.index.pages == other.index.pages
            && self.index.sealed == other.index.sealed
            && self.index.open == other.index.open
            && self.index.first == other.index.first
            && self.index.spilled == other.index.spilled
            && self.index.below == other.index.below
    }
}

impl Eq for Moved {}

#[derive(Serialize)]
pub(crate) struct Listed<'a> {
    fixed: Option<(u64, u64, u32, &'a [u8])>,
    pages: Vec<(u64, &'a [u8])>,
    sealed: Vec<(u64, u64)>,
    spans: Vec<(String, u64, u64)>,
    first: u64,
    spilled: u64,
    below: u64,
}

pub(crate) struct Parts {
    pub(crate) pages: Vec<Filter>,
    pub(crate) sealed: Vec<Sealed>,
    pub(crate) spans: Vec<Span>,
    pub(crate) first: u64,
    pub(crate) spilled: u64,
    pub(crate) below: u64,
}

impl Moved {
    pub(crate) fn new(geometry: FinishedFilter) -> Self {
        Self {
            fixed: None,
            index: Index::new(geometry),
        }
    }

    pub(crate) fn of(
        geometry: FinishedFilter,
        fixed: Option<Fixed>,
        parts: Parts,
    ) -> Result<Self, StoreError> {
        let mut moved = Self::new(geometry);
        moved.fixed = fixed;
        let index = &mut moved.index;
        let paged: u64 = parts.pages.iter().map(Filter::turns).sum();
        let counted = parts.first + parts.spans.len() as u64;
        if paged != counted {
            return Err(invalid(format!(
                "the finished index's filter pages hold {paged} turns, its pages and open spans {counted}"
            )));
        }
        if parts.spilled < parts.first || parts.spilled > counted {
            return Err(invalid(format!(
                "the finished index seals turns up to {} of {counted}, from turn {}",
                parts.spilled, parts.first
            )));
        }
        let mut last: Option<Sealed> = None;
        for sealed in &parts.sealed {
            if last.is_some_and(|last| last.first >= sealed.first || last.row > sealed.row)
                || sealed.first >= parts.spilled
                || (last.is_none() && sealed.first != 0)
            {
                return Err(invalid(format!(
                    "the finished index seals a page at row {} from turn {} out of order",
                    sealed.row, sealed.first
                )));
            }
            last = Some(*sealed);
        }
        if parts.spilled > 0 && last.is_none() {
            return Err(invalid(format!(
                "the finished index seals {} turns without a page",
                parts.spilled
            )));
        }
        let dropped = parts
            .sealed
            .iter()
            .take_while(|sealed| sealed.first < parts.first)
            .count();
        let kept = parts
            .sealed
            .get(dropped)
            .map_or(parts.spilled, |next| next.first);
        if kept != parts.first {
            return Err(invalid(format!(
                "the finished index keeps turns from {}, inside a sealed page",
                parts.first
            )));
        }
        index.dropped = dropped;
        index.spilled = parts.spilled;
        index.pages = parts.pages.into_iter().collect();
        for sealed in &parts.sealed {
            index.sealed.push(*sealed);
        }
        let mut behind = Sealed { row: 0, first: 0 };
        let mut cursor = 0;
        for _ in 0..dropped {
            let (sealed, after) = index
                .sealed
                .read(cursor, behind)
                .expect("an index reads back every sealed page it took");
            cursor = after;
            behind = sealed;
        }
        index.cursor = cursor;
        index.behind = behind;
        index.first = parts.first;
        index.below = parts.below;
        for (at, span) in (parts.first..).zip(parts.spans) {
            index.open.push_back(span);
            index.latest.insert(span.key, at);
        }
        Ok(moved)
    }

    pub(crate) fn took(&mut self, key: Key, from: u64, to: u64) {
        let span = Span::new(key, from, to);
        if sim::indexed() {
            self.index.push(span);
            return;
        }
        let geometry = self.index.geometry;
        let fixed = self.fixed.get_or_insert_with(|| Fixed {
            filter: Filter::new(geometry),
            below: 0,
        });
        fixed.filter.insert(key);
        fixed.below = fixed.below.max(to);
    }

    pub(crate) fn spill(&self, rows: usize) -> Vec<Page> {
        if !sim::indexed() || sim::mutated(Mutation::PagesResident) {
            return Vec::new();
        }
        self.index.spill(rows)
    }

    pub(crate) fn seal(&mut self, row: u64, page: &Page) -> Result<(), StoreError> {
        self.index.seal(row, page)
    }

    pub(crate) fn release(&mut self, seq: u64, recent_rows: usize) {
        self.index.release(seq, recent_rows);
    }

    #[must_use]
    pub fn turns(&self) -> u64 {
        self.fixed.as_ref().map_or(0, |fixed| fixed.filter.turns) + self.index.count()
    }

    #[must_use]
    pub fn below(&self) -> u64 {
        self.fixed
            .as_ref()
            .map_or(0, |fixed| fixed.below)
            .max(self.index.below)
    }

    #[must_use]
    pub const fn indexed(&self) -> u64 {
        self.index.count()
    }

    #[must_use]
    pub const fn filtered(&self) -> bool {
        self.fixed.is_some()
    }

    pub fn pages(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.index
            .pages
            .iter()
            .map(|page| (page.turns, self.index.capacity))
    }

    #[must_use]
    pub const fn sealed(&self) -> u64 {
        self.index.sealed.count as u64
    }

    pub(crate) fn probing(&self, id: &str, legacy: Option<Legacy>) -> Option<Probing> {
        let key = Key::id(id);
        let tag = legacy.map(|_| Key::Tag(nanocode_turnlog::tag(id)));
        let floor = legacy.map_or(0, |legacy| legacy.next);
        let fixed = self
            .fixed
            .as_ref()
            .filter(|fixed| fixed.holds(key, tag))
            .map(|fixed| fixed.below);
        let span = match self.index.locate(key, tag) {
            Located::Paged(rows) if sim::mutated(Mutation::ProbeScansHistory) => {
                drop(rows);
                return Some(Probing {
                    request_id: id.to_owned(),
                    from: floor,
                    to: self.below().max(floor),
                    legacy,
                    paged: None,
                });
            }
            Located::Paged(rows) => {
                return Some(Probing {
                    request_id: id.to_owned(),
                    from: floor,
                    to: fixed.map_or(floor, |below| below.max(floor)),
                    legacy,
                    paged: Some(Paged {
                        rows: rows.into_iter().collect(),
                        fixed,
                    }),
                });
            }
            Located::Open(span) => Some(span),
            Located::Absent => None,
        };
        if let Some(below) = fixed
            && span.is_none_or(|span| span.from < below)
        {
            return Some(Probing {
                request_id: id.to_owned(),
                from: floor,
                to: below.max(floor),
                legacy,
                paged: None,
            });
        }
        let span = span?;
        if sim::mutated(Mutation::ProbeScansHistory) {
            return Some(Probing {
                request_id: id.to_owned(),
                from: floor,
                to: self.below().max(floor),
                legacy,
                paged: None,
            });
        }
        Some(span.probing(id, legacy))
    }

    pub(crate) const fn fixed(&self) -> Option<&Fixed> {
        self.fixed.as_ref()
    }

    pub(crate) fn spans(&self) -> impl Iterator<Item = Span> + '_ {
        self.index.open.iter().copied()
    }

    pub(crate) fn filter_pages(&self) -> impl Iterator<Item = &Filter> + '_ {
        self.index.pages.iter()
    }

    pub(crate) fn sealed_pages(&self) -> impl Iterator<Item = Sealed> + '_ {
        self.index.sealed.iter()
    }

    pub(crate) const fn bounds(&self) -> (u64, u64, u64) {
        (self.index.first, self.index.spilled, self.index.below)
    }

    pub(crate) fn listed(&self) -> Listed<'_> {
        Listed {
            fixed: self.fixed.as_ref().map(|fixed| {
                (
                    fixed.filter.turns,
                    fixed.below,
                    fixed.filter.hashes,
                    fixed.filter.bits.as_slice(),
                )
            }),
            pages: self
                .index
                .pages
                .iter()
                .map(|page| (page.turns, page.bits.as_slice()))
                .collect(),
            sealed: self
                .index
                .sealed
                .iter()
                .map(|sealed| (sealed.row, sealed.first))
                .collect(),
            spans: self.spans().map(Span::listed).collect(),
            first: self.index.first,
            spilled: self.index.spilled,
            below: self.index.below,
        }
    }

    pub(crate) fn weight(&self) -> usize {
        let fixed = self
            .fixed
            .as_ref()
            .map_or(0, |fixed| fixed.filter.bits.len());
        let pages: usize = self.index.pages.iter().map(|page| page.bits.len()).sum();
        let spans = self.index.open.len()
            * (std::mem::size_of::<Span>() + std::mem::size_of::<(Key, u64)>());
        let sealed = self.index.sealed.bytes.len();
        fixed + pages + spans + sealed
    }
}
