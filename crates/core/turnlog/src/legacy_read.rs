//! Read-only legacy turnlog reader.
//!
//! Provides `ReadOnlyLog`: a turnlog opened without its writer thread,
//! job queue or Chains cache.

use std::collections::BTreeMap;
use std::sync::Arc;

use nanocode_durability_core::{
    ContentRef, Decision, Digest, EncodedPayload, Fact, FoldError, ModelOut, StoreError, StoredFact,
    Text, Value, referenced,
};
use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::value::RawValue;

use crate::codec::{self, History, LINKED, PART, SECTION, SNAPSHOT};
use crate::fold::{Fold, Paged, Run, Section, legacy_name};
use crate::reader;
use crate::stamps;
use crate::{Event, Record};
pub use crate::host::{LogHost, SqlLog};
pub use crate::reader::rows;

pub struct ReadOnlyLog {
    host: Arc<dyn LogHost>,
    scope: Arc<str>,
    fold: Fold,
    next: u64,
}

impl ReadOnlyLog {
    pub async fn open(host: Arc<dyn LogHost>, scope: impl Into<Arc<str>>) -> Result<Self, StoreError> {
        let scope = scope.into();
        let stored = host.load(&scope).await?;
        let mut log = Self { host, scope, fold: Fold::default(), next: crate::FIRST_ROW };
        log.replay_rows(stored).await?;
        Ok(log)
    }

    async fn replay_rows(&mut self, stored: Vec<(u64, String)>) -> Result<(), StoreError> {
        let Some(&(last, _)) = stored.last() else { return Ok(()) };
        let stored = unsectioned(stored);
        self.next = last + 1;
        if stored.is_empty() { return Ok(()) }
        if let Some(&(row, _)) = stored.first() { self.fold.start_segment(row); }
        let headed = headed_at(&stored);
        let (head, tail) = stored.split_at(headed);
        let mut history = History::default();
        self.fold_rows(head.to_vec(), &mut history)?;
        self.warm_blob_pages().await?;
        self.fold_rows(tail.to_vec(), &mut history)?;
        Ok(())
    }

    fn fold_rows(&mut self, stored: Vec<(u64, String)>, history: &mut History) -> Result<(), StoreError> {
        reader::each_row(stored, history, |row| {
            if row.snapshot {
                self.fold = Fold::default();
                self.fold.start_segment(row.seq);
            } else if row.boundary {
                let records = row.records()?;
                let keep = records.iter().find_map(|r| match r {
                    Record::Event { seq, .. } => Some(*seq), _ => None,
                }).unwrap_or(u64::MAX);
                let keep_fact = records.iter().find_map(|r| match r {
                    Record::Fact { seq, .. } => Some(*seq), _ => None,
                }).unwrap_or(u64::MAX);
                self.fold.seal_boundary(row.seq, keep, keep_fact);
            }
            self.fold.load(row.seq, &row.plain)?;
            self.fold.release();
            Ok(true)
        })?;
        Ok(())
    }

    async fn warm_blob_pages(&mut self) -> Result<(), StoreError> {
        let cold = self.fold.blob_pages_cold();
        if !cold.is_empty() { self.warm_owners(&cold).await?; }
        self.fold.assemble_blobs()
    }

    pub async fn load_all(&mut self) -> Result<u64, StoreError> {
        self.load_index().await?;
        let mut cold = self.fold.cold_owners();
        while !cold.is_empty() {
            self.warm_owners(&cold).await?;
            let left = self.fold.cold_owners();
            if left == cold {
                return Err(StoreError::Backend(format!("turn log owners of {} stay cold: {}", self.scope, left.join(", "))));
            }
            cold = left;
        }
        Ok(self.next)
    }

    async fn load_index(&mut self) -> Result<(), StoreError> {
        if let Some(section) = self.fold.cold_root() {
            self.fold.rooted(self.read_section("index root", section).await?)?;
        }
        for (first, section) in self.fold.all_cold_interiors() {
            self.fold.interiored(&first, self.read_section(&first, section).await?)?;
        }
        for (first, section) in self.fold.cold_pages() {
            self.fold.paged(&first, self.read_section(&first, section).await?)?;
        }
        for (slot, first, section) in self.fold.cold_run_chunks() {
            self.fold.run_chunked(slot, &first, self.read_section(&format!("run {slot} chunk {first}"), section).await?)?;
        }
        for (slot, first, section) in self.fold.all_cold_run_pages() {
            self.fold.run_paged(slot, &first, self.read_section(&format!("run {slot} page {first}"), section).await?)?;
        }
        self.fold.unshelve_all();
        Ok(())
    }

    pub(crate) async fn warm_owners(&mut self, owners: &[String]) -> Result<(), StoreError> {
        for owner in owners { self.fold.unshelve_owner(owner); }
        if let Some(section) = self.fold.cold_root() {
            self.fold.rooted(self.read_section("index root", section).await?)?;
        }
        let interiors = self.fold.cold_interiors(owners.iter().map(String::as_str));
        for (first, section) in &interiors {
            self.fold.interiored(first, self.read_section(first, *section).await?)?;
        }
        let pages: BTreeMap<_, _> = owners.iter().filter_map(|o| self.fold.unpaged(o)).collect();
        for (first, section) in &pages {
            self.fold.paged(first, self.read_section(first, *section).await?)?;
        }
        let chunks = self.fold.cold_run_chunks();
        for (slot, first, section) in &chunks {
            self.fold.run_chunked(*slot, first, self.read_section(&format!("run {slot} chunk {first}"), *section).await?)?;
        }
        let refs: Vec<&str> = owners.iter().map(String::as_str).collect();
        self.warm_run_pages(&refs).await?;
        for owner in owners {
            if let Some(name) = legacy_name(owner) {
                if self.fold.is_legacy(&name) { self.warm_owner(&name).await?; }
            }
        }
        for owner in owners { self.warm_owner(owner).await?; }
        Ok(())
    }

    async fn warm_run_pages(&mut self, owners: &[&str]) -> Result<(), StoreError> {
        if self.fold.blob_runs() {
            loop {
                let sought = self.fold.cold_run_sought(owners.iter().copied());
                if sought.is_empty() { break; }
                for ((slot, first, section), wanted) in &sought {
                    self.fold.run_sought(*slot, first, self.read_section(&format!("run {slot} page {first}"), *section).await?, wanted)?;
                }
            }
        } else {
            loop {
                let cold = self.fold.cold_run_pages(owners.iter().copied());
                if cold.is_empty() { break; }
                for (slot, first, section) in &cold {
                    self.fold.run_paged(*slot, first, self.read_section(&format!("run {slot} page {first}"), *section).await?)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn warm_owner(&mut self, owner: &str) -> Result<(), StoreError> {
        self.fold.unshelve_owner(owner);
        if let Some(section) = self.fold.cold_root() {
            self.fold.rooted(self.read_section("index root", section).await?)?;
        }
        let interiors = self.fold.cold_interiors([owner]);
        for (first, section) in &interiors {
            self.fold.interiored(first, self.read_section(first, *section).await?)?;
        }
        if let Some((first, section)) = self.fold.unpaged(owner) {
            self.fold.paged(&first, self.read_section(&first, section).await?)?;
        }
        let chunks = self.fold.cold_run_chunks();
        for (slot, first, section) in &chunks {
            self.fold.run_chunked(*slot, first, self.read_section(&format!("run {slot} chunk {first}"), *section).await?)?;
        }
        self.warm_run_pages(&[owner]).await?;
        if self.fold.is_legacy(owner) {
            let key = owner.trim_end_matches('\n');
            let key_interiors = self.fold.key_interiors(key);
            for (first, section) in &key_interiors {
                self.fold.interiored(first, self.read_section(first, *section).await?)?;
            }
            let key_pages = self.fold.key_pages(key);
            for (first, section) in &key_pages {
                self.fold.paged(first, self.read_section(first, *section).await?)?;
            }
            for (slot, first, section) in self.fold.cold_run_chunks() {
                self.fold.run_chunked(slot, &first, self.read_section(&format!("run {slot} chunk {first}"), section).await?)?;
            }
            let (low, high) = (format!("{key}\n"), format!("{key}\u{b}"));
            for (slot, first, section) in self.fold.cold_run_range(&low, &high) {
                self.fold.run_paged(slot, &first, self.read_section(&format!("run {slot} page {first}"), section).await?)?;
            }
        }
        let Some(sections) = self.fold.cold(owner).map(<[Section]>::to_vec) else { return Ok(()) };
        let mut groups = Vec::with_capacity(sections.len());
        for section in sections {
            let records = self.read_section(owner, section).await?;
            if !self.fold.is_legacy(owner) {
                for (first, sec) in &self.fold.record_interiors(&records) {
                    self.fold.interiored(first, self.read_section(first, *sec).await?)?;
                }
                for (first, sec) in &self.fold.group_pages(&records) {
                    self.fold.paged(&first, self.read_section(&first, *sec).await?)?;
                }
                let sub_chunks = self.fold.cold_run_chunks();
                for (slot, first, sec) in &sub_chunks {
                    self.fold.run_chunked(*slot, first, self.read_section(&format!("run {slot} chunk {first}"), *sec).await?)?;
                }
                if self.fold.blob_runs() {
                    let record_owners = self.fold.record_run_owners(&records);
                    self.warm_run_pages(&record_owners).await?;
                } else {
                    for (slot, first, sec) in &self.fold.cold_record_run_pages(&records) {
                        self.fold.run_paged(*slot, first, self.read_section(&format!("run {slot} page {first}"), *sec).await?)?;
                    }
                }
            }
            groups.push((section, records));
        }
        self.fold.warm(owner, groups)
    }

    pub async fn warm_retired(&mut self) -> Result<(), StoreError> {
        let cold = self.fold.retired_pages_cold();
        if !cold.is_empty() { self.warm_owners(&cold).await?; }
        Ok(())
    }

    pub fn read<R>(&self, read: impl FnOnce(&Fold) -> R) -> R { read(&self.fold) }

    pub async fn read_retired<R>(&mut self, read: impl FnOnce(&Fold) -> R) -> Result<R, StoreError> {
        self.warm_retired().await?;
        Ok(read(&self.fold))
    }

    pub async fn history<S>(&mut self, after: u64, mut kept: S, mut take: impl FnMut(&mut S, &Event) -> bool) -> Result<S, StoreError> {
        let unsealed = self.fold.unsealed();
        let end = match unsealed { Some(_) => self.next, None => self.fold.segment_row() };
        let paged = self.resolve_runs(Run::Events, after.saturating_add(1), u64::MAX).await?;
        for p in &paged {
            let segment = p.segment();
            if segment.last <= after { continue; }
            let stored = unsectioned(self.host.scan(&self.scope, segment.row, p.end()).await?);
            if !scan_events(stored, after, segment.last, &mut |event| take(&mut kept, event))? { return Ok(kept); }
        }
        if let Some(segment) = unsealed {
            let stored = unsectioned(self.host.scan(&self.scope, segment.row, end).await?);
            if !scan_events(stored, after, segment.last, &mut |event| take(&mut kept, event))? { return Ok(kept); }
        }
        for event in self.fold.events() {
            if event.seq > after && !take(&mut kept, event) { return Ok(kept); }
        }
        Ok(kept)
    }

    pub async fn facts_from<S>(&mut self, after: u64, mut kept: S, mut take: impl FnMut(&mut S, u64, Option<&str>, &StoredFact)) -> Result<S, StoreError> {
        let paged = self.resolve_runs(Run::Facts, after.saturating_add(1), u64::MAX).await?;
        for p in &paged {
            let segment = p.segment();
            if segment.last <= after { continue; }
            let stored = unsectioned(self.host.scan(&self.scope, segment.row, p.end()).await?);
            scan_facts(stored, (segment.first, segment.last), after, &mut |seq, state, fact| take(&mut kept, seq, state, fact))?;
        }
        for (seq, state, fact) in self.fold.resident_facts(after) { take(&mut kept, seq, state, fact); }
        Ok(kept)
    }

    pub async fn blobs(&mut self, digests: &[Digest]) -> Result<BTreeMap<Digest, Box<RawValue>>, StoreError> {
        let mut found = BTreeMap::new();
        let mut rest = Vec::new();
        for digest in digests {
            if self.fold.blob_resident(digest) { found.insert(*digest, self.fold.blob(digest)?.to_owned()); }
            else { rest.push(*digest); }
        }
        for digest in &rest {
            let paged = self.resolve_blob(digest).await?.ok_or(FoldError::MissingBlob { digest: *digest })?;
            let stored = unsectioned(self.host.scan(&self.scope, paged.segment().row, paged.end()).await?);
            let key = digest.key();
            reader::each_row(stored, &mut History::default(), |row| {
                for record in row.records()? {
                    if let Record::Stored { key: k, value, .. } = record {
                        if k == key.as_str() && Digest::of(value.as_bytes()) == *digest {
                            found.insert(*digest, serde_json::from_str::<Box<RawValue>>(&value).map_err(|_| FoldError::CorruptBlob { digest: *digest })?);
                        }
                    }
                }
                Ok(true)
            })?;
            if !found.contains_key(digest) { return Err(FoldError::MissingBlob { digest: *digest }.into()); }
        }
        Ok(found)
    }

    pub(crate) async fn resolve_runs(&mut self, run: Run, from: u64, to: u64) -> Result<Vec<Paged>, StoreError> {
        let mut warmed: Vec<String> = Vec::new();
        loop {
            match self.fold.runs(run, from, to) {
                Ok(found) => return Ok(found),
                Err(cold) => {
                    if let Some(m) = cold.iter().find(|k| warmed.contains(k)) {
                        return Err(StoreError::Backend(format!("turn log {} lists segment page {m} it does not store", self.scope)));
                    }
                    self.warm_owners(&cold).await?;
                    warmed.extend(cold);
                }
            }
        }
    }

    pub(crate) async fn resolve_blob(&mut self, digest: &Digest) -> Result<Option<Paged>, StoreError> {
        let mut warmed: Vec<String> = Vec::new();
        loop {
            match self.fold.blob_paged(digest) {
                Ok(paged) => return Ok(paged),
                Err(cold) => {
                    if let Some(m) = cold.iter().find(|k| warmed.contains(k)) {
                        return Err(StoreError::Backend(format!("turn log {} lists blob page {m} it does not store", self.scope)));
                    }
                    self.warm_owners(&cold).await?;
                    warmed.extend(cold);
                }
            }
        }
    }

    async fn read_section(&self, label: &str, section: Section) -> Result<Vec<Record>, StoreError> {
        let end = section.row + section.rows;
        let stored = self.host.scan(&self.scope, section.row, end).await?;
        if stored.first().map(|(seq, _)| *seq) != Some(section.row) || stored.len() as u64 != section.rows {
            return Err(StoreError::Backend(format!("section of {label} at rows {}..{end} reads {} rows", section.row, stored.len())));
        }
        let linked = stored.first().is_some_and(|(_, body)| body.starts_with(LINKED));
        if linked {
            let (back, _) = codec::linked(&stored[0].1[LINKED.len_utf8()..])?;
            let first = section.row.checked_sub(back).ok_or_else(|| StoreError::Backend(format!("section of {label} at row {} links back past start", section.row)))?;
            if first < section.row {
                let all = chain_rows(self.host.scan(&self.scope, first, end).await?);
                let mut records = Vec::new();
                reader::each_row(all, &mut History::default(), |row| {
                    if row.seq >= section.row { for record in row.records()? { records.push(record); } }
                    Ok(true)
                })?;
                return Ok(records);
            }
        }
        let mut records = Vec::new();
        reader::each_row(stored, &mut History::default(), |row| {
            for record in row.records()? { records.push(record); }
            Ok(true)
        })?;
        Ok(records)
    }

    #[must_use]
    pub const fn next(&self) -> u64 { self.next }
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
    stored.into_iter().filter(|(_, body)| {
        if !body.starts_with(PART) { section = body.starts_with(SECTION) || body.starts_with(LINKED); }
        !section
    }).collect()
}

fn headed_at(stored: &[(u64, String)]) -> usize {
    stored.iter().rposition(|(_, body)| stamps::tag(body) == Some(SNAPSHOT)).map_or(0, |at| {
        at + 1 + stored[at + 1..].iter().take_while(|(_, body)| body.starts_with(PART)).count()
    })
}

fn scan_events(stored: Vec<(u64, String)>, after: u64, last: u64, take: &mut impl FnMut(&Event) -> bool) -> Result<bool, StoreError> {
    reader::each_row(stored, &mut History::default(), |row| {
        for record in row.records()? {
            if let Record::Event { at, event, seq, turn } = record {
                if seq > after && seq <= last && !take(&Event { at, event, seq, turn }) { return Ok(false); }
            }
        }
        Ok(true)
    })
}

fn scan_facts(stored: Vec<(u64, String)>, (first, last): (u64, u64), after: u64, take: &mut impl FnMut(u64, Option<&str>, &StoredFact)) -> Result<(), StoreError> {
    let mut next = first.max(after + 1);
    reader::each_row(stored, &mut History::default(), |row| {
        for record in row.records()? {
            if let Record::Fact { fact, seq, state } = record {
                if seq == next && seq <= last { take(seq, state.as_deref(), &fact); next += 1; }
            }
        }
        Ok(true)
    })?;
    Ok(())
}

pub async fn scanned_from_snapshot(host: &dyn LogHost, scope: &str) -> Result<Vec<(u64, String)>, StoreError> {
    let mut rows = host.scan(scope, crate::FIRST_ROW, i64::MAX.unsigned_abs()).await?;
    let snapshot = rows.iter().rposition(|(_, body)| {
        crate::stamps::tagged_row(body).ok().and_then(|row| row.chars().next()) == Some(codec::SNAPSHOT)
    });
    Ok(rows.split_off(snapshot.unwrap_or(0)))
}

pub async fn migration_facts(host: Arc<dyn LogHost>, session_id: &str) -> Result<(Vec<(u64, StoredFact)>, BTreeMap<Digest, Box<RawValue>>), StoreError> {
    let stored = host.scan(session_id, 0, crate::SCAN_END).await?;
    let decoded = crate::reader::rows(&stored)?;
    let mut fact_map: BTreeMap<u64, StoredFact> = BTreeMap::new();
    let mut blob_map: BTreeMap<String, nanocode_durability_core::Text> = BTreeMap::new();
    for row in &decoded {
        for record in row.records()? {
            match record {
                Record::Fact { fact, seq, .. } => { fact_map.entry(seq).or_insert(fact); }
                Record::Stored { key, value } => { blob_map.insert(key, value); }
                _ => {}
            }
        }
    }
    let owners = owners(&blob_map);
    let facts: Vec<(u64, StoredFact)> = fact_map
        .into_iter()
        .filter(|(_, fact)| !indexing(fact))
        .map(|(seq, fact)| Ok((seq, inlined(fact, &owners, &blob_map)?)))
        .collect::<Result<_, StoreError>>()?;
    if facts.is_empty() { return Ok((facts, BTreeMap::new())); }
    let digests: Vec<Digest> = referenced(facts.iter().map(|(_, f)| f));
    if digests.is_empty() { return Ok((facts, BTreeMap::new())); }
    let mut blobs = BTreeMap::new();
    for digest in &digests {
        let key = digest.key();
        if let Some(value) = blob_map.get(key.as_str()) {
            let json = serde_json::from_str::<Box<RawValue>>(value).map_err(|_| FoldError::CorruptBlob { digest: *digest })?;
            blobs.insert(*digest, json);
        }
    }
    Ok((facts, blobs))
}

const RESPONSE_CONTENT: &str = "content";
const REFERENCED_CALLS: &str = "calls";
const INDEXED_DECISION: &str = "\"indexed\"";

fn indexing(fact: &StoredFact) -> bool {
    matches!(fact, Fact::Decision(Decision::Backend(decision)) if decision.get() == INDEXED_DECISION)
        && !crate::sim::mutated(crate::sim::Mutation::MigratedIndexKept)
}

fn owners(stored: &BTreeMap<String, Text>) -> BTreeMap<&str, Vec<&str>> {
    let mut owners: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for key in stored.keys() {
        if let Some((state, record)) = key.split_once('\n') {
            owners.entry(record).or_default().push(state);
        }
    }
    owners
}

fn unreadable(key: &str, detail: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(format!(
        "a model output names its response record {key}, which the turn log cannot read: {detail}"
    ))
}

fn inlined(
    fact: StoredFact,
    owners: &BTreeMap<&str, Vec<&str>>,
    stored: &BTreeMap<String, Text>,
) -> Result<StoredFact, StoreError> {
    if crate::sim::mutated(crate::sim::Mutation::MigratedRefsKept) {
        return Ok(fact);
    }
    let Fact::ModelOut(ModelOut {
        turn,
        response,
        content: Some(ContentRef::Record { key, digest, .. }),
        ..
    }) = fact
    else {
        return Ok(fact);
    };
    let Value::Inline(response) = response else {
        return Err(unreadable(&key, "its referring response is a blob"));
    };
    let record = owners
        .get(key.as_str())
        .into_iter()
        .flatten()
        .map(|state| owned_record(state, &key, stored))
        .find(|record| {
            record
                .as_ref()
                .map_or(true, |json| Digest::of(json.as_bytes()) == digest)
        })
        .ok_or_else(|| unreadable(&key, "no stored record holds its content"))??;
    let response = responded(&response, &record).map_err(|error| unreadable(&key, error))?;
    Ok(Fact::ModelOut(ModelOut {
        turn,
        response: Value::Inline(response),
        content: None,
        duration_ns: None,
        attempt: None,
        time_to_first_event_ns: None,
        time_to_first_output_ns: None,
        replayed: false,
    }))
}

fn owned_record(
    state: &str,
    key: &str,
    stored: &BTreeMap<String, Text>,
) -> Result<String, StoreError> {
    let value = stored
        .get(&format!("{state}\n{key}"))
        .map(Text::as_str)
        .ok_or_else(|| unreadable(key, "its owner holds no value"))?;
    let whole = if EncodedPayload::is_spliced(value) {
        EncodedPayload::unspliced(value, &|shared| {
            stored.get(&format!("{state}\n{shared}")).map(Text::as_str)
        })
        .map_err(|error| unreadable(key, error))?
    } else {
        value.to_owned()
    };
    let payload = EncodedPayload::from_record(whole.into()).map_err(|error| unreadable(key, error))?;
    payload
        .json()
        .map(str::to_owned)
        .map_err(|error| unreadable(key, error))
}

fn responded(response: &RawValue, record: &str) -> Result<Box<RawValue>, serde_json::Error> {
    let Entries(fields) = serde_json::from_str(response.get())?;
    let Entries(held) = serde_json::from_str(record)?;
    let content = held
        .into_iter()
        .find(|(name, _)| name == RESPONSE_CONTENT)
        .ok_or_else(|| serde::de::Error::custom("the record holds no content"))?;
    let mut merged: Vec<(String, Box<RawValue>)> = Vec::with_capacity(fields.len());
    for (name, value) in fields {
        match name.as_str() {
            REFERENCED_CALLS => {}
            RESPONSE_CONTENT => {
                return Err(serde::de::Error::custom(
                    "a response by reference carries its own content",
                ));
            }
            _ => merged.push((name, value)),
        }
    }
    merged.push(content);
    serde_json::value::to_raw_value(&Entries(merged))
}

struct Entries(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for Entries {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> Visitor<'de> for Visit {
            type Value = Entries;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry::<String, Box<RawValue>>()? {
                    entries.push(entry);
                }
                Ok(Entries(entries))
            }
        }
        deserializer.deserialize_map(Visit)
    }
}

impl Serialize for Entries {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, value) in &self.0 {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}
