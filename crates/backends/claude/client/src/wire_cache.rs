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
    sent_hashes: Vec<[u8; 32]>,
    read_overrides: Vec<(usize, [u8; 32])>,
    ids: Vec<u64>,
    stamp: Option<WireStamp>,
    pub(crate) read: nanocode_digest::Blake3,
    pub(crate) sent: nanocode_digest::Blake3,
    marks: Vec<Chain>,
}

const NO_WIRE_ID: u64 = u64::MAX;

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

impl Hashed {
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
        known
            + self.sent_hashes[known..]
                .iter()
                .zip(fresh)
                .take_while(|(kept, message)| *kept == message.sent.as_bytes())
                .count()
    }

    pub(crate) fn resume(
        self,
        shared: usize,
        known: usize,
        ids: impl Iterator<Item = Option<u64>>,
        fresh: Vec<MessageDigests>,
        stamp: Option<WireStamp>,
    ) -> Self {
        let Self {
            mut sent_hashes,
            mut read_overrides,
            ids: mut kept,
            read,
            sent,
            marks,
            stamp: _,
        } = self;
        let start = if sent_hashes.len() <= shared {
            Chain {
                at: sent_hashes.len(),
                read,
                sent,
            }
        } else {
            marks
                .iter()
                .rev()
                .find(|mark| mark.at <= shared)
                .cloned()
                .unwrap_or_default()
        };
        sent_hashes.truncate(known);
        let override_cut = read_overrides.partition_point(|&(index, _)| index < known);
        read_overrides.truncate(override_cut);
        for (offset, digest) in fresh.into_iter().enumerate() {
            let index = known + offset;
            sent_hashes.push(*digest.sent.as_bytes());
            if digest.marked() {
                read_overrides.push((index, *digest.read.as_bytes()));
            }
        }
        kept.truncate(known);
        kept.extend(ids.map(pack_id));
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
        for (index, sent_hash) in sent_hashes.iter().enumerate().skip(at) {
            let mut marked = false;
            let read_hash = if read_overrides.get(ov).is_some_and(|&(idx, _)| idx == index) {
                let hash = &read_overrides[ov].1;
                ov += 1;
                marked = true;
                hash
            } else {
                sent_hash
            };
            if marked || (index > 0 && index % 256 == 0) {
                marks.push(Chain {
                    at: index,
                    read: read.clone(),
                    sent: sent.clone(),
                });
            }
            read.update(read_hash);
            sent.update(sent_hash);
        }
        Self {
            sent_hashes,
            read_overrides,
            ids: kept,
            stamp,
            read,
            sent,
            marks,
        }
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

fn next_sealed_id() -> u64 {
    NEXT_SEALED_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Default)]
pub(crate) struct CachedBody {
    sealed: Vec<(u64, Arc<str>)>,
    frozen: Option<Arc<[(u64, Arc<str>)]>>,

    sealed_counts: Vec<usize>,
    sealed_bytes: usize,
    sealed_messages: usize,
    tail: Arc<String>,
    tail_ranges: Vec<Range<usize>>,
    ids: Vec<u64>,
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
            self.sealed_bytes -= chunk.len() + usize::from(!self.sealed.is_empty());
            self.frozen = None;
        }
        self.ids.truncate(self.sealed_messages);
        self.sealed_messages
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
        self.ids.extend(
            messages[at..at + count]
                .iter()
                .map(|m| pack_id(m.wire_id())),
        );
        count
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

    pub(crate) fn hashed(&self) -> Option<Hashed> {
        self.hashed.take()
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
