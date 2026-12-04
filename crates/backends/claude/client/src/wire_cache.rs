use std::sync::{Arc, LazyLock, Weak};

use nanocode_sync::{Atom, Slot};
use serde::Serialize;
use serde_json::{Value, value::RawValue};

use crate::{
    ClaudeError, ClaudeToolSpec, MessageDigests, MessageLayout, RecordSource, WireMessage,
};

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
    digests: Vec<MessageDigests>,
    ids: Vec<Option<u64>>,
    pub(crate) read: nanocode_digest::Blake3,
    pub(crate) sent: nanocode_digest::Blake3,
    marks: Vec<Chain>,
}

fn known<M: WireMessage>(ids: &[Option<u64>], messages: &[M]) -> usize {
    ids.iter()
        .zip(messages)
        .take_while(|(kept, message)| kept.is_some() && **kept == message.wire_id())
        .count()
}

impl Hashed {
    pub(crate) fn known<M: WireMessage>(&self, messages: &[M]) -> usize {
        known(&self.ids, messages)
    }

    pub(crate) fn shared(&self, known: usize, fresh: &[MessageDigests]) -> usize {
        known
            + self.digests[known..]
                .iter()
                .zip(fresh)
                .take_while(|(kept, message)| kept.sent == message.sent)
                .count()
    }

    pub(crate) fn resume(
        self,
        shared: usize,
        known: usize,
        ids: impl Iterator<Item = Option<u64>>,
        fresh: Vec<MessageDigests>,
    ) -> Self {
        let Self {
            mut digests,
            ids: mut kept,
            read,
            sent,
            marks,
        } = self;
        let start = if digests.len() <= shared {
            Chain {
                at: digests.len(),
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
        digests.truncate(known);
        digests.extend(fresh);
        kept.truncate(known);
        kept.extend(ids);
        let mut marks = marks
            .into_iter()
            .filter(|mark| {
                mark.at < start.at && digests.get(mark.at).is_some_and(MessageDigests::marked)
            })
            .collect::<Vec<_>>();
        let Chain {
            at,
            mut read,
            mut sent,
        } = start;
        for (index, message) in digests.iter().enumerate().skip(at) {
            if message.marked() {
                marks.push(Chain {
                    at: index,
                    read: read.clone(),
                    sent: sent.clone(),
                });
            }
            read.update(message.read.as_bytes());
            sent.update(message.sent.as_bytes());
        }
        Self {
            digests,
            ids: kept,
            read,
            sent,
            marks,
        }
    }
}

#[derive(Default)]
struct Layouts {
    ids: Vec<Option<u64>>,
    prefixes: Vec<MessageLayout>,
}

#[derive(Default)]
pub(crate) struct CachedBody {
    buffer: Arc<String>,
    ids: Vec<Option<u64>>,
    offsets: Vec<usize>,
}

impl CachedBody {
    pub(crate) fn known<M: WireMessage>(&self, messages: &[M]) -> usize {
        known(&self.ids, messages)
    }

    fn owned(&mut self, keep: usize) -> &mut String {
        if Arc::get_mut(&mut self.buffer).is_none() {
            self.buffer = Arc::new(self.buffer[..keep].to_owned());
        }
        Arc::get_mut(&mut self.buffer).expect("a cached body owns its buffer once copied")
    }

    pub(crate) fn truncate(&mut self, at: usize) {
        let keep = match at {
            0 => 0,
            at if at < self.ids.len() => self.offsets[at - 1],
            _ => self.buffer.len(),
        };
        if keep < self.buffer.len() {
            self.owned(keep).truncate(keep);
        }
        self.ids.truncate(at);
        self.offsets.truncate(at);
    }

    pub(crate) fn append(&mut self, json: &str, id: Option<u64>) {
        let length = self.buffer.len();
        let buffer = self.owned(length);
        if !buffer.is_empty() {
            buffer.push(',');
        }
        buffer.push_str(json);
        self.offsets.push(self.buffer.len());
        self.ids.push(id);
    }

    pub(crate) fn reserve(&mut self, additional: usize) {
        let length = self.buffer.len();
        self.owned(length).reserve(additional);
    }

    pub(crate) const fn buffer(&self) -> &Arc<String> {
        &self.buffer
    }
}

#[derive(Default)]
pub struct ClearingCache {
    ids: Vec<Option<u64>>,
    entries: Vec<(usize, usize, u64)>,
    tokens: Vec<u64>,
}

impl ClearingCache {
    pub fn known<M: WireMessage>(&self, messages: &[M]) -> usize {
        known(&self.ids, messages)
    }

    pub fn truncate(&mut self, at: usize) {
        self.ids.truncate(at);
        let kept = self
            .entries
            .partition_point(|&(message, _, _)| message < at);
        self.entries.truncate(kept);
        self.tokens.truncate(kept);
        assert_eq!(self.entries.len(), self.tokens.len());
    }

    pub fn push(&mut self, id: Option<u64>, new_entries: &[(usize, usize, u64)]) {
        self.ids.push(id);
        for &entry in new_entries {
            self.tokens.push(entry.2);
            self.entries.push(entry);
        }
    }

    pub fn entries(&self) -> &[(usize, usize, u64)] {
        &self.entries
    }

    pub fn tokens(&self) -> &[u64] {
        &self.tokens
    }
}

#[derive(Default)]
pub struct ImageCache {
    ids: Vec<Option<u64>>,
    counts: Vec<usize>,
    total: usize,
}

impl ImageCache {
    pub fn known<M: WireMessage>(&self, messages: &[M]) -> usize {
        known(&self.ids, messages)
    }

    pub fn truncate(&mut self, at: usize) {
        let removed: usize = self.counts[at..].iter().sum();
        self.total -= removed;
        self.ids.truncate(at);
        self.counts.truncate(at);
    }

    pub fn push(&mut self, id: Option<u64>, count: usize) {
        self.ids.push(id);
        self.counts.push(count);
        self.total += count;
    }

    pub fn counts(&self) -> &[usize] {
        &self.counts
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

    pub(crate) fn plans(&self) -> bool {
        self.planning.get().is_some()
    }

    pub(crate) fn record_source(&self) -> Option<Arc<dyn RecordSource>> {
        self.planning.get().cloned().flatten()
    }

    pub fn layout<M: WireMessage>(&self, messages: &[M]) -> MessageLayout {
        let mut layouts = self.layouts.take().unwrap_or_default();
        let known = known(&layouts.ids, messages);
        layouts.ids.truncate(known);
        layouts.prefixes.truncate(known);
        let mut layout = layouts.prefixes.last().copied().unwrap_or_default();
        for message in &messages[known..] {
            layout = layout.then(message.layout());
            layouts.ids.push(message.wire_id());
            layouts.prefixes.push(layout);
        }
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
