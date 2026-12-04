use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, OnceLock};

use nanocode_agent_core::input::Prompt;
use nanocode_durability_core::{
    Base, BlockRef, ContentRef, Decision, Digest, DurableFold, EffectResult, Fact, FoldError,
    Input, InputKind, Intent, IntentTarget, Marker, ModelOut, PackRead, Seen, TurnStatus,
};
use nanocode_tool_host::{
    ToolOutput,
    contract::{ToolOutputContent, ToolOutputWire},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};

use super::Referenced;

mod cold_section;
use crate::agent::RenderPolicy;
use crate::{
    ContentBlock, FrozenWireProfile, Message, MessageResponse, MessagesRequest, Role, StopReason,
    ToolResultContent,
};
pub(crate) use cold_section::FoldCold;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaudeDecision {
    Template {
        request: MessagesRequest,
        tool_result_tokens: u64,
    },
    Rendering {
        request: MessagesRequest,
        tool_result_tokens: u64,
        policy: RenderPolicy,
        wire_profile: FrozenWireProfile,
    },
    Message(Message),
    Admitted {
        input: u32,
    },
    Admit {
        input: u32,
        before: Vec<ContentBlock>,
        after: Vec<ContentBlock>,
    },
    Rendered(ContentBlock),
    Compacting {
        retained: u32,
    },
    Compacted {
        messages: Vec<Message>,
        container: Option<String>,
        #[serde(default)]
        lasting: Box<Lasting>,
    },
    Splice {
        from: u32,
        to: u32,
        messages: Vec<Message>,
    },
    Carried {
        container: Option<String>,
        previous_message_id: Option<String>,
    },
    Indexed,

    Course(ClaudeCourse),
    Tasks(Value),
    CodeCalls {
        total: u64,
        omitted: u64,
        rounds: Vec<Value>,
    },
}

#[derive(Clone, Debug)]
enum Kept {
    Message(Box<(Message, Memo)>),
    Raw(Box<Raw>),
    Cold(ColdRaw),
    Indexed(Option<Box<Digest>>),
}

#[derive(Clone, Debug)]
enum Results {
    Unknown,
    None,
    One(u64),
    Many(Box<Vec<u64>>),
}

impl Results {
    fn packed_len(&self) -> usize {
        match self {
            Self::Unknown | Self::None => 1,
            Self::One(_) => 1 + 8,
            Self::Many(many) => 1 + 4 + 8 * many.len(),
        }
    }

    fn pack_into(&self, out: &mut Vec<u8>) {
        match self {
            Self::Unknown => out.push(0),
            Self::None => out.push(1),
            Self::One(only) => {
                out.push(2);
                out.extend_from_slice(&only.to_le_bytes());
            }
            Self::Many(many) => {
                out.push(3);
                out.extend_from_slice(
                    &u32::try_from(many.len())
                        .expect("a message's results fit u32")
                        .to_le_bytes(),
                );
                for hash in many.iter() {
                    out.extend_from_slice(&hash.to_le_bytes());
                }
            }
        }
    }

    fn of_iter(mut iter: impl Iterator<Item = u64>) -> Self {
        let Some(first) = iter.next() else {
            return Self::None;
        };
        let Some(second) = iter.next() else {
            return Self::One(first);
        };
        let mut many = vec![first, second];
        many.extend(iter);
        Self::Many(Box::new(many))
    }

    fn answers(&self, hash: u64) -> bool {
        match self {
            Self::Unknown => true,
            Self::None => false,
            Self::One(only) => *only == hash,
            Self::Many(many) => many.contains(&hash),
        }
    }

    fn record_into(&self, set: &mut HashSet<u64>) -> bool {
        match self {
            Self::Unknown => false,
            Self::None => true,
            Self::One(only) => {
                set.insert(*only);
                true
            }
            Self::Many(many) => {
                set.extend(many.iter().copied());
                true
            }
        }
    }
}

#[derive(Clone, Debug)]
struct Raw {
    json: Arc<str>,
    words: u32,
    index: Option<Arc<[u8]>>,
    has_output_config: bool,
    results: Results,
}

#[derive(Clone, Debug)]
struct ColdRaw {
    block: Arc<ColdBlock>,
    slot: u16,
}

const BASH: &str = "-bash-";
const TOOL_USE_ID: &str = "\"tool_use_id\":\"";
const FOLD_COLD_BYTES: usize = 64 * 1024;
pub(crate) struct Columns {
    compressed: Box<[u8]>,
    ends: Box<[u32]>,
    plain_len: u32,
    words: Box<[u32]>,
    output_configs: Box<[bool]>,
    results: Box<[Results]>,
    units: Box<[u32]>,
}

struct KeptBody {
    section: Arc<[u8]>,
    at: std::ops::Range<usize>,
    slots: u16,
    plain_len: u32,
    bash: bool,
}

pub(crate) struct ColdBlock {
    columns: OnceLock<Columns>,
    body: Option<KeptBody>,
    indexes: Box<[u8]>,
    index_ends: Box<[u32]>,
    known: bool,
    derived: OnceLock<Derived>,
    bash: OnceLock<bool>,
    dictionary: &'static [u8],
    shared: Option<(Arc<sections::FoldIndex>, Box<[u32]>)>,
}

struct Derived {
    checks: Box<[Option<u64>]>,
    pageds: Box<[Option<Arc<str>>]>,
    bash: bool,
}

thread_local! {
    static COLD_PLAIN: std::cell::RefCell<Option<(std::sync::Weak<ColdBlock>, Vec<u8>)>> =
        const { std::cell::RefCell::new(None) };
}

impl std::ops::Deref for ColdBlock {
    type Target = Columns;

    fn deref(&self) -> &Columns {
        self.columns.get_or_init(|| self.read_body())
    }
}

impl ColdBlock {
    fn kept(
        body: KeptBody,
        dictionary: &'static [u8],
        shared: (Arc<sections::FoldIndex>, Box<[u32]>),
    ) -> Self {
        Self {
            columns: OnceLock::new(),
            body: Some(body),
            indexes: Box::default(),
            index_ends: Box::default(),
            known: true,
            derived: OnceLock::new(),
            bash: OnceLock::new(),
            dictionary,
            shared: Some(shared),
        }
    }

    fn read_body(&self) -> Columns {
        let body = self
            .body
            .as_ref()
            .expect("a cold block without its columns keeps its body");
        let mut bytes: &[u8] = &body.section[body.at.clone()];
        let mut reader = Unpacking {
            seq: 0,
            reader: &mut bytes as &mut dyn PackRead,
            buffer: Vec::new(),
            at: 0,
        };
        let columns = reader.cold_columns().unwrap_or_else(|error| {
            panic!("a kept cold block body reads as it was written: {error}")
        });
        assert!(
            reader.remaining() == 0
                && columns.ends.len() == usize::from(body.slots)
                && columns.plain_len == body.plain_len,
            "a kept cold block body holds the slots and length its entry gives"
        );
        columns
    }
}

impl std::fmt::Debug for ColdBlock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ColdBlock")
            .field("entries", &self.ends.len())
            .field("compressed", &self.compressed.len())
            .finish()
    }
}

#[derive(Default)]
struct ColdBuilder {
    plain: Vec<u8>,
    ends: Vec<u32>,
    words: Vec<u32>,
    output_configs: Vec<bool>,
    results: Vec<Results>,
    units: Vec<u32>,
    indexes: Vec<u8>,
    index_ends: Vec<u32>,
    known: bool,
    checks: Vec<Option<u64>>,
    pageds: Vec<Option<Arc<str>>>,
    places: Vec<usize>,
}

impl ColdBuilder {
    fn derive_slot(&mut self, json: &str, results: &Results, index: usize) {
        self.checks.push(unclearable_check(results, json));
        self.pageds
            .push(crate::agent::unpacked_paged(json, &self.indexes[index..]));
    }

    fn close_slot(&mut self, words: u32, has_output_config: bool, results: Results) {
        let start = self.ends.last().map_or(0, |&end| end as usize);
        let units = units(&self.plain[start..]);
        self.units
            .push(u32::try_from(units).expect("cold block units fit u32"));
        self.ends
            .push(u32::try_from(self.plain.len()).expect("cold block fits u32"));
        self.index_ends
            .push(u32::try_from(self.indexes.len()).expect("cold block indexes fit u32"));
        self.words.push(words);
        self.output_configs.push(has_output_config);
        self.results.push(results);
    }

    fn push(&mut self, raw: Raw) {
        self.known &= raw.index.is_some();
        let index = self.indexes.len();
        self.plain.extend_from_slice(raw.json.as_bytes());
        self.indexes
            .extend_from_slice(raw.index.as_deref().unwrap_or_default());
        self.derive_slot(&raw.json, &raw.results, index);
        self.close_slot(raw.words, raw.has_output_config, raw.results);
    }

    fn is_full(&self) -> bool {
        self.plain.len() >= FOLD_COLD_BYTES || self.ends.len() >= usize::from(u16::MAX)
    }

    fn finish(&mut self) -> Arc<ColdBlock> {
        let compressed = nanocode_zstd::compress(&self.plain, 1)
            .expect("cold block compresses with zstd")
            .into_boxed_slice();
        let block = ColdBlock {
            columns: OnceLock::from(Columns {
                compressed,
                ends: self.ends.as_slice().into(),
                plain_len: u32::try_from(self.plain.len()).expect("cold block fits u32"),
                words: self.words.as_slice().into(),
                output_configs: self.output_configs.as_slice().into(),
                results: std::mem::take(&mut self.results).into_boxed_slice(),
                units: self.units.as_slice().into(),
            }),
            body: None,
            indexes: self.indexes.as_slice().into(),
            index_ends: self.index_ends.as_slice().into(),
            known: std::mem::replace(&mut self.known, true),
            derived: OnceLock::new(),
            bash: OnceLock::new(),
            dictionary: &[],
            shared: None,
        };
        let _ = block.derived.set(Derived {
            checks: std::mem::take(&mut self.checks).into_boxed_slice(),
            pageds: std::mem::take(&mut self.pageds).into_boxed_slice(),
            bash: memchr::memmem::find(&self.plain, BASH.as_bytes()).is_some(),
        });
        let block = Arc::new(block);
        self.plain.clear();
        self.ends.clear();
        self.words.clear();
        self.output_configs.clear();
        self.units.clear();
        self.indexes.clear();
        self.index_ends.clear();
        block
    }

    fn seal_into(&mut self, messages: &mut [Kept]) {
        let block = self.finish();
        for (slot, place) in self.places.drain(..).enumerate() {
            messages[place] = Kept::Cold(ColdRaw {
                block: Arc::clone(&block),
                slot: u16::try_from(slot).expect("a cold block's slots fit u16"),
            });
        }
    }

    fn unseal_into(&mut self, messages: &mut [Kept]) -> usize {
        let plain = std::str::from_utf8(&self.plain).expect("cold block entries are UTF-8");
        let mut start = 0;
        let mut index_start = 0;
        let results = std::mem::take(&mut self.results);
        for (slot, (place, results)) in self.places.drain(..).zip(results).enumerate() {
            let end = self.ends[slot] as usize;
            let index_end = self.index_ends[slot] as usize;
            let index = &self.indexes[index_start..index_end];
            messages[place] = Kept::Raw(Box::new(Raw {
                json: Arc::from(&plain[start..end]),
                words: self.words[slot],
                index: (!index.is_empty()).then(|| Arc::from(index)),
                has_output_config: self.output_configs[slot],
                results,
            }));
            start = end;
            index_start = index_end;
        }
        start
    }
}

impl ColdBlock {
    pub(crate) const BASH: &str = BASH;

    fn seal(items: Vec<Raw>) -> Arc<Self> {
        let mut builder = ColdBuilder {
            plain: Vec::with_capacity(items.iter().map(|item| item.json.len()).sum()),
            known: true,
            ..ColdBuilder::default()
        };
        for item in items {
            builder.push(item);
        }
        builder.finish()
    }

    fn body_len(&self) -> u64 {
        if let Some(kept) = &self.body {
            return kept.at.len() as u64;
        }
        let entries = self.ends.len();
        let results: usize = self.results.iter().map(Results::packed_len).sum();
        (4 + 4 + 8 + self.compressed.len() + entries * (4 + 4 + 1 + 4) + results) as u64
    }

    fn body(&self) -> Vec<u8> {
        if let Some(kept) = &self.body {
            return kept.section[kept.at.clone()].to_vec();
        }
        let entries = self.ends.len();
        let mut body = Vec::with_capacity(usize::try_from(self.body_len()).unwrap_or(0));
        body.extend_from_slice(
            &u32::try_from(entries)
                .expect("a cold block's slots fit u32")
                .to_le_bytes(),
        );
        body.extend_from_slice(&self.plain_len.to_le_bytes());
        body.extend_from_slice(&(self.compressed.len() as u64).to_le_bytes());
        body.extend_from_slice(&self.compressed);
        for end in self.ends.iter() {
            body.extend_from_slice(&end.to_le_bytes());
        }
        for words in self.words.iter() {
            body.extend_from_slice(&words.to_le_bytes());
        }
        body.extend(self.output_configs.iter().map(|&config| u8::from(config)));
        for units in self.units.iter() {
            body.extend_from_slice(&units.to_le_bytes());
        }
        for results in self.results.iter() {
            results.pack_into(&mut body);
        }
        assert_eq!(
            body.len() as u64,
            self.body_len(),
            "a cold block's body is as long as its measure"
        );
        body
    }

    pub(crate) fn index(&self, slot: u16) -> Option<&[u8]> {
        if let Some((index, messages)) = &self.shared {
            return index
                .get(messages[usize::from(slot)])
                .filter(|index| !index.is_empty());
        }
        let idx = usize::from(slot);
        let start = idx
            .checked_sub(1)
            .map_or(0, |prev| self.index_ends[prev] as usize);
        let index = &self.indexes[start..self.index_ends[idx] as usize];
        (!index.is_empty()).then_some(index)
    }

    pub(crate) fn is_known_empty(&self, slot: u16) -> bool {
        if let Some((index, messages)) = &self.shared {
            return index.is_known_empty(messages[usize::from(slot)]);
        }
        let idx = usize::from(slot);
        let start = idx
            .checked_sub(1)
            .map_or(0, |prev| self.index_ends[prev] as usize);
        self.known && start == self.index_ends[idx] as usize
    }

    pub(crate) fn known_index(&self, slot: u16) -> Option<&[u8]> {
        if let Some((index, messages)) = &self.shared {
            return index.get(messages[usize::from(slot)]);
        }
        let idx = usize::from(slot);
        let start = idx
            .checked_sub(1)
            .map_or(0, |prev| self.index_ends[prev] as usize);
        let index = &self.indexes[start..self.index_ends[idx] as usize];
        (self.known || !index.is_empty()).then_some(index)
    }

    fn derive(&self, plain: &[u8]) -> Derived {
        let text = std::str::from_utf8(plain).expect("cold block entries are UTF-8");
        let slots = 0..u16::try_from(self.ends.len()).expect("a cold block's slots fit u16");
        let (checks, pageds): (Vec<_>, Vec<_>) = slots
            .map(|slot| {
                let idx = usize::from(slot);
                let start = idx
                    .checked_sub(1)
                    .map_or(0, |prev| self.ends[prev] as usize);
                let json = &text[start..self.ends[idx] as usize];
                (
                    unclearable_check(&self.results[usize::from(slot)], json),
                    self.index(slot)
                        .and_then(|index| crate::agent::unpacked_paged(json, index)),
                )
            })
            .unzip();
        Derived {
            checks: checks.into_boxed_slice(),
            pageds: pageds.into_boxed_slice(),
            bash: memchr::memmem::find(plain, BASH.as_bytes()).is_some(),
        }
    }

    fn derived(&self) -> &Derived {
        self.derived.get_or_init(|| self.derive(&self.decompress()))
    }

    fn derived_from(&self, plain: &[u8]) {
        let _ = self.derived.get_or_init(|| self.derive(plain));
    }

    pub(crate) fn unpacked(&self, slot: u16) -> Option<(Option<u64>, Option<Arc<str>>)> {
        let derived = self.derived();
        let slot = usize::from(slot);
        Some((
            *derived.checks.get(slot)?,
            derived.pageds.get(slot)?.clone(),
        ))
    }

    pub(crate) fn may_hold_bash(self: &Arc<Self>) -> bool {
        if let Some(kept) = &self.body {
            return kept.bash;
        }
        if let Some(derived) = self.derived.get() {
            return derived.bash;
        }
        *self.bash.get_or_init(|| {
            self.with_plain(|plain| memchr::memmem::find(plain, BASH.as_bytes()).is_some())
        })
    }

    pub(crate) fn append_slots_bytes(
        &self,
        start_slot: u16,
        count: usize,
        thinking_kept: bool,
        out: &mut Vec<u8>,
    ) -> bool {
        let plain = self.decompress();
        let first = usize::from(start_slot);
        let mut prev = first
            .checked_sub(1)
            .map_or(0, |idx| self.ends[idx] as usize);
        let end_all = self.ends[first + count - 1] as usize;
        let span = &plain[prev..end_all];
        if memchr::memmem::find(span, br#""role":"system""#).is_some()
            || (!thinking_kept
                && (memchr::memmem::find(span, br#""type":"thinking""#).is_some()
                    || memchr::memmem::find(span, br#""type":"redacted_thinking""#).is_some()))
        {
            return false;
        }
        out.reserve(end_all - prev + count);
        for idx in first..first + count {
            let end = self.ends[idx] as usize;
            if !out.is_empty() {
                out.push(b',');
            }
            out.extend_from_slice(&plain[prev..end]);
            prev = end;
        }
        true
    }

    pub(crate) fn append_slots_to(
        self: &Arc<Self>,
        start_slot: u16,
        count: usize,
        out: &mut String,
        ranges: &mut Vec<std::ops::Range<usize>>,
    ) {
        self.with_plain(|plain| {
            let first = usize::from(start_slot);
            let base = first
                .checked_sub(1)
                .map_or(0, |idx| self.ends[idx] as usize);
            let end_all = self.ends[first + count - 1] as usize;
            let text =
                std::str::from_utf8(&plain[base..end_all]).expect("cold block entries are UTF-8");
            let mut prev = 0;
            out.reserve(end_all - base + count);
            ranges.reserve(count);
            for idx in first..first + count {
                let end = self.ends[idx] as usize - base;
                if !out.is_empty() {
                    out.push(',');
                }
                let s = out.len();
                out.push_str(&text[prev..end]);
                ranges.push(s..out.len());
                prev = end;
            }
        });
    }

    pub(crate) fn len_at(&self, slot: u16) -> usize {
        let idx = usize::from(slot);
        let start = idx
            .checked_sub(1)
            .map_or(0, |prev| self.ends[prev] as usize);
        self.ends[idx] as usize - start
    }

    pub(crate) fn json_at(self: &Arc<Self>, slot: u16) -> Arc<str> {
        self.with_json_at(slot, |json| Arc::from(json))
    }

    fn with_plain<R>(self: &Arc<Self>, read: impl FnOnce(&[u8]) -> R) -> R {
        COLD_PLAIN.with(|cell| {
            let mut cached = cell.borrow_mut();
            let hit = cached.as_ref().is_some_and(|(block, _)| {
                std::ptr::eq(block.as_ptr(), Arc::as_ptr(self)) && block.strong_count() > 0
            });
            if !hit {
                let plain = self.decompress();
                *cached = Some((Arc::downgrade(self), plain));
            }
            let (_, plain) = cached.as_ref().expect("cold plain cached");
            read(plain)
        })
    }

    pub(crate) fn with_json_at<R>(self: &Arc<Self>, slot: u16, read: impl FnOnce(&str) -> R) -> R {
        self.with_plain(|plain| read(self.slice(plain, slot)))
    }

    fn decompress(&self) -> Vec<u8> {
        let options = nanocode_zstd::DecoderOptions {
            max_output_size: Some(self.plain_len as usize),
            single_frame: true,
            ..nanocode_zstd::DecoderOptions::default()
        };
        let mut decoder = match self.dictionary.is_empty() {
            true => nanocode_zstd::StreamingDecoder::new(options),
            false => nanocode_zstd::StreamingDecoder::with_dictionary(
                options,
                std::borrow::Cow::Borrowed(self.dictionary),
            ),
        };
        decoder
            .push(&self.compressed)
            .expect("cold block frame decodes");
        decoder.finish().expect("cold block frame finishes");
        decoder.take_output()
    }

    fn slice<'a>(&self, plain: &'a [u8], slot: u16) -> &'a str {
        let idx = usize::from(slot);
        let start = idx
            .checked_sub(1)
            .map_or(0, |prev| self.ends[prev] as usize);
        let end = self.ends[idx] as usize;
        std::str::from_utf8(&plain[start..end]).expect("cold block entry is UTF-8")
    }

    fn get(&self, slot: u16) -> String {
        let plain = self.decompress();
        self.slice(&plain, slot).to_owned()
    }
}

const FOLD_KEEP_TAIL: usize = 16;

fn id_hash(id: &str) -> u64 {
    use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
    BuildHasherDefault::<DefaultHasher>::default().hash_one(id)
}

fn typed_results(message: &Message) -> Results {
    Results::of_iter(message.content.iter().filter_map(|block| match block {
        ContentBlock::ToolResult { tool_use_id, .. } => Some(id_hash(tool_use_id)),
        _ => None,
    }))
}

fn unclearable_check(results: &Results, json: &str) -> Option<u64> {
    matches!(results, Results::None).then(|| nanocode_backend_claude_client::message_check(json))
}

fn json_results(json: &str) -> Results {
    let mut results = Vec::new();
    for at in memchr::memmem::find_iter(json.as_bytes(), TOOL_USE_ID.as_bytes()) {
        let id = &json[at + TOOL_USE_ID.len()..];
        let Some(end) = id.find('"') else {
            return Results::Unknown;
        };
        let id = &id[..end];
        if id.contains('\\') {
            return Results::Unknown;
        }
        results.push(id_hash(id));
    }
    Results::of_iter(results.into_iter())
}

pub(crate) enum RestoredMessage {
    Typed(Message),
    Recorded(Arc<str>),
    Packed {
        json: Arc<str>,
        index: Arc<[u8]>,
    },
    Cold {
        block: Arc<ColdBlock>,
        slot: u16,
        index: Option<Arc<[u8]>>,
    },
}

impl RestoredMessage {
    pub(crate) fn message(&self) -> Message {
        match self {
            Self::Typed(message) => message.clone(),
            Self::Recorded(json) | Self::Packed { json, .. } => {
                serde_json::from_str(json).expect("a packed Claude message parses")
            }
            Self::Cold { block, slot, .. } => {
                serde_json::from_str(&block.json_at(*slot)).expect("a cold Claude message parses")
            }
        }
    }
}

impl Raw {
    fn sealable(&self) -> bool {
        self.index.as_deref().is_none_or(|index| !index.is_empty())
    }

    fn of(message: &Message) -> Self {
        let json: Arc<str> = serde_json::to_string(message)
            .expect("a Claude message serializes")
            .into();
        Self {
            words: crate::agent::json_words(&json),
            index: None,
            has_output_config: message.output_config.is_some(),
            results: typed_results(message),
            json,
        }
    }

    fn message(&self) -> std::borrow::Cow<'_, Message> {
        std::borrow::Cow::Owned(self.parsed())
    }

    fn answers(&self, hash: u64) -> bool {
        self.results.answers(hash)
    }

    fn parsed(&self) -> Message {
        serde_json::from_str(&self.json).expect("a packed Claude message parses")
    }
}

const COLD_SNAPSHOT: u8 = 6;

impl ColdRaw {
    fn index_into(&self, cache: &mut Option<(Arc<ColdBlock>, Vec<u8>)>, indexes: &mut Vec<u8>) {
        if let Some(index) = self.block.known_index(self.slot) {
            indexes.extend_from_slice(index);
            return;
        }
        let json = self.json_cached(cache);
        let parsed: Message = serde_json::from_str(&json).expect("a cold Claude message parses");
        if let Some(index) = crate::agent::packed_index(&json, &parsed) {
            indexes.extend_from_slice(&index);
        }
    }

    fn json(&self) -> String {
        self.block.get(self.slot)
    }

    fn parsed(&self) -> Message {
        serde_json::from_str(&self.json()).expect("a cold Claude message parses")
    }

    fn json_cached(&self, cache: &mut Option<(Arc<ColdBlock>, Vec<u8>)>) -> Arc<str> {
        self.json_in(cache).into()
    }

    fn json_in<'c>(&self, cache: &'c mut Option<(Arc<ColdBlock>, Vec<u8>)>) -> &'c str {
        if !cache
            .as_ref()
            .is_some_and(|(block, _)| Arc::ptr_eq(block, &self.block))
        {
            let plain = self.block.decompress();
            self.block.derived_from(&plain);
            *cache = Some((Arc::clone(&self.block), plain));
        }
        let (_, plain) = cache.as_ref().expect("cold cache populated");
        self.block.slice(plain, self.slot)
    }

    fn answers(&self, hash: u64) -> bool {
        self.results().answers(hash)
    }

    fn words(&self) -> u32 {
        self.block.words[usize::from(self.slot)]
    }

    fn has_output_config(&self) -> bool {
        self.block.output_configs[usize::from(self.slot)]
    }

    fn results(&self) -> &Results {
        &self.block.results[usize::from(self.slot)]
    }
}

const OUTPUT_CONFIG: &str = "\"output_config\":";

const PACKED_MESSAGE: u8 = 0;

const PACKED_INDEXED: u8 = 1;

const PACKED_DIGEST: u8 = 2;

const PACKED_WIRE_SEED: u8 = 3;

const PACKED_COLD_BLOCK: u8 = 4;

const PACKED_COLD_SLOT: u8 = 5;

const UNPACK_BUFFER: usize = 256 * 1024;

const PACKED_SECTIONED: u8 = 6;

mod sections;

struct Unpacking<'r> {
    seq: u64,
    reader: &'r mut dyn PackRead,
    buffer: Vec<u8>,
    at: usize,
}

impl Unpacking<'_> {
    fn malformed(&self, what: &str) -> FoldError {
        FoldError::Decode {
            seq: self.seq,
            reason: format!("a packed Claude fold has no {what}"),
        }
    }

    fn remaining(&self) -> u64 {
        (self.buffer.len() - self.at) as u64 + self.reader.remaining()
    }

    fn buffered(&mut self, count: usize, what: &str) -> Result<bool, FoldError> {
        if count as u64 > self.remaining() {
            return Err(self.malformed(what));
        }
        if self.buffer.len() - self.at >= count {
            return Ok(true);
        }
        if count > UNPACK_BUFFER {
            return Ok(false);
        }
        self.buffer.drain(..self.at);
        self.at = 0;
        let held = self.buffer.len();
        let wanted = (UNPACK_BUFFER - held)
            .min(usize::try_from(self.reader.remaining()).unwrap_or(usize::MAX));
        self.buffer.resize(held + wanted, 0);
        self.reader.read_exact(&mut self.buffer[held..])?;
        Ok(true)
    }

    fn take(&mut self, count: usize, what: &str) -> Result<Vec<u8>, FoldError> {
        if self.buffered(count, what)? {
            let taken = self.buffer[self.at..self.at + count].to_vec();
            self.at += count;
            return Ok(taken);
        }
        let mut taken = Vec::with_capacity(count);
        taken.extend_from_slice(&self.buffer[self.at..]);
        self.at = self.buffer.len();
        let rest = taken.len();
        taken.resize(count, 0);
        self.reader.read_exact(&mut taken[rest..])?;
        Ok(taken)
    }

    fn take_into(&mut self, count: usize, what: &str, out: &mut Vec<u8>) -> Result<(), FoldError> {
        if self.buffered(count, what)? {
            out.extend_from_slice(&self.buffer[self.at..self.at + count]);
            self.at += count;
            return Ok(());
        }
        out.extend_from_slice(&self.buffer[self.at..]);
        let rest = count - (self.buffer.len() - self.at);
        self.at = self.buffer.len();
        let held = out.len();
        out.resize(held + rest, 0);
        self.reader.read_exact(&mut out[held..])?;
        Ok(())
    }

    fn cold_message(&mut self, cold: &mut ColdBuilder) -> Result<Option<Raw>, FoldError> {
        let words = u32::from_le_bytes(self.array("message words")?);
        let length = self.length("message")?;
        let start = cold.plain.len();
        self.take_into(length, "message", &mut cold.plain)?;
        let json = match std::str::from_utf8(&cold.plain[start..]) {
            Ok(json) => json,
            Err(error) => return Err(self.utf8("message", error)),
        };
        if !json.starts_with('{') || !json.ends_with('}') {
            return Err(self.malformed("message object"));
        }
        let has_output_config =
            memchr::memmem::find(json.as_bytes(), OUTPUT_CONFIG.as_bytes()).is_some();
        let results = json_results(json);
        let length = self.length("message index")?;
        if length == 0 {
            let json = Arc::from(json);
            cold.plain.truncate(start);
            return Ok(Some(Raw {
                json,
                words,
                index: Some(Arc::from([])),
                has_output_config,
                results,
            }));
        }
        let index_start = cold.indexes.len();
        self.take_into(length, "message index", &mut cold.indexes)?;
        cold.checks.push(unclearable_check(&results, json));
        cold.pageds.push(crate::agent::unpacked_paged(
            json,
            &cold.indexes[index_start..],
        ));
        cold.close_slot(words, has_output_config, results);
        Ok(None)
    }

    fn finish(&mut self, mut fold: ClaudeFold, count: usize) -> Result<ClaudeFold, FoldError> {
        if self.remaining() > 0 {
            let [tag] = self.array("wire seed tag")?;
            if tag != PACKED_WIRE_SEED {
                return Err(self.malformed("end after its messages"));
            }
            let length = self.length("wire seed")?;
            fold.wire_seed = Some(Arc::from(self.take(length, "wire seed")?));
        }
        if self.remaining() > 0 {
            return Err(self.malformed("end after its messages"));
        }
        assert_eq!(
            fold.messages.len(),
            count,
            "an unpacked fold holds every message"
        );
        Ok(fold)
    }

    fn u32(&mut self, what: &str) -> Result<u32, FoldError> {
        self.array(what).map(u32::from_le_bytes)
    }

    fn words32(&mut self, count: usize, what: &str) -> Result<Box<[u32]>, FoldError> {
        if (count as u64).saturating_mul(4) > self.remaining() {
            return Err(self.malformed(what));
        }
        (0..count).map(|_| self.u32(what)).collect()
    }

    fn results(&mut self) -> Result<Results, FoldError> {
        let [kind] = self.array("cold results")?;
        Ok(match kind {
            0 => Results::Unknown,
            1 => Results::None,
            2 => Results::One(u64::from_le_bytes(self.array("cold result")?)),
            3 => {
                let count = self.u32("cold result count")? as usize;
                if count < 2 || (count as u64).saturating_mul(8) > self.remaining() {
                    return Err(self.malformed("cold results"));
                }
                let many = (0..count)
                    .map(|_| self.array("cold result").map(u64::from_le_bytes))
                    .collect::<Result<Vec<_>, _>>()?;
                Results::Many(Box::new(many))
            }
            _ => return Err(self.malformed("known cold results")),
        })
    }

    fn cold_block(&mut self) -> Result<ColdBlock, FoldError> {
        Ok(ColdBlock {
            columns: OnceLock::from(self.cold_columns()?),
            body: None,
            indexes: Box::default(),
            index_ends: Box::default(),
            known: true,
            derived: OnceLock::new(),
            bash: OnceLock::new(),
            dictionary: &[],
            shared: None,
        })
    }

    fn cold_columns(&mut self) -> Result<Columns, FoldError> {
        let entries = self.u32("cold block slots")? as usize;
        let plain_len = self.u32("cold block length")?;
        if entries == 0 || entries > usize::from(u16::MAX) || entries as u64 > self.remaining() {
            return Err(self.malformed("cold block slots"));
        }
        let length = self.length("cold block frame")?;
        let compressed = self.take(length, "cold block frame")?.into_boxed_slice();
        let ends = self.words32(entries, "cold block ends")?;
        if ends.windows(2).any(|pair| pair[0] > pair[1])
            || ends.last().is_some_and(|&end| end != plain_len)
        {
            return Err(self.malformed("cold block ends"));
        }
        let words = self.words32(entries, "cold block words")?;
        if (entries as u64) > self.remaining() {
            return Err(self.malformed("cold block output configs"));
        }
        let output_configs = (0..entries)
            .map(|_| {
                self.array::<1>("cold block output config")
                    .map(|[byte]| byte != 0)
            })
            .collect::<Result<Box<[bool]>, _>>()?;
        let units = self.words32(entries, "cold block units")?;
        let results = (0..entries)
            .map(|_| self.results())
            .collect::<Result<Box<[Results]>, _>>()?;
        Ok(Columns {
            compressed,
            ends,
            plain_len,
            words,
            output_configs,
            results,
            units,
        })
    }

    fn tagged(&mut self, tag: u8) -> Result<Kept, FoldError> {
        match tag {
            PACKED_INDEXED => Ok(Kept::Indexed(None)),
            PACKED_DIGEST => {
                self.array::<32>("message digest")?;
                Ok(Kept::Indexed(None))
            }
            _ => Err(self.malformed("known message tag")),
        }
    }

    fn array<const N: usize>(&mut self, what: &str) -> Result<[u8; N], FoldError> {
        if !self.buffered(N, what)? {
            return Err(self.malformed(what));
        }
        let mut array = [0; N];
        array.copy_from_slice(&self.buffer[self.at..self.at + N]);
        self.at += N;
        Ok(array)
    }

    fn length(&mut self, what: &str) -> Result<usize, FoldError> {
        let length = u64::from_le_bytes(self.array(what)?);
        usize::try_from(length).map_err(|_| self.malformed(what))
    }

    fn utf8(&self, what: &str, error: std::str::Utf8Error) -> FoldError {
        FoldError::Decode {
            seq: self.seq,
            reason: format!("a packed Claude {what} is not UTF-8: {error}"),
        }
    }

    fn text(&mut self, what: &str) -> Result<Arc<str>, FoldError> {
        let length = self.length(what)?;
        if self.buffered(length, what)? {
            let bytes = &self.buffer[self.at..self.at + length];
            let text = std::str::from_utf8(bytes).map_err(|error| self.utf8(what, error))?;
            let text = Arc::from(text);
            self.at += length;
            return Ok(text);
        }
        let bytes = self.take(length, what)?;
        String::from_utf8(bytes)
            .map(Arc::from)
            .map_err(|error| self.utf8(what, error.utf8_error()))
    }

    fn kept(&mut self, tag: u8) -> Result<Kept, FoldError> {
        match tag {
            PACKED_MESSAGE => {
                let words = u32::from_le_bytes(self.array("message words")?);
                let json = self.text("message")?;
                if !json.starts_with('{') || !json.ends_with('}') {
                    return Err(self.malformed("message object"));
                }
                let length = self.length("message index")?;
                let index = self.take(length, "message index")?;
                Ok(Kept::Raw(Box::new(Raw {
                    json: Arc::clone(&json),
                    words,
                    index: Some(Arc::from(index)),
                    has_output_config: memchr::memmem::find(
                        json.as_bytes(),
                        OUTPUT_CONFIG.as_bytes(),
                    )
                    .is_some(),
                    results: json_results(&json),
                })))
            }
            tag => self.tagged(tag),
        }
    }
}

#[derive(Clone, Debug, Default)]
struct Memo {
    units: OnceLock<u64>,
    words: Option<u32>,
}

#[derive(Deserialize, Serialize)]
struct IndexedKept {
    digest: Option<Digest>,
}

impl Serialize for Kept {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Message(boxed) => boxed.0.serialize(serializer),
            Self::Raw(raw) => serde_json::from_str::<&RawValue>(&raw.json)
                .map_err(serde::ser::Error::custom)?
                .serialize(serializer),
            Self::Cold(cold) => {
                let json = cold.json();
                serde_json::from_str::<&RawValue>(&json)
                    .map_err(serde::ser::Error::custom)?
                    .serialize(serializer)
            }
            Self::Indexed(_) => IndexedKept { digest: None }.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Kept {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = <&RawValue>::deserialize(deserializer)?;
        let json = raw.get();
        if let Ok(message) = serde_json::from_str::<Message>(json) {
            let memo = Memo {
                units: OnceLock::from(units(json.as_bytes())),
                words: Some(crate::agent::json_words(json)),
            };
            return Ok(Self::Message(Box::new((message, memo))));
        }
        serde_json::from_str::<IndexedKept>(json).map_err(serde::de::Error::custom)?;
        Ok(Self::Indexed(None))
    }
}

impl Kept {
    fn own_index(&self) -> Option<&[u8]> {
        match self {
            Self::Raw(raw) => raw.index.as_deref(),
            Self::Cold(cold) => cold.block.known_index(cold.slot),
            Self::Message(_) | Self::Indexed(_) => None,
        }
    }

    fn of(message: Message) -> Self {
        Self::Raw(Box::new(Raw::of(&message)))
    }

    fn message(&self) -> Option<std::borrow::Cow<'_, Message>> {
        match self {
            Self::Message(boxed) => Some(std::borrow::Cow::Borrowed(&boxed.0)),
            Self::Raw(raw) => Some(raw.message()),
            Self::Cold(cold) => Some(std::borrow::Cow::Owned(cold.parsed())),
            Self::Indexed(_) => None,
        }
    }

    fn owned(&self) -> Option<Message> {
        self.message().map(std::borrow::Cow::into_owned)
    }

    fn output_config(&self) -> Option<crate::OutputConfig> {
        match self {
            Self::Message(boxed) => boxed.0.output_config.clone(),
            Self::Raw(raw) => match raw.has_output_config {
                true => raw.parsed().output_config,
                false => None,
            },
            Self::Cold(cold) => match cold.has_output_config() {
                true => cold.parsed().output_config,
                false => None,
            },
            Self::Indexed(_) => None,
        }
    }

    fn into_message(self) -> Option<Message> {
        match self {
            Self::Message(boxed) => Some(boxed.0),
            Self::Raw(raw) => Some(raw.parsed()),
            Self::Cold(cold) => Some(cold.parsed()),
            Self::Indexed(_) => None,
        }
    }

    fn digest(&self, cache: &mut Option<(Arc<ColdBlock>, Vec<u8>)>) -> Option<Digest> {
        match self {
            Self::Message(boxed) => Some(message_digest(&boxed.0)),
            Self::Raw(raw) => Some(Digest::of(raw.json.as_bytes())),
            Self::Cold(cold) => Some(Digest::of(cold.json_in(cache).as_bytes())),
            Self::Indexed(digest) => digest.as_deref().copied(),
        }
    }

    fn restored(&self) -> Option<(RestoredMessage, Option<u32>, Option<Arc<str>>)> {
        match self {
            Self::Message(boxed) => {
                Some((RestoredMessage::Typed(boxed.0.clone()), boxed.1.words, None))
            }
            Self::Raw(raw) => {
                let message = match &raw.index {
                    Some(index) if index.is_empty() => {
                        RestoredMessage::Recorded(Arc::clone(&raw.json))
                    }
                    Some(index) => RestoredMessage::Packed {
                        json: Arc::clone(&raw.json),
                        index: Arc::clone(index),
                    },
                    None => {
                        let parsed = raw.parsed();
                        match crate::agent::packed_index(&raw.json, &parsed) {
                            Some(index) => RestoredMessage::Packed {
                                json: Arc::clone(&raw.json),
                                index: index.into(),
                            },
                            None => RestoredMessage::Typed(parsed),
                        }
                    }
                };
                Some((message, Some(raw.words), Some(Arc::clone(&raw.json))))
            }
            Self::Cold(cold) => {
                let (message, record) = if cold.block.is_known_empty(cold.slot) {
                    let json = cold.block.json_at(cold.slot);
                    (RestoredMessage::Recorded(Arc::clone(&json)), Some(json))
                } else {
                    (
                        RestoredMessage::Cold {
                            block: Arc::clone(&cold.block),
                            slot: cold.slot,
                            index: None,
                        },
                        None,
                    )
                };
                Some((message, Some(cold.words()), record))
            }
            Self::Indexed(_) => None,
        }
    }

    fn measure(
        &self,
        cache: &mut Option<(Arc<ColdBlock>, Vec<u8>)>,
        indexes: &mut Vec<u8>,
    ) -> Result<u64, FoldError> {
        let (json, index) = match self {
            Self::Indexed(_) => return Ok(1),
            Self::Message(boxed) => {
                let json: Arc<str> = serde_json::to_string(&boxed.0)
                    .map_err(|error| FoldError::Encode(error.to_string()))?
                    .into();
                let index = crate::agent::packed_index(&json, &boxed.0);
                (json.len(), index)
            }
            Self::Raw(raw) => {
                if let Some(index) = &raw.index {
                    indexes.extend_from_slice(index);
                    return Ok((1 + 4 + 8 + raw.json.len() + 8 + index.len()) as u64);
                }
                let index = crate::agent::packed_index(&raw.json, &raw.parsed());
                (raw.json.len(), index)
            }
            Self::Cold(cold) => match cold.block.known_index(cold.slot) {
                Some(index) => {
                    indexes.extend_from_slice(index);
                    let json = cold.block.len_at(cold.slot);
                    return Ok((1 + 4 + 8 + json + 8 + index.len()) as u64);
                }
                None => {
                    let json = cold.json_cached(cache);
                    let parsed: Message =
                        serde_json::from_str(&json).expect("a cold Claude message parses");
                    (json.len(), crate::agent::packed_index(&json, &parsed))
                }
            },
        };
        let index = index.as_deref().unwrap_or_default();
        indexes.extend_from_slice(index);
        Ok((1 + 4 + 8 + json + 8 + index.len()) as u64)
    }

    fn pack_with(
        &self,
        cache: &mut Option<(Arc<ColdBlock>, Vec<u8>)>,
        index: &[u8],
        write: &mut dyn FnMut(&[u8]) -> Result<(), FoldError>,
    ) -> Result<(), FoldError> {
        let (json, words): (std::borrow::Cow<'_, str>, u32) = match self {
            Self::Indexed(_) => return write(&[PACKED_INDEXED]),
            Self::Message(boxed) => {
                let (message, memo) = &**boxed;
                let json = serde_json::to_string(message)
                    .map_err(|error| FoldError::Encode(error.to_string()))?;
                let words = memo
                    .words
                    .unwrap_or_else(|| crate::agent::json_words(&json));
                (std::borrow::Cow::Owned(json), words)
            }
            Self::Raw(raw) => (std::borrow::Cow::Borrowed(&*raw.json), raw.words),
            Self::Cold(cold) => (
                std::borrow::Cow::Borrowed(cold.json_in(cache)),
                cold.words(),
            ),
        };
        let mut head = [0_u8; 1 + 4 + 8];
        head[0] = PACKED_MESSAGE;
        head[1..5].copy_from_slice(&words.to_le_bytes());
        head[5..].copy_from_slice(&(json.len() as u64).to_le_bytes());
        write(&head)?;
        write(json.as_bytes())?;
        write(&(index.len() as u64).to_le_bytes())?;
        write(index)
    }

    fn units(&self) -> Option<u64> {
        let (message, memo) = match self {
            Self::Message(boxed) => (&boxed.0, &boxed.1),
            Self::Raw(raw) => return Some(units(raw.json.as_bytes())),
            Self::Cold(cold) => return Some(u64::from(cold.block.units[usize::from(cold.slot)])),
            Self::Indexed(_) => return None,
        };
        Some(*memo.units.get_or_init(|| {
            let mut counted = Units(0);
            serde_json::to_writer(&mut counted, message).expect("a Claude message serializes");
            counted.0
        }))
    }
}

fn units(bytes: &[u8]) -> u64 {
    if bytes.is_ascii() {
        return bytes.len() as u64;
    }
    let units = bytes
        .iter()
        .map(|byte| u64::from(byte & 0xC0 != 0x80) + u64::from(*byte >= 0xF0))
        .sum::<u64>();
    assert!(
        units <= 2 * bytes.len() as u64,
        "a byte is at most two UTF-16 units"
    );
    units
}

pub(crate) fn message_digest(message: &Message) -> Digest {
    let json = serde_json::to_string(message).expect("a Claude message serializes");
    let digest = Digest::of(json.as_bytes());
    assert_ne!(json.len(), 0, "a serialized message has bytes");
    assert!(json.starts_with('{'), "a serialized message is an object");
    digest
}

pub(crate) struct Packing {
    skeleton: String,
    indexes: Vec<u8>,
    ends: Vec<usize>,
    borrowed: Vec<bool>,
    cold: bool,
    pub(crate) len: u64,
}

#[derive(Default)]
struct StoredCold {
    blocks: Vec<(ColdBlock, Vec<u8>, Vec<u32>)>,
    places: Vec<(usize, usize, u16)>,
}

impl StoredCold {
    fn read(&mut self, reader: &mut Unpacking<'_>, tag: u8, at: usize) -> Result<(), FoldError> {
        let ordinal = match tag {
            PACKED_COLD_BLOCK => {
                let block = reader.cold_block()?;
                let slots = block.ends.len();
                self.blocks
                    .push((block, Vec::new(), Vec::with_capacity(slots)));
                self.blocks.len() - 1
            }
            _ => reader.u32("cold block ordinal")? as usize,
        };
        let slot = u16::from_le_bytes(reader.array("cold slot")?);
        let length = reader.length("cold slot index")?;
        let Some((block, indexes, index_ends)) = self.blocks.get_mut(ordinal) else {
            return Err(reader.malformed("cold block before its slots"));
        };
        if usize::from(slot) < index_ends.len() || usize::from(slot) >= block.ends.len() {
            return Err(reader.malformed("cold slots in order inside their block"));
        }
        let held = u32::try_from(indexes.len()).expect("cold block indexes fit u32");
        index_ends.resize(usize::from(slot), held);
        reader.take_into(length, "cold slot index", indexes)?;
        index_ends.push(u32::try_from(indexes.len()).expect("cold block indexes fit u32"));
        self.places.push((at, ordinal, slot));
        Ok(())
    }

    fn place(self, messages: &mut [Kept]) {
        let blocks = self
            .blocks
            .into_iter()
            .map(|(mut block, indexes, mut index_ends)| {
                let held = u32::try_from(indexes.len()).expect("cold block indexes fit u32");
                index_ends.resize(block.ends.len(), held);
                block.indexes = indexes.into_boxed_slice();
                block.index_ends = index_ends.into_boxed_slice();
                Arc::new(block)
            })
            .collect::<Vec<_>>();
        for (at, ordinal, slot) in self.places {
            messages[at] = Kept::Cold(ColdRaw {
                block: Arc::clone(&blocks[ordinal]),
                slot,
            });
        }
    }
}

struct Units(u64);

impl std::io::Write for Units {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += units(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) const PENDING_AFTER: &str = "accepted_after_model_call_index";

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct ClaudeFold {
    template: Option<Template>,
    messages: Vec<Kept>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    indexed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    settled: Vec<ContentBlock>,
    previous_message_id: Option<String>,
    container: Option<String>,
    inputs: VecDeque<Queued>,
    nested: BTreeSet<String>,
    abandoned: BTreeSet<String>,
    phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open: Option<Open>,
    #[serde(default, skip_serializing_if = "ClaudeCourse::is_initial")]
    course: ClaudeCourse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tasks: Option<Value>,
    #[serde(default, skip_serializing_if = "CodeCalls::is_empty")]
    code_calls: CodeCalls,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    continuing: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    answered: Option<Answered>,
    #[serde(default, skip_serializing_if = "is_zero")]
    rapid: u8,
    #[serde(default, skip_serializing_if = "is_zero")]
    rounds: u8,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    steers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    unplaced: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pending: BTreeMap<String, PendingSteer>,
    #[serde(skip)]
    cold_sealed: usize,
    #[serde(skip)]
    cold_pending: usize,
    #[serde(skip)]
    result_hashes: HashSet<u64>,
    #[serde(skip)]
    all_results_known: bool,
    #[serde(skip)]
    wire_seed: Option<Arc<[u8]>>,
    #[serde(skip)]
    wire_body: Option<Arc<[u8]>>,
    #[serde(skip)]
    digests_from: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct PendingSteer {
    pub(crate) turn: String,
    pub(crate) input: String,
    pub(crate) after: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Answered {
    at: usize,
    tools: bool,
    tokens: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    coursed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stop: Option<StopReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stop_details: Option<Value>,
}

pub(crate) enum SteerReceipt<'a> {
    Placed(&'a str),
    Unplaced(&'a str),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Open {
    turn: String,
    calls: u32,
    #[serde(default, skip_serializing_if = "is_zero")]
    anchor: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Lasting {
    #[serde(default, skip_serializing_if = "VecDeque::is_empty")]
    inputs: VecDeque<Queued>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    nested: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    abandoned: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open: Option<Open>,
    #[serde(default, skip_serializing_if = "ClaudeCourse::is_initial")]
    course: ClaudeCourse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tasks: Option<Value>,
    #[serde(default, skip_serializing_if = "CodeCalls::is_empty")]
    code_calls: CodeCalls,
    #[serde(default, skip_serializing_if = "is_zero")]
    rapid: u8,
}

pub(crate) struct Restored {
    pub(crate) messages: Vec<RestoredMessage>,
    pub(crate) words: Vec<Option<u32>>,
    pub(crate) records: Vec<Option<Arc<str>>>,
    pub(crate) round: Vec<(String, Option<ContentBlock>)>,
    pub(crate) previous_message_id: Option<String>,
    pub(crate) container: Option<String>,
    pub(crate) open: Option<(String, u32)>,
    pub(crate) steers: Vec<(String, PendingSteer)>,
    pub(crate) model: Option<String>,
    pub(crate) effort: Option<crate::Effort>,
    pub(crate) summary: Option<String>,
    pub(crate) tokens: u64,
    pub(crate) settled: bool,
    pub(crate) answer: Option<(StopReason, Option<Value>)>,
    pub(crate) wire_seed: Option<Arc<[u8]>>,
    pub(crate) wire_body: Option<Arc<[u8]>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Queued {
    turn: String,
    message: Message,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    steer: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Template {
    request: MessagesRequest,
    tool_result_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rendering: Option<Rendering>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) struct Rendering {
    pub(crate) policy: RenderPolicy,
    pub(crate) wire_profile: FrozenWireProfile,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    #[default]
    Ready,
    Compacting {
        retained: u32,
    },
    Replacing {
        messages: Vec<Message>,
        container: Option<String>,
        lasting: Box<Lasting>,
    },
    Tools {
        model_out: u64,
        assistant: usize,
        calls: Vec<Call>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Call {
    id: String,
    name: String,
    block: u32,
    intended: bool,
    output: bool,
    result: Option<ContentBlock>,
}

pub(crate) struct OpenCall<'a> {
    pub(crate) block: BlockRef,
    pub(crate) name: &'a str,
    pub(crate) intended: bool,
    pub(crate) output: bool,
}

#[derive(Deserialize)]
struct Legacy {
    #[serde(default)]
    snapshot: Option<LegacySnapshot>,
    #[serde(default)]
    conversation: Option<LegacyConversation>,
    #[serde(default)]
    template: Option<MessagesRequest>,
    #[serde(default, deserialize_with = "crate::agent::stored_messages")]
    pending: Vec<Message>,
}

#[derive(Deserialize)]
struct LegacySnapshot {
    conversation: LegacyConversation,
}

#[derive(Deserialize)]
struct LegacyConversation {
    #[serde(default, deserialize_with = "crate::agent::stored_messages")]
    messages: Vec<Message>,
    #[serde(default)]
    summary: String,
    #[serde(default)]
    previous_message_id: Option<String>,
    #[serde(default)]
    container: Option<String>,
}

#[derive(Serialize)]
struct Undecided<'a> {
    messages: &'a [Kept],
}

#[derive(Serialize)]
struct IndexedRequest<'a> {
    request: &'a MessagesRequest,
    messages: &'a [Kept],
}

fn within(queued: &Message, message: &Message) -> Option<std::ops::Range<usize>> {
    if queued.role != message.role || queued.output_config != message.output_config {
        return None;
    }
    let width = queued.content.len();
    let spare = message.content.len().checked_sub(width)?;
    (0..=spare)
        .map(|at| at..at + width)
        .find(|within| message.content[within.clone()] == queued.content[..])
}

fn rejected(seq: u64, reason: impl Into<String>) -> FoldError {
    FoldError::Rejected {
        seq,
        reason: reason.into(),
    }
}

fn decode<T: serde::de::DeserializeOwned>(
    seq: u64,
    what: &str,
    json: &RawValue,
) -> Result<T, FoldError> {
    serde_json::from_str(json.get()).map_err(|error| FoldError::Decode {
        seq,
        reason: format!("Claude {what} does not decode: {error}"),
    })
}

const fn is_thinking(block: &ContentBlock) -> bool {
    matches!(
        block,
        ContentBlock::Thinking { .. } | ContentBlock::RedactedThinking { .. }
    )
}

const SUMMARY_SEPARATOR: &str = "\n\n";
const SETTLED_ROUND: usize = 2;

fn summarized(summary: &str, messages: Vec<Message>) -> Vec<Message> {
    let mut packed = vec![Message::text(
        Role::User,
        format!(
            "{}{SUMMARY_SEPARATOR}{summary}",
            crate::agent::COMPACT_CONTINUED
        ),
    )];
    packed.extend(messages.into_iter().filter_map(|mut message| {
        message.content.retain(|block| !is_thinking(block));
        (!message.content.is_empty() || message.is_effort_update()).then_some(message)
    }));
    packed
}

impl DurableFold for ClaudeFold {
    const FAMILY: &'static str = "claude";
    const FORMAT: u32 = 3;
    type Decision = ClaudeDecision;

    fn apply(&mut self, seq: u64, fact: Seen<'_, ClaudeDecision>) -> Result<(), FoldError> {
        match fact {
            Fact::Base(base) => self.base(seq, &base),
            Fact::Input(input) => self.input(seq, &input),
            Fact::ModelOut(out) => self.model_out(seq, &out),
            Fact::Intent(intent) => self.intent(seq, &intent),
            Fact::EffectResult(result) => self.effect_result(seq, &result),
            Fact::Decision(decision) => self.decision(seq, decision),
            Fact::Marker(Marker::Status {
                turn,
                status: TurnStatus::Finished { .. },
            }) => {
                self.inputs.retain(|queued| queued.turn != turn);
                if self.open.as_ref().is_some_and(|open| open.turn == turn) {
                    self.open = None;
                }
                Ok(())
            }
            Fact::Marker(_) => Ok(()),
        }
    }

    fn request(&self) -> Result<Vec<u8>, FoldError> {
        if let Some(Template {
            request,
            rendering: Some(rendering),
            ..
        }) = &self.template
        {
            return self.render(request, rendering);
        }
        let encoded = match &self.template {
            Some(template) => {
                let mut request = template.request.clone();
                request.container.clone_from(&self.container);
                if request.diagnostics.is_some() {
                    request.diagnostics =
                        Some(serde_json::json!({"previous_message_id": self.previous_message_id}));
                }
                match self.indexed {
                    true => serde_json::to_vec(&IndexedRequest {
                        request: &request,
                        messages: &self.messages,
                    }),
                    false => {
                        request.messages = self.messages.iter().filter_map(Kept::owned).collect();
                        serde_json::to_vec(&request)
                    }
                }
            }
            None => serde_json::to_vec(&Undecided {
                messages: &self.messages,
            }),
        };
        encoded.map_err(|error| FoldError::Encode(error.to_string()))
    }

    fn pack(&self) -> Result<Option<Vec<u8>>, FoldError> {
        let packing = self.measure()?;
        let mut packed = Vec::with_capacity(usize::try_from(packing.len).unwrap_or(0));
        self.pack_with(&packing, &mut |bytes| {
            packed.extend_from_slice(bytes);
            Ok(())
        })?;
        assert_eq!(
            packed.len() as u64,
            packing.len,
            "a packed fold is as long as its measure"
        );
        Ok(Some(packed))
    }

    fn unpack(seq: u64, packed: &[u8]) -> Result<Self, FoldError> {
        let mut packed = packed;
        let fold = Self::unpack_from(seq, &mut packed)?;
        if !packed.is_empty() {
            return Err(FoldError::Decode {
                seq,
                reason: "a packed Claude fold has no end after its messages".to_owned(),
            });
        }
        Ok(fold)
    }

    fn unpack_from(seq: u64, packed: &mut dyn PackRead) -> Result<Self, FoldError> {
        let mut reader = Unpacking {
            seq,
            reader: packed,
            buffer: Vec::with_capacity(UNPACK_BUFFER),
            at: 0,
        };
        let skeleton = reader.text("skeleton")?;
        let mut fold: Self =
            serde_json::from_str(&skeleton).map_err(|error| FoldError::Decode {
                seq,
                reason: format!("a packed Claude skeleton does not decode: {error}"),
            })?;
        drop(skeleton);
        if !fold.messages.is_empty() {
            return Err(reader.malformed("skeleton without messages"));
        }
        fold.wire_body = reader.reader.section(crate::durability::v7::WIRE_BODY_KIND);
        let count = reader.length("message count")?;
        if count > 0
            && reader.buffered(1, "message tag")?
            && reader.buffer[reader.at] == PACKED_SECTIONED
        {
            reader.at += 1;
            let section = reader
                .reader
                .section(sections::KIND)
                .ok_or_else(|| reader.malformed("cold section"))?;
            fold.messages = sections::restore(seq, &section, count)?;
            return reader.finish(fold, count);
        }
        if count as u64 > reader.remaining() {
            return Err(reader.malformed("tag for every message"));
        }
        fold.messages.reserve_exact(count);
        let tail = count.saturating_sub(FOLD_KEEP_TAIL);
        let mut cold = ColdBuilder::default();
        let mut stored = StoredCold::default();
        for at in 0..count {
            if at == tail {
                fold.cold_pending = cold.unseal_into(&mut fold.messages);
            }
            let [tag] = reader.array("message tag")?;
            match tag {
                PACKED_MESSAGE if at < tail => match reader.cold_message(&mut cold)? {
                    Some(raw) => fold.messages.push(Kept::Raw(Box::new(raw))),
                    None => {
                        cold.places.push(at);
                        fold.messages.push(Kept::Indexed(None));
                        if cold.is_full() {
                            cold.seal_into(&mut fold.messages);
                            fold.cold_sealed = at + 1;
                        }
                    }
                },
                PACKED_COLD_BLOCK | PACKED_COLD_SLOT => {
                    stored.read(&mut reader, tag, at)?;
                    fold.messages.push(Kept::Indexed(None));
                }
                tag => {
                    let kept = reader.kept(tag)?;
                    if let Kept::Raw(raw) = &kept {
                        fold.cold_pending += raw.json.len();
                    }
                    fold.messages.push(kept);
                }
            }
        }
        drop(cold);
        stored.place(&mut fold.messages);
        reader.finish(fold, count)
    }
}

impl ClaudeFold {
    fn skeleton(&self) -> Self {
        Self {
            template: self.template.clone(),
            messages: Vec::new(),
            indexed: self.indexed,
            settled: self.settled.clone(),
            previous_message_id: self.previous_message_id.clone(),
            container: self.container.clone(),
            inputs: self.inputs.clone(),
            nested: self.nested.clone(),
            abandoned: self.abandoned.clone(),
            phase: self.phase.clone(),
            open: self.open.clone(),
            course: self.course.clone(),
            tasks: self.tasks.clone(),
            code_calls: self.code_calls.clone(),
            continuing: self.continuing,
            answered: self.answered.clone(),
            rapid: self.rapid,
            rounds: self.rounds,
            steers: self.steers.clone(),
            unplaced: self.unplaced.clone(),
            pending: self.pending.clone(),
            cold_sealed: 0,
            cold_pending: 0,
            result_hashes: HashSet::new(),
            all_results_known: false,
            wire_seed: None,
            wire_body: None,
            digests_from: 0,
        }
    }

    fn render(
        &self,
        template: &MessagesRequest,
        rendering: &Rendering,
    ) -> Result<Vec<u8>, FoldError> {
        if self.indexed {
            return Err(FoldError::Encode(
                "an indexed Claude fold keeps no messages to render".into(),
            ));
        }
        let mut request = template.clone();
        request.container.clone_from(&self.container);
        if request.diagnostics.is_some() {
            request.diagnostics =
                Some(serde_json::json!({"previous_message_id": self.previous_message_id}));
        }
        let messages = self.messages.iter().filter_map(Kept::owned).collect();
        crate::agent::rendered_body(
            &rendering.policy,
            &rendering.wire_profile,
            request,
            messages,
        )
        .map(String::into_bytes)
        .map_err(|error| FoldError::Encode(error.to_string()))
    }

    pub(crate) fn suspended(&self) -> bool {
        matches!(self.phase, Phase::Ready)
            && !self.indexed
            && self
                .messages
                .iter()
                .filter_map(Kept::message)
                .next_back()
                .is_some_and(|message| message.role != Role::Assistant)
    }

    pub(crate) fn forget_last_message(&mut self) {
        assert!(
            crate::sim::mutated(crate::sim::Mutation::PendingWireDrops),
            "only the pending_wire_drops mutation forgets a folded message"
        );
        self.messages.pop();
        self.reset_cold();
    }

    pub(crate) fn resumed_wire(&self) -> Result<Option<crate::PreparedWire>, FoldError> {
        let Some(Template {
            request,
            rendering: Some(rendering),
            ..
        }) = &self.template
        else {
            return Ok(None);
        };
        if self.indexed || !matches!(self.phase, Phase::Ready) {
            return Ok(None);
        }
        let mut request = request.clone();
        request.container.clone_from(&self.container);
        if request.diagnostics.is_some() {
            request.diagnostics =
                Some(serde_json::json!({"previous_message_id": self.previous_message_id}));
        }
        let messages = self.messages.iter().filter_map(Kept::owned).collect();
        crate::agent::rendered_wire(
            &rendering.policy,
            &rendering.wire_profile,
            request,
            messages,
        )
        .map(Some)
        .map_err(|error| FoldError::Encode(error.to_string()))
    }

    pub(crate) fn shared_ends(&self, at: usize, live: &[&Message]) -> (usize, usize, usize) {
        assert!(!self.indexed, "an indexed Claude fold holds no messages");
        let folded = self.messages.get(at..).unwrap_or_default();
        let same = |(kept, live): (&Kept, &&Message)| kept.message().as_deref() == Some(*live);
        let prefix = folded
            .iter()
            .zip(live)
            .take_while(|pair| same(*pair))
            .count();
        let suffix = folded[prefix..]
            .iter()
            .rev()
            .zip(live[prefix..].iter().rev())
            .take_while(|pair| same(*pair))
            .count();
        assert!(
            prefix + suffix <= folded.len(),
            "shared ends lie inside the fold"
        );
        (prefix, suffix, folded.len())
    }

    pub(crate) fn digests_from(&self, at: usize) -> Vec<Option<Digest>> {
        assert!(self.indexed, "only an indexed Claude fold compares digests");
        self.messages
            .get(at..)
            .unwrap_or_default()
            .iter()
            .scan(None, |cache, kept| Some(kept.digest(cache)))
            .collect()
    }

    pub(crate) const fn indexed(&self) -> bool {
        self.indexed
    }

    pub(crate) fn messages_len(&self) -> usize {
        self.messages.len()
    }

    fn kept(&self, message: Message) -> Kept {
        match self.indexed {
            true => Kept::Indexed(Some(Box::new(message_digest(&message)))),
            false => Kept::of(message),
        }
    }

    fn reset_cold(&mut self) {
        self.digests_from = 0;
        self.cold_sealed = 0;
        self.cold_pending = 0;
        self.all_results_known = false;
        self.result_hashes.clear();
    }

    fn push_kept(&mut self, kept: Kept) {
        if self.messages.is_empty() {
            self.all_results_known = true;
        }
        if self.all_results_known {
            let known = match &kept {
                Kept::Raw(raw) => raw.results.record_into(&mut self.result_hashes),
                Kept::Cold(cold) => cold.results().record_into(&mut self.result_hashes),
                Kept::Indexed(_) => true,
                Kept::Message(_) => false,
            };
            if !known {
                self.all_results_known = false;
                self.result_hashes.clear();
            }
        }
        if let Kept::Raw(raw) = &kept
            && raw.sealable()
        {
            self.cold_pending += raw.json.len();
        }
        self.messages.push(kept);
        if self.cold_pending >= FOLD_COLD_BYTES
            && self.messages.len() > self.cold_sealed + FOLD_KEEP_TAIL
        {
            self.seal_cold();
        }
    }

    fn seal_cold(&mut self) {
        let limit = self.messages.len().saturating_sub(FOLD_KEEP_TAIL);
        let mut start = self.cold_sealed;
        while start < limit {
            let mut batch_indices = Vec::new();
            let mut batch_bytes = 0usize;
            let mut cursor = start;
            while cursor < limit && batch_indices.len() < u16::MAX as usize {
                if let Kept::Raw(raw) = &self.messages[cursor]
                    && raw.sealable()
                {
                    batch_bytes += raw.json.len();
                    batch_indices.push(cursor);
                    if batch_bytes >= FOLD_COLD_BYTES {
                        cursor += 1;
                        break;
                    }
                }
                cursor += 1;
            }
            if batch_bytes < FOLD_COLD_BYTES && batch_indices.len() < u16::MAX as usize {
                break;
            }
            let raws = batch_indices
                .iter()
                .map(
                    |&idx| match std::mem::replace(&mut self.messages[idx], Kept::Indexed(None)) {
                        Kept::Raw(raw) => *raw,
                        _ => unreachable!("batch holds only raw messages"),
                    },
                )
                .collect::<Vec<_>>();
            let block = ColdBlock::seal(raws);
            for (slot, idx) in batch_indices.into_iter().enumerate() {
                self.messages[idx] = Kept::Cold(ColdRaw {
                    block: Arc::clone(&block),
                    slot: u16::try_from(slot).expect("a cold block's slots fit u16"),
                });
            }
            start = cursor;
            self.cold_sealed = cursor;
            self.cold_pending = self.cold_pending.saturating_sub(batch_bytes);
        }
    }

    pub(crate) fn measure(&self) -> Result<Packing, FoldError> {
        let skeleton = serde_json::to_string(&self.skeleton())
            .map_err(|error| FoldError::Encode(error.to_string()))?;
        let mut indexes = Vec::new();
        let mut ends = Vec::with_capacity(self.messages.len());
        let mut borrowed = Vec::with_capacity(self.messages.len());
        let mut len = (8 + skeleton.len() + 8) as u64;
        let mut cache = None;
        let cold = nanocode_gatelog::formats::snapshot_writable() >= COLD_SNAPSHOT;
        let mut blocks = HashMap::new();
        for kept in &self.messages {
            let before = indexes.len();
            len += match (cold, kept) {
                (true, Kept::Cold(slot)) => {
                    let fresh = blocks.len();
                    let ordinal = *blocks.entry(Arc::as_ptr(&slot.block)).or_insert(fresh);
                    slot.index_into(&mut cache, &mut indexes);
                    let head = match ordinal == fresh {
                        true => 1 + slot.block.body_len(),
                        false => 1 + 4,
                    };
                    head + (2 + 8 + indexes.len() - before) as u64
                }
                _ => kept.measure(&mut cache, &mut indexes)?,
            };
            let own = kept.own_index().is_some();
            if own {
                indexes.truncate(before);
            }
            borrowed.push(own);
            ends.push(indexes.len());
        }
        if let Some(seed) = &self.wire_seed {
            len += (1 + 8 + seed.len()) as u64;
        }
        assert!(
            len > (skeleton.len() + self.messages.len()) as u64,
            "a packed fold holds its skeleton and a tag per message"
        );
        indexes.shrink_to_fit();
        Ok(Packing {
            skeleton,
            indexes,
            ends,
            borrowed,
            cold,
            len,
        })
    }

    pub(crate) fn pack_with(
        &self,
        packing: &Packing,
        write: &mut dyn FnMut(&[u8]) -> Result<(), FoldError>,
    ) -> Result<(), FoldError> {
        assert_eq!(
            packing.ends.len(),
            self.messages.len(),
            "a fold packs with its own measure"
        );
        write(&(packing.skeleton.len() as u64).to_le_bytes())?;
        write(packing.skeleton.as_bytes())?;
        write(&(self.messages.len() as u64).to_le_bytes())?;
        let mut cache = None;
        let mut start = 0;
        let mut blocks = HashMap::new();
        for ((kept, &end), &borrowed) in self
            .messages
            .iter()
            .zip(&packing.ends)
            .zip(&packing.borrowed)
        {
            let index = match borrowed {
                true => kept
                    .own_index()
                    .expect("a borrowed index stays on its message"),
                false => &packing.indexes[start..end],
            };
            match (packing.cold, kept) {
                (true, Kept::Cold(slot)) => {
                    let fresh = blocks.len();
                    let ordinal = *blocks.entry(Arc::as_ptr(&slot.block)).or_insert(fresh);
                    match ordinal == fresh {
                        true => {
                            write(&[PACKED_COLD_BLOCK])?;
                            write(&slot.block.body())?;
                        }
                        false => {
                            write(&[PACKED_COLD_SLOT])?;
                            write(
                                &u32::try_from(ordinal)
                                    .expect("a fold's cold blocks fit u32")
                                    .to_le_bytes(),
                            )?;
                        }
                    }
                    write(&slot.slot.to_le_bytes())?;
                    write(&(index.len() as u64).to_le_bytes())?;
                    write(index)?;
                }
                _ => kept.pack_with(&mut cache, index, write)?,
            }
            start = end;
        }
        if let Some(seed) = &self.wire_seed {
            write(&[PACKED_WIRE_SEED])?;
            write(&(seed.len() as u64).to_le_bytes())?;
            write(seed)?;
        }
        Ok(())
    }

    pub(crate) fn pack_split(
        &self,
        cold: Option<Arc<FoldCold>>,
    ) -> Result<nanocode_durability_core::Split, FoldError> {
        let skeleton = serde_json::to_string(&self.skeleton())
            .map_err(|error| FoldError::Encode(error.to_string()))?;
        let mut head = Vec::with_capacity(8 + skeleton.len() + 8 + 1);
        head.extend_from_slice(&(skeleton.len() as u64).to_le_bytes());
        head.extend_from_slice(skeleton.as_bytes());
        head.extend_from_slice(&(self.messages.len() as u64).to_le_bytes());
        let mut sections = Vec::new();
        if !self.messages.is_empty() {
            head.push(PACKED_SECTIONED);
            let cold = match cold {
                Some(cold) => cold,
                None => {
                    assert!(
                        !crate::durability::v7::writes_sections(),
                        "a close that builds its fold cold section hands it to the snapshot"
                    );
                    Arc::new(FoldCold::of(&self.messages, &self.measure()?)?)
                }
            };
            sections.push((
                sections::KIND,
                cold as Arc<dyn nanocode_durability_core::SectionSource>,
            ));
        }
        if let Some(seed) = &self.wire_seed {
            head.push(PACKED_WIRE_SEED);
            head.extend_from_slice(&(seed.len() as u64).to_le_bytes());
            head.extend_from_slice(seed);
        }
        Ok(nanocode_durability_core::Split { head, sections })
    }

    pub(crate) fn settle_digests(&mut self) {
        if !self.indexed {
            return;
        }
        for kept in self.messages.iter_mut().skip(self.digests_from) {
            if let Kept::Indexed(digest) = kept {
                *digest = None;
            }
        }
        self.digests_from = self.messages.len();
    }

    pub(crate) fn fold_cold(&self, packing: &Packing) -> Result<FoldCold, FoldError> {
        FoldCold::of(&self.messages, packing)
    }

    pub(crate) fn seed_wire(&mut self, seed: Option<Arc<[u8]>>) {
        self.wire_seed = seed;
    }

    pub(crate) fn idle(&self) -> bool {
        self.open.is_none() && matches!(self.phase, Phase::Ready)
    }

    pub(crate) fn index(&mut self) {
        if self.settled.is_empty()
            && let Some(results) = self
                .messages
                .iter()
                .rev()
                .filter_map(Kept::message)
                .find_map(|message| {
                    (message.role == Role::User
                        && !message.content.is_empty()
                        && message
                            .content
                            .iter()
                            .all(|block| matches!(block, ContentBlock::ToolResult { .. })))
                    .then(|| message.content.clone())
                })
        {
            self.settled = results;
        }
        self.indexed = true;
        let tail = self
            .messages
            .iter()
            .rposition(|kept| {
                kept.message()
                    .is_none_or(|message| message.role == Role::Assistant)
            })
            .unwrap_or(self.messages.len());
        let mut cache = None;
        for (at, kept) in self.messages.iter_mut().enumerate() {
            let digest = match at >= tail {
                true => kept.digest(&mut cache).map(Box::new),
                false => None,
            };
            *kept = Kept::Indexed(digest);
        }
        self.reset_cold();
        assert!(
            self.messages.iter().all(|kept| kept.message().is_none()),
            "an indexed Claude fold keeps no message"
        );
    }

    pub(crate) fn template(&self) -> Option<(&MessagesRequest, u64)> {
        self.template
            .as_ref()
            .map(|template| (&template.request, template.tool_result_tokens))
    }

    pub(crate) fn rendering(&self) -> Option<&Rendering> {
        self.template.as_ref()?.rendering.as_ref()
    }

    pub(crate) fn previous_message_id(&self) -> Option<&str> {
        self.previous_message_id.as_deref()
    }

    pub(crate) fn container(&self) -> Option<&str> {
        self.container.as_deref()
    }

    pub(crate) fn result(&self, id: &str) -> Option<ContentBlock> {
        let answered = |block: &&ContentBlock| matches!(block, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == id);
        if let Phase::Tools { calls, .. } = &self.phase {
            return calls
                .iter()
                .filter_map(|call| call.result.as_ref())
                .find(answered)
                .cloned();
        }
        if let Some(result) = self.settled.iter().find(answered) {
            return Some(result.clone());
        }
        let hash = id_hash(id);
        if self.all_results_known && !self.result_hashes.contains(&hash) {
            return None;
        }
        self.messages
            .iter()
            .rev()
            .filter(|kept| match kept {
                Kept::Raw(raw) => raw.answers(hash),
                Kept::Cold(cold) => cold.answers(hash),
                Kept::Message(..) | Kept::Indexed(_) => true,
            })
            .filter_map(Kept::message)
            .filter(|message| message.role == Role::User)
            .find_map(|message| message.content.iter().find(answered).cloned())
    }

    pub(crate) fn based(checkpoint: &RawValue) -> Result<Vec<Message>, FoldError> {
        let mut fold = Self::default();
        fold.base(
            0,
            &Base {
                state: String::new(),
                revision: 0,
                checkpoint,
            },
        )?;
        Ok(fold.messages.iter().filter_map(Kept::owned).collect())
    }

    pub(crate) fn seeded(checkpoint: &RawValue) -> Result<Vec<ClaudeDecision>, FoldError> {
        let mut fold = Self::default();
        fold.base(
            0,
            &Base {
                state: String::new(),
                revision: 0,
                checkpoint,
            },
        )?;
        let messages: Vec<Message> = fold.messages.iter().filter_map(Kept::owned).collect();
        assert_eq!(
            messages.len(),
            fold.messages.len(),
            "a based fold keeps whole messages"
        );
        let mut seeded = Vec::new();
        if !messages.is_empty() {
            seeded.push(ClaudeDecision::Splice {
                from: 0,
                to: 0,
                messages,
            });
        }
        if fold.container.is_some() || fold.previous_message_id.is_some() {
            seeded.push(ClaudeDecision::Carried {
                container: fold.container,
                previous_message_id: fold.previous_message_id,
            });
        }
        assert!(fold.inputs.is_empty(), "a based fold queues no input");
        Ok(seeded)
    }

    pub(crate) fn render_spliced(&self, thinking_kept: bool, out: &mut Vec<u8>) -> bool {
        if self.indexed
            || self.continuing
            || self.open.is_some()
            || !self.inputs.is_empty()
            || !self.pending.is_empty()
            || !matches!(self.phase, Phase::Ready)
            || self.messages.is_empty()
            || !self.settled.is_empty()
            || self.settled()
        {
            return false;
        }
        if let Some(wire_body) = &self.wire_body
            && Self::append_wire_body_bytes(wire_body, self.messages.len(), thinking_kept, out)
        {
            return true;
        }
        out.clear();
        let mut at = 0usize;
        while at < self.messages.len() {
            match &self.messages[at] {
                Kept::Cold(cold) => {
                    let block = &cold.block;
                    let first_slot = cold.slot;
                    let mut count = 1usize;
                    while let Some(Kept::Cold(next)) = self.messages.get(at + count) {
                        if !Arc::ptr_eq(block, &next.block)
                            || usize::from(next.slot) != usize::from(first_slot) + count
                        {
                            break;
                        }
                        count += 1;
                    }
                    if !block.append_slots_bytes(first_slot, count, thinking_kept, out) {
                        return false;
                    }
                    at += count;
                }
                Kept::Raw(raw) => {
                    let bytes = raw.json.as_bytes();
                    if memchr::memmem::find(bytes, br#""role":"system""#).is_some()
                        || (!thinking_kept
                            && (memchr::memmem::find(bytes, br#""type":"thinking""#).is_some()
                                || memchr::memmem::find(bytes, br#""type":"redacted_thinking""#)
                                    .is_some()))
                    {
                        return false;
                    }
                    if !out.is_empty() {
                        out.push(b',');
                    }
                    out.extend_from_slice(bytes);
                    at += 1;
                }
                Kept::Message(_) | Kept::Indexed(_) => return false,
            }
        }
        !out.is_empty()
    }

    fn append_wire_body_bytes(
        bytes: &[u8],
        expected_messages: usize,
        thinking_kept: bool,
        out: &mut Vec<u8>,
    ) -> bool {
        if bytes.len() < 32 || bytes[0] != 1 {
            return false;
        }
        let chunk_count = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let message_count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        let ends_len = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
        let seed_len = u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as usize;
        let Ok(frames_len) = usize::try_from(u64::from_le_bytes(bytes[20..28].try_into().unwrap()))
        else {
            return false;
        };
        if chunk_count == 0 || message_count != expected_messages {
            return false;
        }
        let Some(ends_at) = 32usize.checked_add(chunk_count.checked_mul(24).unwrap_or(usize::MAX))
        else {
            return false;
        };
        let Some(seed_at) = ends_at.checked_add(ends_len) else {
            return false;
        };
        let Some(frames_at) = seed_at.checked_add(seed_len) else {
            return false;
        };
        if frames_at.checked_add(frames_len) != Some(bytes.len()) {
            return false;
        }
        let frames_area = &bytes[frames_at..];
        let mut total_plain = 0usize;
        for chunk_idx in 0..chunk_count {
            let base = 32 + chunk_idx * 24;
            let plain_len =
                u32::from_le_bytes(bytes[base + 12..base + 16].try_into().unwrap()) as usize;
            total_plain = total_plain.saturating_add(plain_len + 1);
        }
        out.reserve(total_plain);
        for chunk_idx in 0..chunk_count {
            let base = 32 + chunk_idx * 24;
            let Ok(frame_at) = usize::try_from(u64::from_le_bytes(
                bytes[base..base + 8].try_into().unwrap(),
            )) else {
                return false;
            };
            let frame_len =
                u32::from_le_bytes(bytes[base + 8..base + 12].try_into().unwrap()) as usize;
            let plain_len =
                u32::from_le_bytes(bytes[base + 12..base + 16].try_into().unwrap()) as usize;
            let Some(frame) = frame_at
                .checked_add(frame_len)
                .and_then(|end| frames_area.get(frame_at..end))
            else {
                return false;
            };
            let options = nanocode_zstd::DecoderOptions {
                max_output_size: Some(plain_len),
                single_frame: true,
                ..nanocode_zstd::DecoderOptions::default()
            };
            let mut decoder = nanocode_zstd::StreamingDecoder::new(options);
            if decoder.push(frame).is_err() || decoder.finish().is_err() {
                return false;
            }
            let plain = decoder.take_output();
            if plain.len() != plain_len
                || memchr::memmem::find(&plain, br#""role":"system""#).is_some()
                || (!thinking_kept
                    && (memchr::memmem::find(&plain, br#""type":"thinking""#).is_some()
                        || memchr::memmem::find(&plain, br#""type":"redacted_thinking""#)
                            .is_some()))
            {
                return false;
            }
            if !out.is_empty() {
                out.push(b',');
            }
            out.extend_from_slice(&plain);
        }
        !out.is_empty()
    }

    pub(crate) fn restored(&self) -> Restored {
        assert!(!self.indexed, "a facts-only Claude fold keeps its messages");
        let round = match &self.phase {
            Phase::Tools { calls, .. } => calls
                .iter()
                .map(|call| (call.id.clone(), call.result.clone()))
                .collect(),
            Phase::Ready | Phase::Compacting { .. } | Phase::Replacing { .. } => Vec::new(),
        };
        let mut words = Vec::with_capacity(self.messages.len());
        let mut records = Vec::with_capacity(self.messages.len());
        let mut messages = Vec::with_capacity(self.messages.len());
        for (message, word, record) in self.messages.iter().filter_map(Kept::restored) {
            words.push(word);
            records.push(record);
            messages.push(message);
        }
        assert_eq!(
            messages.len(),
            records.len(),
            "every restored message has its record slot"
        );
        Restored {
            wire_seed: self.wire_seed.clone(),
            wire_body: self.wire_body.clone(),
            messages,
            words,
            records,
            round,
            previous_message_id: self.previous_message_id.clone(),
            container: self.container.clone(),
            open: self
                .open
                .as_ref()
                .map(|open| (open.turn.clone(), open.calls)),
            steers: self
                .pending
                .iter()
                .filter(|(_, steer)| {
                    self.open
                        .as_ref()
                        .is_some_and(|open| open.turn == steer.turn)
                })
                .map(|(id, steer)| (id.clone(), steer.clone()))
                .collect(),
            model: self
                .template
                .as_ref()
                .map(|template| template.request.model.clone()),
            effort: self
                .messages
                .iter()
                .rev()
                .find_map(Kept::output_config)
                .or_else(|| {
                    self.template
                        .as_ref()
                        .and_then(|template| template.request.output_config.clone())
                })
                .and_then(|config| config.effort),
            summary: self.summary(),
            tokens: self.answered.as_ref().map_or(0, |answered| answered.tokens),
            settled: self.settled(),
            answer: self
                .final_answer()
                .filter(|_| !crate::sim::mutated(crate::sim::Mutation::FinalAnswerAsked)),
        }
    }

    fn final_answer(&self) -> Option<(StopReason, Option<Value>)> {
        if !matches!(self.phase, Phase::Ready)
            || self.open.as_ref().is_none_or(|open| open.calls == 0)
        {
            return None;
        }
        let answered = self.answered.as_ref().filter(|answered| {
            !answered.tools && !answered.coursed && self.messages.len() == answered.at + 1
        })?;
        Some((answered.stop?, answered.stop_details.clone()))
    }

    fn settled(&self) -> bool {
        matches!(self.phase, Phase::Ready)
            && self.answered.as_ref().is_some_and(|answered| {
                answered.tools
                    && !answered.coursed
                    && self.messages.len() == answered.at + SETTLED_ROUND
            })
    }

    fn replays(&self) -> bool {
        self.open.is_some()
            && (matches!(self.phase, Phase::Tools { .. })
                || self.settled()
                || self.final_answer().is_some())
    }

    fn summary(&self) -> Option<String> {
        if !self.continuing {
            return None;
        }
        let Some(Message {
            role: Role::User,
            content,
            output_config: None,
        }) = self.messages.first().and_then(Kept::owned)
        else {
            return None;
        };
        let [ContentBlock::Text { text, .. }] = content.as_slice() else {
            return None;
        };
        text.strip_prefix(crate::agent::COMPACT_CONTINUED)?
            .strip_prefix(SUMMARY_SEPARATOR)
            .map(str::to_owned)
    }

    pub(crate) fn lasting(
        &self,
        rapid: u8,
        course: ClaudeCourse,
        tasks: Option<(bool, Value)>,
    ) -> Lasting {
        if crate::sim::mutated(crate::sim::Mutation::CompactionForgetsLasting) {
            return Lasting::default();
        }
        let tasks = match tasks {
            _ if crate::sim::mutated(crate::sim::Mutation::CompactionTasksStale) => {
                self.tasks.clone()
            }
            Some((true, _)) if self.tasks.is_none() => None,
            Some((_, tasks)) => Some(tasks),
            None => self.tasks.clone(),
        };
        Lasting {
            rapid,
            inputs: self.inputs.clone(),
            nested: self.nested.clone(),
            abandoned: self.abandoned.clone(),
            open: self.open.clone(),
            course,
            tasks,
            code_calls: self.code_calls.clone(),
        }
    }

    fn last(&mut self, lasting: Lasting) {
        let Lasting {
            inputs,
            nested,
            abandoned,
            open,
            course,
            tasks,
            code_calls,
            rapid,
        } = lasting;
        self.rapid = rapid;
        self.rounds = 0;
        self.inputs = inputs;
        self.nested = nested;
        self.abandoned = abandoned;
        self.open = open;
        self.course = course;
        self.tasks = tasks;
        self.code_calls = code_calls;
        self.continuing = true;
        self.answered = None;
    }

    fn estimate(&self, kept: &[Kept]) -> u64 {
        self.template.as_ref().map_or(0, |template| {
            let messages = kept.iter().filter_map(Kept::units).collect::<Vec<_>>();
            let mut counted = Units(units(br#"{"messages":[],"system":,"tools":}"#));
            counted.0 += messages.iter().sum::<u64>();
            counted.0 += messages.len().saturating_sub(1) as u64;
            serde_json::to_writer(&mut counted, &template.request.system)
                .expect("a fold's system prompt serializes");
            serde_json::to_writer(&mut counted, &template.request.tools)
                .expect("a fold's tools serialize");
            counted.0.div_ceil(4)
        })
    }

    fn context(&self) -> u64 {
        match &self.answered {
            Some(answered) if answered.tools && self.messages.len() > answered.at + 1 => {
                let tokens = match self.messages.last() {
                    Some(Kept::Raw(raw)) => crate::agent::estimate_text_tokens(&raw.json),
                    Some(Kept::Cold(cold)) => crate::agent::estimate_text_tokens(&cold.json()),
                    Some(Kept::Message(boxed)) => serde_json::to_string(&boxed.0)
                        .map_or(0, |json| crate::agent::estimate_text_tokens(&json)),
                    Some(Kept::Indexed(_)) | None => 0,
                };
                answered.tokens.saturating_add(tokens)
            }
            Some(answered) => answered.tokens,
            None if self.continuing => self.context_tokens(&self.messages),
            None => 0,
        }
    }

    fn context_tokens(&self, kept: &[Kept]) -> u64 {
        self.estimate(kept)
    }

    pub(crate) fn queued(&self) -> impl Iterator<Item = &Message> {
        self.inputs.iter().map(|queued| &queued.message)
    }

    pub(crate) fn admits(&self, message: &Message) -> Option<(usize, std::ops::Range<usize>)> {
        self.inputs.iter().enumerate().find_map(|(input, queued)| {
            within(&queued.message, message).map(|within| (input, within))
        })
    }

    pub(crate) fn steer(&self, message_id: &str) -> Option<SteerReceipt<'_>> {
        if let Some(input) = self.steers.get(message_id) {
            return Some(SteerReceipt::Placed(input));
        }
        self.unplaced
            .get(message_id)
            .map(|input| SteerReceipt::Unplaced(input))
    }

    fn placed(&mut self, queued: &Queued) {
        if let Some(id) = &queued.steer {
            self.pending.remove(id);
        }
        if let Some(id) = &queued.steer
            && let Some(input) = self.unplaced.remove(id)
        {
            self.steers.insert(id.clone(), input);
        }
    }

    fn place(&mut self, messages: &[Message]) {
        let (placed, kept) = std::mem::take(&mut self.inputs)
            .into_iter()
            .partition::<VecDeque<Queued>, _>(|queued| {
                queued.steer.is_some()
                    && messages
                        .iter()
                        .any(|message| within(&queued.message, message).is_some())
            });
        self.inputs = kept;
        for queued in &placed {
            self.placed(queued);
        }
    }

    pub(crate) fn open_call(&self, id: &str) -> Option<OpenCall<'_>> {
        let Phase::Tools {
            model_out, calls, ..
        } = &self.phase
        else {
            return None;
        };
        calls
            .iter()
            .find(|call| call.id == id)
            .map(|call| OpenCall {
                block: BlockRef {
                    model_out: *model_out,
                    block: call.block,
                },
                name: &call.name,
                intended: call.intended,
                output: call.output,
            })
    }

    pub(crate) fn unrendered(&self) -> Vec<String> {
        match &self.phase {
            Phase::Tools { calls, .. } => calls
                .iter()
                .filter(|call| call.result.is_none())
                .map(|call| call.id.clone())
                .collect(),
            Phase::Ready | Phase::Compacting { .. } | Phase::Replacing { .. } => Vec::new(),
        }
    }

    fn base(&mut self, seq: u64, base: &Base<&RawValue>) -> Result<(), FoldError> {
        if !self.messages.is_empty() || self.template.is_some() || !self.inputs.is_empty() {
            return Err(rejected(seq, "a Claude base seeds only an empty fold"));
        }
        let legacy: Legacy = decode(seq, "checkpoint", base.checkpoint)?;
        let conversation = match (legacy.snapshot, legacy.conversation) {
            (Some(snapshot), None) => snapshot.conversation,
            (None, Some(conversation)) => conversation,
            (Some(_), Some(_)) => {
                return Err(rejected(seq, "a Claude checkpoint holds two conversations"));
            }
            (None, None) => {
                return Err(rejected(seq, "a Claude checkpoint holds no conversation"));
            }
        };
        let messages = if legacy.pending.is_empty() {
            conversation.messages
        } else {
            legacy.pending
        };
        let messages = if conversation.summary.is_empty() {
            messages
        } else {
            summarized(&conversation.summary, messages)
        };
        self.messages = messages
            .into_iter()
            .map(|message| self.kept(message))
            .collect();
        self.reset_cold();
        self.previous_message_id = conversation.previous_message_id;
        self.container = conversation.container;
        self.template = legacy.template.map(|mut request| {
            request.messages.clear();
            Template {
                request,
                tool_result_tokens: crate::agent::TOOL_RESULT_TOKEN_LIMIT,
                rendering: None,
            }
        });
        Ok(())
    }

    fn input(&mut self, seq: u64, input: &Input<&RawValue>) -> Result<(), FoldError> {
        if matches!(input.kind, InputKind::Harness) {
            let decision: ClaudeDecision = decode(seq, "harness context", input.value)?;
            if matches!(
                decision,
                ClaudeDecision::Template { .. } | ClaudeDecision::Rendering { .. }
            ) {
                return Err(rejected(seq, "a Claude template is not harness context"));
            }
            if self
                .open
                .as_ref()
                .is_none_or(|open| open.turn != input.turn)
            {
                self.open = Some(Open {
                    turn: input.turn.clone(),
                    calls: 0,
                    anchor: self.context(),
                });
            }
            return self.backend(seq, &decision);
        }
        let steer = match &input.kind {
            InputKind::Steer {
                message_id: Some(message_id),
            } => {
                if self.steers.contains_key(message_id) || self.unplaced.contains_key(message_id) {
                    return Ok(());
                }
                self.unplaced
                    .insert(message_id.clone(), input.value.get().to_owned());
                let metadata: Value = decode(seq, "steer metadata", input.metadata)?;
                if let Some(after) = metadata[PENDING_AFTER].as_u64() {
                    self.pending.insert(
                        message_id.clone(),
                        PendingSteer {
                            turn: input.turn.clone(),
                            input: input.value.get().to_owned(),
                            after: u32::try_from(after).map_err(|error| {
                                rejected(seq, format!("a pending steer's call: {error}"))
                            })?,
                        },
                    );
                }
                Some(message_id.clone())
            }
            _ => None,
        };
        let prompt: Prompt = decode(seq, "prompt", input.value)?;
        let messages =
            crate::prompt::messages(&prompt).map_err(|error| rejected(seq, error.to_string()))?;
        let queued = messages.into_iter().map(|message| Queued {
            turn: input.turn.clone(),
            message,
            steer: steer.clone(),
        });
        if !matches!(input.kind, InputKind::Edit { .. }) {
            self.inputs.extend(queued);
            return Ok(());
        }
        let Some(at) = self
            .inputs
            .iter()
            .position(|queued| queued.turn == input.turn)
        else {
            return Err(rejected(seq, "a Claude edit names no queued turn"));
        };
        self.inputs.retain(|queued| queued.turn != input.turn);
        for (offset, queued) in queued.enumerate() {
            self.inputs.insert(at + offset, queued);
        }
        Ok(())
    }

    fn carried(&mut self, id: &str, container: Option<&Value>) {
        self.previous_message_id = Some(id.to_owned());
        if let Some(id) = container
            .and_then(|container| container.get("id"))
            .and_then(Value::as_str)
        {
            self.container = Some(id.to_owned());
        }
    }

    fn model_out(&mut self, seq: u64, out: &ModelOut<&RawValue>) -> Result<(), FoldError> {
        if let Some(content) = &out.content {
            return self.referred(seq, out.response, content);
        }
        let response: MessageResponse = decode(seq, "response", out.response)?;
        if response.role != Role::Assistant {
            return Err(rejected(seq, "a Claude response role is not assistant"));
        }
        self.carried(&response.id, response.container.as_ref());
        match std::mem::take(&mut self.phase) {
            Phase::Ready => {
                self.continuing = false;
                self.rounds = self.rounds.saturating_add(1);
                let usage = &response.usage;
                self.answered = Some(Answered {
                    at: self.messages.len(),
                    tools: response
                        .content
                        .iter()
                        .any(|block| matches!(block, ContentBlock::ToolUse { .. })),
                    tokens: usage
                        .input_tokens
                        .saturating_add(usage.cache_read_input_tokens)
                        .saturating_add(usage.cache_creation_input_tokens)
                        .saturating_add(usage.output_tokens),
                    coursed: false,
                    stop: response.stop_reason,
                    stop_details: response.stop_details,
                });
                if let Some(open) = &mut self.open
                    && open.turn == out.turn
                {
                    open.calls += 1;
                }
                self.answer(seq, response.content);
                Ok(())
            }
            Phase::Compacting { retained } => self.compacted(seq, retained, &response.content),
            Phase::Replacing {
                messages,
                container,
                lasting,
            } => {
                self.messages = messages
                    .into_iter()
                    .map(|message| self.kept(message))
                    .collect();
                self.reset_cold();
                self.container = container;
                self.last(*lasting);
                Ok(())
            }
            phase @ Phase::Tools { .. } => {
                self.phase = phase;
                Err(rejected(
                    seq,
                    "a Claude response arrived before its round's tool results",
                ))
            }
        }
    }

    fn referred(
        &mut self,
        seq: u64,
        response: &RawValue,
        content: &ContentRef,
    ) -> Result<(), FoldError> {
        if !self.indexed {
            return Err(rejected(
                seq,
                "a Claude response names its content by reference in a fold that keeps messages",
            ));
        }
        let ContentRef::Record { digest, .. } = content;
        let response: Referenced = decode(seq, "response by reference", response)?;
        if response.role != Role::Assistant {
            return Err(rejected(seq, "a Claude response role is not assistant"));
        }
        let ordered = response
            .calls
            .windows(2)
            .all(|pair| pair[0].block < pair[1].block);
        if !ordered {
            return Err(rejected(
                seq,
                "a Claude response by reference lists its calls out of block order",
            ));
        }
        self.carried(&response.id, response.container.as_ref());
        match std::mem::take(&mut self.phase) {
            Phase::Ready => {
                let calls = response
                    .calls
                    .into_iter()
                    .map(|call| Call {
                        id: call.id,
                        name: call.name,
                        block: call.block,
                        intended: false,
                        output: false,
                        result: None,
                    })
                    .collect();
                self.answered(seq, calls, Kept::Indexed(Some(Box::new(*digest))));
                Ok(())
            }
            phase @ (Phase::Compacting { .. } | Phase::Replacing { .. }) => {
                self.phase = phase;
                Err(rejected(
                    seq,
                    "a Claude compaction names its summary by reference",
                ))
            }
            phase @ Phase::Tools { .. } => {
                self.phase = phase;
                Err(rejected(
                    seq,
                    "a Claude response arrived before its round's tool results",
                ))
            }
        }
    }

    fn answered(&mut self, seq: u64, calls: Vec<Call>, message: Kept) {
        let assistant = self.messages.len();
        self.push_kept(message);
        assert_eq!(
            self.messages.len(),
            assistant + 1,
            "an answer adds one message"
        );
        if !calls.is_empty() {
            self.phase = Phase::Tools {
                model_out: seq,
                assistant,
                calls,
            };
        }
    }

    fn answer(&mut self, seq: u64, content: Vec<ContentBlock>) {
        let calls = content
            .iter()
            .enumerate()
            .filter_map(|(block, content)| match content {
                ContentBlock::ToolUse { id, name, .. } => Some(Call {
                    id: id.clone(),
                    name: name.clone(),
                    block: u32::try_from(block)
                        .expect("a Claude response holds fewer blocks than u32 counts"),
                    intended: false,
                    output: false,
                    result: None,
                }),
                _ => None,
            })
            .collect::<Vec<_>>();
        let message = self.kept(Message {
            role: Role::Assistant,
            content,
            output_config: None,
        });
        self.answered(seq, calls, message);
    }

    fn compacted(
        &mut self,
        seq: u64,
        retained: u32,
        content: &[ContentBlock],
    ) -> Result<(), FoldError> {
        let retained = usize::try_from(retained).expect("u32 fits usize");
        let Some(start) = self.messages.len().checked_sub(retained) else {
            return Err(rejected(
                seq,
                "a Claude compaction retains more messages than it holds",
            ));
        };
        let summary = content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<String>();
        if summary.is_empty() {
            return Err(rejected(
                seq,
                "a Claude compaction response holds no summary",
            ));
        }
        let kept = self.messages.split_off(start);
        if !self.indexed {
            self.messages = summarized(
                &summary,
                kept.into_iter().filter_map(Kept::into_message).collect(),
            )
            .into_iter()
            .map(Kept::of)
            .collect();
            self.reset_cold();
            return Ok(());
        }
        let opened = summarized(&summary, Vec::new());
        self.messages = opened
            .into_iter()
            .map(|message| self.kept(message))
            .collect();
        self.messages
            .extend(kept.into_iter().map(|_| Kept::Indexed(None)));
        self.reset_cold();
        Ok(())
    }

    fn intent(&mut self, seq: u64, intent: &Intent<&RawValue>) -> Result<(), FoldError> {
        let block = match &intent.target {
            IntentTarget::Nested { .. } => {
                if !self.nested.insert(intent.call_id.clone()) {
                    return Err(rejected(seq, "a nested Claude call is intended twice"));
                }
                return Ok(());
            }
            IntentTarget::ToolUse(block) => *block,
        };
        let (model_out, call) = self.call(seq, &intent.call_id)?;
        if (BlockRef {
            model_out,
            block: call.block,
        }) != block
        {
            return Err(rejected(
                seq,
                "a Claude intent names another response block than its tool_use",
            ));
        }
        if call.name != intent.tool {
            return Err(rejected(
                seq,
                "a Claude intent names another tool than its tool_use",
            ));
        }
        if call.intended {
            return Err(rejected(seq, "a Claude tool_use is intended twice"));
        }
        call.intended = true;
        Ok(())
    }

    fn call(&mut self, seq: u64, id: &str) -> Result<(u64, &mut Call), FoldError> {
        let Phase::Tools {
            model_out, calls, ..
        } = &mut self.phase
        else {
            return Err(rejected(
                seq,
                "a Claude tool call arrived outside a tool round",
            ));
        };
        let model_out = *model_out;
        calls
            .iter_mut()
            .find(|call| call.id == id)
            .map(|call| (model_out, call))
            .ok_or_else(|| rejected(seq, "a Claude tool call names no tool_use of its round"))
    }

    fn effect_result(
        &mut self,
        seq: u64,
        result: &EffectResult<&RawValue>,
    ) -> Result<(), FoldError> {
        if self.nested.remove(&result.call_id) || self.abandoned.remove(&result.call_id) {
            return Ok(());
        }
        let wire: ToolOutputWire = decode(seq, "tool output", result.output)?;
        let tokens = self
            .template
            .as_ref()
            .map_or(crate::agent::TOOL_RESULT_TOKEN_LIMIT, |template| {
                template.tool_result_tokens
            });
        let (_, call) = self.call(seq, &result.call_id)?;
        if !call.intended {
            return Err(rejected(
                seq,
                "a Claude tool result has no intent before it",
            ));
        }
        if call.output || call.result.is_some() {
            return Err(rejected(seq, "a Claude tool result arrived twice"));
        }
        call.output = true;
        call.result =
            rendered(&call.id, &call.name, wire, tokens).map_err(|reason| rejected(seq, reason))?;
        self.settle();
        Ok(())
    }

    fn settle(&mut self) {
        let Phase::Tools { calls, .. } = &self.phase else {
            return;
        };
        if calls.iter().any(|call| call.result.is_none()) {
            return;
        }
        let Phase::Tools { calls, .. } = std::mem::take(&mut self.phase) else {
            unreachable!("the phase was just matched");
        };
        let results = calls
            .into_iter()
            .map(|call| {
                call.result
                    .expect("every call of a settled round has its result")
            })
            .collect::<Vec<_>>();
        if self.indexed {
            self.settled.clone_from(&results);
        }
        let message = self.kept(Message::tool_results(results));
        self.push_kept(message);
    }

    fn decision(&mut self, seq: u64, decision: Decision<&ClaudeDecision>) -> Result<(), FoldError> {
        match decision {
            Decision::Time { .. } | Decision::Id { .. } | Decision::Host { .. } => Ok(()),
            Decision::Route { model } => {
                let template = self.template.as_mut().ok_or_else(|| {
                    rejected(seq, "a Claude route switch arrived before its template")
                })?;
                template.request.model = model;
                self.course.escalated = true;
                Ok(())
            }
            Decision::Backend(decision) => self.backend(seq, decision),
        }
    }

    fn backend(&mut self, seq: u64, decision: &ClaudeDecision) -> Result<(), FoldError> {
        match (decision, &self.phase) {
            (
                ClaudeDecision::Template {
                    request,
                    tool_result_tokens,
                },
                _,
            ) => {
                if !request.messages.is_empty() {
                    return Err(rejected(seq, "a Claude template carries messages"));
                }
                self.template = Some(Template {
                    request: request.clone(),
                    tool_result_tokens: *tool_result_tokens,
                    rendering: None,
                });
                Ok(())
            }
            (
                ClaudeDecision::Rendering {
                    request,
                    tool_result_tokens,
                    policy,
                    wire_profile,
                },
                _,
            ) => {
                if !request.messages.is_empty() {
                    return Err(rejected(seq, "a Claude template carries messages"));
                }
                let mut request = request.clone();
                if crate::sim::mutated(crate::sim::Mutation::ResumeSchemaSorted) {
                    for tool in &mut request.tools {
                        if let crate::ClaudeToolSpec::Client(definition) = tool {
                            let mut sorted = definition.input_schema.as_value().clone();
                            sorted.sort_all_objects();
                            definition.input_schema = sorted.into();
                        }
                    }
                }
                self.template = Some(Template {
                    request,
                    tool_result_tokens: *tool_result_tokens,
                    rendering: Some(Rendering {
                        policy: policy.clone(),
                        wire_profile: wire_profile.clone(),
                    }),
                });
                Ok(())
            }
            (ClaudeDecision::Splice { from, to, messages }, _) => {
                self.place(messages);
                self.splice(seq, *from, *to, messages)
            }
            (
                ClaudeDecision::Carried {
                    container,
                    previous_message_id,
                },
                _,
            ) => {
                self.container.clone_from(container);
                self.previous_message_id.clone_from(previous_message_id);
                Ok(())
            }
            (ClaudeDecision::Indexed, _) => {
                self.index();
                Ok(())
            }
            (ClaudeDecision::Message(message), Phase::Ready) => {
                let message = self.kept(message.clone());
                self.push_kept(message);
                Ok(())
            }
            (ClaudeDecision::Admitted { input }, Phase::Ready) => {
                let input = usize::try_from(*input).expect("u32 fits usize");
                let queued = self
                    .inputs
                    .remove(input)
                    .ok_or_else(|| rejected(seq, "a Claude admission names no queued input"))?;
                self.placed(&queued);
                let message = self.kept(queued.message);
                self.push_kept(message);
                Ok(())
            }
            (
                ClaudeDecision::Admit {
                    input,
                    before,
                    after,
                },
                Phase::Ready,
            ) => {
                let input = usize::try_from(*input).expect("u32 fits usize");
                let queued = self
                    .inputs
                    .remove(input)
                    .ok_or_else(|| rejected(seq, "a Claude admission names no queued input"))?;
                self.placed(&queued);
                let mut queued = queued.message;
                queued.content.splice(0..0, before.iter().cloned());
                queued.content.extend(after.iter().cloned());
                let message = self.kept(queued);
                self.push_kept(message);
                Ok(())
            }
            (ClaudeDecision::Compacting { retained }, Phase::Ready) => {
                self.phase = Phase::Compacting {
                    retained: *retained,
                };
                Ok(())
            }
            (
                ClaudeDecision::Compacted {
                    messages,
                    container,
                    lasting,
                },
                Phase::Ready,
            ) => {
                self.phase = Phase::Replacing {
                    messages: messages.clone(),
                    container: container.clone(),
                    lasting: lasting.clone(),
                };
                Ok(())
            }
            (ClaudeDecision::Rendered(block), Phase::Tools { .. }) => self.rendered(seq, block),
            (
                ClaudeDecision::Message(_)
                | ClaudeDecision::Admitted { .. }
                | ClaudeDecision::Admit { .. }
                | ClaudeDecision::Compacting { .. }
                | ClaudeDecision::Compacted { .. },
                _,
            ) => Err(rejected(
                seq,
                "a Claude decision arrived inside a round that it cannot change",
            )),
            (ClaudeDecision::Rendered(_), _) => Err(rejected(
                seq,
                "a rendered Claude tool result arrived outside a tool round",
            )),
            (ClaudeDecision::Course(course), _) => {
                if let Some(answered) = &mut self.answered {
                    answered.coursed = true;
                }
                self.course = course.clone();
                Ok(())
            }
            (ClaudeDecision::Tasks(tasks), _) => {
                self.tasks = Some(tasks.clone());
                Ok(())
            }
            (
                ClaudeDecision::CodeCalls {
                    total,
                    omitted,
                    rounds,
                },
                _,
            ) => self.code_calls.extend(seq, *total, *omitted, rounds),
        }
    }

    fn splice(
        &mut self,
        seq: u64,
        from: u32,
        to: u32,
        messages: &[Message],
    ) -> Result<(), FoldError> {
        let from = usize::try_from(from).expect("u32 fits usize");
        let to = usize::try_from(to).expect("u32 fits usize");
        if from > to || to > self.messages.len() {
            return Err(rejected(
                seq,
                "a Claude splice falls outside the conversation",
            ));
        }
        if let Phase::Tools {
            assistant, calls, ..
        } = &self.phase
            && from <= *assistant
        {
            self.abandoned.extend(
                calls
                    .iter()
                    .filter(|call| call.intended && !call.output)
                    .map(|call| call.id.clone()),
            );
            self.phase = Phase::Ready;
        }
        let kept = messages
            .iter()
            .map(|message| self.kept(message.clone()))
            .collect::<Vec<_>>();
        self.messages.splice(from..to, kept);
        self.reset_cold();
        Ok(())
    }

    fn rendered(&mut self, seq: u64, block: &ContentBlock) -> Result<(), FoldError> {
        let ContentBlock::ToolResult { tool_use_id, .. } = block else {
            return Err(rejected(
                seq,
                "a rendered Claude tool result is not a tool_result block",
            ));
        };
        let (_, call) = self.call(seq, tool_use_id)?;
        if call.result.is_some() {
            return Err(rejected(
                seq,
                "a rendered Claude tool result has its result already",
            ));
        }
        let unanswered = call.intended && !call.output;
        call.result = Some(block.clone());
        if unanswered {
            self.abandoned.insert(tool_use_id.clone());
        }
        self.settle();
        Ok(())
    }
}

fn rendered(
    id: &str,
    name: &str,
    wire: ToolOutputWire,
    tokens: u64,
) -> Result<Option<ContentBlock>, String> {
    let output = ToolOutput::from_wire(wire).map_err(|error| error.to_string())?;
    let reply = crate::claude_tools::tool_reply(output)?;
    if let ToolResultContent::Blocks(blocks) = &reply.content
        && blocks.iter().any(|block| block["type"] != "text")
    {
        return Ok(None);
    }
    let content = match name {
        "Read" => reply.content,
        "exec" | "wait" => crate::agent::bound_tool_result(reply.content, tokens).0,
        _ => {
            crate::agent::bound_tool_result(
                reply.content,
                crate::agent::DIRECT_TOOL_RESULT_TOKEN_LIMIT,
            )
            .0
        }
    };
    Ok(Some(ContentBlock::ToolResult {
        tool_use_id: id.to_owned(),
        content,
        is_error: (reply.is_error || name == "Bash").then_some(reply.is_error),
        extra: BTreeMap::new(),
    }))
}

pub(crate) fn tool_output(
    content: &ToolResultContent,
    is_error: bool,
    metadata: Option<&Value>,
) -> serde_json::Result<ToolOutputWire> {
    let mut output = match content {
        ToolResultContent::Text(text) => ToolOutput::text(text.clone()),
        ToolResultContent::Blocks(blocks) => ToolOutput::content(
            blocks
                .iter()
                .map(|block| match block["text"].as_str() {
                    Some(text) if block["type"] == "text" => ToolOutputContent::InputText {
                        text: text.to_owned(),
                    },
                    _ => ToolOutputContent::InputText {
                        text: Value::to_string(block),
                    },
                })
                .collect(),
        ),
    };
    output.success = !is_error;
    output.metadata = metadata.map(serde_json::value::to_raw_value).transpose()?;
    output.into_wire()
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ClaudeCourse {
    #[serde(default, skip_serializing_if = "crate::agent::FallbackLatch::is_main")]
    pub(crate) fallback_latch: crate::agent::FallbackLatch,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) escalated: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(crate) tool_error_streak: u32,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) summary_refused: bool,
}

impl ClaudeCourse {
    fn is_initial(&self) -> bool {
        *self == Self::default()
    }
}

fn is_zero<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct CodeCalls {
    total: u64,
    omitted: u64,
    rounds: VecDeque<Value>,
}

impl CodeCalls {
    const fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn extend(
        &mut self,
        seq: u64,
        total: u64,
        omitted: u64,
        rounds: &[Value],
    ) -> Result<(), FoldError> {
        let added = total
            .checked_sub(self.total)
            .ok_or_else(|| rejected(seq, "Claude code rounds count backwards"))?;
        let carried = rounds.len() as u64;
        let held = total
            .checked_sub(omitted)
            .filter(|held| carried <= added && carried <= *held)
            .ok_or_else(|| rejected(seq, "Claude code rounds hold more rounds than they add"))?;
        if carried < added {
            self.rounds.clear();
        }
        self.rounds.extend(rounds.iter().cloned());
        let held = usize::try_from(held).expect("held code rounds fit usize");
        let Some(dropped) = self.rounds.len().checked_sub(held) else {
            return Err(rejected(
                seq,
                "Claude code rounds keep rounds the fold never saw",
            ));
        };
        self.rounds.drain(..dropped);
        self.total = total;
        self.omitted = omitted;
        Ok(())
    }
}

pub(crate) struct Standing {
    pub(crate) course: ClaudeCourse,
    pub(crate) effort_pin: crate::agent::EffortPin,
    pub(crate) active_context_tokens: Option<u64>,
    pub(crate) tokens_anchor: u64,
    pub(crate) suppressed: bool,
    pub(crate) rapid_compactions: u8,
    pub(crate) rounds_since_compaction: u8,
    pub(crate) tasks: Option<Value>,
    pub(crate) code_rounds: Vec<Value>,
    pub(crate) code_omitted: u64,
}

impl ClaudeFold {
    pub(crate) fn standing(&self) -> Standing {
        let effort_pin = match &self.template {
            Some(template) if template.request.effort_updates => crate::agent::EffortPin::Pinned(
                template
                    .request
                    .output_config
                    .as_ref()
                    .and_then(|config| config.effort),
            ),
            _ => crate::agent::EffortPin::Unpinned,
        };
        Standing {
            course: self.course.clone(),
            effort_pin,
            active_context_tokens: match (
                crate::sim::mutated(crate::sim::Mutation::ResumeEstimatesContext),
                &self.open,
            ) {
                (true, _) => Some(self.context_tokens(&self.messages)),
                (false, _) => Some(self.context()),
            },
            tokens_anchor: self
                .open
                .as_ref()
                .map_or_else(|| self.context_tokens(&self.messages), |open| open.anchor),
            suppressed: self.continuing,
            rapid_compactions: self.rapid,
            rounds_since_compaction: self.rounds.saturating_sub(u8::from(self.replays())),
            tasks: self.tasks.clone(),
            code_rounds: self.code_calls.rounds.iter().cloned().collect(),
            code_omitted: self.code_calls.omitted,
        }
    }

    pub(crate) const fn course(&self) -> &ClaudeCourse {
        &self.course
    }

    pub(crate) const fn tasks(&self) -> Option<&Value> {
        self.tasks.as_ref()
    }

    pub(crate) const fn code_rounds_total(&self) -> u64 {
        self.code_calls.total
    }
}
