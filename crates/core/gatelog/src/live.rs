use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;

use nanocode_durability_core::StoreError;

use crate::content::{At, ContentIndex};
use crate::dictionary::{self, Dictionary, Level};
use crate::store::{ChunkKey, Head, LiveSink};
use crate::wire::{
    Block, ClientId, Content, Decoded, Entry, Hash, Header, Kind, Outcome, WireError, decode,
    decode_entries, kept_gates_each, put_entry, put_kept_gate, put_kept_gate_body, put_kept_header,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveEntry {
    pub at: At,
    pub turn: u64,
    pub entry: Entry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GateMeta {
    pub seq: u64,
    pub kind: Kind,
    pub epoch: u64,
    pub turn: u64,
    pub compressed: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveError {
    Wire(WireError),
    Gap { expected: u64, got: u64 },
    Dangling { seq: u64, entry: u64 },
    Unplaced(Hash),
    Head { head: Head, last: u64 },
    Untabled { seq: u64, tool: u64 },
    Unlisted(String),
}

impl fmt::Display for LiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wire(error) => write!(f, "{error}"),
            Self::Gap { expected, got } => {
                write!(f, "gate {got} arrived where {expected} was next")
            }
            Self::Dangling { seq, entry } => {
                write!(
                    f,
                    "a reference names entry {entry} of gate {seq}, outside the live context"
                )
            }
            Self::Unplaced(_) => {
                f.write_str("a chunk reference has no chunk row in the live context")
            }
            Self::Head { head, last } => {
                write!(
                    f,
                    "the head ends at {} but the live gates end at {last}",
                    head.last
                )
            }
            Self::Untabled { seq, tool } => {
                write!(
                    f,
                    "a tool use in gate {seq} names tool {tool}, outside the tool table in force"
                )
            }
            Self::Unlisted(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for LiveError {}

impl From<WireError> for LiveError {
    fn from(error: WireError) -> Self {
        Self::Wire(error)
    }
}

#[derive(Clone, Debug, Default)]
pub struct LiveContext {
    head: Head,
    gates: Vec<GateMeta>,
    cold: Cold,
    entries: Vec<LiveEntry>,
    tally: Tally,
    index: ContentIndex,
    chunks: HashMap<Hash, ChunkKey>,
    seen: HashSet<ClientId>,
    template: Option<Hash>,
    resident: usize,
    stored: u64,
    tools: Option<Vec<String>>,
    indexed: Option<Vec<String>>,
}

/// Entries of the gates before the latest turn, packed in their kept encoding:
/// one body per gate, in segments that are filled and never grown, so a long
/// session holds its history as bytes rather than as decoded entries. A full
/// segment is compressed once; reading it back decompresses it whole.
#[derive(Clone, Debug, Default)]
struct Cold {
    segments: Vec<Segment>,
    gates: Vec<ColdGate>,
    entries: usize,
    bytes: usize,
    last: LastRead,
}

/// The packed gate a lookup by place last decoded, so repeated contents
/// naming entries of one gate decompress and decode it once.
#[derive(Debug, Default)]
struct LastRead(std::sync::Mutex<Cursor>);

impl Clone for LastRead {
    fn clone(&self) -> Self {
        Self::default()
    }
}

#[derive(Clone, Debug)]
enum Segment {
    Open(Vec<u8>),
    Sealed { frame: Box<[u8]>, plain: usize },
}

#[derive(Clone, Copy, Debug)]
struct ColdGate {
    first: usize,
    segment: u32,
    start: u32,
    end: u32,
    /// Which of the gate's first 64 entries hold inline content, so a
    /// reference to one checks without decoding the gate.
    inline: u64,
}

/// The plain bytes of the sealed segment a reader last decompressed.
#[derive(Debug, Default)]
struct Plain {
    segment: Option<u32>,
    bytes: Vec<u8>,
}

const SEGMENT: usize = 64 * 1024;
const SEGMENT_DICTIONARY: Dictionary = Dictionary::GATELOG_V1;

const fn holds_inline(entry: &Entry) -> bool {
    matches!(entry.content(), Some(Content::Inline(_)))
}

impl Cold {
    fn push(&mut self, entries: &[LiveEntry], body: &mut Vec<u8>) {
        body.clear();
        let mut scratch = Vec::new();
        let mut inline = 0_u64;
        for (index, live) in entries.iter().enumerate() {
            put_entry(body, &mut scratch, &live.entry);
            if index < 64 && holds_inline(&live.entry) {
                inline |= 1 << index;
            }
        }
        let fits = matches!(
            self.segments.last(),
            Some(Segment::Open(bytes)) if bytes.capacity() - bytes.len() >= body.len()
        );
        if !fits {
            self.seal_last();
            self.segments
                .push(Segment::Open(Vec::with_capacity(SEGMENT.max(body.len()))));
        }
        let segment = self.segments.len() - 1;
        let Some(Segment::Open(bytes)) = self.segments.last_mut() else {
            unreachable!("the last segment was just opened")
        };
        let start = bytes.len();
        bytes.extend_from_slice(body);
        self.gates.push(ColdGate {
            first: self.entries,
            segment: u32::try_from(segment).expect("a session holds fewer than 2^32 segments"),
            start: u32::try_from(start).expect("a segment holds less than 4 GiB"),
            end: u32::try_from(bytes.len()).expect("a segment holds less than 4 GiB"),
            inline,
        });
        self.entries += entries.len();
        self.bytes += body.len();
    }

    /// Compresses the last segment when it shrinks by at least an eighth;
    /// otherwise trims it to its length.
    fn seal_last(&mut self) {
        let Some(last) = self.segments.last_mut() else {
            return;
        };
        let Segment::Open(bytes) = last else {
            return;
        };
        if bytes.is_empty() {
            return;
        }
        match dictionary::compress(bytes, SEGMENT_DICTIONARY, Level::MIN) {
            Ok(frame) if frame.len() < bytes.len() - bytes.len() / 8 => {
                *last = Segment::Sealed {
                    frame: frame.into_boxed_slice(),
                    plain: bytes.len(),
                };
            }
            _ => bytes.shrink_to_fit(),
        }
    }

    fn body<'a>(&'a self, gate: usize, plain: &'a mut Plain) -> &'a [u8] {
        let ColdGate {
            segment,
            start,
            end,
            ..
        } = self.gates[gate];
        let bytes = match &self.segments[segment as usize] {
            Segment::Open(bytes) => bytes.as_slice(),
            Segment::Sealed { frame, plain: len } => {
                if plain.segment != Some(segment) {
                    plain.bytes =
                        dictionary::decompress(frame, SEGMENT_DICTIONARY, Some(*len as u64))
                            .unwrap_or_else(|error| {
                                panic!(
                                    "a sealed segment decompresses as it was compressed: {error}"
                                )
                            });
                    plain.segment = Some(segment);
                }
                plain.bytes.as_slice()
            }
        };
        &bytes[start as usize..end as usize]
    }

    /// Whether an entry of a packed gate holds inline content, when the
    /// gate's bitmask covers it.
    fn inline(&self, gate: usize, entry: u64) -> Option<bool> {
        (entry < 64).then(|| self.gates[gate].inline >> entry & 1 == 1)
    }
}

/// What the live context answers about all of its entries without reading
/// the packed ones back.
#[derive(Clone, Debug, Default)]
struct Tally {
    turn_entries: usize,
    summaries: usize,
    last_close: Option<(usize, Outcome)>,
    templates: Vec<Hash>,
    logged: Vec<Vec<String>>,
    unordered: bool,
}

/// Every entry of the live context in log order: packed gates decode one at
/// a time, the latest turn's entries are borrowed.
pub struct Entries<'a> {
    live: &'a LiveContext,
    gate: usize,
    plain: Plain,
    decoded: std::vec::IntoIter<LiveEntry>,
    hot: std::slice::Iter<'a, LiveEntry>,
}

impl<'a> Iterator for Entries<'a> {
    type Item = Cow<'a, LiveEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(live) = self.decoded.next() {
                return Some(Cow::Owned(live));
            }
            if self.gate < self.live.cold.gates.len() {
                self.decoded = self.live.cold_gate(self.gate, &mut self.plain).into_iter();
                self.gate += 1;
                continue;
            }
            return self.hot.next().map(Cow::Borrowed);
        }
    }
}

/// The packed gate `LiveContext::get` last decoded, so reading entries by
/// index decodes each gate once. A cursor reads one unchanged live context.
#[derive(Debug, Default)]
pub struct Cursor {
    gate: Option<usize>,
    plain: Plain,
    held: Vec<LiveEntry>,
}

fn into_content(entry: Entry) -> Option<Content> {
    match entry {
        Entry::Input { content, .. } | Entry::Result { content, .. } | Entry::Summary(content) => {
            Some(content)
        }
        _ => None,
    }
}

enum Retabled {
    Index(u64),
    Block(Block),
}

impl LiveContext {
    #[must_use]
    pub fn new(head: Head) -> Self {
        Self {
            head,
            ..Self::default()
        }
    }

    #[must_use]
    pub const fn head(&self) -> Head {
        self.head
    }

    #[must_use]
    pub fn kept_reserve(&self) -> usize {
        let table = self.indexed.as_deref().map_or(1, |names| {
            16 + names.iter().map(|name| name.len() + 8).sum::<usize>()
        });
        let mut total = table
            .saturating_add(self.gates.len().saturating_mul(48))
            .saturating_add(self.cold.bytes);
        for live in &self.entries {
            let entry_bytes = match &live.entry {
                Entry::Input { content, .. } => 32 + content_reserve(content),
                Entry::Output { blocks, .. } => {
                    24 + blocks
                        .iter()
                        .map(|block| match block {
                            Block::Text(text) => 12 + text.len(),
                            Block::ToolUse { id, input, .. } => 32 + id.len() + input.len(),
                            Block::Thinking { text, signature } => {
                                24 + text.len() + signature.len()
                            }
                            Block::Redacted(bytes)
                            | Block::Native(bytes)
                            | Block::Retrieve(bytes) => 12 + bytes.len(),
                        })
                        .sum::<usize>()
                }
                Entry::Result { content, .. } => 36 + content_reserve(content),
                Entry::Template(_) => 40,
                Entry::Value { bytes, .. } => 20 + bytes.len(),
                Entry::Summary(content) => 16 + content_reserve(content),
                Entry::Seen(ids) => 16 + ids.len().saturating_mul(28),
                Entry::Close(_) => 4,
                Entry::Tools(names) => 16 + names.iter().map(|name| name.len() + 10).sum::<usize>(),
            };
            total = total.saturating_add(entry_bytes);
        }
        total
    }

    pub fn kept_into(&self, out: &mut Vec<u8>) -> bool {
        if let Some(names) = self.indexed.as_deref()
            && self
                .tally
                .logged
                .iter()
                .any(|logged| logged.as_slice() != names)
        {
            return false;
        }
        let start = out.len();
        put_kept_header(out, self.indexed.as_deref());
        let mut body = Vec::new();
        let mut scratch = Vec::new();
        let mut rest = self.entries.as_slice();
        let mut plain = Plain::default();
        for (at, gate) in self.gates.iter().enumerate() {
            if at < self.cold.gates.len() {
                let header = Header {
                    kind: gate.kind,
                    epoch: gate.epoch,
                    seq: gate.seq,
                    turn: gate.turn,
                };
                put_kept_gate_body(
                    out,
                    &header,
                    gate.compressed,
                    self.cold.body(at, &mut plain),
                );
                continue;
            }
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
                out,
                &mut body,
                &mut scratch,
                &header,
                gate.compressed,
                entries.iter().map(|live| &live.entry),
            );
        }
        if !rest.is_empty() {
            out.truncate(start);
            return false;
        }
        true
    }

    pub fn from_kept(head: Head, bytes: &[u8]) -> Result<Self, LiveError> {
        let mut live = Self::new(head);
        let indexed = kept_gates_each(bytes, |decoded| live.apply(decoded))?;
        live.stored = bytes.len() as u64;
        let last = live.gates.last().map_or(0, |gate| gate.seq);
        if last != head.last {
            return Err(LiveError::Head { head, last });
        }
        live.head = head.deferring(live.compacted());
        if let Some(names) = indexed {
            let matches_logged = live
                .tally
                .logged
                .iter()
                .all(|logged| logged.as_slice() == names.as_slice());
            if matches_logged {
                for entry in live.iter() {
                    if let Entry::Output { blocks, .. } = &entry.entry {
                        for block in blocks {
                            if let Block::ToolUse { tool, .. } = block
                                && usize::try_from(*tool)
                                    .ok()
                                    .is_none_or(|at| at >= names.len())
                            {
                                return Err(LiveError::Untabled {
                                    seq: entry.at.seq,
                                    tool: *tool,
                                });
                            }
                        }
                    }
                }
                live.indexed = Some(names);
            } else {
                live.retable(&names, |_, name, _| {
                    Err(format!("a kept live context's table lists no tool {name}"))
                })?;
            }
        }
        assert_eq!(
            live.head.last, head.last,
            "a kept live context ends at its head"
        );
        live.gates.shrink_to(live.gates.len().saturating_add(64));
        live.entries
            .shrink_to(live.entries.len().saturating_add(256));
        live.seen.shrink_to(live.seen.len().saturating_add(64));
        Ok(live)
    }

    pub fn claimed(&mut self, head: Head) {
        self.head = head.deferring(self.compacted());
    }

    fn compacted(&self) -> u64 {
        self.gates
            .iter()
            .rev()
            .find(|gate| gate.kind == Kind::Compaction)
            .map_or(0, |gate| gate.seq)
    }

    /// Every entry, in log order. Entries before the latest turn decode
    /// from their packed bodies as the iterator reaches them.
    #[must_use]
    pub fn iter(&self) -> Entries<'_> {
        Entries {
            live: self,
            gate: 0,
            plain: Plain::default(),
            decoded: Vec::new().into_iter(),
            hot: self.entries.iter(),
        }
    }

    /// The entry at `index` in log order.
    pub fn get<'a>(&'a self, index: usize, cursor: &mut Cursor) -> Option<Cow<'a, LiveEntry>> {
        let Some(hot) = index.checked_sub(self.cold.entries) else {
            let gate = self.cold.gates.partition_point(|gate| gate.first <= index) - 1;
            if cursor.gate != Some(gate) {
                cursor.held = self.cold_gate(gate, &mut cursor.plain);
                cursor.gate = Some(gate);
            }
            return cursor
                .held
                .get(index - self.cold.gates[gate].first)
                .cloned()
                .map(Cow::Owned);
        };
        self.entries.get(hot).map(Cow::Borrowed)
    }

    /// The entries of one turn, in log order, skipping the packed gates when
    /// they all come before it.
    pub fn turn_entries(&self, turn: u64) -> impl Iterator<Item = Cow<'_, LiveEntry>> {
        let packed = self.cold.gates.len();
        let before = packed > 0 && self.gates[packed - 1].turn < turn;
        Entries {
            live: self,
            gate: if before { packed } else { 0 },
            plain: Plain::default(),
            decoded: Vec::new().into_iter(),
            hot: self.entries.iter(),
        }
        .filter(move |live| live.turn == turn)
    }

    /// Every entry decoded into one vector: for checks and tools that
    /// compare whole contexts, not for a session's own reads.
    #[must_use]
    pub fn entries(&self) -> Vec<LiveEntry> {
        self.iter().map(Cow::into_owned).collect()
    }

    /// The number of entries, packed or not.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.cold.entries + self.entries.len()
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The entries still held decoded: every entry of the latest turn's gates,
    /// and possibly earlier ones. A caller filters them by turn.
    #[must_use]
    pub fn recent(&self) -> &[LiveEntry] {
        &self.entries
    }

    #[must_use]
    pub fn last(&self) -> Option<Cow<'_, LiveEntry>> {
        if let Some(live) = self.entries.last() {
            return Some(Cow::Borrowed(live));
        }
        let gate = self.cold.gates.len().checked_sub(1)?;
        self.cold_gate(gate, &mut Plain::default())
            .pop()
            .map(Cow::Owned)
    }

    /// Whether any entry carries a turn's content: an input, an output, a
    /// result or a value.
    #[must_use]
    pub const fn holds_turn(&self) -> bool {
        self.tally.turn_entries > 0
    }

    #[must_use]
    pub const fn has_summary(&self) -> bool {
        self.tally.summaries > 0
    }

    /// The index and outcome of the last close entry.
    #[must_use]
    pub const fn last_close(&self) -> Option<(usize, Outcome)> {
        self.tally.last_close
    }

    /// Every template digest an entry names, each once.
    #[must_use]
    pub fn templates(&self) -> &[Hash] {
        &self.tally.templates
    }

    /// The chunk rows the entries' contents name.
    pub fn chunk_keys(&self) -> impl Iterator<Item = ChunkKey> + '_ {
        self.chunks.values().copied()
    }

    fn cold_gate(&self, gate: usize, plain: &mut Plain) -> Vec<LiveEntry> {
        let meta = self.gates[gate];
        let entries = decode_entries(self.cold.body(gate, plain))
            .unwrap_or_else(|error| panic!("a packed gate decodes as it was encoded: {error}"));
        entries
            .into_iter()
            .enumerate()
            .map(|(index, entry)| LiveEntry {
                at: At {
                    seq: meta.seq,
                    entry: index as u64,
                },
                turn: meta.turn,
                entry,
            })
            .collect()
    }

    /// Packs the decoded entries of every gate before `end`.
    fn freeze(&mut self, end: usize) {
        let start = self.cold.gates.len();
        if end <= start {
            return;
        }
        let mut body = Vec::new();
        let mut from = 0;
        for gate in &self.gates[start..end] {
            let count = self.entries[from..]
                .iter()
                .take_while(|live| live.at.seq == gate.seq)
                .count();
            self.cold.push(&self.entries[from..from + count], &mut body);
            from += count;
        }
        self.entries.drain(..from);
        if self.entries.capacity() > 4 * self.entries.len() + 256 {
            self.entries.shrink_to(2 * self.entries.len() + 64);
        }
    }

    /// Packs every gate before the latest turn's first gate.
    fn settle(&mut self) {
        if self.tally.unordered {
            return;
        }
        let Some(last) = self.gates.last() else {
            return;
        };
        let turn = last.turn;
        let end = self.gates.len()
            - self
                .gates
                .iter()
                .rev()
                .take_while(|gate| gate.turn == turn)
                .count();
        self.freeze(end);
    }

    /// Decodes every packed gate back into the held entries.
    fn thaw(&mut self) {
        if self.cold.gates.is_empty() {
            return;
        }
        let mut all = Vec::with_capacity(self.len());
        let mut plain = Plain::default();
        for gate in 0..self.cold.gates.len() {
            all.extend(self.cold_gate(gate, &mut plain));
        }
        all.append(&mut self.entries);
        self.entries = all;
        self.cold = Cold::default();
    }

    #[must_use]
    pub fn gates(&self) -> &[GateMeta] {
        &self.gates
    }

    #[must_use]
    pub fn seen(&self, id: &ClientId) -> bool {
        self.seen.contains(id)
    }

    #[must_use]
    pub fn seen_ids(&self) -> Vec<ClientId> {
        let mut ids: Vec<ClientId> = self.seen.iter().copied().collect();
        ids.sort_unstable();
        ids
    }

    #[must_use]
    pub const fn template(&self) -> Option<Hash> {
        self.template
    }

    #[must_use]
    pub fn tools(&self) -> Option<&[String]> {
        self.tools.as_deref()
    }

    #[must_use]
    pub fn indexed(&self) -> Option<&[String]> {
        self.indexed.as_deref()
    }

    pub fn retable(
        &mut self,
        names: &[String],
        unlisted: impl Fn(&str, &str, &[u8]) -> Result<Block, String>,
    ) -> Result<(), LiveError> {
        if self.indexed.as_deref() == Some(names) {
            return Ok(());
        }
        self.thaw();
        let mut retabled = Vec::new();
        let mut table = self.indexed.as_deref();
        let fixed = table.is_some();
        for (at, live) in self.entries.iter().enumerate() {
            match &live.entry {
                Entry::Tools(logged) if !fixed => table = Some(logged),
                Entry::Output { blocks, .. } => {
                    let Some(table) = table else {
                        continue;
                    };
                    for (index, block) in blocks.iter().enumerate() {
                        let Block::ToolUse { id, tool, input } = block else {
                            continue;
                        };
                        let name = usize::try_from(*tool)
                            .ok()
                            .and_then(|tool| table.get(tool))
                            .ok_or(LiveError::Untabled {
                                seq: live.at.seq,
                                tool: *tool,
                            })?;
                        let moved = match names.iter().position(|known| known == name) {
                            Some(known) => Retabled::Index(known as u64),
                            None => Retabled::Block(
                                unlisted(id, name, input).map_err(LiveError::Unlisted)?,
                            ),
                        };
                        retabled.push((at, index, moved));
                    }
                }
                _ => {}
            }
        }
        for (at, index, moved) in retabled {
            let Some(LiveEntry {
                entry: Entry::Output { blocks, .. },
                ..
            }) = self.entries.get_mut(at)
            else {
                continue;
            };
            let Some(block) = blocks.get_mut(index) else {
                continue;
            };
            match (moved, block) {
                (Retabled::Index(known), Block::ToolUse { tool, .. }) => *tool = known,
                (Retabled::Block(native), block) => *block = native,
                (Retabled::Index(_), _) => {}
            }
        }
        self.indexed = Some(names.to_vec());
        self.settle();
        assert_eq!(
            self.indexed.as_deref(),
            Some(names),
            "the live context indexes the new table"
        );
        Ok(())
    }

    #[must_use]
    pub fn chunk(&self, hash: &Hash) -> Option<ChunkKey> {
        self.chunks.get(hash).copied()
    }

    #[must_use]
    pub fn compressed(&self, seq: u64) -> Option<u64> {
        self.gates
            .binary_search_by_key(&seq, |gate| gate.seq)
            .ok()
            .and_then(|at| self.gates[at].compressed)
    }

    pub const fn index(&mut self) -> &mut ContentIndex {
        &mut self.index
    }

    #[must_use]
    pub const fn stored(&self) -> u64 {
        self.stored
    }

    pub fn apply_stored(&mut self, decoded: Decoded, stored: u64) -> Result<(), LiveError> {
        let before = self.gates.len();
        self.apply(decoded)?;
        assert!(self.gates.len() <= before + 1, "one gate applies at a time");
        self.stored += stored;
        Ok(())
    }

    #[must_use]
    pub fn resident(&self) -> usize {
        self.resident + self.index.index_bytes()
    }

    #[must_use]
    pub fn entry(&self, seq: u64, entry: u64) -> Option<Cow<'_, LiveEntry>> {
        if let Ok(at) = self
            .entries
            .binary_search_by_key(&(seq, entry), |live| (live.at.seq, live.at.entry))
        {
            return Some(Cow::Borrowed(&self.entries[at]));
        }
        let gate = self.gates[..self.cold.gates.len()]
            .binary_search_by_key(&seq, |gate| gate.seq)
            .ok()?;
        let index = usize::try_from(entry).ok()?;
        let mut last = self
            .cold
            .last
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.gate != Some(gate) {
            last.held = self.cold_gate(gate, &mut last.plain);
            last.gate = Some(gate);
        }
        last.held.get(index).cloned().map(Cow::Owned)
    }

    /// Whether the entry at this place exists and holds inline content,
    /// reading packed gates only past their bitmask.
    fn names_inline(&self, seq: u64, entry: u64) -> bool {
        if let Ok(at) = self
            .entries
            .binary_search_by_key(&(seq, entry), |live| (live.at.seq, live.at.entry))
        {
            return holds_inline(&self.entries[at].entry);
        }
        let Ok(gate) =
            self.gates[..self.cold.gates.len()].binary_search_by_key(&seq, |gate| gate.seq)
        else {
            return false;
        };
        self.cold.inline(gate, entry).unwrap_or_else(|| {
            self.entry(seq, entry)
                .is_some_and(|live| holds_inline(&live.entry))
        })
    }

    #[must_use]
    pub fn resolve<'a>(&'a self, content: &'a Content) -> Cow<'a, Content> {
        let Content::Same { seq, entry } = content else {
            return Cow::Borrowed(content);
        };
        match self.entry(*seq, *entry) {
            Some(Cow::Borrowed(live)) => Cow::Borrowed(live.entry.content().unwrap_or(content)),
            Some(Cow::Owned(live)) => {
                into_content(live.entry).map_or(Cow::Borrowed(content), Cow::Owned)
            }
            None => Cow::Borrowed(content),
        }
    }

    #[must_use]
    pub fn open_calls(&self) -> Vec<(u64, u64, u64)> {
        self.open_calls_with(|blocks, at| matches!(blocks.get(at), Some(Block::ToolUse { .. })))
    }

    #[must_use]
    pub fn open_calls_with(&self, uses: impl Fn(&[Block], usize) -> bool) -> Vec<(u64, u64, u64)> {
        let Some(open) = self.gates.last().filter(|gate| gate.kind != Kind::Reply) else {
            return Vec::new();
        };
        let turn = open.turn;
        let mut effect = None;
        let mut first_seq = open.seq;
        for gate in self.gates.iter().rev().take_while(|gate| gate.turn == turn) {
            first_seq = gate.seq;
            if effect.is_none() && gate.kind == Kind::Effect {
                effect = Some(gate.seq);
            }
        }
        let Some(effect) = effect else {
            return Vec::new();
        };
        let mut calls = Vec::new();
        let mut done = HashSet::new();
        debug_assert!(
            self.cold.gates.len() <= self.gates.partition_point(|gate| gate.seq < first_seq),
            "the open turn's entries are held decoded"
        );
        let start = self.entries.partition_point(|live| live.at.seq < first_seq);
        for live in &self.entries[start..] {
            if live.turn != turn {
                continue;
            }
            match &live.entry {
                Entry::Output { call, blocks } if live.at.seq <= effect => {
                    for block in 0..blocks.len() {
                        if uses(blocks, block) {
                            calls.push((effect, *call, block as u64));
                        }
                    }
                }
                Entry::Result { call, block, .. } => {
                    done.insert((*call, *block));
                }
                _ => {}
            }
        }
        calls.retain(|(_, call, block)| !done.contains(&(*call, *block)));
        calls
    }

    fn reset(&mut self) {
        self.gates.clear();
        self.cold = Cold::default();
        self.entries.clear();
        self.tally = Tally::default();
        self.index = ContentIndex::default();
        self.chunks.clear();
        self.seen.clear();
        self.template = None;
        self.resident = 0;
        self.stored = 0;
        self.tools = None;
    }

    pub fn apply(&mut self, decoded: Decoded) -> Result<(), LiveError> {
        let Decoded {
            header,
            entries,
            compressed,
            ..
        } = decoded;
        let Header {
            kind,
            epoch,
            seq,
            turn,
        } = header;
        let expected = match self.gates.last() {
            Some(gate) => gate.seq + 1,
            None if self.head.last == 0 => 1,
            None => self.head.first(),
        };
        if seq != expected {
            return Err(LiveError::Gap { expected, got: seq });
        }
        if kind == Kind::Compaction {
            self.reset();
        } else if let Some(last) = self.gates.last() {
            if turn > last.turn {
                self.settle();
            } else if turn < last.turn && !self.tally.unordered {
                self.thaw();
                self.tally.unordered = true;
            }
        }
        let mut ord = 0_u32;
        for (index, entry) in entries.into_iter().enumerate() {
            let at = At {
                seq,
                entry: index as u64,
            };
            for content in contents(&entry) {
                self.check(content, at, &mut ord)?;
                self.index.record(content, at);
                if let Content::Inline(bytes) = content {
                    self.resident += bytes.len();
                }
            }
            match &entry {
                Entry::Input { id, .. } => {
                    self.seen.insert(*id);
                }
                Entry::Seen(ids) => self.seen.extend(ids.iter().map(|(_, id)| *id)),
                Entry::Template(digest) => {
                    self.template = Some(*digest);
                    if !self.tally.templates.contains(digest) {
                        self.tally.templates.push(*digest);
                    }
                }
                Entry::Tools(names) => {
                    self.tools = Some(names.clone());
                    if !self.tally.logged.contains(names) {
                        self.tally.logged.push(names.clone());
                    }
                }
                Entry::Summary(_) => self.tally.summaries += 1,
                Entry::Close(outcome) => self.tally.last_close = Some((self.len(), *outcome)),
                Entry::Output { .. } | Entry::Result { .. } | Entry::Value { .. } => {}
            }
            if matches!(
                entry,
                Entry::Input { .. }
                    | Entry::Output { .. }
                    | Entry::Result { .. }
                    | Entry::Value { .. }
            ) {
                self.tally.turn_entries += 1;
            }
            self.entries.push(LiveEntry { at, turn, entry });
        }
        self.gates.push(GateMeta {
            seq,
            kind,
            epoch,
            turn,
            compressed,
        });
        self.head = Head {
            epoch: self.head.epoch.max(epoch),
            last: seq,
            root: if kind == Kind::Compaction {
                seq
            } else {
                self.head.root
            },
            deferred_base: 0,
        };
        Ok(())
    }

    fn check(&mut self, content: &Content, at: At, ord: &mut u32) -> Result<(), LiveError> {
        match content {
            Content::Same { seq, entry } => {
                let earlier = At {
                    seq: *seq,
                    entry: *entry,
                };
                if earlier.seq > at.seq || (earlier.seq == at.seq && earlier.entry >= at.entry) {
                    return Err(LiveError::Dangling {
                        seq: *seq,
                        entry: *entry,
                    });
                }
                if !self.names_inline(*seq, *entry) {
                    return Err(LiveError::Dangling {
                        seq: *seq,
                        entry: *entry,
                    });
                }
            }
            Content::Chunks { chunks, .. } => {
                for chunk in chunks {
                    if let std::collections::hash_map::Entry::Vacant(slot) =
                        self.chunks.entry(chunk.hash)
                    {
                        slot.insert(ChunkKey {
                            seq: at.seq,
                            ord: *ord,
                            hash: chunk.hash,
                        });
                        *ord += 1;
                    }
                }
            }
            Content::Inline(_) | Content::Workspace { .. } => {}
        }
        Ok(())
    }
}

const fn content_reserve(content: &Content) -> usize {
    match content {
        Content::Inline(bytes) => 12 + bytes.len(),
        Content::Chunks { chunks, .. } => 24 + chunks.len().saturating_mul(44),
        Content::Same { .. } => 24,
        Content::Workspace { path, .. } => 80 + path.len(),
    }
}

fn contents(entry: &Entry) -> impl Iterator<Item = &Content> {
    entry.content().into_iter()
}

pub struct Resume {
    session_key: u64,
    live: Option<LiveContext>,
    failed: Option<LiveError>,
    read: u64,
    templates: Vec<(Hash, Vec<u8>)>,
    chunks: Vec<(ChunkKey, Vec<u8>)>,
}

impl Resume {
    #[must_use]
    pub const fn new(session_key: u64) -> Self {
        Self {
            session_key,
            live: None,
            failed: None,
            read: 0,
            templates: Vec::new(),
            chunks: Vec::new(),
        }
    }

    pub fn take_templates(&mut self) -> Vec<(Hash, Vec<u8>)> {
        std::mem::take(&mut self.templates)
    }

    pub fn take_chunks(&mut self) -> Vec<(ChunkKey, Vec<u8>)> {
        std::mem::take(&mut self.chunks)
    }

    #[must_use]
    pub const fn read(&self) -> u64 {
        self.read
    }

    pub fn finish(self, head: Head) -> Result<LiveContext, LiveError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        let mut live = self.live.unwrap_or_else(|| LiveContext::new(head));
        let last = live.gates.last().map_or(0, |gate| gate.seq);
        if last != head.last {
            return Err(LiveError::Head { head, last });
        }
        live.head = head.deferring(live.compacted());
        Ok(live)
    }
}

impl LiveSink for Resume {
    fn head(&mut self, head: Head) -> Result<(), StoreError> {
        self.live = Some(LiveContext::new(head));
        Ok(())
    }

    fn gate(&mut self, _seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.read += record.len() as u64;
        let Some(live) = self.live.as_mut() else {
            return Err(StoreError::Backend(
                "a gate arrived before the head".to_owned(),
            ));
        };
        let applied = decode(self.session_key, record)
            .map_err(LiveError::from)
            .and_then(|decoded| live.apply_stored(decoded, record.len() as u64));
        if let Err(error) = applied {
            let text = error.to_string();
            self.failed = Some(error);
            return Err(StoreError::Backend(text));
        }
        Ok(())
    }

    fn template(&mut self, digest: Hash, body: &[u8]) -> Result<(), StoreError> {
        self.templates.push((digest, body.to_vec()));
        Ok(())
    }

    fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError> {
        self.chunks.push((key, body.to_vec()));
        Ok(())
    }
}
