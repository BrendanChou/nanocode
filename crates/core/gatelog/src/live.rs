use std::collections::{HashMap, HashSet};
use std::fmt;

use nanocode_durability_core::StoreError;

use crate::content::{At, ContentIndex};
use crate::store::{ChunkKey, Head, LiveSink};
use crate::wire::{
    Block, ClientId, Content, Decoded, Entry, Hash, Header, Kind, WireError, decode,
    kept_gates_each, put_kept_gate, put_kept_header,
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
    entries: Vec<LiveEntry>,
    index: ContentIndex,
    chunks: HashMap<Hash, ChunkKey>,
    seen: HashSet<ClientId>,
    template: Option<Hash>,
    resident: usize,
    stored: u64,
    tools: Option<Vec<String>>,
    indexed: Option<Vec<String>>,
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
        let mut total = table.saturating_add(self.gates.len().saturating_mul(48));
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
            && self.entries.iter().any(
                |live| matches!(&live.entry, Entry::Tools(logged) if logged.as_slice() != names),
            )
        {
            return false;
        }
        let start = out.len();
        put_kept_header(out, self.indexed.as_deref());
        let mut body = Vec::new();
        let mut scratch = Vec::new();
        let mut rest = self.entries.as_slice();
        for gate in &self.gates {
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
            let matches_logged = live.entries.iter().all(|entry| {
                !matches!(&entry.entry, Entry::Tools(logged) if logged.as_slice() != names.as_slice())
            });
            if matches_logged {
                for entry in &live.entries {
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

    #[must_use]
    pub fn entries(&self) -> &[LiveEntry] {
        &self.entries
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
    pub fn entry(&self, seq: u64, entry: u64) -> Option<&LiveEntry> {
        self.entries
            .binary_search_by_key(&(seq, entry), |live| (live.at.seq, live.at.entry))
            .ok()
            .map(|at| &self.entries[at])
    }

    #[must_use]
    pub fn resolve<'a>(&'a self, content: &'a Content) -> &'a Content {
        match content {
            Content::Same { seq, entry } => self
                .entry(*seq, *entry)
                .and_then(|live| live.entry.content())
                .unwrap_or(content),
            _ => content,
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
        self.entries.clear();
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
                Entry::Template(digest) => self.template = Some(*digest),
                Entry::Tools(names) => self.tools = Some(names.clone()),
                _ => {}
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
                let known = self.entry(*seq, *entry).is_some_and(|live| {
                    live.entry
                        .content()
                        .is_some_and(|content| matches!(content, Content::Inline(_)))
                });
                if !known {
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

fn content_reserve(content: &Content) -> usize {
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
