use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
    fs::{self, File, OpenOptions},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
};

use nanocode_digest::Sha256;
use nanocode_durability_core::{StateSummary, StoreError};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, DeserializeSeed, MapAccess, Visitor},
};
use serde_json::value::RawValue;

use super::{
    Documents, JOURNAL_READ_BUFFER_BYTES, Kind, Location, archive, backend, identity,
    index::digest_anchor,
};

pub(super) const FILE: &str = ".summaries-v2";
const PREVIOUS: &str = ".summaries";
const LEGACY: [&str; 2] = [".summaries.json.zst", ".summaries.json"];
const LENGTH_BYTES: usize = 4;
const PLAIN: u8 = b'{';

pub(super) struct Summaries {
    path: PathBuf,
    previous: PathBuf,
    legacy: [PathBuf; 2],
    loaded: Loaded,
    entries: HashMap<String, Box<Summary>>,
    copied: Vec<(String, Summary)>,
}

#[derive(PartialEq)]
enum Loaded {
    Nothing,
    Legacy(String),
    Journal { identity: String, end: u64 },
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Summary {
    #[serde(rename = "f", alias = "file")]
    pub(super) file: String,
    #[serde(rename = "l", alias = "length")]
    pub(super) length: u64,
    #[serde(rename = "r", alias = "revision")]
    pub(super) revision: u64,
    #[serde(
        rename = "s",
        alias = "summary",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) summary: Option<Raw>,
    #[serde(
        rename = "a",
        alias = "anchor",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) anchor: Option<Anchor>,
}

#[derive(Clone)]
pub(super) enum Raw {
    Owned(Box<RawValue>),
    Base(Arc<String>, Range<usize>),
}

impl Raw {
    pub(super) fn get(&self) -> &str {
        match self {
            Self::Owned(raw) => raw.get(),
            Self::Base(base, range) => &base[range.clone()],
        }
    }
}

impl Serialize for Raw {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Owned(raw) => raw.serialize(serializer),
            Self::Base(..) => serde_json::from_str::<&RawValue>(self.get())
                .map_err(serde::ser::Error::custom)?
                .serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Raw {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Box::<RawValue>::deserialize(deserializer).map(Self::Owned)
    }
}

#[derive(Deserialize)]
struct Based<'a> {
    #[serde(rename = "f", alias = "file")]
    file: String,
    #[serde(rename = "l", alias = "length")]
    length: u64,
    #[serde(rename = "r", alias = "revision")]
    revision: u64,
    #[serde(rename = "s", alias = "summary", default, borrow)]
    summary: Option<&'a RawValue>,
    #[serde(rename = "a", alias = "anchor", default)]
    anchor: Option<Anchor>,
}

struct Base<'a>(&'a Arc<String>);

impl<'de> DeserializeSeed<'de> for Base<'_> {
    type Value = HashMap<String, Box<Summary>>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for Base<'_> {
    type Value = HashMap<String, Box<Summary>>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a map of session summaries")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut entries = HashMap::new();
        while let Some((state_id, based)) = map.next_entry::<String, Based<'de>>()? {
            let summary = based.summary.map(|raw| {
                let start = raw.get().as_ptr().addr() - self.0.as_ptr().addr();
                Raw::Base(Arc::clone(self.0), start..start + raw.get().len())
            });
            entries.insert(
                state_id,
                Box::new(Summary {
                    file: based.file,
                    length: based.length,
                    revision: based.revision,
                    summary,
                    anchor: based.anchor,
                }),
            );
        }
        Ok(entries)
    }
}

#[derive(Serialize)]
struct PackedOut<'a> {
    #[serde(rename = "s", skip_serializing_if = "Option::is_none")]
    scope: Option<&'a str>,
    #[serde(rename = "p", skip_serializing_if = "Option::is_none")]
    parent: Option<&'a str>,
    #[serde(rename = "t", skip_serializing_if = "Option::is_none")]
    title: Option<&'a str>,
    #[serde(rename = "v", skip_serializing_if = "Option::is_none")]
    preview: Option<&'a str>,
    #[serde(rename = "a", skip_serializing_if = "no_attributes")]
    attributes: &'a BTreeMap<String, String>,
    #[serde(rename = "u")]
    updated_at_ms: u64,
    #[serde(rename = "r")]
    value: &'a RawValue,
}

#[derive(Deserialize)]
struct Packed<'a> {
    #[serde(rename = "s", default)]
    scope: Option<String>,
    #[serde(rename = "p", default)]
    parent: Option<String>,
    #[serde(rename = "t", default)]
    title: Option<String>,
    #[serde(rename = "v", default)]
    preview: Option<String>,
    #[serde(rename = "a", default)]
    attributes: BTreeMap<String, String>,
    #[serde(rename = "u")]
    updated_at_ms: u64,
    #[serde(rename = "r", borrow)]
    value: &'a RawValue,
}

fn no_attributes(attributes: &&BTreeMap<String, String>) -> bool {
    attributes.is_empty()
}

pub(super) fn created_at_ms(state_id: &str) -> Option<u64> {
    let (high, rest) = state_id.split_once('-')?;
    let (low, _) = rest.split_once('-')?;
    (high.len() == 8
        && low.len() == 4
        && high
            .bytes()
            .chain(low.bytes())
            .all(|byte| byte.is_ascii_hexdigit()))
    .then(|| u64::from_str_radix(&format!("{high}{low}"), 16).ok())
    .flatten()
}

fn derived(state_id: &str, scope: &str, updated_at_ms: u64) -> Option<[(&'static str, String); 5]> {
    let id = serde_json::to_string(state_id).ok()?;
    Some([
        ("session_id", id.clone()),
        ("workspace", serde_json::to_string(scope).ok()?),
        (
            "lineage",
            format!(
                "{{\"root_session_id\":{id},\"parent_session_id\":null,\"origin\":\"root\",\"depth\":0}}"
            ),
        ),
        ("created_at_ms", created_at_ms(state_id)?.to_string()),
        ("updated_at_ms", updated_at_ms.to_string()),
    ])
}

fn packed_value(state_id: &str, summary: &StateSummary) -> Option<String> {
    let derived = derived(state_id, summary.scope.as_deref()?, summary.updated_at_ms)?;
    let mut fields = serde_json::from_str::<BTreeMap<String, &RawValue>>(&summary.value).ok()?;
    for (key, text) in &derived {
        if fields.remove(*key)?.get() != text {
            return None;
        }
    }
    serde_json::to_string(&fields).ok()
}

pub(super) fn raw_summary(
    state_id: &str,
    summary: Option<&StateSummary>,
) -> Result<Option<Raw>, StoreError> {
    let Some(summary) = summary else {
        return Ok(None);
    };
    let value = match packed_value(state_id, summary) {
        Some(object) => object,
        None => serde_json::to_string(&summary.value).map_err(backend)?,
    };
    let value = serde_json::from_str::<&RawValue>(&value).map_err(backend)?;
    serde_json::value::to_raw_value(&PackedOut {
        scope: summary.scope.as_deref(),
        parent: summary.parent.as_deref(),
        title: summary.title.as_deref(),
        preview: summary.preview.as_deref(),
        attributes: &summary.attributes,
        updated_at_ms: summary.updated_at_ms,
        value,
    })
    .map(|raw| Some(Raw::Owned(raw)))
    .map_err(backend)
}

pub(super) fn unpacked(state_id: &str, raw: &str) -> serde_json::Result<StateSummary> {
    let packed = serde_json::from_str::<Packed>(raw)?;
    let stored = packed.value.get();
    let value = match stored.strip_prefix('{') {
        None => serde_json::from_str::<String>(stored)?,
        Some(rest) => {
            let derived = packed
                .scope
                .as_deref()
                .and_then(|scope| derived(state_id, scope, packed.updated_at_ms))
                .ok_or_else(|| {
                    <serde_json::Error as de::Error>::custom(
                        "a packed session summary without the fields it leaves out",
                    )
                })?;
            let mut value = String::with_capacity(
                stored.len()
                    + derived
                        .iter()
                        .map(|(key, text)| key.len() + text.len() + 4)
                        .sum::<usize>(),
            );
            value.push('{');
            for (index, (key, text)) in derived.iter().enumerate() {
                if index > 0 {
                    value.push(',');
                }
                value.push('"');
                value.push_str(key);
                value.push_str("\":");
                value.push_str(text);
            }
            if !rest.trim_start().starts_with('}') {
                value.push(',');
            }
            value.push_str(rest);
            value
        }
    };
    Ok(StateSummary {
        scope: packed.scope,
        parent: packed.parent,
        title: packed.title,
        preview: packed.preview,
        attributes: packed.attributes,
        updated_at_ms: packed.updated_at_ms,
        value,
    })
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(super) struct Anchor {
    pub(super) position: u64,
    #[serde(with = "hex_digest")]
    pub(super) digest: [u8; 32],
}

mod hex_digest {
    use std::fmt::{self, Write as _};

    use serde::{Deserializer, Serializer, de};

    pub(super) fn serialize<S: Serializer>(
        digest: &[u8; 32],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut text = String::with_capacity(digest.len() * 2);
        for byte in digest {
            write!(text, "{byte:02x}").map_err(serde::ser::Error::custom)?;
        }
        serializer.serialize_str(&text)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<[u8; 32], D::Error> {
        deserializer.deserialize_any(Digest)
    }

    struct Digest;

    impl<'de> de::Visitor<'de> for Digest {
        type Value = [u8; 32];

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a SHA-256 digest as hex or as bytes")
        }

        fn visit_str<E: de::Error>(self, text: &str) -> Result<Self::Value, E> {
            let mut digest = [0; 32];
            if text.len() != digest.len() * 2 {
                return Err(E::invalid_length(text.len(), &self));
            }
            for (byte, pair) in digest.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
                let nibble = |at: usize| char::from(pair[at]).to_digit(16);
                *byte = nibble(0)
                    .zip(nibble(1))
                    .and_then(|(high, low)| u8::try_from(high << 4 | low).ok())
                    .ok_or_else(|| E::invalid_value(de::Unexpected::Str(text), &self))?;
            }
            Ok(digest)
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut bytes: A) -> Result<Self::Value, A::Error> {
            let mut digest = [0; 32];
            for (index, byte) in digest.iter_mut().enumerate() {
                *byte = bytes
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(index, &self))?;
            }
            if bytes.next_element::<u8>()?.is_some() {
                return Err(de::Error::invalid_length(digest.len() + 1, &self));
            }
            Ok(digest)
        }
    }
}

impl Anchor {
    fn holds(self, path: &Path, length: u64) -> bool {
        let digest = || {
            let length = usize::try_from(length.checked_sub(self.position)?).ok()?;
            let location = Location {
                position: self.position,
                length,
            };
            digest_anchor(&mut File::open(path).ok()?, Some(location)).ok()
        };
        digest() == Some(self.digest)
    }
}

#[derive(Deserialize)]
struct Replaced<'a> {
    #[serde(rename = "type")]
    kind: Kind,
    #[serde(borrow)]
    state_id: Option<Cow<'a, str>>,
    revision: Option<u64>,
}

fn replaced(lines: &[u8], state_id: &str) -> Option<(u64, usize)> {
    let mut end = lines.strip_suffix(b"\n")?.len();
    let mut last = None;
    loop {
        let start = lines[..end]
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |at| at + 1);
        let last = *last.get_or_insert(start);
        if let Ok((entry, _)) = Documents::of::<Replaced>(&lines[start..end])
            && matches!(entry.kind, Kind::Replace | Kind::Import)
            && entry.state_id.as_deref() == Some(state_id)
        {
            return Some((entry.revision?, last));
        }
        end = start.checked_sub(1)?;
    }
}

fn ending(path: &Path, length: u64, state_id: &str) -> Option<(u64, Anchor)> {
    if archive::unarchived(path.file_name()?.to_str()?).is_some() {
        let stored = fs::read(path).ok()?;
        let (revision, _) = replaced(&archive::decompress(&stored).ok()?, state_id)?;
        let anchor = Anchor {
            position: 0,
            digest: Sha256::digest(&stored),
        };
        return Some((revision, anchor));
    }
    let mut file = File::open(path).ok()?;
    let mut wanted = JOURNAL_READ_BUFFER_BYTES as u64;
    loop {
        let start = length.saturating_sub(wanted);
        let mut bytes = vec![0; usize::try_from(length - start).ok()?];
        file.seek(SeekFrom::Start(start)).ok()?;
        file.read_exact(&mut bytes).ok()?;
        if !bytes.ends_with(b"\n") {
            return None;
        }
        let whole = match start {
            0 => Some(0),
            _ => bytes
                .iter()
                .position(|byte| *byte == b'\n')
                .map(|at| at + 1),
        };
        if let Some(whole) = whole
            && let Some((revision, last)) = replaced(&bytes[whole..], state_id)
        {
            let anchor = Anchor {
                position: start + (whole + last) as u64,
                digest: Sha256::digest(&bytes[whole + last..]),
            };
            return Some((revision, anchor));
        }
        if start == 0 {
            return None;
        }
        wanted = wanted.saturating_mul(2);
    }
}

impl Summaries {
    pub(super) fn new(directory: &Path) -> Self {
        Self {
            path: directory.join(FILE),
            previous: directory.join(PREVIOUS),
            legacy: LEGACY.map(|name| directory.join(name)),
            loaded: Loaded::Nothing,
            entries: HashMap::new(),
            copied: Vec::new(),
        }
    }

    pub(super) fn refresh(&mut self) {
        match fs::metadata(&self.path) {
            Ok(metadata) => self.refresh_journal(&self.path.clone(), &metadata),
            Err(_) => match fs::metadata(&self.previous) {
                Ok(metadata) => self.refresh_previous(&metadata),
                Err(_) => self.refresh_legacy(),
            },
        }
    }

    fn refresh_previous(&mut self, metadata: &fs::Metadata) {
        let Ok(current) = identity(metadata) else {
            return;
        };
        if self.loaded == Loaded::Legacy(current.clone()) {
            return;
        }
        self.loaded = Loaded::Nothing;
        self.refresh_journal(&self.previous.clone(), metadata);
        let mut unreadable = Vec::new();
        for (state_id, entry) in &mut self.entries {
            let Some(raw) = &entry.summary else {
                continue;
            };
            match serde_json::from_str::<StateSummary>(raw.get())
                .map_err(backend)
                .and_then(|summary| raw_summary(state_id, Some(&summary)))
            {
                Ok(summary) => entry.summary = summary,
                Err(_) => unreadable.push(state_id.clone()),
            }
        }
        for state_id in unreadable {
            self.entries.remove(&state_id);
        }
        self.loaded = Loaded::Legacy(current);
    }

    fn refresh_journal(&mut self, path: &Path, metadata: &fs::Metadata) {
        let Ok(identity) = identity(metadata) else {
            return;
        };
        let start = match &self.loaded {
            Loaded::Journal {
                identity: loaded,
                end,
            } if *loaded == identity && *end <= metadata.len() => Some(*end),
            _ => None,
        };
        if start == Some(metadata.len()) {
            return;
        }
        let read = File::open(path).and_then(|mut file| {
            file.seek(SeekFrom::Start(start.unwrap_or(0)))?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            Ok(bytes)
        });
        let bytes = match read {
            Ok(bytes) => bytes,
            Err(error) => {
                nanocode_trace::warn!(%error, "ignoring unreadable JSONL session summaries");
                return;
            }
        };
        let (changes, consumed) = match start {
            Some(end) => (bytes, end),
            None => match base(bytes) {
                Ok((entries, rest, consumed)) => {
                    self.entries = entries;
                    (rest, consumed)
                }
                Err(error) => {
                    nanocode_trace::warn!(%error, "ignoring unreadable JSONL session summaries");
                    self.entries.clear();
                    self.loaded = Loaded::Nothing;
                    return;
                }
            },
        };
        let mut applied = 0;
        let mut parsed = Vec::new();
        for line in changes.split_inclusive(|byte| *byte == b'\n') {
            if !line.ends_with(b"\n") {
                break;
            }
            match serde_json::from_slice::<Change>(line) {
                Ok(change) => parsed.push(change),
                Err(error) => {
                    nanocode_trace::warn!(%error, "ignoring unreadable JSONL session summaries");
                    break;
                }
            }
            applied += line.len();
        }
        let moving = parsed
            .iter()
            .filter_map(|change| match change {
                Change::Moved { from, .. } => Some(from.clone()),
                Change::Remember(_) => None,
            })
            .collect::<HashSet<_>>();
        let mut files = None;
        for change in parsed {
            change.replay(&mut self.entries, &mut files, &moving);
        }
        self.loaded = Loaded::Journal {
            identity,
            end: consumed + applied as u64,
        };
    }

    fn refresh_legacy(&mut self) {
        let Some((source, compressed)) = self
            .legacy
            .iter()
            .zip([true, false])
            .find(|(path, _)| path.is_file())
        else {
            return;
        };
        let Some(current) = fs::metadata(source)
            .ok()
            .and_then(|metadata| identity(&metadata).ok())
        else {
            return;
        };
        if self.loaded == Loaded::Legacy(current.clone()) {
            return;
        }
        let read = if compressed {
            fs::read(source)
                .and_then(|bytes| archive::decompress(&bytes))
                .map_err(backend)
                .and_then(|bytes| serde_json::from_slice(&bytes).map_err(backend))
        } else {
            File::open(source)
                .map_err(backend)
                .and_then(|file| serde_json::from_reader(BufReader::new(file)).map_err(backend))
        };
        match read {
            Ok(entries) => self.entries = entries,
            Err(error) => {
                nanocode_trace::warn!(%error, "ignoring unreadable JSONL session summaries")
            }
        }
        self.loaded = Loaded::Legacy(current);
    }

    pub(super) fn journal(&self) -> Option<Journaled<'_>> {
        match &self.loaded {
            Loaded::Journal { identity, end } => Some((identity, *end, &self.entries)),
            _ => None,
        }
    }

    pub(super) fn forget(&mut self) {
        if self.copied.is_empty() {
            self.entries = HashMap::new();
            self.loaded = Loaded::Nothing;
        }
    }

    pub(super) fn listed(&self, state_id: &str, file: &str, length: u64) -> Option<&Summary> {
        self.entries
            .get(state_id)
            .map(Box::as_ref)
            .filter(|known| known.file == file && known.length == length)
    }

    pub(super) fn known(&self, state_id: &str) -> Option<&Summary> {
        self.entries.get(state_id).map(Box::as_ref)
    }

    pub(super) fn current(&self, state_id: &str, file: &str, length: u64) -> bool {
        self.entries
            .get(state_id)
            .is_some_and(|known| known.file == file && known.length == length)
    }

    pub(super) fn colocated(
        &mut self,
        state_id: &str,
        file: &str,
        length: u64,
        revision: u64,
    ) -> Option<&Summary> {
        let known = self
            .entries
            .get_mut(state_id)
            .filter(|known| known.file == file && known.revision == revision)?;
        known.length = length;
        Some(known)
    }

    pub(super) fn copied(
        &mut self,
        state_id: &str,
        file: &str,
        path: &Path,
        length: u64,
        revision: Option<u64>,
    ) -> Option<&Summary> {
        let known = self
            .entries
            .get_mut(state_id)
            .filter(|known| known.length == length)?;
        let same = match (revision, known.anchor) {
            (Some(revision), _) => known.revision == revision,
            (None, Some(anchor)) => anchor.holds(path, length),
            (None, None) => match ending(path, length, state_id) {
                Some((revision, anchor)) if revision == known.revision => {
                    known.anchor = Some(anchor);
                    true
                }
                _ => false,
            },
        };
        if !same {
            return None;
        }
        known.file = file.to_owned();
        self.copied
            .push((state_id.to_owned(), Summary::clone(known)));
        Some(known)
    }

    pub(super) fn settle(&mut self) -> Result<(), StoreError> {
        let copied = std::mem::take(&mut self.copied);
        self.remember(copied)
    }

    pub(super) fn remember(
        &mut self,
        remembered: Vec<(String, Summary)>,
    ) -> Result<(), StoreError> {
        if remembered.is_empty() {
            return Ok(());
        }
        self.record(Change::Remember(remembered.into_iter().collect()))
    }

    fn record(&mut self, change: Change) -> Result<(), StoreError> {
        let mut line = serde_json::to_vec(&change).map_err(backend)?;
        line.push(b'\n');
        if self.append(&line)? {
            if matches!(self.loaded, Loaded::Journal { .. }) {
                change.apply(&mut self.entries);
            }
            return Ok(());
        }
        self.refresh();
        change.apply(&mut self.entries);
        self.rewrite()
    }

    fn append(&mut self, line: &[u8]) -> Result<bool, StoreError> {
        let mut file = match OpenOptions::new().read(true).append(true).open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(backend(error)),
        };
        let length = file.metadata().map_err(backend)?.len();
        let mut prefix = [0; LENGTH_BYTES];
        let mut format = [0];
        if file
            .read_exact(&mut prefix)
            .and_then(|()| file.read_exact(&mut format))
            .is_err()
            || format != [PLAIN]
        {
            return Ok(false);
        }
        let base = LENGTH_BYTES as u64 + u64::from(u32::from_le_bytes(prefix));
        if length < base || (length - base) + line.len() as u64 > base {
            return Ok(false);
        }
        if length > base {
            let mut last = [0];
            file.seek(SeekFrom::Start(length - 1)).map_err(backend)?;
            file.read_exact(&mut last).map_err(backend)?;
            if last != *b"\n" {
                return Ok(false);
            }
        }
        file.write_all(line).map_err(backend)?;
        let identity = identity(&file.metadata().map_err(backend)?)?;
        if let Loaded::Journal {
            identity: loaded,
            end,
        } = &mut self.loaded
            && *loaded == identity
            && *end == length
        {
            *end += line.len() as u64;
        }
        Ok(true)
    }

    fn rewrite(&mut self) -> Result<(), StoreError> {
        let directory = self
            .path
            .parent()
            .ok_or_else(|| backend("JSONL session summaries have no directory"))?;
        let mut temporary =
            nanocode_platform::TemporaryFile::create_in(directory, FILE, None).map_err(backend)?;
        let frame = serde_json::to_vec(&self.entries).map_err(backend)?;
        let length = u32::try_from(frame.len())
            .map_err(|_| backend("JSONL session summaries are too large"))?;
        temporary
            .write_all(&length.to_le_bytes())
            .and_then(|()| temporary.write_all(&frame))
            .map_err(backend)?;
        let file = temporary
            .persist(&self.path)
            .map_err(|error| backend(error.error))?;
        self.loaded = Loaded::Journal {
            identity: identity(&file.metadata().map_err(backend)?)?,
            end: (LENGTH_BYTES + frame.len()) as u64,
        };
        for legacy in self.legacy.iter().chain([&self.previous]) {
            match fs::remove_file(legacy) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(backend(error)),
            }
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
pub(super) enum Change {
    #[serde(rename = "r", alias = "remember")]
    Remember(HashMap<String, Summary>),
    #[serde(rename = "m", alias = "moved")]
    Moved {
        #[serde(rename = "f", alias = "from")]
        from: String,
        #[serde(rename = "t", alias = "to")]
        to: String,
        #[serde(rename = "l", alias = "length")]
        length: u64,
        #[serde(
            rename = "a",
            alias = "anchor",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        anchor: Option<Anchor>,
    },
}

impl Change {
    fn apply(&self, entries: &mut HashMap<String, Box<Summary>>) {
        match self {
            Self::Remember(remembered) => entries.extend(
                remembered
                    .iter()
                    .map(|(state_id, summary)| (state_id.clone(), Box::new(summary.clone()))),
            ),
            Self::Moved {
                from,
                to,
                length,
                anchor,
            } => {
                for entry in entries.values_mut().filter(|entry| entry.file == *from) {
                    entry.file.clone_from(to);
                    entry.length = *length;
                    entry.anchor = *anchor;
                }
            }
        }
    }
}

impl Change {
    fn replay(
        self,
        entries: &mut HashMap<String, Box<Summary>>,
        files: &mut Option<HashMap<String, Vec<String>>>,
        moving: &HashSet<String>,
    ) {
        match self {
            Self::Remember(remembered) => {
                for (state_id, summary) in remembered {
                    if let Some(files) = files {
                        if let Some(ids) = entries
                            .get(&state_id)
                            .and_then(|known| files.get_mut(&known.file))
                        {
                            ids.retain(|id| *id != state_id);
                        }
                        if moving.contains(&summary.file) {
                            files
                                .entry(summary.file.clone())
                                .or_default()
                                .push(state_id.clone());
                        }
                    }
                    entries.insert(state_id, Box::new(summary));
                }
            }
            Self::Moved {
                from,
                to,
                length,
                anchor,
            } => {
                let files = files.get_or_insert_with(|| {
                    let mut files = HashMap::<String, Vec<String>>::new();
                    for (state_id, entry) in entries
                        .iter()
                        .filter(|(_, entry)| moving.contains(&entry.file))
                    {
                        files
                            .entry(entry.file.clone())
                            .or_default()
                            .push(state_id.clone());
                    }
                    files
                });
                let Some(moved) = files.remove(&from) else {
                    return;
                };
                for state_id in &moved {
                    if let Some(entry) = entries.get_mut(state_id) {
                        entry.file.clone_from(&to);
                        entry.length = length;
                        entry.anchor = anchor;
                    }
                }
                if moving.contains(&to) {
                    files.entry(to).or_default().extend(moved);
                }
            }
        }
    }
}

type Entries = (HashMap<String, Box<Summary>>, Vec<u8>, u64);

pub(super) type Journaled<'a> = (&'a str, u64, &'a HashMap<String, Box<Summary>>);

fn base(mut bytes: Vec<u8>) -> Result<Entries, StoreError> {
    let unreadable = || backend("JSONL session summaries are truncated");
    let (length, rest) = bytes
        .split_first_chunk::<LENGTH_BYTES>()
        .ok_or_else(unreadable)?;
    let length = usize::try_from(u32::from_le_bytes(*length)).map_err(|_| unreadable())?;
    if rest.len() < length {
        return Err(unreadable());
    }
    let rest = bytes.split_off(LENGTH_BYTES + length);
    bytes.drain(..LENGTH_BYTES);
    let frame = match bytes.first() {
        Some(&PLAIN) => bytes,
        _ => archive::decompress(&bytes).map_err(backend)?,
    };
    let frame = Arc::new(String::from_utf8(frame).map_err(backend)?);
    let mut deserializer = serde_json::Deserializer::from_str(&frame);
    let entries = Base(&frame)
        .deserialize(&mut deserializer)
        .and_then(|entries| deserializer.end().map(|()| entries))
        .map_err(backend)?;
    Ok((entries, rest, (LENGTH_BYTES + length) as u64))
}
