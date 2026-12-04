
use std::sync::Arc;

use nanocode_digest::xxh64;
use nanocode_durability_core::SectionSource;

use crate::dictionary::{self, Codec};
use crate::wire::{CHECK_BYTES, SnapshotReader, SnapshotWriter, WireError, seal_stream_with};

pub const HEAD: u8 = 0;
pub const GATELOG_COLD: u8 = 1;
pub const GATELOG_INDEX: u8 = 2;
pub const FOLD_COLD: u8 = 3;
pub const WIRE_BODY: u8 = 4;

pub const REQUIRED: [u8; 4] = [HEAD, GATELOG_COLD, GATELOG_INDEX, FOLD_COLD];

pub const OPTIONAL: u8 = 1;

pub const RAW: u8 = 0;
pub const ZSTD: u8 = 1;

const ENTRY_BYTES: usize = 24;
const PACKED_HEAD: usize = 16;

const fn packed_seed(session_key: u64, dictionary: u32) -> u64 {
    session_key ^ (dictionary as u64).rotate_left(32)
}
const SECTIONS_MAX: usize = 16;

#[derive(Clone)]
pub struct Section {
    pub kind: u8,
    pub flags: u8,
    pub codec: u8,
    pub dictionary: u32,
    pub bytes: Vec<u8>,
    pub source: Option<Arc<dyn SectionSource>>,
}

impl std::fmt::Debug for Section {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Section")
            .field("kind", &self.kind)
            .field("flags", &self.flags)
            .field("codec", &self.codec)
            .field("len", &self.len())
            .finish()
    }
}

impl PartialEq for Section {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.flags == other.flags
            && self.codec == other.codec
            && self.dictionary == other.dictionary
            && self.bytes == other.bytes
            && self.source.is_none()
            && other.source.is_none()
    }
}

impl Section {
    #[must_use]
    pub fn len(&self) -> usize {
        self.source.as_ref().map_or(self.bytes.len(), |source| {
            usize::try_from(source.section_len()).unwrap_or(usize::MAX)
        })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn packed(
        kind: u8,
        codec: Codec,
        session_key: u64,
        plain: Vec<u8>,
    ) -> Result<Self, WireError> {
        let Codec::Zstd { dictionary, .. } = codec else {
            return Ok(Self::raw(kind, plain));
        };
        let level = crate::dictionary::Level::new(crate::dictionary::LEVEL_MAX)
            .expect("the highest gate codec level is a level");
        let frame = dictionary::compress(&plain, dictionary, level)?;
        if frame.len() + PACKED_HEAD >= plain.len() - plain.len() / 8 {
            return Ok(Self::raw(kind, plain));
        }
        let id = u32::try_from(dictionary.id()).map_err(|_| WireError::Dictionary(dictionary.id()))?;
        let mut bytes = Vec::with_capacity(PACKED_HEAD + frame.len());
        bytes.extend_from_slice(&(plain.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&xxh64(&plain, packed_seed(session_key, id)).to_le_bytes());
        bytes.extend_from_slice(&frame);
        Ok(Self {
            kind,
            flags: 0,
            codec: ZSTD,
            dictionary: id,
            bytes,
            source: None,
        })
    }

    #[must_use]
    pub fn sourced(kind: u8, source: Arc<dyn SectionSource>) -> Self {
        Self {
            kind,
            flags: 0,
            codec: RAW,
            dictionary: 0,
            bytes: Vec::new(),
            source: Some(source),
        }
    }

    #[must_use]
    pub const fn raw(kind: u8, bytes: Vec<u8>) -> Self {
        Self {
            kind,
            flags: 0,
            codec: RAW,
            dictionary: 0,
            bytes,
            source: None,
        }
    }

    pub fn streamed<E: From<WireError>>(
        kind: u8,
        codec: Codec,
        produce: impl FnMut(&mut SnapshotWriter) -> Result<(), E>,
    ) -> Result<Self, E> {
        let (dictionary, bytes) = seal_stream_with(codec, produce)?;
        Ok(match dictionary {
            None => Self::raw(kind, bytes),
            Some(id) => Self {
                kind,
                flags: 0,
                codec: ZSTD,
                dictionary: u32::try_from(id).map_err(|_| WireError::Dictionary(id))?,
                bytes,
                source: None,
            },
        })
    }
}

#[must_use]
pub fn seal_sections(session_key: u64, mut sections: Vec<Section>) -> Result<Vec<u8>, WireError> {
    sections.sort_by_key(|section| section.kind);
    assert!(
        sections.windows(2).all(|pair| pair[0].kind < pair[1].kind),
        "a snapshot holds each section kind once"
    );
    assert!(
        (1..=SECTIONS_MAX).contains(&sections.len()),
        "a snapshot holds between one and {SECTIONS_MAX} sections"
    );
    let total: usize = sections.iter().map(Section::len).sum();
    let directory = 2 + sections.len() * ENTRY_BYTES;
    let mut body = Vec::with_capacity(directory + CHECK_BYTES + total);
    body.push(crate::formats::SECTIONED_SNAPSHOT);
    body.push(u8::try_from(sections.len()).expect("a snapshot's section count fits u8"));
    body.resize(directory + CHECK_BYTES, 0);
    for (index, section) in sections.iter().enumerate() {
        let at = body.len();
        match &section.source {
            Some(source) => source
                .write_section(&mut |chunk| {
                    body.extend_from_slice(chunk);
                    Ok(())
                })
                .map_err(|error| WireError::Codec(error.to_string()))?,
            None => body.extend_from_slice(&section.bytes),
        }
        let len = body.len() - at;
        if len != section.len() {
            return Err(WireError::Length {
                declared: section.len() as u64,
                actual: len as u64,
            });
        }
        let check = xxh64(&body[at..], session_key);
        let entry = &mut body[2 + index * ENTRY_BYTES..2 + (index + 1) * ENTRY_BYTES];
        entry[0] = section.kind;
        entry[1] = section.flags;
        entry[2] = section.codec;
        entry[3] = 0;
        entry[4..8].copy_from_slice(&section.dictionary.to_le_bytes());
        entry[8..16].copy_from_slice(&(len as u64).to_le_bytes());
        entry[16..24].copy_from_slice(&check.to_le_bytes());
    }
    let check = xxh64(&body[..directory], session_key);
    body[directory..directory + CHECK_BYTES].copy_from_slice(&check.to_le_bytes());
    assert_eq!(
        body.len(),
        directory + CHECK_BYTES + total,
        "a sealed snapshot is its directory and its sections"
    );
    Ok(body)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub kind: u8,
    pub flags: u8,
    pub codec: u8,
    pub dictionary: u32,
    pub at: usize,
    pub len: usize,
}

#[derive(Clone, Debug)]
pub struct Sections<'a> {
    body: &'a [u8],
    entries: Vec<Entry>,
}

fn word<const N: usize>(bytes: &[u8], at: usize) -> Result<[u8; N], WireError> {
    bytes
        .get(at..at + N)
        .and_then(|slice| slice.try_into().ok())
        .ok_or(WireError::Truncated)
}

#[must_use]
pub fn sectioned(body: &[u8]) -> bool {
    body.first()
        .is_some_and(|&version| version >= crate::formats::SECTIONED_SNAPSHOT)
}

impl<'a> Sections<'a> {
    pub fn open(session_key: u64, body: &'a [u8], verify: bool) -> Result<Self, WireError> {
        let [version] = word::<1>(body, 0)?;
        if version != crate::formats::SECTIONED_SNAPSHOT || !crate::formats::snapshot_reads(version)
        {
            return Err(WireError::Version(version));
        }
        let [count] = word::<1>(body, 1)?;
        let count = usize::from(count);
        if count == 0 || count > SECTIONS_MAX {
            return Err(WireError::Tag {
                what: "snapshot section count",
                byte: u8::try_from(count).unwrap_or(u8::MAX),
            });
        }
        let directory = 2 + count * ENTRY_BYTES;
        let stored = u64::from_le_bytes(word::<CHECK_BYTES>(body, directory)?);
        if verify {
            let computed = xxh64(&body[..directory], session_key);
            if stored != computed {
                return Err(WireError::Checksum { stored, computed });
            }
        }
        let mut at = directory + CHECK_BYTES;
        let mut entries = Vec::with_capacity(count);
        let mut last = None;
        for index in 0..count {
            let base = 2 + index * ENTRY_BYTES;
            let [kind, flags, codec, reserved] = word::<4>(body, base)?;
            let dictionary = u32::from_le_bytes(word::<4>(body, base + 4)?);
            let len = u64::from_le_bytes(word::<8>(body, base + 8)?);
            let check = u64::from_le_bytes(word::<8>(body, base + 16)?);
            if last.is_some_and(|last| kind <= last) {
                return Err(WireError::Tag {
                    what: "snapshot section order",
                    byte: kind,
                });
            }
            last = Some(kind);
            if flags & !OPTIONAL != 0 || reserved != 0 {
                return Err(WireError::Flags(flags | reserved));
            }
            let len = usize::try_from(len).map_err(|_| WireError::Truncated)?;
            let end = at.checked_add(len).ok_or(WireError::Truncated)?;
            let bytes = body.get(at..end).ok_or(WireError::Truncated)?;
            if verify {
                let computed = xxh64(bytes, session_key);
                if check != computed {
                    return Err(WireError::Checksum {
                        stored: check,
                        computed,
                    });
                }
            }
            match codec {
                RAW if dictionary == 0 => {}
                ZSTD if dictionary::shipped(u64::from(dictionary)).is_some() => {}
                RAW | ZSTD => return Err(WireError::Dictionary(u64::from(dictionary))),
                _ => {
                    return Err(WireError::Tag {
                        what: "snapshot section codec",
                        byte: codec,
                    });
                }
            }
            let known = kind <= WIRE_BODY;
            if known {
                entries.push(Entry {
                    kind,
                    flags,
                    codec,
                    dictionary,
                    at,
                    len,
                });
            } else if flags & OPTIONAL == 0 {
                return Err(WireError::Tag {
                    what: "required snapshot section",
                    byte: kind,
                });
            }
            at = end;
        }
        if at != body.len() {
            return Err(WireError::Trailing(body.len() - at));
        }
        for kind in REQUIRED {
            if !entries.iter().any(|entry| entry.kind == kind) {
                return Err(WireError::Tag {
                    what: "missing snapshot section",
                    byte: kind,
                });
            }
        }
        Ok(Self { body, entries })
    }

    #[must_use]
    pub fn entry(&self, kind: u8) -> Option<Entry> {
        self.entries
            .iter()
            .copied()
            .find(|entry| entry.kind == kind)
    }

    pub fn raw(&self, kind: u8) -> Result<Option<&'a [u8]>, WireError> {
        let Some(entry) = self.entry(kind) else {
            return Ok(None);
        };
        if entry.codec != RAW {
            return Err(WireError::Tag {
                what: "raw snapshot section codec",
                byte: entry.codec,
            });
        }
        Ok(Some(&self.body[entry.at..entry.at + entry.len]))
    }

    pub fn unpacked(
        &self,
        kind: u8,
        session_key: u64,
    ) -> Result<Option<std::borrow::Cow<'a, [u8]>>, WireError> {
        let Some(entry) = self.entry(kind) else {
            return Ok(None);
        };
        let bytes = &self.body[entry.at..entry.at + entry.len];
        if entry.codec == RAW {
            return Ok(Some(std::borrow::Cow::Borrowed(bytes)));
        }
        let plain_len = u64::from_le_bytes(word::<8>(bytes, 0)?);
        let stored = u64::from_le_bytes(word::<8>(bytes, 8)?);
        let frame = bytes.get(PACKED_HEAD..).ok_or(WireError::Truncated)?;
        let dictionary = dictionary::shipped(u64::from(entry.dictionary))
            .ok_or(WireError::Dictionary(u64::from(entry.dictionary)))?;
        let checked = !crate::sim::mutated(crate::sim::Mutation::SnapshotPlainUnchecked);
        let plain = dictionary::decompress(frame, dictionary, checked.then_some(plain_len))?;
        let computed = xxh64(&plain, packed_seed(session_key, entry.dictionary));
        if checked && (plain.len() as u64 != plain_len || computed != stored) {
            return Err(WireError::Checksum { stored, computed });
        }
        Ok(Some(std::borrow::Cow::Owned(plain)))
    }

    pub fn reader(&self, kind: u8) -> Result<Option<SnapshotReader<'a>>, WireError> {
        let Some(entry) = self.entry(kind) else {
            return Ok(None);
        };
        let bytes = &self.body[entry.at..entry.at + entry.len];
        let dictionary = (entry.codec == ZSTD).then_some(u64::from(entry.dictionary));
        SnapshotReader::frame(bytes, dictionary).map(Some)
    }

    #[must_use]
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }
}

pub fn stored_sections(body: &[u8]) -> Result<Vec<Section>, WireError> {
    let [count] = word::<1>(body, 1)?;
    let count = usize::from(count);
    let mut at = 2 + count * ENTRY_BYTES + CHECK_BYTES;
    let mut sections = Vec::with_capacity(count);
    for index in 0..count {
        let base = 2 + index * ENTRY_BYTES;
        let [kind, flags, codec, _] = word::<4>(body, base)?;
        let dictionary = u32::from_le_bytes(word::<4>(body, base + 4)?);
        let len = usize::try_from(u64::from_le_bytes(word::<8>(body, base + 8)?))
            .map_err(|_| WireError::Truncated)?;
        let bytes = body.get(at..at + len).ok_or(WireError::Truncated)?.to_vec();
        at += len;
        sections.push(Section {
            kind,
            flags,
            codec,
            dictionary,
            bytes,
            source: None,
        });
    }
    Ok(sections)
}
