//! The section directory of the gate log's fold snapshot at version 7: the version, a section
//! count, one fixed entry per section (kind, flags, codec, dictionary, length and an xxh64 of the
//! section seeded with the session key), an xxh64 of everything before it, then the sections in
//! directory order. A reader checks the directory and every section before it reads one, keeps
//! the sections it knows, drops an optional one it does not, and refuses the body when a section
//! it requires is missing or one it does not know is required.

use nanocode_digest::xxh64;

use crate::dictionary::{self, Codec};
use crate::wire::{CHECK_BYTES, SnapshotReader, SnapshotWriter, WireError, seal_stream_with};

/// The snapshot head: the head JSON, the fold state and the live state, compressed together.
pub const HEAD: u8 = 0;
/// The live context's cold gates: segment table, one record per cold gate, the segment frames.
pub const GATELOG_COLD: u8 = 1;
/// The live context's indexes: seen client ids, whole-content entries, chunk hashes and keys.
pub const GATELOG_INDEX: u8 = 2;
/// The backend fold's cold blocks and the record per message that places them.
pub const FOLD_COLD: u8 = 3;
/// The retained encoded request body; a reader may drop it.
pub const WIRE_BODY: u8 = 4;

/// Every kind version 7 requires.
pub const REQUIRED: [u8; 4] = [HEAD, GATELOG_COLD, GATELOG_INDEX, FOLD_COLD];

/// Flag bit 0: a reader that does not use the section may drop it.
pub const OPTIONAL: u8 = 1;

pub const RAW: u8 = 0;
pub const ZSTD: u8 = 1;

const ENTRY_BYTES: usize = 24;
const SECTIONS_MAX: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Section {
    pub kind: u8,
    pub flags: u8,
    pub codec: u8,
    pub dictionary: u32,
    pub bytes: Vec<u8>,
}

impl Section {
    #[must_use]
    pub const fn raw(kind: u8, bytes: Vec<u8>) -> Self {
        Self {
            kind,
            flags: 0,
            codec: RAW,
            dictionary: 0,
            bytes,
        }
    }

    /// A section written through a snapshot writer with the session's codec: its zstd frame, or
    /// its bytes as they are when compressing saves nothing.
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
            },
        })
    }
}

/// Seals sections into a version 7 body, in kind order.
#[must_use]
pub fn seal_sections(session_key: u64, mut sections: Vec<Section>) -> Vec<u8> {
    sections.sort_by_key(|section| section.kind);
    assert!(
        sections.windows(2).all(|pair| pair[0].kind < pair[1].kind),
        "a snapshot holds each section kind once"
    );
    assert!(
        (1..=SECTIONS_MAX).contains(&sections.len()),
        "a snapshot holds between one and {SECTIONS_MAX} sections"
    );
    let total: usize = sections.iter().map(|section| section.bytes.len()).sum();
    let mut body = Vec::with_capacity(2 + sections.len() * ENTRY_BYTES + CHECK_BYTES + total);
    body.push(crate::formats::SECTIONED_SNAPSHOT);
    body.push(u8::try_from(sections.len()).expect("a snapshot's section count fits u8"));
    for section in &sections {
        body.push(section.kind);
        body.push(section.flags);
        body.push(section.codec);
        body.push(0);
        body.extend_from_slice(&section.dictionary.to_le_bytes());
        body.extend_from_slice(&(section.bytes.len() as u64).to_le_bytes());
        body.extend_from_slice(&xxh64(&section.bytes, session_key).to_le_bytes());
    }
    let check = xxh64(&body, session_key);
    body.extend_from_slice(&check.to_le_bytes());
    for section in &sections {
        body.extend_from_slice(&section.bytes);
    }
    assert_eq!(
        body.len(),
        2 + sections.len() * ENTRY_BYTES + CHECK_BYTES + total,
        "a sealed snapshot is its directory and its sections"
    );
    body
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

/// A version 7 body whose directory and sections checked out.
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

/// Whether a stored snapshot body is sectioned (version 7 or later), so the single-stream
/// readers of versions 4 to 6 leave it alone.
#[must_use]
pub fn sectioned(body: &[u8]) -> bool {
    body.first()
        .is_some_and(|&version| version >= crate::formats::SECTIONED_SNAPSHOT)
}

impl<'a> Sections<'a> {
    /// Opens a version 7 body: checks the directory's xxh64 and, when verify is set, every
    /// section's, then that the sections tile the rest of the body, that every required kind is
    /// there, and that no section it does not know is required. Drops the optional sections it
    /// does not know.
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

    /// A raw section's bytes; an error for a compressed one.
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

    /// A reader over a section, decompressing it when it is compressed.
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

/// The sections of a version 7 body as they are stored, without checking them: for simulators
/// that rewrite a section and seal the body again.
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
        });
    }
    Ok(sections)
}
