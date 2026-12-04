//! The Claude fold's cold section (kind 3) in a sectioned gate log snapshot (version 7). All
//! numbers are little endian.
//!
//! head (32 bytes): version u8 = 1, flags u8 = 0, reserved u16 = 0, block_count u32,
//! message_count u32, records_len u32, index_len u32, frames_len u64, dictionary_id u32 (0 for
//! none; it compresses every frame of the section). Then block_count block entries of 24 bytes
//! (frame_at u64 into the frames area, frame_len u32, plain_len u32, slots u16, flags u16 with bit
//! 0 set when the block's JSON holds "-bash-", reserved u32 = 0), the records frame (one zstd
//! frame of message_count records of 12 bytes stored column by column: every kind u8, then every
//! flags u8, slot u16, block u32 and index_len u32), the index frame (one zstd frame of the messages' history indexes one after another;
//! empty when index_len is 0) and the frames area (each block's version 6 body as it is: its zstd
//! frame and its slot columns).
//!
//! A record's kind is 0 for a slot of a cold block (block indexes the block table, slot the slot
//! inside it) and 1 for a message the fold keeps only as indexed (block, slot and index_len 0).
//! Its flags: bit 0 when its index is known (an empty known index is a message with no index, such
//! as a prompt), bit 1 when it holds tool results it can clear. A message's index starts where the
//! record before it ends: the prefix sum of index_len. A block may hold slots no record names (a
//! compaction dropped their messages). A reader checks the lengths, that the blocks tile the
//! frames area, that each block body holds the slots its entry gives, that every record names a
//! slot inside its block and no slot twice, and that the indexes fill the index area, and folds
//! the gate log when any check fails. It decodes the records at restore and the index area when a
//! message's index is first read.

use std::sync::{Arc, OnceLock};

use nanocode_durability_core::{FoldError, PackRead};

use super::{ColdRaw, Kept, UNPACK_BUFFER, Unpacking};
use crate::durability::v7;

pub(super) const KIND: u8 = v7::FOLD_COLD_KIND;
const VERSION: u8 = v7::FOLD_COLD_VERSION;
const HEAD: usize = v7::FOLD_COLD_HEAD;
const BLOCK: usize = v7::FOLD_COLD_BLOCK;
const RECORD: usize = v7::FOLD_COLD_RECORD;
const DICTIONARY_AT: usize = v7::FOLD_COLD_DICTIONARY_AT;
const COLD_SLOT: u8 = v7::RECORD_COLD;
const INDEXED: u8 = v7::RECORD_INDEXED;
const KNOWN: u8 = v7::RECORD_INDEX_KNOWN;
const CLEARABLE: u8 = v7::RECORD_CLEARABLE;
const BASH: u16 = v7::BLOCK_BASH;
/// A slot no record names.
const UNNAMED: u32 = u32::MAX;

fn malformed(seq: u64, what: &str) -> FoldError {
    FoldError::Decode {
        seq,
        reason: format!("a Claude fold's cold section has no {what}"),
    }
}

fn word<const N: usize>(bytes: &[u8], at: usize) -> [u8; N] {
    bytes[at..at + N]
        .try_into()
        .expect("a fixed field fits its section")
}

fn content_size(frame: &[u8]) -> Option<u64> {
    match nanocode_zstd::parse_frame_header(frame) {
        Ok(nanocode_zstd::FrameHeader::Zstandard(header)) => header.content_size,
        _ => None,
    }
}

/// Decompresses a frame of at most size bytes; exact asks for size bytes exactly.
fn inflate_upto(
    frame: &[u8],
    dictionary: &'static [u8],
    size: usize,
    exact: bool,
) -> Option<Vec<u8>> {
    let plain = inflate_any(frame, dictionary, size)?;
    (!exact || plain.len() == size).then_some(plain)
}

fn inflate(frame: &[u8], dictionary: &'static [u8], size: usize) -> Option<Vec<u8>> {
    inflate_upto(frame, dictionary, size, true)
}

fn inflate_any(frame: &[u8], dictionary: &'static [u8], size: usize) -> Option<Vec<u8>> {
    let options = nanocode_zstd::DecoderOptions {
        max_output_size: Some(size),
        single_frame: true,
        ..nanocode_zstd::DecoderOptions::default()
    };
    let mut decoder = match dictionary.is_empty() {
        true => nanocode_zstd::StreamingDecoder::new(options),
        false => nanocode_zstd::StreamingDecoder::with_dictionary(
            options,
            std::borrow::Cow::Borrowed(dictionary),
        ),
    };
    decoder.push(frame).ok()?;
    decoder.finish().ok()?;
    Some(decoder.take_output())
}

/// A sectioned snapshot's index area, decoded on first use.
pub(crate) struct FoldIndex {
    section: Arc<[u8]>,
    at: usize,
    len: usize,
    plain: usize,
    dictionary: &'static [u8],
    /// Each message's flags and index length.
    records: Box<[(u8, u32)]>,
    decoded: OnceLock<Option<Decoded>>,
}

struct Decoded {
    plain: Vec<u8>,
    starts: Box<[u32]>,
}

impl FoldIndex {
    /// The history index the message at this position holds: None when its record leaves it
    /// unknown, or when the area does not decode (the fold then derives it from the message).
    pub(crate) fn get(&self, message: u32) -> Option<&[u8]> {
        if message == UNNAMED {
            return None;
        }
        let decoded = self.decoded.get_or_init(|| self.decode()).as_ref()?;
        let (flags, len) = self.records[message as usize];
        let start = decoded.starts[message as usize] as usize;
        (flags & KNOWN != 0).then(|| &decoded.plain[start..start + len as usize])
    }

    fn decode(&self) -> Option<Decoded> {
        let plain = match self.len {
            0 => Vec::new(),
            len => inflate(
                &self.section[self.at..self.at + len],
                self.dictionary,
                self.plain,
            )?,
        };
        let mut starts = Vec::with_capacity(self.records.len());
        let mut at = 0_u64;
        for (_, len) in &self.records {
            starts.push(u32::try_from(at).ok()?);
            at += u64::from(*len);
        }
        if at != plain.len() as u64
            && !crate::sim::mutated(crate::sim::Mutation::SnapshotIndexUnchecked)
        {
            return None;
        }
        Some(Decoded {
            plain,
            starts: starts.into_boxed_slice(),
        })
    }
}

struct Entry {
    frame_at: usize,
    frame_len: usize,
    plain_len: u32,
    slots: u16,
}

/// Restores the fold's messages from its cold section: one per record, each cold one the slot of
/// the block it names.
pub(super) fn restore(seq: u64, section: &Arc<[u8]>, count: usize) -> Result<Vec<Kept>, FoldError> {
    let bytes: &[u8] = section;
    if bytes.len() < HEAD {
        return Err(malformed(seq, "head"));
    }
    let [version, flags] = word::<2>(bytes, 0);
    let reserved = u16::from_le_bytes(word(bytes, 2));
    if version != VERSION || flags != 0 || reserved != 0 {
        return Err(malformed(seq, "known version or flags"));
    }
    let block_count = u32::from_le_bytes(word(bytes, 4)) as usize;
    let message_count = u32::from_le_bytes(word(bytes, 8)) as usize;
    let records_len = u32::from_le_bytes(word(bytes, 12)) as usize;
    let index_len = u32::from_le_bytes(word(bytes, 16)) as usize;
    let frames_len = usize::try_from(u64::from_le_bytes(word(bytes, 20)))
        .map_err(|_| malformed(seq, "frames length"))?;
    let dictionary: &'static [u8] = match u32::from_le_bytes(word(bytes, DICTIONARY_AT)) {
        0 => &[],
        id => nanocode_gatelog::shipped(u64::from(id))
            .ok_or_else(|| malformed(seq, "shipped dictionary"))?
            .bytes(),
    };
    let records_at = block_count
        .checked_mul(BLOCK)
        .and_then(|table| table.checked_add(HEAD))
        .ok_or_else(|| malformed(seq, "block table"))?;
    let index_at = records_at
        .checked_add(records_len)
        .ok_or_else(|| malformed(seq, "records"))?;
    let frames_at = index_at
        .checked_add(index_len)
        .ok_or_else(|| malformed(seq, "index area"))?;
    if frames_at.checked_add(frames_len) != Some(bytes.len()) {
        return Err(malformed(seq, "length its head gives"));
    }
    if message_count != count {
        return Err(malformed(seq, "record for each message"));
    }
    let frames_checked = !crate::sim::mutated(crate::sim::Mutation::SnapshotFrameUnchecked);
    let slots_checked = !crate::sim::mutated(crate::sim::Mutation::SnapshotSlotsUnchecked);
    let index_checked = !crate::sim::mutated(crate::sim::Mutation::SnapshotIndexUnchecked);
    let mut table = Vec::with_capacity(block_count);
    let mut next = 0_usize;
    for block in 0..block_count {
        let base = HEAD + block * BLOCK;
        let frame_at = usize::try_from(u64::from_le_bytes(word(bytes, base)))
            .map_err(|_| malformed(seq, "block frame"))?;
        let frame_len = u32::from_le_bytes(word(bytes, base + 8)) as usize;
        let plain_len = u32::from_le_bytes(word(bytes, base + 12));
        let slots = u16::from_le_bytes(word(bytes, base + 16));
        let flags = u16::from_le_bytes(word(bytes, base + 18));
        let reserved = u32::from_le_bytes(word(bytes, base + 20));
        if flags & !BASH != 0 || reserved != 0 || slots == 0 {
            return Err(malformed(seq, "known block entry"));
        }
        if frames_checked && frame_at != next {
            return Err(malformed(seq, "blocks tiling the frames area"));
        }
        if frame_at
            .checked_add(frame_len)
            .is_none_or(|end| end > frames_len)
        {
            return Err(malformed(seq, "block frame inside the frames area"));
        }
        next = frame_at + frame_len;
        table.push(Entry {
            frame_at,
            frame_len,
            plain_len,
            slots,
        });
    }
    if frames_checked && next != frames_len {
        return Err(malformed(seq, "blocks filling the frames area"));
    }
    let columns_checked = !crate::sim::mutated(crate::sim::Mutation::SnapshotColumnsUnchecked);
    let records = match records_len {
        0 if message_count == 0 => Vec::new(),
        0 => return Err(malformed(seq, "records")),
        len => inflate_upto(
            &bytes[records_at..records_at + len],
            dictionary,
            message_count * RECORD,
            columns_checked,
        )
        .ok_or_else(|| malformed(seq, "records frame of a full column per field"))?,
    };
    let n = message_count;
    let column = |at: usize, width: usize, record: usize| -> &[u8] {
        let start = at * n + record * width;
        &records[start..start + width]
    };
    let index_plain = match index_len {
        0 => 0,
        len => content_size(&bytes[index_at..index_at + len])
            .and_then(|size| usize::try_from(size).ok())
            .ok_or_else(|| malformed(seq, "index frame size"))?,
    };
    let mut names: Vec<Vec<u32>> = table
        .iter()
        .map(|entry| vec![UNNAMED; usize::from(entry.slots)])
        .collect();
    let mut kept = Vec::with_capacity(count);
    let mut places = Vec::with_capacity(count);
    let mut lens = Vec::with_capacity(count);
    let mut indexed = 0_u64;
    for record in 0..n {
        let kind = column(0, 1, record)[0];
        let flags = column(1, 1, record)[0];
        let slot = u16::from_le_bytes(word(column(2, 2, record), 0));
        let block = u32::from_le_bytes(word(column(4, 4, record), 0)) as usize;
        let len = u32::from_le_bytes(word(column(8, 4, record), 0));
        let message = u32::try_from(record).map_err(|_| malformed(seq, "message position"))?;
        match kind {
            INDEXED if flags == 0 && slot == 0 && block == 0 && len == 0 => {
                kept.push(Kept::Indexed(None));
            }
            COLD_SLOT if flags & !(KNOWN | CLEARABLE) == 0 && (flags & KNOWN != 0 || len == 0) => {
                if slots_checked {
                    let named = names
                        .get_mut(block)
                        .and_then(|slots| slots.get_mut(usize::from(slot)))
                        .ok_or_else(|| malformed(seq, "record inside its block's slots"))?;
                    if *named != UNNAMED {
                        return Err(malformed(seq, "slot named once"));
                    }
                    *named = message;
                }
                places.push((message, block, slot));
                kept.push(Kept::Indexed(None));
            }
            _ => return Err(malformed(seq, "known record")),
        }
        indexed += u64::from(len);
        lens.push((flags, len));
    }
    if index_checked && indexed != index_plain as u64 {
        return Err(malformed(seq, "indexes filling the index area"));
    }
    let index = Arc::new(FoldIndex {
        section: Arc::clone(section),
        at: index_at,
        len: index_len,
        plain: index_plain,
        dictionary,
        records: lens.into_boxed_slice(),
        decoded: OnceLock::new(),
    });
    let frames = &bytes[frames_at..];
    let mut blocks = Vec::with_capacity(table.len());
    for (entry, named) in table.iter().zip(names) {
        let mut body: &[u8] = &frames[entry.frame_at..entry.frame_at + entry.frame_len];
        let mut reader = Unpacking {
            seq,
            reader: &mut body as &mut dyn PackRead,
            buffer: Vec::with_capacity(UNPACK_BUFFER.min(entry.frame_len)),
            at: 0,
        };
        let mut cold = reader.cold_block()?;
        if reader.remaining() != 0
            || cold.ends.len() != usize::from(entry.slots)
            || cold.plain_len != entry.plain_len
        {
            return Err(malformed(seq, "block body holding its entry's slots"));
        }
        cold.dictionary = dictionary;
        cold.shared = Some((Arc::clone(&index), named.into_boxed_slice()));
        blocks.push(Arc::new(cold));
    }
    for (message, block, slot) in places {
        kept[message as usize] = Kept::Cold(ColdRaw {
            block: Arc::clone(&blocks[block]),
            slot,
        });
    }
    Ok(kept)
}
