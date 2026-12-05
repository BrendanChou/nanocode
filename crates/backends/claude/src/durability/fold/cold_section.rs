use std::collections::HashMap;
use std::sync::Arc;

use super::{ColdBlock, FOLD_COLD_BYTES, FoldError, Kept, Packing, Raw, Results};
use crate::durability::v7;

const SMALL_LOOSE_BYTES: usize = 256;

pub(crate) struct FoldCold {
    head: [u8; v7::FOLD_COLD_HEAD],
    table: Vec<u8>,
    records: Vec<u8>,
    index: Vec<u8>,
    index_cut: usize,
    blocks: Vec<Arc<ColdBlock>>,
    wired: Vec<Option<Vec<u8>>>,
    frames_len: u64,
    settled: Option<(u64, u64)>,
}

#[derive(Default)]
struct Writing {
    blocks: Vec<Option<Arc<ColdBlock>>>,
    ordinals: HashMap<*const ColdBlock, u32>,
    last: Option<(*const ColdBlock, u32)>,
    records: Records,
    index: Vec<u8>,
    marks: Vec<usize>,
    loose: Vec<Raw>,
    loose_bytes: usize,
    loose_block: Option<u32>,
    loose_from: Option<usize>,
    places: Vec<(u32, u16)>,
}

#[derive(Default)]
struct Records {
    bytes: Vec<u8>,
    count: usize,
    at: usize,
}

impl Records {
    fn with_count(count: usize) -> Self {
        Self {
            bytes: vec![0; count * v7::FOLD_COLD_RECORD],
            count,
            at: 0,
        }
    }

    fn push(&mut self, kind: u8, flags: u8, slot: u16, block: u32, len: u32) {
        let (count, at) = (self.count, self.at);
        assert!(
            at < count,
            "a fold cold section writes one record per message"
        );
        let bytes = &mut self.bytes;
        bytes[at] = kind;
        bytes[count + at] = flags;
        bytes[2 * count + 2 * at..2 * count + 2 * at + 2].copy_from_slice(&slot.to_le_bytes());
        bytes[4 * count + 4 * at..4 * count + 4 * at + 4].copy_from_slice(&block.to_le_bytes());
        bytes[8 * count + 4 * at..8 * count + 4 * at + 4].copy_from_slice(&len.to_le_bytes());
        self.at += 1;
    }

    fn finish(self) -> Vec<u8> {
        assert_eq!(
            self.at, self.count,
            "a fold cold section writes one record per message"
        );
        self.bytes
    }
}

impl Writing {
    fn record(
        &mut self,
        kind: u8,
        flags: u8,
        slot: u16,
        block: u32,
        entry: &[u8],
    ) -> Result<(), FoldError> {
        self.records
            .push(kind, flags, slot, block, len32(entry.len())?);
        if kind == v7::RECORD_COLD {
            self.places.push((block, slot));
        }
        self.index.extend_from_slice(entry);
        if self.records.at % v7::FOLD_COLD_INDEX_GROUP == 0 {
            self.marks.push(self.index.len());
        }
        Ok(())
    }

    fn cold(&mut self, block: &Arc<ColdBlock>, slot: u16, entry: &[u8]) -> Result<(), FoldError> {
        let at = Arc::as_ptr(block);
        let fresh = len32(self.blocks.len())?;
        let ordinal = match self.last {
            Some((last, ordinal)) if last == at => ordinal,
            _ => *self.ordinals.entry(at).or_insert(fresh),
        };
        self.last = Some((at, ordinal));
        if ordinal == fresh {
            self.blocks.push(Some(Arc::clone(block)));
        }
        let clearable = !matches!(block.results[usize::from(slot)], Results::None);
        self.record(v7::RECORD_COLD, flags(clearable), slot, ordinal, entry)
    }

    fn loose(&mut self, mut raw: Raw, entry: &[u8]) -> Result<(), FoldError> {
        let entry: Arc<[u8]> = match &raw.index {
            Some(held) if **held == *entry => Arc::clone(held),
            _ => Arc::from(entry),
        };
        raw.index = Some(Arc::clone(&entry));
        let block = match self.loose_block {
            Some(block) => block,
            None => {
                let block = len32(self.blocks.len())?;
                self.loose_from.get_or_insert(self.blocks.len());
                self.blocks.push(None);
                self.loose_block = Some(block);
                block
            }
        };
        let slot = u16::try_from(self.loose.len()).expect("a writer block's slots fit u16");
        let clearable = !matches!(raw.results, Results::None);
        self.record(v7::RECORD_COLD, flags(clearable), slot, block, &entry)?;
        self.loose_bytes += raw.json.len();
        self.loose.push(raw);
        let full = match crate::sim::loose_blocks_small() {
            true => SMALL_LOOSE_BYTES,
            false => FOLD_COLD_BYTES,
        };
        if self.loose_bytes >= full || self.loose.len() >= usize::from(u16::MAX) {
            self.flush();
        }
        Ok(())
    }

    fn flush(&mut self) {
        let Some(block) = self.loose_block.take() else {
            return;
        };
        self.blocks[block as usize] = Some(ColdBlock::seal(std::mem::take(&mut self.loose)));
        self.loose_bytes = 0;
    }
}

impl nanocode_durability_core::SectionSource for FoldCold {
    fn section_len(&self) -> u64 {
        self.len()
    }

    fn regions(&self) -> Vec<(u64, Option<u64>)> {
        let [front, records, index, _] = self.parts();
        let table_at = self.head.len() as u64;
        let index_at = front + records;
        let frames_at = index_at + index;
        let (table_cut, frames_cut) = match self.settled {
            Some((table, frames)) => (Some(table_at + table), Some(frames_at + frames)),
            None => (None, None),
        };
        vec![
            (table_at, table_cut),
            (front, None),
            (index_at, Some(index_at + self.index_cut as u64)),
            (frames_at, frames_cut),
        ]
    }

    fn write_section(
        &self,
        write: &mut dyn FnMut(&[u8]) -> Result<(), FoldError>,
    ) -> Result<(), FoldError> {
        self.write_into(write)
    }
}

impl FoldCold {
    pub(super) fn of(
        messages: &super::FoldMessages,
        packing: &Packing,
        wire: Option<&[u64]>,
    ) -> Result<Self, FoldError> {
        assert_eq!(
            packing.ends.len(),
            messages.len(),
            "a fold cold section reads its fold's own measure"
        );
        let mut writing = Writing {
            records: Records::with_count(messages.len()),
            index: Vec::with_capacity(packing.indexes.len()),
            ..Writing::default()
        };
        let mut start = 0;
        for ((kept, &end), &borrowed) in messages.iter().zip(&packing.ends).zip(&packing.borrowed) {
            let entry = match borrowed {
                true => kept
                    .own_index()
                    .expect("a borrowed index stays on its message"),
                false => &packing.indexes[start..end],
            };
            start = end;
            match &kept {
                Kept::Indexed(_) => writing.record(v7::RECORD_INDEXED, 0, 0, 0, &[])?,
                Kept::Cold(block, slot) => writing.cold(block, *slot, entry)?,
                Kept::Raw(raw) => writing.loose((**raw).clone(), entry)?,
                Kept::Message(boxed) => writing.loose(Raw::of(&boxed.0), entry)?,
            }
        }
        writing.flush();
        let blocks = writing
            .blocks
            .into_iter()
            .map(|block| block.expect("every writer block is sealed"))
            .collect::<Vec<_>>();
        let wired = match wire {
            Some(checks) => wired(&blocks, &writing.places, &writing.records, checks),
            _ => vec![None; blocks.len()],
        };
        let records = frame(&writing.records.finish())?;
        let (index, index_cut) = grouped(&writing.index, &writing.marks)?;
        let mut table = Vec::with_capacity(blocks.len() * v7::FOLD_COLD_BLOCK);
        let mut frames_len: u64 = 0;
        for (block, wire) in blocks.iter().zip(&wired) {
            let body_len = wire
                .as_ref()
                .map_or_else(|| block.body_len(), |body| body.len() as u64);
            table.extend_from_slice(&frames_len.to_le_bytes());
            table.extend_from_slice(
                &u32::try_from(body_len)
                    .map_err(|_| encode("a cold block body fits u32"))?
                    .to_le_bytes(),
            );
            table.extend_from_slice(&block.plain_len.to_le_bytes());
            table.extend_from_slice(
                &u16::try_from(block.ends.len())
                    .expect("a cold block's slots fit u16")
                    .to_le_bytes(),
            );
            let bash = if block.may_hold_bash() {
                v7::BLOCK_BASH
            } else {
                0
            } | if wire.is_some() { v7::BLOCK_WIRE } else { 0 };
            table.extend_from_slice(&bash.to_le_bytes());
            table.extend_from_slice(&0_u32.to_le_bytes());
            frames_len += body_len;
        }
        let settled = wired.iter().any(Option::is_some).then(|| {
            let trailing = wired.iter().rev().take_while(|wire| wire.is_none()).count();
            let settled = (blocks.len() - trailing).min(writing.loose_from.unwrap_or(usize::MAX));
            let frames = table
                .get(settled * v7::FOLD_COLD_BLOCK..settled * v7::FOLD_COLD_BLOCK + 8)
                .map_or(frames_len, |at| {
                    u64::from_le_bytes(at.try_into().expect("a block entry starts with its offset"))
                });
            ((settled * v7::FOLD_COLD_BLOCK) as u64, frames)
        });
        let mut head = [0_u8; v7::FOLD_COLD_HEAD];
        head[0] = match wired.iter().any(Option::is_some) {
            true => v7::FOLD_COLD_WIRE_VERSION,
            false => v7::FOLD_COLD_VERSION,
        };
        head[4..8].copy_from_slice(&len32(blocks.len())?.to_le_bytes());
        head[8..12].copy_from_slice(&len32(messages.len())?.to_le_bytes());
        head[12..16].copy_from_slice(&len32(records.len())?.to_le_bytes());
        head[16..20].copy_from_slice(&len32(index.len())?.to_le_bytes());
        head[20..28].copy_from_slice(&frames_len.to_le_bytes());
        head[v7::FOLD_COLD_DICTIONARY_AT..v7::FOLD_COLD_DICTIONARY_AT + 4]
            .copy_from_slice(&0_u32.to_le_bytes());
        Ok(Self {
            head,
            table,
            records,
            index,
            index_cut,
            blocks,
            wired,
            frames_len,
            settled,
        })
    }

    pub(crate) fn len(&self) -> u64 {
        (self.head.len() + self.table.len() + self.records.len() + self.index.len()) as u64
            + self.frames_len
    }

    pub(crate) fn parts(&self) -> [u64; 4] {
        [
            (self.head.len() + self.table.len()) as u64,
            self.records.len() as u64,
            self.index.len() as u64,
            self.frames_len,
        ]
    }

    pub(crate) fn write_into(
        &self,
        write: &mut dyn FnMut(&[u8]) -> Result<(), FoldError>,
    ) -> Result<(), FoldError> {
        write(&self.head)?;
        write(&self.table)?;
        write(&self.records)?;
        write(&self.index)?;
        for (block, wire) in self.blocks.iter().zip(&self.wired) {
            match wire {
                Some(body) => write(body)?,
                None => write(&block.body())?,
            }
        }
        Ok(())
    }
}

fn wired(
    blocks: &[Arc<ColdBlock>],
    places: &[(u32, u16)],
    records: &Records,
    checks: &[u64],
) -> Vec<Option<Vec<u8>>> {
    let mut named: Vec<Vec<u32>> = blocks
        .iter()
        .map(|block| vec![u32::MAX; block.slots()])
        .collect();
    let mut message = 0_u32;
    let mut place = places.iter();
    for at in 0..records.count {
        if records.bytes[at] == v7::RECORD_COLD
            && let Some(&(block, slot)) = place.next()
            && let Some(name) = named
                .get_mut(block as usize)
                .and_then(|slots| slots.get_mut(usize::from(slot)))
        {
            *name = message;
        }
        message += 1;
    }
    let unchecked = crate::sim::mutated(crate::sim::Mutation::SnapshotWireUnchecked);
    let wired: Vec<Option<Vec<u8>>> = blocks
        .iter()
        .zip(named)
        .map(|(block, named)| {
            if unchecked {
                return Some(block.wire_body());
            }
            if named.contains(&u32::MAX) {
                return None;
            }
            let mut wired = Vec::with_capacity(named.len());
            for &message in &named {
                wired.push(*checks.get(message as usize)?);
            }
            (super::combined_check(&wired) == block.wire_check()).then(|| block.wire_body())
        })
        .collect();
    crate::sim::record_wired(wired.iter().filter(|wire| wire.is_some()).count());
    wired
}

const fn flags(clearable: bool) -> u8 {
    v7::RECORD_INDEX_KNOWN | if clearable { v7::RECORD_CLEARABLE } else { 0 }
}

fn grouped(index: &[u8], marks: &[usize]) -> Result<(Vec<u8>, usize), FoldError> {
    if index.is_empty() && marks.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let mut ends = marks.to_vec();
    if ends.last() != Some(&index.len()) {
        ends.push(index.len());
    }
    let mut area = Vec::new();
    let mut lens = Vec::with_capacity(ends.len() * 4 + 4);
    let (mut start, mut cut) = (0, 0);
    for end in ends {
        let frame = frame(&index[start..end])?;
        cut = area.len();
        lens.extend_from_slice(&len32(frame.len())?.to_le_bytes());
        area.extend_from_slice(&frame);
        start = end;
    }
    let count = lens.len() / 4;
    area.extend_from_slice(&lens);
    area.extend_from_slice(&len32(count)?.to_le_bytes());
    Ok((area, cut))
}

fn frame(bytes: &[u8]) -> Result<Vec<u8>, FoldError> {
    nanocode_zstd::compress(bytes, v7::FOLD_COLD_FRAME_LEVEL)
        .map_err(|error| FoldError::Encode(error.to_string()))
}

fn len32(len: usize) -> Result<u32, FoldError> {
    u32::try_from(len).map_err(|_| encode("a fold cold section's counts fit u32"))
}

fn encode(what: &str) -> FoldError {
    FoldError::Encode(what.to_owned())
}
