use nanocode_digest::xxh64;
use nanocode_gatelog::sections::{self, Section, seal_sections, stored_sections};

const TEXT: &[u8] = b"\"text\":\"";
const S3_HEAD: usize = 32;
const S3_BLOCK: usize = 24;
const RECORD: usize = 12;
const S1_HEAD: usize = 24;
const S1_RECORD: usize = 24;
const ENTRY: usize = 24;
const KNOWN: u8 = 1;
const CLEARABLE: u8 = 1 << 1;

fn inflate(frame: &[u8]) -> Option<Vec<u8>> {
    let mut decoder = nanocode_zstd::StreamingDecoder::default();
    decoder.push(frame).ok()?;
    decoder.finish().ok()?;
    Some(decoder.take_output())
}

fn deflate(plain: &[u8]) -> Option<Vec<u8>> {
    nanocode_zstd::compress(plain, 1).ok()
}

fn u32_at(bytes: &[u8], at: usize) -> usize {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes")) as usize
}

fn u64_at(bytes: &[u8], at: usize) -> usize {
    usize::try_from(u64::from_le_bytes(
        bytes[at..at + 8].try_into().expect("eight bytes"),
    ))
    .expect("a length fits usize")
}

fn flip_text(plain: &mut [u8]) -> bool {
    let Some(at) = plain
        .windows(TEXT.len())
        .position(|window| window == TEXT)
        .and_then(|text| {
            (text + TEXT.len()..plain.len()).find(|at| plain[*at].is_ascii_lowercase())
        })
    else {
        return false;
    };
    plain[at] = if plain[at] == b'x' { b'y' } else { b'x' };
    true
}

struct Cold {
    head: Vec<u8>,
    table: Vec<u8>,
    records: Vec<u8>,
    index: Vec<u8>,
    frames: Vec<u8>,
}

impl Cold {
    fn parse(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < S3_HEAD {
            return None;
        }
        let blocks = u32_at(bytes, 4);
        let records = u32_at(bytes, 12);
        let index = u32_at(bytes, 16);
        let table_end = S3_HEAD + blocks * S3_BLOCK;
        let index_at = table_end + records;
        let frames_at = index_at + index;
        Some(Self {
            head: bytes[..S3_HEAD].to_vec(),
            table: bytes.get(S3_HEAD..table_end)?.to_vec(),
            records: bytes.get(table_end..index_at)?.to_vec(),
            index: bytes.get(index_at..frames_at)?.to_vec(),
            frames: bytes.get(frames_at..)?.to_vec(),
        })
    }

    fn blocks(&self) -> usize {
        self.table.len() / S3_BLOCK
    }

    fn seal(mut self) -> Vec<u8> {
        self.head[12..16].copy_from_slice(
            &u32::try_from(self.records.len())
                .expect("fits")
                .to_le_bytes(),
        );
        self.head[16..20]
            .copy_from_slice(&u32::try_from(self.index.len()).expect("fits").to_le_bytes());
        self.head[20..28].copy_from_slice(&(self.frames.len() as u64).to_le_bytes());
        [self.head, self.table, self.records, self.index, self.frames].concat()
    }

    fn plain_records(&self) -> Option<Vec<u8>> {
        if self.records.is_empty() {
            return Some(Vec::new());
        }
        inflate(&self.records)
    }

    fn slots(&self, block: usize) -> u16 {
        let at = block * S3_BLOCK + 16;
        u16::from_le_bytes(self.table[at..at + 2].try_into().expect("two bytes"))
    }
}

fn with_section(
    body: &[u8],
    key: u64,
    kind: u8,
    rewrite: impl FnOnce(&[u8]) -> Option<Vec<u8>>,
) -> Option<Vec<u8>> {
    let mut all = stored_sections(body).ok()?;
    let section = all.iter_mut().find(|section| section.kind == kind)?;
    if section.codec == sections::RAW {
        section.bytes = rewrite(&section.bytes)?;
        return seal_sections(key, all).ok();
    }
    if section.dictionary != 0 {
        return None;
    }
    let plain = rewrite(&inflate(section.bytes.get(16..)?)?)?;
    let frame = deflate(&plain)?;
    let mut bytes = Vec::with_capacity(16 + frame.len());
    bytes.extend_from_slice(&(plain.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&xxh64(&plain, key).to_le_bytes());
    bytes.extend_from_slice(&frame);
    section.bytes = bytes;
    seal_sections(key, all).ok()
}

fn with_packed(
    body: &[u8],
    key: u64,
    damage: impl FnOnce(&mut Section) -> Option<()>,
) -> Option<Vec<u8>> {
    let mut all = stored_sections(body).ok()?;
    let live = |section: &Section| {
        section.kind <= sections::FOLD_COLD && section.kind >= sections::GATELOG_COLD
    };
    if !all
        .iter()
        .any(|section| live(section) && section.codec == sections::ZSTD)
    {
        let section = all.iter_mut().find(|section| {
            live(section) && section.codec == sections::RAW && !section.bytes.is_empty()
        })?;
        let frame = deflate(&section.bytes)?;
        let mut bytes = Vec::with_capacity(16 + frame.len());
        bytes.extend_from_slice(&(section.bytes.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&xxh64(&section.bytes, key).to_le_bytes());
        bytes.extend_from_slice(&frame);
        section.codec = sections::ZSTD;
        section.dictionary = 0;
        section.bytes = bytes;
    }
    let section = all
        .iter_mut()
        .find(|section| live(section) && section.codec == sections::ZSTD)?;
    damage(section)?;
    seal_sections(key, all).ok()
}

fn packed_frame_cut(body: &[u8], key: u64) -> Option<Vec<u8>> {
    with_packed(body, key, |section| {
        let short = section.bytes.len().checked_sub(4)?;
        section.bytes.truncate(short);
        Some(())
    })
}

fn packed_plain_len(body: &[u8], key: u64) -> Option<Vec<u8>> {
    with_packed(body, key, |section| {
        let plain = u64::from_le_bytes(section.bytes.get(..8)?.try_into().ok()?);
        section.bytes[..8].copy_from_slice(&(plain + 1).to_le_bytes());
        Some(())
    })
}

fn packed_dictionary(body: &[u8], key: u64) -> Option<Vec<u8>> {
    with_packed(body, key, |section| {
        section.dictionary = u32::from(section.dictionary == 0);
        Some(())
    })
}

fn stale_frame(body: &[u8], key: u64) -> Option<Vec<u8>> {
    with_section(body, key, sections::FOLD_COLD, |bytes| {
        let mut cold = Cold::parse(bytes)?;
        (0..cold.blocks()).rev().find_map(|block| {
            let row = block * S3_BLOCK;
            let at = u64_at(&cold.table, row);
            let len = u32_at(&cold.table, row + 8);
            let frame = cold.frames.get(at..at + len)?.to_vec();
            let clen = u64_at(&frame, 8);
            let mut plain = inflate(frame.get(16..16 + clen)?)?;
            if !flip_text(&mut plain) {
                return None;
            }
            let compressed = deflate(&plain)?;
            let copy = [
                &frame[..8],
                &(compressed.len() as u64).to_le_bytes()[..],
                &compressed,
                &frame[16 + clen..],
            ]
            .concat();
            let stale = cold.frames.len() as u64;
            cold.table[row..row + 8].copy_from_slice(&stale.to_le_bytes());
            cold.table[row + 8..row + 12]
                .copy_from_slice(&u32::try_from(copy.len()).ok()?.to_le_bytes());
            cold.frames.extend_from_slice(&copy);
            Some(())
        })?;
        Some(cold.seal())
    })
}

struct Columns {
    plain: Vec<u8>,
    count: usize,
}

impl Columns {
    fn of(cold: &Cold) -> Option<Self> {
        let plain = cold.plain_records()?;
        let count = plain.len() / RECORD;
        Some(Self { plain, count })
    }

    fn kind(&self, record: usize) -> u8 {
        self.plain[record]
    }

    fn flags(&mut self, record: usize) -> &mut u8 {
        &mut self.plain[self.count + record]
    }

    fn slot_at(&self, record: usize) -> usize {
        2 * self.count + 2 * record
    }

    fn block(&self, record: usize) -> usize {
        u32_at(&self.plain, 4 * self.count + 4 * record)
    }

    fn len_at(&self, record: usize) -> usize {
        8 * self.count + 4 * record
    }

    fn cold(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.count).filter(|&record| self.kind(record) == 0)
    }
}

fn record_past_slots(body: &[u8], key: u64) -> Option<Vec<u8>> {
    with_section(body, key, sections::FOLD_COLD, |bytes| {
        let mut cold = Cold::parse(bytes)?;
        let mut columns = Columns::of(&cold)?;
        let target = columns.cold().last()?;
        let past = cold.slots(columns.block(target));
        let at = columns.slot_at(target);
        columns.plain[at..at + 2].copy_from_slice(&past.to_le_bytes());
        cold.records = deflate(&columns.plain)?;
        Some(cold.seal())
    })
}

fn index_past(body: &[u8], key: u64) -> Option<Vec<u8>> {
    with_section(body, key, sections::FOLD_COLD, |bytes| {
        let mut cold = Cold::parse(bytes)?;
        let mut columns = Columns::of(&cold)?;
        let target = columns
            .cold()
            .filter(|&record| columns.plain[columns.count + record] & CLEARABLE != 0)
            .last()
            .or_else(|| columns.cold().last())?;
        *columns.flags(target) |= KNOWN;
        let at = columns.len_at(target);
        let len = u32::try_from(u32_at(&columns.plain, at) + (1 << 20)).ok()?;
        columns.plain[at..at + 4].copy_from_slice(&len.to_le_bytes());
        cold.records = deflate(&columns.plain)?;
        Some(cold.seal())
    })
}

fn column_short(body: &[u8], key: u64) -> Option<Vec<u8>> {
    with_section(body, key, sections::FOLD_COLD, |bytes| {
        let mut cold = Cold::parse(bytes)?;
        let mut columns = Columns::of(&cold)?;
        columns.cold().next()?;
        let short = columns.plain.len().checked_sub(4)?;
        columns.plain.truncate(short);
        cold.records = deflate(&columns.plain)?;
        Some(cold.seal())
    })
}

fn stale_cold(body: &[u8], key: u64) -> Option<Vec<u8>> {
    with_section(body, key, sections::GATELOG_COLD, |bytes| {
        let mut cold = bytes.to_vec();
        let segments = u32_at(&cold, 8);
        let gates = u32_at(&cold, 12);
        let base = S1_HEAD + segments * S1_RECORD;
        let gate = (0..gates.checked_sub(1)?).find(|&gate| {
            let row = base + gate * S1_RECORD;
            let next = row + S1_RECORD;
            u32_at(&cold, row + 4) == u32_at(&cold, next + 4)
                && u32_at(&cold, next + 12) > u32_at(&cold, next + 8)
        })?;
        let row = base + gate * S1_RECORD;
        let next = row + S1_RECORD;
        let end = cold[next + 12..next + 16].to_vec();
        cold[row + 12..row + 16].copy_from_slice(&end);
        Some(cold)
    })
}

fn future_version(body: &[u8], key: u64, kind: u8) -> Option<Vec<u8>> {
    with_section(body, key, kind, |bytes| {
        let mut bytes = bytes.to_vec();
        *bytes.first_mut()? = u8::MAX;
        Some(bytes)
    })
}

fn torn_head(body: &[u8], key: u64, codec: nanocode_gatelog::Codec) -> Option<Vec<u8>> {
    let mut all = stored_sections(body).ok()?;
    let at = all
        .iter()
        .position(|section| section.kind == sections::HEAD)?;
    let head = &all[at];
    let mut reader = nanocode_gatelog::SnapshotReader::frame(
        &head.bytes,
        (head.codec == sections::ZSTD).then_some(u64::from(head.dictionary)),
    )
    .ok()?;
    let mut plain = reader.read_vec(reader.len()).ok()?;
    if !flip_text(&mut plain) {
        return None;
    }
    let stale = xxh64(&head.bytes, key);
    all[at] = Section::streamed(sections::HEAD, codec, |writer| writer.write(&plain)).ok()?;
    let mut sealed = seal_sections(key, all).ok()?;
    let entry = 2 + at * ENTRY;
    sealed[entry + 16..entry + 24].copy_from_slice(&stale.to_le_bytes());
    let directory = 2 + usize::from(sealed[1]) * ENTRY;
    let check = xxh64(&sealed[..directory], key);
    sealed[directory..directory + 8].copy_from_slice(&check.to_le_bytes());
    Some(sealed)
}

pub(super) const FUTURE_GATE_INDEX: &str = "gate log index at a future version";
pub(super) const FUTURE_GATE_COLD: &str = "gate log cold section at a future version";

pub(super) fn damaged(
    body: &[u8],
    key: u64,
    codec: nanocode_gatelog::Codec,
) -> Vec<(&'static str, Vec<u8>)> {
    if !sections::sectioned(body) {
        return Vec::new();
    }
    [
        ("torn head section", torn_head(body, key, codec)),
        (
            "compressed live section frame cut short",
            packed_frame_cut(body, key),
        ),
        (
            "compressed live section plain length off by one",
            packed_plain_len(body, key),
        ),
        (
            "compressed live section under another dictionary",
            packed_dictionary(body, key),
        ),
        ("stale fold block frame", stale_frame(body, key)),
        (
            "fold record past its block's slots",
            record_past_slots(body, key),
        ),
        ("fold index past its area", index_past(body, key)),
        ("fold record column cut short", column_short(body, key)),
        ("stale cold gate range", stale_cold(body, key)),
        (
            FUTURE_GATE_INDEX,
            future_version(body, key, sections::GATELOG_INDEX),
        ),
        (
            FUTURE_GATE_COLD,
            future_version(body, key, sections::GATELOG_COLD),
        ),
        (
            "fold cold section at a future version",
            future_version(body, key, sections::FOLD_COLD),
        ),
    ]
    .into_iter()
    .filter_map(|(what, body)| body.map(|body| (what, body)))
    .collect()
}
