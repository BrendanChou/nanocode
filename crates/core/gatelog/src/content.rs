use std::collections::{HashMap, HashSet};

use nanocode_digest::blake3;

use crate::formats::BASE_VERSION;
use crate::wire::{ChunkRef, ChunkRow, Content, Hash};

const KIB: usize = 1 << 10;
pub const INLINE_MAX: usize = KIB;
pub const WHOLE_MAX: usize = 16 * KIB;
const WHOLE_CACHE_MAX: usize = 2048;
pub const CHUNK_MIN: usize = 4 * KIB;
pub const CHUNK_AVG: usize = 16 * KIB;
pub const CHUNK_MAX: usize = 64 * KIB;
const NORMALIZATION: u32 = 2;
const AVG_BITS: u32 = CHUNK_AVG.trailing_zeros();
const MASK_SMALL: u64 = !(u64::MAX >> (AVG_BITS + NORMALIZATION));
const MASK_LARGE: u64 = !(u64::MAX >> (AVG_BITS - NORMALIZATION));
const GEAR_ENTRIES: usize = 1 << u8::BITS;
const SPLITMIX_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
const SPLITMIX_MIX1: u64 = 0xBF58_476D_1CE4_E5B9;
const SPLITMIX_MIX2: u64 = 0x94D0_49BB_1331_11EB;
const SPLITMIX_SHIFT1: u32 = 30;
const SPLITMIX_SHIFT2: u32 = 27;
const SPLITMIX_SHIFT3: u32 = 31;

const fn gear() -> [u64; GEAR_ENTRIES] {
    let mut table = [0; GEAR_ENTRIES];
    let mut state = BASE_VERSION as u64;
    let mut index = 0;
    while index < GEAR_ENTRIES {
        state = state.wrapping_add(SPLITMIX_GAMMA);
        let mut mixed = state;
        mixed = (mixed ^ (mixed >> SPLITMIX_SHIFT1)).wrapping_mul(SPLITMIX_MIX1);
        mixed = (mixed ^ (mixed >> SPLITMIX_SHIFT2)).wrapping_mul(SPLITMIX_MIX2);
        table[index] = mixed ^ (mixed >> SPLITMIX_SHIFT3);
        index += 1;
    }
    table
}

static GEAR: [u64; GEAR_ENTRIES] = gear();

#[must_use]
pub fn cut(bytes: &[u8]) -> usize {
    if bytes.len() <= CHUNK_MIN {
        return bytes.len();
    }
    let max = bytes.len().min(CHUNK_MAX);
    let normal = bytes.len().min(CHUNK_AVG);
    let mut hash = 0_u64;
    let mut index = CHUNK_MIN;
    while index < normal {
        hash = (hash << 1).wrapping_add(GEAR[usize::from(bytes[index])]);
        if hash & MASK_SMALL == 0 {
            return index + 1;
        }
        index += 1;
    }
    while index < max {
        hash = (hash << 1).wrapping_add(GEAR[usize::from(bytes[index])]);
        if hash & MASK_LARGE == 0 {
            return index + 1;
        }
        index += 1;
    }
    max
}

pub fn chunks(mut bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        if bytes.is_empty() {
            return None;
        }
        let (chunk, rest) = bytes.split_at(cut(bytes));
        bytes = rest;
        Some(chunk)
    })
}

#[must_use]
pub fn hash(bytes: &[u8]) -> Hash {
    *blake3(bytes).as_bytes()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct At {
    pub seq: u64,
    pub entry: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placed {
    pub content: Content,
    pub rows: Vec<ChunkRow>,
}

#[derive(Clone, Debug, Default)]
pub struct ContentIndex {
    whole: HashMap<Hash, At>,
    chunks: HashSet<Hash>,
}

impl ContentIndex {
    pub fn place(&mut self, bytes: &[u8], at: At) -> Placed {
        if bytes.len() < INLINE_MAX {
            return Placed {
                content: Content::Inline(bytes.to_vec()),
                rows: Vec::new(),
            };
        }
        if bytes.len() < WHOLE_MAX {
            let digest = hash(bytes);
            if let Some(first) = self.whole.get(&digest) {
                return Placed {
                    content: Content::Same {
                        seq: first.seq,
                        entry: first.entry,
                    },
                    rows: Vec::new(),
                };
            }
            if self.whole.len() < WHOLE_CACHE_MAX {
                self.whole.insert(digest, at);
            }
            return Placed {
                content: Content::Inline(bytes.to_vec()),
                rows: Vec::new(),
            };
        }
        let mut refs = Vec::with_capacity(bytes.len() / CHUNK_AVG + 1);
        let mut rows = Vec::new();
        for chunk in chunks(bytes) {
            let digest = hash(chunk);
            if self.chunks.insert(digest) {
                rows.push(ChunkRow {
                    hash: digest,
                    body: chunk.to_vec(),
                });
            }
            refs.push(ChunkRef {
                hash: digest,
                len: chunk.len() as u64,
            });
        }
        Placed {
            content: Content::Chunks {
                total: bytes.len() as u64,
                chunks: refs,
            },
            rows,
        }
    }

    pub fn record(&mut self, content: &Content, at: At) {
        match content {
            Content::Inline(bytes) if bytes.len() >= INLINE_MAX && bytes.len() < WHOLE_MAX => {
                self.whole.entry(hash(bytes)).or_insert(at);
            }
            Content::Chunks { chunks, .. } => {
                self.chunks.extend(chunks.iter().map(|chunk| chunk.hash));
            }
            Content::Inline(_) | Content::Same { .. } | Content::Workspace { .. } => {}
        }
    }

    pub(crate) fn whole_sorted(&self) -> Vec<(Hash, At)> {
        let mut whole: Vec<(Hash, At)> = self.whole.iter().map(|(hash, at)| (*hash, *at)).collect();
        whole.sort_unstable_by_key(|(hash, _)| hash_order(hash));
        whole
    }

    pub(crate) fn chunks_sorted(&self, keep: impl Fn(&Hash) -> bool) -> Vec<Hash> {
        let mut chunks: Vec<Hash> = self
            .chunks
            .iter()
            .filter(|hash| keep(hash))
            .copied()
            .collect();
        chunks.sort_unstable_by_key(hash_order);
        chunks
    }

    pub(crate) const fn restored(whole: HashMap<Hash, At>, chunks: HashSet<Hash>) -> Self {
        Self { whole, chunks }
    }

    #[must_use]
    pub fn has_chunk(&self, digest: &Hash) -> bool {
        self.chunks.contains(digest)
    }

    #[must_use]
    pub fn index_bytes(&self) -> usize {
        self.whole.len() * (size_of::<Hash>() + size_of::<At>())
            + self.chunks.len() * size_of::<Hash>()
    }
}

pub(crate) fn hash_order(hash: &Hash) -> (u128, u128) {
    let (high, low) = hash.split_at(16);
    (
        u128::from_be_bytes(high.try_into().expect("a hash's first half is 16 bytes")),
        u128::from_be_bytes(low.try_into().expect("a hash's second half is 16 bytes")),
    )
}
