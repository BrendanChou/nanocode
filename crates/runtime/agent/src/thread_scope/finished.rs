use std::sync::Arc;

use super::state::{FinishedFilter, Legacy, Probing};

const KEY_BYTES: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Key {
    Id(u128),
    Tag(u128),
}

impl Key {
    pub(crate) fn id(id: &str) -> Self {
        let digest = nanocode_digest::blake3(id.as_bytes());
        let bytes: [u8; KEY_BYTES] = digest
            .as_bytes()
            .get(..KEY_BYTES)
            .and_then(|head| head.try_into().ok())
            .expect("a digest holds a key's bytes");
        Self::Id(u128::from_le_bytes(bytes))
    }

    const fn value(self) -> u128 {
        match self {
            Self::Id(value) | Self::Tag(value) => value,
        }
    }

    const fn halves(self) -> (u64, u64) {
        let value = self.value();
        (value as u64, (value >> 64) as u64)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Filter {
    hashes: u32,
    turns: u64,
    bits: Arc<Vec<u8>>,
}

impl Filter {
    fn new(geometry: FinishedFilter) -> Self {
        assert!(
            geometry.bytes > 0,
            "a finished turn filter holds at least one byte"
        );
        assert!(
            geometry.hashes > 0,
            "a finished turn filter sets at least one bit per turn"
        );
        Self {
            hashes: geometry.hashes,
            turns: 0,
            bits: Arc::new(vec![0; geometry.bytes]),
        }
    }

    pub(crate) fn of(hashes: u32, turns: u64, bits: Vec<u8>) -> Self {
        assert!(!bits.is_empty(), "a decoded filter holds its bytes");
        assert!(hashes > 0, "a decoded filter sets bits for every turn");
        Self {
            hashes,
            turns,
            bits: Arc::new(bits),
        }
    }

    fn positions(&self, key: Key) -> impl Iterator<Item = (usize, u8)> + use<> {
        let (low, high) = key.halves();
        let high = high | 1;
        let bits = self.bits.len() as u64 * 8;
        (0..u64::from(self.hashes)).map(move |at| {
            let bit = low.wrapping_add(at.wrapping_mul(high)) % bits;
            ((bit / 8) as usize, 1_u8 << (bit % 8))
        })
    }

    fn may_hold(&self, key: Key) -> bool {
        self.positions(key)
            .all(|(byte, mask)| self.bits.get(byte).is_some_and(|held| held & mask != 0))
    }

    fn insert(&mut self, key: Key) {
        let positions: Vec<(usize, u8)> = self.positions(key).collect();
        let bits = Arc::make_mut(&mut self.bits);
        for (byte, mask) in positions {
            let held = bits
                .get_mut(byte)
                .expect("a filter position lies in its bytes");
            *held |= mask;
        }
        self.turns += 1;
        assert!(self.may_hold(key), "a filter holds every turn it took");
    }

    pub(crate) const fn hashes(&self) -> u32 {
        self.hashes
    }

    pub(crate) const fn turns(&self) -> u64 {
        self.turns
    }

    pub(crate) fn bits(&self) -> &[u8] {
        &self.bits
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Moved {
    filter: Filter,
    below: u64,
}

impl Moved {
    pub(crate) fn new(geometry: FinishedFilter) -> Self {
        Self {
            filter: Filter::new(geometry),
            below: 0,
        }
    }

    pub(crate) const fn of(filter: Filter, below: u64) -> Self {
        Self { filter, below }
    }

    pub(crate) fn took(&mut self, key: Key, from: u64, to: u64) {
        assert!(from <= to, "a moved turn's rows end after they start");
        assert!(to > 0, "a moved turn lies below a row");
        self.filter.insert(key);
        self.below = self.below.max(to);
    }

    #[must_use]
    pub const fn turns(&self) -> u64 {
        self.filter.turns
    }

    #[must_use]
    pub const fn below(&self) -> u64 {
        self.below
    }

    pub(crate) fn probing(&self, id: &str, legacy: Option<Legacy>) -> Option<Probing> {
        let key = Key::id(id);
        let tag = legacy.map(|_| Key::Tag(nanocode_turnlog::tag(id)));
        if !self.filter.may_hold(key) && !tag.is_some_and(|tag| self.filter.may_hold(tag)) {
            return None;
        }
        let floor = legacy.map_or(0, |legacy| legacy.next);
        Some(Probing {
            request_id: id.to_owned(),
            from: floor,
            to: self.below.max(floor),
            legacy,
        })
    }

    pub(crate) const fn filter(&self) -> &Filter {
        &self.filter
    }

    pub(crate) fn listed(&self) -> (u64, u64, u32, &[u8]) {
        (
            self.filter.turns,
            self.below,
            self.filter.hashes,
            self.filter.bits.as_slice(),
        )
    }

    pub(crate) fn weight(&self) -> usize {
        self.filter.bits.len()
    }
}
