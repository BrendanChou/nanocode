pub(crate) const FOLD_COLD_KIND: u8 = 3;
pub(crate) const WIRE_BODY_KIND: u8 = 4;
pub(crate) const SNAPSHOT_SECTIONS: u8 = 7;

pub(crate) const FOLD_COLD_VERSION: u8 = 2;
pub(crate) const FOLD_COLD_GROUPED: u8 = 2;
pub(crate) const FOLD_COLD_WIRE_VERSION: u8 = 3;
pub(crate) const FOLD_COLD_INDEX_GROUP: usize = 256;
pub(crate) const FOLD_COLD_HEAD: usize = 32;
pub(crate) const FOLD_COLD_BLOCK: usize = 24;
pub(crate) const FOLD_COLD_RECORD: usize = 12;
pub(crate) const FOLD_COLD_DICTIONARY_AT: usize = 28;
pub(crate) const FOLD_COLD_FRAME_LEVEL: i32 = 1;

pub(crate) const RECORD_COLD: u8 = 0;
pub(crate) const RECORD_INDEXED: u8 = 1;

pub(crate) const RECORD_INDEX_KNOWN: u8 = 1 << 0;
pub(crate) const RECORD_CLEARABLE: u8 = 1 << 1;

pub(crate) const BLOCK_BASH: u16 = 1 << 0;
pub(crate) const BLOCK_WIRE: u16 = 1 << 1;

#[must_use]
pub(crate) fn writes_sections() -> bool {
    crate::sim::sections_released()
}

#[must_use]
pub(crate) fn writes_fold_cold_wire() -> bool {
    crate::formats::fold_cold_default().is_some_and(|version| version >= FOLD_COLD_WIRE_VERSION)
        || crate::sim::fold_cold_wire_released()
}
