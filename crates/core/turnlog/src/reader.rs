//! Row decoding primitives shared by the writer and the migration reader.
//!
//! When the writer is deleted (**PR A**), this module stays behind
//! `legacy_read` and provides the row-level reading API the migrators
//! and `rows()` need.

use nanocode_durability_core::StoreError;

use crate::formats::Stamp;
use crate::Record;

/// A decoded turn-log row: its decompressed plain text, sequence number
/// and format metadata.
#[derive(Debug)]
pub struct Row {
    pub boundary: bool,
    pub bytes: usize,
    pub plain: String,
    pub seq: u64,
    pub snapshot: bool,
    pub stamp: Option<Stamp>,
}

impl Row {
    pub fn records(&self) -> Result<Vec<Record>, StoreError> {
        crate::decode(&self.plain)
    }
}
