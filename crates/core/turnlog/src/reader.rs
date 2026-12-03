//! Row decoding primitives shared by the writer and the migration reader.
//!
//! When the writer is deleted (**PR A**), this module stays behind
//! `legacy_read` and provides the row-level reading API the migrators need.

use nanocode_durability_core::StoreError;

use crate::codec::{self, ARCHIVE, BOUNDARY, History, LINKED, PART, SECTION, SNAPSHOT};
use crate::formats::{self, Stamp};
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

pub(crate) struct Logical {
    pub(crate) bytes: usize,
    pub(crate) seq: u64,
    pub(crate) text: String,
}

pub(crate) fn decode_row(logical: Logical, history: &mut History) -> Result<Row, StoreError> {
    let Logical { bytes, seq, text } = logical;
    let formats::Opened { stamp, tag, body } = formats::open(seq, &text)?;
    let snapshot = tag == SNAPSHOT;
    let section = tag == SECTION || tag == LINKED;
    let boundary = snapshot || tag == BOUNDARY || tag == ARCHIVE;
    if boundary {
        history.clear();
    }
    let decoding = timed().then(nanocode_platform::now);
    let plain = if tag == LINKED {
        let (back, compressed) = codec::linked(&text[body..])?;
        let keyframe = seq.checked_sub(back).ok_or_else(|| {
            StoreError::Backend(format!(
                "turn log row {seq} links back past the log's start"
            ))
        })?;
        crate::sim::decoded_linked(seq);
        history.decode_linked(seq, keyframe, &compressed)?
    } else if section {
        codec::unpack(&text[body..], &[])?
    } else {
        history.decode_records(seq, &text[body..])?
    };
    if let Some(decoding) = decoding {
        decoded(tag, decoding, plain.len());
    }
    drop(text);
    let plain = String::from_utf8(plain).map_err(|error| {
        StoreError::Backend(format!("turn log row {seq} is not UTF-8: {error}"))
    })?;
    Ok(Row {
        boundary,
        bytes,
        plain,
        seq,
        snapshot,
        stamp,
    })
}

pub(crate) fn timed() -> bool {
    nanocode_trace::enabled!(target: "nc_metrics", nanocode_trace::Level::INFO)
}

pub(crate) fn decoded(tag: char, started: nanocode_platform::Instant, bytes: usize) {
    let micros = u64::try_from(
        nanocode_platform::now()
            .saturating_duration_since(started)
            .as_micros(),
    )
    .unwrap_or(u64::MAX);
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    if tag == LINKED {
        nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
            histogram.nc.turnlog.decode_linked_micros = micros,
            monotonic_counter.nc.turnlog.decoded_linked_bytes = bytes
        });
    } else if tag == SECTION {
        nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
            histogram.nc.turnlog.decode_section_micros = micros,
            monotonic_counter.nc.turnlog.decoded_section_bytes = bytes
        });
    } else {
        nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
            histogram.nc.turnlog.decode_records_micros = micros,
            monotonic_counter.nc.turnlog.decoded_records_bytes = bytes
        });
    }
}

/// Decode stored key-value rows into `Row` values.
pub fn rows(stored: &[(u64, String)]) -> Result<Vec<Row>, StoreError> {
    let mut decoded = Vec::new();
    each_row(stored.to_vec(), &mut History::default(), |row| {
        decoded.push(row);
        Ok(true)
    })?;
    Ok(decoded)
}

pub(crate) fn each_row(
    stored: Vec<(u64, String)>,
    history: &mut History,
    mut take: impl FnMut(Row) -> Result<bool, StoreError>,
) -> Result<bool, StoreError> {
    let mut pending: Option<Logical> = None;
    for (seq, body) in stored {
        let mut chars = body.chars();
        match chars.next() {
            Some(PART) => match &mut pending {
                Some(logical) => {
                    logical.text.push_str(chars.as_str());
                    logical.bytes += body.len();
                }
                None => {
                    return Err(StoreError::Backend(format!(
                        "turn log row {seq} continues no row"
                    )));
                }
            },
            Some(tag) if formats::starts(tag) => {
                if let Some(logical) = pending.take()
                    && !take(decode_row(logical, history)?)?
                {
                    return Ok(false);
                }
                pending = Some(Logical {
                    bytes: body.len(),
                    seq,
                    text: body,
                });
            }
            _ => {
                return Err(StoreError::Backend(format!(
                    "turn log row {seq} has no known tag"
                )));
            }
        }
    }
    match pending {
        Some(logical) => take(decode_row(logical, history)?),
        None => Ok(true),
    }
}
