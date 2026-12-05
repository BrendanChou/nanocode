use std::borrow::Cow;

use nanocode_durability_core::StoreError;

use crate::dictionary::{self, LEVEL_MAX};
use crate::sql::invalid;
use crate::wire::{
    CHECK_BYTES, Kind, UnwrappedGate, WireError, flags_kind, put_var, record_plain,
    rewrap_compressed_gate, rewrap_plain_gate, take_var, unwrap_compressed_gate, unwrap_plain_gate,
};

pub(crate) const DELTA_MARK: u8 = 0x44;

pub const KEYFRAME_EVERY: u64 = 32;

const CHAIN_MAX: u64 = KEYFRAME_EVERY - 1;

#[must_use]
pub(crate) const fn keyframe_floor(seq: u64) -> u64 {
    if seq == 0 {
        0
    } else {
        seq - (seq - 1) % KEYFRAME_EVERY
    }
}

#[must_use]
pub(crate) const fn keyframed(seq: u64) -> bool {
    seq % KEYFRAME_EVERY == 1
}

fn joined(dictionary: u64, previous: &[u8]) -> Result<Vec<u8>, WireError> {
    let dictionary = dictionary::shipped(dictionary).ok_or(WireError::Dictionary(dictionary))?;
    Ok([dictionary.bytes(), previous].concat())
}

pub(crate) struct Delta {
    pub(crate) row: Option<Vec<u8>>,
    pub(crate) plain: Option<Vec<u8>>,
}

pub(crate) fn encode(session_key: u64, record: &[u8], previous: Option<&[u8]>) -> Delta {
    let Some(previous) = previous else {
        return Delta {
            row: None,
            plain: record_plain(session_key, record),
        };
    };
    let Some(gate) = unwrap_compressed_gate(session_key, record)
        .or_else(|| unwrap_plain_gate(session_key, record))
    else {
        return Delta {
            row: None,
            plain: record_plain(session_key, record),
        };
    };
    let row = joined(gate.dictionary, previous)
        .ok()
        .and_then(|dictionary| {
            nanocode_zstd::compress_with_dictionary(&gate.plain, &dictionary, LEVEL_MAX).ok()
        })
        .map(|frame| {
            let mut row = Vec::with_capacity(frame.len() + 48);
            row.extend_from_slice(&[DELTA_MARK, gate.version, gate.flags, gate.level]);
            put_var(&mut row, gate.epoch);
            put_var(&mut row, gate.seq);
            put_var(&mut row, gate.turn);
            put_var(&mut row, gate.dictionary);
            put_var(&mut row, gate.plain.len() as u64);
            put_var(&mut row, frame.len() as u64);
            row.extend_from_slice(&frame);
            row.extend_from_slice(&record[record.len() - CHECK_BYTES..]);
            row
        })
        .filter(|row| row.len() < record.len());
    if crate::sim::sections_verified()
        && let Some(row) = &row
    {
        refuses_stale(session_key, record, row, previous, &gate.plain);
    }
    Delta {
        row,
        plain: Some(gate.plain),
    }
}

fn refuses_stale(session_key: u64, record: &[u8], row: &[u8], previous: &[u8], plain: &[u8]) {
    let rebuilt = decode(session_key, row, previous).map(|(rebuilt, _)| rebuilt);
    assert_eq!(
        rebuilt.as_deref().ok(),
        Some(record),
        "gates_delta_roundtrip: a delta gate row rebuilds its record"
    );
    let stale: Vec<u8> = previous.iter().map(|byte| !byte).collect();
    if let Ok((_, misread)) = decode(session_key, row, &stale) {
        assert_eq!(
            misread, plain,
            "gates_delta_check_skipped: a delta gate row read against another predecessor rebuilds other bytes"
        );
    }
}

pub(crate) fn decode(
    session_key: u64,
    row: &[u8],
    previous: &[u8],
) -> Result<(Vec<u8>, Vec<u8>), WireError> {
    let [mark, version, flags, level] = row
        .get(..4)
        .and_then(|head| <[u8; 4]>::try_from(head).ok())
        .ok_or(WireError::Truncated)?;
    if mark != DELTA_MARK {
        return Err(WireError::Tag {
            what: "delta gate row",
            byte: mark,
        });
    }
    let mut at = 4;
    let mut var = || take_var(row, &mut at).ok_or(WireError::Truncated);
    let epoch = var()?;
    let seq = var()?;
    let turn = var()?;
    let dictionary = var()?;
    let plain_len = var()?;
    let frame_len = usize::try_from(var()?).map_err(|_| WireError::Truncated)?;
    let end = at.checked_add(frame_len).ok_or(WireError::Truncated)?;
    let frame = row.get(at..end).ok_or(WireError::Truncated)?;
    let stored = row.get(end..).ok_or(WireError::Truncated)?;
    if stored.len() != CHECK_BYTES {
        return Err(WireError::Trailing(stored.len()));
    }
    let plain = dictionary::decompress_bytes(
        frame,
        Cow::Owned(joined(dictionary, previous)?),
        Some(plain_len),
    )?;
    let gate = UnwrappedGate {
        version,
        flags,
        level,
        epoch,
        seq,
        turn,
        dictionary,
        plain,
    };
    let record = if gate.level == 0 {
        rewrap_plain_gate(session_key, &gate)
    } else {
        rewrap_compressed_gate(session_key, &gate)?
    };
    let checked = !crate::sim::mutated(crate::sim::Mutation::DeltaCheckSkipped);
    if checked && record[record.len() - CHECK_BYTES..] != *stored {
        let mut held = [0; CHECK_BYTES];
        held.copy_from_slice(stored);
        let mut rebuilt = [0; CHECK_BYTES];
        rebuilt.copy_from_slice(&record[record.len() - CHECK_BYTES..]);
        return Err(WireError::Checksum {
            stored: u64::from_le_bytes(held),
            computed: u64::from_le_bytes(rebuilt),
        });
    }
    Ok((record, gate.plain))
}

#[must_use]
pub fn rebuild_gate_rows(
    session_key: u64,
    rows: &[(u64, &[u8])],
) -> Vec<Result<Vec<u8>, StoreError>> {
    let mut undelta = Undelta::new(session_key);
    rows.iter()
        .map(|(seq, body)| undelta.gate(*seq, body).map(Cow::into_owned))
        .collect()
}

enum Previous {
    None,
    Record(Vec<u8>),
    Plain(Vec<u8>),
}

pub(crate) struct Undelta {
    session_key: u64,
    previous: Previous,
    seq: u64,
    chain: u64,
}

impl Undelta {
    pub(crate) const fn new(session_key: u64) -> Self {
        Self {
            session_key,
            previous: Previous::None,
            seq: 0,
            chain: 0,
        }
    }

    pub(crate) fn gate<'b>(
        &mut self,
        seq: u64,
        body: &'b [u8],
    ) -> Result<Cow<'b, [u8]>, StoreError> {
        if body.first() != Some(&DELTA_MARK) {
            match &mut self.previous {
                Previous::Record(held) => {
                    held.clear();
                    held.extend_from_slice(body);
                }
                previous => *previous = Previous::Record(body.to_vec()),
            }
            self.seq = seq;
            self.chain = 0;
            return Ok(Cow::Borrowed(body));
        }
        let follows = self.seq.checked_add(1) == Some(seq);
        let previous = match std::mem::replace(&mut self.previous, Previous::None) {
            Previous::Record(record) if follows => record_plain(self.session_key, &record)
                .ok_or_else(|| {
                    invalid(format!(
                        "delta gate {seq} follows a gate that does not read as a record"
                    ))
                })?,
            Previous::Plain(plain) if follows => plain,
            _ => {
                return Err(invalid(format!(
                    "delta gate {seq} arrived without its predecessor"
                )));
            }
        };
        let (record, plain) = decode(self.session_key, body, &previous)
            .map_err(|error| invalid(format!("delta gate {seq} does not decode: {error}")))?;
        self.chain += 1;
        if crate::sim::sections_verified() {
            assert!(
                self.chain <= CHAIN_MAX,
                "gates_delta_chain: delta gate {seq} is {} deltas from its keyframe",
                self.chain
            );
            assert!(
                body.get(2).and_then(|&flags| flags_kind(flags)) != Some(Kind::Compaction),
                "gates_delta_compaction: compaction gate {seq} is stored as a delta"
            );
        }
        self.previous = Previous::Plain(plain);
        self.seq = seq;
        Ok(Cow::Owned(record))
    }
}
