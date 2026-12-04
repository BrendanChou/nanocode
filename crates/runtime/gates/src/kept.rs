use std::sync::Arc;

use nanocode_durability_core::{FoldError, PackRead, PackSource, Packed, Snapshot, Values};
use nanocode_gatelog::{
    Codec, Hash, Head as GateHead, LiveContext, SnapshotReader, SnapshotWriter, Tip, WireError,
    seal_snapshot_with,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::turns::SnapshotTurns;

const LENGTH_BYTES: usize = std::mem::size_of::<u64>();

const JSON_STATE: u8 = 0;

const PACKED_STATE: u8 = 1;

pub(crate) struct Kept {
    pub(crate) last: u64,
    pub(crate) root: u64,
    pub(crate) check: Option<u64>,
    pub(crate) template: Option<Hash>,
    pub(crate) route: Option<Vec<u8>>,
    pub(crate) fold: Snapshot,
    pub(crate) turns: Option<SnapshotTurns>,
}

#[derive(Deserialize, Serialize)]
struct Head {
    last: u64,
    root: u64,
    check: Option<u64>,
    template: Option<Hash>,
    route: Option<Vec<u8>>,
    family: String,
    format: u32,
    seq: u64,
    applied: u64,
    values: Values,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turns: Option<SnapshotTurns>,
}

fn write_part(writer: &mut SnapshotWriter, part: &[u8]) -> Result<(), WireError> {
    writer.write(&(part.len() as u64).to_le_bytes())?;
    writer.write(part)
}

enum Sealing {
    Wire(WireError),
    Fold(String),
}

impl From<WireError> for Sealing {
    fn from(error: WireError) -> Self {
        Self::Wire(error)
    }
}

impl From<Sealing> for String {
    fn from(error: Sealing) -> Self {
        match error {
            Sealing::Wire(error) => error.to_string(),
            Sealing::Fold(error) => error,
        }
    }
}

impl Kept {
    pub(crate) fn encode_live_only(
        last: u64,
        root: u64,
        check: Option<u64>,
        session_key: u64,
        codec: Codec,
        live: &LiveContext,
    ) -> Result<Option<Vec<u8>>, String> {
        assert!(last > 0, "a live checkpoint covers at least one gate");
        let head = Head {
            last,
            root,
            check,
            template: None,
            route: None,
            family: String::new(),
            format: 0,
            seq: 0,
            applied: 0,
            values: Values::default(),
            turns: None,
        };
        let head = serde_json::to_vec(&head).map_err(|error| error.to_string())?;
        if !live.kept_fits() {
            return Ok(None);
        }
        seal_snapshot_with(session_key, codec, |writer| {
            write_part(writer, &head)?;
            writer.write(&[JSON_STATE])?;
            write_part(writer, b"null")?;
            live.kept_each(|bytes| writer.write(bytes))?;
            Ok::<(), Sealing>(())
        })
        .map(Some)
        .map_err(String::from)
    }

    pub(crate) fn encode(
        mut self,
        session_key: u64,
        codec: Codec,
        live: &LiveContext,
    ) -> Result<Vec<u8>, String> {
        let head = Head {
            last: self.last,
            root: self.root,
            check: self.check,
            template: self.template,
            route: self.route,
            family: self.fold.family,
            format: self.fold.format,
            seq: self.fold.seq,
            applied: self.fold.applied,
            values: self.fold.values,
            turns: self.turns,
        };
        let head = serde_json::to_vec(&head).map_err(|error| error.to_string())?;
        let packed = self.fold.packed.take();
        let state = self.fold.state;
        let fits = live.kept_fits();
        seal_snapshot_with(session_key, codec, |writer| {
            write_part(writer, &head)?;
            match &packed {
                Some(packed) => {
                    writer.write(&[PACKED_STATE])?;
                    writer.write(&packed.len().to_le_bytes())?;
                    let mut failed = None;
                    let written = packed.write_into(&mut |bytes| {
                        writer.write(bytes).map_err(|error| {
                            let reason = error.to_string();
                            failed = Some(error);
                            FoldError::Encode(reason)
                        })
                    });
                    if let Some(error) = failed {
                        return Err(Sealing::Wire(error));
                    }
                    written.map_err(|error| Sealing::Fold(error.to_string()))?;
                }
                None => {
                    writer.write(&[JSON_STATE])?;
                    write_part(writer, state.get().as_bytes())?;
                }
            }
            let held = writer.written();
            assert!(
                held > 2 * LENGTH_BYTES as u64 + head.len() as u64,
                "a payload holds its head and fold"
            );
            if fits {
                live.kept_each(|bytes| writer.write(bytes))?;
            }
            Ok::<(), Sealing>(())
        })
        .map_err(String::from)
    }

    pub(crate) fn decode(session_key: u64, body: &[u8]) -> Option<Self> {
        let verify = !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked);
        let mut reader = SnapshotReader::open(session_key, body, verify).ok()?;
        let (head, kind, state_len) = read_head(&mut reader)?;
        let (state, packed) = read_state(&mut reader, session_key, body, kind, state_len, false)?;
        Some(Self::of(head, state, packed))
    }

    pub(crate) fn decode_live(
        session_key: u64,
        body: &[u8],
        tip: Tip,
        unvalidated: bool,
    ) -> Option<(Option<Self>, u64, u64, LiveContext)> {
        let verify = !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked);
        let mut reader = SnapshotReader::open(session_key, body, verify).ok()?;
        let (head, kind, state_len) = read_head(&mut reader)?;
        if reader.remaining() <= state_len {
            return None;
        }
        let exact =
            tip.head.last == head.last && tip.head.root == head.root && tip.check == head.check;
        if exact || unvalidated {
            let (state, packed) =
                read_state(&mut reader, session_key, body, kind, state_len, true)?;
            let live = LiveContext::from_kept_reader(tip.head, &mut reader).ok()?;
            let (snap_seq, snap_root) = (head.last, head.root);
            return Some((
                Some(Self::of(head, state, packed)),
                snap_seq,
                snap_root,
                live,
            ));
        }
        if head.last == 0
            || head.check.is_none()
            || tip.head.last < head.last
            || tip.head.root != head.root
        {
            return None;
        }
        let snap_head = GateHead {
            epoch: tip.head.epoch,
            last: head.last,
            root: head.root,
            deferred_base: 0,
        };
        reader.skip(state_len).ok()?;
        let live = LiveContext::from_kept_reader(snap_head, &mut reader).ok()?;
        Some((None, head.last, head.root, live))
    }

    fn of(head: Head, state: Box<RawValue>, packed: Option<Packed>) -> Self {
        let fold = Snapshot {
            family: head.family,
            format: head.format,
            seq: head.seq,
            applied: head.applied,
            values: head.values,
            state,
            packed,
        };
        Self {
            last: head.last,
            root: head.root,
            check: head.check,
            template: head.template,
            route: head.route,
            fold,
            turns: head.turns,
        }
    }
}

fn read_head(reader: &mut SnapshotReader<'_>) -> Option<(Head, u8, u64)> {
    let head_len = reader.read_u64().ok()?;
    let head = reader.read_vec(head_len).ok()?;
    let head: Head = serde_json::from_slice(&head).ok()?;
    let kind = reader.read_u8().ok()?;
    let state_len = reader.read_u64().ok()?;
    if state_len > reader.remaining() {
        return None;
    }
    Some((head, kind, state_len))
}

fn read_state(
    reader: &mut SnapshotReader<'_>,
    session_key: u64,
    body: &[u8],
    kind: u8,
    state_len: u64,
    past: bool,
) -> Option<(Box<RawValue>, Option<Packed>)> {
    match kind {
        JSON_STATE => {
            let json = String::from_utf8(reader.read_vec(state_len).ok()?).ok()?;
            Some((RawValue::from_string(json).ok()?, None))
        }
        PACKED_STATE => {
            let at = reader.len() - reader.remaining();
            if past {
                reader.skip(state_len).ok()?;
            }
            let sealed = SealedState {
                body: body.into(),
                session_key,
                at,
                len: state_len,
            };
            Some((
                RawValue::NULL.to_owned(),
                Some(Packed::Deferred(Arc::new(sealed))),
            ))
        }
        _ => None,
    }
}

struct SealedState {
    body: Box<[u8]>,
    session_key: u64,
    at: u64,
    len: u64,
}

impl SealedState {
    fn opened(&self) -> Result<SnapshotReader<'_>, FoldError> {
        let mut reader = SnapshotReader::open(self.session_key, &self.body, false)
            .map_err(|error| FoldError::Encode(error.to_string()))?;
        reader
            .skip(self.at)
            .map_err(|error| FoldError::Encode(error.to_string()))?;
        Ok(reader)
    }
}

impl PackSource for SealedState {
    fn packed_len(&self) -> u64 {
        self.len
    }

    fn pack_into(
        &self,
        write: &mut dyn FnMut(&[u8]) -> Result<(), FoldError>,
    ) -> Result<(), FoldError> {
        let mut reader = self.opened()?;
        let mut failed = None;
        let read = reader.each(self.len, |chunk| {
            write(chunk).map_err(|error| {
                let reason = error.to_string();
                failed = Some(error);
                WireError::Codec(reason)
            })
        });
        if let Some(error) = failed {
            return Err(error);
        }
        read.map_err(|error| FoldError::Encode(error.to_string()))
    }

    fn reader(&self) -> Result<Box<dyn PackRead + '_>, FoldError> {
        Ok(Box::new(SealedRead {
            reader: self.opened()?,
            left: self.len,
        }))
    }
}

struct SealedRead<'a> {
    reader: SnapshotReader<'a>,
    left: u64,
}

impl PackRead for SealedRead<'_> {
    fn remaining(&self) -> u64 {
        self.left
    }

    fn read_exact(&mut self, out: &mut [u8]) -> Result<(), FoldError> {
        if out.len() as u64 > self.left {
            return Err(FoldError::Encode(format!(
                "a packed read of {} bytes passes the {} left",
                out.len(),
                self.left
            )));
        }
        self.reader
            .read_exact(out)
            .map_err(|error| FoldError::Encode(error.to_string()))?;
        self.left -= out.len() as u64;
        Ok(())
    }
}
