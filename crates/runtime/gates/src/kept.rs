use nanocode_durability_core::{Snapshot, Values};
use nanocode_gatelog::{Codec, Hash, LiveContext, open_snapshot, seal_snapshot};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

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
    pub(crate) live: Option<Vec<u8>>,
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
}

fn put_part(payload: &mut Vec<u8>, part: &[u8]) {
    payload.extend_from_slice(&(part.len() as u64).to_le_bytes());
    payload.extend_from_slice(part);
}

fn part(payload: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = payload.split_at_checked(LENGTH_BYTES)?;
    let length = usize::try_from(u64::from_le_bytes(length.try_into().ok()?)).ok()?;
    rest.split_at_checked(length)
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
        };
        let head = serde_json::to_vec(&head).map_err(|error| error.to_string())?;
        let state = b"null";
        let mut payload = Vec::with_capacity(2 * LENGTH_BYTES + 1 + head.len() + state.len());
        put_part(&mut payload, &head);
        payload.push(JSON_STATE);
        put_part(&mut payload, state);
        let held = payload.len();
        if !live.kept_into(&mut payload) || payload.len() == held {
            return Ok(None);
        }
        seal_snapshot(session_key, codec, &payload)
            .map(Some)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn encode(
        self,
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
        };
        let head = serde_json::to_vec(&head).map_err(|error| error.to_string())?;
        let (kind, state) = match &self.fold.packed {
            Some(packed) => (PACKED_STATE, packed.as_slice()),
            None => (JSON_STATE, self.fold.state.get().as_bytes()),
        };
        let mut payload = Vec::with_capacity(2 * LENGTH_BYTES + 1 + head.len() + state.len());
        put_part(&mut payload, &head);
        payload.push(kind);
        put_part(&mut payload, state);
        let held = payload.len();
        drop(self.fold.packed);
        drop(self.fold.state);
        live.kept_into(&mut payload);
        assert!(
            held > 2 * LENGTH_BYTES + head.len() && payload.len() >= held,
            "a payload holds its head and fold"
        );
        seal_snapshot(session_key, codec, &payload).map_err(|error| error.to_string())
    }

    pub(crate) fn decode(session_key: u64, body: &[u8]) -> Option<Self> {
        let verify = !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked);
        let payload = open_snapshot(session_key, body, verify).ok()?;
        let (head, rest) = part(&payload)?;
        let head: Head = serde_json::from_slice(head).ok()?;
        let (kind, rest) = rest.split_first()?;
        let (state, live) = part(rest)?;
        let (state, packed) = match *kind {
            JSON_STATE => {
                let json = String::from_utf8(state.to_vec()).ok()?;
                (RawValue::from_string(json).ok()?, None)
            }
            PACKED_STATE => (RawValue::NULL.to_owned(), Some(state.to_vec())),
            _ => return None,
        };
        let fold = Snapshot {
            family: head.family,
            format: head.format,
            seq: head.seq,
            applied: head.applied,
            values: head.values,
            state,
            packed,
        };
        Some(Self {
            last: head.last,
            root: head.root,
            check: head.check,
            template: head.template,
            route: head.route,
            fold,
            live: (!live.is_empty()).then(|| live.to_vec()),
        })
    }
}
