use nanocode_durability_core::{Snapshot, Values};
use nanocode_gatelog::{
    Codec, Hash, Head as GateHead, LiveContext, Tip, open_snapshot, seal_snapshot,
};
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
        let mut payload = Vec::with_capacity(
            2 * LENGTH_BYTES + 1 + head.len() + state.len() + live.kept_reserve(),
        );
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
        };
        let head = serde_json::to_vec(&head).map_err(|error| error.to_string())?;
        let live_reserve = live.kept_reserve();
        let prefix = 2 * LENGTH_BYTES + 1 + head.len();
        let mut payload = if let Some(mut packed) = self.fold.packed.take() {
            drop(self.fold.state);
            let state_len = packed.len();
            let needed = prefix
                .saturating_add(state_len)
                .saturating_add(live_reserve);
            if packed.capacity() < needed {
                packed.reserve_exact(needed - packed.len());
            }
            packed.resize(prefix + state_len, 0);
            packed.copy_within(0..state_len, prefix);
            let mut at = 0;
            packed[at..at + LENGTH_BYTES].copy_from_slice(&(head.len() as u64).to_le_bytes());
            at += LENGTH_BYTES;
            packed[at..at + head.len()].copy_from_slice(&head);
            at += head.len();
            packed[at] = PACKED_STATE;
            at += 1;
            packed[at..at + LENGTH_BYTES].copy_from_slice(&(state_len as u64).to_le_bytes());
            packed
        } else {
            let state = self.fold.state.get().as_bytes();
            let mut payload = Vec::with_capacity(
                prefix
                    .saturating_add(state.len())
                    .saturating_add(live_reserve),
            );
            put_part(&mut payload, &head);
            payload.push(JSON_STATE);
            put_part(&mut payload, state);
            drop(self.fold.state);
            payload
        };
        let held = payload.len();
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
        let (state, _) = part(rest)?;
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
        })
    }

    pub(crate) fn decode_live(
        session_key: u64,
        body: &[u8],
        tip: Tip,
        unvalidated: bool,
    ) -> Option<(Option<Self>, u64, u64, LiveContext)> {
        let verify = !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked);
        let mut payload = open_snapshot(session_key, body, verify).ok()?;
        let (head, kind, state_start, state_len, live_start) = {
            let (head_bytes, rest) = part(&payload)?;
            let head: Head = serde_json::from_slice(head_bytes).ok()?;
            let (&kind, rest) = rest.split_first()?;
            let (state, live_bytes) = part(rest)?;
            if live_bytes.is_empty() {
                return None;
            }
            let base = payload.as_ptr() as usize;
            let state_start = state.as_ptr() as usize - base;
            let live_start = live_bytes.as_ptr() as usize - base;
            (head, kind, state_start, state.len(), live_start)
        };
        let exact =
            tip.head.last == head.last && tip.head.root == head.root && tip.check == head.check;
        if exact || unvalidated {
            let live = LiveContext::from_kept(tip.head, &payload[live_start..]).ok()?;
            let (state, packed) = match kind {
                JSON_STATE => {
                    let json =
                        String::from_utf8(payload[state_start..state_start + state_len].to_vec())
                            .ok()?;
                    (RawValue::from_string(json).ok()?, None)
                }
                PACKED_STATE => {
                    payload.copy_within(state_start..state_start + state_len, 0);
                    payload.truncate(state_len);
                    (RawValue::NULL.to_owned(), Some(payload))
                }
                _ => return None,
            };
            let snap_seq = head.last;
            let snap_root = head.root;
            let fold = Snapshot {
                family: head.family,
                format: head.format,
                seq: head.seq,
                applied: head.applied,
                values: head.values,
                state,
                packed,
            };
            let kept = Self {
                last: head.last,
                root: head.root,
                check: head.check,
                template: head.template,
                route: head.route,
                fold,
            };
            return Some((Some(kept), snap_seq, snap_root, live));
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
        let live = LiveContext::from_kept(snap_head, &payload[live_start..]).ok()?;
        Some((None, head.last, head.root, live))
    }
}
