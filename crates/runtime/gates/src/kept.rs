use nanocode_durability_core::Snapshot;
use nanocode_gatelog::{Codec, Hash, open_snapshot, seal_snapshot};
use serde::{Deserialize, Serialize};

const LENGTH_BYTES: usize = std::mem::size_of::<u64>();

#[derive(Deserialize, Serialize)]
pub(crate) struct Kept {
    pub(crate) last: u64,
    pub(crate) root: u64,
    pub(crate) check: Option<u64>,
    pub(crate) template: Option<Hash>,
    pub(crate) route: Option<Vec<u8>>,
    pub(crate) fold: Snapshot,
    #[serde(skip)]
    pub(crate) live: Option<Vec<u8>>,
}

impl Kept {
    pub(crate) fn encode(&self, session_key: u64, codec: Codec) -> Result<Vec<u8>, String> {
        let json = serde_json::to_vec(self).map_err(|error| error.to_string())?;
        let live = self.live.as_deref().unwrap_or_default();
        let mut payload = Vec::with_capacity(LENGTH_BYTES + json.len() + live.len());
        payload.extend_from_slice(&(json.len() as u64).to_le_bytes());
        payload.extend_from_slice(&json);
        payload.extend_from_slice(live);
        assert!(payload.len() >= LENGTH_BYTES + json.len(), "a payload holds its fold");
        seal_snapshot(session_key, codec, &payload).map_err(|error| error.to_string())
    }

    pub(crate) fn decode(session_key: u64, body: &[u8]) -> Option<Self> {
        let verify = !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked);
        let payload = open_snapshot(session_key, body, verify).ok()?;
        let (length, rest) = payload.split_at_checked(LENGTH_BYTES)?;
        let length = usize::try_from(u64::from_le_bytes(length.try_into().ok()?)).ok()?;
        let (json, live) = rest.split_at_checked(length)?;
        let mut kept: Self = serde_json::from_slice(json).ok()?;
        kept.live = (!live.is_empty()).then(|| live.to_vec());
        Some(kept)
    }
}
