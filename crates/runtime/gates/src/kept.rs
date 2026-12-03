use nanocode_durability_core::Snapshot;
use nanocode_gatelog::{Codec, Hash, open_snapshot, seal_snapshot};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
pub(crate) struct Kept {
    pub(crate) last: u64,
    pub(crate) root: u64,
    pub(crate) check: Option<u64>,
    pub(crate) template: Option<Hash>,
    pub(crate) route: Option<Vec<u8>>,
    pub(crate) fold: Snapshot,
}

impl Kept {
    pub(crate) fn encode(&self, session_key: u64, codec: Codec) -> Result<Vec<u8>, String> {
        let json = serde_json::to_vec(self).map_err(|error| error.to_string())?;
        seal_snapshot(session_key, codec, &json).map_err(|error| error.to_string())
    }

    pub(crate) fn decode(session_key: u64, body: &[u8]) -> Option<Self> {
        let verify = !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked);
        let json = open_snapshot(session_key, body, verify).ok()?;
        serde_json::from_slice(&json).ok()
    }
}
