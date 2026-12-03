use nanocode_durability_core::{Digest, Snapshot};
use nanocode_gatelog::Hash;
use nanocode_gatelog::formats::SNAPSHOT_VERSION;
use serde::{Deserialize, Serialize};

const DIGEST_BYTES: usize = std::mem::size_of::<Digest>();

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
    pub(crate) fn encode(&self) -> Result<Vec<u8>, String> {
        let json = serde_json::to_vec(self).map_err(|error| error.to_string())?;
        let digest = Digest::of(&json);
        let mut body = Vec::with_capacity(1 + DIGEST_BYTES + json.len());
        body.push(SNAPSHOT_VERSION);
        body.extend_from_slice(digest.as_bytes());
        body.extend_from_slice(&json);
        Ok(body)
    }

    pub(crate) fn decode(body: &[u8]) -> Option<Self> {
        let (&version, rest) = body.split_first()?;
        if version != SNAPSHOT_VERSION {
            return None;
        }
        let digest = rest.get(..DIGEST_BYTES)?;
        let json = rest.get(DIGEST_BYTES..)?;
        if Digest::of(json).as_bytes() != digest
            && !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked)
        {
            return None;
        }
        serde_json::from_slice(json).ok()
    }
}
