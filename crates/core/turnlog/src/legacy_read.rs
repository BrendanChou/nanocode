//! Read-only legacy migration reader.
//!
//! Provides what migrators need to decode old turnlog rows into facts and
//! blobs, without depending on the writer, TurnLog or the Fold.

use std::collections::BTreeMap;
use std::sync::Arc;

use nanocode_durability_core::{Digest, FoldError, StoreError, StoredFact, referenced};
use serde_json::value::RawValue;

use crate::Record;
pub use crate::host::{LogHost, SqlLog};
pub use crate::reader::{Row, rows};

/// Read every fact and its referenced blobs from a legacy turnlog session,
/// using only the host's rows.  No TurnLog, Fold or writer dependency.
///
/// Uses `scan` rather than `load` so that rows before the latest snapshot
/// are included: `load` stops at the snapshot boundary, which omits facts
/// the Fold would otherwise replay.
pub async fn migration_facts(
    host: Arc<dyn LogHost>,
    session_id: &str,
) -> Result<(Vec<(u64, StoredFact)>, BTreeMap<Digest, Box<RawValue>>), StoreError> {
    let stored = host.scan(session_id, 0, crate::SCAN_END).await?;
    let decoded = crate::reader::rows(&stored)?;

    let mut fact_map: BTreeMap<u64, StoredFact> = BTreeMap::new();
    let mut blob_map: BTreeMap<String, nanocode_durability_core::Text> = BTreeMap::new();

    for row in &decoded {
        for record in row.records()? {
            match record {
                Record::Fact { fact, seq, .. } => {
                    fact_map.entry(seq).or_insert(fact);
                }
                Record::Stored { key, value } => {
                    blob_map.insert(key, value);
                }
                _ => {}
            }
        }
    }

    let facts: Vec<(u64, StoredFact)> = fact_map.into_iter().collect();
    if facts.is_empty() {
        return Ok((facts, BTreeMap::new()));
    }

    let digests: Vec<Digest> = referenced(facts.iter().map(|(_, f)| f));
    if digests.is_empty() {
        return Ok((facts, BTreeMap::new()));
    }

    let mut blobs = BTreeMap::new();
    for digest in &digests {
        let key = digest.key();
        if let Some(value) = blob_map.get(key.as_str()) {
            let json = serde_json::from_str::<Box<RawValue>>(value)
                .map_err(|_| FoldError::CorruptBlob { digest: *digest })?;
            blobs.insert(*digest, json);
        }
    }

    Ok((facts, blobs))
}
