use std::collections::BTreeMap;
use std::sync::Arc;

use nanocode_durability_core::{Digest, StoreError, StoreFuture, StoredFact, referenced};
use serde_json::value::RawValue;

use crate::{Follower, LogHost, TurnLog, Writing};

pub async fn open(
    host: Arc<dyn LogHost>,
    scope: impl Into<Arc<str>>,
) -> Result<TurnLog, StoreError> {
    TurnLog::reopening(host, scope).await
}

pub async fn claim(follower: Follower) -> Result<TurnLog, StoreError> {
    follower.claim().await
}

pub async fn claimed(log: &TurnLog) -> Result<(), StoreError> {
    log.write(|writing| Box::pin(writing.claimed())).await
}

pub fn claimed_in(writing: &mut Writing) -> StoreFuture<'_, Result<(), StoreError>> {
    Box::pin(writing.claimed())
}

pub async fn migration_facts(
    host: Arc<dyn LogHost>,
    session_id: &str,
) -> Result<(Vec<(u64, StoredFact)>, BTreeMap<Digest, Box<RawValue>>), StoreError> {
    let turn_log = open(host, session_id).await?;
    let (facts, digests) = turn_log
        .facts_from(
            0,
            (Vec::<(u64, StoredFact)>::new(), Vec::<Digest>::new()),
            |(facts, digests), seq, _state, fact| {
                facts.push((seq, fact.clone()));
                for d in referenced(std::iter::once(fact)) {
                    digests.push(d);
                }
            },
        )
        .await?;
    if facts.is_empty() {
        return Ok((facts, BTreeMap::new()));
    }
    let blobs = if digests.is_empty() {
        BTreeMap::new()
    } else {
        turn_log
            .write(move |writing| Box::pin(async move { writing.blobs(&digests).await }))
            .await?
    };
    Ok((facts, blobs))
}
