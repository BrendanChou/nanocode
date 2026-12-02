use nanocode_durability_core::{Digest, StoreError, StoredFact, Values};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::{EffectClass, Hold, Wake};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Cancelled,
    Completed,
    Failed,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PartKind {
    Input,
    Signature,
    Text,
    Thinking,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PartBlock {
    pub block: u32,
    pub bytes: u64,
    pub digest: String,
    pub kind: PartKind,
    pub parts: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Cancelling,
    Edited {
        edit: String,
        edit_id: String,
    },
    Finished {
        last: u64,
        outcome: Outcome,
        result: Box<RawValue>,
    },
    Interrupted {
        note: String,
    },
    Replaced {
        digest: String,
        edit: String,
        edit_id: String,
        prompt: Box<RawValue>,
    },
    Retrying {
        attempts: u64,
        error: String,
        kind: String,
        retry_at: u64,
    },
    Running,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Record {
    Admitted {
        digest: String,
        first: u64,
        hand: Option<String>,
        metadata: Box<RawValue>,
        prompt: Box<RawValue>,
        turn: String,
    },
    AdmittedBody {
        blob: Digest,
        bytes: u64,
        digest: String,
        first: u64,
        hand: Option<String>,
        metadata: Box<RawValue>,
        row: u64,
        rows: u64,
        turn: String,
    },
    Armed {
        generation: u64,
        key: String,
        wake: Wake,
    },
    Body {
        bytes: u64,
        key: String,
        row: u64,
        rows: u64,
    },
    Call {
        call_id: String,
        effect: EffectClass,
        input: Box<RawValue>,
        tool: String,
        turn: Option<String>,
    },
    Cell {
        cell: u64,
        fresh: bool,
        session: String,
        update: Box<RawValue>,
    },
    Checkpoint {
        payload: String,
        revision: u64,
        state: String,
    },
    Disarmed {
        generation: u64,
        key: String,
    },
    Facts {
        first: u64,
        last: u64,
        row: u64,
    },
    Folded {
        through: u64,
        values: Values,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        states: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        blob_seqs: Vec<u64>,
        #[serde(default, skip_serializing_if = "is_unpaged")]
        pages: u32,
    },
    Fact {
        fact: StoredFact,
        seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state: Option<String>,
    },
    Event {
        at: u64,
        event: Box<RawValue>,
        seq: u64,
        turn: Option<String>,
    },
    Fired {
        generation: u64,
        key: String,
        turn: String,
    },
    Floor {
        seq: u64,
    },
    Forget {
        cell: u64,
        session: String,
    },
    Groups {
        groups: Vec<(u64, u64, u64)>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        chains: Vec<(u64, u64)>,
    },
    Heard {
        event: Box<RawValue>,
        generation: u64,
        key: String,
    },
    Hold {
        hold: Hold,
        key: String,
    },
    Host {
        key: String,
        value: Box<RawValue>,
    },
    Intended {
        call_id: String,
        input: Box<RawValue>,
        state: Option<String>,
        tool: String,
        turn: Option<String>,
    },
    Index {
        first: String,
        row: u64,
        rows: u64,
        #[serde(default, skip_serializing_if = "is_zero")]
        shared: u64,
    },
    Interior {
        first: String,
        row: u64,
        rows: u64,
    },
    Leaf {
        first: u64,
        row: u64,
        rows: u64,
    },
    Model {
        response: Box<RawValue>,
        turn: String,
    },
    Owner {
        checkpoint: bool,
        full: u64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        legacy: bool,
        owner: String,
        sections: Vec<(u64, u64)>,
        written: u64,
    },
    Placed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chain: Option<u64>,
        owners: Vec<(String, u64)>,
        row: u64,
        rows: u64,
    },
    Part {
        attempt: String,
        block: u32,
        kind: PartKind,
        seq: u32,
        text: String,
        turn: String,
    },
    Patched {
        base: u64,
        edits: Box<RawValue>,
        revision: u64,
        state: String,
    },
    Recovery {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        at: Option<u64>,
        attempt: u64,
        turn: String,
        unknown: Vec<String>,
    },
    Responded {
        attempt: String,
        blocks: Vec<PartBlock>,
        first: u64,
        last: u64,
        turn: String,
    },
    Result {
        call_id: String,
        output: Box<RawValue>,
    },
    Root {
        row: u64,
        rows: u64,
    },
    Run {
        slot: u64,
        entries: u64,
    },
    RunChunk {
        first: String,
        row: u64,
        rows: u64,
    },
    Gone {
        owner: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        base: bool,
    },
    Section {
        owners: Vec<(String, bool)>,
        row: u64,
        rows: u64,
    },
    Segment {
        first: u64,
        last: u64,
        row: u64,
    },
    Standalone {},
    Status {
        status: Status,
        turn: String,
    },
    Stored {
        key: String,
        value: nanocode_durability_core::Text,
    },
    Woken {
        generation: u64,
    },
}

const fn is_unpaged(pages: &u32) -> bool {
    *pages == 0
}

const fn is_zero(value: &u64) -> bool {
    *value == 0
}

pub fn encode(records: &[Record]) -> Result<String, StoreError> {
    String::from_utf8(encode_all(records)?)
        .map_err(|error| StoreError::NotCommitted(format!("encode turn log record: {error}")))
}

pub(crate) fn encode_all<'a>(
    records: impl IntoIterator<Item = &'a Record> + Clone,
) -> Result<Vec<u8>, StoreError> {
    let encode = |error: serde_json::Error| {
        StoreError::NotCommitted(format!("encode turn log record: {error}"))
    };
    let mut bytes = 0;
    for record in records.clone() {
        bytes += usize::from(bytes > 0)
            + nanocode_durability_core::exact::length(record).map_err(encode)?;
    }
    let mut body = Vec::with_capacity(bytes);
    for record in records {
        if !body.is_empty() {
            body.push(b'\n');
        }
        serde_json::to_writer(&mut body, record).map_err(encode)?;
    }
    assert_eq!(
        body.len(),
        bytes,
        "encoded records fill their measured body"
    );
    assert_eq!(body.capacity(), bytes, "an encoded body is allocated once");
    Ok(body)
}

pub(crate) fn write(record: &Record, out: &mut Vec<u8>) -> Result<(), StoreError> {
    nanocode_durability_core::exact::write(record, out)
        .map_err(|error| StoreError::NotCommitted(format!("encode turn log record: {error}")))
}

pub fn decode(body: &str) -> Result<Vec<Record>, StoreError> {
    let mut records = Vec::new();
    each(body, |record| {
        records.push(record);
        Ok(())
    })?;
    Ok(records)
}

pub(crate) fn each(
    body: &str,
    mut take: impl FnMut(Record) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    for record in serde_json::Deserializer::from_str(body).into_iter::<Record>() {
        let record = record
            .map_err(|error| StoreError::Backend(format!("turn log row is invalid: {error}")))?;
        take(record)?;
    }
    Ok(())
}
