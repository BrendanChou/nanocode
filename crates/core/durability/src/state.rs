use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use nanocode_sys::base64::STANDARD;

use crate::{EncodedPayload, Error, Result, StoreRecord};

const STATE_FORMAT: u8 = 4;

const SEALED_STATE_FORMAT: u8 = 5;

const INLINE_STATE_FORMAT: u8 = 6;

const HEAD_STATE_FORMAT: u8 = 7;

const RECEIPT_STATE_FORMAT: u8 = 8;

const STEER_STATE_FORMAT: u8 = 9;

const INDEX_STATE_FORMAT: u8 = 10;

const STEER_INDEX_STATE_FORMAT: u8 = 11;

const PAGED_STATE_FORMAT: u8 = 12;

const RECEIPT_FIRST_RELEASE: &str = "build-de300ce";

const STEER_FIRST_RELEASE: &str = "build-a0221eb";

const INDEX_FIRST_RELEASE: &str = "build-b9cf33f";

const STEER_INDEX_FIRST_RELEASE: &str = "build-4de86a6";

const DEFAULT_STATE_FORMAT: u8 = STEER_INDEX_STATE_FORMAT;

const STATE_RELEASES: [(u8, Option<&str>); 8] = [
    (STATE_FORMAT, Some(RECEIPT_FIRST_RELEASE)),
    (INLINE_STATE_FORMAT, Some(RECEIPT_FIRST_RELEASE)),
    (HEAD_STATE_FORMAT, Some(RECEIPT_FIRST_RELEASE)),
    (RECEIPT_STATE_FORMAT, Some(RECEIPT_FIRST_RELEASE)),
    (STEER_STATE_FORMAT, Some(STEER_FIRST_RELEASE)),
    (INDEX_STATE_FORMAT, Some(INDEX_FIRST_RELEASE)),
    (STEER_INDEX_STATE_FORMAT, Some(STEER_INDEX_FIRST_RELEASE)),
    (PAGED_STATE_FORMAT, None),
];

const RECEIPT_PAGE: usize = 16;

const RECEIPT_LEAF: usize = 1;

const INDEX_BITS_PER_ID: u64 = 16;

const INDEX_PROBES: u64 = 11;

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Transition {
    ExecutionAdvanced {
        operation_id: String,

        continuation: EncodedPayload,
    },

    OperationAccepted {
        operation_id: String,

        input: EncodedPayload,
    },

    StepStarted {
        operation_id: String,

        step_id: String,

        kind: String,

        input: EncodedPayload,
    },

    StepCompleted {
        operation_id: String,

        step_id: String,

        output: EncodedPayload,
    },

    SteerAccepted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,

        operation_id: String,

        steer_index: u32,

        accepted_after_model_call_index: u32,

        input: EncodedPayload,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_key: Option<String>,
    },

    SteerWithdrawn {
        operation_id: String,

        steer_index: u32,
    },

    SteerBound {
        operation_id: String,

        steer_index: u32,

        model_call_index: u32,
    },

    OperationCompleted {
        operation_id: String,

        checkpoint: EncodedPayload,

        output: EncodedPayload,
    },

    OperationFailed {
        operation_id: String,

        checkpoint: EncodedPayload,

        error: String,
    },

    OperationCancelled {
        operation_id: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint: Option<EncodedPayload>,
    },

    CheckpointCommitted {
        checkpoint: EncodedPayload,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum OperationStatus {
    Pending,

    Completed {
        checkpoint: EncodedPayload,

        #[serde(with = "crate::payload::step")]
        output: EncodedPayload,
    },

    Failed {
        checkpoint: EncodedPayload,

        error: String,
    },

    Cancelled {
        checkpoint: Option<EncodedPayload>,
    },
}

impl OperationStatus {
    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Completed { .. } | Self::Failed { .. } | Self::Cancelled { .. }
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StepStatus {
    EffectPending,

    Completed(#[serde(with = "crate::payload::step")] EncodedPayload),
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct StepState {
    pub kind: String,

    #[serde(with = "crate::payload::step")]
    pub input: EncodedPayload,

    pub status: StepStatus,

    pub attempts: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SteerState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,

    pub input: EncodedPayload,

    pub accepted_after_model_call_index: u32,

    pub model_call_index: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IdentifiedSteerReceipt {
    pub input_key: String,

    pub index: u32,

    pub withdrawn: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct OperationState {
    #[serde(default, skip_serializing_if = "nanocode_sync::OrdMap::is_empty")]
    pub steer_receipts: nanocode_sync::OrdMap<String, IdentifiedSteerReceipt>,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::payload::head"
    )]
    pub continuation: Option<EncodedPayload>,

    #[serde(default)]
    pub retired_model_calls: u32,

    pub retired_steers: u32,

    #[serde(with = "crate::payload::step")]
    pub input: EncodedPayload,

    pub status: OperationStatus,

    pub steps: BTreeMap<String, StepState>,

    #[serde(default, skip_serializing_if = "nanocode_sync::Vector::is_empty")]
    pub steers: nanocode_sync::Vector<SteerState>,

    #[serde(default, skip_serializing_if = "SealedSteers::is_empty")]
    steered: SealedSteers,
    accepted_order: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct SealedSteers {
    count: u32,
    levels: Vec<Vec<EncodedPayload>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    withdrawn: Vec<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bound: Vec<(u32, u32)>,
    #[serde(skip)]
    loaded: bool,
}

impl SealedSteers {
    const fn is_empty(&self) -> bool {
        self.count == 0
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct SealedSteer {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_id: Option<String>,
    input: EncodedPayload,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_key: Option<String>,
    accepted_after_model_call_index: u32,
}

impl OperationState {
    pub const fn accepted_order(&self) -> u64 {
        self.accepted_order
    }

    #[must_use]
    pub const fn steers_loaded(&self) -> bool {
        self.steered.count == 0 || self.steered.loaded
    }

    #[must_use]
    pub fn steer_read(&self, message_id: &str) -> bool {
        let Some(receipt) = self.steer_receipts.get(message_id) else {
            return false;
        };
        if receipt.withdrawn {
            return false;
        }
        matches!(self.status, OperationStatus::Completed { .. })
            || receipt.index <= self.retired_steers
            || receipt
                .index
                .checked_sub(self.retired_steers + 1)
                .and_then(|position| self.steers.get(position as usize))
                .is_some_and(|steer| steer.model_call_index.is_some())
    }

    #[must_use]
    pub fn model_calls_started(&self) -> u32 {
        let stepped = self
            .steps
            .iter()
            .filter(|(_, step)| step.kind == "model_call")
            .filter_map(|(id, _)| id.strip_prefix("model-")?.parse::<u32>().ok());
        let bound = self
            .steers
            .iter()
            .filter_map(|steer| steer.model_call_index);
        stepped
            .chain(bound)
            .fold(self.retired_model_calls, u32::max)
    }

    const fn seals_steers(&self, inline: bool) -> bool {
        self.steered.count > 0
            || (!inline
                && self.retired_steers == 0
                && self.steers.is_empty()
                && self.steer_receipts.is_empty())
    }

    fn wire(&self) -> std::borrow::Cow<'_, Self> {
        if self.steered.count == 0 {
            return std::borrow::Cow::Borrowed(self);
        }
        let mut bound = Vec::<(u32, u32)>::new();
        for (index, steer) in (self.retired_steers + 1..).zip(&self.steers) {
            let Some(call) = steer.model_call_index else {
                break;
            };
            match bound.last_mut() {
                Some((through, last)) if *last == call => *through = index,
                _ => bound.push((index, call)),
            }
        }
        std::borrow::Cow::Owned(Self {
            steer_receipts: nanocode_sync::OrdMap::new(),
            continuation: self.continuation.clone(),
            retired_model_calls: self.retired_model_calls,
            retired_steers: self.retired_steers,
            input: self.input.clone(),
            status: self.status.clone(),
            steps: self.steps.clone(),
            steers: nanocode_sync::Vector::new(),
            steered: SealedSteers {
                bound: if self.steered.loaded {
                    bound
                } else {
                    self.steered.bound.clone()
                },
                ..self.steered.clone()
            },
            accepted_order: self.accepted_order,
        })
    }

    fn absorb_steers(&mut self, operation_id: &str, slots: &[EncodedPayload]) -> Result<()> {
        if self.steered.loaded {
            return Ok(());
        }
        if slots.len() != self.steered.count as usize
            || !self.steers.is_empty()
            || !self.steer_receipts.is_empty()
        {
            return Err(Error::InvalidState(format!(
                "operation `{operation_id}` seals {} steers and its records hold {}",
                self.steered.count,
                slots.len()
            )));
        }
        let bound = std::mem::take(&mut self.steered.bound);
        let mut index = 0_u32;
        for (position, slot) in (0_u32..).zip(slots) {
            let SealedSteer {
                message_id,
                input,
                input_key,
                accepted_after_model_call_index,
            } = slot.decode()?;
            let order = &self.steered.withdrawn;
            let withdrawal = order.iter().position(|slot| *slot == position);
            let accepted_at = match withdrawal {
                None => {
                    index += 1;
                    index
                }
                Some(withdrawal) => {
                    let later = order[withdrawal..]
                        .iter()
                        .filter(|slot| **slot < position)
                        .count();
                    index + 1 + u32::try_from(later).unwrap_or(u32::MAX)
                }
            };
            let withdrawn = withdrawal.is_some();
            if let Some(id) = &message_id {
                self.steer_receipts.insert(
                    id.clone(),
                    IdentifiedSteerReceipt {
                        input_key: input_key.unwrap_or_else(|| input.key().to_owned()),
                        index: accepted_at,
                        withdrawn,
                    },
                );
            }
            if !withdrawn && index > self.retired_steers {
                self.steers.push_back(SteerState {
                    message_id,
                    input,
                    accepted_after_model_call_index,
                    model_call_index: bound
                        .iter()
                        .find(|(through, _)| index <= *through)
                        .map(|(_, call)| *call),
                });
            }
        }
        self.steered.loaded = true;
        Ok(())
    }

    pub fn cancellation_requires_checkpoint(&self) -> bool {
        self.continuation.is_some()
            || self.retired_model_calls != 0
            || !self.steps.is_empty()
            || !self.steers.is_empty()
    }

    fn stage_unless(&mut self, records: &mut Vec<StoreRecord>, known: &dyn Fn(&str) -> bool) {
        self.input.stage_step_unless(records, known);
        if let Some(value) = &mut self.continuation {
            value.stage_head_unless(records, known);
        }
        match &mut self.status {
            OperationStatus::Completed { checkpoint, output } => {
                checkpoint.stage_unless(records, known);
                output.stage_step_unless(records, known);
            }
            OperationStatus::Failed { checkpoint, .. } => {
                checkpoint.stage_unless(records, known);
            }
            OperationStatus::Cancelled {
                checkpoint: Some(value),
            } => value.stage_unless(records, known),
            _ => {}
        }
        for step in self.steps.values_mut() {
            step.input.stage_step_unless(records, known);
            if let StepStatus::Completed(output) = &mut step.status {
                output.stage_step_unless(records, known);
            }
        }
    }

    fn settle(&mut self, status: OperationStatus) {
        if self.continuation.take().is_some() {
            self.retire_steps();
        }
        self.status = status;
        self.steered = SealedSteers::default();
    }

    fn retire_steps(&mut self) {
        for (id, step) in &self.steps {
            if step.kind == "model_call"
                && matches!(step.status, StepStatus::Completed(_))
                && let Some(index) = id
                    .strip_prefix("model-")
                    .and_then(|id| id.parse::<u32>().ok())
            {
                self.retired_model_calls = self.retired_model_calls.max(index);
            }
        }
        self.steps.clear();
        let consumed = self
            .steers
            .iter()
            .take_while(|steer| {
                steer
                    .model_call_index
                    .is_some_and(|index| index <= self.retired_model_calls)
            })
            .count();

        self.retired_steers += consumed as u32;
        self.steers = self.steers.skip(consumed);
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct SealedReceipts {
    count: u64,
    through: u64,
    #[serde(default)]
    levels: Vec<Vec<EncodedPayload>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    index: Option<SealedIndex>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    spine: Vec<EncodedPayload>,
}

impl SealedReceipts {
    const fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn excludes(&self, operation_id: &str) -> bool {
        self.index
            .as_ref()
            .is_some_and(|index| !index.may_hold(operation_id))
    }
}

/// A sealed receipt page a claimed lookup reads, with the first sealed position it covers and
/// its level (0 for a leaf).
#[derive(Clone, Debug)]
pub struct CoveredPage {
    pub page: EncodedPayload,
    pub first: u64,
    pub level: usize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct SealedIndex {
    filters: Vec<Vec<u8>>,
}

impl SealedIndex {
    const fn capacity(filter: usize) -> u64 {
        (RECEIPT_PAGE as u64) << filter
    }

    fn filter_bytes(filter: usize) -> usize {
        usize::try_from(Self::capacity(filter) * INDEX_BITS_PER_ID / 8)
            .expect("an index filter fits in memory")
    }

    const fn filter_of(position: u64) -> usize {
        (position / RECEIPT_PAGE as u64 + 1).ilog2() as usize
    }

    fn filters_for(count: u64) -> usize {
        count
            .checked_sub(1)
            .map_or(0, |last| Self::filter_of(last) + 1)
    }

    fn matches(&self, count: u64) -> bool {
        self.filters.len() == Self::filters_for(count)
            && self
                .filters
                .iter()
                .enumerate()
                .all(|(filter, bits)| bits.len() == Self::filter_bytes(filter))
    }

    fn probes(operation_id: &str) -> impl Iterator<Item = u64> {
        let hash = nanocode_digest::blake3(operation_id.as_bytes());
        let (start, rest) = hash.as_bytes().split_at(8);
        let start = u64::from_le_bytes(start.try_into().expect("a hash holds 8 bytes"));
        let step = u64::from_le_bytes(rest[..8].try_into().expect("a hash holds 16 bytes")) | 1;
        (0..INDEX_PROBES).map(move |probe| start.wrapping_add(probe.wrapping_mul(step)))
    }

    fn may_hold(&self, operation_id: &str) -> bool {
        self.filters
            .iter()
            .any(|bits| Self::filter_holds(bits, operation_id))
    }

    fn filter_holds(bits: &[u8], operation_id: &str) -> bool {
        let mask = bits.len() as u64 * 8 - 1;
        Self::probes(operation_id).all(|probe| {
            let bit = probe & mask;
            bits[(bit / 8) as usize] & (1 << (bit % 8)) != 0
        })
    }

    /// The first sealed position filter covers: every filter before it holds its capacity.
    const fn filter_start(filter: usize) -> u64 {
        (RECEIPT_PAGE as u64) * ((1 << filter) - 1)
    }

    /// The sealed positions, below count, whose filters may hold this id.
    fn claimed(&self, operation_id: &str, count: u64) -> Vec<std::ops::Range<u64>> {
        self.filters
            .iter()
            .enumerate()
            .filter(|(_, bits)| Self::filter_holds(bits, operation_id))
            .map(|(filter, _)| {
                let start = Self::filter_start(filter);
                start.min(count)..(start + Self::capacity(filter)).min(count)
            })
            .filter(|range| !range.is_empty())
            .collect()
    }

    /// Whether a filter not yet loaded by a claimed lookup may hold this id: None when the
    /// index has more filters than a claimed mask tracks.
    fn claimed_by_unloaded(&self, operation_id: &str, loaded: u64) -> Option<bool> {
        if self.filters.len() > u64::BITS as usize {
            return None;
        }
        Some(self.filters.iter().enumerate().any(|(filter, bits)| {
            loaded & (1 << filter) == 0 && Self::filter_holds(bits, operation_id)
        }))
    }

    /// The filters that may hold this id, as a mask.
    fn claiming(&self, operation_id: &str) -> u64 {
        self.filters
            .iter()
            .enumerate()
            .take(u64::BITS as usize)
            .filter(|(_, bits)| Self::filter_holds(bits, operation_id))
            .fold(0, |mask, (filter, _)| mask | 1 << filter)
    }

    /// Whether the filter of this sealed position may hold this id.
    fn holds_at(&self, operation_id: &str, position: u64) -> bool {
        self.filters
            .get(Self::filter_of(position))
            .is_some_and(|bits| Self::filter_holds(bits, operation_id))
    }

    fn insert_operation(&mut self, operation_id: &str, operation: &OperationState, position: u64) {
        self.insert(operation_id, position);
        for message_id in operation.steer_receipts.keys() {
            self.insert(message_id, position);
        }
    }

    fn insert(&mut self, operation_id: &str, position: u64) {
        let filter = Self::filter_of(position);
        while self.filters.len() <= filter {
            self.filters
                .push(vec![0; Self::filter_bytes(self.filters.len())]);
        }
        let bits = &mut self.filters[filter];
        let mask = bits.len() as u64 * 8 - 1;
        for probe in Self::probes(operation_id) {
            let bit = probe & mask;
            bits[(bit / 8) as usize] |= 1 << (bit % 8);
        }
    }
}

impl serde::Serialize for SealedIndex {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.filters.iter().map(|bits| STANDARD.encode(bits)))
    }
}

impl<'de> serde::Deserialize<'de> for SealedIndex {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let encoded = Vec::<String>::deserialize(deserializer)?;
        let filters = encoded
            .iter()
            .map(|text| STANDARD.decode(text))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(serde::de::Error::custom)?;
        Ok(Self { filters })
    }
}

fn mark_of(id: &str) -> u64 {
    let hash = nanocode_digest::blake3(id.as_bytes());
    u64::from_le_bytes(
        hash.as_bytes()[..8]
            .try_into()
            .expect("a hash holds 8 bytes"),
    )
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Marks(Arc<[u64]>);

impl Marks {
    fn sorted(mut marks: Vec<u64>) -> Self {
        marks.sort_unstable();
        marks.dedup();
        Self(marks.into())
    }

    fn operation(operation_id: &str, operation: &OperationState) -> Self {
        Self::sorted(
            std::iter::once(operation_id)
                .chain(operation.steer_receipts.keys().map(String::as_str))
                .map(mark_of)
                .collect(),
        )
    }

    fn union<'a>(parts: impl IntoIterator<Item = &'a Self>) -> Self {
        Self::sorted(
            parts
                .into_iter()
                .flat_map(|part| part.0.iter().copied())
                .collect(),
        )
    }

    fn holds(&self, mark: u64) -> bool {
        self.0.binary_search(&mark).is_ok()
    }
}

impl serde::Serialize for Marks {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let bytes: Vec<u8> = self.0.iter().flat_map(|mark| mark.to_le_bytes()).collect();
        serializer.serialize_str(&STANDARD.encode(&bytes))
    }
}

impl<'de> serde::Deserialize<'de> for Marks {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let text = std::borrow::Cow::<'_, str>::deserialize(deserializer)?;
        let bytes = STANDARD.decode(&*text).map_err(serde::de::Error::custom)?;
        let (marks, rest) = bytes.as_chunks::<8>();
        if !rest.is_empty() {
            return Err(serde::de::Error::custom(
                "receipt marks hold a partial mark",
            ));
        }
        let marks: Vec<u64> = marks.iter().map(|mark| u64::from_le_bytes(*mark)).collect();
        if !marks.is_sorted_by(|left, right| left < right) {
            return Err(serde::de::Error::custom(
                "receipt marks are not strictly ascending",
            ));
        }
        Ok(Self(marks.into()))
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Entry {
    print: u32,
    node: u32,
}

const ENTRY_BYTES: usize = 2 * size_of::<u32>();

const fn print_of(mark: u64) -> u32 {
    (mark >> u32::BITS) as u32
}

fn range_of(print: u32, partitions: usize) -> usize {
    usize::try_from((u64::from(print) * partitions as u64) >> u32::BITS)
        .expect("a partition index is below the partition count")
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Entries(Arc<[Entry]>);

impl Entries {
    fn holding(&self, print: u32) -> &[Entry] {
        let start = self.0.partition_point(|entry| entry.print < print);
        let end = self.0.partition_point(|entry| entry.print <= print);
        &self.0[start..end]
    }
}

impl serde::Serialize for Entries {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let bytes: Vec<u8> = self
            .0
            .iter()
            .flat_map(|entry| {
                entry
                    .print
                    .to_le_bytes()
                    .into_iter()
                    .chain(entry.node.to_le_bytes())
            })
            .collect();
        serializer.serialize_str(&STANDARD.encode(&bytes))
    }
}

impl<'de> serde::Deserialize<'de> for Entries {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let text = std::borrow::Cow::<'_, str>::deserialize(deserializer)?;
        let bytes = STANDARD.decode(&*text).map_err(serde::de::Error::custom)?;
        let (entries, rest) = bytes.as_chunks::<ENTRY_BYTES>();
        if !rest.is_empty() {
            return Err(serde::de::Error::custom(
                "receipt partition entries hold a partial entry",
            ));
        }
        let entries: Vec<Entry> = entries
            .iter()
            .map(|entry| {
                let (print, node) = entry.split_at(size_of::<u32>());
                Entry {
                    print: u32::from_le_bytes(print.try_into().expect("an entry holds a print")),
                    node: u32::from_le_bytes(node.try_into().expect("an entry holds a node")),
                }
            })
            .collect();
        if !entries.is_sorted() {
            return Err(serde::de::Error::custom(
                "receipt partition entries are not ascending",
            ));
        }
        Ok(Self(entries.into()))
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Prints(Arc<[u32]>);

impl serde::Serialize for Prints {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let bytes: Vec<u8> = self
            .0
            .iter()
            .flat_map(|print| print.to_le_bytes())
            .collect();
        serializer.serialize_str(&STANDARD.encode(&bytes))
    }
}

impl<'de> serde::Deserialize<'de> for Prints {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let text = std::borrow::Cow::<'_, str>::deserialize(deserializer)?;
        let bytes = STANDARD.decode(&*text).map_err(serde::de::Error::custom)?;
        let (prints, rest) = bytes.as_chunks::<{ size_of::<u32>() }>();
        if !rest.is_empty() {
            return Err(serde::de::Error::custom(
                "receipt node prints hold a partial print",
            ));
        }
        let prints: Vec<u32> = prints
            .iter()
            .map(|print| u32::from_le_bytes(*print))
            .collect();
        if !prints.is_sorted_by(|left, right| left < right) {
            return Err(serde::de::Error::custom(
                "receipt node prints are not strictly ascending",
            ));
        }
        Ok(Self(prints.into()))
    }
}

#[derive(Clone, Debug)]
enum Known {
    Marked(Marks),
    Read(Marks, Arc<[String]>),
}

impl Known {
    const fn marks(&self) -> &Marks {
        match self {
            Self::Marked(marks) | Self::Read(marks, _) => marks,
        }
    }
}

#[derive(Clone, Debug)]
enum Part<T> {
    Unread(EncodedPayload),
    Read(EncodedPayload, T),
}

impl<T> Part<T> {
    const fn page(&self) -> &EncodedPayload {
        match self {
            Self::Unread(page) | Self::Read(page, _) => page,
        }
    }

    const fn unread(&self) -> Option<&EncodedPayload> {
        match self {
            Self::Unread(page) => Some(page),
            Self::Read(..) => None,
        }
    }
}

#[derive(Clone, Debug)]
struct Stored {
    directory: EncodedPayload,
    nodes: u64,
    width: u64,
    partitions: Vec<Part<Entries>>,
    lists: Vec<Part<Arc<[EncodedPayload]>>>,
}

impl Stored {
    fn node(&self, entry: Entry) -> std::result::Result<&EncodedPayload, &EncodedPayload> {
        let node = u64::from(entry.node);
        let index = |value: u64| usize::try_from(value).expect("a node index fits in memory");
        match &self.lists[index(node / self.width)] {
            Part::Unread(list) => Err(list),
            Part::Read(_, nodes) => Ok(&nodes[index(node % self.width)]),
        }
    }

    fn absorb(&mut self, level: usize, page: &EncodedPayload) -> Result<bool> {
        let mut matched = false;
        let count = self.partitions.len();
        for (index, part) in self.partitions.iter_mut().enumerate() {
            let Part::Unread(unread) = part else {
                continue;
            };
            if unread.key() != page.key() {
                continue;
            }
            let PartitionPage { entries } = page.decode()?;
            if entries.0.iter().any(|entry| {
                range_of(entry.print, count) != index || u64::from(entry.node) >= self.nodes
            }) {
                return Err(Error::InvalidState(format!(
                    "receipt partition {} of level {level} holds an entry outside its range or nodes",
                    page.key()
                )));
            }
            *part = Part::Read(unread.clone(), entries);
            matched = true;
        }
        for (index, part) in (0u64..).zip(self.lists.iter_mut()) {
            let Part::Unread(unread) = part else {
                continue;
            };
            if unread.key() != page.key() {
                continue;
            }
            let ListPage { pages } = page.decode()?;
            if pages.len() as u64 != self.width.min(self.nodes - index * self.width) {
                return Err(Error::InvalidState(format!(
                    "receipt node list {} of level {level} holds {} nodes where its directory records {}",
                    page.key(),
                    pages.len(),
                    self.nodes
                )));
            }
            *part = Part::Read(unread.clone(), pages.into());
            matched = true;
        }
        Ok(matched)
    }
}

#[derive(Clone, Debug)]
enum NodeLevel {
    Inline {
        directory: EncodedPayload,
        nodes: Vec<EncodedPayload>,
        entries: Vec<Entry>,
    },
    Stored(Stored),
    Merged {
        nodes: Vec<EncodedPayload>,
        entries: Vec<Entry>,
    },
}

impl Default for NodeLevel {
    fn default() -> Self {
        Self::Merged {
            nodes: Vec::new(),
            entries: Vec::new(),
        }
    }
}

impl NodeLevel {
    fn nodes(&self) -> u64 {
        match self {
            Self::Stored(stored) => stored.nodes,
            Self::Merged { nodes, .. } | Self::Inline { nodes, .. } => nodes.len() as u64,
        }
    }

    fn pages(&self) -> Vec<EncodedPayload> {
        match self {
            Self::Stored(stored) => stored
                .lists
                .iter()
                .map(|list| list.page().clone())
                .collect(),
            Self::Merged { nodes, .. } | Self::Inline { nodes, .. } => nodes.clone(),
        }
    }

    const fn directory(&self) -> Option<&EncodedPayload> {
        match self {
            Self::Inline { directory, .. } => Some(directory),
            Self::Stored(stored) => Some(&stored.directory),
            Self::Merged { .. } => None,
        }
    }

    fn unread(&self) -> Vec<EncodedPayload> {
        let Self::Stored(stored) = self else {
            return Vec::new();
        };
        stored
            .partitions
            .iter()
            .filter_map(Part::unread)
            .chain(stored.lists.iter().filter_map(Part::unread))
            .cloned()
            .collect()
    }

    fn lists_node(&self, key: &str) -> bool {
        match self {
            Self::Stored(stored) => stored.lists.iter().any(|list| {
                matches!(list, Part::Read(_, nodes) if nodes.iter().any(|node| node.key() == key))
            }),
            Self::Merged { nodes, .. } | Self::Inline { nodes, .. } => {
                nodes.iter().any(|node| node.key() == key)
            }
        }
    }

    fn reads(&self, print: u32, reads: &mut Vec<EncodedPayload>, held: &mut Vec<EncodedPayload>) {
        let stored = match self {
            Self::Stored(stored) => stored,
            Self::Merged { nodes, entries } | Self::Inline { nodes, entries, .. } => {
                held.extend(
                    entries
                        .iter()
                        .filter(|entry| entry.print == print)
                        .filter_map(|entry| nodes.get(entry.node as usize).cloned()),
                );
                return;
            }
        };
        if stored.partitions.is_empty() {
            return;
        }
        let every = crate::sim::mutated(crate::sim::Mutation::ProbeReadsPartitions);
        let wanted = range_of(print, stored.partitions.len());
        for (index, part) in stored.partitions.iter().enumerate() {
            match part {
                Part::Unread(page) if every || index == wanted => reads.push(page.clone()),
                Part::Read(_, entries) if index == wanted => {
                    for entry in entries.holding(print) {
                        match stored.node(*entry) {
                            Ok(node) => held.push(node.clone()),
                            Err(list) => reads.push(list.clone()),
                        }
                    }
                }
                Part::Unread(_) | Part::Read(..) => {}
            }
        }
    }

    fn merged(self, level: usize) -> Result<(Vec<EncodedPayload>, Vec<Entry>)> {
        let stored = match self {
            Self::Merged { nodes, entries } | Self::Inline { nodes, entries, .. } => {
                return Ok((nodes, entries));
            }
            Self::Stored(stored) => stored,
        };
        let unread = || {
            Error::InvalidState(format!(
                "sealed receipt level {level} is merged before its pages are read"
            ))
        };
        let mut nodes = Vec::new();
        for list in &stored.lists {
            let Part::Read(_, listed) = list else {
                return Err(unread());
            };
            nodes.extend(listed.iter().cloned());
        }
        let mut entries = Vec::new();
        for partition in &stored.partitions {
            let Part::Read(_, held) = partition else {
                return Err(unread());
            };
            entries.extend(held.0.iter().copied());
        }
        Ok((nodes, entries))
    }
}

fn reference_bytes(page: &EncodedPayload) -> Result<usize> {
    Ok(serde_json::to_string(page)
        .map_err(Error::InvalidPayload)?
        .len()
        + 1)
}

fn partition_count(
    entries: &[Entry],
    step: usize,
    lists: usize,
    directory: usize,
) -> Result<usize> {
    let inline = crate::payload::INLINE_BYTES;
    let empty = EncodedPayload::encode(&PartitionPage {
        entries: Entries::default(),
    })?
    .json()?
    .len();
    let chars = |count: usize| {
        nanocode_sys::base64::encoded_length(count * ENTRY_BYTES, true)
            .expect("receipt partition entries fit in memory")
    };
    let fits = |count: &usize| {
        let mut held = vec![0; *count];
        for entry in entries {
            held[range_of(entry.print, *count)] += 1;
        }
        held.into_iter().all(|held| empty + chars(held) < inline)
    };
    let total = chars(entries.len());
    let fewest = ((total / inline).max(1)..=entries.len().max(1))
        .find(fits)
        .ok_or_else(|| {
            Error::InvalidState(format!(
                "{} receipt partition entries share prints past an inline page",
                entries.len()
            ))
        })?;
    let balanced = (total / step).isqrt().max(1);
    let widest = ((inline + 1).saturating_sub(directory) / step).saturating_sub(lists);
    Ok(balanced.min(widest).max(fewest))
}

fn inline_level(
    nodes: &[EncodedPayload],
    entries: &[Entry],
    staged: &mut Vec<StoreRecord>,
) -> Result<Option<EncodedPayload>> {
    let mut held = vec![Vec::new(); nodes.len()];
    for entry in entries {
        held.get_mut(entry.node as usize)
            .ok_or_else(|| {
                Error::InvalidState(format!(
                    "a sealed receipt entry names node {} of {}",
                    entry.node,
                    nodes.len()
                ))
            })?
            .push(entry.print);
    }
    let prints: Vec<Prints> = held
        .into_iter()
        .map(|mut held| {
            held.sort_unstable();
            held.dedup();
            Prints(held.into())
        })
        .collect();
    let printed = prints.iter().map(|prints| prints.0.len()).sum::<usize>() * size_of::<u32>();
    let inline = crate::payload::INLINE_BYTES;
    if crate::sim::mutated(crate::sim::Mutation::PartitionsInline)
        || nanocode_sys::base64::encoded_length(printed, true).is_none_or(|length| length >= inline)
    {
        return Ok(None);
    }
    let mut page = EncodedPayload::encode(&InlineLevelRef {
        pages: nodes,
        prints: &prints,
    })?;
    if page.json()?.len() >= inline {
        return Ok(None);
    }
    page.stage(staged);
    Ok(Some(page.reference()))
}

fn store_level(
    nodes: Vec<EncodedPayload>,
    mut entries: Vec<Entry>,
    staged: &mut Vec<StoreRecord>,
) -> Result<NodeLevel> {
    if let Some(directory) = inline_level(&nodes, &entries, staged)? {
        return Ok(NodeLevel::Inline {
            directory,
            nodes,
            entries,
        });
    }
    let count = nodes.len() as u64;
    let Some(first) = nodes.first() else {
        let mut directory = EncodedPayload::encode(&DirectoryRef {
            nodes: 0,
            width: 0,
            partitions: &[],
            lists: &[],
        })?;
        directory.stage(staged);
        return Ok(NodeLevel::Stored(Stored {
            directory: directory.reference(),
            nodes: 0,
            width: 0,
            partitions: Vec::new(),
            lists: Vec::new(),
        }));
    };
    let step = reference_bytes(first)?;
    let empty = EncodedPayload::encode(&NodePage {
        pages: &[],
        marks: &[],
    })?
    .json()?
    .len();
    let width = (crate::payload::INLINE_BYTES - empty) / step;
    let mut lists = Vec::with_capacity(nodes.len().div_ceil(width));
    for chunk in nodes.chunks(width) {
        let mut list = EncodedPayload::encode(&NodePage {
            pages: chunk,
            marks: &[],
        })?;
        list.stage(staged);
        lists.push(Part::Read(list.reference(), Arc::from(chunk)));
    }
    let directory = EncodedPayload::encode(&DirectoryRef {
        nodes: count,
        width: width as u64,
        partitions: &[],
        lists: &[],
    })?
    .json()?
    .len();
    entries.sort_unstable();
    let partitions = partition_count(&entries, step, lists.len(), directory)?;
    let mut held = vec![Vec::new(); partitions];
    for entry in entries {
        held[range_of(entry.print, partitions)].push(entry);
    }
    let mut parts = Vec::with_capacity(partitions);
    for held in held {
        let entries = Entries(held.into());
        let mut partition = EncodedPayload::encode(&PartitionPage {
            entries: entries.clone(),
        })?;
        partition.stage(staged);
        parts.push(Part::Read(partition.reference(), entries));
    }
    let partition_refs: Vec<_> = parts.iter().map(|part| part.page().clone()).collect();
    let list_refs: Vec<_> = lists.iter().map(|list| list.page().clone()).collect();
    let mut directory = EncodedPayload::encode(&DirectoryRef {
        nodes: count,
        width: width as u64,
        partitions: &partition_refs,
        lists: &list_refs,
    })?;
    directory.stage(staged);
    Ok(NodeLevel::Stored(Stored {
        directory: directory.reference(),
        nodes: count,
        width: width as u64,
        partitions: parts,
        lists,
    }))
}

fn merge_reach(levels: &[NodeLevel], made: usize) -> Result<usize> {
    let mut counts: Vec<u64> = levels.iter().map(NodeLevel::nodes).collect();
    let mut reach = 0;
    for _ in 0..made {
        let mut moved = 1;
        let mut level = 1;
        loop {
            if counts.len() < level {
                counts.push(0);
            }
            counts[level - 1] += moved;
            reach = reach.max(level);
            if counts[level - 1] < level_width(level)? as u64 {
                break;
            }
            moved = std::mem::take(&mut counts[level - 1]);
            level += 1;
        }
    }
    Ok(reach)
}

#[derive(Clone, Debug)]
enum Spine {
    Unread(Vec<EncodedPayload>),
    Read(Vec<EncodedPayload>),
}

impl Default for Spine {
    fn default() -> Self {
        Self::Read(Vec::new())
    }
}

#[derive(Clone, Debug, Default)]
struct Paged {
    spine: Spine,
    known: nanocode_sync::OrdMap<String, Known>,
    levels: Vec<NodeLevel>,
}

impl Paged {
    fn head(&self) -> &[EncodedPayload] {
        match &self.spine {
            Spine::Unread(pages) | Spine::Read(pages) => pages,
        }
    }

    fn marks(&self, page: &EncodedPayload) -> Result<Marks> {
        self.known
            .get(page.key())
            .map(|known| known.marks().clone())
            .ok_or_else(|| {
                Error::InvalidState(format!(
                    "sealed receipt page {} has no marks in memory",
                    page.key()
                ))
            })
    }
}

#[derive(Clone, Debug)]
enum Layout {
    Levels { converts: bool },
    Paged(Paged),
}

impl Layout {
    fn of(paged: bool) -> Self {
        if paged {
            Self::Paged(Paged::default())
        } else {
            Self::Levels { converts: false }
        }
    }

    const fn paged(&self) -> Option<&Paged> {
        match self {
            Self::Paged(paged) => Some(paged),
            Self::Levels { .. } => None,
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SpinePage {
    pages: Vec<EncodedPayload>,
    marks: Vec<Marks>,
}

#[derive(serde::Serialize)]
struct SpinePageRef<'a> {
    pages: &'a [EncodedPayload],
    marks: &'a [Marks],
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum LevelPage {
    Inline(InlineLevel),
    Partitioned(Directory),
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct InlineLevel {
    pages: Vec<EncodedPayload>,
    prints: Vec<Prints>,
}

#[derive(serde::Serialize)]
struct InlineLevelRef<'a> {
    pages: &'a [EncodedPayload],
    prints: &'a [Prints],
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Directory {
    nodes: u64,
    width: u64,
    partitions: Vec<EncodedPayload>,
    lists: Vec<EncodedPayload>,
}

#[derive(serde::Serialize)]
struct DirectoryRef<'a> {
    nodes: u64,
    width: u64,
    partitions: &'a [EncodedPayload],
    lists: &'a [EncodedPayload],
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct PartitionPage {
    entries: Entries,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ListPage {
    pages: Vec<EncodedPayload>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptPage {
    #[serde(default)]
    operations: BTreeMap<String, OperationState>,
    #[serde(default)]
    pages: Vec<EncodedPayload>,
    #[serde(default)]
    marks: Vec<Marks>,
}

#[derive(serde::Serialize)]
struct LeafPage<'a> {
    operations: PageOperations<'a>,
}

#[derive(serde::Serialize)]
struct NodePage<'a> {
    pages: &'a [EncodedPayload],
    #[serde(skip_serializing_if = "<[Marks]>::is_empty")]
    marks: &'a [Marks],
}

#[derive(serde::Serialize)]
struct HeldPage<'a> {
    operations: &'a BTreeMap<&'a str, &'a OperationState>,
}

fn held_page(
    staged: &mut Vec<StoreRecord>,
    paged: &mut Paged,
    leaves: &[EncodedPayload],
    operations: &BTreeMap<&str, &OperationState>,
    marks: &[Marks],
) -> Result<(EncodedPayload, Vec<Entry>)> {
    let mut node = if crate::sim::mutated(crate::sim::Mutation::NodeListsLeaves) {
        EncodedPayload::encode(&NodePage {
            pages: leaves,
            marks,
        })?
    } else {
        EncodedPayload::encode(&HeldPage { operations })?
    };
    node.stage(staged);
    let union = Marks::union(marks);
    let entries = union
        .0
        .iter()
        .map(|mark| Entry {
            print: print_of(*mark),
            node: 0,
        })
        .collect();
    paged.known.insert(
        node.key().to_owned(),
        Known::Read(
            union,
            operations.keys().map(|id| (*id).to_owned()).collect(),
        ),
    );
    Ok((node.reference(), entries))
}

struct PageOperations<'a> {
    ids: &'a [String],
    operations: &'a BTreeMap<String, Box<OperationState>>,
}

impl serde::Serialize for PageOperations<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_map(
            self.ids
                .iter()
                .filter_map(|id| Some((id, self.operations.get(id)?))),
        )
    }
}

#[derive(Clone, Debug, Default)]
struct Archive {
    operations: nanocode_sync::OrdMap<String, OperationState>,
    first: Option<(u64, String)>,
}

impl Archive {
    fn insert(&mut self, operation_id: String, operation: OperationState) {
        if self
            .first
            .as_ref()
            .is_none_or(|(order, _)| operation.accepted_order < *order)
        {
            self.first = Some((operation.accepted_order, operation_id.clone()));
        }
        self.operations.insert(operation_id, operation);
    }
}

#[derive(Clone, Copy)]
pub struct Operations<'a> {
    head: &'a BTreeMap<String, Box<OperationState>>,
    archive: &'a Archive,
}

impl<'a> Operations<'a> {
    pub fn iter(self) -> impl Iterator<Item = (&'a String, &'a OperationState)> + 'a {
        self.archive.operations.iter().chain(
            self.head
                .iter()
                .map(|(operation_id, operation)| (operation_id, &**operation)),
        )
    }

    pub fn values(self) -> impl Iterator<Item = &'a OperationState> + 'a {
        self.iter().map(|(_, operation)| operation)
    }

    pub fn keys(self) -> impl Iterator<Item = &'a String> + 'a {
        self.iter().map(|(operation_id, _)| operation_id)
    }

    #[must_use]
    pub fn len(self) -> usize {
        self.head.len() + self.archive.operations.len()
    }

    #[must_use]
    pub fn is_empty(self) -> bool {
        self.head.is_empty() && self.archive.operations.is_empty()
    }

    #[must_use]
    pub fn get(self, operation_id: &str) -> Option<&'a OperationState> {
        self.head
            .get(operation_id)
            .map(|operation| &**operation)
            .or_else(|| self.archive.operations.get(operation_id))
    }

    #[must_use]
    pub fn first_accepted(self) -> Option<(&'a String, &'a OperationState)> {
        if let Some((_, operation_id)) = &self.archive.first {
            return self.archive.operations.get_key_value(operation_id);
        }
        self.head
            .iter()
            .map(|(operation_id, operation)| (operation_id, &**operation))
            .min_by_key(|(_, operation)| operation.accepted_order)
    }
}

pub enum FirstReceipt {
    Operation(String, OperationState),
    Page(EncodedPayload),
}

#[derive(Debug)]
pub struct SteerScan {
    index: SealedIndex,
    operations: u64,
    pending: Vec<EncodedPayload>,
    through: u64,
}

impl SteerScan {
    #[must_use]
    pub fn next_pages(&mut self) -> Vec<EncodedPayload> {
        let start = self.pending.len().saturating_sub(RECEIPT_PAGE);
        let pages = self.pending.split_off(start);
        assert!(
            pages.len() <= RECEIPT_PAGE,
            "a steer scan reads at most one receipt page of pages at once"
        );
        pages
    }

    pub fn absorb(&mut self, pages: &[EncodedPayload]) -> Result<()> {
        assert!(
            pages.len() <= RECEIPT_PAGE,
            "a steer scan absorbs the pages it asked for"
        );
        for page in pages {
            let (operations, children) = JournalState::receipt_page(page)?;
            self.pending.extend(children.into_iter().rev());
            for (operation_id, operation) in &operations {
                validate_operation(operation_id, operation, self.through)?;
                if !operation.status.is_terminal() {
                    return Err(Error::InvalidState(format!(
                        "sealed receipt page {} holds unfinished operation `{operation_id}`",
                        page.key()
                    )));
                }
                self.index
                    .insert_operation(operation_id, operation, self.operations);
                self.operations += 1;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct JournalState {
    revision: u64,
    operations: BTreeMap<String, Box<OperationState>>,
    archive: Arc<Archive>,
    latest_checkpoint: Option<(u64, EncodedPayload)>,
    sealed: SealedReceipts,
    unloaded: u64,
    resident: u64,
    /// The sealed index filters whose positions a claimed lookup loaded: an id they alone
    /// claim is not among the unloaded receipts.
    claimed_filters: u64,
    staged: Vec<StoreRecord>,
    sealing: Vec<OperationState>,
    inline_steers: bool,
    unindexed: bool,
    steers_indexed: bool,
    steers_unlabeled: bool,
    layout: Layout,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct DurableCheckpoint {
    format: u8,
    operations: BTreeMap<String, Box<OperationState>>,
    latest_checkpoint: Option<EncodedPayload>,
    #[serde(default, skip_serializing_if = "SealedReceipts::is_empty")]
    sealed: SealedReceipts,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
#[serde(bound(deserialize = "R: serde::Deserialize<'de>"))]
pub struct RetainedCheckpoint<R> {
    pub nanocode_durable_state: DurableCheckpoint,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nanocode_session: Option<R>,
}

struct WireOperations<'a>(&'a BTreeMap<String, Box<OperationState>>);

impl serde::Serialize for WireOperations<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(id, operation)| (id, operation.wire())))
    }
}

fn seal_page(
    levels: &mut Vec<Vec<EncodedPayload>>,
    staged: &mut Vec<StoreRecord>,
    mut page: EncodedPayload,
) -> Result<()> {
    let mut level = 0;
    loop {
        page.stage(staged);
        if levels.len() == level {
            levels.push(Vec::new());
        }
        let entries = &mut levels[level];
        entries.push(page.reference());
        if entries.len() < RECEIPT_PAGE {
            return Ok(());
        }
        let pages = std::mem::take(entries);
        page = EncodedPayload::encode(&NodePage {
            pages: &pages,
            marks: &[],
        })?;
        level += 1;
    }
}

fn level_width(level: usize) -> Result<usize> {
    u32::try_from(level)
        .ok()
        .and_then(|level| RECEIPT_PAGE.checked_pow(level))
        .ok_or_else(|| {
            Error::InvalidState(format!(
                "sealed receipt level {level} is deeper than a count reaches"
            ))
        })
}

fn seal_marked_page(
    levels: &mut Vec<Vec<EncodedPayload>>,
    staged: &mut Vec<StoreRecord>,
    paged: &mut Paged,
    operations: Operations<'_>,
    mut page: EncodedPayload,
    leaf: (Marks, Arc<[String]>),
) -> Result<usize> {
    page.stage(staged);
    paged
        .known
        .insert(page.key().to_owned(), Known::Read(leaf.0, leaf.1));
    if levels.is_empty() {
        levels.push(Vec::new());
    }
    levels[0].push(page.reference());
    if levels[0].len() < RECEIPT_PAGE {
        return Ok(0);
    }
    let leaves = std::mem::take(&mut levels[0]);
    let mut marks = Vec::with_capacity(leaves.len());
    let mut held_ids = Vec::with_capacity(leaves.len());
    for leaf in &leaves {
        let Some(Known::Read(leaf_marks, ids)) = paged.known.get(leaf.key()) else {
            return Err(Error::InvalidState(format!(
                "sealed receipt page {} is merged before it is read",
                leaf.key()
            )));
        };
        marks.push(leaf_marks.clone());
        held_ids.push(Arc::clone(ids));
    }
    let mut held = BTreeMap::new();
    for (leaf, ids) in leaves.iter().zip(&held_ids) {
        for id in ids.iter() {
            let operation = operations.get(id).ok_or_else(|| {
                Error::InvalidState(format!(
                    "sealed operation `{id}` of receipt page {} is not in memory",
                    leaf.key()
                ))
            })?;
            held.insert(id.as_str(), operation);
        }
    }
    let (node, mut entries) = held_page(staged, paged, &leaves, &held, &marks)?;
    let mut nodes = vec![node];
    let mut level = 1;
    loop {
        if paged.levels.len() < level {
            paged.levels.push(NodeLevel::default());
        }
        let slot = &mut paged.levels[level - 1];
        let (mut held_nodes, mut held_entries) = std::mem::take(slot).merged(level)?;
        let offset = u32::try_from(held_nodes.len()).map_err(|_| {
            Error::InvalidState(format!(
                "sealed receipt level {level} holds more nodes than an entry indexes"
            ))
        })?;
        for entry in entries {
            let node = entry.node.checked_add(offset).ok_or_else(|| {
                Error::InvalidState(format!(
                    "sealed receipt level {level} holds more nodes than an entry indexes"
                ))
            })?;
            held_entries.push(Entry {
                print: entry.print,
                node,
            });
        }
        held_nodes.append(&mut nodes);
        if held_nodes.len() < level_width(level)? {
            *slot = NodeLevel::Merged {
                nodes: held_nodes,
                entries: held_entries,
            };
            return Ok(level);
        }
        nodes = held_nodes;
        entries = held_entries;
        level += 1;
    }
}

#[derive(serde::Serialize)]
struct PagedReceiptsRef<'a> {
    count: u64,
    through: u64,
    #[serde(skip_serializing_if = "<[Vec<EncodedPayload>]>::is_empty")]
    levels: &'a [Vec<EncodedPayload>],
    spine: &'a [EncodedPayload],
}

#[derive(serde::Serialize)]
#[serde(untagged)]
enum SealedRef<'a> {
    Levels(&'a SealedReceipts),
    Paged(PagedReceiptsRef<'a>),
}

#[derive(serde::Serialize)]
struct DurableCheckpointRef<'a> {
    format: u8,
    operations: WireOperations<'a>,
    latest_checkpoint: Option<&'a EncodedPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sealed: Option<SealedRef<'a>>,
}

#[derive(serde::Serialize)]
struct RetainedCheckpointRef<'a, R> {
    nanocode_durable_state: DurableCheckpointRef<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    nanocode_session: Option<&'a R>,
}

impl Default for JournalState {
    fn default() -> Self {
        Self {
            revision: 0,
            operations: BTreeMap::new(),
            archive: Arc::default(),
            latest_checkpoint: None,
            sealed: SealedReceipts::default(),
            unloaded: 0,
            resident: 0,
            claimed_filters: 0,
            staged: Vec::new(),
            sealing: Vec::new(),
            inline_steers: false,
            unindexed: false,
            steers_indexed: false,
            steers_unlabeled: Self::writable_format() < STEER_INDEX_STATE_FORMAT,
            layout: Layout::of(Self::writable_format() >= PAGED_STATE_FORMAT),
        }
    }
}

impl JournalState {
    pub const NEWEST_FORMAT: u8 = PAGED_STATE_FORMAT;
    pub const CONVERSION_WRITE_BYTES: usize = RECEIPT_PAGE * crate::payload::INLINE_BYTES;

    #[must_use]
    pub fn state_formats() -> Vec<(u8, Option<&'static str>)> {
        let formats = STATE_RELEASES.to_vec();
        assert_eq!(
            formats.last().map(|(format, _)| *format),
            Some(Self::NEWEST_FORMAT)
        );
        assert!(formats.is_sorted_by_key(|(format, _)| *format));
        formats
    }

    #[must_use]
    pub fn writable_format() -> u8 {
        if crate::sim::mutated(crate::sim::Mutation::StateFormatUnreleasedDefault)
            || crate::sim::state_formats_released()
        {
            return Self::NEWEST_FORMAT;
        }
        let released = STATE_RELEASES
            .iter()
            .any(|(format, release)| *format == DEFAULT_STATE_FORMAT && release.is_some());
        assert!(released, "a release reads the default state format");
        assert!(
            DEFAULT_STATE_FORMAT <= Self::NEWEST_FORMAT,
            "the default state format is registered"
        );
        DEFAULT_STATE_FORMAT
    }

    pub fn write_format(&mut self, format: u8) -> Result<()> {
        if !(RECEIPT_STATE_FORMAT..=PAGED_STATE_FORMAT).contains(&format) {
            return Err(Error::InvalidState(format!(
                "state format {format} is not one this build writes ({RECEIPT_STATE_FORMAT} to {PAGED_STATE_FORMAT})"
            )));
        }
        let writable = Self::writable_format();
        if format > writable {
            return Err(Error::InvalidState(format!(
                "state format {format} is newer than the default state format {writable}, which formats.txt records as deployed"
            )));
        }
        let paged = format >= PAGED_STATE_FORMAT;
        if matches!(self.layout, Layout::Paged(_)) && !paged && !self.sealed.is_empty() {
            return Err(Error::InvalidState(format!(
                "state format {format} cannot hold the receipt spine this state was written with"
            )));
        }
        if self.sealed.is_empty() {
            self.layout = Layout::of(paged);
        } else if let Layout::Levels { converts } = &mut self.layout {
            *converts = paged;
        }
        self.inline_steers = format < STEER_STATE_FORMAT;
        self.unindexed = format < INDEX_STATE_FORMAT;
        self.steers_unlabeled = format < STEER_INDEX_STATE_FORMAT;
        if self.unindexed {
            self.sealed.index = None;
        }
        Ok(())
    }

    pub fn stage_records(&mut self) -> Vec<crate::StoreRecord> {
        self.stage_records_unless(&|_| false)
    }

    pub fn stage_records_unless(
        &mut self,
        known: &dyn Fn(&str) -> bool,
    ) -> Vec<crate::StoreRecord> {
        let mut records: Vec<_> = self
            .staged
            .drain(..)
            .filter(|record| !known(&record.key))
            .collect();
        for mut operation in std::mem::take(&mut self.sealing) {
            operation.stage_unless(&mut records, known);
        }
        for operation in self.operations.values_mut() {
            operation.stage_unless(&mut records, known);
        }
        if let Some((_, value)) = &mut self.latest_checkpoint {
            value.stage_unless(&mut records, known);
        }
        records.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        records.dedup_by(|a, b| a.key == b.key);
        records
    }

    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    #[must_use]
    pub fn operations(&self) -> Operations<'_> {
        Operations {
            head: &self.operations,
            archive: &self.archive,
        }
    }

    #[must_use]
    pub const fn receipts_loaded(&self) -> bool {
        self.unloaded == 0
    }

    #[must_use]
    pub const fn receipts_indexed(&self) -> bool {
        self.unloaded == 0 || matches!(self.layout, Layout::Paged(_)) || self.sealed.index.is_some()
    }

    #[must_use]
    pub const fn receipts_paged(&self) -> bool {
        matches!(self.layout, Layout::Paged(_))
    }

    #[must_use]
    pub fn receipts_exclude(&self, operation_id: &str) -> bool {
        self.unloaded == 0
            || match self.layout {
                Layout::Paged(_) => self.receipt_reads(operation_id).is_empty(),
                Layout::Levels { .. } => {
                    self.sealed.excludes(operation_id)
                        || self.sealed.index.as_ref().is_some_and(|index| {
                            index.claimed_by_unloaded(operation_id, self.claimed_filters)
                                == Some(false)
                        })
                }
            }
    }

    #[must_use]
    pub fn receipts_exclude_steer(&self, message_id: &str) -> bool {
        self.unloaded == 0
            || match self.layout {
                Layout::Paged(_) => self.receipt_reads(message_id).is_empty(),
                Layout::Levels { .. } => self.steers_indexed && self.sealed.excludes(message_id),
            }
    }

    #[must_use]
    pub fn unread_receipt_spine(&self) -> Option<Vec<EncodedPayload>> {
        match &self.layout.paged()?.spine {
            Spine::Unread(pages) => Some(pages.clone()),
            Spine::Read(_) => None,
        }
    }

    #[must_use]
    pub fn receipt_reads(&self, id: &str) -> Vec<EncodedPayload> {
        let Some(paged) = self.layout.paged() else {
            return Vec::new();
        };
        if self.unloaded == 0 {
            return Vec::new();
        }
        if let Spine::Unread(pages) = &paged.spine {
            return pages.clone();
        }
        let mark = mark_of(id);
        let mut reads = Vec::new();
        let mut held = Vec::new();
        for level in &paged.levels {
            level.reads(print_of(mark), &mut reads, &mut held);
        }
        held.retain(|node| !matches!(paged.known.get(node.key()), Some(Known::Read(..))));
        let leaves = self.sealed.levels.first().map_or(&[][..], Vec::as_slice);
        held.extend(
            leaves
                .iter()
                .filter(|leaf| {
                    matches!(paged.known.get(leaf.key()), Some(Known::Marked(marks)) if marks.holds(mark))
                })
                .cloned(),
        );
        let skipped = usize::from(crate::sim::mutated(crate::sim::Mutation::ProbeSkipsNode));
        reads.extend(held.into_iter().skip(skipped));
        let mut seen = BTreeSet::new();
        reads.retain(|page| seen.insert(page.key().to_owned()));
        reads
    }

    fn paged_mut(&mut self) -> Result<&mut Paged> {
        match &mut self.layout {
            Layout::Paged(paged) => Ok(paged),
            Layout::Levels { .. } => Err(Error::InvalidState(
                "receipt pages are read only for a paged state".to_owned(),
            )),
        }
    }

    pub fn absorb_receipt_reads(&mut self, pages: Vec<EncodedPayload>) -> Result<()> {
        if self.unread_receipt_spine().is_some() {
            return self.absorb_receipt_spine(pages);
        }
        for page in pages {
            let paged = self.paged_mut()?;
            let mut matched = false;
            for (level, held) in (1..).zip(paged.levels.iter_mut()) {
                if let NodeLevel::Stored(stored) = held {
                    matched |= stored.absorb(level, &page)?;
                }
            }
            if matched {
                continue;
            }
            let expected = match paged.known.get(page.key()) {
                Some(Known::Marked(marks)) => Some(marks.clone()),
                Some(Known::Read(..)) => continue,
                None if paged
                    .levels
                    .iter()
                    .any(|level| level.lists_node(page.key())) =>
                {
                    None
                }
                None => {
                    return Err(Error::InvalidState(format!(
                        "sealed receipt page {} is not one the receipt spine reaches",
                        page.key()
                    )));
                }
            };
            let width = if expected.is_some() { 1 } else { RECEIPT_PAGE };
            let ReceiptPage {
                operations,
                pages,
                marks,
            } = page.decode()?;
            if pages.is_empty() && marks.is_empty() && operations.len() == width * RECEIPT_LEAF {
                let held = Marks::union(
                    &operations
                        .iter()
                        .map(|(operation_id, operation)| Marks::operation(operation_id, operation))
                        .collect::<Vec<_>>(),
                );
                if expected.is_some_and(|expected| expected != held) {
                    return Err(Error::InvalidState(format!(
                        "sealed receipt page {} holds operations its marks do not record",
                        page.key()
                    )));
                }
                let ids: Arc<[String]> = operations.keys().cloned().collect();
                for (operation_id, operation) in operations {
                    validate_operation(&operation_id, &operation, self.sealed.through)?;
                    if !operation.status.is_terminal() {
                        return Err(Error::InvalidState(format!(
                            "sealed receipt page {} holds unfinished operation `{operation_id}`",
                            page.key()
                        )));
                    }
                    if self.archive.operations.contains_key(&operation_id) {
                        continue;
                    }
                    if self.operations.contains_key(&operation_id) {
                        return Err(Error::InvalidState(format!(
                            "sealed operation `{operation_id}` appears more than once"
                        )));
                    }
                    self.unloaded = self.unloaded.checked_sub(1).ok_or_else(|| {
                        Error::InvalidState(format!(
                            "sealed receipt page {} holds more operations than its head records",
                            page.key()
                        ))
                    })?;
                    self.resident += 1;
                    Arc::make_mut(&mut self.archive).insert(operation_id, operation);
                }
                self.paged_mut()?
                    .known
                    .insert(page.key().to_owned(), Known::Read(held, ids));
            } else if crate::sim::mutated(crate::sim::Mutation::NodeListsLeaves)
                && expected.is_none()
                && operations.is_empty()
                && pages.len() == width
                && marks.len() == pages.len()
            {
                let paged = self.paged_mut()?;
                for (leaf, marks) in pages.iter().zip(&marks) {
                    if !paged.known.contains_key(leaf.key()) {
                        paged
                            .known
                            .insert(leaf.key().to_owned(), Known::Marked(marks.clone()));
                    }
                }
                paged.known.insert(
                    page.key().to_owned(),
                    Known::Read(Marks::union(&marks), Arc::default()),
                );
            } else {
                return Err(Error::InvalidState(format!(
                    "sealed receipt page {} must hold the {} receipts its spine records",
                    page.key(),
                    width * RECEIPT_LEAF
                )));
            }
        }
        Ok(())
    }

    fn absorb_receipt_spine(&mut self, pages: Vec<EncodedPayload>) -> Result<()> {
        let Layout::Paged(paged) = &mut self.layout else {
            return Err(Error::InvalidState(
                "a receipt spine is read only for a paged state".to_owned(),
            ));
        };
        let Spine::Unread(spine) = &paged.spine else {
            return Err(Error::InvalidState(
                "the receipt spine is already read".to_owned(),
            ));
        };
        if pages.len() != spine.len()
            || pages
                .iter()
                .zip(spine)
                .any(|(page, expected)| page.key() != expected.key())
        {
            return Err(Error::InvalidState(
                "the receipt spine read does not match its head".to_owned(),
            ));
        }
        let spine = spine.clone();
        let Some((first, directories)) = pages.split_first() else {
            return Err(Error::InvalidState(
                "the receipt spine has no level".to_owned(),
            ));
        };
        let SpinePage {
            pages: leaves,
            marks,
        } = first.decode()?;
        if leaves.len() != marks.len() || leaves.len() >= RECEIPT_PAGE {
            return Err(Error::InvalidState(format!(
                "receipt spine page {} must mark fewer than {RECEIPT_PAGE} leaves",
                first.key()
            )));
        }
        let mut held = Some((leaves.len() * RECEIPT_LEAF) as u64);
        for (leaf, marks) in leaves.iter().zip(marks) {
            if !paged.known.contains_key(leaf.key()) {
                paged
                    .known
                    .insert(leaf.key().to_owned(), Known::Marked(marks));
            }
        }
        let mut levels = Vec::with_capacity(directories.len());
        for (level, page) in (1..).zip(directories) {
            let (shaped, read) = match page.decode()? {
                LevelPage::Inline(InlineLevel { pages, prints }) => {
                    let mut entries = Vec::new();
                    for (node, prints) in prints.iter().enumerate() {
                        let node = u32::try_from(node).map_err(|_| {
                            Error::InvalidState(format!(
                                "sealed receipt level {level} holds more nodes than an entry indexes"
                            ))
                        })?;
                        entries.extend(prints.0.iter().map(|print| Entry {
                            print: *print,
                            node,
                        }));
                    }
                    (
                        pages.len() == prints.len(),
                        NodeLevel::Inline {
                            directory: page.reference(),
                            nodes: pages,
                            entries,
                        },
                    )
                }
                LevelPage::Partitioned(Directory {
                    nodes,
                    width,
                    partitions,
                    lists,
                }) => (
                    if nodes == 0 {
                        width == 0 && partitions.is_empty() && lists.is_empty()
                    } else {
                        width != 0
                            && !partitions.is_empty()
                            && lists.len() as u64 == nodes.div_ceil(width)
                    },
                    NodeLevel::Stored(Stored {
                        directory: page.reference(),
                        nodes,
                        width,
                        partitions: partitions.into_iter().map(Part::Unread).collect(),
                        lists: lists.into_iter().map(Part::Unread).collect(),
                    }),
                ),
            };
            let nodes = read.nodes();
            let group = level_width(level - 1)? as u64;
            if !shaped || !nodes.is_multiple_of(group) || nodes / group >= RECEIPT_PAGE as u64 {
                return Err(Error::InvalidState(format!(
                    "receipt directory {} must list fewer than {RECEIPT_PAGE} groups of {group} nodes in its partitions and lists",
                    page.key()
                )));
            }
            held = held.and_then(|held| {
                held.checked_add(nodes.checked_mul((RECEIPT_PAGE * RECEIPT_LEAF) as u64)?)
            });
            levels.push(read);
        }
        let top = levels.last().map_or(leaves.len() as u64, NodeLevel::nodes);
        if held != Some(self.sealed.count) || top == 0 {
            return Err(Error::InvalidState(format!(
                "the receipt spine holds {held:?} operations where its head records {}",
                self.sealed.count
            )));
        }
        paged.spine = Spine::Read(spine);
        self.sealed.levels = std::iter::once(leaves)
            .chain(levels.iter().map(NodeLevel::pages))
            .collect();
        paged.levels = levels;
        Ok(())
    }

    pub async fn read_receipt_spine(
        &mut self,
        store: &mut dyn crate::StateStore,
        state_id: &str,
        read: &mut std::collections::HashSet<String>,
    ) -> Result<u64> {
        let Some(spine) = self.unread_receipt_spine() else {
            return Ok(0);
        };
        let loaded = if crate::sim::mutated(crate::sim::Mutation::SpineOneByOne) {
            let mut loaded = Vec::with_capacity(spine.len());
            for page in &spine {
                loaded.push(page.load_noting(store, state_id, read).await?);
            }
            loaded
        } else {
            EncodedPayload::load_many_noting(&spine, store, state_id, read).await?
        };
        self.absorb_receipt_spine(loaded)?;
        Ok(spine.len() as u64)
    }

    pub async fn probe_receipts(
        &mut self,
        store: &mut dyn crate::StateStore,
        state_id: &str,
        read: &mut std::collections::HashSet<String>,
        id: &str,
    ) -> Result<u64> {
        let mut probed = self.read_receipt_spine(store, state_id, read).await?;
        loop {
            let pages = self.receipt_reads(id);
            if pages.is_empty() {
                return Ok(probed);
            }
            probed += pages.len() as u64;
            let loaded = EncodedPayload::load_many_noting(&pages, store, state_id, read).await?;
            self.absorb_receipt_reads(loaded)?;
        }
    }

    pub async fn prepare_seal(
        &mut self,
        store: &mut dyn crate::StateStore,
        state_id: &str,
        read: &mut std::collections::HashSet<String>,
    ) -> Result<()> {
        self.convert_receipts(store, state_id, read).await?;
        self.read_receipt_spine(store, state_id, read).await?;
        self.read_merged_leaves(store, state_id, read).await
    }

    async fn read_merged_leaves(
        &mut self,
        store: &mut dyn crate::StateStore,
        state_id: &str,
        read: &mut std::collections::HashSet<String>,
    ) -> Result<()> {
        let Some(paged) = self.layout.paged() else {
            return Ok(());
        };
        let leaves = self.sealed.levels.first().map_or(&[][..], Vec::as_slice);
        let made = (leaves.len() + self.sealable().len() / RECEIPT_LEAF) / RECEIPT_PAGE;
        if made == 0 {
            return Ok(());
        }
        let reach = merge_reach(&paged.levels, made)?;
        let mut unread: Vec<_> = leaves
            .iter()
            .filter(|leaf| !matches!(paged.known.get(leaf.key()), Some(Known::Read(..))))
            .cloned()
            .collect();
        for level in paged.levels.iter().take(reach) {
            unread.extend(level.unread());
        }
        let loaded = EncodedPayload::load_many_noting(&unread, store, state_id, read).await?;
        self.absorb_receipt_reads(loaded)
    }

    fn sealable(&self) -> Vec<String> {
        let mut head = self
            .operations
            .iter()
            .map(|(id, operation)| (id.as_str(), &**operation))
            .collect::<Vec<_>>();
        sort_accepted(&mut head);
        let settled = head
            .iter()
            .take_while(|(_, operation)| operation.status.is_terminal())
            .count();
        head[..settled / RECEIPT_LEAF * RECEIPT_LEAF]
            .iter()
            .map(|(id, _)| (*id).to_owned())
            .collect()
    }

    pub async fn convert_receipts(
        &mut self,
        store: &mut dyn crate::StateStore,
        state_id: &str,
        read: &mut std::collections::HashSet<String>,
    ) -> Result<bool> {
        let repeats = crate::sim::mutated(crate::sim::Mutation::ConversionRepeats);
        let converts = match &self.layout {
            Layout::Levels { converts } => *converts,
            Layout::Paged(paged) => repeats && matches!(paged.spine, Spine::Read(_)),
        };
        if !converts || self.sealed.is_empty() {
            return Ok(false);
        }
        let from = self.staged.len();
        let mut frontiers = self.sealed.levels.clone();
        let mut leaves = std::collections::HashMap::new();
        loop {
            let mut pending = Vec::new();
            let mut seen = BTreeSet::new();
            for page in frontiers.iter().flatten() {
                if !leaves.contains_key(page.key()) && seen.insert(page.key().to_owned()) {
                    pending.push(page.clone());
                }
            }
            if pending.is_empty() {
                break;
            }
            let loaded = EncodedPayload::load_many_noting(&pending, store, state_id, read).await?;
            let mut children = std::collections::HashMap::new();
            for page in loaded {
                let ReceiptPage {
                    operations, pages, ..
                } = page.decode()?;
                if operations.is_empty() == pages.is_empty() {
                    return Err(Error::InvalidState(format!(
                        "sealed receipt page {} must hold either receipts or pages",
                        page.key()
                    )));
                }
                if pages.is_empty() {
                    leaves.insert(page.key().to_owned(), (page, operations));
                } else {
                    children.insert(page.key().to_owned(), pages);
                }
            }
            for frontier in &mut frontiers {
                *frontier = frontier
                    .drain(..)
                    .flat_map(|page| {
                        children
                            .get(page.key())
                            .cloned()
                            .unwrap_or_else(|| vec![page])
                    })
                    .collect();
            }
        }
        let mut dropped = crate::sim::mutated(crate::sim::Mutation::ConversionDropsId);
        let mut paged = Paged::default();
        let mut leaves_level = Vec::new();
        let mut contents = Vec::new();
        let mut held = 0u64;
        for (level, frontier) in frontiers.into_iter().enumerate() {
            let width = level_width(level)?;
            if !frontier.len().is_multiple_of(width) || frontier.len() / width >= RECEIPT_PAGE {
                return Err(Error::InvalidState(format!(
                    "sealed receipt level {level} holds {} receipt pages, not fewer than {RECEIPT_PAGE} groups of {width}",
                    frontier.len()
                )));
            }
            let mut list = Vec::with_capacity(frontier.len());
            for leaf in frontier {
                let (content, operations) = leaves.get(leaf.key()).ok_or_else(|| {
                    Error::InvalidState(format!("sealed receipt page {} was not read", leaf.key()))
                })?;
                held += operations.len() as u64;
                let marks = if std::mem::take(&mut dropped) {
                    Marks::default()
                } else {
                    Marks::union(
                        &operations
                            .iter()
                            .map(|(operation_id, operation)| {
                                Marks::operation(operation_id, operation)
                            })
                            .collect::<Vec<_>>(),
                    )
                };
                if level == 0 {
                    paged.known.insert(
                        leaf.key().to_owned(),
                        Known::Read(marks.clone(), operations.keys().cloned().collect()),
                    );
                }
                list.push((leaf.reference(), marks, operations));
                contents.push(content.clone());
            }
            if level == 0 {
                leaves_level = list.into_iter().map(|(leaf, ..)| leaf).collect();
                continue;
            }
            let mut nodes = Vec::with_capacity(list.len() / RECEIPT_PAGE);
            let mut entries = Vec::new();
            for group in list.chunks(RECEIPT_PAGE) {
                let pages: Vec<_> = group.iter().map(|(leaf, ..)| leaf.clone()).collect();
                let marks: Vec<_> = group.iter().map(|(_, marks, _)| marks.clone()).collect();
                let held = group
                    .iter()
                    .flat_map(|(.., operations)| operations.iter())
                    .map(|(operation_id, operation)| (operation_id.as_str(), operation))
                    .collect();
                let (node, held) = held_page(&mut self.staged, &mut paged, &pages, &held, &marks)?;
                let index = u32::try_from(nodes.len()).map_err(|_| {
                    Error::InvalidState(format!(
                        "sealed receipt level {level} holds more nodes than an entry indexes"
                    ))
                })?;
                entries.extend(held.into_iter().map(|entry| Entry {
                    print: entry.print,
                    node: index,
                }));
                nodes.push(node);
            }
            paged.levels.push(NodeLevel::Merged { nodes, entries });
        }
        if held != self.sealed.count {
            return Err(Error::InvalidState(format!(
                "sealed receipt pages hold {held} operations where the head records {}",
                self.sealed.count
            )));
        }
        if self.unloaded != 0 {
            self.absorb_receipt_pages(contents)?;
        }
        self.sealed.levels = vec![leaves_level];
        self.sealed.index = None;
        self.steers_indexed = true;
        self.layout = Layout::Paged(paged);
        self.write_spine()?;
        self.put_converted(store, state_id, read, from).await?;
        Ok(true)
    }

    async fn put_converted(
        &mut self,
        store: &mut dyn crate::StateStore,
        state_id: &str,
        read: &mut std::collections::HashSet<String>,
        from: usize,
    ) -> Result<()> {
        let pages = self.staged.split_off(from);
        let size = |record: &StoreRecord| record.key.len() + record.value.len();
        let bytes: usize = pages.iter().map(size).sum();
        if bytes <= Self::CONVERSION_WRITE_BYTES
            || crate::sim::mutated(crate::sim::Mutation::ConversionOneWrite)
        {
            self.staged.extend(pages);
            return Ok(());
        }
        let mut batches: Vec<(usize, Vec<StoreRecord>)> = Vec::new();
        for page in pages {
            let page_bytes = size(&page);
            if page_bytes > Self::CONVERSION_WRITE_BYTES {
                return Err(Error::InvalidState(format!(
                    "converted receipt page {} holds {page_bytes} bytes, over the {} byte conversion write",
                    page.key,
                    Self::CONVERSION_WRITE_BYTES
                )));
            }
            match batches.last_mut() {
                Some((held, batch)) if *held + page_bytes <= Self::CONVERSION_WRITE_BYTES => {
                    *held += page_bytes;
                    batch.push(page);
                }
                _ => batches.push((page_bytes, vec![page])),
            }
        }
        let mut batches = batches.into_iter().map(|(_, batch)| batch);
        let mut put = false;
        while let Some(batch) = batches.next() {
            if !store.put_records(state_id, &batch).await? {
                if put {
                    return Err(Error::InvalidState(
                        "the store stopped taking records ahead of the head during a conversion"
                            .to_owned(),
                    ));
                }
                self.staged.extend(batch);
                self.staged.extend(batches.flatten());
                return Ok(());
            }
            put = true;
            read.extend(batch.into_iter().map(|page| page.key));
        }
        Ok(())
    }

    fn archive_index(&self) -> SealedIndex {
        let mut index = SealedIndex::default();
        for (position, (operation_id, operation)) in (0..).zip(self.archive.operations.iter()) {
            index.insert_operation(operation_id, operation, position);
        }
        index
    }

    #[must_use]
    pub fn first_receipt_page(&self) -> Option<EncodedPayload> {
        if self.unloaded == 0 {
            return None;
        }
        self.sealed
            .levels
            .iter()
            .rev()
            .find_map(|level| level.first())
            .cloned()
    }

    pub fn first_in_receipt_page(page: &EncodedPayload) -> Result<FirstReceipt> {
        let ReceiptPage {
            operations, pages, ..
        } = page.decode()?;
        if let Some(child) = pages.into_iter().next() {
            return Ok(FirstReceipt::Page(child));
        }
        operations
            .into_iter()
            .min_by_key(|(_, operation)| operation.accepted_order)
            .map(|(operation_id, operation)| FirstReceipt::Operation(operation_id, operation))
            .ok_or_else(|| {
                Error::InvalidState(format!(
                    "sealed receipt page {} must hold either receipts or pages",
                    page.key()
                ))
            })
    }

    #[must_use]
    pub fn has_operations(&self) -> bool {
        !self.operations.is_empty() || !self.sealed.is_empty()
    }

    /// The sealed position ranges whose index filters claim this id, in a Levels layout whose
    /// sealed receipts are not loaded. None when no index answers (a paged layout, or no index):
    /// then only a whole hydrate can.
    #[must_use]
    pub fn claimed_receipts(&self, operation_id: &str) -> Option<Vec<std::ops::Range<u64>>> {
        if self.unloaded == 0 || !matches!(self.layout, Layout::Levels { .. }) {
            return None;
        }
        let index = self.sealed.index.as_ref()?;
        Some(index.claimed(operation_id, self.sealed.count))
    }

    /// The top sealed receipt pages that cover any of these positions. Levels keep the oldest
    /// pages in the top level, and a page in level k covers RECEIPT_PAGE^k positions in order.
    pub fn receipt_pages_covering(
        &self,
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<CoveredPage>> {
        let mut covered = Vec::new();
        let mut first = 0;
        for (level, pages) in self.sealed.levels.iter().enumerate().rev() {
            let width = level_width(level)? as u64 * RECEIPT_LEAF as u64;
            for page in pages {
                let span = first..first + width;
                if ranges
                    .iter()
                    .any(|range| range.start < span.end && span.start < range.end)
                {
                    covered.push(CoveredPage {
                        page: page.clone(),
                        first,
                        level,
                    });
                }
                first += width;
            }
        }
        if first != self.sealed.count {
            return Err(Error::InvalidState(format!(
                "sealed receipt levels cover {first} operations, not the {} their head records",
                self.sealed.count
            )));
        }
        Ok(covered)
    }

    /// The children of a loaded node page that cover any of these positions.
    pub fn receipt_children_covering(
        covered: &CoveredPage,
        page: &EncodedPayload,
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<CoveredPage>> {
        assert!(covered.level > 0, "only a node page has children");
        let (operations, pages) = Self::receipt_page(page)?;
        let level = covered.level - 1;
        let width = level_width(level)? as u64 * RECEIPT_LEAF as u64;
        if !operations.is_empty() || pages.len() != RECEIPT_PAGE {
            return Err(Error::InvalidState(format!(
                "sealed receipt node {} holds {} pages and {} receipts",
                page.key(),
                pages.len(),
                operations.len()
            )));
        }
        Ok((covered.first..)
            .step_by(usize::try_from(width).expect("a level width fits usize"))
            .zip(pages)
            .filter(|(first, _)| {
                ranges
                    .iter()
                    .any(|range| range.start < first + width && *first < range.end)
            })
            .map(|(first, page)| CoveredPage { page, first, level })
            .collect())
    }

    /// Takes the receipts of loaded leaf pages a claimed lookup read. Each receipt must be held
    /// by its position's filter; when one is not, the index does not follow the pages (an index
    /// rebuilt over the archive in id order) and nothing is taken: Ok(false), and the caller
    /// hydrates every page.
    pub fn absorb_claimed(
        &mut self,
        operation_id: &str,
        leaves: Vec<(CoveredPage, EncodedPayload)>,
    ) -> Result<bool> {
        let Some(index) = self.sealed.index.as_ref() else {
            return Ok(false);
        };
        let claiming = index.claiming(operation_id);
        let mut taken = Vec::new();
        for (covered, page) in leaves {
            assert_eq!(covered.level, 0, "a claimed lookup absorbs leaf pages");
            let (operations, pages) = Self::receipt_page(&page)?;
            if !pages.is_empty() {
                return Err(Error::InvalidState(format!(
                    "sealed receipt leaf {} holds pages",
                    page.key()
                )));
            }
            let mut ordered = operations.into_iter().collect::<Vec<_>>();
            ordered.sort_by_key(|(_, operation)| operation.accepted_order);
            for (position, (operation_id, operation)) in (covered.first..).zip(ordered) {
                if !index.holds_at(&operation_id, position) {
                    return Ok(false);
                }
                taken.push((operation_id, operation));
            }
        }
        for (operation_id, operation) in taken {
            validate_operation(&operation_id, &operation, self.sealed.through)?;
            if !operation.status.is_terminal() {
                return Err(Error::InvalidState(format!(
                    "a sealed receipt page holds unfinished operation `{operation_id}`"
                )));
            }
            if self.archive.operations.contains_key(&operation_id) {
                continue;
            }
            if self.operations.contains_key(&operation_id) {
                return Err(Error::InvalidState(format!(
                    "sealed operation `{operation_id}` appears more than once"
                )));
            }
            self.unloaded = self.unloaded.checked_sub(1).ok_or_else(|| {
                Error::InvalidState(
                    "sealed receipt pages hold more operations than their head records".to_owned(),
                )
            })?;
            self.resident += 1;
            Arc::make_mut(&mut self.archive).insert(operation_id, operation);
        }
        if self.unloaded == 0 {
            self.resident = 0;
        }
        self.claimed_filters |= claiming;
        Ok(true)
    }

    #[must_use]
    pub fn receipt_pages(&self) -> Vec<EncodedPayload> {
        if self.unloaded == 0 {
            return Vec::new();
        }
        self.sealed.levels.iter().flatten().cloned().collect()
    }

    #[must_use]
    pub fn receipt_pages_oldest_first(&self) -> Vec<EncodedPayload> {
        if self.unloaded == 0 {
            return Vec::new();
        }
        self.sealed.levels.iter().rev().flatten().cloned().collect()
    }

    pub fn receipt_page(
        page: &EncodedPayload,
    ) -> Result<(BTreeMap<String, OperationState>, Vec<EncodedPayload>)> {
        let ReceiptPage {
            operations, pages, ..
        } = page.decode()?;
        if operations.is_empty() == pages.is_empty() {
            return Err(Error::InvalidState(format!(
                "sealed receipt page {} must hold either receipts or pages",
                page.key()
            )));
        }
        Ok((operations, pages))
    }

    pub fn absorb_receipt_pages(
        &mut self,
        pages: Vec<EncodedPayload>,
    ) -> Result<Vec<EncodedPayload>> {
        let mut children = Vec::new();
        for page in pages {
            let ReceiptPage {
                operations, pages, ..
            } = page.decode()?;
            if operations.is_empty() == pages.is_empty() {
                return Err(Error::InvalidState(format!(
                    "sealed receipt page {} must hold either receipts or pages",
                    page.key()
                )));
            }
            children.extend(pages);
            if let Layout::Paged(paged) = &mut self.layout
                && !operations.is_empty()
            {
                let marks = operations
                    .iter()
                    .map(|(operation_id, operation)| Marks::operation(operation_id, operation))
                    .collect::<Vec<_>>();
                paged.known.insert(
                    page.key().to_owned(),
                    Known::Read(Marks::union(&marks), operations.keys().cloned().collect()),
                );
            }
            for (operation_id, operation) in operations {
                validate_operation(&operation_id, &operation, self.sealed.through)?;
                if !operation.status.is_terminal() {
                    return Err(Error::InvalidState(format!(
                        "sealed receipt page {} holds unfinished operation `{operation_id}`",
                        page.key()
                    )));
                }
                if self.resident != 0 && self.archive.operations.contains_key(&operation_id) {
                    self.resident -= 1;
                    continue;
                }
                if self.unloaded == 0 || self.operations().get(&operation_id).is_some() {
                    return Err(Error::InvalidState(format!(
                        "sealed operation `{operation_id}` appears more than once"
                    )));
                }
                Arc::make_mut(&mut self.archive).insert(operation_id, operation);
                self.unloaded -= 1;
            }
        }
        if children.is_empty() && self.unloaded + self.resident != 0 {
            return Err(Error::InvalidState(format!(
                "sealed receipt pages hold {} fewer operations than their head records",
                self.unloaded + self.resident
            )));
        }
        if children.is_empty() {
            let mut orders = BTreeSet::new();
            if !self
                .operations()
                .values()
                .all(|operation| orders.insert(operation.accepted_order))
            {
                return Err(Error::InvalidState(
                    "sealed operations repeat an acceptance order".to_owned(),
                ));
            }
        }
        Ok(children)
    }

    #[must_use]
    pub fn steer_scan(&self) -> Option<SteerScan> {
        if self.unloaded == 0
            || self.steers_indexed
            || self.unindexed
            || !matches!(self.layout, Layout::Levels { .. })
        {
            return None;
        }
        let mut pending = self.receipt_pages_oldest_first();
        pending.reverse();
        assert!(
            !pending.is_empty(),
            "unloaded sealed receipts have pages to scan"
        );
        Some(SteerScan {
            index: SealedIndex::default(),
            operations: 0,
            pending,
            through: self.sealed.through,
        })
    }

    pub fn index_steers(&mut self, scan: SteerScan) -> Result<()> {
        assert!(
            scan.pending.is_empty(),
            "a steer scan indexes once it has read every page"
        );
        assert!(
            !self.steers_indexed,
            "a steer scan runs only while steers are unindexed"
        );
        if scan.operations != self.sealed.count {
            return Err(Error::InvalidState(format!(
                "sealed receipt pages hold {} operations, not the {} their head records",
                scan.operations, self.sealed.count
            )));
        }
        self.sealed.index = Some(scan.index);
        self.steers_indexed = true;
        assert!(
            self.receipts_indexed(),
            "an indexed steer scan leaves the receipts indexed"
        );
        Ok(())
    }

    pub fn seal_receipts(&mut self) -> Result<()> {
        if !self.receipts_indexed() {
            return Err(Error::InvalidState(
                "receipts cannot be sealed before the sealed pages are loaded".to_owned(),
            ));
        }
        if self.unread_receipt_spine().is_some() {
            return Err(Error::InvalidState(
                "receipts cannot be sealed before the receipt spine is read".to_owned(),
            ));
        }
        let rebuilt = matches!(self.layout, Layout::Levels { .. })
            && (self.sealed.index.is_none() || (!self.steers_indexed && self.unloaded == 0));
        if rebuilt && !self.unindexed {
            assert_eq!(
                self.archive.operations.len() as u64,
                self.sealed.count,
                "a sealed index is built over every sealed operation"
            );
            self.sealed.index = Some(self.archive_index());
            self.steers_indexed = true;
        }
        let sealed = self.sealable();
        let mut changed = None;
        for chunk in sealed.chunks(RECEIPT_LEAF) {
            for operation_id in chunk {
                if let Some(operation) = self.operations.get_mut(operation_id) {
                    self.sealing.push((**operation).clone());
                    operation.stage_unless(&mut Vec::new(), &|_| true);
                }
            }
            let page = EncodedPayload::encode(&LeafPage {
                operations: PageOperations {
                    ids: chunk,
                    operations: &self.operations,
                },
            })?;
            if let Layout::Paged(paged) = &mut self.layout {
                let marks = chunk
                    .iter()
                    .filter_map(|id| Some(Marks::operation(id, self.operations.get(id)?)))
                    .collect::<Vec<_>>();
                let level = seal_marked_page(
                    &mut self.sealed.levels,
                    &mut self.staged,
                    paged,
                    Operations {
                        head: &self.operations,
                        archive: &self.archive,
                    },
                    page,
                    (Marks::union(&marks), chunk.into()),
                )?;
                changed = changed.max(Some(level));
            } else {
                self.push_receipt_page(page)?;
            }
            if let Some(operation) = chunk.last().and_then(|id| self.operations.get(id)) {
                self.sealed.through = operation.accepted_order;
            }
            if let Some(index) = &mut self.sealed.index {
                for (position, operation_id) in (self.sealed.count..).zip(chunk) {
                    let operation = self.operations.get(operation_id).ok_or_else(|| {
                        Error::InvalidState(format!(
                            "sealed operation {operation_id} left the head before its index"
                        ))
                    })?;
                    index.insert_operation(operation_id, operation, position);
                }
            }
            self.sealed.count += chunk.len() as u64;
        }
        if changed.is_some() {
            self.write_spine()?;
        }
        if !sealed.is_empty() {
            if self.unloaded != 0 {
                self.resident += sealed.len() as u64;
            }
            let archive = Arc::make_mut(&mut self.archive);
            for operation_id in sealed {
                if let Some(operation) = self.operations.remove(&operation_id) {
                    archive.insert(operation_id, *operation);
                }
            }
        }
        self.release_merged();
        Ok(())
    }

    fn release_merged(&mut self) {
        let Layout::Paged(paged) = &mut self.layout else {
            return;
        };
        if matches!(paged.spine, Spine::Unread(_))
            || crate::sim::mutated(crate::sim::Mutation::MergedResident)
        {
            return;
        }
        let leaves = self.sealed.levels.first().map_or(&[][..], Vec::as_slice);
        let mut held = BTreeSet::new();
        let mut known = nanocode_sync::OrdMap::new();
        for leaf in leaves {
            if let Some(entry) = paged.known.get(leaf.key()) {
                if let Known::Read(_, ids) = entry {
                    held.extend(ids.iter().map(String::as_str));
                }
                known.insert(leaf.key().to_owned(), entry.clone());
            }
        }
        if known.len() == paged.known.len() && held.len() == self.archive.operations.len() {
            return;
        }
        let operations: nanocode_sync::OrdMap<String, OperationState> = held
            .into_iter()
            .filter_map(|id| Some((id.to_owned(), self.archive.operations.get(id)?.clone())))
            .collect();
        let first = operations
            .iter()
            .min_by_key(|(_, operation)| operation.accepted_order)
            .map(|(operation_id, operation)| (operation.accepted_order, operation_id.clone()));
        paged.known = known;
        self.resident = operations.len() as u64;
        self.unloaded = self.sealed.count - self.resident;
        self.archive = Arc::new(Archive { operations, first });
    }

    fn push_receipt_page(&mut self, page: EncodedPayload) -> Result<()> {
        seal_page(&mut self.sealed.levels, &mut self.staged, page)
    }

    fn write_spine(&mut self) -> Result<()> {
        let Layout::Paged(paged) = &mut self.layout else {
            return Ok(());
        };
        if matches!(paged.spine, Spine::Unread(_)) {
            return Err(Error::InvalidState(
                "the receipt spine is written before it is read".to_owned(),
            ));
        }
        let leaves = self.sealed.levels.first().cloned().unwrap_or_default();
        let marks = leaves
            .iter()
            .map(|page| paged.marks(page))
            .collect::<Result<Vec<_>>>()?;
        let mut page = EncodedPayload::encode(&SpinePageRef {
            pages: &leaves,
            marks: &marks,
        })?;
        page.stage(&mut self.staged);
        let mut spine = Vec::with_capacity(1 + paged.levels.len());
        spine.push(page.reference());
        for level in &mut paged.levels {
            if let NodeLevel::Merged { nodes, entries } = level {
                *level = store_level(
                    std::mem::take(nodes),
                    std::mem::take(entries),
                    &mut self.staged,
                )?;
            }
            let directory = level.directory().ok_or_else(|| {
                Error::InvalidState("a merged receipt level is not stored".to_owned())
            })?;
            spine.push(directory.clone());
        }
        paged.spine = Spine::Read(spine);
        self.sealed.levels = std::iter::once(leaves)
            .chain(paged.levels.iter().map(NodeLevel::pages))
            .collect();
        Ok(())
    }

    #[must_use]
    pub fn steers_loaded(&self) -> bool {
        self.operations
            .values()
            .all(|operation| operation.steers_loaded())
    }

    #[must_use]
    pub fn steer_pages(&self) -> Vec<(String, Vec<Vec<EncodedPayload>>)> {
        self.operations
            .iter()
            .filter(|(_, operation)| !operation.steers_loaded())
            .map(|(id, operation)| (id.clone(), operation.steered.levels.clone()))
            .collect()
    }

    pub fn steer_page_children(pages: &[EncodedPayload]) -> Result<Vec<EncodedPayload>> {
        let mut children = Vec::new();
        for page in pages {
            let ReceiptPage {
                operations, pages, ..
            } = page.decode()?;
            if !operations.is_empty() || pages.is_empty() {
                return Err(Error::InvalidState(format!(
                    "sealed steer page {} must hold pages",
                    page.key()
                )));
            }
            children.extend(pages);
        }
        Ok(children)
    }

    pub fn absorb_steers(&mut self, operation_id: &str, slots: &[EncodedPayload]) -> Result<()> {
        let revision = self.revision;
        let operation = self.operations.get_mut(operation_id).ok_or_else(|| {
            Error::InvalidState(format!("operation `{operation_id}` was not accepted"))
        })?;
        operation.absorb_steers(operation_id, slots)?;
        validate_operation(operation_id, operation, revision)
    }

    #[must_use]
    pub fn operation(&self, operation_id: &str) -> Option<&OperationState> {
        self.operations().get(operation_id)
    }

    #[must_use]
    pub fn pending_operations(&self) -> Vec<(&str, &OperationState)> {
        let mut operations = self
            .operations
            .iter()
            .filter(|(_, operation)| !operation.status.is_terminal())
            .map(|(id, operation)| (id.as_str(), &**operation))
            .collect::<Vec<_>>();
        sort_accepted(&mut operations);
        operations
    }

    pub fn first_pending_operation(&self) -> Option<(&str, &OperationState)> {
        self.first_pending_operation_where(|_| true)
    }

    pub fn first_pending_operation_where(
        &self,
        mut predicate: impl FnMut(&str) -> bool,
    ) -> Option<(&str, &OperationState)> {
        self.operations
            .iter()
            .filter(|(id, operation)| !operation.status.is_terminal() && predicate(id.as_str()))
            .min_by_key(|(_, operation)| operation.accepted_order)
            .map(|(id, operation)| (id.as_str(), &**operation))
    }

    #[must_use]
    pub fn latest_checkpoint(&self) -> Option<&EncodedPayload> {
        self.latest_checkpoint
            .as_ref()
            .map(|(_, checkpoint)| checkpoint)
    }

    fn inlines_continuations(&self) -> bool {
        self.operations.values().any(|operation| {
            operation
                .continuation
                .as_ref()
                .is_some_and(EncodedPayload::is_head_inline)
        })
    }

    fn inlines_receipts(&self) -> bool {
        !self.sealed.is_empty()
            || self.operations.values().any(|operation| {
                operation.input.is_step_inline()
                    || matches!(&operation.status, OperationStatus::Completed { output, .. } if output.is_step_inline())
            })
    }

    fn seals_steers(&self) -> bool {
        self.operations
            .values()
            .any(|operation| !operation.steered.is_empty())
    }

    fn inlines_steps(&self) -> bool {
        self.operations.values().any(|operation| {
            operation.steps.values().any(|step| {
                step.input.is_step_inline()
                    || matches!(&step.status, StepStatus::Completed(output) if output.is_step_inline())
            })
        })
    }

    #[must_use]
    pub fn format(&self) -> u8 {
        if matches!(self.layout, Layout::Paged(_)) && !self.sealed.is_empty() {
            PAGED_STATE_FORMAT
        } else if self.sealed.index.is_some()
            && !self.sealed.is_empty()
            && self.steers_indexed
            && !self.steers_unlabeled
        {
            STEER_INDEX_STATE_FORMAT
        } else if self.sealed.index.is_some() && !self.sealed.is_empty() {
            INDEX_STATE_FORMAT
        } else if self.seals_steers() {
            STEER_STATE_FORMAT
        } else if self.inlines_receipts() {
            RECEIPT_STATE_FORMAT
        } else if self.inlines_continuations() {
            HEAD_STATE_FORMAT
        } else if self.inlines_steps() {
            INLINE_STATE_FORMAT
        } else {
            STATE_FORMAT
        }
    }

    pub fn checkpoint_payload<R: serde::Serialize>(&self, session: Option<&R>) -> Result<String> {
        serde_json::to_string(&RetainedCheckpointRef {
            nanocode_durable_state: DurableCheckpointRef {
                format: self.format(),
                operations: WireOperations(&self.operations),
                latest_checkpoint: self.latest_checkpoint(),
                sealed: self.sealed_ref()?,
            },
            nanocode_session: session,
        })
        .map_err(Error::InvalidPayload)
    }

    fn sealed_ref(&self) -> Result<Option<SealedRef<'_>>> {
        if self.sealed.is_empty() {
            return Ok(None);
        }
        let Layout::Paged(paged) = &self.layout else {
            return Ok(Some(SealedRef::Levels(&self.sealed)));
        };
        let spine = paged.head();
        if spine.is_empty() {
            return Err(Error::InvalidState(
                "sealed receipts have no receipt spine".to_owned(),
            ));
        }
        let levels = if crate::sim::mutated(crate::sim::Mutation::SealedInline) {
            &self.sealed.levels[..]
        } else {
            &[]
        };
        Ok(Some(SealedRef::Paged(PagedReceiptsRef {
            count: self.sealed.count,
            through: self.sealed.through,
            levels,
            spine,
        })))
    }

    pub fn retain_terminal_receipts(&mut self, limit: usize) -> bool {
        let mut changed = false;
        if !self.sealed.is_empty() && self.unloaded == 0 {
            self.sealed = SealedReceipts::default();
            if let Layout::Paged(paged) = &mut self.layout {
                *paged = Paged::default();
            }
            let archive = Arc::unwrap_or_clone(std::mem::take(&mut self.archive));
            self.operations.extend(
                archive
                    .operations
                    .into_iter()
                    .map(|(operation_id, operation)| (operation_id, Box::new(operation))),
            );
            changed = true;
        }
        let before = self.operations.len();
        Self::retain_terminal_operations(&mut self.operations, limit);
        changed |= self.operations.len() != before;
        for operation in self
            .operations
            .values_mut()
            .filter(|operation| operation.status.is_terminal())
        {
            changed |= !operation.steps.is_empty() || !operation.steers.is_empty();
            operation.steps.clear();
            changed |= operation.continuation.take().is_some();
            operation.steers.clear();
        }
        changed
    }

    fn retain_terminal_operations(
        operations: &mut BTreeMap<String, Box<OperationState>>,
        limit: usize,
    ) {
        let mut terminal_orders = operations
            .values()
            .filter(|operation| operation.status.is_terminal())
            .map(|operation| operation.accepted_order)
            .collect::<Vec<_>>();
        terminal_orders.sort_unstable_by(|left, right| right.cmp(left));
        terminal_orders.truncate(limit);
        let retained = terminal_orders.into_iter().collect::<BTreeSet<_>>();
        operations.retain(|_, operation| {
            !operation.status.is_terminal() || retained.contains(&operation.accepted_order)
        });
    }

    pub fn from_checkpoint(revision: u64, checkpoint: DurableCheckpoint) -> Result<Self> {
        if revision == 0 {
            return Err(Error::InvalidState(
                "a compacted state checkpoint must have a positive revision".to_owned(),
            ));
        }
        let mut sealed = checkpoint.sealed;
        let spine = std::mem::take(&mut sealed.spine);
        let paged = checkpoint.format == PAGED_STATE_FORMAT;
        if paged
            && (sealed.is_empty()
                || spine.is_empty()
                || !sealed.levels.is_empty()
                || sealed.index.is_some())
            || !paged && !spine.is_empty()
        {
            return Err(Error::InvalidState(
                "sealed receipts do not match their receipt spine".to_owned(),
            ));
        }
        if !(checkpoint.format == STATE_FORMAT && sealed.is_empty()
            || checkpoint.format == SEALED_STATE_FORMAT
            || checkpoint.format == INLINE_STATE_FORMAT
            || checkpoint.format == HEAD_STATE_FORMAT
            || checkpoint.format == RECEIPT_STATE_FORMAT
                && !crate::sim::mutated(crate::sim::Mutation::StateFormatForgotten)
            || checkpoint.format == STEER_STATE_FORMAT
            || checkpoint.format == INDEX_STATE_FORMAT
            || checkpoint.format == STEER_INDEX_STATE_FORMAT
            || paged)
        {
            return Err(Error::InvalidState(format!(
                "unsupported state format {}",
                checkpoint.format
            )));
        }
        if sealed.through > revision
            || sealed.count > sealed.through
            || !paged && sealed.is_empty() != sealed.levels.iter().all(Vec::is_empty)
            || ((checkpoint.format == INDEX_STATE_FORMAT
                || checkpoint.format == STEER_INDEX_STATE_FORMAT)
                && !sealed.is_empty())
                != sealed.index.is_some()
            || sealed
                .index
                .as_ref()
                .is_some_and(|index| !index.matches(sealed.count))
        {
            return Err(Error::InvalidState(
                "sealed receipts do not match their head".to_owned(),
            ));
        }
        let mut accepted_orders = BTreeSet::new();
        for (operation_id, operation) in &checkpoint.operations {
            validate_operation(operation_id, operation, revision)?;
            if operation.accepted_order <= sealed.through
                || !accepted_orders.insert(operation.accepted_order)
            {
                return Err(Error::InvalidState(format!(
                    "operation `{operation_id}` has an invalid compacted acceptance order"
                )));
            }
        }

        let latest_checkpoint = checkpoint.latest_checkpoint.map(|latest| {
            let shared = checkpoint.operations.values().rev().find_map(|operation| {
                let candidate = match &operation.status {
                    OperationStatus::Completed { checkpoint, .. }
                    | OperationStatus::Failed { checkpoint, .. }
                    | OperationStatus::Cancelled {
                        checkpoint: Some(checkpoint),
                    } => checkpoint,
                    _ => return None,
                };
                (candidate == &latest).then(|| candidate.clone())
            });
            (revision, shared.unwrap_or(latest))
        });
        let state = Self {
            revision,
            operations: checkpoint.operations,
            archive: Arc::default(),
            latest_checkpoint,
            unloaded: sealed.count,
            resident: 0,
            claimed_filters: 0,
            steers_indexed: sealed.is_empty()
                || checkpoint.format == STEER_INDEX_STATE_FORMAT
                || paged,
            layout: if paged {
                Layout::Paged(Paged {
                    spine: Spine::Unread(spine),
                    ..Paged::default()
                })
            } else if sealed.is_empty() {
                Layout::of(Self::writable_format() >= PAGED_STATE_FORMAT)
            } else {
                Layout::Levels {
                    converts: Self::writable_format() >= PAGED_STATE_FORMAT,
                }
            },
            sealed,
            staged: Vec::new(),
            sealing: Vec::new(),
            inline_steers: false,
            unindexed: false,
            steers_unlabeled: Self::writable_format() < STEER_INDEX_STATE_FORMAT,
        };
        for (operation_id, operation) in &state.operations {
            if matches!(
                &operation.status,
                OperationStatus::Completed { .. }
                    | OperationStatus::Failed { .. }
                    | OperationStatus::Cancelled {
                        checkpoint: Some(_)
                    }
            ) {
                state.ensure_prior_operations_terminal(operation_id)?;
            }
        }
        Ok(state)
    }

    pub fn validate_transition(&self, revision: u64, entry: &Transition) -> Result<()> {
        let expected_revision = self.revision.checked_add(1).ok_or_else(|| {
            Error::InvalidState("state revision exceeded the u64 range".to_owned())
        })?;
        if revision != expected_revision {
            return Err(Error::InvalidState(format!(
                "expected revision {}, found {revision}",
                expected_revision
            )));
        }
        self.validate(entry)
    }

    pub fn apply_transition(&mut self, revision: u64, entry: Transition) -> Result<()> {
        self.validate_transition(revision, &entry)?;
        self.apply(revision, entry)?;
        self.revision = revision;
        Ok(())
    }

    pub fn apply_within(&mut self, revision: u64, entry: Transition) -> Result<()> {
        if revision == 0 || revision != self.revision {
            return Err(Error::InvalidState(format!(
                "expected revision {}, found {revision}",
                self.revision
            )));
        }
        if matches!(entry, Transition::OperationAccepted { .. })
            && self
                .operations
                .values()
                .any(|operation| operation.accepted_order == revision)
        {
            return Err(Error::InvalidState(
                "one revision accepted more than one operation".to_owned(),
            ));
        }
        self.validate(&entry)?;
        self.apply(revision, entry)
    }

    pub fn retracted(revision: u64) -> Self {
        Self {
            revision,
            ..Self::default()
        }
    }

    pub fn advance_revision(&mut self, revision: u64) -> Result<()> {
        let expected_revision = self.revision.checked_add(1).ok_or_else(|| {
            Error::InvalidState("state revision exceeded the u64 range".to_owned())
        })?;
        if revision != expected_revision {
            return Err(Error::InvalidState(format!(
                "expected revision {}, found {revision}",
                expected_revision
            )));
        }
        self.revision = revision;
        Ok(())
    }

    fn validate(&self, entry: &Transition) -> Result<()> {
        if let Some(operation_id) = entry.operation_id() {
            ensure_nonempty(operation_id, "operation ID")?;
        }
        match entry {
            Transition::ExecutionAdvanced { operation_id, .. } => {
                self.ensure_prior_operations_terminal(operation_id)?;
                let operation = self.pending_operation(operation_id)?;
                if operation
                    .steps
                    .values()
                    .any(|step| matches!(step.status, StepStatus::EffectPending))
                {
                    return Err(Error::InvalidState(format!(
                        "operation `{operation_id}` cannot advance past an unsettled effect"
                    )));
                }
            }
            Transition::OperationAccepted { operation_id, .. } => {
                if !self.receipts_exclude(operation_id) {
                    return Err(Error::InvalidState(format!(
                        "operation `{operation_id}` was accepted before the sealed receipts were loaded"
                    )));
                }
                if self.operations().get(operation_id).is_some() {
                    return Err(Error::InvalidState(format!(
                        "operation `{operation_id}` was accepted more than once"
                    )));
                }
            }
            Transition::StepStarted {
                operation_id,
                step_id,
                kind,
                input,
            } => {
                ensure_nonempty(step_id, "step ID")?;
                ensure_nonempty(kind, "step kind")?;
                self.ensure_prior_operations_terminal(operation_id)?;
                let operation = self.pending_operation(operation_id)?;
                if kind == "model_call"
                    && step_id
                        .strip_prefix("model-")
                        .and_then(|id| id.parse::<u32>().ok())
                        .is_some_and(|index| index <= operation.retired_model_calls)
                {
                    return Err(Error::InvalidState(
                        "cannot execute a retired model batch".into(),
                    ));
                }
                if let Some(step) = operation.steps.get(step_id) {
                    if step.kind != *kind || step.input != *input {
                        return Err(Error::StepChanged {
                            operation_id: operation_id.to_string(),
                            step_id: step_id.to_string(),
                        });
                    }
                    if matches!(step.status, StepStatus::Completed(_)) {
                        return Err(Error::InvalidState(format!(
                            "settled step `{step_id}` in operation `{operation_id}` restarted"
                        )));
                    }
                    if step.attempts == u32::MAX {
                        return Err(Error::InvalidState(format!(
                            "step `{step_id}` in operation `{operation_id}` exceeded the attempt counter range"
                        )));
                    }
                }
            }
            Transition::StepCompleted {
                operation_id,
                step_id,
                output: _,
            } => {
                ensure_nonempty(step_id, "step ID")?;
                self.ensure_prior_operations_terminal(operation_id)?;
                let operation = self.pending_operation(operation_id)?;
                let step = operation.steps.get(step_id).ok_or_else(|| {
                    Error::InvalidState(format!(
                        "step `{step_id}` in operation `{operation_id}` completed before start"
                    ))
                })?;
                match &step.status {
                    StepStatus::EffectPending => {}
                    StepStatus::Completed(_) => {
                        return Err(Error::InvalidState(format!(
                            "step `{step_id}` in operation `{operation_id}` completed more than once"
                        )));
                    }
                }
            }
            Transition::SteerAccepted {
                operation_id,
                steer_index,
                accepted_after_model_call_index,
                input: _,
                input_key: _,
                message_id,
            } => {
                self.ensure_prior_operations_terminal(operation_id)?;
                let operation = self.pending_operation(operation_id)?;
                if *accepted_after_model_call_index == 0 && operation.model_calls_started() != 0 {
                    return Err(Error::InvalidState(format!(
                        "steer {steer_index} in operation `{operation_id}` has an invalid acceptance boundary"
                    )));
                }
                if message_id
                    .as_ref()
                    .is_some_and(|id| id.is_empty() || operation.steer_receipts.contains_key(id))
                {
                    return Err(Error::InvalidState(
                        "steer identity was already accepted or is empty".into(),
                    ));
                }
                let expected = u32::try_from(operation.steers.len())
                    .ok()
                    .and_then(|length| length.checked_add(operation.retired_steers)?.checked_add(1))
                    .ok_or_else(|| {
                        Error::InvalidState(format!(
                            "operation `{operation_id}` exceeded the steer counter range"
                        ))
                    })?;
                if *steer_index != expected {
                    return Err(Error::InvalidState(format!(
                        "operation `{operation_id}` expected steer {expected}, found {steer_index}"
                    )));
                }
            }
            Transition::SteerWithdrawn {
                operation_id,
                steer_index,
            } => {
                self.ensure_prior_operations_terminal(operation_id)?;
                let operation = self.pending_operation(operation_id)?;
                if steer_index
                    .checked_sub(operation.retired_steers)
                    .and_then(|index| usize::try_from(index).ok())
                    != Some(operation.steers.len())
                    || !operation
                        .steers
                        .last()
                        .is_some_and(|steer| steer.model_call_index.is_none())
                {
                    return Err(Error::InvalidState(format!(
                        "steer {steer_index} in operation `{operation_id}` is not the latest unbound steer"
                    )));
                }
            }
            Transition::SteerBound {
                operation_id,
                steer_index,
                model_call_index,
            } => {
                self.ensure_prior_operations_terminal(operation_id)?;
                if *model_call_index == 0 {
                    return Err(Error::InvalidState(format!(
                        "steer {steer_index} in operation `{operation_id}` has an invalid model boundary"
                    )));
                }
                let operation = self.pending_operation(operation_id)?;
                let steer = steer_index
                    .checked_sub(operation.retired_steers)
                    .and_then(|index| index.checked_sub(1))
                    .and_then(|index| usize::try_from(index).ok())
                    .and_then(|index| operation.steers.get(index))
                    .ok_or_else(|| {
                        Error::InvalidState(format!(
                            "steer {steer_index} in operation `{operation_id}` was bound before acceptance"
                        ))
                    })?;
                if *model_call_index <= steer.accepted_after_model_call_index {
                    return Err(Error::InvalidState(format!(
                        "steer {steer_index} in operation `{operation_id}` cannot bind to model call {model_call_index} after acceptance at {}",
                        steer.accepted_after_model_call_index
                    )));
                }
                if steer.model_call_index.is_some() {
                    return Err(Error::InvalidState(format!(
                        "steer {steer_index} in operation `{operation_id}` was bound more than once"
                    )));
                }
                if *steer_index - operation.retired_steers > 1 {
                    let previous_index = usize::try_from(
                        *steer_index - operation.retired_steers - 2,
                    )
                    .map_err(|_| {
                        Error::InvalidState(format!(
                            "steer {steer_index} in operation `{operation_id}` has an invalid index"
                        ))
                    })?;
                    let previous = &operation.steers[previous_index];
                    let Some(previous_model_call_index) = previous.model_call_index else {
                        return Err(Error::InvalidState(format!(
                            "steer {steer_index} in operation `{operation_id}` was bound before an earlier steer"
                        )));
                    };
                    if *model_call_index < previous_model_call_index {
                        return Err(Error::InvalidState(format!(
                            "steer {steer_index} in operation `{operation_id}` moved before an earlier steer"
                        )));
                    }
                }
            }
            Transition::OperationCompleted { operation_id, .. } => {
                self.ensure_prior_operations_terminal(operation_id)?;
                let operation = self.pending_operation(operation_id)?;
                if operation
                    .steps
                    .values()
                    .any(|step| !matches!(step.status, StepStatus::Completed(_)))
                {
                    return Err(Error::InvalidState(format!(
                        "operation `{operation_id}` completed with an unfinished step"
                    )));
                }
                ensure_completed_steers_consumed(operation_id, operation)?;
            }
            Transition::OperationFailed { operation_id, .. } => {
                self.ensure_prior_operations_terminal(operation_id)?;
                self.pending_operation(operation_id)?;
            }
            Transition::OperationCancelled {
                operation_id,
                checkpoint,
            } => {
                let operation = self.pending_operation(operation_id)?;
                if checkpoint.is_some() {
                    self.ensure_prior_operations_terminal(operation_id)?;
                } else if operation.cancellation_requires_checkpoint() {
                    return Err(Error::InvalidState(format!(
                        "started operation `{operation_id}` was cancelled without a checkpoint"
                    )));
                }
            }
            Transition::CheckpointCommitted { .. } => {
                if let Some((pending_id, _)) = self.first_pending_operation() {
                    return Err(Error::InvalidState(format!(
                        "standalone checkpoint effect crossed pending operation `{pending_id}`"
                    )));
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, revision: u64, entry: Transition) -> Result<()> {
        match entry {
            Transition::ExecutionAdvanced {
                operation_id,
                continuation,
            } => {
                let operation = self.pending_operation_mut(&operation_id)?;
                operation.continuation = Some(continuation);
                operation.retire_steps();
            }
            Transition::OperationAccepted {
                operation_id,
                input,
            } => {
                self.operations.insert(
                    operation_id,
                    Box::new(OperationState {
                        steer_receipts: nanocode_sync::OrdMap::new(),
                        continuation: None,
                        retired_model_calls: 0,
                        retired_steers: 0,
                        input,
                        status: OperationStatus::Pending,
                        steps: BTreeMap::new(),
                        steers: nanocode_sync::Vector::new(),
                        steered: SealedSteers::default(),
                        accepted_order: revision,
                    }),
                );
            }
            Transition::StepStarted {
                operation_id,
                step_id,
                kind,
                input,
            } => {
                let operation = self.pending_operation_mut(&operation_id)?;
                if let Some(step) = operation.steps.get_mut(&step_id) {
                    step.attempts = step.attempts.checked_add(1).ok_or_else(|| {
                        Error::InvalidState(format!(
                            "step `{step_id}` in operation `{operation_id}` exceeded the attempt counter range"
                        ))
                    })?;
                } else {
                    operation.steps.insert(
                        step_id,
                        StepState {
                            kind,
                            input,
                            status: StepStatus::EffectPending,
                            attempts: 1,
                        },
                    );
                }
            }
            Transition::StepCompleted {
                operation_id,
                step_id,
                output,
            } => {
                let operation = self.pending_operation_mut(&operation_id)?;
                let step = operation.steps.get_mut(&step_id).ok_or_else(|| {
                    Error::InvalidState(format!(
                        "step `{step_id}` in operation `{operation_id}` completed before start"
                    ))
                })?;
                step.status = StepStatus::Completed(output);
            }
            Transition::SteerAccepted {
                operation_id,
                steer_index,
                accepted_after_model_call_index,
                mut input,
                input_key,
                message_id,
            } => {
                let mut staged = Vec::new();
                input.stage(&mut staged);
                let inline = self.inline_steers;
                let operation = self.pending_operation_mut(&operation_id)?;
                if operation.seals_steers(inline) {
                    let slot = EncodedPayload::encode(&SealedSteer {
                        message_id: message_id.clone(),
                        input: input.reference(),
                        input_key: input_key.clone(),
                        accepted_after_model_call_index,
                    })?;
                    seal_page(&mut operation.steered.levels, &mut staged, slot)?;
                    operation.steered.count =
                        operation.steered.count.checked_add(1).ok_or_else(|| {
                            Error::InvalidState(format!(
                                "operation `{operation_id}` exceeded the steer counter range"
                            ))
                        })?;
                    operation.steered.loaded = true;
                }
                if let Some(id) = &message_id {
                    operation.steer_receipts.insert(
                        id.clone(),
                        IdentifiedSteerReceipt {
                            input_key: input_key.unwrap_or_else(|| input.key().to_owned()),
                            index: steer_index,
                            withdrawn: false,
                        },
                    );
                }
                operation.steers.push_back(SteerState {
                    message_id,
                    input,
                    accepted_after_model_call_index,
                    model_call_index: None,
                });
                self.staged.extend(staged);
            }
            Transition::SteerBound {
                operation_id,
                steer_index,
                model_call_index,
            } => {
                let operation = self.pending_operation_mut(&operation_id)?;
                let index =
                    usize::try_from(steer_index - operation.retired_steers - 1).map_err(|_| {
                        Error::InvalidState(format!(
                            "steer {steer_index} in operation `{operation_id}` has an invalid index"
                        ))
                    })?;
                operation.steers[index].model_call_index = Some(model_call_index);
            }
            Transition::SteerWithdrawn { operation_id, .. } => {
                let operation = self.pending_operation_mut(&operation_id)?;
                if let Some(latest) = (0..operation.steered.count)
                    .rev()
                    .find(|position| !operation.steered.withdrawn.contains(position))
                {
                    operation.steered.withdrawn.push(latest);
                }
                if let Some(steer) = operation.steers.pop_back()
                    && let Some(id) = steer.message_id
                    && let Some(receipt) = operation.steer_receipts.get_mut(&id)
                {
                    receipt.withdrawn = true;
                }
            }
            Transition::OperationCompleted {
                operation_id,
                checkpoint,
                output,
            } => {
                self.pending_operation_mut(&operation_id)?
                    .settle(OperationStatus::Completed {
                        checkpoint: checkpoint.clone(),
                        output,
                    });
                self.latest_checkpoint = Some((revision, checkpoint));
            }
            Transition::OperationFailed {
                operation_id,
                checkpoint,
                error,
            } => {
                self.pending_operation_mut(&operation_id)?
                    .settle(OperationStatus::Failed {
                        checkpoint: checkpoint.clone(),
                        error,
                    });
                self.latest_checkpoint = Some((revision, checkpoint));
            }
            Transition::OperationCancelled {
                operation_id,
                checkpoint,
            } => {
                self.pending_operation_mut(&operation_id)?
                    .settle(OperationStatus::Cancelled {
                        checkpoint: checkpoint.clone(),
                    });
                if let Some(checkpoint) = checkpoint {
                    self.latest_checkpoint = Some((revision, checkpoint));
                }
            }
            Transition::CheckpointCommitted { checkpoint } => {
                self.latest_checkpoint = Some((revision, checkpoint));
            }
        }
        Ok(())
    }

    fn pending_operation_mut(&mut self, operation_id: &str) -> Result<&mut OperationState> {
        if self.archive.operations.contains_key(operation_id) {
            return Err(Error::InvalidState(format!(
                "terminal operation `{operation_id}` was changed"
            )));
        }
        let operation = self.operations.get_mut(operation_id).ok_or_else(|| {
            Error::InvalidState(format!("operation `{operation_id}` was not accepted"))
        })?;
        if operation.status.is_terminal() {
            return Err(Error::InvalidState(format!(
                "terminal operation `{operation_id}` was changed"
            )));
        }
        ensure_steers_loaded(operation_id, operation)?;
        Ok(operation)
    }

    fn pending_operation(&self, operation_id: &str) -> Result<&OperationState> {
        let operation = self.operation(operation_id).ok_or_else(|| {
            Error::InvalidState(format!("operation `{operation_id}` was not accepted"))
        })?;
        if operation.status.is_terminal() {
            return Err(Error::InvalidState(format!(
                "terminal operation `{operation_id}` was changed"
            )));
        }
        ensure_steers_loaded(operation_id, operation)?;
        Ok(operation)
    }

    fn ensure_prior_operations_terminal(&self, operation_id: &str) -> Result<()> {
        let operation = self.operation(operation_id).ok_or_else(|| {
            Error::InvalidState(format!("operation `{operation_id}` was not accepted"))
        })?;
        if let Some((pending_id, _)) = self.operations.iter().find(|(id, candidate)| {
            candidate.accepted_order < operation.accepted_order
                && !candidate.status.is_terminal()
                && id.as_str() != operation_id
        }) {
            return Err(Error::InvalidState(format!(
                "operation `{operation_id}` completed before `{pending_id}`"
            )));
        }
        Ok(())
    }
}

fn ensure_steers_loaded(operation_id: &str, operation: &OperationState) -> Result<()> {
    if operation.steers_loaded() {
        return Ok(());
    }
    Err(Error::InvalidState(format!(
        "operation `{operation_id}` was changed before its sealed steers were loaded"
    )))
}

fn sort_accepted(operations: &mut [(&str, &OperationState)]) {
    operations.sort_by_key(|(_, operation)| operation.accepted_order);
}

fn validate_operation(operation_id: &str, operation: &OperationState, revision: u64) -> Result<()> {
    ensure_nonempty(operation_id, "operation ID")?;
    if operation.accepted_order == 0 || operation.accepted_order > revision {
        return Err(Error::InvalidState(format!(
            "operation `{operation_id}` has an invalid compacted acceptance order"
        )));
    }
    if operation.status.is_terminal() && operation.continuation.is_some() {
        return Err(Error::InvalidState(
            "terminal operation retained active execution state".into(),
        ));
    }
    if !operation.status.is_terminal()
        && operation.retired_model_calls != 0
        && operation.continuation.is_none()
    {
        return Err(Error::InvalidState(
            "retired model batches have no current conversation".into(),
        ));
    }
    for (step_id, step) in &operation.steps {
        ensure_nonempty(step_id, "step ID")?;
        ensure_nonempty(&step.kind, "step kind")?;
        if step.attempts == 0 {
            return Err(Error::InvalidState(format!(
                "step `{step_id}` in operation `{operation_id}` has no committed start"
            )));
        }
    }
    let sealed = &operation.steered;
    if !sealed.is_empty()
        && (operation.status.is_terminal()
            || sealed.levels.iter().all(Vec::is_empty)
            || sealed
                .withdrawn
                .iter()
                .any(|position| *position >= sealed.count)
            || (!sealed.loaded
                && !(operation.steers.is_empty() && operation.steer_receipts.is_empty())))
    {
        return Err(Error::InvalidState(format!(
            "operation `{operation_id}` has invalid sealed steers"
        )));
    }
    let mut previous_model_call_index = None;
    let mut saw_unbound_steer = false;
    for (offset, steer) in operation.steers.iter().enumerate() {
        if steer.model_call_index.is_some_and(|model_call_index| {
            model_call_index <= steer.accepted_after_model_call_index
        }) {
            return Err(Error::InvalidState(format!(
                "steer {} in operation `{operation_id}` has an invalid model boundary",
                offset + 1 + operation.retired_steers as usize
            )));
        }
        match steer.model_call_index {
            Some(current) => {
                if saw_unbound_steer {
                    return Err(Error::InvalidState(format!(
                        "steer {} in operation `{operation_id}` was bound after an unbound steer",
                        offset + 1 + operation.retired_steers as usize
                    )));
                }
                if previous_model_call_index.is_some_and(|previous| current < previous) {
                    return Err(Error::InvalidState(format!(
                        "steer {} in operation `{operation_id}` moved before an earlier steer",
                        offset + 1 + operation.retired_steers as usize
                    )));
                }
                previous_model_call_index = Some(current);
            }
            None => saw_unbound_steer = true,
        }
    }
    if matches!(operation.status, OperationStatus::Completed { .. }) {
        ensure_completed_steers_consumed(operation_id, operation)?;
    }
    if matches!(
        &operation.status,
        OperationStatus::Cancelled { checkpoint: None }
    ) && operation.cancellation_requires_checkpoint()
    {
        return Err(Error::InvalidState(format!(
            "started operation `{operation_id}` was cancelled without a checkpoint"
        )));
    }
    Ok(())
}

fn ensure_completed_steers_consumed(operation_id: &str, operation: &OperationState) -> Result<()> {
    for (offset, steer) in operation.steers.iter().enumerate() {
        let steer_index = offset + 1 + operation.retired_steers as usize;
        let model_call_index = steer.model_call_index.ok_or_else(|| {
            Error::InvalidState(format!(
                "operation `{operation_id}` completed with unbound steer {steer_index}"
            ))
        })?;
        let step_id = format!("model-{model_call_index}");
        let consumed = model_call_index <= operation.retired_model_calls
            || operation.steps.get(&step_id).is_some_and(|step| {
                step.kind == "model_call" && matches!(step.status, StepStatus::Completed(_))
            });
        if !consumed {
            return Err(Error::InvalidState(format!(
                "operation `{operation_id}` completed before steer {steer_index} was consumed by `{step_id}`"
            )));
        }
    }
    Ok(())
}

impl Transition {
    fn operation_id(&self) -> Option<&str> {
        match self {
            Self::ExecutionAdvanced { operation_id, .. }
            | Self::OperationAccepted { operation_id, .. }
            | Self::StepStarted { operation_id, .. }
            | Self::StepCompleted { operation_id, .. }
            | Self::SteerAccepted { operation_id, .. }
            | Self::SteerBound { operation_id, .. }
            | Self::SteerWithdrawn { operation_id, .. }
            | Self::OperationCompleted { operation_id, .. }
            | Self::OperationFailed { operation_id, .. }
            | Self::OperationCancelled { operation_id, .. } => Some(operation_id),
            Self::CheckpointCommitted { .. } => None,
        }
    }
}

fn ensure_nonempty(value: &str, name: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(Error::InvalidState(format!("{name} must not be empty")));
    }
    Ok(())
}
