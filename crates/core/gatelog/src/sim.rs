use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    ChecksumSkipped,
    TornAccepted,
    EntryRewritten,
    SqlFenceUnchecked,
    SqlGateSplit,
    ClosedThinkingWritten,
    ShardAcksBeforeFlush,
    ShardRowPerFrame,
    ShardIndexStale,
    SpillDropsBeforePut,
    PackIndexOffByOne,
    SpillDeletesRows,
    SqliteDuplicateCommitted,
    SqliteFenceUnchecked,
    SqliteUncertainRetried,
    CompactionValuesDropped,
    CompactionCloseDropped,
    GateVersionForgotten,
    FileTornTrusted,
    FileAckBeforeSync,
    FileRotationSkipped,
    SqlLogDeferredBaseDropped,
    FileRecordsShared,
    FileSnapshotRefused,
    TableBeforeRelease,
    SoleLiveTip,
    TemplateMarkIgnored,
}

impl Mutation {
    pub const ALL: [Self; 27] = [
        Self::ChecksumSkipped,
        Self::TornAccepted,
        Self::EntryRewritten,
        Self::SqlFenceUnchecked,
        Self::SqlGateSplit,
        Self::ClosedThinkingWritten,
        Self::ShardAcksBeforeFlush,
        Self::ShardRowPerFrame,
        Self::ShardIndexStale,
        Self::SpillDropsBeforePut,
        Self::PackIndexOffByOne,
        Self::SpillDeletesRows,
        Self::SqliteDuplicateCommitted,
        Self::SqliteFenceUnchecked,
        Self::SqliteUncertainRetried,
        Self::CompactionValuesDropped,
        Self::CompactionCloseDropped,
        Self::GateVersionForgotten,
        Self::FileTornTrusted,
        Self::FileAckBeforeSync,
        Self::FileRotationSkipped,
        Self::SqlLogDeferredBaseDropped,
        Self::FileRecordsShared,
        Self::FileSnapshotRefused,
        Self::TableBeforeRelease,
        Self::SoleLiveTip,
        Self::TemplateMarkIgnored,
    ];

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ChecksumSkipped => "checksum_skipped",
            Self::TornAccepted => "torn_accepted",
            Self::EntryRewritten => "entry_rewritten",
            Self::SqlFenceUnchecked => "sql_fence_unchecked",
            Self::SqlGateSplit => "sql_gate_split",
            Self::ClosedThinkingWritten => "closed_thinking_written",
            Self::ShardAcksBeforeFlush => "shard_acks_before_flush",
            Self::ShardRowPerFrame => "shard_row_per_frame",
            Self::ShardIndexStale => "shard_index_stale",
            Self::SpillDropsBeforePut => "spill_drops_before_put",
            Self::PackIndexOffByOne => "pack_index_off_by_one",
            Self::SpillDeletesRows => "spill_deletes_rows",
            Self::SqliteDuplicateCommitted => "sqlite_duplicate_committed",
            Self::SqliteFenceUnchecked => "sqlite_fence_unchecked",
            Self::SqliteUncertainRetried => "sqlite_uncertain_retried",
            Self::CompactionValuesDropped => "compaction_values_dropped",
            Self::CompactionCloseDropped => "compaction_close_dropped",
            Self::GateVersionForgotten => "gate_version_forgotten",
            Self::FileTornTrusted => "file_torn_trusted",
            Self::FileAckBeforeSync => "file_ack_before_sync",
            Self::FileRotationSkipped => "file_rotation_skipped",
            Self::SqlLogDeferredBaseDropped => "sql_log_deferred_base_dropped",
            Self::FileRecordsShared => "file_records_shared",
            Self::FileSnapshotRefused => "file_snapshot_refused",
            Self::TableBeforeRelease => "table_before_release",
            Self::SoleLiveTip => "sole_live_tip",
            Self::TemplateMarkIgnored => "template_mark_ignored",
        }
    }

    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|mutation| mutation.name() == name)
    }
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}

std::thread_local! {
    static FORMATS_RELEASED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Lets this thread's writers write every registered gate record version, as a build would once
/// the newest one is released and deployed; production threads never call it.
pub fn release_formats(released: bool) {
    FORMATS_RELEASED.set(released);
    assert_eq!(
        FORMATS_RELEASED.get(),
        released,
        "a seed's thread holds the gate log formats it released"
    );
}

pub(crate) fn formats_released() -> bool {
    FORMATS_RELEASED.get()
}
