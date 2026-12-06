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
    SqlLogDeferredBaseDropped,
    TableBeforeRelease,
    SoleLiveTip,
    TemplateMarkIgnored,
    SnapshotBeforeRelease,
    SnapshotColdUnchecked,
    SnapshotPlainUnchecked,
    SnapshotLiftedIdsUnseen,
    SnapshotChunkUnchecked,
    SnapshotChunkGeneration,
    SnapshotChunkMissing,
    AtRiskRoundsIgnored,
    AtRiskCancelDropsCost,
    SnapshotChunkKeysUnindexed,
    DeltaCheckSkipped,
    DeltaKeyframeSkipped,
    DeltaCompactionChained,
    SnapshotTailsUnplaced,
    SpillUnprobed,
    ColdSealTakesAll,
    TemplateDictUnshipped,
    SectionsUnpaged,
    RowsUnretired,
    RowsCopied,
}

impl Mutation {
    pub const ALL: [Self; 42] = [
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
        Self::SqlLogDeferredBaseDropped,
        Self::TableBeforeRelease,
        Self::SoleLiveTip,
        Self::TemplateMarkIgnored,
        Self::SnapshotBeforeRelease,
        Self::SnapshotColdUnchecked,
        Self::SnapshotPlainUnchecked,
        Self::SnapshotLiftedIdsUnseen,
        Self::SnapshotChunkUnchecked,
        Self::SnapshotChunkGeneration,
        Self::SnapshotChunkMissing,
        Self::AtRiskRoundsIgnored,
        Self::AtRiskCancelDropsCost,
        Self::SnapshotChunkKeysUnindexed,
        Self::DeltaCheckSkipped,
        Self::DeltaKeyframeSkipped,
        Self::DeltaCompactionChained,
        Self::SnapshotTailsUnplaced,
        Self::SpillUnprobed,
        Self::ColdSealTakesAll,
        Self::TemplateDictUnshipped,
        Self::SectionsUnpaged,
        Self::RowsUnretired,
        Self::RowsCopied,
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
            Self::SqlLogDeferredBaseDropped => "sql_log_deferred_base_dropped",
            Self::TableBeforeRelease => "table_before_release",
            Self::SoleLiveTip => "sole_live_tip",
            Self::TemplateMarkIgnored => "template_mark_ignored",
            Self::SnapshotBeforeRelease => "snapshot_before_release",
            Self::SnapshotColdUnchecked => "snapshot_cold_unchecked",
            Self::SnapshotPlainUnchecked => "snapshot_plain_unchecked",
            Self::SnapshotLiftedIdsUnseen => "snapshot_lifted_ids_unseen",
            Self::SnapshotChunkUnchecked => "snapshot_chunk_unchecked",
            Self::SnapshotChunkGeneration => "snapshot_chunk_generation",
            Self::SnapshotChunkMissing => "snapshot_chunk_missing",
            Self::AtRiskRoundsIgnored => "at_risk_rounds_ignored",
            Self::AtRiskCancelDropsCost => "at_risk_cancel_drops_cost",
            Self::SnapshotChunkKeysUnindexed => "snapshot_chunk_keys_unindexed",
            Self::DeltaCheckSkipped => "delta_check_skipped",
            Self::DeltaKeyframeSkipped => "delta_keyframe_skipped",
            Self::DeltaCompactionChained => "delta_compaction_chained",
            Self::SnapshotTailsUnplaced => "snapshot_tails_unplaced",
            Self::SpillUnprobed => "spill_unprobed",
            Self::TemplateDictUnshipped => "template_dict_unshipped",
            Self::ColdSealTakesAll => "cold_seal_takes_all",
            Self::SectionsUnpaged => "sections_unpaged",
            Self::RowsUnretired => "rows_unretired",
            Self::RowsCopied => "rows_copied",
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

static PAGED_SECTIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn paged_section() {
    PAGED_SECTIONS.fetch_add(1, Ordering::AcqRel);
}

pub fn paged_sections() -> u64 {
    PAGED_SECTIONS.load(Ordering::Acquire)
}

static ROWS_LOST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn row_lost() {
    ROWS_LOST.fetch_add(1, Ordering::AcqRel);
}

pub fn rows_lost() -> u64 {
    ROWS_LOST.load(Ordering::Acquire)
}

pub(crate) fn retires_rows() -> bool {
    !mutated(Mutation::RowsUnretired)
}

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}

static SECTIONS_VERIFIED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn verify_sections(verified: bool) {
    SECTIONS_VERIFIED.store(verified, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn sections_verified() -> bool {
    SECTIONS_VERIFIED.load(std::sync::atomic::Ordering::Relaxed)
}

static SNAPSHOT_TURNS_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Lets every session in this process write the fold snapshot turn index before its default
/// flips, for simulators and benchmarks; production processes never call it.
pub fn release_snapshot_turns(released: bool) {
    SNAPSHOT_TURNS_RELEASED.store(released, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn snapshot_turns_released() -> bool {
    SNAPSHOT_TURNS_RELEASED.load(std::sync::atomic::Ordering::Relaxed)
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

static SNAPSHOT_WRITTEN: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

static SNAPSHOT_UNREAD: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

static SNAPSHOTS_INLINE_BELOW: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Sets the snapshot size under which a chunked snapshot keeps every section in its row, for
/// simulators and benchmarks; production processes never call it.
pub fn inline_snapshots_below(bytes: usize) {
    SNAPSHOTS_INLINE_BELOW.store(bytes, std::sync::atomic::Ordering::Release);
}

pub(crate) fn snapshots_inline_below() -> Option<usize> {
    match SNAPSHOTS_INLINE_BELOW.load(std::sync::atomic::Ordering::Acquire) {
        0 => None,
        bytes => Some(bytes),
    }
}

pub fn write_snapshots_at(version: u8) {
    SNAPSHOT_WRITTEN.store(version, std::sync::atomic::Ordering::Release);
}

pub fn read_snapshots_without(version: u8) {
    SNAPSHOT_UNREAD.store(version, std::sync::atomic::Ordering::Release);
}

pub(crate) fn snapshot_written() -> Option<u8> {
    match SNAPSHOT_WRITTEN.load(std::sync::atomic::Ordering::Acquire) {
        0 => None,
        version => Some(version),
    }
}

pub(crate) fn snapshot_unread(version: u8) -> bool {
    SNAPSHOT_UNREAD.load(std::sync::atomic::Ordering::Acquire) == version
}

/// Whether this process's sessions write a fold snapshot version their readers skip, so a reopen
/// replays its gates instead of folding from the snapshot.
pub fn written_snapshot_unread() -> bool {
    snapshot_written().is_some_and(snapshot_unread)
}

static GATE_DELTAS_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Lets sole SQLite stores in this process write delta gate rows before their default flips, for
/// simulators and benchmarks; production processes never call it.
pub fn release_gate_deltas(released: bool) {
    GATE_DELTAS_RELEASED.store(released, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn gate_deltas_released() -> bool {
    GATE_DELTAS_RELEASED.load(std::sync::atomic::Ordering::Relaxed)
}

static CODEX_TURNS_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn release_codex_turns(released: bool) {
    CODEX_TURNS_RELEASED.store(released, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn codex_turns_released() -> bool {
    CODEX_TURNS_RELEASED.load(std::sync::atomic::Ordering::Relaxed)
}

static TEMPLATES_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn release_templates(released: bool) {
    TEMPLATES_RELEASED.store(released, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn templates_released() -> bool {
    TEMPLATES_RELEASED.load(std::sync::atomic::Ordering::Relaxed)
}

static LAZY_SPILL_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn release_lazy_spill(released: bool) {
    LAZY_SPILL_RELEASED.store(released, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn lazy_spill_released() -> bool {
    LAZY_SPILL_RELEASED.load(std::sync::atomic::Ordering::Relaxed)
}

static TURN_COSTS_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn release_turn_costs(released: bool) {
    TURN_COSTS_RELEASED.store(released, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn turn_costs_released() -> bool {
    TURN_COSTS_RELEASED.load(std::sync::atomic::Ordering::Relaxed)
}

static TEMPLATE_DICT_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn release_template_dict(released: bool) {
    TEMPLATE_DICT_RELEASED.store(released, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn template_dict_released() -> bool {
    TEMPLATE_DICT_RELEASED.load(std::sync::atomic::Ordering::Relaxed)
}
