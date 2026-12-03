use std::cell::Cell;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

pub use crate::one_log::legacy::{claim, open};

thread_local! {
    static INDEXED: Cell<bool> = const { Cell::new(false) };
}

pub fn release_indexed(released: bool) {
    INDEXED.set(released);
    assert_eq!(
        INDEXED.get(),
        released,
        "a seed's thread holds the finished turn index it released"
    );
}

pub(crate) fn indexed() -> bool {
    INDEXED.get()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    PartDropped,
    AdoptionSkipsRetired,
    AdoptionSkipsBlobs,
    JobForwarded,
    JobRowsDropped,
    ScopedIntentSkipped,
    FactsUnseenSkipped,
    RecoveryUncounted,
    HoldStaged,
    WakesUnbounded,
    WakeIndexSkipped,
    GateComparesIntentToItself,
    LostUnretried,
    KeepAllEvents,
    ReservationSkipped,
    ReimportAdvances,
    StoreSkipsFence,
    JournalLoadsFinished,
    KeepFinishedTurns,
    AdmissionSkipsHistory,
    StoreLostUnretried,
    JournalLostUnretried,
    ScopeWritesUntagged,
    ScopeStartsAtRowZero,
    FlipOffUnreadable,
    TailUnbounded,
    TailRowsUnbounded,
    OpenPerRequest,
    ResidentDropsBlob,
    LegacyOpenClaims,
    CacheDueIgnoresBlob,
    ClaimSkipsRow,
    AdoptionKeepsHistory,
    AdoptedServesLegacy,
    ReplacedFoldKept,
    SwitchMissesTail,
    HandedOverWrites,
    ServedHandlesPinned,
    AdoptionReadsHistory,
    OverReopensLegacyWriter,
    ClaimIgnoresSeal,
    ChildOnParentLog,
    SpawnBatchSplit,
    UnroutedSpawnsOwn,
    MixedChildRouted,
    ChildSnapshotsEveryRow,
    FacadeOnlyChildScope,
    CellReopenReadsHistory,
    SecondClaimCold,
    ResidentWriteWholeState,
    StoredNeverPruned,
    PrunedBeforeCached,
    SharesMovedWriter,
    ProbeScansHistory,
    FilterFixedSize,
    PagesResident,
    AdoptionLeavesOldWriters,
    DefaultUnbounded,
    ChildLoadsReleaseParent,
    CatalogsDecodedPerLoad,
    FlushSkipped,
}

impl Mutation {
    pub const ALL: [Self; 46] = [
        Self::PartDropped,
        Self::AdoptionSkipsRetired,
        Self::AdoptionSkipsBlobs,
        Self::JobForwarded,
        Self::JobRowsDropped,
        Self::ScopedIntentSkipped,
        Self::FactsUnseenSkipped,
        Self::RecoveryUncounted,
        Self::HoldStaged,
        Self::WakesUnbounded,
        Self::WakeIndexSkipped,
        Self::GateComparesIntentToItself,
        Self::LostUnretried,
        Self::KeepAllEvents,
        Self::ReservationSkipped,
        Self::ReimportAdvances,
        Self::StoreSkipsFence,
        Self::JournalLoadsFinished,
        Self::KeepFinishedTurns,
        Self::AdmissionSkipsHistory,
        Self::StoreLostUnretried,
        Self::JournalLostUnretried,
        Self::ScopeWritesUntagged,
        Self::ScopeStartsAtRowZero,
        Self::TailUnbounded,
        Self::TailRowsUnbounded,
        Self::OpenPerRequest,
        Self::ResidentDropsBlob,
        Self::CacheDueIgnoresBlob,
        Self::AdoptionKeepsHistory,
        Self::ReplacedFoldKept,
        Self::AdoptionReadsHistory,
        Self::ChildSnapshotsEveryRow,
        Self::CellReopenReadsHistory,
        Self::SecondClaimCold,
        Self::ResidentWriteWholeState,
        Self::StoredNeverPruned,
        Self::PrunedBeforeCached,
        Self::SharesMovedWriter,
        Self::ProbeScansHistory,
        Self::FilterFixedSize,
        Self::PagesResident,
        Self::AdoptionLeavesOldWriters,
        Self::DefaultUnbounded,
        Self::ChildLoadsReleaseParent,
        Self::CatalogsDecodedPerLoad,
    ];

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::PartDropped => "part_dropped",
            Self::AdoptionSkipsRetired => "adoption_skips_retired",
            Self::AdoptionSkipsBlobs => "adoption_skips_blobs",
            Self::JobForwarded => "job_forwarded",
            Self::JobRowsDropped => "job_rows_dropped",
            Self::ScopedIntentSkipped => "scoped_intent_skipped",
            Self::FactsUnseenSkipped => "facts_unseen_skipped",
            Self::RecoveryUncounted => "recovery_uncounted",
            Self::HoldStaged => "hold_staged",
            Self::WakesUnbounded => "wakes_unbounded",
            Self::WakeIndexSkipped => "wake_index_skipped",
            Self::GateComparesIntentToItself => "gate_compares_intent_to_itself",
            Self::LostUnretried => "lost_unretried",
            Self::KeepAllEvents => "keep_all_events",
            Self::ReservationSkipped => "reservation_skipped",
            Self::ReimportAdvances => "reimport_advances",
            Self::StoreSkipsFence => "store_skips_fence",
            Self::JournalLoadsFinished => "journal_loads_finished",
            Self::KeepFinishedTurns => "keep_finished_turns",
            Self::AdmissionSkipsHistory => "admission_skips_history",
            Self::StoreLostUnretried => "store_lost_unretried",
            Self::JournalLostUnretried => "journal_lost_unretried",
            Self::ScopeWritesUntagged => "scope_writes_untagged",
            Self::ScopeStartsAtRowZero => "scope_starts_at_row_zero",
            Self::FlipOffUnreadable => "flip_off_unreadable",
            Self::TailUnbounded => "tail_unbounded",
            Self::TailRowsUnbounded => "tail_rows_unbounded",
            Self::OpenPerRequest => "open_per_request",
            Self::ResidentDropsBlob => "resident_drops_blob",
            Self::LegacyOpenClaims => "legacy_open_claims",
            Self::CacheDueIgnoresBlob => "cache_due_ignores_blob",
            Self::ClaimSkipsRow => "claim_skips_row",
            Self::AdoptionKeepsHistory => "adoption_keeps_history",
            Self::AdoptedServesLegacy => "adopted_serves_legacy",
            Self::ReplacedFoldKept => "replaced_fold_kept",
            Self::SwitchMissesTail => "switch_misses_tail",
            Self::HandedOverWrites => "handed_over_writes",
            Self::ServedHandlesPinned => "served_handles_pinned",
            Self::AdoptionReadsHistory => "adoption_reads_history",
            Self::OverReopensLegacyWriter => "over_reopens_legacy_writer",
            Self::ClaimIgnoresSeal => "claim_ignores_seal",
            Self::ChildOnParentLog => "child_on_parent_log",
            Self::SpawnBatchSplit => "spawn_batch_split",
            Self::ChildSnapshotsEveryRow => "child_snapshots_every_row",
            Self::UnroutedSpawnsOwn => "unrouted_spawns_own",
            Self::MixedChildRouted => "mixed_child_routed",
            Self::FacadeOnlyChildScope => "facade_only_child_scope",
            Self::CellReopenReadsHistory => "cell_reopen_reads_history",
            Self::SecondClaimCold => "second_claim_cold",
            Self::ResidentWriteWholeState => "resident_write_whole_state",
            Self::StoredNeverPruned => "stored_never_pruned",
            Self::PrunedBeforeCached => "pruned_before_cached",
            Self::SharesMovedWriter => "shares_moved_writer",
            Self::ProbeScansHistory => "probe_scans_history",
            Self::FilterFixedSize => "filter_fixed_size",
            Self::PagesResident => "pages_resident",
            Self::AdoptionLeavesOldWriters => "adoption_leaves_old_writers",
            Self::DefaultUnbounded => "default_unbounded",
            Self::ChildLoadsReleaseParent => "child_loads_release_parent",
            Self::CatalogsDecodedPerLoad => "catalogs_decoded_per_load",
            Self::FlushSkipped => "flush_skipped",
        }
    }

    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        std::iter::once(Self::None)
            .chain(Self::ALL)
            .find(|mutation| mutation.name() == name)
    }
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);
static SEALED_CLAIMS: AtomicU64 = AtomicU64::new(0);

pub async fn claimed(log: &crate::one_log::OneLog) -> Result<(), crate::durability::StoreError> {
    crate::one_log::legacy::claimed(log).await
}

pub async fn record_child(
    log: &crate::one_log::OneLog,
    state: &str,
) -> Result<(), crate::durability::StoreError> {
    crate::one_log::legacy::recorded_child(log, state).await
}

pub async fn held(log: &crate::one_log::OneLog, held: std::time::Duration) {
    crate::one_log::legacy::held(log, held).await;
}

#[must_use]
pub fn serves(log: &crate::one_log::OneLog) -> bool {
    log.serves()
}

#[must_use]
pub fn kept_plain_bytes(log: &crate::one_log::OneLog) -> u64 {
    log.kept_plain_bytes()
}

pub async fn kept_rows(log: &crate::one_log::OneLog) -> (usize, usize) {
    log.kept_rows().await
}

pub async fn folded_bytes(log: &crate::one_log::OneLog) -> usize {
    log.folded_bytes().await
}

pub async fn cached_rows_bytes(log: &crate::one_log::OneLog) -> usize {
    log.cached_rows_bytes().await
}

#[must_use]
pub fn reads_released(log: &crate::one_log::OneLog) -> u64 {
    log.reads_released()
}

#[must_use]
pub fn child_reads_released(log: &crate::one_log::OneLog, state: &str) -> Option<u64> {
    log.opened_child(state).map(|child| child.reads_released())
}

#[must_use]
pub fn memory_budget(log: &crate::one_log::OneLog) -> Option<nanocode_sync::Budget> {
    log.memory_budget()
}

#[must_use]
pub fn child_memory_budget(
    log: &crate::one_log::OneLog,
    state: &str,
) -> Option<nanocode_sync::Budget> {
    log.opened_child(state)
        .and_then(|child| child.memory_budget())
}

pub(crate) fn claim_landed(sealed: bool) {
    if sealed {
        SEALED_CLAIMS.fetch_add(1, Ordering::SeqCst);
    }
}

#[must_use]
pub fn sealed_claims() -> u64 {
    SEALED_CLAIMS.load(Ordering::SeqCst)
}

pub fn unfence(logs: &crate::thread_scope::ThreadLogs) {
    logs.scopes().fence_adoptions(None);
}

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

#[must_use]
pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}
