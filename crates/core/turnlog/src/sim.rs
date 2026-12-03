use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    HoldForgetsAnswer,
    HoldPrunesUnsettled,
    PlacedInline,
    FencedServesReads,
    CellRootsSkipped,
    HostUnbounded,
    HostBoundIgnored,
    ReadsUnbounded,
    AnswersUnbounded,
    ChainMemberDropped,
    ResidentUntilSnapshot,
    UnindexedPinsPages,
    PlacedStayResident,
    FinishedKeepsPrompt,
    SealedRelowered,
    FactsResident,
    CacheNeverDue,
    ScopedInputLowered,
    BlobsResident,
    CacheInline,
    OpenMigrates,
    PrepareMigrates,
    ConflictSkipsReadBack,
    RetrySkipsReadBack,
    ScansUnbatched,
    SnapshotResetsRecovery,
    AbandonRunningJob,
    WritesUnreleasedFormat,
    OwnRowFences,
    GroupCommitOff,
    QueueDeadlineFixed,
    QueueRunsDropped,
    QueuedUntyped,
    FactsScanOnWriter,
    QueueDepthUncounted,
    SettleReloadsLog,
    AdoptionRescans,
    AdoptionRaceFails,
    LegacyOpenRaceFails,
    LegacyOpenUnbounded,
    WarmLoadsHistory,
    ReadKeepsWarm,
    StoredKeySectionsAccumulate,
    StoredKeyReadsOldSections,
    SessionReadsLastSection,
    WarmOwnerWritesDelta,
    DeclinedTrialWarms,
    EstimatedTrialWrites,
    ReadsPerJob,
    ArchiveKeepsHead,
    RangesPerStatement,
    RetiredInline,
    RootUnpaged,
    InteriorUnshared,
    RetiredRunsUnmerged,
    RetiredMergeDrops,
    RunKeepsTurns,
    GroupsUnpaged,
    GroupLeavesUnread,
    RangesChunked,
    SectionLeavesUnread,
    RangesTextOrder,
    PlainsUnkept,
    PlainsKeptAfterLoad,
    DecodedKeptIdle,
    CachesUncounted,
    OptInIgnored,
    CheckpointPlainInsert,
    HostUntyped,
    UnwrittenLayoutAccepted,
    BlobsUnpaged,
    ColdArchiveIndexed,
    RespondedUnsnapshotted,
    SealUnverified,
    PartsSnapshotted,
    ContentRefUngated,
    IndexRunsUnmerged,
    IndexRunsWhole,
    RunsCooledEager,
    IndexRunsOldestWins,
    SnapshotCostIgnored,
    ReadRowsHeld,
    PlainsUnshared,
    StaleReadsUnfenced,
    AppendsIntoHoles,
    ExtendsPastNext,
    SplitReadsBoundWhole,
    LoadReadsDropped,
    HeldChainsUncounted,
    LeavesResident,
    BatchReadsDropped,
    RetiredPrintsIgnored,
    BlobsRescanned,
    CacheRescanned,
    ReleasedBlobsEmpty,
    LinkerFlushesLines,
    EmptyChainResumed,
    ShelvedKeysWhole,
    UnindexedInteriorsUnloaded,
    EstimatePerCommitPages,
    EstimatedDeclinesUnmeasured,
    EstimatedDeclineMeasuredOnce,
    ReopenScansHistory,
    FactsUnsealed,
    DeclineKeepsCommitSize,
    EvictOmitsBaseHeld,
    LoadsDecodedWhole,
    ModelOutUncounted,
    BlobRunsSkipped,
    RecordOwnersSought,
    SealedFactsHeld,
    SealedFactsLate,
    SealedTierKept,
    HeldChainsUnbounded,
    LargeSealUnreported,
    MigratedRefsKept,
    MigratedIndexKept,
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);
thread_local! {
    static FORCED: std::cell::Cell<Option<crate::Format>> = const { std::cell::Cell::new(None) };
    static PAGING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BLOBBING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RUNNING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RESPONDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static REFERRING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BLOB_RUNS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BLOB_RUNS_WITHHELD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INTERIOR_PAGES: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static FETCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static BLOBS_RESCANNED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static CACHES_RESCANNED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static FACTS_PLAIN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ARCHIVED_PAST: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static TAIL_PAST: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ARCHIVES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ACCUMULATED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static HELD_CHAINS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static LARGE_SEAL: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static LARGE_SEALS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static LARGE_SEALS_REPORTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static LINKED_DECODES: std::cell::RefCell<Option<BTreeMap<u64, u64>>> = const { std::cell::RefCell::new(None) };
}

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}

pub fn force(format: Option<crate::Format>) {
    FORCED.set(format);
    assert_eq!(
        FORCED.get(),
        format,
        "a seed's thread holds the format it forced"
    );
}

pub(crate) fn forced() -> Option<crate::Format> {
    FORCED.get()
}

pub fn accumulate_stored_keys(accumulated: bool) {
    ACCUMULATED.set(accumulated);
    assert_eq!(
        ACCUMULATED.get(),
        accumulated,
        "a seed's thread holds the stored key writes it chose"
    );
}

pub(crate) fn accumulated() -> bool {
    ACCUMULATED.get()
}

#[must_use]
pub fn stored_key_sections_max(fold: &crate::Fold) -> usize {
    fold.stored_key_sections_max()
}

#[must_use]
pub fn owner_sections_max(fold: &crate::Fold) -> usize {
    fold.owner_sections_max()
}

pub fn release_paged_root(released: bool) {
    PAGING.set(released);
    assert_eq!(
        PAGING.get(),
        released,
        "a seed's thread holds the paged root it released"
    );
}

#[must_use]
pub fn root_bytes(stored: &[(u64, String)]) -> u64 {
    let Some(start) = stored
        .iter()
        .rposition(|(_, body)| body.starts_with(crate::codec::SNAPSHOT))
    else {
        return 0;
    };
    let end = stored[start + 1..]
        .iter()
        .take_while(|(_, body)| body.starts_with(crate::codec::PART))
        .count()
        + start
        + 1;
    let records = |rows: &[(u64, String)]| {
        crate::rows(rows)
            .unwrap_or_else(|error| panic!("a turn log row does not decode: {error}"))
            .iter()
            .flat_map(|row| {
                row.records()
                    .unwrap_or_else(|error| panic!("a turn log row does not decode: {error}"))
            })
            .collect::<Vec<_>>()
    };
    let Some((row, rows)) =
        records(&stored[start..end])
            .into_iter()
            .find_map(|record| match record {
                crate::Record::Root { row, rows } => Some((row, rows)),
                _ => None,
            })
    else {
        return 0;
    };
    let root = stored
        .iter()
        .filter(|(seq, _)| (row..row + rows).contains(seq))
        .cloned()
        .collect::<Vec<_>>();
    records(&root)
        .iter()
        .map(|record| serde_json::to_string(record).map_or(0, |line| line.len() as u64 + 1))
        .sum()
}

#[must_use]
pub fn held_chains_peak() -> u64 {
    HELD_CHAINS.replace(0)
}

pub(crate) fn chains_held(bytes: u64) {
    HELD_CHAINS.set(HELD_CHAINS.get().max(bytes));
}

pub fn count_linked_decodes() {
    LINKED_DECODES.with_borrow_mut(|decodes| *decodes = Some(BTreeMap::new()));
}

pub fn linked_decodes() -> (u64, u64) {
    LINKED_DECODES.with_borrow_mut(|decodes| {
        decodes.take().map_or((0, 0), |decodes| {
            (decodes.values().sum(), decodes.len() as u64)
        })
    })
}

pub(crate) fn decoded_linked(seq: u64) {
    LINKED_DECODES.with_borrow_mut(|decodes| {
        if let Some(decodes) = decodes {
            *decodes.entry(seq).or_default() += 1;
        }
    });
}

pub(crate) fn archived(suffix_bytes: usize, bound_bytes: usize) {
    ARCHIVES.set(ARCHIVES.get() + 1);
    let past = suffix_bytes.saturating_sub(bound_bytes) as u64;
    ARCHIVED_PAST.set(ARCHIVED_PAST.get().max(past));
}

#[must_use]
pub fn archived_past() -> (u64, u64) {
    (ARCHIVES.replace(0), ARCHIVED_PAST.replace(0))
}

pub fn bound_large_seals(bytes: Option<usize>) {
    assert!(bytes != Some(0), "a large seal writes at least one byte");
    LARGE_SEAL.set(bytes);
    LARGE_SEALS.set(0);
    LARGE_SEALS_REPORTED.set(0);
}

pub(crate) fn large_seal_bytes() -> Option<usize> {
    LARGE_SEAL.get()
}

pub(crate) fn sealed(written: usize, bound: usize) {
    assert!(written > 0, "a seal writes its snapshot");
    assert!(bound > 0, "the large seal bound passes an empty seal");
    if written > bound {
        LARGE_SEALS.set(LARGE_SEALS.get() + 1);
    }
}

pub(crate) fn large_seal_reported(written: usize, bound: usize) {
    assert!(
        written > bound,
        "a reported seal is past the large seal bound"
    );
    LARGE_SEALS_REPORTED.set(LARGE_SEALS_REPORTED.get() + 1);
    assert!(
        LARGE_SEALS_REPORTED.get() <= LARGE_SEALS.get(),
        "every reported seal is a large one"
    );
}

#[must_use]
pub fn large_seals() -> (u64, u64) {
    (LARGE_SEALS.replace(0), LARGE_SEALS_REPORTED.replace(0))
}

pub(crate) fn snapshot_ended(tail: usize, due: usize) {
    let past = tail.saturating_sub(due) as u64;
    assert!(due > 0, "a snapshot falls due past an empty tail");
    TAIL_PAST.set(TAIL_PAST.get().max(past));
    assert!(
        TAIL_PAST.get() >= past,
        "the longest tail past its due point holds this one"
    );
}

#[must_use]
pub fn tail_past() -> u64 {
    TAIL_PAST.replace(0)
}

#[must_use]
pub fn fetches() -> u64 {
    FETCHES.get()
}

pub(crate) fn fetched() {
    FETCHES.set(FETCHES.get() + 1);
}

pub fn blobs_rescanned() -> u64 {
    BLOBS_RESCANNED.replace(0)
}

pub(crate) fn blob_rescanned() {
    BLOBS_RESCANNED.set(BLOBS_RESCANNED.get() + 1);
}

pub fn caches_rescanned() -> u64 {
    CACHES_RESCANNED.replace(0)
}

pub(crate) fn cache_rescanned() {
    CACHES_RESCANNED.set(CACHES_RESCANNED.get() + 1);
}

pub fn facts_plain_read() -> u64 {
    FACTS_PLAIN.replace(0)
}

pub(crate) fn facts_plain(bytes: u64) {
    FACTS_PLAIN.set(FACTS_PLAIN.get() + bytes);
}

pub fn release_paged_blobs(released: bool) {
    BLOBBING.set(released);
    assert_eq!(
        BLOBBING.get(),
        released,
        "a seed's thread holds the paged blob index it released"
    );
}

pub fn release_model_out_refs(released: bool) {
    REFERRING.set(released);
    assert_eq!(
        REFERRING.get(),
        released,
        "a seed's thread holds the model output references it released"
    );
}

/// Writes the base index instead of blob runs on this thread even where blob_runs is written by
/// default, for a case that exercises plain index runs.
pub fn withhold_blob_runs(withheld: bool) {
    BLOB_RUNS_WITHHELD.set(withheld);
}

pub(crate) fn withheld(layout: crate::Layout) -> bool {
    layout == crate::Layout::BlobRuns && BLOB_RUNS_WITHHELD.get()
}

pub fn release_blob_runs(released: bool) {
    BLOB_RUNS.set(released);
    assert_eq!(
        BLOB_RUNS.get(),
        released,
        "a seed's thread holds the blob runs it released"
    );
}

pub fn release_response_parts(released: bool) {
    RESPONDING.set(released);
    assert_eq!(
        RESPONDING.get(),
        released,
        "a seed's thread holds the response parts it released"
    );
}

pub fn release_index_runs(released: bool) {
    RUNNING.set(released);
    assert_eq!(
        RUNNING.get(),
        released,
        "a seed's thread holds the index runs it released"
    );
}

pub fn split_interiors(pages: Option<usize>) {
    assert!(
        pages != Some(0),
        "an index interior lists at least one page"
    );
    INTERIOR_PAGES.set(pages);
}

pub(crate) fn interior_pages() -> Option<usize> {
    INTERIOR_PAGES.get()
}

pub(crate) fn released(layout: crate::Layout) -> bool {
    assert!(
        crate::Layout::ALL.contains(&layout),
        "a released layout is registered"
    );
    match layout {
        crate::Layout::PagedRoot => PAGING.get(),
        crate::Layout::PagedBlobs => BLOBBING.get(),
        crate::Layout::ResponseParts => RESPONDING.get(),
        crate::Layout::ModelOutRefs => REFERRING.get(),
        crate::Layout::IndexRuns => RUNNING.get(),
        crate::Layout::BlobRuns => BLOB_RUNS.get(),
    }
}

pub async fn open(
    host: std::sync::Arc<dyn crate::LogHost>,
    scope: impl Into<std::sync::Arc<str>>,
) -> Result<crate::TurnLog, nanocode_durability_core::StoreError> {
    crate::TurnLog::open(host, scope).await
}

pub async fn follow(
    host: std::sync::Arc<dyn crate::LogHost>,
    scope: impl Into<std::sync::Arc<str>>,
) -> Result<crate::Follower, nanocode_durability_core::StoreError> {
    crate::TurnLog::follow(host, scope).await
}

pub async fn claim(
    follower: crate::Follower,
) -> Result<crate::TurnLog, nanocode_durability_core::StoreError> {
    follower.claim().await
}

pub struct Placement {
    pub restart: bool,
    pub lines: Vec<Vec<u8>>,
}

pub fn linked_matches(placements: &[Placement]) -> Result<u64, String> {
    let mut streamed = crate::codec::History::default();
    let mut whole = crate::codec::History::default();
    let mut compared = 0;
    for (seq, placement) in (1_u64..).zip(placements) {
        let keyframe = match streamed.keyframe() {
            Some(keyframe) if !placement.restart => keyframe,
            _ => seq,
        };
        let back = seq - keyframe;
        let plain = placement.lines.concat();
        let (body, state) = crate::codec::link(&whole, keyframe, back, &plain)
            .map_err(|error| format!("placement {seq}: linking it whole failed: {error}"))?;
        let mut linker = crate::codec::Linker::new(&streamed, keyframe, back)
            .map_err(|error| format!("placement {seq}: opening its linker failed: {error}"))?;
        for line in &placement.lines {
            linker
                .write(line)
                .map_err(|error| format!("placement {seq}: streaming a line failed: {error}"))?;
        }
        let linked = linker
            .finish()
            .map_err(|error| format!("placement {seq}: finishing its linker failed: {error}"))?;
        if linked.body != body {
            return Err(format!(
                "placement {seq} of {} lines and {} plain bytes streams a {}-char linked row where linking it whole writes {} chars",
                placement.lines.len(),
                plain.len(),
                linked.body.len(),
                body.len()
            ));
        }
        if linked.plain_bytes != plain.len() || linked.state.position() != state.position() {
            return Err(format!(
                "placement {seq} streams {} plain bytes to position {}, not {} to {}",
                linked.plain_bytes,
                linked.state.position(),
                plain.len(),
                state.position()
            ));
        }
        whole.link(keyframe, &plain);
        whole.resume_chain(keyframe, state);
        streamed.link_tail(keyframe, &linked.tail, linked.plain_bytes);
        streamed.resume_chain(keyframe, linked.state);
        if streamed.chained(keyframe) != whole.chained(keyframe)
            || streamed.chain_bytes() != whole.chain_bytes()
        {
            return Err(format!(
                "placement {seq} leaves a streamed chain of {} bytes where the whole one holds {}",
                streamed.chain_bytes(),
                whole.chain_bytes()
            ));
        }
        compared += 1;
    }
    assert_eq!(
        compared,
        placements.len() as u64,
        "every placement is compared"
    );
    Ok(compared)
}

#[must_use]
pub fn stamped(stamp: crate::Stamp, body: &str) -> String {
    crate::formats::stamp_row(stamp, body)
}
