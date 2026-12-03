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
    ChildScopeIrreversible,
    AdoptionRescans,
    AdoptionRaceFails,
    ChildKeyFullPath,
    LegacyOpenRaceFails,
    LegacyOpenUnbounded,
    WarmLoadsHistory,
    ReadKeepsWarm,
    StoredKeySectionsAccumulate,
    StoredKeyReadsOldSections,
    SessionReadsLastSection,
    WarmOwnerWritesDelta,
    DeclinedTrialWarms,
    CompactionSkipsDrop,
    CompactionDropsRetired,
    CompactedReadsEmpty,
    EstimatedTrialWrites,
    SegmentEndsIgnored,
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
    IndexRunsOldestWins,
    SnapshotCostIgnored,
    ReadRowsHeld,
    PlainsUnshared,
    AheadInline,
    AheadUnskipped,
    StaleReadsUnfenced,
    AppendsIntoHoles,
    AheadLinked,
    AheadAdmitted,
    ExtendsPastNext,
    AheadRewritten,
    AheadLandedEarly,
    AheadEdited,
    AheadOrphaned,
    SplitReadsBoundWhole,
    LoadReadsDropped,
    HeldChainsUncounted,
    LeavesResident,
    BatchReadsDropped,
    RetiredPrintsIgnored,
    BlobsRescanned,
    CacheRescanned,
    FactRowsIgnored,
    FactRowsUnlisted,
    ReleasedBlobsEmpty,
    LinkerFlushesLines,
    EmptyChainResumed,
    ShelvedKeysWhole,
    UnindexedInteriorsUnloaded,
    EstimatePerCommitPages,
    EstimatedDeclinesUnmeasured,
    DeclineKeepsCommitSize,
    EvictOmitsBaseHeld,
    LoadsDecodedWhole,
    ModelOutUncounted,
    BlobRunsSkipped,
}

#[derive(Clone, Copy)]
struct WrittenRow {
    end: u64,
    first: u64,
    last: u64,
}

type WrittenRows = BTreeMap<String, BTreeMap<u64, WrittenRow>>;

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);
thread_local! {
    static FORCED: std::cell::Cell<Option<crate::Format>> = const { std::cell::Cell::new(None) };
    static RELEASED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static COMPACTING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static ENDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static PAGING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INDEXING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BLOBBING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RUNNING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RESPONDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static REFERRING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static AHEAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BLOB_RUNS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FACT_ROWS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INTERIOR_PAGES: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static FACT_ROWS_WRITTEN: std::cell::RefCell<WrittenRows> = const { std::cell::RefCell::new(BTreeMap::new()) };
    static FACT_ROWS_STRAYED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static FACT_ROWS_TAKEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static APPENDED_MAX: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static APPENDS_AHEAD: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static BODIES_REWRITTEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ROWS_UNPOINTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ORPHANS: std::cell::RefCell<BTreeMap<String, BTreeMap<u64, u64>>> = const { std::cell::RefCell::new(BTreeMap::new()) };
    static ORPHAN_ROWS_SCANNED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static SEGMENT_ROWS_PAST_END: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static FETCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static BLOBS_RESCANNED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static CACHES_RESCANNED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static FACTS_PLAIN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ARCHIVED_PAST: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static TAIL_PAST: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ARCHIVES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ACCUMULATED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static HELD_CHAINS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static LINKED_DECODES: std::cell::RefCell<BTreeMap<u64, u64>> = const { std::cell::RefCell::new(BTreeMap::new()) };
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

pub fn release_layouts(released: bool) {
    RELEASED.set(released);
    assert_eq!(
        RELEASED.get(),
        released,
        "a seed's thread holds the layouts it released"
    );
}

pub fn release_compaction(released: bool) {
    COMPACTING.set(released);
    assert_eq!(
        COMPACTING.get(),
        released,
        "a seed's thread holds the compaction it released"
    );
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

pub fn release_segment_ends(released: bool) {
    ENDING.set(released);
    assert_eq!(
        ENDING.get(),
        released,
        "a seed's thread holds the segment ends it released"
    );
}

#[must_use]
pub fn segment_rows_past_ends() -> u64 {
    SEGMENT_ROWS_PAST_END.get()
}

pub(crate) fn segment_rows_past_end(rows: u64) {
    SEGMENT_ROWS_PAST_END.set(SEGMENT_ROWS_PAST_END.get() + rows);
}

#[must_use]
pub fn held_chains_peak() -> u64 {
    HELD_CHAINS.replace(0)
}

pub(crate) fn chains_held(bytes: u64) {
    HELD_CHAINS.set(HELD_CHAINS.get().max(bytes));
}

pub fn linked_decodes() -> (u64, u64) {
    LINKED_DECODES.with_borrow_mut(|decodes| {
        let counted = (decodes.values().sum(), decodes.len() as u64);
        decodes.clear();
        counted
    })
}

pub(crate) fn decoded_linked(seq: u64) {
    LINKED_DECODES.with_borrow_mut(|decodes| *decodes.entry(seq).or_default() += 1);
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

pub fn release_finished_index(released: bool) {
    INDEXING.set(released);
    assert_eq!(
        INDEXING.get(),
        released,
        "a seed's thread holds the finished turn index it released"
    );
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

pub fn release_fact_rows(released: bool) {
    FACT_ROWS.set(released);
    assert_eq!(
        FACT_ROWS.get(),
        released,
        "a seed's thread holds the fact row index it released"
    );
}

pub fn forget_fact_rows() {
    FACT_ROWS_WRITTEN.with_borrow_mut(BTreeMap::clear);
    FACT_ROWS_STRAYED.set(0);
    FACT_ROWS_TAKEN.set(0);
    assert!(
        FACT_ROWS_WRITTEN.with_borrow(BTreeMap::is_empty),
        "a forgotten log holds no written fact rows"
    );
}

pub(crate) fn fact_row_written(scope: &str, rows: std::ops::Range<u64>, first: u64, last: u64) {
    assert!(!rows.is_empty(), "a written fact row spans a row");
    assert!(first <= last, "a written fact row holds a fact");
    FACT_ROWS_WRITTEN.with_borrow_mut(|written| {
        written.entry(scope.to_owned()).or_default().insert(
            rows.start,
            WrittenRow {
                end: rows.end,
                first,
                last,
            },
        );
    });
}

pub(crate) fn fact_rows_read(
    scope: &str,
    rows: &[(u64, String)],
    wanted: impl Fn(u64, u64) -> bool,
) {
    let strayed = FACT_ROWS_WRITTEN.with_borrow(|written| {
        let held = written.get(scope);
        rows.iter()
            .filter(|(seq, _)| {
                !held.is_some_and(|held| {
                    held.range(..=*seq)
                        .next_back()
                        .is_some_and(|(_, row)| *seq < row.end && wanted(row.first, row.last))
                })
            })
            .count() as u64
    });
    FACT_ROWS_STRAYED.set(FACT_ROWS_STRAYED.get() + strayed);
    FACT_ROWS_TAKEN.set(FACT_ROWS_TAKEN.get() + rows.len() as u64);
}

#[must_use]
pub fn fact_rows_strayed() -> (u64, u64) {
    (FACT_ROWS_STRAYED.replace(0), FACT_ROWS_TAKEN.replace(0))
}

pub fn release_blob_runs(released: bool) {
    BLOB_RUNS.set(released);
    assert_eq!(
        BLOB_RUNS.get(),
        released,
        "a seed's thread holds the blob runs it released"
    );
}

pub fn release_written_ahead(released: bool) {
    AHEAD.set(released);
    assert_eq!(
        AHEAD.get(),
        released,
        "a seed's thread holds the rows written ahead it released"
    );
}

#[must_use]
pub fn appended_max() -> u64 {
    APPENDED_MAX.replace(0)
}

pub fn appends_ahead() -> u64 {
    APPENDS_AHEAD.get()
}

pub(crate) fn appended_ahead() {
    APPENDS_AHEAD.set(APPENDS_AHEAD.get() + 1);
}

#[must_use]
pub fn bodies_rewritten() -> u64 {
    BODIES_REWRITTEN.replace(0)
}

#[must_use]
pub fn orphan_rows_scanned() -> u64 {
    ORPHAN_ROWS_SCANNED.replace(0)
}

pub fn forget_orphans() {
    ORPHANS.with_borrow_mut(BTreeMap::clear);
    ORPHAN_ROWS_SCANNED.set(0);
    assert!(
        ORPHANS.with_borrow(BTreeMap::is_empty),
        "a forgotten log holds no orphaned rows"
    );
}

pub(crate) fn orphaned(scope: &str, rows: std::ops::Range<u64>) {
    assert!(!rows.is_empty(), "an orphaned run holds a row");
    ORPHANS.with_borrow_mut(|orphans| {
        let runs = orphans.entry(scope.to_owned()).or_default();
        let end = runs.entry(rows.start).or_insert(rows.end);
        *end = (*end).max(rows.end);
    });
}

pub(crate) fn unorphaned(scope: &str, from: u64) {
    ORPHANS.with_borrow_mut(|orphans| {
        if let Some(runs) = orphans.get_mut(scope) {
            runs.remove(&from);
        }
    });
}

pub(crate) fn scanned(scope: &str, rows: &[(u64, String)]) {
    let orphan = ORPHANS.with_borrow(|orphans| {
        let Some(runs) = orphans.get(scope) else {
            return 0;
        };
        rows.iter()
            .filter(|(seq, _)| {
                runs.range(..=*seq)
                    .next_back()
                    .is_some_and(|(_, end)| *seq < *end)
            })
            .count() as u64
    });
    let before = ORPHAN_ROWS_SCANNED.get();
    ORPHAN_ROWS_SCANNED.set(before + orphan);
    assert!(
        ORPHAN_ROWS_SCANNED.get() >= before,
        "scanned orphan rows add up"
    );
}

#[must_use]
pub fn segment_rows_unpointed() -> u64 {
    ROWS_UNPOINTED.replace(0)
}

pub(crate) fn unpointed_rows(rows: u64) {
    let before = ROWS_UNPOINTED.get();
    ROWS_UNPOINTED.set(before + rows);
    assert!(ROWS_UNPOINTED.get() >= before, "unpointed rows add up");
}

pub(crate) fn body_rewritten() {
    let before = BODIES_REWRITTEN.get();
    BODIES_REWRITTEN.set(before + 1);
    assert!(BODIES_REWRITTEN.get() > before, "a rewritten body counts");
}

pub(crate) fn appended(bytes: usize) {
    let bytes = bytes as u64;
    APPENDED_MAX.set(APPENDED_MAX.get().max(bytes));
    assert!(
        APPENDED_MAX.get() >= bytes,
        "the largest append covers this one"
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
        crate::Layout::ChildScopes => RELEASED.get(),
        crate::Layout::Compacted => COMPACTING.get(),
        crate::Layout::SegmentEnds => ENDING.get(),
        crate::Layout::PagedRoot => PAGING.get(),
        crate::Layout::FinishedIndex => INDEXING.get(),
        crate::Layout::PagedBlobs => BLOBBING.get(),
        crate::Layout::ResponseParts => RESPONDING.get(),
        crate::Layout::ModelOutRefs => REFERRING.get(),
        crate::Layout::IndexRuns => RUNNING.get(),
        crate::Layout::WrittenAhead => AHEAD.get(),
        crate::Layout::FactRows => FACT_ROWS.get(),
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
