use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

static SNAPSHOTS_REFUSED: AtomicU64 = AtomicU64::new(0);

pub fn snapshots_refused() -> u64 {
    SNAPSHOTS_REFUSED.load(Ordering::Acquire)
}

pub fn refused_snapshot() {
    SNAPSHOTS_REFUSED.fetch_add(1, Ordering::AcqRel);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    KvClaimStealsLive,
    KvClaimSkipsGrace,
    CheckMissesFormats,
    ConcurrentSkipsLockTimeout,
    PurgeUnbatched,
    PurgeSkipsDeadline,
    PurgeFinishesEarly,
    FoldStopsAtOwnFact,
    PayloadMissingUntyped,
    RowsCopyDrops,
    RowsDropUnchecked,
    RowsCopyStateUnnamed,
    ContentRefDropped,
    RowsEvictsWritten,
    ChunksCopied,
    StateFormatForgotten,
    MigrationReordered,
    ReadServesAhead,
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}

pub(crate) fn chunks_copied() -> bool {
    mutated(Mutation::ChunksCopied)
}

std::thread_local! {
    static RECORD_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[must_use]
pub fn record_reads() -> u64 {
    RECORD_READS.get()
}

pub(crate) fn record_read() {
    RECORD_READS.set(RECORD_READS.get() + 1);
}

static KEYED_FORMATS_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn release_keyed_formats(released: bool) {
    KEYED_FORMATS_RELEASED.store(released, Ordering::SeqCst);
}

pub(crate) fn keyed_formats_released() -> bool {
    KEYED_FORMATS_RELEASED.load(Ordering::Relaxed)
}
