use std::sync::atomic::{AtomicU8, Ordering};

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
    StateFormatUnreleasedDefault,
    PayloadMissingUntyped,
    RowsCopyDrops,
    RowsDropUnchecked,
    RowsCopyStateUnnamed,
    ContentRefDropped,
    SealedInline,
    ProbeSkipsNode,
    SpineOneByOne,
    ConversionDropsId,
    ConversionRepeats,
    ConversionOneWrite,
    NodeListsLeaves,
    ProbeReadsPartitions,
    PartitionsInline,
    RowsEvictsWritten,
    ChunksCopied,
    StateFormatForgotten,
    MigrationReordered,
    MergedResident,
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
    static STATE_FORMATS_RELEASED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RECORD_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[must_use]
pub fn record_reads() -> u64 {
    RECORD_READS.get()
}

pub(crate) fn record_read() {
    RECORD_READS.set(RECORD_READS.get() + 1);
}

pub fn release_state_formats(released: bool) {
    STATE_FORMATS_RELEASED.set(released);
    assert_eq!(
        STATE_FORMATS_RELEASED.get(),
        released,
        "a seed's thread holds the state formats it released"
    );
}

pub(crate) fn state_formats_released() -> bool {
    STATE_FORMATS_RELEASED.get()
}
