//! Switches the simulator flips to restore a journal bug its faults must catch.

use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    /// The subagent journal keeps its cached head revision after a write whose
    /// outcome is unknown.
    SubagentJournalKeepsRevision,
    /// The cell journals keep their cached head after a failed write.
    CellJournalKeepsHead,
    CarryIgnoresEarlierRead,
    CarryIgnoresPrunedReceipts,
    AdmissionBusyFatal,
    RestoredChildTakesTurns,
    TurnRereadsSession,
    ResumableReadsHistory,
    FactsOnlyHidden,
    /// The session keeps every committed record key as a string.
    CommittedKeysOwned,
    /// The session never forgets a committed record key, so its set grows with the session.
    CommittedKeysUnbounded,
    /// A receipt lookup the sealed index cannot rule out hydrates every sealed page.
    ReceiptHitHydratesAll,
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

#[must_use]
pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}

std::thread_local! {
    static HYDRATED_RECEIPT_PAGES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static PROBED_RECEIPT_PAGES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[must_use]
pub fn probed_receipt_pages() -> u64 {
    PROBED_RECEIPT_PAGES.with(std::cell::Cell::get)
}

pub(crate) fn probed(pages: u64) {
    PROBED_RECEIPT_PAGES.with(|probed| probed.set(probed.get() + pages));
}

#[must_use]
pub fn hydrated_receipt_pages() -> u64 {
    HYDRATED_RECEIPT_PAGES.with(std::cell::Cell::get)
}

pub(crate) fn hydrated(pages: usize) {
    HYDRATED_RECEIPT_PAGES.with(|hydrated| hydrated.set(hydrated.get() + pages as u64));
}
