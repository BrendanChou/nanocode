use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    AbandonedCommitPoisons,
    IdentifiedRefused,
    NudgeReplyReplacesFinal,
    SamplingSteerPreemptsCell,
    ToolSteerWaits,
    ExtractUnshifted,
    FactsResumeExecutes,
    FactsTurnUnseeded,
    CompactionUnclassified,
    CompactionTurnUncounted,
    SettingsUnrestored,
    ContinuationUnrestored,
    ResultUntruncated,
    FactsRedispatches,
    FactsRoundUnreplayed,
    FoldedSettingsOverride,
    FactsSteerReceiptsUnsupported,
    FactsSteerUnwritten,
    FactsSteerFoldIgnored,
    FactsPlacedSteerCarried,
    FactsChildInMemory,
    DeferredJournalOnStore,
    HistoryDiffedStale,
    UndispatchedUnknown,
    FactsStaleFoldKept,
    FactsBatchInMemory,
    FactsModelUnrestored,
    FactsForkInMemory,
    FactsDeferredChildInMemory,
    FactsForkOverHistory,
    FactsChildUnrecorded,
    FactsCacheKeyUnrestored,
    FactsContextUnreinjected,
    SharedPrefixCacheKey,
    TurnEnvelopeDropped,
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

#[doc(hidden)]
pub use crate::model::run::responses::prefix_key_for_sim;

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}
