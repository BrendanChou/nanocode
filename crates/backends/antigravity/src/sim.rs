use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    MovedForgetsResults,
    ReplayReruns,
    FactSyncSkipped,
    RevisionMissing,
    HostContextMissing,
    SteerRevisionIgnored,
    RevisionForgotten,
    OriginMissing,
    CompactionOriginMissing,
    CompactionStreamed,
    XhighAsHigh,
    HarnessDefaultsHigh,
    SteerJoinsResponses,
    AbandonKeepsFold,
    IgnoreWorkspaceOverride,
    DirectToolsIgnored,
    NestedResultUnparented,
    NoticesDropped,
    BusyIgnored,
    DefaultToolsMissing,
    CloseSkipped,
    ContentsCopied,
    SteerBoundaryPerProcess,
    RunSteeredMissing,
    CostDropped,
    FactsResumeExecutes,
    FactsTurnUnseeded,
    FactsRedispatches,
    FactsRoundUnreplayed,
    FactsSteerUnwritten,
    FactsSteerFoldIgnored,
    FoldedSettingsOverride,
    FactsJournalOnStore,
    FactsPromptOpens,
    FactsPromptTwice,
    FactsUndispatchedUnknown,
    FactsChildInMemory,
    FactsChildModelUnrestored,
    FactsForkInMemory,
    FactsBatchInMemory,
    FactsDeferredChildInMemory,
    FactsForkBased,
    FactsCompactionSpliced,
    FactsStaleFoldKept,
    AbandonedCommitPoisons,
    FactsRoundSpliced,
    ForkIdMinted,
    FactsResultFormatted,
    FactsForkOverHistory,
    FactsForkRequestsDropped,
    FactsChildUnrecorded,
    MigrateCountersDropped,
    ToolSteerWaits,
    ModelSteerWaits,
    SteerBoundaryRaces,
    SteerRetainDuplicates,
    SteerOrderBroken,
    CarryBeforeAttempt,
    RetryEventMissing,
    RetryAttemptLost,
    TimingDropped,
    SessionPrefixUnique,
    SessionPathsBeforeInstructions,
    ClearingSkipped,
    CompactionAdvancesOnResume,
    CodeModeReminded,
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}
