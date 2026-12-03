use std::{collections::BTreeSet, sync::Arc};

use nanocode_tool_host::ToolOutput;
use nanocode_turnlog::{CacheRead, Fold, Point, Writing};
use serde_json::value::RawValue;

use super::OneLog;
use crate::durability::{
    StoreError, StoreFuture,
    facts::{
        Append, Decision, Digest, EffectResult, Fact, FactLog, FactLogs, FactSink, FoldError,
        Marker, Opening, OwnedFact, Replay, Snapshot, StoredFact, Value, Values,
    },
};

pub mod sim {
    use std::sync::atomic::{AtomicU8, Ordering};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    #[repr(u8)]
    pub enum Mutation {
        None,
        CommitBuffered,
        UnseenSkipped,
        IntentReplayed,
        IntentCopied,
        ScopeLeaks,
        AdmissionCopied,
        CacheGap,
        HostCopied,
        CancelLeavesIntent,
        IntentOptional,
        AbandonUnsettled,
        RememberedSkipsTail,
        NewChildReplaysHistory,
        SiblingBlobsUnseen,
        OpeningSkipsOwnTail,
        ReplayUncounted,
        ReplayCountsOwn,
    }

    impl Mutation {
        pub const ALL: [Self; 17] = [
            Self::CommitBuffered,
            Self::UnseenSkipped,
            Self::IntentReplayed,
            Self::IntentCopied,
            Self::ScopeLeaks,
            Self::AdmissionCopied,
            Self::CacheGap,
            Self::HostCopied,
            Self::CancelLeavesIntent,
            Self::IntentOptional,
            Self::AbandonUnsettled,
            Self::RememberedSkipsTail,
            Self::NewChildReplaysHistory,
            Self::SiblingBlobsUnseen,
            Self::OpeningSkipsOwnTail,
            Self::ReplayUncounted,
            Self::ReplayCountsOwn,
        ];

        #[must_use]
        pub const fn name(self) -> &'static str {
            match self {
                Self::None => "none",
                Self::CommitBuffered => "commit_buffered",
                Self::UnseenSkipped => "unseen_skipped",
                Self::IntentReplayed => "intent_replayed",
                Self::IntentCopied => "intent_copied",
                Self::ScopeLeaks => "scope_leaks",
                Self::AdmissionCopied => "admission_copied",
                Self::CacheGap => "cache_gap",
                Self::HostCopied => "host_copied",
                Self::CancelLeavesIntent => "cancel_leaves_intent",
                Self::IntentOptional => "intent_optional",
                Self::AbandonUnsettled => "abandon_unsettled",
                Self::RememberedSkipsTail => "remembered_skips_tail",
                Self::NewChildReplaysHistory => "new_child_replays_history",
                Self::SiblingBlobsUnseen => "sibling_blobs_unseen",
                Self::OpeningSkipsOwnTail => "opening_skips_own_tail",
                Self::ReplayUncounted => "replay_uncounted",
                Self::ReplayCountsOwn => "replay_counts_own",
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

    pub fn mutate(mutation: Mutation) {
        MUTATION.store(mutation as u8, Ordering::SeqCst);
    }

    pub fn mutated(mutation: Mutation) -> bool {
        MUTATION.load(Ordering::Relaxed) == mutation as u8
    }
}

const fn point_of(fact: &StoredFact) -> Point {
    match fact {
        Fact::Input(_) => Point::Admission,
        Fact::Intent(_) => Point::Call,
        Fact::Marker(Marker::Status { .. }) => Point::Finish,
        Fact::Base(_)
        | Fact::ModelOut(_)
        | Fact::EffectResult(_)
        | Fact::Decision(_)
        | Fact::Marker(_) => Point::Progress,
    }
}

fn tail_unseen(fold: &Fold, scope: &Scope, after: u64) -> bool {
    scope.turns
        || fold
            .last_fact(&scope.state)
            .is_some_and(|last| last > after)
}

fn unseen(fold: &Fold, scope: &Scope) -> u64 {
    if scope.turns || fold.logs_facts(&scope.state) {
        return 0;
    }
    fold.floor().facts
}

pub(crate) fn in_scope(scope: &Scope, held: Option<&str>, fact: &StoredFact) -> bool {
    if sim::mutated(sim::Mutation::ScopeLeaks) {
        return true;
    }
    match held {
        Some(state) => state == scope.state,
        None => match fact {
            Fact::Marker(Marker::Blob { .. }) => true,
            Fact::Decision(Decision::Host { .. }) => false,
            _ => scope.turns,
        },
    }
}

fn wanted(fold: &Fold, facts: &[(u64, StoredFact)]) -> Vec<Digest> {
    let mut wanted = BTreeSet::new();
    for (_, fact) in facts {
        let named: Result<_, std::convert::Infallible> = fact.try_map(
            |value| {
                if let Value::Blob(blob) = value
                    && let Some(digest) = fold.values().digest(*blob)
                {
                    wanted.insert(*digest);
                }
                Ok(())
            },
            |_| Ok(()),
        );
        let Ok(_) = named;
    }
    wanted.into_iter().collect()
}

#[derive(Clone, Copy)]
enum Counted {
    Not,
    PastStored,
}

struct Uncached {
    inline: u64,
    blobs: Vec<Digest>,
}

fn uncached(fold: &Fold, facts: &[(u64, StoredFact)], held: &[bool]) -> Uncached {
    assert_eq!(
        facts.len(),
        held.len(),
        "every replayed fact says whether a state holds it"
    );
    let mut uncached = Uncached {
        inline: 0,
        blobs: Vec::new(),
    };
    let mut measured_facts = 0_usize;
    for ((_, fact), _) in facts.iter().zip(held).filter(|(_, held)| **held) {
        measured_facts += 1;
        let measured: Result<_, std::convert::Infallible> = fact.try_map(
            |value| {
                match value {
                    Value::Inline(json) => uncached.inline += json.get().len() as u64,
                    Value::Blob(blob) => uncached.blobs.extend(fold.values().digest(*blob)),
                }
                Ok(())
            },
            |_| Ok(()),
        );
        let Ok(_) = measured;
    }
    assert!(
        measured_facts <= facts.len(),
        "a replay measures only the facts it replayed"
    );
    uncached
}

fn uncached_bytes(
    uncached: &Uncached,
    blobs: &std::collections::BTreeMap<Digest, Box<RawValue>>,
) -> u64 {
    let held: u64 = uncached
        .blobs
        .iter()
        .filter_map(|digest| blobs.get(digest))
        .map(|json| json.get().len() as u64)
        .sum();
    let bytes = uncached.inline + held;
    assert!(
        bytes >= uncached.inline,
        "a replay's bytes hold its inline values"
    );
    assert!(bytes >= held, "a replay's bytes hold its blobs");
    bytes
}

pub(super) fn intended(fold: &Fold, call_id: &str) -> Option<String> {
    if sim::mutated(sim::Mutation::IntentCopied) {
        return None;
    }
    fold.intent(call_id).map(|call| call.tool.clone())
}

#[derive(Clone)]
pub(crate) struct Scope {
    pub(crate) state: String,
    pub(crate) turns: bool,
}

enum Cached {
    Remembered(Snapshot),
    Stored(Option<Snapshot>, CacheRead),
}

impl Cached {
    const fn snapshot(&self) -> Option<&Snapshot> {
        match self {
            Self::Remembered(snapshot) => Some(snapshot),
            Self::Stored(snapshot, _) => snapshot.as_ref(),
        }
    }
}

struct Scoped {
    log: Arc<OneLog>,
    scope: Scope,
}

struct Observed<'l> {
    writing: &'l mut Writing,
    state: &'l str,
    point: Point,
}

impl FactSink for Observed<'_> {
    fn next(&self) -> u64 {
        self.writing.next()
    }

    fn put_blob(&mut self, digest: &Digest, json: &RawValue) -> Result<(), FoldError> {
        self.writing.put_blob(digest, json)
    }

    fn append(&mut self, fact: StoredFact) -> Result<u64, FoldError> {
        self.point = point_of(&fact);
        let state = match fact {
            Fact::Marker(Marker::Blob { .. }) => None,
            _ => Some(self.state),
        };
        self.writing.append_in(state, fact)
    }

    fn cache_due(&self) -> bool {
        self.writing.fold().cache_due(self.state)
    }

    fn cache(&mut self, snapshot: &Snapshot) -> Result<Vec<(u64, StoredFact)>, FoldError> {
        self.writing
            .cache_state(self.state, snapshot)
            .map_err(FoldError::Sink)
    }

    fn values(&self) -> Option<&Values> {
        (!sim::mutated(sim::Mutation::SiblingBlobsUnseen)).then(|| self.writing.fold().values())
    }
}

impl OneLog {
    async fn replayed(&self, scope: &Scope) -> Result<Replay, StoreError> {
        self.replayed_after(scope, (None, CacheRead::default()), Counted::Not)
            .await
            .map(|(replay, _)| replay)
    }

    async fn cached(&self, scope: &Scope, family: &str, format: u32) -> Result<Cached, StoreError> {
        let key = (scope.state.clone(), scope.turns);
        let remembered = self
            .remembered
            .read(|remembered| remembered.get(&key).cloned())
            .filter(|snapshot| snapshot.family == family && snapshot.format == format);
        if let Some(remembered) = remembered {
            nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
                monotonic_counter.nc.facts.replays_remembered = 1_u64
            });
            return Ok(Cached::Remembered(Snapshot::clone(&remembered)));
        }
        nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
            monotonic_counter.nc.facts.replays_cached = 1_u64
        });
        let (cached, cache) = self.log.cached_state_read(&scope.state).await?;
        let cached =
            cached.filter(|snapshot| snapshot.family == family && snapshot.format == format);
        Ok(Cached::Stored(cached, cache))
    }

    async fn replayed_from(
        &self,
        scope: &Scope,
        cached: Cached,
    ) -> Result<(Replay, u64), StoreError> {
        match cached {
            Cached::Remembered(remembered) if sim::mutated(sim::Mutation::RememberedSkipsTail) => {
                let head = remembered.seq;
                let replay = Replay {
                    snapshot: Some(remembered),
                    facts: Vec::new(),
                    blobs: std::collections::BTreeMap::new(),
                };
                Ok((replay, head))
            }
            Cached::Remembered(remembered) => {
                self.replayed_after(
                    scope,
                    (Some(remembered), CacheRead::default()),
                    Counted::Not,
                )
                .await
            }
            Cached::Stored(stored, cache) => {
                self.replayed_after(scope, (stored, cache), Counted::PastStored)
                    .await
            }
        }
    }

    async fn replayed_cached(
        &self,
        scope: &Scope,
        family: &str,
        format: u32,
    ) -> Result<(Replay, u64), StoreError> {
        let cached = self.cached(scope, family, format).await?;
        self.replayed_from(scope, cached).await
    }

    async fn tail_seen(&self, scope: &Scope, after: u64) -> Option<(u64, Values)> {
        let scope = scope.clone();
        self.log
            .read(move |fold| {
                let seen = !tail_unseen(fold, &scope, after)
                    || sim::mutated(sim::Mutation::OpeningSkipsOwnTail);
                (!scope.turns && seen).then(|| (fold.next_fact() - 1, fold.values().clone()))
            })
            .await
    }

    async fn opening_of(
        &self,
        scope: &Scope,
        family: &str,
        format: u32,
    ) -> Result<Opening, StoreError> {
        if let Some((head, values)) = self.fresh(scope).await {
            nanocode_trace::event!(target: "nc_metrics", nanocode_trace::Level::INFO, {
                monotonic_counter.nc.facts.opened_fresh = 1_u64
            });
            let replay = Replay {
                snapshot: None,
                facts: Vec::new(),
                blobs: std::collections::BTreeMap::new(),
            };
            return Ok(Opening::Indexed {
                replay,
                values,
                head,
            });
        }
        let cached = self.cached(scope, family, format).await?;
        if let Some(snapshot) = cached.snapshot()
            && let Some((head, values)) = self.tail_seen(scope, snapshot.seq).await
        {
            let replay = Replay {
                snapshot: Some(snapshot.clone()),
                facts: Vec::new(),
                blobs: std::collections::BTreeMap::new(),
            };
            return Ok(Opening::Indexed {
                replay,
                values,
                head,
            });
        }
        let (replay, head) = self.replayed_from(scope, cached).await?;
        Ok(Opening::Replayed { replay, head })
    }

    async fn fresh(&self, scope: &Scope) -> Option<(u64, Values)> {
        if scope.turns || sim::mutated(sim::Mutation::NewChildReplaysHistory) {
            return None;
        }
        let key = (scope.state.clone(), scope.turns);
        if self
            .remembered
            .read(|remembered| remembered.contains_key(&key))
        {
            return None;
        }
        let state = scope.state.clone();
        self.log
            .read(move |fold| {
                (!fold.logs_facts(&state)).then(|| (fold.next_fact() - 1, fold.values().clone()))
            })
            .await
    }

    fn remember(&self, scope: &Scope, snapshot: Snapshot) {
        let key = (scope.state.clone(), scope.turns);
        let snapshot = Arc::new(snapshot);
        self.remembered.update(|remembered| {
            if remembered
                .get(&key)
                .is_none_or(|held| held.seq < snapshot.seq)
            {
                remembered.insert(key.clone(), Arc::clone(&snapshot));
            }
        });
    }

    async fn replayed_after(
        &self,
        scope: &Scope,
        (snapshot, cache): (Option<Snapshot>, CacheRead),
        counted: Counted,
    ) -> Result<(Replay, u64), StoreError> {
        let mut after = snapshot.as_ref().map_or(0, |snapshot| snapshot.seq);
        if snapshot.is_some() && sim::mutated(sim::Mutation::CacheGap) {
            after += 1;
        }
        if snapshot.is_none() {
            let held = scope.clone();
            after = after.max(self.log.read(move |fold| unseen(fold, &held)).await);
        }
        let held = scope.clone();
        let ((facts, stated), read) = self
            .log
            .facts_read_cached(
                (after, cache),
                (Vec::new(), Vec::new()),
                move |(facts, stated), seq, state, fact| {
                    if in_scope(&held, state, fact) {
                        facts.push((seq, fact.clone()));
                        stated.push(state.is_some());
                    }
                },
            )
            .await?;
        let (facts, digests, measured) = self
            .log
            .read(move |fold| {
                let digests = wanted(fold, &facts);
                let measured = uncached(fold, &facts, &stated);
                (facts, digests, measured)
            })
            .await;
        let head = read.head();
        let plain = read.plain();
        let blobs = self.log.blobs_read(&digests, read.into_blobs()).await?;
        if matches!(counted, Counted::PastStored) && !sim::mutated(sim::Mutation::ReplayUncounted) {
            let own = uncached_bytes(&measured, &blobs);
            let bytes = if sim::mutated(sim::Mutation::ReplayCountsOwn) {
                own
            } else {
                own.max(plain)
            };
            self.log
                .replayed_uncached(&scope.state, head, bytes)
                .await?;
        }
        let replay = Replay {
            snapshot,
            facts,
            blobs,
        };
        Ok((replay, head))
    }

    async fn appended(&self, scope: &Scope, after: u64, write: Append) -> Result<u64, StoreError> {
        let scope = scope.clone();
        self.appends(move |writing| {
            Box::pin(async move {
                let scope = &scope;
                writing.secure().await?;
                let mut facts = Vec::new();
                let after = after.max(unseen(writing.fold(), scope));
                let read = tail_unseen(writing.fold(), scope, after);
                let scanned = if read && (after == 0 || !sim::mutated(sim::Mutation::UnseenSkipped))
                {
                    writing
                        .facts_read(after, |seq, held, fact| {
                            if in_scope(scope, held, fact) {
                                facts.push((seq, fact.clone()));
                            }
                        })
                        .await?
                } else {
                    nanocode_turnlog::FactBlobs::default()
                };
                let digests = wanted(writing.fold(), &facts);
                let blobs = writing.blobs_read(&digests, scanned).await?;
                let unseen = Replay {
                    snapshot: None,
                    facts,
                    blobs,
                };
                let mut sink = Observed {
                    writing: writing,
                    state: &scope.state,
                    point: Point::Progress,
                };
                let seq = write(unseen, &mut sink)?;
                let point = sink.point;
                if !sim::mutated(sim::Mutation::CommitBuffered) {
                    writing.commit_grouped(point).await?;
                }
                Ok(seq)
            })
        })
        .await
    }
}

impl FactLog for Scoped {
    fn content_refs(&self) -> bool {
        nanocode_turnlog::Formats::writes(nanocode_turnlog::Layout::ModelOutRefs)
    }

    fn replay(&self) -> StoreFuture<'_, Result<Replay, StoreError>> {
        Box::pin(self.log.replayed(&self.scope))
    }

    fn replay_cached<'a>(
        &'a self,
        family: &'a str,
        format: u32,
    ) -> StoreFuture<'a, Result<Replay, StoreError>> {
        Box::pin(async move {
            self.log
                .replayed_cached(&self.scope, family, format)
                .await
                .map(|(replay, _)| replay)
        })
    }

    fn replay_head<'a>(
        &'a self,
        family: &'a str,
        format: u32,
    ) -> StoreFuture<'a, Result<(Replay, u64), StoreError>> {
        Box::pin(self.log.replayed_cached(&self.scope, family, format))
    }

    fn opening<'a>(
        &'a self,
        family: &'a str,
        format: u32,
    ) -> StoreFuture<'a, Result<Opening, StoreError>> {
        Box::pin(self.log.opening_of(&self.scope, family, format))
    }

    fn append<'a>(&'a self, after: u64, write: Append) -> StoreFuture<'a, Result<u64, StoreError>> {
        Box::pin(self.log.appended(&self.scope, after, write))
    }

    fn logs_facts(&self) -> StoreFuture<'_, Result<bool, StoreError>> {
        let state = self.scope.state.clone();
        Box::pin(async move { Ok(self.log.log.read(move |fold| fold.logs_facts(&state)).await) })
    }

    fn remembers(&self) -> bool {
        true
    }

    fn remember(&self, snapshot: Snapshot) {
        self.log.remember(&self.scope, snapshot);
    }
}

pub(super) struct Logs(pub(super) Arc<OneLog>);

impl FactLogs for Logs {
    fn scoped(&self, state: &str, turns: bool) -> Arc<dyn FactLog> {
        Arc::new(Scoped {
            log: Arc::clone(&self.0),
            scope: Scope {
                state: state.to_owned(),
                turns,
            },
        })
    }
}

pub(crate) const UNKNOWN_OUTCOME: &str = "Tool execution interrupted by a host crash; outcome unknown. Do not assume it did not run or automatically repeat it.";

pub(crate) fn unknown_outcome() -> Result<Box<RawValue>, StoreError> {
    let wire = ToolOutput::error(UNKNOWN_OUTCOME)
        .into_wire()
        .map_err(|error| StoreError::NotCommitted(format!("encode an unknown outcome: {error}")))?;
    serde_json::value::to_raw_value(&wire)
        .map_err(|error| StoreError::NotCommitted(format!("encode an unknown outcome: {error}")))
}

#[derive(Clone, Copy)]
pub(crate) enum Owners {
    TurnOrNone,
    Turn,
}

pub(super) fn settle(
    writing: &mut Writing,
    turn: &str,
    owners: Owners,
) -> Result<Vec<String>, StoreError> {
    let dangling = writing
        .fold()
        .intents()
        .filter(|(_, _, call)| match (owners, call.turn.as_deref()) {
            (_, Some(owner)) => owner == turn,
            (Owners::TurnOrNone, None) => true,
            (Owners::Turn, None) => false,
        })
        .map(|(call_id, state, _)| (call_id.to_owned(), state.map(str::to_owned)))
        .collect::<Vec<_>>();
    if dangling.is_empty() {
        return Ok(Vec::new());
    }
    let output = unknown_outcome()?;
    for (call_id, state) in &dangling {
        let result: OwnedFact<Box<RawValue>> = Fact::EffectResult(EffectResult {
            call_id: call_id.clone(),
            output: output.clone(),
        });
        writing.append_owned(state.as_deref(), &result)?;
    }
    Ok(dangling.into_iter().map(|(call_id, _)| call_id).collect())
}

impl OneLog {
    pub(super) async fn abandoned(&self, call_id: &str) -> Result<Option<ToolOutput>, StoreError> {
        let call_id = call_id.to_owned();
        self.writes(move |writing| {
            Box::pin(async move {
                let call_id = call_id.as_str();
                let Some(state) = writing
                    .fold()
                    .intents()
                    .find(|(open, _, _)| *open == call_id)
                    .map(|(_, state, _)| state.map(str::to_owned))
                else {
                    return Ok(None);
                };
                if sim::mutated(sim::Mutation::AbandonUnsettled) {
                    return Ok(Some(ToolOutput::error(UNKNOWN_OUTCOME)));
                }
                let result: OwnedFact<Box<RawValue>> = Fact::EffectResult(EffectResult {
                    call_id: call_id.to_owned(),
                    output: unknown_outcome()?,
                });
                writing.append_owned(state.as_deref(), &result)?;
                writing.commit(Point::Cancel).await?;
                Ok(Some(ToolOutput::error(UNKNOWN_OUTCOME)))
            })
        })
        .await
    }

    pub async fn settle_intents(&self, turn: &str) -> Result<Vec<String>, StoreError> {
        let turn = turn.to_owned();
        self.writes(move |writing| {
            Box::pin(async move {
                let turn = turn.as_str();
                writing.secure().await?;
                if sim::mutated(sim::Mutation::IntentReplayed) {
                    return Ok(Vec::new());
                }
                let settled = settle(writing, turn, Owners::TurnOrNone)?;
                if !settled.is_empty() {
                    writing.commit(Point::Recovery).await?;
                }
                Ok(settled)
            })
        })
        .await
    }
}
