mod facts;
mod host;
mod judge;

use std::{
    collections::BTreeMap,
    ops::Range,
    process::ExitCode,
    sync::{Arc, OnceLock},
    time::Duration,
};

use nanocode::durability::{Admission, BeginStep, DurableOwner, EncodedPayload, SessionRecord};
use nanocode::turnlog::{OneLog, OneLogOver, ServedStore, ThreadPath, ThreadPaths};
use nanocode_agent_core::{AgentHandle, Lineage, Origin};
use nanocode_durability_core::FactLogs;
use nanocode_subagents::{AgentTask, DEFAULT_MAX_SUBAGENTS, Registry};
use nanocode_turnlog::MemoryLog;
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::Rng,
    scripted::{Ledger, Script, ScriptedFactory, simulated_model},
    threadscope::World,
    wiring::Wiring,
};

use host::{FaultHost, Faults};
use judge::{Answer, Verdict};

const BURSTS: [u64; 3] = [6, 50, 200];
const THREAD: &str = "spawn-burst";
const ROOT: &str = "parent";
const OPERATION: &str = "parent-turn";
const STEP_KIND: &str = "spawn_agent";
const CHILD_STEPS_MAX: u64 = 4;
const CHILD_STEP_LATENCY_MS_MIN: u64 = 50;
const CHILD_STEP_LATENCY_MS_MAX: u64 = 2_000;
const RESUMES_MAX: u64 = 3;
const POISON_PPM: u64 = 300_000;
const SETTLE: Duration = Duration::from_secs(600);
const NS_PER_MS: u64 = 1_000_000;
const HISTORY_FACTS_MAX: u64 = 600;
const HISTORY_TEXT_BYTES_MAX: u64 = 4_096;
const HISTORY_SNAPSHOT_ROWS_MIN: u64 = 2;
const HISTORY_SNAPSHOT_ROWS_MAX: u64 = 64;
const PLAIN_PPM: u64 = 250_000;
const ROUTED_PPM: u64 = 500_000;
const LONG_PPM: u64 = 125_000;
const LONG_TURNS: u64 = 6_400;
const LONG_FACTS_PER_TURN: u64 = 24;
const LONG_TEXT_BYTES: usize = 1_024;
const CORPUS_SEED: u64 = 0;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SpawnBurstMutation {
    #[default]
    None,
    ChildNeverAnswers,
    ReplayRespawns,
    SpawnedTwice,
    InterruptedReruns,
    RestoredChildTakesTurns,
    QueuedUntyped,
    FactsScanOnWriter,
    NewChildReplaysHistory,
    SplitReadsBoundWhole,
}

impl SpawnBurstMutation {
    const ALL: [Self; 10] = [
        Self::None,
        Self::ChildNeverAnswers,
        Self::ReplayRespawns,
        Self::SpawnedTwice,
        Self::InterruptedReruns,
        Self::RestoredChildTakesTurns,
        Self::QueuedUntyped,
        Self::FactsScanOnWriter,
        Self::NewChildReplaysHistory,
        Self::SplitReadsBoundWhole,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|mutation| mutation.name() == name)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ChildNeverAnswers => "child_never_answers",
            Self::ReplayRespawns => "replay_respawns",
            Self::SpawnedTwice => "spawned_twice",
            Self::InterruptedReruns => "interrupted_reruns",
            Self::RestoredChildTakesTurns => "restored_child_takes_turns",
            Self::QueuedUntyped => "queued_untyped",
            Self::FactsScanOnWriter => "facts_scan_on_writer",
            Self::NewChildReplaysHistory => "new_child_replays_history",
            Self::SplitReadsBoundWhole => "split_reads_bound_whole",
        }
    }

    pub fn names() -> String {
        Self::ALL[1..]
            .iter()
            .map(|mutation| mutation.name())
            .collect::<Vec<_>>()
            .join("|")
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SpawnBurstStats {
    pub seeds: u64,
    pub spawns: u64,
    pub started: u64,
    pub queued: u64,
    pub refused: u64,
    pub held: u64,
    pub failed: u64,
    pub interrupted: u64,
    pub replayed: u64,
    pub crashes: u64,
    pub appends: u64,
    pub stalls: u64,
    pub scans: u64,
    pub parent_appends: u64,
    pub parent_scans: u64,
    pub parent_jobs: u64,
    pub child_appends: u64,
    pub replays: u64,
    pub replay_scans: u64,
    pub replay_held_ms_max: u64,
}

impl SpawnBurstStats {
    pub fn add(&mut self, other: &Self) {
        self.seeds += other.seeds;
        self.spawns += other.spawns;
        self.started += other.started;
        self.queued += other.queued;
        self.refused += other.refused;
        self.held += other.held;
        self.failed += other.failed;
        self.interrupted += other.interrupted;
        self.replayed += other.replayed;
        self.crashes += other.crashes;
        self.appends += other.appends;
        self.stalls += other.stalls;
        self.scans += other.scans;
        self.parent_appends += other.parent_appends;
        self.parent_scans += other.parent_scans;
        self.parent_jobs += other.parent_jobs;
        self.child_appends += other.child_appends;
        self.replays += other.replays;
        self.replay_scans += other.replay_scans;
        self.replay_held_ms_max = self.replay_held_ms_max.max(other.replay_held_ms_max);
    }
}

#[derive(Clone, Copy, Debug)]
struct Shape {
    spawns: u64,
    history_facts: u64,
    history_text_bytes: usize,
    history_snapshot_rows: usize,
    faults: Faults,
    crash_at_ms: Option<u64>,
    poison: Option<u64>,
    script: Script,
    wiring: Wiring,
    long: bool,
}

impl Shape {
    fn of(seed: u64) -> Self {
        let mut rng = Rng::derive(seed, "spawn-burst-shape");
        let spawns = BURSTS[rng.pick(BURSTS.len())];
        let history_facts = rng.range(0, HISTORY_FACTS_MAX);
        let history_text_bytes = usize::try_from(rng.range(1, HISTORY_TEXT_BYTES_MAX))
            .expect("a history text length fits in usize");
        let history_snapshot_rows =
            usize::try_from(rng.range(HISTORY_SNAPSHOT_ROWS_MIN, HISTORY_SNAPSHOT_ROWS_MAX))
                .expect("a snapshot row count fits in usize");
        let faults = Faults::of(&mut rng);
        let crash_at_ms = rng
            .chance(host::CRASH_PPM)
            .then(|| rng.range(1, faults.burst_ms_max(spawns)));
        let poison = rng.chance(POISON_PPM).then(|| rng.below(spawns));
        let script = Script {
            steps_max: rng.range(1, CHILD_STEPS_MAX),
            step_latency_ms_min: CHILD_STEP_LATENCY_MS_MIN,
            step_latency_ms_max: rng.range(CHILD_STEP_LATENCY_MS_MIN, CHILD_STEP_LATENCY_MS_MAX),
            restore_latency_ms_max: 0,
            shutdown_latency_ms_max: 0,
            mutation: crate::agents::AgentsMutation::None,
        };
        let wiring = Wiring::drawn(&mut rng, Wiring::Plain, PLAIN_PPM);
        let wiring = match (Wiring::forced(), wiring, rng.chance(ROUTED_PPM)) {
            (None, Wiring::Served, true) => Wiring::Routed,
            _ => wiring,
        };
        let long = rng.chance(LONG_PPM);
        let drawn = Self {
            spawns,
            history_facts,
            history_text_bytes,
            history_snapshot_rows,
            faults,
            crash_at_ms,
            poison,
            script,
            wiring,
            long,
        };
        if long { Self::corpus_of(drawn) } else { drawn }
    }

    const fn corpus_of(drawn: Self) -> Self {
        Self {
            history_facts: LONG_TURNS * LONG_FACTS_PER_TURN,
            history_text_bytes: LONG_TEXT_BYTES,
            history_snapshot_rows: HISTORY_SNAPSHOT_ROWS_MAX as usize,
            ..drawn
        }
    }

    fn corpus() -> Self {
        Self::corpus_of(Self {
            wiring: Wiring::Plain,
            crash_at_ms: None,
            poison: None,
            long: true,
            ..Self::of(CORPUS_SEED)
        })
    }

    fn describe(&self) -> String {
        format!(
            "scenario=spawn_burst spawns={} long={} history_facts={} history_bytes={} snapshot_rows={} {} crash_at_ms={:?} poison={:?} wiring={}",
            self.spawns,
            self.long,
            self.history_facts,
            self.history_text_bytes,
            self.history_snapshot_rows,
            self.faults.describe(),
            self.crash_at_ms,
            self.poison,
            self.wiring.name()
        )
    }
}

fn task(index: u64) -> AgentTask {
    AgentTask {
        role: "worker".to_owned(),
        task: format!("burst task {index}"),
        output_schema: Value::Object(serde_json::Map::new()),
    }
}

fn step_id(index: u64) -> String {
    format!("spawn-{index}")
}

fn child_state(index: u64) -> String {
    format!("child-{index}")
}

fn serving_policy() -> nanocode::turnlog::Policy {
    nanocode::turnlog::Policy {
        host_call_bound: Some(host::call_bound()),
        ..nanocode::turnlog::Policy::default()
    }
}

struct Legacy;

impl ThreadPaths for Legacy {
    fn path(&self, _thread: &str) -> ThreadPath {
        ThreadPath::Legacy
    }
}

struct Parent {
    _over: Option<Arc<OneLogOver>>,
    routed: Option<Arc<dyn FactLogs>>,
    owner: DurableOwner,
    session: nanocode::durability::DurableSession,
    store: nanocode::durability::SessionStore,
    host: Arc<FaultHost>,
    replays: facts::Replays,
    root: AgentHandle,
    registry: Arc<Registry>,
    log: Arc<nanocode::turnlog::OneLog>,
}

struct Opened {
    over: Option<Arc<OneLogOver>>,
    routed: Option<Arc<dyn FactLogs>>,
    log: Arc<OneLog>,
    store: nanocode::durability::SessionStore,
}

async fn plain(host: &Arc<FaultHost>, policy: nanocode::turnlog::Policy) -> Result<Opened, String> {
    let shared: Arc<dyn nanocode::turnlog::LogHost> = Arc::clone(host) as _;
    let log = nanocode::turnlog::thread_scope_sim::open(shared, THREAD, policy)
        .await
        .map_err(|error| format!("the parent's thread log did not open: {error}"))?;
    let store = nanocode::session_store(log.store())
        .map_err(|error| format!("the parent's session store did not open: {error}"))?;
    Ok(Opened {
        over: None,
        routed: None,
        log,
        store,
    })
}

async fn served(
    world: &World,
    host: &Arc<FaultHost>,
    policy: &nanocode::turnlog::Policy,
    shape: &Shape,
) -> Result<Opened, String> {
    let shared: Arc<dyn nanocode::turnlog::LogHost> = Arc::clone(host) as _;
    let node = world.node_wrapped(THREAD, |_| (shared, None));
    let logs = Arc::new(node.logs.clone().with_paths(Arc::new(Legacy)));
    let over = OneLog::over(logs, THREAD, policy)
        .await
        .map_err(|error| format!("the parent's facade did not open: {error}"))?;
    over.claim()
        .await
        .map_err(|error| format!("the parent's facade did not claim: {error}"))?;
    let ServedStore::Legacy(served) = over
        .served_store()
        .await
        .map_err(|error| format!("the parent's served store did not open: {error}"))?
    else {
        return Err("a thread on the legacy path serves its resident store".to_owned());
    };
    let log = over
        .legacy()
        .ok_or_else(|| "a thread on the legacy path holds no old writer".to_owned())?;
    let store = nanocode::session_store(served)
        .map_err(|error| format!("the parent's session store did not open: {error}"))?;
    let routed = match shape.wiring {
        Wiring::Routed => Some(
            over.states()
                .await
                .map_err(|error| format!("the parent's routed store did not open: {error}"))?
                .facts()
                .ok_or_else(|| "the parent's routed store keeps no facts".to_owned())?,
        ),
        _ => None,
    };
    Ok(Opened {
        over: Some(over),
        routed,
        log,
        store,
    })
}

async fn open(
    world: &World,
    host: &Arc<FaultHost>,
    ledger: &Arc<Ledger>,
    policy: nanocode::turnlog::Policy,
    shape: &Shape,
) -> Result<Parent, String> {
    let Opened {
        over,
        routed,
        log,
        store,
    } = match shape.wiring {
        Wiring::Served | Wiring::Routed => served(world, host, &policy, shape).await?,
        Wiring::Plain => plain(host, policy).await?,
    };
    let session = store
        .session(SessionRecord::root(ROOT, simulated_model(), None))
        .await
        .map_err(|error| format!("the parent's session did not open: {error}"))?;
    let (owner, _) = session
        .acquire_agent()
        .await
        .map_err(|error| format!("the parent did not acquire its session: {error}"))?;
    let root = AgentHandle::new(
        ROOT,
        simulated_model(),
        Arc::new(ScriptedFactory::new(Arc::clone(ledger))),
    )
    .with_child_journal(Some(session.child_journal()));
    let (registry, _control, _updates) = nanocode_subagents::channel(DEFAULT_MAX_SUBAGENTS);
    Ok(Parent {
        _over: over,
        routed,
        owner,
        session,
        store,
        host: Arc::clone(host),
        replays: facts::Replays::default(),
        root,
        registry,
        log,
    })
}

async fn admitted(parent: &Parent) -> Result<bool, String> {
    match parent
        .owner
        .admit_typed::<_, Value, Value>(OPERATION.to_owned(), &json!({"prompt": "spawn the burst"}))
        .await
    {
        Ok(Admission::Accepted | Admission::Pending) => {}
        Ok(Admission::Completed { .. }) => return Ok(false),
        Ok(other) => return Err(format!("the parent turn was admitted as {other:?}")),
        Err(error) => return Err(format!("the parent turn was not admitted: {error}")),
    }
    parent
        .owner
        .begin_attempt(OPERATION.to_owned())
        .await
        .map_err(|error| format!("the parent turn did not begin an attempt: {error}"))?;
    Ok(true)
}

async fn spawn_one(
    parent: &Parent,
    shape: &Shape,
    index: u64,
    mutation: SpawnBurstMutation,
) -> Answer {
    let step = step_id(index);
    let begun = parent
        .owner
        .begin_step(
            OPERATION.to_owned(),
            step.clone(),
            STEP_KIND.to_owned(),
            &json!({"task": index}),
        )
        .await;
    match begun {
        Ok(BeginStep::Execute) => {}
        Ok(BeginStep::Replay(output)) if mutation != SpawnBurstMutation::ReplayRespawns => {
            return Answer::replayed(&output);
        }
        Ok(BeginStep::Replay(_)) => {}
        Ok(BeginStep::Interrupted) if mutation == SpawnBurstMutation::InterruptedReruns => {}
        Ok(BeginStep::Interrupted) => {
            let answer = Answer::Interrupted;
            let completed = parent
                .owner
                .complete_step(OPERATION.to_owned(), step, &answer.output())
                .await;
            return Answer::completed(completed, answer);
        }
        Err(error) => return Answer::parent(&error),
    }
    if shape.poison == Some(index) {
        parent.host.poison();
        std::future::pending::<()>().await;
    }
    if mutation == SpawnBurstMutation::ChildNeverAnswers && index == 0 {
        std::future::pending::<()>().await;
    }
    if mutation == SpawnBurstMutation::SpawnedTwice && index == 0 {
        drop(
            nanocode_subagents::start_agent(&parent.root, &parent.registry, ROOT, task(index))
                .await,
        );
    }
    let started =
        nanocode_subagents::start_agent(&parent.root, &parent.registry, ROOT, task(index)).await;
    let answer = match Answer::of(started.map_err(|error| error.to_string())) {
        Answer::Started(_) => match child_facts(parent, index).await {
            Ok(()) => Answer::Started(child_state(index)),
            Err(error) => Answer::failed(error),
        },
        other => other,
    };
    let completed = parent
        .owner
        .complete_step(OPERATION.to_owned(), step, &answer.output())
        .await;
    Answer::completed(completed, answer)
}

async fn child_facts(parent: &Parent, index: u64) -> Result<(), String> {
    let lineage = Lineage::child_of(&Lineage::root(ROOT), ROOT, Origin::Subagent);
    let record =
        SessionRecord::root(child_state(index), simulated_model(), None).with_lineage(lineage);
    let child = parent
        .store
        .session(record)
        .await
        .map_err(|error| error.to_string())?;
    let state = child_state(index);
    let log = match &parent.routed {
        Some(routed) => routed.scoped(&state, false),
        None => child
            .facts()
            .ok_or_else(|| format!("child {index}'s session keeps no facts"))?,
    };
    let owner = facts::opened(log, THREAD.to_owned(), &parent.host, &parent.replays).await?;
    owner
        .commit(facts::notice(&format!("child {index} began"))?)
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn history(
    world: &World,
    host: &Arc<FaultHost>,
    ledger: &Arc<Ledger>,
    shape: &Shape,
) -> Result<(), String> {
    let policy = nanocode::turnlog::Policy {
        snapshot_rows: Some(shape.history_snapshot_rows),
        ..serving_policy()
    };
    let parent = open(world, host, ledger, policy, shape).await?;
    facts::history(
        &parent.session,
        host,
        shape.history_facts,
        shape.history_text_bytes,
    )
    .await
}

async fn burst(
    parent: &Parent,
    shape: &Shape,
    mutation: SpawnBurstMutation,
) -> (BTreeMap<u64, Answer>, Result<(), String>) {
    let calls = (0..shape.spawns)
        .map(|index| async move { (index, spawn_one(parent, shape, index, mutation).await) });
    let answers: BTreeMap<u64, Answer> = nanocode_sync::future::join_all(calls)
        .await
        .into_iter()
        .collect();
    let completed = match EncodedPayload::encode(&json!({"spawned": answers.len()})) {
        Ok(checkpoint) => parent
            .owner
            .complete(
                OPERATION.to_owned(),
                checkpoint,
                &json!({"answers": answers.len()}),
            )
            .await
            .map_err(|error| format!("the parent turn could not save its history: {error}")),
        Err(error) => Err(format!("the parent's checkpoint did not encode: {error}")),
    };
    (answers, completed)
}

async fn attempt(
    world: &World,
    host: &Arc<FaultHost>,
    ledger: &Arc<Ledger>,
    shape: &Shape,
    mutation: SpawnBurstMutation,
    verdict: &std::cell::RefCell<Verdict>,
    logs: &std::cell::RefCell<Vec<Arc<nanocode::turnlog::OneLog>>>,
) {
    let parent = match open(world, host, ledger, serving_policy(), shape).await {
        Ok(parent) => parent,
        Err(error) => return verdict.borrow_mut().parent_failed(error),
    };
    logs.borrow_mut().push(Arc::clone(&parent.log));
    match admitted(&parent).await {
        Ok(true) => {}
        Ok(false) => return verdict.borrow_mut().finished(),
        Err(error) => return verdict.borrow_mut().parent_failed(error),
    }
    let (answers, completed) = burst(&parent, shape, mutation).await;
    verdict.borrow_mut().answered(answers);
    if let Err(error) = completed {
        verdict.borrow_mut().parent_failed(error);
    }
    nanocode_platform::sleep(SETTLE).await;
    verdict
        .borrow_mut()
        .replayed(parent.replays.read(Clone::clone));
    verdict.borrow_mut().late(late(&parent, shape).await);
    let listed = parent.registry.directory(ROOT, true, false).await;
    verdict.borrow_mut().listed(
        listed
            .map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| (entry.agent_id.to_string(), entry.task))
                    .collect()
            })
            .map_err(|error| error.to_string()),
    );
}

async fn late(parent: &Parent, shape: &Shape) -> judge::Late {
    let scans = parent.host.scans_of(THREAD);
    let bytes = parent.host.bytes_of(THREAD);
    let opened = child_facts(parent, shape.spawns).await;
    judge::Late {
        history_facts: shape.history_facts,
        scans: parent.host.scans_of(THREAD) - scans,
        bytes: parent.host.bytes_of(THREAD) - bytes,
        opened,
    }
}

fn corpus() -> MemoryLog {
    static CORPUS: OnceLock<MemoryLog> = OnceLock::new();
    CORPUS.get_or_init(built_corpus).copied()
}

fn built_corpus() -> MemoryLog {
    let shape = Shape::corpus();
    let clock = Clock::new();
    crate::host::entered(CORPUS_SEED, &clock, || {
        let ledger = Ledger::new(CORPUS_SEED, shape.script, Arc::clone(&clock));
        let host = Arc::new(FaultHost::new(CORPUS_SEED, shape.faults, THREAD));
        let world = crate::threadscope::world(
            &mut Rng::derive(CORPUS_SEED, "spawn-burst-corpus-world"),
            &clock,
        );
        let built = std::cell::RefCell::new(None);
        let mut setup = Executor::new(
            Arc::clone(&clock),
            Rng::derive(CORPUS_SEED, "spawn-burst-corpus"),
        );
        let task: Task<'_> = Box::pin(async {
            built.replace(Some(history(&world, &host, &ledger, &shape).await));
        });
        let ended = setup.run(vec![task], None);
        assert_eq!(ended, Ended::Finished, "a calm corpus history finishes");
        let built = built.into_inner();
        assert!(
            matches!(built, Some(Ok(()))),
            "a calm corpus history builds: {built:?}"
        );
        host.copied()
    })
}

struct Run {
    verdict: Verdict,
    stats: SpawnBurstStats,
    digest: u64,
}

fn simulate(seed: u64, mutation: SpawnBurstMutation) -> Run {
    let shape = Shape::of(seed);
    let base = shape.long.then(corpus);
    nanocode_durability::sim::mutate(match mutation {
        SpawnBurstMutation::RestoredChildTakesTurns => {
            nanocode_durability::sim::Mutation::RestoredChildTakesTurns
        }
        _ => nanocode_durability::sim::Mutation::None,
    });
    nanocode_turnlog::sim::mutate(match mutation {
        SpawnBurstMutation::QueuedUntyped => nanocode_turnlog::sim::Mutation::QueuedUntyped,
        SpawnBurstMutation::FactsScanOnWriter => nanocode_turnlog::sim::Mutation::FactsScanOnWriter,
        SpawnBurstMutation::SplitReadsBoundWhole => {
            nanocode_turnlog::sim::Mutation::SplitReadsBoundWhole
        }
        _ => nanocode_turnlog::sim::Mutation::None,
    });
    nanocode::turnlog::facts_sim::mutate(match mutation {
        SpawnBurstMutation::NewChildReplaysHistory => {
            nanocode::turnlog::facts_sim::Mutation::NewChildReplaysHistory
        }
        _ => nanocode::turnlog::facts_sim::Mutation::None,
    });
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let ledger = Ledger::new(seed, shape.script, Arc::clone(&clock));
    let host = Arc::new(match base {
        Some(base) => FaultHost::over(base, seed, shape.faults, THREAD),
        None => FaultHost::new(seed, shape.faults, THREAD),
    });
    let world = crate::threadscope::world(&mut Rng::derive(seed, "spawn-burst-world"), &clock);
    let logs = std::cell::RefCell::new(Vec::new());
    let verdict = std::cell::RefCell::new(Verdict::default());
    let built = std::cell::RefCell::new(None);
    let mut setup = Executor::new(Arc::clone(&clock), Rng::derive(seed, "spawn-burst-history"));
    let task: Task<'_> = Box::pin(async {
        if !shape.long {
            built.replace(Some(history(&world, &host, &ledger, &shape).await));
        }
    });
    let ended = setup.run(vec![task], None);
    if let Some(Err(error)) = built.into_inner() {
        verdict
            .borrow_mut()
            .parent_failed(format!("the parent's history did not build: {error}"));
    } else if ended != Ended::Finished {
        verdict
            .borrow_mut()
            .parent_failed(format!("the parent's history build ended {ended:?}"));
    }
    host.storm();
    let base_ns = clock.now_ns();
    let mut crash_at_ns = shape
        .crash_at_ms
        .map(|ms| base_ns.saturating_add(ms.saturating_mul(NS_PER_MS)));
    let mut attempts = 0;
    loop {
        attempts += 1;
        let scheduler = Rng::derive(seed ^ attempts, "spawn-burst-scheduler");
        let mut executor = Executor::new(Arc::clone(&clock), scheduler);
        let task: Task<'_> = Box::pin(attempt(
            &world, &host, &ledger, &shape, mutation, &verdict, &logs,
        ));
        match executor.run(vec![task], crash_at_ns.take()) {
            Ended::Finished => break,
            Ended::Stuck if host.poisoned() => verdict.borrow_mut().crashed(),
            Ended::Stuck => {
                verdict.borrow_mut().stuck();
                break;
            }
            Ended::Crashed => verdict.borrow_mut().crashed(),
        }
        if attempts > RESUMES_MAX {
            verdict.borrow_mut().resumes_exhausted(attempts);
            break;
        }
    }
    let restored = crate::factscopes::Restored {
        thread: THREAD,
        policy: serving_policy(),
        root: ROOT,
        children: (0..shape.spawns).map(child_state).collect(),
    };
    verdict.borrow_mut().restored(crate::factscopes::restored(
        &clock,
        seed,
        Arc::clone(&host) as _,
        &restored,
    ));
    let verdict = verdict.into_inner();
    let mut stats = verdict.stats(shape.spawns);
    host.count(&mut stats);
    stats.parent_jobs = logs.borrow().iter().map(|log| log.jobs()).sum();
    Run {
        digest: host.digest() ^ ledger.digest(),
        verdict,
        stats,
    }
}

struct Outcome {
    digest: u64,
    wrong: Option<String>,
    stats: SpawnBurstStats,
    shape: String,
}

fn panicked(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
        .unwrap_or_default()
}

fn run_seed(seed: u64, mutation: SpawnBurstMutation, only: Option<&str>) -> Outcome {
    let shape = Shape::of(seed).describe();
    match std::panic::catch_unwind(|| simulate(seed, mutation)) {
        Ok(run) => Outcome {
            digest: run.digest,
            wrong: run.verdict.wrong(only),
            stats: run.stats,
            shape,
        },
        Err(panic) => Outcome {
            digest: 0,
            wrong: Some(format!("panic: {}", panicked(&*panic))),
            stats: SpawnBurstStats::default(),
            shape,
        },
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpawnBurstArgs {
    pub mutation: SpawnBurstMutation,
    pub invariant: Option<&'static str>,
    pub known_red: bool,
}

pub fn names() -> String {
    SpawnBurstMutation::names()
}

pub fn invariants() -> String {
    judge::INVARIANTS.join("|")
}

pub fn invariant(name: &str) -> Option<&'static str> {
    judge::INVARIANTS.into_iter().find(|known| *known == name)
}

pub fn parse(name: &str) -> Option<SpawnBurstMutation> {
    SpawnBurstMutation::parse(name)
}

pub fn mutated(args: SpawnBurstArgs) -> bool {
    args.mutation != SpawnBurstMutation::None
}

pub fn judge(
    seed: u64,
    args: SpawnBurstArgs,
    twice: bool,
    verbose: bool,
    totals: &mut SpawnBurstStats,
) -> Option<String> {
    let first = run_seed(seed, args.mutation, args.invariant);
    totals.add(&first.stats);
    if verbose {
        println!(
            "seed {seed} digest {:016x} {} stats={:?}",
            first.digest, first.shape, first.stats
        );
    }
    if first.wrong.is_some() || !twice {
        return first
            .wrong
            .map(|message| format!("{} :: {message}", first.shape));
    }
    let second = run_seed(seed, args.mutation, args.invariant);
    (second.digest != first.digest || second.wrong.is_some()).then(|| {
        format!(
            "{} :: nondeterminism: digest {:016x} then {:016x}",
            first.shape, first.digest, second.digest
        )
    })
}

pub fn replay(seed: u64, args: SpawnBurstArgs) -> String {
    let mut command = format!("nanocode-sim --scenario spawn_burst --seed {seed}");
    if args.mutation != SpawnBurstMutation::None {
        command.push_str(" --mutation ");
        command.push_str(args.mutation.name());
    }
    if let Some(only) = args.invariant {
        command.push_str(" --invariant ");
        command.push_str(only);
    }
    if args.known_red {
        command.push_str(" --known-red");
    }
    command.push_str(&Wiring::flag());
    command
}

fn known_red(seeds: &Range<u64>, passed: u64, failed: u64, args: SpawnBurstArgs) -> ExitCode {
    let invariant = args.invariant.unwrap_or("all");
    println!(
        "RESULT seeds={}..{} scenario=spawn_burst known_red={invariant} passed={passed} failed={failed}",
        seeds.start, seeds.end
    );
    if failed > 0 {
        println!("MUTATION known_red_{invariant} caught by {failed} seeds");
        return ExitCode::SUCCESS;
    }
    println!(
        "MUTATION known_red_{invariant} NOT caught: the invariant holds on these seeds, so move it to a pass job"
    );
    ExitCode::FAILURE
}

pub fn report(
    seeds: &Range<u64>,
    passed: u64,
    failed: u64,
    twice: bool,
    args: SpawnBurstArgs,
    totals: &SpawnBurstStats,
) -> ExitCode {
    let mutation = args.mutation;
    if args.known_red {
        return known_red(seeds, passed, failed, args);
    }
    println!(
        "RESULT seeds={}..{} scenario=spawn_burst mutation={} invariant={} passed={passed} failed={failed} twice={twice} stats={totals:?}",
        seeds.start,
        seeds.end,
        mutation.name(),
        args.invariant.unwrap_or("all")
    );
    match mutation {
        SpawnBurstMutation::None if failed == 0 => ExitCode::SUCCESS,
        SpawnBurstMutation::None => ExitCode::FAILURE,
        _ if failed > 0 => {
            println!("MUTATION {} caught by {failed} seeds", mutation.name());
            ExitCode::SUCCESS
        }
        _ => {
            println!("MUTATION {} NOT caught", mutation.name());
            ExitCode::FAILURE
        }
    }
}
