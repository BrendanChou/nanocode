use super::*;
use nanocode::process::{ExecCommand, ExecCommandResult, ProcessFuture, ShellExecutor, WriteStdin};
use nanocode_backend_antigravity_tools::REMINDER;

const RUNNING: &str = "Script running with cell ID ";
const RUN: &str = concat!(
    "tools.run_command({CommandLine: 'true', ",
    "toolSummary: 'Streak', WaitMsBeforeAsync: 500})"
);
const HANG: &str = concat!(
    "tools.run_command({CommandLine: 'hang', ",
    "toolSummary: 'Streak', WaitMsBeforeAsync: 500})"
);
const SLOW: &str = concat!(
    "tools.run_command({CommandLine: 'slow', ",
    "toolSummary: 'Streak', WaitMsBeforeAsync: 500})"
);
const SLOW_MS: u64 = 50;
const TICK: &str = "await new Promise((resolve) => setTimeout(resolve, 1));";
const STATUS: &str = "tools.manage_task({Action: 'status', TaskId: 'none'}).catch(() => null)";
const PAUSE: &str = "await new Promise((resolve) => setTimeout(resolve, 50));";
const WAIT_MS: u64 = 30_000;
const HANG_WAIT_MS: u64 = 3_600_000;
const DURABLE_TURN: &str = "antigravity-streak-durable";
const STEERED_TURN: &str = "antigravity-streak-steered";
const STEERED_NEXT: &str = "antigravity-streak-steered-next";
const STEER_ID: &str = "antigravity-streak-steer";
const STEER_TEXT: &str = "STEERNOTE keep going";
const STORES: [Store; 3] = [Store::Kv, Store::Log, Store::GateLog];

pub(super) struct StreakRun {
    pub(super) calls: u64,
    pub(super) epochs: u64,
    pub(super) errors: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Batched,
    Single,
    Yielded,
    Mixed,
    Passive,
    Collected,
    Durable,
    Steered,
}

impl Kind {
    const LIVE: [Self; 6] = [
        Self::Batched,
        Self::Single,
        Self::Yielded,
        Self::Mixed,
        Self::Passive,
        Self::Collected,
    ];
    const ALL: [Self; 8] = [
        Self::Batched,
        Self::Single,
        Self::Yielded,
        Self::Mixed,
        Self::Passive,
        Self::Collected,
        Self::Durable,
        Self::Steered,
    ];

    const fn mark(self) -> &'static str {
        match self {
            Self::Batched => "STREAKBATCHED",
            Self::Single => "STREAKSINGLE",
            Self::Yielded => "STREAKYIELDED",
            Self::Mixed => "STREAKMIXED",
            Self::Passive => "STREAKPASSIVE",
            Self::Collected => "STREAKCOLLECTED",
            Self::Durable => "STREAKDURABLE",
            Self::Steered => "STREAKSTEERED",
        }
    }

    const fn session(self) -> &'static str {
        match self {
            Self::Batched => "0190f5a2-7c1e-7000-8000-0000000a6d11",
            Self::Single => "0190f5a2-7c1e-7000-8000-0000000a6d12",
            Self::Yielded => "0190f5a2-7c1e-7000-8000-0000000a6d13",
            Self::Mixed => "0190f5a2-7c1e-7000-8000-0000000a6d14",
            Self::Passive => "0190f5a2-7c1e-7000-8000-0000000a6d15",
            Self::Collected => "0190f5a2-7c1e-7000-8000-0000000a6d17",
            Self::Durable => "0190f5a2-7c1e-7000-8000-0000000a6d16",
            Self::Steered => "0190f5a2-7c1e-7000-8000-0000000a6d18",
        }
    }

    const fn rounds(self) -> u32 {
        match self {
            Self::Batched | Self::Yielded | Self::Collected => 4,
            Self::Durable => 3,
            Self::Single | Self::Mixed | Self::Passive | Self::Steered => 2,
        }
    }

    const fn reminded(self) -> Option<u32> {
        match self {
            Self::Single | Self::Mixed | Self::Steered => Some(2),
            Self::Collected => Some(4),
            Self::Batched | Self::Yielded | Self::Passive | Self::Durable => None,
        }
    }

    const fn collected(self) -> Option<u32> {
        match self {
            Self::Collected => Some(3),
            _ => None,
        }
    }

    const fn mutation(self) -> &'static str {
        match self {
            Self::Batched => "antigravity_code_mode_batch_uncounted",
            Self::Single => "antigravity_code_mode_streak_ignored",
            Self::Yielded | Self::Collected => "antigravity_code_mode_wait_counted",
            Self::Mixed | Self::Passive => "antigravity_code_mode_nested_passive_counted",
            Self::Durable => "antigravity_code_mode_load_unpersisted",
            Self::Steered => "antigravity_code_mode_notice_streak_lost",
        }
    }

    fn parts(self, round: u32, contents: &str) -> Vec<Value> {
        if round >= self.rounds() {
            return vec![json!({"text": DONE})];
        }
        match (self, round) {
            (Self::Batched, _) => vec![cell(&[RUN, RUN])],
            (Self::Single | Self::Steered, _) => vec![cell(&[RUN])],
            (Self::Mixed, _) => vec![cell(&[RUN, STATUS])],
            (Self::Passive, _) => vec![cell(&[STATUS])],
            (Self::Yielded, 0 | 2) => vec![yielded()],
            (Self::Collected, 0) => vec![started()],
            (Self::Collected, 1 | 3) => vec![cell(&[RUN])],
            (Self::Yielded | Self::Collected, _) => {
                vec![
                    running(contents)
                        .map_or_else(|| json!({"text": DONE}), |cell| wait(&cell, WAIT_MS)),
                ]
            }
            (Self::Durable, 0) => vec![cell(&[RUN])],
            (Self::Durable, 1) => vec![yielded_hang()],
            (Self::Durable, _) => {
                let held = running(contents)
                    .map_or_else(|| wait("none", WAIT_MS), |cell| wait(&cell, HANG_WAIT_MS));
                vec![cell(&[RUN, RUN]), held]
            }
        }
    }
}

struct QuickShell {
    hang: Arc<AtomicBool>,
}

impl ShellExecutor for QuickShell {
    fn execute<'a>(
        &'a self,
        command: ExecCommand,
        _workspace: &'a std::path::Path,
    ) -> ProcessFuture<'a, ExecCommandResult> {
        Box::pin(async move {
            if command.script == "hang" && self.hang.swap(false, Ordering::AcqRel) {
                loop {
                    nanocode_platform::sleep(POLL).await;
                }
            }
            if command.script == "slow" {
                nanocode_platform::sleep(std::time::Duration::from_millis(SLOW_MS)).await;
            }
            ExecCommandResult {
                error: None,
                chunk_id: None,
                wall_time_seconds: 0.0,
                exit_code: Some(0),
                session_id: None,
                original_token_count: None,
                output: String::new(),
                time_left_seconds: None,
            }
        })
    }

    fn write_stdin(&self, request: WriteStdin) -> ProcessFuture<'_, ExecCommandResult> {
        NoShell.write_stdin(request)
    }

    fn terminate_all(&self) -> ProcessFuture<'_, ()> {
        NoShell.terminate_all()
    }
}

#[derive(Clone, Copy)]
struct Seen {
    kind: Kind,
    rounds: u32,
    reminded: bool,
    ran: bool,
}

#[derive(Default)]
struct StreakWire {
    calls: AtomicU64,
    seen: Atom<Vec<Seen>>,
    hang: Arc<AtomicBool>,
    holding: Signal,
    steered: Signal,
    stalled: Signal,
    stall: AtomicBool,
}

impl StreakWire {
    async fn hold(&self, round: u32) {
        match round {
            0 => {
                self.holding.fire();
                self.steered.wait().await;
            }
            1 if self.stall.swap(false, Ordering::AcqRel) => {
                self.stalled.fire();
                loop {
                    nanocode_platform::sleep(POLL).await;
                }
            }
            _ => {}
        }
    }
}

struct StreakSender(Arc<StreakWire>);

fn cell(calls: &[&str]) -> Value {
    let calls = calls.join(", ");
    json!({"functionCall": {"name": "exec", "args": {
        "code": format!("await Promise.all([{calls}]);\ntext('ran');")
    }}})
}

fn yielded() -> Value {
    json!({"functionCall": {"name": "exec", "args": {
        "code": format!("yield_control();\n{PAUSE}\nawait {RUN};\ntext('ran');")
    }}})
}

fn started() -> Value {
    json!({"functionCall": {"name": "exec", "args": {
        "code": format!(
            "const a = {SLOW};\nconst b = {SLOW};\n{TICK}\nyield_control();\n\
             await Promise.all([a, b]);\ntext('ran');"
        )
    }}})
}

fn yielded_hang() -> Value {
    json!({"functionCall": {"name": "exec", "args": {
        "code": format!("yield_control();\nawait {HANG};\ntext('ran');")
    }}})
}

fn wait(cell: &str, yield_time_ms: u64) -> Value {
    json!({"functionCall": {"name": "wait", "args": {
        "cell_id": cell,
        "yield_time_ms": yield_time_ms
    }}})
}

fn running(contents: &str) -> Option<String> {
    let (_, after) = contents.rsplit_once(RUNNING)?;
    let cell: String = after
        .chars()
        .take_while(char::is_ascii_alphanumeric)
        .collect();
    (!cell.is_empty()).then_some(cell)
}

fn rounds(body: &Value) -> u32 {
    let rounds = body["contents"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|content| {
            content["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|part| part.get("functionResponse").is_some())
        })
        .count();
    u32::try_from(rounds).unwrap_or(u32::MAX)
}

impl nanocode_http::layer::Sender for StreakSender {
    fn send(
        &self,
        request: nanocode_http::layer::Request,
    ) -> nanocode_http::layer::BoxFuture<
        '_,
        Result<nanocode_http::layer::Response, nanocode_http::layer::Error>,
    > {
        Box::pin(async move {
            let wire = &self.0;
            wire.calls.fetch_add(1, Ordering::AcqRel);
            let text = String::from_utf8_lossy(&request.body.collect().await?).into_owned();
            let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            let Some(kind) = Kind::ALL
                .into_iter()
                .find(|kind| text.contains(kind.mark()))
            else {
                return Ok(model_response(vec![json!({"text": DONE})], true));
            };
            let contents = body["contents"].to_string();
            let round = rounds(&body);
            let reminded = contents.contains(REMINDER);
            let ran = body["contents"]
                .as_array()
                .into_iter()
                .flatten()
                .next_back()
                .is_some_and(|last| last.to_string().contains("ran"));
            wire.seen.update(|seen| {
                seen.push(Seen {
                    kind,
                    rounds: round,
                    reminded,
                    ran,
                });
            });
            if kind == Kind::Steered {
                wire.hold(round).await;
            }
            Ok(model_response(kind.parts(round, &contents), true))
        })
    }
}

fn streak_tools(
    gate: Option<Arc<dyn nanocode::turnlog::EffectGate>>,
    hang: Arc<AtomicBool>,
) -> Result<Tools, String> {
    let tools = nanocode::antigravity::host_tools(
        std::env::temp_dir(),
        std::env::temp_dir().join("nanocode-sim-antigravity"),
        Arc::new(NoFiles),
        Arc::new(QuickShell { hang }),
    )
    .map_err(|error| error.to_string())?;
    let Some(gate) = gate else {
        return Ok(tools);
    };
    tools
        .into_builder()
        .effect_gate(gate)
        .build()
        .map_err(|error| error.to_string())
}

async fn prompted(
    agent: &nanocode::Agent,
    request: PromptRequest,
    label: &str,
) -> Result<(), String> {
    let done = agent
        .prompt(request)
        .await
        .map_err(|error| format!("{label} admit: {error}"))?
        .result()
        .await
        .map_err(|error| format!("{label}: {error}"))?;
    match done.final_message == DONE {
        true => Ok(()),
        false => Err(format!("{label} ended with {:?}", done.final_message)),
    }
}

async fn live(wire: Arc<StreakWire>, media: &Media) -> Result<(), String> {
    let (store, _parts) = media.open(Store::Kv).await?;
    let hang = Arc::clone(&wire.hang);
    let runtime = runtime(
        Arc::new(StreakSender(wire)),
        store,
        streak_tools(None, hang)?,
        false,
    )?;
    for kind in Kind::LIVE {
        let (agent, events) = runtime
            .spawn()
            .session_id(kind.session())
            .build()
            .await
            .map_err(|error| format!("open: {error}"))?;
        drop(events);
        let request = PromptRequest::new(kind.mark()).request_id(kind.mark());
        prompted(&agent, request, kind.mark()).await?;
        agent
            .shutdown()
            .await
            .map_err(|error| format!("shutdown: {error}"))?;
    }
    Ok(())
}

struct WaitExternal;

impl nanocode_gates::Tools for WaitExternal {
    fn effect(&self, tool: &str) -> nanocode_turnlog::EffectClass {
        match tool {
            "wait" => nanocode_turnlog::EffectClass::External,
            _ => nanocode_turnlog::EffectClass::None,
        }
    }
}

async fn durable_runtime(
    wire: Arc<StreakWire>,
    media: &Media,
    store: Store,
) -> Result<Nanocode, String> {
    let hang = Arc::clone(&wire.hang);
    if store == Store::GateLog {
        let facts = media.gate_facts(Arc::new(WaitExternal));
        let sessions = nanocode::session_store(GateStateStore::new(Arc::clone(&facts)))
            .map_err(|error| format!("session store: {error}"))?;
        return Nanocode::builder()
            .tools(streak_tools(None, hang)?)
            .runner_management(false)
            .thinking(Thinking::Low)
            .workspace(std::env::temp_dir())
            .durability(sessions)
            .gates(facts)
            .google(harness(Arc::new(StreakSender(wire)), false))
            .for_backend::<Gemini>()
            .model(MODEL)
            .build()
            .map_err(|error| format!("runtime build: {error}"));
    }
    let (sessions, parts) = media.open(store).await?;
    let gate = parts.as_ref().map(|parts| Arc::clone(&parts.gate));
    runtime(
        Arc::new(StreakSender(wire)),
        sessions,
        streak_tools(gate, hang)?,
        false,
    )
}

async fn durable(
    wire: Arc<StreakWire>,
    media: &Media,
    store: Store,
    fresh: bool,
) -> Result<(), String> {
    let runtime = durable_runtime(wire, media, store).await?;
    let kind = Kind::Durable;
    let create = fresh || store == Store::GateLog;
    let (agent, events) = match create {
        true => runtime.spawn().session_id(kind.session()).build().await,
        false => runtime.open_session(kind.session()).await,
    }
    .map_err(|error| format!("open: {error}"))?;
    drop(events);
    let request = match create {
        true => PromptRequest::new(kind.mark()),
        false => PromptRequest::new(
            runtime
                .durable_prompt(&agent, DURABLE_TURN)
                .await
                .map_err(|error| format!("durable prompt: {error}"))?
                .ok_or("the durable streak turn's prompt is not stored")?,
        ),
    };
    prompted(&agent, request.request_id(DURABLE_TURN), DURABLE_TURN).await
}

fn check(seen: &[Seen], kinds: &[Kind], label: &str) -> Vec<String> {
    let mut wrong = Vec::new();
    for &kind in kinds {
        let mine = seen
            .iter()
            .filter(|held| held.kind == kind)
            .collect::<Vec<_>>();
        let reached = mine.iter().map(|held| held.rounds).max();
        if reached != Some(kind.rounds()) {
            wrong.push(format!(
                "{label} {kind:?} stopped after {reached:?} rounds, not {}",
                kind.rounds()
            ));
        }
        if let Some(held) = mine
            .iter()
            .find(|held| held.reminded != (kind.reminded() == Some(held.rounds)))
        {
            wrong.push(format!(
                "{}: {label} {kind:?} request after {} rounds has reminder {}",
                kind.mutation(),
                held.rounds,
                held.reminded
            ));
        }
        if let Some(held) = mine
            .iter()
            .find(|held| kind.collected() == Some(held.rounds) && !held.ran)
        {
            wrong.push(format!(
                "{}: {label} {kind:?} request after {} rounds lacks the collected cell output",
                kind.mutation(),
                held.rounds
            ));
        }
    }
    wrong
}

fn live_case(seed: u64) -> (u64, Vec<String>) {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let wire = Arc::new(StreakWire::default());
    let label = "antigravity streak";
    let mut wrong = Vec::new();
    match epoch(seed, &clock, label, live(Arc::clone(&wire), &media)) {
        (_, Some(Ok(()))) => wrong.extend(check(&wire.seen.get(), &Kind::LIVE, label)),
        (_, Some(Err(error))) => wrong.push(error),
        (ended, None) => wrong.push(format!("{label} ended {ended:?} without a result")),
    }
    (wire.calls.load(Ordering::Acquire), wrong)
}

fn durable_case(seed: u64, store: Store) -> StreakRun {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let wire = Arc::new(StreakWire::default());
    wire.hang.store(true, Ordering::Release);
    let label = format!("antigravity streak {store:?}");
    let mut crashes = 0_u64;
    let mut epochs = 0_u64;
    let mut finished = false;
    let mut wrong = Vec::new();
    for number in 0..EPOCHS_MAX {
        epochs += 1;
        let work = durable(Arc::clone(&wire), &media, store, crashes == 0);
        match epoch(seed, &clock, &format!("{label} {number}"), work) {
            (Ended::Finished, Some(Ok(()))) => {
                finished = true;
                wrong.extend(check(&wire.seen.get(), &[Kind::Durable], &label));
                break;
            }
            (Ended::Crashed | Ended::Stuck, _) => crashes += 1,
            (Ended::Finished, Some(Err(error))) => {
                wrong.push(format!("{label}: {error}"));
                break;
            }
            (Ended::Finished, None) => {
                wrong.push(format!("{label} ended without a result"));
                break;
            }
        }
    }
    if !finished && wrong.is_empty() {
        wrong.push(format!("{label} did not finish after {EPOCHS_MAX} epochs"));
    }
    if crashes == 0 {
        wrong.push(format!("{label} crashed 0 times"));
    }
    StreakRun {
        calls: wire.calls.load(Ordering::Acquire),
        epochs,
        errors: wrong,
    }
}

async fn steered_first(wire: Arc<StreakWire>, media: &Media) -> Result<(), String> {
    let runtime = durable_runtime(Arc::clone(&wire), media, Store::GateLog).await?;
    let kind = Kind::Steered;
    let (agent, events) = runtime
        .spawn()
        .session_id(kind.session())
        .build()
        .await
        .map_err(|error| format!("open: {error}"))?;
    drop(events);
    let turn = agent
        .prompt(PromptRequest::new(kind.mark()).request_id(STEERED_TURN))
        .await
        .map_err(|error| format!("{STEERED_TURN} admit: {error}"))?;
    wire.holding.wait().await;
    let steered = turn
        .control()
        .steer_with_id(STEER_ID.to_owned(), Prompt::new(STEER_TEXT))
        .await;
    wire.steered.fire();
    steered.map_err(|error| format!("{STEERED_TURN} steer: {error}"))?;
    wire.stalled.wait().await;
    turn.cancel()
        .await
        .map_err(|error| format!("{STEERED_TURN} cancel: {error}"))?;
    let ended = turn.result().await;
    if !matches!(ended, Err(nanocode::NanocodeError::TurnCancelled)) {
        return Err(format!(
            "{STEERED_TURN} ended with {:?}, not cancelled",
            ended.map(|done| done.final_message)
        ));
    }
    agent
        .shutdown()
        .await
        .map_err(|error| format!("shutdown: {error}"))
}

async fn steered_next(wire: Arc<StreakWire>, media: &Media) -> Result<(), String> {
    let runtime = durable_runtime(wire, media, Store::GateLog).await?;
    let kind = Kind::Steered;
    let (agent, events) = runtime
        .spawn()
        .session_id(kind.session())
        .build()
        .await
        .map_err(|error| format!("reopen: {error}"))?;
    drop(events);
    let request = PromptRequest::new(kind.mark()).request_id(STEERED_NEXT);
    prompted(&agent, request, STEERED_NEXT).await
}

fn steered_case(seed: u64) -> StreakRun {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let wire = Arc::new(StreakWire::default());
    wire.stall.store(true, Ordering::Release);
    let label = "antigravity streak steered";
    let mut errors = Vec::new();
    let first = epoch(
        seed,
        &clock,
        STEERED_TURN,
        steered_first(Arc::clone(&wire), &media),
    );
    let next = match first {
        (_, Some(Ok(()))) => epoch(
            seed,
            &clock,
            STEERED_NEXT,
            steered_next(Arc::clone(&wire), &media),
        ),
        other => other,
    };
    match next {
        (_, Some(Ok(()))) => errors.extend(check(&wire.seen.get(), &[Kind::Steered], label)),
        (_, Some(Err(error))) => errors.push(format!("{label}: {error}")),
        (ended, None) => errors.push(format!("{label} ended {ended:?} without a result")),
    }
    StreakRun {
        calls: wire.calls.load(Ordering::Acquire),
        epochs: 2,
        errors,
    }
}

pub(super) fn simulate(seed: u64) -> StreakRun {
    let (calls, errors) = live_case(seed);
    let mut total = StreakRun {
        calls,
        epochs: 1,
        errors,
    };
    for run in STORES
        .into_iter()
        .map(|store| durable_case(seed, store))
        .chain(std::iter::once_with(|| steered_case(seed)))
    {
        total.calls += run.calls;
        total.epochs += run.epochs;
        total.errors.extend(run.errors);
    }
    total
}
