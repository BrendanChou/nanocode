use super::*;
use crate::steercarry::CRASH_AFTER;
use nanocode::CodeModeExecutors;
use nanocode_agent_core::events::{AgentEventKind, AgentEvents};
use nanocode_code_mode::{
    code_mode::{CellJournals, LocalCells},
    embedded::{
        CodeModeExecution, CodeModeHost, CodeModeHostError, CodeModeObserver, EmbeddedToolMode,
        HostFuture,
    },
    remote::ExecutorSelection,
};
use nanocode_gates::cells::GateCells;
use nanocode_http::layer::{BoxFuture, Error, Request, Response, Sender};
use nanocode_tool_host::{Tool, ToolContext, ToolDefinition, effects::EffectGate};

const PROBE: &str = "probe";
const STALL: &str = "stall";
const PRIMARY: &str = "primary";
const FALLBACK: &str = "fallback";
const THIRD: &str = "third";
const ISOLATED: &str = "isolated";
const DEFAULT_HAND: &str = "default";
const SELECTED_HAND: &str = "selected";
const UNKNOWN_MARKER: &str = "outcome is unknown";
const IN_FLIGHT_YIELD_MS: u64 = CRASH_AFTER
    .as_secs()
    .saturating_mul(1_000)
    .saturating_mul(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryMode {
    Delegate,
    ErrorMessage,
    ErrorRefused,
    ExplicitUnsent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    UnsentJournaledKv,
    UnsentExplicitGateLog,
    UnknownNone,
    ErrorMessage,
    ErrorRefused,
    RecordedNestedCall,
    RepliedBeforeCrash,
    CompositeUnknownPrimary,
    CompositeFallbackReply,
    CompositeDisconnectedFallback,
    CompositeDisconnectedDefault,
    NativeCompositeFallbackReply,
    CompositeThirdExecutorUnsent,
    CompositeDetachedIsolatedHand,
    CompositeDetachedLoneDefault,
    CompositeRefusalWithUnrecordedRoutes,
    NativeCompositeJournaledMiss,
    NativeUnknownWithoutLocalJournal,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EpochPhase {
    First,
    Second,
}

#[derive(Clone, Copy)]
struct HostMode {
    hang_before_execute: bool,
    gate_before_hang: bool,
    hang_after_reply: bool,
    recovery: RecoveryMode,
}

#[derive(Default)]
struct SharedState {
    model_calls: AtomicU64,
    bodies: Atom<Vec<Value>>,
    executes: AtomicU64,
    executed_ids: Atom<Vec<String>>,
    recovers: AtomicU64,
    recovered_ids: Atom<Vec<String>>,
    probe_runs: AtomicU64,
    probe_ids: Atom<Vec<String>>,
    stall_once: AtomicBool,
}

struct ProbeHandler(Arc<SharedState>);

impl nanocode::FunctionHandler for ProbeHandler {
    fn call<'a>(
        &'a self,
        name: &'a str,
        _input: Value,
        context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        let call_id = context.call_id().to_owned();
        Box::pin(async move {
            if name == STALL {
                if self.0.stall_once.swap(false, Ordering::AcqRel) {
                    std::future::pending::<()>().await;
                }
                return Ok(json!({"ok": true}));
            }
            let runs = self.0.probe_runs.fetch_add(1, Ordering::AcqRel) + 1;
            self.0.probe_ids.update(|ids| ids.push(call_id.clone()));
            Ok(json!({"call_id": call_id, "runs": runs}))
        })
    }
}

struct UnsentEffects;

impl nanocode_gates::Tools for UnsentEffects {
    fn effect(&self, _tool: &str) -> nanocode_tool_host::effects::EffectClass {
        nanocode_tool_host::effects::EffectClass::External
    }

    fn recover<'a>(
        &'a self,
        _tool: &'a str,
        _key: &'a Key,
    ) -> nanocode::HostFuture<'a, Result<Recovered, String>> {
        Box::pin(async { Ok(Recovered::NotDispatched) })
    }
}

struct SimCellHost {
    inner: LocalCells,
    shared: Arc<SharedState>,
    mode: HostMode,
}

impl SimCellHost {
    fn record_recover(&self, call_id: &str) {
        self.shared.recovers.fetch_add(1, Ordering::AcqRel);
        self.shared
            .recovered_ids
            .update(|ids| ids.push(call_id.to_owned()));
    }

    fn synthetic_recovery(&self) -> Option<Result<Option<CodeModeExecution>, CodeModeHostError>> {
        match self.mode.recovery {
            RecoveryMode::Delegate => None,
            RecoveryMode::ErrorMessage => {
                Some(Err(CodeModeHostError::new("hand restarted while cell ran")))
            }
            RecoveryMode::ErrorRefused => Some(Err(CodeModeHostError::refused(
                "cell request refused after send",
                vec![1],
            ))),
            RecoveryMode::ExplicitUnsent => Some(Err(CodeModeHostError::unsent(
                "cell was not dispatched before disconnect",
            ))),
        }
    }
}

impl CodeModeHost for SimCellHost {
    fn tool_mode(&self) -> EmbeddedToolMode {
        EmbeddedToolMode::CodeOnly
    }

    fn supports_cells(&self) -> bool {
        true
    }

    fn tool_definitions(&self, session_id: &str) -> Result<Vec<ToolDefinition>, CodeModeHostError> {
        self.inner.tool_definitions(session_id)
    }

    fn adopt<'a>(
        &'a self,
        context: ToolContext<'a>,
        tools: Vec<Arc<dyn Tool>>,
    ) -> HostFuture<'a, ()> {
        self.inner.adopt(context, tools)
    }

    fn execute<'a>(
        &'a self,
        source: &'a str,
        context: ToolContext<'a>,
    ) -> HostFuture<'a, Result<CodeModeExecution, CodeModeHostError>> {
        self.execute_with_local_tools(source, context, Vec::new(), None)
    }

    fn execute_with_local_tools<'a>(
        &'a self,
        source: &'a str,
        context: ToolContext<'a>,
        tools: Vec<Arc<dyn Tool>>,
        observer: Option<&'a mut dyn CodeModeObserver>,
    ) -> HostFuture<'a, Result<CodeModeExecution, CodeModeHostError>> {
        Box::pin(async move {
            if self.mode.hang_before_execute {
                if self.mode.gate_before_hang
                    && let Some(gate) = context.cell_gate()
                {
                    let _ = gate.gate().await;
                }
                std::future::pending::<()>().await;
            }
            self.shared.executes.fetch_add(1, Ordering::AcqRel);
            self.shared
                .executed_ids
                .update(|ids| ids.push(context.call_id().to_owned()));
            let outcome = self
                .inner
                .execute_with_local_tools(source, context, tools, observer)
                .await;
            if self.mode.hang_after_reply {
                std::future::pending::<()>().await;
            }
            outcome
        })
    }

    fn recover<'a>(
        &'a self,
        context: ToolContext<'a>,
    ) -> HostFuture<'a, Result<Option<CodeModeExecution>, CodeModeHostError>> {
        Box::pin(async move {
            self.record_recover(context.call_id());
            match self.synthetic_recovery() {
                Some(outcome) => outcome,
                None => self.inner.recover(context).await,
            }
        })
    }

    fn recover_with_local_tools<'a>(
        &'a self,
        context: ToolContext<'a>,
        tools: Vec<Arc<dyn Tool>>,
    ) -> HostFuture<'a, Result<Option<CodeModeExecution>, CodeModeHostError>> {
        Box::pin(async move {
            self.record_recover(context.call_id());
            match self.synthetic_recovery() {
                Some(outcome) => outcome,
                None => self.inner.recover_with_local_tools(context, tools).await,
            }
        })
    }
}

struct CellSender {
    shared: Arc<SharedState>,
    call_id: &'static str,
    code: &'static str,
    yield_time_ms: Option<u64>,
}

impl Sender for CellSender {
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Response, Error>> {
        Box::pin(async move {
            self.shared.model_calls.fetch_add(1, Ordering::AcqRel);
            let bytes = request.body.collect().await?;
            let body: Value =
                serde_json::from_slice(&bytes).map_err(|error| Error::new(error.to_string()))?;
            let answered = has_function_response(&body);
            self.shared
                .bodies
                .update(|bodies| bodies.push(body.clone()));
            let args = match self.yield_time_ms {
                Some(ms) => json!({"code": self.code, "yield_time_ms": ms}),
                None => json!({"code": self.code}),
            };
            let parts = match answered {
                true => vec![json!({"text": DONE})],
                false => vec![json!({
                    "functionCall": {
                        "id": self.call_id,
                        "name": "exec",
                        "args": args,
                    }
                })],
            };
            Ok(model_response(parts, true))
        })
    }
}

fn has_function_response(body: &Value) -> bool {
    body["contents"].as_array().is_some_and(|contents| {
        contents.iter().any(|content| {
            content["parts"]
                .as_array()
                .is_some_and(|parts| parts.iter().any(|part| !part["functionResponse"].is_null()))
        })
    })
}

fn last_function_response(bodies: &[Value]) -> Option<&Value> {
    bodies.last()?["contents"]
        .as_array()?
        .iter()
        .rev()
        .flat_map(|content| content["parts"].as_array().into_iter().flatten())
        .find_map(|part| part.get("functionResponse"))
}

fn rendered_payload(rendered: &str) -> Option<&str> {
    let rest = rendered.strip_prefix("Script completed\n")?;
    let (_, payload) = rest.split_once("\nOutput:\n\n")?;
    Some(payload)
}

struct Spec {
    scenario: Scenario,
    store: Store,
    journaled: bool,
    call_id: &'static str,
    turn_id: &'static str,
    code: &'static str,
    yield_time_ms: Option<u64>,
}

pub(super) const CASES: u64 = Scenario::ALL.len() as u64;

impl Scenario {
    const ALL: [Self; 18] = [
        Self::UnsentJournaledKv,
        Self::UnsentExplicitGateLog,
        Self::UnknownNone,
        Self::ErrorMessage,
        Self::ErrorRefused,
        Self::RecordedNestedCall,
        Self::RepliedBeforeCrash,
        Self::CompositeUnknownPrimary,
        Self::CompositeFallbackReply,
        Self::CompositeDisconnectedFallback,
        Self::CompositeDisconnectedDefault,
        Self::NativeCompositeFallbackReply,
        Self::CompositeThirdExecutorUnsent,
        Self::CompositeDetachedIsolatedHand,
        Self::CompositeDetachedLoneDefault,
        Self::CompositeRefusalWithUnrecordedRoutes,
        Self::NativeCompositeJournaledMiss,
        Self::NativeUnknownWithoutLocalJournal,
    ];

    const fn ids(self) -> (&'static str, &'static str) {
        match self {
            Self::UnsentJournaledKv => ("call_unsent_kv", "turn-unsent-kv"),
            Self::UnsentExplicitGateLog => ("call_unsent_gate", "turn-unsent-gate"),
            Self::UnknownNone => ("call_unknown_none", "turn-unknown-none"),
            Self::ErrorMessage => ("call_error_msg", "turn-error-msg"),
            Self::ErrorRefused => ("call_error_refused", "turn-error-refused"),
            Self::RecordedNestedCall => ("call_recorded_nested", "turn-recorded-nested"),
            Self::RepliedBeforeCrash => ("call_replied_before_crash", "turn-replied-before-crash"),
            Self::CompositeUnknownPrimary => ("call_composite_unknown", "turn-composite-unknown"),
            Self::CompositeFallbackReply => ("call_composite_fallback", "turn-composite-fallback"),
            Self::CompositeDisconnectedFallback => {
                ("call_composite_disconnected", "turn-composite-disconnected")
            }
            Self::CompositeDisconnectedDefault => (
                "call_composite_disconnected_default",
                "turn-composite-disconnected-default",
            ),
            Self::NativeCompositeFallbackReply => (
                "call_native_composite_fallback",
                "turn-native-composite-fallback",
            ),
            Self::CompositeThirdExecutorUnsent => {
                ("call_composite_third_unsent", "turn-composite-third-unsent")
            }
            Self::CompositeDetachedIsolatedHand => (
                "call_composite_detached_isolated",
                "turn-composite-detached-isolated",
            ),
            Self::CompositeDetachedLoneDefault => (
                "call_composite_detached_lone_default",
                "turn-composite-detached-lone-default",
            ),
            Self::CompositeRefusalWithUnrecordedRoutes => (
                "call_composite_refusal_unrecorded",
                "turn-composite-refusal-unrecorded",
            ),
            Self::NativeCompositeJournaledMiss => (
                "call_native_composite_journaled_miss",
                "turn-native-composite-journaled-miss",
            ),
            Self::NativeUnknownWithoutLocalJournal => (
                "call_native_unknown_no_journal",
                "turn-native-unknown-no-journal",
            ),
        }
    }

    const fn code(self) -> &'static str {
        match self {
            Self::UnsentJournaledKv
            | Self::UnsentExplicitGateLog
            | Self::CompositeThirdExecutorUnsent
            | Self::CompositeRefusalWithUnrecordedRoutes
            | Self::NativeCompositeJournaledMiss => {
                "const p = await tools.probe({}); text('fresh:' + p.call_id + ':' + p.runs);"
            }
            Self::UnknownNone | Self::ErrorMessage | Self::ErrorRefused => {
                "const p = await tools.probe({}); text('unexpected:' + p.runs);"
            }
            Self::RecordedNestedCall | Self::NativeUnknownWithoutLocalJournal => {
                "const p = await tools.probe({}); await tools.stall({}); text('fresh:' + p.runs);"
            }
            Self::RepliedBeforeCrash => {
                "const p = await tools.probe({}); text('replied:' + p.runs);"
            }
            Self::CompositeUnknownPrimary
            | Self::CompositeDisconnectedFallback
            | Self::CompositeDisconnectedDefault
            | Self::CompositeDetachedIsolatedHand
            | Self::CompositeDetachedLoneDefault => {
                "const p = await tools.probe({}); text('composite:' + p.runs);"
            }
            Self::CompositeFallbackReply | Self::NativeCompositeFallbackReply => {
                "const p = await tools.probe({}); text('fallback:' + p.runs);"
            }
        }
    }

    const fn spec(self) -> Spec {
        let (call_id, turn_id) = self.ids();
        Spec {
            scenario: self,
            store: match self {
                Self::UnsentExplicitGateLog => Store::GateLog,
                _ => Store::Kv,
            },
            journaled: !matches!(self, Self::UnknownNone | Self::CompositeUnknownPrimary),
            call_id,
            turn_id,
            code: self.code(),
            yield_time_ms: match self {
                Self::RecordedNestedCall | Self::NativeUnknownWithoutLocalJournal => {
                    Some(IN_FLIGHT_YIELD_MS)
                }
                _ => None,
            },
        }
    }

    const fn first_mode(self) -> HostMode {
        match self {
            Self::RecordedNestedCall | Self::NativeUnknownWithoutLocalJournal => HostMode {
                hang_before_execute: false,
                gate_before_hang: false,
                hang_after_reply: false,
                recovery: RecoveryMode::Delegate,
            },
            Self::RepliedBeforeCrash
            | Self::CompositeUnknownPrimary
            | Self::CompositeFallbackReply
            | Self::CompositeDisconnectedFallback
            | Self::CompositeDisconnectedDefault
            | Self::CompositeDetachedIsolatedHand
            | Self::CompositeDetachedLoneDefault
            | Self::NativeCompositeFallbackReply => HostMode {
                hang_before_execute: false,
                gate_before_hang: false,
                hang_after_reply: true,
                recovery: RecoveryMode::Delegate,
            },
            Self::UnsentExplicitGateLog => HostMode {
                hang_before_execute: true,
                gate_before_hang: true,
                hang_after_reply: false,
                recovery: RecoveryMode::ExplicitUnsent,
            },
            Self::UnsentJournaledKv
            | Self::UnknownNone
            | Self::ErrorMessage
            | Self::ErrorRefused
            | Self::CompositeThirdExecutorUnsent
            | Self::CompositeRefusalWithUnrecordedRoutes
            | Self::NativeCompositeJournaledMiss => HostMode {
                hang_before_execute: true,
                gate_before_hang: false,
                hang_after_reply: false,
                recovery: RecoveryMode::Delegate,
            },
        }
    }

    const fn second_mode(self) -> HostMode {
        let recovery = match self {
            Self::UnsentExplicitGateLog
            | Self::CompositeRefusalWithUnrecordedRoutes
            | Self::NativeUnknownWithoutLocalJournal => RecoveryMode::ExplicitUnsent,
            Self::ErrorMessage => RecoveryMode::ErrorMessage,
            Self::ErrorRefused => RecoveryMode::ErrorRefused,
            _ => RecoveryMode::Delegate,
        };
        HostMode {
            hang_before_execute: false,
            gate_before_hang: false,
            hang_after_reply: false,
            recovery,
        }
    }

    const fn first_epoch_counts(self) -> (u64, u64) {
        match self {
            Self::NativeUnknownWithoutLocalJournal => (0, 1),
            Self::RecordedNestedCall
            | Self::RepliedBeforeCrash
            | Self::CompositeUnknownPrimary
            | Self::CompositeFallbackReply
            | Self::CompositeDisconnectedFallback
            | Self::CompositeDisconnectedDefault
            | Self::CompositeDetachedIsolatedHand
            | Self::CompositeDetachedLoneDefault
            | Self::NativeCompositeFallbackReply => (1, 1),
            Self::UnsentJournaledKv
            | Self::UnsentExplicitGateLog
            | Self::UnknownNone
            | Self::ErrorMessage
            | Self::ErrorRefused
            | Self::CompositeThirdExecutorUnsent
            | Self::CompositeRefusalWithUnrecordedRoutes
            | Self::NativeCompositeJournaledMiss => (0, 0),
        }
    }
}

fn cell_journals(store: &Arc<MemoryGates>) -> CellJournals {
    let sink: SharedGates = store.clone();
    CellJournals::with_sink(GateCells::new_sync(sink))
}

fn journaled_cells(store: &Arc<MemoryGates>) -> LocalCells {
    LocalCells::new().journals(cell_journals(store))
}

fn empty_journaled_cells() -> LocalCells {
    journaled_cells(&Arc::new(MemoryGates::new()))
}

fn sim_host(inner: LocalCells, shared: &Arc<SharedState>, mode: HostMode) -> Arc<SimCellHost> {
    Arc::new(SimCellHost {
        inner,
        shared: Arc::clone(shared),
        mode,
    })
}

fn build_disconnected(
    scenario: Scenario,
    shared: &Arc<SharedState>,
    cell_store: &Arc<MemoryGates>,
    phase: EpochPhase,
    mode: HostMode,
) -> CodeModeExecutors {
    let executors = CodeModeExecutors::new();
    if scenario == Scenario::CompositeDisconnectedFallback {
        let fallback: Arc<str> = Arc::from(FALLBACK);
        executors.set_fallback(Some(Arc::clone(&fallback)));
        match phase {
            EpochPhase::First => {
                executors.insert(
                    fallback,
                    sim_host(journaled_cells(cell_store), shared, mode),
                );
            }
            EpochPhase::Second => {
                let primary: Arc<str> = Arc::from(PRIMARY);
                let host = sim_host(empty_journaled_cells(), shared, mode);
                executors.insert(Arc::clone(&primary), host);
                executors.set_default(Some(primary));
            }
        }
        return executors;
    }
    if matches!(
        scenario,
        Scenario::CompositeDetachedIsolatedHand | Scenario::CompositeDetachedLoneDefault
    ) {
        let primary: Arc<str> = Arc::from(PRIMARY);
        executors.insert(
            Arc::clone(&primary),
            sim_host(empty_journaled_cells(), shared, mode),
        );
        executors.set_default(Some(primary));
        if scenario == Scenario::CompositeDetachedIsolatedHand {
            let fallback: Arc<str> = Arc::from(FALLBACK);
            executors.insert(
                Arc::clone(&fallback),
                sim_host(empty_journaled_cells(), shared, mode),
            );
            executors.set_fallback(Some(fallback));
        }
        if phase == EpochPhase::First {
            let isolated: Arc<str> = Arc::from(ISOLATED);
            executors.insert(
                Arc::clone(&isolated),
                sim_host(journaled_cells(cell_store), shared, mode),
            );
            executors.select(SESSION, Some(ExecutorSelection::Executor(isolated)));
        }
        return executors;
    }
    let default_hand: Arc<str> = Arc::from(DEFAULT_HAND);
    executors.set_default(Some(Arc::clone(&default_hand)));
    match phase {
        EpochPhase::First => {
            executors.insert(
                default_hand,
                sim_host(journaled_cells(cell_store), shared, mode),
            );
        }
        EpochPhase::Second => {
            let selected: Arc<str> = Arc::from(SELECTED_HAND);
            executors.insert(
                Arc::clone(&selected),
                sim_host(empty_journaled_cells(), shared, mode),
            );
            executors.select(SESSION, Some(ExecutorSelection::Executor(selected)));
        }
    }
    executors
}

fn build_composite(
    scenario: Scenario,
    shared: &Arc<SharedState>,
    cell_store: &Arc<MemoryGates>,
    phase: EpochPhase,
    mode: HostMode,
) -> CodeModeExecutors {
    if matches!(
        scenario,
        Scenario::CompositeDisconnectedFallback
            | Scenario::CompositeDisconnectedDefault
            | Scenario::CompositeDetachedIsolatedHand
            | Scenario::CompositeDetachedLoneDefault
    ) {
        return build_disconnected(scenario, shared, cell_store, phase, mode);
    }
    let executors = CodeModeExecutors::new();
    let primary: Arc<str> = Arc::from(PRIMARY);
    let fallback: Arc<str> = Arc::from(FALLBACK);
    match scenario {
        Scenario::CompositeUnknownPrimary => {
            executors.insert(
                Arc::clone(&primary),
                sim_host(LocalCells::new(), shared, mode),
            );
            executors.insert(Arc::clone(&fallback), Arc::new(journaled_cells(cell_store)));
            executors.set_default(Some(primary));
            executors.set_fallback(Some(fallback));
        }
        Scenario::CompositeThirdExecutorUnsent | Scenario::CompositeRefusalWithUnrecordedRoutes => {
            let delegate_mode = HostMode {
                recovery: RecoveryMode::Delegate,
                ..mode
            };
            let primary_host = sim_host(journaled_cells(cell_store), shared, mode);
            let fallback_host = sim_host(empty_journaled_cells(), shared, delegate_mode);
            let third_host = sim_host(empty_journaled_cells(), shared, delegate_mode);
            executors.insert(Arc::clone(&primary), primary_host);
            executors.insert(Arc::clone(&fallback), fallback_host);
            executors.insert(Arc::from(THIRD), third_host);
            executors.set_default(Some(primary));
            executors.set_fallback(Some(fallback));
        }
        Scenario::NativeCompositeJournaledMiss => {
            let host = sim_host(journaled_cells(cell_store), shared, mode);
            executors.insert(Arc::clone(&primary), host);
            executors.set_default(Some(primary));
        }
        Scenario::NativeUnknownWithoutLocalJournal => {
            if phase == EpochPhase::Second {
                let host = sim_host(empty_journaled_cells(), shared, mode);
                executors.insert(Arc::clone(&primary), host);
                executors.select(SESSION, Some(ExecutorSelection::Executor(primary)));
            }
        }
        _ => {
            let host = sim_host(journaled_cells(cell_store), shared, mode);
            executors.insert(Arc::clone(&fallback), host);
            executors.set_fallback(Some(fallback));
            if phase == EpochPhase::Second {
                executors.insert(Arc::clone(&primary), Arc::new(empty_journaled_cells()));
                executors.set_default(Some(primary));
            }
        }
    }
    executors
}

fn base_tools(shared: &Arc<SharedState>, facts: Option<&Arc<GateFacts>>) -> nanocode::ToolsBuilder {
    let mut builder = Tools::builder().without_defaults();
    for name in [PROBE, STALL] {
        builder = builder.tool(nanocode::FunctionTool::new(
            name,
            "Run a simulated cell probe",
            json!({"type": "object", "properties": {}}),
            Arc::new(ProbeHandler(Arc::clone(shared))),
        ));
    }
    match facts {
        Some(facts) => {
            let gate: Arc<dyn EffectGate> = facts.clone();
            builder.effect_gate(gate)
        }
        None => builder,
    }
}

struct Stores {
    cell: Arc<MemoryGates>,
    local: Arc<MemoryGates>,
}

fn build_tools(
    spec: &Spec,
    shared: &Arc<SharedState>,
    stores: &Stores,
    facts: Option<&Arc<GateFacts>>,
    phase: EpochPhase,
) -> Result<Tools, String> {
    let mode = match phase {
        EpochPhase::First => spec.scenario.first_mode(),
        EpochPhase::Second => spec.scenario.second_mode(),
    };
    let builder = base_tools(shared, facts);
    let builder = match spec.scenario {
        Scenario::NativeCompositeJournaledMiss => {
            let composite = build_composite(spec.scenario, shared, &stores.cell, phase, mode);
            builder
                .cell_journals(cell_journals(&stores.local))
                .code_mode_executors(composite)
        }
        Scenario::NativeUnknownWithoutLocalJournal => {
            let composite = build_composite(spec.scenario, shared, &stores.cell, phase, mode);
            builder
                .cell_journals(CellJournals::new())
                .code_mode_executors(composite)
        }
        Scenario::NativeCompositeFallbackReply => {
            let composite = build_composite(spec.scenario, shared, &stores.cell, phase, mode);
            builder.code_mode_executors(composite)
        }
        Scenario::CompositeUnknownPrimary
        | Scenario::CompositeFallbackReply
        | Scenario::CompositeDisconnectedFallback
        | Scenario::CompositeDisconnectedDefault
        | Scenario::CompositeThirdExecutorUnsent
        | Scenario::CompositeDetachedIsolatedHand
        | Scenario::CompositeDetachedLoneDefault
        | Scenario::CompositeRefusalWithUnrecordedRoutes => {
            let composite = build_composite(spec.scenario, shared, &stores.cell, phase, mode);
            builder.code_mode_host(composite)
        }
        _ => {
            let local = match spec.journaled {
                true => journaled_cells(&stores.cell),
                false => LocalCells::new(),
            };
            builder.code_mode_host(SimCellHost {
                inner: local,
                shared: Arc::clone(shared),
                mode,
            })
        }
    };
    builder
        .build()
        .map_err(|error| format!("cell tools build: {error}"))
}

async fn build_runtime(
    spec: &Spec,
    media: &Media,
    shared: &Arc<SharedState>,
    stores: &Stores,
    phase: EpochPhase,
) -> Result<Nanocode, String> {
    let (store, facts) = media.open_with(spec.store, Arc::new(UnsentEffects)).await?;
    let tools = build_tools(spec, shared, stores, facts.as_ref(), phase)?;
    let sender = CellSender {
        shared: Arc::clone(shared),
        call_id: spec.call_id,
        code: spec.code,
        yield_time_ms: spec.yield_time_ms,
    };
    runtime(Arc::new(sender), store, facts, tools, false)
}

async fn run_first(
    spec: &Spec,
    media: &Media,
    shared: &Arc<SharedState>,
    stores: &Stores,
) -> Result<(), String> {
    let scenario = spec.scenario;
    let rt = build_runtime(spec, media, shared, stores, EpochPhase::First).await?;
    let (agent, events) = rt
        .spawn()
        .session_id(SESSION)
        .build()
        .await
        .map_err(|error| format!("{scenario:?} spawn: {error}"))?;
    drop(events);
    agent
        .prompt(PromptRequest::new(PROMPT).request_id(spec.turn_id))
        .await
        .map_err(|error| format!("{scenario:?} admit first: {error}"))?
        .result()
        .await
        .map_err(|error| format!("{scenario:?} first turn: {error}"))?;
    Ok(())
}

struct SecondEvents {
    saw_call: bool,
    tool_result: Option<(String, String)>,
}

fn drain_events(events: &mut AgentEvents, call_id: &str) -> SecondEvents {
    let mut saw_call = false;
    let mut tool_result = None;
    while let Some(event) = events.try_recv() {
        let Ok(payload) = serde_json::from_str::<Value>(event.payload.get()) else {
            continue;
        };
        if event.kind == AgentEventKind::ToolCall
            && payload["call_id"].as_str() == Some(call_id)
            && payload["tool"].as_str() == Some("exec")
        {
            saw_call = true;
        }
        if event.kind == AgentEventKind::ToolResult
            && payload["call_id"].as_str() == Some(call_id)
            && let (Some(status), Some(result)) =
                (payload["status"].as_str(), payload["result"].as_str())
        {
            tool_result = Some((status.to_owned(), result.to_owned()));
        }
    }
    SecondEvents {
        saw_call,
        tool_result,
    }
}

async fn run_second(
    spec: &Spec,
    media: &Media,
    shared: &Arc<SharedState>,
    stores: &Stores,
) -> Result<SecondEvents, String> {
    let scenario = spec.scenario;
    let rt = build_runtime(spec, media, shared, stores, EpochPhase::Second).await?;
    let (agent, mut events) = rt
        .open_session(SESSION)
        .await
        .map_err(|error| format!("{scenario:?} reopen: {error}"))?;
    let prompt = rt
        .durable_prompt(&agent, spec.turn_id)
        .await
        .map_err(|error| format!("{scenario:?} durable prompt: {error}"))?
        .ok_or_else(|| format!("{scenario:?} missing durable prompt"))?;
    let done = agent
        .prompt(PromptRequest::new(prompt.clone()).request_id(spec.turn_id))
        .await
        .map_err(|error| format!("{scenario:?} admit second: {error}"))?
        .result()
        .await
        .map_err(|error| format!("{scenario:?} second turn: {error}"))?;
    if done.final_message != DONE {
        let actual = &done.final_message;
        return Err(format!(
            "{scenario:?} ended with {actual:?}, expected {DONE:?}"
        ));
    }
    let observed = drain_events(&mut events, spec.call_id);
    if spec.store == Store::GateLog {
        let before_models = shared.model_calls.load(Ordering::Acquire);
        let before_execs = shared.executes.load(Ordering::Acquire);
        let replayed = agent
            .prompt(PromptRequest::new(prompt).request_id(spec.turn_id))
            .await
            .map_err(|error| format!("{scenario:?} replay admit: {error}"))?
            .result()
            .await
            .map_err(|error| format!("{scenario:?} replay turn: {error}"))?;
        if replayed.final_message != DONE
            || shared.model_calls.load(Ordering::Acquire) != before_models
            || shared.executes.load(Ordering::Acquire) != before_execs
        {
            return Err(format!("{scenario:?} replay re-ran work"));
        }
    }
    agent
        .shutdown()
        .await
        .map_err(|error| format!("{scenario:?} shutdown: {error}"))?;
    Ok(observed)
}

fn verify_unsent(
    spec: &Spec,
    shared: &SharedState,
    observed: &SecondEvents,
    expected_recovers: usize,
) -> Result<(), String> {
    let scenario = spec.scenario;
    let call_id = spec.call_id;
    let expected = format!("fresh:{call_id}/code-1:1");
    let nested_id = format!("{call_id}/code-1");
    let bodies = shared.bodies.get();
    let response = last_function_response(&bodies)
        .ok_or_else(|| format!("{scenario:?} sent no functionResponse"))?;
    let rendered = response["response"]["output"].as_str().unwrap_or_default();
    if response["id"].as_str() != Some(call_id)
        || rendered_payload(rendered) != Some(expected.as_str())
    {
        return Err(format!("{scenario:?} sent functionResponse {response}"));
    }
    let recovered_ids = shared.recovered_ids.get();
    if shared.recovers.load(Ordering::Acquire) != expected_recovers as u64
        || recovered_ids.len() != expected_recovers
        || !recovered_ids.iter().all(|id| id == call_id)
        || shared.executes.load(Ordering::Acquire) != 1
        || *shared.executed_ids.get() != [call_id]
        || shared.probe_runs.load(Ordering::Acquire) != 1
        || *shared.probe_ids.get() != [nested_id]
    {
        let recovers = shared.recovers.load(Ordering::Acquire);
        let executes = shared.executes.load(Ordering::Acquire);
        let probes = shared.probe_runs.load(Ordering::Acquire);
        let ids = shared.executed_ids.get();
        let probe_ids = shared.probe_ids.get();
        return Err(format!(
            "{scenario:?} counts: rec={recovers} exec={executes} {ids:?} p={probes} {probe_ids:?}"
        ));
    }
    let matches_result = observed
        .tool_result
        .as_ref()
        .is_some_and(|(status, result)| status == "completed" && result == rendered);
    if !observed.saw_call || !matches_result {
        let saw_call = observed.saw_call;
        let tool_result = &observed.tool_result;
        return Err(format!(
            "{scenario:?} events for {call_id}: call={saw_call} result={tool_result:?}"
        ));
    }
    Ok(())
}

fn verify_moved(
    spec: &Spec,
    shared: &SharedState,
    expected_recovers: usize,
    expected_execs: u64,
    expected_probes: u64,
) -> Result<(), String> {
    let scenario = spec.scenario;
    let call_id = spec.call_id;
    let bodies = shared.bodies.get();
    let response = last_function_response(&bodies)
        .ok_or_else(|| format!("{scenario:?} sent no functionResponse"))?;
    let error = response["response"]["error"].as_str().unwrap_or_default();
    if response["id"].as_str() != Some(call_id) || !error.contains(UNKNOWN_MARKER) {
        return Err(format!(
            "{scenario:?} expected unknown MOVED response for {call_id}, got {response}"
        ));
    }
    let recovers = shared.recovers.load(Ordering::Acquire);
    let recovered_ids = shared.recovered_ids.get();
    let executes = shared.executes.load(Ordering::Acquire);
    let probes = shared.probe_runs.load(Ordering::Acquire);
    if recovers != expected_recovers as u64
        || recovered_ids.len() != expected_recovers
        || !recovered_ids.iter().all(|id| id == call_id)
        || executes != expected_execs
        || probes != expected_probes
    {
        return Err(format!(
            "{scenario:?} fresh run on unknown: rec={recovers}/{expected_recovers} exec={executes} probes={probes}"
        ));
    }
    Ok(())
}

fn verify_recorded(
    spec: &Spec,
    shared: &SharedState,
    expected_payload: Option<&str>,
) -> Result<(), String> {
    let scenario = spec.scenario;
    let call_id = spec.call_id;
    let recovers = shared.recovers.load(Ordering::Acquire);
    let executes = shared.executes.load(Ordering::Acquire);
    let probes = shared.probe_runs.load(Ordering::Acquire);
    if recovers != 1 || *shared.recovered_ids.get() != [call_id] || executes != 1 || probes != 1 {
        return Err(format!(
            "{scenario:?} re-ran recorded cell: rec={recovers} exec={executes} probes={probes}"
        ));
    }
    let bodies = shared.bodies.get();
    let response = last_function_response(&bodies)
        .ok_or_else(|| format!("{scenario:?} sent no functionResponse"))?;
    match expected_payload {
        Some(expected) => {
            let rendered = response["response"]["output"].as_str().unwrap_or_default();
            if rendered_payload(rendered) != Some(expected) {
                return Err(format!(
                    "{scenario:?} expected recovered payload {expected:?}, got {response}"
                ));
            }
        }
        None => {
            let text = response.to_string();
            if text.contains("fresh:") {
                return Err(format!("{scenario:?} emitted fresh output {response}"));
            }
        }
    }
    Ok(())
}

fn verify_outcome(
    spec: &Spec,
    shared: &SharedState,
    observed: &SecondEvents,
) -> Result<(), String> {
    match spec.scenario {
        Scenario::UnsentJournaledKv | Scenario::UnsentExplicitGateLog => {
            verify_unsent(spec, shared, observed, 1)
        }
        Scenario::CompositeThirdExecutorUnsent => verify_moved(spec, shared, 3, 0, 0),
        Scenario::CompositeDetachedIsolatedHand => verify_moved(spec, shared, 2, 1, 1),
        Scenario::CompositeDetachedLoneDefault => verify_moved(spec, shared, 1, 1, 1),
        Scenario::CompositeRefusalWithUnrecordedRoutes => verify_unsent(spec, shared, observed, 3),
        Scenario::NativeCompositeJournaledMiss => verify_moved(spec, shared, 1, 0, 0),
        Scenario::UnknownNone | Scenario::ErrorMessage | Scenario::ErrorRefused => {
            verify_moved(spec, shared, 1, 0, 0)
        }
        Scenario::NativeUnknownWithoutLocalJournal => verify_moved(spec, shared, 1, 0, 1),
        Scenario::CompositeUnknownPrimary
        | Scenario::CompositeDisconnectedFallback
        | Scenario::CompositeDisconnectedDefault => verify_moved(spec, shared, 1, 1, 1),
        Scenario::RecordedNestedCall => verify_recorded(spec, shared, None),
        Scenario::RepliedBeforeCrash => verify_recorded(spec, shared, Some("replied:1")),
        Scenario::CompositeFallbackReply | Scenario::NativeCompositeFallbackReply => {
            verify_recorded(spec, shared, Some("fallback:1"))
        }
    }
}

fn run_scenario(seed: u64, scenario: Scenario) -> Result<u64, String> {
    let spec = scenario.spec();
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let stores = Stores {
        cell: Arc::new(MemoryGates::new()),
        local: Arc::new(MemoryGates::new()),
    };
    let shared = Arc::new(SharedState::default());
    if matches!(
        scenario,
        Scenario::RecordedNestedCall | Scenario::NativeUnknownWithoutLocalJournal
    ) {
        shared.stall_once.store(true, Ordering::Release);
    }
    let first_label = format!("antigravity unsent_cell {scenario:?} 0");
    match epoch(
        seed,
        &clock,
        &first_label,
        run_first(&spec, &media, &shared, &stores),
    ) {
        (Ended::Crashed | Ended::Stuck, _) => {}
        (ended, result) => {
            return Err(format!(
                "{scenario:?} first epoch ended {ended:?} ({result:?}) instead of crashing"
            ));
        }
    }
    let (want_execs, want_probes) = scenario.first_epoch_counts();
    let first_execs = shared.executes.load(Ordering::Acquire);
    let first_probes = shared.probe_runs.load(Ordering::Acquire);
    if first_execs != want_execs || first_probes != want_probes {
        return Err(format!(
            "{scenario:?} e0: exec={first_execs}/{want_execs} p={first_probes}/{want_probes}"
        ));
    }
    let second_label = format!("antigravity unsent_cell {scenario:?} 1");
    let observed = match epoch(
        seed,
        &clock,
        &second_label,
        run_second(&spec, &media, &shared, &stores),
    ) {
        (Ended::Finished, Some(Ok(observed))) => observed,
        (Ended::Finished, Some(Err(error))) => return Err(error),
        (ended, _) => return Err(format!("{scenario:?} second epoch ended {ended:?}")),
    };
    verify_outcome(&spec, &shared, &observed)?;
    Ok(shared.model_calls.load(Ordering::Acquire))
}

pub(super) fn simulate(seed: u64) -> (u64, Vec<String>) {
    let mut calls = 0;
    let mut wrong = Vec::new();
    for (index, scenario) in Scenario::ALL.into_iter().enumerate() {
        let derived = fnv(seed, &(index as u64).to_le_bytes());
        match run_scenario(derived, scenario) {
            Ok(count) => calls += count,
            Err(error) => wrong.push(error),
        }
    }
    (calls, wrong)
}
