//! Verifies that GateLog's production Actor path (GateLog::open /
//! GateFactBridge) and its sync wrapper (GateLog::new_sync / SyncTurnFacts)
//! produce identical turn records for the same operation sequence, and that
//! the production path survives crashes through its GateStore.
//!
//! 1. `gatelog_parity` – same ops through both paths, compare records at every step.
//! 2. `gatelog_crash_durability` – drop + reopen on the SAME MemoryGates; pending turns,
//!    finished results and re-submit semantics survive.
//! 3. `gatelog_divergence_detected` – inject a sim mutation, verify parity breaks.

use std::sync::Arc;

use nanocode_agent::gate_log::{GateLog, SyncTurnFacts, TurnFacts};
use nanocode_agent::{Submission, Submitted, TurnState};
use nanocode_agent::input::Prompt;
use nanocode_agent::turn_log::TurnLog;
use nanocode_gatelog::{Codec, MemoryGates, Session, ThinkingRetention, AtRisk};
use nanocode_gates::{
    Extract, Extracted, GateConfig, GateFactLog, GateFacts, Intended, Policy, SharedGates,
    Tools, Window,
};
use nanocode_turnlog::EffectClass;
use serde_json::{Map, json, value::RawValue};

// ─── Minimal implementations ────────────────────────────────────

struct MinimalExtract;
impl Extract for MinimalExtract {
    fn blocks(&self, _: &RawValue) -> Result<Extracted, String> {
        Ok(Extracted { blocks: Vec::new(), cost: 0, retrievable: false })
    }
    fn response(&self, _: &[nanocode_gatelog::Block]) -> Result<Box<RawValue>, String> {
        serde_json::value::to_raw_value(&json!({})).map_err(|e| e.to_string())
    }
    fn intended(&self, _: &[nanocode_gatelog::Block], _: usize) -> Option<Intended> { None }
}

struct MinimalTools;
impl Tools for MinimalTools {
    fn effect(&self, _: &str) -> EffectClass { EffectClass::None }
}

const SESSION_ID: &str = "parity-test";

fn make_store() -> Arc<MemoryGates> {
    Arc::new(MemoryGates::new())
}

fn make_config(store: SharedGates) -> GateConfig {
    GateConfig {
        store,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk::default(),
            seen: Window::Turns(64),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(MinimalExtract),
        tools: Arc::new(MinimalTools),
        workspace: None,
    }
}

fn submission(id: &str) -> Submission {
    Submission {
        request_id: id.to_owned(),
        prompt: Prompt::new(format!("test prompt {id}")),
        hand: None,
        metadata: serde_json::value::to_raw_value(&json!(null)).expect("null"),
    }
}

/// Open a production (async) GateLog backed by the given MemoryGates.
async fn open_prod(store: &Arc<MemoryGates>) -> (GateLog, Arc<GateFacts>) {
    let config = make_config(Arc::clone(store) as SharedGates);
    let facts = Arc::new(GateFacts::new(config));
    let log = GateLog::open(facts.log(SESSION_ID), SESSION_ID)
        .await
        .expect("open production GateLog");
    (log, facts)
}

/// Open a durable sync GateLog backed by the given MemoryGates.
async fn open_sync_durable(store: &Arc<MemoryGates>) -> GateLog {
    let config = make_config(Arc::clone(store) as SharedGates);
    let fact_log = Arc::new(GateFactLog::new(Arc::new(config), Session::new(SESSION_ID)));
    GateLog::new_sync_durable(fact_log, SESSION_ID)
        .await
        .expect("open durable sync GateLog")
}

/// Open a sync GateLog backed by the given MemoryGates.
fn open_sync(store: &Arc<MemoryGates>) -> (GateLog, Arc<SyncTurnFacts>) {
    let config = make_config(Arc::clone(store) as SharedGates);
    let fact_log = Arc::new(GateFactLog::new(Arc::new(config), Session::new(SESSION_ID)));
    let sync_store = SyncTurnFacts::new();
    let log = GateLog::new_sync(fact_log, sync_store.clone() as Arc<dyn TurnFacts>);
    (log, sync_store)
}

/// Assert two optional turn records agree on request_id and state.
fn assert_turn_eq(prod: &Option<nanocode_agent::session_log::TurnRecord>,
                  sync: &Option<nanocode_agent::session_log::TurnRecord>,
                  label: &str) {
    match (prod, sync) {
        (Some(p), Some(s)) => {
            assert_eq!(p.request_id, s.request_id, "{label}: request_id mismatch");
            assert_eq!(p.state, s.state,
                "{label}: state mismatch (prod={:?}, sync={:?})", p.state, s.state);
        }
        (None, None) => {}
        _ => panic!("{label}: prod returned {:?} but sync returned {:?}",
            prod.as_ref().map(|r| &r.request_id),
            sync.as_ref().map(|r| &r.request_id)),
    }
}

/// Compare all named turns across both logs.
async fn compare_all(prod: &GateLog, sync: &GateLog, ids: &[&str], phase: &str) {
    for id in ids {
        let p = prod.turn(id).await.expect("prod turn");
        let s = sync.turn(id).await.expect("sync turn");
        assert_turn_eq(&p, &s, &format!("{phase}/{id}"));
    }
}

/// Compare pending sets across both logs.
async fn compare_pending(prod: &GateLog, sync: &GateLog, phase: &str) {
    let mut pp: Vec<String> = prod.pending().await.expect("prod pending")
        .iter().map(|r| r.request_id.clone()).collect();
    let mut sp: Vec<String> = sync.pending().await.expect("sync pending")
        .iter().map(|r| r.request_id.clone()).collect();
    pp.sort();
    sp.sort();
    assert_eq!(pp, sp, "{phase}: pending sets differ");
}

// ─────────────────────────────────────────────────────────────────
// 1. Parity: same operations produce identical turn records
//    One turn at a time through both production (Actor/GateFactBridge)
//    and sync (Slot/SyncTurnFacts) paths.
// ─────────────────────────────────────────────────────────────────
#[test]
fn gatelog_parity() {
    let rt = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a tokio runtime");

    rt.block_on(async {
        let store_prod = make_store();
        let store_sync = make_store();

        let (prod, _facts) = open_prod(&store_prod).await;
        let (sync, _sync_facts) = open_sync(&store_sync);

        // ── t1: submit → start → finish(Completed) ──
        let p1 = prod.submit(&submission("t1")).await.expect("prod submit t1");
        let s1 = sync.submit(&submission("t1")).await.expect("sync submit t1");
        assert!(matches!(p1, Submitted::Accepted { .. }));
        assert!(matches!(s1, Submitted::Accepted { .. }));
        compare_all(&prod, &sync, &["t1"], "t1/submit").await;

        prod.start("t1").await.expect("prod start t1");
        sync.start("t1").await.expect("sync start t1");
        compare_all(&prod, &sync, &["t1"], "t1/start").await;

        prod.finish("t1", TurnState::Completed, &Map::new()).await.expect("prod finish t1");
        sync.finish("t1", TurnState::Completed, &Map::new()).await.expect("sync finish t1");
        compare_all(&prod, &sync, &["t1"], "t1/finish").await;

        // ── t2: submit → start → finish(Failed) ──
        prod.submit(&submission("t2")).await.expect("prod submit t2");
        sync.submit(&submission("t2")).await.expect("sync submit t2");
        prod.start("t2").await.expect("prod start t2");
        sync.start("t2").await.expect("sync start t2");
        prod.finish("t2", TurnState::Failed, &Map::new()).await.expect("prod finish t2");
        sync.finish("t2", TurnState::Failed, &Map::new()).await.expect("sync finish t2");
        compare_all(&prod, &sync, &["t1", "t2"], "t2/finish").await;

        // ── t3: submit → cancel from queued ──
        prod.submit(&submission("t3")).await.expect("prod submit t3");
        sync.submit(&submission("t3")).await.expect("sync submit t3");
        prod.cancel("t3", &Map::new()).await.expect("prod cancel t3");
        sync.cancel("t3", &Map::new()).await.expect("sync cancel t3");
        compare_all(&prod, &sync, &["t1", "t2", "t3"], "t3/cancel").await;

        // ── t4: submit → start (leave running) ──
        prod.submit(&submission("t4")).await.expect("prod submit t4");
        sync.submit(&submission("t4")).await.expect("sync submit t4");
        prod.start("t4").await.expect("prod start t4");
        sync.start("t4").await.expect("sync start t4");
        compare_all(&prod, &sync, &["t1", "t2", "t3", "t4"], "t4/start").await;

        // ── t5: submit (leave queued) ──
        prod.submit(&submission("t5")).await.expect("prod submit t5");
        sync.submit(&submission("t5")).await.expect("sync submit t5");
        compare_all(&prod, &sync, &["t1", "t2", "t3", "t4", "t5"], "t5/submit").await;

        // ── pending check: should be {t4=Running, t5=Queued} ──
        compare_pending(&prod, &sync, "final-pending").await;
        let pending = prod.pending().await.expect("pending");
        let mut ids: Vec<_> = pending.iter().map(|r| r.request_id.clone()).collect();
        ids.sort();
        assert_eq!(ids, vec!["t4", "t5"], "pending has t4 and t5");

        // ── idempotent re-submit of finished t1 ──
        let p_re = prod.submit(&submission("t1")).await.expect("prod re-submit t1");
        let s_re = sync.submit(&submission("t1")).await.expect("sync re-submit t1");
        assert!(matches!(p_re, Submitted::Existing(_)), "prod re-submit returns Existing");
        assert!(matches!(s_re, Submitted::Existing(_)), "sync re-submit returns Existing");

        println!("gatelog_parity: all phases passed — production and sync paths produce identical records");
    });
}

// ─────────────────────────────────────────────────────────────────
// 2. Crash durability: production path survives drop + reopen
// ─────────────────────────────────────────────────────────────────
#[test]
fn gatelog_crash_durability() {
    let rt = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a tokio runtime");

    rt.block_on(async {
        let store = make_store();

        // ── set up initial state ──
        {
            let (log, _facts) = open_prod(&store).await;

            // t1: submit → start → finish(Completed)
            log.submit(&submission("t1")).await.expect("submit t1");
            log.start("t1").await.expect("start t1");
            log.finish("t1", TurnState::Completed, &Map::new()).await.expect("finish t1");

            // t2: submit → start (leave Running), ack so the Input fact flushes
            log.submit(&submission("t2")).await.expect("submit t2");
            log.start("t2").await.expect("start t2");
            log.facts().ack().await.expect("ack t2 input");

            // t3: submit only (Queued — no fact written)
            log.submit(&submission("t3")).await.expect("submit t3");

            // verify pre-crash state
            let t1 = log.turn("t1").await.expect("t1").expect("t1 exists");
            assert_eq!(t1.state, TurnState::Completed);
            let t2 = log.turn("t2").await.expect("t2").expect("t2 exists");
            assert_eq!(t2.state, TurnState::Running);
            let t3 = log.turn("t3").await.expect("t3").expect("t3 exists");
            assert_eq!(t3.state, TurnState::Queued);

            println!("crash_durability: pre-crash state verified, dropping log...");
            drop(log);
        }

        // ── reopen on the SAME store ──
        let (log, _facts) = open_prod(&store).await;

        // t1 (Completed) must survive
        let t1 = log.turn("t1").await.expect("t1");
        assert!(t1.is_some(), "t1 survives crash");
        assert_eq!(t1.unwrap().state, TurnState::Completed);

        // t2 (Running, ack'd) must survive
        let t2 = log.turn("t2").await.expect("t2");
        assert!(t2.is_some(), "t2 survives crash (ack'd)");
        assert_eq!(t2.unwrap().state, TurnState::Running);

        // t3 (Queued, never started) is lost — no fact written
        let t3 = log.turn("t3").await.expect("t3");
        assert!(t3.is_none(), "t3 is lost (never started, no fact)");

        // pending contains t2 only
        let pending = log.pending().await.expect("pending");
        let ids: Vec<_> = pending.iter().map(|r| r.request_id.clone()).collect();
        assert!(ids.contains(&"t2".to_owned()), "t2 in pending");
        assert!(!ids.contains(&"t3".to_owned()), "t3 NOT in pending");

        // e41c068dd semantics: re-submit of finished t1 → Existing
        let re = log.submit(&submission("t1")).await.expect("re-submit t1");
        assert!(matches!(re, Submitted::Existing(_)),
            "re-submit of finished t1 returns Existing after crash");

        // new request is accepted
        let fresh = log.submit(&submission("t_new")).await.expect("submit t_new");
        assert!(matches!(fresh, Submitted::Accepted { .. }));

        println!("gatelog_crash_durability: passed — pending, results and re-submit survive");
    });
}


// ─────────────────────────────────────────────────────────────────
// 3. Divergence detection: show that injecting a different operation
//    on one path is caught by the parity comparison.
// ─────────────────────────────────────────────────────────────────
#[test]
fn gatelog_divergence_detected() {
    let rt = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a tokio runtime");

    rt.block_on(async {
        let store_prod = make_store();
        let store_sync = make_store();

        let (prod, _) = open_prod(&store_prod).await;
        let (sync, _) = open_sync(&store_sync);

        // Run identical submit + start on both
        prod.submit(&submission("d1")).await.expect("prod submit");
        sync.submit(&submission("d1")).await.expect("sync submit");
        prod.start("d1").await.expect("prod start");
        sync.start("d1").await.expect("sync start");

        // Now diverge: finish on prod only (not sync)
        prod.finish("d1", TurnState::Completed, &Map::new()).await.expect("prod finish");
        // sync stays at Running

        let p = prod.turn("d1").await.expect("prod").expect("exists");
        let s = sync.turn("d1").await.expect("sync").expect("exists");

        assert_ne!(p.state, s.state,
            "injected divergence: prod={:?}, sync={:?}", p.state, s.state);
        assert_eq!(p.state, TurnState::Completed);
        assert_eq!(s.state, TurnState::Running);

        // Verify the comparison framework would catch it
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // This can't be async easily; check manually
            assert_eq!(p.state, s.state, "parity check");
        }));
        assert!(result.is_err(), "the parity assertion fires on divergent state");

        println!("gatelog_divergence_detected: injected divergence correctly detected");
    });
}

// ─────────────────────────────────────────────────────────────────
// 4. Durable sync reopen: state SURVIVES a reopen on the same store.
#[test]
fn sync_reopen_state_survives() {
    let rt = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a tokio runtime");

    rt.block_on(async {
        let store = make_store();

        {
            let log = open_sync_durable(&store).await;

            log.submit(&submission("s1")).await.expect("submit s1");
            log.start("s1").await.expect("start s1");
            log.finish("s1", TurnState::Completed, &Map::new()).await.expect("finish s1");

            log.submit(&submission("s2")).await.expect("submit s2");
            log.start("s2").await.expect("start s2");
            log.facts().ack().await.expect("ack s2");

            log.submit(&submission("s3")).await.expect("submit s3");

            drop(log);
        }

        let reopened = open_sync_durable(&store).await;

        let s1 = reopened.turn("s1").await.expect("s1");
        assert!(s1.is_some(), "s1 (Completed) survives reopen");
        assert_eq!(s1.unwrap().state, TurnState::Completed);

        let s2 = reopened.turn("s2").await.expect("s2");
        assert!(s2.is_some(), "s2 (Running, ack'd) survives reopen");
        assert_eq!(s2.unwrap().state, TurnState::Running);

        let s3 = reopened.turn("s3").await.expect("s3");
        assert!(s3.is_none(), "s3 (Queued, no fact) is lost");

        let re = reopened.submit(&submission("s1")).await.expect("re-submit s1");
        assert!(matches!(re, Submitted::Existing(_)));

        println!("sync_reopen_state_survives: passed");
    });
}

// 5. Starting a turn writes nothing of its own: its prompt waits for the
// turn's first gate, unless the host acknowledges the turn.
#[test]
fn started_turn_waits_for_its_first_gate() {
    let rt = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a tokio runtime");

    rt.block_on(async {
        let store = make_store();

        {
            let log = open_sync_durable(&store).await;
            log.submit(&submission("t1")).await.expect("submit t1");
            log.start("t1").await.expect("start t1");
            drop(log);
        }

        let reopened = open_sync_durable(&store).await;
        let t1 = reopened.turn("t1").await.expect("t1");
        assert!(t1.is_none(), "start() alone must not write the prompt");
    });
}

// 6. An acknowledging log writes a started turn's prompt in start(), so
// the turn survives a reopen before its first gate.
#[test]
fn acknowledged_started_turn_survives_reopen() {
    let rt = nanocode_executor::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("a tokio runtime");

    rt.block_on(async {
        let store = make_store();

        {
            let log = open_sync_durable(&store).await.acknowledging(true);
            log.submit(&submission("t1")).await.expect("submit t1");
            log.start("t1").await.expect("start t1");
            drop(log);
        }

        let reopened = open_sync_durable(&store).await;
        let t1 = reopened.turn("t1").await.expect("t1");
        assert!(t1.is_some(), "an acknowledging log's started turn must survive reopen");
        assert_eq!(t1.unwrap().state, TurnState::Running,
            "an acknowledged started turn must still be Running after reopen");
    });
}

