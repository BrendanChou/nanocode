use std::{num::NonZeroU32, ops::Range, process::ExitCode, sync::Arc};

use nanocode_durability_core::{Sql, SqlAccess, SqlStatement};
use nanocode_log_query::{
    DefaultClassifier, LogIndexWriter, MemoryLogIndex, PrefixClassifier, ProjectedBatch,
    QueryBounds, QueryContext, ReadOnlySql, ReadPolicy, ScopeMeta, TenantContext, TenantPolicy,
    fold_stored_rows, sim as log_sim, validate_readonly_sql,
};
use nanocode_log_query_runtime::{
    DirtySessions, GateLogProjector, LogCatchUp, LogProjector, LogQueryTools, LogSink,
    MemoryLogSink,
};
use nanocode_sync::block_on;
use nanocode_tool_host::{Tool, ToolContext, ToolInput};
use nanocode_turnlog::{
    EffectClass, LogHost, Outcome, Record, Status,
    parted::{ModelParts, PartStore, PartedLog, SqlParts},
    standalone_row,
};
use serde_json::{json, value::RawValue};

use crate::rng::{FNV_OFFSET, Rng, fnv};

pub use log_sim::Mutation as LogQueryMutation;

pub fn names() -> String {
    LogQueryMutation::ALL
        .iter()
        .map(|mutation| mutation.name())
        .collect::<Vec<_>>()
        .join("|")
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LogQueryStats {
    pub seeds: u64,
    pub appended: u64,
    pub projected: u64,
    pub queries: u64,
}

impl LogQueryStats {
    pub const fn add(&mut self, other: &Self) {
        self.seeds += other.seeds;
        self.appended += other.appended;
        self.projected += other.projected;
        self.queries += other.queries;
    }
}

pub struct LogQueryOutcome {
    pub digest: u64,
    pub wrong: Option<String>,
    pub stats: LogQueryStats,
    pub shape: String,
}

fn simulate(seed: u64, mutation: LogQueryMutation) -> LogQueryOutcome {
    log_sim::set_mutation(mutation);
    let mut rng = Rng::derive(seed, "log_query");
    let parts = u32::try_from(rng.range(2, 9)).unwrap_or(4);
    let scopes_n = usize::try_from(rng.range(4, 13)).unwrap_or(6);
    let turns_n = usize::try_from(rng.range(8, 25)).unwrap_or(12);
    let batch_size = usize::try_from(rng.range(1, 7)).unwrap_or(4);
    let shape = format!("parts={parts} scopes={scopes_n} turns={turns_n} batch={batch_size}");
    let mut stats = LogQueryStats {
        seeds: 1,
        ..LogQueryStats::default()
    };

    let result = block_on(run_seed_async(
        &mut rng, parts, scopes_n, turns_n, batch_size, &mut stats,
    ));
    let result = result.and_then(|digest| {
        crate::loggates::check(seed).map(|gates| fnv(digest, &gates.to_le_bytes()))
    });
    log_sim::set_mutation(LogQueryMutation::None);
    let (digest, wrong) = match result {
        Ok(digest) => (digest, None),
        Err(message) => (0, Some(message)),
    };
    LogQueryOutcome {
        digest,
        wrong,
        stats,
        shape,
    }
}

async fn run_seed_async(
    rng: &mut Rng,
    parts: u32,
    scopes_n: usize,
    turns_n: usize,
    batch_size: usize,
    stats: &mut LogQueryStats,
) -> Result<u64, String> {
    let count = NonZeroU32::new(parts).ok_or_else(|| "zero partitions".to_owned())?;
    let model = Arc::new(ModelParts::new());
    model
        .migrate(count)
        .await
        .map_err(|err| format!("model migrate failed: {err}"))?;
    model
        .prepare(count)
        .await
        .map_err(|err| format!("model prepare failed: {err}"))?;
    let plog = Arc::new(PartedLog::new(model, count));
    let classifier = Arc::new(
        PrefixClassifier::new(ScopeMeta::included("acme", "thread"))
            .rule("globex/", ScopeMeta::included("globex", "thread"))
            .rule("assistant/", ScopeMeta::excluded("acme", "assistant")),
    );
    let index = MemoryLogIndex::new();
    let projector = LogProjector::memory(Arc::clone(&plog), index.clone())
        .with_classifier(classifier)
        .with_batch_size(batch_size);

    let mut scopes = Vec::with_capacity(scopes_n);
    for idx in 0..scopes_n {
        let name = if idx.is_multiple_of(3) {
            format!("assistant/s{idx}")
        } else if idx % 3 == 1 {
            format!("globex/s{idx}")
        } else {
            format!("acme/s{idx}")
        };
        scopes.push(name);
    }

    let mut seqs = vec![0u64; scopes_n];
    let mut expected_acme_events = 0usize;
    let mut first_acme_scope: Option<String> = None;

    for turn_idx in 0..turns_n {
        let slot =
            usize::try_from(rng.range(0, u64::try_from(scopes_n.saturating_sub(1)).unwrap_or(0)))
                .unwrap_or(0);
        let scope = scopes
            .get(slot)
            .ok_or_else(|| "missing scope slot".to_owned())?;
        let seq = seqs
            .get_mut(slot)
            .ok_or_else(|| "missing seq slot".to_owned())?;
        *seq += 1;
        let current_seq = *seq;
        let at = 1_764_700_000_000_u64 + u64::try_from(turn_idx).unwrap_or(0) * 1000;
        let marker = format!("needle_{turn_idx}");
        let row = encode_records(current_seq, at, &format!("t{turn_idx}"), &marker)?;
        plog.append(scope, &[(current_seq, row)])
            .await
            .map_err(|err| format!("append failed: {err}"))?;
        stats.appended += 1;
        if scope.starts_with("acme/") {
            expected_acme_events += 5;
            if first_acme_scope.is_none() {
                first_acme_scope = Some(scope.to_owned());
            }
        }
        if turn_idx.is_multiple_of(3) {
            let p = projector
                .project_all_once()
                .await
                .map_err(|err| format!("project_all_once failed: {err}"))?;
            stats.projected += p.events;
        }
    }

    let drained = projector
        .drain_all()
        .await
        .map_err(|err| format!("drain_all failed: {err}"))?;
    stats.projected += drained.events;

    let policy = TenantPolicy::new(|_ctx| {
        Ok(TenantContext {
            tenant: Some("acme".to_owned()),
            exclude_kinds: vec!["assistant".to_owned()],
            ..TenantContext::default()
        })
    });
    let setup = policy
        .session(&QueryContext::default())
        .map_err(|err| format!("policy session failed: {err}"))?;
    let bounds = QueryBounds::default();

    let events_res = index
        .query(
            &setup,
            bounds,
            "SELECT scope, seq, kind, text FROM nanocode_log_events ORDER BY seq ASC",
            &[],
        )
        .await
        .map_err(|err| format!("query events failed: {err}"))?;
    stats.queries += 1;

    for row in &events_res.rows {
        let scope = row.first().and_then(Option::as_deref).unwrap_or_default();
        if scope.starts_with("assistant/") {
            return Err(format!("excluded assistant scope leaked: {scope}"));
        }
        if scope.starts_with("globex/") {
            return Err(format!("other tenant scope leaked: {scope}"));
        }
    }

    let count_res = index
        .query(
            &setup,
            bounds,
            "SELECT COUNT(*) FROM nanocode_log_events",
            &[],
        )
        .await
        .map_err(|err| format!("count events failed: {err}"))?;
    stats.queries += 1;
    let actual_events = count_res
        .rows
        .first()
        .and_then(|row| row.first())
        .and_then(Option::as_deref)
        .and_then(|text| text.parse::<usize>().ok())
        .unwrap_or(0);
    if actual_events != expected_acme_events {
        return Err(format!(
            "projected event count mismatch: expected {expected_acme_events}, got {actual_events}"
        ));
    }

    let search = index.search(&setup, "needle", None, None, 50);
    stats.queries += 1;
    for row in &search.rows {
        let scope = row.first().and_then(Option::as_deref).unwrap_or_default();
        if !scope.starts_with("acme/") {
            return Err(format!("search leaked non-acme scope: {scope}"));
        }
    }
    let search_digest = check_search_functions(&index, &setup, bounds, stats).await?;

    if let Some(target) = first_acme_scope {
        index.set_scope_meta(
            &target,
            ScopeMeta::excluded("acme", "thread"),
            9_999_999_999_999,
        );
        let after = index
            .query(
                &setup,
                bounds,
                "SELECT scope FROM nanocode_log_sessions ORDER BY scope ASC",
                &[],
            )
            .await
            .map_err(|err| format!("post-exclude query failed: {err}"))?;
        stats.queries += 1;
        for row in &after.rows {
            if row.first().and_then(Option::as_deref) == Some(target.as_str()) {
                return Err(format!(
                    "dynamically excluded scope still visible: {target}"
                ));
            }
        }
    }

    check_readonly_guard()?;
    check_sql_replay_and_catchup().await?;
    check_gate_log_projector().await?;

    let mut digest = FNV_OFFSET;
    digest = fnv(digest, &(actual_events as u64).to_le_bytes());
    digest = fnv(digest, &stats.appended.to_le_bytes());
    digest = fnv(digest, &stats.projected.to_le_bytes());
    digest = fnv(digest, &search_digest.to_le_bytes());
    Ok(digest)
}

async fn check_search_functions(
    index: &MemoryLogIndex,
    setup: &nanocode_log_query::SessionSetup,
    bounds: QueryBounds,
    stats: &mut LogQueryStats,
) -> Result<u64, String> {
    let queries = [
        "SELECT scope, turn_id, snippet, rank FROM nanocode_log_search_events('needle -excludedterm', '', '', 50)",
        "SELECT scope, turn_id, snippet, rank FROM nanocode_log_search_turns('\"prompt\" OR needle', '', 50)",
        "SELECT scope, turn_id, snippet FROM nanocode_log_grep_events('needle_', '', '', 50)",
    ];
    let mut sum = 0u64;
    for sql in queries {
        let res = index
            .query(setup, bounds, sql, &[])
            .await
            .map_err(|err| format!("search function failed ({sql}): {err}"))?;
        stats.queries += 1;
        sum = sum.wrapping_add(u64::try_from(res.rows.len()).unwrap_or(0));
        for row in &res.rows {
            let scope = row.first().and_then(Option::as_deref).unwrap_or_default();
            if !scope.starts_with("acme/") {
                return Err(format!("search function leaked scope {scope} ({sql})"));
            }
        }
    }
    Ok(sum)
}

fn check_readonly_guard() -> Result<(), String> {
    let allowed = [
        "SELECT scope, text FROM nanocode_log_events WHERE text LIKE '%DELETE%' LIMIT 5",
        "WITH recent AS (SELECT scope FROM nanocode_log_sessions) SELECT * FROM recent",
        "SELECT $$DELETE FROM nanocode_log_turns; DROP TABLE x$$ AS literal",
        "SELECT 'set_config' AS literal",
        "SELECT E'\\'' AS quote",
        "-- leading comment
SELECT COUNT(*) FROM nanocode_log_turns;",
    ];
    for sql in allowed {
        validate_readonly_sql(sql)
            .map_err(|err| format!("valid read-only sql rejected ({sql}): {err}"))?;
    }
    let refused = [
        "DELETE FROM nanocode_log_turns",
        "INSERT INTO nanocode_log_events VALUES ('a',1,0,'','x','','','','','',0)",
        "UPDATE nanocode_log_scopes SET excluded = false",
        "DROP TABLE nanocode_log_events",
        "SELECT 1; DELETE FROM nanocode_log_turns",
        "SET ROLE postgres",
        "SELECT set_config('nanocode.tenant', 'other', true)",
        "SELECT \"set_config\"('nanocode.tenant', 'other', true)",
        "EXPLAIN ANALYZE SELECT * FROM nanocode_log_events",
        "EXPLAIN ANALYSE SELECT * FROM nanocode_log_events",
        "EXPLAIN (FORMAT JSON, ANALYZE) SELECT * FROM nanocode_log_events",
        "EXPLAIN (VERBOSE, ANALYSE) SELECT * FROM nanocode_log_events",
        "SELECT E'\\''; DELETE FROM nanocode_log_turns -- '",
        "SELECT E'\\'' || set_config('nanocode.tenant', 'other', true) -- '",
    ];
    for sql in refused {
        if validate_readonly_sql(sql).is_ok() {
            return Err(format!("unsafe sql was allowed: {sql}"));
        }
    }
    Ok(())
}

async fn check_sql_replay_and_catchup() -> Result<(), String> {
    let lite: Arc<dyn Sql> =
        crate::writeset::Lite::open().map_err(|err| format!("open sqlite failed: {err}"))?;
    LogIndexWriter::migrate(lite.as_ref())
        .await
        .map_err(|err| format!("migrate log_query failed: {err}"))?;
    let parts = Arc::new(SqlParts::new(Arc::clone(&lite)).with_notify(false));
    let count = NonZeroU32::new(4).expect("non-zero partitions");
    let log = Arc::new(PartedLog::new(parts, count));
    log.migrate()
        .await
        .map_err(|err| format!("migrate parted failed: {err}"))?;
    let projector = Arc::new(LogProjector::sql(Arc::clone(&log), Arc::clone(&lite)));
    let scope = "acme/replay".to_owned();
    let row1 = encode_records(1, 1_764_800_000_000, "r-turn-1", "replay_one")?;
    let row2 = encode_records(2, 1_764_800_001_000, "r-turn-2", "replay_two")?;
    log.append(&scope, &[(1, row1.clone()), (2, row2.clone())])
        .await
        .map_err(|err| format!("sqlite append failed: {err}"))?;
    let drained = projector
        .drain_all()
        .await
        .map_err(|err| format!("sqlite drain failed: {err}"))?;
    if drained.entries < 2 {
        return Err(format!("expected >=2 projected entries, got {}", drained.entries));
    }
    let part = log.partition(&scope);
    let mut batch = ProjectedBatch::default();
    fold_stored_rows(
        &scope,
        &[(1, row1), (2, row2)],
        &DefaultClassifier,
        &mut batch,
    )
    .map_err(|err| format!("fold replay batch failed: {err}"))?;
    LogIndexWriter::flush_batch_at(
        lite.as_ref(),
        &batch,
        part.0,
        "nanocode/log_query",
        drained.last_pos,
    )
    .await
    .map_err(|err| format!("replay flush_batch_at failed: {err}"))?;

    let stmt = SqlStatement {
        sql: "SELECT CAST(turn_count AS TEXT), CAST(event_count AS TEXT) FROM nanocode_log_sessions WHERE scope = ?1",
        params: vec![scope.as_str()],
    };
    let rows = lite
        .run(SqlAccess::Read, "sim.replay.session", &[stmt])
        .await
        .map_err(|err| format!("read session failed: {err}"))?;
    let first_row = rows
        .first()
        .and_then(|set| set.first())
        .ok_or_else(|| "missing replayed session row".to_owned())?;
    let turn_count = first_row.first().and_then(Option::as_deref).unwrap_or("");
    let event_count = first_row.get(1).and_then(Option::as_deref).unwrap_or("");
    let expected_events = batch.events.len().to_string();
    if turn_count != "2" || event_count != expected_events {
        return Err(format!(
            "SQLite crash-replay inflated counts: turn_count={turn_count} (expected 2), event_count={event_count} (expected {expected_events})"
        ));
    }
    let rstmt = SqlStatement {
        sql: "SELECT response FROM nanocode_log_turns WHERE scope = ?1 AND turn_id = 'r-turn-1'",
        params: vec![scope.as_str()],
    };
    let rrows = lite
        .run(SqlAccess::Read, "sim.replay.turn", &[rstmt])
        .await
        .map_err(|err| format!("read turn failed: {err}"))?;
    let response = rrows
        .first()
        .and_then(|set| set.first())
        .and_then(|row| row.first())
        .and_then(Option::as_deref)
        .unwrap_or("");
    if response != "answer replay_one" {
        return Err(format!(
            "SQLite crash-replay duplicated response: {response:?}"
        ));
    }

    // Verify MemoryLogSink replay idempotency and LogQueryTools::with_catch_up freshness.
    let mem_parts = Arc::new(ModelParts::new());
    let mem_log = Arc::new(PartedLog::new(
        mem_parts,
        NonZeroU32::new(4).expect("non-zero partitions"),
    ));
    mem_log
        .migrate()
        .await
        .map_err(|err| format!("mem migrate failed: {err}"))?;
    let mem_index = MemoryLogIndex::new();
    let mem_sink = Arc::new(MemoryLogSink::new(mem_index.clone()));
    let mem_proj = Arc::new(LogProjector::memory(
        Arc::clone(&mem_log),
        mem_index.clone(),
    ));
    let fresh_scope = "acme/fresh".to_owned();
    let fresh_row = encode_records(1, 1_764_800_002_000, "fresh-turn-1", "catchup_needle")?;
    mem_log
        .append(&fresh_scope, &[(1, fresh_row.clone())])
        .await
        .map_err(|err| format!("mem append failed: {err}"))?;
    let tools = LogQueryTools::memory(mem_index.clone())
        .with_catch_up(Arc::clone(&mem_proj) as Arc<dyn LogCatchUp>)
        .into_tool();
    let ctx = ToolContext::new(&fresh_scope, "fresh-turn-1", "call-catchup", &[], 0);
    let raw_args = RawValue::from_string(
        json!({
            "sql": "SELECT scope, turn_id, response FROM nanocode_log_turns WHERE scope = $1",
            "params": [fresh_scope],
        })
        .to_string(),
    )
    .map_err(|err| format!("raw args failed: {err}"))?;
    let output = tools
        .execute(ToolInput::Function(raw_args), ctx)
        .await
        .map_err(|err| format!("log_query with_catch_up failed: {err:?}"))?;
    let parsed = output.structured_result();
    let count = parsed
        .get("row_count")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    if count != 1 {
        return Err(format!(
            "LogQueryTools::with_catch_up missed newly committed turn: row_count={count}"
        ));
    }
    let mut mem_batch = ProjectedBatch::default();
    fold_stored_rows(
        &fresh_scope,
        &[(1, fresh_row)],
        &DefaultClassifier,
        &mut mem_batch,
    )
    .map_err(|err| format!("fold mem batch failed: {err}"))?;
    let mem_part = mem_log.partition(&fresh_scope);
    mem_sink
        .commit(mem_part, "nanocode/log_query", 1, &mem_batch)
        .await
        .map_err(|err| format!("mem sink replay commit failed: {err}"))?;
    let check = mem_index
        .query(
            &nanocode_log_query::SessionSetup::default(),
            QueryBounds::default(),
            "SELECT turn_count, event_count FROM nanocode_log_sessions WHERE scope = $1",
            &[fresh_scope.as_str()],
        )
        .await
        .map_err(|err| format!("mem replay verify failed: {err}"))?;
    let tc = check
        .rows
        .first()
        .and_then(|r| r.first())
        .and_then(Option::as_deref)
        .unwrap_or("");
    if tc != "1" {
        return Err(format!(
            "MemoryLogSink replay inflated turn_count: {tc} (expected 1)"
        ));
    }
    Ok(())
}

async fn check_gate_log_projector() -> Result<(), String> {
    use nanocode_gatelog::{
        AtRisk, Block, Codec, GateStore, InputClass, NotifyingGates, Outcome as GateOutcome,
        Session, SqlGates, Status as GateStatus, ThinkingRetention, ValueKind,
    };
    use nanocode_gates::{GateSession, Policy, Window};

    let lite: Arc<dyn Sql> =
        crate::writeset::Lite::open().map_err(|err| format!("open gate proj sqlite: {err}"))?;
    LogIndexWriter::migrate(lite.as_ref())
        .await
        .map_err(|err| format!("migrate gate proj log_query: {err}"))?;
    let raw_gates = SqlGates::sole(Arc::clone(&lite))
        .await
        .map_err(|err| format!("open SqlGates::sole: {err}"))?;
    let notifying = Arc::new(NotifyingGates::new(raw_gates));
    let scope = "acme/gate-proj";
    let session = Session::new(scope);
    let policy = Policy {
        codec: Codec::Zstd {
            level: nanocode_gatelog::Level::new(1).expect("level"),
            dictionary: nanocode_gatelog::Dictionary::GATELOG_V1,
        },
        at_risk: AtRisk { max: None },
        seen: Window::Turns(2),
        thinking: ThinkingRetention::Session,
    };
    let mut gs = GateSession::open(
        Arc::clone(&notifying) as Arc<dyn GateStore>,
        session,
        policy,
    )
    .await
    .map_err(|err| format!("open GateSession: {err:?}"))?;

    // Write 2 turns, compact (advancing head.root!), then write 1 more turn — BEFORE projecting!
    for idx in 0u64..3 {
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&idx.to_le_bytes());
        let mut framed = Vec::new();
        let tid = format!("gt-{idx}");
        nanocode_gatelog::put_var(&mut framed, tid.len() as u64);
        framed.extend_from_slice(tid.as_bytes());
        nanocode_gatelog::put_var(&mut framed, 0);
        nanocode_gatelog::put_var(&mut framed, 0);
        let meta = br#"{"actor":"alice"}"#;
        nanocode_gatelog::put_var(&mut framed, meta.len() as u64);
        framed.extend_from_slice(meta);
        let prompt_json = json!({ "instruction": format!("gate prompt {idx}") }).to_string();
        framed.extend_from_slice(prompt_json.as_bytes());
        let _ = gs
            .input(InputClass::Prompt, id, &framed)
            .map_err(|err| format!("input: {err:?}"))?;
        gs.value(
            ValueKind::Time,
            (1_764_800_000_000u64 + idx * 1000).to_le_bytes().to_vec(),
        )
        .map_err(|err| format!("time: {err:?}"))?;
        let _ = gs
            .output(
                idx * 4 + 1,
                vec![Block::ToolUse {
                    id: format!("gc-{idx}"),
                    tool: 0,
                    input: br#"{"path":"a.rs"}"#.to_vec(),
                }],
                10,
                true,
            )
            .await
            .map_err(|err| format!("tool_use: {err:?}"))?;
        let body = if idx == 1 {
            // Multi-chunk compressed payload (>64 KiB) to verify zstd chunk_body + 8 KiB prefix cap
            format!("chunk_needle_hit {}", "x".repeat(120_000))
        } else {
            format!("gate result {idx}")
        };
        gs.result(idx * 4 + 1, 0, GateStatus::Ok, body.as_bytes())
            .map_err(|err| format!("result: {err:?}"))?;
        let _ = gs
            .output(idx * 4 + 2, vec![Block::Text(format!("gate answer {idx}"))], 10, true)
            .await
            .map_err(|err| format!("answer: {err:?}"))?;
        let _ = gs
            .reply(GateOutcome::Completed)
            .await
            .map_err(|err| format!("reply: {err:?}"))?;
        gs.published()
            .map_err(|err| format!("published: {err:?}"))?;
        if idx == 1 {
            gs.compact([0u8; 32], b"compacted summary", Vec::new())
                .await
                .map_err(|err| format!("compact: {err:?}"))?;
        }
    }

    let projector = GateLogProjector::sql(Arc::clone(&notifying), Arc::clone(&lite))
        .with_dirty(Arc::clone(&notifying) as Arc<dyn DirtySessions>);
    let stats = projector
        .drain_dirty()
        .await
        .map_err(|err| format!("gate projector drain_dirty: {err}"))?;
    if stats.entries < 3 {
        return Err(format!("expected >=3 projected gates, got {}", stats.entries));
    }
    // Verify ALL 3 turns survived across compaction (gates_after ignores head.root!)
    let rows = lite
        .run(
            SqlAccess::Read,
            "sim.gate_proj.verify",
            &[
                SqlStatement {
                    sql: "SELECT CAST(COUNT(*) AS TEXT) FROM nanocode_log_turns WHERE scope = ?1",
                    params: vec![scope],
                },
                SqlStatement {
                    sql: "SELECT CAST(MAX(length(text)) AS TEXT), CAST(MAX(length(payload)) AS TEXT) FROM nanocode_log_events WHERE scope = ?1",
                    params: vec![scope],
                },
            ],
        )
        .await
        .map_err(|err| format!("verify gate proj rows: {err}"))?;
    let turn_cnt = rows
        .first()
        .and_then(|s| s.first())
        .and_then(|r| r.first())
        .and_then(Option::as_deref)
        .unwrap_or("");
    if turn_cnt != "3" {
        return Err(format!(
            "GateLogProjector missed pre-compaction turns: turn_count={turn_cnt} (expected 3)"
        ));
    }
    let max_text: usize = rows
        .get(1)
        .and_then(|s| s.first())
        .and_then(|r| r.first())
        .and_then(Option::as_deref)
        .unwrap_or("0")
        .parse()
        .unwrap_or(0);
    let max_payload: usize = rows
        .get(1)
        .and_then(|s| s.first())
        .and_then(|r| r.get(1))
        .and_then(Option::as_deref)
        .unwrap_or("999")
        .parse()
        .unwrap_or(999);
    if max_text > 8_192 || max_payload != 0 {
        return Err(format!(
            "GateLogProjector bloat check failed: max_text={max_text} (<=8192), max_payload={max_payload} (==0)"
        ));
    }
    // Verify 1-query session_tips + reconcile_all is an idempotent no-op once caught up.
    let rec = projector
        .reconcile_all()
        .await
        .map_err(|err| format!("reconcile_all failed: {err}"))?;
    if rec.entries != 0 {
        return Err(format!(
            "reconcile_all re-projected {} already-projected gates",
            rec.entries
        ));
    }
    Ok(())
}

fn encode_records(seq: u64, at: u64, turn: &str, marker: &str) -> Result<String, String> {
    let raw = |value: serde_json::Value| -> Result<Box<RawValue>, String> {
        RawValue::from_string(value.to_string()).map_err(|err| err.to_string())
    };
    let records = vec![
        Record::Event {
            at,
            event: raw(json!({ "text": format!("event {marker}") }))?,
            seq,
            turn: Some(turn.to_owned()),
        },
        Record::Admitted {
            digest: format!("d{seq}"),
            first: seq,
            hand: None,
            metadata: raw(json!({ "actor": "sim" }))?,
            prompt: raw(json!({ "text": format!("prompt {marker}") }))?,
            turn: turn.to_owned(),
        },
        Record::Call {
            call_id: format!("c{seq}"),
            effect: EffectClass::None,
            input: raw(json!({ "text": format!("call {marker}") }))?,
            tool: "sim_tool".to_owned(),
            turn: Some(turn.to_owned()),
        },
        Record::Model {
            response: raw(json!({ "text": format!("answer {marker}") }))?,
            turn: turn.to_owned(),
        },
        Record::Status {
            status: Status::Finished {
                last: seq,
                outcome: Outcome::Completed,
                result: raw(json!({ "text": format!("done {marker}") }))?,
            },
            turn: turn.to_owned(),
        },
    ];
    standalone_row(&records).map_err(|err| format!("encode row failed: {err}"))
}

pub fn run_seed(seed: u64, mutation: LogQueryMutation) -> LogQueryOutcome {
    std::panic::catch_unwind(|| simulate(seed, mutation)).unwrap_or_else(|panic| {
        log_sim::set_mutation(LogQueryMutation::None);
        let message = panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
            .unwrap_or_default();
        LogQueryOutcome {
            digest: 0,
            wrong: Some(format!("panic: {message}")),
            stats: LogQueryStats::default(),
            shape: String::new(),
        }
    })
}

pub fn judge(
    seed: u64,
    mutation: LogQueryMutation,
    twice: bool,
    verbose: bool,
    totals: &mut LogQueryStats,
) -> Option<String> {
    let first = run_seed(seed, mutation);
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
    let second = run_seed(seed, mutation);
    (second.digest != first.digest || second.wrong.is_some()).then(|| {
        format!(
            "{} :: nondeterminism: digest {:016x} then {:016x}",
            first.shape, first.digest, second.digest
        )
    })
}

pub fn replay(seed: u64, mutation: LogQueryMutation) -> String {
    let mut command = format!("nanocode-sim --scenario log_query --seed {seed}");
    if mutation != LogQueryMutation::None {
        command.push_str(" --mutation ");
        command.push_str(mutation.name());
    }
    command
}

pub fn report(
    seeds: &Range<u64>,
    passed: u64,
    failed: u64,
    twice: bool,
    mutation: LogQueryMutation,
    totals: &LogQueryStats,
) -> ExitCode {
    println!(
        "RESULT seeds={}..{} scenario=log_query mutation={} passed={passed} failed={failed} twice={twice} stats={totals:?}",
        seeds.start,
        seeds.end,
        mutation.name()
    );
    match mutation {
        LogQueryMutation::None if failed == 0 => ExitCode::SUCCESS,
        LogQueryMutation::None => ExitCode::FAILURE,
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
