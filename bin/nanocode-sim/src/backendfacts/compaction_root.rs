use std::sync::Arc;

use nanocode::{
    ModelSelection, Thinking,
    claude::durability::{ClaudeDecision, ClaudeExtract, ClaudeFold},
    turnlog::EffectClass,
};
use nanocode_backend_antigravity::{AntigravityDecision, AntigravityExtract, AntigravityFold};

use nanocode_backend_claude_client::{ContentBlock, Message, MessagesRequest, Role};
use nanocode_backend_codex::{
    client::{ContentItem, MessageRole as CodexRole, ResponseItem, session::is_summary_message},
    durability::{CodexDecision, CodexExtract, CodexFold},
};
use nanocode_backend_pi::{
    PiCompacted, PiContent, PiDecision, PiExtract, PiFold, PiMessage, PiModelResponse, PiUsage,
};
use nanocode_durability_core::{
    Decision, Fact, Input, InputKind, ModelOut, PENDING_AFTER, Sql, SqlAccess, SqlStatement,
    commit_fact, fold_facts,
};
use nanocode_gatelog::{
    AtRisk, Codec, GateStore, RETIRED_GATE_BYTES, Session, SqlGates, ThinkingRetention,
};
use nanocode_gates::{Extract, GateConfig, GateFactLog, Policy, Tools, Window};
use serde_json::{Value, json, value::to_raw_value};

use crate::{
    executor::{Clock, Executor, Task},
    rng::{FNV_OFFSET, Rng, fnv},
    writeset::Lite,
};

struct External;

impl Tools for External {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::External
    }
}

fn gate_config(
    store: Arc<dyn GateStore + Send + Sync>,
    extract: Arc<dyn Extract>,
) -> Arc<GateConfig> {
    Arc::new(GateConfig {
        store,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: Some(0) },
            seen: Window::Turns(8),
            thinking: ThinkingRetention::Session,
        },
        extract,
        tools: Arc::new(External),
        workspace: None,
    })
}

async fn assert_sqlite_compaction_retired(
    sql: &Lite,
    label: &str,
    expected_min_root: u64,
) -> Result<(u64, u64), String> {
    let threshold = RETIRED_GATE_BYTES.to_string();
    let query = [
        SqlStatement {
            sql: "SELECT CAST(coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * 4294967296 AND t.id < (m.slot + 1) * 4294967296 ORDER BY t.id DESC LIMIT 1), m.root) AS TEXT) FROM mws_root m LIMIT 1",
            params: Vec::new(),
        },
        SqlStatement {
            sql: "SELECT CAST(count(*) AS TEXT) FROM mws_gate g CROSS JOIN mws_root m WHERE g.id >= m.slot * 4294967296 AND g.id < m.slot * 4294967296 + coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * 4294967296 AND t.id < (m.slot + 1) * 4294967296 ORDER BY t.id DESC LIMIT 1), m.root) AND length(g.body) + coalesce(length(g.chunks), 0) >= CAST(?1 AS INTEGER)",
            params: vec![threshold.as_str()],
        },
        SqlStatement {
            sql: "SELECT CAST(count(*) AS TEXT) FROM mws_gate g CROSS JOIN mws_root m WHERE g.id >= m.slot * 4294967296 AND g.id < m.slot * 4294967296 + coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * 4294967296 AND t.id < (m.slot + 1) * 4294967296 ORDER BY t.id DESC LIMIT 1), m.root)",
            params: Vec::new(),
        },
    ];
    let rows = sql
        .run(SqlAccess::Read, "compaction_root_check", &query)
        .await
        .map_err(|error| format!("{label}: sqlite query failed: {error}"))?;
    let root = rows
        .first()
        .and_then(|r| r.first())
        .and_then(|r| r.first())
        .and_then(Option::as_deref)
        .ok_or_else(|| format!("{label}: mws_root row missing"))?
        .parse::<u64>()
        .map_err(|error| format!("{label}: mws_root parse: {error}"))?;
    let unretired = rows
        .get(1)
        .and_then(|r| r.first())
        .and_then(|r| r.first())
        .and_then(Option::as_deref)
        .ok_or_else(|| format!("{label}: unretired count missing"))?
        .parse::<u64>()
        .map_err(|error| format!("{label}: unretired parse: {error}"))?;
    let remaining_pre_root = rows
        .get(2)
        .and_then(|r| r.first())
        .and_then(|r| r.first())
        .and_then(Option::as_deref)
        .ok_or_else(|| format!("{label}: pre-root count missing"))?
        .parse::<u64>()
        .map_err(|error| format!("{label}: pre-root count parse: {error}"))?;
    if root < expected_min_root {
        return Err(format!(
            "{label}: compaction root did not advance to Kind::Compaction (root={root}, expected>={expected_min_root})"
        ));
    }
    if unretired > 0 {
        return Err(format!(
            "{label}: {unretired} pre-root gate rows >= {} bytes were NOT retired after compaction",
            RETIRED_GATE_BYTES
        ));
    }
    if remaining_pre_root >= root - 1 {
        return Err(format!(
            "{label}: expected at least one pre-root gate row >= {} bytes to be deleted (remaining_pre_root={remaining_pre_root}, root={root})",
            RETIRED_GATE_BYTES
        ));
    }
    Ok((root, remaining_pre_root))
}

fn raw(value: &impl serde::Serialize) -> Result<Box<serde_json::value::RawValue>, String> {
    to_raw_value(value).map_err(|error| error.to_string())
}

fn huge_payload(ch: &str) -> String {
    let bytes = usize::try_from(RETIRED_GATE_BYTES).unwrap_or(4096) + 2048;
    ch.repeat(bytes)
}

async fn check_codex() -> Result<u64, String> {
    let sql = Lite::open().map_err(|error| format!("codex sqlite open: {error}"))?;
    let gates: Arc<dyn GateStore + Send + Sync> = Arc::new(
        SqlGates::sole(Arc::clone(&sql))
            .await
            .map_err(|error| format!("codex sql gates: {error}"))?,
    );
    let extract: Arc<dyn Extract> = Arc::new(CodexExtract::new(false, Vec::new()));
    let config = gate_config(Arc::clone(&gates), Arc::clone(&extract));
    let session = Session::new("codex-compact-root-media-steer");
    let log = GateFactLog::new(Arc::clone(&config), session.clone());

    let folded = fold_facts::<CodexFold>(&log)
        .await
        .map_err(|error| format!("codex init fold: {error}"))?;
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(CodexDecision::Template {
            request: raw(&json!({ "model": "gpt-6.2-sol", "instructions": "system" }))?,
            tool_output_tokens: 10_000,
        })),
    )
    .await
    .map_err(|error| format!("codex template: {error}"))?;

    let turn = "codex-turn-media";
    let media_prompt = json!({
        "instruction": [
            { "type": "image", "image_url": "data:image/png;base64,iVBORw0KGgo=" }
        ]
    });
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Prompt,
            value: raw(&media_prompt)?,
            metadata: raw(&Value::Null)?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("codex media prompt: {error}"))?;

    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(CodexDecision::UserContent(vec![
            ContentItem::InputImage {
                image_url: "data:image/png;base64,iVBORw0KGgo=".into(),
                detail: None,
            },
        ]))),
    )
    .await
    .map_err(|error| format!("codex user content: {error}"))?;

    let huge_text = huge_payload("P");
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::ModelOut(ModelOut {
            turn: turn.to_owned(),
            response: raw(&json!({
                "id": "resp_pre_compact",
                "model": "gpt-6.2-sol",
                "status": "completed",
                "output": [{
                    "type": "message",
                    "role": "assistant",
                    "content": [{ "type": "output_text", "text": huge_text }]
                }]
            }))?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("codex pre-compact model_out: {error}"))?;

    let steer_placed = "steer-placed";
    let steer_pending = "steer-pending";
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Steer {
                message_id: Some(steer_placed.to_owned()),
            },
            value: raw(&json!({ "instruction": "already delivered steer text" }))?,
            metadata: raw(&json!({ PENDING_AFTER: 1 }))?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("codex steer placed input: {error}"))?;

    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(CodexDecision::Items(vec![
            ResponseItem::message(
                CodexRole::User,
                [ContentItem::InputText {
                    text: "already delivered steer text".into(),
                }],
            ),
        ]))),
    )
    .await
    .map_err(|error| format!("codex steer place items: {error}"))?;

    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Steer {
                message_id: Some(steer_pending.to_owned()),
            },
            value: raw(&json!({ "instruction": "still pending steer text" }))?,
            metadata: raw(&json!({ PENDING_AFTER: 2 }))?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("codex steer pending input: {error}"))?;

    let compact_output: Vec<ResponseItem> = vec![
        ResponseItem::message(
            CodexRole::Developer,
            [ContentItem::InputText {
                text: "canonical context".into(),
            }],
        ),
        serde_json::from_value(json!({
            "type": "compaction",
            "encrypted_content": "enc_mid_turn_v2"
        }))
        .map_err(|error| error.to_string())?,
    ];
    let compact_decision = nanocode_backend_codex::sim::compaction_decision_for_sim(
        folded.state(),
        1,
        turn,
        false,
    );
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(compact_decision)),
    )
    .await
    .map_err(|error| format!("codex mid-turn compact decision: {error}"))?;
    let (live_after, _) = commit_fact(
        &log,
        folded,
        Fact::ModelOut(ModelOut {
            turn: turn.to_owned(),
            response: raw(&json!({ "output": compact_output }))?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("codex mid-turn compact model_out: {error}"))?;

    let (root, retired) = assert_sqlite_compaction_retired(&sql, "codex_mid_turn", 1).await?;

    let cold_log = GateFactLog::new(Arc::clone(&config), session.clone());
    let cold = fold_facts::<CodexFold>(&cold_log)
        .await
        .map_err(|error| format!("codex cold fold: {error}"))?;
    let (open, unprepared, pending, placed, hist_len) =
        nanocode_backend_codex::sim::compaction_state_for_sim(
            cold.state(),
            &[steer_placed, steer_pending],
        );
    let live_state = nanocode_backend_codex::sim::compaction_state_for_sim(
        live_after.state(),
        &[steer_placed, steer_pending],
    );
    if open.as_deref() != Some(turn) {
        return Err(format!(
            "codex_media_compact_phase_stuck: expected open_turn Some({turn}), got {open:?}"
        ));
    }
    if unprepared {
        return Err(
            "codex_mid_turn_compaction_marked_unprepared: mid-turn compaction must not re-enter PrepareTurn"
                .to_owned(),
        );
    }
    if pending != vec![steer_pending.to_owned()] {
        return Err(format!(
            "codex_compaction_steer_redelivery: expected pending [{steer_pending}], got {pending:?}"
        ));
    }
    if placed != vec![steer_placed.to_owned()] {
        return Err(format!(
            "codex_compaction_steer_unplaced: expected placed [{steer_placed}], got {placed:?}"
        ));
    }
    if hist_len != compact_output.len()
        || (open, unprepared, pending, placed, hist_len) != live_state
    {
        return Err(format!(
            "codex_cold_resume_drift: cold={hist_len} live={live_state:?}"
        ));
    }

    let (after_next, _) = commit_fact(
        &cold_log,
        cold,
        Fact::ModelOut(ModelOut {
            turn: turn.to_owned(),
            response: raw(&json!({
                "id": "resp_post_compact",
                "model": "gpt-6.2-sol",
                "status": "completed",
                "output": [{
                    "type": "message",
                    "role": "assistant",
                    "content": [{ "type": "output_text", "text": "post-compaction reply" }]
                }]
            }))?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("codex post-compaction model_out rejected: {error}"))?;

    for (label, item) in [
        (
            "codex_pre_turn_remote",
            serde_json::from_value::<ResponseItem>(json!({
                "type": "compaction",
                "encrypted_content": "enc_pre_turn"
            }))
            .map_err(|error| error.to_string())?,
        ),
        (
            "codex_pre_turn_local",
            ResponseItem::message(
                CodexRole::User,
                [ContentItem::InputText {
                    text: format!(
                        "{}\nhandoff summary",
                        "Another language model started to solve this problem and produced a summary of its thinking process. You also have access to the state of the tools that were used by that language model. Use this to build on the work that has already been done and avoid duplicating work. Here is the summary produced by the other language model, use the information in this summary to assist with your own analysis:"
                    )
                    .into(),
                }],
            ),
        ),
    ] {
        let sql_pre = Lite::open().map_err(|error| format!("{label}: sqlite open: {error}"))?;
        let gates_pre: Arc<dyn GateStore + Send + Sync> = Arc::new(
            SqlGates::sole(Arc::clone(&sql_pre))
                .await
                .map_err(|error| format!("{label}: sql gates: {error}"))?,
        );
        let cfg_pre = gate_config(Arc::clone(&gates_pre), Arc::clone(&extract));
        let sess_pre = Session::new(label);
        let log_pre = GateFactLog::new(Arc::clone(&cfg_pre), sess_pre.clone());
        let f = fold_facts::<CodexFold>(&log_pre)
            .await
            .map_err(|error| format!("{label}: init: {error}"))?;
        let (f, _) = commit_fact(
            &log_pre,
            f,
            Fact::Decision(Decision::Backend(CodexDecision::Template {
                request: raw(&json!({ "model": "gpt-6.2-sol", "instructions": "system" }))?,
                tool_output_tokens: 10_000,
            })),
        )
        .await
        .map_err(|error| format!("{label}: template: {error}"))?;
        let (f, _) = commit_fact(
            &log_pre,
            f,
            Fact::Input(Input {
                turn: "turn-pre".to_owned(),
                kind: InputKind::Prompt,
                value: raw(&json!({ "instruction": "next task" }))?,
                metadata: raw(&Value::Null)?,
                hand: None,
                first: None,
                session_id: None,
                item_id: None,
            }),
        )
        .await
        .map_err(|error| format!("{label}: prompt: {error}"))?;
        let dec = nanocode_backend_codex::sim::compaction_decision_for_sim(
            f.state(),
            2,
            "turn-pre",
            true,
        );
        let (f, _) = commit_fact(&log_pre, f, Fact::Decision(Decision::Backend(dec)))
            .await
            .map_err(|error| format!("{label}: compacting: {error}"))?;
        let (_f, _) = commit_fact(
            &log_pre,
            f,
            Fact::ModelOut(ModelOut {
                turn: "turn-pre".to_owned(),
                response: raw(&json!({ "output": [item.clone()] }))?,
                content: None,
                duration_ns: None,
                attempt: None,
                time_to_first_event_ns: None,
                time_to_first_output_ns: None,
                replayed: false,
            }),
        )
        .await
        .map_err(|error| format!("{label}: compact model_out: {error}"))?;
        let cold_pre = fold_facts::<CodexFold>(&GateFactLog::new(Arc::clone(&cfg_pre), sess_pre))
            .await
            .map_err(|error| format!("{label}: cold fold: {error}"))?;
        let (_, pre_unprepared, _, _, _) =
            nanocode_backend_codex::sim::compaction_state_for_sim(cold_pre.state(), &[]);
        if !pre_unprepared {
            return Err(format!(
                "{label}: pre-turn compaction must be marked unprepared (is_summary={})",
                is_summary_message(&item)
            ));
        }
    }

    let mut digest = FNV_OFFSET;
    digest = fnv(digest, &root.to_le_bytes());
    digest = fnv(digest, &retired.to_le_bytes());
    digest = fnv(digest, &after_next.seq().to_le_bytes());
    Ok(digest)
}

async fn check_claude() -> Result<u64, String> {
    let sql = Lite::open().map_err(|error| format!("claude sqlite open: {error}"))?;
    let gates: Arc<dyn GateStore + Send + Sync> = Arc::new(
        SqlGates::sole(Arc::clone(&sql))
            .await
            .map_err(|error| format!("claude sql gates: {error}"))?,
    );
    let extract: Arc<dyn Extract> = Arc::new(ClaudeExtract::new(Vec::new()));
    let config = gate_config(Arc::clone(&gates), extract);
    let session = Session::new("claude-compact-root-steers");
    let log = GateFactLog::new(Arc::clone(&config), session.clone());

    let folded = fold_facts::<ClaudeFold>(&log)
        .await
        .map_err(|error| format!("claude init fold: {error}"))?;
    let template_req: MessagesRequest = serde_json::from_value(json!({
        "model": "claude-haiku-5-5",
        "max_tokens": 1024,
        "messages": []
    }))
    .map_err(|error| format!("claude template req: {error}"))?;
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(ClaudeDecision::Template {
            request: template_req,
            tool_result_tokens: 10_000,
        })),
    )
    .await
    .map_err(|error| format!("claude template: {error}"))?;

    let turn = "claude-turn-1";
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Prompt,
            value: raw(&json!({ "instruction": "initial prompt" }))?,
            metadata: raw(&Value::Null)?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("claude prompt: {error}"))?;

    let steer_placed = "claude-steer-placed";
    let steer_pending = "claude-steer-pending";
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Steer {
                message_id: Some(steer_placed.to_owned()),
            },
            value: raw(&json!({ "instruction": "steer delivered before compaction" }))?,
            metadata: raw(&json!({ PENDING_AFTER: 1 }))?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("claude steer placed: {error}"))?;

    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Harness,
            value: raw(&ClaudeDecision::Admitted { input: 0 })?,
            metadata: raw(&Value::Null)?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("claude harness admit prompt: {error}"))?;
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Harness,
            value: raw(&ClaudeDecision::Admitted { input: 0 })?,
            metadata: raw(&Value::Null)?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("claude harness admit steer: {error}"))?;

    let huge = huge_payload("C");
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::ModelOut(ModelOut {
            turn: turn.to_owned(),
            response: raw(&json!({
                "id": "msg_pre_compact",
                "type": "message",
                "role": "assistant",
                "model": "claude-haiku-5-5",
                "content": [{ "type": "text", "text": huge }],
                "stop_reason": "end_turn",
                "usage": { "input_tokens": 100, "output_tokens": 100 }
            }))?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("claude model_out: {error}"))?;

    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Steer {
                message_id: Some(steer_pending.to_owned()),
            },
            value: raw(&json!({ "instruction": "steer still pending" }))?,
            metadata: raw(&json!({ PENDING_AFTER: 2 }))?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("claude steer pending: {error}"))?;

    let compacted_msgs = vec![Message {
        role: Role::User,
        content: vec![ContentBlock::Text {
            text: "Compacted conversation summary".to_owned(),
            extra: Default::default(),
        }],
        output_config: None,
    }];
    let compact_decision = nanocode::claude::sim::claude_compacted_decision_for_sim(
        folded.state(),
        compacted_msgs,
    );
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(compact_decision)),
    )
    .await
    .map_err(|error| format!("claude compact decision: {error}"))?;
    let (_live, _) = commit_fact(
        &log,
        folded,
        Fact::ModelOut(ModelOut {
            turn: turn.to_owned(),
            response: raw(&json!({
                "id": "msg_compact_summary",
                "type": "message",
                "role": "assistant",
                "model": "claude-haiku-5-5",
                "content": [{ "type": "text", "text": "summary" }],
                "stop_reason": "end_turn",
                "usage": { "input_tokens": 10, "output_tokens": 10 }
            }))?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("claude compact model_out: {error}"))?;

    let (root, retired) = assert_sqlite_compaction_retired(&sql, "claude_mid_turn", 1).await?;

    let cold = fold_facts::<ClaudeFold>(&GateFactLog::new(Arc::clone(&config), session))
        .await
        .map_err(|error| format!("claude cold fold: {error}"))?;
    let (pending, placed, msg_len) = nanocode::claude::sim::claude_compaction_steers_for_sim(
        cold.state(),
        &[steer_placed, steer_pending],
    );
    if pending != vec![steer_pending.to_owned()] {
        return Err(format!(
            "claude_compaction_steer_redelivery: expected pending [{steer_pending}], got {pending:?}"
        ));
    }
    if placed != vec![steer_placed.to_owned()] {
        return Err(format!(
            "claude_compaction_steer_unplaced: expected placed [{steer_placed}], got {placed:?}"
        ));
    }
    if msg_len != 1 {
        return Err(format!(
            "claude_compaction_replay_leak: expected 1 compacted message, got {msg_len}"
        ));
    }

    let mut digest = FNV_OFFSET;
    digest = fnv(digest, &root.to_le_bytes());
    digest = fnv(digest, &retired.to_le_bytes());
    Ok(digest)
}

async fn check_antigravity() -> Result<u64, String> {
    let sql = Lite::open().map_err(|error| format!("antigravity sqlite open: {error}"))?;
    let gates: Arc<dyn GateStore + Send + Sync> = Arc::new(
        SqlGates::sole(Arc::clone(&sql))
            .await
            .map_err(|error| format!("antigravity sql gates: {error}"))?,
    );
    let extract: Arc<dyn Extract> = Arc::new(AntigravityExtract::new(Vec::new()));
    let config = gate_config(Arc::clone(&gates), extract);
    let session = Session::new("antigravity-compact-root-steers");
    let log = GateFactLog::new(Arc::clone(&config), session.clone());

    let folded = fold_facts::<AntigravityFold>(&log)
        .await
        .map_err(|error| format!("antigravity init fold: {error}"))?;
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(AntigravityDecision::Settings {
            model: ModelSelection::default(),
            thinking: Thinking::default(),
        })),
    )
    .await
    .map_err(|error| format!("antigravity settings: {error}"))?;

    let turn = "ag-turn-1";
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Prompt,
            value: raw(&json!({ "instruction": "start task" }))?,
            metadata: raw(&Value::Null)?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("antigravity prompt: {error}"))?;

    let steer_placed = "ag-steer-placed";
    let steer_pending = "ag-steer-pending";
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Steer {
                message_id: Some(steer_placed.to_owned()),
            },
            value: raw(&json!({ "instruction": "aged-out steer text" }))?,
            metadata: raw(&json!({ PENDING_AFTER: 1 }))?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("antigravity steer placed: {error}"))?;

    let contents_decision: AntigravityDecision = serde_json::from_value(json!({
        "contents": [
            { "role": "user", "parts": [{ "text": "<USER_REQUEST>\nstart task\n</USER_REQUEST>" }] },
            { "role": "user", "parts": [{ "text": "<USER_REQUEST>\naged-out steer text\n</USER_REQUEST>" }] }
        ]
    }))
    .map_err(|error| format!("antigravity contents json: {error}"))?;
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(contents_decision)),
    )
    .await
    .map_err(|error| format!("antigravity place steer: {error}"))?;

    let huge = huge_payload("A");
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::ModelOut(ModelOut {
            turn: turn.to_owned(),
            response: raw(&json!({
                "call": 1,
                "parts": [{ "text": huge }],
                "ids": []
            }))?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("antigravity model_out: {error}"))?;

    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Input(Input {
            turn: turn.to_owned(),
            kind: InputKind::Steer {
                message_id: Some(steer_pending.to_owned()),
            },
            value: raw(&json!({ "instruction": "pending steer text" }))?,
            metadata: raw(&json!({ PENDING_AFTER: 2 }))?,
            hand: None,
            first: None,
            session_id: None,
            item_id: None,
        }),
    )
    .await
    .map_err(|error| format!("antigravity steer pending: {error}"))?;

    let compact_decision = nanocode_backend_antigravity::sim::compaction_decision_for_sim(
        folded.state(),
        vec!["newer request only".to_owned()],
        Some(turn.to_owned()),
        Some(1),
    );
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(compact_decision)),
    )
    .await
    .map_err(|error| format!("antigravity compacting: {error}"))?;
    let (_live, _) = commit_fact(
        &log,
        folded,
        Fact::ModelOut(ModelOut {
            turn: turn.to_owned(),
            response: raw(&json!({ "text": "Compacted antigravity summary" }))?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("antigravity compact model_out: {error}"))?;

    let (root, retired) = assert_sqlite_compaction_retired(&sql, "antigravity_mid_turn", 1).await?;

    let cold = fold_facts::<AntigravityFold>(&GateFactLog::new(Arc::clone(&config), session))
        .await
        .map_err(|error| format!("antigravity cold fold: {error}"))?;
    let (has_prompted, pending, contents_len) =
        nanocode_backend_antigravity::sim::compaction_state_for_sim(cold.state(), turn);
    if has_prompted {
        return Err(
            "antigravity_compaction_prompted_stale: self.prompted must be cleared on install"
                .to_owned(),
        );
    }
    if pending != vec![steer_pending.to_owned()] {
        return Err(format!(
            "antigravity_compaction_steer_redelivery: expected pending [{steer_pending}], got {pending:?}"
        ));
    }
    if contents_len != 1 {
        return Err(format!(
            "antigravity_compaction_replay_leak: expected 1 compacted content, got {contents_len}"
        ));
    }

    let mut digest = FNV_OFFSET;
    digest = fnv(digest, &root.to_le_bytes());
    digest = fnv(digest, &retired.to_le_bytes());
    Ok(digest)
}

async fn check_pi() -> Result<u64, String> {
    let sql = Lite::open().map_err(|error| format!("pi sqlite open: {error}"))?;
    let gates: Arc<dyn GateStore + Send + Sync> = Arc::new(
        SqlGates::sole(Arc::clone(&sql))
            .await
            .map_err(|error| format!("pi sql gates: {error}"))?,
    );
    let extract: Arc<dyn Extract> = Arc::new(PiExtract::new(Vec::new()));
    let config = gate_config(Arc::clone(&gates), extract);
    let session = Session::new("pi-compact-root-retire");
    let log = GateFactLog::new(Arc::clone(&config), session.clone());

    let folded = fold_facts::<PiFold>(&log)
        .await
        .map_err(|error| format!("pi init fold: {error}"))?;
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(PiDecision::Template {})),
    )
    .await
    .map_err(|error| format!("pi template: {error}"))?;
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(PiDecision::TurnStarted {
            request_id: "pi-turn-1".to_owned(),
            prompt: vec![PiContent::Text {
                text: "initial pi task".to_owned(),
            }],
            steers: Vec::new(),
        })),
    )
    .await
    .map_err(|error| format!("pi turn started: {error}"))?;

    let huge = huge_payload("X");
    let pre_reply = PiModelResponse {
        content: vec![PiContent::Text { text: huge }],
        usage: PiUsage::default(),
        stop_reason: Some("end_turn".to_owned()),
        reported_model: Some("gpt-6.2-astra".to_owned()),
    };
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::ModelOut(ModelOut {
            turn: "pi-turn-1".to_owned(),
            response: raw(&pre_reply)?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("pi pre-compact model_out: {error}"))?;

    let compacted_messages = vec![PiMessage::User {
        content: vec![PiContent::Text {
            text: "Compacted Pi summary".to_owned(),
        }],
    }];
    let (folded, _) = commit_fact(
        &log,
        folded,
        Fact::Decision(Decision::Backend(PiDecision::Compacting {
            active_turn: Some("pi-turn-1".to_owned()),
        })),
    )
    .await
    .map_err(|error| format!("pi compacting: {error}"))?;
    let (_folded, _) = commit_fact(
        &log,
        folded,
        Fact::ModelOut(ModelOut {
            turn: "pi-turn-1".to_owned(),
            response: raw(&PiCompacted {
                messages: compacted_messages.clone(),
            })?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("pi compacted model_out: {error}"))?;

    let (root1, retired1) = assert_sqlite_compaction_retired(&sql, "pi_auto_compact", 1).await?;

    let cold_log = GateFactLog::new(Arc::clone(&config), session.clone());
    let cold = fold_facts::<PiFold>(&cold_log)
        .await
        .map_err(|error| format!("pi cold fold: {error}"))?;
    if cold.state().active_turn.as_deref() != Some("pi-turn-1") {
        return Err(format!(
            "pi_compaction_active_turn_lost: expected Some(pi-turn-1), got {:?}",
            cold.state().active_turn
        ));
    }
    if serde_json::to_value(&cold.state().messages).map_err(|e| e.to_string())?
        != serde_json::to_value(&compacted_messages).map_err(|e| e.to_string())?
    {
        return Err(format!(
            "pi_compaction_messages_mismatch: got {} messages instead of {}",
            cold.state().messages.len(),
            compacted_messages.len()
        ));
    }

    let repeated = vec![PiContent::Text {
        text: "same message twice".to_owned(),
    }];
    let (cold, _) = commit_fact(
        &cold_log,
        cold,
        Fact::Decision(Decision::Backend(PiDecision::UserMessage {
            content: repeated.clone(),
        })),
    )
    .await
    .map_err(|error| format!("pi repeat 1: {error}"))?;
    let (cold, _) = commit_fact(
        &cold_log,
        cold,
        Fact::Decision(Decision::Backend(PiDecision::UserMessage {
            content: repeated,
        })),
    )
    .await
    .map_err(|error| format!("pi repeat 2: {error}"))?;
    let post_reply = PiModelResponse {
        content: vec![PiContent::Text {
            text: huge_payload("Y"),
        }],
        usage: PiUsage::default(),
        stop_reason: Some("end_turn".to_owned()),
        reported_model: Some("gpt-6.2-astra".to_owned()),
    };
    let (cold, _) = commit_fact(
        &cold_log,
        cold,
        Fact::ModelOut(ModelOut {
            turn: "pi-turn-1".to_owned(),
            response: raw(&post_reply)?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("pi post-repeat model_out: {error}"))?;
    let cold2 = fold_facts::<PiFold>(&GateFactLog::new(Arc::clone(&config), session.clone()))
        .await
        .map_err(|error| format!("pi repeat cold fold: {error}"))?;
    if cold2.state().messages.len() != 4 {
        return Err(format!(
            "pi_duplicate_user_message_deduped: expected 4 messages (1 compacted + 2 identical + 1 reply), got {}",
            cold2.state().messages.len()
        ));
    }

    let manual_messages = vec![PiMessage::User {
        content: vec![PiContent::Text {
            text: "Manual compacted Pi summary".to_owned(),
        }],
    }];
    let (cold, _) = commit_fact(
        &cold_log,
        cold,
        Fact::Decision(Decision::Backend(PiDecision::Compacting {
            active_turn: None,
        })),
    )
    .await
    .map_err(|error| format!("pi manual compacting: {error}"))?;
    let (_cold, _) = commit_fact(
        &cold_log,
        cold,
        Fact::ModelOut(ModelOut {
            turn: String::new(),
            response: raw(&PiCompacted {
                messages: manual_messages.clone(),
            })?,
            content: None,
            duration_ns: None,
            attempt: None,
            time_to_first_event_ns: None,
            time_to_first_output_ns: None,
            replayed: false,
        }),
    )
    .await
    .map_err(|error| format!("pi manual compacted model_out: {error}"))?;

    let (root2, _) = assert_sqlite_compaction_retired(&sql, "pi_manual_compact", root1 + 1).await?;
    let cold_manual = fold_facts::<PiFold>(&GateFactLog::new(Arc::clone(&config), session))
        .await
        .map_err(|error| format!("pi manual cold fold: {error}"))?;
    if cold_manual.state().active_turn.is_some() {
        return Err(format!(
            "pi_manual_compaction_stale_turn: expected active_turn None, got {:?}",
            cold_manual.state().active_turn
        ));
    }
    if serde_json::to_value(&cold_manual.state().messages).map_err(|e| e.to_string())?
        != serde_json::to_value(&manual_messages).map_err(|e| e.to_string())?
    {
        return Err("pi_manual_compaction_messages_mismatch".to_owned());
    }

    let mut digest = FNV_OFFSET;
    digest = fnv(digest, &root1.to_le_bytes());
    digest = fnv(digest, &retired1.to_le_bytes());
    digest = fnv(digest, &root2.to_le_bytes());
    Ok(digest)
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    let clock = Clock::new();
    crate::host::entered(seed, &clock, || {
        let mut executor = Executor::new(Arc::clone(&clock), Rng::derive(seed, "compaction_root"));
        let out = std::cell::RefCell::new(None);
        let task: Task<'_> = Box::pin(async {
            let res = async {
                let d1 = check_codex().await?;
                let d2 = check_claude().await?;
                let d3 = check_antigravity().await?;
                let d4 = check_pi().await?;
                let mut digest = FNV_OFFSET;
                for d in [d1, d2, d3, d4] {
                    digest = fnv(digest, &d.to_le_bytes());
                }
                Ok::<u64, String>(digest)
            }
            .await;
            out.replace(Some(res));
        });
        executor.run(vec![task], None);
        while !crate::host::spawned().is_empty() {}
        out.into_inner()
            .ok_or_else(|| "compaction_root task did not complete".to_owned())?
    })
}
