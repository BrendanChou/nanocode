use std::sync::Arc;

use nanocode::turnlog::EffectClass;
use nanocode_backend_codex::durability::{CodexDecision, CodexExtract, CodexFold};
use nanocode_durability_core::{
    Decision, Digest, Fact, FoldError, Folded, InputKind, Marker, OwnedFact, StoreError,
    StoredFact, commit_fact, fold_facts,
};
use nanocode_gatelog::{
    AtRisk, Codec, GateStore, Head, LiveSink, MemoryGates, Session, ThinkingRetention,
};
use nanocode_gates::{GateConfig, GateFactLog, Policy, Tools, Window};
use serde_json::Value;
use serde_json::value::RawValue;

const RESPONSE_PREFIX: &str = "resp_carry";
const FUNCTIONS_NAMESPACE: &str = "functions";
pub const AUTHORED: [&str; 3] = ["{\"items\"", "{\"splice\"", "{\"prefix\""];
pub const RENDERED: [&str; 1] = ["{\"logical_turn\""];
const COMPACTING: &str = "{\"compacting\"";
const SEEN_TURNS: u64 = 2;
const DIFF_CONTEXT: usize = 300;

struct External;

impl Tools for External {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::External
    }
}

fn compacting(fact: &StoredFact) -> bool {
    matches!(fact, Fact::Decision(Decision::Backend(decision)) if decision.get().starts_with(COMPACTING))
}

fn owned(
    fact: &StoredFact,
    digests: &[Digest],
    blobs: &std::collections::BTreeMap<Digest, Box<RawValue>>,
) -> Result<Option<OwnedFact<CodexDecision>>, String> {
    if matches!(fact, Fact::Marker(Marker::Blob { .. }) | Fact::Base(_)) {
        return Ok(None);
    }
    fact.try_map(
        |value| {
            crate::claudefacts::json(value, digests, blobs)
                .map(ToOwned::to_owned)
                .ok_or_else(|| {
                    "codex_gates_blob_missing: a fact names a blob the log lacks".to_owned()
                })
        },
        |decision| {
            serde_json::from_str::<CodexDecision>(decision.get())
                .map_err(|error| format!("codex_gates_decision_unreadable: {error}"))
        },
    )
    .map(Some)
}

fn bounded(
    facts: &[(u64, StoredFact)],
    digests: &[Digest],
    blobs: &std::collections::BTreeMap<Digest, Box<RawValue>>,
) -> Result<(), String> {
    let mut tokens = None;
    for (seq, fact) in facts {
        match fact {
            Fact::Decision(Decision::Backend(decision)) => {
                if let Ok(Value::Object(tagged)) = serde_json::from_str::<Value>(decision.get())
                    && let Some(limit) = tagged
                        .get("template")
                        .and_then(|template| template.get("tool_output_tokens"))
                        .and_then(Value::as_u64)
                {
                    tokens = usize::try_from(limit).ok();
                }
            }
            Fact::EffectResult(result) => {
                let output = crate::claudefacts::json(&result.output, digests, blobs)
                    .ok_or("codex_result_blob_missing: a tool result names a blob the log lacks")?;
                let wire: Value = serde_json::from_str(output.get())
                    .map_err(|error| format!("codex_result_unreadable: {error}"))?;
                let (Some(text), Some(tokens)) = (wire["output"].as_str(), tokens) else {
                    continue;
                };
                let body = nanocode_backend_codex::client::FunctionOutputBody::Text(text.into());
                if nanocode_backend_codex::client::session::truncated_output(&body, tokens).is_some()
                {
                    return Err(format!(
                        "codex_result_untruncated: fact {seq} writes a {} byte tool result that its {tokens} token limit truncates before it enters the context",
                        text.len()
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub struct Gated {
    pub compactions: u64,
    pub gates: u64,
    pub read: u64,
}

async fn finish(
    log: &GateFactLog,
    folded: Folded<CodexFold>,
    turn: String,
) -> Result<Folded<CodexFold>, String> {
    let last = folded.seq();
    let result =
        serde_json::value::to_raw_value(&Value::Null).map_err(|error| error.to_string())?;
    let fact = Fact::Marker(Marker::Status {
        turn,
        status: nanocode_durability_core::TurnStatus::Finished {
            last,
            outcome: nanocode_durability_core::Outcome::Completed,
            result,
            cost_usd: None,
        },
    });
    commit_fact(log, folded, fact)
        .await
        .map(|(folded, _)| folded)
        .map_err(|error| format!("codex_gates_close_failed: {error}"))
}

struct Weighed(u64);

impl LiveSink for Weighed {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, _seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.0 += record.len() as u64;
        Ok(())
    }
}

async fn gated(
    state: &str,
    facts: &[(u64, StoredFact)],
    digests: &[Digest],
    blobs: &std::collections::BTreeMap<Digest, Box<RawValue>>,
    tools: Vec<String>,
) -> Result<Gated, String> {
    let store = Arc::new(MemoryGates::new());
    let config = Arc::new(GateConfig {
        store: Arc::clone(&store) as nanocode_gates::SharedGates,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk::default(),
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(CodexExtract::new(false, tools)),
        tools: Arc::new(External),
        workspace: None,
    });
    let written = GateFactLog::new(Arc::clone(&config), Session::new(state));
    let mut folded = fold_facts::<CodexFold>(&written)
        .await
        .map_err(|error| format!("codex_gates_unopened: {error}"))?;
    let mut compactions = 0;
    let mut moved = std::collections::BTreeMap::new();
    let mut open: Option<String> = None;
    let mut replaced = false;
    for (seq, fact) in facts {
        compactions += u64::from(compacting(fact));
        let Some(mut fact) = owned(fact, digests, blobs)? else {
            continue;
        };
        let turn = match &fact {
            Fact::Input(input) => Some(input.turn.clone()),
            Fact::ModelOut(out) if !replaced => Some(out.turn.clone()),
            _ => None,
        };
        replaced = matches!(
            &fact,
            Fact::Decision(Decision::Backend(CodexDecision::Compacting(_)))
        );
        if let Some(turn) = turn
            && open.as_ref() != Some(&turn)
        {
            if let Some(done) = open.replace(turn) {
                folded = finish(&written, folded, done).await?;
            }
        }
        if let Fact::Intent(nanocode_durability_core::Intent {
            target: nanocode_durability_core::IntentTarget::ToolUse(block),
            ..
        }) = &mut fact
        {
            block.model_out = *moved.get(&block.model_out).ok_or_else(|| {
                format!(
                    "codex_gates_intent_orphan: fact {seq} names output {} the log lacks",
                    block.model_out
                )
            })?;
        }
        let output = matches!(fact, Fact::ModelOut(_));
        let (next, at) = commit_fact(&written, folded, fact)
            .await
            .map_err(|error| format!("codex_gates_append_failed at fact {seq}: {error}"))?;
        folded = next;
        if output {
            moved.insert(*seq, at);
        }
    }
    if let Some(done) = open.take() {
        folded = finish(&written, folded, done).await?;
    }
    let live = folded
        .request()
        .map_err(|error| format!("codex_gates_unrendered: {error}"))?;
    let gates = store.meter().appends;
    let reopened = GateFactLog::new(Arc::clone(&config), Session::new(state));
    let resumed = fold_facts::<CodexFold>(&reopened)
        .await
        .map_err(|error| format!("codex_gates_refold_failed: {error}"))?;
    let rendered = resumed
        .request()
        .map_err(|error| format!("codex_gates_resume_unrendered: {error}"))?;
    if rendered != live {
        let at = rendered
            .iter()
            .zip(&live)
            .take_while(|(left, right)| left == right)
            .count();
        let window = |bytes: &[u8]| {
            String::from_utf8_lossy(
                &bytes[at.saturating_sub(DIFF_CONTEXT)..(at + DIFF_CONTEXT).min(bytes.len())],
            )
            .into_owned()
        };
        return Err(format!(
            "codex_gates_resume_differs at byte {at} of {} and {}: the session reopened from its gates renders ...{}... where it rendered ...{}... live",
            rendered.len(),
            live.len(),
            window(&rendered),
            window(&live)
        ));
    }
    if compactions <= 1 {
        for (seq, fact) in facts {
            let Fact::Input(input) = fact else {
                continue;
            };
            if !matches!(input.kind, InputKind::Steer { message_id: Some(_) }) {
                continue;
            }
            let held = nanocode_durability_core::FactLog::holds(&reopened, &input.kind)
                .await
                .map_err(|error| format!("codex_gates_steer_unreadable: {error}"))?;
            if !held {
                return Err(format!(
                    "codex_gates_steer_forgotten: the session reopened from its gates does not hold the steer receipt of fact {seq} ({:?})",
                    input.kind
                ));
            }
        }
    }
    let tip = store
        .tip(&Session::new(state))
        .await
        .map_err(|error| format!("codex_gates_tip_unreadable: {error}"))?
        .ok_or("codex_gates_tip_missing: the gate store holds no head")?;
    if compactions > 0 && tip.head.root == 0 {
        return Err(format!(
            "codex_gates_root_unmoved: {compactions} compactions left the root at the first gate of {gates}"
        ));
    }
    let read = store.reads().gates;
    if compactions > 0 && read > tip.head.last.saturating_sub(tip.head.root) + 1 {
        return Err(format!(
            "codex_gates_resume_reads_history: reopening read {read} gates where the live context holds gates {} through {}",
            tip.head.root, tip.head.last
        ));
    }
    let snapshot = folded
        .snapshot()
        .map_err(|error| format!("codex_gates_snapshot_unencoded: {error}"))?;
    nanocode_durability_core::FactLog::persist(&written, snapshot)
        .await
        .map_err(|error| format!("codex_gates_snapshot_unwritten: {error}"))?;
    let kept = store
        .snapshot(&Session::new(state))
        .await
        .map_err(|error| format!("codex_gates_snapshot_unreadable: {error}"))?;
    let mut weighed = Weighed(0);
    store
        .live(&Session::new(state), &mut weighed)
        .await
        .map_err(|error| format!("codex_gates_live_unreadable: {error}"))?;
    if let Some(body) = &kept
        && body.len() as u64 >= weighed.0
    {
        return Err(format!(
            "codex_gates_snapshot_unpaid: a session closed between turns over {gates} gates kept a {}-byte fold snapshot, no smaller than its {} bytes of live gates",
            body.len(),
            weighed.0
        ));
    }
    let restored =
        fold_facts::<CodexFold>(&GateFactLog::new(Arc::clone(&config), Session::new(state)))
            .await
            .map_err(|error| format!("codex_gates_snapshot_refold_failed: {error}"))?
            .request()
            .map_err(|error| format!("codex_gates_snapshot_unrendered: {error}"))?;
    if restored != rendered {
        let at = restored
            .iter()
            .zip(&rendered)
            .take_while(|(left, right)| left == right)
            .count();
        return Err(format!(
            "codex_gates_snapshot_differs at byte {at} of {} and {}: the session resumed from its fold snapshot renders a request the full fold does not",
            restored.len(),
            rendered.len()
        ));
    }
    Ok(Gated {
        compactions,
        gates,
        read,
    })
}

pub struct Checked {
    pub calls: u64,
    pub matched: u64,
    pub gated: Option<Gated>,
}

fn flattened(tools: &[Value]) -> Vec<Value> {
    tools
        .iter()
        .flat_map(|tool| match tool.get("tools").and_then(Value::as_array) {
            Some(children)
                if tool["type"] == "namespace" && tool["name"] == FUNCTIONS_NAMESPACE =>
            {
                children.clone()
            }
            _ => vec![tool.clone()],
        })
        .collect()
}

fn input(value: &Value) -> Value {
    let mut input = value.get("input").cloned().unwrap_or(Value::Null);
    for item in input.as_array_mut().into_iter().flatten() {
        if item["type"] == "additional_tools"
            && let Some(tools) = item.get("tools").and_then(Value::as_array)
        {
            item["tools"] = Value::Array(flattened(tools));
        }
    }
    input
}

fn extracted(
    facts: &[(u64, StoredFact)],
    digests: &[Digest],
    blobs: &std::collections::BTreeMap<Digest, Box<serde_json::value::RawValue>>,
) -> Result<(), String> {
    use nanocode_gates::Extract as _;
    let mut tools = facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Intent(intent) => Some(intent.tool.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    tools.sort();
    tools.dedup();
    let extract = nanocode_backend_codex::durability::CodexExtract::new(false, tools);
    let mut outputs = std::collections::BTreeMap::new();
    let mut replaced = false;
    for (seq, fact) in facts {
        if matches!(fact, Fact::Marker(Marker::Blob { .. })) {
            continue;
        }
        if std::mem::replace(&mut replaced, compacting(fact)) {
            continue;
        }
        match fact {
            Fact::ModelOut(out) => {
                let response = crate::claudefacts::json(&out.response, digests, blobs).ok_or(
                    "codex_extract_blob_missing: a model output names a blob the log lacks",
                )?;
                let extracted = extract
                    .blocks(response)
                    .map_err(|error| format!("codex_extract_unreadable at fact {seq}: {error}"))?;
                let again = extract
                    .response(&extracted.blocks)
                    .map_err(|error| format!("codex_extract_unrendered at fact {seq}: {error}"))?;
                if again.get() != response.get() {
                    return Err(format!(
                        "codex_extract_differs: fact {seq} holds {} and its blocks render {}",
                        response.get(),
                        again.get()
                    ));
                }
                outputs.insert(*seq, extracted.blocks);
            }
            Fact::Intent(intent) => {
                let nanocode_durability_core::IntentTarget::ToolUse(target) = &intent.target else {
                    continue;
                };
                let blocks = outputs.get(&target.model_out).ok_or_else(|| {
                    format!("codex_extract_intent_orphan: intent at fact {seq} names no output")
                })?;
                let at = blocks.iter().position(|block| {
                    matches!(block, nanocode_gatelog::Block::ToolUse { id, .. } if *id == intent.call_id)
                });
                let intended = at.and_then(|at| extract.intended(blocks, at));
                if intended
                    .as_ref()
                    .map(|intended| (intended.tool.as_str(), intended.block))
                    != Some((intent.tool.as_str(), target.block))
                {
                    return Err(format!(
                        "codex_extract_intent_differs: intent at fact {seq} names {} at block {} where its blocks give {:?}",
                        intent.tool,
                        target.block,
                        intended.map(|intended| (intended.tool, intended.block))
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub async fn check(
    log: &std::sync::Arc<nanocode::turnlog::OneLog>,
    state: &str,
    bodies: &[(String, bool)],
    drop_decision: Option<&[&str]>,
    exact: bool,
) -> Result<Checked, String> {
    let store = log.store();
    let logs = nanocode_durability_core::StateStore::facts(&store)
        .ok_or("a log store serves no fact logs")?;
    let replay = logs
        .scoped(state, true)
        .replay()
        .await
        .map_err(|error| format!("codex_facts_unreadable: {error}"))?;
    let mut facts: Vec<(u64, StoredFact)> = replay.facts;
    if let Some(kinds) = drop_decision
        && let Some(at) = facts
            .iter()
            .position(|(_, fact)| match fact {
                Fact::Decision(Decision::Backend(decision)) => {
                    kinds.iter().any(|kind| decision.get().starts_with(kind))
                }
                Fact::Input(input) if matches!(input.kind, InputKind::Harness) => {
                    matches!(&input.value, nanocode_durability_core::Value::Inline(json) if kinds.iter().any(|kind| json.get().starts_with(kind)))
                }
                _ => false,
            })
    {
        facts.remove(at);
    }
    let digests = facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Marker(Marker::Blob { digest, .. }) => Some(*digest),
            _ => None,
        })
        .collect::<Vec<Digest>>();
    let blobs = &replay.blobs;
    let lookup = |digest: &Digest| {
        blobs
            .get(digest)
            .map(|json| &**json)
            .ok_or(FoldError::MissingBlob { digest: *digest })
    };
    extracted(&facts, &digests, blobs)?;
    let mut checked = Checked {
        calls: 0,
        matched: 0,
        gated: None,
    };
    for at in 0..facts.len() {
        let Fact::ModelOut(out) = &facts[at].1 else {
            continue;
        };
        if facts[..at]
            .iter()
            .rev()
            .find(|(_, fact)| !matches!(fact, Fact::Marker(Marker::Blob { .. })))
            .is_some_and(|(_, fact)| compacting(fact))
        {
            continue;
        }
        let response = crate::claudefacts::json(&out.response, &digests, blobs)
            .ok_or("codex_facts_blob_missing: a model output names a blob the log lacks")?;
        let response: Value = serde_json::from_str(response.get())
            .map_err(|error| format!("codex_facts_response_unreadable: {error}"))?;
        let Some(number) = response["id"]
            .as_str()
            .and_then(|id| id.strip_prefix(RESPONSE_PREFIX))
            .and_then(|number| number.parse::<usize>().ok())
        else {
            return Err(format!("codex_facts_response_unknown: {}", response["id"]));
        };
        let Some((body, true)) = number.checked_sub(1).and_then(|index| bodies.get(index)) else {
            return Err(format!(
                "codex_facts_request_missing: no answered request produced response {number}"
            ));
        };
        let sent: Value = serde_json::from_str(body)
            .map_err(|error| format!("codex_facts_request_unreadable: {error}"))?;
        let (folded, _) =
            Folded::<CodexFold>::open(None, facts[..at].to_vec(), lookup).map_err(|error| {
                format!(
                    "codex_facts_refold_failed before fact {}: {error}",
                    facts[at].0
                )
            })?;
        let rendered = folded.request().ok();
        if exact && rendered.as_deref() != Some(body.as_bytes()) {
            return Err(format!(
                "codex_facts_body_differs: the fold of the log before response {number} (fact {}) renders {} where the model received {body}",
                facts[at].0,
                rendered.map_or_else(
                    || "nothing".to_owned(),
                    |bytes| String::from_utf8_lossy(&bytes).into_owned()
                ),
            ));
        }
        let request = rendered
            .and_then(|request| serde_json::from_slice::<Value>(&request).ok())
            .ok_or_else(|| {
                format!(
                    "codex_facts_request_unencodable before fact {}",
                    facts[at].0
                )
            })?;
        checked.calls += 1;
        let (folded, received) = (input(&request), input(&sent));
        if folded != received {
            return Err(format!(
                "codex_facts_request_differs: the fold of the log before response {number} (fact {}) builds input {folded} where the model received {received}",
                facts[at].0
            ));
        }
        checked.matched += 1;
    }
    if exact {
        bounded(&facts, &digests, blobs)?;
        let tools = facts
            .iter()
            .filter_map(|(_, fact)| match fact {
                Fact::Intent(intent) => Some(intent.tool.clone()),
                _ => None,
            })
            .chain(std::iter::once(crate::steercarry::TOOL.to_owned()))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        checked.gated = Some(gated(state, &facts, &digests, blobs, tools).await?);
    }
    Ok(checked)
}
