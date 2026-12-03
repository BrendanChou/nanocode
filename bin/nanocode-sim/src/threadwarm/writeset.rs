use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use nanocode::turnlog::{
    Compaction, Extension, LogHost, MemoryLog, Rider, ScopeRows, StoredCheckpoint, Write,
};
use nanocode_durability_core::{StateStore, StoreError, StoreFuture};
use serde_json::Value;

use super::{Agent, Shape, THREAD, executed, memory, policy, text as words};
use crate::{executor::Clock, memory::Model, rng::Rng};

const RNG_LABEL: &str = "writeset";
const DEFAULT_TURNS: u64 = 40;
const DEFAULT_ROUNDS: u64 = 1;
const DEFAULT_MIN: u64 = 1_000;
const DEFAULT_MAX: u64 = 1_001;
const DEFAULT_SKIP: u64 = 4;
const DEFAULT_SEED: u64 = 1;
const DEFAULT_INPUT: u64 = 64;
const SIGNATURE_BYTES: (usize, usize) = (512, 513);
const SAMPLE_CHARS: usize = 600;
const KEY_HEAD_CHARS: usize = 24;
const KEY_SESSION_CHARS: usize = 20;
const KEY_SUFFIX_CHARS: usize = 3;
const VALUE_PREFIX_CHARS: usize = 12;
const VALUE_PREFIX_KEPT: &str = "={[\"_";
const SNAPSHOT_TAGS: [char; 3] = ['s', 'b', 'a'];
const CONTINUATION: char = '+';
const PERCENT: f64 = 100.0;
const QUARTERS: usize = 4;

const MUST_USER: &str = "MUST user_input";
const MUST_MODEL: &str = "MUST model_output";
const TOOL_RESULT: &str = "TOOL tool_result";
const THINKING: &str = "DERIV thinking";
const ARCHIVED: &str = "DERIV rewrite (archived copy)";
const EXTENDED: &str = "DERIV rewrite (extend prefix)";
const UNDECODED: &str = "DERIV undecoded";
const MUST_PREFIX: &str = "MUST ";
const TOOL_PREFIX: &str = "TOOL ";
const DERIV_PREFIX: &str = "DERIV ";
const REWRITE_PREFIX: &str = "DERIV rewrite";

enum Op {
    Turn(u64),
    Rows {
        scope: String,
        rows: Vec<(u64, String)>,
        archived: Vec<(u64, String)>,
        removed: Vec<Range<u64>>,
        ok: Arc<AtomicBool>,
    },
    Extend {
        scope: String,
        cut: usize,
        row: u64,
        seq: u64,
        tail: String,
        ok: Arc<AtomicBool>,
    },
    Checkpoint {
        bytes: usize,
    },
}

struct Dumping {
    inner: Arc<MemoryLog>,
    ops: Arc<Mutex<Vec<Op>>>,
}

impl Dumping {
    fn push(&self, op: Op) {
        self.ops.lock().unwrap().push(op);
    }
}

fn flagged() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

fn noted<'a>(
    ok: Arc<AtomicBool>,
    future: StoreFuture<'a, Result<(), StoreError>>,
) -> StoreFuture<'a, Result<(), StoreError>> {
    Box::pin(async move {
        let result = future.await;
        ok.store(result.is_ok(), Ordering::SeqCst);
        result
    })
}

impl LogHost for Dumping {
    fn call_bound(&self) -> Option<Duration> {
        self.inner.call_bound()
    }

    fn splits_reads(&self) -> bool {
        self.inner.splits_reads()
    }

    fn read_capacity(&self) -> u32 {
        self.inner.read_capacity()
    }

    fn row_bytes_max(&self) -> Option<u64> {
        self.inner.row_bytes_max()
    }

    fn scan<'a>(
        &'a self,
        scope: &'a str,
        from: u64,
        to: u64,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        self.inner.scan(scope, from, to)
    }

    fn scans<'a>(
        &'a self,
        scans: &'a [(&'a str, u64)],
    ) -> StoreFuture<'a, Result<Vec<ScopeRows>, StoreError>> {
        self.inner.scans(scans)
    }

    fn scan_ranges<'a>(
        &'a self,
        scope: &'a str,
        ranges: &'a [Range<u64>],
    ) -> StoreFuture<'a, Result<Vec<ScopeRows>, StoreError>> {
        self.inner.scan_ranges(scope, ranges)
    }

    fn load<'a>(
        &'a self,
        scope: &'a str,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        self.inner.load(scope)
    }

    fn append<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.append_compacting(
            scope,
            rows,
            Compaction {
                archived: &[],
                dropped: 0..0,
                superseded: &[],
            },
        )
    }

    fn append_compacting<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
        compaction: Compaction<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let ok = flagged();
        let mut removed = vec![compaction.dropped.clone()];
        removed.extend(compaction.superseded.iter().cloned());
        self.push(Op::Rows {
            scope: scope.to_owned(),
            rows: rows.to_vec(),
            archived: compaction.archived.to_vec(),
            removed,
            ok: Arc::clone(&ok),
        });
        noted(ok, self.inner.append_compacting(scope, rows, compaction))
    }

    fn extend<'a>(
        &'a self,
        scope: &'a str,
        extension: Extension<'a>,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        let ok = flagged();
        self.push(Op::Extend {
            scope: scope.to_owned(),
            cut: extension.cut,
            row: extension.row,
            seq: extension.seq,
            tail: extension.tail.to_owned(),
            ok: Arc::clone(&ok),
        });
        Some(noted(ok, self.inner.extend(scope, extension)?))
    }

    fn carry<'a>(
        &'a self,
        scope: &'a str,
        write: Write<'a>,
        rider: Rider<'a>,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        self.inner.carry(scope, write, rider)
    }

    fn checkpoint<'a>(
        &'a self,
        scope: &'a str,
    ) -> Option<StoreFuture<'a, Result<Option<StoredCheckpoint>, StoreError>>> {
        self.inner.checkpoint(scope)
    }

    fn save_checkpoint<'a>(
        &'a self,
        scope: &'a str,
        checkpoint: &'a StoredCheckpoint,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        self.push(Op::Checkpoint {
            bytes: checkpoint.body.len() + checkpoint.version.len(),
        });
        self.inner.save_checkpoint(scope, checkpoint)
    }
}

#[derive(Default, Clone)]
struct Tally {
    stored: f64,
    plain: u64,
    records: u64,
}

#[derive(Default)]
struct Turned {
    ops: u64,
    rows: u64,
    stored: u64,
    by: BTreeMap<String, Tally>,
    cats: BTreeMap<&'static str, Tally>,
    checkpoint: u64,
}

impl Turned {
    fn rewrite(&mut self, kind: &str, category: &'static str, bytes: f64) {
        self.by.entry(kind.to_owned()).or_default().stored += bytes;
        self.cats.entry(category).or_default().stored += bytes;
    }
}

fn first_key(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => map.keys().next().cloned(),
        _ => None,
    }
}

fn named(inner: &Value, field: &str, name: &str) -> String {
    let value = inner.get(field).cloned().unwrap_or(Value::Null);
    value
        .get(name)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| first_key(&value))
        .unwrap_or_default()
}

fn stored_kind(inner: &Value) -> String {
    let key = inner.get("key").and_then(Value::as_str).unwrap_or("");
    let head: String = key
        .split([':', '/'])
        .next()
        .unwrap_or("")
        .chars()
        .take(KEY_HEAD_CHARS)
        .collect();
    let value = inner.get("value").and_then(Value::as_str).unwrap_or("");
    let prefix: String = value
        .chars()
        .take(VALUE_PREFIX_CHARS)
        .map(|c| {
            if c.is_alphanumeric() || VALUE_PREFIX_KEPT.contains(c) {
                c
            } else {
                '.'
            }
        })
        .collect();
    let head = if head.len() > KEY_SESSION_CHARS {
        "session".to_owned()
    } else {
        head
    };
    let rest: String = key
        .split('\n')
        .nth(1)
        .map(|suffix| suffix.chars().take(KEY_SUFFIX_CHARS).collect())
        .unwrap_or_default();
    let slash = if rest.is_empty() { "" } else { "/" };
    format!("stored/{head}{slash}{rest}|{prefix}")
}

fn kind_of(line: &str) -> (String, Value) {
    let value: Value = serde_json::from_str(line).unwrap_or(Value::Null);
    let (variant, inner) = match &value {
        Value::Object(map) if map.len() == 1 => {
            let (name, inner) = map.iter().next().unwrap();
            (name.clone(), inner.clone())
        }
        Value::String(name) => (format!("str:{name}"), Value::Null),
        _ => ("other".to_owned(), value.clone()),
    };
    let sub = match variant.as_str() {
        "event" => format!("event/{}", named(&inner, "event", "type")),
        "stored" => stored_kind(&inner),
        "fact" => format!("fact/{}", named(&inner, "fact", "kind")),
        "status" => {
            let name = match inner.get("status") {
                Some(Value::String(name)) => name.clone(),
                Some(other) => first_key(other).unwrap_or_default(),
                None => String::new(),
            };
            format!("status/{name}")
        }
        other => other.to_owned(),
    };
    (sub, inner)
}

fn boundary(body: &str) -> bool {
    nanocode::turnlog::tagged_row(body).is_ok_and(|row| {
        row.chars()
            .next()
            .is_some_and(|tag| SNAPSHOT_TAGS.contains(&tag))
    })
}

fn decode(scope: &BTreeMap<u64, String>, from: u64) -> BTreeMap<u64, Vec<String>> {
    let mut start = from;
    for (seq, body) in scope.range(..=from).rev() {
        start = *seq;
        if !body.starts_with(CONTINUATION) && boundary(body) {
            break;
        }
    }
    let rows: Vec<(u64, String)> = scope
        .range(start..)
        .map(|(seq, body)| (*seq, body.clone()))
        .collect();
    let mut out = BTreeMap::new();
    match nanocode::turnlog::rows(&rows) {
        Ok(decoded) => {
            for row in decoded {
                let lines = row
                    .plain
                    .split('\n')
                    .filter(|line| !line.is_empty())
                    .map(str::to_owned)
                    .collect();
                out.insert(row.seq, lines);
            }
        }
        Err(error) => eprintln!("DECODE-ERROR from {start}: {error}"),
    }
    out
}

struct Options {
    turns: u64,
    rounds: u64,
    min: usize,
    max: usize,
    skip: usize,
    seed: u64,
    thinking: usize,
    input: usize,
    samples: bool,
    released: bool,
    opt_in: bool,
    gates: bool,
    external: bool,
    zstd: bool,
    compact: u64,
    seen: u64,
}

impl Options {
    fn parse(args: &[String]) -> Option<Self> {
        let flag = |name: &str| args.iter().any(|arg| arg == name);
        let number = |name: &str, default: u64| {
            args.iter()
                .find_map(|arg| arg.strip_prefix(name))
                .map_or(Some(default), |value| value.parse::<u64>().ok())
        };
        let size = |name: &str, default: u64| usize::try_from(number(name, default)?).ok();
        Some(Self {
            turns: number("--turns=", DEFAULT_TURNS)?,
            rounds: number("--rounds=", DEFAULT_ROUNDS)?,
            min: size("--min=", DEFAULT_MIN)?,
            max: size("--max=", DEFAULT_MAX)?,
            skip: size("--skip=", DEFAULT_SKIP)?,
            seed: number("--seed=", DEFAULT_SEED)?,
            thinking: size("--thinking=", 0)?,
            input: size("--input=", DEFAULT_INPUT)?,
            samples: flag("--samples"),
            released: flag("--released"),
            opt_in: flag("--opt-in"),
            gates: flag("--gates"),
            external: flag("--external"),
            zstd: flag("--zstd"),
            compact: number("--compact=", 0)?,
            seen: number("--seen=", 0)?,
        })
    }
}

fn configure(options: &Options) {
    memory::Heap::start();
    nanocode::claude::sim::release_formats(options.released);
    nanocode_turnlog::sim::release_segment_ends(options.released);
    nanocode_turnlog::sim::release_paged_root(options.released);
    if options.opt_in {
        for layout in nanocode_turnlog::Layout::ALL {
            match nanocode_turnlog::Formats::opt_in(layout) {
                Ok(()) => eprintln!("opted in {}", layout.name()),
                Err(error) => eprintln!("not opted in {}: {error}", layout.name()),
            }
        }
    }
}

fn model(options: &Options) -> Model {
    let built = Model::sized(
        &memory::BACKENDS[0],
        options.rounds,
        options.min,
        options.max,
        options.seed,
    );
    let built = if options.compact == 0 {
        built
    } else {
        built.compacting(options.compact)
    };
    if options.thinking == 0 {
        return built;
    }
    built.thinking_sized(
        (options.thinking, options.thinking + 1),
        SIGNATURE_BYTES,
        (options.input, options.input + 1),
    )
}

fn drive(
    options: &Options,
    host: &Arc<dyn LogHost>,
    ops: &Arc<Mutex<Vec<Op>>>,
    model: &Arc<Model>,
) -> Result<(), String> {
    let shape = Shape {
        turns: options.turns,
        snapshot_rows: super::REPORT_SNAPSHOT_ROWS,
        page: super::REPORT_PAGE_MESSAGES,
        compact: super::REPORT_COMPACT_TURNS,
    };
    let clock = Clock::new();
    let seed = options.seed;
    let turns = options.turns;
    crate::host::entered(seed, &clock, || {
        executed(seed, &clock, async {
            let log =
                nanocode::turnlog::thread_scope_sim::open(Arc::clone(host), THREAD, policy(shape))
                    .await
                    .map_err(|error| format!("open: {error}"))?;
            let runtime = super::claude(&log, model)?;
            let spawned = memory::claude_spawn(&runtime, true).await?;
            let agent = Agent {
                sink: log.sink(),
                log,
                runtime,
                agent: Some(spawned),
            };
            let mut rng = Rng::derive(seed, RNG_LABEL);
            for at in 0..turns {
                ops.lock().unwrap().push(Op::Turn(at));
                let request = format!("turn-{at}");
                let submission = nanocode::session_host::Submission {
                    request_id: request.clone(),
                    prompt: nanocode::backend::Prompt::new(words(&mut rng, &super::MESSAGE_BYTES)),
                    hand: None,
                    metadata: crate::threadscope::raw(&serde_json::json!({ "seq": at })),
                };
                match agent.log.submit(&submission).await {
                    Ok(nanocode::session_host::Submitted::Accepted { .. }) => {}
                    answer => return Err(format!("submit {answer:?}")),
                }
                match agent.log.start(&request).await {
                    Ok(Some(_)) => {}
                    answer => return Err(format!("start {answer:?}")),
                }
                model.begin(at);
                memory::prompt(agent.agent.as_ref().ok_or("no agent")?, at).await?;
                let result = serde_json::Map::from_iter([(
                    "text".to_owned(),
                    Value::String(format!("turn {at} done")),
                )]);
                match agent
                    .log
                    .finish(
                        &request,
                        nanocode::session_host::TurnState::Completed,
                        &result,
                    )
                    .await
                {
                    Ok(Some(_)) => {}
                    answer => return Err(format!("finish {answer:?}")),
                }
            }
            ops.lock().unwrap().push(Op::Turn(turns));
            memory::close(agent.agent).await;
            drop(agent.runtime.shutdown().await);
            drop(agent.sink);
            let mut store = agent.log.store();
            store
                .flush()
                .await
                .map_err(|error| format!("flush: {error}"))?;
            Ok(())
        })
    })
}

struct Replay {
    turns: u64,
    shadow: BTreeMap<String, BTreeMap<u64, String>>,
    per: Vec<Turned>,
    current: Option<usize>,
    seen: BTreeSet<String>,
    scopes: BTreeMap<String, u64>,
    samples: bool,
}

fn bytes(rows: &[(u64, String)]) -> u64 {
    rows.iter().map(|(_, body)| body.len() as u64).sum()
}

impl Replay {
    fn op(&mut self, op: Op) {
        match op {
            Op::Turn(at) => {
                self.current = (at < self.turns).then(|| {
                    self.per.push(Turned::default());
                    self.per.len() - 1
                });
            }
            Op::Checkpoint { bytes } => {
                if let Some(at) = self.current {
                    self.per[at].checkpoint += bytes as u64;
                }
            }
            Op::Rows {
                scope,
                rows,
                archived,
                removed,
                ok,
            } => {
                if ok.load(Ordering::SeqCst) {
                    self.rows(scope, &rows, &archived, &removed);
                }
            }
            Op::Extend {
                scope,
                cut,
                row,
                seq,
                tail,
                ok,
            } => {
                if ok.load(Ordering::SeqCst) {
                    self.extend(scope, cut, row, seq, &tail);
                }
            }
        }
    }

    fn rows(
        &mut self,
        scope: String,
        rows: &[(u64, String)],
        archived: &[(u64, String)],
        removed: &[Range<u64>],
    ) {
        *self.scopes.entry(scope.clone()).or_default() += bytes(rows);
        let map = self.shadow.entry(scope).or_default();
        let first = rows.first().map(|row| row.0);
        let before = first.map(|first| decode(map, first)).unwrap_or_default();
        for (seq, body) in rows.iter().chain(archived) {
            map.insert(*seq, body.clone());
        }
        for range in removed {
            for seq in range.clone() {
                map.remove(&seq);
            }
        }
        let archived_bytes = bytes(archived);
        let stored = bytes(rows) + archived_bytes;
        let Some(at) = self.current else {
            return;
        };
        let turned = &mut self.per[at];
        turned.ops += 1;
        turned.rows += (rows.len() + archived.len()) as u64;
        turned.stored += stored;
        if archived_bytes > 0 {
            turned.rewrite("archived-copy", ARCHIVED, archived_bytes as f64);
        }
        let Some(first) = first else {
            return;
        };
        let fresh_seqs: BTreeSet<u64> = rows.iter().map(|row| row.0).collect();
        let fresh: Vec<String> = decode(map, first)
            .into_iter()
            .filter(|(seq, _)| fresh_seqs.contains(seq) && !before.contains_key(seq))
            .flat_map(|(_, lines)| lines)
            .collect();
        let samples = self.samples;
        attribute(
            turned,
            &fresh,
            (stored - archived_bytes) as f64,
            &mut self.seen,
            samples,
        );
    }

    fn extend(&mut self, scope: String, cut: usize, row: u64, seq: u64, tail: &str) {
        let map = self.shadow.entry(scope.clone()).or_default();
        let before = decode(map, row);
        let Some(old) = map.remove(&row) else {
            eprintln!("extend of missing row {row}");
            return;
        };
        let kept = old.len() - cut;
        let body = format!("{}{tail}", &old[..kept]);
        let total = body.len() as u64;
        map.insert(seq, body);
        *self.scopes.entry(scope).or_default() += total;
        let old_lines = before.get(&row).map_or(0, Vec::len);
        let fresh: Vec<String> = decode(map, seq)
            .remove(&seq)
            .map(|lines| lines.into_iter().skip(old_lines).collect())
            .unwrap_or_default();
        let Some(at) = self.current else {
            return;
        };
        let turned = &mut self.per[at];
        turned.ops += 1;
        turned.rows += 1;
        turned.stored += total;
        turned.rewrite("rewrite-extend-prefix", EXTENDED, kept as f64);
        let samples = self.samples;
        attribute(turned, &fresh, tail.len() as f64, &mut self.seen, samples);
    }
}

fn sized(value: Option<&Value>) -> usize {
    value.map_or(0, |value| match value {
        Value::String(text) => text.len(),
        other => other.to_string().len(),
    })
}

fn path<'a>(value: Option<&'a Value>, fields: &[&str]) -> Option<&'a Value> {
    fields
        .iter()
        .try_fold(value?, |value, field| value.get(field))
}

fn bucket(kind: &str) -> &'static str {
    match kind {
        "fact/input" | "fact/model_out" | "fact/effect_result" | "admitted" => {
            "DERIV envelope/ids/usage"
        }
        "fact/decision" => "DERIV request (decision template)",
        kind if kind.starts_with("stored/b3|{\"family\"") => "DERIV snapshot (fold cache image)",
        kind if kind.starts_with("stored/b3|") => "BLOB stored/b3 content (tool output etc.)",
        kind if kind.starts_with("stored/session/b3:|={\"system") => {
            "DERIV request pool: system+tools"
        }
        kind if kind.starts_with("stored/session/b3:") => "DERIV request pool: other content",
        kind if kind.starts_with("stored/") => "DERIV stored other",
        "fact/intent" | "intended" | "call" => "DERIV intent",
        "part" | "responded" => "DERIV deltas/parts",
        kind if kind.starts_with("event/")
            || kind.starts_with("status/")
            || kind == "fact/marker" =>
        {
            "DERIV events/status"
        }
        "patched" | "checkpoint" | "folded" => "DERIV snapshot/patch/checkpoint",
        _ => "DERIV index/bookkeeping",
    }
}

fn split(kind: &str, inner: &Value, len: usize) -> Vec<(&'static str, usize)> {
    let mut parts: Vec<(&'static str, usize)> = Vec::new();
    let mut take = |name: &'static str, bytes: usize| {
        if bytes > 0 {
            parts.push((name, bytes));
        }
    };
    let fact = inner.get("fact");
    match kind {
        "fact/input" => take(
            MUST_USER,
            sized(path(fact, &["input", "value", "inline", "instruction"])),
        ),
        "fact/model_out" => {
            if let Some(Value::Array(blocks)) =
                path(fact, &["model_out", "response", "inline", "content"])
            {
                for block in blocks {
                    let bytes = block.to_string().len();
                    match block.get("type").and_then(Value::as_str).unwrap_or("") {
                        "thinking" | "redacted_thinking" => take(THINKING, bytes),
                        _ => take(MUST_MODEL, bytes),
                    }
                }
            }
        }
        "fact/effect_result" => take(
            TOOL_RESULT,
            sized(path(fact, &["effect_result", "output", "inline", "output"])),
        ),
        _ => {}
    }
    let used: usize = parts.iter().map(|(_, bytes)| *bytes).sum();
    if len > used {
        parts.push((bucket(kind), len - used));
    }
    parts
}

fn attribute(
    turned: &mut Turned,
    fresh: &[String],
    stored: f64,
    seen: &mut BTreeSet<String>,
    samples: bool,
) {
    let total: u64 = fresh.iter().map(|line| line.len() as u64).sum();
    for line in fresh {
        let (kind, inner) = kind_of(line);
        if samples && seen.insert(kind.clone()) {
            let cut: String = line.chars().take(SAMPLE_CHARS).collect();
            eprintln!("SAMPLE {kind} {} :: {cut}", line.len());
        }
        let share = if total > 0 {
            stored * line.len() as f64 / total as f64
        } else {
            0.0
        };
        let tally = turned.by.entry(kind.clone()).or_default();
        tally.plain += line.len() as u64;
        tally.records += 1;
        tally.stored += share;
        for (category, bytes) in split(&kind, &inner, line.len()) {
            let tally = turned.cats.entry(category).or_default();
            tally.plain += bytes as u64;
            tally.records += 1;
            tally.stored += share * bytes as f64 / line.len() as f64;
        }
    }
    if fresh.is_empty() && stored > 0.0 {
        turned.rewrite("undecoded", UNDECODED, stored);
    }
}

fn stored(tally: &Tally) -> f64 {
    tally.stored
}

fn plain(tally: &Tally) -> f64 {
    tally.plain as f64
}

fn records(tally: &Tally) -> f64 {
    tally.records as f64
}

struct Means<'a> {
    measured: Vec<&'a Turned>,
}

impl Means<'_> {
    fn of(&self, pick: impl Fn(&Turned) -> f64) -> f64 {
        let count = self.measured.len().max(1) as f64;
        self.measured.iter().map(|turned| pick(turned)).sum::<f64>() / count
    }

    fn category(&self, prefix: &str, pick: fn(&Tally) -> f64) -> f64 {
        self.of(|turned| {
            turned
                .cats
                .iter()
                .filter(|(name, _)| name.starts_with(prefix))
                .map(|(_, tally)| pick(tally))
                .sum()
        })
    }
}

fn report(options: &Options, replay: &Replay) {
    let means = Means {
        measured: replay.per.iter().skip(options.skip).collect(),
    };
    let total = means.of(|turned| turned.stored as f64);
    println!(
        "WRITESET turns={} rounds={} min={} max={} released={} measured_turns={}",
        options.turns,
        options.rounds,
        options.min,
        options.max,
        options.released,
        means.measured.len()
    );
    let kinds: BTreeSet<&String> = means
        .measured
        .iter()
        .flat_map(|turned| turned.by.keys())
        .collect();
    let mut rows: Vec<(&String, [f64; 3])> = kinds
        .into_iter()
        .map(|kind| {
            let of =
                |pick: fn(&Tally) -> f64| means.of(|turned| turned.by.get(kind).map_or(0.0, pick));
            (kind, [of(stored), of(plain), of(records)])
        })
        .collect();
    rows.sort_by(|a, b| b.1[0].total_cmp(&a.1[0]));
    for (kind, [stored, plain, records]) in rows {
        println!(
            "KIND {kind:<40} stored={stored:>10.0} plain={plain:>10.0} records={records:>6.2}"
        );
    }
    let names: BTreeSet<&'static str> = means
        .measured
        .iter()
        .flat_map(|turned| turned.cats.keys().copied())
        .collect();
    for name in names {
        let of =
            |pick: fn(&Tally) -> f64| means.of(|turned| turned.cats.get(name).map_or(0.0, pick));
        let bytes = of(stored);
        println!(
            "CAT {name:<44} stored={bytes:>10.0} ({:>5.1}%) plain={:>10.0}",
            PERCENT * bytes / total.max(1.0),
            of(plain)
        );
    }
    let by_turn: Vec<String> = replay
        .per
        .iter()
        .map(|turned| turned.stored.to_string())
        .collect();
    println!("stored_by_turn {}", by_turn.join(","));
    for (scope, bytes) in &replay.scopes {
        println!("SCOPE {scope} {bytes}");
    }
    let must = means.category(MUST_PREFIX, stored);
    let tool = means.category(TOOL_PREFIX, stored);
    println!(
        "RESULT mode=warm_writeset layout=current turns={} measured_turns={} per_turn store_ops={:.2} store_rows={:.2} store_written={total:.0} plain_bytes={:.0} must_bytes={:.0} tool_bytes={:.0} derivable_entries={:.2} derivable_bytes={:.0} rewrite_bytes={:.0} checkpoint_bytes={:.0} must_stored={must:.0} tool_stored={tool:.0} mws_removes={:.1}%..{:.1}%",
        options.turns,
        means.measured.len(),
        means.of(|turned| turned.ops as f64),
        means.of(|turned| turned.rows as f64),
        means.category("", plain),
        means.category(MUST_PREFIX, plain),
        means.category(TOOL_PREFIX, plain),
        means.category(DERIV_PREFIX, records),
        means.category(DERIV_PREFIX, stored),
        means.category(REWRITE_PREFIX, stored),
        means.of(|turned| turned.checkpoint as f64),
        PERCENT * (1.0 - (must + tool) / total.max(1.0)),
        PERCENT * (1.0 - must / total.max(1.0)),
    );
}

pub(super) fn main(args: &[String]) -> std::process::ExitCode {
    let Some(options) = Options::parse(args) else {
        println!("WRITESET bad arguments");
        return std::process::ExitCode::FAILURE;
    };
    configure(&options);
    if options.gates {
        let model = Arc::new(model(&options));
        return match drive_gates(&options, &model) {
            Ok(per) => {
                report_gates(&options, &per);
                std::process::ExitCode::SUCCESS
            }
            Err(error) => {
                println!("WRITESET failed: {error}");
                std::process::ExitCode::FAILURE
            }
        };
    }
    let ops = Arc::new(Mutex::new(Vec::new()));
    let host: Arc<dyn LogHost> = Arc::new(Dumping {
        inner: Arc::new(MemoryLog::new()),
        ops: Arc::clone(&ops),
    });
    let model = Arc::new(model(&options));
    if let Err(error) = drive(&options, &host, &ops, &model) {
        println!("WRITESET failed: {error}");
        return std::process::ExitCode::FAILURE;
    }
    let mut replay = Replay {
        turns: options.turns,
        shadow: BTreeMap::new(),
        per: Vec::new(),
        current: None,
        seen: BTreeSet::new(),
        scopes: BTreeMap::new(),
        samples: options.samples,
    };
    for op in std::mem::take(&mut *ops.lock().unwrap()) {
        replay.op(op);
    }
    report(&options, &replay);
    std::process::ExitCode::SUCCESS
}

struct SimEffects {
    effect: nanocode_turnlog::EffectClass,
}

impl nanocode_gates::Tools for SimEffects {
    fn effect(&self, _tool: &str) -> nanocode_turnlog::EffectClass {
        self.effect
    }
}

#[derive(Default)]
struct Collected {
    gates: Vec<(u64, Vec<u8>)>,
}

impl nanocode_gatelog::LiveSink for Collected {
    fn head(&mut self, _head: nanocode_gatelog::Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.gates.push((seq, record.to_vec()));
        Ok(())
    }
}

#[derive(Clone, Copy, Default)]
struct GateTurn {
    commits: u64,
    gate_bytes: u64,
    chunk_bytes: u64,
    template_bytes: u64,
    plain: u64,
    user: u64,
    harness: u64,
    model: u64,
    native: u64,
    thinking: u64,
    tool: u64,
    other: u64,
    entries: u64,
    heap: u64,
    stored_total: u64,
    micros: u64,
}

impl GateTurn {
    const fn stored(&self) -> u64 {
        self.gate_bytes + self.chunk_bytes
    }

    const fn runtime_heap(&self) -> u64 {
        self.heap.saturating_sub(self.stored_total)
    }

    const fn must(&self) -> u64 {
        self.user + self.harness + self.model + self.thinking + self.tool
    }

    fn entry(&mut self, entry: &nanocode_gatelog::Entry) {
        use nanocode_gatelog::{Block, Entry, InputClass};
        self.entries += 1;
        let payload = entry.payload_len() as u64;
        match entry {
            Entry::Input {
                class: InputClass::Harness,
                ..
            } => self.harness += payload,
            Entry::Input { .. } => self.user += payload,
            Entry::Output { blocks, .. } => {
                for block in blocks {
                    let bytes = block.payload_len() as u64;
                    match block {
                        Block::Text(_) | Block::ToolUse { .. } => self.model += bytes,
                        Block::Thinking { .. } | Block::Redacted(_) => self.thinking += bytes,
                        Block::Native(_) | Block::Retrieve(_) => self.native += bytes,
                    }
                }
            }
            Entry::Result { .. } => self.tool += payload,
            Entry::Template(_)
            | Entry::Value { .. }
            | Entry::Summary(_)
            | Entry::Seen(_)
            | Entry::Close(_)
            | Entry::Tools(_) => self.other += payload,
        }
    }
}

fn gate_policy(options: &Options) -> Result<nanocode_gates::Policy, String> {
    let codec = if options.zstd {
        nanocode_gatelog::Codec::Zstd {
            level: nanocode_gatelog::Level::new(nanocode_gatelog::LEVEL_MIN)
                .ok_or("the lowest zstd level is not a level")?,
            dictionary: nanocode_gatelog::Dictionary::NONE,
        }
    } else {
        nanocode_gatelog::Codec::Plain
    };
    Ok(nanocode_gates::Policy {
        codec,
        at_risk: nanocode_gatelog::AtRisk { max: None },
        seen: nanocode_gates::Window::Turns(match (options.seen, options.compact) {
            (0, 0) => options.turns,
            (0, compact) => compact,
            (seen, _) => seen,
        }),
        thinking: nanocode_gatelog::ThinkingRetention::Session,
    })
}

fn meter_into(
    turned: &mut GateTurn,
    before: nanocode_gatelog::Meter,
    after: nanocode_gatelog::Meter,
) {
    turned.commits += after.appends - before.appends;
    turned.gate_bytes += after.gate_bytes - before.gate_bytes;
    turned.chunk_bytes += after.chunk_bytes - before.chunk_bytes;
    turned.template_bytes += after.template_bytes - before.template_bytes;
}

fn drive_gates(options: &Options, model: &Arc<Model>) -> Result<Vec<GateTurn>, String> {
    let clock = Clock::new();
    let seed = options.seed;
    let turns = options.turns;
    let policy = gate_policy(options)?;
    let effect = if options.external {
        nanocode_turnlog::EffectClass::External
    } else {
        nanocode_turnlog::EffectClass::None
    };
    crate::host::entered(seed, &clock, || {
        executed(seed, &clock, async {
            let store = Arc::new(nanocode_gatelog::MemoryGates::new());
            let config = nanocode_gates::GateConfig {
                store: Arc::clone(&store) as nanocode_gates::SharedGates,
                policy,
                extract: Arc::new(nanocode::claude::durability::ClaudeExtract::new(vec![
                    memory::TOOL.to_owned(),
                ])),
                tools: Arc::new(SimEffects { effect }),
                workspace: None,
            };
            let facts = Arc::new(nanocode_gates::GateFacts::new(config));
            let log = facts.log(memory::SESSION);
            let session =
                nanocode::session_store(nanocode_gates::GateStateStore::new(Arc::clone(&facts)))
                    .map_err(|error| format!("session store: {error}"))?;
            let gate: Arc<dyn nanocode::turnlog::EffectGate> =
                Arc::new(nanocode_gates::GateEffects::new(Arc::clone(&log)));
            let runtime =
                memory::claude_runtime(model, Some(session), memory::gated_tools(Some(gate)))?;
            let spawned = memory::claude_spawn(&runtime, true).await?;
            let turn_log = nanocode_agent::GateLog::open(Arc::clone(&log), memory::SESSION)
                .await
                .map_err(|error| format!("open the gate log: {error}"))?;
            let mut per = vec![GateTurn::default(); usize::try_from(turns).unwrap_or(0)];
            for at in 0..turns {
                let before = store.meter();
                let started = std::time::Instant::now();
                let request = format!("memory-turn-{at}");
                let submission = nanocode::session_host::Submission {
                    request_id: request.clone(),
                    prompt: nanocode::backend::Prompt::new(format!("turn {at}: read the blobs")),
                    hand: None,
                    metadata: crate::threadscope::raw(&serde_json::json!({})),
                };
                match turn_log.submit(&submission).await {
                    Ok(nanocode::session_host::Submitted::Accepted { .. }) => {}
                    answer => return Err(format!("submit {answer:?}")),
                }
                match nanocode::session_host::TurnLog::start(&turn_log, &request).await {
                    Ok(Some(_)) => {}
                    answer => return Err(format!("start {answer:?}")),
                }
                model.begin(at);
                memory::prompt(&spawned, at).await?;
                match nanocode::session_host::TurnLog::finish(
                    &turn_log,
                    &request,
                    nanocode::session_host::TurnState::Completed,
                    &serde_json::Map::new(),
                )
                .await
                {
                    Ok(Some(_)) => {}
                    answer => return Err(format!("finish {answer:?}")),
                }
                let index = usize::try_from(at).map_err(|error| error.to_string())?;
                meter_into(&mut per[index], before, store.meter());
                per[index].micros = u64::try_from(started.elapsed().as_micros())
                    .map_err(|error| error.to_string())?;
                per[index].heap = memory::Heap::count().live as u64;
                let stored = store.meter();
                per[index].stored_total =
                    stored.gate_bytes + stored.chunk_bytes + stored.template_bytes;
            }
            memory::close(Some(spawned)).await;
            drop(runtime.shutdown().await);
            let mut collected = Collected::default();
            nanocode_gatelog::GateStore::live(
                &*store,
                &nanocode_gatelog::Session::new(memory::SESSION),
                &mut collected,
            )
            .await
            .map_err(|error| format!("read the gates: {error}"))?;
            let key = nanocode_gatelog::session_key(memory::SESSION);
            for (seq, record) in &collected.gates {
                let decoded = nanocode_gatelog::decode(key, record)
                    .map_err(|error| format!("decode gate {seq}: {error}"))?;
                let Some(turned) = usize::try_from(decoded.header.turn)
                    .ok()
                    .and_then(|turn| per.get_mut(turn))
                else {
                    continue;
                };
                turned.plain += nanocode_gatelog::entries_body(&decoded.entries).len() as u64;
                for entry in &decoded.entries {
                    turned.entry(entry);
                }
            }
            Ok(per)
        })
    })
}

fn report_gates(options: &Options, per: &[GateTurn]) {
    let measured: Vec<&GateTurn> = per.iter().skip(options.skip).collect();
    let count = measured.len().max(1) as f64;
    let mean = |pick: fn(&GateTurn) -> u64| {
        measured
            .iter()
            .map(|turned| pick(turned) as f64)
            .sum::<f64>()
            / count
    };
    let max = |pick: fn(&GateTurn) -> u64| {
        measured
            .iter()
            .map(|turned| pick(turned))
            .max()
            .unwrap_or(0)
    };
    let by_turn: Vec<String> = per
        .iter()
        .map(|turned| turned.stored().to_string())
        .collect();
    println!("stored_by_turn {}", by_turn.join(","));
    let quarters: Vec<&[&GateTurn]> = measured
        .chunks(measured.len().div_ceil(QUARTERS).max(1))
        .collect();
    let window = |pick: fn(&GateTurn) -> u64| {
        quarters
            .iter()
            .map(|quarter| {
                let sum: u64 = quarter.iter().map(|turned| pick(turned)).sum();
                format!("{:.0}", sum as f64 / quarter.len().max(1) as f64)
            })
            .collect::<Vec<_>>()
            .join("/")
    };
    let ends = |pick: fn(&GateTurn) -> u64| {
        quarters
            .iter()
            .filter_map(|quarter| quarter.last())
            .map(|turned| pick(turned).to_string())
            .collect::<Vec<_>>()
            .join("/")
    };
    println!(
        "FLAT mode=warm_writeset layout=gates compact={} seen={} turns={} quarters store_written={} micros={} heap_live={} heap_runtime={}",
        options.compact,
        options.seen,
        options.turns,
        window(GateTurn::stored),
        window(|turned| turned.micros),
        ends(|turned| turned.heap),
        ends(GateTurn::runtime_heap),
    );
    let heap = memory::Heap::count();
    println!(
        "MEMORY mode=warm_writeset layout=gates compact={} seen={} turns={} heap_live={} heap_runtime={} heap_peak={} micros_per_turn={:.0}",
        options.compact,
        options.seen,
        options.turns,
        measured.last().map_or(0, |turned| turned.heap),
        measured.last().map_or(0, |turned| turned.runtime_heap()),
        heap.peak,
        mean(|turned| turned.micros),
    );
    println!(
        "RESULT mode=warm_writeset layout=gates effect={} codec={} turns={} measured_turns={} per_turn commits={:.2} commits_max={} store_written={:.0} store_written_max={} gate_bytes={:.0} chunk_bytes={:.0} template_bytes={:.0} plain_bytes={:.0} must_bytes={:.0} user_bytes={:.0} harness_bytes={:.0} model_bytes={:.0} thinking_bytes={:.0} tool_bytes={:.0} native_bytes={:.0} other_bytes={:.0} entries={:.2} envelope_bytes={:.0}",
        if options.external { "external" } else { "none" },
        if options.zstd { "zstd1" } else { "plain" },
        options.turns,
        measured.len(),
        mean(|turned| turned.commits),
        max(|turned| turned.commits),
        mean(GateTurn::stored),
        max(GateTurn::stored),
        mean(|turned| turned.gate_bytes),
        mean(|turned| turned.chunk_bytes),
        mean(|turned| turned.template_bytes),
        mean(|turned| turned.plain),
        mean(GateTurn::must),
        mean(|turned| turned.user),
        mean(|turned| turned.harness),
        mean(|turned| turned.model),
        mean(|turned| turned.thinking),
        mean(|turned| turned.tool),
        mean(|turned| turned.native),
        mean(|turned| turned.other),
        mean(|turned| turned.entries),
        mean(|turned| turned
            .gate_bytes
            .saturating_sub(turned.must() + turned.native + turned.other)),
    );
}
