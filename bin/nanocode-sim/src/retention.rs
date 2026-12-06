use std::{ops::Range, process::ExitCode, sync::Arc};

use nanocode_durability_core::{
    BlobRef, Decision, Digest, Fact, Input, InputKind, Marker, Outcome as FactOutcome, Snapshot,
    StoreError, TurnStatus, VALUE_INLINE_BYTES, Value, Values,
};
use nanocode_sync::FutureExt;
use nanocode_turnlog::{
    BLOB_PAGE_ROWS, LogHost, MemoryLog, Phase, Point, RETIRED_KEY, RETIRED_PAGE_PREFIX,
    RETIRED_PAGES_KEY, RETIRED_RUN_KEY, Record, SCAN_END, TurnLog, Writing, cache_key,
    sim::{self as log_sim, Mutation as Rule},
};
use serde_json::{json, value::RawValue};

use crate::rng::{FNV_OFFSET, Rng, fnv};

const SCOPE: &str = "retention";
const TURNS: u64 = 6_400;
const WARMUP: u64 = TURNS / 16;
const WARMUP_EVERY: u64 = 64;
const CHECK_EVERY: u64 = 512;
const ROWS_SLACK: u64 = 2;
const RETAIN: Range<u64> = 1..5;
const SNAPSHOT_ROWS: Range<u64> = 32..65;
const STATES: [&str; 2] = ["s0", "s1"];
const SHARED_EVERY: u64 = 32;
const BIG_EVERY: u64 = 4;
const REOPEN_PPM: u64 = 2_000;
const FAMILY: &str = "sim-retention";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionMutation {
    None,
    RetiredInline,
    RunsUnmerged,
    MergeDrops,
    BlobsUnpaged,
    ColdArchiveIndexed,
    RetiredPrintsIgnored,
}

impl RetentionMutation {
    const ALL: [Self; 7] = [
        Self::None,
        Self::RetiredInline,
        Self::RunsUnmerged,
        Self::MergeDrops,
        Self::BlobsUnpaged,
        Self::ColdArchiveIndexed,
        Self::RetiredPrintsIgnored,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|mutation| mutation.name() == name)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::RetiredInline => "paged_root_retired_inline",
            Self::RunsUnmerged => "paged_root_runs_unmerged",
            Self::MergeDrops => "paged_root_merge_drops",
            Self::BlobsUnpaged => "paged_blobs_unpaged",
            Self::ColdArchiveIndexed => "cold_archive_indexed",
            Self::RetiredPrintsIgnored => "retired_prints_ignored",
        }
    }

    pub fn names() -> String {
        Self::ALL[1..]
            .iter()
            .map(|mutation| mutation.name())
            .collect::<Vec<_>>()
            .join("|")
    }

    const fn rule(self) -> Rule {
        match self {
            Self::None => Rule::None,
            Self::RetiredInline => Rule::RetiredInline,
            Self::RunsUnmerged => Rule::RetiredRunsUnmerged,
            Self::MergeDrops => Rule::RetiredMergeDrops,
            Self::BlobsUnpaged => Rule::BlobsUnpaged,
            Self::ColdArchiveIndexed => Rule::ColdArchiveIndexed,
            Self::RetiredPrintsIgnored => Rule::RetiredPrintsIgnored,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RetentionStats {
    pub seeds: u64,
    pub turns: u64,
    pub checks: u64,
    pub reopens: u64,
    pub blobs: u64,
    pub rows_peak: u64,
    pub rows_end: u64,
    pub bytes_warm: u64,
    pub bytes_end: u64,
    pub retired_end: u64,
    pub fetches_early: u64,
    pub fetches_late: u64,
}

impl RetentionStats {
    pub const fn add(&mut self, other: &Self) {
        self.seeds += other.seeds;
        self.turns += other.turns;
        self.checks += other.checks;
        self.reopens += other.reopens;
        self.blobs += other.blobs;
        self.rows_peak = if other.rows_peak > self.rows_peak {
            other.rows_peak
        } else {
            self.rows_peak
        };
        self.rows_end += other.rows_end;
        self.bytes_warm += other.bytes_warm;
        self.bytes_end += other.bytes_end;
        self.retired_end += other.retired_end;
        self.fetches_early += other.fetches_early;
        self.fetches_late += other.fetches_late;
    }
}

struct Outcome {
    digest: u64,
    stats: RetentionStats,
    wrong: Option<String>,
}

fn ready<T>(future: impl Future<Output = T>) -> T {
    future
        .now_or_never()
        .expect("the simulated turn log host answers every call at once")
}

fn raw(value: &serde_json::Value) -> Box<RawValue> {
    serde_json::value::to_raw_value(value).expect("a JSON value encodes")
}

fn fact(
    writing: &mut Writing,
    state: Option<&str>,
    fact: &Fact<Box<RawValue>, Box<RawValue>>,
) -> Result<u64, StoreError> {
    writing
        .append_owned(state, fact)
        .map_err(|error| StoreError::NotCommitted(error.to_string()))
}

fn event(writing: &mut Writing, turn: &str, body: Box<RawValue>) -> Result<u64, StoreError> {
    let seq = writing.next_event();
    writing.push(Record::Event {
        at: seq,
        event: body,
        seq,
        turn: Some(turn.to_owned()),
    })?;
    Ok(seq)
}

fn open(host: &Arc<dyn LogHost>, retain: usize, rows: usize) -> Result<TurnLog, String> {
    ready(nanocode_turnlog::sim::open(Arc::clone(host), SCOPE))
        .map(|log| log.retain_finished(Some(retain)).snapshot_rows(Some(rows)))
        .map_err(|error| format!("open: {error}"))
}

struct Turn {
    id: String,
    prompt: Box<RawValue>,
    shared: Option<Box<RawValue>>,
    step: u64,
}

fn admit(log: &TurnLog, turn: &Turn) -> Result<(), String> {
    let id = turn.id.clone();
    let prompt = turn.prompt.clone();
    let shared = turn.shared.clone();
    let step = turn.step;
    ready(log.write(move |writing| {
        Box::pin(async move {
            if let Some(retired) = writing.retired(&id).await? {
                return Err(StoreError::NotCommitted(format!(
                    "new turn {id} is already retired as {retired:?}"
                )));
            }
            let first = writing.next_event();
            fact(
                writing,
                None,
                &Fact::Input(Input {
                    turn: id.clone(),
                    kind: InputKind::Prompt,
                    value: prompt,
                    metadata: raw(&json!({})),
                    hand: None,
                    first: Some(first),
                    session_id: None,
                    item_id: None,
                }),
            )?;
            writing.push(Record::Event {
                at: first,
                event: raw(&json!({ "type": "queued", "request_id": id })),
                seq: first,
                turn: Some(id.clone()),
            })?;
            progress(writing, &id, shared.as_deref(), step)?;
            writing.commit(Point::Admission).await
        })
    }))
    .map(|_| ())
    .map_err(|error| format!("admit {}: {error}", turn.id))
}

fn progress(
    writing: &mut Writing,
    id: &str,
    shared: Option<&RawValue>,
    step: u64,
) -> Result<(), StoreError> {
    fact(
        writing,
        None,
        &Fact::Marker(Marker::Status {
            turn: id.to_owned(),
            status: TurnStatus::Running,
        }),
    )?;
    event(
        writing,
        id,
        raw(&json!({ "type": "running", "request_id": id })),
    )?;
    for state in STATES {
        fact(
            writing,
            Some(state),
            &Fact::Decision(Decision::Host {
                key: "step".to_owned(),
                value: raw(&json!(step)),
            }),
        )?;
        if let Some(shared) = shared {
            fact(
                writing,
                Some(state),
                &Fact::Decision(Decision::Host {
                    key: "shared".to_owned(),
                    value: shared.to_owned(),
                }),
            )?;
        }
    }
    Ok(())
}

fn finish(log: &TurnLog, turn: &Turn) -> Result<(), String> {
    let id = turn.id.clone();
    ready(log.write(move |writing| {
        Box::pin(async move {
            let result = raw(&json!({ "type": "result", "request_id": id }));
            let last = event(writing, &id, result.clone())?;
            fact(
                writing,
                None,
                &Fact::Marker(Marker::Status {
                    turn: id.clone(),
                    status: TurnStatus::Finished {
                        last,
                        outcome: FactOutcome::Completed,
                        result,
                        cost_usd: None,
                    },
                }),
            )?;
            let seq = writing.fold().next_fact() - 1;
            for state in STATES {
                let cached = Snapshot {
                    family: FAMILY.to_owned(),
                    format: 1,
                    seq,
                    applied: seq,
                    values: Values::default(),
                    state: raw(&json!({ "through": seq })),
                    packed: None,
                };
                writing.push(Record::Host {
                    key: cache_key(state),
                    value: serde_json::value::to_raw_value(&cached)
                        .map_err(|error| StoreError::Backend(error.to_string()))?,
                })?;
            }
            writing.commit(Point::Finish).await?;
            writing.retire_finished();
            Ok::<_, StoreError>(())
        })
    }))
    .map_err(|error| format!("finish {}: {error}", turn.id))
}

struct Stored {
    rows: u64,
    bytes: u64,
    retired: u64,
    head: u64,
    filter: u64,
    resident: u64,
    blobs: u64,
}

fn stored(host: &Arc<dyn LogHost>) -> Result<Stored, String> {
    let rows = ready(host.scan(SCOPE, 0, SCAN_END)).map_err(|error| format!("scan: {error}"))?;
    let bytes = rows.iter().map(|(_, body)| body.len() as u64).sum::<u64>();
    let decoded = nanocode_turnlog::rows(&rows).map_err(|error| format!("decode: {error}"))?;
    let mut retired = 0;
    let mut head = 0;
    let mut filter = 0;
    let mut resident = 0;
    let mut blobs = 0;
    for row in &decoded {
        let records = row.records().map_err(|error| format!("decode: {error}"))?;
        if row.snapshot {
            filter = records
                .iter()
                .map(|record| match record {
                    Record::Host { key, value } if key == RETIRED_PAGES_KEY => {
                        value.get().len() as u64
                    }
                    _ => 0,
                })
                .sum();
            resident = records
                .iter()
                .map(|record| match record {
                    Record::Host { key, value } if key == RETIRED_KEY => value.get().len() as u64,
                    _ => 0,
                })
                .sum();
            head = row.plain.len() as u64 - filter - resident;
            blobs = records
                .iter()
                .map(|record| match record {
                    Record::Folded { values, .. } => values.len() as u64,
                    _ => 0,
                })
                .sum();
        }
        for record in records {
            match record {
                Record::Host { key, value } if key == RETIRED_KEY => {
                    retired += value.get().len() as u64;
                }
                Record::Stored { key, value } if key.starts_with(RETIRED_PAGE_PREFIX) => {
                    retired += (key.len() + value.len()) as u64;
                }
                Record::Host { key, value } if key == RETIRED_RUN_KEY => {
                    retired += value.get().len() as u64;
                }
                _ => {}
            }
        }
    }
    Ok(Stored {
        rows: rows.len() as u64,
        bytes,
        retired,
        head,
        filter,
        resident,
        blobs,
    })
}

fn facts(log: &TurnLog, after: u64) -> Result<Vec<BlobRef>, StoreError> {
    ready(log.facts_from(after, Vec::new(), |kept, _, _, fact| {
        let named: Result<_, std::convert::Infallible> = fact.try_map(
            |value| {
                if let Value::Blob(blob) = value {
                    kept.push(*blob);
                }
                Ok(())
            },
            |_| Ok(()),
        );
        let Ok(_) = named;
    }))
}

fn check(log: &TurnLog, finished: &[String], stats: &mut RetentionStats) -> Result<(), String> {
    stats.checks += 1;
    let ids = finished.to_vec();
    let lost = ready(log.read_retired(move |fold| {
        ids.iter()
            .filter(|id| {
                let kept = fold
                    .turn(id)
                    .is_some_and(|turn| matches!(turn.phase, Phase::Finished { .. }));
                let retired = fold
                    .retired(id)
                    .is_some_and(|retired| retired.outcome == nanocode_turnlog::Outcome::Completed);
                !kept && !retired
            })
            .cloned()
            .collect::<Vec<_>>()
    }))
    .map_err(|error| format!("read the retired turns: {error}"))?;
    if let Some(id) = lost.first() {
        return Err(format!(
            "finished turn {id} is neither kept nor retired, so a redelivered request would run again ({} such turns)",
            lost.len()
        ));
    }
    let named = facts(log, 0).map_err(|error| format!("facts: {error}"))?;
    let digests = ready(log.read(move |fold| {
        named
            .iter()
            .filter_map(|blob| fold.values().digest(*blob).copied())
            .collect::<Vec<Digest>>()
    }));
    stats.blobs += digests.len() as u64;
    let found = ready(log.blobs(&digests))
        .map_err(|error| format!("a blob a retained fact names: {error}"))?;
    if let Some(missing) = digests.iter().find(|digest| !found.contains_key(*digest)) {
        return Err(format!(
            "blob {} that a retained fact names is gone",
            missing.key()
        ));
    }
    Ok(())
}

fn run(seed: u64, stats: &mut RetentionStats, digest: &mut u64) -> Result<(), String> {
    let mut rng = Rng::derive(seed, SCOPE);
    let retain = usize::try_from(rng.range(RETAIN.start, RETAIN.end)).expect("a turn count fits");
    let rows = usize::try_from(rng.range(SNAPSHOT_ROWS.start, SNAPSHOT_ROWS.end))
        .expect("a row count fits");
    let memory: Arc<dyn LogHost> = Arc::new(MemoryLog::new());
    let mut log = open(&memory, retain, rows)?;
    let shared_text = format!("shared {seed} {}", "x".repeat(VALUE_INLINE_BYTES));
    let shared_value = raw(&json!(shared_text));
    let mut finished = Vec::new();
    let mut bytes_warm = 0_u64;
    for step in 0..TURNS {
        let id = format!("t{step}");
        let prompt = if step % BIG_EVERY == 0 {
            raw(&json!(format!(
                "big {step} {}",
                "y".repeat(VALUE_INLINE_BYTES)
            )))
        } else {
            raw(&json!(format!("prompt {step}")))
        };
        let turn = Turn {
            id: id.clone(),
            prompt,
            shared: (step % SHARED_EVERY == 0).then(|| shared_value.clone()),
            step,
        };
        let fetches = log_sim::fetches();
        admit(&log, &turn)?;
        finish(&log, &turn)?;
        let fetched = log_sim::fetches() - fetches;
        if (WARMUP..2 * WARMUP).contains(&step) {
            stats.fetches_early += fetched;
        } else if step >= TURNS - WARMUP {
            stats.fetches_late += fetched;
        }
        finished.push(id);
        stats.turns += 1;
        if rng.chance(REOPEN_PPM) {
            drop(log);
            log = open(&memory, retain, rows)?;
            stats.reopens += 1;
        }
        if step
            % if step <= WARMUP {
                WARMUP_EVERY
            } else {
                CHECK_EVERY
            }
            != 0
        {
            continue;
        }
        check(&log, &finished, stats)?;
        let now = stored(&memory)?;
        *digest = fnv(*digest, &now.rows.to_le_bytes());
        *digest = fnv(*digest, &now.bytes.to_le_bytes());
        stats.rows_peak = stats.rows_peak.max(now.rows);
        let (runs, retired) = ready(log.read(|fold| (fold.retired_pages(), fold.retired_turns())));
        if step <= WARMUP {
            bytes_warm = now.bytes;
        } else if now.resident > ROWS_SLACK * now.head {
            return Err(format!(
                "after {step} turns the newest head carries {} bytes of retired turns, more than {ROWS_SLACK} x the {} bytes of everything else in it besides its {} byte retired page filters, with retention {retain}",
                now.resident, now.head, now.filter
            ));
        } else if now.blobs > BLOB_PAGE_ROWS as u64 {
            return Err(format!(
                "after {step} turns the newest head carries {} blobs of the log's index, more than the {BLOB_PAGE_ROWS} a blob page seals, with retention {retain}",
                now.blobs
            ));
        } else if runs > 1 + retired.max(1).ilog2() as usize {
            return Err(format!(
                "after {step} turns the head lists {runs} retired runs ({} bytes) for {retired} retired turns, more than 1 + log2 of them, with retention {retain}",
                now.filter
            ));
        }
    }
    let (runs, leaves) =
        ready(log.read(|fold| (fold.retired_pages() as u64, fold.retired_leaves())));
    let allowed = ROWS_SLACK * (runs + leaves);
    if stats.fetches_late > allowed {
        return Err(format!(
            "the last {WARMUP} turns read {} row ranges from the host, more than {ROWS_SLACK} x the {runs} retired runs and their {leaves} leaves: a turn reads again rows it could know",
            stats.fetches_late
        ));
    }
    check(&log, &finished, stats)?;
    let interned: Vec<_> = ready(log.read(|fold| fold.values().iter().copied().collect()));
    drop(log);
    let reopened = open(&memory, retain, rows)?;
    let read: Vec<_> = ready(reopened.read(|fold| fold.values().iter().copied().collect()));
    if read != interned {
        return Err(format!(
            "a reopen reads {} blobs, but the writer interned {}",
            read.len(),
            interned.len()
        ));
    }
    check(&reopened, &finished, stats)?;
    let end = stored(&memory)?;
    stats.rows_end = end.rows;
    stats.bytes_warm = bytes_warm;
    stats.bytes_end = end.bytes;
    stats.retired_end = end.retired;
    Ok(())
}

fn simulate(seed: u64, mutation: RetentionMutation) -> Outcome {
    log_sim::release_paged_root(true);
    log_sim::release_paged_blobs(true);
    log_sim::mutate(mutation.rule());
    let mut stats = RetentionStats {
        seeds: 1,
        ..RetentionStats::default()
    };
    let mut digest = FNV_OFFSET;
    let wrong = run(seed, &mut stats, &mut digest).err();
    log_sim::mutate(Rule::None);
    log_sim::release_paged_blobs(false);
    log_sim::release_paged_root(false);
    Outcome {
        digest,
        stats,
        wrong,
    }
}

pub fn judge(
    seed: u64,
    mutation: RetentionMutation,
    twice: bool,
    verbose: bool,
    totals: &mut RetentionStats,
) -> Option<String> {
    let first = simulate(seed, mutation);
    totals.add(&first.stats);
    if verbose {
        println!(
            "seed {seed} digest {:016x} {:?} bytes/turn warm={} end={}",
            first.digest,
            first.stats,
            first.stats.bytes_warm / WARMUP.max(1),
            first.stats.bytes_end / TURNS
        );
    }
    if first.wrong.is_some() || !twice {
        return first.wrong;
    }
    let second = simulate(seed, mutation);
    (second.digest != first.digest || second.wrong.is_some()).then(|| {
        format!(
            "nondeterminism: trace digest {:016x} then {:016x}",
            first.digest, second.digest
        )
    })
}

pub fn replay(seed: u64, mutation: RetentionMutation) -> String {
    let mut command = format!("nanocode-sim --scenario retention --seed {seed}");
    if mutation != RetentionMutation::None {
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
    mutation: RetentionMutation,
    totals: &RetentionStats,
) -> ExitCode {
    println!(
        "RESULT seeds={}..{} scenario=retention mutation={} passed={passed} failed={failed} twice={twice} stats={totals:?}",
        seeds.start,
        seeds.end,
        mutation.name()
    );
    match mutation {
        RetentionMutation::None if failed == 0 => ExitCode::SUCCESS,
        RetentionMutation::None => ExitCode::FAILURE,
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
