use std::{
    io::{BufRead as _, BufReader},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
};

use nanocode_durability_core::{Sql, SqlAccess, SqlStatement};
use nanocode_gatelog::{
    AtRisk, Block, Codec, GateStore, InputClass, Outcome, Session as GateKey, SqlGates,
    ThinkingRetention, hash,
};
use nanocode_gates::{GateSession, Policy, Window};
use nanocode_store_sqlite::{Sqlite, Synchronous, sim as sqlite_sim};
use nanocode_sync::block_on;

use super::{Invariant, Run, workload::Workload};
use crate::rng::Rng;

mod child;
mod host;

pub use child::main as child_main;
use host::Kill;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    OrderedAcknowledged,
    WalDiscarded,
    ReplyBeforeGate,
    RedispatchOnResume,
    EntryRewritten,
    FinishedRerun,
    LargePages,
    OrderedSynced,
    CacheUnbounded,
    ExclusiveLocking,
}

pub const ALL: [Mutation; 10] = [
    Mutation::OrderedAcknowledged,
    Mutation::WalDiscarded,
    Mutation::ReplyBeforeGate,
    Mutation::RedispatchOnResume,
    Mutation::EntryRewritten,
    Mutation::FinishedRerun,
    Mutation::LargePages,
    Mutation::OrderedSynced,
    Mutation::CacheUnbounded,
    Mutation::ExclusiveLocking,
];

pub const COVERAGE: &[&str] = &[
    "native_claude",
    "native_codex",
    "native_mixed",
    "native_full",
    "native_normal",
    "native_kill_sql_before",
    "native_kill_sql_after",
    "native_kill_sql_torn",
    "native_kill_model",
    "native_kill_dispatched",
    "native_kill_effected",
    "native_kill_finished",
    "native_tear_applied",
    "native_reopened",
    "native_unprompted_respawned",
    "native_steer_kept",
    "native_resubmitted",
    "native_steered",
    "native_terminal_resubmitted",
    "native_probed",
    "native_n1_budget",
    "native_concurrent_reader",
    "native_at_risk_defaults",
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::OrderedAcknowledged => "native_ordered_acknowledged",
            Self::WalDiscarded => "native_wal_discarded",
            Self::ReplyBeforeGate => "native_reply_before_gate",
            Self::RedispatchOnResume => "native_redispatch_on_resume",
            Self::EntryRewritten => "native_entry_rewritten",
            Self::FinishedRerun => "native_finished_rerun",
            Self::LargePages => "native_large_pages",
            Self::OrderedSynced => "native_ordered_synced",
            Self::CacheUnbounded => "native_cache_unbounded",
            Self::ExclusiveLocking => "native_exclusive_locking",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        ALL.into_iter().find(|mutation| mutation.name() == name)
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::OrderedAcknowledged
            | Self::WalDiscarded
            | Self::ReplyBeforeGate
            | Self::EntryRewritten => Invariant::D1,
            Self::RedispatchOnResume => Invariant::D3,
            Self::FinishedRerun => Invariant::D2,
            Self::LargePages
            | Self::OrderedSynced
            | Self::CacheUnbounded
            | Self::ExclusiveLocking => Invariant::D6,
        }
    }

    fn install(self) {
        let gates = match self {
            Self::ReplyBeforeGate => nanocode_gates::sim::Mutation::ReplyBeforeGate,
            Self::RedispatchOnResume => nanocode_gates::sim::Mutation::RedispatchOnResume,
            _ => nanocode_gates::sim::Mutation::None,
        };
        nanocode_gates::sim::mutate(gates);
        let gatelog = match self {
            Self::EntryRewritten => nanocode_gatelog::sim::Mutation::EntryRewritten,
            _ => nanocode_gatelog::sim::Mutation::None,
        };
        nanocode_gatelog::sim::mutate(gatelog);
        nanocode_agent::backend::sim::mutate(match self {
            Self::FinishedRerun => nanocode_agent::backend::sim::Mutation::FinishedRerun,
            _ => nanocode_agent::backend::sim::Mutation::None,
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    Claude,
    Codex,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sync {
    Full,
    Normal,
}

pub struct TurnShape {
    pub rounds: u64,
    pub steer: bool,
}

pub struct SessionShape {
    pub backend: Backend,
    pub turns: Vec<TurnShape>,
}

pub struct Plan {
    pub sync: Sync,
    pub zstd: bool,
    pub sessions: Vec<SessionShape>,
}

const SESSIONS_MAX: u64 = 3;
const TURNS_MIN: u64 = 2;
const TURNS_MAX: u64 = 4;
const ROUNDS_MAX: u64 = 2;
const KILLS_MAX: u64 = 3;
const POINT_SPAN: u64 = 48;
const EPOCHS_MAX: u64 = 12;
const GARBLE_ODDS: u64 = 2;
const CHILD_FLAG: &str = "--write-set-native-child";

impl Plan {
    pub fn draw(seed: u64) -> Self {
        let mut rng = Rng::derive(seed, "write_set_native_plan");
        let sync = if rng.below(2) == 0 {
            Sync::Full
        } else {
            Sync::Normal
        };
        let zstd = rng.below(2) == 0;
        let sessions = (0..=rng.below(SESSIONS_MAX))
            .map(|_| SessionShape {
                backend: if rng.below(2) == 0 {
                    Backend::Claude
                } else {
                    Backend::Codex
                },
                turns: (0..TURNS_MIN + rng.below(TURNS_MAX - TURNS_MIN + 1))
                    .map(|_| {
                        let rounds = rng.below(ROUNDS_MAX + 1);
                        TurnShape {
                            rounds,
                            steer: rounds > 0 && rng.below(2) == 0,
                        }
                    })
                    .collect(),
            })
            .collect();
        Self {
            sync,
            zstd,
            sessions,
        }
    }
}

pub fn prompt_text(session: usize, turn: usize) -> String {
    format!("NATIVEPROMPT-s{session}-t{turn}-END")
}

pub fn steer_text(session: usize, turn: usize) -> String {
    format!("NATIVESTEER-s{session}-t{turn}-END")
}

pub fn reply_text(tag: &str) -> String {
    format!("NATIVEANSWER-{tag}-END")
}

enum Ended {
    Done,
    Killed { point: String, low: u64, high: u64 },
    Failed(String),
}

fn invariant(name: &str) -> Option<Invariant> {
    Invariant::ALL
        .into_iter()
        .find(|invariant| invariant.name() == name)
}

fn epoch(
    run: &mut Run,
    dir: &Path,
    epoch: u64,
    probe: bool,
    at: Option<(u64, Kill)>,
    mutation: Option<Mutation>,
) -> Ended {
    let executable = match std::env::current_exe() {
        Ok(executable) => executable,
        Err(error) => return Ended::Failed(format!("the simulator's executable: {error}")),
    };
    let (point, kill) = at.map_or_else(
        || ("-".to_owned(), "-".to_owned()),
        |(point, kill)| (point.to_string(), kill.name().to_owned()),
    );
    let spawned = Command::new(executable)
        .arg(CHILD_FLAG)
        .arg(dir)
        .arg(run.seed.to_string())
        .arg(epoch.to_string())
        .arg(if probe { "probe" } else { "work" })
        .arg(point)
        .arg(kill)
        .arg(mutation.map_or("none", Mutation::name))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn();
    let mut child = match spawned {
        Ok(child) => child,
        Err(error) => return Ended::Failed(format!("spawn the native child: {error}")),
    };
    let Some(stdout) = child.stdout.take() else {
        return Ended::Failed("the native child has no stdout".to_owned());
    };
    let mut ended = None;
    for line in BufReader::new(stdout).lines() {
        let Ok(line) = line else { break };
        let Some(rest) = line.strip_prefix("NATIVE ") else {
            continue;
        };
        let (word, rest) = rest.split_once(' ').unwrap_or((rest, ""));
        match word {
            "checked" => {
                run.checked(Invariant::D1);
                run.checked(Invariant::D2);
                run.checked(Invariant::D3);
            }
            "cover" => {
                if let Some(point) = COVERAGE.iter().find(|point| **point == rest) {
                    run.cover(point);
                }
            }
            "wrong" => {
                let (name, message) = rest.split_once(' ').unwrap_or((rest, ""));
                let invariant = invariant(name).unwrap_or(Invariant::D1);
                run.fail(invariant, format!("epoch {epoch}: {message}"));
            }
            "points" => {
                if let Ok(points) = rest.parse::<u64>() {
                    run.count("native_points", points);
                }
            }
            "kill" => {
                let words: Vec<&str> = rest.split(' ').collect();
                let number = |at: usize| {
                    words
                        .get(at)
                        .and_then(|word| word.parse().ok())
                        .unwrap_or(0)
                };
                ended = Some(Ended::Killed {
                    point: words.first().copied().unwrap_or_default().to_owned(),
                    low: number(1),
                    high: number(2),
                });
                let _ = child.kill();
                break;
            }
            "done" => ended = Some(Ended::Done),
            "error" | "stuck" => ended = Some(Ended::Failed(format!("{word} {rest}"))),
            _ => {}
        }
    }
    let status = child.wait();
    match (ended, status) {
        (Some(ended), _) => ended,
        (None, status) => Ended::Failed(format!(
            "the native child exited without a verdict: {status:?}"
        )),
    }
}

fn tear(rng: &mut Rng, db: &Path, low: u64, high: u64) -> Result<bool, String> {
    if low >= high {
        return Ok(false);
    }
    let wal = host::wal_path(db);
    let kept = low + rng.below(high - low + 1);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&wal)
        .map_err(|error| format!("open the WAL: {error}"))?;
    file.set_len(kept)
        .map_err(|error| format!("truncate the WAL: {error}"))?;
    if kept > low && rng.below(GARBLE_ODDS) == 0 {
        let at = low + rng.below(kept - low);
        let mut bytes = std::fs::read(&wal).map_err(|error| format!("read the WAL: {error}"))?;
        let index = usize::try_from(at).map_err(|error| error.to_string())?;
        if let Some(byte) = bytes.get_mut(index) {
            *byte ^= 0xff;
        }
        std::fs::write(&wal, bytes).map_err(|error| format!("garble the WAL: {error}"))?;
    }
    drop(file);
    let _ = std::fs::remove_file(host::shm_path(db));
    Ok(true)
}

fn workdir(seed: u64) -> PathBuf {
    std::env::temp_dir().join(format!("nanocode-sim-native-{}-{seed}", std::process::id()))
}

const N1_PAGE_SIZE: i64 = 512;
const N1_CACHE_SIZE: i64 = -256;
const N1_MMAP_SIZE: i64 = 0;
const N1_DISK_MAX: u64 = 5632;
const N1_SYNCED_WRITES_MAX: u64 = 1;
const N1_GATE_ROWS_MAX: i64 = 1;

fn pragma_int(sqlite: &Sqlite, sql: &'static str) -> Result<i64, String> {
    let query = [SqlStatement {
        sql,
        params: Vec::new(),
    }];
    let rows = block_on(sqlite.run(SqlAccess::Read, "n1_pragma", &query))
        .map_err(|error| format!("{sql}: {error}"))?;
    let cell = rows
        .first()
        .and_then(|rows| rows.first())
        .and_then(|row| row.first())
        .and_then(Option::as_deref)
        .ok_or_else(|| format!("{sql}: no value"))?;
    cell.parse::<i64>()
        .map_err(|error| format!("{sql} ({cell}): {error}"))
}

fn pragma_text(sqlite: &Sqlite, sql: &'static str) -> Result<String, String> {
    let query = [SqlStatement {
        sql,
        params: Vec::new(),
    }];
    let rows = block_on(sqlite.run(SqlAccess::Read, "n1_pragma_text", &query))
        .map_err(|error| format!("{sql}: {error}"))?;
    rows.first()
        .and_then(|rows| rows.first())
        .and_then(|row| row.first())
        .and_then(Option::as_deref)
        .map(str::to_owned)
        .ok_or_else(|| format!("{sql}: no value"))
}

fn check_n1_budget(run: &mut Run, dir: &Path, mutation: Option<Mutation>) {
    let n1_dir = dir.join("n1-budget");
    let _ = std::fs::remove_dir_all(&n1_dir);
    if let Err(error) = std::fs::create_dir_all(&n1_dir) {
        run.fail(Invariant::D6, format!("create {}: {error}", n1_dir.display()));
        return;
    }
    let sim_mutation = match mutation {
        Some(Mutation::LargePages) => sqlite_sim::Mutation::LargePages,
        Some(Mutation::OrderedSynced) => sqlite_sim::Mutation::OrderedSynced,
        Some(Mutation::CacheUnbounded) => sqlite_sim::Mutation::CacheUnbounded,
        Some(Mutation::ExclusiveLocking) => sqlite_sim::Mutation::ExclusiveLocking,
        _ => sqlite_sim::Mutation::None,
    };
    sqlite_sim::mutate(sim_mutation);
    sqlite_sim::reset_synced_writes();
    let db = n1_dir.join("n1.sqlite");
    let outcome: Result<(), String> = (|| {
        let host = Arc::new(
            Sqlite::open(&db, Synchronous::Full).map_err(|error| format!("open n1: {error}"))?,
        );
        let gates = Arc::new(
            block_on(SqlGates::sole(Arc::clone(&host)))
                .map_err(|error| format!("sole n1: {error}"))?,
        );
        let key = GateKey::new("n1-budget-session");
        let policy = Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(4),
            thinking: ThinkingRetention::Session,
        };
        let mut session = block_on(GateSession::open(
            Arc::clone(&gates) as Arc<dyn GateStore>,
            key.clone(),
            policy,
        ))
        .map_err(|error| format!("open session: {error}"))?;
        let template = b"n1 template";
        let mut id = [0u8; nanocode_gatelog::ID_BYTES];
        id[0] = 1;
        session
            .input(InputClass::Prompt, id, b"n1 prompt")
            .map_err(|error| format!("input: {error}"))?;
        block_on(session.template(hash(template), template))
            .map_err(|error| format!("template: {error}"))?;
        block_on(session.output(0, vec![Block::Text("n1 answer".to_owned())], 0, true))
            .map_err(|error| format!("output: {error}"))?;
        block_on(session.reply(Outcome::Completed)).map_err(|error| format!("reply: {error}"))?;
        session
            .published()
            .map_err(|error| format!("published: {error}"))?;
        block_on(gates.put_snapshot(&key, b"n1-snap"))
            .map_err(|error| format!("snapshot: {error}"))?;
        let synced = sqlite_sim::synced_writes();
        let mut id2 = [0u8; nanocode_gatelog::ID_BYTES];
        id2[0] = 2;
        session
            .input(InputClass::Prompt, id2, b"n2 prompt")
            .map_err(|error| format!("input 2: {error}"))?;
        block_on(session.output(0, vec![Block::Text("n2 answer".to_owned())], 0, true))
            .map_err(|error| format!("output 2: {error}"))?;
        let before_gate = pragma_int(&host, "SELECT total_changes()")?;
        block_on(session.reply(Outcome::Completed)).map_err(|error| format!("reply 2: {error}"))?;
        let after_gate = pragma_int(&host, "SELECT total_changes()")?;
        session
            .published()
            .map_err(|error| format!("published 2: {error}"))?;
        let page_size = pragma_int(&host, "PRAGMA page_size")?;
        let cache_size = pragma_int(&host, "PRAGMA cache_size")?;
        let mmap_size = pragma_int(&host, "PRAGMA mmap_size")?;
        let locking_mode = pragma_text(&host, "PRAGMA locking_mode")?;
        let mut dumped = Vec::new();
        let stats = block_on(nanocode_agent_host::dump_jsonl(
            &nanocode_agent_host::DumpOptions {
                db: db.clone(),
                session: Some("n1-budget-session".to_owned()),
            },
            &mut dumped,
        ))
        .map_err(|error| format!("concurrent reader dump_jsonl: {error}"))?;
        block_on(host.close()).map_err(|error| format!("close n1: {error}"))?;
        run.checked(Invariant::D6);
        if !locking_mode.eq_ignore_ascii_case("normal") {
            run.fail(
                Invariant::D6,
                format!("SQLite locking_mode is {locking_mode}, expected normal"),
            );
        }
        if stats.gates < 2 || stats.entries < 4 {
            run.fail(
                Invariant::D6,
                format!(
                    "concurrent reader saw {} gates and {} entries, expected >=2 and >=4",
                    stats.gates, stats.entries
                ),
            );
        }
        let dumped_text = String::from_utf8(dumped)
            .map_err(|error| format!("dump_jsonl utf8: {error}"))?;
        if !dumped_text.contains("n1 prompt") || !dumped_text.contains("n2 answer") {
            run.fail(
                Invariant::D6,
                "concurrent reader dump_jsonl output missed committed turn content".to_owned(),
            );
        }
        run.cover("native_concurrent_reader");
        if page_size != N1_PAGE_SIZE {
            run.fail(
                Invariant::D6,
                format!("N=1 SQLite page_size is {page_size}, expected {N1_PAGE_SIZE}"),
            );
        }
        if cache_size != N1_CACHE_SIZE {
            run.fail(
                Invariant::D6,
                format!("N=1 SQLite cache_size is {cache_size}, expected {N1_CACHE_SIZE}"),
            );
        }
        if mmap_size != N1_MMAP_SIZE {
            run.fail(
                Invariant::D6,
                format!("N=1 SQLite mmap_size is {mmap_size}, expected {N1_MMAP_SIZE}"),
            );
        }
        let gate_rows = after_gate - before_gate;
        if gate_rows != N1_GATE_ROWS_MAX {
            run.fail(
                Invariant::D6,
                format!("N=1 sole gate append wrote {gate_rows} rows, expected {N1_GATE_ROWS_MAX}"),
            );
        }
        if synced > N1_SYNCED_WRITES_MAX {
            run.fail(
                Invariant::D6,
                format!(
                    "N=1 strict session issued {synced} durable-synced writes, expected <= {N1_SYNCED_WRITES_MAX}"
                ),
            );
        }
        if host::wal_path(&db).exists() || host::shm_path(&db).exists() {
            run.fail(
                Invariant::D6,
                "N=1 SQLite left -wal or -shm files on disk after close".to_owned(),
            );
        }
        let disk = std::fs::metadata(&db)
            .map(|meta| meta.len())
            .map_err(|error| format!("stat n1: {error}"))?;
        if disk > N1_DISK_MAX {
            run.fail(
                Invariant::D6,
                format!("N=1 SQLite disk size is {disk} bytes, exceeding {N1_DISK_MAX}"),
            );
        }
        run.cover("native_n1_budget");
        Ok(())
    })();
    sqlite_sim::mutate(sqlite_sim::Mutation::None);
    if let Err(error) = outcome {
        run.fail(Invariant::D6, error);
    }
    let _ = std::fs::remove_dir_all(&n1_dir);
}

fn check_at_risk_defaults(run: &mut Run, dir: &Path) {
    let ar_dir = dir.join("at-risk-defaults");
    let _ = std::fs::remove_dir_all(&ar_dir);
    if let Err(error) = std::fs::create_dir_all(&ar_dir) {
        run.fail(Invariant::D6, format!("create {}: {error}", ar_dir.display()));
        return;
    }
    let db = ar_dir.join("at-risk.sqlite");
    let outcome: Result<(), String> = (|| {
        let host = Arc::new(
            Sqlite::open(&db, Synchronous::Full).map_err(|error| format!("open ar: {error}"))?,
        );
        let gates = Arc::new(
            block_on(SqlGates::sole(Arc::clone(&host)))
                .map_err(|error| format!("sole ar: {error}"))?,
        );
        let single_key = GateKey::new("ar-single");
        let standard = Policy {
            codec: Codec::Plain,
            at_risk: AtRisk::default(),
            seen: Window::Turns(4),
            thinking: ThinkingRetention::Session,
        };
        let mut single = block_on(GateSession::open(
            Arc::clone(&gates) as Arc<dyn GateStore>,
            single_key,
            standard,
        ))
        .map_err(|error| format!("open single: {error}"))?;
        let mut id = [0u8; nanocode_gatelog::ID_BYTES];
        id[0] = 1;
        single
            .input(InputClass::Prompt, id, b"single prompt")
            .map_err(|error| format!("single input: {error}"))?;
        let r1 = block_on(single.output(0, vec![Block::Text("r1".to_owned())], 100, false))
            .map_err(|error| format!("single r1: {error}"))?;
        let r2 = block_on(single.output(1, vec![Block::Text("r2".to_owned())], 100, false))
            .map_err(|error| format!("single r2: {error}"))?;
        if r1.is_some() || r2.is_some() {
            return Err("single-round turn flushed an AtRisk gate prematurely".to_owned());
        }
        let head = block_on(single.reply(Outcome::Completed))
            .map_err(|error| format!("single reply: {error}"))?;
        single
            .published()
            .map_err(|error| format!("single published: {error}"))?;
        if head.head.last != 1 {
            return Err(format!(
                "single-round turn wrote {} gates instead of 1",
                head.head.last
            ));
        }
        let loop_key = GateKey::new("ar-loop");
        let mut looped = block_on(GateSession::open(
            Arc::clone(&gates) as Arc<dyn GateStore>,
            loop_key.clone(),
            standard,
        ))
        .map_err(|error| format!("open loop: {error}"))?;
        id[0] = 2;
        looped
            .input(InputClass::Prompt, id, b"read-only chain")
            .map_err(|error| format!("loop input: {error}"))?;
        let mut checkpoints = 0_u64;
        for round in 0..5_u64 {
            let committed = block_on(looped.output(
                round,
                vec![Block::Text(format!("round-{round}"))],
                100,
                false,
            ))
            .map_err(|error| format!("loop round {round}: {error}"))?;
            if committed.is_some() {
                checkpoints += 1;
            }
        }
        if checkpoints != 1 {
            return Err(format!(
                "5-round read-only chain wrote {checkpoints} AtRisk checkpoints, expected 1"
            ));
        }
        drop(looped);
        let tip = block_on(gates.tip(&loop_key))
            .map_err(|error| format!("tip loop: {error}"))?
            .ok_or_else(|| "crashed read-only loop had no durable tip".to_owned())?;
        if tip.head.last != 1 {
            return Err(format!(
                "crashed read-only loop recovered {} gates, expected 1 durable AtRisk checkpoint",
                tip.head.last
            ));
        }
        let reopened = block_on(GateSession::open(
            Arc::clone(&gates) as Arc<dyn GateStore>,
            loop_key,
            standard,
        ))
        .map_err(|error| format!("reopen loop: {error}"))?;
        drop(reopened);
        let disabled_key = GateKey::new("ar-disabled");
        let mut disabled = block_on(GateSession::open(
            Arc::clone(&gates) as Arc<dyn GateStore>,
            disabled_key,
            Policy {
                at_risk: AtRisk::DISABLED,
                ..standard
            },
        ))
        .map_err(|error| format!("open disabled: {error}"))?;
        id[0] = 3;
        disabled
            .input(InputClass::Prompt, id, b"disabled prompt")
            .map_err(|error| format!("disabled input: {error}"))?;
        for round in 0..6_u64 {
            let committed = block_on(disabled.output(
                round,
                vec![Block::Text(format!("d-{round}"))],
                nanocode_gatelog::DEFAULT_AT_RISK_TOKENS + 1,
                false,
            ))
            .map_err(|error| format!("disabled round {round}: {error}"))?;
            if committed.is_some() {
                return Err("AtRisk::DISABLED unexpectedly flushed an AtRisk gate".to_owned());
            }
        }
        block_on(host.close()).map_err(|error| format!("close ar: {error}"))?;
        run.cover("native_at_risk_defaults");
        Ok(())
    })();
    if let Err(error) = outcome {
        run.fail(Invariant::D6, error);
    }
    let _ = std::fs::remove_dir_all(&ar_dir);
}

pub fn drive(run: &mut Run, _workload: &Workload) {
    let mutation = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::Native(*mutation)));
    let plan = Plan::draw(run.seed);
    run.cover(match plan.sync {
        Sync::Full => "native_full",
        Sync::Normal => "native_normal",
    });
    let claude = plan
        .sessions
        .iter()
        .any(|session| session.backend == Backend::Claude);
    let codex = plan
        .sessions
        .iter()
        .any(|session| session.backend == Backend::Codex);
    if claude {
        run.cover("native_claude");
    }
    if codex {
        run.cover("native_codex");
    }
    if claude && codex {
        run.cover("native_mixed");
    }
    let dir = workdir(run.seed);
    let _ = std::fs::remove_dir_all(&dir);
    if let Err(error) = std::fs::create_dir_all(&dir) {
        run.fail(Invariant::D1, format!("create {}: {error}", dir.display()));
        return;
    }
    check_n1_budget(run, &dir, mutation);
    if matches!(
        mutation,
        Some(
            Mutation::LargePages
                | Mutation::OrderedSynced
                | Mutation::CacheUnbounded
                | Mutation::ExclusiveLocking
        )
    ) {
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }
    check_at_risk_defaults(run, &dir);
    let db = dir.join(child::DB);
    let mut rng = Rng::derive(run.seed, "write_set_native_kills");
    let kills = 1 + rng.below(KILLS_MAX);
    let mut number = 0;
    let finished = loop {
        if number >= EPOCHS_MAX {
            break Err(format!(
                "the sessions did not finish in {EPOCHS_MAX} epochs"
            ));
        }
        let at = (number < kills).then(|| {
            let kill = Kill::ALL[rng.pick(Kill::ALL.len())];
            let kill = match (kill, plan.sync) {
                (Kill::Torn, Sync::Normal) => Kill::After,
                (kill, _) => kill,
            };
            (rng.below(POINT_SPAN), kill)
        });
        let ended = epoch(run, &dir, number, false, at, mutation);
        number += 1;
        match ended {
            Ended::Done => break Ok(()),
            Ended::Failed(error) => break Err(error),
            Ended::Killed { point, low, high } => {
                run.count("native_kills", 1);
                let kill = at.map_or(Kill::Before, |(_, kill)| kill);
                let name = match (point.as_str(), kill) {
                    ("sql", Kill::Before) => "native_kill_sql_before",
                    ("sql", Kill::After) => "native_kill_sql_after",
                    ("sql", Kill::Torn) => "native_kill_sql_torn",
                    ("model", _) => "native_kill_model",
                    ("dispatched", _) => "native_kill_dispatched",
                    ("effected", _) => "native_kill_effected",
                    _ => "native_kill_finished",
                };
                run.cover(name);
                if kill == Kill::Torn {
                    match tear(&mut rng, &db, low, high) {
                        Ok(true) => run.cover("native_tear_applied"),
                        Ok(false) => {}
                        Err(error) => break Err(error),
                    }
                }
            }
        }
    };
    match finished {
        Ok(()) => match epoch(run, &dir, number, true, None, mutation) {
            Ended::Done => run.cover("native_probed"),
            Ended::Killed { .. } => run.fail(Invariant::D1, "the probe was killed".to_owned()),
            Ended::Failed(error) => run.fail(Invariant::D1, format!("probe: {error}")),
        },
        Err(error) => run.fail(Invariant::D1, error),
    }
    let ledger = child::Ledger::read(&dir);
    run.checked(Invariant::D3);
    for (call, (_, times)) in &ledger.dispatched {
        if *times > 1 {
            run.fail(
                Invariant::D3,
                format!("effect {call} was dispatched {times} times"),
            );
        }
    }
    run.mix(&[u8::from(plan.sync == Sync::Full)]);
    let _ = std::fs::remove_dir_all(&dir);
}
