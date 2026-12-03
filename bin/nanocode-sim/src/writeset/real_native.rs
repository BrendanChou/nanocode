use std::{
    io::{BufRead as _, BufReader},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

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
}

pub const ALL: [Mutation; 5] = [
    Mutation::OrderedAcknowledged,
    Mutation::WalDiscarded,
    Mutation::ReplyBeforeGate,
    Mutation::RedispatchOnResume,
    Mutation::EntryRewritten,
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
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::OrderedAcknowledged => "native_ordered_acknowledged",
            Self::WalDiscarded => "native_wal_discarded",
            Self::ReplyBeforeGate => "native_reply_before_gate",
            Self::RedispatchOnResume => "native_redispatch_on_resume",
            Self::EntryRewritten => "native_entry_rewritten",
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
