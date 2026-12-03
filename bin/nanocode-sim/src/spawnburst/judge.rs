use std::collections::{BTreeMap, BTreeSet};

use nanocode::durability::EncodedPayload;
use nanocode_subagents::AgentStartReport;
use serde_json::{Value, json};

use super::{SpawnBurstStats, facts::Replayed};

const HELD: &str = "stayed held";
const QUEUED: &str = "queued";
const FENCED: &str = "fenced";
const CAPACITY: &str = "at most";

pub(super) const INVARIANTS: [&str; 10] = [
    "started_or_queued",
    "parent_survives",
    "no_duplicate_children",
    "no_held_wait",
    "writer_cliff",
    "fenced_during_work",
    "children_report",
    "resume_bounded",
    "new_scope_no_replay",
    "restored_child_no_turns",
];

#[derive(Clone, Debug)]
pub(super) enum Answer {
    Started(String),
    Queued(String),
    Refused(String),
    Held(String),
    Fenced(String),
    Failed(String),
    ParentStore(String),
    Replayed(Value),
    Interrupted,
}

impl Answer {
    pub(super) fn of(started: Result<AgentStartReport, String>) -> Self {
        match started {
            Ok(report) => Self::Started(report.agent_id.to_string()),
            Err(error) if error.contains(HELD) => Self::Held(error),
            Err(error) if error.contains(QUEUED) => Self::Queued(error),
            Err(error) if error.contains(FENCED) => Self::Fenced(error),
            Err(error) if error.contains(CAPACITY) => Self::Refused(error),
            Err(error) => Self::Failed(error),
        }
    }

    pub(super) fn parent(error: &nanocode::durability::Error) -> Self {
        match error {
            nanocode::durability::Error::Store(
                queued @ nanocode::durability::StoreError::Queued { .. },
            ) => Self::Queued(queued.to_string()),
            other => Self::ParentStore(other.to_string()),
        }
    }

    pub(super) fn completed(completed: nanocode::durability::Result<()>, answer: Self) -> Self {
        match completed {
            Ok(()) => answer,
            Err(error) => Self::parent(&error),
        }
    }

    pub(super) fn failed(error: String) -> Self {
        Self::of(Err(error))
    }

    pub(super) fn replayed(output: &EncodedPayload) -> Self {
        output.decode::<Value>().map_or_else(
            |error| Self::Failed(format!("a replayed spawn did not decode: {error}")),
            Self::Replayed,
        )
    }

    pub(super) fn output(&self) -> Value {
        match self {
            Self::Started(id) => json!({"started": id}),
            Self::Queued(answer) => json!({"queued": answer}),
            Self::Refused(answer) => json!({"refused": answer}),
            Self::Held(error)
            | Self::Fenced(error)
            | Self::Failed(error)
            | Self::ParentStore(error) => {
                json!({"failed": error})
            }
            Self::Replayed(value) => value.clone(),
            Self::Interrupted => json!({"interrupted": true}),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Verdict {
    answers: Vec<BTreeMap<u64, Answer>>,
    parent: Vec<String>,
    listed: Option<Result<Vec<(String, String)>, String>>,
    replays: Vec<Replayed>,
    finished: bool,
    stuck: bool,
    crashes: u64,
    exhausted: Option<u64>,
    restored: Option<String>,
    late: Option<Late>,
}

#[derive(Debug)]
pub(super) struct Late {
    pub(super) history_facts: u64,
    pub(super) scans: u64,
    pub(super) bytes: u64,
    pub(super) opened: Result<(), String>,
}

impl Verdict {
    pub(super) fn parent_failed(&mut self, error: String) {
        self.parent.push(error);
    }

    pub(super) const fn finished(&mut self) {
        self.finished = true;
    }

    pub(super) fn answered(&mut self, answers: BTreeMap<u64, Answer>) {
        self.finished = true;
        self.answers.push(answers);
    }

    pub(super) fn listed(&mut self, listed: Result<Vec<(String, String)>, String>) {
        self.listed = Some(listed);
    }

    pub(super) fn late(&mut self, late: Late) {
        self.late = Some(late);
    }

    pub(super) fn replayed(&mut self, replays: Vec<Replayed>) {
        self.replays.extend(replays);
    }

    pub(super) const fn stuck(&mut self) {
        self.stuck = true;
    }

    pub(super) const fn crashed(&mut self) {
        self.crashes += 1;
    }

    pub(super) fn restored(&mut self, wrong: Option<String>) {
        self.restored = wrong;
    }

    pub(super) const fn resumes_exhausted(&mut self, attempts: u64) {
        self.exhausted = Some(attempts);
    }

    pub(super) fn stats(&self, spawns: u64) -> SpawnBurstStats {
        let mut stats = SpawnBurstStats {
            seeds: 1,
            spawns,
            crashes: self.crashes,
            ..SpawnBurstStats::default()
        };
        for replay in &self.replays {
            stats.replays += 1;
            stats.replay_scans += replay.scans;
            stats.replay_held_ms_max = stats.replay_held_ms_max.max(replay.held_ms);
        }
        for answer in self.answers.iter().flat_map(BTreeMap::values) {
            match answer {
                Answer::Started(_) => stats.started += 1,
                Answer::Queued(_) => stats.queued += 1,
                Answer::Refused(_) => stats.refused += 1,
                Answer::Held(_) => stats.held += 1,
                Answer::Replayed(_) => stats.replayed += 1,
                Answer::Interrupted => stats.interrupted += 1,
                _ => stats.failed += 1,
            }
        }
        stats
    }

    fn last(&self) -> Option<&BTreeMap<u64, Answer>> {
        self.answers.last()
    }

    fn started_or_queued(&self) -> Option<String> {
        let answers = self.last()?;
        answers.iter().find_map(|(index, answer)| match answer {
            Answer::Started(_)
            | Answer::Queued(_)
            | Answer::Refused(_)
            | Answer::Replayed(_)
            | Answer::Interrupted => None,
            other => Some(format!(
                "spawn {index} of {} answered {other:?}, neither started nor a typed queue answer",
                answers.len()
            )),
        })
    }

    fn parent_survives(&self) -> Option<String> {
        self.parent
            .first()
            .map(|error| format!("the parent turn failed: {error}"))
    }

    fn no_held_wait(&self) -> Option<String> {
        self.answers
            .iter()
            .flat_map(BTreeMap::iter)
            .find_map(|(index, answer)| match answer {
                Answer::Held(error) => Some(format!(
                    "spawn {index} waited for the writer and was refused: {error}"
                )),
                _ => None,
            })
    }

    fn writer_cliff(&self) -> Option<String> {
        let answers = self.last()?;
        let held = answers
            .values()
            .filter(|answer| matches!(answer, Answer::Held(_)))
            .count();
        (held > 0).then(|| {
            format!(
                "{held} of {} concurrent spawns timed out behind the parent's one writer",
                answers.len()
            )
        })
    }

    fn fenced_during_work(&self) -> Option<String> {
        self.answers
            .iter()
            .flat_map(BTreeMap::iter)
            .find_map(|(index, answer)| match answer {
                Answer::Fenced(error) => Some(format!(
                    "spawn {index} answered a fence during concurrent work: {error}"
                )),
                _ => None,
            })
            .or_else(|| {
                self.parent
                    .iter()
                    .find(|error| error.contains(FENCED))
                    .map(|error| format!("the parent was fenced during concurrent work: {error}"))
            })
    }

    fn no_duplicate_children(&self) -> Option<String> {
        let Some(Ok(listed)) = &self.listed else {
            return None;
        };
        let mut tasks = BTreeSet::new();
        for (_, task) in listed {
            if !tasks.insert(task.clone()) {
                return Some(format!("two children run task {task:?}"));
            }
        }
        None
    }

    fn new_scope_no_replay(&self) -> Option<String> {
        let late = self.late.as_ref().filter(|late| late.scans > 0)?;
        Some(format!(
            "a child spawned after {} history facts scanned {} segments ({} bytes) of the parent's log to open and commit its first fact (opened: {:?})",
            late.history_facts, late.scans, late.bytes, late.opened
        ))
    }

    fn children_report(&self) -> Option<String> {
        if self.stuck {
            return Some("every task waits and no timer is set: a child never started or reported and its parent waits for it".to_owned());
        }
        match &self.listed {
            Some(Err(error)) => Some(format!("the parent could not list its children: {error}")),
            _ => None,
        }
    }

    fn resume_bounded(&self) -> Option<String> {
        let attempts = self.exhausted?;
        Some(format!(
            "the parent turn crashed its host {attempts} times, each resume running the crashing work again, with no report"
        ))
    }

    pub(super) fn wrong(&self, only: Option<&str>) -> Option<String> {
        INVARIANTS
            .iter()
            .filter(|name| only.is_none_or(|only| only == **name))
            .find_map(|name| {
                let found = match *name {
                    "started_or_queued" => self.started_or_queued(),
                    "parent_survives" => self.parent_survives(),
                    "no_duplicate_children" => self.no_duplicate_children(),
                    "no_held_wait" => self.no_held_wait(),
                    "writer_cliff" => self.writer_cliff(),
                    "fenced_during_work" => self.fenced_during_work(),
                    "children_report" => self.children_report(),
                    "resume_bounded" => self.resume_bounded(),
                    "new_scope_no_replay" => self.new_scope_no_replay(),
                    "restored_child_no_turns" => self.restored.clone(),
                    _ => None,
                };
                found.map(|message| format!("{name}: {message}"))
            })
    }
}
