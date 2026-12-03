use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use nanocode_digest::xxh64;
use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_gatelog::{
    self as gatelog, Accepted, AtRisk, Block, Call, ChunkKey, ChunkSink, ClientId, Codec, Effect,
    Encoded, Entry, FileGates, Folder, GateError, GateMeta, GateStore, HASH_BYTES, Hash, Head,
    InputClass, Kind, LiveContext, LiveEntry, LiveSink, Medium, Opened, Outcome, Session, Status,
    ThinkingRetention, Tip,
};
use nanocode_gates::{Batch, GateSession, GatesError, Policy, Recovery, Window};
use nanocode_sync::{Slot, block_on};

use super::{Invariant, Run, workload::Workload};
use crate::rng::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    TornTrusted,
    AckBeforeSync,
    RotationSkipped,
    RecordsShared,
    SnapshotRefused,
}

pub const ALL: [Mutation; 5] = [
    Mutation::TornTrusted,
    Mutation::AckBeforeSync,
    Mutation::RotationSkipped,
    Mutation::RecordsShared,
    Mutation::SnapshotRefused,
];

pub const COVERAGE: &[&str] = &[
    "file_fresh",
    "file_chunked",
    "file_compacted",
    "file_rotated",
    "file_rotation_spoiled",
    "file_torn_truncated",
    "file_power_dropped",
    "file_power_torn",
    "file_power_reordered",
    "file_power_sized",
    "file_power_kept",
    "file_process_crash",
    "file_unsynced_at_crash",
    "file_strike_write",
    "file_strike_truncate",
    "file_strike_sync",
    "file_strike_create",
    "file_strike_replace",
    "file_strike_folder_sync",
    "file_renamed_unsynced",
    "file_died",
    "file_refused",
    "file_uncertain",
    "file_uncertain_kept",
    "file_store_lost",
    "file_open_failed",
    "file_fenced",
    "file_fenced_stopped",
    "file_rival_refused",
    "file_rival_records",
    "file_rival_snapshot",
    "file_read_only_open",
    "file_reopened",
    "file_reconciled",
    "file_resumed_same",
    "file_closed_trimmed",
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        self.crate_mutation().name()
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::TornTrusted | Self::AckBeforeSync => Invariant::D10,
            Self::RotationSkipped => Invariant::D8,
            Self::RecordsShared | Self::SnapshotRefused => Invariant::D4,
        }
    }

    const fn crate_mutation(self) -> gatelog::sim::Mutation {
        match self {
            Self::TornTrusted => gatelog::sim::Mutation::FileTornTrusted,
            Self::AckBeforeSync => gatelog::sim::Mutation::FileAckBeforeSync,
            Self::RotationSkipped => gatelog::sim::Mutation::FileRotationSkipped,
            Self::RecordsShared => gatelog::sim::Mutation::FileRecordsShared,
            Self::SnapshotRefused => gatelog::sim::Mutation::FileSnapshotRefused,
        }
    }
}

const LABEL: &str = "write_set_file";
const SESSION: &str = "write_set_file";
const RIVAL_SESSION: &str = "write_set_file_rival";
const DATA: &str = ".gates";
const TAG_HEADER: u8 = 0;
const TAG_TEMPLATE: u8 = 1;
const TAG_GATE: u8 = 2;
const SECTOR: usize = 512;
const SEEN_TURNS: u64 = 4;
const TURNS_MIN: u64 = 8;
const TURNS_MAX: u64 = 20;
const WRITERS: usize = 2;
const STAY_ODDS: u64 = 2;
const FAULT_ODDS: u64 = 2;
const DIE_ODDS: u64 = 2;
const OPEN_ODDS: u64 = 3;
const TOOL_ODDS: u64 = 2;
const COMPACT_ODDS: u64 = 4;
const CRASH_ODDS: u64 = 4;
const POWER_ODDS: u64 = 2;
const REOPEN_ODDS: u64 = 4;
const RIVAL_ODDS: u64 = 6;
const CHUNKS_MAX: u64 = 4;
const RESULT_MAX: u64 = CHUNKS_MAX * gatelog::CHUNK_MAX as u64;
const GATE_OPS: u64 = 4;
const ROTATION_OPS: u64 = 4;
const LOAD_OPS: u64 = 3;
const FAULTS_PER_GATE: u64 = 2;
const SENDS_MAX: u64 = FAULTS_PER_GATE + 1;
const GATES_PER_TURN: u64 = 2;
const ATTEMPTS_MAX: u64 = GATES_PER_TURN * SENDS_MAX;
const CALM_MAX: u64 = GATES_PER_TURN;
const OPENS_MAX: u64 = 2;
const TEMPLATE_BODY: &[u8] = b"write_set file template";
const SUMMARY: &[u8] = b"summary";

const POLICY: Policy = Policy {
    codec: Codec::Plain,
    at_risk: AtRisk { max: None },
    seen: Window::Turns(SEEN_TURNS),
    thinking: ThinkingRetention::Session,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Write,
    Truncate,
    Sync,
    Create,
    Replace,
    FolderSync,
}

impl Op {
    const fn point(self) -> &'static str {
        match self {
            Self::Write => "file_strike_write",
            Self::Truncate => "file_strike_truncate",
            Self::Sync => "file_strike_sync",
            Self::Create => "file_strike_create",
            Self::Replace => "file_strike_replace",
            Self::FolderSync => "file_strike_folder_sync",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Strike {
    Fail,
    Die,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Power {
    Dropped,
    Torn,
    Reordered,
    Sized,
    Kept,
}

impl Power {
    const ALL: [Self; 5] = [
        Self::Dropped,
        Self::Torn,
        Self::Reordered,
        Self::Sized,
        Self::Kept,
    ];

    const fn point(self) -> &'static str {
        match self {
            Self::Dropped => "file_power_dropped",
            Self::Torn => "file_power_torn",
            Self::Reordered => "file_power_reordered",
            Self::Sized => "file_power_sized",
            Self::Kept => "file_power_kept",
        }
    }
}

enum Pending {
    Write { at: usize, bytes: Vec<u8> },
    Truncate(usize),
}

#[derive(Default)]
struct Inode {
    durable: Vec<u8>,
    current: Vec<u8>,
    pending: Vec<Pending>,
}

fn put(bytes: &mut Vec<u8>, at: usize, data: &[u8]) {
    if data.is_empty() {
        return;
    }
    let end = at + data.len();
    if bytes.len() < end {
        bytes.resize(end, 0);
    }
    bytes[at..end].copy_from_slice(data);
}

fn usize_of(value: u64) -> usize {
    usize::try_from(value).expect("a sim length fits in usize")
}

impl Inode {
    fn torn(&self, bytes: &mut Vec<u8>, rng: &mut Rng) {
        let total: usize = self
            .pending
            .iter()
            .map(|op| match op {
                Pending::Write { bytes, .. } => bytes.len(),
                Pending::Truncate(_) => 0,
            })
            .sum();
        let mut left = usize_of(rng.below(total as u64 + 1));
        for op in &self.pending {
            match op {
                Pending::Truncate(len) => bytes.resize(*len, 0),
                Pending::Write { at, bytes: data } => {
                    let kept = data.len().min(left);
                    put(bytes, *at, &data[..kept]);
                    left -= kept;
                    if kept < data.len() {
                        return;
                    }
                }
            }
        }
    }

    fn persist(&mut self, power: Power, rng: &mut Rng) {
        let mut bytes = std::mem::take(&mut self.durable);
        match power {
            Power::Dropped => {}
            Power::Kept => bytes.clone_from(&self.current),
            Power::Torn => self.torn(&mut bytes, rng),
            Power::Sized => {
                self.torn(&mut bytes, rng);
                if bytes.len() < self.current.len() {
                    bytes.resize(self.current.len(), 0);
                }
            }
            Power::Reordered => {
                for op in &self.pending {
                    match op {
                        Pending::Truncate(len) => bytes.resize(*len, 0),
                        Pending::Write { at, bytes: data } => {
                            let mut from = 0;
                            while from < data.len() {
                                let to = ((at + from) / SECTOR + 1) * SECTOR - at;
                                let to = to.min(data.len());
                                if rng.below(2) == 0 {
                                    put(&mut bytes, at + from, &data[from..to]);
                                }
                                from = to;
                            }
                        }
                    }
                }
            }
        }
        self.durable = bytes;
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Sent {
    record: Vec<u8>,
    chunks: Vec<(Hash, Vec<u8>)>,
}

impl Sent {
    fn of(gate: &Encoded) -> Self {
        Self {
            record: gate.bytes.clone(),
            chunks: gate
                .chunks
                .iter()
                .map(|row| (row.hash, row.body.clone()))
                .collect(),
        }
    }
}

#[derive(Default)]
struct Trace {
    calls: u64,
    staged: BTreeMap<u64, Vec<Sent>>,
    acked: BTreeMap<u64, Sent>,
    unrotated: BTreeSet<u64>,
    checked: Vec<Invariant>,
    wrong: Vec<(Invariant, String)>,
}

impl Trace {
    fn fail(&mut self, invariant: Invariant, message: String) {
        self.wrong.push((invariant, message));
    }
}

struct Before {
    bytes: Option<Vec<u8>>,
    strikes: u64,
}

struct Disk {
    key: u64,
    inodes: BTreeMap<u64, Inode>,
    names: BTreeMap<String, u64>,
    durable_names: BTreeMap<String, u64>,
    locks: BTreeMap<String, u64>,
    alive: BTreeSet<u64>,
    processes: u64,
    inode_ids: u64,
    armed: BTreeMap<u64, Strike>,
    ops: u64,
    strikes: u64,
    rng: Rng,
    points: BTreeSet<&'static str>,
    trace: Trace,
}

fn gone() -> io::Error {
    io::Error::other("the sim process is gone")
}

fn struck(op: Op) -> io::Error {
    io::Error::other(format!("the sim disk failed a {op:?}"))
}

fn missing() -> io::Error {
    io::Error::other("the sim inode is gone")
}

impl Disk {
    fn new(key: u64, rng: Rng) -> Self {
        Self {
            key,
            inodes: BTreeMap::new(),
            names: BTreeMap::new(),
            durable_names: BTreeMap::new(),
            locks: BTreeMap::new(),
            alive: BTreeSet::new(),
            processes: 0,
            inode_ids: 0,
            armed: BTreeMap::new(),
            ops: 0,
            strikes: 0,
            rng,
            points: BTreeSet::new(),
            trace: Trace::default(),
        }
    }

    fn live(&self, process: u64) -> io::Result<()> {
        if self.alive.contains(&process) {
            Ok(())
        } else {
            Err(gone())
        }
    }

    fn strike(&mut self, process: u64, op: Op) -> io::Result<Option<Strike>> {
        self.live(process)?;
        let at = self.ops;
        self.ops += 1;
        let Some(strike) = self.armed.remove(&at) else {
            return Ok(None);
        };
        self.strikes += 1;
        self.points.insert(op.point());
        if strike == Strike::Die {
            self.alive.remove(&process);
            self.points.insert("file_died");
        }
        Ok(Some(strike))
    }

    fn inode(&mut self, id: u64) -> io::Result<&mut Inode> {
        self.inodes.get_mut(&id).ok_or_else(missing)
    }

    fn size(&self, process: u64, id: u64) -> io::Result<u64> {
        self.live(process)?;
        let inode = self.inodes.get(&id).ok_or_else(missing)?;
        Ok(inode.current.len() as u64)
    }

    fn read(&self, process: u64, id: u64, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.live(process)?;
        let inode = self.inodes.get(&id).ok_or_else(missing)?;
        let at = usize::try_from(offset).map_err(io::Error::other)?;
        let bytes = inode
            .current
            .get(at..at + buffer.len())
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        buffer.copy_from_slice(bytes);
        Ok(())
    }

    fn write(&mut self, process: u64, id: u64, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let strike = self.strike(process, Op::Write)?;
        let kept = match strike {
            None => bytes.len(),
            Some(_) => usize_of(self.rng.below(bytes.len() as u64 + 1)),
        };
        let at = usize::try_from(offset).map_err(io::Error::other)?;
        let inode = self.inode(id)?;
        if kept > 0 {
            put(&mut inode.current, at, &bytes[..kept]);
            inode.pending.push(Pending::Write {
                at,
                bytes: bytes[..kept].to_vec(),
            });
        }
        match strike {
            None => Ok(()),
            Some(_) => Err(struck(Op::Write)),
        }
    }

    fn truncate(&mut self, process: u64, id: u64, len: u64) -> io::Result<()> {
        if self.strike(process, Op::Truncate)?.is_some() {
            return Err(struck(Op::Truncate));
        }
        let len = usize::try_from(len).map_err(io::Error::other)?;
        let inode = self.inode(id)?;
        inode.current.resize(len, 0);
        inode.pending.push(Pending::Truncate(len));
        Ok(())
    }

    fn sync(&mut self, process: u64, id: u64) -> io::Result<()> {
        let strike = self.strike(process, Op::Sync)?;
        let Self { inodes, rng, .. } = self;
        let inode = inodes.get_mut(&id).ok_or_else(missing)?;
        match strike {
            None => {
                inode.durable.clone_from(&inode.current);
                inode.pending.clear();
                Ok(())
            }
            Some(_) => {
                inode.persist(Power::Reordered, rng);
                Err(struck(Op::Sync))
            }
        }
    }

    fn lock(&mut self, process: u64, name: &str) -> io::Result<()> {
        self.live(process)?;
        if let Some(holder) = self.locks.get(name)
            && *holder != process
            && self.alive.contains(holder)
        {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "the sim lock is held by another process",
            ));
        }
        self.locks.insert(name.to_owned(), process);
        Ok(())
    }

    fn unlock(&mut self, process: u64, name: &str) {
        if self.locks.get(name) == Some(&process) {
            self.locks.remove(name);
        }
    }

    fn open(&self, process: u64, name: &str) -> io::Result<Option<u64>> {
        self.live(process)?;
        Ok(self.names.get(name).copied())
    }

    fn create(&mut self, process: u64, name: &str) -> io::Result<u64> {
        if self.strike(process, Op::Create)?.is_some() {
            return Err(struck(Op::Create));
        }
        if let Some(&id) = self.names.get(name) {
            let inode = self.inode(id)?;
            inode.current.clear();
            inode.pending.push(Pending::Truncate(0));
            return Ok(id);
        }
        self.inode_ids += 1;
        let id = self.inode_ids;
        self.inodes.insert(id, Inode::default());
        self.names.insert(name.to_owned(), id);
        Ok(id)
    }

    fn rename(&mut self, from: &str, to: &str) -> io::Result<()> {
        let id = self
            .names
            .remove(from)
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        self.names.insert(to.to_owned(), id);
        Ok(())
    }

    fn replace(&mut self, process: u64, from: &str, to: &str) -> io::Result<()> {
        match self.strike(process, Op::Replace)? {
            None => {
                self.rename(from, to)?;
                self.durable_names.clone_from(&self.names);
                Ok(())
            }
            Some(_) => {
                if self.rng.below(2) == 0 {
                    self.rename(from, to)?;
                    self.points.insert("file_renamed_unsynced");
                }
                Err(struck(Op::Replace))
            }
        }
    }

    fn folder_sync(&mut self, process: u64) -> io::Result<()> {
        if self.strike(process, Op::FolderSync)?.is_some() {
            return Err(struck(Op::FolderSync));
        }
        self.durable_names.clone_from(&self.names);
        Ok(())
    }

    fn spawn(&mut self) -> u64 {
        self.processes += 1;
        self.alive.insert(self.processes);
        self.processes
    }

    fn retire(&mut self, process: u64) {
        self.alive.remove(&process);
        self.locks.retain(|_, holder| *holder != process);
    }

    fn crash(&mut self, power: Option<Power>) -> u64 {
        self.alive.clear();
        self.locks.clear();
        self.armed.clear();
        if let Some(power) = power {
            let Self { inodes, rng, .. } = self;
            for inode in inodes.values_mut() {
                inode.persist(power, rng);
                inode.current.clone_from(&inode.durable);
                inode.pending.clear();
            }
            self.names.clone_from(&self.durable_names);
        }
        let Self {
            inodes,
            names,
            durable_names,
            ..
        } = self;
        inodes.retain(|id, _| {
            names.values().any(|named| named == id)
                || durable_names.values().any(|named| named == id)
        });
        self.spawn()
    }

    fn current(&self, name: &str) -> Option<Vec<u8>> {
        let id = self.names.get(name)?;
        self.inodes.get(id).map(|inode| inode.current.clone())
    }

    fn durable(&self, name: &str) -> Option<Vec<u8>> {
        let id = self.durable_names.get(name)?;
        self.inodes.get(id).map(|inode| inode.durable.clone())
    }

    fn unsynced(&self, name: &str) -> bool {
        self.names.get(name) != self.durable_names.get(name)
            || self
                .names
                .get(name)
                .and_then(|id| self.inodes.get(id))
                .is_some_and(|inode| !inode.pending.is_empty())
    }

    fn staging(&mut self, seq: u64, sent: &Sent, name: &str) -> Before {
        self.trace.calls += 1;
        let staged = self.trace.staged.entry(seq).or_default();
        if !staged.contains(sent) {
            staged.push(sent.clone());
        }
        Before {
            bytes: self.current(name),
            strikes: self.strikes,
        }
    }

    fn holds(&self, bytes: Option<Vec<u8>>, seq: u64, sent: &Sent) -> bool {
        bytes.is_some_and(|bytes| {
            parse(&bytes, self.key)
                .gates
                .iter()
                .any(|gate| gate.seq == seq && gate.sent == *sent)
        })
    }

    fn answered(
        &mut self,
        gate: &Encoded,
        sent: &Sent,
        answer: &Result<Head, GateError>,
        before: Before,
        name: &str,
    ) {
        let seq = gate.header.seq;
        let compaction = gate.header.kind == Kind::Compaction;
        let struck = self.strikes != before.strikes;
        self.armed.clear();
        match answer {
            Ok(_) => {
                self.trace.checked.push(Invariant::D10);
                if !self.holds(self.durable(name), seq, sent) {
                    self.trace.fail(
                        Invariant::D10,
                        format!("gate {seq} was acknowledged before it was durable"),
                    );
                }
                self.trace.checked.push(Invariant::D4);
                if let Some(earlier) = self.trace.acked.get(&seq)
                    && earlier != sent
                {
                    self.trace.fail(
                        Invariant::D4,
                        format!("two writers acknowledged different gates at {seq}"),
                    );
                }
                self.trace.acked.insert(seq, sent.clone());
                if !sent.chunks.is_empty() {
                    self.points.insert("file_chunked");
                }
                if compaction {
                    self.points.insert("file_compacted");
                    if struck {
                        self.trace.unrotated.insert(seq);
                        self.points.insert("file_rotation_spoiled");
                    } else {
                        let held: Vec<u64> = self.current(name).map_or_else(Vec::new, |bytes| {
                            parse(&bytes, self.key)
                                .gates
                                .iter()
                                .map(|gate| gate.seq)
                                .collect()
                        });
                        self.trace.checked.push(Invariant::D8);
                        if held == [seq] {
                            self.points.insert("file_rotated");
                        } else {
                            self.trace.fail(
                                Invariant::D8,
                                format!(
                                    "after compaction {seq} the data file still holds gates {held:?}"
                                ),
                            );
                        }
                    }
                }
            }
            Err(GateError::Backend(StoreError::NotCommitted(_))) => {
                self.points.insert("file_refused");
                self.trace.checked.push(Invariant::D10);
                if self.holds(self.current(name), seq, sent)
                    || self.holds(self.durable(name), seq, sent)
                {
                    self.trace.fail(
                        Invariant::D10,
                        format!("gate {seq} was answered not committed but the data file holds it"),
                    );
                }
                if let Some(staged) = self.trace.staged.get_mut(&seq) {
                    staged.retain(|held| held != sent);
                }
            }
            Err(GateError::Fenced { .. }) => {
                self.points.insert("file_fenced");
                self.trace.checked.push(Invariant::D4);
                if self.current(name) != before.bytes {
                    self.trace.fail(
                        Invariant::D4,
                        format!("a fenced append at {seq} changed the data file"),
                    );
                }
            }
            Err(_) => {
                self.points.insert("file_uncertain");
                if compaction {
                    self.trace.unrotated.insert(seq);
                }
            }
        }
    }
}

struct SimDisk {
    state: Slot<Disk>,
}

impl SimDisk {
    fn with<T>(&self, call: impl FnOnce(&mut Disk) -> T) -> T {
        let mut state = self
            .state
            .take()
            .expect("the sim disk is home between calls");
        let answer = call(&mut state);
        self.state.put(state);
        answer
    }
}

struct SimFolder {
    disk: Arc<SimDisk>,
    process: u64,
}

struct SimFile {
    disk: Arc<SimDisk>,
    process: u64,
    inode: u64,
}

impl Medium for SimFile {
    fn size(&self) -> io::Result<u64> {
        self.disk.with(|disk| disk.size(self.process, self.inode))
    }

    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.disk
            .with(|disk| disk.read(self.process, self.inode, offset, buffer))
    }

    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.disk
            .with(|disk| disk.write(self.process, self.inode, offset, bytes))
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.disk
            .with(|disk| disk.truncate(self.process, self.inode, len))
    }

    fn sync(&mut self) -> io::Result<()> {
        self.disk.with(|disk| disk.sync(self.process, self.inode))
    }
}

impl SimFolder {
    fn file(&self, inode: u64) -> SimFile {
        SimFile {
            disk: Arc::clone(&self.disk),
            process: self.process,
            inode,
        }
    }
}

impl Folder for SimFolder {
    type File = SimFile;

    fn lock(&mut self, name: &str) -> io::Result<()> {
        self.disk.with(|disk| disk.lock(self.process, name))
    }

    fn unlock(&mut self, name: &str) {
        self.disk.with(|disk| disk.unlock(self.process, name));
    }

    fn open(&mut self, name: &str) -> io::Result<Option<SimFile>> {
        let inode = self.disk.with(|disk| disk.open(self.process, name))?;
        Ok(inode.map(|inode| self.file(inode)))
    }

    fn create(&mut self, name: &str) -> io::Result<SimFile> {
        let inode = self.disk.with(|disk| disk.create(self.process, name))?;
        Ok(self.file(inode))
    }

    fn replace(&mut self, from: &str, to: &str) -> io::Result<()> {
        self.disk.with(|disk| disk.replace(self.process, from, to))
    }

    fn names(&mut self) -> io::Result<Vec<String>> {
        Ok(self.disk.with(|disk| disk.names.keys().cloned().collect()))
    }

    fn sync(&mut self) -> io::Result<()> {
        self.disk.with(|disk| disk.folder_sync(self.process))
    }
}

#[derive(Default)]
struct Counted {
    gates: u64,
}

impl LiveSink for Counted {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, _seq: u64, _record: &[u8]) -> Result<(), StoreError> {
        self.gates += 1;
        Ok(())
    }
}

struct Traced {
    files: FileGates<SimFolder>,
    disk: Arc<SimDisk>,
    process: u64,
    name: String,
}

fn traced(disk: &Arc<SimDisk>, process: u64, name: &str) -> Arc<Traced> {
    Arc::new(Traced {
        files: FileGates::new(SimFolder {
            disk: Arc::clone(disk),
            process,
        }),
        disk: Arc::clone(disk),
        process,
        name: name.to_owned(),
    })
}

impl GateStore for Traced {
    fn keeps_records(&self) -> bool {
        self.files.keeps_records()
    }

    fn put_record<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.files.put_record(session, body)
    }

    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        self.files.records()
    }

    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.files.claim(session)
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        self.files.tip(session)
    }

    fn open<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Opened, StoreError>> {
        self.files.open(session, sink)
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        self.append_templated(session, head, gate, &[], &[])
    }

    fn append_templated<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
        templates: &'a [Hash],
        uploads: &'a [(Hash, &'a [u8])],
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(async move {
            let sent = Sent::of(gate);
            let before = self
                .disk
                .with(|disk| disk.staging(gate.header.seq, &sent, &self.name));
            let answer = self
                .files
                .append_templated(session, head, gate, templates, uploads)
                .await;
            self.disk
                .with(|disk| disk.answered(gate, &sent, &answer, before, &self.name));
            answer
        })
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.files.live(session, sink)
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.files.chunks(session, keys, sink)
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        self.files.template(digest)
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.files.put_template(digest, body)
    }
}

struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.at.checked_add(len)?;
        let taken = self.bytes.get(self.at..end)?;
        self.at = end;
        Some(taken)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1)?.first().copied()
    }

    fn u32(&mut self) -> Option<usize> {
        let bytes: [u8; 4] = self.take(4)?.try_into().ok()?;
        usize::try_from(u32::from_le_bytes(bytes)).ok()
    }

    fn u64(&mut self) -> Option<u64> {
        let bytes: [u8; 8] = self.take(8)?.try_into().ok()?;
        Some(u64::from_le_bytes(bytes))
    }

    fn hash(&mut self) -> Option<Hash> {
        self.take(HASH_BYTES)?.try_into().ok()
    }
}

struct Framed<'a> {
    tag: u8,
    body: &'a [u8],
    end: usize,
}

fn framed(bytes: &[u8], at: usize, key: u64) -> Option<Framed<'_>> {
    let mut cursor = Cursor { bytes, at };
    let len = cursor.u32()?;
    let summed = cursor.at;
    let tag = cursor.u8()?;
    let body = cursor.take(len)?;
    let sum = xxh64(bytes.get(summed..cursor.at)?, key);
    (cursor.u64()? == sum).then_some(Framed {
        tag,
        body,
        end: cursor.at,
    })
}

struct Held {
    seq: u64,
    sent: Sent,
}

fn gate_of(body: &[u8]) -> Option<Held> {
    let mut cursor = Cursor { bytes: body, at: 0 };
    let seq = cursor.u64()?;
    cursor.u64()?;
    cursor.u8()?;
    let named = cursor.u32()?;
    for _ in 0..named {
        cursor.hash()?;
    }
    let len = cursor.u32()?;
    let record = cursor.take(len)?.to_vec();
    let count = cursor.u32()?;
    let mut chunks = Vec::new();
    for _ in 0..count {
        let hash = cursor.hash()?;
        let len = cursor.u32()?;
        chunks.push((hash, cursor.take(len)?.to_vec()));
    }
    (cursor.at == body.len()).then_some(Held {
        seq,
        sent: Sent { record, chunks },
    })
}

#[derive(Default)]
struct Parsed {
    header: Option<Vec<u8>>,
    gates: Vec<Held>,
    valid: usize,
    broken: Option<String>,
}

fn parse(bytes: &[u8], key: u64) -> Parsed {
    let mut parsed = Parsed::default();
    while let Some(frame) = framed(bytes, parsed.valid, key) {
        match (frame.tag, parsed.header.is_some()) {
            (TAG_HEADER, false) => parsed.header = Some(frame.body.to_vec()),
            (TAG_TEMPLATE, true) => {}
            (TAG_GATE, true) => match gate_of(frame.body) {
                Some(held) => parsed.gates.push(held),
                None => {
                    parsed.broken = Some(format!(
                        "a gate frame at byte {} of the data file is malformed",
                        parsed.valid
                    ));
                    return parsed;
                }
            },
            (tag, _) => {
                parsed.broken = Some(format!(
                    "frame tag {tag} at byte {} of the data file is out of place",
                    parsed.valid
                ));
                return parsed;
            }
        }
        parsed.valid = frame.end;
    }
    parsed
}

fn header_body(id: &str) -> Vec<u8> {
    let mut body = gatelog::formats::FILE_MAGIC.to_vec();
    body.push(gatelog::formats::FILE_VERSION);
    body.extend_from_slice(id.as_bytes());
    body
}

struct Collect(Vec<(u64, Vec<u8>)>);

impl LiveSink for Collect {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.0.push((seq, record.to_vec()));
        Ok(())
    }
}

struct Bodies(Vec<(ChunkKey, Vec<u8>)>);

impl ChunkSink for Bodies {
    fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError> {
        self.0.push((key, body.to_vec()));
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Snapshot {
    last: u64,
    root: u64,
    entries: Vec<LiveEntry>,
    gates: Vec<GateMeta>,
    seen: Vec<ClientId>,
    template: Option<Hash>,
}

impl Snapshot {
    fn of(live: &LiveContext) -> Self {
        Self {
            last: live.head().last,
            root: live.head().root,
            entries: live.entries().to_vec(),
            gates: live.gates().to_vec(),
            seen: live.seen_ids(),
            template: live.template(),
        }
    }
}

struct Plan {
    id: ClientId,
    prompt: Vec<u8>,
    tool: bool,
    result: Vec<u8>,
}

fn bytes(rng: &mut Rng, len: u64) -> Vec<u8> {
    let len = usize_of(len);
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        out.extend_from_slice(&rng.draw().to_le_bytes());
    }
    out.truncate(len);
    out
}

impl Plan {
    fn new(rng: &mut Rng, turn: u64) -> Self {
        let mut id = [0; gatelog::ID_BYTES];
        id.copy_from_slice(&bytes(rng, gatelog::ID_BYTES as u64));
        let tool = rng.below(TOOL_ODDS) == 0;
        let inline = gatelog::INLINE_MAX as u64;
        let whole = gatelog::WHOLE_MAX as u64;
        let len = match rng.below(3) {
            0 => rng.below(inline),
            1 => rng.range(inline, whole),
            _ => rng.range(whole + 1, RESULT_MAX),
        };
        Self {
            id,
            prompt: format!("turn {turn}").into_bytes(),
            tool,
            result: bytes(rng, len),
        }
    }
}

enum Settled {
    Committed,
    Fenced,
    Lost,
}

enum Step {
    Done,
    Again,
}

struct Sim<'r> {
    run: &'r mut Run,
    disk: Arc<SimDisk>,
    store: Arc<Traced>,
    session: Session,
    name: String,
    rng: Rng,
    writers: Vec<Option<GateSession>>,
    template: Hash,
    expected: Option<Snapshot>,
    torn: u64,
    rotations: u64,
    fenced: u64,
    crashes: u64,
    restarts: u64,
    fresh: bool,
    calm: bool,
}

impl Sim<'_> {
    fn dead(&self) -> bool {
        let process = self.store.process;
        self.disk.with(|disk| !disk.alive.contains(&process))
    }

    fn writer(&mut self, w: usize) -> &mut GateSession {
        self.writers[w].as_mut().expect("an open writer")
    }

    fn arm(&mut self, ops: u64) {
        if self.calm || self.rng.below(FAULT_ODDS) != 0 {
            return;
        }
        let count = self.rng.range(1, FAULTS_PER_GATE);
        let mut armed = BTreeMap::new();
        for _ in 0..count {
            let strike = if self.rng.below(DIE_ODDS) == 0 {
                Strike::Die
            } else {
                Strike::Fail
            };
            armed.insert(self.rng.below(ops), strike);
        }
        self.disk.with(|disk| {
            disk.ops = 0;
            disk.armed = armed;
        });
    }

    fn metered(&mut self) {
        let meter = block_on(self.store.files.with(|files| files.meter()));
        self.torn += meter.torn;
        self.rotations += meter.rotations;
        if meter.torn > 0 {
            self.run.cover("file_torn_truncated");
        }
    }

    fn crash_process(&mut self) {
        self.metered();
        for writer in &mut self.writers {
            *writer = None;
        }
        let power =
            (self.rng.below(POWER_ODDS) == 0).then(|| Power::ALL[self.rng.pick(Power::ALL.len())]);
        let name = self.name.clone();
        let process = self.disk.with(|disk| {
            if disk.unsynced(&name) {
                disk.points.insert("file_unsynced_at_crash");
            }
            disk.crash(power)
        });
        self.run
            .cover(power.map_or("file_process_crash", Power::point));
        self.crashes += 1;
        self.fresh = true;
        self.store = traced(&self.disk, process, &self.name);
    }

    fn crash(&mut self, w: usize) {
        self.crash_process();
        self.open(w);
    }

    fn restart(&mut self, w: usize) {
        self.restarts += 1;
        self.run.cover("file_reopened");
        self.open(w);
    }

    fn open(&mut self, w: usize) -> bool {
        self.writers[w] = None;
        for attempt in 0..OPENS_MAX {
            if self.dead() {
                self.crash_process();
            }
            if attempt == 0 && self.rng.below(OPEN_ODDS) == 0 {
                self.arm(LOAD_OPS);
            }
            let before = self.view();
            let opened = block_on(GateSession::open(
                Arc::clone(&self.store) as Arc<dyn GateStore>,
                self.session.clone(),
                POLICY,
            ));
            self.read_only(&before, "a session's read-only open");
            let opened = match opened {
                Ok(session) => block_on(self.store.claim(&self.session))
                    .map(|_| session)
                    .map_err(GatesError::Store),
                Err(error) => Err(error),
            };
            self.disk.with(|disk| disk.armed.clear());
            match opened {
                Ok(session) => {
                    self.writers[w] = Some(session);
                    self.durable(w);
                    self.fresh = false;
                    return true;
                }
                Err(GatesError::Store(_)) if attempt + 1 < OPENS_MAX => {
                    self.run.cover("file_open_failed");
                    self.crash_process();
                }
                Err(error) => {
                    self.run.fail(
                        Invariant::D10,
                        format!("a writer failed to reopen: {error}"),
                    );
                    return false;
                }
            }
        }
        false
    }

    fn durable(&mut self, w: usize) {
        let key = self.session.key();
        let name = self.name.clone();
        let (current, durable, acked, staged, unrotated) = self.disk.with(|disk| {
            (
                disk.current(&name),
                disk.durable(&name),
                disk.trace.acked.clone(),
                disk.trace.staged.clone(),
                disk.trace.unrotated.clone(),
            )
        });
        self.run.checked(Invariant::D10);
        let bytes = current.unwrap_or_default();
        let durable = durable.unwrap_or_default();
        if bytes != durable {
            self.run.fail(
                Invariant::D10,
                format!(
                    "a reopen trusts a data file a power loss changes: {} bytes cached, {} durable",
                    bytes.len(),
                    durable.len()
                ),
            );
        }
        if bytes.is_empty() {
            self.run.cover("file_fresh");
        }
        let parsed = parse(&bytes, key);
        if let Some(broken) = &parsed.broken {
            self.run.fail(Invariant::D10, broken.clone());
        }
        let padded = bytes
            .get(parsed.valid..)
            .is_some_and(|tail| tail.iter().all(|byte| *byte == 0));
        if parsed.valid < bytes.len() && (self.fresh || !padded) {
            self.run.fail(
                Invariant::D10,
                format!(
                    "a torn tail of {} bytes survives a reopen",
                    bytes.len() - parsed.valid
                ),
            );
        }
        if !bytes.is_empty() && parsed.header != Some(header_body(self.session.id())) {
            self.run.fail(
                Invariant::D10,
                "the data file does not start with its session's header".to_owned(),
            );
        }
        self.run.checked(Invariant::D4);
        self.run.checked(Invariant::D2);
        let mut ids = BTreeSet::new();
        let mut compactions = Vec::new();
        for (at, gate) in parsed.gates.iter().enumerate() {
            let decoded = match gatelog::decode(key, &gate.sent.record) {
                Ok(decoded) => decoded,
                Err(error) => {
                    self.run.fail(
                        Invariant::D10,
                        format!(
                            "gate {} in the data file does not decode: {error}",
                            gate.seq
                        ),
                    );
                    return;
                }
            };
            let follows = at
                .checked_sub(1)
                .and_then(|before| parsed.gates.get(before))
                .is_none_or(|before| before.seq + 1 == gate.seq);
            let rooted = at > 0 || gate.seq == 1 || decoded.header.kind == Kind::Compaction;
            if decoded.header.seq != gate.seq || !follows || !rooted {
                self.run.fail(
                    Invariant::D4,
                    format!(
                        "the data file holds gate {} at its {at}th gate frame out of order",
                        gate.seq
                    ),
                );
            }
            if decoded.header.kind == Kind::Compaction {
                compactions.push(at);
            }
            for entry in &decoded.entries {
                if let Entry::Input { id, .. } = entry
                    && !ids.insert(*id)
                {
                    self.run.fail(
                        Invariant::D2,
                        format!(
                            "gate {} stores an input a gate before it already holds",
                            gate.seq
                        ),
                    );
                }
            }
            let known = acked.get(&gate.seq) == Some(&gate.sent)
                || staged
                    .get(&gate.seq)
                    .is_some_and(|held| held.contains(&gate.sent));
            if !known {
                self.run.fail(
                    Invariant::D10,
                    format!(
                        "gate {} in the data file holds bytes no writer staged",
                        gate.seq
                    ),
                );
            }
            if !acked.contains_key(&gate.seq) {
                self.run.cover("file_uncertain_kept");
            }
        }
        let first = parsed.gates.first().map_or(1, |gate| gate.seq);
        let last = parsed.gates.last().map_or(0, |gate| gate.seq);
        for (seq, sent) in acked.range(first..) {
            let kept = parsed
                .gates
                .iter()
                .find(|gate| gate.seq == *seq)
                .is_some_and(|gate| gate.sent == *sent);
            if !kept {
                self.run.fail(
                    Invariant::D10,
                    format!("acknowledged gate {seq} is lost after a reopen"),
                );
            }
        }
        self.run.checked(Invariant::D8);
        if let Some(&at) = compactions.last()
            && at > 0
            && !unrotated.contains(&parsed.gates[at].seq)
        {
            self.run.fail(
                Invariant::D8,
                format!(
                    "the data file keeps {at} gates before its root {}",
                    parsed.gates[at].seq
                ),
            );
        }
        let store = Arc::clone(&self.store);
        let mut live = Collect(Vec::new());
        let head = match block_on(store.live(&self.session, &mut live)) {
            Ok(head) => head,
            Err(error) => {
                self.run.fail(
                    Invariant::D10,
                    format!("the live gates do not read: {error}"),
                );
                return;
            }
        };
        let held: Vec<(u64, Vec<u8>)> = parsed
            .gates
            .iter()
            .filter(|gate| gate.seq >= head.first())
            .map(|gate| (gate.seq, gate.sent.record.clone()))
            .collect();
        if head.last != last || live.0 != held {
            self.run.fail(
                Invariant::D10,
                format!(
                    "a reopen reads {} live gates to {} where the data file holds {} to {last}",
                    live.0.len(),
                    head.last,
                    held.len()
                ),
            );
        }
        for gate in parsed
            .gates
            .iter()
            .filter(|gate| gate.seq >= head.first() && !gate.sent.chunks.is_empty())
        {
            let keys: Vec<ChunkKey> = gate
                .sent
                .chunks
                .iter()
                .enumerate()
                .map(|(ord, (hash, _))| ChunkKey {
                    seq: gate.seq,
                    ord: u32::try_from(ord).expect("a chunk ordinal fits"),
                    hash: *hash,
                })
                .collect();
            let mut bodies = Bodies(Vec::new());
            let read = block_on(store.chunks(&self.session, &keys, &mut bodies));
            let same = read.is_ok()
                && bodies.0.len() == gate.sent.chunks.len()
                && bodies
                    .0
                    .iter()
                    .zip(&gate.sent.chunks)
                    .all(|((_, got), (_, want))| got == want);
            if !same {
                self.run.fail(
                    Invariant::D10,
                    format!("gate {}'s chunks do not read back: {read:?}", gate.seq),
                );
            }
        }
        self.disk.with(|disk| {
            for gate in &parsed.gates {
                disk.trace.acked.insert(gate.seq, gate.sent.clone());
            }
        });
        self.resumed(w);
    }

    fn resumed(&mut self, w: usize) {
        let now = match self.writer(w).live() {
            Ok(live) => Snapshot::of(live),
            Err(error) => {
                self.run.fail(
                    Invariant::D10,
                    format!("a reopened writer has no live context: {error}"),
                );
                return;
            }
        };
        if let Some(expected) = &self.expected
            && expected.last == now.last
        {
            self.run.checked(Invariant::D10);
            if *expected == now {
                self.run.cover("file_resumed_same");
            } else {
                self.run.fail(
                    Invariant::D10,
                    format!("a reopen resumes another live context at gate {}", now.last),
                );
            }
        }
        self.expected = Some(now);
    }

    fn checkpoint(&mut self, w: usize) {
        if let Ok(live) = self.writer(w).live() {
            self.expected = Some(Snapshot::of(live));
        }
    }

    fn fenced(&mut self, w: usize) {
        self.fenced += 1;
        self.run.checked(Invariant::D4);
        let calls = self.disk.with(|disk| disk.trace.calls);
        let id = [0xff; gatelog::ID_BYTES];
        let session = self.writer(w);
        let stopped = session.fenced().is_some()
            && matches!(
                session.input(InputClass::Prompt, id, b"after the fence"),
                Err(GatesError::Fenced(_))
            )
            && matches!(block_on(session.flush()), Err(GatesError::Fenced(_)));
        let after = self.disk.with(|disk| disk.trace.calls);
        if stopped && after == calls {
            self.run.cover("file_fenced_stopped");
        } else {
            self.run.fail(
                Invariant::D4,
                format!(
                    "a fenced writer kept writing: {} more appends",
                    after - calls
                ),
            );
        }
        self.restart(w);
    }

    fn settle(&mut self, w: usize, mut error: GatesError) -> Settled {
        for _ in 0..SENDS_MAX {
            if self.dead() {
                self.crash(w);
                return Settled::Lost;
            }
            match error {
                GatesError::Fenced(_) => {
                    self.fenced(w);
                    return Settled::Fenced;
                }
                GatesError::Uncommitted => {}
                GatesError::Store(_) => {
                    self.run.cover("file_store_lost");
                    self.crash(w);
                    return Settled::Lost;
                }
                other => {
                    self.run
                        .fail(Invariant::D10, format!("a gate failed outright: {other}"));
                    self.crash(w);
                    return Settled::Lost;
                }
            }
            match block_on(self.writer(w).flush()) {
                Ok(_) => return Settled::Committed,
                Err(next) => error = next,
            }
        }
        self.run.fail(
            Invariant::D3,
            format!("a gate did not resolve in {SENDS_MAX} sends"),
        );
        self.crash(w);
        Settled::Lost
    }

    fn reply(&mut self, w: usize) -> Step {
        self.arm(GATE_OPS);
        if let Err(error) = block_on(self.writer(w).reply(Outcome::Completed)) {
            match self.settle(w, error) {
                Settled::Committed => {}
                Settled::Fenced | Settled::Lost => return Step::Again,
            }
        }
        match self.writer(w).published() {
            Ok(()) => {
                self.checkpoint(w);
                Step::Done
            }
            Err(error) => {
                self.run.fail(
                    Invariant::D10,
                    format!("a replied turn does not close: {error}"),
                );
                self.restart(w);
                Step::Again
            }
        }
    }

    fn turn(&mut self, w: usize, plan: &Plan) -> Result<Step, GatesError> {
        let template = self.template;
        let unresolved = self.writer(w).unresolved()?;
        if !unresolved.is_empty() {
            self.run.cover("file_reconciled");
            let session = self.writer(w);
            for open in unresolved {
                session.recovered(
                    open,
                    Recovery::Recovered {
                        status: Status::Ok,
                        bytes: plan.result.clone(),
                    },
                )?;
            }
            block_on(session.output(1, vec![Block::Text("done".to_owned())], 0, true))?;
            return Ok(self.reply(w));
        }
        let session = self.writer(w);
        if session.input(InputClass::Prompt, plan.id, &plan.prompt)? == Accepted::Duplicate {
            return Ok(Step::Done);
        }
        block_on(session.template(template, TEMPLATE_BODY))?;
        if !plan.tool {
            block_on(session.output(0, vec![Block::Text("answer".to_owned())], 0, true))?;
            return Ok(self.reply(w));
        }
        let call = Block::ToolUse {
            id: "call".to_owned(),
            tool: 0,
            input: b"{}".to_vec(),
        };
        block_on(session.output(0, vec![call], 0, true))?;
        self.arm(GATE_OPS);
        let calls = vec![Call {
            call: 0,
            block: 0,
            effect: Effect::External,
        }];
        match block_on(self.writer(w).batch(calls)) {
            Ok(Batch::Gated { .. }) => self.checkpoint(w),
            Ok(Batch::Ungated) => {
                self.run
                    .fail(Invariant::D10, "an external call ran ungated".to_owned());
                return Ok(Step::Done);
            }
            Err(error) => {
                if let Settled::Committed = self.settle(w, error) {
                    self.restart(w);
                }
                return Ok(Step::Again);
            }
        }
        let session = self.writer(w);
        session.result(0, 0, Status::Ok, &plan.result)?;
        block_on(session.output(1, vec![Block::Text("done".to_owned())], 0, true))?;
        Ok(self.reply(w))
    }

    fn compact(&mut self, w: usize) {
        self.arm(GATE_OPS + ROTATION_OPS);
        let template = self.template;
        if let Err(error) = block_on(self.writer(w).compact(template, SUMMARY, Vec::new())) {
            match self.settle(w, error) {
                Settled::Committed => {}
                Settled::Fenced | Settled::Lost => return,
            }
        }
        self.checkpoint(w);
    }

    fn rival_snapshot(&mut self, rival: &Arc<Traced>) {
        if self.disk.with(|disk| !disk.armed.is_empty() || !disk.alive.contains(&self.store.process)) {
            return;
        }
        let Ok(Some(tip)) = block_on(self.store.tip(&self.session)) else {
            return;
        };
        let mut counted = Counted::default();
        let read = block_on(rival.live(&self.session, &mut counted));
        self.run.checked(Invariant::D4);
        let head = match read {
            Ok(head) => head,
            Err(error) => {
                self.run.fail(
                    Invariant::D4,
                    format!("a second process cannot read a held session read-only: {error}"),
                );
                return;
            }
        };
        let live = if head.last == 0 {
            0
        } else {
            head.last - head.first() + 1
        };
        let reopened = block_on(GateSession::open(
            Arc::clone(rival) as Arc<dyn GateStore>,
            self.session.clone(),
            POLICY,
        ));
        if head.last != tip.head.last || counted.gates != live || reopened.is_err() {
            self.run.fail(
                Invariant::D4,
                format!(
                    "a second process read gates through {} ({} of {live}) of a session held at {}, and its open afterwards answered {}",
                    head.last,
                    counted.gates,
                    tip.head.last,
                    if reopened.is_ok() { "ok" } else { "refused" }
                ),
            );
            return;
        }
        self.run.cover("file_rival_snapshot");
    }

    fn rival_records(&mut self, rival: &Arc<Traced>) {
        if self.disk.with(|disk| !disk.armed.is_empty() || !disk.alive.contains(&self.store.process)) {
            return;
        }
        let own = Session::new(RIVAL_SESSION);
        let held = block_on(self.store.put_record(&self.session, b"held"));
        if held.is_err() {
            return;
        }
        let wrote = (
            held,
            block_on(rival.put_record(&own, b"rival")),
            block_on(rival.put_record(&self.session, b"stolen")),
        );
        self.run.checked(Invariant::D4);
        match wrote {
            (Ok(()), Ok(()), Err(_)) => {}
            (held, own, stolen) => {
                self.run.fail(
                    Invariant::D4,
                    format!(
                        "two processes on one folder wrote session records {held:?}, {own:?}, {stolen:?}: each must write its own session's record and only that"
                    ),
                );
                return;
            }
        }
        let mut listed = match block_on(rival.records()) {
            Ok(listed) => listed,
            Err(error) => {
                self.run
                    .fail(Invariant::D4, format!("a second process lists no records: {error}"));
                return;
            }
        };
        listed.sort();
        let expected = vec![
            (SESSION.to_owned(), b"held".to_vec()),
            (RIVAL_SESSION.to_owned(), b"rival".to_vec()),
        ];
        if listed == expected {
            self.run.cover("file_rival_records");
        } else {
            self.run.fail(
                Invariant::D4,
                format!("a second process lists records {listed:?}, not {expected:?}"),
            );
        }
    }

    fn view(&self) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let name = self.name.clone();
        self.disk
            .with(|disk| (disk.current(&name), disk.durable(&name)))
    }

    fn read_only(&mut self, before: &(Option<Vec<u8>>, Option<Vec<u8>>), what: &str) {
        self.run.checked(Invariant::D6);
        if self.view() == *before {
            self.run.cover("file_read_only_open");
            return;
        }
        self.run
            .fail(Invariant::D6, format!("{what} changed the data file"));
    }

    fn rival(&mut self) {
        let before = self.view();
        let process = self.disk.with(Disk::spawn);
        let store = traced(&self.disk, process, &self.name);
        let opened = block_on(GateSession::open(
            Arc::clone(&store) as Arc<dyn GateStore>,
            self.session.clone(),
            POLICY,
        ));
        self.read_only(&before, "a second process's read-only open");
        self.rival_records(&store);
        self.rival_snapshot(&store);
        let written = match opened {
            Ok(mut session) => {
                let id = [0xfe; gatelog::ID_BYTES];
                session
                    .input(InputClass::Prompt, id, b"a rival turn")
                    .map_err(|error| error.to_string())
                    .map(|_| {
                        block_on(async {
                            let answer = vec![Block::Text("a rival answer".to_owned())];
                            session.output(0, answer, 0, true).await?;
                            session.reply(Outcome::Completed).await
                        })
                    })
            }
            Err(error) => Err(error.to_string()),
        };
        let after = self.view();
        self.disk.with(|disk| disk.retire(process));
        self.run.checked(Invariant::D4);
        match written {
            Ok(Err(GatesError::Store(_))) if after == before => {
                self.run.cover("file_rival_refused");
            }
            Ok(Err(GatesError::Store(_))) => self.run.fail(
                Invariant::D4,
                "a refused second process changed the data file".to_owned(),
            ),
            Ok(Ok(_)) => self.run.fail(
                Invariant::D4,
                "a second process wrote a session another process holds".to_owned(),
            ),
            Ok(Err(error)) => self.run.fail(
                Invariant::D4,
                format!("a second process failed with {error} instead of the lock"),
            ),
            Err(error) => self.run.fail(
                Invariant::D4,
                format!("a second process could not read the session: {error}"),
            ),
        }
    }

    fn drive(&mut self) {
        for w in 0..WRITERS {
            if !self.open(w) {
                return;
            }
        }
        let turns = self.rng.range(TURNS_MIN, TURNS_MAX);
        let mut w = 0;
        for turn in 0..turns {
            let plan = Plan::new(&mut self.rng, turn);
            if self.rng.below(STAY_ODDS) == 0 {
                w = self.rng.pick(WRITERS);
            }
            let mut attempts = 0;
            loop {
                if self.writers[w].is_none() && !self.open(w) {
                    return;
                }
                match self.turn(w, &plan) {
                    Ok(Step::Done) => break,
                    Ok(Step::Again) => {}
                    Err(GatesError::Store(_)) => {
                        self.run.cover("file_store_lost");
                        self.crash(w);
                    }
                    Err(error) => {
                        self.run
                            .fail(Invariant::D10, format!("turn {turn} stopped: {error}"));
                        self.restart(w);
                    }
                }
                attempts += 1;
                self.calm = attempts >= ATTEMPTS_MAX;
                if attempts > ATTEMPTS_MAX + CALM_MAX {
                    self.run.fail(
                        Invariant::D10,
                        format!("turn {turn} did not close in {CALM_MAX} attempts without faults"),
                    );
                    return;
                }
            }
            self.calm = false;
            if self.rng.below(COMPACT_ODDS) == 0 {
                self.compact(w);
            }
            if self.dead() {
                self.crash(w);
            }
            if self.rng.below(RIVAL_ODDS) == 0 {
                self.rival();
            }
            if self.rng.below(CRASH_ODDS) == 0 {
                self.crash(w);
            } else if self.rng.below(REOPEN_ODDS) == 0 {
                self.restart(w);
            }
        }
        self.close();
        self.crash(w);
        self.metered();
    }

    fn close(&mut self) {
        if self.dead() {
            return;
        }
        let session = self.session.clone();
        let healthy = block_on(self.store.files.with(move |files| {
            let healthy = files.tip(&session).is_ok();
            files.close_all();
            healthy
        }));
        if !healthy {
            return;
        }
        let name = self.name.clone();
        let bytes = self
            .disk
            .with(|disk| disk.current(&name))
            .unwrap_or_default();
        let valid = parse(&bytes, self.session.key()).valid;
        self.run.checked(Invariant::D8);
        if valid == bytes.len() {
            self.run.cover("file_closed_trimmed");
        } else {
            self.run.fail(
                Invariant::D8,
                format!(
                    "a clean close leaves {} bytes past the last frame",
                    bytes.len() - valid
                ),
            );
        }
    }
}

pub fn drive(run: &mut Run, _workload: &Workload) {
    let picked = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::File(*mutation)));
    let mutation = picked.map_or(gatelog::sim::Mutation::None, Mutation::crate_mutation);
    let rng = Rng::derive(run.seed, LABEL);
    let session = Session::new(SESSION);
    let name = gatelog::file_name(session.key(), DATA);
    let disk = Arc::new(SimDisk {
        state: Slot::new(Some(Disk::new(
            session.key(),
            Rng::derive(run.seed, "write_set_file_disk"),
        ))),
    });
    let process = disk.with(Disk::spawn);
    let store = traced(&disk, process, &name);
    gatelog::sim::mutate(mutation);
    let mut sim = Sim {
        run,
        disk: Arc::clone(&disk),
        store,
        session,
        name: name.clone(),
        rng,
        writers: (0..WRITERS).map(|_| None).collect(),
        template: gatelog::hash(TEMPLATE_BODY),
        expected: None,
        torn: 0,
        rotations: 0,
        fenced: 0,
        crashes: 0,
        restarts: 0,
        fresh: true,
        calm: false,
    };
    sim.drive();
    let (torn, rotations, fenced, crashes, restarts) = (
        sim.torn,
        sim.rotations,
        sim.fenced,
        sim.crashes,
        sim.restarts,
    );
    drop(sim);
    gatelog::sim::mutate(gatelog::sim::Mutation::None);
    let (points, checked, wrong, bytes, acked, calls) = disk.with(|disk| {
        (
            std::mem::take(&mut disk.points),
            std::mem::take(&mut disk.trace.checked),
            std::mem::take(&mut disk.trace.wrong),
            disk.current(&name).unwrap_or_default(),
            disk.trace.acked.len() as u64,
            disk.trace.calls,
        )
    });
    for point in points {
        run.cover(point);
    }
    for invariant in checked {
        run.checked(invariant);
    }
    for (invariant, message) in wrong {
        run.fail(invariant, message);
    }
    run.mix(&bytes);
    run.count("file_appends", calls);
    run.count("file_acked", acked);
    run.count("file_bytes", bytes.len() as u64);
    run.count("file_torn", torn);
    run.count("file_rotations", rotations);
    run.count("file_fenced", fenced);
    run.count("file_crashes", crashes);
    run.count("file_restarts", restarts);
}
