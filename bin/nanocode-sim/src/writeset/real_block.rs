use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_gatelog::{
    AtRisk, Block, ChunkKey, ChunkSink, Codec, Encoded, GateError, GateStore, Hash, Head,
    InputClass, LiveSink, Outcome, Session, ThinkingRetention, Tip,
};
use nanocode_gates::{GateSession, Policy, Window};
use nanocode_store_block::{BlockGates, Disk, Synchronous, sim as block_sim};
use nanocode_sync::{Slot, block_on};

use super::{Invariant, Run, workload::Workload};
use crate::rng::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    ChainUnchecked,
    AckBeforeSync,
    FenceUnchecked,
    PaddingSkipped,
}

pub const ALL: [Mutation; 4] = [
    Mutation::ChainUnchecked,
    Mutation::AckBeforeSync,
    Mutation::FenceUnchecked,
    Mutation::PaddingSkipped,
];

pub const COVERAGE: &[&str] = &[
    "block_kill_before",
    "block_kill_after",
    "block_power_loss",
    "block_torn",
    "block_garbled",
    "block_uncertain_landed",
    "block_uncertain_lost",
    "block_multi_block",
    "block_chunked",
    "block_grown",
    "block_reopened",
    "block_record_kept",
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::ChainUnchecked => "block_chain_unchecked",
            Self::AckBeforeSync => "block_ack_before_sync",
            Self::FenceUnchecked => "block_fence_unchecked",
            Self::PaddingSkipped => "block_padding_skipped",
        }
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::ChainUnchecked | Self::AckBeforeSync | Self::FenceUnchecked => Invariant::D1,
            Self::PaddingSkipped => Invariant::D6,
        }
    }

    const fn store(self) -> block_sim::Mutation {
        match self {
            Self::ChainUnchecked => block_sim::Mutation::ChainUnchecked,
            Self::AckBeforeSync => block_sim::Mutation::AckBeforeSync,
            Self::FenceUnchecked => block_sim::Mutation::FenceUnchecked,
            Self::PaddingSkipped => block_sim::Mutation::PaddingSkipped,
        }
    }
}

const BLOCK: u64 = 4096;
const SECTOR: u64 = 512;
const SESSION: &str = "write-set-block";
const TURNS_MIN: u64 = 6;
const TURNS_MAX: u64 = 24;
const CRASHES_MAX: u64 = 4;
const CRASH_SPAN: u64 = 24;
const EPOCHS_MAX: u64 = 16;
const TEXT_LARGE_ODDS: u64 = 4;
const TEXT_SMALL_MAX: u64 = 600;
const TEXT_LARGE_MAX: u64 = 40 * 1024;
const RECORD_ODDS: u64 = 3;
const TEMPLATE_ODDS: u64 = 3;
const SEEN_TURNS: u64 = 4;

const POLICY: Policy = Policy {
    codec: Codec::Plain,
    at_risk: AtRisk { max: None },
    seen: Window::Turns(SEEN_TURNS),
    thinking: ThinkingRetention::Session,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Crash {
    KillBefore,
    KillAfter,
    PowerLoss,
    Torn,
}

impl Crash {
    const ALL: [Self; 4] = [Self::KillBefore, Self::KillAfter, Self::PowerLoss, Self::Torn];
}

struct Image {
    cache: Vec<u8>,
    durable: Vec<u8>,
    pending: Vec<(u64, Vec<u8>)>,
    writes: u64,
    crash: Option<(u64, Crash)>,
    dead: bool,
    rng: Rng,
    budget: Vec<String>,
    synced: u64,
    garbled: bool,
    grown: bool,
}

fn put(bytes: &mut Vec<u8>, at: u64, data: &[u8]) {
    let at = usize::try_from(at).expect("a sim file offset fits in memory");
    if bytes.len() < at + data.len() {
        bytes.resize(at + data.len(), 0);
    }
    bytes[at..at + data.len()].copy_from_slice(data);
}

impl Image {
    fn lose_power(&mut self, torn: bool) {
        let mut durable = std::mem::take(&mut self.durable);
        let pending = std::mem::take(&mut self.pending);
        let kept = self.rng.below(pending.len() as u64 + 1) as usize;
        for (number, (at, data)) in pending.iter().enumerate() {
            if !torn {
                if number < kept {
                    put(&mut durable, *at, data);
                }
                continue;
            }
            let mut offset = 0;
            while offset < data.len() {
                let edge = ((*at + offset as u64) / SECTOR + 1) * SECTOR;
                let end = usize::try_from(edge - *at)
                    .unwrap_or(data.len())
                    .clamp(offset + 1, data.len());
                if self.rng.below(2) == 0 {
                    put(&mut durable, *at + offset as u64, &data[offset..end]);
                }
                offset = end;
            }
            if !data.is_empty() && self.rng.below(4) == 0 {
                let index = self.rng.below(data.len() as u64);
                let mut byte = [data[index as usize] ^ 0xa5];
                if byte[0] == data[index as usize] {
                    byte[0] ^= 1;
                }
                put(&mut durable, *at + index, &byte);
                self.garbled = true;
            }
        }
        self.cache = durable.clone();
        self.durable = durable;
    }

    fn reopen(&mut self) {
        self.dead = false;
        self.pending.clear();
        self.durable = self.cache.clone();
    }
}

struct SimFile {
    image: Slot<Image>,
}

impl SimFile {
    fn with<T>(&self, call: impl FnOnce(&mut Image) -> T) -> T {
        let mut image = self
            .image
            .take()
            .expect("the sim gate file is home between calls");
        let answer = call(&mut image);
        self.image.put(image);
        answer
    }
}

struct SimDisk(Arc<SimFile>);

fn dead() -> io::Error {
    io::Error::other("the process holding the gate file died")
}

impl Disk for SimDisk {
    fn size(&self) -> io::Result<u64> {
        self.0.with(|image| {
            if image.dead {
                return Err(dead());
            }
            Ok(image.cache.len() as u64)
        })
    }

    fn read_at(&self, at: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.0.with(|image| {
            if image.dead {
                return Err(dead());
            }
            let from = usize::try_from(at).map_err(io::Error::other)?;
            let bytes = image
                .cache
                .get(from..from + buffer.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "read past the end"))?;
            buffer.copy_from_slice(bytes);
            Ok(())
        })
    }

    fn write_at(&mut self, at: u64, bytes: &[u8], sync: bool) -> io::Result<()> {
        self.0.with(|image| {
            if image.dead {
                return Err(dead());
            }
            let number = image.writes;
            image.writes += 1;
            let crash = image.crash.and_then(|(point, crash)| (point == number).then_some(crash));
            if crash == Some(Crash::KillBefore) {
                image.dead = true;
                return Err(dead());
            }
            if at >= image.cache.len() as u64 && bytes.iter().all(|byte| *byte == 0) {
                image.grown = true;
            }
            put(&mut image.cache, at, bytes);
            image.pending.push((at, bytes.to_vec()));
            if sync {
                image.synced += 1;
                let first = at / BLOCK;
                let last = (at + bytes.len() as u64).saturating_sub(1) / BLOCK;
                let touched = last - first + 1;
                if bytes.len() as u64 <= BLOCK && touched > 1 {
                    image.budget.push(format!(
                        "a {}-byte durable commit at {at} rewrote {touched} blocks",
                        bytes.len()
                    ));
                }
            }
            match crash {
                Some(Crash::PowerLoss) => {
                    image.lose_power(false);
                    image.dead = true;
                    Err(dead())
                }
                Some(Crash::Torn) => {
                    image.lose_power(true);
                    image.dead = true;
                    Err(dead())
                }
                Some(Crash::KillAfter) => {
                    if sync {
                        image.durable = image.cache.clone();
                        image.pending.clear();
                    }
                    image.dead = true;
                    Err(dead())
                }
                _ => {
                    if sync {
                        image.durable = image.cache.clone();
                        image.pending.clear();
                    }
                    Ok(())
                }
            }
        })
    }
}

#[derive(Clone, Default)]
struct Sent {
    bytes: Vec<u8>,
    chunks: Vec<(Hash, Vec<u8>)>,
    uploads: Vec<(Hash, Vec<u8>)>,
}

#[derive(Default)]
struct Model {
    acked: BTreeMap<u64, Sent>,
    uncertain: Option<(u64, Sent)>,
    templates: BTreeMap<Hash, Vec<u8>>,
    records: Option<Vec<u8>>,
    record_uncertain: Option<Vec<u8>>,
    appends: u64,
}

struct Recorder {
    inner: Arc<BlockGates>,
    model: Arc<Slot<Model>>,
    file: Arc<SimFile>,
    syncs: Arc<AtomicU64>,
}

impl Recorder {
    fn note(&self, gate: &Encoded, uploads: &[(Hash, &[u8])], answer: &Result<Head, GateError>) {
        let sent = Sent {
            bytes: gate.bytes.clone(),
            chunks: gate
                .chunks
                .iter()
                .map(|row| (row.hash, row.body.clone()))
                .collect(),
            uploads: uploads
                .iter()
                .map(|(digest, body)| (*digest, body.to_vec()))
                .collect(),
        };
        let mut model = self.model.take().expect("the sim model is home");
        model.appends += 1;
        match answer {
            Ok(head) => {
                for (digest, body) in &sent.uploads {
                    model.templates.entry(*digest).or_insert_with(|| body.clone());
                }
                model.acked.insert(head.last, sent);
                model.uncertain = None;
            }
            Err(GateError::Uncertain | GateError::Backend(_)) => {
                model.uncertain = Some((gate.header.seq, sent));
            }
            Err(GateError::Fenced { .. }) => {}
        }
        self.model.put(model);
    }

    async fn appended(
        &self,
        session: &Session,
        head: Head,
        gate: &Encoded,
        templates: &[Hash],
        uploads: &[(Hash, &[u8])],
    ) -> Result<Head, GateError> {
        let before = self.file.with(|image| image.synced);
        let answer = self
            .inner
            .append_templated(session, head, gate, templates, uploads)
            .await;
        let synced = self.file.with(|image| image.synced) - before;
        self.syncs.fetch_max(synced, Ordering::AcqRel);
        self.note(gate, uploads, &answer);
        answer
    }
}

impl GateStore for Recorder {
    fn keeps_records(&self) -> bool {
        self.inner.keeps_records()
    }

    fn put_record<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.put_record(session, body)
    }

    fn records(&self) -> StoreFuture<'_, Result<Vec<(String, Vec<u8>)>, StoreError>> {
        self.inner.records()
    }

    fn keeps_cells(&self) -> bool {
        self.inner.keeps_cells()
    }

    fn put_cells<'a>(
        &'a self,
        session: &'a Session,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.put_cells(session, body)
    }

    fn cells<'a>(
        &'a self,
        session: &'a Session,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        self.inner.cells(session)
    }

    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.claim(session)
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        self.inner.tip(session)
    }

    fn open<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<nanocode_gatelog::Opened, StoreError>> {
        self.inner.open(session, sink)
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(self.appended(session, head, gate, &[], &[]))
    }

    fn append_templated<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
        templates: &'a [Hash],
        uploads: &'a [(Hash, &'a [u8])],
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(self.appended(session, head, gate, templates, uploads))
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.live(session, sink)
    }

    fn live_after<'a>(
        &'a self,
        session: &'a Session,
        after: u64,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.live_after(session, after, sink)
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.chunks(session, keys, sink)
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        self.inner.template(digest)
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.put_template(digest, body)
    }
}

#[derive(Default)]
struct Gates(Vec<(u64, Vec<u8>)>);

impl LiveSink for Gates {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.0.push((seq, record.to_vec()));
        Ok(())
    }
}

#[derive(Default)]
struct Chunks(Vec<(ChunkKey, Vec<u8>)>);

impl ChunkSink for Chunks {
    fn chunk(&mut self, key: ChunkKey, body: &[u8]) -> Result<(), StoreError> {
        self.0.push((key, body.to_vec()));
        Ok(())
    }
}

fn verify(run: &mut Run, store: &BlockGates, model: &mut Model) {
    let session = Session::new(SESSION);
    run.checked(Invariant::D1);
    let tip = match block_on(store.tip(&session)) {
        Ok(tip) => tip,
        Err(error) => {
            run.fail(Invariant::D1, format!("the reopened gate file's tip: {error}"));
            return;
        }
    };
    let Some(tip) = tip else {
        if let Some((&seq, _)) = model.acked.iter().next() {
            run.fail(
                Invariant::D1,
                format!("acknowledged gate {seq} is gone: the session has no head"),
            );
        }
        return;
    };
    let mut gates = Gates::default();
    if let Err(error) = block_on(store.live(&session, &mut gates)) {
        run.fail(Invariant::D1, format!("the reopened gate file's live gates: {error}"));
        return;
    }
    let read: BTreeMap<u64, Vec<u8>> = gates.0.into_iter().collect();
    for (seq, sent) in &model.acked {
        if *seq < tip.head.first() {
            continue;
        }
        match read.get(seq) {
            Some(bytes) if *bytes == sent.bytes => {}
            Some(_) => run.fail(
                Invariant::D1,
                format!("acknowledged gate {seq} reads back other bytes"),
            ),
            None => run.fail(
                Invariant::D1,
                format!(
                    "acknowledged gate {seq} is missing after reopen (head {})",
                    tip.head.last
                ),
            ),
        }
    }
    let acked_last = model.acked.keys().next_back().copied().unwrap_or(0);
    for (seq, bytes) in &read {
        if model.acked.contains_key(seq) {
            continue;
        }
        match &model.uncertain {
            Some((uncertain, sent)) if uncertain == seq && sent.bytes == *bytes => {
                run.cover("block_uncertain_landed");
                let sent = sent.clone();
                for (digest, body) in &sent.uploads {
                    model.templates.entry(*digest).or_insert_with(|| body.clone());
                }
                model.acked.insert(*seq, sent);
            }
            _ => run.fail(
                Invariant::D1,
                format!("gate {seq} after acknowledged gate {acked_last} was never acknowledged"),
            ),
        }
    }
    if let Some((seq, _)) = model.uncertain.take()
        && !read.contains_key(&seq)
    {
        run.cover("block_uncertain_lost");
    }
    for (seq, sent) in &model.acked {
        if sent.chunks.is_empty() || *seq < tip.head.first() {
            continue;
        }
        run.cover("block_chunked");
        let keys: Vec<ChunkKey> = sent
            .chunks
            .iter()
            .enumerate()
            .map(|(ord, (hash, _))| ChunkKey {
                seq: *seq,
                ord: u32::try_from(ord).expect("a gate's chunk count fits in u32"),
                hash: *hash,
            })
            .collect();
        let mut chunks = Chunks::default();
        match block_on(store.chunks(&session, &keys, &mut chunks)) {
            Ok(()) if chunks.0.iter().map(|(_, body)| body).eq(sent.chunks.iter().map(|(_, body)| body)) => {}
            Ok(()) => run.fail(Invariant::D1, format!("gate {seq}'s chunks read back other bytes")),
            Err(error) => run.fail(Invariant::D1, format!("gate {seq}'s chunks: {error}")),
        }
    }
    for (digest, body) in &model.templates {
        match block_on(store.template(digest)) {
            Ok(Some(read)) if read == *body => {}
            other => run.fail(
                Invariant::D1,
                format!("an acknowledged template reads back {:?}", other.map(|read| read.map(|read| read.len()))),
            ),
        }
    }
    match block_on(store.records()) {
        Ok(records) => {
            let read = records
                .into_iter()
                .find(|(id, _)| id == SESSION)
                .map(|(_, body)| body);
            let uncertain = model.record_uncertain.take();
            if read == model.records {
                if read.is_some() {
                    run.cover("block_record_kept");
                }
            } else if read.is_some() && read == uncertain {
                model.records = read;
            } else {
                run.fail(
                    Invariant::D1,
                    format!(
                        "the session record reads back {:?} bytes, acknowledged {:?}",
                        read.map(|body| body.len()),
                        model.records.as_ref().map(Vec::len)
                    ),
                );
            }
        }
        Err(error) => run.fail(Invariant::D1, format!("the session records: {error}")),
    }
}

fn text(rng: &mut Rng, tag: &str) -> String {
    let len = if rng.below(TEXT_LARGE_ODDS) == 0 {
        rng.range(BLOCK, TEXT_LARGE_MAX)
    } else {
        rng.below(TEXT_SMALL_MAX)
    };
    let mut out = String::with_capacity(len as usize + tag.len());
    out.push_str(tag);
    while (out.len() as u64) < len {
        out.push(char::from(b'a' + rng.below(26) as u8));
    }
    out
}

fn client(turn: u64) -> nanocode_gatelog::ClientId {
    let mut id = [0; nanocode_gatelog::ID_BYTES];
    id[..8].copy_from_slice(&turn.to_le_bytes());
    id[8] = 0xb1;
    id
}

enum Ended {
    Done,
    Crashed,
    Failed(String),
}

fn work(
    rng: &mut Rng,
    store: &Arc<Recorder>,
    model: &Arc<Slot<Model>>,
    next: &mut u64,
    turns: u64,
) -> Ended {
    let session = Session::new(SESSION);
    let mut gate_session = match block_on(GateSession::open(
        Arc::clone(store) as Arc<dyn GateStore>,
        session.clone(),
        POLICY,
    )) {
        Ok(opened) => opened,
        Err(_) if store.file.with(|image| image.dead) => return Ended::Crashed,
        Err(error) => return Ended::Failed(format!("open the gate session: {error}")),
    };
    while *next < turns {
        let turn = *next;
        let crashed = || store.file.with(|image| image.dead);
        let prompt = text(rng, &format!("PROMPT-{turn}-"));
        if let Err(error) = gate_session.input(InputClass::Prompt, client(turn), prompt.as_bytes()) {
            return Ended::Failed(format!("input {turn}: {error}"));
        }
        if rng.below(TEMPLATE_ODDS) == 0 {
            let body = text(rng, &format!("TEMPLATE-{turn}-"));
            if let Err(error) = block_on(gate_session.template(nanocode_gatelog::hash(body.as_bytes()), body.as_bytes())) {
                return if crashed() { Ended::Crashed } else { Ended::Failed(format!("template {turn}: {error}")) };
            }
        }
        let answer = text(rng, &format!("ANSWER-{turn}-"));
        if let Err(error) = block_on(gate_session.output(0, vec![Block::Text(answer)], 0, true)) {
            return if crashed() { Ended::Crashed } else { Ended::Failed(format!("output {turn}: {error}")) };
        }
        match block_on(gate_session.reply(Outcome::Completed)) {
            Ok(_) => {}
            Err(_) if crashed() => return Ended::Crashed,
            Err(error) => return Ended::Failed(format!("reply {turn}: {error}")),
        }
        if let Err(error) = gate_session.published() {
            return Ended::Failed(format!("published {turn}: {error}"));
        }
        *next += 1;
        if rng.below(RECORD_ODDS) == 0 {
            let body = format!("record-{turn}-{}", rng.draw()).into_bytes();
            let written = block_on(store.put_record(&session, &body));
            let mut held = model.take().expect("the sim model is home");
            match written {
                Ok(()) => {
                    held.records = Some(body);
                    held.record_uncertain = None;
                }
                Err(_) => held.record_uncertain = Some(body),
            }
            model.put(held);
            if crashed() {
                return Ended::Crashed;
            }
        }
    }
    Ended::Done
}

pub fn drive(run: &mut Run, _workload: &Workload) {
    let picked = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::Block(*mutation)));
    block_sim::mutate(picked.map_or(block_sim::Mutation::None, Mutation::store));
    let claims_file = Arc::new(SimFile {
        image: Slot::new(Some(Image {
            cache: Vec::new(),
            durable: Vec::new(),
            pending: Vec::new(),
            writes: 0,
            crash: None,
            dead: false,
            rng: Rng::derive(run.seed, "write_set_block_claims_disk"),
            budget: Vec::new(),
            synced: 0,
            garbled: false,
            grown: false,
        })),
    });
    match BlockGates::inline(SimDisk(Arc::clone(&claims_file)), BLOCK, Synchronous::Full) {
        Ok(shared) => {
            let shared: Arc<dyn GateStore> = Arc::new(shared);
            let written = Arc::clone(&claims_file);
            super::claims::check(
                run,
                "write_set_block_claims",
                &|| Arc::clone(&shared),
                &|| written.with(|image| image.writes),
            );
        }
        Err(error) => run.fail(Invariant::D1, format!("open the claims gate file: {error}")),
    }
    let mut rng = Rng::derive(run.seed, "write_set_block");
    let turns = rng.range(TURNS_MIN, TURNS_MAX + 1);
    let crashes = rng.below(CRASHES_MAX + 1);
    let file = Arc::new(SimFile {
        image: Slot::new(Some(Image {
            cache: Vec::new(),
            durable: Vec::new(),
            pending: Vec::new(),
            writes: 0,
            crash: None,
            dead: false,
            rng: Rng::derive(run.seed, "write_set_block_disk"),
            budget: Vec::new(),
            synced: 0,
            garbled: false,
            grown: false,
        })),
    });
    let model = Arc::new(Slot::new(Some(Model::default())));
    let syncs = Arc::new(AtomicU64::new(0));
    let mut next = 0;
    let mut epoch = 0;
    let finished = loop {
        if epoch >= EPOCHS_MAX {
            break Err(format!("the turns did not finish in {EPOCHS_MAX} epochs"));
        }
        let crash = (epoch < crashes).then(|| {
            let at = file.with(|image| image.writes) + rng.below(CRASH_SPAN);
            (at, Crash::ALL[rng.pick(Crash::ALL.len())])
        });
        file.with(|image| {
            image.reopen();
            image.crash = crash;
        });
        epoch += 1;
        let inner = match BlockGates::inline(SimDisk(Arc::clone(&file)), BLOCK, Synchronous::Full) {
            Ok(inner) => Arc::new(inner),
            Err(_) if file.with(|image| image.dead) => continue,
            Err(error) => break Err(format!("reopen the gate file: {error}")),
        };
        if epoch > 1 {
            run.cover("block_reopened");
        }
        let mut held = model.take().expect("the sim model is home");
        verify(run, &inner, &mut held);
        model.put(held);
        let store = Arc::new(Recorder {
            inner: Arc::clone(&inner),
            model: Arc::clone(&model),
            file: Arc::clone(&file),
            syncs: Arc::clone(&syncs),
        });
        match work(&mut rng, &store, &model, &mut next, turns) {
            Ended::Done => {
                file.with(|image| image.crash = None);
                break Ok(());
            }
            Ended::Crashed => {
                run.count("block_crashes", 1);
                if let Some((_, crash)) = crash {
                    run.cover(match crash {
                        Crash::KillBefore => "block_kill_before",
                        Crash::KillAfter => "block_kill_after",
                        Crash::PowerLoss => "block_power_loss",
                        Crash::Torn => "block_torn",
                    });
                }
            }
            Ended::Failed(error) => break Err(error),
        }
    };
    if let Err(error) = finished {
        run.fail(Invariant::D1, error);
    }
    file.with(|image| {
        image.reopen();
        image.crash = None;
    });
    match BlockGates::inline(SimDisk(Arc::clone(&file)), BLOCK, Synchronous::Full) {
        Ok(store) => {
            let mut held = model.take().expect("the sim model is home");
            verify(run, &store, &mut held);
            run.count("block_gates", held.acked.len() as u64);
            run.count("block_appends", held.appends);
            if held.acked.values().any(|sent| sent.bytes.len() as u64 > BLOCK) {
                run.cover("block_multi_block");
            }
            for sent in held.acked.values() {
                run.mix(&sent.bytes);
            }
            model.put(held);
        }
        Err(error) => run.fail(Invariant::D1, format!("the final reopen: {error}")),
    }
    let (budget, garbled, grown, size) = file.with(|image| {
        (
            std::mem::take(&mut image.budget),
            image.garbled,
            image.grown,
            image.cache.len() as u64,
        )
    });
    if garbled {
        run.cover("block_garbled");
    }
    if grown {
        run.cover("block_grown");
    }
    run.count("block_file_bytes", size);
    run.checked(Invariant::D6);
    for message in budget {
        run.fail(Invariant::D6, message);
    }
    let most = syncs.load(Ordering::Acquire);
    if most > 1 {
        run.fail(
            Invariant::D6,
            format!("one gate append issued {most} durable syncs, expected at most 1"),
        );
    }
    block_sim::mutate(block_sim::Mutation::None);
}
