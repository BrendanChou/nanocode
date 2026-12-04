use std::{collections::BTreeMap, ops::Range, sync::Arc};

use nanocode_durability_core::{
    Append, DurableFold, FactLog, FoldError, Input, InputKind, OwnedFact,
    Replay, Seen, Snapshot, StoreError, StoreFuture, StoredFact,
    commit_fact, fold_facts, Fact,
};
use nanocode_sync::Atom;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::rng::Rng;
use crate::threadscope::{ThreadScopeStats, World, driven, flag};

const OPS: Range<u64> = 40..160;
const STATES: u64 = 3;
const REOPEN_PPM: u64 = 60_000;

struct MemoryFactLog {
    facts: Atom<Vec<(u64, StoredFact)>>,
    next: std::sync::atomic::AtomicU64,
}

impl MemoryFactLog {
    fn new() -> Self {
        Self { facts: Atom::new(Vec::new()), next: std::sync::atomic::AtomicU64::new(1) }
    }
}

impl FactLog for MemoryFactLog {
    fn replay(&self) -> StoreFuture<'_, Result<Replay, StoreError>> {
        Box::pin(async {
            let facts = self.facts.read(Clone::clone);
            Ok(Replay { snapshot: None, facts, blobs: BTreeMap::new() })
        })
    }
    fn append(&self, after: u64, write: Append) -> StoreFuture<'_, Result<u64, StoreError>> {
        Box::pin(async move {
            let unseen: Vec<_> = self.facts.read(|f| {
                f.iter().filter(|(seq, _)| *seq > after).cloned().collect()
            });
            let replay = Replay { snapshot: None, facts: unseen, blobs: BTreeMap::new() };
            let mut sink = MemSink { next: &self.next, buf: Vec::new() };
            let seq = write(replay, &mut sink)
                .map_err(|e| StoreError::Backend(format!("append: {e}")))?;
            for item in sink.buf.drain(..) {
                self.facts.update(|f| f.push(item.clone()));
            }
            Ok(seq)
        })
    }
    fn logs_facts(&self) -> StoreFuture<'_, Result<bool, StoreError>> {
        Box::pin(async { Ok(true) })
    }
}

struct MemSink<'a> {
    next: &'a std::sync::atomic::AtomicU64,
    buf: Vec<(u64, StoredFact)>,
}

impl nanocode_durability_core::FactSink for MemSink<'_> {
    fn next(&self) -> u64 { self.next.load(std::sync::atomic::Ordering::SeqCst) }
    fn put_blob(&mut self, _: &nanocode_durability_core::Digest, _: &RawValue) -> Result<(), FoldError> { Ok(()) }
    fn put_interned(&mut self, _: &nanocode_durability_core::Digest, _: &RawValue) -> Result<(), FoldError> { Ok(()) }
    fn append(&mut self, fact: StoredFact) -> Result<u64, FoldError> {
        let seq = self.next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.buf.push((seq, fact));
        Ok(seq)
    }
    fn cache_due(&self) -> bool { false }
    fn values(&self) -> Option<&nanocode_durability_core::Values> { None }
    fn cache(&mut self, _: &Snapshot) -> Result<Vec<(u64, StoredFact)>, FoldError> { Ok(Vec::new()) }
}

struct SharedStore { logs: Atom<BTreeMap<String, Arc<MemoryFactLog>>> }
impl SharedStore {
    fn new() -> Self { Self { logs: Atom::new(BTreeMap::new()) } }
    fn log(&self, state: &str) -> Arc<MemoryFactLog> {
        self.logs.update(|m| m.entry(state.to_owned()).or_insert_with(|| Arc::new(MemoryFactLog::new())).clone())
    }
}

#[derive(Clone, Default)]
struct Oracle { counts: BTreeMap<String, u64> }

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
struct TrackerFold { count: u64 }
impl DurableFold for TrackerFold {
    const FAMILY: &'static str = "sim.store_tracker";
    const FORMAT: u32 = 1;
    type Decision = u64;
    fn apply(&mut self, _: u64, _: Seen<'_, u64>) -> Result<(), FoldError> { self.count += 1; Ok(()) }
    fn request(&self) -> Result<Vec<u8>, FoldError> { Ok(Vec::new()) }
}

fn raw(text: &str) -> Box<RawValue> { serde_json::value::to_raw_value(text).expect("raw") }

fn fact_for(rng: &mut Rng, state: &str, id: u64) -> OwnedFact<u64> {
    Fact::Input(Input {
        turn: format!("t{id}"), kind: InputKind::Prompt,
        value: raw(&format!("f-{state}-{id}-{}", rng.below(1000))),
        metadata: raw("null"), hand: None, first: None, session_id: None, item_id: None,
    })
}

struct Sides { store: Arc<SharedStore>, oracle: Oracle }

fn op(rng: &mut Rng, world: &World, sides: &mut Sides, id: u64) -> Option<()> {
    let state = format!("s{}", rng.below(STATES));
    let log = sides.store.log(&state);
    match rng.below(2) {
        0 => {
            let fact = fact_for(rng, &state, id);
            let fold = match driven(world, "a fold", fold_facts::<TrackerFold>(&*log))? {
                Ok(f) => f,
                Err(e) => { flag(&world.wrong, format!("store: fold: {e}")); return None; }
            };
            match driven(world, "a commit", commit_fact(&*log, fold, fact))? {
                Ok((nf, _)) => {
                    *sides.oracle.counts.entry(state.clone()).or_default() += 1;
                    let oc = sides.oracle.counts[&state];
                    if nf.state().count != oc {
                        flag(&world.wrong, format!("store: count {}/oracle {} {state}", nf.state().count, oc));
                        return None;
                    }
                }
                Err(e) => { flag(&world.wrong, format!("store: commit: {e}")); return None; }
            }
        }
        _ => {
            match driven(world, "a fold", fold_facts::<TrackerFold>(&*log))? {
                Ok(f) => {
                    let oc = sides.oracle.counts.get(&state).copied().unwrap_or(0);
                    if f.state().count != oc {
                        flag(&world.wrong, format!("store: refold {}/oracle {} {state}", f.state().count, oc));
                        return None;
                    }
                }
                Err(e) => { flag(&world.wrong, format!("store: refold: {e}")); return None; }
            }
        }
    }
    Some(())
}

pub(crate) fn run(rng: &mut Rng, world: &World, stats: &mut ThreadScopeStats) {
    let store = Arc::new(SharedStore::new());
    let mut sides = Sides { store, oracle: Oracle::default() };
    for step in 0..rng.range(OPS.start, OPS.end) {
        if rng.chance(REOPEN_PPM) { stats.store_reopens += 1; continue; }
        stats.store_ops += 1;
        if op(rng, world, &mut sides, step).is_none() { return; }
        if world.wrong.read(Option::is_some) { return; }
    }
}

