use std::{collections::BTreeMap, ops::Range, sync::Arc};

use nanocode_durability_core::{
    Append, DurableFold, FactLog, FoldError, Folded, Input, InputKind, OwnedFact,
    Replay, Seen, Snapshot, StoreError, StoreFuture, StoredFact, VALUE_INLINE_BYTES,
    commit_fact, fold_facts, Fact,
};
use nanocode_sync::Atom;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::rng::Rng;
use crate::threadscope::{World, driven, flag};

const SESSION: &str = "growth";
const TURNS: Range<u64> = 12..25;
const GROWTH: u64 = 4;
const WINDOW: u64 = 4;
const STEPS: Range<u64> = 2..6;
const TEXT_BYTES: Range<u64> = 64..1_025;
const GROWTH_MAX: u64 = 2;

struct Plan { steps: u64, text: usize, blob: usize }

struct MemoryFactLog {
    facts: Atom<Vec<(u64, StoredFact)>>,
    next: std::sync::atomic::AtomicU64,
}

impl MemoryFactLog {
    fn new() -> Self {
        Self { facts: Atom::new(Vec::new()), next: std::sync::atomic::AtomicU64::new(1) }
    }
    fn fact_count(&self) -> u64 { self.facts.read(|f| f.len() as u64) }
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
            let unseen: Vec<_> = self.facts.read(|f|
                f.iter().filter(|(seq, _)| *seq > after).cloned().collect()
            );
            let replay = Replay { snapshot: None, facts: unseen, blobs: BTreeMap::new() };
            let mut sink = GSink { next: &self.next, buf: Vec::new() };
            let seq = write(replay, &mut sink).map_err(|e| StoreError::Backend(format!("{e}")))?;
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

struct GSink<'a> { next: &'a std::sync::atomic::AtomicU64, buf: Vec<(u64, StoredFact)> }
impl nanocode_durability_core::FactSink for GSink<'_> {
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

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
struct Tally { facts: u64, bytes: u64 }
impl DurableFold for Tally {
    const FAMILY: &'static str = "sim.growth_tally";
    const FORMAT: u32 = 1;
    type Decision = u64;
    fn apply(&mut self, _: u64, fact: Seen<'_, u64>) -> Result<(), FoldError> {
        self.facts += 1;
        if let Fact::Input(_) = fact { self.bytes += 64; }
        Ok(())
    }
    fn request(&self) -> Result<Vec<u8>, FoldError> { Ok(Vec::new()) }
}

fn raw(text: &str) -> Box<RawValue> { serde_json::value::to_raw_value(text).expect("raw") }

fn text_content(turn: u64, step: u64, bytes: usize) -> String {
    let head = format!("{turn}/{step}:");
    format!("{head}{}", "x".repeat(bytes.saturating_sub(head.len())))
}

fn input(turn: u64, step: u64, bytes: usize) -> OwnedFact<u64> {
    Fact::Input(Input {
        turn: format!("g{turn}"), kind: InputKind::Prompt,
        value: raw(&serde_json::json!(text_content(turn, step, bytes)).to_string()),
        metadata: raw("null"), hand: None, first: None, session_id: None, item_id: None,
    })
}

struct Live { log: Arc<MemoryFactLog>, fold: Option<Folded<Tally>> }

fn open_live(world: &World) -> Option<Result<Live, String>> {
    let log = Arc::new(MemoryFactLog::new());
    let fold = match driven(world, "a session fold", fold_facts::<Tally>(&*log))? {
        Ok(f) => f,
        Err(e) => return Some(Err(format!("the session folds: {e}"))),
    };
    Some(Ok(Live { log, fold: Some(fold) }))
}

fn do_turn(world: &World, live: &mut Live, plan: &Plan, at: u64) -> Option<Result<(), String>> {
    let mut fold = match live.fold.take() {
        Some(f) => f, None => return Some(Err("fold in use".to_owned())),
    };
    for step in 1..=plan.steps {
        match driven(world, "a commit", commit_fact(&*live.log, fold, input(at, step, plan.text)))? {
            Ok((nf, _)) => fold = nf,
            Err(e) => return Some(Err(format!("turn g{at} fact: {e}"))),
        }
    }
    match driven(world, "a commit", commit_fact(&*live.log, fold, input(at, 0, plan.blob)))? {
        Ok((nf, _)) => fold = nf,
        Err(e) => return Some(Err(format!("turn g{at} blob: {e}"))),
    }
    live.fold = Some(fold);
    Some(Ok(()))
}

fn turns(world: &World, live: &mut Live, plan: &Plan, from: u64, to: u64) -> Option<()> {
    for at in from..to {
        match do_turn(world, live, plan, at)? {
            Ok(()) => {}
            Err(e) => { flag(&world.wrong, format!("growth: {e}")); return None; }
        }
        if world.wrong.read(Option::is_some) { return None; }
    }
    Some(())
}

#[derive(Clone, Copy, Debug, Default)]
struct Point { facts_per_turn: u64, cold_facts: u64 }

fn measured(world: &World, live: &mut Live, plan: &Plan, through: u64) -> Option<Point> {
    let before = live.log.fact_count();
    turns(world, live, plan, through - WINDOW, through)?;
    let after = live.log.fact_count();
    let facts_per_turn = (after - before) / WINDOW;
    let cold = Arc::new(MemoryFactLog::new());
    let held = live.log.facts.read(Clone::clone);
    for item in held { let cloned = item.clone(); cold.facts.update(|f| f.push(cloned.clone())); }
    let _ = driven(world, "a cold fold", fold_facts::<Tally>(&*cold))?;
    Some(Point { facts_per_turn, cold_facts: cold.fact_count() })
}

fn compare(world: &World, at: u64, first: Point, later: Point) {
    let pairs = [
        ("facts per turn", first.facts_per_turn, later.facts_per_turn),
        ("cold facts", first.cold_facts, later.cold_facts),
    ];
    for (what, before, after) in pairs {
        if before > 0 && after > before * GROWTH_MAX {
            flag(&world.wrong, format!("growth: {what} grow from {before} at {at} to {after} at {}", at * GROWTH));
            return;
        }
    }
}

pub(crate) fn run(rng: &mut Rng, world: &World) {
    let mut live = match open_live(world) {
        Some(Ok(l)) => l, Some(Err(e)) => { flag(&world.wrong, format!("growth: {e}")); return; }
        None => return,
    };
    let plan = Plan {
        steps: rng.range(STEPS.start, STEPS.end),
        text: usize::try_from(rng.range(TEXT_BYTES.start, TEXT_BYTES.end)).expect("fits"),
        blob: VALUE_INLINE_BYTES + usize::try_from(rng.below(1_024)).expect("fits"),
    };
    let at = rng.range(TURNS.start, TURNS.end);
    if turns(world, &mut live, &plan, 0, at - WINDOW).is_none() { return; }
    let Some(first) = measured(world, &mut live, &plan, at) else { return; };
    if turns(world, &mut live, &plan, at, at * GROWTH - WINDOW).is_none() { return; }
    let Some(later) = measured(world, &mut live, &plan, at * GROWTH) else { return; };
    compare(world, at, first, later);
}
