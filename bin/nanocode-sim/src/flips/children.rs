use std::ops::Range;

use nanocode::turnlog::{OneLogOver, ServedStore, ThreadPath};
use nanocode_durability_core::{
    ChildPlace, Decision, DurableFold, Fact, FoldError, Input, InputKind, ModelOut, OwnedFact,
    OwnerId, Seen, StateStore, StoreError, StoredState, commit_fact, fold_facts,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{Run, failed};
use crate::{
    rng::Rng,
    threadscope::{World, driven, flag, raw},
    wiring::Wiring,
};

const SPAWNS: Range<u64> = 1..4;
const REWRITE_PPM: u64 = 500_000;
const SESSION_PPM: u64 = 500_000;
const TURN_PPM: u64 = 500_000;

#[derive(Default)]
pub(super) struct Kids {
    rounds: u64,
    turns: u64,
    spawned: Vec<Kid>,
    wiring: Wiring,
}

impl Kids {
    pub(super) const fn wire(&mut self, wiring: Wiring) {
        self.wiring = wiring;
    }

    pub(super) const fn wiring(&self) -> Wiring {
        self.wiring
    }
}

pub(super) async fn wired(
    over: &OneLogOver,
    wiring: Wiring,
) -> Result<Box<dyn StateStore>, StoreError> {
    match wiring {
        Wiring::Routed => over.states().await,
        Wiring::Served => Ok(match over.served_store().await? {
            ServedStore::Resident(store) => Box::new(store),
            ServedStore::Legacy(store) => Box::new(store),
        }),
        Wiring::Plain => Err(StoreError::NotCommitted(
            "flips opens its facade, never a plain log".to_owned(),
        )),
    }
}

struct Kid {
    id: String,
    said: Vec<u64>,
    pending: Option<Vec<String>>,
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
struct Said {
    said: Vec<u64>,
}

impl DurableFold for Said {
    const FAMILY: &'static str = "sim.child";
    const FORMAT: u32 = 1;
    type Decision = u64;

    fn apply(&mut self, _seq: u64, fact: Seen<'_, u64>) -> Result<(), FoldError> {
        if let Fact::Decision(Decision::Backend(said)) = fact {
            self.said.push(*said);
        }
        Ok(())
    }

    fn request(&self) -> Result<Vec<u8>, FoldError> {
        Ok(Vec::new())
    }
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
struct Resumed {
    said: Vec<u64>,
    pending: Vec<String>,
}

impl DurableFold for Resumed {
    const FAMILY: &'static str = "sim.child.resumed";
    const FORMAT: u32 = 1;
    type Decision = u64;

    fn apply(&mut self, _seq: u64, fact: Seen<'_, u64>) -> Result<(), FoldError> {
        match fact {
            Fact::Decision(Decision::Backend(said)) => self.said.push(*said),
            Fact::Input(input) => self.pending.push(input.turn.clone()),
            Fact::ModelOut(out) => self.pending.retain(|turn| *turn != out.turn),
            _ => {}
        }
        Ok(())
    }

    fn request(&self) -> Result<Vec<u8>, FoldError> {
        Ok(Vec::new())
    }
}

fn unlogged() -> StoreError {
    StoreError::NotCommitted("the facade keeps no fact log".to_owned())
}

async fn spawned(
    states: &dyn StateStore,
    id: &str,
    wiring: Wiring,
) -> Result<ChildPlace, StoreError> {
    match (states.child_scopes(), wiring) {
        (Some(children), _) => children.spawn(id).await,
        (None, Wiring::Served) => Ok(ChildPlace::Parent),
        (None, Wiring::Routed | Wiring::Plain) => Err(StoreError::NotCommitted(
            "the facade's routed state store places no children".to_owned(),
        )),
    }
}

async fn said(states: &dyn StateStore, id: &str, said: u64) -> Result<u64, StoreError> {
    let logs = states.facts().ok_or_else(unlogged)?;
    let scoped = logs.scoped(id, false);
    let fold = fold_facts::<Said>(&*scoped).await?;
    commit_fact(&*scoped, fold, Fact::Decision(Decision::Backend(said))).await?;
    Ok(said)
}

async fn folded(states: &dyn StateStore, id: &str) -> Result<Vec<u64>, StoreError> {
    let logs = states.facts().ok_or_else(unlogged)?;
    let fold = fold_facts::<Said>(&*logs.scoped(id, false)).await?;
    Ok(fold.state().said.clone())
}

async fn session(
    states: &mut dyn StateStore,
    id: &str,
    payload: &str,
) -> Result<StoredState, StoreError> {
    let owned = states.acquire(id, OwnerId::new()).await?;
    states
        .replace(id, &owned.owner, owned.state.revision, payload, &[])
        .await?;
    states.peek(id).await
}

async fn turn(states: &dyn StateStore, id: &str, fact: OwnedFact<u64>) -> Result<(), StoreError> {
    let logs = states.facts().ok_or_else(unlogged)?;
    let scoped = logs.scoped(id, false);
    let fold = fold_facts::<Resumed>(&*scoped).await?;
    commit_fact(&*scoped, fold, fact).await?;
    Ok(())
}

fn spawn(rng: &mut Rng, world: &World, run: &mut Run, states: &dyn StateStore) -> Option<()> {
    let wiring = run.kids.wiring;
    for _ in 0..rng.range(SPAWNS.start, SPAWNS.end) {
        let id = format!("kid-{}", run.kids.spawned.len());
        let place = match driven(world, "a child spawn", spawned(states, &id, wiring))? {
            Ok(place) => place,
            Err(error) => {
                failed(world, run, "a child spawn", &error);
                return None;
            }
        };
        if place != ChildPlace::Parent {
            flag(
                &world.wrong,
                format!("flips: child {id} was placed {place:?}, off its parent's log"),
            );
            return None;
        }
        run.kids.spawned.push(Kid {
            id,
            said: Vec::new(),
            pending: None,
        });
    }
    Some(())
}

fn write(rng: &mut Rng, world: &World, run: &mut Run, states: &dyn StateStore) -> Option<()> {
    for index in 0..run.kids.spawned.len() {
        let fresh = run.kids.spawned[index].said.is_empty();
        if !fresh && !rng.chance(REWRITE_PPM) {
            continue;
        }
        let id = run.kids.spawned[index].id.clone();
        let next = run
            .kids
            .spawned
            .iter()
            .map(|kid| kid.said.len() as u64)
            .sum();
        match driven(world, "a child's fact", said(states, &id, next))? {
            Ok(written) => run.kids.spawned[index].said.push(written),
            Err(error) => {
                failed(world, run, "a child's fact", &error);
                return None;
            }
        }
    }
    Some(())
}

fn next_turn(
    rng: &mut Rng,
    kids: &mut Kids,
    index: usize,
) -> Option<(Vec<String>, OwnedFact<u64>)> {
    let kid = &kids.spawned[index];
    match kid.pending.as_deref() {
        None | Some([]) => {
            if !rng.chance(TURN_PPM) {
                return None;
            }
            let turn = format!("{}-turn-{}", kid.id, kids.turns);
            kids.turns += 1;
            let fact = Fact::Input(Input {
                turn: turn.clone(),
                kind: InputKind::Prompt,
                value: raw(&json!("a child's turn")),
                metadata: raw(&json!(null)),
                hand: None,
                first: None,
                session_id: None,
                item_id: None,
            });
            Some((vec![turn], fact))
        }
        Some([turn, ..]) => {
            if !rng.chance(TURN_PPM) {
                return None;
            }
            let fact = Fact::ModelOut(ModelOut {
                turn: turn.clone(),
                response: raw(&json!("a child's answer")),
                content: None,
                duration_ns: None,
                attempt: None,
                replayed: false,
                time_to_first_event_ns: None,
                time_to_first_output_ns: None,
            });
            Some((Vec::new(), fact))
        }
    }
}

fn kept_session(
    rng: &mut Rng,
    world: &World,
    kids: &mut Kids,
    index: usize,
    states: &mut dyn StateStore,
) -> Option<()> {
    let id = kids.spawned[index].id.clone();
    let fresh = kids.spawned[index].pending.is_none();
    if !fresh && !rng.chance(SESSION_PPM) {
        return Some(());
    }
    let payload = format!("{id} at round {}", kids.rounds);
    match driven(world, "a child's session", session(states, &id, &payload))? {
        Ok(stored) if stored.payload.as_deref() == Some(payload.as_str()) => {
            kids.spawned[index].pending.get_or_insert_with(Vec::new);
            Some(())
        }
        Ok(stored) => {
            flag(
                &world.wrong,
                format!("flips: child {id}'s session reads {stored:?} after it wrote {payload}"),
            );
            None
        }
        Err(error) => {
            flag(
                &world.wrong,
                format!("flips: child {id}'s session answers {error}"),
            );
            None
        }
    }
}

fn kept_turn(
    rng: &mut Rng,
    world: &World,
    kids: &mut Kids,
    index: usize,
    states: &dyn StateStore,
) -> Option<()> {
    let Some((pending, fact)) = next_turn(rng, kids, index) else {
        return Some(());
    };
    let id = kids.spawned[index].id.clone();
    if let Err(error) = driven(world, "a child's turn", turn(states, &id, fact))? {
        flag(
            &world.wrong,
            format!("flips: child {id}'s turn fact answers {error}"),
        );
        return None;
    }
    kids.spawned[index].pending = Some(pending);
    Some(())
}

fn sessions(
    rng: &mut Rng,
    world: &World,
    kids: &mut Kids,
    states: &mut dyn StateStore,
) -> Option<()> {
    for index in 0..kids.spawned.len() {
        kept_session(rng, world, kids, index, states)?;
        kept_turn(rng, world, kids, index, states)?;
    }
    Some(())
}

fn agree(world: &World, run: &Run, states: &dyn StateStore) -> Option<()> {
    for kid in &run.kids.spawned {
        match driven(world, "a child's fold", folded(states, &kid.id))? {
            Ok(said) if said == kid.said => {}
            Ok(said) => {
                flag(
                    &world.wrong,
                    format!(
                        "flips: child {} folds {} acknowledged facts as {}",
                        kid.id,
                        kid.said.len(),
                        said.len()
                    ),
                );
                return None;
            }
            Err(error) => {
                failed(world, run, "a child's fold", &error);
                return None;
            }
        }
    }
    Some(())
}

pub(super) fn round(rng: &mut Rng, world: &World, run: &mut Run) -> Option<()> {
    if run.kids.wiring() == Wiring::Routed && run.over.path() != ThreadPath::Resident {
        return Some(());
    }
    let wired = wired(&run.over, run.kids.wiring);
    let mut states = match driven(world, "a child store", wired)? {
        Ok(states) => states,
        Err(error) => {
            failed(world, run, "the child store", &error);
            return None;
        }
    };
    agree(world, run, &*states)?;
    run.kids.rounds += 1;
    spawn(rng, world, run, &*states)?;
    write(rng, world, run, &*states)?;
    sessions(rng, world, &mut run.kids, &mut *states)?;
    if let Err(error) = driven(world, "a child store flush", states.flush())? {
        failed(world, run, "the child store flush", &error);
        return None;
    }
    Some(())
}
