use std::{collections::BTreeSet, sync::Arc};

use nanocode_agent_core::HarnessFamily;
use nanocode_durability::{
    Error, Result, SessionStore, Unfinished,
    facts::{Fact, Marker},
};
use nanocode_gatelog::Session;
use nanocode_gates::{
    Extract, GateConfig, SharedGates,
    cells::Cells,
    migrate::{SEED_TURN, Seed, Seeded, seed_session},
};
use nanocode_tool_host::code_mode::CellJournalSink;
use nanocode_turnlog::Effects;

use crate::cell_journals::DurableCellJournals;
use crate::gate_sessions::{Builtin, POLICY};

async fn cells(old: &SessionStore, session_id: &str) -> Result<Cells> {
    let journals = DurableCellJournals::new(old.shared_store());
    let loaded = journals
        .load(session_id)
        .await
        .map_err(Error::InvalidState)?;
    let stored = journals
        .load_stored(session_id)
        .await
        .map_err(Error::InvalidState)?;
    Ok(Cells::of(loaded, stored))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Migrated {
    Seeded,
    Recorded,
    Done,
    Diverged,
    Unsupported(HarnessFamily),
}

pub async fn migrate_sessions(
    old: &SessionStore,
    gates: &SharedGates,
    extract: &(dyn Fn(&HarnessFamily) -> Option<Arc<dyn Extract>> + Sync),
) -> Result<Vec<(String, Migrated)>> {
    if !gates.keeps_records() {
        return Err(Error::InvalidState(
            "this gate store keeps no session records, so migrated sessions would not list"
                .to_owned(),
        ));
    }
    let recorded: BTreeSet<String> = gates
        .records()
        .await?
        .into_iter()
        .map(|(session, _)| session)
        .collect();
    let mut sessions = old.list_page(None, usize::MAX, |_| true).await?;
    sessions.sort_by(|left, right| left.record.session_id.cmp(&right.record.session_id));
    let mut migrated = Vec::with_capacity(sessions.len());
    for listed in sessions {
        let id = listed.record.session_id.clone();
        if recorded.contains(&id) {
            migrated.push((id, Migrated::Done));
            continue;
        }
        let family = listed.record.family();
        let Some(extract) = extract(&family) else {
            migrated.push((id, Migrated::Unsupported(family)));
            continue;
        };
        let stored = old.load(&id).await?;
        let (settled, unfinished) = match old.unfinished(&stored).await? {
            None => (Vec::new(), Vec::new()),
            Some(Unfinished::Seeded { settled, facts, .. }) => (settled, facts),
            Some(Unfinished::Unsupported) => {
                migrated.push((id, Migrated::Unsupported(family)));
                continue;
            }
        };
        let mut cells = cells(old, &id).await?;
        if !cells.is_empty() {
            if !gates.keeps_cells() {
                migrated.push((id, Migrated::Unsupported(family)));
                continue;
            }
            cells
                .put(&**gates, &Session::new(&id))
                .await
                .map_err(Error::InvalidState)?;
        }
        let prompted = old.seed_turns(&id).await?;
        let turn = match prompted.last() {
            Some(Fact::Marker(Marker::Status { turn, .. })) => turn.clone(),
            _ => SEED_TURN.to_owned(),
        };
        let Some(mut facts) = stored.seed_facts(&turn, &prompted)? else {
            migrated.push((id, Migrated::Unsupported(family)));
            continue;
        };
        facts.extend(settled);
        let config = Arc::new(GateConfig {
            store: Arc::clone(gates),
            policy: POLICY,
            extract,
            tools: Arc::new(Builtin(Effects::builtin())),
            workspace: None,
        });
        let seed = Seed {
            session_id: id.clone(),
            summary: stored.listed_summary()?,
            turn,
            facts,
            prompted,
            unfinished,
        };
        let seeded = match seed_session(config, seed).await? {
            Seeded::Written => Migrated::Seeded,
            Seeded::Recorded => Migrated::Recorded,
        };
        migrated.push((id, seeded));
    }
    assert_eq!(
        migrated.len(),
        migrated.capacity(),
        "every listed session is answered"
    );
    Ok(migrated)
}
