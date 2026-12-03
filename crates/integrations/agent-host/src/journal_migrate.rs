use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::UNIX_EPOCH,
};

use nanocode_agent_core::HarnessFamily;
use nanocode_durability::{Error, Result, SessionStore};
use nanocode_gates::{Extract, SharedGates};
use nanocode_store_jsonl::{JsonlStore, JsonlSync};

use crate::gate_migrate::{Migrated, migrate_sessions};

const JOURNAL: &str = "sessions";
const LEGACY: &str = "sessions.jsonl";
const SESSION_FILES: [&str; 2] = [".jsonl", ".jsonl.zst"];
const WRITING: &str = "writing";

#[derive(Debug, PartialEq, Eq)]
struct Seen {
    name: String,
    len: u64,
    modified: u128,
}

fn unreadable(path: &Path, error: &std::io::Error) -> Error {
    Error::InvalidState(format!("{}: {error}", path.display()))
}

fn seen(path: &Path, name: String) -> Result<Seen> {
    let metadata = std::fs::metadata(path).map_err(|error| unreadable(path, &error))?;
    let modified = metadata
        .modified()
        .map_err(|error| unreadable(path, &error))?
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    Ok(Seen {
        name,
        len: metadata.len(),
        modified,
    })
}

fn journal(home: &Path) -> Result<Vec<Seen>> {
    let mut files = Vec::new();
    let legacy = home.join(LEGACY);
    if legacy.is_file() {
        files.push(seen(&legacy, LEGACY.to_owned())?);
    }
    let directory = home.join(JOURNAL);
    if directory.is_dir() {
        let entries =
            std::fs::read_dir(&directory).map_err(|error| unreadable(&directory, &error))?;
        for entry in entries {
            let entry = entry.map_err(|error| unreadable(&directory, &error))?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if name.starts_with('.') || !SESSION_FILES.iter().any(|suffix| name.ends_with(suffix)) {
                continue;
            }
            files.push(seen(&entry.path(), format!("{JOURNAL}/{name}"))?);
        }
    }
    files.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(files)
}

fn line(seen: &Seen) -> String {
    format!("{} {} {}\n", seen.len, seen.modified, seen.name)
}

fn parsed(line: &str) -> Option<Seen> {
    let mut fields = line.splitn(3, ' ');
    Some(Seen {
        len: fields.next()?.parse().ok()?,
        modified: fields.next()?.parse().ok()?,
        name: fields.next()?.to_owned(),
    })
}

fn recorded(marker: &Path) -> Option<Vec<Seen>> {
    let text = std::fs::read_to_string(marker).ok()?;
    text.lines().map(parsed).collect()
}

fn write_marker(marker: &Path, files: &[Seen]) -> Result<()> {
    let body: String = files.iter().map(line).collect();
    let mut name = marker.file_name().unwrap_or_default().to_os_string();
    name.push(".");
    name.push(WRITING);
    let writing: PathBuf = marker.with_file_name(name);
    std::fs::write(&writing, body).map_err(|error| unreadable(&writing, &error))?;
    std::fs::rename(&writing, marker).map_err(|error| unreadable(marker, &error))
}

fn session_of(name: &str) -> Option<&str> {
    let file = name.strip_prefix(JOURNAL)?.strip_prefix('/')?;
    SESSION_FILES
        .iter()
        .find_map(|suffix| file.strip_suffix(suffix))
}

pub async fn migrate_journal(
    home: &Path,
    gates: &SharedGates,
    marker: &Path,
    extract: &(dyn Fn(&HarnessFamily) -> Option<Arc<dyn Extract>> + Sync),
    formats: &(dyn Fn(&SessionStore) -> Result<()> + Sync),
) -> Result<Vec<(String, Migrated)>> {
    let before = journal(home)?;
    if before.is_empty() {
        return Ok(Vec::new());
    }
    let marked = recorded(marker);
    let trusted =
        marked.is_some() && crate::sim::mutated(crate::sim::Mutation::MigrateMarkerTrusted);
    if trusted || marked.as_ref() == Some(&before) {
        return Ok(Vec::new());
    }
    let changed: Vec<&str> = before
        .iter()
        .filter(|file| {
            marked.as_ref().is_some_and(|marked| {
                marked
                    .iter()
                    .any(|seen| seen.name == file.name && seen != *file)
            })
        })
        .filter_map(|file| session_of(&file.name))
        .collect();
    let old = SessionStore::new(JsonlStore::open_home_in_background_with(
        home,
        JsonlSync::Flush,
    )?)?;
    formats(&old)?;
    let mut migrated = migrate_sessions(&old, gates, extract).await?;
    old.flush().await?;
    drop(old);
    for (session, outcome) in &mut migrated {
        if *outcome == Migrated::Done && changed.contains(&session.as_str()) {
            *outcome = Migrated::Diverged;
        }
    }
    write_marker(marker, &journal(home)?)?;
    Ok(migrated)
}
