use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    ops::Range,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use nanocode::turnlog::{Compaction, Extension, LogHost, tagged_row};
use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_sync::Atom;

use super::reads::Reads;

const SLOT_BYTES: u64 = 17;
const SNAPSHOT_TAG: char = 's';

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Absent = 0,
    Row = 1,
    Snapshot = 2,
}

#[derive(Clone, Copy)]
struct Slot {
    offset: u64,
    length: u64,
    kind: Kind,
}

#[derive(Clone, Copy, Default)]
struct Tail {
    end: u64,
    snapshot: Option<u64>,
    data_bytes: u64,
}

struct Files {
    data: File,
    slots: File,
}

pub(crate) struct DiskLog {
    root: PathBuf,
    row_bytes_max: u64,
    largest: Arc<AtomicU64>,
    reads: Arc<Reads>,
    tails: Atom<BTreeMap<String, Tail>>,
}

fn failed(what: &str, error: &std::io::Error) -> StoreError {
    StoreError::Backend(format!("disk log {what}: {error}"))
}

fn kind_of(body: &str) -> Kind {
    match tagged_row(body).ok().and_then(|row| row.chars().next()) {
        Some(SNAPSHOT_TAG) => Kind::Snapshot,
        _ => Kind::Row,
    }
}

fn decode(bytes: &[u8]) -> Slot {
    let mut offset = [0_u8; 8];
    let mut length = [0_u8; 8];
    offset.copy_from_slice(&bytes[..8]);
    length.copy_from_slice(&bytes[8..16]);
    let kind = match bytes[16] {
        1 => Kind::Row,
        2 => Kind::Snapshot,
        _ => Kind::Absent,
    };
    Slot {
        offset: u64::from_le_bytes(offset),
        length: u64::from_le_bytes(length),
        kind,
    }
}

fn encode(slot: Slot) -> [u8; 17] {
    let mut bytes = [0_u8; 17];
    bytes[..8].copy_from_slice(&slot.offset.to_le_bytes());
    bytes[8..16].copy_from_slice(&slot.length.to_le_bytes());
    bytes[16] = slot.kind as u8;
    bytes
}

fn bytes(count: u64) -> usize {
    usize::try_from(count).expect("a disk log span fits in memory")
}

impl Files {
    fn slots(&self, range: Range<u64>) -> Result<Vec<Slot>, StoreError> {
        let mut raw = vec![0_u8; bytes((range.end - range.start) * SLOT_BYTES)];
        let mut read = 0_usize;
        while read < raw.len() {
            let at = range.start * SLOT_BYTES + read as u64;
            match self.slots.read_at(&mut raw[read..], at) {
                Ok(0) => break,
                Ok(count) => read += count,
                Err(error) => return Err(failed("slot read", &error)),
            }
        }
        let slots: Vec<Slot> = raw.chunks_exact(bytes(SLOT_BYTES)).map(decode).collect();
        assert_eq!(
            slots.len() as u64,
            range.end - range.start,
            "one slot per seq"
        );
        Ok(slots)
    }

    fn slot(&self, seq: u64) -> Result<Slot, StoreError> {
        let slots = self.slots(seq..seq + 1)?;
        Ok(slots[0])
    }

    fn put_slot(&self, seq: u64, slot: Slot) -> Result<(), StoreError> {
        self.slots
            .write_all_at(&encode(slot), seq * SLOT_BYTES)
            .map_err(|error| failed("slot write", &error))
    }

    fn clear(&self, range: Range<u64>) -> Result<(), StoreError> {
        if range.is_empty() {
            return Ok(());
        }
        let zeros = vec![0_u8; bytes((range.end - range.start) * SLOT_BYTES)];
        self.slots
            .write_all_at(&zeros, range.start * SLOT_BYTES)
            .map_err(|error| failed("slot clear", &error))
    }

    fn body(&self, slot: Slot) -> Result<String, StoreError> {
        assert!(slot.kind != Kind::Absent, "only a present slot has a body");
        let mut body = vec![0_u8; bytes(slot.length)];
        self.data
            .read_exact_at(&mut body, slot.offset)
            .map_err(|error| failed("row read", &error))?;
        String::from_utf8(body)
            .map_err(|error| StoreError::Backend(format!("disk log row: {error}")))
    }

    fn write(&self, tail: &mut Tail, seq: u64, body: &str) -> Result<(), StoreError> {
        self.data
            .write_all_at(body.as_bytes(), tail.data_bytes)
            .map_err(|error| failed("row write", &error))?;
        let kind = kind_of(body);
        self.put_slot(
            seq,
            Slot {
                offset: tail.data_bytes,
                length: body.len() as u64,
                kind,
            },
        )?;
        tail.data_bytes += body.len() as u64;
        tail.end = tail.end.max(seq + 1);
        if kind == Kind::Snapshot {
            tail.snapshot = Some(tail.snapshot.map_or(seq, |snapshot| snapshot.max(seq)));
        }
        Ok(())
    }

    fn latest_snapshot(&self, end: u64) -> Result<Option<u64>, StoreError> {
        let slots = self.slots(0..end)?;
        Ok(slots
            .iter()
            .rposition(|slot| slot.kind == Kind::Snapshot)
            .map(|at| at as u64))
    }
}

impl DiskLog {
    pub(crate) fn new(
        root: PathBuf,
        row_bytes_max: u64,
        largest: Arc<AtomicU64>,
        reads: Arc<Reads>,
    ) -> Result<Self, String> {
        std::fs::create_dir_all(&root).map_err(|error| format!("disk log dir: {error}"))?;
        assert!(row_bytes_max > 0, "a row holds bytes");
        Ok(Self {
            root,
            row_bytes_max,
            largest,
            reads,
            tails: Atom::new(BTreeMap::new()),
        })
    }

    fn files(&self, scope: &str) -> Result<Files, StoreError> {
        let name: String = scope.bytes().map(|byte| format!("{byte:02x}")).collect();
        let open = |suffix: &str| {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(self.root.join(format!("{name}.{suffix}")))
                .map_err(|error| failed("open", &error))
        };
        Ok(Files {
            data: open("rows")?,
            slots: open("slots")?,
        })
    }

    fn tail(&self, scope: &str) -> Tail {
        self.tails
            .read(|tails| tails.get(scope).copied().unwrap_or_default())
    }

    fn rows(&self, scope: &str, from: u64, to: u64) -> Result<Vec<(u64, String)>, StoreError> {
        let end = to.min(self.tail(scope).end);
        if from >= end {
            return Ok(Vec::new());
        }
        let files = self.files(scope)?;
        let mut rows = Vec::new();
        for (seq, slot) in (from..end).zip(files.slots(from..end)?) {
            if slot.kind != Kind::Absent {
                rows.push((seq, files.body(slot)?));
            }
        }
        assert!(
            rows.len() as u64 <= end - from,
            "a scan returns at most one row per seq"
        );
        Ok(rows)
    }

    fn appended(
        &self,
        scope: &str,
        rows: &[(u64, String)],
        compaction: &Compaction<'_>,
    ) -> Result<(), StoreError> {
        let files = self.files(scope)?;
        let mut tail = self.tail(scope);
        for (seq, _) in rows {
            if *seq < tail.end && files.slot(*seq)?.kind != Kind::Absent {
                return Err(StoreError::Fenced);
            }
        }
        for (seq, body) in rows.iter().chain(compaction.archived) {
            self.largest.fetch_max(body.len() as u64, Ordering::AcqRel);
            self.reads.wrote(body.len() as u64);
            files.write(&mut tail, *seq, body)?;
        }
        let mut removed_snapshot = false;
        for range in std::iter::once(&compaction.dropped).chain(compaction.superseded) {
            let range = range.start.min(tail.end)..range.end.min(tail.end);
            removed_snapshot |= tail.snapshot.is_some_and(|seq| range.contains(&seq));
            files.clear(range)?;
        }
        if removed_snapshot {
            tail.snapshot = files.latest_snapshot(tail.end)?;
        }
        self.tails.update(|tails| {
            tails.insert(scope.to_owned(), tail);
        });
        Ok(())
    }

    fn extended(&self, scope: &str, extension: Extension<'_>) -> Result<(), StoreError> {
        let files = self.files(scope)?;
        let mut tail = self.tail(scope);
        if extension.seq < tail.end && files.slot(extension.seq)?.kind != Kind::Absent {
            return Err(StoreError::Fenced);
        }
        if extension.row >= tail.end {
            return Err(StoreError::Fenced);
        }
        let slot = files.slot(extension.row)?;
        if slot.kind == Kind::Absent {
            return Err(StoreError::Fenced);
        }
        let mut body = files.body(slot)?;
        let Some(kept) = body.len().checked_sub(extension.cut) else {
            return Err(StoreError::Backend(format!(
                "turn log row {} is shorter than its {}-byte seal",
                extension.row, extension.cut
            )));
        };
        body.truncate(kept);
        body.push_str(extension.tail);
        files.clear(extension.row..extension.row + 1)?;
        let moved_snapshot = tail.snapshot == Some(extension.row);
        self.largest.fetch_max(body.len() as u64, Ordering::AcqRel);
        self.reads.wrote(body.len() as u64);
        files.write(&mut tail, extension.seq, &body)?;
        if moved_snapshot {
            tail.snapshot = files.latest_snapshot(tail.end)?;
        }
        self.tails.update(|tails| {
            tails.insert(scope.to_owned(), tail);
        });
        Ok(())
    }
}

impl LogHost for DiskLog {
    fn call_bound(&self) -> Option<std::time::Duration> {
        None
    }

    fn row_bytes_max(&self) -> Option<u64> {
        Some(self.row_bytes_max)
    }

    fn scan<'a>(
        &'a self,
        scope: &'a str,
        from: u64,
        to: u64,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        self.reads.called();
        Box::pin(async move {
            let rows = self.rows(scope, from, to)?;
            self.reads.returned_rows(&rows);
            Ok(rows)
        })
    }

    fn load<'a>(
        &'a self,
        scope: &'a str,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        self.reads.called();
        Box::pin(async move {
            let tail = self.tail(scope);
            let rows = self.rows(scope, tail.snapshot.unwrap_or(0), tail.end)?;
            self.reads.returned_rows(&rows);
            let bytes = rows.iter().map(|(_, body)| body.len() as u64).sum();
            self.reads.loaded(rows.len() as u64, bytes);
            Ok(rows)
        })
    }

    fn append<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let compaction = Compaction {
            archived: &[],
            dropped: 0..0,
            superseded: &[],
        };
        Box::pin(async move { self.appended(scope, rows, &compaction) })
    }

    fn append_compacting<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
        compaction: Compaction<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move { self.appended(scope, rows, &compaction) })
    }

    fn extend<'a>(
        &'a self,
        scope: &'a str,
        extension: Extension<'a>,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        Some(Box::pin(async move { self.extended(scope, extension) }))
    }
}
