use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

pub trait RowSource: Send + Sync {
    fn read(&self, key: &[u8], out: &mut [u8]) -> bool;
}

enum Kept {
    Held(Arc<Vec<u8>>),
    External(crate::ExternalBlob),
}

pub(crate) struct RowPart {
    rows: Arc<Rows>,
    key: Vec<u8>,
    len: usize,
    kept: OnceLock<Kept>,
}

pub struct Rows {
    id: u64,
    source: Arc<dyn RowSource>,
    live: Mutex<BTreeMap<Vec<u8>, Vec<Weak<RowPart>>>>,
}

const CACHE_BYTES: usize = 4 << 20;

struct Cached {
    rows: u64,
    key: Vec<u8>,
    body: Arc<Vec<u8>>,
}

static NEXT_ROWS: AtomicU64 = AtomicU64::new(1);
static ROW_PARTS: AtomicU64 = AtomicU64::new(0);
static ROW_LOADS: AtomicU64 = AtomicU64::new(0);
static SQL_ROWS: OnceLock<Arc<Rows>> = OnceLock::new();
static CACHE: Mutex<VecDeque<Cached>> = Mutex::new(VecDeque::new());

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub fn install_row_source(source: Arc<dyn RowSource>) {
    let _ = SQL_ROWS.set(Rows::new(source));
}

#[must_use]
pub fn row_source() -> Option<&'static Arc<Rows>> {
    SQL_ROWS.get()
}

#[must_use]
pub fn row_parts() -> u64 {
    ROW_PARTS.load(Ordering::Relaxed)
}

#[must_use]
pub fn row_loads() -> u64 {
    ROW_LOADS.load(Ordering::Relaxed)
}

fn cached(rows: u64, key: &[u8]) -> Option<Arc<Vec<u8>>> {
    let mut cache = locked(&CACHE);
    let at = cache
        .iter()
        .position(|entry| entry.rows == rows && entry.key == key)?;
    let entry = cache.remove(at)?;
    let body = Arc::clone(&entry.body);
    cache.push_back(entry);
    Some(body)
}

fn cache(rows: u64, key: &[u8], body: &Arc<Vec<u8>>) {
    let mut cache = locked(&CACHE);
    cache.retain(|entry| !(entry.rows == rows && entry.key == key));
    cache.push_back(Cached {
        rows,
        key: key.to_vec(),
        body: Arc::clone(body),
    });
    let mut total: usize = cache.iter().map(|entry| entry.body.len()).sum();
    while total > CACHE_BYTES && cache.len() > 1 {
        if let Some(entry) = cache.pop_front() {
            total -= entry.body.len();
        }
    }
}

fn forget(rows: u64, key: &[u8]) {
    locked(&CACHE).retain(|entry| !(entry.rows == rows && entry.key == key));
}

impl Rows {
    #[must_use]
    pub fn new(source: Arc<dyn RowSource>) -> Arc<Self> {
        Arc::new(Self {
            id: NEXT_ROWS.fetch_add(1, Ordering::Relaxed),
            source,
            live: Mutex::new(BTreeMap::new()),
        })
    }

    pub(crate) fn part(self: &Arc<Self>, key: Vec<u8>, len: usize) -> Arc<RowPart> {
        let part = Arc::new(RowPart {
            rows: Arc::clone(self),
            key: key.clone(),
            len,
            kept: OnceLock::new(),
        });
        let mut live = locked(&self.live);
        let parts = live.entry(key).or_default();
        parts.retain(|part| part.strong_count() > 0);
        parts.push(Arc::downgrade(&part));
        ROW_PARTS.fetch_add(1, Ordering::Relaxed);
        part
    }

    pub fn retire(&self, key: &[u8]) {
        let parts = locked(&self.live).remove(key);
        forget(self.id, key);
        for part in parts.into_iter().flatten() {
            if let Some(part) = part.upgrade() {
                part.keep();
            }
        }
    }

    pub fn retire_prefix(&self, prefix: &[u8]) {
        let keys: Vec<Vec<u8>> = locked(&self.live)
            .range(prefix.to_vec()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            self.retire(&key);
        }
    }

    #[must_use]
    pub fn unretired(&self) -> Vec<Vec<u8>> {
        locked(&self.live)
            .iter()
            .filter(|(_, parts)| {
                parts
                    .iter()
                    .any(|part| part.upgrade().is_some_and(|part| part.kept.get().is_none()))
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    fn load(&self, key: &[u8], len: usize) -> Option<Arc<Vec<u8>>> {
        if let Some(body) = cached(self.id, key) {
            return (body.len() == len).then_some(body);
        }
        let mut body = vec![0; len];
        if !self.source.read(key, &mut body) {
            return None;
        }
        ROW_LOADS.fetch_add(1, Ordering::Relaxed);
        let body = Arc::new(body);
        cache(self.id, key, &body);
        Some(body)
    }
}

impl RowPart {
    fn keep(&self) {
        if self.kept.get().is_some() {
            return;
        }
        let Some(body) = self.rows.load(&self.key, self.len) else {
            return;
        };
        let kept = match crate::external_put_raw(&body) {
            Some(blob) => Kept::External(blob),
            None => Kept::Held(body),
        };
        let _ = self.kept.set(kept);
    }

    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn read_at(&self, at: usize, out: &mut [u8]) -> bool {
        let Some(end) = at.checked_add(out.len()).filter(|end| *end <= self.len) else {
            return false;
        };
        match self.kept.get() {
            Some(Kept::Held(bytes)) => {
                out.copy_from_slice(&bytes[at..end]);
                true
            }
            Some(Kept::External(blob)) => blob.read_at(at, out),
            None => match self.rows.load(&self.key, self.len) {
                Some(body) => {
                    out.copy_from_slice(&body[at..end]);
                    true
                }
                None => false,
            },
        }
    }
}

impl Drop for RowPart {
    fn drop(&mut self) {
        let mut live = locked(&self.rows.live);
        if let Some(parts) = live.get_mut(&self.key) {
            parts.retain(|part| part.strong_count() > 0);
            if parts.is_empty() {
                live.remove(&self.key);
                drop(live);
                forget(self.rows.id, &self.key);
            }
        }
    }
}

impl std::fmt::Debug for Rows {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Rows")
            .field("id", &self.id)
            .finish()
    }
}
