use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

pub trait ExternalStore: Send + Sync {
    fn put(&self, id: u64, bytes: &[u8]) -> bool;

    fn get(&self, id: u64) -> Option<Vec<u8>>;

    fn drop_blob(&self, id: u64);
}

static EXTERNAL_STORE: OnceLock<Arc<dyn ExternalStore>> = OnceLock::new();
static NEXT_BLOB_ID: AtomicU64 = AtomicU64::new(1 << 40);

pub fn install_external_store(store: Arc<dyn ExternalStore>) {
    let _ = EXTERNAL_STORE.set(store);
}

#[must_use]
pub fn external_store() -> Option<&'static Arc<dyn ExternalStore>> {
    EXTERNAL_STORE.get()
}

pub struct ExternalBlob {
    id: u64,
    len: usize,
    store: Arc<dyn ExternalStore>,
}

impl ExternalBlob {
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[must_use]
    pub fn read(&self) -> Option<Vec<u8>> {
        self.store.get(self.id)
    }
}

impl std::fmt::Debug for ExternalBlob {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExternalBlob")
            .field("id", &self.id)
            .field("len", &self.len)
            .finish()
    }
}

impl Drop for ExternalBlob {
    fn drop(&mut self) {
        self.store.drop_blob(self.id);
    }
}

#[must_use]
pub fn external_put_raw(bytes: &[u8]) -> Option<ExternalBlob> {
    let store = EXTERNAL_STORE.get()?;
    let id = NEXT_BLOB_ID.fetch_add(1, Ordering::Relaxed);
    if !store.put(id, bytes) {
        return None;
    }
    Some(ExternalBlob {
        id,
        len: bytes.len(),
        store: Arc::clone(store),
    })
}

#[must_use]
pub fn external_put(bytes: &[u8]) -> Option<Arc<ExternalBlob>> {
    external_put_raw(bytes).map(Arc::new)
}
