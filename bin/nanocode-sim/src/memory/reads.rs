use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub(crate) struct Reads {
    calls: AtomicU64,
    rows: AtomicU64,
    bytes: AtomicU64,
    written: AtomicU64,
    loaded_rows: AtomicU64,
    loaded_bytes: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Read {
    pub(crate) calls: u64,
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    pub(crate) written: u64,
    pub(crate) loaded_rows: u64,
    pub(crate) loaded_bytes: u64,
}

impl Reads {
    pub(crate) fn called(&self) {
        let before = self.calls.fetch_add(1, Ordering::AcqRel);
        assert!(before < u64::MAX, "host reads fit their count");
    }

    pub(crate) fn returned(&self, rows: u64, bytes: u64) {
        assert!(
            self.calls.load(Ordering::Acquire) > 0,
            "rows come back from a counted read"
        );
        assert!(rows > 0 || bytes == 0, "bytes come back in rows");
        self.rows.fetch_add(rows, Ordering::AcqRel);
        self.bytes.fetch_add(bytes, Ordering::AcqRel);
    }

    pub(crate) fn returned_rows(&self, rows: &[(u64, String)]) {
        let bytes = rows.iter().map(|(_, body)| body.len() as u64).sum::<u64>();
        assert!(
            rows.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "a scan returns rows in seq order"
        );
        self.returned(rows.len() as u64, bytes);
    }

    pub(crate) fn loaded(&self, rows: u64, bytes: u64) {
        assert!(
            self.rows.load(Ordering::Acquire) >= rows,
            "a load's rows are counted as read"
        );
        assert!(rows > 0 || bytes == 0, "a load's bytes come back in rows");
        self.loaded_rows.fetch_add(rows, Ordering::AcqRel);
        self.loaded_bytes.fetch_add(bytes, Ordering::AcqRel);
    }

    pub(crate) fn wrote(&self, bytes: u64) {
        self.written.fetch_add(bytes, Ordering::AcqRel);
    }

    pub(crate) fn read(&self) -> Read {
        let read = Read {
            calls: self.calls.load(Ordering::Acquire),
            rows: self.rows.load(Ordering::Acquire),
            bytes: self.bytes.load(Ordering::Acquire),
            written: self.written.load(Ordering::Acquire),
            loaded_rows: self.loaded_rows.load(Ordering::Acquire),
            loaded_bytes: self.loaded_bytes.load(Ordering::Acquire),
        };
        assert!(read.rows > 0 || read.bytes == 0, "bytes come back in rows");
        assert!(read.loaded_rows <= read.rows, "loaded rows are read rows");
        read
    }
}

impl Read {
    pub(crate) fn since(self, earlier: Self) -> Self {
        assert!(self.calls >= earlier.calls, "host reads only grow");
        assert!(self.rows >= earlier.rows, "rows read only grow");
        assert!(self.bytes >= earlier.bytes, "bytes read only grow");
        Self {
            calls: self.calls - earlier.calls,
            rows: self.rows - earlier.rows,
            bytes: self.bytes - earlier.bytes,
            written: self.written - earlier.written,
            loaded_rows: self.loaded_rows - earlier.loaded_rows,
            loaded_bytes: self.loaded_bytes - earlier.loaded_bytes,
        }
    }
}
