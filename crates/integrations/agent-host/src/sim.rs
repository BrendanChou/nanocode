use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    MigrateMarkerTrusted,
    DumpSkipsDecompress,
    DumpSkipsPrecompaction,
}

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::MigrateMarkerTrusted => "migrate_marker_trusted",
            Self::DumpSkipsDecompress => "dump_skips_decompress",
            Self::DumpSkipsPrecompaction => "dump_skips_precompaction",
        }
    }
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}
