use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    #[default]
    None = 0,
    SkipExclusion = 1,
    DropEvent = 2,
    AllowWrite = 3,
    DeferredDropped = 4,
}

static ACTIVE: AtomicU8 = AtomicU8::new(0);

impl Mutation {
    pub const ALL: [Self; 4] = [
        Self::SkipExclusion,
        Self::DropEvent,
        Self::AllowWrite,
        Self::DeferredDropped,
    ];

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::SkipExclusion => "skip_exclusion",
            Self::DropEvent => "drop_event",
            Self::AllowWrite => "allow_write",
            Self::DeferredDropped => "deferred_dropped",
        }
    }

    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "none" => Some(Self::None),
            "skip_exclusion" => Some(Self::SkipExclusion),
            "drop_event" => Some(Self::DropEvent),
            "allow_write" => Some(Self::AllowWrite),
            "deferred_dropped" => Some(Self::DeferredDropped),
            _ => None,
        }
    }
}

pub fn set_mutation(mutation: Mutation) {
    ACTIVE.store(mutation as u8, Ordering::Relaxed);
}

#[must_use]
pub fn mutated(mutation: Mutation) -> bool {
    ACTIVE.load(Ordering::Relaxed) == mutation as u8
}
