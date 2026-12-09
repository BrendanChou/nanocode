use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Mutation {
    None = 0,
    RunTerminalRejectsNullUsage = 1,
    RunTerminalDropsDurationMs = 2,
    RunNoticeAsError = 3,
}

static ACTIVE: AtomicU8 = AtomicU8::new(0);

pub fn mutate(mutation: Mutation) {
    ACTIVE.store(mutation as u8, Ordering::SeqCst);
}

pub(crate) fn mutated(mutation: Mutation) -> bool {
    ACTIVE.load(Ordering::SeqCst) == mutation as u8
}
