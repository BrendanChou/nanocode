pub mod adopt;
mod bound;
mod codec;
mod effect;
#[cfg(not(target_family = "wasm"))]
mod file;
mod fold;
mod formats;
mod hold;
mod host;
mod image;
mod layouts;
pub mod legacy;
pub mod legacy_read;
pub mod parted;
mod patch;
pub(crate) mod reader;
mod record;
pub mod sim;
mod stamps;
mod wake;
mod wake_index;
mod writer;

pub use codec::{extensible, standalone, standalone_plain, standalone_row};
pub use effect::{EffectClass, Effects};
pub use fold::{
    BLOB_PAGE_PREFIX, BLOB_PAGE_ROWS, CachedAt, Checkpoint, Event, FOLD_SNAPSHOT_KEY, Fold,
    OpenCall, Phase, RESIDENT_RUN_ENTRIES, RETIRED_KEY, RETIRED_PAGE_PREFIX, RETIRED_PAGES_KEY,
    RETIRED_RUN_KEY, Recovered, Response, Retired, Retry, Segment, Turn, cache_key, input_digest,
    internal_host, tag,
};
pub use formats::{Encoder, Format, FormatError, Formats, Release, Stamp};
pub use hold::{Answer, Answered, HeldCall, Hold, HoldError, Resumption};
pub use host::{
    CHECKPOINT_PART_BYTES, Compaction, Extension, LogHost, MemoryLog, MemoryWrites, Rider,
    SCAN_END, ScopeRows, SqlLog, StoredCheckpoint, Write, host_id,
};
pub use image::{Header, Image, ImageOptions, Medium};
pub use layouts::{
    CHILD_SCOPE_CHARS, CHILD_SCOPE_DIGEST_BYTES, Layout, LayoutError, Written, child_scope_key,
    child_scope_keyed,
};
pub use patch::{apply as apply_patch, diff as diff_patch};
pub use record::{Outcome, PartBlock, PartKind, Record, Status, decode, encode};
pub use stamps::{Landed, Stamps, tagged_row};
pub use wake::{ArmedWake, Trigger, Unfit, Wake, Wakes, sim as wake_sim};
pub use wake_index::{Statements, WakeIndex, WakeRider, WakeSummary};
pub const CHAIN_WINDOW_BYTES: usize = codec::WINDOW;
pub(crate) const EVENT_GAP: u64 = 1 << 14;
pub const FIRST_ROW: u64 = 1;
pub const LEGACY_OPEN_RETRIES: u32 = 8;
pub const SNAPSHOT_RATIO: usize = 2;
pub use reader::{Row, rows};
pub use legacy_read::ReadOnlyLog;
// Minimal writer exports retained while legacy hosts finish migrating to the gate log.
pub use writer::{CacheRead, FactBlobs, FactsRead, Follower, Point, Stats, TurnLog, Writing};
