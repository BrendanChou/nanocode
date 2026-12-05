pub const FAMILY: &str = "gatelog";

pub const VERSION: u8 = 2;

pub const BASE_VERSION: u8 = 1;

/// The gate record version writers write by default: the newest one that every consumer's
/// released reader opens. A gate that carries a tool table is version 2, which no deployed reader
/// opens yet, so writers keep to version 1 (no table) until a release that reads version 2 is
/// deployed everywhere and the default moves here.
pub const DEFAULT_VERSION: u8 = BASE_VERSION;

pub const SHARD_FAMILY: &str = "gatelog_shard";

pub const SHARD_VERSION: u8 = 2;

pub const LOG_FAMILY: &str = "gatelog_log";

pub const LOG_VERSION: u8 = 1;

pub const SNAPSHOT_FAMILY: &str = "gatelog_snapshot";

pub const SNAPSHOT_VERSION: u8 = 8;

pub const SECTIONED_SNAPSHOT: u8 = 7;

pub const CHUNKED_SNAPSHOT: u8 = 8;

pub const SNAPSHOT_READS: [u8; 5] = [4, 5, 6, SECTIONED_SNAPSHOT, SNAPSHOT_VERSION];

pub const SNAPSHOT_WRITE: u8 = 5;

const SNAPSHOT_RELEASES: [(u8, Option<&str>); 8] = [
    (1, None),
    (2, None),
    (3, None),
    (4, Some("build-6207f41")),
    (5, Some("build-5716e5d")),
    (6, Some("build-0fff251")),
    (SECTIONED_SNAPSHOT, Some("build-531f44a")),
    (SNAPSHOT_VERSION, Some("build-531f44a")),
];

pub const DEFAULT_SNAPSHOT: Option<u8> = None;

/// A fold snapshot's head may carry the turn index through its live gates (a session host's turn
/// records and event sequence, and where the walk of the gates' turn facts stopped), so a reopened
/// session folds only the gates after it. A reader that does not know the field ignores it and
/// folds every turn fact; one that knows it uses it only while the live gates still start and end
/// where the index says.
pub const SNAPSHOT_TURNS_FAMILY: &str = "gatelog_snapshot_turns";

pub const SNAPSHOT_TURNS_VERSION: u8 = 1;

const SNAPSHOT_TURNS_RELEASES: [(u8, Option<&str>); 1] =
    [(SNAPSHOT_TURNS_VERSION, Some("build-0fff251"))];

/// Whether sessions write the turn index by default: not until a release reads it.
pub const DEFAULT_SNAPSHOT_TURNS: Option<u8> = None;

#[must_use]
pub fn snapshot_turns_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = SNAPSHOT_TURNS_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(SNAPSHOT_TURNS_VERSION),
        "the newest fold snapshot turn index is registered last"
    );
    formats
}

#[must_use]
pub fn snapshot_turns_default() -> Option<u8> {
    assert!(
        DEFAULT_SNAPSHOT_TURNS.is_none_or(|default| SNAPSHOT_TURNS_RELEASES
            .iter()
            .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default fold snapshot turn index"
    );
    DEFAULT_SNAPSHOT_TURNS
}

/// Whether a session's fold snapshot carries its turn index: by default once a release reads
/// it, or wherever a simulator or benchmark released it with
/// [crate::sim::release_snapshot_turns].
#[must_use]
pub fn snapshot_turns_written() -> bool {
    snapshot_turns_default().is_some() || crate::sim::snapshot_turns_released()
}

/// A sole SQLite gate store may keep a gate as a delta row: its zstd frame against the shipped
/// dictionary followed by the previous gate's plain bytes, rebuilt to the gate's own record bytes
/// on read. Gates whose sequence is 1 modulo 32 and compaction gates stay whole.
pub const GATE_DELTA_FAMILY: &str = "gatelog_delta";

pub const GATE_DELTA_VERSION: u8 = 1;

const GATE_DELTA_RELEASES: [(u8, Option<&str>); 1] = [(GATE_DELTA_VERSION, None)];

/// Whether sole SQLite stores write delta rows by default: not until a release reads them.
pub const DEFAULT_GATE_DELTA: Option<u8> = None;

#[must_use]
pub fn gate_delta_releases() -> Vec<(u8, Option<&'static str>)> {
    GATE_DELTA_RELEASES.to_vec()
}

#[must_use]
pub fn gate_delta_default() -> Option<u8> {
    assert!(
        DEFAULT_GATE_DELTA.is_none_or(|default| GATE_DELTA_RELEASES
            .iter()
            .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default gate delta rows"
    );
    DEFAULT_GATE_DELTA
}

#[must_use]
pub fn gate_deltas_written() -> bool {
    gate_delta_default().is_some() || crate::sim::gate_deltas_released()
}

/// A Codex model output's gate keeps the response's model, status and usage after its id in the
/// retrieve block, split from it by a zero byte, so a reopened session reads its turns' usage back.
pub const CODEX_TURN_FAMILY: &str = "gatelog_codex_turn";

pub const CODEX_TURN_VERSION: u8 = 1;

const CODEX_TURN_RELEASES: [(u8, Option<&str>); 1] = [(CODEX_TURN_VERSION, None)];

/// Whether Codex gates keep the envelope by default: not until every consumer reads it.
pub const DEFAULT_CODEX_TURN: Option<u8> = None;

#[must_use]
pub fn codex_turn_releases() -> Vec<(u8, Option<&'static str>)> {
    CODEX_TURN_RELEASES.to_vec()
}

#[must_use]
pub fn codex_turn_default() -> Option<u8> {
    assert!(
        DEFAULT_CODEX_TURN.is_none_or(|default| CODEX_TURN_RELEASES
            .iter()
            .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default Codex turn envelope"
    );
    DEFAULT_CODEX_TURN
}

#[must_use]
pub fn codex_turns_written() -> bool {
    codex_turn_default().is_some() || crate::sim::codex_turns_released()
}

/// A sole SQLite gate store whose fresh schema leaves out `mws_spill`: a writer creates the table the
/// first time it spills a gate, and a reader reads spilled pieces only after finding the table.
pub const LAZY_SPILL_FAMILY: &str = "gatelog_lazy_spill";

pub const LAZY_SPILL_VERSION: u8 = 1;

const LAZY_SPILL_RELEASES: [(u8, Option<&str>); 1] = [(LAZY_SPILL_VERSION, None)];

pub const DEFAULT_LAZY_SPILL: Option<u8> = None;

#[must_use]
pub fn lazy_spill_releases() -> Vec<(u8, Option<&'static str>)> {
    LAZY_SPILL_RELEASES.to_vec()
}

#[must_use]
pub fn lazy_spill_default() -> Option<u8> {
    assert!(
        DEFAULT_LAZY_SPILL.is_none_or(|default| LAZY_SPILL_RELEASES
            .iter()
            .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default lazy spill schema"
    );
    DEFAULT_LAZY_SPILL
}

#[must_use]
pub fn lazy_spill_written() -> bool {
    lazy_spill_default().is_some() || crate::sim::lazy_spill_released()
}

pub const TURN_COST_FAMILY: &str = "gatelog_turn_cost";

pub const TURN_COST_VERSION: u8 = 1;

const TURN_COST_RELEASES: [(u8, Option<&str>); 1] = [(TURN_COST_VERSION, None)];

pub const DEFAULT_TURN_COST: Option<u8> = None;

#[must_use]
pub fn turn_cost_releases() -> Vec<(u8, Option<&'static str>)> {
    TURN_COST_RELEASES.to_vec()
}

#[must_use]
pub fn turn_cost_default() -> Option<u8> {
    assert!(
        DEFAULT_TURN_COST.is_none_or(|default| TURN_COST_RELEASES
            .iter()
            .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default turn cost value"
    );
    DEFAULT_TURN_COST
}

#[must_use]
pub fn turn_costs_written() -> bool {
    turn_cost_default().is_some() || crate::sim::turn_costs_released()
}

pub const TEMPLATE_DICT_FAMILY: &str = "gatelog_template_dict";

pub const TEMPLATE_DICT_VERSION: u8 = 1;

const TEMPLATE_DICT_RELEASES: [(u8, Option<&str>); 1] = [(TEMPLATE_DICT_VERSION, None)];

pub const DEFAULT_TEMPLATE_DICT: Option<u8> = None;

#[must_use]
pub fn template_dict_releases() -> Vec<(u8, Option<&'static str>)> {
    TEMPLATE_DICT_RELEASES.to_vec()
}

#[must_use]
pub fn template_dict_default() -> Option<u8> {
    assert!(
        DEFAULT_TEMPLATE_DICT.is_none_or(|default| TEMPLATE_DICT_RELEASES
            .iter()
            .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default template dictionary"
    );
    DEFAULT_TEMPLATE_DICT
}

#[must_use]
pub fn template_dict_written() -> bool {
    template_dict_default().is_some() || crate::sim::template_dict_released()
}

pub const TEMPLATE_FAMILY: &str = "gatelog_template";

pub const TEMPLATE_VERSION: u8 = 1;

pub const DEFAULT_TEMPLATE: Option<u8> = None;

const TEMPLATE_RELEASES: [(u8, Option<&str>); 1] = [(TEMPLATE_VERSION, Some("build-e60586f"))];

pub const CELLS_FAMILY: &str = "gatelog_cells";

/// Format 1 kept a session's stored Code Mode values inline in its journals row.
pub const CELLS_INLINE_VERSION: u8 = 1;

/// Format 2 keeps them in a row of their own, written only when they change.
pub const CELLS_VERSION: u8 = 2;

const CELLS_RELEASES: [(u8, Option<&str>); 2] = [
    (CELLS_INLINE_VERSION, Some("build-5716e5d")),
    (CELLS_VERSION, Some("build-37c503f")),
];

/// The Code Mode cell journal format writers emit: format 1 until a release
/// reads format 2 and every consumer runs it.
pub const DEFAULT_CELLS: Option<u8> = None;

const LOG_RELEASES: [(u8, Option<&str>); 1] = [(LOG_VERSION, Some("build-8afb98b"))];

const SHARD_RELEASES: [(u8, Option<&str>); 1] = [(SHARD_VERSION, Some("build-8afb98b"))];

const RELEASES: [(u8, Option<&str>); 2] = [
    (BASE_VERSION, Some("build-8afb98b")),
    (VERSION, Some("build-a648294")),
];

#[must_use]
pub fn releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(VERSION),
        "the newest gate log format is registered last"
    );
    formats
}

/// The newest gate record version this build may write.
#[must_use]
pub fn writable() -> u8 {
    if crate::sim::mutated(crate::sim::Mutation::TableBeforeRelease)
        || crate::sim::formats_released()
    {
        return VERSION;
    }
    assert!(
        RELEASES
            .iter()
            .any(|(format, release)| *format == DEFAULT_VERSION && release.is_some()),
        "a release reads the default gate record version"
    );
    DEFAULT_VERSION
}

#[must_use]
pub fn shard_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = SHARD_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(SHARD_VERSION),
        "the newest gate shard format is registered last"
    );
    formats
}

#[must_use]
pub fn snapshot_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = SNAPSHOT_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(SNAPSHOT_VERSION),
        "the newest gate log fold snapshot format is registered last"
    );
    formats
}

#[must_use]
pub fn snapshot_writable() -> u8 {
    if let Some(version) = crate::sim::snapshot_written() {
        return version;
    }
    assert!(
        SNAPSHOT_RELEASES
            .iter()
            .any(|(format, release)| *format == SNAPSHOT_WRITE && release.is_some()),
        "a release reads the fold snapshot version sessions write"
    );
    SNAPSHOT_WRITE
}

#[must_use]
pub fn snapshot_reads(version: u8) -> bool {
    SNAPSHOT_READS.contains(&version) && !crate::sim::snapshot_unread(version)
}

#[must_use]
pub fn snapshot_default() -> Option<u8> {
    assert!(
        DEFAULT_SNAPSHOT.is_none_or(|default| default == SNAPSHOT_VERSION
            && SNAPSHOT_RELEASES
                .iter()
                .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default fold snapshot format"
    );
    DEFAULT_SNAPSHOT
}

#[must_use]
pub fn cells_default() -> Option<u8> {
    assert!(
        DEFAULT_CELLS.is_none_or(|default| default == CELLS_VERSION
            && CELLS_RELEASES
                .iter()
                .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default Code Mode cell journal format"
    );
    DEFAULT_CELLS
}

#[must_use]
pub fn cells_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = CELLS_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(CELLS_VERSION),
        "the newest Code Mode cell journal format is registered last"
    );
    formats
}

#[must_use]
pub fn log_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = LOG_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(LOG_VERSION),
        "the newest append-only gate log format is registered last"
    );
    formats
}

#[must_use]
pub fn template_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = TEMPLATE_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(TEMPLATE_VERSION),
        "the newest gate log template encoding is registered last"
    );
    formats
}

#[must_use]
pub fn template_writable() -> Option<u8> {
    if crate::sim::formats_released() || crate::sim::templates_released() {
        return Some(TEMPLATE_VERSION);
    }
    assert!(
        DEFAULT_TEMPLATE.is_none_or(|default| TEMPLATE_RELEASES
            .iter()
            .any(|(format, release)| *format == default && release.is_some())),
        "a release reads the default template encoding"
    );
    DEFAULT_TEMPLATE
}
