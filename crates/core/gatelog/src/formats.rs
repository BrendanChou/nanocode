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

pub const FILE_FAMILY: &str = "gatelog_file";

pub const FILE_VERSION: u8 = 1;

pub const FILE_MAGIC: [u8; 7] = *b"ncgates";

pub const LOG_FAMILY: &str = "gatelog_log";

pub const LOG_VERSION: u8 = 1;

const FILE_RELEASES: [(u8, Option<&str>); 1] = [(FILE_VERSION, None)];

pub const SESSIONS_FAMILY: &str = "gatelog_sessions";

pub const SESSIONS_VERSION: u8 = 1;

const SESSIONS_RELEASES: [(u8, Option<&str>); 1] = [(SESSIONS_VERSION, None)];

pub const SNAPSHOT_FAMILY: &str = "gatelog_snapshot";

pub const SNAPSHOT_VERSION: u8 = 3;

const SNAPSHOT_RELEASES: [(u8, Option<&str>); 3] = [(1, None), (2, None), (SNAPSHOT_VERSION, None)];

pub const TEMPLATE_FAMILY: &str = "gatelog_template";

pub const TEMPLATE_VERSION: u8 = 1;

pub const DEFAULT_TEMPLATE: Option<u8> = None;

const TEMPLATE_RELEASES: [(u8, Option<&str>); 1] = [(TEMPLATE_VERSION, None)];

pub const CELLS_FAMILY: &str = "gatelog_cells";

pub const CELLS_VERSION: u8 = 1;

const CELLS_RELEASES: [(u8, Option<&str>); 1] = [(CELLS_VERSION, None)];

const LOG_RELEASES: [(u8, Option<&str>); 1] = [(LOG_VERSION, Some("build-8afb98b"))];

const SHARD_RELEASES: [(u8, Option<&str>); 1] = [(SHARD_VERSION, Some("build-8afb98b"))];

const RELEASES: [(u8, Option<&str>); 2] = [(BASE_VERSION, Some("build-8afb98b")), (VERSION, None)];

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
pub fn sessions_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = SESSIONS_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(SESSIONS_VERSION),
        "the newest session record format is registered last"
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
pub fn file_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = FILE_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(FILE_VERSION),
        "the newest local gate file format is registered last"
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
    if crate::sim::formats_released() {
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
