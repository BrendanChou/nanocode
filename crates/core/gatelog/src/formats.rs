pub const FAMILY: &str = "gatelog";

pub const VERSION: u8 = 1;

pub const SHARD_FAMILY: &str = "gatelog_shard";

pub const SHARD_VERSION: u8 = 2;

pub const LOG_FAMILY: &str = "gatelog_log";

pub const LOG_VERSION: u8 = 1;

const LOG_RELEASES: [(u8, Option<&str>); 1] = [(LOG_VERSION, Some("build-8afb98b"))];

const SHARD_RELEASES: [(u8, Option<&str>); 1] = [(SHARD_VERSION, Some("build-8afb98b"))];

const RELEASES: [(u8, Option<&str>); 1] = [(VERSION, Some("build-8afb98b"))];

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
pub fn log_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = LOG_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(LOG_VERSION),
        "the newest append-only gate log format is registered last"
    );
    formats
}
