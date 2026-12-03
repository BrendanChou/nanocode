pub const FAMILY: &str = "claude_state";

pub const NEWEST_FORMAT: u8 = SHARED_TOOL_INPUT;

pub(crate) const CODE_CALL_PAGES: u8 = 2;

pub(crate) const INDEXED_FOLD: u8 = 3;

/// A tool step begins with its call's input bytes alone, shared with the response record
/// they lie in, rather than an {id, input, name} copy.
pub(crate) const SHARED_TOOL_INPUT: u8 = 4;

const DEFAULT_FORMAT: u8 = INDEXED_FOLD;

const RELEASES: [(u8, Option<&str>); 4] = [
    (1, Some("build-db12e71")),
    (CODE_CALL_PAGES, Some("build-eebf5b4")),
    (INDEXED_FOLD, Some("build-432b8bf")),
    (SHARED_TOOL_INPUT, Some("build-17df3d7")),
];

#[must_use]
pub fn releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(NEWEST_FORMAT),
        "the newest Claude format is registered last"
    );
    assert!(
        formats.is_sorted_by_key(|(format, _)| *format),
        "the Claude formats are registered in order"
    );
    formats
}

#[must_use]
pub fn writable() -> u8 {
    if crate::sim::mutated(crate::sim::Mutation::FormatUnreleasedDefault)
        || crate::sim::formats_released()
    {
        return NEWEST_FORMAT;
    }
    let released = RELEASES
        .iter()
        .any(|(format, release)| *format == DEFAULT_FORMAT && release.is_some());
    assert!(released, "a release reads the default Claude format");
    assert!(
        DEFAULT_FORMAT <= NEWEST_FORMAT,
        "the default Claude format is registered"
    );
    DEFAULT_FORMAT
}

pub(crate) fn writes(format: u8) -> bool {
    assert!(
        RELEASES.iter().any(|(known, _)| *known == format),
        "a Claude format is registered"
    );
    assert!(
        format <= NEWEST_FORMAT,
        "a Claude format is at most the newest"
    );
    writable() >= format
}
