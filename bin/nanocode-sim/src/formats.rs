mod durable;
mod golden;
mod previous;
mod sealhead;

use std::{collections::BTreeSet, ops::Range, path::Path, process::ExitCode, sync::Arc};

use nanocode::claude::sim as claude_sim;
use nanocode_digest::blake3;
use nanocode_durability_core::{
    EncodedPayload, JournalState, StoreError, Tail, Transition, sim as durability_sim,
};
use nanocode_sync::block_on;
use nanocode_turnlog::{
    Encoder, Format, FormatError, Formats, Layout, LogHost, MemoryLog, PartBlock, PartKind, Point,
    Record, Release, Response, SCAN_END, Stamp, Status, TurnLog, Written,
    sim::{self as log_sim, Mutation as Rule},
    tagged_row,
};
use serde_json::value::RawValue;

use crate::rng::{FNV_OFFSET, Rng, fnv};
use crate::tidy_formats::{CORPUS, DIGEST_NAME_CHARS, FORMATS, Gate};
use crate::{threadlegacy, tidy, tidy_formats};

const THREAD: &str = "formats";
const ROWS: &str = "rows";
const EXPECTED: &str = "expected";
const PART: char = '+';
const TAGGED: [char; 7] = ['a', 'b', 'P', 'r', 'p', 's', '+'];
const CORPUS_SEEDS: Range<u64> = 0..32;
const ABSENT: &str = "-";
const STAMP_SEPARATOR: char = ':';
const HEX_RADIX: u32 = 16;
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
const EVENTED_PPM: u64 = 500_000;
const ROW_LIMIT_PPM: u64 = 500_000;
const ROW_BYTES: Range<u64> = 700..3_000;
const EVENTS: Range<u64> = 4..24;
const EVENT_BYTES: Range<u64> = 64..4_096;
const SNAPSHOT_RATIO_NEVER: usize = u32::MAX as usize;
const OPERATIONS: Range<u64> = 1..80;
const STEER_PPM: u64 = 300_000;
const SEAL_PPM: u64 = 200_000;
const LINK_PLACEMENTS: u64 = 8;
const LINK_LINES: u64 = 12;
const LINK_RESTART_PPM: u64 = 250_000;
const LINE_KINDS: u64 = 4;
const LINE_SHORT_BYTES: u64 = 256;
const LINE_WINDOW_BYTES: u64 = nanocode_turnlog::CHAIN_WINDOW_BYTES as u64;
const LINE_LONG_BYTES: u64 = 4 * LINE_WINDOW_BYTES;
const LINE_NOISE_PPM: u64 = 300_000;
const LINE_VOCABULARY: u64 = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatsMutation {
    None,
    WritesUnreleasedFormat,
    StateFormatUnreleasedDefault,
    DefaultReadOnlyFormat,
    OptInIgnored,
    UnwrittenLayoutAccepted,
    RespondedUnsnapshotted,
    SealUnverified,
    PartsSnapshotted,
    RowTailUnreleasedDefault,
    ClaudeFormatUnreleasedDefault,
    SealedInline,
    ProbeSkipsNode,
    SpineOneByOne,
    ConversionDropsId,
    ConversionRepeats,
    ConversionOneWrite,
    NodeListsLeaves,
    ProbeReadsPartitions,
    PartitionsInline,
    LinkerFlushesLines,
    EmptyChainResumed,
    StateFormatForgotten,
    MigrationReordered,
    CodeCallsDropped,
    GateVersionForgotten,
}

impl FormatsMutation {
    const ALL: [Self; 26] = [
        Self::None,
        Self::WritesUnreleasedFormat,
        Self::StateFormatUnreleasedDefault,
        Self::DefaultReadOnlyFormat,
        Self::OptInIgnored,
        Self::UnwrittenLayoutAccepted,
        Self::RespondedUnsnapshotted,
        Self::SealUnverified,
        Self::PartsSnapshotted,
        Self::RowTailUnreleasedDefault,
        Self::ClaudeFormatUnreleasedDefault,
        Self::SealedInline,
        Self::ProbeSkipsNode,
        Self::SpineOneByOne,
        Self::ConversionDropsId,
        Self::ConversionRepeats,
        Self::ConversionOneWrite,
        Self::NodeListsLeaves,
        Self::ProbeReadsPartitions,
        Self::PartitionsInline,
        Self::LinkerFlushesLines,
        Self::EmptyChainResumed,
        Self::StateFormatForgotten,
        Self::MigrationReordered,
        Self::CodeCallsDropped,
        Self::GateVersionForgotten,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|mutation| mutation.name() == name)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::WritesUnreleasedFormat => "writes_unreleased_format",
            Self::StateFormatUnreleasedDefault => "state_format_unreleased_default",
            Self::DefaultReadOnlyFormat => "default_read_only_format",
            Self::OptInIgnored => "opt_in_ignored",
            Self::UnwrittenLayoutAccepted => "unwritten_layout_accepted",
            Self::RespondedUnsnapshotted => "responded_unsnapshotted",
            Self::SealUnverified => "seal_unverified",
            Self::PartsSnapshotted => "parts_snapshotted",
            Self::RowTailUnreleasedDefault => "row_tail_unreleased_default",
            Self::ClaudeFormatUnreleasedDefault => "claude_format_unreleased_default",
            Self::SealedInline => "sealed_inline",
            Self::ProbeSkipsNode => "probe_skips_node",
            Self::SpineOneByOne => "spine_one_by_one",
            Self::ConversionDropsId => "conversion_drops_id",
            Self::ConversionRepeats => "conversion_repeats",
            Self::ConversionOneWrite => "conversion_one_write",
            Self::NodeListsLeaves => "node_lists_leaves",
            Self::ProbeReadsPartitions => "probe_reads_partitions",
            Self::PartitionsInline => "partitions_inline",
            Self::LinkerFlushesLines => "linker_flushes_lines",
            Self::EmptyChainResumed => "empty_chain_resumed",
            Self::StateFormatForgotten => "state_format_forgotten",
            Self::MigrationReordered => "migration_reordered",
            Self::CodeCallsDropped => "code_calls_dropped",
            Self::GateVersionForgotten => "gate_version_forgotten",
        }
    }

    pub fn names() -> String {
        Self::ALL[1..]
            .iter()
            .map(|mutation| mutation.name())
            .collect::<Vec<_>>()
            .join("|")
    }

    const fn rule(self) -> Rule {
        match self {
            Self::None
            | Self::StateFormatUnreleasedDefault
            | Self::DefaultReadOnlyFormat
            | Self::RowTailUnreleasedDefault
            | Self::ClaudeFormatUnreleasedDefault
            | Self::SealedInline
            | Self::ProbeSkipsNode
            | Self::SpineOneByOne
            | Self::ConversionDropsId
            | Self::ConversionRepeats
            | Self::ConversionOneWrite
            | Self::NodeListsLeaves
            | Self::ProbeReadsPartitions
            | Self::PartitionsInline
            | Self::StateFormatForgotten
            | Self::MigrationReordered
            | Self::CodeCallsDropped
            | Self::GateVersionForgotten => Rule::None,
            Self::WritesUnreleasedFormat => Rule::WritesUnreleasedFormat,
            Self::OptInIgnored => Rule::OptInIgnored,
            Self::UnwrittenLayoutAccepted => Rule::UnwrittenLayoutAccepted,
            Self::RespondedUnsnapshotted => Rule::RespondedUnsnapshotted,
            Self::SealUnverified => Rule::SealUnverified,
            Self::PartsSnapshotted => Rule::PartsSnapshotted,
            Self::LinkerFlushesLines => Rule::LinkerFlushesLines,
            Self::EmptyChainResumed => Rule::EmptyChainResumed,
        }
    }

    const fn gate(self) -> Gate {
        match self {
            Self::DefaultReadOnlyFormat => Gate::Read,
            Self::None
            | Self::WritesUnreleasedFormat
            | Self::StateFormatUnreleasedDefault
            | Self::OptInIgnored
            | Self::UnwrittenLayoutAccepted
            | Self::RespondedUnsnapshotted
            | Self::SealUnverified
            | Self::PartsSnapshotted
            | Self::RowTailUnreleasedDefault
            | Self::ClaudeFormatUnreleasedDefault
            | Self::SealedInline
            | Self::ProbeSkipsNode
            | Self::SpineOneByOne
            | Self::ConversionDropsId
            | Self::ConversionRepeats
            | Self::ConversionOneWrite
            | Self::NodeListsLeaves
            | Self::ProbeReadsPartitions
            | Self::PartitionsInline
            | Self::LinkerFlushesLines
            | Self::EmptyChainResumed
            | Self::StateFormatForgotten
            | Self::MigrationReordered
            | Self::CodeCallsDropped
            | Self::GateVersionForgotten => Gate::Deployed,
        }
    }

    const fn durability(self) -> durability_sim::Mutation {
        match self {
            Self::None
            | Self::WritesUnreleasedFormat
            | Self::DefaultReadOnlyFormat
            | Self::OptInIgnored
            | Self::UnwrittenLayoutAccepted
            | Self::RespondedUnsnapshotted
            | Self::SealUnverified
            | Self::PartsSnapshotted
            | Self::ClaudeFormatUnreleasedDefault
            | Self::LinkerFlushesLines
            | Self::EmptyChainResumed
            | Self::CodeCallsDropped
            | Self::GateVersionForgotten => durability_sim::Mutation::None,
            Self::StateFormatUnreleasedDefault => {
                durability_sim::Mutation::StateFormatUnreleasedDefault
            }
            Self::RowTailUnreleasedDefault => durability_sim::Mutation::RowsTailUnreleasedDefault,
            Self::SealedInline => durability_sim::Mutation::SealedInline,
            Self::ProbeSkipsNode => durability_sim::Mutation::ProbeSkipsNode,
            Self::SpineOneByOne => durability_sim::Mutation::SpineOneByOne,
            Self::ConversionDropsId => durability_sim::Mutation::ConversionDropsId,
            Self::ConversionRepeats => durability_sim::Mutation::ConversionRepeats,
            Self::ConversionOneWrite => durability_sim::Mutation::ConversionOneWrite,
            Self::NodeListsLeaves => durability_sim::Mutation::NodeListsLeaves,
            Self::ProbeReadsPartitions => durability_sim::Mutation::ProbeReadsPartitions,
            Self::PartitionsInline => durability_sim::Mutation::PartitionsInline,
            Self::StateFormatForgotten => durability_sim::Mutation::StateFormatForgotten,
            Self::MigrationReordered => durability_sim::Mutation::MigrationReordered,
        }
    }

    const fn claude(self) -> claude_sim::Mutation {
        match self {
            Self::ClaudeFormatUnreleasedDefault => claude_sim::Mutation::FormatUnreleasedDefault,
            Self::CodeCallsDropped => claude_sim::Mutation::CodeCallsDropped,
            _ => claude_sim::Mutation::None,
        }
    }
    const fn gatelog(self) -> nanocode_gatelog::sim::Mutation {
        match self {
            Self::GateVersionForgotten => nanocode_gatelog::sim::Mutation::GateVersionForgotten,
            _ => nanocode_gatelog::sim::Mutation::None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct FormatsStats {
    pub seeds: u64,
    pub corpus_rows: u64,
    pub written_rows: u64,
    pub stamped_rows: u64,
    pub refusals: u64,
    pub durable_operations: u64,
    pub durable_pages: u64,
    pub paged_head_bytes: u64,
    pub paged_probe_pages: u64,
    pub paged_round_trips: u64,
    pub paged_probe_bytes: u64,
    pub converted_bytes: u64,
    pub paced_write_bytes: u64,
    pub paced_converted_bytes: u64,
    pub paced_round_trips: u64,
    pub golden_fixtures: u64,
    pub golden_bytes: u64,
}

impl FormatsStats {
    pub const fn add(&mut self, other: &Self) {
        self.seeds += other.seeds;
        self.corpus_rows += other.corpus_rows;
        self.written_rows += other.written_rows;
        self.stamped_rows += other.stamped_rows;
        self.refusals += other.refusals;
        self.golden_fixtures += other.golden_fixtures;
        self.golden_bytes += other.golden_bytes;
        self.durable_operations += other.durable_operations;
        self.durable_pages += other.durable_pages;
        if other.paged_head_bytes > self.paged_head_bytes {
            self.paged_head_bytes = other.paged_head_bytes;
        }
        if other.paged_probe_pages > self.paged_probe_pages {
            self.paged_probe_pages = other.paged_probe_pages;
        }
        if other.paged_round_trips > self.paged_round_trips {
            self.paged_round_trips = other.paged_round_trips;
        }
        if other.paged_probe_bytes > self.paged_probe_bytes {
            self.paged_probe_bytes = other.paged_probe_bytes;
        }
        if other.converted_bytes > self.converted_bytes {
            self.converted_bytes = other.converted_bytes;
        }
        if other.paced_write_bytes > self.paced_write_bytes {
            self.paced_write_bytes = other.paced_write_bytes;
        }
        if other.paced_converted_bytes > self.paced_converted_bytes {
            self.paced_converted_bytes = other.paced_converted_bytes;
        }
        if other.paced_round_trips > self.paced_round_trips {
            self.paced_round_trips = other.paced_round_trips;
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Seen {
    seq: u64,
    boundary: bool,
    snapshot: bool,
    stamp: Option<Stamp>,
    plain: String,
}

impl Seen {
    fn line(&self) -> String {
        let stamp = self.stamp.map_or_else(
            || ABSENT.to_owned(),
            |stamp| {
                format!(
                    "{:x}{STAMP_SEPARATOR}{:x}{STAMP_SEPARATOR}{:x}",
                    stamp.writer(),
                    stamp.epoch(),
                    stamp.op()
                )
            },
        );
        format!(
            "{} {} {} {stamp} {}",
            self.seq,
            u8::from(self.boundary),
            u8::from(self.snapshot),
            self.plain
        )
    }

    fn unstamped(&self) -> Self {
        Self {
            stamp: None,
            ..self.clone()
        }
    }
}

fn current(rows: &[(u64, String)]) -> Result<Vec<Seen>, StoreError> {
    Ok(nanocode_turnlog::rows(rows)?
        .into_iter()
        .map(|row| Seen {
            seq: row.seq,
            boundary: row.boundary,
            snapshot: row.snapshot,
            stamp: row.stamp,
            plain: blake3(row.plain.as_bytes()).to_hex().as_str().to_owned(),
        })
        .collect())
}

fn previous_release(rows: &[(u64, String)]) -> Result<Vec<Seen>, StoreError> {
    Ok(previous::rows(rows)?
        .into_iter()
        .map(|row| Seen {
            seq: row.seq,
            boundary: row.boundary,
            snapshot: row.snapshot,
            stamp: None,
            plain: blake3(row.plain.as_bytes()).to_hex().as_str().to_owned(),
        })
        .collect())
}

fn stamp(rng: &mut Rng, op: u64) -> Stamp {
    Stamp::new(rng.draw(), rng.draw(), op)
}

fn restamped(
    rows: &[(u64, String)],
    rng: &mut Rng,
    mut encode: impl FnMut(Stamp, String) -> String,
) -> (Vec<(u64, String)>, Vec<Stamp>) {
    let mut op = rng.draw() >> 1;
    let mut stamps = Vec::new();
    let rows = rows
        .iter()
        .map(|(seq, body)| {
            if body.starts_with(PART) {
                return (*seq, body.clone());
            }
            op += 1;
            let stamp = stamp(rng, op);
            stamps.push(stamp);
            (*seq, encode(stamp, body.clone()))
        })
        .collect();
    (rows, stamps)
}

async fn written(rng: &mut Rng) -> Result<Vec<(u64, String)>, String> {
    let host: Arc<dyn LogHost> = Arc::new(MemoryLog::new());
    if rng.chance(EVENTED_PPM) {
        evented(rng, Arc::clone(&host)).await?;
    } else {
        threadlegacy::write(rng, Arc::clone(&host), THREAD).await?;
    }
    host.scan(THREAD, 0, SCAN_END)
        .await
        .map_err(|error| format!("formats: the written log does not scan: {error}"))
}

async fn evented(rng: &mut Rng, host: Arc<dyn LogHost>) -> Result<(), String> {
    let failed = |error: StoreError| format!("formats: an event log write: {error}");
    let row_limit = rng.chance(ROW_LIMIT_PPM).then(|| {
        usize::try_from(rng.range(ROW_BYTES.start, ROW_BYTES.end)).expect("a byte count fits")
    });
    let log = nanocode_turnlog::sim::open(host, THREAD)
        .await
        .map_err(failed)?
        .snapshot_ratio(SNAPSHOT_RATIO_NEVER)
        .row_limit(row_limit);
    for _ in 0..rng.range(EVENTS.start, EVENTS.end) {
        let text = (0..rng.range(EVENT_BYTES.start, EVENT_BYTES.end))
            .map(|_| char::from(HEX_DIGITS[rng.pick(HEX_DIGITS.len())]))
            .collect::<String>();
        let event = RawValue::from_string(format!("\"{text}\""))
            .map_err(|error| format!("formats: an event is JSON: {error}"))?;
        log.write(move |writing| {
            Box::pin(async move {
                let seq = writing.next_event();
                writing.push(Record::Event {
                    at: seq,
                    event,
                    seq,
                    turn: None,
                })?;
                writing.commit(Point::Progress).await
            })
        })
        .await
        .map_err(failed)?;
    }
    Ok(())
}

fn agree(
    label: &str,
    rows: &[(u64, String)],
    want: &[Seen],
    stats: &mut FormatsStats,
) -> Result<(), String> {
    let ours = current(rows)
        .map_err(|error| format!("formats: {label}: the current registry refuses: {error}"))?;
    if ours != want {
        return Err(format!(
            "formats: {label}: the current registry decodes other rows than expected"
        ));
    }
    stats.corpus_rows += rows.len() as u64;
    Ok(())
}

fn read_by_previous(
    label: &str,
    format: Format,
    rows: &[(u64, String)],
    want: &[Seen],
    stats: &mut FormatsStats,
) -> Result<(), String> {
    let released = Formats::all()
        .into_iter()
        .any(|(registered, release)| registered == format && release != Release::Unreleased);
    match (previous_release(rows), released) {
        (Ok(theirs), true) => {
            let unstamped = want.iter().map(Seen::unstamped).collect::<Vec<_>>();
            if theirs == unstamped {
                Ok(())
            } else {
                Err(format!(
                    "formats: {label}: the previous release decodes other rows than the current one"
                ))
            }
        }
        (Err(error), true) => Err(format!(
            "formats: {label}: the previous release refuses format {}: {error}",
            format.version()
        )),
        (Ok(_), false) => Err(format!(
            "formats: {label}: the previous release decodes unreleased format {}",
            format.version()
        )),
        (Err(_), false) => {
            stats.refusals += 1;
            Ok(())
        }
    }
}

fn corpus(root: &Path, stats: &mut FormatsStats) -> Result<(), String> {
    let samples = samples(root).map_err(|error| format!("formats: corpus: {error}"))?;
    for (format, _) in Formats::all() {
        if !samples.iter().any(|sample| sample.format == format) {
            return Err(format!(
                "formats: corpus: no sample of format {}",
                format.version()
            ));
        }
    }
    for sample in &samples {
        agree(&sample.name, &sample.rows, &sample.want, stats)?;
        read_by_previous(
            &sample.name,
            sample.format,
            &sample.rows,
            &sample.want,
            stats,
        )?;
    }
    Ok(())
}

struct Sample {
    name: String,
    format: Format,
    rows: Vec<(u64, String)>,
    want: Vec<Seen>,
}

fn samples(root: &Path) -> std::io::Result<Vec<Sample>> {
    let directory = root.join(CORPUS);
    let mut names = std::fs::read_dir(&directory)?
        .map(|entry| entry.map(|entry| entry.file_name().to_string_lossy().into_owned()))
        .collect::<std::io::Result<Vec<_>>>()?;
    names.sort();
    let mut samples = Vec::new();
    for name in names {
        let Some(stem) = name.strip_suffix(&format!(".{ROWS}")) else {
            continue;
        };
        let version = stem
            .split('-')
            .next()
            .and_then(|version| version.parse().ok());
        let format = Formats::all()
            .into_iter()
            .map(|(format, _)| format)
            .find(|format| Some(format.version()) == version)
            .ok_or_else(|| invalid(format!("{name} names no registered format")))?;
        let rows = parse_rows(&std::fs::read_to_string(directory.join(&name))?)
            .ok_or_else(|| invalid(format!("{name} holds a line that is not a row")))?;
        let expected = std::fs::read_to_string(directory.join(format!("{stem}.{EXPECTED}")))?;
        let want = parse_seen(&expected)
            .ok_or_else(|| invalid(format!("{stem}.{EXPECTED} holds a line that is not a row")))?;
        samples.push(Sample {
            name: stem.to_owned(),
            format,
            rows,
            want,
        });
    }
    Ok(samples)
}

fn invalid(message: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message)
}

fn parse_rows(text: &str) -> Option<Vec<(u64, String)>> {
    text.lines()
        .map(|line| {
            let (seq, body) = line.split_once(' ')?;
            Some((seq.parse().ok()?, body.to_owned()))
        })
        .collect()
}

fn parse_seen(text: &str) -> Option<Vec<Seen>> {
    text.lines()
        .map(|line| {
            let mut fields = line.split(' ');
            let seq = fields.next()?.parse().ok()?;
            let boundary = fields.next()? == "1";
            let snapshot = fields.next()? == "1";
            let stamp = match fields.next()? {
                ABSENT => None,
                stamp => {
                    let mut parts = stamp.split(STAMP_SEPARATOR);
                    let mut part = || u64::from_str_radix(parts.next()?, HEX_RADIX).ok();
                    Some(Stamp::new(part()?, part()?, part()?))
                }
            };
            let plain = fields.next()?.to_owned();
            fields.next().is_none().then_some(Seen {
                seq,
                boundary,
                snapshot,
                stamp,
                plain,
            })
        })
        .collect()
}

fn claude_state(root: &Path) -> Result<(), String> {
    let family = nanocode::claude::formats::FAMILY;
    let generated = tidy_formats::lines(root)
        .map_err(|error| format!("formats: generating {FORMATS}: {error}"))?;
    let default = format!("default {family} {}", nanocode::claude::formats::writable());
    if !generated.lines().any(|line| line == default) {
        return Err(format!("formats: the generated defaults omit '{default}'"));
    }
    let refused = tidy_formats::gate(&generated, Gate::Deployed);
    if let Some(problem) = refused.iter().find(|problem| problem.contains(family)) {
        return Err(format!(
            "formats: the Claude writer's default is refused: {problem}"
        ));
    }
    Ok(())
}

fn defaults_gate(root: &Path, gate: Gate) -> Result<(), String> {
    let recorded = std::fs::read_to_string(root.join(FORMATS))
        .map_err(|error| format!("formats: {FORMATS}: {error}"))?;
    if let Some(refused) = tidy_formats::gate(&recorded, gate).first() {
        return Err(format!(
            "formats: the recorded defaults are refused: {refused}"
        ));
    }
    let variants = tidy_formats::undeployed_defaults(&recorded);
    if variants.is_empty() {
        return Err(format!(
            "formats: {FORMATS} gives no default to point at a format that is not deployed"
        ));
    }
    for variant in &variants {
        let refused = tidy_formats::gate(variant, gate);
        if !refused
            .iter()
            .any(|problem| problem.contains("not deployed"))
        {
            return Err(
                "formats: a default pointing at a format that a release reads but that is not deployed passes the gate"
                    .to_owned(),
            );
        }
    }
    Ok(())
}

fn row_tail() -> Result<(), String> {
    let written = Tail::writable().format();
    match Tail::releases()
        .into_iter()
        .find(|(format, _)| *format == written)
    {
        Some((_, Some(_))) => Ok(()),
        _ => Err(format!(
            "formats: the row store writes row tail format {written} by default, which no release reads"
        )),
    }
}

fn opt_ins() -> Result<(), String> {
    let every = Layout::ALL
        .iter()
        .fold(u16::MIN, |bits, layout| bits | layout.bit());
    if every.count_ones() as usize != Layout::ALL.len() {
        return Err(format!(
            "{} layouts share {} opt-in bits, one each",
            Layout::ALL.len(),
            every.count_ones()
        ));
    }
    for (layout, release) in Formats::layouts() {
        let reads = Formats::layout(layout).is_ok();
        let by_default = reads
            && (release == Release::Unreleased || layout.default_written() == Written::Written);
        if Formats::written(layout, every) != reads
            || Formats::written(layout, u16::MIN) != by_default
        {
            return Err(format!(
                "formats: layout {} is written without a release that reads it and a default or opt-in that names it",
                layout.name()
            ));
        }
        if Formats::writing(layout).is_ok() != Formats::writes(layout) {
            return Err(format!(
                "formats: layout {} is accepted as writable where the writer would not write it",
                layout.name()
            ));
        }
        if !reads && Formats::opt_in(layout).is_ok() {
            return Err(format!(
                "formats: an opt-in to layout {} is accepted though no release reads it",
                layout.name()
            ));
        }
    }
    Ok(())
}

fn refusals() -> Result<(), String> {
    let writable = Formats::writable();
    for (format, _) in Formats::all() {
        match (Encoder::new(format), format > writable) {
            (Ok(encoder), false) if encoder.format() == format => {}
            (
                Err(FormatError::Unreleased {
                    asked,
                    writable: at,
                }),
                true,
            ) if asked == format && at == writable => {}
            (answer, newer) => {
                return Err(format!(
                    "formats: an encoder for format {} (newer than writable: {newer}) answers {:?}",
                    format.version(),
                    answer.map(|encoder| encoder.format())
                ));
            }
        }
    }
    Ok(())
}

async fn seeded(rng: &mut Rng, stats: &mut FormatsStats) -> Result<u64, String> {
    let rows = written(rng).await?;
    let plain = current(&rows)
        .map_err(|error| format!("formats: the current registry refuses written rows: {error}"))?;
    let writable = Formats::writable();
    previous_release(&rows).map_err(|error| {
        format!(
            "formats: the previous release refuses a row the turn log's writer wrote at format {}: {error}",
            writable.version()
        )
    })?;
    let rows = rows
        .iter()
        .map(|(seq, body)| tagged_row(body).map(|tagged| (*seq, tagged.to_owned())))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("formats: a written row opens to no format 1 row: {error}"))?;
    let encoder = Encoder::new(writable).map_err(|error| format!("formats: {error}"))?;
    let (at_writable, _) = restamped(&rows, rng, |stamp, body| encoder.row(stamp, body));
    stats.written_rows += at_writable.len() as u64;
    let theirs = previous_release(&at_writable).map_err(|error| {
        format!(
            "formats: the previous release refuses a row written at format {}: {error}",
            writable.version()
        )
    })?;
    if theirs != plain.iter().map(Seen::unstamped).collect::<Vec<_>>() {
        return Err(format!(
            "formats: the previous release decodes rows written at format {} differently",
            writable.version()
        ));
    }
    let (stamped, issued) = restamped(&rows, rng, |stamp, body| log_sim::stamped(stamp, &body));
    let ours = current(&stamped)
        .map_err(|error| format!("formats: the current registry refuses stamped rows: {error}"))?;
    if ours.iter().map(|seen| seen.stamp).collect::<Vec<_>>()
        != issued.into_iter().map(Some).collect::<Vec<_>>()
    {
        return Err(
            "formats: a stamped row decodes to another stamp than it was written with".to_owned(),
        );
    }
    if ours.iter().map(Seen::unstamped).collect::<Vec<_>>() != plain {
        return Err(
            "formats: a stamped row decodes to other records than its format 1 body".to_owned(),
        );
    }
    stats.stamped_rows += stamped.len() as u64;
    Ok(stamped.iter().fold(FNV_OFFSET, |hash, (seq, body)| {
        fnv(fnv(hash, &seq.to_le_bytes()), body.as_bytes())
    }))
}

fn transition(state: &mut JournalState, entry: Transition) -> Result<u64, String> {
    let revision = state.revision() + 1;
    state
        .apply_transition(revision, entry)
        .map_err(|error| format!("formats: a durable session refuses a transition: {error}"))?;
    assert_eq!(
        state.revision(),
        revision,
        "a transition advances the revision"
    );
    Ok(revision)
}

fn operation(rng: &mut Rng, state: &mut JournalState, number: u64) -> Result<(), String> {
    let encoded =
        |value: String| EncodedPayload::encode(&value).map_err(|error| format!("formats: {error}"));
    let operation_id = format!("operation-{number}");
    let input = encoded(format!("input {number}"))?;
    transition(
        state,
        Transition::OperationAccepted {
            operation_id: operation_id.clone(),
            input,
        },
    )?;
    if rng.chance(STEER_PPM) {
        transition(
            state,
            Transition::SteerAccepted {
                message_id: Some(format!("steer-{number}")),
                operation_id: operation_id.clone(),
                steer_index: 1,
                accepted_after_model_call_index: 0,
                input: encoded(format!("steer {number}"))?,
                input_key: Some(format!("steer-input-{number}")),
            },
        )?;
        transition(
            state,
            Transition::SteerWithdrawn {
                operation_id: operation_id.clone(),
                steer_index: 1,
            },
        )?;
    }
    transition(
        state,
        Transition::OperationCompleted {
            operation_id,
            checkpoint: encoded(format!("checkpoint {number}"))?,
            output: encoded(format!("output {number}"))?,
        },
    )?;
    if rng.chance(SEAL_PPM) {
        state
            .seal_receipts()
            .map_err(|error| format!("formats: {error}"))?;
    }
    Ok(())
}

fn durable_state(rng: &mut Rng, stats: &mut FormatsStats) -> Result<(), String> {
    let mut state = JournalState::default();
    let operations = rng.range(OPERATIONS.start, OPERATIONS.end);
    for number in 0..operations {
        operation(rng, &mut state, number)?;
    }
    state
        .seal_receipts()
        .map_err(|error| format!("formats: {error}"))?;
    let records = state
        .stage_records()
        .into_iter()
        .map(|record| (record.key, record.value.to_string()))
        .collect();
    let payload = state
        .checkpoint_payload::<serde_json::Value>(None)
        .map_err(|error| format!("formats: {error}"))?;
    let read = durable::read(&payload, state.revision(), &records).map_err(|error| {
        format!(
            "formats: the previous release refuses a durable session written by default at state format {}: {error}",
            state.format()
        )
    })?;
    if read.operations != operations || read.format != state.format() {
        return Err(format!(
            "formats: the previous release reads {} operations at state format {} where the session wrote {operations} at {}",
            read.operations,
            read.format,
            state.format()
        ));
    }
    stats.durable_operations += read.operations;
    stats.durable_pages += read.pages;
    Ok(())
}

struct Outcome {
    digest: u64,
    wrong: Option<String>,
    stats: FormatsStats,
}

fn linked_line(rng: &mut Rng) -> Vec<u8> {
    let bytes = match rng.below(LINE_KINDS) {
        0 => 0,
        1 => rng.range(1, LINE_SHORT_BYTES),
        2 => rng.range(LINE_SHORT_BYTES, LINE_WINDOW_BYTES),
        _ => rng.range(LINE_WINDOW_BYTES, LINE_LONG_BYTES),
    };
    let bytes = usize::try_from(bytes).expect("a line length fits in usize");
    let mut line = Vec::with_capacity(bytes);
    if rng.chance(LINE_NOISE_PPM) {
        while line.len() < bytes {
            line.extend_from_slice(&rng.below(u64::MAX).to_le_bytes());
        }
    } else {
        let mut word = 0_u64;
        while line.len() < bytes {
            line.extend_from_slice(
                format!(
                    "word {} of {}
",
                    word,
                    rng.below(LINE_VOCABULARY)
                )
                .as_bytes(),
            );
            word += 1;
        }
    }
    line.truncate(bytes);
    assert_eq!(line.len(), bytes, "a generated line fills its length");
    line
}

fn linking(rng: &mut Rng) -> Result<(), String> {
    let empty = |restart| log_sim::Placement {
        restart,
        lines: vec![Vec::new()],
    };
    let empties = [empty(false), empty(false), empty(true)];
    let compared = std::panic::catch_unwind(|| log_sim::linked_matches(&empties))
        .map_err(|_| "linking a chain of empty placements panicked".to_owned())??;
    assert_eq!(compared, 3, "every empty placement is linked both ways");
    let placements = (0..rng.range(1, LINK_PLACEMENTS))
        .map(|_| log_sim::Placement {
            restart: rng.chance(LINK_RESTART_PPM),
            lines: (0..rng.range(1, LINK_LINES))
                .map(|_| linked_line(rng))
                .collect(),
        })
        .collect::<Vec<_>>();
    let compared = log_sim::linked_matches(&placements)?;
    assert_eq!(
        compared,
        placements.len() as u64,
        "every placement is linked both ways"
    );
    Ok(())
}

fn run_seed(seed: u64, mutation: FormatsMutation) -> Outcome {
    let time = crate::executor::Clock::new();
    crate::host::entered(seed, &time, || outcome(seed, mutation))
}

fn outcome(seed: u64, mutation: FormatsMutation) -> Outcome {
    let mut rng = Rng::derive(seed, "formats");
    let mut stats = FormatsStats {
        seeds: 1,
        ..FormatsStats::default()
    };
    log_sim::mutate(mutation.rule());
    durability_sim::mutate(mutation.durability());
    claude_sim::mutate(mutation.claude());
    nanocode_gatelog::sim::mutate(mutation.gatelog());
    let root = tidy::workspace_root();
    let checked = refusals()
        .and_then(|()| opt_ins())
        .and_then(|()| row_tail())
        .and_then(|()| claude_state(&root))
        .and_then(|()| defaults_gate(&root, mutation.gate()))
        .and_then(|()| corpus(&root, &mut stats))
        .and_then(|()| golden::check(&root, &mut stats))
        .and_then(|()| block_on(seeded(&mut rng, &mut stats)))
        .and_then(|digest| durable_state(&mut rng, &mut stats).map(|()| digest))
        .and_then(|digest| block_on(response_parts(&mut rng, &mut stats)).map(|()| digest))
        .and_then(|digest| linking(&mut rng).map(|()| digest))
        .and_then(|digest| sealhead::sealed_head(seed, &mut rng, &mut stats).map(|()| digest));
    log_sim::mutate(Rule::None);
    durability_sim::mutate(durability_sim::Mutation::None);
    claude_sim::mutate(claude_sim::Mutation::None);
    nanocode_gatelog::sim::mutate(nanocode_gatelog::sim::Mutation::None);
    let (digest, wrong) = match checked {
        Ok(digest) => (fnv(digest, &seed.to_le_bytes()), None),
        Err(wrong) => (0, Some(wrong)),
    };
    Outcome {
        digest,
        wrong,
        stats,
    }
}

pub fn judge(
    seed: u64,
    mutation: FormatsMutation,
    twice: bool,
    verbose: bool,
    totals: &mut FormatsStats,
) -> Option<String> {
    let first = run_seed(seed, mutation);
    totals.add(&first.stats);
    if verbose {
        println!(
            "seed {seed} digest {:016x} stats={:?}",
            first.digest, first.stats
        );
    }
    if first.wrong.is_some() || !twice {
        return first.wrong;
    }
    let second = run_seed(seed, mutation);
    (second.digest != first.digest || second.wrong.is_some()).then(|| {
        format!(
            "nondeterminism: digest {:016x} then {:016x}",
            first.digest, second.digest
        )
    })
}

pub fn replay(seed: u64, mutation: FormatsMutation) -> String {
    let mut command = format!("nanocode-sim --scenario formats --seed {seed}");
    if mutation != FormatsMutation::None {
        command.push_str(" --mutation ");
        command.push_str(mutation.name());
    }
    command
}

pub fn report(
    seeds: &Range<u64>,
    passed: u64,
    failed: u64,
    twice: bool,
    mutation: FormatsMutation,
    totals: &FormatsStats,
) -> ExitCode {
    println!(
        "RESULT seeds={}..{} scenario=formats mutation={} passed={passed} failed={failed} twice={twice} stats={totals:?}",
        seeds.start,
        seeds.end,
        mutation.name()
    );
    match mutation {
        FormatsMutation::None if failed == 0 => ExitCode::SUCCESS,
        FormatsMutation::None => ExitCode::FAILURE,
        _ if failed > 0 => {
            println!("MUTATION {} caught by {failed} seeds", mutation.name());
            ExitCode::SUCCESS
        }
        _ => {
            println!("MUTATION {} NOT caught", mutation.name());
            ExitCode::FAILURE
        }
    }
}

pub fn write_corpus() -> ExitCode {
    let root = tidy::workspace_root();
    match block_on(generate(&root)) {
        Ok(written) => {
            println!(
                "FORMATS wrote {written} corpus files and {}",
                tidy_formats::FORMATS
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("FORMATS {error}");
            ExitCode::FAILURE
        }
    }
}

async fn logs() -> Result<Vec<(u64, Vec<(u64, String)>)>, String> {
    let mut logs = Vec::new();
    let mut covered = BTreeSet::new();
    for seed in CORPUS_SEEDS {
        if TAGGED.iter().all(|tag| covered.contains(tag)) {
            break;
        }
        let rows = written(&mut Rng::derive(seed, "formats corpus")).await?;
        let tags = rows
            .iter()
            .filter_map(|(_, body)| body.chars().next())
            .collect::<BTreeSet<_>>();
        if tags.iter().any(|tag| !covered.contains(tag)) {
            covered.extend(tags);
            logs.push((seed, rows));
        }
    }
    let missing = TAGGED
        .iter()
        .filter(|tag| !covered.contains(tag))
        .collect::<String>();
    if !missing.is_empty() {
        return Err(format!(
            "no corpus seed in {CORPUS_SEEDS:?} writes a row tagged with any of {missing:?}"
        ));
    }
    Ok(logs)
}

async fn generate(root: &Path) -> Result<usize, String> {
    let logs = logs().await?;
    let time = crate::executor::Clock::new();
    let mut written = crate::host::entered(0, &time, || golden::generate(root))?;
    let directory = root.join(CORPUS);
    std::fs::create_dir_all(&directory).map_err(|error| error.to_string())?;
    for (format, _) in Formats::all() {
        let digest = tidy_formats::digest(root, format).map_err(|error| error.to_string())?;
        for (index, (seed, rows)) in logs.iter().enumerate() {
            let rows = match format {
                Format::Tagged => rows.clone(),
                Format::Stamped => {
                    let mut rng = Rng::derive(*seed, "formats corpus stamps");
                    restamped(rows, &mut rng, |stamp, body| log_sim::stamped(stamp, &body)).0
                }
            };
            let stem = format!(
                "{}-{}-{index}",
                format.version(),
                &digest[..DIGEST_NAME_CHARS]
            );
            let path = directory.join(format!("{stem}.{ROWS}"));
            if path.exists() {
                continue;
            }
            let want = current(&rows).map_err(|error| format!("{stem}: {error}"))?;
            let rows_text = rows
                .iter()
                .map(|(seq, body)| format!("{seq} {body}\n"))
                .collect::<String>();
            let want_text = want
                .iter()
                .map(|seen| seen.line() + "\n")
                .collect::<String>();
            std::fs::write(&path, rows_text).map_err(|error| error.to_string())?;
            std::fs::write(directory.join(format!("{stem}.{EXPECTED}")), want_text)
                .map_err(|error| error.to_string())?;
            written += 2;
        }
    }
    std::fs::write(
        root.join(tidy_formats::FORMATS),
        tidy_formats::lines(root).map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())?;
    Ok(written)
}

const PARTS_THREAD: &str = "formats-parts";
const PARTS_TURN: &str = "turn-parts";
const RESPONDED_PPM: u64 = 500_000;
const PART_COUNTS: Range<u64> = 1..6;
const PART_BYTES: Range<u64> = 1..2_048;
const PART_EVENTS: Range<u64> = 2..8;

struct Sealed {
    response: Response,
    texts: Vec<String>,
}

fn part_text(rng: &mut Rng) -> String {
    (0..rng.range(PART_BYTES.start, PART_BYTES.end))
        .map(|_| char::from(HEX_DIGITS[rng.pick(HEX_DIGITS.len())]))
        .collect()
}

async fn admitted(log: &TurnLog) -> Result<(), StoreError> {
    log.write(|writing| {
        Box::pin(async move {
            let first = writing.fold().last_event();
            writing.push(Record::Admitted {
                digest: String::new(),
                first,
                hand: None,
                metadata: raw_json("null"),
                prompt: raw_json("\"parts\""),
                turn: PARTS_TURN.to_owned(),
            })?;
            writing.push(Record::Status {
                status: Status::Running,
                turn: PARTS_TURN.to_owned(),
            })?;
            writing.commit(Point::Admission).await.map(drop)
        })
    })
    .await
}

fn raw_json(text: &str) -> Box<RawValue> {
    RawValue::from_string(text.to_owned()).expect("a fixed JSON literal parses")
}

async fn parts(
    log: &TurnLog,
    attempt: &str,
    block: (u32, PartKind),
    texts: Vec<String>,
) -> Result<u64, StoreError> {
    let attempt = attempt.to_owned();
    log.write(move |writing| {
        Box::pin(async move {
            for (seq, text) in (0_u32..).zip(texts) {
                writing.push(Record::Part {
                    attempt: attempt.clone(),
                    block: block.0,
                    kind: block.1,
                    seq,
                    text,
                    turn: PARTS_TURN.to_owned(),
                })?;
            }
            writing.commit(Point::Progress).await
        })
    })
    .await
}

async fn sealed(
    rng: &mut Rng,
    log: &TurnLog,
    (attempt, before): (&str, u64),
) -> Result<Sealed, StoreError> {
    let shapes = [
        (0, PartKind::Signature),
        (0, PartKind::Thinking),
        (1, PartKind::Input),
    ];
    let (mut blocks, mut texts, mut rows) = (Vec::new(), Vec::new(), Vec::new());
    for (block, kind) in shapes {
        let batch = (0..rng.range(PART_COUNTS.start, PART_COUNTS.end))
            .map(|_| part_text(rng))
            .collect::<Vec<_>>();
        let whole = batch.concat();
        blocks.push(PartBlock {
            block,
            bytes: whole.len() as u64,
            digest: blake3(whole.as_bytes()).to_hex().as_str().to_owned(),
            kind,
            parts: u32::try_from(batch.len()).expect("a part count fits"),
        });
        texts.push(whole);
        rows.push(parts(log, attempt, (block, kind), batch).await?);
    }
    let response = Response {
        attempt: attempt.to_owned(),
        blocks,
        first: before,
        last: rows.iter().copied().max().unwrap_or_default(),
    };
    let record = Record::Responded {
        attempt: response.attempt.clone(),
        blocks: response.blocks.clone(),
        first: response.first,
        last: response.last,
        turn: PARTS_TURN.to_owned(),
    };
    log.write(move |writing| {
        Box::pin(async move {
            writing.push(record)?;
            writing.commit(Point::Progress).await.map(drop)
        })
    })
    .await?;
    Ok(Sealed { response, texts })
}

async fn events(rng: &mut Rng, log: &TurnLog) -> Result<(), StoreError> {
    for _ in 0..rng.range(PART_EVENTS.start, PART_EVENTS.end) {
        let event = raw_json(&format!("\"{}\"", part_text(rng)));
        log.write(move |writing| {
            Box::pin(async move {
                let seq = writing.next_event();
                writing.push(Record::Event {
                    at: seq,
                    event,
                    seq,
                    turn: Some(PARTS_TURN.to_owned()),
                })?;
                writing.commit(Point::Progress).await.map(drop)
            })
        })
        .await?;
    }
    Ok(())
}

fn read_back(rows: &[(u64, String)], sealed: &Sealed) -> Result<Vec<String>, String> {
    let response = &sealed.response;
    let mut texts = vec![String::new(); response.blocks.len()];
    let decoded = nanocode_turnlog::rows(rows)
        .map_err(|error| format!("formats: response part rows do not decode: {error}"))?;
    for row in decoded
        .iter()
        .filter(|row| (response.first..=response.last).contains(&row.seq))
    {
        let records = row
            .records()
            .map_err(|error| format!("formats: a response part row does not decode: {error}"))?;
        for record in records {
            let Record::Part {
                attempt,
                block,
                kind,
                text,
                ..
            } = record
            else {
                continue;
            };
            if attempt != response.attempt {
                continue;
            }
            let Some(at) = response
                .blocks
                .iter()
                .position(|known| (known.block, known.kind) == (block, kind))
            else {
                return Err(format!(
                    "formats: response {attempt} holds a part of unsealed block {block} {kind:?}"
                ));
            };
            texts[at].push_str(&text);
        }
    }
    Ok(texts)
}

async fn responded(rng: &mut Rng, stats: &mut FormatsStats, released: bool) -> Result<(), String> {
    let failed = |error: StoreError| format!("formats: a response part write: {error}");
    let host: Arc<dyn LogHost> = Arc::new(MemoryLog::new());
    let ratio = if rng.chance(RESPONDED_PPM) {
        1
    } else {
        SNAPSHOT_RATIO_NEVER
    };
    let log = nanocode_turnlog::sim::open(Arc::clone(&host), PARTS_THREAD)
        .await
        .map_err(failed)?
        .snapshot_ratio(ratio);
    admitted(&log).await.map_err(failed)?;
    if !released {
        let refused = parts(
            &log,
            "unreleased",
            (0, PartKind::Text),
            vec![part_text(rng)],
        )
        .await;
        if !matches!(refused, Err(StoreError::NotCommitted(_))) {
            return Err(format!(
                "formats: an unreleased build writes a response part: {refused:?}"
            ));
        }
        stats.refusals += 1;
        return Ok(());
    }
    let before = parts(
        &log,
        "unsealed",
        (0, PartKind::Thinking),
        vec![part_text(rng), part_text(rng)],
    )
    .await
    .map_err(failed)?;
    let sealed = sealed(rng, &log, ("sealed", before))
        .await
        .map_err(failed)?;
    events(rng, &log).await.map_err(failed)?;
    let live = log.read(|fold| fold.responses(PARTS_TURN).to_vec()).await;
    if live != [sealed.response.clone()] {
        return Err(format!(
            "formats: the writer indexes responses {live:?}, not {:?}",
            sealed.response
        ));
    }
    drop(log);
    let reopened = nanocode_turnlog::sim::open(Arc::clone(&host), PARTS_THREAD)
        .await
        .map_err(failed)?;
    let index = reopened
        .read(|fold| fold.responses(PARTS_TURN).to_vec())
        .await;
    if index != [sealed.response.clone()] {
        return Err(format!(
            "formats: a reopened log indexes responses {index:?}, not the one sealed response {:?}",
            sealed.response
        ));
    }
    let rows = host
        .scan(PARTS_THREAD, 0, SCAN_END)
        .await
        .map_err(|error| format!("formats: the response log does not scan: {error}"))?;
    let read = read_back(&rows, &sealed)?;
    if read != sealed.texts {
        return Err(format!(
            "formats: sealed rows {}..={} read back {:?} bytes, not {:?}, from rows {:?}",
            sealed.response.first,
            sealed.response.last,
            read.iter().map(String::len).collect::<Vec<_>>(),
            sealed.texts.iter().map(String::len).collect::<Vec<_>>(),
            rows.iter()
                .map(|(seq, body)| (*seq, body.chars().next()))
                .collect::<Vec<_>>()
        ));
    }
    stats.written_rows += rows.len() as u64;
    Ok(())
}

async fn forged(rng: &mut Rng, stats: &mut FormatsStats) -> Result<(), String> {
    let failed = |error: StoreError| format!("formats: a forged response write: {error}");
    let host: Arc<dyn LogHost> = Arc::new(MemoryLog::new());
    let log = nanocode_turnlog::sim::open(Arc::clone(&host), PARTS_THREAD)
        .await
        .map_err(failed)?;
    admitted(&log).await.map_err(failed)?;
    let batch = (0..rng.range(PART_COUNTS.start, PART_COUNTS.end))
        .map(|_| part_text(rng))
        .collect::<Vec<_>>();
    let whole = batch.concat();
    let parts_count = u32::try_from(batch.len()).expect("a part count fits");
    let row = parts(&log, "forged", (0, PartKind::Text), batch)
        .await
        .map_err(failed)?;
    let (bytes, parts_count) = if rng.chance(RESPONDED_PPM) {
        (whole.len() as u64 + 1, parts_count)
    } else {
        (whole.len() as u64, parts_count + 1)
    };
    let record = Record::Responded {
        attempt: "forged".to_owned(),
        blocks: vec![PartBlock {
            block: 0,
            bytes,
            digest: blake3(whole.as_bytes()).to_hex().as_str().to_owned(),
            kind: PartKind::Text,
            parts: parts_count,
        }],
        first: row,
        last: row,
        turn: PARTS_TURN.to_owned(),
    };
    let sealed = log
        .write(move |writing| {
            Box::pin(async move {
                writing.push(record)?;
                writing.commit(Point::Progress).await.map(drop)
            })
        })
        .await;
    if sealed.is_ok() {
        return Err(format!(
            "formats: a seal of {bytes} bytes in {parts_count} parts was accepted over {} bytes it streamed",
            whole.len()
        ));
    }
    stats.refusals += 1;
    Ok(())
}

async fn response_parts(rng: &mut Rng, stats: &mut FormatsStats) -> Result<(), String> {
    let released = rng.chance(RESPONDED_PPM);
    log_sim::release_response_parts(released);
    log_sim::release_written_ahead(released);
    let mut checked = responded(rng, stats, released).await;
    if released && checked.is_ok() {
        checked = forged(rng, stats).await;
    }
    log_sim::release_written_ahead(false);
    log_sim::release_response_parts(false);
    checked
}
