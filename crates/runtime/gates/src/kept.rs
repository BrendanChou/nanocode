use nanocode_sync::{Pages, SectionBytes};
use std::sync::Arc;

use nanocode_durability_core::{
    DIGEST_BYTES, Digest, FoldError, PackRead, PackSource, Packed, SectionSource, Snapshot, Split,
    StoreError, Values,
};
use nanocode_gatelog::sections::{self, Assembled, Assembler, Chunks, Section, Sections};
use nanocode_gatelog::{
    Codec, GateStore, Hash, Head as GateHead, LiveContext, LiveError, LiveSections, Session,
    SnapshotReader, SnapshotSink, SnapshotWriter, Tip, WireError, seal_snapshot_with,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::sim::Refusal;
use crate::turns::SnapshotTurns;

const LENGTH_BYTES: usize = std::mem::size_of::<u64>();

const JSON_STATE: u8 = 0;

const PACKED_STATE: u8 = 1;

pub(crate) enum Sealed {
    Body { bytes: Vec<u8>, required_len: u64 },
    Chunked(sections::Sealed),
}

impl Sealed {
    pub(crate) const fn len(&self) -> u64 {
        match self {
            Self::Body { bytes, .. } => bytes.len() as u64,
            Self::Chunked(sealed) => sealed.len,
        }
    }

    pub(crate) const fn required_len(&self) -> u64 {
        match self {
            Self::Body { required_len, .. } => *required_len,
            Self::Chunked(sealed) => sealed.required_len,
        }
    }
}

pub(crate) async fn read_snapshot(
    store: &dyn GateStore,
    session: &Session,
) -> Result<Option<Assembled>, StoreError> {
    let mut assembler = Assembler::new(session.key());
    if crate::sim::mutated(crate::sim::Mutation::SnapshotHeadMisread) {
        let mut misread = Misread(&mut assembler);
        store.snapshot_rows(session, &mut misread).await?;
    } else {
        store.snapshot_rows(session, &mut assembler).await?;
    }
    let opened = assembler.opened();
    let refusal = if assembler.unread() {
        Refusal::Version
    } else {
        Refusal::Broken
    };
    let assembled = assembler.finish();
    if opened && assembled.is_none() {
        crate::sim::refused_sections(refusal);
    }
    Ok(assembled)
}

pub(crate) async fn read_snapshot_and_tip(
    store: &dyn GateStore,
    session: &Session,
) -> Result<Option<(Assembled, Tip)>, StoreError> {
    let mut assembler = Assembler::new(session.key());
    let tip = if crate::sim::mutated(crate::sim::Mutation::SnapshotHeadMisread) {
        let mut misread = Misread(&mut assembler);
        store.snapshot_rows_and_tip(session, &mut misread).await?
    } else {
        store.snapshot_rows_and_tip(session, &mut assembler).await?
    };
    let opened = assembler.opened();
    let refusal = if assembler.unread() {
        Refusal::Version
    } else {
        Refusal::Broken
    };
    let assembled = assembler.finish();
    if opened && assembled.is_none() {
        crate::sim::refused_sections(refusal);
    }
    Ok(assembled.zip(tip))
}

type LiveDecoded = (Option<Kept>, u64, u64, LiveContext);

struct Misread<'a>(&'a mut Assembler);

impl SnapshotSink for Misread<'_> {
    fn row(&mut self, key: &[u8], body: &[u8]) -> Result<(), StoreError> {
        let mut body = body.to_vec();
        if key.is_empty()
            && let Some(byte) = body.get_mut(1)
        {
            *byte ^= 0x40;
        }
        self.0.row(key, &body)
    }
}

pub(crate) struct Kept {
    pub(crate) last: u64,
    pub(crate) root: u64,
    pub(crate) check: Option<u64>,
    pub(crate) template: Option<Hash>,
    pub(crate) route: Option<Vec<u8>>,
    pub(crate) fold: Snapshot,
    pub(crate) turns: Option<SnapshotTurns>,
}

#[derive(Deserialize, Serialize)]
struct Head {
    last: u64,
    root: u64,
    check: Option<u64>,
    template: Option<Hash>,
    route: Option<Vec<u8>>,
    family: String,
    format: u32,
    seq: u64,
    applied: u64,
    values: Values,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turns: Option<SnapshotTurns>,
}

fn write_part(writer: &mut SnapshotWriter, part: &[u8]) -> Result<(), WireError> {
    writer.write(&(part.len() as u64).to_le_bytes())?;
    writer.write(part)
}

enum Sealing {
    Wire(WireError),
    Fold(String),
}

impl From<WireError> for Sealing {
    fn from(error: WireError) -> Self {
        Self::Wire(error)
    }
}

impl From<Sealing> for String {
    fn from(error: Sealing) -> Self {
        match error {
            Sealing::Wire(error) => error.to_string(),
            Sealing::Fold(error) => error,
        }
    }
}

impl Kept {
    pub(crate) fn encode_live_only(
        last: u64,
        root: u64,
        check: Option<u64>,
        session_key: u64,
        codec: Codec,
        live: &LiveContext,
        chunks: &Chunks,
    ) -> Result<Option<Sealed>, String> {
        assert!(last > 0, "a live checkpoint covers at least one gate");
        let head = Head {
            last,
            root,
            check,
            template: None,
            route: None,
            family: String::new(),
            format: 0,
            seq: 0,
            applied: 0,
            values: Values::default(),
            turns: None,
        };
        let head = serde_json::to_vec(&head).map_err(|error| error.to_string())?;
        if sectioned_written() {
            let Some(parts) = live.sections() else {
                return Ok(None);
            };
            let state = State::Json(b"null".to_vec());
            return seal_sectioned(
                session_key,
                codec,
                (&head, Vec::new()),
                &state,
                Some(parts),
                Vec::new(),
                (live, chunks),
            )
            .map(Some);
        }
        if !live.kept_fits() {
            return Ok(None);
        }
        seal_snapshot_with(session_key, codec, |writer| {
            write_part(writer, &head)?;
            writer.write(&[JSON_STATE])?;
            write_part(writer, b"null")?;
            live.kept_each(|bytes| writer.write(bytes))?;
            Ok::<(), Sealing>(())
        })
        .map(|body| {
            Some(Sealed::Body {
                required_len: body.len() as u64,
                bytes: body,
            })
        })
        .map_err(String::from)
    }

    pub(crate) fn encode(
        mut self,
        session_key: u64,
        codec: Codec,
        live: &LiveContext,
        chunks: &Chunks,
    ) -> Result<Sealed, String> {
        let values = match chunked_written() {
            true => std::mem::take(&mut self.fold.values)
                .digests()
                .iter()
                .flat_map(|digest| *digest.as_bytes())
                .collect(),
            false => Vec::new(),
        };
        let head = Head {
            last: self.last,
            root: self.root,
            check: self.check,
            template: self.template,
            route: self.route,
            family: self.fold.family,
            format: self.fold.format,
            seq: self.fold.seq,
            applied: self.fold.applied,
            values: self.fold.values,
            turns: self.turns,
        };
        let head = serde_json::to_vec(&head).map_err(|error| error.to_string())?;
        let packed = self.fold.packed.take();
        let state = self.fold.state;
        if sectioned_written() {
            let (state, sections) = match &packed {
                Some(Packed::Deferred(source)) => {
                    match source.split().map_err(|error| error.to_string())? {
                        Some(Split { head, sections }) => (State::Packed(head), sections),
                        None => (
                            State::Packed(
                                Packed::Deferred(Arc::clone(source))
                                    .into_bytes()
                                    .map_err(|error| error.to_string())?,
                            ),
                            Vec::new(),
                        ),
                    }
                }
                Some(Packed::Bytes(bytes)) => (State::Packed(bytes.clone()), Vec::new()),
                None => (State::Json(state.get().as_bytes().to_vec()), Vec::new()),
            };
            return seal_sectioned(
                session_key,
                codec,
                (&head, values),
                &state,
                live.sections(),
                sections,
                (live, chunks),
            );
        }
        let fits = live.kept_fits();
        seal_snapshot_with(session_key, codec, |writer| {
            write_part(writer, &head)?;
            match &packed {
                Some(packed) => {
                    writer.write(&[PACKED_STATE])?;
                    writer.write(&packed.len().to_le_bytes())?;
                    let mut failed = None;
                    let written = packed.write_into(&mut |bytes| {
                        writer.write(bytes).map_err(|error| {
                            let reason = error.to_string();
                            failed = Some(error);
                            FoldError::Encode(reason)
                        })
                    });
                    if let Some(error) = failed {
                        return Err(Sealing::Wire(error));
                    }
                    written.map_err(|error| Sealing::Fold(error.to_string()))?;
                }
                None => {
                    writer.write(&[JSON_STATE])?;
                    write_part(writer, state.get().as_bytes())?;
                }
            }
            let held = writer.written();
            assert!(
                held > 2 * LENGTH_BYTES as u64 + head.len() as u64,
                "a payload holds its head and fold"
            );
            if fits {
                live.kept_each(|bytes| writer.write(bytes))?;
            }
            Ok::<(), Sealing>(())
        })
        .map(|bytes| Sealed::Body {
            required_len: bytes.len() as u64,
            bytes,
        })
        .map_err(String::from)
    }

    pub(crate) fn decode(
        session_key: u64,
        body: &[u8],
        verified: bool,
        pages: &[(u8, Arc<Pages>)],
    ) -> Option<Self> {
        let verify = !verified && !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked);
        if sections::sectioned(body) {
            let opened = Sections::open(session_key, body, verify).ok()?;
            let mut reader = opened.reader(sections::HEAD).ok()??;
            let (mut head, kind, state_len) = read_head(&mut reader)?;
            sectioned_values(&mut head, &opened)?;
            let (state, packed) = read_sectioned_state(
                &mut reader,
                &opened,
                session_key,
                body,
                kind,
                state_len,
                false,
                pages,
            )?;
            return Some(Self::of(head, state, packed));
        }
        let mut reader = SnapshotReader::open(session_key, body, verify).ok()?;
        let (head, kind, state_len) = read_head(&mut reader)?;
        let (state, packed) = read_state(&mut reader, session_key, body, kind, state_len, false)?;
        Some(Self::of(head, state, packed))
    }

    pub(crate) fn decode_live(
        session_key: u64,
        body: &[u8],
        tip: Tip,
        unvalidated: bool,
        verified: bool,
        pages: &[(u8, Arc<Pages>)],
    ) -> Option<(Option<Self>, u64, u64, LiveContext)> {
        let verify = !verified && !crate::sim::mutated(crate::sim::Mutation::SnapshotUnchecked);
        if sections::sectioned(body) {
            return match Self::decode_sectioned_live(
                session_key,
                body,
                tip,
                unvalidated,
                verify,
                pages,
            ) {
                Ok(decoded) => decoded,
                Err(refusal) => {
                    crate::sim::refused_sections(refusal);
                    None
                }
            };
        }
        let mut reader = SnapshotReader::open(session_key, body, verify).ok()?;
        let (head, kind, state_len) = read_head(&mut reader)?;
        if reader.remaining() <= state_len {
            return None;
        }
        let exact =
            tip.head.last == head.last && tip.head.root == head.root && tip.check == head.check;
        if exact || unvalidated {
            let (state, packed) =
                read_state(&mut reader, session_key, body, kind, state_len, true)?;
            let live = LiveContext::from_kept_reader(tip.head, &mut reader).ok()?;
            let (snap_seq, snap_root) = (head.last, head.root);
            return Some((
                Some(Self::of(head, state, packed)),
                snap_seq,
                snap_root,
                live,
            ));
        }
        if head.last == 0
            || head.check.is_none()
            || tip.head.last < head.last
            || tip.head.root != head.root
        {
            return None;
        }
        let snap_head = GateHead {
            epoch: tip.head.epoch,
            last: head.last,
            root: head.root,
            deferred_base: 0,
        };
        reader.skip(state_len).ok()?;
        let live = LiveContext::from_kept_reader(snap_head, &mut reader).ok()?;
        Some((None, head.last, head.root, live))
    }

    fn decode_sectioned_live(
        session_key: u64,
        body: &[u8],
        tip: Tip,
        unvalidated: bool,
        verify: bool,
        pages: &[(u8, Arc<Pages>)],
    ) -> Result<Option<LiveDecoded>, Refusal> {
        let broken = Refusal::Broken;
        let opened = Sections::open(session_key, body, verify).map_err(|_| broken)?;
        let mut reader = opened
            .reader(sections::HEAD)
            .map_err(|_| broken)?
            .ok_or(broken)?;
        let (mut head, kind, state_len) = read_head(&mut reader).ok_or(broken)?;
        sectioned_values(&mut head, &opened).ok_or(broken)?;
        let exact =
            tip.head.last == head.last && tip.head.root == head.root && tip.check == head.check;
        let partial = !(head.last == 0
            || head.check.is_none()
            || tip.head.last < head.last
            || tip.head.root != head.root);
        if !(exact || unvalidated || partial) {
            return Ok(None);
        }
        let restored = if exact || unvalidated {
            Some(
                read_sectioned_state(
                    &mut reader,
                    &opened,
                    session_key,
                    body,
                    kind,
                    state_len,
                    true,
                    pages,
                )
                .ok_or(broken)?,
            )
        } else {
            reader.skip(state_len).map_err(|_| broken)?;
            None
        };
        let live_len = reader.read_u64().map_err(|_| broken)?;
        if live_len == 0 {
            return Ok(None);
        }
        if live_len != reader.remaining() {
            return Err(broken);
        }
        let state = reader.read_vec(live_len).map_err(|_| broken)?;
        let cold = opened
            .unpacked(sections::GATELOG_COLD, session_key)
            .map_err(|_| broken)?
            .ok_or(broken)?;
        let index = opened
            .unpacked(sections::GATELOG_INDEX, session_key)
            .map_err(|_| broken)?
            .ok_or(broken)?;
        let live_head = match restored {
            Some(_) => tip.head,
            None => GateHead {
                epoch: tip.head.epoch,
                last: head.last,
                root: head.root,
                deferred_base: 0,
            },
        };
        let live =
            LiveContext::from_sections(live_head, &state, &cold, &index).map_err(|error| {
                match error {
                    LiveError::Version { .. } => Refusal::Version,
                    _ => broken,
                }
            })?;
        for kind in [
            sections::GATELOG_COLD,
            sections::GATELOG_INDEX,
            sections::FOLD_COLD,
        ] {
            if let Some(entry) = opened.entry(kind) {
                live.stored_section(kind, (entry.codec == sections::RAW).then_some(entry.len));
            }
        }
        let (snap_seq, snap_root) = (head.last, head.root);
        let kept = restored.map(|(state, packed)| Self::of(head, state, packed));
        Ok(Some((kept, snap_seq, snap_root, live)))
    }

    fn of(head: Head, state: Box<RawValue>, packed: Option<Packed>) -> Self {
        let fold = Snapshot {
            family: head.family,
            format: head.format,
            seq: head.seq,
            applied: head.applied,
            values: head.values,
            state,
            packed,
        };
        Self {
            last: head.last,
            root: head.root,
            check: head.check,
            template: head.template,
            route: head.route,
            fold,
            turns: head.turns,
        }
    }
}

fn source_regions(source: &dyn SectionSource) -> Vec<sections::Region> {
    source
        .regions()
        .into_iter()
        .filter_map(|(start, cut)| {
            Some(sections::Region {
                start: usize::try_from(start).ok()?,
                cut: cut.and_then(|cut| usize::try_from(cut).ok()),
            })
        })
        .collect()
}

fn sectioned_written() -> bool {
    nanocode_gatelog::formats::snapshot_writable() >= nanocode_gatelog::formats::SECTIONED_SNAPSHOT
}

fn chunked_written() -> bool {
    nanocode_gatelog::formats::snapshot_writable() >= nanocode_gatelog::formats::CHUNKED_SNAPSHOT
}

enum State {
    Json(Vec<u8>),
    Packed(Vec<u8>),
}

fn seal_sectioned(
    session_key: u64,
    codec: Codec,
    (head, values): (&[u8], Vec<u8>),
    state: &State,
    live: Option<LiveSections>,
    fold: Vec<(u8, Arc<dyn SectionSource>)>,
    (context, chunks): (&LiveContext, &Chunks),
) -> Result<Sealed, String> {
    let live = live.unwrap_or_default();
    let chunked = chunked_written();
    let cold_regions = live.cold_regions();
    let index_regions = live.index_regions();
    let pack = |kind: u8, plain: Vec<u8>| {
        if context.stays_raw(kind, plain.len()) {
            return Ok(Section::raw(kind, plain));
        }
        Section::packed(kind, codec, session_key, plain).map_err(|error| error.to_string())
    };
    let (kind, state) = match state {
        State::Json(json) => (JSON_STATE, json.as_slice()),
        State::Packed(packed) => (PACKED_STATE, packed.as_slice()),
    };
    let first = Section::streamed(sections::HEAD, codec, |writer| {
        write_part(writer, head)?;
        writer.write(&[kind])?;
        write_part(writer, state)?;
        write_part(writer, &live.state)
    })
    .map_err(|error: WireError| error.to_string())?;
    let pre_chunk = chunked && {
        let mut raw_total = first
            .len()
            .saturating_add(live.cold.len())
            .saturating_add(live.index.len())
            .saturating_add(values.len());
        for (_, source) in &fold {
            raw_total = raw_total
                .saturating_add(usize::try_from(source.section_len()).unwrap_or(usize::MAX));
        }
        sections::chunks_pay(raw_total)
    };
    let cold_raw =
        (!pre_chunk && chunked && !context.stays_raw(sections::GATELOG_COLD, live.cold.len()))
            .then(|| live.cold.clone());
    let index_raw = (!pre_chunk
        && chunked
        && !index_regions.is_empty()
        && !context.stays_raw(sections::GATELOG_INDEX, live.index.len()))
    .then(|| live.index.clone());
    let mut all = vec![
        first,
        if pre_chunk {
            Section::raw(sections::GATELOG_COLD, live.cold)
        } else {
            pack(sections::GATELOG_COLD, live.cold)?
        },
        if pre_chunk && !index_regions.is_empty() {
            Section::raw(sections::GATELOG_INDEX, live.index)
        } else {
            pack(sections::GATELOG_INDEX, live.index)?
        },
    ];
    let mut sources = Vec::with_capacity(fold.len());
    for (kind, source) in fold {
        if kind < sections::FOLD_COLD || all.iter().any(|section| section.kind == kind) {
            return Err(format!(
                "a fold keeps section kind {kind}, which it can't own"
            ));
        }
        sources.push((kind, Arc::clone(&source)));
        let mut section = if !pre_chunk
            && kind == sections::FOLD_COLD
            && !context.stays_raw(
                kind,
                usize::try_from(source.section_len()).unwrap_or(usize::MAX),
            ) {
            let mut plain = Vec::with_capacity(usize::try_from(source.section_len()).unwrap_or(0));
            source
                .write_section(&mut |chunk| {
                    plain.extend_from_slice(chunk);
                    Ok(())
                })
                .map_err(|error| error.to_string())?;
            pack(kind, plain)?
        } else {
            Section::sourced(kind, source)
        };
        if !sections::REQUIRED.contains(&kind) {
            section.flags = sections::OPTIONAL;
        }
        all.push(section);
    }
    if !all
        .iter()
        .any(|section| section.kind == sections::FOLD_COLD)
    {
        all.push(Section::raw(sections::FOLD_COLD, Vec::new()));
    }
    if !values.is_empty() {
        all.push(Section::raw(sections::VALUES, values));
    }
    let total: usize = all.iter().map(Section::len).sum();
    if chunked && sections::chunks_pay(total) {
        let (mut cold_raw, mut index_raw) = (cold_raw, index_raw);
        for section in &mut all {
            let flags = section.flags;
            if section.kind == sections::GATELOG_COLD {
                let raw = cold_raw
                    .take()
                    .unwrap_or_else(|| std::mem::take(&mut section.bytes));
                *section = Section::raw(sections::GATELOG_COLD, raw).regions(cold_regions.clone());
            } else if section.kind == sections::VALUES {
                let raw = std::mem::take(&mut section.bytes);
                *section = Section::raw(sections::VALUES, raw).regions(vec![sections::Region {
                    start: 0,
                    cut: None,
                }]);
            } else if section.kind == sections::GATELOG_INDEX && !index_regions.is_empty() {
                let raw = index_raw
                    .take()
                    .unwrap_or_else(|| std::mem::take(&mut section.bytes));
                *section =
                    Section::raw(sections::GATELOG_INDEX, raw).regions(index_regions.clone());
            } else if let Some((_, source)) = sources.iter().find(|(kind, _)| *kind == section.kind)
                && let regions = source_regions(source.as_ref())
                && !regions.is_empty()
            {
                *section = Section::sourced(section.kind, Arc::clone(source)).regions(regions);
            }
            section.flags = flags;
        }
    }
    for section in &all {
        context.stored_section(
            section.kind,
            (section.codec == sections::RAW).then(|| section.len()),
        );
    }
    let required_len: u64 = (2 + all.len() * 24 + 8) as u64
        + all
            .iter()
            .filter(|section| section.flags & sections::OPTIONAL == 0)
            .map(|section| section.len() as u64)
            .sum::<u64>();
    if chunked {
        return sections::seal_chunked(session_key, all, chunks)
            .map(Sealed::Chunked)
            .map_err(|error| error.to_string());
    }
    sections::seal_sections(session_key, all)
        .map(|bytes| Sealed::Body {
            bytes,
            required_len,
        })
        .map_err(|error| error.to_string())
}

fn read_sectioned_state(
    reader: &mut SnapshotReader<'_>,
    opened: &Sections<'_>,
    session_key: u64,
    body: &[u8],
    kind: u8,
    state_len: u64,
    past: bool,
    pages: &[(u8, Arc<Pages>)],
) -> Option<(Box<RawValue>, Option<Packed>)> {
    match kind {
        JSON_STATE => read_state(reader, session_key, body, kind, state_len, past),
        PACKED_STATE => {
            let mut kept = Vec::new();
            for entry in opened.entries() {
                if entry.kind >= sections::FOLD_COLD && entry.kind != sections::VALUES {
                    let held = match pages.iter().find(|(kind, _)| *kind == entry.kind) {
                        Some((_, pages)) => SectionBytes::Paged(Arc::clone(pages)),
                        None => {
                            let bytes = opened.unpacked(entry.kind, session_key).ok()??;
                            SectionBytes::Whole(Arc::<[u8]>::from(bytes.as_ref()))
                        }
                    };
                    kept.push((entry.kind, held));
                }
            }
            let (body_box, state_bytes, at) = if past {
                let bytes = reader.read_vec(state_len).ok()?;
                (Box::default(), Some(bytes.into_boxed_slice()), 0)
            } else {
                let at = reader.len() - reader.remaining();
                (body.into(), None, at)
            };
            let sealed = SealedState {
                body: body_box,
                state: state_bytes,
                session_key,
                at,
                len: state_len,
                sections: Some(kept),
            };
            Some((
                RawValue::NULL.to_owned(),
                Some(Packed::Deferred(Arc::new(sealed))),
            ))
        }
        _ => None,
    }
}

fn sectioned_values(head: &mut Head, opened: &Sections<'_>) -> Option<()> {
    let Some(bytes) = opened.raw(sections::VALUES).ok()? else {
        return Some(());
    };
    if !head.values.is_empty() || bytes.len() % DIGEST_BYTES != 0 {
        return None;
    }
    head.values = Values::of(
        bytes
            .chunks_exact(DIGEST_BYTES)
            .map(|digest| Digest::from_bytes(digest.try_into().expect("a digest chunk")))
            .collect(),
    );
    Some(())
}

fn read_head(reader: &mut SnapshotReader<'_>) -> Option<(Head, u8, u64)> {
    let head_len = reader.read_u64().ok()?;
    let head = reader.read_vec(head_len).ok()?;
    let head: Head = serde_json::from_slice(&head).ok()?;
    let kind = reader.read_u8().ok()?;
    let state_len = reader.read_u64().ok()?;
    if state_len > reader.remaining() {
        return None;
    }
    Some((head, kind, state_len))
}

fn read_state(
    reader: &mut SnapshotReader<'_>,
    session_key: u64,
    body: &[u8],
    kind: u8,
    state_len: u64,
    past: bool,
) -> Option<(Box<RawValue>, Option<Packed>)> {
    match kind {
        JSON_STATE => {
            let json = String::from_utf8(reader.read_vec(state_len).ok()?).ok()?;
            Some((RawValue::from_string(json).ok()?, None))
        }
        PACKED_STATE => {
            if past {
                let bytes = reader.read_vec(state_len).ok()?;
                return Some((RawValue::NULL.to_owned(), Some(Packed::Bytes(bytes))));
            }
            let at = reader.len() - reader.remaining();
            let sealed = SealedState {
                body: body.into(),
                state: None,
                session_key,
                at,
                len: state_len,
                sections: None,
            };
            Some((
                RawValue::NULL.to_owned(),
                Some(Packed::Deferred(Arc::new(sealed))),
            ))
        }
        _ => None,
    }
}

struct SealedState {
    body: Box<[u8]>,
    state: Option<Box<[u8]>>,
    session_key: u64,
    at: u64,
    len: u64,
    sections: Option<Vec<(u8, SectionBytes)>>,
}

impl SealedState {
    fn opened(&self) -> Result<SnapshotReader<'_>, FoldError> {
        let failed = |error: WireError| FoldError::Encode(error.to_string());
        let mut reader = match self.sections {
            Some(_) => Sections::open(self.session_key, &self.body, false)
                .and_then(|opened| opened.reader(sections::HEAD))
                .map_err(failed)?
                .ok_or_else(|| {
                    FoldError::Encode("a sectioned snapshot lost its head".to_owned())
                })?,
            None => SnapshotReader::open(self.session_key, &self.body, false).map_err(failed)?,
        };
        reader
            .skip(self.at)
            .map_err(|error| FoldError::Encode(error.to_string()))?;
        Ok(reader)
    }
}

impl PackSource for SealedState {
    fn packed_len(&self) -> u64 {
        self.len
    }

    fn pack_into(
        &self,
        write: &mut dyn FnMut(&[u8]) -> Result<(), FoldError>,
    ) -> Result<(), FoldError> {
        if let Some(state) = &self.state {
            return write(state);
        }
        let mut reader = self.opened()?;
        let mut failed = None;
        let read = reader.each(self.len, |chunk| {
            write(chunk).map_err(|error| {
                let reason = error.to_string();
                failed = Some(error);
                WireError::Codec(reason)
            })
        });
        if let Some(error) = failed {
            return Err(error);
        }
        read.map_err(|error| FoldError::Encode(error.to_string()))
    }

    fn reader(&self) -> Result<Box<dyn PackRead + '_>, FoldError> {
        if let Some(state) = &self.state {
            return Ok(Box::new(SliceRead {
                bytes: state,
                sections: self.sections.as_deref().unwrap_or_default(),
            }));
        }
        Ok(Box::new(SealedRead {
            reader: self.opened()?,
            left: self.len,
            sections: self.sections.as_deref().unwrap_or_default(),
        }))
    }

    fn split(&self) -> Result<Option<Split>, FoldError> {
        let Some(kept) = &self.sections else {
            return Ok(None);
        };
        let mut head = Vec::with_capacity(usize::try_from(self.len).unwrap_or(0));
        self.pack_into(&mut |chunk| {
            head.extend_from_slice(chunk);
            Ok(())
        })?;
        Ok(Some(Split {
            head,
            sections: kept
                .iter()
                .map(|(kind, bytes)| (*kind, Arc::new(bytes.clone()) as Arc<dyn SectionSource>))
                .collect(),
        }))
    }
}

struct SliceRead<'a> {
    bytes: &'a [u8],
    sections: &'a [(u8, SectionBytes)],
}

impl PackRead for SliceRead<'_> {
    fn remaining(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact(&mut self, into: &mut [u8]) -> Result<(), FoldError> {
        if into.len() > self.bytes.len() {
            return Err(FoldError::Encode("a packed state ended early".to_owned()));
        }
        into.copy_from_slice(&self.bytes[..into.len()]);
        self.bytes = &self.bytes[into.len()..];
        Ok(())
    }

    fn section(&self, kind: u8) -> Option<SectionBytes> {
        self.sections
            .iter()
            .find(|(kept, _)| *kept == kind)
            .map(|(_, bytes)| bytes.clone())
    }
}

struct SealedRead<'a> {
    reader: SnapshotReader<'a>,
    left: u64,
    sections: &'a [(u8, SectionBytes)],
}

impl PackRead for SealedRead<'_> {
    fn remaining(&self) -> u64 {
        self.left
    }

    fn section(&self, kind: u8) -> Option<SectionBytes> {
        self.sections
            .iter()
            .find(|(held, _)| *held == kind)
            .map(|(_, bytes)| bytes.clone())
    }

    fn read_exact(&mut self, out: &mut [u8]) -> Result<(), FoldError> {
        if out.len() as u64 > self.left {
            return Err(FoldError::Encode(format!(
                "a packed read of {} bytes passes the {} left",
                out.len(),
                self.left
            )));
        }
        self.reader
            .read_exact(out)
            .map_err(|error| FoldError::Encode(error.to_string()))?;
        self.left -= out.len() as u64;
        Ok(())
    }
}
