use std::{
    fs,
    io::{self, Write as _},
    path::{Path, PathBuf},
};

use nanocode_zstd::{DecoderOptions, FrameHeader, StreamingDecoder, parse_frame_header};

use super::sync_journal;

const SUFFIX: &str = ".zst";
const FORMAT: u8 = 2;
const FIRST_FORMAT: u8 = 1;
static DICTIONARY: &[u8] = include_bytes!("session2.dict");
static FIRST_DICTIONARY: &[u8] = include_bytes!("session.dict");

pub(super) fn archived(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(SUFFIX);
    path.with_file_name(name)
}

pub(super) fn unarchived(name: &str) -> Option<&str> {
    name.strip_suffix(SUFFIX)
}

pub(super) fn exists(path: &Path) -> bool {
    path.is_file() || archived(path).is_file()
}

pub(super) fn decompress(archive: &[u8]) -> io::Result<Vec<u8>> {
    let invalid = |message: &str| io::Error::new(io::ErrorKind::InvalidData, message.to_owned());
    let (dictionary, frame) = match archive.split_first() {
        Some((&FORMAT, frame)) => (DICTIONARY, frame),
        Some((&FIRST_FORMAT, frame)) => (FIRST_DICTIONARY, frame),
        _ => return Err(invalid("unknown JSONL archive format")),
    };
    let size = match parse_frame_header(frame) {
        Ok(FrameHeader::Zstandard(header)) => header.content_size,
        _ => None,
    }
    .ok_or_else(|| invalid("JSONL archive has no content size"))?;
    let capacity = usize::try_from(size).map_err(|_| invalid("JSONL archive is too large"))?;
    let options = DecoderOptions {
        max_output_size: Some(capacity),
        single_frame: true,
        ..DecoderOptions::default()
    };
    let mut decoder = StreamingDecoder::with_dictionary(options, dictionary);
    let unreadable = |error| io::Error::new(io::ErrorKind::InvalidData, error);
    decoder.push(frame).map_err(unreadable)?;
    decoder.finish().map_err(unreadable)?;
    Ok(decoder.take_output())
}

pub(super) fn restore(path: &Path) -> io::Result<()> {
    let source = archived(path);
    if path.exists() || !source.is_file() {
        return Ok(());
    }
    let archive = match fs::read(&source) {
        Ok(archive) => archive,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let directory = path.parent().unwrap_or_else(|| Path::new("."));
    write(directory, path, &decompress(&archive)?, false)?;
    match fs::remove_file(&source) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    sync_directory(directory)
}

fn write(directory: &Path, path: &Path, bytes: &[u8], replace: bool) -> io::Result<()> {
    let mut file = nanocode_platform::TemporaryFile::new_in(directory)?;
    file.write_all(bytes)?;
    sync_journal(file.as_file())?;
    let persisted = if replace {
        file.persist(path).map(drop)
    } else {
        file.persist_noclobber(path).map(drop)
    };
    match persisted {
        Ok(()) => Ok(()),
        Err(error) if !replace && error.error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error.error),
    }
}

#[cfg(unix)]
fn sync_directory(directory: &Path) -> io::Result<()> {
    sync_journal(&fs::File::open(directory)?)
}

#[cfg(not(unix))]
fn sync_directory(_: &Path) -> io::Result<()> {
    Ok(())
}
