use nanocode_zstd::{DecoderOptions, FrameHeader, StreamingDecoder, parse_frame_header};

use crate::wire::WireError;

pub const NONE: u64 = 0;
pub const LEVEL_MIN: i32 = 1;
pub const LEVEL_MAX: i32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Level(i32);

impl Level {
    pub(crate) const MAX: Self = Self(LEVEL_MAX);

    #[must_use]
    pub const fn new(level: i32) -> Option<Self> {
        if level >= LEVEL_MIN && level <= LEVEL_MAX {
            Some(Self(level))
        } else {
            None
        }
    }

    #[must_use]
    pub const fn get(self) -> i32 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dictionary {
    id: u64,
    bytes: &'static [u8],
}

impl Dictionary {
    pub const NONE: Self = Self {
        id: NONE,
        bytes: &[],
    };

    #[must_use]
    pub const fn id(self) -> u64 {
        self.id
    }

    #[must_use]
    pub const fn bytes(self) -> &'static [u8] {
        self.bytes
    }
}

const SHIPPED: [Dictionary; 1] = [Dictionary::NONE];

#[must_use]
pub fn shipped(id: u64) -> Option<Dictionary> {
    SHIPPED
        .iter()
        .copied()
        .find(|dictionary| dictionary.id == id)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    Plain,
    Zstd {
        level: Level,
        dictionary: Dictionary,
    },
}

pub fn decompress(
    frame: &[u8],
    dictionary: Dictionary,
    expected: Option<u64>,
) -> Result<Vec<u8>, WireError> {
    let size = match parse_frame_header(frame) {
        Ok(FrameHeader::Zstandard(header)) => header.content_size,
        Ok(_) => None,
        Err(error) => return Err(WireError::Codec(error.to_string())),
    }
    .ok_or(WireError::Truncated)?;
    if let Some(declared) = expected.filter(|declared| *declared != size) {
        return Err(WireError::Length {
            declared,
            actual: size,
        });
    }
    let capacity = usize::try_from(size).map_err(|_| WireError::Truncated)?;
    let options = DecoderOptions {
        max_output_size: Some(capacity),
        single_frame: true,
        ..DecoderOptions::default()
    };
    let mut decoder = if dictionary.bytes.is_empty() {
        StreamingDecoder::new(options)
    } else {
        StreamingDecoder::with_dictionary(options, dictionary.bytes)
    };
    let failed = |error: nanocode_zstd::Error| WireError::Codec(error.to_string());
    decoder.push(frame).map_err(failed)?;
    decoder.finish().map_err(failed)?;
    Ok(decoder.take_output())
}
