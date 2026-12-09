use nanocode_zstd::{DecoderOptions, FlushingEncoder, StreamingDecoder};

use super::oversized;
use crate::embedded::CodeModeHostError;

pub const WIRE_HEADER: &str = "nanocode-wire";
pub const WIRE_ZSTD_STREAM: &str = "zstd-stream";
pub const WIRE_WINDOW_LOG: u32 = 17;
pub const WIRE_LEVEL: i32 = 1;
const WIRE_WINDOW_BYTES_MAX: u64 = 1_u64 << WIRE_WINDOW_LOG;
const LENGTH_PREFIX_BYTES: usize = 4;
const PENDING_SHRINK_THRESHOLD: usize = 256 * 1024;
const BATCH_OUTPUT_MULTIPLIER: usize = 8;
const BATCH_OUTPUT_FLOOR: usize = 4 * 1024 * 1024;

#[must_use]
pub fn negotiate_wire(header: Option<&str>) -> Option<&'static str> {
    let value = header?;
    value
        .split(',')
        .map(str::trim)
        .any(|token| token.eq_ignore_ascii_case(WIRE_ZSTD_STREAM))
        .then_some(WIRE_ZSTD_STREAM)
}

pub struct WireEncoder {
    encoder: FlushingEncoder,
}

impl Default for WireEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl WireEncoder {
    #[must_use]
    pub fn new() -> Self {
        Self {
            encoder: FlushingEncoder::new(WIRE_LEVEL, WIRE_WINDOW_LOG)
                .expect("wire compression parameters are valid"),
        }
    }

    #[must_use]
    pub fn encode_one(&mut self, frame: &str) -> Vec<u8> {
        let len = u32::try_from(frame.len()).expect("frame length fits in u32");
        self.encoder.write(&len.to_le_bytes());
        self.encoder.write(frame.as_bytes());
        let mut out = Vec::with_capacity(frame.len().min(65_536) + 32);
        self.encoder.flush(&mut out);
        out
    }

    #[must_use]
    pub fn encode_batch(&mut self, frames: &[String]) -> Vec<u8> {
        let mut total = 0_usize;
        for frame in frames {
            let len = u32::try_from(frame.len()).expect("frame length fits in u32");
            self.encoder.write(&len.to_le_bytes());
            self.encoder.write(frame.as_bytes());
            total = total.saturating_add(LENGTH_PREFIX_BYTES + frame.len());
        }
        let mut out = Vec::with_capacity(total.min(65_536) + 32);
        self.encoder.flush(&mut out);
        out
    }
}

pub struct WireDecoder {
    decoder: StreamingDecoder,
    pending: Vec<u8>,
    pos: usize,
    max_frame_bytes: usize,
}

impl WireDecoder {
    #[must_use]
    pub fn new(max_frame_bytes: usize) -> Self {
        let options = DecoderOptions {
            max_window_size: Some(WIRE_WINDOW_BYTES_MAX),
            max_output_size: None,
            ..DecoderOptions::default()
        };
        Self {
            decoder: StreamingDecoder::new(options),
            pending: Vec::new(),
            pos: 0,
            max_frame_bytes,
        }
    }

    pub fn decode(&mut self, bytes: &[u8]) -> Result<Vec<String>, CodeModeHostError> {
        let max_pending = self
            .max_frame_bytes
            .saturating_mul(BATCH_OUTPUT_MULTIPLIER)
            .max(BATCH_OUTPUT_FLOOR);
        self.decoder
            .push_bounded(bytes, max_pending)
            .map_err(|err| CodeModeHostError::new(format!("wire decode failed: {err}")))?;
        self.decoder.drain_output(&mut self.pending);
        let mut frames = Vec::new();
        while self.pending.len() - self.pos >= LENGTH_PREFIX_BYTES {
            let len = u32::from_le_bytes([
                self.pending[self.pos],
                self.pending[self.pos + 1],
                self.pending[self.pos + 2],
                self.pending[self.pos + 3],
            ]) as usize;
            if len > self.max_frame_bytes {
                return Err(oversized(len, self.max_frame_bytes));
            }
            let start = self.pos + LENGTH_PREFIX_BYTES;
            let end = start.saturating_add(len);
            if end > self.pending.len() {
                break;
            }
            let text = std::str::from_utf8(&self.pending[start..end])
                .map_err(|err| CodeModeHostError::new(format!("wire frame is not UTF-8: {err}")))?
                .to_owned();
            frames.push(text);
            self.pos = end;
        }
        if self.pos == self.pending.len() {
            self.pending.clear();
            self.pos = 0;
            if self.pending.capacity() > PENDING_SHRINK_THRESHOLD {
                self.pending = Vec::new();
            }
        } else if self.pos >= 4096 && self.pos * 2 >= self.pending.len() {
            self.pending.drain(..self.pos);
            self.pos = 0;
        }
        Ok(frames)
    }
}
