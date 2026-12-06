//! Bounded ZSTD transport codec and streaming SHA-256 verification.
//!
//! Storage in Gang is uncompressed; ZSTD is strictly a transport encoding. Every decoder enforces
//! a hard output limit of `digest.size().saturating_add(1)` bytes so a compression bomb fails
//! immediately with [`PortError::Rejected`] ([`Rejection::DigestMismatch`]) without buffering the
//! full payload.

use std::io;

use bytes::{Bytes, BytesMut};
use futures::StreamExt as _;
use futures::stream::{self, BoxStream};
use gang_spi::{BlobStream, PortError, Rejection};
use gang_types::Digest;
use sha2::{Digest as _, Sha256};
use zstd::stream::raw::{Decoder, Encoder, InBuffer, Operation, OutBuffer};

/// Default ZSTD compression level for transport encoding.
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// Maximum uncompressed byte chunk emitted per poll by [`decompress_zstd_stream`].
pub const STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Floor for streaming ZSTD `windowLogMax` (`2^23` = 8 MiB): covers all standard libzstd levels
/// (`1..=19`, including default level 3's 2 MiB window used by v0.4.9 workers, existing S3
/// objects, and [`compress_zstd_stream`]) as well as Go `klauspost/compress/zstd`'s default 8 MiB
/// window, while rejecting 16–128 MiB window headers on smaller blobs.
const STREAMING_MIN_WINDOW_LOG: u32 = 23;

/// Ceiling for streaming ZSTD `windowLogMax` (`2^27` = 128 MiB, matching libzstd's
/// `ZSTD_WINDOWLOG_LIMIT_DEFAULT`) so large blobs never widen the decoder past libzstd's default.
const STREAMING_MAX_WINDOW_LOG: u32 = 27;

/// Upper bound on libzstd's fixed `ZSTD_DCtx` allocation (verified by unit test against
/// `ZSTD_sizeof_DCtx`).
const ZSTD_DCTX_FIXED_BYTES: u64 = 160 * 1024;

const ZSTD_MAGIC: u32 = 0xFD2F_B528;
const ZSTD_SKIPPABLE_MAGIC_MASK: u32 = 0xFFFF_FFF0;
const ZSTD_SKIPPABLE_MAGIC_START: u32 = 0x184D_2A50;
const ZSTD_MAX_HEADER_BYTES: usize = 18;
const ZSTD_SKIPPABLE_HEADER_BYTES: usize = 8;
const ZSTD_WINDOW_LOG_MIN: u32 = 10;
const ZSTD_WINDOW_LOG_MAX: u32 = 31;

fn streaming_window_log(decoded_size: u64) -> u32 {
    let log = u64::BITS - decoded_size.saturating_sub(1).leading_zeros();
    log.clamp(STREAMING_MIN_WINDOW_LOG, STREAMING_MAX_WINDOW_LOG)
}

/// Exact dynamic `inBuff + outBuff` bytes libzstd allocates in `ZSTD_decompressStream`
/// (`zstd_decompress.c`: `neededInBuffSize + neededOutBuffSize`).
fn streaming_frame_buffer_bytes(effective_window: u64, frame_content_size: Option<u64>) -> u64 {
    let block = effective_window.min(128 * 1024);
    let in_buf = block.max(4);
    let ring_buf = effective_window
        .saturating_add(block.saturating_mul(2))
        .saturating_add(64);
    let out_buf = frame_content_size.map_or(ring_buf, |fcs| fcs.min(ring_buf));
    in_buf.saturating_add(out_buf)
}

enum HeaderParse {
    NeedMore(usize),
    Skippable,
    Frame {
        window_size: u64,
        frame_content_size: Option<u64>,
    },
}

fn is_valid_magic_prefix(buf: &[u8]) -> bool {
    let zstd = ZSTD_MAGIC.to_le_bytes();
    if buf
        .iter()
        .zip(zstd)
        .all(|(byte, expected)| *byte == expected)
    {
        return true;
    }
    let skippable = ZSTD_SKIPPABLE_MAGIC_START.to_le_bytes();
    buf.iter().enumerate().all(|(index, byte)| {
        if index == 0 {
            (*byte & 0xF0) == skippable[0]
        } else {
            *byte == skippable[index]
        }
    })
}

fn parse_zstd_header(buf: &[u8]) -> Result<HeaderParse, PortError> {
    if buf.is_empty() {
        return Ok(HeaderParse::NeedMore(5));
    }
    if buf.len() < 4 {
        if !is_valid_magic_prefix(buf) {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        return Ok(HeaderParse::NeedMore(4));
    }
    let magic = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if (magic & ZSTD_SKIPPABLE_MAGIC_MASK) == ZSTD_SKIPPABLE_MAGIC_START {
        if buf.len() < ZSTD_SKIPPABLE_HEADER_BYTES {
            return Ok(HeaderParse::NeedMore(ZSTD_SKIPPABLE_HEADER_BYTES));
        }
        return Ok(HeaderParse::Skippable);
    }
    if magic != ZSTD_MAGIC {
        return Err(PortError::refused(Rejection::DigestMismatch));
    }
    if buf.len() < 5 {
        return Ok(HeaderParse::NeedMore(5));
    }
    let fhd = buf[4];
    if (fhd & 0x08) != 0 {
        return Err(PortError::refused(Rejection::DigestMismatch));
    }
    let did_size = [0, 1, 2, 4][usize::from(fhd & 0b11)];
    let single_segment = (fhd >> 5) & 1 != 0;
    let fcs_size = match (fhd >> 6, single_segment) {
        (0, false) => 0,
        (0, true) => 1,
        (1, _) => 2,
        (2, _) => 4,
        _ => 8,
    };
    let window_desc_size = usize::from(!single_segment);
    let header_len = 5 + window_desc_size + did_size + fcs_size;
    if buf.len() < header_len {
        return Ok(HeaderParse::NeedMore(header_len));
    }
    let mut pos = 5;
    let mut window_size = 0_u64;
    if !single_segment {
        let wl = buf[pos];
        pos += 1;
        let window_log = u32::from(wl >> 3) + ZSTD_WINDOW_LOG_MIN;
        if window_log > ZSTD_WINDOW_LOG_MAX {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        let base = 1_u64 << window_log;
        window_size = base + (base >> 3) * u64::from(wl & 0b111);
    }
    pos += did_size;
    let frame_content_size = match fcs_size {
        0 => None,
        1 => Some(u64::from(buf[pos])),
        2 => Some(u64::from(u16::from_le_bytes([buf[pos], buf[pos + 1]])) + 256),
        4 => Some(u64::from(u32::from_le_bytes([
            buf[pos],
            buf[pos + 1],
            buf[pos + 2],
            buf[pos + 3],
        ]))),
        _ => Some(u64::from_le_bytes([
            buf[pos],
            buf[pos + 1],
            buf[pos + 2],
            buf[pos + 3],
            buf[pos + 4],
            buf[pos + 5],
            buf[pos + 6],
            buf[pos + 7],
        ])),
    };
    if single_segment {
        window_size = frame_content_size.unwrap_or(0);
    }
    Ok(HeaderParse::Frame {
        window_size,
        frame_content_size,
    })
}

/// Result of inspecting incoming compressed bytes at a ZSTD frame boundary before decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBudget {
    /// More header bytes are needed before the frame header is complete; `consumed` prefix bytes
    /// were buffered by the decoder.
    NeedMore {
        /// Number of prefix bytes from `input` buffered by the decoder.
        consumed: usize,
    },
    /// The frame header is parsed and validated; the caller must hold at least `required_bytes`
    /// of memory budget (fixed decoder state plus active frame buffers) before decoding the
    /// remaining input after `consumed` bytes.
    Ready {
        /// Number of prefix bytes from `input` buffered by the decoder (zero when unsplit).
        consumed: usize,
        /// Total memory budget in bytes required by this decoder for the active frame.
        required_bytes: u64,
    },
}

/// Transport compression format supported by Gang CAS streams and batch RPCs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Compression {
    /// Uncompressed raw bytes.
    #[default]
    Identity,
    /// Zstandard compressed transport stream.
    Zstd,
}

/// Compresses `input` into a ZSTD frame at `level`.
///
/// # Errors
///
/// Returns [`PortError::Backend`] if the ZSTD encoder rejects the configuration or fails.
pub fn compress_zstd(input: &[u8], level: i32) -> Result<Bytes, PortError> {
    let encoded = zstd::bulk::compress(input, level).map_err(PortError::backend)?;
    Ok(Bytes::from(encoded))
}

/// The most bytes [`compress_zstd`] can return for `len` input bytes.
#[must_use]
pub fn zstd_bound(len: u64) -> u64 {
    // ZSTD rejects inputs beyond about 2^63; no buffer in memory is anywhere near that.
    let len = usize::try_from(len.min(1 << 60)).unwrap_or(usize::MAX);
    u64::try_from(zstd::zstd_safe::compress_bound(len)).unwrap_or(u64::MAX)
}

/// The memory budget a [`ZstdDecoder`] needs to decode every frame of `data`, a complete
/// compressed upload: the largest requirement of any frame, which is what the decoder asks for as
/// it meets them. `None` when `data` is empty. A frame that is cut short counts as far as its
/// header is complete; decoding reports the rest.
///
/// # Errors
///
/// Returns [`PortError::Rejected`] with [`Rejection::DigestMismatch`] on a malformed header or a
/// window above the streaming limit, as [`ZstdDecoder::prepare_frame`] does.
pub fn max_frame_budget(
    limit: u64,
    chunk_size: std::num::NonZeroUsize,
    data: &[u8],
) -> Result<Option<u64>, PortError> {
    let mut largest = None;
    let mut rest = data;
    while !rest.is_empty() {
        let mut probe = ZstdDecoder::new(limit, chunk_size)?;
        match probe.prepare_frame(rest)? {
            FrameBudget::Ready { required_bytes, .. } => {
                largest = largest.max(Some(required_bytes));
            }
            FrameBudget::NeedMore { .. } => break,
        }
        let Ok(frame) = zstd::zstd_safe::find_frame_compressed_size(rest) else {
            break;
        };
        rest = rest.get(frame..).unwrap_or_default();
    }
    Ok(largest)
}

/// A streaming ZSTD compressor that writes into buffers its caller owns, so that the caller
/// accounts for every byte of output: the compressor holds its context and nothing else.
pub struct ZstdCompressor {
    context: zstd::zstd_safe::CCtx<'static>,
}

impl ZstdCompressor {
    /// A compressor of one frame at `level`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Backend`] if ZSTD rejects the level.
    pub fn new(level: i32) -> Result<Self, PortError> {
        let mut context = zstd::zstd_safe::CCtx::create();
        context
            .set_parameter(zstd::zstd_safe::CParameter::CompressionLevel(level))
            .map_err(zstd_failure)?;
        Ok(Self { context })
    }

    /// What the compressor's context holds now, which grows to a ceiling as it compresses.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.context.sizeof()
    }

    /// Compresses from the front of `input` into the front of `output` until one is exhausted,
    /// advances `input` past what it consumed, and returns how much of `output` it wrote. Some
    /// input may stay inside the compressor until [`Self::finish`].
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Backend`] if the encoder fails.
    pub fn compress(&mut self, input: &mut &[u8], output: &mut [u8]) -> Result<usize, PortError> {
        let mut in_buf = InBuffer::around(input);
        let mut out_buf = zstd::zstd_safe::OutBuffer::around(output);
        while in_buf.pos() < input.len() && out_buf.pos() < out_buf.capacity() {
            self.context
                .compress_stream2(
                    &mut out_buf,
                    &mut in_buf,
                    zstd::zstd_safe::zstd_sys::ZSTD_EndDirective::ZSTD_e_continue,
                )
                .map_err(zstd_failure)?;
        }
        let (consumed, written) = (in_buf.pos(), out_buf.pos());
        *input = &input[consumed..];
        Ok(written)
    }

    /// Writes the rest of the frame into the front of `output`, and returns how much it wrote and
    /// whether the frame is complete. When it is not, `output` was too small: call again with
    /// more room.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Backend`] if the encoder fails.
    pub fn finish(&mut self, output: &mut [u8]) -> Result<(usize, bool), PortError> {
        let mut out_buf = zstd::zstd_safe::OutBuffer::around(output);
        let mut nothing = InBuffer::around(&[]);
        let remaining = self
            .context
            .compress_stream2(
                &mut out_buf,
                &mut nothing,
                zstd::zstd_safe::zstd_sys::ZSTD_EndDirective::ZSTD_e_end,
            )
            .map_err(zstd_failure)?;
        Ok((out_buf.pos(), remaining == 0))
    }
}

fn zstd_failure(code: usize) -> PortError {
    PortError::backend(io::Error::other(zstd::zstd_safe::get_error_name(code)))
}

/// Compresses a stream of byte chunks into a ZSTD frame without buffering the full payload.
#[must_use]
pub fn compress_zstd_stream(
    input: BoxStream<'static, Result<Bytes, PortError>>,
    level: i32,
) -> BoxStream<'static, Result<Bytes, PortError>> {
    struct State {
        input: BoxStream<'static, Result<Bytes, PortError>>,
        encoder: Encoder<'static>,
        scratch: Vec<u8>,
        done: bool,
    }

    let encoder = Encoder::new(level);
    let state = match encoder {
        Ok(encoder) => State {
            input,
            encoder,
            scratch: vec![0_u8; STREAM_CHUNK_BYTES],
            done: false,
        },
        Err(err) => {
            return Box::pin(stream::once(std::future::ready(Err(PortError::backend(
                err,
            )))));
        }
    };

    Box::pin(stream::unfold(state, |mut state| async move {
        if state.done {
            return None;
        }

        while let Some(next) = state.input.next().await {
            let chunk = match next {
                Ok(chunk) => chunk,
                Err(err) => {
                    state.done = true;
                    return Some((Err(err), state));
                }
            };
            if chunk.is_empty() {
                continue;
            }
            match encode_chunk(&mut state.encoder, &chunk, &mut state.scratch) {
                Ok(out) if !out.is_empty() => return Some((Ok(out), state)),
                Ok(_) => {}
                Err(err) => {
                    state.done = true;
                    return Some((Err(err), state));
                }
            }
        }

        // Input finished: flush and finish the ZSTD frame.
        state.done = true;
        match finish_encoder(&mut state.encoder, &mut state.scratch) {
            Ok(out) if !out.is_empty() => Some((Ok(out), state)),
            Ok(_) => None,
            Err(err) => Some((Err(err), state)),
        }
    }))
}

fn encode_chunk(
    encoder: &mut Encoder<'static>,
    input: &[u8],
    scratch: &mut [u8],
) -> Result<Bytes, PortError> {
    let mut out = BytesMut::new();
    let mut in_buf = InBuffer::around(input);
    while in_buf.pos() < input.len() {
        let mut out_buf = OutBuffer::around(scratch);
        encoder
            .run(&mut in_buf, &mut out_buf)
            .map_err(PortError::backend)?;
        let written = out_buf.as_slice();
        if !written.is_empty() {
            out.extend_from_slice(written);
        }
    }
    Ok(out.freeze())
}

fn finish_encoder(encoder: &mut Encoder<'static>, scratch: &mut [u8]) -> Result<Bytes, PortError> {
    let mut out = BytesMut::new();
    loop {
        let mut out_buf = OutBuffer::around(scratch);
        let remaining = encoder
            .finish(&mut out_buf, true)
            .map_err(PortError::backend)?;
        let written = out_buf.as_slice();
        if !written.is_empty() {
            out.extend_from_slice(written);
        }
        if remaining == 0 {
            break;
        }
    }
    Ok(out.freeze())
}

/// A bounded incremental ZSTD decoder for one transport stream.
///
/// A resumed compressed upload starts a fresh decoder at its decoded prefix offset.
/// Digest verification belongs to the complete canonical byte stream, not this suffix.
pub struct ZstdDecoder {
    decoder: Option<Decoder<'static>>,
    scratch: Vec<u8>,
    scratch_cap: usize,
    decoded_bytes: u64,
    limit: u64,
    frame_remaining: usize,
    started: bool,
    header_buf: [u8; ZSTD_MAX_HEADER_BYTES],
    header_len: usize,
    header_pos: usize,
    awaiting_header: bool,
    allocated_frame_bytes: u64,
}

impl ZstdDecoder {
    /// Creates a decoder that rejects output beyond `limit`, emitting at most `chunk_size`
    /// bytes per step.
    ///
    /// Underlying libzstd context and scratch buffers are allocated lazily on first decode so
    /// callers can inspect frame headers via [`Self::prepare_frame`] and reserve memory before
    /// allocating decoder state.
    ///
    /// # Errors
    /// Returns a backend error if ZSTD initialization fails.
    pub fn new(limit: u64, chunk_size: std::num::NonZeroUsize) -> Result<Self, PortError> {
        let scratch_cap = chunk_size
            .get()
            .min(STREAM_CHUNK_BYTES)
            .min(usize::try_from(limit.saturating_add(1)).unwrap_or(usize::MAX));
        Ok(Self {
            decoder: None,
            scratch: Vec::new(),
            scratch_cap,
            decoded_bytes: 0,
            limit,
            frame_remaining: 0,
            started: false,
            header_buf: [0; ZSTD_MAX_HEADER_BYTES],
            header_len: 0,
            header_pos: 0,
            awaiting_header: true,
            allocated_frame_bytes: 0,
        })
    }

    /// Fixed memory cost of this decoder's libzstd context and scratch buffer, excluding
    /// per-frame window and streaming buffers.
    #[must_use]
    pub const fn fixed_state_bytes(&self) -> u64 {
        ZSTD_DCTX_FIXED_BYTES + self.scratch_cap as u64
    }

    /// Total memory budget (fixed state plus largest seen frame buffers) required so far.
    #[must_use]
    pub const fn required_memory_bytes(&self) -> u64 {
        self.fixed_state_bytes()
            .saturating_add(self.allocated_frame_bytes)
    }

    /// Whether the decoder is positioned at a frame boundary and needs [`Self::prepare_frame`]
    /// on the next non-empty input before decoding.
    #[must_use]
    pub const fn needs_header(&self) -> bool {
        self.awaiting_header
    }

    /// Inspects incoming compressed bytes at a frame boundary before decoding.
    ///
    /// Buffers split frame headers (at most 18 bytes) until complete, validates the declared
    /// window against the decoder's streaming limit, and returns the total memory budget
    /// (fixed decoder state plus active frame buffers) required before calling [`Self::decode`].
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Rejected`] with [`Rejection::DigestMismatch`] on malformed headers or
    /// frames declaring a window above the streaming limit.
    pub fn prepare_frame(&mut self, input: &[u8]) -> Result<FrameBudget, PortError> {
        if !self.awaiting_header {
            return Ok(FrameBudget::Ready {
                consumed: 0,
                required_bytes: self.required_memory_bytes(),
            });
        }
        if input.is_empty() {
            return Ok(FrameBudget::NeedMore { consumed: 0 });
        }
        if self.header_len == 0 {
            match parse_zstd_header(input)? {
                HeaderParse::NeedMore(_) => {
                    let take = input.len().min(ZSTD_MAX_HEADER_BYTES);
                    self.header_buf[..take].copy_from_slice(&input[..take]);
                    self.header_len = take;
                    self.header_pos = 0;
                    return Ok(FrameBudget::NeedMore { consumed: take });
                }
                HeaderParse::Skippable => {
                    self.awaiting_header = false;
                    return Ok(FrameBudget::Ready {
                        consumed: 0,
                        required_bytes: self.required_memory_bytes(),
                    });
                }
                HeaderParse::Frame {
                    window_size,
                    frame_content_size,
                } => {
                    self.accept_frame_window(window_size, frame_content_size)?;
                    self.awaiting_header = false;
                    return Ok(FrameBudget::Ready {
                        consumed: 0,
                        required_bytes: self.required_memory_bytes(),
                    });
                }
            }
        }

        let mut consumed = 0;
        loop {
            match parse_zstd_header(&self.header_buf[..self.header_len])? {
                HeaderParse::NeedMore(wanted) => {
                    let missing = wanted.saturating_sub(self.header_len);
                    let remaining = &input[consumed..];
                    if remaining.is_empty() {
                        return Ok(FrameBudget::NeedMore { consumed });
                    }
                    let take = missing.min(remaining.len());
                    self.header_buf[self.header_len..self.header_len + take]
                        .copy_from_slice(&remaining[..take]);
                    self.header_len += take;
                    consumed += take;
                }
                HeaderParse::Skippable => {
                    self.awaiting_header = false;
                    return Ok(FrameBudget::Ready {
                        consumed,
                        required_bytes: self.required_memory_bytes(),
                    });
                }
                HeaderParse::Frame {
                    window_size,
                    frame_content_size,
                } => {
                    self.accept_frame_window(window_size, frame_content_size)?;
                    self.awaiting_header = false;
                    return Ok(FrameBudget::Ready {
                        consumed,
                        required_bytes: self.required_memory_bytes(),
                    });
                }
            }
        }
    }

    fn accept_frame_window(
        &mut self,
        window_size: u64,
        frame_content_size: Option<u64>,
    ) -> Result<(), PortError> {
        let effective_window = window_size.max(1_u64 << ZSTD_WINDOW_LOG_MIN);
        let max_window = 1_u64 << streaming_window_log(self.limit);
        if effective_window > max_window {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        let frame_bytes = streaming_frame_buffer_bytes(effective_window, frame_content_size);
        self.allocated_frame_bytes = self.allocated_frame_bytes.max(frame_bytes);
        Ok(())
    }

    /// Releases the underlying libzstd decoder context and scratch buffer at a frame boundary.
    ///
    /// Preserves cumulative decoded byte accounting and any buffered header bytes for the next
    /// frame so callers can drop held memory permits before blocking to reserve a larger frame
    /// window without holding and waiting on the byte budget.
    pub fn release_for_next_frame(&mut self) {
        if self.frame_remaining == 0 {
            self.decoder = None;
            self.scratch = Vec::new();
        }
    }

    fn ensure_initialized(&mut self) -> Result<(), PortError> {
        if self.decoder.is_none() {
            let mut decoder = Decoder::new().map_err(PortError::backend)?;
            decoder
                .set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(
                    streaming_window_log(self.limit),
                ))
                .map_err(PortError::backend)?;
            self.scratch = vec![0; self.scratch_cap];
            self.decoder = Some(decoder);
        }
        Ok(())
    }

    /// Consumes part of `input` and returns its consumed length and bounded decoded output.
    /// Call again with the remaining input; after output is produced, also drain with empty
    /// input until no output remains or a frame boundary is reached.
    ///
    /// # Errors
    /// Rejects malformed data and output exceeding the configured limit.
    pub fn decode<'a>(&'a mut self, input: &[u8]) -> Result<(usize, &'a [u8]), PortError> {
        let has_buffered = self.header_pos < self.header_len;
        // Empty input can drain pending output, but at a boundary it must not start
        // waiting for another frame header and invalidate the completed frame.
        if input.is_empty() && !has_buffered && (!self.started || self.frame_complete()) {
            return Ok((0, &[]));
        }
        self.started |= !input.is_empty() || has_buffered;
        self.ensure_initialized()?;
        let Some(decoder) = self.decoder.as_mut() else {
            return Err(PortError::backend("zstd decoder failed to initialize"));
        };
        let allow = allowed_write_len(
            self.decoded_bytes,
            self.limit.saturating_add(1),
            self.scratch.len(),
        );
        let mut out_buf = OutBuffer::around(&mut self.scratch[..allow]);

        while self.header_pos < self.header_len {
            let mut hdr_in = InBuffer::around(&self.header_buf[self.header_pos..self.header_len]);
            self.frame_remaining = decoder
                .run(&mut hdr_in, &mut out_buf)
                .map_err(map_zstd_decode_err)?;
            self.header_pos += hdr_in.pos();
            if self.header_pos == self.header_len {
                self.header_pos = 0;
                self.header_len = 0;
            }
            if out_buf.pos() > 0 || hdr_in.pos() == 0 {
                break;
            }
        }
        if self.started && self.frame_remaining == 0 && self.header_pos == self.header_len {
            self.awaiting_header = true;
        }

        let mut consumed = 0;
        if self.header_pos == self.header_len
            && (!self.awaiting_header || !has_buffered)
            && out_buf.pos() < allow
            && !input.is_empty()
        {
            let mut in_buf = InBuffer::around(input);
            self.frame_remaining = decoder
                .run(&mut in_buf, &mut out_buf)
                .map_err(map_zstd_decode_err)?;
            consumed = in_buf.pos();
            self.awaiting_header = self.frame_remaining == 0;
        } else if self.header_pos == self.header_len && input.is_empty() && out_buf.pos() == 0 {
            let mut in_buf = InBuffer::around(&[]);
            self.frame_remaining = decoder
                .run(&mut in_buf, &mut out_buf)
                .map_err(map_zstd_decode_err)?;
            if self.frame_remaining == 0 {
                self.awaiting_header = true;
            }
        }

        let produced = out_buf.pos();
        self.decoded_bytes = self
            .decoded_bytes
            .saturating_add(u64::try_from(produced).unwrap_or(u64::MAX));
        if self.decoded_bytes > self.limit {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        Ok((consumed, &self.scratch[..produced]))
    }

    /// Whether at least one complete frame has been received with no incomplete trailing frame.
    #[must_use]
    pub fn frame_complete(&self) -> bool {
        self.started && self.frame_remaining == 0 && self.header_len == 0
    }
}

struct DecodeStep {
    consumed: usize,
    produced: usize,
}

struct BoundedDecoder {
    codec: ZstdDecoder,
    hasher: Sha256,
    expected: Digest,
}

impl BoundedDecoder {
    fn new(expected: Digest) -> Result<Self, PortError> {
        Ok(Self {
            codec: ZstdDecoder::new(
                expected.size(),
                std::num::NonZeroUsize::MIN.saturating_add(STREAM_CHUNK_BYTES - 1),
            )?,
            hasher: Sha256::new(),
            expected,
        })
    }

    fn decode_chunk(&mut self, chunk: &[u8]) -> Result<DecodeStep, PortError> {
        let (consumed, bytes) = self.codec.decode(chunk)?;
        self.hasher.update(bytes);
        Ok(DecodeStep {
            consumed,
            produced: bytes.len(),
        })
    }

    fn finish(&mut self) -> Result<(), PortError> {
        if !self.codec.frame_complete() || self.codec.decoded_bytes != self.expected.size() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        let actual_hash: [u8; 32] = self.hasher.finalize_reset().into();
        if &actual_hash != self.expected.hash() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        Ok(())
    }
}

/// Decompresses `compressed` into memory while enforcing a hard cap at `digest.size()` bytes
/// and verifying the SHA-256 [`Digest`].
///
/// Uses single-shot decompression directly into an output buffer reserved once to `digest.size()`,
/// avoiding streaming window allocations regardless of the frame's declared window size.
///
/// # Errors
///
/// Returns [`PortError::Rejected`] with [`Rejection::DigestMismatch`] on decompression bomb,
/// size mismatch, SHA-256 mismatch, truncated ZSTD frame, or malformed ZSTD data.
pub fn decompress_zstd_bounded(digest: Digest, compressed: &[u8]) -> Result<Bytes, PortError> {
    if compressed.is_empty() {
        return Err(PortError::refused(Rejection::DigestMismatch));
    }
    let limit = usize::try_from(digest.size()).map_err(PortError::backend)?;
    let mut out = Vec::new();
    out.try_reserve_exact(limit).map_err(PortError::backend)?;
    let mut decompressor = zstd::bulk::Decompressor::new().map_err(PortError::backend)?;
    decompressor
        .decompress_to_buffer(compressed, &mut out)
        .map_err(map_zstd_decode_err)?;
    if u64::try_from(out.len()).ok() != Some(digest.size()) {
        return Err(PortError::refused(Rejection::DigestMismatch));
    }
    let actual_hash: [u8; 32] = Sha256::digest(&out).into();
    if &actual_hash != digest.hash() {
        return Err(PortError::refused(Rejection::DigestMismatch));
    }
    Ok(Bytes::from(out))
}

/// Streams and decompresses ZSTD chunks while enforcing a hard cap at
/// `digest.size().saturating_add(1)` bytes and verifying the SHA-256 [`Digest`] on the fly.
///
/// Never buffers the full payload. Any stream exceeding `digest.size()` fails immediately upon
/// reaching the `digest.size().saturating_add(1)`th decompressed byte with
/// [`PortError::Rejected`] ([`Rejection::DigestMismatch`]).
#[must_use]
pub fn decompress_zstd_stream(
    digest: Digest,
    compressed: BoxStream<'static, Result<Bytes, PortError>>,
) -> BlobStream {
    struct State {
        input: BoxStream<'static, Result<Bytes, PortError>>,
        decoder: BoundedDecoder,
        pending: Bytes,
        drain: bool,
        done: bool,
    }

    let decoder = match BoundedDecoder::new(digest) {
        Ok(decoder) => decoder,
        Err(err) => {
            return BlobStream {
                size: digest.size(),
                chunks: Box::pin(stream::once(std::future::ready(Err(err)))),
            };
        }
    };

    let state = State {
        input: compressed,
        decoder,
        pending: Bytes::new(),
        drain: false,
        done: false,
    };

    let chunks = Box::pin(stream::unfold(state, |mut state| async move {
        if state.done {
            return None;
        }
        loop {
            if state.pending.is_empty() && !state.drain {
                match state.input.next().await {
                    Some(Ok(chunk)) if chunk.is_empty() => continue,
                    Some(Ok(chunk)) => state.pending = chunk,
                    Some(Err(err)) => {
                        state.done = true;
                        return Some((Err(err), state));
                    }
                    None => {
                        state.done = true;
                        return match state.decoder.finish() {
                            Ok(()) => None,
                            Err(err) => Some((Err(err), state)),
                        };
                    }
                }
            }
            match state.decoder.decode_chunk(&state.pending) {
                Ok(step) => {
                    state.pending = state.pending.slice(step.consumed..);
                    state.drain = step.produced != 0 && state.decoder.codec.frame_remaining != 0;
                    if step.produced != 0 {
                        let out =
                            Bytes::copy_from_slice(&state.decoder.codec.scratch[..step.produced]);
                        return Some((Ok(out), state));
                    }
                    if step.consumed == 0 && !state.pending.is_empty() {
                        state.done = true;
                        return Some((Err(PortError::refused(Rejection::DigestMismatch)), state));
                    }
                }
                Err(err) => {
                    state.done = true;
                    return Some((Err(err), state));
                }
            }
        }
    }));

    BlobStream {
        size: digest.size(),
        chunks,
    }
}

/// Streams uncompressed chunks while verifying exact byte count and SHA-256 against `digest`.
#[must_use]
pub fn verify_identity_stream(
    digest: Digest,
    body: BoxStream<'static, Result<Bytes, PortError>>,
) -> BlobStream {
    struct State {
        input: BoxStream<'static, Result<Bytes, PortError>>,
        hasher: Sha256,
        seen: u64,
        expected: Digest,
        done: bool,
    }

    let state = State {
        input: body,
        hasher: Sha256::new(),
        seen: 0,
        expected: digest,
        done: false,
    };

    let chunks = Box::pin(stream::unfold(state, |mut state| async move {
        if state.done {
            return None;
        }
        while let Some(next) = state.input.next().await {
            let chunk = match next {
                Ok(chunk) => chunk,
                Err(err) => {
                    state.done = true;
                    return Some((Err(err), state));
                }
            };
            if chunk.is_empty() {
                continue;
            }
            let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
            let next_seen = state.seen.saturating_add(len);
            if next_seen > state.expected.size() {
                state.done = true;
                return Some((Err(PortError::refused(Rejection::DigestMismatch)), state));
            }
            state.seen = next_seen;
            state.hasher.update(&chunk);
            return Some((Ok(chunk), state));
        }

        state.done = true;
        if state.seen != state.expected.size() {
            return Some((Err(PortError::refused(Rejection::DigestMismatch)), state));
        }
        let actual_hash: [u8; 32] = state.hasher.finalize_reset().into();
        if &actual_hash != state.expected.hash() {
            return Some((Err(PortError::refused(Rejection::DigestMismatch)), state));
        }
        None
    }));

    BlobStream {
        size: digest.size(),
        chunks,
    }
}

fn allowed_write_len(decoded_bytes: u64, hard_cap: u64, scratch_len: usize) -> usize {
    let remaining_cap = hard_cap.saturating_sub(decoded_bytes).max(1);
    usize::try_from(remaining_cap)
        .unwrap_or(scratch_len)
        .min(scratch_len)
}

fn map_zstd_decode_err(err: io::Error) -> PortError {
    PortError::rejected(Rejection::DigestMismatch, err)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use futures::StreamExt as _;
    use futures::stream;
    use gang_spi::{PortError, Rejection};
    use gang_types::Digest;

    use super::{
        DEFAULT_ZSTD_LEVEL, compress_zstd, compress_zstd_stream, decompress_zstd_bounded,
        decompress_zstd_stream, verify_identity_stream,
    };

    #[tokio::test]
    async fn compressor_writes_only_into_the_buffers_it_is_given() {
        let plain: Vec<u8> = (0..300_000_u32)
            .flat_map(|index| (index % 251).to_le_bytes())
            .collect();
        let mut compressor = super::ZstdCompressor::new(DEFAULT_ZSTD_LEVEL).expect("compressor");
        // Output buffers of 1 KiB, handed over one at a time: the only memory it can write to.
        let mut frame = Vec::new();
        let mut input: &[u8] = &plain;
        while !input.is_empty() {
            let mut buffer = [0_u8; 1024];
            let written = compressor
                .compress(&mut input, &mut buffer)
                .expect("compress");
            frame.extend_from_slice(&buffer[..written]);
        }
        loop {
            let mut buffer = [0_u8; 1024];
            let (written, done) = compressor.finish(&mut buffer).expect("finish");
            frame.extend_from_slice(&buffer[..written]);
            if done {
                break;
            }
        }
        let digest = Digest::from_bytes(&plain);
        assert_eq!(
            decompress_zstd_bounded(digest, &frame).expect("a valid frame"),
            plain
        );
        assert!(frame.len() < plain.len() / 2, "the input compresses");
    }

    #[test]
    fn max_frame_budget_is_the_largest_requirement_of_any_frame() {
        let chunk = std::num::NonZeroUsize::MIN.saturating_add(64 * 1024 - 1);
        let small = compress_zstd(&[1_u8; 100], DEFAULT_ZSTD_LEVEL).expect("small frame");
        let big = Bytes::from(vec![2_u8; 4 * 1024 * 1024]);
        let big_frame = compress_zstd(&big, DEFAULT_ZSTD_LEVEL).expect("big frame");
        let requirement = |data: &[u8]| {
            super::max_frame_budget(8 * 1024 * 1024, chunk, data).expect("frames parse")
        };
        let only_small = requirement(&small).expect("a frame");
        let only_big = requirement(&big_frame).expect("a frame");
        assert!(only_big > only_small, "{only_big} <= {only_small}");

        let mut mixed = small.to_vec();
        mixed.extend_from_slice(&big_frame);
        mixed.extend_from_slice(&small);
        assert_eq!(requirement(&mixed), Some(only_big));
        assert_eq!(requirement(&[]), None);

        let truncated = &mixed[..small.len() + 8];
        assert!(
            requirement(truncated).is_some(),
            "a cut-short frame still counts"
        );
        assert_digest_mismatch(&super::max_frame_budget(
            1,
            chunk,
            &[0x28, 0xb5, 0x2f, 0xfd, 0, 0x70, 9, 0, 0, b'x'],
        ));
    }

    #[test]
    fn zstd_bound_covers_the_frame_zstd_returns_for_incompressible_input() {
        let mut state = 0x9e37_79b9_u32;
        let mut noise = |len: usize| {
            (0..len)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 17;
                    state ^= state << 5;
                    state.to_le_bytes()[0]
                })
                .collect::<Vec<u8>>()
        };
        for len in [1_usize, 255, 4096, 128 * 1024 - 1, 1 << 20] {
            let frame = compress_zstd(&noise(len), DEFAULT_ZSTD_LEVEL).expect("compress");
            let bound = super::zstd_bound(len as u64);
            assert!(
                frame.len() as u64 <= bound,
                "{len} B compressed to {} B, above the bound {bound} B",
                frame.len()
            );
            assert!(bound > len as u64, "an incompressible input grows: {len}");
        }
        assert_eq!(super::zstd_bound(u64::MAX), super::zstd_bound(1 << 60));
    }

    fn assert_digest_mismatch<T: std::fmt::Debug>(result: &Result<T, PortError>) {
        assert!(
            matches!(
                result,
                Err(PortError::Rejected {
                    reason: Rejection::DigestMismatch,
                    ..
                })
            ),
            "expected Rejection::DigestMismatch, got {result:?}"
        );
    }

    #[test]
    fn prepare_frame_bounds_fixed_state_and_window_for_split_and_sized_frames() {
        let actual_dctx = zstd::zstd_safe::DCtx::create().sizeof() as u64;
        assert!(
            actual_dctx <= super::ZSTD_DCTX_FIXED_BYTES,
            "ZSTD_DCTX_FIXED_BYTES ({}) must cover ZSTD_sizeof_DCtx ({actual_dctx})",
            super::ZSTD_DCTX_FIXED_BYTES
        );

        let chunk = std::num::NonZeroUsize::MIN.saturating_add(64 * 1024 - 1);

        // Unsized 8 MiB window frame fed 1 byte at a time: reserves full 8 MiB window + buffers.
        let mut unsized_decoder = super::ZstdDecoder::new(1, chunk).expect("decoder");
        let unsized_frame = [0x28, 0xb5, 0x2f, 0xfd, 0, 0x68, 9, 0, 0, b'x'];
        for byte in &unsized_frame[..5] {
            assert_eq!(
                unsized_decoder
                    .prepare_frame(std::slice::from_ref(byte))
                    .expect("prefix byte"),
                super::FrameBudget::NeedMore { consumed: 1 }
            );
            assert!(unsized_decoder.decoder.is_none());
        }
        let super::FrameBudget::Ready {
            consumed,
            required_bytes,
        } = unsized_decoder
            .prepare_frame(&unsized_frame[5..])
            .expect("header ready")
        else {
            panic!("expected header ready");
        };
        assert_eq!(consumed, 1);
        assert!(required_bytes > 8 * 1024 * 1024);
        assert!(unsized_decoder.decoder.is_none());
        let (dec_consumed, plain) = unsized_decoder
            .decode(&unsized_frame[6..])
            .expect("decode split frame");
        assert_eq!(dec_consumed, 4);
        assert_eq!(plain, b"x");
        assert!(unsized_decoder.frame_complete());

        // Frame with explicit content size (1 byte) and 8 MiB window: bounded by content size.
        let mut sized_decoder = super::ZstdDecoder::new(1, chunk).expect("decoder");
        // fhd: fcs_flag = 1 (2-byte fcs = raw + 256 -> not 1 byte), single_segment = 0,
        // wait: use single_segment = 0 with fcs_flag = 1 (256-byte content size) + 8 MiB window.
        let sized_header = [0x28, 0xb5, 0x2f, 0xfd, 0x40, 0x68, 0x00, 0x00];
        let super::FrameBudget::Ready {
            consumed,
            required_bytes: sized_bytes,
        } = sized_decoder
            .prepare_frame(&sized_header)
            .expect("sized header")
        else {
            panic!("expected sized header ready");
        };
        assert_eq!(consumed, 0);
        assert!(
            sized_bytes < 512 * 1024,
            "content-sized frame should not reserve 8 MiB window: {sized_bytes}"
        );

        // Oversized window (16 MiB on 1-byte limit) is refused before decoder allocation.
        let mut rejected = super::ZstdDecoder::new(1, chunk).expect("decoder");
        let oversized_frame = [0x28, 0xb5, 0x2f, 0xfd, 0, 0x70, 9, 0, 0, b'x'];
        assert_digest_mismatch(&rejected.prepare_frame(&oversized_frame));
        assert!(rejected.decoder.is_none());
    }

    #[tokio::test]
    async fn streaming_decoder_refuses_oversized_zstd_window() {
        let digest = Digest::from_bytes(b"x");
        // Raw 1-byte block frame; byte 5 encodes `(window_log - 10) << 3`.
        let mut frame = [0x28, 0xb5, 0x2f, 0xfd, 0, 0x68, 9, 0, 0, b'x'];
        let at_bound = decompress_zstd_stream(
            digest,
            Box::pin(stream::once(std::future::ready(Ok(
                Bytes::copy_from_slice(&frame),
            )))),
        )
        .collect()
        .await
        .expect("8 MiB window at streaming bound");
        assert_eq!(at_bound, b"x".as_slice());

        for window_byte in [0x70_u8, 0x88_u8] {
            frame[5] = window_byte;
            let oversized = decompress_zstd_stream(
                digest,
                Box::pin(stream::once(std::future::ready(Ok(
                    Bytes::copy_from_slice(&frame),
                )))),
            )
            .collect()
            .await;
            assert_digest_mismatch(&oversized);
        }
    }

    #[test]
    fn bounded_decode_handles_streaming_and_large_window_frames_and_rejects_empty() {
        let payload = b"hello gang zstd";
        let digest = Digest::from_bytes(payload);
        let streamed_frame =
            zstd::stream::encode_all(payload.as_slice(), DEFAULT_ZSTD_LEVEL).expect("encode_all");
        assert_eq!(
            decompress_zstd_bounded(digest, &streamed_frame).expect("decode streaming frame"),
            payload.as_slice()
        );

        let one = Digest::from_bytes(b"x");
        let huge_window_frame = [0x28, 0xb5, 0x2f, 0xfd, 0, 0x88, 9, 0, 0, b'x'];
        assert_eq!(
            decompress_zstd_bounded(one, &huge_window_frame)
                .expect("single-shot decode needs no window buffer"),
            b"x".as_slice()
        );

        let mut concatenated = compress_zstd(b"hello ", DEFAULT_ZSTD_LEVEL)
            .expect("first frame")
            .to_vec();
        concatenated.extend_from_slice(
            &compress_zstd(b"gang zstd", DEFAULT_ZSTD_LEVEL).expect("second frame"),
        );
        assert_eq!(
            decompress_zstd_bounded(digest, &concatenated).expect("concatenated frames"),
            payload.as_slice()
        );

        let mut trailing = streamed_frame;
        trailing.extend_from_slice(b"junk");
        assert_digest_mismatch(&decompress_zstd_bounded(digest, &trailing));
        assert_digest_mismatch(&decompress_zstd_bounded(Digest::EMPTY, &[]));
    }

    #[tokio::test]
    async fn highly_compressible_input_yields_bounded_chunks() {
        let payload = vec![0_u8; 4 * 1024 * 1024 + 13];
        let digest = Digest::from_bytes(&payload);
        let compressed = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).expect("compress");
        let mut decoded = decompress_zstd_stream(digest, Box::pin(stream::iter([Ok(compressed)])));
        let mut offset = 0;
        while let Some(chunk) = decoded.chunks.next().await {
            let chunk = chunk.expect("decode");
            assert!(
                chunk.len() <= super::STREAM_CHUNK_BYTES,
                "oversized chunk: {}",
                chunk.len()
            );
            assert_eq!(chunk.as_ref(), &payload[offset..offset + chunk.len()]);
            offset += chunk.len();
        }
        assert_eq!(offset, payload.len());
    }

    #[tokio::test]
    async fn roundtrips_empty_small_and_streaming_payloads() {
        for payload in [
            Bytes::new(),
            Bytes::from_static(b"hello gang zstd"),
            Bytes::from(vec![0x5a_u8; 256 * 1024 + 13]),
        ] {
            let digest = Digest::from_bytes(&payload);
            let compressed = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).expect("compress");
            let decoded = decompress_zstd_bounded(digest, &compressed).expect("decompress bounded");
            assert_eq!(decoded, payload);

            // Split compressed bytes into small chunks to exercise streaming decoder state machine.
            let chunks: Vec<Result<Bytes, PortError>> = compressed
                .chunks(17)
                .map(|slice| Ok(Bytes::copy_from_slice(slice)))
                .collect();
            let stream = decompress_zstd_stream(digest, Box::pin(stream::iter(chunks)));
            assert_eq!(stream.size, digest.size());
            let streamed = stream.collect().await.expect("decompress stream");
            assert_eq!(streamed, payload);

            // Also verify streaming compressor round-trips into streaming decompressor.
            let raw_chunks: Vec<Result<Bytes, PortError>> = payload
                .chunks(1024)
                .map(|slice| Ok(Bytes::copy_from_slice(slice)))
                .collect();
            let comp_stream =
                compress_zstd_stream(Box::pin(stream::iter(raw_chunks)), DEFAULT_ZSTD_LEVEL);
            let roundtrip = decompress_zstd_stream(digest, comp_stream)
                .collect()
                .await
                .expect("stream-to-stream roundtrip");
            assert_eq!(roundtrip, payload);
        }
    }

    #[tokio::test]
    async fn rejects_decompression_bomb_at_size_plus_one_without_buffering() {
        // 4 MiB of zeros compresses into a tiny zstd payload (~200 bytes).
        let actual = vec![0_u8; 4 * 1024 * 1024];
        let compressed = compress_zstd(&actual, DEFAULT_ZSTD_LEVEL).expect("compress bomb");

        // Claim the digest size is only 100 bytes (even with a bogus hash).
        let claimed = Digest::new([0x11_u8; 32], 100);
        assert_digest_mismatch(&decompress_zstd_bounded(claimed, &compressed));

        // Streaming decoder must fail immediately upon hitting byte 101 and never pull later
        // trailing chunks or buffer the 4 MiB payload.
        let chunks_pulled = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&chunks_pulled);
        let compressed_clone = compressed.clone();
        let bomb_stream = stream::iter([
            Ok(compressed_clone),
            Ok(Bytes::from_static(b"never-pulled")),
        ])
        .inspect(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
        });

        let mut decoded = decompress_zstd_stream(claimed, Box::pin(bomb_stream));
        let mut total_emitted = 0_usize;
        let mut saw_err = None;
        while let Some(item) = decoded.chunks.next().await {
            match item {
                Ok(chunk) => total_emitted += chunk.len(),
                Err(err) => {
                    saw_err = Some(err);
                    break;
                }
            }
        }
        assert_digest_mismatch(&saw_err.map_or(Ok(()), Err));
        assert!(
            total_emitted <= 100,
            "stream emitted {total_emitted} bytes before aborting"
        );
        assert_eq!(chunks_pulled.load(Ordering::SeqCst), 1);

        // Zero-byte claimed digest against non-empty compressed bomb must also fail at byte 1.
        let empty_claimed = Digest::EMPTY;
        assert_digest_mismatch(&decompress_zstd_bounded(empty_claimed, &compressed));
        let zero_stream = decompress_zstd_stream(
            empty_claimed,
            Box::pin(stream::once(std::future::ready(Ok(compressed)))),
        );
        assert_digest_mismatch(&zero_stream.collect().await);
    }

    #[tokio::test]
    async fn rejects_truncated_corrupt_and_wrong_hash_streams() {
        let payload = b"0123456789abcdef0123456789abcdef";
        let digest = Digest::from_bytes(payload);
        let compressed = compress_zstd(payload, DEFAULT_ZSTD_LEVEL).expect("compress");

        // Truncated zstd frame.
        let truncated = compressed.slice(..compressed.len() / 2);
        assert_digest_mismatch(&decompress_zstd_bounded(digest, &truncated));
        let truncated_stream = decompress_zstd_stream(
            digest,
            Box::pin(stream::once(std::future::ready(Ok(truncated)))),
        );
        assert_digest_mismatch(&truncated_stream.collect().await);

        // Valid zstd frame of shorter length than declared digest.
        let shorter = compress_zstd(b"short", DEFAULT_ZSTD_LEVEL).expect("compress short");
        assert_digest_mismatch(&decompress_zstd_bounded(digest, &shorter));
        let shorter_stream = decompress_zstd_stream(
            digest,
            Box::pin(stream::once(std::future::ready(Ok(shorter)))),
        );
        assert_digest_mismatch(&shorter_stream.collect().await);

        // Same size, wrong SHA-256 hash.
        let wrong_digest = Digest::new([0xff_u8; 32], digest.size());
        assert_digest_mismatch(&decompress_zstd_bounded(wrong_digest, &compressed));
        let wrong_stream = decompress_zstd_stream(
            wrong_digest,
            Box::pin(stream::once(std::future::ready(Ok(compressed)))),
        );
        assert_digest_mismatch(&wrong_stream.collect().await);

        // Corrupt bytes.
        let corrupt = Bytes::from_static(b"not valid zstd data at all");
        assert_digest_mismatch(&decompress_zstd_bounded(digest, &corrupt));

        // Identity verifier mismatch.
        let id_bad = verify_identity_stream(
            wrong_digest,
            Box::pin(stream::once(std::future::ready(Ok(Bytes::from_static(
                payload,
            ))))),
        );
        assert_digest_mismatch(&id_bad.collect().await);
    }

    #[test]
    fn release_for_next_frame_preserves_split_header_and_limit() {
        use super::{FrameBudget, STREAM_CHUNK_BYTES, ZstdDecoder};

        let first_plain = b"first-small-frame";
        let second_plain = vec![b'z'; 4096];
        let mut wire = Vec::new();
        wire.extend_from_slice(&compress_zstd(first_plain, DEFAULT_ZSTD_LEVEL).expect("frame 1"));
        let frame2_start = wire.len();
        wire.extend_from_slice(&compress_zstd(&second_plain, DEFAULT_ZSTD_LEVEL).expect("frame 2"));

        let total_len = (first_plain.len() + second_plain.len()) as u64;
        let mut decoder = ZstdDecoder::new(
            total_len,
            std::num::NonZeroUsize::MIN.saturating_add(STREAM_CHUNK_BYTES - 1),
        )
        .expect("decoder");

        let FrameBudget::Ready { consumed: 0, .. } =
            decoder.prepare_frame(&wire[..frame2_start]).expect("f1")
        else {
            panic!("frame 1 header should be ready");
        };
        let mut out = Vec::new();
        let mut rest = &wire[..frame2_start];
        while !rest.is_empty() {
            let (used, plain) = decoder.decode(rest).expect("decode f1");
            out.extend_from_slice(plain);
            rest = &rest[used..];
        }
        assert!(decoder.needs_header());
        assert_eq!(out, first_plain);

        // Feed Frame 2 with a split header, release decoder state at the boundary, then finish.
        let FrameBudget::NeedMore { consumed } = decoder
            .prepare_frame(&wire[frame2_start..frame2_start + 3])
            .expect("split header part 1")
        else {
            panic!("3 bytes is not a full header");
        };
        assert_eq!(consumed, 3);
        let FrameBudget::Ready {
            consumed,
            required_bytes,
        } = decoder
            .prepare_frame(&wire[frame2_start + 3..])
            .expect("split header part 2")
        else {
            panic!("frame 2 header should complete");
        };
        assert!(required_bytes > decoder.fixed_state_bytes());

        decoder.release_for_next_frame();
        assert!(decoder.decoder.is_none());
        assert!(decoder.scratch.is_empty());

        let mut rest2 = &wire[frame2_start + 3 + consumed..];
        while !rest2.is_empty() || !decoder.frame_complete() {
            let (used, plain) = decoder.decode(rest2).expect("decode f2");
            out.extend_from_slice(plain);
            rest2 = &rest2[used..];
            if used == 0 && plain.is_empty() {
                break;
            }
        }
        assert!(decoder.frame_complete());
        assert_eq!(out.len(), first_plain.len() + second_plain.len());
        assert_eq!(&out[..first_plain.len()], first_plain);
        assert_eq!(&out[first_plain.len()..], second_plain.as_slice());
    }
}
